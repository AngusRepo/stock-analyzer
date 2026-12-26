"""R18 / NEW-H1g: Live NAV and drawdown, adjusted for external cash flows.

The Live ledger lives only in execution D1 and never reads Paper cash,
positions or NAV. A daily snapshot is built from one verified broker
observation (live_account_observations_v1), dated official marks for every
holding and the external cash flows Wei recorded for that business date.

Return index (time-weighted, so a deposit is not a gain):
    index_0 = 1
    index_t = index_{t-1} * (nav_t - flow_t) / nav_{t-1}
flow_t is every external flow dated after the previous snapshot's business
date and on or before this one, so a weekend or holiday deposit is not a gain.
A flow cannot be recorded into a day an existing snapshot already closed.
    drawdown_t = index_t / max(index_0..t) - 1
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import threading
from datetime import date, datetime, timedelta
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo


SCHEMA_VERSION = "live-daily-snapshot-v1"
TW = ZoneInfo("Asia/Taipei")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_HHMM = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])(?::([0-5][0-9]))?")
EXTERNAL_CASH_FLOW_KINDS = frozenset({"deposit", "withdrawal"})
CASH_FLOW_KINDS = frozenset({"deposit", "withdrawal", "cash_dividend", "commission_rebate"})
LIVE_LEDGER_LOCK_TIMEOUT = "5s"
LIVE_LEDGER_ADVISORY_LOCK_NAMESPACE = "execution:live_ledger"
PAUSE_CHECK_TIMEOUT_SECONDS = 1.5
STATUS_CHECK_TIMEOUT_SECONDS = 1.0
DRAWDOWN_THRESHOLD_EPSILON = 1e-9
_PG_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SYMBOL_RE = re.compile(r"[A-Za-z0-9]{1,16}")
_DIVIDEND_EVENT_TYPES = frozenset({"cash_dividend", "ex_dividend", "dividend"})
_EX_RIGHTS_EVENT_TYPES = frozenset({
    "ex_rights",
    "stock_dividend",
    "rights_issue",
    "capital_reduction",
    "reverse_split",
    "cash_capital_increase",
    "subscription",
})
CORPORATE_ACTION_CONFIRMATION_SCHEMA_VERSION = "live-corporate-action-confirm-v1"
CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE = "RECOVERY"
CORPORATE_ACTION_CONFIRMATION_SOURCE = "live_corporate_action_confirmation"
CORPORATE_ACTION_CONFIRMATION_STATUS = "confirmed"
CORPORATE_ACTION_CONFIRMATION_TYPES = frozenset({
    "ex_rights",
    "stock_dividend",
    "capital_reduction",
    "cash_capital_increase",
    "rights_issue",
})


def _run_with_timeout(fn: Callable[[], Any], timeout_seconds: float) -> Any:
    """Run fn in a daemon thread and return within timeout_seconds even if fn blocks."""
    done = threading.Event()
    box: dict[str, Any] = {}

    def _worker() -> None:
        try:
            box["value"] = fn()
        except BaseException as exc:
            box["error"] = exc
        finally:
            done.set()

    thread = threading.Thread(target=_worker, daemon=True)
    thread.start()
    if not done.wait(timeout=max(0.01, float(timeout_seconds))):
        raise TimeoutError("live_pause_ledger_timeout")
    if "error" in box:
        raise box["error"]
    return box.get("value")


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _observation_canonical(value: Any) -> str:
    """Match live_account_snapshot._canonical byte-for-byte for sha256 verification."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def verify_observation_sha256(observation: Mapping[str, Any]) -> str:
    """Recompute and verify observation sha256 over every field except sha256 (CR r1 F3)."""
    digest = str(observation.get("sha256") or "")
    if not _SHA256.fullmatch(digest):
        raise ValueError("live_ledger_observation_unverified")
    body = {key: value for key, value in observation.items() if key != "sha256"}
    expected = hashlib.sha256(_observation_canonical(body).encode("utf-8")).hexdigest()
    if digest != expected:
        raise ValueError("live_ledger_observation_integrity_failed")
    return digest


def _parse_session_close(session_close: str | Mapping[str, Any]) -> tuple[int, int, int]:
    """Parse caller-supplied market close time from trading:live_config.session (never hardcoded)."""
    if isinstance(session_close, Mapping):
        if session_close.get("timezone") != "Asia/Taipei":
            raise ValueError("live_ledger_session_close_invalid")
        raw = session_close.get("continuous_close")
    else:
        raw = session_close
    if not isinstance(raw, str):
        raise ValueError("live_ledger_session_close_invalid")
    match = _HHMM.fullmatch(raw.strip())
    if not match:
        raise ValueError("live_ledger_session_close_invalid")
    return int(match.group(1)), int(match.group(2)), int(match.group(3) or 0)


def _finite(value: Any, name: str) -> float:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"live_ledger_{name}_missing")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"live_ledger_{name}_not_finite")
    return number


def _iso_day(value: Any, name: str) -> str:
    """Strict YYYY-MM-DD; dates are compared as text in SQL, so no other ISO form is accepted."""
    text = str(value or "")
    try:
        if date.fromisoformat(text).isoformat() == text:  # rejects 20261212, 2026-W50-6
            return text
    except ValueError:
        pass
    raise ValueError(f"live_ledger_{name}_invalid")


def _scope(value: Any) -> str:
    scope = str(value or "")
    if not scope.startswith("live:sinopac:"):
        raise ValueError("live_ledger_scope_invalid")
    return scope


def pending_settlement_total(observation: Mapping[str, Any], business_date: str, *,
                             include_business_date: bool = False) -> float:
    """Net amounts the bank balance does not hold yet: settlement dates after the business date.

    A settlement dated on or before the business date has already moved the
    bank balance that the same post-close observation reports. An intraday
    observation (include_business_date=True) also counts one due that day: the
    bank may debit it after the observation.
    """
    day = date.fromisoformat(_iso_day(business_date, "business_date"))
    return float(sum(_finite(row.get("net_amount"), "settlement_amount")
                     for row in observation.get("settlements") or []
                     if (settled := date.fromisoformat(str(row.get("date")))) > day
                     or (include_business_date and settled == day)))


def _verified_positions(
    observation: Mapping[str, Any],
    business_date: str,
    *,
    session_close: str | Mapping[str, Any] | None = None,
) -> list[tuple[str, int]]:
    """The long positions of a verified Live observation taken on business_date (Taiwan time).

    When ``session_close`` (from ``trading:live_config.session``) is supplied,
    also enforces that ``observed_at`` is at or after market close (CR r1 F3).
    """
    _scope(observation.get("account_scope"))
    if observation.get("schema_version") != "live-account-observation-v1":
        raise ValueError("live_ledger_observation_schema_invalid")
    verify_observation_sha256(observation)
    _iso_day(business_date, "business_date")
    observed = datetime.fromisoformat(str(observation.get("observed_at")))
    if observed.tzinfo is None or observed.astimezone(TW).date().isoformat() != business_date:
        raise ValueError("live_ledger_observation_not_on_business_date")
    if session_close is not None:
        hh, mm, ss = _parse_session_close(session_close)
        day = date.fromisoformat(business_date)
        close_at = datetime(day.year, day.month, day.day, hh, mm, ss, tzinfo=TW)
        if observed.astimezone(TW) < close_at:
            raise ValueError("live_ledger_observation_before_session_close")
    positions = []
    for position in observation.get("positions") or []:
        shares = int(position.get("shares") or 0)
        if shares == 0:
            continue
        if str(position.get("direction") or "").lower() not in {"action.buy", "buy"}:
            raise ValueError("live_ledger_position_direction_unsupported")
        positions.append((str(position.get("symbol") or ""), shares))
    return positions


def account_holdings(observation: Mapping[str, Any], business_date: str) -> dict[str, Any]:
    """Cash, unsettled and holdings of a verified observation, without marks or a NAV.

    For exits when a holding has no mark (Wei 10/30 Q2): sells convert from Live shares only.
    """
    holdings: dict[str, int] = {}
    for symbol, shares in _verified_positions(observation, business_date):
        holdings[symbol] = holdings.get(symbol, 0) + shares
    return {"cash": _finite(observation.get("bank_balance"), "cash"),
            "unsettled": pending_settlement_total(observation, business_date), "holdings": holdings}


def account_nav(
    observation: Mapping[str, Any],
    business_date: str,
    marks: Mapping[str, Mapping[str, Any]],
    *,
    session_close: str | Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Live NAV (Wei 3a): bank balance + holdings at dated authoritative marks + net unsettled.

    Shared by the daily snapshot (R18) and the Live intake ratio (R21); the
    observation must be a verified Live observation taken on business_date (Taiwan time).
    """
    used_marks: dict[str, dict[str, Any]] = {}
    holdings: dict[str, int] = {}
    positions_value = 0.0
    for symbol, shares in _verified_positions(observation, business_date, session_close=session_close):
        mark = marks.get(symbol)
        if not isinstance(mark, Mapping) or str(mark.get("date")) != business_date or not str(mark.get("source") or ""):
            raise ValueError(f"live_ledger_mark_missing:{symbol}")
        price = _finite(mark.get("price"), "mark_price")
        if price <= 0:
            raise ValueError(f"live_ledger_mark_invalid:{symbol}")
        used_marks[symbol] = {"price": price, "date": business_date, "source": str(mark["source"])}
        holdings[symbol] = holdings.get(symbol, 0) + shares
        positions_value += shares * price
    cash = _finite(observation.get("bank_balance"), "cash")
    unsettled = pending_settlement_total(observation, business_date)
    nav = cash + unsettled + positions_value
    if nav < 0:
        raise ValueError("live_ledger_nav_negative")
    return {"cash": cash, "unsettled": unsettled, "positions_value": positions_value, "nav": nav,
            "marks": used_marks, "holdings": holdings}


def build_daily_snapshot(
    *,
    observation: Mapping[str, Any],
    business_date: str,
    marks: Mapping[str, Mapping[str, Any]],
    net_external_flow: float,
    previous: Mapping[str, Any] | None,
    session_close: str | Mapping[str, Any],
) -> dict[str, Any]:
    scope = _scope(observation.get("account_scope"))
    if observation.get("schema_version") != "live-account-observation-v1":
        raise ValueError("live_ledger_observation_schema_invalid")
    observation_sha = verify_observation_sha256(observation)
    _parse_session_close(session_close)
    valuation = account_nav(observation, business_date, marks, session_close=session_close)
    cash, unsettled = valuation["cash"], valuation["unsettled"]
    positions_value, used_marks, nav = valuation["positions_value"], valuation["marks"], valuation["nav"]
    flow = _finite(net_external_flow, "flow")

    previous_date = previous_sha = None
    if previous is None:
        if nav <= 0:
            raise ValueError("live_ledger_first_nav_not_positive")
        index, peak = 1.0, 1.0
    else:
        previous_date = _iso_day(previous.get("business_date"), "previous_business_date")
        previous_sha = str(previous.get("payload_sha256") or "")
        if not _SHA256.fullmatch(previous_sha):
            raise ValueError("live_ledger_previous_unverified")
        if _scope(previous.get("account_scope")) != scope:
            raise ValueError("live_ledger_previous_scope_mismatch")
        if previous_date >= business_date:
            raise ValueError("live_ledger_previous_not_earlier")
        previous_nav = _finite(previous.get("nav"), "previous_nav")
        if previous_nav <= 0:
            raise ValueError("live_ledger_previous_nav_not_positive")
        growth = (nav - flow) / previous_nav
        if growth <= 0:
            raise ValueError("live_ledger_return_not_positive")
        index = _finite(previous.get("return_index"), "previous_index") * growth
        peak = max(_finite(previous.get("peak_return_index"), "previous_peak"), index)
    drawdown = min(0.0, index / peak - 1.0)

    payload = {
        "schema_version": SCHEMA_VERSION, "account_scope": scope, "business_date": business_date,
        "observation_sha256": observation_sha, "cash": cash, "unsettled_net": unsettled,
        "positions_value": positions_value, "nav": nav, "net_external_flow": flow,
        "return_index": index, "peak_return_index": peak, "drawdown": drawdown,
        "marks": dict(sorted(used_marks.items())),
        # The chain link: append refuses the row unless this is still the latest
        # earlier snapshot, so a wrong or missing previous cannot reset the index.
        "previous_business_date": previous_date, "previous_payload_sha256": previous_sha,
    }
    return {**payload, "payload_sha256": hashlib.sha256(_canonical(payload).encode()).hexdigest()}


class LiveLedger:
    def __init__(
        self,
        *,
        query: Callable | None = None,
        execute: Callable | None = None,
        now: Callable[[], datetime] | None = None,
        fast_fail: bool = False,
        read_timeout: float = 5.0,
    ):
        if (query is None) != (execute is None):
            raise ValueError("both_live_ledger_transports_required")
        self._fast_fail = bool(fast_fail)
        self._read_timeout = max(0.1, float(read_timeout))
        if query is None:
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
            if self._fast_fail:
                def _fast_query(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
                    return client.query(sql, params, timeout=min(float(timeout), self._read_timeout), max_attempts=1)

                query, execute = _fast_query, client.execute
            else:
                query, execute = client.query, client.execute
        self._query, self._execute = query, execute
        self._now = now or (lambda: datetime.now(TW))

    def record_cash_flow(self, *, flow_id: str, account_scope: str, flow_date: str, kind: str,
                         amount: float, source: str, evidence_sha256: str) -> dict[str, Any]:
        """Idempotent on flow_id; a different payload under the same id is a conflict.

        Supported kinds:
        - ``deposit`` (amount > 0) and ``withdrawal`` (amount < 0): external cash flows
          included in ``net_external_flow``; cannot be back-dated into a day already
          closed by a daily snapshot.
        - ``cash_dividend`` (amount > 0) and ``commission_rebate`` (amount > 0):
          broker cash dividends / commission rebates for cash reconciliation;
          excluded from ``net_external_flow`` so TWR treats them as portfolio return.
        """
        flow_id = str(flow_id or "").strip()
        if not flow_id or len(flow_id) > 128:
            raise ValueError("live_cash_flow_id_invalid")
        flow_date = _iso_day(flow_date, "flow_date")
        amount = _finite(amount, "flow_amount")
        if not amount.is_integer():
            raise ValueError("live_cash_flow_amount_not_whole_twd")
        valid_sign = (
            (kind == "deposit" and amount > 0)
            or (kind == "withdrawal" and amount < 0)
            or (kind in {"cash_dividend", "commission_rebate"} and amount > 0)
        )
        if kind not in CASH_FLOW_KINDS or not valid_sign:
            raise ValueError("live_cash_flow_sign_invalid")
        if source not in {"wei_manual", "broker_statement"} or not _SHA256.fullmatch(str(evidence_sha256 or "")):
            raise ValueError("live_cash_flow_evidence_invalid")
        row = {"flow_id": flow_id, "account_scope": _scope(account_scope), "flow_date": flow_date,
               "kind": kind, "amount": amount, "source": source, "evidence_sha256": evidence_sha256}
        existing = self._flow(flow_id)
        if existing is None:
            # CR r2 R5: Reject ALL cash-flow kinds (including cash_dividend & commission_rebate)
            # on any date already closed by a daily snapshot (flow_date <= latest_closed_business_date).
            # A late dividend/rebate must be recorded on the next open (unclosed) trading date.
            self._execute(
                "INSERT INTO live_cash_flows_v1 (flow_id,account_scope,flow_date,kind,amount,source,"
                "evidence_sha256,recorded_at) SELECT ?,?,?,?,?,?,?,? WHERE NOT EXISTS ("
                "SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date>=?) "
                "ON CONFLICT(flow_id) DO NOTHING",
                [*row.values(), self._now().isoformat(), row["account_scope"], flow_date], 5.0)
            existing = self._flow(flow_id)
            latest = self.previous_snapshot(row["account_scope"], "9999-12-31") if existing is None else None
            if latest is not None and str(latest["business_date"]) >= flow_date:
                raise ValueError("live_cash_flow_date_already_closed")
        if existing is None or any(existing[key] != value for key, value in row.items()):
            raise ValueError("live_cash_flow_conflict")
        return existing

    def get_corporate_action_confirmation(self, confirmation_id: str) -> dict[str, Any] | None:
        clean_id = str(confirmation_id or "").strip()
        if not clean_id:
            return None
        event_id = _corporate_action_confirm_event_id(clean_id)
        rows = self._query(
            "SELECT event_id, event_time, exchange_sequence, payload_json "
            "FROM broker_execution_events "
            "WHERE event_id=? AND event_type=? AND source=? AND event_status=? LIMIT 1",
            [
                event_id,
                CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                CORPORATE_ACTION_CONFIRMATION_SOURCE,
                CORPORATE_ACTION_CONFIRMATION_STATUS,
            ],
            self._read_timeout,
        )
        if not rows:
            return None
        return _parse_corporate_action_confirmation_row(rows[0])

    def record_corporate_action_confirmation(
        self,
        *,
        confirmation_id: str,
        account_scope: str,
        business_date: str,
        symbol: str,
        event_type: str,
        wei_approval_text: str,
        evidence_sha256: str,
        actor: str = "m1-c",
    ) -> dict[str, Any]:
        """Append-only M1-c confirmation for ex-rights/stock-dividend/capital-reduction/cash-capital-increase (SA #1)."""
        validated = validate_corporate_action_confirmation(
            confirmation_id=confirmation_id,
            account_scope=account_scope,
            business_date=business_date,
            symbol=symbol,
            event_type=event_type,
            wei_approval_text=wei_approval_text,
            evidence_sha256=evidence_sha256,
            actor=actor,
        )
        event_id = _corporate_action_confirm_event_id(validated["confirmation_id"])
        existing = self.get_corporate_action_confirmation(validated["confirmation_id"])
        if existing is None:
            confirmed_at = self._now().isoformat()
            record = {
                "schema_version": CORPORATE_ACTION_CONFIRMATION_SCHEMA_VERSION,
                **validated,
                "confirmed_at": confirmed_at,
            }
            self._execute(
                "INSERT INTO broker_execution_events "
                "(event_id,intent_id,leg_id,broker_order_id,client_tag,event_type,"
                "event_status,event_time,exchange_sequence,payload_json,source) "
                "SELECT ?,NULL,NULL,NULL,NULL,?,?,?,?,?,? WHERE NOT EXISTS ("
                "SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date>=?) "
                "ON CONFLICT(event_id) DO NOTHING",
                [
                    event_id,
                    CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                    CORPORATE_ACTION_CONFIRMATION_STATUS,
                    confirmed_at,
                    validated["confirmation_id"],
                    _canonical(record),
                    CORPORATE_ACTION_CONFIRMATION_SOURCE,
                    validated["account_scope"],
                    validated["business_date"],
                ],
                5.0,
            )
            existing = self.get_corporate_action_confirmation(validated["confirmation_id"])
            if existing is None:
                latest = self.previous_snapshot(validated["account_scope"], "9999-12-31")
                if latest is not None and str(latest["business_date"]) >= validated["business_date"]:
                    raise ValueError("live_corporate_action_confirmation_date_already_closed")
                raise RuntimeError("live_corporate_action_confirmation_not_persisted")
        if any(existing.get(k) != v for k, v in validated.items()):
            raise ValueError("live_corporate_action_confirmation_conflict")
        return existing

    def list_corporate_action_confirmations(
        self,
        account_scope: str,
        business_date: str,
        *,
        after: str | None = None,
    ) -> list[dict[str, Any]]:
        scope = _scope(account_scope)
        day = _iso_day(business_date, "business_date")
        after_day = _iso_day(after, "after") if after is not None else None
        rows = self._query(
            "SELECT event_id, event_time, exchange_sequence, payload_json "
            "FROM broker_execution_events "
            "WHERE event_type=? AND source=? AND event_status=? "
            "ORDER BY event_time ASC, received_at ASC, event_id ASC",
            [
                CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                CORPORATE_ACTION_CONFIRMATION_SOURCE,
                CORPORATE_ACTION_CONFIRMATION_STATUS,
            ],
            self._read_timeout,
        )
        return _filter_corporate_action_confirmations(rows, scope=scope, business_date=day, after_date=after_day)

    def _flow(self, flow_id: str) -> dict[str, Any] | None:
        rows = self._query("SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
                           "FROM live_cash_flows_v1 WHERE flow_id=?", [flow_id], 5.0)
        return dict(rows[0]) if rows else None

    def net_flow(self, account_scope: str, business_date: str, *, after: str | None) -> float:
        """External flows ('deposit','withdrawal') in (after, business_date].

        Excludes 'cash_dividend' and 'commission_rebate' so TWR return index treats
        them as portfolio return.
        """
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._query("SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                           "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
                           "AND kind IN ('deposit','withdrawal')",
                           [_scope(account_scope), business_date, after or ""], self._read_timeout)
        return _finite(rows[0]["total"] if rows else 0, "flow_total")

    def cash_dividends_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        """Total 'cash_dividend' amount in (after, business_date] for cash reconciliation."""
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._query("SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                           "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
                           "AND kind='cash_dividend'",
                           [_scope(account_scope), business_date, after or ""], 5.0)
        return _finite(rows[0]["total"] if rows else 0, "cash_dividend_total")

    def commission_rebates_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        """Total 'commission_rebate' amount in (after, business_date] for cash reconciliation."""
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._query("SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                           "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
                           "AND kind='commission_rebate'",
                           [_scope(account_scope), business_date, after or ""], 5.0)
        return _finite(rows[0]["total"] if rows else 0, "commission_rebate_total")

    def list_cash_flows(
        self,
        account_scope: str,
        business_date: str,
        *,
        after: str | None = None,
        kinds: tuple[str, ...] | list[str] | set[str] | frozenset[str] | None = None,
    ) -> list[dict[str, Any]]:
        """List immutable cash-flow rows in (after, business_date], optionally filtered by kind."""
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        params: list[Any] = [_scope(account_scope), business_date, after or ""]
        kind_clause = ""
        if kinds is not None:
            selected = sorted(str(k) for k in kinds)
            if not selected or any(k not in CASH_FLOW_KINDS for k in selected):
                raise ValueError("live_cash_flow_kind_invalid")
            placeholders = ",".join("?" for _ in selected)
            kind_clause = f" AND kind IN ({placeholders})"
            params.extend(selected)
        rows = self._query(
            "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
            f"FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>?{kind_clause} "
            "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC",
            params,
            5.0,
        )
        return [dict(row) for row in rows]

    def previous_snapshot(self, account_scope: str, business_date: str) -> dict[str, Any] | None:
        rows = self._query("SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date<? "
                           "ORDER BY business_date DESC LIMIT 1",
                           [_scope(account_scope), _iso_day(business_date, "business_date")], 5.0)
        return dict(rows[0]) if rows else None

    def snapshot_for_date(self, account_scope: str, business_date: str) -> dict[str, Any] | None:
        rows = self._query(
            "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date=? LIMIT 1",
            [_scope(account_scope), _iso_day(business_date, "business_date")],
            5.0,
        )
        return dict(rows[0]) if rows else None

    def latest_two_snapshots(self, account_scope: str, *, before_date: str | None = None) -> list[dict[str, Any]]:
        scope = _scope(account_scope)
        if before_date is not None:
            rows = self._query(
                "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date<? "
                "ORDER BY business_date DESC LIMIT 2",
                [scope, _iso_day(before_date, "business_date")],
                self._read_timeout,
            )
        else:
            rows = self._query(
                "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=? ORDER BY business_date DESC LIMIT 2",
                [scope],
                self._read_timeout,
            )
        return [dict(row) for row in rows]

    def latest_account_scope(self, *, before_date: str | None = None) -> str | None:
        if before_date is not None:
            rows = self._query(
                "SELECT account_scope FROM live_daily_snapshots_v1 WHERE business_date<? "
                "ORDER BY business_date DESC, created_at DESC LIMIT 1",
                [_iso_day(before_date, "business_date")],
                self._read_timeout,
            )
        else:
            rows = self._query(
                "SELECT account_scope FROM live_daily_snapshots_v1 ORDER BY business_date DESC, created_at DESC LIMIT 1",
                [],
                self._read_timeout,
            )
        return str(rows[0]["account_scope"]) if rows and rows[0].get("account_scope") else None

    def has_any_snapshot(self) -> bool:
        rows = self._query("SELECT 1 AS present FROM live_daily_snapshots_v1 LIMIT 1", [], 5.0)
        return bool(rows)

    def append_snapshot(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        body = {key: value for key, value in snapshot.items() if key != "payload_sha256"}
        if (snapshot.get("schema_version") != SCHEMA_VERSION
                or hashlib.sha256(_canonical(body).encode()).hexdigest() != snapshot.get("payload_sha256")):
            raise ValueError("live_snapshot_integrity_failed")
        scope, day = snapshot["account_scope"], snapshot["business_date"]
        after = snapshot.get("previous_business_date") or ""
        values = [snapshot["account_scope"], snapshot["business_date"], snapshot["observation_sha256"],
                  snapshot["cash"], snapshot["unsettled_net"], snapshot["positions_value"], snapshot["nav"],
                  snapshot["net_external_flow"], snapshot["return_index"], snapshot["peak_return_index"],
                  snapshot["drawdown"], _canonical(snapshot["marks"]), snapshot["payload_sha256"],
                  self._now().isoformat()]
        self._execute(
            "INSERT INTO live_daily_snapshots_v1 (account_scope,business_date,observation_sha256,cash,unsettled_net,"
            "positions_value,nav,net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,"
            "created_at) SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,? WHERE (SELECT COALESCE(SUM(amount),0) "
            "FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>? "
            "AND kind IN ('deposit','withdrawal'))=? "
            "AND NOT EXISTS (SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date>?) "
            "AND (SELECT payload_sha256 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date<? "
            "ORDER BY business_date DESC LIMIT 1) IS ? "
            "ON CONFLICT(account_scope,business_date) DO NOTHING",
            [*values, scope, day, after, snapshot["net_external_flow"], scope, day, scope, day,
             snapshot.get("previous_payload_sha256")], 5.0)
        rows = self._query("SELECT payload_sha256 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date=?",
                           [scope, day], 5.0)
        if rows:
            if rows[0]["payload_sha256"] != snapshot["payload_sha256"]:
                raise RuntimeError("live_snapshot_conflict")
            return dict(snapshot)
        latest = self.previous_snapshot(scope, "9999-12-31")
        if latest is not None and str(latest["business_date"]) > day:
            raise RuntimeError("live_snapshot_out_of_order")
        if (latest or {}).get("payload_sha256") != snapshot.get("previous_payload_sha256"):
            raise RuntimeError("live_snapshot_previous_mismatch")
        # A flow was recorded after this snapshot read its window: rebuild it.
        raise RuntimeError("live_snapshot_flow_changed")


def verify_snapshot_row(
    row: Mapping[str, Any],
    previous_row: Mapping[str, Any] | None,
) -> tuple[bool, str | None]:
    """Recompute and verify payload_sha256 and invariants for a stored live_daily_snapshots_v1 row."""
    try:
        scope = _scope(row.get("account_scope"))
        business_date = _iso_day(row.get("business_date"), "business_date")
        obs_sha = str(row.get("observation_sha256") or "")
        payload_sha = str(row.get("payload_sha256") or "")
        if not _SHA256.fullmatch(obs_sha) or not _SHA256.fullmatch(payload_sha):
            return False, "live_pause_snapshot_sha_mismatch"
        cash = _finite(row.get("cash"), "cash")
        unsettled_net = _finite(row.get("unsettled_net"), "unsettled_net")
        positions_value = _finite(row.get("positions_value"), "positions_value")
        nav = _finite(row.get("nav"), "nav")
        net_external_flow = _finite(row.get("net_external_flow"), "net_external_flow")
        return_index = _finite(row.get("return_index"), "return_index")
        peak_return_index = _finite(row.get("peak_return_index"), "peak_return_index")
        drawdown = _finite(row.get("drawdown"), "drawdown")
        if (
            positions_value < 0
            or nav < 0
            or return_index <= 0
            or peak_return_index < return_index
            or drawdown > 0
        ):
            return False, "live_pause_snapshot_corrupt"
        raw_marks = row.get("marks_json")
        if isinstance(raw_marks, str):
            marks = json.loads(raw_marks)
        elif isinstance(raw_marks, Mapping):
            marks = dict(raw_marks)
        else:
            return False, "live_pause_snapshot_corrupt"
        if not isinstance(marks, Mapping):
            return False, "live_pause_snapshot_corrupt"
        prev_date: str | None = None
        prev_sha: str | None = None
        if previous_row is not None:
            prev_date = _iso_day(previous_row.get("business_date"), "previous_business_date")
            prev_sha = str(previous_row.get("payload_sha256") or "")
            if not _SHA256.fullmatch(prev_sha) or prev_date >= business_date:
                return False, "live_pause_snapshot_corrupt"
            if _scope(previous_row.get("account_scope")) != scope:
                return False, "live_pause_snapshot_corrupt"
        body = {
            "schema_version": SCHEMA_VERSION,
            "account_scope": scope,
            "business_date": business_date,
            "observation_sha256": obs_sha,
            "cash": cash,
            "unsettled_net": unsettled_net,
            "positions_value": positions_value,
            "nav": nav,
            "net_external_flow": net_external_flow,
            "return_index": return_index,
            "peak_return_index": peak_return_index,
            "drawdown": drawdown,
            "marks": dict(sorted(marks.items())),
            "previous_business_date": prev_date,
            "previous_payload_sha256": prev_sha,
        }
        expected = hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
        if expected != payload_sha:
            return False, "live_pause_snapshot_sha_mismatch"
        return True, None
    except Exception:
        return False, "live_pause_snapshot_corrupt"


def _whole_number(value: float) -> bool:
    return math.isfinite(value) and abs(value - round(value)) <= 1e-9


def compute_fills_cash_impact_and_rounding_tolerance(
    fills: Iterable[Mapping[str, Any]],
    fees: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Compute today's net cash impact from filled broker legs and exact integer rounding tolerance.

    Formula & source (Card #963 W3):
    - Commission per filled leg follows worker/src/lib/paperTradeMath.ts (`calcCommission`,
      contract `tw-equity-per-leg-floor-v1`):
        min_comm_i = min(1, fees.minCommission) if odd_lot else fees.minCommission
        raw_comm_i = V_i * fees.commission
        comm_i = max(floor(raw_comm_i), min_comm_i)
      Rounding bound: +1 NT$ per leg where raw_comm_i > min_comm_i and raw_comm_i is non-integer.
    - Securities transaction tax (sell legs only, Taiwan Securities Transaction Tax Act Art. 2;
      note worker/src/lib/paperTradeMath.ts `calcTax` uses `Math.round(value * rate)` while
      statutory broker settlement floors integer NT$):
        raw_tax_i = V_i * (fees.dayTradeTax if is_day_trade else fees.tax)
        tax_i = floor(raw_tax_i)
      Rounding bound: +1 NT$ per sell leg where raw_tax_i is non-integer (covers floor vs round/ceil).
    - Fractional notional (e.g. odd-lot shares * fractional tick price):
      Rounding bound: +1 NT$ per leg where V_i is non-integer.
    - Zero fills => tolerance is strictly 0 NT$ (never an arbitrary threshold).
    """
    filled_list = [dict(f) for f in fills if int(f.get("filled_shares") or 0) > 0]
    if not filled_list:
        return {
            "fills_net_cash": 0.0,
            "tolerance_twd": 0,
            "filled_leg_count": 0,
            "gross_buy_twd": 0.0,
            "gross_sell_twd": 0.0,
            "commission_twd": 0,
            "tax_twd": 0,
            "rounding_formula": "tw-equity-per-leg-floor-v1:sum(I[V_i not int] + I[c_i>min_i and c_i not int] + I[sell_i and tax_i not int])",
        }
    if not isinstance(fees, Mapping):
        raise ValueError("live_ledger_fees_unavailable")
    comm_rate = _finite(fees.get("commission"), "fees_commission")
    min_comm_cfg = _finite(fees.get("minCommission"), "fees_min_commission")
    tax_rate = _finite(fees.get("tax"), "fees_tax")
    day_trade_tax_rate = _finite(fees.get("dayTradeTax", tax_rate), "fees_day_trade_tax")
    if comm_rate < 0 or min_comm_cfg < 0 or tax_rate < 0 or day_trade_tax_rate < 0:
        raise ValueError("live_ledger_fees_invalid")

    fills_net_cash = 0.0
    tolerance_twd = 0
    gross_buy = 0.0
    gross_sell = 0.0
    total_comm = 0
    total_tax = 0

    for leg in filled_list:
        side = str(leg.get("side") or "").strip().lower()
        if side not in {"buy", "sell"}:
            raise ValueError("live_ledger_fill_side_invalid")
        shares = int(leg.get("filled_shares") or 0)
        price = _finite(leg.get("average_fill_price"), "fill_price")
        if shares <= 0 or price <= 0:
            raise ValueError("live_ledger_fill_invalid")
        lot_type = str(leg.get("lot_type") or ("odd_lot" if shares < 1000 and shares % 1000 != 0 else "board_lot")).strip().lower()
        notional = shares * price
        min_comm = min(1.0, min_comm_cfg) if lot_type == "odd_lot" else min_comm_cfg
        raw_comm = notional * comm_rate
        comm_int = int(max(math.floor(raw_comm), int(round(min_comm))))
        total_comm += comm_int

        if not _whole_number(notional):
            tolerance_twd += 1
        if raw_comm > min_comm and not _whole_number(raw_comm):
            tolerance_twd += 1

        if side == "buy":
            gross_buy += notional
            fills_net_cash -= (notional + comm_int)
        else:
            is_day_trade = bool(leg.get("is_day_trade"))
            raw_tax = notional * (day_trade_tax_rate if is_day_trade else tax_rate)
            tax_int = int(math.floor(raw_tax))
            total_tax += tax_int
            if not _whole_number(raw_tax):
                tolerance_twd += 1
            gross_sell += notional
            fills_net_cash += (notional - comm_int - tax_int)

    return {
        "fills_net_cash": fills_net_cash,
        "tolerance_twd": int(tolerance_twd),
        "filled_leg_count": len(filled_list),
        "gross_buy_twd": gross_buy,
        "gross_sell_twd": gross_sell,
        "commission_twd": total_comm,
        "tax_twd": total_tax,
        "rounding_formula": "tw-equity-per-leg-floor-v1:sum(I[V_i not int] + I[c_i>min_i and c_i not int] + I[sell_i and tax_i not int])",
    }


def _corporate_action_confirm_event_id(confirmation_id: str) -> str:
    return hashlib.sha256(
        f"{CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE}:{CORPORATE_ACTION_CONFIRMATION_SOURCE}:{confirmation_id}".encode("utf-8")
    ).hexdigest()


def _normalize_ex_rights_event_type(event_type: str) -> str:
    clean = str(event_type or "").strip().lower()
    if clean in {"subscription", "rights_issue"}:
        return "rights_issue"
    if clean in {"reverse_split", "capital_reduction"}:
        return "capital_reduction"
    return clean


def validate_corporate_action_confirmation(
    *,
    confirmation_id: str,
    account_scope: str,
    business_date: str,
    symbol: str,
    event_type: str,
    wei_approval_text: str,
    evidence_sha256: str,
    actor: str = "m1-c",
) -> dict[str, Any]:
    clean_id = str(confirmation_id or "").strip()
    if not clean_id or len(clean_id) > 128:
        raise ValueError("live_corporate_action_confirmation_id_invalid")
    scope = _scope(account_scope)
    day = _iso_day(business_date, "business_date")
    clean_symbol = str(symbol or "").strip()
    if not _SYMBOL_RE.fullmatch(clean_symbol):
        raise ValueError("live_corporate_action_confirmation_symbol_invalid")
    clean_type = _normalize_ex_rights_event_type(event_type)
    if clean_type not in CORPORATE_ACTION_CONFIRMATION_TYPES:
        raise ValueError("live_corporate_action_confirmation_event_type_invalid")
    clean_approval = str(wei_approval_text or "").strip()
    if not clean_approval or len(clean_approval) > 1000:
        raise ValueError("live_corporate_action_confirmation_approval_text_required")
    clean_sha = str(evidence_sha256 or "").strip().lower()
    if not _SHA256.fullmatch(clean_sha):
        raise ValueError("live_corporate_action_confirmation_evidence_invalid")
    clean_actor = str(actor or "").strip()
    if not clean_actor or len(clean_actor) > 160:
        raise ValueError("live_corporate_action_confirmation_actor_invalid")
    return {
        "confirmation_id": clean_id,
        "account_scope": scope,
        "business_date": day,
        "symbol": clean_symbol,
        "event_type": clean_type,
        "wei_approval_text": clean_approval,
        "evidence_sha256": clean_sha,
        "actor": clean_actor,
    }


def _parse_corporate_action_confirmation_row(row: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        payload = json.loads(str(row.get("payload_json") or "{}"))
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, Mapping):
        return None
    return {
        "event_id": row.get("event_id"),
        "event_time": row.get("event_time"),
        **dict(payload),
    }


def _filter_corporate_action_confirmations(
    rows: Iterable[Mapping[str, Any]],
    *,
    scope: str,
    business_date: str,
    after_date: str | None,
) -> list[dict[str, Any]]:
    matched: list[dict[str, Any]] = []
    for raw in rows:
        parsed = _parse_corporate_action_confirmation_row(raw)
        if not parsed or parsed.get("account_scope") != scope:
            continue
        conf_date = str(parsed.get("business_date") or "").strip()
        if not conf_date:
            continue
        if after_date is not None:
            if not (after_date < conf_date <= business_date):
                continue
        else:
            if conf_date > business_date:
                continue
        matched.append(parsed)
    return matched


def _partition_ex_rights_confirmations(
    day_events: list[dict[str, Any]],
    confirmations: Iterable[Mapping[str, Any]] | None,
    *,
    business_date: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split ex-rights/capital-action events into (confirmed, unconfirmed) using M1-c records."""
    conf_list = [dict(c) for c in (confirmations or []) if isinstance(c, Mapping)]
    confirmed: list[dict[str, Any]] = []
    unconfirmed: list[dict[str, Any]] = []
    for ev in day_events:
        ev_type = _normalize_ex_rights_event_type(str(ev.get("event_type") or ""))
        if ev_type not in _EX_RIGHTS_EVENT_TYPES and str(ev.get("event_type") or "") not in _EX_RIGHTS_EVENT_TYPES:
            continue
        ev_sym = str(ev.get("symbol") or "").strip()
        ev_date = str(ev.get("date") or business_date).strip()
        hit = next(
            (
                c
                for c in conf_list
                if str(c.get("symbol") or "").strip() == ev_sym
                and _normalize_ex_rights_event_type(str(c.get("event_type") or "")) == ev_type
                and str(c.get("business_date") or "").strip() in {business_date, ev_date}
                and bool(str(c.get("wei_approval_text") or "").strip())
            ),
            None,
        )
        if hit is not None:
            confirmed.append({
                **ev,
                "confirmation_id": hit.get("confirmation_id"),
                "confirmed_at": hit.get("confirmed_at") or hit.get("event_time"),
                "actor": hit.get("actor"),
                "evidence_sha256": hit.get("evidence_sha256"),
            })
        else:
            unconfirmed.append(ev)
    return confirmed, unconfirmed


def add_tw_trading_days(
    start_day: str,
    trading_days: int,
    is_holiday: Callable[[str], bool],
    *,
    max_lookahead_days: int = 60,
) -> str:
    """Advance `start_day` forward by `trading_days` TW trading days (skipping weekends & holidays)."""
    cursor = date.fromisoformat(_iso_day(start_day, "start_day"))
    remaining = int(trading_days)
    if remaining < 0:
        raise ValueError("live_ledger_trading_days_invalid")
    if remaining == 0:
        return cursor.isoformat()
    steps = 0
    while remaining > 0:
        steps += 1
        if steps > max_lookahead_days:
            raise RuntimeError("live_ledger_trading_calendar_unresolved")
        cursor = cursor + timedelta(days=1)
        if cursor.weekday() >= 5:
            continue
        iso = cursor.isoformat()
        if bool(is_holiday(iso)):
            continue
        remaining -= 1
    return cursor.isoformat()


def next_tw_trading_day(
    after_day: str,
    is_holiday: Callable[[str], bool] | None = None,
) -> str:
    """Return the next TW trading day strictly after `after_day` (skipping weekends & holidays)."""
    return add_tw_trading_days(after_day, 1, is_holiday or (lambda _day: False))


def _classify_corporate_actions(
    corporate_actions: Iterable[Mapping[str, Any]] | None,
    *,
    business_date: str,
    after_date: str | None = None,
) -> tuple[list[dict[str, Any]], bool, bool]:
    day_events: list[dict[str, Any]] = []
    has_dividend = False
    has_ex_rights = False
    for event in corporate_actions or []:
        if not isinstance(event, Mapping):
            continue
        event_date = str(event.get("date") or "").strip()
        if event_date:
            if after_date is not None:
                if not (after_date < event_date <= business_date):
                    continue
            elif event_date != business_date:
                continue
        event_type = str(event.get("event_type") or event.get("kind") or "").strip().lower()
        symbol = str(event.get("symbol") or "").strip()
        resolved_date = event_date or business_date
        if event_type in _DIVIDEND_EVENT_TYPES:
            has_dividend = True
            day_events.append({"symbol": symbol, "event_type": event_type, "date": resolved_date})
        elif event_type in _EX_RIGHTS_EVENT_TYPES:
            has_ex_rights = True
            day_events.append({"symbol": symbol, "event_type": _normalize_ex_rights_event_type(event_type), "date": resolved_date})
        elif event_type:
            day_events.append({"symbol": symbol, "event_type": event_type, "date": resolved_date})
    return day_events, has_dividend, has_ex_rights


def reconcile_live_day_one(
    *,
    observation: Mapping[str, Any],
    business_date: str,
    today_fills: Iterable[Mapping[str, Any]],
    fees: Mapping[str, Any] | None,
    corporate_actions: Iterable[Mapping[str, Any]] | None = None,
    is_holiday: Callable[[str], bool] | None = None,
    corporate_action_confirmations: Iterable[Mapping[str, Any]] | None = None,
    uncovered_corporate_action_symbols: Iterable[str] | None = None,
    recorded_cash_dividends: float = 0.0,
    recorded_commission_rebates: float = 0.0,
) -> dict[str, Any]:
    """F6 + CR r2 R2/R3/R5 Day-1 Cash/Unsettled Reconciliation (when no previous snapshot exists).

    On Day 1 after close, compute each fill's TW T+2 settlement date (skipping weekends & holidays)
    and compare ONLY unsettled fills (`settlement_date > business_date`) against broker unsettled
    receivables/payables. Already-settled older fills (`settlement_date <= business_date`) are
    already reflected in bank cash and are excluded from the unsettled check so Day-1 delayed by
    2+ trading days never deadlocks.
    """
    _iso_day(business_date, "business_date")
    holiday_fn = is_holiday or (lambda _day: False)
    today_cash = _finite(observation.get("bank_balance"), "cash")
    today_unsettled = pending_settlement_total(observation, business_date)
    recorded_dividends = _finite(recorded_cash_dividends, "recorded_cash_dividends")
    recorded_rebates = _finite(recorded_commission_rebates, "recorded_commission_rebates")

    unsettled_fills: list[dict[str, Any]] = []
    settled_excluded_count = 0
    for raw_fill in today_fills:
        fill = dict(raw_fill)
        if int(fill.get("filled_shares") or 0) <= 0:
            continue
        raw_trade_date = str(fill.get("trade_date") or "").strip()
        fill_trade_date = _iso_day(raw_trade_date, "fill_trade_date") if raw_trade_date else business_date
        settlement_date = add_tw_trading_days(fill_trade_date, 2, holiday_fn)
        if settlement_date > business_date:
            unsettled_fills.append(fill)
        else:
            settled_excluded_count += 1

    fill_math = compute_fills_cash_impact_and_rounding_tolerance(unsettled_fills, fees)
    expected_unsettled = float(fill_math["fills_net_cash"])
    diff = today_unsettled - expected_unsettled
    tolerance_twd = int(fill_math["tolerance_twd"])
    within_tolerance = abs(diff) <= tolerance_twd + 1e-9

    day_events, has_dividend, has_ex_rights = _classify_corporate_actions(
        corporate_actions, business_date=business_date, after_date=None
    )
    confirmed_ex_rights, unconfirmed_ex_rights = _partition_ex_rights_confirmations(
        day_events, corporate_action_confirmations, business_date=business_date
    )
    uncovered = sorted({str(s).strip() for s in (uncovered_corporate_action_symbols or ()) if str(s).strip()})

    base = {
        "business_date": business_date,
        "day_one": True,
        "today_cash": today_cash,
        "today_unsettled": today_unsettled,
        "expected_unsettled": expected_unsettled,
        "fills_net_cash": fill_math["fills_net_cash"],
        "recorded_cash_dividends": recorded_dividends,
        "recorded_commission_rebates": recorded_rebates,
        "diff_twd": diff,
        "tolerance_twd": tolerance_twd,
        "filled_leg_count": fill_math["filled_leg_count"],
        "settled_excluded_fill_count": settled_excluded_count,
        "rounding_formula": fill_math["rounding_formula"],
        "corporate_action_events": day_events,
        "confirmed_corporate_actions": confirmed_ex_rights,
        "unconfirmed_corporate_actions": unconfirmed_ex_rights,
        "uncovered_corporate_action_symbols": uncovered,
    }

    if day_events:
        if has_ex_rights:
            if unconfirmed_ex_rights:
                return {
                    **base,
                    "matched": False,
                    "close_allowed": False,
                    "reason": "live_ledger_corporate_action_pending_manual_confirmation",
                }
            if not within_tolerance:
                return {
                    **base,
                    "matched": False,
                    "close_allowed": False,
                    "reason": "live_ledger_cash_reconciliation_ex_rights_event",
                }
            return {
                **base,
                "matched": True,
                "close_allowed": True,
                "reason": "live_ledger_corporate_action_ex_rights_confirmed",
            }
        if has_dividend:
            if within_tolerance:
                reason = (
                    "live_ledger_cash_reconciliation_dividend_event_reconciled"
                    if recorded_dividends > 0
                    else "live_ledger_dividend_not_yet_settled"
                )
                return {**base, "matched": True, "close_allowed": True, "reason": reason}
            return {
                **base,
                "matched": False,
                "close_allowed": False,
                "reason": "live_ledger_cash_reconciliation_dividend_event",
            }

    if not within_tolerance:
        if uncovered:
            return {
                **base,
                "matched": False,
                "close_allowed": False,
                "reason": f"live_ledger_corporate_actions_symbol_not_covered:{','.join(uncovered)}",
            }
        return {
            **base,
            "matched": False,
            "close_allowed": False,
            "reason": "live_ledger_day1_unsettled_mismatch",
        }

    return {**base, "matched": True, "close_allowed": True, "reason": None}


def reconcile_live_cash(
    *,
    previous_snapshot: Mapping[str, Any],
    observation: Mapping[str, Any],
    business_date: str,
    recorded_cashflows: float,
    today_fills: Iterable[Mapping[str, Any]],
    fees: Mapping[str, Any] | None,
    corporate_actions: Iterable[Mapping[str, Any]] | None = None,
    recorded_cash_dividends: float = 0.0,
    recorded_commission_rebates: float = 0.0,
    corporate_action_confirmations: Iterable[Mapping[str, Any]] | None = None,
    uncovered_corporate_action_symbols: Iterable[str] | None = None,
    broker_alignments: Iterable[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """W3 + CR r2 Cash Reconciliation: today's broker cash vs
    (prev cash + fills + settlement + external flows + cash dividends + commission rebates).

    Conservation identity for T+2 Taiwan equities over (prev_snapshot_date, business_date]:
        expected_cash_t = prev_cash + fills_net_cash + (prev_unsettled - today_unsettled)
                          + recorded_cashflows + recorded_cash_dividends + recorded_commission_rebates
    """
    _iso_day(business_date, "business_date")
    prev_date = str(previous_snapshot.get("business_date") or "").strip() or None
    prev_cash = _finite(previous_snapshot.get("cash"), "previous_cash")
    prev_unsettled = _finite(previous_snapshot.get("unsettled_net"), "previous_unsettled")
    today_cash = _finite(observation.get("bank_balance"), "cash")
    today_unsettled = pending_settlement_total(observation, business_date)
    recorded_flow = _finite(recorded_cashflows, "recorded_cashflows")
    recorded_dividends = _finite(recorded_cash_dividends, "recorded_cash_dividends")
    recorded_rebates = _finite(recorded_commission_rebates, "recorded_commission_rebates")

    fill_math = compute_fills_cash_impact_and_rounding_tolerance(today_fills, fees)
    settlement_delta = prev_unsettled - today_unsettled
    expected_cash = (
        prev_cash
        + fill_math["fills_net_cash"]
        + settlement_delta
        + recorded_flow
        + recorded_dividends
        + recorded_rebates
    )
    diff = today_cash - expected_cash
    tolerance_twd = int(fill_math["tolerance_twd"])
    within_tolerance = abs(diff) <= tolerance_twd + 1e-9

    day_events, has_dividend, has_ex_rights = _classify_corporate_actions(
        corporate_actions, business_date=business_date, after_date=prev_date
    )
    confirmed_ex_rights, unconfirmed_ex_rights = _partition_ex_rights_confirmations(
        day_events, corporate_action_confirmations, business_date=business_date
    )
    uncovered = sorted({str(s).strip() for s in (uncovered_corporate_action_symbols or ()) if str(s).strip()})
    alignment_list = [dict(a) for a in (broker_alignments or ()) if isinstance(a, Mapping)]
    has_manual_sell_alignment = any(
        int(adj.get("delta_shares") or 0) < 0
        for rec in alignment_list
        for adj in (rec.get("adjustments") or [])
        if isinstance(adj, Mapping)
    )

    base = {
        "business_date": business_date,
        "previous_cash": prev_cash,
        "previous_unsettled": prev_unsettled,
        "today_cash": today_cash,
        "today_unsettled": today_unsettled,
        "settlement_delta": settlement_delta,
        "fills_net_cash": fill_math["fills_net_cash"],
        "recorded_cashflows": recorded_flow,
        "recorded_cash_dividends": recorded_dividends,
        "recorded_commission_rebates": recorded_rebates,
        "expected_cash": expected_cash,
        "diff_twd": diff,
        "tolerance_twd": tolerance_twd,
        "filled_leg_count": fill_math["filled_leg_count"],
        "rounding_formula": fill_math["rounding_formula"],
        "corporate_action_events": day_events,
        "confirmed_corporate_actions": confirmed_ex_rights,
        "unconfirmed_corporate_actions": unconfirmed_ex_rights,
        "uncovered_corporate_action_symbols": uncovered,
        "broker_alignments": alignment_list,
    }

    if day_events:
        if has_ex_rights:
            if unconfirmed_ex_rights:
                return {
                    **base,
                    "matched": False,
                    "close_allowed": False,
                    "reason": "live_ledger_corporate_action_pending_manual_confirmation",
                }
            if not within_tolerance:
                return {
                    **base,
                    "matched": False,
                    "close_allowed": False,
                    "reason": "live_ledger_cash_reconciliation_ex_rights_event",
                }
            return {
                **base,
                "matched": True,
                "close_allowed": True,
                "reason": "live_ledger_corporate_action_ex_rights_confirmed",
            }
        if has_dividend:
            if within_tolerance:
                reason = (
                    "live_ledger_cash_reconciliation_dividend_event_reconciled"
                    if recorded_dividends > 0
                    else "live_ledger_dividend_not_yet_settled"
                )
                return {**base, "matched": True, "close_allowed": True, "reason": reason}
            return {
                **base,
                "matched": False,
                "close_allowed": False,
                "reason": "live_ledger_cash_reconciliation_dividend_event",
            }

    if not within_tolerance:
        # W1: After an explicit broker-holdings alignment for an emergency manual sell (delta_shares < 0),
        # positive cash/unsettled proceeds from the manual sell reconcile without being treated as external deposit.
        if has_manual_sell_alignment and diff >= -tolerance_twd - 1e-9:
            return {
                **base,
                "matched": True,
                "close_allowed": True,
                "reason": "live_ledger_cash_reconciliation_broker_alignment_reconciled",
            }
        if uncovered:
            return {
                **base,
                "matched": False,
                "close_allowed": False,
                "reason": f"live_ledger_corporate_actions_symbol_not_covered:{','.join(uncovered)}",
            }
        return {
            **base,
            "matched": False,
            "close_allowed": False,
            "reason": "live_ledger_cash_reconciliation_mismatch",
        }

    return {**base, "matched": True, "close_allowed": True, "reason": None}


def previous_tw_trading_day(
    today: str,
    is_holiday: Callable[[str], bool],
    *,
    max_lookback_days: int = 20,
) -> str:
    """Return the immediately preceding TW trading day before `today` (skipping weekends & holidays)."""
    cursor = date.fromisoformat(_iso_day(today, "today"))
    for _ in range(max_lookback_days):
        cursor = cursor - timedelta(days=1)
        if cursor.weekday() >= 5:
            continue
        iso = cursor.isoformat()
        if bool(is_holiday(iso)):
            continue
        return iso
    raise RuntimeError("live_pause_previous_trading_day_unresolved")


def evaluate_live_drawdown_pause(
    *,
    live_config: Mapping[str, Any],
    ledger: Any,
    today: str,
    side: str,
    is_holiday: Callable[[str], bool],
    account_scope: str | None = None,
    current_nav: float | None = None,
    total_timeout_seconds: float | None = None,
) -> dict[str, Any]:
    """W4 Buy-Pause Check (runs at the same pre-buy gate as Card #926 trial authorization).

    Rules (SPEC §3 W4 + CR r1 F5):
    - pause.enabled == False: never blocks buys or sells.
    - pause.enabled == True:
      * Sells & stop-losses (side == 'sell'): NEVER blocked and NEVER incur any DB/KV wait.
      * Buys (side != 'sell'): blocked when daily loss or cumulative drawdown hits the configured
        line, OR when the previous trading day's snapshot is missing, stale, SHA-invalid, corrupt,
        unreadable, or exceeds total_timeout_seconds.
    - Zero hardcoded threshold numbers: thresholds come strictly from live_config['pause'].
    """
    side_lower = str(side or "").strip().lower()
    pause_cfg = live_config.get("pause") if isinstance(live_config, Mapping) else None
    enabled = bool(isinstance(pause_cfg, Mapping) and pause_cfg.get("enabled") is True)
    if not enabled:
        return {
            "allowed": True,
            "pause_enabled": False,
            "buy_paused": False,
            "reason": None,
            "latest_business_date": None,
            "expected_previous_trading_date": None,
            "daily_return": None,
            "drawdown": None,
        }

    # CR r1 F5: sells & stop-losses NEVER block or wait on ledger/KV reads.
    if side_lower == "sell":
        return {
            "allowed": True,
            "pause_enabled": True,
            "buy_paused": False,
            "reason": None,
            "latest_business_date": None,
            "expected_previous_trading_date": None,
            "daily_return": None,
            "drawdown": None,
        }

    def _evaluate_buy() -> dict[str, Any]:
        return _evaluate_live_drawdown_pause_buy(
            pause_cfg=pause_cfg,
            ledger=ledger,
            today=today,
            is_holiday=is_holiday,
            account_scope=account_scope,
            current_nav=current_nav,
        )

    if total_timeout_seconds is not None and float(total_timeout_seconds) > 0:
        try:
            return _run_with_timeout(_evaluate_buy, float(total_timeout_seconds))
        except TimeoutError:
            return {
                "allowed": False,
                "pause_enabled": True,
                "buy_paused": True,
                "reason": "live_pause_ledger_timeout",
                "latest_business_date": None,
                "expected_previous_trading_date": None,
                "daily_return": None,
                "drawdown": None,
            }
    return _evaluate_buy()


def _evaluate_live_drawdown_pause_buy(
    *,
    pause_cfg: Mapping[str, Any] | None,
    ledger: Any,
    today: str,
    is_holiday: Callable[[str], bool],
    account_scope: str | None = None,
    current_nav: float | None = None,
) -> dict[str, Any]:
    daily_loss_line = pause_cfg.get("daily_loss_pct") if isinstance(pause_cfg, Mapping) else None
    cum_dd_line = pause_cfg.get("cumulative_drawdown_pct") if isinstance(pause_cfg, Mapping) else None
    if daily_loss_line is None and cum_dd_line is None:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_thresholds_missing",
            "latest_business_date": None,
            "expected_previous_trading_date": None,
            "daily_return": None,
            "drawdown": None,
        }

    try:
        expected_prev = previous_tw_trading_day(today, is_holiday)
    except Exception:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_calendar_unavailable",
            "latest_business_date": None,
            "expected_previous_trading_date": None,
            "daily_return": None,
            "drawdown": None,
        }

    if ledger is None:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_ledger_unreadable",
            "latest_business_date": None,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }

    try:
        scope = account_scope or ledger.latest_account_scope(before_date=today)
        if not scope:
            return {
                "allowed": False,
                "pause_enabled": True,
                "buy_paused": True,
                "reason": "live_pause_previous_snapshot_missing",
                "latest_business_date": None,
                "expected_previous_trading_date": expected_prev,
                "daily_return": None,
                "drawdown": None,
            }
        recent = list(ledger.latest_two_snapshots(scope, before_date=today))
    except Exception:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_ledger_unreadable",
            "latest_business_date": None,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }

    if not recent:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_previous_snapshot_missing",
            "latest_business_date": None,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }

    latest = recent[0]
    prev_prev = recent[1] if len(recent) > 1 else None
    latest_date = str(latest.get("business_date") or "")

    if latest_date < expected_prev:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_previous_snapshot_stale",
            "latest_business_date": latest_date or None,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }
    if latest_date > expected_prev:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": "live_pause_snapshot_date_invalid",
            "latest_business_date": latest_date or None,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }

    valid, verify_err = verify_snapshot_row(latest, prev_prev)
    if not valid:
        return {
            "allowed": False,
            "pause_enabled": True,
            "buy_paused": True,
            "reason": verify_err or "live_pause_snapshot_sha_mismatch",
            "latest_business_date": latest_date,
            "expected_previous_trading_date": expected_prev,
            "daily_return": None,
            "drawdown": None,
        }

    latest_index = float(latest["return_index"])
    latest_peak = float(latest["peak_return_index"])
    latest_nav = float(latest["nav"])
    prev_daily_return = (
        (latest_index / float(prev_prev["return_index"]) - 1.0)
        if prev_prev is not None and float(prev_prev["return_index"]) > 0
        else (latest_index - 1.0)
    )
    prev_drawdown = float(latest["drawdown"])

    effective_daily_return = prev_daily_return
    effective_drawdown = prev_drawdown

    if (
        current_nav is not None
        and not isinstance(current_nav, bool)
        and isinstance(current_nav, (int, float))
        and math.isfinite(float(current_nav))
        and float(current_nav) > 0
        and latest_nav > 0
    ):
        try:
            today_flow = float(ledger.net_flow(scope, today, after=latest_date))
        except Exception:
            return {
                "allowed": False,
                "pause_enabled": True,
                "buy_paused": True,
                "reason": "live_pause_ledger_unreadable",
                "latest_business_date": latest_date,
                "expected_previous_trading_date": expected_prev,
                "daily_return": prev_daily_return,
                "drawdown": prev_drawdown,
            }
        intraday_growth = (float(current_nav) - today_flow) / latest_nav
        intraday_daily_return = intraday_growth - 1.0
        if intraday_growth <= 0:
            intraday_drawdown = -1.0
        else:
            intraday_index = latest_index * intraday_growth
            intraday_peak = max(latest_peak, intraday_index)
            intraday_drawdown = min(0.0, intraday_index / intraday_peak - 1.0)
        effective_daily_return = min(prev_daily_return, intraday_daily_return)
        effective_drawdown = min(prev_drawdown, intraday_drawdown)

    pause_reason: str | None = None
    if daily_loss_line is not None and effective_daily_return <= float(daily_loss_line) + DRAWDOWN_THRESHOLD_EPSILON:
        pause_reason = "live_pause_daily_loss_breached"
    elif cum_dd_line is not None and effective_drawdown <= float(cum_dd_line) + DRAWDOWN_THRESHOLD_EPSILON:
        pause_reason = "live_pause_cumulative_drawdown_breached"

    buy_paused = pause_reason is not None
    return {
        "allowed": not buy_paused,
        "pause_enabled": True,
        "buy_paused": buy_paused,
        "reason": pause_reason,
        "latest_business_date": latest_date,
        "expected_previous_trading_date": expected_prev,
        "daily_return": effective_daily_return,
        "drawdown": effective_drawdown,
    }


def live_ledger_advisory_lock_key(account_scope: str) -> int:
    """Deterministic signed 64-bit PostgreSQL advisory lock key scoped to account_scope (W5)."""
    scope = _scope(account_scope)
    digest = hashlib.sha256(f"{LIVE_LEDGER_ADVISORY_LOCK_NAMESPACE}:{scope}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


class PgLiveLedger:
    """PostgreSQL 16 LiveLedger with W5 pg_advisory_xact_lock(account_scope) and 5s lock_timeout.

    Per output/cloudsql-pg-native-cutover-20261225/SPEC.md & Card #963 W5:
    - Uses PG default READ COMMITTED isolation (never relies on REPEATABLE READ for concurrency).
    - Both `record_cash_flow` and `append_snapshot` acquire the same transaction-scoped advisory
      lock keyed on `account_scope` as the FIRST lock statement inside the transaction, with
      `SET LOCAL lock_timeout = '5s'`.
    - Lock timeout (SQLSTATE 55P03) fails closed with TimeoutError('live_ledger_lock_timeout').
    - All DML/SELECT SQL statements use static table names (search_path is scoped per transaction).
    """

    def __init__(
        self,
        *,
        connect: Callable[[], Any],
        schema: str | None = "execution",
        lock_timeout: str = LIVE_LEDGER_LOCK_TIMEOUT,
        now: Callable[[], datetime] | None = None,
        after_lock_hook: Callable[[str], None] | None = None,
    ) -> None:
        if not re.fullmatch(r"\d+(?:ms|s)", str(lock_timeout or "").strip()):
            raise ValueError("live_ledger_lock_timeout_invalid")
        if schema is not None and not _PG_IDENT.fullmatch(schema):
            raise ValueError("live_ledger_pg_schema_invalid")
        self._connect = connect
        self._schema = schema
        self._lock_timeout = str(lock_timeout).strip()
        self._now = now or (lambda: datetime.now(TW))
        self._after_lock_hook = after_lock_hook

    def _set_search_path(self, cur: Any) -> None:
        if self._schema:
            cur.execute(f'SET LOCAL search_path = "{self._schema}", pg_catalog')

    def _acquire_xact_lock(self, cur: Any, account_scope: str, op: str) -> int:
        lock_key = live_ledger_advisory_lock_key(account_scope)
        self._set_search_path(cur)
        cur.execute(f"SET LOCAL lock_timeout = '{self._lock_timeout}'")
        try:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key,))
        except Exception as exc:
            if getattr(exc, "sqlstate", None) == "55P03" or "lock timeout" in str(exc).lower():
                raise TimeoutError("live_ledger_lock_timeout") from exc
            raise
        if self._after_lock_hook is not None:
            self._after_lock_hook(op)
        return lock_key

    @staticmethod
    def _row_dict(cur: Any, row: Any) -> dict[str, Any]:
        if isinstance(row, Mapping):
            return dict(row)
        cols = [desc[0] for desc in cur.description]
        return dict(zip(cols, row))

    def _flow(self, flow_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
                    "FROM live_cash_flows_v1 WHERE flow_id=%s",
                    (flow_id,),
                )
                found = cur.fetchone()
                return self._row_dict(cur, found) if found is not None else None

    def record_cash_flow(
        self,
        *,
        flow_id: str,
        account_scope: str,
        flow_date: str,
        kind: str,
        amount: float,
        source: str,
        evidence_sha256: str,
    ) -> dict[str, Any]:
        flow_id = str(flow_id or "").strip()
        if not flow_id or len(flow_id) > 128:
            raise ValueError("live_cash_flow_id_invalid")
        flow_date = _iso_day(flow_date, "flow_date")
        amount = _finite(amount, "flow_amount")
        if not amount.is_integer():
            raise ValueError("live_cash_flow_amount_not_whole_twd")
        valid_sign = (
            (kind == "deposit" and amount > 0)
            or (kind == "withdrawal" and amount < 0)
            or (kind in {"cash_dividend", "commission_rebate"} and amount > 0)
        )
        if kind not in CASH_FLOW_KINDS or not valid_sign:
            raise ValueError("live_cash_flow_sign_invalid")
        if source not in {"wei_manual", "broker_statement"} or not _SHA256.fullmatch(str(evidence_sha256 or "")):
            raise ValueError("live_cash_flow_evidence_invalid")
        scope = _scope(account_scope)
        row = {
            "flow_id": flow_id,
            "account_scope": scope,
            "flow_date": flow_date,
            "kind": kind,
            "amount": amount,
            "source": source,
            "evidence_sha256": evidence_sha256,
        }
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._acquire_xact_lock(cur, scope, "record_cash_flow")
                cur.execute(
                    "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
                    "FROM live_cash_flows_v1 WHERE flow_id=%s",
                    (flow_id,),
                )
                found = cur.fetchone()
                existing = self._row_dict(cur, found) if found is not None else None
                if existing is None:
                    # CR r2 R5: Enforce closed-day guard for ALL cash-flow kinds (deposit, withdrawal,
                    # cash_dividend, commission_rebate) under pg_advisory_xact_lock(account_scope).
                    cur.execute(
                        "INSERT INTO live_cash_flows_v1 "
                        "(flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at) "
                        "SELECT %s,%s,%s,%s,%s,%s,%s,%s WHERE NOT EXISTS ("
                        "SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date>=%s) "
                        "ON CONFLICT(flow_id) DO NOTHING",
                        (*row.values(), self._now().isoformat(), scope, flow_date),
                    )
                    cur.execute(
                        "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
                        "FROM live_cash_flows_v1 WHERE flow_id=%s",
                        (flow_id,),
                    )
                    found = cur.fetchone()
                    existing = self._row_dict(cur, found) if found is not None else None
                    if existing is None:
                        cur.execute(
                            "SELECT business_date FROM live_daily_snapshots_v1 "
                            "WHERE account_scope=%s ORDER BY business_date DESC LIMIT 1",
                            (scope,),
                        )
                        latest = cur.fetchone()
                        if latest is not None and str(latest[0]) >= flow_date:
                            raise ValueError("live_cash_flow_date_already_closed")
                if existing is None or any(existing[key] != value for key, value in row.items()):
                    raise ValueError("live_cash_flow_conflict")
                conn.commit()
                return existing

    def get_corporate_action_confirmation(self, confirmation_id: str) -> dict[str, Any] | None:
        clean_id = str(confirmation_id or "").strip()
        if not clean_id:
            return None
        event_id = _corporate_action_confirm_event_id(clean_id)
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT event_id, event_time, exchange_sequence, payload_json "
                    "FROM broker_execution_events "
                    "WHERE event_id=%s AND event_type=%s AND source=%s AND event_status=%s LIMIT 1",
                    (
                        event_id,
                        CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                        CORPORATE_ACTION_CONFIRMATION_SOURCE,
                        CORPORATE_ACTION_CONFIRMATION_STATUS,
                    ),
                )
                row = cur.fetchone()
                return _parse_corporate_action_confirmation_row(self._row_dict(cur, row)) if row is not None else None

    def record_corporate_action_confirmation(
        self,
        *,
        confirmation_id: str,
        account_scope: str,
        business_date: str,
        symbol: str,
        event_type: str,
        wei_approval_text: str,
        evidence_sha256: str,
        actor: str = "m1-c",
    ) -> dict[str, Any]:
        """Append-only M1-c confirmation under pg_advisory_xact_lock(account_scope) + 5s lock_timeout (SA #1)."""
        validated = validate_corporate_action_confirmation(
            confirmation_id=confirmation_id,
            account_scope=account_scope,
            business_date=business_date,
            symbol=symbol,
            event_type=event_type,
            wei_approval_text=wei_approval_text,
            evidence_sha256=evidence_sha256,
            actor=actor,
        )
        scope = validated["account_scope"]
        event_id = _corporate_action_confirm_event_id(validated["confirmation_id"])
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._acquire_xact_lock(cur, scope, "record_corporate_action_confirmation")
                cur.execute(
                    "SELECT event_id, event_time, exchange_sequence, payload_json "
                    "FROM broker_execution_events "
                    "WHERE event_id=%s AND event_type=%s AND source=%s AND event_status=%s LIMIT 1",
                    (
                        event_id,
                        CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                        CORPORATE_ACTION_CONFIRMATION_SOURCE,
                        CORPORATE_ACTION_CONFIRMATION_STATUS,
                    ),
                )
                found = cur.fetchone()
                existing = _parse_corporate_action_confirmation_row(self._row_dict(cur, found)) if found is not None else None
                if existing is None:
                    confirmed_at = self._now().isoformat()
                    record = {
                        "schema_version": CORPORATE_ACTION_CONFIRMATION_SCHEMA_VERSION,
                        **validated,
                        "confirmed_at": confirmed_at,
                    }
                    cur.execute(
                        "INSERT INTO broker_execution_events "
                        "(event_id,intent_id,leg_id,broker_order_id,client_tag,event_type,"
                        "event_status,event_time,exchange_sequence,payload_json,source) "
                        "SELECT %s,NULL,NULL,NULL,NULL,%s,%s,%s,%s,%s,%s WHERE NOT EXISTS ("
                        "SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date>=%s) "
                        "ON CONFLICT(event_id) DO NOTHING",
                        (
                            event_id,
                            CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                            CORPORATE_ACTION_CONFIRMATION_STATUS,
                            confirmed_at,
                            validated["confirmation_id"],
                            _canonical(record),
                            CORPORATE_ACTION_CONFIRMATION_SOURCE,
                            scope,
                            validated["business_date"],
                        ),
                    )
                    cur.execute(
                        "SELECT event_id, event_time, exchange_sequence, payload_json "
                        "FROM broker_execution_events "
                        "WHERE event_id=%s AND event_type=%s AND source=%s AND event_status=%s LIMIT 1",
                        (
                            event_id,
                            CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                            CORPORATE_ACTION_CONFIRMATION_SOURCE,
                            CORPORATE_ACTION_CONFIRMATION_STATUS,
                        ),
                    )
                    found = cur.fetchone()
                    existing = _parse_corporate_action_confirmation_row(self._row_dict(cur, found)) if found is not None else None
                    if existing is None:
                        cur.execute(
                            "SELECT business_date FROM live_daily_snapshots_v1 "
                            "WHERE account_scope=%s ORDER BY business_date DESC LIMIT 1",
                            (scope,),
                        )
                        latest = cur.fetchone()
                        if latest is not None and str(latest[0]) >= validated["business_date"]:
                            raise ValueError("live_corporate_action_confirmation_date_already_closed")
                        raise RuntimeError("live_corporate_action_confirmation_not_persisted")
                if any(existing.get(k) != v for k, v in validated.items()):
                    raise ValueError("live_corporate_action_confirmation_conflict")
                conn.commit()
                return existing

    def list_corporate_action_confirmations(
        self,
        account_scope: str,
        business_date: str,
        *,
        after: str | None = None,
    ) -> list[dict[str, Any]]:
        scope = _scope(account_scope)
        day = _iso_day(business_date, "business_date")
        after_day = _iso_day(after, "after") if after is not None else None
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT event_id, event_time, exchange_sequence, payload_json "
                    "FROM broker_execution_events "
                    "WHERE event_type=%s AND source=%s AND event_status=%s "
                    "ORDER BY event_time ASC, received_at ASC, event_id ASC",
                    (
                        CORPORATE_ACTION_CONFIRMATION_EVENT_TYPE,
                        CORPORATE_ACTION_CONFIRMATION_SOURCE,
                        CORPORATE_ACTION_CONFIRMATION_STATUS,
                    ),
                )
                rows = [self._row_dict(cur, row) for row in cur.fetchall()]
                return _filter_corporate_action_confirmations(rows, scope=scope, business_date=day, after_date=after_day)

    def net_flow(self, account_scope: str, business_date: str, *, after: str | None) -> float:
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                    "WHERE account_scope=%s AND flow_date<=%s AND flow_date>%s "
                    "AND kind IN ('deposit','withdrawal')",
                    (_scope(account_scope), business_date, after or ""),
                )
                row = cur.fetchone()
                return _finite(row[0] if row else 0, "flow_total")

    def cash_dividends_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                    "WHERE account_scope=%s AND flow_date<=%s AND flow_date>%s "
                    "AND kind='cash_dividend'",
                    (_scope(account_scope), business_date, after or ""),
                )
                row = cur.fetchone()
                return _finite(row[0] if row else 0, "cash_dividend_total")

    def commission_rebates_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
                    "WHERE account_scope=%s AND flow_date<=%s AND flow_date>%s "
                    "AND kind='commission_rebate'",
                    (_scope(account_scope), business_date, after or ""),
                )
                row = cur.fetchone()
                return _finite(row[0] if row else 0, "commission_rebate_total")

    def previous_snapshot(self, account_scope: str, business_date: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date<%s "
                    "ORDER BY business_date DESC LIMIT 1",
                    (_scope(account_scope), _iso_day(business_date, "business_date")),
                )
                row = cur.fetchone()
                return self._row_dict(cur, row) if row is not None else None

    def snapshot_for_date(self, account_scope: str, business_date: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute(
                    "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date=%s LIMIT 1",
                    (_scope(account_scope), _iso_day(business_date, "business_date")),
                )
                row = cur.fetchone()
                return self._row_dict(cur, row) if row is not None else None

    def latest_two_snapshots(self, account_scope: str, *, before_date: str | None = None) -> list[dict[str, Any]]:
        scope = _scope(account_scope)
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                if before_date is not None:
                    cur.execute(
                        "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date<%s "
                        "ORDER BY business_date DESC LIMIT 2",
                        (scope, _iso_day(before_date, "business_date")),
                    )
                else:
                    cur.execute(
                        "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=%s "
                        "ORDER BY business_date DESC LIMIT 2",
                        (scope,),
                    )
                return [self._row_dict(cur, row) for row in cur.fetchall()]

    def latest_account_scope(self, *, before_date: str | None = None) -> str | None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                if before_date is not None:
                    cur.execute(
                        "SELECT account_scope FROM live_daily_snapshots_v1 WHERE business_date<%s "
                        "ORDER BY business_date DESC, created_at DESC LIMIT 1",
                        (_iso_day(before_date, "business_date"),),
                    )
                else:
                    cur.execute(
                        "SELECT account_scope FROM live_daily_snapshots_v1 "
                        "ORDER BY business_date DESC, created_at DESC LIMIT 1",
                    )
                row = cur.fetchone()
                return str(row[0]) if row and row[0] else None

    def has_any_snapshot(self) -> bool:
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._set_search_path(cur)
                cur.execute("SELECT 1 FROM live_daily_snapshots_v1 LIMIT 1")
                return cur.fetchone() is not None

    def append_snapshot(self, snapshot: Mapping[str, Any]) -> dict[str, Any]:
        body = {key: value for key, value in snapshot.items() if key != "payload_sha256"}
        if (
            snapshot.get("schema_version") != SCHEMA_VERSION
            or hashlib.sha256(_canonical(body).encode()).hexdigest() != snapshot.get("payload_sha256")
        ):
            raise ValueError("live_snapshot_integrity_failed")
        scope, day = snapshot["account_scope"], snapshot["business_date"]
        after = snapshot.get("previous_business_date") or ""
        values = (
            snapshot["account_scope"],
            snapshot["business_date"],
            snapshot["observation_sha256"],
            snapshot["cash"],
            snapshot["unsettled_net"],
            snapshot["positions_value"],
            snapshot["nav"],
            snapshot["net_external_flow"],
            snapshot["return_index"],
            snapshot["peak_return_index"],
            snapshot["drawdown"],
            _canonical(snapshot["marks"]),
            snapshot["payload_sha256"],
            self._now().isoformat(),
        )
        with self._connect() as conn:
            with conn.cursor() as cur:
                self._acquire_xact_lock(cur, scope, "append_snapshot")
                cur.execute(
                    "INSERT INTO live_daily_snapshots_v1 "
                    "(account_scope,business_date,observation_sha256,cash,unsettled_net,positions_value,nav,"
                    "net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,created_at) "
                    "SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s "
                    "WHERE (SELECT COALESCE(SUM(amount),0) FROM live_cash_flows_v1 "
                    "WHERE account_scope=%s AND flow_date<=%s AND flow_date>%s "
                    "AND kind IN ('deposit','withdrawal'))=%s "
                    "AND NOT EXISTS (SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date>%s) "
                    "AND (SELECT payload_sha256 FROM live_daily_snapshots_v1 WHERE account_scope=%s AND business_date<%s "
                    "ORDER BY business_date DESC LIMIT 1) IS NOT DISTINCT FROM %s "
                    "ON CONFLICT(account_scope,business_date) DO NOTHING",
                    (
                        *values,
                        scope,
                        day,
                        after,
                        snapshot["net_external_flow"],
                        scope,
                        day,
                        scope,
                        day,
                        snapshot.get("previous_payload_sha256"),
                    ),
                )
                cur.execute(
                    "SELECT payload_sha256 FROM live_daily_snapshots_v1 "
                    "WHERE account_scope=%s AND business_date=%s",
                    (scope, day),
                )
                row = cur.fetchone()
                if row is not None:
                    if row[0] != snapshot["payload_sha256"]:
                        raise RuntimeError("live_snapshot_conflict")
                    conn.commit()
                    return dict(snapshot)
                cur.execute(
                    "SELECT business_date, payload_sha256 FROM live_daily_snapshots_v1 "
                    "WHERE account_scope=%s ORDER BY business_date DESC LIMIT 1",
                    (scope,),
                )
                latest = cur.fetchone()
                if latest is not None and str(latest[0]) > day:
                    raise RuntimeError("live_snapshot_out_of_order")
                if (latest[1] if latest is not None else None) != snapshot.get("previous_payload_sha256"):
                    raise RuntimeError("live_snapshot_previous_mismatch")
                raise RuntimeError("live_snapshot_flow_changed")
