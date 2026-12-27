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
from datetime import date, datetime
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from services.pg_native_routing import (
    DualSql,
    FlowRoutingContext,
    active_routing_engine,
    current_flow_routing,
    routed_pg_transaction,
    routed_query,
)


# Card #980: Shared lock for NAV close (append_snapshot), cash flows/dividends/rebates
# (record_cash_flow), and alignment/corporate actions (live_position_alignment.align_ledger_with_broker).
LIVE_LEDGER_AND_NAV_PG_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
LIVE_LEDGER_AND_NAV_PG_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))"
)

_LIVE_LEDGER_CASH_FLOW_COLS = (
    "flow_id, account_scope, flow_date, kind, amount, source, evidence_sha256, recorded_at"
)
_LIVE_LEDGER_SNAPSHOT_COLS = (
    "account_scope, business_date, observation_sha256, cash, unsettled_net, positions_value, "
    "nav, net_external_flow, return_index, peak_return_index, drawdown, marks_json, "
    "payload_sha256, created_at"
)

_LEDGER_SQL_INSERT_EXTERNAL_FLOW = DualSql(
    statement_id="exec.live_cash_flows.insert_external",
    d1_sql=(
        "INSERT INTO live_cash_flows_v1 (flow_id,account_scope,flow_date,kind,amount,source,"
        "evidence_sha256,recorded_at) SELECT ?,?,?,?,?,?,?,? WHERE NOT EXISTS ("
        "SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date>=?) "
        "ON CONFLICT(flow_id) DO NOTHING"
    ),
    pg_sql=(
        "INSERT INTO execution.live_cash_flows_v1 "
        "(flow_id, account_scope, flow_date, kind, amount, source, evidence_sha256, recorded_at) "
        "SELECT $1, $2, $3, $4, $5, $6, $7, $8 "
        "WHERE NOT EXISTS ("
        "SELECT 1 FROM execution.live_daily_snapshots_v1 "
        "WHERE account_scope = $9 AND business_date >= $10"
        ") ON CONFLICT (flow_id) DO NOTHING"
    ),
)

_LEDGER_SQL_INSERT_RETURN_FLOW = DualSql(
    statement_id="exec.live_cash_flows.insert_return_flow",
    d1_sql=(
        "INSERT INTO live_cash_flows_v1 (flow_id,account_scope,flow_date,kind,amount,source,"
        "evidence_sha256,recorded_at) VALUES (?,?,?,?,?,?,?,?) "
        "ON CONFLICT(flow_id) DO NOTHING"
    ),
    pg_sql=(
        "INSERT INTO execution.live_cash_flows_v1 "
        "(flow_id, account_scope, flow_date, kind, amount, source, evidence_sha256, recorded_at) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8) "
        "ON CONFLICT (flow_id) DO NOTHING"
    ),
)

_LEDGER_SQL_GET_FLOW = DualSql(
    statement_id="exec.live_cash_flows.get",
    d1_sql=(
        "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
        "FROM live_cash_flows_v1 WHERE flow_id=?"
    ),
    pg_sql=(
        f"SELECT {_LIVE_LEDGER_CASH_FLOW_COLS} "
        "FROM execution.live_cash_flows_v1 WHERE flow_id = $1"
    ),
)

_LEDGER_SQL_NET_FLOW = DualSql(
    statement_id="exec.live_cash_flows.net_external",
    d1_sql=(
        "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
        "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "AND kind IN ('deposit','withdrawal')"
    ),
    pg_sql=(
        "SELECT COALESCE(SUM(amount), 0) AS total FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $1 AND flow_date <= $2 AND flow_date > $3 "
        "AND kind IN ('deposit', 'withdrawal')"
    ),
)

_LEDGER_SQL_DIVIDENDS_TOTAL = DualSql(
    statement_id="exec.live_cash_flows.cash_dividends_total",
    d1_sql=(
        "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
        "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "AND kind='cash_dividend'"
    ),
    pg_sql=(
        "SELECT COALESCE(SUM(amount), 0) AS total FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $1 AND flow_date <= $2 AND flow_date > $3 "
        "AND kind = 'cash_dividend'"
    ),
)

_LEDGER_SQL_REBATES_TOTAL = DualSql(
    statement_id="exec.live_cash_flows.commission_rebates_total",
    d1_sql=(
        "SELECT COALESCE(SUM(amount),0) AS total FROM live_cash_flows_v1 "
        "WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "AND kind='commission_rebate'"
    ),
    pg_sql=(
        "SELECT COALESCE(SUM(amount), 0) AS total FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $1 AND flow_date <= $2 AND flow_date > $3 "
        "AND kind = 'commission_rebate'"
    ),
)

_LEDGER_SQL_LIST_FLOWS_ALL = DualSql(
    statement_id="exec.live_cash_flows.list_all",
    d1_sql=(
        "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
        "FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC"
    ),
    pg_sql=(
        f"SELECT {_LIVE_LEDGER_CASH_FLOW_COLS} "
        "FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $1 AND flow_date <= $2 AND flow_date > $3 "
        "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC"
    ),
)

_LEDGER_SQL_LIST_FLOWS_BY_KINDS = DualSql(
    statement_id="exec.live_cash_flows.list_by_kinds",
    d1_sql=(
        "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
        "FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "AND kind IN (?) "
        "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC"
    ),
    pg_sql=(
        f"SELECT {_LIVE_LEDGER_CASH_FLOW_COLS} "
        "FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $1 AND flow_date <= $2 AND flow_date > $3 "
        "AND kind = ANY($4::text[]) "
        "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC"
    ),
)

_LEDGER_SQL_PREVIOUS_SNAPSHOT = DualSql(
    statement_id="exec.live_daily_snapshots.previous",
    d1_sql=(
        "SELECT * FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date<? "
        "ORDER BY business_date DESC LIMIT 1"
    ),
    pg_sql=(
        f"SELECT {_LIVE_LEDGER_SNAPSHOT_COLS} FROM execution.live_daily_snapshots_v1 "
        "WHERE account_scope = $1 AND business_date < $2 "
        "ORDER BY business_date DESC, account_scope DESC LIMIT 1"
    ),
)

_LEDGER_SQL_APPEND_SNAPSHOT = DualSql(
    statement_id="exec.live_daily_snapshots.append",
    d1_sql=(
        "INSERT INTO live_daily_snapshots_v1 (account_scope,business_date,observation_sha256,cash,unsettled_net,"
        "positions_value,nav,net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,"
        "created_at) SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,? WHERE (SELECT COALESCE(SUM(amount),0) "
        "FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>? "
        "AND kind IN ('deposit','withdrawal'))=? "
        "AND NOT EXISTS (SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date>?) "
        "AND (SELECT payload_sha256 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date<? "
        "ORDER BY business_date DESC LIMIT 1) IS ? "
        "ON CONFLICT(account_scope,business_date) DO NOTHING"
    ),
    pg_sql=(
        "INSERT INTO execution.live_daily_snapshots_v1 "
        "(account_scope, business_date, observation_sha256, cash, unsettled_net, "
        "positions_value, nav, net_external_flow, return_index, peak_return_index, drawdown, "
        "marks_json, payload_sha256, created_at) "
        "SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14 "
        "WHERE (SELECT COALESCE(SUM(amount), 0) "
        "FROM execution.live_cash_flows_v1 "
        "WHERE account_scope = $15 AND flow_date <= $16 AND flow_date > $17 "
        "AND kind IN ('deposit', 'withdrawal')) = $18::double precision "
        "AND NOT EXISTS ("
        "SELECT 1 FROM execution.live_daily_snapshots_v1 "
        "WHERE account_scope = $19 AND business_date > $20"
        ") "
        "AND (SELECT payload_sha256 FROM execution.live_daily_snapshots_v1 "
        "WHERE account_scope = $21 AND business_date < $22 "
        "ORDER BY business_date DESC, account_scope DESC LIMIT 1) IS NOT DISTINCT FROM $23::text "
        "ON CONFLICT (account_scope, business_date) DO NOTHING"
    ),
)

_LEDGER_SQL_GET_SNAPSHOT_SHA = DualSql(
    statement_id="exec.live_daily_snapshots.get_sha",
    d1_sql="SELECT payload_sha256 FROM live_daily_snapshots_v1 WHERE account_scope=? AND business_date=?",
    pg_sql=(
        "SELECT payload_sha256 FROM execution.live_daily_snapshots_v1 "
        "WHERE account_scope = $1 AND business_date = $2"
    ),
)

LIVE_LEDGER_DUAL_SQLS: tuple[DualSql, ...] = (
    _LEDGER_SQL_INSERT_EXTERNAL_FLOW,
    _LEDGER_SQL_INSERT_RETURN_FLOW,
    _LEDGER_SQL_GET_FLOW,
    _LEDGER_SQL_NET_FLOW,
    _LEDGER_SQL_DIVIDENDS_TOTAL,
    _LEDGER_SQL_REBATES_TOTAL,
    _LEDGER_SQL_LIST_FLOWS_ALL,
    _LEDGER_SQL_LIST_FLOWS_BY_KINDS,
    _LEDGER_SQL_PREVIOUS_SNAPSHOT,
    _LEDGER_SQL_APPEND_SNAPSHOT,
    _LEDGER_SQL_GET_SNAPSHOT_SHA,
)


SCHEMA_VERSION = "live-daily-snapshot-v1"
TW = ZoneInfo("Asia/Taipei")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_HHMM = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])(?::([0-5][0-9]))?")
EXTERNAL_CASH_FLOW_KINDS = frozenset({"deposit", "withdrawal"})
CASH_FLOW_KINDS = frozenset({"deposit", "withdrawal", "cash_dividend", "commission_rebate"})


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
    return sum(_finite(row.get("net_amount"), "settlement_amount")
               for row in observation.get("settlements") or []
               if (settled := date.fromisoformat(str(row.get("date")))) > day
               or (include_business_date and settled == day))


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
        routing: FlowRoutingContext | None = None,
    ):
        if (query is None) != (execute is None):
            raise ValueError("both_live_ledger_transports_required")
        self._query = query
        self._execute = execute
        self._now = now or (lambda: datetime.now(TW))
        self._routing = routing if routing is not None else current_flow_routing()

    def _d1_transports(self) -> tuple[Callable, Callable]:
        if self._query is None or self._execute is None:
            from services.d1_domain_client import D1DataDomain, DomainD1Client

            client = DomainD1Client(D1DataDomain.EXECUTION, require_specific=True)
            self._query, self._execute = client.query, client.execute
        return self._query, self._execute

    def _run_query(self, dual_sql: DualSql, params: list[Any], timeout: float = 5.0) -> list[dict[str, Any]]:
        if active_routing_engine("execution", routing=self._routing) == "d1":
            d1_query, _ = self._d1_transports()
            return routed_query(
                "execution",
                lambda sql, p=None: d1_query(sql, p, timeout),
                dual_sql,
                params,
                routing=self._routing,
                timeout=timeout,
            )
        return routed_query(
            "execution",
            lambda _sql, _p=None: [],
            dual_sql,
            params,
            routing=self._routing,
            timeout=timeout,
        )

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
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_ledger.lock_timeout")
                tx.query(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL, (), statement_id="exec.live_ledger.lock")
                existing_rows = tx.query(
                    _LEDGER_SQL_GET_FLOW.pg_sql,
                    [flow_id],
                    statement_id=_LEDGER_SQL_GET_FLOW.statement_id,
                )
                existing = dict(existing_rows[0]) if existing_rows else None
                if existing is None:
                    recorded_at = self._now().isoformat()
                    if kind in EXTERNAL_CASH_FLOW_KINDS:
                        tx.execute(
                            _LEDGER_SQL_INSERT_EXTERNAL_FLOW.pg_sql,
                            [*row.values(), recorded_at, row["account_scope"], flow_date],
                            statement_id=_LEDGER_SQL_INSERT_EXTERNAL_FLOW.statement_id,
                        )
                        existing_rows = tx.query(
                            _LEDGER_SQL_GET_FLOW.pg_sql,
                            [flow_id],
                            statement_id=_LEDGER_SQL_GET_FLOW.statement_id,
                        )
                        existing = dict(existing_rows[0]) if existing_rows else None
                        if existing is None:
                            latest_rows = tx.query(
                                _LEDGER_SQL_PREVIOUS_SNAPSHOT.pg_sql,
                                [row["account_scope"], "9999-12-31"],
                                statement_id=_LEDGER_SQL_PREVIOUS_SNAPSHOT.statement_id,
                            )
                            latest = dict(latest_rows[0]) if latest_rows else None
                            if latest is not None and str(latest["business_date"]) >= flow_date:
                                raise ValueError("live_cash_flow_date_already_closed")
                    else:
                        tx.execute(
                            _LEDGER_SQL_INSERT_RETURN_FLOW.pg_sql,
                            [*row.values(), recorded_at],
                            statement_id=_LEDGER_SQL_INSERT_RETURN_FLOW.statement_id,
                        )
                        existing_rows = tx.query(
                            _LEDGER_SQL_GET_FLOW.pg_sql,
                            [flow_id],
                            statement_id=_LEDGER_SQL_GET_FLOW.statement_id,
                        )
                        existing = dict(existing_rows[0]) if existing_rows else None
                if existing is None or any(existing[key] != value for key, value in row.items()):
                    raise ValueError("live_cash_flow_conflict")
                return existing

        _, d1_execute = self._d1_transports()
        existing = self._flow(flow_id)
        if existing is None:
            if kind in EXTERNAL_CASH_FLOW_KINDS:
                # One statement: an external flow dated on or before a day whose snapshot
                # already fixed its return would never enter any return index, so it is refused.
                d1_execute(
                    _LEDGER_SQL_INSERT_EXTERNAL_FLOW.d1_sql,
                    [*row.values(), self._now().isoformat(), row["account_scope"], flow_date], 5.0)
                existing = self._flow(flow_id)
                latest = self.previous_snapshot(row["account_scope"], "9999-12-31") if existing is None else None
                if latest is not None and str(latest["business_date"]) >= flow_date:
                    raise ValueError("live_cash_flow_date_already_closed")
            else:
                # cash_dividend / commission_rebate are NOT external cash flows (count toward
                # return and never alter net_external_flow), so append-only recording stays open
                # for cash reconciliation.
                d1_execute(
                    _LEDGER_SQL_INSERT_RETURN_FLOW.d1_sql,
                    [*row.values(), self._now().isoformat()], 5.0)
                existing = self._flow(flow_id)
        if existing is None or any(existing[key] != value for key, value in row.items()):
            raise ValueError("live_cash_flow_conflict")
        return existing

    def _flow(self, flow_id: str) -> dict[str, Any] | None:
        rows = self._run_query(_LEDGER_SQL_GET_FLOW, [flow_id], 5.0)
        return dict(rows[0]) if rows else None

    def net_flow(self, account_scope: str, business_date: str, *, after: str | None) -> float:
        """External flows ('deposit','withdrawal') in (after, business_date].

        Excludes 'cash_dividend' and 'commission_rebate' so TWR return index treats
        them as portfolio return.
        """
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._run_query(
            _LEDGER_SQL_NET_FLOW,
            [_scope(account_scope), business_date, after or ""],
            5.0,
        )
        return _finite(rows[0]["total"] if rows else 0, "flow_total")

    def cash_dividends_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        """Total 'cash_dividend' amount in (after, business_date] for cash reconciliation."""
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._run_query(
            _LEDGER_SQL_DIVIDENDS_TOTAL,
            [_scope(account_scope), business_date, after or ""],
            5.0,
        )
        return _finite(rows[0]["total"] if rows else 0, "cash_dividend_total")

    def commission_rebates_total(self, account_scope: str, business_date: str, *, after: str | None = None) -> float:
        """Total 'commission_rebate' amount in (after, business_date] for cash reconciliation."""
        business_date = _iso_day(business_date, "business_date")
        if after is not None and _iso_day(after, "after") >= business_date:
            raise ValueError("live_ledger_flow_window_invalid")
        rows = self._run_query(
            _LEDGER_SQL_REBATES_TOTAL,
            [_scope(account_scope), business_date, after or ""],
            5.0,
        )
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
        scope = _scope(account_scope)
        after_str = after or ""
        if kinds is None:
            rows = self._run_query(_LEDGER_SQL_LIST_FLOWS_ALL, [scope, business_date, after_str], 5.0)
            return [dict(row) for row in rows]
        selected = sorted(str(k) for k in kinds)
        if not selected or any(k not in CASH_FLOW_KINDS for k in selected):
            raise ValueError("live_cash_flow_kind_invalid")
        if active_routing_engine("execution", routing=self._routing) == "pg":
            rows = self._run_query(
                _LEDGER_SQL_LIST_FLOWS_BY_KINDS,
                [scope, business_date, after_str, selected],
                5.0,
            )
            return [dict(row) for row in rows]
        d1_query, _ = self._d1_transports()
        placeholders = ",".join("?" for _ in selected)
        params: list[Any] = [scope, business_date, after_str, *selected]
        rows = d1_query(
            "SELECT flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at "
            f"FROM live_cash_flows_v1 WHERE account_scope=? AND flow_date<=? AND flow_date>? AND kind IN ({placeholders}) "
            "ORDER BY flow_date ASC, recorded_at ASC, flow_id ASC",
            params,
            5.0,
        )
        return [dict(row) for row in rows]

    def previous_snapshot(self, account_scope: str, business_date: str) -> dict[str, Any] | None:
        rows = self._run_query(
            _LEDGER_SQL_PREVIOUS_SNAPSHOT,
            [_scope(account_scope), _iso_day(business_date, "business_date")],
            5.0,
        )
        return dict(rows[0]) if rows else None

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
        params = [
            *values, scope, day, after, snapshot["net_external_flow"], scope, day, scope, day,
            snapshot.get("previous_payload_sha256"),
        ]
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_ledger.lock_timeout")
                tx.query(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL, (), statement_id="exec.live_ledger.lock")
                tx.execute(
                    _LEDGER_SQL_APPEND_SNAPSHOT.pg_sql,
                    params,
                    statement_id=_LEDGER_SQL_APPEND_SNAPSHOT.statement_id,
                )
                rows = tx.query(
                    _LEDGER_SQL_GET_SNAPSHOT_SHA.pg_sql,
                    [scope, day],
                    statement_id=_LEDGER_SQL_GET_SNAPSHOT_SHA.statement_id,
                )
                if rows:
                    if rows[0]["payload_sha256"] != snapshot["payload_sha256"]:
                        raise RuntimeError("live_snapshot_conflict")
                    return dict(snapshot)
                latest_rows = tx.query(
                    _LEDGER_SQL_PREVIOUS_SNAPSHOT.pg_sql,
                    [scope, "9999-12-31"],
                    statement_id=_LEDGER_SQL_PREVIOUS_SNAPSHOT.statement_id,
                )
                latest = dict(latest_rows[0]) if latest_rows else None
                if latest is not None and str(latest["business_date"]) > day:
                    raise RuntimeError("live_snapshot_out_of_order")
                if (latest or {}).get("payload_sha256") != snapshot.get("previous_payload_sha256"):
                    raise RuntimeError("live_snapshot_previous_mismatch")
                raise RuntimeError("live_snapshot_flow_changed")

        _, d1_execute = self._d1_transports()
        d1_execute(_LEDGER_SQL_APPEND_SNAPSHOT.d1_sql, params, 5.0)
        rows = self._run_query(_LEDGER_SQL_GET_SNAPSHOT_SHA, [scope, day], 5.0)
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
