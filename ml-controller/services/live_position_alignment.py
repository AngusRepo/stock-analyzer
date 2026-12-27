"""Single shared broker-holdings <-> system-execution-ledger computation & alignment.

Shared by:
- PR #913 (Card #162): Live intake + Execution gateway sell/buy guards & verification
- PR #917 (Card #964): Pre-resume alignment gate after manual pause / emergency manual sell
- PR #916 (Card #963): Daily close reconciliation (W1/W2)

Wei 2026-12-26 AQ rules:
1. This live brokerage account is dedicated exclusively to algorithmic trading.
2. Sell cap (for any symbol the system has a buy record for) uses broker actual holdings
   minus open sells, so an under-counted ledger (late fill callback / transient D1 write
   failure) never blocks a stop-loss.
3. Ledger is for verification/reconciliation: any ledger != broker mismatch, unexpected
   broker holding without a system buy record, overfilled leg, or unreconciled prior-day
   leg blocks buys and alerts.
4. Zero system buy record: never sell, block buys, and alert.
5. Append-only broker alignment snapshots are stored in existing `broker_execution_events`
   (`event_type='RECOVERY'`, `source='broker_holdings_alignment'`, `event_status='aligned'`)
   so zero schema migrations are required.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Mapping

from services.broker_execution_contract import CLOCK_SKEW_SECONDS, TERMINAL_LEG_STATES, canonical_json, parse_time


QueryFn = Callable[[str, list[Any] | None, float], list[dict[str, Any]]]
ExecuteFn = Callable[[str, list[Any] | None, float], dict[str, Any]]

ALIGNMENT_SCHEMA_VERSION = "live-position-alignment-v1"
ALIGNMENT_EVENT_TYPE = "RECOVERY"
ALIGNMENT_EVENT_SOURCE = "broker_holdings_alignment"
ALIGNMENT_EVENT_STATUS = "aligned"
ALIGNMENT_KINDS = frozenset({"manual_sell", "stock_dividend", "capital_reduction", "reconciliation"})

_ACTIVE_OPEN_LEG_STATES = frozenset({"RESERVED", "SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "UNKNOWN"})
_SYSTEM_BUY_REACHED_STATES = frozenset({"SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED", "UNKNOWN"})
# Next-day order lists never contain yesterday's orders, so this close reason does NOT prove "not filled".
PAST_DAY_ABSENT_REASON = "past_trading_day_absent_at_broker_order_list"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def _strict_non_neg_int(value: Any, *, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"invalid_non_negative_int:{field}")
    return value


def _packet_expires_at(packet_json: Any) -> datetime | None:
    if isinstance(packet_json, Mapping):
        return parse_time(packet_json.get("expires_at"))
    text = str(packet_json or "").strip()
    if not text or text == "{}":
        return None
    try:
        parsed = json.loads(text)
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, Mapping):
        return None
    return parse_time(parsed.get("expires_at"))


def is_expired_unsubmitted_reserved_leg(
    leg_row: Mapping[str, Any],
    *,
    now: datetime | None = None,
    today: str | None = None,
) -> bool:
    """True if a RESERVED leg was never submitted to broker and its packet has expired.

    CR r3 F2: gateway crash right after reserve_intent leaves a RESERVED leg with no
    broker_order_id and 0 fills. Once the packet TTL (+ clock skew) has elapsed, the
    gateway will refuse to submit it, so its reserved shares must be released immediately.
    """
    status = str(leg_row.get("status") or "").upper()
    if status != "RESERVED":
        return False
    if str(leg_row.get("broker_order_id") or "").strip():
        return False
    if int(leg_row.get("filled_shares") or 0) > 0:
        return False
    trade_date = str(leg_row.get("trade_date") or "").strip()
    if today and trade_date and trade_date < today:
        return True
    expires = _packet_expires_at(leg_row.get("packet_json"))
    if expires is not None:
        current = (now or _utc_now()).astimezone(timezone.utc)
        return current > expires + timedelta(seconds=CLOCK_SKEW_SECONDS)
    return False


def normalize_broker_holdings(
    broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
) -> dict[str, int]:
    """Normalize broker holdings from `{symbol: shares}`, a `live-account-observation-v1`,
    or an iterable of position dicts into `{symbol: non_negative_int}` (omitting zero entries).
    """
    totals: dict[str, int] = {}
    if isinstance(broker_holdings, Mapping):
        if "positions" in broker_holdings and isinstance(broker_holdings.get("positions"), list):
            items = broker_holdings["positions"]
        else:
            for raw_symbol, raw_shares in broker_holdings.items():
                symbol = str(raw_symbol or "").strip()
                if not symbol:
                    raise ValueError("invalid_broker_holding_symbol")
                shares = _strict_non_neg_int(raw_shares, field=symbol)
                if shares > 0:
                    totals[symbol] = totals.get(symbol, 0) + shares
            return totals
    else:
        items = list(broker_holdings)

    for item in items:
        if not isinstance(item, Mapping):
            raise ValueError("invalid_broker_holding_entry")
        symbol = str(item.get("symbol") or item.get("code") or "").strip()
        if not symbol:
            raise ValueError("invalid_broker_holding_symbol")
        raw_shares = item.get("shares") if "shares" in item else item.get("quantity")
        shares = _strict_non_neg_int(raw_shares, field=symbol)
        if shares > 0:
            totals[symbol] = totals.get(symbol, 0) + shares
    return totals


def _load_alignment_deltas(
    query_fn: QueryFn,
    *,
    symbol: str | None = None,
    timeout: float = 5.0,
) -> tuple[dict[str, int], set[str], set[str]]:
    """Aggregate recorded broker alignment deltas, adopted-unbought flags, and resolved overfilled leg IDs."""
    # Filter broker_order_id IS NULL AND leg_id IS NULL so SQLite uses idx_broker_events_unmatched
    # instead of scanning the entire broker_execution_events table (CR r4 suggestion 2).
    rows = query_fn(
        """SELECT event_id, event_time, payload_json
           FROM broker_execution_events
           WHERE broker_order_id IS NULL AND leg_id IS NULL
             AND event_type = ? AND source = ? AND event_status = ?
           ORDER BY event_time, received_at, event_id""",
        [ALIGNMENT_EVENT_TYPE, ALIGNMENT_EVENT_SOURCE, ALIGNMENT_EVENT_STATUS],
        timeout,
    )
    deltas: dict[str, int] = {}
    adopted: set[str] = set()
    resolved_overfilled_leg_ids: set[str] = set()
    for row in rows:
        try:
            payload = json.loads(str(row.get("payload_json") or "{}"))
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, Mapping):
            continue
        for adj in payload.get("adjustments") or []:
            if not isinstance(adj, Mapping):
                continue
            adj_symbol = str(adj.get("symbol") or "").strip()
            if not adj_symbol or (symbol is not None and adj_symbol != symbol):
                continue
            try:
                delta = int(adj.get("delta_shares") or 0)
            except (TypeError, ValueError):
                continue
            deltas[adj_symbol] = deltas.get(adj_symbol, 0) + delta
            if adj.get("adopted_unbought") is True and delta > 0:
                adopted.add(adj_symbol)
        for item in payload.get("resolved_overfilled_legs") or []:
            if isinstance(item, Mapping):
                lid = str(item.get("leg_id") or "").strip()
            else:
                lid = str(item or "").strip()
            if lid:
                resolved_overfilled_leg_ids.add(lid)
    return deltas, adopted, resolved_overfilled_leg_ids


def _empty_ledger(symbol: str) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "filled_buy_shares": 0,
        "filled_sell_shares": 0,
        "alignment_delta_shares": 0,
        "ledger_shares": 0,
        "open_sell_shares": 0,
        "open_buy_shares": 0,
        "sellable_shares": 0,
        "has_system_buy": False,
        "system_buy_leg_count": 0,
        "overfilled_leg_count": 0,
        "overfilled_legs": [],
        "ledger_untrustworthy": False,
        "unreconciled_prior_day_legs": [],
        "open_legs": [],
        "sell_leg_keys": [],
    }


def _aggregate_leg_rows(
    leg_rows: Iterable[Mapping[str, Any]],
    alignment_deltas: Mapping[str, int],
    adopted_symbols: set[str],
    *,
    resolved_overfilled_leg_ids: set[str] | None = None,
    exclude_key: str = "",
    today: str | None = None,
    now: datetime | None = None,
) -> dict[str, dict[str, Any]]:
    excluded = str(exclude_key or "")
    resolved_overfills = resolved_overfilled_leg_ids or set()
    by_symbol: dict[str, dict[str, Any]] = {}
    sell_keys_by_symbol: dict[str, set[str]] = {}

    def entry(sym: str) -> dict[str, Any]:
        if sym not in by_symbol:
            by_symbol[sym] = _empty_ledger(sym)
            sell_keys_by_symbol[sym] = set()
        return by_symbol[sym]

    for row in leg_rows:
        sym = str(row.get("symbol") or "").strip()
        if not sym:
            continue
        rec = entry(sym)
        side = str(row.get("side") or "").lower()
        idem_key = str(row.get("idempotency_key") or "")
        status = str(row.get("status") or "").upper()
        leg_id = str(row.get("leg_id") or "")
        broker_order_id = str(row.get("broker_order_id") or "").strip()
        has_broker_id = bool(broker_order_id)
        requested = max(0, int(row.get("requested_shares") or 0))
        raw_filled = max(0, int(row.get("filled_shares") or 0))
        trade_date = str(row.get("trade_date") or "").strip()
        is_prior_day = bool(today and trade_date and trade_date < today)

        # CR r3 F1 + CR r4 F3(4): cap trusted per-leg filled shares at requested_shares;
        # flag unresolved overfill as untrustworthy until explicitly aligned against broker.
        if requested > 0 and raw_filled > requested:
            if leg_id not in resolved_overfills:
                rec["overfilled_leg_count"] += 1
                rec["overfilled_legs"].append({
                    "leg_id": leg_id,
                    "intent_id": str(row.get("intent_id") or ""),
                    "symbol": sym,
                    "side": side,
                    "trade_date": trade_date,
                    "requested_shares": requested,
                    "raw_filled_shares": raw_filled,
                })
            capped_filled = requested
        else:
            capped_filled = raw_filled

        if side == "buy":
            if (has_broker_id or status in _SYSTEM_BUY_REACHED_STATES
                    or str(row.get("last_error") or "") == PAST_DAY_ABSENT_REASON):
                rec["system_buy_leg_count"] += 1
            if has_broker_id and capped_filled > 0:
                rec["filled_buy_shares"] += capped_filled
        elif side == "sell":
            if idem_key:
                sell_keys_by_symbol[sym].add(idem_key)
            if excluded and idem_key == excluded:
                continue
            if has_broker_id and capped_filled > 0:
                rec["filled_sell_shares"] += capped_filled

        if status in _ACTIVE_OPEN_LEG_STATES:
            if is_expired_unsubmitted_reserved_leg(row, now=now, today=today):
                continue
            remaining = max(0, requested - capped_filled)
            leg_summary = {
                "leg_id": leg_id,
                "intent_id": str(row.get("intent_id") or ""),
                "idempotency_key": idem_key,
                "trade_date": trade_date,
                "symbol": sym,
                "side": side,
                "status": status,
                "requested_shares": requested,
                "filled_shares": capped_filled,
                "remaining_shares": remaining,
                "broker_order_id": broker_order_id or None,
                "client_tag": str(row.get("client_tag") or "") or None,
            }
            if is_prior_day:
                # CR r4 F3(1): ROD orders from prior trading days have already expired at the
                # exchange and MUST NOT deduct from today's sellable shares (still block buys + alert).
                rec["unreconciled_prior_day_legs"].append(leg_summary)
            else:
                if side == "sell" and remaining > 0:
                    rec["open_sell_shares"] += remaining
                elif side == "buy" and remaining > 0:
                    rec["open_buy_shares"] += remaining
            rec["open_legs"].append(leg_summary)

    for sym in set(alignment_deltas.keys()) | set(adopted_symbols):
        entry(sym)

    for sym, rec in by_symbol.items():
        delta = int(alignment_deltas.get(sym, 0))
        rec["alignment_delta_shares"] = delta
        rec["ledger_shares"] = max(0, rec["filled_buy_shares"] - rec["filled_sell_shares"] + delta)
        rec["sellable_shares"] = max(0, rec["ledger_shares"] - rec["open_sell_shares"])
        rec["has_system_buy"] = rec["system_buy_leg_count"] > 0 or sym in adopted_symbols
        rec["ledger_untrustworthy"] = rec["overfilled_leg_count"] > 0
        rec["sell_leg_keys"] = sorted(sell_keys_by_symbol.get(sym, set()))

    return by_symbol


def compute_all_system_position_ledgers(
    query_fn: QueryFn,
    *,
    exclude_key: str = "",
    today: str | None = None,
    now: datetime | None = None,
    timeout: float = 5.0,
) -> dict[str, dict[str, Any]]:
    """Compute per-symbol system execution ledgers for all symbols in one batched query."""
    leg_rows = query_fn(
        """SELECT
             l.leg_id, l.intent_id, l.client_tag, l.requested_shares,
             l.filled_shares, l.status, l.broker_order_id, l.last_error,
             i.idempotency_key, i.trade_date, i.symbol, i.side, i.packet_json
           FROM broker_execution_legs l
           JOIN broker_execution_intents i ON i.intent_id = l.intent_id""",
        [],
        timeout,
    )
    deltas, adopted, resolved_overfills = _load_alignment_deltas(query_fn, timeout=timeout)
    return _aggregate_leg_rows(
        leg_rows,
        deltas,
        adopted,
        resolved_overfilled_leg_ids=resolved_overfills,
        exclude_key=exclude_key,
        today=today,
        now=now,
    )


def compute_system_position_ledger(
    query_fn: QueryFn,
    symbol: str,
    *,
    exclude_key: str = "",
    today: str | None = None,
    now: datetime | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Single shared system execution ledger computation used by both Live intake and Gateway.

    Computes:
    - filled_buy_shares / filled_sell_shares (capped per leg at requested_shares; F1)
    - alignment_delta_shares (append-only broker alignment adjustments)
    - ledger_shares = max(0, filled_buy_shares - filled_sell_shares + alignment_delta_shares)
    - open_sell_shares (today's non-terminal sell legs minus expired RESERVED legs; F2 + r4 F3)
    - sellable_shares = max(0, ledger_shares - open_sell_shares)
    - has_system_buy (True if any buy leg reached/submitted to broker, even if fill is late; F3)
    - ledger_untrustworthy (True if any unresolved leg has raw filled_shares > requested_shares; F1 + r4 F3)
    - unreconciled_prior_day_legs (non-terminal prior-day legs excluding expired RESERVED; F2 + r4 F3)
    - sell_leg_keys (idempotency_keys of sell intents already tracked in broker_execution_legs; r4 F5)
    """
    sym = str(symbol or "").strip()
    leg_rows = query_fn(
        """SELECT
             l.leg_id, l.intent_id, l.client_tag, l.requested_shares,
             l.filled_shares, l.status, l.broker_order_id, l.last_error,
             i.idempotency_key, i.trade_date, i.symbol, i.side, i.packet_json
           FROM broker_execution_legs l
           JOIN broker_execution_intents i ON i.intent_id = l.intent_id
           WHERE i.symbol = ?""",
        [sym],
        timeout,
    )
    deltas, adopted, resolved_overfills = _load_alignment_deltas(query_fn, symbol=sym, timeout=timeout)
    ledgers = _aggregate_leg_rows(
        leg_rows,
        deltas,
        adopted,
        resolved_overfilled_leg_ids=resolved_overfills,
        exclude_key=exclude_key,
        today=today,
        now=now,
    )
    return ledgers.get(sym, _empty_ledger(sym))


def _compare_open_orders(
    ledgers: Mapping[str, Mapping[str, Any]],
    broker_open_orders: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Compare system open legs vs broker open orders by broker_order_id or client_tag."""
    sys_by_id: dict[str, dict[str, Any]] = {}
    sys_by_tag: dict[str, dict[str, Any]] = {}
    all_sys: list[dict[str, Any]] = []
    for ledger in ledgers.values():
        for leg in ledger.get("open_legs") or []:
            if str(leg.get("status") or "").upper() in TERMINAL_LEG_STATES:
                continue
            all_sys.append(dict(leg))
            oid = str(leg.get("broker_order_id") or "").strip()
            tag = str(leg.get("client_tag") or "").strip()
            if oid:
                sys_by_id[oid] = dict(leg)
            if tag:
                sys_by_tag[tag] = dict(leg)

    matched_leg_ids: set[str] = set()
    mismatches: list[dict[str, Any]] = []
    for raw in broker_open_orders:
        if not isinstance(raw, Mapping):
            continue
        oid = str(raw.get("broker_order_id") or raw.get("order_id") or raw.get("id") or "").strip()
        tag = str(raw.get("client_tag") or raw.get("custom_field") or "").strip()
        sym = str(raw.get("symbol") or raw.get("code") or "").strip()
        side = str(raw.get("side") or raw.get("action") or "").strip().lower()
        raw_rem = raw.get("remaining_shares")
        if raw_rem is None:
            raw_rem = raw.get("unfilled_shares")
        if raw_rem is None:
            raw_rem = raw.get("quantity")
        broker_rem = int(raw_rem or 0)
        if broker_rem <= 0:
            continue
        match = (sys_by_id.get(oid) if oid else None) or (sys_by_tag.get(tag) if tag else None)
        if match is None:
            mismatches.append({
                "kind": "unexpected_at_broker",
                "symbol": sym,
                "side": side,
                "broker_order_id": oid or None,
                "client_tag": tag or None,
                "broker_remaining_shares": broker_rem,
                "ledger_remaining_shares": 0,
            })
            continue
        matched_leg_ids.add(str(match.get("leg_id") or ""))
        if int(match.get("remaining_shares") or 0) != broker_rem:
            mismatches.append({
                "kind": "remaining_shares_mismatch",
                "symbol": sym or str(match.get("symbol") or ""),
                "side": side or str(match.get("side") or ""),
                "leg_id": match.get("leg_id"),
                "broker_order_id": oid or match.get("broker_order_id"),
                "client_tag": tag or match.get("client_tag"),
                "broker_remaining_shares": broker_rem,
                "ledger_remaining_shares": int(match.get("remaining_shares") or 0),
            })

    for leg in all_sys:
        if str(leg.get("leg_id") or "") not in matched_leg_ids:
            mismatches.append({
                "kind": "missing_at_broker",
                "symbol": leg.get("symbol"),
                "side": leg.get("side"),
                "leg_id": leg.get("leg_id"),
                "status": leg.get("status"),
                "broker_order_id": leg.get("broker_order_id"),
                "client_tag": leg.get("client_tag"),
                "broker_remaining_shares": 0,
                "ledger_remaining_shares": int(leg.get("remaining_shares") or 0),
            })
    return mismatches


def check_broker_ledger_alignment(
    query_fn: QueryFn,
    broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    *,
    broker_open_orders: Iterable[Mapping[str, Any]] | None = None,
    today: str | None = None,
    now: datetime | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Compare system execution ledger holdings & open orders against broker actuals.

    Single shared checker for:
    - Live intake buy/sell verification (PR #913)
    - Pre-resume gate after pause / emergency manual sell (PR #917 / Card #964)
    - Daily close reconciliation W1/W2 (PR #916 / Card #963)
    """
    broker_map = normalize_broker_holdings(broker_holdings)
    ledgers = compute_all_system_position_ledgers(query_fn, today=today, now=now, timeout=timeout)
    all_symbols = sorted(set(ledgers.keys()) | set(broker_map.keys()))

    ledger_holdings: dict[str, int] = {}
    mismatches: list[dict[str, Any]] = []
    unexpected_broker_symbols: list[str] = []
    untrustworthy_symbols: list[str] = []
    unreconciled_prior_day_legs: list[dict[str, Any]] = []

    for sym in all_symbols:
        rec = ledgers.get(sym, _empty_ledger(sym))
        ledger_shares = int(rec["ledger_shares"])
        broker_shares = int(broker_map.get(sym, 0))
        if ledger_shares > 0:
            ledger_holdings[sym] = ledger_shares
        if rec["ledger_untrustworthy"]:
            untrustworthy_symbols.append(sym)
        if rec["unreconciled_prior_day_legs"]:
            unreconciled_prior_day_legs.extend(rec["unreconciled_prior_day_legs"])
        if broker_shares > 0 and not rec["has_system_buy"]:
            unexpected_broker_symbols.append(sym)
        if ledger_shares != broker_shares or (broker_shares > 0 and not rec["has_system_buy"]):
            if broker_shares > 0 and not rec["has_system_buy"]:
                reason = "unexpected_broker_holding_without_system_buy"
            elif ledger_shares < broker_shares:
                reason = "ledger_below_broker"
            else:
                reason = "ledger_above_broker"
            mismatches.append({
                "symbol": sym,
                "ledger_shares": ledger_shares,
                "broker_shares": broker_shares,
                "diff_shares": broker_shares - ledger_shares,
                "has_system_buy": bool(rec["has_system_buy"]),
                "open_sell_shares": int(rec["open_sell_shares"]),
                "open_buy_shares": int(rec["open_buy_shares"]),
                "reason": reason,
            })

    open_order_mismatches = (
        _compare_open_orders(ledgers, broker_open_orders)
        if broker_open_orders is not None
        else []
    )
    aligned = (
        not mismatches
        and not unexpected_broker_symbols
        and not untrustworthy_symbols
        and not unreconciled_prior_day_legs
        and not open_order_mismatches
    )
    return {
        "schema_version": ALIGNMENT_SCHEMA_VERSION,
        "aligned": aligned,
        "can_resume_buys": aligned,
        "broker_holdings": broker_map,
        "ledger_holdings": ledger_holdings,
        "mismatches": mismatches,
        "unexpected_broker_symbols": unexpected_broker_symbols,
        "untrustworthy_symbols": untrustworthy_symbols,
        "unreconciled_prior_day_legs": unreconciled_prior_day_legs,
        "open_order_mismatches": open_order_mismatches,
        "ledgers": ledgers,
    }


def _alignment_event_id(alignment_id: str) -> str:
    return hashlib.sha256(f"{ALIGNMENT_EVENT_TYPE}:{ALIGNMENT_EVENT_SOURCE}:{alignment_id}".encode("utf-8")).hexdigest()


def _refresh_intent_status_for_alignment(
    query_fn: QueryFn,
    execute_fn: ExecuteFn,
    intent_id: str,
    *,
    timeout: float = 5.0,
) -> None:
    if not intent_id:
        return
    legs = query_fn(
        "SELECT status FROM broker_execution_legs WHERE intent_id = ?",
        [intent_id],
        timeout,
    )
    statuses = {str(leg.get("status") or "RESERVED") for leg in legs}
    if not statuses:
        return
    if statuses == {"FILLED"}:
        status = "FILLED"
    elif "UNKNOWN" in statuses:
        status = "UNKNOWN"
    elif "PARTIALLY_FILLED" in statuses or "FILLED" in statuses:
        status = "PARTIALLY_FILLED"
    elif "SUBMITTING" in statuses:
        status = "SUBMITTING"
    elif statuses <= {"REJECTED"}:
        status = "REJECTED"
    elif statuses <= {"CANCELLED"}:
        status = "CANCELLED"
    elif statuses & {"ACKNOWLEDGED"}:
        status = "ACKNOWLEDGED"
    else:
        status = "RESERVED"
    execute_fn(
        "UPDATE broker_execution_intents SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE intent_id = ?",
        [status, intent_id],
        timeout,
    )


def _find_alignment_by_evidence(
    query_fn: QueryFn,
    evidence_sha256: str,
    *,
    symbols: Iterable[str] | None = None,
    timeout: float = 5.0,
) -> tuple[str, dict[str, Any]] | None:
    """Find the alignment saved for this evidence.

    One broker statement may cover several stocks, so a record that only adjusted other
    symbols (or no shares at all) is a different alignment, not a replay or conflict.
    """
    wanted = {str(s).strip() for s in (symbols or ()) if str(s).strip()}
    rows = query_fn(
        """SELECT event_id, payload_json
           FROM broker_execution_events
           WHERE broker_order_id IS NULL AND leg_id IS NULL
             AND event_type = ? AND source = ? AND event_status = ?
           ORDER BY event_time DESC, received_at DESC, event_id DESC""",
        [ALIGNMENT_EVENT_TYPE, ALIGNMENT_EVENT_SOURCE, ALIGNMENT_EVENT_STATUS],
        timeout,
    )
    for row in rows:
        try:
            saved = json.loads(str(row.get("payload_json") or "{}"))
        except (TypeError, ValueError):
            continue
        if isinstance(saved, Mapping) and str(saved.get("evidence_sha256") or "").strip().lower() == evidence_sha256:
            touched = {
                str(adj.get("symbol") or "").strip()
                for adj in saved.get("adjustments") or []
                if isinstance(adj, Mapping)
            }
            if wanted and not (wanted & touched):
                continue
            return str(row.get("event_id") or ""), dict(saved)
    return None


def find_latest_superseding_alignment_id(
    query_fn: QueryFn,
    target_alignment_id: str,
    *,
    exclude_alignment_id: str | None = None,
    timeout: float = 5.0,
) -> str | None:
    """Return the latest active alignment_id when target_alignment_id has already been superseded.

    Walks the full superseding chain (e.g. A1 -> A2 -> A3) so callers always receive the true
    current tip alignment_id to target. Ignores exclude_alignment_id so idempotent reruns are
    never misclassified as conflicting supersessions.
    """
    clean_target = str(target_alignment_id or "").strip()
    if not clean_target:
        return None
    clean_exclude = str(exclude_alignment_id or "").strip() or None
    rows = query_fn(
        """SELECT payload_json
           FROM broker_execution_events
           WHERE broker_order_id IS NULL AND leg_id IS NULL
             AND event_type = ? AND source = ? AND event_status = ?
           ORDER BY event_time ASC, received_at ASC, event_id ASC""",
        [ALIGNMENT_EVENT_TYPE, ALIGNMENT_EVENT_SOURCE, ALIGNMENT_EVENT_STATUS],
        timeout,
    )
    children: dict[str, list[str]] = {}
    for row in rows:
        try:
            saved = json.loads(str(row.get("payload_json") or "{}"))
        except (TypeError, ValueError):
            continue
        if not isinstance(saved, Mapping):
            continue
        sup_target = str(saved.get("supersedes_alignment_id") or "").strip()
        saved_id = str(saved.get("alignment_id") or "").strip()
        if not sup_target or not saved_id:
            continue
        if clean_exclude and saved_id == clean_exclude:
            continue
        children.setdefault(sup_target, []).append(saved_id)

    if clean_target not in children:
        return None

    current_id = children[clean_target][-1]
    visited = {clean_target, current_id}
    while current_id in children:
        next_ids = [cid for cid in children[current_id] if cid not in visited]
        if not next_ids:
            break
        current_id = next_ids[-1]
        visited.add(current_id)
    return current_id


def align_ledger_with_broker(
    query_fn: QueryFn,
    execute_fn: ExecuteFn,
    broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
    *,
    actor: str,
    reason: str,
    request_id: str | None = None,
    evidence_sha256: str | None = None,
    wei_approval: Mapping[str, Any] | None = None,
    broker_open_orders: Iterable[Mapping[str, Any]] | None = None,
    allow_adopt_unbought: bool = False,
    alignment_kind: str | None = None,
    net_proceeds_twd: float | int | None = None,
    business_date: str | None = None,
    account_scope: str | None = None,
    enforce_unclosed_snapshot: bool = False,
    expected_deltas: Mapping[str, int] | None = None,
    resolve_prior_day_legs: bool = True,
    supersedes_alignment_id: str | None = None,
    today: str | None = None,
    now: datetime | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Record an explicit append-only alignment snapshot aligning system ledger to broker holdings.

    Used before resuming after a manual pause / emergency manual sell (PR #917 / Card #964),
    during daily close reconciliation (PR #916 / Card #963), and by `tools/live/live_position_align.py`.
    CR r4 F3(4): resolves prior-day unclosed legs and overfilled legs with full audit trail so
    `can_resume_buys` restores to True once aligned.
    """
    clean_actor = str(actor or "").strip()
    clean_reason = str(reason or "").strip()
    if not clean_actor or len(clean_actor) > 160:
        raise ValueError("alignment_actor_invalid")
    if not clean_reason or len(clean_reason) > 500:
        raise ValueError("alignment_reason_invalid")
    if evidence_sha256 is not None:
        clean_evidence = str(evidence_sha256).strip().lower()
        if len(clean_evidence) != 64 or any(ch not in "0123456789abcdef" for ch in clean_evidence):
            raise ValueError("alignment_evidence_sha256_invalid")
    else:
        clean_evidence = None

    clean_kind: str | None = None
    if alignment_kind is not None:
        clean_kind = str(alignment_kind).strip().lower()
        if clean_kind not in ALIGNMENT_KINDS:
            raise ValueError(f"alignment_kind_invalid:{clean_kind}")

    parsed_proceeds: float | None = None
    if net_proceeds_twd is not None:
        if isinstance(net_proceeds_twd, bool):
            raise ValueError("alignment_net_proceeds_invalid")
        try:
            parsed_proceeds = float(net_proceeds_twd)
        except (TypeError, ValueError) as exc:
            raise ValueError("alignment_net_proceeds_invalid") from exc
        if parsed_proceeds != parsed_proceeds or parsed_proceeds < 0 or parsed_proceeds == float("inf"):
            raise ValueError("alignment_net_proceeds_invalid")
    if clean_kind == "manual_sell" and (parsed_proceeds is None or parsed_proceeds <= 0):
        raise ValueError("alignment_manual_sell_net_proceeds_required")

    clean_bdate: str | None = None
    if business_date is not None:
        clean_bdate = str(business_date).strip()
        if len(clean_bdate) != 10 or clean_bdate[4] != "-" or clean_bdate[7] != "-":
            raise ValueError("alignment_business_date_invalid")

    clean_scope: str | None = None
    if account_scope is not None:
        clean_scope = str(account_scope).strip()
        if not clean_scope.startswith("live:sinopac:"):
            raise ValueError("live_ledger_scope_invalid")
    if enforce_unclosed_snapshot and (not clean_scope or not clean_bdate):
        raise ValueError("alignment_closed_snapshot_guard_requires_scope_and_date")

    current = (now or _utc_now()).astimezone(timezone.utc)
    aligned_at = current.isoformat()
    alignment_id = str(request_id or "").strip() or (
        f"align-{clean_evidence[:32]}" if clean_evidence else f"align-{uuid.uuid4().hex}"
    )
    if len(alignment_id) > 128:
        raise ValueError("alignment_request_id_invalid")

    broker_map = normalize_broker_holdings(broker_holdings)
    event_id = _alignment_event_id(alignment_id)

    # Append-only correction of a mistyped net_proceeds_twd: the new record replaces the old amount
    # in cash reconciliation; shares were already aligned, so it must carry zero share changes.
    clean_supersedes = str(supersedes_alignment_id or "").strip() or None
    if clean_supersedes is not None:
        if clean_kind not in {"manual_sell", "capital_reduction"} or parsed_proceeds is None:
            raise ValueError("alignment_supersedes_requires_proceeds")
        if clean_supersedes == alignment_id:
            raise ValueError("alignment_supersedes_self")
        target_rows = query_fn(
            "SELECT payload_json FROM broker_execution_events WHERE event_id = ? LIMIT 1",
            [_alignment_event_id(clean_supersedes)],
            timeout,
        )
        try:
            target = json.loads(str(target_rows[0].get("payload_json") or "{}")) if target_rows else {}
        except (TypeError, ValueError):
            target = {}
        if (
            target.get("alignment_kind") != clean_kind
            or target.get("account_scope") != clean_scope
            or target.get("business_date") != clean_bdate
        ):
            raise ValueError("alignment_supersedes_target_invalid")

    def _matches_saved(saved: Mapping[str, Any]) -> bool:
        if saved.get("broker_holdings") != broker_map or saved.get("actor") != clean_actor:
            return False
        if clean_kind is not None and saved.get("alignment_kind") != clean_kind:
            return False
        if parsed_proceeds is not None and saved.get("net_proceeds_twd") != parsed_proceeds:
            return False
        if clean_supersedes is not None and saved.get("supersedes_alignment_id") != clean_supersedes:
            return False
        return True

    # Idempotency check by request_id/alignment_id BEFORE applying any delta.
    existing = query_fn(
        "SELECT event_id, payload_json FROM broker_execution_events WHERE event_id = ? LIMIT 1",
        [event_id],
        timeout,
    )
    if existing:
        try:
            saved = json.loads(str(existing[0].get("payload_json") or "{}"))
        except (TypeError, ValueError):
            saved = {}
        if not _matches_saved(saved):
            return {
                "status": "conflict",
                "aligned": False,
                "reason": "alignment_request_id_conflict",
                "alignment_id": alignment_id,
                "event_id": event_id,
            }
        after = check_broker_ledger_alignment(
            query_fn, broker_map, broker_open_orders=broker_open_orders, today=today, now=current, timeout=timeout
        )
        return {
            "status": "idempotent_replay",
            "aligned": after["aligned"],
            "alignment_id": alignment_id,
            "event_id": event_id,
            "evidence_sha256": saved.get("evidence_sha256"),
            "alignment_kind": saved.get("alignment_kind"),
            "net_proceeds_twd": saved.get("net_proceeds_twd"),
            "business_date": saved.get("business_date"),
            "actor": clean_actor,
            "reason": saved.get("reason"),
            "aligned_at": saved.get("aligned_at"),
            "adjustments": list(saved.get("adjustments") or []),
            "resolved_prior_day_legs": list(saved.get("resolved_prior_day_legs") or []),
            "resolved_overfilled_legs": list(saved.get("resolved_overfilled_legs") or []),
            "before": after,
            "after": after,
        }

    # Pre-merge guard: reject superseding a record that has already been superseded by another
    # alignment (otherwise two active corrections would both sum in cash reconciliation).
    # Checked AFTER request_id idempotency so rerunning an existing correction still replays cleanly.
    if clean_supersedes is not None:
        latest_active = find_latest_superseding_alignment_id(
            query_fn,
            clean_supersedes,
            exclude_alignment_id=alignment_id,
            timeout=timeout,
        )
        if latest_active is not None:
            raise ValueError(
                f"alignment_supersedes_target_already_superseded:latest={latest_active}"
            )

    # SA 12/26 idempotency by evidence_sha256: re-applying the same evidence writes only once.
    if clean_evidence is not None:
        # A correction normally cites the same broker statement; request_id already makes it idempotent.
        ev_match = (
            None
            if clean_supersedes is not None
            else _find_alignment_by_evidence(
                query_fn, clean_evidence, symbols=(expected_deltas or {}).keys(), timeout=timeout
            )
        )
        if ev_match is not None:
            saved_event_id, saved = ev_match
            if not _matches_saved(saved):
                return {
                    "status": "conflict",
                    "aligned": False,
                    "reason": "alignment_evidence_sha256_conflict",
                    "alignment_id": str(saved.get("alignment_id") or alignment_id),
                    "event_id": saved_event_id,
                }
            after = check_broker_ledger_alignment(
                query_fn, broker_map, broker_open_orders=broker_open_orders, today=today, now=current, timeout=timeout
            )
            return {
                "status": "idempotent_replay",
                "aligned": after["aligned"],
                "alignment_id": str(saved.get("alignment_id") or alignment_id),
                "event_id": saved_event_id,
                "evidence_sha256": saved.get("evidence_sha256"),
                "alignment_kind": saved.get("alignment_kind"),
                "net_proceeds_twd": saved.get("net_proceeds_twd"),
                "business_date": saved.get("business_date"),
                "actor": clean_actor,
                "reason": saved.get("reason"),
                "aligned_at": saved.get("aligned_at"),
                "adjustments": list(saved.get("adjustments") or []),
                "resolved_prior_day_legs": list(saved.get("resolved_prior_day_legs") or []),
                "resolved_overfilled_legs": list(saved.get("resolved_overfilled_legs") or []),
                "before": after,
                "after": after,
            }

    before = check_broker_ledger_alignment(
        query_fn, broker_map, broker_open_orders=broker_open_orders, today=today, now=current, timeout=timeout
    )
    if before["open_order_mismatches"]:
        return {
            "status": "blocked",
            "aligned": False,
            "reason": "open_order_mismatches_present",
            "alignment_id": alignment_id,
            "before": before,
            "after": before,
        }
    if before["unreconciled_prior_day_legs"] and not resolve_prior_day_legs:
        return {
            "status": "blocked",
            "aligned": False,
            "reason": "unreconciled_prior_day_legs_present",
            "alignment_id": alignment_id,
            "before": before,
            "after": before,
        }
    if before["unexpected_broker_symbols"] and not allow_adopt_unbought:
        return {
            "status": "blocked",
            "aligned": False,
            "reason": "unexpected_broker_holdings_without_system_buy",
            "unexpected_broker_symbols": list(before["unexpected_broker_symbols"]),
            "alignment_id": alignment_id,
            "before": before,
            "after": before,
        }

    # Exact share diff validation (SA 12/26): reject even +1/-1 share discrepancy.
    if expected_deltas is not None:
        normalized_expected: dict[str, int] = {}
        for sym_raw, delta_raw in expected_deltas.items():
            sym_clean = str(sym_raw or "").strip()
            if not sym_clean or isinstance(delta_raw, bool) or not isinstance(delta_raw, int):
                raise ValueError("alignment_expected_deltas_invalid")
            normalized_expected[sym_clean] = delta_raw
        actual_diffs = {
            item["symbol"]: int(item["diff_shares"]) for item in before["mismatches"]
        }
        for sym, exp_delta in normalized_expected.items():
            actual_delta = int(broker_map.get(sym, 0)) - int(before["ledger_holdings"].get(sym, 0))
            if actual_delta != exp_delta:
                return {
                    "status": "blocked",
                    "aligned": False,
                    "reason": "alignment_share_diff_mismatch",
                    "symbol": sym,
                    "expected_delta_shares": exp_delta,
                    "actual_diff_shares": actual_delta,
                    "ledger_shares": int(before["ledger_holdings"].get(sym, 0)),
                    "broker_shares": int(broker_map.get(sym, 0)),
                    "alignment_id": alignment_id,
                    "before": before,
                    "after": before,
                }
        unexpected_other = [sym for sym in actual_diffs if sym not in normalized_expected]
        if unexpected_other:
            return {
                "status": "blocked",
                "aligned": False,
                "reason": "alignment_unexpected_other_symbol_mismatch",
                "unexpected_symbols": sorted(unexpected_other),
                "alignment_id": alignment_id,
                "before": before,
                "after": before,
            }

    if clean_supersedes is not None and before["mismatches"]:
        raise ValueError("alignment_supersedes_requires_zero_share_diff")

    if enforce_unclosed_snapshot and clean_scope and clean_bdate:
        closed_pre = query_fn(
            "SELECT business_date FROM live_daily_snapshots_v1 "
            "WHERE account_scope = ? AND business_date >= ? ORDER BY business_date DESC LIMIT 1",
            [clean_scope, clean_bdate],
            timeout,
        )
        if closed_pre:
            raise ValueError("live_position_alignment_date_already_closed")

    # CR r4 F3(4): resolve prior-day unclosed legs (expired ROD orders from earlier trading days)
    # by transitioning them to terminal state with explicit audit trail.
    resolved_prior_day_legs: list[dict[str, Any]] = []
    touched_intents: set[str] = set()
    for leg in before["unreconciled_prior_day_legs"]:
        leg_id = str(leg.get("leg_id") or "")
        intent_id = str(leg.get("intent_id") or "")
        requested = int(leg.get("requested_shares") or 0)
        filled = int(leg.get("filled_shares") or 0)
        terminal_status = "FILLED" if (requested > 0 and filled >= requested) else "CANCELLED"
        resolution_note = f"resolved_by_broker_alignment:{alignment_id}"
        execute_fn(
            """UPDATE broker_execution_legs
               SET status = ?,
                   completed_at = COALESCE(completed_at, ?),
                   last_error = COALESCE(last_error, ?),
                   updated_at = CURRENT_TIMESTAMP
               WHERE leg_id = ?""",
            [terminal_status, aligned_at, resolution_note, leg_id],
            timeout,
        )
        if intent_id:
            touched_intents.add(intent_id)
        resolved_prior_day_legs.append({
            "leg_id": leg_id,
            "intent_id": intent_id,
            "symbol": leg.get("symbol"),
            "side": leg.get("side"),
            "trade_date": leg.get("trade_date"),
            "prior_status": leg.get("status"),
            "resolved_status": terminal_status,
            "requested_shares": requested,
            "filled_shares": filled,
        })
    for intent_id in sorted(touched_intents):
        _refresh_intent_status_for_alignment(query_fn, execute_fn, intent_id, timeout=timeout)

    # CR r4 F3(4): collect & audit-resolve any overfilled legs (filled_shares > requested_shares).
    resolved_overfilled_legs: list[dict[str, Any]] = []
    for sym in sorted(before["ledgers"].keys()):
        for over_leg in before["ledgers"][sym].get("overfilled_legs") or []:
            resolved_overfilled_legs.append(dict(over_leg))

    adjustments: list[dict[str, Any]] = []
    for item in before["mismatches"]:
        adj_entry: dict[str, Any] = {
            "symbol": item["symbol"],
            "ledger_shares_before": int(item["ledger_shares"]),
            "broker_shares": int(item["broker_shares"]),
            "delta_shares": int(item["broker_shares"]) - int(item["ledger_shares"]),
            "adopted_unbought": bool(not item["has_system_buy"] and int(item["broker_shares"]) > 0),
        }
        if clean_kind is not None:
            adj_entry["alignment_kind"] = clean_kind
        if parsed_proceeds is not None and (expected_deltas is None or item["symbol"] in expected_deltas):
            adj_entry["net_proceeds_twd"] = parsed_proceeds
        adjustments.append(adj_entry)

    approval_record = (
        {str(k): v for k, v in wei_approval.items()}
        if isinstance(wei_approval, Mapping)
        else None
    )
    evidence_material: dict[str, Any] = {
        "schema_version": ALIGNMENT_SCHEMA_VERSION,
        "alignment_id": alignment_id,
        "actor": clean_actor,
        "reason": clean_reason,
        "broker_holdings": broker_map,
        "ledger_holdings_before": before["ledger_holdings"],
        "adjustments": adjustments,
    }
    if clean_kind is not None:
        evidence_material["alignment_kind"] = clean_kind
    if parsed_proceeds is not None:
        evidence_material["net_proceeds_twd"] = parsed_proceeds
    if clean_bdate is not None:
        evidence_material["business_date"] = clean_bdate
    if clean_scope is not None:
        evidence_material["account_scope"] = clean_scope
    if clean_supersedes is not None:
        evidence_material["supersedes_alignment_id"] = clean_supersedes
    if resolved_prior_day_legs:
        evidence_material["resolved_prior_day_legs"] = resolved_prior_day_legs
    if resolved_overfilled_legs:
        evidence_material["resolved_overfilled_legs"] = resolved_overfilled_legs

    digest = clean_evidence or _sha256(evidence_material)
    record = {
        **evidence_material,
        "evidence_sha256": digest,
        "wei_approval": approval_record,
        "aligned_at": aligned_at,
    }

    if enforce_unclosed_snapshot and clean_scope and clean_bdate:
        # D1 has no lock: two corrections of the same record may both pass the read above, so the
        # INSERT itself refuses the second one. Empty marker (not a correction) matches nothing.
        supersedes_marker = (
            f'"supersedes_alignment_id":{canonical_json(clean_supersedes)}' if clean_supersedes else ""
        )
        execute_fn(
            """INSERT INTO broker_execution_events
               (event_id, intent_id, leg_id, broker_order_id, client_tag, event_type,
                event_status, event_time, exchange_sequence, payload_json, source)
               SELECT ?, NULL, NULL, NULL, NULL, ?, ?, ?, ?, ?, ?
               WHERE NOT EXISTS (
                 SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope = ? AND business_date >= ?
               ) AND NOT EXISTS (
                 SELECT 1 FROM broker_execution_events
                 WHERE broker_order_id IS NULL AND leg_id IS NULL
                   AND event_type = ? AND source = ? AND event_status = ?
                   AND REPLACE(payload_json, ?, '') <> payload_json
               )
               ON CONFLICT(event_id) DO NOTHING""",
            [
                event_id,
                ALIGNMENT_EVENT_TYPE,
                ALIGNMENT_EVENT_STATUS,
                aligned_at,
                alignment_id,
                canonical_json(record),
                ALIGNMENT_EVENT_SOURCE,
                clean_scope,
                clean_bdate,
                ALIGNMENT_EVENT_TYPE,
                ALIGNMENT_EVENT_SOURCE,
                ALIGNMENT_EVENT_STATUS,
                supersedes_marker,
            ],
            timeout,
        )
        persisted = query_fn(
            "SELECT event_id FROM broker_execution_events WHERE event_id = ? LIMIT 1",
            [event_id],
            timeout,
        )
        if not persisted:
            closed_rows = query_fn(
                "SELECT business_date FROM live_daily_snapshots_v1 "
                "WHERE account_scope = ? ORDER BY business_date DESC LIMIT 1",
                [clean_scope],
                timeout,
            )
            if closed_rows and str(closed_rows[0].get("business_date") or "") >= clean_bdate:
                raise ValueError("live_position_alignment_date_already_closed")
            latest_active = (
                find_latest_superseding_alignment_id(query_fn, clean_supersedes, timeout=timeout)
                if clean_supersedes else None
            )
            if latest_active is not None:
                raise ValueError(f"alignment_supersedes_target_already_superseded:latest={latest_active}")
            raise RuntimeError("live_position_alignment_not_persisted")
    else:
        execute_fn(
            """INSERT INTO broker_execution_events
               (event_id, intent_id, leg_id, broker_order_id, client_tag, event_type,
                event_status, event_time, exchange_sequence, payload_json, source)
               VALUES (?, NULL, NULL, NULL, NULL, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(event_id) DO NOTHING""",
            [
                event_id,
                ALIGNMENT_EVENT_TYPE,
                ALIGNMENT_EVENT_STATUS,
                aligned_at,
                alignment_id,
                canonical_json(record),
                ALIGNMENT_EVENT_SOURCE,
            ],
            timeout,
        )

    after = check_broker_ledger_alignment(
        query_fn, broker_map, broker_open_orders=broker_open_orders, today=today, now=current, timeout=timeout
    )
    return {
        "status": "aligned" if after["aligned"] else "partial",
        "aligned": after["aligned"],
        "alignment_id": alignment_id,
        "event_id": event_id,
        "evidence_sha256": digest,
        "alignment_kind": clean_kind,
        "net_proceeds_twd": parsed_proceeds,
        "business_date": clean_bdate,
        "actor": clean_actor,
        "reason": clean_reason,
        "aligned_at": aligned_at,
        "adjustments": adjustments,
        "resolved_prior_day_legs": resolved_prior_day_legs,
        "resolved_overfilled_legs": resolved_overfilled_legs,
        "before": before,
        "after": after,
    }


def list_broker_ledger_alignments(
    query_fn: QueryFn,
    *,
    limit: int = 50,
    timeout: float = 5.0,
) -> list[dict[str, Any]]:
    """Return recent append-only broker alignment records (newest first)."""
    capped = max(1, min(int(limit), 500))
    rows = query_fn(
        """SELECT event_id, event_time, exchange_sequence, payload_json
           FROM broker_execution_events
           WHERE broker_order_id IS NULL AND leg_id IS NULL
             AND event_type = ? AND source = ? AND event_status = ?
           ORDER BY event_time DESC, received_at DESC, event_id DESC
           LIMIT ?""",
        [ALIGNMENT_EVENT_TYPE, ALIGNMENT_EVENT_SOURCE, ALIGNMENT_EVENT_STATUS, capped],
        timeout,
    )
    results: list[dict[str, Any]] = []
    for row in rows:
        try:
            payload = json.loads(str(row.get("payload_json") or "{}"))
        except (TypeError, ValueError):
            payload = {}
        results.append({
            "event_id": row.get("event_id"),
            "event_time": row.get("event_time"),
            "alignment_id": row.get("exchange_sequence") or payload.get("alignment_id"),
            **({k: v for k, v in payload.items()} if isinstance(payload, Mapping) else {}),
        })
    return results
