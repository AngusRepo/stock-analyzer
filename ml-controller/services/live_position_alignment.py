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
from services.live_gateway_backfill_adapter import serialize_broker_event_payload_json


QueryFn = Callable[[str, list[Any] | None, float], list[dict[str, Any]]]
ExecuteFn = Callable[[str, list[Any] | None, float], dict[str, Any]]

ALIGNMENT_SCHEMA_VERSION = "live-position-alignment-v1"
ALIGNMENT_EVENT_TYPE = "RECOVERY"
ALIGNMENT_EVENT_SOURCE = "broker_holdings_alignment"
ALIGNMENT_EVENT_STATUS = "aligned"
ALIGNMENT_KINDS = frozenset({"manual_sell", "stock_dividend", "capital_reduction", "reconciliation"})
MISSED_FILL_SCHEMA_VERSION = "live-missed-fill-v1"
MISSED_FILL_AUTO_SOURCE = "broker_fill_history_auto_backfill"
MISSED_FILL_MANUAL_SOURCE = "manual_missed_fill_backfill"
MISSED_FILL_MANUAL_ACTORS = frozenset({"m1-c", "wei"})
MISSED_FILL_SOURCES = frozenset({MISSED_FILL_AUTO_SOURCE, MISSED_FILL_MANUAL_SOURCE})

_ACTIVE_OPEN_LEG_STATES = frozenset({"RESERVED", "SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "UNKNOWN"})
_SYSTEM_BUY_REACHED_STATES = frozenset({"SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED", "UNKNOWN"})
# Next-day order lists never contain yesterday's orders, so this close reason does NOT prove "not filled".
PAST_DAY_ABSENT_REASON = "past_trading_day_absent_at_broker_order_list"
PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON = "past_trading_day_fill_uncertain_holdings_changed"
PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON = "past_trading_day_fill_uncertain_holdings_unavailable"
PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON = "past_trading_day_fill_uncertain_query_failed"
PAST_DAY_PARTIAL_FILL_BACKFILLED_REASON = "past_trading_day_partial_fill_backfilled"
PRIOR_DAY_FILL_UNCERTAIN_BROKER_BELOW_LEDGER = "prior_day_fill_uncertain_broker_below_ledger"
PRIOR_DAY_FILL_UNCERTAIN_BROKER_ABOVE_LEDGER = "prior_day_fill_uncertain_broker_above_ledger"
UNCERTAIN_PRIOR_DAY_CLOSE_REASONS = frozenset({
    PAST_DAY_ABSENT_REASON,
    PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON,
    PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON,
    PAST_DAY_FILL_UNCERTAIN_QUERY_FAILED_REASON,
})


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


def _compute_intent_status_for_alignment(
    query_fn: QueryFn,
    intent_id: str,
    *,
    timeout: float = 5.0,
) -> str | None:
    if not intent_id:
        return None
    legs = query_fn(
        "SELECT status FROM broker_execution_legs WHERE intent_id = ?",
        [intent_id],
        timeout,
    )
    statuses = {str(leg.get("status") or "RESERVED") for leg in legs}
    if not statuses:
        return None
    if statuses == {"FILLED"}:
        return "FILLED"
    if "UNKNOWN" in statuses:
        return "UNKNOWN"
    if "PARTIALLY_FILLED" in statuses or "FILLED" in statuses:
        return "PARTIALLY_FILLED"
    if "SUBMITTING" in statuses:
        return "SUBMITTING"
    if statuses <= {"REJECTED"}:
        return "REJECTED"
    if statuses <= {"CANCELLED"}:
        return "CANCELLED"
    if statuses & {"ACKNOWLEDGED"}:
        return "ACKNOWLEDGED"
    return "RESERVED"


def _refresh_intent_status_for_alignment(
    query_fn: QueryFn,
    execute_fn: ExecuteFn,
    intent_id: str,
    *,
    timeout: float = 5.0,
) -> None:
    status = _compute_intent_status_for_alignment(query_fn, intent_id, timeout=timeout)
    if not status:
        return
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
        if clean_kind == "missed_fill":
            raise ValueError("alignment_missed_fill_requires_record_missed_fill")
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
                serialize_broker_event_payload_json(record, event_type=ALIGNMENT_EVENT_TYPE),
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
                serialize_broker_event_payload_json(record, event_type=ALIGNMENT_EVENT_TYPE),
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


def assess_prior_day_leg_fill_uncertainty(
    *,
    side: str,
    requested_shares: int,
    recorded_filled_shares: int,
    ledger_shares: int,
    broker_shares: int | None,
    symbol_unfilled_shares: int | None = None,
) -> dict[str, Any]:
    """Single authoritative holdings-vs-ledger uncertainty check for prior-day legs (Card #985 + PR #913 F1).

    Shared by BOTH:
    - `live_intake.py` (`_trim_retry_for_symbol` PR #913 F1)
    - `finlab_execution_gateway.py` (`reconcile_unclosed_legs_after_close` & pre-open reconciliation)

    Rules:
    - Already fully filled (`recorded_filled_shares >= requested_shares`) -> never uncertain.
    - Missing/unreadable broker holdings (`broker_shares is None`) -> FAIL-CLOSED (`uncertain=True`).
    - BUY leg & `broker_shares > ledger_shares` -> `uncertain=True` (broker gained shares matching buy side).
    - SELL leg & `broker_shares < ledger_shares` -> `uncertain=True` (broker lost shares matching sell side).
    - Opposite direction or equal holdings -> `uncertain=False`.
    """
    clean_side = str(side or "").strip().lower()
    req = max(0, int(requested_shares or 0))
    filled = max(0, int(recorded_filled_shares or 0))
    unfilled = max(0, req - filled)
    l_shares = max(0, int(ledger_shares or 0))
    if unfilled <= 0:
        return {
            "uncertain": False,
            "reason": None,
            "gateway_reason": None,
            "holdings_diff": (int(broker_shares) - l_shares) if broker_shares is not None else None,
            "unfilled_shares": 0,
            "suspected_missed_shares": 0,
            "within_unfilled_range": True,
        }
    if clean_side not in {"buy", "sell"}:
        return {
            "uncertain": True,
            "reason": "prior_day_fill_uncertain_invalid_side",
            "gateway_reason": PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON,
            "holdings_diff": None,
            "unfilled_shares": unfilled,
            "suspected_missed_shares": None,
            "within_unfilled_range": False,
        }
    if broker_shares is None or isinstance(broker_shares, bool):
        return {
            "uncertain": True,
            "reason": PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON,
            "gateway_reason": PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON,
            "holdings_diff": None,
            "unfilled_shares": unfilled,
            "suspected_missed_shares": None,
            "within_unfilled_range": False,
        }
    b_shares = max(0, int(broker_shares))
    diff = b_shares - l_shares
    max_plausible = max(unfilled, max(0, int(symbol_unfilled_shares or 0)))

    if clean_side == "buy" and diff > 0:
        return {
            "uncertain": True,
            "reason": PRIOR_DAY_FILL_UNCERTAIN_BROKER_ABOVE_LEDGER,
            "gateway_reason": PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON,
            "holdings_diff": diff,
            "unfilled_shares": unfilled,
            "suspected_missed_shares": min(diff, unfilled),
            "within_unfilled_range": diff <= max_plausible,
        }
    if clean_side == "sell" and diff < 0:
        shortfall = -diff
        return {
            "uncertain": True,
            "reason": PRIOR_DAY_FILL_UNCERTAIN_BROKER_BELOW_LEDGER,
            "gateway_reason": PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON,
            "holdings_diff": diff,
            "unfilled_shares": unfilled,
            "suspected_missed_shares": min(shortfall, unfilled),
            "within_unfilled_range": shortfall <= max_plausible,
        }
    return {
        "uncertain": False,
        "reason": None,
        "gateway_reason": None,
        "holdings_diff": diff,
        "unfilled_shares": unfilled,
        "suspected_missed_shares": 0,
        "within_unfilled_range": False,
    }


def _finite_non_neg_float(value: Any, *, err: str) -> float:
    if isinstance(value, bool) or value is None:
        raise ValueError(err)
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(err) from exc
    if parsed != parsed or parsed < 0 or parsed == float("inf"):
        raise ValueError(err)
    return parsed


def _finite_pos_float(value: Any, *, err: str) -> float:
    parsed = _finite_non_neg_float(value, err=err)
    if parsed <= 0:
        raise ValueError(err)
    return parsed


def _parse_strict_filled_at(value: Any, *, now_utc: datetime) -> str:
    raw = str(value or "").strip()
    if not raw:
        raise ValueError("missed_fill_filled_at_invalid")
    # Require date + time component (reject bare YYYY-MM-DD without timestamp).
    if "T" not in raw and " " not in raw:
        raise ValueError("missed_fill_filled_at_invalid")
    parsed = parse_time(raw)
    if parsed is None:
        raise ValueError("missed_fill_filled_at_invalid")
    if parsed > now_utc + timedelta(seconds=CLOCK_SKEW_SECONDS):
        raise ValueError("missed_fill_filled_at_in_future")
    return parsed.astimezone(timezone.utc).isoformat()


def _missed_fill_event_id(source: str, broker_order_id: str, dedupe_token: str) -> str:
    material = f"DEAL_CALLBACK:{source}:{broker_order_id}:{dedupe_token}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _extract_packet_account_scope(packet_json: Any) -> str | None:
    if isinstance(packet_json, Mapping):
        parsed: Mapping[str, Any] = packet_json
    else:
        text = str(packet_json or "").strip()
        if not text or text == "{}":
            return None
        try:
            obj = json.loads(text)
            parsed = obj if isinstance(obj, Mapping) else {}
        except (TypeError, ValueError):
            return None
    for candidate in (
        parsed.get("account_scope"),
        (parsed.get("broker_truth") or {}).get("account_scope") if isinstance(parsed.get("broker_truth"), Mapping) else None,
    ):
        val = str(candidate or "").strip()
        if val.startswith("live:sinopac:"):
            return val
    return None


def _recompute_deal_fill_totals(events: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Sum deduplicated DEAL_CALLBACK events for a leg (matching broker_execution_repository)."""
    seen_ids: set[str] = set()
    seen_seq: set[tuple[str, str]] = set()
    deal_shares = 0
    deal_notional = 0.0
    deal_priced_shares = 0
    deal_fingerprints: set[tuple[str, str, int, float]] = set()
    unsequenced_fingerprints: set[tuple[str, str, int, float]] = set()
    deal_seqs: set[str] = set()
    for row in events:
        if not isinstance(row, Mapping):
            continue
        eid = str(row.get("event_id") or "").strip()
        if eid:
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
        ev_type = str(row.get("event_type") or "").upper()
        if ev_type != "DEAL_CALLBACK":
            continue
        raw_payload = row.get("payload_json")
        if isinstance(raw_payload, Mapping):
            payload: Mapping[str, Any] = raw_payload
        else:
            try:
                parsed = json.loads(str(raw_payload or "{}"))
                payload = parsed if isinstance(parsed, Mapping) else {}
            except (TypeError, ValueError):
                payload = {}
        boid = str(row.get("broker_order_id") or payload.get("broker_order_id") or "").strip()
        seq = str(row.get("exchange_sequence") or payload.get("exchange_sequence") or payload.get("fill_seq") or "").strip()
        if boid and seq:
            key = (boid, seq)
            if key in seen_seq:
                continue
            seen_seq.add(key)
        if seq:
            deal_seqs.add(seq)
        raw_fseq = str(payload.get("fill_seq") or "").strip()
        if raw_fseq:
            deal_seqs.add(raw_fseq)
        qty = max(0, int(payload.get("filled_shares") or payload.get("quantity") or 0))
        price_val = payload.get("price") if payload.get("price") is not None else payload.get("average_fill_price")
        price_f = None
        if price_val is not None and not isinstance(price_val, bool):
            try:
                pf = float(price_val)
                if pf == pf and pf > 0 and pf != float("inf"):
                    price_f = pf
            except (TypeError, ValueError):
                price_f = None
        ev_time_raw = payload.get("filled_at") or row.get("event_time") or payload.get("event_time")
        ev_time_dt = parse_time(ev_time_raw)
        ev_time_norm = ev_time_dt.astimezone(timezone.utc).isoformat() if ev_time_dt is not None else str(ev_time_raw or "").strip()
        if qty > 0 and price_f is not None:
            deal_fingerprints.add((boid, ev_time_norm, qty, round(price_f, 6)))
            if not raw_fseq and (not seq or seq.startswith("missed_fill:")):
                unsequenced_fingerprints.add((boid, ev_time_norm, qty, round(price_f, 6)))
            deal_notional += qty * price_f
            deal_priced_shares += qty
        deal_shares += qty
    return {
        "deal_shares": deal_shares,
        "deal_notional": deal_notional,
        "deal_priced_shares": deal_priced_shares,
        "average_fill_price": (deal_notional / deal_priced_shares) if deal_priced_shares > 0 else None,
        "deal_fingerprints": deal_fingerprints,
        "unsequenced_fingerprints": unsequenced_fingerprints,
        "deal_seqs": deal_seqs,
    }


def _apply_missed_fill_to_leg(
    query_fn: QueryFn,
    execute_fn: ExecuteFn,
    *,
    leg: Mapping[str, Any],
    broker_order_id: str,
    source: str,
    request_id: str,
    dedupe_token: str,
    leg_after: Mapping[str, Any],
    timeout: float,
) -> None:
    """Move the leg and its intent to `leg_after`. Every statement can be repeated safely."""
    leg_id = str(leg["leg_id"])
    intent_id = str(leg["intent_id"])
    status = str(leg_after["status"])
    if leg_after.get("needs_reconcile_event"):
        recon_seq = f"missed_fill_reconcile:{request_id}"
        recon_payload = {
            "broker_order_id": broker_order_id,
            "leg_id": leg_id,
            "client_tag": leg.get("client_tag"),
            "status": "Filled" if status == "FILLED" else "Cancelled",
            "filled_shares": leg_after["filled_shares"],
            "average_fill_price": leg_after["average_fill_price"],
            "exchange_sequence": recon_seq,
        }
        execute_fn(
            """INSERT INTO broker_execution_events
               (event_id, intent_id, leg_id, broker_order_id, client_tag, event_type,
                event_status, event_time, exchange_sequence, payload_json, source)
               VALUES (?, ?, ?, ?, ?, 'STATUS_RECONCILIATION', ?, ?, ?, ?, ?)
               ON CONFLICT(event_id) DO NOTHING""",
            [
                _missed_fill_event_id(source, broker_order_id, f"reconcile:{dedupe_token}"),
                intent_id,
                leg_id,
                broker_order_id,
                leg.get("client_tag"),
                status.lower(),
                _utc_now().isoformat(),
                recon_seq,
                serialize_broker_event_payload_json(recon_payload, event_type="STATUS_RECONCILIATION"),
                source,
            ],
            timeout,
        )
    execute_fn(
        """UPDATE broker_execution_legs
           SET status = ?,
               filled_shares = ?,
               average_fill_price = ?,
               completed_at = COALESCE(completed_at, ?),
               last_error = ?,
               broker_order_id = COALESCE(broker_order_id, ?),
               updated_at = CURRENT_TIMESTAMP
           WHERE leg_id = ?""",
        [
            status,
            leg_after["filled_shares"],
            leg_after["average_fill_price"],
            leg_after.get("completed_at"),
            leg_after.get("last_error"),
            broker_order_id,
            leg_id,
        ],
        timeout,
    )
    _refresh_intent_status_for_alignment(query_fn, execute_fn, intent_id, timeout=timeout)


def record_missed_fill(
    query_fn: QueryFn,
    execute_fn: ExecuteFn,
    *,
    broker_order_id: str,
    shares: int,
    price: float,
    filled_at: str,
    actor: str,
    source: str = MISSED_FILL_MANUAL_SOURCE,
    request_id: str | None = None,
    fill_seq: str | None = None,
    symbol: str | None = None,
    side: str | None = None,
    trade_date: str | None = None,
    fee_twd: float | int | None = None,
    tax_twd: float | int | None = None,
    net_proceeds_twd: float | int | None = None,
    evidence_sha256: str | None = None,
    evidence_note: str | None = None,
    wei_approval: Mapping[str, Any] | None = None,
    broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]] | None = None,
    business_date: str | None = None,
    account_scope: str | None = None,
    enforce_unclosed_snapshot: bool = False,
    finalize_partial: bool = True,
    client_tag: str | None = None,
    companion_fills: Iterable[Mapping[str, Any]] = (),
    order_total_known: bool = False,
    dry_run: bool = False,
    now: datetime | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Atomically & idempotently backfill a broker-confirmed missed fill (Card #985).

    Shared single implementation for:
    - Pre-open automatic fill-history backfill (`source=MISSED_FILL_AUTO_SOURCE`)
    - Manual CLI `--kind missed_fill` (`source=MISSED_FILL_MANUAL_SOURCE`) on BOTH D1/SQLite and PG16.

    Enforces ALL hard invariants BEFORE writing any row:
    1. Strict `broker_order_id` match against `broker_execution_legs` (plus symbol/side/trade_date/account_scope).
    2. Positive `shares`, positive `price`, valid non-future `filled_at`, valid fee/tax/net_proceeds.
    3. Idempotency: same `request_id` (or auto-backfill fill key) with identical payload -> `idempotent_replay`;
       same `request_id` with different payload -> `conflict`.
    4. Anti-double-fill: duplicate `fill_seq`, duplicate `(broker_order_id, filled_at, shares, price)` under a
       different `request_id`, or `existing_filled + shares > requested_shares` -> REJECTED!
    5. Closed-day guard (when `enforce_unclosed_snapshot=True`): rejected if `live_daily_snapshots_v1` already
       closed on or after `min(intent.trade_date, business_date)`.
    6. Post-backfill holdings check (when `broker_holdings` provided): simulates post-backfill ledger holdings
       BEFORE any DB write and rejects if computed holdings still differ from broker holdings (zero partial write!).
    7. 4-way consistency: writes `broker_execution_events` (`DEAL_CALLBACK`), updates `broker_execution_legs`
       (`filled_shares`, weighted `average_fill_price`, `status`), refreshes `broker_execution_intents.status`,
       and verifies system position ledger matches `broker_holdings`.

    `companion_fills`: the OTHER missed fills of the same symbol that are recorded together with this one
    (board + odd legs, several prices). They only join the holdings check; each is still written by its own call.
    `client_tag`: finds a leg whose submit ack was lost, so it has no broker_order_id yet. It needs
    symbol + side + trade_date and binds `broker_order_id` to that leg.
    `order_total_known`: the caller recorded every fill of the order as deals, so an earlier aggregate-only
    `filled_shares` is replaced by the deal total instead of being added on top of it.
    """
    clean_boid = str(broker_order_id or "").strip()
    if not clean_boid or len(clean_boid) > 128:
        raise ValueError("missed_fill_broker_order_id_required")
    if isinstance(shares, bool) or not isinstance(shares, int) or shares <= 0:
        raise ValueError("missed_fill_shares_invalid")
    fill_price = _finite_pos_float(price, err="missed_fill_price_invalid")

    clean_source = str(source or "").strip()
    if clean_source not in MISSED_FILL_SOURCES:
        raise ValueError(f"missed_fill_source_invalid:{clean_source}")
    clean_actor = str(actor or "").strip()
    if not clean_actor or len(clean_actor) > 160:
        raise ValueError("missed_fill_actor_invalid")
    if clean_source == MISSED_FILL_MANUAL_SOURCE and clean_actor.lower() not in MISSED_FILL_MANUAL_ACTORS:
        raise ValueError("missed_fill_actor_not_authorized")

    current = (now or _utc_now()).astimezone(timezone.utc)
    normalized_filled_at = _parse_strict_filled_at(filled_at, now_utc=current)
    recorded_at = current.isoformat()

    parsed_fee: float | None = (
        _finite_non_neg_float(fee_twd, err="missed_fill_fee_invalid") if fee_twd is not None else None
    )
    parsed_tax: float | None = (
        _finite_non_neg_float(tax_twd, err="missed_fill_tax_invalid") if tax_twd is not None else None
    )
    parsed_net: float | None = (
        _finite_pos_float(net_proceeds_twd, err="missed_fill_net_proceeds_invalid")
        if net_proceeds_twd is not None
        else None
    )

    clean_evidence: str | None = None
    if evidence_sha256 is not None and str(evidence_sha256).strip():
        clean_evidence = str(evidence_sha256).strip().lower()
        if len(clean_evidence) != 64 or any(ch not in "0123456789abcdef" for ch in clean_evidence):
            raise ValueError("alignment_evidence_sha256_invalid")
    clean_note = str(evidence_note or "").strip() or None
    if clean_note is not None and len(clean_note) > 1000:
        raise ValueError("missed_fill_evidence_note_too_long")
    if clean_source == MISSED_FILL_MANUAL_SOURCE and not clean_evidence and not clean_note:
        raise ValueError("missed_fill_evidence_required")

    clean_bdate: str | None = None
    if business_date is not None and str(business_date).strip():
        clean_bdate = str(business_date).strip()
        if len(clean_bdate) != 10 or clean_bdate[4] != "-" or clean_bdate[7] != "-":
            raise ValueError("alignment_business_date_invalid")

    clean_scope: str | None = None
    if account_scope is not None and str(account_scope).strip():
        clean_scope = str(account_scope).strip()
        if not clean_scope.startswith("live:sinopac:"):
            raise ValueError("live_ledger_scope_invalid")
    if enforce_unclosed_snapshot and not clean_scope:
        raise ValueError("missed_fill_closed_snapshot_guard_requires_scope")

    clean_fill_seq = str(fill_seq or "").strip() or None
    if clean_fill_seq is not None and len(clean_fill_seq) > 128:
        raise ValueError("missed_fill_seq_invalid")

    clean_req_id = str(request_id or "").strip() or None
    if clean_req_id is not None and len(clean_req_id) > 128:
        raise ValueError("alignment_request_id_invalid")

    # 1. Strict lookup by broker_order_id (NEVER guess or fuzzy-match!).
    leg_rows = query_fn(
        """SELECT
             l.leg_id, l.intent_id, l.client_tag, l.lot_type, l.requested_shares,
             l.filled_shares, l.average_fill_price, l.status, l.broker_order_id, l.last_error,
             i.idempotency_key, i.trade_date, i.symbol, i.side, i.packet_json, i.status AS intent_status
           FROM broker_execution_legs l
           JOIN broker_execution_intents i ON i.intent_id = l.intent_id
           WHERE l.broker_order_id = ?
           LIMIT 2""",
        [clean_boid],
        timeout,
    )
    clean_tag = str(client_tag or "").strip()
    if not leg_rows and clean_tag:
        if not (symbol and side and trade_date):
            raise ValueError("missed_fill_client_tag_requires_symbol_side_trade_date")
        leg_rows = query_fn(
            """SELECT
                 l.leg_id, l.intent_id, l.client_tag, l.lot_type, l.requested_shares,
                 l.filled_shares, l.average_fill_price, l.status, l.broker_order_id, l.last_error,
                 i.idempotency_key, i.trade_date, i.symbol, i.side, i.packet_json, i.status AS intent_status
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE l.client_tag = ? AND i.trade_date = ? AND COALESCE(l.broker_order_id, '') = ''
                 AND l.status NOT IN ('RESERVED', 'REJECTED')
               LIMIT 2""",
            [clean_tag, str(trade_date).strip()],
            timeout,
        )
    if not leg_rows:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_broker_order_id_not_found",
            "broker_order_id": clean_boid,
        }
    if len(leg_rows) > 1:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_broker_order_id_ambiguous",
            "broker_order_id": clean_boid,
        }
    leg = dict(leg_rows[0])
    leg_id = str(leg["leg_id"])
    intent_id = str(leg["intent_id"])
    leg_symbol = str(leg["symbol"]).strip().upper()
    leg_side = str(leg["side"]).strip().lower()
    intent_trade_date = str(leg["trade_date"]).strip()
    requested = int(leg.get("requested_shares") or 0)
    if requested <= 0 or leg_side not in {"buy", "sell"}:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_leg_invalid",
            "broker_order_id": clean_boid,
            "leg_id": leg_id,
        }

    # 2. Cross-validate optional symbol / side / trade_date / account_scope / tax / net_proceeds.
    if symbol is not None and str(symbol).strip():
        if str(symbol).strip().upper() != leg_symbol:
            return {
                "status": "rejected",
                "ok": False,
                "reason": "missed_fill_symbol_mismatch",
                "broker_order_id": clean_boid,
                "expected_symbol": leg_symbol,
                "provided_symbol": str(symbol).strip().upper(),
            }
    if side is not None and str(side).strip():
        if str(side).strip().lower() != leg_side:
            return {
                "status": "rejected",
                "ok": False,
                "reason": "missed_fill_side_mismatch",
                "broker_order_id": clean_boid,
                "expected_side": leg_side,
                "provided_side": str(side).strip().lower(),
            }
    if trade_date is not None and str(trade_date).strip():
        if str(trade_date).strip() != intent_trade_date:
            return {
                "status": "rejected",
                "ok": False,
                "reason": "missed_fill_trade_date_mismatch",
                "broker_order_id": clean_boid,
                "expected_trade_date": intent_trade_date,
                "provided_trade_date": str(trade_date).strip(),
            }
    packet_scope = _extract_packet_account_scope(leg.get("packet_json"))
    if clean_scope and packet_scope and clean_scope != packet_scope:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_account_scope_mismatch",
            "broker_order_id": clean_boid,
        }
    if leg_side == "buy" and parsed_tax is not None and parsed_tax > 0:
        raise ValueError("missed_fill_buy_rejects_tax")
    if parsed_net is not None:
        notional = shares * fill_price
        if leg_side == "sell" and parsed_fee is not None and parsed_tax is not None:
            expected_net = notional - parsed_fee - parsed_tax
            if abs(parsed_net - expected_net) > 1.0 + 1e-9:
                raise ValueError("missed_fill_net_proceeds_mismatch")
        elif leg_side == "buy" and parsed_fee is not None:
            expected_outflow = notional + parsed_fee
            if abs(parsed_net - expected_outflow) > 1.0 + 1e-9:
                raise ValueError("missed_fill_net_proceeds_mismatch")

    resolved_bdate = clean_bdate or intent_trade_date
    dedupe_token = (
        f"req:{clean_req_id}"
        if clean_req_id
        else (f"seq:{clean_fill_seq}" if clean_fill_seq else f"fill:{normalized_filled_at}:{shares}:{fill_price:.6f}")
    )
    resolved_req_id = clean_req_id or f"mf-{clean_boid}-{hashlib.sha256(dedupe_token.encode('utf-8')).hexdigest()[:16]}"
    event_id = _missed_fill_event_id(clean_source, clean_boid, dedupe_token)
    seq_key = clean_fill_seq or f"missed_fill:{resolved_req_id}"

    broker_map = normalize_broker_holdings(broker_holdings) if broker_holdings is not None else None

    def _payload_matches(saved: Mapping[str, Any]) -> bool:
        try:
            saved_price = float(saved.get("price") or 0.0)
        except (TypeError, ValueError):
            return False
        if (
            str(saved.get("broker_order_id") or "").strip() != clean_boid
            or int(saved.get("filled_shares") or 0) != shares
            or abs(saved_price - fill_price) > 1e-9
            or str(saved.get("filled_at") or "").strip() != normalized_filled_at
        ):
            return False
        if parsed_fee is not None and saved.get("fee_twd") != parsed_fee:
            return False
        if parsed_tax is not None and saved.get("tax_twd") != parsed_tax:
            return False
        if parsed_net is not None and saved.get("net_proceeds_twd") != parsed_net:
            return False
        return True

    # 3. Request-ID / deterministic event_id idempotency check BEFORE anti-double-fill / writes.
    existing_event = query_fn(
        "SELECT event_id, payload_json FROM broker_execution_events WHERE event_id = ? LIMIT 1",
        [event_id],
        timeout,
    )
    if existing_event:
        try:
            saved = json.loads(str(existing_event[0].get("payload_json") or "{}"))
        except (TypeError, ValueError):
            saved = {}
        if not isinstance(saved, Mapping) or not _payload_matches(saved):
            return {
                "status": "conflict",
                "ok": False,
                "reason": "missed_fill_request_id_conflict",
                "broker_order_id": clean_boid,
                "request_id": resolved_req_id,
                "event_id": event_id,
            }
        # The event may have been stored by a run that died before the leg or parent intent was updated: finish it now.
        leg_after = saved.get("leg_after")
        leg_needs_heal = isinstance(leg_after, Mapping) and (
            int(leg.get("filled_shares") or 0) < int(leg_after.get("filled_shares") or 0)
            or (
                int(leg.get("filled_shares") or 0) == int(leg_after.get("filled_shares") or 0)
                and str(leg.get("status") or "").upper() == "UNKNOWN"
                and str(leg_after.get("status") or "").upper() != "UNKNOWN"
            )
            or not str(leg.get("broker_order_id") or "").strip()
        )
        intent_needs_heal = False
        if not leg_needs_heal and isinstance(leg_after, Mapping):
            target_intent_status = _compute_intent_status_for_alignment(query_fn, intent_id, timeout=timeout)
            intent_needs_heal = bool(
                target_intent_status
                and str(leg.get("intent_status") or "").upper() != target_intent_status.upper()
            )
        healed = leg_needs_heal or intent_needs_heal
        if leg_needs_heal and not dry_run:
            _apply_missed_fill_to_leg(
                query_fn, execute_fn, leg=leg, broker_order_id=clean_boid, source=clean_source,
                request_id=resolved_req_id, dedupe_token=dedupe_token, leg_after=leg_after, timeout=timeout,
            )
            leg.update({k: leg_after.get(k) for k in ("filled_shares", "average_fill_price", "status")})
        elif intent_needs_heal and not dry_run:
            _refresh_intent_status_for_alignment(query_fn, execute_fn, intent_id, timeout=timeout)
        after = (
            check_broker_ledger_alignment(query_fn, broker_map, today=resolved_bdate, now=current, timeout=timeout)
            if broker_map is not None
            else None
        )
        return {
            "status": "idempotent_replay",
            "ok": True,
            "replayed": True,
            "healed": bool(healed and not dry_run),
            "pending_shares": (
                max(0, int(leg_after["filled_shares"]) - int(leg.get("filled_shares") or 0))
                if leg_needs_heal and dry_run
                else 0
            ),
            "alignment_kind": "missed_fill",
            "alignment_id": resolved_req_id,
            "request_id": resolved_req_id,
            "event_id": event_id,
            "leg_id": leg_id,
            "intent_id": intent_id,
            "broker_order_id": clean_boid,
            "symbol": leg_symbol,
            "side": leg_side,
            "trade_date": intent_trade_date,
            "business_date": resolved_bdate,
            "filled_shares_added": shares,
            "leg_filled_shares": int(leg.get("filled_shares") or 0),
            "leg_average_fill_price": leg.get("average_fill_price"),
            "leg_status": str(leg.get("status") or ""),
            "price": fill_price,
            "filled_at": normalized_filled_at,
            "fee_twd": saved.get("fee_twd"),
            "tax_twd": saved.get("tax_twd"),
            "net_proceeds_twd": saved.get("net_proceeds_twd"),
            "evidence_sha256": saved.get("evidence_sha256"),
            "evidence_note": saved.get("evidence_note"),
            "after": after,
        }

    # 4. Closed-day guard (checked before mutation): reject if trade_date (or business_date) is closed!
    guard_date = min(intent_trade_date, resolved_bdate)
    if enforce_unclosed_snapshot and clean_scope:
        closed_rows = query_fn(
            "SELECT business_date FROM live_daily_snapshots_v1 "
            "WHERE account_scope = ? AND business_date >= ? ORDER BY business_date DESC LIMIT 1",
            [clean_scope, guard_date],
            timeout,
        )
        if closed_rows:
            raise ValueError("live_missed_fill_date_already_closed")

    # 5. Anti-double-fill & overfill guards across existing leg events.
    leg_events = query_fn(
        """SELECT event_id, leg_id, broker_order_id, event_type, event_time, exchange_sequence, payload_json, source
           FROM broker_execution_events
           WHERE leg_id = ? OR broker_order_id = ?
           ORDER BY event_time ASC, received_at ASC, event_id ASC""",
        [leg_id, clean_boid],
        timeout,
    )
    deal_stats = _recompute_deal_fill_totals(leg_events)
    if clean_fill_seq and clean_fill_seq in deal_stats["deal_seqs"]:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_duplicate_fill_seq",
            "broker_order_id": clean_boid,
            "fill_seq": clean_fill_seq,
        }
    fingerprint = (clean_boid, normalized_filled_at, shares, round(fill_price, 6))
    # Two real fills can share time, shares and price; the broker's own sequence tells them apart.
    if fingerprint in deal_stats["unsequenced_fingerprints" if clean_fill_seq else "deal_fingerprints"]:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_duplicate_fill_already_recorded",
            "broker_order_id": clean_boid,
            "filled_at": normalized_filled_at,
            "shares": shares,
            "price": fill_price,
        }

    existing_leg_filled = max(0, int(leg.get("filled_shares") or 0))
    existing_deal_filled = int(deal_stats["deal_shares"])
    if order_total_known:
        existing_filled = existing_deal_filled
        new_total_filled = max(existing_leg_filled, existing_deal_filled + shares)
    else:
        existing_filled = max(existing_leg_filled, existing_deal_filled)
        new_total_filled = existing_filled + shares
    if existing_filled + shares > requested:
        return {
            "status": "rejected",
            "ok": False,
            "reason": "missed_fill_exceeds_requested_shares",
            "broker_order_id": clean_boid,
            "requested_shares": requested,
            "existing_filled_shares": existing_filled,
            "attempted_shares": shares,
            "remaining_unfilled_shares": max(0, requested - existing_filled),
        }

    # 6. Pre-commit post-backfill holdings simulation & validation (atomic zero-write rejection on mismatch!).
    if broker_map is not None:
        all_ledgers_before = compute_all_system_position_ledgers(
            query_fn, today=resolved_bdate, now=current, timeout=timeout
        )
        sym_rec = all_ledgers_before.get(leg_symbol, _empty_ledger(leg_symbol))
        pending = {"buy": 0, "sell": 0}
        pending[leg_side] += new_total_filled - existing_leg_filled
        for other in companion_fills:
            other_side = str(other.get("side") or "").strip().lower()
            if other_side not in pending or str(other.get("symbol") or "").strip().upper() != leg_symbol:
                raise ValueError("missed_fill_companion_fills_must_share_symbol")
            pending[other_side] += int(other["shares"])
        sim_buy = int(sym_rec["filled_buy_shares"]) + pending["buy"]
        sim_sell = int(sym_rec["filled_sell_shares"]) + pending["sell"]
        sim_ledger_shares = max(0, sim_buy - sim_sell + int(sym_rec["alignment_delta_shares"]))
        actual_broker_shares = int(broker_map.get(leg_symbol, 0))
        if sim_ledger_shares != actual_broker_shares:
            return {
                "status": "rejected",
                "ok": False,
                "reason": "missed_fill_post_backfill_holdings_mismatch",
                "broker_order_id": clean_boid,
                "symbol": leg_symbol,
                "side": leg_side,
                "ledger_shares_before": int(sym_rec["ledger_shares"]),
                "projected_ledger_shares": sim_ledger_shares,
                "broker_shares": actual_broker_shares,
                "attempted_shares": shares,
            }

    # 7. Compute exact weighted average price & terminal leg status.
    if order_total_known and existing_leg_filled > existing_deal_filled + shares:
        new_avg_price = leg.get("average_fill_price")
    elif not order_total_known and existing_leg_filled > existing_deal_filled:
        prior_avg_raw = leg.get("average_fill_price")
        prior_avg = float(prior_avg_raw) if prior_avg_raw is not None and float(prior_avg_raw) > 0 else fill_price
        new_avg_price = ((existing_leg_filled * prior_avg) + (shares * fill_price)) / new_total_filled
    else:
        total_notional = deal_stats["deal_notional"] + (shares * fill_price)
        total_priced = deal_stats["deal_priced_shares"] + shares
        new_avg_price = (total_notional / total_priced) if total_priced > 0 else fill_price

    is_prior_day = bool(resolved_bdate and intent_trade_date and intent_trade_date < resolved_bdate)
    if new_total_filled >= requested:
        next_leg_status = "FILLED"
        next_last_error: str | None = None
        completed_at: str | None = normalized_filled_at
    elif is_prior_day or finalize_partial:
        next_leg_status = "CANCELLED"
        next_last_error = PAST_DAY_PARTIAL_FILL_BACKFILLED_REASON
        completed_at = recorded_at
    else:
        next_leg_status = "PARTIALLY_FILLED"
        next_last_error = None
        completed_at = None

    leg_after = {
        "filled_shares": new_total_filled,
        "average_fill_price": new_avg_price,
        "status": next_leg_status,
        "last_error": next_last_error,
        "completed_at": completed_at,
        # Earlier fills existed only as an aggregate: a companion STATUS_RECONCILIATION keeps recomputation exact.
        "needs_reconcile_event": bool(not order_total_known and existing_leg_filled > existing_deal_filled),
    }
    approval_record = (
        {str(k): v for k, v in wei_approval.items()}
        if isinstance(wei_approval, Mapping)
        else None
    )
    event_payload: dict[str, Any] = {
        "schema_version": MISSED_FILL_SCHEMA_VERSION,
        "alignment_kind": "missed_fill",
        "request_id": resolved_req_id,
        "broker_order_id": clean_boid,
        "leg_id": leg_id,
        "intent_id": intent_id,
        "client_tag": leg.get("client_tag"),
        "symbol": leg_symbol,
        "side": leg_side,
        "trade_date": intent_trade_date,
        "business_date": resolved_bdate,
        "filled_shares": shares,
        "quantity": shares,
        "price": fill_price,
        "filled_at": normalized_filled_at,
        "event_time": normalized_filled_at,
        "exchange_sequence": seq_key,
        "actor": clean_actor,
        "recorded_at": recorded_at,
        "status": "deal",
        "leg_after": leg_after,
    }
    if clean_fill_seq is not None:
        event_payload["fill_seq"] = clean_fill_seq
    if clean_scope is not None:
        event_payload["account_scope"] = clean_scope
    if parsed_fee is not None:
        event_payload["fee_twd"] = parsed_fee
    if parsed_tax is not None:
        event_payload["tax_twd"] = parsed_tax
    if parsed_net is not None:
        event_payload["net_proceeds_twd"] = parsed_net
    if clean_evidence is not None:
        event_payload["evidence_sha256"] = clean_evidence
    if clean_note is not None:
        event_payload["evidence_note"] = clean_note
    if approval_record is not None:
        event_payload["wei_approval"] = approval_record

    if dry_run:
        return {
            "status": "dry_run",
            "ok": True,
            "leg_id": leg_id,
            "broker_order_id": clean_boid,
            "symbol": leg_symbol,
            "side": leg_side,
            "trade_date": intent_trade_date,
            "leg_filled_shares": new_total_filled,
            "pending_shares": new_total_filled - existing_leg_filled,
            "remaining_unfilled_shares": requested - existing_filled,
        }

    # 8. Persist DEAL_CALLBACK event atomically (with SQL closed-day guard when enabled).
    if enforce_unclosed_snapshot and clean_scope:
        execute_fn(
            """INSERT INTO broker_execution_events
               (event_id, intent_id, leg_id, broker_order_id, client_tag, event_type,
                event_status, event_time, exchange_sequence, payload_json, source)
               SELECT ?, ?, ?, ?, ?, 'DEAL_CALLBACK', 'deal', ?, ?, ?, ?
               WHERE NOT EXISTS (
                 SELECT 1 FROM live_daily_snapshots_v1 WHERE account_scope = ? AND business_date >= ?
               )
               ON CONFLICT(event_id) DO NOTHING""",
            [
                event_id,
                intent_id,
                leg_id,
                clean_boid,
                leg.get("client_tag"),
                normalized_filled_at,
                seq_key,
                serialize_broker_event_payload_json(event_payload, event_type="DEAL_CALLBACK"),
                clean_source,
                clean_scope,
                guard_date,
            ],
            timeout,
        )
        persisted = query_fn(
            "SELECT event_id FROM broker_execution_events WHERE event_id = ? LIMIT 1",
            [event_id],
            timeout,
        )
        if not persisted:
            closed_post = query_fn(
                "SELECT business_date FROM live_daily_snapshots_v1 "
                "WHERE account_scope = ? ORDER BY business_date DESC LIMIT 1",
                [clean_scope],
                timeout,
            )
            if closed_post and str(closed_post[0].get("business_date") or "") >= guard_date:
                raise ValueError("live_missed_fill_date_already_closed")
            raise RuntimeError("live_missed_fill_not_persisted")
    else:
        execute_fn(
            """INSERT INTO broker_execution_events
               (event_id, intent_id, leg_id, broker_order_id, client_tag, event_type,
                event_status, event_time, exchange_sequence, payload_json, source)
               VALUES (?, ?, ?, ?, ?, 'DEAL_CALLBACK', 'deal', ?, ?, ?, ?)
               ON CONFLICT(event_id) DO NOTHING""",
            [
                event_id,
                intent_id,
                leg_id,
                clean_boid,
                leg.get("client_tag"),
                normalized_filled_at,
                seq_key,
                serialize_broker_event_payload_json(event_payload, event_type="DEAL_CALLBACK"),
                clean_source,
            ],
            timeout,
        )

    # 9. Update leg + parent intent (4-way consistency). A rerun after a crash here finishes from `leg_after`.
    _apply_missed_fill_to_leg(
        query_fn, execute_fn, leg=leg, broker_order_id=clean_boid, source=clean_source,
        request_id=resolved_req_id, dedupe_token=dedupe_token, leg_after=leg_after, timeout=timeout,
    )

    after = (
        check_broker_ledger_alignment(query_fn, broker_map, today=resolved_bdate, now=current, timeout=timeout)
        if broker_map is not None
        else None
    )
    return {
        "status": "backfilled",
        "ok": True,
        "replayed": False,
        "alignment_kind": "missed_fill",
        "alignment_id": resolved_req_id,
        "request_id": resolved_req_id,
        "event_id": event_id,
        "leg_id": leg_id,
        "intent_id": intent_id,
        "broker_order_id": clean_boid,
        "symbol": leg_symbol,
        "side": leg_side,
        "trade_date": intent_trade_date,
        "business_date": resolved_bdate,
        "filled_shares_added": shares,
        "leg_filled_shares": new_total_filled,
        "leg_requested_shares": requested,
        "leg_average_fill_price": new_avg_price,
        "leg_status": next_leg_status,
        "price": fill_price,
        "filled_at": normalized_filled_at,
        "fee_twd": parsed_fee,
        "tax_twd": parsed_tax,
        "net_proceeds_twd": parsed_net,
        "evidence_sha256": clean_evidence,
        "evidence_note": clean_note,
        "source": clean_source,
        "after": after,
    }


_TAIPEI = timezone(timedelta(hours=8))


def plan_order_backfill(
    query_fn: QueryFn,
    *,
    leg: Mapping[str, Any],
    records: Iterable[Mapping[str, Any]],
    source: str,
    account_scope: str | None,
    now: datetime,
    timeout: float = 5.0,
) -> tuple[dict[str, Any], str | None]:
    """Validate the broker's COMPLETE fill list of one order and drop the fills we already received (zero writes).

    Returns `({"tranches", "added_shares"}, None)` or `({}, reason)`.
    """
    boid = str(leg.get("broker_order_id") or "").strip()
    symbol = str(leg.get("symbol") or "").strip().upper()
    side = str(leg.get("side") or "").strip().lower()
    events = query_fn(
        """SELECT event_id, leg_id, broker_order_id, event_type, event_time, exchange_sequence, payload_json, source
           FROM broker_execution_events WHERE leg_id = ? OR broker_order_id = ?""",
        [leg.get("leg_id"), boid],
        timeout,
    )
    stats = _recompute_deal_fill_totals(events)
    event_ids = {str(row.get("event_id") or "") for row in events}
    tranches: list[dict[str, Any]] = []
    history_total = 0
    new_shares = 0
    for item in records:
        shares = item.get("filled_shares") if "filled_shares" in item else item.get("shares")
        if isinstance(shares, bool) or not isinstance(shares, int) or shares <= 0:
            return {}, "missed_fill_shares_invalid"
        try:
            price = _finite_pos_float(
                item.get("price") if "price" in item else item.get("fill_price"), err="missed_fill_price_invalid"
            )
            filled_at = _parse_strict_filled_at(
                item.get("filled_at") or item.get("event_time") or item.get("ts"), now_utc=now
            )
            fee = item.get("fee_twd") if "fee_twd" in item else item.get("fee")
            tax = item.get("tax_twd") if "tax_twd" in item else item.get("tax")
            fee = _finite_non_neg_float(fee, err="missed_fill_fee_invalid") if fee is not None else None
            tax = _finite_non_neg_float(tax, err="missed_fill_tax_invalid") if tax is not None else None
            if side == "buy" and tax:
                raise ValueError("missed_fill_buy_rejects_tax")
        except ValueError as exc:
            return {}, str(exc)
        # A ROD order only fills on its own trading day; another date means a wrong order id or a wrong clock.
        leg_day = str(leg.get("trade_date") or "").strip()
        if leg_day and datetime.fromisoformat(filled_at).astimezone(_TAIPEI).date().isoformat() != leg_day:
            return {}, "missed_fill_filled_at_trade_date_mismatch"
        rec_symbol = item.get("symbol") or item.get("code")
        rec_side = item.get("side") or item.get("action")
        rec_scope = str(item.get("account_scope") or "").strip()
        if rec_symbol is not None and str(rec_symbol).strip().upper() != symbol:
            return {}, "missed_fill_symbol_mismatch"
        if rec_side is not None and str(rec_side).strip().lower() != side:
            return {}, "missed_fill_side_mismatch"
        if account_scope and rec_scope and rec_scope != account_scope:
            return {}, "missed_fill_account_scope_mismatch"
        seq = str(item.get("fill_seq") or item.get("exchange_sequence") or item.get("deal_id") or "").strip() or None
        history_total += shares
        token = f"seq:{seq}" if seq else f"fill:{filled_at}:{shares}:{price:.6f}"
        ours = _missed_fill_event_id(source, boid, token) in event_ids  # replay it: heals a half-finished write
        fingerprint = (boid, filled_at, shares, round(price, 6))
        known = (seq is not None and seq in stats["deal_seqs"]) or (
            fingerprint in stats["unsequenced_fingerprints" if seq else "deal_fingerprints"]
        )
        if known and not ours:
            continue
        if not known:
            new_shares += shares
        tranches.append({
            "shares": shares,
            "price": price,
            "filled_at": filled_at,
            "fill_seq": seq,
            "fee_twd": fee,
            "tax_twd": tax,
            "account_scope": account_scope or rec_scope or None,
        })
    recorded = max(0, int(leg.get("filled_shares") or 0))
    total = max(recorded, int(stats["deal_shares"]) + new_shares)
    if total > int(leg.get("requested_shares") or 0):
        return {}, "missed_fill_exceeds_requested_shares"
    if history_total < recorded:
        return {}, "missed_fill_history_incomplete"
    if int(stats["deal_shares"]) > 0 and int(stats["deal_shares"]) + new_shares > history_total:
        return {}, "missed_fill_fill_seq_mismatch"
    return {"tranches": tranches, "added_shares": total - recorded}, None


def lookup_leg_symbol_by_broker_order_id(
    query_fn: QueryFn,
    broker_order_id: str,
    *,
    timeout: float = 5.0,
) -> str | None:
    """Resolve the stock symbol for an existing broker_order_id without leaking SQL into CLI tools."""
    clean_boid = str(broker_order_id or "").strip()
    if not clean_boid:
        return None
    rows = query_fn(
        "SELECT i.symbol FROM broker_execution_legs l "
        "JOIN broker_execution_intents i ON i.intent_id = l.intent_id "
        "WHERE l.broker_order_id = ? LIMIT 1",
        [clean_boid],
        timeout,
    )
    if not rows:
        return None
    sym = str(rows[0].get("symbol") or "").strip().upper()
    return sym or None


def dry_run_missed_fill(
    query_fn: QueryFn,
    *,
    payload: Mapping[str, Any] | None = None,
    now_utc: datetime | None = None,
    **fill: Any,
) -> dict[str, Any]:
    """Read-only preflight for manual `--kind missed_fill`: the checks of `record_missed_fill`, zero writes."""

    def _no_write(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("missed_fill_dry_run_must_not_write")

    try:
        res = record_missed_fill(query_fn, _no_write, dry_run=True, now=now_utc, **fill)
    except ValueError as exc:
        res = {"ok": False, "reason": str(exc), "broker_order_id": fill.get("broker_order_id")}
    replay = res.get("status") == "idempotent_replay"
    return {
        **res,
        "mode": "dry_run",
        "applied": False,
        "alignment_kind": "missed_fill",
        "idempotent_existing": replay,
        "request_id": fill.get("request_id"),
        "payload": dict(payload or {}),
    }
