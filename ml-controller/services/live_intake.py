"""R21 Live intake: follow Paper's committed orders into the Live account (Wei D-6).

Pull model (L0 B): a non-native caller runs `run_live_intake` after the Paper
intraday/EOD tasks. Live reads only committed Paper orders (`paper_orders`),
never Paper cash, positions or NAV, and never runs its own allocator.

Every Paper order gets one immutable `live_intake_orders_v1` row with the
conversion and its sha. A row is marked UNKNOWN *before* the relay call, so a
crash or an unclear answer can never lead to a second submission; UNKNOWN only
settles to RELAYED or BLOCKED by reconciliation (NEW-37 §1).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Mapping, Protocol
from zoneinfo import ZoneInfo

from services.broker_execution_contract import CLOCK_SKEW_SECONDS, TERMINAL_LEG_STATES
from services.broker_execution_repository import (
    check_broker_ledger_alignment,
    compute_all_system_position_ledgers,
    compute_system_position_ledger,
)
from services.live_position_alignment import PAST_DAY_ABSENT_REASON
from services.execution_submission_control import (
    _accepts_kwarg,
    notify_trial_degraded_sell,
    unreadable_control_reason,
)
from services.finlab_execution_preview_service import round_tw_tick_price
from services.live_config import (
    LiveConfigInvalid,
    buy_cash_required,
    in_continuous_session,
    session_close_at,
    validate_live_config,
)
from services.live_intake_alerts import compute_order_telemetry
from services.live_ledger import account_holdings, account_nav, pending_settlement_total
from services.live_paper_reader import PaperDenominatorNotReady
from services.tw_trading_calendar import previous_trading_day
from services.live_trial import (
    DEGRADED_SELL_ONLY_REASONS,
    TrialAuthorizationError,
    check_trial_buy_caps,
    check_trial_window,
    is_trial_enabled,
    load_trial_authorization,
)
from services.pg_native_routing import (
    DualSql,
    FlowRoutingContext,
    active_routing_engine,
    current_flow_routing,
    routed_execute,
    routed_pg_transaction,
    routed_query,
)

# Card #980: Serialize live_intake_alert_state_v1 writes identically with execution_submission_control.py.
LIVE_INTAKE_ALERT_STATE_PG_LOCK_TIMEOUT_SQL = "SET LOCAL lock_timeout = '5s'"
LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))"
)

_INTAKE_ORDER_COLS_D1 = (
    "paper_order_ref,trade_date,symbol,side,paper_shares,live_shares,"
    "idempotency_key,conversion_json,conversion_sha256,status,status_reason,"
    "sent_on,created_at,updated_at"
)
_INTAKE_ORDER_COLS_PG = (
    "paper_order_ref, trade_date, symbol, side, paper_shares, live_shares, "
    "idempotency_key, conversion_json, conversion_sha256, status, status_reason, "
    "sent_on, created_at, updated_at"
)
_INTAKE_ORDER_INSERT_COLS_D1 = f"{_INTAKE_ORDER_COLS_D1},writer"
_INTAKE_ORDER_INSERT_COLS_PG = f"{_INTAKE_ORDER_COLS_PG}, writer"

_INTAKE_SQL_ALERT_INSERT = DualSql(
    statement_id="exec.live_intake_alert_state.insert",
    d1_sql=(
        "INSERT INTO live_intake_alert_state_v1 (alert,alert_day,reason,token,writer,updated_at) VALUES (?,?,?,?,?,?) "
        "ON CONFLICT(alert,alert_day,reason) DO NOTHING"
    ),
    pg_sql=(
        "INSERT INTO execution.live_intake_alert_state_v1 (alert, alert_day, reason, token, writer, updated_at) "
        "VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (alert, alert_day, reason) DO NOTHING"
    ),
)
_INTAKE_SQL_ALERT_GET_TOKEN = DualSql(
    statement_id="exec.live_intake_alert_state.get_token",
    d1_sql="SELECT token FROM live_intake_alert_state_v1 WHERE alert=? AND alert_day=? AND reason=?",
    pg_sql=(
        "SELECT token FROM execution.live_intake_alert_state_v1 "
        "WHERE alert = $1 AND alert_day = $2 AND reason = $3"
    ),
)
_INTAKE_SQL_ALERT_PRUNE_OLD = DualSql(
    statement_id="exec.live_intake_alert_state.prune_old",
    d1_sql="DELETE FROM live_intake_alert_state_v1 WHERE alert=? AND alert_day<?",
    pg_sql="DELETE FROM execution.live_intake_alert_state_v1 WHERE alert = $1 AND alert_day < $2",
)
_INTAKE_SQL_ALERT_EXISTS = DualSql(
    statement_id="exec.live_intake_alert_state.exists",
    d1_sql="SELECT 1 FROM live_intake_alert_state_v1 WHERE alert=?",
    pg_sql="SELECT 1 FROM execution.live_intake_alert_state_v1 WHERE alert = $1",
)
_INTAKE_SQL_ALERT_CLEAR = DualSql(
    statement_id="exec.live_intake_alert_state.clear",
    d1_sql="DELETE FROM live_intake_alert_state_v1 WHERE alert=?",
    pg_sql="DELETE FROM execution.live_intake_alert_state_v1 WHERE alert = $1",
)
_INTAKE_SQL_ALERT_CLEAR_REASON = DualSql(
    statement_id="exec.live_intake_alert_state.clear_reason",
    d1_sql="DELETE FROM live_intake_alert_state_v1 WHERE alert=? AND alert_day=? AND reason=?",
    pg_sql=(
        "DELETE FROM execution.live_intake_alert_state_v1 "
        "WHERE alert = $1 AND alert_day = $2 AND reason = $3"
    ),
)
_INTAKE_SQL_ALERT_LIST = DualSql(
    statement_id="exec.live_intake_alert_state.list",
    d1_sql="SELECT reason FROM live_intake_alert_state_v1 WHERE alert=? AND alert_day=? ORDER BY updated_at, reason",
    pg_sql=(
        "SELECT reason FROM execution.live_intake_alert_state_v1 "
        "WHERE alert = $1 AND alert_day = $2 ORDER BY updated_at, alert, alert_day, reason"
    ),
)
_INTAKE_SQL_ORDER_GET = DualSql(
    statement_id="exec.live_intake_orders.get",
    d1_sql=f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 WHERE paper_order_ref=?",
    pg_sql=f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 WHERE paper_order_ref = $1",
)
_INTAKE_SQL_ORDER_INSERT = DualSql(
    statement_id="exec.live_intake_orders.insert",
    d1_sql=(
        f"INSERT INTO live_intake_orders_v1 ({_INTAKE_ORDER_INSERT_COLS_D1}) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(paper_order_ref) DO NOTHING"
    ),
    pg_sql=(
        f"INSERT INTO execution.live_intake_orders_v1 ({_INTAKE_ORDER_INSERT_COLS_PG}) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) "
        "ON CONFLICT (paper_order_ref) DO NOTHING"
    ),
)
_INTAKE_SQL_ORDER_TRANSITION = DualSql(
    statement_id="exec.live_intake_orders.transition",
    d1_sql=(
        "UPDATE live_intake_orders_v1 SET status=?, status_reason=?, updated_at=?, "
        "idempotency_key=COALESCE(idempotency_key, ?), sent_on=COALESCE(?, sent_on) "
        "WHERE paper_order_ref=? AND status=? RETURNING status, status_reason"
    ),
    pg_sql=(
        "UPDATE execution.live_intake_orders_v1 "
        "SET status = $1, status_reason = $2, updated_at = $3, "
        "idempotency_key = COALESCE(idempotency_key, $4::text), sent_on = COALESCE($5::text, sent_on) "
        "WHERE paper_order_ref = $6 AND status = $7 RETURNING status, status_reason"
    ),
)
_INTAKE_SQL_ORDER_PENDING = DualSql(
    statement_id="exec.live_intake_orders.pending",
    d1_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 "
        "WHERE status IN ('RECEIVED','DEFERRED','UNKNOWN') ORDER BY created_at, paper_order_ref"
    ),
    pg_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 "
        "WHERE status IN ('RECEIVED', 'DEFERRED', 'UNKNOWN') ORDER BY created_at, paper_order_ref"
    ),
)
_INTAKE_SQL_ORDER_DAY_ROWS = DualSql(
    statement_id="exec.live_intake_orders.day_rows",
    d1_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 WHERE trade_date=? "
        "ORDER BY created_at, paper_order_ref"
    ),
    pg_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 WHERE trade_date = $1 "
        "ORDER BY created_at, paper_order_ref"
    ),
)
_INTAKE_SQL_ORDER_SENT_ROWS = DualSql(
    statement_id="exec.live_intake_orders.sent_rows",
    d1_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 WHERE sent_on=? "
        "ORDER BY created_at, paper_order_ref"
    ),
    pg_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 WHERE sent_on = $1 "
        "ORDER BY created_at, paper_order_ref"
    ),
)
_INTAKE_SQL_ORDER_FIRST_DATE = DualSql(
    statement_id="exec.live_intake_orders.first_trade_date",
    d1_sql="SELECT MIN(trade_date) AS first FROM live_intake_orders_v1",
    pg_sql="SELECT MIN(trade_date) AS first FROM execution.live_intake_orders_v1",
)
_INTAKE_SQL_ORDER_SYMBOL_ROWS = DualSql(
    statement_id="exec.live_intake_orders.symbol_rows",
    d1_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 WHERE symbol=? "
        "ORDER BY created_at, paper_order_ref"
    ),
    pg_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 WHERE symbol = $1 "
        "ORDER BY created_at, paper_order_ref"
    ),
)
_INTAKE_SQL_ORDER_BUY_ROWS_SINCE = DualSql(
    statement_id="exec.live_intake_orders.buy_rows_since",
    d1_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_D1} FROM live_intake_orders_v1 "
        "WHERE trade_date>=? AND status IN ('RELAYED','UNKNOWN') AND side='buy' "
        "ORDER BY created_at, paper_order_ref"
    ),
    pg_sql=(
        f"SELECT {_INTAKE_ORDER_COLS_PG} FROM execution.live_intake_orders_v1 "
        "WHERE trade_date >= $1 AND status IN ('RELAYED', 'UNKNOWN') AND side = 'buy' "
        "ORDER BY created_at, paper_order_ref"
    ),
)

LIVE_INTAKE_DUAL_SQLS: tuple[DualSql, ...] = (
    _INTAKE_SQL_ALERT_INSERT,
    _INTAKE_SQL_ALERT_GET_TOKEN,
    _INTAKE_SQL_ALERT_PRUNE_OLD,
    _INTAKE_SQL_ALERT_EXISTS,
    _INTAKE_SQL_ALERT_CLEAR,
    _INTAKE_SQL_ALERT_CLEAR_REASON,
    _INTAKE_SQL_ALERT_LIST,
    _INTAKE_SQL_ORDER_GET,
    _INTAKE_SQL_ORDER_INSERT,
    _INTAKE_SQL_ORDER_TRANSITION,
    _INTAKE_SQL_ORDER_PENDING,
    _INTAKE_SQL_ORDER_DAY_ROWS,
    _INTAKE_SQL_ORDER_SENT_ROWS,
    _INTAKE_SQL_ORDER_FIRST_DATE,
    _INTAKE_SQL_ORDER_SYMBOL_ROWS,
    _INTAKE_SQL_ORDER_BUY_ROWS_SINCE,
)

SCHEMA_VERSION = "live-intake-conversion-v1"
TW = ZoneInfo("Asia/Taipei")
IDEMPOTENCY_PREFIX = "live-intake:"
# Every pass summary carries these lists, empty when nothing happened.
SUMMARY_LISTS = ("recorded", "relayed", "blocked", "unknown", "deferred", "waiting", "warnings")
# Any of these means the broker may hold the order, so the intake row can only be RELAYED.
BROKER_REACHED_LEG_STATES = {"SUBMITTING", "ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED", "CANCELLED", "UNKNOWN"}
# CR r2 F2: minimum remaining packet TTL before marking UNKNOWN / relaying to gateway.
MIN_PACKET_TTL_MARGIN_SECONDS = 1.0
# Gateway pre-reserve block codes caused by transient packet TTL expiry (eligible for same-day retry).
EXPIRED_PACKET_BLOCK_CODES = frozenset({
    "execution_packet_expired",
    "execution_packet_stale_or_future",
    "execution_packet_expired_before_reserve",
    "execution_packet_expired_before_leg",
    "execution_packet_expired_before_place_order",
    "packet_expired",
})
# CR r3 F4 + CR r4 F1: transient read/availability failures eligible for same-day retry
# (genuine policy blocks like maxSingleOrderValue, maxDailyOrders, maxPriceDeviation, hub_stale
# continue to defer to the next trading day).
TRANSIENT_PRE_RESERVE_BLOCK_PREFIXES = (
    "pre_submit_revalidation_failed",
    "leg_market_data_revalidation_failed",
    "authoritative_hub_request_failed",
    "authoritative_hub_timeout",
    "authoritative_snapshot_unavailable",
    "execution_control_plane_unavailable",
    "live_account_unavailable",
    "broker_truth_unavailable",
    "quote_timeout",
)
MAX_SAME_DAY_SELL_RETRIES = 6


NEVER_SUBMITTED_CLOSE_REASONS = frozenset({
    "past_trading_day_unsubmitted_reserved_lapsed", "eod_unsubmitted_reserved_lapsed",
})


def leg_never_submitted(leg: Mapping[str, Any]) -> bool:
    """A RESERVED leg the gateway closed without ever claiming it: no broker order can exist."""
    return (str(leg.get("status") or "") == "CANCELLED"
            and str(leg.get("last_error") or "") in NEVER_SUBMITTED_CLOSE_REASONS
            and not str(leg.get("broker_order_id") or "").strip()
            and leg.get("filled_shares") in (0, None, "0"))


def leg_reached_broker(leg: Mapping[str, Any]) -> bool:
    """CR r2 F1: True if a gateway leg has ANY evidence of having reached the broker.

    Evidence includes:
    - status in BROKER_REACHED_LEG_STATES
    - non-empty broker_order_id (even if status is REJECTED or RESERVED)
    - filled_shares > 0 (e.g., partial fill followed by cancel failure -> REJECTED)
    - unparseable filled_shares (fail-closed)
    """
    status = str(leg.get("status") or "")
    if leg_never_submitted(leg):
        return False
    if status in BROKER_REACHED_LEG_STATES:
        return True
    if str(leg.get("broker_order_id") or "").strip():
        return True
    raw_filled = leg.get("filled_shares")
    if raw_filled is not None:
        if isinstance(raw_filled, bool):
            return True
        try:
            if int(raw_filled) > 0:
                return True
        except (TypeError, ValueError):
            return True
    return False


def is_intent_not_found_404(lifecycle: Mapping[str, Any]) -> bool:
    """True only when gateway status returned HTTP 404 AND body confirms 'execution intent not found'."""
    if lifecycle.get("reason") != "execution_gateway_status_http_404":
        return False
    detail = str(lifecycle.get("detail") or lifecycle.get("body") or "").lower()
    return "execution intent not found" in detail


def _extract_block_reason_tokens(result: Mapping[str, Any]) -> list[str]:
    """Extract specific block/leg error tokens without letting a generic top-level wrapper
    mask specific blocked_reasons or leg last_error values."""
    specific: list[str] = []
    for raw in result.get("blocked_reasons") or []:
        for part in str(raw or "").split(","):
            tok = part.strip()
            if tok:
                specific.append(tok)
    legs = result.get("legs")
    if isinstance(legs, list):
        for leg in legs:
            if isinstance(leg, Mapping):
                for part in str(leg.get("last_error") or "").split(","):
                    tok = part.strip()
                    if tok:
                        specific.append(tok)
    top = str(result.get("reason") or "").strip()
    if top and not (top == "leg_market_data_revalidation_failed" and specific):
        specific.append(top)
    return specific


def _token_is_expired_packet(token: str) -> bool:
    low = token.strip().lower()
    if not low or "live_trading_approval_expired" in low:
        return False
    return low in EXPIRED_PACKET_BLOCK_CODES or any(code in low for code in EXPIRED_PACKET_BLOCK_CODES)


def _token_is_transient_read_failure(token: str) -> bool:
    raw = token.strip()
    if not raw:
        return False
    if unreadable_control_reason(raw) is not None:
        return True
    low = raw.lower()
    # Bare "leg_market_data_revalidation_failed" without an exception suffix is a generic
    # wrapper; require ":<Exc>" for that prefix so policy blocks (e.g. snapshot_stale) don't match.
    if low == "leg_market_data_revalidation_failed":
        return False
    return any(low == prefix or low.startswith(prefix + ":") for prefix in TRANSIENT_PRE_RESERVE_BLOCK_PREFIXES)


def is_expired_packet_block(result: Mapping[str, Any]) -> bool:
    """CR r2 F2 + r4 F1: True when a gateway block was caused by packet expiry/staleness."""
    return any(_token_is_expired_packet(tok) for tok in _extract_block_reason_tokens(result))


def is_transient_pre_reserve_block(result: Mapping[str, Any]) -> bool:
    """CR r3 F4 + r4 F1: True when a block was caused by a transient unreadable dependency
    (control read, gateway D1/KV read, quote hub timeout) rather than a policy/risk violation."""
    return any(_token_is_transient_read_failure(tok) for tok in _extract_block_reason_tokens(result))


def is_same_day_retryable_pre_reserve_block(result: Mapping[str, Any]) -> bool:
    """True when a pre-reserve sell block should retry same day (expired packet OR transient read error)."""
    return is_expired_packet_block(result) or is_transient_pre_reserve_block(result)


def _legs_all_rejected_retryable(legs: Any) -> tuple[bool, str, bool]:
    """CR r4 F1(2): True iff legs is non-empty, EVERY leg is REJECTED with NO broker_order_id
    and filled_shares == 0, and the failure reason is packet expiry or transient read failure.
    Returns (retryable, detail_str, is_expired).
    """
    if not isinstance(legs, list) or not legs:
        return False, "", False
    tokens: list[str] = []
    for leg in legs:
        if not isinstance(leg, Mapping):
            return False, "", False
        if str(leg.get("status") or "").upper() != "REJECTED":
            return False, "", False
        if leg_reached_broker(leg):
            return False, "", False
        for part in str(leg.get("last_error") or "").split(","):
            tok = part.strip()
            if tok:
                tokens.append(tok)
    if not tokens:
        return False, "", False
    expired = any(_token_is_expired_packet(t) for t in tokens)
    transient = any(_token_is_transient_read_failure(t) for t in tokens)
    if not (expired or transient):
        return False, "", False
    return True, tokens[0][:200], expired


def is_post_reserve_all_rejected_retryable(result: Mapping[str, Any]) -> tuple[bool, str, bool]:
    """CR r4 F1(2): post-reserve gateway block where EVERY leg is REJECTED, no broker_order_id,
    filled_shares == 0, and cause is packet expiry or transient read failure."""
    if str(result.get("status") or "").lower() != "blocked":
        return False, "", False
    if result.get("submitted_orders"):
        return False, "", False
    legs = result.get("legs")
    if not isinstance(legs, list) or not legs:
        return False, "", False
    for leg in legs:
        if not isinstance(leg, Mapping):
            return False, "", False
        if str(leg.get("status") or "").upper() != "REJECTED" or leg_reached_broker(leg):
            return False, "", False
    tokens = _extract_block_reason_tokens(result)
    expired = any(_token_is_expired_packet(t) for t in tokens)
    transient = any(_token_is_transient_read_failure(t) for t in tokens)
    if not (expired or transient):
        return False, "", False
    detail = tokens[0][:200] if tokens else str(result.get("reason") or "")[:200]
    return True, detail, expired


def _partial_unsent_shares(result: Mapping[str, Any], attempted_shares: int) -> tuple[int, int]:
    """CR r4 F1(3): compute (submitted_shares, unsent_shares) for a partial multi-leg submit."""
    legs = result.get("legs")
    submitted_orders = result.get("submitted_orders")
    submitted_from_orders = 0
    if isinstance(submitted_orders, list):
        for item in submitted_orders:
            if isinstance(item, Mapping):
                submitted_from_orders += max(0, int(item.get("shares") or 0))
    unsent_from_legs = 0
    if isinstance(legs, list) and legs:
        for leg in legs:
            if (
                isinstance(leg, Mapping)
                and str(leg.get("status") or "").upper() == "REJECTED"
                and not leg_reached_broker(leg)
            ):
                unsent_from_legs += max(0, int(leg.get("requested_shares") or 0))
    if unsent_from_legs > 0:
        submitted = submitted_from_orders if submitted_from_orders > 0 else max(0, attempted_shares - unsent_from_legs)
        return submitted, unsent_from_legs
    if submitted_from_orders > 0 and submitted_from_orders < attempted_shares:
        return submitted_from_orders, attempted_shares - submitted_from_orders
    return attempted_shares, 0


def _is_same_day_retry(row: Mapping[str, Any]) -> bool:
    try:
        parsed = json.loads(row.get("status_reason") or "{}")
        return isinstance(parsed, Mapping) and parsed.get("same_day_retry") is True
    except (TypeError, ValueError):
        return False


def _remaining_packet_ttl_seconds(packet: Mapping[str, Any], moment: datetime) -> float | None:
    expires = _time(packet.get("expires_at"))
    if expires is None:
        return None
    return (expires - moment).total_seconds()


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode()).hexdigest()


def _positive(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return None
    return float(value)


def _whole(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def paper_order_ref(order: Mapping[str, Any]) -> str:
    return f"paper_orders:{int(order['id'])}"


def paper_order_time(order: Mapping[str, Any]) -> datetime:
    """paper_orders.created_at is SQLite datetime('now'): UTC without an offset."""
    text = str(order.get("created_at") or "")
    stamp = datetime.fromisoformat(text.replace(" ", "T"))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return stamp.astimezone(TW)


def tw_order_legs(shares: int) -> list[dict[str, Any]]:
    """Board lots plus one odd-lot leg, the same split as Worker buildTwOrderLegs."""
    board, odd = (shares // 1000) * 1000, shares % 1000
    legs = []
    if board:
        legs.append({"lotType": "board_lot", "shares": board, "finlabQuantity": board // 1000, "oddLot": False})
    if odd:
        legs.append({"lotType": "odd_lot", "shares": odd, "finlabQuantity": odd, "oddLot": True})
    return legs


def _max_affordable_shares(cash: float, price: float, fees: Mapping[str, Any]) -> int | None:
    """Largest share count whose notional plus per-leg buy commission fits in cash.

    The requirement is not monotone across a board-lot boundary, so this walks down
    from an upper bound that ignores the minimums (at most ~2 x minCommission / price steps).
    """
    if buy_cash_required(1, price, fees) is None:
        return None
    shares = max(0, math.floor(cash / (price * (1 + float(fees["commission"])))))
    while shares > 0 and buy_cash_required(shares, price, fees) > cash:
        shares -= 1
    return shares


def convert_paper_order(
    *,
    order: Mapping[str, Any],
    paper_position_before: int,
    paper_portfolio_value: float | None,
    live_nav: float,
    live_position_shares: int,
    live_available_cash: float,
    fees: Mapping[str, Any] | None,
    risk_config: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Scale one committed Paper order (Wei D-6). Pure; returns status, shares and the record.

    Buy (3a/3b): floor(Paper shares x Live NAV / Paper portfolioValue), cut by broker cash
    (per-leg fees from trading:config) and trading:risk_config.order.maxSingleOrderValue.
    Sell (3e, Wei 10/29): min(floor(Paper sold / Paper held before x Live shares), Live shares);
    a Paper flatten sells every Live share. Paper holdings come from committed orders only.
    """
    side = str(order.get("side") or "")
    paper_shares = _whole(order.get("shares"))
    price = _positive(order.get("price"))
    inputs = {"paper_order_ref": paper_order_ref(order), "side": side, "symbol": str(order.get("symbol") or ""),
              "paper_shares": paper_shares, "paper_price": price, "paper_position_before": paper_position_before,
              "paper_portfolio_value": paper_portfolio_value, "live_nav": live_nav,
              "live_position_shares": live_position_shares, "live_available_cash": live_available_cash}
    record: dict[str, Any] = {"schema_version": SCHEMA_VERSION, "inputs": inputs, "truncations": []}

    def done(status: str, shares: int, reason: str | None) -> dict[str, Any]:
        record.update(status=status, live_shares=shares, reason=reason)
        return {"status": status, "live_shares": shares, "limit_price": record.get("limit_price"),
                "reason": reason, "conversion": record, "conversion_sha256": _sha(record)}

    if side not in {"buy", "sell"} or not paper_shares or price is None or not inputs["symbol"]:
        return done("BLOCKED", 0, "paper_order_invalid")
    try:
        tick_price = round_tw_tick_price(price, side=side)
    except ValueError:
        return done("BLOCKED", 0, "paper_order_invalid")
    record["limit_price"] = tick_price
    if _whole(live_position_shares) is None:
        return done("BLOCKED", 0, "live_account_invalid")
    if side == "sell":  # converts from Live shares only: no NAV needed (Wei 10/30 Q2)
        if _whole(paper_position_before) is None or paper_shares > paper_position_before:
            return done("BLOCKED", 0, "paper_position_inconsistent")
        flatten = paper_shares == paper_position_before
        record["paper_flattened"] = flatten
        record["sell_fraction"] = [paper_shares, paper_position_before]
        # Integer arithmetic: floor(sold / held x Live shares) never exceeds Live shares.
        shares = live_position_shares if flatten else paper_shares * live_position_shares // paper_position_before
        if shares:
            return done("RECEIVED", shares, None)
        return done("SKIPPED", 0, "live_position_empty" if not live_position_shares else "live_shares_zero")

    if _positive(live_nav) is None:
        return done("BLOCKED", 0, "live_account_invalid")
    denominator = _positive(paper_portfolio_value)
    if denominator is None:
        return done("BLOCKED", 0, "paper_denominator_unavailable")
    ratio = live_nav / denominator
    record["ratio"] = ratio
    shares = math.floor(paper_shares * ratio)
    affordable = _max_affordable_shares(live_available_cash, tick_price, fees) if fees is not None else None
    if affordable is None:
        return done("BLOCKED", 0, "trading_fees_unavailable")
    order_cfg = risk_config.get("order") if isinstance(risk_config, Mapping) else None
    cap_value = _positive(order_cfg.get("maxSingleOrderValue")) if isinstance(order_cfg, Mapping) else None
    if cap_value is None:
        return done("BLOCKED", 0, "risk_config_unavailable")
    for by, limit in (("broker_cash", affordable), ("max_single_order_value", math.floor(cap_value / tick_price))):
        if shares > limit:
            record["truncations"].append({"by": by, "from": shares, "to": limit})
            shares = limit
    return done("RECEIVED" if shares else "SKIPPED", shares, None if shares else "live_shares_zero")


def live_intent(order: Mapping[str, Any], shares: int, limit_price: float) -> dict[str, Any]:
    """The Live order intent the gateway validates; no Paper sizing authority is carried over."""
    return {
        "schemaVersion": "stockvision-order-intent-v1",
        "tradeDate": None,  # set by the packet builder to the Live trade date
        "symbol": str(order["symbol"]),
        "side": str(order["side"]),
        "liveSubmitRequested": False,
        "requestedShares": shares,
        "limitPrice": limit_price,
        "minPrice": limit_price,
        "maxPrice": limit_price,
        "orderLegs": tw_order_legs(shares),
        "source": "live_intake_r21",
        "paperOrderRef": paper_order_ref(order),
    }


class IntakeRepository(Protocol):
    def get(self, ref: str) -> dict[str, Any] | None: ...
    def insert(self, row: Mapping[str, Any]) -> dict[str, Any]: ...
    def transition(self, ref: str, *, expected: str, status: str, reason: str | None,
                   idempotency_key: str | None = None, sent_on: str | None = None) -> bool: ...
    def pending(self) -> list[dict[str, Any]]: ...
    def day_rows(self, trade_date: str) -> list[dict[str, Any]]: ...
    def sent_rows(self, sent_on: str) -> list[dict[str, Any]]: ...
    def first_trade_date(self) -> str | None: ...
    def symbol_rows(self, symbol: str) -> list[dict[str, Any]]: ...
    def buy_rows_since(self, start_date: str) -> list[dict[str, Any]]: ...
    def raise_alert(self, alert: str, day: str, reason: str) -> bool: ...
    def clear_alert(self, alert: str) -> None: ...


class D1IntakeRepository:
    """live_intake_orders_v1 on the execution DB; the 0008 trigger keeps conversions immutable."""

    _COLUMNS = ("paper_order_ref", "trade_date", "symbol", "side", "paper_shares", "live_shares",
                "idempotency_key", "conversion_json", "conversion_sha256", "status", "status_reason",
                "sent_on", "created_at", "updated_at")
    _INSERT_COLUMNS = (*_COLUMNS, "writer")

    def __init__(
        self,
        *,
        query: Callable | None = None,
        execute: Callable | None = None,
        now: Callable[[], datetime] | None = None,
        routing: FlowRoutingContext | None = None,
    ) -> None:
        if (query is None) != (execute is None):
            raise ValueError("both_live_intake_transports_required")
        self._query, self._execute = query, execute
        self._now = now or (lambda: datetime.now(timezone.utc))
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

    def _run_execute(self, dual_sql: DualSql, params: list[Any], timeout: float = 5.0) -> dict[str, Any]:
        if active_routing_engine("execution", routing=self._routing) == "d1":
            _, d1_execute = self._d1_transports()
            return routed_execute(
                "execution",
                lambda sql, p=None: d1_execute(sql, p, timeout),
                dual_sql,
                params,
                routing=self._routing,
                timeout=timeout,
            )
        return routed_execute(
            "execution",
            lambda _sql, _p=None: {},
            dual_sql,
            params,
            routing=self._routing,
            timeout=timeout,
        )

    def raise_alert(self, alert: str, day: str, reason: str) -> bool:
        """Record that the alert holds on day for reason; True only for the pass that added the
        (day, reason) row, so the ops log gets each reason once a day even if reasons alternate."""
        token, reason = uuid.uuid4().hex, reason[:300]
        stamp = self._now().isoformat()
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_INTAKE_ALERT_STATE_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_intake_alert_state.lock_timeout")
                tx.query(LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL, (), statement_id="exec.live_intake_alert_state.lock")
                tx.execute(
                    _INTAKE_SQL_ALERT_INSERT.pg_sql,
                    [alert, day, reason, token, "live_intake", stamp],
                    statement_id=_INTAKE_SQL_ALERT_INSERT.statement_id,
                )
                rows = tx.query(
                    _INTAKE_SQL_ALERT_GET_TOKEN.pg_sql,
                    [alert, day, reason],
                    statement_id=_INTAKE_SQL_ALERT_GET_TOKEN.statement_id,
                )
                added = bool(rows) and rows[0]["token"] == token
                if added:
                    tx.execute(
                        _INTAKE_SQL_ALERT_PRUNE_OLD.pg_sql,
                        [alert, day],
                        statement_id=_INTAKE_SQL_ALERT_PRUNE_OLD.statement_id,
                    )
                return added

        self._run_execute(_INTAKE_SQL_ALERT_INSERT, [alert, day, reason, token, "live_intake", stamp], 5.0)
        rows = self._run_query(_INTAKE_SQL_ALERT_GET_TOKEN, [alert, day, reason], 5.0)
        added = bool(rows) and rows[0]["token"] == token
        if added:  # earlier days are over; keep the table to the current condition
            self._run_execute(_INTAKE_SQL_ALERT_PRUNE_OLD, [alert, day], 5.0)
        return added

    def clear_alert(self, alert: str) -> None:
        """The condition is over: the next failure is logged again. Reads first, so a healthy
        pass writes nothing."""
        if active_routing_engine("execution", routing=self._routing) == "pg":
            if not self._run_query(_INTAKE_SQL_ALERT_EXISTS, [alert], 5.0):
                return
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_INTAKE_ALERT_STATE_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_intake_alert_state.lock_timeout")
                tx.query(LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL, (), statement_id="exec.live_intake_alert_state.lock")
                if tx.query(_INTAKE_SQL_ALERT_EXISTS.pg_sql, [alert], statement_id=_INTAKE_SQL_ALERT_EXISTS.statement_id):
                    tx.execute(_INTAKE_SQL_ALERT_CLEAR.pg_sql, [alert], statement_id=_INTAKE_SQL_ALERT_CLEAR.statement_id)
            return
        if self._run_query(_INTAKE_SQL_ALERT_EXISTS, [alert], 5.0):
            self._run_execute(_INTAKE_SQL_ALERT_CLEAR, [alert], 5.0)

    def clear_alert_reason(self, alert: str, day: str, reason: str) -> None:
        """Rollback a specific (alert, alert_day, reason) dedup row (e.g. after Discord delivery failure)."""
        params = [alert[:100], day, reason[:300]]
        if active_routing_engine("execution", routing=self._routing) == "pg":
            with routed_pg_transaction("execution", routing=self._routing, timeout=5.0, lock_timeout=5.0) as tx:
                tx.execute(LIVE_INTAKE_ALERT_STATE_PG_LOCK_TIMEOUT_SQL, (), statement_id="exec.live_intake_alert_state.lock_timeout")
                tx.query(LIVE_INTAKE_ALERT_STATE_PG_LOCK_SQL, (), statement_id="exec.live_intake_alert_state.lock")
                tx.execute(
                    _INTAKE_SQL_ALERT_CLEAR_REASON.pg_sql,
                    params,
                    statement_id=_INTAKE_SQL_ALERT_CLEAR_REASON.statement_id,
                )
            return
        self._run_execute(_INTAKE_SQL_ALERT_CLEAR_REASON, params, 5.0)

    def list_alerts(self, alert: str, day: str) -> list[str]:
        """List active alert reason payloads for (alert, alert_day)."""
        rows = self._run_query(_INTAKE_SQL_ALERT_LIST, [alert[:100], day], 5.0)
        return [str(r["reason"]) for r in rows if r.get("reason") is not None]

    def get(self, ref: str) -> dict[str, Any] | None:
        rows = self._run_query(_INTAKE_SQL_ORDER_GET, [ref], 5.0)
        return dict(rows[0]) if rows else None

    def insert(self, row: Mapping[str, Any]) -> dict[str, Any]:
        stamp = self._now().isoformat()
        values = {**row, "writer": "live_intake", "created_at": stamp, "updated_at": stamp}
        self._run_execute(_INTAKE_SQL_ORDER_INSERT, [values.get(c) for c in self._INSERT_COLUMNS], 5.0)
        saved = self.get(str(row["paper_order_ref"]))
        if saved is None or saved["conversion_sha256"] != row["conversion_sha256"]:
            raise RuntimeError("live_intake_conversion_conflict")
        return saved

    def transition(self, ref: str, *, expected: str, status: str, reason: str | None,
                   idempotency_key: str | None = None, sent_on: str | None = None) -> bool:
        # Latency optimization (Card #162 11:42 TW): use RETURNING to avoid a second D1 SELECT
        # round-trip post-sign; fall back to self.get(ref) if a test transport returns None.
        exec_res = self._run_execute(
            _INTAKE_SQL_ORDER_TRANSITION,
            [status, reason, self._now().isoformat(), idempotency_key, sent_on, ref, expected],
            5.0,
        )
        if isinstance(exec_res, Mapping) and isinstance(exec_res.get("results"), list):
            rows = exec_res["results"]
            return bool(rows) and rows[0].get("status") == status and rows[0].get("status_reason") == reason
        saved = self.get(ref)
        return saved is not None and saved["status"] == status and saved["status_reason"] == reason

    def pending(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self._run_query(_INTAKE_SQL_ORDER_PENDING, [], 5.0)]

    def day_rows(self, trade_date: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._run_query(_INTAKE_SQL_ORDER_DAY_ROWS, [trade_date], 5.0)]

    def sent_rows(self, sent_on: str) -> list[dict[str, Any]]:
        """Rows relayed on a Taiwan date, whatever day the Paper order was (released DEFERRED exits)."""
        return [dict(r) for r in self._run_query(_INTAKE_SQL_ORDER_SENT_ROWS, [sent_on], 5.0)]

    def first_trade_date(self) -> str | None:
        rows = self._run_query(_INTAKE_SQL_ORDER_FIRST_DATE, [], 5.0)
        return rows[0]["first"] if rows and rows[0]["first"] else None

    def symbol_rows(self, symbol: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._run_query(_INTAKE_SQL_ORDER_SYMBOL_ROWS, [symbol], 5.0)]

    def _alignment_query_fn(self) -> Callable:
        if active_routing_engine("execution", routing=self._routing) == "d1":
            return self._d1_transports()[0]
        return lambda _sql, _p=None, _t=5.0: []

    def system_position_ledger(
        self, symbol: str, *, exclude_key: str = "", today: str | None = None, now: datetime | None = None
    ) -> dict[str, Any]:
        """Shared execution ledger computation (identical function used by gateway)."""
        return compute_system_position_ledger(
            self._alignment_query_fn(),
            symbol,
            exclude_key=exclude_key,
            today=today,
            now=now,
            routing=self._routing,
        )

    def all_system_position_ledgers(
        self, *, exclude_key: str = "", today: str | None = None, now: datetime | None = None
    ) -> dict[str, dict[str, Any]]:
        """Batched per-symbol execution ledgers for all symbols."""
        return compute_all_system_position_ledgers(
            self._alignment_query_fn(),
            exclude_key=exclude_key,
            today=today,
            now=now,
            routing=self._routing,
        )

    def check_broker_ledger_alignment(
        self,
        broker_holdings: Mapping[str, Any] | Iterable[Mapping[str, Any]],
        *,
        broker_open_orders: Iterable[Mapping[str, Any]] | None = None,
        today: str | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Shared broker-holdings alignment check."""
        return check_broker_ledger_alignment(
            self._alignment_query_fn(),
            broker_holdings,
            broker_open_orders=broker_open_orders,
            today=today,
            now=now,
            routing=self._routing,
        )

    def system_sellable_shares(
        self, symbol: str, *, exclude_key: str = "", today: str | None = None, now: datetime | None = None
    ) -> int:
        """System-owned sellable shares from live execution ledger on the execution DB."""
        return int(self.system_position_ledger(symbol, exclude_key=exclude_key, today=today, now=now)["sellable_shares"])

    def buy_rows_since(self, start_date: str) -> list[dict[str, Any]]:
        """Relayed or in-flight buy rows since start_date (uses idx_live_intake_orders_day)."""
        return [dict(r) for r in self._run_query(_INTAKE_SQL_ORDER_BUY_ROWS_SINCE, [start_date], 5.0)]


class LiveMarket(Protocol):
    """Read side of the Live account and market used by the intake (fake broker in tests)."""

    def account(self, business_date: str) -> tuple[Mapping[str, Any], Mapping[str, Mapping[str, Any]]]:
        """A live-account-observation-v1 taken now, and dated authoritative marks for its holdings."""

    def deferred_sell_price(self, symbol: str) -> float | None:
        """A fresh authoritative bid on a legal tick for releasing a DEFERRED sell; None if unavailable."""

    def signed_packet(self, intent: Mapping[str, Any], idempotency_key: str,
                      trade_date: str) -> tuple[dict[str, Any], str]:
        """A stockvision-live-execution-packet-v1 with fresh snapshots and broker truth, and its signature."""


def paper_positions_before(orders: Iterable[Mapping[str, Any]]) -> dict[int, int]:
    """Paper shares held in each symbol just before each order, from committed orders only (T3)."""
    held: dict[str, int] = {}
    before: dict[int, int] = {}
    for order in sorted(orders, key=lambda row: int(row["id"])):
        symbol, shares = str(order["symbol"]), int(order["shares"])
        before[int(order["id"])] = held.get(symbol, 0)
        held[symbol] = held.get(symbol, 0) + (shares if order["side"] == "buy" else -shares)
    return before


def _reason(**fields: Any) -> str:
    return _canonical({k: v for k, v in fields.items() if v is not None})


def _row_order(row: Mapping[str, Any]) -> tuple[int, float]:
    """Shares and limit price a row was sent with, else its conversion (not sent yet)."""
    try:
        marked = json.loads(row.get("status_reason") or "{}")
        return int(marked["shares"]), float(marked["limit_price"])
    except (TypeError, ValueError, KeyError, AttributeError):
        conversion = json.loads(row["conversion_json"])
        return int(row["live_shares"]), float(conversion.get("limit_price") or conversion["inputs"]["paper_price"])


def reservations_split(
    rows: Iterable[Mapping[str, Any]],
    today: str,
    fees: Mapping[str, Any] | None,
    before: Mapping[str, Any] | None = None,
    *,
    known_sell_leg_keys: Mapping[str, Iterable[str]] | None = None,
) -> tuple[float, dict[str, float], dict[str, float]]:
    """Single-pass reservation split: (buy_cash, unsent_sell_shares, untracked_in_flight_sell_shares).

    - unsent_sell_shares: RECEIVED and DEFERRED rows (never in broker_execution_legs yet).
    - untracked_in_flight_sell_shares: UNKNOWN rows and same-day RELAYED rows that do NOT
      yet have gateway legs in `broker_execution_legs` (CR r4 F5: once a sell has gateway legs,
      ONLY its unfilled remaining shares from `ledger['open_sell_shares']` are deducted, never
      its original order shares, eliminating double-deduction of already-filled 1st sells!).
    """
    cash = 0.0
    unsent: dict[str, float] = {}
    in_flight: dict[str, float] = {}
    known_sets: dict[str, set[str]] = (
        {str(sym): set(keys) for sym, keys in known_sell_leg_keys.items()}
        if known_sell_leg_keys is not None
        else {}
    )
    for row in rows:
        if before is not None and (row["paper_order_ref"] == before["paper_order_ref"]
                                   or (row["status"] in {"RECEIVED", "DEFERRED"}
                                       and _fifo(row) > _fifo(before))):
            continue
        status, side, sent_today = row["status"], row["side"], row.get("sent_on") == today
        if side == "buy" and ((status == "RECEIVED" and row["trade_date"] == today)
                              or (status in {"RELAYED", "UNKNOWN"} and sent_today)):
            count, price = _row_order(row)
            cash += buy_cash_required(count, price, fees) or math.inf
        elif side == "sell":
            symbol = str(row["symbol"])
            if status in {"RECEIVED", "DEFERRED"}:
                flatten = status == "DEFERRED" and json.loads(row["conversion_json"]).get("paper_flattened")
                unsent[symbol] = unsent.get(symbol, 0) + (math.inf if flatten else _row_order(row)[0])
            elif status == "UNKNOWN" or (status == "RELAYED" and sent_today):
                row_key = str(row.get("idempotency_key") or "").strip()
                if row_key and row_key in known_sets.get(symbol, ()):
                    # CR r4 F5: gateway legs exist for this sell; unfilled shares are tracked
                    # accurately in ledger['open_sell_shares'] (filled portion already left broker).
                    continue
                in_flight[symbol] = in_flight.get(symbol, 0) + _row_order(row)[0]
    return cash, unsent, in_flight


def reservations(rows: Iterable[Mapping[str, Any]], today: str, fees: Mapping[str, Any] | None,
                 before: Mapping[str, Any] | None = None,
                 *, known_sell_leg_keys: Mapping[str, Iterable[str]] | None = None,
                 ledger_open_sells: Mapping[str, int] | None = None) -> tuple[float, dict[str, float]]:
    """Cash and shares that earlier passes already committed; the broker observation shows no open orders."""
    cash, unsent, in_flight = reservations_split(
        rows, today, fees, before=before, known_sell_leg_keys=known_sell_leg_keys
    )
    shares: dict[str, float] = dict(unsent)
    for symbol, count in in_flight.items():
        shares[symbol] = shares.get(symbol, 0) + count
    if ledger_open_sells:
        for symbol, open_count in ledger_open_sells.items():
            if open_count > 0:
                shares[symbol] = shares.get(symbol, 0) + int(open_count)
    return cash, shares


def unsent_sell_reservations(rows: Iterable[Mapping[str, Any]],
                             before: Mapping[str, Any] | None = None) -> dict[str, float]:
    """Sell shares reserved by intake rows NOT yet settled as RELAYED in broker_execution_legs."""
    shares: dict[str, float] = {}
    for row in rows:
        if before is not None and (row["paper_order_ref"] == before["paper_order_ref"]
                                   or (row["status"] in {"RECEIVED", "DEFERRED"}
                                       and _fifo(row) > _fifo(before))):
            continue
        status = row["status"]
        if row["side"] == "sell" and status in {"RECEIVED", "DEFERRED", "UNKNOWN"}:
            symbol = str(row["symbol"])
            flatten = status == "DEFERRED" and json.loads(row["conversion_json"]).get("paper_flattened")
            shares[symbol] = shares.get(symbol, 0) + (math.inf if flatten else _row_order(row)[0])
    return shares


def _effective_open_sell_shares(
    unsent_other: float,
    untracked_in_flight_other: float,
    ledger_open_sells: int,
) -> float:
    if math.isinf(unsent_other):
        return math.inf
    return float(int(unsent_other) + int(untracked_in_flight_other) + max(0, int(ledger_open_sells)))


def _fifo(row: Mapping[str, Any]) -> tuple[str, str]:
    return str(row.get("created_at") or ""), str(row["paper_order_ref"])


class _Account:
    """One broker observation per pass; later decisions see what earlier ones used."""

    def __init__(self, market: LiveMarket, today: str,
                 reserved: Callable[[], tuple[float, dict[str, float]]],
                 before_broker_read: Callable[[], None] | None = None) -> None:
        self._market, self._today, self._reserved = market, today, reserved
        self._before_broker_read = before_broker_read
        self.observation: Mapping[str, Any] | None = None
        self.nav: float | None = None  # None with nav_error set: no NAV, so no buys (Wei 10/30 Q2)
        self.nav_error: str | None = None
        self.spendable = 0.0  # broker cash net of payables, before any reservation
        self.held: dict[str, int] = {}  # broker holdings, before any reservation
        self.cash_left = 0.0
        self.holdings_left: dict[str, int] = {}

    def load(self) -> None:
        if self.observation is not None:
            return
        # CR r4 F5: read execution ledger BEFORE broker holdings so any fill occurring
        # between the two reads errs strictly conservatively (never overselling).
        if self._before_broker_read is not None:
            self._before_broker_read()
        cash_reserved, shares_reserved = self._reserved()
        observation, marks = self._market.account(self._today)
        valuation = account_holdings(observation, self._today)  # an unverified observation stops everything
        try:
            nav, nav_error = account_nav(observation, self._today, marks)["nav"], None
        except (ValueError, TypeError) as exc:  # a holding without a usable mark: exits still go
            nav, nav_error = None, (str(exc) if str(exc).startswith("live_ledger_")
                                    else f"live_ledger_nav_invalid:{type(exc).__name__}")
            marks_error = getattr(self._market, "marks_error", None)
            if marks_error:  # the marks route failed: say so, not which holding came first
                nav_error = f"live_marks_unavailable:{marks_error}"
        self.observation, self.nav, self.nav_error = observation, nav, nav_error
        # Spendable cash: the bank balance net of every payable not yet debited, including one
        # due today (the bank may debit it after this observation). NAV keeps the R18 rule.
        due = pending_settlement_total(observation, self._today, include_business_date=True)
        self.spendable = min(valuation["cash"], valuation["cash"] + due)
        self.held = dict(valuation["holdings"])
        # What the next conversion may use: the above net of what earlier passes committed.
        self.cash_left = self.spendable - cash_reserved
        self.holdings_left = dict(valuation["holdings"])
        for symbol, count in shares_reserved.items():
            self.holdings_left[symbol] = self.holdings_left.get(symbol, 0) - count


def run_live_intake(
    *,
    paper_orders: list[Mapping[str, Any]],
    live_config: Mapping[str, Any] | None,
    trading_day_confirmed: bool,
    submission_state: Callable[[], Mapping[str, Any]],
    market: LiveMarket,
    repository: IntakeRepository,
    relay: Callable[[Mapping[str, Any], str], Mapping[str, Any]],
    status: Callable[[str], Mapping[str, Any]],
    fees: Mapping[str, Any] | None,
    risk_config: Mapping[str, Any] | None,
    paper_portfolio_value: Callable[[Mapping[str, Any]], float | None],
    now: datetime,
    clock: Callable[[], datetime] | None = None,
    warn: Callable[[str, Mapping[str, Any]], None] | None = None,
    system_sellable_shares: Callable[[str], int] | None = None,
    system_position_ledger: Callable[..., Mapping[str, Any]] | None = None,
    all_system_position_ledgers: Callable[..., Mapping[str, Mapping[str, Any]]] | None = None,
    notify_control_unreadable: Callable[[str, int, int, str], Any] | None = None,
    prior_trading_day: Callable[[], str] | None = None,
    notify_trial_degraded: Callable[..., Any] | None = None,
    env: Mapping[str, str] | None = None,
    trial_authorization_loader: Callable[[], Any] | None = None,
    reconcile_only: bool = False,
    close_pass: bool = False,
    pass_deadline_seconds: float | None = None,
    monotonic_clock: Callable[[], float] | None = None,
    pass_started_monotonic: float | None = None,
) -> dict[str, Any]:
    """One pull pass over every committed Paper order (full history, for Paper holdings).

    Order of work: reconcile UNKNOWN, check prior-day unreconciled/overfilled ledger legs,
    roll over yesterday's unsent rows, release DEFERRED exits, record new Paper orders,
    then send them. Releasing first means new conversions see the shares the released exits
    will use. Each send checks submission control & ledger BEFORE signing the packet to
    preserve the 5s packet TTL (Card #162 11:42 TW).
    """
    now_tw = now.astimezone(TW)
    today = now_tw.date().isoformat()
    summary: dict[str, Any] = {key: [] for key in SUMMARY_LISTS}
    mono = monotonic_clock or time.monotonic
    pass_started = pass_started_monotonic if pass_started_monotonic is not None else mono()
    budget_skipped_refs: set[str] = set()

    def budget_exhausted() -> bool:
        if pass_deadline_seconds is None:
            return False
        if (mono() - pass_started) >= float(pass_deadline_seconds):
            summary["time_budget_exceeded"] = True
            return True
        return False

    def emit(event: str, detail: Mapping[str, Any]) -> None:
        summary["warnings"].append({"event": event, **detail})
        try:
            (warn or _log_warning)(event, detail)
        except Exception:  # an alert sink failure must never stop exits; the event stays in the summary
            pass
    try:
        live_config = validate_live_config(live_config) if live_config is not None else None
    except LiveConfigInvalid as exc:
        reason = str(exc)
        _emit_once(repository, emit, LIVE_CONFIG_ALERT, LIVE_CONFIG_ALERT, today, reason, {"day": today})
        return {**summary, "status": "blocked", "reason": reason}
    if live_config is None:
        reason = "live_config_unavailable"
        _emit_once(repository, emit, LIVE_CONFIG_ALERT, LIVE_CONFIG_ALERT, today, reason, {"day": today})
        return {**summary, "status": "blocked", "reason": reason}
    # R5: Reject close_pass before continuous_close (e.g. 13:30 TW) without mutating any orders!
    if close_pass and now_tw < session_close_at(live_config, now_tw):
        return {**summary, "status": "blocked", "mode": "close", "reason": "close_pass_before_continuous_close"}
    try:
        repository.clear_alert(LIVE_CONFIG_ALERT)
    except Exception as exc:
        _LOG.warning("live_intake_alert_state_unavailable:%s", type(exc).__name__)
    def read_control() -> dict[str, Any]:
        try:
            return dict(submission_state())
        except Exception:
            return {"status": "unavailable", "reason": "live_submission_control_unavailable", "durable_pause": False}

    # CR r2 F3(4): resolve unreadable-control notifier early so early-return branches can also alert.
    if notify_control_unreadable is None:
        owner = getattr(submission_state, "__self__", None)
        bound_notifier = getattr(owner, "notify_blocked_if_unreadable", None)
        if callable(bound_notifier):
            def _notify_unreadable(reason: str, buy_count: int, sell_count: int, day: str) -> Any:
                return bound_notifier(reason, buy_count=buy_count, sell_count=sell_count, trading_date=day)
            notify_control_unreadable = _notify_unreadable

    def _count_unsent_sides() -> tuple[int, int]:
        seen_buys: set[str] = set()
        seen_sells: set[str] = set()
        for row in repository.pending():
            if row["status"] in {"RECEIVED", "DEFERRED"}:
                ref_key = _base_paper_order_ref(str(row["paper_order_ref"]))
                if str(row.get("side") or "") == "sell":
                    seen_sells.add(ref_key)
                else:
                    seen_buys.add(ref_key)
        for order in paper_orders:
            ref_key = _base_paper_order_ref(paper_order_ref(order))
            placed = paper_order_time(order)
            if placed.date().isoformat() == today and repository.get(paper_order_ref(order)) is None:
                if str(order.get("side") or "") == "sell":
                    seen_sells.add(ref_key)
                else:
                    seen_buys.add(ref_key)
        return len(seen_buys), len(seen_sells)

    trial_enabled = is_trial_enabled(env)
    trial_mode = False
    pre_read_control: dict[str, Any] | None = None
    if live_config["mode"] == "live":
        if trial_enabled:
            # CR r4 F1: keep buys + sells BOTH stopped, emit immediate daily-once alert AND
            # still run close-of-day unsent-sell sweep so stop-losses never go silent!
            conflict_reason = "live_trial_conflicts_with_formal_mode"
            conflict_control = read_control()
            _emit_once(
                repository,
                emit,
                f"{PASS_BLOCKED_ALERT}:{conflict_reason}",
                PASS_BLOCKED_ALERT,
                today,
                conflict_reason,
                {"day": today},
            )
            _eod_unsent_sell_sweep(
                paper_orders,
                repository,
                live_config,
                conflict_control,
                today,
                now_tw,
                emit,
                fallback_reason=conflict_reason,
            )
            return {**summary, "status": "blocked", "reason": conflict_reason}
    elif live_config["mode"] == "paper":
        if trial_enabled:
            trial_mode = True
        else:
            pre_read_control = read_control()
            if (
                pre_read_control.get("status") == "live_submission_open"
                and pre_read_control.get("authorization_kind") == "trial"
                and pre_read_control.get("trial_phase") == "degraded_sell_only"
            ):
                # Wei 12/26 AQ (CR r2 F2 #5): LIVE_TRIAL_ENABLED unset while an active unpaused
                # trial resume is still in the control table -> degraded sell-only (0 buys, sells proceed + alert).
                trial_mode = True
            else:
                # CR r4 F1(3) + Suggestion #4: if intake already has prior records (live/trial active before)
                # and control is unreadable while LIVE_TRIAL_ENABLED is unset, emit alert instead of silent idle!
                ctrl_reason = str(pre_read_control.get("reason") or "")
                if unreadable_control_reason(ctrl_reason) is not None:
                    try:
                        has_intake_history = (repository.first_trade_date() is not None) or bool(repository.pending())
                    except Exception:
                        has_intake_history = False
                    if has_intake_history:
                        unsent_buys, unsent_sells = _count_unsent_sides()
                        _emit_once(
                            repository,
                            emit,
                            f"{PASS_BLOCKED_ALERT}:{ctrl_reason}",
                            PASS_BLOCKED_ALERT,
                            today,
                            ctrl_reason,
                            {"day": today, "unsent_buys": unsent_buys, "unsent_sells": unsent_sells},
                        )
                        if notify_control_unreadable is not None and (unsent_buys or unsent_sells):
                            try:
                                notify_control_unreadable(ctrl_reason, unsent_buys, unsent_sells, today)
                            except Exception:
                                pass
                        _eod_unsent_sell_sweep(
                            paper_orders,
                            repository,
                            live_config,
                            pre_read_control,
                            today,
                            now_tw,
                            emit,
                            fallback_reason=ctrl_reason,
                        )
                return {**summary, "status": "idle", "reason": "live_config_mode_paper"}
    else:
        return {**summary, "status": "idle", "reason": "live_config_mode_paper"}

    # CR r2 F1/F2: resolve deferred trial-degraded notifier (strictly invoked AFTER sell submission).
    if notify_trial_degraded is None:
        owner = getattr(submission_state, "__self__", None)
        bound_degraded = getattr(owner, "notify_trial_degraded_sell", None)
        if callable(bound_degraded):
            notify_trial_degraded = bound_degraded
        else:
            def _default_degraded_notifier(
                reason: str,
                *,
                side: str | None = None,
                trading_date: str | None = None,
                order_key: str | None = None,
            ) -> Any:
                return notify_trial_degraded_sell(
                    reason=reason,
                    side=side,
                    trading_date=trading_date,
                    now=now,
                    env=env or {},
                    order_key=order_key,
                )
            notify_trial_degraded = _default_degraded_notifier

    degraded_alert_attempted_in_pass: set[str] = set()

    def dispatch_degraded_alert(
        reason: str,
        *,
        side: str | None = None,
        order_key: str | None = None,
        detail: Mapping[str, Any] | None = None,
        already_attempted: bool = False,
    ) -> None:
        normalized = str(reason or "").strip()
        if not normalized:
            return
        _emit_once(
            repository,
            emit,
            f"{TRIAL_DEGRADED_SELL_ALERT}:{normalized}",
            TRIAL_DEGRADED_SELL_ALERT,
            today,
            normalized,
            {"day": today, **(detail or {})},
        )
        if already_attempted:
            degraded_alert_attempted_in_pass.add(normalized)
            return
        if normalized in degraded_alert_attempted_in_pass:
            return
        degraded_alert_attempted_in_pass.add(normalized)
        try:
            if _accepts_kwarg(notify_trial_degraded, "order_key"):
                notify_trial_degraded(normalized, side=side, trading_date=today, order_key=order_key)
            else:
                notify_trial_degraded(normalized, side=side, trading_date=today)
        except Exception:
            pass

    unreadable_blocked_buys: set[str] = set()
    unreadable_blocked_sells: set[str] = set()
    unreadable_reason_seen: dict[str, str | None] = {"reason": None}

    def record_unreadable_block(row: Mapping[str, Any], reason: Any) -> None:
        raw = str(reason or "").strip()
        if unreadable_control_reason(raw) is None:
            return
        unreadable_reason_seen["reason"] = raw
        ref_key = str(row["paper_order_ref"])
        if str(row.get("side") or "") == "sell":
            unreadable_blocked_sells.add(ref_key)
        else:
            unreadable_blocked_buys.add(ref_key)

    read_clock = clock or (lambda: datetime.now(timezone.utc))

    # Wei 12/26 AQ + CR r3 F1/F2/F3: shared execution ledger reader.
    # Precedence: explicit system_position_ledger -> explicit legacy system_sellable_shares -> repository.system_position_ledger.
    repo_ledger_fn = getattr(repository, "system_position_ledger", None)
    repo_all_ledgers_fn = getattr(repository, "all_system_position_ledgers", None)
    use_legacy_int_reader = system_position_ledger is None and system_sellable_shares is not None

    def read_symbol_ledger(symbol: str, *, exclude_key: str = "") -> dict[str, Any]:
        sym = str(symbol)
        if system_position_ledger is not None:
            try:
                raw = system_position_ledger(sym, exclude_key=exclude_key, today=today, now=read_clock())
            except TypeError:
                try:
                    raw = system_position_ledger(sym, exclude_key=exclude_key)
                except TypeError:
                    raw = system_position_ledger(sym)
            if not isinstance(raw, Mapping):
                raise ValueError("system_execution_ledger_invalid")
            return dict(raw)
        if use_legacy_int_reader:
            value = system_sellable_shares(sym)  # type: ignore[misc]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError("system_execution_ledger_invalid")
            return {
                "symbol": sym,
                "filled_buy_shares": value,
                "filled_sell_shares": 0,
                "alignment_delta_shares": 0,
                "ledger_shares": value,
                "open_sell_shares": 0,
                "open_buy_shares": 0,
                "sellable_shares": value,
                "has_system_buy": value > 0,
                "system_buy_leg_count": 1 if value > 0 else 0,
                "overfilled_leg_count": 0,
                "ledger_untrustworthy": False,
                "unreconciled_prior_day_legs": [],
                "open_legs": [],
            }
        if callable(repo_ledger_fn):
            return dict(repo_ledger_fn(sym, exclude_key=exclude_key, today=today, now=read_clock()))
        raise RuntimeError("system_execution_ledger_unavailable")

    def read_all_ledgers() -> dict[str, dict[str, Any]] | None:
        if all_system_position_ledgers is not None:
            try:
                raw = all_system_position_ledgers(today=today, now=read_clock())
            except TypeError:
                raw = all_system_position_ledgers()
            return {str(k): dict(v) for k, v in raw.items()}
        if not use_legacy_int_reader and system_position_ledger is None and callable(repo_all_ledgers_fn):
            return dict(repo_all_ledgers_fn(today=today, now=read_clock()))
        return None

    alignment_state: dict[str, Any] = {
        "checked": False,
        "buys_blocked": False,
        "block_reason": None,
        "mismatches": [],
        "ledger_checked": False,
        "ledger_unavailable_reason": None,
        "ledger_unavailable_alerted": False,
    }

    def check_ledger_health_without_broker() -> None:
        """CR r3 F1/F2: inspect execution ledger for prior-day unreconciled legs & overfilled legs
        even on passes that have no new Paper orders or before broker observation loads."""
        if alignment_state["ledger_checked"]:
            return
        alignment_state["ledger_checked"] = True
        try:
            all_ledgers = read_all_ledgers()
        except Exception:
            return
        if all_ledgers is None:
            return
        for sym, rec in sorted(all_ledgers.items()):
            prior_legs = list(rec.get("unreconciled_prior_day_legs") or [])
            if prior_legs:
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "prior_day_unreconciled_legs_present"
                statuses = sorted({str(leg.get("status") or "") for leg in prior_legs})
                trade_dates = sorted({str(leg.get("trade_date") or "") for leg in prior_legs})
                reason_text = f"prior_day_unreconciled_legs:{','.join(statuses)}"
                _emit_once(
                    repository,
                    emit,
                    f"{PRIOR_DAY_UNRECONCILED_ALERT}:{sym}",
                    PRIOR_DAY_UNRECONCILED_ALERT,
                    today,
                    reason_text,
                    {
                        "symbol": sym,
                        "statuses": statuses,
                        "trade_dates": trade_dates,
                        "leg_count": len(prior_legs),
                    },
                )
            if rec.get("ledger_untrustworthy"):
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "system_ledger_untrustworthy_overfill"
                _emit_once(
                    repository,
                    emit,
                    f"{LEDGER_UNTRUSTWORTHY_ALERT}:{sym}",
                    LEDGER_UNTRUSTWORTHY_ALERT,
                    today,
                    "leg_filled_shares_exceeds_requested",
                    {
                        "symbol": sym,
                        "overfilled_leg_count": int(rec.get("overfilled_leg_count") or 0),
                    },
                )

    def ensure_alignment_checked() -> bool:
        """Wei 2026-12-26 AQ: verify broker actual holdings match system execution ledger.

        Returns True when buys are allowed (aligned), False when buys MUST be blocked
        (mismatch, unexpected broker holding without system buy, overfilled leg, or
        unreconciled prior-day leg). Emits a daily-once alert per symbol naming ledger_shares,
        broker_shares, and diff_shares. Sells are NEVER blocked by ledger mismatch (Rule 1).
        """
        check_ledger_health_without_broker()
        if alignment_state["checked"]:
            return not alignment_state["buys_blocked"]
        if account.observation is None:
            return not alignment_state["buys_blocked"]
        alignment_state["checked"] = True
        try:
            all_ledgers = read_all_ledgers()
            if all_ledgers is None:
                symbols = sorted(account.held.keys())
                all_ledgers = {sym: read_symbol_ledger(sym) for sym in symbols}
            else:
                for sym in sorted(account.held.keys()):
                    if sym not in all_ledgers:
                        all_ledgers[sym] = {
                            "symbol": sym, "ledger_shares": 0, "has_system_buy": False,
                            "ledger_untrustworthy": False, "unreconciled_prior_day_legs": [],
                        }
        except Exception as exc:
            alignment_state["buys_blocked"] = True
            alignment_state["block_reason"] = f"system_ledger_unavailable:{type(exc).__name__}"
            alignment_state["ledger_unavailable_reason"] = alignment_state["block_reason"]
            return False

        all_symbols = sorted(set(account.held.keys()) | set(all_ledgers.keys()))
        for sym in all_symbols:
            rec = all_ledgers[sym]
            broker_shares = int(account.held.get(sym, 0))
            ledger_shares = int(rec.get("ledger_shares") or 0)
            has_buy = bool(rec.get("has_system_buy"))
            if rec.get("ledger_untrustworthy"):
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "system_ledger_untrustworthy_overfill"
                _emit_once(
                    repository, emit, f"{LEDGER_UNTRUSTWORTHY_ALERT}:{sym}", LEDGER_UNTRUSTWORTHY_ALERT,
                    today, "leg_filled_shares_exceeds_requested",
                    {"symbol": sym, "overfilled_leg_count": int(rec.get("overfilled_leg_count") or 0)},
                )
            if rec.get("unreconciled_prior_day_legs"):
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "prior_day_unreconciled_legs_present"
            if broker_shares > 0 and not has_buy:
                diff = broker_shares - ledger_shares
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "unexpected_broker_holding_without_system_buy"
                alignment_state["mismatches"].append({
                    "symbol": sym, "ledger_shares": ledger_shares, "broker_shares": broker_shares,
                    "diff_shares": diff, "reason": "unexpected_broker_holding_without_system_buy",
                })
                _emit_once(
                    repository, emit, f"{SELL_LEDGER_MISMATCH_ALERT}:{sym}", SELL_LEDGER_MISMATCH_ALERT,
                    today, "unexpected_broker_holding_without_system_buy",
                    {"symbol": sym, "ledger_shares": ledger_shares, "broker_shares": broker_shares, "diff_shares": diff},
                )
            elif ledger_shares != broker_shares:
                diff = broker_shares - ledger_shares
                mismatch_reason = "ledger_below_broker" if ledger_shares < broker_shares else "ledger_above_broker"
                alignment_state["buys_blocked"] = True
                alignment_state["block_reason"] = alignment_state["block_reason"] or "broker_ledger_position_mismatch"
                alignment_state["mismatches"].append({
                    "symbol": sym, "ledger_shares": ledger_shares, "broker_shares": broker_shares,
                    "diff_shares": diff, "reason": mismatch_reason,
                })
                _emit_once(
                    repository, emit, f"{SELL_LEDGER_MISMATCH_ALERT}:{sym}", SELL_LEDGER_MISMATCH_ALERT,
                    today, mismatch_reason,
                    {"symbol": sym, "ledger_shares": ledger_shares, "broker_shares": broker_shares, "diff_shares": diff},
                )
        return not alignment_state["buys_blocked"]

    pre_broker_ledgers: dict[str, dict[str, Any]] = {}

    def _capture_pre_broker_ledgers() -> None:
        """CR r4 F5: snapshot execution ledgers BEFORE broker holdings are read."""
        if pre_broker_ledgers:
            return
        try:
            all_l = read_all_ledgers()
            if all_l is not None:
                pre_broker_ledgers.update(all_l)
        except Exception:
            pass

    def _active_rows() -> list[dict[str, Any]]:
        rows = {row["paper_order_ref"]: row for row in repository.day_rows(today)}
        rows.update((row["paper_order_ref"], row) for row in repository.sent_rows(today))
        rows.update((row["paper_order_ref"], row) for row in repository.pending())
        return list(rows.values())

    def _sell_leg_keys_map(extra_symbol: str | None = None, extra_ledger: Mapping[str, Any] | None = None) -> dict[str, list[str]]:
        keys: dict[str, list[str]] = {
            sym: list(rec.get("sell_leg_keys") or [])
            for sym, rec in pre_broker_ledgers.items()
            if rec.get("sell_leg_keys")
        }
        if extra_symbol is not None and extra_ledger is not None:
            merged = set(keys.get(extra_symbol, [])) | set(extra_ledger.get("sell_leg_keys") or [])
            if merged:
                keys[extra_symbol] = sorted(merged)
        return keys

    def reserved(before: Mapping[str, Any] | None = None) -> tuple[float, dict[str, float]]:
        open_map = {
            sym: int(rec.get("open_sell_shares") or 0)
            for sym, rec in pre_broker_ledgers.items()
            if int(rec.get("open_sell_shares") or 0) > 0
        }
        return reservations(
            _active_rows(), today, fees, before=before,
            known_sell_leg_keys=_sell_leg_keys_map(),
            ledger_open_sells=open_map,
        )

    def reserved_split(
        before: Mapping[str, Any] | None = None,
        *,
        symbol_hint: str | None = None,
        symbol_ledger: Mapping[str, Any] | None = None,
    ) -> tuple[float, dict[str, float], dict[str, float]]:
        return reservations_split(
            _active_rows(), today, fees, before=before,
            known_sell_leg_keys=_sell_leg_keys_map(symbol_hint, symbol_ledger),
        )

    def _control_admits_mode(state: Mapping[str, Any]) -> bool:
        if state.get("status") != "live_submission_open":
            return False
        kind = state.get("authorization_kind")
        if trial_mode:
            return kind == "trial"
        return kind != "trial"

    control = pre_read_control if pre_read_control is not None else read_control()
    account = _Account(market, today, reserved, before_broker_read=_capture_pre_broker_ledgers)

    for row in repository.pending():  # 1. settle UNKNOWN from gateway lifecycle (Wei 12/25 AQ #1 & 12/26)
        if row["status"] == "UNKNOWN":
            _reconcile(
                row, repository, status, now, summary, account=account, control=control,
                today=today, emit=emit, read_symbol_ledger=read_symbol_ledger,
            )

    # Check prior-day unreconciled legs & overfilled legs once per pass (CR r3 F1/F2).
    check_ledger_health_without_broker()

    pending_pass_degraded_reasons: list[str] = []

    if reconcile_only and not close_pass:
        return {**summary, "status": "ok", "mode": "reconcile_only", "control": control.get("reason")}
    if trial_mode:
        if _control_admits_mode(control) and control.get("trial_phase") == "degraded_sell_only":
            # CR r2 F1/F2: record degraded alert intent only; emit strictly AFTER sell submissions!
            degraded_reason = str(
                control.get("reason") or ("live_trial_disabled" if not trial_enabled else "trial_authorization_read_failed")
            )
            pending_pass_degraded_reasons.append(degraded_reason)
        elif not trial_enabled:
            unsent_buys, unsent_sells = _count_unsent_sides()
            if control.get("durable_pause") is not True:
                _emit_once(
                    repository,
                    emit,
                    f"{PASS_BLOCKED_ALERT}:live_trial_disabled",
                    PASS_BLOCKED_ALERT,
                    today,
                    "live_trial_disabled",
                    {"day": today, "unsent_buys": unsent_buys, "unsent_sells": unsent_sells},
                )
                _eod_unsent_sell_sweep(
                    paper_orders, repository, live_config, control, today, now_tw, emit,
                    fallback_reason="live_trial_disabled",
                )
            return {**summary, "status": "blocked", "reason": "live_trial_disabled"}
        else:
            try:
                load_trial_authorization(
                    env or {},
                    loader=trial_authorization_loader,
                    service="controller",
                    now=now,
                )
            except TrialAuthorizationError as exc:
                unsent_buys, unsent_sells = _count_unsent_sides()
                ctrl_reason = str(control.get("reason") or "")
                if unreadable_control_reason(ctrl_reason) is not None:
                    # Aligned with PR #913 F3: pass actual unsent buy/sell counts and never fire twice.
                    if notify_control_unreadable is not None and (unsent_buys or unsent_sells):
                        try:
                            notify_control_unreadable(ctrl_reason, unsent_buys, unsent_sells, today)
                        except Exception:
                            pass
                    _eod_unsent_sell_sweep(
                        paper_orders, repository, live_config, control, today, now_tw, emit,
                        fallback_reason=ctrl_reason,
                    )
                elif control.get("durable_pause") is not True:
                    if unsent_sells > 0:
                        _emit_once(
                            repository,
                            emit,
                            f"{SELL_UNSENT_ALERT}:{exc.reason}",
                            SELL_UNSENT_ALERT,
                            today,
                            exc.reason,
                            {"day": today, "unsent_sells": unsent_sells},
                        )
                    _eod_unsent_sell_sweep(
                        paper_orders, repository, live_config, control, today, now_tw, emit,
                        fallback_reason=exc.reason,
                    )
                return {**summary, "status": "blocked", "reason": exc.reason}

    open_ = _control_admits_mode(control)
    in_session = (not close_pass) and trading_day_confirmed and in_continuous_session(live_config, now_tw)
    can_release = in_session and now_tw.strftime("%H:%M") >= live_config["session"]["deferred_sell_release"]
    after_close = now_tw > session_close_at(live_config, now_tw)

    for row in repository.pending():  # 2. an earlier day's unsent order: exits carry over, buys never
        if row["status"] == "RECEIVED" and row["trade_date"] != today:
            paused = paused_before_send(row, control)
            if paused:
                _block(repository, row, summary, reason="live_paused_before_send", control=control.get("reason"))
            elif paused is None:  # control unreadable: a rollover would hide an earlier pause (D-7)
                record_unreadable_block(row, control.get("reason"))
                summary["deferred"].append(row["paper_order_ref"])
            elif row["side"] == "sell":
                repository.transition(row["paper_order_ref"], expected="RECEIVED", status="DEFERRED",
                                      reason="received_exit_not_sent_on_its_day")
                _emit_sell_alert(
                    repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today, row,
                    int(row["live_shares"]), "received_exit_not_sent_on_its_day",
                )
            else:
                _block(repository, row, summary, reason="received_buy_not_sent_on_its_day")

    def hold_reason(row: Mapping[str, Any]) -> str | None:
        """Checked before signing each send: None, or why this order must wait (or is paused)."""
        fresh = read_control()
        paused = paused_before_send(row, fresh)
        if paused:
            return "paused"
        if paused is None:
            record_unreadable_block(row, fresh.get("reason"))
            return "live_submission_control_incomplete"
        if not _control_admits_mode(fresh):
            if fresh.get("status") == "live_submission_open":
                return "live_trial_formal_authorization_mismatch"
            record_unreadable_block(row, fresh.get("reason"))
            return str(fresh.get("reason") or "live_submission_not_open")
        if trial_mode and fresh.get("trial_phase") == "not_started_sell_only" and row["side"] != "sell":
            return "trial_authorization_not_started"
        if trial_mode and fresh.get("trial_phase") == "expired_sell_only" and row["side"] != "sell":
            return "trial_authorization_expired"
        if trial_mode and fresh.get("trial_phase") == "degraded_sell_only" and row["side"] != "sell":
            return str(fresh.get("reason") or "trial_authorization_read_failed")
        moment = read_clock().astimezone(TW)
        if moment.date().isoformat() != today or not in_continuous_session(live_config, moment):
            return "outside_continuous_session_at_send"
        return None

    ctx = {"market": market, "repository": repository, "relay": relay, "today": today, "account": account,
           "summary": summary, "hold_reason": hold_reason, "reserved_split": reserved_split,
           "fees": fees, "read_control": read_control, "read_clock": read_clock,
           "read_symbol_ledger": read_symbol_ledger, "pre_broker_ledgers": pre_broker_ledgers,
           "ensure_alignment_checked": ensure_alignment_checked,
           "alignment_state": alignment_state, "record_unreadable_block": record_unreadable_block,
           "paper_orders": paper_orders, "emit": emit, "trial_mode": trial_mode, "env": env or {},
           "trial_authorization_loader": trial_authorization_loader,
           "dispatch_degraded_alert": dispatch_degraded_alert}

    if open_ and can_release and not close_pass and control.get("last_pause_at") is not None:
        _liquidation_topups(
            paper_orders, repository, account, today, summary, control,
            read_symbol_ledger=read_symbol_ledger, ensure_alignment_checked=ensure_alignment_checked,
            alignment_state=alignment_state, emit=emit,
        )
        _partial_trim_next_day_retries(
            paper_orders, repository, account, today, summary, control,
            status=status, read_symbol_ledger=read_symbol_ledger,
            ensure_alignment_checked=ensure_alignment_checked,
            alignment_state=alignment_state, emit=emit,
            prior_trading_day=prior_trading_day or (lambda: previous_trading_day(today, read_holiday=lambda _key: None)),
        )

    if open_ and in_session and control.get("last_pause_at") is not None:
        _same_day_in_flight_buy_exit_topups(
            paper_orders, repository, account, today, summary, control,
            read_symbol_ledger=read_symbol_ledger, pre_broker_ledgers=pre_broker_ledgers,
            reserved_split=reserved_split, ensure_alignment_checked=ensure_alignment_checked,
            alignment_state=alignment_state, emit=emit,
        )

    for row in repository.pending():  # 3. DEFERRED exits (Wei 3c); a pause first means never sent (D-7)
        if row["status"] != "DEFERRED":
            continue
        if _is_trim_retry(row):
            try:
                trim_conv = json.loads(row.get("conversion_json") or "{}")
            except (TypeError, ValueError):
                trim_conv = {}
            trim_retry_day = str(trim_conv.get("trim_retry_day") or "")
            if trim_retry_day and trim_retry_day < today:
                # Wei 12/26 night AQ Rule 1: partial-trim retry is ONCE on the next trading day; NEVER retry a 3rd day.
                _block(
                    repository, row, summary,
                    reason="partial_trim_retry_window_expired",
                    trim_retry_day=trim_retry_day,
                )
                _emit_sell_alert(
                    repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                    today, row, int(row["live_shares"]), "partial_trim_retry_window_expired",
                    source_ref=trim_conv.get("source_ref"),
                )
                continue
            new_plan = _trim_retry_new_plan(row, paper_orders, today)
            if new_plan:
                # Rule 3 also holds while the retry waits (no quote, transient block): the new plan wins.
                _block(repository, row, summary, reason="partial_trim_retry_skipped_new_plan", new_plan_refs=new_plan)
                _emit_sell_alert(
                    repository, emit, "sell_trim_retry_skipped_plan", SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT,
                    today, row, int(row["live_shares"]), "partial_trim_retry_skipped_new_plan",
                    source_ref=trim_conv.get("source_ref"), new_plan_refs=new_plan,
                )
                continue
        paused = paused_before_send(row, control)
        same_day_retry = _is_same_day_retry(row) and row.get("sent_on") == today
        ready_time = in_session if same_day_retry else (
            row["trade_date"] != today and row.get("sent_on") != today and can_release
        )
        if paused:
            _block(repository, row, summary, reason="live_paused_before_send", control=control.get("reason"))
        elif paused is None:
            if ready_time:
                record_unreadable_block(row, control.get("reason"))
            summary["deferred"].append(row["paper_order_ref"])
        elif close_pass or not open_ or not ready_time:
            summary["deferred"].append(row["paper_order_ref"])
            if same_day_retry and not in_session and after_close:
                _emit_sell_alert(
                    repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today, row,
                    int(row["live_shares"]), "same_day_retry_not_sent_before_close",
                )
        elif budget_exhausted():
            budget_skipped_refs.add(_base_paper_order_ref(str(row["paper_order_ref"])))
            summary["deferred"].append(row["paper_order_ref"])
        else:
            _send(row, **ctx)

    # 4. record Paper orders not seen yet: today's, plus any day the intake missed since Live began.
    # Wei 10/29 (E): days spent in mode=paper after Live began count as missed days too:
    # their exits are DEFERRED and re-validated, their buys SKIPPED.
    first = repository.first_trade_date() or today
    config_gap = sizing_config_gap(fees, risk_config)
    before = paper_positions_before(paper_orders)
    for order in sorted(paper_orders, key=lambda row: int(row["id"])):
        ref = paper_order_ref(order)
        placed = paper_order_time(order)
        day = placed.date().isoformat()
        if day < first or day > today or repository.get(ref) is not None:
            continue
        if not close_pass and budget_exhausted():
            budget_skipped_refs.add(_base_paper_order_ref(ref))
            summary["deferred"].append(ref)
            break
        try:
            account.load()
        except Exception as exc:  # no Live account: alert immediately (CR r3 F5) & run EOD sweep if after close
            reason_text = f"live_account_unavailable:{type(exc).__name__}"
            if control.get("durable_pause") is not True:
                _emit_once(repository, emit, PASS_BLOCKED_ALERT, PASS_BLOCKED_ALERT, today, reason_text, {"day": today})
                _eod_unsent_sell_sweep(
                    paper_orders, repository, live_config, control, today, now_tw, emit,
                    fallback_reason=reason_text,
                )
            return {**summary, "status": "blocked", "reason": reason_text}
        ensure_alignment_checked()
        symbol = str(order["symbol"])
        if order["side"] == "buy" and account.nav is None:  # no Live NAV: record no buy yet; sells go on
            summary["nav_unavailable"] = account.nav_error  # alerted once, at the end of the pass
            if close_pass and day == today and in_continuous_session(live_config, placed):
                # Card #964 W2 (13:35 close pass): conclude Day-1 waiting buys when NAV stayed unavailable.
                nav_conv = {
                    "schema_version": SCHEMA_VERSION,
                    "inputs": {
                        "paper_order_ref": ref,
                        "side": "buy",
                        "symbol": symbol,
                        "paper_shares": int(order["shares"]),
                        "paper_price": _positive(order.get("price")),
                        "paper_position_before": before[int(order["id"])],
                        "paper_portfolio_value": None,
                        "live_nav": None,
                        "live_position_shares": max(0, account.holdings_left.get(symbol, 0)),
                        "live_available_cash": max(0.0, account.cash_left),
                    },
                    "truncations": [],
                    "status": "BLOCKED",
                    "live_shares": 0,
                    "reason": "live_nav_unavailable",
                    "observation_sha256": (account.observation or {}).get("sha256"),
                    "paper_order_time_tw": placed.isoformat(),
                }
                repository.insert({
                    "paper_order_ref": ref, "trade_date": day, "symbol": symbol, "side": "buy",
                    "paper_shares": int(order["shares"]), "live_shares": 0, "idempotency_key": None,
                    "conversion_json": _canonical(nav_conv), "conversion_sha256": _sha(nav_conv),
                    "status": "BLOCKED", "status_reason": "live_nav_unavailable",
                })
                summary["recorded"].append(ref)
                summary["blocked"].append(ref)
                continue
            _hold(ref, summary, "live_nav_unavailable")
            continue
        not_ready, timed_out = None, None  # timed_out: the alert for a sendable buy whose day closed
        try:
            denominator = paper_portfolio_value(order)
        except PaperDenominatorNotReady as exc:
            not_ready, denominator = str(exc), None
        # Sells need neither owner to convert; a buy without a usable sizing value is blocked at
        # once (it will never get one), so only a buy that could otherwise be sized waits on a gap.
        gap = config_gap if order["side"] == "buy" and _positive(denominator) is not None else None
        if (not_ready or gap) and in_continuous_session(live_config, placed):  # outside it: skipped anyway
            deadline = session_close_at(live_config, placed)
            if (not close_pass) and now_tw <= deadline:  # the input may still appear: record nothing yet, retry next pass
                summary["waiting"].append(ref)
                continue
            timed_out = {"paper_order_ref": ref, "cause": not_ready or gap, "deadline": deadline.isoformat()}

        def convert(live_position: int) -> dict[str, Any]:
            return convert_paper_order(
                order=order, paper_position_before=before[int(order["id"])],
                paper_portfolio_value=denominator, live_nav=account.nav,
                live_position_shares=max(0, live_position),
                live_available_cash=max(0.0, account.cash_left), fees=fees, risk_config=risk_config)

        open_buy_at_sell_time = False
        open_buy_shares_at_sell_time = 0
        if order["side"] == "sell":
            # Wei 2026-12-26 AQ + CR r3 F2/F3 + CR r4 F4/F5:
            # - Zero system buy record -> SKIPPED (NEVER sell), block buys + alert.
            # - Has system buy record -> sell cap uses broker actual holdings minus open sells
            #   (an under-counted ledger from late fill or failed write NEVER kills a stop-loss).
            # - F4: When an open/in-flight buy exists for this symbol and broker_held == 0,
            #   NEVER mark terminal SKIPPED! Hold & re-check every minute; defer+alert at close.
            try:
                ledger = read_symbol_ledger(symbol)
            except Exception as exc:
                reason_text = f"system_ledger_unavailable:{type(exc).__name__}"
                alignment_state["ledger_unavailable_alerted"] = True
                _emit_sell_alert(
                    repository, emit, "sell_ledger_unavailable", SELL_LEDGER_UNAVAILABLE_ALERT,
                    today, {"paper_order_ref": ref, "symbol": symbol}, int(order["shares"]), reason_text,
                )
                _hold(ref, summary, reason_text)
                continue
            broker_held = account.held.get(symbol, 0)
            in_flight_buy = _has_in_flight_buy(symbol, ledger, repository)
            if not ledger.get("has_system_buy") and not in_flight_buy:
                result = convert(0)
                status_value, reason = "SKIPPED", "system_never_bought_symbol"
            else:
                pre_open = int((pre_broker_ledgers.get(symbol) or {}).get("open_sell_shares") or 0)
                fresh_open = int(ledger.get("open_sell_shares") or 0)
                ledger_open_sells = max(pre_open, fresh_open)
                _, unsent_map, in_flight_map = reserved_split(symbol_hint=symbol, symbol_ledger=ledger)
                open_sells = _effective_open_sell_shares(
                    unsent_map.get(symbol, 0),
                    in_flight_map.get(symbol, 0),
                    ledger_open_sells,
                )
                effective_free = 0 if math.isinf(open_sells) else max(0, broker_held - int(open_sells))
                # Also honor any holdings_left decrements from earlier sells recorded in this same pass.
                effective_free = min(effective_free, max(0, account.holdings_left.get(symbol, 0)))
                effective_held = max(0, broker_held)
                if effective_held == 0 and in_flight_buy:
                    # CR r4 F4: system buy is still open/in-flight and broker has 0 shares yet.
                    # Never mark terminal SKIPPED while the buy can still fill!
                    if not close_pass and not after_close and day == today:
                        summary["waiting"].append(ref)
                        _hold(ref, summary, "exit_waits_for_open_buy")
                        continue
                    # Unresolved by market close (or missed day with open buy): defer to next
                    # trading day and emit alert so late fills are sold on next open!
                    pending_buy_qty = max(1, int(ledger.get("open_buy_shares") or order["shares"]))
                    result = convert(pending_buy_qty)
                    status_value, reason = "DEFERRED", "exit_waits_for_open_buy_at_close"
                    open_buy_at_sell_time = True
                    open_buy_shares_at_sell_time = int(ledger.get("open_buy_shares") or 0)
                else:
                    result = convert(effective_free)
                    status_value, reason = result["status"], result["reason"]
                    if status_value == "SKIPPED" and effective_held > effective_free:
                        # Open sells hold every free share, yet broker still holds shares (earlier sell
                        # may not fill): never drop the exit; convert against broker_held and defer.
                        result = convert(effective_held)
                        status_value, reason = result["status"], result["reason"]
                        if status_value == "RECEIVED":
                            status_value, reason = "DEFERRED", "exit_waits_for_open_sells"
                    if in_flight_buy and status_value in {"RECEIVED", "DEFERRED"}:
                        open_buy_at_sell_time = True
                        open_buy_shares_at_sell_time = int(ledger.get("open_buy_shares") or 0)
        else:
            result = convert(account.holdings_left.get(symbol, 0))
            status_value, reason = result["status"], result["reason"]
        superseded = order["side"] == "buy" and any(
            row["side"] == "sell" and _later_than(row["paper_order_ref"], int(order["id"]))
            for row in repository.symbol_rows(symbol))
        if superseded:
            # A buy that waited for its sizing row while a later Paper sell of the symbol was
            # recorded: sending it now could open a position Paper has already left.
            status_value, reason = "BLOCKED", "paper_buy_superseded_while_waiting"
        elif day != today and order["side"] == "buy" and timed_out is None:
            status_value, reason = "SKIPPED", "paper_buy_missed_by_intake"  # never sent a day late
        elif (not_ready or gap) and timed_out is None and reason in _WAITED_BUY_INPUTS:
            status_value, reason = "SKIPPED", "paper_buy_outside_session"  # never sendable: no wait, no alert
        elif status_value == "RECEIVED":
            if day != today:
                status_value, reason = "DEFERRED", "paper_exit_missed_by_intake"
            elif close_pass:
                status_value, reason = (
                    ("DEFERRED", "received_exit_not_sent_on_its_day")
                    if order["side"] == "sell"
                    else ("BLOCKED", "received_buy_not_sent_on_its_day")
                )
            elif not in_continuous_session(live_config, placed):
                status_value, reason = (("DEFERRED", "paper_exit_outside_session") if order["side"] == "sell"
                                        else ("SKIPPED", "paper_buy_outside_session"))
        if status_value == "RECEIVED" and order["side"] == "buy":
            account.cash_left -= buy_cash_required(result["live_shares"], float(result["limit_price"]), fees) or 0.0
        elif status_value in {"RECEIVED", "DEFERRED"} and order["side"] == "sell":
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) - result["live_shares"]
        conversion = {**result["conversion"], "observation_sha256": (account.observation or {}).get("sha256"),
                      "paper_order_time_tw": placed.isoformat()}
        if open_buy_at_sell_time:
            conversion["open_buy_at_sell_time"] = True
            conversion["open_buy_shares_at_sell_time"] = open_buy_shares_at_sell_time
        if not_ready is not None:
            conversion["paper_denominator_not_ready"] = not_ready
        repository.insert({
            "paper_order_ref": ref, "trade_date": day, "symbol": symbol, "side": str(order["side"]),
            "paper_shares": int(order["shares"]), "live_shares": result["live_shares"], "idempotency_key": None,
            "conversion_json": _canonical(conversion), "conversion_sha256": _sha(conversion),
            "status": status_value, "status_reason": reason})
        summary["recorded"].append(ref)
        if close_pass and status_value == "BLOCKED":
            summary["blocked"].append(ref)
        if timed_out is not None and reason == "paper_denominator_unavailable":
            emit("live_intake_paper_denominator_unavailable", timed_out)  # after the insert: once per order
        elif timed_out is not None and reason in _WAITED_BUY_INPUTS:
            emit("live_intake_trading_config_unavailable", {**timed_out, "cause": reason})
        elif superseded:
            emit("live_intake_paper_buy_superseded", {"paper_order_ref": ref, "cause": not_ready or gap})
        elif str(order["side"]) == "sell" and status_value == "BLOCKED":
            _emit_sell_alert(
                repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today,
                {"paper_order_ref": ref, "symbol": symbol},
                int(result["live_shares"] or order["shares"]),
                str(reason or "sell_blocked"),
            )
        elif str(order["side"]) == "sell" and status_value == "DEFERRED" and control.get("durable_pause") is not True:
            # CR r3 F5(2): whenever ANY sell is recorded as DEFERRED, emit a daily-once alert.
            _emit_sell_alert(
                repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today,
                {"paper_order_ref": ref, "symbol": symbol},
                int(result["live_shares"] or order["shares"]),
                str(reason or "sell_deferred"),
            )

    after_close = now_tw > session_close_at(live_config, now_tw)
    # Prioritize sell orders BEFORE buy orders so slow buys never starve a stop-loss sell within 45s.
    ordered_pending = sorted(
        repository.pending(),
        key=lambda r: (0 if str(r.get("side") or "") == "sell" else 1, _fifo(r)),
    )
    for row in ordered_pending:  # 5. send today's RECEIVED orders (or conclude on 13:35 close pass)
        if row["status"] != "RECEIVED" or row["trade_date"] != today:
            continue
        paused = paused_before_send(row, control)
        if paused:
            _block(repository, row, summary, reason="live_paused_before_send", control=control.get("reason"))
        elif close_pass:
            if row["side"] == "buy":
                _block(repository, row, summary, reason="received_buy_not_sent_on_its_day")
            elif paused is False:
                repository.transition(row["paper_order_ref"], expected="RECEIVED", status="DEFERRED",
                                      reason="received_exit_not_sent_on_its_day")
                _emit_sell_alert(
                    repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today, row,
                    int(row["live_shares"]), "received_exit_not_sent_on_its_day",
                )
                summary["deferred"].append(row["paper_order_ref"])
            else:
                if after_close:
                    _emit_sell_alert(
                        repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today, row,
                        int(row["live_shares"]),
                        str(control.get("reason") or "sell_not_sent_before_close"),
                    )
                summary["deferred"].append(row["paper_order_ref"])
        elif paused is None:
            if in_session:
                record_unreadable_block(row, control.get("reason"))
        elif paused is False and open_ and in_session:
            if budget_exhausted():
                budget_skipped_refs.add(_base_paper_order_ref(str(row["paper_order_ref"])))
                summary["deferred"].append(row["paper_order_ref"])
                continue
            _send(row, **ctx)
        elif row["side"] == "sell" and not open_ and paused is False and control.get("durable_pause") is not True:
            unsent_reason = str(control.get("reason") or "live_submission_not_open")
            if unreadable_control_reason(unsent_reason) is None:
                _emit_once(
                    repository, emit, f"{SELL_UNSENT_ALERT}:{unsent_reason}", SELL_UNSENT_ALERT,
                    today, unsent_reason,
                    {"day": today, "paper_order_ref": row["paper_order_ref"], "symbol": str(row["symbol"]),
                     "shares": int(row["live_shares"])},
                )

    # CR r3 F5(1): unified end-of-day sweep regardless of how earlier steps ended.
    _eod_unsent_sell_sweep(paper_orders, repository, live_config, control, today, now_tw, emit)
    for degraded_reason in pending_pass_degraded_reasons:
        dispatch_degraded_alert(degraded_reason)
    if (notify_control_unreadable is not None and unreadable_reason_seen["reason"] is not None
            and (unreadable_blocked_buys or unreadable_blocked_sells)):
        try:
            notify_control_unreadable(
                unreadable_reason_seen["reason"],
                len(unreadable_blocked_buys),
                len(unreadable_blocked_sells),
                today,
            )
        except Exception:
            pass
    if (alignment_state.get("ledger_unavailable_reason")
            and not alignment_state.get("ledger_unavailable_alerted")):
        _emit_once(
            repository, emit, SELL_LEDGER_UNAVAILABLE_ALERT, SELL_LEDGER_UNAVAILABLE_ALERT,
            today, str(alignment_state["ledger_unavailable_reason"]), {"day": today},
        )
    _nav_alert(account, repository, today, summary, emit)
    remaining_unsent = len(budget_skipped_refs)
    summary["remaining_unsent_count"] = remaining_unsent
    if pass_deadline_seconds is not None and (mono() - pass_started) >= float(pass_deadline_seconds):
        summary["time_budget_exceeded"] = True
    if summary.get("time_budget_exceeded") and remaining_unsent > 0:
        return {
            **summary,
            "status": "timeout",
            "mode": "close" if close_pass else "normal",
            "reason": "pass_time_budget_exceeded_unsent_remaining",
            "control": control.get("reason"),
        }
    return {**summary, "status": "ok", "mode": "close" if close_pass else "normal", "control": control.get("reason")}


NAV_ALERT = "live_intake_nav_unavailable"
LIVE_CONFIG_ALERT = "live_intake_live_config_unavailable"
TRADING_CONFIG_ALERT = "live_intake_trading_config_unavailable"
PASS_BLOCKED_ALERT = "live_intake_pass_blocked"
SELL_BLOCKED_ALERT = "live_intake_sell_blocked"
SELL_DEFERRED_ALERT = "live_intake_sell_deferred"
SELL_UNSENT_ALERT = "live_intake_sell_unsent"
SELL_PACKET_EXPIRED_ALERT = "live_intake_sell_packet_expired"
SELL_TRANSIENT_RETRY_ALERT = "live_intake_sell_transient_retry"
SELL_PARTIAL_REMAINDER_ALERT = "live_intake_sell_partial_remainder"
SELL_UNKNOWN_EXPIRED_ALERT = "live_intake_sell_unknown_expired"
SELL_RESUBMIT_ALERT = "live_intake_sell_resubmitted"
SELL_TRIM_RETRY_SCHEDULED_ALERT = "live_intake_sell_trim_retry_scheduled"
SELL_TRIM_RETRY_FAILED_ALERT = "live_intake_sell_trim_retry_failed"
SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT = "live_intake_sell_trim_retry_skipped_new_plan"
SELL_LEDGER_UNAVAILABLE_ALERT = "live_intake_sell_ledger_unavailable"
SELL_LEDGER_MISMATCH_ALERT = "live_intake_ledger_position_mismatch"
LEDGER_UNTRUSTWORTHY_ALERT = "live_intake_ledger_untrustworthy"
PRIOR_DAY_UNRECONCILED_ALERT = "live_intake_prior_day_unreconciled_leg"
TRIAL_DEGRADED_SELL_ALERT = "live_intake_trial_degraded_sell_only"


def _eod_unsent_sell_sweep(
    paper_orders: Iterable[Mapping[str, Any]],
    repository: IntakeRepository,
    live_config: Mapping[str, Any],
    control: Mapping[str, Any],
    today: str,
    now_tw: datetime,
    emit: Callable[[str, Mapping[str, Any]], None],
    *,
    fallback_reason: str | None = None,
) -> None:
    """CR r3 F5(1): unified close-of-day sweep regardless of how earlier passes ended.

    Emits a daily-once SELL_UNSENT_ALERT for:
    1. Any pending sell row due today that is still unsent (RECEIVED today, same-day-retry
       DEFERRED today, or earlier-day DEFERRED eligible today).
    2. Any Paper sell order placed today that has NO live_intake_orders_v1 row at all.
    Silent when human durable_pause is active.
    """
    if now_tw <= session_close_at(live_config, now_tw):
        return
    if control.get("durable_pause") is True:
        return
    open_ = control.get("status") == "live_submission_open"
    default_reason = (
        fallback_reason
        or (str(control.get("reason") or "live_submission_not_open") if not open_ else "sell_not_sent_before_close")
    )
    alerted_base_refs: set[str] = set()
    for row in repository.pending():
        if row["side"] != "sell":
            continue
        if paused_before_send(row, control) is True:
            continue
        ref_str = str(row["paper_order_ref"])
        base_ref = _base_paper_order_ref(ref_str)
        if base_ref in alerted_base_refs:
            continue
        due_today = False
        row_reason = default_reason
        is_child_sell = (
            SAME_DAY_RETRY_MARK in ref_str
            or REMAINDER_MARK in ref_str
            or BUY_FILL_SELL_MARK in ref_str
        )
        if row["status"] == "RECEIVED" and row["trade_date"] == today:
            due_today = True
        elif row["status"] == "DEFERRED":
            status_reason = str(row.get("status_reason") or "")
            if status_reason == "exit_waits_for_open_buy_at_close" and row["trade_date"] == today:
                # CR r4 F4 + PR #917 sync: sell waiting on in-flight buy is treated as unsent + alerted at close.
                due_today = True
                row_reason = fallback_reason or "exit_waits_for_open_buy_at_close"
            elif (_is_same_day_retry(row) or is_child_sell) and (row.get("sent_on") == today or row["trade_date"] == today):
                due_today = True
                row_reason = fallback_reason or "same_day_retry_not_sent_before_close"
            elif row["trade_date"] < today and row.get("sent_on") != today:
                due_today = True
                row_reason = fallback_reason or "deferred_sell_not_sent_before_close"
        if due_today:
            alerted_base_refs.add(base_ref)
            _emit_sell_alert(
                repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today, row,
                int(row["live_shares"]), row_reason,
            )

    for order in sorted(paper_orders, key=lambda r: int(r["id"])):
        if str(order.get("side") or "") != "sell":
            continue
        placed = paper_order_time(order)
        if placed.date().isoformat() != today:
            continue
        ref = paper_order_ref(order)
        if _base_paper_order_ref(ref) in alerted_base_refs:
            continue
        if repository.get(ref) is None:
            alerted_base_refs.add(_base_paper_order_ref(ref))
            _emit_sell_alert(
                repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today,
                {"paper_order_ref": ref, "symbol": str(order["symbol"])},
                int(order["shares"]),
                fallback_reason or "paper_sell_unrecorded_before_close",
            )


def _emit_once(
    repository: IntakeRepository | None,
    emit: Callable[[str, Mapping[str, Any]], None],
    alert_key: str,
    event: str,
    today: str,
    reason: str,
    detail: Mapping[str, Any],
) -> None:
    clipped_key = alert_key[:100]
    clipped_reason = reason[:300]
    try:
        fresh = repository.raise_alert(clipped_key, today, clipped_reason) if repository is not None else True
    except Exception:
        fresh = True
    if fresh:
        emit(
            event,
            {
                **detail,
                "reason": reason,
                "ops_log": True,
                "_alert_key": clipped_key,
                "_alert_reason": clipped_reason,
            },
        )


def _emit_sell_alert(
    repository: IntakeRepository,
    emit: Callable[[str, Mapping[str, Any]], None],
    alert_prefix: str,
    event: str,
    today: str,
    row: Mapping[str, Any],
    shares: int,
    reason: str,
    **extra: Any,
) -> None:
    ref = str(row["paper_order_ref"])
    detail = {"paper_order_ref": ref, "symbol": str(row["symbol"]), "shares": int(shares), **extra}
    _emit_once(repository, emit, f"{alert_prefix}:{ref}", event, today, reason, detail)


def _nav_alert(account: _Account, repository: IntakeRepository, today: str, summary: Mapping[str, Any],
               emit: Callable[[str, Mapping[str, Any]], None]) -> None:
    """Wei 10/30: the NAV alert goes to the console every pass, to the ops log once per day and
    reason (ops_log); a pass that valued the account again ends it, so a later failure is logged."""
    reason = summary.get("nav_unavailable")
    if reason:
        try:
            ops_log = repository.raise_alert(NAV_ALERT, today, reason)
        except Exception:  # unknown alert state: log it rather than stay silent
            ops_log = True
        emit(NAV_ALERT, {"reason": reason, "ops_log": ops_log})
    elif account.nav is not None:  # set only by a load that valued the account
        try:
            repository.clear_alert(NAV_ALERT)
        except Exception as exc:  # the next failure may then go unlogged until another day or reason
            _LOG.warning("live_intake_alert_state_unavailable:%s", type(exc).__name__)


_LOG = logging.getLogger(__name__)


_WAITED_BUY_INPUTS = frozenset({"paper_denominator_unavailable", "trading_fees_unavailable",
                                 "risk_config_unavailable"})


def sizing_config_gap(fees: Mapping[str, Any] | None, risk_config: Mapping[str, Any] | None) -> str | None:
    """Why a buy cannot be sized from the KV owners now (the reason convert_paper_order would give),
    or None. A gap is waited out like a missing sizing row (Wei 10/30 m-4): no row until that
    day's continuous_close, then BLOCKED with an alert."""
    if buy_cash_required(1, 1.0, fees) is None:
        return "trading_fees_unavailable"
    order_cfg = risk_config.get("order") if isinstance(risk_config, Mapping) else None
    if not isinstance(order_cfg, Mapping) or _positive(order_cfg.get("maxSingleOrderValue")) is None:
        return "risk_config_unavailable"
    return None


def _later_than(ref: str, paper_order_id: int) -> bool:
    """Whether an intake row (paper_orders:<id>, or paper_orders:<id>:topup:<day> for a liquidation
    top-up) follows that Paper order; a ref it cannot read counts as later (fail-closed)."""
    try:
        return int(str(ref).split(":")[1]) > paper_order_id
    except (IndexError, ValueError):
        return True


def _log_warning(event: str, detail: Mapping[str, Any]) -> None:
    _LOG.warning("%s %s", event, _canonical(dict(detail)))


TOPUP_MARK = ":topup:"
RETRY_MARK = ":retry"
SAME_DAY_RETRY_MARK = ":sdr:"
REMAINDER_MARK = ":rem:"
BUY_FILL_SELL_MARK = ":fill:"
TRIM_RETRY_MARK = ":trim_retry"


def _trim_retry_fields(conversion: Mapping[str, Any]) -> dict[str, Any]:
    """Same-day children (:sdr:/:rem:) of a trim retry stay that one retry: same day, same caps."""
    day = conversion.get("trim_retry_day")
    return {"trim_retry_day": day} if day else {}


def _trim_retry_day(row: Mapping[str, Any]) -> str:
    try:
        return str(json.loads(row.get("conversion_json") or "{}").get("trim_retry_day") or "")
    except (TypeError, ValueError, AttributeError):
        return ""


def _is_trim_retry(row: Mapping[str, Any]) -> bool:
    return TRIM_RETRY_MARK in str(row["paper_order_ref"]) or bool(_trim_retry_day(row))


def _trim_retry_new_plan(row: Mapping[str, Any], paper_orders: Iterable[Mapping[str, Any]], today: str) -> list[str]:
    base_id = int(_base_paper_order_ref(str(row["paper_order_ref"])).split(":")[1])
    return [paper_order_ref(o) for o in paper_orders
            if str(o["symbol"]) == str(row["symbol"]) and int(o["id"]) > base_id
            and paper_order_time(o).date().isoformat() == today]


def _base_paper_order_ref(ref: str) -> str:
    """Normalize any derived ref (paper_orders:<id>[:retry|:sdr:N|:rem:N|:fill:N|:topup:day])
    back to its root 'paper_orders:<id>'."""
    parts = str(ref or "").split(":")
    if len(parts) >= 2:
        return f"{parts[0]}:{parts[1]}"
    return str(ref or "")


def _next_child_ref(repository: IntakeRepository, ref: str, mark: str) -> str:
    base = _base_paper_order_ref(ref)
    seq = 1
    while repository.get(f"{base}{mark}{seq}") is not None:
        seq += 1
    return f"{base}{mark}{seq}"


def _count_child_refs(repository: IntakeRepository, symbol: str, ref: str, mark: str, today: str) -> int:
    base = _base_paper_order_ref(ref)
    prefix = f"{base}{mark}"
    return sum(1 for row in repository.symbol_rows(symbol)
               if str(row.get("paper_order_ref") or "").startswith(prefix) and str(row.get("trade_date") or "") == today)


def _has_in_flight_buy(symbol: str, ledger: Mapping[str, Any], repository: IntakeRepository) -> bool:
    """CR r4 F4: True if symbol has any open/in-flight system buy order."""
    if int(ledger.get("open_buy_shares") or 0) > 0:
        return True
    return any(
        str(row.get("side") or "") == "buy" and str(row.get("status") or "") == "UNKNOWN"
        for row in repository.symbol_rows(symbol)
    )


def _buy_superseded_by_paper_sell(
    ref: str,
    symbol: str,
    paper_orders: Iterable[Mapping[str, Any]],
    repository: IntakeRepository,
) -> bool:
    """CR r4 F6: True if Paper already committed a later sell for symbol after this buy."""
    try:
        buy_id = int(str(ref).split(":")[1])
    except (IndexError, ValueError):
        return False
    for order in paper_orders:
        if (
            str(order.get("symbol") or "") == symbol
            and str(order.get("side") or "") == "sell"
            and int(order["id"]) > buy_id
        ):
            return True
    return any(
        str(row.get("side") or "") == "sell" and _later_than(str(row.get("paper_order_ref") or ""), buy_id)
        for row in repository.symbol_rows(symbol)
    )


def _same_day_in_flight_buy_exit_topups(
    paper_orders: list[Mapping[str, Any]],
    repository: IntakeRepository,
    account: _Account,
    today: str,
    summary: dict[str, Any],
    control: Mapping[str, Any],
    *,
    read_symbol_ledger: Callable[..., dict[str, Any]],
    pre_broker_ledgers: Mapping[str, Mapping[str, Any]],
    reserved_split: Callable[..., tuple[float, dict[str, float], dict[str, float]]],
    ensure_alignment_checked: Callable[[], bool],
    alignment_state: dict[str, Any],
    emit: Callable[[str, Mapping[str, Any]], None],
) -> None:
    """CR r4 F4: When a Paper sell was recorded/sent while a system buy for the same symbol
    was still open/partially filled, sell newly filled shares on the SAME DAY as they arrive."""
    last_order_by_symbol: dict[str, Mapping[str, Any]] = {}
    for order in sorted(paper_orders, key=lambda row: int(row["id"])):
        last_order_by_symbol[str(order["symbol"])] = order

    # Quick pre-check before loading broker account: only act if any symbol has an open_buy_at_sell_time row today.
    candidate_bases: dict[str, Mapping[str, Any]] = {}
    for row in repository.day_rows(today):
        if row.get("side") != "sell":
            continue
        try:
            conv = json.loads(row.get("conversion_json") or "{}")
        except (TypeError, ValueError):
            continue
        if conv.get("open_buy_at_sell_time") is True:
            sym = str(row["symbol"])
            prev = candidate_bases.get(sym)
            if prev is None or _fifo(row) > _fifo(prev):
                candidate_bases[sym] = row
    if not candidate_bases:
        return
    try:
        account.load()
    except Exception:
        return
    ensure_alignment_checked()

    for symbol, base_row in sorted(candidate_bases.items()):
        broker_held = int(account.held.get(symbol, 0))
        if broker_held <= 0:
            continue
        base_ref = _base_paper_order_ref(str(base_row["paper_order_ref"]))
        last_order = last_order_by_symbol.get(symbol)
        if last_order is None or paper_order_ref(last_order) != base_ref:
            continue  # Paper placed a newer order for this symbol
        if paused_before_send(base_row, control) is not False:
            continue
        sym_rows = repository.symbol_rows(symbol)
        if any(r["status"] in {"RECEIVED", "DEFERRED", "UNKNOWN"} and r["side"] == "sell" for r in sym_rows):
            continue  # wait for currently active sell / child to settle before queueing another
        try:
            ledger = read_symbol_ledger(symbol)
        except Exception:
            continue
        if not ledger.get("has_system_buy"):
            continue
        pre_open = int((pre_broker_ledgers.get(symbol) or {}).get("open_sell_shares") or 0)
        fresh_open = int(ledger.get("open_sell_shares") or 0)
        _, unsent_map, in_flight_map = reserved_split(symbol_hint=symbol, symbol_ledger=ledger)
        open_sells = _effective_open_sell_shares(
            unsent_map.get(symbol, 0),
            in_flight_map.get(symbol, 0),
            max(pre_open, fresh_open),
        )
        free = 0 if math.isinf(open_sells) else max(0, broker_held - int(open_sells))
        if free <= 0:
            continue
        source_conv = json.loads(base_row["conversion_json"])
        if source_conv.get("paper_flattened"):
            additional = free
        else:
            frac = source_conv.get("sell_fraction") or [1, 1]
            num, den = int(frac[0]), max(1, int(frac[1]))
            already_ordered = sum(
                int(r["live_shares"])
                for r in sym_rows
                if r["side"] == "sell"
                and _base_paper_order_ref(str(r["paper_order_ref"])) == base_ref
                and r["status"] not in {"BLOCKED", "SKIPPED"}
            )
            total_acquired = max(
                int(ledger.get("filled_buy_shares") or 0),
                broker_held + already_ordered,
            )
            target_total = num * total_acquired // den
            additional = min(free, max(0, target_total - already_ordered))
        if additional <= 0:
            continue
        fill_ref = _next_child_ref(repository, base_ref, BUY_FILL_SELL_MARK)
        fill_conv = {
            "schema_version": SCHEMA_VERSION,
            "kind": "in_flight_buy_filled_same_day_exit",
            "paper_flattened": bool(source_conv.get("paper_flattened")),
            "sell_fraction": source_conv.get("sell_fraction"),
            "source_ref": base_ref,
            "inputs": {
                "paper_price": source_conv["inputs"]["paper_price"],
                "live_position_shares": additional,
            },
            "limit_price": source_conv.get("limit_price"),
            "observation_sha256": (account.observation or {}).get("sha256"),
        }
        try:
            repository.insert({
                "paper_order_ref": fill_ref,
                "trade_date": today,
                "symbol": symbol,
                "side": "sell",
                "paper_shares": int(base_row["paper_shares"]),
                "live_shares": additional,
                "idempotency_key": None,
                "conversion_json": _canonical(fill_conv),
                "conversion_sha256": _sha(fill_conv),
                "status": "DEFERRED",
                "status_reason": _reason(
                    reason="in_flight_buy_filled_same_day_exit",
                    same_day_retry=True,
                    source_ref=base_ref,
                    shares=additional,
                ),
                "sent_on": today,
            })
        except Exception as exc:
            summary.setdefault("errors", []).append(f"{fill_ref}:buy_fill_exit_not_recorded:{type(exc).__name__}")
            continue
        account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) - additional
        summary["recorded"].append(fill_ref)


def _liquidation_topups(paper_orders: list[Mapping[str, Any]], repository: IntakeRepository, account: _Account,
                        today: str, summary: dict[str, Any], control: Mapping[str, Any], *,
                        read_symbol_ledger: Callable[..., dict[str, Any]],
                        ensure_alignment_checked: Callable[[], bool],
                        alignment_state: dict[str, Any],
                        emit: Callable[[str, Mapping[str, Any]], None]) -> None:
    """Wei 10/29 (m2) + 12/26 AQ: Paper is flat in a symbol, its last Paper order there was a flatten
    the intake sent on an earlier day, yet the account still holds residual shares of a system-bought
    symbol. Record one DEFERRED sell capped at `max(0, broker_held - open_sell_shares)`."""
    paper_held: dict[str, int] = {}
    last_order: dict[str, Mapping[str, Any]] = {}
    for order in sorted(paper_orders, key=lambda row: int(row["id"])):
        symbol, shares = str(order["symbol"]), int(order["shares"])
        paper_held[symbol] = paper_held.get(symbol, 0) + (shares if order["side"] == "buy" else -shares)
        last_order[symbol] = order
    try:
        account.load()
    except Exception as exc:
        if control.get("durable_pause") is not True:
            _emit_once(
                repository, emit, PASS_BLOCKED_ALERT, PASS_BLOCKED_ALERT,
                today, f"live_account_unavailable:{type(exc).__name__}", {"day": today},
            )
        return  # no broker read: nothing to top up this pass
    ensure_alignment_checked()
    for symbol, broker_held in sorted(account.held.items()):
        if broker_held <= 0 or symbol not in last_order or paper_held[symbol] != 0:
            continue
        rows = repository.symbol_rows(symbol)
        if any(row["status"] in {"RECEIVED", "DEFERRED", "UNKNOWN"} or row.get("sent_on") == today for row in rows):
            continue  # an unsent, unsettled or same-day order may still sell these shares
        flattens = [row for row in rows if row["side"] == "sell"
                    and json.loads(row["conversion_json"]).get("paper_flattened")]
        if not flattens:
            continue
        last = max(flattens, key=_fifo)
        base = _base_paper_order_ref(str(last["paper_order_ref"]))
        if (base != paper_order_ref(last_order[symbol]) or last["status"] != "RELAYED"
                or not last.get("sent_on") or last["sent_on"] >= today
                or paused_since_sent_on(last, control) is not False):
            continue  # Paper traded after it, it was not sent, or a pause came since (D-7)
        try:
            ledger = read_symbol_ledger(symbol)
        except Exception as exc:
            alignment_state["ledger_unavailable_alerted"] = True
            _emit_sell_alert(
                repository, emit, "sell_ledger_unavailable", SELL_LEDGER_UNAVAILABLE_ALERT,
                today, {"paper_order_ref": f"{base}{TOPUP_MARK}{today}", "symbol": symbol},
                broker_held, f"system_ledger_unavailable:{type(exc).__name__}",
            )
            continue
        if not ledger.get("has_system_buy"):
            continue
        open_sells = int(ledger.get("open_sell_shares") or 0)
        held = max(0, broker_held - open_sells)
        if held <= 0:
            continue
        source = json.loads(last["conversion_json"])
        conversion = {"schema_version": SCHEMA_VERSION, "kind": "paper_flat_live_residual",
                      "paper_flattened": True, "source_ref": last["paper_order_ref"],
                      "inputs": {"live_position_shares": held, "paper_position_after": 0,
                                 "paper_price": source["inputs"]["paper_price"]},
                      "observation_sha256": (account.observation or {}).get("sha256")}
        ref = f"{base}{TOPUP_MARK}{today}"
        try:
            repository.insert({
                "paper_order_ref": ref, "trade_date": last["trade_date"], "symbol": symbol, "side": "sell",
                "paper_shares": int(last["paper_shares"]), "live_shares": held, "idempotency_key": None,
                "conversion_json": _canonical(conversion), "conversion_sha256": _sha(conversion),
                "status": "DEFERRED", "status_reason": "paper_flat_live_residual_topup"})
        except Exception as exc:  # an overlapping pass recorded it first: nothing more to do
            summary.setdefault("errors", []).append(f"{ref}:topup_not_recorded:{type(exc).__name__}")
            continue
        account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) - held
        summary["recorded"].append(ref)


def _inspect_prior_trim_legs(
    relayed_rows: Iterable[Mapping[str, Any]],
    status: Callable[[str], Mapping[str, Any]],
) -> tuple[bool, int, str]:
    """Confirm every leg of a prior-day partial-trim sell reached a terminal reconciled state.

    Returns (confirmed_terminal, total_filled_shares, reason).
    Fail-closed: missing/error status, non-terminal leg, overfilled leg, or
    `past_trading_day_absent_at_broker_order_list` (which does not prove whether a crashed
    SUBMITTING leg filled) all return confirmed_terminal=False.
    """
    total_filled = 0
    seen_any_row = False
    for row in relayed_rows:
        seen_any_row = True
        key = str(row.get("idempotency_key") or (IDEMPOTENCY_PREFIX + str(row["paper_order_ref"])))
        try:
            lifecycle = dict(status(key))
        except Exception as exc:
            return False, 0, f"prior_day_leg_status_unavailable:{type(exc).__name__}"
        if str(lifecycle.get("status") or "") != "ok":
            err = str(lifecycle.get("reason") or "status_not_ok")[:200]
            return False, 0, f"prior_day_leg_status_unavailable:{err}"
        legs = lifecycle.get("legs")
        if not isinstance(legs, list) or not legs or not all(isinstance(leg, Mapping) for leg in legs):
            return False, 0, "prior_day_legs_missing"
        for leg in legs:
            st = str(leg.get("status") or "").upper()
            if st not in TERMINAL_LEG_STATES:
                return False, 0, f"prior_day_leg_not_terminal:{st or 'unknown'}"
            last_err = str(leg.get("last_error") or "").strip()
            if last_err == PAST_DAY_ABSENT_REASON:
                return False, 0, f"prior_day_leg_outcome_uncertain:{PAST_DAY_ABSENT_REASON}"
            raw_filled = leg.get("filled_shares")
            if isinstance(raw_filled, bool):
                return False, 0, "prior_day_leg_filled_shares_invalid"
            try:
                filled = 0 if raw_filled is None else int(raw_filled)
            except (TypeError, ValueError):
                return False, 0, "prior_day_leg_filled_shares_invalid"
            if filled < 0:
                return False, 0, "prior_day_leg_filled_shares_invalid"
            if st == "REJECTED" and (str(leg.get("broker_order_id") or "").strip() or filled > 0):
                # CR r2 F1: REJECTED leg with broker_order_id or filled_shares > 0 is an anomalous
                # broker/cancel-failure state — cannot confirm clean terminal fill outcome.
                return False, 0, "prior_day_leg_anomalous_rejected"
            raw_req = leg.get("requested_shares")
            try:
                req = 0 if raw_req is None else int(raw_req)
            except (TypeError, ValueError):
                req = 0
            if req > 0 and filled > req:
                return False, 0, "prior_day_leg_overfilled_untrustworthy"
            total_filled += filled
    if not seen_any_row:
        return False, 0, "prior_day_no_relayed_rows"
    return True, total_filled, "ok"


def _partial_trim_next_day_retries(
    paper_orders: list[Mapping[str, Any]],
    repository: IntakeRepository,
    account: _Account,
    today: str,
    summary: dict[str, Any],
    control: Mapping[str, Any],
    *,
    status: Callable[[str], Mapping[str, Any]],
    read_symbol_ledger: Callable[..., dict[str, Any]],
    ensure_alignment_checked: Callable[[], bool],
    alignment_state: dict[str, Any],
    emit: Callable[[str, Mapping[str, Any]], None],
    prior_trading_day: Callable[[], str],
) -> None:
    """Wei 2026-12-26 night AQ: a partial-trim sell (never a stop-loss / full exit) that was sent on the
    previous trading day and did not fully fill is sold ONCE more today, with a notice for every outcome.

    1. Only rows sent on the previous trading day; today's retry is never retried again.
    2. Shares = planned minus filled, capped by broker holdings and system-bought shares.
    3. A new Paper order for the symbol today wins: no retry.
    4. Every prior leg must be terminal, and the broker must still hold what the ledger says; a fill that
       was never recorded shows up as missing shares. Anything unclear: notice only.
    5. Scheduled / failed / skipped notices carry the symbol and the shares.
    """
    def failed(ref: str, symbol: str, shares: int, reason: str, **extra: Any) -> None:
        _emit_sell_alert(repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT, today,
                         {"paper_order_ref": ref, "symbol": symbol}, shares, reason, **extra)

    try:
        prior_day = prior_trading_day()
        prior_sells: dict[str, list[dict[str, Any]]] = {}
        for row in repository.sent_rows(prior_day):  # one indexed read, however long the history is
            if row["side"] == "sell" and row["status"] == "RELAYED":
                prior_sells.setdefault(str(row["symbol"]), []).append(row)
    except Exception as exc:
        _emit_once(repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT, today,
                   f"prior_trading_day_sells_unavailable:{type(exc).__name__}", {"day": today})
        return

    for symbol, sent in sorted(prior_sells.items()):
        try:
            _trim_retry_for_symbol(
                symbol, sent, prior_day, paper_orders, repository, account, today, summary, control,
                status=status, read_symbol_ledger=read_symbol_ledger,
                ensure_alignment_checked=ensure_alignment_checked, alignment_state=alignment_state,
                emit=emit, failed=failed)
        except Exception as exc:  # one bad row must never stop the exits that follow
            failed(str(sent[-1]["paper_order_ref"]), symbol, int(sent[-1]["live_shares"]),
                   f"trim_retry_check_failed:{type(exc).__name__}")


def _trim_retry_for_symbol(
    symbol: str, sent: list[dict[str, Any]], prior_day: str, paper_orders: list[Mapping[str, Any]],
    repository: IntakeRepository, account: _Account, today: str, summary: dict[str, Any],
    control: Mapping[str, Any], *, status: Callable[[str], Mapping[str, Any]],
    read_symbol_ledger: Callable[..., dict[str, Any]], ensure_alignment_checked: Callable[[], bool],
    alignment_state: dict[str, Any], emit: Callable[[str, Mapping[str, Any]], None],
    failed: Callable[..., None],
) -> None:
    rows = repository.symbol_rows(symbol)
    by_ref = {str(row["paper_order_ref"]): row for row in rows}

    # Yesterday's own retry (its same-day children included) did not fill: say so once, never a third day.
    retried = [row for row in sent if _is_trim_retry(row)]
    if retried:
        first = by_ref.get(f"{_base_paper_order_ref(str(retried[0]['paper_order_ref']))}{TRIM_RETRY_MARK}", retried[0])
        ref, wanted = str(first["paper_order_ref"]), int(first["live_shares"])
        confirmed, filled, reason = _inspect_prior_trim_legs(retried, status)
        if not confirmed:
            failed(ref, symbol, wanted, reason, source_ref=_base_paper_order_ref(ref))
        elif filled < wanted:
            failed(ref, symbol, wanted - filled, "partial_trim_retry_unfilled_stopping",
                   requested_shares=wanted, filled_shares=filled, source_ref=_base_paper_order_ref(ref))

    # Every trim of that day counts, not only the last one; one retry row covers them all.
    roots: dict[str, dict[str, Any]] = {}
    for row in sent:
        root = by_ref.get(_base_paper_order_ref(str(row["paper_order_ref"])))
        if root is not None and not _is_trim_retry(row) \
                and json.loads(root["conversion_json"]).get("paper_flattened") is False:
            roots[str(root["paper_order_ref"])] = root
    if not roots:
        return
    root = max(roots.values(), key=lambda row: int(str(row["paper_order_ref"]).split(":")[1]))
    base_ref = str(root["paper_order_ref"])
    trim_ref = f"{base_ref}{TRIM_RETRY_MARK}"
    if trim_ref in by_ref:
        return
    family = [row for row in rows if _base_paper_order_ref(str(row["paper_order_ref"])) in roots]
    relayed = [row for row in family if row["status"] == "RELAYED"]
    if any(row["status"] in {"RECEIVED", "DEFERRED", "UNKNOWN"} for row in rows if row["side"] == "sell"):
        return  # an earlier sell is still being sent or settled: look again next pass
    if any(paused_since_sent_on(row, control) is not False for row in relayed):
        return
    planned = sum(int(row["live_shares"]) for row in roots.values()) + sum(
        int(row["live_shares"]) for row in family
        if BUY_FILL_SELL_MARK in str(row["paper_order_ref"])
        and (row["status"] == "RELAYED" or "retry_queued" in str(row.get("status_reason") or "")))
    if planned <= 0:
        return
    confirmed, filled, reason = _inspect_prior_trim_legs(relayed, status)
    remaining = max(0, planned - filled) if confirmed else planned
    if remaining <= 0:
        return
    sources = {"source_ref": base_ref, "source_refs": sorted(roots), "orig_requested": planned}

    base_id = int(base_ref.split(":")[1])
    later = [o for o in paper_orders if str(o["symbol"]) == symbol and int(o["id"]) > base_id
             and paper_order_time(o).date().isoformat() <= today]
    if later:
        paper_left = sum(int(o["shares"]) * (1 if o["side"] == "buy" else -1)
                         for o in paper_orders if str(o["symbol"]) == symbol)
        if paper_left > 0 or any(paper_order_time(o).date().isoformat() == today for o in later):
            _emit_sell_alert(
                repository, emit, "sell_trim_retry_skipped_plan", SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT, today,
                {"paper_order_ref": trim_ref, "symbol": symbol}, remaining, "partial_trim_retry_skipped_new_plan",
                prior_filled=filled if confirmed else None,
                new_plan_refs=[paper_order_ref(o) for o in later], **sources)
        return  # flattened the same day: that exit already covers these shares

    if any(row["side"] == "sell" and row.get("sent_on") == today for row in rows):
        return failed(trim_ref, symbol, remaining, "another_sell_already_sent_today", **sources)
    try:
        account.load()
    except Exception as exc:
        return failed(trim_ref, symbol, remaining, f"live_account_unavailable:{type(exc).__name__}", **sources)
    ensure_alignment_checked()
    try:
        ledger = read_symbol_ledger(symbol)
    except Exception as exc:
        alignment_state["ledger_unavailable_alerted"] = True
        return failed(trim_ref, symbol, remaining, f"system_ledger_unavailable:{type(exc).__name__}", **sources)
    if ledger.get("unreconciled_prior_day_legs"):
        return failed(trim_ref, symbol, remaining, "prior_day_leg_unreconciled", **sources)
    if ledger.get("ledger_untrustworthy"):
        return failed(trim_ref, symbol, remaining, "ledger_untrustworthy", **sources)
    if not confirmed:
        return failed(trim_ref, symbol, remaining, reason, **sources)

    broker_held = max(0, int(account.held.get(symbol, 0)))
    open_sells = max(0, int(ledger.get("open_sell_shares") or 0))
    system_held = int(ledger.get("ledger_shares") or 0) if ledger.get("has_system_buy") else 0
    shares = min(remaining, broker_held - open_sells, system_held - open_sells)
    if shares <= 0:
        return failed(trim_ref, symbol, remaining, "partial_trim_retry_zero_sellable_shares",
                      broker_held=broker_held, system_bought_shares=system_held, **sources)
    if broker_held < system_held:
        # Closing a leg records only the fills we saw. Missing shares mean yesterday's sell may have filled.
        return failed(trim_ref, symbol, remaining, "prior_day_fill_uncertain_broker_below_ledger",
                      broker_held=broker_held, system_bought_shares=system_held, **sources)

    conversion = {
        "schema_version": SCHEMA_VERSION, "kind": "partial_trim_next_day_retry", "paper_flattened": False,
        "trim_retry_day": today, "prior_filled": filled, **sources,
        "inputs": {"live_position_shares": shares,
                   "paper_price": json.loads(root["conversion_json"])["inputs"]["paper_price"]},
        "observation_sha256": (account.observation or {}).get("sha256"),
    }
    try:
        repository.insert({
            "paper_order_ref": trim_ref, "trade_date": root["trade_date"], "symbol": symbol, "side": "sell",
            "paper_shares": int(root["paper_shares"]), "live_shares": shares, "idempotency_key": None,
            "conversion_json": _canonical(conversion), "conversion_sha256": _sha(conversion),
            "status": "DEFERRED", "status_reason": "partial_trim_next_day_retry"})
    except Exception as exc:
        summary.setdefault("errors", []).append(f"{trim_ref}:trim_retry_not_recorded:{type(exc).__name__}")
        return failed(trim_ref, symbol, shares, f"trim_retry_insert_failed:{type(exc).__name__}", **sources)
    account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) - shares
    summary["recorded"].append(trim_ref)
    _emit_sell_alert(
        repository, emit, "sell_trim_retry_scheduled", SELL_TRIM_RETRY_SCHEDULED_ALERT, today,
        {"paper_order_ref": trim_ref, "symbol": symbol}, shares, "partial_trim_next_day_retry_scheduled",
        prior_filled=filled, **sources)


def _time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else None


def paused_before_send(row: Mapping[str, Any], state: Mapping[str, Any]) -> bool | None:
    """D-7: a durable pause now, or any pause since this row last became sendable (its updated_at),
    means the order is never sent, even if Live was resumed before this pass ran.

    None: unknown. A readable chain always has a pause (its genesis row), so a state without
    last_pause_at was not read; callers then neither send nor make any transition that
    would refresh updated_at and hide an earlier pause.
    """
    if state.get("durable_pause") is True:
        return True
    last_pause = state.get("last_pause_at")
    if last_pause is None:
        return None
    paused_at, since = _time(last_pause), _time(row.get("updated_at"))
    return paused_at is None or since is None or paused_at >= since


def paused_since_sent_on(row: Mapping[str, Any], state: Mapping[str, Any]) -> bool | None:
    """Any pause on or after the (Taipei) day a sent row was sent. A later reconcile refreshes
    updated_at, so updated_at cannot date the send; the whole send day counts instead, which
    can only withhold a top-up, never add one. None: control unknown (see paused_before_send)."""
    if state.get("durable_pause") is True:
        return True
    last_pause = state.get("last_pause_at")
    if last_pause is None:
        return None
    try:
        day_start = datetime.fromisoformat(str(row["sent_on"])).replace(tzinfo=TW)
    except (KeyError, TypeError, ValueError):
        return True
    paused_at = _time(last_pause)
    return paused_at is None or paused_at >= day_start


def paused_since_marked(repository: IntakeRepository, ref: str, state: Mapping[str, Any]) -> bool | None:
    """A pause written at or after this send was marked: the exit is not carried over (D-7).
    An unreadable row counts as paused; an unreadable control is unknown (None)."""
    try:
        marked = repository.get(ref)
    except Exception:
        return True
    return marked is None or paused_before_send(marked, state)


def _block(repository: IntakeRepository, row: Mapping[str, Any], summary: dict[str, Any], **reason: Any) -> None:
    repository.transition(row["paper_order_ref"], expected=row["status"], status="BLOCKED", reason=_reason(**reason))
    summary["blocked"].append(row["paper_order_ref"])


def _hold(ref: str, summary: dict[str, Any], error: str) -> None:
    """Leave the row as it is (RECEIVED or DEFERRED, still unsent) for a later pass."""
    summary["deferred"].append(ref)
    summary.setdefault("errors", []).append(f"{ref}:{error}")


def explicit_block_before_reservation(result: Mapping[str, Any]) -> bool:
    """Wei 10/29: only an explicit pre-reserve_intent block proves no broker order exists.

    The gateway and the relay mark those answers blocked_before_reservation=True. Anything
    else (timeout, transport error, partial or post-reservation answer, a missing or unknown
    code, an idempotency conflict) is uncertain and stays UNKNOWN for reconciliation.
    """
    reasons = " ".join([str(result.get("reason") or "")] + [str(r) for r in result.get("blocked_reasons") or []])
    return (str(result.get("status") or "") == "blocked"
            and result.get("blocked_before_reservation") is True
            and not result.get("submitted_orders") and not result.get("intent_id")
            and not result.get("broker_order_id")
            and "execution_idempotency_conflict" not in reasons
            and "execution_reservation_failed" not in reasons)


def _trial_pre_send_error(
    row: Mapping[str, Any],
    *,
    shares: int,
    price: float,
    today: str,
    account: _Account,
    repository: IntakeRepository,
    env: Mapping[str, str],
    trial_authorization_loader: Callable[[], Any] | None,
    now: datetime,
    read_control: Callable[[], dict[str, Any]] | None = None,
) -> tuple[str | None, str | None]:
    """SPEC 附錄：試單 Rules 2–4 & Wei 12/25–12/26 AQ: pure pre-send trial check with ZERO alert I/O.

    Returns ``(block_reason, degraded_sell_reason)``.
    """
    side = str(row["side"]).lower()
    ref = str(row["paper_order_ref"])
    fresh_control = read_control() if read_control is not None else {}
    if (
        fresh_control.get("status") == "live_submission_open"
        and fresh_control.get("authorization_kind") == "trial"
        and fresh_control.get("trial_phase") == "degraded_sell_only"
    ):
        degraded_reason = str(
            fresh_control.get("reason")
            or ("live_trial_disabled" if not is_trial_enabled(env) else "trial_authorization_read_failed")
        )
        if side == "sell":
            return None, degraded_reason
        return degraded_reason, None

    if not is_trial_enabled(env):
        return "live_trial_disabled", None

    try:
        trial_auth, _ = load_trial_authorization(
            env,
            loader=trial_authorization_loader,
            service="controller",
            now=now,
        )
    except TrialAuthorizationError as exc:
        return exc.reason, None
    window_err = check_trial_window(trial_auth, now=now, side=side)
    if window_err:
        return window_err, None
    if side != "buy":
        return None, None
    last_pause_dt = _time(fresh_control.get("last_pause_at"))
    try:
        prior_buys = repository.buy_rows_since(trial_auth["start_date"])
        cumulative_buy = 0.0
        for prior in prior_buys:
            if str(prior["paper_order_ref"]) == ref:
                continue
            if last_pause_dt is not None:
                prior_ts = _time(prior.get("updated_at")) or _time(prior.get("created_at"))
                if prior_ts is not None and prior_ts <= last_pause_dt:
                    continue
            prior_shares, prior_price = _row_order(prior)
            try:
                prior_marked = json.loads(prior.get("status_reason") or "{}")
                prior_unsent = max(0, int(prior_marked.get("unsent_shares") or 0)) if isinstance(prior_marked, Mapping) else 0
            except (TypeError, ValueError):
                prior_unsent = 0
            cumulative_buy += (prior_shares + prior_unsent) * prior_price
        held_symbols = {sym for sym, qty in account.held.items() if qty > 0}
        for sent in repository.sent_rows(today):
            if sent["side"] == "buy" and sent["status"] in {"RELAYED", "UNKNOWN"} and str(sent["paper_order_ref"]) != ref:
                held_symbols.add(str(sent["symbol"]))
        for pend in repository.pending():
            if pend["side"] == "buy" and pend["status"] == "UNKNOWN" and str(pend["paper_order_ref"]) != ref:
                held_symbols.add(str(pend["symbol"]))
    except Exception:
        return "trial_cumulative_buy_unreadable", None
    return (
        check_trial_buy_caps(
            trial_auth,
            symbol=str(row["symbol"]),
            order_notional_twd=shares * price,
            cumulative_buy_twd=cumulative_buy,
            held_symbols=held_symbols,
        ),
        None,
    )


def _send(row: Mapping[str, Any], *, market: LiveMarket, repository: IntakeRepository,
          relay: Callable[[Mapping[str, Any], str], Mapping[str, Any]], today: str, account: _Account,
          summary: dict[str, Any], hold_reason: Callable[[Mapping[str, Any]], str | None],
          reserved_split: Callable[..., tuple[float, dict[str, float], dict[str, float]]],
          fees: Mapping[str, Any] | None,
          read_control: Callable[[], dict[str, Any]],
          read_clock: Callable[[], datetime],
          read_symbol_ledger: Callable[..., dict[str, Any]],
          pre_broker_ledgers: Mapping[str, Mapping[str, Any]],
          ensure_alignment_checked: Callable[[], bool],
          alignment_state: Mapping[str, Any],
          record_unreadable_block: Callable[[Mapping[str, Any], Any], None],
          paper_orders: list[Mapping[str, Any]],
          emit: Callable[[str, Mapping[str, Any]], None],
          trial_mode: bool = False,
          env: Mapping[str, str] | None = None,
          trial_authorization_loader: Callable[[], Any] | None = None,
          dispatch_degraded_alert: Callable[..., None] | None = None) -> None:
    ref, expected, symbol = row["paper_order_ref"], row["status"], str(row["symbol"])
    conversion = json.loads(row["conversion_json"])
    converted = shares = int(row["live_shares"])
    key = IDEMPOTENCY_PREFIX + ref

    # CR r4 F6: right before sending ANY buy (including one held during a prior ledger mismatch),
    # re-check whether Paper already committed a subsequent sell for this symbol; if so, skip it!
    if row["side"] == "buy" and _buy_superseded_by_paper_sell(ref, symbol, paper_orders, repository):
        repository.transition(
            ref, expected=expected, status="SKIPPED",
            reason=_reason(reason="paper_buy_superseded_before_send"),
        )
        stored_limit = conversion.get("limit_price")
        if _positive(stored_limit) is not None:
            account.cash_left += buy_cash_required(converted, float(stored_limit), fees) or 0.0
        emit("live_intake_paper_buy_superseded", {
            "paper_order_ref": ref,
            "symbol": symbol,
            "reason": "paper_buy_superseded_before_send",
        })
        return

    try:
        account.load()
        if expected == "DEFERRED":
            raw_price = market.deferred_sell_price(symbol)
            price = round_tw_tick_price(float(raw_price), side="sell") if _positive(raw_price) is not None else None
        else:
            stored_limit = conversion.get("limit_price")
            if _positive(stored_limit) is not None:
                price = float(stored_limit)
            else:
                price = round_tw_tick_price(float(conversion["inputs"]["paper_price"]), side=str(row["side"]))
    except Exception as exc:
        err_reason = f"revalidation_failed:{type(exc).__name__}"
        if row["side"] == "sell":
            _emit_sell_alert(repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today, row, shares, err_reason)
        return _hold(ref, summary, err_reason)
    buys_aligned = ensure_alignment_checked()
    if row["side"] == "buy":
        if not buys_aligned:
            return _hold(ref, summary, str(alignment_state.get("block_reason") or "broker_ledger_position_mismatch"))
        if account.nav is None:
            return _hold(ref, summary, "live_nav_unavailable")
        other_cash, _, _ = reserved_split(before=row)
    if row["side"] == "sell":
        try:
            ledger = read_symbol_ledger(symbol, exclude_key=key)
        except Exception as exc:
            reason_text = f"system_ledger_unavailable:{type(exc).__name__}"
            alignment_state["ledger_unavailable_alerted"] = True
            _emit_sell_alert(
                repository, emit, "sell_ledger_unavailable", SELL_LEDGER_UNAVAILABLE_ALERT,
                today, row, shares, reason_text,
            )
            return _hold(ref, summary, reason_text)
        _, other_unsent_shares, other_in_flight_shares = reserved_split(
            before=row, symbol_hint=symbol, symbol_ledger=ledger,
        )
        broker_held = account.held.get(symbol, 0)
        if expected == "DEFERRED" and broker_held <= 0:
            if _has_in_flight_buy(symbol, ledger, repository):
                return _hold(ref, summary, "exit_waits_for_open_buy")
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted
            _block(repository, row, summary, reason="deferred_nothing_to_sell", held=0)
            _emit_sell_alert(repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today, row, converted,
                             "deferred_nothing_to_sell", held=0)
            return
        pre_ledger = pre_broker_ledgers.get(symbol) or {}
        has_buy = bool(ledger.get("has_system_buy") or pre_ledger.get("has_system_buy"))
        if not has_buy:
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted
            _block(repository, row, summary, reason="system_never_bought_symbol", held=0)
            _emit_sell_alert(repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today, row, converted,
                             "system_never_bought_symbol", held=0)
            return
        # CR r4 F5: use max(pre-broker ledger open sells, fresh ledger open sells) so any fill
        # between ledger read and broker holdings read errs strictly conservatively (never oversells).
        pre_open = int(pre_ledger.get("open_sell_shares") or 0)
        # Exclude our own key if present in pre_broker_ledgers open_legs:
        if key and pre_ledger.get("open_legs"):
            pre_open = sum(
                int(l.get("remaining_shares") or 0)
                for l in pre_ledger.get("open_legs") or []
                if l.get("side") == "sell"
                and str(l.get("idempotency_key") or "") != key
                and not (today and str(l.get("trade_date") or "") and str(l.get("trade_date") or "") < today)
            )
        # Broker holdings are one snapshot per pass: shares an earlier sell filled AFTER that
        # snapshot are still inside broker_held, so they must be deducted too.
        fresh_filled = int(ledger.get("filled_sell_shares") or 0)
        pre_filled = int(pre_ledger.get("filled_sell_shares") or 0) if pre_broker_ledgers else fresh_filled
        fresh_open = int(ledger.get("open_sell_shares") or 0) + max(0, fresh_filled - pre_filled)
        open_sells = _effective_open_sell_shares(
            other_unsent_shares.get(symbol, 0),
            other_in_flight_shares.get(symbol, 0),
            max(pre_open, fresh_open),
        )
        free = 0 if math.isinf(open_sells) else max(0, broker_held - int(open_sells))
        # Wei 3c + 12/26 AQ: a released exit caps at broker actual holdings minus open sells.
        is_same_day_child = (
            REMAINDER_MARK in ref or SAME_DAY_RETRY_MARK in ref or BUY_FILL_SELL_MARK in ref
        )
        is_trim_retry = _is_trim_retry(row)
        shares = (
            free
            if expected == "DEFERRED" and conversion.get("paper_flattened") and not is_same_day_child
            else min(shares, free)
        )
        if is_trim_retry:
            # Wei 12/26 night AQ Rule 2: never sell more than remaining trim, broker holdings, or system-bought shares.
            sys_cap = max(0, int(ledger.get("ledger_shares") or 0) - max(pre_open, fresh_open))
            shares = min(shares, sys_cap)
            if shares <= 0:
                account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted
                _block(repository, row, summary, reason="partial_trim_retry_zero_sellable_shares", held=broker_held)
                _emit_sell_alert(
                    repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                    today, row, converted, "partial_trim_retry_zero_sellable_shares",
                    held=broker_held, system_bought_shares=sys_cap,
                )
                return
        if shares <= 0:
            return _hold(ref, summary, "exit_waits_for_open_sells")
    elif _positive(price) is None:
        return _hold(ref, summary, "deferred_quote_unavailable")
    elif account.spendable - other_cash < (buy_cash_required(shares, price, fees) or math.inf):
        return _hold(ref, summary, "cash_committed_elsewhere")
    if _positive(price) is None:
        # CR r3 F5(3): missing quote on a deferred sell must emit an immediate daily-once alert.
        if row["side"] == "sell":
            _emit_sell_alert(
                repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today, row, shares,
                "deferred_quote_unavailable",
            )
            if _is_trim_retry(row):
                _emit_sell_alert(
                    repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                    today, row, shares, "deferred_quote_unavailable",
                )
        return _hold(ref, summary, "deferred_quote_unavailable")
    pending_degraded_reason: str | None = None
    if trial_mode:
        trial_err, pending_degraded_reason = _trial_pre_send_error(
            row,
            shares=shares,
            price=price,
            today=today,
            account=account,
            repository=repository,
            env=env or {},
            trial_authorization_loader=trial_authorization_loader,
            now=read_clock(),
            read_control=read_control,
        )
        if trial_err is not None:
            if row["side"] == "buy":
                return _block(repository, row, summary, reason=trial_err)
            _emit_once(
                repository,
                emit,
                f"{SELL_UNSENT_ALERT}:{trial_err}",
                SELL_UNSENT_ALERT,
                today,
                trial_err,
                {"day": today, "paper_order_ref": ref, "symbol": symbol, "shares": shares},
            )
            return _hold(ref, summary, trial_err)

    # Latency optimization (Card #162 11:42 TW): check submission control & session BEFORE signing
    # the 5s packet so a slow control read never burns post-sign packet TTL!
    waiting = hold_reason(row)
    if waiting == "paused":
        return _block(repository, row, summary, reason="live_paused_before_send")
    if waiting:
        if row["side"] == "sell" and unreadable_control_reason(waiting) is None and waiting != "outside_continuous_session_at_send":
            _emit_once(
                repository,
                emit,
                f"{SELL_UNSENT_ALERT}:{waiting}",
                SELL_UNSENT_ALERT,
                today,
                waiting,
                {"day": today, "paper_order_ref": ref, "symbol": symbol, "shares": shares},
            )
        return _hold(ref, summary, f"held:{waiting}")
    order = {"id": int(ref.split(":")[1]), "symbol": symbol, "side": row["side"]}
    intent = {**live_intent(order, shares, price), "tradeDate": today, "paperOrderRef": ref}
    # Card #162 11:42 TW: bounded 1 immediate re-sign in the same pass when a sell packet expires unsent.
    max_attempts = 2 if row["side"] == "sell" else 1
    current_expected = expected
    result: dict[str, Any] = {}
    outcome = ""
    paper_fill_dt = _time(conversion.get("paper_order_time_tw")) if conversion.get("paper_order_time_tw") else None
    paper_price_val = _positive((conversion.get("inputs") or {}).get("paper_price"))
    for attempt_idx in range(max_attempts):
        try:
            packet, signature = market.signed_packet(intent, key, today)
        except Exception as exc:  # nothing sent: a later pass retries; an exit not sent today rolls to DEFERRED
            detail = str(exc).strip()[:200]
            if row["side"] == "sell":
                alert_reason = (
                    f"packet_unavailable:{type(exc).__name__}:{detail}"
                    if detail and detail != type(exc).__name__
                    else f"packet_unavailable:{type(exc).__name__}"
                )
                _emit_sell_alert(repository, emit, "sell_unsent", SELL_UNSENT_ALERT, today, row, shares, alert_reason)
                if _is_trim_retry(row):
                    _emit_sell_alert(
                        repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                        today, row, shares, alert_reason,
                    )
            return _hold(ref, summary, f"packet_unavailable:{type(exc).__name__}")
        signed_mono = time.monotonic()
        # Verify remaining TTL immediately after signing (zero extra D1 reads post-sign!).
        remaining_ttl = _remaining_packet_ttl_seconds(packet, read_clock())
        if remaining_ttl is None or remaining_ttl < MIN_PACKET_TTL_MARGIN_SECONDS:
            if row["side"] == "sell":
                _emit_sell_alert(
                    repository, emit, "sell_packet_expired", SELL_PACKET_EXPIRED_ALERT,
                    today, row, shares, "packet_ttl_insufficient_before_relay",
                )
                if attempt_idx + 1 < max_attempts and hold_reason(row) is None:
                    continue
            return _hold(ref, summary, "packet_ttl_insufficient_before_relay")
        # Mark UNKNOWN before the call: from here on this order can only be reconciled. The
        # attempt nonce makes the marker unique, so two overlapping passes cannot both claim it.
        # Card #964 W2: record paper-fill-time, live-submit-time, lag_seconds, and price_diff per order.
        submit_moment = read_clock().astimezone(TW)
        timing_fields = compute_order_telemetry(
            paper_fill_dt=paper_fill_dt,
            submit_moment=submit_moment,
            paper_price=paper_price_val,
            live_limit_price=float(price),
        )
        marked = _reason(reason="relay_in_flight", packet_expires_at=packet.get("expires_at"), shares=shares,
                         limit_price=price, attempt=uuid.uuid4().hex, **timing_fields)
        if not repository.transition(ref, expected=current_expected, status="UNKNOWN", reason=marked,
                                     idempotency_key=key, sent_on=today):
            summary["unknown"].append(ref)
            return
        # CR r2 F2(4): ZERO D1/network alert work between signing and relay!
        try:
            result = dict(relay(packet, signature))
        except Exception as exc:
            result = {"status": "unknown", "reason": f"relay_exception:{type(exc).__name__}"}
        sign_to_submit_ms = round(max(0.0, (time.monotonic() - signed_mono) * 1000.0), 2)
        outcome = str(result.get("status") or "").lower()
        latency_entry = {
            "paper_order_ref": ref,
            "symbol": symbol,
            "side": str(row["side"]),
            "outcome": outcome,
            "sign_to_submit_ms": sign_to_submit_ms,
        }
        summary.setdefault("submit_latencies", []).append(latency_entry)
        _LOG.info("live_intake_order_submitted %s", _canonical(latency_entry))

        if outcome in {"submitted", "partial", "idempotent_replay"}:
            submitted_shares = shares
            unsent_shares = 0
            if outcome == "partial":
                submitted_shares, unsent_shares = _partial_unsent_shares(result, shares)
            if row["side"] == "sell":  # swap the reservation for the shares actually sent
                account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - submitted_shares
            repository.transition(
                ref, expected="UNKNOWN", status="RELAYED",
                reason=_reason(
                    reason=f"gateway_{outcome}", shares=submitted_shares,
                    unsent_shares=unsent_shares if unsent_shares > 0 else None,
                    limit_price=price, sign_to_submit_ms=sign_to_submit_ms, **timing_fields,
                ),
            )
            summary["relayed"].append(ref)
            # CR r4 F1(3): when a multi-leg sell partially submitted, queue remaining unsent
            # shares for SAME-DAY retry under a NEW idempotency key AND emit an alert naming
            # the exact remaining_shares!
            if outcome == "partial" and unsent_shares > 0 and row["side"] == "sell":
                rem_detail = (
                    ",".join(_extract_block_reason_tokens(result))[:200]
                    or str(result.get("reason") or "partial_leg_unsent")[:200]
                )
                fresh_control = read_control()
                paused = paused_since_marked(repository, ref, fresh_control)
                queued_rem_ref: str | None = None
                if paused is False and _count_child_refs(repository, symbol, ref, REMAINDER_MARK, today) < MAX_SAME_DAY_SELL_RETRIES:
                    rem_ref = _next_child_ref(repository, ref, REMAINDER_MARK)
                    rem_conv = {
                        "schema_version": SCHEMA_VERSION,
                        "kind": "partial_leg_remainder_same_day_retry",
                        "paper_flattened": bool(conversion.get("paper_flattened")),
                        **_trim_retry_fields(conversion),
                        "source_ref": ref,
                        "remaining_shares": unsent_shares,
                        "inputs": {
                            "paper_price": conversion["inputs"]["paper_price"],
                            "live_position_shares": unsent_shares,
                        },
                        "limit_price": price,
                        "observation_sha256": (account.observation or {}).get("sha256"),
                    }
                    try:
                        repository.insert({
                            "paper_order_ref": rem_ref,
                            "trade_date": today,
                            "symbol": symbol,
                            "side": "sell",
                            "paper_shares": int(row["paper_shares"]),
                            "live_shares": unsent_shares,
                            "idempotency_key": None,
                            "conversion_json": _canonical(rem_conv),
                            "conversion_sha256": _sha(rem_conv),
                            "status": "DEFERRED",
                            "status_reason": _reason(
                                reason="partial_leg_remainder_same_day_retry",
                                same_day_retry=True,
                                remaining_shares=unsent_shares,
                                source_ref=ref,
                                detail=rem_detail,
                            ),
                            "sent_on": today,
                        })
                        queued_rem_ref = rem_ref
                        account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) - unsent_shares
                        summary["recorded"].append(rem_ref)
                        summary["deferred"].append(rem_ref)
                    except Exception as exc:
                        rem_detail = f"{rem_detail};remainder_insert_failed:{type(exc).__name__}"[:200]
                _emit_sell_alert(
                    repository, emit, "sell_partial_remainder", SELL_PARTIAL_REMAINDER_ALERT,
                    today, row, unsent_shares, rem_detail,
                    submitted_shares=submitted_shares,
                    remaining_shares=unsent_shares,
                    remainder_ref=queued_rem_ref,
                )
            break
        elif explicit_block_before_reservation(result):
            detail = str(result.get("reason") or "")[:200]
            fresh_control = read_control() if row["side"] == "sell" else {}
            paused = paused_since_marked(repository, ref, fresh_control) if row["side"] == "sell" else True
            if paused is None:  # cannot tell whether a pause came first: reconcile only
                if row["side"] == "sell":
                    account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                summary["unknown"].append(ref)
                break
            elif paused is False:
                # No broker order exists.
                # Card #162 11:42 TW & CR r3 F4: expired packet OR transient read failure retries SAME DAY
                # (NOT next trading day!).
                if is_expired_packet_block(result):
                    repository.transition(
                        ref, expected="UNKNOWN", status="DEFERRED",
                        reason=_reason(
                            reason="gateway_blocked_exit_same_day_retry", detail=detail,
                            same_day_retry=True, sign_to_submit_ms=sign_to_submit_ms,
                        ),
                    )
                    _emit_sell_alert(
                        repository, emit, "sell_packet_expired", SELL_PACKET_EXPIRED_ALERT,
                        today, row, shares, detail or "execution_packet_expired",
                    )
                    if attempt_idx + 1 < max_attempts and hold_reason(row) is None:
                        current_expected = "DEFERRED"
                        continue  # bounded 1 immediate re-sign in same pass
                    summary["deferred"].append(ref)
                    break
                elif is_transient_pre_reserve_block(result):
                    repository.transition(
                        ref, expected="UNKNOWN", status="DEFERRED",
                        reason=_reason(
                            reason="gateway_blocked_exit_same_day_retry", detail=detail,
                            same_day_retry=True, sign_to_submit_ms=sign_to_submit_ms,
                        ),
                    )
                    summary["deferred"].append(ref)
                    record_unreadable_block(row, detail)
                    _emit_sell_alert(
                        repository, emit, "sell_transient_retry", SELL_TRANSIENT_RETRY_ALERT,
                        today, row, shares, detail or "transient_pre_reserve_block",
                    )
                    break
                else:
                    if _is_trim_retry(row):
                        # Wei 12/26 night AQ Rule 1 + 5(b): trim retry blocked by gateway policy stops (no Day 3 retry) + alerts.
                        account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                        repository.transition(
                            ref, expected="UNKNOWN", status="BLOCKED",
                            reason=_reason(
                                reason="partial_trim_retry_gateway_blocked", detail=detail,
                                shares=shares, limit_price=price, sign_to_submit_ms=sign_to_submit_ms,
                            ),
                        )
                        summary["blocked"].append(ref)
                        _emit_sell_alert(
                            repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                            today, row, shares, detail or "partial_trim_retry_gateway_blocked",
                        )
                        break
                    # Genuine policy/risk pre-reserve block: defer to next trading day (Wei 3c) AND alert.
                    repository.transition(
                        ref, expected="UNKNOWN", status="DEFERRED",
                        reason=_reason(
                            reason="gateway_blocked_exit_deferred", detail=detail,
                            sign_to_submit_ms=sign_to_submit_ms,
                        ),
                    )
                    summary["deferred"].append(ref)
                    _emit_sell_alert(
                        repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today, row, shares,
                        detail or "gateway_blocked_exit_deferred",
                    )
                    break
            else:
                if row["side"] == "sell":
                    account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                repository.transition(
                    ref, expected="UNKNOWN", status="BLOCKED",
                    reason=_reason(
                        reason="gateway_blocked", detail=detail, shares=shares,
                        limit_price=price, sign_to_submit_ms=sign_to_submit_ms,
                    ),
                )
                summary["blocked"].append(ref)
                if row["side"] == "sell" and fresh_control.get("durable_pause") is not True:
                    human_paused = paused_before_send(row, fresh_control) is True
                    if not human_paused:
                        _emit_sell_alert(repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today, row, shares,
                                         detail or "gateway_blocked")
                        if _is_trim_retry(row):
                            _emit_sell_alert(
                                repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                                today, row, shares, detail or "gateway_blocked",
                            )
                break
        else:
            # CR r4 F1(2): post-reserve block where EVERY leg is REJECTED, NO broker_order_id,
            # filled_shares == 0, and reason is packet expiry or transient read failure ->
            # retry SAME DAY with a NEW idempotency key (new child row; old key never reused) + alert!
            pr_retryable, pr_detail, pr_expired = is_post_reserve_all_rejected_retryable(result)
            if pr_retryable and row["side"] == "sell":
                fresh_control = read_control()
                paused = paused_since_marked(repository, ref, fresh_control)
                if paused is True:
                    account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                    repository.transition(
                        ref, expected="UNKNOWN", status="BLOCKED",
                        reason=_reason(
                            reason="live_paused_before_send", detail=pr_detail, shares=shares,
                            limit_price=price, sign_to_submit_ms=sign_to_submit_ms,
                        ),
                    )
                    summary["blocked"].append(ref)
                    break
                if paused is None:
                    # Control temporarily unreadable right after post-reserve block: stay UNKNOWN
                    # and emit alert; next pass _reconcile sees all-REJECTED retryable legs and
                    # queues the same-day retry with a new key once control recovers!
                    account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                    summary["unknown"].append(ref)
                    record_unreadable_block(row, pr_detail)
                    _emit_sell_alert(
                        repository, emit,
                        "sell_packet_expired" if pr_expired else "sell_transient_retry",
                        SELL_PACKET_EXPIRED_ALERT if pr_expired else SELL_TRANSIENT_RETRY_ALERT,
                        today, row, shares, pr_detail or "post_reserve_rejected_retry_pending",
                    )
                    break
                if _count_child_refs(repository, symbol, ref, SAME_DAY_RETRY_MARK, today) < MAX_SAME_DAY_SELL_RETRIES:
                    sdr_ref = _next_child_ref(repository, ref, SAME_DAY_RETRY_MARK)
                    sdr_conv = {
                        "schema_version": SCHEMA_VERSION,
                        "kind": "post_reserve_rejected_same_day_retry",
                        "paper_flattened": bool(conversion.get("paper_flattened")),
                        **_trim_retry_fields(conversion),
                        "source_ref": ref,
                        "retry_cause": pr_detail,
                        "inputs": {
                            "paper_price": conversion["inputs"]["paper_price"],
                            "live_position_shares": shares,
                        },
                        "limit_price": price,
                        "observation_sha256": (account.observation or {}).get("sha256"),
                    }
                    try:
                        repository.insert({
                            "paper_order_ref": sdr_ref,
                            "trade_date": today,
                            "symbol": symbol,
                            "side": "sell",
                            "paper_shares": int(row["paper_shares"]),
                            "live_shares": shares,
                            "idempotency_key": None,
                            "conversion_json": _canonical(sdr_conv),
                            "conversion_sha256": _sha(sdr_conv),
                            "status": "DEFERRED",
                            "status_reason": _reason(
                                reason="post_reserve_rejected_same_day_retry",
                                same_day_retry=True,
                                detail=pr_detail,
                                source_ref=ref,
                                sign_to_submit_ms=sign_to_submit_ms,
                            ),
                            "sent_on": today,
                        })
                        repository.transition(
                            ref, expected="UNKNOWN", status="BLOCKED",
                            reason=_reason(
                                reason="post_reserve_rejected_retry_queued",
                                retry_ref=sdr_ref, detail=pr_detail, shares=shares,
                                limit_price=price, sign_to_submit_ms=sign_to_submit_ms,
                            ),
                        )
                        account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
                        summary["blocked"].append(ref)
                        summary["recorded"].append(sdr_ref)
                        summary["deferred"].append(sdr_ref)
                        record_unreadable_block(row, pr_detail)
                        _emit_sell_alert(
                            repository, emit,
                            "sell_packet_expired" if pr_expired else "sell_transient_retry",
                            SELL_PACKET_EXPIRED_ALERT if pr_expired else SELL_TRANSIENT_RETRY_ALERT,
                            today, row, shares, pr_detail or "post_reserve_rejected_same_day_retry",
                            retry_ref=sdr_ref,
                        )
                        break
                    except Exception:
                        pass
            if row["side"] == "sell":
                account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + converted - shares
            summary["unknown"].append(ref)  # stays UNKNOWN until reconciliation settles it
            break

    # CR r2 F1 + CR r3 S1: emit degraded sell-only alert strictly AFTER relay finishes (whether submit
    # succeeded or failed, AND also when gateway blocks a buy/sell with a degraded reason such as a
    # gateway-only release SHA mismatch so a buy-only day never goes silent).
    gateway_degraded: str | None = None
    if trial_mode and outcome == "blocked":
        degraded_candidates: list[str] = []
        raw_block_reason = str(result.get("reason") or "").strip()
        if raw_block_reason:
            degraded_candidates.append(raw_block_reason)
            if raw_block_reason.startswith("live_submission_paused:"):
                degraded_candidates.append(raw_block_reason.split(":", 1)[1].strip())
        raw_blocked_reasons = result.get("blocked_reasons")
        if isinstance(raw_blocked_reasons, (list, tuple)):
            for item in raw_blocked_reasons:
                text = str(item or "").strip()
                if text:
                    degraded_candidates.append(text)
                    if text.startswith("live_submission_paused:"):
                        degraded_candidates.append(text.split(":", 1)[1].strip())
        for candidate in degraded_candidates:
            if candidate in DEGRADED_SELL_ONLY_REASONS:
                gateway_degraded = candidate
                break

    effective_degraded = (
        pending_degraded_reason
        or (str(result.get("trial_degraded_alert") or "").strip() or None)
        or gateway_degraded
    )
    if effective_degraded is not None and dispatch_degraded_alert is not None:
        dispatch_degraded_alert(
            effective_degraded,
            side=str(row["side"]),
            order_key=key,
            detail={"paper_order_ref": ref, "symbol": symbol},
            already_attempted=result.get("trial_degraded_alert_attempted") is True,
        )
    # CR r2 F2(4): emit :retry alert AFTER relay so alert I/O never burns packet TTL.
    if row["side"] == "sell" and RETRY_MARK in ref:
        resubmit_reason = str(
            conversion.get("absence_cause") or "reconciled_no_broker_order_after_expiry_resubmit"
        )
        _emit_sell_alert(
            repository, emit, "sell_resubmit", SELL_RESUBMIT_ALERT, today, row, shares,
            resubmit_reason, source_ref=conversion.get("source_ref"),
        )


def _reconcile(row: Mapping[str, Any], repository: IntakeRepository, status: Callable[[str], Mapping[str, Any]],
               now: datetime, summary: dict[str, Any], *, account: _Account,
               control: Mapping[str, Any], today: str,
               emit: Callable[[str, Mapping[str, Any]], None],
               read_symbol_ledger: Callable[..., dict[str, Any]]) -> None:
    ref, key = row["paper_order_ref"], row.get("idempotency_key")
    symbol, side = str(row["symbol"]), str(row["side"])
    try:
        marked = json.loads(row.get("status_reason") or "{}")
        expires = datetime.fromisoformat(str(marked.get("packet_expires_at")))
    except (TypeError, ValueError):
        marked, expires = {}, None
    shares = int(marked.get("shares") or row["live_shares"])
    if not key:
        summary["unknown"].append(ref)
        if side == "sell" and expires is not None and expires.tzinfo is not None \
                and now > expires + timedelta(seconds=CLOCK_SKEW_SECONDS):
            _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                             shares, "idempotency_key_missing")
        return
    try:
        lifecycle = dict(status(key))
    except Exception:
        lifecycle = {"status": "unknown", "reason": "status_read_failed"}
    expired = (expires is not None and expires.tzinfo is not None
               and now > expires + timedelta(seconds=CLOCK_SKEW_SECONDS))
    legs = lifecycle.get("legs")
    reserved = str(lifecycle.get("status") or "") == "ok" and isinstance(legs, list)
    legs_well_formed = reserved and all(isinstance(leg, Mapping) for leg in legs)
    statuses = {"RESERVED" if leg_never_submitted(leg) else str(leg.get("status")) for leg in legs} if legs_well_formed else set()
    keep = {
        key: marked.get(key)
        for key in (
            "shares", "limit_price", "paper_fill_time", "live_submit_time",
            "lag_seconds", "paper_price", "price_diff", "price_diff_bps",
        )
        if marked.get(key) is not None
    }
    # CR r2 F1: ANY leg with broker_order_id or filled_shares > 0 (or active/terminal broker state)
    # reached the broker -> MUST settle RELAYED and NEVER schedule :retry.
    broker_reached = legs_well_formed and any(leg_reached_broker(leg) for leg in legs)
    # CR r2 F4: half-reserved gateway intent (intent row exists, 0 legs written) treated as absent after expiry.
    half_reserved_zero_legs = legs_well_formed and len(legs) == 0
    broker_confirmed_absent = (
        not broker_reached
        and (
            (legs_well_formed and (half_reserved_zero_legs or statuses <= {"REJECTED", "RESERVED"}))
            or is_intent_not_found_404(lifecycle)
        )
    )
    post_reserve_retryable, pr_detail, pr_expired = (
        _legs_all_rejected_retryable(legs) if (legs_well_formed and not broker_reached) else (False, "", False)
    )
    if post_reserve_retryable and side == "sell" \
            and _count_child_refs(repository, symbol, ref, SAME_DAY_RETRY_MARK, today) >= MAX_SAME_DAY_SELL_RETRIES:
        # Same-day retries used up: carry the exit to the next trading day (:retry below), never drop it.
        post_reserve_retryable = False
        _emit_sell_alert(repository, emit, "sell_deferred", SELL_DEFERRED_ALERT, today, row, shares,
                         f"same_day_retry_cap_reached:{pr_detail}"[:200])
    if broker_reached:
        # CR r4 F1(3): if reconciled lifecycle shows partial submit (some legs reached broker,
        # other legs REJECTED with no broker_order_id and 0 fills), record exact submitted shares
        # and queue remaining unsent shares for same-day retry + alert!
        unsent_legs = [
            l for l in legs
            if str(l.get("status") or "").upper() == "REJECTED" and not leg_reached_broker(l)
        ] if legs_well_formed else []
        unsent_shares = sum(max(0, int(l.get("requested_shares") or 0)) for l in unsent_legs)
        submitted_shares = max(0, shares - unsent_shares) if unsent_shares > 0 else shares
        keep_relayed = {**keep, "shares": submitted_shares}
        if unsent_shares > 0:
            keep_relayed["unsent_shares"] = unsent_shares
        repository.transition(ref, expected="UNKNOWN", status="RELAYED",
                              reason=_reason(reason="reconciled_from_gateway_lifecycle", **keep_relayed))
        summary["relayed"].append(ref)
        if side == "sell" and unsent_shares > 0:
            paused = paused_since_marked(repository, ref, control)
            queued_rem_ref: str | None = None
            rem_detail = (
                ",".join(str(l.get("last_error") or "") for l in unsent_legs if l.get("last_error"))[:200]
                or "reconciled_partial_leg_unsent"
            )
            if paused is False and _count_child_refs(repository, symbol, ref, REMAINDER_MARK, today) < MAX_SAME_DAY_SELL_RETRIES:
                rem_ref = _next_child_ref(repository, ref, REMAINDER_MARK)
                source = json.loads(row["conversion_json"])
                same_day = str(row.get("sent_on") or row["trade_date"]) == today
                rem_conv = {
                    "schema_version": SCHEMA_VERSION,
                    "kind": "partial_leg_remainder_same_day_retry",
                    "paper_flattened": bool(source.get("paper_flattened")),
                    **_trim_retry_fields(source),
                    "source_ref": ref,
                    "remaining_shares": unsent_shares,
                    "inputs": {"paper_price": source["inputs"]["paper_price"], "live_position_shares": unsent_shares},
                    "limit_price": source.get("limit_price"),
                    "observation_sha256": (account.observation or {}).get("sha256"),
                }
                try:
                    repository.insert({
                        "paper_order_ref": rem_ref,
                        "trade_date": today if same_day else str(row.get("sent_on") or row["trade_date"]),
                        "symbol": symbol,
                        "side": "sell",
                        "paper_shares": int(row["paper_shares"]),
                        "live_shares": unsent_shares,
                        "idempotency_key": None,
                        "conversion_json": _canonical(rem_conv),
                        "conversion_sha256": _sha(rem_conv),
                        "status": "DEFERRED",
                        "status_reason": _reason(
                            reason="partial_leg_remainder_same_day_retry",
                            same_day_retry=same_day,
                            remaining_shares=unsent_shares,
                            source_ref=ref,
                            detail=rem_detail,
                        ),
                        "sent_on": today if same_day else None,
                    })
                    queued_rem_ref = rem_ref
                    summary["recorded"].append(rem_ref)
                    summary["deferred"].append(rem_ref)
                except Exception as exc:
                    rem_detail = f"{rem_detail};remainder_insert_failed:{type(exc).__name__}"[:200]
            _emit_sell_alert(
                repository, emit, "sell_partial_remainder", SELL_PARTIAL_REMAINDER_ALERT,
                today, row, unsent_shares, rem_detail,
                submitted_shares=submitted_shares,
                remaining_shares=unsent_shares,
                remainder_ref=queued_rem_ref,
            )
        return
    if (expired and broker_confirmed_absent) or (side == "sell" and post_reserve_retryable):
        if side != "sell":
            # The gateway checks packet expiry before every leg: after expiry, no reached leg means no order.
            repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                                  reason=_reason(reason="reconciled_no_broker_order_after_expiry", **keep))
            summary["blocked"].append(ref)
            return
        # Wei 12/25 AQ #1 + 12/26 AQ + CR r4 F1(2):
        # - Post-reserve all-REJECTED due to packet expiry / transient read failure -> SAME-DAY retry
        #   with a NEW idempotency key + alert!
        # - Genuine UNKNOWN timeout/disconnect confirmed absent after expiry -> next-day :retry (once).
        paused = paused_since_marked(repository, ref, control)
        if paused is True:
            repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                                  reason=_reason(reason="live_paused_before_send", control=control.get("reason"),
                                                 **keep))
            if account.observation is not None:
                account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares
            summary["blocked"].append(ref)
            return
        if paused is None:
            summary["unknown"].append(ref)
            _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                             shares, "live_submission_control_unavailable")
            return
        try:
            account.load()
        except Exception as exc:
            summary["unknown"].append(ref)
            _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                             shares, f"live_account_unavailable:{type(exc).__name__}")
            return
        try:
            ledger = read_symbol_ledger(symbol, exclude_key=str(key))
        except Exception as exc:
            summary["unknown"].append(ref)
            _emit_sell_alert(repository, emit, "sell_ledger_unavailable", SELL_LEDGER_UNAVAILABLE_ALERT, today, row,
                             shares, f"system_ledger_unavailable:{type(exc).__name__}")
            return
        broker_held = account.held.get(symbol, 0)
        if not ledger.get("has_system_buy"):
            held = 0
        else:
            held = max(0, broker_held - int(ledger.get("open_sell_shares") or 0))
        if held <= 0:
            repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                                  reason=_reason(reason="reconciled_no_broker_order_after_expiry_no_shares",
                                                 held=held, **keep))
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares
            summary["blocked"].append(ref)
            _emit_sell_alert(repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today, row, shares,
                             "reconciled_no_broker_order_after_expiry_no_shares", held=held)
            return
        if post_reserve_retryable:
            source = json.loads(row["conversion_json"])
            sdr_ref = _next_child_ref(repository, ref, SAME_DAY_RETRY_MARK)
            retry_shares = held if source.get("paper_flattened") else min(shares, held)
            same_day = str(row.get("sent_on") or row["trade_date"]) == today
            sdr_conv = {
                "schema_version": SCHEMA_VERSION,
                "kind": "post_reserve_rejected_same_day_retry",
                "paper_flattened": bool(source.get("paper_flattened")),
                **_trim_retry_fields(source),
                "source_ref": ref,
                "retry_cause": pr_detail,
                "inputs": {"paper_price": source["inputs"]["paper_price"], "live_position_shares": retry_shares},
                "limit_price": source.get("limit_price"),
                "observation_sha256": (account.observation or {}).get("sha256"),
            }
            try:
                repository.insert({
                    "paper_order_ref": sdr_ref,
                    "trade_date": today if same_day else str(row.get("sent_on") or row["trade_date"]),
                    "symbol": symbol,
                    "side": "sell",
                    "paper_shares": int(row["paper_shares"]),
                    "live_shares": retry_shares,
                    "idempotency_key": None,
                    "conversion_json": _canonical(sdr_conv),
                    "conversion_sha256": _sha(sdr_conv),
                    "status": "DEFERRED",
                    "status_reason": _reason(
                        reason="reconciled_post_reserve_rejected_same_day_retry",
                        same_day_retry=same_day,
                        detail=pr_detail,
                        source_ref=ref,
                    ),
                    "sent_on": today if same_day else None,
                })
                summary["recorded"].append(sdr_ref)
            except Exception as exc:
                summary["unknown"].append(ref)
                _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                                 shares, f"sell_retry_insert_failed:{type(exc).__name__}")
                return
            repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                                  reason=_reason(reason="post_reserve_rejected_retry_queued",
                                                 retry_ref=sdr_ref, detail=pr_detail, **keep))
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares - retry_shares
            summary["blocked"].append(ref)
            _emit_sell_alert(
                repository, emit,
                "sell_packet_expired" if pr_expired else "sell_transient_retry",
                SELL_PACKET_EXPIRED_ALERT if pr_expired else SELL_TRANSIENT_RETRY_ALERT,
                today, row, retry_shares, pr_detail or "post_reserve_rejected_same_day_retry",
                retry_ref=sdr_ref,
            )
            return
        absence_reason = (
            "gateway_intent_reserved_without_legs_after_expiry"
            if half_reserved_zero_legs
            else "reconciled_no_broker_order_after_expiry"
        )
        if RETRY_MARK in ref or _is_trim_retry(row):
            # At most one retry per sell order (and never a 3rd day for partial-trim retry): settle BLOCKED and alert.
            block_reason = (
                "partial_trim_retry_window_expired" if _is_trim_retry(row) else absence_reason
            )
            repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                                  reason=_reason(reason=block_reason, **keep))
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares
            summary["blocked"].append(ref)
            _emit_sell_alert(repository, emit, "sell_blocked", SELL_BLOCKED_ALERT, today, row, shares,
                             block_reason, held=held)
            if _is_trim_retry(row):
                _emit_sell_alert(repository, emit, "sell_trim_retry_failed", SELL_TRIM_RETRY_FAILED_ALERT,
                                 today, row, shares, block_reason, held=held)
            return
        source = json.loads(row["conversion_json"])
        retry_ref = f"{ref}{RETRY_MARK}"
        retry_shares = held if source.get("paper_flattened") else min(shares, held)
        retry_trade_date = str(row.get("sent_on") or row["trade_date"])
        retry_reason = (
            "gateway_intent_reserved_without_legs_after_expiry_retry"
            if half_reserved_zero_legs
            else "reconciled_no_broker_order_after_expiry_retry"
        )
        retry_conversion = {
            "schema_version": SCHEMA_VERSION,
            "kind": "unknown_sell_expiry_retry",
            "paper_flattened": bool(source.get("paper_flattened")),
            "source_ref": ref,
            "absence_cause": (
                "gateway_intent_reserved_without_legs_after_expiry_resubmit"
                if half_reserved_zero_legs
                else "reconciled_no_broker_order_after_expiry_resubmit"
            ),
            "inputs": {"paper_price": source["inputs"]["paper_price"], "live_position_shares": held},
            "limit_price": source.get("limit_price"),
            "observation_sha256": (account.observation or {}).get("sha256"),
        }
        inserted_retry = False
        if repository.get(retry_ref) is None:
            try:
                repository.insert({
                    "paper_order_ref": retry_ref,
                    "trade_date": retry_trade_date,
                    "symbol": symbol,
                    "side": "sell",
                    "paper_shares": int(row["paper_shares"]),
                    "live_shares": retry_shares,
                    "idempotency_key": None,
                    "conversion_json": _canonical(retry_conversion),
                    "conversion_sha256": _sha(retry_conversion),
                    "status": "DEFERRED",
                    "status_reason": retry_reason,
                })
                inserted_retry = True
                summary["recorded"].append(retry_ref)
            except Exception as exc:
                summary["unknown"].append(ref)
                _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                                 shares, f"sell_retry_insert_failed:{type(exc).__name__}")
                return
        repository.transition(ref, expected="UNKNOWN", status="BLOCKED",
                              reason=_reason(reason="reconciled_no_broker_order_after_expiry_retry_queued",
                                             retry_ref=retry_ref, **keep))
        # Swap reservation from original UNKNOWN row (now BLOCKED) to new :retry row without double-deducting.
        if inserted_retry:
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares - retry_shares
        else:
            account.holdings_left[symbol] = account.holdings_left.get(symbol, 0) + shares
        summary["blocked"].append(ref)
        return
    summary["unknown"].append(ref)
    if side == "sell" and expired:
        raw_unresolved = str(lifecycle.get("reason") or "").strip()
        if not raw_unresolved:
            status_text = str(lifecycle.get("status") or "").strip()
            raw_unresolved = (
                "gateway_lifecycle_unresolved_after_expiry"
                if status_text in {"", "ok"}
                else status_text
            )
        _emit_sell_alert(repository, emit, "sell_unknown_expired", SELL_UNKNOWN_EXPIRED_ALERT, today, row,
                         shares, raw_unresolved[:200])
