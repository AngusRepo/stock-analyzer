"""Fail-closed contract for StockVision live broker execution packets."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import traceback
from datetime import datetime, timezone
from typing import Any, Mapping
from zoneinfo import ZoneInfo


SCHEMA_VERSION = "stockvision-live-execution-packet-v1"
SHADOW_SCHEMA_VERSION = "stockvision-execution-shadow-packet-v1"
# Hard safety bounds mirroring trading:config.position.executionQuoteMaxAgeMs
# (worker/src/lib/tradingConfig.ts:EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS & config/kv/manifest.json).
# These are safety guardrails only, never fallback defaults: missing limits fail closed.
EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS: dict[str, tuple[int, int]] = {
    "book": (500, 10_000),
    "l5_board": (500, 30_000),
    "l5_odd_lot": (500, 1_800_000),
    "signal": (5_000, 180_000),
    "odd_lot_connection_alive": (5_000, 300_000),
    "odd_lot_stale_board_price_max_ticks": (1, 20),
}
STREAM_HEARTBEAT_MAX_AGE_MS = 10_000
ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT = 60_000
ODD_LOT_SHORT_SOURCE_AGE_MS = 10_000
ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT = 5
TERMINAL_LEG_STATES = {"FILLED", "CANCELLED", "REJECTED"}
NON_RETRYABLE_LEG_STATES = TERMINAL_LEG_STATES | {
    "SUBMITTING",
    "ACKNOWLEDGED",
    "PARTIALLY_FILLED",
    "UNKNOWN",
}


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def packet_hash(packet: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(packet).encode("utf-8")).hexdigest()


def sign_packet(packet: Mapping[str, Any], secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), canonical_json(packet).encode("utf-8"), hashlib.sha256).hexdigest()


def signature_valid(packet: Mapping[str, Any], signature: str | None, secret: str | None) -> bool:
    if not signature or not secret:
        return False
    return hmac.compare_digest(sign_packet(packet, secret), signature.strip().lower())


def parse_time(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _truthy(value: Any) -> bool:
    return value is True


def _positive(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number > 0 else None


def _integer(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number >= 0 else None


def _strict_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _strict_env_int(value: Any) -> int | None:
    text = str(value or "").strip()
    if not text or not text.isdigit():
        return None
    return int(text)


def _in_bound(field: str, value: int | None) -> bool:
    if value is None:
        return False
    low, high = EXECUTION_QUOTE_MAX_AGE_BOUNDS_MS[field]
    return low <= value <= high


def _extract_aliased_int(raw: Mapping[str, Any], primary: str, alias: str) -> tuple[int | None, bool]:
    has_primary = primary in raw
    has_alias = alias in raw
    if not has_primary and not has_alias:
        return None, False
    primary_val = _strict_int(raw[primary]) if has_primary else None
    alias_val = _strict_int(raw[alias]) if has_alias else None
    if has_primary and primary_val is None:
        return None, True
    if has_alias and alias_val is None:
        return None, True
    if has_primary and has_alias and primary_val != alias_val:
        return None, True
    return primary_val if has_primary else alias_val, True


def resolve_execution_quote_max_age_ms(
    packet: Mapping[str, Any],
    *,
    env: Mapping[str, str] | None = None,
) -> tuple[dict[str, int | None] | None, list[str]]:
    """Resolve quote freshness limits from the signed packet with hard-cap fail-closed checks.

    Owner: Worker reads `trading:config.position.executionQuoteMaxAgeMs` and signs it into
    `packet["execution_quote_max_age_ms"]`. During the PR-A -> PR-B rollout window, packets
    without the top-level field fall back to signed `execution_snapshots.<lot>.max_age_ms`
    (already included by Worker) or an explicit bounded `LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS`
    env override for legacy callers. When no valid source is present, fail closed with no
    hardcoded default number.
    """
    if "execution_quote_max_age_ms" in packet:
        raw = packet.get("execution_quote_max_age_ms")
        if not isinstance(raw, Mapping):
            return None, ["execution_quote_max_age_invalid"]
        allowed_keys = {
            "book",
            "l5_board",
            "l5Board",
            "l5_odd_lot",
            "l5OddLot",
            "signal",
            "odd_lot_connection_alive",
            "oddLotConnectionAlive",
            "odd_lot_stale_board_price_max_ticks",
            "oddLotStaleBoardPriceMaxTicks",
        }
        if any(str(key) not in allowed_keys for key in raw.keys()):
            return None, ["execution_quote_max_age_invalid"]
        book = _strict_int(raw.get("book"))
        l5_board, has_board = _extract_aliased_int(raw, "l5_board", "l5Board")
        l5_odd_lot, has_odd = _extract_aliased_int(raw, "l5_odd_lot", "l5OddLot")
        odd_conn_alive, has_odd_conn = _extract_aliased_int(
            raw, "odd_lot_connection_alive", "oddLotConnectionAlive"
        )
        odd_stale_ticks, has_odd_ticks = _extract_aliased_int(
            raw, "odd_lot_stale_board_price_max_ticks", "oddLotStaleBoardPriceMaxTicks"
        )
        if "signal" in raw:
            signal = _strict_int(raw.get("signal"))
            if not _in_bound("signal", signal):
                return None, ["execution_quote_max_age_invalid"]
        if has_odd_conn and not _in_bound("odd_lot_connection_alive", odd_conn_alive):
            return None, ["execution_quote_max_age_invalid"]
        if has_odd_ticks and not _in_bound("odd_lot_stale_board_price_max_ticks", odd_stale_ticks):
            return None, ["execution_quote_max_age_invalid"]
        if (
            not has_board
            or not has_odd
            or not _in_bound("book", book)
            or not _in_bound("l5_board", l5_board)
            or not _in_bound("l5_odd_lot", l5_odd_lot)
            or book > l5_board  # type: ignore[operator]
            or book > l5_odd_lot  # type: ignore[operator]
        ):
            return None, ["execution_quote_max_age_invalid"]
        return {
            "book": book,
            "l5_board": l5_board,
            "l5_odd_lot": l5_odd_lot,
            "odd_lot_connection_alive": (
                odd_conn_alive if has_odd_conn else ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT
            ),
            "odd_lot_stale_board_price_max_ticks": (
                odd_stale_ticks if has_odd_ticks else ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT
            ),
        }, []

    snapshots = packet.get("execution_snapshots")
    if isinstance(snapshots, Mapping):
        intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
        leg_lots = [lot_type(leg) for leg in order_legs(intent) if lot_type(leg)]
        candidate_snapshots = (
            [snapshots.get(current_lot) for current_lot in dict.fromkeys(leg_lots)]
            if leg_lots
            else list(snapshots.values())
        )
        mapping_snapshots = [item for item in candidate_snapshots if isinstance(item, Mapping)]
        if mapping_snapshots and any("max_age_ms" in item for item in mapping_snapshots):
            parsed_ages: list[int] = []
            for item in mapping_snapshots:
                if "max_age_ms" not in item:
                    return None, ["execution_quote_max_age_invalid"]
                snap_max = _strict_int(item.get("max_age_ms"))
                if not _in_bound("book", snap_max):
                    return None, ["execution_quote_max_age_invalid"]
                parsed_ages.append(snap_max)  # type: ignore[arg-type]
            if len(set(parsed_ages)) != 1:
                return None, ["execution_quote_max_age_invalid"]
            return {
                "book": parsed_ages[0],
                "l5_board": None,
                "l5_odd_lot": None,
                "odd_lot_connection_alive": None,
                "odd_lot_stale_board_price_max_ticks": None,
            }, []

    if env is not None:
        raw_env = str(env.get("LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS") or "").strip()
        if raw_env:
            env_max = _strict_env_int(raw_env)
            if not _in_bound("book", env_max):
                return None, ["execution_quote_max_age_invalid"]
            return {
                "book": env_max,
                "l5_board": None,
                "l5_odd_lot": None,
                "odd_lot_connection_alive": None,
                "odd_lot_stale_board_price_max_ticks": None,
            }, []

    return None, ["execution_quote_max_age_unavailable"]


def order_legs(intent: Mapping[str, Any]) -> list[dict[str, Any]]:
    raw = intent.get("orderLegs") or intent.get("order_legs") or []
    return [dict(leg) for leg in raw if isinstance(leg, Mapping)]


def lot_type(leg: Mapping[str, Any]) -> str:
    return str(leg.get("lotType") or leg.get("lot_type") or "").strip()


def requested_shares(intent: Mapping[str, Any]) -> int:
    return int(intent.get("requestedShares") or intent.get("requested_shares") or 0)


def limit_price(intent: Mapping[str, Any]) -> float:
    side = str(intent.get("side") or "").lower()
    keys = ("minPrice", "min_price", "limitPrice", "limit_price") if side == "sell" else (
        "maxPrice",
        "max_price",
        "limitPrice",
        "limit_price",
    )
    for key in keys:
        value = _positive(intent.get(key))
        if value is not None:
            return value
    return 0.0


def effective_order_value_cap(
    intent: Mapping[str, Any],
    risk_config: Mapping[str, Any],
) -> float | None:
    order = risk_config.get("order") if isinstance(risk_config.get("order"), Mapping) else {}
    position = risk_config.get("position") if isinstance(risk_config.get("position"), Mapping) else {}
    risk_context = intent.get("riskContext") if isinstance(intent.get("riskContext"), Mapping) else {}
    authorization = (
        risk_context.get("sizingAuthorization")
        if isinstance(risk_context.get("sizingAuthorization"), Mapping)
        else None
    )
    if authorization and str(authorization.get("owner") or "") == "sparse_allocator":
        authorized_value = _positive(authorization.get("authorizedValue"))
        portfolio_value = _positive(authorization.get("portfolioValue"))
        max_single_name_pct = _positive(position.get("maxSingleNamePct"))
        if authorized_value is None or portfolio_value is None or max_single_name_pct is None:
            return None
        return min(authorized_value, portfolio_value * max_single_name_pct)
    return _positive(order.get("maxSingleOrderValue"))


def _snapshot_errors(
    packet: Mapping[str, Any],
    intent: Mapping[str, Any],
    *,
    max_snapshot_age_ms: int | None,
    enforce_snapshot_max_age_match: bool = False,
) -> list[str]:
    errors: list[str] = []
    snapshots = packet.get("execution_snapshots")
    if not isinstance(snapshots, Mapping):
        return ["execution_snapshots_required"]
    side = str(intent.get("side") or "").lower()
    price = limit_price(intent)
    for leg in order_legs(intent):
        current_lot = lot_type(leg)
        snapshot = snapshots.get(current_lot)
        if not isinstance(snapshot, Mapping):
            errors.append(f"execution_snapshot_missing:{current_lot}")
            continue
        if snapshot.get("schema_version") not in {"authoritative_execution_snapshot_v1", "authoritative_execution_snapshot_v2"}:
            errors.append(f"execution_snapshot_schema_invalid:{current_lot}")
        if str(snapshot.get("lot_type") or "") != current_lot:
            errors.append(f"execution_snapshot_lot_type_mismatch:{current_lot}")
        if str(snapshot.get("status") or "").lower() != "ready":
            errors.append(f"execution_snapshot_not_ready:{current_lot}")
        age_ms = _integer(snapshot.get("age_ms"))
        if age_ms is None or (max_snapshot_age_ms is not None and age_ms > max_snapshot_age_ms):
            errors.append(f"execution_snapshot_stale:{current_lot}")
        if (
            enforce_snapshot_max_age_match
            and max_snapshot_age_ms is not None
            and "max_age_ms" in snapshot
            and snapshot.get("max_age_ms") is not None
        ):
            if _strict_int(snapshot.get("max_age_ms")) != max_snapshot_age_ms:
                errors.append(f"execution_snapshot_max_age_mismatch:{current_lot}")
        if not str(snapshot.get("selected_source") or "").strip():
            errors.append(f"execution_snapshot_source_missing:{current_lot}")
        bid = _positive(snapshot.get("bid"))
        ask = _positive(snapshot.get("ask"))
        if bid is None or ask is None or bid > ask:
            errors.append(f"execution_snapshot_book_invalid:{current_lot}")
            continue
        if side == "buy" and ask > price:
            errors.append(f"authoritative_ask_above_limit:{current_lot}")
        if side == "sell" and bid < price:
            errors.append(f"authoritative_bid_below_limit:{current_lot}")
    return errors


def validate_execution_packet(
    packet: Mapping[str, Any],
    *,
    signature: str | None,
    env: Mapping[str, str],
    risk_config: Mapping[str, Any] | None,
    daily_side_order_count: int,
    now: datetime | None = None,
) -> list[str]:
    errors: list[str] = []
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if packet.get("schema_version") != SCHEMA_VERSION:
        errors.append("execution_packet_schema_invalid")

    secret = str(env.get("LIVE_EXECUTION_HMAC_SECRET") or "")
    if not signature_valid(packet, signature, secret):
        errors.append("execution_packet_signature_invalid")

    idempotency_key = str(packet.get("idempotency_key") or "").strip()
    if len(idempotency_key) < 16 or len(idempotency_key) > 200:
        errors.append("execution_idempotency_key_invalid")

    generated_at = parse_time(packet.get("generated_at"))
    expires_at = parse_time(packet.get("expires_at"))
    max_packet_age_seconds = max(1, int(env.get("LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS") or 5))
    if generated_at is None or (now - generated_at).total_seconds() < -2 or (now - generated_at).total_seconds() > max_packet_age_seconds:
        errors.append("execution_packet_stale_or_future")
    if expires_at is None or now >= expires_at:
        errors.append("execution_packet_expired")

    approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
    approved_scope = str(env.get("LIVE_TRADING_APPROVAL_SCOPE") or "").strip()
    approval_expiry = parse_time(env.get("LIVE_TRADING_APPROVAL_EXPIRES_AT"))
    if str(approval.get("approved_by") or "").strip() != "Wei":
        errors.append("explicit_wei_approval_required")
    if not approved_scope or str(approval.get("scope") or "").strip() != approved_scope:
        errors.append("live_trading_approval_scope_mismatch")
    if approval_expiry is None or now >= approval_expiry:
        errors.append("live_trading_approval_expired")

    controls = packet.get("controls") if isinstance(packet.get("controls"), Mapping) else {}
    required_true = ("risk_checks_passed", "market_session_open", "trading_day_confirmed", "broker_truth_ready")
    for key in required_true:
        if not _truthy(controls.get(key)):
            errors.append(f"execution_control_failed:{key}")
    if controls.get("kill_switch_active") is not False:
        errors.append("kill_switch_active_or_unknown")
    if str(controls.get("market_phase") or "") != "continuous":
        errors.append("unsupported_market_phase")
    tw_now = now.astimezone(ZoneInfo("Asia/Taipei"))
    minutes = tw_now.hour * 60 + tw_now.minute
    if tw_now.weekday() >= 5 or not (9 * 60 <= minutes <= 13 * 60 + 30):
        errors.append("runtime_market_session_closed")
    if str(packet.get("trade_date") or "") != tw_now.date().isoformat():
        errors.append("execution_trade_date_mismatch")

    intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    if not intent:
        errors.append("execution_intent_required")
        return sorted(set(errors))

    broker_truth = packet.get("broker_truth") if isinstance(packet.get("broker_truth"), Mapping) else {}
    if str(broker_truth.get("status") or "").lower() != "ready":
        errors.append("broker_truth_not_ready")
    if str(broker_truth.get("exchange") or "") not in {"TSE", "OTC"}:
        errors.append("broker_contract_exchange_invalid")
    reference = _positive(broker_truth.get("reference_price"))
    limit_up = _positive(broker_truth.get("limit_up"))
    limit_down = _positive(broker_truth.get("limit_down"))
    price = limit_price(intent)
    if reference is None or limit_up is None or limit_down is None or not (limit_down <= price <= limit_up):
        errors.append("broker_price_band_invalid")
    broker_observed_at = parse_time(broker_truth.get("observed_at"))
    max_broker_truth_age_seconds = max(1, int(env.get("LIVE_EXECUTION_MAX_BROKER_TRUTH_AGE_SECONDS") or 5))
    if broker_observed_at is None or (now - broker_observed_at).total_seconds() < -2 or (now - broker_observed_at).total_seconds() > max_broker_truth_age_seconds:
        errors.append("broker_truth_stale")

    if risk_config is None:
        errors.append("risk_config_unavailable")
    else:
        system = risk_config.get("system") if isinstance(risk_config.get("system"), Mapping) else {}
        order = risk_config.get("order") if isinstance(risk_config.get("order"), Mapping) else {}
        if system.get("killSwitch") is not False:
            errors.append("runtime_kill_switch_active_or_unknown")
        max_single_order_value = effective_order_value_cap(intent, risk_config)
        total_value = requested_shares(intent) * price
        if max_single_order_value is None or total_value > max_single_order_value:
            errors.append("max_single_order_value_exceeded")
        side = str(intent.get("side") or "").lower()
        daily_limit_key = "maxDailyBuyOrders" if side == "buy" else "maxDailySellOrders"
        daily_limit = _integer(order.get(daily_limit_key))
        if daily_limit is None or daily_side_order_count >= daily_limit:
            errors.append("max_daily_side_orders_reached")
        max_deviation = _positive(order.get("maxPriceDeviationPct"))
        if reference is not None and (max_deviation is None or abs(price - reference) / reference > max_deviation):
            errors.append("max_price_deviation_exceeded")

    side = str(intent.get("side") or "").lower()
    shares = requested_shares(intent)
    if side == "buy":
        cash = _positive(broker_truth.get("available_cash"))
        if cash is None or cash < shares * price * 1.005:
            errors.append("broker_cash_insufficient")
    elif side == "sell":
        position = _integer(broker_truth.get("position_shares"))
        if position is None or position < shares:
            errors.append("broker_position_insufficient")
    else:
        errors.append("execution_side_invalid")

    quote_limits, limit_errors = resolve_execution_quote_max_age_ms(packet, env=env)
    errors.extend(limit_errors)
    errors.extend(
        _snapshot_errors(
            packet,
            intent,
            max_snapshot_age_ms=quote_limits["book"] if quote_limits is not None else None,
            enforce_snapshot_max_age_match="execution_quote_max_age_ms" in packet,
        )
    )
    return sorted(set(errors))


def validate_execution_shadow_packet(
    packet: Mapping[str, Any],
    *,
    signature: str | None,
    env: Mapping[str, str],
    risk_config: Mapping[str, Any] | None,
    daily_side_order_count: int,
    now: datetime | None = None,
) -> list[str]:
    """Validate market/risk parity without requiring broker login or live approval.

    This contract intentionally cannot authorize a real order. Broker cash and
    position truth are validated separately only when the read-only broker
    shadow flag is explicitly enabled on the dedicated gateway.
    """
    errors: list[str] = []
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    if packet.get("schema_version") != SHADOW_SCHEMA_VERSION:
        errors.append("execution_shadow_packet_schema_invalid")
    if not signature_valid(packet, signature, str(env.get("LIVE_EXECUTION_HMAC_SECRET") or "")):
        errors.append("execution_packet_signature_invalid")

    idempotency_key = str(packet.get("idempotency_key") or "").strip()
    if len(idempotency_key) < 16 or len(idempotency_key) > 200:
        errors.append("execution_idempotency_key_invalid")
    expected_scope = str(env.get("LIVE_EXECUTION_SHADOW_SCOPE") or "").strip()
    if not expected_scope or str(packet.get("shadow_scope") or "").strip() != expected_scope:
        errors.append("execution_shadow_scope_mismatch")

    generated_at = parse_time(packet.get("generated_at"))
    expires_at = parse_time(packet.get("expires_at"))
    max_packet_age_seconds = max(1, int(env.get("LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS") or 5))
    if generated_at is None or (now - generated_at).total_seconds() < -2 or (now - generated_at).total_seconds() > max_packet_age_seconds:
        errors.append("execution_packet_stale_or_future")
    if expires_at is None or now >= expires_at:
        errors.append("execution_packet_expired")

    controls = packet.get("controls") if isinstance(packet.get("controls"), Mapping) else {}
    for key in ("risk_checks_passed", "market_session_open", "trading_day_confirmed"):
        if not _truthy(controls.get(key)):
            errors.append(f"execution_control_failed:{key}")
    if controls.get("kill_switch_active") is not False:
        errors.append("kill_switch_active_or_unknown")
    if str(controls.get("market_phase") or "") != "continuous":
        errors.append("unsupported_market_phase")
    tw_now = now.astimezone(ZoneInfo("Asia/Taipei"))
    minutes = tw_now.hour * 60 + tw_now.minute
    if tw_now.weekday() >= 5 or not (9 * 60 <= minutes <= 13 * 60 + 30):
        errors.append("runtime_market_session_closed")
    if str(packet.get("trade_date") or "") != tw_now.date().isoformat():
        errors.append("execution_trade_date_mismatch")

    intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    if not intent:
        errors.append("execution_intent_required")
        return sorted(set(errors))
    side = str(intent.get("side") or "").lower()
    if side not in {"buy", "sell"}:
        errors.append("execution_side_invalid")
    price = limit_price(intent)
    shares = requested_shares(intent)
    reference_data = packet.get("market_reference") if isinstance(packet.get("market_reference"), Mapping) else {}
    reference = _positive(reference_data.get("reference_price"))
    limit_up = _positive(reference_data.get("limit_up"))
    limit_down = _positive(reference_data.get("limit_down"))
    if reference is None or limit_up is None or limit_down is None or not (limit_down <= price <= limit_up):
        errors.append("market_price_band_invalid")

    if risk_config is None:
        errors.append("risk_config_unavailable")
    else:
        system = risk_config.get("system") if isinstance(risk_config.get("system"), Mapping) else {}
        order = risk_config.get("order") if isinstance(risk_config.get("order"), Mapping) else {}
        if system.get("killSwitch") is not False:
            errors.append("runtime_kill_switch_active_or_unknown")
        max_value = effective_order_value_cap(intent, risk_config)
        if max_value is None or shares * price > max_value:
            errors.append("max_single_order_value_exceeded")
        daily_key = "maxDailyBuyOrders" if side == "buy" else "maxDailySellOrders"
        daily_limit = _integer(order.get(daily_key))
        if daily_limit is None or daily_side_order_count >= daily_limit:
            errors.append("max_daily_side_orders_reached")
        max_deviation = _positive(order.get("maxPriceDeviationPct"))
        if reference is not None and (max_deviation is None or abs(price - reference) / reference > max_deviation):
            errors.append("max_price_deviation_exceeded")

    quote_limits, limit_errors = resolve_execution_quote_max_age_ms(packet, env=env)
    errors.extend(limit_errors)
    errors.extend(
        _snapshot_errors(
            packet,
            intent,
            max_snapshot_age_ms=quote_limits["book"] if quote_limits is not None else None,
            enforce_snapshot_max_age_match="execution_quote_max_age_ms" in packet,
        )
    )
    return sorted(set(errors))


def reduce_leg_state(
    current_status: str,
    event_type: str,
    *,
    filled_shares: int = 0,
    requested: int = 0,
    callback_success: bool = True,
    broker_status: str | None = None,
) -> str:
    """Deterministic merge for callback/reconciliation events, including deal-before-order."""
    status = str(current_status or "RESERVED").upper()
    event = str(event_type or "").upper()
    broker = str(broker_status or "").replace("OrderStatus.", "").replace("Status.", "").upper()
    if status == "FILLED":
        return status
    if broker in {"CANCELLED", "CANCELED"}:
        return "CANCELLED"
    if broker in {"FAILED", "REJECTED", "INACTIVE"}:
        return "REJECTED"
    if broker in {"FILLED"}:
        return "FILLED"
    if broker in {"PARTFILLED", "PARTIALLY_FILLED", "FILLING"}:
        return "PARTIALLY_FILLED"
    if event in {"DEAL_CALLBACK", "STATUS_RECONCILIATION"} and filled_shares > 0:
        return "FILLED" if requested > 0 and filled_shares >= requested else "PARTIALLY_FILLED"
    if event == "ORDER_CALLBACK":
        if not callback_success:
            return "REJECTED"
        if status in {"PARTIALLY_FILLED", "FILLED"}:
            return status
        return "ACKNOWLEDGED"
    if event == "STATUS_RECONCILIATION" and broker in {"PENDINGSUBMIT", "PRESUBMITTED", "SUBMITTED", "NEW"}:
        return "ACKNOWLEDGED"
    if event == "SUBMIT_ACK":
        return status if status in {"PARTIALLY_FILLED", "FILLED"} else "ACKNOWLEDGED"
    if event == "SUBMIT_UNKNOWN":
        return status if status in {"ACKNOWLEDGED", "PARTIALLY_FILLED", "FILLED"} else "UNKNOWN"
    if event == "SUBMIT_REJECTED":
        return status if status in {"PARTIALLY_FILLED", "FILLED"} else "REJECTED"
    return status


_SINGLE_LINE_TOKEN_RE = re.compile(r"[\r\n\t\s]+")

# Card #1048 CR r2: strict fixed allowlist of static internal error codes (exact equality only).
# Any exception message outside this exact set is NEVER emitted verbatim — only msg_len + msg_sha256.
ALLOWED_SAFE_INTERNAL_CODES: frozenset[str] = frozenset(
    {
        "persistent_execution_gateway_mode_required",
        "single_instance_execution_runtime_not_confirmed",
        "continuous_cpu_execution_runtime_not_confirmed",
        "execution_gateway_not_started",
        "execution_gateway_unhealthy",
        "broker_client_tag_invalid",
        "broker_order_id_empty",
        "broker_callback_queue_overflow",
        "broker_fill_lot_type_unrecognized",
        "broker_event_persistence_failed",
        "broker_reconciliation_failed",
        "broker_trade_cache_degraded",
        "execution_domain_routing_unavailable",
        "control_plane_read_failed",
        "pre_submit_revalidation_failed",
        "live_submit_reservation_failed",
        "live_leg_market_revalidation_failed",
        "submit_outcome_unknown",
    }
)


def _safe_single_line_token(value: Any) -> str:
    return _SINGLE_LINE_TOKEN_RE.sub("_", str(value or "")).strip("_") or "unknown"


def _extract_safe_frames(tb: Any, *, max_frames: int = 5) -> str:
    if tb is None:
        return "none"
    extracted = traceback.extract_tb(tb)
    if not extracted:
        return "none"
    tail = extracted[-max(1, max_frames):]
    parts = [
        f"{_safe_single_line_token(os.path.basename(frame.filename))}:{_safe_single_line_token(frame.name)}:{int(frame.lineno or 0)}"
        for frame in tail
    ]
    return ">".join(parts) if parts else "none"


def is_safe_internal_error_code(message: str) -> bool:
    """Allowlist strictly exact static internal error codes from ALLOWED_SAFE_INTERNAL_CODES."""
    return isinstance(message, str) and message in ALLOWED_SAFE_INTERNAL_CODES


def _valid_http_status_code(candidate: Any) -> int | None:
    if isinstance(candidate, int) and not isinstance(candidate, bool) and 100 <= candidate <= 599:
        return candidate
    return None


def safe_exception_diagnostic(exc: BaseException, *, max_frames: int = 5) -> dict[str, Any]:
    """Extract strictly allowlisted, single-line exception fields (never raw broker text)."""
    error_type = _safe_single_line_token(type(exc).__name__)
    cause_types: list[str] = []
    cause_frames = "none"
    status_code: int | None = None

    seen: set[int] = set()
    current: BaseException | None = exc
    depth = 0
    while current is not None and id(current) not in seen and depth < 6:
        seen.add(id(current))
        if depth > 0:
            cause_types.append(_safe_single_line_token(type(current).__name__))
            if current.__traceback__ is not None:
                cause_frames = _extract_safe_frames(current.__traceback__, max_frames=max_frames)
        if status_code is None:
            for candidate in (
                getattr(current, "status_code", None),
                getattr(current, "http_status", None),
                getattr(getattr(current, "response", None), "status_code", None),
                getattr(current, "code", None),
            ):
                valid = _valid_http_status_code(candidate)
                if valid is not None:
                    status_code = valid
                    break
        next_exc = current.__cause__
        if next_exc is None and not current.__suppress_context__:
            next_exc = current.__context__
        current = next_exc
        depth += 1

    raw_message = str(exc)
    internal_code = raw_message if is_safe_internal_error_code(raw_message) else None
    msg_len = len(raw_message)
    msg_sha256 = hashlib.sha256(raw_message.encode("utf-8", errors="replace")).hexdigest()[:8]
    frames = _extract_safe_frames(exc.__traceback__, max_frames=max_frames)

    return {
        "error_type": error_type,
        "cause_types": "->".join(cause_types) if cause_types else "none",
        "status_code": status_code,
        "internal_code": internal_code,
        "msg_len": msg_len,
        "msg_sha256": msg_sha256,
        "frames": frames,
        "cause_frames": cause_frames,
    }


def format_safe_exception_summary(exc: BaseException, *, max_frames: int = 5) -> str:
    """Format allowlisted exception diagnostics as a single log line.

    Guaranteed NEVER to raise: if inspecting `exc` (e.g., broken `__str__` or `.response`
    property) fails for any reason, returns the fixed string `"diagnostic_unavailable"`.
    """
    try:
        diag = safe_exception_diagnostic(exc, max_frames=max_frames)
        parts = [
            f"error_type={diag['error_type']}",
            f"cause_types={diag['cause_types']}",
        ]
        if diag["status_code"] is not None:
            parts.append(f"status_code={diag['status_code']}")
        if diag["internal_code"] is not None:
            parts.append(f"internal_code={diag['internal_code']}")
        else:
            parts.append(f"msg_len={diag['msg_len']}")
            parts.append(f"msg_sha256={diag['msg_sha256']}")
        parts.append(f"frames={diag['frames']}")
        if diag["cause_frames"] != "none":
            parts.append(f"cause_frames={diag['cause_frames']}")
        return " ".join(parts)
    except Exception:
        return "diagnostic_unavailable"
