"""Fail-closed contract for StockVision live broker execution packets."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from services.live_config import LiveConfigInvalid, buy_cash_required, in_continuous_session, live_limits
from services.live_trial import (
    DEGRADED_SELL_ONLY_REASONS,
    TrialAuthorizationError,
    check_trial_window,
    is_sha256_hex,
    is_trial_enabled,
    is_trial_scope,
    load_trial_authorization,
    matches_degraded_sell_approval,
    trial_approval_scope,
    try_trial_authorization_sha256,
)


SCHEMA_VERSION = "stockvision-live-execution-packet-v1"
CLOCK_SKEW_SECONDS = 2  # tolerance for timestamps slightly in the future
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


def extract_execution_quote_max_age_ms(trading_config: Mapping[str, Any] | None) -> dict[str, int] | None:
    """Read and validate the 4 quote-freshness ceilings from trading:config.position.executionQuoteMaxAgeMs.

    Single owner shared with Worker (board#236 / Wei 2026-12-22 AQ). No Python fallback default:
    missing or out-of-bounds values return None so callers fail closed.
    """
    position = trading_config.get("position") if isinstance(trading_config, Mapping) else None
    raw = position.get("executionQuoteMaxAgeMs") if isinstance(position, Mapping) else None
    if not isinstance(raw, Mapping) or set(raw.keys()) != {"book", "l5Board", "l5OddLot", "signal"}:
        return None
    book = _strict_int(raw.get("book"))
    l5_board = _strict_int(raw.get("l5Board"))
    l5_odd_lot = _strict_int(raw.get("l5OddLot"))
    signal = _strict_int(raw.get("signal"))
    if (
        not _in_bound("book", book)
        or not _in_bound("l5_board", l5_board)
        or not _in_bound("l5_odd_lot", l5_odd_lot)
        or not _in_bound("signal", signal)
        or book > l5_board  # type: ignore[operator]
        or book > l5_odd_lot  # type: ignore[operator]
    ):
        return None
    return {
        "book": book,  # type: ignore[dict-item]
        "l5_board": l5_board,  # type: ignore[dict-item]
        "l5_odd_lot": l5_odd_lot,  # type: ignore[dict-item]
        "signal": signal,  # type: ignore[dict-item]
    }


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
    expected_snapshot_max_age_ms: int | None = None,
    enforce_snapshot_max_age_match: bool = False,
) -> list[str]:
    errors: list[str] = []
    snapshots = packet.get("execution_snapshots")
    if not isinstance(snapshots, Mapping):
        return ["execution_snapshots_required"]
    side = str(intent.get("side") or "").lower()
    price = limit_price(intent)
    expected_match = expected_snapshot_max_age_ms if expected_snapshot_max_age_ms is not None else max_snapshot_age_ms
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
            and expected_match is not None
            and "max_age_ms" in snapshot
            and snapshot.get("max_age_ms") is not None
        ):
            if _strict_int(snapshot.get("max_age_ms")) != expected_match:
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


def _limits(live_config: Mapping[str, Any] | None, env: Mapping[str, str], errors: list[str]):
    """KV trading:live_config session/freshness bounded by env caps; failure leaves zero limits."""
    try:
        return live_limits(live_config, env)
    except LiveConfigInvalid as exc:
        errors.append(str(exc))
        return None, {"max_packet_age_seconds": 0, "max_broker_truth_age_seconds": 0}


def validate_execution_packet(
    packet: Mapping[str, Any],
    *,
    signature: str | None,
    env: Mapping[str, str],
    risk_config: Mapping[str, Any] | None,
    daily_side_order_count: int,
    live_config: Mapping[str, Any] | None = None,
    fees: Mapping[str, Any] | None = None,
    now: datetime | None = None,
    trial_authorization_loader: Callable[[], Any] | None = None,
    service: str | None = None,
    degraded_sell_control: Mapping[str, Any] | None = None,
) -> list[str]:
    errors: list[str] = []
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    config, freshness = _limits(live_config, env, errors)
    intent_preview = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    side_preview = str(intent_preview.get("side") or "").lower()
    approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
    trial_enabled = is_trial_enabled(env)
    trial_packet = str(approval.get("kind") or "").strip() == "trial" or is_trial_scope(approval.get("scope"))
    degraded_disabled_sell = (
        config is not None
        and config["mode"] == "paper"
        and not trial_enabled
        and side_preview == "sell"
        and matches_degraded_sell_approval(degraded_sell_control, approval)
    )
    trial_disabled_paper_packet = (
        config is not None
        and config["mode"] == "paper"
        and not trial_enabled
        and not degraded_disabled_sell
        and trial_packet
    )
    trial_mode = config is not None and config["mode"] == "paper" and (trial_enabled or degraded_disabled_sell)
    if config is not None:
        if config["mode"] == "live" and trial_enabled:
            errors.append("live_trial_conflicts_with_formal_mode")
        elif config["mode"] != "live" and not trial_mode:
            if trial_disabled_paper_packet:
                # CR r4 F2: return explicit degraded reason when gateway forgot LIVE_TRIAL_ENABLED for a trial packet.
                errors.append("live_trial_disabled")
            else:
                errors.append("live_config_mode_not_live")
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
    max_packet_age_seconds = freshness["max_packet_age_seconds"]
    if generated_at is None or (now - generated_at).total_seconds() < -CLOCK_SKEW_SECONDS or (now - generated_at).total_seconds() > max_packet_age_seconds:
        errors.append("execution_packet_stale_or_future")
    if expires_at is None or now >= expires_at:
        errors.append("execution_packet_expired")

    trial_auth: dict[str, Any] | None = None
    if trial_mode:
        if str(approval.get("approved_by") or "").strip() != "Wei":
            errors.append("explicit_wei_approval_required")
        if str(approval.get("kind") or "").strip() != "trial":
            errors.append("live_trial_approval_kind_required")
        if not trial_enabled:
            # Admitted solely via degraded_disabled_sell (Wei 12/26 AQ: unset LIVE_TRIAL_ENABLED with active unpaused trial resume).
            pass
        else:
            try:
                trial_auth, trial_sha = load_trial_authorization(
                    env,
                    loader=trial_authorization_loader,
                    service=service,
                    now=now,
                )
            except TrialAuthorizationError as exc:
                degraded_sell_ok = (
                    side_preview == "sell"
                    and exc.reason in DEGRADED_SELL_ONLY_REASONS
                    and matches_degraded_sell_approval(degraded_sell_control, approval)
                )
                if not degraded_sell_ok:
                    errors.append(exc.reason)
            else:
                degraded_sell_packet = (
                    side_preview == "sell"
                    and str(approval.get("degraded_sell_only_reason") or "").strip() in DEGRADED_SELL_ONLY_REASONS
                )
                scope_and_sha_ok = (
                    str(approval.get("scope") or "").strip() == trial_approval_scope(trial_sha)
                    and str(approval.get("trial_authorization_sha256") or "").strip().lower() == trial_sha
                )
                if not scope_and_sha_ok:
                    if side_preview == "sell" and matches_degraded_sell_approval(degraded_sell_control, approval):
                        # Wei 12/26 AQ (F2 #4): auth replaced before re-open; active trial resume evaluated via resume-time hash.
                        trial_auth = None
                    else:
                        # CR r4 F2: when gateway holds a different trial authorization than a well-formed trial packet,
                        # return explicit degraded reason so buy-only days still emit the degraded alert.
                        pkt_scope = str(approval.get("scope") or "").strip()
                        pkt_sha = str(approval.get("trial_authorization_sha256") or "").strip().lower()
                        if is_trial_scope(pkt_scope) and is_sha256_hex(pkt_sha) and pkt_scope == trial_approval_scope(pkt_sha):
                            errors.append("trial_authorization_changed_since_resume")
                        else:
                            errors.append("live_trial_approval_mismatch")
                else:
                    if not degraded_sell_packet and (
                        approval.get("degraded_sell_only_reason") is not None
                        or str(approval.get("controller_release_sha") or "").strip() != trial_auth["controller_release_sha"]
                        or str(approval.get("gateway_release_sha") or "").strip() != trial_auth["gateway_release_sha"]
                    ):
                        errors.append("live_trial_approval_mismatch")
                    window_err = check_trial_window(trial_auth, now=now, side=side_preview)
                    if window_err:
                        errors.append(window_err)
    elif trial_disabled_paper_packet:
        # CR r4 F2: trial_disabled_paper_packet already recorded live_trial_disabled above;
        # validate trial approval shape without adding formal-only approval errors.
        if str(approval.get("approved_by") or "").strip() != "Wei":
            errors.append("explicit_wei_approval_required")
        if str(approval.get("kind") or "").strip() != "trial":
            errors.append("live_trial_approval_kind_required")
    else:
        if str(approval.get("kind") or "").strip() == "trial" or is_trial_scope(approval.get("scope")):
            errors.append("live_trial_cannot_substitute_formal")
        formal_receipt = str(env.get("LIVE_GATE_RECEIPT_SHA256") or "").strip().lower()
        trial_hash_present = try_trial_authorization_sha256(env, loader=trial_authorization_loader)
        if formal_receipt and trial_hash_present and formal_receipt == trial_hash_present:
            errors.append("live_trial_cannot_substitute_formal")
        approved_scope = str(env.get("LIVE_TRADING_APPROVAL_SCOPE") or "").strip()
        approval_expiry = parse_time(env.get("LIVE_TRADING_APPROVAL_EXPIRES_AT"))
        if str(approval.get("approved_by") or "").strip() != "Wei":
            errors.append("explicit_wei_approval_required")
        if not approved_scope or is_trial_scope(approved_scope) or str(approval.get("scope") or "").strip() != approved_scope:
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
    if config is None or not in_continuous_session(config, tw_now):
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
    max_broker_truth_age_seconds = freshness["max_broker_truth_age_seconds"]
    if broker_observed_at is None or (now - broker_observed_at).total_seconds() < -CLOCK_SKEW_SECONDS or (now - broker_observed_at).total_seconds() > max_broker_truth_age_seconds:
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
        if trial_mode and trial_auth is not None and shares * price > float(trial_auth["max_single_order_twd"]):
            errors.append("trial_single_order_cap_exceeded")
        cash = _positive(broker_truth.get("available_cash"))
        required = buy_cash_required(shares, price, fees)
        if required is None:
            errors.append("trading_fees_unavailable")
        elif cash is None or cash < required:
            errors.append("broker_cash_insufficient")
    elif side == "sell":
        position = _integer(broker_truth.get("position_shares"))
        if position is None or position < shares:
            errors.append("broker_position_insufficient")
    else:
        errors.append("execution_side_invalid")

    quote_limits, limit_errors = resolve_execution_quote_max_age_ms(packet, env=env)
    errors.extend(limit_errors)
    packet_book_limit = quote_limits["book"] if quote_limits is not None else None
    errors.extend(
        _snapshot_errors(
            packet,
            intent,
            max_snapshot_age_ms=packet_book_limit,
            expected_snapshot_max_age_ms=packet_book_limit,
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
    live_config: Mapping[str, Any] | None = None,
    now: datetime | None = None,
) -> list[str]:
    """Validate market/risk parity without requiring broker login or live approval.

    This contract intentionally cannot authorize a real order. Broker cash and
    position truth are validated separately only when the read-only broker
    shadow flag is explicitly enabled on the dedicated gateway.
    """
    errors: list[str] = []
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    config, freshness = _limits(live_config, env, errors)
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
    max_packet_age_seconds = freshness["max_packet_age_seconds"]
    if generated_at is None or (now - generated_at).total_seconds() < -CLOCK_SKEW_SECONDS or (now - generated_at).total_seconds() > max_packet_age_seconds:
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
    if config is None or not in_continuous_session(config, tw_now):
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
    packet_book_limit = quote_limits["book"] if quote_limits is not None else None
    errors.extend(
        _snapshot_errors(
            packet,
            intent,
            max_snapshot_age_ms=packet_book_limit,
            expected_snapshot_max_age_ms=packet_book_limit,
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
    if status in {"CANCELLED", "REJECTED"}:
        # CR r4 F2: CANCELLED and REJECTED are terminal states. Subsequent reconciliations
        # or late fill callbacks may update filled_shares / average_fill_price and may promote
        # to FILLED only when filled_shares reaches requested_shares; never revert to open.
        if requested > 0 and filled_shares >= requested:
            return "FILLED"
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
