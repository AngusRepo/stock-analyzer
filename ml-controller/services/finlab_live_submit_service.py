"""Fail-closed StockVision execution packet -> persistent Shioaji gateway."""

from __future__ import annotations

import logging
import os
import re
import threading
import traceback
from datetime import datetime, timezone
from typing import Any, Callable, Mapping

from services.broker_execution_contract import (
    NON_RETRYABLE_LEG_STATES,
    limit_price,
    order_legs,
    parse_time,
    validate_execution_packet,
)
from services.broker_execution_repository import BrokerExecutionRepository, D1BrokerExecutionRepository
from services.finlab_execution_gateway import BrokerOrderRejected, PersistentFinlabExecutionGateway
from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots
from services.finlab_execution_preview_service import validate_stockvision_execution_intent
from services.finlab_sinopac_l5_market_data import l5_market_data_env_status


SCHEMA_VERSION = "finlab-live-submit-service-v2"
SUBMIT_OUTCOME_UNKNOWN_ERROR_CODE = "broker_submit_outcome_unknown"
logger = logging.getLogger(__name__)
SENSITIVE_ENV_KEYS = [
    "SHIOAJI_API_KEY",
    "SHIOAJI_SECRET_KEY",
    "SHIOAJI_API_SECRET",
    "SHIOAJI_CERT_PERSON_ID",
    "SHIOAJI_CERT_PASSWORD",
    "SHIOAJI_ACCOUNT_ID",
    "LIVE_EXECUTION_HMAC_SECRET",
    "EXECUTION_GATEWAY_SERVICE_TOKEN",
    "ML_CONTROLLER_SECRET",
]
_SENSITIVE_ENV_KEY_MARKERS = (
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "API_KEY",
    "CREDENTIAL",
    "PERSON_ID",
    "ACCOUNT_ID",
)
_BEARER_TOKEN_RE = re.compile(r"Bearer\s+[A-Za-z0-9._~+/=-]+")
_JWT_TOKEN_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
_KV_SECRET_RE = re.compile(
    r"(?i)\b(token|access_token|refresh_token|id_token|api[_-]?key|secret|password|passwd|authorization|signature|hmac)"
    r"([ \t]*[:=][ \t]*)['\"]?[^\s'\",;)}\]]+['\"]?"
)
_LABELED_SYMBOL_RE = re.compile(
    r"(?i)\b(symbol|ticker|stock[_-]?id|stock[_-]?code)([ \t]*[:=][ \t]*|[ \t]+)['\"]?[A-Za-z0-9._-]+['\"]?"
)
_TW_TICKER_SUFFIX_RE = re.compile(r"\b\d{4,6}[A-Za-z]?\.(?:TW|TWO)\b")
_LABELED_AMOUNT_RE = re.compile(
    r"(?i)\b(amount|notional|value|cash|balance|price|limit[_-]?price|qty|quantity|shares|lots|ntd|twd|usd|cost|total)"
    r"([ \t]*[:=][ \t]*|[ \t]+)['\"]?[+-]?\d+(?:,\d{3})*(?:\.\d+)?['\"]?"
)
_CURRENCY_PREFIX_AMOUNT_RE = re.compile(
    r"(?:NT\$|\$|(?:TWD|NTD|USD)[ \t]*)[+-]?\d+(?:,\d{3})*(?:\.\d+)?"
)
_CURRENCY_SUFFIX_AMOUNT_RE = re.compile(
    r"[+-]?\d+(?:,\d{3})*(?:\.\d+)?[ \t]*(?:元|股|張|(?:TWD|NTD|USD)\b)"
)
_COMMA_NUMBER_RE = re.compile(r"\b\d{1,3}(?:,\d{3})+(?:\.\d+)?\b")
_SUBMIT_LOCK = threading.RLock()


def _truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "enabled", "on"}


def _sanitize(text: str, env: Mapping[str, str]) -> str:
    sanitized = text
    secret_values: set[str] = set()
    for key in SENSITIVE_ENV_KEYS:
        value = env.get(key)
        if value and len(value) >= 3:
            secret_values.add(value)
    for key, value in env.items():
        if not value or len(value) < 3:
            continue
        upper = key.upper()
        if any(marker in upper for marker in _SENSITIVE_ENV_KEY_MARKERS):
            secret_values.add(value)
    for value in sorted(secret_values, key=len, reverse=True):
        sanitized = sanitized.replace(value, "***")
    sanitized = _BEARER_TOKEN_RE.sub("Bearer ***", sanitized)
    sanitized = _JWT_TOKEN_RE.sub("***", sanitized)
    sanitized = _KV_SECRET_RE.sub(r"\1\2***", sanitized)
    return sanitized


def _numeric_redaction_tokens(numbers: list[int | float | None]) -> list[str]:
    tokens: set[str] = set()
    for raw in numbers:
        if raw is None:
            continue
        try:
            val = float(raw)
        except (TypeError, ValueError):
            continue
        if val <= 0:
            continue
        if val.is_integer():
            iv = int(val)
            if iv >= 10:
                tokens.add(str(iv))
                if iv >= 1000:
                    tokens.add(f"{iv:,}")
        else:
            tokens.add(f"{val:g}")
            tokens.add(f"{val:.2f}")
            if val >= 1000:
                tokens.add(f"{val:,.2f}")
    return sorted(tokens, key=len, reverse=True)


def _sanitize_diagnostic_log(
    text: str,
    env: Mapping[str, str],
    *,
    symbol: str,
    numbers: list[int | float | None],
) -> str:
    """Scrub tokens/secrets, stock symbols, and monetary/share amounts for server logs."""
    sanitized = _sanitize(text, env)
    sanitized = _LABELED_SYMBOL_RE.sub(r"\1\2[REDACTED_SYMBOL]", sanitized)
    sanitized = _TW_TICKER_SUFFIX_RE.sub("[REDACTED_SYMBOL]", sanitized)
    clean_symbol = symbol.strip()
    if clean_symbol:
        sanitized = re.sub(
            rf"(?<![A-Za-z0-9]){re.escape(clean_symbol)}(?![A-Za-z0-9])",
            "[REDACTED_SYMBOL]",
            sanitized,
            flags=re.IGNORECASE,
        )
    sanitized = _LABELED_AMOUNT_RE.sub(r"\1\2[REDACTED_AMOUNT]", sanitized)
    sanitized = _CURRENCY_PREFIX_AMOUNT_RE.sub("[REDACTED_AMOUNT]", sanitized)
    sanitized = _CURRENCY_SUFFIX_AMOUNT_RE.sub("[REDACTED_AMOUNT]", sanitized)
    sanitized = _COMMA_NUMBER_RE.sub("[REDACTED_AMOUNT]", sanitized)
    for token in _numeric_redaction_tokens(numbers):
        sanitized = re.sub(
            rf"(?<![A-Za-z0-9.]){re.escape(token)}(?![A-Za-z0-9.])",
            "[REDACTED_AMOUNT]",
            sanitized,
        )
    return sanitized


def _blocked(
    packet: Mapping[str, Any] | None,
    reasons: str | list[str],
    *,
    env_status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    blocked_reasons = [reasons] if isinstance(reasons, str) else sorted(set(reasons))
    intent = packet.get("intent") if isinstance(packet, Mapping) and isinstance(packet.get("intent"), Mapping) else {}
    return {
        "schema_version": SCHEMA_VERSION,
        "status": "blocked",
        "reason": blocked_reasons[0] if blocked_reasons else "live_submit_blocked",
        "blocked_reasons": blocked_reasons,
        "symbol": str(intent.get("symbol") or ""),
        "side": str(intent.get("side") or ""),
        "intent_id": None,
        "submitted_orders": [],
        "can_submit_real_order": False,
        "live_submit_enabled": False,
        "env_status": env_status,
    }


def _default_risk_loader() -> Mapping[str, Any] | None:
    from services.kv_client import get_json

    value = get_json("trading:risk_config", default=None, timeout=3.0)
    return value if isinstance(value, Mapping) else None


def _leg_map(intent: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for index, leg in enumerate(order_legs(intent)):
        current_lot = str(leg.get("lotType") or leg.get("lot_type") or "")
        result[f"{index}:{current_lot}"] = leg
    return result


def run_finlab_live_submit(
    *,
    packet: Mapping[str, Any] | None = None,
    signature: str | None = None,
    allow_live_submit: bool = False,
    env: Mapping[str, str] | None = None,
    repository: BrokerExecutionRepository | None = None,
    gateway: PersistentFinlabExecutionGateway | None = None,
    risk_loader: Callable[[], Mapping[str, Any] | None] | None = None,
    snapshot_revalidator: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    now: datetime | None = None,
    # Legacy input is retained only to return an explicit fail-closed reason.
    intent: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    values = env or os.environ
    if packet is None:
        return _blocked(None, "signed_execution_packet_required")
    if intent is not None:
        return _blocked(packet, "legacy_live_submit_intent_not_allowed")

    live_submit_enabled = _truthy(values.get("FINLAB_LIVE_SUBMIT_ENABLED"))
    env_status = l5_market_data_env_status(values)
    if not live_submit_enabled:
        return _blocked(packet, "finlab_live_submit_disabled", env_status=env_status)
    if not allow_live_submit:
        return _blocked(packet, "allow_live_submit_required", env_status=env_status)
    if not env_status.get("ready"):
        return _blocked(packet, "broker_env_not_ready", env_status=env_status)
    if str(values.get("EXECUTION_GATEWAY_SERVICE_ROLE") or "") != "dedicated_execution_gateway":
        return _blocked(packet, "dedicated_execution_gateway_service_required", env_status=env_status)
    if gateway is None:
        return _blocked(packet, "persistent_execution_gateway_instance_required", env_status=env_status)

    packet_intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    intent_error = validate_stockvision_execution_intent(dict(packet_intent))
    if intent_error:
        return _blocked(packet, intent_error, env_status=env_status)

    repo = repository or D1BrokerExecutionRepository()
    try:
        existing = repo.find_intent(str(packet.get("idempotency_key") or ""))
        trade_date = str(packet.get("trade_date") or packet_intent.get("tradeDate") or "")
        side = str(packet_intent.get("side") or "").lower()
        daily_count = repo.daily_side_order_count(trade_date, side)
        if existing is not None:
            daily_count = max(0, daily_count - 1)
        risk_config = (risk_loader or _default_risk_loader)()
    except Exception as exc:
        return _blocked(packet, f"execution_control_plane_unavailable:{exc.__class__.__name__}", env_status=env_status)

    packet_errors = validate_execution_packet(
        packet,
        signature=signature,
        env=values,
        risk_config=risk_config,
        daily_side_order_count=daily_count,
        now=now,
    )
    if packet_errors:
        return _blocked(packet, packet_errors, env_status=env_status)

    execution_gateway = gateway
    symbol = str(packet_intent.get("symbol") or "")
    side = str(packet_intent.get("side") or "").lower()
    price = limit_price(packet_intent)
    broker_truth = packet.get("broker_truth") if isinstance(packet.get("broker_truth"), Mapping) else {}
    exchange = str(broker_truth.get("exchange") or "")
    submitted: list[dict[str, Any]] = []

    try:
        hub_revalidation = (
            snapshot_revalidator(packet)
            if snapshot_revalidator is not None
            else revalidate_authoritative_snapshots(packet, env=values)
        )
        hub_errors = list(hub_revalidation.get("errors") or [])
        if hub_errors:
            return _blocked(packet, hub_errors, env_status=env_status)
        actual_broker_truth = execution_gateway.revalidate_broker_truth(symbol=symbol)
        broker_errors: list[str] = []
        if actual_broker_truth.get("account_match") is not True:
            broker_errors.append("broker_account_mismatch")
        if side == "buy" and float(actual_broker_truth.get("available_cash") or 0) < int(packet_intent.get("requestedShares") or 0) * price * 1.005:
            broker_errors.append("broker_cash_insufficient_at_submit")
        if side == "sell" and int(actual_broker_truth.get("position_shares") or 0) < int(packet_intent.get("requestedShares") or 0):
            broker_errors.append("broker_position_insufficient_at_submit")
        if broker_errors:
            return _blocked(packet, broker_errors, env_status=env_status)
    except Exception as exc:
        return _blocked(packet, f"pre_submit_revalidation_failed:{exc.__class__.__name__}", env_status=env_status)

    with _SUBMIT_LOCK:
        try:
            reservation = repo.reserve_intent(packet)
        except Exception as exc:
            return _blocked(packet, f"execution_reservation_failed:{exc.__class__.__name__}", env_status=env_status)
        if reservation.get("status") == "conflict":
            return _blocked(packet, "execution_idempotency_conflict", env_status=env_status)

        intent_id = str(reservation.get("intent_id") or "")
        source_legs = _leg_map(packet_intent)
        existing_legs = repo.list_legs(intent_id)
        if existing_legs and all(str(leg.get("status") or "") in NON_RETRYABLE_LEG_STATES for leg in existing_legs):
            return {
                "schema_version": SCHEMA_VERSION,
                "status": "idempotent_replay",
                "reason": "existing_broker_lifecycle_returned_without_resubmit",
                "symbol": symbol,
                "side": side,
                "intent_id": intent_id,
                "submitted_orders": [],
                "legs": existing_legs,
                "can_submit_real_order": True,
                "live_submit_enabled": True,
                "env_status": env_status,
            }

        for stored_leg in repo.list_legs(intent_id):
            leg_key = str(stored_leg.get("leg_key") or "")
            current_status = str(stored_leg.get("status") or "")
            if current_status in NON_RETRYABLE_LEG_STATES:
                continue
            claimed = repo.claim_leg(intent_id, leg_key)
            if claimed is None:
                continue
            leg = source_legs.get(leg_key)
            if leg is None:
                repo.mark_submit_rejected(str(claimed.get("leg_id") or ""), "execution_leg_payload_missing", {"intent_id": intent_id})
                break
            expires_at = parse_time(packet.get("expires_at"))
            if expires_at is None or (now or datetime.now(timezone.utc)) >= expires_at:
                leg_errors = ["execution_packet_expired_before_leg"]
            else:
                leg_packet = {**packet, "intent": {**packet_intent, "orderLegs": [leg]}}
                try:
                    leg_check = (
                        snapshot_revalidator(leg_packet)
                        if snapshot_revalidator is not None
                        else revalidate_authoritative_snapshots(leg_packet, env=values)
                    )
                    leg_errors = list(leg_check.get("errors") or [])
                except Exception as exc:
                    leg_errors = [f"leg_market_data_revalidation_failed:{exc.__class__.__name__}"]
            if leg_errors:
                reason = ",".join(sorted(set(leg_errors)))
                repo.mark_submit_rejected(
                    str(claimed.get("leg_id") or ""), reason,
                    {"intent_id": intent_id, "leg_key": leg_key},
                )
                return {
                    "schema_version": SCHEMA_VERSION,
                    "status": "partial" if submitted else "blocked",
                    "reason": "leg_market_data_revalidation_failed",
                    "blocked_reasons": sorted(set(leg_errors)),
                    "symbol": symbol,
                    "side": side,
                    "intent_id": intent_id,
                    "submitted_orders": submitted,
                    "legs": repo.list_legs(intent_id),
                    "can_submit_real_order": True,
                    "live_submit_enabled": True,
                    "env_status": env_status,
                }
            quantity = int(leg.get("finlabQuantity") or leg.get("finlab_quantity") or 0)
            odd_lot = bool(leg.get("oddLot") if "oddLot" in leg else leg.get("odd_lot"))
            try:
                order_id = execution_gateway.submit_leg(
                    symbol=symbol,
                    side=side,
                    quantity=quantity,
                    price=price,
                    odd_lot=odd_lot,
                    exchange=exchange,
                    client_tag=str(claimed.get("client_tag") or ""),
                )
                ack = repo.mark_submit_ack(
                    str(claimed.get("leg_id") or ""),
                    order_id,
                    {
                        "intent_id": intent_id,
                        "leg_id": claimed.get("leg_id"),
                        "leg_key": leg_key,
                        "lot_type": claimed.get("lot_type"),
                    },
                )
                submitted.append(
                    {
                        "leg_id": claimed.get("leg_id"),
                        "lot_type": claimed.get("lot_type"),
                        "shares": claimed.get("requested_shares"),
                        "broker_quantity": quantity,
                        "odd_lot": odd_lot,
                        "broker_order_id": order_id,
                        "status": ack.get("status"),
                    }
                )
            except BrokerOrderRejected as exc:
                repo.mark_submit_rejected(
                    str(claimed.get("leg_id") or ""),
                    str(exc),
                    {"intent_id": intent_id, "leg_key": leg_key},
                )
                return {
                    "schema_version": SCHEMA_VERSION,
                    "status": "partial" if submitted else "rejected",
                    "reason": "broker_order_rejected",
                    "symbol": symbol,
                    "side": side,
                    "intent_id": intent_id,
                    "submitted_orders": submitted,
                    "legs": repo.list_legs(intent_id),
                    "can_submit_real_order": True,
                    "live_submit_enabled": True,
                    "env_status": env_status,
                }
            except Exception as exc:
                requested_shares = int(packet_intent.get("requestedShares") or 0)
                leg_shares = int(claimed.get("requested_shares") or 0)
                sensitive_numbers: list[int | float | None] = [
                    price,
                    quantity,
                    requested_shares,
                    leg_shares,
                    price * requested_shares if price and requested_shares else None,
                    price * leg_shares if price and leg_shares else None,
                    broker_truth.get("available_cash") if isinstance(broker_truth.get("available_cash"), (int, float)) else None,
                    broker_truth.get("position_shares") if isinstance(broker_truth.get("position_shares"), (int, float)) else None,
                ]
                diagnostic_detail = _sanitize_diagnostic_log(
                    str(exc),
                    values,
                    symbol=symbol,
                    numbers=sensitive_numbers,
                )
                diagnostic_trace = _sanitize_diagnostic_log(
                    traceback.format_exc(limit=2),
                    values,
                    symbol=symbol,
                    numbers=sensitive_numbers,
                )
                logger.error(
                    "[live-submit] broker submit outcome unknown intent_id=%s leg_key=%s error_code=%s error_type=%s detail=%s trace=%s",
                    intent_id,
                    leg_key,
                    SUBMIT_OUTCOME_UNKNOWN_ERROR_CODE,
                    exc.__class__.__name__,
                    diagnostic_detail,
                    diagnostic_trace,
                )
                repo.mark_submit_unknown(
                    str(claimed.get("leg_id") or ""),
                    SUBMIT_OUTCOME_UNKNOWN_ERROR_CODE,
                    {"intent_id": intent_id, "leg_key": leg_key},
                )
                return {
                    "schema_version": SCHEMA_VERSION,
                    "status": "unknown",
                    "reason": "broker_submit_outcome_unknown_reconciliation_required",
                    "error_code": SUBMIT_OUTCOME_UNKNOWN_ERROR_CODE,
                    "symbol": symbol,
                    "side": side,
                    "intent_id": intent_id,
                    "submitted_orders": submitted,
                    "legs": repo.list_legs(intent_id),
                    "can_submit_real_order": True,
                    "live_submit_enabled": True,
                    "env_status": env_status,
                }

        return {
            "schema_version": SCHEMA_VERSION,
            "status": "submitted",
            "reason": "broker_orders_acknowledged",
            "symbol": symbol,
            "side": side,
            "price": price,
            "intent_id": intent_id,
            "submitted_orders": submitted,
            "legs": repo.list_legs(intent_id),
            "can_submit_real_order": True,
            "live_submit_enabled": True,
            "env_status": env_status,
            "gateway_health": execution_gateway.health(),
        }
