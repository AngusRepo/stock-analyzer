"""One-shot IAM relay for signed live execution packets and read-only status."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any, Callable, Mapping
from urllib.parse import quote

import httpx

from services.broker_execution_contract import limit_price, parse_time, requested_shares, signature_valid
from services.execution_submission_control import (
    D1SubmissionControl,
    _accepts_kwarg,
    notify_control_unreadable_blocked,
    notify_trial_degraded_sell,
    order_path_read_timeout,
    unreadable_control_reason,
)
from services.execution_gateway_shadow_relay import _safe_gateway_url, _truthy, fetch_google_identity_token
from services.live_trial import (
    DEGRADED_SELL_ONLY_REASONS,
    TrialAuthorizationError,
    check_trial_window,
    is_trial_enabled,
    is_trial_scope,
    load_trial_authorization,
    trial_approval_scope,
)


def _config(env: Mapping[str, str]) -> tuple[str, str, str]:
    url = _safe_gateway_url(str(env.get("EXECUTION_GATEWAY_URL") or ""))
    token = str(env.get("EXECUTION_GATEWAY_SERVICE_TOKEN") or "").strip()
    audience = str(env.get("EXECUTION_GATEWAY_IAM_AUDIENCE") or url).strip()
    return url, token, audience


def _headers(identity_token: str, service_token: str, signature: str | None = None) -> dict[str, str]:
    headers = {
        "X-Serverless-Authorization": f"Bearer {identity_token}",
        "Authorization": f"Bearer {service_token}",
    }
    if signature is not None:
        headers["X-Execution-Signature"] = signature
        headers["Content-Type"] = "application/json"
    return headers


def _not_sent(reason: str) -> dict[str, Any]:
    """A relay block before the POST: nothing reached the gateway, so no intent was reserved."""
    return {"status": "blocked", "reason": reason, "blocked_before_reservation": True}


def relay_execution_live_submit(
    *,
    packet: Mapping[str, Any],
    signature: str | None,
    allow_live_submit: bool,
    env: Mapping[str, str] | None = None,
    identity_token_provider: Callable[[str], str] | None = None,
    post_fn: Callable[..., Any] = httpx.post,
    submission_control: Any | None = None,
    trial_authorization_loader: Callable[[], Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    values = env or os.environ
    if not _truthy(values.get("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED")):
        return _not_sent("execution_gateway_live_relay_disabled")
    if not allow_live_submit:
        return _not_sent("allow_live_submit_required")
    url, service_token, audience = _config(values)
    secret = str(values.get("LIVE_EXECUTION_HMAC_SECRET") or "")
    if not url or not service_token or not secret:
        return _not_sent("execution_gateway_live_relay_config_incomplete")
    if not signature_valid(packet, signature, secret):
        return _not_sent("execution_packet_signature_invalid")
    approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
    intent = packet.get("intent") if isinstance(packet.get("intent"), Mapping) else {}
    side = str(intent.get("side") or "").lower()
    trade_date = str(packet.get("trade_date") or intent.get("tradeDate") or "").strip() or None
    moment = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    trial_enabled = is_trial_enabled(values)
    trial_packet = str(approval.get("kind") or "").strip() == "trial" or is_trial_scope(approval.get("scope"))

    def _get_control() -> Any:
        return submission_control if submission_control is not None else D1SubmissionControl(
            env=values,
            read_timeout=order_path_read_timeout(values),
            trial_authorization_loader=trial_authorization_loader,
            service="controller",
        )

    def _read_control_state(ctrl: Any) -> Mapping[str, Any] | None:
        binding_fn = getattr(ctrl, "active_trial_binding", None)
        if callable(binding_fn):
            try:
                raw = binding_fn(fast_fail=True) if _accepts_kwarg(binding_fn, "fast_fail") else binding_fn()
                return raw if isinstance(raw, Mapping) else None
            except Exception:
                return None
        state_fn = getattr(ctrl, "state", None)
        if not callable(state_fn):
            return None
        try:
            raw = state_fn(fast_fail=True) if _accepts_kwarg(state_fn, "fast_fail") else state_fn()
        except Exception:
            return None
        return raw if isinstance(raw, Mapping) else None

    control: Any | None = None
    if trial_enabled or trial_packet:
        if not trial_enabled:
            return _not_sent("live_trial_disabled")
        if str(approval.get("kind") or "").strip() != "trial":
            return _not_sent("live_trial_approval_kind_required")
        try:
            trial_auth, trial_sha = load_trial_authorization(
                values,
                loader=trial_authorization_loader,
                service="controller",
                now=moment,
            )
        except TrialAuthorizationError as exc:
            degraded_sell_ok = False
            if side == "sell" and exc.reason in DEGRADED_SELL_ONLY_REASONS:
                try:
                    control = _get_control()
                    ctrl_state = _read_control_state(control)
                except Exception:
                    ctrl_state = None
                if (
                    isinstance(ctrl_state, Mapping)
                    and ctrl_state.get("status") == "live_submission_open"
                    and ctrl_state.get("authorization_kind") == "trial"
                    and ctrl_state.get("trial_phase") == "degraded_sell_only"
                    and is_trial_scope(approval.get("scope"))
                    and str(approval.get("scope") or "").strip() == str(ctrl_state.get("trial_approval_scope") or "").strip()
                    and str(approval.get("trial_authorization_sha256") or "").strip().lower()
                    == str(ctrl_state.get("trial_authorization_sha256") or "").strip().lower()
                ):
                    degraded_sell_ok = True
                    notifier = getattr(control, "notify_trial_degraded_sell", None)
                    if callable(notifier):
                        notifier(exc.reason, side=side, trading_date=trade_date)
                    else:
                        notify_trial_degraded_sell(
                            reason=exc.reason,
                            side=side,
                            trading_date=trade_date,
                            now=moment,
                            env=values,
                        )
            if not degraded_sell_ok:
                return _not_sent(exc.reason)
        else:
            degraded_sell_packet = (
                side == "sell"
                and str(approval.get("degraded_sell_only_reason") or "").strip() in DEGRADED_SELL_ONLY_REASONS
            )
            scope_and_sha_ok = (
                str(approval.get("scope") or "").strip() == trial_approval_scope(trial_sha)
                and str(approval.get("trial_authorization_sha256") or "").strip().lower() == trial_sha
            )
            if degraded_sell_packet:
                if not scope_and_sha_ok:
                    return _not_sent("live_trial_approval_mismatch")
            elif (
                not scope_and_sha_ok
                or approval.get("degraded_sell_only_reason") is not None
                or str(approval.get("controller_release_sha") or "").strip() != trial_auth["controller_release_sha"]
                or str(approval.get("gateway_release_sha") or "").strip() != trial_auth["gateway_release_sha"]
            ):
                return _not_sent("live_trial_approval_mismatch")
            window_err = check_trial_window(trial_auth, now=moment, side=side)
            if window_err:
                return _not_sent(window_err)
            if side == "buy":
                notional = requested_shares(intent) * limit_price(intent)
                if notional <= 0 or notional > float(trial_auth["max_single_order_twd"]):
                    return _not_sent("trial_single_order_cap_exceeded")
    else:
        scope = str(values.get("LIVE_TRADING_APPROVAL_SCOPE") or "").strip()
        expiry = parse_time(values.get("LIVE_TRADING_APPROVAL_EXPIRES_AT"))
        if not scope or is_trial_scope(scope) or approval.get("scope") != scope or expiry is None or expiry <= moment:
            return _not_sent("live_trading_approval_unavailable")
    # R17 controller lock: the durable pause/resume chain must read open.
    try:
        if control is None:
            control = _get_control()
        if hasattr(control, "closed_reason_for_side"):
            fn = control.closed_reason_for_side
            closed = fn(side, trading_date=trade_date) if _accepts_kwarg(fn, "trading_date") else fn(side)
        else:
            closed = control.closed_reason()
    except Exception:
        closed = "live_submission_control_unavailable"
    if closed is not None:
        if unreadable_control_reason(str(closed)) is not None:
            notifier = getattr(control, "notify_blocked_if_unreadable", None)
            if callable(notifier):
                notifier(str(closed), side=side or None, trading_date=trade_date)
            else:
                notify_control_unreadable_blocked(
                    reason=str(closed),
                    side=side or None,
                    trading_date=trade_date,
                    env=values,
                )
        return _not_sent(str(closed))
    try:
        identity_token = (identity_token_provider or fetch_google_identity_token)(audience)
        timeout = max(0.25, min(float(values.get("EXECUTION_GATEWAY_LIVE_TIMEOUT_SECONDS") or 3.5), 4.5))
        # Never retry this POST: a timeout or 5xx can follow a successful broker order.
        response = post_fn(
            f"{url}/v1/execute",
            headers=_headers(identity_token, service_token, signature),
            json={"packet": dict(packet), "allow_live_submit": True},
            timeout=timeout,
        )
        if int(response.status_code) >= 500:
            return {"status": "unknown", "reason": "execution_gateway_response_unknown_reconciliation_required"}
        payload = response.json()
        if int(response.status_code) != 200:
            return {"status": "error", "reason": f"execution_gateway_http_{response.status_code}"}
        if not isinstance(payload, Mapping):
            return {"status": "unknown", "reason": "execution_gateway_response_invalid_reconciliation_required"}
        return dict(payload)
    except Exception as exc:
        return {
            "status": "unknown",
            "reason": "execution_gateway_response_unknown_reconciliation_required",
            "error_type": exc.__class__.__name__,
        }


def relay_execution_live_status(
    idempotency_key: str,
    *,
    env: Mapping[str, str] | None = None,
    identity_token_provider: Callable[[str], str] | None = None,
    get_fn: Callable[..., Any] = httpx.get,
) -> dict[str, Any]:
    """Read-only recovery remains available after the submit switch is closed."""
    values = env or os.environ
    url, service_token, audience = _config(values)
    if not url or not service_token or not 16 <= len(idempotency_key.strip()) <= 200:
        return {"status": "blocked", "reason": "execution_gateway_live_status_config_incomplete"}
    try:
        identity_token = (identity_token_provider or fetch_google_identity_token)(audience)
        response = get_fn(
            f"{url}/v1/intents/{quote(idempotency_key.strip(), safe='')}",
            headers=_headers(identity_token, service_token),
            timeout=2.5,
        )
        try:
            payload = response.json()
        except Exception:
            payload = None
        code = int(response.status_code)
        if code != 200:
            detail = ""
            if isinstance(payload, Mapping):
                detail = str(payload.get("detail") or payload.get("reason") or payload.get("message") or "").strip()
            else:
                detail = str(getattr(response, "text", "") or "").strip()
            out: dict[str, Any] = {
                "status": "error",
                "reason": f"execution_gateway_status_http_{code}",
                "http_status": code,
            }
            if detail:
                out["detail"] = detail[:300]
            return out
        return dict(payload) if isinstance(payload, Mapping) else {"status": "unknown", "reason": "execution_gateway_status_invalid"}
    except Exception as exc:
        return {"status": "unknown", "reason": "execution_gateway_status_unavailable", "error_type": exc.__class__.__name__}
