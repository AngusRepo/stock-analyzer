"""Fail-closed StockVision execution packet -> persistent Shioaji gateway."""

from __future__ import annotations

import os
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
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
from services.execution_submission_control import (
    _accepts_kwarg,
    notify_control_unreadable_blocked,
    notify_trial_degraded_sell,
    unreadable_control_reason,
)
from services.finlab_execution_gateway import BrokerOrderRejected, LiveSubmissionBlocked, PersistentFinlabExecutionGateway
from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots
from services.finlab_execution_preview_service import validate_stockvision_execution_intent
from services.finlab_sinopac_l5_market_data import l5_market_data_env_status
from services.live_gateway_backfill_adapter import redact_labeled_text
from services.live_config import buy_cash_required, live_limits, load_live_config, load_trading_fees
from services.live_ledger import PAUSE_CHECK_TIMEOUT_SECONDS, LiveLedger, TW, evaluate_live_drawdown_pause
from services.live_trial import (
    DEGRADED_SELL_ONLY_REASONS,
    TrialAuthorizationError,
    check_trial_buy_caps,
    check_trial_window,
    is_trial_enabled,
    is_trial_scope,
    load_trial_authorization,
    matches_degraded_sell_approval,
    trial_approval_scope,
)


SCHEMA_VERSION = "finlab-live-submit-service-v2"
SENSITIVE_ENV_KEYS = [
    "SHIOAJI_API_KEY",
    "SHIOAJI_SECRET_KEY",
    "SHIOAJI_API_SECRET",
    "SHIOAJI_CERT_PERSON_ID",
    "SHIOAJI_CERT_PASSWORD",
    "SHIOAJI_ACCOUNT_ID",
    "LIVE_EXECUTION_HMAC_SECRET",
]
_SUBMIT_LOCK = threading.RLock()


def _truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "enabled", "on"}


def _pre_reserve_min_ttl_seconds(env: Mapping[str, str]) -> float:
    """CR r4 F1(1): minimum remaining packet TTL right before reserve_intent.
    If insufficient margin remains, reject as pre-reserve block so intake retries same day."""
    raw = str(env.get("LIVE_EXECUTION_PRE_RESERVE_MIN_TTL_SECONDS") or "").strip()
    if raw:
        try:
            val = float(raw)
            if val >= 0:
                return min(val, 4.0)
        except ValueError:
            pass
    return 0.5


def _reject_unclaimed_reserved_legs(
    repo: BrokerExecutionRepository,
    intent_id: str,
    reason: str,
) -> None:
    """Mark any remaining un-claimed RESERVED legs of intent_id as REJECTED so post-reserve
    abort leaves zero hanging RESERVED legs and makes all-rejected detection unambiguous."""
    for leg in repo.list_legs(intent_id):
        if str(leg.get("status") or "").upper() == "RESERVED" and not str(leg.get("broker_order_id") or "").strip():
            repo.mark_submit_rejected(
                str(leg.get("leg_id") or ""),
                reason,
                {"intent_id": intent_id, "leg_key": leg.get("leg_key")},
            )


def _sanitize(text: str, env: Mapping[str, str]) -> str:
    sanitized = text
    for key in SENSITIVE_ENV_KEYS:
        value = env.get(key)
        if value and len(value) >= 3:
            sanitized = sanitized.replace(value, "***")
    return redact_labeled_text(sanitized)


def _blocked(
    packet: Mapping[str, Any] | None,
    reasons: str | list[str],
    *,
    env_status: dict[str, Any] | None = None,
    before_reservation: bool = True,
) -> dict[str, Any]:
    """A block before any intent was reserved. Only those set blocked_before_reservation=True,
    the one answer that lets the Live intake treat the order as never sent (Wei 10/29)."""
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
        "blocked_before_reservation": before_reservation,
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


def run_finlab_live_submit(**kwargs: Any) -> dict[str, Any]:
    """Gateway submit. A block marked blocked_before_reservation keeps that mark only while no
    intent exists for the packet's key: a replayed key may already have legs at the broker.
    If that cannot be read (or no repository was given), the mark is dropped and the Live
    intake only reconciles."""
    result = _submit(**kwargs)
    if result.get("blocked_before_reservation") is True:
        packet, repo = kwargs.get("packet"), kwargs.get("repository")
        key = str(packet.get("idempotency_key") or "") if isinstance(packet, Mapping) else ""
        try:
            exists = repo is None or (bool(key) and repo.find_intent(key) is not None)
        except Exception:
            exists = True
        if exists:
            result["blocked_before_reservation"] = False
    return result


def _read_control_state(execution_gateway: Any) -> Mapping[str, Any] | None:
    control = getattr(execution_gateway, "submission_control", None)
    binding_fn = getattr(control, "active_trial_binding", None)
    if callable(binding_fn):
        try:
            raw = binding_fn(fast_fail=True) if _accepts_kwarg(binding_fn, "fast_fail") else binding_fn()
            return raw if isinstance(raw, Mapping) else None
        except Exception:
            return None
    state_fn = getattr(control, "state", None)
    if not callable(state_fn):
        return None
    try:
        raw = state_fn(fast_fail=True) if _accepts_kwarg(state_fn, "fast_fail") else state_fn()
    except Exception:
        return None
    return raw if isinstance(raw, Mapping) else None


def _emit_trial_degraded_alert(
    execution_gateway: Any,
    *,
    reason: str,
    side: str,
    trading_date: str,
    now: datetime,
    env: Mapping[str, str],
    order_key: str | None = None,
) -> None:
    control = getattr(execution_gateway, "submission_control", None)
    notifier = getattr(control, "notify_trial_degraded_sell", None)
    if callable(notifier):
        if _accepts_kwarg(notifier, "order_key"):
            notifier(reason, side=side, trading_date=trading_date, order_key=order_key)
        else:
            notifier(reason, side=side, trading_date=trading_date)
    else:
        notify_trial_degraded_sell(
            reason=reason,
            side=side,
            trading_date=trading_date,
            now=now,
            env=env,
            order_key=order_key,
        )


def _submit(
    *,
    packet: Mapping[str, Any] | None = None,
    signature: str | None = None,
    allow_live_submit: bool = False,
    env: Mapping[str, str] | None = None,
    repository: BrokerExecutionRepository | None = None,
    gateway: PersistentFinlabExecutionGateway | None = None,
    risk_loader: Callable[[], Mapping[str, Any] | None] | None = None,
    live_config_loader: Callable[[], Mapping[str, Any] | None] | None = None,
    fees_loader: Callable[[], Mapping[str, Any] | None] | None = None,
    snapshot_revalidator: Callable[[Mapping[str, Any]], Mapping[str, Any]] | None = None,
    now: datetime | Callable[[], datetime] | None = None,
    trial_authorization_loader: Callable[[], Any] | None = None,
    live_ledger: Any = None,
    is_holiday: Callable[[str], bool] | None = None,
    # Legacy input is retained only to return an explicit fail-closed reason.
    intent: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    values = env or os.environ
    current_now = (lambda: now()) if callable(now) else ((lambda: now) if now is not None else (lambda: datetime.now(timezone.utc)))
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
        idem_key = str(packet.get("idempotency_key") or "")
        trade_date = str(packet.get("trade_date") or packet_intent.get("tradeDate") or "")
        side = str(packet_intent.get("side") or "").lower()
        # Latency optimization (Card #162 11:42 TW): combine find_intent + daily_side_order_count
        # into 1 D1 RTT when repo supports pre_submit_intent_stats (saves 240ms post-sign).
        stats_fn = getattr(repo, "pre_submit_intent_stats", None)
        if callable(stats_fn):
            key_exists, daily_count = stats_fn(idem_key, trade_date, side)
            if key_exists:
                daily_count = max(0, daily_count - 1)
        else:
            existing = repo.find_intent(idem_key)
            daily_count = repo.daily_side_order_count(trade_date, side)
            if existing is not None:
                daily_count = max(0, daily_count - 1)
        # Parallelize the 3 independent default KV reads (risk/live/fees) to save 2 KV RTTs (~480ms).
        if risk_loader is None and live_config_loader is None and fees_loader is None:
            with ThreadPoolExecutor(max_workers=3) as pool:
                f_risk = pool.submit(_default_risk_loader)
                f_live = pool.submit(load_live_config)
                f_fees = pool.submit(load_trading_fees)
                risk_config = f_risk.result()
                live_config = f_live.result()
                fees = f_fees.result()
        else:
            risk_config = (risk_loader or _default_risk_loader)()
            live_config = (live_config_loader or load_live_config)()
            fees = (fees_loader or load_trading_fees)()
    except Exception as exc:
        return _blocked(packet, f"execution_control_plane_unavailable:{exc.__class__.__name__}", env_status=env_status)

    pre_control_state: Mapping[str, Any] | None = None
    trial_enabled_now = is_trial_enabled(values)
    packet_approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
    trial_packet_now = str(packet_approval.get("kind") or "").strip() == "trial" or is_trial_scope(packet_approval.get("scope"))
    if side == "sell" and (trial_enabled_now or trial_packet_now):
        pre_control_state = _read_control_state(gateway)

    packet_errors = validate_execution_packet(
        packet,
        signature=signature,
        env=values,
        risk_config=risk_config,
        daily_side_order_count=daily_count,
        live_config=live_config,
        fees=fees,
        now=current_now(),
        trial_authorization_loader=trial_authorization_loader,
        service="gateway",
        degraded_sell_control=pre_control_state,
    )
    if packet_errors:
        return _blocked(packet, packet_errors, env_status=env_status)
    # Valid here: validate_execution_packet already refused any config error.
    validated_live_config, _ = live_limits(live_config, values)
    trial_mode = validated_live_config["mode"] == "paper" and (
        trial_enabled_now or (side == "sell" and matches_degraded_sell_approval(pre_control_state, packet_approval))
    )

    execution_gateway = gateway
    symbol = str(packet_intent.get("symbol") or "")
    side = str(packet_intent.get("side") or "").lower()
    expected_auth_kind = "trial" if trial_mode else "formal"

    def _call_assert_allowed() -> None:
        fn = execution_gateway.assert_live_submission_allowed
        assert_kwargs: dict[str, Any] = {}
        if _accepts_kwarg(fn, "side"):
            assert_kwargs["side"] = side
        if _accepts_kwarg(fn, "trading_date"):
            assert_kwargs["trading_date"] = trade_date
        accepts_kind = _accepts_kwarg(fn, "expected_kind")
        if accepts_kind:
            assert_kwargs["expected_kind"] = expected_auth_kind
        fn(**assert_kwargs)
        # Fallback for stub gateways that expose submission_control.state() without expected_kind kwarg.
        if not accepts_kind:
            ctrl = getattr(execution_gateway, "submission_control", None)
            state_fn = getattr(ctrl, "state", None)
            if callable(state_fn):
                ctrl_state = state_fn(fast_fail=True) if _accepts_kwarg(state_fn, "fast_fail") else state_fn()
                if isinstance(ctrl_state, Mapping) and ctrl_state.get("status") == "live_submission_open":
                    actual_kind = str(ctrl_state.get("authorization_kind") or "").strip() or "formal"
                    if actual_kind != expected_auth_kind:
                        raise LiveSubmissionBlocked("live_submission_paused:live_trial_formal_authorization_mismatch")

    try:
        _call_assert_allowed()
    except LiveSubmissionBlocked as exc:
        if unreadable_control_reason(str(exc)) is not None and not _accepts_kwarg(
            execution_gateway.assert_live_submission_allowed, "trading_date"
        ):
            notify_control_unreadable_blocked(
                reason=str(exc),
                side=side,
                trading_date=trade_date,
                now=current_now(),
                env=values,
            )
        return _blocked(packet, str(exc), env_status=env_status)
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
        required_cash = buy_cash_required(int(packet_intent.get("requestedShares") or 0), price, fees)
        if side == "buy" and (required_cash is None
                              or float(actual_broker_truth.get("available_cash") or 0) < required_cash):
            broker_errors.append("broker_cash_insufficient_at_submit")
        if broker_errors:
            return _blocked(packet, broker_errors, env_status=env_status)
    except Exception as exc:
        return _blocked(packet, f"pre_submit_revalidation_failed:{exc.__class__.__name__}", env_status=env_status)

    trial_degraded_alert: str | None = None
    order_key = str(packet.get("idempotency_key") or "").strip() or None
    final_response: dict[str, Any] | None = None

    def _assert_allowed_in_lock() -> None:
        _call_assert_allowed()

    # Card #963 W4 + CR r1 F5: Drawdown buy-pause check runs OUTSIDE _SUBMIT_LOCK with fast_fail=True
    # and a bounded 1.5s total timeout so a slow/busy ledger DB NEVER stalls stop-loss sells waiting
    # on _SUBMIT_LOCK. Sells & stop-losses (side == 'sell') NEVER enter this check.
    if side == "buy" and validated_live_config["pause"]["enabled"] is True:
        active_ledger = live_ledger
        if active_ledger is None:
            try:
                active_ledger = LiveLedger(
                    fast_fail=True,
                    read_timeout=PAUSE_CHECK_TIMEOUT_SECONDS,
                )
            except Exception:
                active_ledger = None
        holiday_fn = is_holiday
        if holiday_fn is None:
            from services import kv_client

            def holiday_fn(day_str: str) -> bool:
                return bool(kv_client.get(f"holiday:{day_str}", timeout=1.0, strict=True))

        pause_day = trade_date or current_now().astimezone(TW).date().isoformat()
        pause_eval = evaluate_live_drawdown_pause(
            live_config=validated_live_config,
            ledger=active_ledger,
            today=pause_day,
            side="buy",
            is_holiday=holiday_fn,
            total_timeout_seconds=PAUSE_CHECK_TIMEOUT_SECONDS,
        )
        if not pause_eval["allowed"]:
            return _blocked(packet, str(pause_eval["reason"] or "live_pause_buy_blocked"), env_status=env_status)

    with _SUBMIT_LOCK:
        if trial_mode:
            # SPEC 附錄：試單 Rule 3 + Wei 12/25 & 12/26 AQ (CR r2 F1/F2):
            # Re-check authorization and all 3 caps right before reserve/submit; reject without shrinking.
            # In degraded sell-only mode, ONLY record alert intent here — NEVER call Discord before submit_leg!
            lock_now = current_now()
            approval = packet.get("approval") if isinstance(packet.get("approval"), Mapping) else {}
            if not trial_enabled_now:
                if side != "sell":
                    return _blocked(packet, "live_trial_disabled", env_status=env_status)
                try:
                    _assert_allowed_in_lock()
                except LiveSubmissionBlocked as blocked_exc:
                    return _blocked(packet, str(blocked_exc), env_status=env_status)
                lock_control = _read_control_state(execution_gateway)
                if matches_degraded_sell_approval(lock_control, approval):
                    trial_degraded_alert = str((lock_control or {}).get("reason") or "live_trial_disabled")
                else:
                    return _blocked(packet, "live_trial_disabled", env_status=env_status)
            else:
                try:
                    trial_auth, trial_sha = load_trial_authorization(
                        values,
                        loader=trial_authorization_loader,
                        service="gateway",
                        now=lock_now,
                    )
                except TrialAuthorizationError as exc:
                    degraded_sell_ok = False
                    if side == "sell" and exc.reason in DEGRADED_SELL_ONLY_REASONS:
                        try:
                            _assert_allowed_in_lock()
                        except LiveSubmissionBlocked as blocked_exc:
                            return _blocked(packet, str(blocked_exc), env_status=env_status)
                        lock_control = _read_control_state(execution_gateway)
                        if matches_degraded_sell_approval(lock_control, approval):
                            degraded_sell_ok = True
                            trial_degraded_alert = str((lock_control or {}).get("reason") or exc.reason)
                    if not degraded_sell_ok:
                        return _blocked(packet, exc.reason, env_status=env_status)
                else:
                    scope_and_sha_ok = (
                        str(approval.get("scope") or "").strip() == trial_approval_scope(trial_sha)
                        and str(approval.get("trial_authorization_sha256") or "").strip().lower() == trial_sha
                    )
                    if not scope_and_sha_ok:
                        if side == "sell":
                            try:
                                _assert_allowed_in_lock()
                            except LiveSubmissionBlocked as blocked_exc:
                                return _blocked(packet, str(blocked_exc), env_status=env_status)
                            lock_control = _read_control_state(execution_gateway)
                            if matches_degraded_sell_approval(lock_control, approval):
                                trial_degraded_alert = str(
                                    (lock_control or {}).get("reason") or "trial_authorization_changed_since_resume"
                                )
                            else:
                                return _blocked(packet, "live_trial_approval_mismatch", env_status=env_status)
                        else:
                            return _blocked(packet, "trial_authorization_changed_since_resume", env_status=env_status)
                    else:
                        window_err = check_trial_window(trial_auth, now=lock_now, side=side)
                        if window_err:
                            return _blocked(packet, window_err, env_status=env_status)
                        if side == "sell":
                            pkt_degraded = str(approval.get("degraded_sell_only_reason") or "").strip()
                            if pkt_degraded in DEGRADED_SELL_ONLY_REASONS:
                                trial_degraded_alert = pkt_degraded
                        if side == "buy":
                            key_str = str(packet.get("idempotency_key") or "")
                            try:
                                scope_str = trial_approval_scope(trial_sha)
                                if _accepts_kwarg(repo.scope_buy_notional, "start_date"):
                                    cumulative_buy = float(
                                        repo.scope_buy_notional(
                                            scope_str,
                                            exclude_key=key_str,
                                            start_date=str(trial_auth["start_date"]),
                                        )
                                    )
                                else:
                                    cumulative_buy = float(repo.scope_buy_notional(scope_str, exclude_key=key_str))
                                open_buy_syms = list(
                                    repo.open_buy_symbols(str(packet.get("trade_date") or ""), exclude_key=key_str)
                                )
                            except Exception:
                                return _blocked(packet, "trial_cumulative_buy_unreadable", env_status=env_status)
                            raw_held = actual_broker_truth.get("held_symbols")
                            if not isinstance(raw_held, (list, tuple, set)) or any(not isinstance(item, str) for item in raw_held):
                                return _blocked(packet, "trial_held_symbols_unavailable", env_status=env_status)
                            cap_err = check_trial_buy_caps(
                                trial_auth,
                                symbol=symbol,
                                order_notional_twd=int(packet_intent.get("requestedShares") or 0) * price,
                                cumulative_buy_twd=cumulative_buy,
                                held_symbols=set(raw_held) | set(open_buy_syms),
                            )
                            if cap_err:
                                return _blocked(packet, cap_err, env_status=env_status)
        if side == "sell":
            exclude_key = str(packet.get("idempotency_key") or "")
            requested_shares = int(packet_intent.get("requestedShares") or 0)
            # Under the submit lock, so two concurrent sells cannot both count the same shares.
            # Wei 2026-12-26 AQ:
            # 1) Zero system buy record -> NEVER sell (system_ledger_no_buy_record_at_submit).
            # 2) Sell cap uses broker actual holdings minus open sells (from the same shared
            #    ledger function as intake), so an under-counted ledger (late buy fill / failed
            #    fill write) never blocks a stop-loss!
            try:
                now_utc = current_now()
                ledger_fn = getattr(repo, "system_position_ledger", None)
                if type(repo) is D1BrokerExecutionRepository:
                    # Single D1 round-trip returning both has_system_buy and open_sell_shares.
                    ledger = repo.system_position_ledger(
                        symbol, exclude_key=exclude_key, today=trade_date, now=now_utc
                    )
                    open_sells = int(ledger["open_sell_shares"])
                    has_system_buy = bool(ledger["has_system_buy"])
                else:
                    open_sells = int(repo.open_sell_shares(trade_date, symbol, exclude_key=exclude_key))
                    if callable(ledger_fn):
                        try:
                            ledger = ledger_fn(symbol, exclude_key=exclude_key, today=trade_date, now=now_utc)
                        except TypeError:
                            ledger = ledger_fn(symbol, exclude_key=exclude_key)
                        has_system_buy = bool(ledger.get("has_system_buy"))
                    else:
                        has_system_buy = int(repo.system_sellable_shares(symbol, exclude_key=exclude_key)) > 0
            except Exception as exc:
                final_response = _blocked(packet, f"pre_submit_revalidation_failed:{exc.__class__.__name__}",
                                          env_status=env_status)
            else:
                if not has_system_buy:
                    final_response = _blocked(packet, "system_ledger_no_buy_record_at_submit", env_status=env_status)
                elif int(actual_broker_truth.get("position_shares") or 0) - int(open_sells) < requested_shares:
                    final_response = _blocked(packet, "broker_position_insufficient_at_submit", env_status=env_status)

        # CR r4 F1(1): re-check remaining packet TTL right before reserving the intent,
        # AFTER trial's and sell's in-lock reads so their latency is covered!
        if final_response is None:
            pre_reserve_expires = parse_time(packet.get("expires_at"))
            min_pre_reserve_ttl = _pre_reserve_min_ttl_seconds(values)
            if pre_reserve_expires is None or (pre_reserve_expires - current_now()).total_seconds() <= min_pre_reserve_ttl:
                final_response = _blocked(packet, "execution_packet_expired_before_reserve", env_status=env_status)

        if final_response is None:
            try:
                reservation = repo.reserve_intent(packet)
            except Exception as exc:
                final_response = _blocked(packet, f"execution_reservation_failed:{exc.__class__.__name__}", env_status=env_status,
                                          before_reservation=False)  # the reservation write may have landed
            else:
                if reservation.get("status") == "conflict":
                    final_response = _blocked(packet, "execution_idempotency_conflict", env_status=env_status,
                                              before_reservation=False)  # this key already has an intent

        if final_response is None:
            intent_id = str(reservation.get("intent_id") or "")
            generated_at = parse_time(packet.get("generated_at"))
            source_legs = _leg_map(packet_intent)
            existing_legs = repo.list_legs(intent_id)
            if existing_legs and all(str(leg.get("status") or "") in NON_RETRYABLE_LEG_STATES for leg in existing_legs):
                final_response = {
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

        if final_response is None:
            for stored_leg in existing_legs:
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
                if expires_at is None or current_now() >= expires_at:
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
                    _reject_unclaimed_reserved_legs(repo, intent_id, reason)
                    final_legs = repo.list_legs(intent_id)
                    final_response = {
                        "schema_version": SCHEMA_VERSION,
                        "status": "partial" if submitted else "blocked",
                        "reason": "leg_market_data_revalidation_failed",
                        "blocked_reasons": sorted(set(leg_errors)),
                        "symbol": symbol,
                        "side": side,
                        "intent_id": intent_id,
                        "submitted_orders": submitted,
                        "legs": final_legs,
                        "can_submit_real_order": True,
                        "live_submit_enabled": True,
                        "env_status": env_status,
                    }
                    break
                quantity = int(leg.get("finlabQuantity") or leg.get("finlab_quantity") or 0)
                odd_lot = bool(leg.get("oddLot") if "oddLot" in leg else leg.get("odd_lot"))
                try:
                    submit_kwargs: dict[str, Any] = {
                        "symbol": symbol,
                        "side": side,
                        "quantity": quantity,
                        "price": price,
                        "odd_lot": odd_lot,
                        "exchange": exchange,
                        "client_tag": str(claimed.get("client_tag") or ""),
                        "expires_at": expires_at,
                        "trading_date": trade_date,
                    }
                    if now is not None:
                        submit_kwargs["now"] = current_now
                    if _accepts_kwarg(execution_gateway.submit_leg, "expected_kind"):
                        submit_kwargs["expected_kind"] = expected_auth_kind
                    order_id = execution_gateway.submit_leg(**submit_kwargs)
                    submitted_at = current_now()
                    leg_sign_to_submit_ms = (
                        round(max(0.0, (submitted_at - generated_at).total_seconds() * 1000.0), 2)
                        if generated_at is not None and generated_at.tzinfo is not None and submitted_at.tzinfo is not None
                        else None
                    )
                    ack = repo.mark_submit_ack(
                        str(claimed.get("leg_id") or ""),
                        order_id,
                        {
                            "intent_id": intent_id,
                            "leg_id": claimed.get("leg_id"),
                            "leg_key": leg_key,
                            "lot_type": claimed.get("lot_type"),
                            "sign_to_submit_ms": leg_sign_to_submit_ms,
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
                            "sign_to_submit_ms": leg_sign_to_submit_ms,
                        }
                    )
                except BrokerOrderRejected as exc:
                    repo.mark_submit_rejected(
                        str(claimed.get("leg_id") or ""),
                        str(exc),
                        {"intent_id": intent_id, "leg_key": leg_key},
                    )
                    _reject_unclaimed_reserved_legs(repo, intent_id, str(exc))
                    final_legs = repo.list_legs(intent_id)
                    final_response = {
                        "schema_version": SCHEMA_VERSION,
                        "status": "partial" if submitted else ("blocked" if isinstance(exc, LiveSubmissionBlocked) else "rejected"),
                        "reason": str(exc) if isinstance(exc, LiveSubmissionBlocked) else "broker_order_rejected",
                        "blocked_reasons": [str(exc)] if isinstance(exc, LiveSubmissionBlocked) else [],
                        "symbol": symbol,
                        "side": side,
                        "intent_id": intent_id,
                        "submitted_orders": submitted,
                        "legs": final_legs,
                        "can_submit_real_order": not isinstance(exc, LiveSubmissionBlocked),
                        "live_submit_enabled": True,
                        "env_status": env_status,
                    }
                    break
                except Exception as exc:
                    error = _sanitize(f"{exc.__class__.__name__}:{exc}", values)
                    repo.mark_submit_unknown(
                        str(claimed.get("leg_id") or ""),
                        error,
                        {"intent_id": intent_id, "leg_key": leg_key},
                    )
                    final_response = {
                        "schema_version": SCHEMA_VERSION,
                        "status": "unknown",
                        "reason": "broker_submit_outcome_unknown_reconciliation_required",
                        "symbol": symbol,
                        "side": side,
                        "intent_id": intent_id,
                        "submitted_orders": submitted,
                        "legs": repo.list_legs(intent_id),
                        "can_submit_real_order": True,
                        "live_submit_enabled": True,
                        "env_status": env_status,
                        "error_type": exc.__class__.__name__,
                        "error": error,
                        "trace_tail": _sanitize(traceback.format_exc(limit=2), values),
                    }
                    break

        if final_response is None:
            latencies = [float(item["sign_to_submit_ms"]) for item in submitted if item.get("sign_to_submit_ms") is not None]
            final_response = {
                "schema_version": SCHEMA_VERSION,
                "status": "submitted",
                "reason": "broker_orders_acknowledged",
                "symbol": symbol,
                "side": side,
                "price": price,
                "intent_id": intent_id,
                "submitted_orders": submitted,
                "legs": repo.list_legs(intent_id),
                "sign_to_submit_ms": max(latencies) if latencies else None,
                "can_submit_real_order": True,
                "live_submit_enabled": True,
                "env_status": env_status,
                "gateway_health": execution_gateway.health(),
            }

    # CR r2 F1: emit degraded Discord alert strictly AFTER submission finishes AND outside _SUBMIT_LOCK
    # (whether submission succeeded or failed).
    if trial_degraded_alert is not None:
        _emit_trial_degraded_alert(
            execution_gateway,
            reason=trial_degraded_alert,
            side=side,
            trading_date=trade_date,
            now=current_now(),
            env=values,
            order_key=order_key,
        )
        final_response["trial_degraded_alert"] = trial_degraded_alert
        final_response["trial_degraded_alert_attempted"] = True
    return final_response
