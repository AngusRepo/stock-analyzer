"""One Live intake pass with the production readers (R21, L0 B pull).

Composes run_live_intake from: committed Paper orders and their sizing rows (D1PaperReader,
deadline per Wei 10/30 A), KV trading:live_config / trading:config fees / trading:risk_config /
holiday:<date>, the R17 submission-control chain, the gateway read routes (GatewayLiveMarket)
and the live relay. The caller (the L0 cron seam, after W-REL) passes allow_live_submit and
turns each summary["warnings"] entry into console.warn, and into an ops log unless the entry
says ops_log=False. Without allow_live_submit, or with an empty env, the pass reads nothing
and records no row; once it runs, rows are recorded under the R21 rules even when the locks
keep them from being sent.
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from services.live_intake import SUMMARY_LISTS, run_live_intake

TW = ZoneInfo("Asia/Taipei")


def _kv_json(key: str) -> Any:
    from services import kv_client

    return kv_client.get_json(key, default=None, timeout=3.0, strict=True)


def _holiday(key: str) -> Any:
    from services import kv_client

    return kv_client.get(key, timeout=3.0, strict=True)


def _early(status: str, reason: str) -> dict[str, Any]:
    """A pass that stopped before run_live_intake: the same summary keys, all empty."""
    return {**{key: [] for key in SUMMARY_LISTS}, "status": status, "reason": reason}


def trading_day_confirmed(now: datetime, read_holiday: Callable[[str], Any]) -> bool:
    """Weekday and no truthy holiday:<date> KV value (the Worker owner); a failed read is not a trading day."""
    day = now.astimezone(TW)
    if day.weekday() >= 5:
        return False
    try:
        return not read_holiday("holiday:" + day.date().isoformat())
    except Exception:
        return False


def prior_trading_day(now: datetime, read_holiday: Callable[[str], Any]) -> str:
    """Last trading day before today (Taiwan); an unreadable holiday raises, so no trim is retried on a guess."""
    day = now.astimezone(TW).date()
    for back in range(1, 31):
        candidate = day - timedelta(days=back)
        if candidate.weekday() < 5 and not read_holiday("holiday:" + candidate.isoformat()):
            return candidate.isoformat()
    raise ValueError("prior_trading_day_missing")


def run_live_intake_pass(
    *,
    allow_live_submit: bool,
    now: datetime | None = None,
    clock: Callable[[], datetime] | None = None,
    env: Mapping[str, str] | None = None,
    kv_json: Callable[[str], Any] = _kv_json,
    read_holiday: Callable[[str], Any] = _holiday,
    reader: Any = None,
    repository: Any = None,
    control: Any = None,
    execution_repository: Any = None,
    market_factory: Callable[..., Any] | None = None,
    relay: Callable[[Mapping[str, Any], str], Mapping[str, Any]] | None = None,
    status: Callable[[str], Mapping[str, Any]] | None = None,
    warn: Callable[[str, Mapping[str, Any]], None] | None = None,
    trial_authorization_loader: Callable[[], Any] | None = None,
    reconcile_only: bool = False,
    close_pass: bool = False,
    pass_deadline_seconds: float | None = 45.0,
    monotonic_clock: Callable[[], float] | None = None,
    pass_started_monotonic: float | None = None,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
    dispatch_warnings: bool = True,
    live_ledger: Any = None,
) -> dict[str, Any]:
    mono = monotonic_clock or time.monotonic
    started_mono = pass_started_monotonic if pass_started_monotonic is not None else mono()
    if allow_live_submit is not True:
        return _early("idle", "allow_live_submit_required")
    env = env if env is not None else os.environ
    if not env:  # the relay would fall back to os.environ: one pass reads one env or none
        return _early("blocked", "live_intake_env_missing")
    now = now or datetime.now(timezone.utc)
    today = now.astimezone(TW).date().isoformat()
    from services.live_config import LiveConfigInvalid, session_close_at, validate_live_config
    from services.live_intake import (
        D1IntakeRepository,
        LIVE_CONFIG_ALERT,
        PASS_BLOCKED_ALERT,
        TRADING_CONFIG_ALERT,
        _emit_once,
        _log_warning,
    )

    def _finalize(result: dict[str, Any], alert_repo: Any = None) -> dict[str, Any]:
        if dispatch_warnings and (result.get("warnings") or result.get("status") != "idle"):
            from services.live_intake_alerts import dispatch_intake_warnings

            dispatch_intake_warnings(
                result.get("warnings") or [],
                today=today,
                now=now,
                repository=alert_repo if alert_repo is not None else repository,
                env=env,
                discord_sender=discord_sender,
                ops_log_writer=ops_log_writer,
            )
        return result

    def _alert_config(alert_key: str, event: str, reason: str, **extra: Any) -> dict[str, Any]:
        out = _early("blocked", reason)

        def emit(ev: str, detail: Mapping[str, Any]) -> None:
            out["warnings"].append({"event": ev, **detail})
            try:
                (warn or _log_warning)(ev, detail)
            except Exception:
                pass

        alert_repo = repository
        if alert_repo is None:
            try:
                alert_repo = D1IntakeRepository()
            except Exception:
                alert_repo = None
        _emit_once(alert_repo, emit, alert_key, event, today, reason, {"day": today, **extra})
        return _finalize(out, alert_repo=alert_repo)

    try:
        live_config = kv_json("trading:live_config")
    except Exception as exc:
        return _alert_config(LIVE_CONFIG_ALERT, LIVE_CONFIG_ALERT, f"live_intake_kv_unavailable:{type(exc).__name__}")
    try:
        if live_config is None:
            return _alert_config(LIVE_CONFIG_ALERT, LIVE_CONFIG_ALERT, "live_config_unavailable")
        live_config = validate_live_config(live_config)
    except LiveConfigInvalid as exc:
        return _alert_config(LIVE_CONFIG_ALERT, LIVE_CONFIG_ALERT, str(exc))
    # R5: Reject close_pass before continuous_close (13:30 TW) WITHOUT reading or mutating ANY orders!
    if close_pass and now.astimezone(TW) < session_close_at(live_config, now.astimezone(TW)):
        return {**_early("blocked", "close_pass_before_continuous_close"), "mode": "close"}
    try:
        trading_config = kv_json("trading:config")
    except Exception as exc:
        return _alert_config(
            TRADING_CONFIG_ALERT, TRADING_CONFIG_ALERT,
            f"live_intake_kv_unavailable:{type(exc).__name__}", key="trading:config",
        )
    try:
        risk_config = kv_json("trading:risk_config")
    except Exception as exc:
        return _alert_config(
            TRADING_CONFIG_ALERT, TRADING_CONFIG_ALERT,
            f"live_intake_kv_unavailable:{type(exc).__name__}", key="trading:risk_config",
        )
    fees = trading_config.get("fees") if isinstance(trading_config, Mapping) else None
    trading_day = trading_day_confirmed(now, read_holiday)

    from services.execution_gateway_live_relay import relay_execution_live_submit, relay_execution_live_status
    from services.execution_submission_control import D1SubmissionControl, _accepts_kwarg, order_path_read_timeout
    from services.live_market import GatewayLiveMarket, LiveMarketUnavailable
    from services.live_paper_reader import D1PaperReader

    try:
        reader = reader or D1PaperReader()
        # The same control reaches the relay and market: its chain read keeps the order-path bound (R17).
        control_kwargs: dict[str, Any] = {
            "env": env,
            "read_timeout": order_path_read_timeout(env),
        }
        if trial_authorization_loader is not None:
            control_kwargs["trial_authorization_loader"] = trial_authorization_loader
        control = control or D1SubmissionControl(**control_kwargs)
        repository = repository or D1IntakeRepository()
    except Exception as exc:
        return _alert_config(PASS_BLOCKED_ALERT, PASS_BLOCKED_ALERT, f"live_intake_d1_unavailable:{type(exc).__name__}")
    try:
        repository.clear_alert(TRADING_CONFIG_ALERT)
    except Exception:
        pass
    try:
        market_ctor = market_factory or GatewayLiveMarket
        market_kwargs: dict[str, Any] = {
            "live_config": live_config, "trading_config": trading_config, "risk_config": risk_config,
            "trading_day_confirmed": trading_day, "env": env,
        }
        if trial_authorization_loader is not None:
            market_kwargs["trial_authorization_loader"] = trial_authorization_loader
        if market_factory is None or _accepts_kwarg(market_ctor, "submission_state"):
            binding_fn = getattr(control, "active_trial_binding", None)
            market_kwargs["submission_state"] = binding_fn if callable(binding_fn) else control.state
        market = market_ctor(**market_kwargs)
    except LiveMarketUnavailable as exc:
        # CR r3 F5(3): early-return pass failure must emit a daily-once alert.
        return _alert_config(PASS_BLOCKED_ALERT, PASS_BLOCKED_ALERT, str(exc))
    try:
        paper_orders = reader.orders()
    except Exception as exc:
        return _alert_config(PASS_BLOCKED_ALERT, PASS_BLOCKED_ALERT, f"paper_orders_unavailable:{type(exc).__name__}")

    # CR r2 F2: intake's pre-submit control read MUST use PR #912's fast-fail (1 attempt, bounded timeout).
    def _fast_submission_state() -> Mapping[str, Any]:
        return control.state(fast_fail=True)

    # CR r2 F3(4): route unreadable control blocks with actual unsent buy/sell counts of this pass.
    notifier = getattr(control, "notify_blocked_if_unreadable", None)
    notify_unreadable = (
        (lambda reason, buy_count, sell_count, day: notifier(
            reason, buy_count=buy_count, sell_count=sell_count, trading_date=day
        ))
        if callable(notifier)
        else None
    )
    degraded_notifier = getattr(control, "notify_trial_degraded_sell", None)

    # Wei 12/26 AQ + CR r3 F2: wire shared execution ledger & batched alignment reader.
    # If an explicit execution_repository is supplied (including legacy test stubs implementing
    # only system_sellable_shares), read exclusively from it instead of bypassing to repository.
    ledger_source = execution_repository if execution_repository is not None else repository
    ledger_fn = getattr(ledger_source, "system_position_ledger", None)
    all_ledgers_fn = getattr(ledger_source, "all_system_position_ledgers", None)
    sellable_fn = getattr(ledger_source, "system_sellable_shares", None)

    active_live_ledger = live_ledger
    if active_live_ledger is None and (live_config.get("pause") or {}).get("enabled") is True:
        try:
            from services.live_ledger import PAUSE_CHECK_TIMEOUT_SECONDS, LiveLedger

            active_live_ledger = LiveLedger(
                fast_fail=True,
                read_timeout=PAUSE_CHECK_TIMEOUT_SECONDS,
            )
        except Exception:
            active_live_ledger = None

    def _is_holiday(day_str: str) -> bool:
        return bool(read_holiday("holiday:" + day_str))

    def _default_relay(
        packet: Mapping[str, Any],
        signature: str,
        *,
        drawdown_pause_eval: Mapping[str, Any] | None = None,
    ) -> Mapping[str, Any]:
        relay_kwargs: dict[str, Any] = {
            "packet": packet, "signature": signature, "allow_live_submit": True,
            "env": env, "submission_control": control,
            "live_config": live_config, "live_ledger": active_live_ledger, "is_holiday": _is_holiday,
            "drawdown_pause_eval": drawdown_pause_eval,
        }
        if trial_authorization_loader is not None:
            relay_kwargs["trial_authorization_loader"] = trial_authorization_loader
        return relay_execution_live_submit(**relay_kwargs)

    result = run_live_intake(
        paper_orders=paper_orders, live_config=live_config, trading_day_confirmed=trading_day,
        submission_state=_fast_submission_state, market=market, repository=repository,
        relay=relay or _default_relay,
        status=status or (lambda key: relay_execution_live_status(key, env=env)),
        fees=fees if isinstance(fees, Mapping) else None, risk_config=risk_config,
        paper_portfolio_value=reader.portfolio_value, now=now, clock=clock, warn=warn,
        system_sellable_shares=sellable_fn if not callable(ledger_fn) else None,
        system_position_ledger=ledger_fn,
        all_system_position_ledgers=all_ledgers_fn,
        notify_control_unreadable=notify_unreadable,
        prior_trading_day=lambda: prior_trading_day(now, read_holiday),
        notify_trial_degraded=degraded_notifier if callable(degraded_notifier) else None,
        env=env, trial_authorization_loader=trial_authorization_loader,
        reconcile_only=reconcile_only, close_pass=close_pass,
        pass_deadline_seconds=pass_deadline_seconds, monotonic_clock=mono,
        pass_started_monotonic=started_mono,
        live_ledger=active_live_ledger, is_holiday=_is_holiday,
    )
    return _finalize(result, alert_repo=repository)
