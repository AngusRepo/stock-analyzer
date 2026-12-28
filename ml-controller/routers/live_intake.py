"""Card #964 (W1 + CR r1 F1/F2/F3): Controller trigger route POST /live/intake/run.

Auth:
- Mounted in main.py with ``dependencies=[Depends(verify_token)]`` (same X-Controller-Token
  service token + Cloud Run IAM boundary as PR #913's execution routes).

Guardrails (SPEC W1 + CR r1):
- ``LIVE_INTAKE_ENABLED`` defaults OFF (unset / non-truthy -> immediate ``idle`` response,
  0 DB reads, 0 KV reads, 0 gateway calls).
- Execution-DB distributed lease (90s TTL, ``live_intake_lease_v1``) prevents concurrent
  overlapping runs across multiple Cloud Run instances (returns ``already_running``).
- Expired-lease takeover (>90s) runs ``reconcile_only=True`` (0 new orders), releasing the
  lease to ``idle`` so normal submission resumes on the following pass.
  - F1: When ``mode == "close"``, ``close_pass`` STILL runs even on lease takeover
    (0 new buys submitted; waiting buys finalized).
  - F2: Takeover passes (``reconcile_only=True``) NEVER stamp ``last_success_at`` on the
    lease; only a normal-mode non-takeover completed pass counts as heartbeat success.
- F3: Lease acquisition failure (``blocked``) or unhandled pass exception (``error``) logs
  ``logger.error`` (date + reason code, zero secrets) AND emits an alert once (in-memory
  dedup fallback when DB is unreadable) while preserving any accumulated warnings.
- Per-pass 45s time cap starts at the very beginning of the pass (including config +
  paper-order reads), and the execution DB lease is released BEFORE dispatching Discord
  alerts so slow alert I/O never causes next minute's ``already_running``.
- Response contains ONLY counts and machine reason codes — zero account numbers, zero TWD
  amounts, zero authorization hashes.
"""

from __future__ import annotations

import inspect
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Literal, Mapping
from zoneinfo import ZoneInfo

from fastapi import APIRouter
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

from services.live_intake import SUMMARY_LISTS
from services.live_intake_alerts import dispatch_intake_warnings
from services.live_intake_lease import DEFAULT_LEASE_TTL_SECONDS, D1IntakeLease
from services.execution_submission_control import remind_pending_pause_retry
from services.live_intake_runner import run_live_intake_pass
from services.pg_native_routing import (
    DomainRoutingConfigError,
    current_flow_routing,
    flow_routing_scope,
    freeze_flow_routing,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/live", tags=["live"])

TW = ZoneInfo("Asia/Taipei")
LIVE_INTAKE_ENABLED_ENV_KEY = "LIVE_INTAKE_ENABLED"
DEFAULT_PASS_DEADLINE_SECONDS = 45.0
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "enabled", "on"})
_SAFE_CODE_RE = re.compile(r"[^A-Za-z0-9_.:-]")


class LiveIntakeRunRequest(BaseModel):
    mode: Literal["normal", "close"] = "normal"


def is_live_intake_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Default OFF. True only when LIVE_INTAKE_ENABLED is explicitly truthy."""
    values = env if env is not None else os.environ
    return str(values.get(LIVE_INTAKE_ENABLED_ENV_KEY) or "").strip().lower() in _TRUTHY_VALUES


def _safe_code(value: Any, limit: int = 120) -> str | None:
    if value is None:
        return None
    text = _SAFE_CODE_RE.sub("_", str(value).strip())[:limit]
    return text or None


def _accepts_kwarg(fn: Callable[..., Any], name: str) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(p.kind is inspect.Parameter.VAR_KEYWORD or p.name == name for p in params)


def _sanitize_pass_response(
    *,
    status: str,
    mode: str,
    reason: Any = None,
    control: Any = None,
    summary: Mapping[str, Any] | None = None,
    expired_lease_takeover: bool = False,
    duration_ms: int = 0,
) -> dict[str, Any]:
    """Build response with ONLY counts and reason codes (zero account/amount/auth hash)."""
    counts: dict[str, int] = {}
    for key in SUMMARY_LISTS:
        items = summary.get(key) if isinstance(summary, Mapping) else None
        counts[key] = len(items) if isinstance(items, list) else 0

    warning_reasons: list[str] = []
    if isinstance(summary, Mapping) and isinstance(summary.get("warnings"), list):
        seen: set[str] = set()
        for item in summary["warnings"]:
            if not isinstance(item, Mapping):
                continue
            ev = _safe_code(item.get("event"), 60) or "warning"
            rsn = _safe_code(item.get("reason") or item.get("cause"), 100)
            code = f"{ev}:{rsn}" if rsn and rsn != ev else ev
            if code not in seen:
                seen.add(code)
                warning_reasons.append(code)

    return {
        "status": _safe_code(status, 40) or "unknown",
        "mode": _safe_code(mode, 32) or "normal",
        "reason": _safe_code(reason, 120),
        "control": _safe_code(control, 120),
        "time_budget_exceeded": bool(summary.get("time_budget_exceeded")) if isinstance(summary, Mapping) else False,
        "remaining_unsent_count": max(0, int(summary.get("remaining_unsent_count") or 0)) if isinstance(summary, Mapping) else 0,
        "expired_lease_takeover": bool(expired_lease_takeover),
        "counts": counts,
        "warning_reasons": warning_reasons,
        "duration_ms": max(0, int(duration_ms)),
    }


def _current_utc_and_tw_day(runner_kwargs: Mapping[str, Any] | None) -> tuple[datetime, str]:
    raw_now = runner_kwargs.get("now") if isinstance(runner_kwargs, Mapping) else None
    current = raw_now if isinstance(raw_now, datetime) else datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return current, current.astimezone(TW).date().isoformat()


def execute_live_intake_run(
    *,
    mode: Literal["normal", "close"] = "normal",
    env: Mapping[str, str] | None = None,
    lease_factory: Callable[[], Any] | None = None,
    pass_runner: Callable[..., dict[str, Any]] = run_live_intake_pass,
    pass_deadline_seconds: float = DEFAULT_PASS_DEADLINE_SECONDS,
    monotonic_clock: Callable[[], float] | None = None,
    runner_kwargs: Mapping[str, Any] | None = None,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
) -> dict[str, Any]:
    """Core synchronous execution for POST /live/intake/run."""
    mono = monotonic_clock or time.monotonic
    started = mono()
    values = env if env is not None else os.environ
    current_now, today_tw = _current_utc_and_tw_day(runner_kwargs)
    kwargs = dict(runner_kwargs or {})
    eff_discord = discord_sender if discord_sender is not None else kwargs.get("discord_sender")
    eff_ops = ops_log_writer if ops_log_writer is not None else kwargs.get("ops_log_writer")

    # Hard guardrail: LIVE_INTAKE_ENABLED defaults OFF -> immediate idle, 0 DB/KV/gateway calls.
    if not is_live_intake_enabled(values):
        return _sanitize_pass_response(
            status="idle",
            mode=mode,
            reason="live_intake_disabled",
            duration_ms=int((mono() - started) * 1000),
        )

    existing_routing = current_flow_routing()
    if existing_routing is not None and "execution" in existing_routing.domains:
        return _execute_live_intake_run_with_frozen_routing(
            mode=mode,
            values=values,
            started=started,
            mono=mono,
            current_now=current_now,
            today_tw=today_tw,
            kwargs=kwargs,
            eff_discord=eff_discord,
            eff_ops=eff_ops,
            lease_factory=lease_factory,
            pass_runner=pass_runner,
            pass_deadline_seconds=pass_deadline_seconds,
        )
    try:
        frozen_ctx = freeze_flow_routing(["execution"])
    except DomainRoutingConfigError as exc:
        reason = f"live_submission_control_routing_unavailable:{exc.code}"
        logger.error("[LiveIntake] date=%s reason=%s", today_tw, _safe_code(reason, 120))
        dispatch_intake_warnings(
            [{"event": "live_intake_routing_error", "reason": reason}],
            today=today_tw,
            now=current_now,
            repository=None,
            env=values,
            discord_sender=eff_discord,
            ops_log_writer=eff_ops,
        )
        return _sanitize_pass_response(
            status="blocked",
            mode=mode,
            reason=reason,
            duration_ms=int((mono() - started) * 1000),
        )
    with flow_routing_scope(frozen_ctx):
        response = _execute_live_intake_run_with_frozen_routing(
            mode=mode,
            values=values,
            started=started,
            mono=mono,
            current_now=current_now,
            today_tw=today_tw,
            kwargs=kwargs,
            eff_discord=eff_discord,
            eff_ops=eff_ops,
            lease_factory=lease_factory,
            pass_runner=pass_runner,
            pass_deadline_seconds=pass_deadline_seconds,
        )
        # SA #1：送單輪次做完才提醒，不拖慢下單。
        remind_pending_pause_retry(env=values)
        return response


def _execute_live_intake_run_with_frozen_routing(
    *,
    mode: Literal["normal", "close"],
    values: Mapping[str, str],
    started: float,
    mono: Callable[[], float],
    current_now: datetime,
    today_tw: str,
    kwargs: dict[str, Any],
    eff_discord: Callable[[dict[str, Any]], Any] | None,
    eff_ops: Callable[[str, str, str, Mapping[str, Any]], Any] | None,
    lease_factory: Callable[[], Any] | None,
    pass_runner: Callable[..., dict[str, Any]],
    pass_deadline_seconds: float,
) -> dict[str, Any]:
    try:
        lease = lease_factory() if lease_factory is not None else D1IntakeLease(ttl_seconds=DEFAULT_LEASE_TTL_SECONDS)
        acquisition = lease.acquire()
    except Exception as exc:
        reason = f"live_intake_lease_unavailable:{type(exc).__name__}"
        logger.error("[LiveIntake] date=%s reason=%s", today_tw, _safe_code(reason, 120))
        dispatch_intake_warnings(
            [{"event": "live_intake_lease_error", "reason": reason}],
            today=today_tw,
            now=current_now,
            repository=None,
            env=values,
            discord_sender=eff_discord,
            ops_log_writer=eff_ops,
        )
        return _sanitize_pass_response(
            status="blocked",
            mode=mode,
            reason=reason,
            duration_ms=int((mono() - started) * 1000),
        )

    if not acquisition.acquired:
        if acquisition.already_running:
            return _sanitize_pass_response(
                status="already_running",
                mode=mode,
                reason="already_running",
                duration_ms=int((mono() - started) * 1000),
            )
        reason = acquisition.reason or "live_intake_lease_not_acquired"
        logger.error("[LiveIntake] date=%s reason=%s", today_tw, _safe_code(reason, 120))
        dispatch_intake_warnings(
            [{"event": "live_intake_lease_error", "reason": reason}],
            today=today_tw,
            now=current_now,
            repository=None,
            env=values,
            discord_sender=eff_discord,
            ops_log_writer=eff_ops,
        )
        return _sanitize_pass_response(
            status="blocked",
            mode=mode,
            reason=reason,
            duration_ms=int((mono() - started) * 1000),
        )

    # F1: close_pass MUST still run when mode == "close" even during lease takeover (0 new buys anyway).
    reconcile_only = bool(acquisition.expired_takeover)
    close_pass = mode == "close"
    effective_mode = "close" if close_pass else ("reconcile_only" if reconcile_only else mode)
    final_status = "error"
    succeeded = False
    pending_warnings: list[dict[str, Any]] = []
    captured_warnings: list[dict[str, Any]] = []
    alert_repo: Any = kwargs.get("repository")
    response: dict[str, Any]

    orig_warn = kwargs.get("warn")

    def _capture_warn(ev: str, detail: Mapping[str, Any]) -> None:
        captured_warnings.append({"event": ev, **dict(detail)})
        if callable(orig_warn):
            orig_warn(ev, detail)

    runner_dispatches = True
    call_kwargs = dict(kwargs)
    if _accepts_kwarg(pass_runner, "dispatch_warnings"):
        # Release the execution DB lease BEFORE dispatching Discord alerts (non-blocking suggestion + F3).
        call_kwargs["dispatch_warnings"] = False
        runner_dispatches = False
    if _accepts_kwarg(pass_runner, "pass_started_monotonic"):
        call_kwargs.setdefault("pass_started_monotonic", started)
    if _accepts_kwarg(pass_runner, "warn"):
        call_kwargs["warn"] = _capture_warn

    try:
        summary = pass_runner(
            allow_live_submit=True,
            env=values,
            reconcile_only=reconcile_only,
            close_pass=close_pass,
            pass_deadline_seconds=pass_deadline_seconds,
            monotonic_clock=mono,
            **call_kwargs,
        )
        final_status = str(summary.get("status") or "ok")
        time_budget_hit = bool(summary.get("time_budget_exceeded"))
        remaining_unsent = max(0, int(summary.get("remaining_unsent_count") or 0))
        # R3: When time_budget_exceeded AND unsent orders remain, DO NOT count pass as successful!
        if time_budget_hit and remaining_unsent > 0:
            final_status = "timeout"
        # F2 + R3: ONLY a normal-mode completed non-takeover pass with 0 budget-skipped unsent orders
        # counts as heartbeat success!
        succeeded = (
            (mode == "normal")
            and (not reconcile_only)
            and (final_status in {"ok", "idle"})
            and not (time_budget_hit and remaining_unsent > 0)
        )
        reason = summary.get("reason")
        if time_budget_hit and remaining_unsent > 0 and not reason:
            reason = "pass_time_budget_exceeded_unsent_remaining"
        elif reconcile_only and not close_pass and not reason:
            reason = "expired_lease_takeover_reconcile_only"
        elif time_budget_hit and not reason:
            reason = "pass_time_budget_exceeded"
        if not runner_dispatches and isinstance(summary.get("warnings"), list):
            pending_warnings = [dict(w) for w in summary["warnings"] if isinstance(w, Mapping)]
        response = _sanitize_pass_response(
            status=final_status,
            mode=effective_mode,
            reason=reason,
            control=summary.get("control"),
            summary=summary,
            expired_lease_takeover=acquisition.expired_takeover,
            duration_ms=int((mono() - started) * 1000),
        )
    except Exception as exc:
        final_status = "error"
        succeeded = False
        reason = f"live_intake_run_failed:{type(exc).__name__}"
        logger.error("[LiveIntake] date=%s reason=%s", today_tw, _safe_code(reason, 120))
        pending_warnings = list(captured_warnings)
        exc_warnings = getattr(exc, "warnings", None)
        if isinstance(exc_warnings, list):
            for w in exc_warnings:
                if isinstance(w, Mapping):
                    pending_warnings.append(dict(w))
        pending_warnings.append({"event": "live_intake_run_error", "reason": reason})
        response = _sanitize_pass_response(
            status="error",
            mode=effective_mode,
            reason=reason,
            summary={"warnings": pending_warnings},
            expired_lease_takeover=acquisition.expired_takeover,
            duration_ms=int((mono() - started) * 1000),
        )
    finally:
        try:
            lease.release(acquisition.holder_id, status=final_status, succeeded=succeeded)
        except Exception as exc:
            logger.error("[LiveIntake] date=%s reason=live_intake_lease_release_failed:%s", today_tw, type(exc).__name__)

    # R2: Always drain any previously failed pending Discord warnings on subsequent passes,
    # even when the current pass emitted 0 new warnings (e.g. one-shot gateway-blocked sells).
    if pending_warnings or (final_status != "idle"):
        dispatch_repo = alert_repo
        if dispatch_repo is None and final_status != "error":
            try:
                from services.live_intake import D1IntakeRepository

                dispatch_repo = D1IntakeRepository()
            except Exception:
                dispatch_repo = None
        dispatch_intake_warnings(
            pending_warnings,
            today=today_tw,
            now=current_now,
            repository=dispatch_repo,
            env=values,
            discord_sender=eff_discord,
            ops_log_writer=eff_ops,
        )

    return response


@router.post("/intake/run")
async def run_live_intake_route(req: LiveIntakeRunRequest | None = None) -> dict[str, Any]:
    """Run one bounded Live intake pass behind LIVE_INTAKE_ENABLED and the execution-DB lease."""
    mode: Literal["normal", "close"] = req.mode if req is not None else "normal"
    return await run_in_threadpool(execute_live_intake_run, mode=mode)
