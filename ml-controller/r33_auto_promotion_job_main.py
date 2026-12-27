"""Cloud Run Job entrypoint for R33 monthly auto-promotion (SPEC §14-7, board#838).

Invoked as ``python -m r33_auto_promotion_job_main`` by the Cloud Run Job
``r33-auto-promotion`` (dispatched by ``POST /r33/auto_promotion/run`` via
``CloudRunJobsClient(require_source_alignment=True)`` so execution never runs
under Cloud Run Service ``cpu-throttling=true``).

Reads ``R33_AUTO_PROMOTION_*`` env overrides, runs ``run_auto_promotion`` to
completion, and POSTs the terminal scheduler callback to Worker
``/api/admin/scheduler-callback``.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from services.json_logging import configure_json_logging  # noqa: E402
from services.r33_auto_promotion import run_auto_promotion  # noqa: E402

configure_json_logging(logging.INFO)
logger = logging.getLogger("r33_auto_promotion_job")

_SAFE_TOKEN_RE = re.compile(r"[^A-Za-z0-9_.:/-]+")
_SKIPPED_OUTCOMES = frozenset({"off", "wait", "noop"})
_SUCCESS_OUTCOMES = frozenset({"verified", "dry_run", "applied_unverified"})


def _safe_token(value: Any, fallback: str = "none") -> str:
    text = str(value or "").strip()
    if not text:
        return fallback
    cleaned = _SAFE_TOKEN_RE.sub("_", text).strip("_")
    return cleaned[:160] or fallback


def classify_auto_promotion_callback(
    result: dict[str, Any],
    *,
    as_of: str,
    run_id: str,
    duration_ms: int,
    callback_task: str = "r33-auto-promotion",
    scheduler_ticket_id: str | None = None,
    scheduler_run_id: str | None = None,
) -> dict[str, Any]:
    """Build Worker ``/api/admin/scheduler-callback`` payload from engine result (SPEC §14-7, §14-8)."""
    outcome = str(result.get("status") or "unknown").strip() or "unknown"
    mode = _safe_token(result.get("mode"), "unknown")
    cohort = _safe_token(result.get("cohort_id"), "none")
    reason = result.get("reason") or result.get("hold_reason")
    severity = str(result.get("severity") or "").strip().lower() or None
    if outcome == "rollback_failed":
        severity = "critical"

    if outcome in _SKIPPED_OUTCOMES:
        cb_status = "skipped"
        reason_part = f" reason={_safe_token(reason)}" if reason else ""
        summary = (
            f"status=skipped r33-auto-promotion outcome={_safe_token(outcome)} "
            f"cohort={cohort} mode={mode} as_of={as_of}{reason_part}"
        )
        error: str | None = None
    elif outcome in _SUCCESS_OUTCOMES:
        cb_status = "success"
        prob_alert = result.get("probability_table_alert")
        alert_part = f" warning={_safe_token(prob_alert)}" if prob_alert else ""
        summary = (
            f"r33-auto-promotion outcome={_safe_token(outcome)} "
            f"cohort={cohort} mode={mode} as_of={as_of}{alert_part}"
        )
        error = None
    else:
        cb_status = "error"
        severity_part = f" severity={_safe_token(severity)}" if severity else ""
        retry_day = result.get("retry_trading_day")
        max_days = result.get("max_retry_trading_days")
        retry_part = f" retry={retry_day}/{max_days}" if (retry_day and max_days) else ""
        reason_tok = _safe_token(reason, outcome)
        escalated = bool(result.get("escalated_alert", False))
        repeated_pairs = result.get("repeated_model_platform_errors")
        escalate_part = ""
        if escalated and isinstance(repeated_pairs, list) and repeated_pairs:
            safe_pairs = ",".join(
                f"{_safe_token(item.get('model'))}:{_safe_token(item.get('error_code'))}"
                f"({int(item.get('consecutive_trading_days') or 0)}d)"
                for item in repeated_pairs
                if isinstance(item, dict)
            )
            if safe_pairs:
                escalate_part = (
                    f" ESCALATED[{safe_pairs}]="
                    "可能是新名單造成的，請人工判斷要不要回滾"
                )
        summary = (
            f"r33-auto-promotion status=error{severity_part} outcome={_safe_token(outcome)} "
            f"cohort={cohort} mode={mode} as_of={as_of}{retry_part} reason={reason_tok}{escalate_part}"
        )
        error = str(reason or outcome)[:500]

    engine_result = {
        "status": outcome,
        "mode": result.get("mode"),
        "cohort_id": result.get("cohort_id"),
        "reason": reason,
        "hold_reason": result.get("hold_reason"),
        "severity": severity,
        "escalated_alert": bool(result.get("escalated_alert", False)),
        "repeated_model_platform_errors": result.get("repeated_model_platform_errors"),
        "operator_warning": result.get("operator_warning"),
        "retryable": bool(result.get("retryable", False)),
        "retry_attempt": result.get("retry_attempt"),
        "retry_trading_day": result.get("retry_trading_day"),
        "max_retry_trading_days": result.get("max_retry_trading_days"),
        "manual_cutover_required": bool(result.get("manual_cutover_required", False)),
        "probability_table_alert": result.get("probability_table_alert"),
        "policy_checksum": result.get("policy_checksum"),
        "packet_checksum": result.get("packet_checksum"),
        "receipt_checksum": result.get("receipt_checksum"),
        "decision_checksum": result.get("decision_checksum"),
        "halted_before_step": result.get("halted_before_step"),
        "failed_step": result.get("failed_step"),
    }
    payload: dict[str, Any] = {
        "task": callback_task,
        "status": cb_status,
        "summary": summary[:4000],
        "duration_ms": duration_ms,
        "run_id": run_id,
        "run_date": as_of,
        "metadata": {
            "outcome": outcome,
            "mode": result.get("mode"),
            "cohort_id": result.get("cohort_id"),
            "reason": reason,
            "severity": severity,
            "escalated_alert": bool(result.get("escalated_alert", False)),
            "repeated_model_platform_errors": result.get("repeated_model_platform_errors"),
            "operator_warning": result.get("operator_warning"),
            "retryable": bool(result.get("retryable", False)),
            "retry_attempt": result.get("retry_attempt"),
            "retry_trading_day": result.get("retry_trading_day"),
            "max_retry_trading_days": result.get("max_retry_trading_days"),
            "manual_cutover_required": bool(result.get("manual_cutover_required", False)),
            "probability_table_alert": result.get("probability_table_alert"),
            "policy_checksum": result.get("policy_checksum"),
            "packet_checksum": result.get("packet_checksum"),
            "receipt_checksum": result.get("receipt_checksum"),
            "decision_checksum": result.get("decision_checksum"),
            "halted_before_step": result.get("halted_before_step"),
            "failed_step": result.get("failed_step"),
            "engine_result": engine_result,
        },
    }
    if scheduler_ticket_id and scheduler_ticket_id.strip():
        payload["scheduler_ticket_id"] = scheduler_ticket_id.strip()
    if scheduler_run_id and scheduler_run_id.strip():
        payload["scheduler_run_id"] = scheduler_run_id.strip()
    if severity:
        payload["severity"] = severity
    if error:
        payload["error"] = error
    return payload


async def _run() -> int:
    tw_today = (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()
    as_of = os.environ.get("R33_AUTO_PROMOTION_AS_OF", "").strip() or tw_today
    callback_task = os.environ.get("R33_AUTO_PROMOTION_CALLBACK_TASK", "r33-auto-promotion").strip() or "r33-auto-promotion"
    scheduler_ticket_id = os.environ.get("R33_AUTO_PROMOTION_SCHEDULER_TICKET_ID", "").strip() or None
    scheduler_run_id = os.environ.get("R33_AUTO_PROMOTION_SCHEDULER_RUN_ID", "").strip() or None
    run_id = os.environ.get(
        "R33_AUTO_PROMOTION_RUN_ID",
        os.environ.get("CLOUD_RUN_EXECUTION", f"r33-auto-promo-{int(time.time())}-{uuid.uuid4().hex[:8]}"),
    ).strip()
    rehearsal_raw = os.environ.get("R33_AUTO_PROMOTION_REHEARSAL_JSON", "").strip()
    rehearsal: dict[str, Any] | None = None
    if rehearsal_raw:
        rehearsal = json.loads(rehearsal_raw)

    logger.info(
        "[R33AutoPromoJob] Starting run_id=%s as_of=%s has_rehearsal=%s",
        run_id,
        as_of,
        rehearsal is not None,
    )
    started = time.time()
    try:
        result = await asyncio.to_thread(run_auto_promotion, as_of=as_of, rehearsal=rehearsal)
    except Exception as exc:  # noqa: BLE001
        logger.exception("[R33AutoPromoJob] Engine raised unhandled exception")
        result = {
            "status": "error",
            "mode": "unknown",
            "cohort_id": None,
            "reason": f"{type(exc).__name__}:{exc}",
        }

    elapsed_ms = int((time.time() - started) * 1000)
    payload = classify_auto_promotion_callback(
        result,
        as_of=as_of,
        run_id=run_id,
        duration_ms=elapsed_ms,
        callback_task=callback_task,
        scheduler_ticket_id=scheduler_ticket_id,
        scheduler_run_id=scheduler_run_id,
    )

    from routers.pipeline import _callback_worker

    await _callback_worker(payload)
    logger.info(
        "[R33AutoPromoJob] Finished run_id=%s callback_status=%s outcome=%s elapsed=%dms",
        run_id,
        payload["status"],
        payload["metadata"]["outcome"],
        elapsed_ms,
    )
    return 0 if payload["status"] in {"success", "skipped"} else 1


def main() -> None:
    from pg_mirror.hook import install as install_pg_mirror_hook

    install_pg_mirror_hook(source="controller:r33-auto-promotion")
    raise SystemExit(asyncio.run(_run()))


if __name__ == "__main__":
    main()
