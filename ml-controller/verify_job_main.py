"""
verify_job_main.py - Cloud Run Job entrypoint for verify pipeline V2.

Invoked as `python -m verify_job_main` by the Cloud Run Job `verify-v2`.
Reads VERIFY_* env vars, runs the existing verify graph to completion, and
POSTs the result back to Worker via the shared callback helper.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from datetime import date, datetime, timedelta, timezone

# One JSON object per line (Cloud Logging jsonPayload, with root_ticket_id when set).
from services.json_logging import configure_json_logging  # noqa: E402

configure_json_logging(logging.INFO)
logger = logging.getLogger("verify_job")


def format_verify_summary(result: dict) -> str:
    return (
        f"verified {result.get('verified', 0)}/{result.get('pending', 0)} "
        f"written {result.get('metrics', {}).get('verified_rows_written', 0)} "
        f"correct {result.get('correct', 0)} "
        f"pnl {(float(result.get('total_pnl_pct', 0.0)) * 100):.1f}% "
        f"arf {result.get('arf_updated', 0)}"
    )


def _is_unmatured_replay_window(run_date: str, tw_now: datetime | None = None) -> bool:
    try:
        target = date.fromisoformat((run_date or "").strip())
    except ValueError:
        return False

    now = tw_now or (datetime.now(timezone.utc) + timedelta(hours=8))
    age_days = (now.date() - target).days
    if age_days <= 0:
        return True
    if age_days == 1 and now.hour < 15:
        return True
    return False


def classify_verify_callback_status(
    result: dict,
    run_date: str = "",
    tw_now: datetime | None = None,
) -> tuple[str, str | None]:
    if result.get("status") == "waiting":
        dates = result.get("pending_outbox_dates") or []
        reason = str(result.get("reason") or "learning_outbox_pending")
        if dates:
            return "waiting", f"{reason}:dates={','.join(str(d) for d in dates)}"
        return "waiting", reason
    if result.get("status") != "ok":
        errors = result.get("errors") or []
        return "error", "; ".join(str(e) for e in errors[:3]) or str(result)

    pending = int(result.get("pending") or 0)
    verified = int(result.get("verified") or 0)
    written = int((result.get("metrics") or {}).get("verified_rows_written") or 0)
    metrics = result.get("metrics") or {}
    skipped_no_bars = int(metrics.get("skipped_no_bars") or 0)
    skipped_immature_bars = int(metrics.get("skipped_immature_bars") or 0)

    if pending <= 0:
        return "skipped", "no pending predictions in verifiable window"
    if verified <= 0 or written <= 0:
        if skipped_no_bars + skipped_immature_bars >= pending:
            return "skipped", (
                "pending predictions do not yet have five stock-specific trading sessions: "
                f"pending={pending} skipped_no_bars={skipped_no_bars} "
                f"skipped_immature_bars={skipped_immature_bars} "
                f"verified={verified} verified_rows_written={written}"
            )
        if _is_unmatured_replay_window(run_date or str(result.get("run_date") or ""), tw_now):
            return "skipped", (
                "no matured outcome writes yet for replay window: "
                f"pending={pending} verified={verified} verified_rows_written={written}"
            )
        return "error", (
            f"verify produced no durable outcome writes: "
            f"pending={pending} verified={verified} verified_rows_written={written}"
        )
    return "success", None


async def _run() -> int:
    from graphs.verify_pipeline import run_verify_v2

    run_date = os.environ.get("VERIFY_RUN_DATE", "") or ""
    lookback_days = int(os.environ.get("VERIFY_LOOKBACK_DAYS", "5") or 5)
    limit = int(os.environ.get("VERIFY_LIMIT", "200") or 200)
    callback_task = os.environ.get("VERIFY_CALLBACK_TASK", "verify-v2") or "verify-v2"
    update_aggregates = (os.environ.get("VERIFY_UPDATE_AGGREGATES", "0") or "0").strip().lower() in {"1", "true", "yes"}
    run_id = os.environ.get(
        "VERIFY_RUN_ID",
        os.environ.get("CLOUD_RUN_EXECUTION", f"verify-job-{int(time.time())}-{uuid.uuid4().hex[:8]}"),
    )
    from services.allocator_contract_guard import assert_allocator_contract_run_date

    assert_allocator_contract_run_date(run_date, label="verify-v2")

    logger.info(
        "[VerifyJob] Starting verify V2 run_id=%s date=%s lookback=%s limit=%s",
        run_id,
        run_date or "today",
        lookback_days,
        limit,
    )

    t0 = time.time()
    status = "error"
    summary = ""
    error: str | None = None

    try:
        result = await run_verify_v2(
            run_date=run_date,
            lookback_days=lookback_days,
            limit=limit,
            update_aggregates=update_aggregates,
        )
        status, reason = classify_verify_callback_status(result, run_date=run_date)
        summary = format_verify_summary(result) if status == "success" else (reason or "verify skipped")
        if status == "error":
            error = reason
    except Exception as e:  # noqa: BLE001
        logger.exception("[VerifyJob] Verify failed")
        error = f"{type(e).__name__}: {e}"
        summary = error[:160]

    elapsed_ms = int((time.time() - t0) * 1000)
    payload: dict = {
        "task": callback_task,
        "status": status,
        "summary": summary,
        "duration_ms": elapsed_ms,
        "run_id": run_id,
    }
    if run_date:
        payload["run_date"] = run_date
    if error:
        payload["error"] = error

    from routers.pipeline import _callback_worker

    await _callback_worker(payload)
    logger.info("[VerifyJob] Verify finished: status=%s elapsed=%dms", status, elapsed_ms)
    return 0 if status in {"success", "skipped", "waiting"} else 1


def main() -> None:
    from pg_mirror import connect as _pg_connect
    from pg_mirror.hook import install as install_pg_mirror_hook
    from services.pg_d1_adapter import controller_db_routing_scope, register_default_pg_connect_fn

    install_pg_mirror_hook(source="controller:verify-v2")
    register_default_pg_connect_fn(_pg_connect.connect)
    with controller_db_routing_scope("job:verify-v2"):
        exit_code = asyncio.run(_run())
        raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
