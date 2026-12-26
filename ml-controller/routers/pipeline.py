"""
pipeline.py — Daily prediction pipeline endpoints

POST /pipeline/v2/run → Triggers the Cloud Run Job `pipeline-v2` which runs the
                        LangGraph V2 pipeline to completion and callbacks Worker
                        /api/admin/scheduler-callback with the final status.

History:
  - 2026-04-07 LangGraph A+B refactor (fake → real StateGraph in controller)
  - 2026-04-16: Cloud Run Job handoff replaced request-scoped background work.
                container idle-kills after ~15 min and silently truncated every
                pipeline since 4/13, leaving bot with 4 trading days of 0 orders.
                The Job has its own lifecycle and runs to completion.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
import hmac
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from services.allocator_contract_guard import allocator_contract_guard_enabled
from services.cloud_run_jobs_client import CloudRunJobsClient, JobAlreadyRunningError

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/pipeline", tags=["pipeline"])
callback_router = APIRouter(prefix="/pipeline", tags=["pipeline-callback"])

WORKER_URL = os.environ.get("STOCKVISION_WORKER_URL", "").strip()
WORKER_AUTH = os.environ.get("STOCKVISION_AUTH_TOKEN", "")

# Shared module-level Jobs client — the underlying gRPC channel is reusable
# across requests and lazy-initialised inside the class.
_jobs_client = CloudRunJobsClient()
_PIPELINE_RUN_LOCK = asyncio.Lock()


class CallbackWorkerError(RuntimeError):
    pass


def _env_truthy(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


_ENVIRONMENT = os.environ.get("ENVIRONMENT", "development").strip().lower()


def _valid_service_tokens() -> list[str]:
    tokens = [
        os.environ.get("INTERNAL_TOKEN", ""),
        os.environ.get("ML_CONTROLLER_TOKEN", ""),
        os.environ.get("ML_CONTROLLER_SECRET", ""),
        os.environ.get("STOCKVISION_AUTH_TOKEN", ""),
    ]
    return list(dict.fromkeys(token.strip() for token in tokens if token and token.strip()))


def _check_service_token(request: Request) -> None:
    tokens = _valid_service_tokens()
    if not tokens:
        if _ENVIRONMENT == "production":
            raise HTTPException(status_code=500, detail="pipeline callback token not configured")
        return
    provided = (
        request.headers.get("X-Service-Token", "")
        or request.headers.get("X-Controller-Token", "")
        or request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
    )
    if not any(hmac.compare_digest(provided.encode("utf-8"), token.encode("utf-8")) for token in tokens):
        raise HTTPException(status_code=401, detail="invalid service token")


# ─── Worker callback helpers (imported by pipeline_job_main too) ─────────────
#
# These two functions are kept in this router module because:
#   1. They're the dashboard-facing contract (scheduler:run:{task}:{date} payload shape).
#   2. The Cloud Run Job entrypoint (`pipeline_job_main.py`) imports them so the
#      callback behaviour is identical whether the pipeline ran in a Job or was
#      triggered ad-hoc some future way. Avoid duplicating the payload spec.


async def _callback_worker(
    payload: dict, client: httpx.AsyncClient | None = None
) -> None:
    """POST to Worker /api/admin/scheduler-callback and fail if closure is not durable."""
    if _env_truthy("STOCKVISION_NOOP_CALLBACK") or allocator_contract_guard_enabled():
        logger.warning(
            "[AllocatorContractGuard] Worker callback no-op task=%s run_id=%s status=%s",
            payload.get("task"),
            payload.get("run_id"),
            payload.get("status"),
        )
        return
    if not WORKER_URL:
        raise CallbackWorkerError(
            f"STOCKVISION_WORKER_URL missing; cannot close scheduler callback for task={payload.get('task')}"
        )
    if not WORKER_AUTH:
        raise CallbackWorkerError(
            f"STOCKVISION_AUTH_TOKEN missing; cannot close scheduler callback for task={payload.get('task')}"
        )
    url = f"{WORKER_URL.rstrip('/')}/api/admin/scheduler-callback"
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {WORKER_AUTH}"}

    async def _post(c: httpx.AsyncClient) -> None:
        try:
            resp = await c.post(url, headers=headers, json=payload)
            if resp.status_code != 200:
                raise CallbackWorkerError(
                    f"Worker scheduler callback failed task={payload.get('task')} "
                    f"HTTP {resp.status_code}: {resp.text[:200]}"
                )
        except CallbackWorkerError:
            raise
        except Exception as e:  # noqa: BLE001
            raise CallbackWorkerError(f"Worker scheduler callback unreachable task={payload.get('task')}: {e}") from e

    if client is not None:
        await _post(client)
    else:
        timeout_s = 60.0 if payload.get("task") == "pipeline" else 15.0
        async with httpx.AsyncClient(timeout=timeout_s) as c:
            await _post(c)


# Phases that run before ML prediction; a failure here blocks ml-predict and recommendation.
PRE_ML_PIPELINE_PHASES = frozenset({
    "node_load_inputs",
    "node_load_market_env",
    "node_attach_serving_context",
    "node_prepare_l2_inputs",
    "node_resume_l2_inputs",
    "node_build_payloads",
})


async def _emit_subtask_callbacks(
    run_id: str,
    result: dict | None,
    overall_status: str,
    overall_error: str | None,
    elapsed_ms: int,
    run_date: str | None = None,
    phases: list[dict] | None = None,
) -> None:
    """Fan out per-subtask callbacks so dashboard tiles light up correctly.

    Dashboard reads scheduler:run:{task}:{date}. Screener is Worker-owned before
    the pipeline trigger, so the pipeline callback must not overwrite screener
    success/failure. Only ML predict and recommendation are pipeline-owned.
    `phases` is this process's phase telemetry (services.pipeline_progress).
    """
    metrics: dict = {}
    if isinstance(result, dict):
        metrics = result.get("metrics") or {}

    # Populated by node_write_d1 in graphs/daily_pipeline_v2.py.
    predictions_n = int(metrics.get("predictions_written", 0) or 0)
    prediction_symbols = int(metrics.get("prediction_symbols", 0) or 0)
    prediction_seed_symbols = int(metrics.get("prediction_seed_symbols", 0) or 0)
    prediction_symbol_closure = bool(metrics.get("prediction_symbol_closure_passed", False))
    incomplete_active_models = int(metrics.get("incomplete_active_model_symbols", 0) or 0)
    prediction_models = int(metrics.get("prediction_output_models", 0) or 0)
    recos_n = int(metrics.get("recommendations_updated", 0) or 0)
    filtered_n = int(metrics.get("sell_marked_non_buy", 0) or 0)
    seed_rows_n = int(metrics.get("recommendation_seed_rows", 0) or 0)
    recommendation_closed = seed_rows_n > 0 and recos_n + filtered_n == seed_rows_n
    seed_drop_audit = metrics.get("screener_seed_drop_audit")
    seed_drop_suffix = ""
    drop_count = 0
    dropped_symbols: list[str] = []
    if isinstance(seed_drop_audit, dict):
        drop_status = str(seed_drop_audit.get("status") or "")
        drop_count = int(seed_drop_audit.get("dropped_no_stock_id_count") or 0)
        raw_dropped = seed_drop_audit.get("dropped_no_stock_id_symbols")
        if isinstance(raw_dropped, list):
            dropped_symbols = [str(s).strip() for s in raw_dropped if str(s).strip()]
        seed_drop_suffix = f" seed_dropped_no_stock_id={drop_count}"
        if drop_status and drop_status != "balanced":
            seed_drop_suffix += f" seed_drop_audit={drop_status}"
    seed_drop_error: str | None = None
    if drop_count >= 1:
        symbols_text = ", ".join(dropped_symbols) if dropped_symbols else "未提供清單"
        seed_drop_error = f"seed 合併漏掉 {drop_count} 檔（缺股票編號）：{symbols_text}"
    prediction_summary = (
        f"run_id={run_id} symbols={prediction_symbols}/{prediction_seed_symbols} rows={predictions_n} "
        f"models={prediction_models} incomplete_active_model_symbols={incomplete_active_models} "
        f"symbol_closure={prediction_symbol_closure} active_model_closure={incomplete_active_models == 0}"
        f"{seed_drop_suffix}"
        if prediction_symbols > 0
        else f"run_id={run_id} predictions={predictions_n}{seed_drop_suffix}"
    )

    subtasks = [
        (
            "ml-predict",
            predictions_n > 0 and prediction_symbol_closure and incomplete_active_models == 0 and drop_count == 0,
            prediction_summary,
            predictions_n > 0 or prediction_symbols > 0,
            seed_drop_error,
        ),
        (
            "recommendation",
            recommendation_closed,
            f"run_id={run_id} recos_updated={recos_n} filtered={filtered_n} seed_rows={seed_rows_n} closure={recommendation_closed}",
            seed_rows_n > 0 or recos_n > 0,
            None,
        ),
    ]
    no_entry = metrics.get("l1_no_new_entries") if metrics.get("entry_decision") == "no_new_entries" else None
    if isinstance(no_entry, dict):
        # board#519 A: an empty L1 pool closes both children with nothing to predict or recommend.
        summary = (f"run_id={run_id} entry_decision=no_new_entries "
                   f"l1_empty_reason={no_entry.get('l1_empty_reason')} screener_run_id={no_entry.get('screener_run_id')}")
        subtasks = [
            ("ml-predict", drop_count == 0, summary, True, seed_drop_error),
            ("recommendation", True, summary, True, None),
        ]

    # Error results carry no metrics, so only a recorded pre-ML phase failure
    # proves the children never ran; anything else stays a child error.
    failed_phase = next(
        (str(p.get("phase")) for p in reversed(phases or []) if isinstance(p, dict) and p.get("status") == "failed"),
        None,
    )
    upstream_failed = overall_status != "success" and failed_phase in PRE_ML_PIPELINE_PHASES

    def _payload(task: str, ok: bool, summary: str, reached: bool, task_error: str | None = None) -> dict:
        if overall_status == "success" and ok:
            status = "success"
        elif upstream_failed and not reached:
            status = "blocked"
            summary = f"{summary} upstream_pipeline_failed_at={failed_phase}"
        else:
            status = "error"
        payload: dict = {
            "task": task,
            "status": status,
            "summary": summary,
            "duration_ms": elapsed_ms,
            "run_id": run_id,
        }
        if run_date:
            payload["run_date"] = run_date
        if status != "success":
            payload["error"] = overall_error or task_error or f"{task}: no output"
        return payload

    async def _send(payload: dict, client: httpx.AsyncClient | None = None) -> None:
        await _callback_worker(payload, client=client)

    async_client_cls = getattr(httpx, "AsyncClient", None)
    if async_client_cls is object or not callable(async_client_cls):
        for subtask in subtasks:
            await _send(_payload(*subtask))
        return

    async with httpx.AsyncClient(timeout=15.0) as client:
        for subtask in subtasks:
            await _callback_worker(_payload(*subtask), client=client)


# ─── V2 trigger endpoint ─────────────────────────────────────────────────────


async def _record_pipeline_modal_bundle_telemetry(payload: dict[str, Any]) -> None:
    bundle = (
        payload.get("result")
        or payload.get("modal_prediction_bundle")
        or payload.get("result_summary")
        or {}
    )
    if not isinstance(bundle, dict):
        return
    elapsed_s = bundle.get("elapsed_s") or payload.get("elapsed_s")
    try:
        elapsed = float(elapsed_s)
    except (TypeError, ValueError):
        return
    if elapsed <= 0:
        return
    try:
        from services.cost_tracker import record_modal_call

        await record_modal_call(
            source="pipeline_v2_async_modal_prediction_callback",
            function_name="pipeline_prediction_bundle",
            compute_sec=elapsed,
            cpu=4.0,
            memory_mb=8192,
            meta={
                "wall_sec": elapsed,
                "run_id": payload.get("run_id") or bundle.get("run_id"),
                "run_date": payload.get("run_date") or bundle.get("run_date"),
                "input_count": bundle.get("n_input"),
                "stage_timings": bundle.get("stage_timings") or {},
                "capacity_contract": bundle.get("capacity_contract") or {},
                "request_transport": bundle.get("request_transport") or {},
                "callback_status": bundle.get("callback_status") or {},
                "state_gcs_uri": payload.get("state_gcs_uri") or bundle.get("state_gcs_uri"),
            },
        )
    except Exception as exc:  # noqa: BLE001 - telemetry must never block callback closure.
        logger.debug("[Pipeline V2] Modal bundle telemetry skipped: %s", exc)


@callback_router.post("/v2/modal-prediction/callback")
async def pipeline_modal_prediction_callback(request: Request) -> JSONResponse:
    """Durably hand Modal results to a checksum-verified Cloud Run continuation Job."""
    _check_service_token(request)
    payload = await request.json()
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="callback payload must be an object")
    callback_status = str(payload.get("status") or "").strip().lower()
    if callback_status == 'progress':
        progress = payload.get('progress') or {}
        if not isinstance(progress, dict) or progress.get('phase') != 'modal_inference' or not payload.get('run_id') or not payload.get('run_date'):
            raise HTTPException(400, 'invalid_modal_progress')
        async with httpx.AsyncClient(timeout=3) as client:
            await _callback_worker({'task':'pipeline-progress','status':'running','run_id':payload['run_id'],
                'run_date':payload['run_date'],'progress':progress}, client=client)
        return JSONResponse({'status':'observed'})
    if callback_status == "error":
        run_id = str(payload.get("run_id") or "").strip()
        run_date = str(payload.get("run_date") or "")[:10]
        error = str(payload.get("error") or "pipeline Modal prediction failed").strip()
        if not run_id or not run_date:
            raise HTTPException(status_code=400, detail="terminal error callback missing run_id or run_date")
        try:
            duration_ms = max(0, int(float(payload.get("elapsed_s") or 0) * 1000))
        except (TypeError, ValueError):
            duration_ms = 0
        await _callback_worker({
            "task": "pipeline",
            "status": "error",
            "summary": str(payload.get("summary") or error)[:500],
            "duration_ms": duration_ms,
            "run_id": run_id,
            "run_date": run_date,
            "error": error[:1000],
        })
        return JSONResponse(
            status_code=202,
            content={
                "status": "accepted",
                "terminal": "error",
                "run_id": run_id,
                "run_date": run_date,
            },
        )


    from services.pipeline_modal_handoff import dispatch_modal_prediction_continuation

    await _record_pipeline_modal_bundle_telemetry(payload)
    try:
        dispatch = await asyncio.to_thread(
            dispatch_modal_prediction_continuation,
            payload,
            jobs_client=_jobs_client,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("[Pipeline V2] Durable Modal continuation dispatch failed")
        raise HTTPException(
            status_code=502,
            detail=f"Modal continuation dispatch failed: {type(exc).__name__}: {exc}",
        ) from exc

    return JSONResponse(
        status_code=202,
        content={
            "status": "accepted",
            "run_id": dispatch["run_id"],
            "run_date": dispatch["run_date"],
            "execution_id": dispatch.get("execution_id"),
            "idempotent": bool(dispatch.get("idempotent")),
            "receipt_path": dispatch["receipt_path"],
        },
    )

@callback_router.post('/v2/input/callback')
async def input_dependency_callback(request: Request):
    _check_service_token(request)
    from services.pipeline_input_events import dispatch_ready
    payload = await request.json()
    try:
        result = await asyncio.to_thread(dispatch_ready, str(payload.get('stage_path') or ''), jobs_client=_jobs_client)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return result


@router.post("/v2/reconcile")
async def reconcile_pipeline_execution(
    request: Request, date: str = Query(...), run_id: str = Query(..., max_length=180),
    execution_name: str = Query("", max_length=512),
):
    """Reconcile only verified Cloud Run failures through the existing root owner."""
    _check_service_token(request)
    from services.pipeline_execution_status import failure_callback
    try:
        snapshot = await asyncio.to_thread(_jobs_client.pipeline_execution_status,
            run_date=date, run_id=run_id, execution_name=execution_name)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    callback = failure_callback(snapshot)
    if snapshot.get('state') == 'succeeded':
        from services.pipeline_prediction_recovery import log_gpu_queue, reconcile_modal_request
        recovery = await asyncio.to_thread(reconcile_modal_request, run_date=date, run_id=run_id)
        await asyncio.to_thread(log_gpu_queue, recovery, run_date=date, run_id=run_id)
        if recovery['reason'] != 'no_registered_modal_request':
            # A validated immutable L3 request owns progress after input recovery.
            # Earlier failed input attempts cannot fail its active successor.
            if recovery.get('error'):
                await _callback_worker({'task': 'pipeline', 'status': 'error', 'run_id': run_id,
                    'run_date': date, 'duration_ms': 0, 'error': recovery['error'],
                    'summary': recovery['error']})
            return {**snapshot, 'modal_recovery': recovery, 'reason': recovery['reason'],
                    'failure_callback_sent': bool(recovery.get('error'))}
        from services.pipeline_input_events import reconcile_inputs
        try:
            dependency = await asyncio.to_thread(reconcile_inputs, run_date=date, run_id=run_id, jobs_client=_jobs_client)
        except ValueError as exc:
            dependency = {'status': 'error', 'reason': str(exc), 'error': str(exc)}
        if dependency:
            if dependency.get('error'):
                await _callback_worker({'task': 'pipeline', 'status': 'error', 'run_id': run_id,
                    'run_date': date, 'duration_ms': 0, 'error': dependency['error'], 'summary': dependency['error']})
            return {**snapshot, 'input_recovery': dependency, 'reason': dependency['reason'],
                    'failure_callback_sent': bool(dependency.get('error'))}
        snapshot = {**snapshot, 'modal_recovery': recovery, 'reason': recovery['reason']}
        if recovery.get('error'):
            callback = {'task': 'pipeline', 'status': 'error', 'run_id': run_id,
                'run_date': date, 'duration_ms': 0, 'error': recovery['error'],
                'summary': recovery['error']}
    if callback is not None:
        # Callback authority rejects stale runs and refuses to overwrite success.
        # Never synthesize success from an async dispatcher having exited zero.
        await _callback_worker(callback)
    return {**snapshot, "failure_callback_sent": callback is not None}


@router.get('/v2/input/status')
async def input_work_status(request: Request, date: str, run_id: str = Query(..., max_length=180), phase: str = Query(...)):
    _check_service_token(request)
    from services.pipeline_input_work import observe_input_work
    try:
        return await asyncio.to_thread(observe_input_work, run_id=run_id, run_date=date, phase=phase)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/v2/resume")
async def pipeline_resume_preflight(request: Request, date: str = Query(...), run_id: str = Query(..., max_length=180)):
    _check_service_token(request)
    from services.pipeline_modal_handoff import failed_continuation_payload
    payload = await asyncio.to_thread(failed_continuation_payload, run_id=run_id, run_date=date, jobs_client=_jobs_client)
    return {"resumable": payload is not None, "run_id": run_id, "run_date": date}


@router.post("/v2/run")
async def trigger_pipeline_v2(
    request: Request,
    date: str = Query(default="", description="Run date (YYYY-MM-DD, default today TW)"),
):
    """Trigger the Cloud Run Job `pipeline-v2` and return 202 with execution id.

    The Job runs `pipeline_job_main.py` which drives run_pipeline_v2() to
    completion and POSTs Worker /api/admin/scheduler-callback when done. This
    endpoint returns as soon as the Job execution is accepted by Cloud Run
    (~1 s), not when the pipeline finishes.

    Worker subrequest timeout (~100-150 s) is far larger than the Jobs API
    round-trip, so no timeout concerns on the trigger side.
    """
    _check_service_token(request)
    requested_run_id = request.headers.get("X-Pipeline-Run-Id", "").strip()
    if requested_run_id and (
        len(requested_run_id) > 180
        or any(not (char.isalnum() or char in {"-", "_", ":", "."}) for char in requested_run_id)
    ):
        raise HTTPException(status_code=400, detail="invalid X-Pipeline-Run-Id")
    run_id = requested_run_id or f"pv2-{int(time.time())}-{uuid.uuid4().hex[:8]}"
    env_overrides = {"PIPELINE_PARENT_RUN_ID": run_id}
    if date:
        env_overrides["PIPELINE_RUN_DATE"] = date

    resume_from = request.headers.get("X-Pipeline-Resume-From", "").strip()
    if resume_from:
        from services.pipeline_modal_handoff import failed_continuation_payload, dispatch_modal_prediction_continuation
        payload = await asyncio.to_thread(failed_continuation_payload, run_id=resume_from, run_date=date, jobs_client=_jobs_client)
        if payload is None:
            raise HTTPException(status_code=409, detail="pipeline_modal_resume_execution_not_failed")
        dispatch = await asyncio.to_thread(dispatch_modal_prediction_continuation, payload,
                                          jobs_client=_jobs_client, resumed_run_id=run_id)
        return JSONResponse(status_code=202, content={"status": "resumed", "run_id": run_id,
            "execution_name": dispatch["execution_name"], "execution_id": dispatch["execution_id"],
            "reused_verified_predictions": True})

    try:
        async with _PIPELINE_RUN_LOCK:
            execution = await asyncio.to_thread(_jobs_client.run_job, env_overrides=env_overrides)
    except JobAlreadyRunningError as e:
        raise HTTPException(
            status_code=409,
            detail={
                "message": "pipeline-v2 already has an active execution",
                "execution_id": e.execution.execution_id,
                "execution_name": e.execution.execution_name,
                "date": date or "today",
            },
        ) from e
    except Exception as e:  # noqa: BLE001
        logger.exception("[Pipeline V2] Failed to trigger Job execution")
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run Jobs trigger failed: {type(e).__name__}: {e}",
        ) from e

    logger.info(
        "[Pipeline V2] Triggered run_id=%s date=%s execution=%s",
        run_id,
        date or "today",
        execution.execution_id,
    )
    return JSONResponse(
        status_code=202,
        content={
            "status": "triggered",
            "run_id": run_id,
            "date": date or "today",
            "execution_id": execution.execution_id,
            "execution_name": execution.execution_name,
            "note": (
                "Pipeline running as Cloud Run Job; scheduler:run:pipeline will be "
                "overwritten on completion via /api/admin/scheduler-callback."
            ),
        },
    )


@router.get('/v2/premarket-state')
async def premarket_state(request:Request,date:str,run_id:str):
    _check_service_token(request)
    from services.premarket_pipeline import enabled,read_seal
    if not enabled():raise HTTPException(409,'premarket_owner_disabled')
    from services.premarket_publication import read as read_publication
    # A contract violation is a 409, never a 500: the Worker retries 5xx as an unavailable controller.
    try:
        receipt=await asyncio.to_thread(read_seal,date,run_id)
        publication=await asyncio.to_thread(read_publication,date,run_id) if receipt else None
    except ValueError as exc:raise HTTPException(409,str(exc)) from exc
    return {'status':'sealed' if receipt else 'waiting','receipt':receipt,'publication':publication}

@router.post('/v2/premarket-postclose')
async def premarket_postclose(request:Request):
    """14:20 dispatcher: run sealed morning research in the dataset-snapshot job after the close."""
    _check_service_token(request)
    from services.premarket_pipeline import enabled
    from services.premarket_postclose import dispatch_day
    if not enabled():raise HTTPException(409,'premarket_owner_disabled')
    body=await request.json()
    job_name=(os.environ.get('DATASET_SNAPSHOT_JOB_NAME') or os.environ.get('PIPELINE_DATASET_SNAPSHOT_JOB_NAME') or '').strip()
    if not job_name:raise HTTPException(409,'postclose_job_not_configured')
    try:return await asyncio.to_thread(dispatch_day,body['trade_date'],jobs_client=CloudRunJobsClient(job_name=job_name))
    except ValueError as exc:raise HTTPException(409,str(exc)) from exc

@router.post('/v2/premarket-resume')
async def premarket_resume(request:Request):
    _check_service_token(request)
    from services.premarket_pipeline import enabled,dispatch
    if not enabled():raise HTTPException(409,'premarket_owner_disabled')
    body=await request.json()
    # Deterministic refusals (seal mismatch, frozen inputs, identity change) are 409 so the Worker
    # fails them at once; only an unexpected fault stays 5xx and is retried until the deadline.
    try:return await asyncio.to_thread(dispatch,body['receipt'],body['context'],jobs_client=_jobs_client)
    except (KeyError,ValueError) as exc:raise HTTPException(409,str(exc)) from exc


@callback_router.post('/v2/oof-input/callback')
async def oof_input_dependency_callback(request: Request):
    _check_service_token(request)
    from services.oof_prep_events import dispatch_ready
    payload = await request.json()
    try:
        return await asyncio.to_thread(dispatch_ready, str(payload.get('stage_path') or ''))
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
