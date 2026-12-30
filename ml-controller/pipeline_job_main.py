"""
pipeline_job_main.py — Cloud Run Job entrypoint for daily pipeline V2.

Invoked as `python -m pipeline_job_main` by the Cloud Run Job `pipeline-v2`.
Reads PIPELINE_RUN_DATE from env (Worker sets it at trigger time), runs the
existing LangGraph pipeline to completion, and POSTs the result back to
Worker via the shared _callback_worker helper.

Replaces the fire-and-forget asyncio.create_task path that used to live in
routers/pipeline.py — Cloud Run Service would idle-kill the background task
after ~15 min, leaving predictions unwritten.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta

# Reuse the callback + sub-task emission helpers from the router module so
# Worker's dashboard tiles behave identically to the old implementation.
from routers.pipeline import _callback_worker, _emit_subtask_callbacks
from services.cloud_run_jobs_client import CloudRunJobsClient, JobExecution

# One JSON object per line (Cloud Logging jsonPayload, with root_ticket_id when set).
from services.json_logging import configure_json_logging  # noqa: E402

configure_json_logging(logging.INFO)
logger = logging.getLogger("pipeline_job")


def _snapshot_export_start_date(run_date: str) -> str:
    try:
        lookback_days = int(os.environ.get("STOCKVISION_RESEARCH_SNAPSHOT_LOOKBACK_DAYS", "504") or "504")
    except ValueError:
        lookback_days = 504
    lookback_days = max(30, min(lookback_days, 1600))
    return (datetime.strptime(run_date, "%Y-%m-%d") - timedelta(days=lookback_days)).strftime("%Y-%m-%d")


def _falsey_env(name: str, default: str = "") -> bool:
    return os.environ.get(name, default).strip().lower() in {"0", "false", "no", "off"}


def _truthy_env(name: str, default: str = "") -> bool:
    return os.environ.get(name, default).strip().lower() in {"1", "true", "yes", "on"}


def _dataset_snapshot_job_name() -> str:
    return (
        os.environ.get("DATASET_SNAPSHOT_JOB_NAME", "")
        or os.environ.get("PIPELINE_DATASET_SNAPSHOT_JOB_NAME", "")
    ).strip()


def _snapshot_followup_mode() -> str:
    return os.environ.get("STOCKVISION_DEFERRED_SNAPSHOT_FOLLOWUP_MODE", "auto").strip().lower()


def _should_trigger_snapshot_job(mode: str, job_name: str) -> bool:
    if mode in {"inline", "blocking", "sync", "synchronous"}:
        return False
    if mode in {"cloud_run_job", "job", "detached", "async_job"}:
        return True
    return bool(job_name)


def _snapshot_job_env(*, run_date: str, run_id: str, premarket_input_uri: str = "", snapshot_enabled: bool = True) -> dict[str, str]:
    env = {
        "DATASET_SNAPSHOT_RUN_DATE": run_date,
        "DATASET_SNAPSHOT_PARENT_RUN_ID": run_id,
        "DATASET_SNAPSHOT_PRODUCER_RUN_ID": f"{run_id}:snapshot",
    }
    if premarket_input_uri:
        env["PIPELINE_PREMARKET_POSTWRITE_INPUT_GCS_URI"] = premarket_input_uri
    if not snapshot_enabled:
        env["DATASET_SNAPSHOT_SKIP_EXPORT"] = "1"
    return env


def _trigger_deferred_snapshot_job(*, run_date: str, run_id: str, premarket_input_uri: str = "", snapshot_enabled: bool = True) -> JobExecution:
    job_name = _dataset_snapshot_job_name()
    if not job_name:
        raise RuntimeError("DATASET_SNAPSHOT_JOB_NAME not configured")
    client = CloudRunJobsClient(job_name=job_name)
    return client.run_job(
        env_overrides=_snapshot_job_env(run_date=run_date, run_id=run_id,
                                        premarket_input_uri=premarket_input_uri, snapshot_enabled=snapshot_enabled),
        reject_if_running=not _falsey_env("DATASET_SNAPSHOT_JOB_REJECT_IF_RUNNING", "0"),
    )


async def _run_deferred_snapshot_inline(*, run_date: str, run_id: str) -> None:
    """Close the deferred research-snapshot loop inside the pipeline job.

    The graph intentionally reports `snapshot=deferred` so serving callbacks can
    continue quickly. This inline fallback keeps compatibility when no detached
    dataset snapshot Job is configured.
    """
    started = time.time()
    status = "error"
    summary = ""
    error: str | None = None
    try:
        from services.dataset_snapshot_exporter import (
            DatasetSnapshotExportRequest,
            export_daily_research_snapshots,
        )

        export_run_id = f"{run_id}:snapshot"
        request = DatasetSnapshotExportRequest(
            business_date=run_date,
            start_date=_snapshot_export_start_date(run_date),
            end_date=run_date,
            producer_run_id=export_run_id,
            include_signals=True,
        )
        combined = await asyncio.to_thread(export_daily_research_snapshots, request)
        snapshots = combined.get("snapshots") or {}
        backtest = ((snapshots.get("backtest_dataset") or {}).get("snapshot") or {})
        price = ((snapshots.get("price_history") or {}).get("snapshot") or {})
        status = "success"
        summary = (
            f"run_id={export_run_id} "
            f"backtest={backtest.get('snapshot_id')} rows={backtest.get('row_count')} "
            f"price={price.get('snapshot_id')} rows={price.get('row_count')}"
        )
    except Exception as e:  # noqa: BLE001
        logger.exception("[JobEntry] Deferred dataset snapshot follow-up failed")
        error = f"{type(e).__name__}: {e}"
        summary = f"run_id={run_id}:snapshot {error[:180]}"

    await _callback_worker({
        "task": "dataset-snapshot-export",
        "status": status,
        "summary": summary,
        "duration_ms": int((time.time() - started) * 1000),
        "run_id": f"{run_id}:snapshot",
        "run_date": run_date,
        **({"error": error} if error else {}),
    })


async def _run_deferred_snapshot_followup(*, run_date: str, run_id: str, premarket_input_uri: str = "", snapshot_enabled: bool = True) -> None:
    """Start the deferred research-snapshot loop without extending pipeline-v2.

    When DATASET_SNAPSHOT_JOB_NAME is configured, pipeline-v2 only triggers the
    detached Job and exits after callbacks. The detached Job writes GCS/D1
    manifests and emits the terminal dataset-snapshot-export callback.
    """
    from services.allocator_contract_guard import allocator_contract_guard_enabled

    if allocator_contract_guard_enabled():
        logger.warning("[AllocatorContractGuard] Deferred dataset snapshot follow-up skipped")
        return
    if _falsey_env("STOCKVISION_DEFERRED_SNAPSHOT_FOLLOWUP", "1") and not premarket_input_uri:
        return
    if not run_date:
        return

    mode = _snapshot_followup_mode()
    job_name = _dataset_snapshot_job_name()
    if not _should_trigger_snapshot_job(mode, job_name):
        if premarket_input_uri:
            from services.premarket_postwrite import run_premarket_postwrite
            await run_premarket_postwrite(premarket_input_uri)
        if snapshot_enabled:
            await _run_deferred_snapshot_inline(run_date=run_date, run_id=run_id)
        else:
            await _callback_worker({"task": "dataset-snapshot-export", "status": "success",
                                    "summary": f"run_id={run_id}:snapshot postwrite=complete snapshot=disabled",
                                    "duration_ms": 0, "run_id": f"{run_id}:snapshot", "run_date": run_date})
        return

    started = time.time()
    export_run_id = f"{run_id}:snapshot"
    try:
        execution = await asyncio.to_thread(
            _trigger_deferred_snapshot_job,
            run_date=run_date,
            run_id=run_id,
            premarket_input_uri=premarket_input_uri,
            snapshot_enabled=snapshot_enabled,
        )
        await _callback_worker({
            "task": "dataset-snapshot-export",
            "status": "triggered",
            "summary": (
                f"run_id={export_run_id} job={job_name} "
                f"execution={execution.execution_id} callback expected"
            ),
            "duration_ms": int((time.time() - started) * 1000),
            "run_id": export_run_id,
            "run_date": run_date,
        })
    except Exception as e:  # noqa: BLE001
        logger.exception("[JobEntry] Failed to trigger detached dataset snapshot job")
        error = f"{type(e).__name__}: {e}"
        await _callback_worker({
            "task": "dataset-snapshot-export",
            "status": "error",
            "summary": f"run_id={export_run_id} detached trigger failed: {error[:180]}",
            "duration_ms": int((time.time() - started) * 1000),
            "run_id": export_run_id,
            "run_date": run_date,
            "error": error,
        })


def _sequence_adj_open_null_alert(result: dict | None) -> dict | None:
    """Extract non-zero serving sequence adj_open null telemetry for Worker operator alert (board#671)."""
    if not isinstance(result, dict):
        return None
    metrics = result.get("metrics")
    if not isinstance(metrics, dict):
        return None
    seq_summary = metrics.get("sequence_input_summary")
    if not isinstance(seq_summary, dict):
        return None
    meta = seq_summary.get("sequence_dataset_meta")
    if not isinstance(meta, dict):
        return None
    raw_count = meta.get("adj_open_null_count")
    if isinstance(raw_count, bool) or not isinstance(raw_count, int) or raw_count <= 0:
        return None
    sample = meta.get("adj_open_null_symbols_sample")
    return {
        "adj_open_null_count": raw_count,
        "affected_symbol_count": int(meta.get("adj_open_null_symbol_count") or 0),
        "symbols_sample": [str(s) for s in sample[:10]] if isinstance(sample, list) else [],
        "capture_id": str(meta.get("capture_id") or ""),
        "decision_date": str(meta.get("decision_date") or ""),
    }


def _extreme_vol_admission_alert(result: dict | None) -> dict | None:
    """Extract non-statistical invalid extreme-vol admission gate payload for Worker alert (Card #1015 CR r3 #3)."""
    if not isinstance(result, dict):
        return None
    direct = result.get("l4_extreme_vol_admission_alert")
    if isinstance(direct, dict) and direct.get("status") == "invalid":
        return direct
    metrics = result.get("metrics")
    if not isinstance(metrics, dict):
        return None
    from graphs.daily_pipeline_v2 import extreme_vol_admission_alert_payload
    return extreme_vol_admission_alert_payload(metrics.get("extreme_vol_admission"))


def _read_premarket_redispatch_decision(uri: str) -> dict:
    from services import premarket_pipeline

    b = premarket_pipeline.bucket()
    root = f"gs://{b.name}/"
    if not uri.startswith(root):
        raise ValueError("premarket_input_bucket_mismatch")
    body = json.loads(b.blob(uri[len(root):]).download_as_bytes())
    return premarket_pipeline.resume_redispatch_decision(body["receipt"], body["context"])


async def _run() -> int:
    """Execute run_pipeline_v2, callback Worker, return process exit code."""
    from graphs.daily_pipeline_v2 import (
        run_pipeline_v2,
        run_pipeline_v2_from_modal_prediction_callback,
        run_pipeline_v2_from_snapshot_recovery,
        run_pipeline_v2_until_modal_prediction_spawn,
    )

    run_date = os.environ.get("PIPELINE_RUN_DATE", "") or ""
    run_id = os.environ.get(
        "CLOUD_RUN_EXECUTION",
        f"job-{int(time.time())}-{uuid.uuid4().hex[:8]}",
    )
    run_id = os.environ.get("PIPELINE_PARENT_RUN_ID", "").strip() or run_id
    saved_l2_mode = _truthy_env('PIPELINE_SAVED_L2_RESUME_MODE')
    saved_pre_l2_mode = _truthy_env('PIPELINE_SAVED_PRE_L2_RESUME_MODE')
    input_mode = _truthy_env('PIPELINE_INPUT_CONTINUATION_MODE')
    premarket_mode = _truthy_env('PIPELINE_PREMARKET_RESUME_MODE')
    continuation_mode = _truthy_env("PIPELINE_MODAL_CONTINUATION_MODE")
    snapshot_recovery_mode = _truthy_env("PIPELINE_SNAPSHOT_RECOVERY_MODE")
    from services.allocator_contract_guard import assert_allocator_contract_run_date

    assert_allocator_contract_run_date(run_date, label="pipeline-v2")

    logger.info("[JobEntry] Starting pipeline V2 run_id=%s date=%s", run_id, run_date or "today")

    from services.pipeline_progress import report
    await report("startup")

    t0 = time.time()
    status = "error"
    summary = ""
    error: str | None = None
    result: dict | None = None
    emit_subtasks = True

    try:
        if sum([continuation_mode,snapshot_recovery_mode,premarket_mode,input_mode,saved_l2_mode,saved_pre_l2_mode])>1:
            raise ValueError("pipeline continuation and snapshot recovery modes are mutually exclusive")
        if saved_pre_l2_mode:
            from services.pipeline_saved_pre_l2_resume import resume_saved_pre_l2
            result = await resume_saved_pre_l2(run_date=run_date, run_id=run_id)
        elif saved_l2_mode:
            from services.pipeline_saved_l2_resume import resume_saved_l2
            result = await resume_saved_l2(run_date=run_date, run_id=run_id)
        elif input_mode:
            from graphs.daily_pipeline_v2 import run_pipeline_v2_from_input_event
            result = await run_pipeline_v2_from_input_event(stage_path=os.environ.get('PIPELINE_INPUT_STAGE', ''),
                run_date=run_date, producer_run_id=run_id)
        elif premarket_mode:
            uri = os.environ.get('PIPELINE_PREMARKET_INPUT_GCS_URI', '')
            if os.environ.get('PIPELINE_PREMARKET_COMPLETED_ONLY', '').strip() == '1':
                from graphs.daily_pipeline_v2 import reconcile_completed_premarket
                result = await reconcile_completed_premarket(uri)
            else:
                from graphs.daily_pipeline_v2 import run_pipeline_v2_from_premarket
                result = await run_pipeline_v2_from_premarket(uri)
        elif snapshot_recovery_mode:
            source_gcs_uri = os.environ.get("PIPELINE_SNAPSHOT_RECOVERY_SOURCE_GCS_URI", "").strip()
            result = await run_pipeline_v2_from_snapshot_recovery(
                source_gcs_uri=source_gcs_uri,
                run_date=run_date,
                producer_run_id=run_id,
            )
        elif continuation_mode:
            from services.pipeline_modal_handoff import load_verified_modal_prediction_bundle

            result_gcs_uri = os.environ.get("PIPELINE_MODAL_RESULT_GCS_URI", "").strip()
            result_checksum = os.environ.get("PIPELINE_MODAL_RESULT_CHECKSUM", "").strip()
            state_gcs_uri = os.environ.get("PIPELINE_STATE_GCS_URI", "").strip()
            bundle = await asyncio.to_thread(
                load_verified_modal_prediction_bundle,
                result_gcs_uri=result_gcs_uri,
                expected_checksum=result_checksum,
            )
            callback_payload = {
                "schema_version": "pipeline-modal-prediction-callback-v2",
                "run_date": run_date,
                "run_id": run_id,
                "state_gcs_uri": state_gcs_uri,
                "prediction_source_run_id": os.environ.get("PIPELINE_MODAL_SOURCE_RUN_ID", "") or run_id,
                "elapsed_s": os.environ.get("PIPELINE_MODAL_ELAPSED_S", ""),
                "result_gcs_uri": result_gcs_uri,
                "result_checksum": result_checksum,
                "result": bundle,
            }
            del bundle
            result = await run_pipeline_v2_from_modal_prediction_callback(callback_payload)
        elif _truthy_env("PIPELINE_MODAL_PREDICTION_CALLBACK_ENABLED"):
            result = await run_pipeline_v2_until_modal_prediction_spawn(
                run_date=run_date,
                producer_run_id=run_id,
            )
        else:
            result = await run_pipeline_v2(run_date=run_date, producer_run_id=run_id)
        if isinstance(result, dict) and result.get("status") == "completed":
            status = "success"
            metrics = result.get("metrics") or {}
            snapshot_status = (metrics.get("dataset_snapshot_export") or {}).get("status", "n/a")
            error_count = len(result.get("errors") or [])
            summary = (
                f"run_id={run_id} "
                f"preds={metrics.get('predictions_written', 0)} "
                f"recos_updated={metrics.get('recommendations_updated', 0)} "
                f"seed_rows={metrics.get('recommendation_seed_rows', 0)} "
                f"llm_reasons={metrics.get('llm_reasons_count', 0)} "
                f"snapshot={snapshot_status} "
                f"errors={error_count}"
            )
            if result.get("entry_decision") == "no_new_entries":
                summary += f" entry_decision=no_new_entries l1_empty_reason={result.get('l1_empty_reason')}"
            held_risk = result.get("l4_held_risk_load")
            if isinstance(held_risk, dict) and held_risk.get("status"):
                summary += f" held_risk={held_risk['status']}"
            beta_ref = result.get("l4_beta_reference")
            if isinstance(beta_ref, dict) and beta_ref.get("status") and beta_ref.get("status") != "ok":
                summary += f" beta_ref={beta_ref['status']}"
            extreme_vol_alert = _extreme_vol_admission_alert(result)
            if extreme_vol_alert is not None:
                reasons_str = ",".join(extreme_vol_alert.get("reasons") or ["unknown"])
                summary += f" extreme_vol_gate=invalid({reasons_str})"
        elif isinstance(result,dict) and result.get('status')=='awaiting_premarket':
            await report('awaiting_premarket', status='waiting')
            status='triggered'
            emit_subtasks=False
            atomic_readiness=(result.get('input_readiness') or {}).get('atomic_inputs','waiting')
            summary=('awaiting_premarket l3_sealed=true cloud_compute_stopped=true '
                     f'atomic_inputs={atomic_readiness}')
        elif isinstance(result, dict) and result.get("status") == "deferred":
            status = "triggered"
            emit_subtasks = False
            metrics = result.get("metrics") or {}
            async_state = metrics.get("async_modal_prediction") or {}
            input_state = metrics.get('async_input_dependency') or {}
            await report('input_' + str(input_state['stage']) if input_state.get('stage') else 'modal_prediction', status='waiting')
            summary = (
                f"run_id={run_id} "
                f"dependency={result.get('deferred_reason')} cloud_compute_stopped=true "
                f"stage={input_state.get('stage') or 'modal_prediction'} "
                f"modal_prediction={async_state.get('status', 'not_started')} "
                f"function_call_id={async_state.get('function_call_id')} "
                f"callback expected"
            )
        else:
            err_detail = result.get("error") if isinstance(result, dict) else str(result)
            error = str(err_detail or "pipeline returned non-completed status")
            summary = f"run_id={run_id} {error[:120]}"
    except Exception as e:  # noqa: BLE001
        logger.exception("[JobEntry] Pipeline failed")
        error = f"{type(e).__name__}: {e}"
        summary = f"run_id={run_id} {error[:120]}"

    elapsed_ms = int((time.time() - t0) * 1000)
    seq_adj_open_alert = _sequence_adj_open_null_alert(result) if status in {"success", "triggered"} else None
    if seq_adj_open_alert is not None:
        summary += f" adj_open_null={seq_adj_open_alert['adj_open_null_count']}"
    overall_payload: dict = {
        "task": "pipeline",
        "status": status,
        "summary": summary,
        "duration_ms": elapsed_ms,
        "run_id": run_id,
    }
    if seq_adj_open_alert is not None:
        overall_payload["sequence_adj_open_null"] = seq_adj_open_alert
    if isinstance(result,dict) and result.get('l3_receipt'):
        overall_payload['l3_receipt']=result['l3_receipt']
    if isinstance(result,dict) and result.get('serving_publication_checksum'):
        # The Worker verifies this receipt and waits for the after-close dispatch.
        overall_payload['serving_publication_checksum']=result['serving_publication_checksum']
    if status == "success" and isinstance(result, dict) and result.get("entry_decision") == "no_new_entries":
        # board#519 A: the Worker re-reads the funnel before treating the session as no-entry.
        overall_payload["entry_decision"] = "no_new_entries"
        overall_payload["l1_empty_reason"] = result.get("l1_empty_reason")
    if (status == "success" and isinstance(result, dict) and isinstance(result.get("l4_held_risk_load"), dict)
            and result["l4_held_risk_load"].get("status")):
        # board#673: held-risk D1 read fell back to the sealed capture; the Worker alerts once per day.
        overall_payload["l4_held_risk_load"] = result["l4_held_risk_load"]
    if (
        status == "success"
        and isinstance(result, dict)
        and isinstance(result.get("l4_beta_reference"), dict)
        and result["l4_beta_reference"].get("status")
        and result["l4_beta_reference"].get("status") != "ok"
    ):
        overall_payload["l4_beta_reference"] = result["l4_beta_reference"]
    extreme_vol_alert = _extreme_vol_admission_alert(result) if status == "success" else None
    if extreme_vol_alert is not None:
        # Card #1015 CR r3 #3: non-statistical invalid extreme-vol admission gate; Worker alerts once per day.
        overall_payload["l4_extreme_vol_admission_alert"] = extreme_vol_alert
    if run_date:
        overall_payload["run_date"] = run_date
    if error:
        overall_payload["error"] = error
    if premarket_mode and status not in {"success", "triggered"}:
        redispatchable = False
        redispatch_reason = "decision_error"
        try:
            uri = os.environ.get("PIPELINE_PREMARKET_INPUT_GCS_URI", "").strip()
            if not uri:
                raise ValueError("premarket_input_uri_missing")
            decision = await asyncio.to_thread(_read_premarket_redispatch_decision, uri)
            redispatchable = bool(decision.get("redispatchable"))
            redispatch_reason = str(decision.get("reason") or "")[:120]
        except Exception as exc:  # noqa: BLE001
            logger.warning("[JobEntry] premarket redispatch decision failed (fail-closed): %s", exc)
            redispatchable = False
            redispatch_reason = f"{type(exc).__name__}: {exc}"[:120]
        overall_payload["premarket_redispatchable"] = redispatchable
        overall_payload["premarket_redispatch_reason"] = redispatch_reason
        if redispatchable:
            # Controller will redispatch this run before cutoff; do not emit terminal error
            # callbacks for ml-predict/recommendation while the parent run remains waiting.
            emit_subtasks = False

    await _callback_worker(overall_payload)
    if emit_subtasks:
        from services.pipeline_progress import _completed as pipeline_phases
        await _emit_subtask_callbacks(
            run_id, result, status, error, elapsed_ms, run_date=run_date or None, phases=list(pipeline_phases),
        )

    snapshot_state = ((result or {}).get("metrics") or {}).get("dataset_snapshot_export") or {}
    if status == "success" and snapshot_state.get("status") == "deferred":
        await _run_deferred_snapshot_followup(
            run_date=run_date,
            run_id=run_id,
            premarket_input_uri=(os.environ.get("PIPELINE_PREMARKET_INPUT_GCS_URI", "") if premarket_mode else ""),
            snapshot_enabled=snapshot_state.get("snapshot_enabled", True) is not False,
        )

    logger.info(
        "[JobEntry] Pipeline finished: status=%s elapsed=%dms", status, elapsed_ms
    )
    return 0 if status in {"success", "triggered"} else 1


def main() -> None:
    from pg_mirror.hook import install as install_pg_mirror_hook

    install_pg_mirror_hook(source="controller:pipeline-v2")
    exit_code = asyncio.run(_run())
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
