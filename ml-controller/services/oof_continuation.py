"""Bounded waiting for verified cloud compute, separate from failed dependencies."""

# Two serialized OOF runs may each use eight hours, followed by a five-hour
# full fit. Worker polling backs off to 30 minutes; 64 polls cover that budget.
COMPUTE_WAIT_MAX_ATTEMPTS = 64
FAILURE_MAX_ATTEMPTS = 12


def continuation_limit(result):
    full_fit = result.get('full_fit_dispatch') or {}
    orch_result = (full_fit.get('dispatch') or {}).get('orchestrator_result') or {}
    running_full_fit = (
        (full_fit.get('reason') == 'modal_full_fit_still_running'
         and (full_fit.get('modal_poll') or {}).get('status') == 'pending')
        or full_fit.get('external_compute_pending') is True
    )
    newly_dispatched = (
        full_fit.get('status') == 'dispatched'
        and bool(full_fit.get('run_id'))
        and (
            bool(orch_result.get('function_call_id'))
            or (orch_result.get('producer') == 'colab' and bool(orch_result.get('request_sha256')))
        )
    )
    if (not result.get('nav_retry_required')
            and (result.get('external_compute_pending') is True or running_full_fit or newly_dispatched)):
        return COMPUTE_WAIT_MAX_ATTEMPTS
    return FAILURE_MAX_ATTEMPTS


def _read_dispatch(bucket, cohort_id):
    import json
    blob = bucket.blob(f'walk_forward/oof_cohorts/{cohort_id}/dispatch.json')
    if not blob.exists():
        return None
    data = json.loads(blob.download_as_text())
    return data if isinstance(data, dict) else None


def _read_dispatch_call_id(bucket, cohort_id):
    dispatch = _read_dispatch(bucket, cohort_id)
    if not dispatch:
        return None
    return dispatch.get('function_call_id') or None


def _cohort_manifest_exists(bucket, cohort_id) -> bool:
    return bool(bucket.blob(f'walk_forward/oof_cohorts/{cohort_id}/manifest.json').exists())


async def probe_exact_cohort_wait(bucket, cohort_id):
    """Never replace a running call or count a failed call as healthy waiting."""
    import asyncio
    dispatch = await asyncio.to_thread(_read_dispatch, bucket, cohort_id)
    if not dispatch:
        return {}
    status = str(dispatch.get('status') or '').strip()
    producer = str(dispatch.get('producer') or '').strip().lower()
    if status == 'external_abandoned':
        raise ValueError('oof_exact_cohort_external_abandoned')
    if status == 'external_requested' or (producer == 'colab' and status != 'terminal_completed'):
        if await asyncio.to_thread(_cohort_manifest_exists, bucket, cohort_id):
            return {'manifest_published': True}
        from services.external_producer import inspect_external_heartbeat, read_dispatch_producers
        heartbeat = await asyncio.to_thread(inspect_external_heartbeat, bucket, cohort_id)
        persisted_oof, persisted_ff = read_dispatch_producers(dispatch)
        authorized_at = heartbeat.get('authorized_at') or dispatch.get('authorized_at')
        return {
            'external_compute_pending': True,
            'producer': producer or 'colab',
            **({'oof_producer': persisted_oof} if persisted_oof else {}),
            **({'full_fit_producer': persisted_ff} if persisted_ff else {}),
            **({'authorized_at': authorized_at} if authorized_at else {}),
            'request_path': dispatch.get('request_path'),
            'request_sha256': dispatch.get('request_sha256'),
            'external_runner_stale': bool(heartbeat['stale']),
            'external_heartbeat': heartbeat,
        }
    call_id = dispatch.get('function_call_id') or None
    if not call_id:
        return {}
    from services.modal_client import probe_modal_function_call
    probe = await probe_modal_function_call(call_id)
    if probe.get('status') == 'completed' and await asyncio.to_thread(_cohort_manifest_exists, bucket, cohort_id):
        return {'manifest_published': True}
    if probe.get('status') in ('failed', 'completed'):
        raise ValueError('oof_exact_cohort_terminal_without_ready_manifest:' + probe['status'])
    return {'external_compute_pending': probe.get('status') == 'running',
            'function_call_id': call_id, 'compute_probe': probe}
