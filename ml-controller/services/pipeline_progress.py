"""Best-effort phase telemetry; never controls continuation or trading decisions."""
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import logging
import os
import time

import httpx

_started = None
_completed = []
_current = None  # (name, started_at) of the open node phase
_substage = None  # the armed sub-stage inside that phase, see substage()
_nested_ms = 0.0  # sub-stage time; each node phase excludes what ran inside it


def report_batches(stage, path, results):
    """Use receipts already loaded by the dependency owner; no extra GCS reads."""
    if stage.get('oof_resume') or os.environ.get('STOCKVISION_NOOP_CALLBACK') == '1':
        return
    url = os.environ.get('STOCKVISION_WORKER_URL', '').rstrip('/')
    token = os.environ.get('STOCKVISION_AUTH_TOKEN')
    if not url or not token:
        return
    import hashlib
    payload = {'task': 'pipeline-batch-progress', 'run_id': stage['run_id'], 'run_date': stage['run_date'],
        'progress': {'stage_id': hashlib.sha256(path.encode()).hexdigest(),
            'phase': 'input_prep' if stage.get('resume_phase') == 'pre_l2' else 'prepare_prediction_request',
            'completed': sum(r is not None and not r.get('error') for r in results),
            'total': len(results), 'observed_at': datetime.now(timezone.utc).isoformat()}}
    try:
        response = httpx.post(url + '/api/admin/scheduler-callback', json=payload,
            headers={'Authorization': 'Bearer ' + token}, timeout=3)
        response.raise_for_status()
    except Exception as exc:
        logging.getLogger(__name__).warning('Pipeline batch progress unavailable: %s', type(exc).__name__)


def node_result_status(name, update):
    """Reflect explicit shadow/sidecar outcomes without changing graph control."""
    key = {'node_capture_atomic_inputs': 'paired_nav_atomic_inputs',
           'node_prepare_sequence_inputs': 'sequence_input_summary'}.get(name)
    result = update.get(key) if key and isinstance(update, dict) else None
    status = result.get('status') if isinstance(result, dict) else None
    return 'blocked' if status == 'blocked' else 'failed' if status in ('failed', 'error') else 'completed'


def completed(name, elapsed_ms, *, status='completed', started_at=None):
    _completed.append({'phase': name, 'elapsed_ms': round(elapsed_ms), 'status': status,
        'started_at': started_at, 'completed_at': datetime.now(timezone.utc).isoformat()})


async def report(phase, *, status='running', phase_started_at=None):
    global _started
    run_id = os.environ.get('PIPELINE_PARENT_RUN_ID') or os.environ.get('CLOUD_RUN_EXECUTION')
    run_date = os.environ.get('PIPELINE_RUN_DATE')
    url = os.environ.get('STOCKVISION_WORKER_URL', '').rstrip('/')
    token = os.environ.get('STOCKVISION_AUTH_TOKEN')
    if not all((run_id, run_date, url, token)) or os.environ.get('STOCKVISION_NOOP_CALLBACK') == '1':
        return
    now = datetime.now(timezone.utc).isoformat()
    _started = _started or phase_started_at or now
    payload = {'task': 'pipeline-progress', 'status': 'running', 'run_id': run_id, 'run_date': run_date,
        'progress': {'phase': phase, 'status': status, 'started_at': _started,
            'phase_started_at': phase_started_at or now, 'observed_at': now,
            'execution_id': os.environ.get('CLOUD_RUN_EXECUTION', ''), 'completed': _completed[-32:]}}
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            response = await client.post(url + '/api/admin/scheduler-callback', json=payload,
                headers={'Authorization': 'Bearer ' + token})
            response.raise_for_status()
    except Exception as exc:
        # Do not log provider URLs/tokens. Telemetry outage cannot fail inference.
        logging.getLogger(__name__).warning('Pipeline progress unavailable: %s', type(exc).__name__)


@asynccontextmanager
async def phase(name, *, deferred_exception=()):
    global _current
    started_at = datetime.now(timezone.utc).isoformat()
    await report(name, phase_started_at=started_at)
    started, nested_before, outer = time.monotonic(), _nested_ms, _current
    _current = (name, started_at)
    outcome = {'status': 'completed'}
    try:
        yield outcome
    except BaseException as exc:
        outcome['status'] = 'waiting' if isinstance(exc, deferred_exception) else 'failed'
        raise
    finally:
        _current = outer
        status = outcome['status']
        # A sub-stage already has its own receipt; counting it here too would show it on two cards.
        elapsed = (time.monotonic()-started)*1000 - (_nested_ms-nested_before)
        completed(name, max(0.0, elapsed), status=status, started_at=started_at)
        await report(name, status=status, phase_started_at=started_at)


@asynccontextmanager
async def substage(name, *, deferred_exception=()):
    """Arm a stage that may run inside the current node phase. Only begin(name) inside starts
    it, so a call that does no such work (e.g. one returning a sealed receipt) records nothing.
    Once begun, its time becomes its own receipt and is excluded from the enclosing phase."""
    global _substage, _nested_ms
    # Keep our own reference: the exit never reads the global back, so whatever another
    # caller left there cannot make this receipt wrong or raise.
    armed = {'name': name}
    outer, _substage = _substage, armed
    status = 'completed'
    try:
        yield
    except BaseException as exc:
        status = 'waiting' if isinstance(exc, deferred_exception) else 'failed'
        raise
    finally:
        if _substage is armed:
            _substage = outer
        if 'started' in armed:
            elapsed = (time.monotonic()-armed['started'])*1000
            _nested_ms += elapsed
            completed(name, elapsed, status=status, started_at=armed['started_at'])
            if status == 'completed' and _current is not None:
                # The enclosing phase resumes; its running clock restarts after the sub-stage.
                await report(_current[0])


async def begin(name):
    """Report `name` as the running phase; inside an armed substage(name) also start its clock."""
    started_at = datetime.now(timezone.utc).isoformat()
    if _substage is not None and _substage['name'] == name and 'started' not in _substage:
        _substage.update(started=time.monotonic(), started_at=started_at)
    await report(name, phase_started_at=started_at)
