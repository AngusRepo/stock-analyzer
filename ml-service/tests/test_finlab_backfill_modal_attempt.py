"""finlab_v4_backfill: per-call output directory, capture deadline and the error callback text."""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))


@pytest.fixture
def backfill(monkeypatch, tmp_path):
    import modal_app
    from app import gcs_preflight
    from google.cloud import storage
    from tools import finlab_capture_guard, finlab_gcs_upload, finlab_v4_remote_backfill

    callbacks, calls = [], []
    monkeypatch.setattr(modal_app, '_setup_env', lambda: None)
    monkeypatch.setattr(modal_app, '_post_worker_scheduler_callback',
                        lambda payload, result, status, summary, duration_ms, error=None, **kw:
                        callbacks.append({'task': payload.get('callback_task'), 'status': status,
                                          'summary': summary, 'error': error}) or {'status': 'ok'})
    monkeypatch.setattr(storage, 'Client', lambda: type('Client', (), {'bucket': lambda self, name: name})())
    monkeypatch.setattr(gcs_preflight, 'verify_gcs_object_lifecycle', lambda bucket, **kw: {'status': 'pass'})
    monkeypatch.setattr(finlab_gcs_upload, 'verify_capture_upload', lambda bucket: {'status': 'pass'})

    def run(payload, main):
        monkeypatch.setattr(finlab_v4_remote_backfill, 'main', main)
        function = modal_app.finlab_v4_backfill
        raw = function.get_raw_f() if hasattr(function, 'get_raw_f') else function._raw_f_
        base = {'run_id': 'finlab-v4-daily-20261116-1', 'gcs_bucket': 'b', 'write_d1': False,
                'output_dir': str(tmp_path), 'continue_evening_chain': True}
        return raw({**base, **payload})

    def composition_main():
        """The producer's guard (daily_inference_producer: inference/ must not exist yet)."""
        argv = sys.argv
        run_dir = Path(argv[argv.index('--output-dir') + 1]) / argv[argv.index('--run-id') + 1]
        run_dir.mkdir(parents=True, exist_ok=True)
        calls.append({'run_dir': run_dir, 'remaining': finlab_capture_guard.remaining_seconds()})
        if (run_dir / 'inference').exists():
            raise ValueError('daily_composition_output_already_exists')
        (run_dir / 'inference').mkdir()
        print(json.dumps({'run_id': run_dir.name, 'backfill_status': 'ready', 'summary': {'finlab_rows': 1}}))
        return 0

    return run, composition_main, callbacks, calls, finlab_capture_guard


def test_same_run_id_resend_on_a_warm_container_gets_a_fresh_directory(backfill, tmp_path):
    run, composition_main, callbacks, calls, _ = backfill
    first = run({'dispatch_attempt': 1}, composition_main)
    # PR #207 resends the same run_id; a queued resend can land on this container while it is still warm.
    second = run({'dispatch_attempt': 2}, composition_main)
    again = run({'dispatch_attempt': 2}, composition_main)
    assert [first['status'], second['status'], again['status']] == ['success'] * 3, callbacks
    dirs = [call['run_dir'] for call in calls]
    assert len(set(dirs)) == 3 and {d.name for d in dirs} == {'finlab-v4-daily-20261116-1'}
    assert all(d.parent.parent == tmp_path and d.parent.name.startswith('attempt-') for d in dirs)
    # Each call removes only its own directory.
    assert not any(d.parent.exists() for d in dirs) and tmp_path.exists()


def test_capture_deadline_is_bounded_and_cleared(backfill):
    run, composition_main, _, calls, guard = backfill
    run({}, composition_main)
    run({'continue_evening_chain': False}, composition_main)
    run({'capture_deadline_seconds': 5}, composition_main)
    run({'capture_deadline_seconds': 99999, 'continue_evening_chain': False}, composition_main)
    budgets = [call['remaining'] for call in calls]
    for remaining, budget in zip(budgets, (3600, 6600, 60, 6600)):
        assert budget - 30 < remaining <= budget
    assert guard.remaining_seconds() is None


def test_error_callback_carries_the_classifier_head_and_the_failing_frames(backfill, capsys):
    run, _, callbacks, _, _ = backfill

    def upload_failure():
        raise requests.exceptions.ConnectionError(
            ('Connection aborted.', TimeoutError('The write operation timed out')))
    result = run({}, upload_failure)
    head = "ConnectionError: ('Connection aborted.', TimeoutError('The write operation timed out'))"
    final = [c for c in callbacks if c['status'] == 'error' and c['task'] != 'finlab-progress']
    assert len(final) == 1 and final[0]['summary'] == head
    assert final[0]['error'].startswith(head + ' | trace: ') and 'in upload_failure' in final[0]['error']
    assert result['status'] == 'error' and result['error'] == final[0]['error']
    assert 'in upload_failure' in result['trace']
    logged = capsys.readouterr().err
    assert '[finlab_v4_backfill] error run_id=finlab-v4-daily-20261116-1' in logged and 'Traceback' in logged


def test_modal_backfill_forwards_canonical_keep_existing_when_null_flag(backfill):
    """#38 PR-A r5 N1b: modal_app.finlab_v4_backfill forwards --canonical-keep-existing-when-null to backfill argv."""
    run, _, _, _, _ = backfill
    captured_argv: list[str] = []

    def capture_argv_main():
        captured_argv.extend(sys.argv)
        argv = sys.argv
        run_dir = Path(argv[argv.index('--output-dir') + 1]) / argv[argv.index('--run-id') + 1]
        run_dir.mkdir(parents=True, exist_ok=True)
        print(json.dumps({'run_id': run_dir.name, 'backfill_status': 'ready', 'summary': {'finlab_rows': 1}}))
        return 0

    res = run(
        {
            'continue_evening_chain': False,
            'lanes': 'chip_diversity',
            'canonical_datasets': 'canonical_chip_daily',
            'key_scope_json': '{"chip_diversity":[]}',
            'canonical_keep_existing_when_null': 'canonical_chip_daily',
        },
        capture_argv_main,
    )
    assert res['status'] == 'success'
    assert '--canonical-keep-existing-when-null' in captured_argv
    idx = captured_argv.index('--canonical-keep-existing-when-null')
    assert captured_argv[idx + 1] == 'canonical_chip_daily'


def test_f1_modal_backfill_forwards_stock_id_validation_alerts_in_http_callback_body(monkeypatch, tmp_path):
    """CR r3 F1(b): real finlab_v4_backfill -> _post_worker_scheduler_callback HTTP POST includes stock_id_validation_alerts (kills R13)."""
    import io
    import urllib.request
    import modal_app
    from app import gcs_preflight
    from google.cloud import storage
    from tools import finlab_gcs_upload, finlab_v4_remote_backfill

    posted_bodies: list[dict] = []

    class _FakeResp(io.BytesIO):
        status = 200
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False

    def fake_urlopen(req, timeout=30):
        posted_bodies.append(json.loads(req.data.decode("utf-8")))
        return _FakeResp(b'{"status":"ok"}')

    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(storage, "Client", lambda: type("Client", (), {"bucket": lambda self, name: name})())
    monkeypatch.setattr(gcs_preflight, "verify_gcs_object_lifecycle", lambda bucket, **kw: {"status": "pass"})
    monkeypatch.setattr(finlab_gcs_upload, "verify_capture_upload", lambda bucket: {"status": "pass"})

    expected_alerts = [
        {
            "lane": "chip_diversity",
            "field": "security_lending_sell",
            "isolated_count": 1,
            "non_empty_col_count": 2235,
            "ratio": 0.000447,
            "max_isolated_ratio": 0.05,
            "blocked": False,
            "reason": "isolated_invalid_stock_id",
            "samples": ["nan"],
        }
    ]

    def fake_main():
        argv = sys.argv
        run_dir = Path(argv[argv.index("--output-dir") + 1]) / argv[argv.index("--run-id") + 1]
        run_dir.mkdir(parents=True, exist_ok=True)
        print(json.dumps({
            "run_id": run_dir.name,
            "backfill_status": "ready",
            "summary": {"finlab_rows": 100},
            "stock_id_validation_alerts": expected_alerts,
        }))
        return 0

    monkeypatch.setattr(finlab_v4_remote_backfill, "main", fake_main)
    function = modal_app.finlab_v4_backfill
    raw = function.get_raw_f() if hasattr(function, "get_raw_f") else function._raw_f_
    res = raw({
        "run_id": "finlab-v4-daily-20261012-1",
        "run_date": "2026-10-12",
        "gcs_bucket": "b",
        "write_d1": False,
        "output_dir": str(tmp_path),
        "continue_evening_chain": False,
        "callback_url": "https://worker.test/api/admin/scheduler-callback",
        "callback_token": "test-callback-token",
    })
    assert res["status"] == "success"
    terminal_posts = [b for b in posted_bodies if b.get("task") == "finlab-v4-backfill" and b.get("status") == "success"]
    assert len(terminal_posts) == 1
    assert terminal_posts[0]["result"]["stock_id_validation_alerts"] == expected_alerts
    assert "stock_id_validation_alerts=1" in terminal_posts[0]["summary"]


def test_external_evidence_writeback_runs_on_the_controller(monkeypatch):
    """Modal has no PostgreSQL driver: the evening evidence write goes through the controller route."""
    import modal_app
    from tools import finlab_v4_remote_backfill

    posts: list[tuple] = []
    reply = {'status': 'ok', 'target_date': '2027-01-11', 'as_of_date': '2027-01-11', 'summary': {'gdelt_status': 'ok'}}
    monkeypatch.setattr(finlab_v4_remote_backfill, 'd1_post_json',
                        lambda url, body, headers, **kw: posts.append((url, body, headers)) or reply)
    payload = {'run_date': '2027-01-11', 'controller_token': 'test-token',
               'controller_d1_query_url': 'https://controller.test/finlab/backfill/d1/query'}
    assert modal_app._write_external_evidence_to_d1(payload)['status'] == 'ok'
    assert posts == [(
        'https://controller.test/external-evidence/materialize',
        {'trigger_source': 'modal_finlab_backfill', 'dry_run': False,
         'target_date': '2027-01-11', 'as_of_date': '2027-01-11'},
        {'X-Controller-Token': 'test-token'},
    )]
    reply['status'] = 'failed'
    with pytest.raises(RuntimeError, match='external_evidence_controller_status:failed'):
        modal_app._write_external_evidence_to_d1(payload)


def _fail_external(_payload, _result=None):
    raise RuntimeError('external_evidence_controller_status:failed')


def _terminal(callbacks):
    return [c for c in callbacks if c['task'] != 'finlab-progress' and c['status'] != 'running']


def test_external_evidence_failure_goes_red_on_its_own_task_and_keeps_the_evening_chain(backfill, monkeypatch):
    """The Worker stops the evening chain on any finlab-v4-backfill error; supplemental evidence must not do that."""
    import modal_app

    run, composition_main, callbacks, _, _ = backfill
    monkeypatch.setattr(modal_app, '_write_finlab_macro_context_to_d1', lambda: {'status': 'ok', 'rows': 1})
    monkeypatch.setattr(modal_app, '_write_external_evidence_to_d1', _fail_external)
    payloads = []
    post = modal_app._post_worker_scheduler_callback
    monkeypatch.setattr(modal_app, '_post_worker_scheduler_callback',
                        lambda payload, *a, **kw: payloads.append(payload) or post(payload, *a, **kw))
    res = run({'write_d1': True, 'run_date': '2027-01-11'}, composition_main)
    assert res['status'] == 'success' and 'error' not in res
    main, external = _terminal(callbacks)
    assert main['task'] != 'external-evidence' and main['status'] == 'success' and main['error'] is None
    assert 'external_evidence=error' in main['summary']
    assert external['task'] == 'external-evidence' and external['status'] == 'error'
    assert 'external_evidence_controller_status:failed' in external['error']
    (sent,) = [p for p in payloads if p.get('callback_task') == 'external-evidence']
    assert sent['continue_evening_chain'] is False and sent['run_date'] == '2027-01-11'


def test_macro_context_failure_still_stops_the_backfill(backfill, monkeypatch):
    import modal_app

    def fail_macro():
        raise RuntimeError('macro_failed')

    run, composition_main, callbacks, _, _ = backfill
    monkeypatch.setattr(modal_app, '_write_finlab_macro_context_to_d1', fail_macro)
    monkeypatch.setattr(modal_app, '_write_external_evidence_to_d1', lambda _p, _r=None: {'status': 'ok'})
    res = run({'write_d1': True, 'run_date': '2027-01-11'}, composition_main)
    assert res['status'] == 'error' and 'macro_context_writeback: RuntimeError: macro_failed' in res['error']
    (main,) = _terminal(callbacks)
    assert main['status'] == 'error' and 'macro_failed' in main['error']


def test_external_evidence_writeback_success_keeps_backfill_green(backfill, monkeypatch):
    """Card #1027 SA #2 companion: healthy macro + external-evidence writebacks keep backfill status=success with error=None."""
    import modal_app

    run, composition_main, callbacks, _, _ = backfill
    monkeypatch.setattr(modal_app, '_write_finlab_macro_context_to_d1', lambda: {'status': 'ok', 'rows': 1})
    monkeypatch.setattr(modal_app, '_write_external_evidence_to_d1', lambda _p, _r=None: {'status': 'ok'})
    res = run({'write_d1': True, 'run_date': '2027-01-11'}, composition_main)
    assert res['status'] == 'success'
    assert 'error' not in res
    terminal = [c for c in callbacks if c['task'] != 'finlab-progress' and c['status'] != 'running']
    assert len(terminal) == 1
    assert terminal[0]['status'] == 'success'
    assert terminal[0]['error'] is None
    assert 'external_evidence=ok' in terminal[0]['summary']
