import os
import json

import pytest
from tools.verify_cloud_run_release import release_tag_url, verify_health, verify_traffic, verify_paper_runtime


EXPECTED = {"sourceSha": "new", "sourceTreeSha": "tree", "sourceBranch": "main", "schedulerManifestSha256": "scheduler"}


def test_release_gate_requires_exact_modal_source():
    from tools.verify_cloud_run_release import verify_modal_runtime
    payload = {'schema_version': 'stockvision-modal-deployment-provenance-v1', 'source_sha': 'a' * 40}
    assert verify_modal_runtime(payload, 'a' * 40)['status'] == 'verified'
    with pytest.raises(ValueError, match='source_sha_mismatch'):
        verify_modal_runtime(payload, 'b' * 40)


def test_tagged_candidate_does_not_claim_pinned_old_production_is_updated():
    service = {"status": {"traffic": [
        {"revisionName": "old", "percent": 100},
        {"revisionName": "new", "tag": "candidate", "url": "https://candidate.example"},
    ]}}
    assert release_tag_url(service, "candidate", "new") == "https://candidate.example"
    with pytest.raises(ValueError, match="production_traffic_not_on_exact"):
        verify_traffic(service, "new")


@pytest.mark.parametrize("field", list(EXPECTED))
def test_http_provenance_rejects_old_runtime_even_when_template_was_updated(field):
    actual = {**EXPECTED, field: "old"}
    with pytest.raises(ValueError, match="http_provenance_mismatch"):
        verify_health({"status": "ok", "provenance": actual}, EXPECTED)


def test_verified_release_requires_matching_tag_http_and_full_traffic():
    service = {"status": {"traffic": [
        {"revisionName": "new", "percent": 100, "tag": "candidate", "url": "https://candidate.example"},
        {"revisionName": "old", "tag": "rollback", "url": "https://old.example"},
    ]}}
    assert release_tag_url(service, "candidate", "new") == "https://candidate.example"
    verify_health({"status": "ok", "provenance": EXPECTED}, EXPECTED)
    verify_traffic(service, "new")


def test_partial_rollout_cannot_claim_full_production_closure():
    with pytest.raises(ValueError):
        verify_traffic({"status": {"traffic": [{"revisionName": "new", "percent": 90}, {"revisionName": "old", "percent": 10}]}}, "new")


def test_tag_must_point_to_exact_requested_revision():
    with pytest.raises(ValueError):
        release_tag_url({"status": {"traffic": [{"revisionName": "old", "tag": "candidate", "url": "https://old.example"}]}}, "candidate", "new")


@pytest.mark.parametrize('change', [{}, {'status': 'FAIL'}, {'drift_fields': [{'field': 'allocator'}]},
    {'missing_components': ['models']}, {'adoption_basis': 'unknown'},
    {'promotion_authority': True}, {'real_order_writes': 1}, {'schema_version': 'unknown'}])
def test_paper_candidate_requires_complete_exact_unpromoted_runtime(change):
    payload = {'schema_version': 'canonical-serving-bundle-view-v1', 'status': 'PASS',
               'adoption_basis': 'paper_experiment_unproven', 'drift_fields': [],
               'missing_components': [], 'promotion_authority': False, 'real_order_writes': 0}
    if change:
        with pytest.raises(ValueError, match='candidate_paper_runtime_unverified'):
            verify_paper_runtime({**payload, **change})
    else:
        verify_paper_runtime(payload)


PAPER_PASS = {'http_status': 200, 'body': {'status': 'PASS'}}
PAPER_UNREAD = {'http_status': 200, 'body': {'status': 'FAIL', 'reason': 'canonical_serving_authority_unverified',
    'drift_fields': [], 'error_type': 'RuntimeError', 'error_code': 'native_worker_context_http_failed:503'}}


def scripted_paper(answers):
    calls = []

    def fetch():
        calls.append(len(calls))
        answer = answers[len(calls) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer
    return fetch, calls


def test_paper_read_retries_an_unread_view_and_records_the_cause():
    """CD-PAPER-TRANSIENT-1130: 11/29 46282694257 stopped at before-traffic on one 200 + FAIL
    canonical_serving_authority_unverified that PASSed on re-read."""
    import httpx
    from tools.verify_cloud_run_release import PAPER_READ_BACKOFF_S, read_paper_runtime
    for first in (PAPER_UNREAD, {'http_status': 503, 'body': 'busy'}, {'http_status': 429, 'body': {}},
                  httpx.ReadTimeout('t')):
        fetch, calls = scripted_paper([first, PAPER_PASS])
        slept, attempts = [], []
        assert read_paper_runtime(fetch, sleep=slept.append, attempts=attempts) == PAPER_PASS
        assert len(calls) == 2 and slept == [PAPER_READ_BACKOFF_S[0]] and len(attempts) == 1
    fetch, _ = scripted_paper([PAPER_UNREAD, PAPER_PASS])
    attempts = []
    read_paper_runtime(fetch, sleep=lambda s: None, attempts=attempts)
    assert attempts == [{'attempt': 1, 'http_status': 200, 'status': 'FAIL',
        'reason': 'canonical_serving_authority_unverified', 'error_type': 'RuntimeError',
        'error_code': 'native_worker_context_http_failed:503', 'missing_components': None, 'drift_fields': []}]


def test_paper_read_stays_fail_closed_on_a_persistent_or_real_verdict():
    import httpx
    from tools.verify_cloud_run_release import PAPER_READ_ATTEMPTS, PAPER_READ_BACKOFF_S, read_paper_runtime
    fetch, calls = scripted_paper([PAPER_UNREAD] * 4)
    slept = []
    result = read_paper_runtime(fetch, sleep=slept.append)
    assert result == PAPER_UNREAD and len(calls) == PAPER_READ_ATTEMPTS == 3 and slept == list(PAPER_READ_BACKOFF_S)
    with pytest.raises(ValueError, match='candidate_paper_runtime_unverified'):
        verify_paper_runtime(result['body'])
    fetch, calls = scripted_paper([httpx.ConnectError('reset')] * 3)
    attempts = []
    with pytest.raises(httpx.ConnectError):
        read_paper_runtime(fetch, sleep=lambda s: None, attempts=attempts)
    # The caller's finally saves these even though the read raised.
    assert len(calls) == 3 and attempts == [{'attempt': n, 'error_type': 'ConnectError'} for n in (1, 2, 3)]

    def no_retry(seconds):
        raise AssertionError('no retry')
    for verdict in ({'http_status': 200, 'body': {'status': 'FAIL', 'reason': 'canonical_serving_authority_unverified',
                                                  'drift_fields': [{'field': 'parameters.trading'}]}},
                    {'http_status': 200, 'body': {'status': 'INSUFFICIENT', 'missing_components': ['models']}},
                    {'http_status': 200, 'body': {'status': 'FAIL', 'reason': 'drift'}},
                    {'http_status': 401, 'body': {}}, {'http_status': 404, 'body': {}}):
        fetch, calls = scripted_paper([verdict, PAPER_PASS])
        attempts = []
        assert read_paper_runtime(fetch, sleep=no_retry, attempts=attempts) == verdict
        assert len(calls) == 1 and len(attempts) == 1
    # A PASS after a retried unread read that still fails the checks: the error names that PASS, not the
    # earlier unread FAIL.
    from tools.verify_cloud_run_release import paper_final_summary
    bad_pass = {'http_status': 200, 'body': {'status': 'PASS', 'adoption_basis': 'unknown', 'drift_fields': [],
                                             'promotion_authority': False, 'real_order_writes': 0}}
    fetch, _ = scripted_paper([PAPER_UNREAD, bad_pass])
    attempts = []
    result = read_paper_runtime(fetch, sleep=lambda s: None, attempts=attempts)
    with pytest.raises(ValueError, match='candidate_paper_runtime_unverified'):
        verify_paper_runtime(result['body'])
    assert paper_final_summary(result, attempts) == {'attempt': 2, 'http_status': 200, 'status': 'PASS',
        'adoption_basis': 'unknown', 'promotion_authority': False, 'real_order_writes': 0}
    assert paper_final_summary(PAPER_UNREAD, [{'attempt': 1}, {'attempt': 2}, {'attempt': 3}]) == {
        'attempt': 3, 'http_status': 200, 'status': 'FAIL', 'reason': 'canonical_serving_authority_unverified',
        'error_type': 'RuntimeError', 'error_code': 'native_worker_context_http_failed:503'}
    # Under a live-authority override the unread FAIL is the admitted answer: returned, not re-read.
    fetch, calls = scripted_paper([PAPER_UNREAD, PAPER_PASS])
    assert read_paper_runtime(fetch, retry_unread=False, sleep=no_retry) == PAPER_UNREAD and len(calls) == 1


def test_release_verify_requires_risk_config_without_repair():
    """board#736 ③a: a KV-owned trading:risk_config field missing or invalid (needsRepair) fails release verify."""
    import inspect
    import ast
    import textwrap
    import sys
    from pathlib import Path
    from tools.verify_cloud_run_release import verify_risk_config
    ok = {'key': 'trading:risk_config', 'exists': True, 'source': 'kv', 'complete': True, 'needsRepair': False, 'repairReasons': []}
    verify_risk_config(ok)
    for change in ({'needsRepair': True, 'repairReasons': ['missing_portfolio.slotFloorCapByLevel']},
                   {'repairReasons': ['invalid_portfolio.regimeConfirmSessions']}, {'source': 'missing', 'exists': False},
                   {'source': 'error'}, {'needsRepair': None}):
        with pytest.raises(ValueError, match='risk_config_needs_repair'):
            verify_risk_config({**ok, **change})
    with pytest.raises(ValueError, match=r'risk_config_needs_repair:\["missing_portfolio.storedRiskV2"\]'):
        verify_risk_config({**ok, 'needsRepair': True, 'repairReasons': ['missing_portfolio.storedRiskV2']})
    with pytest.raises(ValueError, match='risk_config_needs_repair:null'):
        verify_risk_config('not json')
    # verify_release calls the gate exactly once, at the top level of the function: no try can swallow it
    # (review F2; the behavior test is test_release_tools.test_verify_release_stops_at_a_risk_config_that_needs_repair).
    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root / 'tools' / 'release'))
    import release
    tree = ast.parse(textwrap.dedent(inspect.getsource(release.verify_release)))
    function = tree.body[0]
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Name) and node.func.id == 'verify_risk_config']
    assert len(calls) == 1
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    node, chain = calls[0], []
    while node in parents:
        node = parents[node]
        chain.append(node)
    assert not any(isinstance(node, (ast.Try, ast.ExceptHandler, ast.With, ast.If, ast.For, ast.While, ast.Lambda,
                                     ast.FunctionDef)) for node in chain[:-2]), [type(n).__name__ for n in chain]
    assert isinstance(chain[0], ast.Expr) and chain[0] in function.body and chain[-2] is function
    assert "worker('/api/admin/risk-config', timeout=timeout)" in ast.unparse(calls[0])


def test_worker_only_release_runs_the_risk_config_gate():
    """board#736 ③a (review F4, Wei 12/17): deploy-cloudflare.yml reads the public /api/health boolean
    riskConfigNeedsRepair right after the live Worker reports this commit, on the Worker condition alone, so a
    release with no controller rollout still passes through the gate. No token, no KV read in that job."""
    from pathlib import Path
    import subprocess
    import yaml
    root = Path(__file__).resolve().parents[2]
    workflow = yaml.safe_load((root / '.github/workflows/deploy-cloudflare.yml').read_text(encoding='utf-8'))
    job = workflow['jobs']['cloudflare']
    # The job runs for a Worker-only plan (with optional pg-migrate); nothing in it waits on the controller workflow.
    assert job['needs'] in ('plan', ['plan', 'pg-migrate']) and "needs.plan.outputs.worker == 'true'" in job['if']
    steps = job['steps']
    names = [step.get('name') for step in steps]
    gate = names.index('Verify Worker risk config')
    assert gate == names.index('Verify Worker') + 1
    assert gate < min(names.index(name) for name in ('Deploy monitoring Worker', 'Deploy Pages', 'Move board cards to Live'))
    step = steps[gate]
    assert step['if'] == steps[names.index('Verify Worker')]['if'] == "steps.tip.outputs.current == 'true' && env.WORKER == 'true'"
    assert 'continue-on-error' not in step and 'env' not in step and 'controller' not in json.dumps(step)
    run = step['run']
    assert 'for attempt in $(seq 1 6)' in run and '/api/health?t=${GITHUB_RUN_ID}' in run
    assert '[ "$flag" = false ] && {' in run and run.rstrip().endswith('exit 1')
    assert 'kv key get' not in json.dumps(workflow) and not (root / 'tools/verify_worker_risk_config.ts').exists()
    # The jq filter passes only false from a Worker that reports this commit (jq ships on the runners).
    import shutil
    jq = run.split("jq -r '")[1].split("'")[0]
    if shutil.which('jq') is None:
        # CI runners ship jq; a missing jq there must fail loudly, not skip the filter check.
        assert not os.environ.get('CI'), 'jq missing on CI: the risk-config jq filter went unchecked'
        pytest.skip('jq not installed locally')
    # Only the JSON boolean false passes: the string "false", null, a missing field or a stale SHA must not.
    for body, expected in ((dict(riskConfigNeedsRepair=False), 'false'), (dict(riskConfigNeedsRepair=True), 'true'),
                           (dict(riskConfigNeedsRepair='false'), '"false"'), ({}, 'null'),
                           (dict(riskConfigNeedsRepair=False, sha='old'), 'stale')):
        payload = {'provenance': {'sourceSha': body.pop('sha', 'abc')}, **body}
        result = subprocess.run([shutil.which('jq'), '-r', jq], input=json.dumps(payload), capture_output=True, text=True,
                                env={'GITHUB_SHA': 'abc'}, check=True)
        assert result.stdout.strip() == expected, (payload, result.stdout)
    # The controller side: Verify keeps the gate, and its rollout refuses to start ahead of the Worker.
    controller = yaml.safe_load((root / '.github/workflows/deploy-controller.yml').read_text(encoding='utf-8'))
    verify = next(s for s in controller['jobs']['controller']['steps'] if s.get('name') == 'Verify')
    assert 'release.py verify' in verify['run']
    import inspect
    import sys
    sys.path.insert(0, str(root / 'tools' / 'release'))
    import release_rollout
    assert 'require_worker_not_behind(' in inspect.getsource(release_rollout.rollout)
