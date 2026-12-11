"""Unit and contract tests for strategy-mining Modal app CD deployment (Card #529).

All cloud calls are replaced by local fakes — 0 Modal/GCP/network calls.
"""
from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
import types
import yaml

import pytest

ROOT = Path(__file__).resolve().parents[2]
for _entry in (str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import modal_adhoc_lint  # noqa: E402
import release  # noqa: E402
import release_rollout as rollout  # noqa: E402

SHA = 'a' * 40
TREE = 'b' * 40
SCHED_SHA = 'c' * 64
BRANCH = 'main'
BASE_NOW = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)


def _packet() -> dict:
    return {
        'source_sha': SHA,
        'tree': TREE,
        'branch': BRANCH,
        'scheduler_sha256': SCHED_SHA,
        'base_source_sha': '9' * 40,
    }


def _expected_provenance() -> dict:
    return {
        'schema_version': 'stockvision-modal-deployment-provenance-v1',
        'source_sha': SHA,
        'tree_sha': TREE,
        'source_branch': BRANCH,
        'scheduler_manifest_sha256': SCHED_SHA,
    }


def test_deploy_strategy_mining_success_and_env_hygiene(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv('FINLAB_API_KEY', 'secret-finlab-key')
    monkeypatch.setenv('FINLAB_REFRESH_TOKEN', 'secret-finlab-refresh')
    monkeypatch.setenv('FINLAB_SESSION_ID', 'secret-finlab-session')

    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)
    out = tmp_path / 'rollout'
    published: list[Path] = []
    run_calls: list[dict] = []
    history_replies = iter([
        [{'Version': 'v176', 'Tag': '0' * 40}],
        [{'Version': 'v177', 'Tag': SHA}],
    ])

    def fake_run(argv, **kwargs):
        run_calls.append({'argv': list(argv), **kwargs})
        kwargs['stdout'].write('modal deploy ok\n')
        return subprocess.CompletedProcess(argv, 0)

    receipt = rollout.deploy_strategy_mining(
        source=source,
        out=out,
        packet=_packet(),
        python='/fake/python',
        deadline=None,
        publish=published.append,
        run=fake_run,
        history=lambda: next(history_replies),
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )

    assert receipt['status'] == 'verified'
    assert receipt['previous_version'] == 'v176'
    assert receipt['modal_version'] == 'v177'
    assert receipt['provenance'] == _expected_provenance()
    assert len(published) == 2  # deploying + verified
    assert (out / 'strategy-mining-release.json').is_file()
    assert 'modal deploy ok' in (out / 'strategy-mining-deploy.log').read_text(encoding='utf-8')

    assert len(run_calls) == 1
    call = run_calls[0]
    assert call['argv'][-1] == 'modal_strategy_mining_app.py'
    assert '--tag' in call['argv'] and SHA in call['argv']
    assert '--strategy' in call['argv'] and 'rolling' in call['argv']
    assert Path(call['cwd']).name == 'ml-service'
    env = call['env']
    assert env['STOCKVISION_SOURCE_SHA'] == SHA
    assert env['STOCKVISION_SOURCE_TREE_SHA'] == TREE
    assert env['STOCKVISION_SOURCE_BRANCH'] == BRANCH
    assert env['STOCKVISION_SCHEDULER_MANIFEST_SHA256'] == SCHED_SHA
    assert env['PYTHONIOENCODING'] == 'utf-8'
    assert env['PYTHONUTF8'] == '1'
    for forbidden in ('FINLAB_API_KEY', 'FINLAB_REFRESH_TOKEN', 'FINLAB_SESSION_ID'):
        assert forbidden not in env


def test_deploy_strategy_mining_nonzero_returncode_records_failed_without_raising(tmp_path) -> None:
    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)
    out = tmp_path / 'rollout'

    def failing_run(argv, **kwargs):
        kwargs['stdout'].write('deploy boom\n')
        return subprocess.CompletedProcess(argv, 1)

    receipt = rollout.deploy_strategy_mining(
        source=source,
        out=out,
        packet=_packet(),
        python='/fake/python',
        deadline=None,
        run=failing_run,
        history=lambda: [{'Version': 'v176', 'Tag': '0' * 40}],
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )
    assert receipt['status'] == 'failed'
    assert receipt['error'] == 'strategy_mining_deploy_failed'
    assert receipt['error_type'] == 'RuntimeError'
    saved = json.loads((out / 'strategy-mining-release.json').read_text(encoding='utf-8'))
    assert saved['status'] == 'failed'


@pytest.mark.parametrize('after_row,expected_err', [
    ({'Version': 'v177', 'Tag': 'f' * 40}, 'strategy_mining_tag_mismatch'),
    ({'Version': 'v176', 'Tag': SHA}, 'strategy_mining_version_unchanged'),
])
def test_deploy_strategy_mining_tag_or_version_mismatch_fails(tmp_path, after_row, expected_err) -> None:
    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)
    out = tmp_path / 'rollout'
    replies = iter([
        [{'Version': 'v176', 'Tag': '0' * 40}],
        [after_row],
    ])

    receipt = rollout.deploy_strategy_mining(
        source=source,
        out=out,
        packet=_packet(),
        python='/fake/python',
        deadline=None,
        run=lambda argv, **kw: subprocess.CompletedProcess(argv, 0),
        history=lambda: next(replies),
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )
    assert receipt['status'] == 'failed'
    assert receipt['error'] == expected_err


def test_deploy_strategy_mining_provenance_mismatch_retries_8_times_then_fails(tmp_path) -> None:
    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)
    out = tmp_path / 'rollout'
    replies = iter([
        [{'Version': 'v176', 'Tag': '0' * 40}],
        [{'Version': 'v177', 'Tag': SHA}],
    ])
    prov_calls = 0
    sleeps: list[float] = []

    def bad_provenance():
        nonlocal prov_calls
        prov_calls += 1
        return {**_expected_provenance(), 'tree_sha': '9' * 40}

    receipt = rollout.deploy_strategy_mining(
        source=source,
        out=out,
        packet=_packet(),
        python='/fake/python',
        deadline=None,
        run=lambda argv, **kw: subprocess.CompletedProcess(argv, 0),
        history=lambda: next(replies),
        provenance=bad_provenance,
        clock=lambda: BASE_NOW,
        sleep=sleeps.append,
    )
    assert receipt['status'] == 'failed'
    assert receipt['error'] == 'strategy_mining_provenance_mismatch'
    assert prov_calls == 8
    assert sleeps == [3] * 7


@pytest.mark.parametrize('exc', [
    subprocess.TimeoutExpired(cmd=['modal', 'deploy'], timeout=10),
    RuntimeError('network_down'),
])
def test_deploy_strategy_mining_run_exception_fails_without_raising(tmp_path, exc) -> None:
    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)
    out = tmp_path / 'rollout'

    def raising_run(*_args, **_kwargs):
        raise exc

    receipt = rollout.deploy_strategy_mining(
        source=source,
        out=out,
        packet=_packet(),
        python='/fake/python',
        deadline=None,
        run=raising_run,
        history=lambda: [{'Version': 'v176', 'Tag': '0' * 40}],
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )
    assert receipt['status'] == 'failed'
    assert receipt['error_type'] == type(exc).__name__


def test_deploy_strategy_mining_deadline_budget_skip_and_cap(tmp_path) -> None:
    source = tmp_path / 'repo'
    (source / 'ml-service').mkdir(parents=True)

    # 1. 10 min left (< 15m reserve + 5m min window) -> skip, run called 0 times
    run_calls = 0

    def count_run(argv, **kwargs):
        nonlocal run_calls
        run_calls += 1
        return subprocess.CompletedProcess(argv, 0)

    receipt_skip = rollout.deploy_strategy_mining(
        source=source,
        out=tmp_path / 'rollout-skip',
        packet=_packet(),
        python='/fake/python',
        deadline=BASE_NOW + timedelta(minutes=10),
        run=count_run,
        history=lambda: [{'Version': 'v176', 'Tag': '0' * 40}],
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )
    assert receipt_skip['status'] == 'skipped_insufficient_job_time'
    assert run_calls == 0

    # 2. 60 min left (60 - 15 = 45m = 2700s > 2400s) -> timeout capped at 2400s
    observed_timeouts: list[float] = []
    replies = iter([
        [{'Version': 'v176', 'Tag': '0' * 40}],
        [{'Version': 'v177', 'Tag': SHA}],
    ])

    def capture_timeout(argv, **kwargs):
        observed_timeouts.append(kwargs['timeout'])
        return subprocess.CompletedProcess(argv, 0)

    receipt_ok = rollout.deploy_strategy_mining(
        source=source,
        out=tmp_path / 'rollout-ok',
        packet=_packet(),
        python='/fake/python',
        deadline=BASE_NOW + timedelta(minutes=60),
        run=capture_timeout,
        history=lambda: next(replies),
        provenance=_expected_provenance,
        clock=lambda: BASE_NOW,
        sleep=lambda _s: None,
    )
    assert receipt_ok['status'] == 'verified'
    assert observed_timeouts == [2400]


def test_cmd_rollout_calls_strategy_mining_only_after_rollout_succeeds(tmp_path, monkeypatch) -> None:
    build_dir = tmp_path / 'build'
    build_dir.mkdir(parents=True)
    (build_dir / 'deployment-build-packet.json').write_text(json.dumps(_packet()), encoding='utf-8')
    args = types.SimpleNamespace(
        source=tmp_path,
        out=tmp_path,
        publish=False,
        python='/fake/python',
        resume_staged=False,
    )
    monkeypatch.setattr(release, 'rollout_prior', lambda _args: {})
    monkeypatch.setattr(rollout, 'job_deadline', lambda: None)

    # 1. Rollout succeeds -> deploy_strategy_mining called once
    strategy_calls: list[dict] = []
    monkeypatch.setattr(
        rollout,
        'rollout',
        lambda **_kw: {'status': 'verified', 'source_sha': SHA, 'revision': 'rev-1', 'image': 'img', 'chain_dispatched': False},
    )
    monkeypatch.setattr(
        rollout,
        'deploy_strategy_mining',
        lambda **kw: strategy_calls.append(kw) or {'status': 'verified', 'modal_version': 'v177'},
    )
    result = release.cmd_rollout(args)()
    assert len(strategy_calls) == 1
    assert result['strategy_mining'] == {'status': 'verified', 'modal_version': 'v177'}

    # 2. Rollout raises -> deploy_strategy_mining called 0 times and original exception propagates
    strategy_calls.clear()

    def failing_rollout(**_kw):
        raise RuntimeError('controller_rollout_boom')

    monkeypatch.setattr(rollout, 'rollout', failing_rollout)
    with pytest.raises(RuntimeError, match='controller_rollout_boom'):
        release.cmd_rollout(args)()
    assert len(strategy_calls) == 0


def test_strategy_mining_status_all_five_cases_and_no_error_leak(tmp_path, monkeypatch, capsys) -> None:
    summary_file = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary_file))

    def run_status(out_dir: Path) -> tuple[int, str]:
        rc = release.cmd_strategy_mining_status(types.SimpleNamespace(out=out_dir))
        return rc, capsys.readouterr().out

    # 1. No rollout/controller-release.json -> exit 0
    out1 = tmp_path / 'c1'
    rc1, text1 = run_status(out1)
    assert rc1 == 0
    assert 'no rollout in this run' in text1

    # 2. Controller status != verified -> exit 0
    out2 = tmp_path / 'c2'
    (out2 / 'rollout').mkdir(parents=True)
    (out2 / 'rollout/controller-release.json').write_text(json.dumps({'status': 'failed', 'source_sha': SHA}), encoding='utf-8')
    rc2, text2 = run_status(out2)
    assert rc2 == 0
    assert 'controller rollout not verified' in text2

    # 3. Strategy verified -> exit 0
    out3 = tmp_path / 'c3'
    (out3 / 'rollout').mkdir(parents=True)
    (out3 / 'rollout/controller-release.json').write_text(json.dumps({'status': 'verified', 'source_sha': SHA}), encoding='utf-8')
    (out3 / 'rollout/strategy-mining-release.json').write_text(
        json.dumps({'status': 'verified', 'modal_version': 'v177'}), encoding='utf-8'
    )
    rc3, text3 = run_status(out3)
    assert rc3 == 0
    assert f'strategy-mining v177 at {SHA} verified' in text3

    # 4. Strategy failed / skipped -> exit 1, ::error::, NEVER prints full receipt error text
    out4 = tmp_path / 'c4'
    (out4 / 'rollout').mkdir(parents=True)
    (out4 / 'rollout/controller-release.json').write_text(json.dumps({'status': 'verified', 'source_sha': SHA}), encoding='utf-8')
    (out4 / 'rollout/strategy-mining-release.json').write_text(
        json.dumps({'status': 'failed', 'error_type': 'RuntimeError', 'error': 'SENSITIVE_ERROR_DETAIL_DO_NOT_PRINT'}),
        encoding='utf-8',
    )
    rc4, text4 = run_status(out4)
    assert rc4 == 1
    assert f'::error::strategy-mining Modal app not verified at {SHA}: status=failed error_type=RuntimeError' in text4
    assert 'SENSITIVE_ERROR_DETAIL_DO_NOT_PRINT' not in text4
    assert 'SENSITIVE_ERROR_DETAIL_DO_NOT_PRINT' not in summary_file.read_text(encoding='utf-8')

    # 4b. Strategy skipped_insufficient_job_time -> exit 1
    out4b = tmp_path / 'c4b'
    (out4b / 'rollout').mkdir(parents=True)
    (out4b / 'rollout/controller-release.json').write_text(json.dumps({'status': 'verified', 'source_sha': SHA}), encoding='utf-8')
    (out4b / 'rollout/strategy-mining-release.json').write_text(
        json.dumps({'status': 'skipped_insufficient_job_time'}), encoding='utf-8'
    )
    rc4b, text4b = run_status(out4b)
    assert rc4b == 1
    assert 'status=skipped_insufficient_job_time' in text4b

    # 5. Strategy receipt missing -> exit 1
    out5 = tmp_path / 'c5'
    (out5 / 'rollout').mkdir(parents=True)
    (out5 / 'rollout/controller-release.json').write_text(json.dumps({'status': 'verified', 'source_sha': SHA}), encoding='utf-8')
    rc5, text5 = run_status(out5)
    assert rc5 == 1
    assert 'status=missing' in text5 and 'error_type=ReceiptMissing' in text5


def test_modal_apps_registry_matches_all_deployed_apps_in_repo() -> None:
    deployed = modal_adhoc_lint.deployed_apps(ROOT)
    expected = {app_name: f'{stem}.py' for stem, app_name in deployed.items()}
    assert dict(rollout.MODAL_APPS) == expected

    rollout_src = (ROOT / 'tools' / 'release' / 'release_rollout.py').read_text(encoding='utf-8')
    assert "'modal_app.py'" in rollout_src
    assert "'modal_strategy_mining_app.py'" in rollout_src
    assert 'MODAL_APPS[STRATEGY_MINING_APP]' in rollout_src


def test_modal_strategy_mining_app_provenance_contract_and_env_order() -> None:
    src = (ROOT / 'ml-service' / 'modal_strategy_mining_app.py').read_text(encoding='utf-8')
    assert 'def deployment_provenance' in src
    env_pos = src.index('.env(')
    first_local_pos = src.index('.add_local_')
    assert env_pos < first_local_pos, '.env() must come before the first .add_local_* build step'

    tree = ast.parse(src)
    prov_funcs = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == 'deployment_provenance'
    ]
    assert len(prov_funcs) == 1
    fn = prov_funcs[0]
    assert fn.decorator_list, 'deployment_provenance must have @app.function decorator'
    for dec in fn.decorator_list:
        if isinstance(dec, ast.Call):
            kw_names = {kw.arg for kw in dec.keywords}
            assert 'secrets' not in kw_names, 'deployment_provenance must not mount any secrets'


def test_deploy_controller_workflow_places_strategy_mining_readback_step_correctly() -> None:
    wf_text = (ROOT / '.github' / 'workflows' / 'deploy-controller.yml').read_text(encoding='utf-8')
    wf = yaml.safe_load(wf_text)
    deploy_steps = wf['jobs']['controller']['steps']
    names = [step.get('name') for step in deploy_steps]

    assert 'Verify' in names
    assert 'Move board cards to Live' in names
    assert 'Strategy-mining app readback' in names
    assert 'Alert on an unreconciled rollout' in names

    idx_verify = names.index('Verify')
    idx_board = names.index('Move board cards to Live')
    idx_strat = names.index('Strategy-mining app readback')
    idx_alert = names.index('Alert on an unreconciled rollout')
    assert idx_verify < idx_board < idx_strat < idx_alert

    step = deploy_steps[idx_strat]
    assert 'strategy-mining-status' in step['run']
