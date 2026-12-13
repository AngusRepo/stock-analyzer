"""Contract tests for .github/workflows/repin.yml and ci/requirements-repin.lock (Card #192 PR-1)."""
from __future__ import annotations

from pathlib import Path
import re
import sys

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_PATH = ROOT / '.github' / 'workflows' / 'repin.yml'
CONSTRAINTS_PATH = ROOT / 'ml-controller' / 'constraints.txt'
LOCK_PATH = ROOT / 'ci' / 'requirements-repin.lock'

if str(ROOT / 'ci') not in sys.path:
    sys.path.insert(0, str(ROOT / 'ci'))

import check_repin_lock  # noqa: E402

USES_PIN_RE = re.compile(r'^[^@]+@[0-9a-f]{40}$')


def _load_workflow() -> tuple[str, dict]:
    raw = WORKFLOW_PATH.read_text(encoding='utf-8')
    parsed = yaml.safe_load(raw)
    return raw, parsed


def test_repin_workflow_trigger_permissions_and_isolation_contract() -> None:
    raw, wf = _load_workflow()
    # PyYAML 1.1 parses bare `on` key as True; handle both cleanly.
    on_block = wf.get('on') if 'on' in wf else wf.get(True)
    assert isinstance(on_block, dict)
    assert set(on_block.keys()) == {'workflow_run'}
    assert on_block['workflow_run'] == {'workflows': ['ci'], 'types': ['requested']}

    # Top-level permissions must be empty {}
    assert wf.get('permissions') == {}

    # No upload-artifact and no `secrets.` anywhere in workflow
    assert 'upload-artifact' not in raw
    assert 'secrets.' not in raw

    jobs = wf['jobs']
    assert set(jobs.keys()) == {'detect', 'repin'}

    detect = jobs['detect']
    detect_perms = detect.get('permissions') or {}
    assert 'id-token' not in detect_perms
    detect_if = str(detect.get('if') or '')
    assert 'vars.CD_REPIN_ENABLED' in detect_if
    assert 'head_repository.full_name == github.repository' in detect_if
    assert "event == 'pull_request'" in detect_if

    repin = jobs['repin']
    assert repin.get('environment') == 'new-grant'
    assert repin.get('needs') == 'detect'
    assert (repin.get('permissions') or {}).get('id-token') == 'write'

    # Every `uses:` across all jobs must be pinned to a 40-char commit SHA
    for job_name, job in jobs.items():
        for step in job.get('steps') or []:
            if 'uses' in step:
                assert USES_PIN_RE.fullmatch(step['uses']), f'{job_name}: unpinned uses {step["uses"]}'
            if 'run' in step:
                run_lines = [line.strip() for line in step['run'].splitlines() if line.strip()]
                assert run_lines[0] == 'set -e', f'{job_name} step {step.get("name")}: must start with set -e'
                assert len(run_lines) >= 2 and run_lines[1].startswith('#'), (
                    f'{job_name} step {step.get("name")}: must include a comment after set -e'
                )

    # repin job must NEVER execute pr/ python or node binaries directly; push must never use --force
    repin_runs = '\n'.join(step.get('run', '') for step in repin['steps'])
    assert not re.search(r'(?:python3?|node)\s+pr/', repin_runs)
    assert not re.search(r'\bpr/[^\s]*\.(?:py|js|mjs|cjs|ts)\b', repin_runs)
    assert '--force' not in repin_runs
    assert 'push -f' not in repin_runs
    # OIDC claims audit step must exist before auth and must not print raw jwt_token
    assert 'job_workflow_ref' in repin_runs
    assert 'print(jwt_token' not in repin_runs
    # Required repository variables fail closed
    for var_name in (
        'REPIN_WIF_PROVIDER',
        'REPIN_SA',
        'REPIN_SECRET_WORKER_AUTH_TOKEN',
        'REPIN_SECRET_CONTROLLER_SECRET',
        'REPIN_SECRET_KV_READ_TOKEN',
        'REPIN_SECRET_PUSH_PAT',
    ):
        assert f'vars.{var_name}' in raw

    # S5: concurrency group includes head_repository.full_name to avoid fork branch collision
    conc_group = str((wf.get('concurrency') or {}).get('group') or '')
    assert 'head_repository.full_name' in conc_group

    # F5: detect job executes PR code so it MUST NOT write to default-branch pip cache
    for step in detect['steps']:
        if str(step.get('uses') or '').startswith('actions/setup-python@'):
            assert 'cache' not in (step.get('with') or {}), 'detect setup-python must not use pip cache'

    # F1: any npm step in repin job under pr/ MUST run as repin-sandbox with env -i, refuse .npmrc, and clean procs before auth
    auth_idx = next(i for i, s in enumerate(repin['steps']) if str(s.get('uses') or '').startswith('google-github-actions/auth@'))
    for idx, step in enumerate(repin['steps']):
        run_txt = step.get('run', '')
        if 'npm' in run_txt and 'pr/' in run_txt:
            assert idx < auth_idx, 'PR npm ci must run before GCP auth'
            assert 'sudo -u repin-sandbox env -i' in run_txt
            assert '.npmrc' in run_txt
            assert 'pgrep -u repin-sandbox' in run_txt

    # F3: push step MUST NOT embed PAT in URL/argv; must pass via GIT_CONFIG extraheader env
    assert '${PUSH_PAT}@' not in repin_runs
    assert 'GIT_CONFIG_COUNT=1' in repin_runs
    assert 'http.https://github.com/.extraheader' in repin_runs

    # F4(5): real gha-creds-*.json unreadable check MUST run after auth and before repin_run
    step_ids_and_names = [(s.get('id'), s.get('name', '')) for s in repin['steps']]
    real_creds_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'real gha-creds' in name.lower())
    repin_run_idx = next(i for i, (sid, _) in enumerate(step_ids_and_names) if sid == 'repin_run')
    assert auth_idx < real_creds_idx < repin_run_idx
    real_creds_run = repin['steps'][real_creds_idx]['run']
    assert 'sudo -u repin-sandbox test -r' in real_creds_run
    assert 'GOOGLE_APPLICATION_CREDENTIALS' in real_creds_run
    assert 'real_gha_creds_missing' in real_creds_run

    # Step ordering: sm_push MUST run BEFORE removing gha-creds-*.json, which MUST precede git push
    sm_push_idx = next(i for i, (sid, _) in enumerate(step_ids_and_names) if sid == 'sm_push')
    cleanup_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'Remove workspace auth credential files' in name)
    push_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'Push re-pin commit' in name)
    assert sm_push_idx < cleanup_idx < push_idx


def test_requirements_repin_lock_matches_constraints_1_to_1_with_hashes() -> None:
    errors = check_repin_lock.check_lock(CONSTRAINTS_PATH, LOCK_PATH)
    assert errors == [], '\n'.join(errors)
    got, hash_errors = check_repin_lock.parse_lock(LOCK_PATH)
    assert hash_errors == []
    assert len(got) >= 150
