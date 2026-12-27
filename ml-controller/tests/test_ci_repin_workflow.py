"""Contract tests for .github/workflows/repin.yml, ci/requirements-repin.lock, and §5.2 approval guard (Card #192 PR A)."""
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
import check_repo_hygiene  # noqa: E402

USES_PIN_RE = re.compile(r'^[^@]+@[0-9a-f]{40}$')


def _load_workflow() -> tuple[str, dict]:
    raw = WORKFLOW_PATH.read_text(encoding='utf-8')
    parsed = yaml.safe_load(raw)
    return raw, parsed


def _strip_shell_comments(run_txt: str) -> str:
    """Return only executable shell lines (excluding blank lines and `# ...` comments) so S2/N1 assertions cannot match comments."""
    lines = []
    for raw_line in run_txt.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        lines.append(stripped)
    return '\n'.join(lines)


def test_repin_workflow_trigger_permissions_and_isolation_contract() -> None:
    raw, wf = _load_workflow()
    # PyYAML 1.1 parses bare `on` key as True; handle both cleanly.
    on_block = wf.get('on') if 'on' in wf else wf.get(True)
    assert isinstance(on_block, dict)
    assert set(on_block.keys()) == {'workflow_run'}
    assert on_block['workflow_run'] == {'workflows': ['ci'], 'types': ['requested']}

    # SPEC §5.1: run-name binds workflow run to PR head SHA
    assert wf.get('run-name') == 'repin ${{ github.event.workflow_run.head_sha }}'

    # Top-level permissions must be empty {}
    assert wf.get('permissions') == {}

    # No upload-artifact and no `secrets.` anywhere in workflow
    assert 'upload-artifact' not in raw
    assert 'secrets.' not in raw

    # SPEC §5.3: workflow must never provide copy-paste authorization templates or prompts
    for forbidden_prompt in ('請貼上', '範本', 'paste this', 'template'):
        assert forbidden_prompt not in raw.lower()

    jobs = wf['jobs']
    assert set(jobs.keys()) == {'detect', 'repin'}

    # SPEC §5.4: NO job may request `actions: write`, `deployments: write`, or `write-all`
    for job_name, job in jobs.items():
        perms = job.get('permissions')
        assert perms != 'write-all', f'{job_name}: write-all forbidden'
        if isinstance(perms, dict):
            assert perms.get('actions') != 'write', f'{job_name}: actions: write forbidden'
            assert perms.get('deployments') != 'write', f'{job_name}: deployments: write forbidden'

    detect = jobs['detect']
    detect_perms = detect.get('permissions') or {}
    assert 'id-token' not in detect_perms
    detect_if = str(detect.get('if') or '')
    # Toggle MUST default OFF (inert unless vars.CD_REPIN_ENABLED == 'true')
    assert "vars.CD_REPIN_ENABLED == 'true'" in detect_if
    assert 'head_repository.full_name == github.repository' in detect_if
    assert "event == 'pull_request'" in detect_if

    # SPEC §3 (G1): detect outputs MUST NOT include bundle_sha256
    detect_outputs = detect.get('outputs') or {}
    assert 'bundle_sha256' not in detect_outputs

    # SPEC §3 (G1): detect job MUST NOT contain pip, npm, node, worktree add, or id-token
    detect_yaml_str = yaml.safe_dump(detect)
    detect_exec = '\n'.join(_strip_shell_comments(step.get('run', '')) for step in detect['steps'])
    assert 'id-token' not in detect_yaml_str
    assert 'setup-node' not in detect_yaml_str
    for forbidden_tok in ('pip', 'npm', 'node', 'worktree add'):
        assert forbidden_tok not in detect_exec.lower(), f'detect executable code must not contain {forbidden_tok!r}'
    # detect still refuses tracked symlinks on the fetched PR git object
    assert 'git -C main ls-tree -r "$HEAD_SHA"' in detect_exec
    assert '120000' in detect_exec and 'pr_symlink_forbidden' in detect_exec
    assert '--source main' in detect_exec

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

    # CR r2 N1 layer 1: repin job MUST refuse tracked symlinks (120000) and pre-existing pr/worker/node_modules
    repin_runs = '\n'.join(_strip_shell_comments(step.get('run', '')) for step in repin['steps'])
    assert 'git -C pr ls-files -s' in repin_runs
    assert '120000' in repin_runs and 'pr_symlink_forbidden' in repin_runs
    assert '[ -e pr/worker/node_modules ]' in repin_runs and '[ -L pr/worker/node_modules ]' in repin_runs
    assert 'pr_node_modules_forbidden' in repin_runs

    # CR r2 S1: repin job MUST bind head_sha/head_branch directly from github.event.workflow_run (never detect outputs)
    # and MUST reject head_branch == default_branch.
    repin_yaml_str = yaml.safe_dump(repin)
    assert 'needs.detect.outputs.head_sha' not in repin_yaml_str
    assert 'needs.detect.outputs.head_branch' not in repin_yaml_str
    assert 'needs.detect.outputs.bundle_sha256' not in repin_yaml_str
    assert 'github.event.workflow_run.head_sha' in repin_yaml_str
    assert 'github.event.workflow_run.head_branch' in repin_yaml_str
    assert 'github.event.repository.default_branch' in repin_yaml_str

    # SPEC §5.3: approval read step must require --release-id
    assert '--release-id "$RELEASE_ID"' in repin_runs

    # repin job must NEVER execute pr/ python or node binaries directly; push must never use --force
    assert not re.search(r'(?:python3?|node)\s+pr/', repin_runs)
    assert not re.search(r'\bpr/[^\s]*\.(?:py|js|mjs|cjs|ts)\b', repin_runs)
    assert '--force' not in repin_runs
    assert 'push -f' not in repin_runs
    assert 'pr_head_branch_is_default_branch' in repin_runs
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

    # detect setup-python must not write to default-branch pip cache
    for step in detect['steps']:
        if str(step.get('uses') or '').startswith('actions/setup-python@'):
            assert 'cache' not in (step.get('with') or {}), 'detect setup-python must not use pip cache'

    # CR r2 N1 layer 2: EVERY `sudo chown` across repin.yml (executable lines) MUST pass `-h` / `-hR` (no symlink dereference)
    all_exec_lines = [
        line
        for job in jobs.values()
        for step in job.get('steps') or []
        for line in _strip_shell_comments(step.get('run', '')).splitlines()
    ]
    chown_lines = [line for line in all_exec_lines if 'sudo chown' in line]
    assert chown_lines, 'expected sudo chown commands in repin workflow'
    for line in chown_lines:
        assert re.search(r'\bsudo\s+chown\s+-h(?:R)?\b', line), f'chown must pass -h/-hR: {line}'

    # F1 + CR r2 S2: any npm step in repin job under pr/ MUST run as repin-sandbox with env -i,
    # execute actual `[ -e pr/worker/.npmrc ]` / `[ -L pr/worker/.npmrc ]` checks (NOT just comments!),
    # refuse pre-existing node_modules, and clean procs before selftest & auth.
    auth_idx = next(i for i, s in enumerate(repin['steps']) if str(s.get('uses') or '').startswith('google-github-actions/auth@'))
    npm_indices: list[int] = []
    for idx, step in enumerate(repin['steps']):
        run_code = _strip_shell_comments(step.get('run', ''))
        if 'npm' in run_code and 'pr/' in run_code:
            npm_indices.append(idx)
            assert idx < auth_idx, 'PR npm ci must run before GCP auth'
            assert 'sudo -u repin-sandbox env -i' in run_code
            assert '[ -e pr/.npmrc ]' in run_code and '[ -L pr/.npmrc ]' in run_code
            assert '[ -e pr/worker/.npmrc ]' in run_code and '[ -L pr/worker/.npmrc ]' in run_code
            assert 'pr_npmrc_forbidden' in run_code
            assert '[ -e pr/worker/node_modules ]' in run_code and '[ -L pr/worker/node_modules ]' in run_code
            assert 'pr_node_modules_forbidden' in run_code
            assert 'pgrep -u repin-sandbox' in run_code
    assert npm_indices, 'expected npm sandbox step in repin job'

    # CR r2 N1 layer 5 + G1: selftest MUST run AFTER npm step, followed by sandbox_bundle, all BEFORE auth
    step_ids_and_names = [(s.get('id'), s.get('name', '')) for s in repin['steps']]
    selftest_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'selftest' in name.lower())
    sandbox_bundle_idx = next(i for i, (sid, _) in enumerate(step_ids_and_names) if sid == 'sandbox_bundle')
    assert max(npm_indices) < selftest_idx < sandbox_bundle_idx < auth_idx
    selftest_code = _strip_shell_comments(repin['steps'][selftest_idx]['run'])
    assert '--venv "$RUNNER_TEMP/venv"' in selftest_code
    bundle_code = _strip_shell_comments(repin['steps'][sandbox_bundle_idx]['run'])
    assert 'main/ci/repin_snapshot.py bundle' in bundle_code

    # G1: repin_run must consume EXPECT_BUNDLE_SHA256 from steps.sandbox_bundle.outputs.bundle_sha256
    repin_run_idx = next(i for i, (sid, _) in enumerate(step_ids_and_names) if sid == 'repin_run')
    repin_run_env = repin['steps'][repin_run_idx].get('env') or {}
    assert repin_run_env.get('EXPECT_BUNDLE_SHA256') == '${{ steps.sandbox_bundle.outputs.bundle_sha256 }}'

    # F3 + N1 layer 4: push step MUST NOT embed PAT in URL/argv; must pass via GIT_CONFIG extraheader env,
    # disable hooks (`-c core.hooksPath=/dev/null`), and strip env via `env -i`.
    assert '${PUSH_PAT}@' not in repin_runs
    assert 'GIT_CONFIG_COUNT=1' in repin_runs
    assert 'http.https://github.com/.extraheader' in repin_runs
    push_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'Push re-pin commit' in name)
    push_code = _strip_shell_comments(repin['steps'][push_idx]['run'])
    assert '-c core.hooksPath=/dev/null' in push_code
    assert 'env -i' in push_code

    # F4(5): real gha-creds-*.json unreadable check MUST run after auth and before repin_run
    real_creds_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'real gha-creds' in name.lower())
    assert auth_idx < real_creds_idx < repin_run_idx
    real_creds_run = _strip_shell_comments(repin['steps'][real_creds_idx]['run'])
    assert 'sudo -u repin-sandbox test -r' in real_creds_run
    assert 'GOOGLE_APPLICATION_CREDENTIALS' in real_creds_run
    assert 'real_gha_creds_missing' in real_creds_run

    # Step ordering: sm_push MUST run BEFORE removing gha-creds-*.json, which MUST precede git push
    sm_push_idx = next(i for i, (sid, _) in enumerate(step_ids_and_names) if sid == 'sm_push')
    cleanup_idx = next(i for i, (_, name) in enumerate(step_ids_and_names) if 'Remove workspace auth credential files' in name)
    assert sm_push_idx < cleanup_idx < push_idx


def test_requirements_repin_lock_matches_constraints_1_to_1_with_hashes() -> None:
    errors = check_repin_lock.check_lock(CONSTRAINTS_PATH, LOCK_PATH)
    assert errors == [], '\n'.join(errors)
    got, hash_errors = check_repin_lock.parse_lock(LOCK_PATH)
    assert hash_errors == []
    assert len(got) >= 150


def test_no_github_approval_automation_across_ci_tools_scripts_and_workflows() -> None:
    """SPEC §5.2: ci/, tools/, scripts/, .github/ must NEVER call GitHub approval APIs/CLIs."""
    all_files = check_repo_hygiene.list_repo_files(ROOT)
    findings = check_repo_hygiene.check_no_github_approval_automation(ROOT, all_files)
    assert findings == [], '\n'.join(findings)
