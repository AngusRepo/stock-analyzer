"""Manual single-entry tool for new-grant release `prepare` (re-pin) and `formal` admission.

Phase 1 constraints:
- Manual-only: refuses execution when GITHUB_ACTIONS=true (`repin_tool_is_manual_only_in_phase1`).
- Production read-only & cloud_writes == 0: always invokes `tools/release/release.py admission`
  with `--new-grant --no-publish` (never `--publish`), never mutates KV/GCS/Cloud Run/Modal,
  and never prints secrets, tokens, bucket names, or `source-grant.json` contents to stdout.

Lives in `ci/` (not `tools/`) so changing this operator wrapper does not trigger Modal CD.
Imports `release`, `release_admission`, and `release_rollout` from `tools/release` directly
without duplicating admission or submit-window logic.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
for _entry in (str(ROOT / 'ci'), str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release  # noqa: E402
import release_admission as admission  # noqa: E402
import release_rollout as rollout  # noqa: E402
import repin_static  # noqa: E402

REPO_SLUG = 'AngusRepo/stock-analyzer'
ACTIVE_RUN_STATUSES = frozenset({'queued', 'in_progress', 'waiting', 'pending', 'requested'})
POSTREPIN_ALLOWED_PREFIXES = (
    'release_manifest_repinned:',
    'native_identity_inputs_changed:',
    'allocator_equivalence_certificate_changed:',
)
ESBUILD_ENTRY = 'src/node-runner/nativePaperJobMain.ts'
ESBUILD_LOCKFILE_KEY = 'node_modules/esbuild'


class RepinError(RuntimeError):
    """Fail-closed error whose `code` is printed on stderr line 1."""

    exit_code: int = 1

    def __init__(self, code: str, detail: str = '', *, exit_code: int = 1) -> None:
        self.code = code
        self.detail = detail
        self.exit_code = exit_code
        super().__init__(f'{code}: {detail}' if detail else code)


def default_run_mark_live(argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, cwd=str(cwd), capture_output=True, text=True, check=False)


def default_pr_body(pr_number: int) -> str:
    proc = subprocess.run(
        ['gh', 'pr', 'view', str(pr_number), '-R', REPO_SLUG, '--json', 'body', '--jq', '.body'],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RepinError('pr_body_fetch_failed', f'gh_returncode={proc.returncode}')
    return proc.stdout


def default_run_admission(argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, cwd=str(cwd), capture_output=True, text=True, check=False)


def default_run_policy_grant(
    argv: list[str], env: dict[str, str], cwd: Path
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, cwd=str(cwd), env=env, capture_output=True, text=True, check=False)


def default_esbuild_exec(argv: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, cwd=str(cwd), capture_output=True, text=True, check=False)


def default_controller_runs_active() -> list[dict[str, Any]]:
    proc = subprocess.run(
        [
            'gh', 'run', 'list',
            '-R', REPO_SLUG,
            '-w', 'deploy-controller.yml',
            '--json', 'databaseId,status,headSha',
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RepinError('controller_runs_check_failed', f'gh_returncode={proc.returncode}')
    runs = json.loads(proc.stdout or '[]')
    return [run for run in runs if str(run.get('status') or '').lower() in ACTIVE_RUN_STATUSES]


def default_remote_main_sha(source: Path) -> str:
    output = admission.git(source, 'ls-remote', 'origin', 'refs/heads/main')
    parts = output.split()
    return parts[0] if parts else ''


def _default_node_modules_donor() -> Path | None:
    candidate = ROOT / 'worker' / 'node_modules'
    return candidate if candidate.is_dir() else None


@dataclass
class Deps:
    run_admission: Callable[[list[str], Path], subprocess.CompletedProcess[str]] = default_run_admission
    run_policy_grant: Callable[[list[str], dict[str, str], Path], subprocess.CompletedProcess[str]] = default_run_policy_grant
    run_mark_live: Callable[[list[str], Path], subprocess.CompletedProcess[str]] = default_run_mark_live
    pr_body: Callable[[int], str] = default_pr_body
    esbuild_exec: Callable[[list[str], Path], subprocess.CompletedProcess[str]] = default_esbuild_exec
    bundle: Callable[[Path, Path], Path] | None = None
    classify: Callable[..., dict[str, Any]] = admission.classify
    static_identities: Callable[[Path, str], dict[str, dict[str, str]]] = repin_static.static_source_identities
    live_sha: Callable[[], str] = release.live_controller_sha
    controller_runs_active: Callable[[], list[dict[str, Any]]] = default_controller_runs_active
    remote_main_sha: Callable[[Path], str] = default_remote_main_sha
    now: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))
    python: str = sys.executable
    node_modules_donor: Path | None = field(default_factory=_default_node_modules_donor)


def read_authorization_verbatim(path: Path) -> tuple[bytes, str]:
    """Read authorization file as raw bytes without normalizing whitespace or line endings."""
    if not path.is_file():
        raise RepinError('authorization_not_verbatim', 'authorization_file_missing')
    raw = path.read_bytes()
    return validate_authorization_bytes(raw)


def validate_authorization_bytes(raw: bytes) -> tuple[bytes, str]:
    if not raw or b'\r' in raw:
        raise RepinError('authorization_not_verbatim', 'empty_or_cr_present')
    try:
        text = raw.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise RepinError('authorization_not_verbatim', 'invalid_utf8') from exc
    if not text or text != text.strip():
        raise RepinError('authorization_not_verbatim', 'leading_or_trailing_whitespace')
    return raw, text


def lockfile_esbuild_version(source: Path) -> str:
    lock_path = source / 'worker' / 'package-lock.json'
    if not lock_path.is_file():
        raise RepinError('esbuild_version_differs_from_lockfile', 'package_lock_missing')
    try:
        data = json.loads(lock_path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as exc:
        raise RepinError('esbuild_version_differs_from_lockfile', 'package_lock_invalid_json') from exc
    packages = data.get('packages') if isinstance(data, dict) else None
    entry = packages.get(ESBUILD_LOCKFILE_KEY) if isinstance(packages, dict) else None
    version = entry.get('version') if isinstance(entry, dict) else None
    if not isinstance(version, str) or not version.strip():
        raise RepinError('esbuild_version_differs_from_lockfile', 'lockfile_esbuild_version_missing')
    return version.strip()


def installed_esbuild_version(node_modules_dir: Path) -> str:
    pkg_path = node_modules_dir / 'esbuild' / 'package.json'
    if not pkg_path.is_file():
        raise RepinError('esbuild_version_differs_from_lockfile', 'node_modules_esbuild_missing')
    try:
        data = json.loads(pkg_path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as exc:
        raise RepinError('esbuild_version_differs_from_lockfile', 'installed_esbuild_invalid_json') from exc
    version = data.get('version') if isinstance(data, dict) else None
    if not isinstance(version, str) or not version.strip():
        raise RepinError('esbuild_version_differs_from_lockfile', 'installed_esbuild_version_missing')
    return version.strip()


def check_esbuild_version(source: Path) -> str:
    """Verify worker/node_modules/esbuild/package.json matches worker/package-lock.json."""
    expected = lockfile_esbuild_version(source)
    actual = installed_esbuild_version(source / 'worker' / 'node_modules')
    if actual != expected:
        raise RepinError(
            'esbuild_version_differs_from_lockfile',
            f'expected={expected} actual={actual}',
        )
    return actual


def build_native_bundle(
    source: Path,
    out: Path,
    *,
    esbuild_exec: Callable[[list[str], Path], subprocess.CompletedProcess[str]] = default_esbuild_exec,
    node_modules_donor: Path | None = None,
) -> Path:
    """Bundle nativePaperJobMain.ts with Dockerfile:44 flags using the lockfile-pinned esbuild."""
    worker_dir = source / 'worker'
    nm_path = worker_dir / 'node_modules'
    created_symlink = False
    if not nm_path.exists() and not nm_path.is_symlink():
        if node_modules_donor is not None and node_modules_donor.is_dir():
            nm_path.symlink_to(node_modules_donor.resolve())
            created_symlink = True
    try:
        check_esbuild_version(source)
        bundle_dir = out / 'bundle'
        bundle_dir.mkdir(parents=True, exist_ok=True)
        bundle_path = bundle_dir / 'native-paper.cjs'
        meta_path = bundle_dir / 'meta.json'
        argv = [
            'npx', '--no-install', 'esbuild',
            ESBUILD_ENTRY,
            '--bundle',
            '--platform=node',
            '--format=cjs',
            f'--outfile={bundle_path}',
            f'--metafile={meta_path}',
        ]
        proc = esbuild_exec(argv, worker_dir)
        if proc.returncode != 0 or not bundle_path.is_file():
            raise RepinError('esbuild_bundle_failed', f'returncode={proc.returncode}')
        return bundle_path
    finally:
        if created_symlink and nm_path.is_symlink():
            nm_path.unlink()
        if created_symlink:
            dirty = admission.git(source, 'status', '--porcelain')
            if dirty:
                raise RepinError('source_dirty_after_bundle')


def _is_inside(path: Path, parent: Path) -> bool:
    p, root = path.resolve(), parent.resolve()
    return p == root or root in p.parents


def _check_replay_sandbox_env() -> None:
    if os.environ.get('REPIN_SANDBOX') != '1':
        raise RepinError('repin_replay_outside_sandbox', 'REPIN_SANDBOX_missing')
    replay_dir = str((ROOT / 'ci' / 'repin_replay').resolve())
    if replay_dir not in sys.path:
        sys.path.insert(0, replay_dir)
    import rules as replay_rules
    forbidden = replay_rules.find_forbidden_env_keys(os.environ)
    if forbidden:
        raise RepinError('repin_replay_outside_sandbox', f'forbidden_env={",".join(forbidden)}')


def run_preflight(
    source: Path,
    out: Path,
    *,
    expect_live: str | None,
    deps: Deps,
    replay_snapshot: dict[str, Any] | None = None,
) -> tuple[str, str, str]:
    """Shared preflight for prepare and formal. Returns (branch, head, live_sha)."""
    if replay_snapshot is None:
        if os.environ.get('GITHUB_ACTIONS', '').lower() == 'true':
            raise RepinError('repin_tool_is_manual_only_in_phase1')
    else:
        _check_replay_sandbox_env()
    if not source.is_dir():
        raise RepinError('source_not_found')
    if _is_inside(out, source):
        raise RepinError('out_inside_source')
    if out.exists():
        raise RepinError('out_already_exists')
    if admission.git(source, 'status', '--porcelain'):
        raise RepinError('source_tree_dirty')
    branch = admission.git(source, 'branch', '--show-current')
    if not branch and replay_snapshot is None:
        raise RepinError('source_not_on_branch')
    if replay_snapshot is not None:
        active_runs = list(replay_snapshot.get('controller_runs_active') or [])
        live = str(replay_snapshot.get('live_sha') or '')
    else:
        active_runs = deps.controller_runs_active()
        live = deps.live_sha()
    if active_runs:
        raise RepinError('controller_deploy_in_progress', f'active_runs={len(active_runs)}')
    if not live:
        raise RepinError('live_sha_unavailable')
    if expect_live is not None and live != expect_live:
        raise RepinError('expect_live_mismatch', f'expected={expect_live} actual={live}')
    head = admission.git(source, 'rev-parse', 'HEAD')
    return branch, head, live


def _admission_argv(
    *,
    deps: Deps,
    source: Path,
    out: Path,
    live: str,
    bundle_path: Path,
    release_id: str,
    auth_text: str,
    review: str,
    policy_chain: Path | None,
    prior_dir: Path | None,
) -> list[str]:
    argv = [
        deps.python,
        str(source / 'tools' / 'release' / 'release.py'),
        'admission',
        '--new-grant',
        '--no-publish',
        '--source', str(source),
        '--out', str(out),
        '--expected-live-source', live,
        '--new-native-bundle', str(bundle_path),
        '--release-id', release_id,
        f'--authorization={auth_text}',
        '--review', review,
    ]
    if policy_chain is not None:
        argv.extend(['--policy-chain', str(policy_chain)])
    if prior_dir is not None:
        argv.extend(['--prior-dir', str(prior_dir)])
    if '--new-grant' not in argv or '--no-publish' not in argv or '--publish' in argv:
        raise RepinError('invalid_admission_argv')
    return argv


def _synthetic_postrepin_commit(source: Path) -> str:
    """Create a dangling commit object with HEAD + working-tree manifests for pre-commit classify.

    Never moves HEAD, never modifies branches, never touches `.git/index` or working-tree files.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_index = Path(tmpdir) / 'index'
        env = {
            **os.environ,
            'GIT_INDEX_FILE': str(tmp_index),
            'GIT_AUTHOR_NAME': 'repin-check',
            'GIT_AUTHOR_EMAIL': 'repin-check@local',
            'GIT_COMMITTER_NAME': 'repin-check',
            'GIT_COMMITTER_EMAIL': 'repin-check@local',
        }
        subprocess.run(
            ['git', '-C', str(source), 'read-tree', 'HEAD'],
            env=env, check=True, capture_output=True, text=True,
        )
        subprocess.run(
            ['git', '-C', str(source), 'update-index', '--', *admission.MANIFEST_PATHS],
            env=env, check=True, capture_output=True, text=True,
        )
        tree = subprocess.run(
            ['git', '-C', str(source), 'write-tree'],
            env=env, check=True, capture_output=True, text=True,
        ).stdout.strip()
        commit = subprocess.run(
            ['git', '-C', str(source), 'commit-tree', tree, '-p', 'HEAD', '-m', 'repin-post-classify-probe'],
            env=env, check=True, capture_output=True, text=True,
        ).stdout.strip()
        return commit


def _load_json_or_none(path: Path) -> Any:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except Exception:
        return None


def _run_common_checks(
    *,
    source: Path,
    out: Path,
    live: str,
    release_id: str,
    auth_bytes: bytes,
    actual_bundle_sha: str,
    expected_bundle_sha: str | None,
    expect_live_step: int | None,
) -> tuple[dict[str, bool], dict[str, Any]]:
    """Run checks #1-#12 from design.md §3. Returns (checks_dict, metadata_dict)."""
    admission_dir = out / 'admission'
    receipt = _load_json_or_none(admission_dir / 'admission-receipt.json') or {}
    source_grant = _load_json_or_none(admission_dir / 'source-grant.json') or {}
    behavior = _load_json_or_none(source / admission.MANIFEST_PATHS[0]) or {}
    source_manifest = _load_json_or_none(source / admission.MANIFEST_PATHS[1]) or {}

    expected_key = admission.GRANT_PREFIX + release_id
    live_step = receipt.get('live_step')
    if expect_live_step is not None:
        live_step_ok = live_step == expect_live_step
    else:
        live_step_ok = isinstance(live_step, int) and not isinstance(live_step, bool) and live_step >= 0

    bundle_ok = receipt.get('native_bundle_sha256') == actual_bundle_sha
    if expected_bundle_sha is not None:
        bundle_ok = bundle_ok and actual_bundle_sha == expected_bundle_sha

    manifest_auth = behavior.get('authorization')
    auth_manifest_ok = isinstance(manifest_auth, str) and manifest_auth.encode('utf-8') == auth_bytes

    grant_auth = source_grant.get('source_reference')
    auth_grant_ok = isinstance(grant_auth, str) and grant_auth.encode('utf-8') == auth_bytes

    native_owner = receipt.get('native_owner')
    owner_ok = (
        isinstance(native_owner, str)
        and bool(native_owner)
        and behavior.get('execution_owner_version') == native_owner
        and source_manifest.get('execution_owner_version') == native_owner
    )

    grant_size_obj = receipt.get('grant_size')
    grant_under_warn_ok = (
        isinstance(grant_size_obj, dict)
        and grant_size_obj.get('over_warn') is False
    )

    checks: dict[str, bool] = {
        'mode': receipt.get('mode') == 'new-grant',
        'status': receipt.get('status') == 'local_only_prepared_not_published',
        'cloud_writes': receipt.get('cloud_writes') == 0,
        'live_step': live_step_ok,
        'new_key': receipt.get('new_key') == expected_key,
        'baseline_is_live': receipt.get('production_baseline_source') == live,
        'bundle_sha': bundle_ok,
        'auth_manifest_exact': auth_manifest_ok,
        'auth_grant_exact': auth_grant_ok,
        'runtime_admission': behavior.get('runtime_admission') == expected_key,
        'owner_both_manifests': owner_ok,
        'grant_under_warn': grant_under_warn_ok,
    }
    meta = {
        'live': live,
        'live_step': live_step,
        'prior_key': receipt.get('prior_key'),
        'new_key': receipt.get('new_key'),
        'policy_keys': list(receipt.get('policy_keys') or []),
        'native_owner': native_owner,
        'bundle_sha256': actual_bundle_sha,
        'grant_bytes': grant_size_obj.get('bytes') if isinstance(grant_size_obj, dict) else None,
        'cloud_writes': receipt.get('cloud_writes'),
        'authorization_sha256': admission.sha(auth_bytes),
    }
    return checks, meta


def _check_only_two_manifests(source: Path) -> bool:
    diff_paths = [p for p in admission.git(source, 'diff', '--name-only', 'HEAD').splitlines() if p]
    status_lines = [line for line in admission.git(source, 'status', '--porcelain').splitlines() if line]
    untracked = [line[3:] for line in status_lines if line.startswith('?? ')]
    expected = set(admission.MANIFEST_PATHS)
    return set(diff_paths) == expected and len(diff_paths) == len(expected) and not untracked


def _check_postrepin_classify(decision: dict[str, Any]) -> bool:
    if decision.get('mode') != 'new-grant':
        return False
    reasons = decision.get('reasons')
    if not isinstance(reasons, list) or not reasons:
        return False
    for reason in reasons:
        if not isinstance(reason, str):
            return False
        if '_differs_from_manifest' in reason:
            return False
        if not reason.startswith(POSTREPIN_ALLOWED_PREFIXES):
            return False
    return True


def _check_manifest_diff_empty(source: Path) -> bool:
    proc = subprocess.run(
        ['git', '-C', str(source), 'diff', '--exit-code', '--', 'ml-controller/services/'],
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.returncode == 0


def _check_policy_grants(out: Path, policy_keys: list[str]) -> bool:
    if not policy_keys:
        return True
    grants_path = out / 'admission' / 'policy-grants.json'
    grants = _load_json_or_none(grants_path)
    return isinstance(grants, list) and len(grants) == len(policy_keys)


def _check_submit_window(out: Path, now: datetime) -> bool:
    baseline = _load_json_or_none(out / 'admission' / 'baseline.json')
    if not isinstance(baseline, dict) or not baseline.get('observed_at'):
        return False
    try:
        rollout.require_submit_window(str(baseline['observed_at']), now)
    except Exception:
        return False
    return True


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def _write_subprocess_log(path: Path, proc: subprocess.CompletedProcess[str]) -> None:
    """Persist subprocess stdout/stderr under <out>/logs/ without echoing secrets or grants to stdout."""
    path.parent.mkdir(parents=True, exist_ok=True)
    body = (
        f'returncode={proc.returncode}\n'
        f'--- stdout ---\n{proc.stdout or ""}\n'
        f'--- stderr ---\n{proc.stderr or ""}\n'
    )
    path.write_text(body, encoding='utf-8')


def _render_pr_section(
    *,
    release_id: str,
    auth_text: str,
    auth_sha256: str,
    meta: dict[str, Any],
    checks: dict[str, bool],
) -> str:
    passed_count = sum(1 for ok in checks.values() if ok)
    lines = [
        f'## New-Grant Re-Pin (`{release_id}`)',
        '',
        f'- live baseline: `{meta.get("live")}` (live_step: `{meta.get("live_step")}`)',
        f'- prior_key: `{meta.get("prior_key")}`',
        f'- new_key: `{meta.get("new_key")}`',
        f'- policy_keys: `{json.dumps(meta.get("policy_keys") or [], ensure_ascii=False)}`',
        f'- native_owner: `{meta.get("native_owner")}`',
        f'- bundle_sha256: `{meta.get("bundle_sha256")}`',
        f'- grant_bytes: `{meta.get("grant_bytes")}`',
        f'- cloud_writes: `{meta.get("cloud_writes")}`',
        f'- checks: `{passed_count}/{len(checks)}` passed',
        f'- authorization_sha256: `{auth_sha256}`',
        '',
        '### Authorization (verbatim)',
        '```text',
        auth_text,
        '```',
        '',
    ]
    return '\n'.join(lines)


def _run_bundle(source: Path, out: Path, deps: Deps) -> Path:
    if deps.bundle is not None:
        return deps.bundle(source, out)
    donor = None if os.environ.get('REPIN_SANDBOX') == '1' else deps.node_modules_donor
    return build_native_bundle(
        source,
        out,
        esbuild_exec=deps.esbuild_exec,
        node_modules_donor=donor,
    )


def run_prepare(
    *,
    source: Path,
    out: Path,
    release_id: str,
    authorization_file: Path,
    review: str,
    policy_chain: Path | None = None,
    prior_dir: Path | None = None,
    replay: Path | None = None,
    expect_bundle_sha256: str | None = None,
    expect_live: str | None = None,
    expect_live_step: int | None = None,
    commit: bool = False,
    deps: Deps | None = None,
) -> dict[str, Any]:
    deps = deps or Deps()
    source = source.resolve()
    out = out.resolve()
    replay_snapshot: dict[str, Any] | None = None
    effective_prior_dir = prior_dir
    if replay is not None:
        replay_path = replay.resolve()
        if not replay_path.is_file():
            raise RepinError('replay_snapshot_missing')
        replay_snapshot = json.loads(replay_path.read_text(encoding='utf-8'))
        if effective_prior_dir is None and replay_snapshot.get('prior_dir'):
            effective_prior_dir = Path(str(replay_snapshot['prior_dir']))

    _branch, head, live = run_preflight(
        source, out, expect_live=expect_live, deps=deps, replay_snapshot=replay_snapshot,
    )

    pre_decision = deps.classify(source, live, head)
    if pre_decision.get('mode') == 'reuse':
        return {
            'status': 'no_repin_needed',
            'mode': 'reuse',
            'live': live,
            'source_head': head,
        }

    auth_bytes, auth_text = read_authorization_verbatim(authorization_file)
    bundle_path = _run_bundle(source, out, deps)
    actual_bundle_sha = admission.sha(bundle_path.read_bytes())
    if expect_bundle_sha256 is not None and actual_bundle_sha != expect_bundle_sha256:
        raise RepinError(
            'bundle_sha_ci_mismatch',
            f'expected={expect_bundle_sha256} actual={actual_bundle_sha}',
        )

    argv = _admission_argv(
        deps=deps,
        source=source,
        out=out,
        live=live,
        bundle_path=bundle_path,
        release_id=release_id,
        auth_text=auth_text,
        review=review,
        policy_chain=policy_chain,
        prior_dir=effective_prior_dir,
    )
    proc = deps.run_admission(argv, source)
    _write_subprocess_log(out / 'logs' / 'admission.log', proc)
    if proc.returncode != 0:
        raise RepinError('admission_failed', f'returncode={proc.returncode}')

    checks, meta = _run_common_checks(
        source=source,
        out=out,
        live=live,
        release_id=release_id,
        auth_bytes=auth_bytes,
        actual_bundle_sha=actual_bundle_sha,
        expected_bundle_sha=None,
        expect_live_step=expect_live_step,
    )
    checks['only_two_manifests'] = _check_only_two_manifests(source)

    if all((source / p).is_file() for p in admission.MANIFEST_PATHS):
        probe_ref = _synthetic_postrepin_commit(source)
        postrepin_decision = deps.classify(source, live, probe_ref)
        checks['postrepin_classify'] = _check_postrepin_classify(postrepin_decision)
    else:
        postrepin_decision = {'mode': 'unknown', 'reasons': ['manifest_missing']}
        checks['postrepin_classify'] = False

    failed_checks = [cid for cid, ok in checks.items() if not ok]
    auth_sha = meta['authorization_sha256']
    (out / 'authorization.sha256').write_text(auth_sha + '\n', encoding='utf-8')
    summary: dict[str, Any] = {
        'stage': 'prepare',
        'release_id': release_id,
        'source_head': head,
        'passed': not failed_checks,
        'failed_checks': failed_checks,
        'checks': checks,
        'postrepin_reasons': list(postrepin_decision.get('reasons') or []),
        **meta,
    }
    _write_json(out / 'repin-summary.json', summary)
    (out / 'pr-section.md').write_text(
        _render_pr_section(
            release_id=release_id,
            auth_text=auth_text,
            auth_sha256=auth_sha,
            meta=meta,
            checks=checks,
        ),
        encoding='utf-8',
    )

    if failed_checks:
        raise RepinError(failed_checks[0], f'failed_checks={",".join(failed_checks)}')

    if commit:
        subprocess.run(
            ['git', '-C', str(source), 'add', '--', *admission.MANIFEST_PATHS],
            check=True, capture_output=True, text=True,
        )
        staged = [p for p in admission.git(source, 'diff', '--cached', '--name-only').splitlines() if p]
        if set(staged) != set(admission.MANIFEST_PATHS):
            raise RepinError('only_two_manifests', 'staged_files_mismatch')
        subprocess.run(
            ['git', '-C', str(source), 'commit', '-m', f'chore(release): re-pin native identity {release_id}'],
            check=True, capture_output=True, text=True,
        )
        summary['commit_sha'] = admission.git(source, 'rev-parse', 'HEAD')
        _write_json(out / 'repin-summary.json', summary)

    return summary


def _load_prepare_expectations(prepare_out: Path) -> tuple[dict[str, Any], str]:
    summary_path = prepare_out / 'repin-summary.json'
    summary = _load_json_or_none(summary_path)
    if not isinstance(summary, dict):
        raise RepinError('prepare_summary_missing')
    if summary.get('passed') is not True:
        raise RepinError('prepare_summary_not_passed')
    commit_sha = summary.get('commit_sha')
    if not isinstance(commit_sha, str) or not commit_sha.strip():
        raise RepinError('prepare_commit_missing')
    bundle_file = prepare_out / 'bundle' / 'native-paper.cjs'
    if bundle_file.is_file():
        expected_bundle_sha = admission.sha(bundle_file.read_bytes())
        if summary.get('bundle_sha256') and summary['bundle_sha256'] != expected_bundle_sha:
            raise RepinError('bundle_sha', 'prepare_summary_bundle_mismatch')
    elif isinstance(summary.get('bundle_sha256'), str) and summary['bundle_sha256']:
        expected_bundle_sha = summary['bundle_sha256']
    else:
        raise RepinError('bundle_sha', 'prepare_bundle_missing')
    return summary, expected_bundle_sha


def run_formal(
    *,
    source: Path,
    out: Path,
    prepare_out: Path,
    authorization_file: Path | None = None,
    policy_chain: Path | None = None,
    chain_dir: Path | None = None,
    workspace_root: Path | None = None,
    prior_dir: Path | None = None,
    expect_live: str | None = None,
    expect_live_step: int | None = None,
    release_id: str | None = None,
    review: str | None = None,
    deps: Deps | None = None,
) -> dict[str, Any]:
    deps = deps or Deps()
    source = source.resolve()
    out = out.resolve()
    prepare_out = prepare_out.resolve()
    branch, head, live = run_preflight(source, out, expect_live=expect_live, deps=deps)

    if branch != 'main':
        raise RepinError('source_not_on_main_branch', f'branch={branch}')
    remote_main = deps.remote_main_sha(source)
    if not remote_main or head != remote_main:
        raise RepinError('head_not_origin_main', f'head={head} origin_main={remote_main}')
    if policy_chain is not None and workspace_root is None:
        raise RepinError('workspace_root_required_for_policy_chain')

    prepare_summary, prepare_bundle_sha = _load_prepare_expectations(prepare_out)
    behavior = _load_json_or_none(source / admission.MANIFEST_PATHS[0])
    if not isinstance(behavior, dict):
        raise RepinError('behavior_manifest_missing')

    raw_manifest_auth = behavior.get('authorization')
    if not isinstance(raw_manifest_auth, str):
        raise RepinError('authorization_not_verbatim', 'manifest_authorization_missing')
    auth_bytes, auth_text = validate_authorization_bytes(raw_manifest_auth.encode('utf-8'))

    if authorization_file is not None:
        file_bytes, _ = read_authorization_verbatim(authorization_file)
        if file_bytes != auth_bytes:
            raise RepinError('auth_manifest_exact', 'authorization_file_differs_from_manifest')

    runtime_admission = str(behavior.get('runtime_admission') or '')
    inferred_rid = (
        runtime_admission[len(admission.GRANT_PREFIX):]
        if runtime_admission.startswith(admission.GRANT_PREFIX)
        else str(prepare_summary.get('release_id') or '')
    )
    resolved_release_id = release_id or inferred_rid
    if not resolved_release_id:
        raise RepinError('release_id_missing')
    resolved_review = review if review is not None else str(behavior.get('review') or '')

    expected_step = expect_live_step
    if expected_step is None and isinstance(prepare_summary.get('live_step'), int):
        expected_step = prepare_summary['live_step']

    bundle_path = _run_bundle(source, out, deps)
    actual_bundle_sha = admission.sha(bundle_path.read_bytes())
    if actual_bundle_sha != prepare_bundle_sha:
        summary = {
            'stage': 'formal',
            'release_id': resolved_release_id,
            'source_head': head,
            'passed': False,
            'failed_checks': ['bundle_sha'],
            'checks': {'bundle_sha': False},
            'live': live,
            'bundle_sha256': actual_bundle_sha,
            'prepare_bundle_sha256': prepare_bundle_sha,
            'authorization_sha256': admission.sha(auth_bytes),
        }
        _write_json(out / 'formal-summary.json', summary)
        raise RepinError('bundle_sha', 'formal_bundle_differs_from_prepare')

    argv = _admission_argv(
        deps=deps,
        source=source,
        out=out,
        live=live,
        bundle_path=bundle_path,
        release_id=resolved_release_id,
        auth_text=auth_text,
        review=resolved_review,
        policy_chain=policy_chain,
        prior_dir=prior_dir,
    )
    proc = deps.run_admission(argv, source)
    _write_subprocess_log(out / 'logs' / 'admission.log', proc)
    if proc.returncode != 0:
        raise RepinError('admission_failed', f'returncode={proc.returncode}')

    checks, meta = _run_common_checks(
        source=source,
        out=out,
        live=live,
        release_id=resolved_release_id,
        auth_bytes=auth_bytes,
        actual_bundle_sha=actual_bundle_sha,
        expected_bundle_sha=prepare_bundle_sha,
        expect_live_step=expected_step,
    )

    if policy_chain is not None:
        assert workspace_root is not None
        resolved_chain_dir = (chain_dir or policy_chain.parent).resolve()
        resolved_workspace = workspace_root.resolve()
        chain_in_dir = resolved_chain_dir / 'policy-chain.json'
        if not chain_in_dir.is_file():
            raise RepinError('policy_chain_missing_in_chain_dir')
        receipt_obj = _load_json_or_none(out / 'admission' / 'admission-receipt.json') or {}
        expected_chain_sha = receipt_obj.get('policy_chain_sha256')
        if isinstance(expected_chain_sha, str) and expected_chain_sha:
            if admission.sha(chain_in_dir.read_bytes()) != expected_chain_sha:
                raise RepinError('policy_chain_sha256_mismatch')
        grant_argv = [
            deps.python,
            str(source / 'tools' / 'activate_l4_policy.py'),
            'grant',
            '--workspace-root', str(resolved_workspace),
            '--out', str(resolved_chain_dir),
            '--controller', str(source / 'ml-controller'),
            '--admission-dir', str((out / 'admission').resolve()),
            '--source-grant', str(out / 'admission' / 'source-grant.json'),
        ]
        grant_env = dict(os.environ)
        grant_proc = deps.run_policy_grant(grant_argv, grant_env, source)
        _write_subprocess_log(out / 'logs' / 'policy-grant.log', grant_proc)
        dst_grants = out / 'admission' / 'policy-grants.json'
        if grant_proc.returncode != 0:
            if dst_grants.exists():
                dst_grants.unlink()
            summary = {
                'stage': 'formal',
                'release_id': resolved_release_id,
                'source_head': head,
                'passed': False,
                'failed_checks': ['policy_grant_failed'],
                'checks': {**checks, 'policy_grants': False},
                'prepare_bundle_sha256': prepare_bundle_sha,
                **meta,
            }
            _write_json(out / 'formal-summary.json', summary)
            raise RepinError('policy_grant_failed', f'returncode={grant_proc.returncode}')
        src_grants = resolved_chain_dir / 'policy-grants.json'
        if src_grants.is_file():
            shutil.copy2(src_grants, dst_grants)

    checks['manifest_diff_empty'] = _check_manifest_diff_empty(source)
    checks['policy_grants'] = _check_policy_grants(out, meta['policy_keys'])
    checks['submit_window'] = _check_submit_window(out, deps.now())

    failed_checks = [cid for cid, ok in checks.items() if not ok]
    summary = {
        'stage': 'formal',
        'release_id': resolved_release_id,
        'source_head': head,
        'passed': not failed_checks,
        'failed_checks': failed_checks,
        'checks': checks,
        'prepare_bundle_sha256': prepare_bundle_sha,
        **meta,
    }
    _write_json(out / 'formal-summary.json', summary)

    if failed_checks:
        raise RepinError(failed_checks[0], f'failed_checks={",".join(failed_checks)}')
    return summary


_PR_HEADER_KEY_RE = re.compile(r'^(Release-Id|Review|Policy-Chain-Sha256):[ \t]*(.*)$', re.IGNORECASE)
_RELEASE_ID_RE = re.compile(r'^[a-z0-9][a-z0-9-]{5,90}$')
_HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
_REPIN_TRAILER_RE = re.compile(r'^Repin-Approval-Run:[ \t]+([0-9]+(?:/[0-9]+)?)$')


def _board_header_patterns() -> tuple[re.Pattern[str], re.Pattern[str]]:
    board_dir = str((ROOT / 'ci' / 'board').resolve())
    if board_dir not in sys.path:
        sys.path.insert(0, board_dir)
    import mark_live
    return mark_live.BOARD_HEADER_LINE, mark_live.STANDALONE_BOARD_REF_LINE


def parse_pr_fields(body: str | None, source: Path, *, head: str = 'HEAD') -> dict[str, str]:
    """Parse Release-Id / Review / optional Policy-Chain-Sha256 from PR opening header block.

    Directly imports `BOARD_HEADER_LINE` and `STANDALONE_BOARD_REF_LINE` from `ci/board/mark_live.py`
    so every header form accepted by `mark_live` (`Board:`, `Board：`, `Board issue:`, standalone
    `stockvision-board#N`) is skipped cleanly, and requires any Board line to precede
    `Release-Id`/`Review`/`Policy-Chain-Sha256` (else `pr_fields_missing:board_header_order`) so
    `mark_live._header_board_refs` never stops before reaching the Board header.

    G1: validates `Review` existence purely against git objects (`git cat-file -e` + regular blob
    mode via `ls-tree`) at `head` without requiring a checked-out PR worktree.
    """
    board_header_re, standalone_board_re = _board_header_patterns()
    fields: dict[str, str] = {}
    started = False
    seen_repin_field = False
    seen_board_header = False
    for raw in (body or '').splitlines():
        line = raw.strip()
        if not line:
            if started:
                break
            continue
        started = True
        if board_header_re.match(line) or standalone_board_re.match(line):
            if seen_repin_field:
                raise RepinError('pr_fields_missing:board_header_order')
            seen_board_header = True
            continue
        match = _PR_HEADER_KEY_RE.match(line)
        if not match:
            break
        seen_repin_field = True
        key = match.group(1).lower()
        val = match.group(2).strip()
        fields[key] = val

    if not seen_board_header:
        raise RepinError('pr_fields_missing:board')

    release_id = fields.get('release-id', '')
    if not release_id or not _RELEASE_ID_RE.fullmatch(release_id):
        raise RepinError('pr_fields_missing:release_id')

    review = fields.get('review', '')
    if not review or review.startswith('/') or '\\' in review or '..' in Path(review).parts:
        raise RepinError('pr_fields_missing:review')
    if not repin_static.git_path_is_regular_blob(source, head, review):
        raise RepinError('pr_fields_missing:review')

    chain_sha = fields.get('policy-chain-sha256', '')
    if chain_sha and not _HEX64_RE.fullmatch(chain_sha):
        raise RepinError('pr_fields_missing:policy_chain_sha256')

    return {
        'release_id': release_id,
        'review': review,
        'policy_chain_sha256': chain_sha,
    }


def _head_has_repin_trailer(source: Path, head: str) -> bool:
    msg = admission.git(source, 'show', '-s', '--format=%B', head)
    return any(_REPIN_TRAILER_RE.match(line.strip()) for line in msg.splitlines())


def _write_github_output(output_path: Path | None, values: dict[str, str]) -> None:
    if output_path is None:
        return
    with output_path.open('a', encoding='utf-8', newline='\n') as fh:
        for k, v in values.items():
            fh.write(f'{k}={v}\n')


def run_detect(
    *,
    source: Path,
    pr_number: int,
    head: str,
    head_branch: str = '',
    body: str | None = None,
    github_output: Path | None = None,
    deps: Deps | None = None,
) -> dict[str, Any]:
    """Detect whether a PR is reuse, already-repinned, or new-grant (design §2.1)."""
    deps = deps or Deps()
    source = source.resolve()
    live = deps.live_sha()
    if not live:
        raise RepinError('live_sha_unavailable')

    try:
        identities = deps.static_identities(source, head)
    except repin_static.StaticIdentityError as exc:
        raise RepinError(exc.code, exc.detail) from None

    decision = deps.classify(source, live, head, identities)
    mode = str(decision.get('mode') or '')
    if mode == 'reuse':
        result = {
            'mode': 'reuse',
            'pr_number': str(pr_number),
            'head_sha': head,
            'head_branch': head_branch,
            'live_sha': live,
            'release_id': '',
            'review': '',
            'policy_chain_sha256': '',
        }
        _write_github_output(github_output, result)
        return result

    if _head_has_repin_trailer(source, head) and _check_postrepin_classify(decision):
        result = {
            'mode': 'already-repinned',
            'pr_number': str(pr_number),
            'head_sha': head,
            'head_branch': head_branch,
            'live_sha': live,
            'release_id': '',
            'review': '',
            'policy_chain_sha256': '',
        }
        _write_github_output(github_output, result)
        return result

    pr_body_text = body if body is not None else deps.pr_body(pr_number)
    parsed = parse_pr_fields(pr_body_text, source, head=head)
    result = {
        'mode': 'new-grant',
        'pr_number': str(pr_number),
        'head_sha': head,
        'head_branch': head_branch,
        'live_sha': live,
        'release_id': parsed['release_id'],
        'review': parsed['review'],
        'policy_chain_sha256': parsed['policy_chain_sha256'],
    }
    _write_github_output(github_output, result)
    return result


def run_bundle_only(
    *,
    source: Path,
    out: Path,
    github_output: Path | None = None,
    deps: Deps | None = None,
) -> dict[str, Any]:
    """Build native-paper.cjs for PR detect job (#80) and emit bundle_sha256."""
    deps = deps or Deps()
    source = source.resolve()
    out = out.resolve()
    bundle_path = _run_bundle(source, out, deps)
    bundle_sha = admission.sha(bundle_path.read_bytes())
    esbuild_ver = lockfile_esbuild_version(source)
    result = {
        'bundle_sha256': bundle_sha,
        'esbuild_version': esbuild_ver,
    }
    _write_github_output(github_output, result)
    return result


def run_finalize(
    *,
    source: Path,
    release_out: Path,
    deps: Deps | None = None,
) -> dict[str, Any]:
    """Record verified manual controller release on GitHub board via mark_live.py (design §2.8).

    Exit codes:
    - 0: board updated cleanly
    - 1: precondition failed (release not verified, verify.json missing, live != sha != HEAD)
    - 3: mark_live.py failed (`board_update_failed`; release is already verified, no rollback needed)
    """
    deps = deps or Deps()
    source = source.resolve()
    release_out = release_out.resolve()

    ctrl_release_path = release_out / 'rollout' / 'controller-release.json'
    ctrl_release = _load_json_or_none(ctrl_release_path)
    if not isinstance(ctrl_release, dict) or ctrl_release.get('status') != 'verified':
        raise RepinError('release_not_verified', f'path={ctrl_release_path}')

    verify_path = release_out / 'verify' / 'verify.json'
    if not verify_path.is_file():
        raise RepinError('verify_receipt_missing', f'path={verify_path}')

    source_sha = str(ctrl_release.get('source_sha') or '')
    head_sha = admission.git(source, 'rev-parse', 'HEAD')
    live_sha = deps.live_sha()
    if not source_sha or source_sha != head_sha or live_sha != source_sha:
        raise RepinError(
            'live_sha_mismatch',
            f'live={live_sha} release={source_sha} head={head_sha}',
        )

    argv = [
        deps.python,
        str(source / 'ci' / 'board' / 'mark_live.py'),
        '--unit', 'controller',
        '--sha', source_sha,
    ]
    proc = deps.run_mark_live(argv, source)
    if proc.returncode != 0:
        raise RepinError(
            'board_update_failed',
            'release 已 verified，不需回滾',
            exit_code=3,
        )
    return {
        'status': 'finalized',
        'unit': 'controller',
        'sha': source_sha,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        allow_abbrev=False,
    )
    sub = parser.add_subparsers(dest='command', required=True)

    det = sub.add_parser('detect', help='Classify PR head and parse release fields for CI repin', allow_abbrev=False)
    det.add_argument('--source', type=Path, required=True)
    det.add_argument('--pr', type=int, required=True)
    det.add_argument('--head', required=True)
    det.add_argument('--head-branch', default='')
    det.add_argument('--github-output', type=Path)

    bnd = sub.add_parser('bundle', help='Build native-paper.cjs bundle (#80)', allow_abbrev=False)
    bnd.add_argument('--source', type=Path, required=True)
    bnd.add_argument('--out', type=Path, required=True)
    bnd.add_argument('--github-output', type=Path)

    prep = sub.add_parser('prepare', help='Run local re-pin admission (--no-publish) and checks 1-14', allow_abbrev=False)
    prep.add_argument('--source', type=Path, required=True)
    prep.add_argument('--out', type=Path, required=True)
    prep.add_argument('--release-id', required=True)
    prep.add_argument('--authorization-file', type=Path, required=True)
    prep.add_argument('--review', required=True)
    prep.add_argument('--policy-chain', type=Path)
    prep.add_argument('--prior-dir', type=Path)
    prep.add_argument('--replay', type=Path)
    prep.add_argument('--expect-bundle-sha256')
    prep.add_argument('--expect-live')
    prep.add_argument('--expect-live-step', type=int)
    prep.add_argument('--node-modules-donor', type=Path)
    prep.add_argument('--commit', action='store_true')

    frm = sub.add_parser(
        'formal',
        help='Run local formal admission on merged main (--no-publish) and checks 1-12,15-17',
        allow_abbrev=False,
    )
    frm.add_argument('--source', type=Path, required=True)
    frm.add_argument('--out', type=Path, required=True)
    frm.add_argument('--prepare-out', type=Path, required=True)
    frm.add_argument('--authorization-file', type=Path)
    frm.add_argument('--policy-chain', type=Path)
    frm.add_argument('--chain-dir', type=Path)
    frm.add_argument('--workspace-root', type=Path)
    frm.add_argument('--prior-dir', type=Path)
    frm.add_argument('--expect-live')
    frm.add_argument('--expect-live-step', type=int)
    frm.add_argument('--release-id')
    frm.add_argument('--review')
    frm.add_argument('--node-modules-donor', type=Path)

    fin = sub.add_parser(
        'finalize',
        help='Update GitHub board after verified manual new-grant release (mark_live)',
        allow_abbrev=False,
    )
    fin.add_argument('--source', type=Path, required=True)
    fin.add_argument('--release-out', type=Path, required=True)
    return parser


def main(argv: list[str] | None = None, *, deps: Deps | None = None) -> int:
    args = build_parser().parse_args(argv)
    effective_deps = deps or Deps()
    if getattr(args, 'node_modules_donor', None) is not None and deps is None:
        effective_deps.node_modules_donor = args.node_modules_donor
    try:
        if args.command == 'detect':
            result = run_detect(
                source=args.source,
                pr_number=args.pr,
                head=args.head,
                head_branch=args.head_branch,
                github_output=args.github_output,
                deps=effective_deps,
            )
            print(json.dumps(result, ensure_ascii=False))
            return 0

        if args.command == 'bundle':
            result = run_bundle_only(
                source=args.source,
                out=args.out,
                github_output=args.github_output,
                deps=effective_deps,
            )
            print(json.dumps(result, ensure_ascii=False))
            return 0

        if args.command == 'prepare':
            result = run_prepare(
                source=args.source,
                out=args.out,
                release_id=args.release_id,
                authorization_file=args.authorization_file,
                review=args.review,
                policy_chain=args.policy_chain,
                prior_dir=args.prior_dir,
                replay=args.replay,
                expect_bundle_sha256=args.expect_bundle_sha256,
                expect_live=args.expect_live,
                expect_live_step=args.expect_live_step,
                commit=args.commit,
                deps=effective_deps,
            )
            if result.get('status') == 'no_repin_needed':
                print('no_repin_needed')
            else:
                print(json.dumps(result, ensure_ascii=False))
            return 0

        if args.command == 'finalize':
            result = run_finalize(
                source=args.source,
                release_out=args.release_out,
                deps=effective_deps,
            )
            print(json.dumps(result, ensure_ascii=False))
            return 0

        result = run_formal(
            source=args.source,
            out=args.out,
            prepare_out=args.prepare_out,
            authorization_file=args.authorization_file,
            policy_chain=args.policy_chain,
            chain_dir=args.chain_dir,
            workspace_root=args.workspace_root,
            prior_dir=args.prior_dir,
            expect_live=args.expect_live,
            expect_live_step=args.expect_live_step,
            release_id=args.release_id,
            review=args.review,
            deps=effective_deps,
        )
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except RepinError as err:
        print(err.code, file=sys.stderr)
        if err.detail:
            print(err.detail, file=sys.stderr)
        return err.exit_code
    except subprocess.CalledProcessError as exc:
        print('subprocess_failed', file=sys.stderr)
        print(f'returncode={exc.returncode}', file=sys.stderr)
        return 1
    except json.JSONDecodeError:
        print('invalid_json', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
