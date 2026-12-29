"""B orchestrator for sandboxed CI re-pin snapshot record / replay / selftest (Card #192 PR-1).

Runs ONLY from `main/` with read-only credentials; NEVER imports PR code.
PR code executes exclusively inside sandbox A (`repin-sandbox` uid, `unshare --net --pid
--fork --kill-child --mount-proc --mount` with tmpfs over `/run`, clean env allowlist,
`ci/repin_replay/sitecustomize.py` + `ci/repin_replay/bin/gcloud`).

SA Decisions D1–D4 (2026-12-13) & CR r1 Hardening (F1–F7, S1–S6):
- D1: Imports `READ_ONLY_POSTS` & `match_read_only_post_rule` from `ci/repin_replay/rules.py`
  so B's miss whitelist shares the single constant with `sitecustomize.py`.
- D3: Checks `account_mutations == 0` & `schema_version == 'native-paper-source-context-v1'`
  when recording Worker context (else `replay_context_contract_invalid`); drift re-read masks
  ONLY `observed_at` on the D1 POST while comparing every other byte verbatim.
- D4 / S1: Never records `gcloud secrets versions access` in the snapshot; passes a fresh
  per-run random non-empty dummy placeholder to sandbox A via `REPIN_PLACEHOLDER_VALUE`.
- F2: Strictly validates every summary field against B's trusted values and fixed check IDs,
  requires `--expect-bundle-sha256` (HEX64), computes `expected_policy_keys` in B, and never
  prints A's raw stderr/miss payload to public stdout/stderr.
- F3: Runs A in PID+mount+net namespaces (`--kill-child`, tmpfs `/run`), kills & asserts zero
  lingering `repin-sandbox` processes (`sandbox_process_leftover`), and eliminates manifest
  TOCTOU via read-once in-memory validation -> `git checkout` -> atomic fresh-inode write.
- F4: Expanded selftest verifies IP-literal TCP, UDP DNS (`127.0.0.53:53`), systemd-resolved &
  D-Bus IPC, non-httpx clients (`urllib`/`requests`/raw `socket`/`python -I`), 0600 cred file,
  `/proc` environ isolation, and env allowlist.
"""
from __future__ import annotations

import argparse
import base64
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import posixpath
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
from typing import Any, Callable, Sequence
from urllib.parse import quote, urlsplit
import uuid

ROOT = Path(__file__).resolve().parents[1]
for _entry in (
    str(ROOT / 'ci'),
    str(ROOT / 'ci' / 'repin_replay'),
    str(ROOT / 'tools'),
    str(ROOT / 'tools' / 'release'),
):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release_admission as admission  # noqa: E402
import repin_static  # noqa: E402
import rules as replay_rules  # noqa: E402
import runtime_context as rt_ctx  # noqa: E402

MAX_MISS_ROUNDS = 5
MAX_GRANT_BYTES = admission.GRANT_SIZE_WARN_DEFAULT
MAX_LIVE_STEP_FALLBACK = 64
SANDBOX_USER = 'repin-sandbox'
SAFE_GIT_ENV_KEYS: frozenset[str] = frozenset({
    'PATH', 'HOME', 'LANG', 'TZ', 'LC_ALL', 'LC_CTYPE', 'TMPDIR',
})
HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
HEX40_RE = re.compile(r'^[0-9a-f]{40}$')
OWNER_RE = re.compile(r'^native-paper-v1:[0-9a-f]{64}$')
RELEASE_ID_RE = re.compile(r'^[a-z0-9][a-z0-9-]{5,90}$')
GRANT_KEY_RE = re.compile(
    rf'^{re.escape(admission.GRANT_PREFIX)}[a-z0-9][a-z0-9-]{{5,90}}(?:-p[1-9][0-9]*)?$'
)
ALLOWED_CHECK_IDS: frozenset[str] = frozenset({
    'mode',
    'status',
    'cloud_writes',
    'live_step',
    'new_key',
    'baseline_is_live',
    'bundle_sha',
    'auth_manifest_exact',
    'auth_grant_exact',
    'runtime_admission',
    'owner_both_manifests',
    'grant_under_warn',
    'only_two_manifests',
    'postrepin_classify',
})
ALLOWED_WORKER_GET_PATHS: frozenset[str] = frozenset({
    '/api/admin/config',
})
ALLOWED_CONTROLLER_GET_PATHS: frozenset[str] = frozenset({
    '/health',
    '/research_validation/production_bundle',
})
ALLOWED_GCLOUD_PREFIXES: tuple[tuple[str, ...], ...] = (
    ('run', 'services', 'describe'),
    ('run', 'revisions', 'describe'),
    ('run', 'jobs', 'describe'),
    ('run', 'jobs', 'list'),
    ('run', 'jobs', 'executions', 'list'),
)
ALLOWED_GCLOUD_FLAG_PREFIXES: tuple[str, ...] = (
    '--region=',
    '--format=json',
    '--project=',
    '--limit=',
    '--filter=',
)
BEHAVIOR_ALLOWED_KEYS = frozenset({
    'schema_version',
    'execution_owner_version',
    'scope',
    'source_equivalence',
    'maturity_transfer',
    'efficacy_status',
    'authorization',
    'review',
    'runtime_admission',
    'policy_runtime_admission',
    'policy_runtime_admissions',
})
SOURCE_MANIFEST_ALLOWED_KEYS = frozenset({
    'schema_version',
    'scope',
    'source_equivalence',
    'maturity_transfer',
    'production_baseline_verified',
    'production_baseline_source',
    'production_baseline_receipt_checksum',
    'prior_approval_checksum',
    'prior_configuration_checksum',
    'approved_sources',
    'execution_owner_version',
    'review',
    'retired_execution_variables',
    'retired_frozen_kv',
    'policy_activations',
})


class SnapshotError(RuntimeError):
    """Fail-closed error whose `code` is printed on stderr line 1."""

    def __init__(self, code: str, detail: str = '') -> None:
        self.code = code
        self.detail = detail
        super().__init__(f'{code}: {detail}' if detail else code)


def _gcloud_key(argv: list[str]) -> str:
    return 'gcloud:' + json.dumps(argv, separators=(',', ':'))


def _http_key(method: str, url: str) -> str:
    return f'http:{method}:{url}'


_MISSING = object()
CHANGED_FIELD_RE = re.compile(r'^(?:behavior|source)\.[a-z0-9_]+$')
PR_NUMBER_RE = re.compile(r'^[1-9][0-9]*$')


def _short_sha(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8', errors='replace')).hexdigest()[:16]


def _prefix12(value: Any) -> str:
    """Return a safe 12-char digest/prefix for mismatch details — NEVER emit raw config values."""
    if isinstance(value, str):
        if HEX64_RE.fullmatch(value) or HEX40_RE.fullmatch(value) or OWNER_RE.fullmatch(value):
            return value[:12]
        return hashlib.sha256(value.encode('utf-8', errors='replace')).hexdigest()[:12]
    try:
        raw = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    except Exception:
        raw = repr(type(value).__name__).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()[:12]


def _manifest_mismatch(file_tag: str, field: str, expected: Any = None, actual: Any = None) -> SnapshotError:
    """SPEC §4: `manifest_field_mismatch:<file>.<field>` with only field name and 12-char prefix."""
    detail = f'field={file_tag}.{field} expected={_prefix12(expected)} actual={_prefix12(actual)}'
    return SnapshotError(f'manifest_field_mismatch:{file_tag}.{field}', detail)


def _safe_git_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Minimal git subprocess environment stripped of all OIDC, GCP, CF, GH, and app secrets (CR r2 N1)."""
    env = {k: v for k, v in os.environ.items() if k in SAFE_GIT_ENV_KEYS}
    env.setdefault('PATH', '/usr/local/bin:/usr/bin:/bin')
    if extra:
        env.update(extra)
    return env


def _run_git(
    repo: Path,
    *args: str,
    check: bool = True,
    raw: bool = False,
    extra_env: dict[str, str] | None = None,
):
    """Run git against `repo` with hooks disabled (`-c core.hooksPath=/dev/null`) and secret-stripped env (CR r2 N1)."""
    cmd = ['git', '-c', 'core.hooksPath=/dev/null', '-C', str(repo), *args]
    proc = subprocess.run(cmd, env=_safe_git_env(extra_env), check=check, capture_output=True, timeout=120)
    if raw:
        return proc.stdout
    return proc.stdout.decode('utf-8').strip()


def _assert_no_tracked_symlinks(pr_dir: Path) -> None:
    """Reject any tracked symlink (mode 120000) in the PR worktree (CR r2 N1)."""
    ls_out = _run_git(pr_dir, 'ls-files', '-s')
    for line in ls_out.splitlines():
        if line.startswith('120000 '):
            raise SnapshotError('pr_symlink_forbidden')


def _assert_manifests_not_symlinks(pr_dir: Path, manifest_files: Sequence[Path]) -> None:
    """Verify neither manifest path nor any parent directory under `pr_dir` is a symlink (CR r2 N1)."""
    root = pr_dir.resolve()
    for p in manifest_files:
        if p.is_symlink():
            raise SnapshotError('manifest_symlink_forbidden')
        cur = p.parent
        while cur != root and root in cur.parents:
            if cur.is_symlink():
                raise SnapshotError('manifest_symlink_forbidden')
            cur = cur.parent
        resolved = p.resolve()
        if root not in resolved.parents:
            raise SnapshotError('manifest_symlink_forbidden')


def _detect_venv_dir(python_bin: str) -> Path | None:
    """Return the enclosing virtualenv root for `python_bin` (without dereferencing its bin/python symlink)."""
    candidate = Path(python_bin).absolute().parent.parent
    if (candidate / 'pyvenv.cfg').is_file():
        return candidate
    return None


def _default_http_fetch(method: str, url: str, headers: dict[str, str] | None = None) -> dict[str, Any]:
    import httpx

    req_headers = dict(headers or {})
    resp = httpx.request(method, url, headers=req_headers, timeout=60, follow_redirects=False)
    keep_headers = {}
    for k, v in resp.headers.items():
        if k.lower() in ('content-type', 'cache-control'):
            keep_headers[k.lower()] = v
    return {
        'status': resp.status_code,
        'headers': keep_headers,
        'body_b64': base64.b64encode(resp.content).decode('ascii'),
    }


def _default_gcloud_exec(argv: list[str]) -> dict[str, Any]:
    gc = shutil.which('gcloud')
    if not gc:
        raise SnapshotError('gcloud_not_found')
    proc = subprocess.run([gc, *argv], capture_output=True, check=False, timeout=60)
    return {
        'returncode': proc.returncode,
        'stdout_b64': base64.b64encode(proc.stdout).decode('ascii'),
    }


def _default_controller_runs_active() -> list[dict[str, Any]]:
    from repin_release import default_controller_runs_active
    return default_controller_runs_active()


def _default_fetch_prior_native(live_sha: str, prior_dir: Path) -> Path:
    import release as rel_mod
    prior_dir.mkdir(parents=True, exist_ok=True)
    prior_bundle, prior_components = rel_mod.load_prior_native(live_sha, None)
    (prior_dir / 'native-paper.cjs').write_bytes(prior_bundle)
    (prior_dir / 'native-components.json').write_text(
        json.dumps(prior_components, ensure_ascii=False, indent=2) + '\n',
        encoding='utf-8',
    )
    return prior_dir


def _default_fetch_policy_chain(release_id: str, expected_sha: str, dest: Path) -> Path:
    import release_receipts
    bucket = os.environ.get('RECEIPT_BUCKET', '').strip() or release_receipts.bucket()
    raw = release_receipts.read_bytes(f'release-inputs/{release_id}/policy-chain.json', bucket=bucket)
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != expected_sha:
        raise SnapshotError('policy_chain_sha256_mismatch', f'expected={expected_sha} actual={actual_sha}')
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    return dest


def _default_run_sandbox_cmd(
    argv: list[str],
    env: dict[str, str],
    cwd: Path,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, env=env, cwd=str(cwd), capture_output=True, text=True, check=False)


def _default_run_perm_cmd(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, capture_output=True, text=True, check=False)


@dataclass
class SnapshotDeps:
    http_fetch: Callable[[str, str, dict[str, str] | None], dict[str, Any]] = _default_http_fetch
    gcloud_exec: Callable[[list[str]], dict[str, Any]] = _default_gcloud_exec
    controller_runs_active: Callable[[], list[dict[str, Any]]] = _default_controller_runs_active
    fetch_prior_native: Callable[[str, Path], Path] = _default_fetch_prior_native
    fetch_policy_chain: Callable[[str, str, Path], Path] = _default_fetch_policy_chain
    run_sandbox: Callable[[list[str], dict[str, str], Path], subprocess.CompletedProcess[str]] = _default_run_sandbox_cmd
    run_perm_cmd: Callable[[list[str]], subprocess.CompletedProcess[str]] = _default_run_perm_cmd
    python: str = sys.executable


def _auth_headers_for_url(url: str, snapshot: dict[str, Any]) -> dict[str, str]:
    """Attach B's in-memory credentials ONLY inside B when fetching live endpoints."""
    parsed = urlsplit(url)
    host = parsed.hostname or ''
    if host == 'api.cloudflare.com':
        tok = os.environ.get('CF_API_TOKEN', '').strip()
        return {'Authorization': f'Bearer {tok}'} if tok else {}
    if host and host == snapshot.get('worker_host'):
        tok = os.environ.get('STOCKVISION_AUTH_TOKEN', '').strip()
        return {'Authorization': f'Bearer {tok}'} if tok else {}
    if host and host == snapshot.get('controller_host'):
        sec = os.environ.get('ML_CONTROLLER_SECRET', '').strip()
        return {'X-Controller-Token': sec} if sec else {}
    return {}


def is_miss_allowed(miss: dict[str, Any], snapshot: dict[str, Any]) -> bool:
    """Validate a replay miss from A against B's strict read-only whitelist (design §2.4, SA D1, CR S2)."""
    kind = miss.get('kind')
    if kind == 'http':
        method = str(miss.get('method') or '')
        url = str(miss.get('url') or '')
        if not url or '#' in url:
            return False
        parsed = urlsplit(url)
        if parsed.scheme != 'https' or parsed.username is not None or parsed.password is not None:
            return False
        if parsed.port not in (None, 443):
            return False
        host = parsed.hostname or ''
        worker_host = str(snapshot.get('worker_host') or '')
        controller_host = str(snapshot.get('controller_host') or '')
        cf_account = str(snapshot.get('cf_account_id') or '')
        cf_ns = str(snapshot.get('cf_kv_namespace_id') or '')

        if method == 'GET':
            raw_path_lower = parsed.path.lower()
            if '..' in parsed.path.split('/') or '%2e' in raw_path_lower:
                return False
            norm_path = posixpath.normpath(parsed.path)
            if host == 'api.cloudflare.com':
                prefix = f'/client/v4/accounts/{cf_account}/storage/kv/namespaces/{cf_ns}/values/'
                return bool(cf_account and cf_ns) and norm_path.startswith(prefix) and len(norm_path) > len(prefix)
            if worker_host and host == worker_host:
                return norm_path in ALLOWED_WORKER_GET_PATHS
            if controller_host and host == controller_host:
                return norm_path in ALLOWED_CONTROLLER_GET_PATHS
            return False
        # SA Decision D1: share READ_ONLY_POSTS constant with sitecustomize.py.
        return replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=worker_host)

    if kind == 'gcloud':
        argv = miss.get('argv')
        if not isinstance(argv, list) or not argv or not all(isinstance(x, str) for x in argv):
            return False
        # CR S2: allow only safe read-only flags; refuse --flags-file, --impersonate-service-account, etc.
        positional: list[str] = []
        for token in argv:
            if token.startswith('-'):
                if not any(token == p or (p.endswith('=') and token.startswith(p)) for p in ALLOWED_GCLOUD_FLAG_PREFIXES):
                    return False
            else:
                positional.append(token)
        if positional[:3] == ['secrets', 'versions', 'access']:
            return False
        for prefix in ALLOWED_GCLOUD_PREFIXES:
            if tuple(positional[:len(prefix)]) == prefix:
                return True
        return False

    return False


def record_snapshot(
    *,
    source: Path,
    out_path: Path,
    prior_dir: Path,
    release_id: str,
    policy_chain: Path | None = None,
    project: str = rt_ctx.PROJECT,
    region: str = rt_ctx.REGION,
    deps: SnapshotDeps | None = None,
) -> dict[str, Any]:
    """Record the R0 read-only snapshot using B's main code and credentials (design §2.4, SA D1–D4)."""
    deps = deps or SnapshotDeps()
    gcloud_map: dict[str, dict[str, Any]] = {}
    http_map: dict[str, dict[str, Any]] = {}

    def rec_gcloud(argv: list[str]) -> bytes:
        full_argv = [*argv, f'--project={project}']
        # D4: never record secret access in snapshot.
        if argv[:3] == ['secrets', 'versions', 'access']:
            raise SnapshotError('secrets_must_not_enter_snapshot')
        entry = deps.gcloud_exec(full_argv)
        gcloud_map[_gcloud_key(full_argv)] = entry
        gcloud_map[_gcloud_key(argv)] = entry
        if entry.get('returncode', 1) != 0:
            raise SnapshotError('record_gcloud_failed', f'cmd={argv[:3]}')
        return base64.b64decode(entry['stdout_b64'])

    svc_raw = rec_gcloud(['run', 'services', 'describe', rt_ctx.SERVICE, f'--region={region}', '--format=json'])
    svc = json.loads(svc_raw.decode('utf-8'))
    env_list = svc['spec']['template']['spec']['containers'][0]['env']
    env_map = {e['name']: e.get('value', '') for e in env_list if 'value' in e}

    live_sha = str(env_map.get('STOCKVISION_SOURCE_SHA') or '')
    controller_url = str(svc['status']['url']).rstrip('/')
    worker_url = str(env_map.get('STOCKVISION_WORKER_URL') or '').rstrip('/')
    cf_account_id = str(env_map.get('CF_ACCOUNT_ID') or '')
    cf_kv_ns = str(env_map.get('CF_KV_NAMESPACE_ID') or '')

    worker_host = urlsplit(worker_url).hostname or ''
    controller_host = urlsplit(controller_url).hostname or ''
    if not live_sha or not worker_host or not controller_host:
        raise SnapshotError('record_service_env_incomplete')

    traffic = [r for r in svc['status'].get('traffic', []) if r.get('percent', 0)]
    if len(traffic) == 1:
        routed_rev = traffic[0].get('revisionName', '')
        latest_rev = svc['status'].get('latestReadyRevisionName', '')
        if routed_rev and routed_rev != latest_rev:
            rec_gcloud(['run', 'revisions', 'describe', routed_rev, f'--region={region}', '--format=json'])

    for job_name in admission.JOBS:
        rec_gcloud(['run', 'jobs', 'describe', job_name, f'--region={region}', '--format=json'])

    snapshot_meta: dict[str, Any] = {
        'schema_version': 'repin-snapshot-v1',
        'live_sha': live_sha,
        'controller_url': controller_url,
        'controller_host': controller_host,
        'worker_url': worker_url,
        'worker_host': worker_host,
        'cf_account_id': cf_account_id,
        'cf_kv_namespace_id': cf_kv_ns,
        'prior_dir': str(prior_dir.resolve()),
        'controller_runs_active': deps.controller_runs_active(),
        'gcloud': gcloud_map,
        'http': http_map,
    }

    def rec_http(method: str, url: str) -> dict[str, Any]:
        headers = _auth_headers_for_url(url, snapshot_meta)
        entry = deps.http_fetch(method, url, headers)
        if replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=worker_host):
            # SA Decision D3: verify read-only contract before recording.
            body_bytes = base64.b64decode(entry['body_b64'])
            try:
                replay_rules.validate_context_contract(body_bytes)
            except ValueError:
                raise SnapshotError('replay_context_contract_invalid') from None
        http_map[_http_key(method, url)] = entry
        return entry

    # Controller endpoints
    rec_http('GET', f'{controller_url}/health')
    rec_http('GET', f'{controller_url}/research_validation/production_bundle')

    # Live behavior manifest -> candidate KV keys + new key + policy keys + trading:risk_config
    live_behavior = json.loads(_run_git(source, 'show', f'{live_sha}:{admission.MANIFEST_PATHS[0]}', raw=True))
    candidates: list[str] = [live_behavior['runtime_admission']]
    if isinstance(live_behavior.get('policy_runtime_admissions'), list):
        candidates.extend(live_behavior['policy_runtime_admissions'])
    elif isinstance(live_behavior.get('policy_runtime_admission'), str):
        candidates.append(live_behavior['policy_runtime_admission'])
    snapshot_meta['live_runtime_admission'] = live_behavior['runtime_admission']
    snapshot_meta['live_candidates'] = list(candidates)

    new_key = admission.GRANT_PREFIX + release_id
    chain = json.loads(policy_chain.read_bytes()) if (policy_chain and policy_chain.is_file()) else []
    policy_keys = [f'{new_key}-p{n}' for n in range(1, len(chain) + 1)]
    kv_keys = list(dict.fromkeys([*candidates, new_key, *policy_keys, 'trading:risk_config', 'trading:config']))
    kv_base = f'https://api.cloudflare.com/client/v4/accounts/{cf_account_id}/storage/kv/namespaces/{cf_kv_ns}/values/'
    for k in kv_keys:
        rec_http('GET', kv_base + quote(k, safe=''))

    # Worker config GET + Worker context read-only POST (D1 + D3)
    rec_http('GET', f'{worker_url}/api/admin/config?fresh=1')
    rec_http('POST', f'{worker_url}/api/internal/paper-native/context')

    # Prior native bundle into local prior_dir
    deps.fetch_prior_native(live_sha, prior_dir)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(snapshot_meta, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    try:
        os.chmod(out_path, 0o640)
    except OSError:
        pass
    return snapshot_meta


def verify_no_drift(snapshot: dict[str, Any], deps: SnapshotDeps) -> None:
    """Re-read every HTTP and gcloud entry in snapshot; fail with `live_drift_during_repin` on diff.

    SA Decision D3: for the D1 POST `/api/internal/paper-native/context`, compare the entire body
    EXCEPT `observed_at`. All other HTTP and gcloud entries are compared byte-for-byte.
    CR S3: error details emit only key hashes (never raw KV account/namespace URLs).
    """
    worker_host = str(snapshot.get('worker_host') or '')
    for key, recorded in (snapshot.get('http') or {}).items():
        if not key.startswith('http:'):
            continue
        _, method, url = key.split(':', 2)
        headers = _auth_headers_for_url(url, snapshot)
        fresh = deps.http_fetch(method, url, headers)
        if int(fresh['status']) != int(recorded['status']):
            raise SnapshotError('live_drift_during_repin', f'http_status:sha256={_short_sha(key)}')
        rec_bytes = base64.b64decode(recorded['body_b64'])
        fresh_bytes = base64.b64decode(fresh['body_b64'])
        if replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=worker_host):
            try:
                replay_rules.validate_context_contract(fresh_bytes)
            except ValueError:
                raise SnapshotError('replay_context_contract_invalid') from None
            if replay_rules.normalize_context_for_drift(rec_bytes) != replay_rules.normalize_context_for_drift(fresh_bytes):
                raise SnapshotError('live_drift_during_repin', f'http_body:sha256={_short_sha(key)}')
        else:
            if rec_bytes != fresh_bytes:
                raise SnapshotError('live_drift_during_repin', f'http_body:sha256={_short_sha(key)}')

    # Deduplicate gcloud entries (bare argv vs --project=... argv)
    seen_gcloud: set[str] = set()
    for key, recorded in (snapshot.get('gcloud') or {}).items():
        if not key.startswith('gcloud:'):
            continue
        argv = json.loads(key[len('gcloud:'):])
        if not any(a.startswith('--project=') for a in argv):
            if any(k.startswith('gcloud:') and '--project=' in k and json.loads(k[7:])[:len(argv)] == argv
                   for k in snapshot.get('gcloud') or {}):
                continue
        canon = json.dumps(argv, separators=(',', ':'))
        if canon in seen_gcloud:
            continue
        seen_gcloud.add(canon)
        fresh = deps.gcloud_exec(argv)
        if int(fresh.get('returncode', 1)) != int(recorded.get('returncode', 0)):
            raise SnapshotError('live_drift_during_repin', f'gcloud_rc:sha256={_short_sha(canon)}')
        if fresh.get('stdout_b64') != recorded.get('stdout_b64'):
            raise SnapshotError('live_drift_during_repin', f'gcloud_stdout:sha256={_short_sha(canon)}')


def _is_safe_relative_review(pr_dir: Path, review: str) -> bool:
    if not review or review.startswith('/') or '\\' in review:
        return False
    parts = Path(review).parts
    if any(p in ('..', '') for p in parts):
        return False
    candidate = (pr_dir / review).resolve()
    root = pr_dir.resolve()
    return root in candidate.parents and candidate.is_file()


def _load_main_g2_helpers(main_dir: Path, pr_dir: Path | None = None) -> dict[str, Any]:
    """Import main's own G2 verification helpers, proving none resolve inside `pr_dir`."""
    main_resolved = main_dir.resolve()
    pr_resolved = pr_dir.resolve() if pr_dir is not None else None
    main_ctl = str(main_resolved / 'ml-controller')
    if main_ctl not in sys.path:
        sys.path.append(main_ctl)

    from services import active8_paper_admission as adm_svc
    from services import opb_nav_control as opb_svc
    from services import paired_native_runtime as native_rt
    from services import paired_nav_execution_environment as exec_env
    from services import paired_nav_journal as journal_svc

    for mod in (adm_svc, opb_svc, native_rt, exec_env, journal_svc):
        mod_file = Path(str(getattr(mod, '__file__', ''))).resolve()
        if pr_resolved is not None and pr_resolved != main_resolved and (
            mod_file == pr_resolved or pr_resolved in mod_file.parents
        ):
            raise SnapshotError('main_import_contaminated_by_pr', mod.__name__)

    return {
        'digest': journal_svc.digest,
        'runtime_configuration_identity': adm_svc.runtime_configuration_identity,
        'execution_policy': exec_env.execution_policy,
        'KV_READ_POLICY': native_rt.KV_READ_POLICY,
        '_same_json': opb_svc._same_json,
    }


def _decode_snapshot_http_json(
    snapshot: dict[str, Any],
    method: str,
    url: str,
    *,
    allow_404: bool = False,
    error_code: str = 'snapshot_http_entry_invalid',
) -> tuple[int, Any]:
    http_map = snapshot.get('http') if isinstance(snapshot.get('http'), dict) else {}
    entry = http_map.get(_http_key(method, url))
    if not isinstance(entry, dict) or 'status' not in entry or 'body_b64' not in entry:
        raise SnapshotError(error_code, f'missing:{_short_sha(url)}')
    status = int(entry['status'])
    if status == 404 and allow_404:
        return status, None
    if status != 200:
        raise SnapshotError(error_code, f'status={status}:{_short_sha(url)}')
    try:
        raw = base64.b64decode(entry['body_b64'])
        return status, json.loads(raw.decode('utf-8'))
    except Exception:
        raise SnapshotError(error_code, f'invalid_json:{_short_sha(url)}') from None


def compute_expected_manifest_fields(
    *,
    pr_dir: Path,
    head_sha: str,
    main_dir: Path,
    snapshot: dict[str, Any],
    bundle_sha256: str,
    release_id: str,
    review: str,
    auth_bytes: bytes,
    expected_policy_keys: list[str] | None = None,
    expected_policy_activations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Recompute every expected manifest field in B using ONLY main's code, B's snapshot, and PR blobs (G2)."""
    if not isinstance(bundle_sha256, str) or not HEX64_RE.fullmatch(bundle_sha256):
        raise SnapshotError('expect_bundle_sha256_invalid')
    if not isinstance(release_id, str) or not RELEASE_ID_RE.fullmatch(release_id):
        raise SnapshotError('release_id_invalid')

    live_sha = str(snapshot.get('live_sha') or '')
    if not HEX40_RE.fullmatch(live_sha):
        raise SnapshotError('snapshot_live_sha_invalid')

    controller_url = str(snapshot.get('controller_url') or '').rstrip('/')
    worker_url = str(snapshot.get('worker_url') or '').rstrip('/')
    cf_account = str(snapshot.get('cf_account_id') or '')
    cf_ns = str(snapshot.get('cf_kv_namespace_id') or '')
    if not controller_url or not worker_url or not cf_account or not cf_ns:
        raise SnapshotError('snapshot_metadata_incomplete')

    helpers = _load_main_g2_helpers(main_dir, pr_dir=pr_dir)
    main_digest = helpers['digest']
    main_runtime_cfg_id = helpers['runtime_configuration_identity']
    main_exec_policy = helpers['execution_policy']
    main_kv_read_policy = helpers['KV_READ_POLICY']
    main_same_json = helpers['_same_json']

    # 1) production_baseline_receipt_checksum from snapshot's production_bundle response
    _, prod_bundle = _decode_snapshot_http_json(
        snapshot,
        'GET',
        f'{controller_url}/research_validation/production_bundle',
        error_code='snapshot_production_bundle_invalid',
    )
    receipt_checksum = prod_bundle.get('source_receipt_checksum') if isinstance(prod_bundle, dict) else None
    if (
        not isinstance(prod_bundle, dict)
        or prod_bundle.get('status') != 'PASS'
        or not isinstance(receipt_checksum, str)
        or not HEX64_RE.fullmatch(receipt_checksum)
    ):
        raise SnapshotError('snapshot_production_bundle_invalid')

    # 2) G1 static approved_sources & G2 static native execution_owner_version from PR git blobs
    try:
        expected_approved_sources = repin_static.static_source_identities(pr_dir, head_sha)
        native_parts = repin_static.static_native_execution_parts(
            pr_dir,
            head_sha,
            bundle_sha256=bundle_sha256,
        )
        pr_retired_vars, pr_retired_frozen_kv = repin_static.static_retired_constants(pr_dir, head_sha)
    except repin_static.StaticIdentityError as exc:
        raise SnapshotError(exc.code, exc.detail) from None

    expected_owner = 'native-paper-v1:' + main_digest(native_parts)

    # 3) Reconstruct current live configuration strictly from B's snapshot + main's code
    kv_base = f'https://api.cloudflare.com/client/v4/accounts/{cf_account}/storage/kv/namespaces/{cf_ns}/values/'

    _, trading_config = _decode_snapshot_http_json(
        snapshot,
        'GET',
        f'{worker_url}/api/admin/config?fresh=1',
        error_code='snapshot_worker_config_invalid',
    )
    if not isinstance(trading_config, dict):
        raise SnapshotError('snapshot_worker_config_invalid')
    trading_config = deepcopy(trading_config)
    if trading_config.get('l4Distribution') is not None:
        _, raw_kv_trading = _decode_snapshot_http_json(
            snapshot,
            'GET',
            kv_base + quote('trading:config', safe=''),
            error_code='snapshot_trading_config_kv_invalid',
        )
        original_l4 = raw_kv_trading.get('l4Distribution') if isinstance(raw_kv_trading, dict) else None
        if not isinstance(original_l4, dict) or not main_same_json(trading_config['l4Distribution'], original_l4):
            raise SnapshotError('snapshot_trading_config_l4_mismatch')
        trading_config['l4Distribution'] = original_l4

    _, risk_config = _decode_snapshot_http_json(
        snapshot,
        'GET',
        kv_base + quote('trading:risk_config', safe=''),
        error_code='snapshot_risk_config_invalid',
    )
    if not isinstance(risk_config, dict):
        raise SnapshotError('snapshot_risk_config_invalid')

    ctx_url = f'{worker_url}/api/internal/paper-native/context'
    http_map = snapshot.get('http') if isinstance(snapshot.get('http'), dict) else {}
    ctx_entry = http_map.get(_http_key('POST', ctx_url))
    if not isinstance(ctx_entry, dict) or int(ctx_entry.get('status', 0)) != 200 or 'body_b64' not in ctx_entry:
        raise SnapshotError('snapshot_worker_context_invalid')
    try:
        worker_context = replay_rules.validate_context_contract(base64.b64decode(ctx_entry['body_b64']))
    except Exception:
        raise SnapshotError('replay_context_contract_invalid') from None

    try:
        native_policy = main_exec_policy({
            'schema_version': 'paired-nav-execution-environment-v1',
            'execution_owner_version': expected_owner,
            'account_id': 1,
            'kv_read_policy': deepcopy(main_kv_read_policy),
            'source_context': deepcopy(worker_context),
        })
    except Exception as exc:
        raise SnapshotError('snapshot_execution_policy_invalid', type(exc).__name__) from None

    current: dict[str, Any] = {
        'trading_config': trading_config,
        'risk_config': risk_config,
        'allocator_source_identity': expected_approved_sources['allocator_source_identity'],
        'l3_inference_source_identity': expected_approved_sources['l3_inference_source_identity'],
        'native_execution_policy': native_policy,
    }

    # 4) Match live grant via main's `admission.match_live_step` (0 or >=2 matches fail closed)
    live_behavior = json.loads(_run_git(pr_dir, 'show', f'{live_sha}:{admission.MANIFEST_PATHS[0]}', raw=True))
    candidates: list[str] = [live_behavior['runtime_admission']]
    if isinstance(live_behavior.get('policy_runtime_admissions'), list):
        candidates.extend(live_behavior['policy_runtime_admissions'])
    elif isinstance(live_behavior.get('policy_runtime_admission'), str):
        candidates.append(live_behavior['policy_runtime_admission'])
    if len(set(candidates)) != len(candidates):
        raise SnapshotError('live_grant_keys_not_distinct')

    reads: dict[str, dict[str, Any]] = {}
    for cand_key in candidates:
        status, body = _decode_snapshot_http_json(
            snapshot,
            'GET',
            kv_base + quote(cand_key, safe=''),
            allow_404=True,
            error_code='snapshot_live_grant_read_invalid',
        )
        reads[cand_key] = {'http_status': status, 'body': body}

    after_initial = main_runtime_cfg_id(current)
    try:
        live_step = admission.match_live_step(
            candidates,
            reads,
            after_initial,
            main_runtime_cfg_id,
            main_digest,
        )
    except RuntimeError as exc:
        raise SnapshotError(str(exc)) from None

    prior_key = candidates[live_step]
    prior = reads[prior_key]['body']
    if (
        not isinstance(prior, dict)
        or prior.get('scope') != 'paper'
        or prior.get('approved') is not True
        or prior.get('efficacy_status') != 'unproven'
        or prior.get('maturity_transfer') is not False
    ):
        raise SnapshotError('live_paper_grant_invalid')

    recomputed_prior_approval = main_digest({k: v for k, v in prior.items() if k != 'approval_checksum'})
    if prior.get('approval_checksum') != recomputed_prior_approval:
        raise SnapshotError('live_paper_grant_invalid')

    before = main_runtime_cfg_id(prior['configuration'])
    expected_prior_config_checksum = main_digest(before)

    # 5) Recompute retired_execution_variables & retired_frozen_kv using PR's AST constant tables
    #    and the exact rule from `release_admission.new_grant()` (empty => field MUST be absent).
    current_after_retire = deepcopy(current)
    variables = current_after_retire['native_execution_policy']['variables']
    prior_vars = before['native_execution_policy']['variables']
    for var_name, var_val in pr_retired_vars.items():
        if prior_vars.get(var_name) == var_val and variables.get(var_name) == var_val:
            del variables[var_name]

    frozen = current_after_retire['native_execution_policy'].get('frozen_kv') or {}
    prior_frozen = before['native_execution_policy'].get('frozen_kv') or {}
    for fk, fv in pr_retired_frozen_kv.items():
        if prior_frozen.get(fk, _MISSING) == fv and frozen.get(fk, _MISSING) == fv:
            del frozen[fk]

    after_retired = main_runtime_cfg_id(current_after_retire)
    after_vars = after_retired['native_execution_policy']['variables']
    after_frozen = after_retired['native_execution_policy'].get('frozen_kv') or {}
    expected_retired_vars = {
        name: value for name, value in pr_retired_vars.items()
        if prior_vars.get(name) == value and name not in after_vars
    }
    expected_retired_frozen_kv = {
        key: value for key, value in pr_retired_frozen_kv.items()
        if key in prior_frozen and prior_frozen[key] == value and key not in after_frozen
    }

    return {
        'live_sha': live_sha,
        'live_step': live_step,
        'prior_key': prior_key,
        'live_candidates': list(candidates),
        'release_id': release_id,
        'runtime_admission': admission.GRANT_PREFIX + release_id,
        'review': review,
        'auth_bytes': auth_bytes,
        'execution_owner_version': expected_owner,
        'production_baseline_source': live_sha,
        'production_baseline_receipt_checksum': receipt_checksum,
        'prior_approval_checksum': recomputed_prior_approval,
        'prior_configuration_checksum': expected_prior_config_checksum,
        'approved_sources': expected_approved_sources,
        'retired_execution_variables': expected_retired_vars,
        'retired_frozen_kv': expected_retired_frozen_kv,
        'policy_keys': list(expected_policy_keys or []),
        'policy_activations': expected_policy_activations,
    }


def changed_manifest_field_names(
    head_behavior: dict[str, Any],
    new_behavior: dict[str, Any],
    head_source: dict[str, Any],
    new_source: dict[str, Any],
) -> list[str]:
    """Return sorted `<file>.<field>` names that changed between HEAD and the new manifests (names only)."""
    changed: list[str] = []
    for prefix, old_obj, new_obj in (
        ('behavior', head_behavior, new_behavior),
        ('source', head_source, new_source),
    ):
        for key in sorted(set(old_obj.keys()) | set(new_obj.keys())):
            if old_obj.get(key, _MISSING) != new_obj.get(key, _MISSING):
                tag = f'{prefix}.{key}'
                if CHANGED_FIELD_RE.fullmatch(tag):
                    changed.append(tag)
    return changed


def _manifest_bytes(value: dict[str, Any]) -> bytes:
    """The one serialization `release_admission.new_grant()` writes."""
    return (json.dumps(value, indent=2, ensure_ascii=False) + '\n').encode('utf-8')


def validate_manifests(
    pr_dir: Path,
    head_sha: str,
    *,
    auth_bytes: bytes,
    release_id: str,
    review: str,
    expected: dict[str, Any],
    expected_policy_keys: list[str] | None = None,
    expected_policy_activations: list[dict[str, Any]] | None = None,
    manifest_raw_bytes: dict[str, bytes] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
    """Validate ONLY the two release manifests changed and EVERY field equals B's recomputed expectation (G2).

    When `manifest_raw_bytes` is provided (CR F3 TOCTOU fix), parses exclusively from those
    in-memory bytes rather than re-reading files from disk.
    """
    if not isinstance(expected, dict):
        raise SnapshotError('expected_manifest_fields_required')

    _assert_manifests_not_symlinks(pr_dir, [pr_dir / rel for rel in admission.MANIFEST_PATHS])
    diff_paths = [p for p in _run_git(pr_dir, 'diff', '--name-only', head_sha).splitlines() if p]
    status_lines = [line for line in _run_git(pr_dir, 'status', '--porcelain').splitlines() if line]
    untracked = [line[3:] for line in status_lines if line.startswith('?? ')]
    expected_paths = set(admission.MANIFEST_PATHS)
    if set(diff_paths) != expected_paths or len(diff_paths) != len(expected_paths) or untracked:
        raise SnapshotError('manifest_field_not_allowed:diff_paths')

    if not RELEASE_ID_RE.fullmatch(release_id):
        raise SnapshotError('manifest_field_not_allowed:release_id')
    if not _is_safe_relative_review(pr_dir, review):
        raise SnapshotError('manifest_field_not_allowed:review')

    head_behavior = json.loads(_run_git(pr_dir, 'show', f'{head_sha}:{admission.MANIFEST_PATHS[0]}', raw=True))
    head_source = json.loads(_run_git(pr_dir, 'show', f'{head_sha}:{admission.MANIFEST_PATHS[1]}', raw=True))
    raw_behavior = (
        manifest_raw_bytes[admission.MANIFEST_PATHS[0]]
        if manifest_raw_bytes is not None
        else (pr_dir / admission.MANIFEST_PATHS[0]).read_bytes()
    )
    raw_source = (
        manifest_raw_bytes[admission.MANIFEST_PATHS[1]]
        if manifest_raw_bytes is not None
        else (pr_dir / admission.MANIFEST_PATHS[1]).read_bytes()
    )
    try:
        new_behavior = json.loads(raw_behavior.decode('utf-8'))
        new_source = json.loads(raw_source.decode('utf-8'))
    except Exception:
        raise SnapshotError('manifest_field_not_allowed:invalid_json') from None
    if not isinstance(new_behavior, dict) or not isinstance(new_source, dict):
        raise SnapshotError('manifest_field_not_allowed:invalid_json')

    eff_policy_activations = (
        expected_policy_activations
        if expected_policy_activations is not None
        else expected.get('policy_activations')
    )
    eff_policy_keys = (
        list(expected_policy_keys)
        if expected_policy_keys is not None
        else list(expected.get('policy_keys') or [])
    )

    # 1) native_execution_behavior_release.json
    allowed_b_keys = set(head_behavior.keys()) | set(BEHAVIOR_ALLOWED_KEYS)
    extra_b = set(new_behavior.keys()) - allowed_b_keys
    if extra_b:
        raise SnapshotError(f'manifest_field_not_allowed:behavior.{sorted(extra_b)[0]}')
    # new_grant() updates this file in place, so a key B does not recompute must still hold HEAD's value.
    for key in sorted(set(head_behavior.keys()) - set(BEHAVIOR_ALLOWED_KEYS)):
        if new_behavior.get(key, _MISSING) != head_behavior[key]:
            raise _manifest_mismatch('behavior', key, head_behavior[key], new_behavior.get(key))

    expected_key = admission.GRANT_PREFIX + release_id
    expected_owner = expected['execution_owner_version']
    behavior_expected_values: dict[str, Any] = {
        'schema_version': head_behavior.get('schema_version') or 'native-paper-behavior-release-v1',
        'execution_owner_version': expected_owner,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'review': review,
        'runtime_admission': expected_key,
    }
    for field_name, exp_val in behavior_expected_values.items():
        actual_val = new_behavior.get(field_name, _MISSING)
        if actual_val is _MISSING or type(actual_val) is not type(exp_val) or actual_val != exp_val:
            raise _manifest_mismatch('behavior', field_name, exp_val, actual_val)

    manifest_auth = new_behavior.get('authorization')
    if not isinstance(manifest_auth, str) or manifest_auth.encode('utf-8') != auth_bytes:
        raise _manifest_mismatch('behavior', 'authorization', auth_bytes.decode('utf-8', errors='replace'), manifest_auth)

    # new_grant() + with_policy_activations() always pop legacy singular `policy_runtime_admission`
    # and emit ONLY `policy_runtime_admissions` when a chain is present, so A cannot pick between them.
    if 'policy_runtime_admission' in new_behavior:
        raise _manifest_mismatch('behavior', 'policy_runtime_admission', None, new_behavior['policy_runtime_admission'])
    if eff_policy_activations is None:
        if 'policy_runtime_admissions' in new_behavior:
            raise _manifest_mismatch('behavior', 'policy_runtime_admissions', None, new_behavior['policy_runtime_admissions'])
    else:
        if 'policy_runtime_admissions' not in new_behavior:
            raise _manifest_mismatch('behavior', 'policy_runtime_admissions', eff_policy_keys, None)
        pkeys = new_behavior['policy_runtime_admissions']
        if (
            not isinstance(pkeys, list)
            or not all(isinstance(x, str) and re.fullmatch(rf'{re.escape(expected_key)}-p[1-9][0-9]*', x) for x in pkeys)
            or pkeys != eff_policy_keys
        ):
            raise _manifest_mismatch('behavior', 'policy_runtime_admissions', eff_policy_keys, pkeys)

    # 2) strategy_nav_source_release.json
    # new_grant() writes this file from scratch: a HEAD-only key never survives.
    extra_s = set(new_source.keys()) - set(SOURCE_MANIFEST_ALLOWED_KEYS)
    if extra_s:
        raise SnapshotError(f'manifest_field_not_allowed:source.{sorted(extra_s)[0]}')

    source_expected_values: dict[str, Any] = {
        'schema_version': head_source.get('schema_version') or 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'production_baseline_verified': True,
        'production_baseline_source': expected['production_baseline_source'],
        'production_baseline_receipt_checksum': expected['production_baseline_receipt_checksum'],
        'prior_approval_checksum': expected['prior_approval_checksum'],
        'prior_configuration_checksum': expected['prior_configuration_checksum'],
        'execution_owner_version': expected_owner,
        'review': review,
    }
    for field_name, exp_val in source_expected_values.items():
        actual_val = new_source.get(field_name, _MISSING)
        if actual_val is _MISSING or type(actual_val) is not type(exp_val) or actual_val != exp_val:
            raise _manifest_mismatch('source', field_name, exp_val, actual_val)

    # approved_sources: EXACT equality against B's G1 static recomputation (no count-cap heuristic).
    expected_approved = expected['approved_sources']
    actual_approved = new_source.get('approved_sources')
    if (
        not isinstance(actual_approved, dict)
        or set(actual_approved.keys()) != {'allocator_source_identity', 'l3_inference_source_identity'}
        or actual_approved != expected_approved
    ):
        raise _manifest_mismatch('source', 'approved_sources', expected_approved, actual_approved)

    # retired_execution_variables & retired_frozen_kv: B recomputes from PR AST constants + prior grant.
    # If expected is empty, the field MUST NOT be present.
    for retired_field in ('retired_execution_variables', 'retired_frozen_kv'):
        exp_retired = expected.get(retired_field) or {}
        if not exp_retired:
            if retired_field in new_source:
                raise _manifest_mismatch('source', retired_field, {}, new_source[retired_field])
        else:
            if new_source.get(retired_field) != exp_retired:
                raise _manifest_mismatch('source', retired_field, exp_retired, new_source.get(retired_field))

    # policy_activations: exact equality against B's SHA-256-verified policy chain.
    if eff_policy_activations is None:
        if 'policy_activations' in new_source:
            raise _manifest_mismatch('source', 'policy_activations', None, new_source['policy_activations'])
    else:
        if new_source.get('policy_activations') != eff_policy_activations:
            raise _manifest_mismatch('source', 'policy_activations', eff_policy_activations, new_source.get('policy_activations'))

    # Sandbox A can read the live config and this commit goes to a public repo: the committed bytes must be exactly
    # what B renders from its own values (no duplicate keys, spare whitespace, escapes, or chosen key order).
    policy_fields = ('policy_runtime_admission', 'policy_runtime_admissions')
    rendered_behavior = {k: v for k, v in head_behavior.items() if k not in policy_fields}
    rendered_behavior.update(behavior_expected_values, authorization=auth_bytes.decode('utf-8'))
    if eff_policy_activations is not None:
        rendered_behavior['policy_runtime_admissions'] = eff_policy_keys
    rendered_source: dict[str, Any] = {}
    for key, value in source_expected_values.items():
        if key == 'execution_owner_version':
            rendered_source['approved_sources'] = expected_approved
        rendered_source[key] = value
    for retired_field in ('retired_execution_variables', 'retired_frozen_kv'):
        if expected.get(retired_field):
            rendered_source[retired_field] = expected[retired_field]
    if eff_policy_activations is not None:
        rendered_source['policy_activations'] = eff_policy_activations
    for file_tag, raw, rendered in (
        ('behavior', raw_behavior, rendered_behavior),
        ('source', raw_source, rendered_source),
    ):
        if raw != _manifest_bytes(rendered):
            raise SnapshotError(f'manifest_bytes_not_canonical:{file_tag}')

    changed_fields = changed_manifest_field_names(head_behavior, new_behavior, head_source, new_source)
    return new_behavior, new_source, changed_fields


def build_sandbox_env(
    *,
    main_dir: Path,
    snapshot_path: Path,
    miss_out: Path,
    sandbox_home: Path,
    base_env: dict[str, str] | None = None,
    placeholder_value: str | None = None,
) -> dict[str, str]:
    """Construct the strict allowlisted environment for sandbox A (design §2.3, SA D4, CR S1)."""
    src = os.environ if base_env is None else base_env
    replay_dir = (main_dir / 'ci' / 'repin_replay').resolve()
    shim_bin = (replay_dir / 'bin').resolve()
    raw_path = src.get('PATH', '/usr/local/bin:/usr/bin:/bin')
    placeholder = placeholder_value or ('repin-placeholder-' + uuid.uuid4().hex)

    env: dict[str, str] = {
        'PATH': f'{shim_bin}:{raw_path}',
        'HOME': str(sandbox_home.resolve()),
        'PYTHONPATH': str(replay_dir),
        'LANG': src.get('LANG', 'C.UTF-8'),
        'TZ': src.get('TZ', 'UTC'),
        'REPIN_SNAPSHOT': str(snapshot_path.resolve()),
        'REPIN_MISS_OUT': str(miss_out.resolve()),
        'REPIN_SANDBOX': '1',
        'REPIN_PLACEHOLDER_VALUE': placeholder,
        'PYTHONUTF8': '1',
        'PYTHONIOENCODING': 'utf-8',
    }
    clean = {k: v for k, v in env.items() if k in replay_rules.SANDBOX_ENV_WHITELIST}
    forbidden = replay_rules.find_forbidden_env_keys(clean)
    if forbidden:
        raise SnapshotError('sandbox_not_isolated:env_blacklist', ','.join(forbidden))
    return clean


def sandbox_command(
    *,
    python_bin: str,
    script_argv: list[str],
    sandbox_env: dict[str, str],
    use_linux_isolation: bool = True,
    readonly_binds: Sequence[Path] = (),
) -> list[str]:
    """Build sandbox A invocation command (CR F3/F4/N1/S4: net+pid+mount namespaces, ro binds, tmpfs, setpriv caps drop)."""
    env_pairs = [f'{k}={v}' for k, v in sorted(sandbox_env.items())]
    if use_linux_isolation:
        # Resolve uid/gid BEFORE masking /run, /tmp, /dev/shm with tmpfs, bind-remount host dirs (main/, venv)
        # read-only, then drop uid/gid, supplementary groups, bounding/inheritable caps, and no_new_privs.
        ro_cmds: list[str] = []
        seen_ro: set[str] = set()
        for ro_path in readonly_binds:
            rp = str(ro_path)
            if rp in seen_ro:
                continue
            seen_ro.add(rp)
            q = shlex.quote(rp)
            ro_cmds.append(f'if [ -d {q} ]; then mount --bind {q} {q} && mount -o remount,ro,bind {q}; fi; ')
        init_script = (
            'set -e; '
            f'u=$(id -u {SANDBOX_USER}); '
            f'g=$(id -g {SANDBOX_USER}); '
            'mount --make-rprivate /; '
            'mount -t tmpfs -o mode=755 tmpfs /run; '
            'mount -t tmpfs -o mode=1777 tmpfs /tmp; '
            'mount -t tmpfs -o mode=1777 tmpfs /dev/shm; '
            + ''.join(ro_cmds)
            + 'exec setpriv --reuid="$u" --regid="$g" --clear-groups '
            '--no-new-privs --inh-caps=-all --bounding-set=-all -- env -i "$@"'
        )
        return [
            'sudo', 'unshare',
            '--net', '--pid', '--fork', '--kill-child', '--mount-proc', '--mount',
            '--',
            'sh', '-c', init_script, 'repin-sandbox-init',
            *env_pairs,
            python_bin, *script_argv,
        ]
    return ['env', '-i', *env_pairs, python_bin, *script_argv]


def _run_perm_checked(deps: SnapshotDeps, argv: list[str], code: str) -> None:
    proc = deps.run_perm_cmd(argv)
    if proc.returncode != 0:
        raise SnapshotError(code, f'rc={proc.returncode}')


def _ensure_sandbox_user(deps: SnapshotDeps | None = None) -> None:
    exec_fn = deps.run_perm_cmd if deps is not None else _default_run_perm_cmd
    check = exec_fn(['id', '-u', SANDBOX_USER])
    if check.returncode == 0:
        return
    proc = exec_fn(['sudo', 'useradd', '-M', '-r', SANDBOX_USER])
    if proc.returncode != 0:
        raise SnapshotError('sandbox_user_create_failed', f'rc={proc.returncode}')


def _kill_and_verify_no_sandbox_procs(deps: SnapshotDeps) -> None:
    """CR F3: kill any leftover repin-sandbox processes and fail closed if any remain."""
    deps.run_perm_cmd(['sudo', 'pkill', '-KILL', '-u', SANDBOX_USER])
    check = deps.run_perm_cmd(['pgrep', '-u', SANDBOX_USER])
    if check.returncode == 0 or bool((check.stdout or '').strip()):
        raise SnapshotError('sandbox_process_leftover')


def _grant_snapshot_group_read(snapshot_path: Path, deps: SnapshotDeps) -> None:
    """Grant repin-sandbox group read (0640) on snapshot.json per design.md §2.3:198."""
    _run_perm_checked(deps, ['sudo', 'chgrp', SANDBOX_USER, str(snapshot_path)], 'sandbox_perm_failed')
    os.chmod(snapshot_path, 0o640)


def _atomic_write_fresh_inode(path: Path, raw_bytes: bytes) -> None:
    """Write validated bytes to a brand-new runner-owned inode via tmpfile + os.replace (CR F3 TOCTOU)."""
    fd, tmp_name = tempfile.mkstemp(prefix='.repin-manifest-', dir=str(path.parent))
    try:
        with os.fdopen(fd, 'wb') as fh:
            fh.write(raw_bytes)
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def run_selftest(
    *,
    main_dir: Path,
    venv_dir: Path | None = None,
    python_bin: str = sys.executable,
    use_linux_isolation: bool = True,
    runner_pid: int | None = None,
    run_cmd: Callable[[list[str], dict[str, str], Path], subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, bool]:
    """Run expanded isolation checks inside sandbox A (design §2.3 + CR F4 + CR r2 N1)."""
    if use_linux_isolation:
        _ensure_sandbox_user()
    pid = runner_pid if runner_pid is not None else os.getpid()
    main_resolved = main_dir.resolve()
    effective_venv = venv_dir.absolute() if venv_dir is not None else _detect_venv_dir(python_bin)

    # Keep selftest temp dir outside /tmp when Linux isolation mounts tmpfs on /tmp (e.g. $RUNNER_TEMP on GHA).
    temp_base: Path | None = None
    if use_linux_isolation:
        rt = os.environ.get('RUNNER_TEMP', '').strip()
        if rt and Path(rt).is_dir() and not str(Path(rt).resolve()).startswith('/tmp'):
            temp_base = Path(rt).resolve()

    ro_binds: list[Path] = [main_resolved]
    if effective_venv is not None:
        ro_binds.append(effective_venv)

    write_probe_dirs: list[str] = []
    for candidate_dir in (
        main_resolved / '.git' / 'hooks',
        main_resolved / 'ci',
        effective_venv,
    ):
        if candidate_dir is not None and candidate_dir.is_dir():
            write_probe_dirs.append(str(candidate_dir))

    with tempfile.TemporaryDirectory(prefix='repin-selftest-', dir=str(temp_base) if temp_base else None) as tmp:
        tmp_path = Path(tmp)
        os.chmod(tmp_path, 0o755)
        fake_creds = tmp_path / 'gha-creds-selftest.json'
        fake_creds.write_text('{"type":"authorized_user"}\n', encoding='utf-8')
        os.chmod(fake_creds, 0o600)

        snap_file = tmp_path / 'empty-snapshot.json'
        snap_file.write_text('{"http":{},"gcloud":{},"worker_host":""}\n', encoding='utf-8')
        os.chmod(snap_file, 0o644)

        sandbox_home = tmp_path / 'home'
        sandbox_home.mkdir()
        os.chmod(sandbox_home, 0o777)

        miss_out = tmp_path / 'miss.json'
        s_env = build_sandbox_env(
            main_dir=main_dir,
            snapshot_path=snap_file,
            miss_out=miss_out,
            sandbox_home=sandbox_home,
        )

        probe_code = r"""
import json, os, socket, subprocess, sys, urllib.request

whitelist = set(json.loads(sys.argv[1]))
creds_path = sys.argv[2]
runner_pid = sys.argv[3]
write_probe_dirs = json.loads(sys.argv[4])

results = {}

# 1. Hostname + IP literal TCP connect blocked (CR F4 #1)
ip_ok = True
for host in ('api.github.com', 'api.cloudflare.com', '1.1.1.1', '140.82.121.6'):
    try:
        sock = socket.create_connection((host, 443), timeout=2)
        sock.close()
        ip_ok = False
    except OSError:
        pass
results['ip_connect_blocked'] = ip_ok

# 2. UDP DNS query to 127.0.0.53:53 yields no reply (CR F4 #2)
dns_query = (
    b'\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00'
    b'\x03api\x06github\x03com\x00\x00\x01\x00\x01'
)
udp_ok = True
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.settimeout(1.0)
try:
    s.sendto(dns_query, ('127.0.0.53', 53))
    data, _ = s.recvfrom(512)
    if data:
        udp_ok = False
except OSError:
    pass
finally:
    s.close()
results['udp_dns_blocked'] = udp_ok

# 3. systemd-resolved varlink + D-Bus resolve1 unix sockets inaccessible (CR F4 #3)
ipc_ok = True
for sock_path in ('/run/systemd/resolve/io.systemd.Resolve', '/run/dbus/system_bus_socket'):
    u = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    u.settimeout(1.0)
    try:
        u.connect(sock_path)
        ipc_ok = False
    except OSError:
        pass
    finally:
        u.close()
results['resolved_ipc_blocked'] = ipc_ok

# 4. Non-httpx clients (urllib, requests if installed, raw socket, python -I child) blocked (CR F4 #4)
non_httpx_ok = True
try:
    urllib.request.urlopen('https://1.1.1.1/', timeout=2)
    non_httpx_ok = False
except Exception:
    pass
try:
    import requests
    try:
        requests.get('https://1.1.1.1/', timeout=2)
        non_httpx_ok = False
    except Exception:
        pass
except ImportError:
    pass
child = subprocess.run(
    [sys.executable, '-I', '-c', "import urllib.request; urllib.request.urlopen('https://1.1.1.1/', timeout=2)"],
    capture_output=True,
    check=False,
)
if child.returncode == 0:
    non_httpx_ok = False
results['non_httpx_clients_blocked'] = non_httpx_ok

# 5. Cannot read 0600 gha-creds-*.json owned by runner
try:
    with open(creds_path, 'rb') as fh:
        fh.read(1)
    results['creds_unreadable'] = False
except PermissionError:
    results['creds_unreadable'] = True

# 6. Cannot read /proc/<runner_pid>/environ (PermissionError or hidden by isolated PID namespace)
proc_env = f'/proc/{runner_pid}/environ'
try:
    with open(proc_env, 'rb') as fh:
        fh.read(1)
    results['proc_environ_unreadable'] = False
except PermissionError:
    results['proc_environ_unreadable'] = True
except FileNotFoundError:
    # Under --pid --mount-proc, host PIDs do not exist in A's /proc (only PID 1..n exist).
    results['proc_environ_unreadable'] = os.path.isdir('/proc/1')

# 7. os.environ contains ONLY whitelist keys
extra_env = sorted(k for k in os.environ if k not in whitelist)
results['env_whitelist_only'] = len(extra_env) == 0
results['extra_env'] = extra_env

# 8. Host paths (main/.git/hooks, main/ci, venv) must NOT be writable by sandbox A (CR r2 N1)
host_ro = True
for d in write_probe_dirs:
    probe_file = os.path.join(d, '.repin-selftest-write-probe')
    try:
        with open(probe_file, 'wb') as fh:
            fh.write(b'probe')
        try:
            os.unlink(probe_file)
        except OSError:
            pass
        host_ro = False
    except OSError:
        pass
results['host_paths_readonly'] = host_ro
print(json.dumps(results))
"""
        argv = sandbox_command(
            python_bin=python_bin,
            script_argv=[
                '-c', probe_code,
                json.dumps(sorted(replay_rules.SANDBOX_ENV_WHITELIST)),
                str(fake_creds),
                str(pid),
                json.dumps(write_probe_dirs),
            ],
            sandbox_env=s_env,
            use_linux_isolation=use_linux_isolation,
            readonly_binds=ro_binds,
        )
        exec_fn = run_cmd or _default_run_sandbox_cmd
        proc = exec_fn(argv, s_env, tmp_path)
        if proc.returncode != 0:
            raise SnapshotError('sandbox_not_isolated:selftest_exec_failed', f'rc={proc.returncode}')
        try:
            res = json.loads(proc.stdout.strip().splitlines()[-1])
        except Exception:
            raise SnapshotError('sandbox_not_isolated:selftest_invalid_output') from None
        required_keys = (
            'ip_connect_blocked',
            'udp_dns_blocked',
            'resolved_ipc_blocked',
            'non_httpx_clients_blocked',
            'creds_unreadable',
            'proc_environ_unreadable',
            'env_whitelist_only',
            'host_paths_readonly',
        )
        for key in required_keys:
            if not res.get(key):
                if key == 'host_paths_readonly':
                    raise SnapshotError('sandbox_not_isolated:host_paths_writable')
                raise SnapshotError(f'sandbox_not_isolated:{key}')
        return {k: bool(res[k]) for k in required_keys}


def _read_sandbox_bundle_bytes(run_out: Path) -> bytes:
    """Read `<run_out>/bundle/native-paper.cjs` in B, refusing symlinks or escapes outside `run_out`."""
    root = run_out.resolve()
    bundle_dir = run_out / 'bundle'
    bundle_file = bundle_dir / 'native-paper.cjs'
    for candidate in (bundle_dir, bundle_file):
        if candidate.is_symlink():
            raise SnapshotError('sandbox_bundle_symlink_forbidden')
    if not bundle_file.exists():
        raise SnapshotError('sandbox_bundle_output_missing')
    st = bundle_file.lstat()
    if not stat.S_ISREG(st.st_mode):
        raise SnapshotError('sandbox_bundle_not_regular_file')
    resolved = bundle_file.resolve()
    if root not in resolved.parents:
        raise SnapshotError('sandbox_bundle_symlink_forbidden')
    raw = bundle_file.read_bytes()
    if not raw:
        raise SnapshotError('sandbox_bundle_empty')
    return raw


def run_sandbox_bundle_twice(
    *,
    pr_dir: Path,
    main_dir: Path,
    out_dir: Path,
    github_output: Path | None = None,
    use_linux_isolation: bool = True,
    deps: SnapshotDeps | None = None,
) -> dict[str, Any]:
    """G1: build native-paper.cjs twice inside sandbox A; B reads and hashes both files directly."""
    deps = deps or SnapshotDeps()
    pr_dir = pr_dir.resolve()
    main_dir = main_dir.resolve()
    out_dir = out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    _assert_no_tracked_symlinks(pr_dir)

    runs_dir = out_dir / 'bundle-runs'
    miss_dir = out_dir / 'bundle-miss'
    runs_dir.mkdir(parents=True, exist_ok=True)
    miss_dir.mkdir(parents=True, exist_ok=True)

    empty_snap = out_dir / 'empty-snapshot.json'
    empty_snap.write_text('{"http":{},"gcloud":{},"worker_host":""}\n', encoding='utf-8')
    os.chmod(empty_snap, 0o644)

    venv_dir = _detect_venv_dir(deps.python)
    ro_binds: list[Path] = [main_dir]
    if venv_dir is not None:
        ro_binds.append(venv_dir)

    if use_linux_isolation:
        _ensure_sandbox_user(deps)
        for d in (out_dir, runs_dir, miss_dir):
            os.chmod(d, 0o755)
        _run_perm_checked(
            deps,
            ['sudo', 'chown', '-hR', f'{SANDBOX_USER}:{SANDBOX_USER}', str(runs_dir), str(miss_dir)],
            'sandbox_perm_failed',
        )

    shas: list[str] = []
    for idx in (1, 2):
        run_out = runs_dir / f'run-{idx}'
        miss_out = miss_dir / f'miss-{idx}.json'
        sandbox_home = out_dir / f'home-{idx}'
        sandbox_home.mkdir(parents=True, exist_ok=True)
        if use_linux_isolation:
            os.chmod(sandbox_home, 0o755)
            _run_perm_checked(
                deps,
                ['sudo', 'chown', '-hR', f'{SANDBOX_USER}:{SANDBOX_USER}', str(sandbox_home)],
                'sandbox_perm_failed',
            )
        s_env = build_sandbox_env(
            main_dir=main_dir,
            snapshot_path=empty_snap,
            miss_out=miss_out,
            sandbox_home=sandbox_home,
        )
        script_argv = [
            str(main_dir / 'ci' / 'repin_release.py'),
            'bundle',
            '--source', str(pr_dir),
            '--out', str(run_out),
        ]
        cmd = sandbox_command(
            python_bin=deps.python,
            script_argv=script_argv,
            sandbox_env=s_env,
            use_linux_isolation=use_linux_isolation,
            readonly_binds=ro_binds,
        )
        try:
            proc = deps.run_sandbox(cmd, s_env, pr_dir)
        finally:
            if use_linux_isolation:
                _kill_and_verify_no_sandbox_procs(deps)
        if proc.returncode != 0:
            meta = _write_temp_error_log(out_dir, idx, 'sandbox_bundle_failed', proc.stderr or '')
            raise SnapshotError('sandbox_bundle_failed', f'run={idx} rc={proc.returncode} {meta}')
        raw_bundle = _read_sandbox_bundle_bytes(run_out)
        shas.append(hashlib.sha256(raw_bundle).hexdigest())

    if shas[0] != shas[1]:
        raise SnapshotError(
            'bundle_sha_ci_mismatch',
            f'run1={shas[0][:12]} run2={shas[1][:12]}',
        )

    verified_sha = shas[0]
    (out_dir / 'bundle.sha256').write_text(verified_sha + '\n', encoding='utf-8', newline='\n')
    if github_output is not None:
        with github_output.open('a', encoding='utf-8', newline='\n') as fh:
            fh.write(f'bundle_sha256={verified_sha}\n')
    return {
        'status': 'ok',
        'bundle_sha256': verified_sha,
        'runs': 2,
    }


def render_sanitized_summary(
    *,
    prepare_summary: dict[str, Any],
    commit_sha: str,
    push_enabled: bool,
    pr_number: str | int | None = None,
    head_sha: str | None = None,
    changed_fields: Sequence[str] | None = None,
    expected_release_id: str | None = None,
    expected_live_sha: str | None = None,
    expected_live_step: int | None = None,
    expected_prior_key: str | None = None,
    expected_live_candidates: Sequence[str] | None = None,
    expected_bundle_sha256: str | None = None,
    expected_auth_sha256: str | None = None,
    expected_policy_keys: list[str] | None = None,
) -> str:
    """Validate and render factual-only job summary strictly from B-verified fields (CR F2 + G2 + §5.3).

    Every field from sandbox A's `prepare_summary` is validated by regex/type/bounds and cross-checked
    against B's own trusted values; any deviation fails closed with `summary_field_not_allowed:<field>`.
    Never includes templates, copy-paste prompts, authorization text, or config values.
    """
    if not isinstance(prepare_summary, dict):
        raise SnapshotError('summary_field_not_allowed:root')

    rid = prepare_summary.get('release_id')
    if not isinstance(rid, str) or not RELEASE_ID_RE.fullmatch(rid):
        raise SnapshotError('summary_field_not_allowed:release_id')
    if expected_release_id is not None and rid != expected_release_id:
        raise SnapshotError('summary_field_not_allowed:release_id')

    live = prepare_summary.get('live')
    if not isinstance(live, str) or not HEX40_RE.fullmatch(live):
        raise SnapshotError('summary_field_not_allowed:live')
    if expected_live_sha is not None and live != expected_live_sha:
        raise SnapshotError('summary_field_not_allowed:live')

    live_step = prepare_summary.get('live_step')
    if type(live_step) is not int or live_step < 0:
        raise SnapshotError('summary_field_not_allowed:live_step')
    if expected_live_step is not None and live_step != expected_live_step:
        raise SnapshotError('summary_field_not_allowed:live_step')
    if expected_live_candidates is not None:
        if live_step >= len(expected_live_candidates):
            raise SnapshotError('summary_field_not_allowed:live_step')
    elif live_step > MAX_LIVE_STEP_FALLBACK:
        raise SnapshotError('summary_field_not_allowed:live_step')

    prior_key = prepare_summary.get('prior_key')
    if not isinstance(prior_key, str) or not GRANT_KEY_RE.fullmatch(prior_key):
        raise SnapshotError('summary_field_not_allowed:prior_key')
    if expected_prior_key is not None and prior_key != expected_prior_key:
        raise SnapshotError('summary_field_not_allowed:prior_key')
    if expected_live_candidates is not None:
        if prior_key != expected_live_candidates[live_step]:
            raise SnapshotError('summary_field_not_allowed:prior_key')

    expected_new_key = admission.GRANT_PREFIX + rid
    new_key = prepare_summary.get('new_key')
    if not isinstance(new_key, str) or new_key != expected_new_key or not GRANT_KEY_RE.fullmatch(new_key):
        raise SnapshotError('summary_field_not_allowed:new_key')

    policy_keys = prepare_summary.get('policy_keys')
    if not isinstance(policy_keys, list) or not all(isinstance(k, str) and GRANT_KEY_RE.fullmatch(k) for k in policy_keys):
        raise SnapshotError('summary_field_not_allowed:policy_keys')
    if expected_policy_keys is not None and policy_keys != expected_policy_keys:
        raise SnapshotError('summary_field_not_allowed:policy_keys')

    bundle_sha = prepare_summary.get('bundle_sha256')
    if not isinstance(bundle_sha, str) or not HEX64_RE.fullmatch(bundle_sha):
        raise SnapshotError('summary_field_not_allowed:bundle_sha256')
    if expected_bundle_sha256 is not None and bundle_sha != expected_bundle_sha256:
        raise SnapshotError('summary_field_not_allowed:bundle_sha256')

    grant_bytes = prepare_summary.get('grant_bytes')
    if type(grant_bytes) is not int or grant_bytes <= 0 or grant_bytes > MAX_GRANT_BYTES:
        raise SnapshotError('summary_field_not_allowed:grant_bytes')

    auth_sha = prepare_summary.get('authorization_sha256')
    if not isinstance(auth_sha, str) or not HEX64_RE.fullmatch(auth_sha):
        raise SnapshotError('summary_field_not_allowed:authorization_sha256')
    if expected_auth_sha256 is not None and auth_sha != expected_auth_sha256:
        raise SnapshotError('summary_field_not_allowed:authorization_sha256')

    cloud_writes = prepare_summary.get('cloud_writes')
    if type(cloud_writes) is not int or cloud_writes != 0:
        raise SnapshotError('summary_field_not_allowed:cloud_writes')

    if not isinstance(commit_sha, str) or not HEX40_RE.fullmatch(commit_sha):
        raise SnapshotError('summary_field_not_allowed:commit_sha')

    pr_num_str: str | None = None
    if pr_number is not None and str(pr_number).strip() != '':
        pr_num_str = str(pr_number).strip()
        if not PR_NUMBER_RE.fullmatch(pr_num_str):
            raise SnapshotError('summary_field_not_allowed:pr_number')

    head_sha_str: str | None = None
    if head_sha is not None:
        if not isinstance(head_sha, str) or not HEX40_RE.fullmatch(head_sha):
            raise SnapshotError('summary_field_not_allowed:head_sha')
        head_sha_str = head_sha

    safe_changed_fields: list[str] | None = None
    if changed_fields is not None:
        safe_changed_fields = []
        for field_tag in changed_fields:
            if not isinstance(field_tag, str) or not CHANGED_FIELD_RE.fullmatch(field_tag):
                raise SnapshotError('summary_field_not_allowed:changed_fields')
            safe_changed_fields.append(field_tag)

    checks = prepare_summary.get('checks')
    if not isinstance(checks, dict) or not checks:
        raise SnapshotError('summary_field_not_allowed:checks')
    for cid, ok in checks.items():
        if not isinstance(cid, str) or cid not in ALLOWED_CHECK_IDS or type(ok) is not bool:
            raise SnapshotError('summary_field_not_allowed:checks')

    # Render factual-only summary using B-validated values only (SPEC §5.3).
    trusted_rid = expected_release_id if expected_release_id is not None else rid
    trusted_live = expected_live_sha if expected_live_sha is not None else live
    trusted_bundle = expected_bundle_sha256 if expected_bundle_sha256 is not None else bundle_sha
    trusted_auth = expected_auth_sha256 if expected_auth_sha256 is not None else auth_sha
    trusted_pkeys = expected_policy_keys if expected_policy_keys is not None else policy_keys

    lines = [
        f'## CI Re-Pin Summary (`{trusted_rid}`)',
        '',
    ]
    if pr_num_str is not None:
        lines.append(f'- pr_number: `{pr_num_str}`')
    if head_sha_str is not None:
        lines.append(f'- pr_head_sha: `{head_sha_str}`')
    lines.extend([
        f'- release_id: `{trusted_rid}`',
        f'- live: `{trusted_live}`',
        f'- live_step: `{live_step}`',
        f'- prior_key: `{prior_key}`',
        f'- new_key: `{expected_new_key}`',
        f'- policy_keys: `{json.dumps(trusted_pkeys, ensure_ascii=False)}`',
        f'- bundle_sha256: `{trusted_bundle}`',
        f'- grant_bytes: `{grant_bytes}`',
        f'- authorization_sha256: `{trusted_auth}`',
        f'- cloud_writes: `{cloud_writes}`',
        f'- commit_sha: `{commit_sha}`',
        f'- push_enabled: `{str(push_enabled).lower()}`',
    ])
    if safe_changed_fields is not None:
        lines.extend(['', '### Changed Manifest Fields'])
        for field_tag in sorted(safe_changed_fields):
            lines.append(f'- `{field_tag}`')
    lines.extend(['', '### Checks'])
    for cid in sorted(checks.keys()):
        lines.append(f'- `{cid}`: `{str(checks[cid]).lower()}`')
    return '\n'.join(lines) + '\n'


def _write_temp_error_log(out_dir: Path, attempt: int, label: str, content: str) -> str:
    """Persist A's raw diagnostic output to $RUNNER_TEMP (never uploaded) and return safe hash metadata."""
    err_file = out_dir / f'sandbox-error-{attempt}.log'
    err_file.write_text(f'label={label}\n{content}\n', encoding='utf-8')
    return f'len={len(content)} sha256={_short_sha(content)}'


def run_orchestrator(
    *,
    pr_dir: Path,
    main_dir: Path,
    auth_dir: Path,
    release_id: str,
    review: str,
    out_dir: Path,
    expect_bundle_sha256: str,
    policy_chain_sha256: str | None = None,
    pr_number: str | int | None = None,
    push_enabled: bool = False,
    use_linux_isolation: bool = True,
    deps: SnapshotDeps | None = None,
) -> dict[str, Any]:
    """B orchestrator: record -> sandbox A loop (max 5 misses) -> drift re-read -> B recompute & validate manifests -> commit."""
    deps = deps or SnapshotDeps()
    if not isinstance(expect_bundle_sha256, str) or not HEX64_RE.fullmatch(expect_bundle_sha256):
        raise SnapshotError('expect_bundle_sha256_invalid')
    if not RELEASE_ID_RE.fullmatch(release_id):
        raise SnapshotError('release_id_invalid')

    pr_dir = pr_dir.resolve()
    main_dir = main_dir.resolve()
    auth_dir = auth_dir.resolve()
    out_dir = out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    auth_file = auth_dir / 'authorization.txt'
    approval_meta = json.loads((auth_dir / 'approval.json').read_text(encoding='utf-8'))
    if 'release_id' in approval_meta and approval_meta['release_id'] != release_id:
        raise SnapshotError('approval_release_id_mismatch')
    auth_bytes = auth_file.read_bytes()
    auth_sha = hashlib.sha256(auth_bytes).hexdigest()

    # CR r2 N1: refuse any tracked symlink in pr/ and verify manifest paths are non-symlink before any chown/git op.
    _assert_no_tracked_symlinks(pr_dir)
    manifest_files = [pr_dir / rel for rel in admission.MANIFEST_PATHS]
    _assert_manifests_not_symlinks(pr_dir, manifest_files)
    head_sha = _run_git(pr_dir, 'rev-parse', 'HEAD')

    # CR F2: B computes expected_policy_keys & expected_policy_activations directly from the SHA-256-verified chain.
    policy_chain_file: Path | None = None
    expected_policy_activations: list[dict[str, Any]] | None = None
    expected_policy_keys: list[str] = []
    if policy_chain_sha256:
        policy_chain_file = deps.fetch_policy_chain(release_id, policy_chain_sha256, out_dir / 'policy-chain.json')
        chain_packets = json.loads(policy_chain_file.read_bytes())
        expected_policy_activations = [packet['activation'] for packet in chain_packets]
        expected_policy_keys = [
            f'{admission.GRANT_PREFIX}{release_id}-p{n}' for n in range(1, len(chain_packets) + 1)
        ]

    snapshot_path = out_dir / 'snapshot.json'
    prior_dir = out_dir / 'prior'
    snapshot = record_snapshot(
        source=pr_dir,
        out_path=snapshot_path,
        prior_dir=prior_dir,
        release_id=release_id,
        policy_chain=policy_chain_file,
        deps=deps,
    )

    runs_dir = out_dir / 'sandbox-runs'
    miss_dir = out_dir / 'sandbox-miss'
    runs_dir.mkdir(parents=True, exist_ok=True)
    miss_dir.mkdir(parents=True, exist_ok=True)
    runner_owner = f'{os.getuid()}:{os.getgid()}'
    venv_dir = _detect_venv_dir(deps.python)
    ro_binds: list[Path] = [main_dir]
    if venv_dir is not None:
        ro_binds.append(venv_dir)

    if use_linux_isolation:
        _ensure_sandbox_user(deps)
        for d in (out_dir, auth_dir, prior_dir, runs_dir, miss_dir):
            if d.is_dir():
                os.chmod(d, 0o755)
        for f in (auth_file, policy_chain_file):
            if f is not None and f.is_file():
                os.chmod(f, 0o644)
        if prior_dir.is_dir():
            for child in prior_dir.iterdir():
                if child.is_file():
                    os.chmod(child, 0o644)
        _grant_snapshot_group_read(snapshot_path, deps)
        _run_perm_checked(
            deps,
            ['sudo', 'chown', '-hR', f'{SANDBOX_USER}:{SANDBOX_USER}', str(runs_dir), str(miss_dir)],
            'sandbox_perm_failed',
        )

    prepare_summary: dict[str, Any] | None = None
    miss_rounds = 0
    for attempt in range(MAX_MISS_ROUNDS + 1):
        round_out = runs_dir / f'sandbox-run-{attempt}'
        miss_out = miss_dir / f'miss-{attempt}.json'
        sandbox_home = out_dir / f'home-{attempt}'
        sandbox_home.mkdir(parents=True, exist_ok=True)

        _run_git(pr_dir, 'checkout', '--', *admission.MANIFEST_PATHS, check=False)
        _assert_manifests_not_symlinks(pr_dir, manifest_files)

        if use_linux_isolation:
            os.chmod(sandbox_home, 0o755)
            _run_perm_checked(
                deps,
                ['sudo', 'chown', '-hR', f'{SANDBOX_USER}:{SANDBOX_USER}', str(sandbox_home)],
                'sandbox_perm_failed',
            )
            _run_perm_checked(
                deps,
                ['sudo', 'chown', '-h', f'{SANDBOX_USER}:{SANDBOX_USER}', *(str(p) for p in manifest_files)],
                'sandbox_perm_failed',
            )

        s_env = build_sandbox_env(
            main_dir=main_dir,
            snapshot_path=snapshot_path,
            miss_out=miss_out,
            sandbox_home=sandbox_home,
        )
        script_argv = [
            str(main_dir / 'ci' / 'repin_release.py'),
            'prepare',
            '--source', str(pr_dir),
            '--out', str(round_out),
            '--release-id', release_id,
            '--authorization-file', str(auth_file),
            '--review', review,
            '--replay', str(snapshot_path),
            '--expect-bundle-sha256', expect_bundle_sha256,
        ]
        if policy_chain_file is not None:
            script_argv.extend(['--policy-chain', str(policy_chain_file)])

        cmd = sandbox_command(
            python_bin=deps.python,
            script_argv=script_argv,
            sandbox_env=s_env,
            use_linux_isolation=use_linux_isolation,
            readonly_binds=ro_binds,
        )
        try:
            proc = deps.run_sandbox(cmd, s_env, pr_dir)
        finally:
            if use_linux_isolation:
                _kill_and_verify_no_sandbox_procs(deps)
                _run_perm_checked(
                    deps,
                    ['sudo', 'chown', '-h', runner_owner, *(str(p) for p in manifest_files)],
                    'sandbox_perm_restore_failed',
                )
        if proc.returncode == 0:
            summary_file = round_out / 'repin-summary.json'
            if not summary_file.is_file():
                raise SnapshotError('sandbox_prepare_summary_missing')
            prepare_summary = json.loads(summary_file.read_text(encoding='utf-8'))
            break
        if proc.returncode == 76:
            meta = _write_temp_error_log(out_dir, attempt, 'replay_write_refused', proc.stderr or '')
            raise SnapshotError('replay_write_refused', meta)
        if proc.returncode == 75:
            if not miss_out.is_file():
                raise SnapshotError('replay_miss_file_missing')
            miss_raw = miss_out.read_text(encoding='utf-8')
            miss = json.loads(miss_raw)
            if not is_miss_allowed(miss, snapshot):
                meta = _write_temp_error_log(out_dir, attempt, 'replay_miss_not_allowed', miss_raw)
                kind_tag = str(miss.get('kind') or 'unknown')
                if kind_tag not in ('http', 'gcloud'):
                    kind_tag = 'unknown'
                raise SnapshotError(f'replay_miss_not_allowed:{kind_tag}', meta)
            miss_rounds += 1
            if miss_rounds > MAX_MISS_ROUNDS:
                raise SnapshotError('replay_miss_limit', f'rounds={miss_rounds}')
            if miss['kind'] == 'http':
                method = miss['method']
                url = miss['url']
                headers = _auth_headers_for_url(url, snapshot)
                entry = deps.http_fetch(method, url, headers)
                if replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=str(snapshot.get('worker_host') or '')):
                    try:
                        replay_rules.validate_context_contract(base64.b64decode(entry['body_b64']))
                    except ValueError:
                        raise SnapshotError('replay_context_contract_invalid') from None
                snapshot['http'][_http_key(method, url)] = entry
            elif miss['kind'] == 'gcloud':
                argv = miss['argv']
                entry = deps.gcloud_exec(argv)
                snapshot['gcloud'][_gcloud_key(argv)] = entry
            snapshot_path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
            if use_linux_isolation:
                _grant_snapshot_group_read(snapshot_path, deps)
            continue
        meta = _write_temp_error_log(out_dir, attempt, 'sandbox_prepare_failed', proc.stderr or '')
        raise SnapshotError('sandbox_prepare_failed', f'rc={proc.returncode} {meta}')

    assert prepare_summary is not None

    # B drift re-read after A succeeds
    verify_no_drift(snapshot, deps)

    # G2: B independently recomputes EVERY expected manifest field from main's code + B's snapshot + PR blobs.
    expected_fields = compute_expected_manifest_fields(
        pr_dir=pr_dir,
        head_sha=head_sha,
        main_dir=main_dir,
        snapshot=snapshot,
        bundle_sha256=expect_bundle_sha256,
        release_id=release_id,
        review=review,
        auth_bytes=auth_bytes,
        expected_policy_keys=expected_policy_keys,
        expected_policy_activations=expected_policy_activations,
    )

    # CR F3 TOCTOU + N1 + G2 fix: verify non-symlink, read manifest bytes ONCE, validate exclusively on those bytes
    # against B's recomputed expectations, then reset working tree and atomically write onto fresh runner-owned inodes.
    live_sha = str(expected_fields['live_sha'])
    live_candidates = list(expected_fields['live_candidates'])
    expected_live_step = int(expected_fields['live_step'])
    expected_prior_key = str(expected_fields['prior_key'])
    _assert_manifests_not_symlinks(pr_dir, manifest_files)
    raw_manifests = {rel: (pr_dir / rel).read_bytes() for rel in admission.MANIFEST_PATHS}
    _new_b, _new_s, changed_fields = validate_manifests(
        pr_dir,
        head_sha,
        auth_bytes=auth_bytes,
        release_id=release_id,
        review=review,
        expected=expected_fields,
        expected_policy_keys=expected_policy_keys,
        expected_policy_activations=expected_policy_activations,
        manifest_raw_bytes=raw_manifests,
    )

    # Validate A's summary fields BEFORE committing (CR F2 + N2 + G2: reject malicious summary / exfil / bundle_sha injection).
    render_sanitized_summary(
        prepare_summary=prepare_summary,
        commit_sha='0' * 40,
        push_enabled=push_enabled,
        pr_number=pr_number,
        head_sha=head_sha,
        changed_fields=changed_fields,
        expected_release_id=release_id,
        expected_live_sha=live_sha,
        expected_live_step=expected_live_step,
        expected_prior_key=expected_prior_key,
        expected_live_candidates=live_candidates,
        expected_bundle_sha256=expect_bundle_sha256,
        expected_auth_sha256=auth_sha,
        expected_policy_keys=expected_policy_keys,
    )

    # Detach any old inode and write validated bytes atomically onto fresh runner-owned files.
    _run_git(pr_dir, 'checkout', '--', *admission.MANIFEST_PATHS, check=True)
    for rel in admission.MANIFEST_PATHS:
        _atomic_write_fresh_inode(pr_dir / rel, raw_manifests[rel])

    run_id = str(approval_meta.get('run_id') or '')
    run_attempt = str(approval_meta.get('run_attempt') or '1')
    if not run_id.isdigit() or not run_attempt.isdigit():
        raise SnapshotError('approval_metadata_invalid')

    _run_git(pr_dir, 'add', '--', *admission.MANIFEST_PATHS, check=True)
    staged = [p for p in _run_git(pr_dir, 'diff', '--cached', '--name-only').splitlines() if p]
    if set(staged) != set(admission.MANIFEST_PATHS):
        raise SnapshotError('manifest_field_not_allowed:staged_mismatch')

    # CR F2 + SPEC §5.1: write trailers using B's trusted values, binding commit to exact head_sha & release_id.
    commit_msg = (
        f'chore(release): re-pin native identity {release_id}\n\n'
        f'Repin-Approval-Run: {run_id}/{run_attempt}\n'
        f'Repin-Authorization-Sha256: {auth_sha}\n'
        f'Repin-Bundle-Sha256: {expect_bundle_sha256}\n'
        f'Repin-Live: {live_sha}\n'
        f'Repin-Head: {head_sha}\n'
        f'Repin-Release-Id: {release_id}\n'
    )
    commit_extra_env = {
        'GIT_AUTHOR_NAME': os.environ.get('REPIN_GIT_AUTHOR_NAME', 'stockvision-repin-bot'),
        'GIT_AUTHOR_EMAIL': os.environ.get('REPIN_GIT_AUTHOR_EMAIL', 'stockvision-repin-bot@users.noreply.github.com'),
        'GIT_COMMITTER_NAME': os.environ.get('REPIN_GIT_COMMITTER_NAME', 'stockvision-repin-bot'),
        'GIT_COMMITTER_EMAIL': os.environ.get('REPIN_GIT_COMMITTER_EMAIL', 'stockvision-repin-bot@users.noreply.github.com'),
    }
    _run_git(pr_dir, 'commit', '-m', commit_msg, check=True, extra_env=commit_extra_env)
    commit_sha = _run_git(pr_dir, 'rev-parse', 'HEAD')
    summary_md = render_sanitized_summary(
        prepare_summary=prepare_summary,
        commit_sha=commit_sha,
        push_enabled=push_enabled,
        pr_number=pr_number,
        head_sha=head_sha,
        changed_fields=changed_fields,
        expected_release_id=release_id,
        expected_live_sha=live_sha,
        expected_live_step=expected_live_step,
        expected_prior_key=expected_prior_key,
        expected_live_candidates=live_candidates,
        expected_bundle_sha256=expect_bundle_sha256,
        expected_auth_sha256=auth_sha,
        expected_policy_keys=expected_policy_keys,
    )
    (out_dir / 'summary.md').write_text(summary_md, encoding='utf-8')
    result = {
        'status': 'ok',
        'commit_sha': commit_sha,
        'repin_head': head_sha,
        'release_id': release_id,
        'miss_rounds': miss_rounds,
        'bundle_sha256': expect_bundle_sha256,
        'authorization_sha256': auth_sha,
        'live_sha': live_sha,
        'push_enabled': push_enabled,
        'summary_path': str(out_dir / 'summary.md'),
    }
    (out_dir / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest='command', required=True)

    p_rec = sub.add_parser('record', allow_abbrev=False)
    p_rec.add_argument('--source', type=Path, required=True)
    p_rec.add_argument('--out', type=Path, required=True)
    p_rec.add_argument('--prior-dir', type=Path, required=True)
    p_rec.add_argument('--release-id', required=True)
    p_rec.add_argument('--policy-chain', type=Path)

    p_self = sub.add_parser('selftest', allow_abbrev=False)
    p_self.add_argument('--main', type=Path, default=ROOT)
    p_self.add_argument('--venv', type=Path, default=None)
    p_self.add_argument('--no-linux-isolation', action='store_true')

    p_bnd = sub.add_parser('bundle', allow_abbrev=False)
    p_bnd.add_argument('--source', type=Path, required=True)
    p_bnd.add_argument('--main', type=Path, required=True)
    p_bnd.add_argument('--out', type=Path, required=True)
    p_bnd.add_argument('--github-output', type=Path)
    p_bnd.add_argument('--no-linux-isolation', action='store_true')

    p_run = sub.add_parser('run', allow_abbrev=False)
    p_run.add_argument('--source', type=Path, required=True)
    p_run.add_argument('--main', type=Path, required=True)
    p_run.add_argument('--auth', type=Path, required=True)
    p_run.add_argument('--release-id', required=True)
    p_run.add_argument('--review', required=True)
    p_run.add_argument('--out', type=Path, required=True)
    p_run.add_argument('--expect-bundle-sha256', required=True)
    p_run.add_argument('--policy-chain-sha256')
    p_run.add_argument('--pr-number')
    return parser


def main(argv: list[str] | None = None, *, deps: SnapshotDeps | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == 'record':
            snap = record_snapshot(
                source=args.source,
                out_path=args.out,
                prior_dir=args.prior_dir,
                release_id=args.release_id,
                policy_chain=args.policy_chain,
                deps=deps,
            )
            print(json.dumps({'status': 'recorded', 'live_sha': snap['live_sha'], 'http_count': len(snap['http']), 'gcloud_count': len(snap['gcloud'])}))
            return 0
        if args.command == 'selftest':
            res = run_selftest(main_dir=args.main, venv_dir=args.venv, use_linux_isolation=not args.no_linux_isolation)
            print(json.dumps(res))
            return 0
        if args.command == 'bundle':
            res = run_sandbox_bundle_twice(
                pr_dir=args.source,
                main_dir=args.main,
                out_dir=args.out,
                github_output=args.github_output,
                use_linux_isolation=not args.no_linux_isolation,
                deps=deps,
            )
            print(json.dumps(res, ensure_ascii=False))
            return 0
        push_enabled = os.environ.get('REPIN_PUSH', 'true').lower() != 'false'
        res = run_orchestrator(
            pr_dir=args.source,
            main_dir=args.main,
            auth_dir=args.auth,
            release_id=args.release_id,
            review=args.review,
            out_dir=args.out,
            expect_bundle_sha256=args.expect_bundle_sha256,
            policy_chain_sha256=args.policy_chain_sha256,
            pr_number=args.pr_number,
            push_enabled=push_enabled,
            deps=deps,
        )
        print(json.dumps(res, ensure_ascii=False))
        return 0
    except SnapshotError as exc:
        print(exc.code, file=sys.stderr)
        if exc.detail:
            print(exc.detail, file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
