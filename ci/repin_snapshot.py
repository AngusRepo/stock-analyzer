"""B orchestrator for sandboxed CI re-pin snapshot record / replay / selftest (Card #192 PR-1).

Runs ONLY from `main/` with read-only credentials; NEVER imports PR code.
PR code executes exclusively inside sandbox A (`repin-sandbox` uid, `unshare --net`, clean env
allowlist, `ci/repin_replay/sitecustomize.py` + `ci/repin_replay/bin/gcloud`).

SA Decisions D1–D4 (2026-12-13):
- D1: Imports `READ_ONLY_POSTS` & `match_read_only_post_rule` from `ci/repin_replay/rules.py`
  so B's miss whitelist shares the single constant with `sitecustomize.py`.
- D3: Checks `account_mutations == 0` & `schema_version == 'native-paper-source-context-v1'`
  when recording Worker context (else `replay_context_contract_invalid`); drift re-read masks
  ONLY `observed_at` on the D1 POST while comparing every other byte verbatim.
- D4: Never records `gcloud secrets versions access` in the snapshot; passes a fresh per-run
  random non-empty placeholder to sandbox A via `REPIN_SECRET_PLACEHOLDER`.
"""
from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
from typing import Any, Callable
from urllib.parse import quote, urlsplit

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
import rules as replay_rules  # noqa: E402

MAX_MISS_ROUNDS = 5
SANDBOX_USER = 'repin-sandbox'
HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
HEX40_RE = re.compile(r'^[0-9a-f]{40}$')
OWNER_RE = re.compile(r'^native-paper-v1:[0-9a-f]{64}$')
RELEASE_ID_RE = re.compile(r'^[a-z0-9][a-z0-9-]{5,90}$')
ALLOWED_GCLOUD_PREFIXES: tuple[tuple[str, ...], ...] = (
    ('run', 'services', 'describe'),
    ('run', 'revisions', 'describe'),
    ('run', 'jobs', 'describe'),
    ('run', 'jobs', 'list'),
    ('run', 'jobs', 'executions', 'list'),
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
    """Validate a replay miss from A against B's strict read-only whitelist (design §2.4 + SA D1)."""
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
            if host == 'api.cloudflare.com':
                prefix = f'/client/v4/accounts/{cf_account}/storage/kv/namespaces/{cf_ns}/values/'
                return bool(cf_account and cf_ns) and parsed.path.startswith(prefix)
            if worker_host and host == worker_host:
                return True
            if controller_host and host == controller_host:
                return True
            return False
        # SA Decision D1: share READ_ONLY_POSTS constant with sitecustomize.py.
        return replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=worker_host)

    if kind == 'gcloud':
        argv = miss.get('argv')
        if not isinstance(argv, list) or not all(isinstance(x, str) for x in argv):
            return False
        # Strip optional --project=... only for prefix checking; NEVER allow secrets access.
        clean = [a for a in argv if not a.startswith('--project=')]
        if clean[:3] == ['secrets', 'versions', 'access']:
            return False
        for prefix in ALLOWED_GCLOUD_PREFIXES:
            if tuple(clean[:len(prefix)]) == prefix:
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
    project: str = 'gen-lang-client-0602998820',
    region: str = 'asia-east1',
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
            raise SnapshotError('record_gcloud_failed', json.dumps(argv))
        return base64.b64decode(entry['stdout_b64'])

    svc_raw = rec_gcloud(['run', 'services', 'describe', 'ml-controller', f'--region={region}', '--format=json'])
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
    live_behavior = json.loads(admission.git(source, 'show', f'{live_sha}:{admission.MANIFEST_PATHS[0]}', raw=True))
    candidates: list[str] = [live_behavior['runtime_admission']]
    if isinstance(live_behavior.get('policy_runtime_admissions'), list):
        candidates.extend(live_behavior['policy_runtime_admissions'])
    elif isinstance(live_behavior.get('policy_runtime_admission'), str):
        candidates.append(live_behavior['policy_runtime_admission'])

    new_key = admission.GRANT_PREFIX + release_id
    chain = json.loads(policy_chain.read_bytes()) if (policy_chain and policy_chain.is_file()) else []
    policy_keys = [f'{new_key}-p{n}' for n in range(1, len(chain) + 1)]
    kv_keys = list(dict.fromkeys([*candidates, new_key, *policy_keys, 'trading:risk_config']))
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
    """
    worker_host = str(snapshot.get('worker_host') or '')
    for key, recorded in (snapshot.get('http') or {}).items():
        if not key.startswith('http:'):
            continue
        _, method, url = key.split(':', 2)
        headers = _auth_headers_for_url(url, snapshot)
        fresh = deps.http_fetch(method, url, headers)
        if int(fresh['status']) != int(recorded['status']):
            raise SnapshotError('live_drift_during_repin', f'http_status:{key}')
        rec_bytes = base64.b64decode(recorded['body_b64'])
        fresh_bytes = base64.b64decode(fresh['body_b64'])
        if replay_rules.is_allowed_read_only_post(method, url, b'', worker_host=worker_host):
            try:
                replay_rules.validate_context_contract(fresh_bytes)
            except ValueError:
                raise SnapshotError('replay_context_contract_invalid') from None
            if replay_rules.normalize_context_for_drift(rec_bytes) != replay_rules.normalize_context_for_drift(fresh_bytes):
                raise SnapshotError('live_drift_during_repin', f'http_body:{key}')
        else:
            if rec_bytes != fresh_bytes:
                raise SnapshotError('live_drift_during_repin', f'http_body:{key}')

    # Deduplicate gcloud entries (bare argv vs --project=... argv)
    seen_gcloud: set[str] = set()
    for key, recorded in (snapshot.get('gcloud') or {}).items():
        if not key.startswith('gcloud:'):
            continue
        argv = json.loads(key[len('gcloud:'):])
        if not any(a.startswith('--project=') for a in argv):
            # Prefer checking the canonical --project=... form if present; else check bare form.
            if any(k.startswith('gcloud:') and '--project=' in k and json.loads(k[7:])[:len(argv)] == argv
                   for k in snapshot.get('gcloud') or {}):
                continue
        canon = json.dumps(argv, separators=(',', ':'))
        if canon in seen_gcloud:
            continue
        seen_gcloud.add(canon)
        fresh = deps.gcloud_exec(argv)
        if int(fresh.get('returncode', 1)) != int(recorded.get('returncode', 0)):
            raise SnapshotError('live_drift_during_repin', f'gcloud_rc:{canon}')
        if fresh.get('stdout_b64') != recorded.get('stdout_b64'):
            raise SnapshotError('live_drift_during_repin', f'gcloud_stdout:{canon}')


def _is_safe_relative_review(pr_dir: Path, review: str) -> bool:
    if not review or review.startswith('/') or '\\' in review:
        return False
    parts = Path(review).parts
    if any(p in ('..', '') for p in parts):
        return False
    candidate = (pr_dir / review).resolve()
    root = pr_dir.resolve()
    return root in candidate.parents and candidate.is_file()


def validate_manifests(
    pr_dir: Path,
    head_sha: str,
    *,
    auth_bytes: bytes,
    release_id: str,
    review: str,
    expected_policy_keys: list[str] | None = None,
    expected_policy_activations: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Validate that ONLY the two release manifests changed and every key/value is strictly allowed (design §2.4)."""
    diff_paths = [p for p in admission.git(pr_dir, 'diff', '--name-only', head_sha).splitlines() if p]
    status_lines = [line for line in admission.git(pr_dir, 'status', '--porcelain').splitlines() if line]
    untracked = [line[3:] for line in status_lines if line.startswith('?? ')]
    expected_paths = set(admission.MANIFEST_PATHS)
    if set(diff_paths) != expected_paths or len(diff_paths) != len(expected_paths) or untracked:
        raise SnapshotError('manifest_field_not_allowed:diff_paths', f'diff={diff_paths} untracked={untracked}')

    if not RELEASE_ID_RE.fullmatch(release_id):
        raise SnapshotError('manifest_field_not_allowed:release_id')
    if not _is_safe_relative_review(pr_dir, review):
        raise SnapshotError('manifest_field_not_allowed:review')

    head_behavior = json.loads(admission.git(pr_dir, 'show', f'{head_sha}:{admission.MANIFEST_PATHS[0]}', raw=True))
    head_source = json.loads(admission.git(pr_dir, 'show', f'{head_sha}:{admission.MANIFEST_PATHS[1]}', raw=True))
    new_behavior = json.loads((pr_dir / admission.MANIFEST_PATHS[0]).read_text(encoding='utf-8'))
    new_source = json.loads((pr_dir / admission.MANIFEST_PATHS[1]).read_text(encoding='utf-8'))

    # 1) native_execution_behavior_release.json
    allowed_b_keys = set(head_behavior.keys()) | set(BEHAVIOR_ALLOWED_KEYS)
    extra_b = set(new_behavior.keys()) - allowed_b_keys
    if extra_b:
        raise SnapshotError(f'manifest_field_not_allowed:behavior.{sorted(extra_b)[0]}')
    expected_key = admission.GRANT_PREFIX + release_id
    b_checks = {
        'schema_version': lambda v: v == head_behavior.get('schema_version') or v == 'native-paper-behavior-release-v1',
        'execution_owner_version': lambda v: isinstance(v, str) and bool(OWNER_RE.fullmatch(v)),
        'scope': lambda v: v == 'paper',
        'source_equivalence': lambda v: v is False,
        'maturity_transfer': lambda v: v is False,
        'efficacy_status': lambda v: v == 'unproven',
        'authorization': lambda v: isinstance(v, str) and v.encode('utf-8') == auth_bytes,
        'review': lambda v: isinstance(v, str) and v == review,
        'runtime_admission': lambda v: isinstance(v, str) and v == expected_key,
    }
    for k, fn in b_checks.items():
        if k not in new_behavior or not fn(new_behavior[k]):
            raise SnapshotError(f'manifest_field_not_allowed:behavior.{k}')
    if expected_policy_activations is None:
        if 'policy_runtime_admissions' in new_behavior:
            raise SnapshotError('manifest_field_not_allowed:behavior.policy_runtime_admissions')
        if 'policy_runtime_admission' in new_behavior:
            raise SnapshotError('manifest_field_not_allowed:behavior.policy_runtime_admission')
    else:
        if 'policy_runtime_admissions' in new_behavior:
            pkeys = new_behavior['policy_runtime_admissions']
            want_pkeys = list(expected_policy_keys or [])
            if not isinstance(pkeys, list) or not all(isinstance(x, str) and re.fullmatch(rf'{re.escape(expected_key)}-p[1-9][0-9]*', x) for x in pkeys):
                raise SnapshotError('manifest_field_not_allowed:behavior.policy_runtime_admissions')
            if want_pkeys and pkeys != want_pkeys:
                raise SnapshotError('manifest_field_not_allowed:behavior.policy_runtime_admissions')
        if 'policy_runtime_admission' in new_behavior:
            val = new_behavior['policy_runtime_admission']
            if not isinstance(val, str) or not re.fullmatch(rf'{re.escape(expected_key)}-p[1-9][0-9]*', val):
                raise SnapshotError('manifest_field_not_allowed:behavior.policy_runtime_admission')

    # 2) strategy_nav_source_release.json
    allowed_s_keys = set(head_source.keys()) | set(SOURCE_MANIFEST_ALLOWED_KEYS)
    extra_s = set(new_source.keys()) - allowed_s_keys
    if extra_s:
        raise SnapshotError(f'manifest_field_not_allowed:source.{sorted(extra_s)[0]}')
    s_checks = {
        'schema_version': lambda v: v == head_source.get('schema_version') or v == 'strategy-nav-source-release-v1',
        'scope': lambda v: v == 'paper',
        'source_equivalence': lambda v: v is False,
        'maturity_transfer': lambda v: v is False,
        'production_baseline_verified': lambda v: v is True,
        'production_baseline_source': lambda v: isinstance(v, str) and bool(HEX40_RE.fullmatch(v)),
        'production_baseline_receipt_checksum': lambda v: isinstance(v, str) and bool(HEX64_RE.fullmatch(v)),
        'prior_approval_checksum': lambda v: isinstance(v, str) and bool(HEX64_RE.fullmatch(v)),
        'prior_configuration_checksum': lambda v: isinstance(v, str) and bool(HEX64_RE.fullmatch(v)),
        'execution_owner_version': lambda v: isinstance(v, str) and bool(OWNER_RE.fullmatch(v)) and v == new_behavior['execution_owner_version'],
        'review': lambda v: isinstance(v, str) and v == review,
    }
    for k, fn in s_checks.items():
        if k not in new_source or not fn(new_source[k]):
            raise SnapshotError(f'manifest_field_not_allowed:source.{k}')

    approved_sources = new_source.get('approved_sources')
    if not isinstance(approved_sources, dict) or set(approved_sources.keys()) != {'allocator_source_identity', 'l3_inference_source_identity'}:
        raise SnapshotError('manifest_field_not_allowed:source.approved_sources')
    for group_name, mapping in approved_sources.items():
        if not isinstance(mapping, dict) or not mapping:
            raise SnapshotError(f'manifest_field_not_allowed:source.approved_sources.{group_name}')
        for fname, digest_val in mapping.items():
            if not isinstance(fname, str) or not re.fullmatch(r'[A-Za-z0-9_.-]+', fname):
                raise SnapshotError(f'manifest_field_not_allowed:source.approved_sources.{group_name}.{fname}')
            if not isinstance(digest_val, str) or not HEX64_RE.fullmatch(digest_val):
                raise SnapshotError(f'manifest_field_not_allowed:source.approved_sources.{group_name}.{fname}')

    # design.md §2.4:246: retired_execution_variables must match HEAD verbatim (absent when absent in HEAD).
    if 'retired_execution_variables' in head_source:
        if new_source.get('retired_execution_variables') != head_source['retired_execution_variables']:
            raise SnapshotError('manifest_field_not_allowed:source.retired_execution_variables')
    elif 'retired_execution_variables' in new_source:
        raise SnapshotError('manifest_field_not_allowed:source.retired_execution_variables')

    # design.md §2.4:246: policy_activations must match B's SHA-256-verified policy chain verbatim.
    if expected_policy_activations is None:
        if 'policy_activations' in new_source:
            raise SnapshotError('manifest_field_not_allowed:source.policy_activations')
    else:
        if new_source.get('policy_activations') != expected_policy_activations:
            raise SnapshotError('manifest_field_not_allowed:source.policy_activations')

    return new_behavior, new_source


def build_sandbox_env(
    *,
    main_dir: Path,
    snapshot_path: Path,
    miss_out: Path,
    sandbox_home: Path,
    base_env: dict[str, str] | None = None,
    secret_placeholder: str | None = None,
) -> dict[str, str]:
    """Construct the strict allowlisted environment for sandbox A (design §2.3, SA D4)."""
    src = os.environ if base_env is None else base_env
    replay_dir = (main_dir / 'ci' / 'repin_replay').resolve()
    shim_bin = (replay_dir / 'bin').resolve()
    raw_path = src.get('PATH', '/usr/local/bin:/usr/bin:/bin')
    placeholder = secret_placeholder or ('repin-placeholder-' + secrets.token_hex(16))

    env: dict[str, str] = {
        'PATH': f'{shim_bin}:{raw_path}',
        'HOME': str(sandbox_home.resolve()),
        'PYTHONPATH': str(replay_dir),
        'LANG': src.get('LANG', 'C.UTF-8'),
        'TZ': src.get('TZ', 'UTC'),
        'REPIN_SNAPSHOT': str(snapshot_path.resolve()),
        'REPIN_MISS_OUT': str(miss_out.resolve()),
        'REPIN_SANDBOX': '1',
        'REPIN_SECRET_PLACEHOLDER': placeholder,
        'PYTHONUTF8': '1',
        'PYTHONIOENCODING': 'utf-8',
    }
    # Final defense-in-depth: strip any key not in SANDBOX_ENV_WHITELIST or matching blacklist.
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
) -> list[str]:
    env_pairs = [f'{k}={v}' for k, v in sorted(sandbox_env.items())]
    if use_linux_isolation:
        return [
            'sudo', 'unshare', '--net', '--',
            'sudo', '-u', SANDBOX_USER,
            'env', '-i', *env_pairs,
            python_bin, *script_argv,
        ]
    return ['env', '-i', *env_pairs, python_bin, *script_argv]


def _run_perm_checked(deps: SnapshotDeps, argv: list[str], code: str) -> None:
    proc = deps.run_perm_cmd(argv)
    if proc.returncode != 0:
        raise SnapshotError(code, f'argv={argv} rc={proc.returncode} stderr={proc.stderr.strip()}')


def _ensure_sandbox_user(deps: SnapshotDeps | None = None) -> None:
    exec_fn = deps.run_perm_cmd if deps is not None else _default_run_perm_cmd
    check = exec_fn(['id', '-u', SANDBOX_USER])
    if check.returncode == 0:
        return
    proc = exec_fn(['sudo', 'useradd', '-M', '-r', SANDBOX_USER])
    if proc.returncode != 0:
        raise SnapshotError('sandbox_user_create_failed', proc.stderr.strip())


def _grant_snapshot_group_read(snapshot_path: Path, deps: SnapshotDeps) -> None:
    """Grant repin-sandbox group read (0640) on snapshot.json per design.md §2.3:198."""
    _run_perm_checked(deps, ['sudo', 'chgrp', SANDBOX_USER, str(snapshot_path)], 'sandbox_perm_failed')
    os.chmod(snapshot_path, 0o640)


def run_selftest(
    *,
    main_dir: Path,
    python_bin: str = sys.executable,
    use_linux_isolation: bool = True,
    runner_pid: int | None = None,
    run_cmd: Callable[[list[str], dict[str, str], Path], subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, bool]:
    """Run all 4 isolation checks inside sandbox A (design §2.3)."""
    if use_linux_isolation:
        _ensure_sandbox_user()
    pid = runner_pid if runner_pid is not None else os.getpid()

    with tempfile.TemporaryDirectory(prefix='repin-selftest-') as tmp:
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
import json, os, socket, sys

whitelist = set(json.loads(sys.argv[1]))
creds_path = sys.argv[2]
runner_pid = sys.argv[3]

results = {}

# 1. Network isolated (api.github.com & api.cloudflare.com must fail)
net_ok = True
for host in ('api.github.com', 'api.cloudflare.com'):
    try:
        sock = socket.create_connection((host, 443), timeout=3)
        sock.close()
        net_ok = False
    except OSError:
        pass
results['network_blocked'] = net_ok

# 2. Cannot read 0600 gha-creds-*.json owned by runner
try:
    with open(creds_path, 'rb') as fh:
        fh.read(1)
    results['creds_unreadable'] = False
except PermissionError:
    results['creds_unreadable'] = True

# 3. Cannot read /proc/<runner_pid>/environ
proc_env = f'/proc/{runner_pid}/environ'
try:
    with open(proc_env, 'rb') as fh:
        fh.read(1)
    results['proc_environ_unreadable'] = False
except (PermissionError, FileNotFoundError):
    # On Linux /proc/<pid>/environ exists and raises PermissionError for another uid.
    results['proc_environ_unreadable'] = os.path.exists(proc_env)

# 4. os.environ contains ONLY whitelist keys
extra_env = sorted(k for k in os.environ if k not in whitelist)
results['env_whitelist_only'] = len(extra_env) == 0
results['extra_env'] = extra_env
print(json.dumps(results))
"""
        argv = sandbox_command(
            python_bin=python_bin,
            script_argv=['-c', probe_code, json.dumps(sorted(replay_rules.SANDBOX_ENV_WHITELIST)), str(fake_creds), str(pid)],
            sandbox_env=s_env,
            use_linux_isolation=use_linux_isolation,
        )
        exec_fn = run_cmd or _default_run_sandbox_cmd
        proc = exec_fn(argv, s_env, tmp_path)
        if proc.returncode != 0:
            raise SnapshotError('sandbox_not_isolated:selftest_exec_failed', f'rc={proc.returncode} stderr={proc.stderr.strip()}')
        try:
            res = json.loads(proc.stdout.strip().splitlines()[-1])
        except Exception:
            raise SnapshotError('sandbox_not_isolated:selftest_invalid_output') from None
        for key in ('network_blocked', 'creds_unreadable', 'proc_environ_unreadable', 'env_whitelist_only'):
            if not res.get(key):
                raise SnapshotError(f'sandbox_not_isolated:{key}')
        return {k: bool(res[k]) for k in ('network_blocked', 'creds_unreadable', 'proc_environ_unreadable', 'env_whitelist_only')}


def render_sanitized_summary(
    *,
    prepare_summary: dict[str, Any],
    commit_sha: str,
    push_enabled: bool,
) -> str:
    """Render job summary with strictly safe metadata (no grant body, trading:config, tokens, or bucket names)."""
    checks = prepare_summary.get('checks') or {}
    lines = [
        f"## CI Re-Pin Summary (`{prepare_summary.get('release_id', '')}`)",
        '',
        f"- live: `{prepare_summary.get('live', '')}`",
        f"- live_step: `{prepare_summary.get('live_step')}`",
        f"- prior_key: `{prepare_summary.get('prior_key', '')}`",
        f"- new_key: `{prepare_summary.get('new_key', '')}`",
        f"- policy_keys: `{json.dumps(prepare_summary.get('policy_keys') or [], ensure_ascii=False)}`",
        f"- bundle_sha256: `{prepare_summary.get('bundle_sha256', '')}`",
        f"- grant_bytes: `{prepare_summary.get('grant_bytes')}`",
        f"- authorization_sha256: `{prepare_summary.get('authorization_sha256', '')}`",
        f"- cloud_writes: `{prepare_summary.get('cloud_writes', 0)}`",
        f"- commit_sha: `{commit_sha}`",
        f"- push_enabled: `{str(push_enabled).lower()}`",
        '',
        '### Checks',
    ]
    for cid in sorted(checks.keys()):
        lines.append(f'- `{cid}`: `{str(bool(checks[cid])).lower()}`')
    return '\n'.join(lines) + '\n'


def run_orchestrator(
    *,
    pr_dir: Path,
    main_dir: Path,
    auth_dir: Path,
    release_id: str,
    review: str,
    out_dir: Path,
    expect_bundle_sha256: str | None = None,
    policy_chain_sha256: str | None = None,
    push_enabled: bool = False,
    use_linux_isolation: bool = True,
    deps: SnapshotDeps | None = None,
) -> dict[str, Any]:
    """B orchestrator: record -> sandbox A loop (max 5 misses) -> drift re-read -> validate manifests -> commit."""
    deps = deps or SnapshotDeps()
    pr_dir = pr_dir.resolve()
    main_dir = main_dir.resolve()
    auth_dir = auth_dir.resolve()
    out_dir = out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    auth_file = auth_dir / 'authorization.txt'
    approval_meta = json.loads((auth_dir / 'approval.json').read_text(encoding='utf-8'))
    auth_bytes = auth_file.read_bytes()
    head_sha = admission.git(pr_dir, 'rev-parse', 'HEAD')

    policy_chain_file: Path | None = None
    expected_policy_activations: list[dict[str, Any]] | None = None
    if policy_chain_sha256:
        policy_chain_file = deps.fetch_policy_chain(release_id, policy_chain_sha256, out_dir / 'policy-chain.json')
        chain_packets = json.loads(policy_chain_file.read_bytes())
        expected_policy_activations = [packet['activation'] for packet in chain_packets]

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
    manifest_files = [pr_dir / rel for rel in admission.MANIFEST_PATHS]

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
            ['sudo', 'chown', '-R', f'{SANDBOX_USER}:{SANDBOX_USER}', str(runs_dir), str(miss_dir)],
            'sandbox_perm_failed',
        )

    prepare_summary: dict[str, Any] | None = None
    miss_rounds = 0
    for attempt in range(MAX_MISS_ROUNDS + 1):
        # round_out itself must not pre-exist (repin_release.py run_preflight checks out_already_exists);
        # its parent `runs_dir` is owned by repin-sandbox so A can create round_out cleanly.
        round_out = runs_dir / f'sandbox-run-{attempt}'
        miss_out = miss_dir / f'miss-{attempt}.json'
        sandbox_home = out_dir / f'home-{attempt}'
        sandbox_home.mkdir(parents=True, exist_ok=True)

        # Ensure clean pr_dir before each attempt
        subprocess.run(['git', '-C', str(pr_dir), 'checkout', '--', *admission.MANIFEST_PATHS], check=False, capture_output=True)

        if use_linux_isolation:
            os.chmod(sandbox_home, 0o755)
            _run_perm_checked(
                deps,
                ['sudo', 'chown', '-R', f'{SANDBOX_USER}:{SANDBOX_USER}', str(sandbox_home)],
                'sandbox_perm_failed',
            )
            _run_perm_checked(
                deps,
                ['sudo', 'chown', f'{SANDBOX_USER}:{SANDBOX_USER}', *(str(p) for p in manifest_files)],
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
        ]
        if policy_chain_file is not None:
            script_argv.extend(['--policy-chain', str(policy_chain_file)])
        if expect_bundle_sha256:
            script_argv.extend(['--expect-bundle-sha256', expect_bundle_sha256])

        cmd = sandbox_command(
            python_bin=deps.python,
            script_argv=script_argv,
            sandbox_env=s_env,
            use_linux_isolation=use_linux_isolation,
        )
        try:
            proc = deps.run_sandbox(cmd, s_env, pr_dir)
        finally:
            if use_linux_isolation:
                _run_perm_checked(
                    deps,
                    ['sudo', 'chown', runner_owner, *(str(p) for p in manifest_files)],
                    'sandbox_perm_restore_failed',
                )
        if proc.returncode == 0:
            summary_file = round_out / 'repin-summary.json'
            if not summary_file.is_file():
                raise SnapshotError('sandbox_prepare_summary_missing')
            prepare_summary = json.loads(summary_file.read_text(encoding='utf-8'))
            break
        if proc.returncode == 76:
            raise SnapshotError('replay_write_refused', proc.stderr.strip())
        if proc.returncode == 75:
            if not miss_out.is_file():
                raise SnapshotError('replay_miss_file_missing')
            miss = json.loads(miss_out.read_text(encoding='utf-8'))
            if not is_miss_allowed(miss, snapshot):
                raise SnapshotError(f"replay_miss_not_allowed:{miss.get('kind', 'unknown')}", json.dumps(miss))
            miss_rounds += 1
            if miss_rounds > MAX_MISS_ROUNDS:
                raise SnapshotError('replay_miss_limit', f'rounds={miss_rounds}')
            # Fulfill miss in B and persist updated snapshot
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
        raise SnapshotError('sandbox_prepare_failed', f'rc={proc.returncode} stderr={proc.stderr.strip()[:200]}')

    assert prepare_summary is not None

    # B drift re-read after A succeeds
    verify_no_drift(snapshot, deps)

    # B manifest validation (main code)
    validate_manifests(
        pr_dir,
        head_sha,
        auth_bytes=auth_bytes,
        release_id=release_id,
        review=review,
        expected_policy_keys=list(prepare_summary.get('policy_keys') or []),
        expected_policy_activations=expected_policy_activations,
    )

    # Build commit in pr_dir with required 4 trailers (design §2.6)
    run_id = str(approval_meta.get('run_id') or '')
    run_attempt = str(approval_meta.get('run_attempt') or '1')
    auth_sha = hashlib.sha256(auth_bytes).hexdigest()
    bundle_sha = str(prepare_summary.get('bundle_sha256') or '')
    live_sha = str(snapshot['live_sha'])

    subprocess.run(['git', '-C', str(pr_dir), 'add', '--', *admission.MANIFEST_PATHS], check=True, capture_output=True)
    staged = [p for p in admission.git(pr_dir, 'diff', '--cached', '--name-only').splitlines() if p]
    if set(staged) != set(admission.MANIFEST_PATHS):
        raise SnapshotError('manifest_field_not_allowed:staged_mismatch')

    commit_msg = (
        f'chore(release): re-pin native identity {release_id}\n\n'
        f'Repin-Approval-Run: {run_id}/{run_attempt}\n'
        f'Repin-Authorization-Sha256: {auth_sha}\n'
        f'Repin-Bundle-Sha256: {bundle_sha}\n'
        f'Repin-Live: {live_sha}\n'
    )
    commit_env = {
        **os.environ,
        'GIT_AUTHOR_NAME': os.environ.get('REPIN_GIT_AUTHOR_NAME', 'stockvision-repin-bot'),
        'GIT_AUTHOR_EMAIL': os.environ.get('REPIN_GIT_AUTHOR_EMAIL', 'stockvision-repin-bot@users.noreply.github.com'),
        'GIT_COMMITTER_NAME': os.environ.get('REPIN_GIT_COMMITTER_NAME', 'stockvision-repin-bot'),
        'GIT_COMMITTER_EMAIL': os.environ.get('REPIN_GIT_COMMITTER_EMAIL', 'stockvision-repin-bot@users.noreply.github.com'),
    }
    subprocess.run(
        ['git', '-C', str(pr_dir), 'commit', '-m', commit_msg],
        env=commit_env,
        check=True,
        capture_output=True,
        text=True,
    )
    commit_sha = admission.git(pr_dir, 'rev-parse', 'HEAD')
    summary_md = render_sanitized_summary(
        prepare_summary=prepare_summary,
        commit_sha=commit_sha,
        push_enabled=push_enabled,
    )
    (out_dir / 'summary.md').write_text(summary_md, encoding='utf-8')
    result = {
        'status': 'ok',
        'commit_sha': commit_sha,
        'miss_rounds': miss_rounds,
        'bundle_sha256': bundle_sha,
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
    p_self.add_argument('--no-linux-isolation', action='store_true')

    p_run = sub.add_parser('run', allow_abbrev=False)
    p_run.add_argument('--source', type=Path, required=True)
    p_run.add_argument('--main', type=Path, required=True)
    p_run.add_argument('--auth', type=Path, required=True)
    p_run.add_argument('--release-id', required=True)
    p_run.add_argument('--review', required=True)
    p_run.add_argument('--out', type=Path, required=True)
    p_run.add_argument('--expect-bundle-sha256')
    p_run.add_argument('--policy-chain-sha256')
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
            res = run_selftest(main_dir=args.main, use_linux_isolation=not args.no_linux_isolation)
            print(json.dumps(res))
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
