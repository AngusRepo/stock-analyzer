"""Unit tests for ci/repin_snapshot.py and ci/repin_replay/ (Card #192 PR-1).

Covers:
- SA Decisions D1–D4 test matrix R1–R13 (real subprocess execution of sitecustomize.py & gcloud shim)
- design.md §10 PR-1 snapshot / miss loop / drift / manifest whitelist / sandbox env / summary hygiene
Zero cloud or network calls.
"""
from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
REPLAY_DIR = ROOT / 'ci' / 'repin_replay'
GCLOUD_SHIM = REPLAY_DIR / 'bin' / 'gcloud'
for _entry in (str(ROOT / 'ci'), str(REPLAY_DIR), str(ROOT / 'tools'), str(ROOT / 'tools' / 'release')):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release_admission as admission  # noqa: E402
import repin_snapshot as snap_mod  # noqa: E402
import rules as replay_rules  # noqa: E402

WORKER_HOST = 'worker.stockvision.example.com'
CONTROLLER_HOST = 'ml-controller.stockvision.example.com'
CONTEXT_URL = f'https://{WORKER_HOST}/api/internal/paper-native/context'
BEHAVIOR_REL, SOURCE_REL = admission.MANIFEST_PATHS
RELEASE_ID = 'repin-20261216'
AUTH_TEXT = 'go，train-20261216 re-pin (Recommended)'
REVIEW_REL = 'output/grant-release-cd-automation-20261213/review.md'


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode('ascii')


def _make_context_body(
    *,
    observed_at: str = '2026-12-13T00:00:00.000Z',
    account_mutations: int = 0,
    schema_version: str = 'native-paper-source-context-v1',
    frozen_kv: dict[str, Any] | None = None,
    variables: dict[str, Any] | None = None,
) -> bytes:
    payload = {
        'schema_version': schema_version,
        'observed_at': observed_at,
        'account_mutations': account_mutations,
        'variables': variables if variables is not None else {'PAPER_MODE': 'native'},
        'frozen_kv': frozen_kv if frozen_kv is not None else {'trading:config': {'v': 1}},
    }
    return json.dumps(payload, separators=(',', ':')).encode('utf-8')


def _write_snapshot(
    tmp_path: Path,
    *,
    http: dict[str, Any] | None = None,
    gcloud: dict[str, Any] | None = None,
    worker_host: str = WORKER_HOST,
    controller_host: str = CONTROLLER_HOST,
) -> Path:
    data = {
        'schema_version': 'repin-snapshot-v1',
        'live_sha': 'a' * 40,
        'worker_host': worker_host,
        'controller_host': controller_host,
        'cf_account_id': 'acct-test-1',
        'cf_kv_namespace_id': 'ns-test-1',
        'prior_dir': str(tmp_path / 'prior'),
        'controller_runs_active': [],
        'http': http or {},
        'gcloud': gcloud or {},
    }
    p = tmp_path / 'snapshot.json'
    p.write_text(json.dumps(data, indent=2) + '\n', encoding='utf-8')
    return p


def _run_with_sitecustomize(
    tmp_path: Path,
    snap_path: Path,
    code: str,
    *,
    extra_env: dict[str, str] | None = None,
) -> tuple[subprocess.CompletedProcess[str], Path]:
    miss_out = tmp_path / 'miss.json'
    env = {
        'PATH': os.pathsep.join([str(REPLAY_DIR / 'bin'), os.environ.get('PATH', '/usr/bin:/bin')]),
        'HOME': str(tmp_path),
        'PYTHONPATH': os.pathsep.join([str(REPLAY_DIR), str(ROOT), str(ROOT / 'ml-controller')]),
        'REPIN_SNAPSHOT': str(snap_path),
        'REPIN_MISS_OUT': str(miss_out),
        'REPIN_SANDBOX': '1',
        'PYTHONUTF8': '1',
        **(extra_env or {}),
    }
    proc = subprocess.run(
        [sys.executable, '-c', code],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    return proc, miss_out


# ---------------------------------------------------------------------------
# SA Decision D1–D4 tests: R1–R13
# ---------------------------------------------------------------------------

def test_r1_read_only_post_replays_preserving_all_bytes_except_observed_at(tmp_path: Path) -> None:
    recorded_ts = '2026-12-13T00:00:00.123Z'
    # Include deliberate formatting spaces to verify byte-for-byte preservation outside observed_at.
    recorded_raw = (
        '{\n'
        '  "schema_version": "native-paper-source-context-v1",\n'
        f'  "observed_at": "{recorded_ts}",\n'
        '  "account_mutations": 0,\n'
        '  "variables": {"Z": 1, "A": 2},\n'
        '  "frozen_kv": {"k": "v"}\n'
        '}\n'
    ).encode('utf-8')
    snap_path = _write_snapshot(
        tmp_path,
        http={f'http:POST:{CONTEXT_URL}': {'status': 200, 'headers': {'content-type': 'application/json'}, 'body_b64': _b64(recorded_raw)}},
    )
    before = datetime.now(timezone.utc)
    proc, _ = _run_with_sitecustomize(
        tmp_path,
        snap_path,
        f"""
import base64, httpx
r = httpx.post({CONTEXT_URL!r}, headers={{'Authorization': 'Bearer placeholder-token-xyz'}})
assert r.status_code == 200
print(base64.b64encode(r.content).decode('ascii'))
""",
    )
    after = datetime.now(timezone.utc)
    assert proc.returncode == 0, proc.stderr
    replayed_raw = base64.b64decode(proc.stdout.strip())
    replayed_obj = json.loads(replayed_raw.decode('utf-8'))
    ts = replayed_obj['observed_at']
    assert ts != recorded_ts
    assert ts.endswith('Z') and len(ts.split('.')[-1]) == 4  # millis + Z
    observed_dt = datetime.fromisoformat(ts.replace('Z', '+00:00'))
    assert before - timedelta(seconds=1) <= observed_dt <= after + timedelta(seconds=1)
    # Every byte outside observed_at matches verbatim.
    assert replay_rules.normalize_context_for_drift(replayed_raw) == replay_rules.normalize_context_for_drift(recorded_raw)


def test_r2_pr_read_worker_context_succeeds_with_10min_old_snapshot(tmp_path: Path) -> None:
    ten_min_ago = (datetime.now(timezone.utc) - timedelta(minutes=10)).strftime('%Y-%m-%dT%H:%M:%S.000Z')
    recorded_raw = _make_context_body(observed_at=ten_min_ago)
    snap_path = _write_snapshot(
        tmp_path,
        http={f'http:POST:{CONTEXT_URL}': {'status': 200, 'headers': {'content-type': 'application/json'}, 'body_b64': _b64(recorded_raw)}},
    )
    proc, _ = _run_with_sitecustomize(
        tmp_path,
        snap_path,
        """
import json
from services.paired_native_runtime import read_worker_context
ctx = read_worker_context()
print(json.dumps(ctx))
""",
        extra_env={
            'STOCKVISION_WORKER_URL': f'https://{WORKER_HOST}',
            'STOCKVISION_AUTH_TOKEN': 'repin-placeholder-nonempty-token',
        },
    )
    assert proc.returncode == 0, proc.stderr
    ctx = json.loads(proc.stdout.strip())
    assert ctx['schema_version'] == 'native-paper-source-context-v1'
    assert ctx['variables'] == {'PAPER_MODE': 'native'}
    assert ctx['observed_at'] != ten_min_ago


@pytest.mark.parametrize('bad_host', [CONTROLLER_HOST, 'evil.example.com', 'api.cloudflare.com'])
def test_r3_post_same_path_wrong_host_exits_76(tmp_path: Path, bad_host: str) -> None:
    snap_path = _write_snapshot(tmp_path)
    url = f'https://{bad_host}/api/internal/paper-native/context'
    proc, _ = _run_with_sitecustomize(tmp_path, snap_path, f'import httpx; httpx.post({url!r})')
    assert proc.returncode == 76
    assert 'replay_write_refused' in proc.stderr


@pytest.mark.parametrize(
    'bad_url',
    [
        f'https://{WORKER_HOST}/api/internal/paper-native/context/',
        f'https://{WORKER_HOST}/api/internal/paper-native/context?x=1',
        f'https://{WORKER_HOST}/API/internal/paper-native/context',
        f'https://{WORKER_HOST}/api/internal/paper-native%2Fcontext',
        f'https://{WORKER_HOST}/api/internal/paper-native/context#frag',
        f'https://user:pass@{WORKER_HOST}/api/internal/paper-native/context',
        f'https://{WORKER_HOST}/api/admin/other-post',
    ],
)
def test_r4_post_path_variants_on_worker_host_exit_76(tmp_path: Path, bad_url: str) -> None:
    snap_path = _write_snapshot(tmp_path)
    proc, _ = _run_with_sitecustomize(tmp_path, snap_path, f'import httpx; httpx.post({bad_url!r})')
    assert proc.returncode == 76
    assert 'replay_write_refused' in proc.stderr


def test_r5_post_non_empty_body_exits_76(tmp_path: Path) -> None:
    snap_path = _write_snapshot(tmp_path)
    proc, _ = _run_with_sitecustomize(
        tmp_path,
        snap_path,
        f"import httpx; httpx.post({CONTEXT_URL!r}, content=b'{{}}')",
    )
    assert proc.returncode == 76
    assert 'replay_write_refused' in proc.stderr


@pytest.mark.parametrize('method', ['PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS'])
def test_r6_non_get_other_methods_exit_76(tmp_path: Path, method: str) -> None:
    snap_path = _write_snapshot(tmp_path)
    proc, _ = _run_with_sitecustomize(
        tmp_path,
        snap_path,
        f'import httpx; httpx.request({method!r}, {CONTEXT_URL!r})',
    )
    assert proc.returncode == 76
    assert 'replay_write_refused' in proc.stderr


@pytest.mark.parametrize(
    'bad_url',
    [
        f'http://{WORKER_HOST}/api/internal/paper-native/context',
        f'https://{WORKER_HOST}:8443/api/internal/paper-native/context',
    ],
)
def test_r7_http_scheme_or_non_default_port_exits_76(tmp_path: Path, bad_url: str) -> None:
    snap_path = _write_snapshot(tmp_path)
    proc, _ = _run_with_sitecustomize(tmp_path, snap_path, f'import httpx; httpx.post({bad_url!r})')
    assert proc.returncode == 76
    assert 'replay_write_refused' in proc.stderr


@pytest.mark.parametrize('call_style', ['httpx_post', 'httpx_request', 'client_post', 'async_client_post'])
def test_r8_all_four_httpx_apis_behave_identically_for_r1_and_r3(tmp_path: Path, call_style: str) -> None:
    recorded_raw = _make_context_body()
    snap_path = _write_snapshot(
        tmp_path,
        http={f'http:POST:{CONTEXT_URL}': {'status': 200, 'headers': {'content-type': 'application/json'}, 'body_b64': _b64(recorded_raw)}},
    )

    def snippet(target_url: str) -> str:
        if call_style == 'httpx_post':
            return f'import httpx; r = httpx.post({target_url!r}); assert r.status_code == 200'
        if call_style == 'httpx_request':
            return f"import httpx; r = httpx.request('POST', {target_url!r}); assert r.status_code == 200"
        if call_style == 'client_post':
            return f'import httpx\nwith httpx.Client() as c:\n    r = c.post({target_url!r})\n    assert r.status_code == 200'
        return (
            'import asyncio, httpx\n'
            'async def run():\n'
            '    async with httpx.AsyncClient() as c:\n'
            f'        r = await c.post({target_url!r})\n'
            '        assert r.status_code == 200\n'
            'asyncio.run(run())\n'
        )

    ok_proc, _ = _run_with_sitecustomize(tmp_path, snap_path, snippet(CONTEXT_URL))
    assert ok_proc.returncode == 0, ok_proc.stderr

    bad_url = f'https://{CONTROLLER_HOST}/api/internal/paper-native/context'
    bad_proc, _ = _run_with_sitecustomize(tmp_path, snap_path, snippet(bad_url))
    assert bad_proc.returncode == 76


def test_r9_read_only_post_miss_exits_75_writes_miss_json_and_b_allows_it(tmp_path: Path) -> None:
    snap_path = _write_snapshot(tmp_path, http={})
    proc, miss_out = _run_with_sitecustomize(tmp_path, snap_path, f'import httpx; httpx.post({CONTEXT_URL!r})')
    assert proc.returncode == 75
    miss = json.loads(miss_out.read_text(encoding='utf-8'))
    assert miss == {'kind': 'http', 'method': 'POST', 'url': CONTEXT_URL}
    snapshot = json.loads(snap_path.read_text(encoding='utf-8'))
    assert snap_mod.is_miss_allowed(miss, snapshot) is True


def test_r10_and_r11_drift_reread_ignores_only_observed_at_on_d1_post(tmp_path: Path) -> None:
    body_t0 = _make_context_body(observed_at='2026-12-13T00:00:00.000Z', frozen_kv={'k': 'v1'})
    body_t1_same = _make_context_body(observed_at='2026-12-13T00:09:12.456Z', frozen_kv={'k': 'v1'})
    body_t1_drifted = _make_context_body(observed_at='2026-12-13T00:09:12.456Z', frozen_kv={'k': 'v2'})

    snapshot = {
        'worker_host': WORKER_HOST,
        'controller_host': CONTROLLER_HOST,
        'http': {
            f'http:POST:{CONTEXT_URL}': {'status': 200, 'headers': {}, 'body_b64': _b64(body_t0)},
        },
        'gcloud': {},
    }
    # R10: only observed_at changed -> PASS
    deps_same = snap_mod.SnapshotDeps(
        http_fetch=lambda _m, _u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(body_t1_same)},
    )
    snap_mod.verify_no_drift(snapshot, deps_same)

    # R11: frozen_kv changed -> live_drift_during_repin
    deps_drift = snap_mod.SnapshotDeps(
        http_fetch=lambda _m, _u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(body_t1_drifted)},
    )
    with pytest.raises(snap_mod.SnapshotError) as excinfo:
        snap_mod.verify_no_drift(snapshot, deps_drift)
    assert excinfo.value.code == 'live_drift_during_repin'

    # S3: error detail must NOT expose raw KV account/namespace ID
    kv_url = 'https://api.cloudflare.com/client/v4/accounts/SECRET_ACCT_999/storage/kv/namespaces/SECRET_NS_888/values/k'
    kv_snap = {
        'worker_host': WORKER_HOST,
        'controller_host': CONTROLLER_HOST,
        'http': {f'http:GET:{kv_url}': {'status': 200, 'headers': {}, 'body_b64': _b64(b'old')}},
        'gcloud': {},
    }
    deps_kv_drift = snap_mod.SnapshotDeps(
        http_fetch=lambda _m, _u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(b'new')},
    )
    with pytest.raises(snap_mod.SnapshotError) as exc_kv:
        snap_mod.verify_no_drift(kv_snap, deps_kv_drift)
    assert exc_kv.value.code == 'live_drift_during_repin'
    assert 'SECRET_ACCT_999' not in str(exc_kv.value)
    assert 'SECRET_NS_888' not in str(exc_kv.value)


def test_r12_record_rejects_nonzero_account_mutations_in_context(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    svc_json = _make_service_json(live_sha)
    bad_ctx = _make_context_body(account_mutations=1)

    def fake_gcloud(argv: list[str]) -> dict[str, Any]:
        if argv[:3] == ['run', 'services', 'describe']:
            return {'returncode': 0, 'stdout_b64': _b64(svc_json)}
        return {'returncode': 0, 'stdout_b64': _b64(b'{"spec":{}}')}

    def fake_http(method: str, url: str, _headers: dict[str, str] | None) -> dict[str, Any]:
        if method == 'POST' and url == CONTEXT_URL:
            return {'status': 200, 'headers': {}, 'body_b64': _b64(bad_ctx)}
        return {'status': 200, 'headers': {}, 'body_b64': _b64(b'{}')}

    deps = snap_mod.SnapshotDeps(
        http_fetch=fake_http,
        gcloud_exec=fake_gcloud,
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _sha, d: d,
    )
    with pytest.raises(snap_mod.SnapshotError) as excinfo:
        snap_mod.record_snapshot(
            source=repo,
            out_path=tmp_path / 'snap.json',
            prior_dir=tmp_path / 'prior',
            release_id=RELEASE_ID,
            deps=deps,
        )
    assert excinfo.value.code == 'replay_context_contract_invalid'


def test_r13_gcloud_shim_returns_placeholder_for_secrets_and_never_in_snapshot(tmp_path: Path) -> None:
    snap_path = _write_snapshot(tmp_path, gcloud={})
    env = {
        'PATH': os.environ.get('PATH', '/usr/bin:/bin'),
        'REPIN_SNAPSHOT': str(snap_path),
        'REPIN_MISS_OUT': str(tmp_path / 'miss.json'),
    }
    proc1 = subprocess.run(
        [str(GCLOUD_SHIM), 'secrets', 'versions', 'access', 'latest', '--secret=stockvision-cf-api-token'],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    proc2 = subprocess.run(
        [str(GCLOUD_SHIM), 'secrets', 'versions', 'access', 'latest', '--secret=stockvision-cf-api-token'],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc1.returncode == 0
    assert proc2.returncode == 0
    val1, val2 = proc1.stdout.strip(), proc2.stdout.strip()
    assert val1 and val2
    assert val1 != val2  # random per invocation when REPIN_SECRET_PLACEHOLDER unset
    snap_text = snap_path.read_text(encoding='utf-8')
    assert 'secrets versions access' not in snap_text
    assert val1 not in snap_text
    # Also verify B's miss whitelist refuses `gcloud secrets versions access`
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['secrets', 'versions', 'access', 'latest']}, json.loads(snap_text)) is False


# ---------------------------------------------------------------------------
# design.md §10 PR-1: miss loop, whitelist, drift, manifest validation, env, summary
# ---------------------------------------------------------------------------

def _git(repo: Path, *args: str) -> str:
    return subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def _make_service_json(live_sha: str) -> bytes:
    svc = {
        'spec': {
            'template': {
                'spec': {
                    'containers': [{
                        'image': 'asia-east1-docker.pkg.dev/p/r/ml-controller@sha256:' + 'c' * 64,
                        'env': [
                            {'name': 'STOCKVISION_SOURCE_SHA', 'value': live_sha},
                            {'name': 'STOCKVISION_SOURCE_TREE_SHA', 'value': 'b' * 40},
                            {'name': 'STOCKVISION_WORKER_URL', 'value': f'https://{WORKER_HOST}'},
                            {'name': 'CF_ACCOUNT_ID', 'value': 'acct-test-1'},
                            {'name': 'CF_KV_NAMESPACE_ID', 'value': 'ns-test-1'},
                        ],
                    }],
                },
            },
        },
        'status': {
            'url': f'https://{CONTROLLER_HOST}',
            'latestReadyRevisionName': 'ml-controller-001',
            'traffic': [{'revisionName': 'ml-controller-001', 'percent': 100}],
        },
    }
    return json.dumps(svc).encode('utf-8')


def _make_min_git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'pr-repo'
    repo.mkdir(parents=True, exist_ok=True)
    for cmd in (
        ('init', '-q', '-b', 'feat/repin'),
        ('config', 'user.email', 'test@example.com'),
        ('config', 'user.name', 'Test'),
        ('config', 'core.autocrlf', 'false'),
    ):
        _git(repo, *cmd)

    def write(rel: str, text: str) -> None:
        p = repo / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding='utf-8', newline='\n')

    a_content = '# allocator fixture\n'
    b_content = '# l3 inference fixture\n'
    a_sha = hashlib.sha256(a_content.encode('utf-8')).hexdigest()
    b_sha = hashlib.sha256(b_content.encode('utf-8')).hexdigest()
    write('ml-controller/services/a.py', a_content)
    write('ml-controller/services/b.py', b_content)

    behavior = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': 'native-paper-v1:' + '1' * 64,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': 'old-auth',
        'review': REVIEW_REL,
        'runtime_admission': admission.GRANT_PREFIX + 'repin-20261212',
    }
    source_manifest = {
        'schema_version': 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'production_baseline_verified': True,
        'production_baseline_source': '1' * 40,
        'production_baseline_receipt_checksum': '2' * 64,
        'prior_approval_checksum': '3' * 64,
        'prior_configuration_checksum': '4' * 64,
        'approved_sources': {
            'allocator_source_identity': {'a.py': a_sha},
            'l3_inference_source_identity': {'b.py': b_sha},
        },
        'execution_owner_version': 'native-paper-v1:' + '1' * 64,
        'review': REVIEW_REL,
    }
    write(BEHAVIOR_REL, json.dumps(behavior, indent=2) + '\n')
    write(SOURCE_REL, json.dumps(source_manifest, indent=2) + '\n')
    write(REVIEW_REL, '# review\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'initial')
    return repo


def _valid_updated_manifests(live_sha: str) -> tuple[dict[str, Any], dict[str, Any]]:
    a_sha = hashlib.sha256(b'# allocator fixture\n').hexdigest()
    b_sha = hashlib.sha256(b'# l3 inference fixture\n').hexdigest()
    owner = 'native-paper-v1:' + '9' * 64
    behavior = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': owner,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': AUTH_TEXT,
        'review': REVIEW_REL,
        'runtime_admission': admission.GRANT_PREFIX + RELEASE_ID,
    }
    source_manifest = {
        'schema_version': 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'production_baseline_verified': True,
        'production_baseline_source': live_sha,
        'production_baseline_receipt_checksum': 'a' * 64,
        'prior_approval_checksum': 'b' * 64,
        'prior_configuration_checksum': 'c' * 64,
        'approved_sources': {
            'allocator_source_identity': {'a.py': a_sha},
            'l3_inference_source_identity': {'b.py': b_sha},
        },
        'execution_owner_version': owner,
        'review': REVIEW_REL,
    }
    return behavior, source_manifest


def test_miss_whitelist_refuses_disallowed_targets_and_enforces_max_5_rounds(tmp_path: Path) -> None:
    snap_dict = json.loads(_write_snapshot(tmp_path).read_text(encoding='utf-8'))
    # Disallowed misses (incl. CR S2: arbitrary worker path, KV .. traversal, dangerous gcloud flags)
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://evil.example.com/x'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{WORKER_HOST}/api/admin/arbitrary'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{CONTROLLER_HOST}/internal/dump'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/other/storage/kv/namespaces/ns-test-1/values/k'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/../../other'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/%2e%2e/other'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['storage', 'cp', 'a', 'b']}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--flags-file=/etc/passwd']}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--impersonate-service-account=evil@p.iam']}, snap_dict) is False
    # Allowed misses (CR S2 strict paths + safe flags)
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/trading%3Aconfig'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{WORKER_HOST}/api/admin/config?fresh=1'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{CONTROLLER_HOST}/health'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--region=asia-east1', '--format=json']}, snap_dict) is True

    # Orchestrator: disallowed miss -> replay_miss_not_allowed (and sentinel NOT leaked in error detail)
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    auth_dir = tmp_path / 'auth'
    auth_dir.mkdir()
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(json.dumps({'run_id': '101', 'run_attempt': '1'}), encoding='utf-8')

    svc_json = _make_service_json(live_sha)
    ok_ctx = _make_context_body()

    def make_deps(sandbox_fn):
        return snap_mod.SnapshotDeps(
            http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(ok_ctx if m == 'POST' else b'{}')},
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(svc_json if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=sandbox_fn,
        )

    def bad_miss_sandbox(_cmd, env, _cwd):
        Path(env['REPIN_MISS_OUT']).write_text(json.dumps({'kind': 'http', 'method': 'GET', 'url': 'https://evil.example.com/EXFIL_MISS_SENTINEL'}), encoding='utf-8')
        return subprocess.CompletedProcess([], 75, stdout='', stderr='miss')

    with pytest.raises(snap_mod.SnapshotError) as exc1:
        snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / 'run-bad-miss',
            expect_bundle_sha256='a' * 64,
            use_linux_isolation=False, deps=make_deps(bad_miss_sandbox),
        )
    assert exc1.value.code == 'replay_miss_not_allowed:http'
    assert 'EXFIL_MISS_SENTINEL' not in str(exc1.value)

    # 6th allowed miss -> replay_miss_limit
    counter = {'n': 0}

    def loop_miss_sandbox(_cmd, env, _cwd):
        counter['n'] += 1
        Path(env['REPIN_MISS_OUT']).write_text(
            json.dumps({'kind': 'http', 'method': 'GET', 'url': f'https://{WORKER_HOST}/api/admin/config?round={counter["n"]}'}),
            encoding='utf-8',
        )
        return subprocess.CompletedProcess([], 75, stdout='', stderr='miss')

    with pytest.raises(snap_mod.SnapshotError) as exc2:
        snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / 'run-limit',
            expect_bundle_sha256='a' * 64,
            use_linux_isolation=False, deps=make_deps(loop_miss_sandbox),
        )
    assert exc2.value.code == 'replay_miss_limit'
    assert counter['n'] == 6


def test_manifest_validation_rejects_extra_key_and_non_hex_exfiltration(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    head_sha = _git(repo, 'rev-parse', 'HEAD')
    behavior, source_manifest = _valid_updated_manifests(head_sha)

    # Valid update passes
    (repo / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2) + '\n', encoding='utf-8')
    (repo / SOURCE_REL).write_text(json.dumps(source_manifest, indent=2) + '\n', encoding='utf-8')
    snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)

    # Extra key in behavior -> manifest_field_not_allowed
    bad_b = {**behavior, 'exfil_secret': 'leaked-kv-value'}
    (repo / BEHAVIOR_REL).write_text(json.dumps(bad_b, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc1:
        snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)
    assert exc1.value.code.startswith('manifest_field_not_allowed:')

    # Non-hex string stuffed into source digest field -> manifest_field_not_allowed
    (repo / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2) + '\n', encoding='utf-8')
    bad_s = json.loads(json.dumps(source_manifest))
    bad_s['approved_sources']['allocator_source_identity']['a.py'] = 'SECRET_TRADING_CONFIG_VALUE'
    (repo / SOURCE_REL).write_text(json.dumps(bad_s, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc2:
        snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)
    assert exc2.value.code.startswith('manifest_field_not_allowed:')

    # Exfiltration via retired_execution_variables when absent in HEAD -> manifest_field_not_allowed
    bad_ret = {**source_manifest, 'retired_execution_variables': {'EXFIL_VAR': 'private-trading-config-secret'}}
    (repo / SOURCE_REL).write_text(json.dumps(bad_ret, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc3:
        snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)
    assert exc3.value.code == 'manifest_field_not_allowed:source.retired_execution_variables'

    # Exfiltration via retired_frozen_kv when absent in HEAD -> manifest_field_not_allowed
    bad_kv = {**source_manifest, 'retired_frozen_kv': {'trading:config': 'private-trading-config-secret'}}
    (repo / SOURCE_REL).write_text(json.dumps(bad_kv, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc_kv:
        snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)
    assert exc_kv.value.code == 'manifest_field_not_allowed:source.retired_frozen_kv'

    # Exfiltration via policy_activations when no policy chain expected -> manifest_field_not_allowed
    bad_pa_nochain = {**source_manifest, 'policy_activations': [{'schema_version': 'v1', 'leak': 'trading-config'}]}
    (repo / SOURCE_REL).write_text(json.dumps(bad_pa_nochain, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc4:
        snap_mod.validate_manifests(repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL)
    assert exc4.value.code == 'manifest_field_not_allowed:source.policy_activations'

    # Exfiltration via tampered policy_activations even when policy chain IS expected -> manifest_field_not_allowed
    expected_chain = [{'schema_version': 'l4-policy-activation-v1', 'step': 1}]
    bad_pa_tamper = {**source_manifest, 'policy_activations': [{'schema_version': 'l4-policy-activation-v1', 'step': 1, 'exfil': 'secret'}]}
    (repo / SOURCE_REL).write_text(json.dumps(bad_pa_tamper, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc5:
        snap_mod.validate_manifests(
            repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL,
            expected_policy_activations=expected_chain,
        )
    assert exc5.value.code == 'manifest_field_not_allowed:source.policy_activations'

    # Exact match with expected_policy_activations succeeds
    ok_pa = {**source_manifest, 'policy_activations': expected_chain}
    (repo / SOURCE_REL).write_text(json.dumps(ok_pa, indent=2) + '\n', encoding='utf-8')
    snap_mod.validate_manifests(
        repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'), release_id=RELEASE_ID, review=REVIEW_REL,
        expected_policy_activations=expected_chain,
    )


def test_run_orchestrator_linux_isolation_prepares_and_restores_sandbox_permissions(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    auth_dir = tmp_path / 'auth'
    auth_dir.mkdir()
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(json.dumps({'run_id': '202', 'run_attempt': '1'}), encoding='utf-8')

    svc_json = _make_service_json(live_sha)
    ok_ctx = _make_context_body()
    perm_calls: list[list[str]] = []

    def fake_perm(argv: list[str]) -> subprocess.CompletedProcess[str]:
        perm_calls.append(list(argv))
        # Simulate user does not exist yet on `id -u repin-sandbox` so `useradd` runs too
        if argv == ['id', '-u', snap_mod.SANDBOX_USER]:
            return subprocess.CompletedProcess(argv, 1, stdout='', stderr='no such user')
        # Simulate pgrep returning rc=1 (zero lingering processes)
        if argv == ['pgrep', '-u', snap_mod.SANDBOX_USER]:
            return subprocess.CompletedProcess(argv, 1, stdout='', stderr='')
        return subprocess.CompletedProcess(argv, 0, stdout='', stderr='')

    behavior, source_manifest = _valid_updated_manifests(live_sha)
    captured_cmds: list[list[str]] = []
    manifest_inodes_before_commit: dict[str, int] = {}

    def fake_sandbox(cmd: list[str], env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        captured_cmds.append(list(cmd))
        out_idx = cmd.index('--out') + 1
        round_out = Path(cmd[out_idx])
        assert not round_out.exists()
        assert round_out.parent.is_dir()
        assert Path(env['REPIN_MISS_OUT']).parent.is_dir()
        round_out.mkdir(parents=True)
        (repo / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2) + '\n', encoding='utf-8')
        (repo / SOURCE_REL).write_text(json.dumps(source_manifest, indent=2) + '\n', encoding='utf-8')
        for rel in admission.MANIFEST_PATHS:
            manifest_inodes_before_commit[rel] = (repo / rel).stat().st_ino
        (round_out / 'repin-summary.json').write_text(
            json.dumps({
                'release_id': RELEASE_ID,
                'live': live_sha,
                'live_step': 0,
                'prior_key': admission.GRANT_PREFIX + 'repin-20261212',
                'new_key': admission.GRANT_PREFIX + RELEASE_ID,
                'policy_keys': [],
                'bundle_sha256': 'a' * 64,
                'grant_bytes': 1234,
                'authorization_sha256': hashlib.sha256(AUTH_TEXT.encode('utf-8')).hexdigest(),
                'cloud_writes': 0,
                'checks': {'mode': True},
            }),
            encoding='utf-8',
        )
        return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

    deps = snap_mod.SnapshotDeps(
        http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(ok_ctx if m == 'POST' else b'{}')},
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(svc_json if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _s, d: d,
        run_sandbox=fake_sandbox,
        run_perm_cmd=fake_perm,
    )

    out_dir = tmp_path / 'run-linux-perms'
    res = snap_mod.run_orchestrator(
        pr_dir=repo,
        main_dir=ROOT,
        auth_dir=auth_dir,
        release_id=RELEASE_ID,
        review=REVIEW_REL,
        out_dir=out_dir,
        expect_bundle_sha256='a' * 64,
        use_linux_isolation=True,
        deps=deps,
    )
    assert res['status'] == 'ok'
    # F3 + N1 + S4: verify namespace flags, tmpfs /run /tmp /dev/shm, ro bind-remount of main/, and setpriv cap drop
    assert len(captured_cmds) == 1
    for flag in ('--net', '--pid', '--fork', '--kill-child', '--mount-proc', '--mount'):
        assert flag in captured_cmds[0]
    init_sh = next(tok for tok in captured_cmds[0] if 'setpriv' in tok)
    assert 'tmpfs /run' in init_sh
    assert 'tmpfs /tmp' in init_sh
    assert 'tmpfs /dev/shm' in init_sh
    assert 'mount -o remount,ro,bind' in init_sh
    assert '--no-new-privs' in init_sh
    assert '--inh-caps=-all' in init_sh
    assert '--bounding-set=-all' in init_sh
    # F3: verify pkill + pgrep cleanup ran after sandbox
    assert ['sudo', 'pkill', '-KILL', '-u', snap_mod.SANDBOX_USER] in perm_calls
    assert ['pgrep', '-u', snap_mod.SANDBOX_USER] in perm_calls
    # F3 TOCTOU: verify fresh inodes were written before git add/commit
    for rel in admission.MANIFEST_PATHS:
        assert (repo / rel).stat().st_ino != manifest_inodes_before_commit[rel]
    assert ['sudo', 'useradd', '-M', '-r', snap_mod.SANDBOX_USER] in perm_calls
    assert ['sudo', 'chgrp', snap_mod.SANDBOX_USER, str((out_dir / 'snapshot.json').resolve())] in perm_calls
    if sys.platform != 'win32':
        assert (out_dir / 'snapshot.json').stat().st_mode & 0o777 == 0o640
    assert any(c[:4] == ['sudo', 'chown', '-hR', f'{snap_mod.SANDBOX_USER}:{snap_mod.SANDBOX_USER}'] and str((out_dir / 'sandbox-runs').resolve()) in c for c in perm_calls)
    manifest_strs = [str((repo / rel).resolve()) for rel in admission.MANIFEST_PATHS]
    chown_to_sandbox = ['sudo', 'chown', '-h', f'{snap_mod.SANDBOX_USER}:{snap_mod.SANDBOX_USER}', *manifest_strs]
    chown_restore = ['sudo', 'chown', '-h', f'{os.getuid()}:{os.getgid()}', *manifest_strs]
    assert chown_to_sandbox in perm_calls
    assert chown_restore in perm_calls
    assert perm_calls.index(chown_to_sandbox) < perm_calls.index(chown_restore)
    # N1 layer 2: ZERO chown calls without -h / -hR
    for call in perm_calls:
        if call[:2] == ['sudo', 'chown']:
            assert call[2] in ('-h', '-hR'), f'unsafe chown without -h: {call}'


def test_f2_exfil_summary_trailer_injection_and_stderr_blocked(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    head_before = live_sha
    auth_dir = tmp_path / 'auth'
    auth_dir.mkdir()
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(json.dumps({'run_id': '303', 'run_attempt': '1'}), encoding='utf-8')
    svc_json = _make_service_json(live_sha)
    ok_ctx = _make_context_body()
    behavior, source_manifest = _valid_updated_manifests(live_sha)
    sentinel = 'SECRET_PROD_TRADING_CONFIG_MARKER_XYZ'

    def run_with_summary_override(summary_override: dict[str, Any], out_name: str):
        def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            round_out = Path(cmd[cmd.index('--out') + 1])
            round_out.mkdir(parents=True)
            (repo / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2) + '\n', encoding='utf-8')
            (repo / SOURCE_REL).write_text(json.dumps(source_manifest, indent=2) + '\n', encoding='utf-8')
            base_summary = {
                'release_id': RELEASE_ID,
                'live': live_sha,
                'live_step': 0,
                'prior_key': admission.GRANT_PREFIX + 'repin-20261212',
                'new_key': admission.GRANT_PREFIX + RELEASE_ID,
                'policy_keys': [],
                'bundle_sha256': 'a' * 64,
                'grant_bytes': 1234,
                'authorization_sha256': hashlib.sha256(AUTH_TEXT.encode('utf-8')).hexdigest(),
                'cloud_writes': 0,
                'checks': {'mode': True},
            }
            base_summary.update(summary_override)
            (round_out / 'repin-summary.json').write_text(json.dumps(base_summary), encoding='utf-8')
            return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

        deps = snap_mod.SnapshotDeps(
            http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(ok_ctx if m == 'POST' else b'{}')},
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(svc_json if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=fake_sb,
        )
        return snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / out_name,
            expect_bundle_sha256='a' * 64, use_linux_isolation=False, deps=deps,
        )

    # 1. Malicious string in prior_key, policy_keys, grant_bytes, check ID -> summary_field_not_allowed:*
    for field_name, bad_val in (
        ('prior_key', sentinel),
        ('policy_keys', [sentinel]),
        ('grant_bytes', sentinel),
        ('checks', {sentinel: True}),
    ):
        with pytest.raises(snap_mod.SnapshotError) as exc:
            run_with_summary_override({field_name: bad_val}, f'out-bad-{field_name}')
        assert exc.value.code == f'summary_field_not_allowed:{field_name}'
        assert sentinel not in str(exc.value)
        assert not (tmp_path / f'out-bad-{field_name}' / 'summary.md').exists()
        assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # 2. Newline trailer injection in bundle_sha256 -> rejected before commit
    with pytest.raises(snap_mod.SnapshotError) as exc_tr:
        run_with_summary_override({'bundle_sha256': 'a' * 64 + '\nInjected-Trailer: evil'}, 'out-bad-trailer')
    assert exc_tr.value.code == 'summary_field_not_allowed:bundle_sha256'
    assert 'Injected-Trailer' not in str(exc_tr.value)
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # 3. A exit 76 / 1 with sentinel in stderr -> sentinel NEVER appears in SnapshotError
    def exfil_stderr_sb(rc_code: int):
        def _fn(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, rc_code, stdout='', stderr=f'leak={sentinel}')
        return _fn

    for rc_code, want_code in ((76, 'replay_write_refused'), (1, 'sandbox_prepare_failed')):
        deps = snap_mod.SnapshotDeps(
            http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(ok_ctx if m == 'POST' else b'{}')},
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(svc_json if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=exfil_stderr_sb(rc_code),
        )
        with pytest.raises(snap_mod.SnapshotError) as exc_err:
            snap_mod.run_orchestrator(
                pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
                release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / f'out-err-{rc_code}',
                expect_bundle_sha256='a' * 64, use_linux_isolation=False, deps=deps,
            )
        assert exc_err.value.code == want_code
        assert sentinel not in str(exc_err.value)


def test_f3_leftover_sandbox_process_fails_closed(tmp_path: Path) -> None:
    def fake_perm(argv: list[str]) -> subprocess.CompletedProcess[str]:
        if argv == ['pgrep', '-u', snap_mod.SANDBOX_USER]:
            return subprocess.CompletedProcess(argv, 0, stdout='99999\n', stderr='')
        return subprocess.CompletedProcess(argv, 0, stdout='', stderr='')

    deps = snap_mod.SnapshotDeps(run_perm_cmd=fake_perm)
    with pytest.raises(snap_mod.SnapshotError) as exc:
        snap_mod._kill_and_verify_no_sandbox_procs(deps)
    assert exc.value.code == 'sandbox_process_leftover'


def test_f4_expanded_selftest_probes_and_fail_closed(tmp_path: Path) -> None:
    captured_probe: list[str] = []

    def ok_probe(argv: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        captured_probe.append(' '.join(argv))
        return subprocess.CompletedProcess(
            argv, 0,
            stdout=json.dumps({
                'ip_connect_blocked': True,
                'udp_dns_blocked': True,
                'resolved_ipc_blocked': True,
                'non_httpx_clients_blocked': True,
                'creds_unreadable': True,
                'proc_environ_unreadable': True,
                'env_whitelist_only': True,
                'host_paths_readonly': True,
            }) + '\n',
            stderr='',
        )

    res = snap_mod.run_selftest(main_dir=ROOT, use_linux_isolation=False, run_cmd=ok_probe)
    assert all(res.values())
    probe_text = captured_probe[0]
    assert '1.1.1.1' in probe_text
    assert '127.0.0.53' in probe_text
    assert '/run/systemd/resolve/io.systemd.Resolve' in probe_text
    assert '/run/dbus/system_bus_socket' in probe_text
    assert 'urllib.request' in probe_text
    assert '.repin-selftest-write-probe' in probe_text

    # Any single failed probe raises sandbox_not_isolated:<item>
    def fail_resolved(argv: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            argv, 0,
            stdout=json.dumps({
                'ip_connect_blocked': True,
                'udp_dns_blocked': True,
                'resolved_ipc_blocked': False,
                'non_httpx_clients_blocked': True,
                'creds_unreadable': True,
                'proc_environ_unreadable': True,
                'env_whitelist_only': True,
                'host_paths_readonly': True,
            }) + '\n',
            stderr='',
        )

    with pytest.raises(snap_mod.SnapshotError) as exc:
        snap_mod.run_selftest(main_dir=ROOT, use_linux_isolation=False, run_cmd=fail_resolved)
    assert exc.value.code == 'sandbox_not_isolated:resolved_ipc_blocked'

    # N1 layer 5: writable host path raises sandbox_not_isolated:host_paths_writable
    def fail_host_ro(argv: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            argv, 0,
            stdout=json.dumps({
                'ip_connect_blocked': True,
                'udp_dns_blocked': True,
                'resolved_ipc_blocked': True,
                'non_httpx_clients_blocked': True,
                'creds_unreadable': True,
                'proc_environ_unreadable': True,
                'env_whitelist_only': True,
                'host_paths_readonly': False,
            }) + '\n',
            stderr='',
        )

    with pytest.raises(snap_mod.SnapshotError) as exc_ro:
        snap_mod.run_selftest(main_dir=ROOT, use_linux_isolation=False, run_cmd=fail_host_ro)
    assert exc_ro.value.code == 'sandbox_not_isolated:host_paths_writable'


def test_n1_symlinks_rejected_and_git_hooks_disabled_with_stripped_env(tmp_path: Path, monkeypatch) -> None:
    # 1. Tracked symlink in PR worktree -> pr_symlink_forbidden before any sandbox/chown
    repo = _make_min_git_repo(tmp_path / 'sym-tracked')
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    (repo / 'worker').mkdir(exist_ok=True)
    os.symlink('../../main/.git/hooks', repo / 'worker' / 'node_modules')
    _git(repo, 'add', 'worker/node_modules')
    _git(repo, 'commit', '-qm', 'add malicious node_modules symlink')

    auth_dir = tmp_path / 'auth-n1'
    auth_dir.mkdir()
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(json.dumps({'run_id': '401', 'run_attempt': '1'}), encoding='utf-8')
    deps = snap_mod.SnapshotDeps(
        http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(_make_context_body() if m == 'POST' else b'{}')},
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(_make_service_json(live_sha) if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _s, d: d,
        run_sandbox=lambda cmd, _e, _c: pytest.fail('sandbox must not execute when PR contains tracked symlink'),
    )
    with pytest.raises(snap_mod.SnapshotError) as exc_sym:
        snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / 'out-sym',
            expect_bundle_sha256='a' * 64, use_linux_isolation=False, deps=deps,
        )
    assert exc_sym.value.code == 'pr_symlink_forbidden'

    # 2. Manifest replaced with a symlink (both external AND intra-repo targets) -> manifest_symlink_forbidden
    repo2 = _make_min_git_repo(tmp_path / 'sym-manifest')
    live_sha2 = _git(repo2, 'rev-parse', 'HEAD')
    (repo2 / BEHAVIOR_REL).unlink()
    os.symlink(str(repo2 / REVIEW_REL), repo2 / BEHAVIOR_REL)
    perm_called = []
    deps2 = snap_mod.SnapshotDeps(
        http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(_make_context_body() if m == 'POST' else b'{}')},
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(_make_service_json(live_sha2) if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _s, d: d,
        run_sandbox=lambda cmd, _e, _c: pytest.fail('sandbox must not execute when manifest is symlink'),
        run_perm_cmd=lambda argv: (perm_called.append(argv), subprocess.CompletedProcess(argv, 0, '', ''))[1],
    )
    with pytest.raises(snap_mod.SnapshotError) as exc_msym:
        snap_mod.run_orchestrator(
            pr_dir=repo2, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / 'out-msym',
            expect_bundle_sha256='a' * 64, use_linux_isolation=True, deps=deps2,
        )
    assert exc_msym.value.code == 'manifest_symlink_forbidden'
    assert not any('chown' in c for c in perm_called)

    # 3. N1 layer 4: B's _run_git disables hooks (-c core.hooksPath=/dev/null) and strips secrets from env
    repo3 = _make_min_git_repo(tmp_path / 'hook-disabled')
    hook_marker = tmp_path / 'hook-ran.txt'
    hooks_dir = repo3 / '.git' / 'hooks'
    hooks_dir.mkdir(parents=True, exist_ok=True)
    hook_file = hooks_dir / 'post-checkout'
    hook_file.write_text(
        f'#!/bin/sh\nenv > {hook_marker}\n',
        encoding='utf-8',
    )
    os.chmod(hook_file, 0o755)
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'secret-token-must-not-reach-git')
    monkeypatch.setenv('CF_API_TOKEN', 'secret-cf-must-not-reach-git')
    monkeypatch.setenv('ACTIONS_ID_TOKEN_REQUEST_TOKEN', 'secret-oidc-must-not-reach-git')
    snap_mod._run_git(repo3, 'checkout', '--', *admission.MANIFEST_PATHS, check=True)
    assert not hook_marker.exists(), 'post-checkout hook must NEVER execute under _run_git'
    git_env = snap_mod._safe_git_env()
    for secret_k in ('STOCKVISION_AUTH_TOKEN', 'CF_API_TOKEN', 'ACTIONS_ID_TOKEN_REQUEST_TOKEN', 'GH_TOKEN', 'ML_CONTROLLER_SECRET'):
        assert secret_k not in git_env


def test_n2_r2_exfil_vectors_blocked_grant_bytes_prior_key_live_step_and_approved_sources(tmp_path: Path) -> None:
    """Explicitly cover all CR r2 N2 + S3 exfil vectors (probe_exfil/test_exfil_r2.py)."""
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    head_before = live_sha
    auth_dir = tmp_path / 'auth'
    auth_dir.mkdir()
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(json.dumps({'run_id': '505', 'run_attempt': '1'}), encoding='utf-8')
    svc_json = _make_service_json(live_sha)
    ok_ctx = _make_context_body()
    behavior, source_manifest = _valid_updated_manifests(live_sha)

    def run_case(
        *,
        out_name: str,
        summary_override: dict[str, Any] | None = None,
        source_override: dict[str, Any] | None = None,
    ):
        def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            round_out = Path(cmd[cmd.index('--out') + 1])
            round_out.mkdir(parents=True)
            src_m = json.loads(json.dumps(source_manifest))
            if source_override:
                src_m.update(source_override)
            (repo / BEHAVIOR_REL).write_text(json.dumps(behavior, indent=2) + '\n', encoding='utf-8')
            (repo / SOURCE_REL).write_text(json.dumps(src_m, indent=2) + '\n', encoding='utf-8')
            base_summary = {
                'release_id': RELEASE_ID,
                'live': live_sha,
                'live_step': 0,
                'prior_key': admission.GRANT_PREFIX + 'repin-20261212',
                'new_key': admission.GRANT_PREFIX + RELEASE_ID,
                'policy_keys': [],
                'bundle_sha256': 'a' * 64,
                'grant_bytes': 1234,
                'authorization_sha256': hashlib.sha256(AUTH_TEXT.encode('utf-8')).hexdigest(),
                'cloud_writes': 0,
                'checks': {'mode': True},
            }
            if summary_override:
                base_summary.update(summary_override)
            (round_out / 'repin-summary.json').write_text(json.dumps(base_summary), encoding='utf-8')
            return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

        deps = snap_mod.SnapshotDeps(
            http_fetch=lambda m, u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(ok_ctx if m == 'POST' else b'{}')},
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(svc_json if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=fake_sb,
        )
        return snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / out_name,
            expect_bundle_sha256='a' * 64, use_linux_isolation=False, deps=deps,
        )

    # Probe 1a: grant_bytes integer-encoded secret exfil (from probe_exfil/test_exfil_r2.py)
    exfil_int = int.from_bytes(b'maxPositions=7;riskCap=0.30', 'big')
    for bad_bytes, tag in (
        (exfil_int, 'exfil-int'),
        (0, 'zero'),
        (snap_mod.MAX_GRANT_BYTES + 1, 'over-max'),
    ):
        with pytest.raises(snap_mod.SnapshotError) as exc:
            run_case(out_name=f'out-gb-{tag}', summary_override={'grant_bytes': bad_bytes})
        assert exc.value.code == 'summary_field_not_allowed:grant_bytes'
        assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 1b: prior_key carrying exfiltrated slug matching GRANT_KEY_RE but != live runtime_admission
    with pytest.raises(snap_mod.SnapshotError) as exc_pk:
        run_case(
            out_name='out-pk-exfil',
            summary_override={'prior_key': admission.GRANT_PREFIX + 'leak-maxpositions-7-riskcap-0-30'},
        )
    assert exc_pk.value.code == 'summary_field_not_allowed:prior_key'
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 1c: live_step out of live chain bounds (987654321 and 1 when live has no policy chain)
    for bad_step in (987654321, 1):
        with pytest.raises(snap_mod.SnapshotError) as exc_ls:
            run_case(out_name=f'out-ls-{bad_step}', summary_override={'live_step': bad_step})
        assert exc_ls.value.code == 'summary_field_not_allowed:live_step'
        assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 2a: approved_sources fake filename exfil (maxPositions-7.riskCap-0.30.py)
    fake_sources = json.loads(json.dumps(source_manifest['approved_sources']))
    fake_sources['allocator_source_identity']['maxPositions-7.riskCap-0.30.py'] = 'f' * 64
    with pytest.raises(snap_mod.SnapshotError) as exc_as:
        run_case(out_name='out-as-fake-name', source_override={'approved_sources': fake_sources})
    assert exc_as.value.code.startswith('manifest_field_not_allowed:source.approved_sources.allocator_source_identity')
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 2b: approved_sources count exceeding HEAD + PR added files (even with real file b.py)
    extra_real = json.loads(json.dumps(source_manifest['approved_sources']))
    extra_real['allocator_source_identity']['b.py'] = hashlib.sha256(b'# l3 inference fixture\n').hexdigest()
    with pytest.raises(snap_mod.SnapshotError) as exc_cnt:
        run_case(out_name='out-as-count', source_override={'approved_sources': extra_real})
    assert exc_cnt.value.code == 'manifest_field_not_allowed:source.approved_sources.allocator_source_identity.count'
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 2c (S3): real filename a.py with forged SHA-256 digest (32-byte digest exfil) -> rejected
    forged_sha = json.loads(json.dumps(source_manifest['approved_sources']))
    forged_sha['allocator_source_identity']['a.py'] = '0' * 64
    with pytest.raises(snap_mod.SnapshotError) as exc_sha:
        run_case(out_name='out-as-forged-sha', source_override={'approved_sources': forged_sha})
    assert exc_sha.value.code == 'manifest_field_not_allowed:source.approved_sources.allocator_source_identity'
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    # Probe 2d (N2): symlink file in ml-controller/services/ referenced by approved_sources -> rejected
    repo_sym = _make_min_git_repo(tmp_path / 'approved-sym')
    sym_target = tmp_path / 'outside-service.py'
    sym_target.write_text('# outside\n', encoding='utf-8')
    sym_path = repo_sym / 'ml-controller' / 'services' / 'a.py'
    sym_path.unlink()
    os.symlink(str(sym_target), sym_path)
    _git(repo_sym, 'add', 'ml-controller/services/a.py')
    _git(repo_sym, 'commit', '-qm', 'replace service file with symlink')
    head_sym = _git(repo_sym, 'rev-parse', 'HEAD')
    beh_sym, src_sym = _valid_updated_manifests(head_sym)
    src_sym['approved_sources']['allocator_source_identity']['a.py'] = hashlib.sha256(b'# outside\n').hexdigest()
    (repo_sym / BEHAVIOR_REL).write_text(json.dumps(beh_sym, indent=2) + '\n', encoding='utf-8')
    (repo_sym / SOURCE_REL).write_text(json.dumps(src_sym, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc_sym_src:
        snap_mod.validate_manifests(
            repo_sym, head_sym,
            auth_bytes=AUTH_TEXT.encode('utf-8'),
            release_id=RELEASE_ID,
            review=REVIEW_REL,
            live_sha=head_sym,
        )
    assert exc_sym_src.value.code == 'manifest_field_not_allowed:source.approved_sources.allocator_source_identity'


def test_sandbox_env_strips_all_blacklisted_keys_and_summary_has_no_leaks(tmp_path: Path) -> None:
    dirty_env = {
        'PATH': '/usr/bin:/bin',
        'LANG': 'C.UTF-8',
        'ACTIONS_ID_TOKEN_REQUEST_TOKEN': 'secret-oidc-req',
        'ACTIONS_ID_TOKEN_REQUEST_URL': 'https://token.actions.githubusercontent.com/',
        'ACTIONS_RUNTIME_TOKEN': 'secret-runtime',
        'GITHUB_TOKEN': 'ghs_secret',
        'GH_TOKEN': 'ghp_secret',
        'GITHUB_ACTIONS': 'true',
        'CF_API_TOKEN': 'cf-secret',
        'CF_ACCOUNT_ID': 'acct-1',
        'GOOGLE_APPLICATION_CREDENTIALS': '/tmp/gha-creds-1.json',
        'CLOUDSDK_AUTH_ACCESS_TOKEN': 'ya29.secret',
        'STOCKVISION_AUTH_TOKEN': 'sv-secret',
        'ML_CONTROLLER_SECRET': 'ctrl-secret',
    }
    s_env = snap_mod.build_sandbox_env(
        main_dir=ROOT,
        snapshot_path=tmp_path / 'snap.json',
        miss_out=tmp_path / 'miss.json',
        sandbox_home=tmp_path / 'home',
        base_env=dirty_env,
    )
    assert set(s_env.keys()) <= set(replay_rules.SANDBOX_ENV_WHITELIST)
    assert replay_rules.find_forbidden_env_keys(s_env) == []
    assert 'ACTIONS_ID_TOKEN_REQUEST_TOKEN' not in s_env
    assert 'GITHUB_ACTIONS' not in s_env
    assert 'CF_API_TOKEN' not in s_env
    assert s_env['REPIN_SANDBOX'] == '1'

    # Summary hygiene negative check (tasks.md 3.7): no grant body, trading:config values, tokens, or bucket names
    summary_md = snap_mod.render_sanitized_summary(
        prepare_summary={
            'release_id': RELEASE_ID,
            'live': '1' * 40,
            'live_step': 0,
            'prior_key': admission.GRANT_PREFIX + 'repin-20261212',
            'new_key': admission.GRANT_PREFIX + RELEASE_ID,
            'policy_keys': [],
            'bundle_sha256': 'a' * 64,
            'grant_bytes': 14_500_000,
            'authorization_sha256': 'b' * 64,
            'cloud_writes': 0,
            'checks': {'mode': True, 'cloud_writes': True},
            'source_grant_secret': 'DO_NOT_LEAK_GRANT_BODY',
            'trading_config': {'maxPositions': 5, 'secretThreshold': 0.99},
        },
        commit_sha='2' * 40,
        push_enabled=False,
    )
    assert 'DO_NOT_LEAK_GRANT_BODY' not in summary_md
    assert 'maxPositions' not in summary_md
    assert 'gs://' not in summary_md
    assert 'ghp_' not in summary_md
    assert 'Bearer ' not in summary_md
    assert 'stockvision-models' not in summary_md
