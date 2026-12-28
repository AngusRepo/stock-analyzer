"""Unit tests for ci/repin_snapshot.py and ci/repin_replay/ (Card #192 PR-1 + PR A G1/G2/§5).

Covers:
- SA Decisions D1–D4 test matrix R1–R13 (real subprocess execution of sitecustomize.py & gcloud shim)
- G1: 2x sandbox A bundle build verified directly by B (hash equality, mismatch, symlink refusal)
- G2: Full B-side recomputation of EVERY manifest field + per-field mutation matrix (including
  production_baseline_source, production_baseline_receipt_checksum, prior_approval_checksum,
  prior_configuration_checksum, execution_owner_version on both manifests, approved_sources
  [wrong sha / missing file / extra file / swapped real file], retired_execution_variables &
  retired_frozen_kv [actual retirement pass + mismatch + spurious], policy_activations, fixed fields)
- §5.1 commit trailers (Repin-Head, Repin-Release-Id) & §5.3 factual-only summary (no templates/leaks)
- Existing F2/F3/F4/N1/N2 security invariants
Zero cloud or network calls.
"""
from __future__ import annotations

import base64
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any
from urllib.parse import quote

import pytest

ROOT = Path(__file__).resolve().parents[2]
REPLAY_DIR = ROOT / 'ci' / 'repin_replay'
GCLOUD_SHIM = REPLAY_DIR / 'bin' / 'gcloud'
for _entry in (
    str(ROOT / 'ci'),
    str(REPLAY_DIR),
    str(ROOT / 'tools'),
    str(ROOT / 'tools' / 'release'),
    str(ROOT / 'ml-controller'),
):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import release_admission as admission  # noqa: E402
import repin_snapshot as snap_mod  # noqa: E402
import repin_static  # noqa: E402
import rules as replay_rules  # noqa: E402
from services.active8_paper_admission import runtime_configuration_identity  # noqa: E402
from services.paired_native_runtime import KV_READ_POLICY  # noqa: E402
from services.paired_nav_execution_environment import execution_policy  # noqa: E402
from services.paired_nav_journal import digest as main_digest  # noqa: E402

WORKER_HOST = 'worker.stockvision.example.com'
CONTROLLER_HOST = 'ml-controller.stockvision.example.com'
CONTEXT_URL = f'https://{WORKER_HOST}/api/internal/paper-native/context'
BEHAVIOR_REL, SOURCE_REL = admission.MANIFEST_PATHS
RELEASE_ID = 'repin-20261216'
PRIOR_RELEASE_ID = 'repin-20261212'
PRIOR_KEY = admission.GRANT_PREFIX + PRIOR_RELEASE_ID
AUTH_TEXT = f'go，{RELEASE_ID} re-pin (Recommended)'
REVIEW_REL = 'output/grant-release-cd-automation-20261213/review.md'
BUNDLE_SHA = 'a' * 64
RECEIPT_CHECKSUM = '7' * 64
SECRET_CONFIG_SENTINEL = 'SUPER_SECRET_TRADING_CONFIG_VALUE_999'


def _dump_manifest(value: Any) -> str:
    """Same serialization as `release_admission.new_grant()`."""
    return json.dumps(value, indent=2, ensure_ascii=False) + '\n'


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode('ascii')


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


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
        'frozen_kv': frozen_kv if frozen_kv is not None else {'trading:config': json.dumps({'v': 1})},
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
        'controller_url': f'https://{controller_host}',
        'controller_host': controller_host,
        'worker_url': f'https://{worker_host}',
        'worker_host': worker_host,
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
    assert ts.endswith('Z') and len(ts.split('.')[-1]) == 4
    observed_dt = datetime.fromisoformat(ts.replace('Z', '+00:00'))
    assert before - timedelta(seconds=1) <= observed_dt <= after + timedelta(seconds=1)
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
    body_t0 = _make_context_body(observed_at='2026-12-13T00:00:00.000Z', frozen_kv={'k': '"v1"'})
    body_t1_same = _make_context_body(observed_at='2026-12-13T00:09:12.456Z', frozen_kv={'k': '"v1"'})
    body_t1_drifted = _make_context_body(observed_at='2026-12-13T00:09:12.456Z', frozen_kv={'k': '"v2"'})

    snapshot = {
        'worker_host': WORKER_HOST,
        'controller_host': CONTROLLER_HOST,
        'http': {
            f'http:POST:{CONTEXT_URL}': {'status': 200, 'headers': {}, 'body_b64': _b64(body_t0)},
        },
        'gcloud': {},
    }
    deps_same = snap_mod.SnapshotDeps(
        http_fetch=lambda _m, _u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(body_t1_same)},
    )
    snap_mod.verify_no_drift(snapshot, deps_same)

    deps_drift = snap_mod.SnapshotDeps(
        http_fetch=lambda _m, _u, _h: {'status': 200, 'headers': {}, 'body_b64': _b64(body_t1_drifted)},
    )
    with pytest.raises(snap_mod.SnapshotError) as excinfo:
        snap_mod.verify_no_drift(snapshot, deps_drift)
    assert excinfo.value.code == 'live_drift_during_repin'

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
    assert val1 != val2
    snap_text = snap_path.read_text(encoding='utf-8')
    assert 'secrets versions access' not in snap_text
    assert val1 not in snap_text
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['secrets', 'versions', 'access', 'latest']}, json.loads(snap_text)) is False


# ---------------------------------------------------------------------------
# Realistic G1 + G2 fixture builders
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


def _make_min_git_repo(
    tmp_path: Path,
    *,
    retired_vars: dict[str, Any] | None = None,
    retired_frozen_kv: dict[str, Any] | None = None,
    live_policy_keys: list[str] | None = None,
) -> Path:
    """Create a temp git repo with full G1/G2 static AST modules + manifests."""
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
    a2_content = '# allocator fixture 2\n'
    b_content = '# l3 inference fixture\n'
    extra_real = '# another real service file\n'
    p1_content = '# native pipeline fixture\n'

    alloc_mod = (
        'from pathlib import Path\n'
        'def allocator_runtime_source_identity() -> dict[str, str]:\n'
        '    import hashlib\n'
        '    base = Path(__file__).parent\n'
        "    names = ('a.py', 'a2.py')\n"
        '    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in names}\n'
    )
    rec_mod = (
        'import hashlib\n'
        'from pathlib import Path\n'
        'def recommendation_source_identity() -> dict[str, str]:\n'
        '    base = Path(__file__).parent\n'
        "    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in ('b.py',)}\n"
    )
    cert = {
        'schema_version': 'allocator-source-equivalence-v1',
        'scope': 'frozen_allocation_economics_unchanged',
        'policy_source_identity': {'a.py': '1' * 64, 'a2.py': '2' * 64},
        'runtime_source_identity': {'a.py': '3' * 64, 'a2.py': '4' * 64},
    }
    sandbox_mod = (
        'import hashlib\n'
        'from pathlib import Path\n'
        'def native_execution_identity(runner: Path | None = None) -> str:\n'
        "    return 'native-paper-v1:' + digest({\n"
        "        'bundle': hashlib.sha256(runner.read_bytes()).hexdigest(),\n"
        "        'private_host': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),\n"
        "        'pipeline': {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()\n"
        "            for name in ('p1.py',)},\n"
        '    })\n'
    )
    rv_literal = repr(retired_vars if retired_vars is not None else {'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'})
    rfk_literal = repr(retired_frozen_kv if retired_frozen_kv is not None else {'ml:config.debate_max_rounds': None})
    retired_mod = (
        f'RETIRED_EXECUTION_VARIABLES = {rv_literal}\n'
        f'RETIRED_FROZEN_KV = {rfk_literal}\n'
    )

    write('ml-controller/services/a.py', a_content)
    write('ml-controller/services/a2.py', a2_content)
    write('ml-controller/services/b.py', b_content)
    write('ml-controller/services/extra_real.py', extra_real)
    write('ml-controller/services/p1.py', p1_content)
    write('ml-controller/services/paired_nav_collection.py', alloc_mod)
    write('ml-controller/services/paired_nav_recommendation_path.py', rec_mod)
    write('ml-controller/services/allocator_source_equivalence.json', json.dumps(cert, indent=2) + '\n')
    write('ml-controller/services/native_paper_sandbox.py', sandbox_mod)
    write('ml-controller/services/strategy_nav_runtime_approval.py', retired_mod)

    a_sha = _sha(a_content.encode('utf-8'))
    a2_sha = _sha(a2_content.encode('utf-8'))
    b_sha = _sha(b_content.encode('utf-8'))

    behavior: dict[str, Any] = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': 'native-paper-v1:' + '1' * 64,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': 'old-auth',
        'review': REVIEW_REL,
        'runtime_admission': PRIOR_KEY,
    }
    if live_policy_keys:
        behavior['policy_runtime_admissions'] = list(live_policy_keys)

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
            'allocator_source_identity': {'a.py': a_sha, 'a2.py': a2_sha},
            'l3_inference_source_identity': {'b.py': b_sha},
        },
        'execution_owner_version': 'native-paper-v1:' + '1' * 64,
        'review': REVIEW_REL,
    }
    write(BEHAVIOR_REL, _dump_manifest(behavior))
    write(SOURCE_REL, _dump_manifest(source_manifest))
    write(REVIEW_REL, '# review\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-qm', 'initial')
    return repo


def _make_g2_world(
    repo: Path,
    live_sha: str,
    *,
    bundle_sha: str = BUNDLE_SHA,
    context_variables: dict[str, Any] | None = None,
    context_frozen_kv: dict[str, Any] | None = None,
    prior_variables: dict[str, Any] | None = None,
    prior_frozen_kv: dict[str, Any] | None = None,
    tamper_prior_checksum: bool = False,
    live_policy_grants: dict[str, dict[str, Any]] | None = None,
    expected_policy_keys: list[str] | None = None,
    expected_policy_activations: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build consistent snapshot HTTP responses + exact expected manifests using main's real functions."""
    head_sha = _git(repo, 'rev-parse', 'HEAD')
    trading_config = {'maxPositions': 5, 'secretMarker': SECRET_CONFIG_SENTINEL}
    risk_config = {'maxDrawdown': 0.15, 'secretMarker': SECRET_CONFIG_SENTINEL}

    ctx_vars = context_variables if context_variables is not None else {'PAPER_MODE': 'native'}
    ctx_fkv = context_frozen_kv if context_frozen_kv is not None else {'trading:config': json.dumps({'v': 1})}
    ctx_bytes = _make_context_body(variables=ctx_vars, frozen_kv=ctx_fkv)
    ctx_obj = json.loads(ctx_bytes.decode('utf-8'))

    approved_sources = repin_static.static_source_identities(repo, head_sha)
    native_parts = repin_static.static_native_execution_parts(repo, head_sha, bundle_sha256=bundle_sha)
    expected_owner = 'native-paper-v1:' + main_digest(native_parts)

    # Prior grant's configuration matches live KV/Worker context (using old owner + prior variables/frozen_kv)
    prior_ctx_obj = deepcopy(ctx_obj)
    if prior_variables is not None:
        prior_ctx_obj['variables'] = deepcopy(prior_variables)
    if prior_frozen_kv is not None:
        prior_ctx_obj['frozen_kv'] = deepcopy(prior_frozen_kv)

    prior_policy = execution_policy({
        'schema_version': 'paired-nav-execution-environment-v1',
        'execution_owner_version': 'native-paper-v1:' + '1' * 64,
        'account_id': 1,
        'kv_read_policy': deepcopy(KV_READ_POLICY),
        'source_context': prior_ctx_obj,
    })
    prior_cfg = {
        'trading_config': deepcopy(trading_config),
        'risk_config': deepcopy(risk_config),
        'allocator_source_identity': {'a.py': '0' * 64, 'a2.py': '0' * 64},
        'l3_inference_source_identity': {'b.py': '0' * 64},
        'native_execution_policy': prior_policy,
    }
    prior_grant: dict[str, Any] = {
        'schema_version': 'active8-paper-runtime-approval-v1',
        'scope': 'paper',
        'approved': True,
        'efficacy_status': 'unproven',
        'maturity_transfer': False,
        'configuration': prior_cfg,
    }
    prior_approval_checksum = main_digest(prior_grant)
    prior_grant['approval_checksum'] = ('f' * 64) if tamper_prior_checksum else prior_approval_checksum
    prior_config_checksum = main_digest(runtime_configuration_identity(prior_cfg))

    # Recompute retired expectations matching PR's AST tables
    pr_rv, pr_rfk = repin_static.static_retired_constants(repo, head_sha)
    cur_policy = execution_policy({
        'schema_version': 'paired-nav-execution-environment-v1',
        'execution_owner_version': expected_owner,
        'account_id': 1,
        'kv_read_policy': deepcopy(KV_READ_POLICY),
        'source_context': deepcopy(ctx_obj),
    })
    cur_vars = dict(cur_policy['variables'])
    p_vars = dict(prior_policy['variables'])
    for k, v in pr_rv.items():
        if p_vars.get(k) == v and cur_vars.get(k) == v:
            del cur_vars[k]
    retired_vars_exp = {k: v for k, v in pr_rv.items() if p_vars.get(k) == v and k not in cur_vars}

    cur_fkv = dict(cur_policy.get('frozen_kv') or {})
    p_fkv = dict(prior_policy.get('frozen_kv') or {})
    for k, v in pr_rfk.items():
        if k in p_fkv and p_fkv[k] == v and k in cur_fkv and cur_fkv[k] == v:
            del cur_fkv[k]
    retired_fkv_exp = {k: v for k, v in pr_rfk.items() if k in p_fkv and p_fkv[k] == v and k not in cur_fkv}

    behavior: dict[str, Any] = {
        'schema_version': 'native-paper-behavior-release-v1',
        'execution_owner_version': expected_owner,
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'efficacy_status': 'unproven',
        'authorization': AUTH_TEXT,
        'review': REVIEW_REL,
        'runtime_admission': admission.GRANT_PREFIX + RELEASE_ID,
    }
    if expected_policy_keys:
        behavior['policy_runtime_admissions'] = list(expected_policy_keys)

    source_manifest: dict[str, Any] = {
        'schema_version': 'strategy-nav-source-release-v1',
        'scope': 'paper',
        'source_equivalence': False,
        'maturity_transfer': False,
        'production_baseline_verified': True,
        'production_baseline_source': live_sha,
        'production_baseline_receipt_checksum': RECEIPT_CHECKSUM,
        'prior_approval_checksum': prior_approval_checksum,
        'prior_configuration_checksum': prior_config_checksum,
        'approved_sources': approved_sources,
        'execution_owner_version': expected_owner,
        'review': REVIEW_REL,
    }
    if retired_vars_exp:
        source_manifest['retired_execution_variables'] = retired_vars_exp
    if retired_fkv_exp:
        source_manifest['retired_frozen_kv'] = retired_fkv_exp
    if expected_policy_activations is not None:
        source_manifest['policy_activations'] = deepcopy(expected_policy_activations)

    kv_base = 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/'
    kv_store: dict[str, tuple[int, Any]] = {
        PRIOR_KEY: (200, prior_grant),
        'trading:risk_config': (200, risk_config),
        'trading:config': (200, trading_config),
    }
    if live_policy_grants:
        for pk, pg in live_policy_grants.items():
            kv_store[pk] = (200, pg)

    def fake_http(method: str, url: str, _headers: dict[str, str] | None) -> dict[str, Any]:
        if method == 'POST' and url == CONTEXT_URL:
            return {'status': 200, 'headers': {}, 'body_b64': _b64(ctx_bytes)}
        if url == f'https://{CONTROLLER_HOST}/health':
            return {'status': 200, 'headers': {}, 'body_b64': _b64(json.dumps({'provenance': {'sourceSha': live_sha}}).encode())}
        if url == f'https://{CONTROLLER_HOST}/research_validation/production_bundle':
            body = {'status': 'PASS', 'source_receipt_checksum': RECEIPT_CHECKSUM}
            return {'status': 200, 'headers': {}, 'body_b64': _b64(json.dumps(body).encode())}
        if url == f'https://{WORKER_HOST}/api/admin/config?fresh=1':
            return {'status': 200, 'headers': {}, 'body_b64': _b64(json.dumps(trading_config).encode())}
        if url.startswith(kv_base):
            from urllib.parse import unquote
            k = unquote(url[len(kv_base):])
            if k in kv_store:
                st, val = kv_store[k]
                return {'status': st, 'headers': {}, 'body_b64': _b64(json.dumps(val).encode())}
            return {'status': 404, 'headers': {}, 'body_b64': _b64(b'not found')}
        return {'status': 200, 'headers': {}, 'body_b64': _b64(b'{}')}

    expected_fields = {
        'live_sha': live_sha,
        'live_step': 0,
        'prior_key': PRIOR_KEY,
        'live_candidates': [PRIOR_KEY],
        'release_id': RELEASE_ID,
        'runtime_admission': admission.GRANT_PREFIX + RELEASE_ID,
        'review': REVIEW_REL,
        'auth_bytes': AUTH_TEXT.encode('utf-8'),
        'execution_owner_version': expected_owner,
        'production_baseline_source': live_sha,
        'production_baseline_receipt_checksum': RECEIPT_CHECKSUM,
        'prior_approval_checksum': prior_approval_checksum,
        'prior_configuration_checksum': prior_config_checksum,
        'approved_sources': approved_sources,
        'retired_execution_variables': retired_vars_exp,
        'retired_frozen_kv': retired_fkv_exp,
        'policy_keys': list(expected_policy_keys or []),
        'policy_activations': expected_policy_activations,
    }

    return {
        'fake_http': fake_http,
        'svc_json': _make_service_json(live_sha),
        'behavior': behavior,
        'source_manifest': source_manifest,
        'expected_fields': expected_fields,
        'prior_grant': prior_grant,
    }


def _make_auth_dir(tmp_path: Path, name: str = 'auth', run_id: str = '202') -> Path:
    auth_dir = tmp_path / name
    auth_dir.mkdir(parents=True, exist_ok=True)
    (auth_dir / 'authorization.txt').write_bytes(AUTH_TEXT.encode('utf-8'))
    (auth_dir / 'approval.json').write_text(
        json.dumps({'run_id': run_id, 'run_attempt': '1', 'release_id': RELEASE_ID}),
        encoding='utf-8',
    )
    return auth_dir


def _make_prepare_summary(live_sha: str, *, policy_keys: list[str] | None = None, live_step: int = 0, prior_key: str = PRIOR_KEY) -> dict[str, Any]:
    return {
        'release_id': RELEASE_ID,
        'live': live_sha,
        'live_step': live_step,
        'prior_key': prior_key,
        'new_key': admission.GRANT_PREFIX + RELEASE_ID,
        'policy_keys': list(policy_keys or []),
        'bundle_sha256': BUNDLE_SHA,
        'grant_bytes': 1234,
        'authorization_sha256': _sha(AUTH_TEXT.encode('utf-8')),
        'cloud_writes': 0,
        'checks': {'mode': True, 'cloud_writes': True},
    }


# ---------------------------------------------------------------------------
# G1: 2x sandbox A bundle build verified directly by B
# ---------------------------------------------------------------------------

def test_g1_sandbox_bundle_twice_hashes_both_files_in_b_and_rejects_mismatch_or_symlink(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    bundle_bytes = b'// deterministic native-paper bundle\nmodule.exports = { ok: 1 };\n'
    expected_sha = _sha(bundle_bytes)
    seen_runs: list[list[str]] = []

    def ok_sandbox(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        seen_runs.append(list(cmd))
        out_dir = Path(cmd[cmd.index('--out') + 1])
        bdir = out_dir / 'bundle'
        bdir.mkdir(parents=True, exist_ok=True)
        (bdir / 'native-paper.cjs').write_bytes(bundle_bytes)
        # Even if A prints a forged bundle_sha256 on stdout, B MUST ignore stdout and hash the file itself!
        return subprocess.CompletedProcess(cmd, 0, stdout='{"bundle_sha256":"' + 'f' * 64 + '"}\n', stderr='')

    gh_out = tmp_path / 'gh-out.txt'
    res = snap_mod.run_sandbox_bundle_twice(
        pr_dir=repo,
        main_dir=ROOT,
        out_dir=tmp_path / 'bnd-ok',
        github_output=gh_out,
        use_linux_isolation=False,
        deps=snap_mod.SnapshotDeps(run_sandbox=ok_sandbox),
    )
    assert len(seen_runs) == 2
    assert res == {'status': 'ok', 'bundle_sha256': expected_sha, 'runs': 2}
    assert (tmp_path / 'bnd-ok' / 'bundle.sha256').read_text(encoding='utf-8').strip() == expected_sha
    assert f'bundle_sha256={expected_sha}\n' in gh_out.read_text(encoding='utf-8')

    # Nondeterministic run 1 != run 2 -> bundle_sha_ci_mismatch
    counter = {'n': 0}

    def drift_sandbox(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        counter['n'] += 1
        out_dir = Path(cmd[cmd.index('--out') + 1])
        bdir = out_dir / 'bundle'
        bdir.mkdir(parents=True, exist_ok=True)
        (bdir / 'native-paper.cjs').write_bytes(f'// run {counter["n"]}\n'.encode('utf-8'))
        return subprocess.CompletedProcess(cmd, 0, stdout='', stderr='')

    with pytest.raises(snap_mod.SnapshotError) as exc_drift:
        snap_mod.run_sandbox_bundle_twice(
            pr_dir=repo,
            main_dir=ROOT,
            out_dir=tmp_path / 'bnd-drift',
            use_linux_isolation=False,
            deps=snap_mod.SnapshotDeps(run_sandbox=drift_sandbox),
        )
    assert exc_drift.value.code == 'bundle_sha_ci_mismatch'

    # Symlink output at native-paper.cjs -> sandbox_bundle_symlink_forbidden
    outside = tmp_path / 'outside.cjs'
    outside.write_bytes(bundle_bytes)

    def sym_sandbox(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        out_dir = Path(cmd[cmd.index('--out') + 1])
        bdir = out_dir / 'bundle'
        bdir.mkdir(parents=True, exist_ok=True)
        os.symlink(str(outside), bdir / 'native-paper.cjs')
        return subprocess.CompletedProcess(cmd, 0, stdout='', stderr='')

    with pytest.raises(snap_mod.SnapshotError) as exc_sym:
        snap_mod.run_sandbox_bundle_twice(
            pr_dir=repo,
            main_dir=ROOT,
            out_dir=tmp_path / 'bnd-sym',
            use_linux_isolation=False,
            deps=snap_mod.SnapshotDeps(run_sandbox=sym_sandbox),
        )
    assert exc_sym.value.code == 'sandbox_bundle_symlink_forbidden'


# ---------------------------------------------------------------------------
# G2: Per-field mutation matrix — EVERY row in SPEC §4 table + 3 extra approved_sources
# ---------------------------------------------------------------------------

def _run_orchestrator_with_manifest_mutation(
    tmp_path: Path,
    *,
    tag: str,
    behavior_mutator=None,
    source_mutator=None,
    repo_kwargs: dict[str, Any] | None = None,
    world_kwargs: dict[str, Any] | None = None,
    policy_chain_packets: list[dict[str, Any]] | None = None,
    head_mutator=None,
    raw_mutator=None,
):
    repo = _make_min_git_repo(tmp_path / f'repo-{tag}', **(repo_kwargs or {}))
    if head_mutator:
        for rel in (BEHAVIOR_REL, SOURCE_REL):
            head_obj = json.loads((repo / rel).read_text(encoding='utf-8'))
            head_mutator(rel, head_obj)
            (repo / rel).write_text(_dump_manifest(head_obj), encoding='utf-8')
        _git(repo, 'commit', '-qam', 'PR adds an unlisted manifest key', '--amend')
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    auth_dir = _make_auth_dir(tmp_path, name=f'auth-{tag}')

    wk = dict(world_kwargs or {})
    chain_sha = None
    chain_raw = None
    if policy_chain_packets is not None:
        chain_raw = json.dumps(policy_chain_packets).encode('utf-8')
        chain_sha = _sha(chain_raw)
        wk['expected_policy_keys'] = [f'{admission.GRANT_PREFIX}{RELEASE_ID}-p{i}' for i in range(1, len(policy_chain_packets) + 1)]
        wk['expected_policy_activations'] = [p['activation'] for p in policy_chain_packets]

    world = _make_g2_world(repo, live_sha, **wk)
    behavior = deepcopy(world['behavior'])
    source_manifest = deepcopy(world['source_manifest'])
    if behavior_mutator:
        behavior_mutator(behavior)
    if source_mutator:
        source_mutator(source_manifest)

    def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        round_out = Path(cmd[cmd.index('--out') + 1])
        round_out.mkdir(parents=True)
        for rel, value in ((BEHAVIOR_REL, behavior), (SOURCE_REL, source_manifest)):
            text = _dump_manifest(value)
            (repo / rel).write_text(raw_mutator(rel, text) if raw_mutator else text, encoding='utf-8')
        summary = _make_prepare_summary(live_sha, policy_keys=wk.get('expected_policy_keys'))
        (round_out / 'repin-summary.json').write_text(json.dumps(summary), encoding='utf-8')
        return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

    def fake_fetch_chain(_rid: str, _sha_val: str, dest: Path) -> Path:
        assert chain_raw is not None
        dest.write_bytes(chain_raw)
        return dest

    deps = snap_mod.SnapshotDeps(
        http_fetch=world['fake_http'],
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _s, d: d,
        fetch_policy_chain=fake_fetch_chain,
        run_sandbox=fake_sb,
    )
    res = snap_mod.run_orchestrator(
        pr_dir=repo,
        main_dir=ROOT,
        auth_dir=auth_dir,
        release_id=RELEASE_ID,
        review=REVIEW_REL,
        out_dir=tmp_path / f'out-{tag}',
        expect_bundle_sha256=BUNDLE_SHA,
        policy_chain_sha256=chain_sha,
        pr_number=777,
        use_linux_isolation=False,
        deps=deps,
    )
    return repo, live_sha, res


def test_g2_mutations_every_manifest_field_fails_closed_with_no_commit_and_no_secret_leak(tmp_path: Path) -> None:
    """SPEC §4: Every single field mutated to a format-valid wrong value MUST stop with
    `manifest_field_mismatch:<file>.<field>`, print only field + <=12 chars (no config values),
    and produce ZERO commit. Includes the 3 extra approved_sources mutations."""
    extra_real_sha = _sha(b'# another real service file\n')

    cases: list[tuple[str, Any, Any, str]] = [
        # 1. production_baseline_source (valid 40-hex != live_sha)
        ('prod_baseline_source', None, lambda s: s.__setitem__('production_baseline_source', 'e' * 40),
         'manifest_field_mismatch:source.production_baseline_source'),
        # 2. production_baseline_receipt_checksum (valid 64-hex != snapshot receipt)
        ('prod_baseline_receipt', None, lambda s: s.__setitem__('production_baseline_receipt_checksum', 'e' * 64),
         'manifest_field_mismatch:source.production_baseline_receipt_checksum'),
        # 3. prior_approval_checksum (valid 64-hex != recomputed prior checksum)
        ('prior_approval', None, lambda s: s.__setitem__('prior_approval_checksum', 'e' * 64),
         'manifest_field_mismatch:source.prior_approval_checksum'),
        # 4. prior_configuration_checksum (valid 64-hex != main runtime_configuration_identity digest)
        ('prior_config', None, lambda s: s.__setitem__('prior_configuration_checksum', 'e' * 64),
         'manifest_field_mismatch:source.prior_configuration_checksum'),
        # 5. execution_owner_version in behavior manifest (valid format != B recomputed)
        ('owner_behavior', lambda b: b.__setitem__('execution_owner_version', 'native-paper-v1:' + 'e' * 64), None,
         'manifest_field_mismatch:behavior.execution_owner_version'),
        # 6. execution_owner_version in source manifest (valid format != B recomputed)
        ('owner_source', None, lambda s: s.__setitem__('execution_owner_version', 'native-paper-v1:' + 'e' * 64),
         'manifest_field_mismatch:source.execution_owner_version'),
        # 7a. approved_sources wrong sha256
        ('approved_wrong_sha', None, lambda s: s['approved_sources']['allocator_source_identity'].__setitem__('a.py', 'e' * 64),
         'manifest_field_mismatch:source.approved_sources'),
        # 7b. approved_sources missing one file (少一檔)
        ('approved_missing_file', None, lambda s: s['approved_sources']['allocator_source_identity'].pop('a2.py'),
         'manifest_field_mismatch:source.approved_sources'),
        # 7c. approved_sources extra file (多一檔)
        ('approved_extra_file', None, lambda s: s['approved_sources']['allocator_source_identity'].__setitem__('extra_real.py', extra_real_sha),
         'manifest_field_mismatch:source.approved_sources'),
        # 7d. approved_sources swapped with another real existing file (換成另一個真實存在的檔)
        ('approved_swapped_real_file', None, lambda s: (
            s['approved_sources']['allocator_source_identity'].pop('a2.py'),
            s['approved_sources']['allocator_source_identity'].__setitem__('extra_real.py', extra_real_sha),
        ), 'manifest_field_mismatch:source.approved_sources'),
        # 8. spurious retired_execution_variables when expected empty
        ('retired_vars_spurious', None, lambda s: s.__setitem__('retired_execution_variables', {'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'}),
         'manifest_field_mismatch:source.retired_execution_variables'),
        # 9. spurious retired_frozen_kv when expected empty
        ('retired_fkv_spurious', None, lambda s: s.__setitem__('retired_frozen_kv', {'ml:config.debate_max_rounds': None}),
         'manifest_field_mismatch:source.retired_frozen_kv'),
        # 10. spurious policy_activations when no chain expected
        ('policy_activations_spurious', None, lambda s: s.__setitem__('policy_activations', [{'step': 1}]),
         'manifest_field_mismatch:source.policy_activations'),
        # 11. authorization changed by 1 char
        ('authorization_diff', lambda b: b.__setitem__('authorization', AUTH_TEXT + '!'), None,
         'manifest_field_mismatch:behavior.authorization'),
        # 12. runtime_admission different valid key
        ('runtime_admission_diff', lambda b: b.__setitem__('runtime_admission', admission.GRANT_PREFIX + 'repin-20261299'), None,
         'manifest_field_mismatch:behavior.runtime_admission'),
    ]

    for tag, b_mut, s_mut, want_code in cases:
        with pytest.raises(snap_mod.SnapshotError) as exc:
            _run_orchestrator_with_manifest_mutation(
                tmp_path,
                tag=tag,
                behavior_mutator=b_mut,
                source_mutator=s_mut,
            )
        assert exc.value.code == want_code, f'{tag}: expected {want_code}, got {exc.value.code}'
        # Never leak raw config values in error details
        assert SECRET_CONFIG_SENTINEL not in str(exc.value)
        assert 'maxPositions' not in str(exc.value)
        # Never produce a commit on failure
        repo_path = tmp_path / f'repo-{tag}' / 'pr-repo'
        assert _git(repo_path, 'rev-list', '--count', 'HEAD') == '1', f'{tag}: commit must not be created on mismatch'


def test_g2_actual_retired_variable_and_frozen_kv_pass_and_reject_omission(tmp_path: Path) -> None:
    """SPEC §4: When a release actually retires a declared variable/frozen_kv present in prior grant,
    B recomputes both retired dicts from PR AST constants + prior grant -> exact match PASSES,
    and omitting or tampering fails with `manifest_field_mismatch:source.retired_*`."""
    retire_world_kwargs = {
        'context_variables': {'PAPER_MODE': 'native', 'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'},
        'prior_variables': {'PAPER_MODE': 'native', 'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'},
        'context_frozen_kv': {'trading:config': json.dumps({'v': 1}), 'ml:config.debate_max_rounds': None},
        'prior_frozen_kv': {'trading:config': json.dumps({'v': 1}), 'ml:config.debate_max_rounds': None},
    }

    # 1. Exact retirement declaration succeeds (previously blocked by HEAD-verbatim check!)
    repo_ok, live_ok, res_ok = _run_orchestrator_with_manifest_mutation(
        tmp_path,
        tag='retire-ok',
        world_kwargs=retire_world_kwargs,
    )
    assert res_ok['status'] == 'ok'
    committed_source = json.loads(_git(repo_ok, 'show', f'HEAD:{SOURCE_REL}'))
    assert committed_source['retired_execution_variables'] == {'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'}
    assert committed_source['retired_frozen_kv'] == {'ml:config.debate_max_rounds': None}
    assert _git(repo_ok, 'rev-list', '--count', 'HEAD') == '2'

    # 2. Omitting expected retired_execution_variables -> manifest_field_mismatch:source.retired_execution_variables
    with pytest.raises(snap_mod.SnapshotError) as exc_rv:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='retire-omit-rv',
            source_mutator=lambda s: s.pop('retired_execution_variables', None),
            world_kwargs=retire_world_kwargs,
        )
    assert exc_rv.value.code == 'manifest_field_mismatch:source.retired_execution_variables'
    assert _git(tmp_path / 'repo-retire-omit-rv' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'

    # 3. Omitting expected retired_frozen_kv -> manifest_field_mismatch:source.retired_frozen_kv
    with pytest.raises(snap_mod.SnapshotError) as exc_rfk:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='retire-omit-rfk',
            source_mutator=lambda s: s.pop('retired_frozen_kv', None),
            world_kwargs=retire_world_kwargs,
        )
    assert exc_rfk.value.code == 'manifest_field_mismatch:source.retired_frozen_kv'
    assert _git(tmp_path / 'repo-retire-omit-rfk' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'


def test_g2_prior_grant_checksum_tampered_zero_match_and_ambiguous_match_all_stop(tmp_path: Path) -> None:
    """SPEC §4: prior_approval_checksum must be recomputed before use; 0 or >=2 live matches stop."""
    # 1. Tampered approval_checksum on the live prior grant in KV -> live_paper_grant_invalid
    with pytest.raises(snap_mod.SnapshotError) as exc_tamper:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='prior-tampered',
            world_kwargs={'tamper_prior_checksum': True},
        )
    assert exc_tamper.value.code == 'live_paper_grant_invalid'
    assert _git(tmp_path / 'repo-prior-tampered' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'

    # 2. 0 matching candidate grants (KV config differs from prior grant) -> live_step_unmatched
    with pytest.raises(snap_mod.SnapshotError) as exc_zero:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='prior-zero',
            world_kwargs={
                'context_variables': {'PAPER_MODE': 'native', 'DRIFT_VAR': '1'},
                'prior_variables': {'PAPER_MODE': 'native'},
            },
        )
    assert exc_zero.value.code == 'live_step_unmatched'
    assert _git(tmp_path / 'repo-prior-zero' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'

    # 3. 2 matching candidate grants (S and P1 both identical to live KV) -> live_step_ambiguous
    p1_live_key = PRIOR_KEY + '-p1'
    repo_amb = _make_min_git_repo(tmp_path / 'repo-amb', live_policy_keys=[p1_live_key])
    live_amb = _git(repo_amb, 'rev-parse', 'HEAD')
    world_base = _make_g2_world(repo_amb, live_amb)
    world_amb = _make_g2_world(
        repo_amb,
        live_amb,
        live_policy_grants={p1_live_key: deepcopy(world_base['prior_grant'])},
    )
    auth_dir = _make_auth_dir(tmp_path, name='auth-amb')

    def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
        round_out = Path(cmd[cmd.index('--out') + 1])
        round_out.mkdir(parents=True)
        (repo_amb / BEHAVIOR_REL).write_text(_dump_manifest(world_amb['behavior']), encoding='utf-8')
        (repo_amb / SOURCE_REL).write_text(_dump_manifest(world_amb['source_manifest']), encoding='utf-8')
        (round_out / 'repin-summary.json').write_text(json.dumps(_make_prepare_summary(live_amb)), encoding='utf-8')
        return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

    deps_amb = snap_mod.SnapshotDeps(
        http_fetch=world_amb['fake_http'],
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world_amb['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
        controller_runs_active=lambda: [],
        fetch_prior_native=lambda _s, d: d,
        run_sandbox=fake_sb,
    )
    with pytest.raises(snap_mod.SnapshotError) as exc_amb:
        snap_mod.run_orchestrator(
            pr_dir=repo_amb, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / 'out-amb',
            expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=False, deps=deps_amb,
        )
    assert exc_amb.value.code.startswith('live_step_ambiguous:')
    assert _git(repo_amb, 'rev-list', '--count', 'HEAD') == '1'


def test_g2_policy_activations_and_policy_keys_exact_match_and_mismatch(tmp_path: Path) -> None:
    chain = [{'activation': {'schema_version': 'l4-policy-activation-v1', 'step': 1}}]
    # 1. Exact match passes
    repo_ok, _live, res = _run_orchestrator_with_manifest_mutation(
        tmp_path,
        tag='policy-ok',
        policy_chain_packets=chain,
    )
    assert res['status'] == 'ok'
    assert _git(repo_ok, 'rev-list', '--count', 'HEAD') == '2'

    # 2. Tampered policy_activations fails closed with manifest_field_mismatch:source.policy_activations
    with pytest.raises(snap_mod.SnapshotError) as exc_pa:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='policy-tamper-pa',
            policy_chain_packets=chain,
            source_mutator=lambda s: s.__setitem__('policy_activations', [{'schema_version': 'l4-policy-activation-v1', 'step': 2}]),
        )
    assert exc_pa.value.code == 'manifest_field_mismatch:source.policy_activations'

    # 3. Tampered policy_runtime_admissions fails closed with manifest_field_mismatch:behavior.policy_runtime_admissions
    with pytest.raises(snap_mod.SnapshotError) as exc_pk:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag='policy-tamper-pk',
            policy_chain_packets=chain,
            behavior_mutator=lambda b: b.__setitem__('policy_runtime_admissions', [f'{admission.GRANT_PREFIX}{RELEASE_ID}-p9']),
        )
    assert exc_pk.value.code == 'manifest_field_mismatch:behavior.policy_runtime_admissions'


def test_section5_commit_trailers_and_factual_only_summary(tmp_path: Path) -> None:
    """SPEC §5.1 & §5.3: Commit carries Repin-Head & Repin-Release-Id trailers with unique parent == pr_head;
    summary lists ONLY facts (PR number, commit, release id, changed fields) and zero templates/auth text."""
    repo, pr_head, res = _run_orchestrator_with_manifest_mutation(tmp_path, tag='sec5-ok')
    commit_sha = res['commit_sha']
    assert commit_sha != pr_head
    parents = _git(repo, 'rev-list', '--parents', '-n', '1', commit_sha).split()[1:]
    assert parents == [pr_head]

    commit_msg = _git(repo, 'show', '-s', '--format=%B', commit_sha)
    assert f'Repin-Head: {pr_head}' in commit_msg
    assert f'Repin-Release-Id: {RELEASE_ID}' in commit_msg
    assert f'Repin-Bundle-Sha256: {BUNDLE_SHA}' in commit_msg

    summary_md = Path(res['summary_path']).read_text(encoding='utf-8')
    assert '- pr_number: `777`' in summary_md
    assert f'- pr_head_sha: `{pr_head}`' in summary_md
    assert f'- release_id: `{RELEASE_ID}`' in summary_md
    assert '### Changed Manifest Fields' in summary_md
    assert '- `behavior.authorization`' in summary_md
    assert '- `source.prior_approval_checksum`' in summary_md
    # Zero templates, zero copy-paste prompts, zero raw authorization, zero secret config values
    for forbidden in ('請貼上', '範本', 'template', 'paste', AUTH_TEXT, SECRET_CONFIG_SENTINEL, 'maxPositions'):
        assert forbidden not in summary_md


# ---------------------------------------------------------------------------
# Existing PR-1 security invariants (miss loop, whitelist, Linux perms, F2/F3/F4/N1/N2)
# ---------------------------------------------------------------------------

def test_miss_whitelist_refuses_disallowed_targets_and_enforces_max_5_rounds(tmp_path: Path) -> None:
    snap_dict = json.loads(_write_snapshot(tmp_path).read_text(encoding='utf-8'))
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://evil.example.com/x'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{WORKER_HOST}/api/admin/arbitrary'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{CONTROLLER_HOST}/internal/dump'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/other/storage/kv/namespaces/ns-test-1/values/k'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/../../other'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/%2e%2e/other'}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['storage', 'cp', 'a', 'b']}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--flags-file=/etc/passwd']}, snap_dict) is False
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--impersonate-service-account=evil@p.iam']}, snap_dict) is False

    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': 'https://api.cloudflare.com/client/v4/accounts/acct-test-1/storage/kv/namespaces/ns-test-1/values/trading%3Aconfig'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{WORKER_HOST}/api/admin/config?fresh=1'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'http', 'method': 'GET', 'url': f'https://{CONTROLLER_HOST}/health'}, snap_dict) is True
    assert snap_mod.is_miss_allowed({'kind': 'gcloud', 'argv': ['run', 'jobs', 'list', '--region=asia-east1', '--format=json']}, snap_dict) is True

    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    auth_dir = _make_auth_dir(tmp_path, name='auth-miss', run_id='101')
    world = _make_g2_world(repo, live_sha)

    def make_deps(sandbox_fn):
        return snap_mod.SnapshotDeps(
            http_fetch=world['fake_http'],
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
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
            expect_bundle_sha256=BUNDLE_SHA,
            use_linux_isolation=False, deps=make_deps(bad_miss_sandbox),
        )
    assert exc1.value.code == 'replay_miss_not_allowed:http'
    assert 'EXFIL_MISS_SENTINEL' not in str(exc1.value)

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
            expect_bundle_sha256=BUNDLE_SHA,
            use_linux_isolation=False, deps=make_deps(loop_miss_sandbox),
        )
    assert exc2.value.code == 'replay_miss_limit'
    assert counter['n'] == 6


def test_manifest_validation_rejects_extra_key_and_non_hex_exfiltration(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    head_sha = _git(repo, 'rev-parse', 'HEAD')
    world = _make_g2_world(repo, head_sha)
    behavior = world['behavior']
    source_manifest = world['source_manifest']
    expected = world['expected_fields']

    # Valid update passes
    (repo / BEHAVIOR_REL).write_text(_dump_manifest(behavior), encoding='utf-8')
    (repo / SOURCE_REL).write_text(_dump_manifest(source_manifest), encoding='utf-8')
    snap_mod.validate_manifests(
        repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'),
        release_id=RELEASE_ID, review=REVIEW_REL, expected=expected,
    )

    # Extra key in behavior -> manifest_field_not_allowed
    bad_b = {**behavior, 'exfil_secret': 'leaked-kv-value'}
    (repo / BEHAVIOR_REL).write_text(json.dumps(bad_b, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc1:
        snap_mod.validate_manifests(
            repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'),
            release_id=RELEASE_ID, review=REVIEW_REL, expected=expected,
        )
    assert exc1.value.code == 'manifest_field_not_allowed:behavior.exfil_secret'

    # Non-hex string stuffed into source digest field -> manifest_field_mismatch:source.approved_sources
    (repo / BEHAVIOR_REL).write_text(_dump_manifest(behavior), encoding='utf-8')
    bad_s = deepcopy(source_manifest)
    bad_s['approved_sources']['allocator_source_identity']['a.py'] = 'SECRET_TRADING_CONFIG_VALUE'
    (repo / SOURCE_REL).write_text(json.dumps(bad_s, indent=2) + '\n', encoding='utf-8')
    with pytest.raises(snap_mod.SnapshotError) as exc2:
        snap_mod.validate_manifests(
            repo, head_sha, auth_bytes=AUTH_TEXT.encode('utf-8'),
            release_id=RELEASE_ID, review=REVIEW_REL, expected=expected,
        )
    assert exc2.value.code == 'manifest_field_mismatch:source.approved_sources'
    assert 'SECRET_TRADING_CONFIG_VALUE' not in str(exc2.value)


def test_run_orchestrator_linux_isolation_prepares_and_restores_sandbox_permissions(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    auth_dir = _make_auth_dir(tmp_path, name='auth-linux', run_id='202')
    world = _make_g2_world(repo, live_sha)
    perm_calls: list[list[str]] = []

    def fake_perm(argv: list[str]) -> subprocess.CompletedProcess[str]:
        perm_calls.append(list(argv))
        if argv == ['id', '-u', snap_mod.SANDBOX_USER]:
            return subprocess.CompletedProcess(argv, 1, stdout='', stderr='no such user')
        if argv == ['pgrep', '-u', snap_mod.SANDBOX_USER]:
            return subprocess.CompletedProcess(argv, 1, stdout='', stderr='')
        return subprocess.CompletedProcess(argv, 0, stdout='', stderr='')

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
        (repo / BEHAVIOR_REL).write_text(_dump_manifest(world['behavior']), encoding='utf-8')
        (repo / SOURCE_REL).write_text(_dump_manifest(world['source_manifest']), encoding='utf-8')
        for rel in admission.MANIFEST_PATHS:
            manifest_inodes_before_commit[rel] = (repo / rel).stat().st_ino
        (round_out / 'repin-summary.json').write_text(json.dumps(_make_prepare_summary(live_sha)), encoding='utf-8')
        return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

    deps = snap_mod.SnapshotDeps(
        http_fetch=world['fake_http'],
        gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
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
        expect_bundle_sha256=BUNDLE_SHA,
        use_linux_isolation=True,
        deps=deps,
    )
    assert res['status'] == 'ok'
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
    assert ['sudo', 'pkill', '-KILL', '-u', snap_mod.SANDBOX_USER] in perm_calls
    assert ['pgrep', '-u', snap_mod.SANDBOX_USER] in perm_calls
    for rel in admission.MANIFEST_PATHS:
        assert (repo / rel).stat().st_ino != manifest_inodes_before_commit[rel]
    assert ['sudo', 'useradd', '-M', '-r', snap_mod.SANDBOX_USER] in perm_calls
    assert ['sudo', 'chgrp', snap_mod.SANDBOX_USER, str((out_dir / 'snapshot.json').resolve())] in perm_calls
    if sys.platform != 'win32':
        assert (out_dir / 'snapshot.json').stat().st_mode & 0o777 == 0o640
    manifest_strs = [str((repo / rel).resolve()) for rel in admission.MANIFEST_PATHS]
    chown_to_sandbox = ['sudo', 'chown', '-h', f'{snap_mod.SANDBOX_USER}:{snap_mod.SANDBOX_USER}', *manifest_strs]
    chown_restore = ['sudo', 'chown', '-h', f'{os.getuid()}:{os.getgid()}', *manifest_strs]
    assert chown_to_sandbox in perm_calls
    assert chown_restore in perm_calls
    assert perm_calls.index(chown_to_sandbox) < perm_calls.index(chown_restore)
    for call in perm_calls:
        if call[:2] == ['sudo', 'chown']:
            assert call[2] in ('-h', '-hR'), f'unsafe chown without -h: {call}'


def test_f2_exfil_summary_trailer_injection_and_stderr_blocked(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    head_before = live_sha
    auth_dir = _make_auth_dir(tmp_path, name='auth-f2', run_id='303')
    world = _make_g2_world(repo, live_sha)
    sentinel = 'SECRET_PROD_TRADING_CONFIG_MARKER_XYZ'

    def run_with_summary_override(summary_override: dict[str, Any], out_name: str):
        def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            round_out = Path(cmd[cmd.index('--out') + 1])
            round_out.mkdir(parents=True)
            (repo / BEHAVIOR_REL).write_text(_dump_manifest(world['behavior']), encoding='utf-8')
            (repo / SOURCE_REL).write_text(_dump_manifest(world['source_manifest']), encoding='utf-8')
            base_summary = _make_prepare_summary(live_sha)
            base_summary.update(summary_override)
            (round_out / 'repin-summary.json').write_text(json.dumps(base_summary), encoding='utf-8')
            return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

        deps = snap_mod.SnapshotDeps(
            http_fetch=world['fake_http'],
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=fake_sb,
        )
        return snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / out_name,
            expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=False, deps=deps,
        )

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

    with pytest.raises(snap_mod.SnapshotError) as exc_tr:
        run_with_summary_override({'bundle_sha256': BUNDLE_SHA + '\nInjected-Trailer: evil'}, 'out-bad-trailer')
    assert exc_tr.value.code == 'summary_field_not_allowed:bundle_sha256'
    assert 'Injected-Trailer' not in str(exc_tr.value)
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    def exfil_stderr_sb(rc_code: int):
        def _fn(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, rc_code, stdout='', stderr=f'leak={sentinel}')
        return _fn

    for rc_code, want_code in ((76, 'replay_write_refused'), (1, 'sandbox_prepare_failed')):
        deps = snap_mod.SnapshotDeps(
            http_fetch=world['fake_http'],
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=exfil_stderr_sb(rc_code),
        )
        with pytest.raises(snap_mod.SnapshotError) as exc_err:
            snap_mod.run_orchestrator(
                pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
                release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / f'out-err-{rc_code}',
                expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=False, deps=deps,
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
    repo = _make_min_git_repo(tmp_path / 'sym-tracked')
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    (repo / 'worker').mkdir(exist_ok=True)
    os.symlink('../../main/.git/hooks', repo / 'worker' / 'node_modules')
    _git(repo, 'add', 'worker/node_modules')
    _git(repo, 'commit', '-qm', 'add malicious node_modules symlink')

    auth_dir = _make_auth_dir(tmp_path, name='auth-n1', run_id='401')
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
            expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=False, deps=deps,
        )
    assert exc_sym.value.code == 'pr_symlink_forbidden'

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
            expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=True, deps=deps2,
        )
    assert exc_msym.value.code == 'manifest_symlink_forbidden'
    assert not any('chown' in c for c in perm_called)

    repo3 = _make_min_git_repo(tmp_path / 'hook-disabled')
    hook_marker = tmp_path / 'hook-ran.txt'
    hooks_dir = repo3 / '.git' / 'hooks'
    hooks_dir.mkdir(parents=True, exist_ok=True)
    hook_file = hooks_dir / 'post-checkout'
    hook_file.write_text(f'#!/bin/sh\nenv > {hook_marker}\n', encoding='utf-8')
    os.chmod(hook_file, 0o755)
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'secret-token-must-not-reach-git')
    monkeypatch.setenv('CF_API_TOKEN', 'secret-cf-must-not-reach-git')
    monkeypatch.setenv('ACTIONS_ID_TOKEN_REQUEST_TOKEN', 'secret-oidc-must-not-reach-git')
    snap_mod._run_git(repo3, 'checkout', '--', *admission.MANIFEST_PATHS, check=True)
    assert not hook_marker.exists(), 'post-checkout hook must NEVER execute under _run_git'
    git_env = snap_mod._safe_git_env()
    for secret_k in ('STOCKVISION_AUTH_TOKEN', 'CF_API_TOKEN', 'ACTIONS_ID_TOKEN_REQUEST_TOKEN', 'GH_TOKEN', 'ML_CONTROLLER_SECRET'):
        assert secret_k not in git_env


def test_n2_r2_exfil_vectors_blocked_grant_bytes_prior_key_and_live_step(tmp_path: Path) -> None:
    repo = _make_min_git_repo(tmp_path)
    live_sha = _git(repo, 'rev-parse', 'HEAD')
    head_before = live_sha
    auth_dir = _make_auth_dir(tmp_path, name='auth-n2', run_id='505')
    world = _make_g2_world(repo, live_sha)

    def run_case(*, out_name: str, summary_override: dict[str, Any]):
        def fake_sb(cmd: list[str], _env: dict[str, str], _cwd: Path) -> subprocess.CompletedProcess[str]:
            round_out = Path(cmd[cmd.index('--out') + 1])
            round_out.mkdir(parents=True)
            (repo / BEHAVIOR_REL).write_text(_dump_manifest(world['behavior']), encoding='utf-8')
            (repo / SOURCE_REL).write_text(_dump_manifest(world['source_manifest']), encoding='utf-8')
            base_summary = _make_prepare_summary(live_sha)
            base_summary.update(summary_override)
            (round_out / 'repin-summary.json').write_text(json.dumps(base_summary), encoding='utf-8')
            return subprocess.CompletedProcess(cmd, 0, stdout='ok', stderr='')

        deps = snap_mod.SnapshotDeps(
            http_fetch=world['fake_http'],
            gcloud_exec=lambda argv: {'returncode': 0, 'stdout_b64': _b64(world['svc_json'] if argv[:3] == ['run', 'services', 'describe'] else b'{"spec":{}}')},
            controller_runs_active=lambda: [],
            fetch_prior_native=lambda _s, d: d,
            run_sandbox=fake_sb,
        )
        return snap_mod.run_orchestrator(
            pr_dir=repo, main_dir=ROOT, auth_dir=auth_dir,
            release_id=RELEASE_ID, review=REVIEW_REL, out_dir=tmp_path / out_name,
            expect_bundle_sha256=BUNDLE_SHA, use_linux_isolation=False, deps=deps,
        )

    exfil_int = int.from_bytes(b'maxPositions=7;riskCap=0.30', 'big')
    for bad_bytes, tag in ((exfil_int, 'exfil-int'), (0, 'zero'), (snap_mod.MAX_GRANT_BYTES + 1, 'over-max')):
        with pytest.raises(snap_mod.SnapshotError) as exc:
            run_case(out_name=f'out-gb-{tag}', summary_override={'grant_bytes': bad_bytes})
        assert exc.value.code == 'summary_field_not_allowed:grant_bytes'
        assert _git(repo, 'rev-parse', 'HEAD') == head_before

    with pytest.raises(snap_mod.SnapshotError) as exc_pk:
        run_case(out_name='out-pk-exfil', summary_override={'prior_key': admission.GRANT_PREFIX + 'leak-maxpositions-7-riskcap-0-30'})
    assert exc_pk.value.code == 'summary_field_not_allowed:prior_key'
    assert _git(repo, 'rev-parse', 'HEAD') == head_before

    for bad_step in (987654321, 1):
        with pytest.raises(snap_mod.SnapshotError) as exc_ls:
            run_case(out_name=f'out-ls-{bad_step}', summary_override={'live_step': bad_step})
        assert exc_ls.value.code == 'summary_field_not_allowed:live_step'
        assert _git(repo, 'rev-parse', 'HEAD') == head_before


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

    summary_md = snap_mod.render_sanitized_summary(
        prepare_summary={
            'release_id': RELEASE_ID,
            'live': '1' * 40,
            'live_step': 0,
            'prior_key': PRIOR_KEY,
            'new_key': admission.GRANT_PREFIX + RELEASE_ID,
            'policy_keys': [],
            'bundle_sha256': BUNDLE_SHA,
            'grant_bytes': 14_500_000,
            'authorization_sha256': 'b' * 64,
            'cloud_writes': 0,
            'checks': {'mode': True, 'cloud_writes': True},
            'source_grant_secret': 'DO_NOT_LEAK_GRANT_BODY',
            'trading_config': {'maxPositions': 5, 'secretThreshold': 0.99},
        },
        commit_sha='2' * 40,
        push_enabled=False,
        pr_number=192,
        head_sha='3' * 40,
        changed_fields=['behavior.authorization', 'source.approved_sources'],
    )
    assert '- pr_number: `192`' in summary_md
    assert '- pr_head_sha: `' + '3' * 40 + '`' in summary_md
    assert '- `behavior.authorization`' in summary_md
    assert 'DO_NOT_LEAK_GRANT_BODY' not in summary_md
    assert 'maxPositions' not in summary_md
    assert 'gs://' not in summary_md
    assert 'ghp_' not in summary_md
    assert 'Bearer ' not in summary_md
    assert 'stockvision-models' not in summary_md
    assert '請貼上' not in summary_md
    assert '範本' not in summary_md


@pytest.mark.parametrize('case', ['head_only_key_behavior', 'head_only_key_source', 'duplicate_key', 'whitespace', 'key_order'])
def test_g2_sandbox_cannot_smuggle_data_through_unverified_keys_or_raw_bytes(tmp_path: Path, case: str) -> None:
    """Sandbox A reads the live config and the re-pin commit goes to a public repo, so nothing A chooses may
    survive in the committed bytes: keys B does not recompute, duplicate JSON keys, whitespace, key order."""
    kwargs: dict[str, Any] = {}
    if case.startswith('head_only_key'):
        target = BEHAVIOR_REL if case.endswith('behavior') else SOURCE_REL
        kwargs['head_mutator'] = lambda rel, obj: obj.__setitem__('note', 'x') if rel == target else None
        mutate = lambda obj: obj.__setitem__('note', SECRET_CONFIG_SENTINEL)
        kwargs['behavior_mutator' if case.endswith('behavior') else 'source_mutator'] = mutate
        want = 'manifest_field_mismatch:behavior.note' if case.endswith('behavior') else 'manifest_field_not_allowed:source.note'
    elif case == 'duplicate_key':
        kwargs['raw_mutator'] = lambda rel, text: text.replace('{', '{\n  "review": "' + SECRET_CONFIG_SENTINEL + '",', 1)
        want = 'manifest_bytes_not_canonical:behavior'
    elif case == 'whitespace':
        kwargs['raw_mutator'] = lambda rel, text: text + ' \t \n' if rel == SOURCE_REL else text
        want = 'manifest_bytes_not_canonical:source'
    else:
        def reorder(obj: dict[str, Any]) -> None:
            group = obj['approved_sources']['allocator_source_identity']
            for name in reversed(list(group)):
                group[name] = group.pop(name)
        kwargs['source_mutator'] = reorder
        want = 'manifest_bytes_not_canonical:source'
    with pytest.raises(snap_mod.SnapshotError) as exc:
        _run_orchestrator_with_manifest_mutation(tmp_path, tag=case, **kwargs)
    assert exc.value.code == want
    assert SECRET_CONFIG_SENTINEL not in str(exc.value)
    assert _git(tmp_path / f'repo-{case}' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'


def test_g2_behavior_key_unknown_to_b_is_kept_at_its_head_value(tmp_path: Path) -> None:
    repo, _live, res = _run_orchestrator_with_manifest_mutation(
        tmp_path, tag='note-kept',
        head_mutator=lambda rel, obj: obj.__setitem__('note', 'x') if rel == BEHAVIOR_REL else None,
        behavior_mutator=lambda b: b.__setitem__('note', 'x'),
    )
    assert res['status'] == 'ok'
    assert json.loads(_git(repo, 'show', f'HEAD:{BEHAVIOR_REL}'))['note'] == 'x'


def test_release_manifests_on_head_use_the_canonical_serialization() -> None:
    for rel in (BEHAVIOR_REL, SOURCE_REL):
        raw = (ROOT / rel).read_bytes()
        assert _dump_manifest(json.loads(raw)).encode('utf-8') == raw


@pytest.mark.parametrize('mode', ['singular_only', 'both_keys'])
def test_g2_single_step_policy_forbids_legacy_singular_policy_key_choice(tmp_path: Path, mode: str) -> None:
    """new_grant() + with_policy_activations() always emit ONLY `policy_runtime_admissions`.
    Even for a 1-step chain, sandbox A must not be able to choose singular `policy_runtime_admission`
    or emit both keys (which would let A choose between distinct committed byte outputs)."""
    chain = [{'activation': {'schema_version': 'l4-policy-activation-v1', 'step': 1}}]
    p1_key = f'{admission.GRANT_PREFIX}{RELEASE_ID}-p1'

    def mutate(b: dict[str, Any]) -> None:
        if mode == 'singular_only':
            b.pop('policy_runtime_admissions', None)
        b['policy_runtime_admission'] = p1_key

    with pytest.raises(snap_mod.SnapshotError) as exc:
        _run_orchestrator_with_manifest_mutation(
            tmp_path,
            tag=f'policy-singular-{mode}',
            policy_chain_packets=chain,
            behavior_mutator=mutate,
        )
    assert exc.value.code == 'manifest_field_mismatch:behavior.policy_runtime_admission'
    assert _git(tmp_path / f'repo-policy-singular-{mode}' / 'pr-repo', 'rev-list', '--count', 'HEAD') == '1'
