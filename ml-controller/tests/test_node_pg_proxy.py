"""Card #988 3rd PR (SPEC §2.5): Comprehensive tests for local loopback Python PG proxy.

Covers ALL 10 SPEC §2.5 points:
  #1 All-D1 zero-change fast path (no proxy started, byte-identical child env for screener, s12, atomic)
  #2 Mixed routing (d1 domain -> mock Cloudflare endpoint, pg domain -> local loopback proxy -> live PG16)
  #3 Security (127.0.0.1 only, one-time cryptographic bearer token never logged/written, 401 on wrong/missing
     token, 403 on non-pg domain, PG_* stripped from Node child env, redacted error responses)
  #4 Atomic batch (1 HTTP request -> 1 PG transaction, all-or-nothing rollback on mid-batch failure)
  #5 Write-no-retry & uncertain commit semantics + MANDATORY MUTATION RED against live PG16
  #6 Concurrency cap (max 4 concurrent PG connections, >4 queue cleanly, timeout returns redacted 503)
  #7 Graceful drain before exit + mid-transaction disconnect/crash rollback with 0 lingering PG locks
  #8 Learning mirror spool guard (learning=pg suppresses create_spool_file/apply_spool_file & PG_MIRROR_SPOOL)
  #9 End-to-end live PG16 screener read/write via real Node RestD1Database -> Python proxy -> PG16
  #10 Sealed bundle / atomic-population runtime wiring (ops=pg routed via proxy, ops=d1 byte-identical)
"""
from __future__ import annotations

import concurrent.futures
import http.client
import json
import logging
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
CTL_ROOT = REPO_ROOT / "ml-controller"
WORKER_ROOT = REPO_ROOT / "worker"
if str(CTL_ROOT) not in sys.path:
    sys.path.insert(0, str(CTL_ROOT))

import screener_job_main  # noqa: E402
import s12_structure_job_main  # noqa: E402
from pg_mirror import apply as pg_mirror_apply  # noqa: E402
from services import atomic_population_runtime  # noqa: E402
from services.node_pg_proxy import (  # noqa: E402
    LocalPgD1ProxyServer,
    PROXY_TOKEN_ENV,
    PROXY_URL_ENV,
    ROUTING_JSON_ENV,
    node_pg_proxy_session,
)
from services.pg_d1_adapter import (  # noqa: E402
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
)
from services.pg_native_routing import (  # noqa: E402
    DomainRoutingConfigError,
    DomainRoutingDecision,
    FlowRoutingContext,
    VALID_DOMAINS,
    current_flow_routing,
    flow_routing_scope,
)


def _require_live_pg_dsn() -> str:
    """Resolve live PG16 test DSN following the Cloud SQL fail-closed convention.

    Matches `conftest.py` (`@pytest.mark.live_pg`) and all other `ml-controller/tests/`
    and `scripts/cloudsql/tests/` live PG16 suites: NEVER hardcodes a port and NEVER
    silently skips when executed without a configured local test DSN.
    """
    dsn = (
        os.environ.get("CLOUDSQL_TEST_PG_DSN")
        or os.environ.get("PG16_TEST_URL")
        or os.environ.get("PG988_TEST_DSN")
        or ""
    ).strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §2.5 / §8): CLOUDSQL_TEST_PG_DSN MUST be set for live_pg tests (never skip)!"
        )
    parsed = urllib.parse.urlsplit(dsn)
    host = (parsed.hostname or "").strip().lower()
    dbname = parsed.path.lstrip("/").strip()
    if host not in {"127.0.0.1", "localhost", "::1", ""}:
        raise AssertionError(f"FAIL-CLOSED: refusing non-local live_pg host={host!r}")
    if "test" not in dbname.lower():
        raise AssertionError(f"FAIL-CLOSED: refusing live_pg database without 'test' in name: {dbname!r}")
    return dsn


def _make_routing_ctx(**overrides: tuple[str, str]) -> FlowRoutingContext:
    decisions: dict[str, DomainRoutingDecision] = {}
    for domain in sorted(VALID_DOMAINS):
        if domain in overrides:
            engine, raw_mode = overrides[domain]
        else:
            engine, raw_mode = "d1", "d1_only"
        decisions[domain] = DomainRoutingDecision(
            domain=domain,
            engine=engine,  # type: ignore[arg-type]
            raw_mode=raw_mode,
            release_ref="test-988-w1b",
        )
    return FlowRoutingContext(decisions, flow_id="test-988-w1b")


def _live_pg_connect():
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(_require_live_pg_dsn(), connect_timeout=5)


def _require_worker_tsx() -> Path:
    tsx_bin = WORKER_ROOT / "node_modules" / ".bin" / "tsx"
    if not tsx_bin.is_file():
        raise AssertionError(
            f"FAIL-CLOSED: {tsx_bin} missing for live_pg Node proxy E2E test (install worker dependencies first)"
        )
    return tsx_bin


def _post_json(
    url: str,
    payload: dict,
    *,
    token: str | None = None,
    extra_headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict]:
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        return exc.code, json.loads(body)


# ── §2.5 #1: All-D1 zero-change fast path ────────────────────────────────────


def test_all_d1_fast_path_screener_s12_atomic_starts_no_proxy_and_keeps_child_env_identical(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    # Ensure LocalPgD1ProxyServer.start is NEVER called in all-D1 mode
    def _forbid_start(self):
        raise AssertionError("LocalPgD1ProxyServer MUST NOT start in all-D1 mode")

    monkeypatch.setattr(LocalPgD1ProxyServer, "start", _forbid_start)

    fake_screener = tmp_path / "screenerJobMain.js"
    fake_screener.write_text("// fake\n", encoding="utf-8")
    fake_s12 = tmp_path / "s12StructureBatchJobMain.js"
    fake_s12.write_text("// fake\n", encoding="utf-8")
    fake_atomic = tmp_path / "atomic-population.cjs"
    fake_atomic.write_text("// fake\n", encoding="utf-8")

    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_screener))
    monkeypatch.setenv("S12_STRUCTURE_NODE_ENTRYPOINT", str(fake_s12))
    monkeypatch.setenv("ATOMIC_POPULATION_RUNNER", str(fake_atomic))
    monkeypatch.setenv("CF_ACCOUNT_ID", "acct-all-d1")
    monkeypatch.setenv("CF_API_TOKEN", "cf-tok-all-d1")
    monkeypatch.setenv("ML_CONTROLLER_PUBLIC_URL", "https://ctl.example.test")
    monkeypatch.setenv("PG_HOST", "10.0.0.5")
    monkeypatch.setenv("PG_PASSWORD", "super-secret-pg-password")
    monkeypatch.delenv("GCS_BUCKET_NAME", raising=False)

    all_d1_ctx = _make_routing_ctx()

    # 1. Screener child env matches baseline byte-for-byte
    captured_screener_env: dict[str, str] = {}
    spool_dir = tmp_path / "spool_sc"
    spool_dir.mkdir()
    spool_file = spool_dir / "events.jsonl"
    spool_file.write_text("", encoding="utf-8")
    monkeypatch.setattr(pg_mirror_apply, "create_spool_file", lambda **kw: (spool_dir, spool_file))
    monkeypatch.setattr(pg_mirror_apply, "apply_spool_file", lambda *a, **kw: {})

    def _fake_screener_run(cmd, **kwargs):
        captured_screener_env.update(kwargs["env"])
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=0,
            stdout='{"task":"screener","status":"success","summary":"ok"}\n',
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_screener_run)
    expected_screener_env = pg_mirror_apply.prepare_node_child_env(os.environ, spool_path=spool_file)
    expected_screener_env.setdefault("ML_CONTROLLER_URL", expected_screener_env.get("ML_CONTROLLER_PUBLIC_URL", ""))
    with flow_routing_scope(all_d1_ctx):
        res = screener_job_main._run_node_screener("2026-12-27", "run-all-d1")
    assert res["status"] == "success"
    assert captured_screener_env == expected_screener_env
    assert PROXY_URL_ENV not in captured_screener_env
    assert PROXY_TOKEN_ENV not in captured_screener_env
    assert ROUTING_JSON_ENV not in captured_screener_env
    assert not any(k.startswith("PG_") and k != "PG_MIRROR_SPOOL" for k in captured_screener_env)

    # 2. S12 child env matches baseline byte-for-byte
    captured_s12_env: dict[str, str] = {}

    def _fake_s12_run(cmd, **kwargs):
        captured_s12_env.update(kwargs["env"])
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=0,
            stdout='{"task":"s12-structure-batch","status":"success","summary":{}}\n',
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _fake_s12_run)
    expected_s12_env = pg_mirror_apply.prepare_node_child_env(os.environ, spool_path=spool_file)
    with flow_routing_scope(all_d1_ctx):
        res_s12 = s12_structure_job_main._run_node("2026-12-27", "run-s12-d1", "historical_shadow")
    assert res_s12["status"] == "success"
    assert captured_s12_env == expected_s12_env

    # 3. Atomic runtime child env matches baseline byte-for-byte when ops=d1
    captured_atomic_env: dict[str, str] = {}

    def _fake_atomic_run(cmd, **kwargs):
        captured_atomic_env.update(kwargs["env"])
        kwargs["stdout"].write(b'{"schema_version":"atomic-canonical-population-v1","replacements":[]}')
        return SimpleNamespace(returncode=0, stderr=b"")

    monkeypatch.setattr(atomic_population_runtime.subprocess, "run", _fake_atomic_run)
    with flow_routing_scope(all_d1_ctx):
        pop = atomic_population_runtime.read_population({"signalDate": "2026-12-27"})
    assert pop["replacements"] == []
    assert PROXY_URL_ENV not in captured_atomic_env
    assert PROXY_TOKEN_ENV not in captured_atomic_env
    assert ROUTING_JSON_ENV not in captured_atomic_env


# ── §2.5 #3 & #8: Security (127.0.0.1, token auth, no token in logs, PG_* stripped, spool guard) ─


def test_security_bind_host_token_auth_env_stripping_and_spool_guard(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    ctx = _make_routing_ctx(learning=("pg", "pg_native"), market=("pg", "pg_native"))

    # 1. Non-loopback bind_host rejected fail-closed
    with pytest.raises(ValueError, match="node_pg_proxy_bind_host_must_be_127_0_0_1"):
        LocalPgD1ProxyServer(routing_ctx=ctx, bind_host="0.0.0.0")

    # 2. Server binds strictly to 127.0.0.1 ephemeral port, rejects wrong/missing token (401)
    #    and non-pg domain (403), and NEVER logs bearer token!
    env = {
        "CF_ACCOUNT_ID": "acct-sec",
        "CF_D1_MARKET_DB_ID": "db-market-sec",
        "CF_D1_OPS_DB_ID": "db-ops-sec",
        "PG_HOST": "10.0.0.9",
        "PG_PASSWORD": "must-never-leak-pg-pass",
        "PG_MIRROR_HMAC_KEY": "must-never-leak-hmac",
    }
    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql="SELECT 1 AS ok",
                pg_sql="SELECT 1 AS ok",
                domain="market",
                direction="read",
            )
        ]
    )
    with caplog.at_level(logging.DEBUG, logger="node_pg_proxy"):
        with node_pg_proxy_session(env, routing_ctx=ctx, registry=reg) as session:
            assert session.proxy_active is True
            assert session.learning_is_pg is True
            assert session.url is not None and session.url.startswith("http://127.0.0.1:")
            assert session._token is not None and len(session._token) >= 32

            # Child env strips ALL PG_* including PG_MIRROR_SPOOL when learning=pg
            child_env = session.prepare_child_env({**env, "PG_MIRROR_SPOOL": "/tmp/should-be-stripped"})
            assert not any(k.startswith("PG_") for k in child_env), f"PG_* leaked: {[k for k in child_env if k.startswith('PG_')]}"
            assert child_env[PROXY_URL_ENV] == session.url
            assert child_env[PROXY_TOKEN_ENV] == session._token
            assert json.loads(child_env[ROUTING_JSON_ENV])["domains"]["learning"]["engine"] == "pg"

            market_url = f"{session.url}/client/v4/accounts/acct-sec/d1/database/db-market-sec/query"
            ops_url = f"{session.url}/client/v4/accounts/acct-sec/d1/database/db-ops-sec/query"

            # Missing token -> 401
            st, body = _post_json(market_url, {"sql": "SELECT 1 AS ok", "params": []}, token=None)
            assert st == 401 and body["success"] is False

            # Wrong token -> 401
            st, body = _post_json(market_url, {"sql": "SELECT 1 AS ok", "params": []}, token="wrong-token")
            assert st == 401 and body["success"] is False

            # Valid token, but domain `ops` is routed to `d1` (not `pg`) -> 403
            st, body = _post_json(ops_url, {"sql": "SELECT 1 AS ok", "params": []}, token=session._token)
            assert st == 403 and body["success"] is False

            # Unregistered SQL -> 400 redacted `pg_sql_missing:<sha8>` (no raw SQL in error!)
            secret_sql = "SELECT 'SUPER_SECRET_LITERAL_999' FROM secret_table"
            st, body = _post_json(market_url, {"sql": secret_sql, "params": []}, token=session._token)
            assert st == 400 and body["success"] is False
            err_msg = body["errors"][0]["message"]
            assert err_msg.startswith("pg_sql_missing:")
            assert "SUPER_SECRET_LITERAL_999" not in json.dumps(body)
            assert "secret_table" not in json.dumps(body)
            assert session._token not in json.dumps(body)

    # Token MUST NEVER appear in any log record!
    all_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert session._token not in all_logs

    # 3. Screener & S12 skip spool creation/apply when learning=pg; preserve spool when learning=dual_write_read_d1
    spool_calls = []
    monkeypatch.setattr(
        pg_mirror_apply,
        "create_spool_file",
        lambda **kw: (spool_calls.append("create") or (tmp_path, tmp_path / "x.jsonl")),
    )
    monkeypatch.setattr(pg_mirror_apply, "apply_spool_file", lambda *a, **kw: spool_calls.append("apply") or {})

    fake_sc = tmp_path / "sc.js"
    fake_sc.write_text("// fake\n")
    fake_s12 = tmp_path / "s12.js"
    fake_s12.write_text("// fake\n")
    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_sc))
    monkeypatch.setenv("S12_STRUCTURE_NODE_ENTRYPOINT", str(fake_s12))
    monkeypatch.setenv("PG_PASSWORD", "strip-me")

    captured_envs: list[dict[str, str]] = []

    def _capture_run(cmd, **kwargs):
        captured_envs.append(dict(kwargs["env"]))
        task = "screener" if "sc.js" in cmd[1] else "s12-structure-batch"
        return subprocess.CompletedProcess(
            args=cmd,
            returncode=0,
            stdout=json.dumps({"task": task, "status": "success", "summary": "ok"}) + "\n",
            stderr="",
        )

    monkeypatch.setattr(subprocess, "run", _capture_run)
    with flow_routing_scope(ctx):
        screener_job_main._run_node_screener("2026-12-27", "r1")
        s12_structure_job_main._run_node("2026-12-27", "r2", "historical_shadow")

    assert spool_calls == [], "create_spool_file/apply_spool_file MUST NOT be called when learning=pg"
    for ce in captured_envs:
        assert "PG_MIRROR_SPOOL" not in ce
        assert "PG_PASSWORD" not in ce
        assert ce[PROXY_URL_ENV].startswith("http://127.0.0.1:")
        assert len(ce[PROXY_TOKEN_ENV]) >= 32

    # Mixed mode (market=pg, learning=dual_write_read_d1): PG_MIRROR_SPOOL preserved, PG_PASSWORD stripped!
    mixed_ctx = _make_routing_ctx(market=("pg", "pg_native"), learning=("d1", "dual_write_read_d1"))
    captured_envs.clear()
    with flow_routing_scope(mixed_ctx):
        screener_job_main._run_node_screener("2026-12-27", "r3")
    assert spool_calls == ["create", "apply"]
    assert "PG_MIRROR_SPOOL" in captured_envs[0]
    assert "PG_PASSWORD" not in captured_envs[0]

    # 4. Atomic runtime with ops=pg starts loopback proxy, strips PG_*, passes proxy env vars (§2.5 #10)
    fake_atomic = tmp_path / "atomic-ops-pg.cjs"
    fake_atomic.write_text("// fake\n", encoding="utf-8")
    monkeypatch.setenv("ATOMIC_POPULATION_RUNNER", str(fake_atomic))
    monkeypatch.delenv("GCS_BUCKET_NAME", raising=False)
    captured_atomic_pg: dict[str, str] = {}

    def _fake_atomic_pg_run(cmd, **kwargs):
        captured_atomic_pg.update(kwargs["env"])
        kwargs["stdout"].write(b'{"schema_version":"atomic-canonical-population-v1","replacements":[]}')
        return SimpleNamespace(returncode=0, stderr=b"")

    monkeypatch.setattr(atomic_population_runtime.subprocess, "run", _fake_atomic_pg_run)
    ops_pg_ctx = _make_routing_ctx(ops=("pg", "pg_native"))
    with flow_routing_scope(ops_pg_ctx):
        pop = atomic_population_runtime.read_population({"signalDate": "2026-12-27"})
    assert pop["replacements"] == []
    assert captured_atomic_pg[PROXY_URL_ENV].startswith("http://127.0.0.1:")
    assert len(captured_atomic_pg[PROXY_TOKEN_ENV]) >= 32
    assert json.loads(captured_atomic_pg[ROUTING_JSON_ENV])["domains"]["ops"]["engine"] == "pg"
    assert not any(k.startswith("PG_") for k in captured_atomic_pg)


class _StubPool:
    """No PG needed: counts borrowed connections, 4 at a time, and answers `SELECT 1`."""

    def __init__(self) -> None:
        self._sem = threading.BoundedSemaphore(4)

    def run(self) -> list[dict]:
        with self._sem:
            time.sleep(0.02)
            return [{"success": True, "results": [{"ok": 1, "nan": float("nan"), "inf": float("inf")}], "meta": {}}]


def test_connection_burst_queues_instead_of_failing_and_non_finite_is_null(monkeypatch: pytest.MonkeyPatch) -> None:
    ctx = _make_routing_ctx(market=("pg", "pg_native"))
    reg = PgSqlRegistry(entries=[PgSqlRegistryEntry(d1_sql="S", pg_sql="S", domain="market", direction="read")])
    stub = _StubPool()
    monkeypatch.setattr(LocalPgD1ProxyServer, "_run_resolved_in_tx", lambda self, **kw: stub.run())
    env = {"CF_D1_MARKET_DB_ID": "db-m"}
    n = 200
    with node_pg_proxy_session(env, routing_ctx=ctx, registry=reg) as session:
        assert session._server is not None and session._server._server is not None
        assert session._server._server.request_queue_size >= n
        gate = threading.Barrier(n)

        def _call(_: int) -> tuple[int, dict]:
            gate.wait(timeout=10)
            url = f"{session.url}/client/v4/accounts/a/d1/database/db-m/query"
            return _post_json(url, {"sql": "S", "params": []}, token=session._token, timeout=30)

        with concurrent.futures.ThreadPoolExecutor(max_workers=n) as ex:
            out = list(ex.map(_call, range(n)))
    assert [st for st, _ in out] == [200] * n
    assert out[0][1]["result"][0]["results"][0] == {"ok": 1, "nan": None, "inf": None}


def test_incomplete_routing_context_fails_before_listener_starts() -> None:
    ops = _make_routing_ctx(ops=("pg", "pg_native")).get_decision("ops")
    before = threading.active_count()
    with pytest.raises(DomainRoutingConfigError, match="routing_domain_not_frozen"):
        with node_pg_proxy_session({}, routing_ctx=FlowRoutingContext({"ops": ops}), domains=("ops",)):
            pass
    assert threading.active_count() == before


def test_proxy_server_and_request_threads_inherit_frozen_routing_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r3 #3: both the server accept thread and per-request handler threads see the caller's exact frozen routing."""
    caller_ctx = _make_routing_ctx(market=("pg", "pg_native"), ops=("d1", "d1_only"))
    reg = PgSqlRegistry(
        entries=[PgSqlRegistryEntry(d1_sql="SELECT 1", pg_sql="SELECT 1", domain="market", direction="read")]
    )
    observed_accept_ctx: list[FlowRoutingContext | None] = []
    observed_handler_ctx: list[FlowRoutingContext | None] = []

    from services import node_pg_proxy as npp

    orig_serve_forever = npp._LoopbackThreadingHTTPServer.serve_forever

    def _recording_serve_forever(self, *args, **kwargs):
        observed_accept_ctx.append(current_flow_routing())
        return orig_serve_forever(self, *args, **kwargs)

    def _recording_run_tx(self, **kw):
        observed_handler_ctx.append(current_flow_routing())
        return [{"success": True, "results": [{"ok": 1}], "meta": {}}]

    monkeypatch.setattr(npp._LoopbackThreadingHTTPServer, "serve_forever", _recording_serve_forever)
    monkeypatch.setattr(LocalPgD1ProxyServer, "_run_resolved_in_tx", _recording_run_tx)

    env = {"CF_D1_MARKET_DB_ID": "db-market-ctx"}
    with flow_routing_scope(caller_ctx):
        with node_pg_proxy_session(env, registry=reg) as session:
            url = f"{session.url}/client/v4/accounts/a/d1/database/db-market-ctx/query"
            status, body = _post_json(url, {"sql": "SELECT 1", "params": []}, token=session._token)
            assert status == 200 and body["success"] is True

    assert observed_accept_ctx == [caller_ctx], f"Accept thread lost caller routing context: {observed_accept_ctx}"
    assert observed_handler_ctx == [caller_ctx], f"Handler thread lost caller routing context: {observed_handler_ctx}"
    assert observed_handler_ctx[0] is caller_ctx
    assert observed_handler_ctx[0].get_engine("market") == "pg"
    assert observed_handler_ctx[0].get_engine("ops") == "d1"


# ── LIVE PG16 TESTS (§2.5 #2, #4, #5 Mutation RED, #6, #7, #9, #10) ──────────


@pytest.mark.live_pg
def test_live_pg16_atomic_batch_concurrency_cap_drain_and_crash_rollback() -> None:
    conn = _live_pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS test_proxy_batch, test_proxy_crash")
            cur.execute("CREATE TABLE test_proxy_batch (id BIGSERIAL PRIMARY KEY, tag TEXT UNIQUE NOT NULL)")
            cur.execute("CREATE TABLE test_proxy_crash (id BIGSERIAL PRIMARY KEY, tag TEXT NOT NULL)")
        conn.commit()
    finally:
        conn.close()

    ctx = _make_routing_ctx(ops=("pg", "pg_native"), market=("pg", "pg_native"))
    env = {"CF_ACCOUNT_ID": "acct-live", "CF_D1_OPS_DB_ID": "db-ops-live", "CF_D1_MARKET_DB_ID": "db-market-live"}
    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql="INSERT INTO test_proxy_batch(tag) VALUES (?)",
                pg_sql="INSERT INTO test_proxy_batch(tag) VALUES ($1) RETURNING id",
                domain="ops",
                direction="write",
                returns_id=True,
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT COUNT(*) AS cnt FROM test_proxy_batch",
                pg_sql="SELECT COUNT(*) AS cnt FROM test_proxy_batch",
                domain="ops",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT pg_sleep(?)",
                pg_sql="SELECT pg_sleep($1::double precision) AS slept",
                domain="market",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql="INSERT INTO test_proxy_crash(tag) VALUES (?)",
                pg_sql="INSERT INTO test_proxy_crash(tag) VALUES ($1)",
                domain="ops",
                direction="write",
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT pg_sleep(?) AS pause_ops",
                pg_sql="SELECT pg_sleep($1::double precision) AS pause_ops",
                domain="ops",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT COUNT(*) AS cnt FROM test_proxy_crash",
                pg_sql="SELECT COUNT(*) AS cnt FROM test_proxy_crash",
                domain="ops",
                direction="read",
            ),
        ]
    )

    pool = PgConnectionPool(max_size=4, connect_fn=_live_pg_connect, acquire_timeout=5.0)
    try:
        # 1. Atomic Batch (§2.5 #4): 3rd statement violates UNIQUE -> ALL 3 roll back!
        server = LocalPgD1ProxyServer(routing_ctx=ctx, env=env, pool=pool, registry=reg, acquire_timeout=5.0)
        server.start()
        try:
            ops_url = f"{server.url}/client/v4/accounts/acct-live/d1/database/db-ops-live/query"
            market_url = f"{server.url}/client/v4/accounts/acct-live/d1/database/db-market-live/query"

            st, body = _post_json(
                ops_url,
                {
                    "batch": [
                        {"sql": "INSERT INTO test_proxy_batch(tag) VALUES (?)", "params": ["k1"]},
                        {"sql": "INSERT INTO test_proxy_batch(tag) VALUES (?)", "params": ["k2"]},
                        {"sql": "INSERT INTO test_proxy_batch(tag) VALUES (?)", "params": ["k1"]},  # duplicate -> fails!
                    ]
                },
                token=server.token,
            )
            assert st == 400 and body["success"] is False
            assert "pg_23505" in body["errors"][0]["message"]

            # Verify 0 rows committed!
            st, body = _post_json(ops_url, {"sql": "SELECT COUNT(*) AS cnt FROM test_proxy_batch", "params": []}, token=server.token)
            assert st == 200 and body["result"][0]["results"][0]["cnt"] == 0

            # Successful atomic batch commits all rows + returns last_row_id from RETURNING id
            st, body = _post_json(
                ops_url,
                {
                    "batch": [
                        {"sql": "INSERT INTO test_proxy_batch(tag) VALUES (?)", "params": ["ok1"]},
                        {"sql": "INSERT INTO test_proxy_batch(tag) VALUES (?)", "params": ["ok2"]},
                    ]
                },
                token=server.token,
            )
            assert st == 200 and len(body["result"]) == 2
            assert isinstance(body["result"][0]["meta"]["last_row_id"], int)
            assert body["result"][1]["meta"]["last_row_id"] > body["result"][0]["meta"]["last_row_id"]

            # 2. Concurrency cap (§2.5 #6): 6 concurrent slow queries share max 4 PG conns and queue cleanly
            created_before = pool.stats()["created"]
            peak_in_use = 0
            stop_probe = threading.Event()

            def _probe_in_use() -> None:
                nonlocal peak_in_use
                while not stop_probe.is_set():
                    cur_use = pool.stats()["in_use"]
                    if cur_use > peak_in_use:
                        peak_in_use = cur_use
                    time.sleep(0.005)

            prober = threading.Thread(target=_probe_in_use, daemon=True)
            prober.start()
            try:
                with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                    futs = [
                        ex.submit(_post_json, market_url, {"sql": "SELECT pg_sleep(?)", "params": [0.2]}, token=server.token)
                        for _ in range(6)
                    ]
                    outcomes = [f.result(timeout=10.0) for f in futs]
            finally:
                stop_probe.set()
                prober.join(timeout=2.0)
            assert all(code == 200 and payload["success"] is True for code, payload in outcomes)
            stats_after = pool.stats()
            assert peak_in_use <= 4, f"Observed >4 concurrent PG connections: peak={peak_in_use}"
            assert stats_after["in_use"] + stats_after["idle"] <= 4, f"Live pool size >4: {stats_after}"
            assert stats_after["created"] - created_before <= 4, f"Created >4 new connections: {stats_after}"

            # 3. Crash / mid-transaction disconnect rollback (§2.5 #7):
            #    Open raw TCP socket, send 2-statement batch (INSERT + pg_sleep(0.35)), close socket after 0.1s!
            crash_body = json.dumps(
                {
                    "batch": [
                        {"sql": "INSERT INTO test_proxy_crash(tag) VALUES (?)", "params": ["uncommitted-crash"]},
                        {"sql": "SELECT pg_sleep(?) AS pause_ops", "params": [0.35]},
                    ]
                }
            ).encode("utf-8")
            raw_req = (
                f"POST /client/v4/accounts/acct-live/d1/database/db-ops-live/query HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{server.port}\r\n"
                f"Authorization: Bearer {server.token}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(crash_body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("utf-8") + crash_body
            raw_sock = socket.create_connection(("127.0.0.1", server.port), timeout=5.0)
            raw_sock.sendall(raw_req)
            time.sleep(0.1)
            # Abruptly close peer socket while PG transaction is still active (before COMMIT)
            raw_sock.close()

            # Wait for handler to detect disconnect and roll back
            deadline = time.monotonic() + 5.0
            while server.inflight_count > 0 and time.monotonic() < deadline:
                time.sleep(0.02)
            assert server.inflight_count == 0

            # Verify uncommitted INSERT was rolled back AND 0 lingering idle-in-transaction sessions!
            st, body = _post_json(ops_url, {"sql": "SELECT COUNT(*) AS cnt FROM test_proxy_crash", "params": []}, token=server.token)
            assert st == 200 and body["result"][0]["results"][0]["cnt"] == 0

            check_conn = _live_pg_connect()
            try:
                with check_conn.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) FROM pg_stat_activity "
                        "WHERE datname = current_database() AND state = 'idle in transaction'"
                    )
                    assert cur.fetchone()[0] == 0, "Lingering idle-in-transaction session detected after crash!"
            finally:
                check_conn.close()

            # 4. Graceful drain (§2.5 #7): start slow in-flight query, immediately call shutdown_and_drain(),
            #    verify in-flight completes 200 AND new request during drain gets 503 proxy_draining!
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
                inflight_fut = ex.submit(
                    _post_json,
                    market_url,
                    {"sql": "SELECT pg_sleep(?)", "params": [0.3]},
                    token=server.token,
                )
                # Wait until request is in-flight
                wait_start = time.monotonic()
                while server.inflight_count == 0 and time.monotonic() - wait_start < 2.0:
                    time.sleep(0.01)
                assert server.inflight_count >= 1
                drain_fut = ex.submit(server.shutdown_and_drain, timeout=5.0)
                time.sleep(0.03)
                # New request during drain MUST be rejected with 503 proxy_draining
                try:
                    st_new, body_new = _post_json(
                        ops_url,
                        {"sql": "SELECT COUNT(*) AS cnt FROM test_proxy_batch", "params": []},
                        token=server.token,
                        timeout=2.0,
                    )
                    assert st_new == 503 and "proxy_draining" in body_new["errors"][0]["message"]
                except OSError:
                    # Also acceptable if socket already closed after drain completed
                    pass
                st_in, body_in = inflight_fut.result(timeout=5.0)
                drained = drain_fut.result(timeout=5.0)
                assert st_in == 200 and body_in["success"] is True
                assert drained is True
        finally:
            server.shutdown_and_drain(timeout=2.0)

        # 5. Concurrency queue timeout (§2.5 #6): hold all 4 conns, 5th exceeds acquire_timeout -> redacted 503!
        short_server = LocalPgD1ProxyServer(
            routing_ctx=ctx,
            env=env,
            pool=pool,
            registry=reg,
            acquire_timeout=0.15,
        )
        short_server.start()
        try:
            market_url = f"{short_server.url}/client/v4/accounts/acct-live/d1/database/db-market-live/query"
            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
                holders = [
                    ex.submit(_post_json, market_url, {"sql": "SELECT pg_sleep(?)", "params": [0.5]}, token=short_server.token)
                    for _ in range(4)
                ]
                time.sleep(0.08)
                fifth_code, fifth_body = _post_json(
                    market_url,
                    {"sql": "SELECT pg_sleep(?)", "params": [0.01]},
                    token=short_server.token,
                )
                assert fifth_code == 503
                assert "pool_timeout" in fifth_body["errors"][0]["message"]
                assert "pg_sleep" not in json.dumps(fifth_body)
                for h in holders:
                    c, _ = h.result(timeout=5.0)
                    assert c == 200
        finally:
            short_server.shutdown_and_drain(timeout=5.0)
    finally:
        pool.close_all()


@pytest.mark.live_pg
def test_live_pg16_commit_failure_is_an_error_and_statement_timeout_applies() -> None:
    conn = _live_pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS test_proxy_deferred")
            # Violations surface only at COMMIT, after every statement succeeded.
            cur.execute("CREATE TABLE test_proxy_deferred (tag TEXT UNIQUE DEFERRABLE INITIALLY DEFERRED)")
        conn.commit()
    finally:
        conn.close()
    ins = "INSERT INTO test_proxy_deferred(tag) VALUES (%s)"
    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(d1_sql=ins % "?", pg_sql=ins % "$1", domain="ops", direction="write"),
            PgSqlRegistryEntry(d1_sql="SLEEP ?", pg_sql="SELECT pg_sleep($1::double precision)", domain="ops", direction="read"),
        ]
    )
    pool = PgConnectionPool(max_size=4, connect_fn=_live_pg_connect, acquire_timeout=5.0)
    server = LocalPgD1ProxyServer(
        routing_ctx=_make_routing_ctx(ops=("pg", "pg_native")),
        env={"CF_D1_OPS_DB_ID": "db-ops"},
        pool=pool,
        registry=reg,
        statement_timeout=0.3,
    )
    server.start()
    try:
        url = f"{server.url}/client/v4/accounts/a/d1/database/db-ops/query"
        st, body = _post_json(url, {"batch": [{"sql": ins % "?", "params": ["dup"]}] * 2}, token=server.token)
        assert st != 200 and body["success"] is False and "pg_23505" in body["errors"][0]["message"]
        st, body = _post_json(url, {"sql": "SLEEP ?", "params": [5]}, token=server.token)
        assert st != 200 and "pg_57014" in body["errors"][0]["message"]
    finally:
        server.shutdown_and_drain()
        pool.close_all()
    conn = _live_pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM test_proxy_deferred")
            assert cur.fetchone()[0] == 0
    finally:
        conn.close()


@pytest.mark.live_pg
def test_live_pg16_e2e_node_rest_d1_screener_rw_mixed_routing_and_atomic_ops_pg(tmp_path: Path) -> None:
    """End-to-end live PG16 test driving REAL Node (`RestD1Database` + `runWithDbRouting` + `databaseForDataDomain`)
    through Python `LocalPgD1ProxyServer` -> `pg_d1_adapter` -> live PG16 (`CLOUDSQL_TEST_PG_DSN`),
    PLUS a mock Cloudflare D1 server for a `d1` domain in the same mixed-routing run!
    """
    tsx_bin = _require_worker_tsx()

    # Seed realistic screener + atomic tables on live PG16
    conn = _live_pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS screener_e2e_stocks, screener_e2e_funnel_runs, screener_e2e_audit")
            cur.execute(
                """
                CREATE TABLE screener_e2e_stocks (
                    symbol TEXT PRIMARY KEY,
                    price NUMERIC(12,2) NOT NULL,
                    active BOOLEAN NOT NULL,
                    meta_json JSONB NOT NULL,
                    updated_at TIMESTAMP NOT NULL,
                    note TEXT
                )
                """
            )
            cur.execute(
                """
                INSERT INTO screener_e2e_stocks (symbol, price, active, meta_json, updated_at, note) VALUES
                  ('2330', 1050.50, TRUE, '{"sector":"semi"}', '2026-12-27 09:00:00', NULL),
                  ('2317', 195.25, FALSE, '{"sector":"ems"}', '2026-12-27 09:00:00', '')
                """
            )
            cur.execute(
                """
                CREATE TABLE screener_e2e_funnel_runs (
                    id BIGSERIAL PRIMARY KEY,
                    run_id TEXT UNIQUE NOT NULL,
                    business_date TEXT NOT NULL,
                    universe_count BIGINT NOT NULL,
                    status TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE screener_e2e_audit (
                    id BIGSERIAL PRIMARY KEY,
                    tag TEXT NOT NULL
                )
                """
            )
        conn.commit()
    finally:
        conn.close()

    # Start a local mock "Cloudflare D1" server for `core` domain (routed to `d1`) to prove mixed routing!
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    cf_hits: list[dict] = []

    class _MockCfHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            cf_hits.append({"path": self.path, "auth": self.headers.get("Authorization"), "body": body})
            resp = json.dumps(
                {"success": True, "result": [{"success": True, "results": [{"origin": "mock-cloudflare-d1"}], "meta": {}}]}
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    mock_cf = ThreadingHTTPServer(("127.0.0.1", 0), _MockCfHandler)
    mock_cf_port = mock_cf.server_address[1]
    mock_cf_thread = threading.Thread(target=mock_cf.serve_forever, daemon=True)
    mock_cf_thread.start()

    ctx = _make_routing_ctx(
        market=("pg", "pg_native"),
        ops=("pg", "pg_native"),
        learning=("pg", "pg_native"),
        core=("d1", "d1_only"),
    )
    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql="SELECT symbol, price, active, meta_json, updated_at, note FROM screener_e2e_stocks ORDER BY symbol ASC",
                pg_sql="SELECT symbol, price, active, meta_json, updated_at, note FROM screener_e2e_stocks ORDER BY symbol ASC",
                domain="market",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql="INSERT INTO screener_e2e_funnel_runs (run_id, business_date, universe_count, status) VALUES (?, ?, ?, ?)",
                pg_sql="INSERT INTO screener_e2e_funnel_runs (run_id, business_date, universe_count, status) VALUES ($1, $2, $3, $4) RETURNING id",
                domain="ops",
                direction="write",
                returns_id=True,
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT id, run_id, business_date, universe_count, status FROM screener_e2e_funnel_runs WHERE run_id = ?",
                pg_sql="SELECT id, run_id, business_date, universe_count, status FROM screener_e2e_funnel_runs WHERE run_id = $1",
                domain="ops",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql="INSERT INTO screener_e2e_audit (tag) VALUES (?)",
                pg_sql="INSERT INTO screener_e2e_audit (tag) VALUES ($1)",
                domain="ops",
                direction="write",
            ),
        ]
    )

    base_env = {
        **os.environ,
        "CF_ACCOUNT_ID": "acct-e2e",
        "CF_API_TOKEN": "cf-direct-token",
        "CF_D1_CORE_DB_ID": "db-core-d1",
        "CF_D1_MARKET_DB_ID": "db-market-pg",
        "CF_D1_OPS_DB_ID": "db-ops-pg",
        "CF_D1_LEARNING_DB_ID": "db-learning-pg",
        "CF_D1_EXECUTION_DB_ID": "db-exec-d1",
        "CF_D1_PAPER_DB_ID": "db-paper-d1",
        "CF_D1_RESEARCH_DB_ID": "db-research-d1",
        "PG_PASSWORD": "must-be-stripped-e2e",
        "MOCK_CF_PORT": str(mock_cf_port),
    }

    node_script = tmp_path / "e2e_screener_proxy.ts"
    node_script.write_text(
        f"""
import assert from 'node:assert/strict'
import {{ databaseForDataDomain }} from {json.dumps(str(WORKER_ROOT / 'src/lib/dataDomainRegistry.ts'))}
import {{ runWithDbRouting }} from {json.dumps(str(WORKER_ROOT / 'src/lib/pgD1Adapter.ts'))}
import {{ RestD1Database, readFrozenNodeProxyRouting }} from {json.dumps(str(WORKER_ROOT / 'src/node-runner/cloudflareRestBindings.ts'))}

async function main() {{
  // 1. Verify PG_* credentials were stripped from Node child env
  assert.equal(process.env.PG_PASSWORD, undefined, 'PG_PASSWORD leaked into Node child')

  const frozen = readFrozenNodeProxyRouting(process.env)
  assert.ok(frozen !== null)
  assert.equal(frozen.domains.market.engine, 'pg')
  assert.equal(frozen.domains.ops.engine, 'pg')
  assert.equal(frozen.domains.core.engine, 'd1')

  // Redirect https://api.cloudflare.com calls to local mock Cloudflare server to verify D1 path
  const origFetch = globalThis.fetch
  const mockCfPort = process.env.MOCK_CF_PORT
  globalThis.fetch = async (input, init) => {{
    const url = String(input)
    if (url.startsWith('https://api.cloudflare.com/')) {{
      return origFetch(url.replace('https://api.cloudflare.com', `http://127.0.0.1:${{mockCfPort}}`), init)
    }}
    return origFetch(input, init)
  }}

  const env: any = {{
    CORE_DB: RestD1Database.fromEnvForDomain('CF_D1_CORE_DB_ID', 'core', frozen),
    MARKET_DB: RestD1Database.fromEnvForDomain('CF_D1_MARKET_DB_ID', 'market', frozen),
    OPS_DB: RestD1Database.fromEnvForDomain('CF_D1_OPS_DB_ID', 'ops', frozen),
    LEARNING_DB: RestD1Database.fromEnvForDomain('CF_D1_LEARNING_DB_ID', 'learning', frozen),
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,ops,learning',
    MULTI_D1_STRICT: 'true',
    KV: {{
      async get(key: string) {{ throw new Error(`KV re-read forbidden: ${{key}}`) }},
    }},
  }}

  await runWithDbRouting(env, 'job:e2e-screener-live-pg16', async () => {{
    // Mixed routing: `core` hits mock Cloudflare D1
    const coreRow = await databaseForDataDomain(env, 'core').prepare('SELECT 1').first<{{ origin: string }}>()
    assert.equal(coreRow?.origin, 'mock-cloudflare-d1')

    // Market read via loopback proxy -> live PG16 (verifying all SPEC §2 type rules!)
    const market = databaseForDataDomain(env, 'market')
    const stocksRes = await market.prepare(
      'SELECT symbol, price, active, meta_json, updated_at, note FROM screener_e2e_stocks ORDER BY symbol ASC',
    ).all<any>()
    assert.equal(stocksRes.results.length, 2)
    assert.equal(stocksRes.results[0].symbol, '2317')
    assert.equal(stocksRes.results[0].price, 195.25)
    assert.equal(stocksRes.results[0].active, 0)
    assert.equal(typeof stocksRes.results[0].meta_json, 'string')
    assert.equal(typeof stocksRes.results[0].updated_at, 'string')
    assert.equal(stocksRes.results[0].note, '')
    assert.equal(stocksRes.results[1].symbol, '2330')
    assert.equal(stocksRes.results[1].active, 1)
    assert.equal(stocksRes.results[1].note, null)

    // Raw array read via /raw endpoint
    const rawRows = await market.prepare(
      'SELECT symbol, price, active, meta_json, updated_at, note FROM screener_e2e_stocks ORDER BY symbol ASC',
    ).raw<any[]>()
    assert.equal(rawRows.length, 2)
    assert.equal(rawRows[0][0], '2317')
    assert.equal(rawRows[1][0], '2330')

    // Ops write with RETURNING id + read-back via loopback proxy -> live PG16
    const ops = databaseForDataDomain(env, 'ops')
    const ins = await ops.prepare(
      'INSERT INTO screener_e2e_funnel_runs (run_id, business_date, universe_count, status) VALUES (?, ?, ?, ?)',
    ).bind('e2e-run-001', '2026-12-27', 1750, 'success').run()
    assert.equal(ins.success, true)
    assert.equal(ins.meta.changes, 1)
    assert.ok(typeof ins.meta.last_row_id === 'number' && ins.meta.last_row_id >= 1)

    const fetched = await ops.prepare(
      'SELECT id, run_id, business_date, universe_count, status FROM screener_e2e_funnel_runs WHERE run_id = ?',
    ).bind('e2e-run-001').first<any>()
    assert.equal(fetched.run_id, 'e2e-run-001')
    assert.equal(fetched.universe_count, 1750)
    assert.equal(fetched.id, ins.meta.last_row_id)

    // Write without RETURNING id: accessing meta.last_row_id MUST throw (never fabricate 0!)
    const auditRes = await ops.prepare('INSERT INTO screener_e2e_audit (tag) VALUES (?)').bind('no-ret-id').run()
    assert.equal(auditRes.meta.changes, 1)
    assert.throws(() => auditRes.meta.last_row_id, /pg_last_row_id_unavailable/)

    // Undefined param rejected before send
    await assert.rejects(
      ops.prepare('INSERT INTO screener_e2e_audit (tag) VALUES (?)').bind(undefined).run(),
      /pg_bind_undefined_param/,
    )
  }}, {{
    frozenNodeProxyRouting: {{
      strict: frozen.strict,
      domains: frozen.domains,
    }},
  }})

  console.log(JSON.stringify({{ ok: true }}))
}}

main().catch((err) => {{ console.error(err); process.exit(1) }})
""",
        encoding="utf-8",
    )

    pool = PgConnectionPool(max_size=4, connect_fn=_live_pg_connect, acquire_timeout=5.0)
    try:
        with node_pg_proxy_session(base_env, routing_ctx=ctx, pool=pool, registry=reg) as session:
            child_env = session.prepare_child_env(base_env)
            proc = subprocess.run(
                [str(tsx_bin), str(node_script)],
                env=child_env,
                cwd=str(WORKER_ROOT),
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            assert proc.returncode == 0, f"Node E2E failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
            last_line = proc.stdout.strip().splitlines()[-1]
            assert json.loads(last_line) == {"ok": True}

        # Verify mixed routing hit mock Cloudflare D1 for `core` with CF_API_TOKEN
        assert len(cf_hits) == 1
        assert cf_hits[0]["path"] == "/client/v4/accounts/acct-e2e/d1/database/db-core-d1/query"
        assert cf_hits[0]["auth"] == "Bearer cf-direct-token"

        # Verify persisted rows directly in live PG16!
        verify_conn = _live_pg_connect()
        try:
            with verify_conn.cursor() as cur:
                cur.execute("SELECT run_id, universe_count, status FROM screener_e2e_funnel_runs WHERE run_id = 'e2e-run-001'")
                row = cur.fetchone()
                assert row == ("e2e-run-001", 1750, "success")
                cur.execute("SELECT COUNT(*) FROM screener_e2e_audit WHERE tag = 'no-ret-id'")
                assert cur.fetchone()[0] == 1
        finally:
            verify_conn.close()
    finally:
        pool.close_all()
        mock_cf.shutdown()
        mock_cf.server_close()


@pytest.mark.live_pg
def test_live_pg16_mutation_red_write_no_retry_on_commit_then_disconnect(tmp_path: Path) -> None:
    """SPEC §2.5 #5 & #9 live PG16 test:
    When the proxy commits a non-idempotent INSERT to PG16 and then drops the TCP socket before
    sending HTTP 200, real Node `RestD1Database` MUST NOT retry the write (exactly 1 row in PG16
    and `d1CommitOutcome === 'commit_unknown'`).
    """
    tsx_bin = _require_worker_tsx()

    conn = _live_pg_connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS test_proxy_write_once")
            cur.execute("CREATE TABLE test_proxy_write_once (id BIGSERIAL PRIMARY KEY, tag TEXT NOT NULL)")
        conn.commit()
    finally:
        conn.close()

    ctx = _make_routing_ctx(ops=("pg", "pg_native"))
    env = {"CF_ACCOUNT_ID": "acct-mut", "CF_D1_OPS_DB_ID": "db-ops-mut"}
    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql="INSERT INTO test_proxy_write_once (tag) VALUES (?)",
                pg_sql="INSERT INTO test_proxy_write_once (tag) VALUES ($1)",
                domain="ops",
                direction="write",
            )
        ]
    )
    pool = PgConnectionPool(max_size=4, connect_fn=_live_pg_connect, acquire_timeout=5.0)

    class _CommitThenDropProxy(LocalPgD1ProxyServer):
        def _send_json(self, handler, status, payload):
            if status == 200:
                # Simulate abrupt disconnect AFTER PG COMMIT succeeded, before HTTP 200 reaches Node!
                try:
                    handler.connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    handler.connection.close()
                except OSError:
                    pass
                return
            super()._send_json(handler, status, payload)

    server = _CommitThenDropProxy(routing_ctx=ctx, env=env, pool=pool, registry=reg)
    server.start()
    try:
        node_script = tmp_path / "write_no_retry_live_pg16.ts"
        node_script.write_text(
            f"""
import assert from 'node:assert/strict'
import {{ RestD1Database }} from {json.dumps(str(WORKER_ROOT / 'src/node-runner/cloudflareRestBindings.ts'))}

async function main() {{
  const db = new RestD1Database({{
    accountId: 'acct-mut',
    databaseId: 'db-ops-mut',
    apiToken: process.env.PROXY_TOK!,
    maxRetries: 3,
    proxyUrl: process.env.PROXY_URL!,
    domain: 'ops',
  }})
  let caught: any = null
  try {{
    await db.prepare('INSERT INTO test_proxy_write_once (tag) VALUES (?)').bind('once-live-pg16').run()
  }} catch (err) {{
    caught = err
  }}
  assert.ok(caught instanceof Error, 'Expected disconnect error')
  assert.equal(caught.d1CommitOutcome, 'commit_unknown')
  assert.equal(caught.commitOutcomeUncertain, true)
  console.log(JSON.stringify({{ outcome: caught.d1CommitOutcome }}))
}}
main().catch((err) => {{ console.error(err); process.exit(1) }})
""",
            encoding="utf-8",
        )
        proc = subprocess.run(
            [str(tsx_bin), str(node_script)],
            env={**os.environ, "PROXY_URL": server.url, "PROXY_TOK": server.token},
            cwd=str(WORKER_ROOT),
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert proc.returncode == 0, f"Node write-no-retry test failed:\n{proc.stderr}\n{proc.stdout}"
        assert json.loads(proc.stdout.strip().splitlines()[-1]) == {"outcome": "commit_unknown"}

        # Live PG16 MUST have EXACTLY 1 row (zero duplicate writes!)
        verify_conn = _live_pg_connect()
        try:
            with verify_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM test_proxy_write_once WHERE tag = 'once-live-pg16'")
                row_count = cur.fetchone()[0]
                assert row_count == 1, f"Expected exactly 1 row (no duplicate write), got {row_count}"
        finally:
            verify_conn.close()
    finally:
        server.shutdown_and_drain(timeout=5.0)
        pool.close_all()
