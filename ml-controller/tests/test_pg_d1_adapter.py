"""Card #988 W1 tests: Controller single-entry PG D1 adapter, psycopg pool (max 4),
request/job routing scope, SQL registry hook, and ALL 11 SPEC §2 fidelity rules
(unit + live PG16 integration).
"""
from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from services import d1_client, d1_domain_client
from services.pg_d1_adapter import (
    DB_ROUTING_STRICT_KV_KEY,
    MAX_POOL_CONNECTIONS,
    UNDEFINED_PARAM,
    DbRoutingMiddleware,
    PgConnectionPool,
    PgDynamicSqlTemplate,
    PgSqlMissingError,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    controller_db_routing_scope,
    freeze_controller_db_routing,
    get_db_routing_scope_missing_counts,
    normalize_dynamic_sql_pattern,
    register_pg_sql_registry,
    reset_db_routing_scope_missing_counts,
    resolve_domain_for_database_id,
    set_db_routing_strict_for_testing,
    set_process_pg_pool,
    sql_sha8,
)
from services.pg_native_routing import (
    DomainRoutingConfigError,
    PgExecutionError,
    create_frozen_flow_routing,
    current_flow_routing,
    flow_routing_scope,
)


def _set_domain_env(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    ids = {
        "core": "db-core-id",
        "market": "db-market-id",
        "learning": "db-learning-id",
        "ops": "db-ops-id",
        "execution": "db-exec-id",
        "paper": "db-paper-id",
        "research": "db-research-id",
    }
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(ids.keys()))
    monkeypatch.setenv("MULTI_D1_STRICT", "true")
    monkeypatch.setenv("CF_D1_CORE_DB_ID", ids["core"])
    monkeypatch.setenv("CF_D1_MARKET_DB_ID", ids["market"])
    monkeypatch.setenv("CF_D1_LEARNING_DB_ID", ids["learning"])
    monkeypatch.setenv("CF_D1_OPS_DB_ID", ids["ops"])
    monkeypatch.setenv("CF_D1_EXECUTION_DB_ID", ids["execution"])
    monkeypatch.setenv("CF_D1_PAPER_DB_ID", ids["paper"])
    monkeypatch.setenv("CF_D1_RESEARCH_DB_ID", ids["research"])
    return ids


# ─── Unit Tests (No PG16 required) ───────────────────────────────────────────


def test_resolve_domain_for_database_id_and_d1_zero_regression(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    ids = _set_domain_env(monkeypatch)
    for dom, db_id in ids.items():
        assert resolve_domain_for_database_id(db_id) == dom
    assert resolve_domain_for_database_id("unknown-legacy-id") is None

    # D1 mode: byte-identical pass-through to _post / _post_raw without touching PG
    seen: list[tuple[str, dict[str, Any], str | None]] = []

    def fake_post(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        seen.append(("post", body, database_id))
        return {"success": True, "result": [{"results": [{"ok": 1}], "meta": {"changes": 1}}]}

    def fake_post_raw(body: dict[str, Any], timeout: float = 60.0, database_id: str | None = None, max_attempts: int | None = None) -> dict[str, Any]:
        seen.append(("post_raw", body, database_id))
        return {"success": True, "result": [{"success": True, "results": {"columns": ["ok"], "rows": [[1]]}, "meta": {"changes": 1}}]}

    monkeypatch.setattr(d1_client, "_post", fake_post)
    monkeypatch.setattr(d1_client, "_post_raw", fake_post_raw)
    monkeypatch.setattr(d1_client, "WORKER_URL", "")
    monkeypatch.setattr(d1_client, "WORKER_AUTH", "")

    ctx = create_frozen_flow_routing({d: "d1" for d in ids})
    with flow_routing_scope(ctx):
        assert d1_client.query("SELECT 1 AS ok", [42], database_id=ids["core"]) == [{"ok": 1}]
        exec_res = d1_client.execute("INSERT INTO t VALUES (?)", [1], database_id=ids["ops"])
        assert exec_res["meta"]["changes"] == 1
        batch_res = d1_client.batch_execute([("INSERT INTO t VALUES (?)", [1])], database_id=ids["ops"])
        assert batch_res["success_count"] == 1
        raw_res = d1_client.read_raw_batch([{"sql": "SELECT 1 AS ok", "params": []}], database_id=ids["market"])
        assert raw_res == [[{"ok": 1}]]

    assert len(seen) == 4
    assert seen[0] == ("post", {"sql": "SELECT 1 AS ok", "params": [42]}, ids["core"])
    assert seen[1] == ("post", {"sql": "INSERT INTO t VALUES (?)", "params": [1]}, ids["ops"])
    assert get_db_routing_scope_missing_counts() == {}


def test_missing_scope_strict_off_vs_on_and_mid_flow_freeze(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    ids = _set_domain_env(monkeypatch)
    monkeypatch.setattr(
        d1_client,
        "_post",
        lambda body, timeout=60.0, database_id=None, max_attempts=None: {
            "success": True,
            "result": [{"results": [{"x": 1}], "meta": {}}],
        },
    )

    # Strict OFF -> falls back to D1 AND records db_routing_scope_missing:<entry>
    rows = d1_client.query("SELECT 1 AS x", database_id=ids["core"])
    assert rows == [{"x": 1}]
    assert get_db_routing_scope_missing_counts()["db_routing_scope_missing:d1_client.query:core"] == 1

    # Strict ON -> fails closed immediately!
    set_db_routing_strict_for_testing(True)
    with pytest.raises(DomainRoutingConfigError, match="db_routing_scope_missing:core"):
        d1_client.query("SELECT 1 AS x", database_id=ids["core"])

    # Freeze once from KV; mid-flow KV mutation never flips engine
    reset_db_routing_scope_missing_counts()
    kv_store = {f"db:routing:v1:{d}": json.dumps({"mode": "d1_only"}) for d in ids}
    kv_store[DB_ROUTING_STRICT_KV_KEY] = "true"
    reads = 0

    def kv_reader(key: str) -> str | None:
        nonlocal reads
        reads += 1
        return kv_store.get(key)

    with controller_db_routing_scope("job:test", kv_reader=kv_reader) as ctx:
        reads_after_freeze = reads
        assert ctx.get_engine("core") == "d1"
        kv_store["db:routing:v1:core"] = json.dumps({"mode": "pg_only"})
        assert current_flow_routing().get_engine("core") == "d1"
        assert reads == reads_after_freeze

    # Next scope sees pg_only
    with controller_db_routing_scope("job:test2", kv_reader=kv_reader) as ctx2:
        assert ctx2.get_engine("core") == "pg"
    reset_db_routing_scope_missing_counts()


def test_asgi_db_routing_middleware_freezes_once_per_request(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    observed_flow_ids: list[str] = []

    async def inner_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
        ctx = current_flow_routing()
        assert ctx is not None
        assert ctx.get_engine("core") == "d1"
        observed_flow_ids.append(ctx.flow_id)

    monkeypatch.setattr(
        "services.pg_d1_adapter.freeze_controller_db_routing",
        lambda *, flow_id=None, kv_reader=None: create_frozen_flow_routing(
            {d: "d1" for d in ("core", "market", "learning", "ops", "execution", "paper", "research")},
            flow_id=flow_id,
        ),
    )

    mw = DbRoutingMiddleware(inner_app)

    async def _run() -> None:
        await mw({"type": "http", "path": "/predict"}, None, None)
        assert current_flow_routing() is None  # reset cleanly after request

    asyncio.run(_run())
    assert observed_flow_ids == ["http:/predict"]


def test_pg_connection_pool_max_size_4_and_reuse() -> None:
    with pytest.raises(ValueError):
        PgConnectionPool(max_size=5)
    with pytest.raises(ValueError):
        PgConnectionPool(max_size=0)

    created = 0

    class FakeConn:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.closed = False
            self.info = type("Info", (), {"transaction_status": 0})()

        def close(self) -> None:
            self.closed = True

    def factory() -> FakeConn:
        nonlocal created
        created += 1
        return FakeConn(created)

    pool = PgConnectionPool(max_size=MAX_POOL_CONNECTIONS, connect_fn=factory, acquire_timeout=0.15)
    assert pool.max_size == 4

    # Sequential calls reuse the same single connection
    with pool.connection(domain="core") as c1:
        id1 = c1.idx
    with pool.connection(domain="core") as c2:
        id2 = c2.idx
    assert id1 == id2 == 1
    assert pool.stats()["created"] == 1

    # Hold all 4 connections concurrently; 5th acquirer must fail with pool_timeout
    barrier = threading.Barrier(4)
    release_evt = threading.Event()
    holders: list[threading.Thread] = []

    def hold() -> None:
        with pool.connection(domain="core"):
            barrier.wait(timeout=2.0)
            release_evt.wait(timeout=2.0)

    for _ in range(4):
        t = threading.Thread(target=hold)
        t.start()
        holders.append(t)

    # Wait until all 4 are checked out
    deadline = time.monotonic() + 2.0
    while pool.stats()["in_use"] < 4 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert pool.stats()["in_use"] == 4
    assert pool.stats()["created"] == 4

    with pytest.raises(PgExecutionError, match="pg_execution_error:pool_timeout:core"):
        with pool.connection(domain="core"):
            pass

    release_evt.set()
    for t in holders:
        t.join(timeout=2.0)
    assert pool.stats()["in_use"] == 0
    assert pool.stats()["idle"] == 4
    pool.close_all()


def test_registry_lookup_missing_fail_closed_param_map_and_dynamic() -> None:
    assert normalize_dynamic_sql_pattern("SELECT * FROM s WHERE id IN (?, ?, ?)") == "SELECT * FROM s WHERE id IN (?+)"

    reg = PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql="SELECT * FROM t WHERE a=? AND b=?",
                pg_sql="SELECT * FROM core.t WHERE b=$1 AND a=$2",
                domain="core",
                direction="read",
                param_map=(1, 0),
            ),
            PgSqlRegistryEntry(
                d1_sql="SELECT missing_entry",
                pg_sql="missing",
                domain="core",
                direction="read",
            ),
        ],
        dynamic_templates=[
            PgDynamicSqlTemplate(
                template_id="core.in_list",
                domain="core",
                direction="read",
                pattern="SELECT id FROM t WHERE id IN (?, ?)",
                render=lambda _sql, params: (
                    f"SELECT id FROM core.t WHERE id IN ({', '.join(f'${i + 1}' for i in range(len(params)))})",
                    params,
                ),
            )
        ],
    )

    r = reg.resolve("core", "SELECT * FROM t WHERE a=? AND b=?", ["A", "B"])
    assert r.params == ("B", "A")

    dyn = reg.resolve("core", "SELECT id FROM t WHERE id IN (?, ?, ?)", [1, 2, 3])
    assert dyn.pg_sql == "SELECT id FROM core.t WHERE id IN ($1, $2, $3)"
    assert dyn.params == (1, 2, 3)

    missing_sql = "SELECT secret_field FROM t WHERE secret_key = ?"
    with pytest.raises(PgSqlMissingError) as exc_info:
        reg.resolve("core", missing_sql, ["secret_val"])
    assert str(exc_info.value) == f"pg_sql_missing:{sql_sha8(missing_sql)}"
    assert "secret_field" not in str(exc_info.value)

    with pytest.raises(PgSqlMissingError):
        reg.resolve("core", "SELECT missing_entry", ())


# ─── Live PG16 Integration Tests (ephemeral PG16 / CI PG16 service) ──────────

LIVE_PG_DSN = (os.environ.get("PG988_TEST_DSN") or os.environ.get("PG16_TEST_URL") or "").strip()
_REQUIRE_LIVE_PG = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
_LIVE_PG_SKIP = pytest.mark.skipif(not LIVE_PG_DSN and not _REQUIRE_LIVE_PG, reason="PG988_TEST_DSN / PG16_TEST_URL not set")


def _isolated_w1_pg_dsn() -> Any:
    import contextlib
    import urllib.parse
    import uuid

    @contextlib.contextmanager
    def _ctx() -> Any:
        assert LIVE_PG_DSN, "PG988_TEST_DSN / PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)"
        import psycopg  # type: ignore[import-not-found]

        db_name = f"sv_test_w1_ctl_{os.getpid()}_{uuid.uuid4().hex[:8]}"
        parsed = urllib.parse.urlsplit(LIVE_PG_DSN)
        test_dsn = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as srv:
            srv.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")
            srv.execute(f"CREATE DATABASE {db_name}")
        try:
            yield test_dsn
        finally:
            with psycopg.connect(LIVE_PG_DSN, autocommit=True) as srv:
                srv.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")

    return _ctx()


@_LIVE_PG_SKIP
def test_live_pg16_all_5_d1_client_functions_and_11_fidelity_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg  # type: ignore[import-not-found]

    with _isolated_w1_pg_dsn() as test_dsn:
        _run_live_pg16_all_5_d1_client_functions_and_11_fidelity_rules(monkeypatch, test_dsn, psycopg)


def _run_live_pg16_all_5_d1_client_functions_and_11_fidelity_rules(
    monkeypatch: pytest.MonkeyPatch,
    test_dsn: str,
    psycopg: Any,
) -> None:
    reset_db_routing_scope_missing_counts()
    ids = _set_domain_env(monkeypatch)
    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", False)

    # Ensure D1 HTTP is NEVER called during PG mode
    def forbid_d1(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("D1 transport must never be called when routed to PG")

    monkeypatch.setattr(d1_client, "_post", forbid_d1)
    monkeypatch.setattr(d1_client, "_post_raw", forbid_d1)

    with psycopg.connect(test_dsn, autocommit=True) as setup_conn:
        with setup_conn.cursor() as cur:
            cur.execute("""
                DROP TABLE IF EXISTS ctl_w1_items;
                CREATE TABLE ctl_w1_items (
                    id BIGSERIAL PRIMARY KEY,
                    label TEXT,
                    big_val BIGINT,
                    num_val NUMERIC(18, 4),
                    dbl_val DOUBLE PRECISION,
                    flag BOOLEAN,
                    json_col JSON,
                    jsonb_col JSONB,
                    dt_col DATE,
                    ts_col TIMESTAMP,
                    tstz_col TIMESTAMPTZ
                );
                DROP TABLE IF EXISTS ctl_w1_batch;
                CREATE TABLE ctl_w1_batch (
                    id BIGSERIAL PRIMARY KEY,
                    k TEXT NOT NULL UNIQUE,
                    v INT NOT NULL
                );
            """)

    pool = PgConnectionPool(max_size=4, connect_fn=lambda: psycopg.connect(test_dsn, autocommit=False))
    set_process_pg_pool(pool)

    D1_INS_RET = "INSERT INTO ctl_w1_items (label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    D1_INS_NO_RET = "INSERT INTO ctl_w1_items (label) VALUES (?)"
    D1_SEL = "SELECT id, label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col FROM ctl_w1_items ORDER BY id"
    D1_CNT = "SELECT COUNT(*) AS cnt FROM ctl_w1_items"
    D1_UNSAFE_BIG = "SELECT 9007199254740992 AS too_big"
    D1_BATCH_INS = "INSERT INTO ctl_w1_batch (k, v) VALUES (?, ?)"
    D1_BATCH_CNT = "SELECT COUNT(*) AS cnt FROM ctl_w1_batch"
    D1_MISSING_TBL = "SELECT * FROM ctl_no_such_table WHERE secret = ?"

    registry = PgSqlRegistry([
        PgSqlRegistryEntry(
            d1_sql=D1_INS_RET,
            pg_sql="INSERT INTO ctl_w1_items (label, big_val, num_val, dbl_val, flag, json_col, jsonb_col, dt_col, ts_col, tstz_col) VALUES ($1, $2, $3, $4, $5, $6::json, $7::jsonb, $8::date, $9::timestamp, $10::timestamptz) RETURNING id",
            domain="core",
            direction="write",
        ),
        PgSqlRegistryEntry(
            d1_sql=D1_INS_NO_RET,
            pg_sql="INSERT INTO ctl_w1_items (label) VALUES ($1)",
            domain="core",
            direction="write",
        ),
        PgSqlRegistryEntry(d1_sql=D1_SEL, pg_sql=D1_SEL, domain="core", direction="read"),
        PgSqlRegistryEntry(d1_sql=D1_CNT, pg_sql=D1_CNT, domain="core", direction="read"),
        PgSqlRegistryEntry(d1_sql=D1_UNSAFE_BIG, pg_sql="SELECT 9007199254740992::bigint AS too_big", domain="core", direction="read"),
        PgSqlRegistryEntry(d1_sql=D1_BATCH_INS, pg_sql="INSERT INTO ctl_w1_batch (k, v) VALUES ($1, $2) RETURNING id", domain="ops", direction="write"),
        PgSqlRegistryEntry(d1_sql=D1_BATCH_CNT, pg_sql=D1_BATCH_CNT, domain="ops", direction="read"),
        PgSqlRegistryEntry(d1_sql=D1_MISSING_TBL, pg_sql="SELECT * FROM ctl_no_such_table WHERE secret = $1", domain="core", direction="read"),
    ])
    register_pg_sql_registry(registry)

    try:
        ctx = create_frozen_flow_routing({"core": "pg", "ops": "pg", "market": "d1"})
        with flow_routing_scope(ctx):
            # 1. execute() with RETURNING id
            r1 = d1_client.execute(
                D1_INS_RET,
                ["", (1 << 53) - 1, "9876.5432", 2.5, True, '{"a":1}', '{"b":true}', "2026-12-27", "2026-12-27 09:00:00", "2026-12-27 09:00:00+00"],
                database_id=ids["core"],
            )
            assert r1["success"] is True
            assert r1["meta"]["changes"] == 1
            assert r1["meta"]["last_row_id"] == 1

            # Row 2 with NULL label & flag=False
            r2 = d1_client.execute(
                D1_INS_RET,
                [None, -7, "0.5", -1.25, False, "[1,2]", '{"x":null}', "2026-12-28", "2026-12-28 13:30:00", "2026-12-28 13:30:00+00"],
                database_id=ids["core"],
            )
            assert r2["meta"]["last_row_id"] == 2

            # execute() WITHOUT RETURNING id -> meta.changes == 1, accessing last_row_id RAISES (never 0)
            r3 = d1_client.execute(D1_INS_NO_RET, ["no_ret"], database_id=ids["core"])
            assert r3["meta"]["changes"] == 1
            with pytest.raises(PgExecutionError, match="pg_last_row_id_unavailable"):
                _ = r3["meta"]["last_row_id"]
            with pytest.raises(PgExecutionError, match="pg_last_row_id_unavailable"):
                _ = r3["meta"].get("last_row_id")

            # 2. query() -> verify ALL type rules
            rows = d1_client.query(D1_SEL, database_id=ids["core"])
            assert len(rows) == 3
            row1, row2 = rows[0], rows[1]

            assert row1["label"] == ""
            assert row2["label"] is None
            assert type(row1["big_val"]) is int and row1["big_val"] == (1 << 53) - 1
            assert type(row1["num_val"]) is float and row1["num_val"] == 9876.5432
            assert type(row1["dbl_val"]) is float and row1["dbl_val"] == 2.5
            assert type(row1["flag"]) is int and row1["flag"] == 1
            assert type(row2["flag"]) is int and row2["flag"] == 0
            assert type(row1["json_col"]) is str and json.loads(row1["json_col"]) == {"a": 1}
            assert type(row1["jsonb_col"]) is str and json.loads(row1["jsonb_col"]) == {"b": True}
            assert type(row1["dt_col"]) is str and row1["dt_col"] == "2026-12-27"
            assert type(row1["ts_col"]) is str and row1["ts_col"] == "2026-12-27 09:00:00"
            assert type(row1["tstz_col"]) is str

            # COUNT(*) -> int
            cnt_rows = d1_client.query(D1_CNT, database_id=ids["core"])
            assert type(cnt_rows[0]["cnt"]) is int and cnt_rows[0]["cnt"] == 3

            # bigint > 2^53 - 1 raises
            with pytest.raises(PgExecutionError, match="pg_bigint_unsafe_integer"):
                d1_client.query(D1_UNSAFE_BIG, database_id=ids["core"])

            # undefined bind param raises
            with pytest.raises(PgExecutionError, match="pg_bind_undefined_param"):
                d1_client.execute(D1_INS_NO_RET, [UNDEFINED_PARAM], database_id=ids["core"])

            # Redacted error (42P01): zero SQL/params/DSN leak
            with pytest.raises(PgExecutionError) as err_info:
                d1_client.query(D1_MISSING_TBL, ["TOP_SECRET_PARAM"], database_id=ids["core"])
            msg = str(err_info.value)
            assert f"pg_execution_error:pg_42P01:core:{sql_sha8(D1_MISSING_TBL)}" == msg
            assert "ctl_no_such_table" not in msg
            assert "TOP_SECRET_PARAM" not in msg
            assert "55535" not in msg

            # 3. read_raw_batch()
            raw_batches = d1_client.read_raw_batch(
                [{"sql": D1_CNT, "params": []}, {"sql": D1_SEL, "params": []}],
                database_id=ids["core"],
            )
            assert len(raw_batches) == 2
            assert raw_batches[0] == [{"cnt": 3}]
            assert len(raw_batches[1]) == 3

            # 4 & 5. batch_execute() + atomic_batch_execute() rollback & commit + DomainD1Client routing
            with pytest.raises(PgExecutionError, match="pg_23505"):
                d1_client.batch_execute(
                    [(D1_BATCH_INS, ["dup", 1]), (D1_BATCH_INS, ["dup", 2])],
                    database_id=ids["ops"],
                )
            assert d1_domain_client.client_for_domain("ops").query(D1_BATCH_CNT) == [{"cnt": 0}]

            atomic_res = d1_client.atomic_batch_execute(
                [(D1_BATCH_INS, ["a", 1]), (D1_BATCH_INS, ["b", 2])],
                database_id=ids["ops"],
            )
            assert atomic_res["atomic"] is True
            assert atomic_res["changes_total"] == 2
            assert d1_domain_client.client_for_domain("ops").query(D1_BATCH_CNT) == [{"cnt": 2}]

            # Pool stayed strictly <= 4 connections (and reused 1 for sequential ops)
            assert pool.stats()["created"] <= 4
            assert pool.stats()["in_use"] == 0
    finally:
        register_pg_sql_registry(None)
        set_process_pg_pool(None)
        with psycopg.connect(LIVE_PG_DSN, autocommit=True) as cleanup_conn:
            with cleanup_conn.cursor() as cur:
                cur.execute("DROP TABLE IF EXISTS ctl_w1_items; DROP TABLE IF EXISTS ctl_w1_batch;")


# ─── CR r1 (PR #969) ─────────────────────────────────────────────────────────


def _kv_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_KV_NAMESPACE_ID"):
        monkeypatch.setenv(key, "test")
    monkeypatch.delenv("DB_ROUTING_STRICT", raising=False)


def _down(_key: str) -> str | None:
    raise RuntimeError("kv_503")


def test_kv_unreadable_never_means_stale_d1_once_pg_marker_is_deployed(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    # Before cutover (no marker): same D1 behaviour as today.
    assert {d.engine for d in freeze_controller_db_routing(kv_reader=_down).domains.values()} == {"d1"}
    # After cutover: a fresh process with KV down must stop, not read the old D1.
    monkeypatch.setenv("DB_ROUTING_STRICT", "true")
    with pytest.raises(DomainRoutingConfigError, match="routing_config_unreadable"):
        freeze_controller_db_routing(kv_reader=_down)
    # A warm process keeps the PG decision it last read.
    freeze_controller_db_routing(kv_reader=lambda key: '{"mode":"pg_only"}' if key.startswith("db:routing:v1:") else "true")
    assert {d.engine for d in freeze_controller_db_routing(kv_reader=_down).domains.values()} == {"pg"}
    reset_db_routing_scope_missing_counts()


def test_single_kv_failure_is_retried_and_unknown_strict_value_is_strict(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    seen: dict[str, int] = {}

    def flaky(key: str) -> str | None:
        seen[key] = seen.get(key, 0) + 1
        if seen[key] == 1:
            raise RuntimeError("kv_503")
        return '{"mode":"pg_only"}' if key == "db:routing:v1:ops" else None

    assert freeze_controller_db_routing(kv_reader=flaky).get_engine("ops") == "pg"
    reset_db_routing_scope_missing_counts()
    with pytest.raises(DomainRoutingConfigError, match="routing_config_missing"):
        freeze_controller_db_routing(kv_reader=lambda key: "enabled!" if key == DB_ROUTING_STRICT_KV_KEY else None)
    reset_db_routing_scope_missing_counts()


def test_middleware_shares_one_kv_snapshot_and_never_caches_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    from services import kv_client

    reset_db_routing_scope_missing_counts()
    _kv_env(monkeypatch)
    calls: list[str] = []
    broken = {"on": True}

    def fake_get(key: str, timeout: float = 30.0, *, strict: bool = False) -> str | None:
        calls.append(key)
        if broken["on"]:
            raise RuntimeError("kv_503")
        return None

    monkeypatch.setattr(kv_client, "get", fake_get)

    async def app(scope: Any, receive: Any, send: Any) -> None:
        assert current_flow_routing().get_engine("ops") == "d1"

    async def hit(n: int) -> None:
        for _ in range(n):
            await DbRoutingMiddleware(app)({"type": "http", "path": "/x"}, None, None)

    asyncio.run(hit(2))
    assert len(calls) == 32  # 8 keys x 2 tries x 2 requests: a failure is not cached
    broken["on"] = False
    calls.clear()
    asyncio.run(hit(50))
    assert len(calls) == 8
    reset_db_routing_scope_missing_counts()


def test_nested_freeze_reuses_the_request_decision_but_defaults_still_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    from services import pg_native_routing as routing

    reset_db_routing_scope_missing_counts()
    monkeypatch.setattr(routing, "_default_kv_reader", lambda key: None)
    raw = {"db:routing:v1:research": '{"mode":"pg_only"}'}
    with controller_db_routing_scope("http", kv_reader=raw.get, require=("research",)):
        assert routing.freeze_flow_routing(["research"]).get_engine("research") == "pg"
        with pytest.raises(DomainRoutingConfigError, match="routing_config_missing:execution"):
            routing.freeze_flow_routing(["execution"])
    with pytest.raises(DomainRoutingConfigError, match="routing_config_missing:research"):
        with controller_db_routing_scope("job", kv_reader=lambda key: None, require=("research",)):
            pass
    reset_db_routing_scope_missing_counts()


def test_registry_shape_lock_bind_and_text_id_rules() -> None:
    from services import pg_d1_adapter as adapter

    with pytest.raises(ValueError, match="pg_sql_registry_shape_unsupported"):
        PgSqlRegistry.from_json_payload({"static": [{"d1_sql": "a"}]})
    locked = PgSqlRegistry([PgSqlRegistryEntry(d1_sql="w", pg_sql="W", domain="ops", direction="write", locks=("pg_advisory_xact_lock(1)",))])
    with pytest.raises(PgExecutionError, match="pg_lock_required"):
        locked.resolve("ops", "w")
    assert adapter._validate_bind_params([True, False, 1], "ops", "x") == ("1", "0", 1)
    meta = adapter._build_execute_meta(changes=1, rows=[{"id": "uuid"}], pg_sql="INSERT .. RETURNING id", returns_id=True, domain="ops", sha8="x")
    assert meta["changes"] == 1
    with pytest.raises(PgExecutionError, match="pg_last_row_id_unavailable"):
        meta["last_row_id"]


def test_routed_helpers_get_a_pooled_transport_when_the_process_registers_pg() -> None:
    from services import pg_d1_adapter as adapter

    try:
        adapter.register_default_pg_connect_fn(lambda: None)
        ctx = create_frozen_flow_routing({"research": "pg"})
        assert isinstance(ctx.get_pg_transport("research"), adapter._PooledPgTransport)
    finally:
        adapter.register_default_pg_connect_fn(None)


@_LIVE_PG_SKIP
def test_live_pg16_bool_into_integer_column_and_text_id_write_once() -> None:
    import psycopg

    from services import pg_d1_adapter as adapter

    with _isolated_w1_pg_dsn() as dsn:
        with psycopg.connect(dsn, autocommit=True) as admin:
            admin.execute("DROP TABLE IF EXISTS cr969_probe")
            admin.execute("CREATE TABLE cr969_probe(id text primary key, flag integer)")
        pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(dsn))
        registry = PgSqlRegistry([
            PgSqlRegistryEntry(d1_sql="ins", pg_sql="INSERT INTO cr969_probe(id, flag) VALUES ($1, $2) RETURNING id", domain="ops", direction="write"),
            PgSqlRegistryEntry(d1_sql="sel", pg_sql="SELECT id, flag FROM cr969_probe", domain="ops", direction="read"),
        ])
        try:
            result = adapter.pg_execute("ops", "ins", ["uuid-1", True], pool=pool, registry=registry)
            assert result["meta"]["changes"] == 1
            assert adapter.pg_query("ops", "sel", pool=pool, registry=registry) == [{"id": "uuid-1", "flag": 1}]
        finally:
            pool.close_all()


def test_pool_threads_keep_the_frozen_routing(monkeypatch: pytest.MonkeyPatch) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from services import pg_native_routing
    from services.pg_native_routing import bind_flow_routing

    ctx = create_frozen_flow_routing({"market": "pg"})
    with flow_routing_scope(ctx), ThreadPoolExecutor(2) as pool:
        assert set(pool.map(bind_flow_routing(lambda _: current_flow_routing()), range(4))) == {ctx}
        assert set(pool.map(lambda _: current_flow_routing(), range(4))) == {None}
    services_dir = Path(pg_native_routing.__file__).parent
    for name in ("dataset_snapshot_exporter.py", "paired_native_runtime.py"):
        source = (services_dir / name).read_text(encoding="utf-8")
        assert source.count("pool.map(") == source.count("pool.map(bind_flow_routing(")


@_LIVE_PG_SKIP
def test_s1_live_pg16_pooled_queries_stay_unnamed_after_10_runs() -> None:
    import psycopg

    from services import pg_d1_adapter as adapter

    with _isolated_w1_pg_dsn() as dsn:
        pool = PgConnectionPool(max_size=1, connect_fn=lambda: psycopg.connect(dsn))
        registry = PgSqlRegistry([
            PgSqlRegistryEntry(d1_sql="echo ?", pg_sql="SELECT $1::integer AS n", domain="ops", direction="read"),
            PgSqlRegistryEntry(
                d1_sql="prep_count",
                pg_sql="SELECT COUNT(*)::integer AS cnt FROM pg_prepared_statements",
                domain="ops",
                direction="read",
            ),
        ])
        try:
            for i in range(10):
                assert adapter.pg_query("ops", "echo ?", [i], pool=pool, registry=registry) == [{"n": i}]
            assert adapter.pg_query("ops", "prep_count", pool=pool, registry=registry) == [{"cnt": 0}]
        finally:
            pool.close_all()


def test_generated_registry_is_active_and_resolves_every_statement() -> None:
    from services import pg_d1_adapter as adapter

    adapter.register_pg_sql_registry(None)
    registry = adapter.get_active_pg_sql_registry()
    payload = json.loads(adapter._DEFAULT_GENERATED_REGISTRY_PATH.read_text(encoding="utf-8"))
    assert len(payload["static"]) > 0
    assert len(registry._exact) == len(payload["static"])  # base-class index is filled too (PR #980 needs it)
    for entry in payload["static"]:
        params = (None,) * entry["expected_params"]
        if (entry.get("lock") or "single_row").strip().lower() != "single_row":
            with pytest.raises(PgExecutionError, match="pg_lock_required"):
                registry.resolve(entry["domain"], entry["d1_sql"], params)
        else:
            assert registry.resolve(entry["domain"], entry["d1_sql"], params).pg_sql == entry["pg_sql"]
    with pytest.raises(PgSqlMissingError, match=r"^pg_sql_missing:[0-9a-f]{8}$"):
        registry.resolve("ops", "SELECT 1")
    # Unified whitespace-normalized sha8 between pg_d1_adapter and pg_sql_registry_loader
    assert sql_sha8("  SELECT\n  1   FROM  t ") == sql_sha8("SELECT 1 FROM t")


def test_exact_pg_duplicate_union_escalates_direction_to_write_and_unions_locks() -> None:
    """Card #1044 CR r1 M9: when two D1 statements map to the same PG SQL, fail-closed union
    MUST escalate direction to 'write' if EITHER entry is 'write', regardless of order."""
    shared_pg = "DELETE FROM market.finlab_taxonomy_tags WHERE symbol = $1"
    read_first = PgSqlRegistry([
        PgSqlRegistryEntry(d1_sql="D1_A ?", pg_sql=shared_pg, domain="market", direction="read", locks=()),
        PgSqlRegistryEntry(d1_sql="D1_B ?", pg_sql=shared_pg, domain="market", direction="write", locks=("single_row",)),
    ])
    write_first = PgSqlRegistry([
        PgSqlRegistryEntry(d1_sql="D1_B ?", pg_sql=shared_pg, domain="market", direction="write", locks=("single_row",)),
        PgSqlRegistryEntry(d1_sql="D1_A ?", pg_sql=shared_pg, domain="market", direction="read", locks=()),
    ])
    for reg in (read_first, write_first):
        hit = reg.resolve_registered_pg("market", shared_pg, ("2330",))
        assert hit.direction == "write"
        assert "single_row" in hit.locks

