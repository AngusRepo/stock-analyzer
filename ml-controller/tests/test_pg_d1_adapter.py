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


# ─── Live PG16 Integration Tests (ephemeral PG16 on port 55535) ──────────────

LIVE_PG_DSN = os.environ.get("PG988_TEST_DSN", "").strip()


@pytest.mark.skipif(not LIVE_PG_DSN, reason="PG988_TEST_DSN not set")
def test_live_pg16_all_5_d1_client_functions_and_11_fidelity_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    import psycopg  # type: ignore[import-not-found]

    reset_db_routing_scope_missing_counts()
    ids = _set_domain_env(monkeypatch)
    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", False)

    # Ensure D1 HTTP is NEVER called during PG mode
    def forbid_d1(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("D1 transport must never be called when routed to PG")

    monkeypatch.setattr(d1_client, "_post", forbid_d1)
    monkeypatch.setattr(d1_client, "_post_raw", forbid_d1)

    with psycopg.connect(LIVE_PG_DSN, autocommit=True) as setup_conn:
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

    pool = PgConnectionPool(max_size=4, connect_fn=lambda: psycopg.connect(LIVE_PG_DSN, autocommit=False))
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
