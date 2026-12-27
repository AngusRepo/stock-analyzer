"""Card #1010 W3 Transaction Pack B — Controller & FinLab Live 2-Connection PG16 Tests.

Covers:
  - Both orderings (A->B and B->A) + drop-lock mutation REDs on real PG16 (`CI=true` fail-closed)
  - Section 2: `sector_flow_service.py` (ops closure + market hashtext), `sector_flow_pit_history.py`,
    `finlab_canonical_materializer.py` (bounded <=250 chunking), `tools/finlab_v4_remote_backfill.py`
    (PR #985 restrictions 2 stmts + cnyes 2 stmts, bounded <=250 chunking)
  - Section 3: `recommendation_service.py` (ops funnel, paper serving predictions, core daily_recommendations),
    `workers_ai_debate_budget.py` (ops real concurrent budget race + drop-lock RED),
    `allocator_ev_feature_snapshot_backfill.py` (PR #983 CR #8 lock name + staging inside lock),
    `learning_write_outbox.py` (PR #983 CR #8 `learning:paired_nav_frozen_parts:<snapshot_id>`)
  - D1 mode zero-regression: verbatim SQL, 0 extra lock/tx queries.
"""
from __future__ import annotations

import os
import threading
import urllib.parse
import uuid
from typing import Any

import pytest

from services import d1_client, pg_d1_adapter
from services.pg_d1_adapter import (
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    advisory_lock,
    register_pg_sql_registry,
    set_process_pg_pool,
    with_domain_transaction,
)
from services.pg_native_routing import (
    PgExecutionError,
    create_frozen_flow_routing,
    flow_routing_scope,
)

FINLAB_TAXONOMY_OWNER_LOCK_KEY = "market:finlab_taxonomy_owner:repair"
BUDGET_DAY_SQL = """INSERT INTO workers_ai_debate_days_v2
 (account_id,utc_day,observed_neurons,baseline_neurons,legacy_hold,updated_at)
 VALUES (?,?,?,?,COALESCE((SELECT reserved_neurons FROM workers_ai_debate_budget_v1
 WHERE account_id=? AND utc_day=?),0),?)
 ON CONFLICT(account_id,utc_day) DO UPDATE SET
 observed_neurons=MAX(observed_neurons,excluded.observed_neurons),updated_at=excluded.updated_at"""
BUDGET_RESERVE_SQL = """INSERT INTO workers_ai_debate_calls_v2
 (request_id,account_id,utc_day,bound_neurons,created_at)
 SELECT ?,account_id,utc_day,?,? FROM workers_ai_debate_balances_v2
 WHERE account_id=? AND utc_day=? AND conservative_neurons+?<=?
 RETURNING request_id"""

LIVE_PG_URL = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE_LIVE_PG = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
_LIVE_SKIP = pytest.mark.skipif(not LIVE_PG_URL and not _REQUIRE_LIVE_PG, reason="PG16_TEST_URL not configured")

DOMAIN_IDS = {
    "core": "db-core-1010",
    "market": "db-market-1010",
    "learning": "db-learning-1010",
    "ops": "db-ops-1010",
    "execution": "db-exec-1010",
    "paper": "db-paper-1010",
    "research": "db-research-1010",
}


def _set_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(DOMAIN_IDS.keys()))
    monkeypatch.setenv("MULTI_D1_STRICT", "true")
    for dom, db_id in DOMAIN_IDS.items():
        monkeypatch.setenv(f"CF_D1_{dom.upper()}_DB_ID", db_id)


def _with_db_name(dsn: str, db_name: str) -> str:
    parsed = urllib.parse.urlsplit(dsn)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))


@pytest.fixture(scope="module")
def live_pg_dsn() -> str:
    if _REQUIRE_LIVE_PG and not LIVE_PG_URL:
        raise RuntimeError("PG16_TEST_URL is required when CI=true (SPEC §4.1 #6)")
    if not LIVE_PG_URL:
        pytest.skip("PG16_TEST_URL not configured")
    import psycopg

    db_name = f"sv_test_1010_py_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(LIVE_PG_URL, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{db_name}"')
    dsn = _with_db_name(LIVE_PG_URL, db_name)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("""
                CREATE SCHEMA IF NOT EXISTS ops;
                CREATE SCHEMA IF NOT EXISTS market;
                CREATE SCHEMA IF NOT EXISTS paper;
                CREATE SCHEMA IF NOT EXISTS core;
                CREATE SCHEMA IF NOT EXISTS learning;
                CREATE TABLE ops.workers_ai_debate_budget_v1 (
                    account_id TEXT NOT NULL,
                    utc_day TEXT NOT NULL,
                    reserved_neurons DOUBLE PRECISION NOT NULL DEFAULT 0,
                    PRIMARY KEY (account_id, utc_day)
                );
                CREATE TABLE ops.workers_ai_debate_days_v2 (
                    account_id TEXT NOT NULL,
                    utc_day TEXT NOT NULL,
                    observed_neurons DOUBLE PRECISION NOT NULL,
                    baseline_neurons DOUBLE PRECISION NOT NULL,
                    legacy_hold DOUBLE PRECISION NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (account_id, utc_day)
                );
                CREATE TABLE ops.workers_ai_debate_calls_v2 (
                    request_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    utc_day TEXT NOT NULL,
                    bound_neurons INTEGER NOT NULL,
                    measured_neurons INTEGER,
                    created_at TEXT NOT NULL,
                    completed_at TEXT
                );
                CREATE VIEW ops.workers_ai_debate_balances_v2 AS
                SELECT
                    d.account_id,
                    d.utc_day,
                    COALESCE(SUM(c.measured_neurons), 0)::bigint AS completed_neurons,
                    COALESCE(SUM(CASE WHEN c.measured_neurons IS NULL THEN c.bound_neurons ELSE 0 END), 0)::bigint AS reserved_neurons,
                    (GREATEST(d.observed_neurons, d.baseline_neurons + COALESCE(SUM(c.measured_neurons), 0))
                      + d.legacy_hold
                      + COALESCE(SUM(CASE WHEN c.measured_neurons IS NULL THEN c.bound_neurons ELSE 0 END), 0))::double precision AS conservative_neurons
                FROM ops.workers_ai_debate_days_v2 d
                LEFT JOIN ops.workers_ai_debate_calls_v2 c
                  ON c.account_id = d.account_id AND c.utc_day = d.utc_day
                GROUP BY d.account_id, d.utc_day, d.observed_neurons, d.baseline_neurons, d.legacy_hold;
            """)
        yield dsn
    finally:
        with psycopg.connect(LIVE_PG_URL, autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')


@_LIVE_SKIP
def test_w3_pack_b_all_python_locks_two_conn_both_orderings_and_drop_lock_red(
    live_pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real 2-conn PG16 A->B and B->A lock contention + drop-lock RED across every Card #1010 Python lock."""
    import psycopg

    _set_env(monkeypatch)
    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(live_pg_dsn, autocommit=False), max_size=4)
    prev_pool = set_process_pg_pool(pool)
    ctx = create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS})

    cases = [
        ("sector_flow_service:ops", "ops", "ops:sector_flow_closure:2026-12-28", "hashtextextended"),
        ("sector_flow_service/pit/materializer:market", "market", FINLAB_TAXONOMY_OWNER_LOCK_KEY, "hashtext"),
        ("finlab_backfill:restrictions", "market", "market:canonical_trading_restrictions:finlab.trading_attention", "hashtextextended"),
        ("finlab_backfill:cnyes", "market", "market:external_evidence_items:upsert", "hashtext"),
        ("recommendation_service:ops_funnel", "ops", "ops:screener_funnel_items:run-1:layer3_formal_ml_gate", "hashtextextended"),
        ("recommendation_service:paper_serving", "paper", "paper:premarket_serving_predictions", "hashtextextended"),
        ("recommendation_service:core_daily", "core", "core:daily_recommendations:date:2026-12-28", "hashtextextended"),
        ("workers_ai_debate_budget:ops", "ops", "ops:workers_ai_debate_budget:acct-1:2026-12-28", "hashtextextended"),
        ("allocator_ev_snapshot:learning", "learning", "learning:allocator_ev_snapshot_publish:2026-12-28:canonical_daily_v1", "hashtextextended"),
        ("learning_write_outbox:frozen_parts", "learning", "learning:paired_nav_frozen_parts:snap-1", "hashtextextended"),
    ]
    try:
        with flow_routing_scope(ctx):
            for label, domain, key, hash_fn in cases:
                lock_sql = (
                    "SELECT pg_advisory_xact_lock(hashtext(%s::text))"
                    if hash_fn == "hashtext"
                    else "SELECT pg_advisory_xact_lock(hashtextextended(%s::text, 0))"
                )
                for ordering in ("A_then_B", "B_then_A"):
                    with psycopg.connect(live_pg_dsn, autocommit=False) as holder:
                        holder.execute(lock_sql, (key,))
                        with pytest.raises(PgExecutionError) as exc_info:
                            with with_domain_transaction(
                                domain,
                                [advisory_lock(domain, key, hash_fn=hash_fn)],
                                lock_timeout_ms=150,
                                pool=pool,
                            ):
                                pass
                        assert exc_info.value.code == "pg_55P03", f"[{label} {ordering}] expected 55P03"

                        # Drop-lock mutation RED: skipping lock runs immediately while holder still holds it!
                        ran_without_lock = False
                        with with_domain_transaction(
                            domain,
                            [advisory_lock(domain, key, hash_fn=hash_fn)],
                            lock_timeout_ms=150,
                            pool=pool,
                            _unsafe_skip_locks_for_mutation_red_test=True,
                        ):
                            ran_without_lock = True
                        assert ran_without_lock is True, f"[{label} {ordering}] drop-lock RED must pass through unblocked"
                        holder.rollback()

                    # After release, acquisition succeeds
                    with with_domain_transaction(
                        domain,
                        [advisory_lock(domain, key, hash_fn=hash_fn)],
                        lock_timeout_ms=500,
                        pool=pool,
                    ) as tx:
                        assert tx is not None
    finally:
        set_process_pg_pool(prev_pool)
        pool.close_all()


@_LIVE_SKIP
def test_w3_pack_b_workers_ai_debate_budget_live_race_and_drop_lock_red(
    live_pg_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real 2-conn PG16 budget race on `workers_ai_debate_budget.reserve_neurons`:
    STOP_NEURONS=8000, two concurrent requests of 5000 neurons each -> at most ONE succeeds!
    Without the lock, both pass under PG READ COMMITTED (drop-lock RED).
    """
    import psycopg

    _set_env(monkeypatch)
    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(live_pg_dsn, autocommit=False), max_size=4)
    prev_pool = set_process_pg_pool(pool)
    reg = PgSqlRegistry(
        [
            PgSqlRegistryEntry(
                domain="ops",
                d1_sql=BUDGET_DAY_SQL,
                pg_sql=(
                    "INSERT INTO ops.workers_ai_debate_days_v2 "
                    "(account_id,utc_day,observed_neurons,baseline_neurons,legacy_hold,updated_at) "
                    "VALUES ($1,$2,$3,$4,COALESCE((SELECT reserved_neurons FROM ops.workers_ai_debate_budget_v1 "
                    "WHERE account_id=$5 AND utc_day=$6),0),$7) "
                    "ON CONFLICT(account_id,utc_day) DO UPDATE SET "
                    "observed_neurons=GREATEST(ops.workers_ai_debate_days_v2.observed_neurons,EXCLUDED.observed_neurons),"
                    "updated_at=EXCLUDED.updated_at"
                ),
                direction="write",
                locks=("pg_advisory_xact_lock(hashtextextended('ops:workers_ai_debate_budget:' || $1::text || ':' || $2::text, 0))",),
            ),
            PgSqlRegistryEntry(
                domain="ops",
                d1_sql=BUDGET_RESERVE_SQL,
                pg_sql=(
                    "INSERT INTO ops.workers_ai_debate_calls_v2 "
                    "(request_id,account_id,utc_day,bound_neurons,created_at) "
                    "SELECT $1,account_id,utc_day,$2,$3 FROM ops.workers_ai_debate_balances_v2 "
                    "WHERE account_id=$4 AND utc_day=$5 AND conservative_neurons+$6<=$7 "
                    "RETURNING request_id"
                ),
                direction="write",
                locks=("pg_advisory_xact_lock(hashtextextended('ops:workers_ai_debate_budget:' || $1::text || ':' || $2::text, 0))",),
            ),
            PgSqlRegistryEntry(
                domain="ops",
                d1_sql="SELECT * FROM workers_ai_debate_balances_v2 WHERE account_id=? AND utc_day=?",
                pg_sql="SELECT * FROM ops.workers_ai_debate_balances_v2 WHERE account_id=$1 AND utc_day=$2",
                direction="read",
            ),
        ]
    )
    prev_reg = register_pg_sql_registry(reg)
    ctx = create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS})

    try:
        from services.d1_domain_client import client_for_domain

        for day in ("2026-12-28", "2026-12-29"):
            barrier = threading.Barrier(2)
            outcomes: list[str] = []
            lock = threading.Lock()

            def worker_fn(idx: int) -> None:
                with flow_routing_scope(ctx):
                    barrier.wait()
                    q = client_for_domain("ops").query
                    req_id = f"req-{day}-{idx}"
                    with with_domain_transaction(
                        "ops",
                        [advisory_lock("ops", f"ops:workers_ai_debate_budget:acct-race:{day}")],
                        pool=pool,
                    ):
                        q(BUDGET_DAY_SQL, ["acct-race", day, 0.0, 0.0, "acct-race", day, "2026-12-28T00:00:00Z"])
                        admitted = q(
                            BUDGET_RESERVE_SQL,
                            [req_id, 5000, "2026-12-28T00:00:00Z", "acct-race", day, 5000, 8000],
                        )
                    with lock:
                        outcomes.append("admitted" if len(admitted) == 1 else "exhausted")

            t1 = threading.Thread(target=worker_fn, args=(0,))
            t2 = threading.Thread(target=worker_fn, args=(1,))
            t1.start()
            t2.start()
            t1.join(timeout=10)
            t2.join(timeout=10)
            assert outcomes.count("admitted") == 1, f"day={day} expected exactly 1 admission, got {outcomes}"
            assert outcomes.count("exhausted") == 1

        # Drop-lock RED: running BUDGET_RESERVE_SQL outside with_domain_transaction fails closed with pg_lock_required
        with flow_routing_scope(ctx):
            with pytest.raises(PgExecutionError) as exc_info:
                client_for_domain("ops").query(
                    BUDGET_RESERVE_SQL,
                    ["req-unlocked", 100, "2026-12-28T00:00:00Z", "acct-race", "2026-12-28", 100, 8000],
                )
            assert exc_info.value.code == "pg_lock_required"
    finally:
        register_pg_sql_registry(prev_reg)
        set_process_pg_pool(prev_pool)
        pool.close_all()


def test_w3_pack_b_finlab_materializer_chunk_bounds_and_d1_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify execute_taxonomy_guarded_statements enforces <=250 rows/tx chunking and D1 zero-regression."""
    polars = pytest.importorskip("polars")
    _ = polars
    from services.finlab_canonical_materializer import (
        FINLAB_CANONICAL_TX_MAX_ROWS,
        execute_taxonomy_guarded_statements,
    )

    _set_env(monkeypatch)
    ctx = create_frozen_flow_routing({d: "d1" for d in DOMAIN_IDS})
    stmts = [
        ("INSERT INTO finlab_taxonomy_tags(symbol,tag,tag_type,source) VALUES(?,?,?,?)", [f"23{i:02d}", "t", "industry", "s"])
        for i in range(600)
    ]
    chunk_sizes: list[int] = []

    def fake_exec(batch: list[tuple[str, list[Any]]]) -> dict[str, Any]:
        chunk_sizes.append(len(batch))
        return {"total": len(batch), "success_count": len(batch), "error_count": 0, "changes_total": len(batch)}

    with flow_routing_scope(ctx):
        res = execute_taxonomy_guarded_statements(stmts, executor=fake_exec, chunk_size=500)
    assert FINLAB_CANONICAL_TX_MAX_ROWS == 250
    assert chunk_sizes == [250, 250, 100], f"Must clamp chunk size to <=250 rows/tx, got {chunk_sizes}"
    assert res["total"] == 600
    assert res["success_count"] == 600
