"""Card #1034 live 2-connection PG16 contention tests for Python runtime locks.

Proves on real PG16 (`PG16_TEST_URL`, `CI=true` fail-closed):
  1. `backtest_result_store.persist_replay_backtest` (`research.backtest_results`,
     `REPLAY_BACKTEST_INSERT_PG_SQL`):
       - Order A: Conn 1 holds `research:backtest_results:<date>:<strategy>:<timerange>`,
         Conn 2 runs `persist_replay_backtest` -> BLOCKS until Conn 1 commits a conflicting
         row, then sees the committed row and raises `immutable_backtest_evidence_conflict`.
       - Order B: Two threads race concurrently with conflicting payloads for the same key
         -> exactly one inserts, the other blocks and raises `immutable_backtest_evidence_conflict`.
       - Drop-lock mutation RED proof: disabling `with_domain_transaction` lets Conn 2
         bypass the `SELECT` immutability check under `READ COMMITTED` and silently no-op
         on `ON CONFLICT DO NOTHING` instead of raising `immutable_backtest_evidence_conflict`!
  2. `pbo_audit_store.persist_pbo_audit` (`research.pbo_results`, `PBO_AUDIT_UPSERT_PG_SQL`):
       - Single-statement atomic `ON CONFLICT (run_date, source) DO UPDATE` under concurrent
         2-connection writes yields exactly 1 consistent row with zero errors.
  3. `tools/finlab_v4_remote_backfill.py` (`market.external_evidence_items`,
     `hashtext('market:external_evidence_items:upsert')`):
       - Two concurrent `WHERE NOT EXISTS` inserts serialize under the shared advisory lock
         producing 1 row; dropping the lock under `READ COMMITTED` produces 2 duplicate rows (RED!).
"""
from __future__ import annotations

import os
import threading
import time
import urllib.parse
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from services import backtest_result_store, pbo_audit_store
from services.pg_d1_adapter import (
    PgConnectionPool,
    set_process_pg_pool,
)
from services.pg_native_routing import (
    PsycopgPgTransport,
    create_frozen_flow_routing,
    flow_routing_scope,
)

SERVER = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
pytestmark = [
    pytest.mark.live_pg,
    pytest.mark.skipif(not SERVER and not _REQUIRE, reason="PG16_TEST_URL not configured"),
]

TEST_DB = f"sv_test_1034_py_{os.getpid()}"
LIVE_DSN = (
    urllib.parse.urlunsplit(urllib.parse.urlsplit(SERVER)._replace(path=f"/{TEST_DB}"))
    if SERVER
    else ""
)


def _minimal_metrics(sharpe: float = 1.25):
    return SimpleNamespace(
        mode="B",
        start_date="2026-08-01",
        end_date="2026-08-14",
        total_trades=1,
        win_rate=1.0,
        sharpe=sharpe,
        sortino=1.0,
        calmar=1.0,
        max_drawdown=0.1,
        cagr=0.1,
        profit_factor=2.0,
        expectancy=0.01,
        per_regime={},
        realism_warnings=[],
        absolute_confidence="moderate",
        sanity_flags=[],
        partition_returns=[],
        initial_capital=1_000_000.0,
        equity_curve=[("2026-08-14", 1_010_000.0)],
        trades=[
            SimpleNamespace(
                symbol="2330",
                entry_date="2026-08-01",
                exit_date="2026-08-14",
                entry_price=100.0,
                exit_price=101.0,
                shares=1000,
                profit_ratio=0.01,
                exit_reason="green",
                days_held=10,
                entry_regime="bull",
            )
        ],
    )


@pytest.fixture
def pg_env():
    if not SERVER:
        pytest.fail("PG16_TEST_URL is required when CI=true or REQUIRE_LIVE_PG_TESTS=1")
    import psycopg

    with psycopg.connect(SERVER, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {TEST_DB}")

    with psycopg.connect(LIVE_DSN, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE public._sv_parity_test_db_marker (created_at TIMESTAMPTZ DEFAULT now());
            INSERT INTO public._sv_parity_test_db_marker DEFAULT VALUES;
            CREATE SCHEMA research;
            CREATE SCHEMA market;
            CREATE TABLE research.backtest_results (
                id BIGSERIAL PRIMARY KEY,
                run_date TEXT NOT NULL,
                strategy TEXT NOT NULL,
                timerange TEXT,
                total_trades INTEGER,
                win_rate DOUBLE PRECISION,
                sharpe DOUBLE PRECISION,
                sortino DOUBLE PRECISION,
                calmar DOUBLE PRECISION,
                max_drawdown DOUBLE PRECISION,
                cagr DOUBLE PRECISION,
                profit_factor DOUBLE PRECISION,
                expectancy DOUBLE PRECISION,
                raw_results TEXT,
                created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
                UNIQUE(run_date, strategy, timerange)
            );
            CREATE TABLE research.pbo_results (
                id BIGSERIAL PRIMARY KEY,
                run_date TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'backtest',
                n_partitions INTEGER NOT NULL DEFAULT 10,
                n_combinations INTEGER NOT NULL,
                n_trades INTEGER NOT NULL,
                pbo DOUBLE PRECISION NOT NULL,
                n_oos_negative INTEGER NOT NULL,
                oos_mean_return DOUBLE PRECISION,
                is_mean_return DOUBLE PRECISION,
                degradation DOUBLE PRECISION,
                go_live_verdict TEXT,
                verdict_reason TEXT,
                raw_details TEXT,
                created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
                UNIQUE(run_date, source)
            );
            CREATE TABLE market.external_evidence_items (
                id BIGSERIAL PRIMARY KEY,
                source_id TEXT NOT NULL,
                source_kind TEXT NOT NULL,
                title TEXT NOT NULL,
                published_at TEXT NOT NULL,
                source_url TEXT NOT NULL,
                symbols_json TEXT NOT NULL,
                themes_json TEXT NOT NULL,
                allowed_use TEXT NOT NULL,
                decision_effect TEXT NOT NULL,
                source_quality_score DOUBLE PRECISION,
                entity_linking_confidence DOUBLE PRECISION,
                spam_filter_status TEXT,
                accepted INTEGER,
                packet_checksum TEXT,
                raw_json TEXT
            );
            """
        )

    pool = PgConnectionPool(connect_fn=lambda: psycopg.connect(LIVE_DSN, autocommit=False), max_size=4)
    prev_pool = set_process_pg_pool(pool)
    transport = PsycopgPgTransport(
        connect_fn=lambda: psycopg.connect(LIVE_DSN, autocommit=False),
        domain="research",
    )

    def _new_routing_ctx():
        return create_frozen_flow_routing(
            {"research": "pg", "market": "pg"},
            pg_transports={"research": transport},
        )

    try:
        yield LIVE_DSN, _new_routing_ctx
    finally:
        set_process_pg_pool(prev_pool)
        pool.close_all()
        with psycopg.connect(SERVER, autocommit=True) as admin:
            admin.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")


def test_backtest_result_store_2conn_lock_blocks_and_catches_conflict(pg_env) -> None:
    """Order A: Conn 1 holds research:backtest_results advisory lock -> Conn 2 blocks until commit,
    then reads the committed row and raises immutable_backtest_evidence_conflict."""
    import psycopg

    dsn, make_ctx = pg_env
    run_date = "2027-01-11"
    lock_key = f"research:backtest_results:{run_date}:replay_mode_b:2026-08-01~2026-08-14"

    conn1 = psycopg.connect(dsn, autocommit=False)
    finished = threading.Event()
    outcome: dict[str, object] = {}

    def _worker():
        try:
            with flow_routing_scope(make_ctx()):
                outcome["result"] = backtest_result_store.persist_replay_backtest(
                    _minimal_metrics(sharpe=2.5),
                    run_date=run_date,
                )
        except Exception as exc:
            outcome["error"] = exc
        finally:
            finished.set()

    try:
        with conn1.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (lock_key,))

        t = threading.Thread(target=_worker)
        t.start()

        # Conn 2 MUST block while Conn 1 holds the advisory lock
        assert not finished.wait(0.3), "Conn 2 must block while Conn 1 holds research:backtest_results lock"

        # Verify PG16 pg_locks actually shows a blocked advisory lock waiter
        with psycopg.connect(dsn, autocommit=True) as obs:
            waiters = obs.execute(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
            ).fetchone()[0]
            assert waiters >= 1, f"Expected >=1 blocked advisory lock waiter in pg_locks, got {waiters}"

        # Conn 1 inserts conflicting row and commits
        _, params1 = backtest_result_store.build_replay_backtest_insert(
            _minimal_metrics(sharpe=1.25), run_date=run_date
        )
        with psycopg.RawCursor(conn1) as raw_cur:
            raw_cur.execute(backtest_result_store.REPLAY_BACKTEST_INSERT_PG_SQL, tuple(params1))
        conn1.commit()

        assert finished.wait(5.0), "Conn 2 did not finish after Conn 1 released lock"
        t.join(timeout=2.0)

        assert isinstance(outcome.get("error"), RuntimeError), f"Expected conflict RuntimeError, got: {outcome}"
        assert "immutable_backtest_evidence_conflict" in str(outcome["error"])
    finally:
        conn1.close()


def test_backtest_result_store_2conn_concurrent_race_and_drop_lock_mutation_red(pg_env, monkeypatch) -> None:
    """Order B: Concurrent 2-thread race with conflicting payloads -> exactly 1 inserts, 1 raises conflict.
    Mutation RED proof: removing with_domain_transaction lets Conn 2 bypass the conflict check!"""
    import psycopg

    dsn, make_ctx = pg_env
    run_date = "2027-01-12"

    # Part 1 (GREEN with lock): 2 threads race on the same key with different sharpe values
    start_barrier = threading.Barrier(2)
    results: list[dict[str, object]] = [{}, {}]

    def _racer(idx: int, sharpe: float):
        start_barrier.wait(timeout=5.0)
        try:
            with flow_routing_scope(make_ctx()):
                results[idx]["res"] = backtest_result_store.persist_replay_backtest(
                    _minimal_metrics(sharpe=sharpe),
                    run_date=run_date,
                )
        except Exception as exc:
            results[idx]["err"] = exc

    t1 = threading.Thread(target=_racer, args=(0, 1.11))
    t2 = threading.Thread(target=_racer, args=(1, 2.22))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)

    succeeded = [r for r in results if "res" in r]
    conflicted = [r for r in results if "err" in r and "immutable_backtest_evidence_conflict" in str(r["err"])]
    assert len(succeeded) == 1 and len(conflicted) == 1, f"Expected 1 insert + 1 conflict, got {results}"

    # Part 2 (MUTATION RED without lock): drop with_domain_transaction and pause both after SELECT
    run_date_unlocked = "2027-01-13"
    select_barrier = threading.Barrier(2)
    orig_routed_query = backtest_result_store.routed_query

    def _sync_query(*args, **kwargs):
        rows = orig_routed_query(*args, **kwargs)
        select_barrier.wait(timeout=5.0)
        return rows

    monkeypatch.setattr(backtest_result_store, "with_domain_transaction", lambda *_a, **_kw: nullcontext())
    monkeypatch.setattr(backtest_result_store, "routed_query", _sync_query)

    unlocked_results: list[dict[str, object]] = [{}, {}]

    def _unlocked_racer(idx: int, sharpe: float):
        try:
            with flow_routing_scope(make_ctx()):
                unlocked_results[idx]["res"] = backtest_result_store.persist_replay_backtest(
                    _minimal_metrics(sharpe=sharpe),
                    run_date=run_date_unlocked,
                )
        except Exception as exc:
            unlocked_results[idx]["err"] = exc

    u1 = threading.Thread(target=_unlocked_racer, args=(0, 3.33))
    u2 = threading.Thread(target=_unlocked_racer, args=(1, 4.44))
    u1.start()
    u2.start()
    u1.join(timeout=10.0)
    u2.join(timeout=10.0)

    # WITHOUT the lock, BOTH callers pass SELECT (both see empty), and BOTH return success without
    # raising immutable_backtest_evidence_conflict — proving the lock test FAILS RED if lock is removed!
    unlocked_conflicts = [r for r in unlocked_results if "err" in r]
    assert len(unlocked_conflicts) == 0, f"Expected drop-lock mutation to miss conflict, got {unlocked_results}"
    with psycopg.connect(dsn, autocommit=True) as obs:
        cnt = obs.execute(
            "SELECT count(*) FROM research.backtest_results WHERE run_date = %s",
            (run_date_unlocked,),
        ).fetchone()[0]
        assert cnt == 1


def test_pbo_audit_store_single_row_atomic_upsert_2conn(pg_env) -> None:
    """pbo_audit_store.persist_pbo_audit is a single atomic ON CONFLICT (run_date, source) DO UPDATE."""
    import psycopg

    dsn, make_ctx = pg_env
    barrier = threading.Barrier(2)
    errors: list[Exception] = []

    def _run(pbo_val: float):
        try:
            barrier.wait(timeout=5.0)
            with flow_routing_scope(make_ctx()):
                pbo_audit_store.persist_pbo_audit(
                    run_date="2027-01-11",
                    source="optuna_test",
                    audit={"pbo": pbo_val, "n_partitions": 10, "n_combinations": 252, "go_live_verdict": "PASS"},
                )
        except Exception as exc:
            errors.append(exc)

    t1 = threading.Thread(target=_run, args=(0.12,))
    t2 = threading.Thread(target=_run, args=(0.24,))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    assert errors == [], f"Unexpected errors under concurrent single-row upsert: {errors}"
    with psycopg.connect(dsn, autocommit=True) as obs:
        rows = obs.execute(
            "SELECT pbo FROM research.pbo_results WHERE run_date='2027-01-11' AND source='optuna_test'"
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][0] in (0.12, 0.24)


def test_external_evidence_items_2conn_lock_prevents_duplicates_and_drop_lock_fails_red(pg_env) -> None:
    """Defense-in-depth proof for tools/finlab_v4_remote_backfill.py:4554 (`market.external_evidence_items`):
    with `pg_advisory_xact_lock(hashtext('market:external_evidence_items:upsert'))` concurrent NOT EXISTS
    inserts yield 1 row; without the lock under READ COMMITTED they produce 2 duplicate rows (RED!)."""
    import psycopg

    dsn, _ = pg_env
    insert_sql = """
        INSERT INTO market.external_evidence_items (
          source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
          allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
          spam_filter_status, accepted, packet_checksum, raw_json
        )
        SELECT 'anue', 'finlab_tw_news_cnyes', $1, $2, $3, '["2330"]', '[]',
               'theme_context', 'theme_context', 0.86, 0.9, 'clean', 1, 'ck', '{}'
         WHERE NOT EXISTS (
           SELECT 1 FROM market.external_evidence_items
            WHERE source_id = 'anue' AND source_url = $4 AND published_at = $5
         )
    """

    # Part 1: WITH advisory lock -> Conn 2 blocks until Conn 1 commits -> exactly 1 row!
    c1 = psycopg.connect(dsn, autocommit=False)
    c2 = psycopg.connect(dsn, autocommit=False)
    c2_done = threading.Event()
    c2_err: list[Exception] = []
    try:
        with psycopg.RawCursor(c1) as cur1:
            cur1.execute("SET LOCAL lock_timeout = '5s'")
            cur1.execute("SELECT pg_advisory_xact_lock(hashtext($1::text))", ("market:external_evidence_items:upsert",))
            cur1.execute(insert_sql, ("Title A", "2027-01-11", "https://example.test/1", "https://example.test/1", "2027-01-11"))

        def _run_c2():
            try:
                with psycopg.RawCursor(c2) as cur2:
                    cur2.execute("SET LOCAL lock_timeout = '5s'")
                    cur2.execute("SELECT pg_advisory_xact_lock(hashtext($1::text))", ("market:external_evidence_items:upsert",))
                    cur2.execute(insert_sql, ("Title A", "2027-01-11", "https://example.test/1", "https://example.test/1", "2027-01-11"))
                c2.commit()
            except Exception as exc:
                c2_err.append(exc)
            finally:
                c2_done.set()

        t = threading.Thread(target=_run_c2)
        t.start()
        assert not c2_done.wait(0.25), "Conn 2 must block while Conn 1 holds external_evidence_items lock"
        c1.commit()
        assert c2_done.wait(5.0)
        t.join(timeout=2.0)
        assert c2_err == []
        with psycopg.connect(dsn, autocommit=True) as obs:
            assert obs.execute("SELECT count(*) FROM market.external_evidence_items WHERE source_url='https://example.test/1'").fetchone()[0] == 1
    finally:
        c1.close()
        c2.close()

    # Part 2 (MUTATION RED without lock): both execute NOT EXISTS concurrently before commit -> 2 duplicate rows!
    u1 = psycopg.connect(dsn, autocommit=False)
    u2 = psycopg.connect(dsn, autocommit=False)
    try:
        with psycopg.RawCursor(u1) as cur1, psycopg.RawCursor(u2) as cur2:
            cur1.execute(insert_sql, ("Title B", "2027-01-11", "https://example.test/2", "https://example.test/2", "2027-01-11"))
            cur2.execute(insert_sql, ("Title B", "2027-01-11", "https://example.test/2", "https://example.test/2", "2027-01-11"))
        u1.commit()
        u2.commit()
        with psycopg.connect(dsn, autocommit=True) as obs:
            dup_count = obs.execute("SELECT count(*) FROM market.external_evidence_items WHERE source_url='https://example.test/2'").fetchone()[0]
            assert dup_count == 2, f"Expected 2 duplicates without lock (proving RED), got {dup_count}"
    finally:
        u1.close()
        u2.close()
