"""Card #989 W3 Controller tests: `with_domain_transaction`, `run_in_domain_transaction`,
global `ops -> paper -> learning` lock ordering, F11 `pg_lock_required` satisfaction,
live 2-conn PG16 `55P03` fail-fast vs retry, and drop-lock mutation REDs.
"""
from __future__ import annotations

import contextlib
import os
import threading
import time
import urllib.parse
import uuid
from typing import Any

import pytest

from services import d1_client, pg_d1_adapter
from services.pg_d1_adapter import (
    DOMAIN_LOCK_ORDER,
    PgConnectionPool,
    PgSqlRegistry,
    PgSqlRegistryEntry,
    advisory_lock,
    assert_canonical_lock_order,
    paper_account_head_lock,
    register_pg_sql_registry,
    row_lock,
    run_in_domain_transaction,
    set_process_pg_pool,
    sort_domain_locks,
    with_domain_transaction,
)
from services.pg_native_routing import (
    PgExecutionError,
    create_frozen_flow_routing,
    flow_routing_scope,
)

LIVE_PG_URL = os.environ.get("PG16_TEST_URL", "").strip()
_REQUIRE_LIVE_PG = os.environ.get("CI", "").lower() == "true" or os.environ.get("REQUIRE_LIVE_PG_TESTS") == "1"
_LIVE_SKIP = pytest.mark.skipif(not LIVE_PG_URL and not _REQUIRE_LIVE_PG, reason="PG16_TEST_URL not configured")

DOMAIN_IDS = {
    "core": "db-core-w3",
    "market": "db-market-w3",
    "learning": "db-learning-w3",
    "ops": "db-ops-w3",
    "execution": "db-exec-w3",
    "paper": "db-paper-w3",
    "research": "db-research-w3",
}


def _set_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", ",".join(DOMAIN_IDS.keys()))
    monkeypatch.setenv("MULTI_D1_STRICT", "true")
    for dom, db_id in DOMAIN_IDS.items():
        monkeypatch.setenv(f"CF_D1_{dom.upper()}_DB_ID", db_id)


# ─── Unit Tests (Zero PG16 dependency) ───────────────────────────────────────


def test_w3_d1_zero_regression_noop(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    seen: list[str] = []
    monkeypatch.setattr(
        d1_client,
        "_post",
        lambda body, timeout=60.0, database_id=None, max_attempts=None: (
            seen.append(str(body.get("sql"))),
            {"success": True, "result": [{"results": [{"ok": 1}], "meta": {"changes": 1}}]},
        )[1],
    )
    monkeypatch.setattr(d1_client, "WORKER_URL", "")
    monkeypatch.setattr(d1_client, "WORKER_AUTH", "")

    ctx = create_frozen_flow_routing({d: "d1" for d in DOMAIN_IDS})
    with flow_routing_scope(ctx):
        with with_domain_transaction(
            "learning",
            [advisory_lock("learning", "learning:active8_bundle_promotion")],
        ) as tx:
            assert tx is None
            res = d1_client.query("SELECT 1 AS ok", [], database_id=DOMAIN_IDS["learning"])
            assert res == [{"ok": 1}]
    assert seen == ["SELECT 1 AS ok"]


def test_w3_global_lock_ordering_and_reject() -> None:
    assert DOMAIN_LOCK_ORDER["ops"] < DOMAIN_LOCK_ORDER["paper"] < DOMAIN_LOCK_ORDER["learning"]

    ops_b = advisory_lock("ops", "ops:b")
    ops_a = advisory_lock("ops", "ops:a")
    paper_row = paper_account_head_lock(1)
    learn_a = advisory_lock("learning", "learning:active8_bundle_promotion")
    learn_b = advisory_lock("learning", "learning:model_champion_pointer:xgb")

    ordered = sort_domain_locks([learn_b, paper_row, ops_b, learn_a, ops_a, ops_a])
    assert [(l.domain, l.kind, l.key) for l in ordered] == [
        ("ops", "advisory", "ops:a"),
        ("ops", "advisory", "ops:b"),
        ("paper", "row", "paper:l4_portfolio_head_v1:000000000001"),
        ("learning", "advisory", "learning:active8_bundle_promotion"),
        ("learning", "advisory", "learning:model_champion_pointer:xgb"),
    ]
    assert_canonical_lock_order(ordered)

    with pytest.raises(PgExecutionError) as exc_info:
        assert_canonical_lock_order([learn_a, ops_a])
    assert exc_info.value.code == "pg_lock_order_violation"


# ─── Live 2-Connection PG16 Tests & Drop-Lock Mutation REDs ──────────────────


def _with_db_name(dsn: str, db_name: str) -> str:
    parsed = urllib.parse.urlsplit(dsn)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, f"/{db_name}", parsed.query, parsed.fragment))


@contextlib.contextmanager
def _isolated_pg_url() -> Any:
    assert LIVE_PG_URL, "PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)"
    import psycopg  # type: ignore[import-not-found]

    db_name = f"sv_test_w3_ctl_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(LIVE_PG_URL, autocommit=True) as srv:
        srv.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")
        srv.execute(f"CREATE DATABASE {db_name}")
    try:
        yield _with_db_name(LIVE_PG_URL, db_name)
    finally:
        with psycopg.connect(LIVE_PG_URL, autocommit=True) as srv:
            srv.execute(f"DROP DATABASE IF EXISTS {db_name} WITH (FORCE)")


def _pg_connect(url: str | None = None) -> Any:
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(url or LIVE_PG_URL, autocommit=False)


def _setup_controller_w3_schema(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE SCHEMA IF NOT EXISTS learning;
            CREATE SCHEMA IF NOT EXISTS paper;

            CREATE TABLE IF NOT EXISTS paper.l4_portfolio_head_v1 (
              account_id BIGINT PRIMARY KEY,
              plan_id TEXT
            );
            CREATE TABLE IF NOT EXISTS learning.predictions (
              id BIGINT PRIMARY KEY,
              prediction_date TEXT NOT NULL,
              verified_at TEXT
            );
            CREATE TABLE IF NOT EXISTS learning.model_champion_pointers (
              model_name TEXT PRIMARY KEY,
              champion_version TEXT NOT NULL,
              champion_artifact_id TEXT NOT NULL,
              rollback_artifact_id TEXT
            );
            CREATE TABLE IF NOT EXISTS learning.model_champion_history (
              event_id TEXT PRIMARY KEY,
              model_name TEXT NOT NULL,
              version TEXT NOT NULL DEFAULT 'v1',
              artifact_id TEXT NOT NULL,
              retired_at TEXT
            );

            DELETE FROM paper.l4_portfolio_head_v1 WHERE account_id = 201;
            DELETE FROM learning.predictions WHERE id IN (1, 10);
            DELETE FROM learning.model_champion_history WHERE model_name = 'xgb';
            DELETE FROM learning.model_champion_pointers WHERE model_name = 'xgb';
            """
        )
    conn.commit()


D1_PRED_SELECT = "SELECT id, verified_at FROM predictions WHERE prediction_date = ? ORDER BY id"
D1_PRED_UPDATE = "UPDATE predictions SET verified_at = ? WHERE id = ?"
D1_PRED_DELETE = "DELETE FROM predictions WHERE prediction_date = ? AND verified_at IS NULL"
D1_CHAMP_RETIRE = "UPDATE model_champion_history SET retired_at = ? WHERE model_name = ? AND retired_at IS NULL"
D1_CHAMP_INSERT = "INSERT INTO model_champion_history (event_id, model_name, artifact_id, retired_at) VALUES (?, ?, ?, NULL)"


def _make_controller_registry(*, locked: bool = True) -> PgSqlRegistry:
    pred_locks = (
        ("pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",)
        if locked
        else ()
    )
    champ_locks = (
        ("pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))",)
        if locked
        else ()
    )
    return PgSqlRegistry(
        entries=[
            PgSqlRegistryEntry(
                d1_sql=D1_PRED_SELECT,
                pg_sql="SELECT id, verified_at FROM learning.predictions WHERE prediction_date = $1 ORDER BY id",
                domain="learning",
                direction="read",
            ),
            PgSqlRegistryEntry(
                d1_sql=D1_PRED_UPDATE,
                pg_sql="UPDATE learning.predictions SET verified_at = $1 WHERE id = $2",
                domain="learning",
                direction="write",
                locks=pred_locks,
            ),
            PgSqlRegistryEntry(
                d1_sql=D1_PRED_DELETE,
                pg_sql="DELETE FROM learning.predictions WHERE prediction_date = $1 AND verified_at IS NULL",
                domain="learning",
                direction="write",
                locks=pred_locks,
            ),
            PgSqlRegistryEntry(
                d1_sql=D1_CHAMP_RETIRE,
                pg_sql="UPDATE learning.model_champion_history SET retired_at = $1 WHERE model_name = $2 AND retired_at IS NULL",
                domain="learning",
                direction="write",
                locks=champ_locks,
            ),
            PgSqlRegistryEntry(
                d1_sql=D1_CHAMP_INSERT,
                pg_sql="INSERT INTO learning.model_champion_history (event_id, model_name, artifact_id, retired_at) VALUES ($1, $2, $3, NULL)",
                domain="learning",
                direction="write",
                locks=champ_locks,
            ),
        ]
    )


@_LIVE_SKIP
def test_w3_controller_f11_lock_required_and_row_lock_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    with _isolated_pg_url() as test_url:
        admin = _pg_connect(test_url)
        pool = PgConnectionPool(max_size=4, connect_fn=lambda: _pg_connect(test_url))
        set_process_pg_pool(pool)
        register_pg_sql_registry(_make_controller_registry(locked=True))
        try:
            _setup_controller_w3_schema(admin)
            with admin.cursor() as cur:
                cur.execute("INSERT INTO learning.predictions VALUES (1, '2026-12-26', NULL)")
                cur.execute("INSERT INTO paper.l4_portfolio_head_v1 VALUES (201, 'plan-201')")
            admin.commit()

            ctx = create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS})
            with flow_routing_scope(ctx):
                # 1. Unlocked -> MUST raise pg_lock_required
                with pytest.raises(PgExecutionError) as exc1:
                    d1_client.execute(D1_PRED_UPDATE, ["2026-12-27", 1], database_id=DOMAIN_IDS["learning"])
                assert exc1.value.code == "pg_lock_required"

                # 2. Wrong advisory lock -> MUST raise pg_lock_required
                with pytest.raises(PgExecutionError) as exc2:
                    with with_domain_transaction("learning", [advisory_lock("learning", "learning:wrong_key")]):
                        d1_client.execute(D1_PRED_UPDATE, ["2026-12-27", 1], database_id=DOMAIN_IDS["learning"])
                assert exc2.value.code == "pg_lock_required"

                # 3. Row lock missing head row -> MUST fail closed with pg_lock_row_missing
                with pytest.raises(PgExecutionError) as exc3:
                    with with_domain_transaction("paper", [paper_account_head_lock(999)]):
                        pass
                assert exc3.value.code == "pg_lock_row_missing"

                # 4. Nested order violation -> MUST fail closed with pg_lock_order_violation
                with pytest.raises(PgExecutionError) as exc4:
                    with with_domain_transaction("learning", [advisory_lock("learning", "learning:active8_bundle_promotion")]):
                        with with_domain_transaction("ops", [advisory_lock("ops", "ops:late_lock")]):
                            pass
                assert exc4.value.code == "pg_lock_order_violation"

                # 5. Required lock held -> SUCCEEDS and commits!
                with with_domain_transaction(
                    "learning",
                    [advisory_lock("learning", "retention_exact_delete:learning:predictions")],
                ):
                    res = d1_client.execute(D1_PRED_UPDATE, ["2026-12-27", 1], database_id=DOMAIN_IDS["learning"])
                    assert res["meta"]["changes"] == 1

            with admin.cursor() as cur:
                cur.execute("SELECT verified_at FROM learning.predictions WHERE id = 1")
                assert cur.fetchone()[0] == "2026-12-27"
        finally:
            register_pg_sql_registry(None)
            set_process_pg_pool(None)
            pool.close_all()
            admin.close()


@_LIVE_SKIP
def test_w3_controller_live_2conn_55p03_fail_fast_vs_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    with _isolated_pg_url() as test_url:
        blocker = _pg_connect(test_url)
        pool = PgConnectionPool(max_size=4, connect_fn=lambda: _pg_connect(test_url))
        set_process_pg_pool(pool)
        register_pg_sql_registry(_make_controller_registry(locked=True))
        try:
            _setup_controller_w3_schema(blocker)
            with blocker.cursor() as cur:
                cur.execute("INSERT INTO learning.predictions VALUES (10, '2026-12-26', NULL)")
            blocker.commit()

            # Blocker holds advisory lock on Conn 1
            with blocker.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:learning:predictions', 0))")

            ctx = create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS})
            with flow_routing_scope(ctx):
                # 1. fail_fast -> immediate pg_55P03 with 0 retries
                retries = 0

                def _on_retry(attempt: int, err: BaseException) -> None:
                    nonlocal retries
                    retries += 1

                with pytest.raises(PgExecutionError) as exc:
                    run_in_domain_transaction(
                        "learning",
                        [advisory_lock("learning", "retention_exact_delete:learning:predictions")],
                        lambda: d1_client.execute(D1_PRED_UPDATE, ["2026-12-27", 10], database_id=DOMAIN_IDS["learning"]),
                        on_lock_timeout="fail_fast",
                        lock_timeout_ms=250,
                        on_retry=_on_retry,
                    )
                assert exc.value.code == "pg_55P03"
                assert retries == 0

                # 2. retry -> release blocker after 400ms (> 250ms lock_timeout so attempt 1 hits 55P03, attempt 2 succeeds!)
                def _release_later() -> None:
                    time.sleep(0.45)
                    blocker.commit()

                t = threading.Thread(target=_release_later)
                t.start()
                retry_events: list[int] = []
                res = run_in_domain_transaction(
                    "learning",
                    [advisory_lock("learning", "retention_exact_delete:learning:predictions")],
                    lambda: d1_client.execute(D1_PRED_UPDATE, ["2026-12-27", 10], database_id=DOMAIN_IDS["learning"]),
                    on_lock_timeout="retry",
                    max_retries=2,
                    retry_delay_s=0.15,
                    lock_timeout_ms=250,
                    on_retry=lambda att, _err: retry_events.append(att),
                )
                t.join(timeout=5)
                assert res["meta"]["changes"] == 1
                assert retry_events == [1], f"Expected exactly 1 retry after 55P03, got {retry_events}"
        finally:
            try:
                blocker.rollback()
            except Exception:
                pass
            register_pg_sql_registry(None)
            set_process_pg_pool(None)
            pool.close_all()
            blocker.close()


@_LIVE_SKIP
def test_w3_controller_live_2conn_champion_race_and_drop_lock_mutation_red(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    with _isolated_pg_url() as test_url:
        admin = _pg_connect(test_url)
        pool = PgConnectionPool(max_size=4, connect_fn=lambda: _pg_connect(test_url))
        set_process_pg_pool(pool)
        try:
            def _run_race(*, drop_lock: bool, a_first: bool) -> int:
                _setup_controller_w3_schema(admin)
                with admin.cursor() as cur:
                    cur.execute("INSERT INTO learning.model_champion_history (event_id, model_name, version, artifact_id, retired_at) VALUES ('ev-0', 'xgb', 'v0', 'art-0', NULL)")
                admin.commit()

                register_pg_sql_registry(_make_controller_registry(locked=not drop_lock))
                first_started = threading.Event()
                errors: list[BaseException] = []

                def worker(event_id: str, art_id: str, is_first: bool) -> None:
                    ctx = create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS})
                    try:
                        with flow_routing_scope(ctx):
                            with with_domain_transaction(
                                "learning",
                                [advisory_lock("learning", "learning:active8_bundle_promotion")],
                                _unsafe_skip_locks_for_mutation_red_test=drop_lock,
                            ):
                                d1_client.execute(D1_CHAMP_RETIRE, ["2026-12-27", "xgb"], database_id=DOMAIN_IDS["learning"])
                                if is_first:
                                    first_started.set()
                                    time.sleep(0.15)
                                d1_client.execute(D1_CHAMP_INSERT, [event_id, "xgb", art_id], database_id=DOMAIN_IDS["learning"])
                    except BaseException as exc:
                        errors.append(exc)

                t1 = threading.Thread(
                    target=worker,
                    args=("ev-1" if a_first else "ev-2", "art-1" if a_first else "art-2", True),
                )
                t2 = threading.Thread(
                    target=worker,
                    args=("ev-2" if a_first else "ev-1", "art-2" if a_first else "art-1", False),
                )
                t1.start()
                assert first_started.wait(timeout=5.0)
                t2.start()
                t1.join(timeout=10.0)
                t2.join(timeout=10.0)
                assert not errors, f"Worker threads failed: {errors}"

                with admin.cursor() as cur:
                    cur.execute(
                        "SELECT COUNT(*) FROM learning.model_champion_history WHERE model_name='xgb' AND retired_at IS NULL"
                    )
                    return int(cur.fetchone()[0])

            # GREEN with lock (both A->B and B->A)
            for a_first in (True, False):
                assert _run_race(drop_lock=False, a_first=a_first) == 1

            # MUTATION RED: dropping lock leaves 2 unretired active champions!
            broken = _run_race(drop_lock=True, a_first=True)
            assert broken > 1, f"DROP-LOCK MUTATION RED MUST REPRODUCE DUAL ACTIVE CHAMPION (got {broken})"
        finally:
            register_pg_sql_registry(None)
            set_process_pg_pool(None)
            pool.close_all()
            admin.close()


# ─── PR #983 CR r1: a failed or unproven COMMIT is never reported as success ──


class _FakeConn:
    closed = False

    def __init__(self, commit_error: Exception | None = None) -> None:
        self.calls: list[str] = []
        self._commit_error = commit_error

    def commit(self) -> None:
        self.calls.append("commit")
        if self._commit_error is not None:
            raise self._commit_error

    def rollback(self) -> None:
        self.calls.append("rollback")

    def cursor(self, *_args: Any, **_kwargs: Any) -> Any:
        class _Cur:
            def __enter__(self) -> Any:
                return self

            def __exit__(self, *_exc: Any) -> None:
                return None

            def execute(self, *_a: Any, **_k: Any) -> None:
                return None

            def fetchall(self) -> list[Any]:
                return [("p",)]

            def fetchone(self) -> Any:
                return ("p",)

        return _Cur()


class _FakePool:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn

    def connection(self, *, domain: str, sha8: str = "") -> Any:
        import contextlib

        return contextlib.nullcontext(self._conn)


def _pg_scope() -> Any:
    return flow_routing_scope(create_frozen_flow_routing({d: "pg" for d in DOMAIN_IDS}))


def test_swallowed_statement_error_is_not_committed(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    conn = _FakeConn()
    monkeypatch.setattr(pg_d1_adapter, "_open_fidelity_raw_cursor", lambda c: c.cursor())
    with _pg_scope(), pytest.raises(PgExecutionError) as caught:
        with with_domain_transaction("learning", [], pool=_FakePool(conn)) as tx:
            tx.aborted = True  # what pg_query/pg_batch_execute set when a statement fails and the caller goes on
    assert caught.value.code == "pg_tx_aborted"
    assert conn.calls == ["rollback"]


def test_lost_commit_answer_is_commit_unknown_and_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    _set_env(monkeypatch)
    conn = _FakeConn(commit_error=OSError("server closed the connection: secret-host"))
    monkeypatch.setattr(pg_d1_adapter, "_open_fidelity_raw_cursor", lambda c: c.cursor())
    with _pg_scope(), pytest.raises(PgExecutionError) as caught:
        run_in_domain_transaction("learning", [], lambda: "ok", on_lock_timeout="retry", pool=_FakePool(conn))
    assert caught.value.code == "pg_commit_unknown"
    assert "secret-host" not in str(caught.value)
    assert conn.calls.count("commit") == 1
