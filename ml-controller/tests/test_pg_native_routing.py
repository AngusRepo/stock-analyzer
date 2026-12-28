"""Unit tests for Card #953 (P0) Python per-domain D1/PG switching framework."""
from __future__ import annotations

import asyncio
import json
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services import pg_native_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    DomainRoutingConfigError,
    DualSql,
    PgExecutionError,
    PgTransportUnavailableError,
    PsycopgPgTransport,
    create_frozen_flow_routing,
    flow_routing_scope,
    freeze_flow_routing,
    freeze_flow_routing_from_raw,
    parse_domain_routing_raw,
    routed_async_execute_bool,
    routed_async_query,
    routed_atomic_batch_execute,
    routed_batch_execute,
    routed_execute,
    routed_query,
    routing_kv_key,
    try_routed_pg_query,
)


class _RecordingPgTransport:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.calls: list[tuple[str, Any, Any]] = []
        self.error = error

    def query(self, sql, params=(), *, timeout=60.0):
        self.calls.append(("query", sql, list(params)))
        if self.error is not None:
            raise self.error
        return [{"source": "pg", "n": 2}]

    def execute(self, sql, params=(), *, timeout=60.0):
        self.calls.append(("execute", sql, list(params)))
        if self.error is not None:
            raise self.error
        return {"success": True, "meta": {"changes": 1}, "results": []}

    def batch_execute(self, statements, *, timeout=30.0):
        self.calls.append(("batch_execute", list(statements), None))
        if self.error is not None:
            raise self.error
        return {
            "total": len(statements),
            "success_count": len(statements),
            "error_count": 0,
            "changes_total": len(statements),
        }

    def atomic_batch_execute(self, statements, *, timeout=30.0):
        self.calls.append(("atomic_batch_execute", list(statements), None))
        if self.error is not None:
            raise self.error
        return {
            "total": len(statements),
            "success_count": len(statements),
            "error_count": 0,
            "changes_total": len(statements),
            "atomic": True,
        }


class TestPgNativeRouting(unittest.TestCase):
    def setUp(self) -> None:
        # `import main` in another test of the same process registers a process-wide PG transport.
        patcher = mock.patch.object(pg_native_routing, "_DEFAULT_PG_TRANSPORT_RESOLVER", None)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_routing_keys_and_invalid_domain_fail_closed(self) -> None:
        self.assertEqual(routing_kv_key("execution"), "db:routing:v1:execution")
        self.assertEqual(routing_kv_key("research"), "db:routing:v1:research")
        with self.assertRaises(DomainRoutingConfigError) as ctx:
            routing_kv_key("not_a_domain")
        self.assertEqual(ctx.exception.code, "routing_domain_invalid")

    def test_parse_fails_closed_on_missing_or_invalid_config(self) -> None:
        for raw, expected_code in (
            (None, "routing_config_missing"),
            ("", "routing_config_missing"),
            ("{bad", "routing_config_invalid_json"),
            ("[]", "routing_config_invalid_shape"),
            ('{"mode":"bogus"}', "routing_config_invalid_mode"),
        ):
            with self.assertRaises(DomainRoutingConfigError) as ctx:
                parse_domain_routing_raw("execution", raw)
            self.assertEqual(ctx.exception.code, expected_code)

    def test_freeze_once_at_flow_start_ignores_midflow_mutations(self) -> None:
        store = {
            "db:routing:v1:execution": json.dumps({"mode": "d1_only"}),
            "db:routing:v1:research": json.dumps({"mode": "pg_native"}),
        }
        reads: list[str] = []

        def kv_reader(key: str) -> str | None:
            reads.append(key)
            return store.get(key)

        pg = _RecordingPgTransport()
        ctx = freeze_flow_routing(
            ["execution", "research", "execution"],
            kv_reader=kv_reader,
            pg_transports={"research": pg},
        )
        self.assertEqual(reads, ["db:routing:v1:execution", "db:routing:v1:research"])
        self.assertEqual(ctx.get_engine("execution"), "d1")
        self.assertEqual(ctx.get_engine("research"), "pg")

        # Mutate KV store mid-flow; frozen context must stay unchanged and never re-read
        store["db:routing:v1:execution"] = json.dumps({"mode": "pg_native"})
        store["db:routing:v1:research"] = json.dumps({"mode": "d1_only"})
        self.assertEqual(ctx.get_engine("execution"), "d1")
        self.assertEqual(ctx.get_engine("research"), "pg")
        self.assertEqual(len(reads), 2)

        # Immutable
        with self.assertRaises(AttributeError):
            ctx.flow_id = "tampered"  # type: ignore[misc]

        # Unfrozen domain fails closed
        with self.assertRaises(DomainRoutingConfigError) as err:
            ctx.get_engine("paper")
        self.assertEqual(err.exception.code, "routing_domain_not_frozen")

    def test_default_kv_reader_uses_strict_kv_client_and_never_env(self) -> None:
        from services import kv_client

        seen: list[tuple[str, bool]] = []

        def fake_kv_get(key: str, timeout: float = 30.0, *, strict: bool = False):
            seen.append((key, strict))
            return json.dumps({"mode": "d1_only"}) if key == "db:routing:v1:execution" else None

        with mock.patch.object(kv_client, "get", side_effect=fake_kv_get):
            ctx = freeze_flow_routing(["execution"])
        self.assertEqual(ctx.get_engine("execution"), "d1")
        self.assertEqual(seen, [("db:routing:v1:execution", True)])

    def test_freeze_from_raw_for_modal_dispatch_fails_closed(self) -> None:
        ctx = freeze_flow_routing_from_raw({"research": json.dumps({"mode": "d1_only"})})
        self.assertEqual(ctx.get_engine("research"), "d1")
        with self.assertRaises(DomainRoutingConfigError) as err:
            freeze_flow_routing_from_raw({"research": None})
        self.assertEqual(err.exception.code, "routing_config_missing")

    def test_d1_mode_is_byte_identical(self) -> None:
        d1_calls: list[tuple[str, Any]] = []

        def fake_d1_query(sql: str, params=None):
            d1_calls.append((sql, params))
            return [{"source": "d1", "n": 1}]

        pg = _RecordingPgTransport()
        ctx = create_frozen_flow_routing({"execution": "d1"}, pg_transports={"execution": pg})
        exact_sql = "SELECT * FROM broker_execution_intents WHERE idempotency_key=? LIMIT 1"
        exact_params = ["idem-123"]

        with flow_routing_scope(ctx):
            rows = routed_query(
                "execution",
                fake_d1_query,
                DualSql(
                    d1_sql=exact_sql,
                    pg_sql="SELECT * FROM execution.broker_execution_intents WHERE idempotency_key = $1 LIMIT 1",
                    statement_id="exec.intent.by_idem",
                ),
                exact_params,
            )

        self.assertEqual(rows, [{"source": "d1", "n": 1}])
        self.assertEqual(d1_calls, [(exact_sql, exact_params)])
        self.assertEqual(pg.calls, [])

    def test_pg_mode_single_write_owner_and_atomic_batch(self) -> None:
        d1_calls: list[Any] = []

        def fail_if_d1_called(*args, **kwargs):
            d1_calls.append((args, kwargs))
            raise AssertionError("D1 must never be called in PG mode")

        pg = _RecordingPgTransport()
        ctx = create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": pg})

        with flow_routing_scope(ctx):
            res = routed_execute(
                "execution",
                fail_if_d1_called,
                DualSql(
                    d1_sql="UPDATE broker_execution_intents SET status=? WHERE intent_id=?",
                    pg_sql="UPDATE execution.broker_execution_intents SET status = $1 WHERE intent_id = $2",
                ),
                ["SUBMITTING", "int-1"],
            )
            batch_res = routed_atomic_batch_execute(
                "execution",
                fail_if_d1_called,
                [
                    (
                        DualSql(
                            d1_sql="INSERT INTO broker_execution_intents VALUES (?)",
                            pg_sql="INSERT INTO execution.broker_execution_intents VALUES ($1)",
                        ),
                        ["int-1"],
                    )
                ],
            )

        self.assertTrue(res["success"])
        self.assertTrue(batch_res["atomic"])
        self.assertEqual(d1_calls, [])
        self.assertEqual(len(pg.calls), 2)
        self.assertEqual(pg.calls[0][0], "execute")
        self.assertEqual(pg.calls[1][0], "atomic_batch_execute")

    def test_pg_error_fails_closed_and_redacts_secrets_sql_params(self) -> None:
        d1_calls: list[Any] = []
        dsn_sample = "postgresql" + "://sv:" + "topsecret" + "@10.0.0.9/db"
        raw_err = RuntimeError(f"{dsn_sample} SELECT * FROM broker_execution_intents param=2330")
        setattr(raw_err, "sqlstate", "08006")
        pg = _RecordingPgTransport(error=raw_err)
        ctx = create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": pg})

        with flow_routing_scope(ctx):
            with self.assertRaises(PgExecutionError) as err:
                routed_query(
                    "execution",
                    lambda *a, **kw: d1_calls.append(a) or [],
                    DualSql(
                        d1_sql="SELECT * FROM broker_execution_intents WHERE symbol=?",
                        pg_sql="SELECT * FROM execution.broker_execution_intents WHERE symbol = $1",
                        statement_id="exec.intent.lookup",
                    ),
                    ["2330"],
                )
        msg = str(err.exception)
        self.assertEqual(msg, "pg_execution_error:pg_08006:execution:exec.intent.lookup")
        for forbidden in ("topsecret", "postgresql://", "SELECT", "2330"):
            self.assertNotIn(forbidden, msg)
        self.assertEqual(d1_calls, [])

    def test_f2_and_f4_all_routed_helpers_fail_closed_unfrozen_missing_transport_and_pg_error(self) -> None:
        dual = DualSql(
            statement_id="exec.f4.stmt",
            d1_sql="SELECT 1",
            pg_sql="SELECT 1",
        )
        raw_err = RuntimeError("pg_drop")
        setattr(raw_err, "sqlstate", "08006")

        def run_all_modes(ctx_or_none, expected_exc, expected_code):
            d1_calls: list[str] = []

            def d1_sync(*a, **kw):
                d1_calls.append("sync")
                return []

            async def d1_async(*a, **kw):
                d1_calls.append("async")
                return []

            def invoke():
                with self.assertRaises(expected_exc) as e1:
                    routed_query("execution", d1_sync, dual)
                self.assertEqual(e1.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e2:
                    routed_execute("execution", d1_sync, dual)
                self.assertEqual(e2.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e3:
                    routed_batch_execute("execution", d1_sync, [(dual, [])])
                self.assertEqual(e3.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e4:
                    routed_atomic_batch_execute("execution", d1_sync, [(dual, [])])
                self.assertEqual(e4.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e5:
                    try_routed_pg_query("execution", dual)
                self.assertEqual(e5.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e6:
                    asyncio.run(routed_async_query("execution", d1_async, dual))
                self.assertEqual(e6.exception.code, expected_code)

                with self.assertRaises(expected_exc) as e7:
                    asyncio.run(routed_async_execute_bool("execution", d1_async, dual))
                self.assertEqual(e7.exception.code, expected_code)

                if expected_exc is PgExecutionError:
                    self.assertEqual(e1.exception.statement_id, "exec.f4.stmt")
                    self.assertEqual(e2.exception.statement_id, "exec.f4.stmt")
                    self.assertEqual(e5.exception.statement_id, "exec.f4.stmt")
                    self.assertEqual(e6.exception.statement_id, "exec.f4.stmt")
                    self.assertEqual(e7.exception.statement_id, "exec.f4.stmt")

            if ctx_or_none is None:
                invoke()
            else:
                with flow_routing_scope(ctx_or_none):
                    invoke()
            self.assertEqual(d1_calls, [], f"D1 must never be touched for {expected_code}")

        # 1. Missing flow context -> routing_not_frozen (never defaults to D1)
        run_all_modes(None, DomainRoutingConfigError, "routing_not_frozen")

        # 2. PG mode without configured transport -> pg_transport_not_configured
        run_all_modes(
            create_frozen_flow_routing({"execution": "pg"}),
            PgTransportUnavailableError,
            "pg_transport_not_configured",
        )

        # 3. PG mode with generic transport Exception -> PgExecutionError (with statement_id) and D1 calls = 0
        run_all_modes(
            create_frozen_flow_routing(
                {"execution": "pg"},
                pg_transports={"execution": _RecordingPgTransport(error=raw_err)},
            ),
            PgExecutionError,
            "pg_08006",
        )

        # 4. F5 (CR r2): PG mode with PgExecutionError directly (what PsycopgPgTransport actually raises!)
        # Must fail closed on ALL routed_* helpers with D1 calls = 0 and attach statement_id.
        pg_err_no_stmt = PgExecutionError("pg_08006", "execution", None)
        run_all_modes(
            create_frozen_flow_routing(
                {"execution": "pg"},
                pg_transports={"execution": _RecordingPgTransport(error=pg_err_no_stmt)},
            ),
            PgExecutionError,
            "pg_08006",
        )
        pg_err_with_stmt = PgExecutionError("pg_57014", "execution", "exec.f4.stmt")
        run_all_modes(
            create_frozen_flow_routing(
                {"execution": "pg"},
                pg_transports={"execution": _RecordingPgTransport(error=pg_err_with_stmt)},
            ),
            PgExecutionError,
            "pg_57014",
        )

    def test_f2_repro_repository_unfrozen_fails_and_flow_scope_ignores_midflow_kv_flip(self) -> None:
        from services.broker_execution_repository import D1BrokerExecutionRepository

        d1_queries: list[str] = []

        def fake_d1_query(sql, params=None, timeout=60.0):
            d1_queries.append(sql)
            return [{"n": 0}]

        def fake_d1_exec(sql, params=None, timeout=60.0):
            return {"success": True, "meta": {"changes": 0}}

        repo = D1BrokerExecutionRepository(query_fn=fake_d1_query, execute_fn=fake_d1_exec)

        # Unfrozen -> must raise routing_not_frozen:execution, D1 called 0 times
        with self.assertRaises(DomainRoutingConfigError) as err:
            repo.daily_side_order_count("2026-12-25", "buy")
        self.assertEqual(err.exception.code, "routing_not_frozen")
        self.assertEqual(d1_queries, [])

        # Frozen once at flow start -> two calls on same repo never re-read KV or switch mid-flow
        kv_state = {"db:routing:v1:execution": json.dumps({"mode": "d1_only"})}
        kv_reads: list[str] = []

        def reader(k: str) -> str | None:
            kv_reads.append(k)
            return kv_state.get(k)

        ctx = freeze_flow_routing(["execution"], kv_reader=reader)
        with flow_routing_scope(ctx):
            self.assertEqual(repo.daily_side_order_count("2026-12-25", "buy"), 0)
            kv_state["db:routing:v1:execution"] = json.dumps({"mode": "pg_native"})
            self.assertEqual(repo.daily_side_order_count("2026-12-25", "sell"), 0)

        self.assertEqual(kv_reads, ["db:routing:v1:execution"])
        self.assertEqual(len(d1_queries), 2)

    def test_s2_and_s4_psycopg_transport_mid_batch_rollback_and_statement_id(self) -> None:
        executed: list[str] = []
        state = {"committed": 0, "rolled_back": 0}

        class _FakeCursor:
            description = None
            rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                executed.append(sql)
                if "FAIL_SECOND" in sql:
                    e = RuntimeError("unique violation")
                    setattr(e, "sqlstate", "23505")
                    raise e

            def fetchall(self):
                return []

        class _FakeConn:
            def commit(self):
                state["committed"] += 1

            def rollback(self):
                state["rolled_back"] += 1

        transport = PsycopgPgTransport(conn=_FakeConn(), domain="execution")
        with mock.patch.object(PsycopgPgTransport, "_open_raw_cursor", return_value=_FakeCursor()):
            # S4: query error carries statement_id
            with self.assertRaises(PgExecutionError) as qerr:
                transport.query("SELECT FAIL_SECOND", statement_id="exec.s4.query")
            self.assertEqual(qerr.exception.statement_id, "exec.s4.query")
            self.assertEqual(qerr.exception.code, "pg_23505")

            # S2: mid-batch failure rolls back entire batch (never commits)
            with self.assertRaises(PgExecutionError) as berr:
                transport.batch_execute(
                    [
                        ("INSERT INTO execution.risk_audit_log VALUES ($1)", ("ok",)),
                        ("INSERT INTO execution.risk_audit_log VALUES ('FAIL_SECOND')", ()),
                    ],
                    statement_id="exec.s2.batch",
                )
            self.assertEqual(berr.exception.statement_id, "exec.s2.batch")
            self.assertEqual(berr.exception.code, "pg_23505")

        self.assertEqual(state["committed"], 0)
        self.assertEqual(state["rolled_back"], 2)

    def test_f2_gateway_background_threads_freeze_execution_routing_and_sell_succeeds(self) -> None:
        """CR r2 F2 repro: gateway _event_loop + _reconcile_loop must freeze execution routing."""
        import sqlite3
        import time
        from services import kv_client
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

        repo_root = ML_CONTROLLER_DIR.parent
        conn = sqlite3.connect(":memory:", check_same_thread=False)
        conn.row_factory = sqlite3.Row
        migration = (repo_root / "worker" / "migration_broker_execution_gateway_2026_07_13.sql").read_text(encoding="utf-8")
        conn.executescript(migration)

        def _query(sql, params=None, timeout=60.0):
            return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

        def _execute(sql, params=None, timeout=60.0):
            cur = conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            conn.commit()
            return {"success": True, "results": rows, "meta": {"changes": cur.rowcount}}

        repo = D1BrokerExecutionRepository(_query, _execute)

        class _FakeApi:
            stock_account = object()

            def update_status(self, account, timeout=2000):
                return None

            def list_trades(self):
                return []

            def logout(self):
                return None

        class _FakeAccount:
            def __init__(self):
                self.api = _FakeApi()
                self.on_fill_cb = None

            def on_order_update(self, cb):
                pass

            def on_fill(self, cb):
                self.on_fill_cb = cb

            def on_connection(self, cb):
                pass

            def connect_realtime(self):
                pass

            def disconnect_realtime(self):
                pass

        fake_account = _FakeAccount()
        placed_orders: list[dict[str, Any]] = []
        gateway = PersistentFinlabExecutionGateway(
            repo,
            env={
                "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
                "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
                "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
            },
            account_factory=lambda: fake_account,
        )
        gateway._place_direct = lambda **kw: placed_orders.append(kw) or "ORD-SELL-001"  # type: ignore[method-assign]

        def fake_kv_get(key: str, timeout: float = 30.0, *, strict: bool = False):
            return json.dumps({"mode": "d1_only"}) if key == "db:routing:v1:execution" else None

        try:
            with mock.patch.object(kv_client, "get", side_effect=fake_kv_get):
                with flow_routing_scope(freeze_flow_routing(["execution"])):
                    gateway.ensure_started()
                # Enqueue fill callback -> background thread freezes routing & persists event!
                gateway._on_fill(
                    type(
                        "Fill",
                        (),
                        {
                            "org_event": {
                                "event_id": "fill-f2-001",
                                "trade_id": "ord-f2-1",
                                "exchange_seq": "seq-1",
                                "order_lot": "Common",
                                "quantity": 1,
                                "price": 142.0,
                                "ts": "2026-12-25T01:30:00Z",
                            }
                        },
                    )()
                )
                gateway._events.join()
                self.assertTrue(gateway.health()["healthy"], gateway.health())
                self.assertIsNone(gateway.health()["unhealthy_reason"])
                ev_count = conn.execute("SELECT COUNT(*) FROM broker_execution_events").fetchone()[0]
                self.assertEqual(ev_count, 1)

                # Subsequent sell order must succeed (not rejected by broker_event_persistence_failed)
                with flow_routing_scope(freeze_flow_routing(["execution"])):
                    oid = gateway.submit_leg(
                        symbol="2330",
                        side="sell",
                        quantity=1,
                        price=142.0,
                        odd_lot=False,
                        exchange="TSE",
                        client_tag="SELL01",
                    )
                self.assertEqual(oid, "ORD-SELL-001")
                self.assertEqual(len(placed_orders), 1)
        finally:
            gateway.close()
            conn.close()

    def test_f2_optuna_sweep_thread_inherits_frozen_research_context(self) -> None:
        """CR r2 F2 repro: ThreadPoolExecutor in routers/optuna.py must propagate ContextVar."""
        from concurrent.futures import ThreadPoolExecutor
        import contextvars
        from services.pg_native_routing import current_flow_routing

        ctx = create_frozen_flow_routing({"research": "d1"})
        seen: list[str | None] = []

        def _worker() -> str:
            c = current_flow_routing()
            engine = c.get_engine("research") if c is not None else None
            seen.append(engine)
            return str(engine)

        with flow_routing_scope(ctx):
            with ThreadPoolExecutor(max_workers=1) as pool:
                fut = pool.submit(contextvars.copy_context().run, _worker)
                self.assertEqual(fut.result(timeout=5.0), "d1")
        self.assertEqual(seen, ["d1"])

    def test_f5_gateway_transient_kv_failure_requeues_fill_and_recovers_for_sell(self) -> None:
        """CR r3 F5 repro: in d1_only mode, transient KV failure on fill event MUST retry/re-queue
        (never drop fill, never latch permanent broker_event_persistence_failed) and auto-clear
        on recovery so the fill is persisted (1 row) and subsequent sell orders succeed!"""
        import sqlite3
        import time
        from pathlib import Path
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.finlab_execution_gateway import (
            PersistentFinlabExecutionGateway,
            TRANSIENT_ROUTING_UNAVAILABLE_REASON,
        )
        from services import kv_client

        schema_path = Path(__file__).resolve().parents[2] / "worker" / "domain-schemas" / "execution.sql"
        conn = sqlite3.connect(":memory:", check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.executescript(schema_path.read_text(encoding="utf-8-sig"))

        def q(sql, params=None, timeout=60.0):
            return [dict(r) for r in conn.execute(sql, list(params or [])).fetchall()]

        def ex(sql, params=None, timeout=60.0):
            cur = conn.execute(sql, list(params or []))
            conn.commit()
            return {"success": True, "meta": {"changes": cur.rowcount}}

        repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=ex)

        class _FakeApi:
            stock_account = object()

            def update_status(self, account, timeout=2000):
                return None

            def list_trades(self):
                return []

            def logout(self):
                return None

        class _FakeAccount:
            def __init__(self):
                self.api = _FakeApi()

            def on_order_update(self, cb):
                pass

            def on_fill(self, cb):
                pass

            def on_connection(self, cb):
                pass

            def connect_realtime(self):
                pass

            def disconnect_realtime(self):
                pass

        fake_account = _FakeAccount()
        placed_orders: list[dict[str, Any]] = []
        gateway = PersistentFinlabExecutionGateway(
            repo,
            env={
                "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
                "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
                "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
                "EXECUTION_ROUTING_RETRY_BACKOFF_SECONDS": "0.05",
            },
            account_factory=lambda: fake_account,
        )
        gateway._place_direct = lambda **kw: placed_orders.append(kw) or "ORD-SELL-F5"  # type: ignore[method-assign]

        # Fail the first 4 KV reads (forces 1 full re-queue cycle past the 3 in-loop retries!),
        # then return valid d1_only config!
        kv_state = {"remaining_failures": 0}

        def flaky_kv_get(key: str, timeout: float = 30.0, *, strict: bool = False):
            if key != "db:routing:v1:execution":
                return None
            if kv_state["remaining_failures"] > 0:
                kv_state["remaining_failures"] -= 1
                raise RuntimeError("transient_kv_503")
            return json.dumps({"mode": "d1_only"})

        try:
            with mock.patch.object(kv_client, "get", side_effect=flaky_kv_get):
                with flow_routing_scope(freeze_flow_routing(["execution"])):
                    gateway.ensure_started()

                # Inject transient KV outage across initial retry burst -> forces re-queue!
                kv_state["remaining_failures"] = 4
                gateway._on_fill(
                    type(
                        "Fill",
                        (),
                        {
                            "org_event": {
                                "event_id": "fill-f5-001",
                                "trade_id": "ord-f5-1",
                                "exchange_seq": "seq-f5-1",
                                "order_lot": "Common",
                                "quantity": 1,
                                "price": 150.0,
                                "ts": "2026-12-25T02:00:00Z",
                            }
                        },
                    )()
                )

                # Wait until the re-queued event is persisted after KV recovers
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    ev_count = conn.execute("SELECT COUNT(*) FROM broker_execution_events").fetchone()[0]
                    if ev_count == 1 and gateway.health()["healthy"]:
                        break
                    time.sleep(0.05)

                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM broker_execution_events").fetchone()[0],
                    1,
                    "Re-queued fill event must be persisted once KV recovers (never dropped!)",
                )
                self.assertNotEqual(gateway.health()["unhealthy_reason"], "broker_event_persistence_failed")
                self.assertTrue(gateway.health()["healthy"], gateway.health())

                # Also verify reconcile transient KV failure uses TRANSIENT_ROUTING_UNAVAILABLE_REASON
                # and auto-clears immediately when submit_leg probes after recovery!
                gateway._unhealthy_reason = TRANSIENT_ROUTING_UNAVAILABLE_REASON
                with flow_routing_scope(freeze_flow_routing(["execution"])):
                    oid = gateway.submit_leg(
                        symbol="2330",
                        side="sell",
                        quantity=1,
                        price=150.0,
                        odd_lot=False,
                        exchange="TSE",
                        client_tag="SELLF5",
                    )
                self.assertEqual(oid, "ORD-SELL-F5")
                self.assertEqual(len(placed_orders), 1)
                self.assertTrue(gateway.health()["healthy"], gateway.health())

                # S3 (CR r4): Queue overflow during re-queue must latch broker_callback_queue_overflow
                # and MUST NOT auto-clear when KV recovers!
                gateway._unhealthy_reason = "broker_callback_queue_overflow"
                gateway._freeze_flow_routing_with_retry(attempts=1)
                self.assertEqual(
                    gateway.health()["unhealthy_reason"],
                    "broker_callback_queue_overflow",
                    "S3: broker_callback_queue_overflow must never auto-clear on routing read success",
                )
        finally:
            gateway.close()
            conn.close()

    def test_s3_gateway_requeue_overflow_latches_unhealthy_and_never_autoclears(self) -> None:
        """CR r5 Polish #2a (mutation-guarded S3): if _event_loop re-queue hits queue.Full
        during transient routing failure, it MUST latch broker_callback_queue_overflow and
        NEVER auto-clear on subsequent routing KV recovery!"""
        import queue
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
        from services import kv_client

        repo = D1BrokerExecutionRepository(query_fn=lambda *a, **k: [], execute_fn=lambda *a, **k: {"success": True})
        gateway = PersistentFinlabExecutionGateway(
            repo,
            env={
                "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
                "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
                "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
                "EXECUTION_ROUTING_RETRY_BACKOFF_SECONDS": "0.05",
            },
        )
        gateway._events.put_nowait(("DEAL_CALLBACK", {"event_id": "ovf-1"}, "test"))

        orig_put_nowait = gateway._events.put_nowait
        def _raise_full(item):
            raise queue.Full()

        gateway._events.put_nowait = _raise_full  # type: ignore[method-assign]
        orig_wait = gateway._stop.wait
        def _stop_after_first_wait(timeout=None):
            gateway._stop.set()
            return True

        gateway._stop.wait = _stop_after_first_wait  # type: ignore[method-assign]
        try:
            with mock.patch.object(
                gateway,
                "_freeze_flow_routing_with_retry",
                side_effect=DomainRoutingConfigError("routing_config_unreadable", "execution"),
            ):
                gateway._event_loop()
            self.assertEqual(gateway._callback_overflow, 1)
            self.assertEqual(
                gateway._unhealthy_reason,
                "broker_callback_queue_overflow",
                "Re-queue queue.Full MUST latch broker_callback_queue_overflow!",
            )
            # Even after KV recovers, _freeze_flow_routing_with_retry MUST NOT clear overflow!
            gateway._stop.clear()
            with mock.patch.object(kv_client, "get", return_value=json.dumps({"mode": "d1_only"})):
                gateway._freeze_flow_routing_with_retry(attempts=1)
            self.assertEqual(gateway._unhealthy_reason, "broker_callback_queue_overflow")
        finally:
            gateway._events.put_nowait = orig_put_nowait  # type: ignore[method-assign]
            gateway._stop.wait = orig_wait  # type: ignore[method-assign]

    def test_s4_gateway_event_loop_progressive_backoff_increases_on_consecutive_routing_failures(self) -> None:
        """CR r5 Polish #2b (mutation-guarded S4): consecutive routing KV failures in _event_loop
        MUST increase wait backoff progressively instead of spinning at a flat 0.15s!"""
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

        repo = D1BrokerExecutionRepository(query_fn=lambda *a, **k: [], execute_fn=lambda *a, **k: {"success": True})
        gateway = PersistentFinlabExecutionGateway(
            repo,
            env={
                "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
                "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
                "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
                "EXECUTION_ROUTING_RETRY_BACKOFF_SECONDS": "0.10",
                "EXECUTION_ROUTING_RETRY_MAX_BACKOFF_SECONDS": "5.0",
            },
        )
        gateway._events.put_nowait(("DEAL_CALLBACK", {"event_id": "bo-1"}, "test"))

        recorded_waits: list[float] = []
        orig_wait = gateway._stop.wait
        def _capture_wait(timeout=None):
            if timeout is not None:
                recorded_waits.append(float(timeout))
            if len(recorded_waits) >= 4:
                gateway._stop.set()
            return False

        gateway._stop.wait = _capture_wait  # type: ignore[method-assign]
        try:
            with mock.patch.object(
                gateway,
                "_freeze_flow_routing_with_retry",
                side_effect=DomainRoutingConfigError("routing_config_missing", "execution"),
            ):
                gateway._event_loop()
            self.assertEqual(len(recorded_waits), 4)
            self.assertTrue(
                recorded_waits[0] < recorded_waits[1] < recorded_waits[2] < recorded_waits[3],
                f"Expected strictly increasing backoff delays, got {recorded_waits}",
            )
            self.assertAlmostEqual(recorded_waits[0], 0.10, places=4)
            self.assertAlmostEqual(recorded_waits[1], 0.20, places=4)
            self.assertAlmostEqual(recorded_waits[2], 0.40, places=4)
            self.assertAlmostEqual(recorded_waits[3], 0.80, places=4)
        finally:
            gateway._stop.wait = orig_wait  # type: ignore[method-assign]


if __name__ == "__main__":
    unittest.main()
