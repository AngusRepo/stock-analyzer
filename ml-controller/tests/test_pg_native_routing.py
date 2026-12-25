"""Unit tests for Card #953 (P0) Python per-domain D1/PG switching framework."""
from __future__ import annotations

import json
import os
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.pg_native_routing import (  # noqa: E402
    DomainRoutingConfigError,
    DualSql,
    PgExecutionError,
    PgTransportUnavailableError,
    create_frozen_flow_routing,
    flow_routing_scope,
    freeze_flow_routing,
    parse_domain_routing_raw,
    routed_atomic_batch_execute,
    routed_execute,
    routed_query,
    routing_env_key,
    routing_kv_key,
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
        return {"total": len(statements), "success_count": len(statements), "error_count": 0, "changes_total": len(statements)}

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
    def test_routing_keys_and_invalid_domain_fail_closed(self) -> None:
        self.assertEqual(routing_kv_key("execution"), "db:routing:v1:execution")
        self.assertEqual(routing_env_key("research"), "DB_ROUTING_V1_RESEARCH")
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

    def test_missing_pg_transport_or_strict_missing_env_fails_closed(self) -> None:
        ctx = create_frozen_flow_routing({"execution": "pg"})
        with flow_routing_scope(ctx):
            with self.assertRaises(PgTransportUnavailableError) as err:
                routed_query(
                    "execution",
                    lambda *a, **kw: [],
                    DualSql(d1_sql="SELECT 1", pg_sql="SELECT 1"),
                )
            self.assertEqual(err.exception.code, "pg_transport_not_configured")

        with mock.patch.dict(os.environ, {"DB_ROUTING_STRICT": "true"}, clear=False):
            os.environ.pop("DB_ROUTING_V1_EXECUTION", None)
            with self.assertRaises(DomainRoutingConfigError) as err2:
                routed_query(
                    "execution",
                    lambda *a, **kw: [],
                    DualSql(d1_sql="SELECT 1", pg_sql="SELECT 1"),
                )
            self.assertEqual(err2.exception.code, "routing_config_missing")


if __name__ == "__main__":
    unittest.main()
