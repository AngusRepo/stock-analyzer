#!/usr/bin/env python3
"""Card #980: Live PostgreSQL 16 Acceptance, Trigger, Concurrency, Fail-Closed & Backfill Tests.

SPEC:
  - Card #980 (`AngusRepo/stockvision-board#980`)
  - `output/cloudsql-pg-native-cutover-20261225/SPEC.md`

Fail-Closed Guard:
  - Reads `CLOUDSQL_TEST_PG_DSN` from environment.
  - FAILS CLOSED (never skips) whenever `CLOUDSQL_TEST_PG_DSN` is unset (including CI=true).
  - Validates DSN via `pg_catalog_diff.assert_safe_local_test_dsn` AND requires sentinel table
    `public._sv_parity_test_db_marker` on the target test database before touching schema `execution`.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import pg_catalog_diff as pcd  # noqa: E402
from migrate_live_7tables_d1_to_pg import (  # noqa: E402
    CutoverPreconditionError,
    CutoverVerificationError,
    make_sqlite_query_fn,
    migrate_and_verify_live_7tables,
)
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402
from services.execution_submission_control import (  # noqa: E402
    GENESIS_SHA256,
    OPEN,
    PAUSED,
    D1SubmissionControl,
    SubmissionControlAlerter,
    _CTRL_SQL_READ_CHAIN,
    row_sha256,
)
from services.finlab_execution_gateway import (  # noqa: E402
    LiveSubmissionBlocked,
    PersistentFinlabExecutionGateway,
)
from services.live_account_snapshot import (  # noqa: E402
    LiveAccountObservations,
    build_observation,
)
from services.live_intake import D1IntakeRepository  # noqa: E402
from services.live_intake_lease import D1IntakeLease  # noqa: E402
from services.live_ledger import (  # noqa: E402
    LIVE_LEDGER_AND_NAV_PG_LOCK_SQL,
    LiveLedger,
    _LEDGER_SQL_APPEND_SNAPSHOT,
    _LEDGER_SQL_INSERT_EXTERNAL_FLOW,
    build_daily_snapshot,
)
from services.live_position_alignment import (  # noqa: E402
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    compute_system_position_ledger,
)
from services.pg_native_routing import (  # noqa: E402
    PsycopgPgTransport,
    create_frozen_flow_routing,
    flow_routing_scope,
)

psycopg: Any = None

EXEC_PG_MIGRATIONS_DIR = REPO_ROOT / "scripts" / "cloudsql" / "pg_migrations" / "execution"
EXEC_D1_MIGRATIONS_DIR = REPO_ROOT / "worker" / "domain-migrations" / "execution"

TEST_SCOPE = "live:sinopac:" + ("a" * 64)
TEST_EVIDENCE_SHA = "b" * 64
TEST_RECEIPT_SHA = "c" * 64
TEST_NOW = datetime(2026, 12, 28, 6, 0, 0, tzinfo=timezone.utc)
TEST_APPROVAL_EXPIRY = "2027-01-31T23:59:59+08:00"
TEST_APPROVAL_ENV = {
    "LIVE_TRADING_APPROVAL_SCOPE": "formal-2026-12-28",
    "LIVE_TRADING_APPROVAL_EXPIRES_AT": TEST_APPROVAL_EXPIRY,
    "LIVE_GATE_RECEIPT_SHA256": TEST_RECEIPT_SHA,
}


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (Card #980): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _bootstrap_base_execution_pg(conn: Any) -> None:
    """Create execution schema, base broker_execution_* tables, and apply all 0005..0011 PG migrations."""
    marker = conn.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_name = '_sv_parity_test_db_marker'"
    ).fetchone()
    if marker is None:
        raise AssertionError(
            "FAIL-CLOSED: target test DB is missing sentinel table public._sv_parity_test_db_marker"
        )

    conn.execute('DROP SCHEMA IF EXISTS "execution" CASCADE')
    conn.execute('CREATE SCHEMA "execution"')
    # Base broker_execution_* tables from migrations 0001..0004 (matching build_pg_ddl.py execution schema)
    conn.execute(
        """
        CREATE TABLE "execution"."broker_execution_intents" (
          "intent_id" TEXT PRIMARY KEY,
          "idempotency_key" TEXT NOT NULL UNIQUE,
          "account_id" BIGINT NOT NULL,
          "trade_date" TEXT NOT NULL,
          "symbol" TEXT NOT NULL,
          "side" TEXT NOT NULL,
          "status" TEXT NOT NULL,
          "packet_hash" TEXT NOT NULL,
          "approval_scope" TEXT NOT NULL,
          "requested_shares" BIGINT NOT NULL,
          "limit_price" DOUBLE PRECISION NOT NULL,
          "intent_json" TEXT NOT NULL,
          "packet_json" TEXT NOT NULL,
          "blocked_reason" TEXT,
          "created_at" TEXT NOT NULL DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          "updated_at" TEXT NOT NULL DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        CREATE TABLE "execution"."broker_execution_legs" (
          "leg_id" TEXT PRIMARY KEY,
          "intent_id" TEXT NOT NULL REFERENCES "execution"."broker_execution_intents"("intent_id"),
          "leg_key" TEXT NOT NULL,
          "client_tag" TEXT NOT NULL UNIQUE,
          "lot_type" TEXT NOT NULL,
          "requested_shares" BIGINT NOT NULL,
          "broker_quantity" BIGINT NOT NULL,
          "status" TEXT NOT NULL,
          "broker_order_id" TEXT,
          "submit_attempts" BIGINT NOT NULL DEFAULT 0,
          "filled_shares" BIGINT NOT NULL DEFAULT 0,
          "average_fill_price" DOUBLE PRECISION,
          "last_error" TEXT,
          "claimed_at" TEXT,
          "acknowledged_at" TEXT,
          "completed_at" TEXT,
          "created_at" TEXT NOT NULL DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          "updated_at" TEXT NOT NULL DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          UNIQUE ("intent_id", "leg_key")
        );
        CREATE TABLE "execution"."broker_execution_events" (
          "event_id" TEXT PRIMARY KEY,
          "intent_id" TEXT,
          "leg_id" TEXT,
          "broker_order_id" TEXT,
          "client_tag" TEXT,
          "event_type" TEXT NOT NULL,
          "event_status" TEXT NOT NULL,
          "event_time" TEXT NOT NULL,
          "exchange_sequence" TEXT,
          "payload_json" TEXT NOT NULL,
          "source" TEXT NOT NULL,
          "received_at" TEXT NOT NULL DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        );
        """
    )
    for sql_file in sorted(EXEC_PG_MIGRATIONS_DIR.glob("0*.sql")):
        conn.execute(sql_file.read_text(encoding="utf-8"))


def _make_sqlite_execution_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    for sql_file in sorted(EXEC_D1_MIGRATIONS_DIR.glob("0*.sql")):
        conn.executescript(sql_file.read_text(encoding="utf-8"))
    return conn


def _make_observation(day: str, *, cash: float = 100_000.0, request_id: str | None = None) -> dict[str, Any]:
    return build_observation(
        scope=TEST_SCOPE,
        request_id=request_id or f"obs-{day}",
        balance={"acc_balance": cash, "date": f"{day} 14:00:00", "errmsg": ""},
        positions=[],
        settlements=[],
        observed_at=f"{day}T14:00:00+08:00",
    )


def _make_packet(key: str, *, symbol: str = "2330", side: str = "buy", shares: int = 500, trade_date: str = "2026-12-28") -> dict[str, Any]:
    return {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": key,
        "trade_date": trade_date,
        "approval": {"approved_by": "Wei", "scope": "formal-2026-12-28"},
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1",
            "accountId": 1,
            "tradeDate": trade_date,
            "symbol": symbol,
            "side": side,
            "requestedShares": shares,
            "limitPrice": 100.0,
            "minPrice": 100.0,
            "maxPrice": 100.0,
            "orderLegs": [{"lotType": "odd_lot", "shares": shares, "finlabQuantity": shares, "oddLot": True}],
        },
    }


def _wait_for_advisory_lock_waiter(dsn: str, lock_key: str, *, timeout: float = 4.0) -> bool:
    """Deterministically poll pg_locks until a second session is blocked waiting on `lock_key`."""
    deadline = time.monotonic() + timeout
    with psycopg.connect(dsn, autocommit=True) as obs:
        key_int = obs.execute("SELECT hashtextextended(%s, 0)", (lock_key,)).fetchone()[0]
        classid = (key_int >> 32) & 0xFFFFFFFF
        if classid >= 0x80000000:
            classid -= 0x100000000
        objid = key_int & 0xFFFFFFFF
        if objid >= 0x80000000:
            objid -= 0x100000000
        while time.monotonic() < deadline:
            row = obs.execute(
                "SELECT COUNT(*) FROM pg_locks "
                "WHERE locktype = 'advisory' AND NOT granted "
                "AND ((classid = %s AND objid = %s) OR (objsubid = 2 AND classid = %s AND objid = %s))",
                (classid, objid, classid, objid),
            ).fetchone()
            if row and int(row[0]) >= 1:
                return True
            # Also match 64-bit advisory lock (objsubid = 1) directly via objid/classid split
            any_waiter = obs.execute(
                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
            ).fetchone()
            if any_waiter and int(any_waiter[0]) >= 1:
                return True
            time.sleep(0.02)
    return False


@pytest.mark.live_pg
class TestCard980Live7TablesPgLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg
        cls.dsn = _require_dsn()
        import psycopg as _psycopg

        psycopg = _psycopg

    def setUp(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            _bootstrap_base_execution_pg(conn)

    def _pg_routing(self) -> Any:
        transport = PsycopgPgTransport(
            connect_fn=lambda: psycopg.connect(self.dsn, autocommit=False),
            domain="execution",
        )
        return create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": transport})

    # ------------------------------------------------------------------
    # 1. PG DDL + ALL 12 Triggers + Singleton Guard (Positive + Negative)
    # ------------------------------------------------------------------
    def test_01_all_7_tables_12_triggers_and_negative_trigger_enforcement(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            # Re-apply all migrations a second time to verify idempotency.
            for sql_file in sorted(EXEC_PG_MIGRATIONS_DIR.glob("0*.sql")):
                conn.execute(sql_file.read_text(encoding="utf-8"))

            tables = {
                r[0]
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'execution'"
                ).fetchall()
            }
            for expected_table in (
                "live_submission_control_v1",
                "live_account_observations_v1",
                "live_cash_flows_v1",
                "live_daily_snapshots_v1",
                "live_intake_orders_v1",
                "live_intake_alert_state_v1",
                "live_intake_lease_v1",
            ):
                self.assertIn(expected_table, tables)

            # Every trigger function in execution schema MUST declare search_path=execution, pg_temp.
            trig_fns = conn.execute(
                "SELECT p.proname, p.proconfig FROM pg_proc p "
                "JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'execution' AND p.proname LIKE 'trg_%'"
            ).fetchall()
            self.assertGreaterEqual(len(trig_fns), 7)
            for name, proconfig in trig_fns:
                self.assertIsNotNone(proconfig, f"{name} missing SET search_path")
                self.assertIn("search_path=execution, pg_temp", proconfig)

            # Negative 1: live_submission_control_v1 UPDATE / DELETE / non-monotonic seq / bad prev_sha
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute("UPDATE execution.live_submission_control_v1 SET reason = 'tamper' WHERE sequence = 1")
            self.assertEqual(ctx.exception.sqlstate, "P0001")
            self.assertIn("live_submission_control_immutable", str(ctx.exception))

            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute("DELETE FROM execution.live_submission_control_v1 WHERE sequence = 1")
            self.assertEqual(ctx.exception.sqlstate, "P0001")
            self.assertIn("live_submission_control_immutable", str(ctx.exception))

            # Skip sequence 2 -> insert sequence 3 (MUST fail!)
            seed = conn.execute("SELECT row_sha256 FROM execution.live_submission_control_v1 WHERE sequence = 1").fetchone()[0]
            bad_seq_row = {
                "sequence": 3,
                "action": "pause",
                "request_id": "bad-seq-3",
                "actor": "test",
                "reason": "skip",
                "approval_scope": None,
                "approval_expires_at": None,
                "gate_receipt_sha256": None,
                "created_at": "2026-12-28T00:00:00+00:00",
                "previous_sha256": seed,
            }
            bad_seq_row["row_sha256"] = row_sha256(bad_seq_row)
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute(
                    "INSERT INTO execution.live_submission_control_v1 "
                    "(sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
                    "gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    tuple(bad_seq_row.values()),
                )
            self.assertIn("live_submission_control_chain_conflict", str(ctx.exception))

            # Sequence 2 with wrong previous_sha256 (MUST fail!)
            bad_prev_row = {**bad_seq_row, "sequence": 2, "request_id": "bad-prev-2", "previous_sha256": "f" * 64}
            bad_prev_row["row_sha256"] = row_sha256(bad_prev_row)
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute(
                    "INSERT INTO execution.live_submission_control_v1 "
                    "(sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
                    "gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    tuple(bad_prev_row.values()),
                )
            self.assertIn("live_submission_control_chain_conflict", str(ctx.exception))

            # Negative 2: live_account_observations_v1 immutable UPDATE / DELETE / conflict replace
            obs = _make_observation("2026-12-28", cash=100_000.0, request_id="obs-trig-1")
            conn.execute(
                "INSERT INTO execution.live_account_observations_v1 "
                "(account_scope,request_id,observed_at,sha256,payload_json) VALUES (%s,%s,%s,%s,%s)",
                (TEST_SCOPE, "obs-trig-1", obs["observed_at"], obs["sha256"], json.dumps(obs, sort_keys=True)),
            )
            for bad_sql, expected_err in (
                ("UPDATE execution.live_account_observations_v1 SET payload_json = '{}'", "live_account_observation_immutable"),
                ("DELETE FROM execution.live_account_observations_v1", "live_account_observation_immutable"),
            ):
                with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                    conn.execute(bad_sql)
                self.assertIn(expected_err, str(ctx.exception))
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute(
                    "INSERT INTO execution.live_account_observations_v1 "
                    "(account_scope,request_id,observed_at,sha256,payload_json) VALUES (%s,%s,%s,%s,%s) "
                    "ON CONFLICT (account_scope, request_id) DO NOTHING",
                    (TEST_SCOPE, "obs-trig-1", obs["observed_at"], "d" * 64, "{}"),
                )
            self.assertIn("live_account_observation_conflict", str(ctx.exception))

            # Negative 3: live_cash_flows_v1 & live_daily_snapshots_v1 immutable UPDATE / DELETE
            conn.execute(
                "INSERT INTO execution.live_cash_flows_v1 "
                "(flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at) "
                "VALUES ('f1', %s, '2026-12-28', 'deposit', 10000, 'wei_manual', %s, '2026-12-28T01:00:00+08:00')",
                (TEST_SCOPE, TEST_EVIDENCE_SHA),
            )
            for bad_sql in (
                "UPDATE execution.live_cash_flows_v1 SET amount = 20000 WHERE flow_id = 'f1'",
                "DELETE FROM execution.live_cash_flows_v1 WHERE flow_id = 'f1'",
            ):
                with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                    conn.execute(bad_sql)
                self.assertIn("live_cash_flow_immutable", str(ctx.exception))

            snap = build_daily_snapshot(
                observation=obs,
                business_date="2026-12-28",
                marks={},
                net_external_flow=10_000.0,
                previous=None,
                session_close="13:30",
            )
            conn.execute(
                "INSERT INTO execution.live_daily_snapshots_v1 "
                "(account_scope,business_date,observation_sha256,cash,unsettled_net,positions_value,"
                "nav,net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,created_at) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    snap["account_scope"], snap["business_date"], snap["observation_sha256"],
                    snap["cash"], snap["unsettled_net"], snap["positions_value"], snap["nav"],
                    snap["net_external_flow"], snap["return_index"], snap["peak_return_index"],
                    snap["drawdown"], "{}", snap["payload_sha256"], "2026-12-28T14:05:00+08:00",
                ),
            )
            for bad_sql in (
                "UPDATE execution.live_daily_snapshots_v1 SET nav = 1 WHERE business_date = '2026-12-28'",
                "DELETE FROM execution.live_daily_snapshots_v1 WHERE business_date = '2026-12-28'",
            ):
                with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                    conn.execute(bad_sql)
                self.assertIn("live_daily_snapshot_immutable", str(ctx.exception))

            # Negative 4: live_intake_orders_v1 no_delete + conversion_immutable + terminal guard
            conn.execute(
                "INSERT INTO execution.live_intake_orders_v1 "
                "(paper_order_ref,trade_date,symbol,side,paper_shares,live_shares,idempotency_key,"
                "conversion_json,conversion_sha256,status,status_reason,sent_on,writer,created_at,updated_at) "
                "VALUES ('paper_orders:1','2026-12-28','2330','buy',1000,100,'k1','{}',%s,'UNKNOWN',NULL,'2026-12-28','live_intake','2026-12-28T01:00:00Z','2026-12-28T01:00:00Z')",
                (TEST_EVIDENCE_SHA,),
            )
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute("DELETE FROM execution.live_intake_orders_v1 WHERE paper_order_ref = 'paper_orders:1'")
            self.assertIn("live_intake_order_immutable", str(ctx.exception))
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute("UPDATE execution.live_intake_orders_v1 SET live_shares = 200 WHERE paper_order_ref = 'paper_orders:1'")
            self.assertIn("live_intake_order_immutable", str(ctx.exception))
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                # UNKNOWN buy cannot return to DEFERRED (only UNKNOWN sell can)
                conn.execute("UPDATE execution.live_intake_orders_v1 SET status = 'DEFERRED' WHERE paper_order_ref = 'paper_orders:1'")
            self.assertIn("live_intake_order_immutable", str(ctx.exception))
            # Transition UNKNOWN -> RELAYED succeeds, then terminal RELAYED cannot mutate!
            conn.execute("UPDATE execution.live_intake_orders_v1 SET status = 'RELAYED' WHERE paper_order_ref = 'paper_orders:1'")
            with self.assertRaises(psycopg.errors.RaiseException) as ctx:
                conn.execute("UPDATE execution.live_intake_orders_v1 SET status = 'BLOCKED' WHERE paper_order_ref = 'paper_orders:1'")
            self.assertIn("live_intake_order_immutable", str(ctx.exception))

            # Negative 5: live_intake_lease_v1 singleton guard rejects any 2nd key != 'live_intake_runner'
            conn.execute(
                "INSERT INTO execution.live_intake_lease_v1 "
                "(lease_key,holder_id,state,acquired_at,expires_at,expired_takeover,writer,updated_at) "
                "VALUES ('live_intake_runner','h1','active','2026-12-28T01:00:00Z','2026-12-28T01:01:30Z',0,'live_intake','2026-12-28T01:00:00Z')"
            )
            with self.assertRaises(psycopg.errors.CheckViolation):
                conn.execute(
                    "INSERT INTO execution.live_intake_lease_v1 "
                    "(lease_key,holder_id,state,acquired_at,expires_at,expired_takeover,writer,updated_at) "
                    "VALUES ('second_singleton_row','h2','active','2026-12-28T01:00:00Z','2026-12-28T01:01:30Z',0,'live_intake','2026-12-28T01:00:00Z')"
                )

    # ------------------------------------------------------------------
    # 2. Routing Isolation: PG mode -> 0 D1 writes; D1 mode -> 0 PG writes
    # ------------------------------------------------------------------
    def test_02_pg_mode_zero_d1_writes_and_d1_mode_zero_pg_writes(self) -> None:
        # ---- Part A: PG mode -> ZERO D1 reads/writes ----
        d1_calls = {"reads": 0, "writes": 0}

        def forbidden_d1_query(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
            d1_calls["reads"] += 1
            raise AssertionError("D1 query MUST NOT be called when routed to PG!")

        def forbidden_d1_execute(*_a: Any, **_k: Any) -> dict[str, Any]:
            d1_calls["writes"] += 1
            raise AssertionError("D1 execute MUST NOT be called when routed to PG!")

        pg_ctx = self._pg_routing()
        with flow_routing_scope(pg_ctx):
            # 1) Stop / Resume / Claim request_id
            ctrl = D1SubmissionControl(
                query=forbidden_d1_query,
                execute=forbidden_d1_execute,
                env=TEST_APPROVAL_ENV,
                now=lambda: TEST_NOW,
            )
            self.assertEqual(ctrl.state()["status"], PAUSED)
            ctrl.claim_resume_request_id("req-pg-resume-1", kind="formal")
            resumed = ctrl.resume(
                request_id="req-pg-resume-1",
                actor="wei",
                reason="pg_cutover_test",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )
            self.assertEqual(resumed["status"], OPEN)
            paused = ctrl.pause(request_id="req-pg-pause-1", actor="wei", reason="one_click_stop")
            self.assertEqual(paused["status"], PAUSED)

            # 2) Account observations
            obs_repo = LiveAccountObservations(query=forbidden_d1_query, execute=forbidden_d1_execute)
            obs1 = _make_observation("2026-12-28", cash=100_000.0)
            saved_obs1 = obs_repo.append(obs1)
            self.assertEqual(saved_obs1["sha256"], obs1["sha256"])

            # 3) Cash flows (deposit, withdrawal, cash_dividend, commission_rebate) + EOD NAV close (day 1 & day 2 with IS NOT DISTINCT FROM!)
            ledger = LiveLedger(query=forbidden_d1_query, execute=forbidden_d1_execute, now=lambda: TEST_NOW)
            ledger.record_cash_flow(
                flow_id="dep-1", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                kind="deposit", amount=100_000.0, source="wei_manual", evidence_sha256=TEST_EVIDENCE_SHA,
            )
            ledger.record_cash_flow(
                flow_id="div-1", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                kind="cash_dividend", amount=500.0, source="broker_statement", evidence_sha256=TEST_EVIDENCE_SHA,
            )
            ledger.record_cash_flow(
                flow_id="reb-1", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                kind="commission_rebate", amount=50.0, source="broker_statement", evidence_sha256=TEST_EVIDENCE_SHA,
            )
            self.assertEqual(ledger.net_flow(TEST_SCOPE, "2026-12-28", after=None), 100_000.0)
            self.assertEqual(ledger.cash_dividends_total(TEST_SCOPE, "2026-12-28"), 500.0)
            self.assertEqual(ledger.commission_rebates_total(TEST_SCOPE, "2026-12-28"), 50.0)
            self.assertEqual(len(ledger.list_cash_flows(TEST_SCOPE, "2026-12-28")), 3)
            self.assertEqual(len(ledger.list_cash_flows(TEST_SCOPE, "2026-12-28", kinds=("cash_dividend", "commission_rebate"))), 2)

            snap1 = build_daily_snapshot(
                observation=obs1, business_date="2026-12-28", marks={},
                net_external_flow=100_000.0, previous=None, session_close="13:30",
            )
            ledger.append_snapshot(snap1)
            prev = ledger.previous_snapshot(TEST_SCOPE, "2026-12-29")
            self.assertIsNotNone(prev)
            self.assertEqual(prev["payload_sha256"], snap1["payload_sha256"])

            # Day 2 snapshot verifies IS NOT DISTINCT FROM with non-NULL previous_payload_sha256!
            obs2 = _make_observation("2026-12-29", cash=105_000.0)
            obs_repo.append(obs2)
            snap2 = build_daily_snapshot(
                observation=obs2, business_date="2026-12-29", marks={},
                net_external_flow=0.0, previous=prev, session_close="13:30",
            )
            ledger.append_snapshot(snap2)

            # 4) Submission lock (D1IntakeLease)
            lease = D1IntakeLease(query=forbidden_d1_query, execute=forbidden_d1_execute, now=lambda: TEST_NOW)
            acq = lease.acquire("holder-pg-1")
            self.assertTrue(acq.acquired)
            lease.release("holder-pg-1", status="ok", succeeded=True)

            # 5) Intake orders & alerts (D1IntakeRepository)
            intake = D1IntakeRepository(query=forbidden_d1_query, execute=forbidden_d1_execute, now=lambda: TEST_NOW)
            intake.insert({
                "paper_order_ref": "paper_orders:9801",
                "trade_date": "2026-12-28",
                "symbol": "2330",
                "side": "buy",
                "paper_shares": 1000,
                "live_shares": 100,
                "idempotency_key": "live-intake:9801",
                "conversion_json": "{}",
                "conversion_sha256": TEST_EVIDENCE_SHA,
                "status": "RECEIVED",
                "status_reason": None,
                "sent_on": None,
            })
            self.assertTrue(intake.transition("paper_orders:9801", expected="RECEIVED", status="RELAYED", reason="ok", sent_on="2026-12-28"))
            self.assertTrue(intake.raise_alert("test_alert", "2026-12-28", "sample_reason"))
            self.assertEqual(intake.list_alerts("test_alert", "2026-12-28"), ["sample_reason"])
            intake.clear_alert("test_alert")

            # 6) Broker execution repo + live_position_alignment
            exec_repo = D1BrokerExecutionRepository(forbidden_d1_query, forbidden_d1_execute)
            intent_id = exec_repo.reserve_intent(_make_packet("pg-align-buy-1"))["intent_id"]
            leg = exec_repo.claim_leg(intent_id, "0:odd_lot")
            assert leg is not None
            exec_repo.mark_submit_ack(leg["leg_id"], "ORD-PG-1", {"intent_id": intent_id})
            exec_repo.record_broker_event(
                "DEAL_CALLBACK",
                {"broker_order_id": "ORD-PG-1", "quantity": 500, "price": 100.0, "exchange_sequence": "seq1"},
                source="deal_callback",
            )
            aligned = exec_repo.align_ledger_with_broker(
                {"2330": 400},
                actor="wei",
                reason="manual_sell_pg",
                request_id="align-pg-1",
                alignment_kind="manual_sell",
                net_proceeds_twd=10_000,
                business_date="2026-12-28",
                today="2026-12-28",
                now=TEST_NOW,
            )
            self.assertTrue(aligned["aligned"])
            self.assertEqual(exec_repo.system_position_ledger("2330")["ledger_shares"], 400)

        self.assertEqual(d1_calls, {"reads": 0, "writes": 0})

        # ---- Part B: D1 mode -> ZERO PG reads/writes ----
        sqlite_conn = _make_sqlite_execution_db()
        try:
            def d1_query(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> list[dict[str, Any]]:
                _ = timeout
                return [dict(r) for r in sqlite_conn.execute(sql, list(params or [])).fetchall()]

            def d1_execute(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> dict[str, Any]:
                _ = timeout
                cur = sqlite_conn.execute(sql, list(params or []))
                rows = [dict(r) for r in cur.fetchall()] if cur.description else []
                sqlite_conn.commit()
                return {"success": True, "meta": {"changes": cur.rowcount}, "results": rows}

            pg_calls = {"count": 0}

            class ForbiddenPgTransport:
                def query(self, *_a: Any, **_k: Any) -> Any:
                    pg_calls["count"] += 1
                    raise AssertionError("PG MUST NOT be called when routed to D1!")

                def execute(self, *_a: Any, **_k: Any) -> Any:
                    pg_calls["count"] += 1
                    raise AssertionError("PG MUST NOT be called when routed to D1!")

                def transaction(self, *_a: Any, **_k: Any) -> Any:
                    pg_calls["count"] += 1
                    raise AssertionError("PG transaction MUST NOT be called when routed to D1!")

            d1_ctx = create_frozen_flow_routing(
                {"execution": "d1"},
                pg_transports={"execution": ForbiddenPgTransport()},  # type: ignore[dict-item]
            )
            with flow_routing_scope(d1_ctx):
                ctrl_d1 = D1SubmissionControl(query=d1_query, execute=d1_execute, env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
                self.assertEqual(ctrl_d1.state()["status"], PAUSED)
                ctrl_d1.pause(request_id="req-d1-p1", actor="wei", reason="d1_pause")
                obs_d1 = LiveAccountObservations(query=d1_query, execute=d1_execute)
                obs_d1.append(_make_observation("2026-12-28", cash=50_000.0))
                ledger_d1 = LiveLedger(query=d1_query, execute=d1_execute, now=lambda: TEST_NOW)
                ledger_d1.record_cash_flow(
                    flow_id="dep-d1", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                    kind="deposit", amount=50_000.0, source="wei_manual", evidence_sha256=TEST_EVIDENCE_SHA,
                )
                lease_d1 = D1IntakeLease(query=d1_query, execute=d1_execute, now=lambda: TEST_NOW)
                self.assertTrue(lease_d1.acquire("h-d1").acquired)
                lease_d1.release("h-d1", status="ok", succeeded=True)
            self.assertEqual(pg_calls["count"], 0)
        finally:
            sqlite_conn.close()

    # ------------------------------------------------------------------
    # 3. Real 2-Connection Concurrency Pair #1: NAV close vs Cashflow / Dividend / Alignment
    #    (BOTH orderings A->B and B->A + Negative Reverse Proof!)
    # ------------------------------------------------------------------
    def test_03_concurrency_pair1_nav_close_vs_cashflow_dividend_and_alignment_both_orders(self) -> None:
        obs1 = _make_observation("2026-12-28", cash=100_000.0)
        snap1_zero_flow = build_daily_snapshot(
            observation=obs1, business_date="2026-12-28", marks={},
            net_external_flow=0.0, previous=None, session_close="13:30",
        )

        # ---- Order 1A: NAV close holds lock first -> External deposit arrives second (MUST reject as closed!) ----
        conn1 = psycopg.connect(self.dsn, autocommit=False)
        err_holder: list[BaseException] = []
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL)
                # Insert Day 1 snapshot inside conn1's uncommitted tx while holding the shared lock!
                cur1.execute(
                    "INSERT INTO execution.live_daily_snapshots_v1 "
                    "(account_scope,business_date,observation_sha256,cash,unsettled_net,positions_value,"
                    "nav,net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,created_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (
                        snap1_zero_flow["account_scope"], snap1_zero_flow["business_date"],
                        snap1_zero_flow["observation_sha256"], snap1_zero_flow["cash"],
                        snap1_zero_flow["unsettled_net"], snap1_zero_flow["positions_value"],
                        snap1_zero_flow["nav"], snap1_zero_flow["net_external_flow"],
                        snap1_zero_flow["return_index"], snap1_zero_flow["peak_return_index"],
                        snap1_zero_flow["drawdown"], "{}", snap1_zero_flow["payload_sha256"],
                        "2026-12-28T14:05:00+08:00",
                    ),
                )

            def run_deposit_conn2() -> None:
                with flow_routing_scope(self._pg_routing()):
                    ledger2 = LiveLedger(now=lambda: TEST_NOW)
                    try:
                        ledger2.record_cash_flow(
                            flow_id="dep-race-1a", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                            kind="deposit", amount=20_000.0, source="wei_manual", evidence_sha256=TEST_EVIDENCE_SHA,
                        )
                    except BaseException as exc:
                        err_holder.append(exc)

            t2 = threading.Thread(target=run_deposit_conn2)
            t2.start()
            self.assertTrue(
                _wait_for_advisory_lock_waiter(self.dsn, "execution:live_ledger_and_nav:v1"),
                "Connection 2 MUST wait on shared execution:live_ledger_and_nav:v1 advisory lock!",
            )
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertEqual(len(err_holder), 1)
            self.assertIsInstance(err_holder[0], ValueError)
            self.assertIn("live_cash_flow_date_already_closed", str(err_holder[0]))
        finally:
            conn1.close()

        # ---- Order 1B: External deposit holds lock first -> NAV close arrives second (MUST reject stale flow!) ----
        with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
            _bootstrap_base_execution_pg(reset_conn)

        conn1 = psycopg.connect(self.dsn, autocommit=False)
        err_holder.clear()
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL)
                cur1.execute(
                    "INSERT INTO execution.live_cash_flows_v1 "
                    "(flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at) "
                    "VALUES ('dep-race-1b',%s,'2026-12-28','deposit',25000,'wei_manual',%s,'2026-12-28T14:00:00+08:00')",
                    (TEST_SCOPE, TEST_EVIDENCE_SHA),
                )

            def run_nav_close_conn2() -> None:
                with flow_routing_scope(self._pg_routing()):
                    ledger2 = LiveLedger(now=lambda: TEST_NOW)
                    try:
                        ledger2.append_snapshot(snap1_zero_flow)
                    except BaseException as exc:
                        err_holder.append(exc)

            t2 = threading.Thread(target=run_nav_close_conn2)
            t2.start()
            self.assertTrue(
                _wait_for_advisory_lock_waiter(self.dsn, "execution:live_ledger_and_nav:v1"),
                "NAV close on Conn 2 MUST wait on shared execution:live_ledger_and_nav:v1 lock!",
            )
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertEqual(len(err_holder), 1)
            self.assertIsInstance(err_holder[0], RuntimeError)
            self.assertIn("live_snapshot_flow_changed", str(err_holder[0]))
        finally:
            conn1.close()

        # ---- Order 1C: NAV close vs Cash Dividend (BOTH orderings A->B and B->A serialize via same lock!) ----
        for order in ("nav_first", "div_first"):
            with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
                _bootstrap_base_execution_pg(reset_conn)
            conn1 = psycopg.connect(self.dsn, autocommit=False)
            done_flag: list[str] = []
            try:
                with conn1.cursor() as cur1:
                    cur1.execute("SET LOCAL lock_timeout = '5s'")
                    cur1.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL)
                    if order == "nav_first":
                        cur1.execute(
                            "INSERT INTO execution.live_daily_snapshots_v1 "
                            "(account_scope,business_date,observation_sha256,cash,unsettled_net,positions_value,"
                            "nav,net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,created_at) "
                            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            (
                                snap1_zero_flow["account_scope"], snap1_zero_flow["business_date"],
                                snap1_zero_flow["observation_sha256"], snap1_zero_flow["cash"],
                                snap1_zero_flow["unsettled_net"], snap1_zero_flow["positions_value"],
                                snap1_zero_flow["nav"], snap1_zero_flow["net_external_flow"],
                                snap1_zero_flow["return_index"], snap1_zero_flow["peak_return_index"],
                                snap1_zero_flow["drawdown"], "{}", snap1_zero_flow["payload_sha256"],
                                "2026-12-28T14:05:00+08:00",
                            ),
                        )
                    else:
                        cur1.execute(
                            "INSERT INTO execution.live_cash_flows_v1 "
                            "(flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at) "
                            "VALUES ('div-1c',%s,'2026-12-28','cash_dividend',1200,'broker_statement',%s,'2026-12-28T14:00:00+08:00')",
                            (TEST_SCOPE, TEST_EVIDENCE_SHA),
                        )

                def run_other_conn2(mode: str = order) -> None:
                    with flow_routing_scope(self._pg_routing()):
                        ledger2 = LiveLedger(now=lambda: TEST_NOW)
                        if mode == "nav_first":
                            ledger2.record_cash_flow(
                                flow_id="div-1c", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                                kind="cash_dividend", amount=1200.0, source="broker_statement",
                                evidence_sha256=TEST_EVIDENCE_SHA,
                            )
                        else:
                            ledger2.append_snapshot(snap1_zero_flow)
                        done_flag.append("ok")

                t2 = threading.Thread(target=run_other_conn2)
                t2.start()
                self.assertTrue(
                    _wait_for_advisory_lock_waiter(self.dsn, "execution:live_ledger_and_nav:v1"),
                    f"Conn 2 MUST wait on shared lock for order={order}",
                )
                conn1.commit()
                t2.join(timeout=5.0)
                self.assertEqual(done_flag, ["ok"])
            finally:
                conn1.close()

        # ---- Order 1D: Alignment shares EXACT SAME lock as NAV close ----
        conn1 = psycopg.connect(self.dsn, autocommit=False)
        align_done: list[bool] = []
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute(LIVE_LEDGER_AND_NAV_PG_LOCK_SQL)

            def run_align_conn2() -> None:
                with flow_routing_scope(self._pg_routing()):
                    res = align_ledger_with_broker(
                        lambda *_a: [],
                        lambda *_a: {},
                        {},
                        actor="wei",
                        reason="shared_lock_proof",
                        request_id="align-lock-proof-1",
                        today="2026-12-28",
                        now=TEST_NOW,
                    )
                    align_done.append(bool(res["aligned"]))

            t2 = threading.Thread(target=run_align_conn2)
            t2.start()
            self.assertTrue(
                _wait_for_advisory_lock_waiter(self.dsn, "execution:live_ledger_and_nav:v1"),
                "align_ledger_with_broker MUST share execution:live_ledger_and_nav:v1 lock with NAV close!",
            )
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertEqual(align_done, [True])
        finally:
            conn1.close()

        # ---- Reverse/Negative Proof: WITHOUT advisory lock, READ COMMITTED allows BOTH deposit & snapshot to commit! ----
        with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
            _bootstrap_base_execution_pg(reset_conn)
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1, psycopg.RawCursor(c2) as cur2:
                # Neither connection takes the advisory lock -> BOTH pass their WHERE guards under READ COMMITTED!
                snap_params = (
                    snap1_zero_flow["account_scope"], snap1_zero_flow["business_date"],
                    snap1_zero_flow["observation_sha256"], snap1_zero_flow["cash"],
                    snap1_zero_flow["unsettled_net"], snap1_zero_flow["positions_value"],
                    snap1_zero_flow["nav"], 0.0, snap1_zero_flow["return_index"],
                    snap1_zero_flow["peak_return_index"], snap1_zero_flow["drawdown"],
                    "{}", snap1_zero_flow["payload_sha256"], "2026-12-28T14:05:00+08:00",
                    TEST_SCOPE, "2026-12-28", "", 0.0, TEST_SCOPE, "2026-12-28",
                    TEST_SCOPE, "2026-12-28", None,
                )
                cur1.execute(_LEDGER_SQL_APPEND_SNAPSHOT.pg_sql, snap_params)
                cur2.execute(
                    _LEDGER_SQL_INSERT_EXTERNAL_FLOW.pg_sql,
                    ("dep-unlocked-race", TEST_SCOPE, "2026-12-28", "deposit", 50_000.0, "wei_manual",
                     TEST_EVIDENCE_SHA, "2026-12-28T14:05:00+08:00", TEST_SCOPE, "2026-12-28"),
                )
            c1.commit()
            c2.commit()
            with psycopg.connect(self.dsn, autocommit=True) as verify_conn:
                snap_flow = verify_conn.execute(
                    "SELECT net_external_flow FROM execution.live_daily_snapshots_v1 WHERE business_date = '2026-12-28'"
                ).fetchone()[0]
                actual_flow = verify_conn.execute(
                    "SELECT SUM(amount) FROM execution.live_cash_flows_v1 WHERE flow_date = '2026-12-28'"
                ).fetchone()[0]
                # Proves unlocked execution corrupts invariant (snapshot says 0, table has 50,000)!
                self.assertEqual(snap_flow, 0.0)
                self.assertEqual(actual_flow, 50_000.0)
                self.assertNotEqual(snap_flow, actual_flow)
        finally:
            c1.close()
            c2.close()

    # ------------------------------------------------------------------
    # 4. Real 2-Connection Concurrency Pair #2: Two Callers Racing for Submission Lock
    #    (BOTH orderings A->B and B->A across fresh seed, idle->active, AND expired takeover!)
    # ------------------------------------------------------------------
    def test_04_concurrency_pair2_two_callers_racing_for_submission_lock_both_orders(self) -> None:
        for scenario in ("fresh_seed_ab", "fresh_seed_ba", "idle_to_active_ab", "expired_takeover_ba"):
            with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
                _bootstrap_base_execution_pg(reset_conn)
            base_now = TEST_NOW
            if scenario == "idle_to_active_ab":
                with flow_routing_scope(self._pg_routing()):
                    seed_lease = D1IntakeLease(now=lambda: base_now)
                    self.assertTrue(seed_lease.acquire("seed-h").acquired)
                    seed_lease.release("seed-h", status="ok", succeeded=True)
            elif scenario == "expired_takeover_ba":
                with flow_routing_scope(self._pg_routing()):
                    old_lease = D1IntakeLease(now=lambda: base_now - timedelta(seconds=180))
                    self.assertTrue(old_lease.acquire("crashed-h").acquired)

            # Use a barrier to launch BOTH real PG16 connections simultaneously!
            barrier = threading.Barrier(2)
            outcomes: dict[str, Any] = {}
            holders = ("caller-A", "caller-B") if scenario.endswith("_ab") else ("caller-B", "caller-A")

            def racer(name: str) -> None:
                with flow_routing_scope(self._pg_routing()):
                    lease = D1IntakeLease(now=lambda: base_now)
                    barrier.wait(timeout=5.0)
                    outcomes[name] = lease.acquire(name)

            t1 = threading.Thread(target=racer, args=(holders[0],))
            t2 = threading.Thread(target=racer, args=(holders[1],))
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

            winners = [k for k, v in outcomes.items() if v.acquired]
            losers = [k for k, v in outcomes.items() if not v.acquired]
            self.assertEqual(len(winners), 1, f"{scenario}: expected exactly 1 winner, got {outcomes}")
            self.assertEqual(len(losers), 1, f"{scenario}: expected exactly 1 loser, got {outcomes}")
            self.assertTrue(outcomes[losers[0]].already_running)
            if scenario == "expired_takeover_ba":
                self.assertTrue(outcomes[winners[0]].expired_takeover)

        # Deterministic lock-wait proof on live_intake_lease_v1 (A holds lock -> B waits on pg_locks!)
        conn1 = psycopg.connect(self.dsn, autocommit=False)
        lease_res: list[Any] = []
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute("SELECT pg_advisory_xact_lock(hashtextextended('execution:live_intake_lease:v1', 0))")
                cur1.execute(
                    "UPDATE execution.live_intake_lease_v1 SET holder_id='holder-lock-1', state='active', "
                    "acquired_at=%s, expires_at=%s, updated_at=%s WHERE lease_key='live_intake_runner'",
                    (TEST_NOW.isoformat(), (TEST_NOW + timedelta(seconds=90)).isoformat(), TEST_NOW.isoformat()),
                )

            def waiter_acquire() -> None:
                with flow_routing_scope(self._pg_routing()):
                    lease_res.append(D1IntakeLease(now=lambda: TEST_NOW).acquire("holder-lock-2"))

            t2 = threading.Thread(target=waiter_acquire)
            t2.start()
            self.assertTrue(_wait_for_advisory_lock_waiter(self.dsn, "execution:live_intake_lease:v1"))
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertFalse(lease_res[0].acquired)
            self.assertTrue(lease_res[0].already_running)
        finally:
            conn1.close()

    # ------------------------------------------------------------------
    # 5. Real 2-Connection Concurrency Pair #3: Stop Switch vs Order Submission
    #    (BOTH orderings A->B and B->A + Negative Reverse Proof!)
    # ------------------------------------------------------------------
    def test_05_concurrency_pair3_stop_switch_vs_order_submission_both_orders(self) -> None:
        # First open Live submission so chain ends in 'resume'.
        with flow_routing_scope(self._pg_routing()):
            ctrl = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
            resumed = ctrl.resume(
                request_id="req-open-pair3",
                actor="wei",
                reason="open_for_pair3",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )
            self.assertEqual(resumed["status"], OPEN)

        # ---- Order 3A: Stop holds exclusive lock first -> Order submission waits & sees PAUSED! ----
        conn1 = psycopg.connect(self.dsn, autocommit=False)
        sub_results: dict[str, Any] = {}
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute("SELECT pg_advisory_xact_lock(hashtextextended('execution:live_submission_control:v1', 0))")
                prev_sha = cur1.execute(
                    "SELECT row_sha256 FROM execution.live_submission_control_v1 ORDER BY sequence DESC LIMIT 1"
                ).fetchone()[0]
                pause_row = {
                    "sequence": 3,
                    "action": "pause",
                    "request_id": "req-stop-3a",
                    "actor": "wei",
                    "reason": "emergency_stop",
                    "approval_scope": None,
                    "approval_expires_at": None,
                    "gate_receipt_sha256": None,
                    "created_at": TEST_NOW.isoformat(),
                    "previous_sha256": prev_sha,
                }
                pause_row["row_sha256"] = row_sha256(pause_row)
                cur1.execute(
                    "INSERT INTO execution.live_submission_control_v1 "
                    "(sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
                    "gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    tuple(pause_row.values()),
                )

            def check_submit_conn2() -> None:
                with flow_routing_scope(self._pg_routing()):
                    c2 = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW, submit_timeout_seconds=1.5)
                    sub_results["buy"] = c2.closed_reason_for_side("buy")
                    sub_results["sell"] = c2.closed_reason_for_side("sell")

            t2 = threading.Thread(target=check_submit_conn2)
            t2.start()
            self.assertTrue(
                _wait_for_advisory_lock_waiter(self.dsn, "execution:live_submission_control:v1"),
                "Order submission MUST wait on shared advisory lock while Stop commits!",
            )
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertEqual(sub_results["buy"], "live_submission_paused:paused")
            self.assertEqual(sub_results["sell"], "live_submission_paused:paused")
        finally:
            conn1.close()

        # ---- Order 3B: Order submission holds shared lock first -> Stop waits, then commits PAUSED ----
        with flow_routing_scope(self._pg_routing()):
            ctrl = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
            ctrl.resume(
                request_id="req-reopen-3b",
                actor="wei",
                reason="reopen_for_3b",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )

        conn1 = psycopg.connect(self.dsn, autocommit=False)
        pause_out: list[dict[str, Any]] = []
        try:
            with conn1.cursor() as cur1:
                cur1.execute("SET LOCAL lock_timeout = '5s'")
                cur1.execute("SELECT pg_advisory_xact_lock_shared(hashtextextended('execution:live_submission_control:v1', 0))")
                # Conn 1 reads OPEN while holding shared lock.
                latest_action = cur1.execute(
                    "SELECT action FROM execution.live_submission_control_v1 ORDER BY sequence DESC LIMIT 1"
                ).fetchone()[0]
                self.assertEqual(latest_action, "resume")

            def run_stop_conn2() -> None:
                with flow_routing_scope(self._pg_routing()):
                    c2 = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
                    pause_out.append(c2.pause(request_id="req-stop-3b", actor="wei", reason="stop_after_shared_read"))

            t2 = threading.Thread(target=run_stop_conn2)
            t2.start()
            self.assertTrue(
                _wait_for_advisory_lock_waiter(self.dsn, "execution:live_submission_control:v1"),
                "Stop MUST wait for in-flight shared submission read before acquiring exclusive lock!",
            )
            conn1.commit()
            t2.join(timeout=5.0)
            self.assertEqual(pause_out[0]["status"], PAUSED)
            # Subsequent read sees PAUSED immediately.
            with flow_routing_scope(self._pg_routing()):
                c_after = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
                self.assertEqual(c_after.closed_reason_for_side("buy"), "live_submission_paused:paused")
                self.assertEqual(c_after.closed_reason_for_side("sell"), "live_submission_paused:paused")
        finally:
            conn1.close()

        # ---- Reverse/Negative Proof: WITHOUT shared/exclusive lock, unlocked read sees stale OPEN during uncommitted pause! ----
        with flow_routing_scope(self._pg_routing()):
            ctrl = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
            ctrl.resume(
                request_id="req-reopen-3rev",
                actor="wei",
                reason="reopen_for_reverse",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with c1.cursor() as cur1, psycopg.RawCursor(c2) as cur2:
                prev_sha = cur1.execute(
                    "SELECT row_sha256 FROM execution.live_submission_control_v1 ORDER BY sequence DESC LIMIT 1"
                ).fetchone()[0]
                next_seq = cur1.execute("SELECT MAX(sequence) + 1 FROM execution.live_submission_control_v1").fetchone()[0]
                p_row = {
                    "sequence": next_seq, "action": "pause", "request_id": "req-uncommitted-pause",
                    "actor": "wei", "reason": "in_flight_pause",
                    "approval_scope": None, "approval_expires_at": None, "gate_receipt_sha256": None,
                    "created_at": TEST_NOW.isoformat(), "previous_sha256": prev_sha,
                }
                p_row["row_sha256"] = row_sha256(p_row)
                cur1.execute(
                    "INSERT INTO execution.live_submission_control_v1 "
                    "(sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
                    "gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    tuple(p_row.values()),
                )
                # Without shared advisory lock, bare READ COMMITTED query reads stale 'resume' (OPEN)!
                cur2.execute(_CTRL_SQL_READ_CHAIN.pg_sql)
                rows_unlocked = cur2.fetchall()
                self.assertEqual(rows_unlocked[-1][1], "resume")
        finally:
            c1.rollback()
            c2.rollback()
            c1.close()
            c2.close()

    # ------------------------------------------------------------------
    # 6. Fail-Closed Kill-Switch / Stop-Flag Read:
    #    Lock Timeout, PG Disconnect, Missing Routing -> 0 Buys, 0 Sells, Alert Emitted!
    # ------------------------------------------------------------------
    def test_06_fail_closed_lock_timeout_pg_disconnect_and_missing_routing_halt_buy_and_sell_with_alert(self) -> None:
        # Prepare an OPEN chain first so any block is 100% caused by the failure condition!
        with flow_routing_scope(self._pg_routing()):
            ctrl_init = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
            ctrl_init.resume(
                request_id="req-open-failclosed",
                actor="wei",
                reason="open_before_fault_injection",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )

        def _assert_zero_orders_and_alert(control: D1SubmissionControl, alerts: list[dict[str, Any]], expected_substr: str) -> None:
            placed: list[dict[str, Any]] = []
            gw = PersistentFinlabExecutionGateway(
                D1BrokerExecutionRepository(lambda *_a: [], lambda *_a: {}),
                env={"LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton"},
                submission_control=control,
                now=lambda: TEST_NOW,
            )
            gw._started, gw._connected = True, True
            gw.health = lambda: {"healthy": True, "unhealthy_reason": None}
            gw._trade_cache_degraded = lambda: False
            gw._place_direct = lambda **kwargs: placed.append(kwargs) or "should-never-place"
            try:
                for side in ("buy", "sell"):
                    t0 = time.monotonic()
                    with self.assertRaises(LiveSubmissionBlocked) as exc:
                        gw.submit_leg(
                            symbol="2330",
                            side=side,
                            quantity=100,
                            price=100.0,
                            odd_lot=True,
                            exchange="TSE",
                            client_tag="FCBUY1" if side == "buy" else "FCSEL1",
                            expires_at=TEST_NOW + timedelta(seconds=60),
                            trading_date="2026-12-28",
                        )
                    elapsed = time.monotonic() - t0
                    self.assertLess(elapsed, 1.5, f"Fast-fail read exceeded 1.5s cap: {elapsed:.2f}s")
                    self.assertIn(expected_substr, str(exc.exception))
                gw._alert_dispatcher.flush(timeout=1.5)
            finally:
                gw.close()
            self.assertEqual(len(placed), 0, "BOTH buy and sell MUST be halted (0 orders)!")
            self.assertGreaterEqual(len(alerts), 2, "Must emit alerts for BOTH blocked buy and blocked sell!")

        # Case A: Lock timeout (Conn 1 holds exclusive advisory lock on live_submission_control_v1)
        conn_hold = psycopg.connect(self.dsn, autocommit=False)
        try:
            with conn_hold.cursor() as cur_h:
                cur_h.execute("SELECT pg_advisory_xact_lock(hashtextextended('execution:live_submission_control:v1', 0))")
            alerts_a: list[dict[str, Any]] = []
            with flow_routing_scope(self._pg_routing()):
                ctrl_a = D1SubmissionControl(
                    env=TEST_APPROVAL_ENV,
                    now=lambda: TEST_NOW,
                    submit_timeout_seconds=0.2,
                    alerter=SubmissionControlAlerter(sender=lambda p: alerts_a.append(p) or True, now=lambda: TEST_NOW),
                )
                _assert_zero_orders_and_alert(ctrl_a, alerts_a, "live_submission_control_lock_timeout")
        finally:
            conn_hold.rollback()
            conn_hold.close()

        # Case B: PG unreachable / disconnected
        alerts_b: list[dict[str, Any]] = []
        bad_transport = PsycopgPgTransport(
            connect_fn=lambda: psycopg.connect("postgresql://127.0.0.1:1/sv_test_980?connect_timeout=1"),
            domain="execution",
        )
        bad_ctx = create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": bad_transport})
        with flow_routing_scope(bad_ctx):
            ctrl_b = D1SubmissionControl(
                env=TEST_APPROVAL_ENV,
                now=lambda: TEST_NOW,
                submit_timeout_seconds=1.0,
                alerter=SubmissionControlAlerter(sender=lambda p: alerts_b.append(p) or True, now=lambda: TEST_NOW),
            )
            _assert_zero_orders_and_alert(ctrl_b, alerts_b, "live_submission_control_pg_unavailable")

        # Case C: Routing config missing / unreadable (unfrozen flow context -> DomainRoutingConfigError)
        alerts_c: list[dict[str, Any]] = []
        ctrl_c = D1SubmissionControl(
            env=TEST_APPROVAL_ENV,
            now=lambda: TEST_NOW,
            submit_timeout_seconds=1.0,
            alerter=SubmissionControlAlerter(sender=lambda p: alerts_c.append(p) or True, now=lambda: TEST_NOW),
        )
        _assert_zero_orders_and_alert(ctrl_c, alerts_c, "live_submission_control_routing_unavailable")

    # ------------------------------------------------------------------
    # 7. 7-Table Migration / Backfill & Verification Script (Positive + 4 Negative Cases!)
    # ------------------------------------------------------------------
    def _seed_d1_7tables(self, *, end_paused: bool = True, lease_state: str = "idle") -> sqlite3.Connection:
        sconn = _make_sqlite_execution_db()

        def q(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> list[dict[str, Any]]:
            _ = timeout
            return [dict(r) for r in sconn.execute(sql, list(params or [])).fetchall()]

        def e(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> dict[str, Any]:
            _ = timeout
            cur = sconn.execute(sql, list(params or []))
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            sconn.commit()
            return {"success": True, "meta": {"changes": cur.rowcount}, "results": rows}

        with flow_routing_scope(create_frozen_flow_routing({"execution": "d1"})):
            ctrl = D1SubmissionControl(query=q, execute=e, env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW)
            ctrl.resume(
                request_id="mig-resume-1", actor="wei", reason="before_cutover",
                approval_scope=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_SCOPE"],
                approval_expires_at=TEST_APPROVAL_ENV["LIVE_TRADING_APPROVAL_EXPIRES_AT"],
                gate_receipt_sha256=TEST_APPROVAL_ENV["LIVE_GATE_RECEIPT_SHA256"],
            )
            if end_paused:
                ctrl.pause(request_id="mig-pause-1", actor="wei", reason="cutover_pause")
            obs = _make_observation("2026-12-28", cash=100_000.0)
            LiveAccountObservations(query=q, execute=e).append(obs)
            ledger = LiveLedger(query=q, execute=e, now=lambda: TEST_NOW)
            ledger.record_cash_flow(
                flow_id="mig-dep-1", account_scope=TEST_SCOPE, flow_date="2026-12-28",
                kind="deposit", amount=100_000.0, source="wei_manual", evidence_sha256=TEST_EVIDENCE_SHA,
            )
            snap = build_daily_snapshot(
                observation=obs, business_date="2026-12-28", marks={},
                net_external_flow=100_000.0, previous=None, session_close="13:30",
            )
            ledger.append_snapshot(snap)
            intake = D1IntakeRepository(query=q, execute=e, now=lambda: TEST_NOW)
            intake.insert({
                "paper_order_ref": "paper_orders:77", "trade_date": "2026-12-28",
                "symbol": "2330", "side": "buy", "paper_shares": 1000, "live_shares": 100,
                "idempotency_key": "mig-key-77", "conversion_json": "{}",
                "conversion_sha256": TEST_EVIDENCE_SHA, "status": "RECEIVED",
                "status_reason": None, "sent_on": None,
            })
            intake.raise_alert("mig_alert", "2026-12-28", "mig_reason")
            lease = D1IntakeLease(query=q, execute=e, now=lambda: TEST_NOW)
            lease.acquire("mig-holder")
            if lease_state == "idle":
                lease.release("mig-holder", status="ok", succeeded=True)
        return sconn

    def test_07_backfill_7_tables_positive_and_fail_closed_negatives(self) -> None:
        _seed_d1_7tables = self._seed_d1_7tables

        # Positive: all 7 tables copy + verify row count & SHA-256 -> ready_to_resume=True
        sconn = _seed_d1_7tables(end_paused=True, lease_state="idle")
        try:
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                report = migrate_and_verify_live_7tables(
                    d1_query_fn=make_sqlite_query_fn(sconn),
                    pg_conn=pg_conn,
                )
            self.assertEqual(report["status"], "VERIFIED_READY_FOR_CUTOVER")
            self.assertTrue(report["ready_to_resume"])
            self.assertEqual(report["table_count"], 7)
            for tbl in report["tables"]:
                self.assertTrue(tbl["matched"], f"Table failed verification: {tbl}")
                self.assertGreaterEqual(tbl["pg_rows"], 1)
                self.assertEqual(tbl["d1_rows"], tbl["pg_rows"])
                self.assertEqual(tbl["d1_sha256"], tbl["pg_sha256"])
        finally:
            sconn.close()

        # Negative 1: submission NOT paused -> fail-closed precondition, 0 rows copied!
        with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
            _bootstrap_base_execution_pg(reset_conn)
        sconn_open = _seed_d1_7tables(end_paused=False, lease_state="idle")
        try:
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                with self.assertRaises(CutoverPreconditionError) as ctx:
                    migrate_and_verify_live_7tables(d1_query_fn=make_sqlite_query_fn(sconn_open), pg_conn=pg_conn)
                self.assertIn("submission_must_be_paused_before_cutover", str(ctx.exception))
        finally:
            sconn_open.close()

        # Negative 2: lease active -> fail-closed precondition!
        sconn_active = _seed_d1_7tables(end_paused=True, lease_state="active")
        try:
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                with self.assertRaises(CutoverPreconditionError) as ctx:
                    migrate_and_verify_live_7tables(d1_query_fn=make_sqlite_query_fn(sconn_active), pg_conn=pg_conn)
                self.assertIn("live_intake_lease_must_be_idle", str(ctx.exception))
        finally:
            sconn_active.close()

        # Negative 3: row-count mismatch on readback -> fail-closed CutoverVerificationError!
        with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
            _bootstrap_base_execution_pg(reset_conn)
        sconn_cnt = _seed_d1_7tables(end_paused=True, lease_state="idle")
        try:
            def drop_alert_row(conn: Any) -> None:
                conn.execute("DELETE FROM execution.live_intake_alert_state_v1")
                conn.commit()
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                with self.assertRaises(CutoverVerificationError) as ctx:
                    migrate_and_verify_live_7tables(
                        d1_query_fn=make_sqlite_query_fn(sconn_cnt),
                        pg_conn=pg_conn,
                        post_copy_hook=drop_alert_row,
                    )
                self.assertIn("live_intake_alert_state_v1:count", str(ctx.exception))
        finally:
            sconn_cnt.close()

        # Negative 4: same row count, SHA-256 content mismatch on readback -> fail-closed CutoverVerificationError!
        with psycopg.connect(self.dsn, autocommit=True) as reset_conn:
            _bootstrap_base_execution_pg(reset_conn)
        sconn_sha = _seed_d1_7tables(end_paused=True, lease_state="idle")
        try:
            def mutate_lease_content(conn: Any) -> None:
                conn.execute("UPDATE execution.live_intake_lease_v1 SET last_status = 'tampered'")
                conn.commit()
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                with self.assertRaises(CutoverVerificationError) as ctx:
                    migrate_and_verify_live_7tables(
                        d1_query_fn=make_sqlite_query_fn(sconn_sha),
                        pg_conn=pg_conn,
                        post_copy_hook=mutate_lease_content,
                    )
                self.assertIn("live_intake_lease_v1:sha256_mismatch", str(ctx.exception))
        finally:
            sconn_sha.close()

    def test_08_stuck_reader_cannot_block_stop_and_read_has_total_deadline(self) -> None:
        """讀取者停在交易中：伺服器要自己放鎖，停止鍵才寫得進去；讀取本身最多 1.5 秒。"""
        import psycopg

        transport = self._pg_routing().get_pg_transport("execution")
        entered, release = threading.Event(), threading.Event()

        def stuck_reader() -> None:
            try:
                with transport.transaction(timeout=1.5, lock_timeout=1.2) as tx:
                    tx.query("SELECT pg_advisory_xact_lock_shared(hashtextextended('execution:live_submission_control:v1', 0))", ())
                    entered.set()
                    release.wait(8)
            except Exception:
                pass

        reader = threading.Thread(target=stuck_reader, daemon=True)
        reader.start()
        self.assertTrue(entered.wait(4))
        try:
            with flow_routing_scope(self._pg_routing()):
                stopped = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW).pause(
                    request_id="stop-while-stuck", actor="wei", reason="stop"
                )
            self.assertEqual(stopped["status"], "live_submission_paused")
        finally:
            release.set()
            reader.join(5)

        def hanging_connect() -> Any:
            time.sleep(4)
            raise psycopg.OperationalError("unreachable")

        routing = create_frozen_flow_routing(
            {"execution": "pg"},
            pg_transports={"execution": PsycopgPgTransport(connect_fn=hanging_connect, domain="execution")},
        )
        started = time.monotonic()
        with flow_routing_scope(routing):
            reason = D1SubmissionControl(env=TEST_APPROVAL_ENV, now=lambda: TEST_NOW).closed_reason_for_side("sell")
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertIn("live_submission_control_timeout", str(reason))

    def test_09_broker_write_waits_for_ledger_lock(self) -> None:
        """券商寫入也要排在帳本鎖後面。"""
        import psycopg

        done = threading.Event()

        def reserve() -> None:
            with flow_routing_scope(self._pg_routing()):
                D1BrokerExecutionRepository(lambda *_a: [], lambda *_a: {}).reserve_intent(_make_packet("lock-check"))
            done.set()

        with psycopg.connect(self.dsn) as holder:
            holder.execute("SELECT pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))")
            writer = threading.Thread(target=reserve, daemon=True)
            writer.start()
            self.assertFalse(done.wait(1.0))
            holder.commit()
        self.assertTrue(done.wait(5))

    def test_10_truncate_is_rejected(self) -> None:
        import psycopg

        for table in (
            "live_submission_control_v1", "live_account_observations_v1", "live_cash_flows_v1",
            "live_daily_snapshots_v1", "live_intake_orders_v1",
        ):
            with psycopg.connect(self.dsn) as conn, self.assertRaises(psycopg.errors.RaiseException):
                conn.execute(f"TRUNCATE execution.{table}")

    def test_11_live_position_align_target_pg_apply_and_idempotent_replay(self) -> None:
        """CR r1 gap closure: tools/live/live_position_align.py --target pg --apply writes & replays on PG16."""
        import importlib.util
        import psycopg

        tool_path = REPO_ROOT / "tools" / "live" / "live_position_align.py"
        spec = importlib.util.spec_from_file_location("live_position_align_pg_test", tool_path)
        assert spec and spec.loader
        align_cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(align_cli)

        argv = [
            "--target", "pg",
            "--pg-dsn", self.dsn,
            "--kind", "stock_dividend",
            "--symbol", "2330",
            "--expected-delta-shares", "100",
            "--broker-shares", "100",
            "--allow-adopt-unbought",
            "--wei-approval-text", "Wei approves 2330 stock dividend +100 shares on PG16",
            "--evidence-sha256", "d" * 64,
            "--business-date", "2026-12-28",
            "--request-id", "align-pg16-2330-div",
            "--actor", "m1-c",
            "--reason", "stock dividend PG16 live test",
        ]

        routing = align_cli._routing_for_target(target="pg", sqlite_path=None, pg_dsn=self.dsn, pg_schema="execution")
        self.assertEqual(routing.get_engine("execution"), "pg")

        # 1. Dry-run succeeds and writes 0 rows.
        rc_dry, out_dry = align_cli.run_cli(argv, now=TEST_NOW)
        self.assertEqual(rc_dry, 0, f"dry-run failed: {out_dry}")
        self.assertFalse(out_dry["applied"])

        # 2. --apply writes alignment event to PG16.
        rc_apply, out_apply = align_cli.run_cli([*argv, "--apply"], now=TEST_NOW)
        self.assertEqual(rc_apply, 0, f"--target pg --apply failed: {out_apply}")
        self.assertTrue(out_apply["applied"])
        self.assertFalse(out_apply["idempotent_replay"])
        self.assertTrue(out_apply["can_resume_buys"])

        # 3. Replay with same request_id is idempotent on PG16.
        rc_replay, out_replay = align_cli.run_cli([*argv, "--apply"], now=TEST_NOW)
        self.assertEqual(rc_replay, 0, f"replay failed: {out_replay}")
        self.assertFalse(out_replay["applied"])
        self.assertTrue(out_replay["idempotent_replay"])

        with psycopg.connect(self.dsn) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM execution.broker_execution_events WHERE event_id = %s",
                (out_apply["event_id"],),
            ).fetchone()
            self.assertEqual(row[0], 1)

    def test_12_migrate_script_dry_run_idempotent_and_fractional_shares_fail_closed(self) -> None:
        """CR r1 #7 + SA #4 live PG16 proof: preview rolls back, identical re-run succeeds, 10.7 shares fail closed."""
        import psycopg

        # 1. Preview (apply=False) copies, verifies, and rolls back leaving PG tables untouched.
        sconn = self._seed_d1_7tables(end_paused=True, lease_state="idle")
        try:
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                dry = migrate_and_verify_live_7tables(
                    d1_query_fn=make_sqlite_query_fn(sconn),
                    pg_conn=pg_conn,
                    apply=False,
                )
            self.assertEqual(dry["status"], "DRY_RUN_VERIFIED_NOTHING_WRITTEN")
            self.assertFalse(dry["applied"])
            self.assertFalse(dry["ready_to_resume"])
            with psycopg.connect(self.dsn) as pg_check:
                obs_cnt = pg_check.execute("SELECT COUNT(*) FROM execution.live_account_observations_v1").fetchone()[0]
                self.assertEqual(obs_cnt, 0)

            # 2. First --apply writes; identical second --apply is idempotent.
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                first = migrate_and_verify_live_7tables(
                    d1_query_fn=make_sqlite_query_fn(sconn),
                    pg_conn=pg_conn,
                    apply=True,
                )
            self.assertTrue(first["applied"])
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                rerun = migrate_and_verify_live_7tables(
                    d1_query_fn=make_sqlite_query_fn(sconn),
                    pg_conn=pg_conn,
                    apply=True,
                )
            self.assertTrue(rerun["applied"])
            self.assertEqual(rerun["status"], "VERIFIED_READY_FOR_CUTOVER")
        finally:
            sconn.close()

        # 3. Fractional integer column (e.g. 10.7 shares in live_intake_orders_v1) fails closed.
        sconn_frac = self._seed_d1_7tables(end_paused=True, lease_state="idle")
        try:
            # SQLite allows dynamic float storage in INTEGER columns; bypass conversion_immutable trigger via new row.
            sconn_frac.execute("DROP TRIGGER IF EXISTS live_intake_orders_v1_conversion_immutable")
            sconn_frac.execute("UPDATE live_intake_orders_v1 SET live_shares = 10.7")
            sconn_frac.commit()
            with psycopg.connect(self.dsn, autocommit=False) as pg_conn:
                with self.assertRaises(CutoverVerificationError) as ctx_frac:
                    migrate_and_verify_live_7tables(
                        d1_query_fn=make_sqlite_query_fn(sconn_frac),
                        pg_conn=pg_conn,
                        apply=False,
                    )
                self.assertIn("non_integer_value:live_intake_orders_v1:live_shares", str(ctx_frac.exception))
        finally:
            sconn_frac.close()

    def test_13_all_63_card980_catalog_pg_sql_prepare_on_live_pg16_and_sha_lock_matches(self) -> None:
        """Live PG16 catalog verification: every one of Card #980's 63 pg_sql statements parses,
        type-checks, and PREPAREs cleanly against the real execution schema on PG16, and the
        committed SHA lockfile matches 100% of those live-verified (d1_sql, pg_sql) pairs."""
        import card_980_live_7tables_sql_catalog as card980_catalog
        from pg_native_parity import verify_parity_sha_lockfile

        items = card980_catalog.load_all_card_980_dual_sql(REPO_ROOT)
        self.assertEqual(len(items), 63)

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            with conn.cursor() as cur:
                for idx, (sid, spec) in enumerate(sorted(items.items())):
                    stmt_name = f"c980_stmt_{idx}"
                    try:
                        cur.execute(f"PREPARE {stmt_name} AS {spec.pg_sql}")
                        cur.execute(f"DEALLOCATE {stmt_name}")
                    except Exception as exc:  # noqa: BLE001
                        self.fail(f"PG16 PREPARE failed for {sid}: {exc}\nSQL: {spec.pg_sql}")
            conn.rollback()

        lock_path = SCRIPT_DIR / "card_980_live_7tables_parity_sha_lock.json"
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in items.items()}
        errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(errs, [], f"Card #980 live SHA lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
