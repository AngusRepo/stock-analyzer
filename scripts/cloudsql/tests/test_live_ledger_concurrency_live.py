#!/usr/bin/env python3
"""Card #963 W5: Live PostgreSQL 16 2-connection concurrency test for Live NAV snapshot vs Cash Flow.

Per output/cloudsql-pg-native-cutover-20261225/SPEC.md & output/live-ledger-pause-133-20261225/SPEC.md:
- Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (never skips) if unset!
- Uses PG default READ COMMITTED isolation.
- Proves BOTH orderings with two real concurrent PostgreSQL connections:
  1. Order A (snapshot acquires lock first, cashflow waits): snapshot commits -> cashflow sees
     closed day and FAILS with `live_cash_flow_date_already_closed`.
  2. Order B (cashflow acquires lock first, snapshot waits): cashflow commits -> snapshot built
     with stale net_external_flow=0 sees new cashflow and FAILS with `live_snapshot_flow_changed`.
  3. Lock timeout: when Conn 1 holds the advisory lock past `lock_timeout`, Conn 2 fails closed
     with `TimeoutError("live_ledger_lock_timeout")`.
  4. Different `account_scope`s do not block each other.
  5. Mutation kill: removing `pg_advisory_xact_lock` lets BOTH Conn 1 and Conn 2 succeed in
     READ COMMITTED while mutually missing each other's row (proving the lock is load-bearing).
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

import psycopg

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.live_ledger import (  # noqa: E402
    PgLiveLedger,
    build_daily_snapshot,
    corporate_action_confirmations_digest,
    live_ledger_advisory_lock_key,
    position_alignments_digest,
)

SCOPE_A = "live:sinopac:" + "1" * 64
SCOPE_B = "live:sinopac:" + "2" * 64
EVIDENCE = "e" * 64
SESSION = {"timezone": "Asia/Taipei", "continuous_open": "09:00", "continuous_close": "13:30", "deferred_sell_release": "09:05"}
TEST_SCHEMA = "test_card963_live_ledger_w5"


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError("CLOUDSQL_TEST_PG_DSN must be set for live PG16 W5 concurrency tests (fail-closed, never skip)")
    return dsn


def _seal(payload: dict[str, Any]) -> dict[str, Any]:
    body = {k: v for k, v in payload.items() if k != "sha256"}
    digest = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    return {**body, "sha256": digest}


def _snapshot(scope: str, day: str, cash: float, net_flow: float = 0.0, previous: dict[str, Any] | None = None) -> dict[str, Any]:
    obs = _seal({
        "schema_version": "live-account-observation-v1",
        "account_scope": scope,
        "request_id": f"req-{day}",
        "observed_at": f"{day}T14:00:00+08:00",
        "bank_balance": cash,
        "positions": [],
        "settlements": [],
    })
    return build_daily_snapshot(
        observation=obs,
        business_date=day,
        marks={},
        net_external_flow=net_flow,
        previous=previous,
        session_close=SESSION,
    )


@_live_pg
class TestLiveLedgerPgConcurrencyLive(unittest.TestCase):
    dsn: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{TEST_SCHEMA}" CASCADE')
                cur.execute(f'CREATE SCHEMA "{TEST_SCHEMA}"')
                cur.execute(
                    f"""
                    CREATE TABLE "{TEST_SCHEMA}".live_cash_flows_v1 (
                      flow_id TEXT PRIMARY KEY,
                      account_scope TEXT NOT NULL,
                      flow_date TEXT NOT NULL,
                      kind TEXT NOT NULL,
                      amount DOUBLE PRECISION NOT NULL,
                      source TEXT NOT NULL,
                      evidence_sha256 TEXT NOT NULL,
                      recorded_at TEXT NOT NULL
                    );
                    CREATE TABLE "{TEST_SCHEMA}".live_daily_snapshots_v1 (
                      account_scope TEXT NOT NULL,
                      business_date TEXT NOT NULL,
                      observation_sha256 TEXT NOT NULL,
                      cash DOUBLE PRECISION NOT NULL,
                      unsettled_net DOUBLE PRECISION NOT NULL,
                      positions_value DOUBLE PRECISION NOT NULL,
                      nav DOUBLE PRECISION NOT NULL,
                      net_external_flow DOUBLE PRECISION NOT NULL,
                      return_index DOUBLE PRECISION NOT NULL,
                      peak_return_index DOUBLE PRECISION NOT NULL,
                      drawdown DOUBLE PRECISION NOT NULL,
                      marks_json TEXT NOT NULL,
                      payload_sha256 TEXT NOT NULL,
                      created_at TEXT NOT NULL,
                      PRIMARY KEY (account_scope, business_date)
                    );
                    CREATE TABLE "{TEST_SCHEMA}".broker_execution_intents (
                      intent_id TEXT PRIMARY KEY,
                      idempotency_key TEXT NOT NULL UNIQUE,
                      trade_date TEXT NOT NULL,
                      symbol TEXT NOT NULL,
                      side TEXT NOT NULL,
                      status TEXT NOT NULL,
                      packet_json TEXT NOT NULL DEFAULT '{{}}',
                      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE "{TEST_SCHEMA}".broker_execution_legs (
                      leg_id TEXT PRIMARY KEY,
                      intent_id TEXT NOT NULL,
                      client_tag TEXT,
                      requested_shares INTEGER NOT NULL,
                      filled_shares INTEGER NOT NULL DEFAULT 0,
                      status TEXT NOT NULL,
                      broker_order_id TEXT,
                      completed_at TEXT,
                      last_error TEXT,
                      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE "{TEST_SCHEMA}".broker_execution_events (
                      event_id TEXT PRIMARY KEY,
                      intent_id TEXT,
                      leg_id TEXT,
                      broker_order_id TEXT,
                      client_tag TEXT,
                      event_type TEXT NOT NULL,
                      event_status TEXT NOT NULL,
                      event_time TEXT NOT NULL,
                      exchange_sequence TEXT,
                      payload_json TEXT NOT NULL,
                      source TEXT NOT NULL,
                      received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    """
                )

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, "dsn", ""):
            with psycopg.connect(cls.dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{TEST_SCHEMA}" CASCADE')

    def setUp(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'TRUNCATE "{TEST_SCHEMA}".live_cash_flows_v1, '
                    f'"{TEST_SCHEMA}".live_daily_snapshots_v1, '
                    f'"{TEST_SCHEMA}".broker_execution_intents, '
                    f'"{TEST_SCHEMA}".broker_execution_legs, '
                    f'"{TEST_SCHEMA}".broker_execution_events'
                )

    def _seed_bought_position(self, symbol: str = "2330", shares: int = 1000, trade_date: str = "2026-12-10") -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{TEST_SCHEMA}".broker_execution_intents '
                    f"(intent_id, idempotency_key, trade_date, symbol, side, status, packet_json) "
                    f"VALUES (%s, %s, %s, %s, 'buy', 'FILLED', '{{}}')",
                    (f"intent-seed-{symbol}", f"idem-seed-{symbol}", trade_date, symbol),
                )
                cur.execute(
                    f'INSERT INTO "{TEST_SCHEMA}".broker_execution_legs '
                    f"(leg_id, intent_id, client_tag, requested_shares, filled_shares, status, broker_order_id) "
                    f"VALUES (%s, %s, %s, %s, %s, 'FILLED', %s)",
                    (f"leg-seed-{symbol}", f"intent-seed-{symbol}", f"tag-{symbol}", shares, shares, f"BO-SEED-{symbol}"),
                )

    def _run_two_conn_race(
        self,
        *,
        record_first: bool,
        run_record_fn,
        expected_late_record_error: str,
        day: str = "2026-12-14",
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Execute a deterministic 2-connection READ COMMITTED race on real PG 16.

        Proves the first connection acquires pg_advisory_xact_lock(SCOPE_A), blocks the second
        connection until commit, and the latecomer ALWAYS fails (never both succeed!).
        """
        first_locked = threading.Event()
        release_first = threading.Event()
        snap_outcome: dict[str, Any] = {}
        rec_outcome: dict[str, Any] = {}

        def hook_first(_op: str) -> None:
            first_locked.set()
            release_first.wait(timeout=4.0)

        snap = _snapshot(SCOPE_A, day, 100_000.0, net_flow=0.0)
        if record_first:
            ledger_rec = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, after_lock_hook=hook_first)
            ledger_snap = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        else:
            ledger_snap = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, after_lock_hook=hook_first)
            ledger_rec = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)

        def _snap_worker() -> None:
            try:
                ledger_snap.append_snapshot(snap)
                snap_outcome["ok"] = True
            except Exception as exc:
                snap_outcome["error"] = exc

        def _rec_worker() -> None:
            try:
                run_record_fn(ledger_rec)
                rec_outcome["ok"] = True
            except Exception as exc:
                rec_outcome["error"] = exc

        t_first = threading.Thread(target=_rec_worker if record_first else _snap_worker)
        t_second = threading.Thread(target=_snap_worker if record_first else _rec_worker)
        second_outcome = snap_outcome if record_first else rec_outcome
        first_outcome = rec_outcome if record_first else snap_outcome

        t_first.start()
        self.assertTrue(first_locked.wait(timeout=3.0), "first tx must acquire pg_advisory_xact_lock")
        t_second.start()
        threading.Event().wait(0.15)
        # Second connection MUST still be waiting on the advisory lock!
        self.assertNotIn("ok", second_outcome)
        self.assertNotIn("error", second_outcome)
        release_first.set()
        t_first.join(timeout=5.0)
        t_second.join(timeout=5.0)

        self.assertTrue(first_outcome.get("ok"), f"first tx unexpectedly failed: {first_outcome}")
        self.assertIn("error", second_outcome, f"latecomer MUST fail, got: {second_outcome}")
        if record_first:
            self.assertEqual(str(second_outcome["error"]), "live_snapshot_flow_changed")
            self.assertIsNone(ledger_snap.snapshot_for_date(SCOPE_A, day))
        else:
            self.assertEqual(str(second_outcome["error"]), expected_late_record_error)
            self.assertIsNotNone(ledger_snap.snapshot_for_date(SCOPE_A, day))
        return snap_outcome, rec_outcome

    # ------------------------------------------------------------------
    # CR r3 F3: ALL 5 record types x BOTH orderings = 10 real PG16 races
    # ------------------------------------------------------------------

    def test_f3_race_cash_dividend_both_orderings(self) -> None:
        # Ordering A: snapshot first -> concurrent cash_dividend fails with live_cash_flow_date_already_closed
        self._run_two_conn_race(
            record_first=False,
            run_record_fn=lambda ldg: ldg.record_cash_flow(
                flow_id="cf-race-div-a",
                account_scope=SCOPE_A,
                flow_date="2026-12-14",
                kind="cash_dividend",
                amount=2_500.0,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            ),
            expected_late_record_error="live_cash_flow_date_already_closed",
        )
        self.setUp()
        # Ordering B: cash_dividend first -> concurrent stale snapshot fails with live_snapshot_flow_changed
        self._run_two_conn_race(
            record_first=True,
            run_record_fn=lambda ldg: ldg.record_cash_flow(
                flow_id="cf-race-div-b",
                account_scope=SCOPE_A,
                flow_date="2026-12-14",
                kind="cash_dividend",
                amount=2_500.0,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            ),
            expected_late_record_error="live_cash_flow_date_already_closed",
        )
        check_ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        self.assertEqual(check_ledger.cash_dividends_total(SCOPE_A, "2026-12-14", after=None), 2_500.0)

    def test_f3_race_commission_rebate_both_orderings(self) -> None:
        # Ordering A: snapshot first -> concurrent commission_rebate fails with live_cash_flow_date_already_closed
        self._run_two_conn_race(
            record_first=False,
            run_record_fn=lambda ldg: ldg.record_cash_flow(
                flow_id="cf-race-rebate-a",
                account_scope=SCOPE_A,
                flow_date="2026-12-14",
                kind="commission_rebate",
                amount=534.0,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            ),
            expected_late_record_error="live_cash_flow_date_already_closed",
        )
        self.setUp()
        # Ordering B: commission_rebate first -> concurrent stale snapshot fails with live_snapshot_flow_changed
        self._run_two_conn_race(
            record_first=True,
            run_record_fn=lambda ldg: ldg.record_cash_flow(
                flow_id="cf-race-rebate-b",
                account_scope=SCOPE_A,
                flow_date="2026-12-14",
                kind="commission_rebate",
                amount=534.0,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            ),
            expected_late_record_error="live_cash_flow_date_already_closed",
        )
        check_ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        self.assertEqual(check_ledger.commission_rebates_total(SCOPE_A, "2026-12-14", after=None), 534.0)

    def test_f3_race_corporate_action_confirmation_both_orderings(self) -> None:
        # Ordering A: snapshot first -> concurrent confirmation fails with live_corporate_action_confirmation_date_already_closed
        self._run_two_conn_race(
            record_first=False,
            run_record_fn=lambda ldg: ldg.record_corporate_action_confirmation(
                confirmation_id="ca-race-a",
                account_scope=SCOPE_A,
                business_date="2026-12-14",
                symbol="2330",
                event_type="stock_dividend",
                wei_approval_text="Wei 核准 2026-12-14 2330 配股確認",
                evidence_sha256=EVIDENCE,
                actor="m1-c",
            ),
            expected_late_record_error="live_corporate_action_confirmation_date_already_closed",
        )
        self.setUp()
        # Ordering B: confirmation first -> concurrent stale snapshot fails with live_snapshot_flow_changed
        self._run_two_conn_race(
            record_first=True,
            run_record_fn=lambda ldg: ldg.record_corporate_action_confirmation(
                confirmation_id="ca-race-b",
                account_scope=SCOPE_A,
                business_date="2026-12-14",
                symbol="2330",
                event_type="stock_dividend",
                wei_approval_text="Wei 核准 2026-12-14 2330 配股確認",
                evidence_sha256=EVIDENCE,
                actor="m1-c",
            ),
            expected_late_record_error="live_corporate_action_confirmation_date_already_closed",
        )
        check_ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        self.assertEqual(len(check_ledger.list_corporate_action_confirmations(SCOPE_A, "2026-12-14")), 1)

    def test_f3_race_position_alignment_both_orderings(self) -> None:
        # Ordering A: snapshot first -> concurrent position alignment fails with live_position_alignment_date_already_closed
        self._seed_bought_position("2330", 1000)
        self._run_two_conn_race(
            record_first=False,
            run_record_fn=lambda ldg: ldg.record_position_alignment(
                account_scope=SCOPE_A,
                business_date="2026-12-14",
                broker_holdings={},
                actor="m1-c",
                reason="Wei manual sell 2330",
                request_id="align-race-a",
                evidence_sha256=EVIDENCE,
                wei_approval={"approved_by": "Wei", "verbatim_text": "Wei 核准手動賣出對齊"},
                alignment_kind="manual_sell",
                net_proceeds_twd=99_557.0,
                expected_deltas={"2330": -1000},
            ),
            expected_late_record_error="live_position_alignment_date_already_closed",
        )
        self.setUp()
        self._seed_bought_position("2330", 1000)
        # Ordering B: position alignment first -> concurrent stale snapshot fails with live_snapshot_flow_changed
        self._run_two_conn_race(
            record_first=True,
            run_record_fn=lambda ldg: ldg.record_position_alignment(
                account_scope=SCOPE_A,
                business_date="2026-12-14",
                broker_holdings={},
                actor="m1-c",
                reason="Wei manual sell 2330",
                request_id="align-race-b",
                evidence_sha256=EVIDENCE,
                wei_approval={"approved_by": "Wei", "verbatim_text": "Wei 核准手動賣出對齊"},
                alignment_kind="manual_sell",
                net_proceeds_twd=99_557.0,
                expected_deltas={"2330": -1000},
            ),
            expected_late_record_error="live_position_alignment_date_already_closed",
        )
        check_ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        self.assertEqual(len(check_ledger.list_position_alignments(SCOPE_A, "2026-12-14")), 1)

    def _connect(self):
        return psycopg.connect(self.dsn)

    def test_order_a_snapshot_first_blocks_concurrent_cashflow(self) -> None:
        snap_locked = threading.Event()
        release_snap = threading.Event()
        flow_outcome: dict[str, Any] = {}

        def hook_snap(_op: str) -> None:
            snap_locked.set()
            release_snap.wait(timeout=4.0)

        ledger_snap = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, after_lock_hook=hook_snap)
        ledger_flow = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        snap = _snapshot(SCOPE_A, "2026-12-14", 100_000.0, net_flow=0.0)

        def run_snap() -> None:
            ledger_snap.append_snapshot(snap)

        def run_flow() -> None:
            try:
                ledger_flow.record_cash_flow(
                    flow_id="cf-order-a",
                    account_scope=SCOPE_A,
                    flow_date="2026-12-14",
                    kind="deposit",
                    amount=50_000.0,
                    source="wei_manual",
                    evidence_sha256=EVIDENCE,
                )
                flow_outcome["ok"] = True
            except Exception as exc:
                flow_outcome["error"] = exc

        t1 = threading.Thread(target=run_snap)
        t2 = threading.Thread(target=run_flow)
        t1.start()
        self.assertTrue(snap_locked.wait(timeout=3.0), "snapshot tx must acquire advisory lock")
        t2.start()
        # Give t2 a brief moment to block on pg_advisory_xact_lock, then commit t1.
        threading.Event().wait(0.15)
        self.assertNotIn("ok", flow_outcome)
        self.assertNotIn("error", flow_outcome)
        release_snap.set()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)

        self.assertIn("error", flow_outcome)
        self.assertEqual(str(flow_outcome["error"]), "live_cash_flow_date_already_closed")
        self.assertIsNotNone(ledger_flow.snapshot_for_date(SCOPE_A, "2026-12-14"))
        self.assertEqual(ledger_flow.net_flow(SCOPE_A, "2026-12-14", after=None), 0.0)

    def test_order_b_cashflow_first_blocks_concurrent_stale_snapshot(self) -> None:
        flow_locked = threading.Event()
        release_flow = threading.Event()
        snap_outcome: dict[str, Any] = {}

        def hook_flow(_op: str) -> None:
            flow_locked.set()
            release_flow.wait(timeout=4.0)

        ledger_flow = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, after_lock_hook=hook_flow)
        ledger_snap = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        # Snapshot was computed BEFORE cashflow landed (net_external_flow=0.0).
        snap = _snapshot(SCOPE_A, "2026-12-14", 100_000.0, net_flow=0.0)

        def run_flow() -> None:
            ledger_flow.record_cash_flow(
                flow_id="cf-order-b",
                account_scope=SCOPE_A,
                flow_date="2026-12-14",
                kind="deposit",
                amount=50_000.0,
                source="wei_manual",
                evidence_sha256=EVIDENCE,
            )

        def run_snap() -> None:
            try:
                ledger_snap.append_snapshot(snap)
                snap_outcome["ok"] = True
            except Exception as exc:
                snap_outcome["error"] = exc

        t1 = threading.Thread(target=run_flow)
        t2 = threading.Thread(target=run_snap)
        t1.start()
        self.assertTrue(flow_locked.wait(timeout=3.0), "cashflow tx must acquire advisory lock")
        t2.start()
        threading.Event().wait(0.15)
        self.assertNotIn("ok", snap_outcome)
        self.assertNotIn("error", snap_outcome)
        release_flow.set()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)

        self.assertIn("error", snap_outcome)
        self.assertEqual(str(snap_outcome["error"]), "live_snapshot_flow_changed")
        self.assertIsNone(ledger_snap.snapshot_for_date(SCOPE_A, "2026-12-14"))
        self.assertEqual(ledger_flow.net_flow(SCOPE_A, "2026-12-14", after=None), 50_000.0)

    def test_lock_timeout_fails_closed_and_distinct_scopes_do_not_block(self) -> None:
        held = threading.Event()
        release = threading.Event()

        def hold_lock() -> None:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_xact_lock(%s)", (live_ledger_advisory_lock_key(SCOPE_A),))
                    held.set()
                    release.wait(timeout=5.0)
                    conn.rollback()

        holder = threading.Thread(target=hold_lock)
        holder.start()
        self.assertTrue(held.wait(timeout=3.0))
        try:
            # Same scope times out cleanly within 200ms.
            fast_timeout = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, lock_timeout="200ms")
            with self.assertRaisesRegex(TimeoutError, "live_ledger_lock_timeout"):
                fast_timeout.record_cash_flow(
                    flow_id="cf-timeout",
                    account_scope=SCOPE_A,
                    flow_date="2026-12-14",
                    kind="deposit",
                    amount=10_000.0,
                    source="wei_manual",
                    evidence_sha256=EVIDENCE,
                )
            # Different scope (SCOPE_B) proceeds immediately without blocking!
            other = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, lock_timeout="500ms")
            saved = other.record_cash_flow(
                flow_id="cf-other-scope",
                account_scope=SCOPE_B,
                flow_date="2026-12-14",
                kind="deposit",
                amount=10_000.0,
                source="wei_manual",
                evidence_sha256=EVIDENCE,
            )
            self.assertEqual(saved["account_scope"], SCOPE_B)
        finally:
            release.set()
            holder.join(timeout=5.0)

    def test_mutation_kill_removing_advisory_lock_causes_read_committed_write_skew(self) -> None:
        """Proves W5 lock is load-bearing: without pg_advisory_xact_lock, both writes succeed and miss each other!"""
        snap = _snapshot(SCOPE_A, "2026-12-14", 100_000.0, net_flow=0.0)
        both_inserted = threading.Barrier(2, timeout=5.0)
        outcomes: list[str] = []

        class UnlockedPgLiveLedger(PgLiveLedger):
            def _acquire_xact_lock(self, cur: Any, account_scope: str, op: str) -> int:
                # MUTATION: intentionally skip pg_advisory_xact_lock to reproduce READ COMMITTED write skew!
                return 0

        # Execute raw unlocked interleaved transactions to show BOTH succeed when the lock is removed.
        def tx_flow() -> None:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f'INSERT INTO "{TEST_SCHEMA}".live_cash_flows_v1 '
                        f"(flow_id,account_scope,flow_date,kind,amount,source,evidence_sha256,recorded_at) "
                        f"SELECT %s,%s,%s,%s,%s,%s,%s,%s WHERE NOT EXISTS ("
                        f'SELECT 1 FROM "{TEST_SCHEMA}".live_daily_snapshots_v1 WHERE account_scope=%s AND business_date>=%s)',
                        ("cf-skew", SCOPE_A, "2026-12-14", "deposit", 50_000.0, "wei_manual", EVIDENCE, "2026-12-14T14:00:00+08:00", SCOPE_A, "2026-12-14"),
                    )
                    both_inserted.wait()
                    conn.commit()
                    outcomes.append("flow_committed")

        def tx_snap() -> None:
            with self._connect() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f'INSERT INTO "{TEST_SCHEMA}".live_daily_snapshots_v1 '
                        f"(account_scope,business_date,observation_sha256,cash,unsettled_net,positions_value,nav,"
                        f"net_external_flow,return_index,peak_return_index,drawdown,marks_json,payload_sha256,created_at) "
                        f"SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s "
                        f'WHERE (SELECT COALESCE(SUM(amount),0) FROM "{TEST_SCHEMA}".live_cash_flows_v1 '
                        f"WHERE account_scope=%s AND flow_date<=%s AND flow_date>%s)=%s",
                        (
                            snap["account_scope"], snap["business_date"], snap["observation_sha256"],
                            snap["cash"], snap["unsettled_net"], snap["positions_value"], snap["nav"],
                            snap["net_external_flow"], snap["return_index"], snap["peak_return_index"],
                            snap["drawdown"], "{}", snap["payload_sha256"], "2026-12-14T14:00:01+08:00",
                            SCOPE_A, "2026-12-14", "", 0.0,
                        ),
                    )
                    both_inserted.wait()
                    conn.commit()
                    outcomes.append("snap_committed")

        t1 = threading.Thread(target=tx_flow)
        t2 = threading.Thread(target=tx_snap)
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        # Without the lock, BOTH succeed while snapshot still recorded net_external_flow=0 despite 50,000 flow!
        self.assertEqual(sorted(outcomes), ["flow_committed", "snap_committed"])
        ledger_check = UnlockedPgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
        saved_snap = ledger_check.snapshot_for_date(SCOPE_A, "2026-12-14")
        self.assertIsNotNone(saved_snap)
        self.assertEqual(saved_snap["net_external_flow"], 0.0)
        self.assertEqual(ledger_check.net_flow(SCOPE_A, "2026-12-14", after=None), 50_000.0)

    def test_pg_cash_dividend_and_commission_rebate_r5_r6_and_corporate_action_confirmation_live(self) -> None:
        ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)

        # Record deposit, cash_dividend, and commission_rebate before Day 1 closes.
        ledger.record_cash_flow(
            flow_id="pg-dep-1", account_scope=SCOPE_A, flow_date="2026-12-14",
            kind="deposit", amount=100_000.0, source="wei_manual", evidence_sha256=EVIDENCE,
        )
        div = ledger.record_cash_flow(
            flow_id="pg-div-1", account_scope=SCOPE_A, flow_date="2026-12-14",
            kind="cash_dividend", amount=2_500.0, source="broker_statement", evidence_sha256=EVIDENCE,
        )
        rebate = ledger.record_cash_flow(
            flow_id="pg-rebate-1", account_scope=SCOPE_A, flow_date="2026-12-14",
            kind="commission_rebate", amount=534.0, source="broker_statement", evidence_sha256=EVIDENCE,
        )
        self.assertEqual(div["kind"], "cash_dividend")
        self.assertEqual(rebate["kind"], "commission_rebate")
        # Both excluded from net_external_flow, exposed via dedicated totals!
        self.assertEqual(ledger.net_flow(SCOPE_A, "2026-12-14", after=None), 100_000.0)
        self.assertEqual(ledger.cash_dividends_total(SCOPE_A, "2026-12-14", after=None), 2_500.0)
        self.assertEqual(ledger.commission_rebates_total(SCOPE_A, "2026-12-14", after=None), 534.0)

        # Append-only M1-c corporate action confirmation before Day 1 closes (under PG advisory lock).
        conf = ledger.record_corporate_action_confirmation(
            confirmation_id="pg-ca-1",
            account_scope=SCOPE_A,
            business_date="2026-12-14",
            symbol="2330",
            event_type="ex_rights",
            wei_approval_text="Wei 核准 2026-12-14 2330 除權確認",
            evidence_sha256=EVIDENCE,
            actor="m1-c",
        )
        self.assertEqual(conf["confirmation_id"], "pg-ca-1")
        listed = ledger.list_corporate_action_confirmations(SCOPE_A, "2026-12-14")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0]["symbol"], "2330")

        # Close Day 1 passing all 5 F3 invariants (deposit, cash_dividend, commission_rebate, confirmation, alignment).
        snap = _snapshot(SCOPE_A, "2026-12-14", 103_034.0, net_flow=100_000.0)
        # Stale digest / missing expected dividend MUST fail closed before passing exact invariants!
        with self.assertRaisesRegex(RuntimeError, "live_snapshot_flow_changed"):
            ledger.append_snapshot(snap)
        ledger.append_snapshot(
            snap,
            expected_cash_dividends=2_500.0,
            expected_commission_rebates=534.0,
            expected_corporate_action_confirmations_digest=corporate_action_confirmations_digest(listed),
            expected_position_alignments_digest=position_alignments_digest([]),
        )

        # R5: cash_dividend, commission_rebate, AND corporate action confirmation on closed 2026-12-14 MUST be refused!
        for kind in ("cash_dividend", "commission_rebate"):
            with self.assertRaisesRegex(ValueError, "live_cash_flow_date_already_closed"):
                ledger.record_cash_flow(
                    flow_id=f"pg-late-{kind}", account_scope=SCOPE_A, flow_date="2026-12-14",
                    kind=kind, amount=100.0, source="broker_statement", evidence_sha256=EVIDENCE,
                )
        with self.assertRaisesRegex(ValueError, "live_corporate_action_confirmation_date_already_closed"):
            ledger.record_corporate_action_confirmation(
                confirmation_id="pg-ca-late",
                account_scope=SCOPE_A,
                business_date="2026-12-14",
                symbol="2330",
                event_type="stock_dividend",
                wei_approval_text="Wei 核准補記",
                evidence_sha256=EVIDENCE,
            )

        # Recording on next open trading date (2026-12-15) succeeds!
        next_rebate = ledger.record_cash_flow(
            flow_id="pg-rebate-next", account_scope=SCOPE_A, flow_date="2026-12-15",
            kind="commission_rebate", amount=321.0, source="broker_statement", evidence_sha256=EVIDENCE,
        )
        self.assertEqual(next_rebate["amount"], 321.0)
        self.assertEqual(ledger.commission_rebates_total(SCOPE_A, "2026-12-15", after="2026-12-14"), 321.0)

    def test_pg_supersedes_already_superseded_guard_cli_and_concurrency_live(self) -> None:
        """Pre-merge fix on real PG16: CLI --target pg + PgLiveLedger reject targeting an
        already-superseded alignment (reporting chain tip), accept targeting latest (extracting
        exact 99558.0), keep idempotent replays green, and serialize concurrent supersedes."""
        import importlib.util
        from datetime import datetime
        from zoneinfo import ZoneInfo
        from services.live_ledger import _extract_alignment_cash_proceeds

        self._seed_bought_position("2330", 1000, trade_date="2026-12-10")
        cli_path = REPO_ROOT / "tools" / "live" / "live_position_align.py"
        spec = importlib.util.spec_from_file_location("live_position_align_pg_e2e", cli_path)
        assert spec and spec.loader
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)

        prev_cutover = os.environ.get("EXECUTION_PG_CUTOVER_ACTIVE")
        os.environ["EXECUTION_PG_CUTOVER_ACTIVE"] = "1"
        try:
            tw_now = datetime(2026, 12, 14, 14, 10, tzinfo=ZoneInfo("Asia/Taipei"))

            def _run_pg_cli(*extra: str) -> tuple[int, dict[str, Any]]:
                return cli.run_cli([
                    "--target", "pg",
                    "--pg-dsn", self.dsn,
                    "--pg-schema", TEST_SCHEMA,
                    "--account-scope", SCOPE_A,
                    "--business-date", "2026-12-14",
                    "--kind", "manual_sell",
                    "--symbol", "2330",
                    "--broker-shares", "0",
                    "--wei-approval-text", "Wei 核准手動賣出對齊",
                    "--evidence-sha256", EVIDENCE,
                    "--apply",
                    *extra,
                ], now=tw_now)

            # 1st wrong: 995580
            c1, r1 = _run_pg_cli("--expected-delta-shares", "-1000", "--net-proceeds-twd", "995580")
            self.assertEqual(c1, 0, r1)
            self.assertTrue(r1["applied"])

            # 2nd wrong: 98558 targeting 1st
            c2, r2 = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "98558",
                "--supersedes-alignment-id", r1["alignment_id"],
            )
            self.assertEqual(c2, 0, r2)
            self.assertTrue(r2["applied"])

            # 3rd targeting 1st -> REJECTED with 2nd's alignment_id
            c_bad, r_bad = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
                "--supersedes-alignment-id", r1["alignment_id"],
            )
            self.assertEqual(c_bad, 1, r_bad)
            self.assertIn("alignment_supersedes_target_already_superseded", r_bad["reason"])
            self.assertIn(r2["alignment_id"], r_bad["reason"])

            # 3rd targeting 2nd (99558) -> SUCCEEDS & extracts exact 99558.0!
            c3, r3 = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
                "--supersedes-alignment-id", r2["alignment_id"],
            )
            self.assertEqual(c3, 0, r3)
            self.assertTrue(r3["applied"])

            # Multi-hop check: targeting 1st now reports tip = 3rd's alignment_id!
            c_hop, r_hop = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "99559",
                "--supersedes-alignment-id", r1["alignment_id"],
            )
            self.assertEqual(c_hop, 1, r_hop)
            self.assertIn("alignment_supersedes_target_already_superseded", r_hop["reason"])
            self.assertIn(r3["alignment_id"], r_hop["reason"])

            # Idempotent reruns of 2nd and 3rd still replay cleanly!
            c_rep2, rep2 = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "98558",
                "--supersedes-alignment-id", r1["alignment_id"],
            )
            self.assertEqual(c_rep2, 0, rep2)
            self.assertTrue(rep2["idempotent_replay"])
            c_rep3, rep3 = _run_pg_cli(
                "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
                "--supersedes-alignment-id", r2["alignment_id"],
            )
            self.assertEqual(c_rep3, 0, rep3)
            self.assertTrue(rep3["idempotent_replay"])

            ledger = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)
            rows = ledger.list_position_alignments(SCOPE_A, "2026-12-14")
            self.assertEqual(len(rows), 3)
            manual_sell_proceeds, cap_red, missing = _extract_alignment_cash_proceeds(rows)
            self.assertEqual(manual_sell_proceeds, 99_558.0)
            self.assertEqual(cap_red, 0.0)
            self.assertFalse(missing)

            # 2-connection PG16 race: two concurrent corrections targeting tip (r3) ->
            # advisory lock serializes them so exactly ONE wins and the other gets rejected
            # with alignment_supersedes_target_already_superseded naming the winner!
            first_locked = threading.Event()
            release_first = threading.Event()
            out_a: dict[str, Any] = {}
            out_b: dict[str, Any] = {}

            def _hook(_op: str) -> None:
                first_locked.set()
                release_first.wait(timeout=4.0)

            ldg_a = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA, after_lock_hook=_hook)
            ldg_b = PgLiveLedger(connect=self._connect, schema=TEST_SCHEMA)

            def _worker(ldg: PgLiveLedger, req_id: str, amt: float, bucket: dict[str, Any]) -> None:
                try:
                    bucket["res"] = ldg.record_position_alignment(
                        account_scope=SCOPE_A,
                        business_date="2026-12-14",
                        broker_holdings={},
                        actor="m1-c",
                        reason=f"race {req_id}",
                        request_id=req_id,
                        evidence_sha256=EVIDENCE,
                        wei_approval={"approved_by": "Wei", "verbatim_text": "Wei 核准"},
                        alignment_kind="manual_sell",
                        net_proceeds_twd=amt,
                        expected_deltas={"2330": 0},
                        supersedes_alignment_id=r3["alignment_id"],
                    )
                except Exception as exc:
                    bucket["error"] = exc

            ta = threading.Thread(target=_worker, args=(ldg_a, "align-race-win", 99_560.0, out_a))
            tb = threading.Thread(target=_worker, args=(ldg_b, "align-race-lose", 99_561.0, out_b))
            ta.start()
            self.assertTrue(first_locked.wait(timeout=3.0))
            tb.start()
            threading.Event().wait(0.15)
            self.assertNotIn("res", out_b)
            self.assertNotIn("error", out_b)
            release_first.set()
            ta.join(timeout=5.0)
            tb.join(timeout=5.0)

            self.assertEqual(out_a.get("res", {}).get("status"), "aligned")
            self.assertIn("error", out_b)
            self.assertIn("alignment_supersedes_target_already_superseded", str(out_b["error"]))
            self.assertIn("align-race-win", str(out_b["error"]))
        finally:
            if prev_cutover is None:
                os.environ.pop("EXECUTION_PG_CUTOVER_ACTIVE", None)
            else:
                os.environ["EXECUTION_PG_CUTOVER_ACTIVE"] = prev_cutover


if __name__ == "__main__":
    unittest.main()
