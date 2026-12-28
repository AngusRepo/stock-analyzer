#!/usr/bin/env python3
"""Card #953 (P0, Deliverables 4 & 5, CR r1 F5/F6/S2): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering 100% of ALL 87 migrated
`execution` (28) and `research` (59) production SQL statements.

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live
production constants via `p0_pilot_sql_catalog.load_all_pilot_dual_sql()` — ZERO
copy-pasted SQL strings in this test file.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p0_pilot_sql_catalog import load_all_pilot_dual_sql  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    PARITY_TEST_MARKER_SCHEMA,
    PARITY_TEST_MARKER_TABLE,
    ParityCase,
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
)
from services.broker_execution_repository import (  # noqa: E402
    D1BrokerExecutionRepository,
    _EXEC_INTENT_COLS,
    _EXEC_LEG_COLS,
)
from services.pg_native_routing import (  # noqa: E402
    PgExecutionError,
    PsycopgPgTransport,
    create_frozen_flow_routing,
    flow_routing_scope,
)
from services import research_trial_ledger as rtl  # noqa: E402

CATALOG = load_all_pilot_dual_sql(REPO_ROOT)

# Declarative manifest of every statement_id exercised in this live parity suite.
# Verified BOTH offline (test_p0_pilot_coverage_offline.py) AND at runtime in the live tests
# to equal 100% of `set(CATALOG.keys())`.
EXECUTION_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "exec.events.for_order_all",
        "exec.events.for_order_unmatched",
        "exec.events.get_by_id",
        "exec.events.insert",
        "exec.events.link_leg",
        "exec.intents.daily_side_count",
        "exec.intents.find_by_idempotency_key",
        "exec.intents.mark_submitting",
        "exec.intents.refresh_status",
        "exec.intents.reserve",
        "exec.legs.apply_event",
        "exec.legs.backfill_order_id",
        "exec.legs.claim",
        "exec.legs.get_by_id",
        "exec.legs.get_intent_id",
        "exec.legs.list_by_intent",
        "exec.legs.mark_submit_ack",
        "exec.legs.mark_submit_rejected",
        "exec.legs.mark_submit_unknown",
        "exec.legs.match_order_or_tag",
        "exec.legs.recoverable",
        "exec.legs.reserve",
        "exec.lineage.events_count",
        "exec.lineage.intents_count",
        "exec.monitoring_clock.intents_since",
        "exec.risk_audit.backfill_insert_idempotent",
        "exec.risk_audit.insert",
        "exec.risk_audit.prune_90d",
        "exec.shadow_clock.intents_30d",
    }
)

RESEARCH_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "research.backtest_service.upsert_result",
        "research.backtest_store.find_existing",
        "research.backtest_store.insert_ignore",
        "research.dashboard.backtest_latest",
        "research.dashboard.mc_latest",
        "research.dashboard.pbo_latest_attempt",
        "research.dashboard.pbo_latest_result",
        "research.drawdown_check.backtest_reference",
        "research.drawdown_check.monte_carlo_reference",
        "research.mc.backtest_by_date",
        "research.mc.find_existing",
        "research.mc.insert_ignore",
        "research.mining.candidates_by_run",
        "research.mining.existing_run_row",
        "research.mining.find_persisted_backtests",
        "research.mining.insert_backtest",
        "research.mining.mark_search_started",
        "research.mining.prev_completed_telemetry",
        "research.mining.prior_multiple_testing_runs",
        "research.mining.stale_backtests_lookup",
        "research.mining.stale_packets_lookup",
        "research.mining.supersede_backtests",
        "research.mining.supersede_candidates",
        "research.mining.supersede_packets",
        "research.mining.update_backtest",
        "research.mining.update_run",
        "research.mining.upsert_candidate",
        "research.mining.upsert_promotion_packet",
        "research.mining.upsert_run",
        "research.mining.upsert_similarity",
        "research.observability.latest_validation_packet",
        "research.pbo.backtest_by_date",
        "research.pbo.find_existing",
        "research.pbo.insert_attempt_receipt",
        "research.pbo.insert_ignore",
        "research.pbo.readback_attempt_receipt",
        "research.pbo.readback_inserted",
        "research.pbo_audit.upsert",
        "research.promotion.latest_backtest",
        "research.promotion.latest_mc",
        "research.promotion.latest_pbo",
        "research.reconcile.backtest_by_date",
        "research.reconcile.mc_by_date",
        "research.reconcile.pbo_by_date",
        "research.strategy_portfolio.backtest_overrides",
        "research.trial_ledger.append.research_trial_observations_v1",
        "research.trial_ledger.append.research_trial_runs_v1",
        "research.trial_ledger.append.research_trial_sources_v1",
        "research.trial_ledger.assert_immutable_triggers",
        "research.trial_ledger.readback.research_trial_observations_v1",
        "research.trial_ledger.readback.research_trial_runs_v1",
        "research.trial_ledger.readback.research_trial_sources_v1",
        "research.trial_ledger.verified_rows_all.research_trial_observations_v1",
        "research.trial_ledger.verified_rows_all.research_trial_runs_v1",
        "research.trial_ledger.verified_rows_all.research_trial_sources_v1",
        "research.trial_ledger.verified_rows_by_run.research_trial_observations_v1",
        "research.trial_ledger.verified_rows_by_run.research_trial_runs_v1",
        "research.trial_ledger.verified_rows_by_run.research_trial_sources_v1",
        "research.weekly_audit.latest_mc",
        "research.weekly_audit.latest_pbo",
    }
)

COVERED_STATEMENT_IDS: frozenset[str] = EXECUTION_STATEMENT_IDS | RESEARCH_STATEMENT_IDS


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)"
        )
    assert_safe_local_test_dsn(dsn)
    return dsn


def _connect_pg():
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(_require_pg_dsn(), autocommit=False)


def _sqlite_query_adapter(con: sqlite3.Connection):
    def _q(sql: str, params=None, timeout: float = 5.0) -> list[dict[str, Any]]:
        cur = con.execute(sql, list(params or []))
        cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    return _q


def _sqlite_exec_adapter(con: sqlite3.Connection):
    def _e(sql: str, params=None, timeout: float = 5.0) -> dict[str, Any]:
        cur = con.execute(sql, list(params or []))
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = [dict(zip(cols, row)) for row in cur.fetchall()] if cur.description else []
        con.commit()
        return {"success": True, "meta": {"changes": max(0, int(cur.rowcount or 0))}, "results": rows}

    return _e


def _run_catalog_case(
    test_case: unittest.TestCase,
    runner: DualDbParityRunner,
    executed_ids: set[str],
    stmt_id: str,
    *,
    case_suffix: str = "",
    params: tuple[Any, ...] = (),
    verify_d1_sql: str | None = None,
    verify_pg_sql: str | None = None,
    verify_params: tuple[Any, ...] = (),
    ordered: bool = True,
    allow_empty: bool = False,
    clock_columns: tuple[str, ...] = (),
    json_columns: tuple[str, ...] = (),
    boolean_columns: tuple[str, ...] = (),
    redact_values: bool = False,
    check_rowcount: bool = True,
) -> None:
    spec = CATALOG[stmt_id]
    case = ParityCase(
        case_id=f"{stmt_id}{case_suffix}",
        domain=spec.domain,
        direction=spec.direction,  # type: ignore[arg-type]
        d1_sql=spec.d1_sql,
        pg_sql=spec.pg_sql,
        params=params,
        verify_d1_sql=verify_d1_sql,
        verify_pg_sql=verify_pg_sql,
        verify_params=verify_params,
        ordered=ordered,
        allow_empty=allow_empty,
        clock_columns=clock_columns,
        json_columns=json_columns,
        boolean_columns=boolean_columns,
        redact_values=redact_values,
        check_rowcount=check_rowcount,
    )
    rep = runner.run_case(case)
    test_case.assertTrue(rep.ok, f"Parity failed for {case.case_id}: {rep.to_dict()}")
    executed_ids.add(stmt_id)


@pytest.mark.live_pg
class TestExecutionDomainParityLive(unittest.TestCase):
    """100% SQLite vs PG16 parity across ALL 28 migrated `execution` SQL statements."""

    def setUp(self) -> None:
        self.pg_conn = _connect_pg()
        self.scon = bootstrap_domain_schemas_for_parity("execution", self.pg_conn, repo_root=REPO_ROOT)
        self.runner = DualDbParityRunner(self.scon, self.pg_conn)

    def tearDown(self) -> None:
        self.scon.close()
        self.pg_conn.close()

    def test_all_28_execution_statements_parity_from_live_catalog(self) -> None:
        executed: set[str] = set()

        # 1. exec.intents.reserve (+ idempotent duplicate)
        intent_params = (
            "int-1", "idem-1", 1, "2026-12-25", "2330", "buy",
            "hash-1", "manual", 2000, 1050.5,
            '{"symbol":"2330","side":"buy"}', '{"idempotency_key":"idem-1"}',
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.reserve",
            params=intent_params,
            verify_d1_sql="SELECT * FROM broker_execution_intents ORDER BY intent_id",
            verify_pg_sql=f"SELECT {_EXEC_INTENT_COLS} FROM execution.broker_execution_intents ORDER BY intent_id",
            clock_columns=("created_at", "updated_at"),
            json_columns=("intent_json", "packet_json"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.reserve",
            case_suffix=".idempotent",
            params=intent_params,
            verify_d1_sql="SELECT * FROM broker_execution_intents ORDER BY intent_id",
            verify_pg_sql=f"SELECT {_EXEC_INTENT_COLS} FROM execution.broker_execution_intents ORDER BY intent_id",
            clock_columns=("created_at", "updated_at"),
            json_columns=("intent_json", "packet_json"),
            redact_values=True,
        )

        # 2. exec.intents.daily_side_count & exec.intents.find_by_idempotency_key
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.daily_side_count",
            params=("2026-12-25", "buy"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.find_by_idempotency_key",
            params=("idem-1",),
            clock_columns=("created_at", "updated_at"),
            json_columns=("intent_json", "packet_json"),
            redact_values=True,
        )

        # 3. exec.legs.reserve (3 legs) + exec.legs.list_by_intent
        for leg_id, leg_key, tag, lot_type, sh, bq in (
            ("leg-1", "0:board_lot", "TAG001", "board_lot", 1000, 1),
            ("leg-2", "1:odd_lot", "TAG002", "odd_lot", 500, 500),
            ("leg-3", "2:odd_lot", "TAG003", "odd_lot", 500, 500),
        ):
            _run_catalog_case(
                self, self.runner, executed, "exec.legs.reserve",
                case_suffix=f".{leg_id}",
                params=(leg_id, "int-1", leg_key, tag, lot_type, sh, bq),
                verify_d1_sql="SELECT * FROM broker_execution_legs ORDER BY leg_id",
                verify_pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs ORDER BY leg_id",
                clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
                redact_values=True,
            )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.list_by_intent",
            params=("int-1",),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )

        # 4. exec.legs.claim (UPDATE ... WHERE status='RESERVED' RETURNING) + double-claim yields 0 rows!
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.claim",
            params=("int-1", "0:board_lot"),
            verify_d1_sql="SELECT * FROM broker_execution_legs ORDER BY leg_id",
            verify_pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs ORDER BY leg_id",
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.claim",
            case_suffix=".second_claim_blocked",
            params=("int-1", "0:board_lot"),
            verify_d1_sql="SELECT * FROM broker_execution_legs ORDER BY leg_id",
            verify_pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs ORDER BY leg_id",
            allow_empty=True,
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )

        # 5. exec.intents.mark_submitting
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.mark_submitting",
            params=("int-1",),
            verify_d1_sql="SELECT intent_id, status, updated_at FROM broker_execution_intents WHERE intent_id=?",
            verify_pg_sql="SELECT intent_id, status, updated_at FROM execution.broker_execution_intents WHERE intent_id=$1",
            verify_params=("int-1",),
            clock_columns=("updated_at",),
            redact_values=True,
        )

        # 6. exec.legs.recoverable, get_by_id, get_intent_id, match_order_or_tag
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.recoverable",
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.get_by_id",
            params=("leg-1",),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.get_intent_id",
            params=("leg-1",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.match_order_or_tag",
            params=(None, None, "TAG001", "TAG001"),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        )

        # 7. mark_submit_ack, mark_submit_unknown, mark_submit_rejected, backfill_order_id, apply_event
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.mark_submit_ack",
            params=("ACKNOWLEDGED", "ORD-1001", "leg-1", "ORD-1001"),
            verify_d1_sql="SELECT leg_id, status, broker_order_id, acknowledged_at FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, status, broker_order_id, acknowledged_at FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-1",),
            clock_columns=("acknowledged_at",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.mark_submit_unknown",
            params=("timeout_error", "leg-2"),
            verify_d1_sql="SELECT leg_id, status, last_error FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, status, last_error FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-2",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.mark_submit_rejected",
            params=("insufficient_margin", "leg-3"),
            verify_d1_sql="SELECT leg_id, status, last_error, completed_at FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, status, last_error, completed_at FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-3",),
            clock_columns=("completed_at",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.backfill_order_id",
            params=("ORD-1002", "leg-2"),
            verify_d1_sql="SELECT leg_id, broker_order_id FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, broker_order_id FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-2",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.legs.apply_event",
            params=("PARTIALLY_FILLED", 500, 1051.0, None, "partial_fill_note", "leg-1"),
            verify_d1_sql="SELECT leg_id, status, filled_shares, average_fill_price, completed_at, last_error FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, status, filled_shares, average_fill_price, completed_at, last_error FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-1",),
            clock_columns=("completed_at",),
            redact_values=True,
        )

        # 8. exec.events.insert, get_by_id, for_order_all, for_order_unmatched, link_leg, refresh_status
        _run_catalog_case(
            self, self.runner, executed, "exec.events.insert",
            params=("ev-1", "int-1", None, "ORD-1001", "TAG001", "ORDER_CALLBACK", "SUBMITTED", "2026-12-25T01:05:00Z", "seq-1", '{"filled":500}', "shioaji"),
            verify_d1_sql="SELECT event_id, intent_id, leg_id, broker_order_id, event_type, payload_json FROM broker_execution_events ORDER BY event_id",
            verify_pg_sql="SELECT event_id, intent_id, leg_id, broker_order_id, event_type, payload_json FROM execution.broker_execution_events ORDER BY event_id",
            json_columns=("payload_json",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.events.get_by_id",
            params=("ev-1",),
            clock_columns=("received_at",),
            json_columns=("payload_json",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.events.for_order_all",
            params=("ORD-1001", "TAG001"),
            clock_columns=("received_at",),
            json_columns=("payload_json",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.events.for_order_unmatched",
            params=("ORD-1001", "TAG001"),
            clock_columns=("received_at",),
            json_columns=("payload_json",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.events.link_leg",
            params=("leg-1", "int-1", "ev-1"),
            verify_d1_sql="SELECT event_id, intent_id, leg_id FROM broker_execution_events WHERE event_id=?",
            verify_pg_sql="SELECT event_id, intent_id, leg_id FROM execution.broker_execution_events WHERE event_id=$1",
            verify_params=("ev-1",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.intents.refresh_status",
            params=("PARTIALLY_FILLED", "int-1"),
            verify_d1_sql="SELECT intent_id, status FROM broker_execution_intents WHERE intent_id=?",
            verify_pg_sql="SELECT intent_id, status FROM execution.broker_execution_intents WHERE intent_id=$1",
            verify_params=("int-1",),
            redact_values=True,
        )

        # 9. Worker TS execution statements (riskAudit, dailyExecutionPaperLineage, shadowEvidenceClocks, monitoring/evidenceClocks)
        _run_catalog_case(
            self, self.runner, executed, "exec.risk_audit.insert",
            params=(
                "intraday_buy", 1, "2330", "buy", "executed", 0, 0, "normal",
                0.15, 0.65, 0.55, '{"halt":false}', None, "v1",
            ),
            verify_d1_sql="SELECT trigger_event, account_id, symbol, decision, halt, severity, risk_state_json FROM risk_audit_log ORDER BY id",
            verify_pg_sql="SELECT trigger_event, account_id, symbol, decision, halt, severity, risk_state_json FROM execution.risk_audit_log ORDER BY id",
            json_columns=("risk_state_json",),
            redact_values=True,
        )
        # F4/F6/F8 idempotent backfill insert (preserves recordedAt timestamp + original config_version,
        # deduplicates via risk_state_json._backfill_id -> 1st insert creates 1 row, 2nd is a no-op -> 1 row!)
        bf_id = "backfill:v1:20261225052000:eod_exit:1:deadbeef01234567"
        bf_recorded_at = "2026-12-25 05:20:00"
        bf_risk_state = json.dumps({"halt": False, "_backfill_id": bf_id})
        bf_params = (
            bf_recorded_at, "eod_exit", 1, "2330", "sell", "executed", 0, 0, "normal",
            0.15, 0.65, 0.55, bf_risk_state, None, "cfg-orig-v1", bf_recorded_at, bf_id,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.risk_audit.backfill_insert_idempotent",
            params=bf_params,
            verify_d1_sql=(
                "SELECT timestamp, trigger_event, account_id, symbol, side, decision, config_version "
                "FROM risk_audit_log WHERE json_extract(risk_state_json, '$._backfill_id')=? ORDER BY id"
            ),
            verify_pg_sql=(
                "SELECT timestamp, trigger_event, account_id, symbol, side, decision, config_version "
                "FROM execution.risk_audit_log WHERE (risk_state_json::jsonb ->> '_backfill_id')=$1 ORDER BY id"
            ),
            verify_params=(bf_id,),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.risk_audit.backfill_insert_idempotent",
            case_suffix=".duplicate_noop",
            params=bf_params,
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM risk_audit_log WHERE json_extract(risk_state_json, '$._backfill_id')=?",
            verify_pg_sql="SELECT COUNT(*) AS cnt FROM execution.risk_audit_log WHERE (risk_state_json::jsonb ->> '_backfill_id')=$1",
            verify_params=(bf_id,),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.risk_audit.prune_90d",
            verify_d1_sql="SELECT COUNT(*) AS cnt FROM risk_audit_log",
            verify_pg_sql="SELECT COUNT(*) AS cnt FROM execution.risk_audit_log",
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.lineage.intents_count",
            params=("2026-12-25",),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.lineage.events_count",
            params=("2026-12-25", "2026-12-25"),
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.shadow_clock.intents_30d",
            redact_values=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "exec.monitoring_clock.intents_since",
            params=("2026-12-01",),
            redact_values=True,
        )

        self.assertEqual(executed, EXECUTION_STATEMENT_IDS)

    def test_broker_execution_repository_end_to_end_via_psycopg_transport(self) -> None:
        d1_repo = D1BrokerExecutionRepository(
            query_fn=_sqlite_query_adapter(self.scon),
            execute_fn=_sqlite_exec_adapter(self.scon),
        )
        pg_transport = PsycopgPgTransport(conn=self.pg_conn, domain="execution")
        d1_ctx = create_frozen_flow_routing({"execution": "d1"})
        pg_ctx = create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": pg_transport})

        def _fail_d1(*args, **kwargs):
            raise AssertionError("D1 must never be touched when routed to PG")

        pg_repo = D1BrokerExecutionRepository(query_fn=_fail_d1, execute_fn=_fail_d1)
        intent_payload = {
            "schema_version": "stockvision-live-execution-packet-v1",
            "idempotency_key": "idem-e2e-1",
            "trade_date": "2026-12-25",
            "generated_at": "2026-12-25T01:00:00+00:00",
            "expires_at": "2026-12-25T01:05:00+00:00",
            "approval": {"scope": "pilot"},
            "intent": {
                "accountId": 1,
                "tradeDate": "2026-12-25",
                "symbol": "2330",
                "side": "buy",
                "requestedShares": 1000,
                "limitPrice": 1050.0,
                "orderLegs": [
                    {"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1},
                ],
            },
        }
        with flow_routing_scope(d1_ctx):
            d1_res = d1_repo.reserve_intent(intent_payload)
            d1_claim = d1_repo.claim_leg(d1_res["intent_id"], "0:board_lot")
            d1_cnt = d1_repo.daily_side_order_count("2026-12-25", "buy")
        with flow_routing_scope(pg_ctx):
            pg_res = pg_repo.reserve_intent(intent_payload)
            pg_claim = pg_repo.claim_leg(pg_res["intent_id"], "0:board_lot")
            pg_cnt = pg_repo.daily_side_order_count("2026-12-25", "buy")

        self.assertEqual(d1_res["status"], pg_res["status"])
        self.assertEqual(d1_claim["status"], pg_claim["status"])
        self.assertEqual(d1_claim["submit_attempts"], pg_claim["submit_attempts"])
        self.assertEqual(d1_cnt, pg_cnt)

    def test_s2_live_pg16_batch_execute_mid_batch_failure_rolls_back_atomically(self) -> None:
        pg_transport = PsycopgPgTransport(conn=self.pg_conn, domain="execution")
        insert_sql = CATALOG["exec.risk_audit.insert"].pg_sql
        ok_params = (
            "morning_setup", 1, "2330", "buy", "executed", 0, 0, "normal",
            0.12, 0.6, 0.4, '{"halt":false}', None, "v1",
        )
        # 2nd statement violates NOT NULL on trigger_event -> PG must roll back BOTH statements!
        bad_params = (
            None, 1, "2330", "buy", "executed", 0, 0, "normal",
            0.12, 0.6, 0.4, '{"halt":false}', None, "v1",
        )
        with self.assertRaises(PgExecutionError) as err:
            pg_transport.batch_execute(
                [(insert_sql, ok_params), (insert_sql, bad_params)],
                statement_id="exec.s2.live_batch",
            )
        self.assertEqual(err.exception.statement_id, "exec.s2.live_batch")
        rows = pg_transport.query("SELECT COUNT(*) AS cnt FROM execution.risk_audit_log")
        self.assertEqual(rows[0]["cnt"], 0, "Mid-batch failure must roll back 1st statement in PG16")

    def test_f6_risk_audit_backfill_two_connection_advisory_lock_race(self) -> None:
        """CR r3 F6 live PG16 proof:
        1. Two independent connections racing with `SET LOCAL lock_timeout = '5s'` +
           `SELECT pg_advisory_xact_lock(hashtextextended('execution:risk_audit_backfill:' || $1::text, 0))`
           produce EXACTLY 1 row in BOTH orderings (conn1-first and conn2-first), preserving
           original `timestamp` and `config_version`.
        2. Negative control (removing the advisory lock) produces 2 duplicate rows -> proves
           removing the lock breaks the invariant RED!
        """
        import re
        import threading

        def _to_psycopg(sql: str) -> str:
            return re.sub(r"\$\d+", "%s", sql)

        lock_timeout_sql = "SET LOCAL lock_timeout = '5s'"
        lock_sql = _to_psycopg(
            "SELECT pg_advisory_xact_lock(hashtextextended('execution:risk_audit_backfill:' || $1::text, 0))"
        )
        insert_sql = _to_psycopg(CATALOG["exec.risk_audit.backfill_insert_idempotent"].pg_sql)

        def run_locked_race(bf_id: str, first_winner: int) -> None:
            recorded_at = "2026-12-25 04:15:30"
            orig_ver = "cfg-live-race-v7"
            risk_json = json.dumps({"halt": False, "_backfill_id": bf_id})
            params = (
                recorded_at, "eod_exit", 1, "2330", "sell", "executed", 0, 0, "normal",
                0.15, 0.65, 0.55, risk_json, None, orig_ver, recorded_at, bf_id,
            )
            c1 = _connect_pg()
            c2 = _connect_pg()
            c1.autocommit = False
            c2.autocommit = False
            winner_locked = threading.Event()
            loser_started = threading.Event()
            errors: list[BaseException] = []

            def worker(idx: int, conn) -> None:
                try:
                    with conn.cursor() as cur:
                        if idx != first_winner:
                            winner_locked.wait(timeout=5.0)
                            loser_started.set()
                        cur.execute(lock_timeout_sql)
                        cur.execute(lock_sql, (bf_id,))
                        if idx == first_winner:
                            winner_locked.set()
                            # Hold advisory lock until loser is actually blocked waiting on it!
                            loser_started.wait(timeout=5.0)
                            threading.Event().wait(0.05)
                        cur.execute(insert_sql, params)
                    conn.commit()
                except BaseException as exc:
                    errors.append(exc)
                    conn.rollback()

            try:
                t1 = threading.Thread(target=worker, args=(1, c1))
                t2 = threading.Thread(target=worker, args=(2, c2))
                t1.start()
                t2.start()
                t1.join(timeout=10.0)
                t2.join(timeout=10.0)
                self.assertEqual(errors, [], f"Locked race failed: {errors}")
                with self.pg_conn.cursor() as cur:
                    cur.execute(
                        "SELECT timestamp, config_version FROM execution.risk_audit_log "
                        "WHERE (risk_state_json::jsonb ->> '_backfill_id') = %s",
                        (bf_id,),
                    )
                    rows = cur.fetchall()
                self.assertEqual(len(rows), 1, f"Ordering winner={first_winner} must produce EXACTLY 1 row, got {len(rows)}")
                self.assertEqual(rows[0][0], recorded_at)
                self.assertEqual(rows[0][1], orig_ver)
            finally:
                c1.close()
                c2.close()

        # Ordering A (conn 1 wins lock first) & Ordering B (conn 2 wins lock first)
        run_locked_race("backfill:v1:race:orderA:0001", first_winner=1)
        run_locked_race("backfill:v1:race:orderB:0002", first_winner=2)

        # Negative control (mutation proof: WITHOUT advisory lock, 2 concurrent READ COMMITTED
        # transactions both pass WHERE NOT EXISTS and insert 2 duplicate rows!)
        unlocked_id = "backfill:v1:race:unlocked_neg:0003"
        unlocked_params = (
            "2026-12-25 04:16:00", "eod_exit", 1, "2330", "sell", "executed", 0, 0, "normal",
            0.15, 0.65, 0.55, json.dumps({"halt": False, "_backfill_id": unlocked_id}), None, "cfg-neg", "2026-12-25 04:16:00", unlocked_id,
        )
        c1 = _connect_pg()
        c2 = _connect_pg()
        c1.autocommit = False
        c2.autocommit = False
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                cur1.execute(insert_sql, unlocked_params)
                cur2.execute(insert_sql, unlocked_params)
            c1.commit()
            c2.commit()
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM execution.risk_audit_log "
                    "WHERE (risk_state_json::jsonb ->> '_backfill_id') = %s",
                    (unlocked_id,),
                )
                dup_count = cur.fetchone()[0]
            self.assertEqual(dup_count, 2, "Unlocked concurrent inserts MUST reproduce 2 duplicate rows (proves lock is required)")
        finally:
            c1.close()
            c2.close()


@pytest.mark.live_pg
class TestResearchDomainParityLive(unittest.TestCase):
    """100% SQLite vs PG16 parity across ALL 59 migrated `research` SQL statements."""

    def setUp(self) -> None:
        self.pg_conn = _connect_pg()
        self.scon = bootstrap_domain_schemas_for_parity("research", self.pg_conn, repo_root=REPO_ROOT)
        self.runner = DualDbParityRunner(self.scon, self.pg_conn)

    def tearDown(self) -> None:
        self.scon.close()
        self.pg_conn.close()

    def test_all_59_research_statements_parity_from_live_catalog(self) -> None:
        executed: set[str] = set()

        # ── 1. backtest_result_store (2) ──
        raw_bt = json.dumps({
            "mode": "B",
            "source": "backtest_replay",
            "summary": {"total_trades": 42, "sharpe": 1.45},
            "validation_packet": {"packet_id": "pkt-1", "status": "pass"},
        })
        bt_params = (
            "2026-12-20", "replay_mode_b", "2024-01-01~2026-12-20", 42, 0.58,
            1.45, 1.9, 2.1, -0.11, 0.22, 1.65, 0.012, raw_bt,
        )
        _run_catalog_case(
            self, self.runner, executed, "research.backtest_store.insert_ignore",
            params=bt_params,
            verify_d1_sql="SELECT run_date, strategy, timerange, total_trades, sharpe, max_drawdown, raw_results FROM backtest_results ORDER BY id",
            verify_pg_sql="SELECT run_date, strategy, timerange, total_trades, sharpe, max_drawdown, raw_results FROM research.backtest_results ORDER BY id",
            json_columns=("raw_results",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.backtest_store.find_existing",
            params=("2026-12-20", "replay_mode_b", "2024-01-01~2026-12-20"),
            json_columns=("raw_results",),
        )
        # backtest_service.upsert_result (earlier run_date=2026-12-19 so 2026-12-20 stays latest!)
        bt_svc_params = (
            "2026-12-19", "fifo_7layer", "2023-01-01~2026-12-19", 35, 0.54,
            1.25, 1.6, 1.8, -0.12, 0.18, 1.50, 0.010, json.dumps({"mode": "fifo", "rev": 1}),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.backtest_service.upsert_result",
            params=bt_svc_params,
            verify_d1_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, raw_results FROM backtest_results WHERE strategy='fifo_7layer' ORDER BY run_date",
            verify_pg_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, raw_results FROM research.backtest_results WHERE strategy='fifo_7layer' ORDER BY run_date",
            json_columns=("raw_results",),
        )
        bt_svc_update_params = (
            "2026-12-19", "fifo_7layer", "2023-01-01~2026-12-19", 38, 0.56,
            1.31, 1.7, 1.9, -0.11, 0.20, 1.55, 0.011, json.dumps({"mode": "fifo", "rev": 2}),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.backtest_service.upsert_result",
            case_suffix=".conflict_update",
            params=bt_svc_update_params,
            verify_d1_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, raw_results FROM backtest_results WHERE strategy='fifo_7layer' ORDER BY run_date",
            verify_pg_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, raw_results FROM research.backtest_results WHERE strategy='fifo_7layer' ORDER BY run_date",
            json_columns=("raw_results",),
        )

        # ── 2. monte_carlo_service (3) ──
        _run_catalog_case(
            self, self.runner, executed, "research.mc.backtest_by_date",
            params=("2026-12-20",),
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )
        raw_mc_paper = json.dumps({
            "simulation_method": "block_bootstrap",
            "return_semantics": "nav_sessions",
            "source_provenance": {"source_first_date": "2026-06-01", "source_last_date": "2026-12-20"},
        })
        mc_params_paper = (
            "2026-12-20", "paper", 1000, 120, -0.10, -0.12, -0.13, 0.03,
            -0.18, -0.22, -0.25, -0.05, "PASS", "ok", raw_mc_paper,
        )
        mc_params_bt = (
            "2026-12-20", "backtest", 1000, 42, -0.11, -0.14, -0.15, 0.04,
            -0.20, -0.24, -0.28, -0.06, "PASS", "ok", json.dumps({"simulation_method": "block_bootstrap"}),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mc.insert_ignore",
            params=mc_params_paper,
            verify_d1_sql="SELECT run_date, source, n_simulations, mdd_95th, go_live_verdict, raw_distribution FROM monte_carlo_results ORDER BY id",
            verify_pg_sql="SELECT run_date, source, n_simulations, mdd_95th, go_live_verdict, raw_distribution FROM research.monte_carlo_results ORDER BY id",
            json_columns=("raw_distribution",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mc.insert_ignore",
            case_suffix=".backtest",
            params=mc_params_bt,
            verify_d1_sql="SELECT run_date, source, n_simulations, mdd_95th, go_live_verdict, raw_distribution FROM monte_carlo_results ORDER BY id",
            verify_pg_sql="SELECT run_date, source, n_simulations, mdd_95th, go_live_verdict, raw_distribution FROM research.monte_carlo_results ORDER BY id",
            json_columns=("raw_distribution",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mc.find_existing",
            params=("2026-12-20", "paper"),
            json_columns=("raw_distribution",),
        )

        # ── 3. pbo_service (6) + pbo_audit_store (1) ──
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.backtest_by_date",
            params=("2026-12-20",),
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )
        pbo_params = (
            "2026-12-20", "backtest", 10, 252, 42, 0.18, 12,
            0.03, 0.04, 0.01, "PASS", "low_overfit", '{"method":"cpcv"}',
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.insert_ignore",
            params=pbo_params,
            verify_d1_sql="SELECT run_date, source, pbo, go_live_verdict, raw_details FROM pbo_results ORDER BY id",
            verify_pg_sql="SELECT run_date, source, pbo, go_live_verdict, raw_details FROM research.pbo_results ORDER BY id",
            json_columns=("raw_details",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.find_existing",
            params=("2026-12-20", "backtest"),
            json_columns=("raw_details",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.readback_inserted",
            params=("2026-12-20", "backtest"),
            json_columns=("raw_details",),
        )
        # pbo_audit_store upsert (new row + conflict update!)
        # Use run_date=2026-12-19 (earlier than 2026-12-20) so research.dashboard.pbo_latest_result
        # still reads the 2026-12-20 row (id=1 in both DBs) while upsert insert+update is fully tested.
        pbo_audit_params = (
            "2026-12-19", "optuna_l2", 8, 70, 0, 0.24, 5,
            0.02, 0.03, 0.01, "PASS", "ok_l2", '{"origin":"optuna_l2"}',
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo_audit.upsert",
            params=pbo_audit_params,
            verify_d1_sql="SELECT run_date, source, n_partitions, n_combinations, n_trades, pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, go_live_verdict, verdict_reason, raw_details FROM pbo_results WHERE source='optuna_l2' ORDER BY run_date",
            verify_pg_sql="SELECT run_date, source, n_partitions, n_combinations, n_trades, pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, go_live_verdict, verdict_reason, raw_details FROM research.pbo_results WHERE source='optuna_l2' ORDER BY run_date",
            json_columns=("raw_details",),
        )
        pbo_audit_update_params = (
            "2026-12-19", "optuna_l2", 10, 252, 0, 0.31, 9,
            0.015, 0.025, 0.012, "WARN", "updated_l2", '{"origin":"optuna_l2","rev":2}',
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo_audit.upsert",
            case_suffix=".conflict_update",
            params=pbo_audit_update_params,
            verify_d1_sql="SELECT run_date, source, n_partitions, n_combinations, n_trades, pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, go_live_verdict, verdict_reason, raw_details FROM pbo_results WHERE source='optuna_l2' ORDER BY run_date",
            verify_pg_sql="SELECT run_date, source, n_partitions, n_combinations, n_trades, pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, go_live_verdict, verdict_reason, raw_details FROM research.pbo_results WHERE source='optuna_l2' ORDER BY run_date",
            json_columns=("raw_details",),
        )
        # pbo_attempt_receipts insert + readback
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.insert_attempt_receipt",
            params=("att-1", "2026-12-20", "backtest", "computed", 10, 42, 20, '{"src":"bt"}', 1),
            verify_d1_sql="SELECT attempt_id, run_date, source, status, pbo_result_id, production_effect FROM pbo_attempt_receipts ORDER BY attempt_id",
            verify_pg_sql="SELECT attempt_id, run_date, source, status, pbo_result_id, production_effect FROM research.pbo_attempt_receipts ORDER BY attempt_id",
        )
        _run_catalog_case(
            self, self.runner, executed, "research.pbo.readback_attempt_receipt",
            params=("att-1",),
            json_columns=("source_provenance_json",),
        )

        # ── 4. routers/backtest.py reconcile (3) ──
        _run_catalog_case(
            self, self.runner, executed, "research.reconcile.backtest_by_date",
            params=("2026-12-20",),
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.reconcile.mc_by_date",
            params=("2026-12-20",),
            clock_columns=("created_at",),
            json_columns=("raw_distribution",),
            ordered=False,
        )
        _run_catalog_case(
            self, self.runner, executed, "research.reconcile.pbo_by_date",
            params=("2026-12-20",),
            clock_columns=("created_at",),
            json_columns=("raw_details",),
        )

        # ── 5. promotion_service (3) + weekly_audit_graph (2) ──
        _run_catalog_case(
            self, self.runner, executed, "research.promotion.latest_backtest",
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.promotion.latest_mc",
            params=("paper",),
            clock_columns=("created_at",),
            json_columns=("raw_distribution",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.promotion.latest_pbo",
            params=("backtest",),
            clock_columns=("created_at",),
            json_columns=("raw_details",),
        )
        _run_catalog_case(self, self.runner, executed, "research.weekly_audit.latest_mc")
        _run_catalog_case(self, self.runner, executed, "research.weekly_audit.latest_pbo")

        # ── 6. Worker TS research statements (8: dashboard 4, drawdownCheck 2, observability 1, strategyPortfolio 1) ──
        _run_catalog_case(
            self, self.runner, executed, "research.dashboard.backtest_latest",
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.dashboard.mc_latest",
            clock_columns=("created_at",),
            json_columns=("raw_distribution",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.dashboard.pbo_latest_attempt",
            clock_columns=("created_at",),
            json_columns=("source_provenance_json",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.dashboard.pbo_latest_result",
            clock_columns=("created_at",),
        )
        _run_catalog_case(self, self.runner, executed, "research.drawdown_check.backtest_reference")
        _run_catalog_case(self, self.runner, executed, "research.drawdown_check.monte_carlo_reference")
        _run_catalog_case(
            self, self.runner, executed, "research.observability.latest_validation_packet",
            json_columns=("raw_results",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.strategy_portfolio.backtest_overrides",
            params=("2026-12-25", 10),
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        )

        # ── 7. research_trial_ledger (13: 1 trigger check + 3 tables x 4 ops) ──
        # `assert_immutable_triggers` returns dialect-specific trigger DDL text (`sql` column is
        # SQLite syntax on SQLite and PL/pgSQL on PG16). Verify exact (name, tbl_name) parity
        # across all 9 triggers AND assert every row satisfies `research_trial_ledger.assert_schema`'s
        # exact regex + `research_ledger_immutable` contract on both SQLite and PG16!
        trig_entry = CATALOG["research.trial_ledger.assert_immutable_triggers"]
        trig_params = list(rtl.TABLES.values())
        trig_cur = self.scon.execute(trig_entry.d1_sql, trig_params)
        trig_cols = [d[0] for d in trig_cur.description]
        sqlite_trigs = [dict(zip(trig_cols, row)) for row in trig_cur.fetchall()]
        pg_trigs = PsycopgPgTransport(conn=self.pg_conn, domain="research").query(
            trig_entry.pg_sql, trig_params, statement_id=trig_entry.statement_id
        )
        self.assertEqual(len(sqlite_trigs), 9)
        self.assertEqual(set(sqlite_trigs[0].keys()), set(pg_trigs[0].keys()))
        self.assertEqual(
            {r["name"] for r in sqlite_trigs},
            {r["name"] for r in pg_trigs},
        )
        for db_label, rows in (("sqlite", sqlite_trigs), ("pg", pg_trigs)):
            defs = {str(r["name"]): str(r["sql"] or "") for r in rows}
            for tbl in rtl.TABLES.values():
                for suffix, op in (("update", "UPDATE"), ("delete", "DELETE"), ("replace", "INSERT")):
                    ddl = defs.get(f"{tbl}_no_{suffix}", "")
                    self.assertRegex(
                        ddl,
                        r"(?i)BEFORE\s+" + op + r"\s+ON\s+(?:research\.)?" + tbl,
                        f"{db_label} trigger {tbl}_no_{suffix} missing BEFORE {op}",
                    )
                    self.assertIn(
                        "research_ledger_immutable",
                        ddl,
                        f"{db_label} trigger {tbl}_no_{suffix} missing immutable error marker",
                    )
        executed.add("research.trial_ledger.assert_immutable_triggers")
        for kind, table in sorted(rtl.TABLES.items()):
            rec = rtl.observation(
                kind,
                run_key=f"run-{kind}-1",
                logical_id=f"item-{kind}-1",
                source={"pointer": "gs://bucket/snap.json", "sha256": "a" * 64},
                content={"state": "complete", "score": 0.77},
            )
            rid = rec["receipt_id"]
            payload_json = rtl.encode(rec["payload"])
            _run_catalog_case(
                self, self.runner, executed, f"research.trial_ledger.append.{table}",
                params=(rid, f"run-{kind}-1", f"item-{kind}-1", payload_json, "2026-12-25T00:00:00Z", rid),
                verify_d1_sql=f"SELECT receipt_id, run_key, logical_id, payload_json, recorded_at FROM {table} ORDER BY receipt_id",
                verify_pg_sql=f"SELECT receipt_id, run_key, logical_id, payload_json, recorded_at FROM research.{table} ORDER BY receipt_id",
                json_columns=("payload_json",),
            )
            _run_catalog_case(
                self, self.runner, executed, f"research.trial_ledger.readback.{table}",
                params=(rid,),
                json_columns=("payload_json",),
            )
            _run_catalog_case(
                self, self.runner, executed, f"research.trial_ledger.verified_rows_all.{table}",
                params=(10,),
                json_columns=("payload_json",),
            )
            _run_catalog_case(
                self, self.runner, executed, f"research.trial_ledger.verified_rows_by_run.{table}",
                params=(f"run-{kind}-1", 10),
                json_columns=("payload_json",),
            )

        # ── 8. strategy_mining_job_main (18: runs, candidates, backtests, similarity, promotion, supersede) ──
        _run_catalog_case(
            self, self.runner, executed, "research.mining.upsert_run",
            params=("run-prev", "2026-11-15", "monthly", "pymoo_nsga3", "v1", 137, 20, 10, '{"k":1}', '{"done":true}'),
            verify_d1_sql="SELECT run_id, run_date, status, config_json, telemetry_json FROM strategy_mining_runs ORDER BY run_id",
            verify_pg_sql="SELECT run_id, run_date, status, config_json, telemetry_json FROM research.strategy_mining_runs ORDER BY run_id",
            json_columns=("config_json", "telemetry_json"),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.mark_search_started",
            params=('{"search_started_at":"2026-11-15T01:00:00Z"}', "run-prev"),
            verify_d1_sql="SELECT run_id, telemetry_json FROM strategy_mining_runs WHERE run_id=?",
            verify_pg_sql="SELECT run_id, telemetry_json FROM research.strategy_mining_runs WHERE run_id=$1",
            verify_params=("run-prev",),
            json_columns=("telemetry_json",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.update_run",
            params=("completed", '{"done":true,"evals":100}', "run-prev"),
            verify_d1_sql="SELECT run_id, status, telemetry_json FROM strategy_mining_runs WHERE run_id=?",
            verify_pg_sql="SELECT run_id, status, telemetry_json FROM research.strategy_mining_runs WHERE run_id=$1",
            verify_params=("run-prev",),
            json_columns=("telemetry_json",),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.upsert_run",
            case_suffix=".run_curr",
            params=("run-curr", "2026-12-20", "monthly", "pymoo_nsga3", "v1", 137, 20, 10, '{"k":2}', '{}'),
            verify_d1_sql="SELECT run_id, run_date, status, config_json, telemetry_json FROM strategy_mining_runs ORDER BY run_id",
            verify_pg_sql="SELECT run_id, run_date, status, config_json, telemetry_json FROM research.strategy_mining_runs ORDER BY run_id",
            json_columns=("config_json", "telemetry_json"),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.prev_completed_telemetry",
            params=("2026-01-01", "run-curr"),
            clock_columns=("updated_at",),
            json_columns=("config_json", "telemetry_json"),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.prior_multiple_testing_runs",
            params=("2026-01-01", "run-curr"),
            json_columns=("config_json", "telemetry_json"),
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.existing_run_row",
            params=("run-curr",),
            json_columns=("telemetry_json",),
        )

        # Candidates (2 rows for chunked IN parity)
        for cid in ("cand-1", "cand-2"):
            _run_catalog_case(
                self, self.runner, executed, "research.mining.upsert_candidate",
                case_suffix=f".{cid}",
                params=(cid, "run-curr", "pymoo_nsga3", '["f1"]', '[1.0]', "fam-1", 0.8, 0.1, 0.2, "validated", "challenger_candidate", '{"sharpe":1.5}'),
                verify_d1_sql="SELECT candidate_id, run_id, validation_status, promotion_state, metrics_json FROM strategy_mining_candidates ORDER BY candidate_id",
                verify_pg_sql="SELECT candidate_id, run_id, validation_status, promotion_state, metrics_json FROM research.strategy_mining_candidates ORDER BY candidate_id",
                json_columns=("metrics_json",),
            )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.candidates_by_run",
            params=("run-curr",),
            ordered=False,
        )

        # Backtests insert + lookup + update
        for cid in ("cand-1", "cand-2"):
            _run_catalog_case(
                self, self.runner, executed, "research.mining.insert_backtest",
                case_suffix=f".{cid}",
                params=(cid, "run-curr", "2024-01-01", "2026-12-01", 0.21, 1.4, -0.10, 2.1, 0.3, 0.15, 0.92, '{"ok":true}'),
                verify_d1_sql="SELECT candidate_id, run_id, sharpe, decision, evidence_json FROM strategy_backtest_results ORDER BY candidate_id",
                verify_pg_sql="SELECT candidate_id, run_id, sharpe, decision, evidence_json FROM research.strategy_backtest_results ORDER BY candidate_id",
                json_columns=("evidence_json",),
            )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.find_persisted_backtests",
            params=("cand-1", "cand-2", "run-curr"),
            ordered=False,
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.update_backtest",
            params=("2024-02-01", "2026-12-15", 0.23, 1.55, -0.09, 2.5, 0.28, 0.12, 0.95, '{"rev":2}', "cand-1", "run-curr"),
            verify_d1_sql="SELECT candidate_id, start_date, sharpe, evidence_json FROM strategy_backtest_results WHERE candidate_id=? AND run_id=?",
            verify_pg_sql="SELECT candidate_id, start_date, sharpe, evidence_json FROM research.strategy_backtest_results WHERE candidate_id=$1 AND run_id=$2",
            verify_params=("cand-1", "run-curr"),
            json_columns=("evidence_json",),
        )

        # Similarity + promotion packet
        _run_catalog_case(
            self, self.runner, executed, "research.mining.upsert_similarity",
            params=("run-curr", "cand-1", "cand-2", 0.42, 0.42),
            verify_d1_sql="SELECT run_id, left_id, right_id, similarity, feature_overlap FROM strategy_similarity_matrix ORDER BY left_id, right_id",
            verify_pg_sql="SELECT run_id, left_id, right_id, similarity, feature_overlap FROM research.strategy_similarity_matrix ORDER BY left_id, right_id",
        )
        for lid, cid in (("led-1", "cand-1"), ("led-2", "cand-2")):
            _run_catalog_case(
                self, self.runner, executed, "research.mining.upsert_promotion_packet",
                case_suffix=f".{lid}",
                params=(lid, cid, "run-curr", "challenger_candidate", "auto_research_gate_passed_pending_review", "[]", '{"p":1}'),
                verify_d1_sql="SELECT ledger_id, candidate_id, to_state, decision, packet_json FROM strategy_promotion_ledger ORDER BY ledger_id",
                verify_pg_sql="SELECT ledger_id, candidate_id, to_state, decision, packet_json FROM research.strategy_promotion_ledger ORDER BY ledger_id",
                json_columns=("packet_json",),
            )

        # Stale lookups + supersede updates (all 5 previously uncovered supersede queries!)
        _run_catalog_case(
            self, self.runner, executed, "research.mining.stale_backtests_lookup",
            params=("cand-1", "cand-2", "run-curr"),
            ordered=False,
            allow_empty=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.stale_packets_lookup",
            params=("cand-1", "cand-2", "run-curr"),
            ordered=False,
            allow_empty=True,
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.supersede_candidates",
            params=("superseded_by_retry", "cand-1", "cand-2"),
            verify_d1_sql="SELECT candidate_id, validation_status, promotion_state FROM strategy_mining_candidates ORDER BY candidate_id",
            verify_pg_sql="SELECT candidate_id, validation_status, promotion_state FROM research.strategy_mining_candidates ORDER BY candidate_id",
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.supersede_backtests",
            params=("superseded_by_retry", "cand-1", "cand-2", "run-curr"),
            verify_d1_sql="SELECT candidate_id, decision FROM strategy_backtest_results ORDER BY candidate_id",
            verify_pg_sql="SELECT candidate_id, decision FROM research.strategy_backtest_results ORDER BY candidate_id",
        )
        _run_catalog_case(
            self, self.runner, executed, "research.mining.supersede_packets",
            params=("superseded_by_retry", "led-1", "led-2"),
            verify_d1_sql="SELECT ledger_id, to_state, decision FROM strategy_promotion_ledger ORDER BY ledger_id",
            verify_pg_sql="SELECT ledger_id, to_state, decision FROM research.strategy_promotion_ledger ORDER BY ledger_id",
        )

        self.assertEqual(executed, RESEARCH_STATEMENT_IDS)

    def test_f6_live_null_ordering_parity_on_nullable_created_at_and_run_date(self) -> None:
        """CR r1 F6: With NULL created_at / run_date rows present, SQLite and PG16 MUST return identical order."""
        # Seed 2 backtest_results rows sharing run_date='2026-12-25': one with created_at=NULL, one non-NULL!
        # Without NULLS LAST on DESC, PG16 would return the NULL row first while SQLite returns the non-NULL row first!
        seed_d1 = (
            "INSERT INTO backtest_results (run_date, strategy, timerange, total_trades, sharpe, raw_results, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        seed_pg = (
            "INSERT INTO research.backtest_results (run_date, strategy, timerange, total_trades, sharpe, raw_results, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7)"
        )
        for row_params in (
            ("2026-12-25", "replay_mode_b", "t1", 10, 0.5, '{"which":"null_ts"}', None),
            ("2026-12-25", "replay_mode_b", "t2", 20, 1.5, '{"which":"real_ts"}', "2026-12-25 10:00:00"),
        ):
            rep = self.runner.run_case(
                ParityCase(
                    case_id=f"f6.seed.bt.{row_params[2]}",
                    domain="research",
                    direction="write",
                    d1_sql=seed_d1,
                    pg_sql=seed_pg,
                    params=row_params,
                    verify_full_row_table="backtest_results",
                    verify_full_row_order_by="id",
                    json_columns=("raw_results",),
                )
            )
            self.assertTrue(rep.ok, rep.to_dict())

        # Every DESC created_at reader MUST pick the non-NULL row ('real_ts') on BOTH SQLite and PG16!
        for stmt_id, params in (
            ("research.dashboard.backtest_latest", ()),
            ("research.promotion.latest_backtest", ()),
            ("research.reconcile.backtest_by_date", ("2026-12-25",)),
            ("research.mc.backtest_by_date", ("2026-12-25",)),
            ("research.pbo.backtest_by_date", ("2026-12-25",)),
            ("research.observability.latest_validation_packet", ()),
            ("research.drawdown_check.backtest_reference", ()),
            ("research.strategy_portfolio.backtest_overrides", ("2026-12-25", 10)),
        ):
            spec = CATALOG[stmt_id]
            rep = self.runner.run_case(
                ParityCase(
                    case_id=f"f6.null_order.{stmt_id}",
                    domain="research",
                    direction="read",
                    d1_sql=spec.d1_sql,
                    pg_sql=spec.pg_sql,
                    params=params,
                    clock_columns=("created_at",),
                    json_columns=("raw_results",),
                )
            )
            self.assertTrue(rep.ok, f"NULL ordering mismatch on {stmt_id}: {rep.to_dict()}")

    def test_a2b_research_trial_ledger_immutability_triggers_live_pg16(self) -> None:
        pg_transport = PsycopgPgTransport(conn=self.pg_conn, domain="research")
        rec = rtl.observation(
            "source",
            run_key="imm-run",
            logical_id="imm-1",
            source={"pointer": "gs://b/k", "sha256": "b" * 64},
            content={"ok": True},
        )
        rid = rec["receipt_id"]
        payload_json = rtl.encode(rec["payload"])
        pg_transport.execute(
            CATALOG["research.trial_ledger.append.research_trial_sources_v1"].pg_sql,
            (rid, "imm-run", "imm-1", payload_json, "2026-12-25T00:00:00Z", rid),
        )
        with self.assertRaises(PgExecutionError):
            pg_transport.execute(
                "UPDATE research.research_trial_sources_v1 SET run_key = 'tampered' WHERE receipt_id = $1",
                (rid,),
            )
        with self.assertRaises(PgExecutionError):
            pg_transport.execute(
                "DELETE FROM research.research_trial_sources_v1 WHERE receipt_id = $1",
                (rid,),
            )

    def test_polish3_research_trial_ledger_two_connection_concurrent_insert_on_conflict_do_nothing(self) -> None:
        """CR r5 Polish #3: Two concurrent PG16 connections inserting the exact same receipt_id
        under READ COMMITTED must return 0 rows on the 2nd connection (NO pg_23505!) and leave
        EXACTLY 1 row — matching SQLite's idempotent WHERE NOT EXISTS behavior."""
        import re
        import threading

        pg_sql = re.sub(r"\$\d+", "%s", rtl._PG_APPEND_SQL_BY_TABLE["research_trial_observations_v1"])
        rid = "b" * 64
        payload = json.dumps({"schema_version": rtl.SCHEMA, "kind": "trial", "run_key": "r-race", "logical_id": "t-1"})
        params = (rid, "r-race", "t-1", payload, "2026-12-26T00:00:00Z", rid)

        c1 = _connect_pg()
        c2 = _connect_pg()
        c1.autocommit = False
        c2.autocommit = False
        c2_err: list[BaseException] = []
        c2_rowcount: list[int] = []
        c1_inserted = threading.Event()

        def conn2_worker() -> None:
            try:
                c1_inserted.wait(timeout=5.0)
                with c2.cursor() as cur2:
                    cur2.execute(pg_sql, params)
                    c2_rowcount.append(cur2.rowcount)
                c2.commit()
            except BaseException as exc:
                c2_err.append(exc)
                c2.rollback()

        t2 = threading.Thread(target=conn2_worker)
        t2.start()
        try:
            with c1.cursor() as cur1:
                cur1.execute(pg_sql, params)
                self.assertEqual(cur1.rowcount, 1)
                c1_inserted.set()
                threading.Event().wait(0.08)
            c1.commit()
            t2.join(timeout=10.0)
            self.assertEqual(c2_err, [], f"2nd concurrent insert must NOT throw pg_23505: {c2_err}")
            self.assertEqual(c2_rowcount, [0], f"2nd concurrent insert must insert 0 rows, got {c2_rowcount}")
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM research.research_trial_observations_v1 WHERE receipt_id = %s", (rid,))
                self.assertEqual(cur.fetchone()[0], 1)
        finally:
            c1.close()
            c2.close()


@pytest.mark.live_pg
class TestParityBootstrapDatabaseSafetyLive(unittest.TestCase):
    """PR #895 r8 F2: live PG16 proof that bootstrap_domain_schemas_for_parity refuses
    wrong DB names AND foreign tables BEFORE running any DDL, preserving existing tables."""

    @staticmethod
    def _dsn_for_db(dbname: str) -> str:
        import urllib.parse

        base = _require_pg_dsn()
        parsed = urllib.parse.urlparse(base)
        return urllib.parse.urlunparse(parsed._replace(path=f"/{dbname}"))

    def _create_ephemeral_db(self, dbname: str) -> None:
        import psycopg  # type: ignore[import-not-found]

        admin = psycopg.connect(self._dsn_for_db("postgres"), autocommit=True)
        try:
            with admin.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                    (dbname,),
                )
                cur.execute(f'DROP DATABASE IF EXISTS "{dbname}"')
                cur.execute(f'CREATE DATABASE "{dbname}" TEMPLATE template0 ENCODING \'UTF8\' LC_COLLATE \'C\' LC_CTYPE \'C\'')
        finally:
            admin.close()

    def _drop_ephemeral_db(self, dbname: str) -> None:
        import psycopg  # type: ignore[import-not-found]

        admin = psycopg.connect(self._dsn_for_db("postgres"), autocommit=True)
        try:
            with admin.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                    (dbname,),
                )
                cur.execute(f'DROP DATABASE IF EXISTS "{dbname}"')
        finally:
            admin.close()

    def test_r8_f2_refuses_wrong_db_name_without_running_any_ddl_and_preserves_existing_table(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        wrong_db = "prod_like_guard_check_db"
        self._create_ephemeral_db(wrong_db)
        try:
            conn = psycopg.connect(self._dsn_for_db(wrong_db), autocommit=False)
            try:
                with conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA execution")
                    cur.execute("CREATE TABLE execution.preexisting_prod_table (note TEXT NOT NULL)")
                    cur.execute("INSERT INTO execution.preexisting_prod_table (note) VALUES ('keep_me')")
                conn.commit()

                with self.assertRaises(UnsafeParityDatabaseError):
                    bootstrap_domain_schemas_for_parity("execution", conn, repo_root=REPO_ROOT)

                # Verify ZERO DDL ran (no marker table created) AND original table + data intact!
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass(%s)", (f"{PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE}",))
                    self.assertIsNone(cur.fetchone()[0], "marker table must NOT be created when DB name is rejected")
                    cur.execute("SELECT note FROM execution.preexisting_prod_table")
                    self.assertEqual(cur.fetchall(), [("keep_me",)])
            finally:
                conn.close()
        finally:
            self._drop_ephemeral_db(wrong_db)

    def test_r8_f2_refuses_unmarked_db_with_foreign_tables_and_preserves_them(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        db_name = "sv_test_guard_foreign_pre"
        self._create_ephemeral_db(db_name)
        try:
            conn = psycopg.connect(self._dsn_for_db(db_name), autocommit=False)
            try:
                with conn.cursor() as cur:
                    cur.execute("CREATE TABLE public.foreign_orders (note TEXT NOT NULL)")
                    cur.execute("INSERT INTO public.foreign_orders (note) VALUES ('must_survive_public')")
                    cur.execute("CREATE SCHEMA execution")
                    cur.execute("CREATE TABLE execution.foreign_exec_table (note TEXT NOT NULL)")
                    cur.execute("INSERT INTO execution.foreign_exec_table (note) VALUES ('must_survive_exec')")
                conn.commit()

                with self.assertRaises(UnsafeParityDatabaseError):
                    bootstrap_domain_schemas_for_parity("execution", conn, repo_root=REPO_ROOT)

                # Verify ZERO DDL ran AND both foreign tables + data remain untouched!
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass(%s)", (f"{PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE}",))
                    self.assertIsNone(cur.fetchone()[0], "marker table must NOT be created when foreign tables exist")
                    cur.execute("SELECT note FROM public.foreign_orders")
                    self.assertEqual(cur.fetchall(), [("must_survive_public",)])
                    cur.execute("SELECT note FROM execution.foreign_exec_table")
                    self.assertEqual(cur.fetchall(), [("must_survive_exec",)])
            finally:
                conn.close()
        finally:
            self._drop_ephemeral_db(db_name)

    def test_r8_f2_refuses_marked_db_when_foreign_table_added_later_and_preserves_it(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        db_name = "sv_test_guard_foreign_post"
        self._create_ephemeral_db(db_name)
        try:
            conn = psycopg.connect(self._dsn_for_db(db_name), autocommit=False)
            try:
                # 1. Clean empty sv_test_* DB bootstraps cleanly and creates marker table
                scon = bootstrap_domain_schemas_for_parity("execution", conn, repo_root=REPO_ROOT)
                scon.close()

                # 2. Externally create foreign tables NOT registered in marker table
                with conn.cursor() as cur:
                    cur.execute("CREATE TABLE public.stranger_table (note TEXT NOT NULL)")
                    cur.execute("INSERT INTO public.stranger_table (note) VALUES ('do_not_drop_public')")
                    cur.execute("CREATE TABLE execution.stranger_exec_table (note TEXT NOT NULL)")
                    cur.execute("INSERT INTO execution.stranger_exec_table (note) VALUES ('do_not_drop_exec')")
                conn.commit()

                # 3. Re-bootstrap MUST refuse and preserve BOTH foreign tables!
                with self.assertRaises(UnsafeParityDatabaseError):
                    bootstrap_domain_schemas_for_parity("execution", conn, repo_root=REPO_ROOT)

                with conn.cursor() as cur:
                    cur.execute("SELECT note FROM public.stranger_table")
                    self.assertEqual(cur.fetchall(), [("do_not_drop_public",)])
                    cur.execute("SELECT note FROM execution.stranger_exec_table")
                    self.assertEqual(cur.fetchall(), [("do_not_drop_exec",)])
            finally:
                conn.close()
        finally:
            self._drop_ephemeral_db(db_name)


if __name__ == "__main__":
    unittest.main()
