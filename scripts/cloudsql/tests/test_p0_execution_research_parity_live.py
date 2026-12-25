#!/usr/bin/env python3
"""Card #953 (P0, Deliverables 4 & 5): Live SQLite vs PostgreSQL 16 row-by-row &
column-by-column parity test suite covering 100% of migrated `execution` and `research`
SQL statements (both reads and writes), plus end-to-end `PgNativeRouting` execution
via `PsycopgPgTransport` and live mutation / immutability-trigger (A2b) tests.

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

from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
)
from services.broker_execution_repository import (  # noqa: E402
    D1BrokerExecutionRepository,
    _EXEC_INTENT_COLS,
    _EXEC_LEG_COLS,
    _EXEC_SQL_APPLY_EVENT_LEG,
    _EXEC_SQL_BACKFILL_LEG_ORDER_ID,
    _EXEC_SQL_CLAIM_LEG,
    _EXEC_SQL_DAILY_SIDE_COUNT,
    _EXEC_SQL_EVENTS_FOR_ORDER_ALL,
    _EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED,
    _EXEC_SQL_FIND_INTENT,
    _EXEC_SQL_GET_EVENT,
    _EXEC_SQL_GET_LEG,
    _EXEC_SQL_GET_LEG_INTENT_ID,
    _EXEC_SQL_INSERT_EVENT,
    _EXEC_SQL_INSERT_INTENT,
    _EXEC_SQL_INSERT_LEG,
    _EXEC_SQL_LINK_EVENT_LEG,
    _EXEC_SQL_LIST_LEGS,
    _EXEC_SQL_MARK_INTENT_SUBMITTING,
    _EXEC_SQL_MARK_SUBMIT_ACK,
    _EXEC_SQL_MARK_SUBMIT_REJECTED,
    _EXEC_SQL_MARK_SUBMIT_UNKNOWN,
    _EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG,
    _EXEC_SQL_RECOVERABLE_LEGS,
    _EXEC_SQL_REFRESH_INTENT_STATUS,
)
from services.pg_native_routing import (  # noqa: E402
    PgExecutionError,
    PsycopgPgTransport,
    create_frozen_flow_routing,
    flow_routing_scope,
)
from services import research_trial_ledger as rtl  # noqa: E402


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)"
        )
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


@pytest.mark.live_pg
class TestExecutionDomainParityLive(unittest.TestCase):
    """100% SQLite vs PG16 parity across all 29 migrated `execution` SQL statements."""

    def setUp(self) -> None:
        self.pg_conn = _connect_pg()
        self.scon = bootstrap_domain_schemas_for_parity("execution", self.pg_conn, repo_root=REPO_ROOT)
        self.runner = DualDbParityRunner(self.scon, self.pg_conn)

    def tearDown(self) -> None:
        self.scon.close()
        self.pg_conn.close()

    def _assert_case(self, case: ParityCase) -> None:
        rep = self.runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity failed for {case.case_id}: {rep.to_dict()}")

    def test_all_29_execution_statements_parity_and_redaction(self) -> None:
        # 1. Insert intent (ON CONFLICT DO NOTHING)
        intent_params = (
            "int-1", "idem-1", 1, "2026-12-25", "2330", "buy",
            "hash-1", "manual", 2000, 1050.5,
            '{"symbol":"2330","side":"buy"}', '{"idempotency_key":"idem-1"}',
        )
        self._assert_case(ParityCase(
            case_id="exec.intents.reserve",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_INSERT_INTENT.d1_sql,
            pg_sql=_EXEC_SQL_INSERT_INTENT.pg_sql,
            params=intent_params,
            verify_d1_sql="SELECT * FROM broker_execution_intents ORDER BY intent_id",
            verify_pg_sql=f"SELECT {_EXEC_INTENT_COLS} FROM execution.broker_execution_intents ORDER BY intent_id",
            clock_columns=("created_at", "updated_at"),
            json_columns=("intent_json", "packet_json"),
            redact_values=True,
        ))
        # Idempotent conflict check (0 rows changed)
        self._assert_case(ParityCase(
            case_id="exec.intents.reserve.idempotent",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_INSERT_INTENT.d1_sql,
            pg_sql=_EXEC_SQL_INSERT_INTENT.pg_sql,
            params=intent_params,
            redact_values=True,
        ))

        # 2. Daily side order count + find intent
        self._assert_case(ParityCase(
            case_id="exec.intents.daily_side_count",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_DAILY_SIDE_COUNT.d1_sql,
            pg_sql=_EXEC_SQL_DAILY_SIDE_COUNT.pg_sql,
            params=("2026-12-25", "buy"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.intents.find",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_FIND_INTENT.d1_sql,
            pg_sql=_EXEC_SQL_FIND_INTENT.pg_sql,
            params=("idem-1",),
            clock_columns=("created_at", "updated_at"),
            json_columns=("intent_json", "packet_json"),
            redact_values=True,
        ))

        # 3. Insert two legs (board_lot + odd_lot)
        for leg_id, leg_key, tag, lot_type, sh, bq in (
            ("leg-1", "0:board_lot", "TAG001", "board_lot", 1000, 1),
            ("leg-2", "1:odd_lot", "TAG002", "odd_lot", 500, 500),
            ("leg-3", "2:odd_lot", "TAG003", "odd_lot", 500, 500),
        ):
            self._assert_case(ParityCase(
                case_id=f"exec.legs.reserve.{leg_id}",
                domain="execution",
                direction="write",
                d1_sql=_EXEC_SQL_INSERT_LEG.d1_sql,
                pg_sql=_EXEC_SQL_INSERT_LEG.pg_sql,
                params=(leg_id, "int-1", leg_key, tag, lot_type, sh, bq),
                verify_d1_sql="SELECT * FROM broker_execution_legs ORDER BY leg_id",
                verify_pg_sql=f"SELECT {_EXEC_LEG_COLS} FROM execution.broker_execution_legs ORDER BY leg_id",
                clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
                redact_values=True,
            ))

        # 4. List legs
        self._assert_case(ParityCase(
            case_id="exec.legs.list",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_LIST_LEGS.d1_sql,
            pg_sql=_EXEC_SQL_LIST_LEGS.pg_sql,
            params=("int-1",),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        ))

        # 5. Claim leg (UPDATE ... RETURNING *) + mark intent SUBMITTING
        self._assert_case(ParityCase(
            case_id="exec.legs.claim",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_CLAIM_LEG.d1_sql,
            pg_sql=_EXEC_SQL_CLAIM_LEG.pg_sql,
            params=("int-1", "0:board_lot"),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.intents.mark_submitting",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_MARK_INTENT_SUBMITTING.d1_sql,
            pg_sql=_EXEC_SQL_MARK_INTENT_SUBMITTING.pg_sql,
            params=("int-1",),
            verify_d1_sql="SELECT intent_id, status, updated_at FROM broker_execution_intents WHERE intent_id=?",
            verify_pg_sql="SELECT intent_id, status, updated_at FROM execution.broker_execution_intents WHERE intent_id=$1",
            verify_params=("int-1",),
            clock_columns=("updated_at",),
            redact_values=True,
        ))

        # 6. Recoverable legs JOIN + get leg + get leg intent_id + match_leg (with NULL param!)
        self._assert_case(ParityCase(
            case_id="exec.legs.recoverable",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_RECOVERABLE_LEGS.d1_sql,
            pg_sql=_EXEC_SQL_RECOVERABLE_LEGS.pg_sql,
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.legs.get_by_id",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_GET_LEG.d1_sql,
            pg_sql=_EXEC_SQL_GET_LEG.pg_sql,
            params=("leg-1",),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.legs.get_intent_id",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_GET_LEG_INTENT_ID.d1_sql,
            pg_sql=_EXEC_SQL_GET_LEG_INTENT_ID.pg_sql,
            params=("leg-1",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.legs.match_order_or_tag_with_null",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG.d1_sql,
            pg_sql=_EXEC_SQL_MATCH_LEG_BY_ORDER_OR_TAG.pg_sql,
            params=(None, None, "TAG001", "TAG001"),
            clock_columns=("created_at", "updated_at", "claimed_at", "acknowledged_at", "completed_at"),
            redact_values=True,
        ))

        # 7. Backfill broker_order_id + mark_submit_ack + insert events + query events (all & unmatched) + link event
        self._assert_case(ParityCase(
            case_id="exec.legs.backfill_order_id",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_BACKFILL_LEG_ORDER_ID.d1_sql,
            pg_sql=_EXEC_SQL_BACKFILL_LEG_ORDER_ID.pg_sql,
            params=("ORD-100", "leg-1"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.legs.mark_submit_ack",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_MARK_SUBMIT_ACK.d1_sql,
            pg_sql=_EXEC_SQL_MARK_SUBMIT_ACK.pg_sql,
            params=("ACKNOWLEDGED", "ORD-100", "leg-1", "ORD-100"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.events.insert",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_INSERT_EVENT.d1_sql,
            pg_sql=_EXEC_SQL_INSERT_EVENT.pg_sql,
            params=(
                "evt-1", None, None, "ORD-100", "TAG001",
                "DEAL_CALLBACK", "filled", "2026-12-25T01:30:00Z", "seq-1",
                '{"filled_shares":1000,"price":1050.5}', "broker_ws",
            ),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.events.get_by_id",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_GET_EVENT.d1_sql,
            pg_sql=_EXEC_SQL_GET_EVENT.pg_sql,
            params=("evt-1",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.events.for_order_unmatched",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED.d1_sql,
            pg_sql=_EXEC_SQL_EVENTS_FOR_ORDER_UNMATCHED.pg_sql,
            params=("ORD-100", "TAG001"),
            clock_columns=("received_at",),
            json_columns=("payload_json",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.events.link_leg",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_LINK_EVENT_LEG.d1_sql,
            pg_sql=_EXEC_SQL_LINK_EVENT_LEG.pg_sql,
            params=("leg-1", "int-1", "evt-1"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.events.for_order_all",
            domain="execution",
            direction="read",
            d1_sql=_EXEC_SQL_EVENTS_FOR_ORDER_ALL.d1_sql,
            pg_sql=_EXEC_SQL_EVENTS_FOR_ORDER_ALL.pg_sql,
            params=("ORD-100", "TAG001"),
            clock_columns=("received_at",),
            json_columns=("payload_json",),
            redact_values=True,
        ))

        # 8. Apply event to leg (MAX -> GREATEST + COALESCE with NULL completed_at) + refresh intent status
        self._assert_case(ParityCase(
            case_id="exec.legs.apply_event_partial",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_APPLY_EVENT_LEG.d1_sql,
            pg_sql=_EXEC_SQL_APPLY_EVENT_LEG.pg_sql,
            params=("PARTIALLY_FILLED", 500, 1050.5, None, "leg-1"),
            verify_d1_sql="SELECT leg_id, status, filled_shares, average_fill_price, completed_at FROM broker_execution_legs WHERE leg_id=?",
            verify_pg_sql="SELECT leg_id, status, filled_shares, average_fill_price, completed_at FROM execution.broker_execution_legs WHERE leg_id=$1",
            verify_params=("leg-1",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.intents.refresh_status",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_REFRESH_INTENT_STATUS.d1_sql,
            pg_sql=_EXEC_SQL_REFRESH_INTENT_STATUS.pg_sql,
            params=("PARTIALLY_FILLED", "int-1"),
            redact_values=True,
        ))

        # 9. mark_submit_unknown (leg-2) + mark_submit_rejected (leg-3)
        self._assert_case(ParityCase(
            case_id="exec.legs.mark_submit_unknown",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_MARK_SUBMIT_UNKNOWN.d1_sql,
            pg_sql=_EXEC_SQL_MARK_SUBMIT_UNKNOWN.pg_sql,
            params=("timeout", "leg-2"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.legs.mark_submit_rejected",
            domain="execution",
            direction="write",
            d1_sql=_EXEC_SQL_MARK_SUBMIT_REJECTED.d1_sql,
            pg_sql=_EXEC_SQL_MARK_SUBMIT_REJECTED.pg_sql,
            params=("margin_insufficient", "leg-3"),
            redact_values=True,
        ))

        # 10. Worker TS queries: dailyExecutionPaperLineage.ts (2 reads), shadowEvidenceClocks.ts (1 read),
        #     monitoring/evidenceClocks.ts (1 read), riskAudit.ts (2 writes)
        self._assert_case(ParityCase(
            case_id="exec.lineage.intents_count",
            domain="execution",
            direction="read",
            d1_sql="SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=?",
            pg_sql="SELECT COUNT(*) AS count FROM execution.broker_execution_intents WHERE trade_date = $1",
            params=("2026-12-25",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.lineage.events_count",
            domain="execution",
            direction="read",
            d1_sql="SELECT COUNT(*) count FROM broker_execution_events WHERE date(event_time)=date(?) OR date(received_at)=date(?)",
            pg_sql=(
                "SELECT COUNT(*) AS count FROM execution.broker_execution_events "
                "WHERE sv_compat.sqlite_date(event_time) = sv_compat.sqlite_date($1::text) "
                "OR sv_compat.sqlite_date(received_at) = sv_compat.sqlite_date($2::text)"
            ),
            params=("2026-12-25", "2026-12-25"),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.shadow_clock.intents_30d",
            domain="execution",
            direction="read",
            d1_sql="SELECT trade_date, symbol, lower(side) AS side, status FROM broker_execution_intents WHERE trade_date >= date('now', '-30 days') ORDER BY trade_date DESC, symbol",
            pg_sql=(
                "SELECT trade_date, symbol, LOWER(side) AS side, status "
                "FROM execution.broker_execution_intents "
                "WHERE trade_date >= to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-30 days', 'YYYY-MM-DD') "
                "ORDER BY trade_date DESC, symbol"
            ),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.monitoring_clock.intents_since",
            domain="execution",
            direction="read",
            d1_sql="SELECT trade_date, symbol, lower(side) AS side, status FROM broker_execution_intents WHERE trade_date >= ?",
            pg_sql="SELECT trade_date, symbol, LOWER(side) AS side, status FROM execution.broker_execution_intents WHERE trade_date >= $1",
            params=("2026-12-01",),
            ordered=False,
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.risk_audit.insert",
            domain="execution",
            direction="write",
            d1_sql=(
                "INSERT INTO risk_audit_log "
                "(trigger_event, account_id, symbol, side, decision, halt, "
                "triggered_count, severity, max_position_pct, buy_conf_threshold, "
                "sell_conf_threshold, risk_state_json, order_validation_json, config_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            pg_sql=(
                "INSERT INTO execution.risk_audit_log "
                "(trigger_event, account_id, symbol, side, decision, halt, "
                "triggered_count, severity, max_position_pct, buy_conf_threshold, "
                "sell_conf_threshold, risk_state_json, order_validation_json, config_version) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)"
            ),
            params=(
                "intraday_buy", 1, "2330", "buy", "executed", 0,
                1, "elevated", 0.25, 0.55, 0.45,
                '{"halt":false}', '{"ok":true}', "v1",
            ),
            verify_d1_sql="SELECT trigger_event, account_id, symbol, side, decision, halt, severity, risk_state_json FROM risk_audit_log ORDER BY id",
            verify_pg_sql="SELECT trigger_event, account_id, symbol, side, decision, halt, severity, risk_state_json FROM execution.risk_audit_log ORDER BY id",
            json_columns=("risk_state_json",),
            redact_values=True,
        ))
        self._assert_case(ParityCase(
            case_id="exec.risk_audit.prune_90d",
            domain="execution",
            direction="write",
            d1_sql="DELETE FROM risk_audit_log WHERE timestamp < datetime('now', '-90 days')",
            pg_sql=(
                "DELETE FROM execution.risk_audit_log WHERE timestamp < "
                "to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-90 days', 'YYYY-MM-DD HH24:MI:SS')"
            ),
            redact_values=True,
        ))

    def test_end_to_end_broker_execution_repo_via_pg_routing_framework(self) -> None:
        packet = {
            "idempotency_key": "e2e-idem-1",
            "trade_date": "2026-12-25",
            "approval": {"scope": "pilot"},
            "intent": {
                "accountId": 1,
                "symbol": "2330",
                "side": "buy",
                "requestedShares": 1000,
                "limitPrice": 1020.0,
                "orderLegs": [{"lotType": "board_lot", "shares": 1000, "finlabQuantity": 1}],
            },
        }
        # Run on SQLite (D1 mode)
        d1_repo = D1BrokerExecutionRepository(
            query_fn=_sqlite_query_adapter(self.scon),
            execute_fn=_sqlite_exec_adapter(self.scon),
            routing=create_frozen_flow_routing({"execution": "d1"}),
        )
        d1_res = d1_repo.reserve_intent(packet)
        d1_leg = d1_repo.claim_leg(d1_res["intent_id"], "0:board_lot")
        assert d1_leg is not None
        d1_repo.mark_submit_ack(d1_leg["leg_id"], "ORD-E2E", {"status": "acked"})
        d1_repo.record_broker_event("DEAL_CALLBACK", {"broker_order_id": "ORD-E2E", "filled_shares": 1000, "price": 1020.0, "status": "filled"}, source="ws")
        d1_life = d1_repo.intent_lifecycle("e2e-idem-1")

        # Run on PG16 (PG mode, zero D1 calls!)
        def _forbid_d1(*args, **kwargs):
            raise AssertionError("D1 MUST NOT be called in PG mode")

        pg_transport = PsycopgPgTransport(conn=self.pg_conn, domain="execution")
        pg_ctx = create_frozen_flow_routing({"execution": "pg"}, pg_transports={"execution": pg_transport})
        pg_repo = D1BrokerExecutionRepository(query_fn=_forbid_d1, execute_fn=_forbid_d1, routing=pg_ctx)

        pg_res = pg_repo.reserve_intent(packet)
        pg_leg = pg_repo.claim_leg(pg_res["intent_id"], "0:board_lot")
        assert pg_leg is not None
        pg_repo.mark_submit_ack(pg_leg["leg_id"], "ORD-E2E", {"status": "acked"})
        pg_repo.record_broker_event("DEAL_CALLBACK", {"broker_order_id": "ORD-E2E", "filled_shares": 1000, "price": 1020.0, "status": "filled"}, source="ws")
        pg_life = pg_repo.intent_lifecycle("e2e-idem-1")

        assert d1_life is not None and pg_life is not None
        self.assertEqual(d1_life["execution_outcome"], pg_life["execution_outcome"])
        self.assertEqual(d1_life["intent"]["status"], pg_life["intent"]["status"])
        self.assertEqual(d1_life["legs"][0]["filled_shares"], pg_life["legs"][0]["filled_shares"])
        self.assertEqual(d1_life["legs"][0]["average_fill_price"], pg_life["legs"][0]["average_fill_price"])


@pytest.mark.live_pg
class TestResearchDomainParityLive(unittest.TestCase):
    """100% SQLite vs PG16 parity across all migrated `research` SQL statements."""

    def setUp(self) -> None:
        self.pg_conn = _connect_pg()
        self.scon = bootstrap_domain_schemas_for_parity("research", self.pg_conn, repo_root=REPO_ROOT)
        self.runner = DualDbParityRunner(self.scon, self.pg_conn)

    def tearDown(self) -> None:
        self.scon.close()
        self.pg_conn.close()

    def _assert_case(self, case: ParityCase) -> None:
        rep = self.runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity failed for {case.case_id}: {rep.to_dict()}")

    def test_backtest_mc_pbo_dashboard_and_drawdown_parity(self) -> None:
        raw_bt = json.dumps({"validation_packet": {"status": "pass"}, "summary": {"sharpe": 1.42}})
        # 1. backtest_result_store INSERT OR IGNORE + backtest_service INSERT OR REPLACE
        self._assert_case(ParityCase(
            case_id="research.backtest.insert_ignore",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR IGNORE INTO backtest_results "
                "(run_date, strategy, timerange, total_trades, win_rate, "
                "sharpe, sortino, calmar, max_drawdown, cagr, "
                "profit_factor, expectancy, raw_results) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            pg_sql=(
                "INSERT INTO research.backtest_results "
                "(run_date, strategy, timerange, total_trades, win_rate, "
                "sharpe, sortino, calmar, max_drawdown, cagr, "
                "profit_factor, expectancy, raw_results) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) "
                "ON CONFLICT DO NOTHING"
            ),
            params=("2026-12-25", "replay_mode_b", "2024-01-01~2026-12-25", 120, 0.56, 1.42, 2.1, 1.8, 0.12, 0.22, 1.65, 0.015, raw_bt),
            verify_d1_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, max_drawdown, raw_results FROM backtest_results ORDER BY id",
            verify_pg_sql="SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, max_drawdown, raw_results FROM research.backtest_results ORDER BY id",
            json_columns=("raw_results",),
        ))
        # Upsert existing (run_date, strategy, timerange) via INSERT OR REPLACE -> ON CONFLICT DO UPDATE
        raw_bt_v2 = json.dumps({"validation_packet": {"status": "pass_v2"}, "summary": {"sharpe": 1.55}})
        self._assert_case(ParityCase(
            case_id="research.backtest.upsert_replace",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR REPLACE INTO backtest_results "
                "(run_date, strategy, timerange, total_trades, win_rate, "
                "sharpe, sortino, calmar, max_drawdown, cagr, "
                "profit_factor, expectancy, raw_results) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            pg_sql=(
                "INSERT INTO research.backtest_results "
                "(run_date, strategy, timerange, total_trades, win_rate, "
                "sharpe, sortino, calmar, max_drawdown, cagr, "
                "profit_factor, expectancy, raw_results) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) "
                "ON CONFLICT (run_date, strategy, timerange) DO UPDATE SET "
                "total_trades = EXCLUDED.total_trades, win_rate = EXCLUDED.win_rate, "
                "sharpe = EXCLUDED.sharpe, sortino = EXCLUDED.sortino, calmar = EXCLUDED.calmar, "
                "max_drawdown = EXCLUDED.max_drawdown, cagr = EXCLUDED.cagr, "
                "profit_factor = EXCLUDED.profit_factor, expectancy = EXCLUDED.expectancy, "
                "raw_results = EXCLUDED.raw_results, "
                "created_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
            ),
            params=("2026-12-25", "replay_mode_b", "2024-01-01~2026-12-25", 130, 0.58, 1.55, 2.2, 1.9, 0.11, 0.24, 1.72, 0.018, raw_bt_v2),
            verify_d1_sql="SELECT run_date, strategy, total_trades, sharpe, raw_results, created_at FROM backtest_results ORDER BY run_date",
            verify_pg_sql="SELECT run_date, strategy, total_trades, sharpe, raw_results, created_at FROM research.backtest_results ORDER BY run_date",
            clock_columns=("created_at",),
            json_columns=("raw_results",),
        ))

        # 2. Monte Carlo insert + reads (including paperDrawdownCheck CTE + sv_compat.json_valid/json_extract!)
        raw_mc = json.dumps({
            "simulation_method": "regime_block_bootstrap",
            "return_semantics": "daily_paper_nav_return",
            "source_provenance": {"source_first_date": "2026-01-02", "source_last_date": "2026-12-24"},
        })
        self._assert_case(ParityCase(
            case_id="research.mc.insert_ignore",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR IGNORE INTO monte_carlo_results "
                "(run_date, source, n_simulations, n_trades, "
                "historical_mdd, mdd_median, mdd_mean, mdd_std, "
                "mdd_95th, mdd_99th, mdd_worst, mdd_best, "
                "go_live_verdict, verdict_reason, raw_distribution) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            pg_sql=(
                "INSERT INTO research.monte_carlo_results "
                "(run_date, source, n_simulations, n_trades, "
                "historical_mdd, mdd_median, mdd_mean, mdd_std, "
                "mdd_95th, mdd_99th, mdd_worst, mdd_best, "
                "go_live_verdict, verdict_reason, raw_distribution) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) "
                "ON CONFLICT DO NOTHING"
            ),
            params=("2026-12-25", "paper", 1000, 45, 0.08, 0.09, 0.095, 0.02, 0.14, 0.18, 0.22, 0.04, "PASS", "ok", raw_mc),
        ))
        self._assert_case(ParityCase(
            case_id="research.drawdown_check.mc_cte_json",
            domain="research",
            direction="read",
            d1_sql=(
                "WITH m AS (SELECT * FROM monte_carlo_results WHERE source = 'paper' ORDER BY run_date DESC, created_at DESC, id DESC LIMIT 1) "
                "SELECT id, run_date, source, n_simulations, n_trades, mdd_95th, "
                "CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.simulation_method') END AS simulation_method, "
                "CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.return_semantics') END AS return_semantics, "
                "CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.source_provenance.source_first_date') END AS source_first_date, "
                "CASE WHEN json_valid(raw_distribution) THEN json_extract(raw_distribution, '$.source_provenance.source_last_date') END AS source_last_date "
                "FROM m"
            ),
            pg_sql=(
                "WITH m AS (SELECT * FROM research.monte_carlo_results WHERE source = 'paper' ORDER BY run_date DESC, created_at DESC, id DESC LIMIT 1) "
                "SELECT id, run_date, source, n_simulations, n_trades, mdd_95th, "
                "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.simulation_method') END AS simulation_method, "
                "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.return_semantics') END AS return_semantics, "
                "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.source_provenance.source_first_date') END AS source_first_date, "
                "CASE WHEN sv_compat.json_valid(raw_distribution) THEN sv_compat.json_extract(raw_distribution, '$.source_provenance.source_last_date') END AS source_last_date "
                "FROM m"
            ),
        ))

        # 3. PBO results + PBO attempt receipts + dashboard LEFT JOIN
        self._assert_case(ParityCase(
            case_id="research.pbo.insert_ignore",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR IGNORE INTO pbo_results "
                "(run_date, source, n_partitions, n_combinations, n_trades, "
                "pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, "
                "go_live_verdict, verdict_reason, raw_details) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            pg_sql=(
                "INSERT INTO research.pbo_results "
                "(run_date, source, n_partitions, n_combinations, n_trades, "
                "pbo, n_oos_negative, oos_mean_return, is_mean_return, degradation, "
                "go_live_verdict, verdict_reason, raw_details) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) "
                "ON CONFLICT DO NOTHING"
            ),
            params=("2026-12-25", "backtest", 10, 252, 120, 0.25, 63, 0.012, 0.025, 0.52, "PASS", "low_pbo", '{"method":"cpcv"}'),
        ))
        self._assert_case(ParityCase(
            case_id="research.pbo.insert_attempt_receipt",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR IGNORE INTO pbo_attempt_receipts "
                "(attempt_id, run_date, source, status, n_partitions, observed_trades, "
                "required_trades, source_provenance_json, pbo_result_id, production_effect) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)"
            ),
            pg_sql=(
                "INSERT INTO research.pbo_attempt_receipts "
                "(attempt_id, run_date, source, status, n_partitions, observed_trades, "
                "required_trades, source_provenance_json, pbo_result_id, production_effect) "
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0) ON CONFLICT DO NOTHING"
            ),
            params=("att-1", "2026-12-25", "backtest", "computed", 10, 120, 30, '{"source":"backtest"}', 1),
        ))
        self._assert_case(ParityCase(
            case_id="research.dashboard.pbo_left_join",
            domain="research",
            direction="read",
            d1_sql=(
                "SELECT a.attempt_id, a.run_date, a.source, a.status, a.n_partitions, "
                "a.observed_trades, a.required_trades, a.source_provenance_json, a.pbo_result_id, "
                "a.production_effect, p.pbo AS numeric_pbo, p.n_combinations AS numeric_n_combinations, "
                "p.go_live_verdict AS numeric_go_live_verdict "
                "FROM pbo_attempt_receipts a LEFT JOIN pbo_results p ON p.id = a.pbo_result_id "
                "ORDER BY a.run_date DESC, a.created_at DESC, a.attempt_id DESC LIMIT 1"
            ),
            pg_sql=(
                "SELECT a.attempt_id, a.run_date, a.source, a.status, a.n_partitions, "
                "a.observed_trades, a.required_trades, a.source_provenance_json, a.pbo_result_id, "
                "a.production_effect, p.pbo AS numeric_pbo, p.n_combinations AS numeric_n_combinations, "
                "p.go_live_verdict AS numeric_go_live_verdict "
                "FROM research.pbo_attempt_receipts a LEFT JOIN research.pbo_results p ON p.id = a.pbo_result_id "
                "ORDER BY a.run_date DESC, a.created_at DESC, a.attempt_id DESC LIMIT 1"
            ),
            json_columns=("source_provenance_json",),
        ))

        # 4. Read queries from weekly_audit_graph, routers/backtest, promotion_service,
        #    observabilityEvents, strategyPortfolioMetrics, dashboardReadRoutes
        for cid, d1_s, pg_s, prms in (
            (
                "research.weekly_audit.mc",
                "SELECT mdd_95th, go_live_verdict FROM monte_carlo_results ORDER BY run_date DESC LIMIT 1",
                "SELECT mdd_95th, go_live_verdict FROM research.monte_carlo_results ORDER BY run_date DESC LIMIT 1",
                (),
            ),
            (
                "research.weekly_audit.pbo",
                "SELECT pbo, go_live_verdict FROM pbo_results ORDER BY run_date DESC LIMIT 1",
                "SELECT pbo, go_live_verdict FROM research.pbo_results ORDER BY run_date DESC LIMIT 1",
                (),
            ),
            (
                "research.observability.latest_bt",
                "SELECT raw_results FROM backtest_results WHERE raw_results IS NOT NULL ORDER BY run_date DESC, created_at DESC LIMIT 1",
                "SELECT raw_results FROM research.backtest_results WHERE raw_results IS NOT NULL ORDER BY run_date DESC, created_at DESC LIMIT 1",
                (),
            ),
            (
                "research.strategy_portfolio.overrides",
                "SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, sortino, calmar, max_drawdown, cagr, profit_factor, expectancy, raw_results FROM backtest_results WHERE total_trades > 0 AND run_date <= ? ORDER BY run_date DESC, created_at DESC LIMIT ?",
                "SELECT run_date, strategy, timerange, total_trades, win_rate, sharpe, sortino, calmar, max_drawdown, cagr, profit_factor, expectancy, raw_results FROM research.backtest_results WHERE total_trades > 0 AND run_date <= $1 ORDER BY run_date DESC, created_at DESC LIMIT $2",
                ("2026-12-25", 10),
            ),
        ):
            self._assert_case(ParityCase(
                case_id=cid,
                domain="research",
                direction="read",
                d1_sql=d1_s,
                pg_sql=pg_s,
                params=prms,
                json_columns=("raw_results",) if "raw_results" in d1_s else (),
            ))

    def test_strategy_mining_all_tables_and_supersede_parity(self) -> None:
        import ast
        from services.pg_native_routing import DualSql

        src = (ML_CONTROLLER_DIR / "strategy_mining_job_main.py").read_text(encoding="utf-8")
        tree = ast.parse(src)
        ns: dict[str, Any] = {"DualSql": DualSql}
        for node in tree.body:
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
                name = node.targets[0].id
                if name.startswith("_SM_") or name == "_BACKTEST_UPDATE_SQL":
                    exec(compile(ast.Module(body=[node], type_ignores=[]), "strategy_mining_job_main.py", "exec"), ns)

        class _SmProxy:
            def __getattr__(self, item: str) -> Any:
                return ns[item]

        sm = _SmProxy()

        # 1. Insert run + mark search started + update run + readback
        self._assert_case(ParityCase(
            case_id="research.mining.upsert_run",
            domain="research",
            direction="write",
            d1_sql=sm._SM_SQL_UPSERT_RUN.d1_sql,
            pg_sql=sm._SM_SQL_UPSERT_RUN.pg_sql,
            params=("run-1", "2026-12-25", "monthly", "pymoo_nsga3_novelty", "v2", 137, 20, 10, '{"seed":1}', '{"started_at":"t0"}'),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.existing_run",
            domain="research",
            direction="read",
            d1_sql=sm._SM_SQL_EXISTING_RUN.d1_sql,
            pg_sql=sm._SM_SQL_EXISTING_RUN.pg_sql,
            params=("run-1",),
            json_columns=("telemetry_json",),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.mark_search_started",
            domain="research",
            direction="write",
            d1_sql=sm._SM_SQL_MARK_SEARCH_STARTED.d1_sql,
            pg_sql=sm._SM_SQL_MARK_SEARCH_STARTED.pg_sql,
            params=('{"search_started_at":"t1"}', "run-1"),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.update_run",
            domain="research",
            direction="write",
            d1_sql=sm._SM_SQL_UPDATE_RUN.d1_sql,
            pg_sql=sm._SM_SQL_UPDATE_RUN.pg_sql,
            params=("completed", '{"done":true}', "run-1"),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.prev_telemetry",
            domain="research",
            direction="read",
            d1_sql=sm._SM_SQL_PREV_TELEMETRY.d1_sql,
            pg_sql=sm._SM_SQL_PREV_TELEMETRY.pg_sql,
            params=("2026-01-01", "run-other"),
            clock_columns=("updated_at",),
            json_columns=("config_json", "telemetry_json"),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.prior_mt_runs",
            domain="research",
            direction="read",
            d1_sql=sm._SM_SQL_PRIOR_MT_RUNS.d1_sql,
            pg_sql=sm._SM_SQL_PRIOR_MT_RUNS.pg_sql,
            params=("2026-01-01", "run-other"),
            json_columns=("config_json", "telemetry_json"),
        ))

        # 2. Candidates + backtests + similarity + promotion ledger + dynamic IN supersede
        cand_d1 = (
            "INSERT OR REPLACE INTO strategy_mining_candidates ("
            "candidate_id, run_id, algorithm, factor_ids_json, factor_weights_json, "
            "family_id, novelty_score, similarity_penalty, max_pairwise_similarity, "
            "validation_status, promotion_state, decision_effect, metrics_json, updated_at"
            ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'none', ?, CURRENT_TIMESTAMP)"
        )
        for cid in ("run-1__c1", "run-1__c2"):
            self._assert_case(ParityCase(
                case_id=f"research.mining.upsert_candidate.{cid}",
                domain="research",
                direction="write",
                d1_sql=cand_d1,
                pg_sql=sm._SM_PG_UPSERT_CANDIDATE,
                params=(cid, "run-1", "pymoo_nsga3_novelty", '["f1"]', '[1.0]', "fam-1", 0.8, 0.1, 0.2, "research_candidate", "research_candidate", '{"sharpe":1.2}'),
            ))
        self._assert_case(ParityCase(
            case_id="research.mining.candidates_by_run",
            domain="research",
            direction="read",
            d1_sql=sm._SM_SQL_CANDIDATES_BY_RUN.d1_sql,
            pg_sql=sm._SM_SQL_CANDIDATES_BY_RUN.pg_sql,
            params=("run-1",),
            ordered=False,
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.insert_backtest",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT INTO strategy_backtest_results ("
                "candidate_id, run_id, source, start_date, end_date, cagr, "
                "sharpe, max_drawdown, calmar, turnover, pbo, "
                "deflated_sharpe_probability, decision, evidence_json"
                ") VALUES (?, ?, 'finlab', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'research_only', ?)"
            ),
            pg_sql=sm._SM_PG_INSERT_BACKTEST,
            params=("run-1__c1", "run-1", "2024-01-01", "2026-12-25", 0.18, 1.3, 0.14, 1.28, 0.35, 0.2, 0.91, '{"ok":true}'),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.update_backtest",
            domain="research",
            direction="write",
            d1_sql=sm._BACKTEST_UPDATE_SQL,
            pg_sql=sm._SM_PG_UPDATE_BACKTEST,
            params=("2024-01-01", "2026-12-25", 0.19, 1.35, 0.13, 1.46, 0.33, 0.18, 0.93, '{"ok":true,"v":2}', "run-1__c1", "run-1"),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.upsert_similarity",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR REPLACE INTO strategy_similarity_matrix ("
                "run_id, left_id, right_id, similarity, similarity_method, feature_overlap"
                ") VALUES (?, ?, ?, ?, 'candidate_factor_jaccard', ?)"
            ),
            pg_sql=sm._SM_PG_UPSERT_SIMILARITY,
            params=("run-1", "run-1__c1", "run-1__c2", 0.5, 0.5),
        ))
        self._assert_case(ParityCase(
            case_id="research.mining.upsert_promotion",
            domain="research",
            direction="write",
            d1_sql=(
                "INSERT OR REPLACE INTO strategy_promotion_ledger ("
                "ledger_id, candidate_id, run_id, from_state, to_state, decision, "
                "failed_gates_json, packet_json, real_trading_effect"
                ") VALUES (?, ?, ?, 'research_candidate', ?, ?, ?, ?, 'none')"
            ),
            pg_sql=sm._SM_PG_UPSERT_PROMOTION,
            params=("run-1__c1__challenger_packet", "run-1__c1", "run-1", "challenger_candidate", "auto_pass", "[]", '{"ok":true}'),
        ))
        # Supersede IN (...) writes
        self._assert_case(ParityCase(
            case_id="research.mining.supersede_candidates",
            domain="research",
            direction="write",
            d1_sql="UPDATE strategy_mining_candidates SET validation_status = ?, promotion_state = 'research_candidate', updated_at = CURRENT_TIMESTAMP WHERE candidate_id IN (?, ?)",
            pg_sql="UPDATE research.strategy_mining_candidates SET validation_status = $1, promotion_state = 'research_candidate', updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') WHERE candidate_id IN ($2, $3)",
            params=("superseded_by_retry", "run-1__c1", "run-1__c2"),
            verify_d1_sql="SELECT candidate_id, validation_status, promotion_state FROM strategy_mining_candidates ORDER BY candidate_id",
            verify_pg_sql="SELECT candidate_id, validation_status, promotion_state FROM research.strategy_mining_candidates ORDER BY candidate_id",
        ))

    def test_research_trial_ledger_and_immutability_triggers_a2b(self) -> None:
        # Verify assert_schema + append + verified_rows end-to-end on BOTH SQLite and PG16!
        rec = rtl.observation(
            "trial",
            run_key="mining:run-1",
            logical_id="trial-0",
            source={"pointer": "gs://bucket/run-1.json#1", "sha256": "a" * 64},
            content={"state": "complete", "sharpe": 1.25},
        )
        # SQLite (D1)
        sq = _sqlite_query_adapter(self.scon)

        def sw(stmts):
            for s, p in stmts:
                self.scon.execute(s, list(p))
            self.scon.commit()

        rid_d1 = rtl.append(rec, query=sq, writer=sw)
        rows_d1 = rtl.verified_rows("trial", query=sq, run_key="mining:run-1")

        # PG16 via flow_routing_scope (0 D1 calls!)
        pg_transport = PsycopgPgTransport(conn=self.pg_conn, domain="research")
        pg_ctx = create_frozen_flow_routing({"research": "pg"}, pg_transports={"research": pg_transport})
        with flow_routing_scope(pg_ctx):
            rid_pg = rtl.append(rec, query=lambda *a: (_ for _ in ()).throw(AssertionError("D1 forbidden")), writer=lambda *a: (_ for _ in ()).throw(AssertionError("D1 forbidden")))
            rows_pg = rtl.verified_rows("trial", query=lambda *a: (_ for _ in ()).throw(AssertionError("D1 forbidden")), run_key="mining:run-1")

        self.assertEqual(rid_d1, rid_pg)
        self.assertEqual(rows_d1, rows_pg)

        # Guardrail A2b negative test: UPDATE / DELETE on immutable ledger MUST fail with P0001 on PG16
        with self.assertRaises(PgExecutionError) as err_upd:
            pg_transport.execute(
                "UPDATE research.research_trial_observations_v1 SET logical_id = $1 WHERE receipt_id = $2",
                ("tampered", rid_pg),
            )
        self.assertEqual(err_upd.exception.code, "pg_P0001")

        with self.assertRaises(PgExecutionError) as err_del:
            pg_transport.execute(
                "DELETE FROM research.research_trial_observations_v1 WHERE receipt_id = $1",
                (rid_pg,),
            )
        self.assertEqual(err_del.exception.code, "pg_P0001")

    def test_live_mutation_1_cell_drift_fails_red(self) -> None:
        # Insert identical row then mutate 1 float on PG16 only -> runner MUST FAIL RED!
        self.scon.execute(
            "INSERT INTO backtest_results (run_date, strategy, timerange, total_trades, sharpe) VALUES ('2026-12-25', 'mut', 't', 10, 1.5)"
        )
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO research.backtest_results (run_date, strategy, timerange, total_trades, sharpe) VALUES ('2026-12-25', 'mut', 't', 10, 1.5001)"
            )
        self.pg_conn.commit()
        rep = self.runner.run_case(ParityCase(
            case_id="mutation.live_float_drift",
            domain="research",
            direction="read",
            d1_sql="SELECT run_date, strategy, sharpe FROM backtest_results WHERE strategy = 'mut'",
            pg_sql="SELECT run_date, strategy, sharpe FROM research.backtest_results WHERE strategy = 'mut'",
        ))
        self.assertFalse(rep.ok)
        self.assertEqual(rep.diffs[0].diff_code, "float_mismatch")


if __name__ == "__main__":
    unittest.main()
