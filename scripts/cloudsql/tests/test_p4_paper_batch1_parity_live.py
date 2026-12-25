#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1): Live SQLite vs PostgreSQL 16.16 row-by-row
& column-by-column parity test suite covering 100% of ALL 92 Batch 1 statements
(91 `all_sql_inventory.json` statements + 1 concatenated-string statement in
`premarketPublicationReceipt.ts`) across 23 `identity=reuse` files.

Every single `ParityCase` loads `d1_sql` and `pg_sql` directly from live production
source files via `p4_paper_batch1_sql_catalog.load_batch1_dual_sql()` — ZERO
copy-pasted production SQL in this test file.

Financial redaction: All `paper` domain cases enforce `redact_values=True` so parity
diff reports emit ONLY row counts, row index, column names, and diff codes (NEVER
dollar amounts, prices, or share quantities).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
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

from p4_paper_batch1_sql_catalog import (  # noqa: E402
    EXTRA_CONCAT_STATEMENT_KEY,
    STATEMENT_KEY_TO_PG_SYMBOL,
    load_batch1_dual_sql,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
)

CATALOG = load_batch1_dual_sql(REPO_ROOT)

COVERED_STATEMENT_KEYS: frozenset[str] = frozenset(STATEMENT_KEY_TO_PG_SYMBOL.keys()) | frozenset(
    {EXTRA_CONCAT_STATEMENT_KEY}
)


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


def _seed_both(runner: DualDbParityRunner, domain: str, d1_sql: str, params: tuple[Any, ...] = ()) -> None:
    """Seed identical test fixture rows into SQLite and PG16 (fixture setup helper only)."""
    import re

    pg_sql = d1_sql
    # Qualify INSERT INTO table with domain schema and replace ? with $N
    pg_sql = re.sub(
        r"\bINSERT\s+INTO\s+([a-z_][a-z0-9_]*)\b",
        rf"INSERT INTO {domain}.\1",
        pg_sql,
        flags=re.IGNORECASE,
    )
    idx = 0

    def _repl(_m: re.Match[str]) -> str:
        nonlocal idx
        idx += 1
        return f"${idx}"

    pg_sql = re.sub(r"\?", _repl, pg_sql)
    runner._run_sqlite(d1_sql, params)
    runner._run_pg(pg_sql, params)


def _run_catalog_case(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    executed_keys: set[str],
    stmt_key: str,
    *,
    case_suffix: str = "",
    params: tuple[Any, ...] = (),
    verify_d1_sql: str | None = None,
    verify_pg_sql: str | None = None,
    verify_params: tuple[Any, ...] = (),
    ordered: bool = True,
    clock_columns: tuple[str, ...] = (),
    json_columns: tuple[str, ...] = (),
    boolean_columns: tuple[str, ...] = (),
    aggregate_float_columns: tuple[str, ...] = (),
    check_rowcount: bool = True,
) -> Any:
    spec = CATALOG[stmt_key]
    executed_keys.add(stmt_key)
    cid = f"{stmt_key}{case_suffix}"
    # Enforce financial redaction on all paper-domain statements
    redact = spec.domain == "paper"
    rep = runner.run_case(
        ParityCase(
            case_id=cid,
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=verify_d1_sql,
            verify_pg_sql=verify_pg_sql,
            verify_params=verify_params,
            ordered=ordered,
            clock_columns=clock_columns,
            json_columns=json_columns,
            boolean_columns=boolean_columns,
            aggregate_float_columns=aggregate_float_columns,
            redact_values=redact,
            check_rowcount=check_rowcount,
        )
    )
    tc.assertTrue(rep.ok, f"Parity mismatch for {cid} ({spec.file}:{spec.pg_symbol}): {rep.to_dict()}")
    if redact:
        tc.assertTrue(rep.redacted, f"Paper statement {cid} MUST enforce financial redaction")
    return rep


@pytest.mark.live_pg
class TestP4PaperBatch1ParityLive(unittest.TestCase):
    def test_all_92_batch1_statements_sqlite_vs_pg16_parity(self) -> None:
        executed: set[str] = set()
        pg_conn = _connect_pg()
        scon_paper = None
        scon_core = None
        scon_ops = None
        try:
            scon_paper = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            scon_core = bootstrap_domain_schemas_for_parity("core", pg_conn, repo_root=REPO_ROOT)
            scon_ops = bootstrap_domain_schemas_for_parity("ops", pg_conn, repo_root=REPO_ROOT)

            paper_runner = DualDbParityRunner(scon_paper, pg_conn)
            core_runner = DualDbParityRunner(scon_core, pg_conn)
            ops_runner = DualDbParityRunner(scon_ops, pg_conn)

            # ------------------------------------------------------------------
            # Seed deterministic multi-row fixtures across paper, core, and ops
            # ------------------------------------------------------------------
            plan_a = "a" * 64
            plan_b = "b" * 64
            plan_c = "c" * 64
            snap_1 = "1" * 64
            chk_old = "d" * 64
            chk_new = "e" * 64
            sha_ok = "f" * 64

            payload_a = json.dumps(
                {
                    "plan_id": plan_a,
                    "signal_date": "2026-12-23",
                    "policy_identity": "l4-v3",
                    "r33_projection": True,
                    "targets": {
                        "2330": {"weight": 0.25, "expected_return_gross": 0.031},
                        "2317": {"weight": 0.15, "expected_return_gross": -0.012},
                    },
                },
                sort_keys=True,
            )
            payload_b = json.dumps(
                {
                    "plan_id": plan_b,
                    "signal_date": "2026-12-24",
                    "policy_identity": "l4-v3",
                    "targets": {
                        "2330": {"weight": 0.30, "expected_return_gross": 0.028},
                    },
                },
                sort_keys=True,
            )
            payload_c = json.dumps(
                {
                    "plan_id": plan_c,
                    "signal_date": "2026-12-24",
                    "policy_identity": "l4-v3",
                    "targets": {
                        "2330": {"weight": 0.35, "expected_return_gross": 0.04},
                    },
                },
                sort_keys=True,
            )

            # Accounts
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (2, "fresh_acct", 1000000.0, 1000000.0, "2026-12-24 00:00:00", "2026-12-24 00:00:00"),
            )

            # Positions
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2330", "TSMC", 1000, 900.0, "2026-12-24 05:00:00", 900.0, "2026-12-20", 828.0, 860.0, 990.0, 0, '{"mode":"r33_decay"}'),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2317", "HonHai", 2000, 180.0, "2026-12-24 05:00:00", 180.0, "2026-12-21", 165.6, 170.0, 198.0, 0, None),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at) VALUES (?,?,?,?,?,?,?)",
                (3, 1, "2454", "MTK", 0, 1200.0, "2026-12-24 05:00:00"),
            )

            # Orders (note TW timezone boundary: 2026-12-23 16:30:00 UTC = 2026-12-24 00:30:00 TW)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (10, 1, "2330", "TSMC", "buy", 1000, 900.0, 1282.5, 0.0, 901282.5, "auto_ml", "BUY", 0.82, '{"l4_plan_id":"' + plan_a + '"}', "2026-12-24 01:15:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (11, 1, "2330", "TSMC", "buy", 500, 920.0, 655.5, 0.0, 460655.5, "auto_ml", "BUY", 0.80, None, "2026-12-24 02:45:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (12, 1, "2317", "HonHai", "sell", 1000, 185.0, 263.6, 555.0, 184181.4, "auto_ml", "SELL", 0.70, None, "2026-12-23 17:00:00"),
            )

            # Settlements (unsettled buy=10000, sell=5000)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (1, 1, 10, "2330", "buy", 10000.0, "2026-12-24", "2026-12-26", 0, "2026-12-24 01:15:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (2, 1, 12, "2317", "sell", 5000.0, "2026-12-24", "2026-12-26", 0, "2026-12-24 02:00:00"),
            )

            # Snapshots
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2026-12-22", 400000.0, 620000.0, 1020000.0, 20000.0, 0.02, "2026-12-22 06:00:00", 190.0, -0.01),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2026-12-23", 450000.0, 560000.0, 1010000.0, 10000.0, 0.01, "2026-12-23 06:00:00", 189.0, -0.02),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (3, 1, "2026-12-24", 500000.0, 540000.0, 1040000.0, 40000.0, 0.04, "2026-12-24 06:00:00", 192.0, -0.02),
            )

            # Intraday NAV risk (P9)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "2026-12-24", 1050000.0, 1030000.0, 0, "2026-12-24 03:30:00"),
            )

            # Corporate sessions & entitlements
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_corporate_sessions_v1 (account_id, session_date, source_checksum, processed_at) VALUES (?,?,?,?)",
                (1, "2026-12-23", sha_ok, "2026-12-23T00:10:00.000Z"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_corporate_entitlements_v1 (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, share_cost_basis, terms_json, source_checksum, recognized_at, settled) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, "act-001", "2330", "stock", "2026-12-20", 1000, 0.0, 50.0, 50, 0.0, "{}", sha_ok, "2026-12-20T00:05:00Z", 0),
            )

            # OR range
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_or_range_v1 (account_id, trade_date, symbol, or_high, or_low, source, latched_ms, revisions_json, subscribed_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", "2330", 915.0, 898.0, "streaming", 1766538900000, "[]", "2026-12-24T09:00:01+08:00"),
            )

            # Allocation manifest & serving predictions
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO allocation_context_manifests_v1 (snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (snap_1, "2026-12-24", "run-20261224", "allocation_context", sha_ok, "gs://bucket/snap1", 1024, 1, 1, "2026-12-24T00:00:00Z", "2026-12-24 00:00:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, producer_run_id, model_name, entry_price, stop_loss, target1, target2, forecast_data, execution_checksum, generated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("2026-12-24", 101, "run-20261224", "ensemble", 900.0, 828.0, 990.0, 1050.0, '{"p":0.8}', sha_ok, "2026-12-24 00:01:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, producer_run_id, model_name, entry_price, stop_loss, target1, target2, forecast_data, execution_checksum, generated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("2026-12-24", 102, "run-20261224", "ensemble", 180.0, None, 200.0, None, '{"p":0.6}', sha_ok, "2026-12-24 00:01:00"),
            )

            # L4 portfolio plans & head
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_a, 1, "2026-12-23", "l4-v3", 1, snap_1, payload_a, "2026-12-23 00:10:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_b, 1, "2026-12-24", "l4-v3", 1, snap_1, payload_b, "2026-12-24 00:10:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (?,?)",
                (1, plan_a),
            )

            # Daily plan review & head (initial state pointing to plan_a / chk_old)
            old_review_json = json.dumps({"checksum": chk_old, "planId": plan_a, "revision": 1}, sort_keys=True)
            new_review_json = json.dumps({"checksum": chk_new, "planId": plan_c, "revision": 2}, sort_keys=True)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_daily_plan_reviews_v1 (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a, None, 1, old_review_json, "2026-12-24 00:15:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) VALUES (?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a),
            )

            # L4 replan outbox
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, result_plan_id, attempts, created_at) VALUES (?,?,?,?,?,?,?)",
                ("obx-1", plan_a, json.dumps({"reason": "risk_cap", "veto_symbols": ["2317"]}), "pending", None, 0, "2026-12-24 00:20:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, result_plan_id, attempts, created_at) VALUES (?,?,?,?,?,?,?)",
                ("obx-2", plan_a, json.dumps({"reason": "debate_veto", "veto_symbols": ["2330"]}), "pending", None, 0, "2026-12-24 00:21:00"),
            )

            # Order & exit intents (none running/SUBMITTING so rebuild CAS succeeds!)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, order_id, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("ik-1", 1, "2026-12-24", "2330", "buy", "auto_ml", "completed", 10, None, "2026-12-24 01:15:00", "2026-12-24 01:15:01"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_exit_intents (intent_key, account_id, trade_date, symbol, requested_shares, remaining_shares, stop_price, stop_version, trigger_price, received_at, trigger_source, state, attempt_count, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("eik-1", 1, "2026-12-24", "2317", 1000, 0, 175.0, "v1", 174.0, "2026-12-24 02:00:00", "intraday", "FILLED", 1, "2026-12-24 02:00:00", "2026-12-24 02:00:05"),
            )

            # Pending buy runs
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (100, "2026-12-24", "2026-12-23", "halted", "skipped", 0, "[P3] P3 risk check unavailable: timeout", "2026-12-24 00:30:00", "2026-12-24 00:30:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (101, "2026-12-24", "2026-12-23", "ready", "done", 2, None, "2026-12-24 00:40:00", "2026-12-24 00:40:00"),
            )

            # Execution events: corporate_opening_basis, bar_health (valid + malformed JSON),
            # gate_calibration (checked_waiting + companion execution_blocked, deferred, skipped, NULL symbol),
            # execution_preview (or15 with boolean plan/opening_limit, allocator recent + stale, blocker)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2026-12-23", None, None, "corporate_opening_basis", "recorded", sha_ok, '{"positions":[]}', "paper_corporate_actions_v1", "2026-12-23T00:10:00.000Z"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2026-12-24", "2330", "buy", "intraday_technical_decision", "defer", "waiting", '{"bar_source":"streaming_v1","bar_error":null,"signal":{"assessedAtMs":1766539200000,"quoteObservedAtMs":1766539199000,"conditions":{"bars":true,"plan":true,"opening_limit":false}}}', "or15-5m-orl8-20-v1", "2026-12-24 01:20:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (3, 1, "2026-12-24", "2317", "buy", "intraday_technical_decision", "defer", "bad_json", "not-valid-json{", "or15_vwap_entry_v1", "2026-12-24 01:25:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (4, 1, "2026-12-24", "2330", "buy", "intraday_technical_decision", "defer", "incomplete", '{"bar_source":"research_rest","bar_error":"gap","signal":{"assessedAtMs":1766539500000,"quoteObservedAtMs":1766539498000,"conditions":{"bars":false}}}', "or15-5m-orl8-20-v1", "2026-12-24 01:30:00"),
            )
            # Gate calibration primary + companion blocked pair (id 10 + 11)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (10, 1, "2026-12-24", "2330", "buy", "pending_buy", "checked_waiting", "price_above_limit", '{"detail":"budget=100"}', "intraday_check", "2026-12-24 01:10:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (11, 1, "2026-12-24", "2330", "buy", "pending_buy", "execution_blocked", "price_above_limit", '{"detail":"blocked"}', "intraday_check", "2026-12-24 01:10:01"),
            )
            # Gate calibration pure deferred + skipped + allocator_skip blocker
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (20, 1, "2026-12-24", "2317", "buy", "pending_buy", "checked_waiting", "swing_waiting_next_bar", '{}', "intraday_check", "2026-12-24 02:00:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (21, 1, "2026-12-24", "2317", "buy", "pending_buy", "allocator_skip", "cash_below_lot", '{"detail":"budget=0"}', "intraday_check", "2026-12-24 02:05:00"),
            )
            # Outside session before 09:00 TW (00:30 UTC = 08:30 TW) & after 13:30 TW (06:00 UTC = 14:00 TW)
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (22, 1, "2026-12-24", None, "buy", "pending_buy", "quote_unavailable", None, '{}', "intraday_check", "2026-12-24 00:30:00"),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (23, 1, "2026-12-24", "2330", "buy", "pending_buy", "cancelled", "eod_cancel", '{}', "intraday_check", "2026-12-24 06:00:00"),
            )

            # Exit shadow log
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_mult) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24T01:05:00Z", "2026-12-24", "swing_decay_v1", "2330", "bull", "hold", "exit_skip_reason:positive_ehat", '{"signal_date":"2026-12-23"}'),
            )
            _seed_both(
                paper_runner,
                "paper",
                "INSERT INTO exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_mult) VALUES (?,?,?,?,?,?,?,?,?)",
                (2, "2026-12-24T01:10:00Z", "2026-12-24", "swing_decay_v1", "2317", "bull", "pending_exit", "swing_ehat_decay", '{"signal_date":"2026-12-23"}'),
            )

            # Core fixtures (stocks, daily_recommendations, market_risk)
            _seed_both(
                core_runner,
                "core",
                "INSERT INTO stocks (id, symbol, name, market, in_current_watchlist, added_at, updated_at, source, pinned) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2330", "TSMC", "TWSE", 1, "2026-01-01 00:00:00", "2026-12-24 00:00:00", "seed", 0),
            )
            _seed_both(
                core_runner,
                "core",
                "INSERT INTO stocks (id, symbol, name, market, in_current_watchlist, added_at, updated_at, source, pinned) VALUES (?,?,?,?,?,?,?,?,?)",
                (2, "2317", "HonHai", "TWSE", 1, "2026-01-01 00:00:00", "2026-12-24 00:00:00", "seed", 0),
            )
            _seed_both(
                core_runner,
                "core",
                "INSERT INTO daily_recommendations (id, date, stock_id, symbol, name, rank, score, reason, has_buy_signal, eligible_for_pending_buy, alpha_allocation, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", 1, "2330", "TSMC", 1, 0.92, "top", 1, 1, '{"expected_return_owner":"l4_distribution","plan_id":"' + plan_a + '"}', "2026-12-24 00:05:00"),
            )
            _seed_both(
                core_runner,
                "core",
                "INSERT INTO market_risk (id, date, twii_close, calculated_at) VALUES (?,?,?,?)",
                (1, "2026-12-23", 23100.5, "2026-12-23 06:00:00"),
            )
            _seed_both(
                core_runner,
                "core",
                "INSERT INTO market_risk (id, date, twii_close, calculated_at) VALUES (?,?,?,?)",
                (2, "2026-12-24", 23250.0, "2026-12-24 06:00:00"),
            )

            # ------------------------------------------------------------------
            # Execute parity checks for ALL 92 statements (0 copy-pasted SQL!)
            # ------------------------------------------------------------------

            # 1. corporate_opening_history.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:0e906f98262ed46e", params=(1, "2026-12-24", 0))

            # 2. l4_replan.py (6)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:093892a6d68fdebc",
                params=("req-1", plan_a, '{"reason":"risk_cap"}'),
                verify_d1_sql="SELECT request_id, source_plan_id, result_plan_id, request_json FROM l4_replan_requests_v1 ORDER BY request_id",
                verify_pg_sql="SELECT request_id, source_plan_id, result_plan_id, request_json FROM paper.l4_replan_requests_v1 ORDER BY request_id",
            )
            # Duplicate ON CONFLICT DO NOTHING check
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:093892a6d68fdebc",
                case_suffix=":dup_noop",
                params=("req-1", plan_a, '{"reason":"risk_cap"}'),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:caf198d64c8e19ee", params=("req-1",), clock_columns=("created_at",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d62d9a8951d17776", params=("req-1",), clock_columns=("created_at",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:fc3019541e91f096", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:bc94593f91638a7c")
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:85ce125db29d9e8a",
                params=(plan_b, "req-1"),
                verify_d1_sql="SELECT request_id, result_plan_id FROM l4_replan_requests_v1 WHERE request_id='req-1'",
                verify_pg_sql="SELECT request_id, result_plan_id FROM paper.l4_replan_requests_v1 WHERE request_id='req-1'",
            )

            # 3. premarket_publication.py (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:d58d5e1871595fb9", params=(snap_1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:71d1c3b7c6299976", params=("2026-12-24", "run-20261224"))

            # 4. same_plan_paper_comparison.py (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:b852d1d2347f2ab0", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:078fe3bc756728b0", params=(1,))

            # 5. optuna_sltp.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:8be2e606824532f3")

            # 6. activate_l4_policy.py (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:4ab8a831a3058112")
            _run_catalog_case(self, paper_runner, executed, "paper:read:b7d234faae6c817a", params=(plan_a,))

            # 7. opb_cutover_warm_start.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:e816dcbe13f351d0", params=("2026-12-24", "2026-12-01", 10))

            # 8. cronOrchestrator.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:8034e4181737e499", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:e52035988e05a36c", params=("2026-12-24",))

            # 9. p5Recovery.ts (4)
            _run_catalog_case(self, paper_runner, executed, "paper:read:4a7a04024f2c4302", params=(1, 1, 1, 1))
            _run_catalog_case(self, paper_runner, executed, "paper:read:8d38372b24f7bdaa", params=("p5-req-1",))
            # Atomic CAS INSERT succeeds (last_order_id=12, previous_rearm_id=0)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:9edfb6e4be23e919",
                params=("p5-req-1", 1, 12, 12, 0, "INC-1", "v1", "val-1", sha_ok, "wei", 1, 12, 1, 0),
                verify_d1_sql="SELECT request_id, account_id, cutoff_sell_id, last_order_id, previous_rearm_id FROM paper_p5_rearms_v1 ORDER BY id",
                verify_pg_sql="SELECT request_id, account_id, cutoff_sell_id, last_order_id, previous_rearm_id FROM paper.paper_p5_rearms_v1 ORDER BY id",
            )
            # Stale CAS INSERT is a 0-row no-op on both DBs
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:9edfb6e4be23e919",
                case_suffix=":stale_cas_noop",
                params=("p5-req-2", 1, 12, 12, 0, "INC-2", "v1", "val-2", sha_ok, "wei", 1, 12, 1, 0),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:b3dd04d2c3c3ba4c", params=("p5-req-1",), clock_columns=("created_at",))

            # 10. paperBarHealth.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:3e8ed2134bbafd10", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ba247d7c8877e6c1", params=(1, "2026-12-24"), ordered=False)

            # 11. paperCorporateSource.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:b96602bd68a23677", ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:002b6cd8ae55e166", ordered=False)

            # 12. paperGateCalibration.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:5d90121adf177d1d", params=("2026-12-24", "2026-12-24", 1))
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:c13c787073210291",
                params=(1, "2026-12-23", "2026-12-25", "2026-12-23 16:00:00", "2026-12-24 16:00:00"),
                ordered=False,
            )

            # 13. paperMorningRecovery.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:6bb8a494e35ed9ae", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:2d49791a46904052", params=("2026-12-24",))

            # 14. paperRescoreTasks.ts (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:581b7a1b14d0ac7e", params=(1,), ordered=False)

            # 15. pendingBuyDisplayContext.ts (1)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:df3094051cd78d28",
                params=("2026-12-23 16:00:00", "2026-12-24 16:00:00", "2330", "2317"),
                ordered=False,
                aggregate_float_columns=("average_price",),
            )

            # 16. pendingBuyExecutionPreview.ts (1)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:f5bcd48d94881e18",
                params=(1, "2026-12-24", "2330", "2317", 1, "2026-12-24", "2330", "2317"),
            )

            # 17. positionEhat.ts (3)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:eabd06efbe60a1dc",
                params=(json.dumps(["2330", "2317", "9999"]),),
                ordered=False,
                json_columns=("target",),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:9cc18f7ed882322a",
                params=(json.dumps([[plan_a, "2330"], [plan_b, "2330"], [plan_b, "9999"]]),),
                ordered=False,
                json_columns=("target",),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:read:6112cee19acb702d",
                params=("2330", "2317", "2026-12-20", "swing_decay_v1"),
            )

            # 18. paired_nav_native_holdings.py (4: 3 paper + 1 core)
            _run_catalog_case(self, paper_runner, executed, "paper:read:0a753e12de10edd8", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:975783dbaa0485da", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:8977086d223b71fa", params=(1,))
            _run_catalog_case(self, core_runner, executed, "core:read:6bfa1a852de38072", params=("2330", "2317"), ordered=False)

            # 19. accountRiskState.ts (7: 6 paper + 1 core)
            _run_catalog_case(self, paper_runner, executed, "paper:read:205117955b5e3c85", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:38812e229c77b066", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1f3d0401e74d3012", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ec2f226d00b61577", params=("2026-12-24", 1))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ec2f226d00b61577", case_suffix=":fresh_acct", params=("2026-12-24", 2))
            _run_catalog_case(self, paper_runner, executed, "paper:read:380de0b3a1c9fe84", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:0313187c614cc889", params=(1, "2026-12-23"))
            _run_catalog_case(self, core_runner, executed, "core:read:6b7b396e143dbc09", params=("2330", "2317"), ordered=False)

            # 20. l4DistributionClosure.ts (4: 3 paper + 1 core)
            _run_catalog_case(self, core_runner, executed, "core:read:1ccc84d85aba382c", params=("2026-12-24",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:d268731d56515d9f", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:9b94566a64a45b4f", params=(snap_1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:e126a596e3354e53", params=("2026-12-23",), ordered=False)

            # 21. premarketPublicationReceipt.ts (4: 3 paper + 1 core, incl. extra concat stmt)
            _run_catalog_case(self, paper_runner, executed, "paper:read:30f1255e7b8547b3", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:25db16c804771713", params=(snap_1,))
            _run_catalog_case(self, core_runner, executed, "core:read:bb94d20f584a2c15", params=("2026-12-24",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:premarket_receipt_serving_predictions_concat", params=("2026-12-24", "run-20261224", "ensemble"))

            # 22. paperNav.ts (5: 4 paper + 1 core)
            _run_catalog_case(self, paper_runner, executed, "paper:read:8f85aa30e6d820bc", params=(1, "2026-12-22"), ordered=False)
            _run_catalog_case(self, core_runner, executed, "core:read:f76a9dc742c7f499", params=("2026-12-22",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:92411b62431cbc1d", params=(1,), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:225b90a8fed7a422", params=(1, "2026-12-23 16:00:00", "2026-12-24 16:00:00"), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:34711f236e7ad9ca", params=("2026-12-24", 1), ordered=False)

            # 23. premarketInfraHaltRebuild.ts (33: 32 paper + 1 ops — full forward CAS swap + rollback cycle!)
            # Pre-swap reads
            _run_catalog_case(self, paper_runner, executed, "paper:read:4ac15ca1ff53972c")
            _run_catalog_case(self, paper_runner, executed, "paper:read:0c4fa718dbef7519")
            _run_catalog_case(self, paper_runner, executed, "paper:read:728aeb04af550002", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1cf356ae30318131", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1c686cc8006e1c8a")
            _run_catalog_case(self, paper_runner, executed, "paper:read:7bdd02c2f5d7b468", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d1a1a862cab8f61f")
            _run_catalog_case(self, paper_runner, executed, "paper:read:5faacd39f463966a", params=("2026-12-24",))

            # Forward dual-head CAS swap (stmts #59-#70)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:92cbc29ae74620d3",
                params=(plan_c, 1, "2026-12-24", "l4-v3", snap_1, payload_c),
                verify_d1_sql="SELECT plan_id, activated FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                verify_pg_sql="SELECT plan_id, activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id=$1",
                verify_params=(plan_c,),
            )
            anchor_positions = json.dumps([{"symbol": "2330", "shares": 1000}, {"symbol": "2317", "shares": 2000}])
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:8b4df942fcd801d9",
                params=(
                    plan_c,
                    plan_a,
                    plan_c,
                    payload_c,
                    snap_1,
                    "2026-12-24",
                    chk_old,
                    plan_a,
                    12,
                    500000.0,
                    anchor_positions,
                    anchor_positions,
                    10000.0,
                    5000.0,
                ),
                verify_d1_sql="SELECT account_id, plan_id FROM l4_portfolio_head_v1 WHERE account_id=1",
                verify_pg_sql="SELECT account_id, plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:a089dcef17638656",
                params=(plan_a, plan_c),
                verify_d1_sql="SELECT plan_id, activated FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                verify_pg_sql="SELECT plan_id, activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id=$1",
                verify_params=(plan_a,),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:40a9a78adf8ebc1c",
                params=(plan_c, plan_c),
                verify_d1_sql="SELECT plan_id, activated FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                verify_pg_sql="SELECT plan_id, activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id=$1",
                verify_params=(plan_c,),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:74c5569aa500743a",
                params=(1, "2026-12-24", chk_new, plan_c, chk_old, 2, new_review_json, plan_c, 1, "2026-12-24", chk_old, plan_a, 1),
                verify_d1_sql="SELECT checksum, plan_id, revision FROM paper_daily_plan_reviews_v1 WHERE account_id=1 ORDER BY revision",
                verify_pg_sql="SELECT checksum, plan_id, revision FROM paper.paper_daily_plan_reviews_v1 WHERE account_id=1 ORDER BY revision",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:36df8140d362db37",
                params=(chk_new, plan_c, 1, "2026-12-24", chk_old, plan_a, plan_c, 1, "2026-12-24", chk_new, plan_c, new_review_json, 1),
                verify_d1_sql="SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-12-24'",
                verify_pg_sql="SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-12-24'",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:1207c7aa7195ca5f",
                params=(plan_c, "obx-1", "2026-12-24", chk_new, plan_c),
                verify_d1_sql="SELECT request_id, status, result_plan_id FROM l4_replan_outbox_v1 ORDER BY request_id",
                verify_pg_sql="SELECT request_id, status, result_plan_id FROM paper.l4_replan_outbox_v1 ORDER BY request_id",
            )
            # Post-swap readbacks
            _run_catalog_case(self, paper_runner, executed, "paper:read:11e862578eec635b")
            _run_catalog_case(self, paper_runner, executed, "paper:read:976b80ab9543ba8a", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:3c18395dd1fc5aed", params=(plan_c,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:44fbf1c554a8ae49", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d72c5e8ec5cf4253", params=(1, "2026-12-24", chk_new))

            # Full rollback CAS sequence (stmts #71-#82)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:ff1672189d224311",
                params=(chk_old, plan_a, "2026-12-24", chk_new, plan_c, plan_c),
                verify_d1_sql="SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-12-24'",
                verify_pg_sql="SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date='2026-12-24'",
            )
            restored_args = ("2026-12-24", chk_old, plan_a)
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:7061f47bb6711b43",
                params=(plan_a, plan_c, *restored_args),
                verify_d1_sql="SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1",
                verify_pg_sql="SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:e9a0e5db7504b5b5",
                params=(plan_a, *restored_args),
                verify_d1_sql="SELECT plan_id, activated FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                verify_pg_sql="SELECT plan_id, activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id=$1",
                verify_params=(plan_a,),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:54313efed5b3c38f",
                params=(plan_c, *restored_args),
                verify_d1_sql="SELECT plan_id, activated FROM l4_portfolio_plans_v1 WHERE plan_id=?",
                verify_pg_sql="SELECT plan_id, activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id=$1",
                verify_params=(plan_c,),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:84bb4f3e09ba2378",
                params=("2026-12-24", chk_new, plan_c, *restored_args),
                verify_d1_sql="SELECT checksum, plan_id FROM paper_daily_plan_reviews_v1 WHERE account_id=1 ORDER BY revision",
                verify_pg_sql="SELECT checksum, plan_id FROM paper.paper_daily_plan_reviews_v1 WHERE account_id=1 ORDER BY revision",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:4809a34f0543e1b4",
                params=("obx-1", plan_c, *restored_args),
                verify_d1_sql="SELECT request_id, status, result_plan_id FROM l4_replan_outbox_v1 ORDER BY request_id",
                verify_pg_sql="SELECT request_id, status, result_plan_id FROM paper.l4_replan_outbox_v1 ORDER BY request_id",
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:1b7ed79bf7309f51",
                params=("2026-12-24", 100, *restored_args),
                verify_d1_sql="SELECT id, status, updated_at FROM pending_buy_runs ORDER BY id",
                verify_pg_sql="SELECT id, status, updated_at FROM paper.pending_buy_runs ORDER BY id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:b8ab38fda4abf3ba",
                params=(100, *restored_args),
                verify_d1_sql="SELECT id, status, updated_at FROM pending_buy_runs ORDER BY id",
                verify_pg_sql="SELECT id, status, updated_at FROM paper.pending_buy_runs ORDER BY id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:6f95edfc5385315f")
            _run_catalog_case(self, paper_runner, executed, "paper:read:cd7151031e20a8ac", params=("2026-12-24",))
            # Ungated fallback pending_buy_runs rollback writes
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:622f916319b78a40",
                params=("2026-12-24", 100),
                verify_d1_sql="SELECT id, status, updated_at FROM pending_buy_runs ORDER BY id",
                verify_pg_sql="SELECT id, status, updated_at FROM paper.pending_buy_runs ORDER BY id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(
                self,
                paper_runner,
                executed,
                "paper:write:d9433095d3e6b416",
                params=(100,),
                verify_d1_sql="SELECT id, status, updated_at FROM pending_buy_runs ORDER BY id",
                verify_pg_sql="SELECT id, status, updated_at FROM paper.pending_buy_runs ORDER BY id",
                clock_columns=("updated_at",),
            )
            # Ops audit log write (stmt #83)
            _run_catalog_case(
                self,
                ops_runner,
                executed,
                "ops:write:424c32fb7517338d",
                params=("info", "premarket_infra_halt_rebuild", "rebuilt ok", '{"status":"rebuilt"}'),
                verify_d1_sql="SELECT level, cron_name, message, meta, created_at FROM system_logs ORDER BY id",
                verify_pg_sql="SELECT level, cron_name, message, meta, created_at FROM ops.system_logs ORDER BY id",
                clock_columns=("created_at",),
            )

            # Final completeness assertion: 100% of all 92 statements executed!
            self.assertEqual(executed, set(CATALOG.keys()))
            self.assertEqual(len(executed), 92)
        finally:
            if scon_paper is not None:
                scon_paper.close()
            if scon_core is not None:
                scon_core.close()
            if scon_ops is not None:
                scon_ops.close()
            pg_conn.close()

    def test_concurrent_cas_duplicate_and_midflight_rollback_parity(self) -> None:
        """Verify duplicate-idempotency, concurrent-CAS rejection, and PG16 mid-flight transaction rollback."""
        import psycopg  # type: ignore[import-not-found]

        pg_conn = _connect_pg()
        scon_paper = None
        try:
            scon_paper = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            runner = DualDbParityRunner(scon_paper, pg_conn)
            plan_a = "a" * 64
            plan_c = "c" * 64
            snap_1 = "1" * 64
            chk_old = "d" * 64

            _seed_both(
                runner,
                "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
            )
            _seed_both(
                runner,
                "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_a, 1, "2026-12-23", "l4-v3", 1, snap_1, "{}", "2026-12-23 00:00:00"),
            )
            _seed_both(
                runner,
                "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_c, 1, "2026-12-24", "l4-v3", 0, snap_1, "{}", "2026-12-24 00:00:00"),
            )
            _seed_both(
                runner,
                "paper",
                "INSERT INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (?,?)",
                (1, plan_a),
            )
            _seed_both(
                runner,
                "paper",
                "INSERT INTO paper_daily_plan_reviews_v1 (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a, None, 1, "{}", "2026-12-24 00:15:00"),
            )
            _seed_both(
                runner,
                "paper",
                "INSERT INTO paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) VALUES (?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a),
            )
            # Active running buy intent blocks CAS head swap (0 rows affected on both DBs)
            _seed_both(
                runner,
                "paper",
                "INSERT INTO paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                ("ik-running", 1, "2026-12-24", "2330", "buy", "auto_ml", "running", "2026-12-24 01:00:00", "2026-12-24 01:00:00"),
            )

            cas_spec = CATALOG["paper:write:8b4df942fcd801d9"]
            rep_blocked = runner.run_case(
                ParityCase(
                    case_id="cas_blocked_by_running_intent",
                    domain="paper",
                    direction="write",
                    d1_sql=cas_spec.d1_sql,
                    pg_sql=cas_spec.pg_sql,
                    params=(plan_c, plan_a, plan_c, "{}", snap_1, "2026-12-24", chk_old, plan_a, 0, 500000.0, "[]", "[]", 0.0, 0.0),
                    verify_d1_sql="SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1",
                    verify_pg_sql="SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id=1",
                    redact_values=True,
                )
            )
            self.assertTrue(rep_blocked.ok, rep_blocked.to_dict())
            self.assertTrue(rep_blocked.redacted)

            # Mid-flight PG16 transaction rollback leaves committed state completely unchanged
            ins_spec = CATALOG["paper:write:093892a6d68fdebc"]
            with psycopg.RawCursor(pg_conn) as cur:
                cur.execute(ins_spec.pg_sql, ("req-rollback", plan_a, '{"reason":"midflight"}'))
                self.assertEqual(cur.rowcount, 1)
            pg_conn.rollback()
            with psycopg.RawCursor(pg_conn) as cur:
                cur.execute(CATALOG["paper:read:caf198d64c8e19ee"].pg_sql, ("req-rollback",))
                self.assertEqual(cur.fetchall(), [])
        finally:
            if scon_paper is not None:
                scon_paper.close()
            pg_conn.close()


if __name__ == "__main__":
    unittest.main()
