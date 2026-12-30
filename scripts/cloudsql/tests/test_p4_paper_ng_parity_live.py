#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 957-ng): Live SQLite vs PostgreSQL 16 parity for ALL 42 files
(248 pending inventory statements expanded into 262 concrete catalog pairs + 10 local_sqlite_exempt
+ 2 P0 migrated_verified = 260 total inventory statements), real 2-connection PG16 concurrency &
race tests in BOTH orderings + lock-drop RED (SPEC #1-#6 + Card #957 Rule 5), tied-row
`enable_indexscan=off, enable_bitmapscan=off` + heap `ctid` perturbation + tie-breaker flip
mutation RED, live `information_schema.columns` parser test, chained `currval` vs
`last_insert_rowid()` sell settlement parity, full-row write verification (SPEC #7), and
SHA-256 lockfile generation.

ZERO copy-pasted production SQL: every ParityCase pulls `d1_sql` and `pg_sql` directly
from live production `.ts` and `.py` modules via `p4_paper_ng_sql_catalog.load_ng_dual_sql()`.

Financial redaction (SPEC): ALL `paper` domain cases enforce `redact_values=True` so diff reports
emit ONLY row counts, row index, column names, and diff codes (NEVER amounts, prices, or shares).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to an isolated local PostgreSQL 16 (`LC_COLLATE='C'`)
instance matching `^sv_test_[a-z0-9_]+$`. Fails closed via `assert_safe_local_test_dsn`.
"""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
import unittest
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p4_paper_ng_sql_catalog import (  # noqa: E402
    CORP_OPENING_EVENT_QUERY_KEY,
    CORP_OPENING_VARIANTS,
    ORDER_INTENT_ACQUIRE_KEY,
    ORDER_INTENT_MODES,
    ORDER_INTENT_RECOVER_KEY,
    P5_WINDOW_MODES,
    P5_WINDOW_ROWS_KEY,
    PENDING_BUY_TOGGLE_KEYS,
    STATEMENT_KEY_TO_PG_SYMBOL,
    _find_tsx_bin,
    load_ng_dual_sql,
    load_ng_lock_statements,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_ng_dual_sql(REPO_ROOT)
LOCK_SQLS = load_ng_lock_statements(REPO_ROOT)
PARITY_SHA_LOCK_PATH = CLOUDSQL_DIR / "p4_paper_ng_parity_sha_lock.json"

COVERED_STATEMENT_KEYS: frozenset[str] = (
    frozenset(STATEMENT_KEY_TO_PG_SYMBOL.keys())
    | frozenset(f"{ORDER_INTENT_ACQUIRE_KEY}:{m}" for m in ORDER_INTENT_MODES)
    | frozenset(f"{ORDER_INTENT_RECOVER_KEY}:{m}" for m in ORDER_INTENT_MODES)
    | frozenset(f"{P5_WINDOW_ROWS_KEY}:{tag}" for _, _, tag in P5_WINDOW_MODES)
    | frozenset(f"{CORP_OPENING_EVENT_QUERY_KEY}:{tag}" for tag, _ in CORP_OPENING_VARIANTS)
    | frozenset(
        f"{k}:{sfx}"
        for k in PENDING_BUY_TOGGLE_KEYS
        for sfx in ("with_turns", "base_cols")
    )
)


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


def _apply_sv_compat_precision_fix(pg_conn) -> None:
    sql_path = (
        REPO_ROOT
        / "scripts"
        / "cloudsql"
        / "pg_migrations"
        / "sv_compat"
        / "0001_fix_sqlite_datetime_and_date_precision.sql"
    )
    if sql_path.is_file():
        with pg_conn.cursor() as cur:
            cur.execute(sql_path.read_text(encoding="utf-8-sig"))
        pg_conn.commit()


def _seed_both(runner: DualDbParityRunner, domain: str, d1_sql: str, params: tuple[Any, ...] = ()) -> None:
    pg_sql = re.sub(
        r"\bINSERT\s+INTO\s+([a-z_][a-z0-9_]*)\b",
        rf"INSERT INTO {domain}.\1",
        d1_sql,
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


def _resolve_full_row_verify(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    domain: str,
    table: str,
    order_by: str | None,
    *,
    exclude_cols: tuple[str, ...] = (),
) -> tuple[str | None, str | None, str | None, str | None]:
    sqlite_cols = [row[1] for row in runner.sqlite_con.execute(f"PRAGMA table_info({table})").fetchall()]
    with runner.pg_conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (domain, table),
        )
        pg_cols = [row[0] for row in cur.fetchall()]
    pg_logical_cols = [c for c in pg_cols if c != "legacy_rowid"]
    tc.assertEqual(
        sqlite_cols,
        pg_logical_cols,
        f"Full-row logical schema drift on {domain}.{table}: sqlite={sqlite_cols} pg={pg_cols}",
    )
    if pg_cols == sqlite_cols and not exclude_cols:
        return table, order_by, None, None
    cols = [c for c in sqlite_cols if c not in exclude_cols]
    col_list = ", ".join(cols)
    order_clause = f" ORDER BY {order_by}" if order_by else ""
    return (
        None,
        None,
        f"SELECT {col_list} FROM {table}{order_clause}",
        f"SELECT {col_list} FROM {domain}.{table}{order_clause}",
    )


def _reset_identity_seq(pg_conn, domain: str, table: str, col: str = "id") -> None:
    with pg_conn.cursor() as cur:
        cur.execute(
            f"SELECT setval(pg_get_serial_sequence('{domain}.{table}', '{col}'), "
            f"COALESCE((SELECT MAX({col}) FROM {domain}.{table}), 1), "
            f"(SELECT COUNT(*) > 0 FROM {domain}.{table}))"
        )
    pg_conn.commit()


def _utc_now_str(delta_seconds: int = 0) -> str:
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=delta_seconds)).strftime("%Y-%m-%d %H:%M:%S")


class TestP4PaperNgParityLive(unittest.TestCase):
    executed_keys: set[str] = set()

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()
        cls.pg_conn = _connect_pg()
        cls.sqlite_dbs = {
            dom: bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
            for dom in ("paper", "core", "learning", "ops", "market", "execution")
        }
        _apply_sv_compat_precision_fix(cls.pg_conn)
        cls.runners = {
            dom: DualDbParityRunner(cls.sqlite_dbs[dom], cls.pg_conn)
            for dom in ("paper", "core", "learning", "ops", "market", "execution")
        }
        cls._seed_fixtures()

    @classmethod
    def tearDownClass(cls) -> None:
        try:
            if os.environ.get("WRITE_P4_NG_SHA_LOCK") == "1":
                missing = sorted(set(CATALOG.keys()) - cls.executed_keys)
                if missing:
                    raise RuntimeError(f"Cannot write SHA lockfile with unexecuted catalog keys: {missing}")
                entries = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in sorted(CATALOG.items())}
                write_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, entries)
        finally:
            for con in cls.sqlite_dbs.values():
                con.close()
            cls.pg_conn.close()

    @classmethod
    def _seed_fixtures(cls) -> None:
        now_s = _utc_now_str()
        recent_5m = _utc_now_str(-300)
        stale_20m = _utc_now_str(-1200)
        recent_1d = _utc_now_str(-86400)

        # ---- CORE domain ----
        rc = cls.runners["core"]
        _seed_both(
            rc, "core",
            "INSERT INTO stocks (id, symbol, name, market, sector, listing_market) VALUES (?, ?, ?, ?, ?, ?)",
            (101, "2330", "TSMC", "TWSE", "Semiconductor", "TWSE"),
        )
        _seed_both(
            rc, "core",
            "INSERT INTO stocks (id, symbol, name, market, sector, listing_market) VALUES (?, ?, ?, ?, ?, ?)",
            (102, "2317", "HonHai", "TWSE", "Electronics", "TWSE"),
        )
        _seed_both(
            rc, "core",
            "INSERT INTO stocks (id, symbol, name, market, sector, listing_market) VALUES (?, ?, ?, ?, ?, ?)",
            (103, "2454", "MediaTek", "TWSE", "Semiconductor", "ROTC"),
        )
        # Tied score_components & confidence on daily_recommendations to verify tie-breaker!
        alloc_1 = json.dumps({"selected": 1, "engine": "sparse_tangent_inverse_risk", "allocation_rank": 1})
        alloc_2 = json.dumps({"selected": True, "engine": "sparse_tangent_inverse_risk", "allocation_rank": 1})
        alloc_3 = json.dumps({"selected": 0, "engine": "sparse_tangent_inverse_risk", "allocation_rank": 2})
        sc_tie = json.dumps({"finalScore": 82.5, "total": 80.0})
        _seed_both(
            rc, "core",
            "INSERT INTO daily_recommendations (id, stock_id, symbol, name, date, rank, signal, confidence, current_price, score, reason, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, score_components, alpha_allocation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (10, 101, "2330", "TSMC", "2026-12-20", 1, "BUY", 0.85, 100.0, 82.5, "r1", 1, 1, 1, sc_tie, alloc_1),
        )
        _seed_both(
            rc, "core",
            "INSERT INTO daily_recommendations (id, stock_id, symbol, name, date, rank, signal, confidence, current_price, score, reason, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, score_components, alpha_allocation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (20, 102, "2317", "HonHai", "2026-12-20", 2, "BUY", 0.85, 50.0, 82.5, "r2", 1, 1, 1, sc_tie, alloc_2),
        )
        _seed_both(
            rc, "core",
            "INSERT INTO daily_recommendations (id, stock_id, symbol, name, date, rank, signal, confidence, current_price, score, reason, has_buy_signal, eligible_for_ml, eligible_for_pending_buy, score_components, alpha_allocation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (30, 103, "2454", "MediaTek", "2026-12-20", 3, "SELL", 0.90, 90.0, 40.0, "r3", 0, 1, 1, sc_tie, alloc_3),
        )

        # ---- MARKET domain ----
        rm = cls.runners["market"]
        _seed_both(rm, "market", "INSERT INTO stock_prices (id, stock_id, date, close) VALUES (?, ?, ?, ?)", (1, 101, "2026-12-20", 100.5))
        _seed_both(rm, "market", "INSERT INTO stock_prices (id, stock_id, date, close) VALUES (?, ?, ?, ?)", (2, 102, "2026-12-20", 50.25))
        _seed_both(
            rm, "market",
            "INSERT INTO technical_indicators (id, stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?, ?, ?, ?, ?)",
            (1, 101, "2026-12-18", 0.65, 72.5),
        )
        _seed_both(
            rm, "market",
            "INSERT INTO technical_indicators (id, stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?, ?, ?, ?, ?)",
            (2, 101, "2026-12-19", 0.75, 74.0),
        )
        _seed_both(
            rm, "market",
            "INSERT INTO technical_indicators (id, stock_id, date, obv_temperature_60, adaptive_rsi_upper_50) VALUES (?, ?, ?, ?, ?)",
            (3, 102, "2026-12-19", 0.55, 68.0),
        )

        # ---- LEARNING domain ----
        rl = cls.runners["learning"]
        _seed_both(
            rl, "learning",
            "INSERT INTO paired_nav_frozen_manifests_v1 (snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, part_count, prospective, snapshot_kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("snap-reg-1", "2026-12-20", "pair-1", "2026-12-20T00:00:00Z", "c" * 64, 1, 1, "execution_pair"),
        )
        _seed_both(
            rl, "learning",
            "INSERT INTO active8_ensemble_artifacts_v1 (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json, payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, archive_uri, state, production_effect) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("art-1", "coh-1", "tr-1", "2026-12-19", "active8-oof-ensemble-serving-artifact-v1", "{}", "a" * 64, "b" * 64, "PASS", "{}", "r2://art/1", "production", 1),
        )
        _seed_both(
            rl, "learning",
            "INSERT INTO active8_ensemble_pointer_v1 (singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, promotion_reason) VALUES (?, ?, ?, ?, ?, ?)",
            (1, "art-1", "coh-1", "a" * 64, "b" * 64, "parity_seed"),
        )
        # Tied generated_at on predictions for tie-breaker verification (id=10 vs id=20)
        _seed_both(
            rl, "learning",
            "INSERT INTO predictions (id, stock_id, model_name, prediction_date, generated_at, signal_raw, direction_accuracy, forecast_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (10, 101, "xgb", "2026-12-20", "2026-12-20 08:00:00", 0.4, 0.61, '{"h":5}'),
        )
        _seed_both(
            rl, "learning",
            "INSERT INTO predictions (id, stock_id, model_name, prediction_date, generated_at, signal_raw, direction_accuracy, forecast_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (20, 101, "xgb", "2026-12-20", "2026-12-20 08:00:00", 0.8, 0.68, '{"h":5}'),
        )
        _seed_both(
            rl, "learning",
            "INSERT INTO predictions (id, stock_id, model_name, prediction_date, generated_at, signal_raw, direction_accuracy, forecast_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (30, 102, "lgb", "2026-12-20", "2026-12-20 08:00:00", 0.5, 0.62, '{"h":5}'),
        )

        # ---- OPS domain ----
        ro = cls.runners["ops"]
        _seed_both(
            ro, "ops",
            "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at, checksum_verified_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("art-exec-1", "canonical_execution", "ready", "execution_daily_closure", "2026-12-20", "run-1", "r2/exec/1", "e" * 64, "v1", "2026-12-20 09:00:00", "2026-12-20 09:01:00"),
        )
        _seed_both(
            ro, "ops",
            "INSERT INTO run_artifacts (artifact_id, retention_class, status, domain, business_date, producer_run_id, r2_key, checksum, schema_version, created_at, checksum_verified_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("art-paper-1", "canonical_execution", "ready", "paper_daily_closure", "2026-12-20", "run-1", "r2/paper/1", "f" * 64, "v1", "2026-12-20 09:00:00", "2026-12-20 09:01:00"),
        )
        _seed_both(
            ro, "ops",
            "INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status) VALUES (?, ?, ?, ?)",
            ("2026-12-20", "pipeline_execution", "canon-1", "success"),
        )

        # ---- PAPER domain ----
        rp = cls.runners["paper"]
        # Synthetic small round numbers (never real account figures)
        _seed_both(rp, "paper", "INSERT INTO paper_accounts (id, cash, initial_cash, updated_at) VALUES (?, ?, ?, ?)", (1, 10000.0, 10000.0, "2026-12-20 01:00:00"))
        _seed_both(rp, "paper", "INSERT INTO paper_accounts (id, cash, initial_cash, updated_at) VALUES (?, ?, ?, ?)", (2, 5000.0, 5000.0, "2026-12-20 01:00:00"))

        plan_id_1 = "1" * 64
        plan_id_2 = "2" * 64
        plan_id_3 = "3" * 64
        plan_payload_1 = json.dumps({"plan_id": plan_id_1, "weights": {"2330": 0.5}})
        plan_payload_2 = json.dumps({"plan_id": plan_id_2, "weights": {"2330": 0.4}})
        plan_payload_3 = json.dumps({"plan_id": plan_id_3, "weights": {"2317": 0.3}})
        # Insert zzz-like plan_id_2 before plan_id_1 on same (signal_date, created_at) to verify rowid/legacy_rowid tie-breaker!
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (plan_id_2, 1, "2026-12-19", "pol-1", 1, "snap-1", plan_payload_2, "2026-12-19 10:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (plan_id_1, 1, "2026-12-19", "pol-1", 1, "snap-1", plan_payload_1, "2026-12-19 10:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (plan_id_3, 1, "2026-12-18", "pol-1", 0, "snap-0", plan_payload_3, "2026-12-18 10:00:00"),
        )
        _seed_both(rp, "paper", "INSERT INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (?, ?)", (1, plan_id_1))

        # Positions
        lc_tp1 = json.dumps({"position_tp1_progress": {"hit": True, "stage": 1}, "version": 1})
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, entry_price, entry_date, updated_at, initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, 1, "2330", "TSMC", 100, 100.0, 100.0, "2026-12-19", "2026-12-20 01:00:00", 92.0, 95.0, 105.0, 2.0, 110.0, 120.0, 0, 100, lc_tp1),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, entry_price, entry_date, updated_at, initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, 1, "2317", "HonHai", 200, 50.0, 50.0, "2026-12-20", "2026-12-20 01:00:00", 46.0, 47.0, 52.0, 2.0, 55.0, 60.0, 0, 200, "{}"),
        )

        # Orders (including tied timestamps, recent sells, entry_date JSON notes, and intent_key notes)
        buy_note_1 = json.dumps({"entry_authorization": {"id": "auth-1"}, "intent_key": "ik-buy-1", "entry_date": "2026-12-19"})
        sell_note_1 = json.dumps({"entry_date": "2026-12-18", "reason": "stop_loss"})
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (10, 1, "2330", "TSMC", "buy", 100, 100.0, 14.0, 0.0, 10014.0, "auto_ml", "BUY", 0.85, buy_note_1, "2026-12-20 01:30:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (11, 1, "2881", "Fubon", "buy", 50, 101.0, 7.0, 0.0, 5057.0, "manual", "BUY", 0.80, "not-json", "2026-12-20 01:30:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (12, 1, "2454", "MediaTek", "sell", 100, 90.0, 12.0, 27.0, 8961.0, "intraday_exit", "EXIT", 0.80, sell_note_1, recent_1d),
        )

        # Settlements (seed both buy & sell in the <=2026-12-21 bucket so both sell_total and buy_total are REAL on SQLite)
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, 1, 10, "2330", "buy", 10014.0, "2026-12-20", "2026-12-21", 0),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, 1, 12, "2454", "sell", 8961.0, "2026-12-19", "2026-12-21", 0),
        )

        # Snapshots
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, 1, "2026-12-18", 10000.0, 0.0, 10000.0, 0.0, 0.0, "2026-12-18 06:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, 1, "2026-12-19", 5000.0, 5200.0, 10200.0, 200.0, 2.0, "2026-12-19 06:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (3, 1, "2026-12-20", 5000.0, 5100.0, 10100.0, 100.0, 1.0, "2026-12-20 06:00:00"),
        )

        # Daily plan reviews & heads
        rev_ck_0 = "a" * 64
        rev_payload_0 = json.dumps({"checksum": rev_ck_0, "revision": 0})
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_daily_plan_reviews_v1 (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", rev_ck_0, plan_id_1, None, 0, rev_payload_0),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) VALUES (?, ?, ?, ?)",
            (1, "2026-12-20", rev_ck_0, plan_id_1),
        )

        # Replan outbox
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, created_at) VALUES (?, ?, ?, ?, ?)",
            ("req-pending-1", plan_id_1, json.dumps({"reason": "risk_cap"}), "pending", "2026-12-19 10:05:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, created_at) VALUES (?, ?, ?, ?, ?)",
            ("req-debate-1", plan_id_1, json.dumps({"reason": "debate_veto"}), "pending", "2026-12-19 10:05:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, created_at) VALUES (?, ?, ?, ?, ?)",
            ("req-old-1", plan_id_3, json.dumps({"reason": "stale"}), "pending", "2026-12-18 10:05:00"),
        )

        # Order intents & exit intents
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("ik-stale-1", 1, "2026-12-20", "2330", "buy", "auto_ml", "running", stale_20m, stale_20m),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("ik-failed-1", 1, "2026-12-20", "2317", "buy", "auto_ml", "failed", stale_20m, stale_20m),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_exit_intents (intent_key, account_id, trade_date, symbol, requested_shares, remaining_shares, stop_price, stop_version, trigger_price, received_at, trigger_source, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("ex-1", 1, "2026-12-20", "2330", 100, 100, 95.0, "v1", 94.5, now_s, "intraday", "EXIT_TRIGGERED_WAITING_BOOK"),
        )

        # Execution events (including tied timestamps, pending exit intents, opening basis, s12, snapshot_audit)
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (10, 1, "2026-12-20", "2330", "buy", "finlab_l5_market_data", "ok", "l5", '{"bid":100}', 1, "intraday_check", "2026-12-20 01:05:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (20, 1, "2026-12-20", "2330", "buy", "finlab_l5_market_data", "ok", "l5", '{"bid":101}', 1, "intraday_check", "2026-12-20 01:05:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (30, 1, "2026-12-20", "2330", "buy", "pending_buy", "checked_waiting", "s12_waiting", '{"detail":"authorization=a1;filled=100"}', 1, "intraday_check", "2026-12-20 01:06:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (31, 1, "2026-12-20", "2330", "buy", "pending_buy", "capped", "l4_target_capped", '{"detail":"authorization=a1;filled=100"}', 1, "l4_entry_completion", "2026-12-20 01:06:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (32, 1, "2026-12-20", "2330", "buy", "pending_buy", "cancelled", "rod_cancelled", '{}', 1, "intraday_check", "2026-12-20 01:07:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (33, 1, "2026-12-20", "2330", "buy", "pending_buy", "blocked", "l4_distribution_required_for_replacement", '{}', 1, "intraday_check", "2026-12-20 01:07:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (34, 1, "2026-12-20", "2330", None, "intraday_technical_decision", "ok", "tech_ok", '{}', None, "intraday_check", "2026-12-20 01:08:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (35, 1, "2026-12-20", "2330", None, "l4_unfillable_feedback", "recorded", "feedback", '{}', None, "l4", "2026-12-20 01:09:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (36, 1, "2026-12-20", "2330", None, "corporate_share_conversion", "ok", "conv", '{"action_id":"conv-1"}', None, "corp", "2026-12-20 00:30:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (37, 1, "2026-12-19", None, None, "corporate_opening_basis", "recorded", "chk", '{"positions":[]}', None, "paper_corporate_actions_v1", "2026-12-19 00:10:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (38, 1, "2026-12-19", None, None, "snapshot_audit", "verified", "dated_marks_complete", '{"ok":true}', None, "daily-snapshot", "2026-12-19 06:10:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (39, 1, "2026-12-20", "2330", "sell", "paper_order", "pending", "pending_exit", '{"exit_intent_key":"ex-k1","note":"old"}', None, "intraday_exit", "2026-12-20 02:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (40, 1, "2026-12-20", "2330", "sell", "paper_order", "pending", "pending_exit", '{"exit_intent_key":"ex-k2","note":"cur"}', None, "intraday_exit", "2026-12-20 02:01:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (41, 1, "2026-12-20", "2330", None, "s12_intraday_structure", "warn", "holding_authoritative_market_data_unavailable", '{}', None, "intraday_exit", recent_5m),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (42, 1, "2026-12-20", "2330", None, "or15_vwap", "ok", "hold", '{"vwap":100.5}', None, "or15_vwap_holding_v1", "2026-12-20 02:02:00"),
        )

        # Corporate entitlements & sessions
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_corporate_sessions_v1 (account_id, session_date, source_checksum, processed_at) VALUES (?, ?, ?, ?)",
            (1, "2026-12-19", "d" * 64, "2026-12-19 00:10:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_corporate_entitlements_v1 (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, terms_json, source_checksum, recognized_at, settled, settled_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "act-open-1", "2330", "cash", "2026-12-19", 100, 300.0, 0.0, 0, '{"div":3}', "d" * 64, "2026-12-19 00:10:00", 0, None),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_corporate_entitlements_v1 (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, terms_json, source_checksum, recognized_at, settled, settled_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "act-settled-1", "2330", "cash", "2026-12-18", 100, 200.0, 0.0, 0, '{"div":2}', "d" * 64, "2026-12-18 00:10:00", 1, "2026-12-20 01:00:00"),
        )

        # Misc paper state tables
        _seed_both(
            rp, "paper",
            "INSERT INTO l4_policy_account_rewards_v1 (receipt_id, known_date, policy_identity, payload_json) VALUES (?, ?, ?, ?)",
            ("rcpt-1", "2026-12-19", "pol-1", '{"reward":0.01}'),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", 10500.0, 10200.0, 0, "2026-12-20 02:00:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_atr_once_v1 (account_id, trade_date, symbol, policy, first_signal_ms, status, evidence_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2330", "swing_v1", 1000, "unknown", '{"status":"unknown"}'),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_or_range_v1 (account_id, trade_date, symbol, or_high, or_low, source, latched_ms, revisions_json, subscribed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2330", 105.0, 99.0, "ws", 1000, "[]", "2026-12-20 01:15:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_second_breakout_state_v2 (account_id, trade_date, symbol, policy, first_signal_ms, evaluated_ms, status, evidence_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2330", "sb_v2", 1000, 1500, "weak_waiting", '{"triggerMs":1500,"deadlineAuthorization":{"k":1}}'),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_second_breakout_state_v2 (account_id, trade_date, symbol, policy, first_signal_ms, evaluated_ms, status, evidence_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2317", "sb_v2", 2000, 2500, "passed", '{"triggerMs":2500,"authorization":null}'),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_kelly_calibration_runs_v1 (run_id, artifact_version, knowledge_cutoff_date, status, confidence_semantic, sample_count, date_count, source_checksum, artifact_checksum) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("krun-1", "v1", "2026-12-19", "promoted", "prob", 100, 20, "s" * 64, "k" * 64),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_kelly_calibration_artifacts_v1 (artifact_id, run_id, method, knowledge_cutoff_date, trained_through_date, confidence_semantic, bins_json, average_win_return, average_loss_return, fractional_kelly, max_kelly_pct, source_checksum, payload_checksum) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("kart-1", "krun-1", "paper-kelly-pav-v1", "2026-12-19", "2026-12-18", "prob", "[]", 0.05, 0.03, 0.5, 0.1, "s" * 64, "k" * 64),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_kelly_calibration_head_v1 (singleton_id, run_id, artifact_id, artifact_checksum, knowledge_cutoff_date) VALUES (?, ?, ?, ?, ?)",
            (1, "krun-1", "kart-1", "k" * 64, "2026-12-19"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO paper_p5_rearms_v1 (id, request_id, account_id, cutoff_sell_id, last_order_id, previous_rearm_id, incident_ref, repair_version, validation_ref, validation_sha256, approved_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "rearm-1", 1, 5, 10, 0, "inc-1", "v1", "val-1", "v" * 64, "ops"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, model_name, producer_run_id, entry_price, stop_loss, target1, target2, forecast_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("2026-12-20", 101, "ensemble", "prun-1", 100.0, 92.0, 110.0, 120.0, "{}"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, model_name, producer_run_id, entry_price, stop_loss, target1, target2, forecast_data) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("2026-12-20", 102, "ensemble", "prun-1", 50.0, 46.0, 55.0, 60.0, "{}"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2026-12-19", "ready", "completed", 2, "2026-12-20 00:30:00", "2026-12-20 00:30:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO pending_buy_items (id, run_id, symbol, name, signal, confidence, ml_entry_price, execution_status, debate_status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, 1, "2330", "TSMC", "BUY", 0.85, 100.0, "pending", "completed", "2026-12-20 00:30:00", "2026-12-20 00:30:00"),
        )
        _seed_both(
            rp, "paper",
            "INSERT INTO pending_buy_items (id, run_id, symbol, name, signal, confidence, ml_entry_price, execution_status, debate_status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, 1, "2317", "HonHai", "BUY", 0.80, 50.0, "filled", "completed", "2026-12-20 00:30:00", "2026-12-20 00:30:00"),
        )

        # Sync PG identity sequences after explicit-ID seeding
        for tbl in (
            "paper_accounts", "paper_positions", "paper_orders", "paper_settlements",
            "paper_daily_snapshots", "paper_execution_events", "paper_p5_rearms_v1",
            "pending_buy_runs", "pending_buy_items",
        ):
            _reset_identity_seq(cls.pg_conn, "paper", tbl)

    def _run_catalog_case(
        self,
        stmt_key: str,
        params: tuple[Any, ...] = (),
        *,
        ordered: bool = True,
        allow_empty: bool = False,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        verify_table: str | None = None,
        verify_order_by: str | None = None,
        exclude_verify_cols: tuple[str, ...] = (),
        check_rowcount: bool = True,
        expect_nonempty: bool = True,
    ):
        spec = CATALOG[stmt_key]
        runner = self.runners[spec.domain]
        v_tbl, v_ord, v_d1, v_pg = (None, None, None, None)
        if spec.direction == "read" and spec.domain == "paper":
            low_sql = spec.d1_sql.lower()
            if ("trade_lifecycle_json" in low_sql or "from paper_positions" in low_sql) and "trade_lifecycle_json" not in json_columns:
                json_columns = (*json_columns, "trade_lifecycle_json")
            if ("detail_json" in low_sql or "from paper_execution_events" in low_sql) and "detail_json" not in json_columns:
                json_columns = (*json_columns, "detail_json")
        if spec.direction == "write":
            self.assertIsNotNone(verify_table, f"Write case {stmt_key} must specify verify_table")
            v_tbl, v_ord, v_d1, v_pg = _resolve_full_row_verify(
                self, runner, spec.domain, verify_table, verify_order_by, exclude_cols=exclude_verify_cols
            )
            if verify_table == "paper_positions" and "trade_lifecycle_json" not in json_columns:
                json_columns = (*json_columns, "trade_lifecycle_json")
            if verify_table == "paper_execution_events" and "detail_json" not in json_columns:
                json_columns = (*json_columns, "detail_json")
            if verify_table == "paper_second_breakout_state_v2" and "evidence_json" not in json_columns:
                json_columns = (*json_columns, "evidence_json")
        case = ParityCase(
            case_id=stmt_key,
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=v_d1,
            verify_pg_sql=v_pg,
            verify_full_row_table=v_tbl,
            verify_full_row_order_by=v_ord,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
            redact_values=(spec.domain == "paper"),
            check_rowcount=check_rowcount,
        )
        report = runner.run_case(case)
        self.assertTrue(report.ok, f"Parity failed for {stmt_key} ({spec.file}::{spec.pg_symbol}): {report.to_dict()}")
        if expect_nonempty and not allow_empty:
            self.assertGreater(report.pg_row_count, 0, f"Expected non-empty rows for {stmt_key}")
        self.__class__.executed_keys.add(stmt_key)
        return report

    def test_01_python_and_small_read_files(self) -> None:
        # 1. paired_native_registration.py (2 real D1/PG queries)
        self._run_catalog_case("learning:read:8b2de3b898665055", ("snap-reg-1",))
        self._run_catalog_case("market:read:81a5874cde192642", (101, "2026-12-20"))

        # 2. dailyExecutionPaperLineage.ts (5 pending)
        self._run_catalog_case("paper:read:097bcb30eef6593b", ("2026-12-20", 1))
        self._run_catalog_case("paper:read:32f8858316909659", ("2026-12-20",))
        self._run_catalog_case("paper:read:59991249dbcbffed", ("2026-12-20",))
        self._run_catalog_case("paper:read:25296604c8a1e89b", ("2026-12-20", 1))
        self._run_catalog_case("ops:read:1922f13cb6523bd5", ("2026-12-20",), ordered=False)

        # 3. dateUtils.ts (2)
        self._run_catalog_case("paper:read:e234df77e159db48", (1,))
        self._run_catalog_case("paper:read:ead76cc1a7ebb0c8", ("2026-12-21", "2026-12-21", 1))

        # 4. l4AccountContext.ts (12)
        self._run_catalog_case("paper:read:bd1650a2c186734e", ())
        self._run_catalog_case("paper:read:3862f2ccc3853ef9", ())
        self._run_catalog_case("paper:read:8a042547b5070b7f", ())
        self._run_catalog_case("paper:read:25d9f88a9d14a2e5", (), ordered=False)
        self._run_catalog_case("paper:read:d0aa619acb9a3cc1", ())
        self._run_catalog_case("paper:read:f6e6d26f4f1d55cf", ())
        self._run_catalog_case("paper:read:4a26fc7d523ea956", ())
        self._run_catalog_case("paper:read:e2941459616905a2", ())
        self._run_catalog_case("paper:read:81b809c496f22d27", ())
        self._run_catalog_case("paper:read:0b186182207f0164", ())
        self._run_catalog_case("paper:read:b16d58dbb54e91f0", ("2026-12-19",), ordered=False)
        self._run_catalog_case("core:read:200bfca638bd02f0", ("2330", "2317"), ordered=False)

        # 5. l4AccountReward.ts (7)
        self._run_catalog_case("paper:read:ddbf41ca2a185f4e", (1, "2026-12-19"))
        self._run_catalog_case("paper:read:0850c5599df02c71", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:244947a288966a3c", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:abef6e465bb38e0d", (1,), ordered=False)
        self._run_catalog_case("paper:read:a55d3550e067c4f3", (1, "2026-12-20"), ordered=False)
        self._run_catalog_case(
            "paper:write:a03dbc44c661164d",
            ("rcpt-new-1", "2026-12-20", "pol-1", '{"reward":0.02}'),
            verify_table="l4_policy_account_rewards_v1",
            verify_order_by="receipt_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:825744fb39c8fb26", ("rcpt-new-1",))

        # 6. l4EntryContinuation.ts (3)
        self._run_catalog_case("paper:read:3b6ddb3c94f16896", (1, "2330", "2026-12-20 00:00:00", "2026-12-21 00:00:00"))
        self._run_catalog_case(
            "paper:write:b3203ecd36817cde",
            (1, "2026-12-20", "2330", "capped", '{"detail":"authorization=a2;filled=50"}'),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:42be761f3f718b98", (1, "2026-12-20", "2330", "capped"))

        # 7. l4RotationGate.ts (6)
        self._run_catalog_case("paper:read:e67db0746ab06d8f", (1, "2026-12-20 00:00:00", "2026-12-21 00:00:00"))
        self._run_catalog_case("paper:read:07a5a32ea369a333", ("2330", "2026-12-20 00:00:00", "2026-12-20"))
        self._run_catalog_case("paper:read:f13f7eac9d0e74bc", ("2026-12-19",), ordered=False)
        self._run_catalog_case("paper:read:5d771a2ccc5e698f", (1, "2330", "2026-12-20 00:00:00", "2026-12-21 00:00:00"))
        self._run_catalog_case("paper:read:8e536a45bbe72ebd", (1, "2026-12-20 00:00:00"))
        self._run_catalog_case("core:read:6c27a0164ac6fca0", ("2330", "2317"), ordered=False)

        # 8. l4UnfillableFeedback.ts (5)
        self._run_catalog_case("paper:read:787c3aa07447ac33", (1, "2026-12-18", "2026-12-20"))
        self._run_catalog_case("paper:read:f210ddc9912daee3", (1, "2026-12-20 00:00:00", "2026-12-21 00:00:00"), ordered=False)
        self._run_catalog_case("paper:read:ffe1e53fb54f503f", (1, "2026-12-18", "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:2fcde495b0dbd5ee", (1, "2026-12-18", "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:7f13db3c3813e45a", (1, "2026-12-20"))

        # 9. nativePaperExecutionFrame.ts (3)
        self._run_catalog_case("paper:read:6669f8546b0cd2f8", (1,))
        self._run_catalog_case("paper:read:3042eefaf90c7eb2", (1,))
        self._run_catalog_case("paper:read:a6baed1188378c23", (1, 0))

        # 10. paperAccountValue.ts (1)
        self._run_catalog_case("paper:read:523007008f00f0a0", (1,))

        # 11. paperCorporateSource.ts (2 — deferred from PR #903)
        self._run_catalog_case("paper:read:b96602bd68a23677", (), ordered=False)
        self._run_catalog_case("paper:read:002b6cd8ae55e166", (), ordered=False)

        # 12. paperDailyPlanRuntime.ts (1) & paperExecutionEvents.ts (1) & paperIntradayPriceCache.ts (3)
        self._run_catalog_case("paper:read:de602f93974db33c", (1, "2026-12-20"))
        self._run_catalog_case(
            "paper:write:c580b7a7f9ac7e2a",
            (1, "2026-12-20", "2330", "buy", "paper_order", "filled", "auto", '{"ok":1}', 10, 1, "test"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("core:read:25bd0689760cdd72", ("2330", "2317"), ordered=False)
        self._run_catalog_case("paper:read:fd8d5c3cfa97e8ff", (1,), ordered=False)
        self._run_catalog_case("paper:read:2d4a7641e5bfa68f", (1,), ordered=False)

    def test_02_state_and_risk_modules(self) -> None:
        # 13. intradayPortfolioRisk.ts (3)
        self._run_catalog_case("paper:read:3e13a0a28418df08", (1, "2026-12-20"))
        self._run_catalog_case(
            "paper:write:de4a89c9a15f6085",
            (1, "2026-12-20", 10800.0, 10200.0, 0, "2026-12-20 02:10:00"),
            verify_table="paper_intraday_nav_risk_v1",
            verify_order_by="account_id ASC, trade_date ASC",
        )
        self._run_catalog_case(
            "paper:write:7749572fa0598484",
            (1, "2026-12-20", 10800.0, 9500.0, 1, "2026-12-20 02:20:00", 0.05),
            verify_table="paper_intraday_nav_risk_v1",
            verify_order_by="account_id ASC, trade_date ASC",
        )

        # 14. paperActiveChallenger.ts (4)
        self._run_catalog_case(
            "paper:write:5cc65647fd71ba75",
            ("cand-1", "ml", "shadow", "test", "fv1", '{"p":1}', "n1"),
            verify_table="paper_challenger_candidates",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            "paper:write:4f2504ef58591b8f",
            ("2026-12-20", "2330", "BUY", "shadow", "cand-1", 0.5, 0.7, 0.2, "fv1", "rv1", "[]"),
            verify_table="paper_decision_attribution",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:807107abcb8a235d",
            ("2026-12-20", "cand-1", 5, 0.6, 0.55, 0.01, 0.02, 0.1, 0.8, 1, 5.0, '{"m":1}'),
            verify_table="paper_challenger_daily_metrics",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:7a9ba404bf2cc6f8",
            ("cand-1", "shadow", "active", "promote", "[]", '{"ok":1}', 0),
            verify_table="promotion_audit_events",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )

        # 15. paperAtrOnceState.ts (2)
        self._run_catalog_case("paper:read:0d0c5185b02dac81", (1, "2026-12-20", "2330", "swing_v1"))
        self._run_catalog_case(
            "paper:write:a4a1c6c4f302f1aa",
            (1, "2026-12-20", "2330", "swing_v1", 1000, "passed", '{"status":"passed"}'),
            verify_table="paper_atr_once_v1",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC, policy ASC",
            clock_columns=("updated_at",),
        )

        # 16. paperCorporateOpeningBasis.ts (1 write + 3 expanded reads)
        self._run_catalog_case(
            "paper:write:eb54e4696a83ba27",
            (1, "2026-12-20", "corporate_opening_basis", "recorded", "chk2", '{"positions":[]}', "paper_corporate_actions_v1", "2026-12-20 00:10:00"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(f"{CORP_OPENING_EVENT_QUERY_KEY}:session", (1, "2026-12-19", "corporate_opening_basis"))
        self._run_catalog_case(f"{CORP_OPENING_EVENT_QUERY_KEY}:discovery_page", (1, "corporate_opening_basis", "2026-12-20", 0))
        self._run_catalog_case(f"{CORP_OPENING_EVENT_QUERY_KEY}:history", (1, "corporate_opening_basis", "2026-12-18", "2026-12-20"))

        # 17. paperKellyCalibration.ts (6)
        self._run_catalog_case("paper:read:57a8fe01240d2df0", ("2026-12-21",))
        self._run_catalog_case(
            "paper:write:ad9d3ea3e8988fd9",
            ("krun-2", "v1", "2026-12-20", "promoted", "prob", 120, 22, "[]", "[]", "[]", "s" * 64, "m" * 64, "{}", "{}"),
            verify_table="paper_kelly_calibration_runs_v1",
            verify_order_by="run_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:2bfeec481008bc9c",
            ("kart-2", "krun-2", "paper-kelly-pav-v1", "2026-12-20", "2026-12-19", "prob", "[]", 0.06, 0.03, 0.5, 0.1, "s" * 64, "m" * 64),
            verify_table="paper_kelly_calibration_artifacts_v1",
            verify_order_by="artifact_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:73bde90435a23c9a",
            ("krun-2", "kart-2", "m" * 64, "2026-12-20"),
            verify_table="paper_kelly_calibration_head_v1",
            verify_order_by="singleton_id ASC",
            clock_columns=("promoted_at",),
        )
        self._run_catalog_case("paper:read:43e752a48fb4b3a8", ("krun-2",))
        self._run_catalog_case("paper:read:99f5e461b5d3f40b", ("2026-12-21",))

        # 18. paperOrRangeState.ts (3)
        self._run_catalog_case("paper:read:8d1f0a1d64ca7fb6", (1, "2026-12-20", "2330"))
        self._run_catalog_case(
            "paper:write:3138c918d24b12c7",
            (106.0, 98.5, "ws2", '[{"k":1}]', 1, "2026-12-20", "2330", 105.0, 99.0, "[]"),
            verify_table="paper_or_range_v1",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:ca236a0ac33e2b42",
            (1, "2026-12-20", "2317", 52.0, 49.0, "ws", 2000, "2026-12-20 01:15:00"),
            verify_table="paper_or_range_v1",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC",
            clock_columns=("updated_at",),
        )

        # 19. paperRotationAudit.ts (3)
        self._run_catalog_case("paper:read:b6f769fcca382c15", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:4764d76ef695f8b7", (1,), ordered=False)
        self._run_catalog_case(
            "paper:write:999938727ba440d4",
            (1, 12, "2026-12-20", "immature", '{"ok":true}'),
            verify_table="paper_rotation_outcomes_v1",
            verify_order_by="account_id ASC, order_id ASC, as_of_date ASC",
            clock_columns=("created_at", "updated_at"),
        )

        # 20. paperSecondBreakoutState.ts (5)
        self._run_catalog_case("paper:read:771d706c0a0cec12", (1, "2026-12-20", "2330", "sb_v2"))
        # Tests deadlineAuthorization preservation inside JSON on ON CONFLICT DO UPDATE!
        self._run_catalog_case(
            "paper:write:52d3fd1d8a726274",
            (1, "2026-12-20", "2330", "sb_v2", 1000, 1600, "passed", '{"triggerMs":1600}'),
            verify_table="paper_second_breakout_state_v2",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC, policy ASC",
            json_columns=("evidence_json",),
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:853f33fe29780203",
            (1, "2026-12-20", "2330", "sb_v2", 1600, '{"sig":1}', 1, "2026-12-20", "2330", "sb_v2", 1000),
            verify_table="paper_second_breakout_signals_v2",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC, policy ASC, signal_ms ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:277b34ac2704ad95",
            ('{"triggerMs":2500,"authorization":{"ok":true}}', 1, "2026-12-20", "2317", "sb_v2", 2000, 2500, 2600, 3000),
            verify_table="paper_second_breakout_state_v2",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC, policy ASC",
            json_columns=("evidence_json",),
            clock_columns=("updated_at",),
        )
        # Seed a weak_waiting row without deadlineAuthorization so latchDeadlineAuthorization updates 1 row
        _seed_both(
            self.runners["paper"], "paper",
            "INSERT INTO paper_second_breakout_state_v2 (account_id, trade_date, symbol, policy, first_signal_ms, evaluated_ms, status, evidence_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-20", "2454", "sb_v2", 3000, 3100, "weak_waiting", '{"triggerMs":3100}'),
        )
        self._run_catalog_case(
            "paper:write:9f6e9bd91cdd8187",
            ('{"triggerMs":3100,"deadlineAuthorization":{"ok":1}}', 1, "2026-12-20", "2454", "sb_v2"),
            verify_table="paper_second_breakout_state_v2",
            verify_order_by="account_id ASC, trade_date ASC, symbol ASC, policy ASC",
            json_columns=("evidence_json",),
            clock_columns=("updated_at",),
        )

        # 21. paperSnapshotAudit.ts (8)
        self._run_catalog_case("paper:read:a15253b709d6577d", (1,))
        self._run_catalog_case("paper:read:f6be6e7a81ae76df", (1,))
        self._run_catalog_case("paper:read:6dba562b9d6e08d6", (1,))
        self._run_catalog_case("paper:read:143d33c37e4ece81", (1,))
        self._run_catalog_case("paper:read:f50d95293bd756ae", (1, "2026-12-18", "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:f680c9a29095508c", (1, "2026-12-19", "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:8c80a0962e04298f", (1, "2026-12-19", "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:779c312d3cebf8e8", (1, "2026-12-20"))

        # 22. postExit.ts (3) & riskChecks (p1Mdd 2, p5Losses 1 + 4 expanded, p8DailyPnl 3)
        self._run_catalog_case("paper:read:4758e4846ffc7ba4", (1,))
        self._run_catalog_case("core:read:68239d573a5178e8", ("2026-12-20",))
        self._run_catalog_case("paper:read:f10760834e49841c", (1,), ordered=False)
        self._run_catalog_case("paper:read:fbd1553b099fff1e", (1,))
        self._run_catalog_case("paper:read:79c9c7a5f73c553b", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:cb3924fb5e6c0801", (1,), ordered=False)
        # All 4 (hasEnd, hasMaxId) combinations for riskChecks/p5Losses.ts
        self._run_catalog_case(f"{P5_WINDOW_ROWS_KEY}:base", (1, "2026-12-01 00:00:00", 1))
        self._run_catalog_case(f"{P5_WINDOW_ROWS_KEY}:end", (1, "2026-12-01 00:00:00", "2026-12-31 23:59:59", 1))
        self._run_catalog_case(f"{P5_WINDOW_ROWS_KEY}:maxid", (1, "2026-12-01 00:00:00", 999999, 1))
        self._run_catalog_case(f"{P5_WINDOW_ROWS_KEY}:end_maxid", (1, "2026-12-01 00:00:00", "2026-12-31 23:59:59", 999999, 1))
        self._run_catalog_case("paper:read:9fc2bfd7379964ba", ("2026-12-20", 1))
        self._run_catalog_case("paper:read:1cd691fafc8f5329", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:df40948535adc2d5", (1, "2026-12-20"))

    def test_03_plans_replan_intents_and_pending_buy(self) -> None:
        plan_id_1 = "1" * 64
        plan_id_new = "9" * 64
        plan_payload_new = json.dumps({"plan_id": plan_id_new, "weights": {"2330": 0.5}})
        rev_ck_0 = "a" * 64
        rev_ck_1 = "b" * 64
        rev_payload_1 = json.dumps({"checksum": rev_ck_1, "revision": 1})

        # 23. l4PortfolioPlan.ts (10)
        self._run_catalog_case(
            "ops:write:45690a74339723cb",
            ("warn", "l4_plan_payload", "payload_warn", '{"bytes":100}'),
            verify_table="system_logs",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:9c1614c91fba0290", ("2026-12-19",))
        self._run_catalog_case(
            "paper:write:558424e5258e777e",
            (plan_id_new, 1, "2026-12-20", "pol-1", "snap-new", plan_payload_new),
            verify_table="l4_portfolio_plans_v1",
            verify_order_by="plan_id ASC",
            clock_columns=("created_at",),
        )
        # Clear stale running intent briefly? No — test CAS head swap with exact matching anchor (0 running intents -> update stale intent to failed first on both sides)
        _seed_both(self.runners["paper"], "paper", "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost) VALUES (?, ?, ?, ?, ?, ?)", (99, 2, "2330", "TSMC", 10, 100.0))
        # Temporarily flip ik-stale-1 -> 'failed' so CAS NOT EXISTS(status='running') succeeds on BOTH DBs!
        self.runners["paper"]._run_sqlite("UPDATE paper_order_intents SET status='failed' WHERE intent_key=?", ("ik-stale-1",))
        self.runners["paper"]._run_pg("UPDATE paper.paper_order_intents SET status='failed' WHERE intent_key=$1", ("ik-stale-1",))
        pos_json = json.dumps([{"symbol": "2330", "shares": 100}, {"symbol": "2317", "shares": 200}])
        self._run_catalog_case(
            "paper:write:f13906f10a386956",
            (plan_id_new, plan_id_1, plan_id_new, plan_payload_new, "snap-new", 12, 10000.0, pos_json, pos_json, 10014.0, 8961.0),
            verify_table="l4_portfolio_head_v1",
            verify_order_by="account_id ASC",
        )
        self._run_catalog_case(
            "paper:write:03e0c95fd3acdc6f",
            (plan_id_new, plan_id_new),
            verify_table="l4_portfolio_plans_v1",
            verify_order_by="plan_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:320161607c6ae30d", (plan_id_new,))
        self._run_catalog_case("paper:read:132a9ed0299c14d8", ())
        self._run_catalog_case("paper:read:7092601bf6618d80", (plan_id_new,))
        self._run_catalog_case("paper:read:d05576ab79c30e91", ())
        self._run_catalog_case("learning:read:bbc8d443350a9fe0", ())

        # 24. l4Replan.ts (7)
        self._run_catalog_case(
            "paper:write:93fb7bc66667afea",
            ("req-new-1", plan_id_new, '{"reason":"veto"}'),
            verify_table="l4_replan_outbox_v1",
            verify_order_by="request_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:0143b11648d6b8dc",
            ("2026-12-19",),
            verify_table="l4_replan_outbox_v1",
            verify_order_by="request_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:9f0d91306c59af14",
            (),
            verify_table="l4_replan_outbox_v1",
            verify_order_by="request_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:241c65a04039d473", ("2026-12-19",))
        self._run_catalog_case(
            "paper:write:e9cda3f3130ac9a4",
            (plan_id_new, "req-pending-1"),
            verify_table="l4_replan_outbox_v1",
            verify_order_by="request_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:a8ac79b5c887ec6c",
            ("req-new-1",),
            verify_table="l4_replan_outbox_v1",
            verify_order_by="request_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:a6bda5889a2d9954", ("2026-12-20",))

        # 25. paperDailyPlan.ts (8)
        self._run_catalog_case("paper:read:2cb75528be3c73fa", (1, "2026-12-20"))
        self._run_catalog_case(
            "paper:write:d34d1caa799b3a91",
            (1, "2026-12-21", rev_ck_0, plan_id_new, json.dumps({"checksum": rev_ck_0, "revision": 0})),
            verify_table="paper_daily_plan_reviews_v1",
            verify_order_by="account_id ASC, trade_date ASC, checksum ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:92fbb1acbc44cb43",
            (1, "2026-12-21", rev_ck_0, plan_id_new, 1),
            verify_table="paper_daily_plan_heads_v1",
            verify_order_by="account_id ASC, trade_date ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case("paper:read:7fddcdf1e3e3e1f6", (1, "2026-12-21"))
        self._run_catalog_case(
            "paper:write:bc88256c7c426480",
            (1, "2026-12-21", rev_ck_1, plan_id_new, rev_ck_0, 1, rev_payload_1, 1, "2026-12-21", rev_ck_0),
            verify_table="paper_daily_plan_reviews_v1",
            verify_order_by="account_id ASC, trade_date ASC, checksum ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:dabf0b440c9c5bc7",
            (rev_ck_1, 1, "2026-12-21", rev_ck_0, 1, "2026-12-21", rev_ck_1, rev_payload_1, 1),
            verify_table="paper_daily_plan_heads_v1",
            verify_order_by="account_id ASC, trade_date ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case("paper:read:4a0a7f460577167f", (1, "2026-12-21"))
        self._run_catalog_case("paper:read:db01002a29ea5c74", (1, "2026-12-21", rev_ck_1))

        # 26. paperOrderIntent.ts (4 direct + 8 expanded modes!)
        self._run_catalog_case(
            f"{ORDER_INTENT_ACQUIRE_KEY}:none",
            ("ik-mode-none", 1, "2026-12-21", "2454"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_ACQUIRE_KEY}:l4_only",
            ("ik-mode-l4", 1, "2026-12-21", "2330", 1, plan_id_new, 1, "2330", 100),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_ACQUIRE_KEY}:l4_daily_new",
            ("ik-mode-dnew", 1, "2026-12-21", "2317", 1, plan_id_new, 1, "2317", 200, 1, "2026-12-21", rev_ck_1, plan_id_new, 1, "2026-12-21", "2317"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_ACQUIRE_KEY}:l4_daily_continuing",
            ("ik-mode-dcont", 1, "2026-12-21", "2881", 1, plan_id_new, 1, "2881", 0, 1, "2026-12-21", rev_ck_1, plan_id_new, 1, "2026-12-21", "2881"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case("paper:read:e0a1aa84fcb97710", ("ik-mode-none",))
        # Fail them cleanly so all 4 recover modes match & update rows on both DBs
        for k in ("ik-mode-none", "ik-mode-l4", "ik-mode-dnew", "ik-mode-dcont"):
            self._run_catalog_case(
                "paper:write:032f8ad4e87f3ed0",
                ("failed", None, "retry", k),
                verify_table="paper_order_intents",
                verify_order_by="intent_key ASC",
                clock_columns=("created_at", "updated_at"),
            )
        self._run_catalog_case(
            f"{ORDER_INTENT_RECOVER_KEY}:none",
            ("ik-mode-none",),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_RECOVER_KEY}:l4_only",
            ("ik-mode-l4", 1, plan_id_new, 1, "2330", 100),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_RECOVER_KEY}:l4_daily_new",
            ("ik-mode-dnew", 1, plan_id_new, 1, "2317", 200, 1, "2026-12-21", rev_ck_1, plan_id_new, 1, "2026-12-21", "2317"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            f"{ORDER_INTENT_RECOVER_KEY}:l4_daily_continuing",
            ("ik-mode-dcont", 1, plan_id_new, 1, "2881", 0, 1, "2026-12-21", rev_ck_1, plan_id_new, 1, "2026-12-21", "2881"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            "paper:write:e20e4b350109d9bb",
            (1, "2330", 10014.0, "2026-12-20", "2026-12-22", 1, "2330", "ik-buy-1"),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:c3994fec621b8215",
            ("filled", 1, "2330", "ik-buy-1", "ik-mode-l4"),
            verify_table="paper_order_intents",
            verify_order_by="intent_key ASC",
            clock_columns=("created_at", "updated_at"),
        )

        # 27. pendingBuyOrchestrator.ts (5)
        self._run_catalog_case(
            "paper:write:ae6b668738063fb7",
            (1, "2026-12-20", "2026-12-19", "2330", "TSMC", "stage1", "keep", "ok", "semi", "A", "Q1", 1.1, 1.2, 1.0, "{}"),
            verify_table="pending_buy_filter_audit",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("ops:read:a9ff7601004cc56a", ("2026-12-20",))
        self._run_catalog_case("core:read:1083a3bba4d074aa", ("2026-12-20", 0, 0, 0))
        self._run_catalog_case("paper:read:d20ad4692b08d7df", (101, 102, "2026-12-20"))
        self._run_catalog_case("learning:read:019d7f6af1c443b8", (101, 102, "2026-12-20"))

        # 28. pendingBuyStore.ts (17 direct + 6 expanded, incl. live PRAGMA/information_schema parser test!)
        spec_meta = CATALOG["system_meta:read:df86b57f416be9c1"]
        sqlite_meta_rows = [
            {"name": r[1]}
            for r in self.runners["paper"].sqlite_con.execute(spec_meta.d1_sql).fetchall()
        ]
        with self.pg_conn.cursor() as cur:
            cur.execute(spec_meta.pg_sql)
            pg_meta_rows = [{"name": r[0]} for r in cur.fetchall()]
        self.assertEqual([r["name"] for r in sqlite_meta_rows], [r["name"] for r in pg_meta_rows])
        self.assertTrue(any(r["name"] == "debate_turns_json" for r in pg_meta_rows))
        # Also invoke the REAL TS parser `hasDebateTurnsColumnInRows` if tsx is available!
        tsx_bin = _find_tsx_bin(REPO_ROOT)
        if tsx_bin is not None:
            probe_js = (
                "import { hasDebateTurnsColumnInRows } from './worker/src/lib/pendingBuyStore.ts';"
                "const rows = JSON.parse(process.argv[1]);"
                "console.log(JSON.stringify({pos: hasDebateTurnsColumnInRows(rows), "
                "neg: hasDebateTurnsColumnInRows(rows.filter((r) => r.name !== 'debate_turns_json'))}));"
            )
            env = dict(os.environ, NODE_PATH=str(tsx_bin.parents[1]))
            proc = subprocess.run(
                [str(tsx_bin), "-e", probe_js, json.dumps(pg_meta_rows)],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                check=True,
                env=env,
            )
            parsed = json.loads(proc.stdout.strip())
            self.assertEqual(parsed, {"pos": True, "neg": False})
        self.__class__.executed_keys.add("system_meta:read:df86b57f416be9c1")

        self._run_catalog_case("core:read:ceea134f531e95a9", ("2026-12-20", "2330", "2317"), ordered=False)
        self._run_catalog_case("paper:read:fa282cd87b98f4f4", ("2026-12-20", 1, "2026-12-20", 1))
        self._run_catalog_case("paper:read:908e5a61b66c1d8d", ("2026-12-20",))
        for k in PENDING_BUY_TOGGLE_KEYS:
            self._run_catalog_case(f"{k}:with_turns", (1,))
            self._run_catalog_case(f"{k}:base_cols", (1,))
        self._run_catalog_case("paper:read:49a841baeae47805", (1,))
        self._run_catalog_case("paper:read:ce7201a9754dc090", (1,), ordered=False)
        self._run_catalog_case("paper:read:c8707f7c3b920c22", (1,), ordered=False)
        self._run_catalog_case("paper:read:9bef9057990259b1", ("2026-12-20", 10))
        self._run_catalog_case("paper:read:8b504b913659bfa1", (1,), ordered=False)
        self._run_catalog_case("paper:read:ba5a36ef6ed2e6d5", (1,), ordered=False)
        self._run_catalog_case("paper:read:68cd5f1d77dd981c", ("2026-12-20",))
        self._run_catalog_case(
            "paper:write:2784f18490021cd2",
            ("2026-12-20", "ready", "empty", "halted", "error"),
            verify_table="pending_buy_runs",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            "paper:write:a719ca5e76f8adea",
            ("2026-12-20", "2026-12-19", "ready", "completed", 1, None),
            verify_table="pending_buy_runs",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        # New run id is 2 on both sides (sequence synced after id=1)
        self._run_catalog_case(
            "paper:write:d86fcf89f8120a43",
            (2, "2330", "TSMC", "BUY", 0.85, 100.0, 92.0, 110.0, 120.0, "r", "[]", "APPROVE", "completed", "pending", 0.02, 0.05, 80.0, 75.0, 85.0, 82.0, "morning", 100.0, 0, "[]"),
            verify_table="pending_buy_items",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            "paper:write:dcda8b04e680ea24",
            (2, "2317", "HonHai", "BUY", 0.80, 50.0, 46.0, 55.0, 60.0, "r", "[]", "APPROVE", "completed", "pending", 0.02, 0.05, 70.0, 70.0, 75.0, 72.0, "morning", 50.0, 0),
            verify_table="pending_buy_items",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case(
            "paper:write:4458fe8c8c56592f",
            (2, "2454", "MediaTek", "BUY", 0.78, 90.0, 84.0, 98.0, 105.0, "r", "[]", "APPROVE", "completed", "pending", 0.02, 0.04, 68.0, 72.0, 74.0, 71.0, "morning", 90.0, 0),
            verify_table="pending_buy_items",
            verify_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_catalog_case("paper:read:aeb6603dfa71e60a", (2,))

    def test_04_trading_entry_exit_corporate_settlement_worker_swing(self) -> None:
        # 29. paperEntryTasks.ts (22)
        self._run_catalog_case("market:read:437f921d4a7aa302", (101, 102, "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:2fc2bdf5e4907bb7", ("2026-12-20", "2330", 10))
        self._run_catalog_case("paper:read:96265562bd0eac86", (1, "2330", "2026-12-20 00:00:00"))
        self._run_catalog_case("paper:read:93386eacc19f22e7", (1,))
        self._run_catalog_case("paper:read:22fab70817ffa7fc", (1,), ordered=False)
        self._run_catalog_case("core:read:3a10a867706d5ea1", ("2330", "2317"), ordered=False)
        self._run_catalog_case("paper:read:0d90263b57f94a22", (1, "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:b63d111f9bbd489d", (1,))
        self._run_catalog_case("paper:read:f741fb2956d19e38", (1, "2026-12-20 00:00:00"))
        self._run_catalog_case("paper:read:1576ce30cf3abc2b", (1,), ordered=False)
        self._run_catalog_case("core:read:53636dd9c418ca53", ("2330", "2317"), ordered=False)
        self._run_catalog_case("paper:read:de21d9c6fea91652", (1,), ordered=False)
        self._run_catalog_case("paper:read:453cfa4b5af55b3e", (1,))
        self._run_catalog_case("core:read:7fd372f5fa688b2d", ("2330",))
        self._run_catalog_case("paper:read:af2a2b8ee6235df5", (1, "2330"))
        self._run_catalog_case("paper:read:be75e938dbc49688", (1, "2330"))
        # Tests json_set preserving position_tp1_progress object on conflict (isAddOn=0)!
        self._run_catalog_case(
            "paper:write:c8eec34ee472ef0f",
            (1, "2330", "TSMC", 150, 102.0, 100.0, "2026-12-20", 92.0, 96.0, 106.0, 2.0, 112.0, 122.0, 50, '{"version":2}', 0, 0),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            json_columns=("trade_lifecycle_json",),
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:9ae6f927335e3f97",
            (1, "2330", "TSMC", 50, 104.0, 7.0, 5207.0, "BUY", 0.88, '{"src":"entry"}'),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:1d8ed3efd8811e2d", (1, "2330"))
        self._run_catalog_case(
            "paper:write:0a7079f9afcb27cd",
            (1, 13, "2330", 5207.0, "2026-12-20", "2026-12-22"),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:bb8347e9b01b6946",
            (13, 250000.5),
            verify_table="paper_order_sizing_v1",
            verify_order_by="order_id ASC",
            clock_columns=("created_at",),
        )
        # Same order again: both engines keep the first portfolio_value.
        self._run_catalog_case(
            "paper:write:bb8347e9b01b6946",
            (13, 999999.0),
            verify_table="paper_order_sizing_v1",
            verify_order_by="order_id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("core:read:7e120fe7826f1edd", ("2026-12-20", "2330"))
        self._run_catalog_case(
            "paper:write:8ae493dfff35dad1",
            ("2026-12-20", "2330", '{"finalScore":82.5}', "BUY", 0.85, "normal", "Semiconductor", 104.0),
            verify_table="decision_logs",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )

        # 30. paperSwingRuntime.ts (4)
        self._run_catalog_case("paper:read:9b9c21e36d076b4a", ("2026-12-19",), ordered=False)
        # Read current trade_lifecycle_json of 2317 ('{}') and CAS update twice
        self._run_catalog_case(
            "paper:write:152e613706df94d7",
            ('{"swing":"s1"}', 1, "2317", "{}"),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:c35ff33bf50a877e",
            ('{"swing":"s2"}', 1, "2317", '{"swing":"s1"}'),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:dc7ffc07572bc4ee",
            ("2026-12-20T02:00:00Z", "2026-12-20", "swing_decay", "2317", "not_applicable", "hold", "ehat_pos", "{}", "{}"),
            verify_table="exit_shadow_log",
            verify_order_by="id ASC",
        )

        # 31. paperCorporateActions.ts (25)
        self._run_catalog_case("paper:read:de00859b5c0759aa", (1,))
        self._run_catalog_case("paper:read:6eb821e1f5538a42", (1,), ordered=False)
        self._run_catalog_case("paper:read:d144abfa9ee8fe8a", (1, "2026-12-19"))
        self._run_catalog_case("paper:read:f2f9acd7f6ce411d", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:bea27ad50f82cffa", (1,), ordered=False)
        self._run_catalog_case("paper:read:00f6be4fe4ed37c7", (1, "2026-12-19"))
        self._run_catalog_case("paper:read:a9e25d2f1aabc3cc", (1,), ordered=False)
        self._run_catalog_case(
            "paper:write:b331eed0bae4d51a",
            ('{"r":1}', 1, "act-open-1"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case(
            "paper:write:f16662366572660b",
            ("2026-12-25", "book_entry_fee", "floor_twd", 300.0, 1, "act-open-1"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case("paper:read:bccc1c9f135800f5", (1,), ordered=False)
        self._run_catalog_case("paper:read:13ff1c65b1bcb385", (1, "2330", "2026-12-20"))
        self._run_catalog_case("paper:read:6605d9b90c9fd974", (1, "act-open-1"))
        self._run_catalog_case(
            "paper:write:0d5d3a63abe4ec3c",
            (1, "act-new-cash", "2330", "cash", "2026-12-20", 150, 450.0, 0.0, 0.0, "2026-12-28", '{"div":3}', "d" * 64, "2026-12-20 00:10:00", 0, "book_entry_fee", "floor_twd", "{}"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case(
            "paper:write:d7da4c0bf3cd488e",
            (1, "2026-12-20", "corporate_action", "ok", "cash_div", "{}", "corp", "2026-12-20 00:10:00"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
        )
        self._run_catalog_case(
            "paper:write:891104829488e2ae",
            (160, 160, 1, "2330"),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:ea295453ee85c819",
            (1, "2026-12-20", "2330", "corporate_action", "ok", "split", "{}", "corp", "2026-12-20 00:11:00"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
        )
        self._run_catalog_case(
            "paper:write:565af2fecf2e0475",
            (2.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, '{"adj":1}', "2026-12-20 00:12:00", 1, "2330"),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:a06c2e9e5f5c3587",
            (1, "act-rights-1", "2330", "subscription", "2026-12-20", 160, '{"sub":1}', "d" * 64, "2026-12-20 00:12:00", '{"price":80}'),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case("paper:read:4f4819f52ae74530", (1, "act-rights-1"))
        self._run_catalog_case(
            "paper:write:e1e7de0432f6c0d3",
            (1, "act-new-stock", "2330", "stock", "2026-12-20", 160, 0.0, 16.0, 10.0, "2026-12-29", '{"s":0.1}', "d" * 64, "2026-12-20 00:12:00", 16, None, None, "{}"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case(
            "paper:write:ad99586113d8f8cc",
            ("2026-12-20 00:15:00", 1, "act-open-1"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case(
            "paper:write:ceb3f1ea28e245a7",
            (300.0, "2026-12-20 00:15:00", 1),
            verify_table="paper_accounts",
            verify_order_by="id ASC",
        )
        self._run_catalog_case(
            "paper:write:d78ca8555231d69f",
            (1, "2330", "TSMC", 16, 10.0, 10.0, "2026-12-20", "2026-12-20 00:16:00", 9.0, 9.0, 10.0, 2.0, 11.0, 12.0, 0, 16, "{}"),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:03bea5729b46be37",
            ("2026-12-20 00:16:00", 1, "act-new-stock"),
            verify_table="paper_corporate_entitlements_v1",
            verify_order_by="account_id ASC, action_id ASC",
        )
        self._run_catalog_case(
            "paper:write:983feeda8deaf3dd",
            (1, "2026-12-20", "e" * 64, "2026-12-20 00:16:00"),
            verify_table="paper_corporate_sessions_v1",
            verify_order_by="account_id ASC, session_date ASC",
        )

        # 32. paperExitTasks.ts (25)
        self._run_catalog_case(
            "paper:write:440ea3b6812e3a79",
            (97.0, 108.0, 125.0, None, 1, "2330"),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:cce50cca18b3c793",
            ("2026-12-20 02:05:00", "ex-k2", "2026-12-20", "2330", "ex-k2"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            json_columns=("detail_json",),
        )
        self._run_catalog_case("paper:read:581db30b2cdd697b", ("2026-12-20", "2330", "ex-k2"))
        self._run_catalog_case(
            "paper:write:72115afbcd702296",
            ("updated_pending", '{"exit_intent_key":"ex-k2","v":2}', "intraday_exit", 40),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            json_columns=("detail_json",),
        )
        self._run_catalog_case(
            "paper:write:6b9e9f53b003d204",
            ("filled", "resolved_ok", 12, "2026-12-20 02:06:00", "filled", 12, "2026-12-20", "2330", "ex-k2"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            json_columns=("detail_json",),
        )
        # Seed another pending exit event so supersede_by_position_resolution updates 1 row
        _seed_both(
            self.runners["paper"], "paper",
            "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (100, 1, "2026-12-20", "2330", "sell", "paper_order", "pending", "old", '{"exit_intent_key":"ex-k3"}', "intraday_tp1", "2026-12-20 02:07:00"),
        )
        _reset_identity_seq(self.pg_conn, "paper", "paper_execution_events")
        self._run_catalog_case(
            "paper:write:540e663dfa491c29",
            ("2026-12-20 02:08:00", "ex-k4", "2026-12-20", "2330", "ex-k4"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            json_columns=("detail_json",),
        )
        self._run_catalog_case("paper:read:dc61c3ab63957065", (1, "2026-12-20"), ordered=False)
        self._run_catalog_case("paper:read:dc9cbfba115e1a9b", (1,), ordered=False)
        self._run_catalog_case("core:read:f1f27ac52b093927", ("2026-12-20", "2454", "2330", 0.5), ordered=False)
        self._run_catalog_case("paper:read:816fc0f68d9fb52e", (1,), ordered=False)
        self._run_catalog_case("paper:read:2fc2754e7d522a98", (1, "2026-12-20", "2330"))
        self._run_catalog_case("paper:read:faf6044052c06bc6", (1,))
        self._run_catalog_case("paper:read:0ad143d8f6d0d912", (1, "2026-12-20", "2330"))
        cur_2330_shares = self.sqlite_dbs["paper"].execute(
            "SELECT shares FROM paper_positions WHERE account_id = 1 AND symbol = '2330'"
        ).fetchone()[0]
        self._run_catalog_case(
            "paper:write:a22c2030dc1a5e89",
            (150, 99.0, 99.0, None, 1, "2330", cur_2330_shares),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:0cac5031f47bfc03",
            (120, 1, 100.0, 100.0, None, 1, "2330", 150),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:eae579f16f433f40",
            (100, 1, 101.0, 101.0, None, 1, "2330", 120),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:3c4a40e72ef4b732",
            (1, "2317", "HonHai", 50, 51.0, 4.0, 7.0, 2539.0, 0.8, "dt_close"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:6307f61205865b46",
            (1, "2317", "HonHai", 50, 51.0, 4.0, 7.0, 2539.0, "SELL", 0.8, "eod"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:448f81fdd0632e89",
            (1, "2330", "TSMC", 20, 110.0, 3.0, 6.0, 2191.0, 0.8, "tp1"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:175b72ce8899b756",
            (1, "2330", "TSMC", 20, 111.0, 3.0, 6.0, 2211.0, 0.8, "intraday_exit"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case(
            "paper:write:8a60430d01da23ac",
            (1, "2330", "TSMC", 10, 112.0, 2.0, 3.0, 1115.0, "intraday_l4_rebalance", "EXIT", 0.8, "l4_reb"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        # 33. paperSellTransaction.ts (2) — runs IMMEDIATELY after paper_orders INSERT so last_insert_rowid() == currval()!
        self._run_catalog_case(
            "paper:write:44d6be6488d38971",
            (1, 1, "2330", 1115.0, "2330", 1115.0, "2026-12-20", "2026-12-22"),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:96cc2a6bf1f6451c", (1, "2330"))
        # Seed temp positions to test all 3 delete position sites with 1 deleted row each
        for idx, (del_key, sym) in enumerate(
            [
                ("paper:write:b32a4fd115c0722b", "3008"),
                ("paper:write:e420dfc61fd1bc60", "3034"),
                ("paper:write:f7dca65939ed4ecc", "2882"),
            ],
            start=200,
        ):
            _seed_both(
                self.runners["paper"], "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost) VALUES (?, ?, ?, ?, ?, ?)",
                (idx, 1, sym, sym, 10, 50.0),
            )
            self._run_catalog_case(del_key, (1, sym, 10), verify_table="paper_positions", verify_order_by="id ASC")

        # 34. paperWorkerTasks.ts (13)
        self._run_catalog_case("paper:read:1cde282f409e5c5d", (1,))
        self._run_catalog_case("paper:read:dd7334da22a2a45d", (1,), ordered=False)
        self._run_catalog_case("paper:read:006e27fbd5a51927", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:d0a71aa86b26982d", (1, "2026-12-20"))
        self._run_catalog_case("paper:read:f9f5bd01d596db09", (1,))
        self._run_catalog_case(
            "paper:write:b96c6ce2e4738135",
            (1, "2026-12-20", 5100.0, 5200.0, 10300.0, 300.0, 3.0, 10100.0, None, 0.01, 1.5, 2.0, 1.2, 0.15),
            verify_table="paper_daily_snapshots",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:d7d57678bd453036", (1, "2026-12-20"))
        self._run_catalog_case(
            "paper:write:1959d299b20958a7",
            (1, "2026-12-20", '{"verified":true}'),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_catalog_case("paper:read:a73a9536bc950007", (1, "2026-12-20 00:00:00"))
        self._run_catalog_case("paper:read:1b67766638cba8c4", (1, "2317"))
        cur_2317_shares = self.sqlite_dbs["paper"].execute(
            "SELECT shares FROM paper_positions WHERE account_id = 1 AND symbol = '2317'"
        ).fetchone()[0]
        self._run_catalog_case(
            "paper:write:e5ee147f8f2935ce",
            (50, 1, "2317", cur_2317_shares),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        _seed_both(
            self.runners["paper"], "paper",
            "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost) VALUES (?, ?, ?, ?, ?, ?)",
            (210, 1, "2881", "Fubon", 10, 60.0),
        )
        self._run_catalog_case(
            "paper:write:2bad45dd9bafb0f1",
            (1, "2881", 10),
            verify_table="paper_positions",
            verify_order_by="id ASC",
        )
        self._run_catalog_case(
            "paper:write:fe91d5130078cb46",
            (1, "2317", "HonHai", 50, 52.0, 4.0, 7.0, 2589.0, "rescore_sell", "rescore"),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )

        # 35. paperSettlementTasks.ts (2) — test BOTH non-null accountId and NULL accountId!
        self._run_catalog_case(
            "paper:write:b0f8a7299ca2a146",
            ("2026-12-21", 1, 1, "2026-12-21"),
            verify_table="paper_accounts",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:c17a5ca51dc1c870",
            ("2026-12-21", 1, 1),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at", "settled_at"),
        )
        # Also verify NULL accountId path on PG16 (ensures `$2::bigint IS NULL` never triggers IndeterminateDatatype)
        self._run_catalog_case(
            "paper:write:b0f8a7299ca2a146",
            ("2026-12-22", None, None, "2026-12-22"),
            verify_table="paper_accounts",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "paper:write:c17a5ca51dc1c870",
            ("2026-12-22", None, None),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at", "settled_at"),
        )

    def test_05_tied_rows_seqscan_ctid_perturbation_and_tiebreaker_mutation_red(self) -> None:
        """Rule #4 / SPEC 12/26 #3: Perturb heap `ctid` via UPDATE and disable index/bitmap scans
        (`SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`) on tied-row queries,
        confirming PG matches SQLite AND flipping the tie-breaker turns RED!
        """
        # Perturb heap physical order (`ctid`) of earlier rows on paper_execution_events, predictions, daily_recommendations
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE paper.paper_execution_events SET reason = reason WHERE id = 10")
            cur.execute("UPDATE learning.predictions SET forecast_data = forecast_data WHERE id = 10")
            cur.execute("UPDATE core.daily_recommendations SET reason = reason WHERE id = 10")
        self.pg_conn.commit()

        tie_cases = [
            ("paper:read:2fc2bdf5e4907bb7", ("2026-12-20", "2330", 10), "id ASC", "id DESC"),
            ("paper:read:07a5a32ea369a333", ("2330", "2026-12-20 00:00:00", "2026-12-20"), "id ASC", "id DESC"),
            ("learning:read:019d7f6af1c443b8", (101, 102, "2026-12-20"), "id DESC", "id ASC"),
            ("core:read:68239d573a5178e8", ("2026-12-20",), "p.id ASC", "p.id DESC"),
        ]
        for stmt_key, params, orig_tb, flipped_tb in tie_cases:
            spec = CATALOG[stmt_key]
            runner = self.runners[spec.domain]
            # 1. With indexscan/bitmapscan OFF, real PG SQL MUST match SQLite row-for-row
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                pg_cols, pg_rows, _ = runner._run_pg(spec.pg_sql, params)
            self.pg_conn.rollback()
            sq_cols, sq_rows, _ = runner._run_sqlite(spec.d1_sql, params)
            rep_ok = compare_result_sets(
                case_id=f"seqscan:{stmt_key}",
                sqlite_cols=sq_cols,
                sqlite_rows=sq_rows,
                pg_cols=pg_cols,
                pg_rows=pg_rows,
                ordered=True,
                json_columns=("detail_json",),
                redact_values=(spec.domain == "paper"),
            )
            self.assertTrue(rep_ok.ok, f"SeqScan tied-row mismatch for {stmt_key}: {rep_ok.to_dict()}")

            # 2. Mutation RED: flipping tie-breaker direction MUST diverge from SQLite!
            mut_pg_sql = spec.pg_sql.replace(orig_tb, flipped_tb)
            self.assertNotEqual(mut_pg_sql, spec.pg_sql, f"Mutation did not change SQL for {stmt_key}")
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                mut_cols, mut_rows, _ = runner._run_pg(mut_pg_sql, params)
            self.pg_conn.rollback()
            rep_mut = compare_result_sets(
                case_id=f"seqscan_mut:{stmt_key}",
                sqlite_cols=sq_cols,
                sqlite_rows=sq_rows,
                pg_cols=mut_cols,
                pg_rows=mut_rows,
                ordered=True,
                json_columns=("detail_json",),
                redact_values=(spec.domain == "paper"),
            )
            self.assertFalse(
                rep_mut.ok,
                f"Tie-breaker flip mutation ({orig_tb} -> {flipped_tb}) did NOT turn RED on {stmt_key}!",
            )

    def test_06_all_262_catalog_entries_executed(self) -> None:
        missing = sorted(set(CATALOG.keys()) - self.__class__.executed_keys)
        self.assertEqual(missing, [], f"Catalog statements not executed live on PG16: {missing}")
        self.assertEqual(set(CATALOG.keys()), COVERED_STATEMENT_KEYS)
        if PARITY_SHA_LOCK_PATH.is_file() and os.environ.get("WRITE_P4_NG_SHA_LOCK") != "1":
            pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
            errs = verify_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, pairs)
            self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


class TestP4PaperNgTwoConnConcurrencyLive(unittest.TestCase):
    """Card #957 + SPEC #1-#6 real 2-connection PG16 concurrency & race proofs:
    BOTH orderings + lock-drop RED + Rule 5 fail-closed 0-row head check, using ONLY
    real production PG SQL constants loaded from `p4_paper_ng_sql_catalog`.
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()
        conn = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", conn, repo_root=REPO_ROOT)
            scon.close()
            _apply_sv_compat_precision_fix(conn)
        finally:
            conn.close()

    def _reset_race_account(self, *, with_head: bool = True, cash: float = 10000.0) -> tuple[str, str]:
        plan_old = "a" * 64
        plan_new = "b" * 64
        conn = _connect_pg()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "TRUNCATE paper.paper_settlements, paper.paper_orders, paper.paper_positions, "
                    "paper.paper_order_intents, paper.paper_exit_intents, paper.l4_portfolio_head_v1, "
                    "paper.l4_portfolio_plans_v1, paper.paper_accounts, "
                    "paper.paper_second_breakout_signals_v2, paper.paper_second_breakout_state_v2 "
                    "RESTART IDENTITY CASCADE"
                )
                cur.execute(
                    "INSERT INTO paper.paper_accounts (id, cash, initial_cash, updated_at) VALUES (1, %s, %s, '2026-12-20 00:00:00')",
                    (cash, cash),
                )
                cur.execute(
                    "INSERT INTO paper.l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json) "
                    "VALUES (%s, 1, '2026-12-20', 'pol', 1, 'snap-old', %s), (%s, 1, '2026-12-20', 'pol', 0, 'snap-new', %s)",
                    (plan_old, '{"p":"old"}', plan_new, '{"p":"new"}'),
                )
                if with_head:
                    cur.execute("INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, %s)", (plan_old,))
            conn.commit()
        finally:
            conn.close()
        return plan_old, plan_new

    def _exec_pg_param(self, cur, pg_sql: str, params: tuple[Any, ...]):
        """Execute `$1..$N` PG SQL using psycopg `%s` positional binding (supporting repeated `$N` refs)."""
        ordered_vals: list[Any] = []

        def _repl(m: re.Match[str]) -> str:
            ordered_vals.append(params[int(m.group(1)) - 1])
            return "%s"

        sql_pct = re.sub(r"\$(\d+)", _repl, pg_sql)
        cur.execute(sql_pct, ordered_vals)

    def test_race_1_fill_first_then_swap_plan_both_orderings_and_lock_drop_red(self) -> None:
        """Card #957: '先成交再換計畫' — BOTH orderings serialize cleanly under FOR UPDATE;
        dropping the lock lets stale CAS swap commit concurrently with a buy fill (RED)!
        """
        cas_swap_sql = CATALOG["paper:write:f13906f10a386956"].pg_sql
        buy_order_sql = CATALOG["paper:write:9ae6f927335e3f97"].pg_sql
        buy_intent_l4_sql = CATALOG[f"{ORDER_INTENT_ACQUIRE_KEY}:l4_only"].pg_sql

        # ---- Ordering A: Fill acquires FOR UPDATE first -> Swap waits -> CAS sees new order_id & returns 0 rows ----
        plan_old, plan_new = self._reset_race_account()
        c_fill = _connect_pg()
        c_swap = _connect_pg()
        swap_rows: list[int] = []
        swap_blocked = threading.Event()
        try:
            with c_fill.cursor() as cf:
                cf.execute(LOCK_SQLS["entry_lock_timeout"])
                self._exec_pg_param(cf, LOCK_SQLS["entry_head_for_update"], (1,))
                self.assertEqual(cf.fetchone()[0], plan_old)
                # Insert buy order inside locked transaction
                self._exec_pg_param(cf, buy_order_sql, (1, "2330", "TSMC", 50, 100.0, 7.0, 5007.0, "BUY", 0.85, "{}"))

                def _run_swap():
                    with c_swap.cursor() as cs:
                        cs.execute(LOCK_SQLS["l4_plan_lock_timeout"])
                        swap_blocked.set()
                        self._exec_pg_param(cs, LOCK_SQLS["l4_plan_head_for_update"], (1,))
                        # Pre-fill anchor expected MAX(id)=0
                        self._exec_pg_param(
                            cs, cas_swap_sql,
                            (plan_new, plan_old, plan_new, '{"p":"new"}', "snap-new", 0, 10000.0, "[]", "[]", 0.0, 0.0),
                        )
                        swap_rows.append(cs.rowcount)
                    c_swap.commit()

                t = threading.Thread(target=_run_swap)
                t.start()
                swap_blocked.wait(timeout=3.0)
                time.sleep(0.15)
                self.assertTrue(t.is_alive(), "Swap MUST block waiting on l4_portfolio_head_v1 FOR UPDATE")
                c_fill.commit()
                t.join(timeout=5.0)
                self.assertFalse(t.is_alive())
            self.assertEqual(swap_rows, [0], "Swap CAS MUST reject stale anchor after fill committed first")
        finally:
            c_fill.close()
            c_swap.close()

        # ---- Ordering B: Swap acquires FOR UPDATE first -> Buy intent waits -> sees new plan_id & rejects stale plan ----
        plan_old, plan_new = self._reset_race_account()
        c_swap = _connect_pg()
        c_intent = _connect_pg()
        intent_rows: list[int] = []
        intent_blocked = threading.Event()
        try:
            with c_swap.cursor() as cs:
                cs.execute(LOCK_SQLS["l4_plan_lock_timeout"])
                self._exec_pg_param(cs, LOCK_SQLS["l4_plan_head_for_update"], (1,))
                self._exec_pg_param(
                    cs, cas_swap_sql,
                    (plan_new, plan_old, plan_new, '{"p":"new"}', "snap-new", 0, 10000.0, "[]", "[]", 0.0, 0.0),
                )
                self.assertEqual(cs.rowcount, 1)

                def _run_intent():
                    with c_intent.cursor() as ci:
                        ci.execute(LOCK_SQLS["order_intent_lock_timeout"])
                        intent_blocked.set()
                        self._exec_pg_param(ci, LOCK_SQLS["order_intent_head_for_update"], (1,))
                        self._exec_pg_param(ci, buy_intent_l4_sql, ("ik-race", 1, "2026-12-20", "2330", 1, plan_old, 1, "2330", 0))
                        intent_rows.append(ci.rowcount)
                    c_intent.commit()

                t = threading.Thread(target=_run_intent)
                t.start()
                intent_blocked.wait(timeout=3.0)
                time.sleep(0.15)
                self.assertTrue(t.is_alive(), "Buy intent MUST block waiting on l4_portfolio_head_v1 FOR UPDATE")
                c_swap.commit()
                t.join(timeout=5.0)
                self.assertFalse(t.is_alive())
            self.assertEqual(intent_rows, [0], "Buy intent with stale plan_old MUST return 0 rows after swap")
        finally:
            c_swap.close()
            c_intent.close()

        # ---- Lock-drop RED: WITHOUT FOR UPDATE, fill + swap BOTH commit under READ COMMITTED! ----
        plan_old, plan_new = self._reset_race_account()
        c1 = _connect_pg()
        c2 = _connect_pg()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                # Conn 1 inserts buy order (uncommitted yet, no head lock)
                self._exec_pg_param(cur1, buy_order_sql, (1, "2330", "TSMC", 50, 100.0, 7.0, 5007.0, "BUY", 0.85, "{}"))
                # Conn 2 runs CAS swap WITHOUT FOR UPDATE -> sees uncommitted MAX(id)=0 and SUCCEEDS (bug!)
                self._exec_pg_param(
                    cur2, cas_swap_sql,
                    (plan_new, plan_old, plan_new, '{"p":"new"}', "snap-new", 0, 10000.0, "[]", "[]", 0.0, 0.0),
                )
                r_swap_unlocked = cur2.rowcount
            c1.commit()
            c2.commit()
            self.assertEqual(r_swap_unlocked, 1, "Lock-drop RED proof: without FOR UPDATE, stale CAS swap wrongly succeeds!")
        finally:
            c1.close()
            c2.close()

    def test_race_2_concurrent_cash_deduction_different_symbols_both_orderings_and_lock_drop_red(self) -> None:
        """Card #957 + SPEC #6: Two concurrent buy tasks on DIFFERENT symbols (`2330` vs `2317`)
        competing for the same account's cash (10,000 budget, each order costs 7,000).
        With FOR UPDATE + Rule 5 re-read inside lock, ONLY ONE succeeds in BOTH orderings!
        Without FOR UPDATE, BOTH read 10,000 concurrently and BOTH commit -> overspend (RED)!
        """
        read_cash_sql = CATALOG["paper:read:93386eacc19f22e7"].pg_sql
        read_spend_sql = CATALOG["paper:read:f741fb2956d19e38"].pg_sql
        buy_order_sql = CATALOG["paper:write:9ae6f927335e3f97"].pg_sql
        buy_settle_sql = CATALOG["paper:write:0a7079f9afcb27cd"].pg_sql
        last_buy_sql = CATALOG["paper:read:1d8ed3efd8811e2d"].pg_sql

        def _locked_buy(conn, sym: str, cost: float, started_evt: threading.Event | None, hold_evt: threading.Event | None) -> bool:
            with conn.cursor() as cur:
                cur.execute(LOCK_SQLS["entry_lock_timeout"])
                if started_evt is not None:
                    started_evt.set()
                self._exec_pg_param(cur, LOCK_SQLS["entry_head_for_update"], (1,))
                if cur.fetchone() is None:
                    conn.rollback()
                    return False
                # Rule 5: Re-read cash and today's buy total INSIDE the locked transaction!
                self._exec_pg_param(cur, read_cash_sql, (1,))
                cash = float(cur.fetchone()[0])
                self._exec_pg_param(cur, read_spend_sql, (1, "2026-01-01 00:00:00"))
                spent = float(cur.fetchone()[0])
                if hold_evt is not None:
                    hold_evt.wait(timeout=3.0)
                if cash - spent < cost:
                    conn.rollback()
                    return False
                self._exec_pg_param(cur, buy_order_sql, (1, sym, sym, 70, 100.0, 0.0, cost, "BUY", 0.85, "{}"))
                self._exec_pg_param(cur, last_buy_sql, (1, sym))
                oid = int(cur.fetchone()[0])
                self._exec_pg_param(cur, buy_settle_sql, (1, oid, sym, cost, "2026-12-20", "2026-12-22"))
            conn.commit()
            return True

        # Ordering A (`2330` first, `2317` second) AND Ordering B (`2317` first, `2330` second)
        for first_sym, second_sym in (("2330", "2317"), ("2317", "2330")):
            self._reset_race_account(cash=10000.0)
            c1, c2 = _connect_pg(), _connect_pg()
            res: dict[str, bool] = {}
            c2_started = threading.Event()
            release_c1 = threading.Event()
            try:
                t1 = threading.Thread(target=lambda: res.__setitem__(first_sym, _locked_buy(c1, first_sym, 7000.0, None, release_c1)))
                t1.start()
                time.sleep(0.1)
                t2 = threading.Thread(target=lambda: res.__setitem__(second_sym, _locked_buy(c2, second_sym, 7000.0, c2_started, None)))
                t2.start()
                c2_started.wait(timeout=3.0)
                time.sleep(0.15)
                self.assertTrue(t2.is_alive(), "Second concurrent buy MUST block on FOR UPDATE")
                release_c1.set()
                t1.join(timeout=5.0)
                t2.join(timeout=5.0)
                self.assertEqual(res, {first_sym: True, second_sym: False})
            finally:
                c1.close()
                c2.close()

        # Lock-drop RED: WITHOUT FOR UPDATE, both read 10,000 - 0 >= 7,000 and BOTH commit (14,000 > 10,000)!
        self._reset_race_account(cash=10000.0)
        c1, c2 = _connect_pg(), _connect_pg()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                self._exec_pg_param(cur1, read_spend_sql, (1, "2026-01-01 00:00:00"))
                s1 = float(cur1.fetchone()[0])
                self._exec_pg_param(cur2, read_spend_sql, (1, "2026-01-01 00:00:00"))
                s2 = float(cur2.fetchone()[0])
                self.assertEqual((s1, s2), (0.0, 0.0))
                self._exec_pg_param(cur1, buy_order_sql, (1, "2330", "2330", 70, 100.0, 0.0, 7000.0, "BUY", 0.85, "{}"))
                self._exec_pg_param(cur2, buy_order_sql, (1, "2317", "2317", 70, 100.0, 0.0, 7000.0, "BUY", 0.85, "{}"))
            c1.commit()
            c2.commit()
            c_chk = _connect_pg()
            try:
                with c_chk.cursor() as cur:
                    self._exec_pg_param(cur, read_spend_sql, (1, "2026-01-01 00:00:00"))
                    total_spent = float(cur.fetchone()[0])
                self.assertGreater(total_spent, 10000.0, "Lock-drop RED proof: without FOR UPDATE, concurrent buys overspend!")
            finally:
                c_chk.close()
        finally:
            c1.close()
            c2.close()

    def test_race_3_rule5_missing_head_row_fails_closed_zero_writes(self) -> None:
        """Card #957 Rule 5: When account head row in `paper.l4_portfolio_head_v1` does not exist,
        `FOR UPDATE` returns 0 rows -> MUST fail closed (0 writes committed!).
        """
        self._reset_race_account(with_head=False, cash=10000.0)
        c = _connect_pg()
        try:
            with c.cursor() as cur:
                cur.execute(LOCK_SQLS["entry_lock_timeout"])
                self._exec_pg_param(cur, LOCK_SQLS["entry_head_for_update"], (1,))
                row = cur.fetchone()
                self.assertIsNone(row, "Missing head row MUST return 0 rows from FOR UPDATE")
                # Fail-closed contract: abort immediately, do NOT insert order/position/settlement
                c.rollback()
            with c.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM paper.paper_orders WHERE account_id = 1")
                self.assertEqual(cur.fetchone()[0], 0)
        finally:
            c.close()

    def test_race_4_sell_vs_t2_settlement_blocks_in_both_orderings(self) -> None:
        """Concurrent sell (`paperExitTasks` + `paperSellTransaction`) vs T+2 settlement
        (`paperSettlementTasks`) serialize cleanly via shared `l4_portfolio_head_v1 FOR UPDATE`.
        """
        sell_order_sql = CATALOG["paper:write:175b72ce8899b756"].pg_sql
        sell_settle_sql = CATALOG["paper:write:44d6be6488d38971"].pg_sql
        apply_cash_sql = CATALOG["paper:write:b0f8a7299ca2a146"].pg_sql
        mark_settled_sql = CATALOG["paper:write:c17a5ca51dc1c870"].pg_sql

        for order in ("sell_first", "settle_first"):
            self._reset_race_account(cash=10000.0)
            c1, c2 = _connect_pg(), _connect_pg()
            c2_started = threading.Event()
            try:
                with c1.cursor() as cur1:
                    if order == "sell_first":
                        cur1.execute(LOCK_SQLS["sell_tx_lock_timeout"])
                        self._exec_pg_param(cur1, LOCK_SQLS["sell_tx_head_for_update"], (1,))
                        self._exec_pg_param(cur1, sell_order_sql, (1, "2330", "TSMC", 10, 100.0, 2.0, 3.0, 995.0, 0.8, "exit"))
                        self._exec_pg_param(cur1, sell_settle_sql, (1, 1, "2330", 995.0, "2330", 995.0, "2026-12-20", "2026-12-20"))

                        def _run_c2():
                            with c2.cursor() as cur2:
                                cur2.execute(LOCK_SQLS["settlement_lock_timeout"])
                                c2_started.set()
                                self._exec_pg_param(cur2, LOCK_SQLS["settlement_head_for_update"], (1,))
                                self._exec_pg_param(cur2, apply_cash_sql, ("2026-12-20", 1, 1, "2026-12-20"))
                                self._exec_pg_param(cur2, mark_settled_sql, ("2026-12-20", 1, 1))
                            c2.commit()
                    else:
                        cur1.execute(LOCK_SQLS["settlement_lock_timeout"])
                        self._exec_pg_param(cur1, LOCK_SQLS["settlement_head_for_update"], (1,))
                        self._exec_pg_param(cur1, apply_cash_sql, ("2026-12-20", 1, 1, "2026-12-20"))
                        self._exec_pg_param(cur1, mark_settled_sql, ("2026-12-20", 1, 1))

                        def _run_c2():
                            with c2.cursor() as cur2:
                                cur2.execute(LOCK_SQLS["sell_tx_lock_timeout"])
                                c2_started.set()
                                self._exec_pg_param(cur2, LOCK_SQLS["sell_tx_head_for_update"], (1,))
                                self._exec_pg_param(cur2, sell_order_sql, (1, "2330", "TSMC", 10, 100.0, 2.0, 3.0, 995.0, 0.8, "exit"))
                                self._exec_pg_param(cur2, sell_settle_sql, (1, 1, "2330", 995.0, "2330", 995.0, "2026-12-20", "2026-12-20"))
                            c2.commit()

                    t = threading.Thread(target=_run_c2)
                    t.start()
                    c2_started.wait(timeout=3.0)
                    time.sleep(0.15)
                    self.assertTrue(t.is_alive(), f"Second conn MUST block on FOR UPDATE ({order})")
                    c1.commit()
                    t.join(timeout=5.0)
                    self.assertFalse(t.is_alive())
            finally:
                c1.close()
                c2.close()

    def test_race_5_second_breakout_for_share_blocks_conflicting_update(self) -> None:
        """`PAPER_SECOND_BREAKOUT_STATE_FOR_SHARE_PG_SQL` blocks concurrent UPDATE on the guarded
        `paper_second_breakout_state_v2` row until the signal insert commits.
        """
        self._reset_race_account()
        c_seed = _connect_pg()
        try:
            with c_seed.cursor() as cur:
                cur.execute(
                    "INSERT INTO paper.paper_second_breakout_state_v2 "
                    "(account_id, trade_date, symbol, policy, first_signal_ms, evaluated_ms, status, evidence_json) "
                    "VALUES (1, '2026-12-20', '2330', 'sb_v2', 1000, 1500, 'weak_waiting', '{\"triggerMs\":1500}')"
                )
            c_seed.commit()
        finally:
            c_seed.close()

        sig_sql = CATALOG["paper:write:853f33fe29780203"].pg_sql
        upd_sql = CATALOG["paper:write:9f6e9bd91cdd8187"].pg_sql
        c1, c2 = _connect_pg(), _connect_pg()
        c2_started = threading.Event()
        try:
            with c1.cursor() as cur1:
                cur1.execute(LOCK_SQLS["second_breakout_lock_timeout"])
                self._exec_pg_param(cur1, LOCK_SQLS["second_breakout_for_share"], (1, "2026-12-20", "2330", "sb_v2"))
                self.assertEqual(cur1.fetchone()[0], 1000)
                self._exec_pg_param(cur1, sig_sql, (1, "2026-12-20", "2330", "sb_v2", 1500, "{}", 1, "2026-12-20", "2330", "sb_v2", 1000))

                def _run_upd():
                    with c2.cursor() as cur2:
                        cur2.execute(LOCK_SQLS["second_breakout_lock_timeout"])
                        c2_started.set()
                        self._exec_pg_param(cur2, upd_sql, ('{"deadlineAuthorization":{"k":1}}', 1, "2026-12-20", "2330", "sb_v2"))
                    c2.commit()

                t = threading.Thread(target=_run_upd)
                t.start()
                c2_started.wait(timeout=3.0)
                time.sleep(0.15)
                self.assertTrue(t.is_alive(), "UPDATE on parent state row MUST block while FOR SHARE is held")
                c1.commit()
                t.join(timeout=5.0)
                self.assertFalse(t.is_alive())
        finally:
            c1.close()
            c2.close()

    def _race(self, first, second, *, expect_block: bool = True) -> tuple[Any, Any]:
        """Run `first` (hold its transaction), start `second` on another connection, then commit both."""
        c1, c2 = _connect_pg(), _connect_pg()
        out: dict[str, Any] = {}
        try:
            with c1.cursor() as cur1:
                out["first"] = first(cur1)

                def _run() -> None:
                    try:
                        with c2.cursor() as cur2:
                            out["second"] = second(cur2)
                        c2.commit()
                    except Exception as exc:  # noqa: BLE001 - surfaced to the assertion below
                        out["second"] = exc
                        c2.rollback()

                t = threading.Thread(target=_run)
                t.start()
                t.join(timeout=0.5)
                self.assertEqual(t.is_alive(), expect_block, f"second statement blocking mismatch: {out}")
                c1.commit()
                t.join(timeout=8.0)
                self.assertFalse(t.is_alive())
        finally:
            c1.close()
            c2.close()
        return out["first"], out["second"]

    def _one(self, sql: str) -> tuple[Any, ...]:
        conn = _connect_pg()
        try:
            return conn.execute(sql).fetchone()
        finally:
            conn.close()

    def _settle(self, *, lock: bool = True):
        def _do(cur):
            cur.execute(LOCK_SQLS["settlement_lock_timeout"])
            if lock:
                self._exec_pg_param(cur, LOCK_SQLS["settlement_head_for_update"], (1,))
                self.assertIsNotNone(cur.fetchone())
            self._exec_pg_param(cur, CATALOG["paper:write:b0f8a7299ca2a146"].pg_sql, ("2026-12-20", 1, 1, "2026-12-20"))
            self._exec_pg_param(cur, CATALOG["paper:write:c17a5ca51dc1c870"].pg_sql, ("2026-12-20", 1, 1))
            return cur.rowcount
        return _do

    def _sell(self, *, lock: bool = True):
        def _do(cur):
            cur.execute(LOCK_SQLS["sell_tx_lock_timeout"])
            if lock:
                self._exec_pg_param(cur, LOCK_SQLS["sell_tx_head_for_update"], (1,))
                self.assertIsNotNone(cur.fetchone())
            self._exec_pg_param(cur, CATALOG["paper:write:175b72ce8899b756"].pg_sql, (1, "2330", "TSMC", 10, 100.0, 2.0, 3.0, 995.0, 0.8, "exit"))
            self._exec_pg_param(cur, CATALOG["paper:write:44d6be6488d38971"].pg_sql, (1, 1, "2330", 995.0, "2330", 995.0, "2026-12-18", "2026-12-20"))
            return cur.rowcount
        return _do

    def test_race_6_cash_is_credited_exactly_once(self) -> None:
        """Final money, not only blocking: settle x settle and sell x settle, both orderings, plus lock-drop RED."""
        money = "SELECT (SELECT cash FROM paper.paper_accounts WHERE id=1), COUNT(*), COALESCE(SUM(settled),0) FROM paper.paper_settlements"
        self._reset_race_account(cash=10000.0)
        self._race(self._sell(), self._settle())
        self.assertEqual(tuple(map(float, self._one(money))), (10995.0, 1.0, 1.0))
        self._race(self._settle(), self._settle())
        self.assertEqual(tuple(map(float, self._one(money))), (10995.0, 1.0, 1.0))

        self._reset_race_account(cash=10000.0)
        self._race(self._settle(), self._sell())
        self.assertEqual(tuple(map(float, self._one(money))), (10000.0, 1.0, 0.0))
        self._race(self._settle(), self._settle())
        self.assertEqual(tuple(map(float, self._one(money))), (10995.0, 1.0, 1.0), "double settlement credited twice")

        # Lock-drop RED: a sell that commits between the two settlement statements is marked settled but never paid.
        self._reset_race_account(cash=10000.0)
        c_seed = _connect_pg()
        try:
            with c_seed.cursor() as cur:
                self._sell()(cur)
            c_seed.commit()
        finally:
            c_seed.close()
        c1, c2 = _connect_pg(), _connect_pg()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                self._exec_pg_param(cur1, CATALOG["paper:write:b0f8a7299ca2a146"].pg_sql, ("2026-12-20", 1, 1, "2026-12-20"))
                self._sell(lock=False)(cur2)
                c2.commit()
                self._exec_pg_param(cur1, CATALOG["paper:write:c17a5ca51dc1c870"].pg_sql, ("2026-12-20", 1, 1))
            c1.commit()
        finally:
            c1.close()
            c2.close()
        self.assertEqual(tuple(map(float, self._one(money))), (10995.0, 2.0, 2.0), "lock-drop RED proof: 995 is lost")

    def test_race_7_sell_lock_timeout_writes_nothing_and_retry_sells_once(self) -> None:
        """A sell that waits over the lock timeout raises 55P03, leaves no partial write, and succeeds on retry."""
        self._reset_race_account(cash=10000.0)
        holder, seller = _connect_pg(), _connect_pg()
        try:
            with holder.cursor() as h:
                self._exec_pg_param(h, LOCK_SQLS["entry_head_for_update"], (1,))
                with seller.cursor() as cur:
                    with self.assertRaises(Exception) as raised:
                        self._sell()(cur)
                self.assertEqual(getattr(raised.exception, "sqlstate", None), "55P03")
                seller.rollback()
            self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_orders")[0], 0)
            holder.commit()
            with seller.cursor() as cur:
                self.assertEqual(self._sell()(cur), 1)
            seller.commit()
        finally:
            holder.close()
            seller.close()
        self.assertEqual(self._one("SELECT COUNT(*), COUNT(DISTINCT order_id) FROM paper.paper_settlements"), (1, 1))

    def test_race_8_authorizations_are_write_once(self) -> None:
        """Two concurrent authorizers: the first authorization stays, the second updates 0 rows."""
        scope = (1, "2026-12-20", "2330", "sb_v2")
        for key, status, seed, extra, path in (
            ("paper:write:277b34ac2704ad95", "passed", '{"triggerMs":1500}', (1000, 1500, 999, 1000), "authorization"),
            ("paper:write:9f6e9bd91cdd8187", "weak_waiting", "{}", (), "deadlineAuthorization"),
        ):
            self._reset_race_account()
            conn = _connect_pg()
            try:
                conn.execute(
                    "INSERT INTO paper.paper_second_breakout_state_v2 (account_id, trade_date, symbol, policy, "
                    "first_signal_ms, evaluated_ms, status, evidence_json) VALUES (1, '2026-12-20', '2330', 'sb_v2', 1000, 1500, %s, %s)",
                    (status, seed),
                )
                conn.commit()
            finally:
                conn.close()

            def _auth(tag: str):
                def _do(cur):
                    self._exec_pg_param(cur, CATALOG[key].pg_sql, (json.dumps({"triggerMs": 1500, path: tag}), *scope, *extra))
                    return cur.rowcount
                return _do

            with self.subTest(key=key):
                self.assertEqual(self._race(_auth("first"), _auth("second")), (1, 0))
                row = self._one("SELECT evidence_json FROM paper.paper_second_breakout_state_v2")
                self.assertEqual(json.loads(row[0])[path], "first")

    def test_authorize_deadline_is_compared_as_numbers_when_params_are_untyped(self) -> None:
        """The Worker driver sends untyped parameters: PostgreSQL must infer numbers, not text ('999' < '1000')."""
        conn = _connect_pg()
        try:
            conn.execute("PREPARE ng_auth AS " + CATALOG["paper:write:277b34ac2704ad95"].pg_sql)
            types = conn.execute("SELECT parameter_types::text[] FROM pg_prepared_statements WHERE name = 'ng_auth'").fetchone()[0]
        finally:
            conn.rollback()
            conn.close()
        self.assertEqual(types[7:], ["double precision", "double precision"])

    def test_race_9_filled_exit_event_is_not_overwritten_as_superseded(self) -> None:
        """resolve (filled) x supersede on the same pending exit event: whichever commits first stays."""
        resolve = CATALOG["paper:write:6b9e9f53b003d204"].pg_sql
        for sup_key in ("paper:write:cce50cca18b3c793", "paper:write:540e663dfa491c29"):
            supersede = CATALOG[sup_key].pg_sql

            def _resolve(cur):
                self._exec_pg_param(cur, resolve, ("filled", "exit_intent_filled", 77, "t1", "filled", 77, "2026-12-20", "2330", "K1"))
                return cur.rowcount

            def _supersede(cur):
                self._exec_pg_param(cur, supersede, ("t2", "K2", "2026-12-20", "2330", "K2"))
                return cur.rowcount

            for first, second, status in ((_resolve, _supersede, "filled"), (_supersede, _resolve, "superseded")):
                conn = _connect_pg()
                try:
                    conn.execute("TRUNCATE paper.paper_execution_events RESTART IDENTITY CASCADE")
                    conn.execute(
                        "INSERT INTO paper.paper_execution_events (account_id, trade_date, symbol, side, event_type, status, source, reason, detail_json) "
                        "VALUES (1, '2026-12-20', '2330', 'sell', 'paper_order', 'pending', 'intraday_exit', 'r', '{\"exit_intent_key\":\"K1\"}')"
                    )
                    conn.commit()
                finally:
                    conn.close()
                with self.subTest(sup_key=sup_key, status=status):
                    self.assertEqual(self._race(first, second), (1, 0))
                    row = self._one("SELECT status, detail_json FROM paper.paper_execution_events")
                    self.assertEqual((row[0], json.loads(row[1])["resolution_status"]), (status, status))

    def test_race_10_first_latch_and_two_latchers_follow_the_d1_batch_order(self) -> None:
        """State UPSERT -> FOR SHARE -> signals: works with no state row yet, and two latchers never deadlock."""
        scope = (1, "2026-12-20", "2330", "sb_v2")

        def _latch(evaluated: int, signal: int):
            def _do(cur):
                cur.execute(LOCK_SQLS["second_breakout_lock_timeout"])
                self._exec_pg_param(cur, CATALOG["paper:write:52d3fd1d8a726274"].pg_sql, (*scope, 1000, evaluated, "weak_waiting", "{}"))
                self._exec_pg_param(cur, LOCK_SQLS["second_breakout_for_share"], scope)
                self.assertIsNotNone(cur.fetchone())
                self._exec_pg_param(cur, CATALOG["paper:write:853f33fe29780203"].pg_sql, (*scope, signal, "{}", *scope, 1000))
                return cur.rowcount
            return _do

        self._reset_race_account()
        self.assertEqual(self._race(_latch(1500, 1500), _latch(1600, 1600)), (1, 1))
        self.assertEqual(self._race(_latch(1700, 1700), _latch(1800, 1800)), (1, 1))
        self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_second_breakout_signals_v2")[0], 4)

    def test_money_guards_reject_the_wrong_state(self) -> None:
        """Each guard must block on its own: parity rows alone stay equal when one of these conditions is dropped."""

        def _rows(seed: tuple[str, ...], key: str, params: tuple[Any, ...]) -> int:
            conn = _connect_pg()
            try:
                with conn.cursor() as cur:
                    for stmt in seed:
                        cur.execute(stmt)
                    self._exec_pg_param(cur, CATALOG[key].pg_sql, params)
                    return cur.rowcount
            finally:
                conn.rollback()
                conn.close()

        # Plan swap: refused while a buy intent is running.
        plan_old, plan_new = self._reset_race_account()
        swap = ("paper:write:f13906f10a386956",
                (plan_new, plan_old, plan_new, '{"p":"new"}', "snap-new", 0, 10000.0, "[]", "[]", 0.0, 0.0))

        def _intent(minutes: int) -> str:
            return (
                "INSERT INTO paper.paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at) "
                "VALUES ('ik', 1, '2026-12-20', '2330', 'buy', 'auto_ml', 'running', '2026-12-20 00:00:00', "
                f"to_char((statement_timestamp() AT TIME ZONE 'UTC') - INTERVAL '{minutes} minutes', 'YYYY-MM-DD HH24:MI:SS'))"
            )

        self.assertEqual((_rows((), *swap), _rows((_intent(1),), *swap)), (1, 0))

        # Buy intent recovery: a running intent is taken over only after 15 minutes.
        recover = (f"{ORDER_INTENT_RECOVER_KEY}:none", ("ik",))
        self.assertEqual((_rows((_intent(16),), *recover), _rows((_intent(14),), *recover)), (1, 0))

        # Corporate entitlement: settled once.
        for key in ("paper:write:03bea5729b46be37", "paper:write:ad99586113d8f8cc"):
            got = [
                _rows(
                    (
                        "TRUNCATE paper.paper_corporate_entitlements_v1",
                        "INSERT INTO paper.paper_corporate_entitlements_v1 (account_id, action_id, symbol, kind, ex_date, eligible_shares, "
                        f"terms_json, source_checksum, recognized_at, settled) VALUES (1, 'a1', '2330', 'cash', '2026-12-01', 10, '{{}}', '{'c' * 64}', 't', {settled})",
                    ),
                    key, ("now", 1, "a1"),
                )
                for settled in (0, 1)
            ]
            self.assertEqual(got, [1, 0], key)

        # Daily plan head: advances only from the checksum the caller read.
        heads = (
            "TRUNCATE paper.paper_daily_plan_heads_v1, paper.paper_daily_plan_reviews_v1 CASCADE",
            *(
                "INSERT INTO paper.paper_daily_plan_reviews_v1 (account_id, trade_date, checksum, plan_id, revision, payload_json) "
                f"VALUES (1, '2026-12-20', '{checksum}', '{plan_old}', {revision}, '{payload}')"
                for revision, (checksum, payload) in enumerate((("1" * 64, '"p1"'), ("2" * 64, '"p2"')))
            ),
            "INSERT INTO paper.paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) "
            f"VALUES (1, '2026-12-20', '{'1' * 64}', '{plan_old}')",
        )
        got = [
            _rows(heads, "paper:write:dabf0b440c9c5bc7", ("2" * 64, 1, "2026-12-20", old, 1, "2026-12-20", "2" * 64, '"p2"', 1))
            for old in ("1" * 64, "3" * 64)
        ]
        self.assertEqual(got, [1, 0])

        # Sell settlement: the amount must match the sell order written in the same transaction.
        order = (
            "INSERT INTO paper.paper_orders (account_id, symbol, name, side, shares, price, total_cost) "
            "VALUES (1, '2330', 'TSMC', 'sell', 10, 100.0, 995.0)",
        )
        settle = "paper:write:44d6be6488d38971"
        self.assertEqual(_rows(order, settle, (1, 1, "2330", 995.0, "2330", 995.0, "2026-12-18", "2026-12-20")), 1)
        with self.assertRaises(Exception) as raised:
            _rows(order, settle, (1, 1, "2330", 996.0, "2330", 996.0, "2026-12-18", "2026-12-20"))
        self.assertEqual(getattr(raised.exception, "sqlstate", None), "23502")

    def test_sell_shares_cas_guard_writes_zero_orders_and_settlements_on_mismatch(self) -> None:
        """Card #965 (CR r4 Required #1): PG sell SQL enforces `AND shares = $N`.
        - Mutate shares before sell -> position DELETE/UPDATE affects 0 rows, transaction rolls back,
          0 orders and 0 settlements written.
        - Unchanged shares before sell -> position DELETE/UPDATE affects 1 row, 1 order and 1 settlement committed.
        """
        cases = (
            ("exit_delete", "paper:write:b32a4fd115c0722b", (1, "2330", 100), "paper:write:175b72ce8899b756", (1, "2330", "TSMC", 100, 100.0, 14.0, 30.0, 9956.0, 0.8, "exit"), 9956.0, None),
            ("eod_tp1_update", "paper:write:a22c2030dc1a5e89", (50, 98.0, 98.0, None, 1, "2330", 100), "paper:write:448f81fdd0632e89", (1, "2330", "TSMC", 50, 100.0, 7.0, 15.0, 4978.0, 0.8, "tp1"), 4978.0, 50),
            ("intraday_partial_update", "paper:write:0cac5031f47bfc03", (60, 1, 99.0, 99.0, None, 1, "2330", 100), "paper:write:175b72ce8899b756", (1, "2330", "TSMC", 40, 100.0, 6.0, 12.0, 3982.0, 0.8, "partial"), 3982.0, 60),
            ("rescore_delete", "paper:write:2bad45dd9bafb0f1", (1, "2330", 100), "paper:write:fe91d5130078cb46", (1, "2330", "TSMC", 100, 100.0, 14.0, 30.0, 9956.0, "rescore_sell", "rescore"), 9956.0, None),
            ("rescore_decrement", "paper:write:e5ee147f8f2935ce", (40, 1, "2330", 100), "paper:write:fe91d5130078cb46", (1, "2330", "TSMC", 40, 100.0, 6.0, 12.0, 3982.0, "rescore_sell", "rescore"), 3982.0, 60),
        )
        settle_sql = CATALOG["paper:write:44d6be6488d38971"].pg_sql

        for label, pos_key, pos_params, order_key, order_params, proceeds, expected_remaining in cases:
            with self.subTest(case=label):
                # 1. Mutated shares before sell (100 -> 80) -> 0 rows affected, 0 orders, 0 settlements!
                self._reset_race_account(cash=10000.0)
                conn = _connect_pg()
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost) "
                            "VALUES (1, '2330', 'TSMC', 100, 100.0)"
                        )
                    conn.commit()
                    # Concurrent writer mutates shares from 100 -> 80 before sell executes
                    with conn.cursor() as cur:
                        cur.execute("UPDATE paper.paper_positions SET shares = 80 WHERE account_id = 1 AND symbol = '2330'")
                    conn.commit()
                    with conn.cursor() as cur:
                        cur.execute(LOCK_SQLS["sell_tx_lock_timeout"])
                        self._exec_pg_param(cur, LOCK_SQLS["sell_tx_head_for_update"], (1,))
                        self._exec_pg_param(cur, CATALOG[pos_key].pg_sql, pos_params)
                        self.assertEqual(cur.rowcount, 0, f"{label}: mutated shares MUST match 0 rows")
                        # Contract: rowcount != 1 -> abort & rollback; do NOT insert order or settlement
                        conn.rollback()
                finally:
                    conn.close()
                self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_orders")[0], 0, f"{label}: mutated shares -> 0 orders")
                self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_settlements")[0], 0, f"{label}: mutated shares -> 0 settlements")
                self.assertEqual(self._one("SELECT shares FROM paper.paper_positions WHERE account_id = 1 AND symbol = '2330'")[0], 80)

                # 2. Unchanged shares before sell (stays 100) -> 1 row affected, 1 order, 1 settlement!
                self._reset_race_account(cash=10000.0)
                conn = _connect_pg()
                try:
                    with conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost) "
                            "VALUES (1, '2330', 'TSMC', 100, 100.0)"
                        )
                    conn.commit()
                    with conn.cursor() as cur:
                        cur.execute(LOCK_SQLS["sell_tx_lock_timeout"])
                        self._exec_pg_param(cur, LOCK_SQLS["sell_tx_head_for_update"], (1,))
                        self._exec_pg_param(cur, CATALOG[pos_key].pg_sql, pos_params)
                        self.assertEqual(cur.rowcount, 1, f"{label}: unchanged shares MUST match 1 row")
                        self._exec_pg_param(cur, CATALOG[order_key].pg_sql, order_params)
                        self.assertEqual(cur.rowcount, 1)
                        self._exec_pg_param(
                            cur,
                            settle_sql,
                            (1, 1, "2330", proceeds, "2330", proceeds, "2026-12-20", "2026-12-22"),
                        )
                        self.assertEqual(cur.rowcount, 1)
                    conn.commit()
                finally:
                    conn.close()
                self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_orders")[0], 1, f"{label}: unchanged shares -> 1 order")
                self.assertEqual(self._one("SELECT COUNT(*) FROM paper.paper_settlements")[0], 1, f"{label}: unchanged shares -> 1 settlement")
                pos_row = self._one("SELECT shares FROM paper.paper_positions WHERE account_id = 1 AND symbol = '2330'")
                if expected_remaining is None:
                    self.assertIsNone(pos_row)
                else:
                    self.assertEqual(pos_row[0], expected_remaining)


if __name__ == "__main__":
    unittest.main()
