#!/usr/bin/env python3
"""Card #957 (P4 paper Batch 2): Live SQLite vs PostgreSQL 16.16 parity for all 13 files /
94 inventory statements (98 concrete catalog entries) / 16 writes, real 2-connection PG16
concurrency & race tests (SPEC #1–#6), mutation proofs, Card #962 sv_compat precision fix
on ephemeral PG16, full-row write verification (SPEC #7), and SHA-256 lockfile generation.

ZERO copy-pasted production SQL: every ParityCase pulls `d1_sql` and `pg_sql` directly
from live production `.ts` (via `tsx`) and `.py` AST via `p4_paper_b2_sql_catalog.load_b2_dual_sql()`.

Financial redaction (SPEC line 73): all `paper` domain cases enforce `redact_values=True`
so diff reports emit ONLY row counts, row index, column names, and diff codes (NEVER amounts/prices/shares).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to an isolated local PostgreSQL 16 (`LC_COLLATE='C'`)
instance (port 55464). Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p4_paper_b2_sql_catalog import (  # noqa: E402
    FRAGMENT_INVENTORY_KEYS,
    POST_VERIFY_PAPER_ROWS_KEY,
    POST_VERIFY_PAPER_TABLES,
    RETENTION_BACKLOG_STD_KEY,
    RETENTION_SELECT_STD_KEY,
    STATEMENT_KEY_TO_PG_SYMBOL,
    load_b2_dual_sql,
    load_b2_lock_statements,
    load_b2_retention_runtime_bundle,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_b2_dual_sql(REPO_ROOT)
LOCK_SQLS = load_b2_lock_statements(REPO_ROOT)
PARITY_SHA_LOCK_PATH = CLOUDSQL_DIR / "p4_paper_b2_parity_sha_lock.json"

COVERED_STATEMENT_KEYS: frozenset[str] = (
    frozenset(STATEMENT_KEY_TO_PG_SYMBOL.keys())
    | frozenset(f"{POST_VERIFY_PAPER_ROWS_KEY}:{t}" for t in POST_VERIFY_PAPER_TABLES)
    | frozenset({f"{RETENTION_BACKLOG_STD_KEY}:archive_scan", f"{RETENTION_SELECT_STD_KEY}:archive_scan"})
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


def _apply_sv_compat_precision_fix_on_ephemeral_pg(pg_conn) -> None:
    """Apply Card #962 `sv_compat.sqlite_date` / `sqlite_datetime` precision fix directly from
    the local repo file (CR r2 S5: post-rebase, no `git show origin/main` needed).
    """
    sql_path = REPO_ROOT / "scripts" / "cloudsql" / "pg_migrations" / "sv_compat" / "0001_fix_sqlite_datetime_and_date_precision.sql"
    sql = sql_path.read_text(encoding="utf-8-sig")
    with pg_conn.cursor() as cur:
        cur.execute(sql)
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


def _run_catalog_case(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    executed_keys: set[str],
    stmt_key: str,
    *,
    case_suffix: str = "",
    params: tuple[Any, ...] = (),
    verify_table: str | None = None,
    verify_order_by: str | None = None,
    verify_exclude_cols: tuple[str, ...] = (),
    ordered: bool = True,
    allow_empty: bool = False,
    clock_columns: tuple[str, ...] = (),
    json_columns: tuple[str, ...] = (),
    aggregate_float_columns: tuple[str, ...] = (),
    check_rowcount: bool = True,
) -> Any:
    spec = CATALOG[stmt_key]
    v_tbl, v_ord, v_d1, v_pg = (None, None, None, None)
    if verify_table is not None:
        v_tbl, v_ord, v_d1, v_pg = _resolve_full_row_verify(
            tc,
            runner,
            spec.domain,
            verify_table,
            verify_order_by,
            exclude_cols=verify_exclude_cols,
        )
    case_id = f"{stmt_key}{case_suffix}"
    case = ParityCase(
        case_id=case_id,
        domain=spec.domain,
        direction=spec.direction,  # type: ignore[arg-type]
        d1_sql=spec.d1_sql,
        pg_sql=spec.pg_sql,
        params=params,
        verify_full_row_table=v_tbl,
        verify_full_row_order_by=v_ord,
        verify_d1_sql=v_d1,
        verify_pg_sql=v_pg,
        ordered=ordered,
        allow_empty=allow_empty,
        clock_columns=clock_columns,
        json_columns=json_columns,
        aggregate_float_columns=aggregate_float_columns,
        redact_values=(spec.domain == "paper"),
        check_rowcount=check_rowcount,
    )
    rep = runner.run_case(case)
    tc.assertTrue(
        rep.ok,
        f"Parity FAILED for {case_id} ({spec.file} :: {spec.pg_symbol}): {json.dumps(rep.to_dict(), ensure_ascii=False)}",
    )
    executed_keys.add(stmt_key)
    return rep


class TestP4PaperB2ParityLive(unittest.TestCase):
    """Live SQLite vs PostgreSQL 16.16 parity for all 98 catalog entries (94 inventory keys)."""

    executed_keys: set[str] = set()

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()
        cls.pg_conn = _connect_pg()
        cls.domains = ("paper", "core", "market", "learning", "ops", "execution", "research")
        cls.sqlite_conns = {
            dom: bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
            for dom in cls.domains
        }
        _apply_sv_compat_precision_fix_on_ephemeral_pg(cls.pg_conn)
        cls.runners = {
            dom: DualDbParityRunner(cls.sqlite_conns[dom], cls.pg_conn)
            for dom in cls.domains
        }
        cls.executed_keys = set()
        cls._seed_fixtures()

    @classmethod
    def tearDownClass(cls) -> None:
        for con in getattr(cls, "sqlite_conns", {}).values():
            con.close()
        if hasattr(cls, "pg_conn"):
            cls.pg_conn.close()

    @classmethod
    def _seed_fixtures(cls) -> None:
        # ── CORE domain fixtures ──
        r_core = cls.runners["core"]
        _seed_both(
            r_core,
            "core",
            "INSERT INTO stocks (id, symbol, name, market, sector) VALUES (?, ?, ?, ?, ?)",
            (101, "2330", "TSMC", "TWSE", "Semiconductor"),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO stocks (id, symbol, name, market, sector) VALUES (?, ?, ?, ?, ?)",
            (102, "2317", "HonHai", "TWSE", "Electronics"),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO market_risk (id, date, vix, vix_level, twii_close, risk_score, risk_level, risk_summary, calculated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-19", 14.5, "low", 22500.0, 25, "green", "calm", "2026-12-19 08:00:00"),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO market_risk (id, date, vix, vix_level, twii_close, risk_score, risk_level, risk_summary, calculated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, "2026-12-20", 16.25, "moderate", 22850.5, 42, "yellow", "watch", "2026-12-20 08:00:00"),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO daily_recommendations (id, date, stock_id, symbol, name, rank, score, signal, confidence, reason, "
            "score_components, ml_vote_summary, alpha_context, alpha_allocation, market_segment, recommendation_lane, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                1,
                "2026-12-19",
                101,
                "2330",
                "TSMC",
                1,
                88.5,
                "BUY",
                0.78,
                "strong_momentum",
                '{"version":"score_v2","total":88.5}',
                '{"votes":5}',
                '{"regime":"bull"}',
                '{"selected":1}',
                "LISTED",
                "tradable",
                "2026-12-19 06:00:00",
            ),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO daily_recommendations (id, date, stock_id, symbol, name, rank, score, signal, confidence, reason, "
            "score_components, ml_vote_summary, alpha_context, alpha_allocation, market_segment, recommendation_lane, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                2,
                "2026-12-20",
                101,
                "2330",
                "TSMC",
                1,
                91.2,
                "STRONG_BUY",
                0.84,
                "leader",
                '{"version":"score_v2","total":91.2}',
                '{"votes":6}',
                '{"regime":"bull"}',
                '{"selected":1}',
                "LISTED",
                "tradable",
                "2026-12-20 06:00:00",
            ),
        )
        _seed_both(
            r_core,
            "core",
            "INSERT INTO daily_recommendations (id, date, stock_id, symbol, name, rank, score, signal, confidence, reason, "
            "score_components, ml_vote_summary, alpha_context, alpha_allocation, market_segment, recommendation_lane, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                3,
                "2026-12-20",
                102,
                "2317",
                "HonHai",
                2,
                76.4,
                "BUY",
                0.65,
                "value",
                '{"version":"score_v2","total":76.4}',
                '{"votes":4}',
                '{"regime":"bull"}',
                '{"selected":1}',
                "LISTED",
                "tradable",
                "2026-12-20 06:00:00",
            ),
        )

        # ── MARKET domain fixtures ──
        r_mkt = cls.runners["market"]
        for row in (
            (1, 101, "2026-12-19", 990.0, 1005.0, 985.0, 1000.0, 1000.0, 25000, "2026-12-19 07:00:00"),
            (2, 101, "2026-12-20", 1002.0, 1020.0, 998.0, 1015.0, 1015.0, 31000, "2026-12-20 07:00:00"),
            (3, 102, "2026-12-20", 180.0, 185.0, 179.0, 184.5, 184.5, 42000, "2026-12-20 07:00:00"),
        ):
            _seed_both(
                r_mkt,
                "market",
                "INSERT INTO stock_prices (id, stock_id, date, open, high, low, close, adj_close, volume, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            (1, "2330", "2026-12-19", 5000, 3000, 2000, 1000, 200, 800, 300, 100, 200, "2026-12-19 08:00:00"),
            (2, "2330", "2026-12-20", 7000, 2500, 4500, 1200, 400, 800, 500, 200, 300, "2026-12-20 08:00:00"),
            (3, "2317", "2026-12-20", 4000, 3500, 500, 600, 300, 300, 250, 150, 100, "2026-12-20 08:00:00"),
        ):
            _seed_both(
                r_mkt,
                "market",
                "INSERT INTO chip_data (id, symbol, date, foreign_buy, foreign_sell, foreign_net, "
                "trust_buy, trust_sell, trust_net, dealer_buy, dealer_sell, dealer_net, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            ("2330", "2026-12-20", "LISTED_OTC", "buy", 1, "1440", "Merrill", 120.5, 10.0, 110.5, "finlab.broker_transactions", "{}", "2026-12-20", "2026-12-20 09:00:00"),
            ("2330", "2026-12-20", "LISTED_OTC", "sell", 1, "1470", "Morgan", 15.0, 95.0, -80.0, "finlab.broker_transactions", "{}", "2026-12-20", "2026-12-20 09:00:00"),
            ("2317", "2026-12-20", "LISTED_OTC", "buy", 1, "9200", "KGI", 80.0, 20.0, 60.0, "finlab.broker_transactions", "{}", "2026-12-20", "2026-12-20 09:00:00"),
        ):
            _seed_both(
                r_mkt,
                "market",
                "INSERT INTO canonical_broker_rank_daily (stock_id, date, market_segment, rank_side, rank_no, "
                "broker_code, broker_name, buy_lots, sell_lots, net_lots, source, lineage_json, as_of_date, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            ("2330", "2026-12-20", "LISTED_OTC", 500.0, 200.0, 300.0, 150.0, 0.42, 300000.0, 12, 0.35, "finlab.broker_transactions", "{}", "2026-12-20", "2026-12-20 09:00:00"),
            ("2317", "2026-12-20", "LISTED_OTC", 350.0, 250.0, 100.0, 40.0, 0.16, 65000.0, 8, 0.21, "finlab.broker_transactions", "{}", "2026-12-20", "2026-12-20 09:00:00"),
        ):
            _seed_both(
                r_mkt,
                "market",
                "INSERT INTO canonical_broker_flow_daily (stock_id, date, market_segment, buy_shares, sell_shares, net_shares, "
                "dominant_net_shares, gross_imbalance_shares, estimated_amount, broker_count, concentration, source, lineage_json, as_of_date, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )

        # ── LEARNING domain fixtures ──
        r_lrn = cls.runners["learning"]
        sha_a = "a" * 64
        sha_b = "b" * 64
        _seed_both(
            r_lrn,
            "learning",
            "INSERT INTO active8_ensemble_artifacts_v1 (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, "
            "schema_version, payload_json, payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, "
            "archive_uri, state, production_effect, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "art-1",
                "cohort-2026q4",
                "train-run-1",
                "2026-12-10",
                "active8-oof-ensemble-serving-artifact-v1",
                "{}",
                sha_a,
                sha_b,
                "PASS",
                "{}",
                "gs://bucket/art-1.json",
                "production",
                1,
                "2026-12-10 00:00:00",
                "2026-12-10 00:00:00",
            ),
        )
        _seed_both(
            r_lrn,
            "learning",
            "INSERT INTO active8_ensemble_pointer_v1 (singleton_id, artifact_id, cohort_id, payload_checksum, "
            "base_artifact_set_checksum, promoted_at, promotion_reason, promotion_evidence_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "art-1", "cohort-2026q4", sha_a, sha_b, "2026-12-10 01:00:00", "promoted", '{"ok":true}'),
        )
        _seed_both(
            r_lrn,
            "learning",
            "INSERT INTO paired_nav_frozen_manifests_v1 (snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, "
            "part_count, prospective, snapshot_kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("snap-alloc-1", "2026-12-18", "run-1", "2026-12-18 14:00:00", sha_a, 2, 1, "allocation_context"),
        )
        _seed_both(
            r_lrn,
            "learning",
            "INSERT INTO paired_nav_cold_objects_v1 (snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, "
            "view_kind, view_checksum, view_part_count, verified_at, retain_until) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("snap-alloc-1", sha_a, "gs://cold/snap-alloc-1.json", 2048, 2, "full", sha_a, 2, "2026-12-18 14:05:00", "2036-12-25 14:05:00"),
        )
        for row in (
            (101, "2026-12-10", "2026-12-11", 100.0, 1.0, "2026-12-17", 105.0, 1.0, "2026-12-17", "finlab", "v1", "2026-12-17 15:00:00"),
            (102, "2026-12-10", "2026-12-11", 200.0, 1.0, "2026-12-17", 196.0, 1.0, "2026-12-17", "finlab", "v1", "2026-12-17 15:00:00"),
        ):
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, "
                "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version, materialized_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for d in ("2026-12-01", "2026-12-02"):
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO signal_strength_bucket_daily_v1 (prediction_date, bucket_scheme, bucket, n_rows, n_matured, "
                "day_rows, computed_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (d, "ehat-over-cost-v1", "b1", 10, 10, 10, "2026-12-10 00:00:00"),
            )
        # Portfolio-ML training rows (including boundary date -365 days and 1 day older!)
        for snap_d, known_d, ret in (
            ("2025-12-20", "2025-12-26", 0.015),  # exact -365d from 2026-12-20 (INCLUDED)
            ("2025-12-19", "2025-12-25", 0.011),  # -366d from 2026-12-20 (EXCLUDED)
            ("2026-12-10", "2026-12-17", 0.032),  # within window (INCLUDED)
        ):
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO allocator_ev_feature_snapshots (snapshot_date, stock_id, symbol, score, alpha_allocation, "
                "market_heat_expected_return, market_segment, snapshot_source, as_of_guard, generation_mode, generated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (snap_d, 101, "2330", 85.0, '{"expected_return":0.02}', 0.01, "LISTED", "native_v1", "guard-ok", "native", f"{snap_d} 08:00:00"),
            )
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO selection_reference_snapshots_v1 (signal_date, symbol, producer_run_id, stock_id, hard_gate_passed, "
                "hard_gate_reason, feature_available, strategy_labeled, strategy_selected, selection_stage, strategy_registry_checksum, "
                "feature_contract_version, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (snap_d, "2330", "prod-run-1", 101, 1, "ok", 1, 1, 1, "final", sha_a, "v1", f"{snap_d} 08:00:00"),
            )
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO canonical_selection_outcomes_v1 (signal_date, symbol, producer_run_id, horizon_days, entry_date, "
                "exit_date, outcome_known_date, gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net, "
                "benchmark_scope, residual_return_net, cross_section_rank, adjustment_source, reference_contract_version, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (snap_d, "2330", "prod-run-1", 5, known_d, known_d, known_d, ret, 58.5, ret - 0.005, 0.01, "market", ret - 0.015, 0.9, "finlab", "v1", f"{known_d} 15:00:00"),
            )
        # Predictions for enrichPendingBuyContext
        for row in (
            (1, 101, "ensemble", "2026-12-20 07:00:00", "2026-12-20", 0.61, '{"alpha_context":{"v":1}}', "2026-12-20 07:00:00", "BUY"),
            (2, 101, "ensemble", "2026-12-20 08:00:00", "2026-12-20", 0.65, '{"alpha_context":{"v":2}}', "2026-12-20 08:00:00", "STRONG_BUY"),
            (3, 101, "lgbm_v1", "2026-12-20 08:00:00", "2026-12-20", 0.62, '{"raw":1}', "2026-12-20 08:00:00", "BUY"),
            (4, 101, "lgbm_v1::challenger", "2026-12-20 08:05:00", "2026-12-20", 0.70, '{"raw":9}', "2026-12-20 08:05:00", "BUY"),
            (5, 102, "ensemble", "2026-12-20 08:00:00", "2026-12-20", 0.58, '{"alpha_context":{"v":3}}', "2026-12-20 08:00:00", "BUY"),
            (6, 102, "catboost_v1", "2026-12-20 08:00:00", "2026-12-20", 0.59, '{"raw":2}', "2026-12-20 08:00:00", "BUY"),
        ):
            _seed_both(
                r_lrn,
                "learning",
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date, direction_accuracy, "
                "forecast_data, created_at, signal_raw) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )

        # ── OPS domain fixtures ──
        r_ops = cls.runners["ops"]
        _seed_both(
            r_ops,
            "ops",
            "INSERT INTO price_horizon_projection_status (signal_date, entry_date, exit_date, candidate_count, "
            "materialized_count, rejected_count, status, source, projection_version, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("2026-12-10", "2026-12-11", "2026-12-17", 10, 9, 1, "success", "finlab", "v1", "2026-12-17 16:00:00"),
        )
        _seed_both(
            r_ops,
            "ops",
            "INSERT INTO weekly_audit_reports (id, report_date, report_text, l1_json, l2_json, l3_json, risk_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (1, "2026-12-13", "Week 50 report", '{"ret":1}', '{"n":3}', '{"m":8}', '{"pbo":0.1}', "2026-12-13 14:00:00"),
        )

        # ── PAPER domain fixtures ──
        r_p = cls.runners["paper"]
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
            (1, "Synthetic Acct", 850000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-20 00:00:00"),
        )
        plan_id_1 = "1" * 64
        plan_id_2 = "2" * 64
        plan_payload_1 = json.dumps(
            {
                "signal_date": "2026-12-10",
                "strategy_mode": "r33_live_v1",
                "l3_identity": {"cohort_id": "cohort-2026q4", "payload_checksum": sha_a},
                "r33_projection": {"calibration_checksum": sha_b},
                "targets": {
                    "2330": {
                        "expected_return_gross": 0.025,
                        "distribution": {"expected_return_semantic": "five_session_relative_pool_decimal"},
                        "r33": {
                            "role": "pool",
                            "score": 1.45,
                            "expected_excess": 0.025,
                            "z": {"m1": 1.2, "m2": -0.3},
                            "available": {"m1": True, "m2": True},
                        },
                    },
                    "2317": {
                        "expected_return_gross": None,
                        "distribution": {"expected_return_semantic": "five_session_relative_pool_decimal"},
                        "r33": {
                            "role": "pool",
                            "score": None,
                            "expected_excess": None,
                            "z": {"m1": 0.4},
                            "available": {"m1": True},
                        },
                    },
                },
            },
            sort_keys=True,
        )
        plan_payload_2 = json.dumps(
            {
                "signal_date": "2026-12-10",
                "strategy_mode": "r33_live_v2",
                "l3_identity": {"cohort_id": "cohort-2026q4", "payload_checksum": sha_a},
                "r33_projection": {"calibration_checksum": sha_b},
                "targets": {
                    "2330": {
                        "expected_return_gross": 0.031,
                        "distribution": {"expected_return_semantic": "five_session_relative_pool_decimal"},
                        "r33": {
                            "role": "pool",
                            "score": 1.88,
                            "expected_excess": 0.031,
                            "z": {"m1": 1.5},
                            "available": {"m1": True},
                        },
                    },
                },
            },
            sort_keys=True,
        )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, "
            "allocation_snapshot_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (plan_id_1, 1, "2026-12-10", "pol-v1", 1, "snap-1", plan_payload_1, "2026-12-10 00:00:00"),
        )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, "
            "allocation_snapshot_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (plan_id_2, 1, "2026-12-10", "pol-v1", 1, "snap-2", plan_payload_2, "2026-12-10 01:00:00"),
        )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (?, ?)",
            (1, plan_id_2),
        )
        for row in (
            (1, 1, "2026-12-18", 850000.0, 150000.0, 1000000.0, 0.0, 0.0, "2026-12-18 14:00:00", 100.0, 0.01, 1.2, 22000.0, 1.5, 2.0, 0.12),
            (2, 1, "2026-12-19", 850000.0, 160000.0, 1010000.0, 10000.0, 1.0, "2026-12-19 14:00:00", 101.0, 0.01, 1.3, 22100.0, 1.6, 2.1, 0.14),
            (3, 1, "2026-12-20", 850000.0, 175000.0, 1025000.0, 25000.0, 2.5, "2026-12-20 14:00:00", 102.5, 0.005, 1.4, 22300.0, 1.7, 2.3, 0.16),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, "
                "created_at, benchmark_value, max_drawdown_to_date, sharpe_30d, twii_value, sortino_30d, calmar, cagr) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        # Paper orders including exact UTC->TW midnight boundary timestamps (15:59:59 vs 16:00:00!)
        for row in (
            (1, 1, "2330", "TSMC", "buy", 100, 1000.0, 142.0, 0.0, 100142.0, "auto_ml", "BUY", 0.8, json.dumps({"l4_plan_id": plan_id_1}), "2026-12-19 15:59:59"),
            (2, 1, "2317", "HonHai", "buy", 200, 180.0, 51.0, 0.0, 36051.0, "manual", "BUY", 0.7, json.dumps({"l4_plan_id": plan_id_2}), "2026-12-19 16:00:00"),
            (3, 1, "2330", "TSMC", "sell", 50, 1020.0, 72.0, 153.0, 50775.0, "manual", None, None, json.dumps({"entry_price": 1000.0}), "2026-12-20T02:30:00.9996Z"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, "
                "source, signal, confidence, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        # Sync PG sequence past seeded explicit IDs for autoincrement tables we'll INSERT into!
        with cls.pg_conn.cursor() as cur:
            for dom, tbl in (
                ("paper", "paper_orders"),
                ("paper", "paper_positions"),
                ("paper", "paper_daily_snapshots"),
                ("paper", "paper_execution_events"),
                ("paper", "paper_settlements"),
                ("ops", "weekly_audit_reports"),
            ):
                cur.execute(
                    f"SELECT setval(pg_get_serial_sequence('{dom}.{tbl}', 'id'), "
                    f"GREATEST(COALESCE((SELECT MAX(id) FROM {dom}.{tbl}), 0), 100), true)"
                )
        # Also bump SQLite sqlite_sequence to 100 so next AUTOINCREMENT id matches PG = 101!
        for dom, tbls in (
            ("paper", ("paper_orders", "paper_positions", "paper_daily_snapshots", "paper_execution_events", "paper_settlements")),
            ("ops", ("weekly_audit_reports",)),
        ):
            con = cls.sqlite_conns[dom]
            for tbl in tbls:
                con.execute("DELETE FROM sqlite_sequence WHERE name = ?", (tbl,))
                con.execute("INSERT INTO sqlite_sequence(name, seq) VALUES (?, 100)", (tbl,))
            con.commit()
        cls.pg_conn.commit()

        _seed_both(
            r_p,
            "paper",
            "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, "
            "initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (1, 1, "2330", "TSMC", 50, 1001.42, "2026-12-20 01:00:00", 1000.0, "2026-12-19", 950.0, 960.0, 1020.0, 2.0, 1050.0, 1100.0, 0, 100),
        )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, "
            "initial_stop, trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (2, 1, "2317", "HonHai", 200, 180.25, "2026-12-20 01:00:00", 180.0, "2026-12-20", 170.0, 172.0, 185.0, 2.0, 195.0, 210.0, 0, 200),
        )
        # Decision logs INCLUDING a NULL total_score row to prove NULLS LAST parity!
        for row in (
            (1, "2026-12-20", "2330", "buy", 20.0, 22.0, 24.0, 88.5, 0.3, 0.3, 0.4, "BUY", 0.82, "2026-12-20 01:00:00", '{"version":"score_v2"}'),
            (2, "2026-12-20", "2317", "buy", 15.0, 16.0, 18.0, None, 0.3, 0.3, 0.4, "BUY", 0.61, "2026-12-20 01:05:00", None),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO decision_logs (id, date, symbol, action, chip_score, tech_score, ml_score, total_score, "
                "chip_pct, tech_pct, ml_pct, ml_signal, ml_confidence, created_at, score_components) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO paper_rotation_outcomes_v1 (account_id, order_id, as_of_date, status, payload_json) VALUES (?, ?, ?, ?, ?)",
            (1, 1, "2026-12-19", "immature", '{"step":1}'),
        )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO paper_rotation_outcomes_v1 (account_id, order_id, as_of_date, status, payload_json) VALUES (?, ?, ?, ?, ?)",
            (1, 1, "2026-12-20", "mature", '{"step":2}'),
        )
        for row in (
            (10, 1, "2026-01-01", "2330", "buy", "paper_order", "filled", "r1", '{"k":"v1"}', 1, None, "manual", "2026-01-01 01:00:00"),
            (11, 1, "2026-01-01", "2317", "buy", "paper_order", "skipped", "r2", '{"k":"v2"}', 2, None, "manual", "2026-01-01 02:00:00"),
            (12, 1, "2026-01-05", "2330", "sell", "paper_order", "keep_anchor", "r3", '{"k":"v3"}', 3, None, "manual", "2026-01-05 03:00:00"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, "
                "detail_json, order_id, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            (1, "cand_1", "ml_model", "paper_active_challenger", "paper_challenger_postmarket_report", "v2", "2026-12-19 00:00:00", "2026-12-20 00:00:00", '{"p":1}', "ok"),
            (2, "cand_2", "ml_model", "shadow", "paper_challenger_postmarket_report", "v2", "2026-12-19 00:00:00", "2026-12-20 00:00:00", '{"p":2}', "ok2"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_challenger_candidates (id, candidate_id, candidate_type, current_state, source, "
                "feature_set_version, first_seen_at, updated_at, promotion_packet_json, notes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            (1, "2026-12-20", "cand_1", 10, 0.7, 0.65, 1.2, 0.03, 0.25, 0.6, 1, 12.5, '{"m":1}', "2026-12-20 09:00:00"),
            (2, "2026-12-20", "cand_2", 8, 0.6, 0.55, 0.8, 0.04, 0.30, 0.5, 0, 5.0, '{"m":2}', "2026-12-20 09:00:00"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_challenger_daily_metrics (id, trade_date, candidate_id, paper_decision_count, precision_at_k, "
                "hit_rate, avg_return_pct, max_drawdown_pct, turnover_ratio, topk_overlap, regime_split_passed, "
                "runtime_speedup_pct, metrics_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            (1, "cand_1", "shadow", "paper_active_challenger", "promote", "[]", '{"ev":1}', "none", "2026-12-20 09:00:00"),
            (2, "cand_2", "shadow", "shadow", "hold", '["ic"]', '{"ev":2}', "none", "2026-12-20 09:05:00"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO promotion_audit_events (id, candidate_id, from_state, to_state, decision, failed_gates_json, "
                "packet_json, real_trading_effect, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        _seed_both(
            r_p,
            "paper",
            "INSERT INTO allocation_context_manifests_v1 (snapshot_id, signal_date, source_run_id, snapshot_kind, "
            "manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("snap-existing-1", "2026-12-17", "run-0", "allocation_context", sha_a, "gs://cold/e1.json", 1024, 1, 1, "2026-12-17 14:00:00", "2026-12-17 14:00:00"),
        )
        cls.pg_conn.commit()
        for con in cls.sqlite_conns.values():
            con.commit()

    def test_01_python_weekly_audit_graph(self) -> None:
        r_p = self.runners["paper"]
        r_ops = self.runners["ops"]
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:464a556d079e63e3", params=("2026-12-18",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:2ee6f91fefce0db5", params=("2026-12-19",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:7f215681a56ef40a", params=("2026-12-19",), ordered=False)
        # Write: fresh insert (full-row including id & created_at)
        _run_catalog_case(
            self,
            r_ops,
            self.executed_keys,
            "ops:write:33f48e48acd556b8",
            case_suffix=":insert",
            params=("2026-12-20", "Week 51 report", '{"r":1}', '{"d":2}', '{"m":8}', '{"pbo":0.12}'),
            verify_table="weekly_audit_reports",
            verify_order_by="report_date ASC",
            clock_columns=("created_at",),
        )
        # Write: conflict update on same report_date (SQLite REPLACE bumps id, PG DO UPDATE keeps id; verify ALL non-id columns!)
        _run_catalog_case(
            self,
            r_ops,
            self.executed_keys,
            "ops:write:33f48e48acd556b8",
            case_suffix=":conflict_update",
            params=("2026-12-20", "Week 51 report revised", '{"r":2}', '{"d":5}', '{"m":7}', '{"pbo":0.09}'),
            verify_table="weekly_audit_reports",
            verify_order_by="report_date ASC",
            verify_exclude_cols=("id",),
            clock_columns=("created_at",),
        )
        # Clean up conflict-replaced row so subsequent SELECT * tests see identical autoincrement ids on SQLite & PG.
        self.sqlite_conns["ops"].execute("DELETE FROM weekly_audit_reports WHERE report_date = '2026-12-20'")
        self.sqlite_conns["ops"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM ops.weekly_audit_reports WHERE report_date = '2026-12-20'")
        self.pg_conn.commit()

    def test_02_python_backfill_mc_obsidian_pbo_portfolio_ml(self) -> None:
        r_p = self.runners["paper"]
        r_lrn = self.runners["learning"]
        r_core = self.runners["core"]
        r_mkt = self.runners["market"]
        r_ops = self.runners["ops"]
        sha_c = "c" * 64

        # backfill_paper_allocation_manifests.py
        _run_catalog_case(
            self,
            r_lrn,
            self.executed_keys,
            "learning:read:56505a14dddb63c9",
            params=("2026-12-01", "2026-12-31"),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:fb3decd572edee62",
            case_suffix=":insert_new",
            params=("snap-new-2", "2026-12-18", "run-2", "allocation_context", sha_c, "gs://cold/n2.json", 3072, 3, 1, "2026-12-18 15:00:00"),
            verify_table="allocation_context_manifests_v1",
            verify_order_by="snapshot_id ASC",
            clock_columns=("created_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:fb3decd572edee62",
            case_suffix=":conflict_do_nothing",
            params=("snap-new-2", "2026-12-19", "run-99", "allocation_context", "d" * 64, "gs://cold/other.json", 9999, 9, 0, "2026-12-19 15:00:00"),
            verify_table="allocation_context_manifests_v1",
            verify_order_by="snapshot_id ASC",
            clock_columns=("created_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:read:b192034c2cee9b5a",
            params=("snap-existing-1", "snap-new-2"),
            ordered=False,
        )

        # monte_carlo_service.py (both NULL and non-NULL expected_run_date!)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:455d8d0965b78b5e", case_suffix=":null_date", params=(None, None))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:455d8d0965b78b5e", case_suffix=":bound_date", params=("2026-12-19", "2026-12-19"))

        # obsidian_writer.py (including UTC->TW midnight boundary!)
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:7a0b5bae7ea0c97a")
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:cdf4bd607deb6ed9", params=("2026-12-20",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:0f0f52e8ad963db3", params=("2026-12-20",))
        # Order #1 is 2026-12-19 15:59:59 UTC (TW 2026-12-19); Order #2 is 2026-12-19 16:00:00 UTC (TW 2026-12-20)!
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:07d031fbe8ffa2a5", case_suffix=":tw_2026_12_19", params=("2026-12-19",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:07d031fbe8ffa2a5", case_suffix=":tw_2026_12_20", params=("2026-12-20",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:635c11422200c155")
        # decision_logs with NULL total_score -> NULLS LAST!
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:3405a03681f68f72", params=("2026-12-20",))
        _run_catalog_case(self, r_ops, self.executed_keys, "ops:read:e951984a4e018807")
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:3d37ecaca498d799", params=("2026-12-19", "2026-12-20"))

        # pbo_service.py (both NULL and non-NULL expected_run_date!)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:11219a3871f0467d", case_suffix=":null_date", params=(None, None))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:11219a3871f0467d", case_suffix=":bound_date", params=("2026-12-19", "2026-12-19"))

        # portfolio_ml_shadow_inputs.py
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:58c697ecb4be6a86", params=("2026-12-20", "2026-12-20", "-365 days"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:e8721b2a73df1ce7", params=(1,), ordered=False)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:d1ff2375c4ecb607", params=(1,))
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:19b39321a1d94890", params=("2330", "2317"), ordered=False)
        _run_catalog_case(self, r_mkt, self.executed_keys, "market:read:cb7820b86b6f3b7b", params=(101, 102, "2026-12-20"), ordered=False)

    def test_04_ts_drawdown_ev_postverify_confidence(self) -> None:
        r_p = self.runners["paper"]
        r_core = self.runners["core"]
        r_lrn = self.runners["learning"]
        r_ops = self.runners["ops"]
        plan_id_1 = "1" * 64
        plan_id_2 = "2" * 64

        # paperDrawdownCheck.ts (7)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:c797baee386c8698", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:9305da35cf948609", params=(1, 10))
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:read:0f42862ae7adffdd",
            params=(json.dumps([[plan_id_1, "2330"], [plan_id_2, "2330"]]), 1),
            json_columns=("target",),
            ordered=False,
        )
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:57accf186a878800", params=(plan_id_1, 1), ordered=False)
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:67d6644b0a87239e", params=(json.dumps(["2330", "2317"]),), ordered=False)
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:18ef704646722dd6", params=("2026-12-10", json.dumps([101, 102])), ordered=False)
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:2732a0fcefb6c527", params=("2026-12-10",), ordered=False)

        # pipelineEvCalibration.ts (6)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:f3597578aaf6a63e", params=("2026-12-01", "2026-12-20"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:8f926fe95a8cb0cb", params=(json.dumps([plan_id_1, plan_id_2]), "r33_"), ordered=False)
        _run_catalog_case(self, r_ops, self.executed_keys, "ops:read:a6ead43b1dfdb9e1", params=(json.dumps(["2026-12-10"]),), ordered=False)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:d66344d38b8414dd", params=(json.dumps([plan_id_1, plan_id_2]), "r33_"), ordered=False)
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:d320b1c1527fe084", params=(json.dumps(["2330", "2317"]),), ordered=False)
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:6e98d5f601dee7ec", params=("2026-12-10", json.dumps([101, 102])), ordered=False)

        # postVerifyOwnerEvidence.ts (3 inventory keys -> 5 concrete entries)
        _run_catalog_case(self, r_p, self.executed_keys, f"{POST_VERIFY_PAPER_ROWS_KEY}:paper_challenger_candidates", params=("cand_1", "cand_2"))
        _run_catalog_case(self, r_p, self.executed_keys, f"{POST_VERIFY_PAPER_ROWS_KEY}:paper_challenger_daily_metrics", params=("2026-12-20", "cand_1", "cand_2"))
        _run_catalog_case(self, r_p, self.executed_keys, f"{POST_VERIFY_PAPER_ROWS_KEY}:promotion_audit_events", params=(1, 2))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:bfaf049b92f59d24", params=("cand_1", "cand_2"))
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:5f8195275e9fc664", params=("2026-12-01", "2026-12-02"))

        # recommendationConfidence.ts (4)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:216bd4c42a334479", params=("2026-12-10",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:ea4013a85111d2a8", params=(plan_id_1,))
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:read:7e0a158240fe0d34",
            params=(plan_id_1,),
            json_columns=("z", "available"),
            ordered=False,
        )
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:7d0fe2fe9f2aa4bc")

    def test_05_ts_retention_exact_rows(self) -> None:
        r_p = self.runners["paper"]
        # 1. Bounded select (two-stage & standard & archiveScan)
        _run_catalog_case(self, r_p, self.executed_keys, "multi_domain:read:ee2228931b5d584c", params=("2026-01-10", 50, 1048576))
        _run_catalog_case(self, r_p, self.executed_keys, "multi_domain:read:72219b82333d7394", params=("2026-01-10", 50, 1048576))
        _run_catalog_case(self, r_p, self.executed_keys, f"{RETENTION_SELECT_STD_KEY}:archive_scan", params=("2026-01-10", 50, 1048576))

        # 2. Backlog probes (two-stage, standard, archiveScan with anchor + NULL-anchor!)
        _run_catalog_case(self, r_p, self.executed_keys, "multi_domain:read:77c0d8996c54cf83", params=("2026-01-10", json.dumps([10])))
        _run_catalog_case(self, r_p, self.executed_keys, "multi_domain:read:7e660e637a6eaf9a", params=("2026-01-10", "2026-01-01", "2026-01-01", 10))
        _run_catalog_case(self, r_p, self.executed_keys, f"{RETENTION_BACKLOG_STD_KEY}:archive_scan", params=("2026-01-10",))

        # 3. Exact CAS delete: first test CAS-blocked (1 drifted field -> 0 deleted, table untouched!)
        drifted_batch = [
            {
                "__cursor_key": 10,
                "__archive_date": "2026-01-01",
                "id": 10,
                "account_id": 1,
                "trade_date": "2026-01-01",
                "symbol": "2330",
                "side": "buy",
                "event_type": "paper_order",
                "status": "DRIFTED",
                "reason": "r1",
                "detail_json": '{"k":"v1"}',
                "order_id": 1,
                "pending_run_id": None,
                "source": "manual",
                "created_at": "2026-01-01 01:00:00",
            }
        ]
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "multi_domain:write:37ecd834b9e17495",
            case_suffix=":cas_blocked",
            params=(json.dumps(drifted_batch), "2026-01-10"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            allow_empty=True,
            check_rowcount=False,
        )

        # 4. Exact CAS delete: exact matching batch -> row 10 deleted cleanly!
        exact_batch = [dict(drifted_batch[0], status="filled")]
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "multi_domain:write:37ecd834b9e17495",
            case_suffix=":cas_deleted",
            params=(json.dumps(exact_batch), "2026-01-10"),
            verify_table="paper_execution_events",
            verify_order_by="id ASC",
            check_rowcount=False,
        )

        # 5. Edge case: delete keep_anchor row 12 so archiveScan dateBoundSql returns NULL -> BOTH engines return 0 rows!
        self.sqlite_conns["paper"].execute("DELETE FROM paper_execution_events WHERE id = 12")
        self.sqlite_conns["paper"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM paper.paper_execution_events WHERE id = 12")
        self.pg_conn.commit()
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            f"{RETENTION_BACKLOG_STD_KEY}:archive_scan",
            case_suffix=":null_bound",
            params=("2026-01-10",),
            allow_empty=True,
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            f"{RETENTION_SELECT_STD_KEY}:archive_scan",
            case_suffix=":null_bound",
            params=("2026-01-10", 50, 1048576),
            allow_empty=True,
        )

    def test_06_ts_routes_paper_reads_and_writes(self) -> None:
        r_p = self.runners["paper"]
        r_mkt = self.runners["market"]
        r_core = self.runners["core"]
        r_lrn = self.runners["learning"]

        # Enrichment reads (8)
        _run_catalog_case(self, r_mkt, self.executed_keys, "market:read:4aafa5dbeefafc7c", params=("2026-12-20", "2330", "2317"), ordered=False)
        _run_catalog_case(self, r_mkt, self.executed_keys, "system_meta:read:41c89cace24e60a4")
        _run_catalog_case(self, r_mkt, self.executed_keys, "market:read:0a7e59528fb16306", params=("2026-12-20", "2330", "2317"))
        _run_catalog_case(self, r_mkt, self.executed_keys, "market:read:f7968e690e6e1ea4", params=("2026-12-20", "2330", "2317"), ordered=False)
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:97673575076821fb", params=("2026-12-20", "2330", "2317"), ordered=False)
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:7d0e8bfb7c2676d7", params=("2026-12-20", 101, "2026-12-20", 102))
        _run_catalog_case(self, r_lrn, self.executed_keys, "learning:read:f7af4f3c2aa40550", params=("2026-12-20", 101, "2026-12-20", 102))
        _run_catalog_case(self, r_core, self.executed_keys, "core:read:d573e372eebefa2d", params=("2026-12-21",))

        # Paper route GET & POST reads (21)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:62c1e9dc0a348237", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:6d3a8c08e7fc9d90", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:56d811f3c5a0e567", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:33eccb19a372ced4", params=(1, "2330", "2317"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:b385f4f9988b01ba", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:287ad63bebfdf8db", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:c19136a469b5057c", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:d67770917207bf15", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:a7e254ab5e7fcb88", params=(1, 50, 0))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:b61851ba9aec3395", params=(1, "sell"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:01acabbee0c5dd57", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:93635e2b2e8619f5", params=(1, 100))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:a467e7e40d8e8348", params=(1,), ordered=False)
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:34803797d6d26c54", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:93154b7bb53a5eb4", params=(1,))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:c397103e8845dfe4", params=(1, "2026-12-19"), aggregate_float_columns=("total",))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:c37290524df488e9", params=(1, "2330"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:9586785820616ecd", params=(1, "2330"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:a88c74a119e3cab4", params=(1, "2330"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:7e3c6be5cd2cee17", params=(1, "2330"))
        _run_catalog_case(self, r_p, self.executed_keys, "paper:read:0dcb5fac0599e0f8", params=(1, "2026-12-20"))

        # Paper route POST /buy writes (3) — distinct values across all numeric columns!
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:99a532256f5b0ec6",
            params=(1, "2454", "MediaTek", 300, 1250.5, 534.0, 375684.0, "manual", "BUY", 0.77, '{"memo":"b1"}'),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        # paper_positions upsert: insert new symbol 2454, then conflict-update same symbol 2454!
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:0fdc896fb33b4389",
            case_suffix=":insert_new",
            params=(1, "2454", "MediaTek", 300, 1252.28, 1250.5, "2026-12-20", 1180.0, 1190.0, 1255.0, 2.1, 1320.0, 1400.0, 300),
            verify_table="paper_positions",
            verify_order_by="symbol ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:0fdc896fb33b4389",
            case_suffix=":conflict_update",
            params=(1, "2454", "MediaTek Inc", 500, 1260.75, 1270.0, "2026-12-21", 1100.0, 1110.0, 1275.0, 2.5, 1350.0, 1450.0, 200),
            verify_table="paper_positions",
            verify_order_by="symbol ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:5d0203546af33254",
            params=(1, 101, "2454", 375684.0, "2026-12-20", "2026-12-24"),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )

        # Paper route POST /sell writes (4)
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:f23e2bebcf0f6087",
            params=(1, "2454", "MediaTek Inc", 200, 1290.0, 367.0, 774.0, 256859.0, "manual", "SELL", 0.66, '{"memo":"s1"}'),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:bd9a3b6f8055efdd",
            params=(300, 1, "2454"),
            verify_table="paper_positions",
            verify_order_by="symbol ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:fe65b7defe29d325",
            params=(1, "2454"),
            verify_table="paper_positions",
            verify_order_by="symbol ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:97ebbbc7f9d5c15c",
            params=(1, 102, "2454", 256859.0, "2026-12-20", "2026-12-24"),
            verify_table="paper_settlements",
            verify_order_by="id ASC",
            clock_columns=("created_at",),
        )

        # Paper route POST /reset writes (4)
        # First clear child FK table `paper_rotation_outcomes_v1` (which references `paper_orders(id)`)
        # before deleting `paper_orders` so FK constraint behaves identically on SQLite & PG.
        self.sqlite_conns["paper"].execute("DELETE FROM paper_rotation_outcomes_v1")
        self.sqlite_conns["paper"].commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM paper.paper_rotation_outcomes_v1")
        self.pg_conn.commit()

        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:487700935965d598",
            params=(1,),
            verify_table="paper_accounts",
            verify_order_by="id ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:8e4e736adfcb6701",
            params=(1,),
            verify_table="paper_positions",
            verify_order_by="id ASC",
            allow_empty=True,
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:64283345b45d9d99",
            params=(1,),
            verify_table="paper_orders",
            verify_order_by="id ASC",
            allow_empty=True,
        )
        _run_catalog_case(
            self,
            r_p,
            self.executed_keys,
            "paper:write:d9e5b47583b37986",
            params=(1,),
            verify_table="paper_daily_snapshots",
            verify_order_by="id ASC",
            allow_empty=True,
        )

    def test_07_f3_retention_48_sources_prepare_and_9_protected_tables_parity(self) -> None:
        """CR r2 F3: Load ALL 48 real production sources from `retentionR2PolicyConfig`, PREPARE
        every generated PG statement (144 statements + 48 rowLockSqls -> 0 failures!), verify
        fail-closed errors on missing PG subquery predicates, and verify 1-to-1 D1 vs PG selected
        row parity across ALL 9 protected retention tables!
        """
        from datetime import date, timedelta

        bundle = load_b2_retention_runtime_bundle(REPO_ROOT)
        sources = bundle["all48RetentionSources"]
        protected9 = bundle["protected9Tables"]
        fail_closed = bundle["failClosedErrors"]

        self.assertEqual(len(sources), 48, f"Expected 48 real non-legacy retention sources, got {len(sources)}")
        self.assertEqual(
            fail_closed,
            {
                "delete": "retention_pg_condition_required",
                "probe": "retention_pg_condition_required",
                "select": "retention_pg_condition_required",
            },
        )

        # 1. PREPARE ALL 144 statements (48 x delete/probe/select) + 48 rowLockSqls = 192 statements -> 0 failures!
        prepared_count = 0
        with self.pg_conn.cursor() as cur:
            for idx, src in enumerate(sources):
                for kind in ("deleteSql", "probeSql", "selectSql", "rowLockSql"):
                    plan_name = f"p4b2_ret_{idx}_{kind.lower()}"
                    sql_stmt = src[kind]
                    try:
                        cur.execute(f"PREPARE {plan_name} AS {sql_stmt}")
                        cur.execute(f"DEALLOCATE {plan_name}")
                        prepared_count += 1
                    except Exception as exc:
                        self.pg_conn.rollback()
                        self.fail(
                            f"PREPARE failed on source #{idx} ({src['sourceDomain']}.{src['tableName']} "
                            f"dataset={src['datasetId']} kind={kind}): {exc}\nSQL:\n{sql_stmt}"
                        )
        self.pg_conn.commit()
        self.assertEqual(prepared_count, 48 * 4)

        # 2. Seed real data and verify 1-to-1 D1 vs PG selected rows for ALL 9 protected tables!
        cutoff = "2026-06-01"

        def _assert_select_and_probe_parity(
            table_name: str,
            domain: str,
            expected_min_rows: int,
            *,
            check_scan_select: bool = False,
        ) -> None:
            entry = protected9[table_name]
            runner = self.runners[domain]
            expected_cols = ["__cursor_key", "__archive_date", *entry["columns"]]

            def _assert_projected_select_match(d1_sql: str, pg_sql: str, tag: str) -> int:
                sq_cols, sq_rows, _ = runner._run_sqlite(d1_sql, (cutoff, 50, 1048576))
                pg_cols, pg_rows, _ = runner._run_pg(pg_sql, (cutoff, 50, 1048576))
                self.assertEqual(pg_cols, expected_cols, f"{table_name}:{tag} PG columns mismatch")
                sq_idx = [sq_cols.index(c) for c in expected_cols]
                sq_proj = [tuple(r[i] for i in sq_idx) for r in sq_rows]
                pg_proj = [tuple(r) for r in pg_rows]
                self.assertGreaterEqual(len(sq_proj), expected_min_rows, f"{table_name}:{tag} expected >={expected_min_rows} rows")
                self.assertEqual(sq_proj, pg_proj, f"9-table {tag} parity FAILED on {domain}.{table_name}")
                return len(sq_proj)

            sel_count = _assert_projected_select_match(entry["selectD1"], entry["selectPg"], "select")

            # Backlog probe
            c_probe = ParityCase(
                case_id=f"f3_protected9:{table_name}:probe",
                domain=domain,
                direction="read",
                d1_sql=entry["probeD1"],
                pg_sql=entry["probePg"],
                params=(cutoff,),
                ordered=True,
                redact_values=(domain == "paper"),
            )
            rep_probe = runner.run_case(c_probe)
            self.assertTrue(rep_probe.ok, f"9-table probe parity FAILED for {table_name}: {rep_probe.to_dict()}")
            self.assertEqual(rep_probe.pg_row_count, 1)

            if check_scan_select and "scanSelectD1" in entry:
                scan_count = _assert_projected_select_match(entry["scanSelectD1"], entry["scanSelectPg"], "scan_select")
                self.assertEqual(scan_count, sel_count)

        # (a) 4 Market anchor tables: 502 dates for hot symbol (2 eligible, 500 protected) + 5 dates for delisted symbol (0 eligible)
        base_d = date(2024, 1, 1)
        dates_502 = [(base_d + timedelta(days=i)).isoformat() for i in range(502)]

        # Clear market anchor tables cleanly before seeding deterministic 502+5 sets
        for tbl in ("stock_prices", "technical_indicators", "chip_data", "margin_data", "canonical_fundamental_features"):
            self.sqlite_conns["market"].execute(f"DELETE FROM {tbl}")
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DELETE FROM market.{tbl}")
        self.sqlite_conns["market"].commit()
        self.pg_conn.commit()

        # Bulk-insert 502+5 rows cleanly on both SQLite & PG for each of the 4 market tables
        sp_rows = [(i + 1, 101, d, 100.0 + i) for i, d in enumerate(dates_502)] + [
            (601 + i, 102, d, 50.0 + i) for i, d in enumerate(dates_502[:5])
        ]
        self.sqlite_conns["market"].executemany("INSERT INTO stock_prices (id, stock_id, date, close) VALUES (?, ?, ?, ?)", sp_rows)
        with self.pg_conn.cursor() as cur:
            cur.executemany("INSERT INTO market.stock_prices (id, stock_id, date, close) VALUES (%s, %s, %s, %s)", sp_rows)

        ti_rows = [(i + 1, 101, d, 55.0 + (i % 10)) for i, d in enumerate(dates_502)] + [
            (601 + i, 102, d, 45.0 + i) for i, d in enumerate(dates_502[:5])
        ]
        self.sqlite_conns["market"].executemany("INSERT INTO technical_indicators (id, stock_id, date, rsi14) VALUES (?, ?, ?, ?)", ti_rows)
        with self.pg_conn.cursor() as cur:
            cur.executemany("INSERT INTO market.technical_indicators (id, stock_id, date, rsi14) VALUES (%s, %s, %s, %s)", ti_rows)

        ch_rows = [(i + 1, "2330", d, 1000 + i) for i, d in enumerate(dates_502)] + [
            (601 + i, "2317", d, 200 + i) for i, d in enumerate(dates_502[:5])
        ]
        self.sqlite_conns["market"].executemany("INSERT INTO chip_data (id, symbol, date, foreign_net) VALUES (?, ?, ?, ?)", ch_rows)
        with self.pg_conn.cursor() as cur:
            cur.executemany("INSERT INTO market.chip_data (id, symbol, date, foreign_net) VALUES (%s, %s, %s, %s)", ch_rows)

        mg_rows = [(i + 1, 101, d, 5000 + i) for i, d in enumerate(dates_502)] + [
            (601 + i, 102, d, 300 + i) for i, d in enumerate(dates_502[:5])
        ]
        self.sqlite_conns["market"].executemany("INSERT INTO margin_data (id, stock_id, date, margin_balance) VALUES (?, ?, ?, ?)", mg_rows)
        with self.pg_conn.cursor() as cur:
            cur.executemany("INSERT INTO market.margin_data (id, stock_id, date, margin_balance) VALUES (%s, %s, %s, %s)", mg_rows)

        # (b) canonical_fundamental_features (legacy_rowid table!): 182 pre-cutoff rows -> 2 oldest eligible, 180 protected + 5 short-history rows + 1 post-cutoff row
        dates_182 = [(date(2025, 1, 1) + timedelta(days=i)).isoformat() for i in range(182)]
        ff_rows_sq = (
            [(101, f"P{i:03d}", d, "finlab", '{"v":1}', d, "2025-12-01 00:00:00") for i, d in enumerate(dates_182)]
            + [(102, f"P{i:03d}", d, "finlab", '{"v":1}', d, "2025-12-01 00:00:00") for i, d in enumerate(dates_182[:5])]
            + [(101, "P999", "2026-06-10", "finlab", '{"v":1}', "2026-06-10", "2026-06-10 00:00:00")]
        )
        self.sqlite_conns["market"].executemany(
            "INSERT INTO canonical_fundamental_features (stock_id, period, available_date, source, lineage_json, as_of_date, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ff_rows_sq,
        )
        sq_ff_rowids = self.sqlite_conns["market"].execute(
            "SELECT rowid, stock_id, period, available_date, source, lineage_json, as_of_date, created_at "
            "FROM canonical_fundamental_features ORDER BY rowid ASC"
        ).fetchall()
        with self.pg_conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO market.canonical_fundamental_features "
                "(legacy_rowid, stock_id, period, available_date, source, lineage_json, as_of_date, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                sq_ff_rowids,
            )
        self.sqlite_conns["market"].commit()
        self.pg_conn.commit()

        for tbl in ("stock_prices", "technical_indicators", "chip_data", "margin_data"):
            _assert_select_and_probe_parity(tbl, "market", expected_min_rows=2, check_scan_select=True)
        _assert_select_and_probe_parity("canonical_fundamental_features", "market", expected_min_rows=2)

        # (c) 3 Execution tables (legacy_rowid tables!): terminal vs unresolved intent/leg/event
        for tbl in ("broker_execution_events", "broker_execution_legs", "broker_execution_intents"):
            self.sqlite_conns["execution"].execute(f"DELETE FROM {tbl}")
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DELETE FROM execution.{tbl}")
        self.sqlite_conns["execution"].commit()
        self.pg_conn.commit()

        # Intents: int_done_empty (eligible!), int_done_with_leg (protected), int_active (protected)
        intent_rows = [
            ("int_done_empty", "idem-1", 1, "2026-01-10", "2330", "buy", "FILLED", "ph1", "paper", 100, 1000.0, "{}", "{}", "2026-01-10 09:00:00", "2026-01-10 09:05:00"),
            ("int_done_with_leg", "idem-2", 1, "2026-01-11", "2330", "buy", "FILLED", "ph2", "paper", 100, 1000.0, "{}", "{}", "2026-01-11 09:00:00", "2026-01-11 09:05:00"),
            ("int_active", "idem-3", 1, "2026-01-12", "2317", "buy", "ACKNOWLEDGED", "ph3", "paper", 100, 180.0, "{}", "{}", "2026-01-12 09:00:00", "2026-01-12 09:05:00"),
        ]
        self.sqlite_conns["execution"].executemany(
            "INSERT INTO broker_execution_intents "
            "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, "
            "requested_shares, limit_price, intent_json, packet_json, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            intent_rows,
        )
        for r in self.sqlite_conns["execution"].execute(
            "SELECT rowid, intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
            "approval_scope, requested_shares, limit_price, intent_json, packet_json, created_at, updated_at "
            "FROM broker_execution_intents ORDER BY rowid"
        ).fetchall():
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO execution.broker_execution_intents "
                    "(legacy_rowid, intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, "
                    "approval_scope, requested_shares, limit_price, intent_json, packet_json, created_at, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    r,
                )

        # Legs: leg_done_no_evt (eligible!), leg_done_with_evt (protected), leg_active (protected)
        leg_rows = [
            ("leg_done_no_evt", "int_done_with_leg", "lk-1", "ct-1", "board_lot", 1000, 1, "FILLED", 1, 1000, "2026-01-11 09:01:00", "2026-01-11 09:02:00"),
            ("leg_done_with_evt", "int_done_with_leg", "lk-2", "ct-2", "board_lot", 1000, 1, "FILLED", 1, 1000, "2026-01-11 09:02:00", "2026-01-11 09:03:00"),
            ("leg_active", "int_active", "lk-3", "ct-3", "board_lot", 1000, 1, "ACKNOWLEDGED", 1, 0, "2026-01-12 09:01:00", "2026-01-12 09:02:00"),
        ]
        self.sqlite_conns["execution"].executemany(
            "INSERT INTO broker_execution_legs "
            "(leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, status, "
            "submit_attempts, filled_shares, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            leg_rows,
        )
        for r in self.sqlite_conns["execution"].execute(
            "SELECT rowid, leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, "
            "status, submit_attempts, filled_shares, created_at, updated_at FROM broker_execution_legs ORDER BY rowid"
        ).fetchall():
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO execution.broker_execution_legs "
                    "(legacy_rowid, leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, "
                    "status, submit_attempts, filled_shares, created_at, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    r,
                )

        # Events: evt_done (eligible!), evt_orphan (eligible!), evt_active (protected!)
        evt_rows = [
            ("evt_done", "int_done_with_leg", "leg_done_with_evt", "DEAL_CALLBACK", "FILLED", "2026-01-11 09:03:00", "{}", "broker", "2026-01-11 09:03:01"),
            ("evt_orphan", None, None, "CONNECTION_STATE", "OK", "2026-01-11 09:04:00", "{}", "broker", "2026-01-11 09:04:01"),
            ("evt_active", "int_active", "leg_active", "SUBMIT_ACK", "ACKNOWLEDGED", "2026-01-12 09:03:00", "{}", "broker", "2026-01-12 09:03:01"),
        ]
        self.sqlite_conns["execution"].executemany(
            "INSERT INTO broker_execution_events "
            "(event_id, intent_id, leg_id, event_type, event_status, event_time, payload_json, source, received_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            evt_rows,
        )
        for r in self.sqlite_conns["execution"].execute(
            "SELECT rowid, event_id, intent_id, leg_id, event_type, event_status, event_time, payload_json, source, received_at "
            "FROM broker_execution_events ORDER BY rowid"
        ).fetchall():
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO execution.broker_execution_events "
                    "(legacy_rowid, event_id, intent_id, leg_id, event_type, event_status, event_time, payload_json, source, received_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    r,
                )
        self.sqlite_conns["execution"].commit()
        self.pg_conn.commit()

        _assert_select_and_probe_parity("broker_execution_events", "execution", expected_min_rows=2)
        _assert_select_and_probe_parity("broker_execution_legs", "execution", expected_min_rows=1)
        _assert_select_and_probe_parity("broker_execution_intents", "execution", expected_min_rows=1)

        # (d) paper.pending_buy_items (id table!): run_old (< cutoff -> eligible) vs run_hot (>= cutoff -> protected)
        r_p = self.runners["paper"]
        for tbl in ("pending_buy_items", "pending_buy_runs"):
            self.sqlite_conns["paper"].execute(f"DELETE FROM {tbl}")
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DELETE FROM paper.{tbl}")
        self.sqlite_conns["paper"].commit()
        self.pg_conn.commit()

        for row in (
            (1, "2026-01-15", "completed", "done", 1, "2026-01-15 08:00:00", "2026-01-15 08:00:00"),
            (2, "2026-06-15", "active", "done", 1, "2026-06-15 08:00:00", "2026-06-15 08:00:00"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO pending_buy_runs (id, trade_date, status, debate_status, candidate_count, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        for row in (
            (1, 1, "2330", "TSMC", "BUY", 0.8, 1000.0, "APPROVE", "done", "filled", 0.01, 0, "2026-01-15 08:05:00", "2026-01-15 08:05:00"),
            (2, 2, "2317", "HonHai", "BUY", 0.7, 180.0, "APPROVE", "done", "pending", 0.01, 0, "2026-01-15 08:06:00", "2026-01-15 08:06:00"),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO pending_buy_items "
                "(id, run_id, symbol, name, signal, confidence, ml_entry_price, debate_verdict, debate_status, "
                "execution_status, risk_pct, retry_count, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            )
        self.sqlite_conns["paper"].commit()
        self.pg_conn.commit()

        _assert_select_and_probe_parity("pending_buy_items", "paper", expected_min_rows=1)

        # Mark all 12 retention fragment inventory keys verified after live 9-table parity!
        self.executed_keys.update(FRAGMENT_INVENTORY_KEYS)

    def test_08_f4_same_second_tiebreaker_heap_update_and_mutation(self) -> None:
        """CR r2 F4: Seed same-second rows in `paper_orders` and `paper_execution_events`,
        UPDATE rows in PG so heap CTID order differs from `id`, force sequential scan
        (`enable_indexscan = off; enable_bitmapscan = off`), verify 1-to-1 ordered parity
        across all 6 F4 queries, and prove removing `, id DESC` / `, id ASC` turns RED!
        """
        r_p = self.runners["paper"]
        for tbl in ("paper_rotation_outcomes_v1", "paper_settlements", "paper_execution_events", "paper_orders"):
            self.sqlite_conns["paper"].execute(f"DELETE FROM {tbl}")
            with self.pg_conn.cursor() as cur:
                cur.execute(f"DELETE FROM paper.{tbl}")
        self.sqlite_conns["paper"].commit()
        self.pg_conn.commit()

        # Seed 5 same-second paper_orders (created_at = '2026-12-10 01:05:00' -> TW 2026-12-10 09:05:00)
        same_ts = "2026-12-10 01:05:00"
        for oid, sym, px, sh in (
            (301, "2330", 1001.0, 100),
            (302, "2317", 181.0, 200),
            (303, "2454", 1201.0, 300),
            (304, "2881", 88.0, 400),
            (305, "2308", 390.0, 500),
        ):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, "
                "source, signal, confidence, note, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (oid, 1, sym, f"Name-{sym}", "buy", sh, px, 10.0, 0.0, px * sh + 10.0, "manual", "BUY", 0.8, f"n-{oid}", same_ts),
            )

        # Seed 5 same-second paper_execution_events
        for eid, sym in ((401, "2330"), (402, "2317"), (403, "2454"), (404, "2881"), (405, "2308")):
            _seed_both(
                r_p,
                "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, "
                "detail_json, order_id, pending_run_id, source, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (eid, 1, "2026-12-10", sym, "buy", "paper_order", "filled", f"ev-{eid}", "{}", 301, None, "manual", same_ts),
            )
        self.sqlite_conns["paper"].commit()
        self.pg_conn.commit()

        # Scramble PG physical heap CTID order via non-HOT / out-of-order UPDATEs!
        with self.pg_conn.cursor() as cur:
            for oid in (304, 301, 305, 302):
                cur.execute("UPDATE paper.paper_orders SET note = note || '' WHERE id = %s", (oid,))
            for eid in (405, 402, 404, 401):
                cur.execute("UPDATE paper.paper_execution_events SET reason = reason || '' WHERE id = %s", (eid,))
        self.pg_conn.commit()

        f4_cases: list[tuple[str, tuple[Any, ...], str]] = [
            ("paper:read:11219a3871f0467d", (None, None), ", id DESC"),          # PG_PBO_PAPER_ORDERS_SQL
            ("paper:read:01acabbee0c5dd57", (1,), ", id DESC"),                  # PAPER_GET_JOURNAL_ORDERS_PG_SQL
            ("paper:read:2ee6f91fefce0db5", ("2026-12-01",), ", id DESC"),       # PG_WEEKLY_AUDIT_ORDERS_SQL
            ("paper:read:07d031fbe8ffa2a5", ("2026-12-10",), ", id DESC"),       # PG_OBSIDIAN_DAILY_ORDERS_SQL
            ("paper:read:3d37ecaca498d799", ("2026-12-10", "2026-12-10"), ", id DESC"),  # PG_OBSIDIAN_WEEKLY_TRADES_SQL
            ("paper:read:93635e2b2e8619f5", (1, 3), ", id ASC"),                 # PAPER_GET_EXECUTION_EVENTS_PG_SQL (LIMIT 3!)
        ]

        # Test both default plan AND forced sequential scan (enable_indexscan = off)
        for force_seqscan in (False, True):
            for stmt_key, params, tiebreaker in f4_cases:
                spec = CATALOG[stmt_key]
                self.assertIn(tiebreaker, spec.pg_sql)
                sq_cols, sq_rows, _ = r_p._run_sqlite(spec.d1_sql, params)
                with self.pg_conn.cursor() as cur:
                    if force_seqscan:
                        cur.execute("SET LOCAL enable_indexscan = off")
                        cur.execute("SET LOCAL enable_bitmapscan = off")
                    pg_sql_pct = re.sub(r"\$\d+", "%s", spec.pg_sql)
                    cur.execute(pg_sql_pct, params)
                    pg_rows = [tuple(row) for row in cur.fetchall()]
                self.pg_conn.commit()
                self.assertEqual(
                    len(sq_rows),
                    len(pg_rows),
                    f"F4 row count mismatch on {stmt_key} (seqscan={force_seqscan})",
                )
                self.assertEqual(
                    [tuple(r) for r in sq_rows],
                    pg_rows,
                    f"F4 same-second order parity FAILED on {stmt_key} (seqscan={force_seqscan})",
                )

                # Mutation proof: stripping the tie-breaker under scrambled heap + seqscan breaks parity (RED)!
                if force_seqscan:
                    mut_pg_sql = re.sub(r"\$\d+", "%s", spec.pg_sql.replace(tiebreaker, ""))
                    with self.pg_conn.cursor() as cur:
                        cur.execute("SET LOCAL enable_indexscan = off")
                        cur.execute("SET LOCAL enable_bitmapscan = off")
                        cur.execute(mut_pg_sql, params)
                        mut_rows = [tuple(row) for row in cur.fetchall()]
                    self.pg_conn.commit()
                    self.assertNotEqual(
                        [tuple(r) for r in sq_rows],
                        mut_rows,
                        f"Expected removing {tiebreaker!r} from {stmt_key} to break order parity on updated heap!",
                    )

    def test_09_verify_100_percent_coverage_and_write_sha_lockfile(self) -> None:
        self.assertEqual(
            self.executed_keys,
            COVERED_STATEMENT_KEYS,
            f"Missing={sorted(COVERED_STATEMENT_KEYS - self.executed_keys)} Extra={sorted(self.executed_keys - COVERED_STATEMENT_KEYS)}",
        )
        self.assertEqual(len(CATALOG), 103)
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
        write_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, pairs)
        errs = verify_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"SHA lockfile mismatch right after write: {errs}")


class TestP4PaperB2TwoConnConcurrencyLive(unittest.TestCase):
    """SPEC「同時寫入的規則」#1–#6: Real 2-connection PG 16.16 concurrency, both orderings,
    distinct-order / distinct-table concurrency, mid-flight rollback, lock_timeout, and
    real lock-removal mutation proofs turning tests RED!
    """

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()
        cls.lock_timeout_paper = LOCK_SQLS["paper_route_lock_timeout"]
        cls.lock_head_paper = LOCK_SQLS["paper_route_head_for_update"].replace("$1", "%s")
        cls.lock_timeout_ret = LOCK_SQLS["retention_lock_timeout"]
        cls.lock_advisory_ret = LOCK_SQLS["retention_advisory_lock"].replace("$1", "%s").replace("$2", "%s")
        cls.lock_row_ret_id = LOCK_SQLS["retention_row_lock_id"].replace("$1", "%s")
        cls.buy_order_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:write:99a532256f5b0ec6"].pg_sql)
        cls.today_buy_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:read:c397103e8845dfe4"].pg_sql)
        cls.pos_by_sym_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:read:a88c74a119e3cab4"].pg_sql)
        cls.sell_order_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:write:f23e2bebcf0f6087"].pg_sql)
        cls.sell_del_pos_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:write:fe65b7defe29d325"].pg_sql)
        cls.reset_acct_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:write:487700935965d598"].pg_sql)
        cls.reset_del_ord_pg = re.sub(r"\$\d+", "%s", CATALOG["paper:write:64283345b45d9d99"].pg_sql)
        cls.ret_del_pg = re.sub(r"\$\d+", "%s", CATALOG["multi_domain:write:37ecd834b9e17495"].pg_sql)

    def _reset_paper_race_state(self) -> None:
        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM paper.paper_rotation_outcomes_v1")
                cur.execute("DELETE FROM paper.paper_settlements")
                cur.execute("DELETE FROM paper.paper_execution_events")
                cur.execute("DELETE FROM paper.paper_orders")
                cur.execute("DELETE FROM paper.paper_positions")
                cur.execute("DELETE FROM paper.l4_portfolio_head_v1")
                cur.execute("DELETE FROM paper.l4_portfolio_plans_v1")
                cur.execute("DELETE FROM paper.paper_daily_snapshots")
                cur.execute("DELETE FROM paper.paper_accounts")
                cur.execute(
                    "INSERT INTO paper.paper_accounts (id, name, cash, initial_cash) VALUES (1, 'RaceAcct', 1000000.0, 1000000.0)"
                )
                plan_a = "a" * 64
                plan_b = "b" * 64
                for pid in (plan_a, plan_b):
                    cur.execute(
                        "INSERT INTO paper.l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json) "
                        "VALUES (%s, 1, '2026-12-20', 'pol', 1, 'snap', '{}')",
                        (pid,),
                    )
                cur.execute("INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, %s)", (plan_a,))
                cur.execute(
                    "INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost, entry_price, entry_date, original_shares) "
                    "VALUES (1, '2330', 'TSMC', 1000, 1000.0, 1000.0, '2026-12-19', 1000)"
                )
            conn.commit()

    def _run_two_buy_race(self, *, use_lock: bool, first_symbol: str, second_symbol: str) -> tuple[int, list[str]]:
        """Two distinct buy orders racing against maxDailyBuyOrders = 1 under READ COMMITTED."""
        self._reset_paper_race_state()
        entered_lock_or_read = threading.Event()
        release_first = threading.Event()
        outcomes: list[str] = []
        outcomes_lock = threading.Lock()

        def worker(sym: str, is_first: bool) -> None:
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    if not is_first:
                        assert entered_lock_or_read.wait(timeout=5.0)
                    if use_lock:
                        cur.execute(self.lock_timeout_paper)
                        cur.execute(self.lock_head_paper, (1,))
                    if is_first and use_lock:
                        entered_lock_or_read.set()
                        time.sleep(0.15)  # hold lock while second connection queues on FOR UPDATE
                    cur.execute(self.today_buy_pg, (1, "2026-12-20"))
                    _total, order_count = cur.fetchone()
                    if not use_lock:
                        if is_first:
                            entered_lock_or_read.set()
                            assert release_first.wait(timeout=5.0)
                        else:
                            release_first.set()
                    if int(order_count) < 1:
                        cur.execute(
                            self.buy_order_pg,
                            (1, sym, f"Name-{sym}", 100, 500.0, 71.0, 50071.0, "manual", "BUY", 0.8, "{}"),
                        )
                        status = f"inserted:{sym}"
                    else:
                        status = f"blocked:{sym}"
                    conn.commit()
                    with outcomes_lock:
                        outcomes.append(status)

        t1 = threading.Thread(target=worker, args=(first_symbol, True))
        t2 = threading.Thread(target=worker, args=(second_symbol, False))
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM paper.paper_orders WHERE account_id = 1 AND side = 'buy'")
                cnt = int(cur.fetchone()[0])
        return cnt, outcomes

    def test_paper_buy_vs_buy_both_orderings_and_mutation_proof(self) -> None:
        # Ordering 1 (2330 first, 2317 second — distinct symbols!)
        cnt1, out1 = self._run_two_buy_race(use_lock=True, first_symbol="2330", second_symbol="2317")
        self.assertEqual(cnt1, 1, f"Locked buy race must insert exactly 1 order: {out1}")
        self.assertEqual(out1, ["inserted:2330", "blocked:2317"])

        # Ordering 2 (2317 first, 2330 second — reversed ordering!)
        cnt2, out2 = self._run_two_buy_race(use_lock=True, first_symbol="2317", second_symbol="2330")
        self.assertEqual(cnt2, 1, f"Reversed locked buy race must insert exactly 1 order: {out2}")
        self.assertEqual(out2, ["inserted:2317", "blocked:2330"])

        # Mutation proof (SPEC #6): removing the FOR UPDATE lock causes double-insert (invariant FAILS RED!)
        cnt_mut, out_mut = self._run_two_buy_race(use_lock=False, first_symbol="2330", second_symbol="2317")
        self.assertEqual(cnt_mut, 2, f"Expected unlocked mutation to double-insert (proving lock necessity): {out_mut}")
        with self.assertRaises(AssertionError):
            self.assertEqual(cnt_mut, 1)

    def _run_two_sell_race(self, *, use_lock: bool, first_note: str, second_note: str) -> tuple[int, list[str]]:
        """Two distinct sell orders racing to sell the same 1000-share position."""
        self._reset_paper_race_state()
        entered = threading.Event()
        release_first = threading.Event()
        outcomes: list[str] = []
        lock = threading.Lock()

        def worker(note_tag: str, is_first: bool) -> None:
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    if not is_first:
                        assert entered.wait(timeout=5.0)
                    if use_lock:
                        cur.execute(self.lock_timeout_paper)
                        cur.execute(self.lock_head_paper, (1,))
                    if is_first and use_lock:
                        entered.set()
                        time.sleep(0.15)
                    cur.execute(self.pos_by_sym_pg, (1, "2330"))
                    row = cur.fetchone()
                    if not use_lock:
                        if is_first:
                            entered.set()
                            assert release_first.wait(timeout=5.0)
                        else:
                            release_first.set()
                    if row is not None:
                        cur.execute(self.sell_del_pos_pg, (1, "2330"))
                        cur.execute(
                            self.sell_order_pg,
                            (1, "2330", "TSMC", 1000, 1050.0, 1496.0, 3150.0, 1045354.0, "manual", "SELL", 0.7, note_tag),
                        )
                        status = f"sold:{note_tag}"
                    else:
                        status = f"rejected:{note_tag}"
                    conn.commit()
                    with lock:
                        outcomes.append(status)

        t1 = threading.Thread(target=worker, args=(first_note, True))
        t2 = threading.Thread(target=worker, args=(second_note, False))
        t1.start()
        t2.start()
        t1.join(timeout=10.0)
        t2.join(timeout=10.0)
        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM paper.paper_orders WHERE account_id = 1 AND side = 'sell'")
                cnt = int(cur.fetchone()[0])
        return cnt, outcomes

    def test_paper_sell_vs_sell_both_orderings_and_mutation_proof(self) -> None:
        cnt1, out1 = self._run_two_sell_race(use_lock=True, first_note="sell_A", second_note="sell_B")
        self.assertEqual(cnt1, 1, out1)
        self.assertEqual(out1, ["sold:sell_A", "rejected:sell_B"])

        cnt2, out2 = self._run_two_sell_race(use_lock=True, first_note="sell_B", second_note="sell_A")
        self.assertEqual(cnt2, 1, out2)
        self.assertEqual(out2, ["sold:sell_B", "rejected:sell_A"])

        # Mutation proof: removing lock allows double-sell!
        cnt_mut, out_mut = self._run_two_sell_race(use_lock=False, first_note="sell_A", second_note="sell_B")
        self.assertEqual(cnt_mut, 2, out_mut)
        with self.assertRaises(AssertionError):
            self.assertEqual(cnt_mut, 1)

    def test_paper_mid_flight_rollback_and_lock_timeout_and_reset_serialization(self) -> None:
        self._reset_paper_race_state()
        lock_held = threading.Event()
        second_started = threading.Event()
        order_log: list[str] = []

        # 1. Mid-flight rollback: T1 locks, inserts order, rolls back -> T2 unblocks, sees 0 orders, inserts cleanly!
        def t1_rollback() -> None:
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(self.lock_timeout_paper)
                    cur.execute(self.lock_head_paper, (1,))
                    cur.execute(
                        self.buy_order_pg,
                        (1, "2330", "TSMC", 100, 1000.0, 142.0, 100142.0, "manual", "BUY", 0.8, "{}"),
                    )
                    lock_held.set()
                    assert second_started.wait(timeout=5.0)
                    time.sleep(0.1)
                    conn.rollback()
                    order_log.append("t1_rolled_back")

        def t2_after_rollback() -> None:
            assert lock_held.wait(timeout=5.0)
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(self.lock_timeout_paper)
                    second_started.set()
                    cur.execute(self.lock_head_paper, (1,))
                    cur.execute(self.today_buy_pg, (1, "2026-12-20"))
                    _tot, cnt = cur.fetchone()
                    self.assertEqual(int(cnt), 0)
                    cur.execute(
                        self.buy_order_pg,
                        (1, "2317", "HonHai", 200, 180.0, 51.0, 36051.0, "manual", "BUY", 0.7, "{}"),
                    )
                    conn.commit()
                    order_log.append("t2_committed")

        a = threading.Thread(target=t1_rollback)
        b = threading.Thread(target=t2_after_rollback)
        a.start()
        b.start()
        a.join(timeout=10.0)
        b.join(timeout=10.0)
        self.assertEqual(order_log, ["t1_rolled_back", "t2_committed"])

        # 2. Verify live `SET LOCAL lock_timeout = '5s'` sets session timeout + SQLSTATE 55P03 check
        import psycopg  # type: ignore[import-not-found]

        with _connect_pg() as holder:
            with holder.cursor() as hcur:
                hcur.execute(self.lock_timeout_paper)
                hcur.execute("SHOW lock_timeout")
                self.assertEqual(hcur.fetchone()[0], "5s")
                hcur.execute(self.lock_head_paper, (1,))
                with _connect_pg() as waiter:
                    with waiter.cursor() as wcur:
                        wcur.execute("SET LOCAL lock_timeout = '150ms'")
                        with self.assertRaises(psycopg.errors.LockNotAvailable):
                            wcur.execute(self.lock_head_paper, (1,))
                        waiter.rollback()
            holder.rollback()

    def _seed_retention_race_rows(self) -> list[dict[str, Any]]:
        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM paper.paper_execution_events")
                cur.execute(
                    "INSERT INTO paper.paper_execution_events "
                    "(id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, order_id, pending_run_id, source, created_at) "
                    "VALUES (901, 1, '2026-01-01', '2330', 'buy', 'paper_order', 'filled', 'race', '{\"k\":1}', 1, NULL, 'manual', '2026-01-01 01:00:00')"
                )
            conn.commit()
        return [
            {
                "__cursor_key": 901,
                "__archive_date": "2026-01-01",
                "id": 901,
                "account_id": 1,
                "trade_date": "2026-01-01",
                "symbol": "2330",
                "side": "buy",
                "event_type": "paper_order",
                "status": "filled",
                "reason": "race",
                "detail_json": '{"k":1}',
                "order_id": 1,
                "pending_run_id": None,
                "source": "manual",
                "created_at": "2026-01-01 01:00:00",
            }
        ]

    def _run_retention_two_conn_race(self, *, use_lock: bool, order: tuple[str, str]) -> tuple[list[tuple[str, int]], float]:
        """Two concurrent connections executing `buildExactRetentionDeletePg` on the same `(domain, table)`."""
        batch = self._seed_retention_race_rows()
        batch_json = json.dumps(batch)
        t1_acquired = threading.Event()
        t2_finished_before_t1 = threading.Event()
        results: list[tuple[str, int]] = []
        res_lock = threading.Lock()
        t2_wait_ms = 0.0

        def worker(tag: str, is_first: bool) -> None:
            nonlocal t2_wait_ms
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    if not is_first:
                        assert t1_acquired.wait(timeout=5.0)
                    t0 = time.monotonic()
                    if use_lock:
                        cur.execute(self.lock_timeout_ret)
                        cur.execute(self.lock_advisory_ret, ("paper", "paper_execution_events"))
                    if is_first:
                        t1_acquired.set()
                        time.sleep(0.2)
                    else:
                        t2_wait_ms = (time.monotonic() - t0) * 1000.0
                    cur.execute(self.ret_del_pg, (batch_json, "2026-01-10"))
                    deleted = cur.fetchall()
                    conn.commit()
                    if not is_first and not t2_finished_before_t1.is_set():
                        t2_finished_before_t1.set()
                    with res_lock:
                        results.append((tag, len(deleted)))

        a = threading.Thread(target=worker, args=(order[0], True))
        b = threading.Thread(target=worker, args=(order[1], False))
        a.start()
        b.start()
        a.join(timeout=10.0)
        b.join(timeout=10.0)
        return results, t2_wait_ms

    def test_retention_advisory_lock_both_orderings_distinct_table_rollback_and_mutation(self) -> None:
        # Ordering 1 (drain_A first, drain_B second)
        res1, wait1 = self._run_retention_two_conn_race(use_lock=True, order=("drain_A", "drain_B"))
        self.assertEqual(res1, [("drain_A", 1), ("drain_B", 0)], res1)
        self.assertGreaterEqual(wait1, 150.0, f"drain_B must serialize behind advisory lock (waited {wait1:.1f}ms)")

        # Ordering 2 (drain_B first, drain_A second)
        res2, wait2 = self._run_retention_two_conn_race(use_lock=True, order=("drain_B", "drain_A"))
        self.assertEqual(res2, [("drain_B", 1), ("drain_A", 0)], res2)
        self.assertGreaterEqual(wait2, 150.0)

        # Mutation proof (SPEC #6): without advisory lock, drain_B does NOT serialize on advisory lock (wait < 100ms)
        # AND when drain_B races before drain_A commits, both execute DELETE concurrently (drain_B blocks only on row lock after already reading pre-commit snapshot!)
        _res_mut, wait_mut = self._run_retention_two_conn_race(use_lock=False, order=("drain_A", "drain_B"))
        with self.assertRaises(AssertionError):
            self.assertGreaterEqual(wait_mut, 150.0)

        # Distinct (domain, table) concurrency: lock on ('paper', 'paper_execution_events') does NOT block ('paper', 'pending_buy_runs')!
        with _connect_pg() as c1:
            with c1.cursor() as cur1:
                cur1.execute(self.lock_timeout_ret)
                cur1.execute(self.lock_advisory_ret, ("paper", "paper_execution_events"))
                with _connect_pg() as c2:
                    with c2.cursor() as cur2:
                        t0 = time.monotonic()
                        cur2.execute("SET LOCAL lock_timeout = '500ms'")
                        cur2.execute(self.lock_advisory_ret, ("paper", "pending_buy_runs"))
                        elapsed_ms = (time.monotonic() - t0) * 1000.0
                        self.assertLess(elapsed_ms, 200.0)
                    c2.commit()
            c1.rollback()

        # Mid-flight rollback: T1 locks, deletes row 901, rolls back -> T2 acquires lock and deletes row 901 cleanly!
        batch_json = json.dumps(self._seed_retention_race_rows())
        t1_ready = threading.Event()
        t2_deleted: list[int] = []

        def r1() -> None:
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(self.lock_timeout_ret)
                    cur.execute(self.lock_advisory_ret, ("paper", "paper_execution_events"))
                    cur.execute(self.ret_del_pg, (batch_json, "2026-01-10"))
                    t1_ready.set()
                    time.sleep(0.15)
                    conn.rollback()

        def r2() -> None:
            assert t1_ready.wait(timeout=5.0)
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(self.lock_timeout_ret)
                    cur.execute(self.lock_advisory_ret, ("paper", "paper_execution_events"))
                    cur.execute(self.ret_del_pg, (batch_json, "2026-01-10"))
                    t2_deleted.extend(int(r[0]) for r in cur.fetchall())
                    conn.commit()

        th1 = threading.Thread(target=r1)
        th2 = threading.Thread(target=r2)
        th1.start()
        th2.start()
        th1.join(timeout=10.0)
        th2.join(timeout=10.0)
        self.assertEqual(t2_deleted, [901])

    def _run_retention_f1_concurrent_non_retention_update(self, *, use_row_lock: bool) -> tuple[int, list[tuple[int, str]]]:
        """CR r2 F1 exact scenario: 2 archived rows (901, 902).
        Conn A updates row 901's `detail_json` (uncommitted, NOT holding retention advisory lock).
        Conn B acquires advisory lock -> (optionally) row-level `FOR UPDATE` (`rowLockSql`) -> DELETE.
        Conn A commits while Conn B is waiting on row 901.
        """
        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM paper.paper_execution_events")
                cur.execute(
                    "INSERT INTO paper.paper_execution_events "
                    "(id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, order_id, pending_run_id, source, created_at) "
                    "VALUES "
                    "(901, 1, '2026-01-01', '2330', 'buy', 'paper_order', 'filled', 'race', '{\"k\":1}', 1, NULL, 'manual', '2026-01-01 01:00:00'), "
                    "(902, 1, '2026-01-01', '2317', 'buy', 'paper_order', 'filled', 'race', '{\"k\":2}', 1, NULL, 'manual', '2026-01-01 01:01:00')"
                )
            conn.commit()

        batch = [
            {
                "__cursor_key": 901,
                "__archive_date": "2026-01-01",
                "id": 901,
                "account_id": 1,
                "trade_date": "2026-01-01",
                "symbol": "2330",
                "side": "buy",
                "event_type": "paper_order",
                "status": "filled",
                "reason": "race",
                "detail_json": '{"k":1}',
                "order_id": 1,
                "pending_run_id": None,
                "source": "manual",
                "created_at": "2026-01-01 01:00:00",
            },
            {
                "__cursor_key": 902,
                "__archive_date": "2026-01-01",
                "id": 902,
                "account_id": 1,
                "trade_date": "2026-01-01",
                "symbol": "2317",
                "side": "buy",
                "event_type": "paper_order",
                "status": "filled",
                "reason": "race",
                "detail_json": '{"k":2}',
                "order_id": 1,
                "pending_run_id": None,
                "source": "manual",
                "created_at": "2026-01-01 01:01:00",
            },
        ]
        batch_json = json.dumps(batch)
        new_detail = '{"updated":"by_non_retention_writer"}'

        conn_a_updated = threading.Event()
        conn_b_started = threading.Event()
        deleted_keys: list[int] = []

        def conn_a_writer() -> None:
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE paper.paper_execution_events SET detail_json = %s WHERE id = 901",
                        (new_detail,),
                    )
                    conn_a_updated.set()
                    assert conn_b_started.wait(timeout=5.0)
                    time.sleep(0.2)  # let Conn B block on row 901 (either in FOR UPDATE or inside DELETE)
                    conn.commit()

        def conn_b_retention() -> None:
            assert conn_a_updated.wait(timeout=5.0)
            with _connect_pg() as conn:
                with conn.cursor() as cur:
                    cur.execute(self.lock_timeout_ret)
                    cur.execute(self.lock_advisory_ret, ("paper", "paper_execution_events"))
                    conn_b_started.set()
                    if use_row_lock:
                        cur.execute(self.lock_row_ret_id, (batch_json,))
                        cur.fetchall()
                    cur.execute(self.ret_del_pg, (batch_json, "2026-01-10"))
                    deleted_keys.extend(int(r[0]) for r in cur.fetchall())
                    conn.commit()

        ta = threading.Thread(target=conn_a_writer)
        tb = threading.Thread(target=conn_b_retention)
        ta.start()
        tb.start()
        ta.join(timeout=10.0)
        tb.join(timeout=10.0)
        self.assertFalse(ta.is_alive())
        self.assertFalse(tb.is_alive())

        with _connect_pg() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT id, detail_json FROM paper.paper_execution_events ORDER BY id ASC")
                remaining = [(int(r[0]), str(r[1])) for r in cur.fetchall()]
        return len(deleted_keys), remaining

    def test_f1_retention_row_lock_for_update_prevents_data_loss_and_mutation(self) -> None:
        # With rowLockSql (SELECT ... ORDER BY id ASC FOR UPDATE): 0 rows deleted, BOTH rows intact with Conn A's new detail_json!
        del_cnt, remaining = self._run_retention_f1_concurrent_non_retention_update(use_row_lock=True)
        self.assertEqual(del_cnt, 0, f"F1 row-lock must abort delete when row 901 was updated: remaining={remaining}")
        self.assertEqual(
            remaining,
            [(901, '{"updated":"by_non_retention_writer"}'), (902, '{"k":2}')],
        )

        # Mutation proof (F1): removing `rowLockSql` (FOR UPDATE) causes PG READ COMMITTED EvalPlanQual
        # to delete BOTH rows (2 deleted, 0 remaining, destroying Conn A's new detail_json) -> RED!
        mut_del_cnt, mut_remaining = self._run_retention_f1_concurrent_non_retention_update(use_row_lock=False)
        self.assertEqual(mut_del_cnt, 2, f"Expected removing FOR UPDATE to delete 2 rows: {mut_remaining}")
        self.assertEqual(mut_remaining, [])
        with self.assertRaises(AssertionError):
            self.assertEqual(mut_del_cnt, 0)


if __name__ == "__main__":
    unittest.main()
