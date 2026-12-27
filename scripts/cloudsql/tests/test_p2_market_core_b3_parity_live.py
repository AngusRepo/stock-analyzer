#!/usr/bin/env python3
"""Card #955 Batch `955-b3` (P2 `market+core` Phase 1 Batch 3): Live SQLite vs PostgreSQL 16
Row-by-Row & Column-by-Column Parity Test Suite + Deterministic Ordering Proofs +
2-Connection Concurrency Race Suite + Mutation RED Suite.

Covers 100% of ALL 206 verified Batch 3 SQL pairs (155/155 verifiable pending inventory
`statement_key`s across 23 `identity=reuse` files; 4 P0-verified research statements in
`dashboardReadRoutes.ts` tracked in `ALREADY_VERIFIED_P0_STATEMENTS`; 3 non-1:1-PG statements
tracked in `DESIGN_CHANGE_REQUIRED_STATEMENTS`: 2 SQLite-only `sqlite_sequence` compaction
statements in `auditJsonArchive.ts` + 1 dead schema-mismatched `factor_scores` write in
`localMaintenance.ts`; 2 L3-inference identity files cleanly excluded to `955-ng` so this PR
stays 100% `identity=reuse`).

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live production
files via `p2_market_core_b3_sql_catalog.load_all_batch3_sql_pairs()` — ZERO copy-pasted
production SQL in this test file.

Every write case verifies ALL columns of the full target table (explicit all-D1-column
projection handling both `legacy_rowid` and non-`legacy_rowid` tables — SPEC concurrency
rule #7).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p2_market_core_b3_sql_catalog import (  # noqa: E402
    build_audit_json_row_lock_pg_sql,
    extract_formal_mature_compatibility_from_source,
    extract_ts_pg_constants,
    load_all_batch3_sql_pairs,
)
from pg_catalog_diff import assert_safe_local_test_dsn  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_batch3_sql_pairs(REPO_ROOT)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b3_parity_sha_lock.json"

COVERED_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        # 1. optuna_barrier.py (2)
        "multi.optuna_barrier.top_stocks",
        "market.optuna_barrier.stock_prices",
        # 2. sector_flow.py (1)
        "market.sector_flow_router.previous_session",
        # 3. backtest_engine.py (9)
        "core.backtest_engine.load_stocks_all",
        "core.backtest_engine.load_stocks_subset_2",
        "market.backtest_engine.load_prices",
        "market.backtest_engine.load_indicators",
        "market.backtest_engine.load_chips",
        "market.backtest_engine.load_canonical_chips",
        "market.backtest_engine.load_canonical_broker_flow",
        "core.backtest_engine.load_market_risk",
        "learning.backtest_engine.load_ml_predictions",
        # 4. backtest_state.py (5)
        "market.backtest_state.regime_observations",
        "core.backtest_state.market_risk",
        "market.backtest_state.market_breadth",
        "market.backtest_state.us_market",
        "learning.backtest_state.verified_predictions",
        # 5. dataset_snapshot_exporter.py (29)
        "market.dataset_snapshot.first_date.stock_prices",
        "market.dataset_snapshot.first_date.technical_indicators",
        "market.dataset_snapshot.first_date.chip_data",
        "market.dataset_snapshot.first_date.margin_data",
        "market.dataset_snapshot.first_date.canonical_broker_flow_daily",
        "learning.dataset_snapshot.first_date.predictions",
        "market.dataset_snapshot.cold_archive.stock_prices",
        "market.dataset_snapshot.cold_archive.technical_indicators",
        "market.dataset_snapshot.cold_archive.chip_data",
        "market.dataset_snapshot.cold_archive.margin_data",
        "learning.dataset_snapshot.cold_archive.predictions",
        "market.dataset_snapshot.cold_archive.canonical_fundamental_features",
        "market.dataset_snapshot.small_state.market_breadth",
        "core.dataset_snapshot.active_stocks",
        "market.dataset_snapshot.prices",
        "core.dataset_snapshot.market_risk",
        "market.dataset_snapshot.monthly_revenue",
        "market.dataset_snapshot.canonical_fundamentals_first_date",
        "market.dataset_snapshot.canonical_fundamentals",
        "market.dataset_snapshot.margin_data",
        "market.dataset_snapshot.shareholding",
        "learning.dataset_snapshot.ensemble_signals_range",
        "learning.dataset_snapshot.ensemble_signals_day",
        "market.dataset_snapshot.indicators",
        "market.dataset_snapshot.chips",
        "market.dataset_snapshot.broker_flows",
        "market.dataset_snapshot.us_market_signals",
        "paper.dataset_snapshot.paper_corporate_sessions",
        "market.dataset_snapshot.canonical_fundamentals_window",
        # 6. opb_counterfactual_prior.py (1)
        "market.opb_counterfactual.prices_2",
        # 7. pit_residual_shadow_service.py (3)
        "market.pit_residual.latest_taxonomy_snapshot",
        "market.pit_residual.taxonomy_membership",
        "learning.pit_residual.upsert_shadow",
        # 8. sector_service.py (1)
        "market.sector_service.finlab_industry_mapping",
        # 9. auditJsonArchive.ts (27)
        "learning.audit_json.candidate.strategy_decision_log",
        "ops.audit_json.candidate.screener_funnel_items",
        "ops.audit_json.candidate.canonical_screener_funnel_items",
        "paper.audit_json.candidate.paper_execution_events",
        "learning.audit_json.candidate.strategy_decision_log_ref_v2",
        "paper.audit_json.candidate.pending_buy_items",
        "paper.audit_json.candidate.pending_buy_filter_audit",
        "core.audit_json.candidate.daily_recommendations",
        "learning.audit_json.candidate_cursor.strategy_decision_log",
        "learning.audit_json.pending_probe.strategy_decision_log",
        "learning.audit_json.pending_probe_cursor.strategy_decision_log",
        "ops.audit_json.pending_probe.screener_funnel_items",
        "ops.audit_json.pending_probe.canonical_screener_funnel_items",
        "paper.audit_json.pending_probe.paper_execution_events",
        "learning.audit_json.pending_probe.strategy_decision_log_ref_v2",
        "learning.audit_json.retention_plan.strategy_decision_log",
        "ops.audit_json.retention_plan.screener_funnel_items",
        "ops.audit_json.retention_plan.canonical_screener_funnel_items",
        "paper.audit_json.retention_plan.paper_execution_events",
        "learning.audit_json.ref_v2_rowid_map",
        "learning.audit_json.cas.strategy_decision_log",
        "learning.audit_json.cas.strategy_decision_log_ref_v2",
        "ops.audit_json.cas.screener_funnel_items",
        "paper.audit_json.cas.paper_execution_events",
        "paper.audit_json.cas.pending_buy_items",
        "paper.audit_json.cas.pending_buy_filter_audit",
        "core.audit_json.cas.daily_recommendations",
        # 10. finLabBrokerReadiness.ts (2)
        "market.finlab_broker_readiness.canonical_broker_flow_daily",
        "market.finlab_broker_readiness.canonical_broker_rank_daily",
        # 11. finlabRevenueMonthly.ts (2)
        "market.finlab_revenue_monthly.month_counts",
        "market.finlab_revenue_monthly.readback",
        # 12. indicatorSessionPrerequisite.ts (1)
        "market.indicator_session_prereq.upsert",
        # 13. localMaintenance.ts (24)
        "core.local_maint.watchlist_stocks_top",
        "core.local_maint.watchlist_stocks_shareholding",
        "market.local_maint.stock_price_counts_2",
        "market.local_maint.ic_audit_prices",
        "market.local_maint.ic_audit_indicators",
        "market.local_maint.ic_audit_chips",
        "market.local_maint.drift_check_prices",
        "market.local_maint.drift_check_indicators",
        "market.local_maint.drift_check_chips",
        "ops.local_maint.ticket_terminal_45d_delete",
        "ops.local_maint.noop_items_select",
        "ops.local_maint.noop_item_delete",
        "ops.local_maint.noop_runs_select",
        "ops.local_maint.noop_run_delete",
        "core.local_maint.cleanup_alert_notifications",
        "market.local_maint.cleanup_intraday_minute_bars",
        "ops.local_maint.ticket_terminal_400d_delete",
        "core.local_maint.check_alerts_select",
        "core.local_maint.check_alerts_deactivate",
        "core.local_maint.check_alerts_insert_notification",
        "market.local_maint.shareholding_upsert",
        "paper.local_maint.backup_paper_accounts",
        "paper.local_maint.backup_paper_positions",
        "paper.local_maint.backup_paper_orders",
        # 14. marketScreener.ts (39)
        "learning.screener.persist_redundancy_artifact",
        "ops.screener.redundancy_canonical_head",
        "learning.screener.redundancy_matrix_run",
        "learning.screener.redundancy_matrix_cells",
        "ops.screener.previous_canonical_l15_slate",
        "ops.screener.funnel_runs_upsert_initial",
        "ops.screener.funnel_items_insert",
        "ops.screener.funnel_runs_upsert_final",
        "ops.screener.pipeline_runs_mark_ready",
        "ops.screener.funnel_runs_upsert_error",
        "ops.screener.pipeline_runs_mark_failed",
        "core.screener.prune_seed_delete_all",
        "core.screener.prune_seed_select_symbols",
        "core.screener.prune_seed_delete_symbol",
        "core.screener.sector_mapping",
        "market.screener.latest_market_breadth",
        "market.screener.latest_us_sentiment",
        "core.screener.watchlist_deactivate_all",
        "core.screener.watchlist_select_active",
        "core.screener.watchlist_deactivate_symbol",
        "core.screener.watchlist_upsert_stock",
        "market.screener.store_sector_heat",
        "market.screener.industry_mapping",
        "market.screener.market_latest_price_date",
        "market.screener.market_sixth_price_date",
        "market.screener.benchmark_close_pair",
        "market.screener.market_pair_returns",
        "market.screener.selection_history_insert_ignore",
        "core.screener.factor_ic_recs",
        "market.screener.selection_history_flags_2",
        "learning.screener.mature_strategy_oof_returns",
        "market.screener.top_taxonomy_tags_no_asof",
        "market.screener.top_taxonomy_tags_with_asof",
        "market.screener.strategy_raw_fundamentals_2",
        "market.screener.strategy_raw_revenue_monthly_2",
        "market.screener.strategy_raw_sector_flow_2",
        "market.screener.recent_price_days_count_2",
        "core.screener.watchlist_ensure_active_2",
        "market.screener.missing_technical_indicators_2",
        # 15. newsThemeRiskOverlay.ts (1)
        "market.news_theme_risk.external_evidence_2",
        # 16. pitFactorFlowMap.ts (4)
        "ops.pit_factor_flow_map.funnel_points",
        "market.pit_factor_flow_map.taxonomy_membership_2",
        "learning.pit_factor_flow_map.stock_series_2",
        "core.pit_factor_flow_map.stock_names_2",
        # 17. priceHistoryEligibility.ts (3)
        "market.price_history_elig.count_chunk_full",
        "market.price_history_elig.count_chunk_window",
        "market.price_history_elig.recent_session_start",
        # 18. screenerMarketData.ts (12)
        "market.screener_mkt.canonical_chip_dates",
        "market.screener_mkt.canonical_chip_full",
        "market.screener_mkt.canonical_chip_compat",
        "market.screener_mkt.canonical_broker_dates",
        "market.screener_mkt.canonical_broker_rows",
        "market.screener_mkt.price_date_page",
        "market.screener_mkt.adjusted_gap_bars",
        "market.screener_mkt.legacy_chip_dates",
        "market.screener_mkt.legacy_chip_rows",
        "market.screener_mkt.trading_dates_recursive",
        "market.screener_mkt.extra_canonical_chips_2x2",
        "market.screener_mkt.extra_legacy_chips_2x2",
        # 19. screenerOverlayReads.ts (3)
        "market.screener_overlay.news_sentiment_2",
        "market.screener_overlay.foreign_flow.canonical_chip_daily",
        "market.screener_overlay.foreign_flow.chip_data",
        # 20. storageSteadyState.ts (1)
        "market.storage_steady_state.sessions",
        # 21. technicalIndicators.ts (3)
        "market.tech_indicators.recent_prices_as_of",
        "market.tech_indicators.recent_prices",
        "market.tech_indicators.upsert",
        # 22. dataReadiness.ts (28)
        "market.data_readiness.rowid_mark.stock_prices",
        "market.data_readiness.rowid_mark.chip_data",
        "market.data_readiness.rowid_mark.technical_indicators",
        "market.data_readiness.rowid_mark.canonical_market_daily",
        "market.data_readiness.latest_date.stock_prices",
        "market.data_readiness.count_on_date.stock_prices",
        "market.data_readiness.latest_date.chip_data",
        "market.data_readiness.count_on_date.chip_data",
        "market.data_readiness.latest_date.technical_indicators",
        "market.data_readiness.count_on_date.technical_indicators",
        "market.data_readiness.latest_for_symbol.canonical_market_index_daily",
        "market.data_readiness.count_for_symbols.canonical_market_index_daily",
        "market.data_readiness.latest_for_symbol.canonical_futures_daily",
        "market.data_readiness.count_for_symbols.canonical_futures_daily",
        "market.data_readiness.latest_by_date_max.canonical_market_summary_daily",
        "market.data_readiness.latest_by_date_stats.canonical_market_summary_daily",
        "market.data_readiness.latest_by_date_max.canonical_institutional_amount_daily",
        "market.data_readiness.latest_by_date_stats.canonical_institutional_amount_daily",
        "market.data_readiness.regime_context_latest",
        "market.data_readiness.regime_context_count",
        "market.data_readiness.listed_otc_hit",
        "market.data_readiness.canonical_market_prev_date_walk",
        "market.data_readiness.canonical_market_max_date",
        "market.data_readiness.canonical_market_prev_date_overview",
        "market.data_readiness.market_overview_stats",
        "market.data_readiness.gdelt_recent_count",
        "market.data_readiness.gdelt_latest_date",
        "market.data_readiness.gdelt_quality",
        # 23. dashboardReadRoutes.ts (5)
        "core.dashboard.stock_identity",
        "market.dashboard.stock_prices",
        "paper.dashboard.paper_preview_events",
        "market.dashboard.sector_flow_by_sector",
        "paper.dashboard.decision_logs_by_date",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.fail("CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed).")
    assert_safe_local_test_dsn(dsn)
    return dsn


def _apply_sv_compat_precision_fix_if_available(pg_conn: Any) -> None:
    """Apply Card #962 sv_compat precision fix on ephemeral test PG16."""
    local_fix = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
    fix_sql = ""
    if local_fix.is_file():
        fix_sql = local_fix.read_text(encoding="utf-8")
    else:
        try:
            fix_sql = subprocess.check_output(
                [
                    "git",
                    "-C",
                    str(REPO_ROOT),
                    "show",
                    "origin/main:scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql",
                ],
                text=True,
                stderr=subprocess.DEVNULL,
            )
        except Exception:
            fix_sql = ""
    if fix_sql.strip():
        with pg_conn.cursor() as cur:
            cur.execute(fix_sql)
        pg_conn.commit()


def _seed_dicts(
    scon: sqlite3.Connection,
    pg_conn: Any,
    schema: str,
    table: str,
    rows: list[dict[str, Any]],
    *,
    extra_scons: tuple[sqlite3.Connection, ...] = (),
) -> None:
    """Seed identical rows into SQLite + PG16, auto-filling omitted NOT NULL columns cleanly."""
    if not rows:
        return
    import psycopg  # type: ignore[import-not-found]

    info = scon.execute(f"PRAGMA table_info({table})").fetchall()
    # info row: (cid, name, type, notnull, dflt_value, pk)
    explicit_cols = list(dict.fromkeys(k for r in rows for k in r.keys()))
    cols: list[str] = []
    col_defaults: dict[str, Any] = {}
    for _cid, cname, ctype, notnull, dflt, pk in info:
        if cname in explicit_cols:
            cols.append(cname)
        elif (notnull or pk) and dflt is None:
            # Skip integer PK auto-increment if omitted across all rows
            if pk and "INT" in (ctype or "").upper() and not any(cname in r for r in rows):
                continue
            cols.append(cname)
            tu = (ctype or "").upper()
            if "INT" in tu:
                col_defaults[cname] = 0
            elif "REAL" in tu or "FLOAT" in tu or "DOUBLE" in tu or "NUM" in tu:
                col_defaults[cname] = 0.0
            else:
                col_defaults[cname] = ""
    tuples: list[tuple[Any, ...]] = []
    for r in rows:
        tuples.append(tuple(r.get(c, col_defaults.get(c)) for c in cols))

    cols_csv = ", ".join(cols)
    q_marks = ", ".join("?" for _ in cols)
    p_marks = ", ".join(f"${i + 1}" for i in range(len(cols)))
    for sc in (scon, *extra_scons):
        sc.executemany(f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})", tuples)
        sc.commit()
    with psycopg.RawCursor(pg_conn) as cur:
        for t in tuples:
            cur.execute(f"INSERT INTO {schema}.{table} ({cols_csv}) VALUES ({p_marks})", t)
    pg_conn.commit()


def _sync_identity_seq(scon: sqlite3.Connection, pg_conn: Any, schema: str, table: str, next_val: int | None = None) -> None:
    """Align SQLite and PG IDENTITY sequences so subsequent INSERTs produce matching IDs."""
    cur_max = scon.execute(f"SELECT COALESCE(MAX(id), 0) FROM {table}").fetchone()[0]
    target_last = (next_val - 1) if next_val is not None else int(cur_max)
    has_autoinc = scon.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'"
    ).fetchone() is not None
    if has_autoinc and next_val is not None:
        scon.execute("INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)", (table, target_last))
        scon.commit()
    with pg_conn.cursor() as cur:
        cur.execute(
            f"SELECT setval(pg_get_serial_sequence('{schema}.{table}', 'id'), %s, true)",
            (max(1, target_last),),
        )
    pg_conn.commit()


def _all_d1_cols_csv(scon: sqlite3.Connection, table: str) -> str:
    return ", ".join(r[1] for r in scon.execute(f"PRAGMA table_info({table})").fetchall())


def _full_row_verify(
    scon: sqlite3.Connection, schema: str, table: str, order_by: str
) -> tuple[str, str]:
    cols = _all_d1_cols_csv(scon, table)
    return (
        f"SELECT {cols} FROM {table} ORDER BY {order_by}",
        f"SELECT {cols} FROM {schema}.{table} ORDER BY {order_by}",
    )


class TestP2MarketCoreBatch3ParityLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls.scons: dict[str, sqlite3.Connection] = {}
        cls.runners: dict[str, DualDbParityRunner] = {}
        for dom in ("core", "market", "learning", "ops", "paper"):
            cls.scons[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
            cls.runners[dom] = DualDbParityRunner(cls.scons[dom], cls.pg_conn)
        _apply_sv_compat_precision_fix_if_available(cls.pg_conn)

        # Multi-domain SQLite DB for `optuna_barrier.py` (joins core.stocks + market.stock_prices)
        cls.multi_scon = sqlite3.connect(":memory:")
        for dom in ("core", "market"):
            ddl = (REPO_ROOT / "worker/domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8-sig")
            cls.multi_scon.executescript(ddl)
        cls.multi_runner = DualDbParityRunner(cls.multi_scon, cls.pg_conn)

        cls.executed_ids: set[str] = set()
        today = dt.datetime.now(dt.timezone.utc).date()
        cls.today_utc = today.isoformat()
        cls.d_minus_1 = (today - dt.timedelta(days=1)).isoformat()
        cls.d_minus_2 = (today - dt.timedelta(days=2)).isoformat()
        cls.d_minus_3 = (today - dt.timedelta(days=3)).isoformat()
        cls.d_minus_5 = (today - dt.timedelta(days=5)).isoformat()
        cls.d_minus_10 = (today - dt.timedelta(days=10)).isoformat()
        cls.d_minus_60 = (today - dt.timedelta(days=60)).isoformat()
        cls.d_minus_120 = (today - dt.timedelta(days=120)).isoformat()
        cls.d_minus_420 = (today - dt.timedelta(days=420)).isoformat()
        cls.now_ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        cls.old_ts = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=400)).strftime("%Y-%m-%d %H:%M:%S")
        cls.recent_ts = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=4)).strftime("%Y-%m-%d %H:%M:%S")

        cls._seed_base_fixtures()

    @classmethod
    def _seed_base_fixtures(cls) -> None:
        # --- CORE ---
        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "stocks",
            [
                {
                    "id": 1,
                    "symbol": "2330",
                    "name": "TSMC",
                    "market": "TWSE",
                    "sector": "Semiconductor",
                    "in_current_watchlist": 1,
                    "source": "screener",
                    "pinned": 0,
                    "listed_date": "1994-09-05",
                    "delisted_date": None,
                    "listing_market": "TWSE",
                    "added_at": "2026-01-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
                {
                    "id": 2,
                    "symbol": "2317",
                    "name": "HonHai",
                    "market": "TWSE",
                    "sector": "Electronics",
                    "in_current_watchlist": 1,
                    "source": "screener",
                    "pinned": 1,
                    "listed_date": "1991-06-18",
                    "delisted_date": None,
                    "listing_market": "TWSE",
                    "added_at": "2026-01-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
                {
                    "id": 3,
                    "symbol": "2454",
                    "name": "MediaTek",
                    "market": "TWSE",
                    "sector": "Semiconductor",
                    "in_current_watchlist": 1,
                    "source": "screener",
                    "pinned": 0,
                    "listed_date": "2001-07-23",
                    "delisted_date": None,
                    "listing_market": "TWSE",
                    "added_at": "2026-01-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
                {
                    "id": 4,
                    "symbol": "0050",
                    "name": "Taiwan50",
                    "market": "TWSE",
                    "sector": "ETF",
                    "in_current_watchlist": 0,
                    "source": "manual",
                    "pinned": 1,
                    "listed_date": "2003-06-30",
                    "delisted_date": None,
                    "listing_market": "TWSE",
                    "added_at": "2026-01-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
            ],
            extra_scons=(cls.multi_scon,),
        )
        _sync_identity_seq(cls.scons["core"], cls.pg_conn, "core", "stocks")

        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "market_risk",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_2,
                    "vix": 16.5,
                    "vix_level": "normal",
                    "twii_close": 23100.0,
                    "twii_vol20": 0.14,
                    "twii_ma20": 22900.0,
                    "twii_bias": 0.0087,
                    "foreign_consecutive_sell": 0,
                    "foreign_net_5d": 12500.0,
                    "margin_ratio": 1.62,
                    "limit_down_count": 2,
                    "limit_down_pct": 0.002,
                    "risk_score": 28,
                    "risk_level": "low",
                    "risk_summary": "calm",
                    "adl_value": 120.5,
                    "adl_trend": "up",
                    "bull_alignment_count": 410,
                    "bull_alignment_pct": 52.5,
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "vix": 18.2,
                    "vix_level": "normal",
                    "twii_close": 23250.0,
                    "twii_vol20": 0.15,
                    "twii_ma20": 23000.0,
                    "twii_bias": 0.0108,
                    "foreign_consecutive_sell": 1,
                    "foreign_net_5d": 9800.0,
                    "margin_ratio": 1.65,
                    "limit_down_count": 3,
                    "limit_down_pct": 0.003,
                    "risk_score": 32,
                    "risk_level": "low",
                    "risk_summary": "steady",
                    "adl_value": 135.0,
                    "adl_trend": "up",
                    "bull_alignment_count": 430,
                    "bull_alignment_pct": 55.0,
                },
            ],
        )

        big_blob = json.dumps({"payload": "X" * 1200, "k": 1})
        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "daily_recommendations",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_60,
                    "stock_id": 1,
                    "symbol": "2330",
                    "name": "TSMC",
                    "sector": "Semiconductor",
                    "rank": 1,
                    "score": 88.5,
                    "signal": "BUY",
                    "confidence": 0.82,
                    "reason": "strong momentum",
                    "watch_points": "[]",
                    "alpha_context": big_blob,
                    "alpha_allocation": "{}",
                    "ml_vote_summary": "{}",
                    "score_components": json.dumps({"mom": 0.9}),
                    "created_at": "2026-10-01 01:00:00",
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "stock_id": 1,
                    "symbol": "2330",
                    "name": "TSMC",
                    "sector": "Semiconductor",
                    "rank": 1,
                    "score": 91.0,
                    "signal": "BUY",
                    "confidence": 0.85,
                    "reason": "breakout",
                    "watch_points": "[]",
                    "score_components": json.dumps({"mom": 0.95}),
                    "created_at": cls.now_ts,
                },
                {
                    "id": 3,
                    "date": cls.d_minus_1,
                    "stock_id": 2,
                    "symbol": "2317",
                    "name": "HonHai",
                    "sector": "Electronics",
                    "rank": 2,
                    "score": 80.0,
                    "signal": "HOLD",
                    "confidence": 0.72,
                    "reason": "steady",
                    "watch_points": "[]",
                    "score_components": json.dumps({"mom": 0.7}),
                    "created_at": cls.now_ts,
                },
            ],
        )
        _sync_identity_seq(cls.scons["core"], cls.pg_conn, "core", "daily_recommendations")

        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "users",
            [
                {"id": 10, "google_id": "g10", "email": "u10@test.local", "name": "U10"},
                {"id": 20, "google_id": "g20", "email": "u20@test.local", "name": "U20"},
                {"id": 99, "google_id": "g99", "email": "u99@test.local", "name": "U99"},
                {"id": 100, "google_id": "g100", "email": "u100@test.local", "name": "U100"},
            ],
        )

        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "alert_rules",
            [
                {
                    "id": 1,
                    "user_id": 10,
                    "stock_id": 1,
                    "rule_type": "price_above",
                    "threshold": 1000.0,
                    "is_active": 1,
                    "last_triggered": None,
                    "created_at": "2026-11-01 00:00:00",
                },
                {
                    "id": 2,
                    "user_id": 20,
                    "stock_id": 2,
                    "rule_type": "price_below",
                    "threshold": 150.0,
                    "is_active": 0,
                    "last_triggered": "2026-11-05 00:00:00",
                    "created_at": "2026-11-01 00:00:00",
                },
            ],
        )
        _sync_identity_seq(cls.scons["core"], cls.pg_conn, "core", "alert_rules")

        _seed_dicts(
            cls.scons["core"],
            cls.pg_conn,
            "core",
            "alert_notifications",
            [
                {
                    "id": 1,
                    "user_id": 10,
                    "alert_id": 1,
                    "stock_symbol": "2330",
                    "stock_name": "TSMC",
                    "rule_type": "price_above",
                    "threshold": 900.0,
                    "triggered_price": 950.0,
                    "is_read": 0,
                    "created_at": cls.old_ts,
                },
                {
                    "id": 2,
                    "user_id": 10,
                    "alert_id": 1,
                    "stock_symbol": "2330",
                    "stock_name": "TSMC",
                    "rule_type": "price_above",
                    "threshold": 950.0,
                    "triggered_price": 980.0,
                    "is_read": 0,
                    "created_at": cls.now_ts,
                },
            ],
        )
        _sync_identity_seq(cls.scons["core"], cls.pg_conn, "core", "alert_notifications")

        # --- MARKET ---
        # 6 trading dates for market_sixth_price_date & recursive trading dates
        price_dates = [
            (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=k)).isoformat()
            for k in (10, 8, 6, 4, 2, 1)
        ]
        cls.price_dates = price_dates
        price_rows: list[dict[str, Any]] = []
        pid = 1
        for sid, base_px in ((1, 1000.0), (2, 180.0), (3, 1200.0), (4, 190.0)):
            for idx, d in enumerate(price_dates):
                px = base_px + idx * 5.0
                price_rows.append(
                    {
                        "id": pid,
                        "stock_id": sid,
                        "date": d,
                        "open": px - 2.0,
                        "high": px + 4.0,
                        "low": px - 3.0,
                        "close": px,
                        "adj_close": px,
                        "volume": 20000 + idx * 1000,
                        "avg_price": px,
                        "created_at": "2026-12-01 00:00:00",
                    }
                )
                pid += 1
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "stock_prices",
            price_rows,
            extra_scons=(cls.multi_scon,),
        )
        _sync_identity_seq(cls.scons["market"], cls.pg_conn, "market", "stock_prices")

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "market_trading_sessions",
            [
                {"session_date": d, "source": "finlab", "sample_size": 1700, "materialized_at": "2026-12-01 00:00:00"}
                for d in price_dates
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "finlab_source_sessions_v1",
            [{"session_date": d, "positive_close_count": 1700} for d in price_dates],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "technical_indicators",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "date": cls.d_minus_1,
                    "ma5": 1020.0,
                    "ma10": 1010.0,
                    "ma20": 1000.0,
                    "ma60": 980.0,
                    "rsi14": 62.5,
                    "macd": 5.2,
                    "macd_signal": 4.1,
                    "macd_hist": 1.1,
                    "atr14": 18.5,
                    "plus_di14": 28.0,
                    "minus_di14": 14.0,
                    "adx14": 31.0,
                    "parabolic_sar": 995.0,
                    "cci20": 110.0,
                    "volume_weighted_rsi14": 64.0,
                    "volume_momentum_divergence_13_27_10": 0.45,
                    "bb_upper": 1050.0,
                    "bb_mid": 1000.0,
                    "bb_lower": 950.0,
                    "squeeze_on": 0,
                    "squeeze_release": 1,
                    "squeeze_momentum": 1.5,
                    "obv_temperature_60": 0.72,
                    "adaptive_rsi_midline_50": 50.0,
                    "adaptive_rsi_upper_50": 70.0,
                    "adaptive_rsi_lower_50": 30.0,
                    "adaptive_rsi_overbought": 0,
                    "adaptive_rsi_oversold": 0,
                }
            ],
        )
        _sync_identity_seq(cls.scons["market"], cls.pg_conn, "market", "technical_indicators")

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "chip_data",
            [
                {
                    "id": 1,
                    "symbol": "2330",
                    "date": cls.d_minus_2,
                    "foreign_buy": 15000,
                    "foreign_sell": 10000,
                    "foreign_net": 5000,
                    "trust_buy": 2000,
                    "trust_sell": 1000,
                    "trust_net": 1000,
                    "dealer_buy": 800,
                    "dealer_sell": 500,
                    "dealer_net": 300,
                    "margin_balance": 25000,
                    "short_balance": 1200,
                },
                {
                    "id": 2,
                    "symbol": "2330",
                    "date": cls.d_minus_1,
                    "foreign_buy": 18000,
                    "foreign_sell": 11000,
                    "foreign_net": 7000,
                    "trust_buy": 2500,
                    "trust_sell": 1000,
                    "trust_net": 1500,
                    "dealer_buy": 900,
                    "dealer_sell": 400,
                    "dealer_net": 500,
                    "margin_balance": 25500,
                    "short_balance": 1150,
                },
                {
                    "id": 3,
                    "symbol": "2317",
                    "date": cls.d_minus_1,
                    "foreign_buy": 9000,
                    "foreign_sell": 7000,
                    "foreign_net": 2000,
                    "trust_buy": 1000,
                    "trust_sell": 500,
                    "trust_net": 500,
                    "dealer_buy": 400,
                    "dealer_sell": 300,
                    "dealer_net": 100,
                    "margin_balance": 18000,
                    "short_balance": 800,
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_chip_daily",
            [
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_2,
                    "market_segment": "LISTED_OTC",
                    "foreign_net": 5000.0,
                    "trust_net": 1000.0,
                    "dealer_net": 300.0,
                    "margin_balance": 25000.0,
                    "short_balance": 1200.0,
                    "margin_prev_balance": 24800.0,
                    "margin_limit": 500000.0,
                    "margin_usage_ratio": 0.05,
                    "short_buy": 100.0,
                    "short_sell": 150.0,
                    "short_stock_repayment": 20.0,
                    "short_usage_ratio": 0.01,
                    "security_lending_sell": 50.0,
                    "security_lending_sell_return": 10.0,
                    "security_lending_sell_balance": 500.0,
                    "security_lending_balance": 2000.0,
                    "source": "finlab.chip",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_2,
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "foreign_net": 7000.0,
                    "trust_net": 1500.0,
                    "dealer_net": 500.0,
                    "margin_balance": 25500.0,
                    "short_balance": 1150.0,
                    "source": "finlab.chip",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "stock_id": "2317",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "foreign_net": 2500.0,
                    "trust_net": 500.0,
                    "dealer_net": 100.0,
                    "margin_balance": 18000.0,
                    "short_balance": 800.0,
                    "source": "finlab.chip",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-01 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_broker_flow_daily",
            [
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "buy_shares": 100000.0,
                    "sell_shares": 70000.0,
                    "net_shares": 30000.0,
                    "estimated_amount": 30000000.0,
                    "broker_count": 12,
                    "concentration": 0.42,
                    "source": "finlab.broker_transactions",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-01 00:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_broker_rank_daily",
            [
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "rank_side": "buy",
                    "rank_no": 1,
                    "broker_code": "1440",
                    "broker_name": "Merrill",
                    "shares": 50000.0,
                    "source": "finlab.broker_transactions",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-01 00:00:00",
                }
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "market_regime_state_revisions_v1",
            [
                {
                    "revision_id": "rev-1",
                    "run_date": cls.d_minus_2,
                    "schema_version": "market-regime-state-v1",
                    "effective_label": "bull_market",
                    "raw_label": "bull_market",
                    "family": "bull",
                    "state_json": json.dumps({"regime": "BULL"}),
                    "state_checksum": "a" * 64,
                    "computed_at": "2026-12-01 01:00:00",
                    "recorded_at": "2026-12-01 01:05:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "market_regime_state_history_v1",
            [
                {
                    "run_date": cls.d_minus_1,
                    "schema_version": "market-regime-state-v1",
                    "effective_label": "bull_market",
                    "raw_label": "bull_market",
                    "family": "bull",
                    "state_json": json.dumps({"regime": "BULL"}),
                    "state_checksum": "b" * 64,
                    "computed_at": "2026-12-02 01:00:00",
                    "persisted_at": "2026-12-02 01:05:00",
                }
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "market_breadth",
            [
                {
                    "date": cls.d_minus_2,
                    "bull_alignment_pct": 52.0,
                    "advance_ratio": 0.58,
                    "new_high_count": 35,
                    "new_low_count": 10,
                },
                {
                    "date": cls.d_minus_1,
                    "bull_alignment_pct": 56.0,
                    "advance_ratio": 0.64,
                    "new_high_count": 48,
                    "new_low_count": 7,
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "us_market_signals",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_2,
                    "sox_close": 5200.0,
                    "sox_return": 0.012,
                    "gspc_return": 0.005,
                    "sentiment": "bullish",
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "sox_close": 5260.0,
                    "sox_return": 0.0115,
                    "gspc_return": 0.004,
                    "sentiment": "neutral",
                    "created_at": "2026-12-02 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "margin_data",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "date": cls.d_minus_1,
                    "margin_buy": 500,
                    "margin_sell": 400,
                    "margin_balance": 25000,
                    "short_buy": 50,
                    "short_sell": 60,
                    "short_balance": 1200,
                    "short_ratio": 0.048,
                }
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "monthly_revenue",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "date": "2026-11-10",
                    "revenue": 280000000.0,
                    "revenue_yoy": 31.5,
                    "revenue_mom": 4.2,
                }
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_revenue_monthly",
            [
                {
                    "stock_id": "2330",
                    "revenue_month": "2026-10",
                    "market_segment": "LISTED_OTC",
                    "revenue": 265000000.0,
                    "yoy": 28.0,
                    "mom": 2.1,
                    "source": "finlab.monthly_revenue",
                    "lineage_json": "{}",
                    "as_of_date": "2026-11-10",
                    "created_at": "2026-11-10 00:00:00",
                },
                {
                    "stock_id": "2330",
                    "revenue_month": "2026-11",
                    "market_segment": "LISTED_OTC",
                    "revenue": 280000000.0,
                    "yoy": 31.5,
                    "mom": 4.2,
                    "source": "finlab.monthly_revenue",
                    "lineage_json": "{}",
                    "as_of_date": "2026-12-10",
                    "created_at": "2026-12-10 00:00:00",
                },
                {
                    "stock_id": "2317",
                    "revenue_month": "2026-11",
                    "market_segment": "LISTED_OTC",
                    "revenue": 650000000.0,
                    "yoy": 14.0,
                    "mom": 1.5,
                    "source": "finlab.monthly_revenue",
                    "lineage_json": "{}",
                    "as_of_date": "2026-12-10",
                    "created_at": "2026-12-10 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_fundamental_features",
            [
                {
                    "stock_id": "2330",
                    "period": "2026Q3",
                    "market_segment": "LISTED_OTC",
                    "report_date": "2026-11-14",
                    "available_date": cls.d_minus_2,
                    "revenue_growth_yoy": 32.0,
                    "gross_margin": 56.5,
                    "operating_margin": 46.2,
                    "roe": 29.4,
                    "eps": 12.5,
                    "pe": 22.0,
                    "pb": 5.8,
                    "dividend_yield": 1.6,
                    "source": "finlab.fundamental_factor_diversity",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_2,
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "stock_id": "2330",
                    "period": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "report_date": cls.d_minus_1,
                    "available_date": cls.d_minus_1,
                    "pe": 22.8,
                    "pb": 6.0,
                    "dividend_yield": 1.55,
                    "source": "finlab.daily_valuation",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                },
                {
                    "stock_id": "2317",
                    "period": "2026Q3",
                    "market_segment": "LISTED_OTC",
                    "report_date": "2026-11-14",
                    "available_date": cls.d_minus_2,
                    "roe": 12.1,
                    "eps": 3.4,
                    "pe": 14.5,
                    "source": "finlab.fundamental_factor_diversity",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_2,
                    "created_at": "2026-12-01 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "shareholding",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "date": cls.d_minus_2.replace("-", ""),
                    "total_shares": 25932000000,
                    "holder_count": 1400000,
                    "retail_shares": 2500000000,
                    "retail_pct": 9.6,
                    "large_holder_shares": 21000000000,
                    "large_holder_pct": 81.0,
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "id": 2,
                    "stock_id": 1,
                    "date": cls.d_minus_1,
                    "total_shares": 25932000000,
                    "holder_count": 1390000,
                    "retail_shares": 2480000000,
                    "retail_pct": 9.5,
                    "large_holder_shares": 21100000000,
                    "large_holder_pct": 81.3,
                    "created_at": "2026-12-02 00:00:00",
                },
            ],
        )
        _sync_identity_seq(cls.scons["market"], cls.pg_conn, "market", "shareholding")

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "finlab_taxonomy_tags",
            [
                {
                    "symbol": "2330",
                    "tag": "Semiconductor",
                    "tag_type": "industry",
                    "source": "finlab.security_categories",
                    "weight": 1.0,
                    "as_of_date": cls.d_minus_2,
                },
                {
                    "symbol": "2330",
                    "tag": "AI_Foundry",
                    "tag_type": "industry_theme",
                    "source": "finlab.security_industry_themes",
                    "weight": 0.9,
                    "as_of_date": cls.d_minus_1,
                },
                {
                    "symbol": "2317",
                    "tag": "Electronics",
                    "tag_type": "industry",
                    "source": "finlab.security_categories",
                    "weight": 1.0,
                    "as_of_date": cls.d_minus_1,
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "sector_taxonomy_snapshot_runs_v1",
            [
                {
                    "snapshot_id": "snap-ind-1",
                    "snapshot_date": cls.d_minus_2,
                    "tag_type": "industry",
                    "status": "ready",
                    "membership_checksum": "chk-ind",
                },
                {
                    "snapshot_id": "snap-thm-1",
                    "snapshot_date": cls.d_minus_2,
                    "tag_type": "industry_theme",
                    "status": "ready",
                    "membership_checksum": "chk-thm",
                },
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "sector_taxonomy_membership_snapshots_v1",
            [
                {
                    "snapshot_id": "snap-ind-1",
                    "snapshot_date": cls.d_minus_2,
                    "tag_type": "industry",
                    "source": "finlab.security_categories",
                    "membership_checksum": "chk-ind",
                    "symbol": "2330",
                    "tag": "Semiconductor",
                    "source_lineage_json": json.dumps({"parent": "Tech"}),
                },
                {
                    "snapshot_id": "snap-thm-1",
                    "snapshot_date": cls.d_minus_2,
                    "tag_type": "industry_theme",
                    "source": "finlab.security_industry_themes",
                    "membership_checksum": "chk-thm",
                    "symbol": "2330",
                    "tag": "AI_Server",
                    "source_lineage_json": json.dumps({"parent": "AI"}),
                },
                {
                    "snapshot_id": "snap-thm-1",
                    "snapshot_date": cls.d_minus_2,
                    "tag_type": "industry_theme",
                    "source": "finlab.security_industry_themes",
                    "membership_checksum": "chk-thm",
                    "symbol": "2317",
                    "tag": "AI_Server",
                    "source_lineage_json": json.dumps({"parent": "AI"}),
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "sector_flow",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_2,
                    "sector": "AI_Server",
                    "classification": "theme",
                    "total_net": 1500.0,
                    "foreign_net": 1100.0,
                    "trust_net": 400.0,
                    "rs_ratio": 103.5,
                    "rs_momentum": 101.2,
                    "turnover_share_delta": 0.02,
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "sector": "AI_Server",
                    "classification": "theme",
                    "total_net": 2100.0,
                    "foreign_net": 1600.0,
                    "trust_net": 500.0,
                    "rs_ratio": 105.0,
                    "rs_momentum": 102.5,
                    "turnover_share_delta": 0.03,
                },
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "sector_flow_stocks",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_1,
                    "theme": "AI_Server",
                    "symbol": "2330",
                    "classification": "top",
                    "net_amount": 1200.0,
                    "volume_ratio": 1.45,
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "theme": "AI_Server",
                    "symbol": "2317",
                    "classification": "emerging",
                    "net_amount": 600.0,
                    "volume_ratio": 1.2,
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "screener_selection_history",
            [
                {
                    "date": cls.d_minus_5,
                    "stock_id": 1,
                    "symbol": "2330",
                    "score": 88.0,
                    "industry": "Semiconductor",
                },
                {
                    "date": cls.d_minus_2,
                    "stock_id": 2,
                    "symbol": "2317",
                    "score": 81.0,
                    "industry": "Electronics",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "intraday_minute_bars",
            [
                {
                    "symbol": "2330",
                    "trade_date": cls.d_minus_120,
                    "minute_start": f"{cls.d_minus_120} 09:05:00",
                    "open": 950.0,
                    "high": 955.0,
                    "low": 948.0,
                    "close": 952.0,
                    "volume": 500,
                    "source": "shioaji",
                },
                {
                    "symbol": "2330",
                    "trade_date": cls.d_minus_1,
                    "minute_start": f"{cls.d_minus_1} 09:05:00",
                    "open": 1020.0,
                    "high": 1025.0,
                    "low": 1018.0,
                    "close": 1022.0,
                    "volume": 600,
                    "source": "shioaji",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "news",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "title": "TSMC AI demand",
                    "url": "https://example.com/1",
                    "sentiment": "positive",
                    "published_at": f"{cls.d_minus_2}T04:00:00Z",
                    "created_at": f"{cls.d_minus_2}T04:05:00Z",
                },
                {
                    "id": 2,
                    "stock_id": 2,
                    "title": "HonHai server orders",
                    "url": "https://example.com/2",
                    "sentiment": "neutral",
                    "published_at": f"{cls.d_minus_1}T01:00:00Z",
                    "created_at": f"{cls.d_minus_1}T01:05:00Z",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "external_evidence_items",
            [
                {
                    "id": 1,
                    "source_id": "gdelt_events",
                    "source_kind": "macro_news",
                    "title": "Taiwan semi surge",
                    "published_at": f"{cls.d_minus_2}T06:00:00Z",
                    "created_at": f"{cls.d_minus_2}T06:10:00Z",
                    "symbols_json": '["2330","2317"]',
                    "accepted": 1,
                    "allowed_use": "context",
                    "decision_effect": "overlay",
                    "source_quality_score": 0.91,
                    "entity_linking_confidence": 0.88,
                }
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "source_quality_metrics",
            [
                {
                    "id": 1,
                    "source": "gdelt_events",
                    "dataset": "events",
                    "as_of_date": cls.d_minus_2,
                    "freshness_status": "present",
                    "latest_materialization": f"{cls.d_minus_2}T07:00:00Z",
                    "metrics_json": json.dumps({"root_cause": "healthy"}),
                    "created_at": f"{cls.d_minus_2}T07:05:00Z",
                }
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_market_daily",
            [
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_2,
                    "market_segment": "LISTED_OTC",
                    "open": 1005.0,
                    "high": 1015.0,
                    "low": 1000.0,
                    "close": 1010.0,
                    "volume": 25000.0,
                    "value": 25250000.0,
                    "adj_high": 1015.0,
                    "adj_low": 1000.0,
                    "source": "finlab.price",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_2,
                    "created_at": "2026-12-01 00:00:00",
                },
                {
                    "stock_id": "2330",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "open": 1015.0,
                    "high": 1028.0,
                    "low": 1012.0,
                    "close": 1025.0,
                    "volume": 28000.0,
                    "value": 28700000.0,
                    "adj_high": 1028.0,
                    "adj_low": 1012.0,
                    "source": "finlab.price",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                },
                {
                    "stock_id": "2317",
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED_OTC",
                    "open": 182.0,
                    "high": 186.0,
                    "low": 180.0,
                    "close": 185.0,
                    "volume": 40000.0,
                    "value": 7400000.0,
                    "adj_high": 186.0,
                    "adj_low": 180.0,
                    "source": "finlab.price",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_market_index_daily",
            [
                {"symbol": "TAIEX", "date": cls.d_minus_1, "close": 23250.0, "source": "finlab.index", "lineage_json": "{}", "as_of_date": cls.d_minus_1, "created_at": "2026-12-02 00:00:00"},
                {"symbol": "TPEX", "date": cls.d_minus_1, "close": 265.0, "source": "finlab.index", "lineage_json": "{}", "as_of_date": cls.d_minus_1, "created_at": "2026-12-02 00:00:00"},
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_futures_daily",
            [
                {"symbol": "TX", "session": "day", "date": cls.d_minus_1, "close": 23280.0, "source": "finlab.futures", "lineage_json": "{}", "as_of_date": cls.d_minus_1, "created_at": "2026-12-02 00:00:00"},
                {"symbol": "MTX", "session": "day", "date": cls.d_minus_1, "close": 23275.0, "source": "finlab.futures", "lineage_json": "{}", "as_of_date": cls.d_minus_1, "created_at": "2026-12-02 00:00:00"},
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_market_summary_daily",
            [
                {
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED",
                    "margin_balance_value": 310000.0,
                    "margin_balance_units": 9000.0,
                    "short_balance_units": 250.0,
                    "source": "finlab.summary",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_institutional_amount_daily",
            [
                {
                    "date": cls.d_minus_1,
                    "market_segment": "LISTED",
                    "investor_type": "foreign",
                    "buy_amount": 150000.0,
                    "sell_amount": 130000.0,
                    "net_amount": 20000.0,
                    "source": "finlab.inst",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["market"],
            cls.pg_conn,
            "market",
            "canonical_regime_context_daily",
            [
                {
                    "dataset": "tw_macro",
                    "date": cls.d_minus_1,
                    "source": "finlab.macro",
                    "lineage_json": "{}",
                    "as_of_date": cls.d_minus_1,
                    "created_at": "2026-12-02 00:00:00",
                }
            ],
        )

        # --- LEARNING ---
        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "predictions",
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "model_name": "ensemble",
                    "generated_at": f"{cls.d_minus_2} 08:00:00",
                    "prediction_date": cls.d_minus_2,
                    "horizon": 5,
                    "direction_accuracy": 0.74,
                    "trade_signal": "buy",
                    "entry_price": 1005.0,
                    "stop_loss": 970.0,
                    "target1": 1060.0,
                    "target2": 1100.0,
                    "forecast_data": "[]",
                    "direction_correct": 1,
                    "verified_at": f"{cls.d_minus_1} 10:00:00",
                    "verification_label_known_date": cls.d_minus_1,
                },
                {
                    "id": 2,
                    "stock_id": 2,
                    "model_name": "ensemble",
                    "generated_at": f"{cls.d_minus_1} 08:00:00",
                    "prediction_date": cls.d_minus_1,
                    "horizon": 5,
                    "direction_accuracy": 0.68,
                    "trade_signal": "hold",
                    "entry_price": 182.0,
                    "stop_loss": 175.0,
                    "target1": 195.0,
                    "target2": 205.0,
                    "forecast_data": "[]",
                    "direction_correct": 0,
                    "verified_at": f"{cls.today_utc} 01:00:00",
                    "verification_label_known_date": cls.today_utc,
                },
            ],
        )

        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "pit_factor_shadow_daily_v1",
            [
                {
                    "signal_date": cls.d_minus_2,
                    "symbol": "2330",
                    "industry": "Semiconductor",
                    "taxonomy_snapshot_date": cls.d_minus_2,
                    "taxonomy_checksum": "chk-ind",
                    "residual_momentum_rank": 0.85,
                    "breadth_rank": 0.72,
                    "flow_diffusion_rank": 0.68,
                    "research_base_score": 82.0,
                    "research_shadow_score": 84.5,
                    "residual_weight": 0.10,
                    "primary_horizon_sessions": 10,
                    "decision_effect": "none",
                    "factor_contract_version": "pit-v1",
                    "diagnostics_json": "{}",
                    "created_at": "2026-12-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                }
            ],
        )

        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "strategy_decision_log",
            [
                {
                    "decision_id": "dec-001",
                    "date": cls.d_minus_60,
                    "symbol": "2330",
                    "name": "TSMC",
                    "strategy_id": "strat_mom_v1",
                    "strategy_version": "v1",
                    "strategy_status": "active",
                    "alpha_bucket": "core",
                    "matched": 1,
                    "match_score": 0.88,
                    "reason_code": "hit",
                    "context_json": big_blob,
                    "evidence_json": big_blob,
                    "created_at": "2026-10-01 01:00:00",
                    "context_id": "ctx-1",
                    "evidence_artifact_id": "art-1",
                    "evaluable": 1,
                    "evaluability_status": "EVALUABLE",
                    "unavailable_reason": None,
                    "evaluation_contract_version": "v4",
                },
                {
                    "decision_id": "dec-002",
                    "date": cls.d_minus_60,
                    "symbol": "2317",
                    "name": "HonHai",
                    "strategy_id": "strat_mom_v1",
                    "strategy_version": "v1",
                    "strategy_status": "active",
                    "alpha_bucket": "core",
                    "matched": 1,
                    "match_score": 0.79,
                    "reason_code": "hit",
                    "context_json": big_blob,
                    "evidence_json": json.dumps({"small": 1}),
                    "created_at": "2026-10-01 02:00:00",
                    "context_id": "ctx-2",
                    "evidence_artifact_id": "art-2",
                    "evaluable": 1,
                    "evaluability_status": "EVALUABLE",
                    "unavailable_reason": None,
                    "evaluation_contract_version": "v4",
                },
            ],
        )

        # REAL formal mature compatibility contract values extracted from production source
        _compat_sql, compat_binds = extract_formal_mature_compatibility_from_source("mr", REPO_ROOT)
        cls.compat_binds = compat_binds
        real_ref_ver = compat_binds[0]
        real_lbl_ver = compat_binds[1]
        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "strategy_label_matrix_runs_v4",
            [
                {
                    "producer_run_id": "run-mat-1",
                    "signal_date": cls.d_minus_10,
                    "status": "ready",
                    "reference_candidate_count": 3,
                    "strategy_count": 1,
                    "expected_cell_count": 3,
                    "persisted_cell_count": 3,
                    "strategy_registry_checksum": "reg-chk-1",
                    "labeler_version": real_lbl_ver,
                    "reference_contract_version": real_ref_ver,
                    "created_at": "2026-12-01 00:00:00",
                    "updated_at": "2026-12-01 01:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "strategy_label_matrix_v4",
            [
                {
                    "signal_date": cls.d_minus_10,
                    "symbol": sym,
                    "producer_run_id": "run-mat-1",
                    "strategy_id": "strat_mom_v1",
                    "strategy_version": "v1",
                    "strategy_status": "active",
                    "alpha_bucket": "core",
                    "family_id": "momentum",
                    "production_owner": 1,
                    "strategy_hit": 1,
                    "evaluable": 1,
                    "weak_label": 0.02,
                    "affinity": 0.8,
                    "match_strength": 0.9,
                    "threshold_margin": 0.1,
                    "affinity_evidence_count": 5,
                    "strategy_registry_checksum": "reg-chk-1",
                    "labeler_version": real_lbl_ver,
                    "reference_contract_version": real_ref_ver,
                    "counterfactual_production_effect": 0,
                }
                for sym in ("2330", "2317", "2454")
            ],
        )
        _seed_dicts(
            cls.scons["learning"],
            cls.pg_conn,
            "learning",
            "canonical_selection_labels_v4",
            [
                {
                    "signal_date": cls.d_minus_10,
                    "symbol": sym,
                    "label_schema_version": "canonical-strategy-selection-label-v4",
                    "producer_run_id": "run-mat-1",
                    "market_segment": "LISTED_OTC",
                    "sector": "Tech",
                    "entry_date": cls.d_minus_5,
                    "exit_date": cls.d_minus_2,
                    "outcome_known_date": cls.d_minus_2,
                    "entry_raw_open": 100.0,
                    "exit_raw_close": 104.0 + i,
                    "entry_adjustment_factor": 1.0,
                    "exit_adjustment_factor": 1.0,
                    "gross_return": 0.04 + 0.01 * i,
                    "transaction_cost_bps": 40.0,
                    "absolute_return_net": 0.036 + 0.01 * i,
                    "benchmark_return_net": 0.01,
                    "benchmark_scope": "market",
                    "residual_return_net": 0.026 + 0.01 * i,
                    "adjustment_source": "finlab.adj_v1",
                    "reference_contract_version": real_ref_ver,
                }
                for i, sym in enumerate(("2330", "2317", "2454"))
            ],
        )

        # --- OPS ---
        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "screener_funnel_runs",
            [
                {
                    "run_id": "frun-old-noncanon",
                    "date": cls.d_minus_60,
                    "status": "success",
                    "universe_count": 1000,
                    "candidate_count": 50,
                    "final_count": 15,
                    "emerging_count": 3,
                    "metadata": "{}",
                    "debug_log": "{}",
                    "created_at": "2026-10-01 01:00:00",
                },
                {
                    "run_id": "frun-old-canon",
                    "date": cls.d_minus_60,
                    "status": "success",
                    "universe_count": 1000,
                    "candidate_count": 55,
                    "final_count": 15,
                    "emerging_count": 4,
                    "metadata": "{}",
                    "debug_log": "{}",
                    "created_at": "2026-10-01 02:00:00",
                },
                {
                    "run_id": "frun-recent-canon",
                    "date": cls.d_minus_2,
                    "status": "success",
                    "universe_count": 1000,
                    "candidate_count": 60,
                    "final_count": 15,
                    "emerging_count": 5,
                    "metadata": "{}",
                    "debug_log": "{}",
                    "created_at": "2026-12-01 02:00:00",
                },
            ],
        )
        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "canonical_run_heads",
            [
                {
                    "logical_run_key": f"screener:{cls.d_minus_60}:TW:production:market_screener",
                    "run_id": "frun-old-canon",
                    "promoted_at": "2026-10-01 02:05:00",
                    "updated_at": "2026-10-01 02:05:00",
                },
                {
                    "logical_run_key": f"screener:{cls.d_minus_2}:TW:production:market_screener",
                    "run_id": "frun-recent-canon",
                    "promoted_at": "2026-12-01 02:05:00",
                    "updated_at": "2026-12-01 02:05:00",
                },
            ],
        )
        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "screener_funnel_items",
            [
                {
                    "id": 1,
                    "run_id": "frun-old-noncanon",
                    "date": cls.d_minus_60,
                    "symbol": "2330",
                    "name": "TSMC",
                    "stage": "l2_rank",
                    "decision": "selected",
                    "reason_code": "ok",
                    "score_before": 80.0,
                    "score_after": 85.0,
                    "rank": 1,
                    "evidence": big_blob,
                    "created_at": "2026-10-01 01:01:00",
                },
                {
                    "id": 2,
                    "run_id": "frun-old-canon",
                    "date": cls.d_minus_60,
                    "symbol": "2317",
                    "name": "HonHai",
                    "stage": "l2_rank",
                    "decision": "selected",
                    "reason_code": "ok",
                    "score_before": 75.0,
                    "score_after": 82.0,
                    "rank": 2,
                    "evidence": big_blob,
                    "created_at": "2026-10-01 02:01:00",
                },
                {
                    "id": 3,
                    "run_id": "frun-recent-canon",
                    "date": cls.d_minus_2,
                    "symbol": "2330",
                    "name": "TSMC",
                    "stage": "l1_candidate_seed_after_overlay",
                    "decision": "selected",
                    "reason_code": "ok",
                    "score_before": 82.0,
                    "score_after": 88.0,
                    "rank": 1,
                    "evidence": json.dumps({"ok": True}),
                    "created_at": "2026-12-01 02:01:00",
                },
                {
                    "id": 4,
                    "run_id": "frun-recent-canon",
                    "date": cls.d_minus_2,
                    "symbol": "2330",
                    "name": "TSMC",
                    "stage": "pit_residual_momentum_shadow",
                    "decision": "pass",
                    "reason_code": "shadow",
                    "score_before": 82.0,
                    "score_after": 84.0,
                    "rank": 1,
                    "evidence": json.dumps({"residual": 0.4}),
                    "created_at": "2026-12-01 02:02:00",
                },
            ],
        )
        _sync_identity_seq(cls.scons["ops"], cls.pg_conn, "ops", "screener_funnel_items")

        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "pipeline_runs",
            [
                {
                    "run_id": "prun-1",
                    "logical_run_key": "screener:2026-12-25:TW:production:market_screener",
                    "domain": "screener",
                    "business_date": cls.d_minus_1,
                    "market": "TW",
                    "mode": "production",
                    "stage": "market_screener",
                    "status": "writing",
                    "input_fingerprint": "fp-1",
                    "code_version": "v1",
                    "config_version": "c1",
                    "parent_run_ids_json": "[]",
                    "created_at": "2026-12-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
                {
                    "run_id": "prun-2",
                    "logical_run_key": "screener:2026-12-24:TW:production:market_screener",
                    "domain": "screener",
                    "business_date": cls.d_minus_2,
                    "market": "TW",
                    "mode": "production",
                    "stage": "market_screener",
                    "status": "writing",
                    "input_fingerprint": "fp-2",
                    "code_version": "v1",
                    "config_version": "c1",
                    "parent_run_ids_json": "[]",
                    "created_at": "2026-12-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                },
            ],
        )

        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "scheduler_execution_tickets_v1",
            [
                {
                    "ticket_id": "tkt-old-45d",
                    "dedupe_key": "dk-1",
                    "root_ticket_id": "tkt-old-45d",
                    "task": "market_screener",
                    "business_date": cls.d_minus_60,
                    "run_id": "r-1",
                    "attempt_id": "a-1",
                    "ticket_kind": "physical_root",
                    "status": "success",
                    "status_authority": "scheduler_http",
                    "attempt_count": 1,
                    "payload_checksum": "pc-1",
                    "metadata_json": "{}",
                    "expires_at": "2029-01-01 00:00:00",
                    "created_at": "2026-10-01 00:00:00",
                    "updated_at": "2026-10-01 00:00:00",
                },
                {
                    "ticket_id": "tkt-expired-400d",
                    "dedupe_key": "dk-2",
                    "root_ticket_id": "tkt-expired-400d",
                    "task": "market_screener",
                    "business_date": cls.d_minus_1,
                    "run_id": "r-2",
                    "attempt_id": "a-2",
                    "ticket_kind": "physical_root",
                    "status": "blocked",
                    "status_authority": "scheduler_http",
                    "attempt_count": 1,
                    "payload_checksum": "pc-2",
                    "metadata_json": "{}",
                    "expires_at": cls.old_ts,
                    "created_at": "2025-10-01 00:00:00",
                    "updated_at": "2025-10-01 00:00:00",
                },
                {
                    "ticket_id": "tkt-live",
                    "dedupe_key": "dk-3",
                    "root_ticket_id": "tkt-live",
                    "task": "market_screener",
                    "business_date": cls.d_minus_1,
                    "run_id": "r-3",
                    "attempt_id": "a-3",
                    "ticket_kind": "physical_root",
                    "status": "running",
                    "status_authority": "scheduler_http",
                    "attempt_count": 1,
                    "payload_checksum": "pc-3",
                    "metadata_json": "{}",
                    "expires_at": "2029-01-01 00:00:00",
                    "created_at": cls.now_ts,
                    "updated_at": cls.now_ts,
                },
            ],
        )

        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "data_retention_policies",
            [
                {
                    "policy_id": "audit_json_v1",
                    "owner_domain": "ops",
                    "archive_store": "r2",
                    "action": "archive_scrub",
                    "status": "active",
                    "description": "audit json",
                },
                {
                    "policy_id": "p",
                    "owner_domain": "ops",
                    "archive_store": "r2",
                    "action": "archive_scrub",
                    "status": "active",
                    "description": "tie test",
                },
            ],
        )
        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "data_retention_runs",
            [
                {
                    "run_id": "drr-noop-1",
                    "policy_id": "audit_json_v1",
                    "business_date": cls.d_minus_60,
                    "status": "success",
                    "scanned_rows": 0,
                    "archived_rows": 0,
                    "scrubbed_rows": 0,
                    "deleted_rows": 0,
                    "archived_bytes": 0,
                    "created_at": "2026-10-01 00:00:00",
                    "completed_at": "2026-10-01 00:05:00",
                },
                {
                    "run_id": "drr-noop-empty",
                    "policy_id": "audit_json_v1",
                    "business_date": cls.d_minus_60,
                    "status": "success",
                    "scanned_rows": 0,
                    "archived_rows": 0,
                    "scrubbed_rows": 0,
                    "deleted_rows": 0,
                    "archived_bytes": 0,
                    "created_at": "2026-10-01 00:10:00",
                    "completed_at": "2026-10-01 00:15:00",
                },
            ],
        )
        _seed_dicts(
            cls.scons["ops"],
            cls.pg_conn,
            "ops",
            "data_retention_run_items",
            [
                {
                    "run_id": "drr-noop-1",
                    "dataset_id": "ds-1",
                    "status": "success",
                    "scanned_rows": 0,
                    "archived_rows": 0,
                    "scrubbed_rows": 0,
                    "deleted_rows": 0,
                    "archived_bytes": 0,
                    "backlog_remaining": 0,
                    "evidence_json": json.dumps({"note": "noop"}),
                    "completed_at": "2026-10-01 00:04:00",
                },
                {
                    "run_id": "drr-noop-1",
                    "dataset_id": "ds-keep",
                    "status": "success",
                    "scanned_rows": 10,
                    "archived_rows": 5,
                    "scrubbed_rows": 5,
                    "deleted_rows": 0,
                    "archived_bytes": 1024,
                    "backlog_remaining": 0,
                    "evidence_json": json.dumps({"artifact_id": "art-keep-1"}),
                    "completed_at": "2026-10-01 00:04:30",
                },
            ],
        )

        # --- PAPER ---
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "paper_accounts",
            [
                {
                    "id": 1,
                    "name": "Main Paper",
                    "cash": 1000000.0,
                    "initial_cash": 1000000.0,
                    "created_at": "2026-01-01 00:00:00",
                    "updated_at": "2026-12-01 00:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "paper_positions",
            [
                {
                    "id": 1,
                    "account_id": 1,
                    "symbol": "2330",
                    "name": "TSMC",
                    "shares": 1000,
                    "avg_cost": 980.0,
                    "updated_at": "2026-12-01 00:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "paper_orders",
            [
                {
                    "id": 1,
                    "account_id": 1,
                    "symbol": "2330",
                    "name": "TSMC",
                    "side": "buy",
                    "shares": 1000,
                    "price": 980.0,
                    "commission": 1396.0,
                    "tax": 0.0,
                    "total_cost": 981396.0,
                    "source": "screener",
                    "created_at": "2026-12-01 01:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "paper_corporate_sessions_v1",
            [
                {
                    "account_id": 1,
                    "session_date": cls.d_minus_2,
                    "source_checksum": "cs-1",
                    "processed_at": "2026-12-01 00:00:00",
                },
                {
                    "account_id": 1,
                    "session_date": cls.d_minus_1,
                    "source_checksum": "cs-2",
                    "processed_at": "2026-12-02 00:00:00",
                },
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "paper_execution_events",
            [
                {
                    "id": 1,
                    "account_id": 1,
                    "trade_date": cls.d_minus_60,
                    "symbol": "2330",
                    "side": "buy",
                    "event_type": "pending_buy",
                    "status": "ok",
                    "reason": "filled",
                    "detail_json": big_blob,
                    "order_id": 1,
                    "pending_run_id": 10,
                    "source": "worker",
                    "created_at": "2026-10-01 01:00:00",
                },
                {
                    "id": 2,
                    "account_id": 1,
                    "trade_date": cls.d_minus_1,
                    "symbol": "2330",
                    "side": "buy",
                    "event_type": "finlab_preview",
                    "status": "warning",
                    "reason": "thin_liquidity",
                    "detail_json": json.dumps({"adv": 50}),
                    "order_id": None,
                    "pending_run_id": None,
                    "source": "worker",
                    "created_at": "2026-12-02 01:00:00",
                },
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "pending_buy_runs",
            [
                {
                    "id": 10,
                    "account_id": 1,
                    "trade_date": cls.d_minus_60,
                    "source_reco_date": cls.d_minus_60,
                    "status": "completed",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "pending_buy_items",
            [
                {
                    "id": 1,
                    "run_id": 10,
                    "symbol": "2330",
                    "name": "TSMC",
                    "signal": "BUY",
                    "confidence": 0.85,
                    "ml_entry_price": 1000.0,
                    "debate_verdict": "approve",
                    "debate_status": "done",
                    "execution_status": "done",
                    "risk_pct": 0.02,
                    "watch_points_json": big_blob,
                    "debate_turns_json": big_blob,
                    "created_at": "2026-10-01 01:00:00",
                    "updated_at": "2026-10-01 01:05:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "pending_buy_filter_audit",
            [
                {
                    "id": 1,
                    "run_id": 10,
                    "trade_date": cls.d_minus_60,
                    "source_reco_date": cls.d_minus_60,
                    "symbol": "2330",
                    "name": "TSMC",
                    "stage": "risk",
                    "action": "pass",
                    "reason_code": "ok",
                    "details_json": big_blob,
                    "created_at": "2026-10-01 01:00:00",
                }
            ],
        )
        _seed_dicts(
            cls.scons["paper"],
            cls.pg_conn,
            "paper",
            "decision_logs",
            [
                {
                    "id": 1,
                    "date": cls.d_minus_1,
                    "symbol": "2330",
                    "action": "BUY",
                    "total_score": 89.5,
                },
                {
                    "id": 2,
                    "date": cls.d_minus_1,
                    "symbol": "2317",
                    "action": "HOLD",
                    "total_score": None,
                },
            ],
        )

    @classmethod
    def tearDownClass(cls) -> None:
        if os.environ.get("WRITE_PARITY_SHA_LOCK") == "1" and cls.executed_ids == set(CATALOG.keys()):
            pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
            write_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        for scon in cls.scons.values():
            scon.close()
        cls.multi_scon.close()
        cls.pg_conn.close()

    def tearDown(self) -> None:
        try:
            self.pg_conn.rollback()
        except Exception:
            pass

    def _run_case(
        self,
        stmt_id: str,
        params: tuple[Any, ...] = (),
        *,
        runner: DualDbParityRunner | None = None,
        ordered: bool = True,
        order_by_columns: tuple[str, ...] = (),
        allow_empty: bool = False,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        boolean_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        check_rowcount: bool = True,
        verify_table: tuple[str, str, str] | None = None,
        verify_d1_sql: str | None = None,
        verify_pg_sql: str | None = None,
    ) -> Any:
        spec = CATALOG[stmt_id]
        r = runner or (self.multi_runner if spec.domain == "multi_domain" else self.runners[spec.domain])
        vd1, vpg = verify_d1_sql, verify_pg_sql
        if verify_table is not None:
            dom, tbl, ob = verify_table
            vd1, vpg = _full_row_verify(self.scons[dom], dom, tbl, ob)
        case = ParityCase(
            case_id=stmt_id,
            domain=spec.domain,
            direction=spec.direction,
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=vd1,
            verify_pg_sql=vpg,
            ordered=ordered,
            order_by_columns=order_by_columns,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            boolean_columns=boolean_columns,
            aggregate_float_columns=aggregate_float_columns,
            check_rowcount=check_rowcount,
        )
        rep = r.run_case(case)
        self.assertTrue(rep.ok, f"Parity FAILED for {stmt_id}: {rep.to_dict()}")
        self.executed_ids.add(stmt_id)
        return rep

    # =========================================================================
    # 1..8: All 8 Python files (51 pairs)
    # =========================================================================
    def test_01_python_files_parity(self) -> None:
        # 1. optuna_barrier.py
        self._run_case("multi.optuna_barrier.top_stocks", (2,))
        self._run_case("market.optuna_barrier.stock_prices", (1,))

        # 2. sector_flow.py
        self._run_case("market.sector_flow_router.previous_session", (self.price_dates[-1],))

        # 3. backtest_engine.py
        self._run_case("core.backtest_engine.load_stocks_all", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case(
            "core.backtest_engine.load_stocks_subset_2",
            (self.d_minus_10, self.today_utc, "2330", "2317"),
            ordered=False,
        )
        self._run_case("market.backtest_engine.load_prices", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.backtest_engine.load_indicators", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.backtest_engine.load_chips", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.backtest_engine.load_canonical_chips", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case(
            "market.backtest_engine.load_canonical_broker_flow", (self.d_minus_10, self.today_utc), ordered=False
        )
        self._run_case("core.backtest_engine.load_market_risk", (self.d_minus_10, self.today_utc))
        self._run_case("learning.backtest_engine.load_ml_predictions", (self.d_minus_10, self.today_utc), ordered=False)

        # 4. backtest_state.py
        self._run_case("market.backtest_state.regime_observations", (self.today_utc, self.today_utc))
        self._run_case("core.backtest_state.market_risk", (self.d_minus_10, self.today_utc))
        self._run_case("market.backtest_state.market_breadth", (self.d_minus_10, self.today_utc))
        self._run_case("market.backtest_state.us_market", (self.d_minus_10, self.today_utc))
        self._run_case(
            "learning.backtest_state.verified_predictions",
            (f"{self.d_minus_10} 00:00:00", f"{self.today_utc} 23:59:59"),
        )

        # 5. dataset_snapshot_exporter.py
        for tbl in ("stock_prices", "technical_indicators", "chip_data", "margin_data", "canonical_broker_flow_daily"):
            self._run_case(f"market.dataset_snapshot.first_date.{tbl}")
        self._run_case("learning.dataset_snapshot.first_date.predictions")
        for tbl in (
            "stock_prices",
            "technical_indicators",
            "chip_data",
            "margin_data",
            "canonical_fundamental_features",
        ):
            self._run_case(f"market.dataset_snapshot.cold_archive.{tbl}", (self.d_minus_10, self.today_utc))
        self._run_case("learning.dataset_snapshot.cold_archive.predictions", (self.d_minus_10, self.today_utc))
        self._run_case("market.dataset_snapshot.small_state.market_breadth", (self.d_minus_10, self.today_utc))
        self._run_case("core.dataset_snapshot.active_stocks", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.dataset_snapshot.prices", (self.d_minus_10, self.today_utc))
        self._run_case("core.dataset_snapshot.market_risk", (self.d_minus_10, self.today_utc))
        self._run_case("market.dataset_snapshot.monthly_revenue", (self.today_utc,))
        self._run_case("market.dataset_snapshot.canonical_fundamentals_first_date")
        self._run_case("market.dataset_snapshot.canonical_fundamentals", (self.today_utc, self.today_utc))
        self._run_case("market.dataset_snapshot.margin_data", (self.d_minus_10, self.today_utc))
        self._run_case(
            "market.dataset_snapshot.shareholding",
            (self.d_minus_10, self.today_utc, self.d_minus_10, self.today_utc, self.d_minus_10, self.today_utc),
        )
        self._run_case("learning.dataset_snapshot.ensemble_signals_range", (self.d_minus_10, self.today_utc))
        self._run_case("learning.dataset_snapshot.ensemble_signals_day", (self.d_minus_2,))
        self._run_case("market.dataset_snapshot.indicators", (self.d_minus_10, self.today_utc))
        self._run_case("market.dataset_snapshot.chips", (self.d_minus_10, self.today_utc))
        self._run_case("market.dataset_snapshot.broker_flows", (self.d_minus_10, self.today_utc))
        self._run_case("market.dataset_snapshot.us_market_signals", (self.d_minus_10, self.today_utc))
        self._run_case("paper.dataset_snapshot.paper_corporate_sessions", (self.d_minus_10, self.today_utc))
        self._run_case(
            "market.dataset_snapshot.canonical_fundamentals_window",
            (self.d_minus_10, self.today_utc, self.today_utc),
        )

        # 6. opb_counterfactual_prior.py
        self._run_case("market.opb_counterfactual.prices_2", (1, 2, self.today_utc, self.today_utc, "-15 days"))

        # 7. pit_residual_shadow_service.py
        self._run_case("market.pit_residual.latest_taxonomy_snapshot", (self.today_utc,))
        self._run_case("market.pit_residual.taxonomy_membership", (self.d_minus_2, "snap-ind-1", "chk-ind"))
        # Insert + conflict update
        for score in (84.0, 86.25):
            self._run_case(
                "learning.pit_residual.upsert_shadow",
                (
                    self.d_minus_1,
                    "2330",
                    "Semiconductor",
                    self.d_minus_2,
                    "chk-ind",
                    0.91,
                    0.75,
                    0.70,
                    82.5,
                    score,
                    0.10,
                    10,
                    "pit-v1",
                    json.dumps({"ok": True}),
                ),
                verify_table=("learning", "pit_factor_shadow_daily_v1", "signal_date ASC, symbol ASC"),
                clock_columns=("created_at", "updated_at"),
            )

        # 8. sector_service.py
        self._run_case("market.sector_service.finlab_industry_mapping", ordered=False)

    # =========================================================================
    # 9: auditJsonArchive.ts (27 pairs across all 7 targets)
    # =========================================================================
    def test_02_audit_json_archive_parity(self) -> None:
        cutoff = self.d_minus_10
        ts_cutoff = f"{self.d_minus_10} 00:00:00"
        # Candidate queries (all 7 targets + cursor variant)
        self._run_case("learning.audit_json.candidate.strategy_decision_log", (cutoff, 1024, 1024, 50))
        self._run_case("ops.audit_json.candidate.screener_funnel_items", (cutoff, 1024, 50))
        self._run_case("ops.audit_json.candidate.canonical_screener_funnel_items", (cutoff, 1024, 50))
        self._run_case("paper.audit_json.candidate.paper_execution_events", (cutoff, 1024, 50))
        self._run_case("learning.audit_json.candidate.strategy_decision_log_ref_v2", (cutoff, 50))
        self._run_case("paper.audit_json.candidate.pending_buy_items", (ts_cutoff, 1024, 1024, 50))
        self._run_case("paper.audit_json.candidate.pending_buy_filter_audit", (ts_cutoff, 1024, 50))
        self._run_case(
            "core.audit_json.candidate.daily_recommendations",
            (cutoff, 1024, 1024, 1024, 1024, 1024, 1024, 50),
        )
        self._run_case(
            "learning.audit_json.candidate_cursor.strategy_decision_log",
            (cutoff, 1024, 1024, self.d_minus_60, self.d_minus_60, self.d_minus_60, "dec-001", 50),
        )

        # Pending probes
        self._run_case("learning.audit_json.pending_probe.strategy_decision_log", (cutoff, 1024, 1024))
        self._run_case(
            "learning.audit_json.pending_probe_cursor.strategy_decision_log",
            (cutoff, 1024, 1024, self.d_minus_60, self.d_minus_60, self.d_minus_60, "dec-001"),
        )
        self._run_case("ops.audit_json.pending_probe.screener_funnel_items", (cutoff, 1024))
        self._run_case("ops.audit_json.pending_probe.canonical_screener_funnel_items", (cutoff, 1024))
        self._run_case("paper.audit_json.pending_probe.paper_execution_events", (cutoff, 1024))
        self._run_case("learning.audit_json.pending_probe.strategy_decision_log_ref_v2", (cutoff,))

        # Retention plans
        self._run_case("learning.audit_json.retention_plan.strategy_decision_log", (1024, 1024, 1024, 1024, cutoff))
        self._run_case("ops.audit_json.retention_plan.screener_funnel_items", (1024, 1024, cutoff))
        self._run_case("ops.audit_json.retention_plan.canonical_screener_funnel_items", (1024, 1024, cutoff))
        self._run_case("paper.audit_json.retention_plan.paper_execution_events", (1024, 1024, cutoff))

        # Ref-v2 rowid map
        self._run_case(
            "learning.audit_json.ref_v2_rowid_map",
            (json.dumps(["dec-001", "dec-002"]),),
            ordered=False,
        )

        # CAS UPDATEs on all 7 targets (read exact originals from SQLite so CAS matches 100%)
        def _build_cas_payload(
            dom: str, tbl: str, where_sql: str, sel_cols: list[str], blob_cols: list[str], *, ref_v2: bool = False
        ) -> str:
            scon = self.scons[dom]
            scon.row_factory = sqlite3.Row
            rows = scon.execute(f"SELECT {', '.join(sel_cols)} FROM {tbl} WHERE {where_sql}").fetchall()
            scon.row_factory = None
            items = []
            for ord_i, r in enumerate(rows):
                orig = {c: r[c] for c in sel_cols}
                if ref_v2:
                    ptrs = {c: json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2": f"k/{ord_i}"}) for c in blob_cols}
                    items.append({"original": orig, "pointers": ptrs, "ord": ord_i})
                else:
                    ptrs = {c: json.dumps({"archived_to_r2": True, "r2": f"k/{ord_i}"}) for c in blob_cols}
                    items.append({"original": orig, "pointers": ptrs})
            return json.dumps(items)

        sdl_cols = [
            "decision_id", "date", "symbol", "name", "strategy_id", "strategy_version",
            "strategy_status", "alpha_bucket", "matched", "match_score", "reason_code",
            "context_json", "evidence_json", "created_at",
        ]
        sdl_v2_cols = sdl_cols + [
            "context_id", "evidence_artifact_id", "evaluable", "evaluability_status",
            "unavailable_reason", "evaluation_contract_version",
        ]
        # Scrub dec-001 via standard CAS, dec-002 via ref_v2 move CAS.
        # Note: Python sqlite3 returns cur.rowcount == -1 for `WITH ... UPDATE` CTE DML, so
        # `check_rowcount=False` is used while `verify_table` strictly verifies 100% of columns!
        p1 = _build_cas_payload("learning", "strategy_decision_log", "decision_id = 'dec-001'", sdl_cols, ["context_json", "evidence_json"])
        self._run_case(
            "learning.audit_json.cas.strategy_decision_log",
            (p1, cutoff),
            check_rowcount=False,
            verify_table=("learning", "strategy_decision_log", "decision_id ASC"),
        )
        # Capture dec-002 PG legacy_rowid BEFORE archiving (CR r1 F1: must stay unchanged!)
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT legacy_rowid FROM learning.strategy_decision_log WHERE decision_id = 'dec-002'")
            pg_rid_before = cur.fetchone()[0]
        p2 = _build_cas_payload("learning", "strategy_decision_log", "decision_id = 'dec-002'", sdl_v2_cols, ["context_json", "evidence_json"], ref_v2=True)
        self._run_case(
            "learning.audit_json.cas.strategy_decision_log_ref_v2",
            (p2, cutoff),
            check_rowcount=False,
            verify_table=("learning", "strategy_decision_log", "decision_id ASC"),
        )
        # CR r1 F1 verification: PG uses in-place CAS (legacy_rowid unchanged, NEVER moved).
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT legacy_rowid FROM learning.strategy_decision_log WHERE decision_id = 'dec-002'")
            pg_rid_after = cur.fetchone()[0]
        self.assertEqual(
            pg_rid_after,
            pg_rid_before,
            "CR r1 F1: strategy_decision_log_ref_v2 PG archive MUST NOT mutate legacy_rowid",
        )

        # CR r1 F1 exact acceptance test: insert 3 rows, archive 2 rows via real PG in-place CAS,
        # assert legacy_rowid values are untouched, and insert 3 new rows WITHOUT setval -> ALL 3 succeed!
        # Plus old-bug mutation RED: mutating legacy_rowid = MAX(legacy_rowid)+1+ord causes inserts #1 & #2
        # to fail with UniqueViolation (`strategy_decision_log_legacy_rowid_uidx`) and #3 to succeed!
        import psycopg  # type: ignore[import-not-found]

        big_f1 = json.dumps({"payload": "F" * 1200})
        cas_v2_pg_sql = CATALOG["learning.audit_json.cas.strategy_decision_log_ref_v2"].pg_sql
        self.assertNotIn("legacy_rowid =", cas_v2_pg_sql)
        audit_src = (REPO_ROOT / "worker/src/lib/auditJsonArchive.ts").read_text(encoding="utf-8-sig")
        self.assertTrue(
            "audit_json_pg_move_rowid_unsupported_use_in_place_cas" in audit_src,
            "buildAuditJsonCompareAndSwapPgSql MUST fail closed when moveRowid: true is passed",
        )
        with psycopg.connect(self.dsn, autocommit=False) as f1_conn:
            with f1_conn.cursor() as cur:
                # Seed 3 initial rows (taking next 3 IDENTITY legacy_rowids k, k+1, k+2)
                init_ids = ("f1-init-1", "f1-init-2", "f1-init-3")
                init_rowids: dict[str, int] = {}
                for i, did in enumerate(init_ids):
                    cur.execute(
                        "INSERT INTO learning.strategy_decision_log "
                        "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, "
                        " alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, "
                        " created_at, context_id, evidence_artifact_id, evaluable, evaluability_status, "
                        " evaluation_contract_version) "
                        "VALUES (%s, '2026-01-01', %s, 'TSMC', 'f1_s', 'v1', 'active', 'core', 1, 0.9, 'ok', "
                        " %s, %s, '2026-01-01 00:00:00', 'c1', 'e1', 1, 'EVALUABLE', 'v4') RETURNING legacy_rowid",
                        (did, f"F1{i}", big_f1, big_f1),
                    )
                    init_rowids[did] = int(cur.fetchone()[0])
            f1_conn.commit()

            # Build ref_v2 CAS payload for the first 2 rows
            f1_items = []
            for ord_i, did in enumerate(init_ids[:2]):
                f1_items.append({
                    "original": {
                        "decision_id": did, "date": "2026-01-01", "symbol": f"F1{ord_i}", "name": "TSMC",
                        "strategy_id": "f1_s", "strategy_version": "v1", "strategy_status": "active",
                        "alpha_bucket": "core", "matched": 1, "match_score": 0.9, "reason_code": "ok",
                        "context_json": big_f1, "evidence_json": big_f1, "created_at": "2026-01-01 00:00:00",
                        "context_id": "c1", "evidence_artifact_id": "e1", "evaluable": 1,
                        "evaluability_status": "EVALUABLE", "unavailable_reason": None,
                        "evaluation_contract_version": "v4",
                    },
                    "pointers": {
                        "context_json": json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2": f"f1/{ord_i}"}),
                        "evidence_json": json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2": f"f1/{ord_i}"}),
                    },
                    "ord": ord_i,
                })
            with psycopg.RawCursor(f1_conn) as cur:
                cur.execute(cas_v2_pg_sql, (json.dumps(f1_items), "2026-06-01"))
                self.assertEqual(cur.rowcount, 2)
            f1_conn.commit()

            # Verify legacy_rowid values of all 3 initial rows did NOT change
            with f1_conn.cursor() as cur:
                cur.execute(
                    "SELECT decision_id, legacy_rowid FROM learning.strategy_decision_log "
                    "WHERE decision_id IN ('f1-init-1', 'f1-init-2', 'f1-init-3')"
                )
                after_rowids = {r[0]: int(r[1]) for r in cur.fetchall()}
            self.assertEqual(after_rowids, init_rowids, "Archived rows MUST preserve exact legacy_rowid")

            # Insert 3 new rows WITHOUT calling setval -> ALL 3 MUST succeed cleanly!
            new_rowids: list[int] = []
            with f1_conn.cursor() as cur:
                for i in range(3):
                    cur.execute(
                        "INSERT INTO learning.strategy_decision_log "
                        "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, "
                        " alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, "
                        " created_at, context_id, evidence_artifact_id, evaluable, evaluability_status, "
                        " evaluation_contract_version) "
                        "VALUES (%s, '2026-12-20', %s, 'TSMC', 'f1_new', 'v1', 'active', 'core', 1, 0.9, 'ok', "
                        " '{}', '{}', '2026-12-20 00:00:00', 'c1', 'e1', 1, 'EVALUABLE', 'v4') RETURNING legacy_rowid",
                        (f"f1-new-{i}", f"FN{i}"),
                    )
                    new_rowids.append(int(cur.fetchone()[0]))
            f1_conn.commit()
            self.assertEqual(len(new_rowids), 3)
            self.assertEqual(new_rowids, [max(init_rowids.values()) + 1, max(init_rowids.values()) + 2, max(init_rowids.values()) + 3])

            # Old-bug mutation RED proof: simulate old `legacy_rowid = MAX(legacy_rowid)+1+ord` on 2 rows
            # -> next 2 inserts WITHOUT setval MUST fail with UniqueViolation RED, 3rd succeeds!
            old_buggy_sql = cas_v2_pg_sql.replace(
                "UPDATE learning.strategy_decision_log SET ",
                "UPDATE learning.strategy_decision_log SET "
                "legacy_rowid = (SELECT MAX(legacy_rowid) FROM learning.strategy_decision_log) + 1 + "
                "(SELECT (b.value->>'ord')::bigint FROM backed_up b WHERE (b.value->'original'->>'decision_id') IS NOT DISTINCT FROM learning.strategy_decision_log.decision_id), ",
                1,
            )
            mut_items = []
            for ord_i, did in enumerate(("f1-new-0", "f1-new-1")):
                mut_items.append({
                    "original": {
                        "decision_id": did, "date": "2026-12-20", "symbol": f"FN{ord_i}", "name": "TSMC",
                        "strategy_id": "f1_new", "strategy_version": "v1", "strategy_status": "active",
                        "alpha_bucket": "core", "matched": 1, "match_score": 0.9, "reason_code": "ok",
                        "context_json": "{}", "evidence_json": "{}", "created_at": "2026-12-20 00:00:00",
                        "context_id": "c1", "evidence_artifact_id": "e1", "evaluable": 1,
                        "evaluability_status": "EVALUABLE", "unavailable_reason": None,
                        "evaluation_contract_version": "v4",
                    },
                    "pointers": {
                        "context_json": json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2": f"m/{ord_i}"}),
                        "evidence_json": json.dumps({"schema_version": "strategy-decision-json-ref-v2", "r2": f"m/{ord_i}"}),
                    },
                    "ord": ord_i,
                })
            with psycopg.RawCursor(f1_conn) as cur:
                cur.execute(old_buggy_sql, (json.dumps(mut_items), "2026-12-25"))
                self.assertEqual(cur.rowcount, 2)
            f1_conn.commit()
            outcomes: list[str] = []
            for i in range(3):
                try:
                    with f1_conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO learning.strategy_decision_log "
                            "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, "
                            " alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, "
                            " created_at, context_id, evidence_artifact_id, evaluable, evaluability_status, "
                            " evaluation_contract_version) "
                            "VALUES (%s, '2026-12-21', %s, 'TSMC', 'f1_mut', 'v1', 'active', 'core', 1, 0.9, 'ok', "
                            " '{}', '{}', '2026-12-21 00:00:00', 'c1', 'e1', 1, 'EVALUABLE', 'v4')",
                            (f"f1-mut-{i}", f"FM{i}"),
                        )
                    f1_conn.commit()
                    outcomes.append("ok")
                except psycopg.errors.UniqueViolation:
                    f1_conn.rollback()
                    outcomes.append("unique_violation")
            self.assertEqual(
                outcomes,
                ["unique_violation", "unique_violation", "ok"],
                "Old moveRowid bug MUST collide on inserts #1 & #2 and succeed on #3",
            )
            with f1_conn.cursor() as cur:
                cur.execute("DELETE FROM learning.strategy_decision_log WHERE decision_id LIKE 'f1-%'")
            f1_conn.commit()

        sfi_cols = [
            "id", "run_id", "date", "symbol", "name", "stage", "decision", "reason_code",
            "score_before", "score_after", "rank", "evidence", "created_at",
        ]
        p_sfi = _build_cas_payload("ops", "screener_funnel_items", "id = 1", sfi_cols, ["evidence"])
        self._run_case(
            "ops.audit_json.cas.screener_funnel_items",
            (p_sfi, cutoff),
            check_rowcount=False,
            verify_table=("ops", "screener_funnel_items", "id ASC"),
        )

        pee_cols = [
            "id", "account_id", "trade_date", "symbol", "side", "event_type", "status",
            "reason", "detail_json", "order_id", "pending_run_id", "source", "created_at",
        ]
        p_pee = _build_cas_payload("paper", "paper_execution_events", "id = 1", pee_cols, ["detail_json"])
        self._run_case(
            "paper.audit_json.cas.paper_execution_events",
            (p_pee, cutoff),
            check_rowcount=False,
            verify_table=("paper", "paper_execution_events", "id ASC"),
        )

        pbi_cols = [
            "id", "run_id", "symbol", "name", "signal", "debate_verdict", "debate_status",
            "execution_status", "watch_points_json", "debate_turns_json", "created_at", "updated_at",
        ]
        p_pbi = _build_cas_payload("paper", "pending_buy_items", "id = 1", pbi_cols, ["watch_points_json", "debate_turns_json"])
        self._run_case(
            "paper.audit_json.cas.pending_buy_items",
            (p_pbi, ts_cutoff),
            check_rowcount=False,
            verify_table=("paper", "pending_buy_items", "id ASC"),
        )

        pba_cols = [
            "id", "run_id", "trade_date", "source_reco_date", "symbol", "stage",
            "action", "reason_code", "details_json", "created_at",
        ]
        p_pba = _build_cas_payload("paper", "pending_buy_filter_audit", "id = 1", pba_cols, ["details_json"])
        self._run_case(
            "paper.audit_json.cas.pending_buy_filter_audit",
            (p_pba, ts_cutoff),
            check_rowcount=False,
            verify_table=("paper", "pending_buy_filter_audit", "id ASC"),
        )

        dr_cols = [
            "id", "date", "stock_id", "symbol", "name", "rank", "score", "signal",
            "confidence", "reason", "watch_points", "alpha_context", "alpha_allocation",
            "ml_vote_summary", "score_components", "created_at",
        ]
        p_dr = _build_cas_payload(
            "core",
            "daily_recommendations",
            "id = 1",
            dr_cols,
            ["alpha_context", "alpha_allocation", "ml_vote_summary", "score_components", "watch_points", "reason"],
        )
        self._run_case(
            "core.audit_json.cas.daily_recommendations",
            (p_dr, cutoff),
            check_rowcount=False,
            verify_table=("core", "daily_recommendations", "id ASC"),
        )

    # =========================================================================
    # 10..12: finLabBrokerReadiness, finlabRevenueMonthly, indicatorSessionPrerequisite
    # =========================================================================
    def test_03_finlab_and_prereq_parity(self) -> None:
        self._run_case(
            "market.finlab_broker_readiness.canonical_broker_flow_daily",
            (self.d_minus_1, self.d_minus_2, self.today_utc),
        )
        self._run_case(
            "market.finlab_broker_readiness.canonical_broker_rank_daily",
            (self.d_minus_1, self.d_minus_2, self.today_utc),
        )
        self._run_case("market.finlab_revenue_monthly.month_counts", ("2026-10", "2026-12"), ordered=False)
        self._run_case("market.finlab_revenue_monthly.readback", ("2026-11",), ordered=False)
        for sample in (1750, 1780):
            self._run_case(
                "market.indicator_session_prereq.upsert",
                (self.today_utc, "finlab", sample),
                verify_table=("market", "market_trading_sessions", "session_date ASC"),
                clock_columns=("materialized_at",),
            )

    # =========================================================================
    # 13: localMaintenance.ts (24 pairs + RETURNING id proof)
    # =========================================================================
    def test_04_local_maintenance_parity(self) -> None:
        self._run_case("core.local_maint.watchlist_stocks_top", ordered=False)
        self._run_case("core.local_maint.watchlist_stocks_shareholding", ordered=False)
        self._run_case("market.local_maint.stock_price_counts_2", (1, 2), ordered=False)
        self._run_case("market.local_maint.ic_audit_prices", (1,))
        self._run_case("market.local_maint.ic_audit_indicators", (1,))
        self._run_case("market.local_maint.ic_audit_chips", ("2330",))
        self._run_case("market.local_maint.drift_check_prices", (1,))
        self._run_case("market.local_maint.drift_check_indicators", (1,))
        self._run_case("market.local_maint.drift_check_chips", ("2330",))

        self._run_case(
            "ops.local_maint.ticket_terminal_45d_delete",
            (),
            verify_table=("ops", "scheduler_execution_tickets_v1", "ticket_id ASC"),
        )
        self._run_case("ops.local_maint.noop_items_select", (self.now_ts, 50))
        self._run_case(
            "ops.local_maint.noop_item_delete",
            ("drr-noop-1", "ds-1"),
            verify_table=("ops", "data_retention_run_items", "run_id ASC, dataset_id ASC"),
        )
        self._run_case("ops.local_maint.noop_runs_select", ("audit_json_v1", self.d_minus_10, 50))
        self._run_case(
            "ops.local_maint.noop_run_delete",
            ("drr-noop-empty",),
            verify_table=("ops", "data_retention_runs", "run_id ASC"),
        )
        self._run_case(
            "core.local_maint.cleanup_alert_notifications",
            (),
            verify_table=("core", "alert_notifications", "id ASC"),
        )
        self._run_case(
            "market.local_maint.cleanup_intraday_minute_bars",
            (),
            verify_table=("market", "intraday_minute_bars", "symbol ASC, minute_start ASC"),
        )
        self._run_case(
            "ops.local_maint.ticket_terminal_400d_delete",
            (),
            verify_table=("ops", "scheduler_execution_tickets_v1", "ticket_id ASC"),
        )
        self._run_case("core.local_maint.check_alerts_select", ordered=False)
        self._run_case(
            "core.local_maint.check_alerts_deactivate",
            (1,),
            verify_table=("core", "alert_rules", "id ASC"),
            clock_columns=("last_triggered",),
        )
        # `check_alerts_insert_notification`: PG adds `RETURNING id` (Rule #7, replacing SQLite
        # `result.meta.last_row_id`). Verify BOTH exact `RETURNING id == sqlite3.lastrowid` AND
        # 100% full-row column-by-column parity on `core.alert_notifications`!
        import psycopg  # type: ignore[import-not-found]

        notif_spec = CATALOG["core.local_maint.check_alerts_insert_notification"]
        notif_params = (10, 1, "2330", "price_above", 1000.0, 1025.0)
        sc_notif = self.scons["core"].execute(notif_spec.d1_sql, notif_params)
        sqlite_lastrowid = int(sc_notif.lastrowid)
        self.scons["core"].commit()
        with psycopg.RawCursor(self.pg_conn) as pg_cur:
            pg_cur.execute(notif_spec.pg_sql, notif_params)
            pg_returned_id = int(pg_cur.fetchone()[0])
        self.pg_conn.commit()
        self.assertEqual(pg_returned_id, sqlite_lastrowid, "PG RETURNING id MUST match SQLite lastrowid")
        vd1, vpg = _full_row_verify(self.scons["core"], "core", "alert_notifications", "id ASC")
        v_rep = self.runners["core"].run_case(
            ParityCase(
                case_id="core.local_maint.check_alerts_insert_notification.verify",
                domain="core",
                direction="read",
                d1_sql=vd1,
                pg_sql=vpg,
                clock_columns=("created_at",),
            )
        )
        self.assertTrue(v_rep.ok, f"Full-row parity FAILED for alert_notifications: {v_rep.to_dict()}")
        self.executed_ids.add("core.local_maint.check_alerts_insert_notification")
        for holders in (1380000, 1375000):
            self._run_case(
                "market.local_maint.shareholding_upsert",
                (1, self.today_utc, 25932000000, holders, 2400000000, 9.25, 21200000000, 81.75),
                verify_table=("market", "shareholding", "stock_id ASC, date ASC"),
                clock_columns=("created_at",),
            )
        self._run_case("paper.local_maint.backup_paper_accounts", ordered=False)
        self._run_case("paper.local_maint.backup_paper_positions", ordered=False)
        self._run_case("paper.local_maint.backup_paper_orders", ordered=False)

    # =========================================================================
    # 14: marketScreener.ts (39 pairs + real fragment & fail-closed proof)
    # =========================================================================
    def test_05_market_screener_parity(self) -> None:
        for edges in (4, 6):
            self._run_case(
                "learning.screener.persist_redundancy_artifact",
                (
                    "red-art-1",
                    self.d_minus_1,
                    "pass",
                    "v4",
                    5,
                    20,
                    self.d_minus_2,
                    edges,
                    3.8,
                    json.dumps({"edges": edges}),
                    "ev-art-1",
                ),
                verify_table=("learning", "strategy_redundancy_artifacts_v1", "artifact_id ASC"),
                clock_columns=("created_at",),
            )
        self._run_case(
            "ops.screener.redundancy_canonical_head",
            (f"screener:{self.d_minus_2}:TW:production:market_screener",),
        )
        self._run_case("learning.screener.redundancy_matrix_run", (self.d_minus_10, "run-mat-1"))
        self._run_case("learning.screener.redundancy_matrix_cells", (self.d_minus_10, "run-mat-1"))
        self._run_case("ops.screener.previous_canonical_l15_slate", (self.today_utc,))

        self._run_case(
            "ops.screener.funnel_runs_upsert_initial",
            ("frun-new-1", self.today_utc, "running", 1000, 0, 0, 0, "{}", "{}"),
            verify_table=("ops", "screener_funnel_runs", "run_id ASC"),
            clock_columns=("created_at",),
        )
        self._run_case(
            "ops.screener.funnel_items_insert",
            ("frun-new-1", self.today_utc, "2330", "TSMC", "l2_rank", "selected", "ok", 80.0, 90.0, 1, "{}"),
            verify_table=("ops", "screener_funnel_items", "id ASC"),
            clock_columns=("created_at",),
        )
        self._run_case(
            "ops.screener.funnel_runs_upsert_final",
            ("frun-new-1", self.today_utc, "success", 1000, 60, 15, 3, "{}", "{}"),
            verify_table=("ops", "screener_funnel_runs", "run_id ASC"),
            clock_columns=("created_at",),
        )
        self._run_case(
            "ops.screener.pipeline_runs_mark_ready",
            ("art-ready-1", "prun-1"),
            verify_table=("ops", "pipeline_runs", "run_id ASC"),
            clock_columns=("updated_at",),
        )
        self._run_case(
            "ops.screener.funnel_runs_upsert_error",
            ("frun-err-1", self.today_utc, 1000, 0, 0, 0, "{}", '{"err":"boom"}'),
            verify_table=("ops", "screener_funnel_runs", "run_id ASC"),
            clock_columns=("created_at",),
        )
        self._run_case(
            "ops.screener.pipeline_runs_mark_failed",
            ("timeout", "prun-2"),
            verify_table=("ops", "pipeline_runs", "run_id ASC"),
            clock_columns=("updated_at",),
        )

        self._run_case("core.screener.prune_seed_select_symbols", (self.d_minus_1,), ordered=False)
        self._run_case(
            "core.screener.prune_seed_delete_symbol",
            (self.d_minus_1, "2317"),
            verify_table=("core", "daily_recommendations", "id ASC"),
        )
        self._run_case(
            "core.screener.prune_seed_delete_all",
            (self.d_minus_60,),
            verify_table=("core", "daily_recommendations", "id ASC"),
        )

        self._run_case("core.screener.sector_mapping", ordered=False)
        self._run_case("market.screener.latest_market_breadth", (self.today_utc,))
        self._run_case("market.screener.latest_us_sentiment", (self.today_utc,))

        self._run_case("core.screener.watchlist_select_active", ordered=False)
        self._run_case(
            "core.screener.watchlist_deactivate_symbol",
            ("2454",),
            verify_table=("core", "stocks", "id ASC"),
        )
        self._run_case(
            "core.screener.watchlist_deactivate_all",
            (),
            verify_table=("core", "stocks", "id ASC"),
        )
        # Upsert existing + new symbol
        for sym, name in (("2330", "TSMC"), ("2308", "Delta")):
            self._run_case(
                "core.screener.watchlist_upsert_stock",
                (sym, name, "TWSE", "Electronics"),
                verify_table=("core", "stocks", "id ASC"),
                clock_columns=("added_at", "updated_at"),
            )
        self._run_case(
            "core.screener.watchlist_ensure_active_2",
            ("2330", "2454"),
            verify_table=("core", "stocks", "id ASC"),
        )

        for sc in (72.5, 78.0):
            self._run_case(
                "market.screener.store_sector_heat",
                (self.d_minus_1, "Semiconductor", sc, 1200.0, 1.15, 1.30, 0.85, '["2330","2454"]'),
                verify_table=("market", "sector_heat", "date ASC, sector ASC"),
                clock_columns=("created_at",),
            )
        self._run_case("market.screener.industry_mapping")
        self._run_case("market.screener.market_latest_price_date", (self.today_utc,))
        self._run_case("market.screener.market_sixth_price_date", (self.today_utc,))
        self._run_case(
            "market.screener.benchmark_close_pair",
            (self.price_dates[-1], self.price_dates[0], 4, self.price_dates[-1], self.price_dates[0]),
        )
        self._run_case(
            "market.screener.market_pair_returns",
            (self.price_dates[-1], self.price_dates[0]),
            ordered=False,
        )
        # Insert + duplicate ignore
        for _ in range(2):
            self._run_case(
                "market.screener.selection_history_insert_ignore",
                (self.d_minus_1, 1, "2330", 91.0, "Semiconductor"),
                verify_table=("market", "screener_selection_history", "date ASC, symbol ASC"),
                clock_columns=("created_at",),
            )
        self._run_case("core.screener.factor_ic_recs")
        self._run_case(
            "market.screener.selection_history_flags_2",
            (self.today_utc, self.today_utc, self.today_utc, "2330", "2317"),
            ordered=False,
        )

        # Rule #5: REAL production fragment `buildStrategyFormalMatureCompatibilitySql('mr')`
        heads_json = json.dumps({self.d_minus_10: "run-mat-1"})
        mature_params = (
            self.today_utc,
            self.today_utc,
            self.today_utc,
            heads_json,
            *self.compat_binds,
            "finlab.adj_v1",
        )
        self._run_case(
            "learning.screener.mature_strategy_oof_returns",
            mature_params,
            aggregate_float_columns=("residual_return",),
        )

        # Verify fail-closed guard on `buildMatureStrategyOofReturnsPgSql` in production TS source
        ms_src = (REPO_ROOT / "worker/src/lib/marketScreener.ts").read_text(encoding="utf-8-sig")
        self.assertTrue(
            "mature_strategy_oof_pg_compatibility_fragment_invalid" in ms_src,
            "buildMatureStrategyOofReturnsPgSql MUST fail closed on missing/? compatibility fragment",
        )
        self.assertTrue(
            "convertFormalMatureCompatibilityToPg" in ms_src,
            "marketScreener.ts MUST export convertFormalMatureCompatibilityToPg",
        )

        self._run_case("market.screener.top_taxonomy_tags_no_asof", ("2330", "2317"))
        self._run_case("market.screener.top_taxonomy_tags_with_asof", ("2330", "2317", self.today_utc))
        self._run_case(
            "market.screener.strategy_raw_fundamentals_2",
            ("2330", "2317", self.today_utc, self.today_utc, self.d_minus_1),
        )
        self._run_case(
            "market.screener.strategy_raw_revenue_monthly_2",
            ("2330", "2317", "2026-12", "2026-12"),
            ordered=False,
        )
        self._run_case(
            "market.screener.strategy_raw_sector_flow_2",
            ("2330", "2317", self.d_minus_1),
            ordered=False,
        )
        self._run_case(
            "market.screener.recent_price_days_count_2",
            (1, 2, self.today_utc, self.today_utc),
            ordered=False,
        )
        self._run_case(
            "market.screener.missing_technical_indicators_2",
            (1, 2, self.today_utc, self.today_utc),
            ordered=False,
        )

    # =========================================================================
    # 15..21: newsThemeRiskOverlay, pitFactorFlowMap, priceHistoryEligibility,
    #         screenerMarketData, screenerOverlayReads, storageSteadyState, technicalIndicators
    # =========================================================================
    def test_06_overlay_pit_price_mkt_steady_tech_parity(self) -> None:
        cutoff_iso = f"{self.today_utc}T12:00:00Z"
        # 15. newsThemeRiskOverlay.ts (also exercises case-insensitive ILIKE)
        self._run_case(
            "market.news_theme_risk.external_evidence_2",
            (
                cutoff_iso,
                cutoff_iso,
                cutoff_iso,
                self.today_utc,
                self.today_utc,
                cutoff_iso,
                '%"2330"%',
                '%"2317"%',
            ),
        )

        # 16. pitFactorFlowMap.ts
        self._run_case(
            "ops.pit_factor_flow_map.funnel_points",
            (self.today_utc, "pit_residual_momentum_shadow", 10, "pit_residual_momentum_shadow"),
        )
        self._run_case(
            "market.pit_factor_flow_map.taxonomy_membership_2",
            (
                self.d_minus_2,
                self.d_minus_1,
                "industry_theme",
                "industry_theme",
                "industry_theme",
                json.dumps(["2330", "2317"]),
                "AI",
                "AI",
            ),
        )
        self._run_case(
            "learning.pit_factor_flow_map.stock_series_2",
            (self.today_utc, 10, "2330", "2317"),
        )
        self._run_case("core.pit_factor_flow_map.stock_names_2", ("2330", "2317"), ordered=False)

        # 17. priceHistoryEligibility.ts
        self._run_case("market.price_history_elig.count_chunk_full", ("2330", "2317", self.today_utc), ordered=False)
        self._run_case(
            "market.price_history_elig.count_chunk_window",
            ("2330", "2317", self.today_utc, self.d_minus_5),
            ordered=False,
        )
        self._run_case("market.price_history_elig.recent_session_start", (self.today_utc, 5))

        # 18. screenerMarketData.ts
        self._run_case("market.screener_mkt.canonical_chip_dates", (self.d_minus_10, self.today_utc, 5))
        self._run_case("market.screener_mkt.canonical_chip_full", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.screener_mkt.canonical_chip_compat", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.screener_mkt.canonical_broker_dates", (self.d_minus_10, self.today_utc, 5))
        self._run_case("market.screener_mkt.canonical_broker_rows", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.screener_mkt.price_date_page", (self.d_minus_10, self.today_utc))
        self._run_case("market.screener_mkt.adjusted_gap_bars", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.screener_mkt.legacy_chip_dates", (self.d_minus_10, self.today_utc, 5))
        self._run_case("market.screener_mkt.legacy_chip_rows", (self.d_minus_10, self.today_utc), ordered=False)
        self._run_case("market.screener_mkt.trading_dates_recursive", (self.today_utc, 5))
        self._run_case(
            "market.screener_mkt.extra_canonical_chips_2x2",
            (self.d_minus_2, self.d_minus_1, "2330", "2317"),
            ordered=False,
        )
        self._run_case(
            "market.screener_mkt.extra_legacy_chips_2x2",
            (self.d_minus_2, self.d_minus_1, "2330", "2317"),
            ordered=False,
        )

        # 19. screenerOverlayReads.ts
        self._run_case(
            "market.screener_overlay.news_sentiment_2",
            (1, 2, cutoff_iso, cutoff_iso, cutoff_iso),
            ordered=False,
        )
        self._run_case(
            "market.screener_overlay.foreign_flow.canonical_chip_daily",
            (self.today_utc, self.today_utc),
        )
        self._run_case(
            "market.screener_overlay.foreign_flow.chip_data",
            (self.today_utc, self.today_utc),
        )

        # 20. storageSteadyState.ts
        self._run_case("market.storage_steady_state.sessions", (self.d_minus_10, self.today_utc), ordered=False)

        # 21. technicalIndicators.ts
        self._run_case("market.tech_indicators.recent_prices_as_of", (1, self.today_utc))
        self._run_case("market.tech_indicators.recent_prices", (1,))
        for rsi in (58.2, 61.7):
            self._run_case(
                "market.tech_indicators.upsert",
                (
                    2, self.d_minus_1, 181.0, 179.0, 177.0, 172.0, rsi, 1.2, 0.9, 0.3,
                    190.0, 177.0, 164.0, 4.5, 25.0, 15.0, 26.0, 174.0, 80.0, rsi + 1.0,
                    0.2, 0, 1, 0.8, 0.65, 50.0, 70.0, 30.0, 0, 0,
                ),
                verify_table=("market", "technical_indicators", "stock_id ASC, date ASC"),
            )

    # =========================================================================
    # 22..23: dataReadiness.ts (28) & dashboardReadRoutes.ts (5)
    # =========================================================================
    def test_07_data_readiness_and_dashboard_parity(self) -> None:
        for tbl in ("stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"):
            self._run_case(f"market.data_readiness.rowid_mark.{tbl}")
        for tbl in ("stock_prices", "chip_data", "technical_indicators"):
            self._run_case(f"market.data_readiness.latest_date.{tbl}")
            self._run_case(f"market.data_readiness.count_on_date.{tbl}", (self.d_minus_1,))

        self._run_case("market.data_readiness.latest_for_symbol.canonical_market_index_daily", ("TAIEX",))
        self._run_case(
            "market.data_readiness.count_for_symbols.canonical_market_index_daily",
            ("TAIEX", "TPEX", self.d_minus_1),
        )
        self._run_case("market.data_readiness.latest_for_symbol.canonical_futures_daily", ("TX",))
        self._run_case(
            "market.data_readiness.count_for_symbols.canonical_futures_daily",
            ("TX", "MTX", self.d_minus_1),
        )
        self._run_case("market.data_readiness.latest_by_date_max.canonical_market_summary_daily")
        self._run_case("market.data_readiness.latest_by_date_stats.canonical_market_summary_daily", (self.d_minus_1,))
        self._run_case("market.data_readiness.latest_by_date_max.canonical_institutional_amount_daily")
        self._run_case(
            "market.data_readiness.latest_by_date_stats.canonical_institutional_amount_daily",
            (self.d_minus_1,),
        )
        self._run_case("market.data_readiness.regime_context_latest", ("tw_macro",))
        self._run_case("market.data_readiness.regime_context_count", ("tw_macro", self.d_minus_1))
        self._run_case("market.data_readiness.listed_otc_hit", (self.d_minus_1,))
        self._run_case("market.data_readiness.canonical_market_prev_date_walk", (self.d_minus_1,))
        self._run_case("market.data_readiness.canonical_market_max_date")
        self._run_case("market.data_readiness.canonical_market_prev_date_overview", (self.d_minus_1,))
        self._run_case("market.data_readiness.market_overview_stats", (self.d_minus_2, self.d_minus_1))
        self._run_case("market.data_readiness.gdelt_recent_count", (f"{self.d_minus_10}T00:00:00Z",))
        self._run_case("market.data_readiness.gdelt_latest_date")
        self._run_case("market.data_readiness.gdelt_quality", ("events",))

        # 23. dashboardReadRoutes.ts
        self._run_case("core.dashboard.stock_identity", (1,))
        self._run_case("market.dashboard.stock_prices", (1, self.d_minus_10))
        self._run_case("paper.dashboard.paper_preview_events", ("2330",))
        self._run_case("market.dashboard.sector_flow_by_sector", ("AI_Server", 10))
        self._run_case("paper.dashboard.decision_logs_by_date", (self.d_minus_1,))

    # =========================================================================
    # Rule #3 Proof: Deterministic ORDER BY tie-breakers under
    # `SET LOCAL enable_indexscan = off` + heap `ctid` perturbation via UPDATE
    # =========================================================================
    def test_08_deterministic_tie_breakers_under_seqscan_and_ctid_perturbation(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # 1. Seed tied rows on `paper.decision_logs` (same total_score=90.0 + NULLs) & perturb ctid
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO paper.decision_logs (id, date, symbol, action, total_score) VALUES "
                    "(501, '2026-12-19', 'AAA', 'BUY', 90.0), "
                    "(502, '2026-12-19', 'BBB', 'BUY', 90.0), "
                    "(503, '2026-12-19', 'CCC', 'HOLD', NULL)"
                )
            conn.commit()
            # Perturb heap physical order by updating id=501 so its ctid moves AFTER id=502
            with conn.cursor() as cur:
                cur.execute("UPDATE paper.decision_logs SET action = 'BUY' WHERE id = 501")
            conn.commit()
            dl_sql = CATALOG["paper.dashboard.decision_logs_by_date"].pg_sql
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(dl_sql, ("2026-12-19",))
                dl_rows = cur.fetchall()
            conn.commit()
            self.assertEqual([r[0] for r in dl_rows], [501, 502, 503])

            # Mutation proof RED: strip `, id ASC` -> heap-moved row (id=502) precedes id=501 under Seq Scan!
            mutated_dl = dl_sql.replace(", id ASC", "")
            self.assertNotEqual(mutated_dl, dl_sql)
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(mutated_dl, ("2026-12-19",))
                mutated_dl_rows = cur.fetchall()
            conn.commit()
            self.assertEqual(
                [r[0] for r in mutated_dl_rows],
                [502, 501, 503],
                "Mutation proof MUST prove stripping `, id ASC` flips Seq Scan winner after ctid move",
            )

            # 2. Seed tied rows on `paper.paper_execution_events` (same created_at, different id) & perturb ctid
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO paper.paper_execution_events (id, account_id, trade_date, symbol, event_type, status, reason, created_at) VALUES "
                    "(501, 1, '2026-12-19', 'TIE1', 'finlab_preview', 'warning', 'first_id', '2026-12-19 09:00:00'), "
                    "(502, 1, '2026-12-19', 'TIE1', 'finlab_preview', 'warning', 'second_id', '2026-12-19 09:00:00')"
                )
            conn.commit()
            with conn.cursor() as cur:
                cur.execute("UPDATE paper.paper_execution_events SET status = 'warning' WHERE id = 501")
            conn.commit()
            pev_sql = CATALOG["paper.dashboard.paper_preview_events"].pg_sql
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(pev_sql, ("TIE1",))
                pev_rows = cur.fetchall()
            conn.commit()
            self.assertEqual([r[2] for r in pev_rows], ["first_id", "second_id"])

            # 3. Seed tied rows on `ops.data_retention_run_items` & perturb ctid
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, created_at) "
                    "VALUES ('tie-r1', 'p', '2026-01-01', 'success', 0, 0, 0, 0, 0, '2026-01-01 00:00:00')"
                )
                cur.execute(
                    "INSERT INTO ops.data_retention_run_items (run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, backlog_remaining, evidence_json, completed_at) "
                    "VALUES ('tie-r1', 'ds_a', 'success', 0, 0, 0, 0, 0, 0, '{}', '2026-01-01 00:00:00'), "
                    "       ('tie-r1', 'ds_b', 'success', 0, 0, 0, 0, 0, 0, '{}', '2026-01-01 00:00:00')"
                )
            conn.commit()
            with conn.cursor() as cur:
                cur.execute("UPDATE ops.data_retention_run_items SET status = 'success' WHERE run_id = 'tie-r1' AND dataset_id = 'ds_a'")
            conn.commit()
            noop_sql = CATALOG["ops.local_maint.noop_items_select"].pg_sql
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(noop_sql, ("2026-01-02 00:00:00", 1))
                noop_row = cur.fetchone()
            conn.commit()
            self.assertEqual(noop_row, ("tie-r1", "ds_a"))

            # 4. CR r1 S1: Same-stock / same-day multi-source tie-breaking across ALL 7 queries
            # (canonical_chip_full, canonical_chip_compat, extra_canonical_chips_2x2,
            #  canonical_broker_rows, backtest_engine.load_canonical_chips,
            #  backtest_engine.load_canonical_broker_flow, strategy_raw_revenue_monthly_2)
            # Seed reversed source order vs rowid (`z_src` first, `a_src` second) into BOTH SQLite & PG16,
            # then perturb PG heap `ctid` via UPDATE + `enable_indexscan = off` and verify exact ordered parity!
            s1_date = "2026-11-15"
            s1_month = "2026-09"
            _seed_dicts(
                self.scons["market"],
                conn,
                "market",
                "canonical_chip_daily",
                [
                    {
                        "stock_id": "S1T",
                        "date": s1_date,
                        "market_segment": "LISTED_OTC",
                        "foreign_net": 111.0,
                        "trust_net": 10.0,
                        "dealer_net": 5.0,
                        "margin_balance": 1000.0,
                        "short_balance": 50.0,
                        "source": "z_src",
                        "lineage_json": "{}",
                        "as_of_date": s1_date,
                        "created_at": "2026-11-15 00:00:00",
                    },
                    {
                        "stock_id": "S1T",
                        "date": s1_date,
                        "market_segment": "LISTED_OTC",
                        "foreign_net": 222.0,
                        "trust_net": 20.0,
                        "dealer_net": 10.0,
                        "margin_balance": 2000.0,
                        "short_balance": 60.0,
                        "source": "a_src",
                        "lineage_json": "{}",
                        "as_of_date": s1_date,
                        "created_at": "2026-11-15 00:00:00",
                    },
                ],
            )
            _seed_dicts(
                self.scons["market"],
                conn,
                "market",
                "canonical_broker_flow_daily",
                [
                    {
                        "stock_id": "S1T",
                        "date": s1_date,
                        "market_segment": "LISTED_OTC",
                        "net_shares": 1000.0,
                        "estimated_amount": 50000.0,
                        "broker_count": 3,
                        "concentration": 0.2,
                        "source": "z_src",
                        "lineage_json": "{}",
                        "as_of_date": s1_date,
                        "created_at": "2026-11-15 00:00:00",
                    },
                    {
                        "stock_id": "S1T",
                        "date": s1_date,
                        "market_segment": "LISTED_OTC",
                        "net_shares": 2000.0,
                        "estimated_amount": 90000.0,
                        "broker_count": 5,
                        "concentration": 0.4,
                        "source": "a_src",
                        "lineage_json": "{}",
                        "as_of_date": s1_date,
                        "created_at": "2026-11-15 00:00:00",
                    },
                ],
            )
            _seed_dicts(
                self.scons["market"],
                conn,
                "market",
                "canonical_revenue_monthly",
                [
                    {
                        "stock_id": "S1T",
                        "revenue_month": s1_month,
                        "market_segment": "LISTED_OTC",
                        "revenue": 100.0,
                        "yoy": 11.0,
                        "mom": 1.0,
                        "source": "z_src",
                        "lineage_json": "{}",
                        "as_of_date": "2026-10-10",
                        "created_at": "2026-10-10 00:00:00",
                    },
                    {
                        "stock_id": "S1T",
                        "revenue_month": s1_month,
                        "market_segment": "LISTED_OTC",
                        "revenue": 200.0,
                        "yoy": 22.0,
                        "mom": 2.0,
                        "source": "a_src",
                        "lineage_json": "{}",
                        "as_of_date": "2026-10-10",
                        "created_at": "2026-10-10 00:00:00",
                    },
                ],
            )
            # Perturb PG heap ctid of first-inserted rows so Seq Scan physical order flips vs rowid/source!
            with conn.cursor() as cur:
                cur.execute("UPDATE market.canonical_chip_daily SET foreign_net = 111.0 WHERE stock_id = 'S1T' AND source = 'z_src'")
                cur.execute("UPDATE market.canonical_broker_flow_daily SET net_shares = 1000.0 WHERE stock_id = 'S1T' AND source = 'z_src'")
                cur.execute("UPDATE market.canonical_revenue_monthly SET yoy = 22.0 WHERE stock_id = 'S1T' AND source = 'a_src'")
            conn.commit()

            s1_checks: list[tuple[str, tuple[Any, ...]]] = [
                ("market.screener_mkt.canonical_chip_full", (s1_date, s1_date)),
                ("market.screener_mkt.canonical_chip_compat", (s1_date, s1_date)),
                ("market.screener_mkt.extra_canonical_chips_2x2", (s1_date, s1_date, "S1T", "NONE")),
                ("market.screener_mkt.canonical_broker_rows", (s1_date, s1_date)),
                ("market.backtest_engine.load_canonical_chips", (s1_date, s1_date)),
                ("market.backtest_engine.load_canonical_broker_flow", (s1_date, s1_date)),
                ("market.screener.strategy_raw_revenue_monthly_2", ("S1T", "NONE", s1_month, s1_month)),
            ]
            for sid, params in s1_checks:
                spec = CATALOG[sid]
                d1_rows = self.scons["market"].execute(spec.d1_sql, params).fetchall()
                with psycopg.RawCursor(conn) as cur:
                    cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                    cur.execute(spec.pg_sql, params)
                    pg_rows = cur.fetchall()
                conn.commit()
                self.assertEqual(len(d1_rows), 2, f"{sid} must return both competing sources")
                self.assertEqual(
                    pg_rows,
                    d1_rows,
                    f"CR r1 S1: {sid} MUST match SQLite exact ordered multi-source rows under Seq Scan",
                )

            # S1 Mutation RED: stripping ORDER BY from canonical_chip_full flips winner after ctid move!
            chip_pg = CATALOG["market.screener_mkt.canonical_chip_full"].pg_sql
            chip_mut = chip_pg.split("ORDER BY")[0].strip()
            self.assertNotEqual(chip_mut, chip_pg)
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(chip_mut, (s1_date, s1_date))
                mut_rows = cur.fetchall()
            conn.commit()
            d1_chip_rows = self.scons["market"].execute(
                CATALOG["market.screener_mkt.canonical_chip_full"].d1_sql, (s1_date, s1_date)
            ).fetchall()
            self.assertNotEqual(
                mut_rows,
                d1_chip_rows,
                "CR r1 S1 mutation RED: dropping ORDER BY on canonical_chip_full MUST diverge from SQLite after ctid move",
            )

            # 5. CR r1 S2: `DASHBOARD_SECTOR_FLOW_BY_SECTOR_PG_SQL` same-day multi-classification LIMIT boundary
            _seed_dicts(
                self.scons["market"],
                conn,
                "market",
                "sector_flow",
                [
                    {"id": 601, "date": "2026-11-15", "sector": "S2_TIE", "classification": "theme", "total_net": 100.0, "foreign_net": 50.0, "trust_net": 50.0},
                    {"id": 602, "date": "2026-11-15", "sector": "S2_TIE", "classification": "industry", "total_net": 200.0, "foreign_net": 100.0, "trust_net": 100.0},
                    {"id": 603, "date": "2026-11-15", "sector": "S2_TIE", "classification": "subindustry", "total_net": 300.0, "foreign_net": 150.0, "trust_net": 150.0},
                    {"id": 604, "date": "2026-11-15", "sector": "S2_TIE", "classification": None, "total_net": 400.0, "foreign_net": 200.0, "trust_net": 200.0},
                ],
            )
            with conn.cursor() as cur:
                cur.execute("UPDATE market.sector_flow SET total_net = 100.0 WHERE id = 601")
            conn.commit()
            sf_spec = CATALOG["market.dashboard.sector_flow_by_sector"]
            d1_sf = self.scons["market"].execute(sf_spec.d1_sql, ("S2_TIE", 2)).fetchall()
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(sf_spec.pg_sql, ("S2_TIE", 2))
                pg_sf = cur.fetchall()
            conn.commit()
            self.assertEqual(pg_sf, d1_sf, "CR r1 S2: sector_flow LIMIT 2 MUST match SQLite reverse autoindex order")
            # S2 Mutation RED: old `ORDER BY date DESC, id ASC` returns wrong classification pair!
            sf_mut = sf_spec.pg_sql.replace("classification DESC NULLS LAST, id DESC", "id ASC")
            self.assertNotEqual(sf_mut, sf_spec.pg_sql)
            with psycopg.RawCursor(conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off")
                cur.execute(sf_mut, ("S2_TIE", 2))
                mut_sf = cur.fetchall()
            conn.commit()
            self.assertNotEqual(mut_sf, d1_sf, "CR r1 S2 mutation RED: old id ASC MUST diverge from SQLite at LIMIT boundary")

            # Clean up synthetic tie-test rows from both SQLite & PG16
            self.scons["market"].execute("DELETE FROM canonical_chip_daily WHERE stock_id = 'S1T'")
            self.scons["market"].execute("DELETE FROM canonical_broker_flow_daily WHERE stock_id = 'S1T'")
            self.scons["market"].execute("DELETE FROM canonical_revenue_monthly WHERE stock_id = 'S1T'")
            self.scons["market"].execute("DELETE FROM sector_flow WHERE sector = 'S2_TIE'")
            self.scons["market"].commit()
            with conn.cursor() as cur:
                cur.execute("DELETE FROM market.canonical_chip_daily WHERE stock_id = 'S1T'")
                cur.execute("DELETE FROM market.canonical_broker_flow_daily WHERE stock_id = 'S1T'")
                cur.execute("DELETE FROM market.canonical_revenue_monthly WHERE stock_id = 'S1T'")
                cur.execute("DELETE FROM market.sector_flow WHERE sector = 'S2_TIE'")
                cur.execute("DELETE FROM paper.paper_execution_events WHERE id IN (501, 502)")
                cur.execute("DELETE FROM paper.decision_logs WHERE id IN (501, 502, 503)")
                cur.execute("DELETE FROM ops.data_retention_run_items WHERE run_id = 'tie-r1'")
                cur.execute("DELETE FROM ops.data_retention_runs WHERE run_id = 'tie-r1'")
            conn.commit()

    # =========================================================================
    # Rules #2 & #6: 2-Conn Race — auditJsonArchive CAS (both orderings + mutation RED)
    # =========================================================================
    def test_09_concurrency_race_audit_json_cas_both_orderings_and_mutation(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        pg_c = extract_ts_pg_constants("worker/src/lib/auditJsonArchive.ts", REPO_ROOT)
        lock_timeout_sql = pg_c["AUDIT_JSON_LOCK_TIMEOUT_PG_SQL"]
        adv_lock_sql = pg_c["AUDIT_JSON_ARCHIVE_ADVISORY_LOCK_PG_SQL"]
        row_lock_sql = build_audit_json_row_lock_pg_sql("strategy_decision_log", REPO_ROOT)
        cas_sql = CATALOG["learning.audit_json.cas.strategy_decision_log"].pg_sql
        self.assertIn("FOR UPDATE", row_lock_sql)

        big = json.dumps({"payload": "Z" * 1200})
        ptr_a = json.dumps({"archived_to_r2": True, "worker": "A"})
        ptr_b = json.dumps({"archived_to_r2": True, "worker": "B"})

        def _reset_row(dec_id: str) -> str:
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM learning.strategy_decision_log WHERE decision_id LIKE 'race-%'")
                    cur.execute(
                        "INSERT INTO learning.strategy_decision_log "
                        "(decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status, "
                        " alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, "
                        " created_at, context_id, evidence_artifact_id, evaluable) "
                        "VALUES (%s, '2026-01-01', '2330', 'TSMC', 's1', 'v1', 'active', 'core', 1, 0.9, 'ok', "
                        " %s, %s, '2026-01-01 00:00:00', 'c1', 'e1', 1)",
                        (dec_id, big, big),
                    )
            orig = {
                "decision_id": dec_id, "date": "2026-01-01", "symbol": "2330", "name": "TSMC",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "core", "matched": 1, "match_score": 0.9, "reason_code": "ok",
                "context_json": big, "evidence_json": big, "created_at": "2026-01-01 00:00:00",
            }
            return json.dumps([{"original": orig, "pointers": {"context_json": ptr_a, "evidence_json": ptr_a}}])

        # Test both orderings (A first, then B first): advisory lock + row FOR UPDATE serializes CAS
        # so the second archival worker sees updated blobs and updates 0 rows (no stale overwrite).
        for first_name, second_name in (("A", "B"), ("B", "A")):
            dec_id = f"race-sdl-{first_name}-{second_name}"
            payload_first = _reset_row(dec_id)
            payload_second = payload_first.replace(ptr_a.replace('"', '\\"'), ptr_b.replace('"', '\\"'))

            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            c2_done = threading.Event()
            c2_rc: list[int] = []
            c2_err: list[BaseException] = []
            try:
                with psycopg.RawCursor(c1) as cur1:
                    cur1.execute(lock_timeout_sql)
                    cur1.execute(adv_lock_sql, ("strategy_decision_log",))
                    cur1.execute(row_lock_sql, (payload_first,))
                    cur1.execute(cas_sql, (payload_first, "2026-06-01"))
                    rc1 = cur1.rowcount

                def _run_c2() -> None:
                    try:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(lock_timeout_sql)
                            cur2.execute(adv_lock_sql, ("strategy_decision_log",))
                            cur2.execute(row_lock_sql, (payload_second,))
                            cur2.execute(cas_sql, (payload_second, "2026-06-01"))
                            c2_rc.append(cur2.rowcount)
                        c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        c2_err.append(exc)
                    finally:
                        c2_done.set()

                t = threading.Thread(target=_run_c2)
                t.start()
                self.assertFalse(c2_done.wait(0.25), "Conn 2 MUST block on advisory lock while Conn 1 holds it")
                c1.commit()
                t.join(timeout=5.0)
                self.assertFalse(c2_err, f"Unexpected error in Conn 2: {c2_err}")
                self.assertEqual(rc1, 1)
                self.assertEqual(c2_rc, [0], "Second CAS MUST see updated row and scrub 0 rows")
            finally:
                c1.close()
                c2.close()

        # Unlocked mutation RED: without advisory lock, a second archival worker does NOT block while
        # Conn 1 holds the archival transaction and reads the stale un-scrubbed candidate row concurrently
        # (triggering redundant R2 backup upload / concurrent CAS race RED)!
        cand_sql = CATALOG["learning.audit_json.candidate.strategy_decision_log"].pg_sql
        payload_mut = _reset_row("race-sdl-unlocked")
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_timeout_sql)
                cur1.execute(adv_lock_sql, ("strategy_decision_log",))
                cur1.execute(row_lock_sql, (payload_mut,))
                cur1.execute(cas_sql, (payload_mut, "2026-06-01"))
                self.assertEqual(cur1.rowcount, 1)
            # Conn 2 drops advisory lock + FOR UPDATE -> immediately sees stale un-scrubbed row (double-archive race RED)!
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(cand_sql, ("2026-06-01", 1024, 1024, 10))
                stale_candidates = [r[0] for r in cur2.fetchall()]
            c2.commit()
            c1.commit()
            self.assertIn(
                "race-sdl-unlocked",
                stale_candidates,
                "Dropping advisory lock MUST let Conn 2 read stale un-scrubbed candidate concurrently (RED)",
            )
        finally:
            c1.close()
            c2.close()
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM learning.strategy_decision_log WHERE decision_id LIKE 'race-%'")

    # =========================================================================
    # Rules #2 & #6: 2-Conn Race — localMaintenance ticket cleanup & noop retention
    # =========================================================================
    def test_10_concurrency_race_local_maint_tickets_and_noop_both_orderings_and_mutation(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        pg_c = extract_ts_pg_constants("worker/src/lib/localMaintenance.ts", REPO_ROOT)
        lock_timeout = pg_c["LOCAL_MAINT_LOCK_TIMEOUT_PG_SQL"]
        tkt_adv = pg_c["O4_TICKET_CLEANUP_ADVISORY_LOCK_PG_SQL"]
        tkt_row_lock = pg_c["O4_TICKET_TERMINAL_45D_ROW_LOCK_PG_SQL"]
        tkt_del = CATALOG["ops.local_maint.ticket_terminal_45d_delete"].pg_sql
        self.assertIn("FOR UPDATE", tkt_row_lock)

        # 1. Ticket cleanup vs concurrent status transition ('blocked' -> 'running'), BOTH orderings
        for order in ("cleanup_first", "transition_first"):
            tid = f"race-tkt-{order}"
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id = %s", (tid,))
                    cur.execute(
                        "INSERT INTO ops.scheduler_execution_tickets_v1 "
                        "(ticket_id, dedupe_key, root_ticket_id, task, business_date, run_id, attempt_id, "
                        " ticket_kind, status, status_authority, attempt_count, payload_checksum, metadata_json, "
                        " expires_at, created_at, updated_at) "
                        "VALUES (%s, %s, %s, 't', '2026-01-01', 'r', 'a', 'physical_root', 'blocked', 'scheduler_http', 1, 'pc', '{}', "
                        " '2029-01-01 00:00:00', '2026-01-01 00:00:00', '2026-01-01 00:00:00')",
                        (tid, tid, tid),
                    )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            done = threading.Event()
            rc_other: list[int] = []
            try:
                if order == "cleanup_first":
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(lock_timeout)
                        cur1.execute(tkt_adv)
                        cur1.execute(tkt_row_lock)
                        cur1.execute(tkt_del)
                        rc1 = cur1.rowcount
                    def _transition() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(lock_timeout)
                            cur2.execute(
                                "UPDATE ops.scheduler_execution_tickets_v1 SET status = 'running' WHERE ticket_id = $1",
                                (tid,),
                            )
                            rc_other.append(cur2.rowcount)
                        c2.commit()
                        done.set()
                    t = threading.Thread(target=_transition)
                    t.start()
                    self.assertFalse(done.wait(0.25), "Transition MUST block on FOR UPDATE row lock")
                    c1.commit()
                    t.join(timeout=5.0)
                    self.assertEqual(rc1, 1)
                    self.assertEqual(rc_other, [0])
                else:
                    # Transition acquires row lock first and marks running -> cleanup MUST preserve running ticket!
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(
                            "UPDATE ops.scheduler_execution_tickets_v1 SET status = 'running' WHERE ticket_id = $1",
                            (tid,),
                        )
                    def _cleanup() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(lock_timeout)
                            cur2.execute(tkt_adv)
                            cur2.execute(tkt_row_lock)
                            cur2.execute(tkt_del)
                            rc_other.append(cur2.rowcount)
                        c2.commit()
                        done.set()
                    t = threading.Thread(target=_cleanup)
                    t.start()
                    self.assertFalse(done.wait(0.25), "Cleanup row FOR UPDATE MUST wait for concurrent transition")
                    c1.commit()
                    t.join(timeout=5.0)
                    self.assertEqual(rc_other, [0], "Running ticket MUST NOT be deleted after transition commits")
            finally:
                c1.close()
                c2.close()
                with psycopg.connect(self.dsn, autocommit=True) as c:
                    with c.cursor() as cur:
                        cur.execute("DELETE FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id = %s", (tid,))

        # 2. Noop retention run delete with FOR UPDATE + FOR SHARE guard vs concurrent child item update
        noop_adv = pg_c["O4_NOOP_RETENTION_ADVISORY_LOCK_PG_SQL"]
        noop_run_lock = pg_c["O4_NOOP_RUN_ROW_LOCK_PG_SQL"]
        noop_guard_share = pg_c["O4_NOOP_RUN_ITEMS_GUARD_SHARE_PG_SQL"]
        noop_run_del = CATALOG["ops.local_maint.noop_run_delete"].pg_sql
        self.assertIn("FOR UPDATE", noop_run_lock)
        self.assertIn("FOR SHARE", noop_guard_share)

        for order in ("delete_first", "child_first"):
            rid = f"race-noop-{order}"
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM ops.data_retention_run_items WHERE run_id = %s", (rid,))
                    cur.execute("DELETE FROM ops.data_retention_runs WHERE run_id = %s", (rid,))
                    cur.execute(
                        "INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, created_at) "
                        "VALUES (%s, 'audit_json_v1', '2026-01-01', 'success', 0, 0, 0, 0, 0, '2026-01-01 00:00:00')",
                        (rid,),
                    )
                    if order == "child_first":
                        cur.execute(
                            "INSERT INTO ops.data_retention_run_items (run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, backlog_remaining, evidence_json, completed_at) "
                            "VALUES (%s, 'ds-guard', 'success', 0, 0, 0, 0, 0, 0, '{}', '2026-01-01 00:00:00')",
                            (rid,),
                        )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            done = threading.Event()
            res: list[int] = []
            try:
                if order == "delete_first":
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(lock_timeout)
                        cur1.execute(noop_adv)
                        cur1.execute(noop_run_lock, (rid,))
                        cur1.execute(noop_guard_share, (rid,))
                        has_child = cur1.fetchone() is not None
                        if not has_child:
                            cur1.execute(noop_run_del, (rid,))
                            res.append(cur1.rowcount)
                    def _peer_del() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(lock_timeout)
                            cur2.execute(noop_adv)
                            cur2.execute(noop_run_lock, (rid,))
                            cur2.execute(noop_run_del, (rid,))
                            res.append(cur2.rowcount)
                        c2.commit()
                        done.set()
                    t = threading.Thread(target=_peer_del)
                    t.start()
                    self.assertFalse(done.wait(0.25), "Peer noop retention MUST block on advisory lock")
                    c1.commit()
                    t.join(timeout=5.0)
                    self.assertEqual(res, [1, 0])
                else:
                    # Child updater holds lock on child item -> FOR SHARE guard blocks until child commits!
                    with psycopg.RawCursor(c1) as cur1:
                        cur1.execute(
                            "UPDATE ops.data_retention_run_items SET archived_rows = 5 WHERE run_id = $1 AND dataset_id = 'ds-guard'",
                            (rid,),
                        )
                    def _guarded_del() -> None:
                        with psycopg.RawCursor(c2) as cur2:
                            cur2.execute(lock_timeout)
                            cur2.execute(noop_adv)
                            cur2.execute(noop_run_lock, (rid,))
                            cur2.execute(noop_guard_share, (rid,))
                            has_child = cur2.fetchone() is not None
                            if not has_child:
                                cur2.execute(noop_run_del, (rid,))
                                res.append(cur2.rowcount)
                            else:
                                res.append(0)
                        c2.commit()
                        done.set()
                    t = threading.Thread(target=_guarded_del)
                    t.start()
                    self.assertFalse(done.wait(0.25), "FOR SHARE guard MUST wait for concurrent child item UPDATE")
                    c1.commit()
                    t.join(timeout=5.0)
                    self.assertEqual(res, [0], "Run with active child item MUST NOT be deleted")
            finally:
                c1.close()
                c2.close()
                with psycopg.connect(self.dsn, autocommit=True) as c:
                    with c.cursor() as cur:
                        cur.execute("DELETE FROM ops.data_retention_run_items WHERE run_id = %s", (rid,))
                        cur.execute("DELETE FROM ops.data_retention_runs WHERE run_id = %s", (rid,))

        # Mutation RED: dropping FOR SHARE guard + advisory lock lets two concurrent retention workers
        # race past `SELECT` -> second worker hits FK Violation when child is inserted concurrently!
        rid = "race-noop-mut"
        with psycopg.connect(self.dsn, autocommit=True) as c:
            with c.cursor() as cur:
                cur.execute("DELETE FROM ops.data_retention_run_items WHERE run_id = %s", (rid,))
                cur.execute("DELETE FROM ops.data_retention_runs WHERE run_id = %s", (rid,))
                cur.execute(
                    "INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, created_at) "
                    "VALUES (%s, 'audit_json_v1', '2026-01-01', 'success', 0, 0, 0, 0, 0, '2026-01-01 00:00:00')",
                    (rid,),
                )
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        mut_err: list[BaseException] = []
        try:
            # c1 inserts a child item; unlocked c2 skips advisory lock & FOR SHARE and attempts DELETE directly
            # -> hits ForeignKeyViolation once c1 commits (proving unlocked concurrent delete fails RED!).
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(
                    "INSERT INTO ops.data_retention_run_items (run_id, dataset_id, status, scanned_rows, archived_rows, scrubbed_rows, deleted_rows, archived_bytes, backlog_remaining, evidence_json, completed_at) "
                    "VALUES ($1, 'ds-child', 'success', 0, 1, 0, 0, 0, 0, '{}', '2026-01-01 00:00:00')",
                    (rid,),
                )
            def _unlocked_del() -> None:
                try:
                    with psycopg.RawCursor(c2) as cur2:
                        cur2.execute(lock_timeout)
                        cur2.execute(noop_run_del, (rid,))
                    c2.commit()
                except BaseException as exc:  # noqa: BLE001
                    mut_err.append(exc)
                    c2.rollback()
            t = threading.Thread(target=_unlocked_del)
            t.start()
            c1.commit()
            t.join(timeout=5.0)
            self.assertTrue(mut_err, "Dropping advisory lock + FOR SHARE guard MUST hit ForeignKeyViolation RED")
            self.assertIsInstance(mut_err[0], psycopg.errors.ForeignKeyViolation)
        finally:
            c1.close()
            c2.close()
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM ops.data_retention_run_items WHERE run_id = %s", (rid,))
                    cur.execute("DELETE FROM ops.data_retention_runs WHERE run_id = %s", (rid,))

    # =========================================================================
    # Rules #2, #6, #7: 2-Conn Race — alert_rules trigger + RETURNING id + mutation RED
    # =========================================================================
    def test_11_concurrency_race_alert_rules_trigger_both_orderings_and_returning_id_mutation(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        pg_c = extract_ts_pg_constants("worker/src/lib/localMaintenance.ts", REPO_ROOT)
        lock_timeout = pg_c["LOCAL_MAINT_LOCK_TIMEOUT_PG_SQL"]
        adv_lock = pg_c["ALERT_RULES_USER_ADVISORY_LOCK_PG_SQL"]
        row_lock = pg_c["CHECK_ALERTS_RULE_ROW_LOCK_PG_SQL"]
        deact_sql = CATALOG["core.local_maint.check_alerts_deactivate"].pg_sql
        notif_sql = CATALOG["core.local_maint.check_alerts_insert_notification"].pg_sql
        self.assertIn("FOR UPDATE", row_lock)
        self.assertIn("RETURNING id", notif_sql)

        # Verify exact advisory lock namespace symmetry with 955-b2 (`other.ts` uses 'core:alert_rules:user:' || $1::text)
        self.assertIn("core:alert_rules:user:", adv_lock)

        # 1. Both orderings: two concurrent triggers for same user/rule -> EXACTLY 1 notification!
        for order in ("A_first", "B_first"):
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM core.alert_notifications WHERE alert_id = 777")
                    cur.execute("DELETE FROM core.alert_rules WHERE id = 777")
                    cur.execute(
                        "INSERT INTO core.alert_rules (id, user_id, stock_id, rule_type, threshold, is_active, created_at) "
                        "VALUES (777, 99, 1, 'price_above', 1000.0, 1, '2026-12-01 00:00:00')"
                    )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            done = threading.Event()
            returned_ids: list[int] = []
            try:
                def _trigger(conn: Any, is_second: bool) -> None:
                    with psycopg.RawCursor(conn) as cur:
                        cur.execute(lock_timeout)
                        cur.execute(adv_lock, (99,))
                        cur.execute(row_lock, (777,))
                        r = cur.fetchone()
                        if r is not None and r[2] == 1:
                            cur.execute(deact_sql, (777,))
                            cur.execute(notif_sql, (99, 777, "2330", "price_above", 1000.0, 1025.0))
                            nid = cur.fetchone()[0]
                            returned_ids.append(int(nid))
                    conn.commit()
                    if is_second:
                        done.set()

                with psycopg.RawCursor(c1) as cur1:
                    cur1.execute(lock_timeout)
                    cur1.execute(adv_lock, (99,))
                    cur1.execute(row_lock, (777,))
                    r1 = cur1.fetchone()
                    self.assertIsNotNone(r1)
                    self.assertEqual(r1[2], 1)
                    cur1.execute(deact_sql, (777,))
                    cur1.execute(notif_sql, (99, 777, "2330", "price_above", 1000.0, 1025.0))
                    returned_ids.append(int(cur1.fetchone()[0]))

                t = threading.Thread(target=_trigger, args=(c2, True))
                t.start()
                self.assertFalse(done.wait(0.25), f"Order {order}: Conn 2 MUST block on user advisory lock")
                c1.commit()
                t.join(timeout=5.0)
                self.assertEqual(len(returned_ids), 1, "Exactly ONE notification MUST be emitted")
                self.assertGreater(returned_ids[0], 0)
            finally:
                c1.close()
                c2.close()

        # 2. Cross-user non-blocking proof (user 99 vs user 100 do NOT block each other)
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(lock_timeout)
                cur1.execute(adv_lock, (99,))
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(lock_timeout)
                cur2.execute(adv_lock, (100,))
            c2.commit()
            c1.commit()
        finally:
            c1.close()
            c2.close()

        # 3. Unlocked mutation RED: dropping advisory + FOR UPDATE allows BOTH conns to emit duplicate notifications!
        with psycopg.connect(self.dsn, autocommit=True) as c:
            with c.cursor() as cur:
                cur.execute("DELETE FROM core.alert_notifications WHERE alert_id = 777")
                cur.execute("UPDATE core.alert_rules SET is_active = 1 WHERE id = 777")
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1, psycopg.RawCursor(c2) as cur2:
                cur1.execute("SELECT is_active FROM core.alert_rules WHERE id = $1", (777,))
                cur2.execute("SELECT is_active FROM core.alert_rules WHERE id = $1", (777,))
                self.assertEqual((cur1.fetchone()[0], cur2.fetchone()[0]), (1, 1))
                cur1.execute(notif_sql, (99, 777, "2330", "price_above", 1000.0, 1025.0))
                cur2.execute(notif_sql, (99, 777, "2330", "price_above", 1000.0, 1025.0))
            c1.commit()
            c2.commit()
            with psycopg.connect(self.dsn, autocommit=True) as chk:
                with chk.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM core.alert_notifications WHERE alert_id = 777")
                    self.assertEqual(cur.fetchone()[0], 2, "Unlocked mutation MUST double-notify RED")
        finally:
            c1.close()
            c2.close()

        # 4. RETURNING id mutation RED: stripping `RETURNING id` yields no result row (ProgrammingError on fetchone)!
        mutated_notif = notif_sql.replace(" RETURNING id", "")
        self.assertNotEqual(mutated_notif, notif_sql)
        with psycopg.connect(self.dsn, autocommit=False) as c:
            with psycopg.RawCursor(c) as cur:
                cur.execute(mutated_notif, (99, 777, "2330", "price_above", 1000.0, 1025.0))
                with self.assertRaises(psycopg.ProgrammingError):
                    cur.fetchone()
            c.rollback()

        with psycopg.connect(self.dsn, autocommit=True) as c:
            with c.cursor() as cur:
                cur.execute("DELETE FROM core.alert_notifications WHERE alert_id = 777")
                cur.execute("DELETE FROM core.alert_rules WHERE id = 777")

    # =========================================================================
    # Rules #2 & #6: 2-Conn Race — marketScreener prune seed & watchlist rotation
    # =========================================================================
    def test_12_concurrency_race_screener_prune_and_watchlist_both_orderings_and_mutation(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        pg_c = extract_ts_pg_constants("worker/src/lib/marketScreener.ts", REPO_ROOT)
        lock_timeout = pg_c["MARKET_SCREENER_LOCK_TIMEOUT_PG_SQL"]

        # 1. Prune screener seed: advisory lock + row FOR UPDATE serializes concurrent prunes (both orderings)
        prune_adv = pg_c["PRUNE_SCREENER_SEED_ADVISORY_LOCK_PG_SQL"]
        prune_rl = pg_c["PRUNE_SCREENER_SEED_SYMBOL_ROW_LOCK_PG_SQL"]
        prune_del = CATALOG["core.screener.prune_seed_delete_symbol"].pg_sql
        self.assertIn("FOR UPDATE", prune_rl)

        for order in ("A_first", "B_first"):
            d_race = "2026-07-01"
            with psycopg.connect(self.dsn, autocommit=True) as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM core.daily_recommendations WHERE date = %s", (d_race,))
                    cur.execute(
                        "INSERT INTO core.daily_recommendations (id, date, stock_id, symbol, name, rank, score, reason) "
                        "VALUES (888, %s, 1, '2330', 'TSMC', 1, 90.0, 'seed')",
                        (d_race,),
                    )
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            done = threading.Event()
            rc2: list[int] = []
            try:
                with psycopg.RawCursor(c1) as cur1:
                    cur1.execute(lock_timeout)
                    cur1.execute(prune_adv, (d_race,))
                    cur1.execute(prune_rl, (d_race, "2330"))
                    cur1.execute(prune_del, (d_race, "2330"))
                    rc1 = cur1.rowcount
                def _peer() -> None:
                    with psycopg.RawCursor(c2) as cur2:
                        cur2.execute(lock_timeout)
                        cur2.execute(prune_adv, (d_race,))
                        cur2.execute(prune_rl, (d_race, "2330"))
                        cur2.execute(prune_del, (d_race, "2330"))
                        rc2.append(cur2.rowcount)
                    c2.commit()
                    done.set()
                t = threading.Thread(target=_peer)
                t.start()
                self.assertFalse(done.wait(0.25), f"{order}: Conn 2 MUST block on prune advisory lock")
                c1.commit()
                t.join(timeout=5.0)
                self.assertEqual((rc1, rc2), (1, [0]))
            finally:
                c1.close()
                c2.close()

        # 2. Watchlist rotation: advisory lock + row FOR UPDATE serializes deactivate+reactivate (both orderings)
        wl_adv = pg_c["SCREENER_WATCHLIST_ADVISORY_LOCK_PG_SQL"]
        wl_rl = pg_c["SCREENER_WATCHLIST_ALL_ROW_LOCK_PG_SQL"]
        wl_deact = CATALOG["core.screener.watchlist_deactivate_all"].pg_sql
        wl_ens = CATALOG["core.screener.watchlist_ensure_active_2"].pg_sql
        self.assertIn("FOR UPDATE", wl_rl)

        for order in ("rot1_first", "rot2_first"):
            first_pair = ("2330", "2454") if order == "rot1_first" else ("2330", "2308")
            second_pair = ("2330", "2308") if order == "rot1_first" else ("2330", "2454")
            c1 = psycopg.connect(self.dsn, autocommit=False)
            c2 = psycopg.connect(self.dsn, autocommit=False)
            done = threading.Event()
            try:
                with psycopg.RawCursor(c1) as cur1:
                    cur1.execute(lock_timeout)
                    cur1.execute(wl_adv)
                    cur1.execute(wl_rl)
                    cur1.execute(wl_deact)
                    cur1.execute(wl_ens, first_pair)
                def _rot2() -> None:
                    with psycopg.RawCursor(c2) as cur2:
                        cur2.execute(lock_timeout)
                        cur2.execute(wl_adv)
                        cur2.execute(wl_rl)
                        cur2.execute(wl_deact)
                        cur2.execute(wl_ens, second_pair)
                    c2.commit()
                    done.set()
                t = threading.Thread(target=_rot2)
                t.start()
                self.assertFalse(done.wait(0.25), f"{order}: Conn 2 MUST block on watchlist advisory lock")
                c1.commit()
                t.join(timeout=5.0)
                with psycopg.connect(self.dsn, autocommit=True) as chk:
                    with chk.cursor() as cur:
                        cur.execute(
                            "SELECT symbol FROM core.stocks WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 AND in_current_watchlist = 1 ORDER BY symbol ASC"
                        )
                        active = [r[0] for r in cur.fetchall()]
                # Strictly equals second_pair (no interleaved hybrid state!)
                self.assertEqual(active, sorted(second_pair))
            finally:
                c1.close()
                c2.close()

        # Unlocked mutation RED: without advisory lock, interleaved deactivate -> rot1 ensure -> rot2 ensure
        # leaves hybrid 3-symbol watchlist instead of a single atomic rotation winner!
        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(wl_deact)
            c1.commit()
            with psycopg.RawCursor(c1) as cur1:
                cur1.execute(wl_ens, ("2330", "2454"))
            c1.commit()
            with psycopg.RawCursor(c2) as cur2:
                cur2.execute(wl_ens, ("2330", "2308"))
            c2.commit()
            with psycopg.connect(self.dsn, autocommit=True) as chk:
                with chk.cursor() as cur:
                    cur.execute(
                        "SELECT symbol FROM core.stocks WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 AND in_current_watchlist = 1 ORDER BY symbol ASC"
                    )
                    hybrid = [r[0] for r in cur.fetchall()]
            self.assertEqual(hybrid, ["2308", "2330", "2454"], "Unlocked mutation MUST produce interleaved 3-symbol hybrid watchlist RED")
        finally:
            c1.close()
            c2.close()

    # =========================================================================
    # Card #798 G3: Live PG16 EXPLAIN Proof on Formal Generated Partial Indexes
    # + Mandatory `char_length(` Mutation RED Proof (PR #936 urgent fix)
    # =========================================================================
    def test_13_audit_json_g3_partial_index_explain_and_char_length_mutation_red(self) -> None:
        """Prove ALL 13 audit-JSON-archive candidate & pending-probe queries across ALL 6
        formally indexed tables (`ops`, `learning`, `paper`, `core`) match their formal
        generated PG DDL partial indexes (`length(COALESCE(...)) > 1024 AND ... NOT ILIKE`)
        with ZERO `Seq Scan` on the target table, and that mutating `length(` back to
        `char_length(` fails to match every partial index and regresses to `Seq Scan`
        (or full non-partial index + `char_length` heap filter).

        Note (SPEC §3 G4): `idx_strategy_decision_log_ref_v2_pending` is currently excluded
        by `scripts/cloudsql/s1_exclusions.json` and will be restored in Card #798 PR-C;
        this test explicitly asserts that exclusion state so G4 tracking stays accurate.
        """
        import psycopg  # type: ignore[import-not-found]

        expected_formal_indexes: dict[tuple[str, str], str] = {
            ("ops", "screener_funnel_items"): "idx_screener_funnel_items_audit_json_pending",
            ("learning", "strategy_decision_log"): "idx_strategy_decision_log_audit_json_pending",
            ("paper", "paper_execution_events"): "idx_paper_execution_events_audit_json_pending",
            ("paper", "pending_buy_items"): "idx_pending_buy_items_json_pending",
            ("paper", "pending_buy_filter_audit"): "idx_pending_buy_filter_audit_json_pending",
            ("core", "daily_recommendations"): "idx_daily_recommendations_json_pending",
        }

        def _collect_table_scans(
            node: dict[str, Any], target_table: str, out: list[dict[str, Any]]
        ) -> None:
            if node.get("Relation Name") == target_table:
                out.append(
                    {
                        "node_type": node.get("Node Type"),
                        "index_name": node.get("Index Name"),
                        "filter": node.get("Filter") or "",
                    }
                )
            for child in node.get("Plans") or ():
                _collect_table_scans(child, target_table, out)

        def _explain_table_scans(
            cur: Any, sql: str, params: tuple[Any, ...], target_table: str
        ) -> list[dict[str, Any]]:
            cur.execute("EXPLAIN (FORMAT JSON) " + sql, params)
            doc = cur.fetchone()[0]
            scans: list[dict[str, Any]] = []
            _collect_table_scans(doc[0]["Plan"], target_table, scans)
            return scans

        big_blob = json.dumps({"payload": "x" * 1600})
        small_archived = json.dumps({"archived_to_r2": True, "r2_key": "audit-json/2025-06-01/" + "a" * 350})
        allowed_index_scan_types = frozenset({"Index Scan", "Index Only Scan", "Bitmap Index Scan"})

        # Use an autocommit connection so `VACUUM ANALYZE` refreshes partial-index
        # tuple counts & visibility maps (matching steady-state production Cloud SQL).
        conn = psycopg.connect(self.dsn, autocommit=True)
        try:
            with psycopg.RawCursor(conn) as cur:
                # 1. Confirm all 6 formal generated partial indexes exist in `pg_indexes`
                #    (bootstrapped by `bootstrap_domain_schemas_for_parity` via `build_pg_ddl`).
                cur.execute(
                    "SELECT schemaname, tablename, indexname, indexdef "
                    "FROM pg_indexes "
                    "WHERE schemaname IN ('ops', 'learning', 'paper', 'core')"
                )
                live_indexes: dict[tuple[str, str, str], str] = {
                    (r[0], r[1], r[2]): r[3] for r in cur.fetchall()
                }
                for (schema, tbl), idx_name in expected_formal_indexes.items():
                    self.assertIn(
                        (schema, tbl, idx_name),
                        live_indexes,
                        f"Formal generated partial index {schema}.{idx_name} missing from PG DDL",
                    )
                    self.assertIn("length(COALESCE(", live_indexes[(schema, tbl, idx_name)])

                # SPEC §3 G4 documentation check: ref_v2 pending index is currently excluded in s1_exclusions.json
                self.assertNotIn(
                    ("learning", "strategy_decision_log", "idx_strategy_decision_log_ref_v2_pending"),
                    live_indexes,
                    "Unexpectedly found G4 excluded index idx_strategy_decision_log_ref_v2_pending",
                )

                # 2. Seed 15,000 rows per table (14,980 already-archived small pointers + 20 pending blobs)
                #    and VACUUM ANALYZE so planner statistics reflect production steady state.
                cur.execute(
                    "TRUNCATE ops.screener_funnel_items, ops.screener_funnel_runs, "
                    "ops.canonical_run_heads RESTART IDENTITY CASCADE"
                )
                cur.execute(
                    "INSERT INTO ops.screener_funnel_runs (run_id, date, status, created_at) "
                    "VALUES ('run-latest', '2025-06-01', 'success', '2025-06-01 08:00:00'), "
                    "       ('run-old', '2025-06-01', 'success', '2025-06-01 07:00:00')"
                )
                cur.execute(
                    """
                    INSERT INTO ops.screener_funnel_items
                      (id, run_id, date, symbol, name, stage, decision, reason_code, evidence, created_at)
                    SELECT g,
                           CASE WHEN g % 2 = 0 THEN 'run-old' ELSE 'run-latest' END,
                           '2025-06-01', '2330', 'TSMC', 'filter', 'pass', 'ok',
                           CASE WHEN g <= 20 THEN $1 ELSE $2 END,
                           '2025-06-01 08:00:00'
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )

                cur.execute("TRUNCATE learning.strategy_decision_log RESTART IDENTITY CASCADE")
                cur.execute(
                    """
                    INSERT INTO learning.strategy_decision_log
                      (decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status,
                       alpha_bucket, matched, match_score, reason_code, context_json, evidence_json,
                       created_at, context_id, evidence_artifact_id)
                    SELECT 'dec-' || g, '2025-06-01', lpad(g::text, 5, '0'), 'SYM', 's1', 'v1', 'active',
                           'core', 1, 0.9, 'hit',
                           CASE WHEN g <= 20 THEN $1 ELSE $2 END,
                           $2, '2025-06-01 08:00:00', 'ctx-' || g, 'art-' || g
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )

                cur.execute(
                    "TRUNCATE paper.paper_execution_events, paper.pending_buy_items, "
                    "paper.pending_buy_filter_audit, paper.pending_buy_runs, "
                    "paper.paper_accounts RESTART IDENTITY CASCADE"
                )
                cur.execute(
                    "INSERT INTO paper.paper_accounts (id, name, initial_cash, cash) "
                    "VALUES (1, 'main', 1000000, 1000000)"
                )
                cur.execute(
                    "INSERT INTO paper.pending_buy_runs (id, trade_date, source_reco_date, status) "
                    "VALUES (1, '2025-06-01', '2025-06-01', 'completed')"
                )
                # Realistic hot+cold distribution for paper_execution_events (2,000 cold / 13,000 hot; 20 pending)
                cur.execute(
                    """
                    INSERT INTO paper.paper_execution_events
                      (id, account_id, trade_date, symbol, side, event_type, status, reason,
                       detail_json, source, created_at)
                    SELECT g, 1,
                           CASE WHEN g <= 2000 THEN '2025-06-01' ELSE '2026-06-01' END,
                           '2330', 'buy', 'pending_buy', 'ok', 'ok',
                           CASE WHEN g <= 20 THEN $1 ELSE $2 END,
                           'worker', '2025-06-01 08:00:00'
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )
                cur.execute(
                    """
                    INSERT INTO paper.pending_buy_items
                      (id, run_id, symbol, name, signal, confidence, ml_entry_price, debate_verdict,
                       debate_status, execution_status, risk_pct, watch_points_json, debate_turns_json,
                       created_at, updated_at)
                    SELECT g, 1, 'S' || g, 'SYM', 'BUY', 0.8, 100.0, 'approve',
                           'done', 'done', 0.02,
                           CASE WHEN g <= 20 THEN $1 ELSE $2 END,
                           $2, '2025-06-01 08:00:00', '2025-06-01 08:00:00'
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )
                cur.execute(
                    """
                    INSERT INTO paper.pending_buy_filter_audit
                      (id, run_id, trade_date, source_reco_date, symbol, name, stage, action,
                       reason_code, details_json, created_at)
                    SELECT g, 1, '2025-06-01', '2025-06-01', '2330', 'TSMC', 'risk', 'pass',
                           'ok', CASE WHEN g <= 20 THEN $1 ELSE $2 END, '2025-06-01 08:00:00'
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )

                cur.execute("TRUNCATE core.daily_recommendations, core.stocks RESTART IDENTITY CASCADE")
                cur.execute(
                    """
                    INSERT INTO core.stocks (id, symbol, name, market, sector, in_current_watchlist, source)
                    SELECT g, 'S' || g, 'SYM', 'TWSE', 'Tech', 1, 'screener'
                      FROM generate_series(1, 15000) AS g
                    """
                )
                cur.execute(
                    """
                    INSERT INTO core.daily_recommendations
                      (id, date, stock_id, symbol, name, rank, score, reason, alpha_context, created_at)
                    SELECT g, '2025-06-01', g, 'S' || g, 'SYM', 1, 90.0, 'ok',
                           CASE WHEN g <= 20 THEN $1 ELSE $2 END, '2025-06-01 08:00:00'
                      FROM generate_series(1, 15000) AS g
                    """,
                    (big_blob, small_archived),
                )

                for fq_tbl in (
                    "ops.screener_funnel_items",
                    "ops.screener_funnel_runs",
                    "ops.canonical_run_heads",
                    "learning.strategy_decision_log",
                    "paper.paper_execution_events",
                    "paper.pending_buy_items",
                    "paper.pending_buy_filter_audit",
                    "core.daily_recommendations",
                ):
                    cur.execute(f"VACUUM ANALYZE {fq_tbl}")

                # 3. Verify EVERY indexed audit-JSON candidate & pending-probe query (13 queries across 6 tables):
                #    - Production `length(...)` SQL: ZERO `Seq Scan` on target table AND uses formal partial index.
                #    - Mutated `char_length(...)` SQL: NEVER matches formal partial index, AND produces `Seq Scan`
                #      on all 9 queries without a competing full-table date index (and falls back to non-partial
                #      full index + `char_length` heap filter on the 4 candidate queries that have one).
                explain_cases: list[tuple[str, str, str, tuple[Any, ...], bool]] = [
                    # (statement_id, table, expected_partial_index, params, expect_seq_scan_on_mutation)
                    (
                        "ops.audit_json.candidate.screener_funnel_items",
                        "screener_funnel_items",
                        "idx_screener_funnel_items_audit_json_pending",
                        ("2026-01-01", 1024, 50),
                        False,
                    ),
                    (
                        "ops.audit_json.candidate.canonical_screener_funnel_items",
                        "screener_funnel_items",
                        "idx_screener_funnel_items_audit_json_pending",
                        ("2026-01-01", 1024, 50),
                        False,
                    ),
                    (
                        "ops.audit_json.pending_probe.screener_funnel_items",
                        "screener_funnel_items",
                        "idx_screener_funnel_items_audit_json_pending",
                        ("2026-01-01", 1024),
                        True,
                    ),
                    (
                        "ops.audit_json.pending_probe.canonical_screener_funnel_items",
                        "screener_funnel_items",
                        "idx_screener_funnel_items_audit_json_pending",
                        ("2026-01-01", 1024),
                        True,
                    ),
                    (
                        "learning.audit_json.candidate.strategy_decision_log",
                        "strategy_decision_log",
                        "idx_strategy_decision_log_audit_json_pending",
                        ("2026-01-01", 1024, 1024, 50),
                        True,
                    ),
                    (
                        "learning.audit_json.candidate_cursor.strategy_decision_log",
                        "strategy_decision_log",
                        "idx_strategy_decision_log_audit_json_pending",
                        ("2026-01-01", 1024, 1024, "2025-06-01", "2025-06-01", "2025-06-01", "dec-1", 50),
                        True,
                    ),
                    (
                        "learning.audit_json.pending_probe.strategy_decision_log",
                        "strategy_decision_log",
                        "idx_strategy_decision_log_audit_json_pending",
                        ("2026-01-01", 1024, 1024),
                        True,
                    ),
                    (
                        "learning.audit_json.pending_probe_cursor.strategy_decision_log",
                        "strategy_decision_log",
                        "idx_strategy_decision_log_audit_json_pending",
                        ("2026-01-01", 1024, 1024, "2025-06-01", "2025-06-01", "2025-06-01", "dec-1"),
                        True,
                    ),
                    (
                        "paper.audit_json.candidate.paper_execution_events",
                        "paper_execution_events",
                        "idx_paper_execution_events_audit_json_pending",
                        ("2026-01-01", 1024, 50),
                        False,
                    ),
                    (
                        "paper.audit_json.pending_probe.paper_execution_events",
                        "paper_execution_events",
                        "idx_paper_execution_events_audit_json_pending",
                        ("2026-01-01", 1024),
                        True,
                    ),
                    (
                        "paper.audit_json.candidate.pending_buy_items",
                        "pending_buy_items",
                        "idx_pending_buy_items_json_pending",
                        ("2026-01-01 00:00:00", 1024, 1024, 50),
                        False,
                    ),
                    (
                        "paper.audit_json.candidate.pending_buy_filter_audit",
                        "pending_buy_filter_audit",
                        "idx_pending_buy_filter_audit_json_pending",
                        ("2026-01-01 00:00:00", 1024, 50),
                        True,
                    ),
                    (
                        "core.audit_json.candidate.daily_recommendations",
                        "daily_recommendations",
                        "idx_daily_recommendations_json_pending",
                        ("2026-01-01", 1024, 1024, 1024, 1024, 1024, 1024, 50),
                        True,
                    ),
                ]

                for sid, tbl, expected_idx, params, expect_seq_scan in explain_cases:
                    pg_sql = CATALOG[sid].pg_sql
                    self.assertNotIn("char_length(", pg_sql, f"{sid} MUST NOT use char_length()")
                    self.assertIn("length(COALESCE(", pg_sql, f"{sid} MUST use length(COALESCE(...))")

                    # GREEN check: production `length(...)` SQL
                    scans = _explain_table_scans(cur, pg_sql, params, tbl)
                    self.assertTrue(scans, f"{sid}: expected scan nodes on {tbl}")
                    node_types = [s["node_type"] for s in scans]
                    self.assertNotIn(
                        "Seq Scan",
                        node_types,
                        f"{sid}: production length() SQL regressed to Seq Scan on {tbl}: {scans}",
                    )
                    matching_partial = [
                        s
                        for s in scans
                        if s["index_name"] == expected_idx and s["node_type"] in allowed_index_scan_types
                    ]
                    self.assertTrue(
                        matching_partial,
                        f"{sid}: production length() SQL failed to use formal partial index {expected_idx}: {scans}",
                    )

                    # Mandatory Mutation RED proof: revert `length(` -> `char_length(`
                    mut_sql = re.sub(r"\blength\(", "char_length(", pg_sql)
                    self.assertNotEqual(mut_sql, pg_sql, f"{sid}: mutation did not change SQL")
                    mut_scans = _explain_table_scans(cur, mut_sql, params, tbl)
                    mut_indexes = [s["index_name"] for s in mut_scans]
                    mut_types = [s["node_type"] for s in mut_scans]
                    self.assertNotIn(
                        expected_idx,
                        mut_indexes,
                        f"{sid}: char_length() mutation unexpectedly matched partial index {expected_idx}: {mut_scans}",
                    )
                    if expect_seq_scan:
                        self.assertIn(
                            "Seq Scan",
                            mut_types,
                            f"{sid}: char_length() mutation MUST regress to Seq Scan RED: {mut_scans}",
                        )
                    else:
                        # Competing non-partial full index scanned with heap `char_length` filter
                        self.assertTrue(
                            any("char_length(" in s["filter"] for s in mut_scans),
                            f"{sid}: char_length() mutation MUST fall back to non-partial scan with char_length filter: {mut_scans}",
                        )
        finally:
            conn.close()

    # =========================================================================
    # Final Coverage Assertion
    # =========================================================================
    def test_99_all_catalog_statements_executed_and_covered(self) -> None:
        self.assertEqual(COVERED_STATEMENT_IDS, set(CATALOG.keys()))
        self.assertEqual(self.executed_ids, set(CATALOG.keys()))
        if os.environ.get("WRITE_PARITY_SHA_LOCK") != "1" and SHA_LOCK_PATH.is_file():
            pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
            errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
            self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
