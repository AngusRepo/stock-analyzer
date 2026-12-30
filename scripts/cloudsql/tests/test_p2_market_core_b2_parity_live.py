#!/usr/bin/env python3
"""Card #955 Batch `955-b2` (P2 `market+core` Phase 1 Batch 2): Live SQLite vs PostgreSQL 16.16
Row-by-Row & Column-by-Column Parity Test Suite + 2-Connection Concurrency Race Suite.

Covers 100% of ALL 162 verified Batch 2 SQL pairs (146/146 verifiable pending inventory
`statement_key`s across 19 `identity=reuse` files; 1 P0-verified statement in
`backtest_service.py` tracked in `ALREADY_VERIFIED_P0_STATEMENTS`; 6 non-1:1-PG statements
in `other.ts` tracked in `DESIGN_CHANGE_REQUIRED_STATEMENTS`; 4 Paper/L3/Allocator identity
files cleanly excluded to `955-ng` so this PR stays 100% `identity=reuse`).

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live production
files via `p2_market_core_b2_sql_catalog.load_all_batch2_sql_pairs()` — ZERO copy-pasted
production SQL in this test file.

Every write case verifies ALL columns of the full target table (`verify_full_row_table`
for non-`legacy_rowid` tables, or explicit all-column projection for `market.sector_leaders`
which carries A10 `legacy_rowid` — SPEC concurrency rule #7).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import datetime as dt
import json
import os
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

from p2_market_core_b2_sql_catalog import (  # noqa: E402
    extract_ts_pg_constants,
    load_all_batch2_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_batch2_sql_pairs(REPO_ROOT)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b2_parity_sha_lock.json"

_SECTOR_LEADERS_ALL_COLS = "sector, rank, stock_id, symbol, avg_turnover_60d, computed_at"

COVERED_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        # 1. regime.py
        "market.regime.latest_finlab_macro_quality",
        # 2. backtest_service.py (4 pending)
        "market.backtest.bulk_load_prices",
        "market.backtest.bulk_load_archived_prices",
        "learning.backtest.bulk_load_ensemble_signals",
        "core.backtest.tradable_universe_stocks",
        # 3. l4_alpha_ev_artifact_builder.py
        "learning.l4_alpha_ev.oof_training_rows",
        "core.l4_alpha_ev.stock_symbols_by_ids",
        "core.l4_alpha_ev.daily_recommendations_by_dates",
        # 4. obsidian_position_valuation.py
        "core.obsidian_val.stock_identities",
        "market.obsidian_val.latest_closes",
        # 5. paper_order_ab_service.py (multi-domain)
        "multi.paper_order_ab.load_by_model",
        # 6. r33_readiness.py
        "market.r33_readiness.planned_prediction_dates",
        # 7. rfs_liquidity.py
        "market.rfs_liquidity.session_days",
        "market.rfs_liquidity.values_by_symbols",
        # 8. canonicalSessionIntegrity.ts
        "market.canonical_session.verified_coverage",
        # 9. chipInstitutionalReconcile.ts
        "ops.chip_reconcile.persist_event",
        "market.chip_reconcile.load_price_rows",
        "market.chip_reconcile.load_canonical_rows",
        "core.chip_reconcile.load_stocks",
        "ops.chip_reconcile.load_receipts",
        # 10. historicalLearningLineageGuard.ts
        "market.lineage_guard.next_session_date",
        # 11. newsBuzz.ts
        "market.news_buzz.detect_recent",
        # 12. paperEtfBenchmarks.ts
        "market.paper_etf_benchmarks.marks",
        "core.paper_etf_benchmarks.identities",
        # 13. paperOrRangeAudit.ts
        "paper.or_range_audit.load_rows",
        "market.or_range_audit.load_daily",
        # 14. recommendationEvidenceLinks.ts
        "market.rec_evidence.external_items",
        "market.rec_evidence.news_fallback",
        # 15. sectorCorrelation.ts
        "market.sector_corr.load_leaders",
        "market.sector_corr.delete_all_leaders",
        "market.sector_corr.insert_leader",
        # 16. sectorCorrelationSource.ts
        "market.sector_corr_source.read_snapshot",
        # 17. dataSources.ts
        "market.data_sources.latest_max.canonical_chip_daily",
        "market.data_sources.latest_max.canonical_market_daily",
        "market.data_sources.latest_max.canonical_revenue_monthly",
        "market.data_sources.latest_max.concept_buzz",
        "market.data_sources.latest_max.theme_signals",
        "market.data_sources.latest_count.canonical_chip_daily",
        "market.data_sources.latest_count.canonical_market_daily",
        "market.data_sources.latest_count.canonical_revenue_monthly",
        "market.data_sources.latest_count.concept_buzz",
        "market.data_sources.latest_count.theme_signals",
        "ops.data_sources.gap_fill_latest_run",
        "ops.data_sources.gap_fill_candidates",
        "ops.data_sources.gap_fill_source_diff",
        "market.data_sources.news_latest",
        "market.data_sources.quality_max_id",
        "market.data_sources.quality_tail",
        # 18. auth.ts
        "core.auth.find_by_google_id",
        "core.auth.update_user_login",
        "core.auth.insert_user_returning_id",
        "core.auth.get_me_by_id",
        "core.auth.admin_list_users",
        "core.auth.admin_find_for_approve",
        "core.auth.admin_update_status_approve",
        "core.auth.admin_find_user_by_id",
        "core.auth.admin_update_status_direct",
        "core.auth.admin_update_user_role",
        # 19. other.ts
        "market.other.canonical_twii_series",
        "core.other.market_risk_twii_fallback",
        "market.other.breadth_daily",
        "market.other.summary_credit",
        "market.other.margin_data_summary",
        "market.other.canonical_chip_margin_summary",
        "market.other.institutional_amount_summary",
        "market.other.us_market_latest",
        "market.other.us_market_hy_spread",
        "market.other.gdelt_events_recent",
        "market.other.gdelt_pressure_quality",
        "market.other.canonical_regime_context",
        "market.other.canonical_microstructure",
        "market.other.canonical_chip_credit_detail",
        "market.other.futures_inst_summary",
        "market.other.canonical_twoii_series",
        "market.other.canonical_txf_day_series",
        "market.other.canonical_txf_night_series",
        "market.other.recent_news",
        "core.other.watchlist_list",
        "market.other.watchlist_taxonomy_tags",
        "core.other.watchlist_get",
        "core.other.watchlist_upsert",
        "core.other.watchlist_insert_ignore",
        "core.other.watchlist_delete",
        "core.other.alerts_list",
        "core.other.alerts_active_count",
        "core.other.alerts_insert",
        "core.other.alerts_deactivate",
        "core.other.stock_by_id_news_crawl",
        "core.other.stock_by_id_ml_predict",
        "market.other.ml_stock_prices_500_a",
        "market.other.ml_tech_indicators_500_a",
        "market.other.ml_chip_data_200",
        "learning.other.ml_model_accuracy_30d",
        "core.other.ml_latest_market_risk_summary",
        "market.other.ml_stock_prices_500_b",
        "market.other.ml_tech_indicators_500_b",
        "learning.other.ml_insert_manual_prediction",
        "learning.other.ml_latest_ensemble_prediction",
        "core.other.market_risk_latest_full",
        "core.other.market_risk_history",
        "market.other.regime_factor_packets",
        "core.other.chat_sessions_list_all",
        "core.other.chat_sessions_list_by_stock",
        "core.other.chat_session_owner_msgs",
        "core.other.chat_messages_before",
        "core.other.chat_messages_latest",
        "core.other.chat_session_insert",
        "core.other.chat_session_owner_post",
        "core.other.chat_message_insert",
        "core.other.chat_session_touch",
        "core.other.chat_session_owner_delete",
        "core.other.chat_session_delete",
        "ops.other.system_logs_all",
        "ops.other.system_logs_by_level",
        "learning.other.trade_perf_by_stock",
        "learning.other.trade_perf_summary",
        "learning.other.model_accuracy_by_stock",
        "learning.other.model_accuracy_summary",
        "core.other.notifications_unread_list",
        "core.other.notifications_unread_count",
        "core.other.notifications_mark_all_read",
        "market.other.system_latest_price_count",
        "market.other.system_latest_chip_date",
        "market.other.system_latest_news",
        "learning.other.system_latest_prediction_date",
        "core.other.system_latest_market_risk",
        "core.other.system_active_stocks_count",
        "market.other.system_total_news_count",
        "ops.other.funnel_latest_success_run",
        "ops.other.funnel_latest_any_run",
        "ops.other.funnel_selected_seed_symbols",
        "core.other.daily_rec_signal_counts",
        "learning.other.strategy_matrix_hits",
        "learning.other.selection_ref_candidate_count",
        "learning.other.matrix_run_ready",
        "ops.other.funnel_stage_counts",
        "ops.other.funnel_l3_reasons",
        "learning.other.strategy_spec_active",
        "core.other.daily_rec_sector_agg",
        "core.other.daily_rec_count_for_date",
        "core.other.daily_rec_prev_date",
        "core.other.daily_rec_rows_card",
        "core.other.daily_rec_rows_all",
        "market.other.broker_flow_5d",
        "market.other.latest_chip_by_symbols",
        "system_meta.other.broker_rank_table_exists",
        "market.other.latest_broker_rank",
        "market.other.latest_broker_flow",
        "ops.other.funnel_items_by_symbols",
        "core.other.daily_rec_history",
        "learning.other.ensemble_prediction_history",
        "market.other.sector_flow_by_date_all",
        "market.other.sector_flow_by_date_typed",
        "market.other.sector_flow_latest_all",
        "market.other.sector_flow_latest_typed",
        "market.other.sector_trend_all",
        "market.other.sector_trend_typed",
        "market.other.sector_flow_stocks_by_date_all",
        "market.other.sector_flow_stocks_by_date_filtered",
        "market.other.sector_flow_stocks_latest_all",
        "market.other.sector_flow_stocks_latest_filtered",
    }
)


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.fail("CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed).")
    return dsn


def _apply_sv_compat_precision_fix_if_available(pg_conn: Any) -> None:
    """Apply Card #962 sv_compat precision fix (origin/main PR #911) on ephemeral test PG16."""
    local_fix = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
    fix_sql = ""
    if local_fix.is_file():
        fix_sql = local_fix.read_text(encoding="utf-8")
    else:
        try:
            fix_sql = subprocess.check_output(
                ["git", "-C", str(REPO_ROOT), "show",
                 "origin/main:scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"],
                text=True,
                stderr=subprocess.DEVNULL,
            )
        except Exception:
            fix_sql = ""
    if fix_sql.strip():
        with pg_conn.cursor() as cur:
            cur.execute(fix_sql)
        pg_conn.commit()


def _seed_both(
    scon: sqlite3.Connection,
    pg_conn: Any,
    schema: str,
    table: str,
    columns: list[str],
    rows: list[tuple[Any, ...]],
) -> None:
    if not rows:
        return
    cols_csv = ", ".join(columns)
    q_marks = ", ".join("?" for _ in columns)
    p_marks = ", ".join(f"${i + 1}" for i in range(len(columns)))
    scon.executemany(f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})", rows)
    scon.commit()
    import psycopg  # type: ignore[import-not-found]

    with psycopg.RawCursor(pg_conn) as cur:
        for row in rows:
            cur.execute(f"INSERT INTO {schema}.{table} ({cols_csv}) VALUES ({p_marks})", row)
    pg_conn.commit()


def _sync_identity_seq(scon: sqlite3.Connection, pg_conn: Any, schema: str, table: str, next_val: int) -> None:
    """Align SQLite AUTOINCREMENT and PG IDENTITY sequences so subsequent INSERTs produce matching IDs."""
    scon.execute("INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)", (table, next_val - 1))
    scon.commit()
    with pg_conn.cursor() as cur:
        cur.execute(
            f"SELECT setval(pg_get_serial_sequence('{schema}.{table}', 'id'), %s, true)",
            (next_val - 1,),
        )
    pg_conn.commit()


class TestP2MarketCoreBatch2ParityLive(unittest.TestCase):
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

        # Combined SQLite DB for multi-domain cross-schema parity (`paper_order_ab_service.py`)
        cls.multi_scon = sqlite3.connect(":memory:")
        for dom in ("core", "learning", "paper"):
            ddl = (REPO_ROOT / "worker/domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8")
            cls.multi_scon.executescript(ddl)
        cls.multi_runner = DualDbParityRunner(cls.multi_scon, cls.pg_conn)

        cls.executed_ids: set[str] = set()
        cls.today_utc = dt.datetime.now(dt.timezone.utc).date().isoformat()
        cls.yesterday_utc = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)).isoformat()
        cls.d_minus_2 = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=2)).isoformat()
        cls.d_minus_5 = (dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=5)).isoformat()
        cls.now_ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        cls.recent_ts = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=3)).strftime("%Y-%m-%d %H:%M:%S")
        cls.older_ts = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=12)).strftime("%Y-%m-%d %H:%M:%S")

    @classmethod
    def tearDownClass(cls) -> None:
        if os.environ.get("WRITE_PARITY_SHA_LOCK") == "1" and cls.executed_ids == set(CATALOG.keys()):
            pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
            write_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        for scon in cls.scons.values():
            scon.close()
        cls.multi_scon.close()
        cls.pg_conn.close()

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
        aggregate_float_columns: tuple[str, ...] = (),
        verify_full_row_table: str | None = None,
        verify_full_row_order_by: str | None = None,
        verify_d1_sql: str | None = None,
        verify_pg_sql: str | None = None,
        verify_params: tuple[Any, ...] = (),
    ) -> None:
        spec = CATALOG[stmt_id]
        r = runner or self.runners[spec.domain if spec.domain in self.runners else "market"]
        case = ParityCase(
            case_id=stmt_id,
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            ordered=ordered,
            order_by_columns=order_by_columns,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
            verify_full_row_table=verify_full_row_table,
            verify_full_row_order_by=verify_full_row_order_by,
            verify_d1_sql=verify_d1_sql,
            verify_pg_sql=verify_pg_sql,
            verify_params=verify_params,
        )
        rep = r.run_case(case)
        self.assertTrue(
            rep.ok,
            f"Parity FAILED for {stmt_id} ({spec.file} :: {spec.pg_symbol}):\n"
            f"{json.dumps(rep.to_dict(), indent=2, ensure_ascii=False)}",
        )
        self.executed_ids.add(stmt_id)

    def test_01_core_domain_all_reads_and_writes(self) -> None:
        scon = self.scons["core"]
        pg = self.pg_conn
        d0, d1, d2 = self.today_utc, self.yesterday_utc, self.d_minus_2

        # Seed core.users (distinct values across all text columns + ties on approval_status)
        _seed_both(
            scon, pg, "core", "users",
            ["id", "google_id", "email", "name", "avatar", "role", "approval_status", "created_at", "last_login"],
            [
                (1, "gid_admin", "admin@example.com", "Admin One", "https://a/1.png", "admin", "approved", "2026-12-01 01:00:00", "2026-12-20 01:00:00"),
                (2, "gid_pend_a", "penda@example.com", "Pending A", "https://a/2.png", "user", "pending", "2026-12-02 02:00:00", "2026-12-20 02:00:00"),
                (3, "gid_pend_b", "pendb@example.com", "Pending B", None, "user", "pending", "2026-12-03 03:00:00", "2026-12-20 03:00:00"),
                (4, "gid_rej", "rej@example.com", "Rejected C", None, "user", "rejected", "2026-12-04 04:00:00", "2026-12-20 04:00:00"),
            ],
        )
        _sync_identity_seq(scon, pg, "core", "users", 5)

        # Seed core.stocks (active, delisted-after-2023, delisted-before-2023)
        _seed_both(
            scon, pg, "core", "stocks",
            ["id", "symbol", "name", "market", "sector", "in_current_watchlist", "listed_date", "delisted_date", "listing_market"],
            [
                (10, "2330", "TSMC", "TWSE", "Semiconductor", 1, "1994-09-05", None, "TWSE"),
                (20, "2317", "HonHai", "TWSE", "Electronics", 1, "1991-06-18", None, "TWSE"),
                (30, "0050", "TW50", "TWSE", "ETF", 0, "2003-06-30", "2024-06-01", "TWSE"),
                (40, "9999", "OldDelisted", "OTC", "Other", 0, "2010-01-01", "2022-12-31", "OTC"),
            ],
        )

        # Seed core.market_risk
        _seed_both(
            scon, pg, "core", "market_risk",
            ["id", "date", "vix", "vix_level", "twii_close", "twii_vol20", "twii_ma20", "twii_bias",
             "foreign_consecutive_sell", "foreign_net_5d", "risk_score", "risk_level", "calculated_at"],
            [
                (1, d1, 14.5, "low", 22100.5, 0.12, 21900.0, 0.009, 0, 120.5, 25, "low", "2026-12-24 09:00:00"),
                (2, d0, 16.2, "normal", 22350.25, 0.14, 22010.0, 0.015, 2, -45.2, 42, "medium", "2026-12-25 09:00:00"),
            ],
        )

        # Seed core.daily_recommendations
        _seed_both(
            scon, pg, "core", "daily_recommendations",
            ["id", "date", "stock_id", "symbol", "name", "sector", "industry", "rank", "score", "signal",
             "confidence", "reason", "watch_points", "has_buy_signal", "current_price", "foreign_net_5d",
             "trust_net_5d", "chip_score", "tech_score", "momentum_score", "ml_score", "market_segment",
             "recommendation_lane", "alpha_context", "alpha_allocation", "score_components", "created_at"],
            [
                (1, d0, 10, "2330", "TSMC", "Semiconductor", "IC Foundry", 1, 88.5, "BUY", 0.82, "Strong trend",
                 "allocation:potential_buy", 1, 1020.0, 1500.25, 320.75, 81.2, 79.4, 75.0, 84.5, "TWSE",
                 "main", '{"ctx":1}', '{"potential_buy":true,"selected":true}', '{"version":"score_v2"}', "2026-12-25 10:00:00"),
                (2, d0, 20, "2317", "HonHai", "Electronics", "EMS", 2, 76.25, "HOLD", 0.65, "Steady",
                 "watch", 0, 195.5, -210.5, 110.0, 68.0, 71.5, 62.5, 72.0, "TWSE",
                 "main", '{"ctx":2}', '{"potential_buy":0,"selected":false}', '{"version":"score_v2"}', "2026-12-25 10:01:00"),
                (3, d1, 10, "2330", "TSMC", "Semiconductor", "IC Foundry", 1, 85.0, "SELL", 0.77, "Prev",
                 None, 0, 1005.0, 500.0, 100.0, 74.0, 72.0, 70.0, 80.0, "TWSE",
                 "main", '{"ctx":3}', '{}', '{"version":"score_v2"}', "2026-12-24 10:00:00"),
            ],
        )

        # Seed core.watchlist, alert_rules, alert_notifications, chat_sessions, chat_messages
        _seed_both(
            scon, pg, "core", "watchlist",
            ["id", "user_id", "stock_id", "cost_price", "shares", "note", "created_at", "updated_at"],
            [(1, 1, 10, 950.5, 1000.0, "core hold", "2026-12-20 01:00:00", "2026-12-20 01:00:00")],
        )
        _sync_identity_seq(scon, pg, "core", "watchlist", 2)

        _seed_both(
            scon, pg, "core", "alert_rules",
            ["id", "user_id", "stock_id", "rule_type", "threshold", "is_active", "created_at"],
            [(1, 1, 10, "price_above", 1050.0, 1, "2026-12-20 01:00:00")],
        )
        _sync_identity_seq(scon, pg, "core", "alert_rules", 2)

        _seed_both(
            scon, pg, "core", "alert_notifications",
            ["id", "user_id", "alert_id", "stock_symbol", "stock_name", "rule_type", "threshold", "triggered_price", "is_read", "created_at"],
            [
                (1, 1, 1, "2330", "TSMC", "price_above", 1050.0, 1055.0, 0, "2026-12-24 02:00:00"),
                (2, 1, 1, "2330", "TSMC", "price_above", 1050.0, 1060.0, 0, "2026-12-25 02:00:00"),
            ],
        )
        _sync_identity_seq(scon, pg, "core", "alert_notifications", 3)

        _seed_both(
            scon, pg, "core", "chat_sessions",
            ["id", "user_id", "stock_id", "title", "created_at", "updated_at"],
            [
                (1, "1", 10, "TSMC Deep Dive", "2026-12-20 01:00:00", "2026-12-25 01:00:00"),
                (2, "1", 20, "HonHai Check", "2026-12-20 02:00:00", "2026-12-24 01:00:00"),
            ],
        )
        _sync_identity_seq(scon, pg, "core", "chat_sessions", 3)

        _seed_both(
            scon, pg, "core", "chat_messages",
            ["id", "session_id", "role", "content", "created_at"],
            [
                (1, 1, "user", "First question", "2026-12-25 01:00:00"),
                (2, 1, "assistant", "First answer", "2026-12-25 01:01:00"),
                (3, 1, "user", "Followup", "2026-12-25 01:02:00"),
            ],
        )
        _sync_identity_seq(scon, pg, "core", "chat_messages", 4)

        # --- Core reads ---
        self._run_case("core.backtest.tradable_universe_stocks", ordered=False)
        self._run_case("core.l4_alpha_ev.stock_symbols_by_ids", (10, 20), ordered=False)
        self._run_case("core.l4_alpha_ev.daily_recommendations_by_dates", (d0, d1), ordered=False)
        self._run_case("core.obsidian_val.stock_identities", ("2330", "2317"), ordered=False)
        self._run_case("core.chip_reconcile.load_stocks", ordered=False)
        self._run_case("core.paper_etf_benchmarks.identities", ("2330", "0050"), ordered=False)

        # auth.ts reads & writes (full-row verification!)
        self._run_case("core.auth.find_by_google_id", ("gid_admin",))
        self._run_case(
            "core.auth.update_user_login",
            ("Admin Renamed", "https://a/new.png", 1),
            verify_full_row_table="users",
            verify_full_row_order_by="id ASC",
            clock_columns=("last_login",),
        )
        self._run_case(
            "core.auth.insert_user_returning_id",
            ("gid_new_5", "new5@example.com", "New Five", "https://a/5.png", "user", "pending"),
            verify_full_row_table="users",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "last_login"),
        )
        self._run_case("core.auth.get_me_by_id", (1,))
        self._run_case("core.auth.admin_list_users", clock_columns=("created_at", "last_login"))
        self._run_case("core.auth.admin_find_for_approve", (2,))
        self._run_case(
            "core.auth.admin_update_status_approve",
            ("approved", 2),
            verify_full_row_table="users",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "last_login"),
        )
        self._run_case("core.auth.admin_find_user_by_id", (3,))
        self._run_case(
            "core.auth.admin_update_status_direct",
            ("rejected", 3),
            verify_full_row_table="users",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "last_login"),
        )
        self._run_case(
            "core.auth.admin_update_user_role",
            ("admin", 2),
            verify_full_row_table="users",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "last_login"),
        )

        # other.ts core reads & writes (incl. ON CONFLICT insert + update + DO NOTHING!)
        self._run_case("core.other.market_risk_twii_fallback")
        self._run_case("core.other.watchlist_list", (1,))
        self._run_case("core.other.watchlist_get", (1, 10))
        # ON CONFLICT DO UPDATE: branch 1 (insert new row)
        self._run_case(
            "core.other.watchlist_upsert",
            (1, 20, 188.25, 2000.0, "new pos"),
            verify_full_row_table="watchlist",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        # ON CONFLICT DO UPDATE: branch 2 (conflict update existing row)
        self._run_case(
            "core.other.watchlist_upsert",
            (1, 20, 191.75, 3000.0, "updated pos"),
            verify_full_row_table="watchlist",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        # ON CONFLICT DO NOTHING: branch 1 (insert new row)
        self._run_case(
            "core.other.watchlist_insert_ignore",
            (1, 30),
            verify_full_row_table="watchlist",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        # ON CONFLICT DO NOTHING: branch 2 (conflict blocked / 0 rows inserted)
        self._run_case(
            "core.other.watchlist_insert_ignore",
            (1, 30),
            verify_full_row_table="watchlist",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_case(
            "core.other.watchlist_delete",
            (1, 30),
            verify_full_row_table="watchlist",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )

        self._run_case("core.other.alerts_list", (1,), ordered=False)
        self._run_case("core.other.alerts_active_count", (1,))
        self._run_case(
            "core.other.alerts_insert",
            (1, 20, "price_below", 180.5),
            verify_full_row_table="alert_rules",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_case(
            "core.other.alerts_deactivate",
            (1, 1),
            verify_full_row_table="alert_rules",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at",),
        )

        self._run_case("core.other.stock_by_id_news_crawl", (10,))
        self._run_case("core.other.stock_by_id_ml_predict", (20,))
        self._run_case("core.other.ml_latest_market_risk_summary")
        self._run_case("core.other.market_risk_latest_full")
        self._run_case("core.other.market_risk_history", (d2,))

        self._run_case("core.other.chat_sessions_list_all", ("1",))
        self._run_case("core.other.chat_sessions_list_by_stock", ("1", 10))
        self._run_case("core.other.chat_session_owner_msgs", (1,))
        self._run_case("core.other.chat_messages_before", (1, 3, 10))
        self._run_case("core.other.chat_messages_latest", (1, 10))
        # CR r1 F1: verify PG RETURNING id matches SQLite last_row_id + full-row table parity
        self._verify_chat_session_insert_returning_id(("1", 30, "ETF Notes"))
        self._run_case("core.other.chat_session_owner_post", (1,))
        self._run_case(
            "core.other.chat_message_insert",
            (1, "assistant", "Parity reply"),
            verify_full_row_table="chat_messages",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_case(
            "core.other.chat_session_touch",
            (1,),
            verify_full_row_table="chat_sessions",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )
        self._run_case("core.other.chat_session_owner_delete", (3,))
        self._run_case(
            "core.other.chat_session_delete",
            (3,),
            verify_full_row_table="chat_sessions",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at", "updated_at"),
        )

        self._run_case("core.other.notifications_unread_list", (1,))
        self._run_case("core.other.notifications_unread_count", (1,))
        self._run_case(
            "core.other.notifications_mark_all_read",
            (1,),
            verify_full_row_table="alert_notifications",
            verify_full_row_order_by="id ASC",
        )

        self._run_case("core.other.system_latest_market_risk")
        self._run_case("core.other.system_active_stocks_count")
        self._run_case("core.other.daily_rec_signal_counts", (d0, json.dumps(["2330", "2317"])))
        self._run_case("core.other.daily_rec_sector_agg", (d0,), aggregate_float_columns=("avg_score", "avg_chip", "avg_tech"))
        # Three symbols in one sector: the page shows the first four, so the list order must match D1.
        _seed_both(
            self.scons["core"], self.pg_conn, "core", "daily_recommendations",
            ["id", "date", "stock_id", "symbol", "name", "industry", "rank", "score", "signal", "confidence",
             "reason", "has_buy_signal", "market_segment", "score_components"],
            [
                (901, "2026-11-02", 10, "2330", "TSMC", "IC Foundry", 1, 90.0, "BUY", 0.8, "r", 1, "TWSE", '{"version":"score_v2"}'),
                (902, "2026-11-02", 20, "2317", "HonHai", "IC Foundry", 2, 70.0, "HOLD", 0.6, "r", 0, "TWSE", '{"version":"score_v2"}'),
                (903, "2026-11-02", 30, "2454", "MTK", "IC Foundry", 3, 80.0, "HOLD", 0.7, "r", 0, "TWSE", '{"version":"score_v2"}'),
            ],
        )
        self._run_case(
            "core.other.daily_rec_sector_agg", ("2026-11-02",),
            aggregate_float_columns=("avg_score", "avg_chip", "avg_tech"), clock_columns=("generated_at",),
        )
        self._run_case("core.other.daily_rec_count_for_date", (d0,))
        self._run_case("core.other.daily_rec_prev_date", (d0,))
        self._run_case("core.other.daily_rec_rows_card", (d0,))
        self._run_case("core.other.daily_rec_rows_all", (d0,))
        self._run_case("core.other.daily_rec_history", (14,))

    def test_02_market_domain_all_reads_and_writes(self) -> None:
        scon = self.scons["market"]
        pg = self.pg_conn
        d0, d1, d2, d5 = self.today_utc, self.yesterday_utc, self.d_minus_2, self.d_minus_5

        # Seed source_quality_metrics (incl. NULL latest_materialization to test NULLS LAST!)
        _seed_both(
            scon, pg, "market", "source_quality_metrics",
            ["id", "source", "dataset", "as_of_date", "freshness_status", "missing_rate", "duplicate_rate",
             "schema_drift_status", "latest_materialization", "metrics_json", "created_at"],
            [
                (1, "finlab", "tw_business_indicators", d1, "ok", 0.01, 0.0, "ok", None, '{"value":34}', "2026-12-24 01:00:00"),
                (2, "finlab", "tw_business_indicators", d0, "ok", 0.0, 0.0, "ok", f"{d0}T10:00:00Z", '{"value":36}', "2026-12-25 01:00:00"),
                (3, "finlab", "tw_total_pmi", d0, "ok", 0.02, 0.0, "ok", f"{d0}T10:00:00Z", '{"value":52.1}', "2026-12-25 01:00:00"),
                (4, "gdelt_events", "global_event_pressure", d0, "present", 0.0, 0.0, "ok", f"{d0}T09:00:00Z", '{"rows":12}', "2026-12-25 02:00:00"),
            ],
        )

        # Seed stock_prices (enough rows + distinct values)
        _seed_both(
            scon, pg, "market", "stock_prices",
            ["id", "stock_id", "date", "open", "high", "low", "close", "adj_close", "volume"],
            [
                (1, 10, d1, 1000.0, 1015.0, 995.0, 1010.0, 1008.5, 25000),
                (2, 10, d0, 1012.0, 1025.0, 1005.0, 1020.0, 1018.5, 31000),
                (3, 20, d1, 190.0, 194.0, 189.0, 192.0, 191.5, 42000),
                (4, 20, d0, 193.0, 197.0, 191.0, 195.5, 195.0, 48000),
            ],
        )

        # Seed canonical_market_daily (including >= 100 distinct stock_ids on d1/d0 for rfs_liquidity HAVING >= 100!)
        cmd_rows = [
            ("0050", d2, "LISTED_OTC", 180.0, 182.0, 179.0, 181.0, 5000.0, 905000000.0, "finlab.price", "{}", d2, 180.0, 182.0, 179.0, 181.0, 5e11, 12000.0, 181.0, 180.5, 181.5),
            ("0050", d1, "LISTED_OTC", 181.0, 183.0, 180.0, 182.5, 5200.0, 949000000.0, "finlab.price", "{}", d1, 181.0, 183.0, 180.0, 182.5, 5.1e11, 13000.0, 182.0, 182.0, 182.5),
            ("0050", d0, "LISTED_OTC", 183.0, 185.0, 182.0, 184.0, 6100.0, 1122400000.0, "finlab.price", "{}", d0, 183.0, 185.0, 182.0, 184.0, 5.2e11, 14000.0, 183.5, 183.5, 184.0),
            ("2330", d1, "LISTED_OTC", 1000.0, 1015.0, 995.0, 1010.0, 25000.0, 2.5e10, "finlab.price", "{}", d1, 1000.0, 1015.0, 995.0, 1010.0, 2.6e13, 85000.0, 1008.0, 1009.0, 1010.0),
            ("2330", d0, "LISTED_OTC", 1012.0, 1025.0, 1005.0, 1020.0, 31000.0, 3.1e10, "finlab.price", "{}", d0, 1012.0, 1025.0, 1005.0, 1020.0, 2.65e13, 91000.0, 1018.0, 1019.0, 1020.0),
            ("2317", d1, "LISTED_OTC", 190.0, 194.0, 189.0, 192.0, 42000.0, 8.0e9, "finlab.price", "{}", d1, 190.0, 194.0, 189.0, 192.0, 2.6e12, 50000.0, 191.0, 191.5, 192.0),
            ("2317", d0, "LISTED_OTC", 193.0, 197.0, 191.0, 195.5, 48000.0, 9.3e9, "finlab.price", "{}", d0, 193.0, 197.0, 191.0, 195.5, 2.7e12, 55000.0, 194.5, 195.0, 195.5),
        ]
        for k in range(1001, 1105):
            sym = str(k)
            cmd_rows.append((sym, d0, "LISTED_OTC", 50.0, 52.0, 49.0, 51.0, 1000.0, 51000000.0, "finlab.price", "{}", d0, 50.0, 52.0, 49.0, 51.0, 1e10, 500.0, 50.5, 50.5, 51.0))
        _seed_both(
            scon, pg, "market", "canonical_market_daily",
            ["stock_id", "date", "market_segment", "open", "high", "low", "close", "volume", "value", "source",
             "lineage_json", "as_of_date", "adj_open", "adj_high", "adj_low", "adj_close", "market_value",
             "trade_count", "avg_price", "last_bid_price", "last_ask_price"],
            cmd_rows,
        )

        _seed_both(
            scon, pg, "market", "finlab_source_sessions_v1",
            ["session_date", "source_run_id", "positive_close_count", "source_checksum", "observed_at"],
            [(d1, "run_1", 1700, "sha1", f"{d1}T10:00:00Z"), (d0, "run_2", 1720, "sha2", f"{d0}T10:00:00Z")],
        )
        _seed_both(
            scon, pg, "market", "canonical_chip_daily",
            ["stock_id", "date", "market_segment", "foreign_net", "trust_net", "dealer_net", "margin_balance",
             "short_balance", "source", "lineage_json", "as_of_date", "margin_limit", "short_limit",
             "margin_usage_ratio", "short_usage_ratio", "security_lending_sell_balance",
             "broker_balance_index", "broker_buy_sell_ratio", "foreign_buy", "foreign_sell",
             "trust_buy", "trust_sell", "dealer_buy", "dealer_sell"],
            [
                ("2330", d1, "LISTED_OTC", 1200.0, 300.0, -50.0, 25000.0, 1200.0, "finlab", "{}", d1, 100000.0, 20000.0, 25.0, 6.0, 5000.0, 0.4, 1.2, 5000.0, 3800.0, 800.0, 500.0, 200.0, 250.0),
                ("2330", d0, "LISTED_OTC", 1500.0, 450.0, 80.0, 26000.0, 1100.0, "finlab", "{}", d0, 100000.0, 20000.0, 26.0, 5.5, 4800.0, 0.5, 1.35, 6000.0, 4500.0, 900.0, 450.0, 300.0, 220.0),
            ],
        )
        _seed_both(
            scon, pg, "market", "news",
            ["id", "stock_id", "title", "summary", "url", "source", "sentiment", "published_at", "created_at"],
            [
                (1, 10, "TSMC AI surge", "Strong demand", "https://news/1", "cnyes", "positive", self.recent_ts, self.recent_ts),
                (2, 20, "HonHai server growth", "Orders up", "https://news/2", "anue", "neutral", self.older_ts, self.older_ts),
            ],
        )
        _seed_both(
            scon, pg, "market", "external_evidence_items",
            ["id", "source_id", "source_kind", "title", "published_at", "source_url", "symbols_json", "themes_json",
             "allowed_use", "decision_effect", "source_quality_score", "entity_linking_confidence",
             "spam_filter_status", "accepted"],
            [
                (1, "ptt", "post", "2330 strong", f"{d0} 08:00:00", "https://ptt/1", '["2330"]', '["AI"]', "research", "signal", 0.9, 0.95, "pass", 1),
                (2, "gdelt_events", "event", "Taiwan chips", f"{d0} 07:00:00", "https://gdelt/1", '["2330"]', '["AI"]', "research", "context", 0.7, 0.85, "pass", 1),
            ],
        )
        _seed_both(
            scon, pg, "market", "sector_leaders",
            ["sector", "rank", "stock_id", "symbol", "avg_turnover_60d", "computed_at"],
            [
                ("Semiconductor", 1, 10, "2330", 3.5e10, f"{d0}T01:00:00Z"),
                ("Electronics", 1, 20, "2317", 1.2e10, f"{d0}T01:00:00Z"),
            ],
        )
        _seed_both(
            scon, pg, "market", "concept_buzz",
            ["id", "date", "concept", "source", "mention_count", "sentiment_avg", "top_posts"],
            [(1, d0, "AI", "ptt", 42, 0.65, "[]")],
        )
        _seed_both(
            scon, pg, "market", "theme_signals",
            ["id", "date", "concept", "source", "score", "sentiment_avg", "evidence_count", "generated_at"],
            [(1, d0, "AI", "finlab", 0.88, 0.5, 15, f"{d0}T10:00:00Z")],
        )
        _seed_both(
            scon, pg, "market", "canonical_revenue_monthly",
            ["stock_id", "revenue_month", "revenue", "yoy", "mom", "source", "lineage_json", "as_of_date"],
            [("2330", "2026-11", 2.8e11, 28.5, 4.2, "finlab", "{}", d0)],
        )
        _seed_both(
            scon, pg, "market", "canonical_market_index_daily",
            ["symbol", "date", "close", "source", "lineage_json", "as_of_date"],
            [
                ("TWII", d0, 22350.25, "finlab.taiex_total_index", "{}", d0),
                ("TWOII", d0, 255.4, "finlab.otc_index", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "canonical_market_summary_daily",
            ["date", "market_segment", "margin_balance_value", "margin_balance_units", "short_balance_units",
             "margin_balance_change_pct", "short_balance_change_pct", "source", "lineage_json", "as_of_date"],
            [
                (d1, "ALL", 3.1e11, 5.2e6, 2.8e5, 0.4, -0.2, "finlab.summary", "{}", d1),
                (d0, "ALL", 3.15e11, 5.3e6, 2.75e5, 0.5, -0.3, "finlab.summary", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "margin_data",
            ["id", "stock_id", "date", "margin_balance", "short_balance"],
            [(1, 10, d1, 24000, 1200), (2, 10, d0, 25000, 1150)],
        )
        _seed_both(
            scon, pg, "market", "canonical_institutional_amount_daily",
            ["date", "market_segment", "investor", "net_amount", "source", "lineage_json", "as_of_date"],
            [
                (d0, "LISTED", "foreign", 1.25e10, "finlab", "{}", d0),
                (d0, "LISTED", "trust", 3.2e9, "finlab", "{}", d0),
                (d0, "LISTED", "dealer", -1.1e9, "finlab", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "us_market_signals",
            ["id", "date", "sox_return", "gspc_return", "dxy_return", "hy_spread", "hy_spread_chg", "vix_close", "sentiment"],
            [(1, d0, 0.012, 0.006, -0.002, 3.15, -0.04, 15.8, "bullish")],
        )
        _seed_both(
            scon, pg, "market", "canonical_regime_context_daily",
            ["date", "dataset", "field", "category", "value", "text_value", "source", "lineage_json", "as_of_date"],
            [
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_自營商", 1200.0, None, "finlab", "{}", d1),
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_自營商", 540000.0, None, "finlab", "{}", d1),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_lots", "臺股期貨_自營商", 300.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_自營商", 1500.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_amount_k", "臺股期貨_自營商", 135000.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_自營商", 675000.0, None, "finlab", "{}", d0),
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_投信", 8500.0, None, "finlab", "{}", d1),
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_投信", 3825000.0, None, "finlab", "{}", d1),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_lots", "臺股期貨_投信", -200.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_投信", 8300.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_amount_k", "臺股期貨_投信", -90000.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_投信", 3735000.0, None, "finlab", "{}", d0),
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_外資及陸資", -18000.0, None, "finlab", "{}", d1),
                (d1, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_外資及陸資", -8100000.0, None, "finlab", "{}", d1),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_lots", "臺股期貨_外資及陸資", 1500.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_lots", "臺股期貨_外資及陸資", -16500.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_trade_amount_k", "臺股期貨_外資及陸資", 675000.0, None, "finlab", "{}", d0),
                (d0, "futures_institutional_investors_trading_summary", "futures_inst_net_oi_amount_k", "臺股期貨_外資及陸資", -7425000.0, None, "finlab", "{}", d0),
                (d1, "world_index", "world_adj_close", "SP500", 5900.0, None, "finlab", "{}", d1),
                (d0, "world_index", "world_adj_close", "SP500", 5959.0, None, "finlab", "{}", d0),
                (d0, "tw_taifex_futures_large_trader", "oi", "臺股期貨/所有契約", 12000.0, None, "finlab", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "canonical_futures_daily",
            ["symbol", "date", "contract_month", "session", "close", "change", "change_pct", "source", "lineage_json", "as_of_date"],
            [
                ("TXF", d0, "202701", "day", 22400.0, 120.0, 0.54, "finlab", "{}", d0),
                ("TXF", d0, "202701", "night", 22450.0, 50.0, 0.22, "finlab", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "finlab_taxonomy_tags",
            ["symbol", "tag", "tag_type", "source", "weight", "lineage_json", "as_of_date"],
            [
                ("2330", "AI Chips", "industry_theme", "finlab.security_industry_themes", 1.0, "{}", d0),
                ("2330", "Semiconductor", "industry", "finlab.security_categories", 1.0, "{}", d0),
                ("2317", "AI Servers", "subindustry", "finlab.security_industry_themes", 0.8, "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "technical_indicators",
            ["id", "stock_id", "date", "ma5", "ma10", "ma20", "ma60", "rsi14", "macd_hist", "bb_upper", "bb_lower",
             "atr14", "plus_di14", "minus_di14", "adx14", "parabolic_sar", "cci20", "volume_weighted_rsi14",
             "volume_momentum_divergence_13_27_10"],
            [(1, 10, d0, 1010.0, 1005.0, 995.0, 970.0, 62.5, 4.2, 1040.0, 960.0, 18.5, 28.1, 14.2, 24.5, 985.0, 110.2, 63.1, 0.12)],
        )
        _seed_both(
            scon, pg, "market", "chip_data",
            ["id", "symbol", "date", "foreign_buy", "foreign_sell", "foreign_net", "trust_buy", "trust_sell",
             "trust_net", "dealer_buy", "dealer_sell", "dealer_net"],
            [
                (1, "2330", d0, 6000, 4500, 1500, 900, 450, 450, 300, 220, 80),
                (2, "2317", d0, 4000, 4200, -200, 500, 300, 200, 150, 100, 50),
            ],
        )
        _seed_both(
            scon, pg, "market", "market_regime_factor_packets",
            ["date", "schema_version", "score", "level", "factor_json", "contribution_json", "source_json",
             "freshness_json", "missing_reason_json", "lineage_json", "generated_at"],
            [(d0, "v1", 62, "normal", "{}", "{}", "{}", "{}", "{}", "{}", f"{d0}T10:00:00Z")],
        )
        _seed_both(
            scon, pg, "market", "canonical_broker_flow_daily",
            ["stock_id", "date", "market_segment", "buy_shares", "sell_shares", "net_shares", "dominant_net_shares",
             "gross_imbalance_shares", "estimated_amount", "broker_count", "concentration", "source", "lineage_json", "as_of_date"],
            [
                ("2330", d1, "TWSE", 200000.0, 150000.0, 50000.0, 30000.0, 80000.0, 5.0e7, 15, 0.32, "finlab", "{}", d1),
                ("2330", d0, "TWSE", 250000.0, 180000.0, 70000.0, 40000.0, 90000.0, 7.1e7, 18, 0.36, "finlab", "{}", d0),
                ("2317", d0, "TWSE", 120000.0, 140000.0, -20000.0, -10000.0, 35000.0, -3.9e6, 12, 0.25, "finlab", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "canonical_broker_rank_daily",
            ["stock_id", "date", "market_segment", "rank_side", "rank_no", "broker_code", "broker_name",
             "buy_lots", "sell_lots", "net_lots", "source", "lineage_json", "as_of_date"],
            [
                ("2330", d0, "TWSE", "buy", 1, "1440", "ML", 1500.0, 200.0, 1300.0, "finlab", "{}", d0),
                ("2330", d0, "TWSE", "sell", 1, "1590", "UBS", 300.0, 900.0, -600.0, "finlab", "{}", d0),
            ],
        )
        _seed_both(
            scon, pg, "market", "sector_flow",
            ["id", "date", "sector", "foreign_net", "trust_net", "total_net", "turnover_value", "turnover_share",
             "turnover_share_delta", "avg_rsi", "avg_momentum_5d", "stock_count", "up_count", "classification"],
            [
                (1, d0, "Semiconductor", 120.5, 45.0, 165.5, 8.5e10, 0.35, 0.02, 61.5, 0.03, 50, 38, "industry"),
                (2, d0, "NullNetSector", 10.0, 5.0, None, 1.0e9, 0.01, 0.0, 50.0, 0.0, 5, 2, "theme"),
                (3, d1, "Semiconductor", 80.0, 20.0, 100.0, 7.2e10, 0.33, 0.01, 58.0, 0.02, 50, 32, "industry"),
            ],
        )
        _seed_both(
            scon, pg, "market", "sector_flow_stocks",
            ["id", "date", "theme", "symbol", "name", "net_amount", "foreign_net", "trust_net", "volume_ratio", "classification"],
            [
                (1, d0, "AI", "2330", "TSMC", 5.5e9, 4.2e9, 1.3e9, 1.45, "top"),
                (2, d0, "AI", "2317", "HonHai", 2.1e9, 1.5e9, 0.6e9, 1.20, "dark_horse"),
            ],
        )

        # --- Market reads ---
        self._run_case("market.regime.latest_finlab_macro_quality", ("tw_business_indicators", "tw_total_pmi", "tw_total_nmi", "tw_monetary_aggregates", d0, 20))
        self._run_case("market.backtest.bulk_load_prices", (10, 20))
        self._run_case("market.backtest.bulk_load_archived_prices", (json.dumps([10, 20]),), ordered=False)
        self._run_case("market.obsidian_val.latest_closes", (10, 20, d0, d0))
        self._run_case("market.r33_readiness.planned_prediction_dates", (d0, d0, d0, d0))
        self._run_case("market.rfs_liquidity.session_days", (d0,))
        self._run_case("market.rfs_liquidity.values_by_symbols", ("2330", "2317", d1, d0), ordered=False)
        self._run_case("market.canonical_session.verified_coverage", (d1, d0, d1, d0, d1, d0))
        self._run_case("market.chip_reconcile.load_price_rows", (d0,), ordered=False)
        self._run_case("market.chip_reconcile.load_canonical_rows", (d0,), ordered=False)
        self._run_case("market.lineage_guard.next_session_date", (d2,))
        self._run_case("market.news_buzz.detect_recent", (self.now_ts, self.now_ts, self.now_ts, self.now_ts))
        self._run_case("market.paper_etf_benchmarks.marks", (d1, d0, 10, 20))
        self._run_case("market.or_range_audit.load_daily", (d0, "2330", "2317"), ordered=False)
        self._run_case("market.rec_evidence.external_items", (d0, d0, '%"2330"%', '%"2317"%'))
        self._run_case("market.rec_evidence.news_fallback", (10, 20, d0, d0))
        self._run_case("market.sector_corr.load_leaders", ("Semiconductor", "Electronics"))
        self._run_case("market.sector_corr_source.read_snapshot", ("Semiconductor", "Electronics"))

        # dataSources.ts latest_max & latest_count across all 5 tables
        for tbl, latest_val in [
            ("canonical_chip_daily", d0),
            ("canonical_market_daily", d0),
            ("canonical_revenue_monthly", "2026-11"),
            ("concept_buzz", d0),
            ("theme_signals", d0),
        ]:
            self._run_case(f"market.data_sources.latest_max.{tbl}")
            self._run_case(f"market.data_sources.latest_count.{tbl}", (latest_val,))
        self._run_case("market.data_sources.news_latest")
        self._run_case("market.data_sources.quality_max_id")
        self._run_case("market.data_sources.quality_tail", (0,), ordered=False)

        # other.ts market reads
        self._run_case("market.other.canonical_twii_series")
        self._run_case("market.other.breadth_daily", aggregate_float_columns=("market_volume", "market_value"))
        self._run_case("market.other.summary_credit")
        self._run_case("market.other.margin_data_summary")
        self._run_case("market.other.canonical_chip_margin_summary")
        self._run_case("market.other.institutional_amount_summary", aggregate_float_columns=("foreign_net", "trust_net", "dealer_net", "total_net"))
        self._run_case("market.other.us_market_latest")
        self._run_case("market.other.us_market_hy_spread", (d5,))
        self._run_case("market.other.gdelt_events_recent", (d5,))
        self._run_case("market.other.gdelt_pressure_quality")
        self._run_case("market.other.canonical_regime_context", ("tw_taifex_futures_large_trader", "tw_taifex_futures_large_trader", "%臺股期貨%", "%台股期貨%"), ordered=False)
        self._run_case("market.other.canonical_microstructure", aggregate_float_columns=("turnover_amount", "market_value", "trade_count", "bid_ask_spread_bps", "adjusted_ohlc_coverage_pct"))
        self._run_case("market.other.canonical_chip_credit_detail", aggregate_float_columns=("margin_usage_ratio", "short_usage_ratio"))
        self._run_case("market.other.futures_inst_summary")
        self._run_case("market.other.canonical_twoii_series", ("TWOII", "OTC", "TPEX"))
        self._run_case("market.other.canonical_txf_day_series", ("TXF", "TX"))
        self._run_case("market.other.canonical_txf_night_series", ("TXF", "TX"))
        self._run_case("market.other.recent_news")
        self._run_case("market.other.watchlist_taxonomy_tags", ("2330", "2317"))
        self._run_case("market.other.ml_stock_prices_500_a", (10,))
        self._run_case("market.other.ml_tech_indicators_500_a", (10,))
        self._run_case("market.other.ml_chip_data_200", ("2330",))
        self._run_case("market.other.ml_stock_prices_500_b", (10,))
        self._run_case("market.other.ml_tech_indicators_500_b", (10,))
        self._run_case("market.other.regime_factor_packets", (d5,))
        self._run_case("market.other.system_latest_price_count")
        self._run_case("market.other.system_latest_chip_date")
        self._run_case("market.other.system_latest_news")
        self._run_case("market.other.system_total_news_count")
        self._run_case("market.other.broker_flow_5d", ("2330", "2317", d0, d0), ordered=False)
        self._run_case("market.other.latest_chip_by_symbols", (d0, "2330", "2317"), ordered=False)
        self._run_case("system_meta.other.broker_rank_table_exists", runner=self.runners["market"])
        self._run_case("market.other.latest_broker_rank", (d0, "2330", "2317"))
        self._run_case("market.other.latest_broker_flow", (d0, "2330", "2317"), ordered=False)
        self._run_case("market.other.sector_flow_by_date_all", (d0,))
        self._run_case("market.other.sector_flow_by_date_typed", (d0, "industry"))
        self._run_case("market.other.sector_flow_latest_all")
        self._run_case("market.other.sector_flow_latest_typed", ("industry", "industry"))
        self._run_case("market.other.sector_trend_all", ("Semiconductor", 14))
        self._run_case("market.other.sector_trend_typed", ("Semiconductor", 14, "industry"))
        self._run_case("market.other.sector_flow_stocks_by_date_all", (d0,))
        self._run_case("market.other.sector_flow_stocks_by_date_filtered", (d0, "AI", "top"))
        self._run_case("market.other.sector_flow_stocks_latest_all")
        self._run_case("market.other.sector_flow_stocks_latest_filtered", ("AI", "top"))

        # --- Market writes (full-row verification on sector_leaders excluding legacy_rowid) ---
        self._run_case(
            "market.sector_corr.delete_all_leaders",
            verify_d1_sql=f"SELECT {_SECTOR_LEADERS_ALL_COLS} FROM sector_leaders ORDER BY sector, rank",
            verify_pg_sql=f"SELECT {_SECTOR_LEADERS_ALL_COLS} FROM market.sector_leaders ORDER BY sector, rank",
            allow_empty=True,
        )
        self._run_case(
            "market.sector_corr.insert_leader",
            ("Semiconductor", 1, 10, "2330", 3.9e10, f"{d0}T09:00:00Z"),
            verify_d1_sql=f"SELECT {_SECTOR_LEADERS_ALL_COLS} FROM sector_leaders ORDER BY sector, rank",
            verify_pg_sql=f"SELECT {_SECTOR_LEADERS_ALL_COLS} FROM market.sector_leaders ORDER BY sector, rank",
        )

    def test_03_learning_ops_paper_and_multi_domain(self) -> None:
        d0, d1 = self.today_utc, self.yesterday_utc

        # === LEARNING ===
        lscon = self.scons["learning"]
        pg = self.pg_conn
        _seed_both(
            lscon, pg, "learning", "predictions",
            ["id", "stock_id", "model_name", "generated_at", "prediction_date", "horizon", "direction_accuracy",
             "best_model", "forecast_data", "entry_price", "stop_loss", "target1", "target2", "trade_signal",
             "direction_correct", "actual_return_pct", "trade_outcome", "signal_raw", "created_at"],
            [
                (1, 10, "ensemble", f"{d0} 08:00:00", d0, 5, 0.78, 1, '{"p":1}', 1010.0, 960.0, 1080.0, 1120.0, "buy", 1, 0.045, "win", "BUY", f"{d0} 08:00:00"),
                (2, 20, "ensemble", f"{d1} 08:00:00", d1, 5, 0.64, 1, '{"p":2}', 192.0, 180.0, 210.0, 220.0, "hold", 0, -0.012, "loss", "HOLD", f"{d1} 08:00:00"),
            ],
        )
        _sync_identity_seq(lscon, pg, "learning", "predictions", 3)

        # Read label schema version directly from repository contract manifest
        label_ver = str(
            json.loads((REPO_ROOT / "schemas/expected-return-contracts-v1.json").read_text(encoding="utf-8"))[
                "canonical_label_schema_version"
            ]
        )

        _seed_both(
            lscon, pg, "learning", "active8_oof_cohorts",
            ["cohort_id", "generation_mode", "status", "target_semantic_version", "score_semantic_version",
             "model_set_signature", "expected_folds", "created_at", "updated_at"],
            [("coh_1", "purged_oof", "ready", label_ver, "score-v2", "sig_1", 5, f"{d1} 00:00:00", f"{d1} 01:00:00")],
        )
        _seed_both(
            lscon, pg, "learning", "active8_oof_predictions",
            ["cohort_id", "fold_id", "prediction_date", "stock_id", "symbol", "market_segment", "model_name",
             "raw_score", "rank_score", "target_return", "label_known_date", "artifact_version",
             "artifact_checksum", "train_start", "train_end", "test_start", "test_end",
             "target_semantic_version", "score_semantic_version"],
            [("coh_1", 1, d1, 10, "2330", "TWSE", "catboost", 0.85, 0.9, 0.041, d0, "v1", "chk1",
              "2025-01-01", "2026-06-01", "2026-06-02", d1, label_ver, "score-v2")],
        )
        _seed_both(
            lscon, pg, "learning", "allocator_ev_oof_snapshots",
            ["cohort_id", "fold_id", "snapshot_date", "stock_id", "symbol", "market_segment", "forecast_data",
             "score", "score_components", "alpha_context", "alpha_allocation", "recommendation_lane",
             "s12_asof_date", "label_known_date", "model_set_signature", "target_semantic_version",
             "generation_mode", "source_manifest_checksum", "generated_at"],
            [("coh_1", 1, d1, 10, "2330", "TWSE", "{}", 85.0, "{}", "{}", "{}", "main",
              d1, d0, "sig_1", label_ver, "purged_oof", "mchk1", f"{d1} 08:00:00")],
        )
        _seed_both(
            lscon, pg, "learning", "model_accuracy",
            ["id", "stock_id", "model_name", "period", "total_count", "correct_count", "accuracy", "avg_price_error", "profit_factor", "last_updated"],
            [
                (1, 10, "catboost", "30d", 20, 15, 0.75, 0.018, 1.85, f"{d0} 08:00:00"),
                (2, 10, "lightgbm", "30d", 18, 12, 0.667, 0.022, 1.42, f"{d0} 08:00:00"),
            ],
        )
        _seed_both(
            lscon, pg, "learning", "trade_performance",
            ["id", "stock_id", "model_name", "period", "total_trades", "win_trades", "loss_trades", "total_pnl_pct",
             "profit_factor", "expectancy", "avg_pnl_r", "last_updated"],
            [
                (1, 10, "catboost", "30d", 10, 7, 3, 14.5, 2.1, 1.45, 0.85, f"{d0} 08:00:00"),
                (2, 10, "lightgbm", "30d", 8, 4, 4, 2.0, None, 0.25, 0.10, f"{d0} 08:00:00"),
            ],
        )
        _seed_both(
            lscon, pg, "learning", "strategy_label_matrix_runs_v4",
            ["producer_run_id", "signal_date", "labeler_version", "status", "reference_candidate_count",
             "strategy_count", "expected_cell_count", "persisted_cell_count", "strategy_registry_checksum", "reference_contract_version"],
            [("run_mat_1", d0, "v4.2", "ready", 2, 2, 2, 2, "chk1", "ref1")],
        )
        _seed_both(
            lscon, pg, "learning", "strategy_label_matrix_v4",
            ["signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version", "strategy_status",
             "alpha_bucket", "family_id", "production_owner", "strategy_hit", "evaluable", "weak_label",
             "affinity", "position_weight", "overlap", "labeler_version", "strategy_registry_checksum",
             "reference_contract_version"],
            [
                (d0, "2330", "run_mat_1", "strat_a", "1", "active", "mom", "fam1", 1, 1, 1, 0.8, 0.9, 0.5, 0.1, "v4.2", "chk1", "ref1"),
                (d0, "2317", "run_mat_1", "strat_b", "1", "active", "val", "fam2", 1, 1, 1, 0.7, 0.8, 0.4, 0.2, "v4.2", "chk1", "ref1"),
            ],
        )
        _seed_both(
            lscon, pg, "learning", "selection_reference_snapshots_v1",
            ["producer_run_id", "signal_date", "symbol", "hard_gate_passed", "hard_gate_reason",
             "feature_available", "strategy_labeled", "strategy_selected", "selection_stage",
             "strategy_labeler_version", "strategy_registry_checksum", "feature_contract_version"],
            [("run_mat_1", d0, "2330", 1, "ok", 1, 1, 1, "final_selection", "v4.2", "chk1", "fc1")],
        )
        _seed_both(
            lscon, pg, "learning", "strategy_spec_registry",
            ["strategy_id", "version", "name", "status", "owner", "alpha_bucket", "family_id", "variant_id",
             "owner_type", "promotion_status", "supported_regimes_json", "thesis", "thresholds_json",
             "candidate_policy_json", "risk_notes_json", "source_refs_json", "created_by", "created_at", "updated_at"],
            [("strat_a", "1", "Momentum A", "active", "core", "mom", "fam1", "v1", "prod", "promoted", "[]", "t", "{}", "{}", "{}", "[]", "sys", f"{d0} 01:00:00", f"{d0} 02:00:00")],
        )

        self._run_case("learning.backtest.bulk_load_ensemble_signals", (10, 20))
        self._run_case("learning.l4_alpha_ev.oof_training_rows", ("coh_1", "coh_1", d0, d0, 100))
        self._run_case("learning.other.ml_model_accuracy_30d", (10,), ordered=False)
        self._run_case(
            "learning.other.ml_insert_manual_prediction",
            (10, 0.71, '{"manual":true}', "buy", 1020.0, 970.0, 1090.0, 1140.0),
            verify_full_row_table="predictions",
            verify_full_row_order_by="id ASC",
            clock_columns=("generated_at", "created_at"),
        )
        self._run_case("learning.other.ml_latest_ensemble_prediction", (10,))
        self._run_case("learning.other.trade_perf_by_stock", (10,))
        self._run_case("learning.other.trade_perf_summary")
        self._run_case("learning.other.model_accuracy_by_stock", (10,))
        self._run_case("learning.other.model_accuracy_summary")
        self._run_case("learning.other.system_latest_prediction_date")
        self._run_case("learning.other.strategy_matrix_hits", ("run_mat_1", "run_mat_1", "v4.2", "v4.3"))
        self._run_case("learning.other.selection_ref_candidate_count", ("run_mat_1", "v4.2", "v4.3"))
        self._run_case("learning.other.matrix_run_ready", ("run_mat_1", "v4.2", "v4.3"))
        self._run_case("learning.other.strategy_spec_active")
        self._run_case("learning.other.ensemble_prediction_history", (14,))

        # === OPS ===
        oscon = self.scons["ops"]
        _seed_both(
            oscon, pg, "ops", "observability_events",
            ["id", "event_id", "date", "severity", "domain", "source", "status", "title", "summary", "owner", "evidence", "created_at"],
            [(1, "ev_1", d0, "ok", "chip_institutional_reconcile_v1", "chip-reconcile", "ok", "T1", "S1", "worker", '{"status":"ok"}', f"{d0} 08:00:00")],
        )
        _sync_identity_seq(oscon, pg, "ops", "observability_events", 2)

        _seed_both(
            oscon, pg, "ops", "finlab_backfill_runs",
            ["run_id", "generated_at", "dataset_count", "finlab_rows", "gap_fill_rows", "value_conflicts", "checksum", "status", "created_at"],
            [
                ("bf_1", f"{d1}T10:00:00Z", 12, 10000, 5, 0, "c1", "ready", f"{d1} 10:00:00"),
                ("bf_2", f"{d0}T10:00:00Z", 14, 12500, 2, 1, "c2", "ready", f"{d0} 10:00:00"),
            ],
        )
        _seed_both(
            oscon, pg, "ops", "gap_fill_candidates",
            ["id", "run_id", "dataset_lane", "canonical_table", "stock_id", "date", "decision", "lineage_json", "generated_at", "created_at"],
            [
                (1, "bf_2", "price", "canonical_market_daily", "2330", d0, "candidate", "{}", f"{d0}T10:00:00Z", f"{d0} 10:00:00"),
                (2, "bf_2", "price", "canonical_market_daily", "2317", d0, "quarantine", "{}", f"{d0}T10:00:00Z", f"{d0} 10:00:00"),
            ],
        )
        _seed_both(
            oscon, pg, "ops", "source_diff_report",
            ["id", "run_id", "dataset_lane", "source", "generated_at", "finlab_rows", "stockvision_rows",
             "missing_in_stockvision", "value_conflicts", "report_json", "checksum"],
            [
                (1, "bf_2", "price", "finlab", f"{d0}T10:00:00Z", 1700, 1698, 2, 1, '{"summary":{"stockvision_observed":true}}', "chk1"),
                (2, "bf_2", "restrictions", "finlab", f"{d0}T10:00:00Z", 20, 0, 0, 0, '{"summary":{"stockvision_observed":false}}', "chk2"),
            ],
        )
        _seed_both(
            oscon, pg, "ops", "system_logs",
            ["id", "level", "cron_name", "message", "meta", "created_at"],
            [
                (1, "info", "update", "Done", "{}", f"{d1} 08:00:00"),
                (2, "error", "screener", "Warn", "{}", f"{d0} 08:00:00"),
            ],
        )
        _seed_both(
            oscon, pg, "ops", "screener_funnel_runs",
            ["run_id", "date", "status", "universe_count", "candidate_count", "final_count", "emerging_count", "metadata", "created_at"],
            [("fr_1", d0, "success", 1800, 60, 12, 2, "{}", f"{d0} 11:00:00")],
        )
        _seed_both(
            oscon, pg, "ops", "screener_funnel_items",
            ["id", "run_id", "date", "symbol", "name", "stage", "decision", "reason_code", "score_before", "score_after", "rank", "evidence", "created_at"],
            [
                (1, "fr_1", d0, "2330", "TSMC", "l1_candidate_seed_after_overlay", "selected", "pass", 80.0, 88.5, 1, "{}", f"{d0} 11:01:00"),
                (2, "fr_1", d0, "2317", "HonHai", "layer3_formal_ml_gate", "drop", "low_ev", 72.0, 68.0, 2, "{}", f"{d0} 11:02:00"),
                # Same symbol and second as id 1: D1 lists the earlier stage name first.
                (3, "fr_1", d0, "2330", "TSMC", "buzz_evidence", "pass", "ok", 80.0, 80.0, 1, "{}", f"{d0} 11:01:00"),
            ],
        )

        self._run_case(
            "ops.chip_reconcile.persist_event",
            ("ev_2", d0, "warn", "chip_institutional_reconcile_v1", "chip-reconcile", "retrying", "T2", "S2", "worker", '{"attempt":1}'),
            verify_full_row_table="observability_events",
            verify_full_row_order_by="id ASC",
            clock_columns=("created_at",),
        )
        self._run_case("ops.chip_reconcile.load_receipts", ("chip_institutional_reconcile_v1", d0, d1))
        self._run_case("ops.data_sources.gap_fill_latest_run")
        self._run_case("ops.data_sources.gap_fill_candidates", ("bf_2",))
        self._run_case("ops.data_sources.gap_fill_source_diff", ("bf_2",))
        self._run_case("ops.other.system_logs_all", (10,))
        self._run_case("ops.other.system_logs_by_level", ("error", 10))
        self._run_case("ops.other.funnel_latest_success_run", (d0,))
        self._run_case("ops.other.funnel_latest_any_run", (d0,))
        self._run_case("ops.other.funnel_selected_seed_symbols", ("fr_1",), json_columns=("symbols",))
        self._run_case("ops.other.funnel_stage_counts", ("fr_1",), ordered=False)
        self._run_case("ops.other.funnel_l3_reasons", ("fr_1",), ordered=False)
        self._run_case("ops.other.funnel_items_by_symbols", ("fr_1", "2330", "2317"))

        # === PAPER ===
        pscon = self.scons["paper"]
        _seed_both(
            pscon, pg, "paper", "paper_or_range_v1",
            ["account_id", "trade_date", "symbol", "or_high", "or_low", "source", "latched_ms", "revisions_json", "subscribed_at"],
            [(1, d0, "2330", 1022.0, 1009.0, "streaming", 1735174800000, "[]", f"{d0}T08:55:00+08:00")],
        )
        self._run_case("paper.or_range_audit.load_rows", (1, d0))

        # === MULTI-DOMAIN (`paper_order_ab_service.py`: paper + core + learning) ===
        # Seed matching rows in multi_scon + PG paper/core/learning
        self.multi_scon.execute(
            "INSERT INTO paper_accounts (id, name) VALUES (1, 'Main Paper')"
        )
        self.multi_scon.execute(
            "INSERT INTO stocks (id, symbol, name, market) VALUES (910, '2454', 'MediaTek', 'TWSE')"
        )
        self.multi_scon.execute(
            "INSERT INTO paper_orders (id, account_id, symbol, side, shares, price, total_cost, source, created_at) "
            "VALUES (901, 1, '2454', 'buy', 1000, 1300.0, 1300000.0, 'auto_ml', ?)",
            (self.recent_ts,),
        )
        self.multi_scon.execute(
            "INSERT INTO predictions (id, stock_id, model_name, generated_at, direction_accuracy, verified_at, actual_return_pct) "
            "VALUES (901, 910, 'ResidualMLP', ?, 0.72, ?, 0.035), (902, 910, 'ResidualMLP::challenger', ?, 0.79, ?, 0.035)",
            (self.recent_ts, self.now_ts, self.recent_ts, self.now_ts),
        )
        self.multi_scon.commit()
        with pg.cursor() as cur:
            cur.execute("INSERT INTO paper.paper_accounts (id, name) VALUES (1, 'Main Paper')")
            cur.execute("INSERT INTO core.stocks (id, symbol, name, market) VALUES (910, '2454', 'MediaTek', 'TWSE')")
            cur.execute(
                "INSERT INTO paper.paper_orders (id, account_id, symbol, side, shares, price, total_cost, source, created_at) "
                "VALUES (901, 1, '2454', 'buy', 1000, 1300.0, 1300000.0, 'auto_ml', %s)",
                (self.recent_ts,),
            )
            cur.execute(
                "INSERT INTO learning.predictions (id, stock_id, model_name, generated_at, direction_accuracy, verified_at, actual_return_pct) "
                "VALUES (901, 910, 'ResidualMLP', %s, 0.72, %s, 0.035), (902, 910, 'ResidualMLP::challenger', %s, 0.79, %s, 0.035)",
                (self.recent_ts, self.now_ts, self.recent_ts, self.now_ts),
            )
        pg.commit()
        self._run_case("multi.paper_order_ab.load_by_model", ("-90 days",), runner=self.multi_runner, ordered=False)

    # =========================================================================
    # SPEC CONCURRENCY RULE #6: Real 2-Connection PG16 Race Tests + Mutation Proofs
    # =========================================================================

    def _run_sector_leaders_race(self, *, use_lock: bool, first_writer: str) -> tuple[bool, list[str], list[tuple[Any, ...]]]:
        import psycopg  # type: ignore[import-not-found]

        ts_c = extract_ts_pg_constants("worker/src/lib/sectorCorrelation.ts", REPO_ROOT)
        timeout_sql = ts_c["SECTOR_LEADERS_LOCK_TIMEOUT_PG_SQL"]
        lock_sql = ts_c["SECTOR_LEADERS_REFRESH_LOCK_PG_SQL"]
        del_sql = ts_c["DELETE_ALL_SECTOR_LEADERS_PG_SQL"]
        ins_sql = ts_c["INSERT_SECTOR_LEADER_PG_SQL"]

        # Reset sector_leaders cleanly
        with psycopg.connect(self.dsn, autocommit=True) as prep:
            prep.execute("DELETE FROM market.sector_leaders")

        first_entered = threading.Event()
        release_first = threading.Event()
        errors: list[str] = []

        def writer(tag: str, sym: str, is_first: bool) -> None:
            try:
                if not is_first:
                    first_entered.wait(timeout=3.0)
                with psycopg.connect(self.dsn, autocommit=False) as con:
                    with psycopg.RawCursor(con) as cur:
                        if use_lock:
                            cur.execute(timeout_sql)
                            cur.execute(lock_sql)
                        if is_first:
                            cur.execute(del_sql)
                            cur.execute(ins_sql, ("Semiconductor", 1, 10 if sym == "2330" else 20, sym, 1.0e10, "2026-12-26T00:00:00Z"))
                            first_entered.set()
                            release_first.wait(timeout=3.0)
                        else:
                            cur.execute(del_sql)
                            cur.execute(ins_sql, ("Semiconductor", 1, 10 if sym == "2330" else 20, sym, 2.0e10, "2026-12-26T00:01:00Z"))
                    con.commit()
            except Exception as exc:
                errors.append(f"{tag}:{type(exc).__name__}:{exc}")

        a_first = first_writer == "A"
        t_a = threading.Thread(target=writer, args=("A", "2330", a_first))
        t_b = threading.Thread(target=writer, args=("B", "2317", not a_first))
        t_a.start()
        t_b.start()
        if not use_lock:
            # Give second writer a brief window to execute DELETE+INSERT concurrently against first writer's uncommitted insert
            first_entered.wait(timeout=3.0)
            threading.Event().wait(0.2)
            release_first.set()
        else:
            first_entered.wait(timeout=3.0)
            threading.Event().wait(0.15)
            release_first.set()
        t_a.join(timeout=8.0)
        t_b.join(timeout=8.0)

        with psycopg.connect(self.dsn, autocommit=True) as chk:
            rows = chk.execute("SELECT sector, rank, symbol FROM market.sector_leaders ORDER BY sector, rank").fetchall()
        ok = len(errors) == 0 and len(rows) == 1
        return ok, errors, rows

    def test_04_concurrency_race_sector_leaders_both_orderings_and_mutation(self) -> None:
        # Both orderings WITH lock MUST succeed with clean single-winner snapshot
        for first in ("A", "B"):
            ok, errs, rows = self._run_sector_leaders_race(use_lock=True, first_writer=first)
            self.assertTrue(ok, f"Locked sector_leaders race (first={first}) failed: errs={errs} rows={rows}")
            expected_winner = "2317" if first == "A" else "2330"
            self.assertEqual(rows, [("Semiconductor", 1, expected_winner)])

        # Mutation proof: removing lock causes UniqueViolation / race failure (FAILS RED!)
        ok_nolock, errs_nolock, _ = self._run_sector_leaders_race(use_lock=False, first_writer="A")
        self.assertFalse(ok_nolock, f"Mutation proof failed: unlocked sector_leaders race unexpectedly succeeded! errs={errs_nolock}")
        self.assertTrue(any("UniqueViolation" in e or "DeadlockDetected" in e for e in errs_nolock), errs_nolock)

    def _run_alert_rules_quota_race(self, *, use_lock: bool, first_conn: str, user_a: int, user_b: int) -> tuple[int, int]:
        import psycopg  # type: ignore[import-not-found]

        ts_c = extract_ts_pg_constants("worker/src/routes/other.ts", REPO_ROOT)
        timeout_sql = ts_c["ALERT_RULES_LOCK_TIMEOUT_PG_SQL"]
        lock_sql = ts_c["ALERT_RULES_USER_QUOTA_LOCK_PG_SQL"]
        cnt_sql = ts_c["OTHER_ALERTS_ACTIVE_COUNT_PG_SQL"]
        ins_sql = ts_c["OTHER_ALERTS_INSERT_PG_SQL"]

        with psycopg.connect(self.dsn, autocommit=True) as prep:
            for uid in {user_a, user_b}:
                prep.execute("DELETE FROM core.alert_rules WHERE user_id = %s", (uid,))
                for i in range(19):
                    prep.execute(
                        "INSERT INTO core.alert_rules (user_id, stock_id, rule_type, threshold, is_active) "
                        "VALUES (%s, 10, 'price_above', %s, 1)",
                        (uid, 1000.0 + i),
                    )

        barrier = threading.Barrier(2)
        first_checked = threading.Event()
        release_first = threading.Event()
        inserted = {"A": 0, "B": 0}

        def worker(tag: str, uid: int, is_first: bool) -> None:
            with psycopg.connect(self.dsn, autocommit=False) as con:
                with psycopg.RawCursor(con) as cur:
                    if not use_lock:
                        # Synchronize both connections to read cnt==19 before either inserts
                        cnt = cur.execute(cnt_sql, (uid,)).fetchone()[0]
                        barrier.wait(timeout=5.0)
                        if cnt < 20:
                            cur.execute(ins_sql, (uid, 10, f"rule_{tag}", 2000.0))
                            inserted[tag] = 1
                    else:
                        if not is_first:
                            first_checked.wait(timeout=3.0)
                        cur.execute(timeout_sql)
                        cur.execute(lock_sql, (str(uid),))
                        cnt = cur.execute(cnt_sql, (uid,)).fetchone()[0]
                        if is_first:
                            first_checked.set()
                            release_first.wait(timeout=3.0)
                        if cnt < 20:
                            cur.execute(ins_sql, (uid, 10, f"rule_{tag}", 2000.0))
                            inserted[tag] = 1
                con.commit()

        a_first = first_conn == "A"
        t_a = threading.Thread(target=worker, args=("A", user_a, a_first))
        t_b = threading.Thread(target=worker, args=("B", user_b, not a_first))
        t_a.start()
        t_b.start()
        if use_lock:
            first_checked.wait(timeout=3.0)
            threading.Event().wait(0.15)
            release_first.set()
        t_a.join(timeout=8.0)
        t_b.join(timeout=8.0)

        with psycopg.connect(self.dsn, autocommit=True) as chk:
            cnt_a = chk.execute("SELECT COUNT(*) FROM core.alert_rules WHERE user_id = %s AND is_active = 1", (user_a,)).fetchone()[0]
            cnt_b = chk.execute("SELECT COUNT(*) FROM core.alert_rules WHERE user_id = %s AND is_active = 1", (user_b,)).fetchone()[0]
        return cnt_a, cnt_b

    def test_05_concurrency_race_alert_rules_quota_both_orderings_and_mutation(self) -> None:
        # Both orderings on SAME user_id=1 WITH lock MUST cap active rules at exactly 20!
        for first in ("A", "B"):
            cnt_a, _ = self._run_alert_rules_quota_race(use_lock=True, first_conn=first, user_a=1, user_b=1)
            self.assertEqual(cnt_a, 20, f"Locked alert_rules quota race (first={first}) overflowed: {cnt_a}")

        # Different users (user 1 vs user 2) both insert rule #20 cleanly without colliding
        cnt_1, cnt_2 = self._run_alert_rules_quota_race(use_lock=True, first_conn="A", user_a=1, user_b=2)
        self.assertEqual((cnt_1, cnt_2), (20, 20))

        # Mutation proof: removing lock lets BOTH concurrent requests read cnt==19 and overflow quota to 21!
        cnt_nolock, _ = self._run_alert_rules_quota_race(use_lock=False, first_conn="A", user_a=1, user_b=1)
        self.assertEqual(cnt_nolock, 21, f"Mutation proof failed: expected unlocked quota overflow to 21, got {cnt_nolock}")

    def _run_auth_approval_race(self, *, use_lock: bool, first_action: str, uid_a: int, uid_b: int) -> tuple[int, str]:
        import psycopg  # type: ignore[import-not-found]

        ts_c = extract_ts_pg_constants("worker/src/routes/auth.ts", REPO_ROOT)
        timeout_sql = ts_c["AUTH_USER_APPROVAL_LOCK_TIMEOUT_PG_SQL"]
        lock_sql = ts_c["AUTH_USER_APPROVAL_LOCK_PG_SQL"]
        plain_select_sql = ts_c["AUTH_ADMIN_FIND_USER_FOR_APPROVE_PG_SQL"]
        upd_sql = ts_c["AUTH_ADMIN_UPDATE_APPROVAL_STATUS_PG_SQL"]

        with psycopg.connect(self.dsn, autocommit=True) as prep:
            for uid in {uid_a, uid_b}:
                prep.execute("UPDATE core.users SET approval_status = 'pending' WHERE id = %s", (uid,))

        barrier = threading.Barrier(2)
        first_locked = threading.Event()
        release_first = threading.Event()
        transitions: list[str] = []

        def admin_op(action: str, uid: int, is_first: bool) -> None:
            new_status = "approved" if action == "approve" else "rejected"
            with psycopg.connect(self.dsn, autocommit=False) as con:
                with psycopg.RawCursor(con) as cur:
                    if not use_lock:
                        row = cur.execute(plain_select_sql, (uid,)).fetchone()
                        barrier.wait(timeout=5.0)
                        if row and row[3] == "pending":
                            cur.execute(upd_sql, (new_status, uid))
                            transitions.append(new_status)
                    else:
                        if not is_first:
                            first_locked.wait(timeout=3.0)
                        cur.execute(timeout_sql)
                        row = cur.execute(lock_sql, (uid,)).fetchone()
                        if is_first:
                            first_locked.set()
                            release_first.wait(timeout=3.0)
                        if row and row[3] == "pending":
                            cur.execute(upd_sql, (new_status, uid))
                            transitions.append(new_status)
                con.commit()

        approve_first = first_action == "approve"
        t_app = threading.Thread(target=admin_op, args=("approve", uid_a, approve_first))
        t_rej = threading.Thread(target=admin_op, args=("reject", uid_b, not approve_first))
        t_app.start()
        t_rej.start()
        if use_lock:
            first_locked.wait(timeout=3.0)
            threading.Event().wait(0.15)
            release_first.set()
        t_app.join(timeout=8.0)
        t_rej.join(timeout=8.0)

        with psycopg.connect(self.dsn, autocommit=True) as chk:
            final_status = chk.execute("SELECT approval_status FROM core.users WHERE id = %s", (uid_a,)).fetchone()[0]
        return len(transitions), final_status

    def test_06_concurrency_race_auth_approval_both_orderings_and_mutation(self) -> None:
        # Both orderings on SAME pending user id=3 WITH FOR UPDATE lock -> EXACTLY 1 transition wins!
        n1, st1 = self._run_auth_approval_race(use_lock=True, first_action="approve", uid_a=3, uid_b=3)
        self.assertEqual((n1, st1), (1, "approved"))

        n2, st2 = self._run_auth_approval_race(use_lock=True, first_action="reject", uid_a=3, uid_b=3)
        self.assertEqual((n2, st2), (1, "rejected"))

        # Different pending users (id=3 vs id=4) both transition independently
        n_diff, _ = self._run_auth_approval_race(use_lock=True, first_action="approve", uid_a=3, uid_b=4)
        self.assertEqual(n_diff, 2)

        # Mutation proof: removing FOR UPDATE lets BOTH admins read 'pending' and double-transition (overwrite)!
        n_nolock, _ = self._run_auth_approval_race(use_lock=False, first_action="approve", uid_a=3, uid_b=3)
        self.assertEqual(n_nolock, 2, f"Mutation proof failed: expected 2 concurrent transitions without FOR UPDATE, got {n_nolock}")

    def _verify_chat_session_insert_returning_id(
        self,
        params: tuple[Any, ...],
        *,
        pg_sql_override: str | None = None,
    ) -> int:
        import psycopg  # type: ignore[import-not-found]
        from pg_native_parity import compare_result_sets

        spec = CATALOG["core.other.chat_session_insert"]
        scon = self.scons["core"]
        pg = self.pg_conn
        pg_sql = pg_sql_override if pg_sql_override is not None else spec.pg_sql

        scur = scon.execute(spec.d1_sql, params)
        s_last_id = scur.lastrowid
        s_rc = scur.rowcount
        scon.commit()

        with psycopg.RawCursor(pg) as pcur:
            pcur.execute(pg_sql, params)
            p_rc = pcur.rowcount
            p_cols = [d.name for d in pcur.description] if pcur.description else []
            p_rows = pcur.fetchall() if p_cols else []
        pg.commit()

        self.assertEqual(s_rc, 1)
        self.assertEqual(p_rc, 1)
        self.assertEqual(p_cols, ["id"], f"PG chat_session_insert MUST return ['id'] via RETURNING id, got {p_cols}")
        self.assertEqual(len(p_rows), 1)
        self.assertEqual(
            p_rows[0][0],
            s_last_id,
            f"PG RETURNING id ({p_rows[0][0]}) != SQLite last_row_id ({s_last_id})",
        )

        # Full-row all-column verification across core.chat_sessions
        s_all = scon.execute("SELECT * FROM chat_sessions ORDER BY id ASC")
        s_all_cols = [d[0] for d in s_all.description]
        s_all_rows = s_all.fetchall()
        with pg.cursor() as chk:
            chk.execute("SELECT * FROM core.chat_sessions ORDER BY id ASC")
            p_all_cols = [d.name for d in chk.description]
            p_all_rows = chk.fetchall()
        rep = compare_result_sets(
            "core.other.chat_session_insert",
            s_all_cols,
            s_all_rows,
            p_all_cols,
            p_all_rows,
            ordered=True,
            clock_columns=("created_at", "updated_at"),
        )
        self.assertTrue(rep.ok, f"Full-row parity failed for chat_session_insert: {rep.to_dict()}")
        if pg_sql_override is None:
            self.executed_ids.add("core.other.chat_session_insert")
        return int(p_rows[0][0])

    def test_07_f1_chat_session_insert_returning_id_and_mutation(self) -> None:
        """CR r1 F1: PG INSERT INTO core.chat_sessions returns exact id matching SQLite last_row_id;
        stripping RETURNING id MUST fail RED!
        """
        import psycopg  # type: ignore[import-not-found]

        spec = CATALOG["core.other.chat_session_insert"]
        mutated_pg_sql = spec.pg_sql.replace(" RETURNING id", "")
        self.assertNotEqual(mutated_pg_sql, spec.pg_sql)

        # Run mutated PG SQL inside a rolled-back savepoint/transaction so DB stays clean
        with psycopg.connect(self.dsn, autocommit=False) as con:
            with psycopg.RawCursor(con) as cur:
                cur.execute(mutated_pg_sql, ("1", 30, "Mutated No Returning"))
                p_cols = [d.name for d in cur.description] if cur.description else []
            con.rollback()
        self.assertEqual(p_cols, [], "Expected mutated INSERT without RETURNING id to return 0 columns")
        with self.assertRaises(AssertionError):
            self.assertEqual(p_cols, ["id"])

    def test_08_f2_news_buzz_millisecond_dup_url_and_legacy_cnyes_parity(self) -> None:
        """CR r1 F2: Verify DETECT_NEWS_BUZZ_PG_SQL 100% matches main's NEWS_BUZZ_SQL on:
        1) millisecond cutoff (`...01:00:00.500Z`, proving `julianday($2) - 1` vs broken `sqlite_datetime`),
        2) duplicate `url` across multiple stocks (both rows projected with `id, title, url, sentiment`),
        3) legacy `鉅亨網%` exclusion + NULL source preservation.
        """
        import psycopg  # type: ignore[import-not-found]

        scon = self.scons["market"]
        pg = self.pg_conn
        cutoff = "2026-12-26T01:00:00.500Z"

        # Seed isolated high-ID rows in a fixed historical window cleanly separated from test_02's live UTC rows
        f2_rows = [
            # 1a. 100ms BEFORE exact 24h boundary (2026-12-25T01:00:00.500Z) -> MUST BE EXCLUDED
            (9001, 10, "Too early by 100ms", "s", "https://f2/early", "udn", "positive", "2026-12-25T01:00:00.400Z", "2026-12-25T01:00:00.450Z"),
            # 1b. 100ms AFTER exact 24h boundary -> MUST BE INCLUDED
            (9002, 10, "Inside 24h by 100ms", "s", "https://f2/inside-ms", "udn", "positive", "2026-12-25T01:00:00.600Z", "2026-12-25T01:00:00.650Z"),
            # 1c. After upper cutoff -> MUST BE EXCLUDED
            (9003, 10, "After cutoff by 100ms", "s", "https://f2/after", "udn", "positive", "2026-12-26T01:00:00.600Z", "2026-12-26T01:00:00.610Z"),
            # 2a/2b. Duplicate URL across 2 stocks at identical timestamp -> BOTH returned in id DESC order
            (9004, 10, "AI chip rally multi-stock", "s", "https://f2/dup-url", "udn", "positive", "2026-12-25T15:00:00.000Z", "2026-12-25T15:01:00.000Z"),
            (9005, 20, "AI chip rally multi-stock", "s", "https://f2/dup-url", "udn", "positive", "2026-12-25T15:00:00.000Z", "2026-12-25T15:01:00.000Z"),
            # 3a/3b. Legacy CNYES rows -> MUST BE EXCLUDED
            (9006, 10, "Legacy cnyes exact", "s", "https://f2/cnyes1", "鉅亨網", "positive", "2026-12-25T20:00:00.000Z", "2026-12-25T20:01:00.000Z"),
            (9007, 10, "Legacy cnyes prefix", "s", "https://f2/cnyes2", "鉅亨網新聞", "negative", "2026-12-25T21:00:00.000Z", "2026-12-25T21:01:00.000Z"),
            # 3c. NULL source -> MUST BE INCLUDED via COALESCE(source, '') NOT LIKE '鉅亨網%'
            (9008, 10, "Null source news", "s", None, None, "neutral", "2026-12-25T22:00:00.000Z", "2026-12-25T22:01:00.000Z"),
        ]
        _seed_both(
            scon, pg, "market", "news",
            ["id", "stock_id", "title", "summary", "url", "source", "sentiment", "published_at", "created_at"],
            f2_rows,
        )
        try:
            spec = CATALOG["market.news_buzz.detect_recent"]
            params = (cutoff, cutoff, cutoff, cutoff)
            rep = self.runners["market"].run_case(
                ParityCase(
                    case_id="market.news_buzz.detect_recent:f2_edge_cases",
                    domain="market",
                    direction="read",
                    d1_sql=spec.d1_sql,
                    pg_sql=spec.pg_sql,
                    params=params,
                    ordered=True,
                )
            )
            self.assertTrue(rep.ok, f"F2 newsBuzz parity FAILED: {rep.to_dict()}")

            # Verify exact expected IDs: [9008, 9005, 9004, 9002] (9001 excluded by ms, 9003 after cutoff, 9006/9007 excluded by 鉅亨網%)
            with psycopg.RawCursor(pg) as cur:
                cur.execute(spec.pg_sql, params)
                got_ids = [r[0] for r in cur.fetchall() if r[0] >= 9000]
            self.assertEqual(got_ids, [9008, 9005, 9004, 9002])

            # Mutation proof: reverting `julianday($2) - 1` back to `julianday(sqlite_datetime($2, '-1 day'))`
            # truncates `.500Z` -> `.000Z`, wrongly including 9001 (`.400Z`) and failing parity RED!
            broken_pg_sql = spec.pg_sql.replace(
                "sv_compat.julianday($2) - 1",
                "sv_compat.julianday(sv_compat.sqlite_datetime($2, '-1 day'))",
            )
            self.assertNotEqual(broken_pg_sql, spec.pg_sql)
            broken_rep = self.runners["market"].run_case(
                ParityCase(
                    case_id="market.news_buzz.detect_recent:f2_ms_mutation",
                    domain="market",
                    direction="read",
                    d1_sql=spec.d1_sql,
                    pg_sql=broken_pg_sql,
                    params=params,
                    ordered=True,
                )
            )
            self.assertFalse(broken_rep.ok, "Mutation proof failed: broken sqlite_datetime(-1 day) unexpectedly passed ms parity!")
        finally:
            scon.execute("DELETE FROM news WHERE id >= 9000")
            scon.commit()
            with pg.cursor() as cur:
                cur.execute("DELETE FROM market.news WHERE id >= 9000")
            pg.commit()

    def test_09_f3_same_day_deterministic_order_after_update_and_mutation(self) -> None:
        """CR r1 F3: All 4 same-day multi-row queries in other.ts MUST stay deterministic and pick the
        preferred FinLab primary source even after UPDATE moves a tuple's heap ctid under seq scan
        (`enable_indexscan = off`), and stripping the tie-breakers MUST flip the picked row (RED)!
        """
        import psycopg  # type: ignore[import-not-found]

        scon = self.scons["market"]
        pg = self.pg_conn
        test_date = "2099-01-15"  # Strictly newest date so it is first in date DESC

        def _pg_seqscan_query(sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
            with psycopg.connect(self.dsn, autocommit=False) as con:
                with psycopg.RawCursor(con) as cur:
                    cur.execute("SET LOCAL enable_indexscan = off")
                    cur.execute("SET LOCAL enable_bitmapscan = off")
                    cur.execute(sql, params)
                    rows = cur.fetchall()
                con.rollback()
            return rows

        # Seed same-day multi-source rows across all 3 canonical tables
        _seed_both(
            scon, pg, "market", "canonical_regime_context_daily",
            ["date", "dataset", "field", "category", "value", "text_value", "source", "lineage_json", "as_of_date"],
            [
                (test_date, "tw_business_indicators", "business_signal_score", "market", 34.0, None, "finlab.tw_business_indicators", "{}", test_date),
                (test_date, "tw_business_indicators", "business_signal_score", "market", 28.0, None, "ndc.fallback", "{}", test_date),
            ],
        )
        _seed_both(
            scon, pg, "market", "canonical_market_index_daily",
            ["symbol", "date", "close", "source", "lineage_json", "as_of_date"],
            [
                ("TWOII", test_date, 250.10, "tpex.openapi.tpex_index", "{}", test_date),
                ("TWOII", test_date, 251.25, "finlab.etl.finlab_tw_stock_market_ind", "{}", test_date),
            ],
        )
        _seed_both(
            scon, pg, "market", "canonical_futures_daily",
            ["symbol", "date", "contract_month", "session", "close", "change", "change_pct", "source", "lineage_json", "as_of_date"],
            [
                ("TXF", test_date, "209901", "day", 22300.0, 50.0, 0.22, "taifex.fallback", "{}", test_date),
                ("TXF", test_date, "209901", "day", 22480.0, 120.0, 0.54, "finlab.futures_price", "{}", test_date),
                ("TXF", test_date, "209901", "night", 22310.0, 10.0, 0.04, "taifex.fallback", "{}", test_date),
                ("TXF", test_date, "209901", "night", 22495.0, 15.0, 0.07, "finlab.futures_price", "{}", test_date),
            ],
        )
        try:
            # 1. canonical_regime_context: UPDATE primary finlab row to move its heap ctid AFTER ndc.fallback
            rc_spec = CATALOG["market.other.canonical_regime_context"]
            rc_params = ("tw_taifex_futures_large_trader", "tw_taifex_futures_large_trader", "%臺股期貨%", "%台股期貨%")
            before_rc = [r for r in _pg_seqscan_query(rc_spec.pg_sql, rc_params) if r[0] == test_date]
            with pg.cursor() as cur:
                cur.execute(
                    "UPDATE market.canonical_regime_context_daily SET lineage_json = '{\"touched\":1}' "
                    "WHERE date = %s AND source = 'finlab.tw_business_indicators'",
                    (test_date,),
                )
            pg.commit()
            after_rc = [r for r in _pg_seqscan_query(rc_spec.pg_sql, rc_params) if r[0] == test_date]
            self.assertEqual(before_rc, after_rc)
            self.assertEqual(after_rc[0][6], "finlab.tw_business_indicators")  # businessRows[0] picks primary
            self.assertEqual(after_rc[0][4], 34.0)
            # Mutation proof: stripping tie-breaker flips businessRows[0] to ndc.fallback (28.0)!
            rc_mut_sql = rc_spec.pg_sql.split("ORDER BY")[0] + "ORDER BY date DESC LIMIT 720"
            mut_rc = [r for r in _pg_seqscan_query(rc_mut_sql, rc_params) if r[0] == test_date]
            self.assertEqual(mut_rc[0][6], "ndc.fallback", f"Expected mutated regime_context heap flip, got {mut_rc}")

            # 2. canonical_twoii_series: UPDATE the finlab row so its heap ctid moves AFTER the official tpex row
            twoii_spec = CATALOG["market.other.canonical_twoii_series"]
            twoii_params = ("TWOII", "OTC", "TPEX")
            before_twoii = [r for r in _pg_seqscan_query(twoii_spec.pg_sql, twoii_params) if r[0] == test_date]
            with pg.cursor() as cur:
                cur.execute(
                    "UPDATE market.canonical_market_index_daily SET lineage_json = '{\"touched\":1}' "
                    "WHERE date = %s AND symbol = 'TWOII' AND source = 'finlab.etl.finlab_tw_stock_market_ind'",
                    (test_date,),
                )
            pg.commit()
            after_twoii = [r for r in _pg_seqscan_query(twoii_spec.pg_sql, twoii_params) if r[0] == test_date]
            self.assertEqual(before_twoii, after_twoii)
            # Caller buildIndexSnapshot() uses byDate.set(date, point) -> LAST row per date wins!
            self.assertEqual(after_twoii[-1][1], 250.10)  # official TPEX, as D1 shows
            twoii_mut_sql = twoii_spec.pg_sql.split("ORDER BY")[0] + "ORDER BY date DESC LIMIT 30"
            mut_twoii = [r for r in _pg_seqscan_query(twoii_mut_sql, twoii_params) if r[0] == test_date]
            self.assertEqual(mut_twoii[-1][1], 251.25, f"Expected mutated TWOII heap flip to finlab, got {mut_twoii}")

            # 3 & 4. canonical_txf_day_series & canonical_txf_night_series: UPDATE fallback taifex row
            for sid, session, expected_primary, expected_fallback in (
                ("market.other.canonical_txf_day_series", "day", 22480.0, 22300.0),
                ("market.other.canonical_txf_night_series", "night", 22495.0, 22310.0),
            ):
                txf_spec = CATALOG[sid]
                txf_params = ("TXF", "TX")
                before_txf = [r for r in _pg_seqscan_query(txf_spec.pg_sql, txf_params) if r[0] == test_date]
                with pg.cursor() as cur:
                    cur.execute(
                        "UPDATE market.canonical_futures_daily SET lineage_json = '{\"touched\":1}' "
                        "WHERE date = %s AND session = %s AND source = 'taifex.fallback'",
                        (test_date, session),
                    )
                pg.commit()
                after_txf = [r for r in _pg_seqscan_query(txf_spec.pg_sql, txf_params) if r[0] == test_date]
                self.assertEqual(before_txf, after_txf)
                # Caller buildIndexSnapshot() -> LAST row per date wins!
                self.assertEqual(after_txf[-1][1], expected_primary)
                txf_mut_sql = txf_spec.pg_sql.split("ORDER BY")[0] + "ORDER BY date DESC, contract_month ASC LIMIT 30"
                mut_txf = [r for r in _pg_seqscan_query(txf_mut_sql, txf_params) if r[0] == test_date]
                self.assertEqual(
                    mut_txf[-1][1],
                    expected_fallback,
                    f"Expected mutated TXF {session} heap flip to fallback, got {mut_txf}",
                )
        finally:
            scon.execute("DELETE FROM canonical_regime_context_daily WHERE date = ?", (test_date,))
            scon.execute("DELETE FROM canonical_market_index_daily WHERE date = ?", (test_date,))
            scon.execute("DELETE FROM canonical_futures_daily WHERE date = ?", (test_date,))
            scon.commit()
            with pg.cursor() as cur:
                cur.execute("DELETE FROM market.canonical_regime_context_daily WHERE date = %s", (test_date,))
                cur.execute("DELETE FROM market.canonical_market_index_daily WHERE date = %s", (test_date,))
                cur.execute("DELETE FROM market.canonical_futures_daily WHERE date = %s", (test_date,))
            pg.commit()

    def test_99_all_161_catalog_statements_executed_live_and_sha_locked(self) -> None:
        missing = sorted(set(CATALOG.keys()) - self.executed_ids)
        self.assertEqual(missing, [], f"Catalog statements NOT executed live: {missing}")
        self.assertEqual(len(self.executed_ids), len(CATALOG))
        if os.environ.get("WRITE_PARITY_SHA_LOCK") != "1" and SHA_LOCK_PATH.is_file():
            pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in CATALOG.items()}
            errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
            self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
