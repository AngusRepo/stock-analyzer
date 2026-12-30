#!/usr/bin/env python3
"""Card #955 Batch `955-ng` (P2 `market+core` Phase 1 `new-grant` Batch): Live SQLite vs PG16
parity, PG catalog/trigger verifier proofs, Seq Scan + heap-perturbation tie-breaker proofs,
live SQL mutation RED proofs, 2-connection PG16 concurrency race proofs (BOTH orderings +
lock-drop RED across ALL 8 non-`single_row` lock families), and SHA-256 lockfile verification.

Covers 100% (189/189) of cataloged pairs across all 29 D1-connected `955-ng` files
(zero copy-pasted SQL; every SQL & lock statement is extracted directly from production files).

Run against an isolated ephemeral PG16 instance with `LC_COLLATE='C'` and DB name matching
`^sv_test_[a-z0-9_]+$`:
  CLOUDSQL_TEST_PG_DSN="postgresql://postgres@127.0.0.1:55514/sv_test_p2_ng" \\
    pytest -q scripts/cloudsql/tests/test_p2_market_core_ng_parity_live.py
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import sqlite3
import sys
import threading
import time
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any, Sequence

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p2_market_core_ng_sql_catalog import (  # noqa: E402
    BatchNgSqlPair,
    extract_py_pg_symbols,
    extract_ts_pg_constants,
    load_all_batch_ng_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_ng_parity_sha_lock.json"

COVERED_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        # 29. hmm_v4_inputs.py (3)
        "market.hmm_v4_inputs.prices",
        "market.hmm_v4_inputs.sessions",
        "market.hmm_v4_inputs.trading_day",
        # 1. news.ts (1)
        "market.news.insert_crawled",
        # 2. newsEvidence.ts (1)
        "market.news_evidence.select",
        # 3. usLeading.ts (1)
        "market.us_leading.upsert",
        # 4. paperTwiiMark.ts (2)
        "core.paper_twii_mark.market_risk",
        "market.paper_twii_mark.canonical_index",
        # 5. ohlcvTradePlanLevels.ts (2)
        "market.ohlcv_trade_plan.prices_2",
        "core.ohlcv_trade_plan.stocks_2",
        # 6. positionRiskDistribution.ts (4)
        "market.position_risk.canonical_corr_before",
        "market.position_risk.canonical_corr_on_or_before",
        "market.position_risk.canonical_corr_none",
        "multi_domain.position_risk.load_prices_2",
        # 7. momentumZone.ts (3)
        "market.momentum_zone.read_current",
        "market.momentum_zone.write_snapshot",
        "market.momentum_zone.load_oversold_history",
        # 8. paperPortfolioRisk.ts (3)
        "core.paper_portfolio_risk.sectors",
        "paper.paper_portfolio_risk.latest_nav",
        "market.paper_portfolio_risk.prices",
        # 9. newsAnalyst.ts (3)
        "core.news_analyst.market_risk",
        "market.news_analyst.market_breadth",
        "market.news_analyst.concept_buzz",
        # 10. marketRiskRuntime.ts (3)
        "core.market_risk_runtime.latest_two",
        "market.market_risk_runtime.latest_breadth",
        "core.market_risk_runtime.quality_by_date",
        # 11. stockIdentityMarketBridge.ts (6)
        "core.stock_bridge.active_identities",
        "core.stock_bridge.by_symbols_2",
        "core.stock_bridge.by_ids_2",
        "market.stock_bridge.price_history_before",
        "market.stock_bridge.price_history_on_or_before",
        "market.stock_bridge.price_history_none",
        # 12. paperMarketDomainData.ts (4)
        "core.paper_domain_data.identities_2",
        "market.paper_domain_data.latest_prices_2",
        "market.paper_domain_data.atr_2",
        "market.paper_domain_data.closing_marks_2",
        # 13. marketRegimeFactorPacket.ts (5)
        "market.regime_factor_packet.inst_net_5d",
        "market.regime_factor_packet.leverage_stress",
        "market.regime_factor_packet.load_by_date",
        "market.regime_factor_packet.load_latest",
        "market.regime_factor_packet.upsert",
        # 14. s12RuntimeBars.ts (6)
        "market.s12_bars.load_canonical_minute",
        "market.s12_bars.append_canonical_minute",
        "ops.s12_bars.load_cached_research",
        "market.s12_bars.prev_trading_day_canonical",
        "market.s12_bars.prev_trading_day_raw_ref",
        "paper.s12_bars.intraday_rolling",
        # 15. marketRegimeState.ts (7)
        "market.regime_state.trading_sessions_before",
        "market.regime_state.insert_history",
        "market.regime_state.insert_revision",
        "market.regime_state.readback_revision",
        "market.regime_state.read_observation_exact",
        "market.regime_state.read_observation_on_or_before",
        "market.regime_state.read_families_window_2",
        # 16. twseApi.ts (6)
        "market.twse_api.upsert_chip_data",
        "market.twse_api.upsert_canonical_chip",
        "core.twse_api.load_stocks_margin",
        "market.twse_api.upsert_margin_data",
        "core.twse_api.load_stocks_price",
        "market.twse_api.upsert_stock_prices",
        # 17. paperMarketData.ts (8)
        "core.paper_market_data.prev_trading_day",
        "paper.paper_market_data.log_regime_event",
        "paper.paper_market_data.last_sell_order",
        "paper.paper_market_data.insert_sell_settlement",
        "multi_domain.paper_market_data.latest_price",
        "core.paper_market_data.stock_name",
        "multi_domain.paper_market_data.batch_latest_prices_2",
        "multi_domain.paper_market_data.batch_atr_2",
        # 18. tradingRestrictions.ts (22)
        "market.trading_restrictions.historical_canonical_set",
        "market.trading_restrictions.historical_canonical_detail",
        "market.trading_restrictions.existing_attention_snapshot",
        "market.trading_restrictions.reconcile_close_attention",
        "market.trading_restrictions.reconcile_close_period",
        "market.trading_restrictions.reconcile_upsert",
        "market.trading_restrictions.reconcile_closure_halt",
        "market.trading_restrictions.reconcile_close_untracked",
        "market.trading_restrictions.open_official_halts",
        "market.trading_restrictions.consecutive_attention_by_source",
        "paper.trading_restrictions.held_paper_positions",
        "market.trading_restrictions.live_canonical_set",
        "market.trading_restrictions.live_canonical_detail",
        "market.trading_restrictions.governance_set_live_current",
        "market.trading_restrictions.governance_buckets_live_current",
        "market.trading_restrictions.governance_set_historical_replay",
        "market.trading_restrictions.governance_buckets_historical_replay",
        "market.trading_restrictions.traded_universe_latest",
        "market.trading_restrictions.traded_universe_symbols_2",
        "market.trading_restrictions.consecutive_attention_symbols_otc",
        "market.trading_restrictions.consecutive_attention_symbols_listed",
        "market.trading_restrictions.consecutive_attention_symbols_all",
        # 19. dataQualityMonitor.ts (43)
        "core.dq.classification_recs",
        "market.dq.classification_industry_tags",
        "paper.dq.pending_buy_latest_run",
        "paper.dq.pending_buy_active_items",
        "core.dq.pending_buy_recs",
        "market.dq.latest_price_shapes",
        "core.dq.board_lane_recs",
        "core.dq.board_lane_stocks",
        "paper.dq.board_lane_pending_buys",
        "core.dq.recommendation_stats",
        "core.dq.screener_seed_stats",
        "market.dq.rrg_taxonomy_stats",
        "ops.dq.screener_funnel_stats",
        "learning.dq.prediction_groups",
        "learning.dq.feature_version_stats",
        "system_meta.dq.daily_recs_columns",
        "learning.dq.dataset_manifest_stats",
        "market.dq.theme_signal_stats",
        "market.dq.stock_theme_feature_stats",
        "ops.dq.retrain_followup_stats",
        "market.dq.market_index_twii_stats",
        "market.dq.market_index_twoii_stats",
        "market.dq.futures_day_stats",
        "market.dq.canonical_market_daily_overview",
        "market.dq.market_summary_stats",
        "market.dq.institutional_amount_stats",
        "market.dq.pcr_stats",
        "market.dq.large_trader_stats",
        "market.dq.business_signal_stats",
        "market.dq.gdelt_stats",
        "market.dq.gdelt_quality_stats",
        "core.dq.recommendation_decision_availability",
        "paper.dq.held_paper_positions",
        "learning.dq.model_ic_evidence_branch",
        "learning.dq.model_ic_evidence_outer",
        "market.dq.latest_table_max_stock_prices",
        "market.dq.latest_table_count_stock_prices",
        "market.dq.latest_table_max_chip_data",
        "market.dq.latest_table_count_chip_data",
        "market.dq.latest_table_max_technical_indicators",
        "market.dq.latest_table_count_technical_indicators",
        "learning.dq.latest_table_max_predictions",
        "learning.dq.latest_table_count_predictions",
        # 20. forward_net_return.py (2)
        "market.forward_net_return.sessions",
        "market.forward_net_return.load_prices_2",
        # 21. l4_risk_history.py (1)
        "market.l4_risk_history.canonical_payloads_2",
        # 22. screener_seed_domain_shadow.py (3)
        "ops.screener_seed_shadow.ops_seed_rows",
        "core.screener_seed_shadow.daily_recs_2",
        "core.screener_seed_shadow.stocks_2",
        # 23. sector_flow_pit_history.py (6)
        "market.sector_flow_pit.publish_read_flow",
        "market.sector_flow_pit.publish_insert",
        "market.sector_flow_pit.publish_readback",
        "market.sector_flow_pit.load_generation",
        "market.sector_flow_pit.load_manifest",
        "market.sector_flow_pit.load_memberships",
        # 24. pipeline_persona_context.py (2)
        "market.persona_context.taxonomy_tags_2",
        "market.persona_context.concept_buzz_2",
        # 25. r33_serving_inputs.py (2)
        "ops.r33_serving_inputs.write_coverage_log",
        "core.r33_serving_inputs.holding_stocks_2",
        # 26. pit_sector_alpha.py (3)
        "market.pit_sector_alpha.latest_meta",
        "core.pit_sector_alpha.market_risk_lag",
        "market.pit_sector_alpha.flow_rows",
        # 27. native_paper_bootstrap.py (74: 16 system_meta across domains + 58 paging across all 38 paper/core tables)
        "core.native_bootstrap.integer_page_cursor.daily_recommendations",
        "core.native_bootstrap.integer_page_cursor.stocks",
        "core.native_bootstrap.integer_page_initial.daily_recommendations",
        "core.native_bootstrap.integer_page_initial.stocks",
        "paper.native_bootstrap.integer_page_cursor",
        "paper.native_bootstrap.integer_page_cursor.paper_order_sizing_v1",
        "paper.native_bootstrap.integer_page_cursor.decision_logs",
        "paper.native_bootstrap.integer_page_cursor.exit_shadow_log",
        "paper.native_bootstrap.integer_page_cursor.paper_accounts",
        "paper.native_bootstrap.integer_page_cursor.paper_challenger_candidates",
        "paper.native_bootstrap.integer_page_cursor.paper_challenger_daily_metrics",
        "paper.native_bootstrap.integer_page_cursor.paper_daily_snapshots",
        "paper.native_bootstrap.integer_page_cursor.paper_decision_attribution",
        "paper.native_bootstrap.integer_page_cursor.paper_execution_events",
        "paper.native_bootstrap.integer_page_cursor.paper_kelly_calibration_head_v1",
        "paper.native_bootstrap.integer_page_cursor.paper_p5_rearms_v1",
        "paper.native_bootstrap.integer_page_cursor.paper_positions",
        "paper.native_bootstrap.integer_page_cursor.paper_settlements",
        "paper.native_bootstrap.integer_page_cursor.pending_buy_filter_audit",
        "paper.native_bootstrap.integer_page_cursor.pending_buy_items",
        "paper.native_bootstrap.integer_page_cursor.pending_buy_runs",
        "paper.native_bootstrap.integer_page_cursor.promotion_audit_events",
        "paper.native_bootstrap.integer_page_initial",
        "paper.native_bootstrap.integer_page_initial.paper_order_sizing_v1",
        "paper.native_bootstrap.integer_page_initial.decision_logs",
        "paper.native_bootstrap.integer_page_initial.exit_shadow_log",
        "paper.native_bootstrap.integer_page_initial.paper_accounts",
        "paper.native_bootstrap.integer_page_initial.paper_challenger_candidates",
        "paper.native_bootstrap.integer_page_initial.paper_challenger_daily_metrics",
        "paper.native_bootstrap.integer_page_initial.paper_daily_snapshots",
        "paper.native_bootstrap.integer_page_initial.paper_decision_attribution",
        "paper.native_bootstrap.integer_page_initial.paper_execution_events",
        "paper.native_bootstrap.integer_page_initial.paper_kelly_calibration_head_v1",
        "paper.native_bootstrap.integer_page_initial.paper_p5_rearms_v1",
        "paper.native_bootstrap.integer_page_initial.paper_positions",
        "paper.native_bootstrap.integer_page_initial.paper_settlements",
        "paper.native_bootstrap.integer_page_initial.pending_buy_filter_audit",
        "paper.native_bootstrap.integer_page_initial.pending_buy_items",
        "paper.native_bootstrap.integer_page_initial.pending_buy_runs",
        "paper.native_bootstrap.integer_page_initial.promotion_audit_events",
        "paper.native_bootstrap.offset_page",
        "paper.native_bootstrap.offset_page.allocation_context_manifests_v1",
        "paper.native_bootstrap.offset_page.data_domain_cutover_probe_canary",
        "paper.native_bootstrap.offset_page.paper_atr_once_v1",
        "paper.native_bootstrap.offset_page.paper_corporate_entitlements_v1",
        "paper.native_bootstrap.offset_page.paper_corporate_sessions_v1",
        "paper.native_bootstrap.offset_page.paper_daily_plan_heads_v1",
        "paper.native_bootstrap.offset_page.paper_daily_plan_reviews_v1",
        "paper.native_bootstrap.offset_page.paper_exit_intents",
        "paper.native_bootstrap.offset_page.paper_intraday_nav_risk_v1",
        "paper.native_bootstrap.offset_page.paper_kelly_calibration_artifacts_v1",
        "paper.native_bootstrap.offset_page.paper_kelly_calibration_runs_v1",
        "paper.native_bootstrap.offset_page.paper_or_range_v1",
        "paper.native_bootstrap.offset_page.paper_order_intents",
        "paper.native_bootstrap.offset_page.paper_retention_releases_v1",
        "paper.native_bootstrap.offset_page.paper_rotation_outcomes_v1",
        "paper.native_bootstrap.offset_page.paper_second_breakout_signals_v2",
        "paper.native_bootstrap.offset_page.paper_second_breakout_state_v2",
        "system_meta.native_bootstrap.list_auxiliary",
        "system_meta.native_bootstrap.list_auxiliary.core",
        "system_meta.native_bootstrap.list_auxiliary.execution",
        "system_meta.native_bootstrap.list_auxiliary.learning",
        "system_meta.native_bootstrap.list_auxiliary.market",
        "system_meta.native_bootstrap.list_auxiliary.ops",
        "system_meta.native_bootstrap.list_auxiliary.research",
        "system_meta.native_bootstrap.list_tables",
        "system_meta.native_bootstrap.list_tables.core",
        "system_meta.native_bootstrap.list_tables.execution",
        "system_meta.native_bootstrap.list_tables.learning",
        "system_meta.native_bootstrap.list_tables.market",
        "system_meta.native_bootstrap.list_tables.ops",
        "system_meta.native_bootstrap.list_tables.research",
        "system_meta.native_bootstrap.table_info",
        "system_meta.native_bootstrap.table_info.paper",
        # 28. recommendation_service.py (31)
        "core.reco.opb_recommendations",
        "paper.reco.prune_serving_predictions",
        "paper.reco.existing_serving_stock_ids",
        "paper.reco.upsert_serving_prediction",
        "paper.reco.delete_expired_serving_predictions",
        "paper.reco.readback_serving_predictions",
        "ops.reco.delete_l2_timesfm_funnel",
        "ops.reco.insert_l2_timesfm_funnel",
        "ops.reco.delete_l3_gate_funnel",
        "ops.reco.insert_l3_gate_funnel",
        "ops.reco.latest_screener_seed_symbols",
        "core.reco.select_tradable_ml_recs",
        "core.reco.update_daily_recommendation",
        "core.reco.update_filtered_recommendation",
        "core.reco.select_re_rank_recs",
        "core.reco.update_re_rank_rec",
        "learning.reco.prune_predictions_by_date",
        "learning.reco.prune_predictions_existing_ids",
        "learning.reco.prune_predictions_by_ids_2",
        "market.reco.canonical_revenue_monthly_2",
        "market.reco.canonical_fundamental_features_2",
        "learning.reco.opb_horizons_2",
        "learning.reco.opb_predictions_2",
        "paper.reco.delete_stale_serving_predictions_2",
        "learning.reco.delete_ensemble_predictions_by_date",
        "learning.reco.delete_non_ensemble_predictions_by_date",
        "learning.reco.delete_ensemble_predictions_today_tw",
        "learning.reco.delete_non_ensemble_predictions_today_tw",
        "learning.reco.insert_per_model_prediction",
        "core.reco.existing_seed_stock_ids_2",
        "core.reco.delete_stale_recs_2",
    }
)

_PG_DOLLAR_RE = re.compile(r"\$(\d+)")


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.fail("CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed).")
    assert_safe_local_test_dsn(dsn)
    return dsn


def _pg_exec_dollar(cur: Any, pg_sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Execute PG `$1..$N` SQL via psycopg3 `%s` positional expansion."""
    ordered: list[Any] = []

    def _repl(m: re.Match[str]) -> str:
        idx = int(m.group(1))
        ordered.append(params[idx - 1])
        return "%s"

    out_parts: list[str] = []
    i = 0
    n = len(pg_sql)
    while i < n:
        if pg_sql[i] == "'":
            j = i + 1
            while j < n:
                if pg_sql[j] == "'" and j + 1 < n and pg_sql[j + 1] == "'":
                    j += 2
                    continue
                if pg_sql[j] == "'":
                    j += 1
                    break
                j += 1
            out_parts.append(pg_sql[i:j].replace("%", "%%"))
            i = j
        else:
            j = pg_sql.find("'", i)
            seg = pg_sql[i:] if j < 0 else pg_sql[i:j]
            seg_esc = seg.replace("%", "%%")
            out_parts.append(_PG_DOLLAR_RE.sub(_repl, seg_esc))
            i = n if j < 0 else j

    cur.execute("".join(out_parts), tuple(ordered))
    if cur.description:
        cols = [d.name for d in cur.description]
        rows = [tuple(r) for r in cur.fetchall()]
        return cols, rows
    return [], []


def _d1_has_top_level_order_by(sql: str) -> bool:
    out: list[str] = []
    depth = 0
    for ch in sql:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(ch)
    return bool(re.search(r"\bORDER\s+BY\b", "".join(out), re.IGNORECASE))


def _sqlite_exec(scon: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = scon.execute(sql, tuple(params))
    if cur.description:
        cols = [d[0] for d in cur.description]
        rows = [tuple(r) for r in cur.fetchall()]
        return cols, rows
    return [], []


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    sql_path = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
    if not sql_path.is_file():
        raise FileNotFoundError(f"Required sv_compat migration missing: {sql_path}")
    with pg_conn.cursor() as cur:
        cur.execute(sql_path.read_text(encoding="utf-8"))
    pg_conn.commit()


def _seed_rows(
    scon: sqlite3.Connection,
    pg_conn: Any,
    schema: str,
    table: str,
    rows: list[dict[str, Any]],
    *,
    extra_scon: sqlite3.Connection | None = None,
) -> None:
    if not rows:
        return
    info = scon.execute(f'PRAGMA table_info("{table}")').fetchall()
    explicit_cols = list(dict.fromkeys(k for r in rows for k in r.keys()))
    cols: list[str] = []
    defaults: dict[str, Any] = {}
    for _cid, cname, ctype, notnull, dflt, pk in info:
        if cname in explicit_cols:
            cols.append(cname)
        elif (notnull or pk) and dflt is None:
            if pk and "INT" in (ctype or "").upper() and not any(cname in r for r in rows):
                continue
            cols.append(cname)
            tu = (ctype or "").upper()
            if "INT" in tu:
                defaults[cname] = 1
            elif "REAL" in tu or "FLOAT" in tu or "DOUBLE" in tu or "NUM" in tu:
                defaults[cname] = 1.0
            elif cname.endswith("_json") or cname == "json":
                defaults[cname] = "{}"
            elif "checksum" in cname:
                defaults[cname] = "a" * 64
            elif "date" in cname:
                defaults[cname] = "2026-06-01"
            else:
                defaults[cname] = "seed"

    col_sql = ", ".join(f'"{c}"' for c in cols)
    q_s = ", ".join("?" for _ in cols)
    q_p = ", ".join("%s" for _ in cols)
    with pg_conn.cursor() as cur:
        for r in rows:
            vals = tuple(r.get(c, defaults.get(c)) for c in cols)
            scon.execute(f'INSERT INTO "{table}" ({col_sql}) VALUES ({q_s})', vals)
            if extra_scon is not None:
                extra_scon.execute(f'INSERT INTO "{table}" ({col_sql}) VALUES ({q_s})', vals)
            cur.execute(f'INSERT INTO {schema}."{table}" ({col_sql}) VALUES ({q_p})', vals)
        if "id" in cols:
            cur.execute(
                f"""
                SELECT setval(
                    pg_get_serial_sequence('{schema}.{table}', 'id'),
                    COALESCE((SELECT MAX(id) FROM {schema}."{table}"), 1),
                    true
                )
                WHERE pg_get_serial_sequence('{schema}.{table}', 'id') IS NOT NULL
                """
            )
    scon.commit()
    if extra_scon is not None:
        extra_scon.commit()
    pg_conn.commit()


class TestP2MarketCoreBatchNgParityLive(unittest.TestCase):
    dsn: str
    pg_conn: Any
    scons: dict[str, sqlite3.Connection]
    catalog: dict[str, BatchNgSqlPair]
    executed_ids: set[str]
    today_utc: str
    today_tw: str
    recent_utc_date: str

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.catalog = load_all_batch_ng_sql_pairs(REPO_ROOT)
        cls.executed_ids = set()
        now_utc = dt.datetime.now(dt.timezone.utc)
        cls.today_utc = now_utc.strftime("%Y-%m-%d")
        cls.today_tw = (now_utc + dt.timedelta(hours=8)).strftime("%Y-%m-%d")
        cls.recent_utc_date = (now_utc - dt.timedelta(days=2)).strftime("%Y-%m-%d")

        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls.scons = {}
        for dom in ("core", "market", "learning", "ops", "paper"):
            cls.scons[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        # Combined in-memory SQLite for core+market multi_domain JOIN queries
        multi = sqlite3.connect(":memory:")
        for dom in ("core", "market"):
            multi.executescript((REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
        cls.scons["multi_domain"] = multi

        _apply_sv_compat_migrations(cls.pg_conn)
        cls._seed_base_fixtures()

    @classmethod
    def tearDownClass(cls) -> None:
        for scon in getattr(cls, "scons", {}).values():
            try:
                scon.close()
            except Exception:
                pass
        if getattr(cls, "pg_conn", None) is not None:
            try:
                cls.pg_conn.close()
            except Exception:
                pass

    @classmethod
    def _seed(cls, domain: str, table: str, rows: list[dict[str, Any]]) -> None:
        extra = cls.scons["multi_domain"] if domain in ("core", "market") else None
        _seed_rows(cls.scons[domain], cls.pg_conn, domain, table, rows, extra_scon=extra)

    @classmethod
    def _seed_base_fixtures(cls) -> None:
        # ---- core ----
        cls._seed("core", "stocks", [
            {"id": 1, "symbol": "2330", "name": "TSMC", "market": "TWSE", "listing_market": "TWSE",
             "sector": "Semi", "in_current_watchlist": 1, "source": "finlab"},
            {"id": 2, "symbol": "2317", "name": "HonHai", "market": "TWSE", "listing_market": "TWSE",
             "sector": "EMS", "in_current_watchlist": 1, "source": "finlab"},
            {"id": 3, "symbol": "6488", "name": "GlobalWafers", "market": "OTC", "listing_market": "OTC",
             "sector": "Semi", "in_current_watchlist": 0, "source": "screener"},
            {"id": 4, "symbol": "AAPL", "name": "Apple", "market": "US", "listing_market": "US",
             "sector": "Tech", "in_current_watchlist": 0, "source": "manual"},
        ])
        cls._seed("core", "market_risk", [
            {"id": 1, "date": "2026-05-28", "risk_score": 25, "risk_level": "low", "twii_close": 20500.0},
            {"id": 2, "date": "2026-05-29", "risk_score": 30, "risk_level": "normal", "twii_close": 20800.0},
            {"id": 3, "date": "2026-06-01", "risk_score": 38, "risk_level": "elevated", "twii_close": 21100.0},
        ])
        cls._seed("core", "market_risk_quality_v1", [
            {"date": "2026-06-01", "schema_version": "market-risk-quality-v1", "status": "complete", "known_score": 38.0,
             "upper_score": 40.0, "json": '{"ok":true}', "checksum": "1" * 64, "updated_at": "2026-06-01 15:00:00"},
        ])
        cls._seed("core", "daily_recommendations", [
            {
                "id": 1, "date": "2026-05-29", "stock_id": 1, "symbol": "2330", "name": "TSMC",
                "sector": "Semi", "industry": "Foundry", "rank": 1, "score": 91.5, "signal": "BUY",
                "confidence": 0.85, "reason": "strong momentum", "watch_points": '["wp1"]',
                "has_buy_signal": 1, "current_price": 950.0, "recommendation_lane": "tradable",
                "eligible_for_ml": 1, "eligible_for_pending_buy": 1,
                "alpha_allocation": '{"selected":true,"opb_controller":{"enabled":true},"potential_buy":0}',
                "score_components": '{"version":"score_v2","finalScore":91.5,"mlEdgePolicy":{"signal":"BUY"},"coreFamilyEvidence":{"formal_model_contract_passed":true,"active_family_count":3}}',
            },
            {
                "id": 2, "date": "2026-06-01", "stock_id": 1, "symbol": "2330", "name": "TSMC",
                "sector": "Semi", "industry": "Foundry", "rank": 1, "score": 92.0, "signal": "BUY",
                "confidence": 0.88, "reason": "breakout", "watch_points": '["existing_wp"]',
                "has_buy_signal": 1, "current_price": 960.0, "recommendation_lane": "tradable",
                "eligible_for_ml": 1, "eligible_for_pending_buy": 1,
                "alpha_allocation": '{"selected":1,"opb_controller":{"enabled":1},"potential_buy":0}',
                "score_components": '{"version":"SCORE_V2","finalScore":92.0,"mlEdgePolicy":{"signal":"BUY"},"coreFamilyEvidence":{"formal_model_contract_passed":1,"active_family_count":2}}',
            },
            {
                "id": 3, "date": "2026-06-01", "stock_id": 2, "symbol": "2317", "name": "HonHai",
                "sector": "EMS", "industry": "未分類", "rank": 1, "score": 92.0, "signal": "POTENTIAL_BUY",
                "confidence": 0.72, "reason": "value", "watch_points": '{"non_array":true}',
                "has_buy_signal": 0, "current_price": 180.0, "recommendation_lane": "tradable",
                "eligible_for_ml": 1, "eligible_for_pending_buy": 0,
                "alpha_allocation": '{"selected":1,"opb_controller":{"enabled":1},"potential_buy":1}',
                "score_components": '{"version":"score_v2","total":"92.0","mlEdgePolicy":{"signal":"STRONG_BUY"},"coreFamilyEvidence":{"formal_model_contract_passed":true,"active_family_count":3}}',
            },
            {
                "id": 4, "date": "2026-06-01", "stock_id": 3, "symbol": "6488", "name": "GlobalWafers",
                "sector": "未分類", "industry": "Semi", "rank": 2, "score": 100.0, "signal": "HOLD",
                "confidence": None, "reason": "malformed json row", "watch_points": "not-json",
                "has_buy_signal": 0, "current_price": 500.0, "recommendation_lane": "emerging_watchlist",
                "eligible_for_ml": 0, "eligible_for_pending_buy": 0,
                "alpha_allocation": "{bad-json",
                "score_components": "{broken-json",
            },
        ])

        # ---- market ----
        cls._seed("market", "news", [
            {"id": 1, "stock_id": 1, "title": "TSMC Rally", "summary": "AI chips",
             "url": "https://example.com/1", "source": "cnyes", "sentiment": "positive",
             "published_at": "2026-06-01 08:00:00", "created_at": "2026-06-01 08:05:00"},
            {"id": 2, "stock_id": 1, "title": "TSMC Followup", "summary": "Foundry",
             "url": "https://example.com/2", "source": "cnyes", "sentiment": "positive",
             "published_at": "2026-06-01 08:00:00", "created_at": "2026-06-01 08:06:00"},
            {"id": 3, "stock_id": 2, "title": "Old News", "summary": "Expired",
             "url": "https://example.com/old", "source": "cnyes", "sentiment": "neutral",
             "published_at": "2026-05-20 08:00:00", "created_at": "2026-05-20 08:05:00"},
            {"id": 4, "stock_id": 2, "title": "Bad URL", "summary": "No http",
             "url": "ftp://example.com/4", "source": "cnyes", "sentiment": "neutral",
             "published_at": "2026-06-01 09:00:00", "created_at": "2026-06-01 09:05:00"},
        ])
        cls._seed("market", "canonical_market_index_daily", [
            {"symbol": "TWII", "date": "2026-06-01", "close": 21100.0, "source": "twse.mi_5mins_hist.official",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TAIEX", "date": "2026-06-01", "close": 21105.0, "source": "finlab.taiex_total_index",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TWII", "date": "2026-05-29", "close": 20800.0, "source": "other_b",
             "lineage_json": "{}", "as_of_date": "2026-05-29"},
            {"symbol": "TAIEX", "date": "2026-05-29", "close": 20810.0, "source": "other_a",
             "lineage_json": "{}", "as_of_date": "2026-05-29"},
            {"symbol": "TWOII", "date": "2026-06-01", "close": 255.0, "source": "tpex.official",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "stock_prices", [
            {"id": 1, "stock_id": 1, "date": "2026-05-28", "open": 930.0, "high": 945.0, "low": 925.0, "close": 940.0, "volume": 25000, "avg_price": 938.0},
            {"id": 2, "stock_id": 1, "date": "2026-05-29", "open": 942.0, "high": 955.0, "low": 940.0, "close": 950.0, "volume": 30000, "avg_price": 948.0},
            {"id": 3, "stock_id": 1, "date": "2026-06-01", "open": 955.0, "high": 965.0, "low": 950.0, "close": 960.0, "volume": 32000, "avg_price": 958.0},
            {"id": 4, "stock_id": 2, "date": "2026-05-29", "open": 175.0, "high": 180.0, "low": 174.0, "close": 178.0, "volume": 40000, "avg_price": 177.5},
            {"id": 5, "stock_id": 2, "date": "2026-06-01", "open": 179.0, "high": 182.0, "low": 178.0, "close": 180.0, "volume": 42000, "avg_price": 180.2},
        ])
        cls._seed("market", "technical_indicators", [
            {"id": 1, "stock_id": 1, "date": "2026-05-29", "atr14": 18.5, "rsi14": 62.0},
            {"id": 2, "stock_id": 1, "date": "2026-06-01", "atr14": 19.2, "rsi14": 65.0},
            {"id": 3, "stock_id": 2, "date": "2026-06-01", "atr14": 4.3, "rsi14": 54.0},
        ])
        cls._seed("market", "chip_data", [
            {"id": 1, "symbol": "2330", "date": "2026-06-01", "foreign_buy": 10000, "foreign_sell": 5000, "foreign_net": 5000},
        ])
        cls._seed("market", "canonical_market_daily", [
            {"stock_id": "0050", "date": "2026-05-28", "market_segment": "LISTED_OTC", "open": 170.0, "high": 172.0, "low": 169.0, "close": 171.0, "adj_open": 170.0, "adj_close": 171.0, "volume": 10000.0, "value": 1.71e6, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-05-28", "created_at": "2026-05-28 16:00:00"},
            {"stock_id": "0050", "date": "2026-05-29", "market_segment": "LISTED_OTC", "open": 171.0, "high": 173.0, "low": 170.0, "close": 172.0, "adj_open": 171.0, "adj_close": 172.0, "volume": 11000.0, "value": 1.89e6, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-05-29", "created_at": "2026-05-29 16:00:00"},
            {"stock_id": "0050", "date": "2026-06-01", "market_segment": "LISTED_OTC", "open": 172.0, "high": 175.0, "low": 171.0, "close": 174.0, "adj_open": 172.0, "adj_close": 174.0, "volume": 12000.0, "value": 2.09e6, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 16:00:00"},
            {"stock_id": "2330", "date": "2026-05-28", "market_segment": "LISTED_OTC", "open": 930.0, "high": 945.0, "low": 925.0, "close": 940.0, "adj_open": 930.0, "adj_close": 940.0, "volume": 25000.0, "value": 2.35e7, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-05-28", "created_at": "2026-05-28 16:00:00"},
            {"stock_id": "2330", "date": "2026-05-29", "market_segment": "LISTED_OTC", "open": 942.0, "high": 955.0, "low": 940.0, "close": 950.0, "adj_open": 942.0, "adj_close": 950.0, "volume": 30000.0, "value": 2.85e7, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-05-29", "created_at": "2026-05-29 16:00:00"},
            {"stock_id": "2330", "date": "2026-05-29", "market_segment": "LISTED_OTC", "open": 941.0, "high": 954.0, "low": 939.0, "close": 949.0, "adj_open": 941.0, "adj_close": 949.0, "volume": 29000.0, "value": 2.75e7, "source": "FINLAB.alt", "lineage_json": "{}", "as_of_date": "2026-05-29", "created_at": "2026-05-29 16:00:00"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED_OTC", "open": 955.0, "high": 965.0, "low": 950.0, "close": 960.0, "adj_open": 955.0, "adj_close": 960.0, "volume": 32000.0, "value": 3.07e7, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 16:00:00"},
            {"stock_id": "2317", "date": "2026-05-29", "market_segment": "LISTED_OTC", "open": 175.0, "high": 180.0, "low": 174.0, "close": 178.0, "adj_open": 175.0, "adj_close": 178.0, "volume": 40000.0, "value": 7.12e6, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-05-29", "created_at": "2026-05-29 16:00:00"},
            {"stock_id": "2317", "date": "2026-06-01", "market_segment": "LISTED_OTC", "open": 179.0, "high": 182.0, "low": 178.0, "close": 180.0, "adj_open": 179.0, "adj_close": 180.0, "volume": 42000.0, "value": 7.56e6, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 16:00:00"},
        ])
        cls._seed("market", "canonical_chip_daily", [
            {"stock_id": "2330", "date": "2026-05-29", "market_segment": "LISTED_OTC",
             "foreign_net": 5000000.0, "trust_net": 1000000.0, "dealer_net": -200000.0,
             "margin_balance": 20000000.0, "short_balance": 1000000.0,
             "source": "finlab.chip", "lineage_json": "{}", "as_of_date": "2026-05-29"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED_OTC",
             "foreign_net": 8000000.0, "trust_net": 2000000.0, "dealer_net": 500000.0,
             "margin_balance": 21000000.0, "short_balance": 1100000.0,
             "source": "finlab.chip", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "screener_momentum_snapshots", [
            {"date": "2026-05-20", "candidate_count": 40, "avg_5d_return": 0.02, "pct_oversold": 0.15,
             "pct_overbought": 0.25, "avg_dist_from_high": -0.05, "breadth_score": 0.6,
             "percentile_rank": 0.45, "zone": "neutral", "pool_definition": "v2"},
            {"date": "2026-06-01", "candidate_count": 45, "avg_5d_return": 0.03, "pct_oversold": 0.10,
             "pct_overbought": 0.30, "avg_dist_from_high": -0.03, "breadth_score": 0.7,
             "percentile_rank": 0.65, "zone": "bullish", "pool_definition": "v2"},
        ])
        cls._seed("market", "market_breadth", [
            {"id": 1, "date": "2026-05-29", "advance_count": 600, "decline_count": 300,
             "advance_ratio": 0.66, "bull_alignment_pct": 55.0},
            {"id": 2, "date": "2026-06-01", "advance_count": 700, "decline_count": 200,
             "advance_ratio": 0.77, "bull_alignment_pct": 62.5},
        ])
        cls._seed("market", "concept_buzz", [
            {"id": 1, "date": "2026-06-01", "concept": "AI", "mention_count": 50, "sentiment_avg": 0.7, "source": "ptt", "created_at": "2026-06-01 07:00:00"},
            {"id": 2, "date": "2026-06-01", "concept": "CoWoS", "mention_count": 50, "sentiment_avg": 0.8, "source": "ptt", "created_at": "2026-06-01 07:05:00"},
            {"id": 3, "date": "2026-06-01", "concept": "Memory", "mention_count": None, "sentiment_avg": 0.2, "source": "ptt", "created_at": "2026-06-01 07:10:00"},
            {"id": 4, "date": "2026-06-01", "concept": "Server", "mention_count": 50, "sentiment_avg": 0.6, "source": "ptt", "created_at": "2026-06-01 07:15:00"},
        ])
        cls._seed("market", "market_regime_factor_packets", [
            {"date": "2026-05-29", "schema_version": "v1", "score": 40, "level": "normal",
             "factor_json": "{}", "contribution_json": "{}", "source_json": "{}", "freshness_json": "{}",
             "missing_reason_json": "{}", "lineage_json": "{}", "generated_at": "2026-05-29 15:00:00",
             "updated_at": "2026-05-29 15:00:00"},
            {"date": "2026-06-01", "schema_version": "v1", "score": 55, "level": "elevated",
             "factor_json": '{"f":1}', "contribution_json": "{}", "source_json": "{}", "freshness_json": "{}",
             "missing_reason_json": "{}", "lineage_json": "{}", "generated_at": "2026-06-01 15:00:00",
             "updated_at": "2026-06-01 15:00:00"},
        ])
        cls._seed("market", "intraday_minute_bars", [
            {"trade_date": "2026-06-01", "symbol": "2330", "minute_start": "09:01",
             "open": 955.0, "high": 958.0, "low": 954.0, "close": 957.0, "volume": 1200, "source": "shioaji_streaming_tick_accumulator"},
        ])
        cls._seed("market", "market_trading_sessions", [
            {"session_date": "2026-05-28", "source": "finlab", "sample_size": 1000, "materialized_at": "2026-05-28 16:00:00"},
            {"session_date": "2026-05-29", "source": "finlab", "sample_size": 1000, "materialized_at": "2026-05-29 16:00:00"},
            {"session_date": "2026-06-01", "source": "finlab", "sample_size": 1000, "materialized_at": "2026-06-01 16:00:00"},
        ])
        cls._seed("market", "market_regime_state_history_v1", [
            {"run_date": "2026-05-29", "schema_version": "market-regime-state-v1", "effective_label": "bull_market", "raw_label": "bull_market",
             "family": "bull", "source": "hmm", "hmm_state": 0, "regime_index": 0,
             "state_json": '{"family":"bull"}', "state_checksum": "a" * 64,
             "computed_at": "2026-05-29 15:00:00", "persisted_at": "2026-05-29 15:01:00"},
            {"run_date": "2026-06-01", "schema_version": "market-regime-state-v1", "effective_label": "sideways", "raw_label": "sideways",
             "family": "sideways", "source": "hmm", "hmm_state": 1, "regime_index": 1,
             "state_json": '{"family":"sideways"}', "state_checksum": "b" * 64,
             "computed_at": "2026-06-01 15:00:00", "persisted_at": "2026-06-01 15:01:00"},
        ])
        cls._seed("market", "market_regime_state_revisions_v1", [
            {"run_date": "2026-06-01", "state_checksum": "c" * 64,
             "state_json": '{"family":"sideways","rev":2}',
             "computed_at": "2026-06-01 15:30:00", "recorded_at": "2026-06-01 15:31:00"},
        ])
        cls._seed("market", "canonical_trading_restrictions", [
            {"symbol": "2330", "restriction_type": "attention", "market_segment": "TWSE",
             "start_date": "2026-05-28", "end_date": None, "source": "finlab.trading_attention",
             "source_date": "2026-06-01", "title": "Attention A", "source_url": "https://ex/a",
             "lineage_json": "{}", "active": 1, "created_at": "2026-06-01 08:00:00", "updated_at": "2026-06-01 08:00:00"},
            {"symbol": "2317", "restriction_type": "halted", "market_segment": "TWSE",
             "start_date": "2026-05-25", "end_date": None, "source": "official.twse_halt",
             "source_date": "2026-05-25", "title": "Halt", "source_url": "https://ex/h",
             "lineage_json": "{}", "active": 1, "created_at": "2026-05-25 08:00:00", "updated_at": "2026-05-25 08:00:00"},
            {"symbol": "6488", "restriction_type": "attention", "market_segment": "OTC",
             "start_date": "2026-05-29", "end_date": None, "source": "official.tpex_notice",
             "source_date": "2026-06-01", "title": "OTC Notice", "source_url": "https://ex/o",
             "lineage_json": "{}", "active": 1, "created_at": "2026-06-01 08:00:00", "updated_at": "2026-06-01 08:00:00"},
            {"symbol": "2330", "restriction_type": "attention", "market_segment": "TWSE",
             "start_date": "2026-05-29", "end_date": None, "source": "official.twse_notice",
             "source_date": "2026-06-01", "title": "TWSE Notice", "source_url": "https://ex/t",
             "lineage_json": "{}", "active": 1, "created_at": "2026-06-01 08:00:00", "updated_at": "2026-06-01 08:00:00"},
        ])
        cls._seed("market", "stock_trading_restrictions", [
            {"id": 1, "symbol": "2317", "restriction_type": "Disposition", "source": "governance",
             "reason": "manual", "start_date": "2026-05-25", "end_date": "2026-06-10", "active": 1},
            {"id": 2, "symbol": "6488", "restriction_type": "suspended", "source": "governance",
             "reason": "historical", "start_date": "2026-05-25", "end_date": "2026-06-10", "active": 0},
        ])
        cls._seed("market", "finlab_taxonomy_tags", [
            {"symbol": "2330", "tag": "Semi", "tag_type": "industry", "source": "finlab.security_categories",
             "weight": 1.0, "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 07:00:00"},
            {"symbol": "2330", "tag": "AI", "tag_type": "industry_theme", "source": "finlab.security_industry_themes",
             "weight": 0.9, "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 07:00:00"},
            {"symbol": "2330", "tag": "CoWoS", "tag_type": "industry_theme", "source": "finlab.security_industry_themes",
             "weight": 0.9, "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 07:00:00"},
            {"symbol": "2317", "tag": "其他", "tag_type": "industry_theme", "source": "finlab.security_industry_themes",
             "weight": 0.5, "lineage_json": "{}", "as_of_date": "2026-06-01", "created_at": "2026-06-01 07:00:00"},
        ])
        cls._seed("market", "sector_flow", [
            {"id": 1, "date": "2026-05-29", "sector": "AI", "classification": "industry_theme",
             "rs_ratio": 103.0, "rs_momentum": 101.0, "quadrant": "Leading", "rotation_score": 1.2,
             "rotation_regime": "bull", "total_net": 1e9, "stock_count": 10, "up_count": 8,
             "turnover_share_delta": 0.05, "pit_lineage_version": "v2", "taxonomy_snapshot_id": "snap_1",
             "taxonomy_membership_checksum": "chk_1", "knowledge_cutoff_date": "2026-05-29",
             "reconstruction_mode": "native", "created_at": "2026-05-29 16:00:00", "updated_at": "2026-05-29 16:05:00"},
            {"id": 2, "date": "2026-06-01", "sector": "AI", "classification": "industry_theme",
             "rs_ratio": 104.0, "rs_momentum": 102.0, "quadrant": "Leading", "rotation_score": 1.5,
             "rotation_regime": "bull", "total_net": 1.2e9, "stock_count": 10, "up_count": 9,
             "turnover_share_delta": 0.06, "pit_lineage_version": "v2", "taxonomy_snapshot_id": "snap_1",
             "taxonomy_membership_checksum": "chk_1", "knowledge_cutoff_date": "2026-06-01",
             "reconstruction_mode": "native", "created_at": "2026-06-01 16:00:00", "updated_at": "2026-06-01 16:05:00"},
        ])
        cls._seed("market", "sector_flow_pit_generations_v1", [
            {"generation_id": "gen_0529", "signal_date": "2026-05-29", "available_at": "2026-05-29 17:00:00",
             "payload_json": '[{"sector":"AI"}]', "payload_checksum": "d" * 64, "row_count": 1},
        ])
        cls._seed("market", "sector_taxonomy_snapshot_runs_v1", [
            {"snapshot_date": "2026-06-01", "tag_type": "industry_theme", "snapshot_id": "snap_1",
             "membership_checksum": "chk_1", "expected_row_count": 2, "persisted_row_count": 2,
             "status": "ready", "started_at": "2026-06-01 07:00:00", "completed_at": "2026-06-01 07:01:00",
             "updated_at": "2026-06-01 07:01:00"},
        ])
        cls._seed("market", "sector_taxonomy_membership_snapshots_v1", [
            {"snapshot_date": "2026-06-01", "snapshot_id": "snap_1", "tag_type": "industry_theme",
             "tag": "AI", "symbol": "2330", "source": "finlab.security_industry_themes",
             "source_as_of_date": "2026-06-01", "membership_checksum": "chk_1"},
        ])
        cls._seed("market", "theme_signals", [
            {"id": 1, "date": "2026-06-01", "concept": "AI", "source": "gdelt", "score": 0.9,
             "sentiment_avg": 0.5, "evidence_count": 3, "generated_at": "2026-06-01 08:00:00"},
        ])
        cls._seed("market", "stock_theme_features", [
            {"id": 1, "date": "2026-06-01", "symbol": "2330", "concept": "AI", "score": 0.88,
             "evidence_count": 4, "generated_at": "2026-06-01 08:10:00"},
        ])
        cls._seed("market", "canonical_futures_daily", [
            {"symbol": "TXF", "date": "2026-06-01", "contract_month": "202606", "session": "day",
             "close": 21150.0, "source": "taifex", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "canonical_market_summary_daily", [
            {"date": "2026-06-01", "market_segment": "TWSE", "advance_count": 650.0, "decline_count": 250.0,
             "total_volume": 1e9, "total_value": 4e11, "margin_balance_value": 3e11, "short_balance_units": 2e5,
             "source": "twse", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "canonical_institutional_amount_daily", [
            {"date": "2026-06-01", "market_segment": "TWSE", "investor": "foreign", "net_amount": 1.2e10,
             "source": "twse", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "canonical_regime_context_daily", [
            {"date": "2026-06-01", "dataset": "tw_option_put_call_ratio", "field": "pcr", "category": "all",
             "value": 1.15, "source": "taifex", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"date": "2026-06-01", "dataset": "tw_taifex_futures_large_trader", "field": "net", "category": "top5",
             "value": 4500.0, "source": "taifex", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"date": "2026-06-01", "dataset": "tw_business_indicators", "field": "score", "category": "ndc",
             "value": 32.0, "source": "ndc", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "external_evidence_items", [
            {"id": 1, "source_id": "gdelt_events", "source_kind": "gdelt", "title": "Chip boom",
             "published_at": "2026-05-30 12:00:00", "source_url": "https://gdelt/1",
             "allowed_use": "research", "decision_effect": "context", "source_quality_score": 0.9,
             "entity_linking_confidence": 0.9, "spam_filter_status": "pass", "accepted": 1},
        ])
        cls._seed("market", "source_quality_metrics", [
            {"id": 1, "source": "gdelt_events", "dataset": "gdelt", "as_of_date": "2026-06-01",
             "freshness_status": "fresh", "missing_rate": 0.0, "duplicate_rate": 0.0,
             "schema_drift_status": "ok", "latest_materialization": "mat_1",
             "metrics_json": '{"root_cause":"none_a"}'},
            {"id": 2, "source": "gdelt_events", "dataset": "gdelt_b", "as_of_date": "2026-06-01",
             "freshness_status": "stale", "missing_rate": 0.1, "duplicate_rate": 0.0,
             "schema_drift_status": "ok", "latest_materialization": "mat_2",
             "metrics_json": "{bad-json"},
        ])
        cls._seed("market", "canonical_revenue_monthly", [
            {"stock_id": "2330", "revenue_month": "2026-05", "market_segment": "TWSE", "revenue": 2.5e11,
             "mom": 0.05, "yoy": 0.25, "source": "finlab.revenue", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2317", "revenue_month": "2026-05", "market_segment": "TWSE", "revenue": 5.5e11,
             "mom": 0.02, "yoy": 0.12, "source": "finlab.revenue", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        cls._seed("market", "canonical_fundamental_features", [
            {"stock_id": "2330", "period": "2026Q1", "market_segment": "TWSE", "report_date": "2026-05-15",
             "available_date": "2026-05-15", "roe": 28.5, "eps": 10.2, "pe": 20.1,
             "source": "finlab.fundamental_factor_diversity", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2317", "period": "2026Q1", "market_segment": "TWSE", "report_date": "2026-05-15",
             "available_date": "2026-05-15", "roe": 12.1, "eps": 2.5, "pe": 14.0,
             "source": "finlab.daily_valuation", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])

        # ---- learning ----
        cls._seed("learning", "predictions", [
            {"id": 10, "stock_id": 1, "model_name": "ensemble", "prediction_date": cls.recent_utc_date,
             "generated_at": f"{cls.recent_utc_date} 16:00:00", "verified_at": f"{cls.today_utc} 08:00:00",
             "actual_return_pct": 2.4, "feature_version": "fv_v10", "trade_pnl_pct": 2.1, "trade_pnl_r": 1.2,
             "verification_label_known_date": cls.today_utc},
            {"id": 11, "stock_id": 2, "model_name": "LightGBM", "prediction_date": cls.recent_utc_date,
             "generated_at": f"{cls.recent_utc_date} 16:00:00", "verified_at": f"{cls.today_utc} 08:00:00",
             "actual_return_pct": 1.5, "feature_version": "fv_v10"},
            {"id": 12, "stock_id": 1, "model_name": "ensemble", "prediction_date": "2026-05-29",
             "generated_at": "2026-05-29 16:00:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 3.0, "feature_version": "", "trade_pnl_pct": 2.8, "trade_pnl_r": 1.5,
             "verification_label_known_date": "2026-06-01"},
            {"id": 13, "stock_id": 1, "model_name": "ensemble", "prediction_date": "2026-05-29",
             "generated_at": "2026-05-29 16:30:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 3.1, "feature_version": "fv_v10", "trade_pnl_pct": 2.9, "trade_pnl_r": 1.6,
             "verification_label_known_date": "2026-06-01"},
        ])
        cls._seed("learning", "dataset_snapshots", [
            {"snapshot_id": "ds_1", "kind": "price_hot_window", "business_date": "2026-06-01",
             "schema_version": "v1", "row_count": 1000, "checksum": "a" * 64, "primary_store": "d1",
             "access_tier": "serving", "producer_run_id": "run_1", "status": "ready",
             "created_at": "2026-06-01 08:00:00", "updated_at": "2026-06-01 08:00:00"},
            {"snapshot_id": "ds_2", "kind": "backtest_dataset", "business_date": "2026-06-01",
             "schema_version": "v1", "row_count": 5000, "checksum": "b" * 64, "primary_store": "gcs",
             "access_tier": "compute", "producer_run_id": "run_1", "status": "ready",
             "created_at": "2026-06-01 08:05:00", "updated_at": "2026-06-01 08:05:00"},
            {"snapshot_id": "ds_3", "kind": "pipeline_run_report", "business_date": "2026-06-01",
             "schema_version": "v1", "row_count": 1, "checksum": "c" * 64, "primary_store": "r2",
             "access_tier": "report", "producer_run_id": "run_1", "status": "ready",
             "created_at": "2026-06-01 08:10:00", "updated_at": "2026-06-01 08:10:00"},
        ])
        cls._seed("learning", "price_horizon_labels_v1", [
            {"stock_id": 1, "price_date": "2026-05-29", "entry_date": "2026-06-01",
             "entry_raw_open": 955.0, "entry_adjustment_factor": 1.0, "exit_date": "2026-06-05",
             "exit_raw_close": 980.0, "exit_adjustment_factor": 1.0, "outcome_known_date": "2026-06-05",
             "source": "finlab", "projection_version": "v1", "materialized_at": "2026-06-05 16:00:00"},
            {"stock_id": 2, "price_date": "2026-05-29", "entry_date": "2026-06-01",
             "entry_raw_open": 179.0, "entry_adjustment_factor": 1.0, "exit_date": "2026-06-05",
             "exit_raw_close": 185.0, "exit_adjustment_factor": 1.0, "outcome_known_date": "2026-06-05",
             "source": "finlab", "projection_version": "v1", "materialized_at": "2026-06-05 16:00:00"},
        ])

        # ---- ops ----
        cls._seed("ops", "run_artifacts", [
            {"artifact_id": "art_a", "retention_class": "canonical_execution", "status": "ready", "domain": "market",
             "business_date": "2026-06-02", "producer_run_id": "S12_RESEARCH_01", "r2_key": "r2/art_a.json",
             "checksum": "a" * 64, "schema_version": "s12_v1", "row_count": 10, "byte_size": 100,
             "created_at": "2026-06-02 09:00:00", "pinned": 0, "legal_hold": 0, "hard_ref_count": 0,
             "metadata_json": "{}", "updated_at": "2026-06-02 09:00:00"},
            {"artifact_id": "art_b", "retention_class": "canonical_execution", "status": "ready", "domain": "market",
             "business_date": "2026-06-02", "producer_run_id": "s12_research_02", "r2_key": "r2/art_b.json",
             "checksum": "b" * 64, "schema_version": "s12_v1", "row_count": 10, "byte_size": 100,
             "created_at": "2026-06-02 09:00:00", "pinned": 0, "legal_hold": 0, "hard_ref_count": 0,
             "metadata_json": "{}", "updated_at": "2026-06-02 09:00:00"},
        ])
        cls._seed("ops", "screener_funnel_runs", [
            {"run_id": "run_a", "date": "2026-06-01", "status": "success", "universe_count": 1800,
             "candidate_count": 60, "final_count": 20, "emerging_count": 5, "created_at": "2026-06-01 07:30:00"},
            {"run_id": "run_b", "date": "2026-06-01", "status": "success", "universe_count": 1800,
             "candidate_count": 60, "final_count": 21, "emerging_count": 5, "created_at": "2026-06-01 07:30:00"},
        ])
        cls._seed("ops", "screener_funnel_items", [
            {"id": 1, "run_id": "run_a", "date": "2026-06-01", "symbol": "2330", "name": "TSMC",
             "stage": "l1_candidate_seed_after_overlay", "decision": "selected", "reason_code": "top",
             "score_before": 80.0, "score_after": 90.0, "rank": 1, "evidence": '{"k":1}', "created_at": "2026-06-01 07:31:00"},
            {"id": 2, "run_id": "run_a", "date": "2026-06-01", "symbol": "2330", "name": "TSMC",
             "stage": "scoring", "decision": "pass", "reason_code": "pass",
             "score_before": 80.0, "score_after": 91.0, "rank": 1, "evidence": '{"s":1}', "created_at": "2026-06-01 07:31:00"},
            {"id": 3, "run_id": "run_a", "date": "2026-06-01", "symbol": "2317", "name": "HonHai",
             "stage": "final_selection", "decision": "selected", "reason_code": "top",
             "score_before": 78.0, "score_after": 90.0, "rank": 1, "evidence": '{"k":2}', "created_at": "2026-06-01 07:31:00"},
            {"id": 4, "run_id": "run_a", "date": "2026-06-01", "symbol": "6488", "name": "GlobalWafers",
             "stage": "final_selection", "decision": "selected", "reason_code": "top",
             "score_before": 70.0, "score_after": 85.0, "rank": None, "evidence": '{"k":3}', "created_at": "2026-06-01 07:31:00"},
        ])
        cls._seed("ops", "webhook_log", [
            {"idempotency_key": "wh_old", "received_at": "2026-05-01 00:00:00", "source": "modal",
             "action": "retrain_followup", "status": "orchestrator_dispatched", "downstream_notes": "await_modal_followup"},
            {"idempotency_key": "wh_fresh", "received_at": (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S"),
             "source": "modal", "action": "retrain_followup", "status": "orchestrator_dispatched", "downstream_notes": "await_modal_followup"},
        ])

        # ---- paper ----
        cls._seed("paper", "paper_accounts", [
            {"id": 1, "name": "default", "initial_cash": 1000000.0, "cash": 450000.0},
        ])
        cls._seed("paper", "paper_daily_snapshots", [
            {"id": 1, "account_id": 1, "date": "2026-05-29", "cash": 500000.0, "positions_value": 500000.0,
             "total_value": 1000000.0, "pnl": 10000.0, "pnl_pct": 0.01},
            {"id": 2, "account_id": 1, "date": "2026-06-01", "cash": 450000.0, "positions_value": 580000.0,
             "total_value": 1030000.0, "pnl": 30000.0, "pnl_pct": 0.03},
        ])
        cls._seed("paper", "paper_execution_events", [
            {"id": 1, "account_id": 1, "trade_date": "2026-06-01", "symbol": "2330", "side": "buy",
             "event_type": "intraday_technical_decision", "status": "ok", "detail_json": '{"bar":1}',
             "created_at": "2026-06-01 09:05:00"},
            {"id": 2, "account_id": 1, "trade_date": "2026-06-01", "symbol": "2330", "side": "buy",
             "event_type": "intraday_technical_decision", "status": "ok", "detail_json": '{"bar":2}',
             "created_at": "2026-06-01 09:10:00"},
        ])
        cls._seed("paper", "paper_orders", [
            {"id": 1, "account_id": 1, "symbol": "2330", "name": "TSMC", "side": "buy", "shares": 1000,
             "price": 950.0, "commission": 1350.0, "tax": 0.0, "total_cost": 951350.0, "source": "auto"},
            {"id": 2, "account_id": 1, "symbol": "2330", "name": "TSMC", "side": "sell", "shares": 500,
             "price": 960.0, "commission": 680.0, "tax": 1440.0, "total_cost": 477880.0, "source": "auto"},
            {"id": 3, "account_id": 1, "symbol": "2317", "name": "HonHai", "side": "sell", "shares": 1000,
             "price": 180.0, "commission": 250.0, "tax": 540.0, "total_cost": 179210.0, "source": "auto"},
        ])
        cls._seed("paper", "paper_positions", [
            {"id": 1, "account_id": 1, "symbol": "2330", "name": "TSMC", "shares": 500, "avg_cost": 950.0},
            {"id": 2, "account_id": 1, "symbol": "2317", "name": "HonHai", "shares": 0, "avg_cost": 175.0},
        ])
        cls._seed("paper", "pending_buy_runs", [
            {"id": 1, "trade_date": "2026-06-01", "source_reco_date": "2026-05-29", "status": "ready",
             "debate_status": "done", "candidate_count": 2},
            {"id": 2, "trade_date": "2026-06-01", "source_reco_date": "2026-05-29", "status": "superseded",
             "debate_status": "done", "candidate_count": 1},
        ])
        cls._seed("paper", "pending_buy_items", [
            {"id": 1, "run_id": 1, "symbol": "2330", "name": "TSMC", "signal": "BUY", "confidence": 0.85,
             "ml_entry_price": 960.0, "debate_verdict": "approve", "debate_status": "done",
             "execution_status": "pending", "risk_pct": 0.02, "source": "ml"},
            {"id": 2, "run_id": 1, "symbol": "2317", "name": "HonHai", "signal": "BUY", "confidence": 0.75,
             "ml_entry_price": 180.0, "debate_verdict": "approve", "debate_status": "done",
             "execution_status": "filled", "risk_pct": 0.02, "source": "ml"},
        ])
        cls._seed("paper", "premarket_serving_predictions_v1", [
            {"prediction_date": "2026-05-20", "stock_id": 1, "producer_run_id": "run_old", "model_name": "ensemble",
             "entry_price": 900.0, "stop_loss": 860.0, "target1": 940.0, "target2": 980.0,
             "forecast_data": '{"f":1}', "execution_checksum": "chk_old"},
            {"prediction_date": "2026-06-01", "stock_id": 1, "producer_run_id": "run_1", "model_name": "ensemble",
             "entry_price": 960.0, "stop_loss": 920.0, "target1": 1000.0, "target2": 1040.0,
             "forecast_data": '{"f":2}', "execution_checksum": "chk_1"},
            {"prediction_date": "2026-06-01", "stock_id": 2, "producer_run_id": "run_1", "model_name": "ensemble",
             "entry_price": 180.0, "stop_loss": 170.0, "target1": 190.0, "target2": 200.0,
             "forecast_data": '{"f":3}', "execution_checksum": "chk_2"},
        ])

    # ------------------------------------------------------------------
    # Generic parity helper
    # ------------------------------------------------------------------
    def _run_catalog_case(
        self,
        stmt_id: str,
        params: Sequence[Any] = (),
        *,
        verify_d1_sql: str | None = None,
        verify_pg_sql: str | None = None,
        verify_params: Sequence[Any] = (),
        ordered: bool | None = None,
        allow_empty: bool = False,
        clock_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
        aggregate_float_columns: Sequence[str] = (),
        d1_params: Sequence[Any] | None = None,
        pg_params: Sequence[Any] | None = None,
        rollback_after: bool = True,
    ) -> Any:
        spec = self.catalog[stmt_id]
        scon = self.scons[spec.domain]
        sp = params if d1_params is None else d1_params
        pp = params if pg_params is None else pg_params

        if spec.direction == "read":
            s_cols, s_rows = _sqlite_exec(scon, spec.d1_sql, sp)
            with self.pg_conn.cursor() as cur:
                p_cols, p_rows = _pg_exec_dollar(cur, spec.pg_sql, pp)
            self.pg_conn.rollback()
        else:
            assert verify_d1_sql and verify_pg_sql, f"Write case {stmt_id} requires verify SQL"
            scon.execute("SAVEPOINT sp_w")
            try:
                _sqlite_exec(scon, spec.d1_sql, sp)
                s_cols, s_rows = _sqlite_exec(scon, verify_d1_sql, verify_params)
            finally:
                if rollback_after:
                    scon.execute("ROLLBACK TO sp_w")
                scon.execute("RELEASE sp_w")
            with self.pg_conn.cursor() as cur:
                _pg_exec_dollar(cur, spec.pg_sql, pp)
                p_cols, p_rows = _pg_exec_dollar(cur, verify_pg_sql, verify_params)
            if rollback_after:
                self.pg_conn.rollback()
            else:
                self.pg_conn.commit()
                scon.commit()

        effective_ordered = ordered
        if effective_ordered is None:
            effective_ordered = True if spec.direction == "write" else _d1_has_top_level_order_by(spec.d1_sql)
        rep = compare_result_sets(
            stmt_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=effective_ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
        )
        self.assertTrue(rep.ok, f"Parity failed for {stmt_id}: {rep.to_dict()}")
        self.executed_ids.add(stmt_id)
        return rep

    # ------------------------------------------------------------------
    # Test 01: Worker files 1..17 (56 pairs)
    # ------------------------------------------------------------------
    def test_01_worker_core_market_paper_reads_and_writes(self) -> None:
        # 1. news.ts
        self._run_catalog_case(
            "market.news.insert_crawled",
            [1, "New Crawled", "https://example.com/new", "cnyes", "positive", "2026-06-02 10:00:00", "sum"],
            verify_d1_sql="SELECT stock_id, title, url, source, sentiment, published_at, summary FROM news WHERE url = ?",
            verify_pg_sql="SELECT stock_id, title, url, source, sentiment, published_at, summary FROM market.news WHERE url = $1",
            verify_params=["https://example.com/new"],
        )
        # 2. newsEvidence.ts
        self._run_catalog_case(
            "market.news_evidence.select",
            ["2026-06-01", "2026-06-01 12:00:00", "2026-06-01 12:00:00", "2026-06-01 12:00:00"],
        )
        # 3. usLeading.ts
        self._run_catalog_case(
            "market.us_leading.upsert",
            ["2026-06-01", 5000.0, 0.01, 4950.0, 160.0, 0.02, 0.05, 5300.0, 0.005, 104.0, -0.002,
             3.2, -0.05, 14.5, "bullish", "2026-05-31", "2026-06-01 05:00:00", '{"src":"yf"}'],
            verify_d1_sql="SELECT date, sox_close, sentiment, created_at, source_times FROM us_market_signals WHERE date = ?",
            verify_pg_sql="SELECT date, sox_close, sentiment, created_at, source_times FROM market.us_market_signals WHERE date = $1",
            verify_params=["2026-06-01"],
            clock_columns=("created_at",),
            json_columns=("source_times",),
            rollback_after=False,
        )
        # PR #1002: a rerun without HY data keeps the stored hy_spread / hy_spread_chg.
        self._run_catalog_case(
            "market.us_leading.upsert",
            ["2026-06-01", 5001.0, 0.01, 4950.0, 160.0, 0.02, 0.05, 5300.0, 0.005, 104.0, -0.002,
             None, None, 14.5, "bullish", "2026-05-31", "2026-06-01 05:00:00", '{"src":"yf"}'],
            verify_d1_sql="SELECT date, sox_close, hy_spread, hy_spread_chg FROM us_market_signals WHERE date = ? AND hy_spread IS NOT NULL",
            verify_pg_sql="SELECT date, sox_close, hy_spread, hy_spread_chg FROM market.us_market_signals WHERE date = $1 AND hy_spread IS NOT NULL",
            verify_params=["2026-06-01"],
        )
        # 4. paperTwiiMark.ts
        self._run_catalog_case("core.paper_twii_mark.market_risk", ["2026-06-01"])
        self._run_catalog_case("market.paper_twii_mark.canonical_index", ["2026-06-01"])
        # 29. hmm_v4_inputs.py
        self._run_catalog_case("market.hmm_v4_inputs.prices", ["twse.mi_5mins_hist.official", "2026-05-28", "2026-06-01"])
        self._run_catalog_case("market.hmm_v4_inputs.sessions", ["2026-05-29", "2026-06-01"])
        self._run_catalog_case("market.hmm_v4_inputs.trading_day", ["2026-05-29"])
        # 5. ohlcvTradePlanLevels.ts
        self._run_catalog_case("market.ohlcv_trade_plan.prices_2", [1, 2, "2026-06-01"])
        self._run_catalog_case("core.ohlcv_trade_plan.stocks_2", ["2330", "2317"])
        # 6. positionRiskDistribution.ts
        self._run_catalog_case("market.position_risk.canonical_corr_before", ['["2330","2317"]', "2026-06-01", 5])
        self._run_catalog_case("market.position_risk.canonical_corr_on_or_before", ['["2330","2317"]', "2026-06-01", 5])
        self._run_catalog_case("market.position_risk.canonical_corr_none", ['["2330","2317"]', 5])
        self._run_catalog_case("multi_domain.position_risk.load_prices_2", ["2330", "2317", 2])
        # 7. momentumZone.ts
        self._run_catalog_case("market.momentum_zone.read_current", ["v2"])
        self._run_catalog_case(
            "market.momentum_zone.write_snapshot",
            ["2026-06-01", 50, 0.04, 0.08, 0.35, -0.02, 0.75, 0.70, "bullish", "v2"],
            verify_d1_sql="SELECT date, candidate_count, avg_5d_return, zone, pool_definition FROM screener_momentum_snapshots WHERE date = ?",
            verify_pg_sql="SELECT date, candidate_count, avg_5d_return, zone, pool_definition FROM market.screener_momentum_snapshots WHERE date = $1",
            verify_params=["2026-06-01"],
        )
        self._run_catalog_case("market.momentum_zone.load_oversold_history", ["v2", "2026-06-01", "2026-06-01"])
        # 8. paperPortfolioRisk.ts
        self._run_catalog_case("core.paper_portfolio_risk.sectors", ['["2330","2317"]'])
        self._run_catalog_case("paper.paper_portfolio_risk.latest_nav", [1])
        self._run_catalog_case("market.paper_portfolio_risk.prices", ['["2330","2317"]', "2026-06-01", 5])
        # 9. newsAnalyst.ts
        self._run_catalog_case("core.news_analyst.market_risk", ["2026-06-01"])
        self._run_catalog_case("market.news_analyst.market_breadth", ["2026-06-01"])
        self._run_catalog_case("market.news_analyst.concept_buzz", ["2026-06-01"])
        # 10. marketRiskRuntime.ts
        self._run_catalog_case("core.market_risk_runtime.latest_two")
        self._run_catalog_case("market.market_risk_runtime.latest_breadth")
        self._run_catalog_case("core.market_risk_runtime.quality_by_date", ["2026-06-01"])
        # 11. stockIdentityMarketBridge.ts
        self._run_catalog_case("core.stock_bridge.active_identities")
        self._run_catalog_case("core.stock_bridge.by_symbols_2", ["2330", "2317"])
        self._run_catalog_case("core.stock_bridge.by_ids_2", [1, 2])
        self._run_catalog_case("market.stock_bridge.price_history_before", ["[1,2]", "2026-06-01", 5])
        self._run_catalog_case("market.stock_bridge.price_history_on_or_before", ["[1,2]", "2026-06-01", 5])
        self._run_catalog_case("market.stock_bridge.price_history_none", ["[1,2]", 5])
        # 12. paperMarketDomainData.ts
        self._run_catalog_case("core.paper_domain_data.identities_2", ["2330", "2317"])
        self._run_catalog_case("market.paper_domain_data.latest_prices_2", [1, 2, "2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.paper_domain_data.atr_2", [1, 2, "2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.paper_domain_data.closing_marks_2", [1, 2, "2026-06-01"])
        # 13. marketRegimeFactorPacket.ts
        self._run_catalog_case("market.regime_factor_packet.inst_net_5d", ["2026-06-01"],
                               aggregate_float_columns=("foreign_billion", "trust_billion", "dealer_billion"))
        self._run_catalog_case("market.regime_factor_packet.leverage_stress", ["2026-06-01"],
                               aggregate_float_columns=("margin_billion", "short_billion"))
        self._run_catalog_case("market.regime_factor_packet.load_by_date", ["2026-06-01"])
        self._run_catalog_case("market.regime_factor_packet.load_latest")
        self._run_catalog_case(
            "market.regime_factor_packet.upsert",
            ["2026-06-01", "v1", 60, "high", '{"a":2}', '{}', '{}', '{}', '{}', '{}', "2026-06-01 16:00:00"],
            verify_d1_sql="SELECT date, score, level, factor_json, updated_at FROM market_regime_factor_packets WHERE date = ?",
            verify_pg_sql="SELECT date, score, level, factor_json, updated_at FROM market.market_regime_factor_packets WHERE date = $1",
            verify_params=["2026-06-01"],
            clock_columns=("updated_at",),
            json_columns=("factor_json",),
        )
        # 14. s12RuntimeBars.ts
        self._run_catalog_case("market.s12_bars.load_canonical_minute", ["2026-06-01", "2330"])
        self._run_catalog_case(
            "market.s12_bars.append_canonical_minute",
            ["2026-06-01", "2330", "09:02", 957.0, 960.0, 956.0, 959.0, 1500],
            verify_d1_sql="SELECT trade_date, symbol, minute_start, close, volume, source FROM intraday_minute_bars WHERE trade_date = ? AND symbol = ? ORDER BY minute_start",
            verify_pg_sql="SELECT trade_date, symbol, minute_start, close, volume, source FROM market.intraday_minute_bars WHERE trade_date = $1 AND symbol = $2 ORDER BY minute_start",
            verify_params=["2026-06-01", "2330"],
        )
        self._run_catalog_case("ops.s12_bars.load_cached_research", ["market", "2026-06-01", "2026-06-01", "s12_research_%", "s12_v1"])
        self._run_catalog_case("market.s12_bars.prev_trading_day_canonical", ["2330", "2026-06-01", "2330", "2026-06-01", 1])
        self._run_catalog_case("market.s12_bars.prev_trading_day_raw_ref", [1, "2026-06-01"])
        self._run_catalog_case("paper.s12_bars.intraday_rolling", ["2026-06-01", "2330", 5])
        # 15. marketRegimeState.ts
        self._run_catalog_case("market.regime_state.trading_sessions_before", ["2026-06-01", 5])
        self._run_catalog_case(
            "market.regime_state.insert_history",
            ["2026-06-02", "market-regime-state-v1", "bull_market", "bull_market", "bull", "hmm", 0, 0, '{"f":1}', "e" * 64,
             "2026-06-02 15:00:00", "2026-06-02 15:01:00"],
            verify_d1_sql="SELECT run_date, effective_label, state_checksum FROM market_regime_state_history_v1 WHERE run_date = ?",
            verify_pg_sql="SELECT run_date, effective_label, state_checksum FROM market.market_regime_state_history_v1 WHERE run_date = $1",
            verify_params=["2026-06-02"],
        )
        self._run_catalog_case(
            "market.regime_state.insert_revision",
            ["2026-06-02", "f" * 64, '{"f":1}', "2026-06-02 15:00:00", "2026-06-02 15:01:00"],
            verify_d1_sql="SELECT run_date, state_checksum, state_json FROM market_regime_state_revisions_v1 WHERE run_date = ?",
            verify_pg_sql="SELECT run_date, state_checksum, state_json FROM market.market_regime_state_revisions_v1 WHERE run_date = $1",
            verify_params=["2026-06-02"],
        )
        self._run_catalog_case("market.regime_state.readback_revision", ["2026-06-01", "c" * 64])
        self._run_catalog_case(
            "market.regime_state.read_observation_exact",
            ["2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00",
             "2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00"],
        )
        self._run_catalog_case(
            "market.regime_state.read_observation_on_or_before",
            ["2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00",
             "2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00"],
        )
        self._run_catalog_case(
            "market.regime_state.read_families_window_2",
            ["2026-05-29", "2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00",
             "2026-05-29", "2026-06-01", "2026-06-01 16:00:00", "2026-06-01 16:00:00"],
        )
        # 16. twseApi.ts
        self._run_catalog_case(
            "market.twse_api.upsert_chip_data",
            ["2330", "2026-06-01", 12000, 4000, 8000, 1000, 500, 500, 200, 100, 100, 50000, 2000],
            verify_d1_sql="SELECT symbol, date, foreign_net, trust_net, margin_balance FROM chip_data WHERE symbol = ? AND date = ?",
            verify_pg_sql="SELECT symbol, date, foreign_net, trust_net, margin_balance FROM market.chip_data WHERE symbol = $1 AND date = $2",
            verify_params=["2330", "2026-06-01"],
        )
        self._run_catalog_case(
            "market.twse_api.upsert_canonical_chip",
            ["2330", "2026-06-01", 100.0, 50.0, 5000.0, 20.0, 10.0, 300.0, "twse.tpex.official_margin_fallback", '{"s":1}', "2026-06-01"],
            verify_d1_sql="SELECT stock_id, date, source, margin_balance, short_balance FROM canonical_chip_daily WHERE stock_id = ? AND date = ? AND source = ?",
            verify_pg_sql="SELECT stock_id, date, source, margin_balance, short_balance FROM market.canonical_chip_daily WHERE stock_id = $1 AND date = $2 AND source = $3",
            verify_params=["2330", "2026-06-01", "twse.tpex.official_margin_fallback"],
        )
        self._run_catalog_case("core.twse_api.load_stocks_margin")
        self._run_catalog_case(
            "market.twse_api.upsert_margin_data",
            [1, "2026-06-01", 100, 50, 5000, 20, 10, 300, 0.06],
            verify_d1_sql="SELECT stock_id, date, margin_balance, short_ratio FROM margin_data WHERE stock_id = ? AND date = ?",
            verify_pg_sql="SELECT stock_id, date, margin_balance, short_ratio FROM market.margin_data WHERE stock_id = $1 AND date = $2",
            verify_params=[1, "2026-06-01"],
        )
        self._run_catalog_case("core.twse_api.load_stocks_price")
        self._run_catalog_case(
            "market.twse_api.upsert_stock_prices",
            [1, "2026-06-01", 956.0, 968.0, 952.0, 965.0, 35000, 961.0],
            verify_d1_sql="SELECT stock_id, date, open, high, low, close, volume, avg_price FROM stock_prices WHERE stock_id = ? AND date = ?",
            verify_pg_sql="SELECT stock_id, date, open, high, low, close, volume, avg_price FROM market.stock_prices WHERE stock_id = $1 AND date = $2",
            verify_params=[1, "2026-06-01"],
        )
        # 17. paperMarketData.ts
        self._run_catalog_case("core.paper_market_data.prev_trading_day", ["2026-06-01"])
        self._run_catalog_case(
            "paper.paper_market_data.log_regime_event",
            ["2026-06-01T09:00:00Z", "2026-06-01", "stop", "2330", "bull", "hold", "ok", "none", "1.0"],
            verify_d1_sql="SELECT ts, date, caller, symbol, regime, actual_action FROM exit_shadow_log WHERE symbol = ?",
            verify_pg_sql="SELECT ts, date, caller, symbol, regime, actual_action FROM paper.exit_shadow_log WHERE symbol = $1",
            verify_params=["2330"],
        )
        self._run_catalog_case("paper.paper_market_data.last_sell_order", [1, "2330"])
        self._run_catalog_case(
            "paper.paper_market_data.insert_sell_settlement",
            [1, 2, "2330", 477880.0, "2026-06-01", "2026-06-03"],
            verify_d1_sql="SELECT account_id, order_id, symbol, side, amount, trade_date, settlement_date FROM paper_settlements WHERE order_id = ?",
            verify_pg_sql="SELECT account_id, order_id, symbol, side, amount, trade_date, settlement_date FROM paper.paper_settlements WHERE order_id = $1",
            verify_params=[2],
        )
        self._run_catalog_case("multi_domain.paper_market_data.latest_price", ["2330"])
        self._run_catalog_case("core.paper_market_data.stock_name", ["2330"])
        self._run_catalog_case("multi_domain.paper_market_data.batch_latest_prices_2", ["2330", "2317"])
        self._run_catalog_case("multi_domain.paper_market_data.batch_atr_2", ["2330", "2317"])

    # ------------------------------------------------------------------
    # Test 02: tradingRestrictions.ts (22) & dataQualityMonitor.ts (43)
    # ------------------------------------------------------------------
    def test_02_trading_restrictions_and_data_quality_monitor(self) -> None:
        # 18. tradingRestrictions.ts
        self._run_catalog_case("market.trading_restrictions.historical_canonical_set", ["2026-06-01", "2026-06-01", "2026-05-25", "2026-06-01"])
        self._run_catalog_case("market.trading_restrictions.historical_canonical_detail", ["2026-06-01", "2026-06-01", "2026-05-25", "2026-06-01"], ordered=False)
        self._run_catalog_case("market.trading_restrictions.existing_attention_snapshot", ["finlab.trading_attention", "2026-06-01"])
        self._run_catalog_case(
            "market.trading_restrictions.reconcile_close_attention",
            ["2026-06-02", "finlab.trading_attention", "2026-06-02"],
            verify_d1_sql="SELECT symbol, active, end_date, updated_at FROM canonical_trading_restrictions WHERE source = ? ORDER BY symbol",
            verify_pg_sql="SELECT symbol, active, end_date, updated_at FROM market.canonical_trading_restrictions WHERE source = $1 ORDER BY symbol",
            verify_params=["finlab.trading_attention"],
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "market.trading_restrictions.reconcile_close_period",
            ["2026-06-02", "official.twse_halt", "2026-05-20", "2026-05-20"],
            verify_d1_sql="SELECT symbol, active, end_date, updated_at FROM canonical_trading_restrictions WHERE source = ? ORDER BY symbol",
            verify_pg_sql="SELECT symbol, active, end_date, updated_at FROM market.canonical_trading_restrictions WHERE source = $1 ORDER BY symbol",
            verify_params=["official.twse_halt"],
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "market.trading_restrictions.reconcile_upsert",
            ["2330", "attention", "TWSE", "2026-06-01", None, "finlab.trading_attention", "2026-06-01",
             "Updated Attention", "https://ex/u", '{"u":1}'],
            verify_d1_sql="SELECT symbol, title, active, updated_at FROM canonical_trading_restrictions WHERE symbol = ? AND source = ? AND source_date = ?",
            verify_pg_sql="SELECT symbol, title, active, updated_at FROM market.canonical_trading_restrictions WHERE symbol = $1 AND source = $2 AND source_date = $3",
            verify_params=["2330", "finlab.trading_attention", "2026-06-01"],
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "market.trading_restrictions.reconcile_closure_halt",
            ["2026-05-30", "2026-05-30", "2026-06-01", "official.twse_halt", "2317", "2026-06-01", None, None],
            verify_d1_sql="SELECT symbol, active, end_date, updated_at FROM canonical_trading_restrictions WHERE source = ? AND symbol = ?",
            verify_pg_sql="SELECT symbol, active, end_date, updated_at FROM market.canonical_trading_restrictions WHERE source = $1 AND symbol = $2",
            verify_params=["official.twse_halt", "2317"],
            clock_columns=("updated_at",),
        )
        self._run_catalog_case(
            "market.trading_restrictions.reconcile_close_untracked",
            ["2026-06-02", "official.twse_halt", "2317"],
            verify_d1_sql="SELECT symbol, active, end_date, updated_at FROM canonical_trading_restrictions WHERE source = ? AND symbol = ?",
            verify_pg_sql="SELECT symbol, active, end_date, updated_at FROM market.canonical_trading_restrictions WHERE source = $1 AND symbol = $2",
            verify_params=["official.twse_halt", "2317"],
            clock_columns=("updated_at",),
        )
        self._run_catalog_case("market.trading_restrictions.open_official_halts")
        self._run_catalog_case("market.trading_restrictions.consecutive_attention_by_source", ["official.tpex_notice", "2026-05-25", "2026-06-05"])
        self._run_catalog_case("paper.trading_restrictions.held_paper_positions", [1])
        self._run_catalog_case("market.trading_restrictions.live_canonical_set", ["2026-06-01", "2026-05-25"])
        self._run_catalog_case("market.trading_restrictions.live_canonical_detail", ["2026-06-01", "2026-05-25"], ordered=False)
        self._run_catalog_case("market.trading_restrictions.governance_set_live_current", ["2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.trading_restrictions.governance_buckets_live_current", ["2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.trading_restrictions.governance_set_historical_replay", ["2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.trading_restrictions.governance_buckets_historical_replay", ["2026-06-01", "2026-06-01"])
        self._run_catalog_case("market.trading_restrictions.traded_universe_latest", ["2026-05-25", "2026-06-05"])
        self._run_catalog_case("market.trading_restrictions.traded_universe_symbols_2", ["2330", "2317", "2026-05-25", "2026-06-05"])
        self._run_catalog_case("market.trading_restrictions.consecutive_attention_symbols_otc", ["6488", "2330", "2026-05-25", "2026-06-05"])
        self._run_catalog_case("market.trading_restrictions.consecutive_attention_symbols_listed", ["2330", "6488", "2026-05-25", "2026-06-05"])
        self._run_catalog_case("market.trading_restrictions.consecutive_attention_symbols_all", ["2330", "6488", "2026-05-25", "2026-06-05"])

        # 19. dataQualityMonitor.ts
        self._run_catalog_case("core.dq.classification_recs", ["2026-06-01"])
        self._run_catalog_case("market.dq.classification_industry_tags")
        self._run_catalog_case("paper.dq.pending_buy_latest_run", ["2026-06-01"])
        self._run_catalog_case("paper.dq.pending_buy_active_items", [1])
        self._run_catalog_case("core.dq.pending_buy_recs", ["2026-06-01"])
        self._run_catalog_case("market.dq.latest_price_shapes", ["[1,2]", "2026-06-01"])
        self._run_catalog_case("core.dq.board_lane_recs", ["2026-06-01"])
        self._run_catalog_case("core.dq.board_lane_stocks")
        self._run_catalog_case("paper.dq.board_lane_pending_buys", ["2026-06-01"])
        self._run_catalog_case("core.dq.recommendation_stats", ["2026-06-01"])
        self._run_catalog_case("core.dq.screener_seed_stats", ["未分類", "其他", "未分類", "其他", "2026-06-01"],
                               aggregate_float_columns=("avg_score",))
        self._run_catalog_case("market.dq.rrg_taxonomy_stats")
        self._run_catalog_case("ops.dq.screener_funnel_stats", ["2026-06-01"])
        self._run_catalog_case("learning.dq.prediction_groups", [self.recent_utc_date])
        self._run_catalog_case("learning.dq.feature_version_stats", ["2026-05-29"])
        # system_meta.dq.daily_recs_columns: compare PRAGMA table_info name column vs PG pg_attribute
        spec_cols = self.catalog["system_meta.dq.daily_recs_columns"]
        s_cols_rows = [(r[1],) for r in self.scons["core"].execute(spec_cols.d1_sql).fetchall()]
        with self.pg_conn.cursor() as cur:
            p_c, p_r = _pg_exec_dollar(cur, spec_cols.pg_sql, [])
        self.pg_conn.rollback()
        rep_cols = compare_result_sets("system_meta.dq.daily_recs_columns", ["name"], s_cols_rows, p_c, p_r)
        self.assertTrue(rep_cols.ok, f"daily_recs_columns parity failed: {rep_cols.to_dict()}")
        self.executed_ids.add("system_meta.dq.daily_recs_columns")

        self._run_catalog_case("learning.dq.dataset_manifest_stats", ["2026-06-01"])
        self._run_catalog_case("market.dq.theme_signal_stats", ["2026-06-01"])
        self._run_catalog_case("market.dq.stock_theme_feature_stats", ["2026-06-01"])
        self._run_catalog_case("ops.dq.retrain_followup_stats")
        self._run_catalog_case("market.dq.market_index_twii_stats")
        self._run_catalog_case("market.dq.market_index_twoii_stats")
        self._run_catalog_case("market.dq.futures_day_stats")
        self._run_catalog_case("market.dq.canonical_market_daily_overview")
        self._run_catalog_case("market.dq.market_summary_stats")
        self._run_catalog_case("market.dq.institutional_amount_stats")
        self._run_catalog_case("market.dq.pcr_stats")
        self._run_catalog_case("market.dq.large_trader_stats")
        self._run_catalog_case("market.dq.business_signal_stats")
        self._run_catalog_case("market.dq.gdelt_stats", ["2026-06-01"])
        self._run_catalog_case("market.dq.gdelt_quality_stats")
        self._run_catalog_case("core.dq.recommendation_decision_availability", ["2026-06-01"])
        self._run_catalog_case("paper.dq.held_paper_positions")
        self._run_catalog_case("learning.dq.model_ic_evidence_branch", ["ensemble", "LightGBM", "ensemble", "LightGBM"])
        self._run_catalog_case("learning.dq.model_ic_evidence_outer", ["ensemble", "LightGBM", "ensemble", "LightGBM"])
        self._run_catalog_case("market.dq.latest_table_max_stock_prices")
        self._run_catalog_case("market.dq.latest_table_count_stock_prices", ["2026-06-01"])
        self._run_catalog_case("market.dq.latest_table_max_chip_data")
        self._run_catalog_case("market.dq.latest_table_count_chip_data", ["2026-06-01"])
        self._run_catalog_case("market.dq.latest_table_max_technical_indicators")
        self._run_catalog_case("market.dq.latest_table_count_technical_indicators", ["2026-06-01"])
        self._run_catalog_case("learning.dq.latest_table_max_predictions")
        self._run_catalog_case("learning.dq.latest_table_count_predictions", [self.recent_utc_date])

    # ------------------------------------------------------------------
    # Test 03: Python services (20..28, 66 pairs) + Live PG16 catalog verifier
    # ------------------------------------------------------------------
    def test_03_python_services_and_native_bootstrap_catalog_verifier(self) -> None:
        # 20. forward_net_return.py
        self._run_catalog_case("market.forward_net_return.sessions", ["2026-05-28", 5])
        self._run_catalog_case("market.forward_net_return.load_prices_2", ["2330", "2317", "2026-05-29", "2026-06-01"])
        # 21. l4_risk_history.py
        self._run_catalog_case("market.l4_risk_history.canonical_payloads_2", ["2330", "2317", "2026-05-28", "2026-06-01"])
        # 22. screener_seed_domain_shadow.py
        self._run_catalog_case("ops.screener_seed_shadow.ops_seed_rows", ["2026-06-01"])
        self._run_catalog_case("core.screener_seed_shadow.daily_recs_2", ["2026-06-01", "2330", "2317"])
        self._run_catalog_case("core.screener_seed_shadow.stocks_2", ["2330", "2317"])
        # 23. sector_flow_pit_history.py
        self._run_catalog_case("market.sector_flow_pit.publish_read_flow", ["2026-06-01"])
        self._run_catalog_case(
            "market.sector_flow_pit.publish_insert",
            ["gen_0601", "2026-06-01", "2026-06-01 17:00:00", '[{"sector":"AI"}]', "2" * 64, 1],
            verify_d1_sql="SELECT generation_id, signal_date, available_at, payload_json, payload_checksum, row_count FROM sector_flow_pit_generations_v1 WHERE generation_id = ?",
            verify_pg_sql="SELECT generation_id, signal_date, available_at, payload_json, payload_checksum, row_count FROM market.sector_flow_pit_generations_v1 WHERE generation_id = $1",
            verify_params=["gen_0601"],
        )
        self._run_catalog_case("market.sector_flow_pit.publish_readback", ["gen_0529"])
        self._run_catalog_case("market.sector_flow_pit.load_generation", ["2026-06-01", "2026-06-01 08:00:00"])
        self._run_catalog_case("market.sector_flow_pit.load_manifest", ["snap_1", "industry_theme"])
        self._run_catalog_case("market.sector_flow_pit.load_memberships", ["snap_1", "industry_theme"])
        # 24. pipeline_persona_context.py
        self._run_catalog_case("market.persona_context.taxonomy_tags_2", ["2330", "2317", "2026-06-01", "2026-06-01 12:00:00"])
        self._run_catalog_case("market.persona_context.concept_buzz_2", ["2026-06-01", "AI", "CoWoS", "2026-06-01 12:00:00"])
        # 25. r33_serving_inputs.py
        self._run_catalog_case(
            "ops.r33_serving_inputs.write_coverage_log",
            ["INFO", "r33_serving", "coverage ok", '{"cov":1.0}'],
            verify_d1_sql="SELECT level, cron_name, message, meta, created_at FROM system_logs WHERE cron_name = ?",
            verify_pg_sql="SELECT level, cron_name, message, meta, created_at FROM ops.system_logs WHERE cron_name = $1",
            verify_params=["r33_serving"],
            clock_columns=("created_at",),
        )
        self._run_catalog_case("core.r33_serving_inputs.holding_stocks_2", ["2330", "2317"])
        # 26. pit_sector_alpha.py
        self._run_catalog_case("market.pit_sector_alpha.latest_meta", ["2026-06-01", "v2", "2026-06-01 08:00:00"])
        self._run_catalog_case("core.pit_sector_alpha.market_risk_lag", ["2026-05-28", "2026-06-01"])
        self._run_catalog_case("market.pit_sector_alpha.flow_rows", ["2026-05-29", "v2", "2026-06-01 08:00:00"])

        # 27. native_paper_bootstrap.py (3 catalog queries + live verifier proof + 3 paging queries)
        _, boot_fns = extract_py_pg_symbols("ml-controller/services/native_paper_bootstrap.py", REPO_ROOT)
        inspect_fn = boot_fns["inspect_native_bootstrap_pg_catalog"]
        # Create test triggers on paper.paper_orders inside a rolled-back transaction:
        #   - trg_good_always: enabled ('O'), no WHEN, no UPDATE OF -> MUST be returned
        #   - trg_disabled: DISABLE TRIGGER ('D') -> MUST be EXCLUDED
        #   - trg_cond_when: WHEN (NEW.shares > 0) (tgqual IS NOT NULL) -> MUST be EXCLUDED
        #   - trg_col_specific: UPDATE OF shares (tgattr non-empty) -> MUST be EXCLUDED
        with self.pg_conn.cursor() as cur:
            cur.execute("""
                CREATE OR REPLACE FUNCTION paper._test_boot_noop() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
                CREATE TRIGGER trg_good_always AFTER INSERT ON paper.paper_orders
                    FOR EACH ROW EXECUTE FUNCTION paper._test_boot_noop();
                CREATE TRIGGER trg_disabled AFTER INSERT ON paper.paper_orders
                    FOR EACH ROW EXECUTE FUNCTION paper._test_boot_noop();
                ALTER TABLE paper.paper_orders DISABLE TRIGGER trg_disabled;
                CREATE TRIGGER trg_cond_when AFTER INSERT ON paper.paper_orders
                    FOR EACH ROW WHEN (NEW.shares > 0) EXECUTE FUNCTION paper._test_boot_noop();
                CREATE TRIGGER trg_col_specific AFTER UPDATE OF shares ON paper.paper_orders
                    FOR EACH ROW EXECUTE FUNCTION paper._test_boot_noop();
            """)

            def _pg_query_adapter(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                cols, rows = _pg_exec_dollar(cur, sql, params)
                return [dict(zip(cols, r)) for r in rows]

            summary = inspect_fn(_pg_query_adapter, domain="paper", table="paper_orders")
            self.assertIn("paper_orders", summary["tables"])
            self.assertIn("premarket_serving_predictions_v1", summary["tables"])
            aux_names = {row["name"] for row in summary["auxiliary"]}
            self.assertIn("trg_good_always", aux_names, "Enabled whole-row unconditional trigger MUST be listed")
            self.assertNotIn("trg_disabled", aux_names, "Disabled trigger (tgenabled='D') MUST be excluded")
            self.assertNotIn("trg_cond_when", aux_names, "Conditional WHEN trigger (tgqual IS NOT NULL) MUST be excluded")
            self.assertNotIn("trg_col_specific", aux_names, "Column-specific trigger (non-empty tgattr) MUST be excluded")
            # Compare table_info columns & PKs against SQLite PRAGMA table_info(paper_orders)
            s_tinfo = self.scons["paper"].execute("PRAGMA table_info(paper_orders)").fetchall()
            s_col_pks = [(r[1], int(r[5])) for r in s_tinfo]
            p_col_pks = [(r["name"], int(r["pk"])) for r in summary["columns"] if r["name"] != "legacy_rowid"]
            self.assertEqual(p_col_pks, s_col_pks)
            # Also verify core.stocks & paper.paper_orders table_info directly via catalog pairs (1 param = [table])
            spec_ti = self.catalog["system_meta.native_bootstrap.table_info"]
            s_sc = [(r[1], int(r[5])) for r in self.scons["core"].execute("PRAGMA table_info(stocks)").fetchall()]
            _, p_ti_rows = _pg_exec_dollar(cur, spec_ti.pg_sql, ["stocks"])
            p_sc = [(r[1], int(r[5])) for r in p_ti_rows]
            self.assertEqual(p_sc, s_sc)
            spec_ti_paper = self.catalog["system_meta.native_bootstrap.table_info.paper"]
            _, p_ti_paper_rows = _pg_exec_dollar(cur, spec_ti_paper.pg_sql, ["paper_orders"])
            self.assertEqual([(r[1], int(r[5])) for r in p_ti_paper_rows], s_col_pks)
            # Execute all other per-domain 0-param list_tables & list_auxiliary catalog queries on live PG16
            for sys_dom in ("core", "execution", "learning", "market", "ops", "research"):
                lt_sid = f"system_meta.native_bootstrap.list_tables.{sys_dom}"
                la_sid = f"system_meta.native_bootstrap.list_auxiliary.{sys_dom}"
                _pg_exec_dollar(cur, self.catalog[lt_sid].pg_sql, [])
                _pg_exec_dollar(cur, self.catalog[la_sid].pg_sql, [])
                self.executed_ids.update({lt_sid, la_sid})
        self.pg_conn.rollback()
        self.executed_ids.update({
            "system_meta.native_bootstrap.list_tables",
            "system_meta.native_bootstrap.list_auxiliary",
            "system_meta.native_bootstrap.table_info",
            "system_meta.native_bootstrap.table_info.paper",
        })
        self._run_catalog_case("paper.native_bootstrap.integer_page_initial", [1, 2])
        self._run_catalog_case("paper.native_bootstrap.integer_page_cursor", [1, 1, 2])
        self._run_catalog_case("paper.native_bootstrap.offset_page", [2, 1])
        for dom, tbl, where_col, pk_cols, is_int_key, _explicit_cols in boot_fns["build_native_bootstrap_table_specs_pg_sql"]():
            where_args: list[Any] = (
                ["2026-06-01"] if where_col == "date" else ([1] if where_col in ("id", "account_id") else [])
            )
            if is_int_key:
                if (dom, tbl) == ("paper", "paper_orders"):
                    continue
                self._run_catalog_case(
                    f"{dom}.native_bootstrap.integer_page_initial.{tbl}",
                    [*where_args, 2],
                    allow_empty=True,
                )
                self._run_catalog_case(
                    f"{dom}.native_bootstrap.integer_page_cursor.{tbl}",
                    [*where_args, 0, 2],
                    allow_empty=True,
                )
            else:
                if (dom, tbl) == ("paper", "premarket_serving_predictions_v1"):
                    continue
                self._run_catalog_case(
                    f"{dom}.native_bootstrap.offset_page.{tbl}",
                    [*where_args, 2, 0],
                    allow_empty=True,
                )

        # 28. recommendation_service.py (31 pairs)
        self._run_catalog_case("core.reco.opb_recommendations", ["2026-05-01", "2026-06-05", 10], json_columns=("alpha_allocation",))
        self._run_catalog_case(
            "paper.reco.prune_serving_predictions",
            ["2026-05-25"],
            verify_d1_sql="SELECT prediction_date, stock_id FROM premarket_serving_predictions_v1 ORDER BY prediction_date, stock_id",
            verify_pg_sql="SELECT prediction_date, stock_id FROM paper.premarket_serving_predictions_v1 ORDER BY prediction_date, stock_id",
        )
        self._run_catalog_case("paper.reco.existing_serving_stock_ids", ["2026-06-01"])
        self._run_catalog_case(
            "paper.reco.upsert_serving_prediction",
            ["2026-06-01", 1, "run_2", 965.0, 925.0, 1010.0, 1050.0, '{"v":2}', "chk_u2"],
            verify_d1_sql="SELECT prediction_date, stock_id, producer_run_id, entry_price, execution_checksum, generated_at FROM premarket_serving_predictions_v1 WHERE prediction_date = ? AND stock_id = ?",
            verify_pg_sql="SELECT prediction_date, stock_id, producer_run_id, entry_price, execution_checksum, generated_at FROM paper.premarket_serving_predictions_v1 WHERE prediction_date = $1 AND stock_id = $2",
            verify_params=["2026-06-01", 1],
            clock_columns=("generated_at",),
        )
        self._run_catalog_case(
            "paper.reco.delete_expired_serving_predictions",
            ["2026-05-25"],
            verify_d1_sql="SELECT prediction_date, stock_id FROM premarket_serving_predictions_v1 ORDER BY prediction_date, stock_id",
            verify_pg_sql="SELECT prediction_date, stock_id FROM paper.premarket_serving_predictions_v1 ORDER BY prediction_date, stock_id",
        )
        self._run_catalog_case("paper.reco.readback_serving_predictions", ["2026-06-01", "run_1"])
        self._run_catalog_case(
            "ops.reco.delete_l2_timesfm_funnel",
            ["run_a", "2026-06-01"],
            verify_d1_sql="SELECT id, stage FROM screener_funnel_items WHERE run_id = ? ORDER BY id",
            verify_pg_sql="SELECT id, stage FROM ops.screener_funnel_items WHERE run_id = $1 ORDER BY id",
            verify_params=["run_a"],
        )
        self._run_catalog_case(
            "ops.reco.insert_l2_timesfm_funnel",
            ["run_a", "2026-06-01", "2330", "TSMC", "layer2_timesfm_enrichment", "pass", "ok", 88.0, 91.0, 1, '{"t":1}'],
            verify_d1_sql="SELECT run_id, symbol, stage, decision, score_after FROM screener_funnel_items WHERE stage = ?",
            verify_pg_sql="SELECT run_id, symbol, stage, decision, score_after FROM ops.screener_funnel_items WHERE stage = $1",
            verify_params=["layer2_timesfm_enrichment"],
        )
        self._run_catalog_case(
            "ops.reco.delete_l3_gate_funnel",
            ["run_a", "2026-06-01", "scoring"],
            verify_d1_sql="SELECT id, stage FROM screener_funnel_items WHERE run_id = ? ORDER BY id",
            verify_pg_sql="SELECT id, stage FROM ops.screener_funnel_items WHERE run_id = $1 ORDER BY id",
            verify_params=["run_a"],
        )
        self._run_catalog_case(
            "ops.reco.insert_l3_gate_funnel",
            ["run_a", "2026-06-01", "2330", "TSMC", "layer3_gate", "pass", "ok", 91.0, 92.0, 1, '{"g":1}'],
            verify_d1_sql="SELECT run_id, symbol, stage, decision, score_after FROM screener_funnel_items WHERE stage = ?",
            verify_pg_sql="SELECT run_id, symbol, stage, decision, score_after FROM ops.screener_funnel_items WHERE stage = $1",
            verify_params=["layer3_gate"],
        )
        self._run_catalog_case("ops.reco.latest_screener_seed_symbols", ["2026-06-01"])
        self._run_catalog_case("core.reco.select_tradable_ml_recs", ["2026-06-01"])
        self._run_catalog_case(
            "core.reco.update_daily_recommendation",
            ["2330", "TSMC", "Semi", 1, 95.0, "BUY", 0.91, "updated", '["wp"]', 1, 965.0,
             1000.0, 500.0, 65.0, 1.2, 85.0, 88.0, 90.0, 92.0, "Foundry", "TWSE",
             "tradable", 1, 1, '{"a":1}', '{"b":2}', '{"v":3}', '{"version":"score_v2"}',
             "2026-06-01", 1],
            verify_d1_sql="SELECT symbol, score, signal, ml_score, score_components FROM daily_recommendations WHERE date = ? AND stock_id = ?",
            verify_pg_sql="SELECT symbol, score, signal, ml_score, score_components FROM core.daily_recommendations WHERE date = $1 AND stock_id = $2",
            verify_params=["2026-06-01", 1],
            json_columns=("score_components",),
        )
        # Exercise update_filtered_recommendation on ALL 3 watch_points shapes: array ('2330'), non-array JSON ('2317'), invalid JSON ('6488')!
        for sym in ("2330", "2317", "6488"):
            self._run_catalog_case(
                "core.reco.update_filtered_recommendation",
                ['{"filtered":true}', "2026-06-01", sym],
                verify_d1_sql="SELECT symbol, score, signal, watch_points, ml_vote_summary, score_components, alpha_allocation FROM daily_recommendations WHERE date = ? AND symbol = ?",
                verify_pg_sql="SELECT symbol, score, signal, watch_points, ml_vote_summary, score_components, alpha_allocation FROM core.daily_recommendations WHERE date = $1 AND symbol = $2",
                verify_params=["2026-06-01", sym],
                json_columns=("watch_points", "ml_vote_summary", "score_components", "alpha_allocation"),
            )
        self._run_catalog_case("core.reco.select_re_rank_recs", ["2026-06-01"])
        self._run_catalog_case(
            "core.reco.update_re_rank_rec",
            [7, "2026-06-01", "2330"],
            verify_d1_sql="SELECT symbol, rank FROM daily_recommendations WHERE date = ? AND symbol = ?",
            verify_pg_sql="SELECT symbol, rank FROM core.daily_recommendations WHERE date = $1 AND symbol = $2",
            verify_params=["2026-06-01", "2330"],
        )
        self._run_catalog_case(
            "learning.reco.prune_predictions_by_date",
            ["2026-05-29"],
            verify_d1_sql="SELECT id, prediction_date FROM predictions ORDER BY id",
            verify_pg_sql="SELECT id, prediction_date FROM learning.predictions ORDER BY id",
        )
        self._run_catalog_case("learning.reco.prune_predictions_existing_ids", [self.recent_utc_date])
        self._run_catalog_case(
            "learning.reco.prune_predictions_by_ids_2",
            [self.recent_utc_date, 1, 999],
            verify_d1_sql="SELECT id, stock_id FROM predictions WHERE prediction_date = ? ORDER BY id",
            verify_pg_sql="SELECT id, stock_id FROM learning.predictions WHERE prediction_date = $1 ORDER BY id",
            verify_params=[self.recent_utc_date],
        )
        self._run_catalog_case("market.reco.canonical_revenue_monthly_2", ["2330", "2317"])
        self._run_catalog_case("market.reco.canonical_fundamental_features_2", ["2330", "2317", "2026-06-01", "2026-06-01"])
        self._run_catalog_case("learning.reco.opb_horizons_2", [1, "2026-05-29", 2, "2026-05-29", "v1"])
        self._run_catalog_case("learning.reco.opb_predictions_2", [1, "2026-05-29", "2026-06-01", 2, "2026-05-29", "2026-06-01"])
        self._run_catalog_case(
            "paper.reco.delete_stale_serving_predictions_2",
            ["2026-06-01", 2, 999],
            verify_d1_sql="SELECT prediction_date, stock_id FROM premarket_serving_predictions_v1 WHERE prediction_date = ? ORDER BY stock_id",
            verify_pg_sql="SELECT prediction_date, stock_id FROM paper.premarket_serving_predictions_v1 WHERE prediction_date = $1 ORDER BY stock_id",
            verify_params=["2026-06-01"],
        )
        self._run_catalog_case(
            "learning.reco.delete_ensemble_predictions_by_date",
            [1, "2026-05-29"],
            verify_d1_sql="SELECT id, model_name FROM predictions WHERE stock_id = ? ORDER BY id",
            verify_pg_sql="SELECT id, model_name FROM learning.predictions WHERE stock_id = $1 ORDER BY id",
            verify_params=[1],
        )
        self._run_catalog_case(
            "learning.reco.delete_non_ensemble_predictions_by_date",
            [2, self.recent_utc_date],
            verify_d1_sql="SELECT id, model_name FROM predictions ORDER BY id",
            verify_pg_sql="SELECT id, model_name FROM learning.predictions ORDER BY id",
        )
        # Seed a row dated today_tw inside transaction to exercise today_tw deletes
        for sid_del, model_seed in (
            ("learning.reco.delete_ensemble_predictions_today_tw", "ensemble"),
            ("learning.reco.delete_non_ensemble_predictions_today_tw", "LightGBM"),
        ):
            self.scons["learning"].execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) VALUES (901, 1, ?, '2026-06-01 00:00:00', ?)",
                (model_seed, self.today_tw),
            )
            self.scons["learning"].commit()
            with self.pg_conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO learning.predictions (id, stock_id, model_name, generated_at, prediction_date) VALUES (901, 1, %s, '2026-06-01 00:00:00', %s)",
                    (model_seed, self.today_tw),
                )
            self.pg_conn.commit()
            try:
                self._run_catalog_case(
                    sid_del,
                    [1],
                    verify_d1_sql="SELECT id, model_name FROM predictions WHERE prediction_date = ? ORDER BY id",
                    verify_pg_sql="SELECT id, model_name FROM learning.predictions WHERE prediction_date = $1 ORDER BY id",
                    verify_params=[self.today_tw],
                    allow_empty=True,
                )
            finally:
                self.scons["learning"].execute("DELETE FROM predictions WHERE id = 901")
                self.scons["learning"].commit()
                with self.pg_conn.cursor() as cur:
                    cur.execute("DELETE FROM learning.predictions WHERE id = 901")
                self.pg_conn.commit()

        self._run_catalog_case(
            "learning.reco.insert_per_model_prediction",
            [1, "CatBoost", "2026-06-02", 5, 0.62, '{"p":1}', 960.0, 920.0, 1000.0, 1040.0, "buy", "fv_v11", "BUY"],
            verify_d1_sql="SELECT stock_id, model_name, generated_at, prediction_date, horizon, trade_signal, feature_version, signal_raw FROM predictions WHERE model_name = ? AND prediction_date = ?",
            verify_pg_sql="SELECT stock_id, model_name, generated_at, prediction_date, horizon, trade_signal, feature_version, signal_raw FROM learning.predictions WHERE model_name = $1 AND prediction_date = $2",
            verify_params=["CatBoost", "2026-06-02"],
            clock_columns=("generated_at",),
        )
        self._run_catalog_case("core.reco.existing_seed_stock_ids_2", ["2026-06-01", 1, 2])
        self._run_catalog_case(
            "core.reco.delete_stale_recs_2",
            ["2026-06-01", 2, 999],
            verify_d1_sql="SELECT stock_id, symbol FROM daily_recommendations WHERE date = ? ORDER BY id",
            verify_pg_sql="SELECT stock_id, symbol FROM core.daily_recommendations WHERE date = $1 ORDER BY id",
            verify_params=["2026-06-01"],
        )

    # ------------------------------------------------------------------
    # Test 04: Seq Scan + Heap ctid Perturbation Tie-Breakers + Flip RED
    # ------------------------------------------------------------------
    def test_04_seq_scan_heap_perturbation_tie_breakers_and_mutation_red(self) -> None:
        # Perturb physical PG heap ctid order via UPDATE on tied rows, then run under
        # `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`
        # to prove deterministic tie-breakers survive Seq Scan + heap reordering,
        # AND that flipping the tie-breaker FAILS RED!
        with self.pg_conn.cursor() as cur:
            # Perturb concept_buzz (id=1 moves after id=2,4 in heap)
            cur.execute("UPDATE market.concept_buzz SET sentiment_avg = sentiment_avg WHERE id = 1")
            # Perturb daily_recommendations (id=2 moves after id=3 in heap)
            cur.execute("UPDATE core.daily_recommendations SET score = score WHERE id = 2")
            # Perturb source_quality_metrics (id=1 moves after id=2 in heap)
            cur.execute("UPDATE market.source_quality_metrics SET missing_rate = missing_rate WHERE id = 1")
            # Perturb run_artifacts (art_a moves after art_b in heap)
            cur.execute("UPDATE ops.run_artifacts SET row_count = row_count WHERE artifact_id = 'art_a'")
            # Perturb screener_funnel_runs (run_a moves after run_b in heap)
            cur.execute("UPDATE ops.screener_funnel_runs SET final_count = final_count WHERE run_id = 'run_a'")
            # Perturb finlab_taxonomy_tags ('AI' moves after 'CoWoS' in heap)
            cur.execute("UPDATE market.finlab_taxonomy_tags SET weight = weight WHERE symbol = '2330' AND tag = 'AI'")
            # Perturb canonical_market_index_daily (TAIEX/other_a moves after TWII/other_b in heap)
            cur.execute("UPDATE market.canonical_market_index_daily SET close = close WHERE date = '2026-05-29' AND symbol = 'TAIEX'")
            # Perturb screener_funnel_items (id=3 '2317' moves after id=1 '2330' in heap)
            cur.execute("UPDATE ops.screener_funnel_items SET score_after = score_after WHERE id = 3")
            cur.execute("SET LOCAL enable_indexscan = off")
            cur.execute("SET LOCAL enable_bitmapscan = off")

            tie_cases: list[tuple[str, Sequence[Any], str, str]] = [
                ("market.news_analyst.concept_buzz", ["2026-06-01"], "id ASC", "id DESC"),
                ("core.reco.select_re_rank_recs", ["2026-06-01"], "id ASC", "id DESC"),
                ("core.reco.opb_recommendations", ["2026-05-01", "2026-06-05", 10], "id ASC", "id DESC"),
                ("market.dq.gdelt_quality_stats", [], "id ASC", "id DESC"),
                ("ops.s12_bars.load_cached_research", ["market", "2026-06-01", "2026-06-01", "s12_research_%", "s12_v1"], "artifact_id ASC", "artifact_id DESC"),
                ("ops.dq.screener_funnel_stats", ["2026-06-01"], "run_id ASC", "run_id DESC"),
                ("ops.screener_seed_shadow.ops_seed_rows", ["2026-06-01"], "sfi.symbol ASC, sfi.id ASC", "sfi.symbol DESC, sfi.id DESC"),
                ("market.persona_context.taxonomy_tags_2", ["2330", "2317", "2026-06-01", "2026-06-01 12:00:00"], "tag ASC", "tag DESC"),
                ("market.paper_twii_mark.canonical_index", ["2026-05-29"], "symbol ASC, source ASC", "symbol DESC, source DESC"),
            ]
            for sid, params, good_tie, flipped_tie in tie_cases:
                spec = self.catalog[sid]
                s_cols, s_rows = _sqlite_exec(self.scons[spec.domain], spec.d1_sql, params)
                p_cols, p_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
                rep = compare_result_sets(f"{sid}::seqscan", s_cols, s_rows, p_cols, p_rows)
                self.assertTrue(rep.ok, f"Seq Scan + heap perturbation failed for {sid}: {rep.to_dict()}")

                # Mutation RED: flip tie-breaker and assert strict divergence!
                self.assertIn(good_tie, spec.pg_sql, f"Expected tie-breaker {good_tie!r} in {sid}")
                mutated_pg = spec.pg_sql.replace(good_tie, flipped_tie, 1)
                m_cols, m_rows = _pg_exec_dollar(cur, mutated_pg, params)
                m_rep = compare_result_sets(f"{sid}::flipped_tie_red", s_cols, s_rows, m_cols, m_rows)
                self.assertFalse(m_rep.ok, f"Tie-breaker flip mutation MUST FAIL RED for {sid}!")
        self.pg_conn.rollback()

    def test_04b_row_order_follows_the_index_d1_reads(self) -> None:
        """Rows that tie on the written ORDER BY (or have none) come out in the order of the D1 index."""
        core = self.scons["core"]
        rec = "INSERT INTO {}daily_recommendations (id, date, symbol, name, rank, score, reason) VALUES ({}, '2031-02-01', '{}', 'x', 5, {}, 'x')"
        stock = "INSERT INTO {}stocks (id, symbol, name, market) VALUES ({}, '{}', 'x', 'TWSE')"
        inserts = [(rec, 990011, "T1", 10), (rec, 990012, "T2", 20), (stock, 990021, "9998"), (stock, 990022, "9997")]
        core.execute("SAVEPOINT sp_order")
        try:
            with self.pg_conn.cursor() as cur:
                for tpl, *vals in inserts:
                    core.execute(tpl.format("", *vals))
                    cur.execute(tpl.format("core.", *vals))
                for sid, params, expected in (
                    ("core.reco.select_re_rank_recs", ["2031-02-01"], ["T2", "T1"]),
                    ("core.r33_serving_inputs.holding_stocks_2", ["9997", "9998"], ["9997", "9998"]),
                ):
                    spec = self.catalog[sid]
                    s_cols, s_rows = _sqlite_exec(core, spec.d1_sql, params)
                    p_cols, p_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
                    self.assertEqual([r[s_cols.index("symbol")] for r in s_rows], expected, sid)
                    self.assertEqual([r[p_cols.index("symbol")] for r in p_rows], expected, sid)
        finally:
            self.pg_conn.rollback()
            core.execute("ROLLBACK TO sp_order")
            core.execute("RELEASE sp_order")

    # ------------------------------------------------------------------
    # Test 05: Live SQL Mutation RED Proofs
    # ------------------------------------------------------------------
    def test_05_live_sql_mutation_red_proofs(self) -> None:
        # 1. ILIKE -> LIKE mutation RED on case-mixed `SCORE_V2` row in daily_recommendations
        spec_rec = self.catalog["core.dq.recommendation_stats"]
        s_c, s_r = _sqlite_exec(self.scons["core"], spec_rec.d1_sql, ["2026-06-01"])
        with self.pg_conn.cursor() as cur:
            m_c, m_r = _pg_exec_dollar(cur, spec_rec.pg_sql.replace("ILIKE", "LIKE"), ["2026-06-01"])
        self.pg_conn.rollback()
        self.assertFalse(compare_result_sets("mut_ilike", s_c, s_r, m_c, m_r).ok, "ILIKE->LIKE mutation MUST fail RED")

        # 2. Drop sv_compat.json_valid guard on invalid JSON row -> PG MUST crash RED!
        spec_avail = self.catalog["core.dq.recommendation_decision_availability"]
        unsafe_sql = spec_avail.pg_sql.replace(
            "CASE WHEN sv_compat.json_valid(dr.score_components) THEN dr.score_components::jsonb ELSE NULL END",
            "dr.score_components::jsonb",
        )
        with self.assertRaises(Exception):
            with self.pg_conn.cursor() as cur:
                _pg_exec_dollar(cur, unsafe_sql, ["2026-06-01"])
        self.pg_conn.rollback()

        # 3. Drop ::BIGINT cast on SUM(BIGINT) -> PG returns Decimal, MUST fail RED with decimal_type_mismatch!
        no_cast_sql = spec_avail.pg_sql.replace("SUM(final_buy_count)::BIGINT", "SUM(final_buy_count)")
        s_c, s_r = _sqlite_exec(self.scons["core"], spec_avail.d1_sql, ["2026-06-01"])
        with self.pg_conn.cursor() as cur:
            m_c, m_r = _pg_exec_dollar(cur, no_cast_sql, ["2026-06-01"])
        self.pg_conn.rollback()
        rep_dec = compare_result_sets("mut_sum_bigint", s_c, s_r, m_c, m_r)
        self.assertFalse(rep_dec.ok, "Dropping SUM::BIGINT cast MUST fail RED")
        self.assertTrue(any(d.diff_code == "decimal_type_mismatch" for d in rep_dec.diffs))

        # 4. Mutate julianday offset in newsEvidence.ts (-3.0 -> -0.01) -> fails RED!
        spec_news = self.catalog["market.news_evidence.select"]
        np = ["2026-06-01", "2026-06-01 12:00:00", "2026-06-01 12:00:00", "2026-06-01 12:00:00"]
        s_c, s_r = _sqlite_exec(self.scons["market"], spec_news.d1_sql, np)
        with self.pg_conn.cursor() as cur:
            m_c, m_r = _pg_exec_dollar(cur, spec_news.pg_sql.replace("- 3.0", "- 0.01"), np)
        self.pg_conn.rollback()
        self.assertFalse(compare_result_sets("mut_julianday", s_c, s_r, m_c, m_r).ok, "julianday offset mutation MUST fail RED")

        # 5. Mutate non-array watch_points preservation in update_filtered_recommendation -> fails RED!
        spec_flt = self.catalog["core.reco.update_filtered_recommendation"]
        mut_flt = spec_flt.pg_sql.replace("ELSE wp::text", "ELSE jsonb_build_array('mutated')::text")
        self.scons["core"].execute("SAVEPOINT sp_mf")
        try:
            _sqlite_exec(self.scons["core"], spec_flt.d1_sql, ['{"filtered":true}', "2026-06-01", "2317"])
            s_c, s_r = _sqlite_exec(self.scons["core"], "SELECT watch_points FROM daily_recommendations WHERE date = ? AND symbol = ?", ["2026-06-01", "2317"])
        finally:
            self.scons["core"].execute("ROLLBACK TO sp_mf")
            self.scons["core"].execute("RELEASE sp_mf")
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar(cur, mut_flt, ['{"filtered":true}', "2026-06-01", "2317"])
            m_c, m_r = _pg_exec_dollar(cur, "SELECT watch_points FROM core.daily_recommendations WHERE date = $1 AND symbol = $2", ["2026-06-01", "2317"])
        self.pg_conn.rollback()
        self.assertFalse(compare_result_sets("mut_wp_non_array", s_c, s_r, m_c, m_r, json_columns=("watch_points",)).ok)

    # ------------------------------------------------------------------
    # Test 06: 2-connection PG16 races. Each family runs the production statements twice: with the registered
    #          locks the committed rows equal "holder first, then contender"; without them they must not.
    # ------------------------------------------------------------------
    def _race(
        self,
        *,
        setup: Sequence[tuple[str, Sequence[Any]]],
        holder_lock: Sequence[tuple[str, Sequence[Any]]],
        holder_first: Callable[[Any], Any],
        holder_last: Callable[[Any, Any], None],
        contender_lock: Sequence[tuple[str, Sequence[Any]]],
        contender: Callable[[Any], None],
        probe: tuple[str, Sequence[Any]],
        cleanup: Sequence[tuple[str, Sequence[Any]]],
        locked: bool,
    ) -> tuple[bool, list[tuple[Any, ...]]]:
        """Return (contender was blocked while the holder was open, committed rows)."""
        import psycopg  # type: ignore[import-not-found]

        def run(conn: Any, steps: Sequence[tuple[str, Sequence[Any]]]) -> None:
            with conn.cursor() as cur:
                for sql, params in steps:
                    _pg_exec_dollar(cur, sql, params)

        finished = threading.Event()
        errors: list[BaseException] = []
        with psycopg.connect(self.dsn, autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute("SET session_replication_role = replica")
            run(admin, cleanup)
            try:
                run(admin, setup)
                with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
                    if locked:
                        run(c1, holder_lock)
                    with c1.cursor() as cur1:
                        state = holder_first(cur1)

                    def _contend() -> None:
                        try:
                            if locked:
                                run(c2, contender_lock)
                            with c2.cursor() as cur2:
                                contender(cur2)
                            c2.commit()
                        except BaseException as exc:  # surfaced below
                            errors.append(exc)
                        finally:
                            finished.set()

                    t = threading.Thread(target=_contend)
                    t.start()
                    blocked = not finished.wait(0.6)
                    with c1.cursor() as cur1:
                        holder_last(cur1, state)
                    c1.commit()
                    t.join(timeout=8.0)
                    self.assertFalse(t.is_alive())
                    self.assertEqual(errors, [])
                with admin.cursor() as cur:
                    _, rows = _pg_exec_dollar(cur, *probe)
                return blocked, [tuple(r) for r in rows]
            finally:
                run(admin, cleanup)

    def _assert_race_needs_lock(self, label: str, expected: list[tuple[Any, ...]], **race: Any) -> None:
        blocked, rows = self._race(locked=True, **race)
        self.assertTrue(blocked, f"{label}: contender must wait for the holder")
        self.assertEqual(rows, expected, f"{label}: rows after the locked race")
        _, unlocked = self._race(locked=False, **race)
        self.assertNotEqual(unlocked, expected, f"{label}: without the registered locks the result must be wrong")

    def test_06_two_conn_races_need_the_registered_locks(self) -> None:
        reco_c, reco_f = extract_py_pg_symbols("ml-controller/services/recommendation_service.py", REPO_ROOT)
        sfp_c, _ = extract_py_pg_symbols("ml-controller/services/sector_flow_pit_history.py", REPO_ROOT)
        tr_c = extract_ts_pg_constants("worker/src/lib/tradingRestrictions.ts", REPO_ROOT)
        mrs_c = extract_ts_pg_constants("worker/src/lib/marketRegimeState.ts", REPO_ROOT)
        pmd_c = extract_ts_pg_constants("worker/src/lib/paperMarketData.ts", REPO_ROOT)
        x = _pg_exec_dollar
        day = "2031-01-02"

        # 1. learning.predictions: two writers replace the same (stock, date).
        lock = [
            (reco_c["RECOMMENDATION_LOCK_TIMEOUT_PG_SQL"], []),
            (reco_c["RECOMMENDATION_PREDICTIONS_ADVISORY_LOCK_PG_SQL"], ["learning", "predictions"]),
            (reco_c["RECOMMENDATION_PREDICTIONS_ROW_LOCK_PG_SQL"], [day]),
        ]

        def delete_predictions(cur: Any) -> None:
            x(cur, reco_f["build_delete_ensemble_predictions_pg_sql"](True), [9001, day])
            x(cur, reco_f["build_delete_non_ensemble_predictions_pg_sql"](True), [9001, day])

        def insert_prediction(cur: Any, tag: str) -> None:
            x(cur, reco_c["INSERT_PER_MODEL_PREDICTION_PG_SQL"],
              [9001, "ensemble", day, 14, 0.5, "{}", None, None, None, None, "hold", tag, None])

        self._assert_race_needs_lock(
            "learning.predictions", [("contender",)],
            setup=[], holder_lock=lock, holder_first=delete_predictions,
            holder_last=lambda cur, _s: insert_prediction(cur, "holder"), contender_lock=lock,
            contender=lambda cur: (delete_predictions(cur), insert_prediction(cur, "contender")),
            probe=("SELECT feature_version FROM learning.predictions WHERE stock_id = 9001 ORDER BY id", []),
            cleanup=[("DELETE FROM learning.predictions WHERE stock_id = 9001", [])],
        )

        # 2. core.daily_recommendations: re-rank writes ranks computed from an earlier read.
        lock = [
            (reco_c["RECOMMENDATION_LOCK_TIMEOUT_PG_SQL"], []),
            (reco_c["RECOMMENDATION_DAILY_RECS_ADVISORY_LOCK_PG_SQL"], [day]),
            (reco_c["RECOMMENDATION_DAILY_RECS_ROW_LOCK_PG_SQL"], [day]),
        ]
        rank_sql = reco_c["UPDATE_RECOMMENDATION_RANK_PG_SQL"]
        add_rec = (
            "INSERT INTO core.daily_recommendations (id, date, symbol, name, rank, score, reason) "
            "VALUES ($1, $2, $3, $3, $4, 1, 'race')"
        )
        self._assert_race_needs_lock(
            "core.daily_recommendations", [("RA", 2), ("RB", 1)],
            setup=[(add_rec, [990001, day, "RA", 1]), (add_rec, [990002, day, "RB", 2])],
            holder_lock=lock,
            holder_first=lambda cur: [r[0] for r in x(cur, reco_c["SELECT_RE_RANK_RECOMMENDATIONS_PG_SQL"], [day])[1]],
            holder_last=lambda cur, order: [x(cur, rank_sql, [i + 1, day, s]) for i, s in enumerate(order)],
            contender_lock=lock,
            contender=lambda cur: (x(cur, rank_sql, [2, day, "RA"]), x(cur, rank_sql, [1, day, "RB"])),
            probe=("SELECT symbol, rank FROM core.daily_recommendations WHERE date = $1 ORDER BY symbol", [day]),
            cleanup=[("DELETE FROM core.daily_recommendations WHERE date = $1", [day])],
        )

        # 3. ops.screener_funnel_items: delete-then-insert of one stage.
        stage = "layer2_timesfm_enrichment"
        lock = [
            (reco_c["RECOMMENDATION_LOCK_TIMEOUT_PG_SQL"], []),
            (reco_c["RECOMMENDATION_FUNNEL_ITEMS_ADVISORY_LOCK_PG_SQL"], ["run_race", stage]),
            (reco_c["RECOMMENDATION_FUNNEL_ITEMS_ROW_LOCK_PG_SQL"], ["run_race", day, stage]),
        ]

        def delete_items(cur: Any) -> None:
            x(cur, reco_c["DELETE_L2_TIMESFM_FUNNEL_ITEMS_PG_SQL"], ["run_race", day])

        def insert_item(cur: Any, tag: str) -> None:
            x(cur, reco_c["INSERT_L2_TIMESFM_FUNNEL_ITEM_PG_SQL"],
              ["run_race", day, "2330", None, stage, "observe", tag, None, None, 1, "{}"])

        self._assert_race_needs_lock(
            "ops.screener_funnel_items", [("contender",)],
            setup=[("INSERT INTO ops.screener_funnel_runs (run_id, date, status) VALUES ('run_race', $1, 'success')", [day])],
            holder_lock=lock, holder_first=delete_items, holder_last=lambda cur, _s: insert_item(cur, "holder"),
            contender_lock=lock, contender=lambda cur: (delete_items(cur), insert_item(cur, "contender")),
            probe=("SELECT reason_code FROM ops.screener_funnel_items WHERE run_id = 'run_race' ORDER BY id", []),
            cleanup=[
                ("DELETE FROM ops.screener_funnel_items WHERE run_id = 'run_race'", []),
                ("DELETE FROM ops.screener_funnel_runs WHERE run_id = 'run_race'", []),
            ],
        )

        # 4. paper.premarket_serving_predictions_v1: stale ids are computed from the rows read first.
        lock = [
            (reco_c["RECOMMENDATION_LOCK_TIMEOUT_PG_SQL"], []),
            (reco_c["RECOMMENDATION_SERVING_PREDICTIONS_ADVISORY_LOCK_PG_SQL"], []),
            (reco_c["RECOMMENDATION_SERVING_PREDICTIONS_DATE_ROW_LOCK_PG_SQL"], [day]),
        ]

        def existing_ids(cur: Any) -> list[int]:
            return [r[0] for r in x(cur, reco_c["SELECT_EXISTING_SERVING_PREDICTION_STOCK_IDS_PG_SQL"], [day])[1]]

        def replace_serving(cur: Any, existing: list[int], stock_id: int) -> None:
            stale = [i for i in existing if i != stock_id]
            if stale:
                x(cur, reco_f["build_delete_stale_serving_predictions_pg_sql"](len(stale)), [day, *stale])
            x(cur, reco_c["UPSERT_PREMARKET_SERVING_PREDICTION_PG_SQL"],
              [day, stock_id, f"run-{stock_id}", None, None, None, None, "{}", None])

        self._assert_race_needs_lock(
            "paper.premarket_serving_predictions_v1", [(9002,)],
            setup=[], holder_lock=lock, holder_first=existing_ids,
            holder_last=lambda cur, ids: replace_serving(cur, ids, 9001), contender_lock=lock,
            contender=lambda cur: replace_serving(cur, existing_ids(cur), 9002),
            probe=("SELECT stock_id FROM paper.premarket_serving_predictions_v1 WHERE prediction_date = $1 ORDER BY 1", [day]),
            cleanup=[("DELETE FROM paper.premarket_serving_predictions_v1 WHERE prediction_date = $1", [day])],
        )

        # 5. market.sector_flow_pit_generations_v1: the FOR SHARE guard keeps sector_flow still while it is hashed.
        #    The contender takes no lock: a sector_flow rewrite must wait for the guard alone.
        self.assertEqual(sfp_c["SECTOR_FLOW_PIT_TAXONOMY_LOCK_KEY"], "market:finlab_taxonomy_owner:repair")
        sector_race: dict[str, Any] = {
            "setup": [("INSERT INTO market.sector_flow (date, sector, classification, total_net) VALUES ($1, 'Race', 'industry', 1)", [day])],
            "holder_lock": [
                (sfp_c["SECTOR_FLOW_PIT_LOCK_TIMEOUT_PG_SQL"], []),
                (sfp_c["SECTOR_FLOW_PIT_TAXONOMY_ADVISORY_LOCK_PG_SQL"], [sfp_c["SECTOR_FLOW_PIT_TAXONOMY_LOCK_KEY"]]),
                (sfp_c["PUBLISH_SECTOR_GENERATION_GUARD_SECTOR_FLOW_FOR_SHARE_PG_SQL"], [day]),
            ],
            "holder_first": lambda cur: len(x(cur, sfp_c["PUBLISH_SECTOR_GENERATION_READ_FLOW_PG_SQL"], [day])[1]),
            "holder_last": lambda cur, n: x(cur, sfp_c["PUBLISH_SECTOR_GENERATION_INSERT_PG_SQL"],
                                            ["gen_race", day, f"{day} 18:00:00", "[]", "3" * 64, n]),
            "contender_lock": [],
            "contender": lambda cur: x(cur, "UPDATE market.sector_flow SET total_net = 2 WHERE date = $1", [day]),
            "probe": ("SELECT row_count FROM market.sector_flow_pit_generations_v1 WHERE generation_id = 'gen_race'", []),
            "cleanup": [
                ("DELETE FROM market.sector_flow WHERE date = $1", [day]),
                ("DELETE FROM market.sector_flow_pit_generations_v1 WHERE generation_id = 'gen_race'", []),
            ],
        }
        self.assertEqual(self._race(locked=True, **sector_race), (True, [(1,)]))
        self.assertFalse(self._race(locked=False, **sector_race)[0], "sector_flow: only the guard may block the rewrite")

        # 6. market.canonical_trading_restrictions: a new period list closes the rows of the previous list.
        source = "official.race_punish"
        lock = [
            (tr_c["TRADING_RESTRICTIONS_LOCK_TIMEOUT_PG_SQL"], []),
            (tr_c["TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL"], [source]),
            (tr_c["TRADING_RESTRICTIONS_ROW_LOCK_PG_SQL"], [source]),
        ]

        def close_period(cur: Any) -> None:
            x(cur, tr_c["RECONCILE_CLOSE_PERIOD_PG_SQL"], [day, source, None, None])

        def upsert_restriction(cur: Any, symbol: str) -> None:
            x(cur, tr_c["RECONCILE_UPSERT_CANONICAL_RESTRICTION_PG_SQL"],
              [symbol, "punished", None, day, None, source, day, None, None, "{}"])

        self._assert_race_needs_lock(
            "market.canonical_trading_restrictions", [("2317",)],
            setup=[], holder_lock=lock, holder_first=close_period,
            holder_last=lambda cur, _s: upsert_restriction(cur, "2330"), contender_lock=lock,
            contender=lambda cur: (close_period(cur), upsert_restriction(cur, "2317")),
            probe=("SELECT symbol FROM market.canonical_trading_restrictions WHERE source = $1 AND active = 1 ORDER BY 1", [source]),
            cleanup=[("DELETE FROM market.canonical_trading_restrictions WHERE source = $1", [source])],
        )

        # 7. market.market_regime_state_*: append-only, so both rows survive either way; the lock only orders the publications.
        lock = [
            (mrs_c["MARKET_REGIME_STATE_LOCK_TIMEOUT_PG_SQL"], []),
            (mrs_c["MARKET_REGIME_STATE_ADVISORY_LOCK_PG_SQL"], [day]),
        ]

        def append_revision(cur: Any, digit: str) -> None:
            x(cur, mrs_c["INSERT_MARKET_REGIME_STATE_REVISION_PG_SQL"], [day, digit * 64, "{}", f"{day} 16:00:00", f"{day} 16:00:00"])

        regime_race: dict[str, Any] = {
            "setup": [], "holder_lock": lock, "holder_first": lambda cur: append_revision(cur, "4"),
            "holder_last": lambda cur, _s: None, "contender_lock": lock, "contender": lambda cur: append_revision(cur, "5"),
            "probe": ("SELECT COUNT(*) FROM market.market_regime_state_revisions_v1 WHERE run_date = $1", [day]),
            "cleanup": [("DELETE FROM market.market_regime_state_revisions_v1 WHERE run_date = $1", [day])],
        }
        self.assertEqual(self._race(locked=True, **regime_race), (True, [(2,)]))
        self.assertEqual(self._race(locked=False, **regime_race), (False, [(2,)]))

        # 8. paper.paper_settlements: "latest sell order" must be this sell, not another sell of the same symbol.
        lock = [
            (pmd_c["PAPER_MARKET_DATA_LOCK_TIMEOUT_PG_SQL"], []),
            (pmd_c["PAPER_MARKET_DATA_HEAD_FOR_UPDATE_PG_SQL"], [1]),
        ]

        def sell_order(cur: Any) -> None:
            x(cur, "INSERT INTO paper.paper_orders (account_id, symbol, name, side, shares, price, total_cost) "
                   "VALUES (1, 'RACE', 'race', 'sell', 1, 1, 1)", [])

        def sell_settlement(cur: Any) -> None:
            order_id = x(cur, pmd_c["RECORD_SELL_SETTLEMENT_LAST_ORDER_FOR_SHARE_PG_SQL"], [1, "RACE"])[1][0][0]
            x(cur, pmd_c["RECORD_SELL_SETTLEMENT_INSERT_PG_SQL"], [1, order_id, "RACE", 1.0, day, day])

        self._assert_race_needs_lock(
            "paper.paper_settlements", [(2, 2)],
            setup=[("INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (1, NULL) ON CONFLICT (account_id) DO NOTHING", [])],
            holder_lock=lock, holder_first=sell_order, holder_last=lambda cur, _s: sell_settlement(cur),
            contender_lock=lock, contender=lambda cur: (sell_order(cur), sell_settlement(cur)),
            probe=("SELECT COUNT(*), COUNT(DISTINCT order_id) FROM paper.paper_settlements WHERE symbol = 'RACE'", []),
            cleanup=[
                ("DELETE FROM paper.paper_settlements WHERE symbol = 'RACE'", []),
                ("DELETE FROM paper.paper_orders WHERE symbol = 'RACE'", []),
            ],
        )

    def test_06b_shared_lock_text_matches_every_other_writer(self) -> None:
        """Files of other batches join these comparisons as soon as their PG constants are merged."""
        reco_c, _ = extract_py_pg_symbols("ml-controller/services/recommendation_service.py", REPO_ROOT)
        pmd_c = extract_ts_pg_constants("worker/src/lib/paperMarketData.ts", REPO_ROOT)

        def texts(rel_paths: Sequence[str], pattern: str) -> dict[str, set[str]]:
            found: dict[str, set[str]] = {}
            for rel in rel_paths:
                src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
                hits = {" ".join(h.split()) for h in re.findall(pattern, src)}
                if hits:
                    found[rel] = hits
            return found

        head = pmd_c["PAPER_MARKET_DATA_HEAD_FOR_UPDATE_PG_SQL"]
        paper_files = sorted(str(p.relative_to(REPO_ROOT)) for p in (REPO_ROOT / "worker/src/lib").glob("*.ts") if ".test." not in p.name)
        heads = texts([*paper_files, "worker/src/routes/paper.ts"], r"SELECT plan_id FROM paper\.l4_portfolio_head_v1 WHERE account_id = \S+ FOR UPDATE")
        self.assertIn("worker/src/lib/paperMarketData.ts", heads)
        self.assertEqual({t for hits in heads.values() for t in hits}, {head})
        self.assertNotIn("paper:account:", (REPO_ROOT / "worker/src/lib/paperMarketData.ts").read_text(encoding="utf-8-sig"))

        predictions = reco_c["RECOMMENDATION_PREDICTIONS_ADVISORY_LOCK_PG_SQL"]
        locks = texts(
            [
                "ml-controller/services/recommendation_service.py", "ml-controller/services/learning_write_outbox.py",
                "worker/src/lib/retentionExactRows.ts", "worker/src/lib/retentionPredictionColdStats.ts",
            ],
            r"SELECT pg_advisory_xact_lock\(hashtextextended\('retention_exact_delete:'[^\"`]*",
        )
        self.assertIn("ml-controller/services/recommendation_service.py", locks)
        self.assertEqual({t for hits in locks.values() for t in hits}, {predictions})

    # ------------------------------------------------------------------
    # Test 07: 100% Coverage Enforcement & SHA-256 Lockfile Verification
    # ------------------------------------------------------------------
    def test_07_complete_coverage_and_sha_lockfile_write_or_verify(self) -> None:
        self.assertEqual(
            self.executed_ids,
            COVERED_STATEMENT_IDS,
            f"Not all 186 catalog pairs were executed live! Missing={sorted(COVERED_STATEMENT_IDS - self.executed_ids)}",
        )
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"SHA lockfile mismatch after live parity pass: {errs}")


if __name__ == "__main__":
    unittest.main()
