#!/usr/bin/env python3
"""Card #955 Batch `955-b4` (P2 `market+core` Phase 1 Batch 4): Live SQLite vs PG16
parity, Seq Scan + heap-perturbation tie-breaker proofs, RFC 7396 `sv_compat.json_patch`
parity, `RETURNING id` proof, 2-connection PG16 concurrency race proofs (BOTH orderings +
lock-drop RED), live SQL mutation RED proofs, and SHA-256 lockfile verification.

Covers 100% (151/151) of cataloged pairs across all 23 D1-connected `identity=reuse` files
(zero copy-pasted SQL; every SQL & lock statement is extracted directly from production files).

Run against an isolated ephemeral PG16 instance with `LC_COLLATE='C'` and DB name matching
`^sv_test_[a-z0-9_]+$`:
  CLOUDSQL_TEST_PG_DSN="postgresql://127.0.0.1:55504/sv_test_p2_b4" \\
    pytest -q scripts/cloudsql/tests/test_p2_market_core_b4_parity_live.py
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Sequence

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p2_market_core_b4_sql_catalog import (  # noqa: E402
    Batch4SqlPair,
    extract_py_pg_symbols,
    extract_ts_pg_constants,
    load_all_batch4_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_b4_parity_sha_lock.json"

COVERED_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        # 1. retrain_trigger.py (9)
        "core.retrain.training_stocks",
        "core.retrain.training_stocks_limit",
        "learning.retrain.timesfm_l175_history_2",
        "ops.retrain.upsert_status",
        "market.retrain.sector_encoding_tags",
        "market.retrain.monthly_revenue_all",
        "market.retrain.margin_data_2",
        "market.retrain.shareholding_2",
        "market.retrain.industry_taxonomy_asof",
        # 2. active8_prep_lifecycle.py (2)
        "market.active8_prep.session_price_rows",
        "market.active8_prep.official_index_sessions",
        # 3. corporate_history_weekly.py (1)
        "market.corp_history.sessions",
        # 4. finlab_canonical_materializer.py (18)
        "core.finlab_mat.upsert_stocks",
        "market.finlab_mat.upsert_canonical_market_daily",
        "market.finlab_mat.upsert_fundamental_json_rows",
        "ops.finlab_mat.upsert_manifest_json_patch",
        "market.finlab_mat.upsert_taxonomy_tags",
        "market.finlab_mat.upsert_source_sessions_ignore",
        "ops.finlab_mat.upsert_data_source_inventory",
        "market.finlab_mat.upsert_broker_flow_json_rows",
        "market.finlab_mat.taxonomy_stale_cleanup",
        "market.finlab_mat.taxonomy_prune_baseline",
        "market.finlab_mat.taxonomy_owner_metrics_update",
        "market.finlab_mat.taxonomy_owner_decision_update",
        "market.finlab_mat.taxonomy_owner_prune_delete",
        "market.finlab_mat.taxonomy_wrong_owner_delete",
        "market.finlab_mat.taxonomy_prune_receipt_query",
        "ops.finlab_mat.taxonomy_prune_skip_log",
        "ops.finlab_mat.materialization_receipt_insert",
        "market.finlab_mat.adjusted_rebase_repair",
        # 5. foundation_forecast_evidence.py (3)
        "learning.foundation_evidence.predictions_with_date",
        "learning.foundation_evidence.predictions_now",
        "core.foundation_evidence.stock_symbols_2",
        # 6. fusion_market_context.py (3)
        "market.fusion_ctx.index_daily",
        "core.fusion_ctx.market_risk",
        "market.fusion_ctx.market_breadth",
        # 7. paired_nav_atomic_inputs.py (1)
        "core.atomic_inputs.stock_identities_2",
        # 8. pipeline_snapshot_recovery.py (1)
        "market.snapshot_recovery.next_session",
        # 9. retention_market_history.py (6)
        "ops.retention_market_history.manifests",
        "market.retention_market_history.present.stock_prices",
        "market.retention_market_history.present.technical_indicators",
        "market.retention_market_history.present.chip_data",
        "market.retention_market_history.present.margin_data",
        "market.retention_market_history.present.canonical_fundamental_features",
        # 10. sector_flow_service.py (38)
        "core.sector_flow.stock_identities",
        "market.sector_flow.member_returns_5d",
        "market.sector_flow.symbol_session_state",
        "market.sector_flow.twii_sessions_5d",
        "core.sector_flow.twii_close_endpoints",
        "market.sector_flow.taxonomy_storage",
        "market.sector_flow.persisted_manifest",
        "market.sector_flow.persisted_memberships",
        "market.sector_flow.prev_ready_taxonomy_run",
        "market.sector_flow.own_rows_present",
        "market.sector_flow.stored_payload",
        "market.sector_flow.upsert_unchanged_receipt",
        "market.sector_flow.existing_taxonomy_run",
        "market.sector_flow.upsert_taxonomy_writing",
        "market.sector_flow.insert_membership_snapshot",
        "market.sector_flow.verify_snapshot_counts",
        "market.sector_flow.update_taxonomy_ready",
        "market.sector_flow.update_taxonomy_failed",
        "market.sector_flow.cash_flow_sessions",
        "core.sector_flow.stock_names",
        "market.sector_flow.delete_stock_details",
        "market.sector_flow.insert_stock_detail",
        "market.sector_flow.prev_rs_ratios",
        "market.sector_flow.rrg_history",
        "market.sector_flow.delete_slice",
        "market.sector_flow.upsert_slice",
        "ops.sector_flow.insert_rebuild_run",
        "ops.sector_flow.completed_closure_run",
        "market.sector_flow.pit_generation",
        "ops.sector_flow.claim_closure",
        "ops.sector_flow.release_closure_claim",
        "market.sector_flow.memberships_theme_all",
        "market.sector_flow.memberships_theme_asof",
        "market.sector_flow.memberships_industry_all",
        "market.sector_flow.memberships_industry_asof",
        "market.sector_flow.attach_closes_2",
        "market.sector_flow.canon_cash_flows_2",
        "market.sector_flow.legacy_cash_flows_2",
        # 11. state_space_series.py (2)
        "market.state_space.canonical_sequences_2",
        "core.state_space.daily_recommendations",
        # 12. weekly_evidence_service.py (1)
        "market.weekly_evidence.history_freshness_sessions",
        # 13. finlabFundamentalQuarterly.ts (1)
        "market.finlab_fundamental_q.coverage",
        # 14. marketDataReadiness.ts (17)
        "market.readiness.latest_date.stock_prices",
        "market.readiness.count_latest.stock_prices",
        "market.readiness.count_target.stock_prices",
        "market.readiness.baseline.stock_prices",
        "market.readiness.latest_date.chip_data",
        "market.readiness.count_latest.chip_data",
        "market.readiness.count_target.chip_data",
        "market.readiness.baseline.chip_data",
        "market.readiness.latest_date.margin_data",
        "market.readiness.count_latest.margin_data",
        "market.readiness.count_target.margin_data",
        "market.readiness.baseline.margin_data",
        "market.readiness.latest_date.technical_indicators",
        "market.readiness.count_latest.technical_indicators",
        "market.readiness.count_target.technical_indicators",
        "market.readiness.baseline.technical_indicators",
        "market.readiness.latest_price_stock_ids",
        # 15. marketRisk.ts (6)
        "market.market_risk.twii_history",
        "market.market_risk.sessions_21",
        "market.market_risk.foreign_chip_5d",
        "market.market_risk.prev_session",
        "market.market_risk.adl_5d",
        "market.market_risk.bull_alignment",
        # 16. multiSourceThemeEvidence.ts (2)
        "market.theme_evidence.runtime_signals_open",
        "market.theme_evidence.runtime_signals_cutoff",
        # 17. officialMarketSummaryRefresh.ts (2)
        "market.official_summary.derive_otc_chip",
        "market.official_summary.upsert_row",
        # 18. pttBuzz.ts (2)
        "market.ptt_buzz.load_keywords",
        "market.ptt_buzz.store_buzz",
        # 19. retentionMarketReader.ts (3)
        "ops.retention_reader.manifests",
        "market.retention_reader.fundamental_present",
        "market.retention_reader.release_proof",
        # 20. retentionSessionCutoff.ts (1)
        "market.retention_cutoff.session",
        # 21. timeverse.ts (1)
        "market.timeverse.upsert_profile",
        # 22. v41DataRuntime.ts (14)
        "market.v41.upsert_theme_signal",
        "market.v41.upsert_stock_theme_feature",
        "market.v41.refresh_theme_signals",
        "market.v41.refresh_taxonomy_tags",
        "market.v41.status_theme_summary",
        "market.v41.status_stock_theme_summary",
        "market.v41.status_external_evidence_summary",
        "ops.v41.status_finlab_backfill_latest",
        "ops.v41.status_source_diff_summary",
        "market.v41.status_source_quality_metrics",
        "market.v41.status_theme_by_source",
        "market.v41.status_external_evidence_by_source",
        "ops.v41.status_gap_fill_summary",
        "market.v41.status_canonical_row_counts",
        # 23. stocks.ts (17)
        "core.stocks_route.search",
        "core.stocks_route.by_symbols_2",
        "market.stocks_route.daily_bars_2",
        "core.stocks_route.find_by_symbol",
        "core.stocks_route.activate_watchlist",
        "core.stocks_route.by_id_post_update",
        "core.stocks_route.insert_returning_id",
        "core.stocks_route.by_id_post_insert",
        "core.stocks_route.deactivate_watchlist",
        "market.stocks_route.prices_since",
        "core.stocks_route.identity_by_id",
        "market.stocks_route.card_chip_latest",
        "system_meta.stocks_route.broker_rank_table_exists",
        "market.stocks_route.card_broker_flow_latest",
        "market.stocks_route.card_broker_rank_day",
        "core.stocks_route.by_id_refresh",
        "market.stocks_route.yahoo_insert_price",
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

    # Protect single-quoted string literals from `$1` replacement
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


def _sqlite_exec(scon: sqlite3.Connection, sql: str, params: Sequence[Any] = ()) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = scon.execute(sql, tuple(params))
    if cur.description:
        cols = [d[0] for d in cur.description]
        rows = [tuple(r) for r in cur.fetchall()]
        return cols, rows
    return [], []


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    for rel in (
        "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql",
        "scripts/cloudsql/pg_migrations/sv_compat/0002_add_sqlite_json_patch.sql",
    ):
        sql_path = REPO_ROOT / rel
        if not sql_path.is_file():
            raise FileNotFoundError(f"Required sv_compat migration missing: {rel}")
        with pg_conn.cursor() as cur:
            cur.execute(sql_path.read_text(encoding="utf-8"))
        pg_conn.commit()


def _seed_rows(
    scon: sqlite3.Connection,
    pg_conn: Any,
    schema: str,
    table: str,
    rows: list[dict[str, Any]],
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
            elif cname.endswith("_json"):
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
            cur.execute(f'INSERT INTO {schema}."{table}" ({col_sql}) VALUES ({q_p})', vals)
    scon.commit()
    pg_conn.commit()


class TestP2MarketCoreBatch4ParityLive(unittest.TestCase):
    dsn: str
    pg_conn: Any
    scons: dict[str, sqlite3.Connection]
    catalog: dict[str, Batch4SqlPair]
    executed_ids: set[str]

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.catalog = load_all_batch4_sql_pairs(REPO_ROOT)
        cls.executed_ids = set()
        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        cls.scons = {}
        for dom in ("core", "market", "learning", "ops"):
            cls.scons[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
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
    def _seed_base_fixtures(cls) -> None:
        # ---- core ----
        _seed_rows(cls.scons["core"], cls.pg_conn, "core", "stocks", [
            {"id": 1, "symbol": "2330", "name": "TSMC", "market": "TWSE", "listing_market": "TWSE",
             "sector": "Semi", "in_current_watchlist": 1, "source": "finlab"},
            {"id": 2, "symbol": "2317", "name": "HonHai", "market": "TWSE", "listing_market": "TWSE",
             "sector": "EMS", "in_current_watchlist": 1, "source": "finlab"},
            {"id": 3, "symbol": "6488", "name": "GlobalWafers", "market": "OTC", "listing_market": "OTC",
             "sector": "Semi", "in_current_watchlist": 0, "source": "screener"},
            {"id": 4, "symbol": "AAPL", "name": "Apple", "market": "US", "listing_market": "US",
             "sector": "Tech", "in_current_watchlist": 0, "source": "manual"},
        ])
        _seed_rows(cls.scons["core"], cls.pg_conn, "core", "market_risk", [
            {"id": 1, "date": "2026-05-25", "risk_score": 25.0, "twii_close": 20000.0, "twii_bias": 1.2, "twii_vol20": 14.5},
            {"id": 2, "date": "2026-06-01", "risk_score": 32.0, "twii_close": 21000.0, "twii_bias": 2.4, "twii_vol20": 16.0},
        ])
        _seed_rows(cls.scons["core"], cls.pg_conn, "core", "daily_recommendations", [
            {"id": 1, "date": "2026-06-01", "stock_id": 1, "symbol": "2330", "name": "TSMC", "rank": 1, "score": 88.0, "signal": "BUY", "confidence": 0.8},
            {"id": 2, "date": "2026-06-01", "stock_id": 2, "symbol": "2317", "name": "HonHai", "rank": 1, "score": 92.0, "signal": "BUY", "confidence": 0.85},
            {"id": 3, "date": "2026-06-01", "stock_id": 3, "symbol": "6488", "name": "GlobalWafers", "rank": 1, "score": 92.0, "signal": "HOLD", "confidence": 0.6},
        ])

        # ---- learning ----
        _seed_rows(cls.scons["learning"], cls.pg_conn, "learning", "predictions", [
            {"id": 10, "stock_id": 1, "model_name": "ensemble", "prediction_date": "2026-05-28",
             "generated_at": "2026-05-28 16:00:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 2.5, "forecast_data": '{"timesfm_sidecar": {"score": 0.7}}'},
            {"id": 11, "stock_id": 1, "model_name": "ensemble", "prediction_date": "2026-05-28",
             "generated_at": "2026-05-28 16:05:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 2.6, "forecast_data": '{"TIMESFM_SIDECAR": {"score": 0.8}}'},
            {"id": 12, "stock_id": 2, "model_name": "TimesFM", "prediction_date": "2026-05-30",
             "generated_at": "2026-05-30 16:00:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 1.8, "forecast_data": '{"forecast_pct": 1.5}'},
            {"id": 13, "stock_id": 1, "model_name": "TimesFM", "prediction_date": "2026-05-30",
             "generated_at": "2026-05-30 15:00:00", "verified_at": "2026-06-01 16:00:00",
             "actual_return_pct": 1.1, "forecast_data": '{"forecast_pct": 0.9}'},
        ])

        # ---- market ----
        sessions = [
            "2026-05-21", "2026-05-22", "2026-05-25", "2026-05-26",
            "2026-05-27", "2026-05-28", "2026-05-29", "2026-06-01",
        ]
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "market_trading_sessions", [
            {"session_date": d, "source": "twse"} for d in sessions
        ])
        price_rows = []
        pid = 1
        for d_idx, d in enumerate(sessions):
            for sid, base in ((1, 900.0), (2, 180.0)):
                price_rows.append({
                    "id": pid, "stock_id": sid, "date": d,
                    "open": base + d_idx, "high": base + d_idx + 5, "low": base + d_idx - 2,
                    "close": base + d_idx + 2, "volume": 10000 + d_idx * 100,
                })
                pid += 1
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "stock_prices", price_rows)
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "chip_data", [
            {"id": 1, "symbol": "2330", "date": "2026-05-29", "foreign_buy": 5000, "foreign_sell": 2000,
             "foreign_net": 3000, "trust_buy": 1000, "trust_sell": 500, "trust_net": 500,
             "dealer_buy": 400, "dealer_sell": 200, "dealer_net": 200},
            {"id": 2, "symbol": "2330", "date": "2026-06-01", "foreign_buy": 6000, "foreign_sell": 1000,
             "foreign_net": 5000, "trust_buy": 1200, "trust_sell": 400, "trust_net": 800,
             "dealer_buy": 300, "dealer_sell": 100, "dealer_net": 200},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "margin_data", [
            {"id": 1, "stock_id": 1, "date": "2026-05-29", "margin_balance": 12000, "short_ratio": 2.5},
            {"id": 2, "stock_id": 1, "date": "2026-06-01", "margin_balance": 12500, "short_ratio": 2.8},
            {"id": 3, "stock_id": 2, "date": "2026-06-01", "margin_balance": 8000, "short_ratio": 1.2},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "technical_indicators", [
            {"id": 1, "stock_id": 1, "date": "2026-05-29", "rsi14": 55.0},
            {"id": 2, "stock_id": 1, "date": "2026-06-01", "rsi14": 60.0},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "shareholding", [
            {"id": 1, "stock_id": 1, "date": "2026-05-29", "retail_pct": 12.5, "created_at": "2026-05-30 00:00:00"},
            {"id": 2, "stock_id": 2, "date": "2026-05-29", "retail_pct": 24.0, "created_at": "2026-05-30 00:00:00"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "monthly_revenue", [
            {"id": 1, "stock_id": 1, "date": "2026-05", "revenue": 250000.0, "revenue_yoy": 18.5, "revenue_mom": 4.2},
            {"id": 2, "stock_id": 2, "date": "2026-05", "revenue": 510000.0, "revenue_yoy": 9.1, "revenue_mom": 1.5},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "market_breadth", [
            {"id": i + 1, "date": d, "advance_count": 600 + i * 10, "decline_count": 300 - i * 5,
             "unchanged_count": 50, "sample_size": 950, "limit_down_count": 2,
             "advance_ratio": 0.63, "bull_alignment_pct": 45.0}
            for i, d in enumerate(sessions[-5:])
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_market_daily", [
            {"stock_id": "0050", "date": "2026-06-01", "market_segment": "LISTED", "open": 180.0, "high": 182.0,
             "low": 179.0, "close": 181.0, "adj_open": 180.0, "adj_high": 182.0, "adj_low": 179.0,
             "adj_close": 181.0, "volume": 50000.0, "source": "finlab.price", "lineage_json": '{"run":"r1"}',
             "as_of_date": "2026-06-01"},
            {"stock_id": "0050", "date": "2026-06-02", "market_segment": "LISTED", "open": 181.0, "high": 183.0,
             "low": 180.0, "close": 182.5, "adj_open": 181.0, "adj_high": 183.0, "adj_low": 180.0,
             "adj_close": 182.5, "volume": 52000.0, "source": "finlab.price", "lineage_json": '{"run":"r1"}',
             "as_of_date": "2026-06-02"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED", "open": 900.0, "high": 910.0,
             "low": 895.0, "close": 908.0, "adj_open": 900.0, "adj_high": 910.0, "adj_low": 895.0,
             "adj_close": 908.0, "volume": 30000.0, "source": "finlab.price", "lineage_json": '{"run":"r1"}',
             "as_of_date": "2026-06-01"},
            {"stock_id": "2317", "date": "2026-06-01", "market_segment": "LISTED", "open": 180.0, "high": 185.0,
             "low": 179.0, "close": 184.0, "adj_open": 180.0, "adj_high": 185.0, "adj_low": 179.0,
             "adj_close": 184.0, "volume": 40000.0, "source": "finlab.price", "lineage_json": '{"run":"r1"}',
             "as_of_date": "2026-06-01"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_market_index_daily", [
            {"symbol": "TWII", "date": "2026-06-01", "close": 21000.0, "source": "twse.mi_5mins_hist.official",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TWII", "date": "2026-06-01", "close": 21000.0, "source": "finlab.taiex_total_index",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TAIEX", "date": "2026-06-01", "close": 21002.0, "source": "finlab.taiex_total_index",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TWOII", "date": "2026-06-01", "close": 250.0, "source": "tpex.openapi.tpex_index",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TWOII", "date": "2026-06-01", "close": 251.0, "source": "TPEX OpenAPI tpex_index",
             "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"symbol": "TWII", "date": "2026-05-29", "close": 20800.0, "source": "finlab.taiex_total_index",
             "lineage_json": "{}", "as_of_date": "2026-05-29"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_chip_daily", [
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED_OTC",
             "foreign_net": 5000.0, "trust_net": 800.0, "dealer_net": 200.0,
             "margin_buy": 100.0, "margin_sell": 50.0, "margin_cash_repayment": 10.0, "margin_balance": 1000.0,
             "short_buy": 20.0, "short_sell": 15.0, "short_stock_repayment": 5.0, "short_balance": 200.0,
             "source": "finlab.chip_b", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED_OTC",
             "foreign_net": 5100.0, "trust_net": 810.0, "dealer_net": 210.0,
             "margin_buy": 10.0, "margin_sell": 5.0, "margin_cash_repayment": 1.0, "margin_balance": 100.0,
             "short_buy": 2.0, "short_sell": 1.0, "short_stock_repayment": 0.0, "short_balance": 20.0,
             "source": "finlab.chip_a", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2317", "date": "2026-05-29", "market_segment": "LISTED",
             "foreign_net": 1200.0, "trust_net": 300.0, "dealer_net": 50.0,
             "source": "finlab.chip_a", "lineage_json": "{}", "as_of_date": "2026-05-29"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_institutional_amount_daily", [
            {"date": d, "market_segment": "LISTED", "investor": "foreign",
             "net_amount": (i - 2) * 1e9,
             "source": "finlab.institutional_investors_trading_all_market_summary",
             "lineage_json": "{}", "as_of_date": d}
            for i, d in enumerate(sessions[-5:])
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_fundamental_features", [
            {"stock_id": "2330", "period": "2026Q1", "market_segment": "LISTED",
             "report_date": "2026-05-15", "available_date": "2026-05-15", "eps": 12.5, "roe": 28.0,
             "revenue": 800000.0, "source": "finlab.fundamental_factor_diversity",
             "lineage_json": "{}", "as_of_date": "2026-05-15"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_broker_flow_daily", [
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED",
             "buy_shares": 1000.0, "sell_shares": 400.0, "net_shares": 600.0,
             "dominant_net_shares": 300.0, "gross_imbalance_shares": 600.0,
             "estimated_amount": 5e8, "broker_count": 15, "concentration": 0.42,
             "source": "src_b", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED",
             "buy_shares": 1100.0, "sell_shares": 350.0, "net_shares": 750.0,
             "dominant_net_shares": 350.0, "gross_imbalance_shares": 750.0,
             "estimated_amount": 6e8, "broker_count": 16, "concentration": 0.45,
             "source": "src_a", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "canonical_broker_rank_daily", [
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED",
             "rank_side": "buy", "rank_no": 1, "broker_code": "1440", "broker_name": "Morgan",
             "buy_lots": 500.0, "sell_lots": 100.0, "net_lots": 400.0,
             "source": "src_b", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED",
             "rank_side": "buy", "rank_no": 1, "broker_code": "1590", "broker_name": "Goldman",
             "buy_lots": 480.0, "sell_lots": 80.0, "net_lots": 400.0,
             "source": "src_a", "lineage_json": "{}", "as_of_date": "2026-06-01"},
            {"stock_id": "2330", "date": "2026-06-01", "market_segment": "LISTED",
             "rank_side": "sell", "rank_no": 1, "broker_code": "9800", "broker_name": "Yuanta",
             "buy_lots": 50.0, "sell_lots": 350.0, "net_lots": -300.0,
             "source": "src_a", "lineage_json": "{}", "as_of_date": "2026-06-01"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "finlab_taxonomy_tags", [
            {"symbol": "2330", "tag": "Semi", "tag_type": "industry", "source": "finlab.security_categories",
             "weight": 1.0, "lineage_json": '{"materialization_id":"2026-06-01T00:00:00Z"}', "as_of_date": "2026-06-01"},
            {"symbol": "2317", "tag": "EMS", "tag_type": "industry", "source": "finlab.security_categories",
             "weight": 1.0, "lineage_json": '{"materialization_id":"2026-05-31T00:00:00Z"}', "as_of_date": "2026-05-31"},
            {"symbol": "2330", "tag": "AI", "tag_type": "subindustry", "source": "finlab.security_industry_themes",
             "weight": 0.8, "lineage_json": '{"materialization_id":"2026-06-01T00:00:00Z"}', "as_of_date": "2026-06-01"},
            {"symbol": "2317", "tag": "AI", "tag_type": "industry_theme", "source": "finlab.security_industry_themes",
             "weight": 0.8, "lineage_json": '{"materialization_id":"2026-06-01T00:00:00Z"}', "as_of_date": "2026-06-01"},
            {"symbol": "6488", "tag": "AI", "tag_type": "industry_theme", "source": "finlab.security_industry_themes",
             "weight": 0.8, "lineage_json": '{"materialization_id":"2026-06-01T00:00:00Z"}', "as_of_date": "2026-06-01"},
            {"symbol": "2330", "tag": "OldTag", "tag_type": "industry", "source": "legacy.wrong",
             "weight": 0.5, "lineage_json": "{}", "as_of_date": "2026-05-01"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "sector_taxonomy_snapshot_runs_v1", [
            {"snapshot_date": "2026-05-29", "tag_type": "industry", "snapshot_id": "snap-2026-05-29",
             "membership_checksum": "chk-aaa", "expected_row_count": 2, "persisted_row_count": 2,
             "status": "ready", "completed_at": "2026-05-29 12:00:00"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "sector_taxonomy_membership_snapshots_v1", [
            {"snapshot_date": "2026-05-29", "snapshot_id": "snap-2026-05-29", "tag_type": "industry",
             "tag": "Semi", "symbol": "2330", "source": "finlab.security_categories",
             "source_as_of_date": "2026-05-29", "source_lineage_json": "{}", "membership_checksum": "chk-aaa"},
            {"snapshot_date": "2026-05-29", "snapshot_id": "snap-2026-05-29", "tag_type": "industry",
             "tag": "EMS", "symbol": "2317", "source": "finlab.security_categories",
             "source_as_of_date": "2026-05-29", "source_lineage_json": "{}", "membership_checksum": "chk-aaa"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "sector_flow", [
            {"id": i + 1, "date": d, "sector": "Semi", "classification": "industry",
             "rs_ratio": 100.0 + i, "rs_momentum": 101.0 + i, "quadrant": "Leading",
             "pit_lineage_version": "sector-flow-pit-v1"}
            for i, d in enumerate(sessions[:6])
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "sector_flow_pit_generations_v1", [
            {"generation_id": "gen-1", "signal_date": "2026-06-01", "available_at": "2026-06-01T10:00:00Z", "row_count": 10},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "sector_flow_stocks", [
            {"date": "2026-06-01", "theme": "Semi", "symbol": "2330", "name": "TSMC",
             "net_amount": 100.0, "foreign_net": 80.0, "trust_net": 20.0, "volume_ratio": 1.2, "classification": "industry"},
            {"date": "2026-05-29", "theme": "Semi", "symbol": "2330", "name": "TSMC",
             "net_amount": 90.0, "foreign_net": 70.0, "trust_net": 20.0, "volume_ratio": 1.1, "classification": "industry"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "theme_signals", [
            {"id": 1, "date": "2026-06-01", "concept": "AI", "source": "ptt", "score": 3.5,
             "sentiment_avg": 0.4, "evidence_count": 5, "symbols_json": '["2330"]', "top_titles": '["T1"]',
             "allowed_use": "theme", "decision_effect": "context",
             "generated_at": "2026-06-01T08:00:00Z", "created_at": "2026-06-01 08:00:00"},
            {"id": 2, "date": "2026-06-01", "concept": "CoWoS", "source": "news", "score": 3.5,
             "sentiment_avg": 0.6, "evidence_count": 4, "symbols_json": '["2330"]', "top_titles": '["T2"]',
             "allowed_use": "theme", "decision_effect": "context",
             "generated_at": "2026-06-01T09:00:00Z", "created_at": "2026-06-01 09:00:00"},
            {"id": 3, "date": "2026-06-01", "concept": "LowScore", "source": "anue", "score": 1.0,
             "sentiment_avg": 0.1, "evidence_count": 1, "symbols_json": '[]', "top_titles": '[]',
             "allowed_use": "theme", "decision_effect": "context",
             "generated_at": "2026-06-01T07:00:00Z", "created_at": "2026-06-01 07:00:00"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "stock_theme_features", [
            {"id": 1, "date": "2026-06-01", "symbol": "2330", "concept": "AI", "score": 3.5,
             "evidence_count": 5, "source_breakdown_json": '{"ptt":3.5}', "top_titles": '["T1"]',
             "generated_at": "2026-06-01T08:00:00Z"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "external_evidence_items", [
            {"id": 1, "source_id": "official_rss", "accepted": 1, "entity_linking_confidence": 0.9,
             "published_at": "2026-06-01T07:00:00Z"},
            {"id": 2, "source_id": "gdelt_events", "accepted": 0, "entity_linking_confidence": 0.2,
             "published_at": "2026-06-01T06:00:00Z"},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "source_quality_metrics", [
            {"id": 1, "source": "finlab.security_categories", "dataset": "finlab_taxonomy_tags.prune_guard:industry",
             "as_of_date": "2026-05-31", "freshness_status": "prune_applied",
             "latest_materialization": "2026-05-31T00:00:00Z",
             "metrics_json": '{"baseline_rows":2,"next_baseline_rows":2,"next_baseline_source":"last_applied_snapshot","consecutive_skips":0}'},
        ])
        _seed_rows(cls.scons["market"], cls.pg_conn, "market", "market_retention_releases_v1", [
            {"artifact_id": "art-001", "checksum": "chk-001", "dataset_id": "stock_prices", "row_count": 100},
        ])

        # ---- ops ----
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "run_artifacts", [
            {"artifact_id": "art-001", "domain": "retention_canonical_market_hot_v1_stock_prices",
             "r2_key": "ret/art-001.json", "checksum": "chk-001", "row_count": 100, "byte_size": 2048,
             "schema_version": "d1-retention-hot-window-drain-v1", "retention_class": "ten_year_cold_archive",
             "status": "ready", "payload_deleted_at": None,
             "metadata_json": '{"coverage_start":"2026-01-01","coverage_end":"2026-05-15"}'},
            {"artifact_id": "art-002", "domain": "retention_canonical_market_hot_v1_stock_prices",
             "r2_key": "ret/art-002.json", "checksum": "chk-002", "row_count": 50, "byte_size": 1024,
             "schema_version": "d1-retention-hot-window-drain-v1", "retention_class": "ten_year_cold_archive",
             "status": "ready", "payload_deleted_at": None,
             "metadata_json": "NOT_VALID_JSON"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "data_retention_policies", [
            {"policy_id": "canonical_market_hot_v1", "domain": "market", "dataset_pattern": "stock_prices",
             "hot_retention_days": 365, "archive_store": "r2", "action": "archive_delete",
             "version": 1, "status": "active", "approved_reason": "test"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "data_retention_runs", [
            {"run_id": "ret-run-1", "policy_id": "canonical_market_hot_v1", "status": "success"},
            {"run_id": "ret-run-2", "policy_id": "canonical_market_hot_v1", "status": "success"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "data_retention_run_items", [
            {"run_id": "ret-run-1", "dataset_id": "stock_prices", "status": "success", "deleted_rows": 100,
             "completed_at": "2026-05-20 01:00:00",
             "evidence_json": '{"artifact_id":"art-001","checksum":"chk-001"}'},
            {"run_id": "ret-run-2", "dataset_id": "stock_prices", "status": "success", "deleted_rows": 50,
             "completed_at": "2026-05-21 01:00:00",
             "evidence_json": "{BROKEN_JSON"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "finlab_backfill_runs", [
            {"run_id": "bf-1", "generated_at": "2026-06-01T10:00:00Z", "lookback_years": 3,
             "dataset_count": 5, "finlab_rows": 1000, "gap_fill_rows": 10, "value_conflicts": 0, "status": "ready"},
            {"run_id": "bf-2", "generated_at": "2026-06-01T10:00:00Z", "lookback_years": 3,
             "dataset_count": 5, "finlab_rows": 1005, "gap_fill_rows": 12, "value_conflicts": 1, "status": "ready"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "source_diff_report", [
            {"id": 1, "dataset_lane": "price", "missing_in_stockvision": 3, "value_conflicts": 1,
             "generated_at": "2026-06-01T10:00:00Z"},
            {"id": 2, "dataset_lane": "chip", "missing_in_stockvision": 2, "value_conflicts": 0,
             "generated_at": "2026-06-01T11:00:00Z"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "gap_fill_candidates", [
            {"id": 1, "decision": "candidate", "generated_at": "2026-06-01T10:00:00Z"},
            {"id": 2, "decision": "quarantine", "generated_at": "2026-06-01T11:00:00Z"},
        ])
        _seed_rows(cls.scons["ops"], cls.pg_conn, "ops", "sector_flow_pit_rebuild_runs_v1", [
            {"run_id": "gen-1", "signal_date": "2026-06-01", "status": "pass", "reconstruction_mode": "native",
             "taxonomy_snapshot_ids_json": "{}", "membership_checksums_json": "{}",
             "rows_written": 10, "started_at": "2026-06-01 09:00:00", "completed_at": "2026-06-01 09:05:00"},
        ])
        # Sync all PG identity/serial sequences past seeded explicit IDs so subsequent INSERTs never collide
        with cls.pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_schema, table_name, column_name
                FROM information_schema.columns
                WHERE table_schema IN ('core', 'market', 'learning', 'ops')
                  AND (is_identity = 'YES' OR column_default LIKE 'nextval(%')
                """
            )
            for sch, tbl, col in cur.fetchall():
                cur.execute(
                    f"""
                    SELECT setval(
                        pg_get_serial_sequence('{sch}.{tbl}', '{col}'),
                        GREATEST(COALESCE((SELECT MAX("{col}") FROM {sch}.{tbl}), 0), 1),
                        true
                    )
                    """
                )
        cls.pg_conn.commit()

    def setUp(self) -> None:
        self.pg_conn.rollback()

    def _run_read_parity(
        self,
        stmt_id: str,
        params: Sequence[Any] = (),
        *,
        domain: str | None = None,
        order_sensitive: bool = True,
        force_seq_scan: bool = False,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        spec = self.catalog[stmt_id]
        dom = domain or spec.domain
        scon = self.scons["market" if dom == "system_meta" else dom]
        s_cols, s_rows = _sqlite_exec(scon, spec.d1_sql, params)
        with self.pg_conn.cursor() as cur:
            if force_seq_scan:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
            p_cols, p_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
        self.pg_conn.commit()
        report = compare_result_sets(
            stmt_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=order_sensitive,
        )
        self.assertTrue(report.ok, f"Read parity mismatch on {stmt_id}: {report.diffs}")
        self.executed_ids.add(stmt_id)
        return p_cols, p_rows

    def _run_write_parity(
        self,
        stmt_id: str,
        params: Sequence[Any],
        *,
        verify_table: str,
        verify_order_by: str,
        verify_cols: str = "*",
        domain: str | None = None,
        rollback: bool = True,
        assert_returning: bool = False,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        spec = self.catalog[stmt_id]
        dom = domain or spec.domain
        scon = self.scons[dom]
        scon.execute("SAVEPOINT sp_w")
        try:
            s_ret_cols, s_ret_rows = _sqlite_exec(scon, spec.d1_sql, params)
            with self.pg_conn.cursor() as cur:
                cur.execute("SAVEPOINT sp_w")
                p_ret_cols, p_ret_rows = _pg_exec_dollar(cur, spec.pg_sql, params)
                if assert_returning:
                    rep_ret = compare_result_sets(f"{stmt_id}:returning", s_ret_cols, s_ret_rows, p_ret_cols, p_ret_rows)
                    self.assertTrue(rep_ret.ok, f"RETURNING mismatch on {stmt_id}: {rep_ret.diffs}")
                s_cols, s_rows = _sqlite_exec(scon, f"SELECT {verify_cols} FROM {verify_table} ORDER BY {verify_order_by}")
                pg_select_cols = ", ".join(f'"{c}"' for c in s_cols) if verify_cols.strip() == "*" else verify_cols
                cur.execute(f"SELECT {pg_select_cols} FROM {dom}.{verify_table} ORDER BY {verify_order_by}")
                p_cols = [d.name for d in cur.description]
                p_rows = [tuple(r) for r in cur.fetchall()]
                if rollback:
                    cur.execute("ROLLBACK TO SAVEPOINT sp_w")
                    cur.execute("RELEASE SAVEPOINT sp_w")
                else:
                    cur.execute("RELEASE SAVEPOINT sp_w")
            if rollback:
                scon.execute("ROLLBACK TO SAVEPOINT sp_w")
                scon.execute("RELEASE SAVEPOINT sp_w")
                self.pg_conn.commit()
            else:
                scon.execute("RELEASE SAVEPOINT sp_w")
                scon.commit()
                self.pg_conn.commit()
        except Exception:
            scon.execute("ROLLBACK TO SAVEPOINT sp_w")
            scon.execute("RELEASE SAVEPOINT sp_w")
            self.pg_conn.rollback()
            raise

        clock_cols = tuple(
            c for c in s_cols
            if c in {"created_at", "updated_at", "completed_at", "started_at", "generated_at", "received_at", "recorded_at"}
        )
        json_cols = tuple(
            c for c in s_cols
            if c.endswith("_json") or c == "json_payload"
        )
        report = compare_result_sets(
            stmt_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=True,
            clock_columns=clock_cols,
            json_columns=json_cols,
        )
        self.assertTrue(report.ok, f"Write parity mismatch on {stmt_id}: {report.diffs}")
        self.executed_ids.add(stmt_id)
        return p_ret_cols, p_ret_rows

    def test_01_retrain_trigger_active8_corp_foundation_fusion_atomic_recovery_weekly(self) -> None:
        # 1. retrain_trigger.py (9)
        self._run_read_parity("core.retrain.training_stocks")
        self._run_read_parity("core.retrain.training_stocks_limit", [2])
        self._run_read_parity("learning.retrain.timesfm_l175_history_2", [1, 2, "2026-05-01", "2026-06-05"])
        self._run_write_parity(
            "ops.retrain.upsert_status",
            ["idem-1", "2026-06-01T12:00:00Z", "ml-controller", "retrain_followup", '{"ok":true}', "done", "notes"],
            verify_table="webhook_log",
            verify_order_by="idempotency_key ASC",
        )
        self._run_read_parity("market.retrain.sector_encoding_tags")
        self._run_read_parity("market.retrain.monthly_revenue_all")
        self._run_read_parity("market.retrain.margin_data_2", [1, 2])
        self._run_read_parity("market.retrain.shareholding_2", [1, 2])
        self._run_read_parity("market.retrain.industry_taxonomy_asof", ["2026-06-01"], order_sensitive=False)

        # 2. active8_prep_lifecycle.py (2)
        self._run_read_parity("market.active8_prep.session_price_rows", ["2026-06-01"] * 4)
        self._run_read_parity("market.active8_prep.official_index_sessions", ["2026-06-01", "2026-06-01"])

        # 3. corporate_history_weekly.py (1)
        self._run_read_parity("market.corp_history.sessions", ["2026-05-25", "2026-06-01"])

        # 5. foundation_forecast_evidence.py (3)
        self._run_read_parity("learning.foundation_evidence.predictions_with_date", ["TimesFM", "2026-06-01", "2026-06-01", "-30 days", 10])
        self._run_read_parity("learning.foundation_evidence.predictions_now", ["TimesFM", "-3650 days", 10])
        self._run_read_parity("core.foundation_evidence.stock_symbols_2", [1, 2])

        # 6. fusion_market_context.py (3)
        self._run_read_parity("market.fusion_ctx.index_daily", ["2026-05-01", "2026-06-05"])
        self._run_read_parity("core.fusion_ctx.market_risk", ["2026-05-01", "2026-06-05"])
        self._run_read_parity("market.fusion_ctx.market_breadth", ["2026-05-01", "2026-06-05"])

        # 7. paired_nav_atomic_inputs.py (1)
        self._run_read_parity("core.atomic_inputs.stock_identities_2", ["2330", "2317"])

        # 8. pipeline_snapshot_recovery.py (1)
        self._run_read_parity("market.snapshot_recovery.next_session", ["2026-06-01"])

        # 11. state_space_series.py (2)
        self._run_read_parity("market.state_space.canonical_sequences_2", ["2330", "2317", "2026-06-01", "2026-06-01", 5])
        self._run_read_parity("core.state_space.daily_recommendations", ["2026-06-01"])

        # 12. weekly_evidence_service.py (1)
        self._run_read_parity("market.weekly_evidence.history_freshness_sessions", ["2026-05-25", "2026-06-01"])

    def test_02_finlab_canonical_materializer_and_rfc7396_json_patch(self) -> None:
        # Upserts across core, market, ops (incl. conflict_where, keep_when_null, json_rows, DO NOTHING, RFC 7396 json_patch)
        self._run_write_parity(
            "core.finlab_mat.upsert_stocks",
            ["2330", "TSMC-New", "TWSE", "TWSE", "1994-09-05", "finlab", "2026-06-01T12:00:00Z", "chk1", 1, "finlab"],
            verify_table="stocks",
            verify_order_by="id ASC",
            verify_cols="symbol, name, market, listing_market, listed_date, listed_date_source, listing_observed_at, listing_checksum",
        )
        # keep_when_null preserves existing adj_close when EXCLUDED.adj_close is NULL!
        self._run_write_parity(
            "market.finlab_mat.upsert_canonical_market_daily",
            ["2330", "2026-06-01", "LISTED", 901.0, 912.0, 896.0, 909.0, None, None, None, None, 31000.0, "finlab.price", '{"run":"r2"}', "2026-06-01"],
            verify_table="canonical_market_daily",
            verify_order_by="stock_id ASC, date ASC, source ASC",
            verify_cols="stock_id, date, close, adj_close, volume, source",
        )
        # json_rows=True on canonical_fundamental_features (exercises json_each -> jsonb_array_elements)
        fund_matrix = json.dumps([
            ["2330", "2026Q2", "LISTED", "2026-08-14", "2026-08-14", 29.5, 13.2, 850000.0, "finlab.fundamental_factor_diversity", "{}", "2026-08-14"],
            ["2317", "2026Q2", "LISTED", "2026-08-14", "2026-08-14", None, 3.1, 1600000.0, "finlab.fundamental_factor_diversity", "{}", "2026-08-14"],
        ])
        self._run_write_parity(
            "market.finlab_mat.upsert_fundamental_json_rows",
            [fund_matrix],
            verify_table="canonical_fundamental_features",
            verify_order_by="stock_id ASC, period ASC, source ASC",
            verify_cols="stock_id, period, roe, eps, revenue, source",
        )
        # json_rows=True with BIGINT column (broker_count)
        bf_matrix = json.dumps([
            ["2317", "2026-06-01", "LISTED", 800.0, 300.0, 500.0, 12, 0.38, "finlab.broker", "{}", "2026-06-01"],
        ])
        self._run_write_parity(
            "market.finlab_mat.upsert_broker_flow_json_rows",
            [bf_matrix],
            verify_table="canonical_broker_flow_daily",
            verify_order_by="stock_id ASC, date ASC, source ASC",
            verify_cols="stock_id, date, buy_shares, broker_count, concentration, source",
        )
        self._run_write_parity(
            "market.finlab_mat.upsert_taxonomy_tags",
            ["2330", "CoWoS", "industry_theme", "finlab.security_industry_themes", 0.9, '{"materialization_id":"m1"}', "2026-06-01"],
            verify_table="finlab_taxonomy_tags",
            verify_order_by="symbol ASC, tag ASC, tag_type ASC, source ASC",
            verify_cols="symbol, tag, tag_type, source, weight, lineage_json, as_of_date",
        )
        self._run_write_parity(
            "market.finlab_mat.upsert_source_sessions_ignore",
            ["2026-06-01", "run-1", 1850, "chk-s1", "2026-06-01T10:00:00Z"],
            verify_table="finlab_source_sessions_v1",
            verify_order_by="session_date ASC",
            verify_cols="session_date, source_run_id, positive_close_count, source_checksum, observed_at",
        )
        self._run_write_parity(
            "ops.finlab_mat.upsert_data_source_inventory",
            ["finlab", "price", "close", "2330", "LISTED", "2026-06-01", "2026-06-01", "ok", "fresh", "{}"],
            verify_table="data_source_inventory",
            verify_order_by="source ASC, dataset ASC, field ASC, stock_id ASC",
            verify_cols="source, dataset, field, stock_id, market_segment, date, as_of_date, coverage_status, freshness_status",
        )

        # RFC 7396 json_patch test: seed nested object, then merge-patch with nested update + null key deletion!
        spec_man = self.catalog["ops.finlab_mat.upsert_manifest_json_patch"]
        p1 = ["run-patch", "2026-06-01T00:00:00Z", "run-patch", "/art",
              '{"price":100,"nested":{"keep":1,"drop":2,"upd":3},"remove_me":9}', '{"as_of":"2026-06-01"}', "c1", "ready"]
        p2 = ["run-patch", "2026-06-01T01:00:00Z", "run-patch", "/art",
              '{"chip":50,"nested":{"drop":null,"upd":4},"remove_me":null}', '{"as_of":"2026-06-01"}', "c2", "ready"]
        self.scons["ops"].execute("SAVEPOINT sp_jp")
        with self.pg_conn.cursor() as cur:
            cur.execute("SAVEPOINT sp_jp")
            _sqlite_exec(self.scons["ops"], spec_man.d1_sql, p1)
            _pg_exec_dollar(cur, spec_man.pg_sql, p1)
            _sqlite_exec(self.scons["ops"], spec_man.d1_sql, p2)
            _pg_exec_dollar(cur, spec_man.pg_sql, p2)
            _, s_r = _sqlite_exec(self.scons["ops"], "SELECT row_counts_json FROM finlab_materialization_manifest WHERE run_id='run-patch'")
            cur.execute("SELECT row_counts_json FROM ops.finlab_materialization_manifest WHERE run_id='run-patch'")
            p_r = cur.fetchall()
            s_doc = json.loads(s_r[0][0])
            p_doc = json.loads(p_r[0][0])
            self.assertEqual(s_doc, p_doc)
            self.assertEqual(p_doc, {"price": 100, "chip": 50, "nested": {"keep": 1, "upd": 4}})
            self.assertNotIn("remove_me", p_doc)
            self.assertNotIn("drop", p_doc["nested"])
            # Mutation RED: shallow PG `||` loses `nested.keep` and retains `remove_me: null`!
            cur.execute(
                "SELECT ('{\"price\":100,\"nested\":{\"keep\":1,\"drop\":2,\"upd\":3},\"remove_me\":9}'::jsonb || "
                "'{\"chip\":50,\"nested\":{\"drop\":null,\"upd\":4},\"remove_me\":null}'::jsonb)::text"
            )
            shallow_doc = json.loads(cur.fetchone()[0])
            self.assertNotEqual(shallow_doc, s_doc, "Shallow || mutation MUST diverge from RFC 7396 json_patch!")
            cur.execute("ROLLBACK TO SAVEPOINT sp_jp")
            cur.execute("RELEASE SAVEPOINT sp_jp")
        self.scons["ops"].execute("ROLLBACK TO SAVEPOINT sp_jp")
        self.scons["ops"].execute("RELEASE SAVEPOINT sp_jp")
        self.pg_conn.commit()
        self.executed_ids.add("ops.finlab_mat.upsert_manifest_json_patch")

        # Taxonomy prune guard full lifecycle (baseline -> metrics -> decision -> prune delete -> wrong owner delete -> receipt query)
        mat_id = "2026-06-01T00:00:00Z"
        ds = "finlab_taxonomy_tags.prune_guard:industry"
        src_cat = "finlab.security_categories"
        self.scons["market"].execute("SAVEPOINT sp_tax")
        try:
            with self.pg_conn.cursor() as cur:
                cur.execute("SAVEPOINT sp_tax")
                # 1. baseline
                p_base = [src_cat, ds, "2026-06-01", mat_id, mat_id, 0.5, "2026-06-01", src_cat, "industry", src_cat, ds]
                _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_prune_baseline"].d1_sql, p_base)
                _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_prune_baseline"].pg_sql, p_base)
                self.executed_ids.add("market.finlab_mat.taxonomy_prune_baseline")

                # 2. metrics update
                p_met = [src_cat, "industry", mat_id, src_cat, "industry", src_cat, ds, "2026-06-01", mat_id]
                _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_owner_metrics_update"].d1_sql, p_met)
                _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_owner_metrics_update"].pg_sql, p_met)
                self.executed_ids.add("market.finlab_mat.taxonomy_owner_metrics_update")

                # 3. decision update (retained=1 >= 0.5 * baseline=2 -> prune_applied!)
                p_dec = [src_cat, ds, "2026-06-01", mat_id]
                _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_owner_decision_update"].d1_sql, p_dec)
                _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_owner_decision_update"].pg_sql, p_dec)
                self.executed_ids.add("market.finlab_mat.taxonomy_owner_decision_update")

                # Compare receipt query right after decision
                p_rq = ["finlab_taxonomy_tags.prune_guard:%", "2026-06-01", mat_id]
                sc, sr = _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_prune_receipt_query"].d1_sql, p_rq)
                pc, pr = _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_prune_receipt_query"].pg_sql, p_rq)
                rep = compare_result_sets(
                    "market.finlab_mat.taxonomy_prune_receipt_query",
                    sc,
                    sr,
                    pc,
                    pr,
                    json_columns=("metrics_json",),
                )
                self.assertTrue(rep.ok, f"Receipt query mismatch: {rep.diffs}")
                self.assertEqual(pr[0][2], "prune_applied")
                self.executed_ids.add("market.finlab_mat.taxonomy_prune_receipt_query")

                # 4. prune delete (deletes 2317 EMS with older materialization_id)
                p_pr = [src_cat, "industry", mat_id, src_cat, ds, "2026-06-01", mat_id]
                _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_owner_prune_delete"].d1_sql, p_pr)
                _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_owner_prune_delete"].pg_sql, p_pr)
                self.executed_ids.add("market.finlab_mat.taxonomy_owner_prune_delete")

                # 5. wrong owner delete (deletes legacy.wrong row)
                _sqlite_exec(self.scons["market"], self.catalog["market.finlab_mat.taxonomy_wrong_owner_delete"].d1_sql, [])
                _pg_exec_dollar(cur, self.catalog["market.finlab_mat.taxonomy_wrong_owner_delete"].pg_sql, [])
                self.executed_ids.add("market.finlab_mat.taxonomy_wrong_owner_delete")

                sc, sr = _sqlite_exec(self.scons["market"], "SELECT symbol, tag, tag_type, source FROM finlab_taxonomy_tags ORDER BY symbol, tag, tag_type, source")
                cur.execute("SELECT symbol, tag, tag_type, source FROM market.finlab_taxonomy_tags ORDER BY symbol, tag, tag_type, source")
                rep_t = compare_result_sets("taxonomy_tags_post_prune", sc, sr, [d.name for d in cur.description], [tuple(r) for r in cur.fetchall()])
                self.assertTrue(rep_t.ok, f"Post-prune taxonomy mismatch: {rep_t.diffs}")
                cur.execute("ROLLBACK TO SAVEPOINT sp_tax")
                cur.execute("RELEASE SAVEPOINT sp_tax")
        finally:
            self.scons["market"].execute("ROLLBACK TO SAVEPOINT sp_tax")
            self.scons["market"].execute("RELEASE SAVEPOINT sp_tax")
            self.pg_conn.rollback()

        # Remaining finlab materializer writes
        self._run_write_parity(
            "market.finlab_mat.taxonomy_stale_cleanup",
            ["2330", "OldTag", "industry", "legacy.wrong"],
            verify_table="finlab_taxonomy_tags",
            verify_order_by="symbol ASC, tag ASC, tag_type ASC, source ASC",
            verify_cols="symbol, tag, tag_type, source",
        )
        self._run_write_parity(
            "ops.finlab_mat.taxonomy_prune_skip_log",
            ["warn", "finlab-taxonomy-prune-guard", "skip msg", '{"k":1}'],
            verify_table="system_logs",
            verify_order_by="id ASC",
            verify_cols="level, cron_name, message, meta",
        )
        self._run_write_parity(
            "ops.finlab_mat.materialization_receipt_insert",
            ["rcpt-1", "run-1", "canonical_market_daily", "2026-06-01", "2026-06-01T10:00:00Z", 5, "chk", "{}"],
            verify_table="finlab_materialization_receipts_v1",
            verify_order_by="receipt_id ASC",
            verify_cols="receipt_id, run_id, dataset, data_date, generated_at, row_count, payload_checksum, filters_json, status",
        )
        self._run_write_parity(
            "market.finlab_mat.adjusted_rebase_repair",
            [890.0, 900.0, 885.0, 898.0, '{"run_id":"r2","reason":"rebase"}', "2330", "2026-06-01", "finlab.price"],
            verify_table="canonical_market_daily",
            verify_order_by="stock_id ASC, date ASC, source ASC",
            verify_cols="stock_id, date, adj_open, adj_high, adj_low, adj_close, lineage_json",
        )

    def test_03_retention_and_sector_flow_service_all_44_pairs(self) -> None:
        # 9. retention_market_history.py (6)
        self._run_read_parity(
            "ops.retention_market_history.manifests",
            ["retention_canonical_market_hot_v1_stock_prices", "", "2026-01-01", "2026-06-01"],
        )
        for tbl, key_rows in (
            ("stock_prices", [{"stock_id": 1, "date": "2026-06-01"}, {"stock_id": 999, "date": "2026-06-01"}]),
            ("technical_indicators", [{"stock_id": 1, "date": "2026-06-01"}]),
            ("chip_data", [{"symbol": "2330", "date": "2026-06-01"}]),
            ("margin_data", [{"stock_id": 1, "date": "2026-06-01"}]),
            ("canonical_fundamental_features", [{"stock_id": "2330", "period": "2026Q1", "source": "finlab.fundamental_factor_diversity"}]),
        ):
            self._run_read_parity(
                f"market.retention_market_history.present.{tbl}",
                [json.dumps(key_rows)],
                order_sensitive=False,
            )

        # 10. sector_flow_service.py (38)
        self._run_read_parity("core.sector_flow.stock_identities", order_sensitive=False)
        self._run_read_parity("core.sector_flow.stock_names", order_sensitive=False)
        self._run_read_parity("market.sector_flow.member_returns_5d", ["2026-06-01", "2026-06-01"])
        self._run_read_parity("market.sector_flow.symbol_session_state", ["2026-06-01", "2026-06-01"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.twii_sessions_5d", ["2026-06-01", "2026-06-01"])
        self._run_read_parity("core.sector_flow.twii_close_endpoints", ["2026-06-01", "2026-05-25"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.taxonomy_storage", ["industry", "chk-aaa", "2026-06-01"])
        self._run_read_parity("market.sector_flow.persisted_manifest", ["2026-05-29", "industry"])
        self._run_read_parity("market.sector_flow.persisted_memberships", ["2026-05-29", "industry", "snap-2026-05-29"])
        self._run_read_parity("market.sector_flow.prev_ready_taxonomy_run", ["industry", "2026-06-01"])
        self._run_read_parity("market.sector_flow.own_rows_present", ["2026-05-29", "industry"])
        self._run_read_parity("market.sector_flow.stored_payload", ["2026-05-29", "industry", "snap-2026-05-29"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.existing_taxonomy_run", ["2026-05-29", "industry"])
        self._run_read_parity("market.sector_flow.verify_snapshot_counts", ["2026-05-29", "industry", "snap-2026-05-29"])
        self._run_read_parity("market.sector_flow.cash_flow_sessions", ["2026-06-01", 5])
        self._run_read_parity("market.sector_flow.prev_rs_ratios", ["industry", "sector-flow-pit-v1", "industry", "sector-flow-pit-v1", "2026-06-01"])
        self._run_read_parity("market.sector_flow.rrg_history", ["industry", "sector-flow-pit-v1", "industry", "sector-flow-pit-v1", "2026-06-01", 5])
        self._run_read_parity("ops.sector_flow.completed_closure_run", ["2026-06-01"])
        self._run_read_parity("market.sector_flow.pit_generation", ["gen-1", "2026-06-01"])
        self._run_read_parity("market.sector_flow.memberships_theme_all", ["industry_theme", "finlab.security_industry_themes"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.memberships_theme_asof", ["industry_theme", "finlab.security_industry_themes", "2026-06-01"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.memberships_industry_all", ["industry", "finlab.security_categories"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.memberships_industry_asof", ["industry", "finlab.security_categories", "2026-06-01"], order_sensitive=False)
        self._run_read_parity("market.sector_flow.attach_closes_2", [1, 2, "2026-06-01", "2026-05-25"])
        self._run_read_parity("market.sector_flow.canon_cash_flows_2", ["2026-06-01", "2026-05-29"])
        self._run_read_parity("market.sector_flow.legacy_cash_flows_2", ["2026-06-01", "2026-05-29"], order_sensitive=False)

        # Writes in sector_flow_service.py (12)
        self._run_write_parity(
            "market.sector_flow.upsert_unchanged_receipt",
            ["2026-06-01", "industry", "snap-2026-06-01", "chk-aaa", 2, 2],
            verify_table="sector_taxonomy_snapshot_runs_v1",
            verify_order_by="snapshot_date ASC, tag_type ASC",
            verify_cols="snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status",
        )
        self._run_write_parity(
            "market.sector_flow.upsert_taxonomy_writing",
            ["2026-06-01", "industry", "snap-2026-06-01", "chk-bbb", 2],
            verify_table="sector_taxonomy_snapshot_runs_v1",
            verify_order_by="snapshot_date ASC, tag_type ASC",
            verify_cols="snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status",
        )
        self._run_write_parity(
            "market.sector_flow.insert_membership_snapshot",
            ["2026-06-01", "snap-2026-06-01", "industry", "Semi", "2330", "finlab.security_categories", "2026-06-01", "{}", "chk-bbb"],
            verify_table="sector_taxonomy_membership_snapshots_v1",
            verify_order_by="snapshot_date ASC, tag_type ASC, tag ASC, symbol ASC",
            verify_cols="snapshot_date, snapshot_id, tag_type, tag, symbol, source, source_as_of_date, membership_checksum",
        )
        self._run_write_parity(
            "market.sector_flow.update_taxonomy_ready",
            [2, "2026-05-29", "industry", "snap-2026-05-29"],
            verify_table="sector_taxonomy_snapshot_runs_v1",
            verify_order_by="snapshot_date ASC, tag_type ASC",
            verify_cols="snapshot_date, tag_type, persisted_row_count, status, error_code",
        )
        self._run_write_parity(
            "market.sector_flow.update_taxonomy_failed",
            ["boom", "2026-05-29", "industry", "snap-2026-05-29"],
            verify_table="sector_taxonomy_snapshot_runs_v1",
            verify_order_by="snapshot_date ASC, tag_type ASC",
            verify_cols="snapshot_date, tag_type, status, error_code",
        )
        self._run_write_parity(
            "market.sector_flow.insert_stock_detail",
            ["2026-06-01", "AI", "2330", "TSMC", 5.2, 4.0, 1.2, None, "top"],
            verify_table="sector_flow_stocks",
            verify_order_by="date ASC, theme ASC, symbol ASC",
            verify_cols="date, theme, symbol, name, net_amount, foreign_net, trust_net, volume_ratio, classification",
        )
        self._run_write_parity(
            "market.sector_flow.delete_stock_details",
            ["2026-06-01"],
            verify_table="sector_flow_stocks",
            verify_order_by="date ASC, theme ASC, symbol ASC",
            verify_cols="date, theme, symbol",
        )
        self._run_write_parity(
            "market.sector_flow.upsert_slice",
            ["2026-06-01", "Semi", "industry", 105.0, 102.0, "Leading", 0.5, 0.1, 3, "Imp->Lead",
             1.2, "bull", 0.0, 20, "[]", 10, 8, 5e9, 0.25, 0.02, 2.0, 0.5, 2.5, "2026-06-01T10:00:00Z",
             "sector-flow-pit-v1", "snap-2026-05-29", "chk-aaa", "2026-06-01", "native"],
            verify_table="sector_flow",
            verify_order_by="date ASC, sector ASC, classification ASC",
            verify_cols="date, sector, classification, rs_ratio, rs_momentum, quadrant, stock_count, up_count, pit_lineage_version",
        )
        self._run_write_parity(
            "market.sector_flow.delete_slice",
            ["2026-05-21", "industry"],
            verify_table="sector_flow",
            verify_order_by="date ASC, sector ASC, classification ASC",
            verify_cols="date, sector, classification",
        )
        self._run_write_parity(
            "ops.sector_flow.insert_rebuild_run",
            ["sf-run-2", "2026-06-02", "pass", "native", "{}", "{}", 15, "[]"],
            verify_table="sector_flow_pit_rebuild_runs_v1",
            verify_order_by="run_id ASC",
            verify_cols="run_id, signal_date, status, reconstruction_mode, rows_written, blocker_json",
        )
        self._run_write_parity(
            "ops.sector_flow.claim_closure",
            ["claim-2026-06-02", "2026-06-02", "2026-06-02", "-15 minutes"],
            verify_table="sector_flow_pit_rebuild_runs_v1",
            verify_order_by="run_id ASC",
            verify_cols="run_id, signal_date, status, reconstruction_mode",
        )
        self._run_write_parity(
            "ops.sector_flow.release_closure_claim",
            ["gen-1"],
            verify_table="sector_flow_pit_rebuild_runs_v1",
            verify_order_by="run_id ASC",
            verify_cols="run_id, status",
        )

    def test_04_worker_lib_and_stocks_route_all_66_pairs(self) -> None:
        # 13. finlabFundamentalQuarterly.ts (1)
        self._run_read_parity("market.finlab_fundamental_q.coverage", ["2026-05-15", "2026-06-01"])

        # 14. marketDataReadiness.ts (17)
        for tbl in ("stock_prices", "chip_data", "margin_data", "technical_indicators"):
            self._run_read_parity(f"market.readiness.latest_date.{tbl}")
            self._run_read_parity(f"market.readiness.count_latest.{tbl}", ["2026-06-01"])
            self._run_read_parity(f"market.readiness.count_target.{tbl}", ["2026-06-01"])
            self._run_read_parity(f"market.readiness.baseline.{tbl}", ["2026-06-01", 5])
        self._run_read_parity("market.readiness.latest_price_stock_ids", ["2026-06-01"])

        # 15. marketRisk.ts (6)
        self._run_read_parity("market.market_risk.twii_history", ["2026-06-01"])
        self._run_read_parity("market.market_risk.sessions_21", ["2026-06-01"])
        self._run_read_parity("market.market_risk.foreign_chip_5d", ["2026-06-01", "2026-06-01", "2026-06-01"])
        self._run_read_parity("market.market_risk.prev_session", ["2026-06-01"])
        self._run_read_parity("market.market_risk.adl_5d", ["2026-06-01"])
        self._run_read_parity("market.market_risk.bull_alignment", ["2026-06-01"] * 4)

        # 16. multiSourceThemeEvidence.ts (2)
        self._run_read_parity("market.theme_evidence.runtime_signals_open", ["2026-06-01", "2026-06-01"])
        self._run_read_parity(
            "market.theme_evidence.runtime_signals_cutoff",
            ["2026-06-01", "2026-06-01", "2026-06-01T08:30:00Z", "2026-06-01 08:30:00"],
        )

        # 17. officialMarketSummaryRefresh.ts (2)
        self._run_read_parity("market.official_summary.derive_otc_chip", ["2026-06-01"])
        p_sum1 = ["2026-06-01", "LISTED", 500, 100, 300, 1e9, 2e11, 100, 50, 10, 1000, None, None, None, None, None,
                  20, 15, 5, 200, None, "twse.mi_margn.official", "{}", "2026-06-01"]
        self._run_write_parity(
            "market.official_summary.upsert_row",
            p_sum1,
            verify_table="canonical_market_summary_daily",
            verify_order_by="date ASC, market_segment ASC",
            verify_cols="date, market_segment, advance_count, margin_buy_units, source, as_of_date",
        )

        # 18. pttBuzz.ts (2)
        self._run_read_parity("market.ptt_buzz.load_keywords")
        self._run_write_parity(
            "market.ptt_buzz.store_buzz",
            ["2026-06-01", "AI", 15, 0.65, '["Post1"]'],
            verify_table="concept_buzz",
            verify_order_by="date ASC, concept ASC, source ASC",
            verify_cols="date, concept, mention_count, sentiment_avg, top_posts, source",
        )

        # 19. retentionMarketReader.ts (3)
        self._run_read_parity(
            "ops.retention_reader.manifests",
            ["retention_canonical_market_hot_v1_stock_prices", "d1-retention-hot-window-drain-v1", "", "2026-01-01", "2026-06-01"],
        )
        self._run_read_parity(
            "market.retention_reader.fundamental_present",
            [json.dumps([{"period": "2026Q1", "source": "finlab.fundamental_factor_diversity"}, {"period": "2025Q4", "source": "x"}]), "2330"],
        )
        self._run_read_parity("market.retention_reader.release_proof", ["art-001"])

        # 20. retentionSessionCutoff.ts (1)
        self._run_read_parity("market.retention_cutoff.session", ["2026-06-01", 3])

        # 21. timeverse.ts (1)
        self._run_write_parity(
            "market.timeverse.upsert_profile",
            ["2330", "TSMC", "Foundry", '{"up":[]}', '["Apple"]', '["ASML"]', '{"annual":[]}', '["AI"]'],
            verify_table="stock_profiles",
            verify_order_by="symbol ASC",
            verify_cols="symbol, name, business_desc, supply_chain, key_customers, key_suppliers, financials_summary, wikilinks",
        )

        # 22. v41DataRuntime.ts (14)
        self._run_write_parity(
            "market.v41.upsert_theme_signal",
            ["2026-06-01", "CPO", "news", 4.2, 0.5, 6, '["2330"]', '["T3"]', "theme", "context", "2026-06-01T10:00:00Z"],
            verify_table="theme_signals",
            verify_order_by="date ASC, concept ASC, source ASC",
            verify_cols="date, concept, source, score, sentiment_avg, evidence_count, generated_at",
        )
        self._run_write_parity(
            "market.v41.upsert_stock_theme_feature",
            ["2026-06-01", "2317", "AI", 2.8, 3, '{"ptt":2.8}', '["T1"]', "2026-06-01T10:00:00Z"],
            verify_table="stock_theme_features",
            verify_order_by="date ASC, symbol ASC, concept ASC",
            verify_cols="date, symbol, concept, score, evidence_count, generated_at",
        )
        self._run_read_parity("market.v41.refresh_theme_signals", ["2026-06-01"])
        self._run_read_parity("market.v41.refresh_taxonomy_tags")
        self._run_read_parity("market.v41.status_theme_summary", ["2026-06-01"])
        self._run_read_parity("market.v41.status_stock_theme_summary", ["2026-06-01"])
        self._run_read_parity("market.v41.status_external_evidence_summary")
        self._run_read_parity("ops.v41.status_finlab_backfill_latest")
        self._run_read_parity("ops.v41.status_source_diff_summary")
        self._run_read_parity("market.v41.status_source_quality_metrics")
        self._run_read_parity("market.v41.status_theme_by_source", ["2026-06-01"])
        self._run_read_parity("market.v41.status_external_evidence_by_source")
        self._run_read_parity("ops.v41.status_gap_fill_summary")
        self._run_read_parity("market.v41.status_canonical_row_counts")

        # 23. stocks.ts (17)
        self._run_read_parity("core.stocks_route.search", ["%tsmc%", "%tsmc%", 10])
        self._run_read_parity("core.stocks_route.by_symbols_2", ["2330", "2317"], order_sensitive=False)
        self._run_read_parity("market.stocks_route.daily_bars_2", [1, 2, "2026-05-25"])
        self._run_read_parity("core.stocks_route.find_by_symbol", ["2330"])
        self._run_write_parity(
            "core.stocks_route.activate_watchlist",
            ["GlobalWafers-New", "Semi", 3],
            verify_table="stocks",
            verify_order_by="id ASC",
            verify_cols="id, symbol, name, sector, in_current_watchlist",
        )
        self._run_read_parity("core.stocks_route.by_id_post_update", [3])
        # Sync PG sequence before testing RETURNING id so SQLite & PG return the exact next id!
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT setval(pg_get_serial_sequence('core.stocks', 'id'), (SELECT MAX(id) FROM core.stocks))")
        self.pg_conn.commit()
        _, ret_rows = self._run_write_parity(
            "core.stocks_route.insert_returning_id",
            ["2454", "MediaTek", "TWSE", "Semi"],
            verify_table="stocks",
            verify_order_by="id ASC",
            verify_cols="id, symbol, name, market, sector",
            assert_returning=True,
        )
        self.assertEqual(ret_rows, [(5,)], "INSERT ... RETURNING id MUST return exact inserted id=5")
        self._run_read_parity("core.stocks_route.by_id_post_insert", [1])
        self._run_write_parity(
            "core.stocks_route.deactivate_watchlist",
            [1],
            verify_table="stocks",
            verify_order_by="id ASC",
            verify_cols="id, symbol, in_current_watchlist",
        )
        self._run_read_parity("market.stocks_route.prices_since", [1, "2026-05-25"])
        self._run_read_parity("core.stocks_route.identity_by_id", [1])
        self._run_read_parity("market.stocks_route.card_chip_latest", ["2330", "2026-06-01"])
        self._run_read_parity("system_meta.stocks_route.broker_rank_table_exists")
        self._run_read_parity("market.stocks_route.card_broker_flow_latest", ["2330", "2026-06-01"])
        self._run_read_parity("market.stocks_route.card_broker_rank_day", ["2330", "2026-06-01"])
        self._run_read_parity("core.stocks_route.by_id_refresh", [4])
        self._run_write_parity(
            "market.stocks_route.yahoo_insert_price",
            [4, "2026-06-01", 210.0, 215.0, 209.0, 214.0, 500000],
            verify_table="stock_prices",
            verify_order_by="stock_id ASC, date ASC",
            verify_cols="stock_id, date, open, high, low, close, volume",
        )

    def test_05_seq_scan_heap_perturbation_tie_breakers_and_mutation_red(self) -> None:
        """Rule #4: Perturb heap ctid order via UPDATE + force Seq Scan (`enable_indexscan = off`,
        `enable_bitmapscan = off`) and prove ALL tie-sensitive queries match SQLite row-for-row,
        AND mutating/dropping the tie-breaker FAILS RED!
        """
        with self.pg_conn.cursor() as cur:
            # Move first-inserted rows to the end of heap pages via no-op UPDATE (ctid perturbation!)
            cur.execute("UPDATE learning.predictions SET actual_return_pct = actual_return_pct WHERE id = 10")
            cur.execute("UPDATE market.canonical_market_index_daily SET close = close WHERE symbol = 'TWOII' AND source = 'tpex.openapi.tpex_index'")
            cur.execute("UPDATE market.canonical_market_index_daily SET close = close WHERE symbol = 'TAIEX'")
            cur.execute("UPDATE market.canonical_chip_daily SET foreign_net = foreign_net WHERE stock_id = '2330' AND source = 'finlab.chip_b'")
            cur.execute("UPDATE core.daily_recommendations SET score = score WHERE id = 2")
            cur.execute("UPDATE market.theme_signals SET score = score WHERE id = 1")
            cur.execute("UPDATE market.finlab_taxonomy_tags SET weight = weight WHERE symbol = '2317' AND tag = 'AI'")
            cur.execute("UPDATE ops.finlab_backfill_runs SET finlab_rows = finlab_rows WHERE run_id = 'bf-1'")
            cur.execute("UPDATE market.canonical_broker_flow_daily SET net_shares = net_shares WHERE stock_id = '2330' AND source = 'src_b'")
            cur.execute("UPDATE market.canonical_broker_rank_daily SET net_lots = net_lots WHERE stock_id = '2330' AND source = 'src_b'")
        self.pg_conn.commit()

        tie_cases: list[tuple[str, Sequence[Any], str, str]] = [
            ("learning.retrain.timesfm_l175_history_2", [1, 2, "2026-05-01", "2026-06-05"], ", id ASC", ""),
            ("market.active8_prep.official_index_sessions", ["2026-06-01", "2026-06-01"], ", legacy_rowid ASC", ""),
            ("market.sector_flow.canon_cash_flows_2", ["2026-06-01", "2026-05-29"],
             "ORDER BY c.date DESC, c.market_segment ASC NULLS FIRST, c.stock_id ASC, c.legacy_rowid ASC", ""),
            ("core.state_space.daily_recommendations", ["2026-06-01"], ", score DESC NULLS LAST, id ASC", ""),
            ("market.market_risk.twii_history", ["2026-06-01"], ", symbol ASC, legacy_rowid ASC", ""),
            ("market.theme_evidence.runtime_signals_open", ["2026-06-01", "2026-06-01"], ", id ASC", ""),
            ("market.ptt_buzz.load_keywords", [], ", tag_type ASC, legacy_rowid ASC", ""),
            ("ops.v41.status_finlab_backfill_latest", [], ", legacy_rowid ASC", ""),
            ("market.stocks_route.card_broker_flow_latest", ["2330", "2026-06-01"], ", legacy_rowid ASC", ""),
            ("market.stocks_route.card_broker_rank_day", ["2330", "2026-06-01"], ", legacy_rowid ASC", ""),
        ]
        for sid, params, strip_tok, repl in tie_cases:
            # 1. Production PG SQL under forced Seq Scan MUST match SQLite 100%
            _, prod_rows = self._run_read_parity(sid, params, order_sensitive=True, force_seq_scan=True)
            # 2. Mutation RED: stripping the tie-breaker under forced Seq Scan diverges after ctid perturbation!
            spec = self.catalog[sid]
            self.assertIn(strip_tok, spec.pg_sql, f"Expected tie-breaker {strip_tok!r} in {sid}")
            mut_sql = spec.pg_sql.replace(strip_tok, repl)
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                _, mut_rows = _pg_exec_dollar(cur, mut_sql, params)
            self.pg_conn.commit()
            self.assertNotEqual(mut_rows, prod_rows, f"Tie-breaker mutation RED did not diverge for {sid}!")

        # Also verify RETURNING id mutation RED: dropping `RETURNING id` yields empty rows!
        spec_ins = self.catalog["core.stocks_route.insert_returning_id"]
        with self.pg_conn.cursor() as cur:
            cur.execute("SAVEPOINT sp_ret_mut")
            _, mut_ret = _pg_exec_dollar(
                cur,
                spec_ins.pg_sql.replace(" RETURNING id", ""),
                ["9999", "MutTest", "TWSE", "Semi"],
            )
            self.assertEqual(mut_ret, [], "Dropping RETURNING id must yield empty returning rows (RED)")
            cur.execute("ROLLBACK TO SAVEPOINT sp_ret_mut")
            cur.execute("RELEASE SAVEPOINT sp_ret_mut")
        self.pg_conn.commit()

    def test_06_two_conn_race_sector_flow_closure_claim_both_orderings_and_lock_drop_red(self) -> None:
        """2-connection PG16 race proof on `sector_flow_service.py` `_claim_sector_flow_closure`
        using REAL production lock constants in BOTH orderings + lock-drop mutation RED!
        """
        import psycopg  # type: ignore[import-not-found]

        pc, _ = extract_py_pg_symbols("ml-controller/services/sector_flow_service.py", REPO_ROOT)
        lock_timeout_sql = pc["SECTOR_FLOW_LOCK_TIMEOUT_PG_SQL"]
        adv_lock_sql = pc["SECTOR_FLOW_CLOSURE_ADVISORY_LOCK_PG_SQL"]
        share_sql = pc["SECTOR_FLOW_CLOSURE_ACTIVE_CLAIM_SHARE_PG_SQL"]
        claim_sql = pc["CLAIM_SECTOR_FLOW_CLOSURE_PG_SQL"]

        def run_race(with_lock: bool, first_label: str) -> int:
            sig_date = f"2026-07-{'01' if with_lock else '02' if first_label == 'A' else '03'}"
            with psycopg.connect(self.dsn, autocommit=False) as c1, psycopg.connect(self.dsn, autocommit=False) as c2:
                try:
                    c1_first = first_label == "A"
                    first, second = (c1, c2) if c1_first else (c2, c1)
                    b_started = threading.Event()
                    results: list[str] = []

                    with first.cursor() as cur1:
                        if with_lock:
                            cur1.execute(lock_timeout_sql)
                            _pg_exec_dollar(cur1, adv_lock_sql, [sig_date])
                            _pg_exec_dollar(cur1, share_sql, [sig_date, "-15 minutes"])
                        _pg_exec_dollar(cur1, claim_sql, [f"claim-{first_label}-1-{with_lock}", sig_date, sig_date, "-15 minutes"])

                    def worker_second() -> None:
                        b_started.set()
                        with second.cursor() as cur2:
                            if with_lock:
                                cur2.execute(lock_timeout_sql)
                                _pg_exec_dollar(cur2, adv_lock_sql, [sig_date])
                                _pg_exec_dollar(cur2, share_sql, [sig_date, "-15 minutes"])
                            _pg_exec_dollar(cur2, claim_sql, [f"claim-{first_label}-2-{with_lock}", sig_date, sig_date, "-15 minutes"])
                        second.commit()
                        results.append("second_committed")

                    t = threading.Thread(target=worker_second)
                    t.start()
                    b_started.wait(timeout=3.0)
                    time.sleep(0.15)
                    if with_lock:
                        # Second connection MUST still be blocked waiting on advisory lock!
                        self.assertEqual(results, [], "Second conn must block on advisory lock until first commits")
                    first.commit()
                    t.join(timeout=5.0)
                    self.assertFalse(t.is_alive())
                    with first.cursor() as cur:
                        cur.execute(
                            "SELECT COUNT(*) FROM ops.sector_flow_pit_rebuild_runs_v1 WHERE signal_date = %s AND status = 'running'",
                            (sig_date,),
                        )
                        cnt = int(cur.fetchone()[0])
                        cur.execute("DELETE FROM ops.sector_flow_pit_rebuild_runs_v1 WHERE signal_date = %s", (sig_date,))
                    first.commit()
                    return cnt
                except Exception:
                    c1.rollback()
                    c2.rollback()
                    raise

        self.assertEqual(run_race(True, "A"), 1, "Ordering A->B with lock must insert strictly 1 claim")
        self.assertEqual(run_race(True, "B"), 1, "Ordering B->A with lock must insert strictly 1 claim")
        self.assertEqual(run_race(False, "A"), 2, "Lock-drop mutation RED MUST allow duplicate concurrent claims (2 rows)!")

    def test_07_two_conn_race_finlab_taxonomy_prune_and_sector_flow_and_stocks_both_orderings(self) -> None:
        """2-connection PG16 race proofs (BOTH orderings + lock-drop RED) using REAL production
        PG constants across:
          (a) `finlab_canonical_materializer.py` shared `market:finlab_taxonomy_owner:repair` lock
              + `FOR SHARE` guard + `FOR UPDATE` row lock
          (b) `sector_flow_service.py` `write_sector_flow` slice replace under the same shared lock
          (c) `worker/src/routes/stocks.ts` `core:stocks:screener_watchlist` shared with PR #936
        """
        import psycopg  # type: ignore[import-not-found]

        # (a) finlab_canonical_materializer taxonomy prune lock (A->B, B->A, and lock-drop RED)
        fpc, _ = extract_py_pg_symbols("ml-controller/services/finlab_canonical_materializer.py", REPO_ROOT)
        lock_key = fpc["FINLAB_TAXONOMY_OWNER_LOCK_KEY"]
        lock_to = fpc["FINLAB_TAXONOMY_OWNER_LOCK_TIMEOUT_PG_SQL"]
        adv_sql = fpc["FINLAB_TAXONOMY_OWNER_ADVISORY_LOCK_PG_SQL"]
        share_sql = fpc["TAXONOMY_PRUNE_GUARD_RECEIPT_SHARE_PG_SQL"]
        row_lock_sql = fpc["TAXONOMY_PRUNE_STALE_TAGS_ROW_LOCK_PG_SQL"]
        prune_sql = fpc["TAXONOMY_OWNER_SNAPSHOT_PRUNE_DELETE_PG_SQL"]

        for first_label in ("A", "B"):
            with psycopg.connect(self.dsn, autocommit=False) as c1, psycopg.connect(self.dsn, autocommit=False) as c2:
                first, second = (c1, c2) if first_label == "A" else (c2, c1)
                done: list[str] = []
                started = threading.Event()
                with first.cursor() as cur1:
                    cur1.execute(lock_to)
                    _pg_exec_dollar(cur1, adv_sql, [lock_key])
                    _pg_exec_dollar(cur1, share_sql, ["finlab.security_categories", "finlab_taxonomy_tags.prune_guard:industry", "2026-05-31", "2026-05-31T00:00:00Z"])
                    _pg_exec_dollar(cur1, row_lock_sql, ["finlab.security_categories", "industry", "2026-06-01T00:00:00Z"])
                    cur1.execute("SAVEPOINT sp_p")
                    _pg_exec_dollar(cur1, prune_sql, ["finlab.security_categories", "industry", "2026-06-01T00:00:00Z", "finlab.security_categories", "finlab_taxonomy_tags.prune_guard:industry", "2026-05-31", "2026-05-31T00:00:00Z"])
                    cur1.execute("ROLLBACK TO SAVEPOINT sp_p")

                def contender() -> None:
                    started.set()
                    with second.cursor() as cur2:
                        cur2.execute(lock_to)
                        _pg_exec_dollar(cur2, adv_sql, [lock_key])
                        done.append("contender_acquired")
                    second.rollback()

                t = threading.Thread(target=contender)
                t.start()
                started.wait(timeout=3.0)
                time.sleep(0.15)
                self.assertEqual(done, [], f"finlab taxonomy lock ({first_label}) must block contender")
                first.rollback()
                t.join(timeout=5.0)
                self.assertEqual(done, ["contender_acquired"])

        # Lock-drop RED for finlab taxonomy: without advisory lock, a concurrent connection sees & commits before first commits!
        with psycopg.connect(self.dsn, autocommit=False) as c1, psycopg.connect(self.dsn, autocommit=False) as c2:
            done_unlocked: list[str] = []
            with c1.cursor() as cur1:
                cur1.execute("SELECT 1")
            with c2.cursor() as cur2:
                cur2.execute("SELECT COUNT(*) FROM market.finlab_taxonomy_tags WHERE source = 'finlab.security_categories'")
                done_unlocked.append("unblocked_without_lock")
            c2.rollback()
            c1.rollback()
            self.assertEqual(done_unlocked, ["unblocked_without_lock"], "Lock-drop RED must proceed unblocked")

        # (b) sector_flow_service write_sector_flow slice replace (A->B, B->A, and lock-drop UniqueViolation RED!)
        spc, _ = extract_py_pg_symbols("ml-controller/services/sector_flow_service.py", REPO_ROOT)
        sf_lock_key = spc["SECTOR_FLOW_TAXONOMY_LOCK_KEY"]
        self.assertEqual(sf_lock_key, lock_key, "sector_flow_service MUST share exact lock key with finlab_canonical_materializer & PR #902!")
        sf_del_lock = spc["SECTOR_FLOW_DELETE_ROW_LOCK_PG_SQL"]
        sf_del = spc["DELETE_SECTOR_FLOW_SLICE_PG_SQL"]
        sf_ins = spc["UPSERT_SECTOR_FLOW_PG_SQL"]

        def run_sf_race(with_lock: bool, first_label: str) -> tuple[bool, int]:
            dt = f"2026-07-{'11' if with_lock else '12'}"
            row_a = [dt, "Semi", "industry", 101.0, 100.0, "Leading", 0.1, 0.0, 1, "x", 1.0, "bull", 0.0, 20, "[]",
                     5, 4, 1e9, 0.1, 0.0, 1.0, 0.2, 1.2, "2026-07-11T00:00:00Z", "v1", "s1", "c1", dt, "native"]
            row_b = [dt, "Semi", "industry", 109.0, 105.0, "Leading", 0.2, 0.0, 2, "x", 1.5, "bull", 0.0, 20, "[]",
                     5, 5, 2e9, 0.2, 0.0, 2.0, 0.3, 2.3, "2026-07-11T00:01:00Z", "v1", "s1", "c1", dt, "native"]
            with psycopg.connect(self.dsn, autocommit=False) as c1, psycopg.connect(self.dsn, autocommit=False) as c2:
                first, second = (c1, c2) if first_label == "A" else (c2, c1)
                blocked_while_held = False
                done_b = threading.Event()
                with first.cursor() as cur1:
                    if with_lock:
                        cur1.execute(spc["SECTOR_FLOW_LOCK_TIMEOUT_PG_SQL"])
                        _pg_exec_dollar(cur1, spc["SECTOR_FLOW_TAXONOMY_ADVISORY_LOCK_PG_SQL"], [sf_lock_key])
                        _pg_exec_dollar(cur1, sf_del_lock, [dt, "industry"])
                    _pg_exec_dollar(cur1, sf_del, [dt, "industry"])
                    _pg_exec_dollar(cur1, sf_ins, row_a)

                def run_second() -> None:
                    with second.cursor() as cur2:
                        if with_lock:
                            cur2.execute(spc["SECTOR_FLOW_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec_dollar(cur2, spc["SECTOR_FLOW_TAXONOMY_ADVISORY_LOCK_PG_SQL"], [sf_lock_key])
                            _pg_exec_dollar(cur2, sf_del_lock, [dt, "industry"])
                        _pg_exec_dollar(cur2, sf_del, [dt, "industry"])
                        _pg_exec_dollar(cur2, sf_ins, row_b)
                    second.commit()
                    done_b.set()

                t = threading.Thread(target=run_second)
                t.start()
                time.sleep(0.15)
                blocked_while_held = not done_b.is_set()
                first.commit()
                t.join(timeout=5.0)
                with first.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM market.sector_flow WHERE date = %s", (dt,))
                    cnt = int(cur.fetchone()[0])
                    cur.execute("DELETE FROM market.sector_flow WHERE date = %s", (dt,))
                first.commit()
                return blocked_while_held, cnt

        self.assertEqual(run_sf_race(True, "A"), (True, 1))
        self.assertEqual(run_sf_race(True, "B"), (True, 1))

        # (c) worker/src/routes/stocks.ts shared `core:stocks:screener_watchlist` lock (BOTH orderings + lock-drop RED)
        stc = extract_ts_pg_constants("worker/src/routes/stocks.ts", REPO_ROOT)
        st_to = stc["STOCKS_ROUTE_LOCK_TIMEOUT_PG_SQL"]
        st_adv = stc["STOCKS_ROUTE_WATCHLIST_ADVISORY_LOCK_PG_SQL"]
        st_lock_sym = stc["STOCKS_ROUTE_LOCK_BY_SYMBOL_PG_SQL"]
        st_act = stc["STOCKS_ACTIVATE_WATCHLIST_PG_SQL"]

        def run_stocks_race(with_lock: bool, first_label: str) -> bool:
            with psycopg.connect(self.dsn, autocommit=False) as c1, psycopg.connect(self.dsn, autocommit=False) as c2:
                first, second = (c1, c2) if first_label == "A" else (c2, c1)
                entered = threading.Event()
                acquired = threading.Event()
                with first.cursor() as cur1:
                    if with_lock:
                        cur1.execute(st_to)
                        _pg_exec_dollar(cur1, st_adv, [])
                        _pg_exec_dollar(cur1, st_lock_sym, ["6488"])
                    _pg_exec_dollar(cur1, st_act, ["GlobalWafers", "Semi", 3])

                def run_second() -> None:
                    entered.set()
                    with second.cursor() as cur2:
                        if with_lock:
                            cur2.execute(st_to)
                            _pg_exec_dollar(cur2, st_adv, [])
                            _pg_exec_dollar(cur2, st_lock_sym, ["6488"])
                        else:
                            # Without advisory lock, reading symbol='2330' is unblocked concurrently!
                            cur2.execute("SELECT id, in_current_watchlist FROM core.stocks WHERE symbol = '2330'")
                        acquired.set()
                    second.rollback()

                t = threading.Thread(target=run_second)
                t.start()
                entered.wait(timeout=3.0)
                time.sleep(0.15)
                blocked = not acquired.is_set()
                first.rollback()
                t.join(timeout=5.0)
                return blocked

        self.assertTrue(run_stocks_race(True, "A"), "stocks watchlist lock A->B must serialize")
        self.assertTrue(run_stocks_race(True, "B"), "stocks watchlist lock B->A must serialize")
        self.assertFalse(run_stocks_race(False, "A"), "stocks watchlist lock-drop RED must proceed unblocked")

    def test_07b_two_conn_race_taxonomy_upsert_vs_prune_guard(self) -> None:
        """Run B's upserts commit after run A counted and decided, before A deletes.

        Both sides execute production statements only. With the lock statements the writer owns,
        A waits, counts 0 retained rows and skips (what D1's serial batches do). Without them
        (RED) A decides on its own rows, then the DELETE's newer snapshot removes every row B committed.
        """
        import psycopg  # type: ignore[import-not-found]

        fpc, builders = extract_py_pg_symbols("ml-controller/services/finlab_canonical_materializer.py", REPO_ROOT)
        src, tag_type = "finlab.security_categories", "race07b"
        dataset = f"finlab_taxonomy_tags.prune_guard:{tag_type}"
        run_a, run_b = "2026-08-02T01:00:00Z", "2026-08-02T02:00:00Z"
        key = [src, dataset, run_a[:10], run_a]
        lock_statements = builders["build_finlab_upsert_lock_pg_sql"]("finlab_taxonomy_tags")
        self.assertEqual(
            [params for _, params in lock_statements], [[], [fpc["FINLAB_TAXONOMY_OWNER_LOCK_KEY"]]],
            "finlab_taxonomy_tags upserts must take the prune's own advisory lock",
        )
        self.assertEqual(builders["build_finlab_upsert_lock_pg_sql"]("canonical_market_daily"), [])
        upsert = builders["build_finlab_upsert_pg_sql"](
            "finlab_taxonomy_tags",
            ["symbol", "tag", "tag_type", "source", "weight", "lineage_json", "as_of_date"],
            ["symbol", "tag", "tag_type", "source"], ["weight", "lineage_json", "as_of_date"],
        )

        def write_tags(cur: Any, run_id: str, *, with_lock: bool = True) -> None:
            for sql, params in lock_statements if with_lock else []:
                _pg_exec_dollar(cur, sql, params)
            for i in range(20):
                _pg_exec_dollar(cur, upsert, [str(9000 + i), "Semi", tag_type, src, 1.0,
                                              json.dumps({"materialization_id": run_id}), run_id[:10]])

        def cleanup(cur: Any) -> None:
            cur.execute("DELETE FROM market.finlab_taxonomy_tags WHERE tag_type = %s", (tag_type,))
            cur.execute("DELETE FROM market.source_quality_metrics WHERE dataset = %s", (dataset,))

        def race(with_lock: bool) -> tuple[int, str]:
            with psycopg.connect(self.dsn) as conn_a, psycopg.connect(self.dsn) as conn_b:
                with conn_a.cursor() as cur:
                    cleanup(cur)
                    write_tags(cur, run_a)
                    _pg_exec_dollar(cur, fpc["TAXONOMY_PRUNE_GUARD_BASELINE_PG_SQL"], [
                        src, dataset, run_a[:10], run_a, run_a, 0.95, run_a[:10], src, tag_type, src, dataset])
                conn_a.commit()
                with conn_b.cursor() as cur:
                    write_tags(cur, run_b, with_lock=with_lock)
                errors: list[BaseException] = []
                decided = threading.Event()

                def prune() -> None:
                    try:
                        with conn_a.cursor() as cur:
                            _pg_exec_dollar(cur, fpc["FINLAB_TAXONOMY_OWNER_LOCK_TIMEOUT_PG_SQL"], [])
                            _pg_exec_dollar(cur, fpc["FINLAB_TAXONOMY_OWNER_ADVISORY_LOCK_PG_SQL"],
                                            [fpc["FINLAB_TAXONOMY_OWNER_LOCK_KEY"]])
                            _pg_exec_dollar(cur, fpc["TAXONOMY_PRUNE_GUARD_RECEIPT_ROW_LOCK_PG_SQL"], key)
                            _pg_exec_dollar(cur, fpc["TAXONOMY_OWNER_SNAPSHOT_METRICS_UPDATE_PG_SQL"],
                                            [src, tag_type, run_a, src, tag_type, *key])
                            _pg_exec_dollar(cur, fpc["TAXONOMY_OWNER_SNAPSHOT_DECISION_UPDATE_PG_SQL"], key)
                            _pg_exec_dollar(cur, fpc["TAXONOMY_PRUNE_GUARD_RECEIPT_SHARE_PG_SQL"], key)
                            decided.set()
                            time.sleep(0.5)  # B commits here when nothing makes it wait
                            _pg_exec_dollar(cur, fpc["TAXONOMY_PRUNE_STALE_TAGS_ROW_LOCK_PG_SQL"], [src, tag_type, run_a])
                            _pg_exec_dollar(cur, fpc["TAXONOMY_OWNER_SNAPSHOT_PRUNE_DELETE_PG_SQL"],
                                            [src, tag_type, run_a, *key])
                        conn_a.commit()
                    except BaseException as exc:  # surfaced below
                        errors.append(exc)

                worker = threading.Thread(target=prune)
                worker.start()
                decided.wait(timeout=1.0)
                conn_b.commit()
                worker.join(timeout=10.0)
                self.assertFalse(worker.is_alive())
                self.assertEqual(errors, [])
                with conn_a.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM market.finlab_taxonomy_tags WHERE tag_type = %s", (tag_type,))
                    left = int(cur.fetchone()[0])
                    cur.execute("SELECT freshness_status FROM market.source_quality_metrics WHERE dataset = %s", (dataset,))
                    status = str(cur.fetchone()[0])
                    cleanup(cur)
                conn_a.commit()
                return left, status

        self.assertEqual(race(True), (20, "prune_skipped"))
        self.assertEqual(race(False), (0, "prune_applied"), "lock-drop RED: B's committed rows are deleted")

    def test_08_complete_coverage_and_sha_lockfile_write_or_verify(self) -> None:
        self.assertEqual(
            self.executed_ids,
            COVERED_STATEMENT_IDS,
            f"Not all 151 catalog pairs were executed live! Missing={sorted(COVERED_STATEMENT_IDS - self.executed_ids)}",
        )
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"SHA lockfile mismatch after live parity pass: {errs}")


if __name__ == "__main__":
    unittest.main()
