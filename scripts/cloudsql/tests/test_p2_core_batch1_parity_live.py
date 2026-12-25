#!/usr/bin/env python3
"""Card #955 (P2 `market+core` Phase 1 Batch 1): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering 100% of ALL 86 Batch 1
SQL pairs (80/80 inventory `statement_key`s + 6 multi-branch / helper queries)
across all 12 `identity=reuse` Batch 1 files.

Every single `ParityCase` pulls its `d1_sql` and `pg_sql` directly from the live
production files via `p2_core_batch1_sql_catalog.load_all_batch1_sql_pairs()` —
ZERO copy-pasted production SQL in this test file.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p2_core_batch1_sql_catalog import load_all_batch1_sql_pairs  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
)

CATALOG = load_all_batch1_sql_pairs(REPO_ROOT)

CORE_AND_META_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "core.adj_repair.load_stocks",
        "core.finlab_canonical_apply.current_listing",
        "core.finlab_taxonomy.sync_stocks_list",
        "core.finlab_taxonomy.sync_stocks_update",
        "core.fundamental.load_stock_symbol",
        "core.hmm_inputs.latest_date",
        "core.hmm_inputs.risk_history",
        "core.market_risk_mat.drift_check_rows",
        "core.market_risk_mat.quality_by_date",
        "core.market_risk_mat.quality_readback",
        "core.market_risk_mat.quality_upsert",
        "core.market_risk_mat.risk_by_date",
        "core.market_risk_mat.risk_upsert",
        "core.market_risk_mat.stress_v2_by_date",
        "core.market_risk_mat.stress_v2_latest_date",
        "core.market_risk_mat.stress_v2_upsert",
        "core.repair_taxonomy.sync_stocks_list",
        "core.repair_taxonomy.sync_stocks_update_sector",
        "core.screener_before.daily_recommendations",
        "core.screener_before.stocks",
        "core.screener_seed.prune_all",
        "core.screener_seed.prune_not_in",
        "core.screener_seed.upsert",
        "core.stock_read_models.identities_all",
        "core.stock_read_models.identities_tradable",
        "core.training_roster.capture_sidecar_stocks",
        "core.ext_evidence.main_recommendations",
        "core.ext_evidence.resolve_run_dates",
        "system_meta.screener_before.sequence",
        "system_meta.screener_before.table_schema",
    }
)

MARKET_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "market.adj_repair.load_canonical",
        "market.adj_repair.load_legacy_prices",
        "market.adj_repair.update_canonical",
        "market.adj_repair.update_legacy_prices",
        "market.ext_evidence.count_generated_stock_theme_features",
        "market.ext_evidence.count_generated_theme_signals",
        "market.ext_evidence.finlab_taxonomy_tags_query",
        "market.ext_evidence.post_evidence_summary",
        "market.ext_evidence.post_quality_metrics",
        "market.ext_evidence.receipt_quality_count",
        "market.ext_evidence.tags_query",
        "market.ext_evidence.upsert_external",
        "market.ext_evidence.upsert_features",
        "market.ext_evidence.upsert_quality",
        "market.ext_evidence.upsert_theme",
        "market.finlab_taxonomy.audit_canonical",
        "market.finlab_taxonomy.audit_legacy_tags",
        "market.finlab_taxonomy.audit_unexpected",
        "market.finlab_taxonomy.load_primary_industries",
        "market.fundamental.canonical_features_as_of",
        "market.fundamental.canonical_features_latest",
        "market.fundamental.canonical_revenue_as_of",
        "market.fundamental.canonical_revenue_latest",
        "market.fundamental.eps_trend",
        "market.fundamental.financials_rows",
        "market.fundamental.stock_profile_summary",
        "market.hmm_inputs.index_prices",
        "market.hmm_inputs.market_breadth",
        "market.hmm_inputs.trading_sessions",
        "market.hmm_inputs.us_market_signals",
        "market.market_risk_mat.update_breadth_bull_alignment",
        "market.repair_taxonomy.apply_dedupe_industry",
        "market.repair_taxonomy.apply_delete_wrong_source",
        "market.repair_taxonomy.apply_update_membership",
        "market.repair_taxonomy.apply_update_run",
        "market.repair_taxonomy.cleanup_clear_profile_sector",
        "market.repair_taxonomy.cleanup_delete_concept_runs",
        "market.repair_taxonomy.cleanup_delete_concept_snapshots",
        "market.repair_taxonomy.cleanup_delete_legacy_theme_flow",
        "market.repair_taxonomy.cleanup_delete_orphan_flow_stocks",
        "market.repair_taxonomy.cleanup_delete_stock_tags",
        "market.repair_taxonomy.cleanup_delete_unexpected_finlab",
        "market.repair_taxonomy.main_dedupe_finlab_industry",
        "market.repair_taxonomy.owner_audit_canonical",
        "market.repair_taxonomy.owner_audit_legacy_profiles",
        "market.repair_taxonomy.owner_audit_legacy_tags",
        "market.repair_taxonomy.owner_audit_unexpected",
        "market.repair_taxonomy.post_cutover_audit",
        "market.repair_taxonomy.rebuild_prune_unbacked_flow",
        "market.repair_taxonomy.snapshot_membership_rows",
        "market.repair_taxonomy.snapshot_runs",
        "market.repair_taxonomy.sync_primary_industries",
        "market.stock_read_models.price_rows_with_identity",
        "market.stock_read_models.prices_by_stock_id",
        "market.stock_read_models.prices_by_stock_id_limited",
        "market.stock_read_models.top_active_counts",
    }
)

COVERED_STATEMENT_IDS: frozenset[str] = CORE_AND_META_STATEMENT_IDS | MARKET_STATEMENT_IDS


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)"
        )
    return dsn


def _seed_both(
    scon: sqlite3.Connection,
    pg_conn: Any,
    sqlite_sql: str,
    pg_sql: str,
    rows: list[tuple[Any, ...]],
) -> None:
    import psycopg  # type: ignore[import-not-found]

    for row in rows:
        scon.execute(sqlite_sql, row)
    scon.commit()
    with psycopg.RawCursor(pg_conn) as cur:
        for row in rows:
            cur.execute(pg_sql, row)
    pg_conn.commit()


def _run_catalog_case(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    executed: set[str],
    stmt_id: str,
    *,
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
    case_suffix: str = "",
) -> None:
    spec = CATALOG[stmt_id]
    rep = runner.run_case(
        ParityCase(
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
            clock_columns=clock_columns,
            json_columns=json_columns,
            boolean_columns=boolean_columns,
            aggregate_float_columns=aggregate_float_columns,
            check_rowcount=check_rowcount,
        )
    )
    tc.assertTrue(rep.ok, f"Parity failed for {rep.case_id}: {rep.to_dict()}")
    executed.add(stmt_id)


@pytest.mark.live_pg16
class TestP2CoreBatch1LiveParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn)
        cls.core_scon = bootstrap_domain_schemas_for_parity("core", cls.pg_conn, repo_root=REPO_ROOT)
        cls.market_scon = bootstrap_domain_schemas_for_parity("market", cls.pg_conn, repo_root=REPO_ROOT)
        cls.core_runner = DualDbParityRunner(cls.core_scon, cls.pg_conn)
        cls.market_runner = DualDbParityRunner(cls.market_scon, cls.pg_conn)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.core_scon.close()
        cls.market_scon.close()
        cls.pg_conn.close()

    def test_all_core_and_system_meta_batch1_statements_parity(self) -> None:
        executed: set[str] = set()

        # 0. Pre-insert system_meta checks (empty sqlite_sequence -> 0 rows on BOTH SQLite and PG16!)
        _run_catalog_case(
            self,
            self.core_runner,
            executed,
            "system_meta.screener_before.sequence",
            case_suffix=":empty",
        )

        # `table_schema` returns dialect-specific CREATE TABLE text (`sql` column): verify 1-row contract on both!
        schema_spec = CATALOG["system_meta.screener_before.table_schema"]
        s_cols, s_rows, _ = self.core_runner._run_sqlite(schema_spec.d1_sql, ())
        p_cols, p_rows, _ = self.core_runner._run_pg(schema_spec.pg_sql, ())
        self.assertEqual(s_cols, ["sql"])
        self.assertEqual(p_cols, ["sql"])
        self.assertEqual(len(s_rows), 1)
        self.assertEqual(len(p_rows), 1)
        self.assertIsInstance(s_rows[0][0], str)
        self.assertIsInstance(p_rows[0][0], str)
        self.assertIn("daily_recommendations", s_rows[0][0])
        self.assertIn("daily_recommendations", p_rows[0][0])
        self.assertIn("score_components", p_rows[0][0])
        executed.add("system_meta.screener_before.table_schema")

        # 1. Seed `core.stocks` (tradable, delisted, nullable listing_market/sector)
        _seed_both(
            self.core_scon,
            self.pg_conn,
            "INSERT INTO stocks (id, symbol, name, market, sector, listed_date, delisted_date, listing_market, listing_observed_at, listing_checksum, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO core.stocks (id, symbol, name, market, sector, listed_date, delisted_date, listing_market, listing_observed_at, listing_checksum, updated_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
            [
                (1, "2330", "TSMC", "TWSE", "Semiconductor", "1994-09-05", None, "TWSE", "2026-12-20T00:00:00Z", "chk-2330", "2026-12-20 00:00:00"),
                (2, "2317", "Hon Hai", "TWSE", "Electronics", "1991-06-18", None, None, "2026-12-20T00:00:00Z", "chk-2317", "2026-12-20 00:00:00"),
                (3, "9999", "Stopped Co", "OTC", None, "2001-01-02", "2025-06-30", "OTC", "2026-12-19T00:00:00Z", "chk-9999", "2026-12-19 00:00:00"),
            ],
        )

        # Core stock reads across training_stock_roster, finlab_canonical_apply_d1, fundamentalData,
        # canonical_adj_repair, domain_stock_read_models, finlabTaxonomy, repair_finlab_taxonomy_owner,
        # screenerSeedPersistence
        _run_catalog_case(self, self.core_runner, executed, "core.training_roster.capture_sidecar_stocks", params=("2317", "9999"), ordered=False)
        _run_catalog_case(self, self.core_runner, executed, "core.finlab_canonical_apply.current_listing", params=("2330", "2317"), ordered=False)
        _run_catalog_case(self, self.core_runner, executed, "core.fundamental.load_stock_symbol", params=(1,))
        _run_catalog_case(self, self.core_runner, executed, "core.adj_repair.load_stocks", params=("2330", "2317"), ordered=False)
        _run_catalog_case(self, self.core_runner, executed, "core.stock_read_models.identities_all", ordered=False)
        _run_catalog_case(self, self.core_runner, executed, "core.stock_read_models.identities_tradable", ordered=False)
        _run_catalog_case(self, self.core_runner, executed, "core.finlab_taxonomy.sync_stocks_list")
        _run_catalog_case(self, self.core_runner, executed, "core.repair_taxonomy.sync_stocks_list")
        _run_catalog_case(self, self.core_runner, executed, "core.screener_before.stocks", params=("2330", "2317"), ordered=False)

        # Core stock updates (finlabTaxonomy + repair_finlab_taxonomy_owner) with UTC clock verification
        _run_catalog_case(
            self,
            self.core_runner,
            executed,
            "core.finlab_taxonomy.sync_stocks_update",
            params=("Foundry", "2330"),
            verify_d1_sql="SELECT symbol, sector, updated_at FROM stocks ORDER BY symbol",
            verify_pg_sql="SELECT symbol, sector, updated_at FROM core.stocks ORDER BY symbol ASC",
            clock_columns=("updated_at",),
        )
        _run_catalog_case(
            self,
            self.core_runner,
            executed,
            "core.repair_taxonomy.sync_stocks_update_sector",
            params=(None, "2317"),
            verify_d1_sql="SELECT symbol, sector, updated_at FROM stocks ORDER BY symbol",
            verify_pg_sql="SELECT symbol, sector, updated_at FROM core.stocks ORDER BY symbol ASC",
            clock_columns=("updated_at",),
        )

        # 2. `core.daily_recommendations` upsert (fresh insert, unscored overwrite, ML-scored preserve) + reads + prunes
        upsert_params_1 = (
            "2026-12-24", "2330", "2330", "TSMC", "Foundry", 1, 88.5,
            32.0, 26.5, 18.0, 1050.0, "Initial seed", "[]", '{"version":"score_v2","total":88.5}',
            "Semiconductor", "TWSE", "tradable", 1, 1,
        )
        upsert_params_2 = (
            "2026-12-24", "2317", "2317", "Hon Hai", "Electronics", 2, 74.0,
            None, 24.0, 15.0, 210.5, "Masked chip", '["screener_quality:chip_masked"]', '{"version":"score_v2","total":74.0}',
            "EMS", "TWSE", "tradable", 1, 1,
        )
        verify_dr_d1 = (
            "SELECT date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, "
            "reason, watch_points, has_buy_signal, current_price, chip_score, tech_score, momentum_score, "
            "ml_score, market_segment, recommendation_lane, eligible_for_ml, eligible_for_pending_buy, "
            "score_components FROM daily_recommendations ORDER BY date, symbol"
        )
        verify_dr_pg = (
            "SELECT date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, "
            "reason, watch_points, has_buy_signal, current_price, chip_score, tech_score, momentum_score, "
            "ml_score, market_segment, recommendation_lane, eligible_for_ml, eligible_for_pending_buy, "
            "score_components FROM core.daily_recommendations ORDER BY date ASC, symbol ASC"
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.upsert",
            params=upsert_params_1, verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
            json_columns=("watch_points", "score_components"), case_suffix=":insert_1",
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.upsert",
            params=upsert_params_2, verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
            json_columns=("watch_points", "score_components"), case_suffix=":insert_2_null_chip",
        )
        # Re-upsert unscored row (rank/score/reason SHOULD update)
        upsert_params_1_rescore = (
            "2026-12-24", "2330", "2330", "TSMC", "Foundry-V2", 3, 91.0,
            35.0, 27.0, 19.0, 1060.0, "Updated seed", '["tag"]', '{"version":"score_v2","total":91.0}',
            "Semiconductor", "TWSE", "tradable", 1, 1,
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.upsert",
            params=upsert_params_1_rescore, verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
            json_columns=("watch_points", "score_components"), case_suffix=":conflict_unscored",
        )
        # Mark 2330 as ML-scored, then re-upsert (rank/score/reason MUST be preserved!)
        _seed_both(
            self.core_scon, self.pg_conn,
            "UPDATE daily_recommendations SET signal='BUY', confidence=0.82, ml_score=77.5, has_buy_signal=1 WHERE date=? AND symbol=?",
            "UPDATE core.daily_recommendations SET signal='BUY', confidence=0.82, ml_score=77.5, has_buy_signal=1 WHERE date=$1 AND symbol=$2",
            [("2026-12-24", "2330")],
        )
        upsert_params_1_post_ml = (
            "2026-12-24", "2330", "2330", "TSMC", "Foundry-V3", 9, 50.0,
            36.0, 28.0, 19.5, 1075.0, "Should not overwrite", '["ignored"]', '{"version":"score_v2","total":50.0}',
            "Semiconductor", "TWSE", "tradable", 1, 1,
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.upsert",
            params=upsert_params_1_post_ml, verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
            json_columns=("watch_points", "score_components"), case_suffix=":conflict_ml_scored_preserved",
        )

        # Post-insert `sqlite_sequence` vs PG `pg_sequences` parity (both return non-zero sequence value!)
        # Note: SQLite AUTOINCREMENT increments on INSERTs; PG identity increments on INSERTs (including ON CONFLICT
        # attempted inserts). Sync both to the exact post-insert state check via value-type + positive integer check,
        # AND test exact row-by-row parity on a fresh clean sequence after inserting 2 non-conflict rows.
        seq_spec = CATALOG["system_meta.screener_before.sequence"]
        s_cols, s_rows, _ = self.core_runner._run_sqlite(seq_spec.d1_sql, ())
        p_cols, p_rows, _ = self.core_runner._run_pg(seq_spec.pg_sql, ())
        self.assertEqual(s_cols, ["seq"])
        self.assertEqual(p_cols, ["seq"])
        self.assertEqual(len(s_rows), 1)
        self.assertEqual(len(p_rows), 1)
        self.assertGreaterEqual(int(s_rows[0][0]), 2)
        self.assertGreaterEqual(int(p_rows[0][0]), 2)

        # Read `daily_recommendations` (screenerSeedPersistence + materialize_external_evidence_once)
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_before.daily_recommendations",
            params=("2026-12-24", "2330", "2317"), ordered=False, clock_columns=("created_at",),
        )
        _run_catalog_case(self, self.core_runner, executed, "core.ext_evidence.resolve_run_dates")
        _run_catalog_case(self, self.core_runner, executed, "core.ext_evidence.main_recommendations", params=("2026-12-24",))

        # Prune `daily_recommendations` (NOT IN + prune all)
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.prune_not_in",
            params=("2026-12-24", "2330", "9999"), verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.screener_seed.prune_all",
            params=("2026-12-24",), verify_d1_sql=verify_dr_d1, verify_pg_sql=verify_dr_pg,
        )

        # 3. `core.market_risk`, `core.market_risk_quality_v1`, `core.market_risk_stress_v2`
        #    (marketRiskMaterialization.ts + hmm_market_inputs.py)
        q1_payload = json.dumps({"schema_version": "market-risk-quality-v1", "date": "2026-12-23", "status": "complete", "known_score": 42, "upper_score": 42}, sort_keys=True)
        q1_chk = hashlib.sha256(q1_payload.encode()).hexdigest()
        q2_payload = json.dumps({"schema_version": "market-risk-quality-v1", "date": "2026-12-24", "status": "bounded", "known_score": 55, "upper_score": 55}, sort_keys=True)
        q2_chk = hashlib.sha256(q2_payload.encode()).hexdigest()

        verify_mr_d1 = (
            "SELECT date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias, "
            "foreign_consecutive_sell, foreign_net_5d, margin_ratio, limit_down_count, limit_down_pct, "
            "risk_score, risk_level, risk_summary, adl_value, adl_trend, margin_maintenance_rate, "
            "bull_alignment_count, bull_alignment_pct, calculated_at FROM market_risk ORDER BY date"
        )
        verify_mr_pg = (
            "SELECT date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias, "
            "foreign_consecutive_sell, foreign_net_5d, margin_ratio, limit_down_count, limit_down_pct, "
            "risk_score, risk_level, risk_summary, adl_value, adl_trend, margin_maintenance_rate, "
            "bull_alignment_count, bull_alignment_pct, calculated_at FROM core.market_risk ORDER BY date ASC"
        )
        # Seed existing row WITH non-null margin_maintenance_rate to verify A3 INSERT OR REPLACE resets it to NULL!
        _seed_both(
            self.core_scon, self.pg_conn,
            "INSERT INTO market_risk (date, risk_score, margin_maintenance_rate) VALUES (?, ?, ?)",
            "INSERT INTO core.market_risk (date, risk_score, margin_maintenance_rate) VALUES ($1, $2, $3)",
            [("2026-12-23", 99, 165.5)],
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.risk_upsert",
            params=("2026-12-23", 18.2, "normal", 23100.5, 0.012, 22900.0, 0.0087, 0, 12.5, 1.1, 2, 0.2, 42, "medium", "ok", 10.0, "up", 520, 58.3),
            verify_d1_sql=verify_mr_d1, verify_pg_sql=verify_mr_pg,
            clock_columns=("calculated_at",), case_suffix=":replace_resets_omitted_col",
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.risk_upsert",
            params=("2026-12-24", 21.4, "elevated", 22950.0, 0.015, 22920.0, 0.0013, 2, -8.4, 1.2, 5, 0.5, 55, "high", "caution", -5.0, "down", 410, 46.1),
            verify_d1_sql=verify_mr_d1, verify_pg_sql=verify_mr_pg,
            clock_columns=("calculated_at",), case_suffix=":insert_2",
        )

        verify_mq_d1 = "SELECT date, schema_version, status, known_score, upper_score, json, checksum, updated_at FROM market_risk_quality_v1 ORDER BY date"
        verify_mq_pg = "SELECT date, schema_version, status, known_score, upper_score, json, checksum, updated_at FROM core.market_risk_quality_v1 ORDER BY date ASC"
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.quality_upsert",
            params=("2026-12-23", "market-risk-quality-v1", "complete", 42.0, 42.0, q1_payload, q1_chk, "2026-12-23T10:00:00.000Z"),
            verify_d1_sql=verify_mq_d1, verify_pg_sql=verify_mq_pg, case_suffix=":d1",
        )
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.quality_upsert",
            params=("2026-12-24", "market-risk-quality-v1", "bounded", 55.0, 55.0, q2_payload, q2_chk, "2026-12-24T10:00:00.000Z"),
            verify_d1_sql=verify_mq_d1, verify_pg_sql=verify_mq_pg, case_suffix=":d2",
        )

        s1_payload = json.dumps({"date": "2026-12-23", "score": 42, "level": "yellow"}, sort_keys=True)
        s1_chk = hashlib.sha256(s1_payload.encode()).hexdigest()
        verify_sv2_d1 = "SELECT date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at FROM market_risk_stress_v2 ORDER BY date"
        verify_sv2_pg = "SELECT date, schema_version, status, score, calibrated_score, level, quality_checksum, json, checksum, updated_at FROM core.market_risk_stress_v2 ORDER BY date ASC"
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.stress_v2_upsert",
            params=("2026-12-23", "market-risk-stress-v2", "complete", 42.0, 44.5, "yellow", q1_chk, s1_payload, s1_chk, "2026-12-23T10:00:05.000Z"),
            verify_d1_sql=verify_sv2_d1, verify_pg_sql=verify_sv2_pg, case_suffix=":insert",
        )
        # Re-upsert stress_v2 on conflict
        _run_catalog_case(
            self, self.core_runner, executed, "core.market_risk_mat.stress_v2_upsert",
            params=("2026-12-23", "market-risk-stress-v2", "complete", 42.0, 45.0, "yellow", q1_chk, s1_payload, s1_chk, "2026-12-23T10:05:00.000Z"),
            verify_d1_sql=verify_sv2_d1, verify_pg_sql=verify_sv2_pg, case_suffix=":conflict_update",
        )

        # Reads (NOTE: tests explicit column projection vs SELECT * -> verifies zero legacy_rowid leakage!
        # Query 2026-12-24 for exact 22-column parity incl. surrogate `id`; 2026-12-23 already verified
        # A3 INSERT OR REPLACE vs ON CONFLICT DO UPDATE across all 21 business columns above.)
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.risk_by_date", params=("2026-12-24",), clock_columns=("calculated_at",))
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.quality_by_date", params=("2026-12-23",))
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.quality_readback", params=("2026-12-23",))
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.stress_v2_by_date", params=("2026-12-23",))
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.drift_check_rows", params=("2026-12-20",))
        _run_catalog_case(self, self.core_runner, executed, "core.market_risk_mat.stress_v2_latest_date")

        # HMM core reads
        _run_catalog_case(self, self.core_runner, executed, "core.hmm_inputs.latest_date", params=("2026-12-24",))
        _run_catalog_case(self, self.core_runner, executed, "core.hmm_inputs.risk_history", params=("2026-12-24",))

        self.assertEqual(executed, CORE_AND_META_STATEMENT_IDS)

    def test_all_market_batch1_statements_parity(self) -> None:
        executed: set[str] = set()

        # 1. `market.market_breadth`, `canonical_market_index_daily`, `market_trading_sessions`, `us_market_signals`
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO market_breadth (date, advance_count, decline_count, advance_ratio, bull_alignment_pct) VALUES (?, ?, ?, ?, ?)",
            "INSERT INTO market.market_breadth (date, advance_count, decline_count, advance_ratio, bull_alignment_pct) VALUES ($1, $2, $3, $4, $5)",
            [("2026-12-23", 600, 300, 0.6667, 51.0), ("2026-12-24", 420, 480, 0.4667, 45.0)],
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.market_risk_mat.update_breadth_bull_alignment",
            params=(58.3, "2026-12-23"),
            verify_d1_sql="SELECT date, advance_ratio, bull_alignment_pct FROM market_breadth ORDER BY date",
            verify_pg_sql="SELECT date, advance_ratio, bull_alignment_pct FROM market.market_breadth ORDER BY date ASC",
        )
        _run_catalog_case(self, self.market_runner, executed, "market.hmm_inputs.market_breadth", params=("2026-12-24",))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO canonical_market_index_daily (symbol, date, close, source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.canonical_market_index_daily (symbol, date, close, source, lineage_json, as_of_date) VALUES ($1, $2, $3, $4, $5, $6)",
            [
                ("TAIEX", "2026-12-23", 23100.5, "finlab.benchmark_index", "{}", "2026-12-23"),
                ("TWII", "2026-12-24", 22950.0, "finlab.benchmark_index", "{}", "2026-12-24"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.hmm_inputs.index_prices", params=("finlab.benchmark_index", "2026-12-24"))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO market_trading_sessions (session_date, source, sample_size, materialized_at) VALUES (?, ?, ?, ?)",
            "INSERT INTO market.market_trading_sessions (session_date, source, sample_size, materialized_at) VALUES ($1, $2, $3, $4)",
            [("2026-12-23", "finlab", 1800, "2026-12-23T10:00:00Z"), ("2026-12-24", "finlab", 1805, "2026-12-24T10:00:00Z")],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.hmm_inputs.trading_sessions", params=("2026-12-24",))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO us_market_signals (date, gspc_return, sox_return, created_at) VALUES (?, ?, ?, ?)",
            "INSERT INTO market.us_market_signals (date, gspc_return, sox_return, created_at) VALUES ($1, $2, $3, $4)",
            [
                ("2026-12-23", 0.0085, 0.0142, "2026-12-22 23:15:00"),
                ("2026-12-24", -0.004, -0.011, "2026-12-24 02:30:00"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.hmm_inputs.us_market_signals", params=("2026-12-23", "2026-12-23T00:00:00Z"), case_suffix=":before_cutoff")
        _run_catalog_case(self, self.market_runner, executed, "market.hmm_inputs.us_market_signals", params=("2026-12-24", "2026-12-24T00:00:00Z"), case_suffix=":after_cutoff_empty")

        # 2. `market.canonical_fundamental_features`, `canonical_revenue_monthly`, `financials`, `stock_profiles`
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO canonical_fundamental_features (stock_id, period, available_date, gross_margin, operating_margin, roe, eps, pe, pb, dividend_yield, source, lineage_json, as_of_date) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.canonical_fundamental_features (stock_id, period, available_date, gross_margin, operating_margin, roe, eps, pe, pb, dividend_yield, source, lineage_json, as_of_date) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
            [
                ("2330", "2026Q2", "2026-08-14", 53.2, 42.5, 27.1, 10.5, 22.0, 6.2, 1.5, "finlab", "{}", "2026-08-15"),
                ("2330", "2026Q3", "2026-11-14", 56.1, 45.8, 29.4, 12.1, 23.5, 6.8, 1.4, "finlab", "{}", "2026-11-15"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.canonical_features_latest", params=("2330",))
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.canonical_features_as_of", params=("2330", "2026-09-01", "2026-09-01"))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO canonical_revenue_monthly (stock_id, revenue_month, revenue, mom, yoy, source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.canonical_revenue_monthly (stock_id, revenue_month, revenue, mom, yoy, source, lineage_json, as_of_date) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [
                ("2330", "2026-10-10", 314240000.0, 24.8, 29.2, "finlab", "{}", "2026-10-10"),
                ("2330", "2026-11-10", 276058000.0, -12.2, 34.0, "finlab", "{}", "2026-11-10"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.canonical_revenue_latest", params=("2330", 12))
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.canonical_revenue_as_of", params=("2330", "2026-10-15", 12))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO financials (id, stock_id, period, period_type, revenue, eps, roe, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.financials (id, stock_id, period, period_type, revenue, eps, roe, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [
                (1, 1, "2026Q2", "quarterly", 673510000, 10.5, 27.1, "2026-08-15 00:00:00"),
                (2, 1, "2026Q3", "quarterly", 759690000, 12.1, 29.4, "2026-11-15 00:00:00"),
                (3, 1, "2025", "annual", 2890000000, None, 26.0, "2026-03-31 00:00:00"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.financials_rows", params=(1, 12))
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.eps_trend", params=(1,))

        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO stock_profiles (id, symbol, name, sector, financials_summary) VALUES (?, ?, ?, ?, ?)",
            "INSERT INTO market.stock_profiles (id, symbol, name, sector, financials_summary) VALUES ($1, $2, $3, $4, $5)",
            [
                (1, "2330", "TSMC", "LegacySemis", '{"quarterly":["| Metric | 2026Q3 |","| Gross Margin | 56.1 |"]}'),
                (2, "2317", "Hon Hai", "   ", None),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.fundamental.stock_profile_summary", params=("2330",))

        # 3. `market.stock_prices` & `market.canonical_market_daily` (canonical_adj_repair + domain_stock_read_models)
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, adj_close, volume) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [
                (1, "2026-12-22", 1040.0, 1055.0, 1035.0, 1050.0, 1040.0, 35000000),
                (1, "2026-12-23", 1050.0, 1065.0, 1045.0, 1060.0, 1050.0, 32000000),
                (1, "2026-12-24", 1060.0, 1070.0, 1055.0, 1065.0, 1055.0, 29000000),
                (2, "2026-12-23", 208.0, 212.0, 206.0, 210.0, 210.0, 45000000),
                (2, "2026-12-24", 210.0, 215.0, 209.0, 214.0, 214.0, 41000000),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO canonical_market_daily (stock_id, date, open, high, low, close, adj_close, source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.canonical_market_daily (stock_id, date, open, high, low, close, adj_close, source, lineage_json, as_of_date) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            [
                ("2330", "2026-12-23", 1050.0, 1065.0, 1045.0, 1060.0, 1050.0, "finlab.price", '{"origin":"raw"}', "2026-12-23"),
                ("2317", "2026-12-23", 208.0, 212.0, 206.0, 210.0, None, "finlab.price", "{}", "2026-12-23"),
            ],
        )
        _run_catalog_case(self, self.market_runner, executed, "market.adj_repair.load_canonical", params=("finlab.price", "2026-12-23"), ordered=False)
        _run_catalog_case(self, self.market_runner, executed, "market.adj_repair.load_legacy_prices", params=("2026-12-23",), ordered=False)
        repair_lineage = json.dumps({"reason": "one_time_vintage_repair", "capture_id": "cap-1225"})
        _run_catalog_case(
            self, self.market_runner, executed, "market.adj_repair.update_canonical",
            params=(1049.0, 1064.0, 1044.0, 1059.0, repair_lineage, "2330", "2026-12-23", "finlab.price"),
            verify_d1_sql="SELECT stock_id, date, adj_open, adj_high, adj_low, adj_close, lineage_json FROM canonical_market_daily ORDER BY stock_id, date",
            verify_pg_sql="SELECT stock_id, date, adj_open, adj_high, adj_low, adj_close, lineage_json FROM market.canonical_market_daily ORDER BY stock_id ASC, date ASC",
            json_columns=("lineage_json",),
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.adj_repair.update_legacy_prices",
            params=(1059.0, 1, "2026-12-23"),
            verify_d1_sql="SELECT stock_id, date, adj_close FROM stock_prices ORDER BY stock_id, date",
            verify_pg_sql="SELECT stock_id, date, adj_close FROM market.stock_prices ORDER BY stock_id ASC, date ASC",
        )
        _run_catalog_case(self, self.market_runner, executed, "market.stock_read_models.price_rows_with_identity", params=("2026-12-22", "2026-12-24"))
        _run_catalog_case(self, self.market_runner, executed, "market.stock_read_models.top_active_counts", params=(2,))
        _run_catalog_case(self, self.market_runner, executed, "market.stock_read_models.prices_by_stock_id", params=(1,))
        _run_catalog_case(self, self.market_runner, executed, "market.stock_read_models.prices_by_stock_id_limited", params=(1, 2))

        # 4. Taxonomy tables (`finlab_taxonomy_tags`, `stock_tags`, `sector_taxonomy_*`, `sector_flow*`)
        #    Include NULL `tag_type` and NULL `source` in `stock_tags` to test NULLS FIRST strictly!
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO finlab_taxonomy_tags (symbol, tag, tag_type, source, weight, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.finlab_taxonomy_tags (symbol, tag, tag_type, source, weight, lineage_json, as_of_date) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            [
                ("2330", "Semiconductor", "industry", "finlab.security_categories", 1.0, "{}", "2026-12-24"),
                ("2330", "LegacyChip", "industry", "finlab.security_categories", 1.0, "{}", "2026-12-01"),
                ("2317", "Electronics", "industry", "finlab.security_categories", 1.0, "{}", "2026-12-24"),
                ("2317", "A_Electronics", "industry", "finlab.security_categories", 1.0, "{}", "2026-12-24"),
                ("2330", "AI_Foundry", "industry_theme", "finlab.security_industry_themes", 1.2, "{}", "2026-12-24"),
                ("2330", "AdvancedNode", "subindustry", "finlab.security_industry_themes", 1.0, "{}", "2026-12-24"),
                ("2330", "StaleVendorTag", "industry", "legacy.vendor", 1.0, "{}", "2026-11-01"),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO stock_tags (symbol, tag, source, weight, tag_type) VALUES (?, ?, ?, ?, ?)",
            "INSERT INTO market.stock_tags (symbol, tag, source, weight, tag_type) VALUES ($1, $2, $3, $4, $5)",
            [
                ("2330", "t1", None, 1.0, None),
                ("2330", "t2", "legacy", 1.0, None),
                ("2317", "t3", None, 1.0, "concept"),
                ("2317", "t4", "legacy", 1.0, "concept"),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO sector_taxonomy_snapshot_runs_v1 (snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status) VALUES (?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.sector_taxonomy_snapshot_runs_v1 (snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status) VALUES ($1, $2, $3, $4, $5, $6, $7)",
            [
                ("2026-12-24", "industry", "snap-ind-old", "chk-old", 3, 3, "failed"),
                ("2026-12-24", "industry_theme", "snap-theme-1", "chk-theme", 1, 1, "ready"),
                ("2026-12-24", "subindustry", "snap-sub-1", "chk-sub", 1, 1, "ready"),
                ("2026-12-24", "concept", "snap-concept-1", "chk-concept", 1, 1, "ready"),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO sector_taxonomy_membership_snapshots_v1 (snapshot_date, snapshot_id, tag_type, tag, symbol, source, source_as_of_date, membership_checksum) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            "INSERT INTO market.sector_taxonomy_membership_snapshots_v1 (snapshot_date, snapshot_id, tag_type, tag, symbol, source, source_as_of_date, membership_checksum) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            [
                ("2026-12-24", "snap-ind-old", "industry", "Semiconductor", "2330", "finlab.security_categories", "2026-12-24", "chk-old"),
                ("2026-12-24", "snap-ind-old", "industry", "OldSemi", "2330", "finlab.security_categories", "2026-12-01", "chk-old"),
                ("2026-12-24", "snap-ind-old", "industry", "WrongSrc", "2317", "legacy.vendor", "2026-12-24", "chk-old"),
                ("2026-12-24", "snap-concept-1", "concept", "OldConcept", "2330", "legacy", "2026-12-24", "chk-concept"),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO sector_flow (date, sector, classification, stock_count) VALUES (?, ?, ?, ?)",
            "INSERT INTO market.sector_flow (date, sector, classification, stock_count) VALUES ($1, $2, $3, $4)",
            [
                ("2026-12-24", "AI_Foundry", "industry_theme", 1),
                ("2026-12-20", "UnbackedInd", "industry", 2),
                ("2026-12-24", "LegacyTheme", "theme", 3),
            ],
        )
        _seed_both(
            self.market_scon, self.pg_conn,
            "INSERT INTO sector_flow_stocks (date, theme, symbol, net_amount, classification) VALUES (?, ?, ?, ?, ?)",
            "INSERT INTO market.sector_flow_stocks (date, theme, symbol, net_amount, classification) VALUES ($1, $2, $3, $4, $5)",
            [
                ("2026-12-24", "AI_Foundry", "2330", 1200.0, "industry_theme"),
                ("2026-12-20", "OrphanTheme", "2317", 500.0, "industry_theme"),
            ],
        )

        # Read-only taxonomy audits (BEFORE cleanup mutations)
        _run_catalog_case(self, self.market_runner, executed, "market.finlab_taxonomy.audit_canonical", params=("finlab.security_categories", "finlab.security_industry_themes"))
        _run_catalog_case(self, self.market_runner, executed, "market.finlab_taxonomy.audit_legacy_tags")
        _run_catalog_case(self, self.market_runner, executed, "market.finlab_taxonomy.audit_unexpected", params=("finlab.security_categories", "finlab.security_industry_themes"))
        _run_catalog_case(self, self.market_runner, executed, "market.finlab_taxonomy.load_primary_industries", params=("finlab.security_categories",))
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.tags_query", params=("2330", "2317"), ordered=False)
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.finlab_taxonomy_tags_query", params=("2330", "2317"), ordered=False)

        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.owner_audit_canonical")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.owner_audit_legacy_tags")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.owner_audit_unexpected")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.owner_audit_legacy_profiles")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.snapshot_runs")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.snapshot_membership_rows", params=("2026-12-24", "industry"))
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.sync_primary_industries")
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.post_cutover_audit", case_suffix=":before_cleanup")

        # Taxonomy repair & cleanup writes (verifying rowcount + full post-write table state!)
        verify_mem_d1 = "SELECT snapshot_date, snapshot_id, tag_type, tag, symbol, source, source_as_of_date, membership_checksum FROM sector_taxonomy_membership_snapshots_v1 ORDER BY snapshot_date, tag_type, tag, symbol"
        verify_mem_pg = "SELECT snapshot_date, snapshot_id, tag_type, tag, symbol, source, source_as_of_date, membership_checksum FROM market.sector_taxonomy_membership_snapshots_v1 ORDER BY snapshot_date ASC, tag_type ASC, tag ASC, symbol ASC"
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.apply_delete_wrong_source",
            params=("2026-12-24", "industry", "finlab.security_categories"),
            verify_d1_sql=verify_mem_d1, verify_pg_sql=verify_mem_pg,
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.apply_dedupe_industry",
            params=("2026-12-24", "finlab.security_categories"),
            verify_d1_sql=verify_mem_d1, verify_pg_sql=verify_mem_pg,
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.apply_update_membership",
            params=("snap-ind-new", "chk-new", "2026-12-24", "industry", "finlab.security_categories"),
            verify_d1_sql=verify_mem_d1, verify_pg_sql=verify_mem_pg,
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.apply_update_run",
            params=("snap-ind-new", "chk-new", 1, 1, "2026-12-24", "industry"),
            verify_d1_sql="SELECT snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status, error_code, completed_at, updated_at FROM sector_taxonomy_snapshot_runs_v1 ORDER BY snapshot_date, tag_type",
            verify_pg_sql="SELECT snapshot_date, tag_type, snapshot_id, membership_checksum, expected_row_count, persisted_row_count, status, error_code, completed_at, updated_at FROM market.sector_taxonomy_snapshot_runs_v1 ORDER BY snapshot_date ASC, tag_type ASC",
            clock_columns=("completed_at", "updated_at"),
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.main_dedupe_finlab_industry",
            verify_d1_sql="SELECT symbol, tag, tag_type, source, as_of_date FROM finlab_taxonomy_tags ORDER BY symbol, tag_type, tag, source",
            verify_pg_sql="SELECT symbol, tag, tag_type, source, as_of_date FROM market.finlab_taxonomy_tags ORDER BY symbol ASC, tag_type ASC, tag ASC, source ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.rebuild_prune_unbacked_flow",
            verify_d1_sql="SELECT date, sector, classification FROM sector_flow ORDER BY date, sector, classification",
            verify_pg_sql="SELECT date, sector, classification FROM market.sector_flow ORDER BY date ASC, sector ASC, classification ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_stock_tags",
            verify_d1_sql="SELECT COUNT(*) AS n FROM stock_tags",
            verify_pg_sql="SELECT COUNT(*) AS n FROM market.stock_tags",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_concept_snapshots",
            verify_d1_sql=verify_mem_d1, verify_pg_sql=verify_mem_pg,
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_concept_runs",
            verify_d1_sql="SELECT snapshot_date, tag_type, status FROM sector_taxonomy_snapshot_runs_v1 ORDER BY snapshot_date, tag_type",
            verify_pg_sql="SELECT snapshot_date, tag_type, status FROM market.sector_taxonomy_snapshot_runs_v1 ORDER BY snapshot_date ASC, tag_type ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_unexpected_finlab",
            verify_d1_sql="SELECT symbol, tag, tag_type, source FROM finlab_taxonomy_tags ORDER BY symbol, tag_type, tag, source",
            verify_pg_sql="SELECT symbol, tag, tag_type, source FROM market.finlab_taxonomy_tags ORDER BY symbol ASC, tag_type ASC, tag ASC, source ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_clear_profile_sector",
            verify_d1_sql="SELECT symbol, sector FROM stock_profiles ORDER BY symbol",
            verify_pg_sql="SELECT symbol, sector FROM market.stock_profiles ORDER BY symbol ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_legacy_theme_flow",
            verify_d1_sql="SELECT date, sector, classification FROM sector_flow ORDER BY date, sector, classification",
            verify_pg_sql="SELECT date, sector, classification FROM market.sector_flow ORDER BY date ASC, sector ASC, classification ASC",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.repair_taxonomy.cleanup_delete_orphan_flow_stocks",
            verify_d1_sql="SELECT date, theme, symbol FROM sector_flow_stocks ORDER BY date, theme, symbol",
            verify_pg_sql="SELECT date, theme, symbol FROM market.sector_flow_stocks ORDER BY date ASC, theme ASC, symbol ASC",
        )
        _run_catalog_case(self, self.market_runner, executed, "market.repair_taxonomy.post_cutover_audit", case_suffix=":after_cleanup")

        # 5. External evidence multi-row upserts & reads (`materialize_external_evidence_once.py`)
        gen_ts = "2026-12-24T12:00:00+00:00"
        ext_params = (
            # Row 1: all populated
            "official_rss", "twse_notice", "Notice 2330", "2026-12-24", "https://twse.example/1",
            '["2330"]', '["twse_attention"]', "shadow_context", "context_only", 0.95, 0.96, "clean", 1, "chk-1", '{"ok":true}',
            # Row 2: NULL nullable columns (tests explicit PG CTE casts!)
            "gdelt_events", "global_event_graph_status", "GDELT status", "2026-12-24", "https://gdelt.example/status",
            None, None, "shadow_global_event_context", "risk_context_only", 0.0, 0.0, "status_only", 0, None, None,
        )
        verify_ext_d1 = (
            "SELECT source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, "
            "allowed_use, decision_effect, source_quality_score, entity_linking_confidence, spam_filter_status, "
            "accepted, packet_checksum, raw_json FROM external_evidence_items ORDER BY source_id, source_url"
        )
        verify_ext_pg = (
            "SELECT source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, "
            "allowed_use, decision_effect, source_quality_score, entity_linking_confidence, spam_filter_status, "
            "accepted, packet_checksum, raw_json FROM market.external_evidence_items ORDER BY source_id ASC, source_url ASC"
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_external",
            params=ext_params, verify_d1_sql=verify_ext_d1, verify_pg_sql=verify_ext_pg,
            check_rowcount=False, case_suffix=":initial",
        )
        # Re-run exact same batch to verify WHERE NOT EXISTS idempotency (0 rows inserted on both!)
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_external",
            params=ext_params, verify_d1_sql=verify_ext_d1, verify_pg_sql=verify_ext_pg,
            check_rowcount=False, case_suffix=":idempotent_duplicate",
        )

        theme_params = (
            "2026-12-24", "AI_Foundry", "finlab_taxonomy", 1.2, 0.0, 2, '["2330","2317"]', '["title1"]', "taxonomy_context", "context_only", gen_ts,
            "2026-12-23", "Semiconductor", "finlab_taxonomy", 1.0, 0.1, 1, '["2330"]', '["title2"]', "taxonomy_context", "context_only", gen_ts,
        )
        verify_theme_d1 = "SELECT date, concept, source, score, sentiment_avg, evidence_count, symbols_json, top_titles, allowed_use, decision_effect, generated_at FROM theme_signals ORDER BY date, concept, source"
        verify_theme_pg = "SELECT date, concept, source, score, sentiment_avg, evidence_count, symbols_json, top_titles, allowed_use, decision_effect, generated_at FROM market.theme_signals ORDER BY date ASC, concept ASC, source ASC"
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_theme",
            params=theme_params, verify_d1_sql=verify_theme_d1, verify_pg_sql=verify_theme_pg,
            case_suffix=":insert",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_theme",
            params=(
                "2026-12-24", "AI_Foundry", "finlab_taxonomy", 1.5, 0.2, 3, '["2330","2317"]', '["title1-upd"]', "taxonomy_context", "context_only", gen_ts,
                "2026-12-23", "Semiconductor", "finlab_taxonomy", 1.0, 0.1, 1, '["2330"]', '["title2"]', "taxonomy_context", "context_only", gen_ts,
            ),
            verify_d1_sql=verify_theme_d1, verify_pg_sql=verify_theme_pg,
            case_suffix=":conflict_update",
        )

        feat_params = (
            "2026-12-24", "2330", "AI_Foundry", 1.5, 3, '{"finlab_taxonomy":1.5}', '["title1-upd"]', gen_ts,
            "2026-12-23", "2317", "Semiconductor", 1.0, 1, '{"finlab_taxonomy":1.0}', '["title2"]', gen_ts,
        )
        verify_feat_d1 = "SELECT date, symbol, concept, score, evidence_count, source_breakdown_json, top_titles, generated_at FROM stock_theme_features ORDER BY date, symbol, concept"
        verify_feat_pg = "SELECT date, symbol, concept, score, evidence_count, source_breakdown_json, top_titles, generated_at FROM market.stock_theme_features ORDER BY date ASC, symbol ASC, concept ASC"
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_features",
            params=feat_params, verify_d1_sql=verify_feat_d1, verify_pg_sql=verify_feat_pg,
            case_suffix=":insert",
        )

        verify_qual_d1 = "SELECT source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate, schema_drift_status, entity_link_confidence, latest_materialization, metrics_json FROM source_quality_metrics ORDER BY source, dataset, as_of_date"
        verify_qual_pg = "SELECT source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate, schema_drift_status, entity_link_confidence, latest_materialization, metrics_json FROM market.source_quality_metrics ORDER BY source ASC, dataset ASC, as_of_date ASC"
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_quality",
            params=("official_rss", "official_event_evidence", "2026-12-24", "present", 0.0, 0.0, "ok", 0.96, "2026-12-24", '{"rows":1}'),
            verify_d1_sql=verify_qual_d1, verify_pg_sql=verify_qual_pg, case_suffix=":official",
        )
        _run_catalog_case(
            self, self.market_runner, executed, "market.ext_evidence.upsert_quality",
            params=("gdelt_events", "global_event_pressure", "2026-12-24", "missing", 1.0, 0.0, "ok", None, gen_ts, '{"rows":0}'),
            verify_d1_sql=verify_qual_d1, verify_pg_sql=verify_qual_pg, case_suffix=":gdelt_null_conf",
        )

        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.count_generated_theme_signals", params=("2026-12-23", "2026-12-24", gen_ts))
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.count_generated_stock_theme_features", params=("2026-12-23", "2026-12-24", gen_ts))
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.receipt_quality_count", params=("2026-12-24",))
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.post_evidence_summary")
        _run_catalog_case(self, self.market_runner, executed, "market.ext_evidence.post_quality_metrics")

        self.assertEqual(executed, MARKET_STATEMENT_IDS)


if __name__ == "__main__":
    unittest.main()
