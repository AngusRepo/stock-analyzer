#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b3`): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering:
  - 100% of ALL 167 pending inventory statements + 7 secondary dynamic variants
  - Full-row all-column post-write checks & 3-scenario ON CONFLICT tests (including
    GREATEST/LEAST NULL semantics on retentionPredictionColdStats.ts)
  - RFC 7396 recursive json_patch parity + shallow `||` mutation RED on strategyNeutralRelabel.ts
  - Guard-abort pass + negative abort on pairedNavJournalFrontier.ts
  - Tied-row ORDER BY tie-breaker verification under `SET LOCAL enable_indexscan = off`
    + heap tuple perturbation + tie-breaker flip mutation RED
  - 2-connection PG16 concurrency race tests in BOTH orderings (A->B & B->A) +
    lock-removal mutation RED using REAL production PG constants across all 7 locked files
    (including advisory locks, FOR SHARE guards, and standalone FOR UPDATE row-locks!)
  - Live PG16 HTTP bridge verification of real TS `ensureEntryModelReplayReportTablePg`
  - SPEC #7 SHA-256 lockfile verification (`p1_learning_b3_parity_sha_lock.json`)

Every `ParityCase` pulls `d1_sql` and `pg_sql` directly from live production source via
`p1_learning_b3_sql_catalog` — ZERO copy-pasted SQL.
Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PG16 (`LC_COLLATE='C'`) instance.
"""
from __future__ import annotations

import http.server
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from typing import Any, Sequence

try:
    import pytest  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    pytest = None  # type: ignore[assignment]

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p1_learning_b3_sql_catalog import (  # noqa: E402
    build_b3_sha_lock_entries,
    load_all_b3_dual_sql,
    load_b3_lock_sql,
    load_b3_secondary_variants,
)
import pg_catalog_diff as pcd  # noqa: E402
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_b3_dual_sql(REPO_ROOT)
VARIANTS = load_b3_secondary_variants(REPO_ROOT)
LOCKS = load_b3_lock_sql(REPO_ROOT)
DOMAINS: tuple[str, ...] = ("learning", "market", "ops", "paper", "core")
SCHEMAS = {
    dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
    for dom in DOMAINS
}
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b3_parity_sha_lock.json"


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        msg = "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)."
        if pytest is not None:
            pytest.fail(msg)
        raise AssertionError(msg)
    # S1: Fail closed before connecting or running DROP SCHEMA ... CASCADE unless DSN is
    # strictly local AND targets an explicit *test* database (guards against local Cloud SQL proxy).
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _h64(ch: str) -> str:
    return (ch * 64)[:64]


def _sha(ch: str) -> str:
    return "sha256:" + _h64(ch)


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    mig_dir = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat"
    migs = sorted(mig_dir.glob("*.sql")) if mig_dir.exists() else []
    assert any(p.name.startswith("0001_") for p in migs), "Missing sv_compat 0001 migration"
    assert any(p.name.startswith("0002_") for p in migs), "Missing sv_compat 0002 json_patch migration"
    for mig in migs:
        sql = mig.read_text(encoding="utf-8")
        if sql.strip():
            pg_conn.commit()
            pg_conn.autocommit = "pg-migrate: tx=off" in sql  # CREATE INDEX CONCURRENTLY refuses a transaction block
            with pg_conn.cursor() as cur:
                cur.execute(sql)
            if pg_conn.autocommit:
                pg_conn.autocommit = False
            else:
                pg_conn.commit()


def _bootstrap_all_five_domains(pg_conn: Any) -> sqlite3.Connection:
    scon = sqlite3.connect(":memory:")
    for dom in DOMAINS:
        tmp_scon = bootstrap_domain_schemas_for_parity(dom, pg_conn, repo_root=REPO_ROOT)
        tmp_scon.close()
        ddl = (REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8")
        scon.executescript(ddl)
    _apply_sv_compat_migrations(pg_conn)
    return scon


def _default_col_value(col: Any) -> Any:
    name = col.name.lower()
    if col.pg_type == "BIGINT":
        return 0
    if col.pg_type == "DOUBLE PRECISION":
        return 0.0
    if col.pg_type == "BYTEA":
        return b""
    if "json" in name:
        return "{}"
    if name.endswith("_at") or "timestamp" in name or name == "knowledge_time":
        return "2026-12-20 00:00:00"
    if "date" in name:
        return "2026-12-20"
    if "checksum" in name:
        return _h64("0")
    return ""


def _seed_rows(
    scon: sqlite3.Connection,
    pg_conn: Any,
    domain: str,
    table: str,
    rows: Sequence[dict[str, Any]],
) -> None:
    import psycopg  # type: ignore[import-not-found]

    tbl = SCHEMAS[domain].tables[table]
    cols = [c.name for c in tbl.columns]
    cols_csv = ", ".join(cols)
    q_marks = ", ".join("?" for _ in cols)
    p_marks = ", ".join(f"${i}" for i in range(1, len(cols) + 1))
    s_sql = f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})"
    p_sql = f"INSERT INTO {domain}.{table} ({cols_csv}) VALUES ({p_marks})"
    tuples: list[tuple[Any, ...]] = []
    for r in rows:
        vals: list[Any] = []
        for col in tbl.columns:
            if col.name in r:
                vals.append(r[col.name])
            elif col.not_null:
                vals.append(_default_col_value(col))
            else:
                vals.append(None)
        tuples.append(tuple(vals))
    scon.executemany(s_sql, tuples)
    scon.commit()
    with psycopg.RawCursor(pg_conn) as cur:
        for t in tuples:
            cur.execute(p_sql, t)
    pg_conn.commit()


def _seed_fixtures(scon: sqlite3.Connection, pg_conn: Any) -> None:
    """Seed deterministic multi-domain fixtures exercising every statement & edge case."""
    # 1. Core tables
    _seed_rows(scon, pg_conn, "core", "stocks", [
        {"id": 101, "symbol": "2330", "name": "TSMC", "market": "TWSE", "listing_market": "TWSE", "sector": "Semiconductors", "in_current_watchlist": 1},
        {"id": 102, "symbol": "2317", "name": "HonHai", "market": "TWSE", "listing_market": "TWSE", "sector": "Electronics", "in_current_watchlist": 1},
        {"id": 103, "symbol": "6488", "name": "GlobalWafers", "market": "OTC", "listing_market": "OTC", "sector": "Semiconductors", "in_current_watchlist": 1},
    ])
    _seed_rows(scon, pg_conn, "core", "daily_recommendations", [
        {"id": 1, "date": "2026-12-18", "symbol": "2330", "name": "TSMC", "rank": 1, "score": 88.5, "current_price": 1050.0, "recommendation_lane": "tradable", "eligible_for_pending_buy": 1, "eligible_for_ml": 1, "has_buy_signal": 1, "signal": "BUY", "ml_score": 0.72, "ml_vote_summary": "6/7", "alpha_allocation": 0.15, "score_components": '{"tech":80}', "alpha_context": '{"entryLow":1040,"entryHigh":1055}'},
        {"id": 2, "date": "2026-12-18", "symbol": "2317", "name": "HonHai", "rank": 1, "score": 91.0, "current_price": 185.0, "recommendation_lane": "tradable", "eligible_for_pending_buy": 1, "eligible_for_ml": 1, "has_buy_signal": 1, "signal": "BUY", "ml_score": 0.68, "ml_vote_summary": "5/7", "alpha_allocation": 0.10, "score_components": '{"tech":75}', "alpha_context": '{"entryLow":182,"entryHigh":186}'},
        {"id": 3, "date": "2026-12-18", "symbol": "6488", "name": "GlobalWafers", "rank": 2, "score": 77.0, "current_price": 450.0, "recommendation_lane": "tradable", "eligible_for_pending_buy": 1, "eligible_for_ml": 1, "has_buy_signal": 0, "signal": "HOLD", "ml_score": 0.51, "ml_vote_summary": "3/7", "alpha_allocation": 0.05, "score_components": '{"tech":60}', "alpha_context": '{"entryLow":445,"entryHigh":452}'},
    ])

    # 2. Market tables
    _seed_rows(scon, pg_conn, "market", "market_trading_sessions", [
        {"session_date": "2026-12-15", "sample_size": 1200, "source": "finlab", "updated_at": "2026-12-15 15:00:00"},
        {"session_date": "2026-12-16", "sample_size": 1205, "source": "finlab", "updated_at": "2026-12-16 15:00:00"},
        {"session_date": "2026-12-17", "sample_size": 1210, "source": "finlab", "updated_at": "2026-12-17 15:00:00"},
        {"session_date": "2026-12-18", "sample_size": 1215, "source": "finlab", "updated_at": "2026-12-18 15:00:00"},
    ])
    _seed_rows(scon, pg_conn, "market", "stock_prices", [
        {"id": 1, "stock_id": 101, "date": "2026-08-05", "open": 1000.0, "high": 1020.0, "low": 995.0, "close": 1015.0, "volume": 25000},
        {"id": 2, "stock_id": 102, "date": "2026-08-05", "open": 180.0, "high": 185.0, "low": 178.0, "close": 183.0, "volume": 40000},
        {"id": 3, "stock_id": 101, "date": "2026-08-06", "open": 1015.0, "high": 1030.0, "low": 1010.0, "close": 1025.0, "volume": 22000},
    ])
    _seed_rows(scon, pg_conn, "market", "sector_flow", [
        {"id": 1, "date": "2026-12-18", "sector": "Semiconductors", "stock_count": 50, "up_count": 35, "turnover_value": 5e10, "turnover_share": 0.42, "turnover_share_delta": 0.03, "pit_lineage_version": "sector-flow-pit-v1"},
        {"id": 2, "date": "2026-12-18", "sector": "Electronics", "stock_count": 40, "up_count": 20, "turnover_value": 2e10, "turnover_share": 0.18, "turnover_share_delta": -0.01, "pit_lineage_version": "sector-flow-pit-v1"},
    ])

    # 3. Ops tables
    _seed_rows(scon, pg_conn, "ops", "canonical_run_heads", [
        {"logical_run_key": "screener:2026-12-18:TW:production:market_screener", "run_id": "run-20261218", "canonical_at": "2026-12-18 14:30:00"},
        {"logical_run_key": "screener:2026-12-17:TW:production:market_screener", "run_id": "run-20261217", "canonical_at": "2026-12-17 14:30:00"},
        {"logical_run_key": "screener:2026-12-16:TW:production:market_screener", "run_id": "run-20261216", "canonical_at": "2026-12-16 14:30:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "pipeline_runs", [
        {"run_id": "run-20261218", "logical_run_key": "screener:2026-12-18:TW:production:market_screener", "business_date": "2026-12-18", "domain": "screener", "artifact_id": "art-scr-20261218", "status": "canonical", "canonical_at": "2026-12-18 14:30:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "run_artifacts", [
        {"artifact_id": "art-scr-20261218", "producer_run_id": "run-20261218", "business_date": "2026-12-18", "domain": "screener_funnel", "artifact_type": "screener_canonical_snapshot", "r2_key": "screener/2026-12-18.json", "checksum": _h64("a"), "checksum_verified_at": "2026-12-18 14:31:05", "schema_version": "v1", "retention_class": "canonical_execution", "status": "ready", "pinned": 0, "legal_hold": 0, "created_at": "2026-12-18 14:31:00"},
        {"artifact_id": "art-scr-20261218-b", "producer_run_id": "run-20261218", "business_date": "2026-12-18", "domain": "screener_funnel", "artifact_type": "screener_canonical_snapshot", "r2_key": "screener/2026-12-18-b.json", "checksum": _h64("b"), "checksum_verified_at": "2026-12-18 14:31:05", "schema_version": "v1", "retention_class": "canonical_execution", "status": "ready", "pinned": 0, "legal_hold": 0, "created_at": "2026-12-18 14:31:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "artifact_hard_references", [
        {"reference_id": "href-1", "reference_type": "oof_cohort", "reference_key": "cohort-001", "artifact_id": "art-oof-1", "r2_key": "walk_forward/oof_cohorts/cohort-001/f1.parquet", "active": 1},
    ])
    _seed_rows(scon, pg_conn, "ops", "pipeline_stage_runs", [
        {"business_date": "2026-12-18", "stage": "l4_daily_plan", "status": "success", "details_json": '{"ok":true}', "started_at": "2026-12-18 14:00:00", "finished_at": "2026-12-18 14:05:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "screener_funnel_runs", [
        {"run_id": "run-20261218", "date": "2026-12-18", "metadata": json.dumps({"strategyCandidatePool": {"strategy_similarity_evidence_status": "persist_failed", "strategy_similarity_blocked_reason": "r2_timeout"}})},
    ])
    _seed_rows(scon, pg_conn, "ops", "price_horizon_projection_status", [
        {"signal_date": "2026-12-17", "projection_version": "ph-v1", "status": "success", "candidate_count": 2, "materialized_count": 1, "rejected_count": 1},
    ])

    # 4. Paper tables
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_plans_v1", [
        {"plan_id": "plan-001", "account_id": 1, "signal_date": "2026-12-18", "activated": 1, "payload_json": '{"positions":["2330"]}', "created_at": "2026-12-18 14:10:00"},
        {"plan_id": "plan-002", "account_id": 1, "signal_date": "2026-12-18", "activated": 0, "payload_json": '{"positions":["2317"]}', "created_at": "2026-12-18 14:10:00"},
    ])
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_head_v1", [
        {"account_id": 1, "plan_id": "plan-001"},
    ])

    # 5. Learning tables
    _seed_rows(scon, pg_conn, "learning", "model_artifact_registry", [
        {
            "artifact_id": "art-lgb-v1", "model_name": "LightGBM", "version": "v1", "candidate_type": "oof_full_fit_release",
            "state": "production", "artifact_path": "gcs://models/lgb-v1.pkl", "metadata_path": "gcs://models/lgb-v1.json",
            "training_run_id": "tr-001", "checksum": _h64("1"), "source_run_date": "2026-12-15",
            "offline_gate_status": "pass", "live_gate_status": "pass", "promotion_decision": "promote",
            "approval_state": "approved", "created_at": "2026-12-15 10:00:00", "updated_at": "2026-12-15 10:00:00",
        },
        {
            "artifact_id": "art-opb-1", "model_name": "opb_arm_prior", "version": "v1", "candidate_type": "opb_arm_prior_refresh",
            "state": "approved", "artifact_path": "gcs://models/opb-1.json", "metadata_path": "gcs://models/opb-1.meta.json",
            "training_run_id": "tr-opb-1", "checksum": _h64("2"), "source_run_date": "2026-12-16",
            "offline_gate_status": "pass", "live_gate_status": "pass", "promotion_decision": "promote",
            "approval_state": "approved", "created_at": "2026-12-16 10:00:00", "updated_at": "2026-12-16 10:00:00",
        },
        {
            "artifact_id": "art-opb-2", "model_name": "opb_arm_prior", "version": "v2", "candidate_type": "opb_arm_prior_refresh",
            "state": "approved", "artifact_path": "gcs://models/opb-2.json", "metadata_path": "gcs://models/opb-2.meta.json",
            "training_run_id": "tr-opb-1", "checksum": _h64("3"), "source_run_date": "2026-12-16",
            "offline_gate_status": "pass", "live_gate_status": "pass", "promotion_decision": "promote",
            "approval_state": "approved", "created_at": "2026-12-16 10:00:00", "updated_at": "2026-12-16 10:00:00",
        },
        {
            "artifact_id": "art-oof-1", "model_name": "LightGBM", "version": "v-oof", "candidate_type": "oof_full_fit_release",
            "state": "approved", "artifact_path": "gcs://models/oof-1.pkl", "metadata_path": "gcs://models/oof-1.json",
            "training_run_id": "active8_oof:cohort-001", "checksum": _h64("4"), "source_run_date": "2026-12-16",
            "offline_gate_status": "pass", "live_gate_status": "pass", "promotion_decision": "promote",
            "approval_state": "approved", "created_at": "2026-12-16 11:00:00", "updated_at": "2026-12-16 11:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_cohorts", [
        {
            "cohort_id": "cohort-001", "generation_mode": "purged_oof", "status": "ready",
            "target_semantic_version": "net_ret_v2", "score_semantic_version": "rank_v2",
            "model_set_signature": "sig-active8", "expected_models": 8, "expected_folds": 2,
            "completed_folds": 2, "prediction_rows": 100, "prediction_dates": 5,
            "artifact_manifest_path": "walk_forward/oof_cohorts/cohort-001/manifest.json",
            "artifact_manifest_checksum": _h64("c"), "prediction_storage_mode": "gcs_indexed_v1",
            "created_at": "2026-12-10 00:00:00", "ready_at": "2026-12-10 01:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_fold_artifacts", [
        {
            "cohort_id": "cohort-001", "fold_id": "f1", "source_cohort_id": "cohort-001",
            "source_manifest_checksum": _h64("c"), "model_name": "LightGBM",
            "artifact_path": "walk_forward/oof_cohorts/cohort-001/f1.parquet",
            "artifact_checksum": _h64("f"), "artifact_rows": 50, "prediction_dates": 5,
            "train_start": "2025-01-01", "train_end": "2026-06-30",
            "test_start": "2026-07-01", "test_end": "2026-12-01",
            "target_semantic_version": "net_ret_v2", "score_semantic_version": "rank_v2",
            "created_at": "2026-12-10 00:30:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_materialized_artifacts", [
        {
            "cohort_id": "cohort-001", "artifact_kind": "allocator_ev_snapshots",
            "format_version": "active8-oof-materialized-jsonl-gzip-v1", "artifact_path": "gcs://mat/c1.jsonl.gz",
            "artifact_checksum": _h64("m"), "source_manifest_checksum": _h64("c"),
            "row_count": 50, "date_count": 5, "compressed_bytes": 1024, "uncompressed_bytes": 4096,
            "min_date": "2026-07-01", "max_date": "2026-12-01",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_freshness_sla", [
        {
            "decision_key": "dk-daily-20261218", "task": "oof_prep", "run_date": "2026-12-18", "run_id": "r-1",
            "cadence_kind": "daily", "artifact_id": "a-1", "business_date": "2026-12-18", "status": "fresh",
            "callback_status": "sent", "expected_max_date": "2026-12-18", "effective_max_date": "2026-12-18",
            "reason": "ok", "latest_oof_date": "2026-12-18", "required_date": "2026-12-18", "cohort_id": "cohort-001",
            "manifest_checksum": _h64("c"), "alert_state": "none", "observed_at": "2026-12-18 15:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_artifacts_v1", [
        {
            "artifact_id": "ens-prod-1", "cohort_id": "cohort-001", "training_run_id": "tr-001",
            "knowledge_cutoff_date": "2026-12-18", "schema_version": "active8-oof-ensemble-serving-artifact-v1",
            "payload_json": '{"weights":{"LightGBM":1.0},"members":["art-lgb-v1"]}',
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("b"),
            "validation_decision": "PASS", "validation_json": '{"ok":true}',
            "archive_uri": "gcs://ens/ens-prod-1.json", "state": "production", "production_effect": 1,
            "created_at": "2026-12-18 12:00:00", "updated_at": "2026-12-18 12:00:00",
        },
        {
            "artifact_id": "ens-cand-1", "cohort_id": "cohort-001", "training_run_id": "tr-002",
            "knowledge_cutoff_date": "2026-12-18", "schema_version": "active8-oof-ensemble-serving-artifact-v1",
            "payload_json": '{"weights":{"LightGBM":0.8},"members":["art-lgb-v1"]}',
            "payload_checksum": _h64("9"), "base_artifact_set_checksum": _h64("b"),
            "validation_decision": "PASS", "validation_json": '{"ok":true}',
            "archive_uri": "gcs://ens/ens-cand-1.json", "state": "candidate", "production_effect": 0,
            "created_at": "2026-12-18 12:30:00", "updated_at": "2026-12-18 12:30:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_pointer_v1", [
        {
            "singleton_id": 1, "artifact_id": "ens-prod-1", "cohort_id": "cohort-001",
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("b"),
            "promoted_at": "2026-12-18 12:05:00", "promotion_reason": "auto",
            "promotion_evidence_json": '{"ok":true}',
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "predictions", [
        {
            "id": 1, "stock_id": 101, "model_name": "LightGBM", "prediction_date": "2026-12-18",
            "generated_at": "2026-12-18 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.72, "direction_correct": 1,
            "actual_return_pct": 0.035, "price_error_pct": 0.012, "trade_pnl_pct": 0.031,
            "trade_pnl_r": 1.4, "trade_outcome": "hit_target1", "max_favorable_pct": 0.05,
            "max_adverse_pct": -0.01, "market_risk_level": "green",
            "verification_label_schema_version": "net_ret_v2",
            "verification_label_entry_price": 1000.0,
            "verification_label_end_date": "2026-12-23",
            "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({
                "rank_score": 0.85,
                "signal_raw": 0.62,
                "model_signal": {
                    "artifact_version": "v1",
                    "target_semantic_version": "net_ret_v2",
                    "artifact_id": "art-lgb-v1",
                    "artifact_checksum": _h64("1"),
                },
                "stock_meta": {"market_segment": "TWSE"},
            }),
        },
        {
            "id": 2, "stock_id": 102, "model_name": "ensemble", "prediction_date": "2026-12-18",
            "generated_at": "2026-12-18 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.65, "direction_correct": 1,
            "actual_return_pct": 0.02, "price_error_pct": 0.02, "trade_pnl_pct": -0.01,
            "trade_pnl_r": -0.5, "trade_outcome": "hit_stop", "max_favorable_pct": 0.01,
            "max_adverse_pct": -0.02, "market_risk_level": "red",
            "verification_label_schema_version": "net_ret_v2",
            "verification_label_entry_price": 180.0,
            "verification_label_end_date": "2026-12-23",
            "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"signal_strength": 0.78, "rank_score": 0.74, "structure_detail": {"ok": 1}, "markov_switching": {"p": 0.8}, "s12_trade_ev": {"ev": 0.02}, "model_signal": {"artifact_version": "v1"}}),
        },
        {
            "id": 3, "stock_id": 101, "model_name": "ensemble", "prediction_date": "2026-12-17",
            "generated_at": "2026-12-18 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.55, "direction_correct": 0,
            "actual_return_pct": -0.01, "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"structure_detail": {"ok": 2}, "markov_switching": {"p": 0.6}, "s12_trade_ev": {"ev": 0.01}}),
        },
        {
            "id": 4, "stock_id": 101, "model_name": "ensemble", "prediction_date": "2026-12-17",
            "generated_at": "2026-12-17 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.61, "direction_correct": 1,
            "actual_return_pct": 0.025, "trade_pnl_pct": 0.022, "trade_pnl_r": 1.1,
            "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"structure_detail": {"ok": 3}, "markov_switching": {"p": 0.7}, "s12_trade_ev": {"ev": 0.03}}),
        },
        {
            "id": 5, "stock_id": 102, "model_name": "MarkovSwitching", "prediction_date": "2026-12-17",
            "generated_at": "2026-12-17 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.60, "direction_correct": 1,
            "actual_return_pct": 0.015, "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"overlay": "bull", "prob": 0.7}),
        },
        {
            "id": 6, "stock_id": 102, "model_name": "market_structure_v1", "prediction_date": "2026-12-17",
            "generated_at": "2026-12-17 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "hold", "direction_accuracy": 0.52, "direction_correct": 0,
            "actual_return_pct": -0.005, "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"regime": "bear", "score": 0.45}),
        },
        {
            "id": 7, "stock_id": 101, "model_name": "s12_replay", "prediction_date": "2026-12-16",
            "generated_at": "2026-12-16 14:00:00", "verified_at": "2026-12-18 16:00:00",
            "trade_signal": "buy", "direction_accuracy": 0.70, "direction_correct": 1,
            "actual_return_pct": 0.04, "trade_pnl_pct": 0.035, "verification_label_known_date": "2026-12-18",
            "forecast_data": json.dumps({"signal_strength": 0.9}),
        },
    ])

    # GA shadow tables
    _seed_rows(scon, pg_conn, "learning", "ga_optimizer_shadow_candidates_v1", [
        {
            "shadow_id": "sh-1", "candidate_registry_id": "reg-1", "ga_candidate_id": "ga-1",
            "status": "ACTIVE", "candidate_config_json": '{"k":1}', "candidate_config_checksum": _sha("1"),
            "baseline_config_json": '{"k":0}', "baseline_config_checksum": _sha("0"),
            "production_effect": 0, "created_at": "2026-12-15 10:00:00", "updated_at": "2026-12-15 10:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "ga_optimizer_shadow_daily_evidence_v1", [
        {
            "evidence_id": "ev-sh-1", "shadow_id": "sh-1", "business_date": "2026-12-17",
            "snapshot_id": "snap-1", "snapshot_checksum": _h64("s"), "snapshot_business_date": "2026-12-17",
            "replay_start_date": "2026-11-01", "replay_end_date": "2026-12-17",
            "candidate_total_return": 0.05, "baseline_total_return": 0.03, "paired_return_delta": 0.02,
            "candidate_total_trades": 10, "baseline_total_trades": 10, "walk_forward_pass": 1,
            "gate_decision": "PASS", "execution_parity_decision": "PASS",
            "evidence_json": '{"ok":true}', "evidence_checksum": _sha("e"), "production_effect": 0,
        },
    ])

    # L4 OPB arm replay runs
    _seed_rows(scon, pg_conn, "learning", "l4_opb_arm_replay_runs_v1", [
        {
            "business_date": "2026-12-17", "execution_id": "exec-0", "schema_version": "l4-opb-arm-replay-run-v1",
            "status": "ok", "complete": 1, "progress": 100, "context_identity": "ctx-1",
        },
    ])

    # Paired NAV tables
    _seed_rows(scon, pg_conn, "learning", "paired_nav_frozen_manifests_v1", [
        {
            "snapshot_id": _h64("a"), "snapshot_kind": "allocation_pair", "signal_date": "2026-12-18",
            "part_count": 2, "prospective": 1, "payload_checksum": _h64("a"),
            "payload_json": json.dumps({"pair_id": "pair-1", "parent_snapshot_id": _h64("b")}),
        },
        {
            "snapshot_id": _h64("b"), "snapshot_kind": "allocation_context", "signal_date": "2026-12-18",
            "part_count": 1, "prospective": 1, "payload_checksum": _h64("b"),
            "payload_json": json.dumps({"context": "ok"}),
        },
        {
            "snapshot_id": "plan-001", "snapshot_kind": "execution_pair", "signal_date": "2026-12-18",
            "part_count": 1, "prospective": 1, "payload_checksum": _h64("d"),
            "payload_json": json.dumps({"plan_id": "plan-001"}),
        },
    ])
    orphan_sid = _h64("9")
    _seed_rows(scon, pg_conn, "learning", "paired_nav_frozen_parts_v1", [
        {"snapshot_id": orphan_sid, "part_no": 0, "payload_text": '{"p":0}'},
        {"snapshot_id": orphan_sid, "part_no": 1, "payload_text": '{"p":1}'},
        {"snapshot_id": orphan_sid, "part_no": 2, "payload_text": '{"p":2}'},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_daily_journal_v1", [
        {
            "pair_id": "pair-1", "session_date": "2026-12-17", "snapshot_id": "j-snap-1", "payload_checksum": _h64("7"),
            "payload_json": json.dumps({
                "net_return_delta": 0.012,
                "candidate_net_return": 0.025,
                "baseline_net_return": 0.013,
                "candidate_gross_return": 0.027,
                "baseline_gross_return": 0.014,
                "candidate_nav": 1.025,
                "baseline_nav": 1.013,
                "candidate_cost_bps": 10.0,
                "baseline_cost_bps": 10.0,
                "candidate_turnover": 0.2,
                "baseline_turnover": 0.2,
                "candidate_position_count": 5,
                "baseline_position_count": 5,
                "overlap_weight": 0.6,
                "parity_status": "pass",
                "execution_parity_status": "pass",
                "receipt_verified": True,
                "candidate_drawdown": -0.01,
                "baseline_drawdown": -0.02,
            }),
        },
        {
            "pair_id": "pair-1", "session_date": "2026-12-18", "snapshot_id": "j-snap-2", "payload_checksum": _h64("8"),
            "payload_json": json.dumps({
                "net_return_delta": None,
                "parity_status": "pending",
                "receipt_verified": False,
            }),
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_lifecycle_closures_v1", [
        {
            "pair_id": "pair-old", "successor_pair_id": "pair-1",
            "final_session_date": "2026-12-16", "transition_signal_date": "2026-12-17",
            "payload_json": '{"reason":"roll"}', "payload_checksum": _h64("6"),
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_review_records_v1", [
        {
            "record_id": "rev-1", "record_kind": "protocol", "family_id": "", "review_id": "",
            "part_count": 2, "payload_checksum": _h64("5"), "created_at": "2026-12-18 10:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_review_parts_v1", [
        {"record_id": "rev-1", "part_no": 0, "payload_text": '{"part":0}'},
        {"record_id": "rev-1", "part_no": 1, "payload_text": '{"part":1}'},
    ])

    # S12 replay tables
    _seed_rows(scon, pg_conn, "learning", "s12_replay_trade_outcomes", [
        {
            "id": 1, "signal_date": "2026-12-16", "trade_date": "2026-12-17", "entry_date": "2026-12-17", "exit_date": "2026-12-18",
            "symbol": "2330", "market": "TWSE", "source": "s12_multisession_structure_replay_v3", "sample_eligible": 1,
            "engine_signature": "eng-v1", "is_hit": 1, "net_return": 0.032, "pnl_pct": 0.032,
            "cost_bps": 15.0, "detail_json": json.dumps({"schema_version": "s12-replay-trade-outcome-v3", "observation_kind": "executed", "replay_diagnostics": {"outcome_known_date": "2026-12-17", "replay_engine_signature": "eng-v1"}, "regime": "bull", "score": 0.8}),
        },
        {
            "id": 2, "signal_date": "2026-12-16", "trade_date": "2026-12-17", "entry_date": "2026-12-17", "exit_date": "2026-12-18",
            "symbol": "2317", "market": "TWSE", "source": "s12_multisession_structure_replay_v3", "sample_eligible": 1,
            "engine_signature": "eng-v1", "is_hit": 0, "net_return": -0.011, "pnl_pct": -0.011,
            "cost_bps": 15.0, "detail_json": json.dumps({"schema_version": "s12-replay-trade-outcome-v3", "observation_kind": "executed", "replay_diagnostics": {"outcome_known_date": "2026-12-17", "replay_engine_signature": "eng-v1"}, "regime": "neutral", "score": 0.5}),
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_structure_snapshots", [
        {"id": 1, "trade_date": "2026-12-18", "symbol": "2330", "source": "s12_intraday_structure_v1", "side": "long", "state": "ready", "ready": 1, "invalidated": 0, "updated_at": "2026-12-18 15:00:00"},
        {"id": 2, "trade_date": "2026-12-18", "symbol": "2317", "source": "s12_intraday_structure_v1", "side": "long", "state": "ready", "ready": 1, "invalidated": 0, "updated_at": "2026-12-18 15:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "learning_retention_releases_v1", [
        {"artifact_id": "s12-cold-1", "dataset_id": "s12_replay_trade_outcomes", "checksum": _h64("k"), "row_count": 10},
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_replay_cold_batches_v1", [
        {"artifact_id": "s12-cold-1", "source_checksum": _h64("k"), "engine_signature": "eng-v1", "row_count": 10, "projection_bytes": 1024, "cost_bps": 15.0},
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_replay_cold_rewards_v1", [
        {"artifact_id": "s12-cold-1", "signal_date": "2026-12-10", "outcome_known_date": "2026-12-12", "engine_signature": "eng-v1", "samples": 4, "hits": 3, "reward_sum": 0.09},
    ])

    # Entry model replay reports (2 tied created_at rows for tie-breaker verification!)
    _seed_rows(scon, pg_conn, "learning", "entry_model_replay_reports", [
        {"report_id": "rep-1", "version": "v1", "start_date": "2026-08-01", "end_date": "2026-08-15", "loaded_cases": 10, "decision": "observe_only", "passed": 0, "created_at": "2026-12-18 12:00:00"},
        {"report_id": "rep-2", "version": "v1", "start_date": "2026-08-01", "end_date": "2026-08-15", "loaded_cases": 12, "decision": "promote_candidate", "passed": 1, "created_at": "2026-12-18 12:00:00"},
    ])

    # Strategy / selection reference / evening chain / neutral relabel tables
    summary_ver = "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2"
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_gap_dispositions_v1", [
        {"signal_date": "2026-11-01", "status": "excluded_missing_source", "reason": "holiday_missing", "approval_ref": "apr-1", "evidence_ref": "ev-1", "evidence_sha256": _h64("4")},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_production_policy_history_v1", [
        {"policy_id": "pol-1", "knowledge_cutoff_date": "2026-12-18", "checksum": _h64("p"), "status": "active", "source_contract": "sc-v1"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_spec_registry", [
        {"strategy_id": "strat_alpha", "version": "v1", "name": "Alpha", "status": "active", "owner": "core", "alpha_bucket": "momentum", "family_id": "fam1", "variant_id": "var1", "owner_type": "production", "promotion_status": "promoted", "supported_regimes_json": '["bull"]', "thesis": "t", "target_horizon_days": 5, "spec_json": '{"k":1}'},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_learning_daily_stats", [
        {
            "date": "2026-12-18",
            "strategy_id": "strat_alpha",
            "strategy_version": "v1",
            "decisions": 2,
            "evaluable_decisions": 2,
            "unavailable_decisions": 0,
            "matched": 1,
            "decision_contract_version": "strategy-evaluation-v2",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_rebuild_runs_v5", [
        {
            "signal_date": "2026-12-18", "status": "success", "producer_run_id": "run-20261218",
            "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "evaluation_contract_version": "strategy-evaluation-v2",
            "source_reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "production_policy_id": "pol-1", "production_policy_knowledge_cutoff_date": "2026-12-18",
            "production_policy_checksum": _h64("p"), "production_policy_source_contract": "sc-v1",
        },
        {
            "signal_date": "2026-12-17", "status": "success", "producer_run_id": "run-20261217",
            "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "evaluation_contract_version": "strategy-evaluation-v2",
            "source_reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "production_policy_id": "pol-1", "production_policy_knowledge_cutoff_date": "2026-12-18",
            "production_policy_checksum": _h64("p"), "production_policy_source_contract": "sc-v1",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_runs_v4", [
        {
            "producer_run_id": "run-20261218", "signal_date": "2026-12-18", "status": "ready",
            "reference_candidate_count": 2, "strategy_count": 1, "expected_cell_count": 2, "persisted_cell_count": 2,
            "strategy_registry_checksum": _h64("r"), "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "payload_checksum": _h64("x"), "promotion_attempt_id": "att-0",
            "summary_version": summary_ver, "summary_matrix_rows": 2, "summary_contract_rows": 2,
            "summary_evaluable_rows": 2, "summary_matched_rows": 1, "summary_threshold_evidence_rows": 1,
            "summary_challenger_projection_rows": 2, "summary_projected_threshold_rows": 1,
            "updated_at": "2026-12-18 15:00:00",
        },
        {
            "producer_run_id": "run-20261217", "signal_date": "2026-12-17", "status": "ready",
            "reference_candidate_count": 1, "strategy_count": 1, "expected_cell_count": 1, "persisted_cell_count": 1,
            "strategy_registry_checksum": _h64("r"), "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "payload_checksum": _h64("y"), "promotion_attempt_id": "att-prev",
            "summary_version": None, "summary_matrix_rows": 0, "summary_contract_rows": 0,
            "updated_at": "2026-12-17 15:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "selection_reference_snapshots_v1", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218",
            "stock_id": 101, "name": "TSMC", "market_segment": "TWSE", "sector": "Semiconductors",
            "hard_gate_passed": 1, "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 1,
            "ml_selected": 1, "l4_selected": 1, "ev_owner_available": 1, "allocation_selected": 1,
            "reference_source": "native", "strategy_matrix_status": "ready",
            "ml_evaluated": 1, "l4_feature_available": 1, "l4_production_eligible": 1,
            "fusion_feature_available": 1, "primary_expected_return_available": 1,
            "pending_buy_eligible": 1, "pending_buy_candidate": 1,
            "feature_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "strategy_labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "strategy_challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "evidence_artifact_id": "art-scr-20261218",
            "decision_evidence_reconciled_at": "2026-12-18 15:05:00",
            "strategy_router_version": "router-v1", "strategy_router_score": 0.82,
            "strategy_challenger_route_version": "ch-v1", "strategy_challenger_route_score": 0.79,
        },
        {
            "signal_date": "2026-12-18", "symbol": "2317", "producer_run_id": "run-20261218",
            "stock_id": 102, "name": "HonHai", "market_segment": "TWSE", "sector": "Electronics",
            "hard_gate_passed": 1, "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 0,
            "ml_selected": 0, "l4_selected": 0, "ev_owner_available": 1, "allocation_selected": 0,
            "reference_source": "native", "strategy_matrix_status": "ready",
            "ml_evaluated": 1, "l4_feature_available": 1, "l4_production_eligible": 0,
            "fusion_feature_available": 1, "primary_expected_return_available": 1,
            "pending_buy_eligible": 1, "pending_buy_candidate": 0,
            "feature_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "strategy_labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "strategy_challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "evidence_artifact_id": "art-scr-20261218",
            "decision_evidence_reconciled_at": "2026-12-18 15:05:00",
        },
        {
            "signal_date": "2026-12-17", "symbol": "2330", "producer_run_id": "run-20261217",
            "stock_id": 101, "name": "TSMC", "market_segment": "TWSE", "sector": "Semiconductors",
            "hard_gate_passed": 1, "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 1,
            "ml_selected": 1, "l4_selected": 1, "ev_owner_available": 1, "allocation_selected": 1,
            "reference_source": "native", "strategy_matrix_status": "ready",
            "ml_evaluated": 1, "l4_feature_available": 1, "l4_production_eligible": 1,
            "fusion_feature_available": 1, "primary_expected_return_available": 1,
            "pending_buy_eligible": 1, "pending_buy_candidate": 1,
            "feature_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "strategy_labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "strategy_challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_v4", [
        {
            "signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1,
            "strategy_hit": 1, "evaluable": 1, "evaluability_status": "EVALUABLE",
            "pre_regime_setup_hit": 1, "regime_eligible": 1, "counterfactual_production_effect": 0,
            "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "affinity_evidence_count": 3, "match_score": 0.85,
        },
        {
            "signal_date": "2026-12-18", "symbol": "2317", "producer_run_id": "run-20261218",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1,
            "strategy_hit": 0, "evaluable": 1, "evaluability_status": "EVALUABLE",
            "pre_regime_setup_hit": 0, "regime_eligible": 1, "counterfactual_production_effect": 0,
            "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "affinity_evidence_count": 0, "match_score": 0.40,
        },
        {
            "signal_date": "2026-12-17", "symbol": "2330", "producer_run_id": "run-20261217",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1,
            "strategy_hit": 1, "evaluable": 1, "evaluability_status": "EVALUABLE",
            "pre_regime_setup_hit": 1, "regime_eligible": 1, "counterfactual_production_effect": 0,
            "labeler_version": "strategy-labeler-v4-neutral-eligible-v2",
            "strategy_registry_checksum": _h64("r"),
            "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence",
            "challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "affinity_evidence_count": 2, "match_score": 0.81,
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_redundancy_artifacts_v1", [
        {"artifact_id": "sra-1", "as_of_date": "2026-12-18", "status": "pass", "source_contract": "sc-v1", "strategy_count": 1, "paired_date_count": 5, "edge_count": 0, "graph_json": "{}", "evidence_artifact_id": "ev-sra-1", "created_at": "2026-12-18 15:10:00"},
        {"artifact_id": "sra-2", "as_of_date": "2026-12-18", "status": "fail", "source_contract": "sc-v1", "strategy_count": 1, "paired_date_count": 5, "edge_count": 0, "graph_json": "{}", "evidence_artifact_id": "ev-sra-2", "created_at": "2026-12-18 15:10:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_labels_v1", [
        {"stock_id": 101, "price_date": "2026-12-17", "projection_version": "ph-v1", "entry_date": "2026-12-18", "exit_date": "2026-12-23", "outcome_known_date": "2026-12-23", "entry_raw_open": 1000.0, "exit_raw_close": 1030.0, "entry_adjustment_factor": 1.0, "exit_adjustment_factor": 1.0},
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_labels_v4", [
        {"signal_date": "2026-12-17", "symbol": "2330", "label_schema_version": "cls-v4", "producer_run_id": "run-20261217", "reference_contract_version": "selection-reference-snapshot-v4-regime-veto-evidence", "adjustment_source": "finlab", "benchmark_scope": "sector", "entry_date": "2026-12-18", "exit_date": "2026-12-23", "outcome_known_date": "2026-12-23"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_decision_log", [
        {
            "decision_id": "dec-2330-1", "date": "2026-12-18", "symbol": "2330", "name": "TSMC",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "matched": 1, "match_score": 0.85, "reason_code": "matched",
            "context_json": '{"k":1}',
            "evidence_json": json.dumps({"nested": {"keep": 42, "drop_me": "bye", "override": 1}, "outer_keep": "yes"}),
            "evaluable": 1, "evaluability_status": "EVALUABLE",
            "evaluation_contract_version": "strategy-evaluation-v2",
        },
        {
            "decision_id": "dec-2317-badjson", "date": "2026-12-18", "symbol": "2317", "name": "HonHai",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "matched": 0, "match_score": 0.40, "reason_code": "unmatched",
            "context_json": '{"k":2}', "evidence_json": "{not-valid-json",
            "evaluable": 1, "evaluability_status": "EVALUABLE",
            "evaluation_contract_version": "strategy-evaluation-v2",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_reward_ledger", [
        {
            "reward_id": "rew-1", "decision_id": "dec-2330-1", "signal_date": "2026-12-18", "symbol": "2330",
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "outcome_known_date": "2026-12-23",
            "selection_contract_version": "selection-reference-snapshot-v3",
            "date_start": "2026-12-01", "date_end": "2026-12-17", "samples": 5, "hit_rate": 0.6,
            "avg_return_pct": 0.03, "reward_sum": 0.15, "market_segment": "TWSE", "regime": "bull",
            "net_return": 0.03, "excess_return": 0.015, "is_hit": 1, "evaluable": 1,
            "updated_at": "2026-12-18 15:00:00",
        },
    ])
    _seed_rows(scon, pg_conn, "learning", "signal_strength_bucket_daily_v1", [
        {"prediction_date": "2026-12-17", "bucket_scheme": "decile_v1", "bucket": "B1", "day_rows": 10, "n_total": 5, "n_matured": 4, "mean_return": 0.02},
    ])


class TestP1LearningB3ParityLive(unittest.TestCase):
    scon: sqlite3.Connection
    pg_conn: Any
    pg_dsn: str
    runner: DualDbParityRunner
    executed_keys: set[str]
    executed_variants: set[str]

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.pg_dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.pg_dsn)
        cls.scon = _bootstrap_all_five_domains(cls.pg_conn)
        _seed_fixtures(cls.scon, cls.pg_conn)
        cls.runner = DualDbParityRunner(cls.scon, cls.pg_conn)
        cls.executed_keys = set()
        cls.executed_variants = set()

    def tearDown(self) -> None:
        if getattr(self, "pg_conn", None) is not None:
            self.pg_conn.rollback()

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, "scon", None) is not None:
            cls.scon.close()
        if getattr(cls, "pg_conn", None) is not None:
            cls.pg_conn.close()

    def _run(
        self,
        key: str,
        params: tuple[Any, ...] = (),
        *,
        is_variant: bool = False,
        ordered: bool = True,
        allow_empty: bool = False,
        verify_table: str | None = None,
        verify_order_by: str | None = None,
        clock_columns: tuple[str, ...] = (),
        json_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        case_suffix: str = "",
        positional_columns: tuple[str, ...] = (),
    ) -> None:
        spec = VARIANTS[key] if is_variant else CATALOG[key]
        if is_variant:
            self.executed_variants.add(key)
        else:
            self.executed_keys.add(key)

        if positional_columns:
            s_cols, s_rows, _ = self.runner._run_sqlite(spec.d1_sql, params)
            p_cols, p_rows, _ = self.runner._run_pg(spec.pg_sql, params)
            rep = compare_result_sets(
                f"{key}{case_suffix}",
                list(positional_columns),
                s_rows,
                list(positional_columns),
                p_rows,
                ordered=ordered,
                allow_empty=allow_empty,
                clock_columns=clock_columns,
                json_columns=json_columns,
                aggregate_float_columns=aggregate_float_columns,
            )
            self.assertTrue(rep.ok, f"Parity FAILED for {key}{case_suffix}:\n{json.dumps(rep.to_dict(), indent=2)}")
            return

        verify_d1_sql: str | None = None
        verify_pg_sql: str | None = None
        if verify_table is not None:
            v_dom = spec.domain if spec.domain in SCHEMAS and verify_table in SCHEMAS[spec.domain].tables else "learning"
            tbl = SCHEMAS[v_dom].tables[verify_table]
            all_cols = ", ".join(c.name for c in tbl.columns)
            pk_cols = [c.name for c in sorted(tbl.columns, key=lambda c: c.pk_order) if c.pk_order > 0]
            order_clause = verify_order_by or (", ".join(f"{pk} ASC" for pk in pk_cols) if pk_cols else "1")
            verify_d1_sql = f"SELECT {all_cols} FROM {verify_table} ORDER BY {order_clause}"
            verify_pg_sql = f"SELECT {all_cols} FROM {v_dom}.{verify_table} ORDER BY {order_clause}"

        case = ParityCase(
            case_id=f"{key}{case_suffix}",
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=verify_d1_sql,
            verify_pg_sql=verify_pg_sql,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
        )
        rep = self.runner.run_case(case)
        self.assertTrue(rep.ok, f"Parity FAILED for {key}{case_suffix}:\n{json.dumps(rep.to_dict(), indent=2)}")

    def _assert_guard_abort(self, key: str, params: tuple[Any, ...], expected_pg_token: str) -> None:
        spec = CATALOG[key]
        with self.assertRaises(Exception) as s_exc:
            self.runner._run_sqlite(spec.d1_sql, params)
        self.assertTrue(
            "malformed JSON" in str(s_exc.exception) or expected_pg_token in str(s_exc.exception),
            f"Unexpected SQLite guard error: {s_exc.exception}",
        )
        with self.assertRaises(Exception) as p_exc:
            self.runner._run_pg(spec.pg_sql, params)
        self.pg_conn.rollback()
        self.assertIn(expected_pg_token, str(p_exc.exception))

    # ------------------------------------------------------------------
    # 1. All 14 Controller Python files (62 inventory statements + 4 variants)
    # ------------------------------------------------------------------

    def test_01_python_files_parity(self) -> None:
        # 1. model_pool.py (7 + 2 variants)
        self._run(
            "learning:read:92af68e272502056",
            ("net_ret_v2", "net_ret_v2", "net_ret_v2", "net_ret_v2", "LightGBM", "ensemble", "2026-12-18", "2026-12-19", "2026-12-18", "2026-12-18", "2026-12-18", "-30 days"),
            ordered=False,
        )
        self._run(
            "learning:variant:model_pool_weekly_ic_open_ended",
            ("net_ret_v2", "net_ret_v2", "net_ret_v2", "net_ret_v2", "LightGBM", "ensemble", "2026-12-18", "2026-12-18", "2026-12-18", "-30 days"),
            is_variant=True,
            ordered=False,
        )
        self._run(
            "learning:variant:model_pool_weekly_ic_bounded_no_run_date",
            ("net_ret_v2", "net_ret_v2", "net_ret_v2", "net_ret_v2", "LightGBM", "ensemble", "MarkovSwitching", "2026-12-17", "2026-12-19", "2026-12-18", "2026-12-18", "-30 days"),
            is_variant=True,
            ordered=False,
        )
        self._run("learning:read:c140628f49d21bb0", ("2026-12-18", "2026-12-19", "LightGBM", "2026-12-18", "v1"))
        self._run("learning:read:16c0920b0ff301f1", ("LightGBM", "v1"))
        self._run("learning:read:316a49a72d97a324", ("tr-001",))
        self._run("learning:read:7bd460017756cc4c", ("ens-prod-1", _h64("e"), "tr-001"))
        self._run("learning:read:20c1429e4ffa40a4", ("tr-001",))
        self._run("learning:read:ce35b7605cf65eeb")

        # 2. opb_arm_prior.py (2)
        self._run("learning:read:e3715f17be519cb8", ("art-opb-1",))
        self._run("learning:read:7b67f6cfe9de7b23", ("opb_arm_prior", "tr-opb-1"))

        # 3. allocator_ev_fusion_artifact_builder.py (3)
        self._run("learning:read:089027a03bccf055", ("cohort-001",))
        self._run("learning:read:472bede40fc6a62b", ("cohort-001",))
        self._run("core:read:aafd3108d72dd29e", (101, 102), ordered=False)

        # 4. ga_production_shadow_service.py (9)
        self._run("learning:read:7df507519464f78d")
        self._run(
            "learning:write:8259582ab7109735",
            ("run-ga-1", "sh-1", "2026-12-18", "RUNNING", "started", None, None, "2026-12-18 15:00:00"),
            verify_table="ga_optimizer_shadow_runs_v1",
            clock_columns=("updated_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:8259582ab7109735",
            ("run-ga-1", "sh-1", "2026-12-18", "ERROR", "failed", "boom", None, "2026-12-18 15:01:00"),
            verify_table="ga_optimizer_shadow_runs_v1",
            clock_columns=("updated_at",),
            case_suffix=":conflict_update",
        )
        self._run("learning:read:7f39c0874d77a0f9", ("sh-1", "2026-12-17"))
        self._run("learning:read:62b596f160ee8976", ("sh-1", "2026-12-17"))
        ev_params = (
            "ev-sh-2", "sh-1", "2026-12-18", "snap-2", _h64("s"), "2026-12-18",
            "2026-11-01", "2026-12-18",
            0.06, 0.04, 0.02,
            12, 12,
            1.5, 1.2,
            -0.02, -0.03,
            1, "PASS", "PASS",
            '{"ok":true}', _sha("f"), "run-ga-2",
        )
        self._run(
            "learning:write:48b4deea5e554539",
            ev_params,
            verify_table="ga_optimizer_shadow_daily_evidence_v1",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:eb5cb27d82315967",
            ("2026-12-18", "sh-1"),
            verify_table="ga_optimizer_shadow_candidates_v1",
            clock_columns=("updated_at",),
        )
        self._run(
            "learning:write:6a7a51bcbdb1d997",
            ("run-ga-2", "sh-1", "2026-12-18", "done", "ev-sh-2"),
            verify_table="ga_optimizer_shadow_runs_v1",
            clock_columns=("completed_at", "updated_at"),
        )
        self._run("learning:read:47aedb96063eb847", ("ev-sh-2",))
        self._run("learning:read:a3c7b30a3e07016c", ("sh-1",))

        # 5. l4_oof_lifecycle.py (11)
        self._run("learning:read:748729b6c06f491d", ("cohort-001",))
        self._run(
            "learning:write:0b788e27e3041ef5",
            ("cohort-new", "net_ret_v2", "rank_v2", "sig-new", 8, 2, "walk_forward/oof_cohorts/cohort-new/manifest.json", _h64("n")),
            verify_table="active8_oof_cohorts",
            clock_columns=("created_at",),
        )
        fold_params = (
            "cohort-new", "f1", "cohort-new", _h64("n"), "LightGBM",
            "walk_forward/oof_cohorts/cohort-new/f1.parquet", _h64("a"), 50, 5,
            "2025-01-01", "2026-06-30", "2026-07-01", "2026-12-01", "net_ret_v2", "rank_v2",
        )
        self._run(
            "learning:write:af1ddab5fbf37fb6",
            fold_params,
            verify_table="active8_oof_fold_artifacts",
            clock_columns=("created_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:af1ddab5fbf37fb6",
            fold_params,
            verify_table="active8_oof_fold_artifacts",
            clock_columns=("created_at",),
            case_suffix=":conflict_do_nothing",
        )
        self._run("learning:read:023509c68b7424be", ("cohort-new",))
        self._run(
            "learning:write:923c1b16b4db18ef",
            (50, 5, "cohort-new"),
            verify_table="active8_oof_cohorts",
            clock_columns=("ready_at",),
        )
        self._run("paper:read:b2c093ce4d5e5308")
        self._run("paper:read:8508d7895c194c72", ("2026-12-18",))
        self._run("paper:read:ad8a035e73a4a874", ("plan-001",))
        self._run("paper:read:babb2b8d1f9d21df", ("plan-001",))
        self._run("learning:read:11efa0a2d4b9c0b1", ("plan-001", "execution_pair"))
        self._run("ops:read:a88f388dc30e4246", ("2026-12-18", "l4_daily_plan"))

        # 6. l4_opb_replay_dispatch.py (4 + 2 variants)
        self._run("learning:read:8c409b0c7c450d65", ("2026-12-17", "ctx-1"))
        self._run("learning:read:09b7fe7f0f05fcc5", ("2026-12-17",))
        self._run("learning:read:1583eb012e4fe65e", ("2026-12-17",))
        base_opb = ("2026-12-18", "exec-13", "l4-opb-arm-replay-run-v1", "ok", 1, 100, "2026-12-18", "2026-12-18", "{}", "[]", "2026-12-18 15:00:00")
        self._run(
            "learning:write:f2fced9659958537",
            (*base_opb, '{"ws":1}', "ctx-13"),
            verify_table="l4_opb_arm_replay_runs_v1",
            case_suffix=":13cols_insert",
        )
        self._run(
            "learning:write:f2fced9659958537",
            (*base_opb, '{"ws":1}', "ctx-13"),
            verify_table="l4_opb_arm_replay_runs_v1",
            case_suffix=":13cols_conflict",
        )
        self._run(
            "learning:variant:l4_opb_replay_receipt_11cols",
            ("2026-12-18", "exec-11", "l4-opb-arm-replay-run-v1", "ok", 1, 100, "2026-12-18", "2026-12-18", "{}", "[]", "2026-12-18 15:00:00"),
            is_variant=True,
            verify_table="l4_opb_arm_replay_runs_v1",
        )
        self._run(
            "learning:variant:l4_opb_replay_receipt_12cols",
            ("2026-12-18", "exec-12", "l4-opb-arm-replay-run-v1", "ok", 1, 100, "2026-12-18", "2026-12-18", "{}", "[]", "2026-12-18 15:00:00", '{"ws":2}'),
            is_variant=True,
            verify_table="l4_opb_arm_replay_runs_v1",
        )

        # 7. market_structure_validation.py (1)
        self._run("learning:read:75cb320a637c8efd", (10,))

        # 8. oof_retention_policy.py (4)
        self._run(
            "learning:write:08d9b2b00f184508",
            ("cohort-001", "2026-12-18", "active8_oof", "legal", "ok", "v1", 10, 10, 0, "2026-12-18 15:00:00"),
            verify_table="active8_oof_date_eligibility",
            clock_columns=("updated_at",),
            case_suffix=":insert",
        )
        self._run(
            "learning:write:08d9b2b00f184508",
            ("cohort-001", "2026-12-18", "active8_oof", "illegal", "revoked", "v2", 10, 8, 2, "2026-12-18 15:05:00"),
            verify_table="active8_oof_date_eligibility",
            clock_columns=("updated_at",),
            case_suffix=":conflict_update",
        )
        self._run("learning:read:34fdcdf060b05149")
        self._run("learning:read:103a16c3bababa98", (json.dumps(["cohort-001"]),))
        self._run("ops:read:9f534fd35a8c1405", (json.dumps(["art-oof-1"]),))

        # 9. paired_nav_ev_selection.py (3)
        self._run("learning:read:f8aaf31aa3e57256", (_h64("b"),))
        self._run("learning:read:23c2fa740ba8c9f2", ("2026-12-18",))
        self._run("learning:read:50453a6dc4a05baa", (_h64("1"), "LightGBM"))

        # 10. paired_nav_l3_daily.py (1)
        self._run("learning:read:e913d4107801f9db", ("ens-prod-1", _h64("e")))

        # 11. paired_nav_orphan_archive.py (10)
        orphan_sid = _h64("9")
        self._run("learning:read:c99fe8911769aa11", (orphan_sid, -1))
        self._run("learning:read:d55c5ec667f9fee0", (orphan_sid,), allow_empty=True)
        self._run("learning:read:3ab6e942286a3924", (orphan_sid,))
        self._run("learning:read:e938e13a04791556", (orphan_sid,), allow_empty=True)
        self._run(
            "learning:write:2143e23fcf382de5",
            (orphan_sid, _h64("9"), "orphans/9.jsonl.gz", 128, 3, "2026-12-18 15:00:00", "2037-12-18 15:00:00", "apr-orphan-1"),
            verify_table="paired_nav_orphan_archives_v1",
        )
        self._run("learning:read:f1138cd661d0b0ff", (orphan_sid,))
        self._run("learning:read:52eb24fb02247faf", (orphan_sid,))
        self._run("learning:read:b022e094dc2844a7", (orphan_sid,))
        self._run(
            "learning:write:8dd651b55aacf1c0",
            (orphan_sid, 0, 2),
            verify_table="paired_nav_frozen_parts_v1",
        )
        self._run("learning:read:447c3bd2d6b5fabc", (orphan_sid, 0, 2))

        # 12. pit_daily_sources.py (2)
        self._run("learning:read:b435197fc33372d1", ("2026-12-18 23:59:59", "2026-12-18"))
        self._run("learning:read:96adc3373fdaae1e", ("art-lgb-v1", "art-opb-1"), ordered=False)

        # 13. s12_trade_ev_bootstrap.py (4)
        self._run("learning:read:79db5b96ba6f3b4b", ("2026-12-19", "2026-12-01", 10))
        self._run("core:read:856384929ebcd793", ("101", "102"), ordered=False)
        self._run("learning:read:c54c3db7bfeaa2a9", ("2026-12-19", "2026-12-01", 10))
        self._run("learning:read:72a7d749a1cff3c3", ("2026-12-18",))

        # 14. state_space_overlay_attribution.py (1)
        self._run("learning:read:8a7d2c2f50b1e6f9", (10,))

    # ------------------------------------------------------------------
    # 2. Worker TS support files #15-#23, #25-#27 (54 inventory statements + 3 variants)
    # ------------------------------------------------------------------

    def test_02_worker_support_files_parity(self) -> None:
        # 15. cadenceReadiness.ts (1)
        self._run("learning:read:08aafcb0fef5b5b9", ("oof_prep", "2026-12-18", "r-1"))

        # 16. entryModelReplay.ts (4 + 2 variants)
        self._run("core:read:d9a15eb1a112268c", ("2026-12-01", "2026-12-31", "2330", "2317", 1, 5, 10))
        self._run("core:variant:entry_model_replay_cases_unfiltered", ("2026-12-01", "2026-12-31", 10), is_variant=True)
        self._run("market:read:acae36d77bdf2022", (101, 102))
        self._run(
            "learning:write:3ddf6c736a1fd532",
            ("rep-3", "v1", "2026-08-01", "2026-08-15", 20, "promote_candidate", 1, "[]", "{}", "{}", "{}"),
            verify_table="entry_model_replay_reports",
            clock_columns=("created_at",),
        )
        self._run("learning:read:d071c5acc7dc5c42")

        # 17. eveningChainEvidenceClosure.ts (13 + 1 variant)
        self._run("ops:read:820ca46ae7c833ec", ("2026-12-16", "2026-12-18"))
        self._run("market:read:8029d6eecbb6888e", ("2026-12-15", "2026-12-18"))
        aff_ver = "strategy-threshold-margin-affinity-v2"
        self._run(
            "learning:read:47b246e5ee287d0d",
            ("2026-12-18", "run-20261218", "2026-12-17", "run-20261217", aff_ver, aff_ver, aff_ver),
        )
        self._run(
            "learning:variant:evening_chain_formal_frontier_3heads",
            ("2026-12-18", "run-20261218", "2026-12-17", "run-20261217", "2026-12-16", "run-20261216", aff_ver, aff_ver, aff_ver),
            is_variant=True,
        )
        self._run("ops:read:ad0c81eacb23c2ce", ("run-20261218",))
        ref_cv = "selection-reference-snapshot-v4-regime-veto-evidence"
        lbl_v = "strategy-labeler-v4-neutral-eligible-v2"
        self._run("learning:read:c4e085650748ec1a", (aff_ver, "2026-12-18", ref_cv, "run-20261218", ref_cv, lbl_v, "prior", "recon"))
        self._run("learning:read:252679c41bc783b6", (f"matrix-run-summary-v1|{aff_ver}", "run-20261218", "2026-12-18", ref_cv, lbl_v, "prior", "recon"))
        self._run("learning:read:0869c4c8132dc934", (aff_ver, aff_ver, "2026-12-18", "run-20261218", ref_cv, lbl_v, "prior", "recon"))
        self._run("learning:read:354c4b8a14d0035b", ("2026-12-18",))
        self._run("market:read:c351ee2dcfc2f66b", ("2026-12-18",))
        self._run("ops:read:e29b6d6a02dcda43", ("screener:2026-12-17:TW:production:market_screener",))
        self._run("learning:read:2d318161f03022c1", ("2026-12-17", "run-20261217", ref_cv, lbl_v, "prior", "recon", "legacy-cv", "legacy-lbl", "recon"))
        self._run("learning:read:ce98824d4121ba85", ("ph-v1", "ph-v1", "cls-v4", ref_cv, "finlab", "2026-12-17", ref_cv, "run-20261217", lbl_v))
        self._run("ops:read:ae7c6c3fb7330923", ("2026-12-17", "ph-v1"))

        # 18. historicalEvidenceExclusions.ts (1)
        self._run("learning:read:a16d84029b31fbf1", ("2026-10-01", "2026-12-31"))

        # 19. pairedNavJournalFrontier.ts (2 + negative abort!)
        self._run("learning:read:a0807141d5b568a9", ("pair-1", "pair-1"))
        good_frontier = json.dumps([{"pair_id": "pair-1", "accounted_sessions": 2, "last_session_date": "2026-12-18", "last_journal_checksum": _h64("8")}])
        bad_frontier = json.dumps([{"pair_id": "pair-1", "accounted_sessions": 1, "last_session_date": "2026-12-18", "last_journal_checksum": _h64("8")}])
        self._run("learning:read:291fa5d8c0d13cc4", (good_frontier,), positional_columns=("nav_journal_stable",))
        self._assert_guard_abort("learning:read:291fa5d8c0d13cc4", (bad_frontier,), "nav_promotion_journal_frontier_changed")

        # 20. pairedNavPromotionEvidence.ts (4)
        self._run("learning:read:bc6bc11ce315e806", ("rev-1",))
        self._run("learning:read:dbff13fc45c8a70b", ("rev-1",))
        self._run("learning:read:1cd66049e92beeea", ("art-lgb-v1", _h64("1")))
        self._run("learning:read:ef932b066bfa9351", (_h64("a"),))

        # 21. pairedNavReadModel.ts (3)
        self._run("learning:read:33ee7bd45bed637a", ("2026-12-18",))
        self._run("learning:read:4e752ba830e9a10e", ("2026-12-18",), aggregate_float_columns=("avg_delta", "cand_avg_cost_bps", "base_avg_cost_bps", "cand_avg_turnover", "base_avg_turnover", "avg_overlap"))
        self._run("learning:read:5243befab202386f", ("2026-12-18",))

        # 22. retentionPredictionColdStats.ts (1 — 3-scenario ON CONFLICT + GREATEST/LEAST NULL semantics!)
        # Scenario 1: Initial insert from prediction id=1 (trade_pnl_pct=0.031) & id=2 (trade_pnl_pct=-0.01)
        self._run(
            "learning:write:5b6934987ac87ee5",
            (json.dumps([1, 2]),),
            verify_table="prediction_cold_stats_v1",
            clock_columns=("updated_at",),
            case_suffix=":insert",
        )
        # Scenario 2: Conflict update with NULL trade_pnl_pct row (id=3) -> MUST preserve existing non-NULL t_max/t_min!
        self._run(
            "learning:write:5b6934987ac87ee5",
            (json.dumps([3]),),
            verify_table="prediction_cold_stats_v1",
            clock_columns=("updated_at",),
            case_suffix=":null_excluded_preserves_existing",
        )
        # Scenario 3: Conflict update with second LightGBM/ensemble row -> merges counts, sums, GREATEST(t_max), LEAST(t_min)
        _seed_rows(self.scon, self.pg_conn, "learning", "predictions", [
            {"id": 99, "stock_id": 101, "model_name": "LightGBM", "prediction_date": "2026-12-19", "trade_signal": "buy", "direction_correct": 1, "actual_return_pct": 0.08, "price_error_pct": 0.005, "trade_pnl_pct": 0.09, "trade_pnl_r": 2.5, "trade_outcome": "hit_target2", "max_favorable_pct": 0.10, "max_adverse_pct": -0.005, "market_risk_level": "green"},
        ])
        self._run(
            "learning:write:5b6934987ac87ee5",
            (json.dumps([99]),),
            verify_table="prediction_cold_stats_v1",
            clock_columns=("updated_at",),
            case_suffix=":conflict_merge_greatest_least",
        )

        # 23. s12ReplayRewardHistory.ts (3)
        self._run("learning:read:7023021f3c8fcc7e", (15.0, 15.0, 15.0, "2026-12-18", "eng-v1", "2026-12-18"), aggregate_float_columns=("reward_sum", "date_return"))
        self._run("learning:read:965b248c14676489", (15.0, 15.0), allow_empty=True)
        self._run(
            "learning:read:4c3fe89c92d035c1",
            (15.0, 15.0, 15.0, 15.0, 15.0, "2026-12-18", "eng-v1", "2026-12-18", "eng-v1", "2026-12-18", "2026-12-18", 15.0),
            aggregate_float_columns=("reward_sum", "date_return"),
        )

        # 25. signalStrengthBuckets.ts (7)
        self._run("learning:read:53497d87a610c83d", ("2026-12-18",))
        self._run(
            "learning:write:9c729f8c5479eea0",
            ("2026-12-18", "decile_v1", "B1", 5, 4, 3.0, 0.08, 0.002, 0.04, 0.001, 10, 0.003, "net_ret_v2", "2026-12-18 16:00:00"),
            verify_table="signal_strength_bucket_daily_v1",
            case_suffix=":insert",
        )
        self._run(
            "learning:write:9c729f8c5479eea0",
            ("2026-12-18", "decile_v1", "B1", 6, 5, 3.5, 0.10, 0.003, 0.05, 0.002, 12, 0.003, "net_ret_v2", "2026-12-18 16:05:00"),
            verify_table="signal_strength_bucket_daily_v1",
            case_suffix=":conflict_update",
        )
        self._run("learning:read:fa98e2d2a54d984f", ("decile_v1", "2026-12-17", "2026-12-18"))
        self._run("learning:read:31f2bc866bc12fb0", ("2026-12-18", "2026-12-17", "2026-12-18"))
        self._run("learning:read:916507848c023496", ("2026-12-17", "2026-12-18"))
        self._run("market:read:400cb9b9ea416754", ("2026-12-18", 3))
        self._run("market:read:4ee26aee060a6ea5", ("2026-12-15", "2026-12-18"))

        # 26. strategyNeutralRelabel.ts (14 — including floor buffer trading days + RFC 7396 recursive json_patch!)
        self._run("market:read:21e8e2abf4486d14", ("2026-12-15", "2026-12-19"))
        self._run("ops:read:108811ebddbecae1", ("screener:2026-12-18:TW:production:market_screener",))
        self._run("learning:read:1ecfde0ba61f33ac", ("2026-12-18", "run-20261218"))
        self._run("learning:read:e3003f47631b98d8", ("2026-12-18", "run-20261218", ""))
        self._run("learning:read:ce49ac8599a93f52", ("2026-12-18", "run-20261218", ""))
        self._run("learning:read:21e872f20dc9c385", ("2026-12-18", "run-20261218"), ordered=False)
        self._run("learning:read:f9d478593d0d3d1b", ("2026-12-18", "run-20261218", ""))
        self._run("learning:read:ff5d9174a1881d2b", ("2026-12-18", "run-20261218", "", "", "", 50))
        self._run("learning:read:f80592014a00f13a", ("2026-12-18", "run-20261218", "", "", "", 50))
        self._run("ops:read:81745bdcfcb53565", ("run-20261218", "2026-12-18"))
        self._run("learning:read:82174c1794c63f9a", ordered=False)
        self._run(
            "learning:write:0f85cae7a4ee294a",
            ("2026-12-18",),
            verify_table="strategy_evidence_rebuild_runs_v5",
            clock_columns=("updated_at",),
        )
        # First test invalid JSON fallback (dec-2317-badjson has "{not-valid-json") so all rows become valid JSON!
        self._run(
            "learning:write:d4f7c4d235e3ed5b",
            (1, "EVALUABLE", None, 1, 0.55, "relabelled_badjson", 0, "lbl-v1", "lbl-v2", 0, "run-relabel-1", "2026-12-18", "2317", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
            case_suffix=":invalid_json_fallback",
        )
        # RFC 7396 nested merge on valid JSON (preserveExistingStamp=0 AND nested object preservation!)
        self._run(
            "learning:write:d4f7c4d235e3ed5b",
            (1, "EVALUABLE", None, 1, 0.91, "relabelled", 0, "lbl-v1", "lbl-v2", 0, "run-relabel-1", "2026-12-18", "2330", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
            case_suffix=":rfc7396_nested_merge",
        )
        # Second update with preserveExistingStamp=1 preserves from_labeler/run_id while updating to_labeler!
        self._run(
            "learning:write:d4f7c4d235e3ed5b",
            (1, "EVALUABLE", None, 1, 0.93, "relabelled2", 1, "lbl-v2", "lbl-v3", 1, "run-relabel-2", "2026-12-18", "2330", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
            case_suffix=":rfc7396_preserve_stamp",
        )
        # Verify shallow `||` mutation turns RED against SQLite json_patch for nested merge!
        nested_patch = json.dumps({"nested": {"drop_me": None, "override": 99, "added": "ok"}})
        s_patched = self.scon.execute("SELECT json_patch(?, ?)", (json.dumps({"nested": {"keep": 42, "drop_me": "bye", "override": 1}, "outer_keep": "yes"}), nested_patch)).fetchall()
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT sv_compat.json_patch_jsonb(%s::jsonb, %s::jsonb)::text", (json.dumps({"nested": {"keep": 42, "drop_me": "bye", "override": 1}, "outer_keep": "yes"}), nested_patch))
            p_rfc = cur.fetchall()
            cur.execute("SELECT (%s::jsonb || %s::jsonb)::text", (json.dumps({"nested": {"keep": 42, "drop_me": "bye", "override": 1}, "outer_keep": "yes"}), nested_patch))
            p_shallow = cur.fetchall()
        self.assertTrue(compare_result_sets("rfc7396_deep", ["ev"], s_patched, ["ev"], p_rfc, json_columns=("ev",)).ok)
        self.assertFalse(compare_result_sets("shallow_concat_mutation", ["ev"], s_patched, ["ev"], p_shallow, json_columns=("ev",)).ok, "Mutation proof FAILED: shallow `||` MUST fail parity vs SQLite json_patch!")

        # Restore decision log row
        self._run(
            "learning:write:032bd6121e68a013",
            (1, "EVALUABLE", None, "strategy-evaluation-v2", 1, 0.85, "restored", '{"restored":true}', "2026-12-18", "2330", "strat_alpha", "v1"),
            verify_table="strategy_decision_log",
            json_columns=("evidence_json",),
        )

        # 27. strategyEvidenceReleasedPendingRecovery.ts (7 read-only proposal verifier queries)
        self._run("learning:read:f0242a197d43ea3d", ("2026-12-18",))
        self._run("ops:read:fcc94e7b367f84a2", ("screener:2026-12-18:TW:production:market_screener",))
        self._run("learning:read:e951b9a2b4ee813a", ("2026-12-18", "run-20261218"))
        self._run("learning:read:ee6c4022abe2158b", ("2026-12-18", "run-20261218"))
        self._run("learning:read:89a0ccbf3591171a", ("2026-12-18", "run-20261218", 2000, 0))
        self._run("learning:read:47bd5b0e03387b64", ("2026-12-18",))
        self._run("learning:read:f6bf32186b47652f", ("pol-1", "2026-12-18", _h64("p")))

        # 28. strategyPortfolioMetrics.ts (2 pending; 1 P0 research excluded)
        self._run("learning:read:8802a8fde590bdc1", ("2026-12-18", "TWSE", "TWSE", "bull", "bull", 20))
        self._run("learning:read:b3b9e8271da44f94", ("2026-12-18", "2026-12-18", 30, 5))

    # ------------------------------------------------------------------
    # 3. selectionReferenceEvidence.ts — ALL 51 inventory statements!
    # ------------------------------------------------------------------

    def test_03_selection_reference_evidence_all_51_parity(self) -> None:
        ref_cv = "selection-reference-snapshot-v4-regime-veto-evidence"
        lbl_v = "strategy-labeler-v4-neutral-eligible-v2"
        aff_v = "strategy-threshold-margin-affinity-v2"
        reg_ck = _h64("r")

        # 1. Redundancy backfill dates & stock ID resolution & reconcile reads/update
        self._run(
            "learning:read:0a70c23c951a7122",
            (json.dumps({"2026-12-18": "run-20261218", "2026-12-17": "run-20261217"}), "2026-12-16", "2026-12-19", ref_cv, lbl_v, "prior", "recon", "legacy-cv", "legacy-lbl", "recon"),
        )
        self._run("core:read:5a4338a75608d7f9", ("2330", "2317"), ordered=False)
        self._run("learning:read:c15433fcfdf84315", ("2026-12-18", "run-20261218"), ordered=False)
        self._run("core:read:b46e30af026c4c87", ("2026-12-18", "2330", "2317"), ordered=False)
        self._run("multi_domain:read:411260aeacbdfecc", ("2026-12-18",), ordered=False)
        self._run(
            "learning:write:01cf460d66f64b00",
            (1, 1, 1, 1, 1, 1, 1, "BUY", 1, 1, "selected", None, "selection-chain-receipt-v1", '{"rec":1}', '{"tech":80}', "2026-12-18", "2330", "run-20261218"),
            verify_table="selection_reference_snapshots_v1",
            clock_columns=("decision_evidence_reconciled_at",),
        )
        self._run("learning:read:38312d076b7549dc", (json.dumps([{"symbol": "2330", "stock_id": 101}]), "2026-12-18", lbl_v, reg_ck, ref_cv, "art-scr-20261218", "2026-12-18", "run-20261218"))
        self._run("learning:read:e6526c2bf7a8170f", (json.dumps(["2330", "2317"]), json.dumps([{"strategy_id": "strat_alpha", "strategy_version": "v1"}]), "2026-12-18", lbl_v, reg_ck, ref_cv, "2026-12-18", "run-20261218"))
        self._run("learning:read:6bc4d1655432f003", ("run-20261218",), ordered=False)

        # 2. Full PERSIST staging -> validate -> cutover -> cleanup lifecycle on a fresh run `run-persist-1`
        p_run = "run-persist-1"
        p_date = "2026-12-19"
        p_att = "att-p1"
        p_ck = _h64("p")
        ev_art = "ev-art-p1"
        self._run("learning:read:e65950f204289deb", ("run-20261218",))
        self._run(
            "learning:read:02e5bc4ac8f80553",
            (json.dumps([{"signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-20261218", "strategy_id": "strat_alpha", "strategy_version": "v1", "pre_regime_setup_hit": 1, "regime_eligible": 1, "regime_veto_reason": None, "strategy_hit": 1, "evaluable": 1, "evaluability_status": "EVALUABLE"}]),),
        )
        # Seed a stale staging row for cleanup test
        _seed_rows(self.scon, self.pg_conn, "learning", "selection_evidence_staging_runs_v1", [
            {"producer_run_id": p_run, "attempt_id": "att-stale", "signal_date": p_date, "status": "failed", "expected_reference_count": 1, "expected_strategy_count": 1, "expected_cell_count": 1, "evidence_artifact_id": ev_art, "payload_checksum": _h64("0"), "updated_at": "2026-12-19 00:00:00"},
        ])
        _seed_rows(self.scon, self.pg_conn, "learning", "selection_reference_snapshots_staging_v1", [
            {"attempt_id": "att-stale", "signal_date": p_date, "symbol": "2330", "producer_run_id": p_run, "stock_id": 101, "hard_gate_passed": 1, "feature_available": 1, "strategy_labeled": 1, "strategy_selected": 1, "ml_selected": 1, "l4_selected": 1, "ev_owner_available": 1, "allocation_selected": 1, "feature_contract_version": ref_cv, "strategy_labeler_version": lbl_v, "strategy_registry_checksum": reg_ck},
        ])
        _seed_rows(self.scon, self.pg_conn, "learning", "strategy_label_matrix_staging_v4", [
            {"attempt_id": "att-stale", "signal_date": p_date, "symbol": "2330", "producer_run_id": p_run, "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active", "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1, "strategy_hit": 1, "evaluable": 1, "evaluability_status": "EVALUABLE", "pre_regime_setup_hit": 1, "regime_eligible": 1, "counterfactual_production_effect": 0, "labeler_version": lbl_v, "strategy_registry_checksum": reg_ck, "reference_contract_version": ref_cv},
        ])
        # Acquire staging lease (overwrites failed att-stale -> att-p1)
        self._run(
            "learning:write:b823bab2ee2d1d5a",
            (p_run, p_att, p_date, 1, 1, 1, reg_ck, lbl_v, ref_cv, ev_art, p_ck, p_run),
            verify_table="selection_evidence_staging_runs_v1",
            clock_columns=("created_at", "updated_at"),
        )
        # Clean stale staging refs & matrix
        self._run("learning:write:0a86f96aafabf334", (p_run, p_att, p_run, p_att), verify_table="selection_reference_snapshots_staging_v1", allow_empty=True)
        self._run("learning:write:704238d136c2db6c", (p_run, p_att, p_run, p_att), verify_table="strategy_label_matrix_staging_v4", allow_empty=True)
        # Heartbeat
        self._run("learning:write:7bd41ee08d56e700", (p_run, p_att), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        # Stage reference & matrix rows
        self._run(
            "learning:write:eced301b3ab74d3d",
            (p_att, p_date, "2330", p_run, 101, "TSMC", "TWSE", "Semiconductors", 1, None, 1, "selected", None, 88.5, '{"tech":80}', lbl_v, aff_v, "r-v1", 0.8, aff_v, "c-v1", 0.7, reg_ck, ref_cv, ev_art),
            verify_table="selection_reference_snapshots_staging_v1",
        )
        matrix_row_payload = json.dumps([{
            "signal_date": p_date, "symbol": "2330", "producer_run_id": p_run,
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1, "strategy_hit": 1,
            "pre_regime_setup_hit": 1, "regime_eligible": 1, "formal_veto_reason": None,
            "counterfactual_affinity": 0.7, "counterfactual_production_effect": 0,
            "weak_label": 1.0, "affinity": 0.8, "affinity_version": aff_v, "match_strength": 0.85,
            "threshold_margin": 0.1, "affinity_evidence_count": 2, "position_weight": 0.1,
            "challenger_affinity": 0.75, "challenger_affinity_version": aff_v,
            "challenger_position_weight": 0.1, "overlap": 0.5,
            "evaluable": 1, "evaluability_status": "EVALUABLE", "unavailable_reason": None,
            "labeler_version": lbl_v, "strategy_registry_checksum": reg_ck,
        }])
        self._run(
            "learning:write:003e06b80e812e66",
            (p_att, ref_cv, matrix_row_payload),
            verify_table="strategy_label_matrix_staging_v4",
        )
        # Verify staging coverage counts -> mark validated -> read receipt -> probe validatedAttempt
        self._run("learning:read:94a77b6aeffaa28e", (p_att, p_att, p_att, p_date, p_run, lbl_v, reg_ck, ref_cv, ev_art, p_att, p_att, p_date, p_run, lbl_v, reg_ck, ref_cv))
        self._run("learning:write:103b8234763ea77d", (1, 1, p_run, p_att, p_ck), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        self._run("learning:read:32eb422f028e0d45", (p_run, p_att))
        va_persist_params = (p_run, p_att, p_ck)
        self._run("learning:read:3a9dcda67a45113f", va_persist_params, positional_columns=("ok",))
        # Cutover: delete old matrix/refs -> insert new refs/matrix -> upsert run ready -> mark staging promoted -> cleanup staging
        self._run("learning:write:4818c874305e9a6a", (p_date, p_run, *va_persist_params), verify_table="strategy_label_matrix_v4")
        self._run("learning:write:ba1752849c989250", (p_date, p_run, *va_persist_params), verify_table="selection_reference_snapshots_v1")
        self._run("learning:write:0db65616e1f63120", (p_att, p_ck), verify_table="selection_reference_snapshots_v1", clock_columns=("created_at",))
        self._run("learning:write:1cac6875e18d5d63", (p_att, p_ck), verify_table="strategy_label_matrix_v4", clock_columns=("created_at",))
        self._run(
            "learning:write:860e0814e4db2bce",
            (p_att, p_run, p_att, p_ck),
            verify_table="strategy_label_matrix_runs_v4",
            clock_columns=("created_at", "updated_at"),
        )
        self._run("learning:write:6828038d83a6dee3", (p_run, p_att, p_ck, p_att, p_ck), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        self._run("learning:write:2a31198018b0b999", (p_att, p_run, p_att), verify_table="strategy_label_matrix_staging_v4", allow_empty=True)
        self._run("learning:write:58f5ab68d9e58908", (p_att, p_run, p_att), verify_table="selection_reference_snapshots_staging_v1", allow_empty=True)
        self._run("learning:read:2e5bf9dba2c80436", (p_run, p_att))
        # Test idempotent-failed / delete-by-attempt / mark-failed on a dummy attempt
        _seed_rows(self.scon, self.pg_conn, "learning", "selection_evidence_staging_runs_v1", [
            {"producer_run_id": "run-fail-1", "attempt_id": "att-f1", "signal_date": p_date, "status": "writing", "expected_reference_count": 1, "expected_strategy_count": 1, "expected_cell_count": 1, "payload_checksum": _h64("f")},
        ])
        self._run("learning:write:385723c38a8bf2b6", ("run-fail-1", "att-f1"), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        self._run("learning:write:5316003d0106b7a9", ("att-f1",), verify_table="strategy_label_matrix_staging_v4", allow_empty=True)
        self._run("learning:write:5d75199604edb336", ("att-f1",), verify_table="selection_reference_snapshots_staging_v1", allow_empty=True)
        # Reset to writing so STAGING_MARK_FAILED_PG_SQL updates it
        self.scon.execute("UPDATE selection_evidence_staging_runs_v1 SET status='writing' WHERE producer_run_id='run-fail-1'")
        self.scon.commit()
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE learning.selection_evidence_staging_runs_v1 SET status='writing' WHERE producer_run_id='run-fail-1'")
        self.pg_conn.commit()
        self._run("learning:write:5e58c00c63447b88", ("test_err", "run-fail-1", "att-f1"), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))

        # 3. Full RELABEL staging -> validate -> cutover -> cleanup lifecycle on `run-persist-1`!
        r_att = "att-r1"
        r_lbl = "strategy-labeler-v4-neutral-eligible-v3"
        r_ck = _h64("q")
        self._run("learning:read:04870ca09bb462b5", (p_run,))
        self._run(
            "learning:write:dc205e10b2fe24a9",
            (p_run, r_att, p_date, 1, 1, 1, 1, reg_ck, r_lbl, ref_cv, ev_art, r_ck, p_run, p_date, lbl_v, lbl_v),
            verify_table="selection_evidence_staging_runs_v1",
            clock_columns=("created_at", "updated_at"),
        )
        self._run("learning:write:c397e6f87baceb0f", (p_run, r_att, p_run, r_att), verify_table="strategy_label_matrix_staging_v4", allow_empty=True)
        self._run("learning:write:6963270978ccc508", (p_run, r_att), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        relabel_row_payload = json.dumps([{
            "signal_date": p_date, "symbol": "2330", "producer_run_id": p_run,
            "strategy_id": "strat_alpha", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "momentum", "family_id": "fam1", "production_owner": 1, "strategy_hit": 1,
            "pre_regime_setup_hit": 1, "regime_eligible": 1, "formal_veto_reason": None,
            "counterfactual_affinity": 0.75, "counterfactual_production_effect": 0,
            "weak_label": 1.0, "affinity": 0.85, "affinity_version": aff_v, "match_strength": 0.92,
            "threshold_margin": 0.2, "affinity_evidence_count": 3, "position_weight": 0.1,
            "challenger_affinity": 0.8, "challenger_affinity_version": aff_v,
            "challenger_position_weight": 0.1, "overlap": 0.6,
            "evaluable": 1, "evaluability_status": "EVALUABLE", "unavailable_reason": None,
            "labeler_version": r_lbl, "strategy_registry_checksum": reg_ck,
        }])
        self._run(
            "learning:write:bff0b6ef4fae9141",
            (r_att, ref_cv, relabel_row_payload),
            verify_table="strategy_label_matrix_staging_v4",
        )
        self._run("learning:read:30e1633d86d9b2ac", (r_att, r_att, p_date, p_run, r_lbl, reg_ck, ref_cv))
        self._run("learning:write:c3a97750587f208b", (1, 1, p_run, r_att, r_ck), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        va_relabel_params = (p_run, r_att, r_ck, lbl_v)
        self._run("learning:read:d046a0b9ce608860", va_relabel_params, positional_columns=("ok",))
        self._run("learning:write:68a5f4449211e1a1", (p_date, p_run, *va_relabel_params), verify_table="strategy_label_matrix_v4")
        self._run("learning:write:b69de55e0ac34c32", (r_att, r_ck, lbl_v), verify_table="strategy_label_matrix_v4", clock_columns=("created_at",))
        self._run("learning:write:a8de1d16cd5e1841", (r_lbl, aff_v, p_date, p_run, *va_relabel_params), verify_table="selection_reference_snapshots_v1")
        self._run("learning:write:edf9dade93cc1716", (r_lbl, r_ck, r_att, p_run, p_date, lbl_v, *va_relabel_params), verify_table="strategy_label_matrix_runs_v4", clock_columns=("created_at", "updated_at"))
        self._run("learning:write:2034e4335ea9ac92", (p_run, r_att, r_ck, r_att, r_ck, r_lbl), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))
        self._run("learning:write:59ce581eef6924c0", (r_att, p_run, r_att), verify_table="strategy_label_matrix_staging_v4", allow_empty=True)
        self._run("learning:read:eb4a48e8894b7167", (p_run, r_att))
        self._run("learning:read:fdb62e4172dc313e", (p_date, p_run, r_lbl, reg_ck, ref_cv))
        # Final relabel mark-failed on dummy attempt
        _seed_rows(self.scon, self.pg_conn, "learning", "selection_evidence_staging_runs_v1", [
            {"producer_run_id": "run-fail-2", "attempt_id": "att-f2", "signal_date": p_date, "status": "writing", "expected_reference_count": 1, "expected_strategy_count": 1, "expected_cell_count": 1, "payload_checksum": _h64("e")},
        ])
        self._run("learning:write:f346ce16691452be", ("relabel_err", "run-fail-2", "att-f2"), verify_table="selection_evidence_staging_runs_v1", clock_columns=("created_at", "updated_at"))

    # ------------------------------------------------------------------
    # 4. Tied-row ORDER BY tie-breaker verification under enable_indexscan=off + Mutation RED
    # ------------------------------------------------------------------

    def test_04_tie_breakers_under_enable_indexscan_off_and_mutation_red(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        # Perturb PG heap tuple order so sequential scans encounter the WRONG tie row first!
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE core.daily_recommendations SET name = name WHERE id = 1")
            cur.execute("UPDATE learning.entry_model_replay_reports SET version = version WHERE report_id = 'rep-1'")
            cur.execute("UPDATE learning.strategy_redundancy_artifacts_v1 SET graph_json = graph_json WHERE artifact_id = 'sra-1'")
            cur.execute("UPDATE learning.model_artifact_registry SET state = state WHERE artifact_id = 'art-opb-1'")
            cur.execute("UPDATE learning.predictions SET trade_signal = trade_signal WHERE id IN (3, 4)")
            cur.execute("UPDATE learning.s12_replay_trade_outcomes SET symbol = symbol WHERE id = 1")
            cur.execute("UPDATE learning.s12_structure_snapshots SET state = state WHERE id = 1")
            cur.execute("UPDATE ops.run_artifacts SET r2_key = r2_key WHERE artifact_id = 'art-scr-20261218'")
            cur.execute("UPDATE paper.l4_portfolio_plans_v1 SET payload_json = payload_json WHERE plan_id = 'plan-001'")
        self.pg_conn.commit()

        def _run_pg_seqscan(pg_sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_indexonlyscan = off")
                cur.execute(pg_sql, params or None)
                cols = [d.name for d in (cur.description or [])]
                rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            return cols, rows

        tie_cases: list[tuple[str, tuple[Any, ...]]] = [
            ("core:read:d9a15eb1a112268c", ("2026-12-01", "2026-12-31", "2330", "2317", 1, 5, 10)),
            ("learning:read:d071c5acc7dc5c42", ()),
            ("learning:read:354c4b8a14d0035b", ("2026-12-18",)),
            ("learning:read:7b67f6cfe9de7b23", ("opb_arm_prior", "tr-opb-1")),
            ("learning:read:75cb320a637c8efd", (10,)),
            ("learning:read:8a7d2c2f50b1e6f9", (10,)),
            ("learning:read:c54c3db7bfeaa2a9", ("2026-12-19", "2026-12-01", 10)),
            ("learning:read:72a7d749a1cff3c3", ("2026-12-18",)),
            ("ops:read:81745bdcfcb53565", ("run-20261218", "2026-12-18")),
            ("paper:read:8508d7895c194c72", ("2026-12-18",)),
        ]
        for key, params in tie_cases:
            spec = CATALOG[key]
            s_cols, s_rows, _ = self.runner._run_sqlite(spec.d1_sql, params)
            p_cols, p_rows = _run_pg_seqscan(spec.pg_sql, params)
            rep = compare_result_sets(f"seqscan:{key}", s_cols, s_rows, p_cols, p_rows, ordered=True)
            self.assertTrue(rep.ok, f"enable_indexscan=off parity FAILED for {key}:\n{json.dumps(rep.to_dict(), indent=2)}")

        # Mutation RED A: flipping `dr.score DESC NULLS LAST` -> `dr.score ASC` on entryModelReplay MUST turn RED!
        emr_spec = CATALOG["core:read:d9a15eb1a112268c"]
        s_cols, s_rows, _ = self.runner._run_sqlite(emr_spec.d1_sql, ("2026-12-01", "2026-12-31", "2330", "2317", 1, 5, 10))
        mut_emr_pg = emr_spec.pg_sql.replace("dr.score DESC NULLS LAST", "dr.score ASC")
        p_cols, p_rows = _run_pg_seqscan(mut_emr_pg, ("2026-12-01", "2026-12-31", "2330", "2317", 1, 5, 10))
        rep_mut_a = compare_result_sets("mut_emr_tie", s_cols, s_rows, p_cols, p_rows, ordered=True)
        self.assertFalse(rep_mut_a.ok, "Mutation RED A FAILED: flipping dr.score DESC -> ASC must break parity!")

        # Mutation RED B: flipping `status ASC` -> `status DESC` on EVENING_CHAIN_SIMILARITY_ARTIFACT_PG_SQL MUST turn RED!
        sim_spec = CATALOG["learning:read:354c4b8a14d0035b"]
        s_cols, s_rows, _ = self.runner._run_sqlite(sim_spec.d1_sql, ("2026-12-18",))
        mut_sim_pg = sim_spec.pg_sql.replace("status ASC", "status DESC")
        p_cols, p_rows = _run_pg_seqscan(mut_sim_pg, ("2026-12-18",))
        rep_mut_b = compare_result_sets("mut_sim_tie", s_cols, s_rows, p_cols, p_rows, ordered=True)
        self.assertFalse(rep_mut_b.ok, "Mutation RED B FAILED: flipping status ASC -> DESC must break parity!")

    # ------------------------------------------------------------------
    # 5. 2-connection PG16 concurrency race tests (BOTH orderings A->B & B->A + lock-removal RED!)
    # ------------------------------------------------------------------

    def _assert_two_conn_serialization(
        self,
        label: str,
        conn_a_sql: list[tuple[str, tuple[Any, ...]]],
        conn_b_sql: list[tuple[str, tuple[Any, ...]]],
        *,
        check_both_orderings: bool = True,
        unprotected_b_sql: list[tuple[str, tuple[Any, ...]]] | None = None,
    ) -> None:
        """Verify Conn B blocks until Conn A commits (in A->B and optionally B->A),
        AND verify removing the lock (unprotected_b_sql) DOES NOT block (mutation RED proof!).
        """
        import psycopg  # type: ignore[import-not-found]

        def _run_pair(
            first_ops: list[tuple[str, tuple[Any, ...]]],
            second_ops: list[tuple[str, tuple[Any, ...]]],
            tag: str,
        ) -> None:
            c1 = psycopg.connect(self.pg_dsn)
            c2 = psycopg.connect(self.pg_dsn)
            try:
                with psycopg.RawCursor(c1) as cur1:
                    for sql, params in first_ops:
                        cur1.execute(sql, params or None)
                        if cur1.description:
                            cur1.fetchall()

                b_started = threading.Event()
                b_finished = threading.Event()
                b_err: list[BaseException] = []

                def _worker_b() -> None:
                    try:
                        with psycopg.RawCursor(c2) as cur2:
                            b_started.set()
                            for sql, params in second_ops:
                                cur2.execute(sql, params or None)
                                if cur2.description:
                                    cur2.fetchall()
                            c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        b_err.append(exc)
                    finally:
                        b_finished.set()

                t = threading.Thread(target=_worker_b, daemon=True)
                t.start()
                self.assertTrue(b_started.wait(timeout=3.0), f"{label}:{tag} worker B failed to start")
                # While Conn A holds the lock, Conn B MUST still be blocked after 0.25s!
                finished_early = b_finished.wait(timeout=0.25)
                self.assertEqual(b_err, [], f"{label}:{tag} Conn B raised error before unblock: {b_err}")
                self.assertFalse(finished_early, f"{label}:{tag} Conn B did NOT block while Conn A held lock!")
                c1.commit()
                self.assertTrue(b_finished.wait(timeout=5.0), f"{label}:{tag} Conn B did not unblock after Conn A committed")
                self.assertEqual(b_err, [], f"{label}:{tag} Conn B raised error: {b_err}")
            finally:
                c1.close()
                c2.close()

        _run_pair(conn_a_sql, conn_b_sql, "A_then_B")
        if check_both_orderings:
            _run_pair(conn_b_sql, conn_a_sql, "B_then_A")

        # Mutation RED proof: dropping the lock lets Conn B run immediately while Conn A holds its tx open!
        if unprotected_b_sql is not None:
            c1 = psycopg.connect(self.pg_dsn)
            c2 = psycopg.connect(self.pg_dsn)
            try:
                with psycopg.RawCursor(c1) as cur1:
                    for sql, params in conn_a_sql:
                        cur1.execute(sql, params or None)
                        if cur1.description:
                            cur1.fetchall()
                b_done = threading.Event()
                b_err2: list[BaseException] = []

                def _unprotected() -> None:
                    try:
                        with psycopg.RawCursor(c2) as cur2:
                            for sql, params in unprotected_b_sql:
                                cur2.execute(sql, params or None)
                                if cur2.description:
                                    cur2.fetchall()
                            c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        b_err2.append(exc)
                    finally:
                        b_done.set()

                t2 = threading.Thread(target=_unprotected, daemon=True)
                t2.start()
                # Without the lock, Conn B completes immediately (proving the lock was actually doing the serialization!)
                self.assertTrue(b_done.wait(timeout=2.0), f"{label}:mutation_red unprotected B unexpectedly blocked")
                self.assertEqual(b_err2, [], f"{label}:mutation_red unprotected B errored: {b_err2}")
                c1.rollback()
            finally:
                c1.close()
                c2.close()

    def test_05_two_conn_pg16_races_all_7_lock_groups_and_mutation_red(self) -> None:
        # 1. Cross-batch lock: strategyNeutralRelabel.ts vs real strategyLearning.ts lock key + FOR UPDATE row-lock!
        self._assert_two_conn_serialization(
            "strategy_decision_grid_repair_advisory",
            [
                (LOCKS["strategy_neutral_relabel.lock_timeout"], ()),
                (LOCKS["strategy_neutral_relabel.lock_grid_repair"], ("2026-12-18",)),
                (LOCKS["strategy_neutral_relabel.row_lock_decision_log"], ("2026-12-18", "2330", "strat_alpha", "v1")),
            ],
            [
                # Real production opponent lock SQL from 954-b2 strategyLearning.ts (byte-for-byte identical!)
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))", ("2026-12-18",)),
            ],
            unprotected_b_sql=[
                ("SELECT 1 FROM learning.strategy_decision_log WHERE date = $1 LIMIT 1", ("2026-12-18",)),
            ],
        )
        # Standalone FOR UPDATE row-lock vs non-advisory concurrent updater on strategy_decision_log!
        self._assert_two_conn_serialization(
            "strategy_neutral_relabel_row_lock_vs_updater",
            [
                (LOCKS["strategy_neutral_relabel.lock_timeout"], ()),
                (LOCKS["strategy_neutral_relabel.row_lock_decision_log"], ("2026-12-18", "2330", "strat_alpha", "v1")),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("UPDATE learning.strategy_decision_log SET match_score = match_score WHERE decision_id = $1", ("dec-2330-1",)),
            ],
            unprotected_b_sql=[
                ("SELECT match_score FROM learning.strategy_decision_log WHERE decision_id = $1", ("dec-2330-1",)),
            ],
        )

        # 2. Cross-batch lock: retentionPredictionColdStats.ts vs retentionExactRows.ts + FOR UPDATE on learning.predictions!
        self._assert_two_conn_serialization(
            "retention_exact_delete_advisory",
            [
                (LOCKS["retention_cold_stats.lock_timeout"], ()),
                (LOCKS["retention_cold_stats.advisory_lock"], ("learning", "predictions")),
                (LOCKS["retention_cold_stats.row_lock"], (json.dumps([1, 2]),)),
            ],
            [
                # Real production opponent lock SQL from 957-b2 retentionExactRows.ts
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))", ("learning", "predictions")),
            ],
            unprotected_b_sql=[
                ("SELECT id FROM learning.predictions WHERE id = $1", (1,)),
            ],
        )
        # Standalone FOR UPDATE row-lock on learning.predictions vs non-advisory concurrent updater!
        self._assert_two_conn_serialization(
            "retention_cold_stats_row_lock_vs_updater",
            [
                (LOCKS["retention_cold_stats.lock_timeout"], ()),
                (LOCKS["retention_cold_stats.row_lock"], (json.dumps([1]),)),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("UPDATE learning.predictions SET direction_accuracy = direction_accuracy WHERE id = $1", (1,)),
            ],
            unprotected_b_sql=[
                ("SELECT direction_accuracy FROM learning.predictions WHERE id = $1", (1,)),
            ],
        )

        # 3. selectionReferenceEvidence.ts advisory lock + standalone FOR UPDATE row-lock vs concurrent updater!
        self._assert_two_conn_serialization(
            "selection_evidence_run_advisory",
            [
                (LOCKS["selection_evidence.lock_timeout"], ()),
                (LOCKS["selection_evidence.advisory_lock"], ("run-20261218",)),
                (LOCKS["selection_evidence.row_lock_matrix_run"], ("run-20261218",)),
            ],
            [
                (LOCKS["selection_evidence.lock_timeout"], ()),
                (LOCKS["selection_evidence.advisory_lock"], ("run-20261218",)),
                (LOCKS["selection_evidence.row_lock_reference_rows"], ("2026-12-18", "run-20261218")),
            ],
            unprotected_b_sql=[
                ("SELECT status FROM learning.strategy_label_matrix_runs_v4 WHERE producer_run_id = $1", ("run-20261218",)),
            ],
        )
        self._assert_two_conn_serialization(
            "selection_evidence_row_lock_matrix_cells_vs_updater",
            [
                (LOCKS["selection_evidence.lock_timeout"], ()),
                (LOCKS["selection_evidence.row_lock_matrix_cells"], ("2026-12-18", "run-20261218")),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("UPDATE learning.strategy_label_matrix_v4 SET match_strength = match_strength WHERE signal_date = $1 AND producer_run_id = $2", ("2026-12-18", "run-20261218")),
            ],
            unprotected_b_sql=[
                ("SELECT match_strength FROM learning.strategy_label_matrix_v4 WHERE signal_date = $1 AND producer_run_id = $2", ("2026-12-18", "run-20261218")),
            ],
        )

        # 4. paired_nav_orphan_archive.py advisory + FOR SHARE guard + FOR UPDATE row-lock!
        orphan_sid = _h64("9")
        self._assert_two_conn_serialization(
            "paired_nav_orphan_for_share_and_row_lock",
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.advisory_lock"], (orphan_sid,)),
                (LOCKS["paired_nav_orphan.guard_archive_for_share"], (orphan_sid,)),
                (LOCKS["paired_nav_orphan.row_lock_parts"], (orphan_sid, 0, 5)),
            ],
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.advisory_lock"], (orphan_sid,)),
            ],
            unprotected_b_sql=[
                ("SELECT snapshot_id FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = $1", (orphan_sid,)),
            ],
        )
        # FOR SHARE on paired_nav_orphan_archives_v1 MUST block a concurrent FOR UPDATE lock on that archive row!
        self._assert_two_conn_serialization(
            "paired_nav_orphan_for_share_blocks_archive_for_update",
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.guard_archive_for_share"], (orphan_sid,)),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("SELECT snapshot_id FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = $1 FOR UPDATE", (orphan_sid,)),
            ],
            unprotected_b_sql=[
                ("SELECT approval_id FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = $1", (orphan_sid,)),
            ],
        )

        # 5. ga_production_shadow_service.py advisory + FOR UPDATE row-lock!
        self._assert_two_conn_serialization(
            "ga_production_shadow_lock",
            [
                (LOCKS["ga_shadow.lock_timeout"], ()),
                (LOCKS["ga_shadow.advisory_lock"], ()),
                (LOCKS["ga_shadow.row_lock_candidate"], ("sh-1",)),
            ],
            [
                (LOCKS["ga_shadow.lock_timeout"], ()),
                (LOCKS["ga_shadow.advisory_lock"], ()),
            ],
            unprotected_b_sql=[
                ("SELECT status FROM learning.ga_optimizer_shadow_candidates_v1 WHERE shadow_id = $1", ("sh-1",)),
            ],
        )
        self._assert_two_conn_serialization(
            "ga_shadow_row_lock_vs_updater",
            [
                (LOCKS["ga_shadow.lock_timeout"], ()),
                (LOCKS["ga_shadow.row_lock_candidate"], ("sh-1",)),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("UPDATE learning.ga_optimizer_shadow_candidates_v1 SET status = status WHERE shadow_id = $1", ("sh-1",)),
            ],
            unprotected_b_sql=[
                ("SELECT status FROM learning.ga_optimizer_shadow_candidates_v1 WHERE shadow_id = $1", ("sh-1",)),
            ],
        )

        # 6. l4_oof_lifecycle.py advisory + FOR UPDATE row-lock!
        self._assert_two_conn_serialization(
            "l4_oof_cohort_lock",
            [
                (LOCKS["l4_oof.lock_timeout"], ()),
                (LOCKS["l4_oof.advisory_lock"], ("cohort-001",)),
                (LOCKS["l4_oof.row_lock_cohort"], ("cohort-001",)),
            ],
            [
                (LOCKS["l4_oof.lock_timeout"], ()),
                (LOCKS["l4_oof.advisory_lock"], ("cohort-001",)),
            ],
            unprotected_b_sql=[
                ("SELECT status FROM learning.active8_oof_cohorts WHERE cohort_id = $1", ("cohort-001",)),
            ],
        )

        # 7. pairedNavJournalFrontier.ts advisory + FOR SHARE guard vs concurrent journal writer/FOR UPDATE!
        frontier_lock_json = json.dumps([{"pair_id": "pair-1"}])
        self._assert_two_conn_serialization(
            "paired_nav_journal_advisory_and_for_share",
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (LOCKS["paired_nav_journal.advisory_lock"], ("pair-1",)),
                (LOCKS["paired_nav_journal.lock_for_share"], (frontier_lock_json,)),
            ],
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (LOCKS["paired_nav_journal.advisory_lock"], ("pair-1",)),
                ("SELECT session_date FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = $1 ORDER BY session_date ASC FOR UPDATE", ("pair-1",)),
            ],
            unprotected_b_sql=[
                ("SELECT payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = $1 AND session_date = $2", ("pair-1", "2026-12-18")),
            ],
        )
        # Standalone FOR SHARE row-lock (without advisory lock) MUST block concurrent FOR UPDATE on journal rows!
        self._assert_two_conn_serialization(
            "paired_nav_journal_for_share_row_lock_alone",
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (LOCKS["paired_nav_journal.lock_for_share"], (frontier_lock_json,)),
            ],
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("SELECT session_date FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = $1 ORDER BY session_date ASC FOR UPDATE", ("pair-1",)),
            ],
            unprotected_b_sql=[
                ("SELECT payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = $1 AND session_date = $2", ("pair-1", "2026-12-18")),
            ],
        )

    def test_05b_cr_r1_f1_cross_pr935_real_constants_and_lock_revert_mutation_red(self) -> None:
        """CR r1 F1 verification: 2-connection PG16 race tests in BOTH orderings (A->B & B->A)
        against PR #935 (`540d8566b`) REAL production PG constants + REAL triggers, plus
        lock-name-revert mutation RED proofs (reproducing exact Claude CR r1 F1(a) & F1(b)).
        """
        import psycopg  # type: ignore[import-not-found]

        # Exact production PG constants from PR #935 (`540d8566b`, ml-controller/services/paired_nav_journal.py)
        pr935_timeout = "SET LOCAL lock_timeout = '5s'"
        pr935_lock_frozen_parts = (
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))"
        )
        pr935_lock_daily_pair = (
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"
        )
        pr935_insert_part = (
            "INSERT INTO learning.paired_nav_frozen_parts_v1 (snapshot_id, part_no, payload_text) "
            "VALUES ($1, $2, $3) ON CONFLICT DO NOTHING"
        )
        pr935_insert_manifest = (
            "INSERT INTO learning.paired_nav_frozen_manifests_v1 ("
            "snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, "
            "part_count, prospective, snapshot_kind, parent_snapshot_id"
            ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING"
        )
        pr935_insert_journal = (
            "INSERT INTO learning.paired_nav_daily_journal_v1 ("
            "pair_id, session_date, snapshot_id, previous_checksum, payload_json, payload_checksum"
            ") SELECT $1, $2, $3, $4, $5, $6 "
            "WHERE NOT EXISTS ("
            "  SELECT 1 FROM learning.paired_nav_daily_journal_v1 WHERE pair_id = $7 AND session_date > $8"
            ") AND COALESCE(("
            "  SELECT payload_checksum FROM learning.paired_nav_daily_journal_v1 "
            "  WHERE pair_id = $9 AND session_date < $10 ORDER BY session_date DESC LIMIT 1"
            "), '') = $11 "
            "ON CONFLICT DO NOTHING"
        )
        b3_orphan_insert_sql = CATALOG["learning:write:2143e23fcf382de5"].pg_sql
        b3_journal_guard_sql = CATALOG["learning:read:291fa5d8c0d13cc4"].pg_sql

        def _seed_pg_only_parts(sid: str) -> None:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(pr935_insert_part, (sid, 0, '{"p":0}'))
                cur.execute(pr935_insert_part, (sid, 1, '{"p":1}'))
            self.pg_conn.commit()

        def _run_two_conn_expect(
            label: str,
            ops_a: list[tuple[str, tuple[Any, ...]]],
            ops_b: list[tuple[str, tuple[Any, ...]]],
            *,
            expect_b_blocks: bool,
            expect_b_error_substr: str | None = None,
        ) -> None:
            c1 = psycopg.connect(self.pg_dsn)
            c2 = psycopg.connect(self.pg_dsn)
            try:
                with psycopg.RawCursor(c1) as cur1:
                    for sql, params in ops_a:
                        cur1.execute(sql, params or None)
                        if cur1.description:
                            cur1.fetchall()

                b_started = threading.Event()
                b_finished = threading.Event()
                b_err: list[BaseException] = []

                def _worker_b() -> None:
                    try:
                        with psycopg.RawCursor(c2) as cur2:
                            b_started.set()
                            for sql, params in ops_b:
                                cur2.execute(sql, params or None)
                                if cur2.description:
                                    cur2.fetchall()
                            c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        c2.rollback()
                        b_err.append(exc)
                    finally:
                        b_finished.set()

                t = threading.Thread(target=_worker_b, daemon=True)
                t.start()
                self.assertTrue(b_started.wait(timeout=3.0), f"{label}: worker B failed to start")
                finished_early = b_finished.wait(timeout=0.25)
                if expect_b_blocks:
                    self.assertFalse(finished_early, f"{label}: Conn B did NOT block while Conn A held lock (b_err={b_err})")
                    c1.commit()
                    self.assertTrue(b_finished.wait(timeout=5.0), f"{label}: Conn B did not unblock after Conn A committed")
                else:
                    self.assertTrue(finished_early, f"{label}: mutation-RED Conn B unexpectedly blocked")
                    c1.commit()
                if expect_b_error_substr is not None:
                    self.assertEqual(len(b_err), 1, f"{label}: expected error containing {expect_b_error_substr!r}, got {b_err}")
                    self.assertIn(expect_b_error_substr, str(b_err[0]))
                else:
                    self.assertEqual(b_err, [], f"{label}: unexpected Conn B error: {b_err}")
            finally:
                c1.close()
                c2.close()

        # --- F1(a) Scenario 1 (A->B): PR #935 manifest write blocks 954-b3 orphan archive -> trigger aborts B ---
        sid_a1 = _h64("1")[:-2] + "a1"
        _seed_pg_only_parts(sid_a1)
        _run_two_conn_expect(
            "f1a_manifest_then_orphan_archive",
            [
                (pr935_timeout, ()),
                (pr935_lock_frozen_parts, (sid_a1,)),
                (pr935_insert_manifest, (sid_a1, "2026-12-20", "run-f1a-1", "2026-12-20 15:00:00", _h64("a"), 2, 1, "allocation_pair", None)),
            ],
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.advisory_lock"], (sid_a1,)),
                (b3_orphan_insert_sql, (sid_a1, _h64("1"), "orphans/a1.jsonl.gz", 128, 2, "2026-12-20 15:00:00", "2037-12-20 15:00:00", "apr-a1")),
            ],
            expect_b_blocks=True,
            expect_b_error_substr="paired_nav_orphan_source_changed",
        )

        # --- F1(a) Scenario 2 (A->B): PR #935 part append blocks 954-b3 orphan archive -> trigger aborts B ---
        sid_a2 = _h64("2")[:-2] + "a2"
        _seed_pg_only_parts(sid_a2)
        _run_two_conn_expect(
            "f1a_part_append_then_orphan_archive",
            [
                (pr935_timeout, ()),
                (pr935_lock_frozen_parts, (sid_a2,)),
                (pr935_insert_part, (sid_a2, 2, '{"p":2}')),
            ],
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.advisory_lock"], (sid_a2,)),
                (b3_orphan_insert_sql, (sid_a2, _h64("2"), "orphans/a2.jsonl.gz", 128, 2, "2026-12-20 15:00:00", "2037-12-20 15:00:00", "apr-a2")),
            ],
            expect_b_blocks=True,
            expect_b_error_substr="paired_nav_orphan_source_changed",
        )

        # --- F1(a) Scenario 3 (Reverse B->A): 954-b3 orphan archive blocks PR #935 manifest write -> trigger aborts B ---
        sid_a3 = _h64("3")[:-2] + "a3"
        _seed_pg_only_parts(sid_a3)
        _run_two_conn_expect(
            "f1a_orphan_archive_then_manifest",
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (LOCKS["paired_nav_orphan.advisory_lock"], (sid_a3,)),
                (b3_orphan_insert_sql, (sid_a3, _h64("3"), "orphans/a3.jsonl.gz", 128, 2, "2026-12-20 15:00:00", "2037-12-20 15:00:00", "apr-a3")),
            ],
            [
                (pr935_timeout, ()),
                (pr935_lock_frozen_parts, (sid_a3,)),
                (pr935_insert_manifest, (sid_a3, "2026-12-20", "run-f1a-3", "2026-12-20 15:00:00", _h64("3"), 2, 1, "allocation_pair", None)),
            ],
            expect_b_blocks=True,
            expect_b_error_substr="paired_nav_orphan_cannot_become_snapshot",
        )

        # --- F1(a) Mutation RED Proof: reverting lock name to old `learning:paired_nav_snapshot:` fails to block & leaves contradictory state ---
        sid_mut = _h64("4")[:-2] + "a4"
        _seed_pg_only_parts(sid_mut)
        broken_orphan_lock = "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_snapshot:' || $1::text, 0))"
        _run_two_conn_expect(
            "f1a_mutation_red_reverted_lock_name",
            [
                (pr935_timeout, ()),
                (pr935_lock_frozen_parts, (sid_mut,)),
                (pr935_insert_manifest, (sid_mut, "2026-12-20", "run-f1a-mut", "2026-12-20 15:00:00", _h64("4"), 2, 1, "allocation_pair", None)),
            ],
            [
                (LOCKS["paired_nav_orphan.lock_timeout"], ()),
                (broken_orphan_lock, (sid_mut,)),
                (b3_orphan_insert_sql, (sid_mut, _h64("4"), "orphans/mut.jsonl.gz", 128, 2, "2026-12-20 15:00:00", "2037-12-20 15:00:00", "apr-mut")),
            ],
            expect_b_blocks=False,
            expect_b_error_substr=None,
        )
        # Prove contradictory rows exist when the old mismatched lock name is used
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute("SELECT COUNT(*) FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = $1", (sid_mut,))
            m_cnt = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = $1", (sid_mut,))
            a_cnt = cur.fetchone()[0]
        self.pg_conn.commit()
        self.assertEqual((m_cnt, a_cnt), (1, 1), "F1(a) mutation RED failed: broken lock must reproduce contradictory manifest+archive!")

        # --- F1(b) Scenario 1 (A->B): PR #935 daily journal append blocks 954-b3 frontier guard -> guard aborts B ---
        pair_ab = "pair-f1b-ab"
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute(
                pr935_insert_journal,
                (pair_ab, "2026-12-17", "snap-ab-1", None, '{"net_return_delta":0.01}', _h64("a"), pair_ab, "2026-12-17", pair_ab, "2026-12-17", ""),
            )
        self.pg_conn.commit()
        stale_frontier_ab = json.dumps([{"pair_id": pair_ab, "accounted_sessions": 1, "last_session_date": "2026-12-17", "last_journal_checksum": _h64("a")}])
        _run_two_conn_expect(
            "f1b_journal_append_then_frontier_guard",
            [
                (pr935_timeout, ()),
                (pr935_lock_daily_pair, (pair_ab,)),
                (pr935_insert_journal, (pair_ab, "2026-12-18", "snap-ab-2", _h64("a"), '{"net_return_delta":0.02}', _h64("b"), pair_ab, "2026-12-18", pair_ab, "2026-12-18", _h64("a"))),
            ],
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (LOCKS["paired_nav_journal.advisory_lock"], (pair_ab,)),
                (LOCKS["paired_nav_journal.lock_for_share"], (stale_frontier_ab,)),
                (b3_journal_guard_sql, (stale_frontier_ab,)),
            ],
            expect_b_blocks=True,
            expect_b_error_substr="nav_promotion_journal_frontier_changed",
        )

        # --- F1(b) Scenario 2 (Reverse B->A): 954-b3 frontier guard blocks PR #935 journal append until promotion commits ---
        pair_ba = "pair-f1b-ba"
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute(
                pr935_insert_journal,
                (pair_ba, "2026-12-17", "snap-ba-1", None, '{"net_return_delta":0.01}', _h64("c"), pair_ba, "2026-12-17", pair_ba, "2026-12-17", ""),
            )
        self.pg_conn.commit()
        valid_frontier_ba = json.dumps([{"pair_id": pair_ba, "accounted_sessions": 1, "last_session_date": "2026-12-17", "last_journal_checksum": _h64("c")}])
        _run_two_conn_expect(
            "f1b_frontier_guard_then_journal_append",
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (LOCKS["paired_nav_journal.advisory_lock"], (pair_ba,)),
                (LOCKS["paired_nav_journal.lock_for_share"], (valid_frontier_ba,)),
                (b3_journal_guard_sql, (valid_frontier_ba,)),
            ],
            [
                (pr935_timeout, ()),
                (pr935_lock_daily_pair, (pair_ba,)),
                (pr935_insert_journal, (pair_ba, "2026-12-18", "snap-ba-2", _h64("c"), '{"net_return_delta":0.02}', _h64("d"), pair_ba, "2026-12-18", pair_ba, "2026-12-18", _h64("c"))),
            ],
            expect_b_blocks=True,
            expect_b_error_substr=None,
        )

        # --- F1(b) Mutation RED Proof: reverting lock name to old `learning:paired_nav_journal:` fails to wait & passes stale guard ---
        pair_mut = "pair-f1b-mut"
        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute(
                pr935_insert_journal,
                (pair_mut, "2026-12-17", "snap-mut-1", None, '{"net_return_delta":0.01}', _h64("e"), pair_mut, "2026-12-17", pair_mut, "2026-12-17", ""),
            )
        self.pg_conn.commit()
        stale_frontier_mut = json.dumps([{"pair_id": pair_mut, "accounted_sessions": 1, "last_session_date": "2026-12-17", "last_journal_checksum": _h64("e")}])
        broken_journal_lock = "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_journal:' || $1::text, 0))"
        _run_two_conn_expect(
            "f1b_mutation_red_reverted_lock_name",
            [
                (pr935_timeout, ()),
                (pr935_lock_daily_pair, (pair_mut,)),
                (pr935_insert_journal, (pair_mut, "2026-12-18", "snap-mut-2", _h64("e"), '{"net_return_delta":0.02}', _h64("f"), pair_mut, "2026-12-18", pair_mut, "2026-12-18", _h64("e"))),
            ],
            [
                (LOCKS["paired_nav_journal.lock_timeout"], ()),
                (broken_journal_lock, (pair_mut,)),
                (LOCKS["paired_nav_journal.lock_for_share"], (stale_frontier_mut,)),
                (b3_journal_guard_sql, (stale_frontier_mut,)),
            ],
            expect_b_blocks=False,
            expect_b_error_substr=None,
        )

    # ------------------------------------------------------------------
    # 6. Live PG16 HTTP bridge execution of real TS `ensureEntryModelReplayReportTablePg`
    # ------------------------------------------------------------------

    def test_06_live_pg16_entry_model_replay_schema_verifier(self) -> None:
        import psycopg  # type: ignore[import-not-found]

        self.executed_variants.add("system_meta:variant:entry_model_replay_pg_schema_check")
        dsn = self.pg_dsn

        class _PgBridgeHandler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                req = json.loads(self.rfile.read(length).decode("utf-8"))
                sql = str(req["sql"])
                params = tuple(req.get("params", []))
                if any(kw in sql.upper() for kw in ("CREATE ", "ALTER ", "DROP ", "INSERT ", "UPDATE ", "DELETE ")):
                    self.send_response(400)
                    self.end_headers()
                    self.wfile.write(b"DDL/DML forbidden in PG schema verifier")
                    return
                with psycopg.connect(dsn) as conn:
                    with psycopg.RawCursor(conn) as cur:
                        cur.execute(sql, params or None)
                        cols = [d.name for d in (cur.description or [])]
                        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
                body = json.dumps({"rows": rows}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

        tsx_bin = REPO_ROOT / "worker/node_modules/.bin/tsx"
        tsx_cmd = str(tsx_bin) if tsx_bin.exists() else shutil.which("tsx")
        if tsx_cmd:
            server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _PgBridgeHandler)
            port = server.server_address[1]
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                env = {**os.environ, "SV_PG_SCHEMA_BRIDGE_URL": f"http://127.0.0.1:{port}/query"}
                proc = subprocess.run(
                    [tsx_cmd, "worker/src/lib/p1LearningB3PgSchema.test.ts"],
                    cwd=str(REPO_ROOT),
                    env=env,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(
                    proc.returncode,
                    0,
                    f"Real TS PG schema test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
                )
                self.assertIn("live PG16 bridge", proc.stdout)
            finally:
                server.shutdown()
                server.server_close()
        else:
            with psycopg.RawCursor(self.pg_conn) as cur:
                cur.execute(
                    VARIANTS["system_meta:variant:entry_model_replay_pg_schema_check"].pg_sql,
                    (["entry_model_replay_reports", "idx_entry_model_replay_reports_date", "idx_entry_model_replay_reports_gate"],),
                )
                self.assertEqual(len(cur.fetchall()), 3)

    # ------------------------------------------------------------------
    # 7. Completeness & SPEC #7 Live SHA-256 Lockfile Verification
    # ------------------------------------------------------------------

    def test_99_all_167_statements_and_7_variants_executed_and_sha_locked(self) -> None:
        self.assertEqual(sorted(set(CATALOG.keys()) - self.executed_keys), [], "Not all 167 catalog statements ran live")
        self.assertEqual(sorted(set(VARIANTS.keys()) - self.executed_variants), [], "Not all 7 secondary variants ran live")

        entries = build_b3_sha_lock_entries(REPO_ROOT)
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK") == "1" or os.environ.get("SV_WRITE_B3_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"Live parity SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
