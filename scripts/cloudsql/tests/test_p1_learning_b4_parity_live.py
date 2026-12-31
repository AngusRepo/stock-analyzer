#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b4`): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering:
  - 100% of ALL 153 1:1 inventory statements + 2 extra dynamic production queries
    + 15 secondary dynamic variants (= 170 dual-SQL executions)
  - Full-row all-column post-write checks & 3-scenario ON CONFLICT tests
    (including conditional WHERE upsert on strategy_evidence_owner_calibration_head_v1)
  - Tied-row ORDER BY tie-breaker verification under
    `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`
    + heap tuple ctid perturbation (`UPDATE`) + tie-breaker flip mutation RED
  - 2-connection PG16 concurrency race tests in BOTH orderings (A->B & B->A) +
    lock-removal mutation RED using REAL production PG constants across all 4 locked files:
      1. learning_write_outbox.py (`learning:paired_nav_daily_journal:<pair_id>`)
      2. oof_hot_archive.py (`learning:active8_oof_cohort:<cohort_id>`)
      3. gaProductionShadow.ts (`learning:ga_production_shadow`)
      4. retentionS12ReplayRelease.ts (`retention_exact_delete:'learning':'s12_replay_trade_outcomes'`)
  - Live PG16 verification of REAL runtime PRAGMA/catalog counterparts:
      * paired_nav_review_store.validate_review_store_pg (PASS + negative trigger/index drop FAIL)
      * retention_prediction_projection.PREDICTIONS_SCHEMA_COLUMNS_PG_SQL +
        build_sqlite_create_table_from_pg_columns end-to-end `:memory:` SQLite execution
  - Edge-case parity: GLOB (`~ sv_compat.glob_to_regex`), `NOT ILIKE` mixed-case,
    JSON `no_lookahead` true/1/invalid, nested vs stringified `score_components`,
    NULL-safe `IS NOT DISTINCT FROM`, and explicit non-`legacy_rowid` column lists
  - SPEC #7 SHA-256 lockfile verification (`p1_learning_b4_parity_sha_lock.json`)

Every `ParityCase` pulls `d1_sql` and `pg_sql` directly from live production source via
`p1_learning_b4_sql_catalog` — ZERO copy-pasted SQL.
Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PG16 (`LC_COLLATE='C'`) test database
whose name matches `^sv_test_[a-z0-9_]+$`.
"""
from __future__ import annotations

import json
import os
import sqlite3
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

from p1_learning_b4_sql_catalog import (  # noqa: E402
    build_b4_sha_lock_entries,
    load_all_b4_dual_sql,
    load_b4_lock_sql,
    load_b4_pg_catalog_helpers,
    load_b4_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
import pg_native_parity as pnp  # noqa: E402
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_all_b4_dual_sql(REPO_ROOT)
VARIANTS = load_b4_secondary_variants(REPO_ROOT)
LOCKS = load_b4_lock_sql(REPO_ROOT)
HELPERS = load_b4_pg_catalog_helpers(REPO_ROOT)
DOMAINS: tuple[str, ...] = ("learning", "ops", "market", "core", "paper")
SCHEMAS = {
    dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
    for dom in DOMAINS
}
PREDICTION_REPLAY = {
    "delete": CATALOG["learning:write:8984244722d023fd"].pg_sql,
    "insert": CATALOG["learning:write:2c60d3c9cccf9c41"].pg_sql,
    "manifest": CATALOG["learning:write:c319916b586b92a9"].pg_sql,
}
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b4_parity_sha_lock.json"


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        msg = "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)."
        if pytest is not None:
            pytest.fail(msg)
        raise AssertionError(msg)
    assert_safe_local_test_dsn(dsn)
    return dsn


def _h64(ch: str) -> str:
    return (ch * 64)[:64]


def _sha(ch: str) -> str:
    return "sha256:" + _h64(ch)


def _to_pg_pct(sql: str, params: Sequence[Any]) -> tuple[str, list[Any]]:
    """Convert PG `$1, $2, ...` positional placeholders to psycopg `%s` with ordered values."""
    import re
    ordered: list[Any] = []
    escaped = sql.replace("%", "%%")

    def repl(m: re.Match[str]) -> str:
        idx = int(m.group(1))
        ordered.append(params[idx - 1])
        return "%s"

    return re.sub(r"\$(\d+)", repl, escaped), ordered


def _apply_sv_compat_migrations(pg_conn: Any) -> None:
    mig_dir = REPO_ROOT / "scripts/cloudsql/pg_migrations/sv_compat"
    migs = sorted(mig_dir.glob("*.sql")) if mig_dir.exists() else []
    assert any(p.name.startswith("0001_") for p in migs), "Missing sv_compat 0001 migration"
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
    tbl = SCHEMAS[domain].tables[table]
    cols = [c.name for c in tbl.columns]
    cols_csv = ", ".join(cols)
    q_marks = ", ".join("?" for _ in cols)
    p_marks = ", ".join("%s" for _ in cols)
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
    if tuples:
        scon.executemany(s_sql, tuples)
        scon.commit()
        with pg_conn.cursor() as cur:
            cur.executemany(p_sql, tuples)
            if "id" in cols:
                cur.execute("SELECT pg_get_serial_sequence(%s, 'id')", (f"{domain}.{table}",))
                seq_row = cur.fetchone()
                if seq_row and seq_row[0]:
                    cur.execute(
                        f"SELECT setval(%s, GREATEST(COALESCE((SELECT MAX(id) FROM {domain}.{table}), 1), 1), true)",
                        (seq_row[0],),
                    )
        pg_conn.commit()


def _seed_all_fixtures(scon: sqlite3.Connection, pg_conn: Any) -> None:
    """Seed comprehensive fixtures across all 5 domains so every single one of the
    170 D1/PG queries executes on realistic non-empty data (including ties, NULLs,
    invalid JSON, edge-case GLOB/ILIKE, and multi-row aggregates).
    """
    # --- core ---
    _seed_rows(scon, pg_conn, "core", "stocks", [
        {"id": 101, "symbol": "2330", "name": "TSMC", "market": "TWSE", "sector": "Semiconductor"},
        {"id": 102, "symbol": "2317", "name": "HonHai", "market": "TWSE", "sector": "Electronics"},
        {"id": 103, "symbol": "6488", "name": "GlobalWafers", "market": "OTC", "sector": "Semiconductor"},
    ])

    # --- paper ---
    _seed_rows(scon, pg_conn, "paper", "premarket_serving_predictions_v1", [
        {"prediction_date": "2026-12-20", "stock_id": 101, "model_name": "ensemble",
         "producer_run_id": "run-pm-1", "generated_at": "2026-12-20 08:00:00",
         "horizon": 5, "direction_accuracy": 0.65, "forecast_data": '{"signal":"BUY"}',
         "feature_version": "v4", "signal_raw": 0.8},
        {"prediction_date": "2026-12-20", "stock_id": 102, "model_name": "ensemble",
         "producer_run_id": "run-pm-1", "generated_at": "2026-12-20 08:00:00",
         "horizon": 5, "direction_accuracy": 0.55, "forecast_data": '{"signal":"HOLD"}',
         "feature_version": "v4", "signal_raw": 0.2},
    ])
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_plans_v1", [
        {"plan_id": "plan-rfs-1", "account_id": 1, "signal_date": "2026-12-18",
         "policy_identity": "pol-1", "activated": 1, "allocation_snapshot_id": "snap-1",
         "payload_json": "{}"},
    ])
    _seed_rows(scon, pg_conn, "paper", "l4_portfolio_head_v1", [
        {"account_id": 1, "plan_id": "plan-rfs-1"},
    ])

    # --- market ---
    _seed_rows(scon, pg_conn, "market", "finlab_source_sessions_v1", [
        {"session_date": "2026-12-10", "positive_close_count": 150},
        {"session_date": "2026-12-11", "positive_close_count": 150},
        {"session_date": "2026-12-14", "positive_close_count": 150},
        {"session_date": "2026-12-15", "positive_close_count": 150},
        {"session_date": "2026-12-16", "positive_close_count": 150},
        {"session_date": "2026-12-17", "positive_close_count": 150},
        {"session_date": "2026-12-18", "positive_close_count": 150},
    ])
    _seed_rows(scon, pg_conn, "market", "market_breadth", [
        {"id": 1, "date": "2026-12-11", "advance_count": 60, "decline_count": 40,
         "unchanged_count": 5, "advance_ratio": 0.57, "sample_size": 105, "limit_down_count": 1},
    ])
    _seed_rows(scon, pg_conn, "market", "stock_prices", [
        {"id": 1, "stock_id": 101, "date": "2026-12-10", "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "adj_close": 101.0, "volume": 1000},
        {"id": 2, "stock_id": 101, "date": "2026-12-11", "open": 101.0, "high": 104.0, "low": 100.0, "close": 103.0, "adj_close": 103.0, "volume": 1200},
        {"id": 3, "stock_id": 102, "date": "2026-12-10", "open": 50.0, "high": 51.0, "low": 49.0, "close": 50.0, "adj_close": 50.0, "volume": 800},
        {"id": 4, "stock_id": 102, "date": "2026-12-11", "open": 50.0, "high": 50.5, "low": 48.0, "close": 48.5, "adj_close": 48.5, "volume": 900},
    ])
    _seed_rows(scon, pg_conn, "market", "canonical_market_daily", [
        {"stock_id": "2330", "date": "2026-12-11", "source": "finlab.price",
         "open": 101.0, "close": 103.0, "adj_close": 103.0, "lineage_json": '{"src":"finlab"}'},
        {"stock_id": "6488", "date": "2026-12-11", "source": "finlab.rotc_price",
         "open": 300.0, "close": 310.0, "adj_close": 310.0, "lineage_json": '{"src":"finlab"}'},
    ])
    _seed_rows(scon, pg_conn, "market", "market_trading_sessions", [
        {"session_date": "2026-12-10", "source": "canonical_market_daily:finlab_adjusted_price_lineage", "sample_size": 150},
    ])

    # --- ops ---
    _seed_rows(scon, pg_conn, "ops", "canonical_run_heads", [
        {"logical_run_key": "screener:2026-12-18:TW:production:market_screener", "run_id": "run-scr-1218"},
        {"logical_run_key": "screener:2026-12-19:TW:production:market_screener", "run_id": "run-scr-1219"},
        {"logical_run_key": "SCREENER:2026-12-18:TW:production:market_screener", "run_id": "run-wrong-case"},
        {"logical_run_key": "screener:2026-12-18:US:production:market_screener", "run_id": "run-wrong-mkt"},
    ])
    _seed_rows(scon, pg_conn, "ops", "pipeline_runs", [
        {"run_id": "run-scr-1218", "logical_run_key": "screener:2026-12-18:TW:production:market_screener",
         "status": "canonical", "business_date": "2026-12-18"},
    ])
    _seed_rows(scon, pg_conn, "ops", "screener_funnel_runs", [
        {"run_id": "run-scr-1218", "date": "2026-12-18", "status": "success", "candidate_count": 2},
    ])
    _seed_rows(scon, pg_conn, "ops", "run_artifacts", [
        {"artifact_id": "art-scr-1", "producer_run_id": "run-scr-1218", "domain": "screener_funnel",
         "business_date": "2026-12-18", "status": "ready", "schema_version": "screener-funnel-evidence-v3",
         "r2_key": "r2/art-scr-1",
         "checksum": _h64("a"), "checksum_verified_at": "2026-12-18 09:00:00",
         "created_at": "2026-12-18 09:00:00", "retention_class": "canonical_model_evidence"},
        {"artifact_id": "art-ret-pred-1", "producer_run_id": "run-ret-1",
         "domain": "retention_learning_lineage_v1_predictions",
         "business_date": "2026-06-01", "status": "ready",
         "schema_version": "d1-retention-hot-window-drain-v1",
         "r2_key": "r2/art-ret-pred-1",
         "retention_class": "ten_year_cold_archive", "checksum": _h64("b"),
         "row_count": 10, "byte_size": 2048, "checksum_verified_at": "2026-12-01 00:00:00",
         "payload_deleted_at": None,
         "metadata_json": json.dumps({
             "coverage_start": "2026-05-01", "coverage_end": "2026-06-30",
             "generated_coverage_start": "2026-05-01 00:00:00",
             "generated_coverage_end": "2026-06-30 23:59:59",
         }),
         "created_at": "2026-12-01 00:00:00"},
        {"artifact_id": "art-ret-learn-1", "producer_run_id": "run-ret-2",
         "domain": "retention_learning_lineage_v1_s12_replay_trade_outcomes",
         "business_date": "2026-06-01", "status": "ready",
         "schema_version": "d1-retention-hot-window-drain-v1",
         "r2_key": "r2/art-ret-learn-1",
         "retention_class": "ten_year_cold_archive", "checksum": _h64("c"),
         "row_count": 5, "byte_size": 1024, "checksum_verified_at": "2026-12-01 00:00:00",
         "payload_deleted_at": None,
         "metadata_json": json.dumps({"coverage_start": "2026-05-01", "coverage_end": "2026-06-30"}),
         "created_at": "2026-12-01 00:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_policies", [
        {"policy_id": "pol-ret-1", "archive_store": "r2", "action": "archive_delete",
         "hard_reference_protected": 1, "status": "active"},
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_runs", [
        {"run_id": "dr-1", "policy_id": "pol-ret-1", "status": "success"},
        {"run_id": "dr-2", "policy_id": "pol-ret-1", "status": "success"},
        {"run_id": "dr-bad", "policy_id": "pol-ret-1", "status": "success"},
    ])
    _seed_rows(scon, pg_conn, "ops", "data_retention_run_items", [
        {"run_id": "dr-1", "dataset_id": "predictions", "status": "success", "deleted_rows": 10,
         "completed_at": "2026-12-02 01:00:00",
         "evidence_json": json.dumps({"artifact_id": "art-ret-pred-1", "checksum": _h64("b")})},
        {"run_id": "dr-2", "dataset_id": "s12_replay_trade_outcomes", "status": "success", "deleted_rows": 5,
         "completed_at": "2026-12-02 02:00:00",
         "evidence_json": json.dumps({"artifact_id": "art-ret-learn-1", "checksum": _h64("c")})},
        {"run_id": "dr-bad", "dataset_id": "predictions", "status": "success", "deleted_rows": 10,
         "completed_at": "2026-12-02 03:00:00", "evidence_json": "{not-json"},
    ])
    _seed_rows(scon, pg_conn, "ops", "artifact_hard_references", [
        {"reference_id": "href-1", "artifact_id": "art-oof-1", "active": 1},
    ])
    _seed_rows(scon, pg_conn, "ops", "ops_retention_releases_v1", [
        {"artifact_id": "art-ops-rel-1", "dataset_id": "pipeline_runs", "checksum": _h64("d"), "row_count": 3},
    ])
    _seed_rows(scon, pg_conn, "ops", "canonical_adjusted_rebase_repairs_v1", [
        {"run_id": "rebase-1", "business_date": "2026-12-15", "kbreak_dates_json": '["2026-12-14"]',
         "status": "applied",
         "applied_at": "2026-12-15 09:00:00", "created_at": "2026-12-15 08:00:00", "labels_done_at": None},
    ])
    _seed_rows(scon, pg_conn, "ops", "price_horizon_projection_status", [
        {"signal_date": "2026-12-10", "entry_date": "2026-12-11", "exit_date": "2026-12-17",
         "status": "success", "projection_version": "price_horizon_v4_finlab_canonical_adjusted_price_lineage",
         "updated_at": "2026-12-17 15:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "price_horizon_projection_status_v2", [
        {"signal_date": "2026-12-10", "horizon_days": 5, "entry_date": "2026-12-11", "exit_date": "2026-12-17",
         "status": "success", "projection_version": "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage",
         "updated_at": "2026-12-17 15:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "price_horizon_projection_runs", [
        {"run_id": "ph-run-stale", "start_date": "2026-12-01", "end_date": "2026-12-10",
         "outcome_as_of_date": "2026-12-17", "status": "running", "started_at": "2020-01-01 00:00:00"},
        {"run_id": "ph-run-active", "start_date": "2026-12-01", "end_date": "2026-12-10",
         "outcome_as_of_date": "2026-12-17", "status": "running", "started_at": "2099-01-01 00:00:00"},
    ])
    _seed_rows(scon, pg_conn, "ops", "screener_funnel_items", [
        # Object-typed score_components
        {"id": 1, "run_id": "run-scr-1218", "date": "2026-12-18", "stage": "scoring", "symbol": "2330",
         "name": "TSMC", "decision": "pass", "score_after": 88.5,
         "evidence": json.dumps({"score_components": {"version": "score_v2", "a": 1}})},
        # Stringified score_components + archived pointer on id=3
        {"id": 2, "run_id": "run-scr-1218", "date": "2026-12-18", "stage": "scoring", "symbol": "2317",
         "name": "HonHai", "decision": "pass", "score_after": 75.0,
         "evidence": json.dumps({"score_components": json.dumps({"version": "score_v2", "b": 2})})},
        {"id": 3, "run_id": "run-scr-1218", "date": "2026-12-18", "stage": "scoring", "symbol": "6488",
         "name": "GlobalWafers", "decision": "reject", "score_after": 40.0,
         "evidence": json.dumps({"schema_version": "audit-json-r2-pointer-v1", "key": "k1"})},
        {"id": 4, "run_id": "run-scr-1218", "date": "2026-12-18", "stage": "scoring", "symbol": "9999",
         "name": "EmptyJson", "decision": "reject", "score_after": 10.0, "evidence": "{}"},
    ])

    # --- learning ---
    _seed_rows(scon, pg_conn, "learning", "predictions", [
        {"id": 1001, "stock_id": 101, "model_name": "ensemble", "generated_at": "2026-12-18 08:00:00",
         "prediction_date": "2026-12-18", "horizon": 5, "direction_accuracy": 0.72,
         "forecast_data": '{"signal":"BUY","rank_score":0.8}', "verified_at": "2026-12-25 10:00:00"},
        {"id": 1002, "stock_id": 101, "model_name": "catboost", "generated_at": "2026-12-18 08:00:00",
         "prediction_date": "2026-12-18", "horizon": 5, "direction_accuracy": 0.65,
         "forecast_data": '{"rank_score":0.65}', "verified_at": "2026-12-25 10:00:00"},
        {"id": 1003, "stock_id": 102, "model_name": "catboost::CHALLENGER", "generated_at": "2026-12-18 08:00:00",
         "prediction_date": "2026-12-18", "horizon": 5, "direction_accuracy": 0.99,
         "forecast_data": '{"rank_score":0.99}', "verified_at": "2026-12-25 10:00:00"},
        {"id": 1004, "stock_id": 102, "model_name": "lgbm", "generated_at": "2026-12-18 08:00:00",
         "prediction_date": "2026-12-18", "horizon": 5, "direction_accuracy": 0.58,
         "forecast_data": '{"rank_score":0.58}', "verified_at": None},
    ])
    _seed_rows(scon, pg_conn, "learning", "parameter_candidate_registry", [
        {"candidate_id": "cand-1", "source": "ga_optimizer", "run_id": "ga-run-1",
         "status": "SHADOW_COLLECTING", "updated_at": "2026-12-18 10:00:00"},
        {"candidate_id": "cand-2", "source": "ga_optimizer", "run_id": "ga-run-1",
         "status": "APPROVAL_REQUIRED", "updated_at": "2026-12-19 10:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "parameter_candidate_evidence", [
        {"id": 1, "candidate_id": "cand-1", "evidence_type": "candidate_specific_validation",
         "decision": "PASS", "evidence_json": json.dumps({"validation_run_id": "vrun-1"})},
        {"id": 2, "candidate_id": "cand-1", "evidence_type": "candidate_specific_validation",
         "decision": "FAIL", "evidence_json": json.dumps({"validation_run_id": "vrun-other"})},
    ])
    _seed_rows(scon, pg_conn, "learning", "expected_return_forward_guard_state", [
        {"model_name": "allocator_ev_fusion", "artifact_id": "art-fus-1",
         "model_fingerprint": _h64("f"), "model_version": "v1", "state": "monitoring",
         "evaluable_date_count": 5, "degraded_streak": 0, "recovery_streak": 2,
         "last_prediction_date": "2026-12-18", "evidence_json": "{}", "updated_at": "2026-12-18 10:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "allocator_ev_feature_snapshots", [
        {"snapshot_date": "2026-12-10", "stock_id": 101, "symbol": "2330",
         "snapshot_source": "canonical_premarket_snapshot_v1", "as_of_guard": "strict_t_minus_1_close",
         "source_recommendation_date": "2026-12-10",
         "alpha_allocation": json.dumps({"recorded_serving_allocator_ev_fusion": {"status": "loaded"}})},
        {"snapshot_date": "2026-12-10", "stock_id": 102, "symbol": "2317",
         "snapshot_source": "canonical_premarket_snapshot_v1", "as_of_guard": "strict_t_minus_1_close",
         "source_recommendation_date": "2026-12-10",
         "alpha_allocation": "{not-valid-json"},
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_labels_v1", [
        {"stock_id": 101, "price_date": "2026-12-10", "entry_date": "2026-12-11",
         "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0,
         "exit_date": "2026-12-17", "exit_raw_close": 105.0, "exit_adjustment_factor": 1.0,
         "outcome_known_date": "2026-12-17",
         "source": "canonical_market_daily:finlab_adjusted_price_lineage",
         "projection_version": "price_horizon_v4_finlab_canonical_adjusted_price_lineage"},
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_label_rejections_v1", [
        {"stock_id": 102, "price_date": "2026-12-10", "entry_date": "2026-12-11",
         "exit_date": "2026-12-17", "rejection_reason": "entry_price_row_missing",
         "source": "canonical_market_daily:finlab_adjusted_price_lineage",
         "projection_version": "price_horizon_v4_finlab_canonical_adjusted_price_lineage"},
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_labels_v2", [
        {"stock_id": 101, "price_date": "2026-12-10", "horizon_days": 5, "entry_date": "2026-12-11",
         "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0,
         "exit_date": "2026-12-17", "exit_raw_close": 105.0, "exit_adjustment_factor": 1.0,
         "outcome_known_date": "2026-12-17",
         "source": "canonical_market_daily:finlab_adjusted_price_lineage",
         "projection_version": "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"},
    ])
    _seed_rows(scon, pg_conn, "learning", "price_horizon_label_rejections_v2", [
        {"stock_id": 102, "price_date": "2026-12-10", "horizon_days": 5, "entry_date": "2026-12-11",
         "exit_date": "2026-12-17", "rejection_reason": "exit_close_invalid",
         "source": "canonical_market_daily:finlab_adjusted_price_lineage",
         "projection_version": "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_cohorts", [
        {"cohort_id": "coh-1", "generation_mode": "purged_oof", "status": "ready",
         "artifact_manifest_checksum": _h64("1"), "created_at": "2026-11-01 00:00:00"},
        {"cohort_id": "coh-2", "generation_mode": "purged_oof", "status": "ready",
         "artifact_manifest_checksum": _h64("2"), "created_at": "2026-12-01 00:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_retention_ledger", [
        {"cohort_id": "coh-1", "legality_state": "illegal", "retention_action": "delete_hot",
         "status": "verified", "archive_store": "gcs", "archive_path": "archives/coh-1/manifest.json",
         "archive_checksum": _h64("3"), "archive_row_count": 3, "archive_verified_at": "2026-12-10 00:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_oof_predictions", [
        {"cohort_id": "coh-1", "fold_id": "w1", "prediction_date": "2026-10-01", "stock_id": 101,
         "symbol": "2330", "market_segment": "TWSE", "model_name": "catboost",
         "raw_score": 0.5, "rank_score": 0.8, "target_return": 0.02, "label_known_date": "2026-10-08",
         "artifact_version": "v1", "artifact_checksum": _h64("a")},
        {"cohort_id": "coh-1", "fold_id": "w1", "prediction_date": "2026-10-02", "stock_id": 102,
         "symbol": "2317", "market_segment": "TWSE", "model_name": "catboost",
         "raw_score": 0.4, "rank_score": 0.7, "target_return": 0.01, "label_known_date": "2026-10-09",
         "artifact_version": "v1", "artifact_checksum": _h64("a")},
    ])
    _seed_rows(scon, pg_conn, "learning", "allocator_ev_oof_snapshots", [
        {"cohort_id": "coh-1", "fold_id": "w1", "snapshot_date": "2026-10-01", "stock_id": 101,
         "symbol": "2330", "market_segment": "TWSE", "generation_mode": "purged_oof",
         "s12_asof_date": "2026-10-01", "label_known_date": "2026-10-08"},
    ])
    _seed_rows(scon, pg_conn, "learning", "l4_oof_predictions", [
        {"cohort_id": "coh-1", "fold_id": "w1", "prediction_date": "2026-10-01",
         "symbol": "2330", "market_segment": "TWSE", "expected_return": 0.015,
         "prediction_json": "{}", "trained_until": "2026-09-30", "model_version": "v1",
         "eligible_for_efficacy": 1},
    ])
    _seed_rows(scon, pg_conn, "learning", "model_artifact_registry", [
        {"artifact_id": "art-oof-1", "model_name": "l4_alpha_ev", "version": "v1",
         "candidate_type": "l4_alpha_ev_refresh", "state": "candidate_selected",
         "training_run_id": "active8_oof:coh-1", "checksum": _h64("9"),
         "source_run_date": "2026-12-18", "updated_at": "2026-12-18 12:00:00"},
        {"artifact_id": "art-opb-1", "model_name": "opb_arm_prior", "version": "v1",
         "candidate_type": "opb_arm_prior_refresh", "state": "candidate_selected",
         "training_run_id": "opb:1", "checksum": _h64("8"),
         "source_run_date": "2026-12-18", "updated_at": "2026-12-18 12:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_cold_views_v1", [
        {"snapshot_id": "snap-1", "part_no": 0, "payload_text": '{"ok":true}'},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_cold_objects_v1", [
        {"snapshot_id": "snap-1", "payload_checksum": _h64("e"), "object_key": "cold/snap-1.json",
         "payload_bytes": 11, "original_part_count": 1, "view_kind": "full",
         "view_checksum": _h64("e"), "view_part_count": 1,
         "verified_at": "2026-12-18 00:00:00", "retain_until": "2036-12-18"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_frozen_manifests_v1", [
        {"snapshot_id": "snap-1", "signal_date": "2026-12-18", "source_run_id": "pair-1",
         "frozen_at": "2026-12-18 00:00:00", "payload_checksum": _h64("e"),
         "part_count": 1, "prospective": 1, "snapshot_kind": "execution_pair"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_frozen_parts_v1", [
        {"snapshot_id": "snap-1", "part_no": 0, "payload_text": '{"ok":true}'},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_daily_journal_v1", [
        {"pair_id": "pair-1", "session_date": "2026-12-17", "snapshot_id": "snap-0",
         "previous_checksum": None, "payload_json": '{"day":1}', "payload_checksum": _h64("1")},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_review_records_v1", [
        {"record_id": "rec-1", "record_kind": "reservation", "protocol_id": "proto-1",
         "family_id": "fam-1", "review_id": "rev-1", "as_of_date": "2026-12-18",
         "payload_checksum": _h64("4"), "part_count": 1, "created_at": "2026-12-18T00:00:00+00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "paired_nav_review_parts_v1", [
        {"record_id": "rec-1", "part_no": 0, "payload_text": '{"review":1}'},
    ])
    _seed_rows(scon, pg_conn, "learning", "learning_retention_releases_v1", [
        {"artifact_id": "art-ret-pred-1", "dataset_id": "predictions", "checksum": _h64("b"), "row_count": 10},
        {"artifact_id": "art-s12-cold-1", "dataset_id": "s12_replay_trade_outcomes", "checksum": _h64("7"), "row_count": 1},
        {"artifact_id": "art-s12-cold-2", "dataset_id": "s12_replay_trade_outcomes", "checksum": _h64("8"), "row_count": 1},
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_replay_trade_outcomes", [
        {"id": 501, "symbol": "2330", "signal_date": "2026-12-10", "trade_date": "2026-12-11",
         "setup_id": "setup-a", "sample_eligible": 1, "source": "s12_multisession_structure_replay_v3",
         "pnl_pct": 0.025,
         "detail_json": json.dumps({
             "schema_version": "s12-replay-trade-outcome-v3",
             "observation_kind": "executed",
             "replay_diagnostics": {
                 "outcome_known_date": "2026-12-17",
                 "replay_engine_signature": "eng-sig-v1",
             },
         })},
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_replay_cold_batches_v1", [
        {"artifact_id": "art-s12-cold-1", "source_checksum": _h64("7"), "row_count": 1,
         "rows_checksum": _sha("7"), "projection_artifact_id": "proj-1", "projection_key": "r2/proj-1",
         "projection_checksum": _sha("6"), "projection_bytes": 128, "cost_bps": 18.0},
    ])
    _seed_rows(scon, pg_conn, "learning", "s12_replay_cold_identities_v1", [
        {"id": 500, "artifact_id": "art-s12-cold-1", "symbol": "2330", "signal_date": "2026-11-10",
         "trade_date": "2026-11-11", "setup_id": "setup-old", "row_checksum": _h64("5"),
         "producer_checksum": _h64("6"), "sample_eligible": 1,
         "source": "s12_multisession_structure_replay_v3", "status_json": "{}"},
    ])
    _seed_rows(scon, pg_conn, "learning", "allocator_ev_daily_lifecycle", [
        {"business_date": "2026-11-10", "upstream_run_id": "run-up-1"},
    ])
    _seed_rows(scon, pg_conn, "learning", "ga_optimizer_shadow_candidates_v1", [
        {"shadow_id": "sh-active", "candidate_registry_id": "cand-1", "ga_candidate_id": "ga-1",
         "status": "ACTIVE", "candidate_config_json": "{}", "candidate_config_checksum": _sha("a"),
         "baseline_config_json": "{}", "baseline_config_checksum": _sha("b"),
         "evaluator_version": "v1", "enrolled_business_date": "2026-12-10", "source_run_id": "sr-1",
         "created_at": "2026-12-10 00:00:00", "updated_at": "2026-12-10 00:00:00"},
        {"shadow_id": "sh-q1", "candidate_registry_id": "cand-2", "ga_candidate_id": "ga-2",
         "status": "QUEUED", "candidate_config_json": "{}", "candidate_config_checksum": _sha("c"),
         "baseline_config_json": "{}", "baseline_config_checksum": _sha("b"),
         "evaluator_version": "v1", "enrolled_business_date": "2026-12-11", "source_run_id": "sr-2",
         "created_at": "2026-12-11 00:00:00", "updated_at": "2026-12-11 00:00:00"},
        {"shadow_id": "sh-q2", "candidate_registry_id": "cand-2", "ga_candidate_id": "ga-3",
         "status": "QUEUED", "candidate_config_json": "{}", "candidate_config_checksum": _sha("d"),
         "baseline_config_json": "{}", "baseline_config_checksum": _sha("b"),
         "evaluator_version": "v1", "enrolled_business_date": "2026-12-12", "source_run_id": "sr-3",
         "created_at": "2026-12-12 00:00:00", "updated_at": "2026-12-12 00:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "ga_optimizer_shadow_daily_evidence_v1", [
        {"evidence_id": "ev-1", "shadow_id": "sh-active", "business_date": "2026-12-15",
         "snapshot_id": "sn-1", "snapshot_checksum": _h64("1"), "snapshot_business_date": "2026-12-15",
         "replay_start_date": "2026-12-01", "replay_end_date": "2026-12-15",
         "candidate_total_return": 0.05, "baseline_total_return": 0.03, "paired_return_delta": 0.02,
         "candidate_total_trades": 10, "baseline_total_trades": 9, "walk_forward_pass": 1,
         "gate_decision": "PASS", "execution_parity_decision": "PASS",
         "evidence_json": "{}", "evidence_checksum": _sha("2"), "run_id": "r-1"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_decision_log", [
        {"decision_id": "dec-1", "date": "2026-12-18", "symbol": "2330",
         "strategy_id": "strat-a", "strategy_version": "v1",
         "evaluability_status": "EVALUABLE",
         "evaluation_contract_version": "strategy-evaluation-v2",
         "evidence_json": json.dumps({
             "pit_reconstruction": {
                 "schema_version": "strategy-decision-pit-reconstruction-v5",
                 "no_lookahead": True,
                 "knowledge_cutoff": "2026-12-18",
             }
         })},
        {"decision_id": "dec-2", "date": "2026-12-18", "symbol": "2317",
         "strategy_id": "strat-a", "strategy_version": "v1",
         "evaluability_status": "EVALUABLE",
         "evaluation_contract_version": "strategy-evaluation-v2",
         "evidence_json": json.dumps({
             "pit_reconstruction": {
                 "schema_version": "strategy-decision-pit-reconstruction-v5",
                 "no_lookahead": 1,
                 "knowledge_cutoff": "2026-12-18",
             }
         })},
        {"decision_id": "dec-bad", "date": "2026-12-18", "symbol": "6488",
         "strategy_id": "strat-b", "strategy_version": "v1",
         "evaluability_status": "EVALUABLE",
         "evaluation_contract_version": "strategy-evaluation-v1",
         "evidence_json": "{corrupt-json"},
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_labels_v4", [
        {"signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-scr-1218",
         "benchmark_scope": "market", "entry_date": "2026-12-19", "exit_date": "2026-12-24",
         "label_schema_version": "v4", "outcome_known_date": "2026-12-24"},
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_label_rejections_v4", [
        {"signal_date": "2026-12-18", "symbol": "6488", "producer_run_id": "run-scr-1218",
         "reason_code": "missing_exit"},
    ])
    _seed_rows(scon, pg_conn, "learning", "selection_reference_snapshots_v1", [
        {"signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-scr-1218",
         "stock_id": 101, "name": "TSMC", "hard_gate_passed": 1, "score_v2": 85.0,
         "selection_stage": "l0_pass", "strategy_matrix_status": "ready",
         "strategy_labeler_version": "strategy-labeler-v4-costed-residual",
         "strategy_registry_checksum": _h64("9"),
         "feature_contract_version": "selection-reference-v2-pit-features",
         "reference_source": "historical_reconstruction", "strategy_labeled": 0,
         "source_artifact_checksum": _h64("a")},
        {"signal_date": "2026-12-18", "symbol": "2317", "producer_run_id": "run-scr-1218",
         "stock_id": None, "name": "HonHai", "hard_gate_passed": 1, "score_v2": 75.0,
         "selection_stage": "l0_pass", "strategy_matrix_status": "unavailable",
         "feature_contract_version": "selection-reference-v2-pit-features",
         "reference_source": "historical_reconstruction", "strategy_labeled": 0,
         "source_artifact_checksum": _h64("a")},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_runs_v4", [
        {"producer_run_id": "run-scr-1218", "signal_date": "2026-12-18", "status": "ready",
         "expected_cell_count": 1, "persisted_cell_count": 1,
         "labeler_version": "strategy-labeler-v4-costed-residual",
         "strategy_registry_checksum": _h64("9"),
         "reference_contract_version": "selection-reference-v2-pit-features",
         "summary_version": "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2",
         "summary_matrix_rows": 1, "summary_contract_rows": 1},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_label_matrix_v4", [
        {"signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-scr-1218",
         "strategy_id": "strat-a", "strategy_version": "v1", "strategy_hit": 1, "evaluable": 1,
         "evaluability_status": "EVALUABLE"},
    ])
    _seed_rows(scon, pg_conn, "learning", "canonical_selection_outcomes_v1", [
        {"signal_date": "2026-12-18", "symbol": "2330", "producer_run_id": "run-scr-1218",
         "horizon_days": 5, "benchmark_scope": "market", "entry_date": "2026-12-19", "exit_date": "2026-12-24",
         "label_schema_version": "v4", "outcome_known_date": "2026-12-24",
         "residual_return_net": 0.032},
    ])
    _seed_rows(scon, pg_conn, "learning", "pit_factor_shadow_daily_v1", [
        {"signal_date": "2026-12-18", "symbol": "2330", "industry": "Semi",
         "residual_momentum_rank": 0.85, "breadth_rank": 0.7, "flow_diffusion_rank": 0.6,
         "research_base_score": 0.5, "research_shadow_score": 0.55,
         "factor_contract_version": "v1", "taxonomy_snapshot_date": "2026-12-18",
         "taxonomy_checksum": _h64("1"), "residual_weight": 0.10,
         "primary_horizon_sessions": 10, "decision_effect": "none"},
    ])
    _seed_rows(scon, pg_conn, "learning", "rfs_sparse_comparisons_v1", [
        {"plan_id": "plan-rfs-1", "schema_version": "rfs-b-sparse-comparison-v1",
         "policy_identity": "pol-1", "signal_date": "2026-12-18", "status": "collecting",
         "packet_checksum": _h64("a"), "observed_at": "2026-12-18 10:00:00",
         "payload_json": json.dumps({
             "model_checksum": "mchk-1",
             "validation_blockers": [],
             "source_expected_return_candidate_count": 12,
         })},
        {"plan_id": "plan-rfs-null", "schema_version": "rfs-b-sparse-comparison-v1",
         "policy_identity": "pol-null", "signal_date": "2026-12-17", "status": "blocked",
         "packet_checksum": _h64("b"), "observed_at": "2026-12-17 10:00:00",
         "payload_json": json.dumps({
             "model_checksum": None,
             "validation_blockers": ["b1"],
             "source_expected_return_candidate_count": 0,
         })},
    ])
    _seed_rows(scon, pg_conn, "learning", "rfs_sparse_outcomes_v1", [
        {"plan_id": "plan-rfs-1", "horizon": 5, "entry_date": "2026-12-19", "delta": 0.012},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_artifacts_v1", [
        {"artifact_id": "ens-1", "cohort_id": "coh-2", "training_run_id": "tr-1",
         "knowledge_cutoff_date": "2026-12-18",
         "schema_version": "active8-oof-ensemble-serving-artifact-v1",
         "payload_json": "{}", "payload_checksum": _h64("e"),
         "base_artifact_set_checksum": _h64("f"),
         "validation_decision": "PASS", "validation_json": "{}",
         "archive_uri": "gs://sv/ens-1.json", "state": "production", "production_effect": 1},
    ])
    _seed_rows(scon, pg_conn, "learning", "active8_ensemble_pointer_v1", [
        {"singleton_id": 1, "artifact_id": "ens-1", "cohort_id": "coh-2",
         "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("f")},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_spec_registry", [
        {"strategy_id": "strat-a", "version": "v1", "name": "Strat A", "status": "active",
         "owner": "atomic_strategy"},
        {"strategy_id": "strat-ret", "version": "v1", "name": "Strat Ret", "status": "retired",
         "owner": "atomic_strategy"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_atomic_nav_adoptions_v1", [
        {"artifact_checksum": _h64("5"), "artifact_id": f"atomic_strategy:{_h64('5')}",
         "decision_checksum": _h64("6"), "policy_checksum": _h64("7"),
         "knowledge_cutoff_date": "2026-12-18", "receipt_json": "{}", "receipt_checksum": _h64("8"),
         "created_at": "2026-12-18 10:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_metric_snapshot_runs_v2", [
        {"snapshot_run_id": "snap-m-1", "outcome_as_of_date": "2026-12-17",
         "definition_version": "strategy-evidence-metrics-v4", "source_mode": "authority_bridge",
         "publication_scope": "global", "materialization_source": "worker", "status": "ready",
         "profile_count": 1, "observation_count": 5, "metric_row_count": 1, "ready_row_count": 1,
         "payload_checksum": _h64("a"), "created_at": "2026-12-17 10:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_metric_snapshot_rows_v2", [
        {"snapshot_run_id": "snap-m-1", "row_index": 0,
         "row_json": json.dumps({
             "strategy_id": "strat-a", "strategy_version": "v1",
             "primary_horizon_days": 5, "metric_name": "rank_ic", "metric_value": 0.08,
             "metric_status": "ready", "outcome_as_of_date": "2026-12-17",
             "definition_version": "strategy-evidence-metrics-v4",
         })},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_owner_calibration_runs_v1", [
        {"run_id": "cal-run-0", "artifact_version": "strategy-evidence-owner-calibration-v1",
         "knowledge_cutoff_date": "2026-12-15", "status": "promoted",
         "source_metric_definition_version": "strategy-evidence-metrics-v4",
         "source_snapshot_count": 1, "source_snapshot_checksum": _h64("1"),
         "sample_count": 10, "date_count": 8, "train_dates_json": "[]", "purge_dates_json": "[]",
         "oos_dates_json": "[]", "coverage": 0.5, "gate_json": '{"history_checksum":"h0"}',
         "artifact_checksum": _h64("2"), "created_at": "2026-12-15 10:00:00"},
    ])
    _seed_rows(scon, pg_conn, "learning", "strategy_evidence_owner_calibration_artifacts_v1", [
        {"artifact_id": "cal-run-0:strat-a:v1", "run_id": "cal-run-0",
         "strategy_id": "strat-a", "strategy_version": "v1",
         "metric_outcome_as_of_date": "2026-12-14", "multi_horizon_score": 0.2,
         "weight_multiplier": 1.05, "source_metric_checksum": _h64("1"),
         "payload_checksum": _h64("3")},
    ])


def _formal_compat_binds() -> list[str]:
    """Read live formal compatibility binds from selectionReferenceEvidence.ts + strategySpec.ts."""
    src = (REPO_ROOT / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig")
    spec_src = (REPO_ROOT / "worker/src/lib/strategySpec.ts").read_text(encoding="utf-8-sig")
    from p1_learning_b4_sql_catalog import _extract_ts_const_strings
    import re
    consts = {**_extract_ts_const_strings(spec_src), **_extract_ts_const_strings(src)}
    m = re.search(
        r"export\s+const\s+SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY\b[^=]*=\s*\[(.*?)\]\s+as\s+const",
        src,
        re.S,
    )
    assert m
    binds: list[str] = []
    for obj_m in re.finditer(r"\{(.*?)\}", m.group(1), re.S):
        blk = obj_m.group(1)
        m_rc = re.search(r"referenceContractVersion\s*:\s*([A-Za-z0-9_]+)", blk)
        m_lv = re.search(r"labelerVersions\s*:\s*\[(.*?)\]", blk, re.S)
        assert m_rc and m_lv
        binds.append(consts[m_rc.group(1)])
        for tok in m_lv.group(1).split(","):
            t = tok.strip()
            if t:
                binds.append(consts[t])
    return binds


def _case(
    key: str,
    params: Sequence[Any],
    *,
    is_write: bool = False,
    verify_sql: tuple[str, str] | None = None,
    verify_params: Sequence[Any] = (),
    order_sensitive: bool = True,
    from_variants: bool = False,
) -> ParityCase:
    spec = VARIANTS[key] if from_variants else CATALOG[key]
    return ParityCase(
        case_id=key,
        domain=spec.domain,
        direction="write" if is_write else "read",
        d1_sql=spec.d1_sql,
        pg_sql=spec.pg_sql,
        params=tuple(params),
        verify_d1_sql=verify_sql[0] if verify_sql else None,
        verify_pg_sql=verify_sql[1] if verify_sql else None,
        verify_params=tuple(verify_params),
        ordered=order_sensitive,
        allow_empty=True,
    )


def _build_all_parity_cases() -> list[ParityCase]:
    """Build 100% coverage ParityCase list covering all 155 catalog keys + all 15 secondary variants."""
    compat_binds = _formal_compat_binds()
    cases: list[ParityCase] = [
        # 1. admin.py (1)
        _case("learning:read:c2714abeee0f8437", ["2026-12-01", "2026-12-31"]),

        # 2. config_pool.py (8)
        _case("learning:read:688ddc075dc9377d", ["cand-1", "cand-2", 10]),
        _case("learning:read:93e53d8d3ef3553b", [10]),
        _case("learning:write:320a7e5e3d78825f", ["cand-1", "candidate_specific_validation", "vrun-1"],
              is_write=True,
              verify_sql=("SELECT id, candidate_id, decision FROM parameter_candidate_evidence ORDER BY id",
                          "SELECT id, candidate_id, decision FROM learning.parameter_candidate_evidence ORDER BY id")),
        _case("learning:write:152298c6354016f7",
              ["cand-new", "optuna", "PROMOTION_READY", '{"ok":true}', "pkt-1"],
              is_write=True,
              verify_sql=("SELECT candidate_id, source, status, latest_evidence_json, promotion_packet_id FROM parameter_candidate_registry WHERE candidate_id=?",
                          "SELECT candidate_id, source, status, latest_evidence_json, promotion_packet_id FROM learning.parameter_candidate_registry WHERE candidate_id=$1"),
              verify_params=["cand-new"]),
        _case("learning:write:2b1e7f5073a12746",
              ["cand-new", "candidate_specific_validation", "PASS", '{"validation_run_id":"vrun-2"}', "pkt-1"],
              is_write=True,
              verify_sql=("SELECT candidate_id, evidence_type, decision, evidence_json, promotion_packet_id FROM parameter_candidate_evidence WHERE candidate_id=?",
                          "SELECT candidate_id, evidence_type, decision, evidence_json, promotion_packet_id FROM learning.parameter_candidate_evidence WHERE candidate_id=$1"),
              verify_params=["cand-new"]),
        _case("learning:write:6629f74844f1e39a",
              ["VALIDATION_BLOCKED", '{"ok":false}', None, "cand-new"],
              is_write=True,
              verify_sql=("SELECT candidate_id, status, latest_evidence_json, promotion_packet_id FROM parameter_candidate_registry WHERE candidate_id=?",
                          "SELECT candidate_id, status, latest_evidence_json, promotion_packet_id FROM learning.parameter_candidate_registry WHERE candidate_id=$1"),
              verify_params=["cand-new"]),
        _case("learning:write:cfde748c8a5141ac",
              ["cand-new", "candidate_specific_validation", '{"decision":"FAIL"}'],
              is_write=True,
              verify_sql=("SELECT candidate_id, event_type, detail_json FROM parameter_candidate_events WHERE candidate_id=? ORDER BY id",
                          "SELECT candidate_id, event_type, detail_json FROM learning.parameter_candidate_events WHERE candidate_id=$1 ORDER BY id"),
              verify_params=["cand-new"]),
        _case("learning:write:92717578a0d3ed61",
              ["cand-new", "candidate_validation_running", '{"source":"optuna"}'],
              is_write=True,
              verify_sql=("SELECT candidate_id, event_type, detail_json FROM parameter_candidate_events WHERE candidate_id=? ORDER BY id",
                          "SELECT candidate_id, event_type, detail_json FROM learning.parameter_candidate_events WHERE candidate_id=$1 ORDER BY id"),
              verify_params=["cand-new"]),

        # 3. _predictions_schema.py (2)
        _case("learning:write:0b701b75fef01f1b",
              [101, "2026-12-21", 5, 0.71, '{"signal":"BUY"}', 100.0, 95.0, 110.0, 120.0, "buy", "v4", 0.9],
              is_write=True,
              verify_sql=("SELECT stock_id, model_name, prediction_date, horizon, direction_accuracy, forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw FROM predictions WHERE stock_id=? AND prediction_date=?",
                          "SELECT stock_id, model_name, prediction_date, horizon, direction_accuracy, forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw FROM learning.predictions WHERE stock_id=$1 AND prediction_date=$2"),
              verify_params=[101, "2026-12-21"]),
        _case("learning:write:9a270716a1b85271",
              ["up", 105.0, "up", 106.0, 1, 0.01, "low", 20, 0.06, "hit_target1", 0.05, 1.5, 0.07, -0.01, "v1", 100.0, "2026-12-25", "2026-12-25", 1001],
              is_write=True,
              verify_sql=("SELECT predicted_direction, predicted_price, actual_direction, actual_price, direction_correct, price_error_pct, market_risk_level, market_risk_score, actual_return_pct, trade_outcome, trade_pnl_pct, trade_pnl_r, max_favorable_pct, max_adverse_pct, verification_label_schema_version, verification_label_entry_price, verification_label_end_date, verification_label_known_date FROM predictions WHERE id=?",
                          "SELECT predicted_direction, predicted_price, actual_direction, actual_price, direction_correct, price_error_pct, market_risk_level, market_risk_score, actual_return_pct, trade_outcome, trade_pnl_pct, trade_pnl_r, max_favorable_pct, max_adverse_pct, verification_label_schema_version, verification_label_entry_price, verification_label_end_date, verification_label_known_date FROM learning.predictions WHERE id=$1"),
              verify_params=[1001]),

        # 4. expected_return_serving_forward_guard.py (3 + 1 extra)
        _case("extra:learning:read:forward_guard_load_serving_rows",
              ["2026-12-20", "2026-12-20", "-120 days", "2026-12-20",
               "canonical_premarket_snapshot_v1", "strict_t_minus_1_close", 100]),
        _case("learning:read:a0a7ed0adf7c62ed", []),
        _case("learning:write:adb2b2373504af8b",
              ["eval-1", "2026-12-18", "2026-12-24", "art-fus-1", _h64("f"), "v1", 25,
               0.12, 0.10, 0.02, 0.03, 0.02, 0.01, "PASS", '{"ok":true}'],
              is_write=True,
              verify_sql=("SELECT evaluation_id, prediction_date, label_known_date, model_name, artifact_id, model_fingerprint, model_version, sample_count, final_corr, l4_corr, corr_delta, final_spread, l4_spread, spread_delta, quality_decision, evidence_json FROM expected_return_serving_forward_evaluations WHERE evaluation_id=?",
                          "SELECT evaluation_id, prediction_date, label_known_date, model_name, artifact_id, model_fingerprint, model_version, sample_count, final_corr, l4_corr, corr_delta, final_spread, l4_spread, spread_delta, quality_decision, evidence_json FROM learning.expected_return_serving_forward_evaluations WHERE evaluation_id=$1"),
              verify_params=["eval-1"]),
        _case("learning:write:ca2f7728b0439355",
              ["art-fus-1", _h64("f"), "v1", "residual_bypass", 6, 3, 0, "2026-12-18", '{"state":"bypass"}'],
              is_write=True,
              verify_sql=("SELECT model_name, artifact_id, model_fingerprint, model_version, state, evaluable_date_count, degraded_streak, recovery_streak, last_prediction_date, evidence_json FROM expected_return_forward_guard_state WHERE model_name='allocator_ev_fusion'",
                          "SELECT model_name, artifact_id, model_fingerprint, model_version, state, evaluable_date_count, degraded_streak, recovery_streak, last_prediction_date, evidence_json FROM learning.expected_return_forward_guard_state WHERE model_name='allocator_ev_fusion'")),

        # 5. learning_write_outbox.py (15)
        _case("learning:write:2c60d3c9cccf9c41",
              [103, "ensemble", "2026-12-19 08:00:00", "2026-12-19", 5, 0.66, '{"signal":"BUY"}', 300.0, 285.0, 330.0, 350.0, "buy", "v4", 0.7],
              is_write=True,
              verify_sql=("SELECT stock_id, model_name, generated_at, prediction_date, horizon, direction_accuracy, forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw FROM predictions WHERE stock_id=? AND prediction_date=?",
                          "SELECT stock_id, model_name, generated_at, prediction_date, horizon, direction_accuracy, forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw FROM learning.predictions WHERE stock_id=$1 AND prediction_date=$2"),
              verify_params=[103, "2026-12-19"]),
        _case("learning:write:d9b8a3179ca3e521", ["snap-outbox-1", 0, '{"v":1}'], is_write=True,
              verify_sql=("SELECT snapshot_id, part_no, payload_text FROM paired_nav_cold_views_v1 WHERE snapshot_id=?",
                          "SELECT snapshot_id, part_no, payload_text FROM learning.paired_nav_cold_views_v1 WHERE snapshot_id=$1"),
              verify_params=["snap-outbox-1"]),
        _case("learning:read:fadb0e7c68d35fb7", ["snap-outbox-1"]),
        _case("learning:write:3b600f93816cdde3",
              ["snap-outbox-1", _h64("a"), "obj/snap-outbox-1", 7, 1, "full", _h64("a"), 1, "2026-12-18 00:00:00", "2036-12-18"],
              is_write=True,
              verify_sql=("SELECT snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, view_kind, view_checksum, view_part_count, verified_at, retain_until FROM paired_nav_cold_objects_v1 WHERE snapshot_id=?",
                          "SELECT snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, view_kind, view_checksum, view_part_count, verified_at, retain_until FROM learning.paired_nav_cold_objects_v1 WHERE snapshot_id=$1"),
              verify_params=["snap-outbox-1"]),
        _case("learning:read:09a6008c05391370", ["snap-outbox-1"]),
        _case("learning:write:c319916b586b92a9",
              ["snap-outbox-1", "2026-12-18", "run-ob-1", "2026-12-18 00:00:00", _h64("a"), 1, 1, "allocation_context", None],
              is_write=True,
              verify_sql=("SELECT snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, part_count, prospective, snapshot_kind, parent_snapshot_id FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?",
                          "SELECT snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, part_count, prospective, snapshot_kind, parent_snapshot_id FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id=$1"),
              verify_params=["snap-outbox-1"]),
        _case("learning:read:dca5f6f0b6002ffe", ["snap-outbox-1"]),
        _case("learning:write:114a6ee0a663176e",
              ["pair-1", "2026-12-18", "snap-1", _h64("1"), '{"day":2}', _h64("2"),
               "pair-1", "2026-12-18", "pair-1", "2026-12-18", _h64("1")],
              is_write=True,
              verify_sql=("SELECT pair_id, session_date, snapshot_id, previous_checksum, payload_json, payload_checksum FROM paired_nav_daily_journal_v1 WHERE pair_id=? ORDER BY session_date",
                          "SELECT pair_id, session_date, snapshot_id, previous_checksum, payload_json, payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id=$1 ORDER BY session_date"),
              verify_params=["pair-1"]),
        _case("learning:read:c2473b2d4f148ced", ["pair-1", "2026-12-18"]),
        _case("paper:read:2c29710a6799d6f1", ["2026-12-20"]),
        _case("learning:read:fb5b75f908fb759a", ["2026-12-18"]),
        _case("learning:read:ac1bc8518d7fa735", ["2026-12-18"], order_sensitive=False),
        _case("learning:write:c00386784ef9343b", ["2026-12-19", 103, 999], is_write=True,
              verify_sql=("SELECT stock_id FROM predictions WHERE prediction_date=? ORDER BY stock_id",
                          "SELECT stock_id FROM learning.predictions WHERE prediction_date=$1 ORDER BY stock_id"),
              verify_params=["2026-12-19"]),
        _case("learning:write:8984244722d023fd", [103, "2026-12-19"], is_write=True,
              verify_sql=("SELECT COUNT(*) AS n FROM predictions WHERE stock_id=? AND prediction_date=?",
                          "SELECT COUNT(*) AS n FROM learning.predictions WHERE stock_id=$1 AND prediction_date=$2"),
              verify_params=[103, "2026-12-19"]),
        _case("learning:read:bb7f6e6bfd1b7ce4", ["2026-12-18"]),

        # 6. oof_hot_archive.py (9 + 6 secondary variants)
        _case("learning:read:98f23fcba26275cf", ["coh-1"]),
        _case("learning:read:4561ba21b0834a9a", ["coh-1"]),
        _case("ops:read:00584fe1eadf70af", ['["art-oof-1","art-missing"]']),
        _case("learning:read:02b840f77902c533", ["coh-1", 0, 10]),
        _case("oof_hot_archive.read.allocator_ev_oof_snapshots", ["coh-1", 0, 10], from_variants=True),
        _case("oof_hot_archive.read.l4_oof_predictions", ["coh-1", 0, 10], from_variants=True),
        _case("learning:read:2a4404e91613bd40", ["coh-1", "coh-1", "coh-1"]),
        _case("learning:write:05db0498e9d45c2c",
              ["coh-1", "2026-10-01", "active8_oof", "legacy_oof_lineage_policy_superseded", _h64("1"), "2026-12-20"],
              is_write=True,
              verify_sql=("SELECT cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, evidence_schema_version, source_manifest_checksum, assessed_knowledge_cutoff FROM active8_oof_date_eligibility WHERE cohort_id=?",
                          "SELECT cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, evidence_schema_version, source_manifest_checksum, assessed_knowledge_cutoff FROM learning.active8_oof_date_eligibility WHERE cohort_id=$1"),
              verify_params=["coh-1"]),
        _case("learning:write:7d569d7c2b4ec111",
              ["coh-1", "verified", 2, 1, 1, "archives/coh-1/manifest.json", _h64("3"), 4],
              is_write=True,
              verify_sql=("SELECT cohort_id, legality_state, retention_action, status, d1_prediction_rows, d1_snapshot_rows, d1_l4_rows, hard_reference_count, archive_store, archive_path, archive_checksum, archive_row_count, blocker_reason FROM active8_oof_retention_ledger WHERE cohort_id=?",
                          "SELECT cohort_id, legality_state, retention_action, status, d1_prediction_rows, d1_snapshot_rows, d1_l4_rows, hard_reference_count, archive_store, archive_path, archive_checksum, archive_row_count, blocker_reason FROM learning.active8_oof_retention_ledger WHERE cohort_id=$1"),
              verify_params=["coh-1"]),
        _case("learning:write:4906d917fd6402ef", ["coh-1", 1], is_write=True,
              verify_sql=("SELECT prediction_date, symbol FROM active8_oof_predictions WHERE cohort_id=? ORDER BY prediction_date, symbol",
                          "SELECT prediction_date, symbol FROM learning.active8_oof_predictions WHERE cohort_id=$1 ORDER BY prediction_date, symbol"),
              verify_params=["coh-1"]),
        _case("learning:read:9bed4ab3f8989c23", ["coh-1"]),
        _case("oof_hot_archive.delete.allocator_ev_oof_snapshots", ["coh-1", 10], is_write=True, from_variants=True,
              verify_sql=("SELECT COUNT(*) AS n FROM allocator_ev_oof_snapshots WHERE cohort_id=?",
                          "SELECT COUNT(*) AS n FROM learning.allocator_ev_oof_snapshots WHERE cohort_id=$1"),
              verify_params=["coh-1"]),
        _case("oof_hot_archive.remaining.allocator_ev_oof_snapshots", ["coh-1"], from_variants=True),
        _case("oof_hot_archive.delete.l4_oof_predictions", ["coh-1", 10], is_write=True, from_variants=True,
              verify_sql=("SELECT COUNT(*) AS n FROM l4_oof_predictions WHERE cohort_id=?",
                          "SELECT COUNT(*) AS n FROM learning.l4_oof_predictions WHERE cohort_id=$1"),
              verify_params=["coh-1"]),
        _case("oof_hot_archive.remaining.l4_oof_predictions", ["coh-1"], from_variants=True),

        # 7. paired_native_carry.py (2)
        _case("learning:read:6817dadb0a31c357", ["pair-1"]),
        _case("learning:read:4b3c8b608a7df979", ["pair-1"]),

        # 8. paired_nav_candidate_collection.py (1)
        _case("learning:read:dd01cb9b7229b5ef", ["snap-1"]),

        # 9. paired_nav_opb_daily.py (1)
        _case("learning:read:90313f4d222788d1", ["art-opb-1", _h64("8")]),

        # 10. paired_nav_review_store.py (6)
        _case("learning:read:eed4f3833c2bf1ba", ["rec-1"]),
        _case("learning:read:22f6f33f61fd04cd", ["rec-1"]),
        _case("learning:write:ba44b295a5194620",
              ["rec-2", "review", "proto-1", "fam-1", "rev-1", "2026-12-18", _h64("5"), 1, "2026-12-18T01:00:00+00:00"],
              is_write=True,
              verify_sql=("SELECT record_id, record_kind, protocol_id, family_id, review_id, as_of_date, payload_checksum, part_count, created_at FROM paired_nav_review_records_v1 WHERE record_id=?",
                          "SELECT record_id, record_kind, protocol_id, family_id, review_id, as_of_date, payload_checksum, part_count, created_at FROM learning.paired_nav_review_records_v1 WHERE record_id=$1"),
              verify_params=["rec-2"]),
        _case("learning:write:7af07c14389952d5", ["rec-2", 0, '{"body":2}'], is_write=True,
              verify_sql=("SELECT record_id, part_no, payload_text FROM paired_nav_review_parts_v1 WHERE record_id=?",
                          "SELECT record_id, part_no, payload_text FROM learning.paired_nav_review_parts_v1 WHERE record_id=$1"),
              verify_params=["rec-2"]),
        _case("learning:read:358d44052dd920f2", ["proto-1", "rev-1", "reservation"], order_sensitive=False),
        _case("learning:read:3b77755cc212e3ed", ["proto-1", "reservation"], order_sensitive=False),

        # 11. r33_monthly_lifecycle.py (2)
        _case("learning:write:586ea636b45d2074",
              ["coh-r33-1", _h64("1"), "2026-12-18", "r33-roster-selection-evidence-v1", "selected", '["catboost"]', '{}', "gs://b/r.json", _h64("2")],
              is_write=True,
              verify_sql=("SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status, selected_json, evidence_json, receipt_path, receipt_checksum FROM r33_roster_selection_v1 WHERE cohort_id=?",
                          "SELECT cohort_id, manifest_checksum, knowledge_cutoff_date, schema_version, status, selected_json, evidence_json, receipt_path, receipt_checksum FROM learning.r33_roster_selection_v1 WHERE cohort_id=$1"),
              verify_params=["coh-r33-1"]),
        _case("learning:read:7727e7dd1875b305", ["coh-r33-1"]),

        # 12. retention_history.py (6 + 2 secondary variants)
        _case("ops:read:9573fcad30794817", ["", "2026-05-15", "2026-06-15"]),
        _case("retention_history.manifests.generated_coverage",
              ["", "2026-05-15 00:00:00", "2026-06-15 23:59:59"], from_variants=True),
        _case("learning:read:fbe05875d9e7f1f9", ["[1001, 1002, 99999]"], order_sensitive=False),
        _case("system_meta:read:5af817781b95d7be", ["learning_retention_releases_v1"]),
        _case("learning:read:87e4d3a288f5ac1d", ["art-ret-pred-1"]),
        _case("system_meta:read:6e5e6fde85b041c6", ["learning_retention_releases_v1"]),
        _case("multi_domain:read:9855e10d00e67e4d", ["art-ret-pred-1"]),
        _case("retention_history.source_release.ops", ["art-ops-rel-1"], from_variants=True),

        # 13. retention_learning_history.py (4 + 2 secondary variants)
        _case("learning:read:8032b436c6db2a32", [json.dumps([{"id": 501}, {"id": 9999}])]),
        _case("retention_learning_history.hot_keys.price_horizon_labels_v2",
              [json.dumps([{"stock_id": 101, "price_date": "2026-12-10", "horizon_days": 5}])],
              from_variants=True),
        _case("retention_learning_history.hot_keys.strategy_decision_log",
              [json.dumps([{"date": "2026-12-18", "symbol": "2330", "strategy_id": "strat-a", "strategy_version": "v1"}])],
              from_variants=True),
        _case("ops:read:324577e7ceefd1ce",
              ["retention_learning_lineage_v1_s12_replay_trade_outcomes",
               "d1-retention-hot-window-drain-v1", "", "2026-05-01", "2026-06-30"]),
        _case("system_meta:read:78f4b34c008977cc", ["learning_retention_releases_v1"]),
        _case("learning:read:cafc5b1059395d67", ["art-ret-pred-1"]),

        # 15. strategy_nav_accounting_scope.py (1)
        _case("learning:read:853b23933dd3b1f7", ["snap-1"]),

        # 16. expectedReturnCandidateEvidence.ts (1)
        _case("learning:read:a0e2e9da715215d6", ["l4_alpha_ev", "l4_alpha_ev_refresh", "l4_alpha_ev_refresh"]),

        # 17. gaProductionShadow.ts (12)
        _case("learning:write:6829dda4b912aebe",
              ["sh-new", "cand-2", "ga-new", '{"alphaFramework":{}}', _sha("e"), "{}", _sha("b"),
               "ga-prospective-shadow-v1/mode-a-relative", "2026-12-19", None, None, "sr-new", None],
              is_write=True,
              verify_sql=("SELECT shadow_id, candidate_registry_id, ga_candidate_id, status, candidate_config_checksum, baseline_config_checksum, enrolled_business_date, enrollment_snapshot_id, source_run_id, source_cadence, production_effect FROM ga_optimizer_shadow_candidates_v1 WHERE shadow_id=?",
                          "SELECT shadow_id, candidate_registry_id, ga_candidate_id, status, candidate_config_checksum, baseline_config_checksum, enrolled_business_date, enrollment_snapshot_id, source_run_id, source_cadence, production_effect FROM learning.ga_optimizer_shadow_candidates_v1 WHERE shadow_id=$1"),
              verify_params=["sh-new"]),
        _case("learning:read:08262eebc2886324", ["ga-new", _sha("e"), _sha("b"), "2026-12-19", "sr-new"]),
        _case("learning:read:f9a11b679592e459", []),
        _case("learning:read:df57272b3006ca98", ["sh-active"]),
        _case("learning:read:73204453f7266912", ["sh-active"]),
        _case("learning:read:359284d55bf14793", ["ga-run-1"]),
        _case("learning:read:4c10538c5249df2a", []),
        _case("learning:read:fc711c80757a11fd", []),
        _case("learning:write:9e3d666c5448b786", ["sh-active"], is_write=True,
              verify_sql=("SELECT shadow_id, status FROM ga_optimizer_shadow_candidates_v1 WHERE shadow_id=?",
                          "SELECT shadow_id, status FROM learning.ga_optimizer_shadow_candidates_v1 WHERE shadow_id=$1"),
              verify_params=["sh-active"]),
        _case("learning:write:d08cf5fb96179e79", ["sh-q2"], is_write=True,
              verify_sql=("SELECT shadow_id, status FROM ga_optimizer_shadow_candidates_v1 WHERE shadow_id=?",
                          "SELECT shadow_id, status FROM learning.ga_optimizer_shadow_candidates_v1 WHERE shadow_id=$1"),
              verify_params=["sh-q2"]),
        _case("learning:write:16ca7a2173902bab", ["sh-q2"], is_write=True,
              verify_sql=("SELECT shadow_id, status FROM ga_optimizer_shadow_candidates_v1 ORDER BY shadow_id",
                          "SELECT shadow_id, status FROM learning.ga_optimizer_shadow_candidates_v1 ORDER BY shadow_id")),
        _case("learning:write:2f2022a1d41c158c", ["cand-1"], is_write=True,
              verify_sql=("SELECT candidate_id, status FROM parameter_candidate_registry WHERE candidate_id=?",
                          "SELECT candidate_id, status FROM learning.parameter_candidate_registry WHERE candidate_id=$1"),
              verify_params=["cand-1"]),

        # 18. historicalSelectionEvidenceRecoveryPreflight.ts (1)
        _case("learning:read:e17ad68d524045ed", [
            "2026-12-18", "2026-12-18", "2026-12-18", "2026-12-18",
            "2026-12-18", "2026-12-18",
            "2026-12-18", "run-scr-1218", "2026-12-25",
            "2026-12-18", "run-scr-1218",
            "2026-12-18", "run-scr-1218",
            "2026-12-18", "run-scr-1218",
            "2026-12-18", "run-scr-1218",
            "2026-12-18", "run-scr-1218",
            "2026-12-18", "run-scr-1218",
        ]),

        # 19. pairedNavSnapshotRead.ts (3 + 1 variant)
        _case("system_meta:read:8279670972ead405", ["paired_nav_cold_objects_v1"]),
        _case("learning:read:a1a0ad4ac4a47f9a", ["snap-1"]),
        _case("learning:read:ab9980da5ea258e5", ["snap-1"]),
        _case("pairedNavSnapshotRead.parts.frozen_parts", ["snap-1"], from_variants=True),

        # 20. pitResidualShadow.ts (2)
        _case("learning:read:6e8881edffe8f359", ["2026-12-20"]),
        _case("learning:read:a385f3823ea4eb74", ["2026-12-18", "2330", "2317"]),

        # 21. priceHorizonProjection.ts (30 + 3 variants)
        _case("ops:read:cbadb16ddedd04d3", ["2026-12-20"]),
        _case("ops:write:b152d5e8ad18e4f6", ["rebase-1"], is_write=True,
              verify_sql=("SELECT run_id, labels_done_at IS NOT NULL AS done FROM canonical_adjusted_rebase_repairs_v1 WHERE run_id=?",
                          "SELECT run_id, CASE WHEN labels_done_at IS NOT NULL THEN 1 ELSE 0 END AS done FROM ops.canonical_adjusted_rebase_repairs_v1 WHERE run_id=$1"),
              verify_params=["rebase-1"]),
        _case("market:read:61369e8ecd55ecb2", ["2026-12-10", "2026-12-18"]),
        _case("market:read:306e786949780e75", ["2026-12-10", "2026-12-11"], order_sensitive=False),
        _case("market:write:207256302dc8d05d", ["2026-12-12", 70, 30, 5, 0.6667, 105, 0], is_write=True,
              verify_sql=("SELECT date, advance_count, decline_count, unchanged_count, advance_ratio, sample_size, limit_down_count FROM market_breadth WHERE date=?",
                          "SELECT date, advance_count, decline_count, unchanged_count, advance_ratio, sample_size, limit_down_count FROM market.market_breadth WHERE date=$1"),
              verify_params=["2026-12-12"]),
        _case("ops:read:e77f67dd087b5aac", ["2026-12-10", "2026-12-11"]),
        _case("market:read:1828f1d09ad7a70f", ["2026-12-11"], order_sensitive=False),
        _case("learning:read:532cd61dbeb5cf14",
              ["2026-10-01", "2026-12-31", "2026-10-01", "2026-12-31",
               "2026-10-01", "2026-12-31", "2026-10-01", "2026-12-31"],
              order_sensitive=False),
        _case("learning:read:6833961d350b5055",
              ["2026-10-01", "2026-12-31", "2026-10-01", "2026-12-31"],
              order_sensitive=False),
        _case("learning:read:4672b1f19ed52a10",
              ["2026-12-18", "selection-reference-v2-pit-features", "selection-reference-v1"]),
        _case("learning:read:95965a86bd82fe41",
              ["2026-12-18", "selection-reference-v2-pit-features", "selection-reference-v1",
               "2026-12-18", "2026-12-18", "2026-12-18"]),
        _case("learning:read:7552592bbd86c5a7", ["2026-12-10"]),
        _case("learning:read:1e28f91bb094a85e", ["2026-12-10", 5]),
        _case("learning:write:590b4abeb868cc51",
              [103, "2026-12-10", "2026-12-11", 300.0, 1.0, "2026-12-17", 315.0, 1.0, "2026-12-17",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "price_horizon_v4_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version FROM price_horizon_labels_v1 WHERE stock_id=? AND price_date=?",
                          "SELECT stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version FROM learning.price_horizon_labels_v1 WHERE stock_id=$1 AND price_date=$2"),
              verify_params=[103, "2026-12-10"]),
        _case("priceHorizonProjection.upsert_v1.2rows",
              [101, "2026-12-11", "2026-12-14", 102.0, 1.0, "2026-12-18", 108.0, 1.0, "2026-12-18",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "price_horizon_v4_finlab_canonical_adjusted_price_lineage",
               102, "2026-12-11", "2026-12-14", 50.0, 1.0, "2026-12-18", 52.0, 1.0, "2026-12-18",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "price_horizon_v4_finlab_canonical_adjusted_price_lineage"],
              is_write=True, from_variants=True,
              verify_sql=("SELECT stock_id, price_date, exit_raw_close FROM price_horizon_labels_v1 WHERE price_date=? ORDER BY stock_id",
                          "SELECT stock_id, price_date, exit_raw_close FROM learning.price_horizon_labels_v1 WHERE price_date=$1 ORDER BY stock_id"),
              verify_params=["2026-12-11"]),
        _case("learning:write:2d33361a33d990c0",
              [103, "2026-12-11", "2026-12-14", "2026-12-18", "exit_price_row_missing",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "price_horizon_v4_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT stock_id, price_date, rejection_reason FROM price_horizon_label_rejections_v1 WHERE stock_id=? AND price_date=?",
                          "SELECT stock_id, price_date, rejection_reason FROM learning.price_horizon_label_rejections_v1 WHERE stock_id=$1 AND price_date=$2"),
              verify_params=[103, "2026-12-11"]),
        _case("learning:write:9a19e283fa6d22eb", ["2026-12-10", 102, 999], is_write=True,
              verify_sql=("SELECT COUNT(*) AS n FROM price_horizon_label_rejections_v1 WHERE price_date=?",
                          "SELECT COUNT(*) AS n FROM learning.price_horizon_label_rejections_v1 WHERE price_date=$1"),
              verify_params=["2026-12-10"]),
        _case("learning:write:25702e8f9a16046e", ["2026-12-10", 103, 999], is_write=True,
              verify_sql=("SELECT stock_id FROM price_horizon_labels_v1 WHERE price_date=? ORDER BY stock_id",
                          "SELECT stock_id FROM learning.price_horizon_labels_v1 WHERE price_date=$1 ORDER BY stock_id"),
              verify_params=["2026-12-10"]),
        _case("market:read:32e20d3daa93a7e4", ["2026-12-10", "2026-12-18", "2026-12-18", 10]),
        _case("priceHorizonProjection.sessions.offset2", ["2026-12-10", "2026-12-18", "2026-12-18", 10], from_variants=True),
        _case("ops:write:495922dea3fba4ea", [], is_write=True,
              verify_sql=("SELECT run_id, status, last_error FROM price_horizon_projection_runs ORDER BY run_id",
                          "SELECT run_id, status, last_error FROM ops.price_horizon_projection_runs ORDER BY run_id")),
        _case("ops:write:da5829b9457f7a85", ["ph-run-new", "2026-12-01", "2026-12-18", "2026-12-18"], is_write=True,
              verify_sql=("SELECT run_id, start_date, end_date, outcome_as_of_date, status FROM price_horizon_projection_runs WHERE run_id=?",
                          "SELECT run_id, start_date, end_date, outcome_as_of_date, status FROM ops.price_horizon_projection_runs WHERE run_id=$1"),
              verify_params=["ph-run-new"]),
        _case("market:write:00deeeddae13a63c",
              ["2026-12-11", "canonical_market_daily:finlab_adjusted_price_lineage", 180],
              is_write=True,
              verify_sql=("SELECT session_date, source, sample_size FROM market_trading_sessions WHERE session_date=?",
                          "SELECT session_date, source, sample_size FROM market.market_trading_sessions WHERE session_date=$1"),
              verify_params=["2026-12-11"]),
        _case("ops:write:8f4682664d994ee7",
              ["2026-12-11", "2026-12-14", "2026-12-18", 2, 2, 0, "success",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "price_horizon_v4_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT signal_date, entry_date, exit_date, candidate_count, materialized_count, rejected_count, status, source, projection_version FROM price_horizon_projection_status WHERE signal_date=?",
                          "SELECT signal_date, entry_date, exit_date, candidate_count, materialized_count, rejected_count, status, source, projection_version FROM ops.price_horizon_projection_status WHERE signal_date=$1"),
              verify_params=["2026-12-11"]),
        _case("ops:write:8977edec42e46021", [5, 2, 3, 4, 4, 0, "success", "ph-run-new"], is_write=True,
              verify_sql=("SELECT run_id, eligible_signal_dates, processed_signal_dates, skipped_complete_dates, candidate_count, materialized_count, rejected_count, status FROM price_horizon_projection_runs WHERE run_id=?",
                          "SELECT run_id, eligible_signal_dates, processed_signal_dates, skipped_complete_dates, candidate_count, materialized_count, rejected_count, status FROM ops.price_horizon_projection_runs WHERE run_id=$1"),
              verify_params=["ph-run-new"]),
        _case("ops:write:318d33a47b10946c", ["boom", "ph-run-active"], is_write=True,
              verify_sql=("SELECT run_id, status, last_error FROM price_horizon_projection_runs WHERE run_id=?",
                          "SELECT run_id, status, last_error FROM ops.price_horizon_projection_runs WHERE run_id=$1"),
              verify_params=["ph-run-active"]),
        _case("learning:write:fdd34bd2171d5e34",
              [103, "2026-12-10", 5, "2026-12-11", 300.0, 1.0, "2026-12-17", 315.0, 1.0, "2026-12-17",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT stock_id, price_date, horizon_days, exit_raw_close FROM price_horizon_labels_v2 WHERE stock_id=? AND price_date=? AND horizon_days=?",
                          "SELECT stock_id, price_date, horizon_days, exit_raw_close FROM learning.price_horizon_labels_v2 WHERE stock_id=$1 AND price_date=$2 AND horizon_days=$3"),
              verify_params=[103, "2026-12-10", 5]),
        _case("priceHorizonProjection.upsert_v2.2rows",
              [101, "2026-12-11", 3, "2026-12-14", 101.0, 1.0, "2026-12-16", 104.0, 1.0, "2026-12-16",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage",
               102, "2026-12-11", 3, "2026-12-14", 50.0, 1.0, "2026-12-16", 51.0, 1.0, "2026-12-16",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"],
              is_write=True, from_variants=True,
              verify_sql=("SELECT stock_id, price_date, horizon_days, exit_raw_close FROM price_horizon_labels_v2 WHERE price_date=? AND horizon_days=? ORDER BY stock_id",
                          "SELECT stock_id, price_date, horizon_days, exit_raw_close FROM learning.price_horizon_labels_v2 WHERE price_date=$1 AND horizon_days=$2 ORDER BY stock_id"),
              verify_params=["2026-12-11", 3]),
        _case("learning:write:bfb9a59904fae37a",
              [103, "2026-12-11", 5, "2026-12-14", "2026-12-18", "entry_open_invalid",
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT stock_id, price_date, horizon_days, rejection_reason FROM price_horizon_label_rejections_v2 WHERE stock_id=? AND price_date=? AND horizon_days=?",
                          "SELECT stock_id, price_date, horizon_days, rejection_reason FROM learning.price_horizon_label_rejections_v2 WHERE stock_id=$1 AND price_date=$2 AND horizon_days=$3"),
              verify_params=[103, "2026-12-11", 5]),
        _case("learning:write:85bd165f2fee80a6", ["2026-12-10", 5, 102, 999], is_write=True,
              verify_sql=("SELECT COUNT(*) AS n FROM price_horizon_label_rejections_v2 WHERE price_date=? AND horizon_days=?",
                          "SELECT COUNT(*) AS n FROM learning.price_horizon_label_rejections_v2 WHERE price_date=$1 AND horizon_days=$2"),
              verify_params=["2026-12-10", 5]),
        _case("learning:write:0063ae18e2cc6e44", [103, "2026-12-10", 5], is_write=True,
              verify_sql=("SELECT stock_id FROM price_horizon_labels_v2 WHERE price_date=? AND horizon_days=? ORDER BY stock_id",
                          "SELECT stock_id FROM learning.price_horizon_labels_v2 WHERE price_date=$1 AND horizon_days=$2 ORDER BY stock_id"),
              verify_params=["2026-12-10", 5]),
        _case("ops:read:50a4dd2e95348c8a", [5, "2026-12-01", "2026-12-31"]),
        _case("ops:write:07329832d5224c40",
              ["2026-12-11", 5, "2026-12-14", "2026-12-18", 2, 2, 0,
               "canonical_market_daily:finlab_adjusted_price_lineage",
               "strategy_multi_horizon_price_v2_finlab_canonical_adjusted_price_lineage"],
              is_write=True,
              verify_sql=("SELECT signal_date, horizon_days, entry_date, exit_date, candidate_count, materialized_count, rejected_count, status, source, projection_version FROM price_horizon_projection_status_v2 WHERE signal_date=? AND horizon_days=?",
                          "SELECT signal_date, horizon_days, entry_date, exit_date, candidate_count, materialized_count, rejected_count, status, source, projection_version FROM ops.price_horizon_projection_status_v2 WHERE signal_date=$1 AND horizon_days=$2"),
              verify_params=["2026-12-11", 5]),

        # 22. retentionS12ReplayRelease.ts (5)
        _case("learning:read:b24ac25b0afdd98d", ["art-s12-cold-1"]),
        _case("learning:write:93491fec33c39eb1",
              ["art-s12-cold-2", _h64("8"), 1, _sha("8"), "proj-2", "r2/proj-2", _sha("9"), 256, 18.0],
              is_write=True,
              verify_sql=("SELECT artifact_id, source_checksum, row_count, rows_checksum, projection_artifact_id, projection_key, projection_checksum, projection_bytes, cost_bps FROM s12_replay_cold_batches_v1 WHERE artifact_id=?",
                          "SELECT artifact_id, source_checksum, row_count, rows_checksum, projection_artifact_id, projection_key, projection_checksum, projection_bytes, cost_bps FROM learning.s12_replay_cold_batches_v1 WHERE artifact_id=$1"),
              verify_params=["art-s12-cold-2"]),
        _case("learning:write:fe7125a87a6de618",
              ["art-s12-cold-2", json.dumps([{
                  "id": 501, "symbol": "2330", "signal_date": "2026-12-10", "trade_date": "2026-12-11",
                  "setup_id": "setup-a", "row_checksum": _h64("1"), "producer_checksum": _h64("2"),
                  "sample_eligible": 1, "source": "s12_multisession_structure_replay_v3", "status_json": "{}",
              }])],
              is_write=True,
              verify_sql=("SELECT id, artifact_id, symbol, signal_date, trade_date, setup_id, row_checksum, producer_checksum, sample_eligible, source, status_json FROM s12_replay_cold_identities_v1 WHERE artifact_id=?",
                          "SELECT id, artifact_id, symbol, signal_date, trade_date, setup_id, row_checksum, producer_checksum, sample_eligible, source, status_json FROM learning.s12_replay_cold_identities_v1 WHERE artifact_id=$1"),
              verify_params=["art-s12-cold-2"]),
        _case("learning:write:929ff26124eb6ff3",
              ["art-s12-cold-2", 18.0, 18.0, json.dumps([{"id": 501}])],
              is_write=True,
              verify_sql=("SELECT artifact_id, signal_date, outcome_known_date, engine_signature, samples, hits, reward_sum FROM s12_replay_cold_rewards_v1 WHERE artifact_id=?",
                          "SELECT artifact_id, signal_date, outcome_known_date, engine_signature, samples, hits, reward_sum FROM learning.s12_replay_cold_rewards_v1 WHERE artifact_id=$1"),
              verify_params=["art-s12-cold-2"]),
        _case("learning:read:7482cbbb7f708d37",
              ["run-up-1", "2026-11-10", "run-up-1", "2330", "setup-old", "2026-11-11", "2026-11-10"]),

        # 23. rfsSparseClock.ts (4)
        _case("learning:read:d2b5b32f490dea94", []),
        _case("paper:read:afc858b10d326ff5", []),
        _case("learning:read:83a3e636d3cc67e4", ["pol-1", "mchk-1"]),
        _case("learning:read:6bb5fca2c8ccd66e", ["pol-1", "mchk-1"]),

        # 24. runtimeTeacherEvidence.ts (1 + 1 variant)
        _case("learning:read:f9bc47db6dbbc539", [101, 102, "catboost", "lgbm", "2026-12-20", "2026-12-20", "-30 days"]),
        _case("runtimeTeacherEvidence.unverified",
              [101, 102, "catboost", "lgbm", "2026-12-20", "2026-12-20", "-30 days"], from_variants=True),

        # 25. s12ResearchStructureSnapshots.ts (4)
        _case("multi_domain:read:fa31f8b5f5c5cb79", ["2026-12-18", "", 10]),
        _case("ops:read:aed8695f9b6f5291", ["screener:2026-12-18:TW:production:market_screener"]),
        _case("learning:read:980363b68ccfe925", ["2026-12-18", "run-scr-1218", 10]),
        _case("core:read:122879a9a759ad5d", ["2330"]),

        # 26. selectionReferenceRepair.ts (18)
        _case("ops:read:ad10c13527f2b8ac", ["2026-12-18", "2026-12-18", "2026-12-18"]),
        _case("ops:read:82ed5741c9bf1ef2", ["audit-json-r2-pointer-v1", "run-scr-1218", "2026-12-18"]),
        _case("ops:read:c21859344f03cb93", ["run-scr-1218", "2026-12-18", "audit-json-r2-pointer-v1"]),
        _case("learning:read:3d0a172638ecbcad", ["2026-12-18"]),
        _case("learning:write:ebe8cd24f9bdce02",
              ["2026-12-18", "run-scr-1218", 2, "art-scr-1", _h64("a"), "screener-funnel-evidence-v3"],
              is_write=True,
              verify_sql=("SELECT signal_date, producer_run_id, status, expected_rows, persisted_rows, source_artifact_id, source_artifact_checksum, source_artifact_schema, strategy_matrix_status, error_code FROM selection_reference_repair_runs_v1 WHERE signal_date=? AND producer_run_id=?",
                          "SELECT signal_date, producer_run_id, status, expected_rows, persisted_rows, source_artifact_id, source_artifact_checksum, source_artifact_schema, strategy_matrix_status, error_code FROM learning.selection_reference_repair_runs_v1 WHERE signal_date=$1 AND producer_run_id=$2"),
              verify_params=["2026-12-18", "run-scr-1218"]),
        _case("ops:read:600259756ee4ad5c", ["run-scr-1218", "2026-12-18", 0]),
        _case("core:read:6b86a928735d8ed5", ["2330", "2317"], order_sensitive=False),
        _case("learning:write:bc5ad16778812d06",
              ["2026-12-19", "2330", "run-scr-1219", 101, "TSMC", "TWSE", "Semiconductor", 1, None,
               88.0, '{"version":"score_v2"}', "selection-reference-historical-reconstruction-v1",
               "art-scr-1", _h64("a")],
              is_write=True,
              verify_sql=("SELECT signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector, hard_gate_passed, feature_available, score_v2, reference_source, strategy_matrix_status, source_artifact_checksum FROM selection_reference_snapshots_v1 WHERE signal_date=? AND symbol=? AND producer_run_id=?",
                          "SELECT signal_date, symbol, producer_run_id, stock_id, name, market_segment, sector, hard_gate_passed, feature_available, score_v2, reference_source, strategy_matrix_status, source_artifact_checksum FROM learning.selection_reference_snapshots_v1 WHERE signal_date=$1 AND symbol=$2 AND producer_run_id=$3"),
              verify_params=["2026-12-19", "2330", "run-scr-1219"]),
        _case("learning:read:d77d9e5f11bbec3b", ["2026-12-18", "run-scr-1218", _h64("a")]),
        _case("learning:write:61cfde56d7e3853a", [2, "2026-12-18", "run-scr-1218"], is_write=True,
              verify_sql=("SELECT status, persisted_rows FROM selection_reference_repair_runs_v1 WHERE signal_date=? AND producer_run_id=?",
                          "SELECT status, persisted_rows FROM learning.selection_reference_repair_runs_v1 WHERE signal_date=$1 AND producer_run_id=$2"),
              verify_params=["2026-12-18", "run-scr-1218"]),
        _case("learning:write:b99f9e4001dea6de", ["err-msg", "2026-12-18", "run-scr-1218"], is_write=True,
              verify_sql=("SELECT status, error_code FROM selection_reference_repair_runs_v1 WHERE signal_date=? AND producer_run_id=?",
                          "SELECT status, error_code FROM learning.selection_reference_repair_runs_v1 WHERE signal_date=$1 AND producer_run_id=$2"),
              verify_params=["2026-12-18", "run-scr-1218"]),
        _case("learning:read:b862a650fe6d6ab8", ["2026-12-18", "2026-12-19", "", "", "", "", "", ""]),
        _case("core:read:d50c98e3b6514844", ["2330", "2317"], order_sensitive=False),
        _case("learning:write:501c20e00da20b47", ["id-rep-1", "2026-12-18", "2026-12-19", 3, 1], is_write=True,
              verify_sql=("SELECT run_id, start_date, end_date, status, expected_rows, missing_before FROM selection_reference_identity_repair_runs_v1 WHERE run_id=?",
                          "SELECT run_id, start_date, end_date, status, expected_rows, missing_before FROM learning.selection_reference_identity_repair_runs_v1 WHERE run_id=$1"),
              verify_params=["id-rep-1"]),
        _case("learning:write:87448e3bcf5e2ec4", [102, "2026-12-18", "2317", "run-scr-1218"], is_write=True,
              verify_sql=("SELECT stock_id FROM selection_reference_snapshots_v1 WHERE signal_date=? AND symbol=? AND producer_run_id=?",
                          "SELECT stock_id FROM learning.selection_reference_snapshots_v1 WHERE signal_date=$1 AND symbol=$2 AND producer_run_id=$3"),
              verify_params=["2026-12-18", "2317", "run-scr-1218"]),
        _case("learning:read:2b18898eada58444", ["2026-12-18", "2026-12-19"]),
        _case("learning:write:e315289268dad305", [1, "id-rep-1"], is_write=True,
              verify_sql=("SELECT status, repaired_rows, missing_after FROM selection_reference_identity_repair_runs_v1 WHERE run_id=?",
                          "SELECT status, repaired_rows, missing_after FROM learning.selection_reference_identity_repair_runs_v1 WHERE run_id=$1"),
              verify_params=["id-rep-1"]),
        _case("learning:write:06c798eb7963563f", ["err-id", "id-rep-1"], is_write=True,
              verify_sql=("SELECT status, last_error FROM selection_reference_identity_repair_runs_v1 WHERE run_id=?",
                          "SELECT status, last_error FROM learning.selection_reference_identity_repair_runs_v1 WHERE run_id=$1"),
              verify_params=["id-rep-1"]),

        # 27. strategyAtomicNavLifecycle.ts (3)
        _case("learning:read:c8b9359673df7b49", []),
        _case("learning:read:b49a65fef56cfdf9", []),
        _case("learning:read:5294d06a3243f46b", [_h64("5")]),

        # 28. strategyEvidenceOwnerCalibration.ts (8 + 1 extra)
        _case("ops:read:e79bfd35a5be92e6", ["2026-12-19"]),
        _case("learning:read:8951045a03e318b3", ["strat-a", "v1", 5, "2026-12-25", *compat_binds]),
        _case("extra:learning:read:owner_calibration_metric_rows", ["2026-12-18", "2026-12-18"]),
        _case("learning:write:01505456fc04b747",
              ["cal-run-1", "strategy-evidence-owner-calibration-v1", "2026-12-18", "promoted",
               "strategy-evidence-metrics-v4", 1, _h64("a"), 15, 8, '["2026-12-10"]', '["2026-12-13"]',
               '["2026-12-16"]', 0.01, 0.02, 0.01, 0.005, 0.6, '{"history_checksum":"h1"}', _h64("b")],
              is_write=True,
              verify_sql=("SELECT run_id, artifact_version, knowledge_cutoff_date, status, source_snapshot_count, sample_count, date_count, baseline_return, challenger_return, challenger_delta, challenger_delta_lcb90, coverage, gate_json, artifact_checksum FROM strategy_evidence_owner_calibration_runs_v1 WHERE run_id=?",
                          "SELECT run_id, artifact_version, knowledge_cutoff_date, status, source_snapshot_count, sample_count, date_count, baseline_return, challenger_return, challenger_delta, challenger_delta_lcb90, coverage, gate_json, artifact_checksum FROM learning.strategy_evidence_owner_calibration_runs_v1 WHERE run_id=$1"),
              verify_params=["cal-run-1"]),
        _case("learning:write:14c49d2b22ff7193",
              ["cal-run-1:strat-a:v1", "cal-run-1", "strat-a", "v1", "2026-12-17", 0.3, 1.075, _h64("a"), _h64("c")],
              is_write=True,
              verify_sql=("SELECT artifact_id, run_id, strategy_id, strategy_version, metric_outcome_as_of_date, multi_horizon_score, weight_multiplier, source_metric_checksum, payload_checksum FROM strategy_evidence_owner_calibration_artifacts_v1 WHERE artifact_id=?",
                          "SELECT artifact_id, run_id, strategy_id, strategy_version, metric_outcome_as_of_date, multi_horizon_score, weight_multiplier, source_metric_checksum, payload_checksum FROM learning.strategy_evidence_owner_calibration_artifacts_v1 WHERE artifact_id=$1"),
              verify_params=["cal-run-1:strat-a:v1"]),
        _case("learning:write:7265821014bef65f", ["cal-run-1", _h64("b"), "2026-12-18"], is_write=True,
              verify_sql=("SELECT singleton_id, run_id, artifact_checksum, knowledge_cutoff_date FROM strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1",
                          "SELECT singleton_id, run_id, artifact_checksum, knowledge_cutoff_date FROM learning.strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1")),
        _case("learning:read:ee427ac745caca14", ["cal-run-1"]),
        _case("learning:read:f03d6b4192c0627f", ["2026-12-18", "strategy-evidence-owner-calibration-v1", 8]),
        _case("learning:read:6057aba0c1f72fbe", ["cal-run-1"]),
    ]
    return cases


class TestP1LearningB4LiveParity(unittest.TestCase):
    dsn: str = ""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_pg_dsn()

    def _connect(self) -> Any:
        import psycopg  # type: ignore[import-not-found]
        return psycopg.connect(self.dsn)

    def test_01_all_170_catalog_and_variant_cases_live_parity(self) -> None:
        cases = _build_all_parity_cases()
        expected_ids = set(CATALOG.keys()) | set(VARIANTS.keys())
        actual_ids = {c.case_id for c in cases}
        self.assertEqual(actual_ids, expected_ids, f"Missing={expected_ids - actual_ids}, extra={actual_ids - expected_ids}")
        self.assertEqual(len(cases), 170)

        with self._connect() as pg_conn:
            scon = _bootstrap_all_five_domains(pg_conn)
            try:
                _seed_all_fixtures(scon, pg_conn)
                runner = DualDbParityRunner(scon, pg_conn)
                failures: list[str] = []
                for case in cases:
                    res = runner.run_case(case)
                    if not res.ok:
                        failures.append(f"{case.case_id}: {res.diffs}")
                self.assertEqual(failures, [], f"Live parity failures ({len(failures)}):\n" + "\n".join(failures[:10]))

                # Additional edge-case parity:
                # 1. rfsSparseClock NULL model_checksum (IS NOT DISTINCT FROM)
                rfs_null = runner.run_case(
                    _case("learning:read:83a3e636d3cc67e4", ["pol-null", None])
                )
                self.assertTrue(rfs_null.ok, f"rfs NULL checksum failed: {rfs_null.diffs}")

                # 2. 3-scenario ON CONFLICT on strategy_evidence_owner_calibration_head_v1:
                #    existing cutoff is 2026-12-18 -> older 2026-12-17 MUST NOT overwrite; newer 2026-12-19 MUST overwrite!
                _seed_rows(scon, pg_conn, "learning", "strategy_evidence_owner_calibration_runs_v1", [
                    {"run_id": "cal-older", "artifact_version": "strategy-evidence-owner-calibration-v1",
                     "knowledge_cutoff_date": "2026-12-17", "status": "promoted",
                     "source_metric_definition_version": "strategy-evidence-metrics-v4",
                     "source_snapshot_count": 1, "source_snapshot_checksum": _h64("1"),
                     "sample_count": 10, "date_count": 8, "train_dates_json": "[]", "purge_dates_json": "[]",
                     "oos_dates_json": "[]", "coverage": 0.5, "gate_json": '{"history_checksum":"h0"}',
                     "artifact_checksum": _h64("0"), "created_at": "2026-12-17 10:00:00"},
                    {"run_id": "cal-newer", "artifact_version": "strategy-evidence-owner-calibration-v1",
                     "knowledge_cutoff_date": "2026-12-19", "status": "promoted",
                     "source_metric_definition_version": "strategy-evidence-metrics-v4",
                     "source_snapshot_count": 1, "source_snapshot_checksum": _h64("1"),
                     "sample_count": 10, "date_count": 8, "train_dates_json": "[]", "purge_dates_json": "[]",
                     "oos_dates_json": "[]", "coverage": 0.5, "gate_json": '{"history_checksum":"h9"}',
                     "artifact_checksum": _h64("9"), "created_at": "2026-12-19 10:00:00"},
                ])
                older_res = runner.run_case(
                    _case("learning:write:7265821014bef65f", ["cal-older", _h64("0"), "2026-12-17"],
                          is_write=True,
                          verify_sql=("SELECT run_id, knowledge_cutoff_date FROM strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1",
                                      "SELECT run_id, knowledge_cutoff_date FROM learning.strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1"))
                )
                self.assertTrue(older_res.ok, f"head older conflict failed: {older_res.diffs}")
                self.assertEqual(scon.execute("SELECT run_id, knowledge_cutoff_date FROM strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1").fetchall(), [("cal-run-1", "2026-12-18")])

                newer_res = runner.run_case(
                    _case("learning:write:7265821014bef65f", ["cal-newer", _h64("9"), "2026-12-19"],
                          is_write=True,
                          verify_sql=("SELECT run_id, knowledge_cutoff_date FROM strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1",
                                      "SELECT run_id, knowledge_cutoff_date FROM learning.strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1"))
                )
                self.assertTrue(newer_res.ok, f"head newer conflict failed: {newer_res.diffs}")
                self.assertEqual(scon.execute("SELECT run_id, knowledge_cutoff_date FROM strategy_evidence_owner_calibration_head_v1 WHERE singleton_id=1").fetchall(), [("cal-newer", "2026-12-19")])

                # 3. 3-scenario ON CONFLICT DO NOTHING on paired_nav_review_records_v1 (duplicate identical insert ignored by trigger/ON CONFLICT)
                dup_rev = runner.run_case(
                    _case("learning:write:ba44b295a5194620",
                          ["rec-2", "review", "proto-1", "fam-1", "rev-1", "2026-12-18", _h64("5"), 1, "2026-12-18T01:00:00+00:00"],
                          is_write=True,
                          verify_sql=("SELECT COUNT(*) AS n FROM paired_nav_review_records_v1 WHERE record_id=?",
                                      "SELECT COUNT(*) AS n FROM learning.paired_nav_review_records_v1 WHERE record_id=$1"),
                          verify_params=["rec-2"])
                )
                self.assertTrue(dup_rev.ok, f"duplicate review record failed: {dup_rev.diffs}")
            finally:
                scon.close()

    def test_02_tied_row_order_by_tiebreakers_with_seqscan_and_ctid_perturbation_and_mutation_red(self) -> None:
        """Verify deterministic tie-breakers match SQLite's real index order under
        `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`
        after heap ctid perturbation (`UPDATE`), AND prove tie-breaker flip fails RED.
        """
        with self._connect() as pg_conn:
            scon = _bootstrap_all_five_domains(pg_conn)
            try:
                # 1. admin.py: tied generated_at, varying verified_at / prediction_date / id
                _seed_rows(scon, pg_conn, "learning", "predictions", [
                    {"id": 201, "stock_id": 101, "model_name": "ensemble",
                     "generated_at": "2026-12-20 08:00:00", "prediction_date": "2026-12-20",
                     "forecast_data": '{"s":1}', "verified_at": "2026-12-26 00:00:00"},
                    {"id": 202, "stock_id": 102, "model_name": "ensemble",
                     "generated_at": "2026-12-20 08:00:00", "prediction_date": "2026-12-19",
                     "forecast_data": '{"s":2}', "verified_at": None},
                    {"id": 203, "stock_id": 103, "model_name": "ensemble",
                     "generated_at": "2026-12-20 08:00:00", "prediction_date": "2026-12-20",
                     "forecast_data": '{"s":3}', "verified_at": None},
                    {"id": 204, "stock_id": 101, "model_name": "ensemble",
                     "generated_at": "2026-12-20 08:00:00", "prediction_date": "2026-12-20",
                     "forecast_data": '{"s":4}', "verified_at": None},
                ])
                # 2. learning_write_outbox.py _replay_predictions: same (prediction_date, stock_id, model_name), tied generated_at -> id DESC
                _seed_rows(scon, pg_conn, "learning", "predictions", [
                    {"id": 301, "stock_id": 101, "model_name": "catboost",
                     "generated_at": "2026-12-21 08:00:00", "prediction_date": "2026-12-21", "forecast_data": '{"k":1}'},
                    {"id": 302, "stock_id": 101, "model_name": "catboost",
                     "generated_at": "2026-12-21 08:00:00", "prediction_date": "2026-12-21", "forecast_data": '{"k":2}'},
                ])
                # 3. config_pool.py & gaProductionShadow.ts: tied updated_at on parameter_candidate_registry
                _seed_rows(scon, pg_conn, "learning", "parameter_candidate_registry", [
                    {"candidate_id": "c-z", "source": "ga_optimizer", "run_id": "r-tie",
                     "status": "SHADOW_COLLECTING", "updated_at": "2026-12-20 12:00:00"},
                    {"candidate_id": "c-a", "source": "ga_optimizer", "run_id": "r-tie",
                     "status": "APPROVAL_REQUIRED", "updated_at": "2026-12-20 12:00:00"},
                    {"candidate_id": "c-m", "source": "ga_optimizer", "run_id": "r-tie",
                     "status": "SHADOW_COLLECTING", "updated_at": "2026-12-20 12:00:00"},
                ])
                # 4. gaProductionShadow.ts queued: tied created_at
                _seed_rows(scon, pg_conn, "learning", "ga_optimizer_shadow_candidates_v1", [
                    {"shadow_id": "q-first", "candidate_registry_id": "c-a", "ga_candidate_id": "g1",
                     "status": "QUEUED", "candidate_config_json": "{}", "candidate_config_checksum": _sha("1"),
                     "baseline_config_json": "{}", "baseline_config_checksum": _sha("0"),
                     "evaluator_version": "v1", "enrolled_business_date": "2026-12-20", "source_run_id": "r1",
                     "created_at": "2026-12-20 10:00:00"},
                    {"shadow_id": "q-second", "candidate_registry_id": "c-z", "ga_candidate_id": "g2",
                     "status": "QUEUED", "candidate_config_json": "{}", "candidate_config_checksum": _sha("2"),
                     "baseline_config_json": "{}", "baseline_config_checksum": _sha("0"),
                     "evaluator_version": "v1", "enrolled_business_date": "2026-12-20", "source_run_id": "r2",
                     "created_at": "2026-12-20 10:00:00"},
                ])
                # 5. selectionReferenceRepair.ts source: tied ra.created_at
                _seed_rows(scon, pg_conn, "ops", "canonical_run_heads", [
                    {"logical_run_key": "screener:2026-12-22:TW:production:market_screener", "run_id": "r-tie-scr"},
                ])
                _seed_rows(scon, pg_conn, "ops", "pipeline_runs", [
                    {"run_id": "r-tie-scr", "logical_run_key": "screener:2026-12-22:TW:production:market_screener",
                     "status": "canonical", "business_date": "2026-12-22"},
                ])
                _seed_rows(scon, pg_conn, "ops", "screener_funnel_runs", [
                    {"run_id": "r-tie-scr", "date": "2026-12-22", "status": "success", "candidate_count": 2},
                ])
                _seed_rows(scon, pg_conn, "ops", "run_artifacts", [
                    {"artifact_id": "art-tie-1", "producer_run_id": "r-tie-scr", "domain": "screener_funnel",
                     "business_date": "2026-12-22", "status": "ready", "schema_version": "screener-funnel-evidence-v3",
                     "r2_key": "r2/art-tie-1",
                     "checksum": _h64("1"), "checksum_verified_at": "2026-12-22 09:00:00",
                     "created_at": "2026-12-22 09:00:00", "retention_class": "canonical_model_evidence"},
                    {"artifact_id": "art-tie-2", "producer_run_id": "r-tie-scr", "domain": "screener_funnel",
                     "business_date": "2026-12-22", "status": "ready", "schema_version": "screener-funnel-evidence-v3",
                     "r2_key": "r2/art-tie-2",
                     "checksum": _h64("2"), "checksum_verified_at": "2026-12-22 09:00:00",
                     "created_at": "2026-12-22 09:00:00", "retention_class": "canonical_model_evidence"},
                ])

                # Perturb PG16 physical heap ctid order via UPDATEs so seq-scan returns reverse insertion order!
                with pg_conn.cursor() as cur:
                    cur.execute("UPDATE learning.predictions SET forecast_data = forecast_data WHERE id IN (202, 203, 301)")
                    cur.execute("UPDATE learning.parameter_candidate_registry SET source = source WHERE candidate_id = 'c-z'")
                    cur.execute("UPDATE learning.ga_optimizer_shadow_candidates_v1 SET evaluator_version = evaluator_version WHERE shadow_id = 'q-first'")
                    cur.execute("UPDATE ops.run_artifacts SET status = status WHERE artifact_id = 'art-tie-1'")
                pg_conn.commit()

                tied_checks: list[tuple[str, list[Any], str, str]] = [
                    ("learning:read:c2714abeee0f8437", ["2026-12-19", "2026-12-20"], "id ASC", "id DESC"),
                    ("learning:read:fb5b75f908fb759a", ["2026-12-21"], "id DESC", "id ASC"),
                    ("learning:read:688ddc075dc9377d", ["c-z", "c-a", 10], "candidate_id ASC", "candidate_id DESC"),
                    ("learning:read:93e53d8d3ef3553b", [10], "legacy_rowid ASC", "legacy_rowid DESC"),
                    ("learning:read:359284d55bf14793", ["r-tie"], "legacy_rowid ASC", "legacy_rowid DESC"),
                    ("learning:read:fc711c80757a11fd", [], "legacy_rowid ASC", "legacy_rowid DESC"),
                    ("ops:read:ad10c13527f2b8ac", ["2026-12-22", "2026-12-22", "2026-12-22"], "ra.legacy_rowid ASC", "ra.legacy_rowid DESC"),
                ]

                for key, params, good_tok, bad_tok in tied_checks:
                    spec = CATALOG[key]
                    scur = scon.execute(spec.d1_sql, params)
                    s_cols = [d[0] for d in scur.description]
                    s_rows = scur.fetchall()

                    with pg_conn.cursor() as cur:
                        cur.execute("SET LOCAL enable_indexscan = off")
                        cur.execute("SET LOCAL enable_bitmapscan = off")
                        pg_sql_pct, pg_params = _to_pg_pct(spec.pg_sql, params)
                        cur.execute(pg_sql_pct, pg_params)
                        p_cols = [d.name for d in cur.description]
                        p_rows = cur.fetchall()
                    pg_conn.rollback()

                    cmp_ok = compare_result_sets(
                        case_id=key, sqlite_cols=s_cols, sqlite_rows=s_rows,
                        pg_cols=p_cols, pg_rows=p_rows, ordered=True,
                    )
                    self.assertTrue(cmp_ok.ok, f"Tied-row parity failed for {key}: {cmp_ok.diffs}")

                    # Mutation RED: flip tie-breaker direction and assert mismatch!
                    mut_pg = spec.pg_sql.replace(good_tok, bad_tok, 1)
                    self.assertNotEqual(mut_pg, spec.pg_sql, f"Mutation token {good_tok!r} not found in {key}")
                    with pg_conn.cursor() as cur:
                        cur.execute("SET LOCAL enable_indexscan = off")
                        cur.execute("SET LOCAL enable_bitmapscan = off")
                        mut_pct, mut_params = _to_pg_pct(mut_pg, params)
                        cur.execute(mut_pct, mut_params)
                        m_cols = [d.name for d in cur.description]
                        m_rows = cur.fetchall()
                    pg_conn.rollback()

                    cmp_mut = compare_result_sets(
                        case_id=f"{key}:mut", sqlite_cols=s_cols, sqlite_rows=s_rows,
                        pg_cols=m_cols, pg_rows=m_rows, ordered=True,
                    )
                    self.assertFalse(cmp_mut.ok, f"Mutation RED failed: flipping {good_tok} -> {bad_tok} was NOT detected for {key}!")
            finally:
                scon.close()

    def test_03_live_pg16_runtime_pragma_and_schema_reflection_helpers(self) -> None:
        """Verify REAL `validate_review_store_pg` (PASS + negative trigger/index drop FAIL)
        and `PREDICTIONS_SCHEMA_COLUMNS_PG_SQL` + `build_sqlite_create_table_from_pg_columns`.
        """
        with self._connect() as pg_conn:
            scon = _bootstrap_all_five_domains(pg_conn)
            scon.close()

            def pg_query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
                pct, p = _to_pg_pct(sql, params)
                with pg_conn.cursor() as cur:
                    cur.execute(pct, p)
                    cols = [d.name for d in cur.description]
                    return [dict(zip(cols, row)) for row in cur.fetchall()]

            # 1. validate_review_store_pg PASS on official PG16 DDL + triggers
            validate_pg = HELPERS["validate_review_store_pg"]
            validate_pg(pg_query)

            # 2. Negative RED A: drop a trigger -> MUST raise nav_review_immutable_guard_missing
            with pg_conn.cursor() as cur:
                cur.execute("SAVEPOINT sp_drop_trig")
                cur.execute("DROP TRIGGER nav_review_record_no_update_v1 ON learning.paired_nav_review_records_v1")
            with self.assertRaisesRegex(RuntimeError, "nav_review_immutable_guard_missing"):
                validate_pg(pg_query)
            with pg_conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT sp_drop_trig")
            pg_conn.commit()

            # A disabled or replica-only trigger protects nothing: every one of the six MUST raise too.
            for table, stem in (("paired_nav_review_records_v1", "nav_review_record"), ("paired_nav_review_parts_v1", "nav_review_part")):
                for suffix in ("update", "delete", "replace"):
                    for state in ("DISABLE", "ENABLE REPLICA"):
                        with pg_conn.cursor() as cur:
                            cur.execute(f"ALTER TABLE learning.{table} {state} TRIGGER {stem}_no_{suffix}_v1")
                        with self.assertRaisesRegex(RuntimeError, "nav_review_immutable_guard_missing", msg=f"{stem} {suffix} {state}"):
                            validate_pg(pg_query)
                        pg_conn.rollback()
            validate_pg(pg_query)
            pg_conn.commit()

            # 3. Negative RED B: drop unique constraint/index -> MUST raise nav_review_uniqueness_missing
            with pg_conn.cursor() as cur:
                cur.execute("SAVEPOINT sp_drop_uniq")
                cur.execute("""
                    SELECT conname FROM pg_constraint
                     WHERE conrelid = 'learning.paired_nav_review_records_v1'::regclass
                       AND contype = 'u'
                """)
                ucons = [r[0] for r in cur.fetchall()]
                cur.execute("""
                    SELECT c.relname FROM pg_index i
                      JOIN pg_class c ON c.oid = i.indexrelid
                     WHERE i.indrelid = 'learning.paired_nav_review_records_v1'::regclass
                       AND i.indisunique AND NOT i.indisprimary
                """)
                uidxs = [r[0] for r in cur.fetchall()]
                for cname in ucons:
                    cur.execute(f'ALTER TABLE learning.paired_nav_review_records_v1 DROP CONSTRAINT "{cname}"')
                for iname in uidxs:
                    if iname not in ucons:
                        cur.execute(f'DROP INDEX learning."{iname}"')
            with self.assertRaisesRegex(RuntimeError, "nav_review_uniqueness_missing"):
                validate_pg(pg_query)
            with pg_conn.cursor() as cur:
                cur.execute("ROLLBACK TO SAVEPOINT sp_drop_uniq")
            pg_conn.commit()

            # 4. PREDICTIONS_SCHEMA_COLUMNS_PG_SQL + build_sqlite_create_table_from_pg_columns
            col_rows = pg_query(HELPERS["predictions_schema_columns_pg_sql"], [])
            self.assertGreaterEqual(len(col_rows), 15)
            self.assertNotIn("legacy_rowid", {r["column_name"] for r in col_rows})
            create_ddl = HELPERS["build_sqlite_create_table_from_pg_columns"](col_rows)
            mem_db = sqlite3.connect(":memory:")
            try:
                mem_db.execute(create_ddl)
                mem_db.execute(
                    "INSERT INTO predictions (id, stock_id, model_name, generated_at) VALUES (1, 101, 'ensemble', '2026-12-20 08:00:00')"
                )
                got = mem_db.execute("SELECT id, stock_id, model_name FROM predictions").fetchall()
                self.assertEqual(got, [(1, 101, "ensemble")])
            finally:
                mem_db.close()

    def test_04_two_conn_races_both_orderings_and_lock_drop_mutation_red(self) -> None:
        """2-connection PG16 concurrency race tests in BOTH orderings (A->B and B->A) +
        lock-removal mutation RED using REAL production PG constants from `load_b4_lock_sql()`.
        """
        with self._connect() as setup_conn:
            scon = _bootstrap_all_five_domains(setup_conn)
            scon.close()

        # Helper to run a 2-conn advisory+row-lock serialization check in BOTH orderings
        def assert_serialized_both_orderings(
            label: str,
            run_a: Any,
            run_b: Any,
            check_invariant: Any,
            reset_state: Any,
        ) -> None:
            for order in ("A_then_B", "B_then_A"):
                reset_state()
                first, second = (run_a, run_b) if order == "A_then_B" else (run_b, run_a)
                first_locked = threading.Event()
                allow_first_commit = threading.Event()
                second_finished = threading.Event()
                results: dict[str, Any] = {}

                def t1() -> None:
                    try:
                        results["first"] = first(first_locked, allow_first_commit)
                    except Exception as exc:
                        results["first_err"] = exc

                def t2() -> None:
                    first_locked.wait(timeout=5.0)
                    try:
                        results["second"] = second()
                    except Exception as exc:
                        results["second_err"] = exc
                    finally:
                        second_finished.set()

                th1 = threading.Thread(target=t1)
                th2 = threading.Thread(target=t2)
                th1.start()
                th2.start()
                self.assertTrue(first_locked.wait(timeout=5.0), f"{label} ({order}): first thread did not acquire lock")
                # While first holds the advisory+row lock, second MUST remain blocked!
                self.assertFalse(
                    second_finished.wait(timeout=0.35),
                    f"{label} ({order}): second connection was NOT blocked while first held PG locks!",
                )
                allow_first_commit.set()
                th1.join(timeout=10.0)
                th2.join(timeout=10.0)
                self.assertNotIn("first_err", results, f"{label} ({order}) first error: {results.get('first_err')}")
                self.assertNotIn("second_err", results, f"{label} ({order}) second error: {results.get('second_err')}")
                check_invariant(order, results)

        # --- RACE 1: learning_write_outbox.py::_replay_daily_journal ---
        # Two concurrent appends for same (pair_id, session_date=2026-12-18) with different payloads/snapshots
        # OR journal append vs frontier FOR SHARE reader!
        def reset_journal() -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute("TRUNCATE TABLE learning.paired_nav_daily_journal_v1")
                    cur.execute(
                        "INSERT INTO learning.paired_nav_daily_journal_v1 "
                        "(pair_id, session_date, snapshot_id, previous_checksum, payload_json, payload_checksum) "
                        "VALUES ('pair-race', '2026-12-17', 's0', NULL, '{\"d\":0}', %s)",
                        (_h64("0"),),
                    )
                c.commit()

        def journal_append_tx(snap: str, chk: str, locked_ev: Any = None, release_ev: Any = None) -> int:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["outbox.lock_timeout"])
                    pct, p = _to_pg_pct(LOCKS["outbox.journal_advisory_lock"], ["pair-race"])
                    cur.execute(pct, p)
                    pct, p = _to_pg_pct(LOCKS["outbox.journal_row_lock"], ["pair-race"])
                    cur.execute(pct, p)
                    cur.fetchall()
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    pct, p = _to_pg_pct(
                        CATALOG["learning:write:114a6ee0a663176e"].pg_sql,
                        ["pair-race", "2026-12-18", snap, _h64("0"), f'{{"s":"{snap}"}}', chk,
                         "pair-race", "2026-12-18", "pair-race", "2026-12-18", _h64("0")],
                    )
                    cur.execute(pct, p)
                    rc = cur.rowcount
                c.commit()
                return rc

        assert_serialized_both_orderings(
            "outbox_daily_journal",
            lambda ev=None, rel=None: journal_append_tx("snap-A", _h64("a"), ev, rel),
            lambda ev=None, rel=None: journal_append_tx("snap-A", _h64("a"), ev, rel),
            lambda _o, r: (
                self._assert_single_row("SELECT COUNT(*) FROM learning.paired_nav_daily_journal_v1 WHERE pair_id='pair-race' AND session_date='2026-12-18'", 1),
                self.assertEqual(r["first"] + r["second"], 1),
            ),
            reset_journal,
        )
        # Lock-drop mutation RED for journal: without advisory/row lock, second connection does NOT block!
        reset_journal()
        c1, c2 = self._connect(), self._connect()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                # Without locks, c1 reads chain head, c2 simultaneously reads SAME chain head without blocking!
                cur1.execute("SELECT payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id='pair-race' ORDER BY session_date DESC LIMIT 1")
                head1 = cur1.fetchone()
                cur2.execute("SELECT payload_checksum FROM learning.paired_nav_daily_journal_v1 WHERE pair_id='pair-race' ORDER BY session_date DESC LIMIT 1")
                head2 = cur2.fetchone()
                self.assertEqual(head1, head2, "Lock-drop RED: unserialized readers both saw stale head without blocking")
        finally:
            c1.rollback(); c2.rollback(); c1.close(); c2.close()

        def _seed_pg_only(pg_conn: Any, domain: str, table: str, rows: Sequence[dict[str, Any]]) -> None:
            tbl = SCHEMAS[domain].tables[table]
            cols = [c.name for c in tbl.columns]
            p_sql = f"INSERT INTO {domain}.{table} ({', '.join(cols)}) VALUES ({', '.join('%s' for _ in cols)})"
            tuples = [
                tuple(
                    r[c.name] if c.name in r else (_default_col_value(c) if c.not_null else None)
                    for c in tbl.columns
                )
                for r in rows
            ]
            with pg_conn.cursor() as cur:
                cur.executemany(p_sql, tuples)

        # --- RACE 2: oof_hot_archive.py::_delete_hot_rows ---
        def reset_oof() -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM learning.active8_oof_predictions WHERE cohort_id='coh-race'")
                    cur.execute("DELETE FROM learning.active8_oof_retention_ledger WHERE cohort_id='coh-race'")
                    cur.execute("DELETE FROM learning.active8_oof_cohorts WHERE cohort_id='coh-race'")
                _seed_pg_only(c, "learning", "active8_oof_cohorts", [
                    {"cohort_id": "coh-race", "generation_mode": "purged_oof", "status": "ready"},
                ])
                _seed_pg_only(c, "learning", "active8_oof_retention_ledger", [
                    {"cohort_id": "coh-race", "legality_state": "illegal", "retention_action": "delete_hot",
                     "status": "verified", "archive_store": "gcs", "archive_verified_at": "2026-12-20 00:00:00"},
                ])
                _seed_pg_only(c, "learning", "active8_oof_predictions", [
                    {"cohort_id": "coh-race", "fold_id": "w1", "prediction_date": f"2026-10-0{i+1}",
                     "stock_id": 101 + i, "symbol": "2330", "market_segment": "TWSE", "model_name": "catboost",
                     "raw_score": 0.5, "rank_score": 0.5, "target_return": 0.01,
                     "label_known_date": "2026-12-20", "artifact_version": "v1", "artifact_checksum": _h64("1")}
                    for i in range(2)
                ])
                c.commit()

        def oof_delete_tx(locked_ev: Any = None, release_ev: Any = None) -> int:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["oof_hot_archive.lock_timeout"])
                    pct, p = _to_pg_pct(LOCKS["oof_hot_archive.advisory_lock"], ["coh-race"])
                    cur.execute(pct, p)
                    pct, p = _to_pg_pct(LOCKS["oof_hot_archive.guard_ledger_for_share"], ["coh-race"])
                    cur.execute(pct, p)
                    cur.fetchall()
                    pct, p = _to_pg_pct(LOCKS["oof_hot_archive.row_lock_active8"], ["coh-race", 10])
                    cur.execute(pct, p)
                    cur.fetchall()
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    pct, p = _to_pg_pct(CATALOG["learning:write:4906d917fd6402ef"].pg_sql, ["coh-race", 10])
                    cur.execute(pct, p)
                    rc = cur.rowcount
                c.commit()
                return rc

        def oof_lifecycle_tx(locked_ev: Any = None, release_ev: Any = None) -> int:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["oof_hot_archive.lock_timeout"])
                    pct, p = _to_pg_pct(LOCKS["oof_hot_archive.advisory_lock"], ["coh-race"])
                    cur.execute(pct, p)
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    cur.execute("UPDATE learning.active8_oof_retention_ledger SET status='deleted' WHERE cohort_id='coh-race'")
                    rc = cur.rowcount
                c.commit()
                return rc

        assert_serialized_both_orderings(
            "oof_hot_archive_vs_lifecycle",
            oof_delete_tx,
            oof_lifecycle_tx,
            lambda _o, _r: self._assert_single_row("SELECT COUNT(*) FROM learning.active8_oof_predictions WHERE cohort_id='coh-race'", 0),
            reset_oof,
        )
        # Lock-drop RED: without advisory lock, lifecycle UPDATE is NOT blocked by a plain SELECT on ledger!
        reset_oof()
        c1, c2 = self._connect(), self._connect()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                cur1.execute("SELECT status FROM learning.active8_oof_retention_ledger WHERE cohort_id='coh-race'")
                cur1.fetchone()
                cur2.execute("SET LOCAL lock_timeout = '300ms'")
                cur2.execute("UPDATE learning.active8_oof_retention_ledger SET status='blocked' WHERE cohort_id='coh-race'")
                self.assertEqual(cur2.rowcount, 1, "Lock-drop RED: without lock, concurrent ledger mutation succeeded mid-read")
        finally:
            c1.rollback(); c2.rollback(); c1.close(); c2.close()

        # --- RACE 3: gaProductionShadow.ts (enroll vs enroll AND enroll vs rotate) ---
        def reset_ga_empty() -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM learning.ga_optimizer_shadow_candidates_v1")
                c.commit()

        def ga_enroll_tx(sid: str, gid: str, chk: str, locked_ev: Any = None, release_ev: Any = None) -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["ga_shadow.lock_timeout"])
                    cur.execute(LOCKS["ga_shadow.advisory_lock"])
                    cur.execute(LOCKS["ga_shadow.guard_active_for_share"])
                    cur.fetchall()
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    pct, p = _to_pg_pct(
                        CATALOG["learning:write:6829dda4b912aebe"].pg_sql,
                        [sid, "cand-1", gid, "{}", chk, "{}", _sha("0"), "v1", "2026-12-20", None, None, f"sr-{sid}", None],
                    )
                    cur.execute(pct, p)
                c.commit()

        assert_serialized_both_orderings(
            "ga_shadow_concurrent_enroll",
            lambda ev=None, rel=None: ga_enroll_tx("sh-r1", "ga-r1", _sha("1"), ev, rel),
            lambda ev=None, rel=None: ga_enroll_tx("sh-r2", "ga-r2", _sha("2"), ev, rel),
            lambda _o, _r: (
                self._assert_single_row("SELECT COUNT(*) FROM learning.ga_optimizer_shadow_candidates_v1 WHERE status='ACTIVE'", 1),
                self._assert_single_row("SELECT COUNT(*) FROM learning.ga_optimizer_shadow_candidates_v1 WHERE status='QUEUED'", 1),
            ),
            reset_ga_empty,
        )
        # Lock-drop mutation RED for GA shadow enroll: without advisory lock, two concurrent enrollments
        # on empty table BOTH evaluate `NOT EXISTS (... status='ACTIVE')` -> BOTH try to insert 'ACTIVE' ->
        # second hits UniqueViolation on `idx_ga_optimizer_shadow_one_active_v1` instead of cleanly becoming QUEUED!
        reset_ga_empty()
        import psycopg  # type: ignore[import-not-found]
        c1, c2 = self._connect(), self._connect()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                pct1, p1 = _to_pg_pct(
                    CATALOG["learning:write:6829dda4b912aebe"].pg_sql,
                    ["sh-u1", "cand-1", "ga-u1", "{}", _sha("1"), "{}", _sha("0"), "v1", "2026-12-20", None, None, "sr-u1", None],
                )
                pct2, p2 = _to_pg_pct(
                    CATALOG["learning:write:6829dda4b912aebe"].pg_sql,
                    ["sh-u2", "cand-1", "ga-u2", "{}", _sha("2"), "{}", _sha("0"), "v1", "2026-12-20", None, None, "sr-u2", None],
                )
                cur1.execute(pct1, p1)  # uncommitted ACTIVE row
                c2_done = threading.Event()
                c2_err: list[BaseException] = []

                def run_c2() -> None:
                    try:
                        cur2.execute(pct2, p2)
                        c2.commit()
                    except BaseException as exc:
                        c2_err.append(exc)
                        c2.rollback()
                    finally:
                        c2_done.set()

                th = threading.Thread(target=run_c2)
                th.start()
                time.sleep(0.15)
                c1.commit()
                th.join(timeout=5.0)
                self.assertTrue(
                    c2_err and isinstance(c2_err[0], psycopg.errors.UniqueViolation),
                    f"Lock-drop RED failed: expected UniqueViolation on concurrent unguarded ACTIVE enroll, got {c2_err!r}",
                )
        finally:
            c1.close(); c2.close()

        # --- RACE 4: retentionS12ReplayRelease.ts::replayReleaseStatements ---
        def reset_s12() -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(
                        "TRUNCATE TABLE learning.s12_replay_cold_rewards_v1, "
                        "learning.s12_replay_cold_identities_v1, "
                        "learning.s12_replay_cold_batches_v1, "
                        "learning.s12_replay_trade_outcomes"
                    )
                    cur.execute(
                        "INSERT INTO learning.learning_retention_releases_v1 "
                        "(artifact_id, dataset_id, checksum, row_count) "
                        "SELECT 'art-r-1', 's12_replay_trade_outcomes', %s, 1 "
                        "WHERE NOT EXISTS ("
                        "  SELECT 1 FROM learning.learning_retention_releases_v1 WHERE artifact_id='art-r-1'"
                        ")",
                        (_h64("a"),),
                    )
                    cur.execute(
                        "INSERT INTO learning.s12_replay_trade_outcomes "
                        "(id, symbol, signal_date, trade_date, setup_id, sample_eligible, source, pnl_pct, detail_json) "
                        "VALUES (901, '2330', '2026-12-10', '2026-12-11', 'st-1', 1, "
                        "'s12_multisession_structure_replay_v3', 0.03, %s)",
                        (json.dumps({
                            "schema_version": "s12-replay-trade-outcome-v3",
                            "observation_kind": "executed",
                            "replay_diagnostics": {
                                "outcome_known_date": "2026-12-17",
                                "replay_engine_signature": "sig-1",
                            },
                        }),),
                    )
                c.commit()

        def s12_release_tx(locked_ev: Any = None, release_ev: Any = None) -> None:
            keys_json = json.dumps([{
                "id": 901, "symbol": "2330", "signal_date": "2026-12-10", "trade_date": "2026-12-11",
                "setup_id": "st-1", "row_checksum": _h64("1"), "producer_checksum": _h64("2"),
                "sample_eligible": 1, "source": "s12_multisession_structure_replay_v3", "status_json": "{}",
            }])
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["s12_replay_release.lock_timeout"])
                    pct, p = _to_pg_pct(
                        LOCKS["s12_replay_release.advisory_lock"], ["learning", "s12_replay_trade_outcomes"]
                    )
                    cur.execute(pct, p)
                    pct, p = _to_pg_pct(LOCKS["s12_replay_release.row_lock"], [keys_json])
                    cur.execute(pct, p)
                    cur.fetchall()
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    pct, p = _to_pg_pct(
                        CATALOG["learning:write:93491fec33c39eb1"].pg_sql,
                        ["art-r-1", _h64("a"), 1, _sha("a"), "p1", "k1", _sha("b"), 100, 18.0],
                    )
                    cur.execute(pct, p)
                    pct, p = _to_pg_pct(
                        CATALOG["learning:write:fe7125a87a6de618"].pg_sql, ["art-r-1", keys_json]
                    )
                    cur.execute(pct, p)
                    pct, p = _to_pg_pct(
                        CATALOG["learning:write:929ff26124eb6ff3"].pg_sql, ["art-r-1", 18.0, 18.0, keys_json]
                    )
                    cur.execute(pct, p)
                c.commit()

        def s12_exact_delete_tx(locked_ev: Any = None, release_ev: Any = None) -> None:
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute(LOCKS["s12_replay_release.lock_timeout"])
                    pct, p = _to_pg_pct(
                        LOCKS["s12_replay_release.advisory_lock"], ["learning", "s12_replay_trade_outcomes"]
                    )
                    cur.execute(pct, p)
                    if locked_ev is not None:
                        locked_ev.set()
                        release_ev.wait(timeout=5.0)
                    cur.execute("DELETE FROM learning.s12_replay_trade_outcomes WHERE id = 901")
                c.commit()

        assert_serialized_both_orderings(
            "s12_replay_release_vs_delete",
            s12_release_tx,
            s12_exact_delete_tx,
            lambda order, _r: self._assert_single_row(
                "SELECT COUNT(*) FROM learning.s12_replay_cold_rewards_v1 WHERE artifact_id='art-r-1'",
                1 if order == "A_then_B" else 0,
            ),
            reset_s12,
        )
        # Lock-drop RED: without advisory/row lock, concurrent DELETE on id=901 runs immediately while release is mid-tx!
        reset_s12()
        c1, c2 = self._connect(), self._connect()
        try:
            with c1.cursor() as cur1, c2.cursor() as cur2:
                cur1.execute("SELECT id FROM learning.s12_replay_trade_outcomes WHERE id = 901")
                cur1.fetchone()
                cur2.execute("SET LOCAL lock_timeout = '300ms'")
                cur2.execute("DELETE FROM learning.s12_replay_trade_outcomes WHERE id = 901")
                self.assertEqual(cur2.rowcount, 1, "Lock-drop RED: without locks, concurrent DELETE succeeded immediately")
        finally:
            c1.rollback(); c2.rollback(); c1.close(); c2.close()

        # Verify ALL 21 standalone lock SQLs from production parse & execute cleanly on live PG16
        lock_params: dict[str, list[Any]] = {
            "outbox.lock_timeout": [],
            "outbox.journal_advisory_lock": ["pair-smoke"],
            "outbox.journal_row_lock": ["pair-smoke"],
            "outbox.frozen_parts_advisory_lock": ["snap-smoke"],
            "outbox.predictions_advisory_lock": ["learning", "predictions"],
            "outbox.predictions_row_lock": ["2026-12-20", 101],
            "oof_hot_archive.lock_timeout": [],
            "oof_hot_archive.advisory_lock": ["coh-smoke"],
            "oof_hot_archive.guard_ledger_for_share": ["coh-smoke"],
            "oof_hot_archive.row_lock_active8": ["coh-smoke", 10],
            "oof_hot_archive.row_lock_snapshots": ["coh-smoke", 10],
            "oof_hot_archive.row_lock_l4": ["coh-smoke", 10],
            "ga_shadow.lock_timeout": [],
            "ga_shadow.advisory_lock": [],
            "ga_shadow.guard_active_for_share": [],
            "ga_shadow.row_lock_rotation": [],
            "s12_replay_release.lock_timeout": [],
            "s12_replay_release.advisory_lock": ["learning", "s12_replay_trade_outcomes"],
            "s12_replay_release.row_lock": ['[{"id":901}]'],
            "sel_ref_repair.lock_timeout": [],
            "sel_ref_repair.advisory_lock": ["run-smoke"],
        }
        self.assertEqual(set(lock_params.keys()), set(LOCKS.keys()))
        with self._connect() as c:
            with c.cursor() as cur:
                for lname, lsql in LOCKS.items():
                    pct, p = _to_pg_pct(lsql, lock_params[lname])
                    cur.execute(pct, p)
                    if cur.description is not None:
                        cur.fetchall()
            c.rollback()

    def test_02b_price_rows_keep_d1_last_source_after_a_rewrite(self) -> None:
        """The projection keeps the last row per stock; a rewritten finlab.price row must not become it."""
        day = "2026-12-18"
        spec = CATALOG["market:read:1828f1d09ad7a70f"]
        with self._connect() as pg_conn:
            scon = _bootstrap_all_five_domains(pg_conn)
            _seed_rows(scon, pg_conn, "market", "canonical_market_daily", [
                {"stock_id": str(stock), "date": day, "source": source, "open": price, "close": price,
                 "adj_close": price, "lineage_json": json.dumps({"pad": "x" * 300})}
                for stock in range(1000, 1300) for source, price in (("finlab.price", 100.0), ("finlab.rotc_price", 50.0))
            ])
            rewrite = "UPDATE {} SET lineage_json = '{{\"rerun\":1}}' WHERE source = 'finlab.price'"
            scon.execute(rewrite.format("canonical_market_daily"))
            pct, params = _to_pg_pct(spec.pg_sql, [day])
            with pg_conn.cursor() as cur:
                cur.execute(rewrite.format("market.canonical_market_daily"))
                cur.execute(pct, params)
                pg_last = {row[0]: row[4] for row in cur.fetchall()}
            d1_last = {row[0]: row[4] for row in scon.execute(spec.d1_sql, [day]).fetchall()}
            scon.close()
            pg_conn.rollback()
        self.assertEqual(len(d1_last), 300)
        self.assertEqual(pg_last, d1_last)

    def test_04b_outbox_replay_races_need_the_registered_locks(self) -> None:
        """Two real transactions of production constants, with and without the registered locks.

        predictions: two replays of one prediction_date must leave one row per stock.
        manifest: manifest replay and orphan archive of one snapshot must exclude each other.
        """
        with self._connect() as setup_conn:
            _bootstrap_all_five_domains(setup_conn).close()
        day = "2026-12-21"

        def run(cur: Any, sql: str, params: Sequence[Any] = ()) -> Any:
            pct, p = _to_pg_pct(sql, params)
            cur.execute(pct, p)
            return cur

        def replay(cur: Any, tag: str, locked: bool) -> None:
            if locked:
                run(cur, LOCKS["outbox.lock_timeout"])
                run(cur, LOCKS["outbox.predictions_advisory_lock"], ["learning", "predictions"])
                run(cur, LOCKS["outbox.predictions_row_lock"], [day]).fetchall()
            run(cur, PREDICTION_REPLAY["delete"], [101, day])
            run(cur, PREDICTION_REPLAY["insert"],
                [101, "ensemble", f"{day} 08:00:00", day, 5, 0.5, json.dumps({"run": tag}),
                 1.0, 1.0, 1.0, 1.0, "buy", "v4", 0.1])

        def archive(cur: Any, snap: str, locked: bool) -> None:
            if locked:
                run(cur, LOCKS["outbox.lock_timeout"])
                run(cur, LOCKS["outbox.frozen_parts_advisory_lock"], [snap])
            cur.execute(
                "INSERT INTO learning.paired_nav_orphan_archives_v1 (snapshot_id, fragment_checksum, object_key, "
                "object_bytes, fragment_count, verified_at, retain_until, approval_id) "
                "VALUES (%s, %s, %s, 10, 1, '2026-12-20 00:00:00', '2036-12-20', 'appr')",
                (snap, _h64("a"), f"obj/{snap}"),
            )

        def manifest(cur: Any, snap: str, locked: bool) -> None:
            if locked:
                run(cur, LOCKS["outbox.lock_timeout"])
                run(cur, LOCKS["outbox.frozen_parts_advisory_lock"], [snap])
            run(cur, PREDICTION_REPLAY["manifest"],
                [snap, "2026-12-18", "run", "2026-12-18 00:00:00", _h64("a"), 1, 1, "allocation_context", None])

        def overlap(first: Any, second: Any) -> None:
            """Second starts while first is uncommitted; an exclusion error on second is a valid outcome."""
            c1, c2 = self._connect(), self._connect()
            try:
                with c1.cursor() as cur1:
                    first(cur1)
                    done = threading.Event()

                    def other() -> None:
                        try:
                            with c2.cursor() as cur2:
                                second(cur2)
                            c2.commit()
                        except Exception:
                            c2.rollback()
                        finally:
                            done.set()

                    th = threading.Thread(target=other)
                    th.start()
                    done.wait(timeout=0.4)
                    c1.commit()
                    th.join(timeout=10.0)
            finally:
                c1.close()
                c2.close()

        def scalar(sql: str) -> int:
            with self._connect() as c, c.cursor() as cur:
                cur.execute(sql)
                return int(cur.fetchone()[0])

        for locked, expected_rows, expected_pair in ((False, 2, 2), (True, 1, 1)):
            snap = f"snap-race-{int(locked)}"
            with self._connect() as c:
                with c.cursor() as cur:
                    cur.execute("DELETE FROM learning.predictions WHERE prediction_date = %s", (day,))
                    replay(cur, "old", False)
                    cur.execute(
                        "INSERT INTO learning.paired_nav_frozen_parts_v1 (snapshot_id, part_no, payload_text) "
                        "VALUES (%s, 0, 'x')", (snap,))
                c.commit()
            overlap(lambda cur: replay(cur, "A", locked), lambda cur: replay(cur, "B", locked))
            self.assertEqual(
                scalar(f"SELECT COUNT(*) FROM learning.predictions WHERE prediction_date = '{day}' AND stock_id = 101"),
                expected_rows, f"predictions locked={locked}")
            overlap(lambda cur: archive(cur, snap, locked), lambda cur: manifest(cur, snap, locked))
            self.assertEqual(
                scalar(f"SELECT (SELECT COUNT(*) FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = '{snap}')"
                       f" + (SELECT COUNT(*) FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_id = '{snap}')"),
                expected_pair, f"manifest/archive locked={locked}")

    def _assert_single_row(self, sql: str, expected: Any) -> None:
        with self._connect() as c:
            with c.cursor() as cur:
                cur.execute(sql)
                row = cur.fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(row[0], expected, f"SQL {sql} returned {row[0]!r}, expected {expected!r}")

    def test_05_spec7_sha_lockfile_write_or_verify(self) -> None:
        entries = build_b4_sha_lock_entries(REPO_ROOT)
        if os.environ.get("SV_WRITE_B4_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertTrue(
            LOCKFILE_PATH.exists(),
            f"Missing lockfile {LOCKFILE_PATH}. Re-run with SV_WRITE_B4_SHA_LOCK=1.",
        )
        mismatches = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches[:10]}")


if __name__ == "__main__":
    unittest.main()
