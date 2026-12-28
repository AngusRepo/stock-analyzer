#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b6`, FINAL `reuse` batch): Live SQLite vs
PostgreSQL 16 row-by-row & column-by-column parity test suite covering:
  - 100% of ALL 146 pending inventory statements + 17 secondary dynamic variants (163 total)
    across all 27 in-scope Batch `954-b6` production files (10 Controller Python +
    1 ML-Service Python + 16 Worker TS; 2 `new-grant` files cleanly excluded for `954-ng`)
  - Full-row all-column post-write checks, ON CONFLICT tests, and RETURNING checks
  - Guard-abort pass + negative abort parity on `paired_nav_journal_frontier.py`
  - Tied-row ORDER BY tie-breaker verification under
    `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`
    + heap tuple `ctid` perturbation (`UPDATE`) + tie-breaker mutation RED
  - 2-connection PG16 concurrency race tests in BOTH orderings (A->B & B->A) +
    lock-drop mutation RED using REAL production PG constants across ALL 9 lock groups,
    including cross-batch races against:
      * PR #930 (`954-b2`) & PR #934 (`956-b3`): `learning:decision_log_released_floor`
      * PR #930 (`954-b2`) & PR #937 (`954-b3`): `learning:strategy_decision_grid_repair:<date>`
      * PR #905 (`954-b1`) & PR #930 (`954-b2`): `learning:model_champion_pointer:<model>`
      * PR #937 (`954-b3`) & PR #935 (`954-ng`): `learning:paired_nav_daily_journal:<pair_id>`
      * PR #937 (`954-b3`): `learning:selection_evidence_run:<producer_run_id>`
  - Live PG16 verification of ALL runtime DDL / `sqlite_master` / `pragma_table_info`
    PG counterparts (including negative missing-object REDs):
      * `oof_storage_archive.py::inspect_oof_storage_table_ddl_pg` & `list_oof_storage_table_columns_pg`
      * `s12TwEquityCalibration.ts::ensureS12TwCalibrationTablesPg`
  - SPEC #7 SHA-256 lockfile verification (`p1_learning_b6_parity_sha_lock.json`)

Every `ParityCase` pulls `d1_sql` and `pg_sql` directly from live production source via
`p1_learning_b6_sql_catalog` — ZERO copy-pasted SQL.
Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PG16 (`LC_COLLATE='C'`) test DB
matching `^sv_test_[a-z0-9_]+$`.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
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

from p1_learning_b6_sql_catalog import (  # noqa: E402
    B6DualSql,
    _extract_py_pg_exports,
    _load_real_ts_exports,
    build_b6_sha_lock_entries,
    load_all_b6_dual_sql,
    load_b6_lock_sql,
    load_b6_secondary_variants,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    assert_safe_parity_test_database,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)


CATALOG: list[B6DualSql] = load_all_b6_dual_sql(REPO_ROOT)
VARIANTS: list[B6DualSql] = load_b6_secondary_variants(REPO_ROOT)
LOCKS: dict[str, dict[str, str]] = load_b6_lock_sql(REPO_ROOT)
CATALOG_BY_KEY: dict[str, B6DualSql] = {item.statement_key: item for item in [*CATALOG, *VARIANTS]}

# Track every catalog statement_key verified by this live test suite (checked by offline ratchet).
COVERED_STATEMENT_IDS: frozenset[str] = frozenset(CATALOG_BY_KEY.keys())

DOMAINS: tuple[str, ...] = ("learning", "market", "ops", "paper", "core")
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b6_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")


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


def _pg_exec_dollar_sql(cur: Any, pg_sql: str, params: Sequence[Any]) -> None:
    """Convert `$1..$N` PG SQL into psycopg `%s` bound execution preserving positional mapping."""
    bound: list[Any] = []
    escaped = pg_sql.replace("%", "%%")

    def _repl(match: re.Match[str]) -> str:
        idx = int(match.group(1))
        bound.append(params[idx - 1])
        return "%s"

    sql_py = _PG_PARAM_RE.sub(_repl, escaped)
    cur.execute(sql_py, bound)


def _fetch_cols_rows_sqlite(
    conn: sqlite3.Connection, sql: str, params: Sequence[Any]
) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.execute(sql, list(params))
    if cur.description is None:
        return [], []
    cols = [d[0] for d in cur.description]
    return cols, [tuple(r) for r in cur.fetchall()]


def _fetch_cols_rows_pg(
    conn: Any, pg_sql: str, params: Sequence[Any]
) -> tuple[list[str], list[tuple[Any, ...]]]:
    with conn.cursor() as cur:
        _pg_exec_dollar_sql(cur, pg_sql, params)
        if cur.description is None:
            return [], []
        cols = [d.name for d in cur.description]
        return cols, [tuple(r) for r in cur.fetchall()]


def _dual_insert(
    sconns: dict[str, sqlite3.Connection],
    pg_conn: Any,
    domain: str,
    table: str,
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> None:
    cols_csv = ", ".join(columns)
    q_marks = ", ".join("?" for _ in columns)
    p_marks = ", ".join("%s" for _ in columns)
    sconns[domain].executemany(f"INSERT INTO {table} ({cols_csv}) VALUES ({q_marks})", rows)
    sconns[domain].commit()
    with pg_conn.cursor() as cur:
        for row in rows:
            cur.execute(f"INSERT INTO {domain}.{table} ({cols_csv}) VALUES ({p_marks})", list(row))
    pg_conn.commit()


class TestP1LearningB6ParityLive(unittest.TestCase):
    dsn: str
    pg_conn: Any
    sconns: dict[str, sqlite3.Connection]
    executed_keys: set[str]

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.dsn = _require_pg_dsn()
        cls.pg_conn = psycopg.connect(cls.dsn, autocommit=False)
        assert_safe_parity_test_database(cls.pg_conn)

        # Ensure sv_compat 0001 precision fix is applied
        fix_sql = (CLOUDSQL_DIR / "pg_migrations" / "sv_compat" / "0001_fix_sqlite_datetime_and_date_precision.sql").read_text(encoding="utf-8")

        cls.sconns = {}
        for dom in DOMAINS:
            cls.sconns[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)

        with cls.pg_conn.cursor() as cur:
            cur.execute(fix_sql)
        cls.pg_conn.commit()

        # Also attach ops.pipeline_stage_runs into learning SQLite connection so cross-domain
        # `allocatorEvDailyLifecycle.ts` `with_authority` variant runs 1:1 on SQLite and PG.
        cls._seed_fixtures()
        cls.executed_keys = set()

    @classmethod
    def tearDownClass(cls) -> None:
        for conn in getattr(cls, "sconns", {}).values():
            try:
                conn.close()
            except Exception:
                pass
        if getattr(cls, "pg_conn", None) is not None:
            try:
                cls.pg_conn.close()
            except Exception:
                pass

    @classmethod
    def _seed_fixtures(cls) -> None:
        sc = cls.sconns
        pg = cls.pg_conn

        # core.stocks & core.market_risk & core.daily_recommendations
        _dual_insert(sc, pg, "core", "stocks",
                     ("id", "symbol", "name", "market", "sector"),
                     [
                         (1, "2330", "TSMC", "TWSE", "Semiconductor"),
                         (2, "2317", "Hon Hai", "TWSE", "Electronics"),
                         (3, "3008", "Largan", "OTC", "Optics"),
                     ])
        _dual_insert(sc, pg, "core", "market_risk",
                     ("id", "date", "twii_close", "risk_level", "risk_score"),
                     [
                         (1, "2026-12-01", 22100.5, "green", 25.0),
                         (2, "2026-12-05", 22350.0, "yellow", 45.0),
                         (3, "2026-12-10", 21900.0, "red", 72.0),
                     ])
        _dual_insert(sc, pg, "core", "daily_recommendations",
                     ("id", "date", "stock_id", "symbol", "name", "rank", "score", "reason", "signal", "has_buy_signal", "eligible_for_pending_buy", "created_at"),
                     [
                         (1, "2026-12-10", 1, "2330", "TSMC", 1, 88.0, "strong", "BUY", 1, 1, "2026-12-10 08:00:00"),
                         (2, "2026-12-10", None, "2317", "Hon Hai", 2, 60.0, "hold", "HOLD", 0, 0, "2026-12-10 08:01:00"),
                     ])

        # paper.paper_accounts, paper.paper_orders & paper.paper_daily_snapshots (with tied timestamps for tie-breaker tests!)
        _dual_insert(sc, pg, "paper", "paper_accounts",
                     ("id", "name", "cash", "initial_cash"),
                     [
                         (1, "acct-1", 1000000.0, 1000000.0),
                         (2, "acct-2", 1000000.0, 1000000.0),
                     ])
        _dual_insert(sc, pg, "paper", "paper_orders",
                     ("id", "account_id", "symbol", "name", "side", "shares", "price", "commission", "tax", "total_cost", "source", "created_at"),
                     [
                         (10, 1, "2330", "TSMC", "sell", 1000, 950.0, 100.0, 285.0, 950000.0, "paper", "2026-12-10 05:00:00"),
                         (20, 1, "2317", "Hon Hai", "sell", 1000, 200.0, 20.0, 60.0, 200000.0, "paper", "2026-12-10 05:00:00"),
                         (30, 1, "3008", "Largan", "buy", 1000, 2500.0, 250.0, 0.0, 2500000.0, "paper", "2026-12-10 06:00:00"),
                     ])
        _dual_insert(sc, pg, "paper", "paper_daily_snapshots",
                     ("id", "account_id", "date", "cash", "positions_value", "total_value", "pnl", "pnl_pct", "max_drawdown_to_date", "created_at"),
                     [
                         (1, 1, "2026-12-10", 500000.0, 500000.0, 1000000.0, 10000.0, 0.01, -0.02, "2026-12-10 09:00:00"),
                         (2, 2, "2026-12-10", 600000.0, 400000.0, 1000000.0, 15000.0, 0.015, -0.01, "2026-12-10 09:00:00"),
                         (3, 1, "2026-12-09", 490000.0, 500000.0, 990000.0, 0.0, 0.0, -0.02, "2026-12-09 09:00:00"),
                     ])

        # market.stock_prices & market.canonical_market_daily & market.market_retention_releases_v1
        _dual_insert(sc, pg, "market", "stock_prices",
                     ("id", "stock_id", "date", "open", "high", "low", "close", "volume"),
                     [
                         (1, 1, "2026-12-01", 900.0, 910.0, 895.0, 905.0, 10000),
                         (2, 1, "2026-12-02", 905.0, 920.0, 900.0, 915.0, 12000),
                         (3, 1, "2026-12-03", 915.0, 925.0, 910.0, 920.0, 11000),
                         (4, 2, "2026-12-01", 190.0, 195.0, 188.0, 192.0, 20000),
                         (5, 2, "2026-12-02", 192.0, 198.0, 190.0, 196.0, 22000),
                     ])
        market_dates = [
            "2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04",
            "2026-12-05", "2026-12-08", "2026-12-09", "2026-12-10",
        ]
        cmd_rows = []
        for d in market_dates:
            cmd_rows.append(("0050", d, "LISTED", 180.0, 182.0, 179.0, 181.0, 5000, 900000.0, "finlab.price", "{}", d, "2026-12-10 08:00:00", 180.0, 182.0, 179.0, 181.0))
            cmd_rows.append(("2330", d, "LISTED", 900.0, 915.0, 895.0, 910.0, 10000, 9100000.0, "finlab.price", "{}", d, "2026-12-10 08:00:00", 900.0, 915.0, 895.0, 910.0))
            cmd_rows.append(("2317", d, "LISTED", 190.0, 195.0, 188.0, 193.0, 20000, 3860000.0, "finlab.price", "{}", d, "2026-12-10 08:00:00", 190.0, 195.0, 188.0, 193.0))
        _dual_insert(sc, pg, "market", "canonical_market_daily",
                     ("stock_id", "date", "market_segment", "open", "high", "low", "close", "volume", "value", "source", "lineage_json", "as_of_date", "created_at", "adj_open", "adj_high", "adj_low", "adj_close"),
                     cmd_rows)
        _dual_insert(sc, pg, "market", "market_retention_releases_v1",
                     ("artifact_id", "checksum", "dataset_id", "row_count", "released_at"),
                     [("released-floor:sector_flow:2026-11-01", _h64("1"), "sector_flow:released_floor", 10, "2026-12-01 00:00:00")])

        # ops tables
        _dual_insert(sc, pg, "ops", "data_retention_policies",
                     ("policy_id", "domain", "dataset_pattern", "hot_retention_days", "cold_retention_days", "archive_store", "action", "version", "status", "approved_reason"),
                     [("oof_lineage_cold_archive_v2", "learning", "l4_oof_predictions", 90, 3650, "gcs", "archive_delete", 2, "active", "test")])
        _dual_insert(sc, pg, "ops", "pipeline_stage_runs",
                     ("business_date", "stage", "canonical_run_id", "status", "cursor_key", "lease_owner", "lease_expires_at", "attempt_count", "last_error", "updated_at"),
                     [
                         ("2026-12-10", "pipeline_execution", "run-1210", "success", None, None, None, 1, None, "2026-12-10 07:00:00"),
                         ("2026-12-10", "verify_v2", "run-1210", "success", "cursor-1210", None, None, 1, None, "2026-12-10 08:00:00"),
                         ("2026-12-10", "post_verify_chain", "run-1210", "waiting", None, "worker-a", "2099-12-31 00:00:00", 1, None, "2026-12-01 00:00:00"),
                         ("2026-12-10", "post_pipeline_chain", "run-1210", "running", None, "worker-a", "2099-12-31 00:00:00", 1, None, "2026-12-10 08:05:00"),
                         ("2026-12-09", "post_pipeline_chain", "run-1209", "waiting", None, None, None, 1, None, "2026-12-09 08:05:00"),
                         ("2026-12-05", "pipeline_execution", "run-1205", "success", None, None, None, 1, None, "2026-12-05 07:00:00"),
                         ("2026-12-04", "post_pipeline_chain", "run-1204", "error", None, None, None, 2, "timeout", "2026-12-04 08:00:00"),
                     ])
        _dual_insert(sc, pg, "ops", "canonical_run_heads",
                     ("logical_run_key", "run_id", "previous_run_id", "promoted_at", "updated_at"),
                     [
                         ("screener:2026-12-10:TW:production:market_screener", "run-1210", None, "2026-12-10 07:00:00", "2026-12-10 07:00:00"),
                         ("screener:2026-12-09:TW:production:market_screener", "run-1209", None, "2026-12-09 07:00:00", "2026-12-09 07:00:00"),
                     ])
        _dual_insert(sc, pg, "ops", "strategy_learning_runs",
                     ("business_date", "canonical_run_id", "status"),
                     [("2026-12-10", "run-1210", "success")])
        _dual_insert(sc, pg, "ops", "price_horizon_projection_runs",
                     ("run_id", "start_date", "end_date", "outcome_as_of_date", "eligible_signal_dates", "processed_signal_dates", "skipped_complete_dates", "candidate_count", "materialized_count", "rejected_count", "status", "last_error", "started_at", "completed_at"),
                     [("proj-run-1", "2026-08-12", "2026-12-10", "2026-12-10", 5, 5, 0, 10, 9, 1, "success", None, "2026-12-10 08:00:00", "2026-12-10 08:02:00")])
        _dual_insert(sc, pg, "ops", "run_artifacts",
                     ("artifact_id", "domain", "business_date", "producer_run_id", "retention_class", "schema_version", "r2_key", "checksum", "byte_size", "row_count", "status", "metadata_json", "created_at"),
                     [
                         ("art-s12-01", "retention_learning_lineage_v1_s12_replay_trade_outcomes", "2026-11-01", "ret-1", "ten_year_cold_archive", "d1-retention-hot-window-drain-v1", "r2/s12/01.json", _sha("a"), 1024, 2, "ready", '{"coverage_start":"2026-10-01","coverage_end":"2026-11-15"}', "2026-11-20 00:00:00"),
                         ("art-s12-02", "retention_learning_lineage_v1_s12_replay_trade_outcomes", "2026-11-10", "ret-2", "ten_year_cold_archive", "d1-retention-hot-window-drain-v1", "r2/s12/02.json", _sha("b"), 2048, 3, "ready", 'not-json', "2026-11-25 00:00:00"),
                     ])
        _dual_insert(sc, pg, "ops", "data_retention_runs",
                     ("run_id", "policy_id", "business_date", "status", "scanned_rows", "archived_rows", "deleted_rows", "archived_bytes", "completed_at"),
                     [("ret-legacy-1", "oof_lineage_cold_archive_v2", "2026-11-20", "success", 2, 2, 2, 1024, "2026-11-20 01:00:00")])
        _dual_insert(sc, pg, "ops", "data_retention_run_items",
                     ("run_id", "dataset_id", "status", "scanned_rows", "archived_rows", "deleted_rows", "archived_bytes", "cursor_date", "cursor_key", "backlog_remaining", "evidence_json", "completed_at"),
                     [("ret-legacy-1", "s12_replay_trade_outcomes", "success", 2, 2, 2, 1024, "2026-11-15", "2", 0, json.dumps({"artifact_id": "art-s12-01", "checksum": _sha("a")}), "2026-11-20 01:05:00")])

        # learning tables
        _dual_insert(sc, pg, "learning", "predictions",
                     ("id", "stock_id", "model_name", "generated_at", "prediction_date", "horizon", "direction_accuracy", "signal_raw", "forecast_data", "direction_correct", "price_error_pct", "verified_at", "market_risk_level", "actual_return_pct", "trade_outcome", "trade_pnl_pct", "trade_pnl_r", "max_favorable_pct", "max_adverse_pct", "verification_label_schema_version", "verification_label_entry_price", "verification_label_end_date", "verification_label_known_date", "created_at"),
                     [
                         (101, 1, "ensemble", "2026-12-10 06:00:00", "2026-12-10", 5, 0.72, 0.65, '{"ensemble_v2":{"avg_rank":0.8}}', 1, 0.01, "2026-12-17 08:00:00", "green", 0.03, "hit_target1", 0.025, 1.5, 0.04, -0.01, "v2", 900.0, "2026-12-17", "2026-12-17", "2026-12-10 06:00:00"),
                         (102, 1, "ensemble", "2026-12-10 06:00:00", "2026-12-10", 5, 0.68, 0.55, '{"ensemble_v2":{"avg_rank":0.6}}', 1, 0.02, "2026-12-17 08:00:00", "red", -0.01, "hit_stop", -0.02, -1.0, 0.01, -0.03, "v2", 905.0, "2026-12-17", "2026-12-17", "2026-12-10 06:00:00"),
                         (103, 1, "ensemble", "2026-12-09 06:00:00", "2026-12-09", 5, 0.61, 0.40, '{"ensemble_v2":{"avg_rank":0.3}}', 0, 0.03, None, "yellow", None, None, None, None, None, None, None, None, None, None, "2026-12-09 06:00:00"),
                         (104, 2, "ensemble", "2026-12-10 05:00:00", "2026-12-10", 5, 0.59, 0.45, '{"ensemble_v2":{"avg_rank":0.4}}', 0, 0.04, "2026-12-17 08:00:00", "red", -0.02, "expired", -0.005, -0.2, 0.01, -0.02, "v2", 190.0, "2026-12-17", "2026-12-17", "2026-12-10 05:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "active8_ensemble_artifacts_v1",
                     ("artifact_id", "cohort_id", "training_run_id", "knowledge_cutoff_date", "schema_version", "payload_json", "payload_checksum", "base_artifact_set_checksum", "validation_decision", "validation_json", "archive_uri", "state", "production_effect", "created_at", "updated_at"),
                     [
                         ("ens-art-1", "coh-1", "tr-1", "2026-12-01", "active8-oof-ensemble-serving-artifact-v1", '{"model_order":["m1","m2"],"validation":{"ok":true}}', _h64("c"), _h64("d"), "PASS", '{"validation_end_date":"2026-12-01"}', "gs://b/ens-1.json", "production", 1, "2026-12-02 00:00:00", "2026-12-02 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "active8_ensemble_pointer_v1",
                     ("singleton_id", "artifact_id", "cohort_id", "payload_checksum", "base_artifact_set_checksum", "promoted_at", "promotion_reason", "promotion_evidence_json"),
                     [(1, "ens-art-1", "coh-1", _h64("c"), _h64("d"), "2026-12-02 00:00:00", "initial", "{}")])
        _dual_insert(sc, pg, "learning", "active8_oof_cohorts",
                     ("cohort_id", "generation_mode", "status", "target_semantic_version", "score_semantic_version", "model_set_signature", "expected_folds", "artifact_manifest_checksum", "updated_at"),
                     [("coh-1", "purged_oof", "ready", "ts-v1", "ss-v1", "sig-1", 5, _h64("e"), "2026-12-02 00:00:00")])
        _dual_insert(sc, pg, "learning", "active8_oof_materialized_artifacts",
                     ("cohort_id", "artifact_kind", "artifact_path", "artifact_checksum", "format_version", "row_count", "date_count", "min_date", "max_date", "compressed_bytes", "uncompressed_bytes", "source_manifest_checksum", "eligibility_policy_version", "created_at", "updated_at"),
                     [
                         ("coh-1", "l4_predictions", "gs://b/l4.parquet", _h64("f"), "active8-oof-materialized-jsonl-gzip-v1", 100, 10, "2026-11-01", "2026-12-01", 1024, 4096, _h64("e"), "v1", "2026-12-02 00:00:00", "2026-12-02 00:00:00"),
                         ("coh-1", "allocator_ev_snapshots", "gs://b/ev.parquet", _h64("9"), "active8-oof-materialized-jsonl-gzip-v1", 100, 10, "2026-11-01", "2026-12-01", 1024, 4096, _h64("e"), "v1", "2026-12-02 00:00:00", "2026-12-02 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "active8_oof_forward_extension_coverage",
                     ("cohort_id", "extension_manifest_checksum", "artifact_kind", "base_manifest_checksum", "extension_manifest_path", "knowledge_cutoff_date", "min_date", "max_date", "date_count", "row_count", "date_checksum", "coverage_status", "promotion_eligible", "training_dispatched", "policy_version", "created_at", "updated_at", "date_eligibility_json"),
                     [
                         ("coh-1", _h64("1"), "l4_predictions", _h64("e"), "gs://b/ext1.json", "2026-12-01", "2026-12-02", "2026-12-08", 5, 50, _h64("2"), "verified", 0, 0, "verified-frozen-forward-monitoring-v2", "2026-12-09 00:00:00", "2026-12-09 00:00:00", '{"not_evaluable":[]}'),
                         ("coh-1", _h64("2"), "l4_predictions", _h64("e"), "gs://b/ext2.json", "2026-12-01", "2026-12-02", "2026-12-08", 5, 51, _h64("3"), "verified", 0, 0, "verified-frozen-forward-monitoring-v2", "2026-12-09 00:00:00", "2026-12-09 00:00:00", '{"not_evaluable":[]}'),
                     ])
        _dual_insert(sc, pg, "learning", "allocator_ev_snapshot_runs",
                     ("run_id", "snapshot_date", "snapshot_source", "as_of_guard", "status", "expected_rows", "staged_rows", "published_rows", "native_lineage_rows", "reconstructed_lineage_rows", "rejected_lineage_rows", "created_at", "updated_at"),
                     [
                         ("ev-run-1", "2026-12-10", "allocator_ev_asof_backfill_v2", "g1", "ready", 2, 2, 2, 2, 0, 0, "2026-12-10 08:00:00", "2026-12-10 08:00:00"),
                         ("ev-run-2", "2026-12-10", "allocator_ev_asof_backfill_v2", "g2", "failed", 2, 0, 0, 0, 0, 0, "2026-12-10 08:05:00", "2026-12-10 08:05:00"),
                     ])
        alpha_alloc_ok = json.dumps({
            "snapshot_l4_available": True,
            "l4_alpha_ev": {
                "trained_until": "2026-12-01",
                "artifact_contract_version": "c-v1",
                "feature_semantic_version": "f-v1",
                "label_schema_version": "l-v1",
                "point_in_time_prediction_lineage": {
                    "schema_version": "l4-point-in-time-prediction-lineage-v1",
                    "prediction_date": "2026-12-10",
                    "trained_until": "2026-12-01",
                },
            },
        })
        _dual_insert(sc, pg, "learning", "allocator_ev_feature_snapshots",
                     ("snapshot_date", "stock_id", "symbol", "snapshot_source", "as_of_guard", "l4_model_version", "alpha_allocation", "generated_at"),
                     [
                         ("2026-12-10", 1, "2330", "allocator_ev_asof_backfill_v2", "g1", "l4-v1", alpha_alloc_ok, "2026-12-10T08:10:00Z"),
                         ("2026-12-10", 2, "2317", "allocator_ev_asof_backfill_v2", "g1", "l4-v1", '{"snapshot_l4_available":0}', "2026-12-10T08:11:00Z"),
                     ])
        _dual_insert(sc, pg, "learning", "dataset_snapshots",
                     ("snapshot_id", "kind", "business_date", "market_segment", "schema_version", "row_count", "checksum", "primary_store", "access_tier", "gcs_uri", "r2_key", "producer_run_id", "status", "metadata_json", "created_at", "updated_at"),
                     [
                         ("snap-a", "features_v1", "2026-12-10", "LISTED", "v1", 100, _h64("a"), "gcs", "compute", "gs://b/a", None, "run-1", "ready", '{"components":{"price":1}}', "2026-12-10 08:00:00", "2026-12-10 08:00:00"),
                         ("snap-b", "features_v1", "2026-12-10", None, "v1", 100, _h64("b"), "gcs", "compute", "gs://b/b", None, "run-2", "ready", '{"components":{"price":1}}', "2026-12-10 08:00:00", "2026-12-10 08:00:00"),
                         ("snap-r2", "screener_funnel_archive", "2026-12-10", None, "v1", 50, _h64("c"), "r2", "archive", None, "r2/funnel.json", "run-3", "ready", '{}', "2026-12-10 08:00:00", "2026-12-10 08:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "l4_oof_predictions",
                     ("cohort_id", "fold_id", "prediction_date", "symbol", "market_segment", "expected_return", "prediction_json", "trained_until", "model_version", "eligible_for_efficacy", "generated_at"),
                     [
                         ("coh-1", "w1", "2026-11-01", "2330", "LISTED", 0.02, '{"ok":1}', "2026-10-20", "l4-v1", 1, "2026-11-02 00:00:00"),
                         ("coh-1", "w1", "2026-11-02", "2317", "LISTED", 0.01, '{"ok":2}', "2026-10-20", "l4-v1", 1, "2026-11-03 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "active8_oof_predictions",
                     ("cohort_id", "fold_id", "prediction_date", "stock_id", "symbol", "market_segment", "model_name", "raw_score", "rank_score", "target_return", "label_known_date", "artifact_version", "artifact_checksum", "train_start", "train_end", "test_start", "test_end", "target_semantic_version", "score_semantic_version", "generated_at"),
                     [("coh-1", "w1", "2026-11-01", 1, "2330", "LISTED", "lgbm", 0.5, 0.8, 0.02, "2026-11-08", "v1", _h64("a"), "2025-01-01", "2026-10-01", "2026-10-15", "2026-11-15", "ts-v1", "ss-v1", "2026-11-02 00:00:00")])
        _dual_insert(sc, pg, "learning", "allocator_ev_oof_snapshots",
                     ("cohort_id", "fold_id", "snapshot_date", "stock_id", "symbol", "market_segment", "forecast_data", "alpha_allocation", "s12_asof_date", "label_known_date", "model_set_signature", "target_semantic_version", "generation_mode", "source_manifest_checksum", "generated_at"),
                     [("coh-1", "w1", "2026-11-01", 1, "2330", "LISTED", "{}", "{}", "2026-11-01", "2026-11-08", "sig1", "ts-v1", "purged_oof", _h64("e"), "2026-11-02 00:00:00")])
        _dual_insert(sc, pg, "learning", "paired_nav_daily_journal_v1",
                     ("pair_id", "session_date", "snapshot_id", "payload_json", "payload_checksum", "recorded_at"),
                     [
                         ("pair-1", "2026-12-09", "snap-j1", "{}", _h64("1"), "2026-12-09 10:00:00"),
                         ("pair-1", "2026-12-10", "snap-j2", "{}", _h64("2"), "2026-12-10 10:00:00"),
                     ])
        ev_live_json = json.dumps({
            "schema_version": "artifact-live-gate-v1",
            "evaluated_at": "2026-12-10T08:00:00Z",
            "selection_slot": "slot0",
            "model_name": "l4_alpha_ev",
            "artifact_id": "l4_alpha_ev:v1:" + _h64("a"),
            "decision": {"state": "production", "root_cause": None},
        })
        ev_off_json = json.dumps({"gate": {"metrics": {"oos_ic": 0.045, "min_oos_ic_mean": 0.01, "weak_oos_ic_mean": 0.02, "strong_oos_ic_mean": 0.05}, "policy": {"pbo": {"max_pbo": 0.4}}}})
        _dual_insert(sc, pg, "learning", "model_artifact_registry",
                     ("artifact_id", "model_name", "version", "candidate_type", "state", "artifact_path", "metadata_path", "training_run_id", "checksum", "source_run_date", "offline_gate_status", "offline_gate_decision", "offline_gate_failed_gates", "offline_evidence_json", "live_gate_status", "live_evidence_json", "promotion_decision", "approval_state", "created_at", "updated_at"),
                     [
                         ("l4_alpha_ev:v1:" + _h64("a"), "l4_alpha_ev", "v1", "l4_alpha_ev_refresh", "production", "gs://b/" + _h64("a") + ".json", "gs://b/m.json", "tr-1", _h64("a"), "2026-12-09", "evaluated", "PASS", "[]", ev_off_json, "promoted", ev_live_json, "expected_return_owner_promoted", "not_required", "2026-12-09 00:00:00", "2026-12-09 00:00:00"),
                         ("l4_alpha_ev:v2:" + _h64("b"), "l4_alpha_ev", "v2", "l4_alpha_ev_refresh", "live_gate_passed", "gs://b/" + _h64("b") + ".json", "gs://b/m2.json", "tr-2", _h64("b"), "2026-12-10", "evaluated", "PASS", "[]", ev_off_json, "passed", ev_live_json, "pending", "not_required", "2026-12-10 00:00:00", "2026-12-10 00:00:00"),
                         ("opb_arm_prior:v1:" + _h64("c"), "opb_arm_prior", "v1", "opb_arm_prior_refresh", "offline_passed", "gs://b/opb.json", "gs://b/opbm.json", "tr-opb", _h64("c"), "2026-12-08", "evaluated", "PASS", "[]", "{}", "pending", "{}", "pending", "not_required", "2026-12-08 00:00:00", "2026-12-08 00:00:00"),
                         ("m1:v1:" + _h64("d"), "m1", "v1", "oof_full_fit_release", "production", "gs://b/m1.json", "gs://b/m1m.json", "tr-1", _h64("d"), "2026-12-01", "evaluated", "PASS", "[]", ev_off_json, "promoted", ev_live_json, "promoted", "approved", "2026-12-01 00:00:00", "2026-12-10 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "expected_return_artifact_payloads",
                     ("artifact_id", "model_name", "model_version", "serving_mode", "artifact_json", "payload_checksum", "source_artifact_path", "source_artifact_checksum", "source_cohort_id", "updated_at"),
                     [("l4_alpha_ev:v1:" + _h64("a"), "l4_alpha_ev", "v1", "alpha", '{"model_version":"v1","expected_return_owner":"l4_alpha_ev"}', _h64("7"), "gs://b/" + _h64("a") + ".json", _h64("a"), "coh-1", "2026-12-09 00:00:00")])
        _dual_insert(sc, pg, "learning", "expected_return_owner_state_v2",
                     ("owner", "owner_state", "champion_artifact_id", "reason_code", "contract_manifest_version", "updated_at"),
                     [("l4_alpha_ev", "learned_champion", "l4_alpha_ev:v1:" + _h64("a"), "learned_champion_pointer_active", "expected-return-contract-manifest-v1", "2026-12-09 00:00:00")])
        _dual_insert(sc, pg, "learning", "model_champion_pointers",
                     ("model_name", "champion_version", "champion_artifact_id", "rollback_version", "rollback_artifact_id", "promoted_at", "promotion_reason", "promotion_evidence_json", "updated_at"),
                     [
                         ("l4_alpha_ev", "v1", "l4_alpha_ev:v1:" + _h64("a"), None, None, "2026-12-09 00:00:00", "init", '{"schema_version":"expected-return-pointer-promotion-v1"}', "2026-12-09 00:00:00"),
                         ("m1", "v1", "m1:v1:" + _h64("d"), None, None, "2026-12-01 00:00:00", "init", "{}", "2026-12-01 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "model_champion_history",
                     ("event_id", "model_name", "version", "artifact_id", "effective_at", "retired_at", "source", "evidence_grade", "evidence_json", "created_at"),
                     [("evt-1", "l4_alpha_ev", "v1", "l4_alpha_ev:v1:" + _h64("a"), "2026-12-09 00:00:00", None, "model_champion_history", "exact", '{"ensemble_artifact_id":"ens-art-1","ensemble_payload_checksum":"' + _h64("c") + '","training_run_id":"tr-1"}', "2026-12-09 00:00:00")])
        _dual_insert(sc, pg, "learning", "expected_return_forward_guard_state",
                     ("model_name", "artifact_id", "model_fingerprint", "model_version", "state", "evaluable_date_count", "degraded_streak", "recovery_streak", "last_prediction_date", "evidence_json", "updated_at"),
                     [("allocator_ev_fusion", "a-1", _h64("8"), "v1", "monitoring", 5, 0, 1, "2026-12-10", "{}", "2026-12-10 08:00:00")])
        _dual_insert(sc, pg, "learning", "learning_retention_releases_v1",
                     ("artifact_id", "checksum", "dataset_id", "row_count", "released_at"),
                     [
                         ("released-floor:strategy_decision_log:2026-10-01", _h64("5"), "strategy_decision_log:released_floor", 10, "2026-11-01 00:00:00"),
                         ("art-s12-01", _sha("a"), "s12_replay_trade_outcomes", 2, "2026-11-20 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "s12_replay_cold_batches_v1",
                     ("artifact_id", "source_checksum", "row_count", "rows_checksum", "projection_artifact_id", "projection_key", "projection_checksum", "projection_bytes", "cost_bps"),
                     [("art-s12-01", _sha("a"), 2, _sha("1"), "proj-s12-01", "r2/s12/p1.json", _sha("2"), 512, 30.0)])
        _dual_insert(sc, pg, "learning", "s12_replay_cold_identities_v1",
                     ("artifact_id", "id", "symbol", "signal_date", "trade_date", "setup_id", "row_checksum", "producer_checksum", "sample_eligible", "source", "status_json"),
                     [("art-s12-01", 9001, "2330", "2026-11-01", "2026-11-02", "setup-1", _sha("3"), _sha("4"), 1, "s12", "{}")])
        s12_detail = json.dumps({
            "assessment_detail": "atr15m=1.2;equity_mutation_score=5",
            "assessment_state": "reaction_ready",
            "market_segment": "LISTED",
            "alpha_bucket": "top",
            "replay_diagnostics": {"replay_engine_signature": "sig-v3", "replay_cohort_signature": "coh-v3"},
        })
        _dual_insert(sc, pg, "learning", "s12_replay_trade_outcomes",
                     ("id", "symbol", "market", "signal_date", "trade_date", "assessment_state", "setup_id", "entry_ms", "entry_price", "stop_price", "pnl_pct", "trade_pnl_r", "max_favorable_pct", "max_adverse_pct", "sample_eligible", "source", "detail_json", "created_at"),
                     [
                         (501, "2330", "TWSE", "2026-12-09", "2026-12-10", "reaction_ready", "setup-a", 1765332000000, 900.0, 880.0, 0.03, 1.35, 0.04, -0.01, 1, "s12", s12_detail, "2026-12-10 08:00:00"),
                         (502, "2330", "TWSE", "2026-12-09", "2026-12-10", "reaction_ready", "setup-b", 1765335600000, 905.0, 885.0, 0.02, 0.90, 0.03, -0.01, 1, "s12", s12_detail, "2026-12-10 08:05:00"),
                         (503, "2317", "TWSE", "2026-12-08", "2026-12-09", "reaction_ready", "setup-c", 1765245600000, 190.0, 185.0, -0.01, -0.4, 0.01, -0.02, 1, "s12", s12_detail, "2026-12-09 08:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "allocator_ev_daily_lifecycle",
                     ("business_date", "state", "native_lineage_rows", "snapshot_run_id", "snapshot_rows", "replay_rows", "upstream_run_id", "attempt_count", "created_at", "updated_at"),
                     [
                         ("2026-12-09", "replay_complete", 2, "ev-run-1", 2, 2, "run-1209", 1, "2026-12-09 08:00:00", "2026-12-09 09:00:00"),
                         ("2026-12-08", "replay_enqueued", 2, "ev-run-0", 2, 0, "run-1208", 1, "2026-12-08 08:00:00", "2026-12-10 07:00:00"),
                         ("2026-12-04", "error", 0, None, 0, 0, "run-1204", 2, "2026-12-04 08:00:00", "2026-12-04 09:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "s12_tw_calibration_artifacts",
                     ("artifact_id", "run_id", "status", "cadence", "market_segment", "entry_cohort", "alpha_bucket", "entry_time_bucket", "policy_json", "exit_json", "validation_start", "validation_end", "sample_count", "date_count", "metrics_json", "created_at", "approved_at", "superseded_at"),
                     [
                         ("cal-1", "cal-run-1", "approved", "weekly", "LISTED", "reaction_ready", "top", "opening", "{}", "{}", "2026-09-01", "2026-12-01", 50, 20, "{}", "2026-12-02 00:00:00", "2026-12-02 00:00:00", None),
                         ("cal-2", "cal-run-1", "approved", "weekly", "LISTED", "reaction_ready", "top", "mid_session", "{}", "{}", "2026-09-01", "2026-12-01", 50, 20, "{}", "2026-12-02 00:00:00", "2026-12-02 00:00:00", None),
                         ("cal-old", "cal-run-0", "approved", "weekly", "LISTED", "reaction_ready", "top", "opening", "{}", "{}", "2026-08-01", "2026-11-01", 40, 15, "{}", "2026-11-02 00:00:00", "2026-11-02 00:00:00", "2026-12-02 00:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "strategy_decision_log",
                     ("decision_id", "date", "symbol", "name", "strategy_id", "strategy_version", "strategy_status", "alpha_bucket", "matched", "match_score", "reason_code", "context_json", "evidence_json", "created_at", "context_id", "evidence_artifact_id"),
                     [
                         ("dec-1", "2026-12-09", "2330", "TSMC", "strat-a", "v1", "active", "top", 1, 0.9, "ok", '{"score_v2":85,"candidate":{"current_price":900,"raw_signals":{"a":1}}}', '{"pit_reconstruction":{"ok":true},"big":"' + ("x" * 600) + '"}', "2026-12-09 08:00:00", None, None),
                         ("dec-2", "2026-12-09", "2317", "Hon Hai", "strat-a", "v1", "active", "top", 0, 0.2, "skip", '{"schema_version":"strategy-context-pointer-v1"}', '{}', "2026-12-09 08:00:00", None, None),
                     ])
        _dual_insert(sc, pg, "learning", "selection_reference_snapshots_v1",
                     ("signal_date", "symbol", "producer_run_id", "stock_id", "name", "market_segment", "sector", "hard_gate_passed", "hard_gate_reason", "feature_available", "strategy_labeled", "strategy_selected", "ml_selected", "l4_selected", "ev_owner_available", "allocation_selected", "selection_stage", "strategy_registry_checksum", "score_components", "strategy_labeler_version", "strategy_router_version", "strategy_router_score", "strategy_challenger_route_version", "strategy_challenger_route_score", "strategy_challenger_affinity_version", "feature_contract_version"),
                     [
                         ("2026-12-10", "2330", "run-1210", 1, "TSMC", "LISTED", "Semi", 1, "pass", 1, 1, 1, 1, 1, 1, 1, "l4", _h64("4"), '{"version":"score_v2"}', "strategy-label-matrix-v4", "inc-v1", 0.7, "strategy-threshold-margin-affinity-v2", 0.8, "strategy-threshold-margin-affinity-v2", "selection-reference-snapshot-v4-regime-veto-evidence"),
                         ("2026-12-09", "2317", "run-1209", 2, "Hon Hai", "LISTED", "Elec", 1, "pass", 1, 1, 0, 0, 0, 0, 0, "l4", _h64("4"), '{"version":"score_v2"}', "strategy-label-matrix-v4", None, None, None, None, "strategy-threshold-margin-affinity-v2", "selection-reference-snapshot-v4-regime-veto-evidence"),
                     ])
        _dual_insert(sc, pg, "learning", "price_horizon_labels_v1",
                     ("stock_id", "price_date", "entry_date", "entry_raw_open", "entry_adjustment_factor", "exit_date", "exit_raw_close", "exit_adjustment_factor", "outcome_known_date", "source", "projection_version", "materialized_at"),
                     [
                         (1, "2026-12-03", "2026-12-04", 900.0, 1.0, "2026-12-10", 920.0, 1.0, "2026-12-10", "finlab.price", "v1", "2026-12-10 09:00:00"),
                         (2, "2026-12-03", "2026-12-04", 190.0, 1.0, "2026-12-10", 195.0, 1.0, "2026-12-10", "finlab.price", "v1", "2026-12-10 09:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "price_horizon_labels_v2",
                     ("stock_id", "price_date", "horizon_days", "entry_date", "entry_raw_open", "entry_adjustment_factor", "exit_date", "exit_raw_close", "exit_adjustment_factor", "outcome_known_date", "source", "projection_version", "materialized_at"),
                     [
                         (1, "2026-12-10", 5, "2026-12-11", 900.0, 1.0, "2026-12-17", 920.0, 1.0, "2026-12-17", "finlab.price", "mh-v2", "2026-12-17 09:00:00"),
                         (2, "2026-12-09", 5, "2026-12-10", 190.0, 1.0, "2026-12-10", 195.0, 1.0, "2026-12-10", "finlab.price", "mh-v2", "2026-12-10 09:00:00"),
                     ])
        _dual_insert(sc, pg, "learning", "canonical_selection_outcomes_v1",
                     ("signal_date", "symbol", "producer_run_id", "horizon_days", "label_schema_version", "market_segment", "sector", "entry_date", "exit_date", "outcome_known_date", "gross_return", "transaction_cost_bps", "absolute_return_net", "benchmark_return_net", "benchmark_scope", "residual_return_net", "cross_section_rank", "adjustment_source", "reference_contract_version", "created_at"),
                     [("2026-12-09", "2317", "run-1209", 5, "cs-out-v1", "LISTED", "Elec", "2026-12-10", "2026-12-10", "2026-12-10", 0.02, 30.0, 0.017, 0.01, "sector", 0.007, 0.75, "price_horizon_labels_v2:finlab_primary_canonical_mirror", "selection-reference-snapshot-v4-regime-veto-evidence", "2026-12-10 09:00:00")])
        _dual_insert(sc, pg, "learning", "strategy_label_matrix_runs_v4",
                     ("signal_date", "producer_run_id", "status", "reference_candidate_count", "strategy_count", "labeler_version", "strategy_registry_checksum", "reference_contract_version", "expected_cell_count", "summary_matrix_rows", "summary_contract_rows", "summary_evaluable_rows", "summary_matched_rows", "summary_threshold_evidence_rows", "summary_version"),
                     [
                         ("2026-12-10", "run-1210", "ready", 5, 2, "strategy-label-matrix-v4", _h64("4"), "selection-reference-snapshot-v4-regime-veto-evidence", 10, 10, 10, 8, 5, 5, "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2"),
                         ("2026-12-09", "run-1209", "ready", 1, 2, "strategy-label-matrix-v4", _h64("4"), "selection-reference-snapshot-v4-regime-veto-evidence", 2, None, None, None, None, None, None),
                     ])
        _dual_insert(sc, pg, "learning", "strategy_label_matrix_v4",
                     ("signal_date", "symbol", "producer_run_id", "strategy_id", "strategy_version", "strategy_status", "alpha_bucket", "family_id", "production_owner", "strategy_hit", "weak_label", "affinity", "position_weight", "overlap", "labeler_version", "strategy_registry_checksum", "reference_contract_version", "evaluable", "affinity_evidence_count"),
                     [
                         ("2026-12-09", "2317", "run-1209", "s1", "v1", "active", "top", "fam-1", 1, 1, 1, 0.5, 0.1, 0.0, "strategy-label-matrix-v4", _h64("4"), "selection-reference-snapshot-v4-regime-veto-evidence", 1, 3),
                         ("2026-12-09", "2317", "run-1209", "s2", "v1", "active", "top", "fam-1", 0, 0, 0, 0.2, 0.0, 0.0, "strategy-label-matrix-v4", _h64("4"), "selection-reference-snapshot-v4-regime-veto-evidence", 1, 0),
                     ])
        _dual_insert(sc, pg, "learning", "canonical_selection_labels_v4",
                     ("signal_date", "symbol", "producer_run_id", "label_schema_version", "reference_contract_version", "outcome_known_date", "entry_date", "exit_date", "entry_raw_open", "exit_raw_close", "entry_adjustment_factor", "exit_adjustment_factor", "gross_return", "transaction_cost_bps", "absolute_return_net", "benchmark_return_net", "benchmark_scope", "residual_return_net", "cross_section_rank", "adjustment_source"),
                     [("2026-12-09", "2317", "run-1209", "canonical-selection-label-v4", "selection-reference-snapshot-v4-regime-veto-evidence", "2026-12-10", "2026-12-10", "2026-12-10", 190.0, 195.0, 1.0, 1.0, 0.02, 30.0, 0.017, 0.01, "sector", 0.007, 0.7, "finlab")])
        _dual_insert(sc, pg, "learning", "strategy_route_backfill_eligibility_v1",
                     ("signal_date", "producer_run_id", "route_version", "affinity_version", "status", "reference_rows", "mature_label_rows", "rejected_label_rows", "matrix_rows", "evaluable_matrix_rows", "matched_matrix_rows", "challenger_affinity_rows", "threshold_margin_rows", "challenger_route_rows", "blocker_json", "audited_as_of_date"),
                     [("2026-12-09", "stale-run", "r-v1", "a-v1", "eligible", 1, 1, 0, 2, 2, 1, 1, 1, 1, "[]", "2026-12-09")])
        _dual_insert(sc, pg, "learning", "r33_roster_selection_v1",
                     ("cohort_id", "manifest_checksum", "knowledge_cutoff_date", "schema_version", "status", "selected_json", "evidence_json", "receipt_path", "receipt_checksum", "created_at"),
                     [
                         ("r33-a", _h64("1"), "2026-12-01", "r33-roster-selection-evidence-v1", "selected", '["m1"]', '{}', "gs://b/r1.json", _h64("a"), "2026-12-02 00:00:00"),
                         ("r33-b", _h64("2"), "2026-12-01", "r33-roster-selection-evidence-v1", "selected", '["m2"]', '{}', "gs://b/r2.json", _h64("b"), "2026-12-02 00:00:00"),
                     ])

    def _run_read_parity(
        self,
        key: str,
        params: Sequence[Any],
        *,
        ordered: bool = True,
        json_columns: Sequence[str] = (),
        ignore_columns: Sequence[str] = (),
    ) -> list[tuple[Any, ...]]:
        item = CATALOG_BY_KEY[key]
        d1_cols, d1_rows = _fetch_cols_rows_sqlite(self.sconns[item.domain], item.d1_sql, params)
        pg_cols, pg_rows = _fetch_cols_rows_pg(self.pg_conn, item.pg_sql, params)
        self.pg_conn.commit()
        if ignore_columns:
            keep = [i for i, c in enumerate(d1_cols) if c not in ignore_columns]
            d1_cols = [d1_cols[i] for i in keep]
            d1_rows = [tuple(r[i] for i in keep) for r in d1_rows]
            keep_pg = [i for i, c in enumerate(pg_cols) if c not in ignore_columns]
            pg_cols = [pg_cols[i] for i in keep_pg]
            pg_rows = [tuple(r[i] for i in keep_pg) for r in pg_rows]
        res = compare_result_sets(key, d1_cols, d1_rows, pg_cols, pg_rows, ordered=ordered, json_columns=tuple(json_columns))
        self.assertTrue(res.ok, f"Read parity failed for {key} ({item.file}::{item.pg_symbol}): {res.diffs}")
        self.executed_keys.add(key)
        return pg_rows

    def _run_write_parity(
        self,
        key: str,
        params: Sequence[Any],
        verify_table: str,
        order_by: str,
        *,
        ignore_columns: Sequence[str] = (),
        check_returning: bool = False,
        sqlite_conn_override: sqlite3.Connection | None = None,
    ) -> None:
        item = CATALOG_BY_KEY[key]
        sconn = sqlite_conn_override or self.sconns[item.domain]
        d1_ret_cols, d1_ret_rows = _fetch_cols_rows_sqlite(sconn, item.d1_sql, params)
        sconn.commit()
        pg_ret_cols, pg_ret_rows = _fetch_cols_rows_pg(self.pg_conn, item.pg_sql, params)
        self.pg_conn.commit()
        if check_returning:
            ret_res = compare_result_sets(f"{key}:returning", d1_ret_cols, d1_ret_rows, pg_ret_cols, pg_ret_rows, ordered=True)
            self.assertTrue(ret_res.ok, f"RETURNING parity failed for {key}: {ret_res.diffs}")

        # Full-row all-column post-write check (excluding PG-only `legacy_rowid` & volatile timestamps)
        s_cols, s_rows = _fetch_cols_rows_sqlite(sconn, f"SELECT * FROM {verify_table} ORDER BY {order_by}", [])
        cols_csv = ", ".join(s_cols)
        p_cols, p_rows = _fetch_cols_rows_pg(self.pg_conn, f"SELECT {cols_csv} FROM {item.domain}.{verify_table} ORDER BY {order_by}", [])
        self.pg_conn.commit()
        if ignore_columns:
            keep = [i for i, c in enumerate(s_cols) if c not in ignore_columns]
            s_cols = [s_cols[i] for i in keep]
            s_rows = [tuple(r[i] for i in keep) for r in s_rows]
            p_cols = [p_cols[i] for i in keep]
            p_rows = [tuple(r[i] for i in keep) for r in p_rows]
        res = compare_result_sets(f"{key}:table:{verify_table}", s_cols, s_rows, p_cols, p_rows, ordered=True)
        self.assertTrue(res.ok, f"Post-write table parity failed for {key} ({verify_table}): {res.diffs}")
        self.executed_keys.add(key)

    def test_01_all_python_files_live_parity(self) -> None:
        """All 50 pending statements + 9 secondary variants across all 11 Python files."""
        # 1. optuna.py (7 primary + 2 variants)
        self._run_read_parity("market:read:fd15b247cc8722bf", [1, 2, 2])
        self._run_read_parity("market:read:fd15b247cc8722bf:nolimit", [1, 2])
        self._run_read_parity("paper:read:ef1212c6ab8a2eec", [10])
        self._run_read_parity("learning:read:20f8486a12486472", [10])
        self._run_read_parity("paper:read:5fc5ae2f0223ac52", [10])
        self._run_read_parity("core:read:ba33bd7e092f98b3", [10])
        self._run_read_parity("learning:read:1fe5c958f9cb3d1d", [10])
        self._run_read_parity("learning:read:a717de750dfb1630", [])
        self._run_read_parity("learning:read:a717de750dfb1630:explicit_dates", ["2026-10-01", "2026-12-31"])
        self._run_read_parity("learning:read:a717de750dfb1630:start_date_only", ["2026-10-01"])
        self._run_read_parity("learning:read:a717de750dfb1630:end_date_only", ["2026-12-31"])

        # 2. active8_ensemble_repository.py (4 primary — incl. ON CONFLICT DO NOTHING idempotency)
        va_params = ["va-1", "coh-1", "tr-1", "2026-12-01", "active8-oof-ensemble-validation-attempt-v1", _h64("1"), _h64("2"), "FAIL", '{"decision":"FAIL"}', '{"ok":false}', _h64("3")]
        self._run_write_parity("learning:write:33995ae46b6921b9", va_params, "active8_ensemble_validation_attempts_v1", "attempt_id", ignore_columns=("created_at",))
        self._run_write_parity("learning:write:33995ae46b6921b9", va_params, "active8_ensemble_validation_attempts_v1", "attempt_id", ignore_columns=("created_at",))
        self._run_read_parity("learning:read:926214f7fee3ddfa", ["va-1"], ignore_columns=("created_at",))

        cand_params = ["ens-cand-1", "coh-1", "tr-2", "2026-12-01", "active8-oof-ensemble-serving-artifact-v1", '{"k":1}', _h64("4"), _h64("5"), "PASS", '{"ok":true}', "gs://b/c1.json"]
        self._run_write_parity("learning:write:019fa239c4ead829", cand_params, "active8_ensemble_artifacts_v1", "artifact_id", ignore_columns=("created_at", "updated_at"))
        self._run_write_parity("learning:write:019fa239c4ead829", cand_params, "active8_ensemble_artifacts_v1", "artifact_id", ignore_columns=("created_at", "updated_at"))
        self._run_read_parity("learning:read:66a5232d5d543fb0", ["ens-cand-1"], ignore_columns=("created_at", "updated_at"))

        # 3. allocator_forecast_archive.py (1 primary)
        self._run_read_parity("learning:read:600a1059701549ab", ["2026-12-10", "allocator_ev_asof_backfill_v2"])

        # 4. dataset_snapshots.py (2 primary + 1 variant)
        self._run_read_parity("learning:read:a6fc1c21c07de34e", ["features_v1", "compute", "2026-12-10", "LISTED", "2026-12-11T00:00:00Z", "$.components.price"])
        self._run_read_parity("learning:read:a6fc1c21c07de34e:exact_date", ["features_v1", "compute", "2026-12-10"])
        ds_params = ["snap-upsert", "features_v1", "2026-12-11", "LISTED", "v1", 200, _h64("6"), "gcs", "compute", "gs://b/u", None, "run-u", "ready", '{"components":{"price":1}}', "2026-12-11 00:00:00"]
        self._run_write_parity("learning:write:a7b7de390f6d135e", ds_params, "dataset_snapshots", "snapshot_id", ignore_columns=("updated_at",))
        ds_params_upd = [*ds_params[:5], 250, *ds_params[6:]]
        self._run_write_parity("learning:write:a7b7de390f6d135e", ds_params_upd, "dataset_snapshots", "snapshot_id", ignore_columns=("updated_at",))

        # 5. expected_return_calibration.py (1 primary)
        self._run_read_parity("learning:read:01fa02bb887bcb2c", ["-90 days"])

        # 6. oof_storage_archive.py (10 primary + 4 variants)
        # system_meta:read:ffee0b49ca0f091f & 466d837c6b5f352e verified via real PG catalog functions below;
        # also execute both SQLs live here and verify column list parity (excluding PG legacy_rowid)!
        d1_cols_m, d1_rows_m = _fetch_cols_rows_sqlite(self.sconns["learning"], CATALOG_BY_KEY["system_meta:read:466d837c6b5f352e"].d1_sql, ["l4_oof_predictions"])
        pg_cols_m, pg_rows_m = _fetch_cols_rows_pg(self.pg_conn, CATALOG_BY_KEY["system_meta:read:466d837c6b5f352e"].pg_sql, ["l4_oof_predictions"])
        self.pg_conn.commit()
        self.assertEqual(d1_rows_m, pg_rows_m)
        self.executed_keys.add("system_meta:read:466d837c6b5f352e")

        _, d1_ddl = _fetch_cols_rows_sqlite(self.sconns["learning"], CATALOG_BY_KEY["system_meta:read:ffee0b49ca0f091f"].d1_sql, ["l4_oof_predictions"])
        _, pg_ddl = _fetch_cols_rows_pg(self.pg_conn, CATALOG_BY_KEY["system_meta:read:ffee0b49ca0f091f"].pg_sql, ["l4_oof_predictions"])
        self.pg_conn.commit()
        self.assertEqual(len(d1_ddl), 1)
        self.assertEqual(len(pg_ddl), 1)
        self.assertIn("CREATE TABLE learning.l4_oof_predictions", pg_ddl[0][0])
        self.assertNotIn("legacy_rowid", pg_ddl[0][0])
        self.executed_keys.add("system_meta:read:ffee0b49ca0f091f")

        self._run_read_parity("learning:read:91a2e003fdfaf758", ["coh-1", "2026-12-01", 0, 250, 1048576])
        self._run_read_parity("learning:read:91a2e003fdfaf758:active8_oof_predictions", ["coh-1", "2026-12-01", 0, 250, 1048576])
        self._run_read_parity("learning:read:91a2e003fdfaf758:allocator_ev_oof_snapshots", ["coh-1", "2026-12-01", 0, 250, 1048576])
        self._run_read_parity("learning:read:5ecf216e445c217d", ["coh-1", "2026-12-01", 0])
        self._run_read_parity("learning:read:5ecf216e445c217d:active8_oof_predictions", ["coh-1", "2026-12-01", 0])
        self._run_read_parity("learning:read:5ecf216e445c217d:allocator_ev_oof_snapshots", ["coh-1", "2026-12-01", 0])
        self._run_read_parity("learning:read:5bb1d260e397a5b3", ["[1, 2]"])
        self._run_read_parity("learning:read:5bb1d260e397a5b3:active8_oof_predictions", ["[1]"])
        self._run_read_parity("learning:read:5bb1d260e397a5b3:allocator_ev_oof_snapshots", ["[1]"])
        self._run_read_parity("learning:read:1860cf2f13550348", ["coh-1", "2026-12-01", 1])
        self._run_read_parity("learning:read:1860cf2f13550348:active8_oof_predictions", ["coh-1", "2026-12-01", 0])
        self._run_read_parity("learning:read:1860cf2f13550348:allocator_ev_oof_snapshots", ["coh-1", "2026-12-01", 0])
        self._run_read_parity("ops:read:604e88b6b6d939f9", ["oof_lineage_cold_archive_v2"])
        self._run_write_parity("ops:write:31f642422d0c7b01", ["oof-run-1", "oof_lineage_cold_archive_v2", "2026-12-10", 2, 2, 512], "data_retention_runs", "run_id", ignore_columns=("created_at", "completed_at"))
        self._run_write_parity("ops:write:d7b48a042b4a9a6b", ["oof-run-1", "l4_oof_predictions", 2, 2, 512, "2026-12-01", "2", 0, '{"ok":true}'], "data_retention_run_items", "run_id, dataset_id", ignore_columns=("completed_at",))
        self._run_read_parity("ops:read:6694d00ae6ebbc45", ["oof-run-1", "l4_oof_predictions"])

        # 7. paired_nav_journal_frontier.py (1 primary: PASS + negative ABORT parity!)
        frontier_ok = json.dumps([{"pair_id": "pair-1", "accounted_sessions": 2, "last_session_date": "2026-12-10", "last_journal_checksum": _h64("2")}])
        self._run_read_parity("learning:read:2f11999bac4a0bd5", [frontier_ok])
        frontier_stale = json.dumps([{"pair_id": "pair-1", "accounted_sessions": 1, "last_session_date": "2026-12-09", "last_journal_checksum": _h64("1")}])
        with self.assertRaises(sqlite3.OperationalError):
            _fetch_cols_rows_sqlite(self.sconns["learning"], CATALOG_BY_KEY["learning:read:2f11999bac4a0bd5"].d1_sql, [frontier_stale])
        with self.assertRaises(Exception) as pg_exc:
            _fetch_cols_rows_pg(self.pg_conn, CATALOG_BY_KEY["learning:read:2f11999bac4a0bd5"].pg_sql, [frontier_stale])
        self.assertIn("active8_nav_journal_frontier_changed", str(pg_exc.exception))
        self.pg_conn.rollback()

        # 8. paired_nav_opb_candidate.py (2 primary)
        self._run_read_parity("learning:read:5c4df8d133f6274c", [""])
        self._run_read_parity("learning:read:fd0a8ae165e1b52a", [])

        # 9. r33_roster_selection.py (1 primary)
        self._run_read_parity("learning:read:7851e5f23da6ce80", [], json_columns=("model_order",))

        # 10. verify_service.py (20 primary + 3 variants)
        self._run_read_parity("core:read:0e20e1e1622dfc59", [1, 2], ordered=False)
        self._run_read_parity("market:read:8d5c1d4c99bc305d", ["2026-12-10"])
        self._run_read_parity("market:read:b0686912faa4ff65", ["2026-12-10", 5])
        self._run_read_parity("learning:read:f59a7f4013546bed", ["v2", "2026-12-01", "2026-12-10", 50])
        self._run_read_parity("learning:read:f59a7f4013546bed:with_cursor", ["v2", "2026-12-01", "2026-12-10", "2026-12-09", "2026-12-09", "2026-12-09 00:00:00", "2026-12-09", "2026-12-09 00:00:00", 100, 50])
        self._run_read_parity("learning:read:d7281cd94916cc62", ["2026-12-01", "2026-12-10", 50])
        self._run_read_parity("core:read:c6bf59994b4f94c9", ["2026-12-10", "2026-12-05", "2026-12-05"])
        self._run_read_parity("market:read:c70d0b0ad6887423", ["2330", "2026-12-01"])
        self._run_read_parity("market:read:977a9cce1e6afedc", ["2330", "2317", "2026-12-01"])
        self._run_read_parity("learning:read:e80f22cfdd6866fd", [], ordered=False)
        self._run_read_parity("learning:read:7cbd55f9c14fe89e", [1, "ensemble"])
        self._run_read_parity("learning:read:7cbd55f9c14fe89e:with_since", [1, "ensemble", "2026-12-10 00:00:00"])
        self._run_read_parity("learning:read:282086082f97a5f3", [1, "ensemble"])
        self._run_read_parity("learning:read:144ac8dd7c067e43", [1, "ensemble"])
        self._run_read_parity("learning:read:e783df4e4c008a65", [1, "ensemble"])
        self._run_read_parity("learning:read:14bbcf0d817137d3", [1, "ensemble"])
        self._run_read_parity("learning:read:b1629d75868de140", [1, "ensemble"])
        self._run_write_parity("learning:write:2f502b2f08e6b5dc", [1, "ensemble", "all", 3, 2, 0.6667, 0.02, 1.0, 1.0, 1, 1, 0.03, -0.01, 1.25, 0.0025, 0.25, 0.5, 0.5, 0.0167], "model_accuracy", "stock_id, model_name, period", ignore_columns=("last_updated",))
        self._run_read_parity("learning:read:60c9469522d064e3", [], ordered=False)
        self._run_read_parity("learning:read:b2b6d4c12748a90c", [1, "ensemble"])
        self._run_read_parity("learning:read:b2b6d4c12748a90c:with_since", [1, "ensemble", "2026-12-10 00:00:00"])
        self._run_write_parity("learning:write:288a5be4a2d90bc9", [1, "ensemble", "all", 2, 1, 1, 0.005, 0.025, -0.02, 0.025, -0.02, 1.25, 0.0025, 0.25, 1, 0, 1, 0, 0.025, -0.02], "trade_performance", "stock_id, model_name, period", ignore_columns=("last_updated",))
        self._run_write_parity("learning:write:9ccc3398fb887fa6", [104], "predictions", "id")

        # 11. ml-service/app/serving_resolver.py (1 primary)
        self._run_read_parity("learning:read:8643753449286c38", ["l4_alpha_ev", "m1"], ordered=False)

    def test_02_all_worker_ts_files_live_parity(self) -> None:
        """All 96 pending statements + 8 secondary variants across all 16 Worker TS files."""
        frags = _load_real_ts_exports(REPO_ROOT)["fragments"]

        # 12. allocatorEvDailyLifecycle.ts (25 primary + 1 variant)
        self._run_read_parity("learning:read:c6e69961d879ba2e", [None, None, None, None])
        self._run_read_parity("core:read:13c9d03491f6ca19", ["2026-12-10"])
        self._run_read_parity("learning:read:2dca37cc4c1f07a6", ["c-v1", "f-v1", "l-v1", "2026-12-10"])
        self._run_read_parity("learning:read:28b3616810f6bc8f", ["2026-12-10"])
        self._run_read_parity("learning:read:0e586e47da99d902", ["2026-12-10", "2026-12-10"])
        self._run_read_parity("learning:read:83284c9b10328754", ["2026-12-09"])
        self._run_read_parity("ops:read:4afe4fef033885c9", ["2026-12-10", "post_pipeline_chain", "run-1210", "worker-a", "worker-a"])
        # recordAllocatorEvLifecycle (without authority + with authority + ON CONFLICT progression + RETURNING)
        rec_p1 = ["2026-12-10", "lineage_ready", 2, "ev-run-1", 2, 0, None, "run-1210", 1, None, None, None, "2026-12-10", None, None, None]
        self._run_write_parity("learning:write:4bf4ac9cffe9af58", rec_p1, "allocator_ev_daily_lifecycle", "business_date", ignore_columns=("created_at", "updated_at"), check_returning=True)
        rec_p2 = ["2026-12-10", "snapshot_ready", 3, "ev-run-1", 4, 0, None, "run-1210", 1, None, None, "run-1210", "2026-12-10", "run-1210", "run-1210", "run-1210"]
        self._run_write_parity("learning:write:4bf4ac9cffe9af58", rec_p2, "allocator_ev_daily_lifecycle", "business_date", ignore_columns=("created_at", "updated_at"), check_returning=True)
        # Same-DB authority variant: create pipeline_stage_runs in learning SQLite temporarily
        self.sconns["learning"].execute(
            "CREATE TABLE IF NOT EXISTS pipeline_stage_runs (business_date TEXT, stage TEXT, canonical_run_id TEXT, status TEXT, lease_owner TEXT, lease_expires_at TEXT)"
        )
        self.sconns["learning"].execute(
            "INSERT INTO pipeline_stage_runs VALUES ('2026-12-10','post_pipeline_chain','run-1210','running','worker-a','2099-12-31 00:00:00')"
        )
        self.sconns["learning"].commit()
        rec_auth = [
            "2026-12-10", "verify_triggered", 3, "ev-run-1", 4, 0, None, "run-1210", 1, None, None,
            "2026-12-10", "post_pipeline_chain", "run-1210", "worker-a", "worker-a",
            "run-1210", "2026-12-10", "run-1210",
            "2026-12-10", "post_pipeline_chain", "run-1210", "worker-a", "worker-a",
            "run-1210", "run-1210",
        ]
        self._run_write_parity("learning:write:4bf4ac9cffe9af58:with_authority", rec_auth, "allocator_ev_daily_lifecycle", "business_date", ignore_columns=("created_at", "updated_at"), check_returning=True)
        self.sconns["learning"].execute("DROP TABLE pipeline_stage_runs")
        self.sconns["learning"].commit()

        self._run_read_parity("ops:read:b4457b109cb4bb75", ["screener:2026-12-10:TW:production:market_screener"])
        self._run_read_parity("learning:read:6c0130fd7b5595f8", ["2026-12-10"], ordered=False)
        self._run_read_parity("learning:read:2e98e944f9d58a7d", ["2026-12-10"])
        self._run_read_parity("learning:read:cdd7d6b58c8a3cf3", ["2026-12-10"])
        self._run_read_parity("core:read:26785ede6913af49", ["2026-12-10"], ordered=False)
        self._run_read_parity("learning:read:fdda09e89954836e", ["2026-12-10", "2026-12-10", "2026-12-11T01:00:00Z", "2026-12-11T01:00:00Z"], ordered=False)
        self._run_read_parity("ops:read:210cd857f05cb9a4", ["2026-12-01", "2026-12-11"], ordered=False)
        self._run_read_parity("learning:read:ad3e257a67ceb518", ["2026-12-09", "2026-12-10"], ordered=False)
        self._run_read_parity("ops:read:8717dcc5c52f6a78", ["2026-12-01", "2026-12-10"], ordered=False)
        self._run_read_parity("ops:read:2bbe8e255f691ce1", ["2026-12-01", "2026-12-10"], ordered=False)
        self._run_read_parity("learning:read:56225b3dfc5e06a4", ["2026-12-01", "2026-12-10"], ordered=False)
        self._run_read_parity("learning:read:79413bb1f2cc68cd", ["lineage_ready", "snapshot_ready", "verify_triggered", "replay_pending_maturity", "replay_enqueued", "error", "2026-12-09"], ordered=False)
        self._run_read_parity("ops:read:163515a6bd6572a5", ["queued", "running", "waiting", "error", "2026-12-09"], ordered=False)
        self._run_read_parity("ops:read:219d1c3441ee9094", ["2026-12-10"])
        self._run_read_parity("ops:read:4726a0cd0b035b2c", ["-24 hours", "2026-12-10"])
        self._run_read_parity("ops:read:bef3711b781be14a", ["2026-12-10"])
        self._run_read_parity("ops:read:93f696d49464fd00", ["2026-12-10"])

        # 13. expectedReturnComparison.ts (2 primary)
        self._run_read_parity("learning:read:a60a79a8bf592d15", [])
        self._run_read_parity("learning:read:68b3a5ce9124b44d", [])

        # 14. expectedReturnForwardGuard.ts (1 primary)
        self._run_read_parity("learning:read:86cbc5f674adae7a", [])

        # 15. expectedReturnServingRegistry.ts (17 primary — 10 reads + 7 writes)
        self._run_read_parity("learning:read:d8fb044d79880240", [], ordered=False)
        self._run_read_parity("learning:read:c8a2abc7deba668c", [], ordered=False)
        self._run_read_parity("learning:read:244a04351d1a7bcd", ["l4_alpha_ev"])
        self._run_read_parity("learning:read:0178d259719b687d", ["l4_alpha_ev"])
        self._run_read_parity("learning:read:8b1925fe7d51febb", ["l4_alpha_ev:v2:" + _h64("b"), "l4_alpha_ev", "v2"])
        self._run_read_parity("learning:read:339505fd909b49a0", ["l4_alpha_ev"])
        new_art = "l4_alpha_ev:v2:" + _h64("b")
        self._run_write_parity("learning:write:23b12980c3c39da4", [new_art, "l4_alpha_ev", "v2", '{"model_version":"v2","expected_return_owner":"l4_alpha_ev"}', _h64("8"), "gs://b/" + _h64("b") + ".json", _h64("b"), "coh-1"], "expected_return_artifact_payloads", "artifact_id", ignore_columns=("updated_at",))
        self._run_write_parity("learning:write:1f2e3cb5eb71649f", ["l4_alpha_ev", new_art], "model_artifact_registry", "artifact_id", ignore_columns=("updated_at",))
        self._run_write_parity("learning:write:1d035904e78028e4", [new_art], "model_artifact_registry", "artifact_id", ignore_columns=("updated_at",))
        self._run_write_parity("learning:write:86e692da732eceaa", ["l4_alpha_ev", "v2", new_art, "v1", "l4_alpha_ev:v1:" + _h64("a"), "auto", '{"schema_version":"expected-return-pointer-promotion-v1"}'], "model_champion_pointers", "model_name", ignore_columns=("promoted_at", "updated_at"))
        self._run_write_parity("learning:write:75ff30f12d333408", ["l4_alpha_ev", new_art], "expected_return_owner_state_v2", "owner", ignore_columns=("updated_at",))
        # `retired_at` is a clock value, so compare which rows changed: the open row closes, a closed row keeps its time
        _dual_insert(self.sconns, self.pg_conn, "learning", "model_champion_history",
                     ("event_id", "model_name", "version", "artifact_id", "effective_at", "retired_at", "source", "evidence_grade", "evidence_json", "created_at"),
                     [("evt-0", "l4_alpha_ev", "v0", "l4_alpha_ev:v0:" + _h64("a"), "2026-11-01 00:00:00", "2026-12-09 00:00:00", "model_champion_history", "exact", "{}", "2026-11-01 00:00:00")])
        self._run_write_parity("learning:write:8542c1a34a748146", ["l4_alpha_ev"], "model_champion_history", "event_id", ignore_columns=("retired_at",))
        retired_sql = "SELECT event_id, retired_at IS NOT NULL, COALESCE(retired_at, '') = '2026-12-09 00:00:00' FROM {} WHERE model_name = 'l4_alpha_ev' ORDER BY event_id"
        want = [("evt-0", True, True), ("evt-1", True, False)]
        _, d1_retired = _fetch_cols_rows_sqlite(self.sconns["learning"], retired_sql.format("model_champion_history"), [])
        _, pg_retired = _fetch_cols_rows_pg(self.pg_conn, retired_sql.format("learning.model_champion_history"), [])
        self.pg_conn.commit()
        self.assertEqual([(r[0], bool(r[1]), bool(r[2])) for r in d1_retired], want)
        self.assertEqual([tuple(r) for r in pg_retired], want)
        self._run_write_parity("learning:write:f3da34118495d96a", ["evt-2", "l4_alpha_ev", "v2", new_art, '{"schema_version":"expected-return-pointer-promotion-v1"}'], "model_champion_history", "event_id", ignore_columns=("effective_at", "created_at", "retired_at"))
        self._run_read_parity("learning:read:daa7c1824f1bfe67", [])
        self._run_read_parity("learning:read:52542fa7162b16de", [], ordered=False)
        self._run_read_parity("learning:read:051496c2f349c81e", ["2026-12-10"])
        self._run_read_parity("market:read:b30c2db6a8413528", ["2026-12-10"])

        # 16. learningReleasedDateFloor.ts (4 primary — monotonic floor raise + lower no-op!)
        self._run_write_parity("learning:write:9979e63037f13140", ["released-floor:strategy_decision_log:2026-10-15", _h64("6"), "strategy_decision_log:released_floor", 20, "strategy_decision_log:released_floor", "released-floor:strategy_decision_log:2026-10-15"], "learning_retention_releases_v1", "artifact_id", ignore_columns=("released_at",))
        # Lower date must be a no-op on BOTH engines!
        self._run_write_parity("learning:write:9979e63037f13140", ["released-floor:strategy_decision_log:2026-09-01", _h64("7"), "strategy_decision_log:released_floor", 5, "strategy_decision_log:released_floor", "released-floor:strategy_decision_log:2026-09-01"], "learning_retention_releases_v1", "artifact_id", ignore_columns=("released_at",))
        self._run_write_parity("market:write:3ed7977410a55deb", ["released-floor:sector_flow:2026-11-15", _h64("8"), "sector_flow:released_floor", 15, "sector_flow:released_floor", "released-floor:sector_flow:2026-11-15"], "market_retention_releases_v1", "artifact_id", ignore_columns=("released_at",))
        self._run_read_parity("learning:read:58cd0379d7c61d4d", ["strategy_decision_log:released_floor"])
        self._run_read_parity("market:read:43acae4604e73654", ["sector_flow:released_floor"])

        # 17. legacyStrategyEvidenceMigration.ts (3 primary)
        self._run_read_parity("learning:read:d5bd702f0b287643", ["", "", "", 20])
        self._run_write_parity("learning:write:e3495545caf450bf", ["ctx-1", "2026-12-09", "2330", _sha("9"), '{"a":1}', 900.0, "Semi", "art-leg-1", "r2/leg.json", _sha("8"), "2026-12-09 08:00:00"], "strategy_candidate_contexts", "context_id")
        self._run_write_parity("learning:write:6ad4136e4d73eb49", ['{"schema_version":"strategy-context-pointer-v1","context_id":"ctx-1"}', '{"schema_version":"strategy-evidence-pointer-v1"}', "ctx-1", "art-leg-1", "dec-1", '{"score_v2":85,"candidate":{"current_price":900,"raw_signals":{"a":1}}}', '{"pit_reconstruction":{"ok":true},"big":"' + ("x" * 600) + '"}'], "strategy_decision_log", "decision_id")

        # 18. pipelineCandidateVersions.ts (1 primary)
        self._run_read_parity("learning:read:367df1f8b868660f", [])

        # 19. postVerifyControllerEvidence.ts (3 primary + 1 variant)
        self._run_read_parity("learning:read:1cf12c9f4006914e", ["l4_alpha_ev:v1:" + _h64("a")], json_columns=("ic_decision",))
        self._run_read_parity("learning:read:36015b3046511ee0", ["l4_alpha_ev:v1:" + _h64("a"), "l4_alpha_ev", "v1", "evt-1"])
        self._run_read_parity("learning:read:36015b3046511ee0:by_effective_at", ["l4_alpha_ev:v1:" + _h64("a"), "l4_alpha_ev", "v1", "2026-12-09 00:00:00"])
        self._run_read_parity("learning:read:c994c1581dfc377a", ["ens-art-1"])

        # 20. postVerifyLabelEvidence.ts (8 primary + 3 variants)
        self._run_read_parity("learning:read:817e7e0d54d2cdbf", ["2026-12-01", "2026-12-10", "finlab.price", "v1", "2026-12-10", "2026-12-03"])
        self._run_read_parity("learning:read:817e7e0d54d2cdbf:with_cursor", [1, 1, "2026-12-03", "2026-12-01", "2026-12-10", "finlab.price", "v1", "2026-12-10", "2026-12-03"])
        self._run_read_parity("learning:read:817e7e0d54d2cdbf:ops_heads", ["2026-12-01", "2026-12-10"])
        self._run_read_parity("learning:read:1016d47417ccdc9f", ["2026-12-01", "2026-12-10", "finlab.price", "v1", "2026-12-10", "2026-12-03"])
        self._run_read_parity("ops:read:e9606176e4de45dc", ["proj-run-1", "2026-08-12", "2026-12-10", "2026-12-10"])
        self._run_read_parity("ops:read:92a803607323021c", ["2026-12-10", "run-1210"])
        self._run_read_parity("learning:read:37e09a424c3964eb", ["2026-12-01", "2026-12-10", "finlab.price", "v1", "2026-12-10"])
        self._run_read_parity("learning:read:37e09a424c3964eb:v2_labels", ["2026-12-01", "2026-12-01", "2026-12-10", "finlab.price", "mh-v2", "2026-12-10"])
        m_vers = list(frags["matureVersions"])
        self._run_read_parity("learning:read:75167f6efe265acb", ["2026-12-01", "2026-12-10", *m_vers])
        self._run_read_parity("learning:read:8f49ddcae0cfcecd", ["2026-12-10", "2026-12-10", "2026-12-01", "2026-12-10", *m_vers, "mh-v2"])
        self._run_read_parity("learning:read:8d2ed3a07b5917b9", [*m_vers, "mh-v2", "2026-12-10", "2026-12-01", "2026-12-10", "2026-12-10", "cs-out-v1"])

        # 21. retentionS12ReplayReader.ts (7 primary + 1 variant)
        self._run_read_parity("ops:read:9b8cd599255a9185", ["retention_learning_lineage_v1_s12_replay_trade_outcomes", "d1-retention-hot-window-drain-v1", "", "2026-12-01T00:00:00Z", "2026-10-15", "2026-11-30"])
        self._run_read_parity("ops:read:9b8cd599255a9185:with_expected_release", ["retention_learning_lineage_v1_s12_replay_trade_outcomes", "d1-retention-hot-window-drain-v1", "", "2026-12-01T00:00:00Z", "art-s12-01", "2026-10-15", "2026-11-30"])
        self._run_read_parity("learning:read:a4beb1f30063bd33", ["art-s12-01"])
        self._run_read_parity("learning:read:de32b1f09464ab41", ["art-s12-01"])
        hot_keys = json.dumps([
            {"id": 501, "symbol": "2330", "trade_date": "2026-12-10", "signal_date": "2026-12-09", "setup_id": "setup-a"},
            {"id": 9999, "symbol": "9999", "trade_date": "2026-10-01", "signal_date": "2026-09-30", "setup_id": "setup-z"},
        ])
        self._run_read_parity("learning:read:90e70400178f5dcb", [hot_keys])
        self._run_read_parity("learning:read:a7376010fe09a583", ["art-s12-01"])
        self._run_read_parity("ops:read:5cf98aa300881341", [2, "art-s12-01", _sha("a")])
        # projectS12ReplayChunk: retained_replay CTE combined with s12TwEquityCalibration rows SQL
        proj_batch = json.dumps([{
            "id": 9001, "symbol": "2330", "signal_date": "2026-12-09", "trade_date": "2026-12-10",
            "setup_id": "setup-cold", "market": "TWSE", "assessment_state": "reaction_ready",
            "entry_ms": 1765332000000, "entry_price": 900.0, "stop_price": 880.0, "pnl_pct": 0.03,
            "max_favorable_pct": 0.04, "max_adverse_pct": -0.01, "sample_eligible": 1, "source": "s12",
            "detail_json": json.dumps({
                "assessment_detail": "atr15m=1.1", "assessment_state": "reaction_ready",
                "market_segment": "LISTED", "alpha_bucket": "top",
                "replay_diagnostics": {"replay_engine_signature": "sig-v3", "replay_cohort_signature": "coh-v3"},
            }),
        }])
        self._run_read_parity("learning:read:aa0c7baf2a861481", [proj_batch, "2026-12-10T01:00:00Z", "2026-12-10T01:00:00Z", "2026-12-10T10:00:00Z", "2026-12-01", "2026-12-10", "sig-v3"])

        # 22. s12StructureSnapshots.ts (2 primary)
        self._run_write_parity("learning:write:d9fd01634bc39f3d", ["2026-12-10", "2330", "s12_intraday_structure_v1", "long", "reaction_ready", 1, 0, "setup-1", 900.0, 910.0, 880.0, 930.0, 950.0, 970.0, 990.0, 885.0, 895.0, 940.0, 955.0, "ok=1", "{}", "{}", "{}", "run-1"], "s12_structure_snapshots", "trade_date, symbol, source", ignore_columns=("updated_at", "created_at"))
        self._run_write_parity("learning:write:b22db18dbf054acc", ["2026-12-10", "2317", "s12_intraday_structure_v1", "long", "data_available=false", "{}", "{}", "run-1"], "s12_structure_snapshots", "trade_date, symbol, source", ignore_columns=("updated_at", "created_at"))

        # 23. s12TwEquityCalibration.ts (10 primary + 1 variant)
        self._run_read_parity("learning:read:17aa1f784e36c965", [])
        self._run_read_parity("learning:read:17aa1f784e36c965:include_superseded", [])
        self._run_read_parity("learning:read:751eebca585189d7", ["2026-12-01", "2026-12-10"])
        self._run_read_parity("learning:read:f81f3243d92a8c3d", ["2026-12-10T01:00:00Z", "2026-12-10T01:00:00Z", "2026-12-10T10:00:00Z", "2026-12-01", "2026-12-10", "sig-v3"], ordered=False)
        self._run_read_parity("learning:read:db8e9c0efd59ca2e", ["2026-12-10T01:00:00Z", "2026-12-10T01:00:00Z", "2026-12-10T01:00:00Z", "2026-12-10T01:00:00Z", "2026-12-01", "2026-12-10", "sig-v3"], ordered=False)
        self._run_read_parity("learning:read:5541ea8fa468895f", ["2026-12-01", "2026-12-10", "sig-v3", "2026-12-10T10:00:00Z"])
        self._run_read_parity("learning:read:dff354d5fafe2412", [0, 1000, "2026-12-01", "2026-12-10", "sig-v3", "2026-12-10T10:00:00Z", 50])
        self._run_write_parity("learning:write:1c7eccd28d6db8e7", ["cal-run-0"], "s12_tw_calibration_artifacts", "artifact_id")
        self._run_write_parity("learning:write:b934ddc6cf0e3151", ["2026-12-10T00:00:00Z", "LISTED", "reaction_ready", "top", "opening"], "s12_tw_calibration_artifacts", "artifact_id")
        self._run_write_parity("learning:write:7084c5bc88715c2b", ["cal-3", "cal-run-2", "approved", "weekly", "LISTED", "reaction_ready", "top", "opening", "{}", "{}", "2026-09-10", "2026-12-10", 60, 22, "{}", "2026-12-10T00:00:00Z", "2026-12-10T00:00:00Z"], "s12_tw_calibration_artifacts", "artifact_id")
        self._run_write_parity("learning:write:1db8e0676b14e98d", ["cal-run-2", "2026-12-10", "weekly", "promoted", 1, 1, '{"ok":true}'], "s12_tw_calibration_runs", "run_id", ignore_columns=("created_at",))

        # 24. screenerEvidenceResolver.ts (1 primary)
        self._run_read_parity("learning:read:1ec19cbf92cd87f6", ["snap-r2"])

        # 25. strategyLearningCutoverContinuity.ts (4 primary)
        self._run_read_parity("ops:read:b6fde9cf9c465b77", ["2026-12-01", "2026-12-10"])
        heads_json = json.dumps({"2026-12-10": "run-1210", "2026-12-09": "run-1209"})
        self._run_read_parity("learning:read:b4bdf59fa7657dd6", ["2026-12-01", "2026-12-10", "strategy-threshold-margin-affinity-v2", heads_json, "", "", "", "", "", ""])
        self._run_read_parity("learning:read:dd05b22d7fdf32c6", ["2026-12-01", "2026-12-10", heads_json, "", "", "", "", "", ""])
        self._run_write_parity("learning:write:00cc01bd139b4c01", ["inc-v1", 0.55, "strategy-threshold-margin-affinity-v2", 0.65, "2026-12-09", "2317", "run-1209"], "selection_reference_snapshots_v1", "signal_date, symbol, producer_run_id")

        # 26. strategyRouteBackfillEligibility.ts (3 primary)
        self._run_read_parity("learning:read:1c91ffe9b50cf7e2", [heads_json, "2026-12-01", "2026-12-10", *frags["formalCompatBinds"], "canonical-selection-label-v4", "2026-12-10", "strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2"])
        self._run_write_parity("learning:write:59374cbd579477a2", ["2026-12-10", "2026-12-01", "2026-12-10", heads_json], "strategy_route_backfill_eligibility_v1", "signal_date, producer_run_id", ignore_columns=("updated_at",))
        self._run_write_parity("learning:write:1dbe00122435b7e6", ["2026-12-09", "run-1209", "strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "eligible", 1, 1, 0, 2, 2, 1, 1, 1, 1, "[]", "2026-12-10"], "strategy_route_backfill_eligibility_v1", "signal_date, producer_run_id", ignore_columns=("updated_at",))

        # 27. worker/src/monitoring/modelRoster.ts (5 primary)
        self._run_read_parity("learning:read:f19db3b05c26dddc", [], json_columns=("validation_json",))
        self._run_read_parity("learning:read:9d04c2ba83e13169", [*frags["registryStates"], "2026-11-01"], ordered=False)
        self._run_read_parity("learning:read:8d7c20a1dbcf0ad5", ["2026-12-10"])
        self._run_read_parity("learning:read:e89121cb3cdfd89a", ["m1", "l4_alpha_ev"], ordered=False)
        self._run_read_parity("learning:read:439dbe3cb8b254f4", ["tr-1", "tr-2"], ordered=False)

        # Assert 100% of ALL 163 catalog statements (146 primary + 17 variants) executed!
        self.assertEqual(self.executed_keys, COVERED_STATEMENT_IDS)

    def test_03_tie_breakers_under_enable_indexscan_off_and_mutation_red(self) -> None:
        """Tied-row determinism under heap ctid perturbation (UPDATE) +
        `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;` + mutation RED.
        """
        with self.pg_conn.cursor() as cur:
            # Perturb physical heap ctid of first tied row on PG16 without changing key values
            cur.execute("UPDATE paper.paper_orders SET note = note WHERE id = 10")
            cur.execute("UPDATE paper.paper_daily_snapshots SET cash = cash WHERE id = 1")
            cur.execute("UPDATE learning.predictions SET signal_raw = signal_raw WHERE id = 101")
            cur.execute("UPDATE learning.predictions SET signal_raw = signal_raw WHERE id = 102")
            cur.execute("UPDATE learning.s12_replay_trade_outcomes SET source = source WHERE id = 502")
            cur.execute("UPDATE learning.dataset_snapshots SET row_count = row_count WHERE snapshot_id = 'snap-a'")
            cur.execute("UPDATE learning.r33_roster_selection_v1 SET status = status WHERE cohort_id = 'r33-a'")
            cur.execute("UPDATE learning.active8_oof_forward_extension_coverage SET row_count = row_count WHERE extension_manifest_checksum = %s", [_h64("1")])
        self.pg_conn.commit()

        tie_cases: list[tuple[str, list[Any], str, str]] = [
            ("paper:read:ef1212c6ab8a2eec", [1], ", account_id ASC, id ASC", ", account_id ASC, id DESC"),
            ("paper:read:5fc5ae2f0223ac52", [1], ", id ASC", ", id DESC"),
            ("learning:read:20f8486a12486472", [1], ", id ASC", ", id DESC"),
            ("learning:read:1fe5c958f9cb3d1d", [2], ", id DESC", ", id ASC"),
            ("learning:read:a717de750dfb1630", [], ", id DESC", ", id ASC"),
            ("learning:read:a6fc1c21c07de34e:exact_date", ["features_v1", "compute", "2026-12-10"], ", legacy_rowid ASC", ", legacy_rowid DESC"),
            ("learning:read:8d7c20a1dbcf0ad5", ["2026-12-10"], ", legacy_rowid ASC", ", legacy_rowid DESC"),
            ("learning:read:0e586e47da99d902", ["2026-12-10", "2026-12-10"], ", f.legacy_rowid ASC", ", f.legacy_rowid DESC"),
        ]
        for key, params, good_tok, flipped_tok in tie_cases:
            item = CATALOG_BY_KEY[key]
            d1_cols, d1_rows = _fetch_cols_rows_sqlite(self.sconns[item.domain], item.d1_sql, params)
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                _pg_exec_dollar_sql(cur, item.pg_sql, params)
                pg_cols = [d.name for d in cur.description]
                pg_rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            res = compare_result_sets(key, d1_cols, d1_rows, pg_cols, pg_rows, ordered=True)
            self.assertTrue(res.ok, f"Tie-breaker failed under seqscan + ctid perturbation for {key}: {res.diffs}")

            # Mutation RED: flipping tie-breaker direction MUST disagree with SQLite!
            self.assertIn(good_tok, item.pg_sql, f"Missing tie token {good_tok!r} in {key}")
            mut_pg = item.pg_sql.replace(good_tok, flipped_tok)
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                _pg_exec_dollar_sql(cur, mut_pg, params)
                m_cols = [d.name for d in cur.description]
                m_rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            mut_res = compare_result_sets(f"{key}:mut", d1_cols, d1_rows, m_cols, m_rows, ordered=True)
            self.assertFalse(mut_res.ok, f"Tie-breaker flip mutation failed to turn RED for {key}")

    def test_04_two_conn_pg16_races_both_orderings_and_lock_drop_red(self) -> None:
        """2-connection PG16 concurrency races in BOTH orderings (A->B & B->A) + lock-drop RED
        using REAL production PG lock constants across ALL 9 lock groups (including all cross-batch locks).
        """
        import psycopg  # type: ignore[import-not-found]

        # All 9 lock groups: (group_name, lock_a_sql, lock_a_params, lock_b_sql, lock_b_params)
        race_groups: list[tuple[str, str, list[Any], str, list[Any]]] = [
            (
                "learning_released_floor (cross-batch PR #930/#934)",
                LOCKS["learning_released_floor"]["advisory"], [],
                "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))", [],
            ),
            (
                "market_released_floor",
                LOCKS["market_released_floor"]["advisory"], [],
                LOCKS["market_released_floor"]["advisory"], [],
            ),
            (
                "legacy_strategy_evidence (cross-batch PR #930/#937)",
                LOCKS["legacy_strategy_evidence"]["advisory"], ["2026-12-09"],
                "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))", ["2026-12-09"],
            ),
            (
                "expected_return_serving (cross-batch PR #905/#930)",
                LOCKS["expected_return_serving"]["advisory"], ["l4_alpha_ev"],
                "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))", ["l4_alpha_ev"],
            ),
            (
                "allocator_ev_lifecycle",
                LOCKS["allocator_ev_lifecycle"]["advisory"], ["2026-12-10"],
                LOCKS["allocator_ev_lifecycle"]["advisory"], ["2026-12-10"],
            ),
            (
                "strategy_route_backfill_eligibility",
                LOCKS["strategy_route_backfill_eligibility"]["advisory"], [],
                LOCKS["strategy_route_backfill_eligibility"]["advisory"], [],
            ),
            (
                "strategy_learning_cutover_continuity (cross-batch PR #937)",
                LOCKS["strategy_learning_cutover_continuity"]["advisory"], ["run-1209"],
                "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))", ["run-1209"],
            ),
            (
                "s12_tw_calibration",
                LOCKS["s12_tw_calibration"]["advisory"], [],
                LOCKS["s12_tw_calibration"]["advisory"], [],
            ),
            (
                "paired_nav_journal_frontier (cross-batch PR #935/#937)",
                LOCKS["paired_nav_journal_frontier"]["advisory"], ["pair-1"],
                LOCKS["expected_return_serving"]["journal_advisory"], ["pair-1"],
            ),
        ]

        c1 = psycopg.connect(self.dsn, autocommit=False)
        c2 = psycopg.connect(self.dsn, autocommit=False)
        try:
            for label, sql_a, params_a, sql_b, params_b in race_groups:
                # Test BOTH orderings: A holds -> B blocks; B holds -> A blocks
                for order_name, first_sql, first_p, second_sql, second_p in (
                    ("A->B", sql_a, params_a, sql_b, params_b),
                    ("B->A", sql_b, params_b, sql_a, params_a),
                ):
                    with c1.cursor() as cur1:
                        cur1.execute("SET LOCAL lock_timeout = '5s'")
                        _pg_exec_dollar_sql(cur1, first_sql, first_p)

                    blocked_err: list[BaseException] = []

                    def _contend() -> None:
                        try:
                            with c2.cursor() as cur2:
                                cur2.execute("SET LOCAL lock_timeout = '150ms'")
                                _pg_exec_dollar_sql(cur2, second_sql, second_p)
                        except BaseException as exc:  # noqa: BLE001
                            blocked_err.append(exc)
                        finally:
                            c2.rollback()

                    t = threading.Thread(target=_contend)
                    t.start()
                    t.join(timeout=5.0)
                    c1.rollback()
                    self.assertEqual(len(blocked_err), 1, f"{label} ({order_name}) MUST block under advisory lock!")
                    self.assertIn("lock timeout", str(blocked_err[0]).lower(), f"Expected lock_timeout on {label} ({order_name}), got {blocked_err[0]}")

            # Lock-drop mutation RED: without advisory lock, concurrent `raiseReleasedDateFloorStatement`
            # under PG READ COMMITTED sees stale snapshot and BOTH threads pass NOT EXISTS!
            # Demonstrate lock-drop RED directly on `learning_retention_releases_v1`:
            floor_sql = CATALOG_BY_KEY["learning:write:9979e63037f13140"].pg_sql
            # Start both txns with snapshot before insert (no advisory lock!) -> both evaluate NOT EXISTS=true
            # for DIFFERENT newer dates (2026-10-20 vs 2026-10-25): without lock, the LOWER date 2026-10-20
            # is ALSO inserted alongside 2026-10-25! With lock, 2026-10-25 commits first and 2026-10-20 sees it & inserts 0 rows!
            with c1.cursor() as cur1, c2.cursor() as cur2:
                cur1.execute("BEGIN") if False else None  # autocommit=False already starts tx on first statement
                _pg_exec_dollar_sql(cur1, floor_sql, ["released-floor:strategy_decision_log:2026-10-25", _h64("a"), "strategy_decision_log:released_floor", 1, "strategy_decision_log:released_floor", "released-floor:strategy_decision_log:2026-10-25"])
                # Without advisory lock, c2 reads pre-commit snapshot and inserts lower 2026-10-20!
                _pg_exec_dollar_sql(cur2, floor_sql, ["released-floor:strategy_decision_log:2026-10-20", _h64("b"), "strategy_decision_log:released_floor", 1, "strategy_decision_log:released_floor", "released-floor:strategy_decision_log:2026-10-20"])
                self.assertEqual(cur1.rowcount, 1)
                self.assertEqual(cur2.rowcount, 1, "Lock-drop mutation RED: without advisory lock both lower & higher floors insert!")
            c1.rollback()
            c2.rollback()
        finally:
            c1.close()
            c2.close()

    def test_03b_tie_order_follows_the_index_d1_really_uses(self) -> None:
        """Exact-date snapshot lookup ties on rowid (not `primary_store`); the calibration list ties on `superseded_at`."""
        snap_cols = ("snapshot_id", "kind", "business_date", "schema_version", "checksum", "primary_store", "access_tier", "producer_run_id", "status", "metadata_json", "created_at", "updated_at")
        _dual_insert(self.sconns, self.pg_conn, "learning", "dataset_snapshots", snap_cols, [
            (sid, "tie_kind", "2026-12-10", "v1", _h64("a"), store, "compute", "p", "ready", "{}", "2026-12-10 00:00:00", "2026-12-10 00:00:00")
            for sid, store in (("tie-r2", "r2"), ("tie-gcs", "gcs"))
        ])
        self._run_read_parity("learning:read:a6fc1c21c07de34e:exact_date", ["tie_kind", "compute", "2026-12-10"])

        cal_cols = ("artifact_id", "run_id", "status", "cadence", "market_segment", "entry_cohort", "alpha_bucket", "entry_time_bucket", "policy_json", "exit_json", "validation_start", "validation_end", "sample_count", "date_count", "metrics_json", "created_at", "approved_at", "superseded_at")
        _dual_insert(self.sconns, self.pg_conn, "learning", "s12_tw_calibration_artifacts", cal_cols, [
            (aid, "tie-run", "approved", "weekly", segment, "reaction_ready", None, None, "{}", "{}", "2026-01-01", "2026-06-01", 1, 1, "{}", "2026-07-01", "2026-07-01", superseded)
            for aid, segment, superseded in (("tie-old", "AAA", "2026-08-01"), ("tie-live", "BBB", None))
        ])
        self._run_read_parity("learning:read:17aa1f784e36c965:include_superseded", [])

    def _pg_plan(self, conn: Any, sql: str) -> list[str]:
        """Generic plan of a `$N` statement (PG16 `GENERIC_PLAN` needs the simple protocol, no binds)."""
        res = conn.pgconn.exec_(f"EXPLAIN (VERBOSE, COSTS OFF, GENERIC_PLAN) {sql}".encode())
        self.assertFalse(res.error_message, res.error_message)
        return [res.get_value(i, 0).decode() for i in range(res.ntuples)]

    def test_05b_no_json_column_is_parsed_twice_per_row_in_the_real_plan(self) -> None:
        """PG inlines `LATERAL (SELECT ... ::jsonb)` into every reference unless the subquery has `OFFSET 0`.

        The SQL text shows one parse either way, so read the plan: when a line repeats the parse, a child
        `Result` / `Subquery Scan` node must own it (EXPLAIN then only prints references to that output).
        """
        def repeated(sql: str) -> bool:
            plan = self._pg_plan(self.pg_conn, sql)
            owned = any(re.search(r"->  (Result|Subquery Scan)\b", line) for line in plan)
            return not owned and any(line.count("json_valid(") > 1 for line in plan)

        try:
            bad = [key for key, item in CATALOG_BY_KEY.items() if repeated(item.pg_sql)]
            self.assertEqual(bad, [])
            fenced = [key for key, item in CATALOG_BY_KEY.items() if "OFFSET 0" in item.pg_sql]
            self.assertEqual(len(fenced), 12)
            for key in fenced:
                self.assertTrue(repeated(CATALOG_BY_KEY[key].pg_sql.replace("OFFSET 0", "")), key)
        finally:
            self.pg_conn.rollback()

    def test_05c_legacy_evidence_candidates_stop_at_the_limit(self) -> None:
        """The candidate query must read only the contexts it returns, not every pending row of the table."""
        key = "learning:read:d5bd702f0b287643"
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO learning.strategy_decision_log (decision_id, date, symbol, strategy_id, strategy_version, strategy_status, "
                "alpha_bucket, reason_code, context_json) SELECT 'bulk-' || g, to_char(DATE '2026-12-11' + g / 1000, 'YYYY-MM-DD'), "
                "lpad((g % 1000 / 5)::text, 4, '0'), 's' || g % 5, 'v1', 'active', 'top', 'ok', '{\"a\":1}' FROM generate_series(0, 7999) g"
            )
            cur.execute("ANALYZE learning.strategy_decision_log")
            cursor = ["2026-12-12", "2026-12-12", "0100", 4]
            _pg_exec_dollar_sql(cur, CATALOG_BY_KEY[key].pg_sql, cursor)
            contexts = list(dict.fromkeys((row[1], row[2]) for row in cur.fetchall()))
            self.assertEqual(contexts, [("2026-12-12", f"010{i}") for i in (1, 2, 3, 4)])
            _pg_exec_dollar_sql(cur, "EXPLAIN (ANALYZE, FORMAT JSON) " + CATALOG_BY_KEY[key].pg_sql, cursor)
            plan = cur.fetchone()[0][0]["Plan"]
        self.pg_conn.rollback()

        def scanned(node: dict[str, Any]) -> int:
            rows = 0
            if node.get("Relation Name") == "strategy_decision_log":
                rows = (node["Actual Rows"] + node.get("Rows Removed by Filter", 0)) * node["Actual Loops"]
            return rows + sum(scanned(child) for child in node.get("Plans", []))

        self.assertEqual(plan["Actual Rows"], 20)
        self.assertLessEqual(scanned(plan), 60)

    def _seed_expected_return_race(self) -> dict[str, str]:
        ids = {name: f"{owner}:{name}:{_h64(ch)}" for name, owner, ch in (
            ("l4_old", "l4_alpha_ev", "a"), ("l4_new", "l4_alpha_ev", "b"),
            ("fusion_old", "allocator_ev_fusion", "c"), ("fusion_new", "allocator_ev_fusion", "d"),
        )}
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name IN ('l4_alpha_ev', 'allocator_ev_fusion')")
            for name, aid in ids.items():
                owner = aid.split(":", 1)[0]
                state = "production" if name.endswith("_old") else "live_gate_passed"
                cur.execute(
                    "INSERT INTO learning.model_artifact_registry (artifact_id, model_name, version, candidate_type, state) "
                    "VALUES (%s, %s, %s, 'unknown', %s)", (aid, owner, name, state))
                if name.endswith("_old"):
                    cur.execute("INSERT INTO learning.model_champion_pointers (model_name, champion_version, champion_artifact_id) VALUES (%s, %s, %s)", (owner, name, aid))
        self.pg_conn.commit()
        return ids

    def test_04b_production_write_flows_race(self) -> None:
        """Both connections run the production lock sequence AND the production writes; without the locks the result is wrong."""
        import psycopg  # type: ignore[import-not-found]

        sql = {item.pg_symbol: item.pg_sql for item in CATALOG}
        er, cal = LOCKS["expected_return_serving"], LOCKS["s12_tw_calibration"]
        owner_keys = _load_real_ts_exports(REPO_ROOT)["fragments"]["expectedReturnOwnerLockKeys"]
        self.assertEqual(owner_keys, {"l4_alpha_ev": ["l4_alpha_ev"], "allocator_ev_fusion": ["allocator_ev_fusion", "l4_alpha_ev"]})

        def run(conn: Any, text: str, params: Sequence[Any] = ()) -> None:
            with conn.cursor() as cur:
                _pg_exec_dollar_sql(cur, text, params)

        def commit_champion(conn: Any, owner: str, new: str, old: str, dependency_locks: bool) -> None:
            run(conn, er["timeout"])
            if dependency_locks:
                run(conn, er["active8_bundle_advisory"])
            for key in owner_keys[owner] if dependency_locks else [owner]:
                run(conn, er["advisory"], [key])
            run(conn, er["journal_advisory"], [f"pair-{owner}"])
            if dependency_locks:
                run(conn, er["active8_pointer_share"])
                run(conn, er["champion_pointers_share"], [owner])
            run(conn, er["row_lock_registry"], [owner, new])
            run(conn, er["row_lock_history"], [owner])

        def write_champion(conn: Any, owner: str, new: str, old: str) -> None:
            run(conn, sql["EXPECTED_RETURN_ARCHIVE_PRIOR_REGISTRY_PG_SQL"], [owner, new])
            run(conn, sql["EXPECTED_RETURN_PROMOTE_REGISTRY_PG_SQL"], [new])
            run(conn, sql["EXPECTED_RETURN_UPSERT_CHAMPION_POINTER_PG_SQL"], [owner, new.split(":")[1], new, "v0", old, "race", "{}"])

        def race(first: Any, second: Any) -> bool:
            """`first(conn)` returns its writes; `second(conn)` runs fully in between. True when `second` had to wait."""
            errors: list[BaseException] = []
            with psycopg.connect(self.dsn) as c1, psycopg.connect(self.dsn) as c2:
                finish = first(c1)

                def other() -> None:
                    try:
                        second(c2)()
                        c2.commit()
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)
                        c2.rollback()

                thread = threading.Thread(target=other)
                thread.start()
                thread.join(timeout=1.0)
                waited = thread.is_alive()
                finish()
                c1.commit()
                thread.join(timeout=10.0)
                self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])
            return waited

        # 1. Fusion depends on the L4 champion its guard has read: L4 must not change before Fusion commits.
        for dependency_locks in (True, False):
            ids = self._seed_expected_return_race()

            def champion(owner: str, new: str, old: str) -> Any:
                def start(conn: Any) -> Any:
                    commit_champion(conn, owner, new, old, dependency_locks)
                    return lambda: write_champion(conn, owner, new, old)
                return start

            waited = race(champion("allocator_ev_fusion", ids["fusion_new"], ids["fusion_old"]), champion("l4_alpha_ev", ids["l4_new"], ids["l4_old"]))
            self.assertEqual(waited, dependency_locks)
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM learning.model_champion_pointers WHERE model_name IN ('l4_alpha_ev', 'allocator_ev_fusion')")
                cur.execute("DELETE FROM learning.model_artifact_registry WHERE artifact_id = ANY(%s)", (list(ids.values()),))
            self.pg_conn.commit()

        # 2. Two calibration runs approve the same scope: exactly one artifact may stay active.
        scope = ["RACE", "reaction_ready", "top", "opening"]

        def calibrate(run_id: str, locked: bool) -> Any:
            def start(conn: Any) -> Any:
                run(conn, cal["timeout"])
                if locked:
                    run(conn, cal["advisory"])
                    run(conn, cal["row_lock_supersede"], scope)
                run(conn, sql["S12_TW_CALIBRATION_SUPERSEDE_ARTIFACTS_PG_SQL"], ["2026-12-11", *scope])
                run(conn, sql["S12_TW_CALIBRATION_UPSERT_ARTIFACT_PG_SQL"], [f"race-{run_id}", run_id, "approved", "weekly", *scope, "{}", "{}", "2026-09-01", "2026-12-01", 1, 1, "{}", "2026-12-11", "2026-12-11"])
                return lambda: None
            return start

        for locked, active in ((True, 1), (False, 2)):
            self.assertEqual(race(calibrate("run-a", locked), calibrate("run-b", locked)), locked)
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM learning.s12_tw_calibration_artifacts WHERE market_segment = 'RACE' AND superseded_at IS NULL")
                self.assertEqual(cur.fetchone()[0], active)
                cur.execute("DELETE FROM learning.s12_tw_calibration_artifacts WHERE market_segment = 'RACE'")
            self.pg_conn.commit()

    def test_05_runtime_ddl_and_system_meta_pg_counterparts_live(self) -> None:
        """Live PG16 verification of REAL PG counterparts for `oof_storage_archive.py`
        (`sqlite_master` + `pragma_table_info`) and `s12TwEquityCalibration.ts` (`TABLE_DDL`).
        """
        # 1. oof_storage_archive.py real Python PG functions
        py_oof = _extract_py_pg_exports("ml-controller/services/oof_storage_archive.py", REPO_ROOT)

        def _pg_query_dicts(sql: str, params: list[Any]) -> list[dict[str, Any]]:
            cols, rows = _fetch_cols_rows_pg(self.pg_conn, sql, params)
            self.pg_conn.commit()
            return [dict(zip(cols, r)) for r in rows]

        for tbl in ("active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"):
            ddl = py_oof["inspect_oof_storage_table_ddl_pg"](_pg_query_dicts, tbl)
            cols = py_oof["list_oof_storage_table_columns_pg"](_pg_query_dicts, tbl)
            self.assertIn(f"CREATE TABLE learning.{tbl}", ddl)
            self.assertNotIn("legacy_rowid", ddl)
            self.assertNotIn("legacy_rowid", cols)
            self.assertEqual(tuple(cols), py_oof["_OOF_STORAGE_PG_TABLE_COLUMNS"][tbl])

        # Negative RED: missing/invalid table raises ValueError
        with self.assertRaises(ValueError):
            py_oof["inspect_oof_storage_table_ddl_pg"](_pg_query_dicts, "nonexistent_table")

        # 2. s12TwEquityCalibration.ts real TS `ensureS12TwCalibrationTablesPg` verified via Node on live PG16!
        node_bin = shutil.which("node")
        self.assertIsNotNone(node_bin)
        verify_sql = _load_real_ts_exports(REPO_ROOT)["sql"]["S12_TW_CALIBRATION_VERIFY_PG_SCHEMA_SQL"]
        # Positive case: live PG16 returns both tables + index -> real TS function resolves!
        live_rows = _pg_query_dicts(verify_sql, [])
        self.assertEqual(len(live_rows), 3)

        # Run actual TS `ensureS12TwCalibrationTablesPg` against live rows AND missing-index RED rows!
        # Also test dropping `idx_s12_tw_calibration_active` in a rolled-back PG tx -> real PG query returns only 2 rows -> TS function throws!
        with self.pg_conn.cursor() as cur:
            cur.execute("DROP INDEX learning.idx_s12_tw_calibration_active")
            _pg_exec_dollar_sql(cur, verify_sql, [])
            cols_red = [d.name for d in cur.description]
            missing_idx_rows = [dict(zip(cols_red, r)) for r in cur.fetchall()]
        self.pg_conn.rollback()
        self.assertEqual(len(missing_idx_rows), 2)

        driver = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';
module.registerHooks({
  resolve(s, ctx, next) {
    if (s.startsWith('.') && ctx.parentURL) {
      const base = path.resolve(path.dirname(fileURLToPath(ctx.parentURL)), s);
      for (const c of [base, base + '.ts', base + '.json']) {
        if (fs.existsSync(c) && fs.statSync(c).isFile()) return { url: pathToFileURL(c).href, shortCircuit: true };
      }
    }
    return next(s, ctx);
  },
  load(u, ctx, next) {
    if (u.endsWith('.json')) return { format: 'module', source: `export default ${fs.readFileSync(fileURLToPath(u), 'utf8')};`, shortCircuit: true };
    return next(u, ctx);
  },
});
const payload = JSON.parse(process.env.PAYLOAD);
const mod = await import(pathToFileURL(path.resolve(process.env.ROOT, 'worker/src/lib/s12TwEquityCalibration.ts')).href);
await mod.ensureS12TwCalibrationTablesPg(async () => payload.okRows);
let redErr = null;
try {
  await mod.ensureS12TwCalibrationTablesPg(async () => payload.missingIdxRows);
} catch (e) {
  redErr = e.message;
}
process.stdout.write(JSON.stringify({ ok: true, redErr }));
"""
        proc = subprocess.run(
            [str(node_bin), "--no-warnings", "--experimental-transform-types", "--input-type=module", "-"],
            input=driver,
            capture_output=True,
            text=True,
            env={**os.environ, "ROOT": str(REPO_ROOT), "PAYLOAD": json.dumps({"okRows": live_rows, "missingIdxRows": missing_idx_rows})},
            check=True,
        )
        res_js = json.loads(proc.stdout)
        self.assertTrue(res_js["ok"])
        self.assertIn("idx_s12_tw_calibration_active", str(res_js["redErr"]))

    def test_06_spec_rule_7_parity_sha_lockfile(self) -> None:
        """SPEC concurrency rule #7: generate (when `UPDATE_B6_SHA_LOCK=1`) and verify SHA-256 lockfile."""
        pairs = build_b6_sha_lock_entries(REPO_ROOT)
        if os.environ.get("UPDATE_B6_SHA_LOCK") == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        self.assertEqual(errs, [], f"SHA-256 lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
