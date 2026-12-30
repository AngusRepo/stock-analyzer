#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b5`): Live SQLite vs PostgreSQL 16
row-by-row & column-by-column parity test suite covering:
  - 100% of ALL 161 pending inventory statements + 11 secondary dynamic variants
    across all 26 in-scope Batch `954-b5` production files (9 Controller Python +
    17 Worker TS; 3 `new-grant` files cleanly excluded for `954-ng`)
  - Full-row all-column post-write checks & ON CONFLICT tests (including
    `IS NOT DISTINCT FROM` guard abort on `archive_ev_shadow_evaluation_packets`
    and `parameterCandidateRegistry.ts`)
  - Guard-abort pass + negative abort parity on `active8NavBaseline.ts`,
    `active8_oof_cohort_materializer.py`, and `parameterCandidateRegistry.ts`
  - Tied-row ORDER BY tie-breaker verification under
    `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`
    + heap tuple `ctid` perturbation (`UPDATE`) + tie-breaker mutation RED
  - 2-connection PG16 concurrency race tests in BOTH orderings (A->B & B->A) +
    lock-drop mutation RED using REAL production PG constants across ALL 8 lock groups,
    including cross-batch races against:
      * PR #930 (`954-b2`, `learning:nav_adoption` on `strategy_spec_registry`)
      * PR #937 (`954-b3`, `learning:selection_evidence_run:<producer_run_id>`)
      * PR #937 (`954-b3`, `learning:active8_oof_cohort:<cohort_id>`)
  - Live PG16 verification of ALL 3 runtime DDL / PRAGMA PG counterparts:
      * `model_pool_registry_view.py::list_workbench_registry_columns_pg`
      * `dataDomainControlRevision.ts::verifyDataDomainControlRevisionTriggersPg`
      * `parameterCandidateRegistry.ts::ensureParameterCandidateTablesPg`
  - SPEC #7 SHA-256 lockfile verification (`p1_learning_b5_parity_sha_lock.json`)

Every `ParityCase` pulls `d1_sql` and `pg_sql` directly from live production source via
`p1_learning_b5_sql_catalog` — ZERO copy-pasted SQL.
Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PG16 (`LC_COLLATE='C'`) test DB
matching `^sv_test_[a-z0-9_]+$`.
"""
from __future__ import annotations

import http.server
import json
import os
import re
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

from p1_learning_b5_sql_catalog import (  # noqa: E402
    B5DualSql,
    _extract_py_pg_exports,
    build_b5_sha_lock_entries,
    load_all_b5_dual_sql,
    load_b5_lock_sql,
    load_b5_secondary_variants,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    assert_safe_parity_test_database,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)


CATALOG: list[B5DualSql] = load_all_b5_dual_sql(REPO_ROOT)
VARIANTS: list[B5DualSql] = load_b5_secondary_variants(REPO_ROOT)
LOCKS: dict[str, dict[str, str]] = load_b5_lock_sql(REPO_ROOT)
CATALOG_BY_KEY: dict[str, B5DualSql] = {item.statement_key: item for item in [*CATALOG, *VARIANTS]}

DOMAINS: tuple[str, ...] = ("learning", "market", "ops", "paper", "core")
LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b5_parity_sha_lock.json"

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
    """Convert `$1..$N` PG SQL into psycopg `%s` bound execution preserving exact positional mapping."""
    bound: list[Any] = []
    # Escape literal `%` (e.g. `ILIKE '%alpha_context%'`) before introducing `%s`
    escaped = pg_sql.replace("%", "%%")

    def _repl(match: re.Match[str]) -> str:
        idx = int(match.group(1))
        bound.append(params[idx - 1])
        return "%s"

    sql_py = _PG_PARAM_RE.sub(_repl, escaped)
    cur.execute(sql_py, bound)


def _fetch_cols_rows_sqlite(conn: sqlite3.Connection, sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.execute(sql, list(params))
    if cur.description is None:
        return [], []
    cols = [d[0] for d in cur.description]
    return cols, [tuple(r) for r in cur.fetchall()]


def _fetch_cols_rows_pg(conn: Any, pg_sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
    with conn.cursor() as cur:
        _pg_exec_dollar_sql(cur, pg_sql, params)
        if cur.description is None:
            return [], []
        cols = [d.name for d in cur.description]
        return cols, [tuple(r) for r in cur.fetchall()]


def _fetch_dicts_sqlite(conn: sqlite3.Connection, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
    cols, rows = _fetch_cols_rows_sqlite(conn, sql, params)
    return [dict(zip(cols, row)) for row in rows]


def _fetch_dicts_pg(conn: Any, pg_sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
    cols, rows = _fetch_cols_rows_pg(conn, pg_sql, params)
    return [dict(zip(cols, row)) for row in rows]


def _filter_cols_rows(
    cols: Sequence[str],
    rows: Sequence[tuple[Any, ...]],
    ignore_columns: Sequence[str],
) -> tuple[list[str], list[tuple[Any, ...]]]:
    if not ignore_columns:
        return list(cols), list(rows)
    ign = set(ignore_columns)
    keep_idx = [i for i, c in enumerate(cols) if c not in ign]
    return [cols[i] for i in keep_idx], [tuple(r[i] for i in keep_idx) for r in rows]


def _seed_dual(
    sconns: dict[str, sqlite3.Connection],
    pg_conn: Any,
    domain: str,
    table: str,
    rows: list[dict[str, Any]],
) -> None:
    """Insert identical rows into BOTH SQLite (domain DB + attached multi-domain DB) and PG16."""
    if not rows:
        return
    for row in rows:
        cols = list(row.keys())
        q_ph = ", ".join("?" for _ in cols)
        p_ph = ", ".join("%s" for _ in cols)
        col_sql = ", ".join(cols)
        vals = [row[c] for c in cols]
        sconns[domain].execute(f"INSERT INTO {table} ({col_sql}) VALUES ({q_ph})", vals)
        sconns["multi_domain"].execute(f"INSERT INTO {table} ({col_sql}) VALUES ({q_ph})", vals)
        with pg_conn.cursor() as cur:
            cur.execute(f"INSERT INTO {domain}.{table} ({col_sql}) VALUES ({p_ph})", vals)
    sconns[domain].commit()
    sconns["multi_domain"].commit()
    pg_conn.commit()


def _create_multi_domain_sqlite() -> sqlite3.Connection:
    """Single in-memory SQLite DB loading all 5 domain schemas for multi_domain queries."""
    con = sqlite3.connect(":memory:")
    for dom in DOMAINS:
        ddl = (REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_text(encoding="utf-8-sig")
        con.executescript(ddl)
    return con


def _create_domain_sqlite(domain: str) -> sqlite3.Connection:
    con = sqlite3.connect(":memory:")
    ddl = (REPO_ROOT / f"worker/domain-schemas/{domain}.sql").read_text(encoding="utf-8-sig")
    con.executescript(ddl)
    return con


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


def _seed_all_fixtures(sconns: dict[str, sqlite3.Connection], pg_conn: Any) -> None:
    """Seed realistic + edge-case data across all 5 domains in both SQLite and PG16."""
    # core.stocks
    _seed_dual(sconns, pg_conn, "core", "stocks", [
        {"id": 101, "symbol": "2330", "name": "TSMC", "market": "TWSE", "sector": "Semiconductors"},
        {"id": 102, "symbol": "2317", "name": "HonHai", "market": "TWSE", "sector": "Electronics"},
        {"id": 103, "symbol": "3008", "name": "Largan", "market": "OTC", "sector": "Optics"},
    ])
    # core.daily_recommendations
    _seed_dual(sconns, pg_conn, "core", "daily_recommendations", [
        {
            "id": 1, "date": "2026-12-10", "stock_id": 101, "symbol": "2330", "name": "TSMC",
            "sector": "Semiconductors", "rank": 1, "score": 88.5, "reason": "strong",
            "market_segment": "TWSE", "recommendation_lane": "REFERENCE", "current_price": 1050.0,
            "confidence": 0.85, "chip_score": 80.0, "tech_score": 85.0, "ml_score": 90.0,
            "score_components": json.dumps({"version": "score_v2", "semanticVersion": "score-v2-v3", "tech": 85}),
            "alpha_context": json.dumps({"market_heat_expected_return": 0.015}),
            "alpha_allocation": json.dumps({"rfs_shadow_challenger": {"packet_checksum": _h64("a"), "status": "ok", "source_expected_return_candidate_count": 2, "validation_blockers": []}}),
            "created_at": "2026-12-10 06:00:00",
        },
        {
            "id": 2, "date": "2026-12-10", "stock_id": 102, "symbol": "2317", "name": "HonHai",
            "sector": "Electronics", "rank": 2, "score": 82.0, "reason": "ok",
            "market_segment": "TWSE", "recommendation_lane": "REFERENCE", "current_price": 210.0,
            "confidence": 0.72, "chip_score": 70.0, "tech_score": 78.0, "ml_score": 81.0,
            "score_components": "{}",
            "alpha_context": "{}",
            "alpha_allocation": "{}",
            "created_at": "2026-12-10 06:05:00",
        },
        {
            "id": 3, "date": "2026-12-10", "stock_id": 103, "symbol": "3008", "name": "Largan",
            "sector": "Optics", "rank": 1, "score": 84.0, "reason": "tied-rank",
            "market_segment": "OTC", "recommendation_lane": "REFERENCE", "current_price": 2500.0,
            "confidence": 0.78, "chip_score": 75.0, "tech_score": 80.0, "ml_score": 84.0,
            "score_components": json.dumps({"version": "score_v2", "semanticVersion": "score-v2-v3"}),
            "alpha_context": json.dumps({"market_heat_expected_return": 0.012}),
            "alpha_allocation": json.dumps({"rfs_shadow_challenger": {"packet_checksum": _h64("b"), "status": "ok", "source_expected_return_candidate_count": 1, "validation_blockers": []}}),
            "created_at": "2026-12-10 06:02:00",
        },
    ])
    # market.canonical_fundamental_features
    _seed_dual(sconns, pg_conn, "market", "canonical_fundamental_features", [
        {
            "stock_id": "2330", "period": "2026Q3", "market_segment": "TWSE",
            "report_date": "2026-11-10", "available_date": "2026-11-15",
            "revenue_growth_yoy": 0.25, "gross_margin": 0.55, "roe": 0.28,
            "source": "finlab.fundamental_factor_diversity", "lineage_json": "{}",
            "as_of_date": "2026-12-01",
        },
        {
            "stock_id": "2317", "period": "2026Q3", "market_segment": "TWSE",
            "report_date": "2026-11-10", "available_date": "2026-12-20",
            "revenue_growth_yoy": 0.12, "gross_margin": 0.08, "roe": 0.14,
            "source": "finlab.daily_valuation", "lineage_json": "{}",
            "as_of_date": "2026-12-01",
        },
    ])
    # market.canonical_market_daily
    _seed_dual(sconns, pg_conn, "market", "canonical_market_daily", [
        {"stock_id": "0050", "date": "2026-12-10", "market_segment": "TWSE", "close": 195.0, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-12-10"},
        {"stock_id": "0050", "date": "2026-12-11", "market_segment": "TWSE", "close": 196.5, "source": "finlab.price", "lineage_json": "{}", "as_of_date": "2026-12-11"},
    ])
    # market.finlab_source_sessions_v1
    _seed_dual(sconns, pg_conn, "market", "finlab_source_sessions_v1", [
        {"session_date": "2026-12-09", "source_run_id": "fin-1", "positive_close_count": 900, "source_checksum": _h64("1"), "observed_at": "2026-12-09 07:00:00"},
        {"session_date": "2026-12-10", "source_run_id": "fin-2", "positive_close_count": 950, "source_checksum": _h64("2"), "observed_at": "2026-12-10 07:00:00"},
        {"session_date": "2026-12-11", "source_run_id": "fin-3", "positive_close_count": 920, "source_checksum": _h64("3"), "observed_at": "2026-12-11 07:00:00"},
    ])
    # ops.canonical_run_heads
    _seed_dual(sconns, pg_conn, "ops", "canonical_run_heads", [
        {"logical_run_key": "screener:2026-12-10:TW:production:market_screener", "run_id": "run-20261210", "promoted_at": "2026-12-10 10:00:00"},
        {"logical_run_key": "SCREENER:2026-12-11:TW:production:market_screener", "run_id": "run-20261211", "promoted_at": "2026-12-11 10:00:00"},
    ])
    # ops.screener_funnel_runs & ops.screener_funnel_items
    _seed_dual(sconns, pg_conn, "ops", "screener_funnel_runs", [
        {"run_id": "sfr-1", "date": "2026-12-10", "status": "success", "created_at": "2026-12-10 08:00:00"},
        {"run_id": "sfr-2", "date": "2026-12-11", "status": "success", "created_at": "2026-12-11 08:00:00"},
    ])
    _seed_dual(sconns, pg_conn, "ops", "screener_funnel_items", [
        {
            "id": 10, "run_id": "sfr-1", "date": "2026-12-10", "symbol": "2330", "stage": "scoring",
            "decision": "pass", "reason_code": "ok", "score_after": 88.0,
            "evidence": json.dumps({"score_components": {"tech": 85}}),
        },
        {
            "id": 11, "run_id": "sfr-1", "date": "2026-12-10", "symbol": "2317", "stage": "scoring",
            "decision": "pass", "reason_code": "ok", "score_after": 80.0,
            "evidence": json.dumps({
                "schema_version": "legacy-screener-evidence-pointer-v1",
                "artifact_id": "ARTIFACT:LEGACY_SCREENER_FUNNEL_EVIDENCE:row11",
                "r2_key": "evidence/class=superseded_run/domain=legacy_screener_funnel_evidence/2026-12-10.json",
                "checksum": "SHA256:" + _h64("c"),
                "row_id": "11",
            }),
        },
        {
            "id": 12, "run_id": "sfr-2", "date": "2026-12-11", "symbol": "3008", "stage": "scoring",
            "decision": "pass", "reason_code": "ok", "score_after": 79.0,
            "evidence": json.dumps({
                "schema_version": "d1-audit-json-pointer-v1",
                "table": "screener_funnel_items", "key_column": "id", "blob_column": "evidence", "key_value": "12",
            }),
        },
        {
            "id": 13, "run_id": "sfr-2", "date": "2026-12-11", "symbol": "2330", "stage": "scoring",
            "decision": "pass", "reason_code": "ok", "score_after": 70.0,
            "evidence": "{}",
        },
    ])
    # ops.run_artifacts
    _seed_dual(sconns, pg_conn, "ops", "run_artifacts", [
        {
            "artifact_id": "ra-1", "retention_class": "ten_year_cold_archive", "status": "ready",
            "domain": "retention_learning_lineage_v1_predictions", "business_date": "2026-06-01",
            "producer_run_id": "pr-1", "r2_key": "k/ra-1", "checksum": _h64("4"),
            "schema_version": "retention-archive-v1", "created_at": "2026-06-02 00:00:00",
            "metadata_json": json.dumps({"coverage_start": "2026-05-01", "coverage_end": "2026-06-30"}),
        },
        {
            "artifact_id": "ra-2", "retention_class": "ten_year_cold_archive", "status": "ready",
            "domain": "retention_learning_lineage_v1_predictions", "business_date": "2026-06-02",
            "producer_run_id": "pr-2", "r2_key": "k/ra-2", "checksum": _h64("5"),
            "schema_version": "retention-archive-v1", "created_at": "2026-06-03 00:00:00",
            "metadata_json": "malformed-json",
        },
    ])
    # ops.observability_events & ops.system_logs
    _seed_dual(sconns, pg_conn, "ops", "observability_events", [
        {
            "id": 1, "event_id": "ev-1", "date": "2026-12-10", "severity": "warn", "domain": "scheduler",
            "source": "scheduler_status", "status": "running", "title": "t1", "summary": "s1",
            "owner": "Worker", "impact": "i1", "next_action": "n1", "evidence": "{}",
            "created_at": "2026-12-10 10:00:00",
        },
        {
            "id": 2, "event_id": "ev-2", "date": "2026-12-10", "severity": "warn", "domain": "scheduler",
            "source": "scheduler_status", "status": "running", "title": "t2", "summary": "s2",
            "owner": "Worker", "impact": "i2", "next_action": "n2", "evidence": "{}",
            "created_at": "2026-12-10 10:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "ops", "system_logs", [
        {"id": 1, "level": "warn", "cron_name": "pointer-change", "message": "pointer changed: ensemble -> a1 (v1) at 2026-12-26 00:00:00", "meta": "{}"},
    ])
    # paper.premarket_serving_predictions_v1, paper.paper_order_intents, paper.l4_portfolio_plans_v1
    _seed_dual(sconns, pg_conn, "paper", "premarket_serving_predictions_v1", [
        {
            "prediction_date": "2026-12-10", "stock_id": 101, "producer_run_id": "run-20261210",
            "model_name": "ensemble", "forecast_data": json.dumps({"ensemble_v2": {"signal": "BUY"}}),
            "execution_checksum": _h64("e"), "generated_at": "2026-12-10 00:30:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "paper", "paper_order_intents", [
        {
            "intent_key": "ik-1", "account_id": 1, "trade_date": "2026-12-25", "symbol": "2330",
            "side": "BUY", "source": "auto", "status": "filled",
        },
        {
            "intent_key": "ik-2", "account_id": 1, "trade_date": "2026-12-25", "symbol": "2317",
            "side": "SELL", "source": "auto", "status": "pending",
        },
    ])
    _seed_dual(sconns, pg_conn, "paper", "l4_portfolio_plans_v1", [
        {
            "plan_id": "plan-1", "account_id": 1, "signal_date": "2026-12-10",
            "policy_identity": "p1", "activated": 1, "allocation_snapshot_id": "snap-1",
            "payload_json": json.dumps({"plan_id": "plan-1", "signal_date": "2026-12-10", "weights": {"2330": 0.5}}),
        },
        {
            "plan_id": "plan-2", "account_id": 1, "signal_date": "2026-12-10",
            "policy_identity": "p2", "activated": 1, "allocation_snapshot_id": "snap-2",
            "payload_json": json.dumps({"plan_id": "plan-2", "signal_date": "2026-12-10", "weights": {"2317": 0.4}}),
        },
    ])
    # learning.predictions
    exec_receipt = {
        "execution_checksum": _h64("e"),
        "publication_receipt_checksum": _h64("p"),
        "artifact_checksum": _h64("a"),
    }
    _seed_dual(sconns, pg_conn, "learning", "predictions", [
        {
            "id": 1, "stock_id": 101, "model_name": "ensemble",
            "generated_at": "2026-12-10 00:30:00", "prediction_date": "2026-12-10",
            "forecast_data": json.dumps({
                "nav_inference_execution": {"symbol": "2330", "receipt": exec_receipt},
                "alpha_context": {"edge_bucket": "high", "regime": "bull"},
                "ensemble_v2": {"signal_policy": {"buy_coverage": 0.7}},
            }),
            "direction_correct": 1, "price_error_pct": 0.01, "market_risk_level": "green",
            "actual_return_pct": 0.04, "trade_outcome": "hit_target1", "trade_pnl_pct": 0.035,
            "trade_pnl_r": 1.5, "max_favorable_pct": 0.05, "max_adverse_pct": -0.01,
            "verification_label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
            "verification_label_end_date": "2026-12-17", "verification_label_known_date": "2026-12-17",
            "verified_at": "2026-12-17 10:00:00",
        },
        {
            "id": 2, "stock_id": 102, "model_name": "ensemble",
            "generated_at": "2026-12-10 00:30:00", "prediction_date": "2026-12-10",
            "forecast_data": json.dumps({
                "ALPHA_CONTEXT": {"edge_bucket": "mid"},
                "ensemble_v2": {"ml_threshold_policy": {"buyThreshold": 0.6}},
            }),
            "direction_correct": 0, "price_error_pct": 0.02, "market_risk_level": "red",
            "actual_return_pct": -0.02, "trade_outcome": "hit_stop", "trade_pnl_pct": -0.02,
            "trade_pnl_r": -1.0, "max_favorable_pct": 0.01, "max_adverse_pct": -0.03,
            "verified_at": "2026-12-17 10:00:00",
        },
        {
            "id": 3, "stock_id": 103, "model_name": "l4_alpha_ev",
            "generated_at": "2026-12-09 00:40:00", "prediction_date": "2026-12-09",
            "forecast_data": "malformed-json",
            "direction_correct": 1,
        },
        {
            "id": 4, "stock_id": 101, "model_name": "ensemble",
            "generated_at": "2026-12-08 00:30:00", "prediction_date": "2026-12-08",
            "forecast_data": json.dumps({"note": "loss_branch_fixture"}),
            "direction_correct": 0, "price_error_pct": 0.03, "market_risk_level": "red",
            "actual_return_pct": -0.02, "trade_outcome": "hit_stop", "trade_pnl_pct": -0.015,
            "trade_pnl_r": -0.8, "max_favorable_pct": 0.01, "max_adverse_pct": -0.025,
            "verified_at": "2026-12-15 10:00:00",
        },
    ])
    # learning.prediction_cold_stats_v1
    _seed_dual(sconns, pg_conn, "learning", "prediction_cold_stats_v1", [
        {"stock_id": 101, "model_name": "ensemble", "d_total": 10, "d_correct": 7, "label_v4_violations": 0, "archived_rows": 10},
    ])
    # learning.model_artifact_registry & expected_return_artifact_payloads
    _seed_dual(sconns, pg_conn, "learning", "model_artifact_registry", [
        {
            "artifact_id": "art-1", "model_name": "l4_alpha_ev", "version": "v1",
            "candidate_type": "oof_full_fit_release", "state": "production",
            "checksum": _h64("a"), "source_run_date": "2026-12-10",
            "created_at": "2026-12-10 01:00:00", "updated_at": "2026-12-10 02:00:00",
        },
        {
            "artifact_id": "art-2", "model_name": "l4_alpha_ev", "version": "v2",
            "candidate_type": "oof_full_fit_release", "state": "candidate_selected",
            "checksum": _h64("b"), "source_run_date": "2026-12-10",
            "created_at": "2026-12-10 01:00:00", "updated_at": "2026-12-10 02:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "expected_return_artifact_payloads", [
        {
            "artifact_id": "art-1", "model_name": "l4_alpha_ev", "model_version": "v1",
            "serving_mode": "alpha", "artifact_json": "{}", "payload_checksum": _h64("a"),
        },
    ])
    # learning.parameter_candidate_registry
    _seed_dual(sconns, pg_conn, "learning", "parameter_candidate_registry", [
        {
            "candidate_id": "cand-1", "source": "optuna", "config_hash": "h1", "sandbox_id": "sb-1",
            "cadence": "weekly", "run_id": "r1", "status": "PROMOTION_READY",
            "latest_evidence_json": '{"decision":"PASS"}', "promotion_packet_id": "pkt-1",
            "created_at": "2026-12-10 01:00:00", "updated_at": "2026-12-10 02:00:00",
        },
        {
            "candidate_id": "cand-2", "source": "ga", "config_hash": "h2", "sandbox_id": "sb-2",
            "cadence": "weekly", "run_id": "r2", "status": "SHADOW_COLLECTING",
            "latest_evidence_json": None, "promotion_packet_id": None,
            "created_at": "2026-12-10 01:00:00", "updated_at": "2026-12-10 02:00:00",
        },
    ])
    # learning.active8_ensemble_artifacts_v1, active8_ensemble_pointer_v1, model_champion_pointers, model_champion_history
    _seed_dual(sconns, pg_conn, "learning", "active8_ensemble_artifacts_v1", [
        {
            "artifact_id": "ens-1", "cohort_id": "coh-1", "training_run_id": "tr-1",
            "knowledge_cutoff_date": "2026-12-10",
            "schema_version": "active8-oof-ensemble-serving-artifact-v1",
            "payload_json": "{}", "payload_checksum": _h64("e"),
            "base_artifact_set_checksum": _h64("f"),
            "validation_decision": "PASS", "validation_json": "{}",
            "archive_uri": "r2://ens-1", "state": "production", "production_effect": 1,
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "active8_ensemble_pointer_v1", [
        {
            "singleton_id": 1, "artifact_id": "ens-1", "cohort_id": "coh-1",
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("f"),
            "promoted_at": "2026-12-26 00:00:00", "promotion_reason": "init",
            "promotion_evidence_json": "{}",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "model_champion_pointers", [
        {
            "model_name": "l4_alpha_ev", "champion_version": "v1", "champion_artifact_id": "art-1",
            "promoted_at": "2026-12-26 00:00:00", "promotion_reason": "init",
            "updated_at": "2026-12-26 00:00:00",
        },
    ])
    # learning.paired_nav_frozen_manifests_v1 & paired_native_prestart_successions_v1
    _seed_dual(sconns, pg_conn, "learning", "paired_nav_frozen_manifests_v1", [
        {
            "snapshot_id": "snap-old", "signal_date": "2026-12-10", "source_run_id": "pair-1",
            "frozen_at": "2026-12-10 05:00:00", "payload_checksum": _h64("1"),
            "part_count": 1, "prospective": 1, "snapshot_kind": "allocation_pair",
        },
        {
            "snapshot_id": "snap-new", "signal_date": "2026-12-10", "source_run_id": "pair-2",
            "frozen_at": "2026-12-10 05:00:00", "payload_checksum": _h64("2"),
            "part_count": 1, "prospective": 1, "snapshot_kind": "execution_pair",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "paired_native_prestart_successions_v1", [
        {
            "old_snapshot_id": "snap-old", "new_snapshot_id": "snap-new",
            "old_pair_id": "pair-1", "new_pair_id": "pair-2",
            "payload_json": "{}", "payload_checksum": _h64("3"), "recorded_at": "2026-12-10 05:30:00",
        },
    ])
    # learning.l4_opb_arm_replay_runs_v1
    _seed_dual(sconns, pg_conn, "learning", "l4_opb_arm_replay_runs_v1", [
        {
            "business_date": "2026-12-10", "execution_id": "ex-1", "schema_version": "l4-opb-arm-replay-run-v1",
            "status": "ok", "complete": 1, "progress": 100, "failed_dates_json": "[]",
            "deferred_dates_json": "[]", "rejected_dates_json": "[]", "missing_price_dates_json": "[]",
            "finished_at": "2026-12-10 12:00:00", "context_identity": _h64("a"),
        },
        {
            "business_date": "2026-12-10", "execution_id": "ex-2", "schema_version": "l4-opb-arm-replay-run-v1",
            "status": "ok", "complete": 1, "progress": 100, "failed_dates_json": "[]",
            "deferred_dates_json": "[]", "rejected_dates_json": "[]", "missing_price_dates_json": "[]",
            "finished_at": "2026-12-10 12:00:00", "context_identity": _h64("a"),
        },
    ])
    # learning.selection_reference_snapshots_v1, price_horizon_labels_v1/v2, rejections_v1/v2
    _seed_dual(sconns, pg_conn, "learning", "selection_reference_snapshots_v1", [
        {
            "signal_date": "2026-12-10", "symbol": "2330", "producer_run_id": "run-20261210",
            "stock_id": 101, "market_segment": "TWSE", "sector": "Semiconductors",
            "hard_gate_passed": 1, "hard_gate_reason": "ok", "feature_available": 1,
            "strategy_labeled": 1, "strategy_selected": 1, "selection_stage": "final",
            "score_v2": 88.5, "score_components": json.dumps({"version": "score_v2"}),
            "strategy_registry_checksum": _h64("r"), "feature_contract_version": "v4",
            "strategy_matrix_status": "ready",
        },
        {
            "signal_date": "2026-12-10", "symbol": "2317", "producer_run_id": "run-20261210",
            "stock_id": 102, "market_segment": "TWSE", "sector": "Electronics",
            "hard_gate_passed": 1, "hard_gate_reason": "ok", "feature_available": 1,
            "strategy_labeled": 1, "strategy_selected": 1, "selection_stage": "final",
            "score_v2": 80.0, "score_components": "{}",
            "strategy_registry_checksum": _h64("r"), "feature_contract_version": "v3",
            "strategy_matrix_status": "ready",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "price_horizon_labels_v1", [
        {
            "stock_id": 101, "price_date": "2026-12-10", "entry_date": "2026-12-11",
            "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0,
            "exit_date": "2026-12-17", "exit_raw_close": 105.0, "exit_adjustment_factor": 1.0,
            "outcome_known_date": "2026-12-17", "source": "finlab", "projection_version": "v1",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "price_horizon_label_rejections_v1", [
        {
            "stock_id": 102, "price_date": "2026-12-10", "entry_date": "2026-12-11",
            "exit_date": "2026-12-17", "rejection_reason": "delisted", "source": "finlab",
            "projection_version": "v1",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "price_horizon_labels_v2", [
        {
            "stock_id": 101, "price_date": "2026-12-10", "horizon_days": 5,
            "entry_date": "2026-12-11", "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0,
            "exit_date": "2026-12-17", "exit_raw_close": 105.0, "exit_adjustment_factor": 1.0,
            "outcome_known_date": "2026-12-17", "source": "finlab", "projection_version": "v2",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "price_horizon_label_rejections_v2", [
        {
            "stock_id": 102, "price_date": "2026-12-10", "horizon_days": 5,
            "entry_date": "2026-12-11", "exit_date": "2026-12-17",
            "rejection_reason": "suspended", "source": "finlab", "projection_version": "v2",
        },
    ])
    # learning.canonical_selection_labels_v4 & outcomes_v1
    _seed_dual(sconns, pg_conn, "learning", "canonical_selection_labels_v4", [
        {
            "signal_date": "2026-12-10", "symbol": "2330",
            "label_schema_version": "canonical-strategy-selection-label-v4",
            "producer_run_id": "run-20261210", "market_segment": "TWSE", "sector": "Semiconductors",
            "entry_date": "2026-12-11", "exit_date": "2026-12-17", "outcome_known_date": "2026-12-17",
            "entry_raw_open": 100.0, "exit_raw_close": 105.0,
            "entry_adjustment_factor": 1.0, "exit_adjustment_factor": 1.0,
            "gross_return": 0.05, "transaction_cost_bps": 18.0, "absolute_return_net": 0.0482,
            "benchmark_return_net": 0.01, "benchmark_scope": "market",
            "residual_return_net": 0.0382, "cross_section_rank": 0.9,
            "adjustment_source": "price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4",
            "reference_contract_version": "v4", "created_at": "2026-12-18 00:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "canonical_selection_outcomes_v1", [
        {
            "signal_date": "2026-12-10", "symbol": "2317", "producer_run_id": "run-20261210",
            "horizon_days": 5, "label_schema_version": "canonical-strategy-selection-outcome-v1",
            "market_segment": "TWSE", "sector": "Electronics", "entry_date": "2026-12-11",
            "exit_date": "2026-12-17", "outcome_known_date": "2026-12-17",
            "gross_return": 0.01, "transaction_cost_bps": 18.0, "absolute_return_net": 0.0082,
            "benchmark_return_net": 0.005, "benchmark_scope": "market",
            "residual_return_net": 0.0032, "cross_section_rank": 0.5,
            "adjustment_source": "price_horizon_labels_v2:finlab_primary_canonical_mirror",
            "reference_contract_version": "v4",
        },
    ])
    # learning.meta_reward_ledger, data_domain_control_revisions, config_lifecycle_state/events
    _seed_dual(sconns, pg_conn, "learning", "meta_reward_ledger", [
        {"policy_id": "LinUCB", "arm_id": "arm-1", "samples": 12, "reward_sum": 3.5, "reward_mean": 0.29, "updated_at": "2026-12-10 10:00:00"},
    ])
    # Note: trg_model_artifact_registry_revision_insert already populated data_domain_control_revisions
    # Normalize updated_at across SQLite & PG16 for deterministic parity
    for sc in (sconns["learning"], sconns["multi_domain"]):
        sc.execute("UPDATE data_domain_control_revisions SET updated_at = '2026-12-10 00:00:00'")
        sc.commit()
    with pg_conn.cursor() as cur:
        cur.execute("UPDATE learning.data_domain_control_revisions SET updated_at = '2026-12-10 00:00:00'")
    pg_conn.commit()
    _seed_dual(sconns, pg_conn, "learning", "config_lifecycle_state", [
        {"id": 1, "state_json": '{"stage":"shadow"}', "last_eval_json": '{"ok":true}', "updated_at": "2026-12-10 00:00:00"},
    ])
    _seed_dual(sconns, pg_conn, "learning", "config_lifecycle_events", [
        {"id": 1, "event_date": "2026-12-10", "event_type": "challenger_set", "challenger_source": "optuna", "challenger_hash": "h1", "detail": "{}"},
    ])
    # learning.strategy_label_matrix_runs_v4 & strategy_label_matrix_v4
    _seed_dual(sconns, pg_conn, "learning", "strategy_label_matrix_runs_v4", [
        {
            "producer_run_id": "run-20261210", "signal_date": "2026-12-10", "status": "ready",
            "reference_candidate_count": 2, "strategy_count": 2, "expected_cell_count": 4,
            "strategy_registry_checksum": _h64("r"),
            "labeler_version": "strategy-labeler-v4-neutral-sentiment-v1",
            "reference_contract_version": "v4",
            "summary_version": "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2",
            "summary_matrix_rows": 1, "summary_contract_rows": 1, "summary_evaluable_rows": 1,
            "summary_matched_rows": 1, "summary_threshold_evidence_rows": 1,
            "summary_challenger_projection_rows": 1, "summary_projected_threshold_rows": 1,
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_label_matrix_v4", [
        {
            "signal_date": "2026-12-10", "symbol": "2330", "producer_run_id": "run-20261210",
            "strategy_id": "strat-a", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "high", "family_id": "fam-1", "production_owner": 1, "strategy_hit": 1,
            "evaluable": 1, "weak_label": 0, "affinity": 0.8, "affinity_evidence_count": 5,
            "position_weight": 0.2, "challenger_affinity_version": "strategy-threshold-margin-affinity-v2",
            "overlap": 0, "labeler_version": "strategy-labeler-v4-neutral-sentiment-v1",
            "strategy_registry_checksum": _h64("r"), "reference_contract_version": "v4",
        },
    ])
    # learning.strategy_spec_registry, strategy_marginal_edge_*
    _seed_dual(sconns, pg_conn, "learning", "strategy_spec_registry", [
        {
            "strategy_id": "strat-a", "version": "v1", "name": "Strat A", "status": "active",
            "alpha_bucket": "high", "family_id": "fam-1", "variant_id": "v_main_1",
            "owner_type": "strategy", "promotion_status": "production", "thesis": "t1",
        },
        {
            "strategy_id": "strat-b", "version": "v1", "name": "Strat B", "status": "candidate",
            "alpha_bucket": "high", "family_id": "fam-1", "variant_id": "v_cand_1",
            "owner_type": "strategy", "promotion_status": "candidate", "thesis": "t2",
        },
        {
            "strategy_id": "strat-s12", "version": "v1", "name": "Strat S12", "status": "active",
            "alpha_bucket": "high", "family_id": "fam-s12", "variant_id": "S12_exec",
            "owner_type": "strategy", "promotion_status": "production", "thesis": "s12",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_marginal_edge_runs_v4", [
        {
            "run_id": "me-run-0", "as_of_date": "2026-12-09", "status": "promoted",
            "strategy_count": 1, "eligible_strategy_count": 1, "sample_dates": 20, "evidence_json": "{}",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_marginal_edge_head_v4", [
        {"owner_key": "production", "run_id": "me-run-0", "previous_run_id": None, "promoted_at": "2026-12-09 12:00:00"},
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_marginal_edge_v4", [
        {
            "run_id": "me-run-0", "as_of_date": "2026-12-09", "strategy_id": "strat-a",
            "strategy_version": "v1", "edge_schema_version": "strategy-marginal-edge-v7",
            "observation_dates": 20, "candidate_observations": 40, "production_eligible": 1,
            "production_weight_raw": 0.6,
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_marginal_edge_dates_v4", [
        {"run_id": "me-run-0", "signal_date": "2026-12-09", "candidate_residual_return": 0.01, "candidate_absolute_return": 0.02},
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_replacement_decisions_v5", [
        {
            "decision_id": "dec-0", "run_id": "me-run-0", "as_of_date": "2026-12-09", "family_id": "fam-1",
            "candidate_strategy_id": "strat-b", "candidate_strategy_version": "v1",
            "replaced_strategy_id": "strat-a", "replaced_strategy_version": "v1", "status": "proposed",
        },
    ])
    # learning.strategy_evidence_owner_calibration_*
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_owner_calibration_runs_v1", [
        {
            "run_id": "cal-1", "artifact_version": "v1", "knowledge_cutoff_date": "2026-12-10",
            "status": "approved", "source_metric_definition_version": "m1", "source_snapshot_count": 1,
            "source_snapshot_checksum": _h64("c"), "sample_count": 10, "date_count": 5,
            "gate_json": '{"history_checksum":"h"}', "artifact_checksum": _h64("d"),
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_owner_calibration_artifacts_v1", [
        {
            "artifact_id": "ca-1", "run_id": "cal-1", "strategy_id": "strat-a", "strategy_version": "v1",
            "metric_outcome_as_of_date": "2026-12-10", "multi_horizon_score": 0.42, "weight_multiplier": 1.1,
            "source_metric_checksum": _h64("c"), "payload_checksum": _h64("e"),
        },
    ])
    # learning.s12_replay_* & learning_retention_releases_v1
    _seed_dual(sconns, pg_conn, "learning", "learning_retention_releases_v1", [
        {"artifact_id": "s12-cold-1", "checksum": _h64("s"), "dataset_id": "s12_replay_trade_outcomes", "row_count": 1},
        {"artifact_id": "released-floor:price_horizon_labels_v2:2026-12-01", "checksum": _h64("f"), "dataset_id": "price_horizon_labels_v2:released_floor", "row_count": 1},
    ])
    _seed_dual(sconns, pg_conn, "learning", "s12_replay_cold_batches_v1", [
        {
            "artifact_id": "s12-cold-1", "source_checksum": _h64("s"), "row_count": 1,
            "rows_checksum": _h64("r"), "projection_artifact_id": "p1", "projection_key": "k1",
            "projection_checksum": _h64("p"), "projection_bytes": 100, "cost_bps": 18,
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "s12_replay_cold_identities_v1", [
        {
            "id": 1, "artifact_id": "s12-cold-1", "symbol": "2317", "signal_date": "2026-12-10",
            "trade_date": "2026-12-11", "row_checksum": _h64("1"), "producer_checksum": _h64("2"),
            "sample_eligible": 1, "source": "s12_v3", "status_json": "{}",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "s12_replay_trade_outcomes", [
        {
            "id": 2, "symbol": "2330", "signal_date": "2026-12-10", "trade_date": "2026-12-11",
            "sample_eligible": 1, "source": "s12_v3", "detail_json": "{}",
        },
    ])
    # learning.strategy_route_calibration_runs_v1
    _seed_dual(sconns, pg_conn, "learning", "strategy_route_calibration_runs_v1", [
        {
            "run_id": "rc-1", "artifact_version": "v1", "as_of_date": "2026-12-10", "status": "promoted",
            "candidate_route_version": "route-v2", "sample_count": 50, "date_count": 10,
            "gate_json": "{}", "created_at": "2026-12-10 09:00:00",
        },
        {
            "run_id": "rc-0", "artifact_version": "v1", "as_of_date": "2026-12-09", "status": "promoted",
            "candidate_route_version": "route-v1", "sample_count": 40, "date_count": 8,
            "gate_json": "{}", "created_at": "2026-12-09 09:00:00",
        },
    ])
    # learning.strategy_evidence_metric_snapshot_* & strategy_evidence_metrics_v1
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_metric_snapshot_runs_v1", [
        {
            "snapshot_run_id": "ms-v1-1", "outcome_as_of_date": "2026-12-08", "definition_version": "def-v1",
            "source_mode": "authority_bridge", "materialization_source": "worker", "status": "ready",
            "profile_count": 1, "observation_count": 10, "metric_row_count": 1, "ready_row_count": 1,
            "payload_checksum": _h64("1"), "created_at": "2026-12-08 10:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_metrics_v1", [
        {
            "strategy_id": "strat-a", "strategy_version": "v1", "strategy_status": "active",
            "alpha_bucket": "high", "primary_horizon_days": 5, "metric_name": "mean_return",
            "metric_value": 0.03, "metric_status": "ready", "sample_count": 10, "mature_dates": 5,
            "date_start": "2026-12-01", "date_end": "2026-12-08", "outcome_as_of_date": "2026-12-08",
            "definition_version": "def-v1", "evidence_json": "{}",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_metric_snapshot_runs_v2", [
        {
            "snapshot_run_id": "ms-v2-1", "outcome_as_of_date": "2026-12-09", "definition_version": "def-v1",
            "source_mode": "authority_bridge", "publication_scope": "daily:2026-12-09",
            "materialization_source": "worker", "status": "ready",
            "profile_count": 1, "observation_count": 15, "metric_row_count": 1, "ready_row_count": 1,
            "payload_checksum": _h64("2"), "created_at": "2026-12-09 10:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "strategy_evidence_metric_snapshot_rows_v2", [
        {
            "snapshot_run_id": "ms-v2-1", "row_index": 0,
            "row_json": json.dumps({
                "strategy_id": "strat-a", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "high", "primary_horizon_days": 5, "metric_name": "mean_return",
                "metric_value": 0.04, "metric_status": "ready", "sample_count": 15, "mature_dates": 6,
                "date_start": "2026-12-01", "date_end": "2026-12-09", "outcome_as_of_date": "2026-12-09",
                "definition_version": "def-v1", "evidence_json": "{}",
            }),
        },
    ])
    # learning.active8_oof_cohorts & active8_oof_materialized_artifacts
    _seed_dual(sconns, pg_conn, "learning", "active8_oof_cohorts", [
        {
            "cohort_id": "coh-0", "generation_mode": "purged_oof", "status": "ready",
            "target_semantic_version": "v4", "score_semantic_version": "v2",
            "model_set_signature": "active8-v1", "expected_models": 8, "expected_folds": 5,
            "completed_folds": 5, "prediction_rows": 10, "prediction_dates": 2,
        },
        {
            "cohort_id": "coh-1", "generation_mode": "purged_oof", "status": "ready",
            "target_semantic_version": "v4", "score_semantic_version": "v2",
            "model_set_signature": "active8-v1", "expected_models": 8, "expected_folds": 5,
            "completed_folds": 5, "prediction_rows": 10, "prediction_dates": 2,
        },
        {
            "cohort_id": "coh-new", "generation_mode": "purged_oof", "status": "building",
            "target_semantic_version": "v4", "score_semantic_version": "v2",
            "model_set_signature": "active8-v1", "expected_models": 8, "expected_folds": 5,
            "completed_folds": 0, "prediction_rows": 0, "prediction_dates": 0,
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "active8_oof_materialized_artifacts", [
        {
            "cohort_id": "coh-0", "artifact_kind": "allocator_ev_snapshots",
            "artifact_path": "p/snap.gz", "artifact_checksum": _h64("a"),
            "format_version": "active8-oof-materialized-jsonl-gzip-v1",
            "row_count": 10, "date_count": 2, "min_date": "2026-12-09", "max_date": "2026-12-10",
            "compressed_bytes": 500, "uncompressed_bytes": 1500, "source_manifest_checksum": _h64("m"),
            "eligibility_policy_version": "pol-v1", "date_set_checksum": _h64("d"),
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "active8_oof_forward_extension_coverage", [
        {
            "cohort_id": "coh-0", "extension_manifest_checksum": _h64("x"),
            "artifact_kind": "allocator_ev_snapshots", "base_manifest_checksum": _h64("m"),
            "extension_manifest_path": "p/ext.json", "knowledge_cutoff_date": "2026-12-10",
            "min_date": "2026-12-09", "max_date": "2026-12-10", "date_count": 2, "row_count": 10,
            "date_checksum": _h64("d"), "coverage_status": "verified", "promotion_eligible": 0,
            "training_dispatched": 0, "policy_version": "fwd-v1", "verified_at": "2026-12-10 10:00:00",
        },
    ])
    _seed_dual(sconns, pg_conn, "learning", "allocator_ev_feature_snapshots", [
        {
            "snapshot_date": "2026-12-10", "stock_id": 101, "symbol": "2330",
            "alpha_allocation": json.dumps({"l4_alpha_ev": {"trained_until": "2026-12-09"}}),
            "snapshot_source": "backfill_v1", "as_of_guard": "strict",
            "source_recommendation_date": "2026-12-10",
        },
        {
            "snapshot_date": "2026-12-10", "stock_id": 102, "symbol": "2317",
            "alpha_allocation": "invalid-json",
            "snapshot_source": "backfill_v1", "as_of_guard": "strict",
            "source_recommendation_date": "2026-12-10",
        },
    ])
    # Sync PostgreSQL SERIAL/IDENTITY sequences after explicit-id fixture seeding
    with pg_conn.cursor() as cur:
        cur.execute("""
            SELECT table_schema, table_name, column_name,
                   pg_get_serial_sequence(format('%%I.%%I', table_schema, table_name), column_name) AS seq
            FROM information_schema.columns
            WHERE table_schema = ANY(%s)
              AND (column_default LIKE 'nextval%%' OR is_identity = 'YES')
        """, (list(DOMAINS),))
        for sch, tbl, col, seq in cur.fetchall():
            if seq:
                cur.execute(f'SELECT setval(%s, COALESCE((SELECT MAX("{col}") FROM "{sch}"."{tbl}"), 0) + 1, false)', (seq,))
    pg_conn.commit()


class TestP1LearningB5ParityLive(unittest.TestCase):
    executed_keys: set[str] = set()
    pg_dsn: str = ""

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg  # type: ignore[import-not-found]

        cls.pg_dsn = _require_pg_dsn()
        cls.psycopg = psycopg
        cls.pg_conn = psycopg.connect(cls.pg_dsn, autocommit=False)
        assert_safe_parity_test_database(cls.pg_conn)
        for dom in DOMAINS:
            bootstrap_domain_schemas_for_parity(dom, cls.pg_conn)
        _apply_sv_compat_migrations(cls.pg_conn)
        cls.sconns = {dom: _create_domain_sqlite(dom) for dom in DOMAINS}
        cls.sconns["multi_domain"] = _create_multi_domain_sqlite()
        _seed_all_fixtures(cls.sconns, cls.pg_conn)
        cls.executed_keys = set()

    @classmethod
    def tearDownClass(cls) -> None:
        if hasattr(cls, "pg_conn") and cls.pg_conn:
            cls.pg_conn.close()
        for con in getattr(cls, "sconns", {}).values():
            con.close()

    def tearDown(self) -> None:
        if hasattr(self, "pg_conn") and self.pg_conn:
            self.pg_conn.rollback()

    def _run_read_parity(
        self,
        key: str,
        params: Sequence[Any] = (),
        *,
        order_sensitive: bool = True,
        ignore_columns: Sequence[str] = (),
        json_columns: Sequence[str] = (),
        aggregate_float_columns: Sequence[str] = (),
        use_multi: bool = False,
        allow_empty: bool = False,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        item = CATALOG_BY_KEY[key]
        dom = "multi_domain" if (use_multi or item.domain == "multi_domain") else item.domain
        sconn = self.sconns[dom]
        d1_cols, d1_tuples = _fetch_cols_rows_sqlite(sconn, item.d1_sql, params)
        pg_cols, pg_tuples = _fetch_cols_rows_pg(self.pg_conn, item.pg_sql, params)
        d1_cmp_cols, d1_cmp_rows = _filter_cols_rows(d1_cols, d1_tuples, ignore_columns)
        pg_cmp_cols, pg_cmp_rows = _filter_cols_rows(pg_cols, pg_tuples, ignore_columns)
        res = compare_result_sets(
            key,
            d1_cmp_cols,
            d1_cmp_rows,
            pg_cmp_cols,
            pg_cmp_rows,
            ordered=order_sensitive,
            allow_empty=allow_empty,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
        )
        self.assertTrue(
            res.ok,
            f"READ parity mismatch for {key} ({item.file}::{item.symbol}): {res.diffs}\n"
            f"D1 cols={d1_cmp_cols} ({len(d1_cmp_rows)}): {d1_cmp_rows[:3]}\n"
            f"PG cols={pg_cmp_cols} ({len(pg_cmp_rows)}): {pg_cmp_rows[:3]}",
        )
        self.executed_keys.add(key)
        return [dict(zip(d1_cols, r)) for r in d1_tuples], [dict(zip(pg_cols, r)) for r in pg_tuples]

    def _run_write_parity(
        self,
        key: str,
        params: Sequence[Any],
        verify_table: str,
        verify_order_by: str,
        *,
        domain: str | None = None,
        ignore_columns: Sequence[str] = ("created_at", "updated_at", "published_at", "ready_at", "verified_at", "promoted_at", "archived_at", "generated_at", "legacy_rowid"),
        allow_empty: bool = False,
    ) -> None:
        item = CATALOG_BY_KEY[key]
        dom = domain or item.domain
        sconn = self.sconns[dom]
        sconn.execute(item.d1_sql, list(params))
        sconn.commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar_sql(cur, item.pg_sql, params)
        self.pg_conn.commit()

        d1_cols, d1_tuples = _fetch_cols_rows_sqlite(sconn, f"SELECT * FROM {verify_table} ORDER BY {verify_order_by}", ())
        pg_cols, pg_tuples = _fetch_cols_rows_pg(self.pg_conn, f"SELECT * FROM {dom}.{verify_table} ORDER BY {verify_order_by}", ())
        d1_cmp_cols, d1_cmp_rows = _filter_cols_rows(d1_cols, d1_tuples, ignore_columns)
        pg_cmp_cols, pg_cmp_rows = _filter_cols_rows(pg_cols, pg_tuples, ignore_columns)
        res = compare_result_sets(
            key,
            d1_cmp_cols,
            d1_cmp_rows,
            pg_cmp_cols,
            pg_cmp_rows,
            ordered=True,
            allow_empty=allow_empty,
        )
        self.assertTrue(
            res.ok,
            f"WRITE parity mismatch for {key} ({item.file}::{item.symbol}) on {dom}.{verify_table}: {res.diffs}\n"
            f"D1: {d1_cmp_rows[:3]}\nPG: {pg_cmp_rows[:3]}",
        )
        self.executed_keys.add(key)

    def test_01_python_files_parity(self) -> None:
        # 1. research_validation.py (1)
        self._run_read_parity("learning:read:049771b5f716330b", ["cand-1"])

        # 2. active8_nav_execution.py (2 + 1 variant)
        self._run_read_parity("paper:read:cde1a5a94e868bd0", ["2026-12-10", _h64("e"), 0], ignore_columns=("observed_at",))
        self._run_read_parity("learning:read:0faf7887b55ad63e", [0, "2026-12-10", _h64("e")], ignore_columns=("observed_at",))
        self._run_read_parity(
            "b5_variant:active8_nav_execution:published_execution",
            [0, "2026-12-01", "2026-12-15", _h64("p"), _h64("a")],
            ignore_columns=("observed_at",),
        )

        # 3. active8_oof_cohort_materializer.py (25)
        self._run_read_parity("core:read:26b7621002af49c3", ["2026-12-10", "2026-12-11", "score-v2-v3"], order_sensitive=False)
        self._run_read_parity("learning:read:0b3b0b762585ab37", ["2026-12-10", "2026-12-11"])
        self._run_read_parity("core:read:b41737abc7dc6801", ["2330", "2317"], order_sensitive=False)
        self._run_read_parity("learning:read:6ae0645878c12b3a", ["coh-0", "allocator_ev_snapshots"])
        self._run_read_parity("learning:read:cdd61fd20f108145", ["coh-0", "coh-1"], order_sensitive=False)
        self._run_write_parity(
            "learning:write:675b1754e663dcf2",
            ["coh-0", "allocator_ev_snapshots", "p/old.gz", _h64("1"), "active8-oof-materialized-jsonl-gzip-v1", 10, 2, "2026-12-09", "2026-12-10", 500, 1500, _h64("m"), "pol-v1", _h64("d"), _h64("2"), "strict-forward-extension"],
            "active8_oof_materialized_artifact_history", "cohort_id, artifact_kind, artifact_checksum",
        )
        self._run_write_parity(
            "learning:write:c4333c07058183f0",
            ["coh-0", "allocator_ev_snapshots", "p/new.gz", _h64("2"), "active8-oof-materialized-jsonl-gzip-v1", 12, 3, "2026-12-09", "2026-12-11", 600, 1800, _h64("m"), "pol-v1", _h64("e"), "strict-forward-extension"],
            "active8_oof_materialized_artifacts", "cohort_id, artifact_kind",
        )
        self._run_read_parity("market:read:5c30c3dad5376e5d", ["2330", "2317", "2026-12-10", "2026-12-10"])
        self._run_read_parity("multi_domain:read:0b6d122c602bc46d", ["2026-12-10", "2026-12-11", "score-v2-v3"], order_sensitive=False, use_multi=True)
        self._run_read_parity("market:read:c00e9b96e8436de3", ["2026-12-09", "2026-12-11"])
        self._run_read_parity("ops:read:1871f181f46cb6ec", ["2026-12-10", "2026-12-11"])
        self._run_read_parity("multi_domain:read:469a22b85c775c3e", ["sfr-1", "sfr-2"], order_sensitive=False, use_multi=True)
        self._run_write_parity(
            "learning:write:b6e6f4324df335ef",
            ["coh-1", "f1", "2026-12-10", "2330", "TWSE", 0.03, "{}", "2026-12-09", "l4-v1", 1],
            "l4_oof_predictions", "cohort_id, fold_id, prediction_date, symbol",
        )
        self._run_read_parity("learning:read:c205425388a8c77d", ["coh-0", _h64("m"), "fwd-v1", "2026-12-15", "2026-12-15"])
        self._run_write_parity(
            "learning:write:4bf6d9b548ed5bee",
            ["coh-1", _h64("x"), "l4_predictions", _h64("m"), "p/ext.json", "2026-12-10", "2026-12-09", "2026-12-10", 2, 10, _h64("d"), 2, 0, "{}", "verified", "fwd-v1", "verified"],
            "active8_oof_forward_extension_coverage", "cohort_id, extension_manifest_checksum, artifact_kind",
        )
        self._run_write_parity(
            "learning:write:24ddc930e5c3c346",
            [_h64("v"), "expected-return-shadow-evaluation-identity-v2", _h64("s"), _h64("c"), "2026-12-10", "coh-1", _h64("m"), _h64("x"), "l4_alpha_ev", "v1", "2026-12-09", "2026-12-10", 2, 10, "PASS", "{}", "p/ev.json", _h64("a")],
            "expected_return_shadow_evaluation_packets", "evaluation_id",
        )
        self._run_read_parity("learning:read:693100ab2110ef9d", ["coh-1"])
        self._run_write_parity(
            "learning:write:9e5bce04100ed35c",
            ["coh-ins", "target-v1", "score-v2", _h64("s"), 4, "p/man.json", _h64("m"), "d1_full_v1", None, None],
            "active8_oof_cohorts", "cohort_id",
        )
        self._run_write_parity(
            "learning:write:ec5b2bf67adebe9c",
            ["coh-1", "f1", "2026-12-10", 101, "2330", "TWSE", "lgbm", 0.5, 0.8, 0.04, "2026-12-17", "v1", _h64("a"), "2026-01-01", "2026-11-30", "2026-12-01", "2026-12-15", "target-v1", "score-v2"],
            "active8_oof_predictions", "cohort_id, fold_id, prediction_date, symbol, model_name",
        )
        self._run_write_parity(
            "learning:write:7bc2e5798bd7d4f0",
            ["coh-1", "f1", "coh-1", _h64("m"), "lgbm", "p/f1.bin", _h64("f"), 10, 1, "2026-01-01", "2026-11-30", "2026-12-01", "2026-12-15", "target-v1", "score-v2"],
            "active8_oof_fold_artifacts", "cohort_id, fold_id, model_name",
        )
        self._run_write_parity(
            "learning:write:3543599144b767b8",
            ["coh-1", "f1", "2026-12-10", 101, "2330", "TWSE", "{}", 88.0, "{}", "{}", "{}", 0.01, "REFERENCE", "l4-v1", None, "2026-12-10", "2026-12-17", _h64("s"), "target-v1", _h64("m")],
            "allocator_ev_oof_snapshots", "cohort_id, fold_id, snapshot_date, symbol",
        )
        self._run_read_parity("learning:read:68532dcee03cc554", ["coh-0"], order_sensitive=False)
        self._run_read_parity("learning:read:630fbfe508c65d40", ["coh-1"] * 7)
        self._run_write_parity("learning:write:ca974289200bda19", [1, 1, "coh-1"], "active8_oof_cohorts", "cohort_id")
        self._run_write_parity("learning:write:732d842b0e2c77fc", [2, 2, "coh-1"], "active8_oof_cohorts", "cohort_id")

        # 4. allocator_ev_feature_snapshot_backfill.py (14)
        self._run_read_parity("market:read:02d05ed9bda278c9", ["2026-12-10"])
        self._run_read_parity("ops:read:259e47c0b925cd83", ["screener:2026-12-10:TW:production:market_screener"])
        self._run_read_parity("learning:read:718ab9b12454b2c5", ["2026-12-10", "2026-12-11"], order_sensitive=False)
        self._run_read_parity("core:read:ccb37f5df33b7906", ["2026-12-10"], order_sensitive=False)
        self._run_read_parity("learning:read:971e23b0d69915c2", ["2026-12-10", "2026-12-11", "2026-12-11"])
        self._run_write_parity(
            "learning:write:1472e0127f82afec",
            ["snap-run-1", "2026-12-10", "backfill_v1", "strict", 1, 1, 0, 0],
            "allocator_ev_snapshot_runs", "run_id",
        )
        self._run_write_parity(
            "learning:write:eb5bdc06dba857e0",
            ["snap-run-1", "2026-12-10", 101, "2330", "{}", 88.5, "{}", "{}", "{}", 0.01, "TWSE", "REFERENCE", "backfill_v1", "l4-v1", None, "strict", "2026-12-10", "2026-12-10T01:00:00Z", "coh-1", "native", _h64("s"), "target-v1", "snap-run-1"],
            "allocator_ev_feature_snapshot_staging", "run_id, stock_id",
        )
        self._run_read_parity("learning:read:82f841f39051df3f", ["snap-run-1"])
        self._run_write_parity(
            "learning:write:1b88f7bde9ba7299",
            ["snap-run-1", "2026-12-10", "backfill_v1"],
            "allocator_ev_feature_snapshots", "snapshot_date, stock_id, snapshot_source",
        )
        self._run_write_parity(
            "learning:write:23dfaacc2cce2227",
            ["2026-12-10", "backfill_v1", "snap-run-1", "snap-run-1", "2026-12-10", "backfill_v1", "snap-run-1"],
            "allocator_ev_feature_snapshots", "snapshot_date, stock_id, snapshot_source",
        )
        self._run_write_parity(
            "learning:write:cd0d4523fbbf3a72",
            [1, 1, "snap-run-1", "2026-12-10", "backfill_v1"],
            "allocator_ev_snapshot_runs", "run_id",
        )
        self._run_write_parity(
            "learning:write:87c2d6fa01483d95",
            ["snap-run-1"],
            "allocator_ev_feature_snapshot_staging", "run_id, stock_id",
            allow_empty=True,
        )
        self._run_read_parity("learning:read:e58c70ef1a8e55a5", ["snap-run-1"])
        # Fail run on a second run_id
        self._run_write_parity(
            "learning:write:1472e0127f82afec",
            ["snap-run-fail", "2026-12-10", "backfill_v1", "strict", 1, 0, 0, 1],
            "allocator_ev_snapshot_runs", "run_id",
        )
        self._run_write_parity(
            "learning:write:038b656c8f8891af",
            ["closure_mismatch", "snap-run-fail"],
            "allocator_ev_snapshot_runs", "run_id",
        )

        # 5. alpha_policy_search.py (1) — exercises case-insensitive LIKE/ILIKE ('ALPHA_CONTEXT' matches!)
        d1_aps, _ = self._run_read_parity("learning:read:9a66f2005aa99c07", [10])
        self.assertEqual(len(d1_aps), 2, "Case-insensitive LIKE/ILIKE must match both alpha_context and ALPHA_CONTEXT")

        # 6. model_pool_registry_view.py (3 + 1 variant)
        # Note: PRAGMA table_info returns 6 columns; PG counterpart returns `name` column matching PRAGMA's `name` list!
        d1_ti = [r["name"] for r in _fetch_dicts_sqlite(self.sconns["learning"], CATALOG_BY_KEY["system_meta:read:bdcd1dfdb969e16f"].d1_sql, ())]
        pg_ti = [r["name"] for r in _fetch_dicts_pg(self.pg_conn, CATALOG_BY_KEY["system_meta:read:bdcd1dfdb969e16f"].pg_sql, ())]
        self.assertEqual(d1_ti, pg_ti)
        self.assertNotIn("legacy_rowid", pg_ti)
        self.executed_keys.add("system_meta:read:bdcd1dfdb969e16f")

        self._run_read_parity("learning:read:fa986310d87287a1", [10])
        self._run_read_parity("b5_variant:model_pool_registry_view:where_model_name", ["l4_alpha_ev", 10])
        self._run_read_parity("learning:read:c630f7a2f07e0fda", ["art-1", "art-2"], order_sensitive=False)

        # 7. no_lookahead_audit.py (11)
        for key, params in (
            ("learning:read:ea7c7cb46edc3d6a", []),
            ("learning:read:e3dbe6bd973779f9", []),
            ("learning:read:149f9ff36c45ac49", []),
            ("learning:read:eef16fdac8a6ce45", []),
            ("market:read:7a2d5f8e9f7591ce", []),
            ("learning:read:7762fa4b74a55e93", []),
            ("learning:read:a45f4e7ab904f16a", []),
            ("learning:read:9b97fd8e40c03d3a", ["next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"]),
            ("learning:read:067b88d6e198b622", []),
            ("learning:read:239067edfbd1b8a0", []),
            ("learning:read:d89e69746cb0a292", []),
        ):
            self._run_read_parity(key, params)

        # 8. paired_nav_daily_candidates.py (1)
        self._run_read_parity("learning:read:5453f4f6ba620ff9", ["art-1", _h64("a")])

        # 9. retention_prediction_reads.py (3)
        self._run_read_parity("ops:read:042d1c23128ef157", ["retention_learning_lineage_v1_predictions", "retention-archive-v1", "2026-05-15", "2026-06-15"])
        self._run_read_parity("learning:read:5a0330b278dcf120", [-1000, ""])
        self._run_read_parity(
            "learning:read:9fb01f7de51e1ad7",
            [101, "ensemble"],
            aggregate_float_columns=("d_gross_profit", "d_gross_loss", "t_gross_profit", "t_gross_loss"),
        )

    def test_02_worker_files_part1_parity(self) -> None:
        # 10. active8NavBaseline.ts (2 + 1 variant)
        self._run_read_parity("learning:read:9d10e18bed03a5d7", [], order_sensitive=False)
        ens_row = _fetch_dicts_sqlite(self.sconns["learning"], "SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", ())[0]
        # Verify exact value 1 on both (D1 guard expression is unaliased; PG aliases `baseline_stable`)
        d1_f = _fetch_dicts_sqlite(self.sconns["learning"], CATALOG_BY_KEY["learning:read:72343a32d81fe7d1"].d1_sql, [json.dumps([ens_row])])
        pg_f = _fetch_dicts_pg(self.pg_conn, CATALOG_BY_KEY["learning:read:72343a32d81fe7d1"].pg_sql, [json.dumps([ens_row])])
        self.assertEqual(len(d1_f), 1)
        self.assertEqual(len(pg_f), 1)
        self.assertEqual(list(d1_f[0].values()), [1])
        self.assertEqual(list(pg_f[0].values()), [1])
        self.executed_keys.add("learning:read:72343a32d81fe7d1")
        # Multi-anchor variant
        d1_fm = _fetch_dicts_sqlite(self.sconns["learning"], CATALOG_BY_KEY["b5_variant:active8NavBaseline:multi_anchor"].d1_sql, [json.dumps([ens_row]), "m1", "m2"])
        pg_fm = _fetch_dicts_pg(self.pg_conn, CATALOG_BY_KEY["b5_variant:active8NavBaseline:multi_anchor"].pg_sql, [json.dumps([ens_row]), "m1", "m2"])
        self.assertEqual(len(d1_fm), 1)
        self.assertEqual(len(pg_fm), 1)
        self.assertEqual(list(d1_fm[0].values()), [1])
        self.assertEqual(list(pg_fm[0].values()), [1])
        self.executed_keys.add("b5_variant:active8NavBaseline:multi_anchor")

        # 11. canonicalSelectionLabels.ts (10 + 1 variant)
        self._run_read_parity(
            "learning:read:cb4346c9ea3d8404",
            ["2026-12-18", "v4", "v3", "v1", "2026-12-18", "price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4", 18],
            order_sensitive=False,
        )
        self._run_read_parity("learning:read:fe2d67b8e9099114", ["v4", "v3", "2026-12-10", "run-20261210"])
        self._run_read_parity("b5_variant:canonicalSelectionLabels:cursor_and_heads", ["v4", "v3", "2026-12-10", "run-20261210", "2300"], use_multi=True)
        self._run_read_parity("learning:read:2a59234eb4cd008f", [101, 102, "2026-12-10", "2026-12-10", "v1"], order_sensitive=False)
        self._run_read_parity("learning:read:49eabb67bdbc991c", [101, 102, "2026-12-10", "2026-12-10", "v1"], order_sensitive=False)
        self._run_write_parity(
            "learning:write:ed681462d56265e2",
            ["2026-12-10", "2330", "canonical-strategy-selection-label-v4", "run-20261210", "TWSE", "Semiconductors", "2026-12-11", "2026-12-17", "2026-12-17", 100.0, 106.0, 1.0, 1.0, 0.06, 18.0, 0.0582, 0.01, "market", 0.0482, 0.95, "price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4", "v4"],
            "canonical_selection_labels_v4", "signal_date, symbol, producer_run_id",
        )
        self._run_write_parity(
            "learning:write:15a7cf0a244f75e9",
            ["2026-12-10", "2317", "run-20261210", "price_horizon_delisted", "2026-12-18"],
            "canonical_selection_label_rejections_v4", "signal_date, symbol, producer_run_id, reason_code",
        )
        self._run_write_parity("learning:write:561ece2b53215ef6", ["2026-12-10", "2317", "run-20261210"], "canonical_selection_label_rejections_v4", "signal_date, symbol", allow_empty=True)
        self._run_write_parity(
            "learning:write:15a7cf0a244f75e9",
            ["2026-12-10", "2317", "run-20261210", "price_horizon_delisted", "2026-12-18"],
            "canonical_selection_label_rejections_v4", "signal_date, symbol, producer_run_id, reason_code",
        )
        self._run_write_parity("learning:write:60b330cf7b871cb6", ["2026-12-10", "2317", "run-20261210"], "canonical_selection_label_rejections_v4", "signal_date, symbol", allow_empty=True)
        self._run_write_parity("learning:write:c83558e719ae800d", ["2026-12-10", "9999", "run-20261210"], "canonical_selection_labels_v4", "signal_date, symbol")
        self._run_write_parity(
            "learning:write:5d5f0a42240cda65",
            ["sel-lbl-run-1", "2026-12-18", 2, 1, 0, 1],
            "canonical_selection_label_runs_v4", "run_id",
        )

        # 12. dataDomainControlRevision.ts (4)
        self._run_write_parity("learning:write:239b63180c8fe45c", ["model_champion_pointers"], "data_domain_control_revisions", "table_name")
        self._run_read_parity("learning:read:4d2231d15b612fce", [])
        self._run_read_parity("learning:read:d7763a63eb338961", ["model_artifact_registry"])
        # system_meta trigger verification query (12 triggers)
        expected_trigger_names = sorted(
            f"trg_{t}_revision_{op}"
            for t in ("model_artifact_registry", "expected_return_artifact_payloads", "model_champion_history", "model_champion_pointers")
            for op in ("insert", "update", "delete")
        )
        d1_trgs = _fetch_dicts_sqlite(self.sconns["learning"], CATALOG_BY_KEY["system_meta:read:f885d78877281ca4"].d1_sql, expected_trigger_names)
        pg_trgs = _fetch_dicts_pg(self.pg_conn, CATALOG_BY_KEY["system_meta:read:f885d78877281ca4"].pg_sql, expected_trigger_names)
        self.assertEqual([r["name"] for r in d1_trgs], expected_trigger_names)
        self.assertEqual([r["name"] for r in pg_trgs], expected_trigger_names)
        for r in pg_trgs:
            self.assertRegex(r["sql"], r"INSERT\s+INTO\s+(?:\"?learning\"?\.)?\"?data_domain_control_revisions\"?")
        self.executed_keys.add("system_meta:read:f885d78877281ca4")

        # 13. expectedReturnControlTableSemanticValidation.ts (1 + 1 variant)
        self._run_read_parity("learning:read:31b075c0a1d234cb", ["art-1", "art-2"])
        self._run_read_parity("b5_variant:expectedReturnControlTableSemanticValidation:payloads", ["art-1", "art-2"])

        # 14. observabilityEvents.ts (8 + 3 variants)
        self._run_read_parity("learning:read:4b677edda6bce551", [])
        self._run_read_parity("learning:read:4fc722c6f188ad4a", ["2026-12-10"])
        self._run_read_parity("learning:read:c29710ce153ea626", ["2026-12-10"])
        self._run_read_parity("learning:read:f41303a6d586a685", ["2026-12-10"])
        self._run_read_parity("ops:read:1cb9d1a164252910", [50])
        self._run_read_parity("b5_variant:observabilityEvents:audit_all_filters", ["2026-12-10", "warn", "scheduler", 50])
        self._run_read_parity("b5_variant:observabilityEvents:audit_domain_only", ["scheduler", 50])
        # Tied created_at across severities: SQLite returns severity ASC first, and LIMIT cuts by that order.
        _seed_dual(self.sconns, self.pg_conn, "ops", "observability_events", [
            {
                "id": 100 + i, "event_id": f"ev-tie-{i}", "date": "2026-12-08", "severity": sev, "domain": "scheduler",
                "source": "s", "status": "st", "title": "t", "summary": "x", "owner": "o", "impact": "i",
                "next_action": "n", "evidence": "{}", "created_at": "2026-12-08 10:00:00",
            }
            for i, sev in enumerate(("warn", "ok", "error", "warn", "info", "error"))
        ])
        d1_tie, pg_tie = self._run_read_parity("b5_variant:observabilityEvents:audit_date_only", ["2026-12-08", 4])
        self.assertEqual([r["event_id"] for r in pg_tie], ["ev-tie-2", "ev-tie-5", "ev-tie-4", "ev-tie-1"])
        self.assertEqual([r["event_id"] for r in d1_tie], [r["event_id"] for r in pg_tie])
        self._run_read_parity("ops:read:e8a3f52ac9ced33a", ["ev-1", "ev-2", 50])
        self._run_read_parity("ops:read:86f5fe4107716874", ["ev-1", "2026-12-10", "warn", "running", "s1"])
        self._run_write_parity(
            "ops:write:13a2a6471837633c",
            ["ev-3", "2026-12-10", "info", "scheduler", "s", "ok", "t3", "s3", "Worker", "i3", "n3", "{}", "2026-12-10 11:00:00"],
            "observability_events", "event_id",
            ignore_columns=("id",),
        )

        # 15. opbIndependentReplay.ts (3)
        self._run_read_parity("learning:read:ec87a8f2a11096bb", ["2026-12-10", _h64("a")])
        self._run_read_parity("learning:read:6d92e1e1eb11c578", ["2026-12-10"])
        self._run_read_parity("learning:read:be8addd55914d987", ["2026-12-10"])

        # 16. parameterCandidateRegistry.ts (9)
        self._run_write_parity(
            "learning:write:4373e4ff5dcd64a0",
            ["cand-1", "test_ev", "{}"],
            "parameter_candidate_events", "candidate_id, event_type",
            ignore_columns=("id", "created_at"),
        )
        self._run_write_parity(
            "learning:write:49d4501615b773e1",
            ["cand-3", "optuna", "h3", "sb-3", "weekly", "r3", "SHADOW_COLLECTING", "{}"],
            "parameter_candidate_registry", "candidate_id",
        )
        self._run_read_parity("learning:read:1d855d2a8df999b8", ["cand-3"])
        self._run_write_parity(
            "learning:write:2538d3737ca8700b",
            ["cand-2", "SHADOW_COLLECTING", None, None, "candidate_specific_validation", "PASS", '{"decision":"PASS"}', "pkt-2"],
            "parameter_candidate_evidence", "candidate_id, evidence_type",
            ignore_columns=("id", "created_at"),
        )
        self._run_write_parity(
            "learning:write:9dfca58214b0d562",
            ["PROMOTION_READY", '{"decision":"PASS"}', "pkt-2", "cand-2"],
            "parameter_candidate_registry", "candidate_id",
        )
        self._run_write_parity(
            "learning:write:1b0e4191397f299a",
            ["cand-2", "candidate_evidence_recorded", "{}"],
            "parameter_candidate_events", "candidate_id, event_type",
            ignore_columns=("id", "created_at"),
        )
        self._run_read_parity("learning:read:fd93f22dee6af349", ["cand-2"])
        self._run_read_parity("learning:read:de7bfb5f93a99f01", ["pkt-2"])
        self._run_write_parity(
            "learning:write:11dedc350775b3dd",
            ["cand-2", "pkt-2"],
            "parameter_candidate_registry", "candidate_id",
        )

        # 17. pointerChangeAlert.ts (3)
        self._run_read_parity("learning:read:9f7849eeaffb8bec", ["-14 days", "-14 days"], order_sensitive=False)
        self._run_read_parity("learning:read:00030c4109ff5128", ["-14 days"], order_sensitive=False)
        self._run_read_parity("ops:read:034b29dbed414150", ["pointer-change", "pointer changed: ensemble -> a1 (v1) at 2026-12-26 00:00:00"])

        # 18. postVerifyMetricEvidence.ts (2)
        self._run_read_parity("learning:read:bb504d640cda16b1", ["cal-1"])
        self._run_read_parity("learning:read:e25e56f380d44784", ["cal-1"])

        # 19. s12ReplayStatusHistory.ts (1)
        self._run_read_parity("learning:read:5f18e2ba595236a9", [18, 18, "2026-12-10", "2026-12-10", "s12_v3"])

        # 20. shadowEvidenceClocks.ts (4)
        self._run_read_parity("learning:read:4ed162d983bd415a", ["route-v2"])
        self._run_read_parity("learning:read:886454eaaaa452e6", ["route-v2"])
        self._run_read_parity("core:read:07baddbf0b1973cf", [], json_columns=("evidence",))
        self._run_read_parity("paper:read:a4b9fa7e8f60ec24", [])

        # 21. strategyAbRecommendations.ts (4)
        self._run_read_parity("learning:read:516357bab865b882", ["2026-12-10"])
        self._run_read_parity("paper:read:2c4872231ab2db72", ["2026-12-10"])
        self._run_read_parity("learning:read:50342ca3f464873a", ["2026-12-10"])
        self._run_read_parity("learning:read:0aa92a2ffc50b600", ["2026-12-10", "pair-2"])

        # 22. strategyLabelMatrixRunSummary.ts (3)
        self._run_read_parity("learning:read:3752a079933103d8", ["matrix-run-summary-v1|strategy-threshold-margin-affinity-v2", "run-20261210", "2026-12-10"])
        self._run_write_parity("learning:write:bfd330dd56da0a43", ["run-20261210", "2026-12-10"], "strategy_label_matrix_runs_v4", "producer_run_id")
        self._run_write_parity(
            "learning:write:736b9ce1e6dcab4b",
            ["strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2", "run-20261210", "2026-12-10"],
            "strategy_label_matrix_runs_v4", "producer_run_id",
        )
        # The form selectionReferenceEvidence.ts really calls: only the attempt that owns the run may refresh it.
        for conn, prefix, ph in ((self.sconns["learning"], "", "?"), (self.pg_conn, "learning.", "%s")):
            conn.execute(
                f"UPDATE {prefix}strategy_label_matrix_runs_v4 SET promotion_attempt_id={ph}, payload_checksum={ph}, "
                f"summary_version=NULL WHERE producer_run_id={ph}", ("att-1", _h64("p"), "run-20261210"),
            )
            conn.commit()
        # One cell per counting condition, so each of the seven counts differs from its neighbours.
        cell = {
            "signal_date": "2026-12-10", "producer_run_id": "run-20261210", "strategy_id": "strat-a", "strategy_version": "v1",
            "strategy_status": "active", "alpha_bucket": "high", "family_id": "fam-1", "production_owner": 1, "strategy_hit": 1,
            "evaluable": 1, "weak_label": 0, "affinity": 0.8, "affinity_evidence_count": 5, "position_weight": 0.2,
            "challenger_affinity_version": "strategy-threshold-margin-affinity-v2", "overlap": 0,
            "labeler_version": "strategy-labeler-v4-neutral-sentiment-v1", "strategy_registry_checksum": _h64("r"),
            "reference_contract_version": "v4",
        }
        _seed_dual(self.sconns, self.pg_conn, "learning", "strategy_label_matrix_v4", [
            {**cell, "symbol": "9001", "affinity_evidence_count": 0},
            {**cell, "symbol": "9002", "evaluable": 0},
            {**cell, "symbol": "9003", "strategy_hit": 0},
            {**cell, "symbol": "9004", "strategy_registry_checksum": _h64("other")},
            {**cell, "symbol": "9005", "challenger_affinity_version": None},
        ])
        for attempt, refreshed in (("att-other", False), ("att-1", True)):
            self._run_write_parity(
                "b5_variant:strategyLabelMatrixRunSummary:refresh_attempt",
                ["strategy-threshold-margin-affinity-v2", "strategy-threshold-margin-affinity-v2", "matrix-run-summary-v1|strategy-threshold-margin-affinity-v2", "run-20261210", "2026-12-10", attempt, _h64("p")],
                "strategy_label_matrix_runs_v4", "producer_run_id",
            )
            row = _fetch_dicts_pg(self.pg_conn, "SELECT summary_version FROM learning.strategy_label_matrix_runs_v4 WHERE producer_run_id = $1", ["run-20261210"])[0]
            self.assertEqual(row["summary_version"] is not None, refreshed)
        counts = _fetch_cols_rows_pg(
            self.pg_conn,
            "SELECT summary_matrix_rows, summary_contract_rows, summary_evaluable_rows, summary_matched_rows, "
            "summary_threshold_evidence_rows, summary_challenger_projection_rows, summary_projected_threshold_rows "
            "FROM learning.strategy_label_matrix_runs_v4 WHERE producer_run_id = $1", ["run-20261210"],
        )[1][0]
        self.assertEqual(tuple(counts), (6, 5, 5, 4, 3, 5, 2))

    def test_03_worker_files_part2_parity(self) -> None:
        # 23. strategyMarginalEdgeV4.ts (27) — exercises case-insensitive NOT LIKE / NOT ILIKE ('S12_exec' excluded!)
        self._run_read_parity(
            "learning:read:f5f1c81e969c5ca4",
            ["2026-12-01", "2026-12-15", "strategy-labeler-v4-neutral-sentiment-v1", "strategy-labeler-v3-regime-veto-counterfactual-v1", "strategy-labeler-v2-revenue-pit-fuse-v1", "strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1"],
            order_sensitive=False,
        )
        d1_eo, _ = self._run_read_parity("learning:read:3e19f7277cd92d28", [], order_sensitive=False)
        self.assertNotIn("strat-s12", {r["strategy_id"] for r in d1_eo}, "NOT LIKE/NOT ILIKE must exclude S12_exec")
        self._run_read_parity("learning:read:b566dc998796e5aa", ["2026-12-10", "run-20261210", "2026-12-18", "strategy-labeler-v4-neutral-sentiment-v1", "", "run-20261210", "", "", 50])
        self._run_read_parity("learning:read:8f43222ecfe6757e", [])
        self._run_read_parity("learning:read:87cbc9843dff5987", [])
        self._run_read_parity("learning:read:88a03ec24a6935f0", ["me-run-0", "strategy-marginal-edge-v7", "strategy-marginal-edge-v6"], order_sensitive=False)
        self._run_read_parity("learning:read:19d594fdb94be2b4", [])
        self._run_read_parity("learning:read:68e7edf92326251a", ["me-run-0"])
        self._run_read_parity("learning:read:f908db0b40f357c8", ["me-run-0"])
        self._run_read_parity("learning:read:48827febe9fd25f7", ["me-run-0"])
        self._run_read_parity("learning:read:60785aa846fd22ee", ["me-run-0"])
        self._run_read_parity("learning:read:4719382a3fe50332", ["me-run-0"])
        self._run_write_parity(
            "learning:write:8bea6b1eb602af86",
            ["me-run-1", "2026-12-10", "shadow", 2, 1, 20, "{}"],
            "strategy_marginal_edge_runs_v4", "run_id",
        )
        self._run_write_parity(
            "learning:write:4ff3a68f826c43f6",
            ["me-run-1", "2026-12-10", "strat-b", "v1", "strategy-marginal-edge-v7", 20, 40, 0.02, 0.01, 0.6, 0.03, 1, 0.7, "{}"],
            "strategy_marginal_edge_v4", "run_id, strategy_id, strategy_version",
        )
        self._run_write_parity(
            "learning:write:e512d08a9901ea83",
            ["me-run-1", "2026-12-10", 0.02, 0.03, 0.01, 0.02, 0.01],
            "strategy_marginal_edge_dates_v4", "run_id, signal_date",
        )
        self._run_write_parity(
            "learning:write:e15c009e5b9cc2d5",
            ["dec-1", "me-run-1", "2026-12-10", "fam-1", "strat-b", "v1", "strat-a", "v1", "accepted", 20, 0.01, 0.005, 0.03, 0.05, 0.06, 0.2, 0.2, 0.4, "{}"],
            "strategy_replacement_decisions_v5", "decision_id",
        )
        # Atomic one-in-one-out cutover sequence
        self._run_write_parity(
            "learning:write:fd04235fa4a2ca54",
            ["guard-pre-1", "me-run-1", "strat-b", "v1", "strat-a", "v1", "{}"],
            "strategy_replacement_cutover_guards_v5", "guard_id",
        )
        self._run_write_parity("learning:write:3e3160e74fc553cd", ["strat-b", "v1"], "strategy_spec_registry", "strategy_id, version")
        self._run_write_parity("learning:write:f702a957a5e430e2", ["strat-a", "v1"], "strategy_spec_registry", "strategy_id, version")
        self._run_write_parity(
            "learning:write:605ad1a6bce9a6ba",
            ["guard-post-1", "me-run-1", "strat-b", "v1", "strat-a", "v1", "{}"],
            "strategy_replacement_cutover_guards_v5", "guard_id",
        )
        self._run_write_parity(
            "learning:write:14d273ef0c9cac62",
            ["guard-port-1", "me-run-1", 2, "{}"],
            "strategy_replacement_cutover_guards_v5", "guard_id",
        )
        self._run_write_parity("learning:write:60e630fbe4e5598d", ["me-run-1", "me-run-0"], "strategy_marginal_edge_head_v4", "owner_key")
        self._run_write_parity(
            "ops:write:8ef28618be5e87a3",
            ["strategy-edge-v7-promotion:me-run-1", "2026-12-10", "replacements=strat-b|v1->strat-a|v1", "{}", "strategy-edge-v7-promotion:me-run-1", "2026-12-10"],
            "observability_events", "event_id",
            domain="ops",
            ignore_columns=("id", "created_at"),
        )
        self._run_write_parity("learning:write:12cd5e644ed1199f", ["me-run-1"], "strategy_marginal_edge_runs_v4", "run_id")
        self._run_write_parity("learning:write:533eefac015bbc7e", ["test_err", "me-run-0"], "strategy_marginal_edge_runs_v4", "run_id")
        self._run_read_parity("learning:read:7b6ba77bf3d9b9d9", [])
        self._run_read_parity("learning:read:b87d9bd1098f4750", ["me-run-1"], order_sensitive=False)

        # 24. strategyMetricSnapshots.ts (5 + 1 variant)
        self._run_read_parity("learning:read:0a8ce918fc1d4ac2", ["2026-12-09", "def-v1", "authority_bridge", "daily:2026-12-09"])
        self._run_read_parity("learning:read:3ce469f5d899cd77", ["ms-v2-1"])
        self._run_write_parity(
            "learning:write:3aa25d5859cf29dd",
            ["ms-v2-2", "2026-12-10", "def-v1", "authority_bridge", "daily:2026-12-10", "worker", 1, 20, 1, 1, _h64("9")],
            "strategy_evidence_metric_snapshot_runs_v2", "snapshot_run_id",
        )
        self._run_write_parity(
            "learning:write:8e51704bc531ac54",
            ["ms-v2-2", 0, json.dumps({"strategy_id": "strat-b", "strategy_version": "v1", "strategy_status": "active", "alpha_bucket": "high", "primary_horizon_days": 5, "metric_name": "mean_return", "metric_value": 0.05, "metric_status": "ready", "sample_count": 20, "mature_dates": 8, "date_start": "2026-12-01", "date_end": "2026-12-10", "outcome_as_of_date": "2026-12-10", "definition_version": "def-v1", "evidence_json": "{}"}), "ms-v2-2", _h64("9")],
            "strategy_evidence_metric_snapshot_rows_v2", "snapshot_run_id, row_index",
        )
        self._run_read_parity("learning:read:754dbebd44a504e0", ["2026-12-11", "2026-12-11"])
        self._run_read_parity("b5_variant:strategyMetricSnapshots:before_publication", ["2026-12-11", "2026-12-11 23:59:59"])

        # 25. strategyMultiHorizonOutcomes.ts (6 + 3 variants)
        d1_cr, _ = self._run_read_parity("ops:read:37f5b8f285db2da0", ["2026-12-10", "2026-12-11"], order_sensitive=False)
        self.assertEqual(len(d1_cr), 2, "Case-insensitive LIKE/ILIKE must match both screener: and SCREENER:")
        self._run_read_parity("b5_variant:strategyMultiHorizonOutcomes:canonical_ids_no_start", ["2026-12-11"], order_sensitive=False)
        self._run_read_parity("learning:read:d7b10436156d2fd5", ["2026-12-11", "v4", "v3", "", "", "", "2026-12-01"])
        self._run_read_parity("b5_variant:strategyMultiHorizonOutcomes:list_refs_no_start", ["2026-12-11", "v4", "v3", "", "", ""])
        self._run_read_parity("learning:read:54a5929f5f421086", [5, 101, 102, "2026-12-10", "2026-12-10", "v2"], order_sensitive=False)
        self._run_read_parity("learning:read:1d47d8ac9a7853c8", ["2026-12-10", "2026-12-11", 5, "canonical-strategy-selection-outcome-v1"], order_sensitive=False)
        outcome_payload = [[
            "2026-12-10", "2330", "run-20261210", 5, "canonical-strategy-selection-outcome-v1",
            "TWSE", "Semiconductors", "2026-12-11", "2026-12-17", "2026-12-17",
            0.05, 18.0, 0.0482, 0.01, "market", 0.0382, 0.9, "price_horizon_labels_v2:finlab_primary_canonical_mirror", "v4",
        ]]
        self._run_write_parity(
            "learning:write:f3344643dc43fe92",
            [json.dumps(outcome_payload)],
            "canonical_selection_outcomes_v1", "signal_date, symbol, producer_run_id, horizon_days",
        )
        # Retire rejected 2317 (exercises RIGHT(MAX(artifact_id), 10) vs SQLite substr(..., -10)!)
        self._run_write_parity(
            "learning:write:d8186c05fdef1a58",
            ["2026-12-10", "2317", "run-20261210", 5, "canonical-strategy-selection-outcome-v1", 102, "2026-12-10", 5, "v2", "2026-12-18", 102, "2026-12-10", 5, "v2"],
            "canonical_selection_outcomes_v1", "signal_date, symbol, producer_run_id, horizon_days",
        )
        self._run_write_parity(
            "b5_variant:strategyMultiHorizonOutcomes:retire_2_no_floor",
            [
                "2026-12-10", "9998", "run-20261210", 5, "canonical-strategy-selection-outcome-v1", 102, "2026-12-10", 5, "v2", "2026-12-18", 102, "2026-12-10", 5, "v2",
                "2026-12-10", "9999", "run-20261210", 5, "canonical-strategy-selection-outcome-v1", 102, "2026-12-10", 5, "v2", "2026-12-18", 102, "2026-12-10", 5, "v2",
            ],
            "canonical_selection_outcomes_v1", "signal_date, symbol, producer_run_id, horizon_days",
        )

        # 26. adminConfigLifecycleRoutes.ts (8)
        self._run_write_parity("learning:write:b607db5d251d8b80", ["2026-12-10", "challenger_set", "optuna", "h2", "{}"], "config_lifecycle_events", "event_type, challenger_hash", ignore_columns=("id", "created_at"))
        self._run_write_parity("learning:write:fadbd9e891260695", ["2026-12-10", "retire", "optuna", "h2", "{}"], "config_lifecycle_events", "event_type, challenger_hash", ignore_columns=("id", "created_at"))
        self._run_read_parity("learning:read:4d0c9a38e8a934e7", [])
        self._run_read_parity("learning:read:87222ccc420b9c3c", [10])
        self._run_write_parity("learning:write:6b0209840b80804f", ['{"stage":"eval"}', '{"ok":true}', "2026-12-11T00:00:00Z"], "config_lifecycle_state", "id")
        self._run_write_parity("learning:write:d85a7747163b289e", ["2026-12-11", "eval_done", "optuna", "h1", "h2", 0.1, 0.02, -0.01, "{}"], "config_lifecycle_events", "event_type, challenger_hash", ignore_columns=("id", "created_at"))
        self._run_write_parity("learning:write:6d69caf018fe0a55", ["2026-12-11", "promote", "optuna", "h2", "{}"], "config_lifecycle_events", "event_type, challenger_hash", ignore_columns=("id", "created_at"))
        self._run_read_parity("learning:read:503a81e4f24a6677", [10], ignore_columns=("id", "created_at"))

    def test_04_tie_breakers_under_enable_indexscan_off_and_mutation_red(self) -> None:
        """Tied-row determinism under heap ctid perturbation (UPDATE) +
        `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;` + mutation RED.
        """
        # Perturb heap order (ctid) of tied rows on PG16 without changing key values!
        with self.pg_conn.cursor() as cur:
            # Perturb row 2 so its ctid moves AFTER row 1 on l4_opb_arm_replay_runs_v1 (tied finished_at!)
            # Table has append-only immutability trigger; temporarily disable USER trigger to perturb physical ctid only.
            cur.execute("ALTER TABLE learning.l4_opb_arm_replay_runs_v1 DISABLE TRIGGER USER")
            cur.execute("UPDATE learning.l4_opb_arm_replay_runs_v1 SET progress = progress WHERE execution_id = 'ex-2'")
            cur.execute("ALTER TABLE learning.l4_opb_arm_replay_runs_v1 ENABLE TRIGGER USER")
            # Perturb row 1 on observability_events (tied created_at!)
            cur.execute("UPDATE ops.observability_events SET title = title WHERE event_id = 'ev-1'")
            # Perturb row 1 on predictions (tied generated_at!)
            cur.execute("UPDATE learning.predictions SET horizon = horizon WHERE id = 1")
            # Perturb row 1 on model_artifact_registry (tied updated_at & created_at!)
            cur.execute("UPDATE learning.model_artifact_registry SET version = version WHERE artifact_id = 'art-1'")
            # Perturb row 1 on parameter_candidate_registry (tied updated_at!)
            cur.execute("UPDATE learning.parameter_candidate_registry SET cadence = cadence WHERE candidate_id = 'cand-1'")
            # Perturb row 1 on daily_recommendations (tied date & rank!)
            cur.execute("UPDATE core.daily_recommendations SET reason = reason WHERE id = 1")
            # Perturb row 1 on l4_portfolio_plans_v1 (tied signal_date!)
            cur.execute("UPDATE paper.l4_portfolio_plans_v1 SET activated = activated WHERE plan_id = 'plan-1'")
        self.pg_conn.commit()

        tie_cases: list[tuple[str, Sequence[Any], str]] = [
            ("learning:read:ec87a8f2a11096bb", ["2026-12-10", _h64("a")], ", legacy_rowid DESC"),
            ("learning:read:6d92e1e1eb11c578", ["2026-12-10"], ", legacy_rowid DESC"),
            ("ops:read:1cb9d1a164252910", [50], ", id ASC"),
            ("b5_variant:observabilityEvents:audit_domain_only", ["scheduler", 50], ", id ASC"),
            ("learning:read:9a66f2005aa99c07", [10], ",\n          verified_at ASC NULLS FIRST,\n          prediction_date ASC NULLS FIRST,\n          id ASC"),
            ("learning:read:fa986310d87287a1", [10], ",\n          legacy_rowid ASC"),
            ("learning:read:87222ccc420b9c3c", [10], ", legacy_rowid ASC"),
            ("core:read:07baddbf0b1973cf", [], ", id ASC"),
            ("paper:read:2c4872231ab2db72", ["2026-12-10"], "ORDER BY legacy_rowid DESC"),
        ]
        for key, params, tie_token in tie_cases:
            item = CATALOG_BY_KEY[key]
            jcols = ("evidence",) if key == "core:read:07baddbf0b1973cf" else ()
            d1_cols, d1_rows = _fetch_cols_rows_sqlite(self.sconns[item.domain], item.d1_sql, params)
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                _pg_exec_dollar_sql(cur, item.pg_sql, params)
                pg_cols = [d.name for d in cur.description]
                pg_rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            res = compare_result_sets(key, d1_cols, d1_rows, pg_cols, pg_rows, ordered=True, json_columns=jcols)
            self.assertTrue(res.ok, f"Tie-breaker failed under seqscan + ctid perturbation for {key}: {res.diffs}")

            # Mutation RED: removing or reversing the tie-breaker MUST change result under seqscan + ctid perturbation
            if tie_token == "ORDER BY legacy_rowid DESC":
                mutated_pg = item.pg_sql.replace("ORDER BY legacy_rowid DESC", "ORDER BY legacy_rowid ASC")
            else:
                self.assertIn(tie_token, item.pg_sql, f"Expected tie token {tie_token!r} in {key}")
                mutated_pg = item.pg_sql.replace(tie_token, "")
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                _pg_exec_dollar_sql(cur, mutated_pg, params)
                mut_cols = [d.name for d in cur.description]
                mut_rows = [tuple(r) for r in cur.fetchall()]
            self.pg_conn.commit()
            mut_res = compare_result_sets(f"{key}:mut", d1_cols, d1_rows, mut_cols, mut_rows, ordered=True, json_columns=jcols)
            self.assertFalse(
                mut_res.ok,
                f"Mutation RED failed: dropping tie-breaker on {key} still matched SQLite despite heap perturbation!",
            )

    def _run_two_conn_advisory_race(
        self,
        *,
        label: str,
        timeout_sql: str,
        lock_a_sql: str,
        lock_a_params: Sequence[Any],
        lock_b_sql: str,
        lock_b_params: Sequence[Any],
        row_lock_sql: str | None = None,
        row_lock_params: Sequence[Any] = (),
        write_sql: str | None = None,
        write_params: Sequence[Any] = (),
    ) -> None:
        """Prove two concurrent PG16 connections serialize in BOTH orderings (A->B and B->A)
        using REAL production PG constants, AND prove lock-drop fails RED (no blocking without lock).
        """
        for ordering, (first_sql, first_p, second_sql, second_p) in (
            ("A->B", (lock_a_sql, lock_a_params, lock_b_sql, lock_b_params)),
            ("B->A", (lock_b_sql, lock_b_params, lock_a_sql, lock_a_params)),
        ):
            c1 = self.psycopg.connect(self.pg_dsn, autocommit=False)
            c2 = self.psycopg.connect(self.pg_dsn, autocommit=False)
            try:
                with c1.cursor() as cur1:
                    cur1.execute(timeout_sql)
                    _pg_exec_dollar_sql(cur1, first_sql, first_p)
                    if row_lock_sql:
                        _pg_exec_dollar_sql(cur1, row_lock_sql, row_lock_params)
                    if write_sql:
                        _pg_exec_dollar_sql(cur1, write_sql, write_params)

                blocked = threading.Event()
                finished = threading.Event()
                err_box: list[BaseException] = []

                def worker() -> None:
                    try:
                        with c2.cursor() as cur2:
                            cur2.execute("SET LOCAL lock_timeout = '3s'")
                            blocked.set()
                            _pg_exec_dollar_sql(cur2, second_sql, second_p)
                        c2.rollback()
                    except BaseException as exc:  # noqa: BLE001
                        err_box.append(exc)
                    finally:
                        finished.set()

                t = threading.Thread(target=worker, daemon=True)
                t.start()
                self.assertTrue(blocked.wait(2.0), f"{label} ({ordering}): conn2 failed to start")
                time.sleep(0.15)
                self.assertFalse(finished.is_set(), f"{label} ({ordering}): conn2 did NOT block on shared advisory lock!")
                c1.rollback()
                t.join(timeout=3.0)
                self.assertTrue(finished.is_set(), f"{label} ({ordering}): conn2 did not wake after conn1 released lock")
                self.assertEqual(err_box, [], f"{label} ({ordering}): unexpected error {err_box}")
            finally:
                c1.rollback()
                c2.rollback()
                c1.close()
                c2.close()

        # Lock-drop: conn1 holds the same row locks and writes but NOT the advisory lock -> conn2 must not wait.
        # So the waiting asserted above comes from the advisory lock.
        c1 = self.psycopg.connect(self.pg_dsn, autocommit=False)
        c2 = self.psycopg.connect(self.pg_dsn, autocommit=False)
        try:
            with c1.cursor() as cur1:
                cur1.execute(timeout_sql)
                if row_lock_sql:
                    _pg_exec_dollar_sql(cur1, row_lock_sql, row_lock_params)
                if write_sql:
                    _pg_exec_dollar_sql(cur1, write_sql, write_params)
            with c2.cursor() as cur2:
                cur2.execute("SET LOCAL lock_timeout = '1s'")
                _pg_exec_dollar_sql(cur2, lock_b_sql, lock_b_params)
        finally:
            c1.rollback()
            c2.rollback()
            c1.close()
            c2.close()

    def test_05_two_conn_pg16_races_all_8_lock_groups_and_mutation_red(self) -> None:
        # 1. CRITICAL CROSS-BATCH RACE: `strategyMarginalEdgeV4.ts` vs PR #930 (`954-b2`, `learning:nav_adoption`)
        pr930_nav_lock = "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"
        sme_locks = LOCKS["strategyMarginalEdgeV4.ts"]
        self.assertEqual(sme_locks["STRATEGY_MARGINAL_EDGE_LOCK_NAV_ADOPTION_PG_SQL"], pr930_nav_lock)
        self._run_two_conn_advisory_race(
            label="cross-batch learning:nav_adoption (strategyMarginalEdgeV4 <-> PR #930)",
            timeout_sql=sme_locks["STRATEGY_MARGINAL_EDGE_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=sme_locks["STRATEGY_MARGINAL_EDGE_LOCK_NAV_ADOPTION_PG_SQL"],
            lock_a_params=(),
            lock_b_sql=pr930_nav_lock,
            lock_b_params=(),
            row_lock_sql=sme_locks["STRATEGY_MARGINAL_EDGE_ROW_LOCK_SPEC_PAIR_PG_SQL"],
            row_lock_params=("strat-a", "v1", "strat-b", "v1"),
            write_sql=CATALOG_BY_KEY["learning:write:3e3160e74fc553cd"].pg_sql,
            write_params=("strat-a", "v1"),
        )

        # 2. CROSS-BATCH RACE: `strategyLabelMatrixRunSummary.ts` vs PR #937 (`954-b3`, `learning:selection_evidence_run:<producer_run_id>`)
        pr937_sel_lock = "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))"
        lmrs_locks = LOCKS["strategyLabelMatrixRunSummary.ts"]
        self.assertEqual(lmrs_locks["MATRIX_RUN_SUMMARY_ADVISORY_LOCK_PG_SQL"], pr937_sel_lock)
        self._run_two_conn_advisory_race(
            label="cross-batch learning:selection_evidence_run (strategyLabelMatrixRunSummary <-> PR #937)",
            timeout_sql=lmrs_locks["MATRIX_RUN_SUMMARY_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=lmrs_locks["MATRIX_RUN_SUMMARY_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=("run-20261210",),
            lock_b_sql=pr937_sel_lock,
            lock_b_params=("run-20261210",),
            row_lock_sql=lmrs_locks["MATRIX_RUN_SUMMARY_ROW_LOCK_HEADER_PG_SQL"],
            row_lock_params=("run-20261210", "2026-12-10"),
        )

        # 3. CROSS-BATCH RACE: `active8_oof_cohort_materializer.py` vs PR #937 (`954-b3`, `l4_oof_lifecycle.py`, `learning:active8_oof_cohort:<cohort_id>`)
        pr937_oof_lock = "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_oof_cohort:' || $1::text, 0))"
        mat_locks = LOCKS["active8_oof_cohort_materializer.py"]
        self.assertEqual(mat_locks["ACTIVE8_OOF_COHORT_ADVISORY_LOCK_PG_SQL"], pr937_oof_lock)
        self._run_two_conn_advisory_race(
            label="cross-batch learning:active8_oof_cohort (active8_oof_cohort_materializer <-> PR #937 l4_oof_lifecycle)",
            timeout_sql=mat_locks["ACTIVE8_OOF_COHORT_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=mat_locks["ACTIVE8_OOF_COHORT_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=("coh-1",),
            lock_b_sql=pr937_oof_lock,
            lock_b_params=("coh-1",),
            row_lock_sql=mat_locks["ACTIVE8_OOF_COHORT_ROW_LOCK_PG_SQL"],
            row_lock_params=("coh-1",),
        )

        # 4. `allocator_ev_feature_snapshot_backfill.py`
        bf_locks = LOCKS["allocator_ev_feature_snapshot_backfill.py"]
        self._run_two_conn_advisory_race(
            label="learning:allocator_ev_snapshot_publish",
            timeout_sql=bf_locks["ALLOCATOR_EV_SNAPSHOT_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=bf_locks["ALLOCATOR_EV_SNAPSHOT_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=("2026-12-10", "backfill_v1"),
            lock_b_sql=bf_locks["ALLOCATOR_EV_SNAPSHOT_ADVISORY_LOCK_PG_SQL"],
            lock_b_params=("2026-12-10", "backfill_v1"),
            row_lock_sql=bf_locks["ALLOCATOR_EV_SNAPSHOT_ROW_LOCK_RUNS_PG_SQL"],
            row_lock_params=("2026-12-10", "backfill_v1"),
        )

        # 5. `parameterCandidateRegistry.ts`
        pcr_locks = LOCKS["parameterCandidateRegistry.ts"]
        self._run_two_conn_advisory_race(
            label="learning:parameter_candidate",
            timeout_sql=pcr_locks["PARAMETER_CANDIDATE_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=pcr_locks["PARAMETER_CANDIDATE_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=("cand-1",),
            lock_b_sql=pcr_locks["PARAMETER_CANDIDATE_ADVISORY_LOCK_PG_SQL"],
            lock_b_params=("cand-1",),
            row_lock_sql=pcr_locks["PARAMETER_CANDIDATE_ROW_LOCK_REGISTRY_PG_SQL"],
            row_lock_params=("cand-1",),
        )

        # 6. `strategyMetricSnapshots.ts`
        sms_locks = LOCKS["strategyMetricSnapshots.ts"]
        self._run_two_conn_advisory_race(
            label="learning:strategy_metric_snapshot_v2",
            timeout_sql=sms_locks["STRATEGY_METRIC_SNAPSHOT_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=sms_locks["STRATEGY_METRIC_SNAPSHOT_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=("2026-12-10", "def-v1", "authority_bridge", "daily:2026-12-10"),
            lock_b_sql=sms_locks["STRATEGY_METRIC_SNAPSHOT_ADVISORY_LOCK_PG_SQL"],
            lock_b_params=("2026-12-10", "def-v1", "authority_bridge", "daily:2026-12-10"),
            row_lock_sql=sms_locks["STRATEGY_METRIC_SNAPSHOT_GUARD_LOCK_RUN_SHARE_PG_SQL"],
            row_lock_params=("ms-v2-2",),
        )

        # 7. `strategyMultiHorizonOutcomes.ts`
        smho_locks = LOCKS["strategyMultiHorizonOutcomes.ts"]
        self._run_two_conn_advisory_race(
            label="learning:canonical_selection_outcomes",
            timeout_sql=smho_locks["MULTI_HORIZON_OUTCOMES_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=smho_locks["MULTI_HORIZON_OUTCOMES_ADVISORY_LOCK_PG_SQL"],
            lock_a_params=(5, "canonical-strategy-selection-outcome-v1"),
            lock_b_sql=smho_locks["MULTI_HORIZON_OUTCOMES_ADVISORY_LOCK_PG_SQL"],
            lock_b_params=(5, "canonical-strategy-selection-outcome-v1"),
            row_lock_sql=smho_locks["MULTI_HORIZON_OUTCOMES_ROW_LOCK_DELETE_PG_SQL"],
            row_lock_params=("2026-12-10", "2330", "run-20261210", 5, "canonical-strategy-selection-outcome-v1"),
        )

        # 8. `ops:observability_event:<event_id>:<date>` (`strategyMarginalEdgeV4.ts` <-> `observabilityEvents.ts`)
        obs_locks = LOCKS["observabilityEvents.ts"]
        self._run_two_conn_advisory_race(
            label="ops:observability_event (strategyMarginalEdgeV4 <-> observabilityEvents)",
            timeout_sql=obs_locks["OBSERVABILITY_EVENT_LOCK_TIMEOUT_PG_SQL"],
            lock_a_sql=sme_locks["STRATEGY_MARGINAL_EDGE_LOCK_OBS_EVENT_PG_SQL"],
            lock_a_params=("ev-1", "2026-12-10"),
            lock_b_sql=obs_locks["OBSERVABILITY_EVENT_ADVISORY_LOCK_PG_SQL"],
            lock_b_params=("ev-1", "2026-12-10"),
            row_lock_sql=sme_locks["STRATEGY_MARGINAL_EDGE_GUARD_LOCK_OBS_SHARE_PG_SQL"],
            row_lock_params=("ev-1", "2026-12-10"),
        )

    def _allocator_publish_race(self, *, start_takes_lock: bool) -> tuple[bool, list[tuple[int, float]], dict[str, str]]:
        """Connection A publishes run-A; connection B starts run-B after A's first publish statement."""
        day, source = "2026-12-21", "backfill_v1"
        bf = LOCKS["allocator_ev_feature_snapshot_backfill.py"]
        start, staging = "learning:write:1472e0127f82afec", "learning:write:eb5bdc06dba857e0"
        publish, delete_stale = "learning:write:1b88f7bde9ba7299", "learning:write:23dfaacc2cce2227"
        ready, delete_staging = "learning:write:cd0d4523fbbf3a72", "learning:write:87c2d6fa01483d95"

        def run(cur: Any, key: str, params: Sequence[Any]) -> None:
            _pg_exec_dollar_sql(cur, CATALOG_BY_KEY[key].pg_sql, params)

        def stage(cur: Any, run_id: str, stock_id: int, score: float) -> None:
            run(cur, staging, [run_id, day, stock_id, str(stock_id), "{}", score, "{}", "{}", "{}", 0.01, "TWSE", "REFERENCE", source, "l4-v1", None, "strict", day, "g", "c", "native", "s", "t", run_id])

        with self.pg_conn.cursor() as cur:
            for table in ("allocator_ev_feature_snapshots", "allocator_ev_feature_snapshot_staging", "allocator_ev_snapshot_runs"):
                cur.execute(f"DELETE FROM learning.{table} WHERE snapshot_date = %s", (day,))
            # Published before: stocks 101 and 102. Run A now publishes only 101, so 102 has to be deleted.
            run(cur, start, ["run-0", day, source, "strict", 2, 2, 0, 0])
            stage(cur, "run-0", 101, 1.0)
            stage(cur, "run-0", 102, 1.0)
            run(cur, publish, ["run-0", day, source])
            run(cur, ready, [2, 2, "run-0", day, source])
            run(cur, delete_staging, ["run-0"])
            run(cur, start, ["run-A", day, source, "strict", 1, 1, 0, 0])
            stage(cur, "run-A", 101, 9.0)
            cur.execute("UPDATE learning.allocator_ev_snapshot_runs SET created_at = '2026-12-21 00:00:00' WHERE run_id = 'run-0'")
            cur.execute("UPDATE learning.allocator_ev_snapshot_runs SET created_at = '2026-12-21 01:00:00' WHERE run_id = 'run-A'")
        self.pg_conn.commit()

        a = self.psycopg.connect(self.pg_dsn, autocommit=False)
        b = self.psycopg.connect(self.pg_dsn, autocommit=False)
        errors: list[BaseException] = []
        try:
            cur_a = a.cursor()
            cur_a.execute(bf["ALLOCATOR_EV_SNAPSHOT_LOCK_TIMEOUT_PG_SQL"])
            _pg_exec_dollar_sql(cur_a, bf["ALLOCATOR_EV_SNAPSHOT_ADVISORY_LOCK_PG_SQL"], [day, source])
            _pg_exec_dollar_sql(cur_a, bf["ALLOCATOR_EV_SNAPSHOT_ROW_LOCK_RUNS_PG_SQL"], [day, source])
            _pg_exec_dollar_sql(cur_a, bf["ALLOCATOR_EV_SNAPSHOT_ROW_LOCK_SNAPSHOTS_PG_SQL"], [day, source])
            _pg_exec_dollar_sql(cur_a, bf["ALLOCATOR_EV_SNAPSHOT_ROW_LOCK_STAGING_PG_SQL"], ["run-A"])
            run(cur_a, publish, ["run-A", day, source])

            def start_run_b() -> None:
                try:
                    cur_b = b.cursor()
                    cur_b.execute(bf["ALLOCATOR_EV_SNAPSHOT_LOCK_TIMEOUT_PG_SQL"])
                    if start_takes_lock:
                        _pg_exec_dollar_sql(cur_b, bf["ALLOCATOR_EV_SNAPSHOT_ADVISORY_LOCK_PG_SQL"], [day, source])
                    run(cur_b, start, ["run-B", day, source, "strict", 1, 1, 0, 0])
                    b.commit()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            thread = threading.Thread(target=start_run_b, daemon=True)
            thread.start()
            thread.join(timeout=0.5)
            blocked = thread.is_alive()
            run(cur_a, delete_stale, [day, source, "run-A", "run-A", day, source, "run-A"])
            run(cur_a, ready, [1, 1, "run-A", day, source])
            run(cur_a, delete_staging, ["run-A"])
            a.commit()
            thread.join(timeout=6.0)
            self.assertEqual(errors, [])
        finally:
            a.close()
            b.close()
        snapshots = _fetch_cols_rows_pg(self.pg_conn, "SELECT stock_id, score FROM learning.allocator_ev_feature_snapshots WHERE snapshot_date = $1 ORDER BY stock_id", [day])[1]
        statuses = dict(_fetch_cols_rows_pg(self.pg_conn, "SELECT run_id, status FROM learning.allocator_ev_snapshot_runs WHERE snapshot_date = $1", [day])[1])
        self.pg_conn.rollback()
        return blocked, snapshots, statuses

    def test_05b_allocator_run_start_waits_for_publish(self) -> None:
        """Run start adds a row that publish reads, so it takes the publish lock (D1 runs publish as one batch)."""
        blocked, snapshots, statuses = self._allocator_publish_race(start_takes_lock=True)
        self.assertTrue(blocked)
        self.assertEqual(snapshots, [(101, 9.0)])
        self.assertEqual(statuses, {"run-0": "ready", "run-A": "ready", "run-B": "writing"})
        # RED without the lock: run-A's row is written, the stale row stays, and run-A never becomes ready.
        blocked, snapshots, statuses = self._allocator_publish_race(start_takes_lock=False)
        self.assertFalse(blocked)
        self.assertEqual(snapshots, [(101, 9.0), (102, 1.0)])
        self.assertEqual(statuses["run-A"], "writing")

    def test_05c_watermark_queries_stop_at_the_newest_row(self) -> None:
        """The D1 watermark walks prediction_date backwards; PG must not read or parse every ensemble row."""
        with self.pg_conn.cursor() as cur:
            cur.execute("""
                INSERT INTO learning.predictions (id, stock_id, model_name, prediction_date, generated_at, forecast_data)
                SELECT 9000000 + d * 100 + s, 7000 + s, 'ensemble', to_char(DATE '2025-01-01' + d, 'YYYY-MM-DD'),
                       to_char(DATE '2025-01-01' + d, 'YYYY-MM-DD') || ' 09:00:00',
                       '{"ensemble_v2":{"signal_policy":{"buy_coverage":0.8}}}'
                  FROM generate_series(1, 200) d, generate_series(1, 50) s
            """)
            cur.execute("ANALYZE learning.predictions")
            for key in ("learning:read:4fc722c6f188ad4a", "learning:read:c29710ce153ea626"):
                cur.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + CATALOG_BY_KEY[key].pg_sql.replace("$1", "'2025-06-30'"))
                plan = cur.fetchone()[0][0]["Plan"]
                stack, rows_read = [plan], 0
                while stack:
                    node = stack.pop()
                    stack.extend(node.get("Plans", []))
                    if node.get("Relation Name") == "predictions":
                        rows_read += node["Actual Rows"] * node["Actual Loops"] + node.get("Rows Removed by Filter", 0)
                self.assertLessEqual(rows_read, 60, f"{key} reads {rows_read} prediction rows: {plan}")
        self.pg_conn.rollback()

    def test_06_live_pg16_runtime_ddl_and_pragma_verifiers(self) -> None:
        # 1. Real Python `list_workbench_registry_columns_pg`
        mprv_exports = _extract_py_pg_exports("ml-controller/services/model_pool_registry_view.py", REPO_ROOT)
        list_cols_fn = mprv_exports["list_workbench_registry_columns_pg"]
        pg_cols = list_cols_fn(lambda sql, params: _fetch_dicts_pg(self.pg_conn, sql, params))
        d1_cols = [r["name"] for r in _fetch_dicts_sqlite(self.sconns["learning"], "PRAGMA table_info(model_artifact_registry)", ())]
        self.assertEqual(pg_cols, d1_cols)
        self.assertNotIn("legacy_rowid", pg_cols)

        # 2 & 3. Real TS `verifyDataDomainControlRevisionTriggersPg` & `ensureParameterCandidateTablesPg`
        # Seed all 4 control revision rows so verification succeeds cleanly
        for tbl in ("model_artifact_registry", "expected_return_artifact_payloads", "model_champion_history", "model_champion_pointers"):
            with self.pg_conn.cursor() as cur:
                _pg_exec_dollar_sql(cur, CATALOG_BY_KEY["learning:write:239b63180c8fe45c"].pg_sql, [tbl])
        self.pg_conn.commit()

        tsx_bin = REPO_ROOT / "worker" / "node_modules" / ".bin" / "tsx"
        if tsx_bin.exists():
            # Spin up an ephemeral localhost-only PG bridge so real TS functions execute on live PG16
            pg_dsn = self.pg_dsn
            psycopg_mod = self.psycopg

            class _PgBridgeHandler(http.server.BaseHTTPRequestHandler):
                def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                    return

                def do_POST(self) -> None:  # noqa: N802
                    length = int(self.headers.get("Content-Length", "0"))
                    body = json.loads(self.rfile.read(length).decode("utf-8"))
                    with psycopg_mod.connect(pg_dsn, autocommit=True) as conn:
                        rows = _fetch_dicts_pg(conn, body["sql"], body.get("params") or [])
                    payload = json.dumps({"rows": rows}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload)

            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _PgBridgeHandler)
            port = srv.server_address[1]
            th = threading.Thread(target=srv.serve_forever, daemon=True)
            th.start()
            try:
                ts_script = f"""
import {{ verifyDataDomainControlRevisionTriggersPg }} from './worker/src/lib/dataDomainControlRevision.ts';
import {{ ensureParameterCandidateTablesPg }} from './worker/src/lib/parameterCandidateRegistry.ts';

async function queryPg<T = Record<string, unknown>>(sql: string, params: unknown[] = []): Promise<T[]> {{
  const res = await fetch('http://127.0.0.1:{port}/query', {{
    method: 'POST',
    headers: {{ 'Content-Type': 'application/json' }},
    body: JSON.stringify({{ sql, params }}),
  }});
  if (!res.ok) throw new Error('bridge_failed:' + res.status);
  const data = await res.json() as {{ rows: T[] }};
  return data.rows;
}}

(async () => {{
  const rev = await verifyDataDomainControlRevisionTriggersPg(queryPg);
  const pcr = await ensureParameterCandidateTablesPg(queryPg);
  console.log(JSON.stringify({{ rev, pcr }}));
}})().catch((err) => {{ console.error(err); process.exit(1); }});
"""
                proc = subprocess.run([str(tsx_bin), "-e", ts_script], cwd=str(REPO_ROOT), capture_output=True, text=True, check=False)
                self.assertEqual(proc.returncode, 0, f"Real TS live PG16 schema verifier failed:\n{proc.stderr}")
                res = json.loads(proc.stdout)
                self.assertEqual(res["rev"]["triggerCount"], 12)
                self.assertEqual(res["rev"]["revisionRows"], 4)
                self.assertEqual(res["pcr"], ["parameter_candidate_events", "parameter_candidate_evidence", "parameter_candidate_registry"])
            finally:
                srv.shutdown()
                srv.server_close()

        # Negative RED: dropping a trigger inside a rolled-back tx causes PG trigger verification to fail
        with self.pg_conn.cursor() as cur:
            cur.execute("DROP TRIGGER trg_model_artifact_registry_revision_insert ON learning.model_artifact_registry")
            expected_names = sorted(
                f"trg_{t}_revision_{op}"
                for t in ("model_artifact_registry", "expected_return_artifact_payloads", "model_champion_history", "model_champion_pointers")
                for op in ("insert", "update", "delete")
            )
            _pg_exec_dollar_sql(cur, CATALOG_BY_KEY["system_meta:read:f885d78877281ca4"].pg_sql, expected_names)
            found = cur.fetchall()
            self.assertEqual(len(found), 11, "Expected missing trigger detection (11 < 12)")
        self.pg_conn.rollback()

    def test_07_guard_aborts_pass_and_negative_abort_parity(self) -> None:
        # 1. active8NavBaseline fence aborts on BOTH SQLite and PG16 when expected row diverges
        item_nav = CATALOG_BY_KEY["learning:read:72343a32d81fe7d1"]
        bad_row = {
            "singleton_id": 1, "artifact_id": "WRONG-ART", "cohort_id": "coh-1",
            "payload_checksum": _h64("e"), "base_artifact_set_checksum": _h64("f"),
            "promoted_at": "2026-12-26 00:00:00", "promotion_reason": "init",
            "promotion_evidence_json": "{}",
        }
        with self.assertRaises(sqlite3.OperationalError):
            _fetch_dicts_sqlite(self.sconns["learning"], item_nav.d1_sql, [json.dumps([bad_row])])
        with self.assertRaises(self.psycopg.Error) as ctx:
            _fetch_dicts_pg(self.pg_conn, item_nav.pg_sql, [json.dumps([bad_row])])
        self.assertIn("nav_promotion_committed_ml_source_changed", str(ctx.exception))
        self.pg_conn.rollback()

        # 2. active8_oof_cohort_materializer `archive_ev_shadow_evaluation_packets`:
        #    identical replay is idempotent no-op; conflicting identity aborts with NOT NULL violation on BOTH!
        item_ev = CATALOG_BY_KEY["learning:write:24ddc930e5c3c346"]
        same_params = [_h64("v"), "expected-return-shadow-evaluation-identity-v2", _h64("s"), _h64("c"), "2026-12-10", "coh-1", _h64("m"), _h64("x"), "l4_alpha_ev", "v1", "2026-12-09", "2026-12-10", 2, 10, "PASS", "{}", "p/ev.json", _h64("a")]
        self.sconns["learning"].execute(item_ev.d1_sql, same_params)
        self.sconns["learning"].commit()
        with self.pg_conn.cursor() as cur:
            _pg_exec_dollar_sql(cur, item_ev.pg_sql, same_params)
        self.pg_conn.commit()

        conflict_params = list(same_params)
        conflict_params[17] = _h64("z")  # conflicting artifact_checksum!
        with self.assertRaises(sqlite3.IntegrityError):
            self.sconns["learning"].execute(item_ev.d1_sql, conflict_params)
        self.sconns["learning"].rollback()
        with self.assertRaises(self.psycopg.errors.NotNullViolation):
            with self.pg_conn.cursor() as cur:
                _pg_exec_dollar_sql(cur, item_ev.pg_sql, conflict_params)
        self.pg_conn.rollback()

        # 3. parameterCandidateRegistry `recordParameterCandidateEvidence`: stale CAS aborts with NOT NULL violation on BOTH!
        item_pcr = CATALOG_BY_KEY["learning:write:2538d3737ca8700b"]
        stale_params = ["cand-2", "STALE_STATUS", None, None, "candidate_specific_validation", "PASS", "{}", "pkt-stale"]
        with self.assertRaises(sqlite3.IntegrityError):
            self.sconns["learning"].execute(item_pcr.d1_sql, stale_params)
        self.sconns["learning"].rollback()
        with self.assertRaises(self.psycopg.errors.NotNullViolation):
            with self.pg_conn.cursor() as cur:
                _pg_exec_dollar_sql(cur, item_pcr.pg_sql, stale_params)
        self.pg_conn.rollback()

    def test_99_all_161_statements_and_13_variants_executed_and_sha_locked(self) -> None:
        expected_all = set(CATALOG_BY_KEY.keys())
        missing = sorted(expected_all - self.executed_keys)
        self.assertEqual(missing, [], f"Live parity missed {len(missing)} statements/variants: {missing[:10]}")
        self.assertEqual(len(self.executed_keys), 174)

        live_entries = build_b5_sha_lock_entries(REPO_ROOT)
        if os.environ.get("CLOUDSQL_WRITE_SHA_LOCK", "").strip() == "1":
            write_parity_sha_lockfile(LOCKFILE_PATH, live_entries)
        self.assertTrue(LOCKFILE_PATH.exists(), f"Missing SHA lockfile {LOCKFILE_PATH}")
        self.assertEqual(verify_parity_sha_lockfile(LOCKFILE_PATH, live_entries), [])


if __name__ == "__main__":
    unittest.main()
