#!/usr/bin/env python3
"""Card #955 Item B (`955-wait` + `955-tool` active prod/CI):
Live PostgreSQL 16 Parity, Tie-Breaker Perturbation, SQL Mutation RED,
Real 2-Connection Lock-Drop RED Proofs & SHA-256 Lockfile Suite.

Runs against an isolated local PostgreSQL 16 instance (`LC_COLLATE=C`, e.g. port 55554):
  - `test_01_all_124_item_b_pairs_sqlite_vs_pg_parity`:
      Full SQLite vs PG16 row-by-row, column-by-column parity across ALL 124 live pairs
      covering ALL 116 migrated SQL inventory keys across the 7 active files:
        * `worker/src/lib/schedulerPolicy.ts` (1 pair)
        * `ml-controller/services/payload_builder.py` (14 pairs)
        * `worker/src/lib/updateOrchestrator.ts` (54 pairs: 38 reads + 16 writes)
        * `tools/finlab_macro_context_snapshot.py` (2 write pairs)
        * `tools/finlab_revenue_monthly_release.py` (1 read pair)
        * `scripts/deploy_worker_with_provenance.mjs` (10 read pairs + indexdef verifier)
        * `tools/finlab_v4_remote_backfill.py` (42 pairs: 23 reads + 19 writes + trigger verifier & live trigger fire)
      Every write statement is verified by full-table `SELECT *` comparison (ALL columns, ALL rows).
  - `test_02_tie_breakers_under_seq_scan_ctid_perturbation_and_flip_mutation_red`:
      Disables index/bitmap scans (`enable_indexscan=off`, `enable_bitmapscan=off`), perturbs
      PG heap `ctid` order, proves deterministic tie-breaking matches SQLite, and proves
      flipping every tie-breaker fails RED.
  - `test_03_live_sql_mutation_red`:
      Mutates real PG predicates across catalog pairs and proves live parity catches every mutation RED.
  - `test_04_real_2conn_pg16_lock_drop_red_proofs`:
      Real 2-connection PG16 race & lock-drop RED proofs using actual production PG SQL constants:
        1. `market.financials` (`updateOrchestrator.ts`): quarterly upsert vs valuation NOT EXISTS insert
        2. `market.external_evidence_items` (`finlab_v4_remote_backfill.py`, PR #902 aligned): concurrent NOT EXISTS inserts
        3. `market.canonical_trading_restrictions` (`finlab_v4_remote_backfill.py`, PR #952 aligned): concurrent cleanup DELETE vs upsert
  - `test_05_sha_lockfile_verify`:
      Generates (when `SV_UPDATE_SHA_LOCK=1`) or verifies `p2_market_core_item_b_parity_sha_lock.json`.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg import errors as pg_errors

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p2_market_core_item_b_sql_catalog import (  # noqa: E402
    ItemBSqlPair,
    _load_python_pg_namespace,
    extract_ts_constants,
    load_all_item_b_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

PG_DSN = os.environ.get(
    "CLOUDSQL_TEST_PG_DSN",
    os.environ.get("SV_PG_TEST_DSN", "postgresql://postgres@127.0.0.1:55554/sv_test_955itemb"),
)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_item_b_parity_sha_lock.json"
DOMAINS = ("core", "market", "ops", "learning", "paper")


def _dollar_to_pyformat(sql: str, params: list[Any]) -> tuple[str, list[Any]]:
    out_params: list[Any] = []
    escaped = sql.replace("%", "%%")

    def _repl(m: re.Match[str]) -> str:
        idx = int(m.group(1))
        if idx < 1 or idx > len(params):
            raise IndexError(f"PG placeholder ${idx} out of range for {len(params)} params")
        out_params.append(params[idx - 1])
        return "%s"

    return re.sub(r"\$(\d+)", _repl, escaped), out_params


def _pg_exec(cur: psycopg.Cursor[Any], sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    ps = list(params or [])
    if ps:
        q, bound = _dollar_to_pyformat(sql, ps)
        cur.execute(q, bound)
    else:
        cur.execute(sql)
    if cur.description is None:
        return []
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def _sq_exec(conn: sqlite3.Connection, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cur = conn.execute(sql, list(params or []))
    if cur.description is None:
        return []
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")


def _norm_val(v: Any, col: str = "", *, normalize_now_cols: set[str] | None = None) -> Any:
    if v is None:
        return None
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float):
        return round(v, 9)
    if isinstance(v, str):
        if normalize_now_cols and col in normalize_now_cols and _TS_RE.match(v):
            return "<UTC_NOW_TS>"
        if col.endswith("_json") or col == "meta":
            try:
                return json.dumps(json.loads(v), sort_keys=True, separators=(",", ":"))
            except Exception:
                return v
    return v


def _norm_rows(
    rows: list[dict[str, Any]],
    *,
    unordered: bool = False,
    normalize_now_cols: set[str] | None = None,
) -> list[dict[str, Any]]:
    out = [
        {k: _norm_val(v, k, normalize_now_cols=normalize_now_cols) for k, v in r.items()}
        for r in rows
    ]
    if unordered:
        out.sort(key=lambda r: json.dumps(r, sort_keys=True, default=str))
    return out


def _dump_full_table(
    sq: sqlite3.Connection,
    pg_cur: psycopg.Cursor[Any],
    domain: str,
    table: str,
    *,
    normalize_now_cols: set[str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    sq_rows = _sq_exec(sq, f'SELECT * FROM "{table}"')
    pg_rows = _pg_exec(pg_cur, f'SELECT * FROM "{domain}"."{table}"')
    # Align column sets (exclude PG internal legacy_rowid if present)
    sq_cols = set(sq_rows[0].keys()) if sq_rows else set()
    if sq_cols:
        pg_rows = [{k: v for k, v in r.items() if k in sq_cols} for r in pg_rows]
    # Normalize auto-increment id if both tables have single/multiple rows inserted cleanly
    return (
        _norm_rows(sq_rows, unordered=True, normalize_now_cols=normalize_now_cols),
        _norm_rows(pg_rows, unordered=True, normalize_now_cols=normalize_now_cols),
    )


def _dual_insert(
    sq_map: dict[str, sqlite3.Connection],
    pg_cur: psycopg.Cursor[Any],
    domain: str,
    table: str,
    cols: list[str],
    rows: list[tuple[Any, ...]],
) -> None:
    col_sql = ", ".join(cols)
    q_sq = f"INSERT INTO {table} ({col_sql}) VALUES ({', '.join(['?'] * len(cols))})"
    q_pg = f"INSERT INTO {domain}.{table} ({col_sql}) VALUES ({', '.join(['%s'] * len(cols))})"
    for r in rows:
        sq_map[domain].execute(q_sq, r)
        pg_cur.execute(q_pg, r)


def _seed_all_domains(sq: dict[str, sqlite3.Connection], pg_cur: psycopg.Cursor[Any]) -> None:
    # core.stocks (CHECK market IN ('TWSE','OTC','US'))
    _dual_insert(sq, pg_cur, "core", "stocks",
        ["id", "symbol", "name", "market", "in_current_watchlist", "listing_market", "listed_date_source", "listing_observed_at", "listing_checksum"],
        [
            (1, "2330", "TSMC", "TWSE", 1, "TWSE", "finlab", "2026-12-01T00:00:00Z", "chk_2330"),
            (2, "2317", "HonHai", "TWSE", 1, "TWSE", "finlab", "2026-12-01T00:00:00Z", "chk_2317"),
            (3, "0050", "TW50 ETF", "TWSE", 0, "TWSE", "finlab", "2026-12-01T00:00:00Z", "chk_0050"),
            (4, "AAPL", "Apple", "US", 0, "US", "finlab", "2026-12-01T00:00:00Z", "chk_aapl"),
            (5, "6488", "GlobalWafers", "OTC", 0, "OTC", "finlab", "2026-12-01T00:00:00Z", "chk_6488"),
        ])
    # core.market_risk
    _dual_insert(sq, pg_cur, "core", "market_risk",
        ["id", "date", "risk_level", "risk_score", "risk_summary"],
        [
            (1, "2026-12-24", "low", 25, "calm"),
            (2, "2026-12-25", "medium", 48, "neutral"),
        ])
    # core.daily_recommendations
    _dual_insert(sq, pg_cur, "core", "daily_recommendations",
        ["id", "date", "stock_id", "symbol", "name", "rank", "score", "reason", "signal", "ml_score", "alpha_allocation"],
        [
            (10, "2026-12-25", 1, "2330", "TSMC", 1, 50.0, "base", None, 0.0, None),
            (11, "2026-12-25", 2, "2317", "HonHai", 2, 80.0, "strong", "BUY", 0.72, 0.15),
            (12, "2026-12-25", 5, "6488", "GlobalWafers", 3, 75.0, "good", "BUY", 0.65, 0.10),
        ])
    # learning.model_accuracy
    _dual_insert(sq, pg_cur, "learning", "model_accuracy",
        ["id", "stock_id", "model_name", "period", "total_count", "accuracy", "profit_factor", "expectancy",
         "avg_win_pct", "avg_loss_pct", "avg_trade_pnl_r", "hit_target_rate", "hit_stop_rate"],
        [
            (1, 1, "lgbm", "30d", 12, 0.67, 1.8, 0.4, 0.05, -0.02, 0.5, 0.45, 0.20),
            (2, 1, "xgb", "30d", 3, 0.80, 2.0, 0.5, 0.06, -0.02, 0.6, 0.50, 0.15),
            (3, 2, "lgbm", "30d", 8, 0.55, 1.2, 0.1, 0.04, -0.03, 0.2, 0.35, 0.30),
        ])
    # learning.predictions
    _dual_insert(sq, pg_cur, "learning", "predictions",
        ["id", "stock_id", "model_name", "prediction_date", "horizon"],
        [
            (101, 1, "lgbm", "2026-12-25", 14),
            (102, 2, "lgbm", "2026-12-25", 14),
            (103, 1, "lgbm", "2026-12-24", 14),
        ])
    # learning.strategy_label_matrix_runs_v4
    _dual_insert(sq, pg_cur, "learning", "strategy_label_matrix_runs_v4",
        ["producer_run_id", "signal_date", "status", "reference_candidate_count", "strategy_count", "expected_cell_count",
         "strategy_registry_checksum", "labeler_version", "reference_contract_version"],
        [("run-20261225", "2026-12-25", "ready", 20, 4, 80, "reg-chk", "v4", "ref-v1")])
    # learning.selection_reference_snapshots_v1 & strategy_decision_log
    _dual_insert(sq, pg_cur, "learning", "selection_reference_snapshots_v1",
        ["signal_date", "symbol", "producer_run_id", "hard_gate_passed", "hard_gate_reason", "feature_available",
         "strategy_labeled", "strategy_selected", "selection_stage", "strategy_registry_checksum", "feature_contract_version"],
        [
            ("2026-12-25", "2330", "run-20261225", 1, "pass", 1, 1, 1, "selected", "reg-chk", "feat-v1"),
            ("2026-12-25", "2317", "run-20261225", 0, "fail", 1, 0, 0, "rejected", "reg-chk", "feat-v1"),
        ])
    _dual_insert(sq, pg_cur, "learning", "strategy_decision_log",
        ["decision_id", "date", "symbol", "strategy_id", "strategy_version", "strategy_status", "alpha_bucket", "reason_code"],
        [
            ("dec-1", "2026-12-25", "2330", "s1", "v1", "active", "core", "ok"),
            ("dec-2", "2026-12-25", "2317", "s1", "v1", "active", "core", "ok"),
        ])

    # market.market_breadth
    _dual_insert(sq, pg_cur, "market", "market_breadth",
        ["date", "advance_count", "decline_count", "unchanged_count", "advance_ratio", "sample_size", "limit_down_count", "bull_alignment_pct"],
        [
            ("2026-12-20", 400, 300, 50, 0.57, 750, 2, 0.61),
            ("2026-12-21", 410, 290, 50, 0.58, 750, 1, 0.62),
            ("2026-12-22", 420, 280, 50, 0.60, 750, 0, 0.63),
            ("2026-12-23", 430, 270, 50, 0.61, 750, 1, 0.64),
            ("2026-12-24", 440, 260, 50, 0.62, 750, 0, 0.65),
            ("2026-12-25", 450, 250, 50, 0.64, 750, 0, 0.66),
        ])
    # market.stock_prices (seed 22 days for stock_id=1 so OFFSET 19 hits, plus stock_id=2)
    sp_rows = []
    for i in range(1, 23):
        sp_rows.append((i, 1, f"2026-12-{i:02d}", 990.0 + i, 1005.0 + i, 985.0 + i, 1000.0 + i, 10000 + i * 10, 1000.0 + i, 998.0 + i))
    sp_rows.append((23, 2, "2026-12-24", 200.0, 205.0, 198.0, 202.0, 5000, 202.0, 201.0))
    sp_rows.append((24, 1, "2020-01-02", 300.0, 305.0, 298.0, 302.0, 5000, 302.0, 301.0))
    _dual_insert(sq, pg_cur, "market", "stock_prices",
        ["id", "stock_id", "date", "open", "high", "low", "close", "volume", "adj_close", "avg_price"],
        sp_rows)
    # market.canonical_market_daily
    _dual_insert(sq, pg_cur, "market", "canonical_market_daily",
        ["stock_id", "date", "open", "high", "low", "close", "adj_close", "volume", "avg_price", "source", "lineage_json", "as_of_date"],
        [
            ("0050", "2026-12-25", 190.0, 192.0, 189.0, 191.0, 191.0, 8000, 190.5, "finlab.price", "{}", "2026-12-25"),
            ("2330", "2026-12-24", 1040.0, 1055.0, 1035.0, 1050.0, 1050.0, 20000, 1048.0, "finlab.price", "{}", "2026-12-24"),
            ("2330", "2026-12-25", 1050.0, 1065.0, 1045.0, 1060.0, 1060.0, 22000, 1058.0, "finlab.price", "{}", "2026-12-25"),
            ("2317", "2026-12-24", 200.0, 204.0, 199.0, 202.0, 202.0, 12000, 201.5, "finlab.price", "{}", "2026-12-24"),
            ("2317", "2026-12-25", 202.0, 206.0, 201.0, 205.0, 205.0, 14000, 204.0, "finlab.price", "{}", "2026-12-25"),
            ("6488", "2026-12-24", 400.0, 405.0, 398.0, 402.0, 402.0, 3000, 401.0, "finlab.rotc_price", "{}", "2026-12-24"),
            ("6488", "2026-12-25", 402.0, 410.0, 400.0, 408.0, 408.0, 3500, 406.0, "finlab.rotc_price", "{}", "2026-12-25"),
        ])
    # market.technical_indicators
    _dual_insert(sq, pg_cur, "market", "technical_indicators",
        ["id", "stock_id", "date", "ma5", "ma10", "ma20", "ma60", "rsi14", "macd_hist", "bb_upper", "bb_lower",
         "atr14", "plus_di14", "minus_di14", "adx14", "parabolic_sar", "cci20", "volume_weighted_rsi14", "volume_momentum_divergence_13_27_10"],
        [
            (1, 1, "2026-12-24", 1045.0, 1030.0, 1015.0, 990.0, 62.5, 3.2, 1080.0, 960.0, 18.5, 28.0, 14.0, 26.0, 1010.0, 110.0, 64.0, 0.12),
            (2, 2, "2026-12-25", 203.0, 200.0, 197.0, 190.0, 58.0, 1.1, 212.0, 188.0, 4.2, 24.0, 16.0, 22.0, 195.0, 85.0, 59.0, 0.05),
        ])
    # market.chip_data
    _dual_insert(sq, pg_cur, "market", "chip_data",
        ["id", "symbol", "date", "foreign_net", "trust_net", "dealer_net", "margin_balance", "short_balance"],
        [
            (1, "2330", "2026-12-24", 1200, 300, -100, 15000, 800),
            (2, "2317", "2026-12-25", -500, 200, 50, 22000, 1200),
        ])
    # market.canonical_chip_daily
    _dual_insert(sq, pg_cur, "market", "canonical_chip_daily",
        ["stock_id", "date", "market_segment", "foreign_buy", "foreign_sell", "foreign_net", "trust_buy", "trust_sell",
         "trust_net", "dealer_buy", "dealer_sell", "dealer_net", "margin_balance", "short_balance", "source", "lineage_json", "as_of_date"],
        [
            ("2330", "2026-12-25", "LISTED_OTC", 5000, 3500, 1500, 900, 500, 400, 300, 200, 100, 15200, 750, "finlab.chip", "{}", "2026-12-25"),
            ("2317", "2026-12-25", "LISTED_OTC", 2000, 2600, -600, 400, 200, 200, 150, 100, 50, 21900, 1100, "finlab.chip", "{}", "2026-12-25"),
        ])
    # market.canonical_broker_flow_daily
    _dual_insert(sq, pg_cur, "market", "canonical_broker_flow_daily",
        ["stock_id", "date", "market_segment", "net_shares", "estimated_amount", "broker_count", "concentration", "source", "lineage_json", "as_of_date"],
        [
            ("2330", "2026-12-25", "LISTED_OTC", 45000.0, 47700000.0, 12, 0.34, "finlab.broker_flow", "{}", "2026-12-25"),
            ("2317", "2026-12-25", "LISTED_OTC", -12000.0, -2460000.0, 8, 0.21, "finlab.broker_flow", "{}", "2026-12-25"),
        ])
    # market.canonical_broker_rank_daily
    _dual_insert(sq, pg_cur, "market", "canonical_broker_rank_daily",
        ["stock_id", "date", "source", "rank_side", "rank_no", "broker_code", "net_lots", "lineage_json", "as_of_date"],
        [
            ("2330", "2026-12-10", "finlab.broker", "buy", 1, "1440", 1000.0, "{}", "2026-12-10"),
            ("2330", "2026-12-25", "finlab.broker", "buy", 1, "1440", 2000.0, "{}", "2026-12-25"),
        ])
    # market.margin_data
    _dual_insert(sq, pg_cur, "market", "margin_data",
        ["id", "stock_id", "date", "margin_balance", "short_balance", "short_ratio"],
        [
            (1, 1, "2026-12-23", 14800, 700, 0.047),
            (2, 1, "2026-12-25", 15200, 750, 0.049),
            (3, 2, "2026-12-24", 22000, 1200, 0.055),
        ])
    # market.shareholding (include UTC timestamp crossing midnight with +8 hours!)
    _dual_insert(sq, pg_cur, "market", "shareholding",
        ["id", "stock_id", "date", "retail_pct", "created_at"],
        [
            (1, 1, "2026-12-20", 12.5, "2026-12-20 10:00:00"),
            (2, 1, "2026-12-25", 13.1, "2026-12-25 17:00:00"),  # +8h = 2026-12-26 > 2026-12-25!
            (3, 2, "2026-12-24", 22.3, "2026-12-24 15:59:59"),  # +8h = 2026-12-24 <= 2026-12-25!
        ])
    # market.canonical_revenue_monthly (same revenue_month+as_of_date with 2 sources for tie-breaking!)
    _dual_insert(sq, pg_cur, "market", "canonical_revenue_monthly",
        ["stock_id", "revenue_month", "revenue", "yoy", "mom", "source", "lineage_json", "as_of_date"],
        [
            ("2330", "2026-11-10", 280000.0, 25.4, 3.1, "finlab.monthly_revenue", "{}", "2026-12-10"),
            ("2330", "2026-12-10", 295000.0, 28.2, 5.3, "finlab.monthly_revenue", "{}", "2026-12-10"),
            ("2317", "2026-12-10", 650000.0, 12.1, 1.5, "finlab.monthly_revenue", "{}", "2026-12-10"),
            ("2317", "2026-12-10", 649000.0, 11.9, 1.4, "finlab.rotc_monthly_revenue", "{}", "2026-12-10"),
        ])
    # market.monthly_revenue
    _dual_insert(sq, pg_cur, "market", "monthly_revenue",
        ["id", "stock_id", "date", "revenue", "revenue_yoy", "revenue_mom"],
        [(1, 1, "2026-12-10", 295000.0, 28.2, 5.3)])
    # market.canonical_fundamental_features (same stock_id, available_date, period with 2 sources!)
    _dual_insert(sq, pg_cur, "market", "canonical_fundamental_features",
        ["stock_id", "period", "available_date", "as_of_date", "source", "lineage_json", "eps", "roe", "pe", "pb", "dividend_yield"],
        [
            ("2330", "2026Q3", "2026-12-25", "2026-12-25", "finlab.daily_valuation", "{}", None, None, 22.5, 6.8, 1.8),
            ("2330", "2026Q3", "2026-12-25", "2026-12-25", "finlab.fundamental_factor_diversity", "{}", 12.5, 29.4, None, None, None),
            ("2317", "2026Q3", "2026-12-25", "2026-12-25", "finlab.daily_valuation", "{}", None, None, 15.2, 1.9, 3.2),
        ])
    # market.finlab_taxonomy_tags
    _dual_insert(sq, pg_cur, "market", "finlab_taxonomy_tags",
        ["symbol", "tag", "tag_type", "source", "lineage_json", "as_of_date"],
        [
            ("2330", "semiconductor", "industry", "finlab.security_categories", "{}", "2026-12-20"),
            ("2330", "foundry", "industry", "finlab.security_categories", "{}", "2026-12-20"),
            ("2317", "ems", "industry", "finlab.security_categories", "{}", "2026-12-24"),
        ])
    # market.canonical_institutional_amount_daily
    _dual_insert(sq, pg_cur, "market", "canonical_institutional_amount_daily",
        ["date", "market_segment", "investor", "source", "lineage_json", "as_of_date", "net_amount"],
        [("2026-12-25", "LISTED", "foreign", "finlab.inst", "{}", "2026-12-25", 15000000000.0)])
    # market.canonical_market_index_daily
    _dual_insert(sq, pg_cur, "market", "canonical_market_index_daily",
        ["symbol", "date", "source", "lineage_json", "as_of_date", "close"],
        [
            ("TWII", "2026-12-25", "finlab.index", "{}", "2026-12-25", 23100.0),
            ("TWOII", "2026-12-25", "finlab.index", "{}", "2026-12-25", 262.0),
        ])
    # market.canonical_futures_daily
    _dual_insert(sq, pg_cur, "market", "canonical_futures_daily",
        ["symbol", "date", "contract_month", "session", "source", "lineage_json", "as_of_date", "close"],
        [
            ("TXF", "2026-12-10", "202612", "day", "finlab.futures", "{}", "2026-12-10", 22900.0),
            ("TXF", "2026-12-25", "202701", "day", "finlab.futures", "{}", "2026-12-25", 23150.0),
        ])
    # market.canonical_market_summary_daily
    _dual_insert(sq, pg_cur, "market", "canonical_market_summary_daily",
        ["date", "market_segment", "source", "lineage_json", "as_of_date", "total_value"],
        [
            ("2026-12-25", "LISTED", "finlab.summary", "{}", "2026-12-25", 350000000000.0),
            ("2026-12-25", "OTC", "finlab.summary", "{}", "2026-12-25", 95000000000.0),
        ])
    # market.canonical_regime_context_daily
    _dual_insert(sq, pg_cur, "market", "canonical_regime_context_daily",
        ["date", "dataset", "field", "category", "value", "text_value", "source", "lineage_json", "as_of_date"],
        [
            ("2026-12-10", "tw_total_pmi", "manufacturing_pmi", "market", 51.2, None, "finlab.tw_total_pmi", "{}", "2026-12-10"),
            ("2026-12-25", "tw_total_pmi", "manufacturing_pmi", "market", 52.4, None, "finlab.tw_total_pmi", "{}", "2026-12-25"),
        ])
    # market.market_retention_releases_v1 (strict artifact_id contract: 'released-floor:<ds>:<YYYY-MM-DD>')
    _dual_insert(sq, pg_cur, "market", "market_retention_releases_v1",
        ["artifact_id", "dataset_id", "checksum", "row_count"],
        [
            ("released-floor:canonical_futures_daily:2026-12-15", "canonical_futures_daily:released_floor", "c1", 100),
            ("released-floor:canonical_regime_context_daily:2026-12-12", "canonical_regime_context_daily:released_floor", "c2", 100),
            ("released-floor:canonical_regime_context_tw_business_indicators:2026-12-18", "canonical_regime_context_tw_business_indicators:released_floor", "c3", 100),
            ("released-floor:canonical_broker_rank_daily:2026-12-14", "canonical_broker_rank_daily:released_floor", "c4", 100),
        ])
    # market.source_quality_metrics
    _dual_insert(sq, pg_cur, "market", "source_quality_metrics",
        ["id", "source", "dataset", "as_of_date", "freshness_status", "missing_rate", "duplicate_rate",
         "schema_drift_status", "entity_link_confidence", "latest_materialization", "metrics_json"],
        [(1, "finlab", "trading_restrictions", "2026-12-25", "ok", 0.0, 0.0, "ok", 0.99, "2026-12-25", '{"rows":2}')])
    # market.canonical_trading_restrictions
    _dual_insert(sq, pg_cur, "market", "canonical_trading_restrictions",
        ["symbol", "restriction_type", "market_segment", "start_date", "end_date", "source", "source_date", "title", "source_url", "lineage_json", "active", "updated_at"],
        [
            ("2330", "attention", "LISTED", "2026-12-20", "2026-12-28", "finlab.trading_attention", "2026-12-20", "attn", "https://ex/1", "{}", 1, "2026-12-20 10:00:00"),
            ("2317", "attention", "LISTED", "2026-11-01", "2026-11-05", "finlab.trading_attention", "2026-11-01", "old", "https://ex/old", "{}", 1, "2026-11-01 10:00:00"),
        ])
    # market.financials (seed stock_id=1 with 2026Q2 & 2026Q3, stock_id=2 empty for NOT EXISTS insert)
    _dual_insert(sq, pg_cur, "market", "financials",
        ["id", "stock_id", "period", "period_type", "eps", "revenue", "roe", "pe", "pb", "dividend_yield"],
        [
            (1, 1, "2026Q2", "quarterly", 11.0, 700000.0, 27.0, 20.0, 6.1, 2.0),
            (2, 1, "2026Q3", "quarterly", 12.5, 750000.0, 29.0, 21.0, 6.4, 1.9),
        ])

    # ops.finlab_materialization_receipts_v1 (seed rcpt-a then rcpt-b in SQLite, reverse order in PG heap for ctid test!)
    rcpt_a = ("rcpt-a", "finlab-20261225-01", "canonical_regime_context_daily", "2026-12-25", "write_acknowledged", 42, "chk-a", "{}", "2026-12-25 12:00:00", "2026-12-25 11:59:00")
    rcpt_b = ("rcpt-b", "finlab-20261225-01", "canonical_regime_context_daily", "2026-12-25", "write_acknowledged", 99, "chk-b", "{}", "2026-12-25 12:00:00", "2026-12-25 11:59:00")
    rcpt_cols = ["receipt_id", "run_id", "dataset", "data_date", "status", "row_count", "payload_checksum", "filters_json", "persisted_at", "generated_at"]
    rcpt_col_sql = ", ".join(rcpt_cols)
    for r in (rcpt_a, rcpt_b):
        sq["ops"].execute(f"INSERT INTO finlab_materialization_receipts_v1 ({rcpt_col_sql}) VALUES ({', '.join(['?'] * len(rcpt_cols))})", r)
    for r in (rcpt_b, rcpt_a):
        pg_cur.execute(f"INSERT INTO ops.finlab_materialization_receipts_v1 ({rcpt_col_sql}) VALUES ({', '.join(['%s'] * len(rcpt_cols))})", r)
    # ops.source_key_report (2 api_keys tied on updated_at!)
    _dual_insert(sq, pg_cur, "ops", "source_key_report",
        ["target_date", "lane", "field", "api_key", "source", "canonical_dataset", "required", "status",
         "rows", "target_rows", "latest_date", "artifact_uri", "artifact_path", "artifact_checksum",
         "last_run_id", "attempt_count", "generated_at", "updated_at", "metadata_json"],
        [
            ("2026-12-25", "price", "close", "price:收盤價", "finlab", "canonical_market_daily", 1, "ok",
             1800, 1800, "2026-12-25", "gs://b/a", "/tmp/a", "sha-a", "run-1", 1, "2026-12-25 12:00:00", "2026-12-25 12:00:00", "{}"),
            ("2026-12-25", "price", "close", "price:收盤價_b", "finlab", "canonical_market_daily", 1, "ok",
             1805, 1805, "2026-12-25", "gs://b/b", "/tmp/b", "sha-b", "run-1", 1, "2026-12-25 12:00:00", "2026-12-25 12:00:00", "{}"),
            ("2026-12-25", "chip", "foreign", "chip:外資", "finlab", "canonical_chip_daily", 1, "skipped_reused",
             1700, 1700, "2026-12-25", "gs://b/c", "/tmp/c", "sha-c", "run-1", 1, "2026-12-25 12:00:00", "2026-12-25 12:00:00", "{}"),
        ])
    # ops.source_diff_report
    _dual_insert(sq, pg_cur, "ops", "source_diff_report",
        ["id", "run_id", "dataset_lane", "source", "generated_at", "finlab_rows", "stockvision_rows", "matched_rows",
         "missing_in_stockvision", "missing_in_finlab", "value_conflicts", "schema_extra_fields", "report_json", "checksum"],
        [(1, "finlab-20261225-01", "price", "finlab", "2026-12-25 12:00:00", 1800, 1800, 1800, 0, 0, 0, 0, "{}", "chk-1")])
    # ops.scheduler_locks
    _dual_insert(sq, pg_cur, "ops", "scheduler_locks",
        ["lock_key", "owner", "run_date", "run_id", "created_at", "expires_at"],
        [("indicator-finalize:2026-12-25:r1", "owner-1", "2026-12-25", "r1", "2026-12-25T10:00:00Z", "2026-12-25T10:30:00Z")])
    # ops.screener_funnel_runs (2 rows tied on created_at!)
    _dual_insert(sq, pg_cur, "ops", "screener_funnel_runs",
        ["run_id", "date", "status", "created_at"],
        [
            ("scr-run-a", "2026-12-25", "success", "2026-12-25 13:00:00"),
            ("scr-run-b", "2026-12-25", "success", "2026-12-25 13:00:00"),
        ])
    # ops.scheduler_execution_tickets_v1
    _dual_insert(sq, pg_cur, "ops", "scheduler_execution_tickets_v1",
        ["ticket_id", "dedupe_key", "root_ticket_id", "task", "business_date", "run_id", "attempt_id",
         "ticket_kind", "status", "status_authority", "payload_checksum", "metadata_json", "accepted_at"],
        [("tkt-1", "dedupe-1", "tkt-1", "evening-chain", "2026-12-25", "run-1", "att-1",
          "physical_root", "accepted", "scheduler_http", "chk-tkt", '{"k":1}', "2026-12-25 12:00:00")])
    # ops.pipeline_stage_runs
    _dual_insert(sq, pg_cur, "ops", "pipeline_stage_runs",
        ["business_date", "stage", "canonical_run_id", "status", "cursor_key", "lease_owner", "lease_expires_at"],
        [
            ("2026-12-25", "screener_v2", "run-1", "success", "done", "owner-1", "2099-01-01 00:00:00"),
            ("2026-12-25", "post_screener_continuation", "run-1", "running", "start", "owner-1", "2099-01-01 00:00:00"),
        ])
    # ops.canonical_adjusted_rebase_repairs_v1 (2 open rows tied on created_at!)
    _dual_insert(sq, pg_cur, "ops", "canonical_adjusted_rebase_repairs_v1",
        ["run_id", "event_id", "business_date", "window_start", "status", "rebased_total", "repaired_count",
         "remaining_count", "repair_statements", "remaining_statements_estimate", "anchor_dates_json",
         "kbreak_dates_json", "repaired_symbols_json", "created_at", "event_closed_at"],
        [
            ("rb-run-1", "ev-1", "2026-12-24", "2026-12-20", "applied", 10, 5, 5, 100, 100, '["2026-12-18"]', '[]', '["2330"]', "2026-12-24 12:00:00", None),
            ("rb-run-2", "ev-2", "2026-12-24", "2026-12-20", "applied", 8, 4, 4, 80, 80, '["2026-12-19"]', '[]', '["2317"]', "2026-12-24 12:00:00", None),
        ])

    # paper.l4_portfolio_plans_v1 (for d12_allocator_replay.py & r13_allocator_archive_replay.py; SA #4)
    _dual_insert(sq, pg_cur, "paper", "l4_portfolio_plans_v1",
        ["plan_id", "account_id", "signal_date", "policy_identity", "activated", "allocation_snapshot_id", "payload_json"],
        [
            ("plan-1", 1, "2026-12-23", "pid-1", 1, "snap-1", '{"weights":{"2330":0.5}}'),
            ("plan-2", 1, "2026-12-23", "pid-1", 1, "snap-2", '{"weights":{"2330":0.5}}'),  # duplicate date tests DISTINCT
            ("plan-3", 1, "2026-12-24", "pid-1", 0, "snap-3", '{"weights":{"2330":0.5}}'),  # activated=0 excluded
            ("plan-4", 1, "2026-12-25", "pid-1", 1, "snap-4", '{"weights":{"2330":0.5}}'),
        ])
    # market.canonical_market_daily + stock_prices for rights_adj catalog pairs (symbol 3149, stock_id 42; SA #3)
    ra_dates = ["2026-07-13", "2026-07-14", "2026-07-15", "2026-07-16", "2026-07-17", "2026-07-20"]
    ra_closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    _dual_insert(sq, pg_cur, "market", "canonical_market_daily",
        ["stock_id", "date", "open", "high", "low", "close", "adj_open", "adj_high", "adj_low", "adj_close", "volume", "source", "lineage_json", "as_of_date"],
        [
            ("3149", d, c, c, c, c, c * 1.3 * 0.99, c * 1.3, c * 1.3, c * 1.3, 1000.0, "finlab.price", "{}", "2026-07-20")
            for d, c in zip(ra_dates, ra_closes)
        ])
    _dual_insert(sq, pg_cur, "market", "stock_prices",
        ["id", "stock_id", "date", "open", "high", "low", "close", "adj_close", "volume"],
        [
            (4200 + i, 42, d, c, c, c, c, c * 1.3, 1000)
            for i, (d, c) in enumerate(zip(ra_dates, ra_closes))
        ])

    # Advance PG serial/identity sequences past explicitly seeded IDs so subsequent INSERTs never collide
    for dom, tbl in (
        ("core", "stocks"), ("core", "market_risk"), ("core", "daily_recommendations"),
        ("learning", "model_accuracy"), ("learning", "predictions"),
        ("market", "market_breadth"), ("market", "stock_prices"), ("market", "technical_indicators"),
        ("market", "chip_data"), ("market", "margin_data"), ("market", "shareholding"),
        ("market", "monthly_revenue"), ("market", "source_quality_metrics"), ("market", "financials"),
        ("ops", "source_diff_report"),
    ):
        pg_cur.execute(
            f"SELECT setval(pg_get_serial_sequence('{dom}.{tbl}', 'id'), COALESCE((SELECT MAX(id) FROM {dom}.{tbl}), 1), true)"
        )


class TestP2MarketCoreItemBParityLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        assert_safe_local_test_dsn(PG_DSN)
        cls.pairs = load_all_item_b_sql_pairs(REPO_ROOT)

    def _fresh_dual_env(self) -> tuple[dict[str, sqlite3.Connection], psycopg.Connection[Any]]:
        pg_conn = psycopg.connect(PG_DSN, autocommit=True)
        sq_map: dict[str, sqlite3.Connection] = {}
        for dom in DOMAINS:
            sq_map[dom] = bootstrap_domain_schemas_for_parity(dom, pg_conn, repo_root=REPO_ROOT)
        with pg_conn.cursor() as cur:
            _seed_all_domains(sq_map, cur)
        for conn in sq_map.values():
            conn.commit()
        return sq_map, pg_conn

    def test_01_all_138_item_b_pairs_sqlite_vs_pg_parity(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        try:
            covered: set[str] = set()
            with pg_conn.cursor() as pg_cur:

                def check_read(sid: str, params: list[Any], *, unordered: bool = False) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
                    p = self.pairs[sid]
                    covered.add(sid)
                    sq_rows = _sq_exec(sq[p.domain], p.d1_sql, params)
                    pg_rows = _pg_exec(pg_cur, p.pg_sql, params)
                    self.assertEqual(
                        _norm_rows(sq_rows, unordered=unordered),
                        _norm_rows(pg_rows, unordered=unordered),
                        f"READ parity mismatch for {sid} params={params}",
                    )
                    return sq_rows, pg_rows

                def check_write(
                    sid: str,
                    table: str,
                    param_batches: list[list[Any]],
                    *,
                    normalize_now_cols: set[str] | None = None,
                    ignore_id: bool = False,
                ) -> None:
                    p = self.pairs[sid]
                    covered.add(sid)
                    for params in param_batches:
                        sq[p.domain].execute(p.d1_sql, params)
                        _pg_exec(pg_cur, p.pg_sql, params)
                    sq[p.domain].commit()
                    sq_all, pg_all = _dump_full_table(sq[p.domain], pg_cur, p.domain, table, normalize_now_cols=normalize_now_cols)
                    if ignore_id:
                        sq_all = sorted([{k: v for k, v in r.items() if k != "id"} for r in sq_all], key=lambda r: json.dumps(r, sort_keys=True, default=str))
                        pg_all = sorted([{k: v for k, v in r.items() if k != "id"} for r in pg_all], key=lambda r: json.dumps(r, sort_keys=True, default=str))
                    self.assertEqual(sq_all, pg_all, f"WRITE full-table parity mismatch for {sid} on {p.domain}.{table}")

                # ── 1. worker/src/lib/schedulerPolicy.ts (1) ──
                r_hit, _ = check_read("scheduler_policy.next_tw_trading_date_session", ["2026-12-25"])
                self.assertEqual(len(r_hit), 1)
                r_miss, _ = check_read("scheduler_policy.next_tw_trading_date_session", ["2026-12-26"])
                self.assertEqual(len(r_miss), 0)

                # ── 2. ml-controller/services/payload_builder.py (14) ──
                check_read("payload.market_risk", ["2026-12-25"])
                check_read("payload.market_breadth", ["2026-12-25"])
                check_read("payload.stock_prices_2id_5y", [1, 2, "2026-12-25", "2026-12-25"])
                check_read("payload.canonical_prices_2sym_5y", ["2330", "2317", "2026-12-25", "2026-12-25", "2026-12-25"])
                r_ind, _ = check_read("payload.indicators_2id_5y", [1, 2, "2026-12-25", "2026-12-25"])
                self.assertIn("macdHist", r_ind[0])
                check_read("payload.chip_data_2sym", ["2330", "2317", "2026-12-25", "-1 years", "2026-12-25"])
                check_read("payload.canonical_chip_2sym", ["2330", "2317", "2026-12-25", "-1 years", "2026-12-25", "2026-12-25"])
                check_read("payload.canonical_broker_flow_2sym", ["2330", "2317", "2026-12-25", "-1 years", "2026-12-25", "2026-12-25"])
                check_read("payload.model_accuracy_2id", [1, 2], unordered=True)
                check_read("payload.margin_latest_2id", [1, 2, "2026-12-25"], unordered=True)
                r_sh, _ = check_read("payload.shareholding_latest_2id", [1, 2, "2026-12-25", "2026-12-25"], unordered=True)
                # Stock 1 created_at 17:00 UTC (+8h=Dec 26) must be excluded, falling back to Dec 20 (12.5)!
                self.assertEqual({r["stock_id"]: r["retail_pct"] for r in r_sh}, {1: 12.5, 2: 22.3})
                check_read("payload.canonical_revenue_latest_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"], unordered=True)
                check_read("payload.canonical_fundamentals_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"])
                check_read("payload.finlab_taxonomy_industry_tags", ["2026-12-25"], unordered=True)

                # ── 3. worker/src/lib/updateOrchestrator.ts (54) ──
                check_read("uo.finlab_stats_latest_date.canonical_market_daily", [])
                check_read("uo.finlab_stats_count_latest.canonical_market_daily", ["2026-12-25"])
                check_read("uo.finlab_stats_count_target.canonical_market_daily", ["2026-12-25"])
                check_read("uo.finlab_stats_latest_date.canonical_chip_daily", [])
                check_read("uo.finlab_stats_count_latest.canonical_chip_daily", ["2026-12-25"])
                check_read("uo.finlab_stats_count_target.canonical_chip_daily", ["2026-12-25"])
                check_read("uo.finlab_stats_latest_date.canonical_institutional_amount_daily", [])
                check_read("uo.finlab_stats_count_latest.canonical_institutional_amount_daily", ["2026-12-25"])
                check_read("uo.finlab_stats_count_target.canonical_institutional_amount_daily", ["2026-12-25"])

                check_read("uo.regime_context_daily_counts", ["2026-12-25"], unordered=True)
                check_read("uo.regime_context_receipt_row_count", ["finlab-20261225-", "finlab-20261225-~", "2026-12-25"])
                check_read("uo.source_key_canonical_parity_readiness", ["2026-12-25", "price", "close"])
                check_read("uo.trading_restrictions_quality_readiness", ["2026-12-25"])
                check_read("uo.trading_restrictions_canonical_readiness", ["2026-12-25", "2026-12-25"])
                check_read("uo.evening_twii_index_count", ["2026-12-25"])
                check_read("uo.evening_twoii_index_count", ["2026-12-25"])
                check_read("uo.evening_futures_count", ["2026-12-25"])
                check_read("uo.evening_market_summary_count", ["2026-12-25"])
                check_read("uo.evening_fundamental_pe_count", ["2026-12-25", "2026-12-25"])
                check_read("uo.evening_fundamental_pb_count", ["2026-12-25", "2026-12-25"])
                check_read("uo.fetched_finlab_source_lanes", ["finlab-20261225-%"], unordered=True)
                check_read("uo.source_key_report_for_target_2lanes", ["2026-12-25", "price", "chip"], unordered=True)
                check_read("uo.sync_legacy_canonical_prices", ["2026-12-25"], unordered=True)
                check_read("uo.sync_legacy_canonical_chips", ["2026-12-25"], unordered=True)
                check_read("uo.sync_market_breadth_current_vs_prev", ["2026-12-25"], unordered=True)
                check_read("uo.ensure_daily_market_breadth_read", ["2026-12-25"])
                check_read("uo.sync_legacy_revenue_read_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"], unordered=True)
                check_read("uo.finlab_legacy_valuation_mirror_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"], unordered=True)
                check_read("uo.watchlist_price_depth_probe", [1])
                check_read("uo.load_finalize_lock", ["indicator-finalize:2026-12-25:r1"])
                check_read("uo.has_successful_screener_run", ["2026-12-25"])
                check_read("uo.has_pipeline_evidence_predictions", ["2026-12-25"])
                check_read("uo.has_pipeline_evidence_recommendations", ["2026-12-25"])
                check_read("uo.execution_ticket_read", ["tkt-1", "run-1", "2026-12-25", "evening-chain"])
                check_read("uo.screener_stage_status_read", ["2026-12-25"])
                check_read("uo.strategy_label_matrix_run_read", ["2026-12-25", "run-20261225"])
                check_read("uo.strategy_decision_prefill_count", ["2026-12-25", "run-20261225"])
                r_shrd, _ = check_read("uo.shard_stocks_scan", [0, 2, 1, 10])
                # Must exclude US (id=4) and return odd ids > 0 (id=1 '2330', id=3 '0050', id=5 '6488')
                self.assertEqual([r["symbol"] for r in r_shrd], ["2330", "0050", "6488"])

                # updateOrchestrator.ts writes (16)
                check_write("uo.sync_legacy_stock_prices_upsert", "stock_prices", [
                    [1, "2026-12-25", 1050.0, 1065.0, 1045.0, 1060.0, 1060.0, 22000, 1058.0],
                    [1, "2026-12-25", 1051.0, 1066.0, 1046.0, 1061.0, None, 22100, 1059.0],
                ], ignore_id=True)
                check_write("uo.sync_legacy_chip_data_upsert", "chip_data", [
                    ["2330", "2026-12-25", 5000, 3500, 1500, 900, 500, 400, 300, 200, 100, 15200, 750],
                    ["2330", "2026-12-25", None, None, 1600, None, None, None, None, None, None, None, None],
                ], ignore_id=True)
                check_write("uo.sync_legacy_margin_data_upsert", "margin_data", [
                    [1, "2026-12-25", 15500, 760, 0.049],
                    [2, "2026-12-25", 21900, 1100, 0.050],
                ], ignore_id=True)
                check_write("uo.sync_market_breadth_upsert", "market_breadth", [
                    ["2026-12-25", 460, 240, 50, 0.657, 750, 1],
                ])
                check_write("uo.sync_legacy_monthly_revenue_upsert", "monthly_revenue", [
                    [1, "2026-12-10", 296000.0, 28.5, 5.5],
                    [2, "2026-12-10", 650000.0, 12.1, 1.5],
                ], ignore_id=True)
                check_write("uo.sync_legacy_financials_valuation_upsert", "financials", [
                    [1, 1, "2026Q4", 22.5, 6.8, 1.8],
                    [5, 5, "2026Q4", 18.0, 3.1, 2.5],
                ], ignore_id=True)
                check_write("uo.acquire_finalize_lock", "scheduler_locks", [
                    ["indicator-finalize:2026-12-25:r1", "owner-2", "2026-12-25", "r1", "2026-12-25T10:10:00Z", "2026-12-25T10:40:00Z"],  # blocked (unexpired)
                    ["indicator-finalize:2026-12-25:r1", "owner-2", "2026-12-25", "r1", "2026-12-25T10:35:00Z", "2026-12-25T11:05:00Z"],  # takes over expired
                ])
                check_write("uo.renew_finalize_lock", "scheduler_locks", [
                    ["2026-12-25T11:30:00Z", "indicator-finalize:2026-12-25:r1", "owner-2", "2026-12-25", "r1", "2026-12-25T10:40:00Z"],
                ])
                check_write("uo.take_over_finalize_lock", "scheduler_locks", [
                    ["owner-3", "2026-12-25T12:00:00Z", "indicator-finalize:2026-12-25:r1", "owner-2", "2026-12-25", "r1", "2026-12-25T10:50:00Z"],
                ])
                check_write("uo.official_market_breadth_upsert", "market_breadth", [
                    ["2026-12-26", 480, 220, 40, 0.685],
                ])
                check_write("uo.official_financials_valuation_update", "financials", [
                    [23.1, 7.0, 1.75, 1, 1],
                ], ignore_id=True)
                check_write("uo.official_financials_valuation_insert_if_missing", "financials", [
                    [2, "2026Q4", 15.2, 1.9, 3.2, 2],  # stock 2 has no Q row -> inserts
                    [1, "2026Q4", 99.0, 9.9, 9.9, 1],  # stock 1 already has Q row -> no-op
                ], ignore_id=True)
                check_write("uo.official_monthly_revenue_upsert", "monthly_revenue", [
                    [2, "2026-12-10", 655000.0, 12.8, 2.0],
                ], ignore_id=True)
                check_write("uo.official_financials_quarterly_upsert", "financials", [
                    [1, "2026Q3", 12.6, None, 29.8, 360000.0, 320000.0, 6000000.0, 2100000.0],
                    [2, "2026Q4", 3.5, 1800000.0, 11.2, 55000.0, 45000.0, 4000000.0, 2400000.0],
                ], ignore_id=True)
                check_write("uo.execution_ticket_update_auth_reminder", "scheduler_execution_tickets_v1", [
                    ["2026-12-25T14:00:00Z", "tkt-1", "run-1"],
                ])
                check_write("uo.post_screener_guard_cursor_update", "pipeline_stage_runs", [
                    ["post_screener:step2", "2026-12-25", "post_screener_continuation", "run-1", "owner-1"],
                ], normalize_now_cols={"updated_at"})

                # ── 4. tools/finlab_macro_context_snapshot.py (2) ──
                check_write("finlab_macro.source_quality_upsert", "source_quality_metrics", [
                    ["finlab", "tw_total_pmi", "2026-12-25", "ok", 0.0, 0.0, "ok", 0.95, "2026-12-25", '{"v":52.4}'],
                    ["finlab", "tw_total_pmi", "2026-12-25", "partial", 0.1, 0.0, "ok", 0.95, "2026-12-25", '{"v":52.5}'],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_macro.canonical_regime_context_upsert", "canonical_regime_context_daily", [
                    ["2026-12-25", "tw_total_pmi", "manufacturing_pmi", "market", 52.8, None, "finlab.tw_total_pmi", '{"s":1}', "2026-12-25"],
                    ["2026-12-26", "tw_total_pmi", "manufacturing_pmi", "market", 53.0, None, "finlab.tw_total_pmi", '{"s":2}', "2026-12-26"],
                ])

                # ── 5. tools/finlab_revenue_monthly_release.py (1) ──
                check_read("finlab_rev_release.d1_gate", ["2026-11-10", "2026-12-10"], unordered=True)

                # ── 6. scripts/deploy_worker_with_provenance.mjs (10) ──
                for sid in (
                    "deploy_preflight.ops_tickets",
                    "deploy_preflight.core_market_risk_quality",
                    "deploy_preflight.market_regime_revisions",
                    "deploy_preflight.market_momentum_pool_def",
                    "deploy_preflight.paper_intraday_nav_risk",
                    "deploy_preflight.ops_artifact_deletion_claims",
                    "deploy_preflight.learning_s12_cold_batches",
                    "deploy_preflight.learning_s12_cold_identities",
                    "deploy_preflight.learning_s12_cold_rewards",
                ):
                    r_zero, _ = check_read(sid, [])
                    self.assertEqual(r_zero, [])

                # deploy_preflight.ops_allocator_index: verify live PG16 indexdef passes JS verifier helper!
                p_idx = self.pairs["deploy_preflight.ops_allocator_index"]
                covered.add("deploy_preflight.ops_allocator_index")
                sq_idx = _sq_exec(sq["ops"], p_idx.d1_sql, [])
                pg_idx = _pg_exec(pg_cur, p_idx.pg_sql, [])
                self.assertEqual(len(sq_idx), 1)
                self.assertEqual(len(pg_idx), 1)
                pg_indexdef = pg_idx[0]["sql"]
                # Verify real production JS function `isValidAllocatorForecastIndexPgDef` accepts live PG16 output & rejects non-partial!
                mjs_src = (REPO_ROOT / "scripts/deploy_worker_with_provenance.mjs").read_text(encoding="utf-8-sig")
                m_fn = re.search(r"export function isValidAllocatorForecastIndexPgDef[\s\S]+?\n\}", mjs_src)
                self.assertIsNotNone(m_fn)
                js_fn = m_fn.group(0).replace("export function", "function")
                js_probe = (
                    f"{js_fn}\n"
                    f"const good = isValidAllocatorForecastIndexPgDef({json.dumps(pg_indexdef)});\n"
                    f"const bad = isValidAllocatorForecastIndexPgDef('CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references (owner_id, artifact_id)');\n"
                    f"if (!good || bad) process.exit(2);\n"
                )
                res_js = subprocess.run(["node", "-e", js_probe], capture_output=True, text=True)
                self.assertEqual(res_js.returncode, 0, f"JS indexdef verifier failed: {res_js.stderr}")

                # ── 7. tools/finlab_v4_remote_backfill.py (42) ──
                check_read("finlab_bf.read_ready_source_key_artifacts_2fields", ["2026-12-25", "price", "close", "open"], unordered=True)
                check_read("finlab_bf.count_stock_prices", ["2026-12-01"])
                check_read("finlab_bf.count_chip_data", ["2026-12-01"])
                check_read("finlab_bf.count_monthly_revenue", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_market_daily", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_chip_daily", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_institutional_amount", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_market_index", ["2026-12-01"])
                # Test MAX(?, released_floor) with param < floor, param > floor, AND param = None (NULL parity!)
                for param in (["2026-12-01"], ["2026-12-20"], [None]):
                    check_read("finlab_bf.count_canonical_futures", param)
                    check_read("finlab_bf.count_canonical_regime_context", param)
                    check_read("finlab_bf.count_canonical_broker_rank", param)
                check_read("finlab_bf.count_canonical_market_summary", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_revenue_monthly", ["2026-12-01"])
                check_read("finlab_bf.count_canonical_broker_flow", ["2026-12-01"])
                # canonical_lineage_storage_probe: column-existence probe across 6 tables (ignores column labels, asserts 1 row of 6 NULLs)
                p_lin = self.pairs["finlab_bf.canonical_lineage_storage_probe"]
                covered.add("finlab_bf.canonical_lineage_storage_probe")
                sq_lin = _sq_exec(sq["market"], p_lin.d1_sql, [])
                pg_lin = _pg_exec(pg_cur, p_lin.pg_sql, [])
                self.assertEqual(len(sq_lin), 1)
                self.assertEqual(len(pg_lin), 1)
                self.assertEqual(list(sq_lin[0].values()), [None] * 6)
                self.assertEqual(list(pg_lin[0].values()), [None] * 6)
                check_read("finlab_bf.load_open_rebase_events", [])
                check_read("finlab_bf.rebase_max_date", [])
                check_read("finlab_bf.rebase_anchor_rows_2dates", ["2026-12-24", "2026-12-25"], unordered=True)
                check_read("finlab_bf.rebase_kbreak_rows_2sym", ["2330", "2317", "2026-12-01", "2026-12-26"], unordered=True)
                check_read("finlab_bf.rebase_core_identities_2sym", ["2330", "2317"], unordered=True)
                check_read("finlab_bf.load_regime_context_released_floors", [], unordered=True)
                check_read("finlab_bf.core_stocks_listing_columns_probe", [])

                # core_stocks_listing_trigger_probe: verify live PG16 trigger def + verifier helper + real trigger abort!
                p_trg = self.pairs["finlab_bf.core_stocks_listing_trigger_probe"]
                covered.add("finlab_bf.core_stocks_listing_trigger_probe")
                sq_trg = _sq_exec(sq["core"], p_trg.d1_sql, [])
                pg_trg = _pg_exec(pg_cur, p_trg.pg_sql, [])
                self.assertEqual(len(sq_trg), 1)
                self.assertEqual(len(pg_trg), 1)
                fb_ns = _load_python_pg_namespace("tools/finlab_v4_remote_backfill.py", REPO_ROOT)
                verify_fn = fb_ns["verify_stocks_listing_capture_conflict_pg_trigger"]
                self.assertTrue(verify_fn(pg_trg[0]["sql"]))
                self.assertFalse(verify_fn("CREATE TRIGGER unrelated ON core.stocks"))
                # Live PG16 trigger execution proof: conflicting checksum on same listing_observed_at MUST abort!
                with self.assertRaises(pg_errors.RaiseException) as ctx:
                    pg_cur.execute(
                        "UPDATE core.stocks SET listing_observed_at=%s, listing_checksum=%s WHERE id=1",
                        ("2026-12-01T00:00:00Z", "conflict_chk"),
                    )
                self.assertIn("stocks_listing_capture_conflict", str(ctx.exception))

                # finlab_v4_remote_backfill.py writes (19)
                check_write("finlab_bf.backfill_runs_upsert", "finlab_backfill_runs", [
                    ["run-bf-1", "2026-12-25T12:00:00Z", 5, 10, 5000, 0, 0, "chk1", "ready", '{"a":1}'],
                    ["run-bf-1", "2026-12-25T12:05:00Z", 5, 10, 5100, 2, 0, "chk2", "ready", '{"a":2}'],
                ])
                check_write("finlab_bf.source_diff_report_insert", "source_diff_report", [
                    ["run-bf-1", "chip", "finlab", "2026-12-25T12:00:00Z", 1800, 1799, 1799, 1, 0, 0, 0, '{"ok":true}', "chk-d2"],
                ], ignore_id=True)
                check_write("finlab_bf.gap_fill_candidates_insert", "gap_fill_candidates", [
                    ["run-bf-1", "price", "canonical_market_daily", "2330", "2330", "2026-12-25", "LISTED_OTC", "close", "1060", "1059", "finlab.price", "{}", "pending", "2026-12-25T12:00:00Z"],
                ], ignore_id=True)
                check_write("finlab_bf.summary_source_quality_upsert", "source_quality_metrics", [
                    ["finlab", "price", "2026-12-25", "ok", 0.0, 0.0, "ok", 0.99, "2026-12-25", '{"n":1800}'],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.source_key_attempts_insert", "source_key_attempts", [
                    ["run-bf-1", "2026-12-25", "price", "canonical_market_daily", "close", "price:收盤價", "finlab", 1,
                     "ok", 1800, 1800, "2026-12-25", "gs://b/a", "/tmp/a", "sha-a", None, None, "2026-12-25T12:00:00Z", "{}"],
                ], ignore_id=True)
                check_write("finlab_bf.source_key_report_upsert", "source_key_report", [
                    # Attempt to overwrite existing ok row with error -> MUST preserve ok fields, increment attempt_count!
                    ["2026-12-25", "price", "close", "price:收盤價", "finlab", "canonical_market_daily", 1, "error",
                     0, 0, None, None, None, None, "run-bad", "E500", "boom", "2026-12-25T12:05:00Z", '{"err":1}'],
                    # Fresh row insert
                    ["2026-12-25", "price", "open", "price:開盤價", "finlab", "canonical_market_daily", 1, "ok",
                     1800, 1800, "2026-12-25", "gs://b/o", "/tmp/o", "sha-o", "run-2", None, None, "2026-12-25T12:06:00Z", "{}"],
                ], normalize_now_cols={"updated_at"})
                check_write("finlab_bf.trading_restrictions_upsert", "canonical_trading_restrictions", [
                    ["2330", "attention", "2026-12-20", "2026-12-30", "2026-12-20", "attn-upd", "https://ex/1b", '{"u":1}'],
                    ["6488", "disposition", "2026-12-25", "2027-01-05", "2026-12-25", "disp", "https://ex/2", '{"u":2}'],
                ], normalize_now_cols={"updated_at"})
                check_write("finlab_bf.restrictions_source_quality_upsert", "source_quality_metrics", [
                    ["finlab", "trading_restrictions", "2026-12-25", "ok", 0.0, 0.0, "ok", 0.99, "2026-12-25", '{"rows":3}'],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.trading_restrictions_cleanup_delete", "canonical_trading_restrictions", [
                    ["2026-12-01"],
                ], normalize_now_cols={"updated_at"})
                check_write("finlab_bf.cnyes_evidence_insert_primary", "external_evidence_items", [
                    ["Title 1", "2026-12-25T08:00:00Z", "https://anue/1", '["2330"]', 0.9, "chk-e1", '{"a":1}', "https://anue/1", "2026-12-25T08:00:00Z"],
                    ["Title 1 dup", "2026-12-25T08:00:00Z", "https://anue/1", '["2330"]', 0.9, "chk-e1b", '{"a":2}', "https://anue/1", "2026-12-25T08:00:00Z"],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.cnyes_evidence_insert_fallback", "external_evidence_items", [
                    ["Title 2", "2026-12-25T09:00:00Z", "https://anue/2", '["2317"]', 0.88, "chk-e2", '{"b":1}', "https://anue/2", "2026-12-25T09:00:00Z"],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.rebase_stock_prices_mirror_update", "stock_prices", [
                    [1048.5, 1, "2026-12-20"],
                ], ignore_id=True)
                check_write("finlab_bf.report_partial_rebase_log", "system_logs", [
                    ["warn", "finlab-adjusted-rebase", "partial msg", '{"rem":5}'],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.report_unverified_rebase_log", "system_logs", [
                    ["warn", "finlab-adjusted-rebase", "unverified msg", '{"st":"unverified"}'],
                ], normalize_now_cols={"created_at"}, ignore_id=True)
                check_write("finlab_bf.rebase_close_event", "canonical_adjusted_rebase_repairs_v1", [
                    ["ev-1"],
                ], normalize_now_cols={"created_at", "event_closed_at"})
                check_write("finlab_bf.rebase_plan_upsert", "canonical_adjusted_rebase_repairs_v1", [
                    ["rb-run-3", "ev-3", "2026-12-25", "2026-12-21", 2, 2, 0, 40, 0, '["2026-12-20"]', '[]', '["2330","2317"]'],
                    ["rb-run-4", "ev-4", "2026-12-25", "2026-12-21", 3, 1, 2, 20, 40, '["2026-12-20"]', '[]', '["2330"]'],
                    ["rb-run-5", "ev-5", "2026-12-25", "2026-12-21", 1, 1, 0, 10, 0, '["2026-12-20"]', '[]', '["6488"]'],
                ], normalize_now_cols={"created_at", "event_closed_at"})
                check_write("finlab_bf.rebase_mark_applied_close", "canonical_adjusted_rebase_repairs_v1", [
                    ["rb-run-3"],
                ], normalize_now_cols={"created_at", "applied_at", "event_closed_at"})
                check_write("finlab_bf.rebase_mark_applied_open", "canonical_adjusted_rebase_repairs_v1", [
                    ["rb-run-4"],
                ], normalize_now_cols={"created_at", "applied_at", "event_closed_at"})
                check_write("finlab_bf.rebase_mark_write_failed", "canonical_adjusted_rebase_repairs_v1", [
                    ["rb-run-5"],
                ], normalize_now_cols={"created_at", "applied_at", "event_closed_at"})

                # ── 8. tools/d12_allocator_replay.py (2; SA #4) ──
                r_d12_sd, _ = check_read("d12_replay.signal_dates", ["2026-12-20", "2026-12-26"])
                self.assertEqual([r["signal_date"] for r in r_d12_sd], ["2026-12-23", "2026-12-25"])
                r_d12_ns, _ = check_read("d12_replay.market_next_session", ["2026-12-24"])
                self.assertEqual(r_d12_ns, [{"entry": "2026-12-25"}])
                r_d12_ns_none, _ = check_read("d12_replay.market_next_session", ["2026-12-26"])
                self.assertEqual(r_d12_ns_none, [{"entry": None}])

                # ── 9. tools/r13_allocator_archive_replay.py (2; SA #4) ──
                r_r13_ns, _ = check_read("r13_replay.market_next_session", ["2026-12-24"])
                self.assertEqual(r_r13_ns, [{"entry": "2026-12-25"}])
                r_r13_sd, _ = check_read("r13_replay.signal_dates", ["2026-12-20", "2026-12-26"])
                self.assertEqual([r["signal_date"] for r in r_r13_sd], ["2026-12-23", "2026-12-25"])

                # ── 10. tools/finlab_rights_adjustment.py (10; SA #3) ──
                r_fs_c, _ = check_read("rights_adj.first_stored_canonical", [])
                self.assertEqual(r_fs_c, [{"tbl": "canonical_market_daily", "symbol": "3149", "first_date": "2026-07-13"}])
                r_fs_s, _ = check_read("rights_adj.first_stored_stock_prices", [])
                self.assertEqual(r_fs_s, [{"tbl": "stock_prices", "symbol": "3149", "first_date": "2026-07-13"}])
                r_pv_c, _ = check_read("rights_adj.preview_canonical", [])
                self.assertEqual(r_pv_c[0]["state"], "pending")
                r_pv_s, _ = check_read("rights_adj.preview_stock_prices", [])
                self.assertEqual(r_pv_s[0]["state"], "pending")
                # explain pairs execute cleanly on both SQLite and PG16
                for exp_sid in ("rights_adj.explain_canonical", "rights_adj.explain_stock_prices"):
                    p_exp = self.pairs[exp_sid]
                    covered.add(exp_sid)
                    self.assertTrue(len(_sq_exec(sq["market"], p_exp.d1_sql, [])) >= 1)
                    self.assertTrue(len(_pg_exec(pg_cur, p_exp.pg_sql, [])) >= 1)
                # apply -> preview shows applied -> rollback -> preview shows pending (full-table parity!)
                check_write("rights_adj.apply_canonical", "canonical_market_daily", [[]], normalize_now_cols={"created_at"})
                check_write("rights_adj.apply_stock_prices", "stock_prices", [[]], normalize_now_cols={"created_at"})
                r_pv_c2, _ = check_read("rights_adj.preview_canonical", [])
                self.assertEqual(r_pv_c2[0]["state"], "applied")
                r_pv_s2, _ = check_read("rights_adj.preview_stock_prices", [])
                self.assertEqual(r_pv_s2[0]["state"], "applied")
                check_write("rights_adj.rollback_canonical", "canonical_market_daily", [[]], normalize_now_cols={"created_at"})
                check_write("rights_adj.rollback_stock_prices", "stock_prices", [[]], normalize_now_cols={"created_at"})
                r_pv_c3, _ = check_read("rights_adj.preview_canonical", [])
                self.assertEqual(r_pv_c3[0]["state"], "pending")
                r_pv_s3, _ = check_read("rights_adj.preview_stock_prices", [])
                self.assertEqual(r_pv_s3[0]["state"], "pending")

            self.assertEqual(covered, set(self.pairs.keys()), f"Uncovered pairs: {set(self.pairs.keys()) - covered}")
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_02_tie_breakers_under_seq_scan_ctid_perturbation_and_flip_mutation_red(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        try:
            # Perturb PG heap ctid order by updating earlier PK rows so they move to the end of heap pages
            # (finlab_materialization_receipts_v1 is immutable by trigger, so its rows are already seeded in reverse PK heap order)
            with pg_conn.cursor() as cur:
                cur.execute("UPDATE market.canonical_revenue_monthly SET revenue = revenue WHERE stock_id = '2317' AND source = 'finlab.monthly_revenue'")
                cur.execute("UPDATE market.canonical_fundamental_features SET eps = eps WHERE stock_id = '2330' AND source = 'finlab.daily_valuation'")
                cur.execute("UPDATE market.finlab_taxonomy_tags SET as_of_date = as_of_date WHERE symbol = '2330' AND tag = 'foundry'")
                cur.execute("UPDATE ops.source_key_report SET rows = rows WHERE api_key = 'price:收盤價'")
                cur.execute("UPDATE ops.screener_funnel_runs SET status = status WHERE run_id = 'scr-run-a'")
                cur.execute("UPDATE learning.predictions SET horizon = horizon WHERE id = 101")
                cur.execute("UPDATE core.daily_recommendations SET ml_score = ml_score WHERE id = 11")
                cur.execute("UPDATE ops.canonical_adjusted_rebase_repairs_v1 SET status = status WHERE run_id = 'rb-run-1'")

            cases: list[tuple[str, list[Any], str, str, bool]] = [
                ("payload.canonical_revenue_latest_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"], "r.source ASC", "r.source DESC", True),
                ("payload.canonical_fundamentals_2sym", ["2330", "2317", "2026-12-25", "2026-12-25"], "f.source ASC", "f.source DESC", False),
                ("payload.finlab_taxonomy_industry_tags", ["2026-12-25"], "tag ASC, tag_type ASC, source ASC", "tag DESC, tag_type ASC, source ASC", True),
                ("uo.regime_context_receipt_row_count", ["finlab-20261225-", "finlab-20261225-~", "2026-12-25"], "receipt_id ASC", "receipt_id DESC", False),
                ("uo.source_key_canonical_parity_readiness", ["2026-12-25", "price", "close"], "api_key ASC", "api_key DESC", False),
                ("uo.has_successful_screener_run", ["2026-12-25"], "run_id ASC", "run_id DESC", False),
                ("uo.has_pipeline_evidence_predictions", ["2026-12-25"], "ORDER BY id ASC", "ORDER BY id DESC", False),
                ("uo.has_pipeline_evidence_recommendations", ["2026-12-25"], "ORDER BY id ASC", "ORDER BY id DESC", False),
                ("finlab_bf.load_open_rebase_events", [], "run_id ASC", "run_id DESC", False),
            ]
            with pg_conn.cursor() as cur:
                for sid, params, orig_tok, flipped_tok, unordered in cases:
                    p = self.pairs[sid]
                    self.assertIn(orig_tok, p.pg_sql, f"{sid} missing expected tie-breaker {orig_tok!r}")
                    sq_rows = _norm_rows(_sq_exec(sq[p.domain], p.d1_sql, params), unordered=unordered)

                    cur.execute("BEGIN")
                    cur.execute("SET LOCAL enable_indexscan = off")
                    cur.execute("SET LOCAL enable_bitmapscan = off")
                    pg_rows = _norm_rows(_pg_exec(cur, p.pg_sql, params), unordered=unordered)
                    flipped_sql = p.pg_sql.replace(orig_tok, flipped_tok, 1)
                    pg_flipped = _norm_rows(_pg_exec(cur, flipped_sql, params), unordered=unordered)
                    cur.execute("COMMIT")

                    self.assertEqual(sq_rows, pg_rows, f"Tie-breaker parity failed under seq-scan+ctid perturbation for {sid}")
                    self.assertNotEqual(pg_rows, pg_flipped, f"Flipping tie-breaker on {sid} did NOT fail RED!")
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_03_live_sql_mutation_red(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        try:
            mutations = [
                ("scheduler_policy.next_tw_trading_date_session", ["2026-12-25"], "stock_id = '0050'", "stock_id = '9999'"),
                ("payload.shareholding_latest_2id", [1, 2, "2026-12-25", "2026-12-25"], "'+8 hours'", "'+0 hours'"),
                ("uo.shard_stocks_scan", [0, 2, 1, 10], "(id % $2) = $3", "(id % $2) <> $3"),
                ("finlab_bf.count_canonical_futures", ["2026-12-01"], "right(MAX(artifact_id), 10)", "left(MAX(artifact_id), 10)"),
            ]
            with pg_conn.cursor() as cur:
                for sid, params, old_s, new_s in mutations:
                    p = self.pairs[sid]
                    self.assertIn(old_s, p.pg_sql)
                    sq_rows = _norm_rows(_sq_exec(sq[p.domain], p.d1_sql, params), unordered=True)
                    mut_rows = _norm_rows(_pg_exec(cur, p.pg_sql.replace(old_s, new_s), params), unordered=True)
                    self.assertNotEqual(sq_rows, mut_rows, f"Live mutation on {sid} did not fail RED!")
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_04_real_2conn_pg16_lock_drop_red_proofs(self) -> None:
        """Real 2-connection PG16 race & lock-drop RED proofs using actual production PG SQL constants."""
        uo_consts = extract_ts_constants("worker/src/lib/updateOrchestrator.ts", REPO_ROOT)
        fb_ns = _load_python_pg_namespace("tools/finlab_v4_remote_backfill.py", REPO_ROOT)

        # ---- Proof 1: market.financials (updateOrchestrator.ts) ----
        # Conn A inserts quarterly row ('2026Q4') via OFFICIAL_FINANCIALS_QUARTERLY_UPSERT_PG_SQL.
        # Conn B runs OFFICIAL_FINANCIALS_VALUATION_INSERT_IF_MISSING_PG_SQL ('2026Q3' fallback WHERE NOT EXISTS LIKE '%Q%').
        # WITHOUT lock under READ COMMITTED: Conn B doesn't see Conn A's uncommitted '2026Q4' -> inserts orphan '2026Q3' (2 rows!).
        # WITH lock (both A-first and B-first): strictly serialized!
        def run_financials_race(*, use_lock: bool, b_first: bool = False) -> list[tuple[str, Any]]:
            sq, pg_boot = self._fresh_dual_env()
            pg_boot.close()
            for c in sq.values():
                c.close()
            # Ensure stock_id=99 has 0 rows
            with psycopg.connect(PG_DSN, autocommit=True) as admin:
                admin.execute("DELETE FROM market.financials WHERE stock_id = 99")

            c_a = psycopg.connect(PG_DSN, autocommit=False)
            c_b = psycopg.connect(PG_DSN, autocommit=False)
            errors: list[BaseException] = []
            first_entered = threading.Event()
            second_started = threading.Event()

            def worker_a() -> None:
                try:
                    with c_a.cursor() as cur:
                        if use_lock:
                            cur.execute(uo_consts["UPDATE_ORCHESTRATOR_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec(cur, uo_consts["UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL"], [99])
                        if not b_first:
                            first_entered.set()
                            second_started.wait(timeout=3.0)
                            time.sleep(0.08)
                        _pg_exec(
                            cur,
                            uo_consts["OFFICIAL_FINANCIALS_QUARTERLY_UPSERT_PG_SQL"],
                            [99, "2026Q4", 10.0, 1000.0, 20.0, 200.0, 150.0, 5000.0, 2000.0],
                        )
                    c_a.commit()
                except BaseException as exc:
                    c_a.rollback()
                    errors.append(exc)

            def worker_b() -> None:
                try:
                    if not b_first:
                        first_entered.wait(timeout=3.0)
                        second_started.set()
                    with c_b.cursor() as cur:
                        if use_lock:
                            cur.execute(uo_consts["UPDATE_ORCHESTRATOR_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec(cur, uo_consts["UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL"], [99])
                        if b_first:
                            first_entered.set()
                            second_started.wait(timeout=3.0)
                            time.sleep(0.08)
                        _pg_exec(
                            cur,
                            uo_consts["OFFICIAL_FINANCIALS_VALUATION_INSERT_IF_MISSING_PG_SQL"],
                            [99, "2026Q3", 15.0, 2.0, 3.0, 99],
                        )
                    c_b.commit()
                except BaseException as exc:
                    c_b.rollback()
                    errors.append(exc)

            def trigger_a_after_b() -> None:
                first_entered.wait(timeout=3.0)
                second_started.set()
                worker_a()

            t1 = threading.Thread(target=worker_b if b_first else worker_a)
            t2 = threading.Thread(target=trigger_a_after_b if b_first else worker_b)
            t1.start()
            t2.start()
            t1.join(timeout=8.0)
            t2.join(timeout=8.0)
            c_a.close()
            c_b.close()
            self.assertEqual(errors, [], f"Unexpected errors in financials race: {errors}")
            with psycopg.connect(PG_DSN, autocommit=True) as admin:
                return admin.execute("SELECT period, pe FROM market.financials WHERE stock_id = 99 ORDER BY period ASC").fetchall()

        # LOCK-DROP RED: without lock, Conn B misses Conn A's uncommitted '2026Q4' -> inserts duplicate fallback '2026Q3'!
        no_lock_rows = run_financials_race(use_lock=False, b_first=False)
        self.assertEqual(len(no_lock_rows), 2, f"Expected lock-drop race to create 2 rows, got {no_lock_rows}")
        # WITH LOCK (A first): Conn B waits for A commit, sees '2026Q4', inserts 0 rows -> exact 1 row!
        locked_ab = run_financials_race(use_lock=True, b_first=False)
        self.assertEqual(locked_ab, [("2026Q4", None)])
        # WITH LOCK (B first): B commits '2026Q3', then A inserts '2026Q4' cleanly without deadlock or error!
        locked_ba = run_financials_race(use_lock=True, b_first=True)
        self.assertEqual(len(locked_ba), 2)

        # ---- Proof 2: market.external_evidence_items (finlab_v4_remote_backfill.py, PR #902 aligned) ----
        def run_external_evidence_race(*, use_lock: bool, swap: bool = False) -> int:
            with psycopg.connect(PG_DSN, autocommit=True) as admin:
                admin.execute("DELETE FROM market.external_evidence_items WHERE source_url = 'https://anue/race-1'")

            c1 = psycopg.connect(PG_DSN, autocommit=False)
            c2 = psycopg.connect(PG_DSN, autocommit=False)
            errors: list[BaseException] = []
            barrier = threading.Barrier(2)

            def do_insert(conn: psycopg.Connection[Any], title: str) -> None:
                try:
                    with conn.cursor() as cur:
                        if not use_lock:
                            barrier.wait(timeout=3.0)
                        else:
                            cur.execute(fb_ns["FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec(cur, fb_ns["FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL"], [fb_ns["FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY"]])
                        _pg_exec(
                            cur,
                            fb_ns["FINLAB_CNYES_EXTERNAL_EVIDENCE_INSERT_PG_SQL"],
                            [title, "2026-12-25T10:00:00Z", "https://anue/race-1", '["2330"]', 0.9, "chk-r1", "{}", "https://anue/race-1", "2026-12-25T10:00:00Z"],
                        )
                        if not use_lock:
                            time.sleep(0.08)
                    conn.commit()
                except BaseException as exc:
                    conn.rollback()
                    errors.append(exc)

            t1 = threading.Thread(target=do_insert, args=(c1, "B-first" if swap else "A-first"))
            t2 = threading.Thread(target=do_insert, args=(c2, "A-second" if swap else "B-second"))
            t1.start()
            t2.start()
            t1.join(timeout=8.0)
            t2.join(timeout=8.0)
            c1.close()
            c2.close()
            self.assertEqual(errors, [], f"Unexpected errors in external_evidence race: {errors}")
            with psycopg.connect(PG_DSN, autocommit=True) as admin:
                return int(admin.execute("SELECT COUNT(*) FROM market.external_evidence_items WHERE source_url = 'https://anue/race-1'").fetchone()[0])

        # LOCK-DROP RED: without lock, both NOT EXISTS pass -> 2 duplicate rows!
        self.assertEqual(run_external_evidence_race(use_lock=False), 2)
        # WITH LOCK (both orderings): exact 1 row!
        self.assertEqual(run_external_evidence_race(use_lock=True, swap=False), 1)
        self.assertEqual(run_external_evidence_race(use_lock=True, swap=True), 1)

        # ---- Proof 3: market.canonical_trading_restrictions (finlab_v4_remote_backfill.py, PR #952 aligned) ----
        # Conn A runs FINLAB_TRADING_RESTRICTIONS_UPSERT_PG_SQL on ('9002', '9001') in reverse PK order.
        # Conn B runs FINLAB_TRADING_RESTRICTIONS_CLEANUP_DELETE_PG_SQL on ('9001', '9002') in PK order.
        # WITHOUT shared advisory lock: opposite lock order triggers REAL PG16 DeadlockDetected (40P01)!
        # WITH shared advisory lock + ORDER BY FOR UPDATE: BOTH orderings serialize with 0 deadlocks!
        def run_restrictions_race(*, use_lock: bool, swap: bool = False) -> list[BaseException]:
            with psycopg.connect(PG_DSN, autocommit=True) as admin:
                admin.execute("DELETE FROM market.canonical_trading_restrictions WHERE symbol IN ('9001', '9002')")
                for sym in ("9001", "9002"):
                    admin.execute(
                        "INSERT INTO market.canonical_trading_restrictions "
                        "(symbol, restriction_type, start_date, end_date, source, source_date, title, source_url, lineage_json, active, updated_at) "
                        "VALUES (%s, 'attention', '2026-10-01', '2026-10-10', 'finlab.trading_attention', '2026-10-01', 'seed', 'https://ex', '{}', 1, '2026-10-01 00:00:00')",
                        (sym,),
                    )

            c_up = psycopg.connect(PG_DSN, autocommit=False)
            c_del = psycopg.connect(PG_DSN, autocommit=False)
            errors: list[BaseException] = []
            step1 = threading.Barrier(2)

            def do_upsert() -> None:
                try:
                    with c_up.cursor() as cur:
                        if use_lock:
                            cur.execute(fb_ns["FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL"], ["finlab.trading_attention"])
                        # Upsert 9002 first, wait for deleter to lock 9001, then upsert 9001 -> classic deadlock without lock!
                        _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_UPSERT_PG_SQL"],
                                 ["9002", "attention", "2026-10-01", "2026-10-12", "2026-10-01", "upd2", "https://ex/2", "{}"])
                        if not use_lock:
                            step1.wait(timeout=3.0)
                        _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_UPSERT_PG_SQL"],
                                 ["9001", "attention", "2026-10-01", "2026-10-12", "2026-10-01", "upd1", "https://ex/1", "{}"])
                    c_up.commit()
                except BaseException as exc:
                    c_up.rollback()
                    errors.append(exc)

            def do_cleanup() -> None:
                try:
                    with c_del.cursor() as cur:
                        if use_lock:
                            cur.execute(fb_ns["FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL"])
                            _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL"], ["finlab.trading_attention"])
                            _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_CLEANUP_ROW_LOCK_PG_SQL"], ["2026-11-01"])
                        else:
                            # Lock 9001 first, wait for upserter to lock 9002, then run cleanup DELETE hitting 9002!
                            cur.execute("DELETE FROM market.canonical_trading_restrictions WHERE source='finlab.trading_attention' AND symbol='9001' AND source_date < '2026-11-01'")
                            step1.wait(timeout=3.0)
                        _pg_exec(cur, fb_ns["FINLAB_TRADING_RESTRICTIONS_CLEANUP_DELETE_PG_SQL"], ["2026-11-01"])
                    c_del.commit()
                except BaseException as exc:
                    c_del.rollback()
                    errors.append(exc)

            t1 = threading.Thread(target=do_cleanup if swap else do_upsert)
            t2 = threading.Thread(target=do_upsert if swap else do_cleanup)
            t1.start()
            if use_lock:
                time.sleep(0.03)
            t2.start()
            t1.join(timeout=8.0)
            t2.join(timeout=8.0)
            c_up.close()
            c_del.close()
            return errors

        # LOCK-DROP RED: without shared advisory lock, REAL PG16 DeadlockDetected (40P01)!
        dl_errs = run_restrictions_race(use_lock=False)
        self.assertTrue(any(isinstance(e, pg_errors.DeadlockDetected) for e in dl_errs), f"Expected PG16 DeadlockDetected without lock, got {dl_errs}")
        # WITH shared lock (both orderings): 0 errors!
        self.assertEqual(run_restrictions_race(use_lock=True, swap=False), [])
        self.assertEqual(run_restrictions_race(use_lock=True, swap=True), [])

    def test_06_backfill_run_rerun_becomes_latest_like_insert_or_replace(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        try:
            old = "2026-12-24 00:00:00"
            pair = self.pairs["finlab_bf.backfill_runs_upsert"]
            with pg_conn.cursor() as cur:
                cols = ["run_id", "generated_at", "checksum", "created_at"]
                _dual_insert(sq, cur, "ops", "finlab_backfill_runs", cols, [
                    ("rerun-a", "2026-12-24T00:00:00Z", "c", old), ("rerun-b", "2026-12-24T00:00:00Z", "c", old)])
                params = ["rerun-a", "2026-12-25T00:00:00Z", 5, 1, 1, 0, 0, "c2", "ready", "{}"]
                sq["ops"].execute(pair.d1_sql, params)
                _pg_exec(cur, pair.pg_sql, params)
                q = "SELECT run_id FROM {t} WHERE {r} = (SELECT MAX({r}) FROM {t})"
                self.assertEqual(_sq_exec(sq["ops"], q.format(t="finlab_backfill_runs", r="rowid")), [{"run_id": "rerun-a"}])
                self.assertEqual(_pg_exec(cur, q.format(t="ops.finlab_backfill_runs", r="legacy_rowid")), [{"run_id": "rerun-a"}])
                for rows in (_sq_exec(sq["ops"], "SELECT created_at FROM finlab_backfill_runs WHERE run_id='rerun-a'"),
                             _pg_exec(cur, "SELECT created_at FROM ops.finlab_backfill_runs WHERE run_id='rerun-a'")):
                    self.assertGreater(rows[0]["created_at"], old)
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_07_two_finlab_sources_same_key_keep_d1_order(self) -> None:
        """Both reads feed ON CONFLICT upserts row by row, so the last row wins: order is part of the result."""
        sq, pg_conn = self._fresh_dual_env()
        try:
            with pg_conn.cursor() as cur:
                px = ["stock_id", "date", "open", "high", "low", "close", "volume", "source", "lineage_json", "as_of_date"]
                rv = ["stock_id", "revenue_month", "revenue", "yoy", "mom", "source", "lineage_json", "as_of_date"]
                for i, src in enumerate(("finlab.price", "finlab.rotc_price")):
                    _dual_insert(sq, cur, "market", "canonical_market_daily", px,
                        [("7777", "2026-12-25", 1.0, 1.0, 1.0, 50.0 + i, 1, src, "{}", "2026-12-25")])
                for i, src in enumerate(("finlab.monthly_revenue", "finlab.rotc_monthly_revenue")):
                    _dual_insert(sq, cur, "market", "canonical_revenue_monthly", rv,
                        [("7777", "2026-12-10", 5.0 + i, 1.0, 1.0, src, "{}", "2026-12-10")])
                # Move the first source to the end of the heap.
                cur.execute("UPDATE market.canonical_market_daily SET close=close WHERE stock_id='7777' AND source='finlab.price'")
                cur.execute("UPDATE market.canonical_revenue_monthly SET revenue=revenue WHERE stock_id='7777' AND source='finlab.monthly_revenue'")
                for sid, params in (("uo.sync_legacy_canonical_prices", ["2026-12-25"]),
                                    ("uo.sync_legacy_revenue_read_2sym", ["7777", "2317", "2026-12-25", "2026-12-25"])):
                    pair = self.pairs[sid]
                    d1 = [r for r in _sq_exec(sq["market"], pair.d1_sql, params) if r["stock_id"] == "7777"]
                    cur.execute("BEGIN")
                    cur.execute("SET LOCAL enable_indexscan = off")
                    cur.execute("SET LOCAL enable_bitmapscan = off")
                    pg = [r for r in _pg_exec(cur, pair.pg_sql, params) if r["stock_id"] == "7777"]
                    cur.execute("COMMIT")
                    self.assertEqual(len(d1), 2)
                    self.assertEqual(_norm_rows(d1), _norm_rows(pg), sid)
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_08_financials_batch_lock_has_no_deadlock_in_opposite_source_order(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        for conn in sq.values():
            conn.close()
        consts = extract_ts_constants("worker/src/lib/updateOrchestrator.ts", REPO_ROOT)

        def race(*, batch_lock: bool) -> list[str]:
            pg_conn.execute("DELETE FROM market.financials WHERE stock_id IN (98, 99)")
            barrier = threading.Barrier(2)
            outcome: list[str] = []

            def flow(order: list[int]) -> None:
                with psycopg.connect(PG_DSN) as conn, conn.cursor() as cur:
                    try:
                        cur.execute(consts["UPDATE_ORCHESTRATOR_LOCK_TIMEOUT_PG_SQL"])
                        if batch_lock:
                            barrier.wait(timeout=5)
                            _pg_exec(cur, consts["UPDATE_ORCHESTRATOR_FINANCIALS_BATCH_ADVISORY_LOCK_PG_SQL"], [json.dumps(order)])
                        for i, stock_id in enumerate(order):
                            if not batch_lock:
                                _pg_exec(cur, consts["UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL"], [stock_id])
                                if i == 0:
                                    barrier.wait(timeout=5)
                            _pg_exec(cur, consts["OFFICIAL_FINANCIALS_VALUATION_INSERT_IF_MISSING_PG_SQL"],
                                     [stock_id, "2026Q4", 1.0, 1.0, 1.0, stock_id])
                        conn.commit()
                        outcome.append("ok")
                    except psycopg.Error as exc:
                        conn.rollback()
                        outcome.append(str(exc.sqlstate))

            threads = [threading.Thread(target=flow, args=(o,)) for o in ([98, 99], [99, 98])]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            return sorted(outcome)

        try:
            self.assertEqual(race(batch_lock=False), ["40P01", "ok"])
            self.assertEqual(race(batch_lock=True), ["ok", "ok"])
            self.assertEqual(pg_conn.execute("SELECT stock_id FROM market.financials WHERE stock_id IN (98, 99) ORDER BY 1").fetchall(), [(98,), (99,)])
            # The batch key equals the per-stock key: one side using either form still blocks the other.
            with psycopg.connect(PG_DSN) as a, psycopg.connect(PG_DSN) as b, a.cursor() as ca, b.cursor() as cb:
                _pg_exec(ca, consts["UPDATE_ORCHESTRATOR_FINANCIALS_BATCH_ADVISORY_LOCK_PG_SQL"], ["[98, 99]"])
                cb.execute("SET LOCAL lock_timeout = '200ms'")
                with self.assertRaises(pg_errors.LockNotAvailable):
                    _pg_exec(cb, consts["UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL"], [99])
        finally:
            pg_conn.close()

    def test_09_schema_guards_reject_hollow_trigger_and_wrong_index(self) -> None:
        sq, pg_conn = self._fresh_dual_env()
        for conn in sq.values():
            conn.close()
        try:
            verify = _load_python_pg_namespace("tools/finlab_v4_remote_backfill.py", REPO_ROOT)["verify_stocks_listing_capture_conflict_pg_trigger"]
            probe = self.pairs["finlab_bf.core_stocks_listing_trigger_probe"].pg_sql
            live = pg_conn.execute(probe).fetchall()
            self.assertTrue(verify(live[0][0]))
            function_sql = live[0][0][live[0][0].index("CREATE OR REPLACE FUNCTION"):]
            pg_conn.execute(re.sub(r"RAISE EXCEPTION[^;]*;", "NULL;", function_sql))
            self.assertFalse(verify(pg_conn.execute(probe).fetchall()[0][0]))
            pg_conn.execute(function_sql)
            pg_conn.execute("ALTER TABLE core.stocks DISABLE TRIGGER stocks_listing_capture_conflict")
            self.assertEqual(pg_conn.execute(probe).fetchall(), [])

            js = re.search(r"export function isValidAllocatorForecastIndexPgDef[\s\S]+?\n\}",
                           (REPO_ROOT / "scripts/deploy_worker_with_provenance.mjs").read_text(encoding="utf-8-sig"))
            assert js is not None
            index_probe = self.pairs["deploy_preflight.ops_allocator_index"].pg_sql
            name = "idx_allocator_forecast_active_refs_v1"
            definitions = [pg_conn.execute(index_probe).fetchall()[0][0]]
            for where in ("active = 10", "active = 1 AND artifact_id <> 'x'"):
                pg_conn.execute(f"DROP INDEX ops.{name}")
                pg_conn.execute(f"CREATE INDEX {name} ON ops.artifact_hard_references (owner_id, artifact_id) "
                                f"WHERE owner_type = 'allocator_ev_forecast_run' AND {where}")
                definitions.append(pg_conn.execute(index_probe).fetchall()[0][0])
            out = subprocess.run(["node", "-e", js.group(0).replace("export ", "")
                                  + f"\nconsole.log(JSON.stringify({json.dumps(definitions)}.map(isValidAllocatorForecastIndexPgDef)))"],
                                 capture_output=True, text=True)
            self.assertEqual(json.loads(out.stdout), [True, False, False])
        finally:
            pg_conn.close()

    def test_10_boundary_rows_match_d1(self) -> None:
        """Rows exactly on, just before and just after each limit; the happy-path seed cannot tell `<=` from `<`."""
        sq, pg_conn = self._fresh_dual_env()
        now = {"updated_at", "created_at", "applied_at", "event_closed_at"}
        try:
            with pg_conn.cursor() as cur:
                def seed(domain: str, table: str, cols: str, rows: list[tuple[Any, ...]]) -> None:
                    _dual_insert(sq, cur, domain, table, cols.split(), rows)

                def read(sid: str, params: list[Any], expected_rows: int) -> None:
                    p = self.pairs[sid]
                    d1 = _norm_rows(_sq_exec(sq[p.domain], p.d1_sql, params), unordered=True)
                    pg = _norm_rows(_pg_exec(cur, p.pg_sql, params), unordered=True)
                    self.assertEqual(d1, pg, f"{sid} {params}")
                    self.assertEqual(len(d1), expected_rows, f"{sid} {params}")

                def write(sid: str, table: str, params: list[Any], expected_changes: int) -> None:
                    p = self.pairs[sid]
                    self.assertEqual(sq[p.domain].execute(p.d1_sql, params).rowcount, expected_changes, f"{sid} {params}")
                    _pg_exec(cur, p.pg_sql, params)
                    self.assertEqual(cur.rowcount, expected_changes, f"{sid} {params}")
                    d1, pg = _dump_full_table(sq[p.domain], cur, p.domain, table, normalize_now_cols=now)
                    self.assertEqual(d1, pg, f"{sid} {params}")

                # start of month - 18 months from 2026-12-25 is 2025-06-01.
                seed("market", "canonical_revenue_monthly", "stock_id revenue_month revenue yoy mom source lineage_json as_of_date",
                     [("8888", d, 1.0, None, None, "finlab.monthly_revenue", "{}", d) for d in ("2025-05-31", "2025-06-01", "2026-12-25", "2026-12-26")])
                read("uo.sync_legacy_revenue_read_2sym", ["8888", "x", "2026-12-25", "2026-12-25"], 2)

                seed("market", "stock_prices", "id stock_id date open high low close volume",
                     [(9000 + sid * 100 + i, sid, f"2026-11-{i:02d}", 1.0, 1.0, 1.0, 1.0, 1) for sid, n in ((71, 19), (72, 20)) for i in range(1, n + 1)])
                read("uo.watchlist_price_depth_probe", [71], 0)
                read("uo.watchlist_price_depth_probe", [72], 1)

                seed("learning", "model_accuracy", "id stock_id model_name period total_count accuracy",
                     [(900 + n, 71, f"m{n}", "30d", n, 0.5) for n in (4, 5, 6)])
                read("payload.model_accuracy_2id", [71, 72], 2)

                seed("market", "canonical_fundamental_features", "stock_id period available_date as_of_date source lineage_json pe",
                     [("8888", period, "2026-12-25", as_of, "finlab.daily_valuation", "{}", 1.0)
                      for period, as_of in (("2026Q1", "2026-12-24"), ("2026Q2", "2026-12-25"), ("2026Q3", "2026-12-26"))])
                read("payload.canonical_fundamentals_2sym", ["8888", "x", "2026-12-25", "2026-12-25"], 2)
                read("uo.finlab_legacy_valuation_mirror_2sym", ["8888", "x", "2026-12-25", "2026-12-25"], 2)

                seed("market", "canonical_chip_daily", "stock_id date market_segment short_balance source lineage_json as_of_date",
                     [("8888", "2026-12-25", "LISTED_OTC", n, f"finlab.chip{n}", "{}", "2026-12-25") for n in (3, 9)])
                read("uo.sync_legacy_canonical_chips", ["2026-12-25"], 3)

                # Between the two released floors (12-12 and 12-18): only MIN() keeps this row.
                seed("market", "canonical_regime_context_daily", "date dataset field category value source lineage_json as_of_date",
                     [("2026-12-13", "d", "f", "c", 1.0, "s", "{}", "2026-12-13")])
                p = self.pairs["finlab_bf.count_canonical_regime_context"]
                for since in ("2026-12-01", "2026-12-15"):
                    d1_n = _norm_rows(_sq_exec(sq["market"], p.d1_sql, [since]))
                    self.assertEqual(d1_n, _norm_rows(_pg_exec(cur, p.pg_sql, [since])), since)

                key_cols = ("target_date lane field api_key source canonical_dataset required status rows target_rows "
                            "last_run_id attempt_count generated_at updated_at metadata_json")
                seed("ops", "source_key_report", key_cols,
                     [("2026-12-25", "edge", f"f{i}", "k", "finlab", "d", 1, "ok", rows, target, "r", 1, "g", "u", "{}")
                      for i, (rows, target) in enumerate(((5, 0), (5, 1), (0, 5), (0, 0)))])
                p = self.pairs["finlab_bf.read_ready_source_key_artifacts_2fields"]
                for fields, n in ((["f0", "f1"], 1), (["f2", "f3"], 1)):
                    read(p.statement_id, ["2026-12-25", "edge", *fields], n)

                lock = "2026-12-25T10:30:00Z"
                seed("ops", "scheduler_locks", "lock_key owner run_date run_id created_at expires_at",
                     [(k, "o1", "2026-12-25", "r", "2026-12-25T10:00:00Z", lock) for k in ("edge-a", "edge-b")])
                write("uo.acquire_finalize_lock", "scheduler_locks", ["edge-a", "o2", "2026-12-25", "r", lock, "2026-12-25T11:00:00Z"], 1)
                write("uo.take_over_finalize_lock", "scheduler_locks", ["o3", "x", "edge-b", "o1", "2026-12-25", "r", lock], 0)
                write("uo.renew_finalize_lock", "scheduler_locks", ["x", "edge-b", "o1", "2026-12-25", "r", lock], 0)

                seed("ops", "pipeline_stage_runs", "business_date stage canonical_run_id status cursor_key lease_owner lease_expires_at",
                     [("2026-12-26", "s", "r", "running", "start", "o", "2020-01-01 00:00:00")])
                write("uo.post_screener_guard_cursor_update", "pipeline_stage_runs", ["moved", "2026-12-26", "s", "r", "o"], 0)

                for conn in (sq["ops"], cur):
                    prefix = "ops." if conn is cur else ""
                    conn.execute(f"UPDATE {prefix}canonical_adjusted_rebase_repairs_v1 SET applied_at='2026-12-24 13:00:00', "
                                 "labels_done_at='2026-12-24 14:00:00', event_closed_at='2026-12-24 15:00:00' WHERE run_id='rb-run-1'")
                write("finlab_bf.rebase_plan_upsert", "canonical_adjusted_rebase_repairs_v1",
                      ["rb-run-1", "ev-1", "2026-12-25", "2026-12-21", 2, 2, 0, 40, 0, "[]", "[]", "[]"], 1)
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_11_finlab_rights_adjustment_d1_vs_pg_full_parity(self) -> None:
        """SA Decision #3: generated D1 SQL on SQLite and generated PG SQL on PG16 produce identical rows
        across two events, both tables, apply/idempotency/rollback, rebased/allowed-rebase, inconsistent, and no_rows."""
        from p2_market_core_item_b_sql_catalog import _MiniPlanFrame, _load_rights_adjustment_stdlib_namespaces

        sq, pg_conn = self._fresh_dual_env()
        try:
            d1_ns, pg_ns = _load_rights_adjustment_stdlib_namespaces("tools/finlab_rights_adjustment.py", REPO_ROOT)
            two_dates = [
                "2026-07-06", "2026-07-07", "2026-07-08", "2026-07-09", "2026-07-10",
                "2026-07-13", "2026-07-14", "2026-07-15", "2026-07-16",
            ]
            closes = [100.0, 101.0, 92.0, 92.5, 93.0, 93.5, 94.0, 85.0, 85.5]
            m1 = ((101.0 + 0.2 * 60.0) / 1.2) / 101.0
            m2 = ((94.0 + 0.25 * 60.0) / 1.25) / 94.0
            plan = _MiniPlanFrame([
                {"symbol": "4130", "ex_date": "2026-07-08", "prev_date": "2026-07-07", "status": "applied",
                 "adj_prev": 101.0 * 1.3, "adj_ex": 92.0 * 1.3, "m": m1},
                {"symbol": "4130", "ex_date": "2026-07-15", "prev_date": "2026-07-14", "status": "applied",
                 "adj_prev": 94.0 * 1.3, "adj_ex": 85.0 * 1.3, "m": m2},
            ])
            stock_ids = {"4130": 43}
            anchor_rows = {
                "canonical_market_daily": {"4130": ("2026-07-06", 100.0 * 1.3)},
                "stock_prices": {"4130": ("2026-07-06", 100.0 * 1.3)},
            }

            with pg_conn.cursor() as cur:
                _dual_insert(
                    sq, cur, "market", "canonical_market_daily",
                    ["stock_id", "date", "open", "high", "low", "close", "adj_open", "adj_high", "adj_low", "adj_close",
                     "volume", "source", "lineage_json", "as_of_date"],
                    [("4130", d, c, c, c, c, c * 1.3 * 0.99, c * 1.3, c * 1.3, c * 1.3, 1000.0, "finlab.price", "{}", "2026-07-16")
                     for d, c in zip(two_dates, closes)],
                )
                _dual_insert(
                    sq, cur, "market", "stock_prices",
                    ["id", "stock_id", "date", "open", "high", "low", "close", "adj_close", "volume"],
                    [(4300 + i, 43, d, c, c, c, c, c * 1.3, 1000) for i, (d, c) in enumerate(zip(two_dates, closes))],
                )
                sq["market"].commit()

                def strip_tag(sql: str) -> str:
                    return sql.split("\n", 1)[1] if sql.startswith("-- ") and "\n" in sql else sql

                def assert_tables_equal(label: str) -> None:
                    for tbl in ("canonical_market_daily", "stock_prices"):
                        d1_t, pg_t = _dump_full_table(sq["market"], cur, "market", tbl, normalize_now_cols={"created_at"})
                        self.assertEqual(d1_t, pg_t, f"{label}: table mismatch on {tbl}")

                # 1. first_stored parity
                d1_fs = d1_ns["first_stored_statements"](plan, stock_ids)
                pg_fs = pg_ns["first_stored_pg_sql"](plan, stock_ids)
                self.assertEqual(len(d1_fs), len(pg_fs))
                for s_d1, s_pg in zip(d1_fs, pg_fs):
                    self.assertEqual(_norm_rows(_sq_exec(sq["market"], s_d1)), _norm_rows(_pg_exec(cur, s_pg)))

                # 2. preview + apply (reverse order) + idempotent re-apply + rollback parity
                d1_st = d1_ns["d1_statements"](plan, stock_ids, (), anchor_rows)
                pg_st = pg_ns["build_rights_adjustment_pg_sql"](plan, stock_ids, (), anchor_rows)
                self.assertEqual(d1_st["keys"], pg_st["keys"])
                self.assertEqual(len(d1_st["apply"]), 4)

                def check_previews(d1_s: dict[str, list], pg_s: dict[str, list], expected_states: list[str]) -> None:
                    got_states = []
                    for s_d1, s_pg in zip(d1_s["preview"], pg_s["preview"]):
                        r_d1 = _norm_rows(_sq_exec(sq["market"], s_d1))
                        r_pg = _norm_rows(_pg_exec(cur, s_pg))
                        self.assertEqual(r_d1, r_pg)
                        got_states.append(r_d1[0]["state"])
                    self.assertEqual(got_states, expected_states)

                check_previews(d1_st, pg_st, ["pending"] * 4)

                # Apply in reverse order -> identical rowcount (18) & identical tables
                order = [3, 2, 1, 0]
                rc_d1 = sum(sq["market"].execute(strip_tag(d1_st["apply"][i])).rowcount for i in order)
                rc_pg = 0
                for i in order:
                    cur.execute(strip_tag(pg_st["apply"][i]))
                    rc_pg += cur.rowcount
                sq["market"].commit()
                self.assertEqual(rc_d1, 18)
                self.assertEqual(rc_pg, 18)
                assert_tables_equal("after_apply")
                check_previews(d1_st, pg_st, ["applied"] * 4)

                # Idempotent re-apply -> 0 changes on both
                self.assertEqual(sum(sq["market"].execute(strip_tag(s)).rowcount for s in d1_st["apply"]), 0)
                pg_again = 0
                for s in pg_st["apply"]:
                    cur.execute(strip_tag(s))
                    pg_again += cur.rowcount
                self.assertEqual(pg_again, 0)
                assert_tables_equal("after_reapply")

                # Rollback -> identical rowcount (18) & restores exact original rows
                rb_d1 = sum(sq["market"].execute(strip_tag(s)).rowcount for s in reversed(d1_st["rollback"]))
                rb_pg = 0
                for s in reversed(pg_st["rollback"]):
                    cur.execute(strip_tag(s))
                    rb_pg += cur.rowcount
                sq["market"].commit()
                self.assertEqual(rb_d1, 18)
                self.assertEqual(rb_pg, 18)
                assert_tables_equal("after_rollback")
                check_previews(d1_st, pg_st, ["pending"] * 4)

                # 3. Rebased lineage blocks both; allow_rebase_runs unblocks both identically
                rebase_json = '{"adjusted_rebase_repair":{"run_id":"daily-1205"}}'
                sq["market"].execute(
                    "UPDATE canonical_market_daily SET lineage_json=? WHERE stock_id='4130' AND date < '2026-07-08'",
                    [rebase_json],
                )
                cur.execute(
                    "UPDATE market.canonical_market_daily SET lineage_json=%s WHERE stock_id='4130' AND date < '2026-07-08'",
                    [rebase_json],
                )
                sq["market"].commit()
                check_previews(d1_st, pg_st, ["rebased"] * 4)
                # Verify apply blocked on both
                self.assertEqual(sum(sq["market"].execute(strip_tag(s)).rowcount for s in d1_st["apply"]), 0)
                for s in pg_st["apply"]:
                    cur.execute(strip_tag(s))
                    self.assertEqual(cur.rowcount, 0)
                # With allow_rebase_runs=("daily-1205",) -> both return pending & identical rebase_runs="daily-1205"
                d1_allow = d1_ns["d1_statements"](plan, stock_ids, ("daily-1205",), anchor_rows)
                pg_allow = pg_ns["build_rights_adjustment_pg_sql"](plan, stock_ids, ("daily-1205",), anchor_rows)
                check_previews(d1_allow, pg_allow, ["pending"] * 4)
                # Reset lineage_json
                sq["market"].execute("UPDATE canonical_market_daily SET lineage_json='{}' WHERE stock_id='4130'")
                cur.execute("UPDATE market.canonical_market_daily SET lineage_json='{}' WHERE stock_id='4130'")
                sq["market"].commit()

                # 4. Inconsistent state (partial rebase on stock_prices) -> both read inconsistent on stock_prices only
                sq["market"].execute("UPDATE stock_prices SET adj_close = adj_close * ? WHERE stock_id=43 AND date='2026-07-06'", [m1 * m2])
                cur.execute("UPDATE market.stock_prices SET adj_close = adj_close * %s WHERE stock_id=43 AND date='2026-07-06'", [m1 * m2])
                sq["market"].commit()
                check_previews(d1_st, pg_st, ["pending", "pending", "inconsistent", "inconsistent"])

                # 5. no_rows state when rows before ex_date are deleted
                sq["market"].execute("DELETE FROM stock_prices WHERE stock_id=43 AND date < '2026-07-15'")
                cur.execute("DELETE FROM market.stock_prices WHERE stock_id=43 AND date < '2026-07-15'")
                sq["market"].commit()
                check_previews(d1_st, pg_st, ["pending", "pending", "no_rows", "no_rows"])
        finally:
            pg_conn.close()
            for conn in sq.values():
                conn.close()

    def test_05_sha_lockfile_verify(self) -> None:
        entries = {sid: (p.d1_sql, p.pg_sql) for sid, p in sorted(self.pairs.items())}
        if os.environ.get("SV_UPDATE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")


if __name__ == "__main__":
    unittest.main()
