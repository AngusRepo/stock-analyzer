#!/usr/bin/env python3
"""Card #1046 (cloudsql-migration): Live PostgreSQL 16 Parity, End-to-End Flow
Execution (Items 1-3 on PG16), Tie-Breaker Perturbation, SQL Mutation RED,
and SHA-256 Lockfile Suite.

Covers all 25 non-learning SQL statements across 9 files (64 catalog pairs incl.
static OR-pair arities 1..40 for `metaLearningRewardLedger.ts:442`):
  - test_01_all_25_statements_sqlite_vs_pg16_parity:
      Row-by-row, column-by-column strict SQLite vs PG16 parity on identical fake
      fixtures across all 25 statements (plus multi-arity tests for dynamic IN/OR).
  - test_02_item1_monthly_dispatch_and_ev_parity_flow_on_pg16:
      Real Item 1 flow (`walk_forward.py` webhook read -> terminal poll UPDATE ->
      readback + EV parity latest date) executed against PG16 vs SQLite.
  - test_03_item2_opb_nightly_replay_flow_on_pg16:
      Real Item 2 functions (`l4_opb_arm_replay.first_formal_plan`,
      `load_session_prices`, `attach_daily_replay` / `replay_day_v3` calendar read,
      `l4_distribution_context.prepare_runtime_policy` legacy reward reader)
      executed through a PG16-backed D1 adapter and compared identically to SQLite.
  - test_04_item3_cutover_warm_start_flow_on_pg16:
      Real Item 3 functions (`l4_opb_cutover_warm_start.load_pool_volumes`,
      `load_canonical_risk_payloads`, `hold_status`, `_cutover_plan_with_digests`,
      `_load_plan_target_symbols`, `cutover_plan`) executed through a PG16-backed
      D1 adapter and compared identically to SQLite.
  - test_05_mutation_and_tiebreaker_red_proofs:
      Proves SQL mutations & tie-breaker flips fail RED against PG16 parity.
  - test_06_sha_lockfile_verify:
      Generates (`SV_UPDATE_SHA_LOCK=1`) or verifies `p_card1046_parity_sha_lock.json`.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import psycopg

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p_card1046_sql_catalog import (  # noqa: E402
    CARD1046_INVENTORY_KEYS,
    Card1046SqlPair,
    _eval_l4_target_symbol_names_ts,
    _eval_linucb_pair_ts,
    _load_py_pg_symbols,
    load_card1046_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

PG_DSN = os.environ.get(
    "CLOUDSQL_TEST_PG_DSN",
    os.environ.get("SV_PG_TEST_DSN", "postgresql://postgres@127.0.0.1:55556/sv_test_1046"),
)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p_card1046_parity_sha_lock.json"
DOMAINS = ("core", "market", "ops", "paper")


def _norm_sql(sql: str) -> str:
    return re.sub(r"\s+", " ", sql.strip())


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


def _pg_exec_raw(conn: psycopg.Connection[Any], sql: str, params: list[Any] | None = None) -> tuple[list[str], list[tuple[Any, ...]]]:
    ps = list(params or [])
    with conn.cursor() as cur:
        if ps:
            q, bound = _dollar_to_pyformat(sql, ps)
            cur.execute(q, bound)
        else:
            cur.execute(sql)
        if cur.description is None:
            return [], []
        cols = [d.name for d in cur.description]
        return cols, list(cur.fetchall())


def _pg_exec(conn: psycopg.Connection[Any], sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cols, rows = _pg_exec_raw(conn, sql, params)
    return [dict(zip(cols, r)) for r in rows]


def _sq_exec_raw(conn: sqlite3.Connection, sql: str, params: list[Any] | None = None) -> tuple[list[str], list[tuple[Any, ...]]]:
    cur = conn.execute(sql, list(params or []))
    if cur.description is None:
        return [], []
    cols = [d[0] for d in cur.description]
    return cols, list(cur.fetchall())


def _sq_exec(conn: sqlite3.Connection, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cols, rows = _sq_exec_raw(conn, sql, params)
    return [dict(zip(cols, r)) for r in rows]


class _TranslatingPgAdapter:
    """Routes production D1 SQL calls to their exact Card #1046 PG-native SQL on live PG16."""

    def __init__(self, pg_conn: psycopg.Connection[Any], pairs: list[Card1046SqlPair]) -> None:
        self._conn = pg_conn
        self._static_map: dict[str, str] = {}
        for p in pairs:
            self._static_map[_norm_sql(p.d1_sql)] = p.pg_sql
        self._rep_pg = _load_py_pg_symbols("ml-controller/services/l4_opb_arm_replay.py", REPO_ROOT)
        self._warm_pg = _load_py_pg_symbols("ml-controller/services/l4_opb_cutover_warm_start.py", REPO_ROOT)
        self.executed_pg_sql: list[str] = []

    def _translate(self, d1_sql: str) -> str:
        ns = _norm_sql(d1_sql)
        if ns in self._static_map:
            return self._static_map[ns]
        # Dynamic IN-list templates for Items 2 & 3
        m = re.fullmatch(
            r"SELECT stock_id,date,source,adj_open,adj_close FROM canonical_market_daily "
            r"WHERE stock_id IN \((\?(?:,\?)*)\) AND date>=\? AND date<=\? "
            r"AND source IN \('finlab\.price','finlab\.rotc_price'\)",
            ns,
        )
        if m:
            return self._rep_pg["build_load_session_prices_pg_sql"](m.group(1).count("?"))
        m = re.fullmatch(
            r"SELECT stock_id, date, volume FROM canonical_market_daily "
            r"WHERE stock_id IN \((\?(?:,\?)*)\) AND source='finlab\.price' "
            r"AND date>=\? AND date<=\? ORDER BY stock_id, date",
            ns,
        )
        if m:
            return self._warm_pg["build_load_pool_volumes_pg_sql"](m.group(1).count("?"))
        m = re.fullmatch(
            r"SELECT stock_id, date, source, adj_close FROM canonical_market_daily "
            r"WHERE stock_id IN \((\?(?:,\?)*)\) AND date>=\? AND date<=\? "
            r"AND source IN \('finlab\.price','finlab\.rotc_price'\) ORDER BY stock_id, date",
            ns,
        )
        if m:
            return self._warm_pg["build_load_canonical_risk_prices_pg_sql"](m.group(1).count("?"))
        raise KeyError(f"Unregistered D1 SQL in Card #1046 adapter: {ns}")

    def query(self, d1_sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        pg_sql = self._translate(d1_sql)
        self.executed_pg_sql.append(pg_sql)
        return _pg_exec(self._conn, pg_sql, params)

    def execute(self, d1_sql: str, params: list[Any] | None = None) -> None:
        pg_sql = self._translate(d1_sql)
        self.executed_pg_sql.append(pg_sql)
        _pg_exec(self._conn, pg_sql, params)


class _SqliteAdapter:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        return _sq_exec(self._conn, sql, params)

    def execute(self, sql: str, params: list[Any] | None = None) -> None:
        self._conn.execute(sql, list(params or []))
        self._conn.commit()


def _seed_identical_fixtures(
    sconns: dict[str, sqlite3.Connection],
    pg_conn: psycopg.Connection[Any],
) -> None:
    """Insert identical deterministic synthetic fixtures into SQLite & PG16 across all 4 domains."""

    def insert_both(domain: str, table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> None:
        col_list = ", ".join(cols)
        q_marks = ", ".join("?" for _ in cols)
        p_marks = ", ".join("%s" for _ in cols)
        sconns[domain].executemany(f"INSERT INTO {table} ({col_list}) VALUES ({q_marks})", rows)
        with pg_conn.cursor() as cur:
            cur.executemany(f"INSERT INTO {domain}.{table} ({col_list}) VALUES ({p_marks})", rows)

    # ---- CORE: stocks + daily_recommendations ----
    stock_rows = [
        (101, "2330", "TSMC", "TWSE", "Semiconductor"),
        (102, "2317", "HonHai", "TWSE", "Electronics"),
        (103, "2454", "MediaTek", "TWSE", "Semiconductor"),
        (104, "6510", "ROTCChip", "OTC", "Semiconductor"),
    ]
    insert_both("core", "stocks", ["id", "symbol", "name", "market", "sector"], stock_rows)

    rec_rows = []
    for idx, (d, sid, sym, name, sem_ver) in enumerate(
        [
            ("2026-12-22", 101, "2330", "TSMC", "score-v2-active8-components-v3"),
            ("2026-12-22", 102, "2317", "HonHai", "score-v2-active8-components-v2"),
            ("2026-12-24", 101, "2330", "TSMC", "score-v2-active8-components-v3"),
            ("2026-12-24", 103, "2454", "MediaTek", "score-v2-active8-components-v3"),
            ("2026-12-26", 102, "2317", "HonHai", None),
        ],
        start=1,
    ):
        sc = json.dumps({"semanticVersion": sem_ver, "data_quality": 0.95}) if sem_ver else None
        rec_rows.append(
            (
                idx, d, sid, sym, name, "Semiconductor", idx, 85.0 + idx, "BUY", 0.8,
                "synthetic", 1, "TWSE", "tradable",
                json.dumps({"market_breadth": 0.6}),
                json.dumps({"sector_heat": 0.4}),
                json.dumps({"model_ic": 0.12}),
                sc,
                "2026-12-24 06:00:00",
            )
        )
    insert_both(
        "core",
        "daily_recommendations",
        [
            "id", "date", "stock_id", "symbol", "name", "sector", "rank", "score", "signal", "confidence",
            "reason", "has_buy_signal", "market_segment", "recommendation_lane",
            "alpha_context", "alpha_allocation", "ml_vote_summary", "score_components", "created_at",
        ],
        rec_rows,
    )

    # ---- OPS: webhook_log + canonical_run_heads ----
    insert_both(
        "ops",
        "webhook_log",
        ["idempotency_key", "received_at", "source", "action", "payload_summary", "status", "downstream_notes"],
        [
            ("wf-run-001", "2026-12-28 01:00:00", "ml-controller", "oof_full_fit", '{"stage":"dispatched"}', "dispatched", "init"),
            ("wf-run-002", "2026-12-28 02:00:00", "ml-controller", "oof_full_fit", '{"stage":"done"}', "completed", "done"),
        ],
    )
    insert_both(
        "ops",
        "canonical_run_heads",
        ["logical_run_key", "run_id", "previous_run_id", "promoted_at", "updated_at"],
        [
            ("screener:2026-12-22:TW:production:market_screener", "run-1222", None, "2026-12-22 06:10:00", "2026-12-22 06:10:00"),
            ("screener:2026-12-24:TW:production:market_screener", "run-1224-a", "run-1222", "2026-12-24 06:10:00", "2026-12-24 06:10:00"),
            ("SCREENER:2026-12-24:tw:production:market_screener", "run-1224-upper", None, "2026-12-24 06:15:00", "2026-12-24 06:15:00"),
            ("screener:2026-12-29:TW:production:market_screener", "run-1229", "run-1224-a", "2026-12-29 06:10:00", "2026-12-29 06:10:00"),
        ],
    )

    # ---- MARKET: canonical_market_daily (35 synthetic business days for calendar/risk/replay) ----
    start = date(2026, 11, 10)
    sessions: list[str] = []
    cur_d = start
    while len(sessions) < 35:
        if cur_d.weekday() < 5:
            sessions.append(cur_d.isoformat())
        cur_d += timedelta(days=1)

    mkt_rows: list[tuple[Any, ...]] = []
    for i, d in enumerate(sessions):
        base = 100.0 + i * 0.5
        # Market proxy 0050
        mkt_rows.append(("0050", d, "TWSE", base, base + 1, base - 1, base + 0.5, 50000.0 + i * 100, (base + 0.5) * 50000, "finlab.price", "{}", d, "2026-12-29 00:00:00", base, base + 0.5))
        # 2330 finlab.price
        mkt_rows.append(("2330", d, "TWSE", 900.0 + i, 905.0 + i, 895.0 + i, 902.0 + i, 20000.0 + i * 50, 1.8e7, "finlab.price", "{}", d, "2026-12-29 00:00:00", 900.0 + i, 902.0 + i))
        # 2317 finlab.price
        mkt_rows.append(("2317", d, "TWSE", 200.0 + i * 0.2, 202.0 + i * 0.2, 198.0 + i * 0.2, 201.0 + i * 0.2, 30000.0 + i * 40, 6.0e6, "finlab.price", "{}", d, "2026-12-29 00:00:00", 200.0 + i * 0.2, 201.0 + i * 0.2))
        # 6510 finlab.rotc_price
        mkt_rows.append(("6510", d, "ROTC", 50.0 + i * 0.1, 51.0 + i * 0.1, 49.0 + i * 0.1, 50.5 + i * 0.1, 1500.0, 75000.0, "finlab.rotc_price", "{}", d, "2026-12-29 00:00:00", 50.0 + i * 0.1, 50.5 + i * 0.1))
        # Also duplicate 2330 on finlab.rotc_price on one day to test priority precedence
        if i == 10:
            mkt_rows.append(("2330", d, "TWSE", 900.0, 905.0, 895.0, 902.0, 100.0, 90000.0, "finlab.rotc_price", "{}", d, "2026-12-29 00:00:00", 888.0, 889.0))
    insert_both(
        "market",
        "canonical_market_daily",
        [
            "stock_id", "date", "market_segment", "open", "high", "low", "close",
            "volume", "value", "source", "lineage_json", "as_of_date", "created_at",
            "adj_open", "adj_close",
        ],
        mkt_rows,
    )

    # Sector PIT tables (for pipelineDecisionMaturity.ts:874)
    # Pick sessions[10] (prev) -> sessions[11] (signal) as READY,
    # sessions[12] (prev) -> sessions[13] (signal) as TOO LATE (available_at > 13:30+08:00),
    # and sessions[14] (prev) -> sessions[15] (signal) as TAXONOMY COMPLETED AFTER AVAILABLE_AT (CR r1 #4).
    d_prev_ok, d_sig_ok = sessions[10], sessions[11]
    d_prev_late = sessions[12]
    d_prev_tax_late, d_sig_tax_late = sessions[14], sessions[15]
    insert_both(
        "market",
        "sector_taxonomy_snapshot_runs_v1",
        ["snapshot_date", "tag_type", "snapshot_id", "membership_checksum", "expected_row_count", "persisted_row_count", "status", "completed_at"],
        [
            (d_prev_ok, "industry", "snap-ind-1", "a" * 64, 10, 10, "ready", f"{d_prev_ok}T10:00:00Z"),
            (d_prev_ok, "industry_theme", "snap-thm-1", "b" * 64, 10, 10, "ready", f"{d_prev_ok}T10:05:00Z"),
            (d_prev_ok, "subindustry", "snap-sub-1", "c" * 64, 10, 10, "ready", f"{d_prev_ok}T10:10:00Z"),
            (d_prev_late, "industry", "snap-ind-2", "d" * 64, 10, 10, "ready", f"{d_prev_late}T10:00:00Z"),
            (d_prev_late, "industry_theme", "snap-thm-2", "e" * 64, 10, 10, "ready", f"{d_prev_late}T10:05:00Z"),
            (d_prev_late, "subindustry", "snap-sub-2", "f" * 64, 10, 10, "ready", f"{d_prev_late}T10:10:00Z"),
            (d_prev_tax_late, "industry", "snap-ind-3", "7" * 64, 10, 10, "ready", f"{d_prev_tax_late}T10:00:00Z"),
            (d_prev_tax_late, "industry_theme", "snap-thm-3", "8" * 64, 10, 10, "ready", f"{d_prev_tax_late}T10:05:00Z"),
            # Completed AFTER generation available_at (d_sig_tax_late T05:00:00Z): MUST exclude this day!
            (d_prev_tax_late, "subindustry", "snap-sub-3", "9" * 64, 10, 10, "ready", f"{d_sig_tax_late}T05:01:00Z"),
        ],
    )
    gen_ok_payload = json.dumps(
        {
            "schema_version": "sector-flow-pit-generation-v1",
            "date": d_prev_ok,
            "snapshot_ids": {"industry": "snap-ind-1", "industry_theme": "snap-thm-1", "subindustry": "snap-sub-1"},
            "rows": [
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry", "name": "semi"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry_theme", "name": "ai"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "subindustry", "name": "foundry"},
            ],
        },
        sort_keys=True,
    )
    gen_late_payload = json.dumps(
        {
            "schema_version": "sector-flow-pit-generation-v1",
            "date": d_prev_late,
            "snapshot_ids": {"industry": "snap-ind-2", "industry_theme": "snap-thm-2", "subindustry": "snap-sub-2"},
            "rows": [
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry", "name": "semi"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry_theme", "name": "ai"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "subindustry", "name": "foundry"},
            ],
        },
        sort_keys=True,
    )
    gen_tax_late_payload = json.dumps(
        {
            "schema_version": "sector-flow-pit-generation-v1",
            "date": d_prev_tax_late,
            "snapshot_ids": {"industry": "snap-ind-3", "industry_theme": "snap-thm-3", "subindustry": "snap-sub-3"},
            "rows": [
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry", "name": "semi"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "industry_theme", "name": "ai"},
                {"pit_lineage_version": "sector-flow-pit-v1", "classification": "subindustry", "name": "foundry"},
            ],
        },
        sort_keys=True,
    )
    insert_both(
        "market",
        "sector_flow_pit_generations_v1",
        ["generation_id", "signal_date", "available_at", "payload_json", "payload_checksum", "row_count"],
        [
            ("gen-ok-1", d_prev_ok, f"{d_sig_ok}T05:00:00Z", gen_ok_payload, "1" * 64, 3),
            ("gen-late-2", d_prev_late, f"{sessions[13]}T08:00:00Z", gen_late_payload, "2" * 64, 3),
            ("gen-tax-late-3", d_prev_tax_late, f"{d_sig_tax_late}T05:00:00Z", gen_tax_late_payload, "3" * 64, 3),
        ],
    )

    # ---- PAPER: plans, rewards, allocation manifests, plan reviews & heads ----
    l3_old = {"artifact_id": "art-old", "model_set": "active8"}
    l3_new = {"artifact_id": "art-new", "model_set": "active8"}
    p1_payload = json.dumps(
        {
            "execution_scope": "paper",
            "l3_identity": l3_old,
            "targets": {"2330": 0.6, "2317": 0.4},
            "opb": {
                "enabled": True,
                "arm_id": "arm_a",
                "status": "selected",
                "arm_inert": False,
                "effective_groups": [["arm_a"], ["arm_b"]],
                "context_identity": "ctx-001",
                "schema_version": "l4-opb-selection-arms-v3",
                "decision_inputs_digest": "dig-001",
                "arm_statistics": {"arm_a": {"samples": 10, "mean": 0.015}},
            },
        },
        sort_keys=True,
    )
    p2_payload = json.dumps(
        {
            "execution_scope": "shadow",
            "l3_identity": l3_old,
            "targets": {"2330": 1.0},
            "opb": {
                "enabled": False,
                "arm_id": "arm_b",
                "status": "inert",
                "arm_inert": True,
                "effective_groups": [["arm_a", "arm_b"]],
                "context_identity": "ctx-001",
                "schema_version": "l4-opb-selection-arms-v3",
                "decision_inputs_digest": "dig-002",
                "arm_statistics": {},
            },
        },
        sort_keys=True,
    )
    p3_payload = json.dumps(
        {
            "execution_scope": "paper",
            "l3_identity": l3_new,
            "targets": {},
            "opb": {
                "enabled": True,
                "arm_id": "arm_a",
                "status": "selected",
                "arm_inert": False,
                "effective_groups": None,
                "context_identity": "ctx-002",
                "schema_version": "l4-opb-selection-arms-v3",
                "decision_inputs_digest": "dig-003",
                "arm_statistics": None,
            },
        },
        sort_keys=True,
    )
    insert_both(
        "paper",
        "l4_portfolio_plans_v1",
        ["plan_id", "account_id", "signal_date", "policy_identity", "activated", "allocation_snapshot_id", "payload_json", "created_at"],
        [
            ("plan-001", 1, sessions[10], "pol-1", 1, "snap-001", p2_payload, f"{sessions[11]} 00:10:00"),
            ("plan-002", 1, sessions[10], "pol-1", 1, "snap-001", p1_payload, f"{sessions[11]} 00:30:00"),
            ("plan-003", 1, sessions[12], "pol-1", 1, "snap-002", p1_payload, f"{sessions[13]} 00:20:00"),
            ("plan-004", 1, sessions[15], "pol-2", 1, "snap-003", p3_payload, f"{sessions[16]} 00:25:00"),
            ("plan-005", 1, sessions[16], "pol-2", 0, "snap-004", p3_payload, f"{sessions[17]} 00:25:00"),
        ],
    )
    insert_both(
        "paper",
        "l4_policy_account_rewards_v1",
        ["receipt_id", "known_date", "policy_identity", "payload_json", "created_at"],
        [
            ("rcpt-001", sessions[11], "pol-1", json.dumps({"arm_id": "arm_a", "complete": True, "reason": "ok", "reward": 0.0125, "arm_inert": False, "execution_policy": "legacy"}), f"{sessions[11]} 08:00:00"),
            ("rcpt-002", sessions[12], "pol-1", json.dumps({"arm_id": "arm_b", "complete": False, "reason": "missing_bar", "reward": None, "arm_inert": True, "execution_policy": "v2"}), f"{sessions[12]} 08:00:00"),
            ("rcpt-003", sessions[15], "pol-2", json.dumps({"arm_id": "arm_a", "complete": True, "reason": "ok", "reward": -0.005, "arm_inert": False, "execution_policy": "legacy"}), f"{sessions[15]} 08:00:00"),
        ],
    )
    insert_both(
        "paper",
        "allocation_context_manifests_v1",
        ["snapshot_id", "signal_date", "source_run_id", "snapshot_kind", "manifest_checksum", "cold_locator", "payload_bytes", "part_count", "prospective", "frozen_at", "created_at"],
        [
            ("snap-001", sessions[10], "run-1222", "allocation_context", "a" * 64, "gs://bucket/snap-001", 1024, 1, 1, f"{sessions[10]}T06:00:00Z", f"{sessions[10]} 06:00:00"),
            ("snap-002", sessions[12], "run-1224", "allocation_context", "b" * 64, "gs://bucket/snap-002", 2048, 1, 1, f"{sessions[12]}T06:00:00Z", f"{sessions[12]} 06:00:00"),
        ],
    )
    insert_both(
        "paper",
        "paper_daily_plan_reviews_v1",
        ["account_id", "trade_date", "checksum", "plan_id", "previous_hash", "revision", "payload_json", "created_at"],
        [
            (1, sessions[11], "chk-11-r0", "plan-001", None, 0, '{"v":0}', f"{sessions[11]} 00:30:00"),
            (1, sessions[11], "chk-11-r1", "plan-002", "chk-11-r0", 1, '{"v":1}', f"{sessions[11]} 00:45:00"),
            (1, sessions[13], "chk-13-r0", "plan-003", None, 0, '{"v":0}', f"{sessions[13]} 00:25:00"),
        ],
    )
    insert_both(
        "paper",
        "paper_daily_plan_heads_v1",
        ["account_id", "trade_date", "checksum", "plan_id"],
        [
            (1, sessions[11], "chk-11-r1", "plan-002"),
            (1, sessions[13], "chk-13-r0", "plan-003"),
        ],
    )

    for sc in sconns.values():
        sc.commit()
    pg_conn.commit()


class TestCard1046LivePg16Parity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        assert_safe_local_test_dsn(PG_DSN)
        cls.pairs = load_card1046_sql_pairs(REPO_ROOT)
        cls.by_id = {p.statement_id: p for p in cls.pairs}
        cls.pg_conn = psycopg.connect(PG_DSN, autocommit=False)
        cls.sconns: dict[str, sqlite3.Connection] = {}
        for dom in DOMAINS:
            cls.sconns[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        # Ensure Card #962 sv_compat.sqlite_datetime/sqlite_date precision fix is applied
        fix_sql = (CLOUDSQL_DIR / "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql").read_text(encoding="utf-8")
        with cls.pg_conn.cursor() as cur:
            cur.execute(fix_sql)
        cls.pg_conn.commit()
        _seed_identical_fixtures(cls.sconns, cls.pg_conn)

        # Retrieve seeded session calendar
        cls.sessions = [
            r["date"]
            for r in _sq_exec(
                cls.sconns["market"],
                "SELECT date FROM canonical_market_daily WHERE stock_id='0050' AND source='finlab.price' ORDER BY date",
            )
        ]

    @classmethod
    def tearDownClass(cls) -> None:
        for sc in cls.sconns.values():
            sc.close()
        cls.pg_conn.close()

    def _assert_read_parity(
        self,
        pair: Card1046SqlPair,
        params: list[Any],
        *,
        ordered: bool = True,
        json_columns: tuple[str, ...] = (),
        allow_empty: bool = False,
    ) -> list[dict[str, Any]]:
        s_cols, s_rows = _sq_exec_raw(self.sconns[pair.domain], pair.d1_sql, params)
        p_cols, p_rows = _pg_exec_raw(self.pg_conn, pair.pg_sql, params)
        report = compare_result_sets(
            pair.statement_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=ordered,
            json_columns=json_columns,
            allow_empty=allow_empty,
        )
        self.assertTrue(report.ok, f"Parity diff for {pair.statement_id}: {report.diffs}\nSQLite={s_rows}\nPG={p_rows}")
        return [dict(zip(p_cols, r)) for r in p_rows]

    def test_01_all_25_statements_sqlite_vs_pg16_parity(self) -> None:
        s = self.sessions
        tested_keys: set[str] = set()

        def check_read(
            sid: str,
            params: list[Any],
            *,
            ordered: bool = True,
            json_columns: tuple[str, ...] = (),
            allow_empty: bool = False,
        ) -> None:
            pair = self.by_id[sid]
            self._assert_read_parity(pair, params, ordered=ordered, json_columns=json_columns, allow_empty=allow_empty)
            tested_keys.add(pair.inventory_key)

        # Item 1 (2 reads + 1 write)
        check_read("card1046.walk_forward.load_webhook", ["wf-run-001"])
        check_read("card1046.walk_forward.ev_parity_latest_date", ["score-v2-active8-components-v3"])

        # Write parity for walk_forward.record_terminal_poll
        w_pair = self.by_id["card1046.walk_forward.record_terminal_poll"]
        w_params = [
            "ml-controller-external-terminal-poll",
            json.dumps({"run_id": "wf-run-001", "cohort_id": "c-202612"}, sort_keys=True),
            "completed",
            "external_terminal_poll",
            "wf-run-001",
        ]
        self.sconns["ops"].execute(w_pair.d1_sql, w_params)
        self.sconns["ops"].commit()
        _pg_exec(self.pg_conn, w_pair.pg_sql, w_params)
        self.pg_conn.commit()
        s_cols, s_rows = _sq_exec_raw(self.sconns["ops"], "SELECT idempotency_key, received_at, source, action, payload_summary, status, downstream_notes FROM webhook_log ORDER BY idempotency_key")
        p_cols, p_rows = _pg_exec_raw(self.pg_conn, "SELECT idempotency_key, received_at, source, action, payload_summary, status, downstream_notes FROM ops.webhook_log ORDER BY idempotency_key")
        w_rep = compare_result_sets(
            w_pair.statement_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            clock_columns=("received_at",),
            json_columns=("payload_summary",),
        )
        self.assertTrue(w_rep.ok, f"Write parity diff for {w_pair.statement_id}: {w_rep.diffs}")
        tested_keys.add(w_pair.inventory_key)

        # Item 2 (5 reads)
        check_read("card1046.l4_opb_arm_replay.first_formal_plan", [s[10]])
        check_read("card1046.l4_opb_arm_replay.load_session_prices_in2", ["2330", "6510", s[9], s[12]], ordered=False)
        check_read("card1046.l4_opb_arm_replay.next_sessions", ["0050", s[10], 5])
        check_read("card1046.l4_opb_arm_replay.attach_daily_replay_dates", [s[16], 10])
        check_read("card1046.l4_distribution_context.policy_account_rewards", [s[16]])

        # Item 3 (7 reads)
        check_read("card1046.l4_opb_cutover_warm_start.load_pool_volumes_in2", ["2330", "2317", s[8], s[14]])
        check_read("card1046.l4_opb_cutover_warm_start.risk_calendar_dates", ["0050", s[30], 25])
        check_read("card1046.l4_opb_cutover_warm_start.risk_prices_in2", ["2330", "6510", s[9], s[12]], ordered=False)
        check_read("card1046.l4_opb_cutover_warm_start.hold_status_sessions", ["0050", s[10], 5])
        check_read("card1046.l4_opb_cutover_warm_start.cutover_plan_with_digests", [s[16], 12], json_columns=("l3",))
        check_read("card1046.l4_opb_cutover_warm_start.load_plan_target_symbols", ["plan-002"], ordered=False)
        # Also verify empty targets object returns 0 rows identically (no jsonb_each error)
        check_read("card1046.l4_opb_cutover_warm_start.load_plan_target_symbols", ["plan-004"], allow_empty=True)
        check_read("card1046.l4_opb_cutover_warm_start.cutover_plan", [s[16], 12], json_columns=("l3",))

        # Item 4 (10 reads, incl. arities 1, 2, 5, 40 for metaLearningRewardLedger.ts)
        check_read("card1046.meta_learning_reward_ledger.daily_recommendations_pairs_1", ["2026-12-24", "101"], ordered=False)
        check_read("card1046.meta_learning_reward_ledger.daily_recommendations_pairs_2", ["2026-12-24", "101", "2026-12-22", "102"], ordered=False)
        check_read(
            "card1046.meta_learning_reward_ledger.daily_recommendations_pairs_5",
            ["2026-12-24", "101", "2026-12-24", "103", "2026-12-22", "101", "2026-12-22", "102", "2026-12-26", "102"],
            ordered=False,
        )
        # Full batch size 40 (matching production chunk cap)
        params_40: list[Any] = ["2026-12-24", "101", "2026-12-22", "102"] + ["2026-01-01", "99999"] * 38
        check_read("card1046.meta_learning_reward_ledger.daily_recommendations_pairs_40", params_40, ordered=False)

        check_read("card1046.paired_nav_collection.lookup_existing_allocation_context", ["snap-001"])
        check_read("card1046.pipeline_decision_maturity.l4_target_symbol_names_in2", ["2330", "2454"], ordered=False)
        # Also verify arity 1 and arity 3 of l4TargetSymbolNamesPgSql
        for k, syms in ((1, ["2330"]), (3, ["2330", "2317", "2454"])):
            d1_k = _eval_l4_target_symbol_names_ts("worker/src/lib/pipelineDecisionMaturity.ts", k, pg=False, repo_root=REPO_ROOT)
            pg_k = _eval_l4_target_symbol_names_ts("worker/src/lib/pipelineDecisionMaturity.ts", k, pg=True, repo_root=REPO_ROOT)
            sc_k, sr_k = _sq_exec_raw(self.sconns["core"], d1_k, syms)
            pc_k, pr_k = _pg_exec_raw(self.pg_conn, pg_k, syms)
            rep_k = compare_result_sets(f"l4_names_in{k}", sc_k, sr_k, pc_k, pr_k, ordered=False)
            self.assertTrue(rep_k.ok, f"l4_names_in{k} diffs: {rep_k.diffs}")

        check_read("card1046.pipeline_decision_maturity.canonical_head", ["2026-12-25"])
        check_read("card1046.pipeline_decision_maturity.sector_pit_readiness", [s[20]])
        check_read("card1046.monitoring_opb.plans", [1, s[10]], json_columns=("arm_statistics_json",))
        check_read("card1046.monitoring_opb.receipts", [2])
        check_read("card1046.monitoring_model_ops.policy_seal_heads", [1, s[10], s[16]])
        check_read("card1046.monitoring_model_ops.policy_seal_reviews", [1, s[10], s[16]])
        check_read("card1046.monitoring_model_ops.opb_ledger_plans", [1, s[10]])

        self.assertEqual(tested_keys, set(CARD1046_INVENTORY_KEYS))

    def test_02_item1_monthly_dispatch_and_ev_parity_flow_on_pg16(self) -> None:
        """Execute Item 1 (walk_forward.py) webhook load -> terminal poll UPDATE -> readback -> EV parity date on PG16."""
        pg_adapter = _TranslatingPgAdapter(self.pg_conn, self.pairs)
        sq_ops = _SqliteAdapter(self.sconns["ops"])
        sq_core = _SqliteAdapter(self.sconns["core"])

        d1_load = self.by_id["card1046.walk_forward.load_webhook"].d1_sql
        d1_upd = self.by_id["card1046.walk_forward.record_terminal_poll"].d1_sql
        d1_ev = self.by_id["card1046.walk_forward.ev_parity_latest_date"].d1_sql

        # 1. Load webhook
        self.assertEqual(pg_adapter.query(d1_load, ["wf-run-002"]), sq_ops.query(d1_load, ["wf-run-002"]))
        # 2. Record terminal poll update
        upd_params = ["ml-controller-durable-modal-poll", '{"run_id":"wf-run-002","status":"ok"}', "completed", "durable_modal_poll_terminal", "wf-run-002"]
        pg_adapter.execute(d1_upd, upd_params)
        self.pg_conn.commit()
        sq_ops.execute(d1_upd, upd_params)
        # 3. Readback updated webhook
        self.assertEqual(pg_adapter.query(d1_load, ["wf-run-002"]), sq_ops.query(d1_load, ["wf-run-002"]))
        # 4. EV parity latest date
        pg_ev = pg_adapter.query(d1_ev, ["score-v2-active8-components-v3"])
        sq_ev = sq_core.query(d1_ev, ["score-v2-active8-components-v3"])
        self.assertEqual(pg_ev, sq_ev)
        self.assertEqual(pg_ev[0]["prediction_date"], "2026-12-24")
        self.assertTrue(all("ops." in q or "core." in q for q in pg_adapter.executed_pg_sql))

    def test_03_item2_opb_nightly_replay_flow_on_pg16(self) -> None:
        """Execute real Item 2 production functions against PG16 adapter vs SQLite adapter."""
        from services import l4_opb_arm_replay as replay_mod

        pg_adapter = _TranslatingPgAdapter(self.pg_conn, self.pairs)
        sq_paper = _SqliteAdapter(self.sconns["paper"])
        sq_market = _SqliteAdapter(self.sconns["market"])
        s = self.sessions

        # 1. first_formal_plan (skips shadow plan-001, returns paper plan-002 published before 09:00 TW)
        pg_row, pg_plan = replay_mod.first_formal_plan(pg_adapter, s[10], s[11])
        sq_row, sq_plan = replay_mod.first_formal_plan(sq_paper, s[10], s[11])
        self.assertIsNotNone(pg_row)
        self.assertEqual(pg_row["plan_id"], "plan-002")
        self.assertEqual(pg_row, sq_row)
        self.assertEqual(pg_plan, sq_plan)

        # 2. load_session_prices (3 symbols incl. finlab.price precedence over finlab.rotc_price on 2330)
        pg_prices = replay_mod.load_session_prices(["2330", "2317", "6510"], s[9:13], query=pg_adapter.query)
        sq_prices = replay_mod.load_session_prices(["2330", "2317", "6510"], s[9:13], query=sq_market.query)
        self.assertEqual(pg_prices, sq_prices)
        self.assertEqual(pg_prices[("2330", s[10])], (910.0, 912.0))

        # 3. replay_day_v3 calendar read (via next_sessions SQL) + attach_daily_replay signal_dates discovery
        d1_next = self.by_id["card1046.l4_opb_arm_replay.next_sessions"].d1_sql
        self.assertEqual(pg_adapter.query(d1_next, ["0050", s[10], 5]), sq_market.query(d1_next, ["0050", s[10], 5]))
        d1_dates = self.by_id["card1046.l4_opb_arm_replay.attach_daily_replay_dates"].d1_sql
        self.assertEqual(pg_adapter.query(d1_dates, [s[16], 10]), sq_paper.query(d1_dates, [s[16], 10]))

        # 4. l4_distribution_context legacy reward reader query
        d1_rew = self.by_id["card1046.l4_distribution_context.policy_account_rewards"].d1_sql
        pg_rew = [json.loads(r["payload_json"]) for r in pg_adapter.query(d1_rew, [s[16]])]
        sq_rew = [json.loads(r["payload_json"]) for r in sq_paper.query(d1_rew, [s[16]])]
        self.assertEqual(pg_rew, sq_rew)
        self.assertEqual(len(pg_rew), 3)

    def test_04_item3_cutover_warm_start_flow_on_pg16(self) -> None:
        """Execute real Item 3 production functions against PG16 adapter vs SQLite adapter."""
        from services import l4_opb_cutover_warm_start as warm_mod

        pg_adapter = _TranslatingPgAdapter(self.pg_conn, self.pairs)
        sq_paper = _SqliteAdapter(self.sconns["paper"])
        sq_market = _SqliteAdapter(self.sconns["market"])
        s = self.sessions

        # 1. load_pool_volumes (3 symbols -> dynamic IN(3))
        pg_vols = warm_mod.load_pool_volumes(pg_adapter.query, ["2330", "2317", "0050"], day=s[20])
        sq_vols = warm_mod.load_pool_volumes(sq_market.query, ["2330", "2317", "0050"], day=s[20])
        self.assertEqual(pg_vols, sq_vols)
        self.assertTrue(len(pg_vols[0]["prices"]) > 10)

        # 2. load_canonical_risk_payloads (20+ session calendar + dynamic IN(3) risk prices)
        pg_risk = warm_mod.load_canonical_risk_payloads(pg_adapter.query, ["2330", "2317", "6510"], day=s[30], lookback=22)
        sq_risk = warm_mod.load_canonical_risk_payloads(sq_market.query, ["2330", "2317", "6510"], day=s[30], lookback=22)
        self.assertEqual(pg_risk, sq_risk)

        # 3. hold_status (closed before cutover -> None; past cutover -> skipped)
        live = {"opb": {"market_proxy": "0050"}}
        self.assertIsNone(warm_mod.hold_status(pg_adapter.query, live, s[10], s[20]))
        self.assertEqual(
            warm_mod.hold_status(pg_adapter.query, live, s[10], s[14]),
            warm_mod.hold_status(sq_market.query, live, s[10], s[14]),
        )

        # 4. _cutover_plan_with_digests & cutover_plan
        l3_new = {"artifact_id": "art-new", "model_set": "active8"}
        pg_cut_d = warm_mod._cutover_plan_with_digests(pg_adapter.query, l3_new, through=s[16], scan_days=10)
        sq_cut_d = warm_mod._cutover_plan_with_digests(sq_paper.query, l3_new, through=s[16], scan_days=10)
        self.assertEqual(pg_cut_d, sq_cut_d)
        self.assertEqual(pg_cut_d[0], s[15])
        self.assertEqual(pg_cut_d[1], [s[12], s[10]])

        pg_cut = warm_mod.cutover_plan(pg_adapter.query, l3_new, through=s[16], scan_days=10)
        sq_cut = warm_mod.cutover_plan(sq_paper.query, l3_new, through=s[16], scan_days=10)
        self.assertEqual(pg_cut, sq_cut)

        # 5. _load_plan_target_symbols (non-empty + empty)
        self.assertEqual(
            warm_mod._load_plan_target_symbols(pg_adapter.query, "plan-002"),
            warm_mod._load_plan_target_symbols(sq_paper.query, "plan-002"),
        )
        self.assertEqual(warm_mod._load_plan_target_symbols(pg_adapter.query, "plan-002"), ["2317", "2330"])
        self.assertEqual(warm_mod._load_plan_target_symbols(pg_adapter.query, "plan-004"), [])

    def test_05_mutation_and_tiebreaker_red_proofs(self) -> None:
        """Mutating PG predicates or flipping tie-breakers MUST fail parity RED."""
        s = self.sessions
        # Mutation 1: flip ORDER BY created_at ASC -> DESC on first_formal_plan
        p1 = self.by_id["card1046.l4_opb_arm_replay.first_formal_plan"]
        mut1 = p1.pg_sql.replace("created_at ASC", "created_at DESC")
        sc1, sr1 = _sq_exec_raw(self.sconns["paper"], p1.d1_sql, [s[10]])
        pc1, pr1 = _pg_exec_raw(self.pg_conn, mut1, [s[10]])
        rep1 = compare_result_sets("mut_first_formal_plan", sc1, sr1, pc1, pr1)
        self.assertFalse(rep1.ok, "Flipping ORDER BY must fail parity RED")

        # Mutation 2: change ILIKE -> LIKE on canonical_head (misses uppercase SCREENER row!)
        p2 = self.by_id["card1046.pipeline_decision_maturity.canonical_head"]
        mut2 = p2.pg_sql.replace("ILIKE", "LIKE")
        sc2, sr2 = _sq_exec_raw(self.sconns["ops"], p2.d1_sql, ["2026-12-25"])
        pc2, pr2 = _pg_exec_raw(self.pg_conn, mut2, ["2026-12-25"])
        rep2 = compare_result_sets("mut_canonical_head_like", sc2, sr2, pc2, pr2)
        self.assertFalse(rep2.ok, "Changing ILIKE to LIKE must fail parity RED")

        # Mutation 3: naive sv_compat.json_extract on boolean `enabled` returns text instead of int -> fails RED
        p3 = self.by_id["card1046.monitoring_opb.plans"]
        mut3 = re.sub(
            r"CASE jsonb_typeof\(j\.opb -> 'enabled'\)[\s\S]*?END AS enabled",
            "sv_compat.json_extract(p.payload_json, '$.opb.enabled') AS enabled",
            p3.pg_sql,
        )
        self.assertNotEqual(mut3, p3.pg_sql)
        sc3, sr3 = _sq_exec_raw(self.sconns["paper"], p3.d1_sql, [1, s[10]])
        pc3, pr3 = _pg_exec_raw(self.pg_conn, mut3, [1, s[10]])
        rep3 = compare_result_sets("mut_opb_bool_text", sc3, sr3, pc3, pr3, json_columns=("arm_statistics_json",))
        self.assertFalse(rep3.ok, "Returning string instead of int for boolean json_extract must fail RED")

        # Mutation 4 (CR r1 #4): removing t.completed_at <= g.available_at lets gen-tax-late-3 slip through -> fails RED
        p4 = self.by_id["card1046.pipeline_decision_maturity.sector_pit_readiness"]
        mut4 = p4.pg_sql.replace(
            "sv_compat.sqlite_datetime(t.completed_at) <= sv_compat.sqlite_datetime(g.available_at)",
            "TRUE",
        )
        self.assertNotEqual(mut4, p4.pg_sql)
        sc4, sr4 = _sq_exec_raw(self.sconns["market"], p4.d1_sql, [s[20]])
        pc4, pr4 = _pg_exec_raw(self.pg_conn, mut4, [s[20]])
        rep4 = compare_result_sets("mut_sector_pit_completed_at", sc4, sr4, pc4, pr4)
        self.assertFalse(rep4.ok, "Bypassing t.completed_at <= g.available_at must fail parity RED")

    def test_05b_cr_r1_receipt_sequence_gap_and_same_day_cutover_limit(self) -> None:
        """CR r1 #1 & #2 live PG16 regression tests:
        1. OPB_RECEIPTS_PG_SQL returns full N rows even after duplicate ON CONFLICT DO NOTHING inserts consume PG sequence IDs.
        2. PG_WARM_CUTOVER_PLAN_SQL matches SQLite when 4 plans share one signal_date with distinct l3_identity and LIMIT cuts mid-day.
        """
        s = self.sessions
        # 1. Duplicate receipt writes (ON CONFLICT DO NOTHING) cause PG legacy_rowid gaps
        rcpt_pair = self.by_id["card1046.monitoring_opb.receipts"]
        sq_paper = self.sconns["paper"]
        try:
            for idx in range(10):
                rid = f"rcpt-gap-{idx:02d}"
                kd = s[16 + idx]
                payload = json.dumps({"arm_id": "arm_a", "complete": True, "reason": "ok", "reward": 0.01, "arm_inert": False})
                ts = f"{kd} 08:00:00"
                for _attempt in range(2):
                    sq_paper.execute(
                        "INSERT OR IGNORE INTO l4_policy_account_rewards_v1 "
                        "(receipt_id, known_date, policy_identity, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                        (rid, kd, "pol-gap", payload, ts),
                    )
                    with self.pg_conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO paper.l4_policy_account_rewards_v1 "
                            "(receipt_id, known_date, policy_identity, payload_json, created_at) "
                            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (receipt_id) DO NOTHING",
                            (rid, kd, "pol-gap", payload, ts),
                        )
            sq_paper.commit()
            self.pg_conn.commit()

            sc, sr = _sq_exec_raw(sq_paper, rcpt_pair.d1_sql, [8])
            pc, pr = _pg_exec_raw(self.pg_conn, rcpt_pair.pg_sql, [8])
            self.assertEqual(len(sr), 8)
            self.assertEqual(len(pr), 8, "PG must still return 8 receipts despite ON CONFLICT sequence gaps")
            rep = compare_result_sets("cr_r1_receipt_gaps", sc, sr, pc, pr)
            self.assertTrue(rep.ok, rep.to_dict())

            # Mutation RED: old `legacy_rowid > MAX - $1` formula drops rows when sequence has gaps
            old_buggy = rcpt_pair.pg_sql.replace(
                "r.legacy_rowid IN (SELECT legacy_rowid FROM paper.l4_policy_account_rewards_v1 ORDER BY legacy_rowid DESC LIMIT $1)",
                "r.legacy_rowid > (SELECT MAX(legacy_rowid) FROM paper.l4_policy_account_rewards_v1) - $1",
            )
            self.assertNotEqual(old_buggy, rcpt_pair.pg_sql)
            _, pr_old = _pg_exec_raw(self.pg_conn, old_buggy, [8])
            self.assertLess(len(pr_old), 8, "Old MAX - $1 formula must drop rows under ON CONFLICT gaps")

            # 2. Same signal_date with 4 activated plans (1 old L3 first, then 3 new L3) + scan_days=1 (LIMIT 3)
            same_day = s[25]
            l3_old = {"artifact_id": "art-old-cr", "model_set": "active8"}
            l3_new = {"artifact_id": "art-new-cr", "model_set": "active8"}
            for pid, l3_obj, created in [
                ("plan-sameday-1-old", l3_old, f"{same_day} 00:01:00"),
                ("plan-sameday-2-new", l3_new, f"{same_day} 00:02:00"),
                ("plan-sameday-3-new", l3_new, f"{same_day} 00:03:00"),
                ("plan-sameday-4-new", l3_new, f"{same_day} 00:04:00"),
            ]:
                pl = json.dumps({"l3_identity": l3_obj, "targets": {"2330": 1.0}}, sort_keys=True)
                sq_paper.execute(
                    "INSERT INTO l4_portfolio_plans_v1 "
                    "(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) "
                    "VALUES (?, 1, ?, 'pol-sd', 1, 'snap-sd', ?, ?)",
                    (pid, same_day, pl, created),
                )
                with self.pg_conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO paper.l4_portfolio_plans_v1 "
                        "(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) "
                        "VALUES (%s, 1, %s, 'pol-sd', 1, 'snap-sd', %s, %s)",
                        (pid, same_day, pl, created),
                    )
            sq_paper.commit()
            self.pg_conn.commit()

            from services import l4_opb_cutover_warm_start as warm_mod

            sq_paper_q = _SqliteAdapter(sq_paper)
            pg_adapter = _TranslatingPgAdapter(self.pg_conn, self.pairs)
            sq_cut = warm_mod.cutover_plan(sq_paper_q.query, l3_new, through=same_day, scan_days=1)
            pg_cut = warm_mod.cutover_plan(pg_adapter.query, l3_new, through=same_day, scan_days=1)
            self.assertEqual(sq_cut, (None, [], False), "Newest 3 plans on same_day are all l3_new so scan_days=1 sees no cutover")
            self.assertEqual(pg_cut, sq_cut)

            # Mutation RED: flipping legacy_rowid DESC -> ASC picks the oldest plan first and diverges from SQLite
            cut_pair = self.by_id["card1046.l4_opb_cutover_warm_start.cutover_plan"]
            mut_asc = cut_pair.pg_sql.replace("legacy_rowid DESC", "legacy_rowid ASC")
            self.assertNotEqual(mut_asc, cut_pair.pg_sql)
            sc_c, sr_c = _sq_exec_raw(sq_paper, cut_pair.d1_sql, [same_day, 3])
            pc_c, pr_c = _pg_exec_raw(self.pg_conn, mut_asc, [same_day, 3])
            rep_c = compare_result_sets("mut_cutover_asc", sc_c, sr_c, pc_c, pr_c, json_columns=("l3",))
            self.assertFalse(rep_c.ok, "Flipping legacy_rowid DESC to ASC must fail parity RED")
        finally:
            # Clean up temporary rows so subsequent tests see the baseline seed
            sq_paper.execute("DELETE FROM l4_policy_account_rewards_v1 WHERE receipt_id LIKE 'rcpt-gap-%'")
            sq_paper.execute("DELETE FROM l4_portfolio_plans_v1 WHERE plan_id LIKE 'plan-sameday-%'")
            sq_paper.commit()
            with self.pg_conn.cursor() as cur:
                cur.execute("DELETE FROM paper.l4_policy_account_rewards_v1 WHERE receipt_id LIKE 'rcpt-gap-%'")
                cur.execute("DELETE FROM paper.l4_portfolio_plans_v1 WHERE plan_id LIKE 'plan-sameday-%'")
            self.pg_conn.commit()

    def test_06_sha_lockfile_verify(self) -> None:
        entries = {p.statement_id: (p.d1_sql, p.pg_sql) for p in self.pairs}
        if os.environ.get("SV_UPDATE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        mismatches = verify_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches}")


if __name__ == "__main__":
    unittest.main()
