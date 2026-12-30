#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1, r2): Live SQLite vs PostgreSQL 16.16 parity,
real 2-connection concurrency (F1/F2), mid-flight 6-statement rollback (F2), F3 exact-minute
& midnight boundary verification (with Card #962 / PR #911 fix), F5 strict Decimal/bigint
parity, and SPEC #7 full-row write parity + live-verified SHA-256 lockfile.

ZERO copy-pasted production SQL: every ParityCase pulls `d1_sql` and `pg_sql` directly
from live production `.ts` (via `tsx`) and `.py` sources through
`p4_paper_batch1_sql_catalog.load_batch1_dual_sql()`.

Financial redaction: all `paper` domain cases enforce `redact_values=True` so diff reports
emit ONLY row counts, row index, column names, and diff codes (NEVER amounts/prices/shares).

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local PostgreSQL 16 (`LC_COLLATE='C'`)
instance. Fails closed if unset.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p4_paper_batch1_sql_catalog import (  # noqa: E402
    SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY,
    SAME_PLAN_TABLES,
    STATEMENT_KEY_TO_PG_SYMBOL,
    load_batch1_dual_sql,
    load_batch1_lock_statements,
)
from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    ParityCase,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

CATALOG = load_batch1_dual_sql(REPO_ROOT)
LOCK_SQLS = load_batch1_lock_statements(REPO_ROOT)
PARITY_SHA_LOCK_PATH = CLOUDSQL_DIR / "p4_paper_batch1_parity_sha_lock.json"

COVERED_STATEMENT_KEYS: frozenset[str] = frozenset(STATEMENT_KEY_TO_PG_SYMBOL.keys()) | frozenset(
    f"{SAME_PLAN_DYNAMIC_TABLE_INVENTORY_KEY}:{t}" for t in SAME_PLAN_TABLES
)

# PG version of `paperOrderIntent.ts:78` guarded buy-intent registration (next batch owns
# `paperOrderIntent.ts` itself; used here strictly as the contending writer in 2-connection F1/F2 tests).
_BUY_INTENT_GUARDED_INSERT_PG_SQL = """
INSERT INTO paper.paper_order_intents
  (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at)
SELECT $1, $2, $3, $4, 'buy', 'auto_ml', 'running',
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = $5 AND plan_id = $6)
   AND COALESCE((SELECT shares FROM paper.paper_positions WHERE account_id = $7 AND symbol = $8), 0) = $9
   AND EXISTS (
         SELECT 1 FROM paper.paper_daily_plan_heads_v1
          WHERE account_id = $10 AND trade_date = $11 AND checksum = $12 AND plan_id = $13
       )
   AND NOT EXISTS (
         SELECT 1 FROM paper.paper_order_intents
          WHERE account_id = $14 AND trade_date = $15 AND symbol = $16 AND side = 'buy'
            AND status IN ('filled', 'partial')
       )
ON CONFLICT (intent_key) DO NOTHING
"""


def _require_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "CLOUDSQL_TEST_PG_DSN is required for live PG16 parity tests (fail-closed)"
        )
    return dsn


def _connect_pg():
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(_require_pg_dsn(), autocommit=False)


def _seed_both(runner: DualDbParityRunner, domain: str, d1_sql: str, params: tuple[Any, ...] = ()) -> None:
    """Seed identical test fixture rows into SQLite and PG16 (fixture setup helper only)."""
    pg_sql = re.sub(
        r"\bINSERT\s+INTO\s+([a-z_][a-z0-9_]*)\b",
        rf"INSERT INTO {domain}.\1",
        d1_sql,
        flags=re.IGNORECASE,
    )
    idx = 0

    def _repl(_m: re.Match[str]) -> str:
        nonlocal idx
        idx += 1
        return f"${idx}"

    pg_sql = re.sub(r"\?", _repl, pg_sql)
    runner._run_sqlite(d1_sql, params)
    runner._run_pg(pg_sql, params)


def _resolve_full_row_verify(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    domain: str,
    table: str,
    order_by: str | None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Resolve full-row all-column verification for a write table.

    Uses `ParityCase.verify_full_row_table` directly when PG and SQLite share identical columns;
    when PG adds the synthetic `legacy_rowid` identity column (tables without INTEGER PK in D1),
    explicitly selects 100% of logical columns on both engines and asserts zero missing columns.
    """
    sqlite_cols = [row[1] for row in runner.sqlite_con.execute(f"PRAGMA table_info({table})").fetchall()]
    with runner.pg_conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (domain, table),
        )
        pg_cols = [row[0] for row in cur.fetchall()]
    pg_logical_cols = [c for c in pg_cols if c != "legacy_rowid"]
    tc.assertEqual(
        sqlite_cols,
        pg_logical_cols,
        f"Full-row logical schema drift on {domain}.{table}: sqlite={sqlite_cols} pg={pg_cols}",
    )
    if pg_cols == sqlite_cols:
        return table, order_by, None, None
    col_list = ", ".join(sqlite_cols)
    order_clause = f" ORDER BY {order_by}" if order_by else ""
    return None, None, f"SELECT {col_list} FROM {table}{order_clause}", f"SELECT {col_list} FROM {domain}.{table}{order_clause}"


def _run_catalog_case(
    tc: unittest.TestCase,
    runner: DualDbParityRunner,
    executed_keys: set[str],
    stmt_key: str,
    *,
    case_suffix: str = "",
    params: tuple[Any, ...] = (),
    verify_full_row_table: str | None = None,
    verify_full_row_order_by: str | None = None,
    ordered: bool = True,
    allow_empty: bool = False,
    clock_columns: tuple[str, ...] = (),
    json_columns: tuple[str, ...] = (),
    boolean_columns: tuple[str, ...] = (),
    aggregate_float_columns: tuple[str, ...] = (),
    check_rowcount: bool = True,
) -> Any:
    spec = CATALOG[stmt_key]
    executed_keys.add(stmt_key)
    cid = f"{stmt_key}{case_suffix}"
    redact = spec.domain == "paper"
    v_tbl: str | None = None
    v_ord: str | None = None
    v_d1: str | None = None
    v_pg: str | None = None
    if verify_full_row_table:
        v_tbl, v_ord, v_d1, v_pg = _resolve_full_row_verify(
            tc, runner, spec.domain, verify_full_row_table, verify_full_row_order_by
        )
    rep = runner.run_case(
        ParityCase(
            case_id=cid,
            domain=spec.domain,
            direction=spec.direction,  # type: ignore[arg-type]
            d1_sql=spec.d1_sql,
            pg_sql=spec.pg_sql,
            params=params,
            verify_d1_sql=v_d1,
            verify_pg_sql=v_pg,
            verify_full_row_table=v_tbl,
            verify_full_row_order_by=v_ord,
            ordered=ordered,
            allow_empty=allow_empty,
            clock_columns=clock_columns,
            json_columns=json_columns,
            boolean_columns=boolean_columns,
            aggregate_float_columns=aggregate_float_columns,
            redact_values=redact,
            check_rowcount=check_rowcount,
        )
    )
    tc.assertTrue(rep.ok, f"Parity mismatch for {cid} ({spec.file}:{spec.pg_symbol}): {rep.to_dict()}")
    if redact:
        tc.assertTrue(rep.redacted, f"Paper statement {cid} MUST enforce financial redaction")
    return rep


def _load_card962_sv_compat_fix_sql() -> str:
    """Load Card #962 (PR #911) fixed `sv_compat.sqlite_date` / `sqlite_datetime` SQL
    directly from `origin/gemini/card-962-pg-sqlite-datetime-fix` (prerequisite PR #911).
    Does NOT modify `scripts/cloudsql/build_pg_ddl.py` in PR #903.
    """
    rel = "scripts/cloudsql/pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql"
    local_path = REPO_ROOT / rel
    if local_path.is_file():
        return local_path.read_text(encoding="utf-8")
    for ref in ("origin/gemini/card-962-pg-sqlite-datetime-fix", "gemini/card-962-pg-sqlite-datetime-fix"):
        proc = subprocess.run(
            ["git", "-C", str(REPO_ROOT), "show", f"{ref}:{rel}"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        if proc.returncode == 0 and "sv_compat.sqlite_datetime" in proc.stdout:
            return proc.stdout
    raise RuntimeError(
        "Card #962 (PR #911) sv_compat precision fix SQL not found locally or on "
        "origin/gemini/card-962-pg-sqlite-datetime-fix (merge PR #911 first)"
    )


def _seed_plan_swap_fixture(pg_conn: Any) -> dict[str, str]:
    """Seed minimal consistent paper dual-head state into PG16 for 2-conn concurrency & rollback tests."""
    import psycopg  # type: ignore[import-not-found]

    plan_a = "a" * 64
    plan_c = "c" * 64
    snap_1 = "1" * 64
    chk_old = "d" * 64
    chk_new = "e" * 64
    old_review_json = json.dumps({"checksum": chk_old, "planId": plan_a, "revision": 1}, sort_keys=True)
    new_review_json = json.dumps({"checksum": chk_new, "planId": plan_c, "revision": 2}, sort_keys=True)
    payload_a = json.dumps({"plan_id": plan_a, "signal_date": "2026-12-24"}, sort_keys=True)
    payload_c = json.dumps({"plan_id": plan_c, "signal_date": "2026-12-24"}, sort_keys=True)

    with psycopg.RawCursor(pg_conn) as cur:
        cur.execute(
            "INSERT INTO paper.paper_accounts (id, name, cash, initial_cash, created_at, updated_at) "
            "VALUES ($1, $2, $3, $4, $5, $6)",
            (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
        )
        cur.execute(
            "INSERT INTO paper.l4_portfolio_plans_v1 "
            "(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            (plan_a, 1, "2026-12-24", "l4-v3", 1, snap_1, payload_a, "2026-12-24 00:05:00"),
        )
        cur.execute(
            "INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES ($1, $2)",
            (1, plan_a),
        )
        cur.execute(
            "INSERT INTO paper.paper_daily_plan_reviews_v1 "
            "(account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            (1, "2026-12-24", chk_old, plan_a, None, 1, old_review_json, "2026-12-24 00:10:00"),
        )
        cur.execute(
            "INSERT INTO paper.paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) "
            "VALUES ($1, $2, $3, $4)",
            (1, "2026-12-24", chk_old, plan_a),
        )
        cur.execute(
            "INSERT INTO paper.l4_replan_outbox_v1 "
            "(request_id, source_plan_id, request_json, status, result_plan_id, attempts, created_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            ("obx-1", plan_a, '{"reason":"risk_cap"}', "pending", None, 0, "2026-12-24 00:15:00"),
        )
    pg_conn.commit()
    return {
        "plan_a": plan_a,
        "plan_c": plan_c,
        "snap_1": snap_1,
        "chk_old": chk_old,
        "chk_new": chk_new,
        "payload_a": payload_a,
        "payload_c": payload_c,
        "old_review_json": old_review_json,
        "new_review_json": new_review_json,
    }


def _execute_6stmt_swap(cur: Any, fx: dict[str, str], *, stop_after: int = 6) -> list[int]:
    """Execute the 6 production PG statements of `defaultCommitDualHeadSwap` in order."""
    counts: list[int] = []
    # 1. Insert new plan (activated=0)
    cur.execute(
        CATALOG["paper:write:92cbc29ae74620d3"].pg_sql,
        (fx["plan_c"], 1, "2026-12-24", "l4-v3", fx["snap_1"], fx["payload_c"]),
    )
    counts.append(cur.rowcount)
    if stop_after == 1:
        return counts
    # 2. CAS swap l4_portfolio_head_v1
    cur.execute(
        CATALOG["paper:write:8b4df942fcd801d9"].pg_sql,
        (
            fx["plan_c"], fx["plan_a"], fx["plan_c"], fx["payload_c"], fx["snap_1"],
            "2026-12-24", fx["chk_old"], fx["plan_a"],
            0, 500000.0, "[]", "[]", 0.0, 0.0,
        ),
    )
    counts.append(cur.rowcount)
    if stop_after == 2:
        return counts
    # 3. Deactivate old plan
    cur.execute(CATALOG["paper:write:a089dcef17638656"].pg_sql, (fx["plan_a"], fx["plan_c"]))
    counts.append(cur.rowcount)
    if stop_after == 3:
        return counts
    # 4. Activate new plan
    cur.execute(CATALOG["paper:write:40a9a78adf8ebc1c"].pg_sql, (fx["plan_c"], fx["plan_c"]))
    counts.append(cur.rowcount)
    if stop_after == 4:
        return counts
    # 5. Insert new daily plan review
    cur.execute(
        CATALOG["paper:write:74c5569aa500743a"].pg_sql,
        (
            1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["chk_old"], 2, fx["new_review_json"],
            fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"], 1,
        ),
    )
    counts.append(cur.rowcount)
    if stop_after == 5:
        return counts
    # 6. CAS swap paper_daily_plan_heads_v1
    cur.execute(
        CATALOG["paper:write:36df8140d362db37"].pg_sql,
        (
            fx["chk_new"], fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"],
            fx["plan_c"], 1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["new_review_json"], 1,
        ),
    )
    counts.append(cur.rowcount)
    return counts


def _execute_buy_intent(cur: Any, fx: dict[str, str], symbol: str, intent_key: str) -> int:
    cur.execute(
        _BUY_INTENT_GUARDED_INSERT_PG_SQL,
        (
            intent_key, 1, "2026-12-24", symbol,
            1, fx["plan_a"],
            1, symbol, 0,
            1, "2026-12-24", fx["chk_old"], fx["plan_a"],
            1, "2026-12-24", symbol,
        ),
    )
    return int(cur.rowcount)


def _read_dual_head_and_intents(pg_conn: Any) -> tuple[str | None, tuple[str, str] | None, int]:
    import psycopg  # type: ignore[import-not-found]

    with psycopg.RawCursor(pg_conn) as cur:
        cur.execute("SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = 1")
        l4_row = cur.fetchone()
        cur.execute("SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = '2026-12-24'")
        daily_row = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM paper.paper_order_intents WHERE account_id = 1 AND status = 'running'")
        running = int(cur.fetchone()[0])
    pg_conn.commit()
    return (l4_row[0] if l4_row else None, (daily_row[0], daily_row[1]) if daily_row else None, running)


@pytest.mark.live_pg
class TestP4PaperBatch1ParityLive(unittest.TestCase):
    def test_all_91_batch1_statements_sqlite_vs_pg16_parity(self) -> None:
        executed: set[str] = set()
        pg_conn = _connect_pg()
        scon_paper = None
        scon_core = None
        scon_ops = None
        try:
            scon_paper = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            scon_core = bootstrap_domain_schemas_for_parity("core", pg_conn, repo_root=REPO_ROOT)
            scon_ops = bootstrap_domain_schemas_for_parity("ops", pg_conn, repo_root=REPO_ROOT)

            paper_runner = DualDbParityRunner(scon_paper, pg_conn)
            core_runner = DualDbParityRunner(scon_core, pg_conn)
            ops_runner = DualDbParityRunner(scon_ops, pg_conn)

            plan_a = "a" * 64
            plan_b = "b" * 64
            plan_c = "c" * 64
            snap_1 = "1" * 64
            chk_old = "d" * 64
            chk_new = "e" * 64
            sha_ok = "f" * 64

            payload_a = json.dumps(
                {
                    "plan_id": plan_a,
                    "signal_date": "2026-12-23",
                    "policy_identity": "l4-v3",
                    "r33_projection": True,
                    "targets": {
                        "2330": {"weight": 0.25, "expected_return_gross": 0.031},
                        "2317": {"weight": 0.15, "expected_return_gross": -0.012},
                    },
                },
                sort_keys=True,
            )
            payload_b = json.dumps(
                {
                    "plan_id": plan_b,
                    "signal_date": "2026-12-24",
                    "policy_identity": "l4-v3",
                    "targets": {"2330": {"weight": 0.30, "expected_return_gross": 0.028}},
                },
                sort_keys=True,
            )
            payload_c = json.dumps(
                {
                    "plan_id": plan_c,
                    "signal_date": "2026-12-24",
                    "policy_identity": "l4-v3",
                    "targets": {"2330": {"weight": 0.35, "expected_return_gross": 0.04}},
                },
                sort_keys=True,
            )

            # Seed accounts, positions, orders, settlements, snapshots, P9, corp, OR, manifests, plans, events, core
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (2, "fresh_acct", 1000000.0, 1000000.0, "2026-12-24 00:00:00", "2026-12-24 00:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2330", "TSMC", 1000, 900.0, "2026-12-24 05:00:00", 900.0, "2026-12-20", 828.0, 860.0, 990.0, 0, '{"mode":"r33_decay"}'),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2317", "HonHai", 2000, 180.0, "2026-12-24 05:00:00", 180.0, "2026-12-21", 165.6, 170.0, 198.0, 0, None),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_positions (id, account_id, symbol, name, shares, avg_cost, updated_at) VALUES (?,?,?,?,?,?,?)",
                (3, 1, "2454", "MTK", 0, 1200.0, "2026-12-24 05:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (10, 1, "2330", "TSMC", "buy", 1000, 900.0, 1282.5, 0.0, 901282.5, "auto_ml", "BUY", 0.82, '{"l4_plan_id":"' + plan_a + '"}', "2026-12-24 01:15:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (11, 1, "2330", "TSMC", "buy", 500, 920.0, 655.5, 0.0, 460655.5, "auto_ml", "BUY", 0.80, None, "2026-12-24 02:45:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (12, 1, "2317", "HonHai", "sell", 1000, 185.0, 263.6, 555.0, 184181.4, "auto_ml", "SELL", 0.70, None, "2026-12-23 17:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (1, 1, 10, "2330", "buy", 10000.0, "2026-12-24", "2026-12-26", 0, "2026-12-24 01:15:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_settlements (id, account_id, order_id, symbol, side, amount, trade_date, settlement_date, settled, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (2, 1, 12, "2317", "sell", 5000.0, "2026-12-24", "2026-12-26", 0, "2026-12-24 02:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2026-12-22", 400000.0, 620000.0, 1020000.0, 20000.0, 0.02, "2026-12-22 06:00:00", 190.0, -0.01),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2026-12-23", 450000.0, 560000.0, 1010000.0, 10000.0, 0.01, "2026-12-23 06:00:00", 189.0, -0.02),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, created_at, benchmark_value, max_drawdown_to_date) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (3, 1, "2026-12-24", 500000.0, 540000.0, 1040000.0, 40000.0, 0.04, "2026-12-24 06:00:00", 192.0, -0.02),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_intraday_nav_risk_v1 (account_id, trade_date, peak_nav, last_nav, halted, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "2026-12-24", 1050000.0, 1030000.0, 0, "2026-12-24 03:30:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_corporate_sessions_v1 (account_id, session_date, source_checksum, processed_at) VALUES (?,?,?,?)",
                (1, "2026-12-23", sha_ok, "2026-12-23T00:10:00.000Z"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_corporate_entitlements_v1 (account_id, action_id, symbol, kind, ex_date, eligible_shares, cash_due, shares_due, whole_shares_due, share_cost_basis, terms_json, source_checksum, recognized_at, settled) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, "act-001", "2330", "stock", "2026-12-20", 1000, 0.0, 50.0, 50, 0.0, "{}", sha_ok, "2026-12-20T00:05:00Z", 0),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_or_range_v1 (account_id, trade_date, symbol, or_high, or_low, source, latched_ms, revisions_json, subscribed_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", "2330", 915.0, 898.0, "streaming", 1766538900000, "[]", "2026-12-24T09:00:01+08:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO allocation_context_manifests_v1 (snapshot_id, signal_date, source_run_id, snapshot_kind, manifest_checksum, cold_locator, payload_bytes, part_count, prospective, frozen_at, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (snap_1, "2026-12-24", "run-20261224", "allocation_context", sha_ok, "gs://bucket/snap1", 1024, 1, 1, "2026-12-24T00:00:00Z", "2026-12-24 00:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, producer_run_id, model_name, entry_price, stop_loss, target1, target2, forecast_data, execution_checksum, generated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("2026-12-24", 101, "run-20261224", "ensemble", 900.0, 828.0, 990.0, 1050.0, '{"p":0.8}', sha_ok, "2026-12-24 00:01:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO premarket_serving_predictions_v1 (prediction_date, stock_id, producer_run_id, model_name, entry_price, stop_loss, target1, target2, forecast_data, execution_checksum, generated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("2026-12-24", 102, "run-20261224", "ensemble", 180.0, None, 200.0, None, '{"p":0.6}', sha_ok, "2026-12-24 00:01:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_a, 1, "2026-12-23", "l4-v3", 1, snap_1, payload_a, "2026-12-23 00:10:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (plan_b, 1, "2026-12-24", "l4-v3", 1, snap_1, payload_b, "2026-12-24 00:10:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO l4_portfolio_head_v1 (account_id, plan_id) VALUES (?,?)",
                (1, plan_a),
            )
            old_review_json = json.dumps({"checksum": chk_old, "planId": plan_a, "revision": 1}, sort_keys=True)
            new_review_json = json.dumps({"checksum": chk_new, "planId": plan_c, "revision": 2}, sort_keys=True)
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_daily_plan_reviews_v1 (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a, None, 1, old_review_json, "2026-12-24 00:15:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_daily_plan_heads_v1 (account_id, trade_date, checksum, plan_id) VALUES (?,?,?,?)",
                (1, "2026-12-24", chk_old, plan_a),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, result_plan_id, attempts, created_at) VALUES (?,?,?,?,?,?,?)",
                ("obx-1", plan_a, json.dumps({"reason": "risk_cap", "veto_symbols": ["2317"]}), "pending", None, 0, "2026-12-24 00:20:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO l4_replan_outbox_v1 (request_id, source_plan_id, request_json, status, result_plan_id, attempts, created_at) VALUES (?,?,?,?,?,?,?)",
                ("obx-2", plan_a, json.dumps({"reason": "debate_veto", "veto_symbols": ["2330"]}), "pending", None, 0, "2026-12-24 00:21:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_order_intents (intent_key, account_id, trade_date, symbol, side, source, status, order_id, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("ik-1", 1, "2026-12-24", "2330", "buy", "auto_ml", "completed", 10, None, "2026-12-24 01:15:00", "2026-12-24 01:15:01"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_exit_intents (intent_key, account_id, trade_date, symbol, requested_shares, remaining_shares, stop_price, stop_version, trigger_price, received_at, trigger_source, state, attempt_count, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("eik-1", 1, "2026-12-24", "2317", 1000, 0, 175.0, "v1", 174.0, "2026-12-24 02:00:00", "intraday", "FILLED", 1, "2026-12-24 02:00:00", "2026-12-24 02:00:05"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (100, "2026-12-24", "2026-12-23", "halted", "skipped", 0, "[P3] P3 risk check unavailable: timeout", "2026-12-24 00:30:00", "2026-12-24 00:30:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO pending_buy_runs (id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (101, "2026-12-24", "2026-12-23", "ready", "done", 2, None, "2026-12-24 00:40:00", "2026-12-24 00:40:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (1, 1, "2026-12-23", None, None, "corporate_opening_basis", "recorded", sha_ok, '{"positions":[]}', "paper_corporate_actions_v1", "2026-12-23T00:10:00.000Z"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (2, 1, "2026-12-24", "2330", "buy", "intraday_technical_decision", "defer", "waiting", '{"bar_source":"streaming_v1","bar_error":null,"signal":{"assessedAtMs":1766539200000,"quoteObservedAtMs":1766539199000,"conditions":{"bars":true,"plan":true,"opening_limit":false}}}', "or15-5m-orl8-20-v1", "2026-12-24 01:20:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (3, 1, "2026-12-24", "2317", "buy", "intraday_technical_decision", "defer", "bad_json", "not-valid-json{", "or15_vwap_entry_v1", "2026-12-24 01:25:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (4, 1, "2026-12-24", "2330", "buy", "intraday_technical_decision", "defer", "incomplete", '{"bar_source":"research_rest","bar_error":"gap","signal":{"assessedAtMs":1766539500000,"quoteObservedAtMs":1766539498000,"conditions":{"bars":false}}}', "or15-5m-orl8-20-v1", "2026-12-24 01:30:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (10, 1, "2026-12-24", "2330", "buy", "pending_buy", "checked_waiting", "price_above_limit", '{"detail":"budget=100"}', "intraday_check", "2026-12-24 01:10:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (11, 1, "2026-12-24", "2330", "buy", "pending_buy", "execution_blocked", "price_above_limit", '{"detail":"blocked"}', "intraday_check", "2026-12-24 01:10:01"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (20, 1, "2026-12-24", "2317", "buy", "pending_buy", "checked_waiting", "swing_waiting_next_bar", '{}', "intraday_check", "2026-12-24 02:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (21, 1, "2026-12-24", "2317", "buy", "pending_buy", "allocator_skip", "cash_below_lot", '{"detail":"budget=0"}', "intraday_check", "2026-12-24 02:05:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (22, 1, "2026-12-24", None, "buy", "pending_buy", "quote_unavailable", None, '{}', "intraday_check", "2026-12-24 00:30:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (23, 1, "2026-12-24", "2330", "buy", "pending_buy", "cancelled", "eod_cancel", '{}', "intraday_check", "2026-12-24 06:00:00"),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_mult) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24T01:05:00Z", "2026-12-24", "swing_decay_v1", "2330", "bull", "hold", "exit_skip_reason:positive_ehat", '{"signal_date":"2026-12-23"}'),
            )
            _seed_both(
                paper_runner, "paper",
                "INSERT INTO exit_shadow_log (id, ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_mult) VALUES (?,?,?,?,?,?,?,?,?)",
                (2, "2026-12-24T01:10:00Z", "2026-12-24", "swing_decay_v1", "2317", "bull", "pending_exit", "swing_ehat_decay", '{"signal_date":"2026-12-23"}'),
            )
            _seed_both(
                core_runner, "core",
                "INSERT INTO stocks (id, symbol, name, market, in_current_watchlist, added_at, updated_at, source, pinned) VALUES (?,?,?,?,?,?,?,?,?)",
                (1, "2330", "TSMC", "TWSE", 1, "2026-01-01 00:00:00", "2026-12-24 00:00:00", "seed", 0),
            )
            _seed_both(
                core_runner, "core",
                "INSERT INTO stocks (id, symbol, name, market, in_current_watchlist, added_at, updated_at, source, pinned) VALUES (?,?,?,?,?,?,?,?,?)",
                (2, "2317", "HonHai", "TWSE", 1, "2026-01-01 00:00:00", "2026-12-24 00:00:00", "seed", 0),
            )
            _seed_both(
                core_runner, "core",
                "INSERT INTO daily_recommendations (id, date, stock_id, symbol, name, rank, score, reason, has_buy_signal, eligible_for_pending_buy, alpha_allocation, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (1, "2026-12-24", 1, "2330", "TSMC", 1, 0.92, "top", 1, 1, '{"expected_return_owner":"l4_distribution","plan_id":"' + plan_a + '"}', "2026-12-24 00:05:00"),
            )
            _seed_both(
                core_runner, "core",
                "INSERT INTO market_risk (id, date, twii_close, calculated_at) VALUES (?,?,?,?)",
                (1, "2026-12-23", 23100.5, "2026-12-23 06:00:00"),
            )
            _seed_both(
                core_runner, "core",
                "INSERT INTO market_risk (id, date, twii_close, calculated_at) VALUES (?,?,?,?)",
                (2, "2026-12-24", 23250.0, "2026-12-24 06:00:00"),
            )

            # 1. corporate_opening_history.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:0e906f98262ed46e", params=(1, "2026-12-24", 0))

            # 2. l4_replan.py (6) — SPEC #7 full-row table verification on EVERY write!
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:093892a6d68fdebc",
                params=("req-1", plan_a, '{"reason":"risk_cap"}'),
                verify_full_row_table="l4_replan_requests_v1",
                verify_full_row_order_by="request_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:093892a6d68fdebc",
                case_suffix=":dup_noop",
                params=("req-1", plan_a, '{"reason":"risk_cap"}'),
                verify_full_row_table="l4_replan_requests_v1",
                verify_full_row_order_by="request_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:caf198d64c8e19ee", params=("req-1",), clock_columns=("created_at",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d62d9a8951d17776", params=("req-1",), clock_columns=("created_at",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:fc3019541e91f096", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:bc94593f91638a7c")
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:85ce125db29d9e8a",
                params=(plan_b, "req-1"),
                verify_full_row_table="l4_replan_requests_v1",
                verify_full_row_order_by="request_id",
                clock_columns=("created_at",),
            )

            # 3. premarket_publication.py (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:d58d5e1871595fb9", params=(snap_1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:71d1c3b7c6299976", params=("2026-12-24", "run-20261224"))

            # 4. same_plan_paper_comparison.py (2 static + 3 dynamic allowlist tables = 5)
            _run_catalog_case(self, paper_runner, executed, "paper:read:b852d1d2347f2ab0", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:078fe3bc756728b0", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:a600e804ec9dd6f8:l4_portfolio_plans_v1", params=(1,), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:a600e804ec9dd6f8:paper_daily_plan_heads_v1", params=(1,), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:a600e804ec9dd6f8:paper_daily_plan_reviews_v1", params=(1,), ordered=False)

            # 5. optuna_sltp.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:8be2e606824532f3")

            # 6. activate_l4_policy.py (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:4ab8a831a3058112")
            _run_catalog_case(self, paper_runner, executed, "paper:read:b7d234faae6c817a", params=(plan_a,))

            # 7. opb_cutover_warm_start.py (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:e816dcbe13f351d0", params=("2026-12-24", "2026-12-01", 10))

            # 8. cronOrchestrator.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:1b1b87f29a827a27", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:e261e444220974e4", params=("2026-12-24",))

            # 9. p5Recovery.ts (4) — full-row write verification
            _run_catalog_case(self, paper_runner, executed, "paper:read:4a7a04024f2c4302", params=(1, 1, 1, 1))
            _run_catalog_case(self, paper_runner, executed, "paper:read:8d38372b24f7bdaa", params=("p5-req-1",), allow_empty=True)
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:9edfb6e4be23e919",
                params=("p5-req-1", 1, 12, 12, 0, "INC-1", "v1", "val-1", sha_ok, "wei", 1, 12, 1, 0),
                verify_full_row_table="paper_p5_rearms_v1",
                verify_full_row_order_by="id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:9edfb6e4be23e919",
                case_suffix=":stale_cas_noop",
                params=("p5-req-2", 1, 12, 12, 0, "INC-2", "v1", "val-2", sha_ok, "wei", 1, 12, 1, 0),
                verify_full_row_table="paper_p5_rearms_v1",
                verify_full_row_order_by="id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:b3dd04d2c3c3ba4c", params=("p5-req-1",), clock_columns=("created_at",))

            # 10. paperBarHealth.ts (2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:3e8ed2134bbafd10", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ba247d7c8877e6c1", params=(1, "2026-12-24"), ordered=False)

            # 11. paperMorningRecovery.ts (2)
            # (`paperGateCalibration.ts` retired by Card #948; `paperCorporateSource.ts` deferred to native-identity batch after Card #208)
            _run_catalog_case(self, paper_runner, executed, "paper:read:6bb8a494e35ed9ae", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:2d49791a46904052", params=("2026-12-24",))

            # 14. paperRescoreTasks.ts (1)
            _run_catalog_case(self, paper_runner, executed, "paper:read:581b7a1b14d0ac7e", params=(1,), ordered=False)

            # 15. pendingBuyDisplayContext.ts (1) — F5 strict int (`SUM(shares)::bigint`) & float check!
            _run_catalog_case(
                self, paper_runner, executed, "paper:read:df3094051cd78d28",
                params=("2026-12-23 16:00:00", "2026-12-24 16:00:00", "2330", "2317"),
                ordered=False,
                aggregate_float_columns=("average_price",),
            )

            # 15. pendingBuyExecutionPreview.ts (1)
            _run_catalog_case(
                self, paper_runner, executed, "paper:read:9cca251c7e7bcbe2",
                params=(1, "2026-12-24", "2330", "2317", 1, "2026-12-24", "2330", "2317"),
            )

            # 17. positionEhat.ts (3)
            _run_catalog_case(
                self, paper_runner, executed, "paper:read:eabd06efbe60a1dc",
                params=(json.dumps(["2330", "2317", "9999"]),),
                ordered=False, json_columns=("target",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:read:9cc18f7ed882322a",
                params=(json.dumps([[plan_a, "2330"], [plan_b, "2330"], [plan_b, "9999"]]),),
                ordered=False, json_columns=("target",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:read:6112cee19acb702d",
                params=("2330", "2317", "2026-12-20", "swing_decay_v1"),
            )

            # 18. paired_nav_native_holdings.py (4)
            _run_catalog_case(self, paper_runner, executed, "paper:read:0a753e12de10edd8", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:975783dbaa0485da", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:8977086d223b71fa", params=(1,))
            _run_catalog_case(self, core_runner, executed, "core:read:6bfa1a852de38072", params=("2330", "2317"), ordered=False)

            # 19. accountRiskState.ts (7)
            _run_catalog_case(self, paper_runner, executed, "paper:read:205117955b5e3c85", params=(1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:38812e229c77b066", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1f3d0401e74d3012", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ec2f226d00b61577", params=("2026-12-24", 1))
            _run_catalog_case(self, paper_runner, executed, "paper:read:ec2f226d00b61577", case_suffix=":fresh_acct", params=("2026-12-24", 2))
            _run_catalog_case(self, paper_runner, executed, "paper:read:380de0b3a1c9fe84", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:0313187c614cc889", params=(1, "2026-12-23"))
            _run_catalog_case(self, core_runner, executed, "core:read:6b7b396e143dbc09", params=("2330", "2317"), ordered=False)

            # 20. l4DistributionClosure.ts (4)
            _run_catalog_case(self, core_runner, executed, "core:read:1ccc84d85aba382c", params=("2026-12-24",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:d268731d56515d9f", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:9b94566a64a45b4f", params=(snap_1,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:e126a596e3354e53", params=("2026-12-23",), ordered=False)

            # 21. premarketPublicationReceipt.ts (4 — all in inventory v2)
            _run_catalog_case(self, paper_runner, executed, "paper:read:30f1255e7b8547b3", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:25db16c804771713", params=(snap_1,))
            _run_catalog_case(self, core_runner, executed, "core:read:bb94d20f584a2c15", params=("2026-12-24",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:0b19d69306c6bda3", params=("2026-12-24", "run-20261224", "ensemble"))

            # 22. paperNav.ts (5)
            _run_catalog_case(self, paper_runner, executed, "paper:read:8f85aa30e6d820bc", params=(1, "2026-12-22"), ordered=False)
            _run_catalog_case(self, core_runner, executed, "core:read:f76a9dc742c7f499", params=("2026-12-22",), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:92411b62431cbc1d", params=(1,), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:225b90a8fed7a422", params=(1, "2026-12-23 16:00:00", "2026-12-24 16:00:00"), ordered=False)
            _run_catalog_case(self, paper_runner, executed, "paper:read:34711f236e7ad9ca", params=("2026-12-24", 1), ordered=False)

            # 23. premarketInfraHaltRebuild.ts (33) — SPEC #7 full-row verification on ALL 19 writes!
            _run_catalog_case(self, paper_runner, executed, "paper:read:4ac15ca1ff53972c")
            _run_catalog_case(self, paper_runner, executed, "paper:read:0c4fa718dbef7519")
            _run_catalog_case(self, paper_runner, executed, "paper:read:728aeb04af550002", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1cf356ae30318131", params=("2026-12-24",))
            _run_catalog_case(self, paper_runner, executed, "paper:read:1c686cc8006e1c8a")
            _run_catalog_case(self, paper_runner, executed, "paper:read:7bdd02c2f5d7b468", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d1a1a862cab8f61f")
            _run_catalog_case(self, paper_runner, executed, "paper:read:5faacd39f463966a", params=("2026-12-24",))

            _run_catalog_case(
                self, paper_runner, executed, "paper:write:92cbc29ae74620d3",
                params=(plan_c, 1, "2026-12-24", "l4-v3", snap_1, payload_c),
                verify_full_row_table="l4_portfolio_plans_v1",
                verify_full_row_order_by="plan_id",
                clock_columns=("created_at",),
            )
            anchor_positions = json.dumps([{"symbol": "2330", "shares": 1000}, {"symbol": "2317", "shares": 2000}])
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:8b4df942fcd801d9",
                params=(
                    plan_c, plan_a, plan_c, payload_c, snap_1,
                    "2026-12-24", chk_old, plan_a,
                    12, 500000.0, anchor_positions, anchor_positions, 10000.0, 5000.0,
                ),
                verify_full_row_table="l4_portfolio_head_v1",
                verify_full_row_order_by="account_id",
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:a089dcef17638656",
                params=(plan_a, plan_c),
                verify_full_row_table="l4_portfolio_plans_v1",
                verify_full_row_order_by="plan_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:40a9a78adf8ebc1c",
                params=(plan_c, plan_c),
                verify_full_row_table="l4_portfolio_plans_v1",
                verify_full_row_order_by="plan_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:74c5569aa500743a",
                params=(1, "2026-12-24", chk_new, plan_c, chk_old, 2, new_review_json, plan_c, 1, "2026-12-24", chk_old, plan_a, 1),
                verify_full_row_table="paper_daily_plan_reviews_v1",
                verify_full_row_order_by="revision",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:36df8140d362db37",
                params=(chk_new, plan_c, 1, "2026-12-24", chk_old, plan_a, plan_c, 1, "2026-12-24", chk_new, plan_c, new_review_json, 1),
                verify_full_row_table="paper_daily_plan_heads_v1",
                verify_full_row_order_by="account_id, trade_date",
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:1207c7aa7195ca5f",
                params=(plan_c, "obx-1", "2026-12-24", chk_new, plan_c),
                verify_full_row_table="l4_replan_outbox_v1",
                verify_full_row_order_by="request_id",
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:11e862578eec635b")
            _run_catalog_case(self, paper_runner, executed, "paper:read:976b80ab9543ba8a", params=(plan_a,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:3c18395dd1fc5aed", params=(plan_c,))
            _run_catalog_case(self, paper_runner, executed, "paper:read:44fbf1c554a8ae49", params=(1, "2026-12-24"))
            _run_catalog_case(self, paper_runner, executed, "paper:read:d72c5e8ec5cf4253", params=(1, "2026-12-24", chk_new))

            _run_catalog_case(
                self, paper_runner, executed, "paper:write:ff1672189d224311",
                params=(chk_old, plan_a, "2026-12-24", chk_new, plan_c, plan_c),
                verify_full_row_table="paper_daily_plan_heads_v1",
                verify_full_row_order_by="account_id, trade_date",
            )
            restored_args = ("2026-12-24", chk_old, plan_a)
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:7061f47bb6711b43",
                params=(plan_a, plan_c, *restored_args),
                verify_full_row_table="l4_portfolio_head_v1",
                verify_full_row_order_by="account_id",
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:e9a0e5db7504b5b5",
                params=(plan_a, *restored_args),
                verify_full_row_table="l4_portfolio_plans_v1",
                verify_full_row_order_by="plan_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:54313efed5b3c38f",
                params=(plan_c, *restored_args),
                verify_full_row_table="l4_portfolio_plans_v1",
                verify_full_row_order_by="plan_id",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:84bb4f3e09ba2378",
                params=("2026-12-24", chk_new, plan_c, *restored_args),
                verify_full_row_table="paper_daily_plan_reviews_v1",
                verify_full_row_order_by="revision",
                clock_columns=("created_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:4809a34f0543e1b4",
                params=("obx-1", plan_c, *restored_args),
                verify_full_row_table="l4_replan_outbox_v1",
                verify_full_row_order_by="request_id",
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:1b7ed79bf7309f51",
                params=("2026-12-24", 100, *restored_args),
                verify_full_row_table="pending_buy_runs",
                verify_full_row_order_by="id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:b8ab38fda4abf3ba",
                params=(100, *restored_args),
                verify_full_row_table="pending_buy_runs",
                verify_full_row_order_by="id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(self, paper_runner, executed, "paper:read:6f95edfc5385315f")
            _run_catalog_case(self, paper_runner, executed, "paper:read:cd7151031e20a8ac", params=("2026-12-24",))
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:622f916319b78a40",
                params=("2026-12-24", 100),
                verify_full_row_table="pending_buy_runs",
                verify_full_row_order_by="id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(
                self, paper_runner, executed, "paper:write:d9433095d3e6b416",
                params=(100,),
                verify_full_row_table="pending_buy_runs",
                verify_full_row_order_by="id",
                clock_columns=("updated_at",),
            )
            _run_catalog_case(
                self, ops_runner, executed, "ops:write:424c32fb7517338d",
                params=("info", "premarket_infra_halt_rebuild", "rebuilt ok", '{"status":"rebuilt"}'),
                verify_full_row_table="system_logs",
                verify_full_row_order_by="id",
                clock_columns=("created_at",),
            )

            self.assertEqual(executed, set(CATALOG.keys()))
            self.assertEqual(len(executed), 91)

            # SPEC #7: Write or verify live-tested SHA-256 lockfile
            pairs = {k: (spec.d1_sql, spec.pg_sql) for k, spec in CATALOG.items()}
            if os.environ.get("CLOUDSQL_WRITE_PARITY_LOCK") == "1":
                write_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, pairs)
            else:
                errs = verify_parity_sha_lockfile(PARITY_SHA_LOCK_PATH, pairs)
                self.assertEqual(errs, [], f"Batch 1 SHA lockfile drift: {errs}")
        finally:
            if scon_paper is not None:
                scon_paper.close()
            if scon_core is not None:
                scon_core.close()
            if scon_ops is not None:
                scon_ops.close()
            pg_conn.close()

    def test_f1_f2_two_connection_concurrency_lock_timeout_and_mutation_proof(self) -> None:
        """CR r1 F1/F2 & SPEC「同時寫入的規則」#2–#6:
        Real 2-connection PG16 (READ COMMITTED) concurrency proof covering:
          - Ordering A: Plan rebuild acquires FOR UPDATE first -> buy intent waits & is rejected (0 rows).
          - Ordering B: Buy intent acquires FOR UPDATE first -> plan rebuild waits & is rejected (0 heads swapped).
          - Ordering C: Different symbol ('2317' vs '2330') concurrent race -> serialized, 0 split-head.
          - Lock timeout: 5s constant verified + contending TX fails cleanly with 55P03 LockNotAvailable.
          - Mutation proof: Removing FOR UPDATE reproduces the exact (1,1,1,1,0,0) split-head RED!
        """
        import psycopg  # type: ignore[import-not-found]

        lock_timeout_sql = LOCK_SQLS["rebuild_lock_timeout"]
        lock_for_update_sql = LOCK_SQLS["rebuild_head_for_update"]

        # ---- Ordering A: Plan rebuild first -> Buy intent waits on FOR UPDATE ----
        setup_conn = _connect_pg()
        conn_a = _connect_pg()
        conn_b = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", setup_conn, repo_root=REPO_ROOT)
            scon.close()
            fx = _seed_plan_swap_fixture(setup_conn)

            with psycopg.RawCursor(conn_a) as cur_a:
                cur_a.execute(lock_timeout_sql)
                cur_a.execute(lock_for_update_sql, (1,))
                self.assertEqual(cur_a.fetchone(), (fx["plan_a"],))
                counts_first_4 = _execute_6stmt_swap(cur_a, fx, stop_after=4)
                self.assertEqual(counts_first_4, [1, 1, 1, 1])

                b_started = threading.Event()
                b_done = threading.Event()
                b_res: dict[str, Any] = {}

                def _run_buy_b() -> None:
                    try:
                        with psycopg.RawCursor(conn_b) as cur_b:
                            cur_b.execute(lock_timeout_sql)
                            b_started.set()
                            cur_b.execute(lock_for_update_sql, (1,))
                            b_res["locked_plan"] = cur_b.fetchone()[0]
                            b_res["inserted"] = _execute_buy_intent(cur_b, fx, "2330", "ik-ord-a-2330")
                        conn_b.commit()
                    except Exception as exc:  # pragma: no cover
                        b_res["error"] = exc
                    finally:
                        b_done.set()

                tb = threading.Thread(target=_run_buy_b)
                tb.start()
                self.assertTrue(b_started.wait(timeout=2.0))
                # Confirm conn_b is genuinely blocked on FOR UPDATE while conn_a holds lock
                self.assertFalse(b_done.wait(timeout=0.25), "conn_b MUST block on FOR UPDATE while conn_a holds lock")

                # Finish statements 5 & 6 on conn_a and commit
                cur_a.execute(
                    CATALOG["paper:write:74c5569aa500743a"].pg_sql,
                    (
                        1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["chk_old"], 2, fx["new_review_json"],
                        fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"], 1,
                    ),
                )
                rc5 = cur_a.rowcount
                cur_a.execute(
                    CATALOG["paper:write:36df8140d362db37"].pg_sql,
                    (
                        fx["chk_new"], fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"],
                        fx["plan_c"], 1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["new_review_json"], 1,
                    ),
                )
                rc6 = cur_a.rowcount
                self.assertEqual((rc5, rc6), (1, 1))
                conn_a.commit()

            tb.join(timeout=5.0)
            self.assertTrue(b_done.is_set())
            self.assertNotIn("error", b_res)
            self.assertEqual(b_res["locked_plan"], fx["plan_c"])
            self.assertEqual(b_res["inserted"], 0)
            l4_head, daily_head, running = _read_dual_head_and_intents(setup_conn)
            self.assertEqual(l4_head, fx["plan_c"])
            self.assertEqual(daily_head, (fx["chk_new"], fx["plan_c"]))
            self.assertEqual(running, 0)
        finally:
            conn_a.close()
            conn_b.close()
            setup_conn.close()

        # ---- Ordering B + Ordering C (different symbol '2317'): Buy intent first -> Rebuild waits ----
        setup_conn = _connect_pg()
        conn_a = _connect_pg()
        conn_b = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", setup_conn, repo_root=REPO_ROOT)
            scon.close()
            fx = _seed_plan_swap_fixture(setup_conn)

            with psycopg.RawCursor(conn_b) as cur_b:
                cur_b.execute(lock_timeout_sql)
                cur_b.execute(lock_for_update_sql, (1,))
                self.assertEqual(_execute_buy_intent(cur_b, fx, "2317", "ik-ord-b-2317"), 1)

                a_started = threading.Event()
                a_done = threading.Event()
                a_res: dict[str, Any] = {}

                def _run_rebuild_a() -> None:
                    try:
                        with psycopg.RawCursor(conn_a) as cur_a:
                            cur_a.execute(lock_timeout_sql)
                            a_started.set()
                            cur_a.execute(lock_for_update_sql, (1,))
                            a_res["counts"] = _execute_6stmt_swap(cur_a, fx, stop_after=6)
                        conn_a.commit()
                    except Exception as exc:  # pragma: no cover
                        a_res["error"] = exc
                    finally:
                        a_done.set()

                ta = threading.Thread(target=_run_rebuild_a)
                ta.start()
                self.assertTrue(a_started.wait(timeout=2.0))
                self.assertFalse(a_done.wait(timeout=0.25), "conn_a MUST block on FOR UPDATE while conn_b holds lock")
                conn_b.commit()

            ta.join(timeout=5.0)
            self.assertTrue(a_done.is_set())
            self.assertNotIn("error", a_res)
            # Statement 1 inserts inactive plan_c (1), statements 2..6 all see running intent -> (0,0,0,0,0)!
            self.assertEqual(a_res["counts"], [1, 0, 0, 0, 0, 0])
            l4_head, daily_head, running = _read_dual_head_and_intents(setup_conn)
            self.assertEqual(l4_head, fx["plan_a"])
            self.assertEqual(daily_head, (fx["chk_old"], fx["plan_a"]))
            self.assertEqual(running, 1)
        finally:
            conn_a.close()
            conn_b.close()
            setup_conn.close()

        # ---- Lock timeout contract (SPEC #4: 5s cap + 55P03 LockNotAvailable on contention) ----
        setup_conn = _connect_pg()
        conn_a = _connect_pg()
        conn_b = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", setup_conn, repo_root=REPO_ROOT)
            scon.close()
            _seed_plan_swap_fixture(setup_conn)
            with psycopg.RawCursor(conn_a) as cur_a:
                cur_a.execute(lock_timeout_sql)
                cur_a.execute("SHOW lock_timeout")
                self.assertEqual(cur_a.fetchone()[0], "5s")
                cur_a.execute(lock_for_update_sql, (1,))
                with psycopg.RawCursor(conn_b) as cur_b:
                    cur_b.execute("SET LOCAL lock_timeout = '150ms'")
                    with self.assertRaises(psycopg.errors.LockNotAvailable):
                        cur_b.execute(lock_for_update_sql, (1,))
                conn_b.rollback()
                conn_a.rollback()
        finally:
            conn_a.close()
            conn_b.close()
            setup_conn.close()

        # ---- Mutation proof (SPEC #6): Removing FOR UPDATE turns 2-conn invariant RED (split-head)! ----
        setup_conn = _connect_pg()
        conn_a = _connect_pg()
        conn_b = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", setup_conn, repo_root=REPO_ROOT)
            scon.close()
            fx = _seed_plan_swap_fixture(setup_conn)

            with psycopg.RawCursor(conn_a) as cur_a:
                # NO FOR UPDATE! Run statements 1..4 on conn_a
                counts_1_4 = _execute_6stmt_swap(cur_a, fx, stop_after=4)
                self.assertEqual(counts_1_4, [1, 1, 1, 1])

                # Interleaved conn_b (NO FOR UPDATE) inserts running buy intent against uncommitted old_plan and commits!
                with psycopg.RawCursor(conn_b) as cur_b:
                    rc_b = _execute_buy_intent(cur_b, fx, "2330", "ik-unprotected-race")
                    self.assertEqual(rc_b, 1)
                conn_b.commit()

                # Now conn_a runs statements 5 & 6 — BOTH see committed running intent -> (0, 0) -> SPLIT HEAD!
                cur_a.execute(
                    CATALOG["paper:write:74c5569aa500743a"].pg_sql,
                    (
                        1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["chk_old"], 2, fx["new_review_json"],
                        fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"], 1,
                    ),
                )
                rc5 = cur_a.rowcount
                cur_a.execute(
                    CATALOG["paper:write:36df8140d362db37"].pg_sql,
                    (
                        fx["chk_new"], fx["plan_c"], 1, "2026-12-24", fx["chk_old"], fx["plan_a"],
                        fx["plan_c"], 1, "2026-12-24", fx["chk_new"], fx["plan_c"], fx["new_review_json"], 1,
                    ),
                )
                rc6 = cur_a.rowcount
                conn_a.commit()

            # Exact CR r1 F1 repro: (1, 1, 1, 1, 0, 0) -> split-head invariant VIOLATED!
            self.assertEqual((*counts_1_4, rc5, rc6), (1, 1, 1, 1, 0, 0))
            l4_head, daily_head, running = _read_dual_head_and_intents(setup_conn)
            self.assertEqual(l4_head, fx["plan_c"])
            self.assertEqual(daily_head, (fx["chk_old"], fx["plan_a"]))
            self.assertNotEqual(l4_head, daily_head[1], "Mutation without FOR UPDATE MUST reproduce split-head RED")
            self.assertEqual(running, 1)
        finally:
            conn_a.close()
            conn_b.close()
            setup_conn.close()

    def test_orders_sharing_created_at_keep_sqlite_rowid_order(self) -> None:
        """PG returns same-second orders in arbitrary order unless the SQL ends with `id ASC`."""
        pg_conn = _connect_pg()
        scon = None
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            runner = DualDbParityRunner(scon, pg_conn)
            _seed_both(
                runner, "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
            )
            for oid in (3, 1, 2):  # physical order differs from id order
                _seed_both(
                    runner, "paper",
                    "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, "
                    "total_cost, source, signal, confidence, note, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (oid, 1, "2330", "TSMC", "buy", 100 * oid, 900.0, 10.0, 0.0, 90010.0, "auto_ml", "BUY", 0.8, None,
                     "2026-12-24 01:00:00"),
                )
            _run_catalog_case(self, runner, set(), "paper:read:8be2e606824532f3", case_suffix=":same_second")
        finally:
            if scon is not None:
                scon.close()
            pg_conn.close()

    def test_f2_midflight_6_statement_plan_swap_rollback(self) -> None:
        """CR r1 F2: Inject failure at statement #4 of the 6-statement dual-head swap
        and assert BOTH heads, activated flags, reviews, and outbox roll back 100%."""
        import psycopg  # type: ignore[import-not-found]

        pg_conn = _connect_pg()
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            scon.close()
            fx = _seed_plan_swap_fixture(pg_conn)

            def _snapshot_all() -> dict[str, list[tuple[Any, ...]]]:
                out: dict[str, list[tuple[Any, ...]]] = {}
                with psycopg.RawCursor(pg_conn) as c:
                    for tbl, order in (
                        ("l4_portfolio_head_v1", "account_id"),
                        ("l4_portfolio_plans_v1", "plan_id"),
                        ("paper_daily_plan_heads_v1", "account_id, trade_date"),
                        ("paper_daily_plan_reviews_v1", "revision"),
                        ("l4_replan_outbox_v1", "request_id"),
                    ):
                        c.execute(f"SELECT * FROM paper.{tbl} ORDER BY {order}")
                        out[tbl] = list(c.fetchall())
                pg_conn.commit()
                return out

            before = _snapshot_all()

            try:
                with psycopg.RawCursor(pg_conn) as cur:
                    cur.execute(LOCK_SQLS["rebuild_lock_timeout"])
                    cur.execute(LOCK_SQLS["rebuild_head_for_update"], (1,))
                    counts = _execute_6stmt_swap(cur, fx, stop_after=4)
                    self.assertEqual(counts, [1, 1, 1, 1])
                    raise RuntimeError("injected_midflight_failure_after_stmt_4")
            except RuntimeError as exc:
                self.assertIn("injected_midflight_failure_after_stmt_4", str(exc))
                pg_conn.rollback()

            after = _snapshot_all()
            self.assertEqual(after, before, "Mid-flight rollback MUST restore all 5 plan-swap tables identically")
        finally:
            pg_conn.close()

    def test_f3_exact_minute_and_midnight_boundaries_with_card962_fix(self) -> None:
        """CR r1 F3: Verify 0-diff parity across ALL 1,440 minutes of a full 24-hour trading day
        (including exact TW midnight 16:00:00Z, 09:00:00 open = 01:00:00Z, 12:00:00 = 04:00:00Z,
        13:30:00 close = 05:30:00Z) on `accountRiskState.ts:191` and direct `sv_compat.sqlite_datetime`
        / `sqlite_date` exact-minute conversions (`paperGateCalibration.ts` retired by Card #948).

        NOTE: Applies Card #962 (PR #911) `sv_compat.sqlite_date` / `sqlite_datetime` precision fix
        into this ephemeral test DB only (PR #911 is the single owner of `build_pg_ddl.py` and a
        merge prerequisite for F3).
        """
        import datetime as dt

        pg_conn = _connect_pg()
        scon = None
        try:
            scon = bootstrap_domain_schemas_for_parity("paper", pg_conn, repo_root=REPO_ROOT)
            # Apply Card #962 / PR #911 fixed sv_compat functions inside ephemeral test DB
            fix_sql = _load_card962_sv_compat_fix_sql()
            with pg_conn.cursor() as cur:
                cur.execute(fix_sql)
            pg_conn.commit()

            runner = DualDbParityRunner(scon, pg_conn)
            _seed_both(
                runner, "paper",
                "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                (1, "formal", 500000.0, 1000000.0, "2026-01-01 00:00:00", "2026-12-24 00:00:00"),
            )

            # Seed 1 order and 1 pending_buy event for EVERY SINGLE MINUTE across 24 hours:
            # 2026-12-23 16:00:00 UTC (= 2026-12-24 00:00:00 TW midnight) .. 2026-12-24 15:59:00 UTC (= 23:59:00 TW)
            # Plus 1 order at 2026-12-23 15:59:59 UTC (= 2026-12-23 23:59:59 TW, previous day!)
            start_utc = dt.datetime(2026, 12, 23, 16, 0, 0)
            orders_rows: list[tuple[Any, ...]] = [
                (1, 1, "2330", "TSMC", "buy", 100, 900.0, 10.0, 0.0, 90010.0, "auto_ml", "BUY", 0.8, None, "2026-12-23 15:59:59"),
            ]
            events_rows: list[tuple[Any, ...]] = []
            for minute_idx in range(1440):
                ts = (start_utc + dt.timedelta(minutes=minute_idx)).strftime("%Y-%m-%d %H:%M:%S")
                oid = minute_idx + 2
                orders_rows.append(
                    (oid, 1, "2330", "TSMC", "buy", 100, 900.0, 10.0, 0.0, 90010.0, "auto_ml", "BUY", 0.8, None, ts)
                )
                events_rows.append(
                    (oid, 1, "2026-12-24", "2330", "buy", "pending_buy", "checked_waiting", "tick_check", "{}", "intraday_check", ts)
                )

            scon.executemany(
                "INSERT INTO paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                orders_rows,
            )
            scon.executemany(
                "INSERT INTO paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                events_rows,
            )
            scon.commit()

            with pg_conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO paper.paper_orders (id, account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    orders_rows,
                )
                cur.executemany(
                    "INSERT INTO paper.paper_execution_events (id, account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    events_rows,
                )
            pg_conn.commit()

            dummy_exec: set[str] = set()
            # 1. accountRiskState.ts:191 — TW midnight boundary: ONLY the 15:59:59 UTC order is < '2026-12-24';
            #    the 16:00:00 UTC (= 2026-12-24 00:00:00 TW) order MUST NOT be misclassified as 2026-12-23!
            rep_fresh = _run_catalog_case(
                self, runner, dummy_exec, "paper:read:ec2f226d00b61577",
                case_suffix=":f3_1440min_midnight",
                params=("2026-12-24", 1),
            )
            self.assertEqual(rep_fresh.sqlite_row_count, 1)

            # 2. Direct 1,440-minute precision check on `sv_compat.sqlite_date` & `sv_compat.sqlite_datetime`
            #    across EVERY exact minute boundary (00:00..23:59 TW, incl. 09:00:00, 12:00:00, 13:30:00).
            rep_dt = runner.run_case(
                ParityCase(
                    case_id="f3:1440min_sqlite_datetime_and_date_precision",
                    domain="paper",
                    direction="read",
                    d1_sql=(
                        "SELECT id, date(created_at, '+8 hours') AS tw_date, "
                        "datetime(created_at, '+8 hours') AS tw_dt "
                        "FROM paper_orders ORDER BY id ASC"
                    ),
                    pg_sql=(
                        "SELECT id, sv_compat.sqlite_date(sv_compat.sqlite_datetime(created_at, '+8 hours')) AS tw_date, "
                        "sv_compat.sqlite_datetime(created_at, '+8 hours') AS tw_dt "
                        "FROM paper.paper_orders ORDER BY id ASC"
                    ),
                    redact_values=True,
                )
            )
            self.assertTrue(rep_dt.ok, f"F3 1440-min precision mismatch: {rep_dt.to_dict()}")
            self.assertEqual(rep_dt.sqlite_row_count, 1441)
        finally:
            if scon is not None:
                scon.close()
            pg_conn.close()


if __name__ == "__main__":
    unittest.main()
