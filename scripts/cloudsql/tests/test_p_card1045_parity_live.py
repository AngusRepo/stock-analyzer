#!/usr/bin/env python3
"""Card #1045 (cloudsql-migration): Live PostgreSQL 16 Parity, End-to-End Callback &
Monthly Training Flow Execution (Items 1-2 on PG16), SQL Mutation RED,
and SHA-256 Lockfile Suite.

Covers all 27 ops/market SQL statements across 8 files (41 catalog pairs incl.
all 15 non-empty subsets of `adminControlRoutes.ts:1135`):
  - test_01_all_27_statements_sqlite_vs_pg16_parity:
      Row-by-row, column-by-column strict SQLite vs PG16 parity on identical fake
      fixtures across all 27 statements (incl. multi-arity IN tests & multiple
      json_set subsets).
  - test_02_item1_post_market_chain_callback_flow_on_pg16:
      Real Item 1 post-market callback workflow executed on PG16 vs SQLite:
      stale pipeline_execution callback (409 active_run_id lookup), verify-v2 &
      post_pipeline_chain callback identity verification, transient failure
      attempt_count lookup, and callback-won-race verification.
  - test_03_item2_monthly_callback_digest_and_r33_pool_flow_on_pg16:
      Real Item 2 monthly training workflows executed on PG16 vs SQLite:
      (a) Colab monthly ticket read -> metadata_json producer/authorized_at update ->
          reauthorization counter increment -> last_auth_reminder_at update -> readback;
      (b) Artifact expected digest idempotent POST (first insert changes=1, duplicate
          changes=0 -> read existing -> conflict check) + GET lookup;
      (c) Real `r33_calibration_job.load_l2_pool` executed through PG16 adapter vs SQLite.
  - test_04_mutation_red_proofs:
      Proves SQL mutations fail parity RED against PG16.
  - test_05_sha_lockfile_verify:
      Generates (`SV_UPDATE_SHA_LOCK=1`) or verifies `p_card1045_parity_sha_lock.json`.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import unittest
from datetime import datetime, timedelta, timezone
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

from p_card1045_sql_catalog import (  # noqa: E402
    CARD1045_INVENTORY_KEYS,
    Card1045SqlPair,
    _eval_scheduler_in_d1,
    _eval_scheduler_in_pg,
    load_card1045_sql_pairs,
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
    os.environ.get("SV_PG_TEST_DSN", "postgresql://postgres@127.0.0.1:55557/sv_test_1045"),
)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p_card1045_parity_sha_lock.json"
DOMAINS = ("ops", "market")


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


def _pg_exec_raw(conn: psycopg.Connection[Any], sql: str, params: list[Any] | None = None) -> tuple[list[str], list[tuple[Any, ...]], int]:
    ps = list(params or [])
    with conn.cursor() as cur:
        if ps:
            q, bound = _dollar_to_pyformat(sql, ps)
            cur.execute(q, bound)
        else:
            cur.execute(sql)
        rowcount = cur.rowcount
        if cur.description is None:
            return [], [], rowcount
        cols = [d.name for d in cur.description]
        return cols, list(cur.fetchall()), rowcount


def _sq_exec_raw(conn: sqlite3.Connection, sql: str, params: list[Any] | None = None) -> tuple[list[str], list[tuple[Any, ...]], int]:
    cur = conn.execute(sql, list(params or []))
    rowcount = cur.rowcount
    if cur.description is None:
        return [], [], rowcount
    cols = [d[0] for d in cur.description]
    return cols, list(cur.fetchall()), rowcount


class _TranslatingPgAdapter:
    def __init__(self, pg_conn: psycopg.Connection[Any], pairs: list[Card1045SqlPair]) -> None:
        self._conn = pg_conn
        self._static_map: dict[str, str] = {_norm_sql(p.d1_sql): p.pg_sql for p in pairs}
        self.executed_pg_sql: list[str] = []

    def query(self, d1_sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        pg_sql = self._static_map[_norm_sql(d1_sql)]
        self.executed_pg_sql.append(pg_sql)
        cols, rows, _ = _pg_exec_raw(self._conn, pg_sql, params)
        return [dict(zip(cols, r)) for r in rows]

    def execute(self, d1_sql: str, params: list[Any] | None = None) -> int:
        pg_sql = self._static_map[_norm_sql(d1_sql)]
        self.executed_pg_sql.append(pg_sql)
        _, _, rc = _pg_exec_raw(self._conn, pg_sql, params)
        return rc


class _SqliteAdapter:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        cols, rows, _ = _sq_exec_raw(self._conn, sql, params)
        return [dict(zip(cols, r)) for r in rows]

    def execute(self, sql: str, params: list[Any] | None = None) -> int:
        _, _, rc = _sq_exec_raw(self._conn, sql, params)
        self._conn.commit()
        return rc


def _seed_identical_fixtures(
    sconns: dict[str, sqlite3.Connection],
    pg_conn: psycopg.Connection[Any],
) -> dict[str, str]:
    def insert_both(domain: str, table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> None:
        col_list = ", ".join(cols)
        q_marks = ", ".join("?" for _ in cols)
        p_marks = ", ".join("%s" for _ in cols)
        sconns[domain].executemany(f"INSERT INTO {table} ({col_list}) VALUES ({q_marks})", rows)
        with pg_conn.cursor() as cur:
            cur.executemany(f"INSERT INTO {domain}.{table} ({col_list}) VALUES ({p_marks})", rows)

    # Use UTC dates anchored around current system UTC date so `date('now', '-30 days')` matches deterministically
    utc_today = datetime.now(timezone.utc).date()
    d_today = utc_today.isoformat()
    d_prev1 = (utc_today - timedelta(days=1)).isoformat()
    d_prev5 = (utc_today - timedelta(days=5)).isoformat()
    d_prev40 = (utc_today - timedelta(days=40)).isoformat()
    d_prev55 = (utc_today - timedelta(days=55)).isoformat()
    d_prev80 = (utc_today - timedelta(days=80)).isoformat()

    # ---- OPS: pipeline_stage_runs ----
    insert_both(
        "ops",
        "pipeline_stage_runs",
        ["business_date", "stage", "canonical_run_id", "status", "cursor_key", "attempt_count", "queued_at", "started_at", "completed_at", "updated_at", "last_error"],
        [
            (d_today, "pipeline_execution", "run-today-1", "running", None, 1, f"{d_today} 05:00:00", f"{d_today} 05:01:00", None, f"{d_today} 05:05:00", None),
            (d_today, "post_pipeline_chain", "run-today-1", "waiting", "cur-post-1", 2, f"{d_today} 05:10:00", f"{d_today} 05:11:00", None, f"{d_today} 05:15:00", None),
            (d_today, "verify_v2", "run-today-1", "success", "prod-verify-1", 1, f"{d_today} 05:20:00", f"{d_today} 05:21:00", f"{d_today} 05:25:00", f"{d_today} 05:25:00", None),
            (d_today, "finlab_progress", "run-today-1", "success", "finlab-done", 1, f"{d_today} 04:00:00", f"{d_today} 04:01:00", f"{d_today} 04:10:00", f"{d_today} 04:10:00", None),
            (d_today, "pipeline_batches:input_prep", "run-today-1", "success", "prep-100", 1, f"{d_today} 04:20:00", f"{d_today} 04:21:00", f"{d_today} 04:25:00", f"{d_today} 04:25:00", None),
            (d_today, "pipeline_progress", "run-today-1", "running", "stage-2", 1, f"{d_today} 05:00:00", f"{d_today} 05:01:00", None, f"{d_today} 05:02:00", None),
            (d_prev1, "pipeline_execution", "run-prev1-1", "success", None, 1, f"{d_prev1} 05:00:00", f"{d_prev1} 05:01:00", f"{d_prev1} 05:30:00", f"{d_prev1} 05:30:00", None),
            (d_prev1, "pipeline_batches:prepare_prediction_request", "run-prev1-1", "success", "req-ok", 1, f"{d_prev1} 04:30:00", f"{d_prev1} 04:31:00", f"{d_prev1} 04:35:00", f"{d_prev1} 04:35:00", None),
            # CR r1 #3a: verify_v2 still waiting (all other fields match) — must NOT satisfy status='success'
            (d_prev5, "verify_v2", "run-prev5-wait", "waiting", "prod-verify-wait", 1, f"{d_prev5} 05:20:00", f"{d_prev5} 05:21:00", None, f"{d_prev5} 05:22:00", None),
        ],
    )

    # ---- OPS: scheduler_execution_tickets_v1 ----
    insert_both(
        "ops",
        "scheduler_execution_tickets_v1",
        ["ticket_id", "dedupe_key", "root_ticket_id", "task", "business_date", "run_id", "attempt_id", "ticket_kind", "status", "status_authority", "payload_checksum", "accepted_at", "metadata_json"],
        [
            ("tkt-monthly-1", "dedupe-m1", "tkt-monthly-1", "active8-oof-monthly", d_today, "run-m1", "att-1", "physical_root", "accepted", "scheduler_http", "1" * 64, f"{d_today}T01:00:00Z", '{"cohort":"2026-12"}'),
            ("tkt-monthly-2", "dedupe-m2", "tkt-monthly-2", "active8-oof-monthly", d_today, "run-m2", "att-1", "physical_root", "accepted", "scheduler_http", "2" * 64, f"{d_today}T02:00:00Z", "{}"),
        ],
    )

    # ---- OPS: artifact_expected_digests_v1 ----
    insert_both(
        "ops",
        "artifact_expected_digests_v1",
        ["artifact_path", "generation", "sha256", "artifact_kind", "source_ref", "registered_by", "created_at"],
        [
            ("walk_forward/w1/hmm_detector.joblib", "1001", "a" * 64, "walk_forward_hmm", "run-w1", "modal", f"{d_today} 01:00:00"),
            # CR r1 #3c: second generation for the exact same artifact_path
            ("walk_forward/w1/hmm_detector.joblib", "1002", "8" * 64, "walk_forward_hmm", "run-w1b", "modal", f"{d_today} 01:05:00"),
        ],
    )

    # ---- OPS: pipeline_runs + canonical_run_heads + screener_funnel_runs + screener_funnel_items ----
    insert_both(
        "ops",
        "pipeline_runs",
        ["run_id", "logical_run_key", "domain", "business_date", "stage", "status", "input_fingerprint", "code_version", "config_version"],
        [
            ("scr-run-canon", f"screener:{d_today}:TW:production:market_screener", "ops", d_today, "market_screener", "canonical", "fp-1", "v1", "cfg-1"),
            ("scr-run-old", f"screener:{d_prev1}:TW:production:market_screener", "ops", d_prev1, "market_screener", "superseded", "fp-2", "v1", "cfg-1"),
            # CR r1 #3f: head points to non-canonical pipeline_runs row (must fall back to latest success funnel run)
            ("scr-run-noncanon-40", f"screener:{d_prev40}:TW:production:market_screener", "ops", d_prev40, "market_screener", "superseded", "fp-40", "v1", "cfg-1"),
        ],
    )
    insert_both(
        "ops",
        "canonical_run_heads",
        ["logical_run_key", "run_id", "promoted_at", "updated_at"],
        [
            (f"screener:{d_today}:TW:production:market_screener", "scr-run-canon", f"{d_today} 06:00:00", f"{d_today} 06:00:00"),
            (f"screener:{d_prev40}:TW:production:market_screener", "scr-run-noncanon-40", f"{d_prev40} 06:00:00", f"{d_prev40} 06:00:00"),
        ],
    )
    insert_both(
        "ops",
        "screener_funnel_runs",
        ["run_id", "date", "status", "final_count", "emerging_count", "created_at"],
        [
            ("scr-run-canon", d_today, "success", 25, 4, f"{d_today} 06:00:00"),
            ("scr-run-old", d_prev1, "success", 20, 3, f"{d_prev1} 05:00:00"),
            ("scr-run-prev1-latest", d_prev1, "success", 22, 5, f"{d_prev1} 06:30:00"),
            # CR r1 SA #3: same-day, same-second tie with NO canonical head (lexically larger run_id inserted FIRST)
            ("scr-tie-z-first", d_prev5, "success", 31, 6, f"{d_prev5} 06:00:00"),
            ("scr-tie-a-second", d_prev5, "success", 19, 2, f"{d_prev5} 06:00:00"),
            # CR r1 #3f: non-canonical head row vs fallback success row on d_prev40
            ("scr-run-noncanon-40", d_prev40, "success", 11, 1, f"{d_prev40} 05:00:00"),
            ("scr-run-fallback-40", d_prev40, "success", 18, 3, f"{d_prev40} 06:10:00"),
        ],
    )
    insert_both(
        "ops",
        "screener_funnel_items",
        ["id", "run_id", "date", "symbol", "stage", "decision", "reason_code"],
        [
            (1, "scr-run-old", d_prev1, "2330", "final_selection", "selected", "ok"),
            (2, "scr-run-prev1-latest", d_prev1, "2330", "final_selection", "selected", "ok"),
            (3, "scr-run-prev1-latest", d_prev1, "2317", "final_selection", "emerging", "ok"),
            (4, "scr-run-canon", d_today, "2454", "final_selection", "selected", "ok"),
            (5, "scr-run-canon", d_today, "2330", "candidate_pool", "pass", "ok"),
        ],
    )

    # ---- OPS: run_artifacts ----
    insert_both(
        "ops",
        "run_artifacts",
        ["artifact_id", "retention_class", "status", "domain", "business_date", "producer_run_id", "r2_key", "checksum", "byte_size", "schema_version", "created_at", "checksum_verified_at", "payload_deleted_at"],
        [
            ("art-cold-1", "ten_year_cold_archive", "ready", "ops", d_prev5, "run-drain-1", "evidence/class=ten_year_cold_archive/a1.json", "b" * 64, 4096, "d1-retention-hot-window-drain-v1", f"{d_prev5} 07:00:00", f"{d_prev5} 08:00:00", None),
            ("art-cold-del", "ten_year_cold_archive", "payload_deleted", "ops", d_prev40, "run-drain-2", "evidence/class=ten_year_cold_archive/a2.json", "c" * 64, 2048, "d1-retention-hot-window-drain-v1", f"{d_prev40} 07:00:00", f"{d_prev40} 08:00:00", f"{d_prev5} 09:00:00"),
            # CR r1 #3d: status='ready' but payload_deleted_at IS NOT NULL (differs ONLY in payload_deleted_at)
            ("art-cold-del-ready", "ten_year_cold_archive", "ready", "ops", d_prev5, "run-drain-3", "evidence/class=ten_year_cold_archive/a3.json", "1" * 64, 4096, "d1-retention-hot-window-drain-v1", f"{d_prev5} 07:00:00", f"{d_prev5} 08:00:00", f"{d_prev5} 09:30:00"),
            # CR r1 #3d: status='ready' & payload_deleted_at IS NULL, but checksum_verified_at IS NULL
            ("art-cold-unverified", "ten_year_cold_archive", "ready", "ops", d_prev5, "run-drain-4", "evidence/class=ten_year_cold_archive/a4.json", "2" * 64, 4096, "d1-retention-hot-window-drain-v1", f"{d_prev5} 07:00:00", None, None),
            ("art-s12-1", "raw_market_unreferenced", "ready", "s12_research_minute_bars", d_prev1, "run-s12-1", "evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar1.json", "d" * 64, 8192, "s12-research-minute-bars-v3", f"{d_prev1} 07:00:00", f"{d_prev1} 08:00:00", None),
            # CR r1 #3e: S12 v2 version (MUST match) and v1 version (MUST NOT match)
            ("art-s12-v2", "raw_market_unreferenced", "ready", "s12_research_minute_bars", d_prev1, "run-s12-2", "evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar2_v2.json", "3" * 64, 4096, "s12-research-minute-bars-v2", f"{d_prev1} 07:05:00", f"{d_prev1} 08:05:00", None),
            ("art-s12-v1", "raw_market_unreferenced", "ready", "s12_research_minute_bars", d_prev1, "run-s12-0", "evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar0_v1.json", "4" * 64, 4096, "s12-research-minute-bars-v1", f"{d_prev1} 07:05:00", f"{d_prev1} 08:05:00", None),
        ],
    )

    # ---- OPS: storage_capacity_daily ----
    # Note: observed_at in UTC `YYYY-MM-DD 00:30:00` -> +8h = same TW date; `YYYY-MM-DD 18:00:00` -> +8h = NEXT TW date (excluded!)
    insert_both(
        "ops",
        "storage_capacity_daily",
        ["observed_date", "domain", "binding_name", "used_bytes", "max_bytes", "utilization_pct", "status", "measurement_source", "observed_at"],
        [
            (d_today, "ops", "OPS_DB", 500_000, 10_000_000, 5.0, "healthy", "d1_result_meta_size_after", f"{d_today} 00:30:00"),
            (d_prev5, "market", "MARKET_DB", 2_000_000, 10_000_000, 20.0, "healthy", "d1_result_meta_size_after", f"{d_prev5} 01:00:00"),
            (d_prev55, "core", "CORE_DB", 300_000, 10_000_000, 3.0, "healthy", "d1_result_meta_size_after", f"{d_prev55} 02:00:00"),
            # Mismatched +8h date row (must be filtered out on BOTH SQLite and PG16!)
            (d_prev1, "paper", "PAPER_DB", 100_000, 10_000_000, 1.0, "healthy", "d1_result_meta_size_after", f"{d_prev1} 18:00:00"),
            # Too old (>70d)
            (d_prev80, "ops", "OPS_DB", 400_000, 10_000_000, 4.0, "healthy", "d1_result_meta_size_after", f"{d_prev80} 01:00:00"),
        ],
    )

    # ---- OPS: cost_events (feeds ops.cost_daily view too!) ----
    insert_both(
        "ops",
        "cost_events",
        ["id", "ts", "date", "source", "provider", "model", "tokens_in", "tokens_out", "compute_sec", "est_usd", "meta"],
        [
            (1, f"{d_today}T01:00:00Z", d_today, "debate", "google", "gemini-2.5", 1000, 500, 2.5, 0.01234, None),
            (2, f"{d_today}T02:00:00Z", d_today, "debate", "google", "gemini-2.5", 2000, 800, 3.0, 0.02567, None),
            (3, f"{d_today}T03:00:00Z", d_today, "modal", "modal", None, None, None, 12.5, 0.05000, None),
            (4, f"{d_prev5}T04:00:00Z", d_prev5, "debate", "google", "gemini-2.5", 500, 200, 1.0, 0.00555, None),
            # Outside 30-day window
            (5, f"{d_prev40}T04:00:00Z", d_prev40, "debate", "google", "gemini-2.5", 9999, 9999, 9.0, 1.23456, None),
        ],
    )

    # ---- MARKET: market_trading_sessions ----
    insert_both(
        "market",
        "market_trading_sessions",
        ["session_date", "source", "sample_size"],
        [
            (d_prev80, "finlab", 1000),
            (d_prev55, "finlab", 1000),
            (d_prev5, "finlab", 1000),
            (d_prev1, "finlab", 1000),
            (d_today, "finlab", 1000),
        ],
    )

    for sc in sconns.values():
        sc.commit()
    pg_conn.commit()
    return {"today": d_today, "prev1": d_prev1, "prev5": d_prev5, "prev40": d_prev40, "prev55": d_prev55}


class TestCard1045LivePg16Parity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        assert_safe_local_test_dsn(PG_DSN)
        cls.pairs = load_card1045_sql_pairs(REPO_ROOT)
        cls.by_id = {p.statement_id: p for p in cls.pairs}
        cls.pg_conn = psycopg.connect(PG_DSN, autocommit=False)
        cls.sconns: dict[str, sqlite3.Connection] = {}
        for dom in DOMAINS:
            cls.sconns[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        fix_sql = (CLOUDSQL_DIR / "pg_migrations/sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql").read_text(encoding="utf-8")
        with cls.pg_conn.cursor() as cur:
            cur.execute(fix_sql)
        cls.pg_conn.commit()
        cls.dates = _seed_identical_fixtures(cls.sconns, cls.pg_conn)

    @classmethod
    def tearDownClass(cls) -> None:
        for sc in cls.sconns.values():
            sc.close()
        cls.pg_conn.close()

    def _assert_read_parity(
        self,
        pair: Card1045SqlPair,
        params: list[Any],
        *,
        ordered: bool = True,
        json_columns: tuple[str, ...] = (),
        aggregate_float_columns: tuple[str, ...] = (),
        allow_empty: bool = False,
    ) -> None:
        s_cols, s_rows, _ = _sq_exec_raw(self.sconns[pair.domain], pair.d1_sql, params)
        p_cols, p_rows, _ = _pg_exec_raw(self.pg_conn, pair.pg_sql, params)
        rep = compare_result_sets(
            pair.statement_id,
            s_cols,
            s_rows,
            p_cols,
            p_rows,
            ordered=ordered,
            json_columns=json_columns,
            aggregate_float_columns=aggregate_float_columns,
            allow_empty=allow_empty,
        )
        self.assertTrue(rep.ok, f"Parity diff for {pair.statement_id}: {rep.diffs}\nSQLite={s_rows}\nPG={p_rows}")

    def test_01_all_27_statements_sqlite_vs_pg16_parity(self) -> None:
        d = self.dates
        tested_keys: set[str] = set()

        def check_read(
            sid: str,
            params: list[Any],
            *,
            ordered: bool = True,
            json_columns: tuple[str, ...] = (),
            aggregate_float_columns: tuple[str, ...] = (),
        ) -> None:
            pair = self.by_id[sid]
            self._assert_read_parity(
                pair,
                params,
                ordered=ordered,
                json_columns=json_columns,
                aggregate_float_columns=aggregate_float_columns,
            )
            tested_keys.add(pair.inventory_key)

        # Item 1 (5 ops reads)
        check_read("card1045.admin_control.pipeline_execution_canonical_run", [d["today"]])
        check_read("card1045.admin_control.stage_callback_identity", [d["today"], "verify_v2"])
        check_read("card1045.admin_control.post_pipeline_attempt_count", [d["today"], "run-today-1"])
        check_read("card1045.post_market_chain.verify_callback_won_race", [d["today"], "run-today-1", "prod-verify-1"])
        check_read("card1045.controller_daily_workflows.verify_repair_callback_won_race", [d["today"], "run-today-1", "prod-verify-1"])

        # Item 2 (4 ops reads + 3 ops writes)
        check_read("card1045.admin_control.load_scheduler_ticket_metadata", ["tkt-monthly-1", "run-m1"], json_columns=("metadata_json",))

        # Write 1: adminControlRoutes.ts:1135 — test both subset m1010 and full 4-field subset m1111 (incl. NULL metadata_json)
        for sid, params in (
            ("card1045.admin_control.update_ticket_metadata_m1010", ["colab", f"{d['today']}T01:30:00Z", "tkt-monthly-1", "run-m1"]),
            ("card1045.admin_control.update_ticket_metadata_m1111", ["colab", "colab", f"{d['today']}T02:30:00Z", 2, "tkt-monthly-2", "run-m2"]),
        ):
            wp = self.by_id[sid]
            _sq_exec_raw(self.sconns["ops"], wp.d1_sql, params)
            self.sconns["ops"].commit()
            _pg_exec_raw(self.pg_conn, wp.pg_sql, params)
            self.pg_conn.commit()
            tested_keys.add(wp.inventory_key)

        # Write 2: adminControlRoutes.ts:1235
        wp_rem = self.by_id["card1045.admin_control.update_ticket_auth_reminder"]
        rem_params = [f"{d['today']}T03:00:00Z", "tkt-monthly-1", "run-m1"]
        _sq_exec_raw(self.sconns["ops"], wp_rem.d1_sql, rem_params)
        self.sconns["ops"].commit()
        _pg_exec_raw(self.pg_conn, wp_rem.pg_sql, rem_params)
        self.pg_conn.commit()
        tested_keys.add(wp_rem.inventory_key)

        # Full-table verify scheduler_execution_tickets_v1
        sc_t, sr_t, _ = _sq_exec_raw(self.sconns["ops"], "SELECT ticket_id, run_id, metadata_json FROM scheduler_execution_tickets_v1 ORDER BY ticket_id")
        pc_t, pr_t, _ = _pg_exec_raw(self.pg_conn, "SELECT ticket_id, run_id, metadata_json FROM ops.scheduler_execution_tickets_v1 ORDER BY ticket_id")
        rep_t = compare_result_sets("verify_tickets_after_writes", sc_t, sr_t, pc_t, pr_t, json_columns=("metadata_json",))
        self.assertTrue(rep_t.ok, f"Tickets write parity diff: {rep_t.diffs}\nSQLite={sr_t}\nPG={pr_t}")

        # Write 3 + 2 reads: adminWriteRoutes.ts artifact_expected_digests_v1
        check_read("card1045.admin_write.get_artifact_digest", ["walk_forward/w1/hmm_detector.joblib", "1001"])
        wp_dig = self.by_id["card1045.admin_write.insert_artifact_digest"]
        dig_params = ["walk_forward/w2/hmm_detector.joblib", "2001", "e" * 64, "walk_forward_hmm", "run-w2", "controller"]
        _, _, sq_rc1 = _sq_exec_raw(self.sconns["ops"], wp_dig.d1_sql, dig_params)
        self.sconns["ops"].commit()
        _, _, pg_rc1 = _pg_exec_raw(self.pg_conn, wp_dig.pg_sql, dig_params)
        self.pg_conn.commit()
        self.assertEqual((sq_rc1, pg_rc1), (1, 1))
        # Idempotent duplicate insert -> 0 rows affected on both!
        _, _, sq_rc2 = _sq_exec_raw(self.sconns["ops"], wp_dig.d1_sql, dig_params)
        self.sconns["ops"].commit()
        _, _, pg_rc2 = _pg_exec_raw(self.pg_conn, wp_dig.pg_sql, dig_params)
        self.pg_conn.commit()
        self.assertEqual((sq_rc2, pg_rc2), (0, 0))
        tested_keys.add(wp_dig.inventory_key)
        check_read("card1045.admin_write.read_existing_artifact_digest", ["walk_forward/w2/hmm_detector.joblib", "2001"])
        check_read("card1045.r33_calibration_job.load_l2_pool", [d["prev1"], d["today"]])

        # Item 3 (2 ops reads)
        check_read("card1045.admin_control.retention_artifact_manifest", ["art-cold-1"])
        check_read("card1045.admin_control.s12_research_artifact_manifest", ["evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar1.json"])

        # Item 4 (12 ops reads + 1 market read)
        check_read("card1045.scheduler_status.durable_pipeline_stage_states_in2", [d["prev1"], d["today"]], ordered=False)
        check_read("card1045.scheduler_status.finlab_progress_in2", [d["prev1"], d["today"]], ordered=False)
        check_read("card1045.scheduler_status.batch_progress_in2", [d["prev1"], d["today"]], ordered=False)
        check_read("card1045.scheduler_status.pipeline_progress_in2", [d["prev1"], d["today"]], ordered=False)
        # Also test arity 1 and arity 3 of schedulerStatus IN builders
        ss_rel = "worker/src/lib/schedulerStatus.ts"
        for k, vals in ((1, [d["today"]]), (3, [d["prev5"], d["prev1"], d["today"]])):
            d1_k = _eval_scheduler_in_d1(ss_rel, "stage='pipeline_progress'", k, spaced=False, repo_root=REPO_ROOT)
            pg_k = _eval_scheduler_in_pg(ss_rel, "buildSchedulerPipelineProgressPgSql", k, repo_root=REPO_ROOT)
            sc_k, sr_k, _ = _sq_exec_raw(self.sconns["ops"], d1_k, vals)
            pc_k, pr_k, _ = _pg_exec_raw(self.pg_conn, pg_k, vals)
            rep_k = compare_result_sets(f"sched_prog_in{k}", sc_k, sr_k, pc_k, pr_k, ordered=False)
            self.assertTrue(rep_k.ok, f"sched_prog_in{k} diffs: {rep_k.diffs}")

        check_read("card1045.admin_trigger.post_screener_funnel_run", [f"screener:{d['today']}:TW:production:market_screener", d["today"]])
        # Also test fallback branch (when canonical_run_heads has no entry -> latest success screener_funnel_runs)
        check_read("card1045.admin_trigger.post_screener_funnel_run", [f"screener:{d['prev1']}:TW:production:market_screener", d["prev1"]])
        check_read("card1045.admin_trigger.storage_report_run_artifacts", [])
        check_read("card1045.admin_trigger.storage_report_capacity_70d", [d["today"]])
        check_read("card1045.admin_trigger.storage_report_trading_sessions_70d", [d["today"], d["today"]], ordered=False)
        check_read("card1045.admin_read.storage_capacity_45d", [d["today"]])
        check_read("card1045.admin_read.storage_capacity_45d_readiness", [d["today"]])
        check_read("card1045.admin_read.r2_manifest_summary", [])
        check_read("card1045.admin_read.costs_today", [d["today"]], aggregate_float_columns=("compute_sec_total", "est_usd_total"))
        check_read("card1045.admin_read.costs_month_by_source", [], aggregate_float_columns=("total_usd",))
        check_read("card1045.admin_read.costs_month_by_day", [], aggregate_float_columns=("total_usd",))

        self.assertEqual(tested_keys, set(CARD1045_INVENTORY_KEYS))

    def test_02_item1_post_market_chain_callback_flow_on_pg16(self) -> None:
        """Execute full Item 1 post-market chain callback workflow on live PG16 vs SQLite."""
        pg_ops = _TranslatingPgAdapter(self.pg_conn, self.pairs)
        sq_ops = _SqliteAdapter(self.sconns["ops"])
        d = self.dates

        # Step A: Stale pipeline_execution callback -> lookup active canonical_run_id (1506)
        sql_1506 = self.by_id["card1045.admin_control.pipeline_execution_canonical_run"].d1_sql
        pg_cur = pg_ops.query(sql_1506, [d["today"]])
        sq_cur = sq_ops.query(sql_1506, [d["today"]])
        self.assertEqual(pg_cur, sq_cur)
        self.assertEqual(pg_cur[0]["canonical_run_id"], "run-today-1")

        # Step B: verify-v2 and post_pipeline_chain callback identity check (1549)
        sql_1549 = self.by_id["card1045.admin_control.stage_callback_identity"].d1_sql
        for stage in ("verify_v2", "post_pipeline_chain"):
            self.assertEqual(pg_ops.query(sql_1549, [d["today"], stage]), sq_ops.query(sql_1549, [d["today"], stage]))

        # Step C: Transient D1 reset callback -> check attempt_count < 3 (1953)
        sql_1953 = self.by_id["card1045.admin_control.post_pipeline_attempt_count"].d1_sql
        pg_att = pg_ops.query(sql_1953, [d["today"], "run-today-1"])
        sq_att = sq_ops.query(sql_1953, [d["today"], "run-today-1"])
        self.assertEqual(pg_att, sq_att)
        self.assertEqual(pg_att[0]["attempt_count"], 2)

        # Step D: Callback won race check (postMarketChain:673 & controllerDailyWorkflows:559)
        sql_race = self.by_id["card1045.post_market_chain.verify_callback_won_race"].d1_sql
        self.assertEqual(
            pg_ops.query(sql_race, [d["today"], "run-today-1", "prod-verify-1"]),
            sq_ops.query(sql_race, [d["today"], "run-today-1", "prod-verify-1"]),
        )
        # Missing / mismatched producer returns empty on both
        self.assertEqual(
            pg_ops.query(sql_race, [d["today"], "run-today-1", "wrong-producer"]),
            sq_ops.query(sql_race, [d["today"], "run-today-1", "wrong-producer"]),
        )
        self.assertTrue(all("ops." in q for q in pg_ops.executed_pg_sql))

    def test_03_item2_monthly_callback_digest_and_r33_pool_flow_on_pg16(self) -> None:
        """Execute full Item 2 monthly Colab callback + digest registration + R33 pool load on PG16."""
        from services import r33_calibration_job as r33_mod

        pg_ops = _TranslatingPgAdapter(self.pg_conn, self.pairs)
        sq_ops = _SqliteAdapter(self.sconns["ops"])
        d = self.dates

        # (a) Colab monthly callback flow: read ticket (1055) -> update producer/auth (1135) -> reminder (1235) -> readback
        sql_1055 = self.by_id["card1045.admin_control.load_scheduler_ticket_metadata"].d1_sql
        sql_1135_2 = self.by_id["card1045.admin_control.update_ticket_metadata_m0111"].d1_sql
        sql_1235 = self.by_id["card1045.admin_control.update_ticket_auth_reminder"].d1_sql

        pg_before = pg_ops.query(sql_1055, ["tkt-monthly-1", "run-m1"])[0]
        sq_before = sq_ops.query(sql_1055, ["tkt-monthly-1", "run-m1"])[0]
        self.assertEqual(json.loads(pg_before["metadata_json"]), json.loads(sq_before["metadata_json"]))

        upd_params = ["colab", f"{d['today']}T04:00:00Z", 3, "tkt-monthly-1", "run-m1"]
        pg_ops.execute(sql_1135_2, upd_params)
        self.pg_conn.commit()
        sq_ops.execute(sql_1135_2, upd_params)

        rem_params = [f"{d['today']}T04:15:00Z", "tkt-monthly-1", "run-m1"]
        pg_ops.execute(sql_1235, rem_params)
        self.pg_conn.commit()
        sq_ops.execute(sql_1235, rem_params)

        pg_after = json.loads(pg_ops.query(sql_1055, ["tkt-monthly-1", "run-m1"])[0]["metadata_json"])
        sq_after = json.loads(sq_ops.query(sql_1055, ["tkt-monthly-1", "run-m1"])[0]["metadata_json"])
        self.assertEqual(pg_after, sq_after)
        self.assertEqual(pg_after["reauthorized_count"], 3)
        self.assertEqual(pg_after["last_auth_reminder_at"], f"{d['today']}T04:15:00Z")

        # (b) Artifact expected digest flow: POST register (idempotent) -> conflict detection -> GET read
        sql_ins = self.by_id["card1045.admin_write.insert_artifact_digest"].d1_sql
        sql_get = self.by_id["card1045.admin_write.get_artifact_digest"].d1_sql
        new_dig = ["walk_forward/w3/hmm_detector.joblib", "3001", "f" * 64, "walk_forward_hmm", "run-w3", "m1c"]
        self.assertEqual(pg_ops.execute(sql_ins, new_dig), sq_ops.execute(sql_ins, new_dig))
        self.pg_conn.commit()
        # Replay with conflicting sha -> 0 rows inserted, existing row keeps original sha
        conflict_dig = ["walk_forward/w3/hmm_detector.joblib", "3001", "9" * 64, "walk_forward_hmm", "run-w3", "m1c"]
        self.assertEqual((pg_ops.execute(sql_ins, conflict_dig), sq_ops.execute(sql_ins, conflict_dig)), (0, 0))
        self.pg_conn.commit()
        pg_row = pg_ops.query(sql_get, ["walk_forward/w3/hmm_detector.joblib", "3001"])[0]
        sq_row = sq_ops.query(sql_get, ["walk_forward/w3/hmm_detector.joblib", "3001"])[0]
        self.assertEqual(pg_row["sha256"], "f" * 64)
        self.assertEqual(pg_row["sha256"], sq_row["sha256"])

        # (c) Real r33_calibration_job.load_l2_pool on PG16 vs SQLite
        pg_pool, pg_receipt = r33_mod.load_l2_pool(pg_ops.query, start=d["prev1"], end=d["today"])
        sq_pool, sq_receipt = r33_mod.load_l2_pool(sq_ops.query, start=d["prev1"], end=d["today"])
        self.assertEqual(pg_pool, sq_pool)
        self.assertEqual(pg_receipt, sq_receipt)
        self.assertEqual(pg_pool[d["prev1"]], {"2330", "2317"})
        self.assertEqual(pg_receipt["multi_run_days"], [d["prev1"]])

    def test_04_mutation_red_proofs(self) -> None:
        """Mutating PG predicates MUST fail parity RED."""
        d = self.dates
        # Mutation 1: drop '+8 hours' TW shift on storage_capacity_daily -> leaks mismatched row!
        p1 = self.by_id["card1045.admin_read.storage_capacity_45d"]
        mut1 = p1.pg_sql.replace("'+8 hours'", "'+0 hours'")
        sc1, sr1, _ = _sq_exec_raw(self.sconns["ops"], p1.d1_sql, [d["today"]])
        pc1, pr1, _ = _pg_exec_raw(self.pg_conn, mut1, [d["today"]])
        self.assertFalse(compare_result_sets("mut_cap_tz", sc1, sr1, pc1, pr1).ok)

        # Mutation 2: change ROUND(..., 4) to ROUND(..., 2) on costs_month_by_day -> fails RED!
        p2 = self.by_id["card1045.admin_read.costs_month_by_day"]
        mut2 = p2.pg_sql.replace(", 4)", ", 2)")
        sc2, sr2, _ = _sq_exec_raw(self.sconns["ops"], p2.d1_sql, [])
        pc2, pr2, _ = _pg_exec_raw(self.pg_conn, mut2, [])
        self.assertFalse(compare_result_sets("mut_costs_round", sc2, sr2, pc2, pr2).ok)

        # CR r1 #3a: verify_callback_won_race & verify_repair_callback_won_race status='success' guard
        for sid in (
            "card1045.post_market_chain.verify_callback_won_race",
            "card1045.controller_daily_workflows.verify_repair_callback_won_race",
        ):
            p = self.by_id[sid]
            self._assert_read_parity(p, [d["prev5"], "run-prev5-wait", "prod-verify-wait"], allow_empty=True)
            mut = p.pg_sql.replace("status = 'success'", "TRUE")
            self.assertNotEqual(mut, p.pg_sql)
            sc, sr, _ = _sq_exec_raw(self.sconns["ops"], p.d1_sql, [d["prev5"], "run-prev5-wait", "prod-verify-wait"])
            pc, pr, _ = _pg_exec_raw(self.pg_conn, mut, [d["prev5"], "run-prev5-wait", "prod-verify-wait"])
            self.assertEqual(len(sr), 0)
            self.assertGreater(len(pr), 0, f"Dropping status='success' on {sid} must leak waiting row")

        # CR r1 #3b: post_pipeline_attempt_count canonical_run_id guard (old run_id returns 0 rows)
        p_att = self.by_id["card1045.admin_control.post_pipeline_attempt_count"]
        self._assert_read_parity(p_att, [d["today"], "run-stale-old"], allow_empty=True)
        mut_att = p_att.pg_sql.replace("canonical_run_id = $2", "($2::text IS NOT NULL OR TRUE)")
        self.assertNotEqual(mut_att, p_att.pg_sql)
        _, sr_att, _ = _sq_exec_raw(self.sconns["ops"], p_att.d1_sql, [d["today"], "run-stale-old"])
        _, pr_att, _ = _pg_exec_raw(self.pg_conn, mut_att, [d["today"], "run-stale-old"])
        self.assertEqual(len(sr_att), 0)
        self.assertGreater(len(pr_att), 0, "Dropping canonical_run_id filter must leak current run row")

        # CR r1 #3c: digest read generation filter (two generations on same artifact_path)
        for sid in (
            "card1045.admin_write.get_artifact_digest",
            "card1045.admin_write.read_existing_artifact_digest",
        ):
            p_dig = self.by_id[sid]
            self._assert_read_parity(p_dig, ["walk_forward/w1/hmm_detector.joblib", "1001"])
            self._assert_read_parity(p_dig, ["walk_forward/w1/hmm_detector.joblib", "1002"])
            mut_dig = p_dig.pg_sql.replace("generation = $2", "($2::text IS NOT NULL OR TRUE)")
            self.assertNotEqual(mut_dig, p_dig.pg_sql)
            sc_d, sr_d, _ = _sq_exec_raw(self.sconns["ops"], p_dig.d1_sql, ["walk_forward/w1/hmm_detector.joblib", "1002"])
            pc_d, pr_d, _ = _pg_exec_raw(self.pg_conn, mut_dig, ["walk_forward/w1/hmm_detector.joblib", "1002"])
            self.assertFalse(compare_result_sets(f"mut_gen_{sid}", sc_d, sr_d, pc_d, pr_d).ok)

        # CR r1 #3d: retention_artifact_manifest payload_deleted_at IS NULL & checksum_verified_at IS NOT NULL
        p_ret = self.by_id["card1045.admin_control.retention_artifact_manifest"]
        self._assert_read_parity(p_ret, ["art-cold-del-ready"], allow_empty=True)
        self._assert_read_parity(p_ret, ["art-cold-unverified"], allow_empty=True)
        for clause, aid in (
            ("payload_deleted_at IS NULL", "art-cold-del-ready"),
            ("checksum_verified_at IS NOT NULL", "art-cold-unverified"),
        ):
            mut_r = p_ret.pg_sql.replace(clause, "TRUE")
            self.assertNotEqual(mut_r, p_ret.pg_sql)
            _, sr_r, _ = _sq_exec_raw(self.sconns["ops"], p_ret.d1_sql, [aid])
            _, pr_r, _ = _pg_exec_raw(self.pg_conn, mut_r, [aid])
            self.assertEqual(len(sr_r), 0)
            self.assertEqual(len(pr_r), 1, f"Dropping {clause} must leak {aid}")

        # CR r1 #3e: S12 research artifact manifest v2 version accepted & v1 rejected
        p_s12 = self.by_id["card1045.admin_control.s12_research_artifact_manifest"]
        v2_key = "evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar2_v2.json"
        v1_key = "evidence/class=raw_market_unreferenced/domain=s12_research_minute_bars/bar0_v1.json"
        self._assert_read_parity(p_s12, [v2_key])
        self._assert_read_parity(p_s12, [v1_key], allow_empty=True)
        mut_s12 = p_s12.pg_sql.replace("'s12-research-minute-bars-v2', ", "")
        self.assertNotEqual(mut_s12, p_s12.pg_sql)
        _, sr_v2, _ = _sq_exec_raw(self.sconns["ops"], p_s12.d1_sql, [v2_key])
        _, pr_v2, _ = _pg_exec_raw(self.pg_conn, mut_s12, [v2_key])
        self.assertEqual((len(sr_v2), len(pr_v2)), (1, 0), "Dropping S12 v2 from IN list must fail RED")

        # CR r1 #3f & SA #3: post_screener_funnel_run p.status='canonical' guard AND same-day/same-second legacy_rowid ASC tie-breaker
        p_sfr = self.by_id["card1045.admin_trigger.post_screener_funnel_run"]
        # #3f: non-canonical head on d_prev40 must fall back to scr-run-fallback-40
        params_40 = [f"screener:{d['prev40']}:TW:production:market_screener", d["prev40"]]
        self._assert_read_parity(p_sfr, params_40)
        _, sr_40, _ = _sq_exec_raw(self.sconns["ops"], p_sfr.d1_sql, params_40)
        self.assertEqual(sr_40[0][0], "scr-run-fallback-40")
        mut_canon = p_sfr.pg_sql.replace("AND p.status = 'canonical'", "")
        self.assertNotEqual(mut_canon, p_sfr.pg_sql)
        _, pr_40_mut, _ = _pg_exec_raw(self.pg_conn, mut_canon, params_40)
        self.assertEqual(pr_40_mut[0][0], "scr-run-noncanon-40", "Dropping p.status='canonical' must return non-canonical head")

        # SA #3: same-day, same-second tie on d_prev5 -> earlier legacy_rowid ('scr-tie-z-first') wins on BOTH SQLite and PG16
        params_tie = [f"screener:{d['prev5']}:TW:production:market_screener", d["prev5"]]
        self._assert_read_parity(p_sfr, params_tie)
        _, sr_tie, _ = _sq_exec_raw(self.sconns["ops"], p_sfr.d1_sql, params_tie)
        self.assertEqual(sr_tie[0][0], "scr-tie-z-first")
        mut_tie = p_sfr.pg_sql.replace("legacy_rowid ASC", "run_id ASC")
        self.assertNotEqual(mut_tie, p_sfr.pg_sql)
        _, pr_tie_mut, _ = _pg_exec_raw(self.pg_conn, mut_tie, params_tie)
        self.assertEqual(pr_tie_mut[0][0], "scr-tie-a-second", "Flipping legacy_rowid ASC back to run_id ASC must diverge")

    def test_05_sha_lockfile_verify(self) -> None:
        entries = {p.statement_id: (p.d1_sql, p.pg_sql) for p in self.pairs}
        if os.environ.get("SV_UPDATE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        mismatches = verify_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches}")


if __name__ == "__main__":
    unittest.main()
