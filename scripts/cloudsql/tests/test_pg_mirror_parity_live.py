#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for Cloud SQL Stage 1 S1-5 (board#789 / #581).

SPEC §8: Reads CLOUDSQL_TEST_PG_DSN from environment; FAILS (NEVER skips) if unset!
Safety guard: Refuses to connect or mutate unless DSN host is strictly localhost/127.0.0.1/::1
or unix socket AND database name contains 'test' (via pg_catalog_diff.assert_safe_local_test_dsn).

Verifies against real local PG 16 (LC_COLLATE='C') + local SQLite 3:
  1. Real SQLite vs real PG 16 daily L0, L1, L2 parity + `pg_mirror.parity_runs_v1` persistence.
  2. Deliberate mutations on real PG 16:
       - 1 cell mutated -> L1 + L2 detect + `reconcile_queue_v1` enqueued
       - 1 row deleted / 1 extra row inserted -> L0 + L1 + L2 detect
       - 1 real PG `'NaN'::double precision` (replacing float OR NULL) -> L1 + L2 + weekly detect
  3. Wei Q2 clock tolerance on real PG 16 (`TEXT` & `TIMESTAMPTZ`): 1.9s passes, 2.1s fails.
  4. Bit-for-bit identical weekly SHA-256 checksum between real SQLite 3 and real PG 16 on
     multi-type rows (NULL / BIGINT / DOUBLE PRECISION incl. -0.0 & int-in-REAL / Unicode /
     delimiters / JSON / BYTEA / TEXT & TIMESTAMPTZ timestamps / composite PK).
  5. Live PG catalog discovery (`discover_table_specs_from_pg`) + `parity.run(payload)` E2E.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import sys
import unittest
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import pg_catalog_diff as pcd  # noqa: E402
from pg_mirror import catchup as pg_catchup  # noqa: E402
from pg_mirror import d1_reader as pg_d1_reader  # noqa: E402
from pg_mirror import parity  # noqa: E402
from services import tw_trading_calendar  # noqa: E402

_ORIG_STRICT_KV_HOLIDAY = tw_trading_calendar.strict_kv_holiday


def setUpModule() -> None:
    tw_trading_calendar.strict_kv_holiday = lambda _key: None


def tearDownModule() -> None:
    tw_trading_calendar.strict_kv_holiday = _ORIG_STRICT_KV_HOLIDAY


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §8): CLOUDSQL_TEST_PG_DSN environment variable MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


@pytest.mark.live_pg
class TestPgMirrorParityLivePg16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        import psycopg

        cls.psycopg = psycopg
        cls.learning_schema = "s1_5_learning_test"
        cls.mirror_schema = "s1_5_pg_mirror_test"

    def _setup_dual_dbs(self) -> tuple[sqlite3.Connection, Any]:
        sqlite_conn = sqlite3.connect(":memory:")
        sqlite_conn.executescript(
            """
            CREATE TABLE multi_type_parity (
              id INTEGER PRIMARY KEY,
              signal_date TEXT NOT NULL,
              symbol TEXT NOT NULL,
              qty INTEGER,
              score REAL,
              label_text TEXT,
              payload_json TEXT,
              raw_blob BLOB,
              updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
              event_ts TEXT
            );
            CREATE INDEX idx_multi_type_signal_date ON multi_type_parity(signal_date);

            CREATE TABLE composite_pk_parity (
              signal_date TEXT NOT NULL,
              symbol TEXT NOT NULL,
              producer_run_id TEXT NOT NULL,
              ret_5d REAL,
              note TEXT,
              created_at TEXT DEFAULT CURRENT_TIMESTAMP,
              PRIMARY KEY (signal_date, symbol, producer_run_id)
            );
            """
        )

        pg_conn = self.psycopg.connect(self.dsn, autocommit=False)
        with pg_conn.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{self.learning_schema}" CASCADE')
            cur.execute(f'DROP SCHEMA IF EXISTS "{self.mirror_schema}" CASCADE')
            cur.execute(f'CREATE SCHEMA "{self.learning_schema}"')
            cur.execute(f'CREATE SCHEMA "{self.mirror_schema}"')
            cur.execute(
                f"""
                CREATE TABLE "{self.mirror_schema}"."parity_runs_v1" (
                  run_id TEXT NOT NULL,
                  run_date TEXT NOT NULL,
                  table_name TEXT NOT NULL,
                  level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                  metrics_json TEXT NOT NULL,
                  diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                  status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                  PRIMARY KEY (run_id, table_name, level)
                );
                CREATE TABLE "{self.mirror_schema}"."reconcile_queue_v1" (
                  id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                  table_name TEXT NOT NULL,
                  key_json TEXT,
                  reason TEXT NOT NULL,
                  enqueued_at TEXT NOT NULL,
                  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload')),
                  attempts INTEGER NOT NULL DEFAULT 0,
                  last_attempt_at TEXT
                );
                CREATE TABLE "{self.learning_schema}"."multi_type_parity" (
                  id BIGINT PRIMARY KEY,
                  signal_date TEXT NOT NULL,
                  symbol TEXT NOT NULL,
                  qty BIGINT,
                  score DOUBLE PRECISION,
                  label_text TEXT,
                  payload_json TEXT,
                  raw_blob BYTEA,
                  updated_at TEXT DEFAULT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
                  event_ts TIMESTAMPTZ
                );
                CREATE INDEX idx_multi_type_signal_date ON "{self.learning_schema}"."multi_type_parity"(signal_date);

                CREATE TABLE "{self.learning_schema}"."composite_pk_parity" (
                  signal_date TEXT NOT NULL,
                  symbol TEXT NOT NULL,
                  producer_run_id TEXT NOT NULL,
                  ret_5d DOUBLE PRECISION,
                  note TEXT,
                  created_at TEXT DEFAULT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
                  PRIMARY KEY (signal_date, symbol, producer_run_id)
                );
                """
            )
        pg_conn.commit()

        # Rich multi-type dataset covering NULL, 64-bit BIGINT, floats (-0.0, int-in-REAL, 1e-12, 1e12),
        # Unicode/CJK/emoji, pipe/newline/quote chars, JSON text, BYTEA, TEXT & TIMESTAMPTZ timestamps.
        multi_rows = [
            (
                1,
                "2026-12-10",
                "2330",
                -9007199254740991,
                1,  # SQLite stores integer 1 in REAL column; PG stores 1.0 DOUBLE PRECISION!
                "historical row",
                '{"alpha":[1,true,null],"tw":"台股"}',
                b"\x00\x01\x7f\xff",
                "2026-12-10 05:00:00",
                "2026-12-10 05:00:00+00:00",
            ),
            (
                2,
                "2026-12-18",
                "2330",
                9007199254740991,
                3.141592653589793,
                "台積電 2330 🚀",
                '{"nested":{"k":"v|pipe\\nline"},"n":0}',
                b"",
                "2026-12-18 05:00:00",
                "2026-12-18 05:00:00+00:00",
            ),
            (
                3,
                "2026-12-19",
                "2317",
                0,
                -0.0,
                "",
                "{}",
                None,
                "2026-12-19 05:00:00",
                None,
            ),
            (
                4,
                "2026-12-20",
                "2454",
                None,
                None,
                None,
                None,
                None,
                "2026-12-20 05:00:00",
                "2026-12-20 05:00:00+00:00",
            ),
            (
                5,
                "2026-12-20",
                "0050",
                42,
                1e-12,
                "line1\nline2|a'b\"c",
                '{"arr":[1e12,-1e-12]}',
                b"\xde\xad\xbe\xef",
                "2026-12-20 05:00:00",
                "2026-12-20 05:00:00+00:00",
            ),
        ]
        sqlite_conn.executemany(
            "INSERT INTO multi_type_parity VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            multi_rows,
        )
        sqlite_conn.commit()
        with pg_conn.cursor() as cur:
            for r in multi_rows:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."multi_type_parity" '
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    r,
                )

        # Composite PK with ASCII + CJK + mixed case to verify COLLATE BINARY == COLLATE "C" ordering
        comp_rows = [
            ("2026-12-19", "2330", "run_A", 0.05, "upper A", "2026-12-19 05:00:00"),
            ("2026-12-19", "2330", "run_a", -0.05, "lower a", "2026-12-19 05:00:00"),
            ("2026-12-20", "0050", "run_1", None, "ETF 台灣50", "2026-12-20 05:00:00"),
            ("2026-12-20", "2317", "run_2", 1.25e5, "鴻海", "2026-12-20 05:00:00"),
        ]
        sqlite_conn.executemany(
            "INSERT INTO composite_pk_parity VALUES (?, ?, ?, ?, ?, ?)",
            comp_rows,
        )
        sqlite_conn.commit()
        with pg_conn.cursor() as cur:
            for r in comp_rows:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."composite_pk_parity" '
                    "VALUES (%s, %s, %s, %s, %s, %s)",
                    r,
                )
        pg_conn.commit()
        return sqlite_conn, pg_conn

    def _cleanup_pg_schemas(self, pg_conn: Any) -> None:
        try:
            pg_conn.rollback()
            with pg_conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{self.learning_schema}" CASCADE')
                cur.execute(f'DROP SCHEMA IF EXISTS "{self.mirror_schema}" CASCADE')
            pg_conn.commit()
        finally:
            pg_conn.close()

    def test_1_live_sqlite_vs_pg16_identical_weekly_checksum_and_daily_parity(self) -> None:
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            # Discover specs directly from live PG 16 catalog!
            specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={
                    "multi_type_parity": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    },
                    "composite_pk_parity": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    },
                },
            )
            self.assertEqual([s.name for s in specs], ["composite_pk_parity", "multi_type_parity"])

            # 1a. Direct bit-for-bit checksum comparison on SQLite vs PG 16 (multi-page keyset!)
            guarded = parity.GuardedD1Reader(pg_d1_reader.SqliteLearningD1Reader(sqlite_conn), max_rows_read_per_run=100_000)
            for spec in specs:
                d1_ck = parity.compute_sqlite_table_checksum(guarded, spec, page_size=2)
                pg_ck = parity.compute_pg_table_checksum(
                    pg_conn, spec, learning_schema=self.learning_schema, page_size=2
                )
                self.assertEqual(d1_ck.row_count, pg_ck.row_count)
                self.assertEqual(
                    d1_ck.checksum,
                    pg_ck.checksum,
                    f"SQLite vs PG16 checksum mismatch on {spec.name}",
                )
                self.assertEqual(d1_ck.business_checksum, pg_ck.business_checksum)

            # 1b. Full daily L0/L1/L2 parity run against real PG 16
            now_utc = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)
            rep_daily = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-daily-1",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_daily.status, "ok")
            self.assertEqual(rep_daily.diff_count, 0)
            self.assertEqual(rep_daily.tables_checked, 2)

            # 1c. Full weekly COUNT + checksum run against real PG 16
            rep_weekly = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="weekly",
                run_id="live-weekly-1",
                run_date="2026-12-26",
                now_utc=datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_weekly.status, "ok")
            self.assertEqual(rep_weekly.diff_count, 0)
            for r in rep_weekly.results:
                self.assertTrue(r.metrics["exact_checksum_match"])
                self.assertTrue(r.metrics["checksum_match"])

            # Verify readback in real pg_mirror.parity_runs_v1
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT COUNT(*) FROM "{self.mirror_schema}"."parity_runs_v1" WHERE run_id = %s',
                    ("live-daily-1",),
                )
                self.assertEqual(cur.fetchone()[0], 6)
                cur.execute(
                    f'SELECT COUNT(*) FROM "{self.mirror_schema}"."parity_runs_v1" WHERE run_id = %s AND level = %s',
                    ("live-weekly-1", "weekly"),
                )
                self.assertEqual(cur.fetchone()[0], 2)
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)

    def test_2_live_pg16_mutations_1_cell_1_row_1_nan_and_clock_q2(self) -> None:
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={
                    "multi_type_parity": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    }
                },
                tables=["multi_type_parity"],
            )
            now_utc = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)

            # A. Clock skew 1.9s on BOTH TEXT `updated_at` and TIMESTAMPTZ `event_ts` -> PASS
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" '
                    "SET updated_at = '2026-12-20 05:00:01.900', "
                    "    event_ts = '2026-12-20 05:00:01.900+00' "
                    "WHERE id = 5"
                )
            pg_conn.commit()
            rep_19 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-clock-19",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_19.status, "ok")
            self.assertEqual(rep_19.diff_count, 0)

            # B. Clock skew 2.1s -> FAIL in L1, L2, and weekly
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" '
                    "SET updated_at = '2026-12-20 05:00:02.100' WHERE id = 5"
                )
            pg_conn.commit()
            rep_21 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-clock-21",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_21.status, "diff")
            by_lvl = {r.level: r for r in rep_21.results}
            self.assertEqual(by_lvl["L2"].metrics["reason_counts"].get("clock_delta_exceeded"), 1)

            # Reset clock back to exact
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" '
                    "SET updated_at = '2026-12-20 05:00:00', event_ts = '2026-12-20 05:00:00+00' WHERE id = 5"
                )
            pg_conn.commit()

            # C. Mutate 1 real PG DOUBLE PRECISION cell to 'NaN'::double precision (replacing NULL id=4!)
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" '
                    "SET score = 'NaN'::double precision WHERE id = 4"
                )
            pg_conn.commit()
            rep_nan = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-nan",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_nan.status, "diff")
            by_lvl_nan = {r.level: r for r in rep_nan.results}
            self.assertEqual(by_lvl_nan["L1"].status, "diff")
            self.assertTrue(
                any(d["column"] == "score" and d["metric"] == "nan" and d["pg"] == 1 for d in by_lvl_nan["L1"].metrics["diff_summary"])
            )
            self.assertEqual(by_lvl_nan["L2"].metrics["reason_counts"].get("nan_mismatch"), 1)

            rep_nan_w = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="weekly",
                run_id="live-nan-weekly",
                run_date="2026-12-26",
                now_utc=datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_nan_w.status, "diff")
            self.assertFalse(rep_nan_w.results[0].metrics["checksum_match"])

            # Reset id=4, then mutate 1 TEXT cell (id=2) and delete 1 row (id=3)
            with pg_conn.cursor() as cur:
                cur.execute(f'UPDATE "{self.learning_schema}"."multi_type_parity" SET score = NULL WHERE id = 4')
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" SET label_text = %s WHERE id = 2',
                    ("台積電 2330 MUTATED",),
                )
                cur.execute(f'DELETE FROM "{self.learning_schema}"."multi_type_parity" WHERE id = 3')
            pg_conn.commit()
            rep_mut = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-cell-and-row",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_mut.status, "diff")
            by_lvl_m = {r.level: r for r in rep_mut.results}
            self.assertEqual(by_lvl_m["L0"].status, "diff")
            self.assertEqual(by_lvl_m["L0"].metrics["count_delta"], 1)
            self.assertEqual(by_lvl_m["L1"].status, "diff")
            self.assertEqual(by_lvl_m["L2"].metrics["missing_in_pg"], 1)
            self.assertEqual(by_lvl_m["L2"].metrics["cell_diff_count"], 1)

            # Confirm reconcile_queue_v1 captured exact PKs
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT key_json, reason FROM "{self.mirror_schema}"."reconcile_queue_v1" '
                    "WHERE table_name = 'multi_type_parity' ORDER BY id"
                )
                queued = [(json.loads(r[0]) if r[0] else None, r[1]) for r in cur.fetchall()]
            self.assertIn(({"id": 2}, "parity_L2_value_mismatch"), queued)
            self.assertIn(({"id": 3}, "parity_L2_missing_in_pg"), queued)
            self.assertIn(({"id": 4}, "parity_L2_nan_mismatch"), queued)
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)

    def test_3_live_pg16_f3_unanalyzed_reltuples_minus_one_never_small(self) -> None:
        """CR r1 F3 live PG16 proof: newly created tables have reltuples = -1 and MUST NOT be classified small."""
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            # Verify PG 16 natively has reltuples = -1 before ANALYZE!
            with pg_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT c.relname, c.reltuples
                    FROM pg_class c
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = %s AND c.relname = 'multi_type_parity'
                    """,
                    (self.learning_schema,),
                )
                row = cur.fetchone()
            self.assertIsNotNone(row)
            self.assertLess(float(row[1]), 0.0, "Expected fresh un-ANALYZEd PG16 table to have reltuples = -1")

            # Even if multi_type_parity is in small_tables_allowlist, reltuples = -1 MUST keep allow_small_table_scan=False!
            specs_pre = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={},
                small_tables_allowlist=frozenset({"multi_type_parity"}),
            )
            by_pre = {s.name: s for s in specs_pre}
            self.assertIsNone(by_pre["multi_type_parity"].estimated_rows)
            self.assertFalse(by_pre["multi_type_parity"].allow_small_table_scan)
            self.assertFalse(by_pre["composite_pk_parity"].allow_small_table_scan)

            # After ANALYZE, ONLY the allowlisted table (<20k) becomes small; unlisted stays large!
            with pg_conn.cursor() as cur:
                cur.execute(f'ANALYZE "{self.learning_schema}"."multi_type_parity"')
                cur.execute(f'ANALYZE "{self.learning_schema}"."composite_pk_parity"')
            pg_conn.commit()

            specs_post = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={},
                small_tables_allowlist=frozenset({"multi_type_parity"}),
            )
            by_post = {s.name: s for s in specs_post}
            self.assertEqual(by_post["multi_type_parity"].estimated_rows, 5)
            self.assertTrue(by_post["multi_type_parity"].allow_small_table_scan)
            self.assertEqual(by_post["composite_pk_parity"].estimated_rows, 4)
            self.assertFalse(by_post["composite_pk_parity"].allow_small_table_scan)
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)

    def test_4_live_pg16_spec12_1_weekly_drain_diff_date_range_escalates_catchup_to_weekend_reload(self) -> None:
        """SPEC §11-5 / §12-1 live PG16 E2E: drained 130d-old rows -> weekly enqueues diff_date_range -> #748 marks needs_weekend_reload."""
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            # Insert an old row from 2026-08-10 (138 days before 2026-12-26, strictly outside 35d window)
            old_row = (
                100,
                "2026-08-10",
                "2330",
                10,
                0.75,
                "drained old row",
                "{}",
                b"\x01",
                "2026-08-10 05:00:00",
                "2026-08-10 05:00:00+00:00",
            )
            sqlite_conn.execute("INSERT INTO multi_type_parity VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", old_row)
            sqlite_conn.commit()
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."multi_type_parity" '
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    old_row,
                )
            pg_conn.commit()

            # Simulate D1 retention drain deleting the 2026-08-10 row ONLY in D1 (PG still holds it -> pg_extra)
            sqlite_conn.execute("DELETE FROM multi_type_parity WHERE id = 100")
            sqlite_conn.commit()

            overrides = {
                "multi_type_parity": {
                    "catchup_class": "full",
                    "scale_tier": "large_ge_20k",
                    "window_mode": "date_lookback",
                    "window_column": "signal_date",
                    "window_days": 35,
                }
            }
            specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides=overrides,
                tables=["multi_type_parity"],
            )
            sat_0830_tw = datetime(2026, 12, 26, 0, 30, 0, tzinfo=timezone.utc)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="weekly",
                run_id="live-weekly-drain-e2e",
                run_date="2026-12-26",
                now_utc=sat_0830_tw,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep.status, "diff")
            self.assertEqual(rep.weekly_diff_direction, "pg_extra")
            self.assertEqual(rep.results[0].metrics["diff_min_date"], "2026-08-10")
            self.assertEqual(rep.results[0].metrics["diff_max_date"], "2026-08-10")

            # Verify reconcile_queue_v1 row carries diff_min_date/diff_max_date
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT id, key_json, reason, state FROM "{self.mirror_schema}"."reconcile_queue_v1" '
                    "WHERE table_name = 'multi_type_parity' ORDER BY id DESC LIMIT 1"
                )
                qid, key_json, reason, state = cur.fetchone()
            self.assertEqual(state, "pending")
            self.assertEqual(reason, "parity_weekly_pg_extra")
            key_obj = json.loads(key_json)
            self.assertEqual(key_obj["diff_min_date"], "2026-08-10")

            # Now run `#748` catchup._reconcile_table_dirty with the queued diff_date_range -> MUST escalate to needs_weekend_reload!
            diff_range = pg_catchup._extract_diff_date_range(key_obj, reason)
            self.assertEqual(diff_range, ("2026-08-10", "2026-08-10"))
            meta = pg_catchup.TableCatchupMeta(
                table="multi_type_parity",
                pk_columns=("id",),
                all_columns=(
                    "id", "signal_date", "symbol", "qty", "score",
                    "label_text", "payload_json", "raw_blob", "updated_at", "event_ts",
                ),
                catchup_class="full",
                keyrange_mode="date_lookback",
                keyrange_column="signal_date",
                keyrange_window_days=35,
            )
            guarded = pg_d1_reader.GuardedD1Reader(pg_d1_reader.SqliteLearningD1Reader(sqlite_conn))
            outcome = pg_catchup._reconcile_table_dirty(
                guarded_d1=guarded,
                pg_conn=pg_conn,
                learning_schema=self.learning_schema,
                meta=meta,
                marked_at_utc=sat_0830_tw,
                now_utc=sat_0830_tw,
                diff_date_range=diff_range,
            )
            self.assertEqual(outcome, "needs_weekend_reload")
            pg_catchup.pg_mark_reconcile_queue_state(
                pg_conn, [qid], state="needs_weekend_reload", mirror_schema=self.mirror_schema
            )
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT state FROM "{self.mirror_schema}"."reconcile_queue_v1" WHERE id = %s',
                    (qid,),
                )
                self.assertEqual(cur.fetchone()[0], "needs_weekend_reload")
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)

    def test_5_live_pg16_f4_reload_pending_and_f1_wide_table_l1_chunks(self) -> None:
        """CR r4 F1 + F4 live PG16 E2E: wide 60-col table L1 chunking under SQLITE_LIMIT_COLUMN=100 vs real PG16,
        plus real `sv_mirror.parity_runs_v1` `__reload_pending__` -> acceptance=False -> cleared -> acceptance=True."""
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            # 1) Create a 60-column DOUBLE PRECISION wide table (>100 L1 expressions without chunking!) on BOTH engines
            col_defs_sqlite = ", ".join(f"m{i} REAL" for i in range(60))
            col_defs_pg = ", ".join(f"m{i} DOUBLE PRECISION" for i in range(60))
            sqlite_conn.executescript(
                f"CREATE TABLE wide_live_metrics ("
                f"id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, {col_defs_sqlite});"
                f"CREATE INDEX idx_wide_live_metrics_date ON wide_live_metrics(signal_date);"
            )
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'CREATE TABLE "{self.learning_schema}"."wide_live_metrics" ('
                    f'id BIGINT PRIMARY KEY, signal_date TEXT NOT NULL, {col_defs_pg})'
                )
                cur.execute(
                    f'CREATE INDEX idx_wide_live_metrics_date ON "{self.learning_schema}"."wide_live_metrics"(signal_date)'
                )
            vals = [1, "2026-12-20"] + [float(i + 1) * 0.5 for i in range(60)]
            ph_sqlite = ", ".join(["?"] * len(vals))
            ph_pg = ", ".join(["%s"] * len(vals))
            sqlite_conn.execute(f"INSERT INTO wide_live_metrics VALUES ({ph_sqlite})", vals)
            sqlite_conn.commit()
            with pg_conn.cursor() as cur:
                cur.execute(f'INSERT INTO "{self.learning_schema}"."wide_live_metrics" VALUES ({ph_pg})', vals)
            pg_conn.commit()

            # Enforce hard D1 100-column SQLite limit!
            sqlite_conn.setlimit(sqlite3.SQLITE_LIMIT_COLUMN, parity.D1_MAX_RESULT_COLUMNS)
            specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={
                    "wide_live_metrics": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    }
                },
                tables=["wide_live_metrics"],
            )
            chunks = parity._build_l1_select_chunks(specs[0], dialect="sqlite")
            self.assertGreaterEqual(len(chunks), 3)
            for _sel, _idxs, n_cols in chunks:
                self.assertLessEqual(n_cols, parity.D1_MAX_RESULT_COLUMNS)

            now_utc = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)
            rep_ok = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-f1-f4-ok",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_ok.status, "ok")
            self.assertIsNone(rep_ok.reload_pending)
            self.assertTrue(rep_ok.acceptance)

            # 2) Insert active `__reload_pending__` marker in real PG16 `sv_mirror.parity_runs_v1` -> acceptance=False
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.mirror_schema}"."parity_runs_v1" '
                    "(run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                    "VALUES (%s, %s, '__reload_pending__', 'L0', %s, 0, 'ok')",
                    (
                        "live-act-01",
                        "2026-12-20",
                        json.dumps({"event": "reload_pending", "enable_at": "2026-12-20T05:00:00Z"}),
                    ),
                )
            pg_conn.commit()
            rep_pending = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-f1-f4-pending",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_pending.status, "ok")
            self.assertIsNotNone(rep_pending.reload_pending)
            self.assertEqual(rep_pending.reload_pending["marker_run_id"], "live-act-01")
            self.assertFalse(rep_pending.acceptance)

            # 3) Insert `reload_pending_cleared` -> acceptance returns to True
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.mirror_schema}"."parity_runs_v1" '
                    "(run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                    "VALUES (%s, %s, '__reload_pending__', 'L0', %s, 0, 'ok')",
                    (
                        "live-clear-01",
                        "2026-12-20",
                        json.dumps({"event": "reload_pending_cleared", "cleared_at": "2026-12-20T06:00:00Z"}),
                    ),
                )
            pg_conn.commit()
            rep_cleared = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-f1-f4-cleared",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_cleared.status, "ok")
            self.assertIsNone(rep_cleared.reload_pending)
            self.assertTrue(rep_cleared.acceptance)
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)

    def test_6_live_pg16_r7_f1_28d_late_maturing_and_vacuous(self) -> None:
        """CR r6 F1 on real PostgreSQL 16 (`sv_mirror.parity_runs_v1` CHECK constraint):
        1) Late-maturing table `price_horizon_labels_v2` detects a corrupted row 10 days ago in daily mode.
        2) Empty-window table returns `status='vacuous'`, `acceptance=False`, and persists cleanly to
           real PG16 `sv_mirror.parity_runs_v1` with DB `status='skipped'` (NEVER `'ok'`, 0 CheckViolation)
           and `metrics_json.parity_status='vacuous'`.
        """
        sqlite_conn, pg_conn = self._setup_dual_dbs()
        try:
            sqlite_conn.executescript(
                """
                CREATE TABLE price_horizon_labels_v2 (
                    stock_id INTEGER NOT NULL,
                    horizon_days INTEGER NOT NULL,
                    price_date TEXT NOT NULL,
                    exit_raw_close REAL NOT NULL,
                    updated_at TEXT,
                    PRIMARY KEY (stock_id, horizon_days, price_date)
                );
                CREATE INDEX idx_price_horizon_labels_v2_price_date ON price_horizon_labels_v2(price_date);

                CREATE TABLE quiet_live_tbl (
                    id INTEGER PRIMARY KEY,
                    signal_date TEXT NOT NULL,
                    score REAL
                );
                CREATE INDEX idx_quiet_live_tbl_date ON quiet_live_tbl(signal_date);
                """
            )
            with pg_conn.cursor() as cur:
                cur.execute(
                    f"""
                    CREATE TABLE "{self.learning_schema}"."price_horizon_labels_v2" (
                        stock_id BIGINT NOT NULL,
                        horizon_days BIGINT NOT NULL,
                        price_date TEXT NOT NULL,
                        exit_raw_close DOUBLE PRECISION NOT NULL,
                        updated_at TEXT,
                        PRIMARY KEY (stock_id, horizon_days, price_date)
                    );
                    CREATE INDEX idx_price_horizon_labels_v2_price_date ON "{self.learning_schema}"."price_horizon_labels_v2"(price_date);

                    CREATE TABLE "{self.learning_schema}"."quiet_live_tbl" (
                        id BIGINT PRIMARY KEY,
                        signal_date TEXT NOT NULL,
                        score DOUBLE PRECISION
                    );
                    CREATE INDEX idx_quiet_live_tbl_date ON "{self.learning_schema}"."quiet_live_tbl"(signal_date);
                    """
                )
            # 10 days before run_date=2026-12-20 -> 2026-12-10; corrupt exit_raw_close in PG!
            sqlite_conn.execute(
                "INSERT INTO price_horizon_labels_v2 VALUES (2330, 5, '2026-12-10', 105.0, '2026-12-18 05:00:00')"
            )
            sqlite_conn.execute("INSERT INTO quiet_live_tbl VALUES (1, '2026-10-01', 1.5)")
            sqlite_conn.commit()
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."price_horizon_labels_v2" '
                    "VALUES (2330, 5, '2026-12-10', 999.0, '2026-12-18 05:00:00')"
                )
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."quiet_live_tbl" '
                    "VALUES (1, '2026-10-01', 1.5)"
                )
            pg_conn.commit()

            ov = parity.load_keyrange_overrides(required=True)
            specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={
                    "price_horizon_labels_v2": ov["price_horizon_labels_v2"],
                    "quiet_live_tbl": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    },
                },
                tables=["price_horizon_labels_v2", "quiet_live_tbl"],
            )
            by_name = {s.name: s for s in specs}
            self.assertEqual(parity.effective_daily_window_days(by_name["price_horizon_labels_v2"], 3), 28)

            now_utc = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)

            # A. 10-day-old corruption on price_horizon_labels_v2 caught by daily parity on live PG16!
            rep_10d = parity.run_parity(
                table_specs=[by_name["price_horizon_labels_v2"]],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r7-f1-10d",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_10d.status, "diff")
            self.assertFalse(rep_10d.acceptance)
            self.assertEqual(rep_10d.diff_tables, ["price_horizon_labels_v2"])
            self.assertGreaterEqual(rep_10d.diff_count, 1)

            # Clear parity_runs_v1 before independent sub-scenario B (SPEC 12/23: same-day diff is sticky!)
            with pg_conn.cursor() as cur:
                cur.execute(f'DELETE FROM "{self.mirror_schema}"."parity_runs_v1" WHERE run_date = %s', ("2026-12-20",))
            pg_conn.commit()

            # B. Empty 3-day window on quiet_live_tbl alone -> vacuous (no_new_rows_since:2026-10-01),
            #    acceptance=False (0 non-vacuous checked), persists cleanly under PG16 CHECK!
            rep_vac = parity.run_parity(
                table_specs=[by_name["quiet_live_tbl"]],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r7-f1-vac",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_vac.status, "vacuous")
            self.assertEqual(rep_vac.error_class, "vacuous_window")
            self.assertFalse(rep_vac.acceptance)
            self.assertEqual(rep_vac.tables_vacuous, 1)
            self.assertEqual(rep_vac.expected_empty_tables, ["quiet_live_tbl"])
            self.assertEqual(rep_vac.unexpected_vacuous_tables, [])
            self.assertEqual(rep_vac.vacuous_reason_counts, {"no_new_rows_since:2026-10-01": 1})
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT level, status, metrics_json FROM "{self.mirror_schema}"."parity_runs_v1" '
                    "WHERE run_id = %s ORDER BY level",
                    ("live-r7-f1-vac",),
                )
                pg_rows = cur.fetchall()
            self.assertEqual(len(pg_rows), 3)
            for _lvl, db_status, m_json in pg_rows:
                self.assertEqual(db_status, "skipped")
                self.assertNotEqual(db_status, "ok")
                parsed_m = json.loads(m_json) if isinstance(m_json, str) else m_json
                self.assertEqual(parsed_m.get("parity_status"), "vacuous")
                self.assertTrue(parsed_m.get("vacuous"))
                self.assertEqual(parsed_m.get("vacuous_reason"), "no_new_rows_since:2026-10-01")

            # C. CR r7 F1 + F2 on live PG16: active multi_type_parity + data-proven quiet_live_tbl -> acceptance=True,
            #    L0 reuses L1 (reused_from_l1=True, rows_read=0); mutating PG quiet_live_tbl last date -> acceptance=False!
            all_specs = parity.discover_table_specs_from_pg(
                pg_conn,
                learning_schema=self.learning_schema,
                overrides={
                    "multi_type_parity": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    },
                    "quiet_live_tbl": {
                        "window_mode": "date_lookback",
                        "window_column": "signal_date",
                        "window_days": 3,
                    },
                },
                tables=["multi_type_parity", "quiet_live_tbl"],
            )
            rep_accept = parity.run_parity(
                table_specs=all_specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r8-f1-f2-accept",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_accept.status, "ok")
            self.assertTrue(rep_accept.acceptance)
            self.assertEqual(rep_accept.tables_checked, 1)
            self.assertEqual(rep_accept.tables_vacuous, 1)
            self.assertEqual(rep_accept.unexpected_vacuous_tables, [])
            l0_mt = next(r for r in rep_accept.results if r.table_name == "multi_type_parity" and r.level == "L0")
            self.assertTrue(l0_mt.metrics.get("reused_from_l1"))
            self.assertEqual(l0_mt.rows_read, 0)

            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."quiet_live_tbl" SET signal_date = %s WHERE id = 1',
                    ("2026-09-01",),
                )
            pg_conn.commit()
            rep_mismatch = parity.run_parity(
                table_specs=all_specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r8-f1-mismatch",
                run_date="2026-12-20",
                now_utc=now_utc,
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
            )
            self.assertEqual(rep_mismatch.status, "vacuous")
            self.assertFalse(rep_mismatch.acceptance)
            self.assertEqual(rep_mismatch.unexpected_vacuous_tables, ["quiet_live_tbl"])

            # D. CR r8 F1 on live PG16: Tuesday 2026-12-15 checks Friday 2026-12-11 row;
            #    deleting 2026-12-11 from PG triggers diff & acceptance=False; broken holiday KV fails closed!
            sqlite_conn.execute(
                "INSERT INTO multi_type_parity (id, signal_date, symbol, qty, score, label_text, payload_json, raw_blob, updated_at, event_ts) "
                "VALUES (99, '2026-12-11', '2330', 10, 1.5, 'fri', '{}', X'01', '2026-12-14 07:20:00', '2026-12-14T07:20:00Z')"
            )
            sqlite_conn.commit()
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."multi_type_parity" '
                    "(id, signal_date, symbol, qty, score, label_text, payload_json, raw_blob, updated_at, event_ts) "
                    "VALUES (99, '2026-12-11', '2330', 10, 1.5, 'fri', '{}', %s, '2026-12-14 07:20:00', '2026-12-14T07:20:00+00:00')",
                    (b"\x01",),
                )
            pg_conn.commit()
            mt_only = [s for s in all_specs if s.name == "multi_type_parity"]
            rep_tue_ok = parity.run_parity(
                table_specs=mt_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r9-f1-tue-ok",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=lambda _k: None,
            )
            self.assertEqual(rep_tue_ok.status, "ok")
            self.assertTrue(rep_tue_ok.acceptance)

            with pg_conn.cursor() as cur:
                cur.execute(f'DELETE FROM "{self.learning_schema}"."multi_type_parity" WHERE id = 99')
            pg_conn.commit()
            rep_tue_diff = parity.run_parity(
                table_specs=mt_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r9-f1-tue-diff",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=lambda _k: None,
            )
            self.assertEqual(rep_tue_diff.status, "diff")
            self.assertFalse(rep_tue_diff.acceptance)

            def _kv_err(_k: str) -> str | None:
                raise RuntimeError("kv_unavailable")

            rep_kv_fail = parity.run_parity(
                table_specs=mt_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r9-f1-kv-fail",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=_kv_err,
            )
            self.assertEqual(rep_kv_fail.status, "error")
            self.assertEqual(rep_kv_fail.error_class, "holiday_kv_unavailable")
            self.assertFalse(rep_kv_fail.acceptance)

            # E. SPEC 12/23 Appendix (CR r10 F1) on live PG16: After `live-r9-f1-tue-diff` wrote `status='diff'`
            #    for `multi_type_parity` on `2026-12-15`, reconciling PG back to identical and rerunning `2026-12-15`
            #    MUST STILL return `status='diff'`, `acceptance=False`, `diff_tables=['multi_type_parity']`!
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'INSERT INTO "{self.learning_schema}"."multi_type_parity" '
                    "(id, signal_date, symbol, qty, score, label_text, payload_json, raw_blob, updated_at, event_ts) "
                    "VALUES (99, '2026-12-11', '2330', 10, 1.5, 'fri', '{}', %s, '2026-12-14 07:20:00', '2026-12-14T07:20:00+00:00')",
                    (b"\x01",),
                )
            pg_conn.commit()
            rep_tue_reconciled_rerun = parity.run_parity(
                table_specs=mt_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r11-f1-sticky-diff-rerun",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=lambda _k: None,
            )
            self.assertEqual(rep_tue_reconciled_rerun.status, "diff")
            self.assertEqual(rep_tue_reconciled_rerun.error_class, "parity_diff_detected")
            self.assertFalse(rep_tue_reconciled_rerun.acceptance)
            self.assertIn("multi_type_parity", rep_tue_reconciled_rerun.diff_tables)

            # F. CR r11 S1 + F1 on live PG16:
            #    1) write_parity_run_row upsert with same run_id NEVER downgrades `status='diff'` to `'ok'`.
            #    2) Same-table L1 diff + L2 429 flushes diff immediately so reconcile + rerun stays `diff`!
            parity.write_parity_run_row(
                pg_conn,
                parity.LayerResult(
                    run_id="live-r12-s1-same-id",
                    run_date="2026-12-21",
                    table_name="multi_type_parity",
                    level="L1",
                    status="diff",
                    diff_count=3,
                    metrics={"origin": "diff"},
                ),
                mirror_schema=self.mirror_schema,
            )
            parity.write_parity_run_row(
                pg_conn,
                parity.LayerResult(
                    run_id="live-r12-s1-same-id",
                    run_date="2026-12-21",
                    table_name="multi_type_parity",
                    level="L1",
                    status="ok",
                    diff_count=0,
                    metrics={"origin": "downgrade_attempt"},
                ),
                mirror_schema=self.mirror_schema,
            )
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'SELECT status, diff_count FROM "{self.mirror_schema}"."parity_runs_v1" '
                    "WHERE run_id = %s AND table_name = %s AND level = 'L1'",
                    ("live-r12-s1-same-id", "multi_type_parity"),
                )
                row_s1 = cur.fetchone()
            self.assertEqual(row_s1, ("diff", 3))

            # Clean 2026-12-21 and verify same-table L1 diff + L2 429 stays diff on live PG16
            # (row id=2 has signal_date='2026-12-18', inside 2026-12-21's daily window)
            with pg_conn.cursor() as cur:
                cur.execute(f'DELETE FROM "{self.mirror_schema}"."parity_runs_v1" WHERE run_date = %s', ("2026-12-21",))
                cur.execute(f'UPDATE "{self.learning_schema}"."multi_type_parity" SET score = 9999.5 WHERE id = 2')
            pg_conn.commit()

            class _LiveFailL2_429(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Any) -> parity.D1QueryResult:
                    if "ORDER BY" in sql and "LIMIT ?" in sql:
                        raise parity.D1RateLimit429Error("d1_http_429_rate_limited")
                    return super().query(sql, params)

            rep_l2_429 = parity.run_parity(
                table_specs=mt_only,
                d1_reader=_LiveFailL2_429(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r12-f1-429-1",
                run_date="2026-12-21",
                now_utc=datetime(2026, 12, 21, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=lambda _k: None,
            )
            self.assertEqual(rep_l2_429.status, "rate_limited")
            self.assertFalse(rep_l2_429.acceptance)

            # Reconcile score back and rerun on same run_date -> MUST stay diff!
            orig_score = sqlite_conn.execute("SELECT score FROM multi_type_parity WHERE id = 2").fetchone()[0]
            with pg_conn.cursor() as cur:
                cur.execute(
                    f'UPDATE "{self.learning_schema}"."multi_type_parity" SET score = %s WHERE id = 2',
                    (orig_score,),
                )
            pg_conn.commit()
            rep_l2_rerun = parity.run_parity(
                table_specs=mt_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(sqlite_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="live-r12-f1-429-2",
                run_date="2026-12-21",
                now_utc=datetime(2026, 12, 21, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema=self.learning_schema,
                mirror_schema=self.mirror_schema,
                read_holiday_kv=lambda _k: None,
            )
            self.assertEqual(rep_l2_rerun.status, "diff")
            self.assertFalse(rep_l2_rerun.acceptance)
            self.assertIn("multi_type_parity", rep_l2_rerun.diff_tables)
        finally:
            sqlite_conn.close()
            self._cleanup_pg_schemas(pg_conn)


if __name__ == "__main__":
    unittest.main()
