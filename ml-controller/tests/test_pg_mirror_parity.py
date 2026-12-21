"""Offline unit & SQLite EXPLAIN-gate tests for Cloud SQL Stage 1 S1-5 (board#789 / #581).

Runs in GitHub CI controller shards without requiring a live PostgreSQL server or psycopg.
Live PostgreSQL 16 dual-engine tests live in `scripts/cloudsql/tests/test_pg_mirror_parity_live.py`
(`@pytest.mark.live_pg`, fail-closed when `CLOUDSQL_TEST_PG_DSN` is unset).

Covers:
  - L0, L1, L2 daily parity within bounded 3-day indexed change windows
  - Mutation detection: 1 cell, 1 row (missing / extra), 1 NaN (replacing float or NULL)
  - Wei Q2 clock tolerance: 1.9s passes, 2.0s passes, 2.1s fails (L1, L2, weekly)
  - Canonical cross-engine checksum equivalence (NULL / float / -0.0 / NaN / Inf / Unicode / JSON / timestamp / BYTEA)
  - Weekly mode: exact COUNT + <200k full-table keyset checksum + >=200k checksum skip + Saturday maintenance window
  - Real `worker/domain-schemas/learning.sql` EXPLAIN QUERY PLAN gate (0 SCAN across all daily L0/L1/L2 queries)
  - Hard gates: 7429 immediate stop, >=5s slow-query 60s cooldown, rows_read circuit breaker
  - SECURITY_REVIEW §10-8 wording guard & S-F sentinel log hygiene test
  - Router entrypoint `parity.run(payload)` contract
"""
from __future__ import annotations

from datetime import datetime, timezone
import io
import json
import logging
import math
from pathlib import Path
import re
import sqlite3
import sys
import unittest
from typing import Any, Sequence

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = ML_CONTROLLER_DIR.parent
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from pg_mirror import catchup as pg_catchup  # noqa: E402
from pg_mirror import d1_reader as pg_d1_reader  # noqa: E402
from pg_mirror import parity  # noqa: E402

LEARNING_SCHEMA_SQL_PATH = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"
PARITY_SOURCE_PATH = ML_CONTROLLER_DIR / "pg_mirror" / "parity.py"


class _PgShimCursor:
    """Lightweight PG-dialect cursor backed by SQLite + NaN overlay for offline CI tests.

    Translates the narrow subset of PG SQL emitted by `parity.py` (`%s`, `"schema"."tbl"`,
    `COLLATE "C"`, `octet_length`, `COUNT(DISTINCT (a, b))`, and `'NaN'::double precision`
    / `'Infinity'::double precision`) while preserving real Python `float('nan')` cell values
    so NaN mutation paths are tested end-to-end even without a local PG binary.
    """

    def __init__(self, shim: _PgShimConnection) -> None:
        self._shim = shim
        self.description: list[tuple[Any, ...]] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self._idx = 0

    def __enter__(self) -> _PgShimCursor:
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def _translate_sql(self, sql: str) -> str:
        s = sql
        # Strip schema prefix `"learning"."tbl"` / `"pg_mirror"."tbl"` -> `"tbl"`
        s = re.sub(r'"[A-Za-z_][A-Za-z0-9_]*"\.("[A-Za-z_][A-Za-z0-9_]*")', r"\1", s)
        s = s.replace('COLLATE "C"', "COLLATE BINARY")
        s = s.replace("octet_length(", "length(")
        # Composite distinct: COUNT(DISTINCT ("a", "b")) -> COUNT(DISTINCT json_array("a", "b"))
        s = re.sub(
            r"COUNT\s*\(\s*DISTINCT\s*\(([^()]+)\)\s*\)",
            r"COUNT(DISTINCT json_array(\1))",
            s,
        )
        # Translate PG NaN / Inf checks to SQLite sentinel strings stored in the shim DB
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*=\s*\'NaN\'::double precision',
            r"(\1 = '__PG_NAN__')",
            s,
        )
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*<>\s*\'NaN\'::double precision',
            r"(\1 <> '__PG_NAN__')",
            s,
        )
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*=\s*\'Infinity\'::double precision',
            r"(\1 = '__PG_POS_INF__')",
            s,
        )
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*<>\s*\'Infinity\'::double precision',
            r"(\1 <> '__PG_POS_INF__')",
            s,
        )
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*=\s*\'-Infinity\'::double precision',
            r"(\1 = '__PG_NEG_INF__')",
            s,
        )
        s = re.sub(
            r'("[A-Za-z_][A-Za-z0-9_]*")\s*<>\s*\'-Infinity\'::double precision',
            r"(\1 <> '__PG_NEG_INF__')",
            s,
        )
        s = s.replace("%s", "?")
        return s

    @staticmethod
    def _decode_val(val: Any) -> Any:
        if val == "__PG_NAN__":
            return float("nan")
        if val == "__PG_POS_INF__":
            return float("inf")
        if val == "__PG_NEG_INF__":
            return float("-inf")
        return val

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        if self._shim.fail_with is not None:
            raise self._shim.fail_with
        tsql = self._translate_sql(sql)
        cur = self._shim.conn.execute(tsql, tuple(params))
        self.description = list(cur.description) if cur.description else None
        if cur.description is not None:
            self._rows = [tuple(self._decode_val(v) for v in row) for row in cur.fetchall()]
        else:
            self._rows = []
        self._idx = 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        rem = self._rows[self._idx :]
        self._idx = len(self._rows)
        return rem

    def fetchmany(self, size: int = 100) -> list[tuple[Any, ...]]:
        end = min(len(self._rows), self._idx + size)
        chunk = self._rows[self._idx : end]
        self._idx = end
        return chunk

    def fetchone(self) -> tuple[Any, ...] | None:
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row


class _PgShimConnection:
    """In-memory SQLite-backed PG connection shim for offline CI unit tests."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self.fail_with: Exception | None = None
        self.closed = False

    def cursor(self) -> _PgShimCursor:
        return _PgShimCursor(self)

    def commit(self) -> None:
        self.conn.commit()

    def rollback(self) -> None:
        self.conn.rollback()

    def close(self) -> None:
        self.closed = True


def _create_mirror_tables(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS parity_runs_v1 (
          run_id TEXT NOT NULL,
          run_date TEXT NOT NULL,
          table_name TEXT NOT NULL,
          level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
          metrics_json TEXT NOT NULL,
          diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
          status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
          PRIMARY KEY (run_id, table_name, level)
        );
        CREATE TABLE IF NOT EXISTS reconcile_queue_v1 (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          table_name TEXT NOT NULL,
          key_json TEXT,
          reason TEXT NOT NULL,
          enqueued_at TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'pending'
        );
        """
    )


def _create_sample_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    _create_mirror_tables(conn)
    conn.executescript(
        """
        CREATE TABLE predictions (
          id INTEGER PRIMARY KEY,
          prediction_date TEXT NOT NULL,
          symbol TEXT NOT NULL,
          score REAL,
          payload_json TEXT,
          raw_blob BLOB,
          updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
        CREATE INDEX idx_predictions_date ON predictions(prediction_date);

        CREATE TABLE composite_labels (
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
    rows = [
        # Old row outside 3-day window (2026-12-10 < 2026-12-17)
        (1, "2026-12-10", "2330", 0.51, '{"k":"old"}', b"\x00\x01", "2026-12-10 05:00:00"),
        # Window rows (run_date=2026-12-20, 3-day cutoff=2026-12-17)
        (2, "2026-12-18", "2330", 1.25, '{"name":"台積電","ok":true}', b"\xde\xad", "2026-12-18 05:00:00"),
        (3, "2026-12-19", "2317", -0.0, '{"arr":[1,2,null]}', None, "2026-12-19 05:00:00"),
        (4, "2026-12-20", "2454", None, "", b"", "2026-12-20 05:00:00"),
        (5, "2026-12-20", "0050", 3.141592653589793, "line1\nline2|pipe", b"\xff", "2026-12-20 05:00:00"),
    ]
    conn.executemany(
        "INSERT INTO predictions(id, prediction_date, symbol, score, payload_json, raw_blob, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        rows,
    )
    comp_rows = [
        ("2026-12-10", "2330", "run_old", 0.01, "old", "2026-12-10 05:00:00"),
        ("2026-12-19", "2330", "run_1", 0.1234, "alpha", "2026-12-19 05:00:00"),
        ("2026-12-20", "2317", "run_1", None, "beta 🚀", "2026-12-20 05:00:00"),
    ]
    conn.executemany(
        "INSERT INTO composite_labels(signal_date, symbol, producer_run_id, ret_5d, note, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        comp_rows,
    )
    conn.commit()
    return conn


class TestPgMirrorParityDailyAndMutations(unittest.TestCase):
    def setUp(self) -> None:
        self.d1_conn = _create_sample_db()
        self.pg_raw = _create_sample_db()
        self.pg_conn = _PgShimConnection(self.pg_raw)
        self.d1_reader = pg_d1_reader.SqliteLearningD1Reader(self.d1_conn)
        self.now_utc = datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc)
        self.specs = parity.discover_table_specs_from_sqlite(
            self.d1_conn,
            overrides={},
            tables=["predictions", "composite_labels"],
            daily_window_days=3,
        )

    def tearDown(self) -> None:
        self.d1_conn.close()
        self.pg_raw.close()

    def test_daily_l0_l1_l2_all_match_and_writes_parity_runs_v1(self) -> None:
        report = parity.run_parity(
            table_specs=self.specs,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-clean-1",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(report.status, "ok")
        self.assertEqual(report.diff_count, 0)
        self.assertEqual(report.tables_checked, 2)
        self.assertEqual(report.reconcile_enqueued, 0)
        self.assertGreater(report.explain_plans_verified, 0)

        # Verify parity_runs_v1 has L0, L1, L2 for each table (6 rows total)
        rows = self.pg_raw.execute(
            "SELECT table_name, level, diff_count, status FROM parity_runs_v1 WHERE run_id=? ORDER BY table_name, level",
            ("run-clean-1",),
        ).fetchall()
        self.assertEqual(
            rows,
            [
                ("composite_labels", "L0", 0, "ok"),
                ("composite_labels", "L1", 0, "ok"),
                ("composite_labels", "L2", 0, "ok"),
                ("predictions", "L0", 0, "ok"),
                ("predictions", "L1", 0, "ok"),
                ("predictions", "L2", 0, "ok"),
            ],
        )
        # Verify window excluded old 2026-12-10 row: predictions window has 4 rows, composite_labels has 2 rows
        l0_by_tbl = {r.table_name: r for r in report.results if r.level == "L0"}
        self.assertEqual(l0_by_tbl["predictions"].metrics["d1_count"], 4)
        self.assertEqual(l0_by_tbl["composite_labels"].metrics["d1_count"], 2)

    def test_mutate_1_cell_in_pg_detected_by_l1_l2_and_enqueued(self) -> None:
        self.pg_raw.execute("UPDATE predictions SET score = 9.99 WHERE id = 2")
        self.pg_raw.commit()

        report = parity.run_parity(
            table_specs=[s for s in self.specs if s.name == "predictions"],
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-cell-mut",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(report.status, "diff")
        self.assertEqual(report.error_class, "parity_diff_detected")
        by_lvl = {r.level: r for r in report.results}
        self.assertEqual(by_lvl["L0"].status, "ok")
        self.assertEqual(by_lvl["L1"].status, "diff")
        self.assertEqual(by_lvl["L2"].status, "diff")
        self.assertGreaterEqual(by_lvl["L2"].metrics["cell_diff_count"], 1)

        qrows = self.pg_raw.execute("SELECT table_name, key_json, reason, state FROM reconcile_queue_v1").fetchall()
        self.assertEqual(len(qrows), 1)
        self.assertEqual(qrows[0][0], "predictions")
        self.assertEqual(json.loads(qrows[0][1]), {"id": 2})
        self.assertEqual(qrows[0][3], "pending")

    def test_mutate_1_row_deleted_and_extra_in_pg_detected(self) -> None:
        # Case A: 1 row missing in PG
        self.pg_raw.execute("DELETE FROM predictions WHERE id = 3")
        self.pg_raw.commit()
        rep_del = parity.run_parity(
            table_specs=[s for s in self.specs if s.name == "predictions"],
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-del-row",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_del.status, "diff")
        by_lvl = {r.level: r for r in rep_del.results}
        self.assertEqual(by_lvl["L0"].status, "diff")
        self.assertEqual(by_lvl["L0"].metrics["count_delta"], 1)
        self.assertEqual(by_lvl["L1"].status, "diff")
        self.assertEqual(by_lvl["L2"].status, "diff")
        self.assertEqual(by_lvl["L2"].metrics["missing_in_pg"], 1)

        # Case B: 1 extra row in PG
        pg_raw2 = _create_sample_db()
        pg_raw2.execute(
            "INSERT INTO predictions(id, prediction_date, symbol, score, payload_json, raw_blob, updated_at) "
            "VALUES (99, '2026-12-20', '9999', 0.42, '{}', NULL, '2026-12-20 05:00:00')"
        )
        pg_raw2.commit()
        rep_add = parity.run_parity(
            table_specs=[s for s in self.specs if s.name == "predictions"],
            d1_reader=self.d1_reader,
            pg_conn=_PgShimConnection(pg_raw2),
            mode="daily",
            run_id="run-extra-row",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_add.status, "diff")
        by_lvl2 = {r.level: r for r in rep_add.results}
        self.assertEqual(by_lvl2["L0"].status, "diff")
        self.assertEqual(by_lvl2["L2"].metrics["extra_in_pg"], 1)
        qrows = pg_raw2.execute("SELECT key_json, reason FROM reconcile_queue_v1").fetchall()
        self.assertEqual(json.loads(qrows[0][0]), {"id": 99})
        self.assertEqual(qrows[0][1], "parity_L2_extra_in_pg")
        pg_raw2.close()

    def test_mutate_1_nan_in_pg_replacing_float_or_null_detected_by_l1_l2_and_weekly(self) -> None:
        # Subcase 1: PG replaces NULL (id=4) with NaN -> SQLite has NULL, PG has NaN!
        self.pg_raw.execute("UPDATE predictions SET score = '__PG_NAN__' WHERE id = 4")
        self.pg_raw.commit()

        pred_spec = [s for s in self.specs if s.name == "predictions"]
        rep_daily = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-nan-null",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_daily.status, "diff")
        by_lvl = {r.level: r for r in rep_daily.results}
        self.assertEqual(by_lvl["L1"].status, "diff")
        l1_metrics = by_lvl["L1"].metrics["diff_summary"]
        self.assertTrue(any(d["column"] == "score" and d["metric"] == "nan" and d["pg"] == 1 for d in l1_metrics))
        self.assertEqual(by_lvl["L2"].status, "diff")
        self.assertEqual(by_lvl["L2"].metrics["reason_counts"].get("nan_mismatch"), 1)

        rep_weekly = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="weekly",
            run_id="run-nan-weekly",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_weekly.status, "diff")
        self.assertFalse(rep_weekly.results[0].metrics["checksum_match"])

        # Subcase 2: PG replaces finite float (id=2) with NaN
        pg_raw2 = _create_sample_db()
        pg_raw2.execute("UPDATE predictions SET score = '__PG_NAN__' WHERE id = 2")
        pg_raw2.commit()
        rep_daily2 = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=_PgShimConnection(pg_raw2),
            mode="daily",
            run_id="run-nan-float",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_daily2.status, "diff")
        by_lvl2 = {r.level: r for r in rep_daily2.results}
        self.assertEqual(by_lvl2["L1"].status, "diff")
        self.assertEqual(by_lvl2["L2"].metrics["reason_counts"].get("nan_mismatch"), 1)
        pg_raw2.close()

    def test_clock_tolerance_q2_1_9s_pass_2_0s_pass_2_1s_fail(self) -> None:
        # Direct unit boundary checks
        ok_19, delta_19, reason_19 = parity.compare_clock_values("2026-12-20 05:00:00", "2026-12-20 05:00:01.900000")
        self.assertTrue(ok_19)
        self.assertAlmostEqual(delta_19 or 0.0, 1.9, places=6)
        self.assertIsNone(reason_19)

        ok_20, delta_20, reason_20 = parity.compare_clock_values(
            "2026-12-20 05:00:00", datetime(2026, 12, 20, 5, 0, 2, tzinfo=timezone.utc)
        )
        self.assertTrue(ok_20)
        self.assertAlmostEqual(delta_20 or 0.0, 2.0, places=6)
        self.assertIsNone(reason_20)

        ok_21, delta_21, reason_21 = parity.compare_clock_values("2026-12-20 05:00:00", "2026-12-20T05:00:02.100Z")
        self.assertFalse(ok_21)
        self.assertAlmostEqual(delta_21 or 0.0, 2.1, places=6)
        self.assertEqual(reason_21, "clock_delta_exceeded")

        pred_spec = [s for s in self.specs if s.name == "predictions"]

        # End-to-end daily + weekly with 1.9s clock skew -> PASS
        self.pg_raw.execute("UPDATE predictions SET updated_at = '2026-12-20 05:00:01.900' WHERE id = 5")
        self.pg_raw.commit()
        rep_19 = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-clock-19",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_19.status, "ok")
        self.assertEqual(rep_19.diff_count, 0)

        rep_19_w = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="weekly",
            run_id="run-clock-19-w",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_19_w.status, "ok")
        self.assertTrue(rep_19_w.results[0].metrics["business_checksum_match"])
        self.assertTrue(rep_19_w.results[0].metrics["checksum_match"])

        # End-to-end daily + weekly with 2.1s clock skew -> FAIL
        self.pg_raw.execute("UPDATE predictions SET updated_at = '2026-12-20 05:00:02.100' WHERE id = 5")
        self.pg_raw.commit()
        rep_21 = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="daily",
            run_id="run-clock-21",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_21.status, "diff")
        by_lvl = {r.level: r for r in rep_21.results}
        self.assertEqual(by_lvl["L1"].status, "diff")
        self.assertEqual(by_lvl["L2"].status, "diff")
        self.assertEqual(by_lvl["L2"].metrics["reason_counts"].get("clock_delta_exceeded"), 1)

        rep_21_w = parity.run_parity(
            table_specs=pred_spec,
            d1_reader=self.d1_reader,
            pg_conn=self.pg_conn,
            mode="weekly",
            run_id="run-clock-21-w",
            run_date="2026-12-20",
            now_utc=self.now_utc,
        )
        self.assertEqual(rep_21_w.status, "diff")
        self.assertFalse(rep_21_w.results[0].metrics["checksum_match"])
        self.assertEqual(rep_21_w.results[0].metrics["clock_exceeded_count"], 1)


class TestPgMirrorParityWeeklyAndChecksum(unittest.TestCase):
    def test_canonical_cell_bytes_equivalence_and_distinction(self) -> None:
        c_float = parity.ColumnSpec("x", "DOUBLE PRECISION")
        c_int = parity.ColumnSpec("i", "BIGINT")
        c_txt = parity.ColumnSpec("t", "TEXT")
        c_jsonb = parity.ColumnSpec("j", "JSONB")
        c_ts = parity.ColumnSpec("ts", "TIMESTAMPTZ", is_clock=True)
        c_blob = parity.ColumnSpec("b", "BYTEA")

        # SQLite int 1 in REAL column == PG float 1.0; -0.0 == +0.0
        self.assertEqual(parity.canonicalize_cell_bytes(1, c_float), parity.canonicalize_cell_bytes(1.0, c_float))
        self.assertEqual(parity.canonicalize_cell_bytes(-0.0, c_float), parity.canonicalize_cell_bytes(0.0, c_float))
        # NULL != NaN != "" != 0.0
        self.assertNotEqual(parity.canonicalize_cell_bytes(None, c_float), parity.canonicalize_cell_bytes(float("nan"), c_float))
        self.assertNotEqual(parity.canonicalize_cell_bytes(None, c_txt), parity.canonicalize_cell_bytes("", c_txt))
        self.assertNotEqual(parity.canonicalize_cell_bytes(float("inf"), c_float), parity.canonicalize_cell_bytes(float("-inf"), c_float))
        # Delimiter collision immunity in TEXT
        self.assertNotEqual(
            parity.canonicalize_cell_bytes("a|b", c_txt) + parity.canonicalize_cell_bytes("c", c_txt),
            parity.canonicalize_cell_bytes("a", c_txt) + parity.canonicalize_cell_bytes("b|c", c_txt),
        )
        # JSONB canonicalization across dict vs unsorted JSON string
        self.assertEqual(
            parity.canonicalize_cell_bytes('{"b":1,"a":"台積電"}', c_jsonb),
            parity.canonicalize_cell_bytes({"a": "台積電", "b": 1}, c_jsonb),
        )
        # Timestamp string vs UTC datetime
        self.assertEqual(
            parity.canonicalize_cell_bytes("2026-12-20 05:00:00", c_ts),
            parity.canonicalize_cell_bytes(datetime(2026, 12, 20, 5, 0, 0, tzinfo=timezone.utc), c_ts),
        )
        # Bool vs int & bytes vs memoryview
        self.assertEqual(parity.canonicalize_cell_bytes(True, c_int), parity.canonicalize_cell_bytes(1, c_int))
        self.assertEqual(parity.canonicalize_cell_bytes(b"\x01\xff", c_blob), parity.canonicalize_cell_bytes(memoryview(b"\x01\xff"), c_blob))

    def test_weekly_keyset_pagination_and_200k_threshold(self) -> None:
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            d1_reader = parity.GuardedD1Reader(pg_d1_reader.SqliteLearningD1Reader(d1_conn), max_rows_read_per_run=100_000)
            pg_conn = _PgShimConnection(pg_raw)
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides={}, tables=["predictions", "composite_labels"])

            # Verify multi-page keyset checksum (page_size=2 forces 3 pages on 5 rows) matches PG exactly!
            for spec in specs:
                d1_ck = parity.compute_sqlite_table_checksum(d1_reader, spec, page_size=2)
                pg_ck = parity.compute_pg_table_checksum(pg_conn, spec, page_size=2)
                self.assertEqual(d1_ck.row_count, pg_ck.row_count)
                self.assertEqual(d1_ck.checksum, pg_ck.checksum)
                self.assertEqual(d1_ck.business_checksum, pg_ck.business_checksum)

            # Table >= threshold skips checksum with explicit reason while still comparing exact COUNT
            pred_spec = [s for s in specs if s.name == "predictions"][0]
            res_skip = parity.run_table_weekly(
                pred_spec,
                d1_reader=d1_reader,
                pg_conn=pg_conn,
                run_id="wk-skip",
                run_date="2026-12-26",
                weekly_checksum_max_rows=5,  # 5 rows is NOT < 5
            )
            self.assertEqual(res_skip.status, "ok")
            self.assertFalse(res_skip.metrics["checksum_eligible"])
            self.assertEqual(res_skip.metrics["checksum_skipped_reason"], "row_count_ge_200k")
            self.assertEqual(res_skip.metrics["d1_count"], 5)
            self.assertEqual(res_skip.metrics["pg_count"], 5)

            # Row order sensitivity: permuting rows changes canonical checksum
            rows_a = [
                {"id": 1, "symbol": "2330"},
                {"id": 2, "symbol": "2317"},
            ]
            rows_b = list(reversed(rows_a))
            mini_spec = parity.TableParitySpec(
                name="mini",
                columns=(parity.ColumnSpec("id", "BIGINT", is_pk=True, pk_pos=1), parity.ColumnSpec("symbol", "TEXT")),
                pk_columns=("id",),
            )
            ck_a = parity._stream_checksum_from_rows(mini_spec, rows_a, engine="sqlite")
            ck_b = parity._stream_checksum_from_rows(mini_spec, rows_b, engine="pg")
            self.assertNotEqual(ck_a.checksum, ck_b.checksum)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_saturday_maintenance_window_guard(self) -> None:
        # 2026-12-26 is Saturday. 03:30 UTC == 11:30 TW (inside 11:00-13:00 TW)
        sat_in = datetime(2026, 12, 26, 3, 30, 0, tzinfo=timezone.utc)
        sat_before = datetime(2026, 12, 26, 2, 59, 0, tzinfo=timezone.utc)
        sat_after = datetime(2026, 12, 26, 5, 0, 0, tzinfo=timezone.utc)
        sun_same = datetime(2026, 12, 27, 3, 30, 0, tzinfo=timezone.utc)
        self.assertTrue(parity.is_saturday_maintenance_window(sat_in))
        self.assertFalse(parity.is_saturday_maintenance_window(sat_before))
        self.assertFalse(parity.is_saturday_maintenance_window(sat_after))
        self.assertFalse(parity.is_saturday_maintenance_window(sun_same))

        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            # CR r2 S1: weekly mode defaults to enforcing Saturday maintenance window even when omitted!
            rep = parity.run_parity(
                table_specs=[],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_date="2026-12-26",
                now_utc=sat_in,
            )
            self.assertEqual(rep.status, "stopped")
            self.assertEqual(rep.error_class, "saturday_maintenance_window")

            rep_router = parity.run(
                {"mode": "weekly", "run_date": "2026-12-26"},
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=[],
                now_utc=sat_in,
            )
            self.assertEqual(rep_router["status"], "stopped")
            self.assertEqual(rep_router["error_class"], "saturday_maintenance_window")
        finally:
            d1_conn.close()
            pg_raw.close()


class TestExplainGateAndRealLearningSchema(unittest.TestCase):
    def test_explain_gate_zero_scan_on_real_learning_schema_tables(self) -> None:
        """Load real worker/domain-schemas/learning.sql and verify 0 SCAN on L0/L1/L2."""
        self.assertTrue(LEARNING_SCHEMA_SQL_PATH.is_file(), f"Missing {LEARNING_SCHEMA_SQL_PATH}")
        schema_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")

        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            d1_conn.executescript(schema_sql)
            pg_raw.executescript(schema_sql)
            _create_mirror_tables(pg_raw)

            # Representative S1-0 override definitions covering EVERY window_mode
            overrides = {
                "predictions": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback",
                    "window_column": "prediction_date",
                    "window_days": 35,
                },
                "strategy_decision_log": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback",
                    "window_column": "date",
                    "window_days": 45,
                },
                "strategy_label_matrix_v4": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback",
                    "window_column": "signal_date",
                    "window_days": 14,
                },
                "selection_reference_snapshots_v1": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback",
                    "window_column": "signal_date",
                    "window_days": 14,
                },
                "canonical_selection_labels_v4": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback",
                    "window_column": "signal_date",
                    "window_days": 35,
                },
                "meta_shadow_decisions": {
                    "catchup_class": "full",
                    "window_mode": "date_lookback_dual_partial_index",
                    "window_column": "business_date",
                    "window_days": 35,
                },
                "price_horizon_label_rejections_v2": {
                    "catchup_class": "full",
                    "window_mode": "horizon_date_lookback",
                    "window_column": "price_date",
                    "window_days": 35,
                },
                "active8_oof_predictions": {
                    "catchup_class": "full",
                    "window_mode": "cohort_keyrange",
                    "window_column": "cohort_id",
                    "window_days": None,
                },
                "l4_opb_arm_replay_retry_v1": {
                    "catchup_class": "full",
                    "window_mode": "timestamp_lookback",
                    "window_column": "last_attempt_at",
                    "window_days": 14,
                },
            }

            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=overrides,
                tables=list(overrides.keys()),
                cohort_ids_by_table={"active8_oof_predictions": ["2026-12"]},
                daily_window_days=3,
            )
            self.assertEqual(len(specs), len(overrides))

            # Every single daily L0/L1/L2 query MUST pass GuardedD1Reader's strict EXPLAIN gate (0 SCAN)!
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="real-schema-explain-gate",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "ok")
            self.assertEqual(rep.tables_checked, len(overrides))
            self.assertEqual(rep.tables_skipped, 0)
            self.assertGreaterEqual(rep.explain_plans_verified, len(overrides) * 3)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_explain_gate_rejects_unindexed_scan_with_exit_4(self) -> None:
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            # Force a bogus window on an unindexed column (`symbol`) -> SQLite plans SCAN -> MUST fail closed!
            bad_spec = parity.TableParitySpec(
                name="predictions",
                columns=(
                    parity.ColumnSpec("id", "BIGINT", is_pk=True, pk_pos=1),
                    parity.ColumnSpec("symbol", "TEXT"),
                ),
                pk_columns=("id",),
                window=parity.WindowSpec(mode="date_lookback", column="symbol", window_days=3),
                estimated_rows=500_000,
                allow_small_table_scan=False,
            )
            rep = parity.run_parity(
                table_specs=[bad_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="bad-scan-test",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "stopped")
            self.assertEqual(rep.error_class, "explain_scan_rejected")
            self.assertEqual(rep.exit_code, parity.EXIT_EXPLAIN_FAILED)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_small_table_allows_full_l0_while_large_unindexed_table_skips(self) -> None:
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            ddl = """
            CREATE TABLE tiny_cfg (k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE huge_unindexed (k TEXT PRIMARY KEY, v TEXT);
            """
            d1_conn.executescript(ddl)
            pg_raw.executescript(ddl)
            _create_mirror_tables(pg_raw)
            d1_conn.execute("INSERT INTO tiny_cfg VALUES ('a', '1')")
            pg_raw.execute("INSERT INTO tiny_cfg VALUES ('a', '1')")
            d1_conn.commit()
            pg_raw.commit()

            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides={},
                estimated_rows_by_table={"tiny_cfg": 100, "huge_unindexed": 500_000},
                tables=["tiny_cfg", "huge_unindexed"],
            )
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="small-vs-large",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "ok")
            self.assertEqual(rep.tables_checked, 1)
            self.assertEqual(rep.tables_skipped, 1)
            by_tbl_lvl = {(r.table_name, r.level): r for r in rep.results}
            self.assertEqual(by_tbl_lvl[("tiny_cfg", "L0")].status, "ok")
            self.assertEqual(by_tbl_lvl[("huge_unindexed", "L0")].status, "skipped")
        finally:
            d1_conn.close()
            pg_raw.close()


class TestHardGatesComplianceAndRouterContract(unittest.TestCase):
    def test_7429_overload_stops_immediately_without_retry(self) -> None:
        calls = 0

        class _OverloadReader:
            def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
                return [{"detail": "SEARCH predictions USING INDEX idx_predictions_date (prediction_date>?)"}]

            def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                nonlocal calls
                calls += 1
                raise RuntimeError("D1 DB is overloaded (code 7429)")

        pg_raw = _create_sample_db()
        try:
            spec = parity.TableParitySpec(
                name="predictions",
                columns=(parity.ColumnSpec("id", "BIGINT", is_pk=True, pk_pos=1), parity.ColumnSpec("prediction_date", "TEXT")),
                pk_columns=("id",),
                window=parity.WindowSpec(mode="date_lookback", column="prediction_date", window_days=3),
            )
            rep = parity.run_parity(
                table_specs=[spec],
                d1_reader=_OverloadReader(),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
            )
            self.assertEqual(rep.status, "stopped")
            self.assertEqual(rep.error_class, "d1_overload_7429")
            self.assertEqual(rep.exit_code, parity.EXIT_OVERLOAD_7429)
            self.assertEqual(calls, 1)
        finally:
            pg_raw.close()

    def test_slow_query_cooldown_and_rows_read_circuit_breaker(self) -> None:
        sleeps: list[float] = []

        class _SlowOkReader:
            def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
                return [{"detail": "SEARCH predictions USING INDEX idx_predictions_date (prediction_date>?)"}]

            def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                return parity.D1QueryResult(rows=[{"__row_count": 1}], rows_read=100, duration_sec=6.2)

        guarded_slow = parity.GuardedD1Reader(
            _SlowOkReader(),
            max_rows_read_per_run=400,
            slow_query_threshold_sec=5.0,
            slow_query_cooldown_sec=60.0,
            sleep_fn=sleeps.append,
        )
        res = guarded_slow.query_guarded_result(
            "SELECT COUNT(*) FROM predictions WHERE prediction_date >= ?",
            ("2026-12-17",),
            table_name="predictions",
            estimated_rows_read=0,
        )
        self.assertEqual(res.rows_read, 100)
        self.assertEqual(sleeps, [60.0])

        class _HeavyReader:
            def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
                return [{"detail": "SEARCH predictions USING INDEX idx_predictions_date (prediction_date>?)"}]

            def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                return parity.D1QueryResult(rows=[{"__row_count": 1}], rows_read=500, duration_sec=0.2)

        guarded_heavy = parity.GuardedD1Reader(
            _HeavyReader(),
            max_rows_read_per_run=400,
            slow_query_threshold_sec=5.0,
            slow_query_cooldown_sec=60.0,
            sleep_fn=sleeps.append,
        )
        with self.assertRaises(parity.RowsReadCircuitBreakerError) as ctx:
            guarded_heavy.query_guarded_result(
                "SELECT COUNT(*) FROM predictions WHERE prediction_date >= ?",
                ("2026-12-17",),
                table_name="predictions",
                estimated_rows_read=0,
            )
        self.assertEqual(ctx.exception.exit_code, parity.EXIT_ROWS_READ_BREAKER)
        self.assertEqual(ctx.exception.breaker_scope, "run_cap")

    def test_compliance_section_10_8_no_forbidden_recovery_claims(self) -> None:
        """SECURITY_REVIEW §10-8: source, logs, and report must NEVER claim parity recovers lost writes."""
        src = PARITY_SOURCE_PATH.read_text(encoding="utf-8")
        forbidden_patterns = (
            "parity 會補遺失",
            "parity會補遺失",
            "parity 會抓到所有遺失",
            "parity will recover lost",
            "parity recovers lost",
            "parity backfills lost",
        )
        lowered = src.lower()
        for phrase in forbidden_patterns:
            self.assertNotIn(phrase.lower(), lowered, f"Forbidden §10-8 phrase found in parity.py: {phrase}")

    def test_sf_sentinel_log_hygiene_never_leaks_cell_values_or_raw_pg_errors(self) -> None:
        """SECURITY_REVIEW S-F: sentinel cell value & raw error text must NEVER appear in logs or reports."""
        sentinel = "__SENTINEL_PARITY_9f3__"
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        d1_conn.execute("UPDATE predictions SET payload_json = ? WHERE id = 2", (f'{{"secret":"{sentinel}"}}',))
        pg_raw.execute("UPDATE predictions SET payload_json = ? WHERE id = 2", (f'{{"secret":"{sentinel}_MUTATED"}}',))
        d1_conn.commit()
        pg_raw.commit()

        log_buf = io.StringIO()
        handler = logging.StreamHandler(log_buf)
        parity_logger = logging.getLogger("pg_mirror.parity")
        old_level = parity_logger.level
        parity_logger.setLevel(logging.DEBUG)
        parity_logger.addHandler(handler)
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides={}, tables=["predictions"])
            pg_conn = _PgShimConnection(pg_raw)

            # Path 1: diff on sentinel cell value
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="sentinel-diff",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            rep_json = json.dumps(rep.to_dict(), ensure_ascii=False)
            self.assertNotIn(sentinel, rep_json)
            self.assertNotIn(sentinel, log_buf.getvalue())

            # Path 2: DB exception carrying sentinel + fake DSN string
            pg_conn.fail_with = RuntimeError(
                f"connection failed to host=db.internal user=secret detail={sentinel}"
            )
            rep_err = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_conn,
                mode="daily",
                run_id="sentinel-err",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                write_results=False,
            )
            self.assertEqual(rep_err.status, "error")
            self.assertNotIn(sentinel, json.dumps(rep_err.to_dict(), ensure_ascii=False))
            self.assertNotIn(sentinel, log_buf.getvalue())
            self.assertNotIn("db.internal", log_buf.getvalue())
        finally:
            parity_logger.removeHandler(handler)
            parity_logger.setLevel(old_level)
            d1_conn.close()
            pg_raw.close()

    def test_router_run_entrypoint_contract(self) -> None:
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides={}, tables=["predictions"])
            res = parity.run(
                {"trigger_id": "parity-daily-trig1", "domain": "learning", "mode": "daily", "run_date": "2026-12-20"},
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
            )
            self.assertEqual(res["status"], "ok")
            self.assertIsNone(res["error_class"])
            self.assertEqual(res["tables_checked"], 1)
            self.assertEqual(res["diff_count"], 0)
            self.assertGreater(res["rows_read"], 0)

            bad_mode = parity.run({"mode": "hourly"})
            self.assertEqual(bad_mode, {"status": "failed", "error_class": "invalid_mode"})

            bad_date = parity.run({"mode": "daily", "run_date": "2026/12/20"})
            self.assertEqual(bad_date, {"status": "failed", "error_class": "invalid_run_date"})
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR1FixesF1ToF4(unittest.TestCase):
    """Explicit regression & contract tests for CR r1 F1-F4 and CR r2 N1, N3, N5, §11/§12, S1, S3."""

    def test_n1_f1_shared_d1_reader_single_shot_7429_real_rows_read_and_no_hydrate(self) -> None:
        from unittest import mock
        from services import predictions_run_contract

        # N1 (§11-1): parity.py MUST share `#748` `pg_mirror.d1_reader` (zero duplicate reader/errors!)
        self.assertIs(parity.GuardedD1Reader, pg_d1_reader.GuardedD1Reader)
        self.assertIs(parity.RemoteLearningD1Reader, pg_d1_reader.RemoteLearningD1Reader)
        self.assertIs(parity.SqliteLearningD1Reader, pg_d1_reader.SqliteLearningD1Reader)
        self.assertIs(parity.ExplainGateError, pg_d1_reader.ExplainGateError)
        self.assertIs(parity.RowsReadCircuitBreakerError, pg_d1_reader.RowsReadCircuitBreakerError)
        self.assertIs(parity.D1OverloadStopError, pg_d1_reader.D1OverloadStopError)
        self.assertFalse(hasattr(parity, "CloudflareD1LearningReader"))
        self.assertFalse(hasattr(parity, "SqliteD1Reader"))

        class _FakeResp:
            def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
                self.status_code = status_code
                self._payload = payload
                self.text = json.dumps(payload)

            def json(self) -> dict[str, Any]:
                return self._payload

        # 1a. HTTP 429 / 7429 -> strictly 1 HTTP POST (0 retries!)
        http_calls = 0

        def _post_429(url: str, **kwargs: Any) -> _FakeResp:
            nonlocal http_calls
            http_calls += 1
            return _FakeResp(429, {"success": False, "errors": [{"code": 7429, "message": "D1 DB is overloaded"}]})

        reader_429 = pg_d1_reader.RemoteLearningD1Reader(
            account_id="acct-test",
            api_token="tok-test",
            database_id="db-learning-test",
            mode="parity",
            http_post=_post_429,
        )
        guarded_429 = pg_d1_reader.GuardedD1Reader(reader_429)
        with self.assertRaises(pg_d1_reader.D1OverloadStopError):
            guarded_429.query_guarded_result(
                "SELECT COUNT(*) FROM predictions WHERE prediction_date >= ?",
                ("2026-12-17",),
                table_name="predictions",
                estimated_rows_read=0,
            )
        self.assertEqual(http_calls, 1, "F1/N1: 429/7429 MUST stop after 1 HTTP attempt without retries")

        # 1b. Authoritative meta.rows_read = 1,500,000 on 1-row COUNT(*) trips B6 circuit breaker!
        def _post_heavy(url: str, *, json: dict[str, Any], **kwargs: Any) -> _FakeResp:
            sql = str(json.get("sql") or "")
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _FakeResp(
                    200,
                    {
                        "success": True,
                        "result": [
                            {
                                "success": True,
                                "results": [{"detail": "SEARCH predictions USING INDEX idx_predictions_date (prediction_date>?)"}],
                                "meta": {"rows_read": 0},
                            }
                        ],
                    },
                )
            return _FakeResp(
                200,
                {
                    "success": True,
                    "result": [{"success": True, "results": [{"__row_count": 42}], "meta": {"rows_read": 1_500_000}}],
                },
            )

        heavy_reader = pg_d1_reader.RemoteLearningD1Reader(
            account_id="acct-test",
            api_token="tok-test",
            database_id="db-learning-test",
            mode="parity",
            http_post=_post_heavy,
        )
        guarded_heavy = pg_d1_reader.GuardedD1Reader(heavy_reader, max_rows_read_per_run=200_000)
        with self.assertRaises(pg_d1_reader.RowsReadCircuitBreakerError):
            guarded_heavy.query_guarded_result(
                "SELECT COUNT(*) AS __row_count FROM predictions WHERE prediction_date >= ?",
                ("2026-12-17",),
                table_name="predictions",
                estimated_rows_read=0,
            )
        self.assertEqual(guarded_heavy.total_rows_read, 1_500_000)

        # 1c. Missing meta.rows_read in parity mode MUST fail closed (`rows_read_unavailable`), NEVER fall back to len(rows)!
        def _post_no_meta(url: str, *, json: dict[str, Any], **kwargs: Any) -> _FakeResp:
            sql = str(json.get("sql") or "")
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _FakeResp(
                    200,
                    {
                        "success": True,
                        "result": [
                            {
                                "success": True,
                                "results": [{"detail": "SEARCH predictions USING INDEX idx_predictions_date (prediction_date>?)"}],
                                "meta": {"rows_read": 0},
                            }
                        ],
                    },
                )
            return _FakeResp(
                200,
                {"success": True, "result": [{"success": True, "results": [{"id": 1}]}]},
            )

        no_meta_reader = pg_d1_reader.RemoteLearningD1Reader(
            account_id="acct-test",
            api_token="tok-test",
            database_id="db-learning-test",
            mode="parity",
            http_post=_post_no_meta,
        )
        pg_raw = _create_sample_db()
        try:
            spec = parity.TableParitySpec(
                name="predictions",
                columns=(parity.ColumnSpec("id", "BIGINT", is_pk=True, pk_pos=1), parity.ColumnSpec("prediction_date", "TEXT")),
                pk_columns=("id",),
                window=parity.WindowSpec(mode="date_lookback", column="prediction_date", window_days=3),
            )
            rep_no_meta = parity.run_parity(
                table_specs=[spec],
                d1_reader=no_meta_reader,
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
            )
            self.assertEqual(rep_no_meta.status, "error")
            self.assertEqual(rep_no_meta.error_class, "rows_read_unavailable")
            self.assertEqual(rep_no_meta.exit_code, parity.EXIT_ROWS_READ_UNAVAILABLE)
        finally:
            pg_raw.close()

        # 1d. Compact REF_MARKER row is returned verbatim from `/query` with ZERO hydrate_rows invocation!
        compact_val = '{"$rc0":"0123456789abcdef01234567"' + predictions_run_contract.REF_MARKER + '{"artifact_id":"a1","checksum":"c1"}}'

        def _post_compact(url: str, **kwargs: Any) -> _FakeResp:
            return _FakeResp(
                200,
                {
                    "success": True,
                    "result": [
                        {
                            "success": True,
                            "results": [{"id": 10, "forecast_data": compact_val}],
                            "meta": {"rows_read": 1},
                        }
                    ],
                },
            )

        with mock.patch.object(
            predictions_run_contract,
            "hydrate_rows",
            side_effect=AssertionError("hydrate_rows MUST NOT be called by parity reader"),
        ):
            compact_reader = pg_d1_reader.RemoteLearningD1Reader(
                account_id="acct-test",
                api_token="tok-test",
                database_id="db-learning-test",
                mode="parity",
                http_post=_post_compact,
            )
            qres = compact_reader.query("SELECT id, forecast_data FROM predictions WHERE id = ?", (10,))
            self.assertEqual(qres.rows_read, 1)
            self.assertEqual(qres.rows[0]["forecast_data"], compact_val)

    def test_n5_f2_single_owner_s1_0_overrides_no_duplicate_copy_and_fail_closed(self) -> None:
        # N5 (§11-4): duplicate copy in ml-controller/pg_mirror/catchup_keyrange_overrides.json MUST NOT exist!
        dup_path = ML_CONTROLLER_DIR / "pg_mirror" / "catchup_keyrange_overrides.json"
        self.assertFalse(dup_path.exists(), f"Duplicate overrides copy must be deleted per SPEC §11-4: {dup_path}")

        # Single owner S1-0 file MUST exist and match parity.load_keyrange_overrides() value-for-value (kills CR M1!)
        s1_0_path = REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
        self.assertTrue(s1_0_path.is_file(), f"Missing canonical S1-0 overrides at {s1_0_path}")
        s1_0_raw = json.loads(s1_0_path.read_text(encoding="utf-8"))
        ov = parity.load_keyrange_overrides(required=True)
        self.assertEqual(ov, s1_0_raw["tables"], "parity must load S1-0 overrides verbatim (values + keys)")
        self.assertGreaterEqual(len(ov), 20)

        # Verify TableParitySpec preserves S1-0 window_days (35 for predictions) while daily branches clamp to 3d!
        d1_conn = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["predictions"])
            self.assertEqual(specs[0].window.window_days, s1_0_raw["tables"]["predictions"]["window_days"])
        finally:
            d1_conn.close()

        # Small-tables allowlist lives in its own file with S3 provenance & zero overlap with S1-0 overrides!
        small_path = parity.DEFAULT_SMALL_TABLES_ALLOWLIST_PATH
        self.assertTrue(small_path.is_file(), f"Missing small_tables_allowlist.json at {small_path}")
        small_doc = json.loads(small_path.read_text(encoding="utf-8"))
        self.assertIn("provenance", small_doc)
        self.assertEqual(small_doc.get("small_table_static_threshold_rows"), 5000)
        small = parity.load_small_tables_allowlist(required=True)
        self.assertGreater(len(small), 0)
        self.assertEqual(set(ov.keys()) & set(small), set())
        for must_be_large in ("predictions", "strategy_decision_log", "strategy_label_matrix_v4", "meta_shadow_decisions"):
            self.assertNotIn(must_be_large, small)

        # Contract test: Dockerfile COPY covers BOTH S1-0 overrides AND small_tables_allowlist.json!
        dockerfile_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
        for required_rel in (
            "scripts/cloudsql/catchup_keyrange_overrides.json",
            "ml-controller/pg_mirror/small_tables_allowlist.json",
        ):
            covered = False
            for line in dockerfile_text.splitlines():
                stripped = line.strip()
                if not stripped.startswith("COPY "):
                    continue
                tokens = stripped.split()[1:]
                if len(tokens) < 2:
                    continue
                for src in tokens[:-1]:
                    norm_src = src.rstrip("/")
                    if required_rel == norm_src or required_rel.startswith(norm_src + "/"):
                        covered = True
            self.assertTrue(covered, f"Dockerfile must COPY {required_rel} into the controller image (N5)")

        # Missing / invalid overrides or allowlist MUST fail closed (`overrides_missing`), NEVER silently return {}!
        missing = REPO_ROOT / "ml-controller" / "pg_mirror" / "__nonexistent_overrides__.json"
        with self.assertRaises(parity.OverridesMissingError):
            parity.load_keyrange_overrides(missing, required=True)
        with self.assertRaises(parity.OverridesMissingError):
            parity.load_small_tables_allowlist(missing, required=True)

        res = parity.run(
            {"mode": "daily", "run_date": "2026-12-20"},
            d1_reader=pg_d1_reader.SqliteLearningD1Reader(_create_sample_db()),
            pg_conn=_PgShimConnection(_create_sample_db()),
            overrides_path=missing,
        )
        self.assertEqual(res["status"], "error")
        self.assertEqual(res["error_class"], "overrides_missing")

    def test_f3_unknown_pg_reltuples_minus_one_or_unlisted_table_never_marked_small(self) -> None:
        """CR r1 F3: PG reltuples = -1 (un-ANALYZEd) or table absent from static allowlist MUST NOT allow SCAN."""

        class _FakePgCatalogCursor:
            def __init__(self, reltuples_map: dict[str, float]) -> None:
                self._reltuples_map = reltuples_map
                self._rows: list[tuple[Any, ...]] = []

            def __enter__(self) -> _FakePgCatalogCursor:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
                if "FROM pg_class c" in sql:
                    self._rows = [(t, rt) for t, rt in sorted(self._reltuples_map.items())]
                elif "information_schema.columns" in sql:
                    self._rows = [("k", "text", "NO", None), ("v", "text", "YES", None)]
                elif "i.indisprimary" in sql:
                    self._rows = [("k",)]
                else:
                    self._rows = []

            def fetchall(self) -> list[tuple[Any, ...]]:
                return list(self._rows)

        class _FakePgCatalogConn:
            def __init__(self, reltuples_map: dict[str, float]) -> None:
                self._reltuples_map = reltuples_map

            def cursor(self) -> _FakePgCatalogCursor:
                return _FakePgCatalogCursor(self._reltuples_map)

        # Case 1: un-ANALYZEd PG tables (reltuples = -1) -> ALL treated as large even if in allowlist!
        conn_unknown = _FakePgCatalogConn({"tiny_allowlisted": -1.0, "predictions": -1.0, "new_q4_table": 5.0})
        specs = parity.discover_table_specs_from_pg(
            conn_unknown,
            overrides={},
            small_tables_allowlist=frozenset({"tiny_allowlisted"}),
        )
        by_name = {s.name: s for s in specs}
        self.assertIsNone(by_name["tiny_allowlisted"].estimated_rows)
        self.assertFalse(by_name["tiny_allowlisted"].allow_small_table_scan)
        self.assertFalse(by_name["tiny_allowlisted"].is_small_table())
        self.assertIsNone(by_name["predictions"].estimated_rows)
        self.assertFalse(by_name["predictions"].allow_small_table_scan)
        # Unlisted new Q4 table with reltuples = 5 MUST still be treated as large!
        self.assertFalse(by_name["new_q4_table"].allow_small_table_scan)

        # Case 2: After ANALYZE, only allowlisted table with 0 <= reltuples < 20_000 becomes small!
        conn_analyzed = _FakePgCatalogConn({"tiny_allowlisted": 120.0, "grew_big": 25000.0, "new_q4_table": 5.0})
        specs2 = parity.discover_table_specs_from_pg(
            conn_analyzed,
            overrides={},
            small_tables_allowlist=frozenset({"tiny_allowlisted", "grew_big"}),
        )
        by_name2 = {s.name: s for s in specs2}
        self.assertTrue(by_name2["tiny_allowlisted"].allow_small_table_scan)
        self.assertTrue(by_name2["tiny_allowlisted"].is_small_table())
        self.assertFalse(by_name2["grew_big"].allow_small_table_scan)
        self.assertFalse(by_name2["new_q4_table"].allow_small_table_scan)

    def test_f4_segmented_cursor_continuation_and_weekly_diff_direction(self) -> None:
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides={}, tables=["predictions", "composite_labels"]
            )
            # Segment 1: max_tables=1 -> processes `composite_labels` only, returns complete=False + next_cursor
            seg1 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="seg-run-1",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                max_tables=1,
            )
            self.assertFalse(seg1.complete)
            self.assertEqual(seg1.status, "partial")
            self.assertEqual(seg1.next_cursor, "composite_labels")
            self.assertEqual(seg1.tables_total, 2)
            self.assertEqual(seg1.tables_checked, 1)

            # Segment 2: resume from next_cursor -> processes `predictions`, returns complete=True
            seg2 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="seg-run-1",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                cursor=seg1.next_cursor,
                max_tables=1,
            )
            self.assertTrue(seg2.complete)
            self.assertEqual(seg2.status, "ok")
            self.assertIsNone(seg2.next_cursor)
            self.assertEqual(seg2.tables_checked, 1)

            # All 6 rows (2 tables x 3 layers) persisted under same run_id!
            cnt = pg_raw.execute("SELECT COUNT(*) FROM parity_runs_v1 WHERE run_id = 'seg-run-1'").fetchone()[0]
            self.assertEqual(cnt, 6)

            # Weekly diff direction & §11-5/§12-1 diff_date_range: simulate D1 drain deleting old row id=1
            d1_conn.execute("DELETE FROM predictions WHERE id = 1")
            d1_conn.commit()
            rep_w = parity.run_parity(
                table_specs=[s for s in specs if s.name == "predictions"],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="seg-weekly-drain",
                run_date="2026-12-26",
                now_utc=datetime(2026, 12, 26, 0, 30, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_w.status, "diff")
            self.assertEqual(rep_w.weekly_diff_direction, "pg_extra")
            self.assertEqual(rep_w.diff_tables, ["predictions"])
            qrow = pg_raw.execute(
                "SELECT key_json, reason FROM reconcile_queue_v1 WHERE table_name='predictions' ORDER BY id DESC LIMIT 1"
            ).fetchone()
            self.assertEqual(qrow[1], "parity_weekly_pg_extra")
            key_obj = json.loads(qrow[0])
            self.assertEqual(key_obj["diff_min_date"], "2026-12-10")
            self.assertEqual(key_obj["diff_max_date"], "2026-12-10")
            # Confirm `#748` `_extract_diff_date_range` parses our queued JSON cleanly!
            self.assertEqual(
                pg_catchup._extract_diff_date_range(key_obj, qrow[1]),
                ("2026-12-10", "2026-12-10"),
            )
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_n3_cumulative_rows_read_budget_stops_segment_2_and_validates_inputs(self) -> None:
        """CR r2 N3 (§11-2): cumulative rows_read across segments stops segment 2 with status='budget_exhausted'."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides={}, tables=["predictions", "composite_labels"]
            )

            class _WeightedSqliteReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection, per_query_rr: int) -> None:
                    super().__init__(conn)
                    self._per_query_rr = per_query_rr
                    self.query_calls = 0

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.query_calls += 1
                    res = super().query(sql, params)
                    return parity.D1QueryResult(
                        rows=res.rows,
                        rows_read=self._per_query_rr,
                        duration_sec=res.duration_sec,
                    )

            # Each daily table does L0 (1) + L1 (1) + L2 (2-3) = 4-5 queries.
            # With per_query_rr=30_000 -> seg1 (composite_labels) reads ~150_000 <= 200_000 -> partial!
            r1_reader = _WeightedSqliteReader(d1_conn, per_query_rr=30_000)
            seg1 = parity.run(
                {
                    "mode": "daily",
                    "run_date": "2026-12-20",
                    "max_tables": 1,
                    "rows_read_so_far": 0,
                    "max_rows_read_total": 200_000,
                },
                d1_reader=r1_reader,
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(seg1["status"], "partial")
            self.assertFalse(seg1["complete"])
            self.assertEqual(seg1["next_cursor"], "composite_labels")
            self.assertGreater(seg1["rows_read"], 100_000)
            self.assertLessEqual(seg1["rows_read"], 200_000)

            # Segment 2 passes cumulative `rows_read_so_far` from Segment 1 -> remaining budget < 100k -> stops immediately!
            r2_reader = _WeightedSqliteReader(d1_conn, per_query_rr=30_000)
            seg2 = parity.run(
                {
                    "mode": "daily",
                    "run_date": "2026-12-20",
                    "cursor": seg1["next_cursor"],
                    "max_tables": 1,
                    "rows_read_so_far": seg1["rows_read"],
                    "max_rows_read_total": 200_000,
                },
                d1_reader=r2_reader,
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(seg2["status"], "budget_exhausted")
            self.assertEqual(seg2["error_class"], "budget_exhausted")
            self.assertEqual(seg2["exit_code"], parity.EXIT_ROWS_READ_BREAKER)
            self.assertFalse(seg2["complete"])

            # Preflight: rows_read_so_far already at cap -> 0 D1 queries executed!
            r3_reader = _WeightedSqliteReader(d1_conn, per_query_rr=30_000)
            seg3 = parity.run(
                {
                    "mode": "daily",
                    "run_date": "2026-12-20",
                    "rows_read_so_far": 200_000,
                    "max_rows_read_total": 200_000,
                },
                d1_reader=r3_reader,
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
            )
            self.assertEqual(seg3["status"], "budget_exhausted")
            self.assertEqual(r3_reader.query_calls, 0)

            # Invalid / negative rows_read_so_far or max_rows_read_total -> fail closed
            for bad in (-1, "not_an_int", True):
                res_bad = parity.run({"mode": "daily", "rows_read_so_far": bad})
                self.assertEqual(res_bad, {"status": "failed", "error_class": "invalid_rows_read_so_far"})
            for bad_cap in (0, -100, False, "abc"):
                res_bad_cap = parity.run({"mode": "daily", "max_rows_read_total": bad_cap})
                self.assertEqual(res_bad_cap, {"status": "failed", "error_class": "invalid_max_rows_read_total"})
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_spec12_1_weekly_large_table_diff_date_range_skips_checksum_still_enqueues_dates(self) -> None:
        """SPEC §11-5 / §12-1: even on >=200k tables (checksum skipped), weekly COUNT diff records diff_date_range."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            # Insert an old drained row (130 days ago) in PG only
            pg_raw.execute(
                "INSERT INTO predictions (id, prediction_date, symbol, score, payload_json, raw_blob, updated_at) "
                "VALUES (99, '2026-08-10', '2330', 0.5, '{}', NULL, '2026-08-10 05:00:00')"
            )
            pg_raw.commit()
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["predictions"])
            # Force checksum_eligible=False by setting weekly_checksum_max_rows=2 (< 6 rows)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="weekly-large-dr",
                run_date="2026-12-26",
                now_utc=datetime(2026, 12, 26, 0, 30, 0, tzinfo=timezone.utc),
                weekly_checksum_max_rows=2,
            )
            self.assertEqual(rep.status, "diff")
            self.assertFalse(rep.results[0].metrics["checksum_eligible"])
            self.assertEqual(rep.results[0].metrics["diff_min_date"], "2026-08-10")
            qrow = pg_raw.execute(
                "SELECT key_json, reason FROM reconcile_queue_v1 WHERE table_name='predictions' ORDER BY id DESC LIMIT 1"
            ).fetchone()
            self.assertEqual(qrow[1], "parity_weekly_pg_extra")
            key_obj = json.loads(qrow[0])
            self.assertEqual(key_obj["diff_min_date"], "2026-08-10")
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_n2_router_parity_endpoint_forwards_allowlisted_fields_and_strips_sentinels(self) -> None:
        """Router `/internal/pg-mirror/learning/parity` forwards cursor/counts/summary fields and strips raw data."""
        from unittest import mock
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        import time as _time
        from pg_mirror import mac as pg_mac
        from routers import pg_mirror_ops

        app = FastAPI()
        app.include_router(pg_mirror_ops.router)
        client = TestClient(app)
        key = "router-parity-test-hmac-key-32bytes"
        sentinel = "__SENTINEL_PARITY_ROUTER_LEAK__"

        raw_body = json.dumps(
            {
                "trigger_id": "parity-weekly-r1",
                "domain": "learning",
                "mode": "weekly",
                "run_date": "2026-12-26",
                "cursor": None,
                "time_budget_sec": 240,
                "rows_read_so_far": 0,
                "max_rows_read_total": 200_000,
                "alert_dedup_scope": "weekly",
            }
        ).encode("utf-8")
        ts = str(int(_time.time()))
        sig = pg_mac.sign_request(key, ts=ts, flush_id="parity-weekly-r1", body=raw_body)

        fake_result = {
            "status": "partial",
            "error_class": None,
            "run_id": "parity-weekly-r1",
            "run_date": "2026-12-26",
            "mode": "weekly",
            "complete": False,
            "next_cursor": "predictions",
            "tables_checked": 40,
            "tables_skipped": 1,
            "tables_with_diff": 1,
            "diff_count": 1,
            "reconcile_enqueued": 1,
            "rows_read": 35_000,
            "diff_tables": ["predictions"],
            "diff_tables_truncated": 0,
            "skipped_tables": ["orphan_tbl"],
            "skipped_tables_truncated": 0,
            "weekly_diff_direction": "pg_extra",
            "raw_sql_forbidden": sentinel,
        }
        with (
            mock.patch.dict("os.environ", {"PG_MIRROR_HMAC_KEY": key}),
            mock.patch.object(parity, "run", return_value=fake_result),
        ):
            resp = client.post(
                "/internal/pg-mirror/learning/parity",
                content=raw_body,
                headers={
                    "Content-Type": "application/json",
                    pg_mac.SIG_HEADER: sig,
                    pg_mac.TS_HEADER: ts,
                    pg_mac.FLUSH_ID_HEADER: "parity-weekly-r1",
                },
            )
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["status"], "partial")
        self.assertEqual(body["next_cursor"], "predictions")
        self.assertEqual(body["rows_read"], 35_000)
        self.assertEqual(body["tables_checked"], 40)
        self.assertEqual(body["diff_tables"], ["predictions"])
        self.assertEqual(body["weekly_diff_direction"], "pg_extra")
        self.assertNotIn("raw_sql_forbidden", body)
        self.assertNotIn(sentinel, resp.text)


if __name__ == "__main__":
    unittest.main()
