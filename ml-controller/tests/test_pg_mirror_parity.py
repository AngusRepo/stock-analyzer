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
from services import tw_trading_calendar  # noqa: E402

_ORIG_STRICT_KV_HOLIDAY = tw_trading_calendar.strict_kv_holiday


def setUpModule() -> None:
    """Default offline tests to an empty official holiday KV (no closures); F1 tests override explicitly."""
    tw_trading_calendar.strict_kv_holiday = lambda _key: None


def tearDownModule() -> None:
    tw_trading_calendar.strict_kv_holiday = _ORIG_STRICT_KV_HOLIDAY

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
            # Because all 9 tables are empty in this DDL-only test, CR r6 F1 reports `vacuous` (NEVER `ok`).
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="real-schema-explain-gate",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "vacuous")
            self.assertFalse(rep.acceptance)
            self.assertEqual(rep.tables_checked, 0)
            self.assertEqual(rep.tables_vacuous, len(overrides))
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
            self.assertEqual(bad_mode["status"], "failed")
            self.assertEqual(bad_mode["error_class"], "invalid_mode")
            self.assertFalse(bad_mode["acceptance"])

            bad_date = parity.run({"mode": "daily", "run_date": "2026/12/20"})
            self.assertEqual(bad_date["status"], "failed")
            self.assertEqual(bad_date["error_class"], "invalid_run_date")
            self.assertFalse(bad_date["acceptance"])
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

            # CR r7 F2: L0 reuses L1's COUNT(*), so each daily table does L1 (1) + L2 (2) = 3 queries.
            # With per_query_rr=40_000 -> seg1 (composite_labels) reads 120_000 <= 200_000 -> partial!
            r1_reader = _WeightedSqliteReader(d1_conn, per_query_rr=40_000)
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
                self.assertEqual(res_bad["status"], "failed")
                self.assertEqual(res_bad["error_class"], "invalid_rows_read_so_far")
                self.assertFalse(res_bad["acceptance"])
            for bad_cap in (0, -100, False, "abc"):
                res_bad_cap = parity.run({"mode": "daily", "max_rows_read_total": bad_cap})
                self.assertEqual(res_bad_cap["status"], "failed")
                self.assertEqual(res_bad_cap["error_class"], "invalid_max_rows_read_total")
                self.assertFalse(res_bad_cap["acceptance"])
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
            "missing_tables": ["absent_tbl"],
            "missing_tables_truncated": 0,
            "weekly_diff_direction": "pg_extra",
            "reload_pending": {
                "active": True,
                "marker_run_id": "act-01",
                "enable_at": "2026-12-26T00:00:00Z",
                "needs_weekend_reload_tables": ["predictions"],
                "needs_weekend_reload_truncated": 0,
                "read_error": None,
            },
            "acceptance": False,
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
        self.assertEqual(body["missing_tables"], ["absent_tbl"])
        self.assertEqual(body["weekly_diff_direction"], "pg_extra")
        self.assertIs(body["acceptance"], False)
        self.assertEqual(body["reload_pending"]["marker_run_id"], "act-01")
        self.assertNotIn("raw_sql_forbidden", body)
        self.assertNotIn(sentinel, resp.text)


class TestCrR4FixesF1ToF5AndSpec14(unittest.TestCase):
    """Comprehensive tests for CR r4 F1-F5 & SPEC §14-5/7/8/9/11."""

    def test_f1_all_145_real_tables_respect_d1_100_col_limit_and_like_50b_cap(self) -> None:
        """CR r4 F1 + SPEC §14-11: every L1 chunk on all 145 real learning.sql tables <= 100 cols
        (enforced with sqlite3.SQLITE_LIMIT_COLUMN=100), 0 SCAN, and all LIKE/GLOB patterns <= 50 bytes."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            expected_tables = parity.load_expected_learning_tables(required=True)
            self.assertEqual(len(expected_tables), 145)
            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            raw_specs = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides=ov, small_tables_allowlist=sm
            )
            self.assertEqual(len(raw_specs), 145)
            self.assertEqual({s.name for s in raw_specs}, set(expected_tables))
            # Simulate post-ANALYZE PG where allowlisted small tables have known reltuples < 20_000
            import dataclasses
            specs = [
                dataclasses.replace(
                    s,
                    estimated_rows=0,
                    allow_small_table_scan=True,
                    window=s.window or parity.WindowSpec(mode="full_small_table"),
                )
                if s.name in sm
                else s
                for s in raw_specs
            ]

            # Verify every single table's L1 chunking respects <= 100 D1 column limit (<= 90 safety cap)
            multi_chunk_tables: list[str] = []
            max_chunk_cols = 0
            for spec in specs:
                chunks = parity._build_l1_select_chunks(spec, dialect="sqlite")
                self.assertGreaterEqual(len(chunks), 1, f"{spec.name} produced 0 L1 chunks")
                if len(chunks) > 1:
                    multi_chunk_tables.append(spec.name)
                for _sel_sql, _col_idxs, n_cols in chunks:
                    max_chunk_cols = max(max_chunk_cols, n_cols)
                    self.assertLessEqual(
                        n_cols,
                        parity.D1_MAX_RESULT_COLUMNS,
                        f"{spec.name} L1 chunk exceeded D1 100-column limit: {n_cols}",
                    )
                    self.assertLessEqual(n_cols, parity.DEFAULT_L1_MAX_COLUMNS_PER_QUERY)

            # Confirm the >= 22 wide tables actually triggered multi-chunk splitting
            self.assertGreaterEqual(len(multi_chunk_tables), 22)
            self.assertLessEqual(max_chunk_cols, parity.DEFAULT_L1_MAX_COLUMNS_PER_QUERY)

            # Enforce hard SQLite 100-column limit matching Cloudflare D1
            d1_conn.setlimit(sqlite3.SQLITE_LIMIT_COLUMN, parity.D1_MAX_RESULT_COLUMNS)

            # Spy reader verifying LIKE/GLOB pattern lengths <= 50 bytes (§14-11)
            class _D1HardLimitSpyReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.queries_executed = 0

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.queries_executed += 1
                    # Check any literal LIKE/GLOB pattern in SQL or params is <= 50 bytes
                    for m in re.finditer(r"\b(?:LIKE|GLOB)\s+'([^']*)'", sql, flags=re.IGNORECASE):
                        if len(m.group(1).encode("utf-8")) > 50:
                            raise AssertionError(f"LIKE/GLOB literal exceeded 50 bytes: {m.group(1)!r}")
                    if re.search(r"\b(?:LIKE|GLOB)\s+\?", sql, flags=re.IGNORECASE):
                        for p in params:
                            if isinstance(p, str) and len(p.encode("utf-8")) > 50:
                                raise AssertionError(f"LIKE/GLOB bind param exceeded 50 bytes: {len(p.encode('utf-8'))}")
                    return super().query(sql, params)

            spy_reader = _D1HardLimitSpyReader(d1_conn)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=spy_reader,
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r5-145-full-daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                expected_tables=expected_tables,
            )
            # CR r6 F1: 145 empty tables in daily mode MUST report `vacuous` (NEVER `ok` / acceptance=True),
            # while still verifying all L0/L1/L2 SQL queries pass <= 100 columns, <= 50B LIKE, and 0 SCAN!
            self.assertEqual(
                rep.status,
                "vacuous",
                f"145 empty tables daily must be vacuous: status={rep.status} err={rep.error_class} skipped={rep.skipped_tables}",
            )
            self.assertEqual(rep.error_class, "vacuous_window")
            self.assertFalse(rep.acceptance)
            self.assertEqual(rep.tables_checked, 0)
            self.assertEqual(rep.tables_vacuous + rep.tables_skipped, 145)
            self.assertGreaterEqual(rep.tables_vacuous, 135)
            # CR r7 F1: 8 late-maturing tables are NEVER exempted even when whole-table empty!
            self.assertEqual(sorted(rep.unexpected_vacuous_tables), sorted(parity.DEFAULT_LATE_MATURING_TABLES))
            self.assertEqual(rep.missing_tables, [])
            self.assertEqual(rep.diff_count, 0)
            # CR r7 F2: L0 reuses L1, so 138 fewer EXPLAINs (~346 total, 0 SCAN across L1 + L2 + MAX probe)
            self.assertGreaterEqual(rep.explain_plans_verified, 300)

            # Also execute weekly mode across ALL 145 real tables under SQLITE_LIMIT_COLUMN=100
            rep_weekly = parity.run_parity(
                table_specs=specs,
                d1_reader=spy_reader,
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="r5-145-full-weekly",
                run_date="2026-12-26",
                now_utc=datetime(2026, 12, 26, 0, 30, 0, tzinfo=timezone.utc),
                expected_tables=expected_tables,
            )
            self.assertEqual(rep_weekly.status, "ok")
            self.assertTrue(rep_weekly.acceptance)
            self.assertEqual(rep_weekly.tables_checked, 145)
            self.assertEqual(rep_weekly.tables_skipped, 0)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f1_wide_table_chunk_2_mutation_detected_under_100_col_limit(self) -> None:
        """CR r4 F1: mutating a numeric column in L1 chunk #2 (>45th column) on a 60-col wide table is detected."""
        num_cols = ", ".join(f"m{i} REAL" for i in range(60))
        ddl = (
            f"CREATE TABLE wide_metrics ("
            f"id INTEGER PRIMARY KEY, trade_date TEXT NOT NULL, {num_cols});"
            f"CREATE INDEX idx_wide_metrics_date ON wide_metrics(trade_date);"
        )
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(d1_conn)
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl)
            pg_raw.executescript(ddl)
            vals = [1, "2026-12-20"] + [float(i + 1) for i in range(60)]
            ph = ", ".join(["?"] * len(vals))
            d1_conn.execute(f"INSERT INTO wide_metrics VALUES ({ph})", vals)
            pg_vals = list(vals)
            pg_vals[2 + 55] = 999.5  # mutate m55 (lives in chunk #3)
            pg_raw.execute(f"INSERT INTO wide_metrics VALUES ({ph})", pg_vals)
            d1_conn.commit()
            pg_raw.commit()

            d1_conn.setlimit(sqlite3.SQLITE_LIMIT_COLUMN, parity.D1_MAX_RESULT_COLUMNS)
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["wide_metrics"])
            chunks = parity._build_l1_select_chunks(specs[0], dialect="sqlite")
            self.assertGreaterEqual(len(chunks), 3)
            for _sel_sql, _col_idxs, n_cols in chunks:
                self.assertLessEqual(n_cols, parity.D1_MAX_RESULT_COLUMNS)

            l1 = parity.run_table_l1(
                specs[0],
                d1_reader=pg_d1_reader.GuardedD1Reader(pg_d1_reader.SqliteLearningD1Reader(d1_conn)),
                pg_conn=_PgShimConnection(pg_raw),
                run_id="wide-l1-diff",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(l1.status, "diff")
            self.assertGreaterEqual(l1.diff_count, 1)
            self.assertTrue(
                any(d.get("column") == "m55" for d in l1.metrics["diff_summary"]),
                f"Expected m55 diff in {l1.metrics['diff_summary']}",
            )
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f2_weekly_checksum_caps_page_size_and_adapts_under_simulated_d1_response_byte_limit(self) -> None:
        """CR r4 F2 + SPEC §14-11: weekly page size capped <= 1,000, probes <= 50 rows, adapts to bytes,
        and halves on D1SqlError (code 7500) without skipping or duplicating keyset rows."""
        self.assertLessEqual(parity.DEFAULT_WEEKLY_PAGE_SIZE, 1_000)
        self.assertEqual(parity.MAX_WEEKLY_PAGE_SIZE, 1_000)

        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(d1_conn)
            _create_mirror_tables(pg_raw)
            ddl = "CREATE TABLE wide_json_blobs (id INTEGER PRIMARY KEY, payload TEXT);"
            d1_conn.executescript(ddl)
            pg_raw.executescript(ddl)
            # 120 rows where each row has an ~8 KB JSON string (~960 KB total).
            # Simulate a strict 80 KB D1 response cap (analogous to 50 MB in prod for multi-MB JSON rows).
            for i in range(1, 121):
                blob = json.dumps({"idx": i, "pad": ("x" * 7800) + str(i)})
                d1_conn.execute("INSERT INTO wide_json_blobs (id, payload) VALUES (?, ?)", (i, blob))
                pg_raw.execute("INSERT INTO wide_json_blobs (id, payload) VALUES (?, ?)", (i, blob))
            d1_conn.commit()
            pg_raw.commit()

            class _ByteCappedD1Reader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection, max_bytes: int) -> None:
                    super().__init__(conn)
                    self.max_bytes = max_bytes
                    self.observed_limits: list[int] = []
                    self.oversize_rejects = 0

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "LIMIT ?" in sql and params:
                        self.observed_limits.append(int(params[-1]))
                    res = super().query(sql, params)
                    est = parity._estimate_rows_json_bytes(res.rows)
                    if est > self.max_bytes:
                        self.oversize_rejects += 1
                        raise parity.D1SqlError("d1_sql_error")
                    return res

            # Even if caller passes page_size=5000 (old buggy value), helper clamps to <= 1000 & probes 50 -> halves to <= 10!
            capped_reader = _ByteCappedD1Reader(d1_conn, max_bytes=80_000)
            guarded = pg_d1_reader.GuardedD1Reader(capped_reader, max_rows_read_per_run=1_000_000)
            spec = parity.discover_table_specs_from_sqlite(d1_conn, tables=["wide_json_blobs"])[0]
            d1_ck = parity.compute_sqlite_table_checksum(guarded, spec, page_size=5_000)
            pg_ck = parity.compute_pg_table_checksum(
                _PgShimConnection(pg_raw), spec, learning_schema="learning", page_size=50
            )
            self.assertEqual(d1_ck.row_count, 120)
            self.assertEqual(pg_ck.row_count, 120)
            self.assertEqual(d1_ck.checksum, pg_ck.checksum)
            self.assertTrue(all(lim <= parity.MAX_WEEKLY_PAGE_SIZE for lim in capped_reader.observed_limits))
            # First query must be the <= 50-row probe (NOT 5,000!)
            self.assertLessEqual(capped_reader.observed_limits[0], parity.WEEKLY_PROBE_PAGE_SIZE)
            self.assertGreaterEqual(capped_reader.oversize_rejects, 1)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f3_zero_tables_or_missing_expected_tables_never_reports_ok(self) -> None:
        """CR r4 F3: empty specs, missing expected tables, or 0 tables_checked MUST fail closed."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            # 1) Empty table_specs -> error / missing_tables / acceptance=False
            rep_empty = parity.run_parity(
                table_specs=[],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
            )
            self.assertEqual(rep_empty.status, "error")
            self.assertEqual(rep_empty.error_class, "missing_tables")
            self.assertFalse(rep_empty.acceptance)

            # 2) Missing expected table -> error / missing_tables / acceptance=False
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["predictions"])
            rep_missing = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
                expected_tables={"predictions", "composite_labels"},
            )
            self.assertEqual(rep_missing.status, "error")
            self.assertEqual(rep_missing.error_class, "missing_tables")
            self.assertEqual(rep_missing.missing_tables, ["composite_labels"])
            self.assertFalse(rep_missing.acceptance)

            # 3) All tables skipped (0 tables_checked) -> error / zero_tables_checked / acceptance=False
            d1_conn.execute("CREATE TABLE unindexed_large (id INTEGER PRIMARY KEY, note TEXT)")
            pg_raw.execute("CREATE TABLE unindexed_large (id INTEGER PRIMARY KEY, note TEXT)")
            d1_conn.commit()
            pg_raw.commit()
            unindexed_spec = parity.TableParitySpec(
                name="unindexed_large",
                pk_columns=("id",),
                columns=(
                    parity.ColumnSpec("id", "BIGINT", is_pk=True),
                    parity.ColumnSpec("note", "TEXT"),
                ),
                window=None,
                allow_small_table_scan=False,
            )
            rep_zero = parity.run_parity(
                table_specs=[unindexed_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
            )
            self.assertEqual(rep_zero.tables_checked, 0)
            self.assertEqual(rep_zero.status, "error")
            self.assertEqual(rep_zero.error_class, "zero_tables_checked")
            self.assertFalse(rep_zero.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f4_reload_pending_and_needs_weekend_reload_gate_acceptance_fail_closed(self) -> None:
        """CR r4 F4 (SPEC §14-5): reload_pending active, needs_weekend_reload, or PG read error forces acceptance=False."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["predictions"])
            pg_shim = _PgShimConnection(pg_raw)

            # 1) Clean state -> reload_pending is None, acceptance=True
            rep_clean = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_shim,
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_clean.status, "ok")
            self.assertIsNone(rep_clean.reload_pending)
            self.assertTrue(rep_clean.acceptance)

            # 2) Active __reload_pending__ marker -> status='ok' yet reload_pending active & acceptance=False
            pg_raw.execute(
                "INSERT INTO parity_runs_v1 (run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                "VALUES (?, ?, '__reload_pending__', 'L0', ?, 0, 'ok')",
                ("act-01", "2026-12-20", json.dumps({"event": "reload_pending", "enable_at": "2026-12-20T05:00:00Z"})),
            )
            pg_raw.commit()
            rep_pending = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_shim,
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_pending.status, "ok")
            self.assertIsNotNone(rep_pending.reload_pending)
            self.assertEqual(rep_pending.reload_pending["marker_run_id"], "act-01")
            self.assertFalse(rep_pending.acceptance)

            # 3) Clear marker (cleared_at >= enable_at) -> acceptance returns to True
            pg_raw.execute(
                "INSERT INTO parity_runs_v1 (run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                "VALUES (?, ?, '__reload_pending__', 'L0', ?, 0, 'ok')",
                ("clear-01", "2026-12-20", json.dumps({"event": "reload_pending_cleared", "cleared_at": "2026-12-20T06:00:00Z"})),
            )
            pg_raw.commit()
            rep_cleared = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_shim,
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_cleared.status, "ok")
            self.assertIsNone(rep_cleared.reload_pending)
            self.assertTrue(rep_cleared.acceptance)

            # 4) Unresolved needs_weekend_reload in reconcile_queue_v1 -> acceptance=False
            pg_raw.execute(
                "INSERT INTO reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state) "
                "VALUES ('predictions', NULL, 'big_table_reload', '2026-12-20T05:00:00Z', 'needs_weekend_reload')"
            )
            pg_raw.commit()
            rep_wk = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_shim,
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_wk.status, "ok")
            self.assertIsNotNone(rep_wk.reload_pending)
            self.assertEqual(rep_wk.reload_pending["needs_weekend_reload_tables"], ["predictions"])
            self.assertFalse(rep_wk.acceptance)

            # 5) Malformed __reload_pending__ missing enable_at -> fail-closed read_error & acceptance=False
            pg_raw.execute("DELETE FROM reconcile_queue_v1")
            pg_raw.execute(
                "INSERT INTO parity_runs_v1 (run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                "VALUES (?, ?, '__reload_pending__', 'L0', ?, 0, 'ok')",
                ("bad-01", "2026-12-21", json.dumps({"event": "reload_pending"})),
            )
            pg_raw.commit()
            rep_bad = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=pg_shim,
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertIsNotNone(rep_bad.reload_pending)
            self.assertEqual(rep_bad.reload_pending["read_error"], "reload_pending_missing_enable_at")
            self.assertFalse(rep_bad.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f5_spec14_routing_gate_caps_and_7500_table_isolation(self) -> None:
        """CR r4 F5 (SPEC §14-7/8/9/11): d1_only skips with 0 reads/writes; KV fail stops fail-closed;
        daily cap=1M / weekly cap=10M; D1 7500 isolates to 1 table (NOT 7429 overload)."""
        self.assertEqual(parity.DEFAULT_MAX_ROWS_READ_PER_RUN, 1_000_000)
        self.assertEqual(parity.DEFAULT_WEEKLY_MAX_ROWS_READ_PER_RUN, 10_000_000)

        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["composite_labels", "predictions"])

            class _CountingReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.calls = 0

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.calls += 1
                    return super().query(sql, params)

            # 1) d1_only -> 0 D1 reads, 0 PG writes, status='skipped_routing_off', acceptance=False
            r_off = _CountingReader(d1_conn)
            res_off = parity.run(
                {"mode": "daily", "run_date": "2026-12-20"},
                d1_reader=r_off,
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
                read_routing_kv=lambda _k: json.dumps({"mode": "d1_only"}),
            )
            self.assertEqual(res_off["status"], "skipped_routing_off")
            self.assertFalse(res_off["acceptance"])
            self.assertEqual(r_off.calls, 0)
            self.assertEqual(pg_raw.execute("SELECT COUNT(*) FROM parity_runs_v1").fetchone()[0], 0)

            # 2) KV read error -> fail-closed routing_kv_read_failed, 0 D1 reads, acceptance=False
            def _boom(_k: str) -> str:
                raise RuntimeError("kv_unavailable")

            res_err = parity.run(
                {"mode": "daily", "run_date": "2026-12-20"},
                d1_reader=r_off,
                pg_conn=_PgShimConnection(pg_raw),
                table_specs=specs,
                read_routing_kv=_boom,
            )
            self.assertEqual(res_err["status"], "error")
            self.assertEqual(res_err["error_class"], "routing_kv_read_failed")
            self.assertFalse(res_err["acceptance"])
            self.assertEqual(r_off.calls, 0)

            # 3) D1 code 7500 (`D1SqlError`) on table 1 isolates to table 1 while table 2 still completes!
            class _Sql7500OnCompositeReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "composite_labels" in sql and not sql.lstrip().upper().startswith("EXPLAIN"):
                        raise parity.D1SqlError("d1_sql_error")
                    return super().query(sql, params)

            rep_7500 = parity.run_parity(
                table_specs=specs,
                d1_reader=_Sql7500OnCompositeReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_7500.status, "error")
            self.assertEqual(rep_7500.error_class, "d1_sql_error")
            self.assertNotEqual(rep_7500.error_class, "d1_overload_7429")
            # predictions (table 2) was NOT aborted by composite_labels' 7500 error!
            self.assertEqual(rep_7500.tables_checked, 1)
            self.assertEqual(rep_7500.tables_skipped, 1)
            self.assertEqual(rep_7500.skipped_tables, ["composite_labels"])
            self.assertFalse(rep_7500.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR5FixesF1F2AndSpec15(unittest.TestCase):
    """Comprehensive tests for CR r5 F1 (composite-PK seek + weekly page cap),
    F2 (SPEC §15-7 EXPLAIN cache + <=100-param composite L2 batching + HTTP 429 resumable backoff),
    and S1/S3 (skipped_reason_counts & BIGINT non-integer float guard)."""

    def test_f1_composite_pk_weekly_seek_constant_per_page_scan_and_default_page_cap_1000(self) -> None:
        """CR r5 F1: composite PK (2/3/4-col) weekly checksum uses direct row-value B-tree seek (0 SCAN),
        keeps per-page scan work constant (<= 2x page 2, never growing linearly with page index),
        and enforces default weekly page cap <= 1,000 (kills 50,000 mutation)."""
        self.assertLessEqual(parity.DEFAULT_WEEKLY_PAGE_SIZE, 1_000)
        self.assertLessEqual(parity.MAX_WEEKLY_PAGE_SIZE, 1_000)

        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # Seed 500+ rows across 2-col (`price_horizon_labels_v1`), 3-col (`selection_reference_snapshots_v1`),
            # and 4-col (`canonical_selection_labels_v4`) composite-PK tables with repeating pk0 prefixes.
            phl_cols = (
                "stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, "
                "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version, materialized_at"
            )
            seen_phl: set[tuple[int, str]] = set()
            unique_phl = []
            for idx in range(600):
                sid = 2300 + (idx // 100)
                day_num = idx % 100
                pdate = f"2026-{(1 + day_num // 28):02d}-{(1 + day_num % 28):02d}"
                if (sid, pdate) not in seen_phl:
                    seen_phl.add((sid, pdate))
                    unique_phl.append(
                        (
                            sid,
                            pdate,
                            "2026-12-21",
                            100.0 + idx * 0.1,
                            1.0,
                            "2026-12-26",
                            101.0 + idx * 0.1,
                            1.0,
                            "2026-12-26",
                            "test",
                            "v1",
                            "2026-12-21 00:00:00",
                        )
                    )
            phl_ph = ", ".join(["?"] * 12)
            d1_conn.executemany(f"INSERT INTO price_horizon_labels_v1 ({phl_cols}) VALUES ({phl_ph})", unique_phl)
            pg_raw.executemany(f"INSERT INTO price_horizon_labels_v1 ({phl_cols}) VALUES ({phl_ph})", unique_phl)

            srs_cols = (
                "signal_date, symbol, producer_run_id, hard_gate_passed, hard_gate_reason, "
                "feature_available, strategy_labeled, strategy_selected, selection_stage, "
                "strategy_registry_checksum, feature_contract_version, created_at"
            )
            srs_rows = [
                (
                    f"2026-12-{(1 + (i // 100)):02d}",
                    f"23{(i % 20):02d}",
                    f"run_{(i // 20) % 5}",
                    1,
                    "ok",
                    1,
                    1,
                    1,
                    "final",
                    "chk_1",
                    "fc_1",
                    "2026-12-21 00:00:00",
                )
                for i in range(500)
            ]
            srs_ph = ", ".join(["?"] * 12)
            d1_conn.executemany(f"INSERT INTO selection_reference_snapshots_v1 ({srs_cols}) VALUES ({srs_ph})", srs_rows)
            pg_raw.executemany(f"INSERT INTO selection_reference_snapshots_v1 ({srs_cols}) VALUES ({srs_ph})", srs_rows)

            csl_cols = (
                "signal_date, symbol, producer_run_id, label_schema_version, "
                "entry_date, exit_date, outcome_known_date, entry_raw_open, exit_raw_close, "
                "entry_adjustment_factor, exit_adjustment_factor, gross_return, transaction_cost_bps, "
                "absolute_return_net, benchmark_return_net, benchmark_scope, residual_return_net, "
                "cross_section_rank, adjustment_source, reference_contract_version, created_at"
            )
            csl_rows = [
                (
                    f"2026-12-{(1 + (i // 100)):02d}",
                    f"23{(i % 20):02d}",
                    f"run_{(i // 20) % 5}",
                    "v4",
                    "2026-12-21",
                    "2026-12-26",
                    "2026-12-26",
                    100.0,
                    101.0 + i * 0.01,
                    1.0,
                    1.0,
                    0.01,
                    15.0,
                    0.0085,
                    0.002,
                    "market",
                    0.0065,
                    0.5,
                    "test",
                    "rc_1",
                    "2026-12-21 00:00:00",
                )
                for i in range(500)
            ]
            csl_ph = ", ".join(["?"] * 21)
            d1_conn.executemany(f"INSERT INTO canonical_selection_labels_v4 ({csl_cols}) VALUES ({csl_ph})", csl_rows)
            pg_raw.executemany(f"INSERT INTO canonical_selection_labels_v4 ({csl_cols}) VALUES ({csl_ph})", csl_rows)
            d1_conn.commit()
            pg_raw.commit()

            class _StepCountingSqliteReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.page_steps: list[int] = []
                    self.observed_limits: list[int] = []
                    self.query_sqls: list[str] = []
                    self.explain_calls = 0

                def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
                    self.explain_calls += 1
                    return super().explain(sql, params)

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.query_sqls.append(sql)
                    if "LIMIT ?" in sql and params:
                        self.observed_limits.append(int(params[-1]))
                    ticks = [0]

                    def _progress() -> int:
                        ticks[0] += 1
                        return 0

                    self._conn.set_progress_handler(_progress, 10)
                    try:
                        res = super().query(sql, params)
                    finally:
                        self._conn.set_progress_handler(None, 0)
                    self.page_steps.append(ticks[0])
                    return res

            for tbl, expected_cnt in (
                ("price_horizon_labels_v1", len(unique_phl)),
                ("selection_reference_snapshots_v1", len(srs_rows)),
                ("canonical_selection_labels_v4", len(csl_rows)),
            ):
                reader = _StepCountingSqliteReader(d1_conn)
                guarded = pg_d1_reader.GuardedD1Reader(reader, max_rows_read_per_run=1_000_000)
                spec = parity.discover_table_specs_from_sqlite(d1_conn, tables=[tbl])[0]
                d1_ck = parity.compute_sqlite_table_checksum(guarded, spec, page_size=50)
                pg_ck = parity.compute_pg_table_checksum(_PgShimConnection(pg_raw), spec, page_size=50)

                self.assertEqual(d1_ck.row_count, expected_cnt)
                self.assertEqual(pg_ck.row_count, expected_cnt)
                self.assertEqual(d1_ck.checksum, pg_ck.checksum)
                # At least 10 pages executed; page 2+ MUST use row-value seek (NOT OR disjunction)
                self.assertGreaterEqual(len(reader.page_steps), 10)
                page2_plus_sqls = reader.query_sqls[1:]
                self.assertTrue(all(") > (" in s for s in page2_plus_sqls), f"Expected row-value seek on {tbl}")
                self.assertTrue(all(" OR " not in s for s in page2_plus_sqls), f"OR disjunction regressed on {tbl}")
                # Constant per-page VM work: later pages MUST NOT grow linearly (old bug was >5x on page 10!)
                # Compare full 50-row pages (page 2 vs penultimate full page)
                baseline_steps = max(1, reader.page_steps[1])
                later_full_steps = max(reader.page_steps[2:-1])
                self.assertLessEqual(
                    later_full_steps,
                    baseline_steps * 2.0,
                    f"{tbl} per-page VM steps grew linearly: page2={baseline_steps}, max_later={later_full_steps}, all={reader.page_steps}",
                )
                # EXPLAIN cache: 10+ pages share 1 page-2+ SQL template -> only 2 EXPLAINs total!
                self.assertLessEqual(reader.explain_calls, 2)
                self.assertGreaterEqual(guarded.explain_cache_hits, 8)

            # Verify default page_size (NO explicit page_size override) enforces <= 1,000 LIMIT on a 1,500-row table!
            d1_conn.execute("CREATE TABLE big_default_cap_tbl (id INTEGER PRIMARY KEY, v TEXT)")
            d1_conn.executemany(
                "INSERT INTO big_default_cap_tbl (id, v) VALUES (?, ?)",
                [(i, f"row_{i}") for i in range(1, 1501)],
            )
            d1_conn.commit()
            cap_reader = _StepCountingSqliteReader(d1_conn)
            cap_guarded = pg_d1_reader.GuardedD1Reader(cap_reader, max_rows_read_per_run=1_000_000)
            cap_spec = parity.discover_table_specs_from_sqlite(d1_conn, tables=["big_default_cap_tbl"])[0]
            cap_ck = parity.compute_sqlite_table_checksum(cap_guarded, cap_spec)
            self.assertEqual(cap_ck.row_count, 1500)
            self.assertTrue(
                all(lim <= 1_000 for lim in cap_reader.observed_limits),
                f"Observed weekly LIMIT > 1,000: {cap_reader.observed_limits}",
            )
            self.assertGreaterEqual(len(cap_reader.observed_limits), 3)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f2_composite_pk_l2_batching_and_explain_cache_slash_d1_http_calls(self) -> None:
        """CR r5 F2 (SPEC §15-7): 200-row L2 composite-PK sampling batches <= 100 bound params/query
        (4 batches for 2-col, 7 for 3-col, 8 for 4-col), 0 SCAN, and caches EXPLAIN per SQL template."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # 220 rows in 2-col PK (`price_horizon_labels_v1`) and 3-col PK (`selection_reference_snapshots_v1`)
            phl_cols = (
                "stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, "
                "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version"
            )
            phl_rows = [
                (2300 + i, "2026-12-20", "2026-12-21", 10.0 + i, 1.0, "2026-12-26", 11.0 + i, 1.0, "2026-12-26", "test", "v1")
                for i in range(220)
            ]
            phl_ph = ", ".join(["?"] * 11)
            d1_conn.executemany(f"INSERT INTO price_horizon_labels_v1 ({phl_cols}) VALUES ({phl_ph})", phl_rows)
            pg_raw.executemany(f"INSERT INTO price_horizon_labels_v1 ({phl_cols}) VALUES ({phl_ph})", phl_rows)

            srs_cols = (
                "signal_date, symbol, producer_run_id, hard_gate_passed, hard_gate_reason, "
                "feature_available, strategy_labeled, strategy_selected, selection_stage, "
                "strategy_registry_checksum, feature_contract_version"
            )
            srs_rows = [
                ("2026-12-20", f"23{(i % 220):03d}", "run_1", 1, "ok", 1, 1, 1, "final", "chk_1", "fc_1")
                for i in range(220)
            ]
            srs_ph = ", ".join(["?"] * 11)
            d1_conn.executemany(f"INSERT INTO selection_reference_snapshots_v1 ({srs_cols}) VALUES ({srs_ph})", srs_rows)
            pg_raw.executemany(f"INSERT INTO selection_reference_snapshots_v1 ({srs_cols}) VALUES ({srs_ph})", srs_rows)
            # Mutate 1 row in PG on selection_reference_snapshots_v1 to prove batched L2 still catches cell diffs!
            pg_raw.execute(
                "UPDATE selection_reference_snapshots_v1 SET hard_gate_reason = 'mutated_diff' "
                "WHERE signal_date = '2026-12-20' AND symbol = '23005' AND producer_run_id = 'run_1'"
            )
            d1_conn.commit()
            pg_raw.commit()

            class _CountingReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.query_calls = 0
                    self.explain_calls = 0
                    self.max_params_seen = 0

                def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
                    self.explain_calls += 1
                    self.max_params_seen = max(self.max_params_seen, len(params))
                    return super().explain(sql, params)

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.query_calls += 1
                    self.max_params_seen = max(self.max_params_seen, len(params))
                    return super().query(sql, params)

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)

            # 1) 2-col PK (200 sampled rows -> 4 batches of 50 = 100 params/batch, 1 cached EXPLAIN!)
            r2 = _CountingReader(d1_conn)
            g2 = pg_d1_reader.GuardedD1Reader(r2, max_rows_read_per_run=1_000_000)
            spec2 = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides=ov, small_tables_allowlist=sm, tables=["price_horizon_labels_v1"]
            )[0]
            l2_2col = parity.run_table_l2(
                spec2,
                d1_reader=g2,
                pg_conn=_PgShimConnection(pg_raw),
                run_id="f2-2col",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                sample_size=200,
            )
            self.assertEqual(l2_2col.status, "ok")
            self.assertEqual(l2_2col.metrics["sampled_rows"], 200)
            self.assertLessEqual(r2.max_params_seen, 100)
            # 1 PK-list query + 4 batched row fetches = 5 queries (vs 201 before!)
            self.assertLessEqual(r2.query_calls, 5)
            # 1 EXPLAIN for PK list + 1 EXPLAIN for 50-row batch template = 2 EXPLAINs (3 cache hits!)
            self.assertLessEqual(r2.explain_calls, 2)
            self.assertGreaterEqual(g2.explain_cache_hits, 3)

            # 2) 3-col PK (200 sampled rows -> 7 batches: 6x33 + 1x2 = <=99 params/batch, 5 cache hits!)
            r3 = _CountingReader(d1_conn)
            g3 = pg_d1_reader.GuardedD1Reader(r3, max_rows_read_per_run=1_000_000)
            spec3 = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides=ov, small_tables_allowlist=sm, tables=["selection_reference_snapshots_v1"]
            )[0]
            l2_3col = parity.run_table_l2(
                spec3,
                d1_reader=g3,
                pg_conn=_PgShimConnection(pg_raw),
                run_id="f2-3col",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                sample_size=200,
            )
            self.assertLessEqual(r3.max_params_seen, 100)
            self.assertLessEqual(r3.query_calls, 8)
            self.assertLessEqual(r3.explain_calls, 3)
            self.assertGreaterEqual(g3.explain_cache_hits, 5)
            # Verify mutated row is caught if sampled (with 220 rows and sample_size=220 -> 100% sampled)
            l2_all = parity.run_table_l2(
                spec3,
                d1_reader=pg_d1_reader.GuardedD1Reader(pg_d1_reader.SqliteLearningD1Reader(d1_conn)),
                pg_conn=_PgShimConnection(pg_raw),
                run_id="f2-3col-diff",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                sample_size=220,
            )
            self.assertEqual(l2_all.status, "diff")
            self.assertEqual(l2_all.diff_count, 1)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f2_http_429_rate_limit_preserves_cursor_with_300s_retry_distinct_from_7429_overload(self) -> None:
        """CR r5 F2 (SPEC §15-7): HTTP 429 (`D1RateLimit429Error`) returns status='rate_limited' with
        next_cursor + retry_after_sec=300 and resumes cleanly, distinct from D1 7429 overload (`stopped`)."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, tables=["composite_labels", "predictions"])

            class _RateLimitOnPredictionsReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "predictions" in sql:
                        raise parity.D1RateLimit429Error(retry_after_seconds=300)
                    return super().query(sql, params)

            rep1 = parity.run_parity(
                table_specs=specs,
                d1_reader=_RateLimitOnPredictionsReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="f2-429-seg1",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep1.status, "rate_limited")
            self.assertEqual(rep1.error_class, "d1_http_429_rate_limited")
            self.assertEqual(rep1.retry_after_sec, 300)
            self.assertFalse(rep1.complete)
            self.assertFalse(rep1.acceptance)
            self.assertEqual(rep1.tables_checked, 1)
            self.assertEqual(rep1.next_cursor, "composite_labels")

            # Resume from preserved cursor -> finishes `predictions` cleanly!
            rep2 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="f2-429-seg2",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 5, 0, tzinfo=timezone.utc),
                cursor=rep1.next_cursor,
            )
            self.assertEqual(rep2.status, "ok")
            self.assertTrue(rep2.complete)
            self.assertTrue(rep2.acceptance)
            self.assertEqual(rep2.tables_checked, 1)

            # Contrast: D1 7429 overload still returns status='stopped' with retry_after_sec=None
            class _Overload7429Reader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "predictions" in sql:
                        raise parity.D1OverloadStopError("d1_overload_7429")
                    return super().query(sql, params)

            rep_7429 = parity.run_parity(
                table_specs=specs,
                d1_reader=_Overload7429Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="f2-7429-stop",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_7429.status, "stopped")
            self.assertEqual(rep_7429.error_class, "d1_overload_7429")
            self.assertIsNone(rep_7429.retry_after_sec)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_s1_skipped_reason_counts_and_s3_bigint_non_integer_float_guard(self) -> None:
        """CR r5 S1 & S3: report exposes skipped_reason_counts; BIGINT rejects non-integer float 1.5 vs 1."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            d1_conn.execute("CREATE TABLE unindexed_s1 (id INTEGER PRIMARY KEY, note TEXT)")
            pg_raw.execute("CREATE TABLE unindexed_s1 (id INTEGER PRIMARY KEY, note TEXT)")
            d1_conn.commit()
            pg_raw.commit()
            pred_spec = parity.discover_table_specs_from_sqlite(d1_conn, tables=["predictions"])[0]
            skip_spec = parity.TableParitySpec(
                name="unindexed_s1",
                pk_columns=("id",),
                columns=(parity.ColumnSpec("id", "BIGINT", is_pk=True), parity.ColumnSpec("note", "TEXT")),
                window=None,
                allow_small_table_scan=False,
            )
            rep = parity.run_parity(
                table_specs=[pred_spec, skip_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "ok")
            self.assertEqual(rep.tables_checked, 1)
            self.assertEqual(rep.tables_skipped, 1)
            self.assertEqual(rep.skipped_reason_counts, {"no_indexed_window": 1})
            self.assertEqual(rep.to_dict()["skipped_reason_counts"], {"no_indexed_window": 1})

            # S3: BIGINT column MUST NOT truncate 1.5 -> 1 as equal, while exact 1.0 == 1 still passes
            col_big = parity.ColumnSpec("qty", "BIGINT")
            ok_int, _, _ = parity.compare_cell_values(1.0, 1, col_big)
            self.assertTrue(ok_int)
            ok_frac, reason_frac, _ = parity.compare_cell_values(1.5, 1, col_big)
            self.assertFalse(ok_frac)
            self.assertEqual(reason_frac, "int_parse_mismatch")
            self.assertNotEqual(
                parity.canonicalize_cell_bytes(1.5, col_big),
                parity.canonicalize_cell_bytes(1, col_big),
            )
            self.assertEqual(
                parity.canonicalize_cell_bytes(1.0, col_big),
                parity.canonicalize_cell_bytes(1, col_big),
            )
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR6FixF1DailyWindowAndVacuous(unittest.TestCase):
    """CR r6 F1 (SPEC 12/22 Supplement #1 & #4):
    1) Per-table `daily_window_days`: 8 late-maturing tables default to 28 days (JSON override wins when set);
       other tables remain 3 days. Corrupting 1 row 10 days ago on late-maturing tables MUST be caught!
    2) When both D1 and PG have 0 rows inside a daily window, layer/run status MUST be `vacuous`
       (NEVER `ok`, NEVER `acceptance=True` for unexpected empty tables or all-vacuous runs).
    """

    def test_f1_per_table_daily_window_days_28d_for_8_late_maturing_tables_and_json_override(self) -> None:
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        conn = sqlite3.connect(":memory:")
        try:
            conn.executescript(ddl_sql)
            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(conn, overrides=ov, small_tables_allowlist=sm)
            by_name = {s.name: s for s in specs}

            expected_10 = {
                "price_horizon_labels_v1",
                "price_horizon_labels_v2",
                "price_horizon_label_rejections_v1",
                "price_horizon_label_rejections_v2",
                "canonical_selection_outcomes_v1",
                "canonical_selection_labels_v4",
                "canonical_selection_label_rejections_v4",
                "meta_shadow_decisions",
                "strategy_evidence_rebuild_runs_v5",
                "strategy_marginal_edge_dates_v4",
            }
            self.assertEqual(parity.DEFAULT_LATE_MATURING_TABLES, expected_10)
            self.assertEqual(parity.DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS, 28)

            # All 10 late-maturing tables MUST resolve effective daily window = 28 days (not crushed to 3!)
            for tbl in sorted(expected_10):
                spec = by_name[tbl]
                self.assertEqual(
                    parity.effective_daily_window_days(spec, daily_window_days=3),
                    28,
                    f"{tbl} must default to 28-day daily window",
                )
                branches = parity._resolve_window_branches(
                    spec,
                    run_date="2026-12-20",
                    now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                    daily_window_days=3,
                    dialect="sqlite",
                )
                self.assertIsNotNone(branches)
                # Cutoff for 2026-12-20 minus 28 days = 2026-11-22 (NOT 2026-12-17!)
                self.assertTrue(
                    any("2026-11-22" in str(p) for _, params in (branches or []) for p in params),
                    f"{tbl} branches did not use 28-day cutoff 2026-11-22: {branches}",
                )

            # Non-late-maturing tables stay 3 days!
            self.assertEqual(parity.effective_daily_window_days(by_name["predictions"], daily_window_days=3), 3)

            # Explicit JSON `daily_window_days` takes precedence over fallback!
            custom_ov = {
                **ov,
                "price_horizon_labels_v2": {**ov["price_horizon_labels_v2"], "daily_window_days": 35},
                "predictions": {
                    "window_mode": "date_lookback",
                    "window_column": "prediction_date",
                    "window_days": 30,
                    "daily_window_days": 7,
                },
            }
            custom_specs = parity.discover_table_specs_from_sqlite(
                conn,
                overrides=custom_ov,
                small_tables_allowlist=sm,
                tables=["price_horizon_labels_v2", "predictions"],
            )
            custom_by_name = {s.name: s for s in custom_specs}
            self.assertEqual(parity.effective_daily_window_days(custom_by_name["price_horizon_labels_v2"], 3), 35)
            self.assertEqual(parity.effective_daily_window_days(custom_by_name["predictions"], 3), 7)
        finally:
            conn.close()

    def test_f1_corrupt_10_days_ago_row_on_late_maturing_tables_detected_in_daily_parity(self) -> None:
        """CR r6 F1 required test: corrupting 1 row 10 days ago on late-maturing tables
        (`price_horizon_labels_v2`, `canonical_selection_outcomes_v1`) MUST be caught by daily parity
        (fails immediately if reverted to 3-day window!)."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # Seed 1 row dated 10 days before run_date=2026-12-20 (i.e. 2026-12-10) in both late-maturing tables.
            # Notice there are ZERO rows in the last 3 days (2026-12-17..2026-12-20)!
            ten_days_ago = "2026-12-10"
            phl2_cols = (
                "stock_id, horizon_days, price_date, entry_date, entry_raw_open, entry_adjustment_factor, "
                "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version"
            )
            phl2_row = (2330, 5, ten_days_ago, "2026-12-11", 100.0, 1.0, "2026-12-18", 105.0, 1.0, "2026-12-18", "test", "v2")
            d1_conn.execute(f"INSERT INTO price_horizon_labels_v2 ({phl2_cols}) VALUES ({', '.join(['?']*12)})", phl2_row)
            pg_raw.execute(f"INSERT INTO price_horizon_labels_v2 ({phl2_cols}) VALUES ({', '.join(['?']*12)})", phl2_row)
            # Corrupt exit_raw_close in PG (10 days ago!)
            pg_raw.execute(
                "UPDATE price_horizon_labels_v2 SET exit_raw_close = 999.0 WHERE stock_id = 2330 AND horizon_days = 5 AND price_date = ?",
                (ten_days_ago,),
            )

            cso_cols = (
                "signal_date, symbol, producer_run_id, horizon_days, label_schema_version, "
                "entry_date, exit_date, outcome_known_date, gross_return, transaction_cost_bps, "
                "absolute_return_net, benchmark_return_net, benchmark_scope, residual_return_net, "
                "cross_section_rank, adjustment_source, reference_contract_version"
            )
            cso_row = (
                ten_days_ago, "2330", "run_1", 5, "canonical-strategy-selection-outcome-v1",
                "2026-12-11", "2026-12-18", "2026-12-18", 0.05, 15.0,
                0.0485, 0.002, "market", 0.0465,
                0.8, "test", "rc_1",
            )
            d1_conn.execute(f"INSERT INTO canonical_selection_outcomes_v1 ({cso_cols}) VALUES ({', '.join(['?']*17)})", cso_row)
            pg_raw.execute(f"INSERT INTO canonical_selection_outcomes_v1 ({cso_cols}) VALUES ({', '.join(['?']*17)})", cso_row)
            # Corrupt absolute_return_net in PG (10 days ago!)
            pg_raw.execute(
                "UPDATE canonical_selection_outcomes_v1 SET absolute_return_net = -0.5 WHERE signal_date = ? AND symbol = '2330'",
                (ten_days_ago,),
            )
            d1_conn.commit()
            pg_raw.commit()

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                tables=["price_horizon_labels_v2", "canonical_selection_outcomes_v1"],
            )
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r7-f1-10d-corrupt",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "diff")
            self.assertFalse(rep.acceptance)
            self.assertEqual(rep.tables_checked, 2)
            self.assertEqual(rep.tables_vacuous, 0)
            self.assertEqual(rep.tables_with_diff, 2)
            self.assertEqual(sorted(rep.diff_tables), ["canonical_selection_outcomes_v1", "price_horizon_labels_v2"])
            self.assertGreaterEqual(rep.diff_count, 2)
            # Verify 0 SCAN EXPLAIN plans and 28-day window recorded in layer metrics
            self.assertGreater(rep.explain_plans_verified, 0)
            for layer_res in rep.results:
                self.assertEqual(layer_res.metrics.get("daily_window_days"), 28)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f1_zero_rows_both_sides_is_vacuous_never_ok_and_respects_expected_empty_reason(self) -> None:
        """CR r6 F1 required test: 0 rows on both D1 & PG inside daily window MUST be `vacuous`,
        NEVER `ok` and NEVER `acceptance=True` (unless all empty tables have approved `expected_empty_reason`
        AND >= 1 non-vacuous table passed)."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            # Create a second table that has 0 rows inside the 3-day window (only an old row from 60 days ago).
            for c in (d1_conn, pg_raw):
                c.execute(
                    "CREATE TABLE quiet_daily_tbl ("
                    "id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, score REAL, updated_at TEXT);"
                )
                c.execute("CREATE INDEX idx_quiet_daily_tbl_date ON quiet_daily_tbl(signal_date);")
                c.execute(
                    "INSERT INTO quiet_daily_tbl (id, signal_date, score, updated_at) "
                    "VALUES (1, '2026-10-01', 1.25, '2026-10-01 05:00:00')"
                )
                c.commit()

            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides={},
                tables=["predictions", "quiet_daily_tbl"],
            )
            quiet_only = [s for s in specs if s.name == "quiet_daily_tbl"]

            # 1) Single empty-window table -> ALL layers `vacuous`, run status `vacuous`, acceptance=False!
            #    With CR r7 F1 data-proven probe, matching historical last date is recorded as `no_new_rows_since:2026-10-01`,
            #    yet because tables_checked == 0 (all-vacuous run), status is STILL `vacuous` and acceptance=False!
            rep_vac = parity.run_parity(
                table_specs=quiet_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r7-f1-vac-only",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_vac.status, "vacuous")
            self.assertEqual(rep_vac.error_class, "vacuous_window")
            self.assertFalse(rep_vac.acceptance)
            self.assertEqual(rep_vac.tables_checked, 0)
            self.assertEqual(rep_vac.tables_vacuous, 1)
            self.assertEqual(rep_vac.vacuous_tables, ["quiet_daily_tbl"])
            self.assertEqual(rep_vac.expected_empty_tables, ["quiet_daily_tbl"])
            self.assertEqual(rep_vac.unexpected_vacuous_tables, [])
            self.assertEqual(rep_vac.vacuous_reason_counts, {"no_new_rows_since:2026-10-01": 1})
            for lr in rep_vac.results:
                self.assertEqual(lr.status, "vacuous")
                self.assertTrue(lr.metrics.get("vacuous"))
                self.assertEqual(lr.metrics.get("vacuous_reason"), "no_new_rows_since:2026-10-01")
            # DB persistence MUST NEVER write status='ok' for vacuous layers!
            db_rows = pg_raw.execute(
                "SELECT level, status, metrics_json FROM parity_runs_v1 WHERE run_id = 'r7-f1-vac-only'"
            ).fetchall()
            self.assertEqual(len(db_rows), 3)
            for _lvl, db_status, m_json in db_rows:
                self.assertEqual(db_status, "skipped")
                self.assertNotEqual(db_status, "ok")
                parsed_m = json.loads(m_json)
                self.assertEqual(parsed_m.get("parity_status"), "vacuous")
                self.assertTrue(parsed_m.get("vacuous"))

            # 2) Mix of 1 active passing table + 1 table whose PG last date DIFFERS from D1 ->
            #    MUST NOT be exempted: stays unexpected vacuous, status='vacuous', acceptance=False!
            pg_raw.execute("UPDATE quiet_daily_tbl SET signal_date = '2026-09-15' WHERE id = 1")
            pg_raw.commit()
            rep_mixed_unexp = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r7-f1-mixed-unexp",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_mixed_unexp.status, "vacuous")
            self.assertFalse(rep_mixed_unexp.acceptance)
            self.assertEqual(rep_mixed_unexp.tables_checked, 1)
            self.assertEqual(rep_mixed_unexp.tables_vacuous, 1)
            self.assertEqual(rep_mixed_unexp.unexpected_vacuous_tables, ["quiet_daily_tbl"])
            # Restore matching historical date
            pg_raw.execute("UPDATE quiet_daily_tbl SET signal_date = '2026-10-01' WHERE id = 1")
            pg_raw.commit()

            # 3) Same mix WITH explicit approved `expected_empty_reasons` -> status='ok', acceptance=True,
            #    while still reporting `tables_vacuous=1`, `expected_empty_tables`, and reason count!
            rep_mixed_exp = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r7-f1-mixed-exp",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                expected_empty_reasons={"quiet_daily_tbl": "non_trading_day_or_rare_event"},
            )
            self.assertEqual(rep_mixed_exp.status, "ok")
            self.assertTrue(rep_mixed_exp.acceptance)
            self.assertEqual(rep_mixed_exp.tables_checked, 1)
            self.assertEqual(rep_mixed_exp.tables_vacuous, 1)
            self.assertEqual(rep_mixed_exp.unexpected_vacuous_tables, [])
            self.assertEqual(rep_mixed_exp.expected_empty_tables, ["quiet_daily_tbl"])
            self.assertEqual(rep_mixed_exp.vacuous_reason_counts, {"non_trading_day_or_rare_event": 1})

            # 4) Even if ALL tables have expected_empty_reasons, 0 non-vacuous tables checked -> vacuous & acceptance=False!
            rep_all_exp_empty = parity.run_parity(
                table_specs=quiet_only,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r7-f1-all-exp-empty",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
                expected_empty_reasons={"quiet_daily_tbl": "unwritten_table"},
            )
            self.assertEqual(rep_all_exp_empty.status, "vacuous")
            self.assertFalse(rep_all_exp_empty.acceptance)
            self.assertEqual(rep_all_exp_empty.tables_checked, 0)
            self.assertEqual(rep_all_exp_empty.tables_vacuous, 1)
            self.assertEqual(rep_all_exp_empty.expected_empty_tables, ["quiet_daily_tbl"])
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR7FixesF1DataProvenVacuousAndF2SingleScanL0L1(unittest.TestCase):
    """CR r7 mandatory fixes:
    - F1: Data-proven vacuous classification (`table_empty` / `no_new_rows_since:<date>`) via indexed
      whole-table MAX probe (0 SCAN), NEVER exempting the 8 late-maturing 28d tables and NEVER exempting
      D1 vs PG last-date mismatch or one-side-empty tables.
    - F2: Eliminate duplicate L0 window scan by reusing L1's `__row_count` + PK MIN/MAX.
    """

    def test_f1_data_proven_empty_and_historical_pass_while_pg_mismatch_and_8_late_maturing_block(self) -> None:
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # Seed:
            # - `predictions`: 1 active row in 3d window (2026-12-18) -> ok
            # - `model_health_daily`: 1 historical row on 2026-12-10 in BOTH D1 & PG -> no_new_rows_since:2026-12-10
            # - `ga_optimizer_shadow_runs_v1`: 0 rows in BOTH D1 & PG -> table_empty
            d1_conn.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) "
                "VALUES (1, 2330, 'm1', '2026-12-18 05:00:00', '2026-12-18')"
            )
            pg_raw.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) "
                "VALUES (1, 2330, 'm1', '2026-12-18 05:00:00', '2026-12-18')"
            )
            d1_conn.execute(
                "INSERT INTO model_health_daily (date, model_name) "
                "VALUES ('2026-12-10', 'm1')"
            )
            pg_raw.execute(
                "INSERT INTO model_health_daily (date, model_name) "
                "VALUES ('2026-12-10', 'm1')"
            )
            d1_conn.commit()
            pg_raw.commit()

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)

            # 1) Active + matching historical (`no_new_rows_since:2026-12-10`) + whole-table empty (`table_empty`) -> acceptance=True!
            specs_ok = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                estimated_rows_by_table={t: 0 for t in sm},
                tables=["predictions", "model_health_daily", "ga_optimizer_shadow_runs_v1"],
            )
            rep_ok = parity.run_parity(
                table_specs=specs_ok,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f1-data-proven-ok",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_ok.status, "ok")
            self.assertTrue(rep_ok.acceptance)
            self.assertEqual(rep_ok.tables_checked, 1)
            self.assertEqual(rep_ok.tables_vacuous, 2)
            self.assertEqual(rep_ok.unexpected_vacuous_tables, [])
            self.assertEqual(
                sorted(rep_ok.expected_empty_tables),
                ["ga_optimizer_shadow_runs_v1", "model_health_daily"],
            )
            self.assertEqual(
                rep_ok.vacuous_reason_counts,
                {"no_new_rows_since:2026-12-10": 1, "table_empty": 1},
            )
            # Exempted tables MUST still have layer status='vacuous' (DB status='skipped', NEVER 'ok')!
            vac_layers = [r for r in rep_ok.results if r.table_name != "predictions"]
            self.assertTrue(all(r.status == "vacuous" for r in vac_layers))

            # 2a) PG last date != D1 last date -> MUST block acceptance!
            pg_raw.execute(
                "UPDATE model_health_daily SET date = '2026-12-08' WHERE model_name = 'm1'"
            )
            pg_raw.commit()
            rep_mismatch = parity.run_parity(
                table_specs=specs_ok,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f1-pg-date-mismatch",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_mismatch.status, "vacuous")
            self.assertFalse(rep_mismatch.acceptance)
            self.assertEqual(rep_mismatch.unexpected_vacuous_tables, ["model_health_daily"])

            # 2b) One side empty while other side has historical row -> MUST block acceptance!
            pg_raw.execute("DELETE FROM model_health_daily")
            pg_raw.commit()
            rep_one_empty = parity.run_parity(
                table_specs=specs_ok,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f1-one-side-empty",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_one_empty.status, "vacuous")
            self.assertFalse(rep_one_empty.acceptance)
            self.assertEqual(rep_one_empty.unexpected_vacuous_tables, ["model_health_daily"])
            # Restore matching historical row
            pg_raw.execute(
                "INSERT INTO model_health_daily (date, model_name) "
                "VALUES ('2026-12-10', 'm1')"
            )
            pg_raw.commit()

            # 3a) Late-maturing 28d table (`price_horizon_labels_v2`) whole-table EMPTY -> MUST STILL block!
            specs_late = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                estimated_rows_by_table={t: 0 for t in sm},
                tables=["predictions", "price_horizon_labels_v2"],
            )
            rep_late_empty = parity.run_parity(
                table_specs=specs_late,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f1-late-empty",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_late_empty.status, "vacuous")
            self.assertFalse(rep_late_empty.acceptance)
            self.assertEqual(rep_late_empty.unexpected_vacuous_tables, ["price_horizon_labels_v2"])

            # 3b) Late-maturing 28d table with matching OLD date (40 days ago, outside 28d) -> STILL MUST block!
            phl2_cols = (
                "stock_id, horizon_days, price_date, entry_date, entry_raw_open, entry_adjustment_factor, "
                "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version"
            )
            old_row = (2330, 5, "2026-11-01", "2026-11-02", 100.0, 1.0, "2026-11-09", 105.0, 1.0, "2026-11-09", "test", "v2")
            d1_conn.execute(f"INSERT INTO price_horizon_labels_v2 ({phl2_cols}) VALUES ({', '.join(['?']*12)})", old_row)
            pg_raw.execute(f"INSERT INTO price_horizon_labels_v2 ({phl2_cols}) VALUES ({', '.join(['?']*12)})", old_row)
            d1_conn.commit()
            pg_raw.commit()
            rep_late_old = parity.run_parity(
                table_specs=specs_late,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f1-late-old",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_late_old.status, "vacuous")
            self.assertFalse(rep_late_old.acceptance)
            self.assertEqual(rep_late_old.unexpected_vacuous_tables, ["price_horizon_labels_v2"])
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f2_l0_reuses_l1_without_duplicate_d1_window_scan(self) -> None:
        """CR r7 F2: daily run executes L1 once and derives L0 from L1's __row_count + PK MIN/MAX
        (0 duplicate L0 D1 queries; fails immediately if a duplicate L0 scan is reintroduced)."""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides={}, tables=["predictions"])

            class _SqlCountingReader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.executed_sqls: list[str] = []

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.executed_sqls.append(sql)
                    return super().query(sql, params)

            reader = _SqlCountingReader(d1_conn)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=reader,
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f2-no-dup-l0",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "ok")
            self.assertTrue(rep.acceptance)
            by_lvl = {r.level: r for r in rep.results}
            self.assertEqual(set(by_lvl.keys()), {"L0", "L1", "L2"})
            # L0 MUST be reused from L1 with rows_read == 0!
            self.assertTrue(by_lvl["L0"].metrics.get("reused_from_l1"))
            self.assertEqual(by_lvl["L0"].rows_read, 0)
            self.assertEqual(by_lvl["L0"].metrics["d1_count"], by_lvl["L0"].metrics["pg_count"])
            self.assertGreater(by_lvl["L0"].metrics["d1_count"], 0)
            # Only 1 COUNT(*) aggregate query (L1 chunk 0) executed on D1 — NEVER 2!
            count_sqls = [s for s in reader.executed_sqls if "COUNT(*) AS __row_count" in s]
            self.assertEqual(len(count_sqls), 1, f"Expected single L1 COUNT(*), got {len(count_sqls)}: {count_sqls}")
            self.assertEqual(
                len([s for s in reader.executed_sqls if "__pk_min_" in s]),
                0,
                "Duplicate standalone L0 query must not run when L1 provides exact count & PK bounds",
            )
            # Total D1 queries for predictions (1 L1 chunk + 1 L2 PK fetch + 1 L2 row fetch) == 3!
            self.assertEqual(len(reader.executed_sqls), 3)

            # Verify L0 still detects row_count diff when an in-window row is deleted from PG!
            pg_raw.execute("DELETE FROM predictions WHERE id = (SELECT MAX(id) FROM predictions)")
            pg_raw.commit()
            rep_diff = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-f2-l0-diff",
                run_date="2026-12-20",
                now_utc=datetime(2026, 12, 20, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_diff.status, "diff")
            diff_by_lvl = {r.level: r for r in rep_diff.results}
            self.assertEqual(diff_by_lvl["L0"].status, "diff")
            self.assertTrue(diff_by_lvl["L0"].metrics.get("reused_from_l1"))
            self.assertEqual(diff_by_lvl["L0"].metrics["count_delta"], 1)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f1_145_real_tables_sample_achieves_daily_acceptance_true(self) -> None:
        """CR r7 F1 required CI test: realistic 145-table learning.sql sample (all 8 late-maturing tables
        seeded inside 28d window + active daily table + matching historical table + empty/unwritten tables)
        runs `mode=daily` and achieves `status='ok'`, `acceptance=True`, `diff_count=0`, 0 SCAN."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            ten_days_ago = "2026-12-08"
            inserts: list[tuple[str, tuple[Any, ...]]] = [
                (
                    "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) VALUES (?,?,?,?,?)",
                    (1, 2330, "m1", "2026-12-18 05:00:00", "2026-12-18"),
                ),
                (
                    "INSERT INTO persona_opinions (date, symbol) VALUES (?,?)",
                    ("2026-12-10", "2330"),
                ),
                (
                    "INSERT INTO strategy_marginal_edge_dates_v4 (run_id, signal_date, created_at) VALUES (?,?,?)",
                    ("late-r1", "2026-12-10", "2026-12-18 05:00:00"),
                ),
                (
                    "INSERT INTO strategy_evidence_rebuild_runs_v5 (signal_date, status, updated_at) VALUES (?,?,?)",
                    ("2026-12-10", "success", "2026-12-18 05:00:00"),
                ),
                (
                    "INSERT INTO canonical_selection_label_rejections_v4 "
                    "(signal_date, symbol, producer_run_id, reason_code, as_of_date) VALUES (?,?,?,?,?)",
                    (ten_days_ago, "2330", "r1", "thin", "2026-12-18"),
                ),
                (
                    "INSERT INTO canonical_selection_labels_v4 "
                    "(signal_date, symbol, producer_run_id, entry_date, exit_date, outcome_known_date, "
                    "entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor, "
                    "gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net, "
                    "benchmark_scope, residual_return_net, cross_section_rank, adjustment_source, reference_contract_version) "
                    "VALUES (" + ",".join(["?"] * 19) + ")",
                    (
                        ten_days_ago, "2330", "r1", "2026-12-09", "2026-12-16", "2026-12-16",
                        100.0, 102.0, 1.0, 1.0, 0.02, 15.0, 0.0185, 0.005, "market", 0.0135, 0.7, "test", "rc1",
                    ),
                ),
                (
                    "INSERT INTO canonical_selection_outcomes_v1 "
                    "(signal_date, symbol, producer_run_id, horizon_days, entry_date, exit_date, outcome_known_date, "
                    "gross_return, transaction_cost_bps, absolute_return_net, benchmark_return_net, "
                    "benchmark_scope, residual_return_net, cross_section_rank, adjustment_source, reference_contract_version) "
                    "VALUES (" + ",".join(["?"] * 16) + ")",
                    (
                        ten_days_ago, "2330", "r1", 5, "2026-12-09", "2026-12-16", "2026-12-16",
                        0.02, 15.0, 0.0185, 0.005, "market", 0.0135, 0.7, "test", "rc1",
                    ),
                ),
                (
                    "INSERT INTO meta_shadow_decisions (decision_id, policy_id, business_date) VALUES (?,?,?)",
                    ("dec-1", "pol-1", ten_days_ago),
                ),
                (
                    "INSERT INTO price_horizon_label_rejections_v1 "
                    "(stock_id, price_date, entry_date, exit_date, rejection_reason, source, projection_version) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (2330, ten_days_ago, "2026-12-09", "2026-12-16", "gap", "test", "v1"),
                ),
                (
                    "INSERT INTO price_horizon_label_rejections_v2 "
                    "(stock_id, price_date, horizon_days, entry_date, exit_date, rejection_reason, source, projection_version) "
                    "VALUES (?,?,?,?,?,?,?,?)",
                    (2330, ten_days_ago, 5, "2026-12-09", "2026-12-16", "gap", "test", "v2"),
                ),
                (
                    "INSERT INTO price_horizon_labels_v1 "
                    "(stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor, exit_date, "
                    "exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version) "
                    "VALUES (" + ",".join(["?"] * 11) + ")",
                    (2330, ten_days_ago, "2026-12-09", 100.0, 1.0, "2026-12-16", 102.0, 1.0, "2026-12-16", "test", "v1"),
                ),
                (
                    "INSERT INTO price_horizon_labels_v2 "
                    "(stock_id, price_date, horizon_days, entry_date, entry_raw_open, entry_adjustment_factor, "
                    "exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version) "
                    "VALUES (" + ",".join(["?"] * 12) + ")",
                    (2330, ten_days_ago, 5, "2026-12-09", 100.0, 1.0, "2026-12-16", 102.0, 1.0, "2026-12-16", "test", "v2"),
                ),
            ]
            for sql, params in inserts:
                d1_conn.execute(sql, params)
                pg_raw.execute(sql, params)
            d1_conn.commit()
            pg_raw.commit()

            expected_tables = parity.load_expected_learning_tables(required=True)
            unwritten = parity.load_unwritten_learning_tables(required=False)
            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                estimated_rows_by_table={t: 0 for t in sm},
                tables=sorted(expected_tables),
            )
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r8-145-sample-accept",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
                expected_tables=expected_tables,
                expected_empty_reasons={t: "unwritten_table" for t in unwritten},
            )
            self.assertEqual(rep.status, "ok", f"145-table daily failed: err={rep.error_class} unexp={rep.unexpected_vacuous_tables}")
            self.assertTrue(rep.acceptance)
            self.assertEqual(rep.diff_count, 0)
            self.assertEqual(rep.tables_checked, 11)  # 10 late-maturing + predictions
            self.assertEqual(rep.unexpected_vacuous_tables, [])
            self.assertEqual(rep.tables_checked + rep.tables_vacuous + rep.tables_skipped, 145)
            self.assertGreater(rep.vacuous_reason_counts.get("table_empty", 0), 100)
            self.assertGreater(rep.vacuous_reason_counts.get("unwritten_table", 0), 0)
            self.assertEqual(rep.vacuous_reason_counts.get("no_new_rows_since:2026-12-10"), 1)
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR8FixesF1TradingDayWindowAndS3ProbeGuards(unittest.TestCase):
    """CR r8 mandatory fixes & suggestions:
    - F1 (SPEC §4.3 Appendix 12/23): Daily 3-day window start = min(run_date - 3d, 2nd prev trading day)
      via `services.tw_trading_calendar.previous_trading_day` + official holiday KV; fail-closed
      (`acceptance=False`, `error_class='holiday_kv_unavailable'`) when holiday KV is unreadable;
      8 late-maturing 28d tables unchanged; empty-table justification uses the exact same start date.
    - S3: (a) Probe exception MUST NOT return `table_empty` (stays unexpected vacuous, `acceptance=False`);
          (b) Differing timestamps on whole-table probe MUST NOT be exempted (`acceptance=False`).
    """

    def test_f1_tuesday_catches_friday_predictions_written_monday_and_fails_when_pg_missing(self) -> None:
        """Friday (2026-12-11) rows written Monday (2026-12-14 07:20 TW) MUST be checked on Tuesday
        (2026-12-15 05:00 TW): matching passes, missing in PG fails with diff & acceptance=False."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # Seed Friday 2026-12-11 predictions (written Monday 2026-12-14 ~07:20 TW) on D1 & PG
            row_fri = (1, 2330, "m1", "2026-12-14 07:20:00", "2026-12-11")
            d1_conn.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) VALUES (?,?,?,?,?)",
                row_fri,
            )
            pg_raw.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) VALUES (?,?,?,?,?)",
                row_fri,
            )
            d1_conn.commit()
            pg_raw.commit()

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                tables=["predictions"],
            )

            no_holidays = lambda _k: None  # noqa: E731
            # 1) Tuesday 2026-12-15: 2nd prev trading day is Fri 2026-12-11 (< 2026-12-12) -> checks 2026-12-11!
            rep_match = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-tue-match",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=no_holidays,
            )
            self.assertEqual(rep_match.status, "ok")
            self.assertTrue(rep_match.acceptance)
            self.assertEqual(rep_match.tables_checked, 1)
            self.assertEqual(rep_match.tables_vacuous, 0)
            l0_m = next(r for r in rep_match.results if r.level == "L0")
            self.assertEqual(l0_m.metrics["d1_count"], 1)
            self.assertEqual(l0_m.metrics["pg_count"], 1)

            # 2) PG deliberately missing Friday 2026-12-11 rows -> Tuesday 2026-12-15 MUST FAIL with diff!
            pg_raw.execute("DELETE FROM predictions WHERE prediction_date = '2026-12-11'")
            pg_raw.commit()
            rep_missing = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-tue-missing-pg",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=no_holidays,
            )
            self.assertEqual(rep_missing.status, "diff")
            self.assertFalse(rep_missing.acceptance)
            self.assertGreater(rep_missing.diff_count, 0)
            self.assertIn("predictions", rep_missing.diff_tables)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f1_holiday_kv_covers_dec31_on_first_and_second_trading_day_after_holiday(self) -> None:
        """With 2027-01-01 (Fri) in official holiday KV:
        - 1st trading day after holiday (2027-01-04 Mon 05:00) MUST check 2026-12-31 rows already written.
        - 2nd trading day after holiday (2027-01-05 Tue 05:00) MUST check 2026-12-31 rows written on 1/4.
        - Empty-table justification (`no_new_rows_since:<date>`) uses the exact same extended start date!
        - 8 late-maturing 28d tables keep their 28-day window unchanged."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            d1_conn.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) "
                "VALUES (1, 2330, 'm1', '2026-12-31 18:00:00', '2026-12-31')"
            )
            # PG missing 2026-12-31 row!
            d1_conn.commit()
            pg_raw.commit()

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                tables=["predictions", "price_horizon_labels_v2"],
            )
            pred_spec = next(s for s in specs if s.name == "predictions")
            late_spec = next(s for s in specs if s.name == "price_horizon_labels_v2")

            holidays = {"holiday:2027-01-01": "New Year"}
            read_hol = lambda k: holidays.get(k)  # noqa: E731

            # Verify exact window cutoffs for 1/4 and 1/5
            s_jan4 = parity.compute_second_previous_trading_day("2027-01-04", read_holiday=read_hol)
            s_jan5 = parity.compute_second_previous_trading_day("2027-01-05", read_holiday=read_hol)
            self.assertEqual(s_jan4, "2026-12-30")
            self.assertEqual(s_jan5, "2026-12-31")
            c4, _ = parity.resolve_daily_window_cutoff(
                pred_spec,
                run_date="2027-01-04",
                now_utc=datetime(2027, 1, 3, 21, 0, 0, tzinfo=timezone.utc),
                second_prev_trading_day=s_jan4,
            )
            c5, _ = parity.resolve_daily_window_cutoff(
                pred_spec,
                run_date="2027-01-05",
                now_utc=datetime(2027, 1, 4, 21, 0, 0, tzinfo=timezone.utc),
                second_prev_trading_day=s_jan5,
            )
            self.assertEqual(c4.isoformat(), "2026-12-30")
            self.assertEqual(c5.isoformat(), "2026-12-31")
            # 28-day late-maturing table stays fixed 28 calendar days
            c_late, _ = parity.resolve_daily_window_cutoff(
                late_spec,
                run_date="2027-01-04",
                now_utc=datetime(2027, 1, 3, 21, 0, 0, tzinfo=timezone.utc),
                second_prev_trading_day=s_jan4,
            )
            self.assertEqual(c_late.isoformat(), "2026-12-07")

            # 1) 2027-01-04 (1st trading day after holiday): catches missing 2026-12-31 in PG!
            rep_jan4 = parity.run_parity(
                table_specs=[pred_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-jan4-diff",
                run_date="2027-01-04",
                now_utc=datetime(2027, 1, 3, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=read_hol,
            )
            self.assertEqual(rep_jan4.status, "diff")
            self.assertFalse(rep_jan4.acceptance)
            self.assertIn("predictions", rep_jan4.diff_tables)

            # 2) 2027-01-05 (2nd trading day after holiday, 12/31 row written on 1/4 07:20 TW): catches missing 2026-12-31!
            d1_conn.execute("UPDATE predictions SET generated_at = '2027-01-04 07:20:00' WHERE id = 1")
            d1_conn.commit()
            rep_jan5 = parity.run_parity(
                table_specs=[pred_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-jan5-diff",
                run_date="2027-01-05",
                now_utc=datetime(2027, 1, 4, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=read_hol,
            )
            self.assertEqual(rep_jan5.status, "diff")
            self.assertFalse(rep_jan5.acceptance)
            self.assertIn("predictions", rep_jan5.diff_tables)

            # 3) Once PG has matching 2026-12-31 row:
            #    - Under SPEC 12/23 Appendix (CR r10 F1), re-running the SAME run_date (2027-01-05) without
            #      clearing the earlier diff ledger MUST remain `diff` / `acceptance=False`.
            #    - Clearing parity_runs_v1 starts an independent clean 2027-01-05 scenario -> `ok` & `acceptance=True`!
            pg_raw.execute(
                "INSERT INTO predictions (id, stock_id, model_name, generated_at, prediction_date) "
                "VALUES (1, 2330, 'm1', '2027-01-04 07:20:00', '2026-12-31')"
            )
            pg_raw.commit()
            rep_jan5_sticky = parity.run_parity(
                table_specs=[pred_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r11-f1-jan5-sticky-diff",
                run_date="2027-01-05",
                now_utc=datetime(2027, 1, 4, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=read_hol,
            )
            self.assertEqual(rep_jan5_sticky.status, "diff")
            self.assertFalse(rep_jan5_sticky.acceptance)
            self.assertIn("predictions", rep_jan5_sticky.diff_tables)

            pg_raw.execute("DELETE FROM parity_runs_v1 WHERE run_date = '2027-01-05'")
            pg_raw.commit()
            rep_jan5_ok = parity.run_parity(
                table_specs=[pred_spec],
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-jan5-ok",
                run_date="2027-01-05",
                now_utc=datetime(2027, 1, 4, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=read_hol,
            )
            self.assertEqual(rep_jan5_ok.status, "ok")
            self.assertTrue(rep_jan5_ok.acceptance)
            self.assertEqual(rep_jan5_ok.tables_checked, 1)

            # 4) Empty-table justification uses the SAME extended window start:
            #    On 2027-01-05 (cutoff=2026-12-31), a table whose last row is 2026-12-31 is NOT < cutoff,
            #    whereas last row 2026-12-30 IS < cutoff (`no_new_rows_since:2026-12-30`).
            d1_conn.execute("INSERT INTO model_health_daily (date, model_name) VALUES ('2026-12-30', 'm1')")
            pg_raw.execute("INSERT INTO model_health_daily (date, model_name) VALUES ('2026-12-30', 'm1')")
            d1_conn.commit()
            pg_raw.commit()
            hist_specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                tables=["predictions", "model_health_daily"],
            )
            rep_hist = parity.run_parity(
                table_specs=hist_specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-jan5-hist",
                run_date="2027-01-05",
                now_utc=datetime(2027, 1, 4, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=read_hol,
            )
            self.assertEqual(rep_hist.status, "ok")
            self.assertTrue(rep_hist.acceptance)
            self.assertEqual(rep_hist.vacuous_reason_counts, {"no_new_rows_since:2026-12-30": 1})
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_f1_holiday_kv_unreadable_fails_closed_without_weekday_fallback(self) -> None:
        """Holiday KV transport/env/value error MUST fail closed (`status='error'`,
        `error_class='holiday_kv_unavailable'`, `acceptance=False`, 0 D1 reads) — NEVER fall back to weekday-only!"""
        d1_conn = _create_sample_db()
        pg_raw = _create_sample_db()
        try:
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides={}, tables=["predictions"])

            class _BoomD1Reader(pg_d1_reader.SqliteLearningD1Reader):
                def __init__(self, conn: sqlite3.Connection) -> None:
                    super().__init__(conn)
                    self.calls = 0

                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    self.calls += 1
                    return super().query(sql, params)

            def _kv_broken(_key: str) -> str | None:
                raise RuntimeError("kv_read_transport_failed")

            # 1) Explicit broken holiday KV reader -> run_parity fails closed with 0 D1 reads!
            d1_r = _BoomD1Reader(d1_conn)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=d1_r,
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-f1-kv-down",
                run_date="2026-12-15",
                now_utc=datetime(2026, 12, 14, 21, 0, 0, tzinfo=timezone.utc),
                read_holiday_kv=_kv_broken,
            )
            self.assertEqual(rep.status, "error")
            self.assertEqual(rep.error_class, "holiday_kv_unavailable")
            self.assertFalse(rep.acceptance)
            self.assertEqual(d1_r.calls, 0)

            # 2) Real default strict_kv_holiday path (unpatched) when kv_client raises -> ALSO fails closed!
            prev_strict = tw_trading_calendar.strict_kv_holiday
            try:
                tw_trading_calendar.strict_kv_holiday = _kv_broken
                rep_default = parity.run_parity(
                    table_specs=specs,
                    d1_reader=d1_r,
                    pg_conn=_PgShimConnection(pg_raw),
                    mode="daily",
                    run_id="r9-f1-kv-down-default",
                    run_date="2026-12-18",
                    now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
                )
                self.assertEqual(rep_default.status, "error")
                self.assertEqual(rep_default.error_class, "holiday_kv_unavailable")
                self.assertFalse(rep_default.acceptance)
                self.assertEqual(d1_r.calls, 0)

                # 3) Router entrypoint parity.run() fails closed BEFORE touching D1/PG!
                res_run = parity.run(
                    {"mode": "daily", "run_date": "2026-12-15"},
                    d1_reader=d1_r,
                    pg_conn=_PgShimConnection(pg_raw),
                    table_specs=specs,
                    read_routing_kv=lambda _k: json.dumps({"mode": pg_catchup.DUAL_WRITE_MODE}),
                )
                self.assertEqual(res_run["status"], "error")
                self.assertEqual(res_run["error_class"], "holiday_kv_unavailable")
                self.assertFalse(res_run["acceptance"])
                self.assertEqual(d1_r.calls, 0)
            finally:
                tw_trading_calendar.strict_kv_holiday = prev_strict
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_s3_probe_error_never_returns_table_empty_and_timestamp_mismatch_never_exempted(self) -> None:
        """CR r8 S3 mutation-killer tests:
        (a) Exception while probing whole-table last date MUST NOT return `table_empty` (stays unexpected vacuous -> acceptance=False).
        (b) D1 vs PG differing timestamps on whole-table probe MUST NOT be exempted (`acceptance=False`), while matching timestamps ARE exempted."""
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            ddl = """
            CREATE TABLE active_tbl (
              id INTEGER PRIMARY KEY,
              signal_date TEXT NOT NULL
            );
            CREATE INDEX idx_active_signal_date ON active_tbl(signal_date);

            CREATE TABLE ts_quiet_tbl (
              id INTEGER PRIMARY KEY,
              recorded_ts TEXT NOT NULL
            );
            CREATE INDEX idx_ts_quiet_recorded ON ts_quiet_tbl(recorded_ts);
            """
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl)
            pg_raw.executescript(ddl)
            d1_conn.execute("INSERT INTO active_tbl (id, signal_date) VALUES (1, '2026-12-18')")
            pg_raw.execute("INSERT INTO active_tbl (id, signal_date) VALUES (1, '2026-12-18')")
            # Seed historical rows on same calendar date (2026-12-05) but DIFFERENT timestamps (>2.0s apart)
            d1_conn.execute("INSERT INTO ts_quiet_tbl (id, recorded_ts) VALUES (1, '2026-12-05T10:00:00Z')")
            pg_raw.execute("INSERT INTO ts_quiet_tbl (id, recorded_ts) VALUES (1, '2026-12-05T10:05:00Z')")
            d1_conn.commit()
            pg_raw.commit()

            overrides = {
                "active_tbl": {"window_mode": "date_lookback", "window_column": "signal_date", "window_days": 3},
                "ts_quiet_tbl": {"window_mode": "timestamp_lookback", "window_column": "recorded_ts", "window_days": 3},
            }
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides=overrides, tables=["active_tbl", "ts_quiet_tbl"])

            # (b) Differing timestamps on same date before cutoff -> MUST NOT be exempted (acceptance=False)!
            rep_ts_mismatch = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-s3-ts-mismatch",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_ts_mismatch.status, "vacuous")
            self.assertFalse(rep_ts_mismatch.acceptance)
            self.assertEqual(rep_ts_mismatch.unexpected_vacuous_tables, ["ts_quiet_tbl"])
            self.assertEqual(rep_ts_mismatch.expected_empty_tables, [])

            # Matching timestamps before cutoff -> exempted as `no_new_rows_since:2026-12-05` & acceptance=True!
            pg_raw.execute("UPDATE ts_quiet_tbl SET recorded_ts = '2026-12-05T10:00:00Z' WHERE id = 1")
            pg_raw.commit()
            rep_ts_match = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-s3-ts-match",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_ts_match.status, "ok")
            self.assertTrue(rep_ts_match.acceptance)
            self.assertEqual(rep_ts_match.expected_empty_tables, ["ts_quiet_tbl"])
            self.assertEqual(rep_ts_match.vacuous_reason_counts, {"no_new_rows_since:2026-12-05": 1})

            # (a) Error while probing whole-table last date -> MUST NOT return `table_empty` (stays unexpected vacuous)!
            class _ProbeBoomReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "__max_v" in sql:
                        raise RuntimeError("probe_boom_error")
                    return super().query(sql, params)

            rep_probe_err = parity.run_parity(
                table_specs=specs,
                d1_reader=_ProbeBoomReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r9-s3-probe-err",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_probe_err.status, "vacuous")
            self.assertFalse(rep_probe_err.acceptance)
            self.assertEqual(rep_probe_err.unexpected_vacuous_tables, ["ts_quiet_tbl"])
            self.assertNotIn("table_empty", rep_probe_err.vacuous_reason_counts)
            self.assertEqual(rep_probe_err.expected_empty_tables, [])
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_r10_s1_strategy_evidence_rebuild_and_marginal_edge_28d_window_catch_8d_diff(self) -> None:
        """CR r9 S1 (SPEC 12/23 Appendix #3): `strategy_evidence_rebuild_runs_v5` (~8d lag) and
        `strategy_marginal_edge_dates_v4` (~7d lag) are in DEFAULT_LATE_MATURING_TABLES (10 tables total),
        use 28-day daily window even without overrides JSON entry, catch 8-day-old missing rows as `diff`
        (NEVER exempted as `no_new_rows_since`), and block acceptance when empty."""
        self.assertEqual(len(parity.DEFAULT_LATE_MATURING_TABLES), 10)
        self.assertIn("strategy_evidence_rebuild_runs_v5", parity.DEFAULT_LATE_MATURING_TABLES)
        self.assertIn("strategy_marginal_edge_dates_v4", parity.DEFAULT_LATE_MATURING_TABLES)

        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn,
                overrides=ov,
                small_tables_allowlist=sm,
                tables=["strategy_evidence_rebuild_runs_v5", "strategy_marginal_edge_dates_v4"],
            )
            for s in specs:
                self.assertEqual(parity.effective_daily_window_days(s), 28)

            # 1) Empty in 28d window -> BOTH MUST stay unexpected vacuous (NEVER exempted as table_empty)!
            rep_empty = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r10-s1-empty",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_empty.status, "vacuous")
            self.assertFalse(rep_empty.acceptance)
            self.assertEqual(
                sorted(rep_empty.unexpected_vacuous_tables),
                ["strategy_evidence_rebuild_runs_v5", "strategy_marginal_edge_dates_v4"],
            )

            # 2) Seed matching rows from 8 days ago (2026-12-10, run_date=2026-12-18) -> ok & acceptance=True!
            d1_conn.execute(
                "INSERT INTO strategy_evidence_rebuild_runs_v5 (signal_date, status, updated_at) "
                "VALUES ('2026-12-10', 'success', '2026-12-18 05:00:00')"
            )
            pg_raw.execute(
                "INSERT INTO strategy_evidence_rebuild_runs_v5 (signal_date, status, updated_at) "
                "VALUES ('2026-12-10', 'success', '2026-12-18 05:00:00')"
            )
            d1_conn.execute(
                "INSERT INTO strategy_marginal_edge_dates_v4 (run_id, signal_date, created_at) "
                "VALUES ('r1', '2026-12-10', '2026-12-18 05:00:00')"
            )
            pg_raw.execute(
                "INSERT INTO strategy_marginal_edge_dates_v4 (run_id, signal_date, created_at) "
                "VALUES ('r1', '2026-12-10', '2026-12-18 05:00:00')"
            )
            d1_conn.commit()
            pg_raw.commit()

            rep_ok = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r10-s1-8d-ok",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_ok.status, "ok")
            self.assertTrue(rep_ok.acceptance)
            self.assertEqual(rep_ok.tables_checked, 2)

            # 3) Delete 8-day-old rows from PG -> MUST catch diff on BOTH tables (NOT no_new_rows_since)!
            pg_raw.execute("DELETE FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-12-10'")
            pg_raw.execute("DELETE FROM strategy_marginal_edge_dates_v4 WHERE signal_date = '2026-12-10'")
            pg_raw.commit()
            rep_diff = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r10-s1-8d-diff",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_diff.status, "diff")
            self.assertFalse(rep_diff.acceptance)
            self.assertEqual(
                sorted(rep_diff.diff_tables),
                ["strategy_evidence_rebuild_runs_v5", "strategy_marginal_edge_dates_v4"],
            )
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_r10_f1_rows_read_unavailable_returns_original_cursor_for_whole_segment_retry(self) -> None:
        """SPEC Appendix 12/23 (CR r9 F1): Mid-segment `rows_read_unavailable` MUST return the original
        input `cursor` (not `last_completed_table`) so Worker retries the whole segment cleanly."""
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            ddl = """
            CREATE TABLE a_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL);
            CREATE INDEX idx_a_sd ON a_tbl(signal_date);
            CREATE TABLE b_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL);
            CREATE INDEX idx_b_sd ON b_tbl(signal_date);
            CREATE TABLE c_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL);
            CREATE INDEX idx_c_sd ON c_tbl(signal_date);
            """
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl)
            pg_raw.executescript(ddl)
            for t in ("a_tbl", "b_tbl", "c_tbl"):
                d1_conn.execute(f"INSERT INTO {t} (id, signal_date) VALUES (1, '2026-12-18')")
                pg_raw.execute(f"INSERT INTO {t} (id, signal_date) VALUES (1, '2026-12-18')")
            d1_conn.commit()
            pg_raw.commit()

            overrides = {
                t: {"window_mode": "date_lookback", "window_column": "signal_date", "window_days": 3}
                for t in ("a_tbl", "b_tbl", "c_tbl")
            }
            specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides=overrides, tables=["a_tbl", "b_tbl", "c_tbl"])

            class _MidSegmentNoMetaReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if '"c_tbl"' in sql:
                        raise parity.RowsReadUnavailableError("rows_read_unavailable")
                    return super().query(sql, params)

            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=_MidSegmentNoMetaReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r10-f1-no-meta-mid",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
                cursor="a_tbl",
            )
            self.assertEqual(rep.status, "error")
            self.assertEqual(rep.error_class, "rows_read_unavailable")
            self.assertFalse(rep.acceptance)
            # b_tbl finished before c_tbl failed, but next_cursor MUST remain original input cursor 'a_tbl'!
            self.assertEqual(rep.next_cursor, "a_tbl")
        finally:
            d1_conn.close()
            pg_raw.close()


class TestCrR10FixF1SameDayDiffTerminal(unittest.TestCase):
    """SPEC 12/23 Appendix (CR r10 F1): Once any table records `status='diff'` on a `run_date`
    in `sv_mirror.parity_runs_v1` (daily: L0/L1/L2; weekly: weekly), the day is terminal `diff`
    (`acceptance=False`) even if reconciled and rerun after `layer_error` or `rows_read_unavailable`;
    pure `layer_error` (no diff) rerun still succeeds."""

    def _make_two_table_dbs(self) -> tuple[sqlite3.Connection, sqlite3.Connection, list[parity.TableParitySpec]]:
        ddl = """
        CREATE TABLE a_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val REAL);
        CREATE INDEX idx_a_tbl_sd ON a_tbl(signal_date);
        CREATE TABLE b_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val REAL);
        CREATE INDEX idx_b_tbl_sd ON b_tbl(signal_date);
        """
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        _create_mirror_tables(pg_raw)
        d1_conn.executescript(ddl)
        pg_raw.executescript(ddl)
        d1_conn.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
        pg_raw.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
        d1_conn.execute("INSERT INTO b_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 20.0)")
        pg_raw.execute("INSERT INTO b_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 20.0)")
        d1_conn.commit()
        pg_raw.commit()
        overrides = {
            "a_tbl": {"window_mode": "date_lookback", "window_column": "signal_date", "window_days": 3},
            "b_tbl": {"window_mode": "date_lookback", "window_column": "signal_date", "window_days": 3},
        }
        specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides=overrides, tables=["a_tbl", "b_tbl"])
        return d1_conn, pg_raw, specs

    def test_r11_f1_diff_plus_layer_error_and_diff_plus_rows_read_unavailable_stay_diff_on_rerun(self) -> None:
        # 1) `diff` on a_tbl + `layer_error` on b_tbl -> reconcile a_tbl + fix b_tbl -> rerun MUST stay `diff`!
        d1_conn, pg_raw, specs = self._make_two_table_dbs()
        try:
            pg_raw.execute("DELETE FROM a_tbl WHERE id = 1")
            pg_raw.commit()

            class _BTableLayerErrorReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if '"b_tbl"' in sql:
                        raise RuntimeError("b_tbl_transient_read_error")
                    return super().query(sql, params)

            now_utc = datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc)
            rep1 = parity.run_parity(
                table_specs=specs,
                d1_reader=_BTableLayerErrorReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r11-diff-plus-layer-1",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep1.status, "error")
            self.assertFalse(rep1.acceptance)
            self.assertGreater(rep1.diff_count, 0)

            # Reconcile a_tbl so D1 and PG are now 100% identical, and b_tbl now reads cleanly!
            pg_raw.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
            pg_raw.commit()
            rep2 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r11-diff-plus-layer-2",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep2.status, "diff")
            self.assertEqual(rep2.error_class, "parity_diff_detected")
            self.assertFalse(rep2.acceptance)
            self.assertIn("a_tbl", rep2.diff_tables)
            self.assertGreater(rep2.diff_count, 0)

            # Weekly mode on the same date only inspects level='weekly', so daily diff does NOT poison weekly!
            rep_weekly_clean = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="r11-weekly-isolated",
                run_date="2026-12-18",
                now_utc=now_utc,
                enforce_maintenance_window=False,
            )
            self.assertEqual(rep_weekly_clean.status, "ok")
            self.assertTrue(rep_weekly_clean.acceptance)

            # Next day (`2026-12-19`) is unaffected by prior day's diff and passes cleanly!
            rep_next_day = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r11-next-day-ok",
                run_date="2026-12-19",
                now_utc=datetime(2026, 12, 19, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep_next_day.status, "ok")
            self.assertTrue(rep_next_day.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()

        # 2) `diff` on a_tbl + `rows_read_unavailable` on b_tbl -> reconcile a_tbl -> rerun MUST stay `diff`!
        d1_conn2, pg_raw2, specs2 = self._make_two_table_dbs()
        try:
            pg_raw2.execute("DELETE FROM a_tbl WHERE id = 1")
            pg_raw2.commit()

            class _BTableNoMetaReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if '"b_tbl"' in sql:
                        raise parity.RowsReadUnavailableError("rows_read_unavailable")
                    return super().query(sql, params)

            now_utc = datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc)
            rep_503 = parity.run_parity(
                table_specs=specs2,
                d1_reader=_BTableNoMetaReader(d1_conn2),
                pg_conn=_PgShimConnection(pg_raw2),
                mode="daily",
                run_id="r11-diff-plus-503-1",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep_503.status, "error")
            self.assertEqual(rep_503.error_class, "rows_read_unavailable")
            self.assertFalse(rep_503.acceptance)

            # Reconcile a_tbl and retry whole segment cleanly -> MUST still return `diff` & `acceptance=False`!
            pg_raw2.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
            pg_raw2.commit()
            rep_retry = parity.run_parity(
                table_specs=specs2,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn2),
                pg_conn=_PgShimConnection(pg_raw2),
                mode="daily",
                run_id="r11-diff-plus-503-2",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep_retry.status, "diff")
            self.assertEqual(rep_retry.error_class, "parity_diff_detected")
            self.assertFalse(rep_retry.acceptance)
            self.assertIn("a_tbl", rep_retry.diff_tables)
        finally:
            d1_conn2.close()
            pg_raw2.close()

        # 3) Pure `layer_error` (ZERO prior diffs on run_date) -> fix b_tbl -> rerun MUST pass (`ok`, `acceptance=True`)!
        d1_conn3, pg_raw3, specs3 = self._make_two_table_dbs()
        try:
            class _PureLayerErrReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if '"b_tbl"' in sql:
                        raise RuntimeError("b_tbl_only_error")
                    return super().query(sql, params)

            now_utc = datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc)
            rep_err = parity.run_parity(
                table_specs=specs3,
                d1_reader=_PureLayerErrReader(d1_conn3),
                pg_conn=_PgShimConnection(pg_raw3),
                mode="daily",
                run_id="r11-pure-layer-err-1",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep_err.status, "error")
            self.assertFalse(rep_err.acceptance)
            self.assertEqual(rep_err.diff_count, 0)

            rep_ok = parity.run_parity(
                table_specs=specs3,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn3),
                pg_conn=_PgShimConnection(pg_raw3),
                mode="daily",
                run_id="r11-pure-layer-err-2",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep_ok.status, "ok")
            self.assertTrue(rep_ok.acceptance)
            self.assertEqual(rep_ok.diff_count, 0)

            # 4) Weekly diff on same run_date makes weekly rerun stay `diff` (and does NOT poison daily)!
            pg_raw3.execute("UPDATE a_tbl SET val = 999.0 WHERE id = 1")
            pg_raw3.commit()
            rep_w1 = parity.run_parity(
                table_specs=specs3,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn3),
                pg_conn=_PgShimConnection(pg_raw3),
                mode="weekly",
                run_id="r11-weekly-diff-1",
                run_date="2026-12-19",
                now_utc=datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc),
                enforce_maintenance_window=False,
            )
            self.assertEqual(rep_w1.status, "diff")
            pg_raw3.execute("UPDATE a_tbl SET val = 10.0 WHERE id = 1")
            pg_raw3.commit()
            rep_w2 = parity.run_parity(
                table_specs=specs3,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn3),
                pg_conn=_PgShimConnection(pg_raw3),
                mode="weekly",
                run_id="r11-weekly-diff-2",
                run_date="2026-12-19",
                now_utc=datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc),
                enforce_maintenance_window=False,
            )
            self.assertEqual(rep_w2.status, "diff")
            self.assertFalse(rep_w2.acceptance)
            self.assertIn("a_tbl", rep_w2.diff_tables)
        finally:
            d1_conn3.close()
            pg_raw3.close()


class TestCrR11FixesF1EarlyDiffFlushF2Ledger503AndS1Upsert(unittest.TestCase):
    """CR r11 mandatory F1, F2, SPEC 12/23 Appendix #6-#8, S1 upsert non-downgrade, and `__` exclusion."""

    def _make_single_table_dbs(self) -> tuple[sqlite3.Connection, sqlite3.Connection, list[parity.TableParitySpec]]:
        ddl = """
        CREATE TABLE a_tbl (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val REAL);
        CREATE INDEX idx_a_tbl_sd ON a_tbl(signal_date);
        """
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        _create_mirror_tables(pg_raw)
        d1_conn.executescript(ddl)
        pg_raw.executescript(ddl)
        d1_conn.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
        pg_raw.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
        d1_conn.commit()
        pg_raw.commit()
        overrides = {"a_tbl": {"window_mode": "date_lookback", "window_column": "signal_date", "window_days": 3}}
        specs = parity.discover_table_specs_from_sqlite(d1_conn, overrides=overrides, tables=["a_tbl"])
        return d1_conn, pg_raw, specs

    def test_r12_f1_same_table_l1_diff_plus_l2_429_and_rows_read_unavailable_stay_diff_on_rerun(self) -> None:
        """Same table L1 diff + L2 429 (and L2 rows_read_unavailable) flushes L0/L1 diff BEFORE L2,
        so catch-up reconciliation + rerun on same run_date CANNOT become acceptance=True!"""
        for label, exc_factory in (
            ("l2_429", lambda: parity.D1RateLimit429Error("d1_http_429_rate_limited")),
            ("l2_no_meta", lambda: parity.RowsReadUnavailableError("rows_read_unavailable")),
        ):
            d1_conn, pg_raw, specs = self._make_single_table_dbs()
            try:
                # Corrupt PG row so L1 detects diff (count matches, val sum differs!)
                pg_raw.execute("UPDATE a_tbl SET val = 999.0 WHERE id = 1")
                pg_raw.commit()

                class _FailOnL2Reader(pg_d1_reader.SqliteLearningD1Reader):
                    def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                        # L1 runs aggregate (`COUNT(*) AS __row_count`); L2 runs PK fetch (`ORDER BY ... LIMIT ?`).
                        if "ORDER BY" in sql and "LIMIT ?" in sql:
                            raise exc_factory()
                        return super().query(sql, params)

                now_utc = datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc)
                rep1 = parity.run_parity(
                    table_specs=specs,
                    d1_reader=_FailOnL2Reader(d1_conn),
                    pg_conn=_PgShimConnection(pg_raw),
                    mode="daily",
                    run_id=f"r12-f1-{label}-1",
                    run_date="2026-12-18",
                    now_utc=now_utc,
                )
                self.assertFalse(rep1.acceptance, label)
                self.assertIn(rep1.status, {"rate_limited", "error"}, label)

                # Verify L1 diff was ALREADY flushed to parity_runs_v1 before L2 aborted!
                flushed = pg_raw.execute(
                    "SELECT level, status FROM parity_runs_v1 WHERE run_date = '2026-12-18' AND table_name = 'a_tbl' AND status = 'diff'"
                ).fetchall()
                self.assertTrue(len(flushed) >= 1, f"{label}: L1 diff must be flushed before L2")
                self.assertIn("L1", [r[0] for r in flushed])

                # Reconcile PG so D1 == PG and rerun on same run_date -> MUST stay `diff`, `acceptance=False`!
                pg_raw.execute("UPDATE a_tbl SET val = 10.0 WHERE id = 1")
                pg_raw.commit()
                rep2 = parity.run_parity(
                    table_specs=specs,
                    d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                    pg_conn=_PgShimConnection(pg_raw),
                    mode="daily",
                    run_id=f"r12-f1-{label}-2",
                    run_date="2026-12-18",
                    now_utc=now_utc,
                )
                self.assertEqual(rep2.status, "diff", label)
                self.assertEqual(rep2.error_class, "parity_diff_detected", label)
                self.assertFalse(rep2.acceptance, label)
                self.assertIn("a_tbl", rep2.diff_tables, label)
            finally:
                d1_conn.close()
                pg_raw.close()

    def test_r12_f1_weekly_count_diff_plus_checksum_429_stays_diff_on_rerun(self) -> None:
        """Weekly same-table COUNT mismatch flushes `weekly`/`diff` BEFORE checksum runs,
        so checksum 429 + catch-up + rerun on same run_date CANNOT become acceptance=True!"""
        d1_conn, pg_raw, specs = self._make_single_table_dbs()
        try:
            pg_raw.execute("DELETE FROM a_tbl WHERE id = 1")
            pg_raw.commit()

            class _FailOnChecksumReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "ORDER BY" in sql and "LIMIT ?" in sql:
                        raise parity.D1RateLimit429Error("d1_http_429_rate_limited")
                    return super().query(sql, params)

            now_utc = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)
            rep1 = parity.run_parity(
                table_specs=specs,
                d1_reader=_FailOnChecksumReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="r12-f1-weekly-429-1",
                run_date="2026-12-19",
                now_utc=now_utc,
                enforce_maintenance_window=False,
            )
            self.assertEqual(rep1.status, "rate_limited")
            self.assertFalse(rep1.acceptance)

            # Reconcile PG so D1 == PG and rerun weekly on same run_date -> MUST stay `diff`, `acceptance=False`!
            pg_raw.execute("INSERT INTO a_tbl (id, signal_date, val) VALUES (1, '2026-12-18', 10.0)")
            pg_raw.commit()
            rep2 = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="weekly",
                run_id="r12-f1-weekly-429-2",
                run_date="2026-12-19",
                now_utc=now_utc,
                enforce_maintenance_window=False,
            )
            self.assertEqual(rep2.status, "diff")
            self.assertEqual(rep2.error_class, "parity_diff_detected")
            self.assertFalse(rep2.acceptance)
            self.assertIn("a_tbl", rep2.diff_tables)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_r12_f2_ledger_read_failed_fails_closed_with_original_cursor_and_recovers_on_retry(self) -> None:
        """CR r11 F2: If `parity_runs_v1` ledger query fails, `run_parity` MUST fail closed with
        `error_class='parity_ledger_read_failed'`, `complete=False`, original `cursor`, `acceptance=False`
        (mapped to HTTP 503 by router); retrying once ledger is healthy succeeds with `acceptance=True`."""
        d1_conn, pg_raw, specs = self._make_single_table_dbs()
        try:
            class _FailLedgerReadConn(_PgShimConnection):
                def cursor(self) -> Any:
                    cur = super().cursor()
                    orig_exec = cur.execute

                    def _exec(sql: str, params: Sequence[Any] = ()) -> Any:
                        if "FROM" in sql and "parity_runs_v1" in sql and "status = 'diff'" in sql:
                            raise RuntimeError("pg_connection_reset_during_ledger_read")
                        return orig_exec(sql, params)

                    cur.execute = _exec  # type: ignore[method-assign]
                    return cur

            now_utc = datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc)
            rep_fail = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_FailLedgerReadConn(pg_raw),
                mode="daily",
                run_id="r12-f2-ledger-fail",
                run_date="2026-12-18",
                now_utc=now_utc,
                cursor="a_prev_cursor",
            )
            self.assertEqual(rep_fail.status, "error")
            self.assertEqual(rep_fail.error_class, "parity_ledger_read_failed")
            self.assertFalse(rep_fail.complete)
            self.assertFalse(rep_fail.acceptance)
            self.assertEqual(rep_fail.next_cursor, "a_prev_cursor")

            # Retry with healthy PG ledger -> succeeds!
            rep_ok = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r12-f2-ledger-retry-ok",
                run_date="2026-12-18",
                now_utc=now_utc,
            )
            self.assertEqual(rep_ok.status, "ok")
            self.assertTrue(rep_ok.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_r12_s1_upsert_never_downgrades_diff_to_ok_and_control_rows_excluded(self) -> None:
        """CR r11 S1 + control-row `__` exclusion mutation killer:
        1) Upserting `status='ok'` for an existing `(run_id, table_name, level)` row that is already
           `status='diff'` MUST NOT downgrade `status` or `diff_count`.
        2) Control rows (`__*`, e.g. `__reload_pending__`) in `parity_runs_v1` MUST be ignored by
           `query_prior_same_day_diffs` even if their status were `'diff'`."""
        d1_conn, pg_raw, specs = self._make_single_table_dbs()
        try:
            shim = _PgShimConnection(pg_raw)
            diff_row = parity.LayerResult(
                run_id="same-run-id-s1",
                run_date="2026-12-18",
                table_name="a_tbl",
                level="L1",
                status="diff",
                diff_count=7,
                metrics={"note": "initial_diff"},
            )
            ok_row = parity.LayerResult(
                run_id="same-run-id-s1",
                run_date="2026-12-18",
                table_name="a_tbl",
                level="L1",
                status="ok",
                diff_count=0,
                metrics={"note": "attempted_downgrade"},
            )
            parity.write_parity_run_row(shim, diff_row)
            parity.write_parity_run_row(shim, ok_row)
            stored = pg_raw.execute(
                "SELECT status, diff_count, metrics_json FROM parity_runs_v1 "
                "WHERE run_id = 'same-run-id-s1' AND table_name = 'a_tbl' AND level = 'L1'"
            ).fetchone()
            self.assertEqual(stored[0], "diff")
            self.assertEqual(stored[1], 7)
            self.assertIn("initial_diff", stored[2])

            # 2) Control row `__custom_control__` with status='diff' MUST be excluded by query_prior_same_day_diffs!
            pg_raw.execute("DELETE FROM parity_runs_v1")
            pg_raw.execute(
                "INSERT INTO parity_runs_v1 (run_id, run_date, table_name, level, metrics_json, diff_count, status) "
                "VALUES ('ctrl-1', '2026-12-18', '__custom_control__', 'L0', '{}', 1, 'diff')"
            )
            pg_raw.commit()
            prior_tbls, prior_cnt = parity.query_prior_same_day_diffs(shim, run_date="2026-12-18", mode="daily")
            self.assertEqual(prior_tbls, [])
            self.assertEqual(prior_cnt, 0)
            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=pg_d1_reader.SqliteLearningD1Reader(d1_conn),
                pg_conn=shim,
                mode="daily",
                run_id="r12-ctrl-excluded",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "ok")
            self.assertTrue(rep.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_r12_s4_same_table_unexpected_vacuous_before_l2_503_preserved_in_report(self) -> None:
        """SPEC 12/23 Appendix #6: Late-maturing table empty in L1 + L2 `rows_read_unavailable` MUST
        still report the table in `unexpected_vacuous_tables` so Worker preserves it across 503 retry."""
        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)
            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides=ov, small_tables_allowlist=sm, tables=["price_horizon_labels_v2"]
            )

            class _FailL2NoMetaReader(pg_d1_reader.SqliteLearningD1Reader):
                def query(self, sql: str, params: Sequence[Any]) -> parity.D1QueryResult:
                    if "ORDER BY" in sql and "LIMIT ?" in sql:
                        raise parity.RowsReadUnavailableError("rows_read_unavailable")
                    return super().query(sql, params)

            rep = parity.run_parity(
                table_specs=specs,
                d1_reader=_FailL2NoMetaReader(d1_conn),
                pg_conn=_PgShimConnection(pg_raw),
                mode="daily",
                run_id="r12-s4-vac-l2-503",
                run_date="2026-12-18",
                now_utc=datetime(2026, 12, 18, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertEqual(rep.status, "error")
            self.assertEqual(rep.error_class, "rows_read_unavailable")
            self.assertIn("price_horizon_labels_v2", rep.unexpected_vacuous_tables)
        finally:
            d1_conn.close()
            pg_raw.close()

    def test_card904_s1_strategy_label_matrix_v4_missing_5_rows_daily_parity_catchup_reconciled_acceptance_true(
        self,
    ) -> None:
        """Card #904 Item 1 (PR #750 S3 + PR #748 S1):
        `strategy_label_matrix_v4` (off-window-mutable large table) missing 5 rows inside daily window:
          1) Daily parity detects diff and enqueues `reconcile_queue_v1` with bounded date-range `key_json`.
          2) Catch-up reconciles the in-window date range, restores all 5 rows, and marks `reconciled`
             (NOT `needs_weekend_reload`).
          3) Subsequent daily parity sees 0 diffs, `reload_pending=None`, and `acceptance=True`!
        """
        from pg_mirror import catchup as pg_catchup
        from pg_mirror.outbox import InMemoryOutboxStore

        ddl_sql = LEARNING_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
        d1_conn = sqlite3.connect(":memory:")
        pg_raw = sqlite3.connect(":memory:")
        try:
            _create_mirror_tables(pg_raw)
            d1_conn.executescript(ddl_sql)
            pg_raw.executescript(ddl_sql)

            # Seed >200 rows in the 3-day daily window (`2026-12-20`..`2026-12-22`) so L2 is a partial sample
            # (mirroring real prod where L2 samples 200 rows out of tens of thousands).
            rows = []
            for idx in range(1, 241):
                sig_date = f"2026-12-{20 + (idx % 3):02d}"
                rows.append((
                    sig_date,
                    f"{2300 + idx}",
                    "run-prod-1",
                    "strat-a",
                    "v4",
                    "active",
                    "momentum",
                    "fam-1",
                    1,
                    1,
                    1,
                    0.5 + (idx % 10) * 0.01,
                    0.75,
                    0.1,
                    0.0,
                    "v4.1",
                    "chk-1",
                    "ref-1",
                    "2026-12-22 05:00:00",
                ))
            insert_sql = (
                "INSERT INTO strategy_label_matrix_v4 "
                "(signal_date, symbol, producer_run_id, strategy_id, strategy_version, "
                "strategy_status, alpha_bucket, family_id, production_owner, strategy_hit, evaluable, "
                "weak_label, affinity, position_weight, overlap, labeler_version, "
                "strategy_registry_checksum, reference_contract_version, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            )
            d1_conn.executemany(insert_sql, rows)
            d1_conn.commit()
            # PG is missing 5 rows from inside the daily window!
            pg_raw.executemany(insert_sql, rows[:-5])
            pg_raw.commit()

            ov = parity.load_keyrange_overrides(required=True)
            sm = parity.load_small_tables_allowlist(required=True)
            specs = parity.discover_table_specs_from_sqlite(
                d1_conn, overrides=ov, small_tables_allowlist=sm, tables=["strategy_label_matrix_v4"]
            )
            self.assertEqual(len(specs), 1)
            shim = _PgShimConnection(pg_raw)
            d1_reader = pg_d1_reader.SqliteLearningD1Reader(d1_conn)

            # 1) Daily parity on 2026-12-22 detects 5 missing rows and enqueues date-range key_json
            now_day1 = datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
            rep1 = parity.run_parity(
                table_specs=specs,
                d1_reader=d1_reader,
                pg_conn=shim,
                mode="daily",
                run_id="card904-slm-day1",
                run_date="2026-12-22",
                now_utc=now_day1,
                sample_size=20,
            )
            self.assertEqual(rep1.status, "diff")
            self.assertFalse(rep1.acceptance)

            qrows = pg_raw.execute(
                "SELECT id, table_name, key_json, reason, state FROM reconcile_queue_v1 ORDER BY id"
            ).fetchall()
            date_range_rows = [
                (r[0], json.loads(r[2]))
                for r in qrows
                if r[1] == "strategy_label_matrix_v4"
                and r[2] is not None
                and isinstance(json.loads(r[2]), dict)
                and "diff_min_date" in json.loads(r[2])
            ]
            self.assertGreaterEqual(
                len(date_range_rows),
                1,
                f"Expected daily parity to enqueue date-range key_json; got qrows={qrows}",
            )
            dr_key = date_range_rows[0][1]
            self.assertEqual(dr_key["date_col"], "signal_date")
            self.assertEqual(dr_key["source"], "parity_daily")
            self.assertLessEqual(dr_key["diff_min_date"], "2026-12-20")
            self.assertGreaterEqual(dr_key["diff_max_date"], "2026-12-22")

            # 2) Run catch-up -> repairs all 5 missing rows and marks queue item `reconciled`!
            cat = pg_catchup.load_table_catalog()
            store = InMemoryOutboxStore()
            # Ensure shim maps `sv_mirror` and `learning` cleanly for catchup
            class _CatchupShimCursor:
                def __init__(self, inner: sqlite3.Cursor) -> None:
                    self._inner = inner

                @property
                def rowcount(self) -> int:
                    return self._inner.rowcount

                @property
                def description(self) -> Any:
                    return self._inner.description

                def execute(self, sql: str, params: Any = None) -> None:
                    norm = (
                        sql.replace('"learning".', "")
                        .replace('"sv_mirror".', "")
                        .replace("%s", "?")
                    )
                    # SQLite ON CONFLICT DO UPDATE WHERE supports `IS NOT` instead of `IS DISTINCT FROM`
                    norm = norm.replace(" IS DISTINCT FROM ", " IS NOT ")
                    if params is None:
                        self._inner.execute(norm)
                    else:
                        self._inner.execute(norm, tuple(params))

                def fetchall(self) -> list[Any]:
                    return self._inner.fetchall()

                def fetchone(self) -> Any:
                    return self._inner.fetchone()

                def __enter__(self) -> "_CatchupShimCursor":
                    return self

                def __exit__(self, *args: Any) -> None:
                    self._inner.close()

            class _CatchupShimConn:
                def __init__(self, raw: sqlite3.Connection) -> None:
                    self.conn = raw

                def cursor(self) -> _CatchupShimCursor:
                    return _CatchupShimCursor(self.conn.cursor())

                def commit(self) -> None:
                    self.conn.commit()

                def rollback(self) -> None:
                    self.conn.rollback()

            catchup_res = pg_catchup.run_catchup(
                outbox_store=store,
                apply_fn=lambda p: {"status": "applied"},
                hmac_keys=[b"k" * 32],
                pg_conn=_CatchupShimConn(pg_raw),
                learning_reader=d1_reader,
                table_catalog=cat,
                now_utc=datetime(2026, 12, 22, 14, 15, 0, tzinfo=timezone.utc),
                skip_advisory_lock=True,
                read_holiday=lambda _d: None,
                read_routing_kv=lambda _k: '{"mode":"dual_write_read_d1"}',
                read_reload_lease=lambda _k: None,
            )
            self.assertEqual(catchup_res.weekend_reload_required_tables, [])
            self.assertEqual(
                pg_raw.execute("SELECT COUNT(*) FROM strategy_label_matrix_v4").fetchone()[0],
                240,
            )
            states = [
                r[0]
                for r in pg_raw.execute(
                    "SELECT state FROM reconcile_queue_v1 WHERE table_name = 'strategy_label_matrix_v4'"
                ).fetchall()
            ]
            self.assertTrue(states and all(s == "reconciled" for s in states), f"Unexpected queue states: {states}")

            # 3) Next daily parity -> 0 diffs, reload_pending=None, acceptance=True!
            rep2 = parity.run_parity(
                table_specs=specs,
                d1_reader=d1_reader,
                pg_conn=shim,
                mode="daily",
                run_id="card904-slm-day2",
                run_date="2026-12-23",
                now_utc=datetime(2026, 12, 23, 21, 0, 0, tzinfo=timezone.utc),
                sample_size=20,
            )
            self.assertEqual(rep2.status, "ok")
            self.assertEqual(rep2.diff_count, 0)
            self.assertIsNone(rep2.reload_pending)
            self.assertTrue(rep2.acceptance)
        finally:
            d1_conn.close()
            pg_raw.close()


if __name__ == "__main__":
    unittest.main()
