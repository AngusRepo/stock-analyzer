#!/usr/bin/env python3
"""Card #895 (PR-A, #773 follow-up): Live PostgreSQL 16 Verification for PIT Industry Tables.

SPEC §6:
  - Tests DDL apply, all CHECK constraints & partial unique index, idempotent reload (same SHA -> no-op),
    mid-transaction rollback preserving prior committed version, and live PG readback.
  - Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (never skips) if unset!
  - Uses `pg_catalog_diff.assert_safe_local_test_dsn` to guarantee only local test DBs are touched.
"""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
import sys
from typing import Any
import unittest

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[2]
INDUSTRY_PIT_DIR = Path(__file__).resolve().parents[1]
for _p in (str(CLOUDSQL_DIR), str(INDUSTRY_PIT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import export_parquet as exp  # noqa: E402
import loader as ldr  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import rebuild as rb  # noqa: E402

psycopg: Any = None
SYNTH_URL = "https://example.invalid/reclass/live-pg-test"
SYNTH_SOURCE_SHA = "b" * 64


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §6): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _sample_rebuild(cat_9611: str = "水泥工業") -> rb.RebuildResult:
    records = [
        {
            "stock_id": "9611",
            "source_kind": "snapshot",
            "market": "sii",
            "category": cat_9611,
            "old_category": "",
            "announced_on": None,
            "effective_on": None,
            "source_url": "security_categories",
        },
        {
            "stock_id": "9612",
            "source_kind": "snapshot",
            "market": "sii",
            "category": "橡膠工業",
            "old_category": "",
            "announced_on": None,
            "effective_on": None,
            "source_url": "security_categories",
        },
        {
            "stock_id": "9612",
            "source_kind": "official_change",
            "market": "sii",
            "category": "橡膠工業",
            "old_category": "玻璃陶瓷",
            "announced_on": "2021-04-12",
            "effective_on": "2021-05-03",
            "source_url": SYNTH_URL,
        },
        {
            "stock_id": "9502",
            "source_kind": "snapshot",
            "market": "otc",
            "category": "其他",
            "old_category": "",
            "announced_on": None,
            "effective_on": None,
            "source_url": "security_categories",
        },
        {
            "stock_id": "9503",
            "source_kind": "snapshot",
            "market": "otc",
            "category": "食品工業",
            "old_category": "",
            "announced_on": None,
            "effective_on": None,
            "source_url": "security_categories",
        },
    ]
    return rb.rebuild_industry_pit(records, alive_symbols={"9611", "9612"}, source_sha256=SYNTH_SOURCE_SHA)


@pytest.mark.live_pg
class TestIndustryPitLivePg16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg
        cls.dsn = _require_dsn()
        import psycopg as _psycopg

        psycopg = _psycopg

    def setUp(self) -> None:
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            with conn.cursor() as cur:
                cur.execute("DROP TABLE IF EXISTS market.industry_pit_history_v1")
                cur.execute("DROP TABLE IF EXISTS market.industry_pit_runs_v1")
            conn.commit()
            ldr.apply_ddl(conn)

    def test_1_ddl_indexes_and_check_constraints_enforced(self) -> None:
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # Verify PK-only indexing on market.industry_pit_history_v1 (SPEC §4)
            hist_indexes = [
                r[0]
                for r in conn.execute(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE schemaname = 'market' AND tablename = 'industry_pit_history_v1'"
                ).fetchall()
            ]
            self.assertEqual(hist_indexes, ["industry_pit_history_v1_pkey"])

            # Seed one valid run for FK reference
            conn.execute(
                """
                INSERT INTO market.industry_pit_runs_v1 (
                    run_id, source_sha256, result_sha256, total_rows, symbol_count,
                    snapshot_inferred_rows, official_change_rows, unknown_rows, is_current
                ) VALUES ('run_ok', %s, %s, 1, 1, 1, 0, 0, TRUE)
                """,
                ("a" * 64, "b" * 64),
            )
            conn.commit()

            # 1) Second is_current=TRUE MUST fail unique partial index
            with self.assertRaises(psycopg.errors.UniqueViolation):
                conn.execute(
                    """
                    INSERT INTO market.industry_pit_runs_v1 (
                        run_id, source_sha256, result_sha256, total_rows, symbol_count,
                        snapshot_inferred_rows, official_change_rows, unknown_rows, is_current
                    ) VALUES ('run_dup_current', %s, %s, 1, 1, 1, 0, 0, TRUE)
                    """,
                    ("a" * 64, "c" * 64),
                )
            conn.rollback()

            bad_inserts = [
                # invalid basis
                (
                    "chk_industry_pit_history_v1_basis",
                    ("9611", dt.date(2017, 7, 1), None, "水泥工業", "invalid_basis", False, None, None, "run_ok"),
                ),
                # effective_to <= effective_from
                (
                    "chk_industry_pit_history_v1_interval",
                    ("9611", dt.date(2021, 5, 3), dt.date(2021, 5, 3), "水泥工業", "official_change", False, None, None, "run_ok"),
                ),
                # basis='unknown' with non-null industry
                (
                    "chk_industry_pit_history_v1_unknown_null",
                    ("9611", dt.date(2017, 7, 1), None, "其他", "unknown", False, None, None, "run_ok"),
                ),
                # basis='snapshot_inferred' with NULL industry
                (
                    "chk_industry_pit_history_v1_unknown_null",
                    ("9611", dt.date(2017, 7, 1), None, None, "snapshot_inferred", False, None, None, "run_ok"),
                ),
                # announced_on > effective_from
                (
                    "chk_industry_pit_history_v1_announced_le_effective",
                    ("9611", dt.date(2021, 5, 3), None, "橡膠工業", "official_change", False, dt.date(2021, 5, 10), SYNTH_URL, "run_ok"),
                ),
                # is_delisted_inferred=TRUE with official_change
                (
                    "chk_industry_pit_history_v1_delisted_basis",
                    ("9611", dt.date(2017, 7, 1), None, "橡膠工業", "official_change", True, None, None, "run_ok"),
                ),
            ]
            for expected_constraint, params in bad_inserts:
                with self.assertRaises(psycopg.errors.CheckViolation) as ctx:
                    conn.execute(
                        """
                        INSERT INTO market.industry_pit_history_v1 (
                            symbol, effective_from, effective_to, industry, basis,
                            is_delisted_inferred, announced_on, source_url, run_id
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        params,
                    )
                self.assertEqual(ctx.exception.diag.constraint_name, expected_constraint)
                conn.rollback()

    def test_2_idempotent_reload_and_mid_tx_rollback_preserves_old_version(self) -> None:
        res_v1 = _sample_rebuild(cat_9611="水泥工業")
        res_v2 = _sample_rebuild(cat_9611="食品工業")

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # Initial load
            rep1 = ldr.load_into_pg_connection(conn, res_v1, run_id="pit_live_v1")
            self.assertEqual(rep1.status, "LOADED")
            self.assertEqual(rep1.rows_written, res_v1.total_rows)

            # Repeated load with identical SHA -> no-op
            rep2 = ldr.load_into_pg_connection(conn, res_v1, run_id="pit_live_v1_dup")
            self.assertEqual(rep2.status, "UNCHANGED_SKIPPED")
            self.assertEqual(rep2.rows_written, 0)
            self.assertEqual(rep2.run_id, "pit_live_v1")
            run_count = conn.execute("SELECT COUNT(*) FROM market.industry_pit_runs_v1").fetchone()[0]
            self.assertEqual(run_count, 1)

            # Mid-transaction failure AFTER DELETE -> rollback MUST restore pit_live_v1 completely!
            def _inject_failure(cur: Any) -> None:
                cur.execute(
                    """
                    INSERT INTO market.industry_pit_history_v1 (
                        symbol, effective_from, effective_to, industry, basis,
                        is_delisted_inferred, announced_on, source_url, run_id
                    ) VALUES ('9699', '2020-01-01', NULL, '其他', 'unknown', FALSE, NULL, NULL, 'pit_live_v2_fail')
                    """
                )

            with self.assertRaises(ldr.IndustryPitLoadError):
                ldr.load_into_pg_connection(
                    conn,
                    res_v2,
                    run_id="pit_live_v2_fail",
                    _after_delete_hook=_inject_failure,
                )

            # Verify old version is 100% intact after rollback
            active_run = conn.execute(
                "SELECT run_id, result_sha256 FROM market.industry_pit_runs_v1 WHERE is_current IS TRUE"
            ).fetchone()
            self.assertEqual(active_run, ("pit_live_v1", res_v1.result_sha256))
            rows_after_rb = conn.execute(
                "SELECT symbol, industry, run_id FROM market.industry_pit_history_v1 ORDER BY symbol, effective_from"
            ).fetchall()
            self.assertEqual(len(rows_after_rb), res_v1.total_rows)
            self.assertEqual(
                [r for r in rows_after_rb if r[0] == "9611"],
                [("9611", "水泥工業", "pit_live_v1")],
            )

            # Clean v2 replacement succeeds and flips is_current
            rep3 = ldr.load_into_pg_connection(conn, res_v2, run_id="pit_live_v2_ok")
            self.assertEqual(rep3.status, "LOADED")
            self.assertEqual(rep3.previous_run_id, "pit_live_v1")
            active_runs = conn.execute(
                "SELECT run_id FROM market.industry_pit_runs_v1 WHERE is_current IS TRUE"
            ).fetchall()
            self.assertEqual(active_runs, [("pit_live_v2_ok",)])

            # Verify live PG readback via export_parquet helper
            fetched_run_id, fetched_res = exp.fetch_current_from_pg_connection(conn)
            self.assertEqual(fetched_run_id, "pit_live_v2_ok")
            self.assertEqual(fetched_res.result_sha256, res_v2.result_sha256)
            self.assertEqual(fetched_res.total_rows, res_v2.total_rows)


if __name__ == "__main__":
    unittest.main()
