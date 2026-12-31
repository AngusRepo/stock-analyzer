#!/usr/bin/env python3
"""S1-0 (Card #784): Live PostgreSQL 16 verification for runtime DDL & Q4 PG migrations.

SPEC §8: Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (never skips) if unset!
Uses `pg_catalog_diff.assert_safe_local_test_dsn` to guarantee only local test databases are touched.
"""
from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as bpd  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import scan_learning_writers as slw  # noqa: E402

psycopg: Any = None


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §8): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


@pytest.mark.live_pg
class TestS10PgMigrationsLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg
        cls.dsn = _require_dsn()
        import psycopg as _psycopg

        psycopg = _psycopg
        cls.schema_info = slw.load_learning_schema_info(REPO_ROOT)
        cls.excl = bpd.load_exclusions(REPO_ROOT / "scripts/cloudsql/s1_exclusions.json")
        cls.bundle = bpd.build_domain_ddl_bundle(cls.schema_info["logical"], exclusions=cls.excl)

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
                "50_identity_setval.sql",
            ):
                conn.execute(cls.bundle[fname])

    def test_1_all_runtime_ddl_objects_exist_in_live_pg16_catalog(self) -> None:
        ddl_res = slw.verify_runtime_ddl_in_pg_ddl(REPO_ROOT)
        self.assertTrue(ddl_res["all_present_in_pg_ddl"])

        with psycopg.connect(self.dsn) as conn:
            pg_tables = {
                r[0]
                for r in conn.execute(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = 'learning'"
                ).fetchall()
            }
            pg_indexes = {
                r[0]
                for r in conn.execute(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = 'learning'"
                ).fetchall()
            }
            pg_cols = {
                (r[0], r[1])
                for r in conn.execute(
                    "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'learning'"
                ).fetchall()
            }

        for obj in ddl_res["objects"]:
            kind = obj["ddl_kind"]
            name = obj["object_name"]
            if kind == "CREATE TABLE":
                self.assertIn(name, pg_tables, f"Runtime DDL table missing in live PG16: {name}")
            elif kind == "CREATE INDEX":
                self.assertIn(name, pg_indexes, f"Runtime DDL index missing in live PG16: {name}")
            elif kind == "ALTER TABLE ADD COLUMN":
                tbl, col = name.split(".", 1)
                self.assertIn((tbl, col), pg_cols, f"Runtime DDL column missing in live PG16: {name}")

    def test_2_committed_and_synthetic_q4_pg_migrations_apply_cleanly_on_pg16(self) -> None:
        pg_dir = REPO_ROOT / slw.DEFAULT_PG_MIGRATIONS_REL
        committed_pg = sorted(pg_dir.glob("*.sql")) if pg_dir.is_dir() else []

        tx_off_files = [
            f for f in committed_pg if "-- pg-migrate: tx=off" in f.read_text(encoding="utf-8")
        ]
        tx_on_files = [f for f in committed_pg if f not in tx_off_files]

        if tx_off_files:
            with psycopg.connect(self.dsn, autocommit=True) as aconn:
                for sql_file in tx_off_files:
                    aconn.execute(sql_file.read_text(encoding="utf-8"))

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            for sql_file in tx_on_files:
                conn.execute(sql_file.read_text(encoding="utf-8"))
            # Also verify a synthetic Q4 additive migration + trigger function with search_path applies cleanly
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_s1_0_q4_probe ON learning.predictions(prediction_date);"
            )
            conn.execute(
                "CREATE OR REPLACE FUNCTION learning.s1_0_q4_probe_trg() RETURNS TRIGGER "
                "LANGUAGE plpgsql SET search_path = learning, pg_temp AS $$ BEGIN RETURN NEW; END; $$;"
            )
            proconfig = conn.execute(
                "SELECT proconfig FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'learning' AND p.proname = 's1_0_q4_probe_trg'"
            ).fetchone()
            self.assertIsNotNone(proconfig)
            self.assertIn("search_path=learning, pg_temp", proconfig[0])
            conn.rollback()


if __name__ == "__main__":
    unittest.main()
