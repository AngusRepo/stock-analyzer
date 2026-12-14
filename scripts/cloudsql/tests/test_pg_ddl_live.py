#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for S0-2 (Card #681).

SPEC §3 #5: Reads CLOUDSQL_TEST_PG_DSN from environment; FAILS (NEVER skips) if unset!
Verifies on live PG 16 (LC_COLLATE='C'):
  1. All 7 domains' DDL (00 -> 10 -> 20 -> 30 -> 50) apply with 0 errors and pg_catalog_diff == 0 (learning first).
  2. Auto-generated duplicate-insert test for EVERY PK & UNIQUE across all 7 domains raises 23505 (UniqueViolation).
  3. Positive & negative (23514 CheckViolation) tests for translated CHECKs (json_valid, GLOB, LIKE->ILIKE, julianday/date, NaN).
  4. All 4 function defaults output strings matching local SQLite output format regex verbatim.
  5. 50_identity_setval respects sqlite_sequence.seq (nextval > seq even on empty table) + --partition variant applies with diff==0.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import unittest
from pathlib import Path

import psycopg
from psycopg import errors as pg_errors

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build_pg_ddl as bpd  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import sqlite_expr_to_pg as sep  # noqa: E402

LOGICAL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")
DDL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl")


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §3 #5): CLOUDSQL_TEST_PG_DSN environment variable MUST be set for live PG16 tests (never skip)!"
        )
    return dsn


def _dummy_val_for_col(col: dict, seq_num: int) -> object:
    pg_t = bpd.TYPE_MAP[col["decl_type"].strip().upper()]
    if pg_t == "BIGINT":
        return seq_num
    if pg_t == "DOUBLE PRECISION":
        return float(seq_num) + 0.5
    if pg_t == "BYTEA":
        return b"ok"
    name = col["name"].lower()
    if "checksum" in name or "sha256" in name:
        return "a" * 64
    if "json" in name:
        return "{}"
    if "date" in name:
        return f"2026-12-{(seq_num % 28) + 1:02d}"
    return f"v_{seq_num}"


class TestPgDdlLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        cls.excl = bpd.load_exclusions()
        cls.logicals = {
            dom: json.loads((LOGICAL_DIR / f"{dom}.json").read_text(encoding="utf-8"))
            for dom in bpd.EXPECTED_DOMAINS
        }
        # Fresh clean apply of all 7 domains (learning first!)
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            for dom in bpd.EXPECTED_DOMAINS:
                conn.execute(f'DROP SCHEMA IF EXISTS "{dom}" CASCADE')
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS s02_part_test CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS s02_default_test CASCADE")

            for dom in bpd.EXPECTED_DOMAINS:
                bundle = bpd.build_domain_ddl_bundle(cls.logicals[dom], exclusions=cls.excl)
                for fname in (
                    "00_schema_compat.sql",
                    "10_tables.sql",
                    "20_indexes.sql",
                    "30_foreign_keys.sql",
                    "50_identity_setval.sql",
                ):
                    conn.execute(bundle[fname])

    def test_1_all_7_domains_pg_catalog_diff_zero_and_collation_c(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            for dom in bpd.EXPECTED_DOMAINS:
                cat = pcd.inspect_pg_domain_catalog(conn, dom)
                self.assertEqual(cat["datcollate"], "C")
                rep = pcd.diff_pg_catalog_against_logical(cat, self.logicals[dom], exclusions=self.excl)
                self.assertEqual(rep["diff_count"], 0, f"Catalog diff non-zero for {dom}: {rep['diffs'][:5]}")

    def test_2_every_pk_and_unique_raises_23505_across_all_7_domains(self) -> None:
        """Auto-generated duplicate insert test for EVERY PK & non-partial UNIQUE across all 7 domains."""
        expected_unique_count = 0
        tested_unique_count = 0

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            for dom in bpd.EXPECTED_DOMAINS:
                logical = self.logicals[dom]
                active_tbls = {
                    t["name"]: t
                    for t in logical["tables"]
                    if not bpd.is_excluded_table(dom, t["name"], self.excl)
                }
                # Count all table PK/UNIQUE constraints + non-partial UNIQUE indexes (excluding redundant 17)
                unique_targets: list[tuple[str, str, list[str]]] = []
                for tname, tbl in active_tbls.items():
                    seen_col_sets: set[tuple[str, ...]] = set()
                    for u in tbl.get("uniques") or []:
                        if u["origin"] in ("pk", "u"):
                            key = tuple(u["cols"])
                            if key not in seen_col_sets:
                                seen_col_sets.add(key)
                                unique_targets.append((tname, u["name"], list(u["cols"])))
                for idx in logical.get("indexes") or []:
                    if not idx["unique"] or idx.get("where"):
                        continue
                    if bpd.is_excluded_index(dom, idx["name"], idx["table"], self.excl):
                        continue
                    if idx["table"] not in active_tbls:
                        continue
                    # Only simple column unique indexes (non-expression)
                    if all("(" not in c for c in idx["cols"]):
                        cols = [re.sub(r"\s+(ASC|DESC)\s*$", "", c.strip(), flags=re.I).strip('"`[]') for c in idx["cols"]]
                        unique_targets.append((idx["table"], idx["name"], cols))

                expected_unique_count += len(unique_targets)

                for tname, uname, ucols in unique_targets:
                    tbl = active_tbls[tname]
                    cols = tbl["columns"]
                    q_tbl = f'"{dom}"."{tname}"'
                    conn.execute("SAVEPOINT sp_u")
                    try:
                        # Drop FKs & CHECKs only inside this rolled-back savepoint so synthetic values isolate 23505
                        con_rows = conn.execute(
                            """
                            SELECT con.conname
                            FROM pg_constraint con
                            JOIN pg_class c ON c.oid = con.conrelid
                            JOIN pg_namespace n ON n.oid = c.relnamespace
                            WHERE n.nspname = %s AND c.relname = %s AND con.contype IN ('f', 'c')
                            """,
                            (dom, tname),
                        ).fetchall()
                        for (cname,) in con_rows:
                            conn.execute(f'ALTER TABLE {q_tbl} DROP CONSTRAINT "{cname}"')

                        col_names_sql = ", ".join(f'"{c["name"]}"' for c in cols)
                        ph = ", ".join(["%s"] * len(cols))
                        ins_sql = f"INSERT INTO {q_tbl} ({col_names_sql}) VALUES ({ph})"

                        row1 = [_dummy_val_for_col(c, 1) for c in cols]
                        # Row 2 keeps exact duplicate values on ucols, distinct values on all other columns
                        ucol_set = set(ucols)
                        row2 = [
                            row1[i] if cols[i]["name"] in ucol_set else _dummy_val_for_col(cols[i], 2)
                            for i in range(len(cols))
                        ]
                        conn.execute(ins_sql, row1)
                        conn.execute("SAVEPOINT sp_dup")
                        with self.assertRaises(pg_errors.UniqueViolation) as ctx:
                            conn.execute(ins_sql, row2)
                        self.assertEqual(ctx.exception.sqlstate, "23505")
                        conn.execute("ROLLBACK TO SAVEPOINT sp_dup")
                        tested_unique_count += 1
                    finally:
                        conn.execute("ROLLBACK TO SAVEPOINT sp_u")
            conn.rollback()

        self.assertGreater(expected_unique_count, 350)
        self.assertEqual(tested_unique_count, expected_unique_count)

    def test_3_translated_checks_positive_and_negative_23514(self) -> None:
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # A. json_valid CHECK on learning.active8_ensemble_artifacts_v1 (0 FKs!)
            conn.execute("SAVEPOINT sp_json")
            conn.execute(
                """
                INSERT INTO learning.active8_ensemble_artifacts_v1
                  (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version,
                   payload_json, payload_checksum, base_artifact_set_checksum, validation_decision,
                   validation_json, archive_uri, state, production_effect)
                VALUES ('a1', 'c1', 'r1', '2026-12-10', 'active8-oof-ensemble-serving-artifact-v1',
                        '{"k":1}', %s, %s, 'PASS', '{}', 'local://art', 'candidate', 0)
                """,
                ("a" * 64, "b" * 64),
            )
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute(
                    """
                    INSERT INTO learning.active8_ensemble_artifacts_v1
                      (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version,
                       payload_json, payload_checksum, base_artifact_set_checksum, validation_decision,
                       validation_json, archive_uri, state, production_effect)
                    VALUES ('a2', 'c1', 'r1', '2026-12-10', 'active8-oof-ensemble-serving-artifact-v1',
                            '{not-valid-json', %s, %s, 'PASS', '{}', 'local://art', 'candidate', 0)
                    """,
                    ("a" * 64, "b" * 64),
                )
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_json")

            # B. GLOB CHECK on ops.s12_structure_batch_runs (case-sensitive anchored regex!)
            conn.execute("SAVEPOINT sp_glob")
            conn.execute(
                """
                INSERT INTO ops.s12_structure_batch_runs (run_id, trade_date, source, status, artifact_checksum)
                VALUES ('r1', '2026-12-10', 'evening_chain', 'pending', 'sha256:0123abcd')
                """
            )
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute(
                    """
                    INSERT INTO ops.s12_structure_batch_runs (run_id, trade_date, source, status, artifact_checksum)
                    VALUES ('r2', '2026-12-10', 'evening_chain', 'pending', 'SHA256:0123abcd')
                    """
                )
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_glob")

            # C. julianday date CHECK on learning.paired_nav_cold_objects_v1 (retain_until >= verified_at + 3650d)
            conn.execute("SAVEPOINT sp_jday")
            conn.execute(
                """
                INSERT INTO learning.paired_nav_cold_objects_v1
                  (snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count,
                   view_kind, view_checksum, view_part_count, verified_at, retain_until)
                VALUES ('s1', %s, 'k1', 10, 1, 'full', %s, 1, '2026-12-10', '2036-12-15')
                """,
                ("c" * 64, "d" * 64),
            )
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute(
                    """
                    INSERT INTO learning.paired_nav_cold_objects_v1
                      (snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count,
                       view_kind, view_checksum, view_part_count, verified_at, retain_until)
                    VALUES ('s2', %s, 'k2', 10, 1, 'full', %s, 1, '2026-12-10', '2027-01-01')
                    """,
                    ("e" * 64, "f" * 64),
                )
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_jday")

            # D. NaN CHECK on DOUBLE PRECISION (market.stock_prices.close)
            conn.execute("SAVEPOINT sp_nan")
            conn.execute("INSERT INTO market.stock_prices (stock_id, date, close) VALUES (1, '2026-12-10', 100.5)")
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute("INSERT INTO market.stock_prices (stock_id, date, close) VALUES (2, '2026-12-10', 'NaN'::float8)")
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_nan")

            # E. Translated LIKE -> ILIKE (ASCII case-insensitive parity with SQLite)
            conn.execute("SAVEPOINT sp_like")
            pg_like_expr = sep.translate_expr("val LIKE '%_run_report'")
            conn.execute(f"CREATE TEMP TABLE tmp_like_chk (val TEXT CHECK ({pg_like_expr}))")
            conn.execute("INSERT INTO tmp_like_chk VALUES ('FOO_RUN_REPORT')")  # MUST pass under ILIKE!
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute("INSERT INTO tmp_like_chk VALUES ('foo_other')")
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_like")

            conn.rollback()

    def test_4_all_four_function_defaults_match_sqlite_output_regex(self) -> None:
        # Compare live SQLite vs live PG16 output strings for all 4 supported defaults
        sconn = sqlite3.connect(":memory:")
        sconn.execute(
            """
            CREATE TABLE t_def (
              c1 TEXT DEFAULT CURRENT_TIMESTAMP,
              c2 TEXT DEFAULT (datetime('now')),
              c3 TEXT DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ','now')),
              c4 TEXT DEFAULT (datetime('now','+400 days'))
            )
            """
        )
        sconn.execute("INSERT INTO t_def DEFAULT VALUES")
        s_row = sconn.execute("SELECT c1, c2, c3, c4 FROM t_def").fetchone()
        sconn.close()

        re_std = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
        re_iso_ms = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")

        with psycopg.connect(self.dsn, autocommit=False) as conn:
            d1 = bpd.translate_default("CURRENT_TIMESTAMP", "TEXT", col_ref="x")
            d2 = bpd.translate_default("datetime('now')", "TEXT", col_ref="x")
            d3 = bpd.translate_default("STRFTIME('%Y-%m-%dT%H:%M:%fZ','now')", "TEXT", col_ref="x")
            d4 = bpd.translate_default("datetime('now','+400 days')", "TEXT", col_ref="x")
            conn.execute(
                f"""
                CREATE TEMP TABLE t_pg_def (
                  c1 TEXT DEFAULT {d1},
                  c2 TEXT DEFAULT {d2},
                  c3 TEXT DEFAULT {d3},
                  c4 TEXT DEFAULT {d4}
                )
                """
            )
            conn.execute("INSERT INTO t_pg_def DEFAULT VALUES")
            p_row = conn.execute("SELECT c1, c2, c3, c4 FROM t_pg_def").fetchone()
            conn.rollback()

        for idx, pat in ((0, re_std), (1, re_std), (2, re_iso_ms), (3, re_std)):
            self.assertRegex(s_row[idx], pat)
            self.assertRegex(p_row[idx], pat)
        # c4 must be ~400 days ahead of c1 (different year!)
        self.assertGreater(p_row[3], p_row[0])

    def test_5_setval_respects_sqlite_sequence_and_partition_variant_live(self) -> None:
        # 1. Verify setval uses sqlite_sequence.seq even when table is empty
        fake_log = {
            "domain": "s02_default_test",
            "source": "repo@unit",
            "captured_at": "2026-12-14T00:00:00Z",
            "tables": [
                {
                    "name": "auto_tbl",
                    "without_rowid": False,
                    "rowid_alias": "id",
                    "columns": [
                        {"name": "id", "decl_type": "INTEGER", "notnull": True, "default": None, "pk_pos": 1},
                        {"name": "val", "decl_type": "TEXT", "notnull": False, "default": None, "pk_pos": 0},
                    ],
                    "uniques": [{"name": "pk_auto_tbl", "cols": ["id"], "origin": "pk"}],
                    "checks": [],
                    "fks": [],
                    "sql": "",
                }
            ],
            "indexes": [],
            "triggers": [],
            "sqlite_sequence": [{"name": "auto_tbl", "seq": 5000}],
            "prod_only_objects": [],
            "repo_only_objects": [],
        }
        bundle = bpd.build_domain_ddl_bundle(fake_log, exclusions=self.excl)
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "50_identity_setval.sql"):
                conn.execute(bundle[fname])
            nxt = conn.execute(
                "SELECT nextval(pg_get_serial_sequence('s02_default_test.auto_tbl', 'id'))"
            ).fetchone()[0]
            self.assertGreater(nxt, 5000)
            conn.rollback()

        # 2. Verify --partition variant of learning applies cleanly inside a rolled-back tx & strategy_label_matrix_v4 is relkind='p'
        part_bundle = bpd.build_domain_ddl_bundle(self.logicals["learning"], exclusions=self.excl, partition=True)
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            conn.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "30_foreign_keys.sql", "50_identity_setval.sql"):
                conn.execute(part_bundle[fname])
            rk = conn.execute(
                """
                SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'learning' AND c.relname = 'strategy_label_matrix_v4'
                """
            ).fetchone()[0]
            self.assertEqual(rk, "p")
            cat = pcd.inspect_pg_domain_catalog(conn, "learning")
            rep = pcd.diff_pg_catalog_against_logical(cat, self.logicals["learning"], exclusions=self.excl)
            self.assertEqual(rep["diff_count"], 0, rep["diffs"][:5])
            conn.rollback()


if __name__ == "__main__":
    unittest.main(verbosity=2)
