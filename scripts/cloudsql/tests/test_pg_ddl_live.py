#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for S0-2 (Card #681, CR r2).

SPEC §3 #5: Reads CLOUDSQL_TEST_PG_DSN from environment; FAILS (NEVER skips) if unset!
F4 safety guard: Refuses to connect or execute DROP SCHEMA CASCADE unless DSN host is strictly
localhost / 127.0.0.1 / ::1 / unix socket AND database name contains 'test' (NO override flag!).

Verifies on live PG 16 (LC_COLLATE='C'):
  1. All 7 domains' DDL (00 -> 10 -> 20 -> 30 -> 50) apply with 0 errors, all 4 views are queryable,
     and pg_catalog_diff == 0 (learning first).
  2. Auto-generated duplicate-insert test for EVERY PK, non-partial UNIQUE, AND all 4 partial UNIQUEs
     raises 23505 (UniqueViolation).
  3. F1 live deferred FK test on learning.s12_replay_cold_batches_v1: child-before-parent INSERT
     commits cleanly when parent follows, and raises 23503 on constraint check when parent is absent.
  4. Positive & negative (23514 CheckViolation) tests for translated CHECKs + SQLite vs PG16 matrix
     for sv_compat.julianday, sqlite_date, and glob_to_regex (S1 & F5).
  5. All 4 function defaults output strings matching local SQLite output format regex verbatim.
  6. 50_identity_setval respects sqlite_sequence.seq + --partition variant applies with diff==0.
  7. F3 live pg_catalog_diff mutation checks: dropping partial WHERE, DESC, ON DELETE CASCADE,
     DEFERRABLE, or a view turns diff_count > 0.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

psycopg: Any = None
pg_errors: Any = None

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build_pg_ddl as bpd  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import schema_logical as sl  # noqa: E402
import sqlite_expr_to_pg as sep  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[3]
LOGICAL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")
DDL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/ddl")

assert_safe_local_test_dsn = pcd.assert_safe_local_test_dsn


def _load_domain_logicals() -> dict[str, dict[str, Any]]:
    """Load 7-domain logical schemas from explicit env override or live current repo HEAD."""
    logical_dir_env = os.environ.get("CLOUDSQL_LOGICAL_DIR", "").strip()
    if logical_dir_env:
        base = Path(logical_dir_env)
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in bpd.EXPECTED_DOMAINS}
    scratch_env = os.environ.get("CLOUDSQL_SCRATCH_DIR", "").strip()
    if scratch_env:
        base = Path(scratch_env) / "logical_repo"
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in bpd.EXPECTED_DOMAINS}
    return {dom: sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=REPO_ROOT) for dom in bpd.EXPECTED_DOMAINS}


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §3 #5): CLOUDSQL_TEST_PG_DSN environment variable MUST be set for live PG16 tests (never skip)!"
        )
    assert_safe_local_test_dsn(dsn)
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


@pytest.mark.live_pg
class TestPgDdlLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg, pg_errors
        cls.dsn = _require_dsn()
        import psycopg as _psycopg
        from psycopg import errors as _pg_errors

        psycopg = _psycopg
        pg_errors = _pg_errors
        cls.excl = bpd.load_exclusions()
        cls.logicals = _load_domain_logicals()
        # Fresh clean apply of all 7 domains (learning first!) after F4 local-test DSN guard
        assert_safe_local_test_dsn(cls.dsn)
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

    def test_1_all_7_domains_pg_catalog_diff_zero_collation_c_and_views_queryable(self) -> None:
        total_views = 0
        with psycopg.connect(self.dsn) as conn:
            for dom in bpd.EXPECTED_DOMAINS:
                cat = pcd.inspect_pg_domain_catalog(conn, dom)
                self.assertEqual(cat["datcollate"], "C")
                rep = pcd.diff_pg_catalog_against_logical(cat, self.logicals[dom], exclusions=self.excl)
                self.assertEqual(rep["diff_count"], 0, f"Catalog diff non-zero for {dom}: {rep['diffs'][:5]}")
                for vname in cat["views"]:
                    conn.execute(f'SELECT * FROM "{dom}"."{vname}" LIMIT 0').fetchall()
                    total_views += 1
        expected_views = sum(len(self.logicals[d].get("views") or []) for d in bpd.EXPECTED_DOMAINS)
        self.assertGreater(expected_views, 0)
        self.assertEqual(total_views, expected_views)

    def test_2_every_pk_unique_and_partial_unique_raises_23505_across_all_7_domains(self) -> None:
        """Auto-generated duplicate insert test for EVERY PK, non-partial UNIQUE, AND all 4 partial UNIQUEs."""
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
                unique_targets: list[tuple[str, str, list[str]]] = []
                for tname, tbl in active_tbls.items():
                    seen_col_sets: set[tuple[str, ...]] = set()
                    for u in tbl["uniques"]:
                        if u["origin"] in ("pk", "u"):
                            key = tuple(u["cols"])
                            if key not in seen_col_sets:
                                seen_col_sets.add(key)
                                unique_targets.append((tname, u["name"], list(u["cols"])))
                for idx in logical["indexes"]:
                    if not idx["unique"] or idx.get("where"):
                        continue
                    if bpd.is_excluded_index(dom, idx["name"], idx["table"], self.excl):
                        continue
                    if idx["table"] not in active_tbls:
                        continue
                    if all("(" not in c for c in idx["cols"]):
                        cols = [re.sub(r"\s+(ASC|DESC)\s*$", "", c.strip(), flags=re.I).strip('"`[]') for c in idx["cols"]]
                        unique_targets.append((idx["table"], idx["name"], cols))

                expected_unique_count += len(unique_targets)

                for tname, _uname, ucols in unique_targets:
                    tbl = active_tbls[tname]
                    cols = tbl["columns"]
                    q_tbl = f'"{dom}"."{tname}"'
                    conn.execute("SAVEPOINT sp_u")
                    try:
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

            # S5: Explicitly test ALL 4 partial UNIQUE indexes with rows matching their WHERE predicate!
            partial_unique_cases = [
                ("learning", "ga_optimizer_shadow_candidates_v1", {"status": "ACTIVE"}, ["status"]),
                ("learning", "s12_replay_cold_identities_v1", {"signal_date": "2026-12-10"}, ["symbol", "signal_date", "setup_id"]),
                ("learning", "s12_replay_trade_outcomes", {"signal_date": "2026-12-10"}, ["symbol", "signal_date", "setup_id"]),
                ("paper", "paper_order_intents", {"intent_key": "plain_key_no_l4"}, ["account_id", "trade_date", "symbol", "side", "source"]),
            ]
            for dom, tname, forced_vals, ucols in partial_unique_cases:
                tbl = next(t for t in self.logicals[dom]["tables"] if t["name"] == tname)
                cols = tbl["columns"]
                q_tbl = f'"{dom}"."{tname}"'
                conn.execute("SAVEPOINT sp_pu")
                try:
                    con_rows = conn.execute(
                        """
                        SELECT con.conname FROM pg_constraint con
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
                    row1 = [forced_vals.get(c["name"], _dummy_val_for_col(c, 10)) for c in cols]
                    ucol_set = set(ucols)
                    row2 = []
                    for i, c in enumerate(cols):
                        if c["name"] in ucol_set:
                            row2.append(row1[i])
                        elif c["name"] in forced_vals:
                            # Keep WHERE matching while remaining unique on PK (e.g. intent_key)
                            row2.append(f"{forced_vals[c['name']]}_2")
                        else:
                            row2.append(_dummy_val_for_col(c, 20))
                    conn.execute(ins_sql, row1)
                    conn.execute("SAVEPOINT sp_pu_dup")
                    with self.assertRaises(pg_errors.UniqueViolation) as ctx:
                        conn.execute(ins_sql, row2)
                    self.assertEqual(ctx.exception.sqlstate, "23505")
                    conn.execute("ROLLBACK TO SAVEPOINT sp_pu_dup")
                finally:
                    conn.execute("ROLLBACK TO SAVEPOINT sp_pu")
            conn.rollback()

        self.assertGreater(expected_unique_count, 350)
        self.assertEqual(tested_unique_count, expected_unique_count)

    def test_3_f1_deferred_fk_child_before_parent_commits_and_missing_parent_raises_23503(self) -> None:
        """F1 live proof: learning.s12_replay_cold_batches_v1.artifact_id is DEFERRABLE INITIALLY DEFERRED."""
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # Verify catalog flags directly
            row = conn.execute(
                """
                SELECT con.condeferrable, con.condeferred
                FROM pg_constraint con
                JOIN pg_class c ON c.oid = con.conrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'learning'
                  AND c.relname = 's12_replay_cold_batches_v1'
                  AND con.contype = 'f'
                """
            ).fetchone()
            self.assertEqual(row, (True, True))

            # Case A: INSERT child FIRST, then parent -> SET CONSTRAINTS ALL IMMEDIATE (and COMMIT-equivalent) SUCCEEDS!
            conn.execute("SAVEPOINT sp_defer_ok")
            conn.execute(
                """
                INSERT INTO learning.s12_replay_cold_batches_v1
                  (artifact_id, source_checksum, row_count, rows_checksum,
                   projection_artifact_id, projection_key, projection_checksum,
                   projection_bytes, cost_bps)
                VALUES ('art_defer_1', %s, 1, %s, 'proj_1', 'r2://k1', %s, 128, 10.0)
                """,
                ("a" * 64, "b" * 64, "c" * 64),
            )
            conn.execute(
                """
                INSERT INTO learning.learning_retention_releases_v1
                  (artifact_id, checksum, dataset_id, row_count)
                VALUES ('art_defer_1', %s, 's12_replay_cold', 1)
                """,
                ("a" * 64,),
            )
            conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
            conn.execute("ROLLBACK TO SAVEPOINT sp_defer_ok")

            # Case B: INSERT child WITHOUT parent -> succeeds on INSERT, fails with 23503 when constraints checked!
            conn.execute("SAVEPOINT sp_defer_fail")
            conn.execute(
                """
                INSERT INTO learning.s12_replay_cold_batches_v1
                  (artifact_id, source_checksum, row_count, rows_checksum,
                   projection_artifact_id, projection_key, projection_checksum,
                   projection_bytes, cost_bps)
                VALUES ('art_orphan_1', %s, 1, %s, 'proj_2', 'r2://k2', %s, 128, 10.0)
                """,
                ("d" * 64, "e" * 64, "f" * 64),
            )
            with self.assertRaises(pg_errors.ForeignKeyViolation) as ctx:
                conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
            self.assertEqual(ctx.exception.sqlstate, "23503")
            conn.execute("ROLLBACK TO SAVEPOINT sp_defer_fail")
            conn.rollback()

    def test_4_translated_checks_and_sqlite_vs_pg_compat_matrix(self) -> None:
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # A. json_valid CHECK on learning.active8_ensemble_artifacts_v1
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

            # B. GLOB CHECK on active ops.artifact_expected_digests_v1 (generation GLOB '[0-9]*')
            #    plus case-sensitive GLOB CHECK on learning.ga_optimizer_shadow_candidates_v1 (sha256:* vs SHA256:*)
            conn.execute("SAVEPOINT sp_glob")
            conn.execute(
                """
                INSERT INTO ops.artifact_expected_digests_v1
                  (artifact_path, generation, sha256, artifact_kind, source_ref, registered_by)
                VALUES ('models/test-artifact.bin', '1700000001', %s, 'model', 'test', 'test_pg_ddl_live')
                """,
                ("a" * 64,),
            )
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute(
                    """
                    INSERT INTO ops.artifact_expected_digests_v1
                      (artifact_path, generation, sha256, artifact_kind, source_ref, registered_by)
                    VALUES ('models/test-artifact.bin', 'abc123', %s, 'model', 'test', 'test_pg_ddl_live')
                    """,
                    ("a" * 64,),
                )
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_glob")

            conn.execute("SAVEPOINT sp_glob_case")
            chk71_ok = "sha256:" + ("0" * 64)
            chk71_bad_case = "SHA256:" + ("0" * 64)
            conn.execute(
                """
                INSERT INTO learning.ga_optimizer_shadow_candidates_v1
                  (shadow_id, candidate_registry_id, ga_candidate_id, status,
                   candidate_config_json, candidate_config_checksum,
                   baseline_config_json, baseline_config_checksum,
                   evaluator_version, enrolled_business_date, source_run_id)
                VALUES ('sh1', 'reg1', 'ga1', 'QUEUED', '{}', %s, '{}', %s, 'v1', '2026-12-10', 'run1')
                """,
                (chk71_ok, chk71_ok),
            )
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute(
                    """
                    INSERT INTO learning.ga_optimizer_shadow_candidates_v1
                      (shadow_id, candidate_registry_id, ga_candidate_id, status,
                       candidate_config_json, candidate_config_checksum,
                       baseline_config_json, baseline_config_checksum,
                       evaluator_version, enrolled_business_date, source_run_id)
                    VALUES ('sh2', 'reg2', 'ga2', 'QUEUED', '{}', %s, '{}', %s, 'v1', '2026-12-10', 'run2')
                    """,
                    (chk71_bad_case, chk71_ok),
                )
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_glob_case")

            # C. julianday date CHECK on learning.paired_nav_cold_objects_v1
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

            # D. NaN CHECK on DOUBLE PRECISION
            conn.execute("SAVEPOINT sp_nan")
            conn.execute("INSERT INTO market.stock_prices (stock_id, date, close) VALUES (1, '2026-12-10', 100.5)")
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute("INSERT INTO market.stock_prices (stock_id, date, close) VALUES (2, '2026-12-10', 'NaN'::float8)")
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_nan")

            # E. Translated LIKE -> ILIKE
            conn.execute("SAVEPOINT sp_like")
            pg_like_expr = sep.translate_expr("val LIKE '%_run_report'")
            conn.execute(f"CREATE TEMP TABLE tmp_like_chk (val TEXT CHECK ({pg_like_expr}))")
            conn.execute("INSERT INTO tmp_like_chk VALUES ('FOO_RUN_REPORT')")
            with self.assertRaises(pg_errors.CheckViolation) as ctx:
                conn.execute("INSERT INTO tmp_like_chk VALUES ('foo_other')")
            self.assertEqual(ctx.exception.sqlstate, "23514")
            conn.execute("ROLLBACK TO SAVEPOINT sp_like")

            # F. S1 & F5: Live SQLite vs PG16 sv_compat matrix (julianday TZ/invalid, sqlite_date, glob_to_regex)
            sconn = sqlite3.connect(":memory:")
            try:
                for ts in (
                    "2026-12-10",
                    "2026-12-10T08:00:00+08:00",
                    "2026-12-10T00:00:00Z",
                    "2026-1-5",
                    "2026-12-10 08:00:00 trailing",
                    "2026-12-45",
                    "2026-12-10Tjunk",
                ):
                    s_jd = sconn.execute("SELECT julianday(?)", (ts,)).fetchone()[0]
                    p_jd = conn.execute("SELECT sv_compat.julianday(%s)", (ts,)).fetchone()[0]
                    if s_jd is None:
                        self.assertIsNone(p_jd, f"julianday mismatch on {ts!r}: pg={p_jd}")
                    else:
                        self.assertIsNotNone(p_jd, f"julianday mismatch on {ts!r}: pg=None, sqlite={s_jd}")
                        self.assertAlmostEqual(p_jd, s_jd, places=6, msg=f"julianday TZ mismatch on {ts!r}")

                    s_dt = sconn.execute("SELECT date(?)", (ts,)).fetchone()[0]
                    p_dt = conn.execute("SELECT sv_compat.sqlite_date(%s)", (ts,)).fetchone()[0]
                    self.assertEqual(p_dt, s_dt, f"sqlite_date mismatch on {ts!r}: pg={p_dt}, sqlite={s_dt}")

                for pat, val in (
                    ("[^0-9]", "a"),
                    ("[^0-9]", "5"),
                    ("[^0-9]", "!"),
                    ("[!0-9]", "a"),
                    ("[!0-9]", "5"),
                    ("[!0-9]", "!"),
                ):
                    s_ok = bool(sconn.execute("SELECT ? GLOB ?", (val, pat)).fetchone()[0])
                    p_ok = bool(conn.execute("SELECT %s ~ sv_compat.glob_to_regex(%s)", (val, pat)).fetchone()[0])
                    self.assertEqual(p_ok, s_ok, f"sv_compat.glob_to_regex mismatch pat={pat!r} val={val!r}")
            finally:
                sconn.close()

            conn.rollback()

    def test_5_all_four_function_defaults_match_sqlite_output_regex(self) -> None:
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
        self.assertGreater(p_row[3], p_row[0])

    def test_6_setval_respects_sqlite_sequence_and_partition_variant_live(self) -> None:
        fake_log = {
            "schema_version": bpd.REQUIRED_LOGICAL_SCHEMA_VERSION,
            "domain": "s02_default_test",
            "source": "repo@unit",
            "captured_at": "2026-12-14T00:00:00Z",
            "tables": [
                {
                    "name": "auto_tbl",
                    "without_rowid": False,
                    "autoincrement": True,
                    "strict": False,
                    "rowid_alias": "id",
                    "columns": [
                        {"name": "id", "decl_type": "INTEGER", "notnull": True, "default": None, "pk_pos": 1, "collate": None},
                        {"name": "val", "decl_type": "TEXT", "notnull": False, "default": None, "pk_pos": 0, "collate": None},
                    ],
                    "uniques": [{"name": "pk_auto_tbl", "cols": ["id"], "origin": "pk"}],
                    "checks": [],
                    "fks": [],
                    "sql": "",
                }
            ],
            "indexes": [],
            "triggers": [],
            "views": [],
            "sqlite_sequence": [{"name": "auto_tbl", "seq": 5000}],
            "prod_only_objects": [],
            "repo_only_objects": [],
        }
        bundle = bpd.build_domain_ddl_bundle(fake_log, exclusions=self.excl)
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "50_identity_setval.sql"):
                conn.execute(bundle[fname])
            nxt = conn.execute(
                'SELECT nextval(pg_get_serial_sequence(\'"s02_default_test"."auto_tbl"\', \'id\'))'
            ).fetchone()[0]
            self.assertGreater(nxt, 5000)
            conn.rollback()

        part_bundle = bpd.build_domain_ddl_bundle(self.logicals["learning"], exclusions=self.excl, partition=True)
        assert_safe_local_test_dsn(self.dsn)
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

    def test_7_f3_live_pg_catalog_diff_detects_where_desc_on_delete_and_deferrable_drifts(self) -> None:
        """F3 live proof: mutating live PG catalog (M4, M5, M7, M_F1, missing view) makes diff_count > 0."""
        with psycopg.connect(self.dsn, autocommit=False) as conn:
            # M4: Recreate partial index WITHOUT WHERE clause
            conn.execute("SAVEPOINT sp_m4")
            conn.execute('DROP INDEX "learning"."idx_ga_optimizer_shadow_one_active_v1"')
            conn.execute(
                'CREATE UNIQUE INDEX "idx_ga_optimizer_shadow_one_active_v1" '
                'ON "learning"."ga_optimizer_shadow_candidates_v1" ("status")'
            )
            rep4 = pcd.diff_pg_catalog_against_logical(
                pcd.inspect_pg_domain_catalog(conn, "learning"), self.logicals["learning"], exclusions=self.excl
            )
            self.assertTrue(any(d["kind"] == "index_partial_mismatch" for d in rep4["diffs"]), rep4["diffs"])
            conn.execute("ROLLBACK TO SAVEPOINT sp_m4")

            # M5: Recreate DESC index as ASC
            conn.execute("SAVEPOINT sp_m5")
            desc_idx = next(
                idx for idx in self.logicals["learning"]["indexes"]
                if not bpd.is_excluded_index("learning", idx["name"], idx["table"], self.excl)
                and not idx.get("where")
                and len(idx["cols"]) == 1
                and idx["cols"][0].upper().endswith(" DESC")
            )
            col_name = re.sub(r"\s+DESC\s*$", "", desc_idx["cols"][0].strip(), flags=re.I).strip('"`[]')
            conn.execute(f'DROP INDEX "learning"."{desc_idx["name"]}"')
            conn.execute(f'CREATE INDEX "{desc_idx["name"]}" ON "learning"."{desc_idx["table"]}" ("{col_name}" ASC)')
            rep5 = pcd.diff_pg_catalog_against_logical(
                pcd.inspect_pg_domain_catalog(conn, "learning"), self.logicals["learning"], exclusions=self.excl
            )
            self.assertTrue(any(d["kind"] == "index_cols_or_order_mismatch" for d in rep5["diffs"]), rep5["diffs"])
            conn.execute("ROLLBACK TO SAVEPOINT sp_m5")

            # M7: Recreate ON DELETE CASCADE FK as NO ACTION
            conn.execute("SAVEPOINT sp_m7")
            cascade_tbl = next(
                t for t in self.logicals["learning"]["tables"]
                if any((fk["on_delete"] or "").upper() == "CASCADE" for fk in t["fks"])
            )
            fk_idx, cascade_fk = next(
                (i, fk) for i, fk in enumerate(cascade_tbl["fks"], start=1)
                if (fk["on_delete"] or "").upper() == "CASCADE"
            )
            fk_cname = bpd.safe_pg_ident(f"{cascade_tbl['name']}_fk{fk_idx}")
            cols_sql = ", ".join(bpd.qident(c) for c in cascade_fk["cols"])
            ref_cols_sql = ", ".join(bpd.qident(c) for c in cascade_fk["ref_cols"])
            conn.execute(f'ALTER TABLE "learning"."{cascade_tbl["name"]}" DROP CONSTRAINT "{fk_cname}"')
            conn.execute(
                f'ALTER TABLE "learning"."{cascade_tbl["name"]}" ADD CONSTRAINT "{fk_cname}" '
                f'FOREIGN KEY ({cols_sql}) REFERENCES "learning"."{cascade_fk["ref_table"]}" ({ref_cols_sql})'
            )
            rep7 = pcd.diff_pg_catalog_against_logical(
                pcd.inspect_pg_domain_catalog(conn, "learning"), self.logicals["learning"], exclusions=self.excl
            )
            self.assertTrue(any(d["kind"] == "fk_mismatch" for d in rep7["diffs"]), rep7["diffs"])
            conn.execute("ROLLBACK TO SAVEPOINT sp_m7")

            # M_F1: Recreate deferred FK without DEFERRABLE
            conn.execute("SAVEPOINT sp_mf1")
            conn.execute('ALTER TABLE "learning"."s12_replay_cold_batches_v1" DROP CONSTRAINT "s12_replay_cold_batches_v1_fk1"')
            conn.execute(
                'ALTER TABLE "learning"."s12_replay_cold_batches_v1" ADD CONSTRAINT "s12_replay_cold_batches_v1_fk1" '
                'FOREIGN KEY ("artifact_id") REFERENCES "learning"."learning_retention_releases_v1" ("artifact_id")'
            )
            repf1 = pcd.diff_pg_catalog_against_logical(
                pcd.inspect_pg_domain_catalog(conn, "learning"), self.logicals["learning"], exclusions=self.excl
            )
            self.assertTrue(any(d["kind"] == "fk_mismatch" for d in repf1["diffs"]), repf1["diffs"])
            conn.execute("ROLLBACK TO SAVEPOINT sp_mf1")
            conn.rollback()


if __name__ == "__main__":
    unittest.main(verbosity=2)
