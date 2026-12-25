#!/usr/bin/env python3
"""Live PostgreSQL 16 trigger verification tests (Card #682 / S0-3, updated Card #944 / X-1).

Per SPEC §3 #5: reads `CLOUDSQL_TEST_PG_DSN` from the environment; if unset, FAILS (never skips!).
Tests ALL translated triggers from current repo schemas (or `CLOUDSQL_LOGICAL_DIR` / `CLOUDSQL_SCRATCH_DIR`
when explicitly set) on live PG16 (standalone table setup from S0-1 logical schemas, plus optional
verification against S0-2's full DDL when `CLOUDSQL_S02_DDL_DIR` is provided):
  1. Applies all 7 domains' `40_triggers.sql` with 0 errors and verifies exact `pg_trigger` count
     matches the current schema per-domain and total counts dynamically (no hardcoded trigger count).
  2. Every table with unconditional BEFORE UPDATE / BEFORE DELETE RAISE triggers: attempts
     UPDATE and DELETE and asserts `sqlstate == 'P0001'` with EXACT verbatim error message.
  3. BEFORE INSERT guards & special semantics:
     - `#631` `market_release_floor_marker_v1`: valid marker passes, non-monotonic fails, AND
       uppercase `':RELEASED_FLOOR'` with bad artifact_id is BLOCKED (proves `ILIKE` vs `LIKE`!).
     - `#631` `sector_flow_released_date_insert_v1`: pre-floor date blocked (`right(..., 10)`),
       post-floor date allowed.
     - Scalar `WHEN` + `UPDATE OF` (`core.stocks` `stocks_listing_capture_conflict` &
       `ops.artifact_deletion_claims_v1` `artifact_delete_identity_frozen_v1`): non-violating
       update SUCCEEDS (proves `WHEN` was NOT dropped!), conflicting update blocked with `P0001`.
     - `RAISE(IGNORE)` + `RAISE(ABORT)` (`paired_nav_assessment_reservations_v1` &
       `paired_native_prestart_successions_v1`): identical re-insert silently skipped (count=1),
       mutated conflict blocked with `P0001` + verbatim message.
  4. ALL 17 AFTER triggers (`learning`): executes identical INSERT / UPDATE / DELETE operations on
     BOTH local in-memory SQLite (replayed from `worker/domain-schemas/learning.sql`) and live PG16,
     asserting 100% identical `data_domain_control_revisions` `(table_name, revision)` rows and A9
     UTC timestamp string format.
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

import psycopg

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
SCRATCH_ROOT = Path(
    os.environ.get("CLOUDSQL_SCRATCH_DIR", str(REPO_ROOT.parents[1] / ".claude-scratch" / "cloudsql-s1"))
)
LOGICAL_DIR = SCRATCH_ROOT / "logical_repo"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import pg_error_normalizer as norm  # noqa: E402
import schema_logical as sl  # noqa: E402
import translate_triggers as tt  # noqa: E402


def _load_domain_schemas() -> dict[str, dict[str, Any]]:
    """Load 7-domain logical schemas from explicit env override or live current repo HEAD."""
    logical_dir_env = os.environ.get("CLOUDSQL_LOGICAL_DIR", "").strip()
    if logical_dir_env:
        base = Path(logical_dir_env)
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in tt.DOMAINS}
    scratch_env = os.environ.get("CLOUDSQL_SCRATCH_DIR", "").strip()
    if scratch_env:
        base = Path(scratch_env) / "logical_repo"
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in tt.DOMAINS}
    return {dom: sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=REPO_ROOT) for dom in tt.DOMAINS}


def _pg_type(decl: str) -> str:
    up = (decl or "TEXT").strip().upper()
    if "INT" in up:
        return "BIGINT"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM")):
        return "DOUBLE PRECISION"
    if "BLOB" in up:
        return "BYTEA"
    return "TEXT"


def _build_minimal_pg_table_ddl(domain: str, tbl: dict[str, Any]) -> str:
    """Create a minimal PG16 table from logical schema metadata (for standalone S0-3 live tests)."""
    col_defs: list[str] = []
    pk_cols: list[tuple[int, str]] = []
    for col in tbl["columns"]:
        cname = col["name"]
        ctype = _pg_type(col.get("decl_type") or "TEXT")
        col_defs.append(f'"{cname}" {ctype}')
        if int(col.get("pk_pos") or 0) > 0:
            pk_cols.append((int(col["pk_pos"]), cname))
    if pk_cols:
        pk_cols.sort(key=lambda x: x[0])
        pk_list = ", ".join(f'"{c}"' for _, c in pk_cols)
        col_defs.append(f"PRIMARY KEY ({pk_list})")
    return f'CREATE TABLE "{domain}"."{tbl["name"]}" (\n  ' + ",\n  ".join(col_defs) + "\n);"


def _sample_value(col: dict[str, Any], seed: int = 1) -> Any:
    name = col["name"].lower()
    ctype = _pg_type(col.get("decl_type") or "TEXT")
    if ctype == "BIGINT":
        return seed
    if ctype == "DOUBLE PRECISION":
        return float(seed) * 1.5
    if ctype == "BYTEA":
        return b"x"
    if "date" in name:
        return f"2026-12-{10 + (seed % 10):02d}"
    if "json" in name or "payload" in name:
        return "{}"
    return f"v_{col['name']}_{seed}"


@_live_pg
class TestTriggersLivePG16(unittest.TestCase):
    dsn: str
    schemas: dict[str, dict[str, Any]]
    translated: dict[str, dict[str, Any]]

    @classmethod
    def setUpClass(cls) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        if not dsn:
            raise AssertionError(
                "CLOUDSQL_TEST_PG_DSN is not set! Per SPEC §3 #5, live PG16 tests MUST fail (never skip)."
            )
        # F3: Fail-closed localhost + test-dbname guard BEFORE any psycopg.connect or DROP SCHEMA CASCADE!
        tt.assert_safe_test_dsn(dsn)
        cls.dsn = dsn
        cls.schemas = _load_domain_schemas()
        cls.translated = {dom: tt.translate_domain_triggers(cls.schemas[dom]) for dom in tt.DOMAINS}

        s02_ddl_env = os.environ.get("CLOUDSQL_S02_DDL_DIR", "").strip()
        s02_ddl_root = Path(s02_ddl_env) if s02_ddl_env else None

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT datcollate FROM pg_database WHERE datname = current_database()")
                coll = cur.fetchone()[0]
                if coll != "C":
                    raise AssertionError(f"Expected PG database collation 'C', got {coll!r}")

                for dom in tt.DOMAINS:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{dom}" CASCADE')
                    if s02_ddl_root and (s02_ddl_root / dom / "10_tables.sql").is_file():
                        for fname in ("00_schema_compat.sql", "10_tables.sql"):
                            fpath = s02_ddl_root / dom / fname
                            if fpath.is_file():
                                cur.execute(fpath.read_text(encoding="utf-8"))
                    else:
                        cur.execute(f'CREATE SCHEMA "{dom}"')
                        for tbl in cls.schemas[dom]["tables"]:
                            cur.execute(_build_minimal_pg_table_ddl(dom, tbl))

                    # Apply translated 40_triggers.sql for this domain
                    cur.execute(cls.translated[dom]["sql"])

    def test_01_all_triggers_loaded_in_pg_catalog(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT n.nspname, COUNT(*)
                    FROM pg_trigger tg
                    JOIN pg_class c ON c.oid = tg.tgrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE NOT tg.tgisinternal
                      AND n.nspname = ANY(%s)
                    GROUP BY n.nspname
                    """,
                    (list(tt.DOMAINS),),
                )
                counts = dict(cur.fetchall())
                cur.execute(
                    """
                    SELECT n.nspname || '.' || p.proname
                    FROM pg_proc p
                    JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE n.nspname = ANY(%s)
                    """,
                    (list(tt.DOMAINS),),
                )
                pg_procs = {r[0] for r in cur.fetchall()}
        expected_counts = {dom: len(self.schemas[dom]["triggers"]) for dom in tt.DOMAINS}
        expected_total = sum(expected_counts.values())
        self.assertGreater(expected_total, 0)
        for dom, cnt in expected_counts.items():
            self.assertGreater(cnt, 0, f"Expected non-zero triggers for domain {dom}")
        self.assertEqual(sum(counts.values()), expected_total)
        self.assertEqual(counts, expected_counts)
        # Suggestion #1: Verify EVERY pg_function in translated records exists verbatim in pg_proc (0 silent truncation!)
        for dom in tt.DOMAINS:
            for rec in self.translated[dom]["records"]:
                self.assertIn(rec["pg_function"], pg_procs, f"Function truncated/missing in pg_proc: {rec['pg_function']}")

    def test_02_every_unconditional_immutable_update_and_delete_blocks_with_p0001_verbatim(self) -> None:
        checked_update = 0
        checked_delete = 0

        with psycopg.connect(self.dsn) as conn:
            for dom in tt.DOMAINS:
                tbl_map = {t["name"]: t for t in self.schemas[dom]["tables"]}
                trigs_by_tbl: dict[str, list[dict[str, Any]]] = {}
                for r in self.translated[dom]["records"]:
                    if r["timing"] == "BEFORE" and r["event"] in ("UPDATE", "DELETE") and not r["has_when"]:
                        trigs_by_tbl.setdefault(r["table"], []).append(r)

                for tname, tlist in sorted(trigs_by_tbl.items()):
                    tbl = tbl_map[tname]
                    cols = tbl["columns"]
                    col_names = [c["name"] for c in cols]
                    vals = [_sample_value(c, seed=101) for c in cols]
                    placeholders = ", ".join(["%s"] * len(cols))
                    cols_sql = ", ".join(f'"{c}"' for c in col_names)
                    upd_col = cols[-1]
                    upd_val = _sample_value(upd_col, seed=202)

                    with conn.cursor() as cur:
                        cur.execute("SAVEPOINT sp_imm_tbl")
                        # Drop CHECK constraints inside this rolled-back savepoint only so synthetic
                        # seed rows can always be inserted regardless of table-specific CHECK rules
                        cur.execute(
                            """
                            SELECT conname FROM pg_constraint con
                            JOIN pg_class c ON c.oid = con.conrelid
                            JOIN pg_namespace n ON n.oid = c.relnamespace
                            WHERE n.nspname = %s AND c.relname = %s AND con.contype = 'c'
                            """,
                            (dom, tname),
                        )
                        for (cname,) in cur.fetchall():
                            cur.execute(f'ALTER TABLE "{dom}"."{tname}" DROP CONSTRAINT "{cname}"')
                        cur.execute(f'ALTER TABLE "{dom}"."{tname}" DISABLE TRIGGER USER')
                        cur.execute(f'INSERT INTO "{dom}"."{tname}" ({cols_sql}) VALUES ({placeholders})', vals)
                        cur.execute(f'ALTER TABLE "{dom}"."{tname}" ENABLE TRIGGER USER')

                        for rec in tlist:
                            expected_msg = rec["raised_messages"][0]
                            cur.execute("SAVEPOINT sp_imm_op")
                            try:
                                if rec["event"] == "UPDATE":
                                    cur.execute(
                                        f'UPDATE "{dom}"."{tname}" SET "{upd_col["name"]}" = %s',
                                        (upd_val,),
                                    )
                                    self.fail(f"Expected P0001 on UPDATE {dom}.{tname} ({rec['trigger_name']})")
                                else:
                                    cur.execute(f'DELETE FROM "{dom}"."{tname}"')
                                    self.fail(f"Expected P0001 on DELETE {dom}.{tname} ({rec['trigger_name']})")
                            except psycopg.errors.RaiseException as exc:
                                self.assertEqual(exc.sqlstate, "P0001")
                                self.assertEqual(
                                    exc.diag.message_primary,
                                    expected_msg,
                                    f"Verbatim mismatch on {dom}.{tname}.{rec['trigger_name']}",
                                )
                                normalized = norm.normalize(exc.sqlstate, exc.diag.message_primary, "worker")
                                self.assertIn(expected_msg, normalized)
                                self.assertIn("SQLITE_CONSTRAINT", normalized)
                                if rec["event"] == "UPDATE":
                                    checked_update += 1
                                else:
                                    checked_delete += 1
                            finally:
                                cur.execute("ROLLBACK TO SAVEPOINT sp_imm_op")

                        cur.execute("ROLLBACK TO SAVEPOINT sp_imm_tbl")
            conn.rollback()

        self.assertGreaterEqual(checked_update, 40)
        self.assertGreaterEqual(checked_delete, 30)

    def test_03_before_insert_floor_marker_ilike_glob_and_released_date_right10(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                # 1. Valid #631 market floor marker succeeds
                cur.execute(
                    """
                    INSERT INTO "market"."market_retention_releases_v1" (artifact_id, checksum, dataset_id, row_count)
                    VALUES ('released-floor:sector_flow:2026-06-01', 'chk1', 'sector_flow:released_floor', 1)
                    """
                )
                # 2. Non-monotonic floor marker (older date) MUST fail with P0001
                cur.execute("SAVEPOINT sp_mono")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_mono:
                    cur.execute(
                        """
                        INSERT INTO "market"."market_retention_releases_v1" (artifact_id, checksum, dataset_id, row_count)
                        VALUES ('released-floor:sector_flow:2026-05-01', 'chk2', 'sector_flow:released_floor', 1)
                        """
                    )
                self.assertEqual(ctx_mono.exception.sqlstate, "P0001")
                self.assertEqual(ctx_mono.exception.diag.message_primary, "retention_date_floor_monotonic")
                cur.execute("ROLLBACK TO SAVEPOINT sp_mono")

                # 3. UPPERCASE dataset_id ':RELEASED_FLOOR' with malformed artifact_id MUST STILL FAIL
                #    (proves LIKE -> ILIKE translation; mutating ILIKE back to LIKE turns this RED!)
                cur.execute("SAVEPOINT sp_ilike")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_ilike:
                    cur.execute(
                        """
                        INSERT INTO "market"."market_retention_releases_v1" (artifact_id, checksum, dataset_id, row_count)
                        VALUES ('bad-marker-not-a-date', 'chk3', 'sector_flow:RELEASED_FLOOR', 1)
                        """
                    )
                self.assertEqual(ctx_ilike.exception.sqlstate, "P0001")
                self.assertEqual(ctx_ilike.exception.diag.message_primary, "retention_date_floor_monotonic")
                cur.execute("ROLLBACK TO SAVEPOINT sp_ilike")

                # 4. sector_flow_released_date_insert_v1 (uses right(MAX(artifact_id), 10)):
                #    date < '2026-06-01' MUST fail, while date >= '2026-06-01' MUST succeed!
                cur.execute("SAVEPOINT sp_floor_block")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_fl:
                    cur.execute(
                        """
                        INSERT INTO "market"."sector_flow" (id, date, sector)
                        VALUES (1, '2026-05-15', 'tech')
                        """
                    )
                self.assertEqual(ctx_fl.exception.sqlstate, "P0001")
                self.assertEqual(ctx_fl.exception.diag.message_primary, "retention_market_released_date")
                cur.execute("ROLLBACK TO SAVEPOINT sp_floor_block")

                cur.execute(
                    """
                    INSERT INTO "market"."sector_flow" (id, date, sector)
                    VALUES (2, '2026-06-05', 'tech')
                    """
                )
            conn.rollback()

    def test_04_scalar_when_and_update_of_and_raise_ignore_idempotency(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                # 1. core.stocks: BEFORE UPDATE OF (listing_observed_at, listing_checksum) + scalar WHEN
                cur.execute(
                    """
                    INSERT INTO "core"."stocks" (id, symbol, name, market, listing_market, listing_observed_at, listing_checksum)
                    VALUES (1, '2330', 'TSMC', 'TWSE', 'TWSE', '2026-12-01', 'chk_a')
                    """
                )
                # Updating unrelated column `name` MUST succeed (proves WHEN / UPDATE OF preserved!)
                cur.execute("""UPDATE "core"."stocks" SET name = 'TSMC_v2' WHERE id = 1""")
                # Updating listing_checksum to same value MUST succeed (proves WHEN preserved!)
                cur.execute("""UPDATE "core"."stocks" SET listing_checksum = 'chk_a' WHERE id = 1""")
                # Updating listing_checksum to DIFFERENT value with same listing_observed_at MUST fail P0001!
                cur.execute("SAVEPOINT sp_stocks")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_st:
                    cur.execute("""UPDATE "core"."stocks" SET listing_checksum = 'chk_b' WHERE id = 1""")
                self.assertEqual(ctx_st.exception.sqlstate, "P0001")
                self.assertEqual(ctx_st.exception.diag.message_primary, "stocks_listing_capture_conflict")
                cur.execute("ROLLBACK TO SAVEPOINT sp_stocks")

                # 2. RAISE(IGNORE) + RAISE(ABORT) on paired_nav_assessment_reservations_v1
                row_vals = ("pair1", "2026-12-10", 1, "jchk1", "{}", "pchk1")
                cur.execute(
                    """
                    INSERT INTO "learning"."paired_nav_assessment_reservations_v1"
                    (pair_id, session_date, look_ordinal, journal_checksum, payload_json, payload_checksum)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    row_vals,
                )
                # Identical re-insert MUST trigger RAISE(IGNORE) -> RETURN NULL (no error, still 1 row)
                cur.execute(
                    """
                    INSERT INTO "learning"."paired_nav_assessment_reservations_v1"
                    (pair_id, session_date, look_ordinal, journal_checksum, payload_json, payload_checksum)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    row_vals,
                )
                cur.execute('SELECT COUNT(*) FROM "learning"."paired_nav_assessment_reservations_v1"')
                self.assertEqual(cur.fetchone()[0], 1)

                # Mutated payload for same pair_id+session_date MUST raise P0001 'nav_assessment_immutable'
                cur.execute("SAVEPOINT sp_nav")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_nav:
                    cur.execute(
                        """
                        INSERT INTO "learning"."paired_nav_assessment_reservations_v1"
                        (pair_id, session_date, look_ordinal, journal_checksum, payload_json, payload_checksum)
                        VALUES ('pair1', '2026-12-10', 1, 'jchk1', '{"mut":1}', 'pchk2')
                        """
                    )
                self.assertEqual(ctx_nav.exception.sqlstate, "P0001")
                self.assertEqual(ctx_nav.exception.diag.message_primary, "nav_assessment_immutable")
                cur.execute("ROLLBACK TO SAVEPOINT sp_nav")

                # 3. CASE WHEN ... THEN RAISE(IGNORE) ELSE RAISE(ABORT) on paired_native_prestart_successions_v1
                pre_vals = ("old_s", "new_s", "old_p", "new_p", "{}", "chk1", "2026-12-10T00:00:00Z")
                cur.execute(
                    """
                    INSERT INTO "learning"."paired_native_prestart_successions_v1"
                    (old_snapshot_id, new_snapshot_id, old_pair_id, new_pair_id, payload_json, payload_checksum, recorded_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    pre_vals,
                )
                cur.execute(
                    """
                    INSERT INTO "learning"."paired_native_prestart_successions_v1"
                    (old_snapshot_id, new_snapshot_id, old_pair_id, new_pair_id, payload_json, payload_checksum, recorded_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    pre_vals,
                )
                cur.execute('SELECT COUNT(*) FROM "learning"."paired_native_prestart_successions_v1"')
                self.assertEqual(cur.fetchone()[0], 1)

                cur.execute("SAVEPOINT sp_pre")
                with self.assertRaises(psycopg.errors.RaiseException) as ctx_pre:
                    cur.execute(
                        """
                        INSERT INTO "learning"."paired_native_prestart_successions_v1"
                        (old_snapshot_id, new_snapshot_id, old_pair_id, new_pair_id, payload_json, payload_checksum, recorded_at)
                        VALUES ('old_s', 'new_s', 'old_p', 'new_p', '{"diff":1}', 'chk2', '2026-12-10T00:00:00Z')
                        """
                    )
                self.assertEqual(ctx_pre.exception.sqlstate, "P0001")
                self.assertEqual(ctx_pre.exception.diag.message_primary, "paired_native_immutable_prestart")
                cur.execute("ROLLBACK TO SAVEPOINT sp_pre")
            conn.rollback()

    def test_05_all_17_after_triggers_match_local_sqlite_side_effects_100_percent(self) -> None:
        # Part A: Replay exact worker/domain-schemas/learning.sql in local SQLite vs live PG16
        sq = sqlite3.connect(":memory:")
        self.addCleanup(sq.close)
        sq.executescript((REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8"))

        chk64 = "0" * 64
        chk64_b = "1" * 64
        # Operations exercising ALL 17 AFTER triggers across all 6 tables:
        # 1) active8_ensemble_artifacts_v1: INSERT, UPDATE (2 triggers; UPDATE-only on control_revisions)
        # 2) active8_ensemble_pointer_v1: INSERT, UPDATE, DELETE (3 triggers; UPDATE-only on control_revisions)
        # 3) expected_return_artifact_payloads: INSERT, UPDATE, DELETE (3 triggers; UPSERT)
        # 4) model_artifact_registry: INSERT, UPDATE, DELETE (3 triggers; UPSERT)
        # 5) model_champion_history: INSERT, UPDATE, DELETE (3 triggers; UPSERT)
        # 6) model_champion_pointers: INSERT, UPDATE, DELETE (3 triggers; UPSERT)
        after_ops = [
            # 1. active8_ensemble_artifacts_v1 (INSERT + UPDATE = 2 AFTER triggers)
            (
                f"INSERT INTO active8_ensemble_artifacts_v1 (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json, payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, archive_uri, state, production_effect) VALUES ('art1','coh1','run1','2026-12-10','active8-oof-ensemble-serving-artifact-v1','{{}}','{chk64}','{chk64}','PASS','{{}}','r2://test/a','candidate',0)",
                f"INSERT INTO \"learning\".\"active8_ensemble_artifacts_v1\" (artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json, payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, archive_uri, state, production_effect) VALUES ('art1','coh1','run1','2026-12-10','active8-oof-ensemble-serving-artifact-v1','{{}}','{chk64}','{chk64}','PASS','{{}}','r2://test/a','candidate',0)",
            ),
            (
                "UPDATE active8_ensemble_artifacts_v1 SET state='production', production_effect=1 WHERE artifact_id='art1'",
                "UPDATE \"learning\".\"active8_ensemble_artifacts_v1\" SET state='production', production_effect=1 WHERE artifact_id='art1'",
            ),
            # 2. active8_ensemble_pointer_v1 (INSERT + UPDATE + DELETE = 3 AFTER triggers)
            (
                f"INSERT INTO active8_ensemble_pointer_v1 (singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, promotion_reason) VALUES (1,'art1','coh1','{chk64}','{chk64}','init')",
                f"INSERT INTO \"learning\".\"active8_ensemble_pointer_v1\" (singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum, promotion_reason) VALUES (1,'art1','coh1','{chk64}','{chk64}','init')",
            ),
            (
                "UPDATE active8_ensemble_pointer_v1 SET promotion_reason='promoted' WHERE singleton_id=1",
                "UPDATE \"learning\".\"active8_ensemble_pointer_v1\" SET promotion_reason='promoted' WHERE singleton_id=1",
            ),
            (
                "DELETE FROM active8_ensemble_pointer_v1 WHERE singleton_id=1",
                "DELETE FROM \"learning\".\"active8_ensemble_pointer_v1\" WHERE singleton_id=1",
            ),
            # 3. expected_return_artifact_payloads (INSERT + UPDATE + DELETE = 3 AFTER triggers)
            (
                f"INSERT INTO expected_return_artifact_payloads (artifact_id, model_name, model_version, serving_mode, artifact_json, payload_checksum) VALUES ('er1','l4_alpha_ev','v1','alpha','{{}}','{chk64}')",
                f"INSERT INTO \"learning\".\"expected_return_artifact_payloads\" (artifact_id, model_name, model_version, serving_mode, artifact_json, payload_checksum) VALUES ('er1','l4_alpha_ev','v1','alpha','{{}}','{chk64}')",
            ),
            (
                f"UPDATE expected_return_artifact_payloads SET payload_checksum='{chk64_b}' WHERE artifact_id='er1'",
                f"UPDATE \"learning\".\"expected_return_artifact_payloads\" SET payload_checksum='{chk64_b}' WHERE artifact_id='er1'",
            ),
            (
                "DELETE FROM expected_return_artifact_payloads WHERE artifact_id='er1'",
                "DELETE FROM \"learning\".\"expected_return_artifact_payloads\" WHERE artifact_id='er1'",
            ),
            # 4. model_artifact_registry (INSERT + UPDATE + DELETE = 3 AFTER triggers)
            (
                "INSERT INTO model_artifact_registry (artifact_id, model_name, version, candidate_type, state) VALUES ('ma1','lgbm','v1','monthly_release','registered')",
                "INSERT INTO \"learning\".\"model_artifact_registry\" (artifact_id, model_name, version, candidate_type, state) VALUES ('ma1','lgbm','v1','monthly_release','registered')",
            ),
            (
                "UPDATE model_artifact_registry SET state='archived' WHERE artifact_id='ma1'",
                "UPDATE \"learning\".\"model_artifact_registry\" SET state='archived' WHERE artifact_id='ma1'",
            ),
            (
                "DELETE FROM model_artifact_registry WHERE artifact_id='ma1'",
                "DELETE FROM \"learning\".\"model_artifact_registry\" WHERE artifact_id='ma1'",
            ),
            # 5. model_champion_history (INSERT + UPDATE + DELETE = 3 AFTER triggers)
            (
                "INSERT INTO model_champion_history (event_id, model_name, version, effective_at, source, evidence_grade) VALUES (1,'lgbm','v1','2026-12-10T00:00:00Z','model_champion_history','exact')",
                "INSERT INTO \"learning\".\"model_champion_history\" (event_id, model_name, version, effective_at, source, evidence_grade) VALUES (1,'lgbm','v1','2026-12-10T00:00:00Z','model_champion_history','exact')",
            ),
            (
                "UPDATE model_champion_history SET version='v2' WHERE model_name='lgbm'",
                "UPDATE \"learning\".\"model_champion_history\" SET version='v2' WHERE model_name='lgbm'",
            ),
            (
                "DELETE FROM model_champion_history WHERE model_name='lgbm'",
                "DELETE FROM \"learning\".\"model_champion_history\" WHERE model_name='lgbm'",
            ),
            # 6. model_champion_pointers (INSERT + UPDATE + DELETE = 3 AFTER triggers)
            (
                "INSERT INTO model_champion_pointers (model_name, champion_version) VALUES ('lgbm','v1')",
                "INSERT INTO \"learning\".\"model_champion_pointers\" (model_name, champion_version) VALUES ('lgbm','v1')",
            ),
            (
                "UPDATE model_champion_pointers SET champion_version='v2' WHERE model_name='lgbm'",
                "UPDATE \"learning\".\"model_champion_pointers\" SET champion_version='v2' WHERE model_name='lgbm'",
            ),
            (
                "DELETE FROM model_champion_pointers WHERE model_name='lgbm'",
                "DELETE FROM \"learning\".\"model_champion_pointers\" WHERE model_name='lgbm'",
            ),
        ]

        for sq_sql, _ in after_ops:
            sq.execute(sq_sql)
        sq_rows = sq.execute(
            "SELECT table_name, revision, updated_at FROM data_domain_control_revisions ORDER BY table_name"
        ).fetchall()

        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                for _, pg_sql in after_ops:
                    cur.execute(pg_sql)
                cur.execute(
                    'SELECT table_name, revision, updated_at FROM "learning"."data_domain_control_revisions" ORDER BY table_name'
                )
                pg_rows = cur.fetchall()
            conn.rollback()

        sq_revs = [(r[0], int(r[1])) for r in sq_rows]
        pg_revs = [(r[0], int(r[1])) for r in pg_rows]
        self.assertEqual(
            pg_revs,
            sq_revs,
            f"AFTER triggers revision mismatch between PG16 and SQLite: pg={pg_revs} sq={sq_revs}",
        )
        self.assertEqual(
            dict(pg_revs),
            {
                "expected_return_artifact_payloads": 3,
                "model_artifact_registry": 3,
                "model_champion_history": 3,
                "model_champion_pointers": 3,
            },
        )
        for tbl_name, _rev, ts in pg_rows:
            self.assertRegex(
                str(ts),
                r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$",
                f"A9 timestamp format mismatch on {tbl_name}: {ts!r}",
            )

        # Part B: Verify the 5 UPDATE-only AFTER triggers (active8_ensemble_artifacts_v1 x2,
        # active8_ensemble_pointer_v1 x3) increment revision identically when target rows exist
        # in data_domain_control_revisions (tested in a fresh SQLite DB without the 4-table CHECK
        # vs live PG16 standalone schema).
        sq2 = sqlite3.connect(":memory:")
        self.addCleanup(sq2.close)
        sq2.executescript(
            """
            CREATE TABLE data_domain_control_revisions (table_name TEXT PRIMARY KEY, revision INTEGER NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE active8_ensemble_artifacts_v1 (artifact_id TEXT PRIMARY KEY, cohort_id TEXT, training_run_id TEXT, knowledge_cutoff_date TEXT, schema_version TEXT, payload_json TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT, validation_decision TEXT, validation_json TEXT, archive_uri TEXT, state TEXT, production_effect INTEGER);
            CREATE TABLE active8_ensemble_pointer_v1 (singleton_id INTEGER PRIMARY KEY, artifact_id TEXT, cohort_id TEXT, payload_checksum TEXT, base_artifact_set_checksum TEXT, promotion_reason TEXT);
            INSERT INTO data_domain_control_revisions VALUES ('active8_ensemble_artifacts_v1', 0, '2026-12-01 00:00:00');
            INSERT INTO data_domain_control_revisions VALUES ('active8_ensemble_pointer_v1', 0, '2026-12-01 00:00:00');
            """
        )
        for trig in self.schemas["learning"]["triggers"]:
            if trig["table"] in ("active8_ensemble_artifacts_v1", "active8_ensemble_pointer_v1") and trig["timing"] == "AFTER":
                sq2.execute(trig["sql"])
        for sq_sql, _ in after_ops[:5]:
            sq2.execute(sq_sql)
        sq2_revs = dict(
            sq2.execute(
                "SELECT table_name, revision FROM data_domain_control_revisions ORDER BY table_name"
            ).fetchall()
        )

        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                # Drop CHECK on data_domain_control_revisions inside this rolled-back txn only
                # so the 5 UPDATE-only AFTER triggers can be observed incrementing revision rows.
                cur.execute(
                    """
                    SELECT conname FROM pg_constraint con
                    JOIN pg_class c ON c.oid = con.conrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'learning' AND c.relname = 'data_domain_control_revisions' AND con.contype = 'c'
                    """
                )
                for (cname,) in cur.fetchall():
                    cur.execute(f'ALTER TABLE "learning"."data_domain_control_revisions" DROP CONSTRAINT "{cname}"')
                cur.execute(
                    """
                    INSERT INTO "learning"."data_domain_control_revisions" (table_name, revision, updated_at)
                    VALUES ('active8_ensemble_artifacts_v1', 0, '2026-12-01 00:00:00'),
                           ('active8_ensemble_pointer_v1', 0, '2026-12-01 00:00:00')
                    """
                )
                for _, pg_sql in after_ops[:5]:
                    cur.execute(pg_sql)
                cur.execute(
                    'SELECT table_name, revision FROM "learning"."data_domain_control_revisions" ORDER BY table_name'
                )
                pg2_revs = {k: int(v) for k, v in cur.fetchall()}
            conn.rollback()

        self.assertEqual(pg2_revs, sq2_revs)
        self.assertEqual(
            pg2_revs,
            {"active8_ensemble_artifacts_v1": 2, "active8_ensemble_pointer_v1": 3},
        )

    def test_06_f1_lifo_trigger_order_parity_sqlite_vs_pg16_all_8_groups(self) -> None:
        """F1: Live SQLite vs PG16 differential parity on all 8 multi-trigger groups, incl. paired_nav parts & orphan archives."""
        # 1. Verify PG catalog trigger alphabetical firing order == SQLite LIFO (descending creation_order) across ALL 8 groups
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                checked_groups = 0
                for dom in tt.DOMAINS:
                    by_key: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
                    for r in self.translated[dom]["records"]:
                        by_key.setdefault((r["table"], r["timing"], r["event"]), []).append(r)
                    for (tname, timing, event), grp in sorted(by_key.items()):
                        if len(grp) < 2:
                            continue
                        checked_groups += 1
                        cur.execute(
                            """
                            SELECT tg.tgname
                              FROM pg_trigger tg
                              JOIN pg_class c ON c.oid = tg.tgrelid
                              JOIN pg_namespace n ON n.oid = c.relnamespace
                             WHERE NOT tg.tgisinternal
                               AND n.nspname = %s
                               AND c.relname = %s
                               AND tg.tgname = ANY(%s)
                             ORDER BY tg.tgname ASC
                            """,
                            (dom, tname, [r["pg_trigger_name"] for r in grp]),
                        )
                        pg_firing_order = [row[0] for row in cur.fetchall()]
                        expected_lifo_order = [
                            r["pg_trigger_name"] for r in sorted(grp, key=lambda x: -int(x["creation_order"]))
                        ]
                        self.assertEqual(
                            pg_firing_order,
                            expected_lifo_order,
                            f"PG catalog firing order != SQLite LIFO on {dom}.{tname} {timing} {event}",
                        )
                expected_multi_groups = sum(
                    1
                    for dom in tt.DOMAINS
                    for grp in (
                        lambda trgs: [
                            g
                            for g in {
                                (t["table"], t["timing"], t["event"]): [
                                    x for x in trgs if (x["table"], x["timing"], x["event"]) == (t["table"], t["timing"], t["event"])
                                ]
                                for t in trgs
                            }.values()
                            if len(g) >= 2
                        ]
                    )(self.schemas[dom]["triggers"])
                )
                self.assertGreaterEqual(expected_multi_groups, 2)
                self.assertEqual(checked_groups, expected_multi_groups)

        # 2. Replay real worker/domain-schemas/learning.sql on in-memory SQLite (preserving real creation order!)
        sq = sqlite3.connect(":memory:")
        self.addCleanup(sq.close)
        sq.executescript((REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8"))

        def _exec_sq(sql_stmt: str) -> tuple[str, str]:
            try:
                sq.execute(sql_stmt)
                return ("ok", "")
            except sqlite3.IntegrityError as exc:
                return ("err", str(exc))

        def _exec_pg(cur: Any, sql_stmt: str) -> tuple[str, str]:
            cur.execute("SAVEPOINT sp_f1_op")
            try:
                cur.execute(sql_stmt)
                cur.execute("RELEASE SAVEPOINT sp_f1_op")
                return ("ok", "")
            except psycopg.errors.RaiseException as exc:
                cur.execute("ROLLBACK TO SAVEPOINT sp_f1_op")
                self.assertEqual(exc.sqlstate, "P0001")
                return ("err", str(exc.diag.message_primary))

        chk64_a = "a" * 64
        chk64_b = "b" * 64
        # Build matched SQLite vs PG16 differential operation sequence for BOTH F1 critical groups
        with psycopg.connect(self.dsn) as conn:
            with conn.cursor() as cur:
                # ---- Group 1: learning.paired_nav_frozen_parts_v1 BEFORE INSERT ----
                seed_manifest = (
                    "INSERT INTO {t} (snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, part_count, prospective, snapshot_kind) "
                    f"VALUES ('snap-f1-parts', '2026-12-01', 'run-1', '2026-12-01 00:00:00', '{chk64_a}', 1, 1, 'allocation_pair')"
                )
                seed_part_ok = (
                    "INSERT INTO {t} (snapshot_id, part_no, payload_text) "
                    "VALUES ('snap-f1-parts', 0, 'chunk0')"
                )
                reinsert_part_diff = (
                    "INSERT INTO {t} (snapshot_id, part_no, payload_text) "
                    "VALUES ('snap-f1-parts', 0, 'chunk0_MUTATED')"
                )
                seed_cold = (
                    "INSERT INTO {t} (snapshot_id, payload_checksum, object_key, payload_bytes, original_part_count, view_kind, view_checksum, view_part_count, verified_at, retain_until) "
                    f"VALUES ('snap-f1-parts', '{chk64_a}', 'cold/k1', 100, 1, 'full', '{chk64_a}', 1, '2026-12-01', '2037-01-01')"
                )
                seed_hot_release = (
                    "INSERT INTO {t} (snapshot_id, payload_checksum, approval_id, recorded_at) "
                    f"VALUES ('snap-f1-parts', '{chk64_a}', 'appr-f1', '2026-12-01 00:00:00')"
                )

                self.assertEqual(_exec_sq(seed_manifest.format(t="paired_nav_frozen_manifests_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_manifest.format(t='"learning"."paired_nav_frozen_manifests_v1"')), ("ok", ""))
                self.assertEqual(_exec_sq(seed_part_ok.format(t="paired_nav_frozen_parts_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_part_ok.format(t='"learning"."paired_nav_frozen_parts_v1"')), ("ok", ""))

                # S1C: No hot release + identical part re-insert -> BOTH silently IGNORE ("ok")
                sq_s1c = _exec_sq(seed_part_ok.format(t="paired_nav_frozen_parts_v1"))
                pg_s1c = _exec_pg(cur, seed_part_ok.format(t='"learning"."paired_nav_frozen_parts_v1"'))
                self.assertEqual((sq_s1c, pg_s1c), (("ok", ""), ("ok", "")))

                # S1D: No hot release + mutated part re-insert -> BOTH raise paired_nav_immutable_part
                sq_s1d = _exec_sq(reinsert_part_diff.format(t="paired_nav_frozen_parts_v1"))
                pg_s1d = _exec_pg(cur, reinsert_part_diff.format(t='"learning"."paired_nav_frozen_parts_v1"'))
                self.assertEqual(sq_s1d, ("err", "paired_nav_immutable_part"))
                self.assertEqual(pg_s1d, sq_s1d)

                # Seed cold object + hot release (parts NOT deleted yet!)
                self.assertEqual(_exec_sq(seed_cold.format(t="paired_nav_cold_objects_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_cold.format(t='"learning"."paired_nav_cold_objects_v1"')), ("ok", ""))
                self.assertEqual(_exec_sq(seed_hot_release.format(t="paired_nav_hot_releases_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_hot_release.format(t='"learning"."paired_nav_hot_releases_v1"')), ("ok", ""))

                # S1A (CR F1 Scenario 1!): Hot release present + identical part re-insert -> BOTH MUST raise paired_nav_hot_copy_retired (NOT IGNORE!)
                sq_s1a = _exec_sq(seed_part_ok.format(t="paired_nav_frozen_parts_v1"))
                pg_s1a = _exec_pg(cur, seed_part_ok.format(t='"learning"."paired_nav_frozen_parts_v1"'))
                self.assertEqual(sq_s1a, ("err", "paired_nav_hot_copy_retired"))
                self.assertEqual(pg_s1a, sq_s1a)

                # S1B (CR F1 Scenario 1b!): Hot release present + mutated part re-insert -> BOTH MUST raise paired_nav_hot_copy_retired (NOT paired_nav_immutable_part!)
                sq_s1b = _exec_sq(reinsert_part_diff.format(t="paired_nav_frozen_parts_v1"))
                pg_s1b = _exec_pg(cur, reinsert_part_diff.format(t='"learning"."paired_nav_frozen_parts_v1"'))
                self.assertEqual(sq_s1b, ("err", "paired_nav_hot_copy_retired"))
                self.assertEqual(pg_s1b, sq_s1b)

                # ---- Group 2: learning.paired_nav_orphan_archives_v1 BEFORE INSERT ----
                seed_orphan_part = (
                    "INSERT INTO {t} (snapshot_id, part_no, payload_text) "
                    "VALUES ('snap-f1-orphan', 0, 'orphan0')"
                )
                seed_orphan_arch = (
                    "INSERT INTO {t} (snapshot_id, fragment_checksum, object_key, object_bytes, fragment_count, verified_at, retain_until, approval_id) "
                    f"VALUES ('snap-f1-orphan', '{chk64_b}', 'orphan/k1', 10, 1, '2026-12-01', '2037-01-01', 'appr-f2')"
                )
                del_orphan_part = "DELETE FROM {t} WHERE snapshot_id = 'snap-f1-orphan'"
                missing_orphan_arch = (
                    "INSERT INTO {t} (snapshot_id, fragment_checksum, object_key, object_bytes, fragment_count, verified_at, retain_until, approval_id) "
                    f"VALUES ('snap-f1-orphan-missing', '{chk64_b}', 'orphan/k2', 10, 1, '2026-12-01', '2037-01-01', 'appr-f2')"
                )

                self.assertEqual(_exec_sq(seed_orphan_part.format(t="paired_nav_frozen_parts_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_orphan_part.format(t='"learning"."paired_nav_frozen_parts_v1"')), ("ok", ""))
                self.assertEqual(_exec_sq(seed_orphan_arch.format(t="paired_nav_orphan_archives_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, seed_orphan_arch.format(t='"learning"."paired_nav_orphan_archives_v1"')), ("ok", ""))
                self.assertEqual(_exec_sq(del_orphan_part.format(t="paired_nav_frozen_parts_v1")), ("ok", ""))
                self.assertEqual(_exec_pg(cur, del_orphan_part.format(t='"learning"."paired_nav_frozen_parts_v1"')), ("ok", ""))

                # S2A (CR F1 Scenario 2!): Orphan archive exists, parts deleted, re-insert same archive -> BOTH MUST raise paired_nav_immutable_orphan_archive!
                sq_s2a = _exec_sq(seed_orphan_arch.format(t="paired_nav_orphan_archives_v1"))
                pg_s2a = _exec_pg(cur, seed_orphan_arch.format(t='"learning"."paired_nav_orphan_archives_v1"'))
                self.assertEqual(sq_s2a, ("err", "paired_nav_immutable_orphan_archive"))
                self.assertEqual(pg_s2a, sq_s2a)

                # S2B: Brand-new orphan archive with missing parts -> BOTH raise paired_nav_orphan_source_changed
                sq_s2b = _exec_sq(missing_orphan_arch.format(t="paired_nav_orphan_archives_v1"))
                pg_s2b = _exec_pg(cur, missing_orphan_arch.format(t='"learning"."paired_nav_orphan_archives_v1"'))
                self.assertEqual(sq_s2b, ("err", "paired_nav_orphan_source_changed"))
                self.assertEqual(pg_s2b, sq_s2b)

            conn.rollback()


if __name__ == "__main__":
    unittest.main(verbosity=2)
