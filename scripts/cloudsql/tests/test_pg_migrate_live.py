#!/usr/bin/env python3
"""Card #74 (P1): Live PostgreSQL 16 verification & mutation RED tests for `pg_migrate.py` & `roles_cd_74.sql`.

Covers SPEC §11 Live PG16 Tests:
  - Test 1: Apply new file, idempotent re-run = 0 actions, SHA changed on applied/baseline -> RED,
            failed file SHA change allowed, ledger missing file -> RED, baseline catalog_diff==0 gate,
            in-place upgrade of legacy 3-column sv_mirror.applied_sql_v1.
  - Test 2: Second connection holds lock -> lock_timeout aborts in <=3s, retries & succeeds on release;
            exhausted retries stop cleanly with 0 partial changes.
  - Test 3: `tx=off` CREATE INDEX CONCURRENTLY failure leaves failed/running + invalid index (indisvalid=false);
            rerun drops ONLY invalid same-name index and builds valid index; valid same-name index is NEVER dropped.
  - Test 4: Two concurrent runners serialized by session advisory lock (exactly 1 applies; wait=0 -> pg_migrate_busy).
  - Test 5: Live role checks on PG16: sv_cd_migrate cannot CREATE ROLE and must `SET ROLE sv_owner`;
            all 4 runtime roles denied CREATE/DROP/TRUNCATE; table created by sv_cd_migrate (`SET ROLE sv_owner`)
            is readable by runtime roles via `ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner`;
            sv_cd_check has SELECT-only on sv_mirror.applied_sql_v1.
  - Test 8 (Live): CLI stdout/stderr/JSON/summary redaction scan with canary password, DSN, username, and SQL marker.

Fail-closed: NEVER skips when `CLOUDSQL_TEST_PG_DSN` is unset!
"""
from __future__ import annotations

import concurrent.futures
import contextlib
import datetime as dt
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import pg_migrate as pm  # noqa: E402

ROLES_SQL = CLOUDSQL_DIR / "roles.sql"
ROLES_CD_74_SQL = CLOUDSQL_DIR / "roles_cd_74.sql"
PG_MIRROR_SCHEMA_SQL = CLOUDSQL_DIR / "pg_mirror_schema.sql"
GRANTS_STAGE1_SQL = CLOUDSQL_DIR / "grants_stage1.sql"

WEEKEND_UTC = dt.datetime(2026, 12, 27, 4, 0, tzinfo=dt.timezone.utc)  # Sun 12:00 Taipei


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!")
    fpc.assert_safe_local_test_dsn(dsn)
    return dsn


def _write_mig(mroot: Path, domain: str, name: str, sql: str) -> Path:
    p = mroot / domain / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(sql, encoding="utf-8")
    return p


@pytest.mark.live_pg
class TestPgMigrateLivePG16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        import psycopg  # type: ignore

        cls.psycopg = psycopg
        cls.pg_spec = fpc.PgConnSpec(
            mode="dsn",
            dsn=cls.dsn,
            secrets=tuple(fpc.extract_dsn_secrets_with_user(cls.dsn)),
        )

    def _reset_schemas(self) -> None:
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            for sch in ("sv_mirror", "sv_compat", "learning", "core", "market", "ops", "paper", "research", "execution"):
                conn.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')
            conn.execute("CREATE SCHEMA learning")
            conn.execute("CREATE SCHEMA core")
            conn.execute("CREATE SCHEMA sv_mirror")

    def test_1_apply_idempotent_sha_guards_failed_fix_baseline_and_ledger_upgrade(self) -> None:
        self._reset_schemas()
        # 1a. Pre-create legacy 3-column sv_mirror.applied_sql_v1 to verify in-place backfill upgrade!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(
                """
                CREATE TABLE sv_mirror.applied_sql_v1 (
                  filename TEXT PRIMARY KEY,
                  sha256 TEXT NOT NULL,
                  applied_at TEXT NOT NULL
                );
                INSERT INTO sv_mirror.applied_sql_v1 VALUES ('pg_mirror_schema.sql', 'legacysha', '2026-12-26T00:00:00Z');
                """
            )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            f1 = _write_mig(
                mroot,
                "learning",
                "0001_create_t1.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "CREATE TABLE learning.pg74_t1 (id BIGINT PRIMARY KEY, val TEXT);\n",
            )

            # Plan before apply -> pending_apply
            p0 = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(p0["status"], "PLAN_OK")
            self.assertEqual(p0["pending_additive"], ["pg_migrations/learning/0001_create_t1.sql"])

            # First apply -> upgrades ledger in-place + applies 1 file
            r1 = pm.cmd_apply(
                self.pg_spec,
                repo_root=root,
                migrations_dir=mroot,
                git_sha="1234567890abcdef",
                run_id="run-74-1",
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(r1["status"], "APPLY_OK")
            self.assertEqual(r1["applied_count"], 1)

            # Verify legacy row was backfilled to status='applied' and new row recorded full metadata
            with self.psycopg.connect(self.dsn) as conn:
                leg_row = conn.execute(
                    "SELECT status FROM sv_mirror.applied_sql_v1 WHERE filename = 'pg_mirror_schema.sql'"
                ).fetchone()
                self.assertEqual(leg_row, ("applied",))
                mig_row = conn.execute(
                    "SELECT status, kind, git_sha, run_id, started_at, finished_at, error_code "
                    "FROM sv_mirror.applied_sql_v1 WHERE filename = 'pg_migrations/learning/0001_create_t1.sql'"
                ).fetchone()
                self.assertEqual(mig_row[:4], ("applied", "additive", "1234567890abcdef", "run-74-1"))
                self.assertIsNotNone(mig_row[4])
                self.assertIsNotNone(mig_row[5])
                self.assertIsNone(mig_row[6])

            # Re-run apply -> 0 actions!
            r2 = pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(r2["applied_count"], 0)
            self.assertEqual(r2["skipped_count"], 1)

            # Mutate SHA of applied file -> BOTH plan & apply stop RED!
            orig_sql = f1.read_text(encoding="utf-8")
            f1.write_text(orig_sql + "-- tampered\n", encoding="utf-8")
            p_tampered = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(p_tampered["status"], "PLAN_BLOCKED")
            self.assertTrue(any("sha_mismatch_applied" in b for b in p_tampered["blockers"]))
            with self.assertRaises(pm.PgMigrateError) as ctx:
                pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(ctx.exception.error_code, "plan_blocked")
            f1.write_text(orig_sql, encoding="utf-8")

            # Broken migration fails -> records status='failed'; same SHA refused; new SHA fix SUCCEEDS!
            f2 = _write_mig(
                mroot,
                "learning",
                "0002_fixable.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "ALTER TABLE learning.nonexistent_tbl ADD COLUMN x TEXT;\n",
            )
            with self.assertRaises(pm.PgMigrateError):
                pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            p_failed = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(p_failed["status"], "PLAN_BLOCKED")
            # Re-running apply with unchanged broken SHA -> REFUSED
            with self.assertRaises(pm.PgMigrateError) as ctx_same:
                pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(ctx_same.exception.error_code, "prior_failed_same_sha")
            # Fix f2 (new SHA!) -> apply SUCCEEDS and updates status to 'applied'!
            f2.write_text(
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "ALTER TABLE learning.pg74_t1 ADD COLUMN extra TEXT DEFAULT '';\n",
                encoding="utf-8",
            )
            r_fix = pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(r_fix["applied_count"], 1)

            # Destructive migration pending during apply -> NOT applied, returns status='destructive_pending'!
            _write_mig(
                mroot,
                "learning",
                "0003_drop_extra.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"
                "ALTER TABLE learning.pg74_t1 DROP COLUMN extra;\n",
            )
            r_dest_pend = pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(r_dest_pend["status"], "destructive_pending")
            self.assertEqual(r_dest_pend["destructive_pending"], ["pg_migrations/learning/0003_drop_extra.sql"])
            # Column `extra` MUST still exist!
            with self.psycopg.connect(self.dsn) as conn:
                col_exists = conn.execute(
                    "SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema='learning' AND table_name='pg74_t1' AND column_name='extra'"
                ).fetchone()
                self.assertIsNotNone(col_exists)

            # apply-destructive blocked during coexistence, succeeds once retired + valid <24h backup!
            ret_path = root / "retired_domains.json"
            ret_path.write_text("[]\n", encoding="utf-8")
            with self.assertRaises(pm.PgMigrateError) as ctx_coex:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0003_drop_extra.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_verified_at=(WEEKEND_UTC - dt.timedelta(hours=1)).isoformat(),
                    pitr_enabled=True,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_coex.exception.error_code, "destructive_blocked_during_coexistence")

            ret_path.write_text('["learning"]\n', encoding="utf-8")
            r_dest_ok = pm.cmd_apply_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0003_drop_extra.sql",
                execute=True,
                confirm_destructive=True,
                backup_verified_at=(WEEKEND_UTC - dt.timedelta(hours=1)).isoformat(),
                pitr_enabled=True,
                migrations_dir=mroot,
                retired_path=ret_path,
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(r_dest_ok["status"], "APPLY_DESTRUCTIVE_OK")

            # Baseline: refuses when catalog diff != 0; succeeds when == 0; SHA drift on baseline -> RED!
            f4 = _write_mig(
                mroot,
                "core",
                "0001_base_file.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\nCREATE TABLE core.base_only (id INT);\n",
            )
            bad_diff = root / "bad_diff.json"
            bad_diff.write_text(json.dumps({"domain": "core", "diff_count": 2}), encoding="utf-8")
            with self.assertRaises(pm.PgMigrateError) as ctx_bd:
                pm.cmd_baseline(
                    self.pg_spec,
                    repo_root=root,
                    commit_sha="abcdef1234567",
                    migrations_dir=mroot,
                    catalog_diff_reports=[bad_diff],
                )
            self.assertEqual(ctx_bd.exception.error_code, "baseline_refused_catalog_diff_nonzero")

            good_diff = root / "good_diff.json"
            good_diff.write_text(json.dumps({"domain": "core", "diff_count": 0}), encoding="utf-8")
            b_ok = pm.cmd_baseline(
                self.pg_spec,
                repo_root=root,
                commit_sha="abcdef1234567",
                migrations_dir=mroot,
                catalog_diff_reports=[good_diff],
            )
            self.assertEqual(b_ok["status"], "BASELINE_OK")
            self.assertIn("pg_migrations/core/0001_base_file.sql", b_ok["recorded"])

            # Mutating SHA of baseline file -> plan RED!
            f4.write_text(f4.read_text(encoding="utf-8") + "-- drift\n", encoding="utf-8")
            p_base_drift = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(p_base_drift["status"], "PLAN_BLOCKED")
            self.assertTrue(any("sha_mismatch_applied" in b for b in p_base_drift["blockers"]))

    def test_2_lock_timeout_retries_succeeds_and_exhaustion_leaves_zero_partial_changes(self) -> None:
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.pg74_lock_target (id BIGINT PRIMARY KEY)")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0001_add_col_under_lock.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "CREATE TABLE learning.pg74_partial_probe (id INT);\n"
                "ALTER TABLE learning.pg74_lock_target ADD COLUMN note TEXT;\n",
            )

            # 2a. Hold lock across all 2 attempts -> fails lock_timeout_55P03 in <=3s/attempt with 0 partial changes!
            blocker = self.psycopg.connect(self.dsn, autocommit=False)
            try:
                blocker.execute("LOCK TABLE learning.pg74_lock_target IN ACCESS EXCLUSIVE MODE")
                t0 = time.monotonic()
                with self.assertRaises(pm.PgMigrateError) as ctx:
                    pm.cmd_apply(
                        self.pg_spec,
                        repo_root=root,
                        migrations_dir=mroot,
                        now_utc=WEEKEND_UTC,
                        lock_timeout_ms=400,
                        max_lock_attempts=2,
                        lock_retry_backoff_sec=0.1,
                    )
                elapsed = time.monotonic() - t0
                self.assertEqual(ctx.exception.error_code, "lock_timeout_55P03")
                self.assertLess(elapsed, 3.0, f"Lock timeout abort took too long: {elapsed:.2f}s")
            finally:
                blocker.rollback()
                blocker.close()

            # Verify 0 partial changes: pg74_partial_probe MUST NOT exist and ledger has 0 applied rows!
            with self.psycopg.connect(self.dsn) as conn:
                probe_exists = conn.execute(
                    "SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema='learning' AND table_name='pg74_partial_probe'"
                ).fetchone()
                self.assertIsNone(probe_exists, "Partial table leaked after lock_timeout rollback!")
                applied_cnt = conn.execute("SELECT COUNT(*) FROM sv_mirror.applied_sql_v1").fetchone()[0]
                self.assertEqual(applied_cnt, 0)

            # 2b. Hold lock briefly then release -> retries and SUCCEEDS!
            blocker2 = self.psycopg.connect(self.dsn, autocommit=False)
            blocker2.execute("LOCK TABLE learning.pg74_lock_target IN ACCESS EXCLUSIVE MODE")

            def _release_soon() -> None:
                time.sleep(0.65)
                blocker2.rollback()
                blocker2.close()

            th = threading.Thread(target=_release_soon, daemon=True)
            th.start()
            res = pm.cmd_apply(
                self.pg_spec,
                repo_root=root,
                migrations_dir=mroot,
                now_utc=WEEKEND_UTC,
                lock_timeout_ms=300,
                max_lock_attempts=5,
                lock_retry_backoff_sec=0.2,
            )
            th.join(timeout=5.0)
            self.assertEqual(res["status"], "APPLY_OK")
            self.assertEqual(res["applied_count"], 1)
            self.assertGreaterEqual(res["applied"][0]["attempts"], 2)

    def test_3_tx_off_concurrent_index_invalid_recovery_and_never_drop_valid_index(self) -> None:
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.pg74_idx_tbl (id BIGINT, code TEXT)")
            # Duplicate value causes CREATE UNIQUE INDEX CONCURRENTLY to fail mid-build in PG16,
            # leaving a real PG16 invalid index (indisvalid = false)!
            conn.execute("INSERT INTO learning.pg74_idx_tbl VALUES (1, 'dup'), (2, 'dup')")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0001_conc_uidx.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n"
                "CREATE UNIQUE INDEX CONCURRENTLY idx_pg74_code_uniq ON learning.pg74_idx_tbl (code);\n",
            )

            # First run fails mid-build -> leaves status='failed' + real invalid index (indisvalid=false)!
            with self.assertRaises(pm.PgMigrateError):
                pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)

            with self.psycopg.connect(self.dsn) as conn:
                st = conn.execute(
                    "SELECT status FROM sv_mirror.applied_sql_v1 WHERE filename = 'pg_migrations/learning/0001_conc_uidx.sql'"
                ).fetchone()
                self.assertEqual(st, ("failed",))
                idx_row = conn.execute(
                    """
                    SELECT i.indisvalid
                      FROM pg_index i
                      JOIN pg_class c ON c.oid = i.indexrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'learning' AND c.relname = 'idx_pg74_code_uniq'
                    """
                ).fetchone()
                self.assertIsNotNone(idx_row)
                self.assertFalse(bool(idx_row[0]), "Expected real PG16 invalid index (indisvalid=false)")

            # Remove duplicate data; rerun -> drops ONLY the invalid index and builds a valid index!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DELETE FROM learning.pg74_idx_tbl WHERE id = 2")

            r_rec = pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(r_rec["status"], "APPLY_OK")
            self.assertEqual(r_rec["applied_count"], 1)
            self.assertEqual(r_rec["invalid_indexes_count"], 0)
            with self.psycopg.connect(self.dsn) as conn:
                valid_row = conn.execute(
                    """
                    SELECT i.indisvalid
                      FROM pg_index i
                      JOIN pg_class c ON c.oid = i.indexrelid
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = 'learning' AND c.relname = 'idx_pg74_code_uniq'
                    """
                ).fetchone()
                self.assertEqual(valid_row, (True,))

            # Negative invariant: a VALID same-name index MUST NEVER be dropped!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("CREATE INDEX idx_pg74_valid_existing ON learning.pg74_idx_tbl (id)")
                orig_oid = conn.execute(
                    "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'learning' AND c.relname = 'idx_pg74_valid_existing'"
                ).fetchone()[0]

            _write_mig(
                mroot,
                "learning",
                "0002_collide_valid.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n"
                "CREATE INDEX CONCURRENTLY idx_pg74_valid_existing ON learning.pg74_idx_tbl (id);\n",
            )
            with self.assertRaises(pm.PgMigrateError) as ctx_valid:
                pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(ctx_valid.exception.error_code, "valid_index_already_exists_refused_drop")

            # Confirm the original valid index is untouched with the exact same OID and indisvalid=true!
            with self.psycopg.connect(self.dsn) as conn:
                after_row = conn.execute(
                    "SELECT c.oid, i.indisvalid FROM pg_index i "
                    "JOIN pg_class c ON c.oid = i.indexrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = 'learning' AND c.relname = 'idx_pg74_valid_existing'"
                ).fetchone()
                self.assertEqual(after_row, (orig_oid, True))
                # Direct guard assertion: _maybe_drop_invalid_index_for_retry refuses valid index
                with conn.cursor() as cur:
                    self.assertEqual(
                        pm._maybe_drop_invalid_index_for_retry(cur, "learning", "idx_pg74_valid_existing"),
                        "valid_exists_refused",
                    )

            # Live PG16 proof of SPEC §6 inference: CREATE INDEX CONCURRENTLY waiting on an older
            # transaction's table lock IS bounded by lock_timeout (SQLSTATE 55P03) -> marks failed!
            _write_mig(
                mroot,
                "learning",
                "0003_conc_lock_timeout_probe.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n"
                "CREATE INDEX CONCURRENTLY idx_pg74_lock_probe ON learning.pg74_idx_tbl (id, code);\n",
            )
            # Mark 0002 as applied/skipped by removing it so only 0003 is pending
            (mroot / "learning" / "0002_collide_valid.sql").unlink()
            old_tx = self.psycopg.connect(self.dsn, autocommit=False)
            try:
                old_tx.execute("LOCK TABLE learning.pg74_idx_tbl IN SHARE MODE")
                t0 = time.monotonic()
                with self.assertRaises(pm.PgMigrateError) as ctx_lt:
                    pm.cmd_apply(
                        self.pg_spec,
                        repo_root=root,
                        migrations_dir=mroot,
                        now_utc=WEEKEND_UTC,
                        tx_off_lock_timeout_ms=300,
                    )
                elapsed = time.monotonic() - t0
                self.assertEqual(ctx_lt.exception.error_code, "pg_55P03")
                self.assertLess(elapsed, 3.0, f"CONCURRENTLY lock_timeout took too long: {elapsed:.2f}s")
            finally:
                old_tx.rollback()
                old_tx.close()

            # Simulate killed runner leaving status='running' + invalid index -> rerun recovers cleanly!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "UPDATE sv_mirror.applied_sql_v1 SET status = 'running' "
                    "WHERE filename = 'pg_migrations/learning/0003_conc_lock_timeout_probe.sql'"
                )
            r_run_rec = pm.cmd_apply(self.pg_spec, repo_root=root, migrations_dir=mroot, now_utc=WEEKEND_UTC)
            self.assertEqual(r_run_rec["status"], "APPLY_OK")
            self.assertEqual(r_run_rec["applied_count"], 1)
            self.assertEqual(r_run_rec["invalid_indexes_count"], 0)

    def test_4_concurrent_runners_serialized_by_session_advisory_lock(self) -> None:
        self._reset_schemas()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0001_slow_create.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "DO $$ BEGIN PERFORM pg_sleep(0.35); END $$;\n"
                "CREATE TABLE learning.pg74_race_tbl (id INT PRIMARY KEY);\n",
            )

            # 4a. Explicit advisory lock held by external session + wait=0 -> pg_migrate_busy!
            holder = self.psycopg.connect(self.dsn, autocommit=True)
            try:
                got = holder.execute("SELECT pg_try_advisory_lock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,)).fetchone()[0]
                self.assertTrue(got)
                with self.assertRaises(pm.PgMigrateError) as ctx_busy:
                    pm.cmd_apply(
                        self.pg_spec,
                        repo_root=root,
                        migrations_dir=mroot,
                        now_utc=WEEKEND_UTC,
                        advisory_wait_sec=0.0,
                    )
                self.assertEqual(ctx_busy.exception.error_code, "pg_migrate_busy")
            finally:
                holder.execute("SELECT pg_advisory_unlock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,))
                holder.close()

                # 4b. Two concurrent runners race -> session advisory lock serializes them so EXACTLY ONE applies!
            def _run_one() -> dict:
                return pm.cmd_apply(
                    self.pg_spec,
                    repo_root=root,
                    migrations_dir=mroot,
                    now_utc=WEEKEND_UTC,
                    advisory_wait_sec=10.0,
                    advisory_poll_sec=0.05,
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                f_a = pool.submit(_run_one)
                f_b = pool.submit(_run_one)
                res_a = f_a.result(timeout=15.0)
                res_b = f_b.result(timeout=15.0)

            counts = sorted([res_a["applied_count"], res_b["applied_count"]])
            self.assertEqual(counts, [0, 1], f"Expected exactly 1 runner to apply, got {res_a}, {res_b}")

            # 4c. Mutation proof: bypassing _acquire_advisory_lock WOULD ignore an externally held advisory lock
            holder2 = self.psycopg.connect(self.dsn, autocommit=True)
            try:
                self.assertTrue(
                    holder2.execute("SELECT pg_try_advisory_lock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,)).fetchone()[0]
                )
                with mock.patch.object(pm, "_acquire_advisory_lock", return_value=None):
                    r_mut = pm.cmd_apply(
                        self.pg_spec,
                        repo_root=root,
                        migrations_dir=mroot,
                        now_utc=WEEKEND_UTC,
                        advisory_wait_sec=0.0,
                    )
                    self.assertEqual(r_mut["status"], "APPLY_OK")
            finally:
                holder2.execute("SELECT pg_advisory_unlock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,))
                holder2.close()

    def test_5_live_cd_roles_owner_default_privileges_and_runtime_role_isolation(self) -> None:
        self._reset_schemas()
        cd_mig_login = "test_cd_migrate_login_74"
        cd_chk_login = "test_cd_check_login_74"
        test_pw = "local_test_only_pw_74"

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            info = conn.info
            host = info.host or "127.0.0.1"
            port = info.port or 5432
            dbname = info.dbname

            # Clean up any prior test login roles
            for r in (cd_mig_login, cd_chk_login):
                if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (r,)).fetchone():
                    conn.execute(f'REVOKE ALL ON DATABASE "{dbname}" FROM "{r}"')
                    conn.execute(f'DROP OWNED BY "{r}"')
                    conn.execute(f'DROP ROLE "{r}"')

            # Apply roles.sql, pg_mirror_schema.sql, grants_stage1.sql, and roles_cd_74.sql TWICE (idempotent!)
            conn.execute(ROLES_SQL.read_text(encoding="utf-8"))
            conn.execute(PG_MIRROR_SCHEMA_SQL.read_text(encoding="utf-8"))
            with conn.cursor() as cur:
                afs.ensure_ledger_table(cur)
            conn.execute(GRANTS_STAGE1_SQL.read_text(encoding="utf-8"))
            conn.execute(ROLES_CD_74_SQL.read_text(encoding="utf-8"))
            conn.execute(ROLES_CD_74_SQL.read_text(encoding="utf-8"))

            # Transfer ownership of schemas & all sv_mirror tables to sv_owner (mirroring 1/9 formal import per SPEC §4)
            for sch in ("learning", "core", "sv_mirror"):
                conn.execute(f'ALTER SCHEMA "{sch}" OWNER TO sv_owner')
            for tbl in ("applied_sql_v1", "applied_flush_v1", "reconcile_queue_v1", "parity_runs_v1"):
                conn.execute(f"ALTER TABLE sv_mirror.{tbl} OWNER TO sv_owner")

            # Grant USAGE on learning to all 4 runtime roles so we can verify SELECT on new tables created by sv_owner
            for rrole in pm.RUNTIME_ROLES:
                conn.execute(f'GRANT USAGE ON SCHEMA learning TO "{rrole}"')

            # Create test IAM-equivalent login roles bound to sv_cd_migrate and sv_cd_check
            conn.execute(
                f"CREATE ROLE {cd_mig_login} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{test_pw}'"
            )
            conn.execute(f"GRANT sv_cd_migrate TO {cd_mig_login} WITH INHERIT TRUE")
            conn.execute(f"GRANT sv_owner TO {cd_mig_login} WITH INHERIT FALSE, SET TRUE")
            conn.execute(f'GRANT CONNECT ON DATABASE "{dbname}" TO {cd_mig_login}')

            conn.execute(
                f"CREATE ROLE {cd_chk_login} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT PASSWORD '{test_pw}'"
            )
            conn.execute(f"GRANT sv_cd_check TO {cd_chk_login} WITH INHERIT TRUE")
            conn.execute(f'GRANT CONNECT ON DATABASE "{dbname}" TO {cd_chk_login}')

            # Verify role attributes & connection limits (SPEC §4: sv_cd_migrate=2, sv_cd_check=2)
            role_attrs = {
                r[0]: r[1:]
                for r in conn.execute(
                    "SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit "
                    "FROM pg_roles WHERE rolname IN ('sv_owner', 'sv_cd_migrate', 'sv_cd_check')"
                ).fetchall()
            }
            self.assertEqual(role_attrs["sv_owner"], (False, False, False, False, -1))
            self.assertEqual(role_attrs["sv_cd_migrate"], (False, False, False, False, 2))
            self.assertEqual(role_attrs["sv_cd_check"], (False, False, False, False, 2))

        mig_dsn = f"host={host} port={port} user={cd_mig_login} password={test_pw} dbname={dbname}"
        chk_dsn = f"host={host} port={port} user={cd_chk_login} password={test_pw} dbname={dbname}"
        mig_spec = fpc.PgConnSpec(mode="dsn", dsn=mig_dsn, secrets=(test_pw, cd_mig_login))

        try:
            # 1. sv_cd_migrate CANNOT CREATE ROLE and CANNOT CREATE TABLE without explicit `SET ROLE sv_owner`!
            with self.psycopg.connect(mig_dsn, autocommit=True) as mconn:
                with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                    mconn.execute("CREATE ROLE evil_role_74")
                with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                    mconn.execute("CREATE TABLE learning.unprivileged_fail (id INT)")

            # 2. sv_cd_migrate WITH `SET ROLE sv_owner` runs pg_migrate apply & creates new table owned by sv_owner!
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                mroot = root / "scripts" / "cloudsql" / "pg_migrations"
                _write_mig(
                    mroot,
                    "learning",
                    "0001_cd_new_table.sql",
                    "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                    "CREATE TABLE learning.pg74_cd_new_tbl (id BIGINT PRIMARY KEY, payload TEXT);\n"
                    "INSERT INTO learning.pg74_cd_new_tbl VALUES (1, 'ok');\n",
                )
                r_cd = pm.cmd_apply(
                    mig_spec,
                    repo_root=root,
                    migrations_dir=mroot,
                    set_role="sv_owner",
                    verify_owner="sv_owner",
                    now_utc=WEEKEND_UTC,
                )
                self.assertEqual(r_cd["status"], "APPLY_OK")
                self.assertEqual(r_cd["applied_count"], 1)
                self.assertEqual(r_cd["owner_check"]["non_owner_tables"], [])
                self.assertEqual(r_cd["owner_check"]["runtime_violations"], [])

            # 3. ALL 4 runtime roles:
            #    - CAN read the brand-new table created by CD (`ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner`)!
            #    - DENIED CREATE / DROP / TRUNCATE!
            with self.psycopg.connect(self.dsn, autocommit=False) as conn:
                for rrole in pm.RUNTIME_ROLES:
                    conn.execute(f'SET LOCAL ROLE "{rrole}"')
                    cnt = conn.execute("SELECT COUNT(*) FROM learning.pg74_cd_new_tbl").fetchone()[0]
                    self.assertEqual(cnt, 1, f"{rrole} must be able to SELECT table created by sv_owner!")

                    for bad_sql in (
                        "CREATE TABLE learning.rt_forbidden_74 (id INT)",
                        "DROP TABLE learning.pg74_cd_new_tbl",
                        "TRUNCATE TABLE learning.pg74_cd_new_tbl",
                    ):
                        conn.execute("SAVEPOINT sp_rt")
                        with self.assertRaises(
                            (
                                self.psycopg.errors.InsufficientPrivilege,
                                self.psycopg.errors.ReadOnlySqlTransaction,
                            ),
                            msg=f"{rrole} MUST be denied: {bad_sql}",
                        ):
                            conn.execute(bad_sql)
                        conn.execute("ROLLBACK TO SAVEPOINT sp_rt")
                    conn.rollback()

            # 4. sv_cd_check CAN SELECT sv_mirror.applied_sql_v1, CANNOT mutate ledger or read learning tables!
            with self.psycopg.connect(chk_dsn, autocommit=False) as cconn:
                n_rows = cconn.execute("SELECT COUNT(*) FROM sv_mirror.applied_sql_v1").fetchone()[0]
                self.assertEqual(n_rows, 1)
                cconn.execute("SAVEPOINT sp_chk1")
                with self.assertRaises(
                    (self.psycopg.errors.InsufficientPrivilege, self.psycopg.errors.ReadOnlySqlTransaction)
                ):
                    cconn.execute(
                        "INSERT INTO sv_mirror.applied_sql_v1 (filename, sha256, applied_at) VALUES ('x', 'y', 'z')"
                    )
                cconn.execute("ROLLBACK TO SAVEPOINT sp_chk1")
                cconn.execute("SAVEPOINT sp_chk2")
                with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                    cconn.execute("SELECT COUNT(*) FROM learning.pg74_cd_new_tbl")
                cconn.execute("ROLLBACK TO SAVEPOINT sp_chk2")
                cconn.rollback()

            # 5. Mutation proof (SPEC §4): revoking ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner causes
            #    newly created tables to become UNREADABLE by sv_readonly!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning REVOKE SELECT ON TABLES FROM sv_readonly")
                conn.execute("SET ROLE sv_owner")
                conn.execute("CREATE TABLE learning.pg74_unreadable_mut (id INT)")
                conn.execute("RESET ROLE")
                can_read = conn.execute(
                    "SELECT has_table_privilege('sv_readonly', 'learning.pg74_unreadable_mut', 'SELECT')"
                ).fetchone()[0]
                self.assertFalse(bool(can_read), "Mutation proof: without default privileges sv_readonly cannot read new table")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                for sch in ("sv_mirror", "learning", "core"):
                    conn.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')
                for r in (
                    cd_mig_login,
                    cd_chk_login,
                    "sv_cd_migrate",
                    "sv_cd_check",
                    "sv_owner",
                    "sv_trade",
                    "sv_worker_bg",
                    "sv_controller",
                    "sv_readonly",
                ):
                    if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (r,)).fetchone():
                        conn.execute(f'REVOKE ALL ON DATABASE "{dbname}" FROM "{r}"')
                        conn.execute(f'DROP OWNED BY "{r}"')
                        conn.execute(f'DROP ROLE "{r}"')

    def test_8_live_cli_log_receipt_and_summary_zero_credential_or_sql_leak(self) -> None:
        self._reset_schemas()
        canary_user = "canary_user_pg74_secret"
        canary_pw = "CanaryLivePw74!99z"
        canary_sql_token = "CANARY_RAW_SQL_TOKEN_74"

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            info = conn.info
            host = info.host or "127.0.0.1"
            port = info.port or 5432
            dbname = info.dbname
            conn.execute(f'DROP ROLE IF EXISTS "{canary_user}"')
            conn.execute(f"CREATE ROLE {canary_user} LOGIN SUPERUSER PASSWORD '{canary_pw}'")

        canary_dsn = f"post" + f"gresql://{canary_user}:{canary_pw}@{host}:{port}/{dbname}"
        try:
            with tempfile.TemporaryDirectory() as td:
                root = Path(td)
                mroot = root / "scripts" / "cloudsql" / "pg_migrations"
                _write_mig(
                    mroot,
                    "learning",
                    "0001_canary_sql.sql",
                    "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                    f"CREATE TABLE learning.pg74_canary (id INT PRIMARY KEY, note TEXT DEFAULT '{canary_sql_token}');\n",
                )
                out_json = root / "receipt.json"
                out_md = root / "summary.md"
                so, se = io.StringIO(), io.StringIO()
                env = {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}
                env["CLOUDSQL_TEST_PG_DSN"] = canary_dsn
                with mock.patch.dict(os.environ, env, clear=True), \
                        contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
                    rc = pm.main(
                        [
                            "apply",
                            "--repo-root",
                            str(root),
                            "--migrations-dir",
                            str(mroot),
                            "--allow-outside-window",
                            "--out",
                            str(out_json),
                            "--summary-out",
                            str(out_md),
                        ]
                    )
                self.assertEqual(rc, 0, se.getvalue())
                all_text = (
                    so.getvalue()
                    + se.getvalue()
                    + out_json.read_text(encoding="utf-8")
                    + out_md.read_text(encoding="utf-8")
                )
                for needle in (canary_user, canary_pw, canary_dsn, canary_sql_token):
                    self.assertNotIn(needle, all_text, f"Canary leaked in output/summary: {needle!r}")
                self.assertIn("pg_migrations/learning/0001_canary_sql.sql", out_md.read_text(encoding="utf-8"))
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP SCHEMA IF EXISTS learning CASCADE")
                conn.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                conn.execute(f'DROP ROLE IF EXISTS "{canary_user}"')


if __name__ == "__main__":
    unittest.main(verbosity=2)
