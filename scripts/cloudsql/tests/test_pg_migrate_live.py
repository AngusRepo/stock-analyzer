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
import subprocess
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


def _git_commit_all(root: Path) -> str:
    git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "t"], check=True)
    return subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()


def _zero_diff_reports(root: Path) -> list[Path]:
    out = []
    for dom in pm.D1_PAIRED_DOMAINS:
        p = root / f"diff_{dom}.json"
        p.write_text(json.dumps({"domain": dom, "diff_count": 0}), encoding="utf-8")
        out.append(p)
    return out


HDR_ON = "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
HDR_OFF = "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n"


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
            # Fix f2 (new SHA!) -> SA Decision #1: plan reports failed_retry (PLAN_OK) and apply SUCCEEDS!
            f2.write_text(
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "ALTER TABLE learning.pg74_t1 ADD COLUMN extra TEXT DEFAULT '';\n",
                encoding="utf-8",
            )
            p_retry = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(p_retry["status"], "PLAN_OK", p_retry["blockers"])
            self.assertEqual(p_retry["failed_retry"], ["pg_migrations/learning/0002_fixable.sql"])
            self.assertEqual(p_retry["pending_additive"], ["pg_migrations/learning/0002_fixable.sql"])
            self.assertEqual(p_retry["blockers"], [])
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
            base_sha = _git_commit_all(root)
            bad_diff = root / "bad_diff.json"
            bad_diff.write_text(json.dumps({"domain": "core", "diff_count": 2}), encoding="utf-8")
            with self.assertRaises(pm.PgMigrateError) as ctx_bd:
                pm.cmd_baseline(
                    self.pg_spec,
                    repo_root=root,
                    commit_sha=base_sha,
                    migrations_dir=mroot,
                    catalog_diff_reports=[bad_diff],
                )
            self.assertEqual(ctx_bd.exception.error_code, "baseline_refused_catalog_diff_nonzero")

            good_diffs = _zero_diff_reports(root)
            b_ok = pm.cmd_baseline(
                self.pg_spec,
                repo_root=root,
                commit_sha=base_sha,
                migrations_dir=mroot,
                catalog_diff_reports=good_diffs,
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

            # Create test IAM-equivalent login role bound to single CD role sv_cd_migrate (SA 12/28: no sv_cd_check)
            conn.execute(
                f"CREATE ROLE {cd_mig_login} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{test_pw}'"
            )
            conn.execute(f"GRANT sv_cd_migrate TO {cd_mig_login} WITH INHERIT TRUE")
            conn.execute(f"GRANT sv_owner TO {cd_mig_login} WITH INHERIT FALSE, SET TRUE")
            conn.execute(f'GRANT CONNECT ON DATABASE "{dbname}" TO {cd_mig_login}')

            # Verify role attributes & connection limits (sv_cd_migrate=2; sv_cd_check MUST NOT exist!)
            role_attrs = {
                r[0]: r[1:]
                for r in conn.execute(
                    "SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit "
                    "FROM pg_roles WHERE rolname IN ('sv_owner', 'sv_cd_migrate', 'sv_cd_check')"
                ).fetchall()
            }
            self.assertEqual(role_attrs["sv_owner"], (False, False, False, False, -1))
            self.assertEqual(role_attrs["sv_cd_migrate"], (False, False, False, False, 2))
            self.assertNotIn("sv_cd_check", role_attrs)

        mig_dsn = f"host={host} port={port} user={cd_mig_login} password={test_pw} dbname={dbname}"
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

            # 4. sv_cd_migrate read-only plan WITH `--set-role sv_owner` reads ledger cleanly inside READ ONLY tx
            #    and CANNOT mutate ledger in that mode!
            with tempfile.TemporaryDirectory() as td_plan:
                root_p = Path(td_plan)
                mroot_p = root_p / "scripts" / "cloudsql" / "pg_migrations"
                _write_mig(
                    mroot_p,
                    "learning",
                    "0001_cd_new_table.sql",
                    "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                    "CREATE TABLE learning.pg74_cd_new_tbl (id BIGINT PRIMARY KEY, payload TEXT);\n"
                    "INSERT INTO learning.pg74_cd_new_tbl VALUES (1, 'ok');\n",
                )
                r_plan = pm.cmd_plan(mig_spec, repo_root=root_p, migrations_dir=mroot_p, set_role="sv_owner")
                self.assertEqual(r_plan["status"], "PLAN_OK")
                self.assertEqual(r_plan["pending_additive"], [])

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

    # ---------------------------------------------------------------- CR r1
    @contextlib.contextmanager
    def _tmp_repo(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            yield root, root / "scripts" / "cloudsql" / "pg_migrations"

    def _apply(self, root: Path, **kw):
        kw.setdefault("now_utc", WEEKEND_UTC)
        return pm.cmd_apply(self.pg_spec, repo_root=root, **kw)

    def _seed_ledger(self, key: str, sha: str, status: str) -> None:
        with self.psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            afs.ensure_ledger_table(cur)
            afs.upsert_ledger_row(cur, filename=key, sha256=sha, applied_at="2026-12-26T09:15:00Z", status=status)

    def test_cr_r1_files_applied_before_the_header_change_stay_up_to_date(self) -> None:
        self._reset_schemas()
        # Seed legacy (pre-header) SHAs for all HEADER_ONLY_SHA_ALIASES files, and seed
        # current SHAs for any other auto-run pg_migrations files present in the repo
        # (e.g. sv_compat/0003, 0004 added on integration branches) so this test stays
        # independent of unrelated future migrations while verifying all 6 aliased files
        # are treated as already applied (no pending additive / no re-baseline).
        alias_keys = set(afs.HEADER_ONLY_SHA_ALIASES.keys())
        for key, (old, _new) in afs.HEADER_ONLY_SHA_ALIASES.items():
            self._seed_ledger(key, old, "applied")
        all_files, _disc_errs = pm.discover_migrations(REPO_ROOT / "scripts" / "cloudsql" / "pg_migrations")
        for mf in all_files:
            if mf.rel_key not in alias_keys:
                self._seed_ledger(mf.rel_key, mf.sha256, "applied")
        plan = pm.cmd_plan(self.pg_spec, repo_root=REPO_ROOT)
        self.assertEqual((plan["status"], plan["pending_additive"]), ("PLAN_OK", []), plan["blockers"])
        self.assertTrue(alias_keys.isdisjoint(set(plan["pending_additive"])))
        with tempfile.TemporaryDirectory() as td:
            head = subprocess.run(
                ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
            ).stdout.strip()
            res = pm.cmd_baseline(
                self.pg_spec, repo_root=REPO_ROOT, commit_sha=head, catalog_diff_reports=_zero_diff_reports(Path(td))
            )
        self.assertEqual(res["recorded"], [])
        self.assertTrue(alias_keys.isdisjoint(set(res["recorded"])))

    def test_cr_r1_baseline_only_marks_files_of_that_commit_with_all_domains_checked(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot):
            _write_mig(mroot, "core", "0001_in.sql", HDR_ON + "CREATE TABLE core.a (i int);\n")
            sha = _git_commit_all(root)
            _write_mig(mroot, "learning", "0002_later.sql", HDR_ON + "CREATE TABLE learning.b (i int);\n")
            reports = _zero_diff_reports(root)
            for bad_sha, reps, code in (
                ("deadbeef", reports, "baseline_commit_not_found"),
                (sha, reports[:1], "baseline_catalog_diff_incomplete"),
            ):
                with self.subTest(code=code), self.assertRaises(pm.PgMigrateError) as ctx:
                    pm.cmd_baseline(self.pg_spec, repo_root=root, commit_sha=bad_sha, catalog_diff_reports=reps)
                self.assertEqual(ctx.exception.error_code, code)
            res = pm.cmd_baseline(self.pg_spec, repo_root=root, commit_sha=sha, catalog_diff_reports=reports)
            self.assertEqual(res["recorded"], ["pg_migrations/core/0001_in.sql"])
            self.assertEqual(res["not_in_commit"], ["pg_migrations/learning/0002_later.sql"])
            self.assertEqual(self._apply(root)["applied_count"], 1)

    def test_cr_r1_pg_only_files_are_run_after_the_baseline_not_skipped(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (a int)")
            _write_mig(mroot, "learning", "0001_in_import.sql", HDR_ON + "CREATE TABLE learning.t (a int);\n")
            _write_mig(mroot, "learning", "0002_pg_only.sql", HDR_ON + "-- pg-migrate: baseline=run\nCREATE TABLE learning.u (a int);\n")
            _write_mig(mroot, "sv_compat", "0003_i.sql", HDR_OFF + 'CREATE INDEX CONCURRENTLY "idx_c" ON "learning"."t" ("a");\n')
            _write_mig(mroot, "sv_compat", "0004_v.sql", HDR_ON + 'ALTER TABLE "learning"."t" SET (autovacuum_vacuum_scale_factor = 0.02);\n')
            res = pm.cmd_baseline(
                self.pg_spec, repo_root=root, commit_sha=_git_commit_all(root), catalog_diff_reports=_zero_diff_reports(root)
            )
            left = ["pg_migrations/learning/0002_pg_only.sql", "pg_migrations/sv_compat/0003_i.sql", "pg_migrations/sv_compat/0004_v.sql"]
            self.assertEqual(res["recorded"], ["pg_migrations/learning/0001_in_import.sql"])
            self.assertEqual(sorted(res["must_run"]), left)
            self.assertIn("sv_compat/0004_v.sql", pm.render_safe_summary(res))
            p_before = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual(sorted(p_before["pending_additive"]), left)
            self.assertEqual(sorted(p_before["must_run"]), left)
            r_app = self._apply(root)
            self.assertEqual(r_app["applied_count"], 3)
            self.assertEqual(r_app["must_run"], [])
            # SA Decision #2: after baseline -> apply, verify must_run is empty on both plan and idempotent baseline!
            p_after = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual((p_after["status"], p_after["pending_additive"], p_after["must_run"]), ("PLAN_OK", [], []))
            b_after = pm.cmd_baseline(
                self.pg_spec, repo_root=root, commit_sha=res["commit"], catalog_diff_reports=_zero_diff_reports(root)
            )
            self.assertEqual((b_after["recorded"], b_after["must_run"]), ([], []))
            opts = conn.execute("SELECT reloptions FROM pg_class WHERE oid = 'learning.t'::regclass").fetchone()[0]
            self.assertEqual(opts, ["autovacuum_vacuum_scale_factor=0.02"])
            self.assertIsNotNone(conn.execute("SELECT to_regclass('learning.idx_c')").fetchone()[0])

    def test_cr_r1_running_index_file_recovery(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (a int, b int); CREATE INDEX idx_r ON learning.t (a)")
            key = "pg_migrations/learning/0001_i.sql"
            self._seed_ledger(key, "0" * 64, "running")  # file was edited after the runner died
            f = _write_mig(mroot, "learning", "0001_i.sql", HDR_OFF + "CREATE INDEX CONCURRENTLY idx_r ON learning.t (a, b);\n")
            with self.assertRaises(pm.PgMigrateError) as ctx:
                self._apply(root)
            self.assertEqual(ctx.exception.error_code, "prior_running_sha_changed")
            # Even when prior status is `failed` (retry allowed), an existing valid index is still never dropped
            self._seed_ledger(key, "0" * 64, "failed")
            with self.assertRaises(pm.PgMigrateError) as ctx2:
                self._apply(root)
            self.assertEqual(ctx2.exception.error_code, "valid_index_already_exists_refused_drop")
            # DROP finished but the runner died before writing `applied`
            f.write_text(HDR_OFF + "DROP INDEX CONCURRENTLY learning.idx_gone;\n", encoding="utf-8")
            self._seed_ledger(key, afs.sha256_file(f), "running")
            self.assertEqual(self._apply(root)["applied_count"], 1)

    def test_cr_r1_foreign_invalid_index_is_not_dropped_on_first_run(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (a int); INSERT INTO learning.t VALUES (1), (1)")
            with self.assertRaises(self.psycopg.errors.UniqueViolation):
                conn.execute("CREATE UNIQUE INDEX CONCURRENTLY idx_f ON learning.t (a)")
            _write_mig(mroot, "learning", "0001_i.sql", HDR_OFF + "CREATE INDEX CONCURRENTLY idx_f ON learning.t (a);\n")
            with self.assertRaises(pm.PgMigrateError) as ctx:
                self._apply(root)
            self.assertEqual(ctx.exception.error_code, "foreign_invalid_index_exists")

    def test_cr_r1_window_is_rechecked_after_the_lock_wait(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot):
            _write_mig(mroot, "learning", "0001_x.sql", HDR_ON + "CREATE TABLE learning.late (i int);\n")
            seen = iter([(True, {"taipei_time": "21:29"}), (False, {"taipei_time": "21:38"})])
            with mock.patch.object(pm, "check_migrate_window", side_effect=lambda _n=None: next(seen)):
                with self.assertRaises(pm.PgMigrateError) as ctx:
                    self._apply(root, now_utc=None)
            self.assertEqual(ctx.exception.error_code, "outside_pg_migrate_window")
            with self.psycopg.connect(self.dsn) as conn:
                self.assertEqual(conn.execute("SELECT to_regclass('learning.late')").fetchone(), (None,))

    def test_cr_r1_unreadable_ledger_is_not_an_empty_ledger(self) -> None:
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            afs.ensure_ledger_table(cur)
            cur.execute("DROP ROLE IF EXISTS pg74_blind")
            cur.execute("CREATE ROLE pg74_blind; GRANT USAGE ON SCHEMA sv_mirror TO pg74_blind; SET ROLE pg74_blind")
            with self.assertRaises(afs.ApplySqlError):
                afs.fetch_ledger(cur)
            cur.execute("RESET ROLE; DROP OWNED BY pg74_blind; DROP ROLE pg74_blind")

    def test_cr_r1_destructive_cannot_reach_a_live_domain_or_skip_dependencies(self) -> None:
        self._reset_schemas()
        hdr = "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"
        with self._tmp_repo() as (root, mroot):
            ret = root / "retired.json"
            ret.write_text('["learning"]', encoding="utf-8")
            _write_mig(mroot, "learning", "0001_a.sql", HDR_ON + "CREATE TABLE learning.a (i int);\n")
            _write_mig(mroot, "learning", "0002_x.sql", hdr + 'DROP TABLE "market"."quotes";\n')
            _write_mig(mroot, "learning", "0003_x.sql", hdr + "-- pg-migrate: after=learning/0001_a.sql\nDROP TABLE learning.a;\n")
            _write_mig(mroot, "sv_compat", "0001_x.sql", hdr + "DROP FUNCTION sv_compat.f();\n")
            for name, code in (
                ("learning/0002_x.sql", "destructive_blocked_during_coexistence"),
                ("sv_compat/0001_x.sql", "destructive_blocked_during_coexistence"),
                ("learning/0003_x.sql", "destructive_dependency_not_applied"),
            ):
                with self.subTest(name=name), self.assertRaises(pm.PgMigrateError) as ctx:
                    pm.cmd_apply_destructive(
                        self.pg_spec, repo_root=root, target_file=name, execute=True, confirm_destructive=True,
                        backup_verified_at=WEEKEND_UTC.isoformat(), pitr_enabled=True, retired_path=ret, now_utc=WEEKEND_UTC,
                    )
                self.assertEqual(ctx.exception.error_code, code)

    def test_cr_r1_roles_cd_74_runs_as_non_superuser_cloudsql_admin_and_hands_over_ownership(self) -> None:
        """Cloud SQL's admin has CREATEROLE + CREATEDB only; the file must work without SUPERUSER / BYPASSRLS."""
        self._reset_schemas()
        roles = ("sv_cd_migrate", "sv_owner", *pm.RUNTIME_ROLES)
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            db, su = conn.execute("SELECT current_database(), current_user").fetchone()

            def drop_roles(names) -> None:
                for r in names:
                    if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (r,)).fetchone():
                        conn.execute(f'REVOKE ALL ON DATABASE "{db}" FROM "{r}"; DROP OWNED BY "{r}" CASCADE; DROP ROLE "{r}"')

            drop_roles(roles)
            drop_roles(("pg74_admin",))
            conn.execute("DROP SCHEMA learning; DROP SCHEMA core; DROP SCHEMA sv_mirror")
            conn.execute("CREATE ROLE pg74_admin NOLOGIN CREATEROLE CREATEDB")
            conn.execute(f'ALTER DATABASE "{db}" OWNER TO pg74_admin')
            try:
                conn.execute("SET SESSION AUTHORIZATION pg74_admin")
                conn.execute("CREATE SCHEMA learning; CREATE TABLE learning.t (id int GENERATED ALWAYS AS IDENTITY, v int)")
                conn.execute(ROLES_SQL.read_text(encoding="utf-8"))
                conn.execute(PG_MIRROR_SCHEMA_SQL.read_text(encoding="utf-8"))
                with conn.cursor() as cur:
                    afs.ensure_ledger_table(cur)
                for f in (ROLES_CD_74_SQL, ROLES_CD_74_SQL, GRANTS_STAGE1_SQL):
                    conn.execute(f.read_text(encoding="utf-8"))
                left = conn.execute(
                    "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname IN ('learning', 'sv_mirror') AND c.relkind IN ('r', 'S') "
                    "AND c.relowner <> 'sv_owner'::regrole"
                ).fetchall()
                self.assertEqual(left, [])
                conn.execute("SET ROLE sv_owner")
                with conn.cursor() as cur:
                    afs.ensure_ledger_table(cur)  # what CD does first
                conn.execute("ALTER TABLE learning.t ADD COLUMN w int")
            finally:
                conn.execute("RESET SESSION AUTHORIZATION")
                conn.execute("RESET ROLE")
                conn.execute(f'ALTER DATABASE "{db}" OWNER TO "{su}"')
                conn.execute("DROP SCHEMA IF EXISTS learning CASCADE; DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                drop_roles(roles)
                drop_roles(("pg74_admin",))

    def test_cr_r1_manual_tool_does_not_treat_failed_rows_as_applied(self) -> None:
        self._reset_schemas()
        self._seed_ledger("grants_stage1.sql", afs.sha256_file(GRANTS_STAGE1_SQL), "failed")
        with self.assertRaises(afs.ApplySqlError) as ctx:
            afs._execute_batch(
                self.pg_spec, repo_root=REPO_ROOT, commit=False, git_info={},
                files=afs.resolve_target_files(repo_root=REPO_ROOT, explicit_files=["grants_stage1.sql"]),
            )
        self.assertIn("failed", str(ctx.exception))

    def test_cr_r1_ddl_and_ledger_row_commit_together_and_tx_off_starts_as_running(self) -> None:
        self._reset_schemas()
        real = afs.upsert_ledger_row
        seen: list[str] = []

        def spy(cur, **kw):
            seen.append(kw["status"])
            if boom and kw["status"] == "applied":
                raise RuntimeError("runner died before the ledger row")
            return real(cur, **kw)

        with self._tmp_repo() as (root, mroot), mock.patch.object(afs, "upsert_ledger_row", side_effect=spy):
            boom = True
            _write_mig(mroot, "learning", "0001_t.sql", HDR_ON + "CREATE TABLE learning.t (a int);\n")
            with self.assertRaises(pm.PgMigrateError):
                self._apply(root)
            with self.psycopg.connect(self.dsn) as conn:
                self.assertEqual(conn.execute("SELECT to_regclass('learning.t')").fetchone(), (None,))
            boom = False
            self._apply(root, recover_failed=True)
            seen.clear()
            _write_mig(mroot, "learning", "0002_i.sql", HDR_OFF + "CREATE INDEX CONCURRENTLY idx_t ON learning.t (a);\n")
            self._apply(root)
            self.assertEqual(seen, ["running", "applied"])

    def test_cr_r1_owner_mismatch_is_red_and_runtime_roles_cannot_write_the_ledger(self) -> None:
        self._reset_schemas()
        role = afs.LEDGER_SELECT_ONLY_ROLES[0]
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            created = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone() is None
            if created:
                conn.execute(f'CREATE ROLE "{role}"')
            try:
                with conn.cursor() as cur:
                    afs.ensure_ledger_table(cur)
                    cur.execute(f'GRANT ALL ON sv_mirror.applied_sql_v1 TO "{role}"')
                    afs.ensure_ledger_table(cur)
                can = "SELECT has_table_privilege(%s, 'sv_mirror.applied_sql_v1', %s)"
                self.assertEqual(
                    [conn.execute(can, (role, p)).fetchone()[0] for p in ("SELECT", "INSERT", "UPDATE", "DELETE")],
                    [True, False, False, False],
                )
                _write_mig(mroot, "learning", "0001_t.sql", HDR_ON + "CREATE TABLE learning.t (a int);\n")
                with self.assertRaises(pm.PgMigrateError) as ctx:
                    self._apply(root, verify_owner="sv_owner")
                self.assertIn("table_owner_mismatch:learning.t", str(ctx.exception))
            finally:
                if created:
                    conn.execute(f'DROP OWNED BY "{role}"; DROP ROLE "{role}"')

    def test_cr_r1_gates_that_had_no_failing_test(self) -> None:
        self._reset_schemas()
        hdr = "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"

        def red(code, fn, **kw) -> None:
            with self.subTest(code=code), self.assertRaises(pm.PgMigrateError) as ctx:
                fn(**kw)
            self.assertEqual(ctx.exception.error_code, code)

        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (a int); INSERT INTO learning.t VALUES (1), (1)")
            # backup age + PITR
            ret = root / "retired.json"
            ret.write_text('["learning"]', encoding="utf-8")
            f1 = _write_mig(mroot, "learning", "0001_d.sql", hdr + "DROP TABLE learning.t;\n")
            old = (WEEKEND_UTC - dt.timedelta(hours=25)).isoformat()
            for ts, pitr, code in (
                (old, True, "destructive_backup_too_old"),
                (WEEKEND_UTC.isoformat(), False, "destructive_missing_backup_precondition"),
            ):
                red(code, pm.cmd_apply_destructive, pg_spec=self.pg_spec, repo_root=root, target_file="learning/0001_d.sql",
                    execute=True, confirm_destructive=True, backup_verified_at=ts, pitr_enabled=pitr,
                    retired_path=ret, now_utc=WEEKEND_UTC)
            # an additive file may not jump over a destructive file it depends on
            f2 = _write_mig(mroot, "learning", "0002_a.sql",
                            HDR_ON + "-- pg-migrate: after=learning/0001_d.sql\nCREATE TABLE learning.u (a int);\n")
            red("additive_depends_on_unapplied_destructive", self._apply, root=root)
            f1.unlink()
            f2.unlink()
            # a build that leaves no valid index is not `applied`
            f3 = _write_mig(mroot, "learning", "0003_i.sql", HDR_OFF + "CREATE INDEX CONCURRENTLY idx_a ON learning.t (a);\n")
            gone = {"exists": False, "indisvalid": False, "indisready": False}
            with mock.patch.object(pm, "_query_index_status", return_value=gone):
                red("index_invalid_after_concurrent_op", self._apply, root=root)
            f3.unlink()
            # a ledger row whose file left the repo blocks the run
            red("plan_blocked", self._apply, root=root)
            conn.execute("DELETE FROM sv_mirror.applied_sql_v1")
            # any invalid index left in the database makes the run red
            with self.assertRaises(self.psycopg.errors.UniqueViolation):
                conn.execute("CREATE UNIQUE INDEX CONCURRENTLY idx_bad ON learning.t (a)")
            red("invalid_indexes_nonzero", self._apply, root=root)

    def test_cr_r2_retry_that_leaves_an_invalid_index_is_not_recorded_applied(self) -> None:
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (a int); INSERT INTO learning.t VALUES (1), (1)")
            f = _write_mig(mroot, "learning", "0001_i.sql", HDR_OFF + "CREATE UNIQUE INDEX CONCURRENTLY iu ON learning.t (a);\n")
            with self.assertRaises(pm.PgMigrateError):
                self._apply(root)
            for fixed in (
                HDR_ON + "CREATE INDEX IF NOT EXISTS iu ON learning.t (a);\n",
                HDR_OFF + "CREATE INDEX CONCURRENTLY i2 ON learning.t (a);\n",
            ):
                f.write_text(fixed, encoding="utf-8")
                with self.subTest(fixed=fixed), self.assertRaises(pm.PgMigrateError) as ctx:
                    self._apply(root)
                self.assertEqual(ctx.exception.error_code, "leftover_invalid_index")
                self.assertEqual(pm.cmd_plan(self.pg_spec, repo_root=root)["failed_retry"], ["pg_migrations/learning/0001_i.sql"])
            f.write_text(HDR_OFF + "CREATE INDEX CONCURRENTLY iu ON learning.t (a);\n", encoding="utf-8")
            self.assertEqual(self._apply(root)["applied_count"], 1)

    def test_cr_r2_destructive_retry_and_unfinished_must_run_stay_visible(self) -> None:
        self._reset_schemas()
        key = "pg_migrations/sv_compat/0001_d.sql"
        with self._tmp_repo() as (root, mroot):
            _write_mig(mroot, "sv_compat", "0001_d.sql", HDR_ON.replace("additive", "destructive") + "DROP TABLE IF EXISTS learning.gone;\n")
            self._seed_ledger(key, "0" * 64, "failed")
            plan = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual((plan["pending_destructive"], plan["failed_retry"], plan["pending_additive"]), ([key], [key], []))
            res = self._apply(root)
            self.assertEqual((res["status"], res["must_run"]), ("destructive_pending", [key]))

    def test_cr_r2_apply_formal_sql_refuses_while_pg_migrate_holds_the_lock(self) -> None:
        self._reset_schemas()
        with tempfile.TemporaryDirectory() as td, self.psycopg.connect(self.dsn, autocommit=True) as holder:
            f = Path(td) / "x.sql"
            f.write_text("CREATE TABLE learning.formal_x (i int);\n", encoding="utf-8")
            item = {"filename": "pg_migrations/learning/0001_x.sql", "sha256": afs.sha256_file(f), "repeatable": False, "abs_path": f}
            holder.execute("SELECT pg_advisory_lock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,))
            with self.assertRaises(afs.ApplySqlError) as ctx:
                afs._execute_batch(self.pg_spec, repo_root=Path(td), files=[item], commit=True, git_info={})
            self.assertIn("pg_migrate_busy", str(ctx.exception))
            self.assertIsNone(holder.execute("SELECT to_regclass('learning.formal_x')").fetchone()[0])
            holder.execute("SELECT pg_advisory_unlock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,))
            res = afs._execute_batch(self.pg_spec, repo_root=Path(td), files=[item], commit=True, git_info={})
            self.assertEqual(res["status"], "APPLY_OK")
            self.assertTrue(holder.execute("SELECT pg_try_advisory_lock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,)).fetchone()[0])

    def test_sa_decisions_1_3_4_live_pg16(self) -> None:
        """Live PG16 verification for Claude SA Decisions #1 (failed_retry), #3 (REINDEX disabled), #4 (INSERT/CTAS)."""
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (id INT PRIMARY KEY, v TEXT)")
            conn.execute("INSERT INTO learning.t VALUES (1, 'Alpha'), (2, 'Beta')")
            conn.execute(
                "CREATE OR REPLACE FUNCTION learning.wipe() RETURNS INT LANGUAGE plpgsql AS $$ "
                "BEGIN DELETE FROM learning.t; RETURN 99; END; $$"
            )

            # SA #1: failed+same SHA -> PLAN_BLOCKED; running+changed SHA -> PLAN_BLOCKED; failed+changed SHA -> failed_retry & apply OK
            f1 = _write_mig(mroot, "learning", "0001_sa1.sql", HDR_ON + "ALTER TABLE learning.t ADD COLUMN c1 INT;\n")
            key1 = "pg_migrations/learning/0001_sa1.sql"
            self._seed_ledger(key1, afs.sha256_file(f1), "failed")
            p_same = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual(p_same["status"], "PLAN_BLOCKED")
            self.assertEqual(p_same["failed_retry"], [])
            with self.assertRaises(pm.PgMigrateError) as ctx_same:
                self._apply(root)
            self.assertEqual(ctx_same.exception.error_code, "prior_failed_same_sha")

            self._seed_ledger(key1, afs.sha256_file(f1), "running")
            p_run_same = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual(p_run_same["status"], "PLAN_BLOCKED")
            with self.assertRaises(pm.PgMigrateError) as ctx_run_same:
                self._apply(root)
            self.assertEqual(ctx_run_same.exception.error_code, "prior_running_tx_on")

            self._seed_ledger(key1, "0" * 64, "running")
            p_run = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual(p_run["status"], "PLAN_BLOCKED")
            with self.assertRaises(pm.PgMigrateError) as ctx_run:
                self._apply(root)
            self.assertEqual(ctx_run.exception.error_code, "prior_running_sha_changed")

            self._seed_ledger(key1, "0" * 64, "failed")
            p_retry = pm.cmd_plan(self.pg_spec, repo_root=root)
            self.assertEqual(p_retry["status"], "PLAN_OK", p_retry["blockers"])
            self.assertEqual(p_retry["failed_retry"], [key1])
            self.assertIn("0001_sa1.sql", pm.render_safe_summary(p_retry))
            r_retry = self._apply(root)
            self.assertEqual((r_retry["status"], r_retry["applied_count"]), ("APPLY_OK", 1))

            # SA #3: REINDEX ... CONCURRENTLY is rejected cleanly before touching PG
            f_re = _write_mig(mroot, "learning", "0002_reindex.sql", HDR_OFF + "REINDEX INDEX CONCURRENTLY learning.t_pkey;\n")
            with self.assertRaises(pm.PgMigrateError) as ctx_re:
                self._apply(root)
            self.assertEqual(ctx_re.exception.error_code, "static_check_failed")
            self.assertIn("reindex_concurrently_disabled", str(ctx_re.exception))
            f_re.unlink()

            # SA #4: ON CONFLICT DO UPDATE, INSERT custom_fn(), and CTAS custom_fn() declared additive are ALL blocked;
            # learning.t retains all 2 rows intact!
            for idx_n, bad_sql in enumerate(
                (
                    "INSERT INTO learning.t (id, v) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET v = NULL;\n",
                    "INSERT INTO learning.t (id, v) SELECT learning.wipe(), 'x';\n",
                    "CREATE TABLE learning.z_bad AS SELECT learning.wipe() AS n;\n",
                ),
                start=3,
            ):
                f_bad = _write_mig(mroot, "learning", f"000{idx_n}_sa4_bad.sql", HDR_ON + bad_sql)
                with self.subTest(sql=bad_sql.strip()), self.assertRaises(pm.PgMigrateError) as ctx_bad:
                    self._apply(root)
                self.assertEqual(ctx_bad.exception.error_code, "static_check_failed")
                self.assertIn("header_kind_mismatch", str(ctx_bad.exception))
                f_bad.unlink()
            self.assertEqual(conn.execute("SELECT id, v FROM learning.t ORDER BY id").fetchall(), [(1, "Alpha"), (2, "Beta")])

            # SA #4 positive: built-in functions in INSERT / CTAS and ON CONFLICT DO NOTHING apply cleanly!
            _write_mig(
                mroot,
                "learning",
                "0006_sa4_builtin_ok.sql",
                HDR_ON
                + "INSERT INTO learning.t (id, v) VALUES (3, lower('GAMMA')) ON CONFLICT (id) DO NOTHING;\n"
                + "CREATE TABLE learning.z_ok AS SELECT id, coalesce(lower(v), '') AS lv FROM learning.t;\n",
            )
            r_ok = self._apply(root)
            self.assertEqual((r_ok["status"], r_ok["applied_count"]), ("APPLY_OK", 1))
            self.assertEqual(
                conn.execute("SELECT id, lv FROM learning.z_ok ORDER BY id").fetchall(),
                [(1, "alpha"), (2, "beta"), (3, "gamma")],
            )

    def test_spec_s7_1_update_existing_col_and_running_sha_changed_live_pg16(self) -> None:
        """Live PG16 + mutation RED proof for SPEC §7.1 #1 (UPDATE existing col) & #2 (running+changed SHA)."""
        self._reset_schemas()
        with self._tmp_repo() as (root, mroot), self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.t (id INT PRIMARY KEY, v TEXT)")
            conn.execute("INSERT INTO learning.t VALUES (1, 'Alpha'), (2, 'Beta')")

            # SPEC §7.1 #1: UPDATE modifying existing column (direct, via ADD COLUMN IF NOT EXISTS, or in DO) -> refused!
            for idx_n, bad_sql in enumerate(
                (
                    "UPDATE learning.t SET v = NULL WHERE id = 1;\n",
                    "ALTER TABLE learning.t ADD COLUMN IF NOT EXISTS v TEXT;\nUPDATE learning.t SET v = NULL WHERE id = 1;\n",
                    "DO $$ BEGIN UPDATE learning.t SET v = NULL WHERE id = 1; END $$;\n",
                ),
                start=1,
            ):
                f_bad = _write_mig(mroot, "learning", f"000{idx_n}_upd_bad.sql", HDR_ON + bad_sql)
                with self.subTest(sql=bad_sql.strip()), self.assertRaises(pm.PgMigrateError) as ctx_bad:
                    self._apply(root)
                self.assertEqual(ctx_bad.exception.error_code, "static_check_failed")
                self.assertIn("header_kind_mismatch", str(ctx_bad.exception))
                f_bad.unlink()
            self.assertEqual(conn.execute("SELECT id, v FROM learning.t ORDER BY id").fetchall(), [(1, "Alpha"), (2, "Beta")])

            # SPEC §7.1 #1 positive: UPDATE targeting ONLY a column unconditionally added in the same file -> APPLY_OK!
            _write_mig(
                mroot,
                "learning",
                "0004_upd_new_col_ok.sql",
                HDR_ON + "ALTER TABLE learning.t ADD COLUMN note TEXT;\nUPDATE learning.t SET note = lower(v) WHERE id = 1;\n",
            )
            r_ok = self._apply(root)
            self.assertEqual((r_ok["status"], r_ok["applied_count"]), ("APPLY_OK", 1))
            self.assertEqual(
                conn.execute("SELECT id, v, note FROM learning.t ORDER BY id").fetchall(),
                [(1, "Alpha", "alpha"), (2, "Beta", None)],
            )

            # SPEC §7.1 #2: tx=off `running` with changed SHA -> `apply` MUST refuse directly (even with recover_failed=True)!
            key_off = "pg_migrations/learning/0005_idx_run.sql"
            f_off = _write_mig(
                mroot, "learning", "0005_idx_run.sql", HDR_OFF + "CREATE INDEX CONCURRENTLY idx_s71_run ON learning.t (id);\n"
            )
            self._seed_ledger(key_off, "0" * 64, "running")
            self.assertEqual(pm.cmd_plan(self.pg_spec, repo_root=root)["status"], "PLAN_BLOCKED")
            for rec in (False, True):
                with self.subTest(recover_failed=rec), self.assertRaises(pm.PgMigrateError) as ctx_run:
                    self._apply(root, recover_failed=rec)
                self.assertEqual(ctx_run.exception.error_code, "prior_running_sha_changed")
            self.assertIsNone(conn.execute("SELECT to_regclass('learning.idx_s71_run')").fetchone()[0])

            # Mutation RED proof for SPEC §7.1 #2: disabling _require_no_running_sha_changed lets tx=off run & create index!
            with mock.patch.object(pm, "_require_no_running_sha_changed", return_value=None):
                r_mut = self._apply(root)
            self.assertEqual((r_mut["status"], r_mut["applied_count"]), ("APPLY_OK", 1))
            self.assertIsNotNone(conn.execute("SELECT to_regclass('learning.idx_s71_run')").fetchone()[0])
            _ = f_off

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
        if host.startswith("/"):  # a unix-socket directory does not fit in a URI host
            canary_dsn = f"host={host} port={port} user={canary_user} password={canary_pw} dbname={dbname}"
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

    def test_9_cr_r5_3_pg_only_manual_visibility_and_register_manual_indisvalid_live(self) -> None:
        """PR #990 CR r5 #3:
        - plan / apply / render_safe_summary surface pg_only/ manual files and whether applied.
        - register-manual refuses when index is missing OR exists with pg_index.indisvalid=false.
        - register-manual succeeds once index is valid, writing status='applied' to ledger.
        - Subsequent plan / apply remain PLAN_OK / APPLY_OK with 0 ledger_file_missing_from_repo,
          and SHA drift on a registered pg_only file is detected."""
        self._reset_schemas()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0001_base_tbl.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "CREATE TABLE learning.r5_tbl (id INT PRIMARY KEY, tag TEXT);\n",
            )
            manual_sql = (
                "-- pg-migrate: kind=additive\n"
                "-- pg-migrate: tx=off\n"
                "-- pg-migrate: runner=manual_psql\n"
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_r5_tbl_tag ON learning.r5_tbl (tag);\n"
            )
            p_manual = _write_mig(mroot, "pg_only", "0001_manual_idx.sql", manual_sql)
            manual_key = "pg_migrations/pg_only/0001_manual_idx.sql"

            # Apply base table first; apply result must report manual_pg_only pending!
            r_apply = self._apply(root)
            self.assertEqual((r_apply["status"], r_apply["applied_count"]), ("APPLY_OK", 1))
            self.assertEqual(r_apply["manual_pg_only_pending"], [manual_key])
            self.assertEqual(len(r_apply["manual_pg_only"]), 1)
            self.assertEqual(r_apply["manual_pg_only"][0]["filename"], manual_key)
            self.assertEqual(r_apply["manual_pg_only"][0]["plan_action"], "manual_pending")
            self.assertFalse(r_apply["manual_pg_only"][0]["completed"])

            # Plan and job summary must surface pending manual_pg_only file
            r_plan_pending = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(r_plan_pending["status"], "PLAN_OK")
            self.assertEqual(r_plan_pending["manual_pg_only_pending"], [manual_key])
            md_pending = pm.render_safe_summary(r_plan_pending)
            self.assertIn(manual_key, md_pending)
            self.assertIn("manual_pending", md_pending)

            # 1) register-manual BEFORE index exists -> MUST refuse!
            with self.assertRaises(pm.PgMigrateError) as ctx_missing:
                pm.cmd_register_manual_pg_only(
                    self.pg_spec, target_file=manual_key, repo_root=root, migrations_dir=mroot
                )
            self.assertEqual(ctx_missing.exception.error_code, "manual_index_missing")

            # CR r6 #2: passing --verify-index for an unrelated valid index MUST NOT bypass
            # verification of the file's own index when missing!
            with self.assertRaises(pm.PgMigrateError) as ctx_bypass_missing:
                pm.cmd_register_manual_pg_only(
                    self.pg_spec,
                    target_file=manual_key,
                    repo_root=root,
                    migrations_dir=mroot,
                    verify_indexes=["learning.r5_tbl_pkey"],
                )
            self.assertEqual(ctx_bypass_missing.exception.error_code, "manual_index_missing")

            # 2) Create index, then mark pg_index.indisvalid = false -> MUST STILL refuse!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("CREATE INDEX idx_r5_tbl_tag ON learning.r5_tbl (tag)")
                conn.execute(
                    "UPDATE pg_index SET indisvalid = false "
                    "WHERE indexrelid = 'learning.idx_r5_tbl_tag'::regclass"
                )
            with self.assertRaises(pm.PgMigrateError) as ctx_invalid:
                pm.cmd_register_manual_pg_only(
                    self.pg_spec, target_file=manual_key, repo_root=root, migrations_dir=mroot
                )
            self.assertEqual(ctx_invalid.exception.error_code, "manual_index_invalid")

            # CR r6 #2: passing --verify-index for an unrelated valid index MUST NOT bypass
            # verification when the file's own index has indisvalid=false!
            with self.assertRaises(pm.PgMigrateError) as ctx_bypass_invalid:
                pm.cmd_register_manual_pg_only(
                    self.pg_spec,
                    target_file=manual_key,
                    repo_root=root,
                    migrations_dir=mroot,
                    verify_indexes=["learning.r5_tbl_pkey"],
                )
            self.assertEqual(ctx_bypass_invalid.exception.error_code, "manual_index_invalid")

            # 3) Restore indisvalid = true -> register-manual SUCCEEDS!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "UPDATE pg_index SET indisvalid = true "
                    "WHERE indexrelid = 'learning.idx_r5_tbl_tag'::regclass"
                )
            r_reg = pm.cmd_register_manual_pg_only(
                self.pg_spec, target_file=manual_key, repo_root=root, migrations_dir=mroot
            )
            self.assertEqual(r_reg["status"], "REGISTER_MANUAL_OK")
            self.assertEqual(r_reg["filename"], manual_key)
            self.assertEqual(
                r_reg["verified_indexes"],
                [{"schema": "learning", "index": "idx_r5_tbl_tag", "indisvalid": True}],
            )

            # 4) Plan & apply after registration -> PLAN_OK, 0 ledger_file_missing_from_repo, applied in summary!
            r_plan_done = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(r_plan_done["status"], "PLAN_OK", r_plan_done)
            self.assertEqual(r_plan_done["blockers"], [])
            self.assertEqual(r_plan_done["manual_pg_only_pending"], [])
            self.assertEqual(r_plan_done["manual_pg_only"][0]["plan_action"], "manual_applied")
            self.assertTrue(r_plan_done["manual_pg_only"][0]["completed"])
            md_done = pm.render_safe_summary(r_plan_done)
            self.assertIn(manual_key, md_done)
            self.assertIn("manual_applied", md_done)

            r_apply_noop = self._apply(root)
            self.assertEqual((r_apply_noop["status"], r_apply_noop["applied_count"]), ("APPLY_OK", 0))
            self.assertEqual(r_apply_noop["manual_pg_only_pending"], [])

            # 5) Mutate registered pg_only file -> plan MUST catch SHA drift!
            p_manual.write_text(manual_sql + "-- drifted\n", encoding="utf-8")
            r_plan_drift = pm.cmd_plan(self.pg_spec, repo_root=root, migrations_dir=mroot)
            self.assertEqual(r_plan_drift["status"], "PLAN_BLOCKED")
            self.assertTrue(
                any("sha_mismatch_applied" in b and manual_key in b for b in r_plan_drift["blockers"]),
                r_plan_drift["blockers"],
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
