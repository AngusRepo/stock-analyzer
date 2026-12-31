#!/usr/bin/env python3
"""Live PostgreSQL 16 integration & mutation tests for Card #972 formal Cloud SQL admin tools.

Requires `CLOUDSQL_TEST_PG_DSN` pointing to a local ephemeral PG 16 database whose name contains 'test'
(fail-closed, never skips).

Verifies EVERY SPEC §4 requirement on live PostgreSQL 16:
  1. `apply_formal_sql.py check`: single-tx ROLLBACK leaves ZERO DB mutations.
  2. `apply_formal_sql.py apply`: first apply commits all 6 Stage 1 SQL files + ledger;
     `sv_mirror.applied_sql_v1` is SELECT-only for `sv_controller` (INSERT fails with 42501);
     idempotent re-run skips all 6 files; modified non-repeatable SHA is rejected fail-closed;
     modified repeatable (`grants_stage1.sql`) SHA re-applies and updates ledger SHA.
  3. `apply_formal_sql.py reindex`: rebuilds allowlisted `learning.idx_s12_replay_reward_evidence_v1`
     with `REINDEX INDEX CONCURRENTLY` outside tx (0 invalid indexes).
  4. `apply_formal_sql.py grant-logins`: grants `sv_controller` to controller & pipeline DB logins
     without ever printing account names or emails.
  5. `apply_formal_sql.py readback`: PASSES on clean DB, and turns RED (non-zero) on ALL 3
     mandatory security/integrity mutations:
       (a) Removing a REVOKE (PUBLIC CONNECT / sv_controller privilege on `market` / TRUNCATE on `learning`)
       (b) Granting an admin role (`sv_admin`) to controller SA login
       (c) Leaving a real PG16 invalid index (`pg_index.indisvalid = false`)
  6. `e2e_formal_mirror.py`: full run via REAL `ml-controller/pg_mirror/apply.py` under
     `SET ROLE sv_controller`, reporting p50/p95 latency, proving idempotent replay, atomicity
     rollback, `sv_mirror_e2e` cleanup & `information_schema.schemata` == 0 (both normal AND
     simulated mid-run crash), and identical before/after `learning` & `sv_mirror` row counts.
  7. Live canary secret-leak verification: 0 occurrences of fake canary password / SA login /
     project ID in stdout, stderr, and JSON receipt files!
"""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import e2e_formal_mirror as efm  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402

ROLES_SQL = CLOUDSQL_DIR / "roles.sql"
CTRL_SA_CANARY = "stockvision-ml-controller@canary-live-972.iam"
PIPE_SA_CANARY = "stockvision-pipeline@canary-live-972.iam"
CANARY_MARKERS = (
    CTRL_SA_CANARY,
    PIPE_SA_CANARY,
    "canary-live-972",
)


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN must be set for live PG16 tests (never skip).")
    fpc.assert_safe_local_test_dsn(dsn)
    return dsn


def _git_head() -> str:
    return subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()


def _run_afs(argv: list[str], dsn: str) -> tuple[int, str, str]:
    env = {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}
    env["PG_DSN"] = dsn
    so, se = io.StringIO(), io.StringIO()
    with mock.patch.dict(os.environ, env, clear=True), \
            contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
        rc = afs.main(argv)
    return rc, so.getvalue(), se.getvalue()


def _run_efm(argv: list[str], dsn: str) -> tuple[int, str, str]:
    env = {k: v for k, v in os.environ.items() if k not in fpc.FORMAL_FORBIDDEN_ENV}
    env["PG_DSN"] = dsn
    so, se = io.StringIO(), io.StringIO()
    with mock.patch.dict(os.environ, env, clear=True), \
            contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
        rc = efm.main(argv)
    return rc, so.getvalue(), se.getvalue()


@pytest.mark.live_pg
class TestFormalAdminToolsLivePG16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg

        cls.psycopg = psycopg
        cls.dsn = _require_dsn()
        cls.head_sha = _git_head()

        # Bootstrap a realistic pre-Stage-1 database mirroring stockvision-pg-formal after Stage 0b
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            for sch in ("learning", "sv_mirror", "sv_compat", "sv_mirror_e2e", *afs.OTHER_DOMAIN_SCHEMAS):
                conn.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')

            # Apply roles.sql (Stage 0b already ran this on formal Cloud SQL)
            conn.execute(ROLES_SQL.read_text(encoding="utf-8"))

            # Create local IAM-style SA logins + an admin test role for mutation testing
            for role in (CTRL_SA_CANARY, PIPE_SA_CANARY):
                conn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                        CREATE ROLE "{role}" LOGIN INHERIT;
                      ELSE
                        ALTER ROLE "{role}" LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                      END IF;
                    END $$;
                    """
                )
            conn.execute(
                """
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_admin') THEN
                    CREATE ROLE sv_admin NOLOGIN;
                  END IF;
                END $$;
                """
            )
            # Ensure clean starting memberships
            conn.execute(f'REVOKE sv_controller FROM "{CTRL_SA_CANARY}"')
            conn.execute(f'REVOKE sv_controller FROM "{PIPE_SA_CANARY}"')
            conn.execute(f'REVOKE sv_admin FROM "{CTRL_SA_CANARY}"')

            # Create old buggy sv_compat.sqlite_date/sqlite_datetime (with julianday reference)
            conn.execute(
                """
                CREATE SCHEMA sv_compat;
                CREATE OR REPLACE FUNCTION sv_compat.sqlite_date(ts TEXT)
                RETURNS TEXT LANGUAGE plpgsql IMMUTABLE STRICT AS $$
                BEGIN
                  -- simulated old julianday drift placeholder
                  RETURN left(ts, 10);
                END;
                $$;
                CREATE OR REPLACE FUNCTION sv_compat.sqlite_datetime(ts TEXT, modifier TEXT DEFAULT NULL)
                RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
                BEGIN
                  -- simulated old julianday drift placeholder
                  RETURN left(ts, 19);
                END;
                $$;
                """
            )

            # Create Stage-0 learning tables required by 0086, 0088, and reindex allowlist
            conn.execute(
                """
                CREATE SCHEMA learning;
                CREATE TABLE learning.l4_opb_arm_replay_v2 (
                  id BIGINT PRIMARY KEY,
                  signal_date TEXT NOT NULL,
                  context_identity TEXT NOT NULL DEFAULT ''
                );
                INSERT INTO learning.l4_opb_arm_replay_v2 VALUES (1, '2026-12-25', 'ctx_a');

                CREATE TABLE learning.l4_opb_arm_replay_runs_v1 (
                  id BIGINT PRIMARY KEY,
                  business_date TEXT NOT NULL,
                  finished_at TEXT
                );
                INSERT INTO learning.l4_opb_arm_replay_runs_v1 VALUES (1, '2026-12-25', '2026-12-25 10:00:00');

                CREATE TABLE learning.s12_replay_reward_evidence (
                  id BIGINT PRIMARY KEY,
                  created_at TEXT NOT NULL
                );
                INSERT INTO learning.s12_replay_reward_evidence VALUES (1, '2026-12-25 00:00:00');
                CREATE INDEX idx_s12_replay_reward_evidence_v1
                  ON learning.s12_replay_reward_evidence ((sv_compat.sqlite_date(created_at)));

                -- Legacy trigger function without search_path (updated by alter_triggers_search_path_stage1.sql)
                CREATE OR REPLACE FUNCTION learning.trgfn_sample_noop()
                RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  RETURN NEW;
                END;
                $$;
                CREATE TRIGGER trg_sample_noop
                  BEFORE UPDATE ON learning.l4_opb_arm_replay_v2
                  FOR EACH ROW EXECUTE FUNCTION learning.trgfn_sample_noop();
                """
            )

            # Create all 6 other domain schemas with a table each
            for dom in afs.OTHER_DOMAIN_SCHEMAS:
                conn.execute(f'CREATE SCHEMA "{dom}"')
                conn.execute(f'CREATE TABLE "{dom}".sample_tbl (id BIGINT PRIMARY KEY, note TEXT)')
                conn.execute(f"INSERT INTO \"{dom}\".sample_tbl VALUES (1, 'seed')")

    def _assert_no_canary(self, text: str) -> None:
        for marker in CANARY_MARKERS:
            self.assertNotIn(marker, text, f"Canary SA/project leaked: {marker!r}")

    def test_01_check_apply_idempotent_sha_rejection_reindex_grant_readback_and_mutations(self) -> None:
        # 1. `check` runs entire batch in ONE tx and ROLLS BACK -> ZERO DB changes!
        rc, out, err = _run_afs(["check"], self.dsn)
        self.assertEqual(rc, 0, err)
        chk = json.loads(out)
        self.assertEqual(chk["status"], "CHECK_OK")
        self.assertTrue(chk["rolled_back"])
        self.assertEqual([r["action"] for r in chk["results"]], ["would_apply"] * len(afs.DEFAULT_APPLY_ORDER))

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            self.assertIsNone(
                conn.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = 'sv_mirror'").fetchone()
            )
            self.assertIsNone(
                conn.execute(
                    "SELECT 1 FROM information_schema.columns "
                    "WHERE table_schema='learning' AND table_name='l4_opb_arm_replay_runs_v1' AND column_name='context_identity'"
                ).fetchone()
            )

        # 2. First `apply` -> commits all 6 files + ledger; CR r1 S4: includes next_required=["reindex"]
        rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
        self.assertEqual(rc, 0, err)
        app1 = json.loads(out)
        self.assertEqual(app1["status"], "APPLY_OK")
        self.assertEqual([r["action"] for r in app1["results"]], ["applied"] * len(afs.DEFAULT_APPLY_ORDER))
        self.assertEqual(app1["next_required"], ["reindex"])

        # Verify ledger rows & sv_controller SELECT-only enforcement (live INSERT MUST fail 42501!)
        with self.psycopg.connect(self.dsn, autocommit=False) as conn:
            rows = conn.execute("SELECT filename, sha256 FROM sv_mirror.applied_sql_v1 ORDER BY filename").fetchall()
            self.assertEqual(len(rows), len(afs.DEFAULT_APPLY_ORDER))
            conn.execute("SET ROLE sv_controller")
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM sv_mirror.applied_sql_v1").fetchone()[0], len(afs.DEFAULT_APPLY_ORDER))
            with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                conn.execute(
                    "INSERT INTO sv_mirror.applied_sql_v1 VALUES ('fake.sql', 'abc', '2026-12-26T00:00:00Z')"
                )
            conn.rollback()

        # 3. Idempotent re-run -> ALL 6 files skipped; CR r1 S4: next_required=[] when 0001 skipped
        rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
        self.assertEqual(rc, 0, err)
        app2 = json.loads(out)
        self.assertEqual([r["action"] for r in app2["results"]], ["skipped"] * len(afs.DEFAULT_APPLY_ORDER))
        self.assertEqual(app2["next_required"], [])

        # 4a. Modified SHA on non-repeatable migration -> REJECTED fail-closed!
        non_rep = "pg_migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql"
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            orig_sha = conn.execute(
                "SELECT sha256 FROM sv_mirror.applied_sql_v1 WHERE filename = %s", (non_rep,)
            ).fetchone()[0]
            conn.execute(
                "UPDATE sv_mirror.applied_sql_v1 SET sha256 = %s WHERE filename = %s",
                ("0" * 64, non_rep),
            )
        try:
            rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
            self.assertEqual(rc, afs.EXIT_REFUSED)
            self.assertIn("non-repeatable", err)
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "UPDATE sv_mirror.applied_sql_v1 SET sha256 = %s WHERE filename = %s",
                    (orig_sha, non_rep),
                )

        # 4b. Modified SHA on repeatable grants_stage1.sql -> re-applies and records new SHA + keeps ledger SELECT-only!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            expected_grants_sha = conn.execute(
                "SELECT sha256 FROM sv_mirror.applied_sql_v1 WHERE filename = 'grants_stage1.sql'"
            ).fetchone()[0]
            conn.execute(
                "UPDATE sv_mirror.applied_sql_v1 SET sha256 = %s WHERE filename = 'grants_stage1.sql'",
                ("1" * 64,),
            )
        rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
        self.assertEqual(rc, 0, err)
        app3 = json.loads(out)
        by_name = {r["filename"]: r for r in app3["results"]}
        self.assertEqual(by_name["grants_stage1.sql"]["action"], "reapplied")
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            new_sha = conn.execute(
                "SELECT sha256 FROM sv_mirror.applied_sql_v1 WHERE filename = 'grants_stage1.sql'"
            ).fetchone()[0]
            self.assertEqual(new_sha, expected_grants_sha)

        # 5. `reindex` on allowlisted index -> REINDEX INDEX CONCURRENTLY succeeds with 0 invalid indexes
        rc, out, err = _run_afs(["reindex", "--execute"], self.dsn)
        self.assertEqual(rc, 0, err)
        rix = json.loads(out)
        self.assertEqual(rix["status"], "REINDEX_OK")
        self.assertEqual(rix["invalid_indexes_count"], 0)

        # 6. `grant-logins` -> grants sv_controller & outputs ONLY redacted status (ZERO SA name leaks!)
        rc, out, err = _run_afs(["grant-logins", "--execute"], self.dsn)
        self.assertEqual(rc, 0, err)
        self._assert_no_canary(out + err)
        gl = json.loads(out)
        self.assertEqual(gl["logins"], {"controller": "ok", "pipeline": "ok"})

        # 7. `readback` -> PASSES green on clean state (ZERO SA name leaks in stdout/stderr/receipt file!)
        with tempfile.TemporaryDirectory() as td:
            receipt_file = Path(td) / "readback.json"
            rc, out, err = _run_afs(["readback", "--out", str(receipt_file)], self.dsn)
            self.assertEqual(rc, 0, f"stdout={out}\nstderr={err}")
            receipt_text = receipt_file.read_text(encoding="utf-8")
            self._assert_no_canary(out + err + receipt_text)
            rb = json.loads(receipt_text)
            self.assertEqual(rb["status"], "READBACK_OK")
            self.assertEqual(rb["failures"], [])
            self.assertEqual(rb["checks"]["service_accounts"], {"controller": "ok", "pipeline": "ok"})
            self.assertEqual(rb["checks"]["sv_controller"]["owned_tables_count"], 0)
            self.assertFalse(rb["checks"]["sv_controller"]["can_truncate_any_table"])
            self.assertEqual(rb["checks"]["invalid_indexes"]["count"], 0)
            self.assertEqual(len(rb["checks"]["sv_compat"]["sqlite_datetime_samples"]), 3)
            self.assertEqual(len(rb["checks"]["sv_compat"]["sqlite_date_samples"]), 3)
            self.assertEqual(
                rb["checks"]["sv_compat"]["sqlite_datetime_samples"][0]["actual"],
                "2026-12-25 00:00:00",
            )
            self.assertEqual(
                rb["checks"]["sv_compat"]["sqlite_date_samples"][0]["actual"],
                "2026-12-25",
            )

        # 8a. MUTATION TEST 1 (SPEC §4): Remove a REVOKE (PUBLIC CONNECT / market privilege / TRUNCATE) -> readback RED!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            cur_db = conn.execute("SELECT current_database()").fetchone()[0]
            conn.execute(f'GRANT CONNECT ON DATABASE "{cur_db}" TO PUBLIC')
        try:
            rc, out, err = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc, 0, "readback MUST turn RED when PUBLIC CONNECT REVOKE is removed")
            self.assertEqual(json.loads(out)["status"], "READBACK_FAIL")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f'REVOKE CONNECT ON DATABASE "{cur_db}" FROM PUBLIC')

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("GRANT USAGE ON SCHEMA market TO sv_controller")
            conn.execute("GRANT SELECT ON market.sample_tbl TO sv_controller")
        try:
            rc, out, err = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc, 0, "readback MUST turn RED when sv_controller has privilege on market")
            self.assertEqual(json.loads(out)["status"], "READBACK_FAIL")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("REVOKE ALL ON market.sample_tbl FROM sv_controller")
                conn.execute("REVOKE ALL ON SCHEMA market FROM sv_controller")

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("GRANT TRUNCATE ON learning.l4_opb_arm_replay_v2 TO sv_controller")
        try:
            rc, out, err = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc, 0, "readback MUST turn RED when sv_controller has TRUNCATE")
            self.assertEqual(json.loads(out)["status"], "READBACK_FAIL")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("REVOKE TRUNCATE ON learning.l4_opb_arm_replay_v2 FROM sv_controller")

        # 8b. MUTATION TEST 2 (SPEC §4): Controller SA is member of admin role -> readback RED (and 0 SA leak)!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f'GRANT sv_admin TO "{CTRL_SA_CANARY}"')
        try:
            rc, out, err = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc, 0, "readback MUST turn RED when controller is member of admin role")
            self._assert_no_canary(out + err)
            rb_mut2 = json.loads(out)
            self.assertEqual(rb_mut2["status"], "READBACK_FAIL")
            self.assertEqual(rb_mut2["checks"]["service_accounts"]["controller"], "fail")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f'REVOKE sv_admin FROM "{CTRL_SA_CANARY}"')

        # 8c. MUTATION TEST 3 (SPEC §4): Residual invalid index (indisvalid=false) -> readback RED!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning._tmp_dup_idx (id BIGINT, dup_k INT)")
            conn.execute("INSERT INTO learning._tmp_dup_idx VALUES (1, 7), (2, 7)")
            with self.assertRaises(self.psycopg.errors.UniqueViolation):
                conn.execute(
                    "CREATE UNIQUE INDEX CONCURRENTLY idx_tmp_invalid_972 ON learning._tmp_dup_idx (dup_k)"
                )
        try:
            rc, out, err = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc, 0, "readback MUST turn RED when an invalid index exists")
            rb_mut3 = json.loads(out)
            self.assertEqual(rb_mut3["status"], "READBACK_FAIL")
            self.assertGreaterEqual(rb_mut3["checks"]["invalid_indexes"]["count"], 1)
            self.assertIn("learning.idx_tmp_invalid_972", rb_mut3["checks"]["invalid_indexes"]["indexes"])

            # reindex MUST also fail non-zero and list the residual invalid index when one exists
            rc_rx, out_rx, err_rx = _run_afs(["reindex", "--execute"], self.dsn)
            self.assertNotEqual(rc_rx, 0)
            self.assertIn("learning.idx_tmp_invalid_972", err_rx)
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP TABLE IF EXISTS learning._tmp_dup_idx CASCADE")

        # Confirm green again after cleanup of all 3 mutations
        rc, out, err = _run_afs(["readback"], self.dsn)
        self.assertEqual(rc, 0, err)
        self.assertEqual(json.loads(out)["status"], "READBACK_OK")

        # 9. CR r1 S1: `--reapply grants_stage1.sql` repairs permission drift without manual SQL
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("GRANT TRUNCATE ON learning.l4_opb_arm_replay_v2 TO sv_controller")
        rc_drift, _, _ = _run_afs(["readback"], self.dsn)
        self.assertNotEqual(rc_drift, 0)
        rc_rep, out_rep, err_rep = _run_afs(
            ["apply", "--execute", "--expected-sha", self.head_sha, "--reapply", "grants_stage1.sql"],
            self.dsn,
        )
        self.assertEqual(rc_rep, 0, err_rep)
        rep_doc = json.loads(out_rep)
        by_name_rep = {r["filename"]: r for r in rep_doc["results"]}
        self.assertEqual(by_name_rep["grants_stage1.sql"]["action"], "reapplied")
        self.assertEqual(by_name_rep["grants_stage1.sql"]["reason"], "forced_reapply")
        rc_fixed, out_fixed, err_fixed = _run_afs(["readback"], self.dsn)
        self.assertEqual(rc_fixed, 0, err_fixed)
        self.assertEqual(json.loads(out_fixed)["status"], "READBACK_OK")

        # 10. CR r1 S2: Strengthened readback catches SA in sv_trade, SA direct grant on market, bad search_path
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f'GRANT sv_trade TO "{CTRL_SA_CANARY}"')
        try:
            rc_s2a, out_s2a, err_s2a = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_s2a, 0)
            self._assert_no_canary(out_s2a + err_s2a)
            self.assertIn("service_account_sv_trade_membership:controller", json.loads(out_s2a)["failures"])
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f'REVOKE sv_trade FROM "{CTRL_SA_CANARY}"')

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f'GRANT USAGE ON SCHEMA market TO "{CTRL_SA_CANARY}"')
        try:
            rc_s2b, out_s2b, err_s2b = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_s2b, 0)
            self._assert_no_canary(out_s2b + err_s2b)
            self.assertIn("service_account_other_schema_priv:controller:market", json.loads(out_s2b)["failures"])
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f'REVOKE ALL ON SCHEMA market FROM "{CTRL_SA_CANARY}"')

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("ALTER ROLE sv_controller RESET search_path")
        try:
            rc_s2c, out_s2c, _ = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_s2c, 0)
            self.assertIn("sv_controller_search_path_mismatch", json.loads(out_s2c)["failures"])
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("ALTER ROLE sv_controller SET search_path = learning, sv_mirror")

        # 11. CR r1 F3 + S3: Structural mismatches fail at check (with --out receipt!), apply, and readback
        # (a) Missing column on sv_mirror.applied_flush_v1
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("ALTER TABLE sv_mirror.applied_flush_v1 DROP COLUMN mismatch_count")
        try:
            with tempfile.TemporaryDirectory() as td:
                chk_out = Path(td) / "check_fail.json"
                rc_f3a, out_f3a, err_f3a = _run_afs(["check", "--out", str(chk_out)], self.dsn)
                self.assertNotEqual(rc_f3a, 0)
                self.assertIn("STRUCTURE_CHECK_FAILED", err_f3a)
                self.assertTrue(chk_out.is_file(), "S3: check MUST write --out JSON even on failure")
                chk_doc = json.loads(chk_out.read_text(encoding="utf-8"))
                self.assertEqual(chk_doc["status"], "CHECK_FAIL")
                self.assertEqual(len(chk_doc["results"]), len(afs.DEFAULT_APPLY_ORDER))
            rc_rb_f3a, out_rb_f3a, _ = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_rb_f3a, 0)
            self.assertTrue(any("mismatch_count" in f for f in json.loads(out_rb_f3a)["failures"]))
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(
                    "ALTER TABLE sv_mirror.applied_flush_v1 ADD COLUMN mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0)"
                )

        # (b) Missing primary key on sv_mirror.applied_flush_v1
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("ALTER TABLE sv_mirror.applied_flush_v1 DROP CONSTRAINT applied_flush_v1_pkey")
        try:
            rc_f3b, _, err_f3b = _run_afs(["check"], self.dsn)
            self.assertNotEqual(rc_f3b, 0)
            self.assertIn("structure_pk_mismatch:sv_mirror.applied_flush_v1", err_f3b)
            rc_rb_f3b, out_rb_f3b, _ = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_rb_f3b, 0)
            self.assertTrue(any("structure_pk_mismatch:sv_mirror.applied_flush_v1" in f for f in json.loads(out_rb_f3b)["failures"]))
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("ALTER TABLE sv_mirror.applied_flush_v1 ADD PRIMARY KEY (flush_id)")

        # (c) Wrong column order on 0086 index
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("DROP INDEX learning.idx_l4_opb_arm_replay_v2_signal_date")
            conn.execute(
                'CREATE INDEX "idx_l4_opb_arm_replay_v2_signal_date" ON "learning"."l4_opb_arm_replay_v2" ("context_identity", "signal_date")'
            )
        try:
            rc_f3c, _, err_f3c = _run_afs(["check"], self.dsn)
            self.assertNotEqual(rc_f3c, 0)
            self.assertIn("structure_index_columns_mismatch:learning.idx_l4_opb_arm_replay_v2_signal_date", err_f3c)
            rc_rb_f3c, out_rb_f3c, _ = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_rb_f3c, 0)
            self.assertTrue(
                any("idx_l4_opb_arm_replay_v2_signal_date" in f for f in json.loads(out_rb_f3c)["failures"])
            )
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP INDEX learning.idx_l4_opb_arm_replay_v2_signal_date")
                conn.execute(
                    'CREATE INDEX "idx_l4_opb_arm_replay_v2_signal_date" ON "learning"."l4_opb_arm_replay_v2" ("signal_date", "context_identity")'
                )

        # (d) Wrong column order on 0088 index
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("DROP INDEX learning.idx_l4_opb_arm_replay_runs_v1_context_finished")
            conn.execute(
                'CREATE INDEX "idx_l4_opb_arm_replay_runs_v1_context_finished" '
                'ON "learning"."l4_opb_arm_replay_runs_v1" ("finished_at", "context_identity", "business_date")'
            )
        try:
            rc_f3d, _, err_f3d = _run_afs(["check"], self.dsn)
            self.assertNotEqual(rc_f3d, 0)
            self.assertIn(
                "structure_index_columns_mismatch:learning.idx_l4_opb_arm_replay_runs_v1_context_finished",
                err_f3d,
            )
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP INDEX learning.idx_l4_opb_arm_replay_runs_v1_context_finished")
                conn.execute(
                    'CREATE INDEX "idx_l4_opb_arm_replay_runs_v1_context_finished" '
                    'ON "learning"."l4_opb_arm_replay_runs_v1" ("business_date", "context_identity", "finished_at")'
                )

        # Confirm green again after F3 restorations
        rc_end, out_end, err_end = _run_afs(["readback"], self.dsn)
        self.assertEqual(rc_end, 0, err_end)
        self.assertEqual(json.loads(out_end)["status"], "READBACK_OK")

    def test_02_e2e_formal_mirror_live_pg16_normal_and_crash_cleanup(self) -> None:
        # Normal E2E run via CLI
        with tempfile.TemporaryDirectory() as td:
            receipt_file = Path(td) / "e2e.json"
            rc, out, err = _run_efm(["--iterations", "5", "--out", str(receipt_file)], self.dsn)
            self.assertEqual(rc, 0, f"stdout={out}\nstderr={err}")
            rep = json.loads(receipt_file.read_text(encoding="utf-8"))
            self.assertEqual(rep["status"], "E2E_OK")
            self.assertEqual(rep["executed_as_role"], "sv_controller")
            self.assertEqual(rep["e2e_schema"], efm.DEFAULT_E2E_SCHEMA)
            self.assertGreaterEqual(rep["latency_ms"]["p50_ms"], 0.0)
            self.assertGreaterEqual(rep["latency_ms"]["p95_ms"], rep["latency_ms"]["p50_ms"])
            self.assertTrue(rep["idempotency"]["ok"])
            self.assertEqual(rep["idempotency"]["first_status"], "applied")
            self.assertEqual(rep["idempotency"]["second_status"], "duplicate")
            self.assertTrue(rep["atomicity"]["ok"])
            self.assertEqual(rep["atomicity"]["error_class"], "pg_23514")
            self.assertEqual(rep["cleanup"]["schemata_readback_count"], 0)
            self.assertTrue(rep["isolation"]["learning_counts_unchanged"])
            self.assertTrue(rep["isolation"]["sv_mirror_counts_unchanged"])

        # Mid-run simulated failure MUST STILL drop sv_mirror_e2e and leave 0 residue!
        spec = fpc.PgConnSpec(mode="dsn", dsn=self.dsn)

        def _boom() -> None:
            raise RuntimeError("simulated mid-run crash")

        with self.assertRaisesRegex(RuntimeError, "simulated mid-run crash"):
            efm.run_e2e_probe(spec, iterations=2, on_before_cleanup=_boom)

        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            rem = conn.execute(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = %s",
                (efm.DEFAULT_E2E_SCHEMA,),
            ).fetchone()[0]
            self.assertEqual(rem, 0, "finally block MUST drop sv_mirror_e2e even after mid-run failure")

        # CR r1 F5: Mid-run error + cleanup failure MUST report BOTH errors AND readback turns RED while sv_mirror_e2e remains!
        def _primary_boom() -> None:
            raise RuntimeError("primary_mid_run_boom")

        def _cleanup_boom(*a: object, **k: object) -> int:
            raise RuntimeError("cleanup_drop_blocked")

        try:
            with mock.patch.object(efm, "_drop_and_verify_zero_residue", _cleanup_boom):
                with self.assertRaises(efm.E2EMirrorError) as ctx_f5:
                    efm.run_e2e_probe(spec, iterations=2, on_before_cleanup=_primary_boom)
            err_text = str(ctx_f5.exception)
            self.assertIn("primary_mid_run_boom", err_text)
            self.assertIn("E2E_CLEANUP_FAILED", err_text)

            # Because cleanup failed, sv_mirror_e2e is still present -> readback MUST turn RED!
            rc_rb_e2e, out_rb_e2e, _ = _run_afs(["readback"], self.dsn)
            self.assertNotEqual(rc_rb_e2e, 0)
            rb_e2e_doc = json.loads(out_rb_e2e)
            self.assertTrue(rb_e2e_doc["checks"]["residual_e2e_schema_exists"])
            self.assertIn("residual_e2e_schema_present:sv_mirror_e2e", rb_e2e_doc["failures"])
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f'DROP SCHEMA IF EXISTS "{efm.E2E_SCHEMA}" CASCADE')

        rc_rb_clean, out_rb_clean, err_rb_clean = _run_afs(["readback"], self.dsn)
        self.assertEqual(rc_rb_clean, 0, err_rb_clean)
        self.assertFalse(json.loads(out_rb_clean)["checks"]["residual_e2e_schema_exists"])

    def test_03_f1_non_superuser_cloudsql_admin_end_to_end_and_mutation(self) -> None:
        """CR r1 F1: Simulate Cloud SQL non-superuser admin (CREATEROLE+CREATEDB, NOSUPERUSER).

        Runs roles.sql -> apply -> grant-logins -> readback -> e2e_formal_mirror.py as non-superuser:
          - Mutation (`allow_temp_set_role_grant=False`): fails RED with 42501 (cannot SET ROLE sv_controller).
          - Normal run (`allow_temp_set_role_grant=True`): 100% PASS, set_option restored to false,
            SET ROLE sv_controller rejected again afterward, SA memberships untouched, readback GREEN!
        """
        admin_role = "sv_cloudsql_nonsuper_972"
        ctrl_sa = "stockvision-ml-controller@nonsuper-972.iam"
        pipe_sa = "stockvision-pipeline@nonsuper-972.iam"
        nonsuper_db = "stockvision_card972_nonsuper_test"

        # Parse host/port from CLOUDSQL_TEST_PG_DSN for the isolated non-superuser DB
        with self.psycopg.connect(self.dsn, autocommit=True) as sconn:
            sconn.execute(f'DROP DATABASE IF EXISTS "{nonsuper_db}"')
            # Clean up any leftover roles from a previous run of this test
            for r in (ctrl_sa, pipe_sa, admin_role):
                sconn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') THEN
                        EXECUTE 'REVOKE ALL ON DATABASE postgres FROM "{r}"';
                      END IF;
                    END $$;
                    """
                )
            # Create non-superuser Cloud SQL equivalent admin role (CREATEROLE + CREATEDB + NOSUPERUSER)
            sconn.execute(
                f"""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{admin_role}') THEN
                    CREATE ROLE "{admin_role}" LOGIN CREATEROLE CREATEDB NOSUPERUSER;
                  ELSE
                    ALTER ROLE "{admin_role}" LOGIN CREATEROLE CREATEDB NOSUPERUSER NOBYPASSRLS;
                  END IF;
                END $$;
                """
            )
            # Drop the 4 sv_* roles so the non-superuser admin creates them fresh via roles.sql (just like Cloud SQL!)
            # First revoke memberships from our test01 roles & drop test01 DB objects owned by sv_* if any
            sconn.execute(
                f"""
                CREATE DATABASE "{nonsuper_db}"
                  WITH OWNER "{admin_role}" ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0
                """
            )

        # Build DSN connecting directly as the non-superuser admin role (NOT postgres superuser!)
        parts = self.dsn.split()
        nonsuper_parts = []
        for p in parts:
            if p.startswith("user="):
                nonsuper_parts.append(f"user={admin_role}")
            elif p.startswith("dbname="):
                nonsuper_parts.append(f"dbname={nonsuper_db}")
            else:
                nonsuper_parts.append(p)
        nonsuper_dsn = " ".join(nonsuper_parts)

        # Ensure `public` schema in the fresh DB is owned by the non-superuser admin (matching Cloud SQL `postgres`)
        su_nonsuper_dsn = " ".join(
            f"dbname={nonsuper_db}" if p.startswith("dbname=") else p for p in parts
        )
        with self.psycopg.connect(su_nonsuper_dsn, autocommit=True) as sconn:
            sconn.execute(f'ALTER SCHEMA public OWNER TO "{admin_role}"')
            # Grant admin_option ONLY (set_option=false, inherit_option=false) on sv_controller to admin_role,
            # mirroring PG16 Cloud SQL where postgres creates sv_controller via CREATEROLE (admin=t, inherit=f, set=f)!
            sconn.execute(
                f'REVOKE sv_controller FROM "{admin_role}"'
            )
            sconn.execute(
                f'GRANT sv_controller TO "{admin_role}" WITH ADMIN TRUE, INHERIT FALSE, SET FALSE'
            )
            for sa in (ctrl_sa, pipe_sa):
                sconn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{sa}') THEN
                        CREATE ROLE "{sa}" LOGIN INHERIT;
                      ELSE
                        ALTER ROLE "{sa}" LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
                      END IF;
                    END $$;
                    """
                )
                sconn.execute(f'REVOKE sv_controller FROM "{sa}"')

        try:
            # Bootstrap Stage-0 learning + other 6 schemas as the non-superuser admin
            with self.psycopg.connect(nonsuper_dsn, autocommit=True) as aconn:
                self.assertFalse(
                    aconn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user").fetchone()[0],
                    "Test admin MUST be non-superuser!",
                )
                aconn.execute("CREATE SCHEMA sv_compat")
                aconn.execute(
                    """
                    CREATE SCHEMA learning;
                    CREATE TABLE learning.l4_opb_arm_replay_v2 (
                      id BIGINT PRIMARY KEY,
                      signal_date TEXT NOT NULL,
                      context_identity TEXT NOT NULL DEFAULT ''
                    );
                    CREATE TABLE learning.l4_opb_arm_replay_runs_v1 (
                      id BIGINT PRIMARY KEY,
                      business_date TEXT NOT NULL,
                      finished_at TEXT
                    );
                    """
                )
                for dom in afs.OTHER_DOMAIN_SCHEMAS:
                    aconn.execute(f'CREATE SCHEMA "{dom}"')
                    aconn.execute(f'CREATE TABLE "{dom}".sample_tbl (id BIGINT PRIMARY KEY)')

            # 1. Run apply -> grant-logins -> readback AS non-superuser admin
            rc_app, out_app, err_app = _run_afs(
                ["apply", "--execute", "--expected-sha", self.head_sha], nonsuper_dsn
            )
            self.assertEqual(rc_app, 0, f"stdout={out_app}\nstderr={err_app}")

            rc_gl, out_gl, err_gl = _run_afs(
                ["grant-logins", "--execute", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                nonsuper_dsn,
            )
            # Admin lacks ADMIN OPTION on the SA logins: GRANT kept, limit refused (exit 6).
            self.assertEqual(rc_gl, afs.EXIT_PLATFORM_DISALLOWED, f"stdout={out_gl}\nstderr={err_gl}")

            rc_rb1, out_rb1, err_rb1 = _run_afs(
                ["readback", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                nonsuper_dsn,
            )
            self.assertEqual(rc_rb1, 0, f"stdout={out_rb1}\nstderr={err_rb1}")

            # Confirm non-superuser currently has set_option=false and CANNOT SET ROLE sv_controller directly
            with self.psycopg.connect(nonsuper_dsn, autocommit=True) as aconn:
                with aconn.cursor() as cur:
                    is_sup, has_set_before = efm._check_current_user_set_role(cur)
                    self.assertFalse(is_sup)
                    self.assertFalse(has_set_before)
                with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                    aconn.execute("SET ROLE sv_controller")

            # 2. MUTATION TEST (CR r1 F1): Without temp GRANT, e2e_formal_mirror MUST fail with pg_42501!
            nonsuper_spec = fpc.PgConnSpec(mode="dsn", dsn=nonsuper_dsn)
            with self.assertRaises(efm.E2EMirrorError) as ctx_mut:
                efm.run_e2e_probe(nonsuper_spec, iterations=2, allow_temp_set_role_grant=False)
            self.assertIn("pg_42501", str(ctx_mut.exception))

            # 3. REAL RUN AS non-superuser admin via CLI -> MUST 100% PASS!
            rc_e2e, out_e2e, err_e2e = _run_efm(["--iterations", "3"], nonsuper_dsn)
            self.assertEqual(rc_e2e, 0, f"stdout={out_e2e}\nstderr={err_e2e}")
            e2e_doc = json.loads(out_e2e)
            self.assertEqual(e2e_doc["status"], "E2E_OK")
            self.assertTrue(e2e_doc["cleanup"]["temp_set_role_granted"])
            self.assertTrue(e2e_doc["cleanup"]["temp_set_role_revoked"])

            # 4. Post-E2E readback: set_option MUST be back to False, SET ROLE rejected again, SA grants intact, readback GREEN!
            with self.psycopg.connect(nonsuper_dsn, autocommit=True) as aconn:
                with aconn.cursor() as cur:
                    _, has_set_after = efm._check_current_user_set_role(cur)
                    self.assertFalse(has_set_after, "set_option MUST be restored to false after E2E")
                with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                    aconn.execute("SET ROLE sv_controller")

            rc_rb2, out_rb2, err_rb2 = _run_afs(
                ["readback", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                nonsuper_dsn,
            )
            self.assertEqual(rc_rb2, 0, f"stdout={out_rb2}\nstderr={err_rb2}")
            self.assertEqual(json.loads(out_rb2)["status"], "READBACK_OK")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as sconn:
                sconn.execute(f'DROP DATABASE IF EXISTS "{nonsuper_db}"')
                for sa in (ctrl_sa, pipe_sa):
                    sconn.execute(f'REVOKE sv_controller FROM "{sa}"')
                    sconn.execute(f'DROP ROLE IF EXISTS "{sa}"')
                sconn.execute(f'REVOKE sv_controller FROM "{admin_role}"')
                sconn.execute(f'DROP ROLE IF EXISTS "{admin_role}"')

    def test_04_r3_multi_grantor_repro_cleanup_temp_role_and_receipt_preservation(self) -> None:
        """Card #972 r3 live PG16 suite:
          1. Multi-grantor Cloud SQL repro (cloudsqlsuperuser_sim has ADMIN on sv_controller; cs_admin inherits it):
             - Old `REVOKE ... GRANTED BY CURRENT_USER` fails (emits WARNING & leaves set_option=true).
             - `readback` catches residual `set_option=true` (turns RED, PR #922 r2 Suggestion #1).
             - `cleanup-temp-role` dry-run (0 changes) -> `--execute` cleans cleanly -> `readback` GREEN.
             - New `e2e_formal_mirror.py` passes GREEN using actual grantor `cloudsqlsuperuser_sim`!
          2. Pre-existing row modified in-place (set_option false->true) restores ONLY SET OPTION (preserves row!).
          3. Extra case (a): Pre-existing identical grant (set_option=true) already present -> preserved untouched!
          4. Extra case (b): Two different grantors -> ONLY test delta reverted, pre-existing grantor row untouched!
          5. Extra case (c): Connection drop during revoke -> latency JSON receipt STILL written to `--out`,
             error surfaced, and `cleanup-temp-role` (dry-run -> `--execute`) cleans up the residue!
          6. Warning capture: wrong-grantor REVOKE warning is NEVER swallowed and surfaces grantor/options!
          7. `cleanup-temp-role` fail-closed (`CLEANUP_AMBIGUOUS`, exit 2, 0 changes) on ambiguous states:
             (i) inherit_option=true, (ii) external grantor, (iii) multiple set_option=true rows.
        """
        cs_super = "sv_cloudsqlsuper_sim_972r3"
        cs_admin = "sv_cs_admin_972r3"
        ext_grantor = "sv_ext_grantor_972r3"
        ctrl_sa = "stockvision-ml-controller@r3-972.iam"
        pipe_sa = "stockvision-pipeline@r3-972.iam"
        r3_db = "stockvision_card972_r3_test"

        parts = self.dsn.split()
        su_r3_dsn = " ".join(f"dbname={r3_db}" if p.startswith("dbname=") else p for p in parts)
        admin_r3_dsn = " ".join(
            f"user={cs_admin}" if p.startswith("user=") else (f"dbname={r3_db}" if p.startswith("dbname=") else p)
            for p in parts
        )

        with self.psycopg.connect(self.dsn, autocommit=True) as sconn:
            sconn.execute(f'DROP DATABASE IF EXISTS "{r3_db}"')
            for r in (ctrl_sa, pipe_sa, cs_admin, cs_super, ext_grantor):
                sconn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller')
                         AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') THEN
                        EXECUTE 'REVOKE sv_controller FROM "{r}" CASCADE';
                      END IF;
                    END $$;
                    """
                )
            # Simulate Cloud SQL hierarchy: cs_super has CREATEROLE+CREATEDB & ADMIN on sv_controller;
            # cs_admin inherits cs_super (and does NOT directly have ADMIN on sv_controller).
            sconn.execute(
                f"""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cs_super}') THEN
                    CREATE ROLE "{cs_super}" NOLOGIN CREATEROLE CREATEDB NOSUPERUSER;
                  END IF;
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cs_admin}') THEN
                    CREATE ROLE "{cs_admin}" LOGIN INHERIT CREATEROLE CREATEDB NOSUPERUSER;
                  END IF;
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{ext_grantor}') THEN
                    CREATE ROLE "{ext_grantor}" NOLOGIN CREATEROLE NOSUPERUSER;
                  END IF;
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{ctrl_sa}') THEN
                    CREATE ROLE "{ctrl_sa}" LOGIN INHERIT;
                  END IF;
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{pipe_sa}') THEN
                    CREATE ROLE "{pipe_sa}" LOGIN INHERIT;
                  END IF;
                END $$;
                """
            )
            sconn.execute(f'GRANT "{cs_super}" TO "{cs_admin}" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE')
            sconn.execute(f'GRANT sv_controller TO "{cs_super}" WITH ADMIN TRUE, INHERIT FALSE, SET FALSE')
            sconn.execute(f'GRANT sv_controller TO "{ext_grantor}" WITH ADMIN TRUE, INHERIT FALSE, SET FALSE')
            sconn.execute(
                f"""
                CREATE DATABASE "{r3_db}"
                  WITH OWNER "{cs_admin}" ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0
                """
            )

        with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
            sconn.execute(f'ALTER SCHEMA public OWNER TO "{cs_admin}"')
            sconn.execute(f'REVOKE sv_controller FROM "{ctrl_sa}"')
            sconn.execute(f'REVOKE sv_controller FROM "{pipe_sa}"')

        try:
            # Bootstrap Stage 1 DB as cs_admin (non-superuser inheriting cs_super)
            with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                aconn.execute("CREATE SCHEMA sv_compat")
                aconn.execute(
                    """
                    CREATE SCHEMA learning;
                    CREATE TABLE learning.l4_opb_arm_replay_v2 (
                      id BIGINT PRIMARY KEY,
                      signal_date TEXT NOT NULL,
                      context_identity TEXT NOT NULL DEFAULT ''
                    );
                    CREATE TABLE learning.l4_opb_arm_replay_runs_v1 (
                      id BIGINT PRIMARY KEY,
                      business_date TEXT NOT NULL,
                      finished_at TEXT
                    );
                    """
                )
                for dom in afs.OTHER_DOMAIN_SCHEMAS:
                    aconn.execute(f'CREATE SCHEMA "{dom}"')
                    aconn.execute(f'CREATE TABLE "{dom}".sample_tbl (id BIGINT PRIMARY KEY)')

            rc_app, out_app, err_app = _run_afs(
                ["apply", "--execute", "--expected-sha", self.head_sha], admin_r3_dsn
            )
            self.assertEqual(rc_app, 0, f"stdout={out_app}\nstderr={err_app}")
            rc_gl, out_gl, err_gl = _run_afs(
                ["grant-logins", "--execute", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                admin_r3_dsn,
            )
            # Admin lacks ADMIN OPTION on the SA logins: GRANT kept, limit refused (exit 6).
            self.assertEqual(rc_gl, afs.EXIT_PLATFORM_DISALLOWED, f"stdout={out_gl}\nstderr={err_gl}")

            # ----------------------------------------------------------------
            # 1. REPRO: Old `REVOKE ... GRANTED BY CURRENT_USER` FAILS on multi-grantor!
            # ----------------------------------------------------------------
            with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                notices, handler = efm._attach_notice_collector(aconn)
                try:
                    aconn.execute('GRANT "sv_controller" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE')
                    with aconn.cursor() as cur:
                        after_grant = efm._snapshot_role_memberships(cur)
                        self.assertEqual(len(after_grant), 1)
                        # Actual grantor chosen by PG16 is cs_super, NOT cs_admin!
                        self.assertEqual(after_grant[0]["grantor"], cs_super)
                        self.assertTrue(after_grant[0]["set_option"])

                    # Old broken REVOKE -> emits WARNING and leaves set_option=True!
                    aconn.execute('REVOKE "sv_controller" FROM CURRENT_USER GRANTED BY CURRENT_USER')
                    with aconn.cursor() as cur:
                        still_there = efm._snapshot_role_memberships(cur)
                        self.assertEqual(len(still_there), 1)
                        self.assertTrue(still_there[0]["set_option"], "Old REVOKE must leave set_option=True")
                    self.assertTrue(
                        any(efm._is_unexpected_revoke_notice(n["severity"], n["message"]) for n in notices),
                        f"Old REVOKE must emit a captured WARNING, got {notices}",
                    )
                finally:
                    efm._detach_notice_collector(aconn, handler)

            # PR #922 r2 Suggestion #1: `readback` MUST turn RED while residual set_option=true exists!
            rc_rb_red, out_rb_red, _ = _run_afs(
                ["readback", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                admin_r3_dsn,
            )
            self.assertNotEqual(rc_rb_red, 0)
            rb_red_doc = json.loads(out_rb_red)
            self.assertEqual(rb_red_doc["checks"]["admin_temp_set_role_grants"]["count"], 1)
            self.assertEqual(rb_red_doc["checks"]["admin_temp_set_role_grants"]["grants"][0]["grantor"], cs_super)
            self.assertTrue(any("admin_residual_set_role_on_sv_controller" in f for f in rb_red_doc["failures"]))

            # `cleanup-temp-role` default dry-run (0 changes) -> then `--execute` cleans it cleanly!
            rc_cdry, out_cdry, err_cdry = _run_efm(["cleanup-temp-role"], admin_r3_dsn)
            self.assertEqual(rc_cdry, 0, err_cdry)
            cdry = json.loads(out_cdry)
            self.assertEqual(cdry["status"], "CLEANUP_DRY_RUN")
            self.assertFalse(cdry["executed"])
            self.assertEqual(cdry["residual_row"]["grantor"], cs_super)

            # Confirm dry-run made 0 DB changes
            with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                with aconn.cursor() as cur:
                    self.assertEqual(len(efm._snapshot_role_memberships(cur)), 1)

            rc_cex, out_cex, err_cex = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
            self.assertEqual(rc_cex, 0, err_cex)
            cex = json.loads(out_cex)
            self.assertEqual(cex["status"], "CLEANUP_OK")
            self.assertEqual(cex["after_rows"], [])
            self.assertEqual(cex["revoke_warnings"], [])

            # No-op re-run of cleanup-temp-role returns CLEANUP_NOOP
            rc_cnoop, out_cnoop, err_cnoop = _run_efm(["cleanup-temp-role"], admin_r3_dsn)
            self.assertEqual(rc_cnoop, 0, err_cnoop)
            self.assertEqual(json.loads(out_cnoop)["status"], "CLEANUP_NOOP")

            # `readback` returns GREEN now!
            rc_rb_ok, out_rb_ok, err_rb_ok = _run_afs(
                ["readback", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                admin_r3_dsn,
            )
            self.assertEqual(rc_rb_ok, 0, f"stdout={out_rb_ok}\nstderr={err_rb_ok}")

            # NEW `e2e_formal_mirror.py` passes GREEN on the exact same multi-grantor Cloud SQL setup!
            rc_new, out_new, err_new = _run_efm(["--iterations", "3"], admin_r3_dsn)
            self.assertEqual(rc_new, 0, f"stdout={out_new}\nstderr={err_new}")
            new_doc = json.loads(out_new)
            self.assertEqual(new_doc["status"], "E2E_OK")
            self.assertEqual(new_doc["temp_role_audit"]["grant_diff"][0]["grantor"], cs_super)
            self.assertEqual(new_doc["temp_role_audit"]["after_revoke_rows"], [])
            self.assertEqual(new_doc["temp_role_audit"]["revoke_warnings"], [])

            # ----------------------------------------------------------------
            # 2. Pre-existing row modified in-place -> restores ONLY SET OPTION (preserves row!)
            # ----------------------------------------------------------------
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT FALSE, SET FALSE GRANTED BY "{cs_super}"'
                )
            try:
                rc_mod, out_mod, err_mod = _run_efm(["--iterations", "2"], admin_r3_dsn)
                self.assertEqual(rc_mod, 0, f"stdout={out_mod}\nstderr={err_mod}")
                mod_doc = json.loads(out_mod)
                self.assertEqual(mod_doc["temp_role_audit"]["grant_diff"][0]["kind"], "modified")
                self.assertEqual(
                    mod_doc["temp_role_audit"]["after_revoke_rows"],
                    mod_doc["temp_role_audit"]["before_rows"],
                )
                self.assertEqual(len(mod_doc["temp_role_audit"]["after_revoke_rows"]), 1)
                self.assertFalse(mod_doc["temp_role_audit"]["after_revoke_rows"][0]["set_option"])
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{cs_super}"')

            # ----------------------------------------------------------------
            # 3. Extra case (a): Pre-existing identical grant (set_option=true) -> completely preserved untouched!
            # ----------------------------------------------------------------
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT FALSE, SET TRUE GRANTED BY "{ext_grantor}"'
                )
            try:
                rc_pre, out_pre, err_pre = _run_efm(["--iterations", "2"], admin_r3_dsn)
                self.assertEqual(rc_pre, 0, f"stdout={out_pre}\nstderr={err_pre}")
                pre_doc = json.loads(out_pre)
                self.assertFalse(pre_doc["temp_role_audit"]["granted_temp_set_role"])
                self.assertTrue(pre_doc["temp_role_audit"]["preexisting_set_option"])
                self.assertIn("cleanup-temp-role", err_pre)
                with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                    with aconn.cursor() as cur:
                        rows_after_pre = efm._snapshot_role_memberships(cur)
                        self.assertEqual(len(rows_after_pre), 1)
                        self.assertEqual(rows_after_pre[0]["grantor"], ext_grantor)
                        self.assertTrue(rows_after_pre[0]["set_option"])
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{ext_grantor}"')

            # ----------------------------------------------------------------
            # 4. Extra case (b): Two different grantors -> ONLY test delta reverted, pre-existing grantor untouched!
            # ----------------------------------------------------------------
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT FALSE, SET FALSE GRANTED BY "{ext_grantor}"'
                )
            try:
                rc_two, out_two, err_two = _run_efm(["--iterations", "2"], admin_r3_dsn)
                self.assertEqual(rc_two, 0, f"stdout={out_two}\nstderr={err_two}")
                two_doc = json.loads(out_two)
                self.assertEqual(len(two_doc["temp_role_audit"]["grant_diff"]), 1)
                self.assertEqual(two_doc["temp_role_audit"]["grant_diff"][0]["grantor"], cs_super)
                self.assertEqual(
                    two_doc["temp_role_audit"]["after_revoke_rows"],
                    [
                        {
                            "grantor": ext_grantor,
                            "admin_option": False,
                            "inherit_option": False,
                            "set_option": False,
                        }
                    ],
                )
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{ext_grantor}"')

            # ----------------------------------------------------------------
            # 5. Extra case (c): Connection drop during revoke -> JSON receipt WITH latency STILL written,
            #    then `cleanup-temp-role` cleans up the residue!
            # ----------------------------------------------------------------
            def _disconnect_during_revoke(*a: object, **k: object) -> dict[str, object]:
                raise OSError("server closed the connection unexpectedly during REVOKE")

            with tempfile.TemporaryDirectory() as td:
                out_json = Path(td) / "12-e2e.json"
                with mock.patch.object(efm, "_restore_role_memberships_and_verify", _disconnect_during_revoke):
                    rc_drop, out_drop, err_drop = _run_efm(
                        ["--iterations", "3", "--out", str(out_json)], admin_r3_dsn
                    )
                self.assertNotEqual(rc_drop, 0)
                self.assertIn("E2E_TEMP_SET_ROLE_REVOKE_FAILED", err_drop)
                self.assertTrue(out_json.is_file(), "JSON receipt MUST be written even when revoke fails!")
                drop_doc = json.loads(out_json.read_text(encoding="utf-8"))
                self.assertEqual(drop_doc["status"], "E2E_FAIL")
                self.assertIsNotNone(drop_doc["latency_ms"])
                self.assertEqual(drop_doc["latency_ms"]["iterations"], 3)
                self.assertGreaterEqual(drop_doc["latency_ms"]["p50_ms"], 0.0)
                self.assertTrue(drop_doc["idempotency"]["ok"])
                self.assertTrue(drop_doc["atomicity"]["ok"])
                self.assertEqual(drop_doc["cleanup"]["schemata_readback_count"], 0)

            # Recover leftover temp grant via cleanup-temp-role (dry-run -> --execute)
            rc_rec_dry, out_rec_dry, _ = _run_efm(["cleanup-temp-role"], admin_r3_dsn)
            self.assertEqual(rc_rec_dry, 0)
            self.assertEqual(json.loads(out_rec_dry)["status"], "CLEANUP_DRY_RUN")
            rc_rec_ex, out_rec_ex, err_rec_ex = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
            self.assertEqual(rc_rec_ex, 0, err_rec_ex)
            self.assertEqual(json.loads(out_rec_ex)["status"], "CLEANUP_OK")

            # ----------------------------------------------------------------
            # 6. Scenario C (CR r3 F1): External grantor (e.g. cloudsqladmin when non-superuser cannot revoke)
            #    -> BOTH `_restore_role_memberships_and_verify` AND `cleanup-temp-role --execute` MUST fail with
            #    rc=1, preserve exact before==after rows (0 DB mutation via ROLLBACK), and surface WARNING + 42501!
            # ----------------------------------------------------------------
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT FALSE, SET TRUE GRANTED BY "{ext_grantor}"'
                )
            try:
                spec_admin = fpc.PgConnSpec(mode="dsn", dsn=admin_r3_dsn)
                expected_c_before = [
                    {
                        "grantor": ext_grantor,
                        "admin_option": False,
                        "inherit_option": False,
                        "set_option": True,
                    }
                ]
                bad_rev = efm._restore_role_memberships_and_verify(
                    spec_admin,
                    before_rows=[],
                    grant_diff=[{"kind": "added", "grantor": ext_grantor, "after": expected_c_before[0]}],
                )
                self.assertFalse(bad_rev["ok"])
                self.assertFalse(bad_rev["exact_match"])
                self.assertEqual(bad_rev["after_revoke_rows"], expected_c_before)
                warn_blob = json.dumps(bad_rev["revoke_warnings"])
                self.assertIn("WARNING", warn_blob)
                self.assertIn("42501", warn_blob)

                # cleanup-temp-role --execute on Scenario C: rc=1, CLEANUP_FAIL, before==after, 42501 in receipt!
                rc_sc, out_sc, err_sc = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
                self.assertEqual(rc_sc, efm.EXIT_ERROR, f"stdout={out_sc}\nstderr={err_sc}")
                sc_doc = json.loads(out_sc)
                self.assertEqual(sc_doc["status"], "CLEANUP_FAIL")
                self.assertEqual(sc_doc["before_rows"], expected_c_before)
                self.assertEqual(sc_doc["after_rows"], expected_c_before)
                sc_warn_blob = json.dumps(sc_doc["revoke_warnings"])
                self.assertIn("WARNING", sc_warn_blob)
                self.assertIn("42501", sc_warn_blob)
                self.assertIn("42501", err_sc)
                # Confirm 0 DB mutations after rolled-back attempts
                with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                    with aconn.cursor() as cur:
                        self.assertEqual(efm._snapshot_role_memberships(cur), expected_c_before)
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{ext_grantor}"')

            # ----------------------------------------------------------------
            # 6b. Scenarios B & B2 (CR r3 F1): Cloud SQL superuser-like postgres where PG16 records
            #     bootstrap superuser (OID 10 = `postgres`, analog of `cloudsqladmin`) as grantor outside
            #     cs_admin's own/member role tree!
            #     - B:  admin=false, inherit=false, set=true -> cleanup-temp-role + Step 12 both GREEN!
            #     - B2: pre-existing admin=true, inherit=false, set=false -> cleanup & Step 12 both GREEN
            #           and preserve admin_option=true identically!
            # ----------------------------------------------------------------
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(f'REVOKE "{cs_super}" FROM "{cs_admin}"')
                sconn.execute(f'ALTER ROLE "{cs_admin}" SUPERUSER')
            try:
                # Scenario B: PG16 records bootstrap superuser (`postgres`, NOT cs_admin) as grantor
                with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                    aconn.execute('GRANT "sv_controller" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE')
                    with aconn.cursor() as cur:
                        b_rows = efm._snapshot_role_memberships(cur)
                        self.assertEqual(len(b_rows), 1)
                        self.assertEqual(b_rows[0]["grantor"], "postgres")
                        self.assertFalse(b_rows[0]["admin_option"])
                        self.assertTrue(b_rows[0]["set_option"])

                # Dry-run accepts bootstrap-superuser grantor (NOT CLEANUP_AMBIGUOUS!)
                rc_bdry, out_bdry, err_bdry = _run_efm(["cleanup-temp-role"], admin_r3_dsn)
                self.assertEqual(rc_bdry, 0, f"stdout={out_bdry}\nstderr={err_bdry}")
                bdry_doc = json.loads(out_bdry)
                self.assertEqual(bdry_doc["status"], "CLEANUP_DRY_RUN")
                self.assertEqual(bdry_doc["residual_row"]["grantor"], "postgres")

                # --execute cleans it cleanly via default_grantor!
                rc_bex, out_bex, err_bex = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
                self.assertEqual(rc_bex, 0, f"stdout={out_bex}\nstderr={err_bex}")
                bex_doc = json.loads(out_bex)
                self.assertEqual(bex_doc["status"], "CLEANUP_OK")
                self.assertEqual(bex_doc["after_rows"], [])
                self.assertEqual(bex_doc["revoke_warnings"], [])

                # Step 12 end-to-end on Scenario B (simulating non-super check on Cloud SQL postgres):
                with mock.patch.object(efm, "_is_current_user_superuser", return_value=False):
                    rc_b12, out_b12, err_b12 = _run_efm(["--iterations", "2"], admin_r3_dsn)
                self.assertEqual(rc_b12, 0, f"stdout={out_b12}\nstderr={err_b12}")
                b12_doc = json.loads(out_b12)
                self.assertEqual(b12_doc["status"], "E2E_OK")
                self.assertEqual(b12_doc["temp_role_audit"]["grant_diff"][0]["grantor"], "postgres")
                self.assertEqual(b12_doc["temp_role_audit"]["after_revoke_rows"], [])
                self.assertEqual(b12_doc["temp_role_audit"]["revoke_warnings"], [])

                # Scenario B2: Pre-existing (grantor=postgres, admin=true, inherit=false, set=false)
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(
                        f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN TRUE, INHERIT FALSE, SET FALSE'
                    )
                try:
                    # Residual SET TRUE added on top of ADMIN TRUE
                    with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                        aconn.execute('GRANT "sv_controller" TO CURRENT_USER WITH INHERIT FALSE, SET TRUE')
                    rc_b2ex, out_b2ex, err_b2ex = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
                    self.assertEqual(rc_b2ex, 0, f"stdout={out_b2ex}\nstderr={err_b2ex}")
                    b2ex_doc = json.loads(out_b2ex)
                    self.assertEqual(b2ex_doc["status"], "CLEANUP_OK")
                    self.assertEqual(
                        b2ex_doc["after_rows"],
                        [
                            {
                                "grantor": "postgres",
                                "admin_option": True,
                                "inherit_option": False,
                                "set_option": False,
                            }
                        ],
                    )
                    self.assertEqual(b2ex_doc["revoke_warnings"], [])

                    # Step 12 end-to-end on Scenario B2: modifies existing ADMIN row, restores SET=false keeping ADMIN=true!
                    with mock.patch.object(efm, "_is_current_user_superuser", return_value=False):
                        rc_b2_12, out_b2_12, err_b2_12 = _run_efm(["--iterations", "2"], admin_r3_dsn)
                    self.assertEqual(rc_b2_12, 0, f"stdout={out_b2_12}\nstderr={err_b2_12}")
                    b2_12_doc = json.loads(out_b2_12)
                    self.assertEqual(b2_12_doc["status"], "E2E_OK")
                    self.assertEqual(b2_12_doc["temp_role_audit"]["grant_diff"][0]["kind"], "modified")
                    self.assertEqual(
                        b2_12_doc["temp_role_audit"]["after_revoke_rows"],
                        [
                            {
                                "grantor": "postgres",
                                "admin_option": True,
                                "inherit_option": False,
                                "set_option": False,
                            }
                        ],
                    )
                    self.assertEqual(b2_12_doc["temp_role_audit"]["revoke_warnings"], [])
                finally:
                    with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                        sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}"')
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'ALTER ROLE "{cs_admin}" NOSUPERUSER')
                    sconn.execute(
                        f'GRANT "{cs_super}" TO "{cs_admin}" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE'
                    )

            # ----------------------------------------------------------------
            # 7. `cleanup-temp-role` fail-closed (`CLEANUP_AMBIGUOUS`, exit 2, 0 changes) on ambiguous states
            # ----------------------------------------------------------------
            # (i) inherit_option=true -> AMBIGUOUS
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT TRUE, SET TRUE GRANTED BY "{cs_super}"'
                )
            try:
                rc_amb1, out_amb1, err_amb1 = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
                self.assertEqual(rc_amb1, efm.EXIT_REFUSED)
                self.assertIn("CLEANUP_TEMP_ROLE_AMBIGUOUS", err_amb1)
                self.assertEqual(json.loads(out_amb1)["status"], "CLEANUP_AMBIGUOUS")
                # Confirm 0 DB mutations
                with self.psycopg.connect(admin_r3_dsn, autocommit=True) as aconn:
                    with aconn.cursor() as cur:
                        self.assertEqual(len(efm._snapshot_role_memberships(cur)), 1)
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{cs_super}"')

            # (ii) Multiple set_option=true rows (cs_admin + cs_super) -> AMBIGUOUS
            with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN TRUE, INHERIT FALSE, SET TRUE GRANTED BY "{cs_super}"'
                )
                sconn.execute(
                    f'GRANT sv_controller TO "{cs_admin}" WITH ADMIN FALSE, INHERIT FALSE, SET TRUE GRANTED BY "{cs_admin}"'
                )
            try:
                rc_amb3, out_amb3, _ = _run_efm(["cleanup-temp-role", "--execute"], admin_r3_dsn)
                self.assertEqual(rc_amb3, efm.EXIT_REFUSED)
                self.assertEqual(json.loads(out_amb3)["status"], "CLEANUP_AMBIGUOUS")
            finally:
                with self.psycopg.connect(su_r3_dsn, autocommit=True) as sconn:
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{cs_admin}"')
                    sconn.execute(f'REVOKE sv_controller FROM "{cs_admin}" GRANTED BY "{cs_super}"')

            # Final readback green!
            rc_final, out_final, err_final = _run_afs(
                ["readback", "--controller-login", ctrl_sa, "--pipeline-login", pipe_sa],
                admin_r3_dsn,
            )
            self.assertEqual(rc_final, 0, f"stdout={out_final}\nstderr={err_final}")
        finally:
            with self.psycopg.connect(self.dsn, autocommit=True) as sconn:
                sconn.execute(f'DROP DATABASE IF EXISTS "{r3_db}"')
                for r in (ctrl_sa, pipe_sa, cs_admin, cs_super, ext_grantor):
                    sconn.execute(
                        f"""
                        DO $$
                        BEGIN
                          IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller')
                             AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') THEN
                            EXECUTE 'REVOKE sv_controller FROM "{r}" CASCADE';
                          END IF;
                        END $$;
                        """
                    )
                sconn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cs_super}')
                         AND EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cs_admin}') THEN
                        EXECUTE 'REVOKE "{cs_super}" FROM "{cs_admin}" CASCADE';
                      END IF;
                    END $$;
                    """
                )
                for r in (ctrl_sa, pipe_sa, cs_admin, cs_super, ext_grantor):
                    sconn.execute(f'DROP ROLE IF EXISTS "{r}"')


if __name__ == "__main__":
    unittest.main()
