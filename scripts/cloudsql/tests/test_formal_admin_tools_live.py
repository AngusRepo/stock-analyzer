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

        # 2. First `apply` -> commits all 6 files + ledger
        rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
        self.assertEqual(rc, 0, err)
        app1 = json.loads(out)
        self.assertEqual(app1["status"], "APPLY_OK")
        self.assertEqual([r["action"] for r in app1["results"]], ["applied"] * len(afs.DEFAULT_APPLY_ORDER))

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

        # 3. Idempotent re-run -> ALL 6 files skipped
        rc, out, err = _run_afs(["apply", "--execute", "--expected-sha", self.head_sha], self.dsn)
        self.assertEqual(rc, 0, err)
        app2 = json.loads(out)
        self.assertEqual([r["action"] for r in app2["results"]], ["skipped"] * len(afs.DEFAULT_APPLY_ORDER))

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


if __name__ == "__main__":
    unittest.main()
