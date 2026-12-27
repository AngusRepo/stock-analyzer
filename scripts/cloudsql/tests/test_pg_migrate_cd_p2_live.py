#!/usr/bin/env python3
"""Card #74 (P2): Live PostgreSQL 16 integration tests for P2 prerequisites & PG cutover preflight.

Covers on real PG16 (`CLOUDSQL_TEST_PG_DSN`, fail-closed — NEVER skips):
  1. Live `inspect-destructive`: reads exact table row count, total relation size, dropped tables,
     and live backup/PITR probe receipt.
  2. Live `apply-destructive` with `DROP TABLE`:
     - Refused without `--export-receipt` (`destructive_drop_table_export_receipt_required`).
     - Refused when live PG row count differs from export receipt (`destructive_export_receipt_row_count_mismatch`).
     - Refused when live backup/PITR probe reports PITR disabled (`destructive_pitr_disabled`).
     - Succeeds when live backup/PITR probe passes AND export receipt matches exact live row count ->
       table is dropped AND redacted `export_receipt_json` is persisted in `sv_mirror.applied_sql_v1`!
  3. Live `scripts/deploy_worker_with_provenance.mjs` PG preflight against real PG16 (`psql`):
     - Real `ops` tables + valid partial index `idx_allocator_forecast_active_refs_v1` + 5 active triggers
       + `core.market_risk_quality_v1` + `core.stocks` + `stocks_listing_capture_conflict` trigger -> PASSES!
     - Mutated non-partial index (or extra predicate) -> FAILS CLOSED!
     - Invalid index (`indisvalid = false` via failed `CREATE UNIQUE INDEX CONCURRENTLY`) -> FAILS CLOSED!
     - Missing required trigger -> FAILS CLOSED!
     - Unreachable PG port -> FAILS CLOSED!
"""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import pg_migrate as pm  # noqa: E402

WEEKEND_UTC = dt.datetime(2026, 12, 27, 4, 0, tzinfo=dt.timezone.utc)


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError("FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 P2 tests!")
    fpc.assert_safe_local_test_dsn(dsn)
    return dsn


def _find_psql() -> str:
    for cand in (os.environ.get("PG_PREFLIGHT_PSQL_BIN"), "/opt/homebrew/opt/postgresql@16/bin/psql", shutil.which("psql")):
        if cand and Path(cand).is_file():
            return cand
    raise AssertionError("psql binary required for live PG16 deploy_worker_with_provenance.mjs preflight test")


def _write_mig(mroot: Path, domain: str, name: str, sql: str) -> Path:
    p = mroot / domain / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(sql, encoding="utf-8")
    return p


@pytest.mark.live_pg
class TestPgMigrateCdP2LivePG16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        cls.psql_bin = _find_psql()
        import psycopg  # type: ignore

        cls.psycopg = psycopg
        cls.pg_spec = fpc.PgConnSpec(
            mode="dsn",
            dsn=cls.dsn,
            secrets=tuple(fpc.extract_dsn_secrets_with_user(cls.dsn)),
        )

    def _reset_schemas(self) -> None:
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            for sch in ("sv_mirror", "ops", "core", "market", "paper", "learning"):
                conn.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')
                conn.execute(f'CREATE SCHEMA "{sch}"')

    def test_1_live_drop_table_export_receipt_backup_probe_and_ledger_readback(self) -> None:
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.legacy_debate_old (id BIGINT PRIMARY KEY, note TEXT)")
            conn.execute("INSERT INTO learning.legacy_debate_old VALUES (1, 'a'), (2, 'b'), (3, 'c')")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mig_path = _write_mig(
                mroot,
                "learning",
                "0091_drop_legacy_debate.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"
                "DROP TABLE learning.legacy_debate_old;\n",
            )
            ret_path = root / "retired_domains.json"
            ret_path.write_text('["learning"]\n', encoding="utf-8")

            fresh_end = (WEEKEND_UTC - dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z")
            good_probe_script = root / "probe_ok.py"
            good_probe_script.write_text(
                "import json; print(json.dumps({"
                "'instance': {'state': 'RUNNABLE', 'settings': {'backupConfiguration': {'enabled': True, 'pointInTimeRecoveryEnabled': True}}},"
                f"'backups': [{{'id': 'bk-74', 'status': 'SUCCESSFUL', 'endTime': '{fresh_end}'}}]"
                "}))\n",
                encoding="utf-8",
            )
            bad_pitr_script = root / "probe_no_pitr.py"
            bad_pitr_script.write_text(
                "import json; print(json.dumps({"
                "'instance': {'state': 'RUNNABLE', 'settings': {'backupConfiguration': {'enabled': True, 'pointInTimeRecoveryEnabled': False}}},"
                f"'backups': [{{'id': 'bk-74', 'status': 'SUCCESSFUL', 'endTime': '{fresh_end}'}}]"
                "}))\n",
                encoding="utf-8",
            )

            # 1a. Live inspect-destructive reports exact row_count=3 and verified backup!
            insp = pm.cmd_inspect_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0091_drop_legacy_debate.sql",
                backup_probe_cmd=[sys.executable, str(good_probe_script)],
                migrations_dir=mroot,
                retired_path=ret_path,
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(insp["status"], "INSPECT_DESTRUCTIVE_OK")
            self.assertTrue(insp["requires_export_receipt"])
            self.assertEqual(insp["dropped_tables"], ["learning.legacy_debate_old"])
            self.assertEqual(insp["tables"][0]["row_count"], 3)
            self.assertGreater(insp["tables"][0]["total_bytes"], 0)
            self.assertTrue(insp["backup_pitr"]["pitr_enabled"])

            # 1b. apply-destructive REFUSED when PITR disabled in live probe!
            with self.assertRaises(pm.PgMigrateError) as ctx_pitr:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(bad_pitr_script)],
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_pitr.exception.error_code, "destructive_pitr_disabled")

            # 1c. apply-destructive REFUSED without --export-receipt!
            with self.assertRaises(pm.PgMigrateError) as ctx_no_exp:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(good_probe_script)],
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_no_exp.exception.error_code, "destructive_drop_table_export_receipt_required")

            # 1d. Wrong live row count in receipt -> REFUSED before dropping!
            bad_receipt = root / "bad_receipt.json"
            bad_receipt.write_text(
                json.dumps(
                    {
                        "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                        "migration_file": "pg_migrations/learning/0091_drop_legacy_debate.sql",
                        "migration_sha256": afs.sha256_file(mig_path),
                        "exported_at": fresh_end,
                        "tables": [
                            {
                                "table": "learning.legacy_debate_old",
                                "row_count": 1,
                                "sha256": "c" * 64,
                                "archive_path": "gs://stockvision-archives/pre-drop/legacy_debate_old.parquet",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(pm.PgMigrateError) as ctx_cnt:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(good_probe_script)],
                    export_receipt_path=bad_receipt,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_cnt.exception.error_code, "destructive_export_receipt_row_count_mismatch")

            # 1e. Exact live row_count=3 receipt + valid live backup/PITR probe -> SUCCEEDS & persists receipt in ledger!
            good_receipt = root / "good_receipt.json"
            good_receipt.write_text(
                json.dumps(
                    {
                        "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                        "migration_file": "pg_migrations/learning/0091_drop_legacy_debate.sql",
                        "migration_sha256": afs.sha256_file(mig_path),
                        "exported_at": fresh_end,
                        "tables": [
                            {
                                "table": "learning.legacy_debate_old",
                                "row_count": 3,
                                "sha256": "d" * 64,
                                "archive_path": "gs://stockvision-archives/pre-drop/legacy_debate_old.parquet",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            res = pm.cmd_apply_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0091_drop_legacy_debate.sql",
                execute=True,
                confirm_destructive=True,
                backup_probe_cmd=[sys.executable, str(good_probe_script)],
                export_receipt_path=good_receipt,
                migrations_dir=mroot,
                retired_path=ret_path,
                git_sha="abcdef1234567890",
                run_id="gh-74p2-1:wei-go-20261227-drop-test",
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(res["status"], "APPLY_DESTRUCTIVE_OK")
            self.assertTrue(res["result"]["export_receipt_recorded"])

            with self.psycopg.connect(self.dsn) as conn:
                still_exists = conn.execute(
                    "SELECT to_regclass('learning.legacy_debate_old')"
                ).fetchone()[0]
                self.assertIsNone(still_exists)
                row = conn.execute(
                    "SELECT status, export_receipt_json FROM sv_mirror.applied_sql_v1 "
                    "WHERE filename = 'pg_migrations/learning/0091_drop_legacy_debate.sql'"
                ).fetchone()
                self.assertEqual(row[0], "applied")
                stored = json.loads(row[1])
                self.assertEqual(stored["tables"][0]["row_count"], 3)
                self.assertEqual(stored["tables"][0]["sha256"], "d" * 64)

    def test_2_live_deploy_worker_pg_preflight_real_pg16_and_mutations(self) -> None:
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(
                """
                CREATE TABLE ops.scheduler_execution_tickets_v1 (ticket_id TEXT PRIMARY KEY);
                CREATE TABLE ops.artifact_deletion_claims_v1 (
                  artifact_id TEXT PRIMARY KEY,
                  owner_id TEXT,
                  lease_until TEXT,
                  next_attempt_at TEXT,
                  status TEXT
                );
                CREATE TABLE ops.artifact_hard_references (
                  owner_id TEXT,
                  artifact_id TEXT,
                  owner_type TEXT,
                  active INTEGER
                );
                CREATE INDEX idx_allocator_forecast_active_refs_v1
                  ON ops.artifact_hard_references (owner_id, artifact_id)
                  WHERE owner_type = 'allocator_ev_forecast_run' AND active = 1;

                CREATE OR REPLACE FUNCTION ops.noop_trg() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RETURN NEW; END $$;
                CREATE TRIGGER artifact_delete_identity_frozen_v1 BEFORE UPDATE ON ops.artifact_deletion_claims_v1
                  FOR EACH ROW EXECUTE FUNCTION ops.noop_trg();
                CREATE TRIGGER artifact_delete_claim_no_delete_v1 BEFORE DELETE ON ops.artifact_deletion_claims_v1
                  FOR EACH ROW EXECUTE FUNCTION ops.noop_trg();
                CREATE TRIGGER artifact_delete_claim_no_replace_v1 BEFORE INSERT ON ops.artifact_deletion_claims_v1
                  FOR EACH ROW EXECUTE FUNCTION ops.noop_trg();
                CREATE TRIGGER artifact_delete_new_reference_v1 BEFORE INSERT ON ops.artifact_hard_references
                  FOR EACH ROW EXECUTE FUNCTION ops.noop_trg();
                CREATE TRIGGER artifact_delete_reactivate_reference_v1 BEFORE UPDATE ON ops.artifact_hard_references
                  FOR EACH ROW EXECUTE FUNCTION ops.noop_trg();

                CREATE TABLE core.market_risk_quality_v1 (
                  date TEXT PRIMARY KEY,
                  schema_version TEXT,
                  status TEXT,
                  known_score DOUBLE PRECISION,
                  upper_score DOUBLE PRECISION,
                  json TEXT,
                  checksum TEXT
                );
                CREATE TABLE core.stocks (symbol TEXT PRIMARY KEY);
                CREATE OR REPLACE FUNCTION core.noop_trg() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RETURN NEW; END $$;
                CREATE TRIGGER stocks_listing_capture_conflict BEFORE INSERT ON core.stocks
                  FOR EACH ROW EXECUTE FUNCTION core.noop_trg();
                """
            )

        def run_node_pg_preflight(domains_csv: str, dsn_override: str | None = None) -> subprocess.CompletedProcess[str]:
            env = os.environ.copy()
            env["PG_PREFLIGHT_DSN"] = self.dsn if dsn_override is None else dsn_override
            env["PG_PREFLIGHT_PSQL_BIN"] = self.psql_bin
            code = (
                "import { spawnSync } from 'node:child_process';\n"
                "import { verifyPgDomainPreflight } from './scripts/deploy_worker_with_provenance.mjs';\n"
                "import { runPgPreflightQuery } from './scripts/worker_deploy_preflight.mjs';\n"
                "const run = (cmd, args, opts = {}) => {\n"
                "  const r = spawnSync(cmd, args, { encoding: 'utf8', env: opts.env ?? process.env, timeout: opts.timeoutMs });\n"
                "  if (r.error) throw r.error;\n"
                "  if (r.status !== 0) throw new Error(`${cmd} exited ${r.status}: ${r.stderr}`);\n"
                "  return String(r.stdout ?? '').trim();\n"
                "};\n"
                f"for (const dom of {json.dumps(domains_csv.split(','))}) {{\n"
                "  verifyPgDomainPreflight(dom, { runPgQuery: (sql) => runPgPreflightQuery(run, sql) });\n"
                "}\n"
                "console.log('PG_PREFLIGHT_PASS');\n"
            )
            return subprocess.run(
                ["node", "--input-type=module", "-e", code],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )

        # 2a. Valid ops + core schema, partial index, and triggers -> PASS!
        p_ok = run_node_pg_preflight("ops,core")
        self.assertEqual(p_ok.returncode, 0, p_ok.stderr)
        self.assertIn("PG_PREFLIGHT_PASS", p_ok.stdout)

        # 2b. Unreachable PG -> FAIL CLOSED!
        p_down = run_node_pg_preflight("ops", dsn_override="postgresql://127.0.0.1:59998/sv_test_down")
        self.assertNotEqual(p_down.returncode, 0)
        self.assertNotIn("59998", p_down.stderr)  # DSN redacted!

        # 2c. Mutate partial index to non-partial -> FAIL CLOSED!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("DROP INDEX ops.idx_allocator_forecast_active_refs_v1")
            conn.execute("CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references (owner_id, artifact_id)")
        p_bad_idx = run_node_pg_preflight("ops")
        self.assertNotEqual(p_bad_idx.returncode, 0)
        self.assertIn("allocator forecast Ops0021 partial index", p_bad_idx.stderr)

        # Restore valid partial index, then drop one required trigger -> FAIL CLOSED!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("DROP INDEX ops.idx_allocator_forecast_active_refs_v1")
            conn.execute(
                "CREATE INDEX idx_allocator_forecast_active_refs_v1 "
                "ON ops.artifact_hard_references (owner_id, artifact_id) "
                "WHERE owner_type = 'allocator_ev_forecast_run' AND active = 1"
            )
            conn.execute("DROP TRIGGER artifact_delete_claim_no_delete_v1 ON ops.artifact_deletion_claims_v1")
        p_bad_trg = run_node_pg_preflight("ops")
        self.assertNotEqual(p_bad_trg.returncode, 0)
        self.assertIn("artifact_delete_claim_no_delete_v1", p_bad_trg.stderr)

        # 2d. Restore trigger, create a real PG16 invalid index (indisvalid=false) -> FAIL CLOSED!
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(
                "CREATE TRIGGER artifact_delete_claim_no_delete_v1 BEFORE DELETE ON ops.artifact_deletion_claims_v1 "
                "FOR EACH ROW EXECUTE FUNCTION ops.noop_trg()"
            )
            conn.execute("CREATE TABLE ops.dup_probe (k TEXT)")
            conn.execute("INSERT INTO ops.dup_probe VALUES ('x'), ('x')")
            try:
                conn.execute("CREATE UNIQUE INDEX CONCURRENTLY idx_ops_broken_invalid ON ops.dup_probe (k)")
            except Exception:
                pass
        p_inv = run_node_pg_preflight("ops")
        self.assertNotEqual(p_inv.returncode, 0)
        self.assertIn("idx_ops_broken_invalid", p_inv.stderr)


if __name__ == "__main__":
    unittest.main()
