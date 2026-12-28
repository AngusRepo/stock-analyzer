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
import hashlib
import json
import os
from pathlib import Path
import shutil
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
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            inv_path = root / "scripts" / "cloudsql" / "all_sql_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            # Commit 1 (stale live service): worker still references learning.legacy_debate_old
            inv_path.write_text(
                json.dumps(
                    {
                        "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                        "statements": [
                            {"file": "worker/src/routes/debate.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["legacy_debate_old"]},
                            {"file": "worker/src/monitoring/ops.ts", "runtime": "monitoring_worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                            {"file": "ml-controller/services/repo.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v1-stale"], check=True)
            sha_stale = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()

            # Commit 2 (clean live services): none of worker/monitoring/controller reference legacy_debate_old
            inv_path.write_text(
                json.dumps(
                    {
                        "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                        "statements": [
                            {"file": "worker/src/routes/health.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                            {"file": "worker/src/monitoring/ops.ts", "runtime": "monitoring_worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                            {"file": "ml-controller/services/repo.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "v2-clean"], check=True)
            sha_clean = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            clean_live_versions = {"worker": sha_clean, "monitoring": sha_clean, "controller": sha_clean, "gateway": sha_clean}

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

            archive_file = root / "legacy_debate_old.parquet"
            archive_file.write_bytes(b"parquet-3-rows-exported-bytes")
            archive_size = archive_file.stat().st_size
            archive_sha = hashlib.sha256(archive_file.read_bytes()).hexdigest()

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

            # 1a-0. Live inspect-destructive BLOCKS if any live service still uses the dropped table!
            with self.assertRaises(pm.PgMigrateError) as ctx_live_in_use:
                pm.cmd_inspect_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    backup_probe_cmd=[sys.executable, str(good_probe_script)],
                    live_service_versions={"worker": sha_stale, "monitoring": sha_clean, "controller": sha_clean, "gateway": sha_clean},
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_live_in_use.exception.error_code, "destructive_table_still_in_use_live")

            # 1a. Live inspect-destructive reports exact row_count=3, clean live services, and verified backup!
            insp = pm.cmd_inspect_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0091_drop_legacy_debate.sql",
                backup_probe_cmd=[sys.executable, str(good_probe_script)],
                live_service_versions=clean_live_versions,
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
            self.assertTrue(insp["live_services"]["verified"])

            # 1b. apply-destructive REFUSED when PITR disabled in live probe!
            with self.assertRaises(pm.PgMigrateError) as ctx_pitr:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(bad_pitr_script)],
                    live_service_versions=clean_live_versions,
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
                    live_service_versions=clean_live_versions,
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
                                "size_bytes": archive_size,
                                "sha256": archive_sha,
                                "archive_path": f"file://{archive_file}",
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
                    live_service_versions=clean_live_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_cnt.exception.error_code, "destructive_export_receipt_row_count_mismatch")

            # 1d-2. Tampered archive sha256 -> REFUSED before dropping!
            bad_sha_receipt = root / "bad_sha_receipt.json"
            bad_sha_receipt.write_text(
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
                                "size_bytes": archive_size,
                                "sha256": "e" * 64,
                                "archive_path": f"file://{archive_file}",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(pm.PgMigrateError) as ctx_sha:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(good_probe_script)],
                    export_receipt_path=bad_sha_receipt,
                    live_service_versions=clean_live_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_sha.exception.error_code, "destructive_export_archive_sha256_mismatch")

            # 1e. Exact live row_count=3 + real archive size/sha256 + clean live services + backup/PITR -> SUCCEEDS!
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
                                "size_bytes": archive_size,
                                "sha256": archive_sha,
                                "archive_path": f"file://{archive_file}",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            # 1e-0. A row written while the archive is being checked -> REFUSED, table and new row both kept!
            def _writes_a_row(_table: str, _path: str) -> dict[str, object]:
                with self.psycopg.connect(self.dsn, autocommit=True) as other:
                    other.execute("INSERT INTO learning.legacy_debate_old VALUES (4, 'late')")
                return {"exists": True, "size_bytes": archive_size, "sha256": archive_sha}

            with self.assertRaises(pm.PgMigrateError) as ctx_late:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0091_drop_legacy_debate.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(good_probe_script)],
                    export_receipt_path=good_receipt,
                    archive_verifier=_writes_a_row,
                    live_service_versions=clean_live_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    git_sha=sha_clean,
                    run_id="gh-74p2-1:wei-go-20261227-drop-test",
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_late.exception.error_code, "destructive_row_count_changed")
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM learning.legacy_debate_old").fetchone()[0], 4)
                conn.execute("DELETE FROM learning.legacy_debate_old WHERE id = 4")

            res = pm.cmd_apply_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0091_drop_legacy_debate.sql",
                execute=True,
                confirm_destructive=True,
                backup_probe_cmd=[sys.executable, str(good_probe_script)],
                export_receipt_path=good_receipt,
                live_service_versions=clean_live_versions,
                migrations_dir=mroot,
                retired_path=ret_path,
                git_sha=sha_clean,
                run_id="gh-74p2-1:wei-go-20261227-drop-test",
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(res["status"], "APPLY_DESTRUCTIVE_OK")
            self.assertTrue(res["result"]["export_receipt_recorded"])
            self.assertTrue(res["live_services"]["verified"])
            self.assertTrue(res["export_receipt"]["tables"][0]["archive_verified"])
            self.assertNotIn("file://", json.dumps(res), "the public log must not leak archive paths")
            self.assertNotIn("gs://", json.dumps(res), "the public log must not name the archive bucket")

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
                self.assertEqual(stored["tables"][0]["size_bytes"], archive_size)
                self.assertEqual(stored["tables"][0]["sha256"], archive_sha)
                self.assertTrue(stored["tables"][0]["archive_verified"])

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

    def test_3_concurrent_push_and_deploy_call_share_advisory_lock_wait_cleanly(self) -> None:
        """SA 12/28 #6: direct push run and deploy workflow_call run share the same PG advisory lock;
        the second runner waits cleanly (even across a tx=off running state) and exits 0 with 0 errors."""
        self._reset_schemas()
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            _write_mig(
                mroot,
                "learning",
                "0001_add_tbl.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=on\n"
                "CREATE TABLE learning.sa6_concurrent (id BIGINT PRIMARY KEY, val TEXT);\n",
            )
            _write_mig(
                mroot,
                "learning",
                "0002_add_idx.sql",
                "-- pg-migrate: kind=additive\n-- pg-migrate: tx=off\n"
                "-- pg-migrate: after=learning/0001_add_tbl.sql\n"
                "CREATE INDEX CONCURRENTLY idx_sa6_val ON learning.sa6_concurrent (val);\n",
            )

            # Hold the exact same PG advisory lock on a separate connection to simulate Runner 1 (push)
            # already running while Runner 2 (deploy workflow_call) arrives and waits.
            holder = self.psycopg.connect(self.dsn, autocommit=True)
            try:
                got = holder.execute("SELECT pg_try_advisory_lock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,)).fetchone()[0]
                self.assertTrue(got)

                # Start Runner 2 in background — it must wait on the advisory lock (not fail!)
                results: dict[str, object] = {}

                def _runner2() -> None:
                    try:
                        results["r2"] = pm.cmd_apply(
                            self.pg_spec,
                            repo_root=root,
                            migrations_dir=mroot,
                            now_utc=WEEKEND_UTC,
                            advisory_wait_sec=15.0,
                            advisory_poll_sec=0.05,
                        )
                    except Exception as exc:
                        results["err"] = exc

                t2 = threading.Thread(target=_runner2, daemon=True)
                t2.start()
                time.sleep(0.25)
                self.assertTrue(t2.is_alive(), "Runner 2 MUST still be waiting while Runner 1 holds the lock")

                # Runner 1 releases lock and applies via normal cmd_apply, then Runner 2 finishes cleanly!
                holder.execute("SELECT pg_advisory_unlock(%s)", (pm.PG_MIGRATE_ADVISORY_LOCK_KEY,))
                r1 = pm.cmd_apply(
                    self.pg_spec,
                    repo_root=root,
                    migrations_dir=mroot,
                    now_utc=WEEKEND_UTC,
                    advisory_wait_sec=15.0,
                    advisory_poll_sec=0.05,
                )
                t2.join(timeout=15.0)
                self.assertFalse(t2.is_alive())
                self.assertNotIn("err", results, f"Runner 2 must NOT error: {results.get('err')}")
                r2 = results["r2"]
                self.assertEqual(r1["status"], "APPLY_OK")
                self.assertEqual(r2["status"], "APPLY_OK")
                # Exactly one runner applied the 2 migrations; the other waited and applied 0!
                self.assertEqual(sorted([r1["applied_count"], r2["applied_count"]]), [0, 2])
            finally:
                holder.close()

    def test_4_three_runs_of_one_merge_fit_a_two_connection_login(self) -> None:
        """Push + cloudflare + controller start together, but the CD login has CONNECTION LIMIT 2 (SPEC §4)."""
        self._reset_schemas()
        login = "sv_test_two_slots"
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute(f"DROP ROLE IF EXISTS {login}")
            conn.execute(f"CREATE ROLE {login} LOGIN CONNECTION LIMIT 2")
            db = conn.execute("SELECT current_database()").fetchone()[0]
            conn.execute(f'GRANT CONNECT ON DATABASE "{db}" TO {login}')
        spec = fpc.PgConnSpec(mode="dsn", dsn=self.psycopg.conninfo.make_conninfo(self.dsn, user=login))
        busy = [spec.open_connection(autocommit=True) for _ in range(2)]
        try:
            with self.assertRaises(pm.PgMigrateError) as ctx:
                pm._open_conn_fail_closed(spec, autocommit=True, slot_wait_sec=0.2, slot_poll_sec=0.05)
            self.assertEqual(ctx.exception.error_code, "pg_unreachable")
            threading.Timer(0.5, busy[0].close).start()
            pm._open_conn_fail_closed(spec, autocommit=True, slot_wait_sec=15.0, slot_poll_sec=0.05).close()
        finally:
            for c in busy:
                c.close()
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '{login}'")
                conn.execute(f'REVOKE CONNECT ON DATABASE "{db}" FROM {login}')
                conn.execute(f"DROP ROLE {login}")

    def test_5_drop_table_blocked_by_pg_function_or_trigger_body_referencing_table(self) -> None:
        """SA 12/28 #3: live PG16 inspect-destructive and apply-destructive MUST scan pg_get_functiondef
        and pg_get_triggerdef and block dropping a table referenced by any database function or trigger body."""
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE learning.legacy_fn_target (id BIGINT PRIMARY KEY, note TEXT)")
            conn.execute("INSERT INTO learning.legacy_fn_target VALUES (1, 'a'), (2, 'b')")
            conn.execute("CREATE TABLE learning.other_events (id BIGINT PRIMARY KEY, payload TEXT)")
            # A self-attached generic guard trigger whose body does NOT mention legacy_fn_target must not false-block.
            conn.execute(
                """
                CREATE OR REPLACE FUNCTION learning.generic_append_only_guard() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                  RAISE EXCEPTION 'append only';
                END $$;
                CREATE TRIGGER legacy_fn_target_no_update BEFORE UPDATE ON learning.legacy_fn_target
                  FOR EACH ROW EXECUTE FUNCTION learning.generic_append_only_guard();
                """
            )
            # Standalone function whose body queries learning.legacy_fn_target (PG does not track this in pg_depend!).
            conn.execute(
                """
                CREATE OR REPLACE FUNCTION learning.read_legacy_fn() RETURNS BIGINT
                LANGUAGE plpgsql AS $$
                DECLARE
                  c BIGINT;
                BEGIN
                  SELECT COUNT(*) INTO c FROM learning.legacy_fn_target;
                  RETURN c;
                END $$;
                """
            )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            inv_path = root / "scripts" / "cloudsql" / "all_sql_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            inv_path.write_text(
                json.dumps(
                    {
                        "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                        "statements": [
                            {"file": "worker/src/routes/health.ts", "runtime": "worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                            {"file": "worker/src/monitoring/ops.ts", "runtime": "monitoring_worker", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                            {"file": "ml-controller/services/repo.py", "runtime": "controller", "domain": "learning", "domains": ["learning"], "tables": ["active_tbl"]},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "clean-services"], check=True)
            sha_clean = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            clean_versions = {"worker": sha_clean, "monitoring": sha_clean, "controller": sha_clean, "gateway": sha_clean}

            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mig_path = _write_mig(
                mroot,
                "learning",
                "0092_drop_legacy_fn_target.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\n"
                "DROP TABLE learning.legacy_fn_target;\n",
            )
            ret_path = root / "retired_domains.json"
            ret_path.write_text('["learning"]\n', encoding="utf-8")

            archive_file = root / "legacy_fn_target.parquet"
            archive_file.write_bytes(b"parquet-2-rows-fn-test")
            archive_size = archive_file.stat().st_size
            archive_sha = hashlib.sha256(archive_file.read_bytes()).hexdigest()
            fresh_end = (WEEKEND_UTC - dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z")
            probe_script = root / "probe_ok.py"
            probe_script.write_text(
                "import json; print(json.dumps({"
                "'instance': {'state': 'RUNNABLE', 'settings': {'backupConfiguration': {'enabled': True, 'pointInTimeRecoveryEnabled': True}}},"
                f"'backups': [{{'id': 'bk-74-fn', 'status': 'SUCCESSFUL', 'endTime': '{fresh_end}'}}]"
                "}))\n",
                encoding="utf-8",
            )
            receipt_path = root / "receipt.json"
            receipt_path.write_text(
                json.dumps(
                    {
                        "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                        "migration_file": "pg_migrations/learning/0092_drop_legacy_fn_target.sql",
                        "migration_sha256": afs.sha256_file(mig_path),
                        "exported_at": fresh_end,
                        "tables": [
                            {
                                "table": "learning.legacy_fn_target",
                                "row_count": 2,
                                "size_bytes": archive_size,
                                "sha256": archive_sha,
                                "archive_path": f"file://{archive_file}",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            # 5a. Function body references dropped table -> BOTH inspect-destructive and apply-destructive REFUSE!
            with self.assertRaises(pm.PgMigrateError) as ctx_insp_fn:
                pm.cmd_inspect_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0092_drop_legacy_fn_target.sql",
                    backup_probe_cmd=[sys.executable, str(probe_script)],
                    export_receipt_path=receipt_path,
                    live_service_versions=clean_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_insp_fn.exception.error_code, "destructive_db_function_refs_dropped_table")
            self.assertIn("learning.read_legacy_fn()", str(ctx_insp_fn.exception))

            with self.assertRaises(pm.PgMigrateError) as ctx_apply_fn:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0092_drop_legacy_fn_target.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(probe_script)],
                    export_receipt_path=receipt_path,
                    live_service_versions=clean_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    git_sha=sha_clean,
                    run_id="gh-74p2-fn:wei-go-20261228-fn-test",
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_apply_fn.exception.error_code, "destructive_db_function_refs_dropped_table")
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM learning.legacy_fn_target").fetchone()[0], 2)

            # 5b. Drop standalone function, attach a trigger function on another table referencing legacy_fn_target -> REFUSED!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP FUNCTION learning.read_legacy_fn()")
                conn.execute(
                    """
                    CREATE OR REPLACE FUNCTION learning.audit_to_legacy_fn() RETURNS trigger
                    LANGUAGE plpgsql AS $$
                    BEGIN
                      INSERT INTO learning.legacy_fn_target (id, note) VALUES (NEW.id, NEW.payload);
                      RETURN NEW;
                    END $$;
                    CREATE TRIGGER trg_audit_other AFTER INSERT ON learning.other_events
                      FOR EACH ROW EXECUTE FUNCTION learning.audit_to_legacy_fn();
                    """
                )

            with self.assertRaises(pm.PgMigrateError) as ctx_trg:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="learning/0092_drop_legacy_fn_target.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(probe_script)],
                    export_receipt_path=receipt_path,
                    live_service_versions=clean_versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    git_sha=sha_clean,
                    run_id="gh-74p2-fn:wei-go-20261228-trg-test",
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_trg.exception.error_code, "destructive_db_function_refs_dropped_table")
            self.assertIn("learning.audit_to_legacy_fn()", str(ctx_trg.exception))
            self.assertIn("trg_audit_other", str(ctx_trg.exception))
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM learning.legacy_fn_target").fetchone()[0], 2)

            # 5c. Drop trigger + trigger function -> self-attached generic guard does NOT false-block; apply-destructive SUCCEEDS!
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute("DROP TRIGGER trg_audit_other ON learning.other_events")
                conn.execute("DROP FUNCTION learning.audit_to_legacy_fn()")

            real_scan = pm.verify_db_functions_and_triggers_not_using_dropped_tables
            patcher = mock.patch.object(pm, real_scan.__name__, wraps=real_scan)
            scan = patcher.start()
            self.addCleanup(patcher.stop)
            res = pm.cmd_apply_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="learning/0092_drop_legacy_fn_target.sql",
                execute=True,
                confirm_destructive=True,
                backup_probe_cmd=[sys.executable, str(probe_script)],
                export_receipt_path=receipt_path,
                live_service_versions=clean_versions,
                migrations_dir=mroot,
                retired_path=ret_path,
                git_sha=sha_clean,
                run_id="gh-74p2-fn:wei-go-20261228-ok-test",
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(res["status"], "APPLY_DESTRUCTIVE_OK")
            self.assertTrue(res["db_functions_triggers"]["verified"])
            self.assertEqual(scan.call_count, 2)  # before the export check, and again in the transaction that drops
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertIsNone(conn.execute("SELECT to_regclass('learning.legacy_fn_target')").fetchone()[0])

    def test_6_live_drop_table_source_fulltext_ack_persisted_in_ledger(self) -> None:
        """SA 12/28 #2 live PG16 end-to-end: clean manifest + unindexed source hit blocks apply-destructive,
        and valid receipt acknowledged_source_refs allows drop and is persisted in sv_mirror.applied_sql_v1."""
        self._reset_schemas()
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE paper.legacy_sizing_gap (id BIGINT PRIMARY KEY)")
            conn.execute("INSERT INTO paper.legacy_sizing_gap VALUES (1)")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t", "-c", "commit.gpgsign=false"]
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            inv_path = root / "scripts" / "cloudsql" / "all_sql_inventory.json"
            inv_path.parent.mkdir(parents=True, exist_ok=True)
            inv_path.write_text(
                json.dumps(
                    {
                        "schema_version": "stockvision-cloudsql-p0-all-sql-inventory-v2",
                        "statements": [
                            {"file": "worker/src/routes/health.ts", "runtime": "worker", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                            {"file": "worker/src/monitoring/ops.ts", "runtime": "monitoring_worker", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                            {"file": "ml-controller/services/repo.py", "runtime": "controller", "domain": "paper", "domains": ["paper"], "tables": ["active_tbl"]},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            src_file = root / "worker" / "src" / "lib" / "legacyComment.ts"
            src_file.parent.mkdir(parents=True, exist_ok=True)
            src_file.write_text("// line 1\n// historical note: legacy_sizing_gap was removed\n", encoding="utf-8")
            ft_file = root / "freqtrade" / "scripts" / "check_sizing_gap.py"
            ft_file.parent.mkdir(parents=True, exist_ok=True)
            ft_file.write_text("# offline note about legacy_sizing_gap\n", encoding="utf-8")
            subprocess.run([*git, "add", "-A"], check=True)
            subprocess.run([*git, "commit", "-qm", "clean-manifest-comment-hit"], check=True)
            sha = subprocess.run([*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            versions = {"worker": sha, "monitoring": sha, "controller": sha, "gateway": sha}

            mroot = root / "scripts" / "cloudsql" / "pg_migrations"
            mig_path = _write_mig(
                mroot,
                "paper",
                "0093_drop_legacy_sizing_gap.sql",
                "-- pg-migrate: kind=destructive\n-- pg-migrate: tx=on\nDROP TABLE paper.legacy_sizing_gap;\n",
            )
            ret_path = root / "retired_domains.json"
            ret_path.write_text('["paper"]\n', encoding="utf-8")

            archive_file = root / "legacy_sizing_gap.parquet"
            archive_file.write_bytes(b"parquet-1-row")
            archive_size = archive_file.stat().st_size
            archive_sha = hashlib.sha256(archive_file.read_bytes()).hexdigest()
            fresh_end = (WEEKEND_UTC - dt.timedelta(hours=1)).isoformat().replace("+00:00", "Z")
            probe_script = root / "probe_ok.py"
            probe_script.write_text(
                "import json; print(json.dumps({"
                "'instance': {'state': 'RUNNABLE', 'settings': {'backupConfiguration': {'enabled': True, 'pointInTimeRecoveryEnabled': True}}},"
                f"'backups': [{{'id': 'bk-74-s2', 'status': 'SUCCESSFUL', 'endTime': '{fresh_end}'}}]"
                "}))\n",
                encoding="utf-8",
            )
            base_receipt = {
                "schema_version": pm.EXPORT_RECEIPT_SCHEMA_VERSION,
                "migration_file": "pg_migrations/paper/0093_drop_legacy_sizing_gap.sql",
                "migration_sha256": afs.sha256_file(mig_path),
                "exported_at": fresh_end,
                "tables": [
                    {
                        "table": "paper.legacy_sizing_gap",
                        "row_count": 1,
                        "size_bytes": archive_size,
                        "sha256": archive_sha,
                        "archive_path": f"file://{archive_file}",
                    }
                ],
            }
            no_ack_receipt = root / "no_ack.json"
            no_ack_receipt.write_text(json.dumps(base_receipt), encoding="utf-8")

            # Without acknowledged_source_refs -> REFUSED and table stays!
            with self.assertRaises(pm.PgMigrateError) as ctx_no_ack:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="paper/0093_drop_legacy_sizing_gap.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(probe_script)],
                    export_receipt_path=no_ack_receipt,
                    live_service_versions=versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    git_sha=sha,
                    run_id="gh-74p2-s2:wei-go-20261228-noack",
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_no_ack.exception.error_code, "destructive_table_source_ref_found")
            self.assertIn("worker/src/lib/legacyComment.ts:2", str(ctx_no_ack.exception))
            self.assertIn("freqtrade/scripts/check_sizing_gap.py:1", str(ctx_no_ack.exception))

            # Receipt with acknowledged_source_refs omitting required `commit` -> REFUSED and table stays!
            no_commit_receipt = root / "no_commit_ack.json"
            no_commit_receipt.write_text(
                json.dumps(
                    {
                        **base_receipt,
                        "acknowledged_source_refs": [
                            {
                                "file": "worker/src/lib/legacyComment.ts",
                                "line": 2,
                                "reason": "missing commit must fail",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            with self.assertRaises(pm.PgMigrateError) as ctx_no_commit:
                pm.cmd_apply_destructive(
                    self.pg_spec,
                    repo_root=root,
                    target_file="paper/0093_drop_legacy_sizing_gap.sql",
                    execute=True,
                    confirm_destructive=True,
                    backup_probe_cmd=[sys.executable, str(probe_script)],
                    export_receipt_path=no_commit_receipt,
                    live_service_versions=versions,
                    migrations_dir=mroot,
                    retired_path=ret_path,
                    git_sha=sha,
                    run_id="gh-74p2-s2:wei-go-20261228-nocommit",
                    now_utc=WEEKEND_UTC,
                )
            self.assertEqual(ctx_no_commit.exception.error_code, "destructive_export_receipt_invalid_source_ref_ack")

            # With acknowledged_source_refs (including required `commit`) in receipt -> SUCCEEDS and persists ack in ledger!
            ack_receipt = root / "ack.json"
            ack_receipt.write_text(
                json.dumps(
                    {
                        **base_receipt,
                        "acknowledged_source_refs": [
                            {
                                "file": "worker/src/lib/legacyComment.ts",
                                "line": 2,
                                "commit": sha,
                                "reason": "historical comment only, no SQL query",
                            },
                            {
                                "file": "freqtrade/scripts/check_sizing_gap.py",
                                "line": 1,
                                "commit": sha,
                                "reason": "offline backtest comment only",
                            },
                        ],
                    }
                ),
                encoding="utf-8",
            )
            res = pm.cmd_apply_destructive(
                self.pg_spec,
                repo_root=root,
                target_file="paper/0093_drop_legacy_sizing_gap.sql",
                execute=True,
                confirm_destructive=True,
                backup_probe_cmd=[sys.executable, str(probe_script)],
                export_receipt_path=ack_receipt,
                live_service_versions=versions,
                migrations_dir=mroot,
                retired_path=ret_path,
                git_sha=sha,
                run_id="gh-74p2-s2:wei-go-20261228-ack",
                now_utc=WEEKEND_UTC,
            )
            self.assertEqual(res["status"], "APPLY_DESTRUCTIVE_OK")
            self.assertEqual(res["live_services"]["source_search"]["acknowledged_count"], 2)
            with self.psycopg.connect(self.dsn, autocommit=True) as conn:
                self.assertIsNone(conn.execute("SELECT to_regclass('paper.legacy_sizing_gap')").fetchone()[0])
                stored = json.loads(
                    conn.execute(
                        "SELECT export_receipt_json FROM sv_mirror.applied_sql_v1 "
                        "WHERE filename = 'pg_migrations/paper/0093_drop_legacy_sizing_gap.sql'"
                    ).fetchone()[0]
                )
                self.assertEqual(
                    stored["acknowledged_source_refs"],
                    [
                        {
                            "file": "worker/src/lib/legacyComment.ts",
                            "line": 2,
                            "commit": sha,
                            "reason": "historical comment only, no SQL query",
                        },
                        {
                            "file": "freqtrade/scripts/check_sizing_gap.py",
                            "line": 1,
                            "commit": sha,
                            "reason": "offline backtest comment only",
                        },
                    ],
                )

    def test_7_scan_covers_pg_prefixed_schemas_escaped_names_and_partitions(self) -> None:
        self._reset_schemas()
        scan = pm.verify_db_functions_and_triggers_not_using_dropped_tables
        with self.psycopg.connect(self.dsn, autocommit=True) as conn, conn.cursor() as cur:
            cur.execute('DROP SCHEMA IF EXISTS "pgcompat" CASCADE')
            cur.execute("CREATE TABLE paper.old_tbl (id BIGINT)")
            self.assertTrue(scan(cur, dropped_tables=["paper.old_tbl"])["verified"])
            for schema, body in (
                ("pgcompat", "PERFORM 1 FROM paper.old_tbl;"),
                ("paper", "EXECUTE E'DELETE FROM\\nold_tbl';"),
            ):
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
                cur.execute(f"CREATE FUNCTION {schema}.f() RETURNS void LANGUAGE plpgsql AS $x$ BEGIN {body} END $x$")
                with self.subTest(schema), self.assertRaises(pm.PgMigrateError) as ctx:
                    scan(cur, dropped_tables=["paper.old_tbl"])
                self.assertEqual(ctx.exception.error_code, "destructive_db_function_refs_dropped_table")
                cur.execute(f"DROP FUNCTION {schema}.f()")
            cur.execute('DROP SCHEMA "pgcompat"')
            cur.execute("CREATE TABLE paper.other_tbl (id BIGINT)")
            cur.execute("CREATE FUNCTION paper.g() RETURNS trigger LANGUAGE plpgsql AS $x$ BEGIN RETURN NEW; END $x$")
            cur.execute(
                "CREATE TRIGGER t BEFORE INSERT ON paper.other_tbl FOR EACH ROW EXECUTE FUNCTION paper.g('old_tbl')"
            )
            with self.assertRaises(pm.PgMigrateError) as ctx:
                scan(cur, dropped_tables=["paper.old_tbl"])
            self.assertIn("trigger paper.other_tbl:t", str(ctx.exception))
            cur.execute("DROP TABLE paper.other_tbl")
            cur.execute("CREATE TABLE paper.parent_tbl (d INT) PARTITION BY LIST (d)")
            cur.execute("CREATE TABLE paper.parent_tbl_1 PARTITION OF paper.parent_tbl FOR VALUES IN (1)")
            with self.assertRaises(pm.PgMigrateError) as ctx:
                scan(cur, dropped_tables=["paper.parent_tbl"])
            self.assertEqual(ctx.exception.error_code, "unlisted_drop_table_target")
            self.assertTrue(scan(cur, dropped_tables=["paper.parent_tbl", "paper.parent_tbl_1"])["verified"])


if __name__ == "__main__":
    unittest.main()
