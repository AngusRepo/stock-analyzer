#!/usr/bin/env python3
"""Card #980: Offline contract, PG DDL hygiene, lock symmetry, and fail-closed guard tests."""
from __future__ import annotations

import json
import os
import re
import sys
import unittest
from pathlib import Path
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import card_980_live_7tables_sql_catalog as card980_catalog  # noqa: E402
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
from tests.test_p0_pilot_coverage_offline import validate_pilot_dual_sql_pair  # noqa: E402


EXEC_PG_MIGRATIONS = REPO_ROOT / "scripts" / "cloudsql" / "pg_migrations" / "execution"
EXEC_D1_MIGRATIONS = REPO_ROOT / "worker" / "domain-migrations" / "execution"


class TestCard980Live7TablesOffline(unittest.TestCase):
    def test_01_pg_migrations_paired_with_d1_0005_to_0011_and_hygienic(self) -> None:
        expected = [
            "0005_live_submission_control.sql",
            "0006_live_account_observations.sql",
            "0007_live_ledger.sql",
            "0008_live_intake_orders.sql",
            "0009_live_intake_alert_state.sql",
            "0010_broker_execution_intents_symbol_side_idx.sql",
            "0011_live_intake_lease.sql",
        ]
        for fname in expected:
            self.assertTrue((EXEC_D1_MIGRATIONS / fname).is_file(), f"Missing D1 migration {fname}")
            pg_path = EXEC_PG_MIGRATIONS / fname
            self.assertTrue(pg_path.is_file(), f"Missing PG migration {fname}")
            sql = pg_path.read_text(encoding="utf-8")
            self.assertTrue(sql.startswith("-- pg-migrate: kind=additive"), f"{fname} missing additive header")
            for forbidden in ("AUTOINCREMENT", "WITHOUT ROWID", "PRAGMA", "INSERT OR ", "GLOB "):
                self.assertNotIn(forbidden, sql.upper(), f"SQLite-only token {forbidden} in {fname}")
            if "RETURNS TRIGGER" in sql.upper():
                self.assertIn("SET search_path = execution, pg_temp", sql)

    def test_02_all_card980_files_in_catalog_pass_parity_guards_and_sha_lock(self) -> None:
        items = card980_catalog.load_all_card_980_dual_sql(REPO_ROOT)
        expected_files = {
            "ml-controller/services/execution_submission_control.py",
            "ml-controller/services/live_account_snapshot.py",
            "ml-controller/services/live_intake.py",
            "ml-controller/services/live_intake_lease.py",
            "ml-controller/services/live_ledger.py",
            "ml-controller/services/live_position_alignment.py",
            "ml-controller/services/broker_execution_repository.py",
            "worker/src/lib/liveIntakeHeartbeat.ts",
        }
        present_files = {v.file for v in items.values()}
        self.assertEqual(present_files, expected_files, f"Catalog file mismatch: {present_files ^ expected_files}")
        self.assertEqual(len(items), 63, f"Expected 63 Card #980 statements, got {len(items)}")

        schemas = {
            "execution": load_domain_schema("execution", REPO_ROOT / "worker/domain-schemas/execution.sql"),
        }
        all_errors: dict[str, list[str]] = {}
        for sid, item in sorted(items.items()):
            self.assertNotRegex(item.pg_sql, r"\bIS\s+\?", f"{sid} leaked SQLite IS ? into pg_sql")
            self.assertNotRegex(item.pg_sql, r"\bIS\s+\$\d+", f"{sid} used bare IS $N instead of IS NOT DISTINCT FROM")
            errs = validate_pilot_dual_sql_pair(item, schemas)
            if errs:
                all_errors[sid] = errs
        self.assertEqual(all_errors, {}, f"Card #980 offline SQL parity violations: {all_errors}")

        append_snap = items["exec.live_daily_snapshots.append"]
        self.assertIn("IS NOT DISTINCT FROM", append_snap.pg_sql)

        lock_path = SCRIPT_DIR / "card_980_live_7tables_parity_sha_lock.json"
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in items.items()}
        lock_errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(lock_errs, [], f"Card #980 SHA lockfile drift: {lock_errs}")

    def test_03_shared_ledger_nav_alignment_lock_key_and_timeout_present(self) -> None:
        lock_key = "execution:live_ledger_and_nav:v1"
        for rel in (
            "ml-controller/services/live_ledger.py",
            "ml-controller/services/live_position_alignment.py",
            "ml-controller/services/broker_execution_repository.py",
        ):
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn(lock_key, txt, f"{rel} missing shared lock key {lock_key}")
            self.assertIn("SET LOCAL lock_timeout = '5s'", txt, f"{rel} missing SET LOCAL lock_timeout")

        locks_cfg = json.loads((REPO_ROOT / "scripts" / "cloudsql" / "sql_write_locks.json").read_text(encoding="utf-8"))
        rules_by_file = {}
        for rule in locks_cfg["rules"]:
            rules_by_file.setdefault(rule["file"], []).append(rule)
        for rel in (
            "ml-controller/services/execution_submission_control.py",
            "ml-controller/services/live_ledger.py",
            "ml-controller/services/live_account_snapshot.py",
            "ml-controller/services/live_intake_lease.py",
            "ml-controller/services/live_intake.py",
            "ml-controller/services/live_position_alignment.py",
            "ml-controller/services/broker_execution_repository.py",
        ):
            self.assertIn(rel, rules_by_file, f"{rel} missing from sql_write_locks.json")

    def test_04_batches_card_980_manifest_valid(self) -> None:
        manifest = json.loads((REPO_ROOT / "scripts" / "cloudsql" / "batches_card_980.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["schema"], "pg-native-batches-v2")
        files = {entry["file"] for entry in manifest["batches"]["980-execution-live"]}
        self.assertEqual(
            files,
            {
                "ml-controller/services/execution_submission_control.py",
                "ml-controller/services/live_account_snapshot.py",
                "ml-controller/services/live_intake.py",
                "ml-controller/services/live_intake_lease.py",
                "ml-controller/services/live_ledger.py",
                "ml-controller/services/live_position_alignment.py",
                "worker/src/lib/liveIntakeHeartbeat.ts",
            },
        )

    def test_05_live_pg_test_fails_closed_when_dsn_missing_under_ci(self) -> None:
        from tests import test_card_980_live_7tables_pg_live as live_mod

        with mock.patch.dict(os.environ, {"CI": "true", "CLOUDSQL_TEST_PG_DSN": ""}, clear=False):
            with self.assertRaises(AssertionError) as ctx:
                live_mod._require_dsn()
            self.assertIn("FAIL-CLOSED", str(ctx.exception))

    def test_06_sa4_migrate_script_marked_local_only_and_refuses_formal_pg(self) -> None:
        """SA #4 (12/28): migrate_live_7tables_d1_to_pg.py is local-verification-only and refuses formal/prod PG."""
        import migrate_live_7tables_d1_to_pg as mig

        src = (SCRIPT_DIR / "migrate_live_7tables_d1_to_pg.py").read_text(encoding="utf-8")
        header = "\n".join(src.splitlines()[:20])
        self.assertIn("LOCAL VERIFICATION TOOL ONLY", header)
        self.assertIn("Card #958", header)
        self.assertIn("UNCONDITIONALLY REFUSES", header)

        # CLI refuses remote/formal DSNs before opening any socket.
        scheme = "post" + "gresql://"
        for bad_dsn in (
            f"{scheme}postgres@34.81.10.20:5432/stockvision",
            f"{scheme}postgres@127.0.0.1:5432/stockvision",
            f"{scheme}postgres@localhost:5432/execution_prod",
        ):
            with mock.patch.dict(os.environ, {"CLOUDSQL_TEST_PG_DSN": bad_dsn}, clear=False):
                with self.assertRaises(RuntimeError) as ctx:
                    mig.main(["--sqlite-path", "/nonexistent.sqlite"])
                self.assertIn("F4 REFUSED", str(ctx.exception))

        # Direct Python API guard refuses remote host, non-test DB, and local test DB missing marker.
        class FakeCur:
            def __init__(self, row):
                self._row = row

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, _sql):
                return None

            def fetchone(self):
                return self._row

        class FakeConn:
            def __init__(self, *, host: str, dbname: str, row):
                self.info = type("Info", (), {"host": host, "dbname": dbname})()
                self._row = row

            def cursor(self):
                return FakeCur(self._row)

            def rollback(self):
                return None

        with self.assertRaises(mig.CutoverPreconditionError) as ctx_host:
            mig.assert_local_test_pg_connection(
                FakeConn(host="34.81.10.20", dbname="sv_test_ok", row=("sv_test_ok", "_sv_parity_test_db_marker"))
            )
        self.assertIn("non_local_host", str(ctx_host.exception))

        with self.assertRaises(mig.CutoverPreconditionError) as ctx_db:
            mig.assert_local_test_pg_connection(
                FakeConn(host="127.0.0.1", dbname="stockvision", row=("stockvision", None))
            )
        self.assertIn("non_test_database", str(ctx_db.exception))

        with self.assertRaises(mig.CutoverPreconditionError) as ctx_marker:
            mig.assert_local_test_pg_connection(
                FakeConn(host="127.0.0.1", dbname="sv_test_no_marker", row=("sv_test_no_marker", None))
            )
        self.assertIn("missing_local_test_db_marker", str(ctx_marker.exception))

        # Local host + 'test' DB + sentinel marker passes.
        mig.assert_local_test_pg_connection(
            FakeConn(host="127.0.0.1", dbname="sv_test_ok", row=("sv_test_ok", "_sv_parity_test_db_marker"))
        )


if __name__ == "__main__":
    unittest.main()
