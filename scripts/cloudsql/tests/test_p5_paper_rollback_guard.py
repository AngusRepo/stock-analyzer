#!/usr/bin/env python3
"""Offline tests for Card #965 Cloud SQL-only paper migration + P5 rollback guard."""
from __future__ import annotations

import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_paper_rollback_guard as guard  # noqa: E402


class TestP5PaperRollbackGuard(unittest.TestCase):
    def test_paper_pg_migration_exists_pure_pg16_and_zero_d1_counterpart(self) -> None:
        pg_mig = SCRIPT_DIR / "pg_migrations" / "paper" / "0001_paper_kv_outage_snapshot.sql"
        self.assertTrue(pg_mig.is_file(), "Cloud SQL-only paper migration missing")
        sql = pg_mig.read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS paper.paper_kv_outage_snapshots_v1", sql)
        for col in (
            "trade_date",
            "payload_json",
            "payload_sha256",
            "captured_at",
            "updated_at",
            "invalidated_at",
            "invalidated_reason",
            "outage_alerted_at",
            "stale_alerted_at",
            "recovered_alerted_at",
            "lease_owner",
            "lease_expires_at",
            "pending_cooldowns_json",
        ):
            self.assertIn(col, sql, f"Missing required column {col}")
        # Reject SQLite-only syntax
        for forbidden in ("AUTOINCREMENT", "WITHOUT ROWID", "PRAGMA", "INSERT OR", "datetime('now')"):
            self.assertNotIn(forbidden, sql)

        # Card #965 12/26 01:09 TW correction: NO D1 paper/0020 or db_engine_owner_v1!
        d1_paper_dir = REPO_ROOT / "worker" / "domain-migrations" / "paper"
        for f in d1_paper_dir.glob("*.sql"):
            text = f.read_text(encoding="utf-8")
            self.assertNotIn("db_engine_owner_v1", text, f"Forbidden D1 table in {f}")
            self.assertNotIn("paper_kv_outage_snapshots_v1", text, f"Snapshot table must be Cloud SQL only: {f}")

    def test_verify_rollback_preconditions_blocks_missing_invalidation_or_write_privs(self) -> None:
        # 1. Valid rollback preconditions -> ok=True
        ok_res = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00.000Z"}],
            role_privileges=[
                {"grantee": "sv_trade", "table_schema": "paper", "table_name": "paper_kv_outage_snapshots_v1", "privilege_type": "SELECT"},
            ],
            writes_stopped_confirmed=True,
        )
        self.assertTrue(ok_res["ok"], f"Expected ok=True, got: {ok_res}")
        self.assertEqual(ok_res["invalidated_snapshot_dates"], ["2026-12-26"])

        # 2. Missing snapshot invalidation -> FAIL CLOSED
        no_inv = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": None}],
            role_privileges=[],
            writes_stopped_confirmed=True,
        )
        self.assertFalse(no_inv["ok"])
        self.assertTrue(any("active_cloudsql_snapshot_not_invalidated" in e for e in no_inv["errors"]))

        # 3. Worker still has INSERT/UPDATE privilege on paper -> FAIL CLOSED
        still_writable = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00.000Z"}],
            role_privileges=[
                {"grantee": "sv_trade", "table_schema": "paper", "table_name": "paper_kv_outage_snapshots_v1", "privilege_type": "UPDATE"},
            ],
            writes_stopped_confirmed=True,
        )
        self.assertFalse(still_writable["ok"])
        self.assertTrue(any("worker_cloudsql_write_privilege_remaining" in e for e in still_writable["errors"]))

        # 4. Writes not confirmed stopped -> FAIL CLOSED
        not_stopped = guard.verify_rollback_preconditions(
            trade_date="2026-12-26",
            snapshot_rows=[],
            role_privileges=[],
            writes_stopped_confirmed=False,
        )
        self.assertFalse(not_stopped["ok"])
        self.assertTrue(any("writes_not_stopped" in e for e in not_stopped["errors"]))

    def test_cli_plan_and_check_json(self) -> None:
        sql, params = guard.build_invalidation_sql("2026-12-26")
        self.assertIn("UPDATE paper.paper_kv_outage_snapshots_v1", sql)
        self.assertEqual(params, ["p5_rollback_to_d1", "2026-12-26"])

        revokes = guard.build_revoke_worker_write_sql()
        self.assertEqual(len(revokes), 2)
        self.assertTrue(any("REVOKE INSERT, UPDATE, DELETE, TRUNCATE" in s and "sv_trade" in s for s in revokes))

        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "readback.json"
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-26",
                        "writes_stopped_confirmed": True,
                        "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": "2026-12-26T06:00:00Z"}],
                        "role_privileges": [],
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 0)
            p.write_text(
                json.dumps(
                    {
                        "trade_date": "2026-12-26",
                        "writes_stopped_confirmed": True,
                        "snapshot_rows": [{"trade_date": "2026-12-26", "invalidated_at": None}],
                        "role_privileges": [],
                    }
                ),
                encoding="utf-8",
            )
            self.assertEqual(guard.main(["check-json", "--input", str(p)]), 1)

    def test_runbook_documents_mandatory_order(self) -> None:
        runbook = REPO_ROOT / "docs" / "runbooks" / "paper-cloudsql-rollback-p5.md"
        self.assertTrue(runbook.is_file())
        txt = runbook.read_text(encoding="utf-8")
        inv_pos = txt.find("paper_kv_outage_snapshots_v1")
        revoke_pos = txt.find("REVOKE INSERT, UPDATE, DELETE")
        kv_pos = txt.rfind("d1_only")
        self.assertGreater(inv_pos, 0)
        self.assertGreater(revoke_pos, inv_pos)
        self.assertGreater(kv_pos, revoke_pos)


if __name__ == "__main__":
    unittest.main()
