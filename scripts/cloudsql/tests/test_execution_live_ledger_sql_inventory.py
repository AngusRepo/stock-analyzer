"""Offline contract test for Card #963 W5 execution live-ledger SQL inventory & lock column."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
INVENTORY_PATH = CLOUDSQL_DIR / "execution_live_ledger_sql_inventory.json"
LIVE_LEDGER_PATH = REPO_ROOT / "ml-controller" / "services" / "live_ledger.py"


class TestExecutionLiveLedgerSqlInventory(unittest.TestCase):
    def test_every_cross_table_write_has_non_empty_advisory_lock_and_5s_timeout(self) -> None:
        inventory = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
        self.assertEqual(inventory["domain"], "execution")
        self.assertEqual(inventory["isolation_level"], "READ COMMITTED")
        self.assertEqual(inventory["lock_timeout"], "5s")

        statements = inventory["statements"]
        self.assertGreaterEqual(len(statements), 8)
        write_ids = set()
        for entry in statements:
            lock = str(entry.get("lock") or "").strip()
            self.assertTrue(lock, f"blank lock field is forbidden: {entry['id']}")
            self.assertTrue(str(entry.get("rationale") or "").strip(), f"missing rationale: {entry['id']}")
            if entry["operation"] == "WRITE":
                write_ids.add(entry["id"])
                if entry.get("reads_other_rows_or_tables"):
                    self.assertEqual(lock, "pg_advisory_xact_lock(account_scope)")
                    self.assertEqual(entry.get("lock_timeout"), "5s")
                    self.assertTrue(str(entry.get("lock_key_derivation") or "").strip())

        self.assertEqual(
            write_ids,
            {
                "execution.live_cash_flows_v1.insert",
                "execution.live_daily_snapshots_v1.insert",
                "execution.broker_execution_events.insert_corporate_action_confirmation",
                "execution.broker_execution_events.insert_position_alignment",
                "execution.broker_execution_events.insert_missed_fill",
            },
        )
        snap_entry = next(e for e in statements if e["id"] == "execution.live_daily_snapshots_v1.insert")
        self.assertEqual(
            set(snap_entry["referenced_tables"]),
            {"live_daily_snapshots_v1", "live_cash_flows_v1", "broker_execution_events"},
        )

    def test_pg_live_ledger_source_enforces_advisory_lock_and_5s_timeout(self) -> None:
        src = LIVE_LEDGER_PATH.read_text(encoding="utf-8")
        self.assertIn('LIVE_LEDGER_LOCK_TIMEOUT = "5s"', src)
        self.assertIn("SELECT pg_advisory_xact_lock(%s)", src)
        self.assertIn("SET LOCAL lock_timeout =", src)
        # Lock must be acquired in all 5 cross-table writers under account_scope
        self.assertIn('self._acquire_xact_lock(cur, scope, "record_cash_flow")', src)
        self.assertIn('self._acquire_xact_lock(cur, scope, "record_corporate_action_confirmation")', src)
        self.assertIn('self._acquire_xact_lock(cur, scope, "record_position_alignment")', src)
        self.assertIn('self._acquire_xact_lock(cur, scope, "record_missed_fill")', src)
        self.assertIn('self._acquire_xact_lock(cur, scope, "append_snapshot")', src)


if __name__ == "__main__":
    unittest.main()
