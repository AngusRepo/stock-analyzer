#!/usr/bin/env python3
"""CI ratchet test for Card #953 (P0, Deliverable 2): 7-domain full SQL inventory."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402


class TestP0AllSqlInventoryRatchet(unittest.TestCase):
    def test_committed_inventory_matches_live_and_has_zero_unclassified(self) -> None:
        inv_path = SCRIPT_DIR / "all_sql_inventory.json"
        res = inv_mod.check_inventory_ratchet(REPO_ROOT, inv_path)
        self.assertTrue(
            res["ok"],
            f"all_sql_inventory ratchet failed: {res['errors']} — {res.get('hint', '')}",
        )
        summary = res["live"]["summary"]
        self.assertEqual(summary["unclassified_count"], 0)
        self.assertGreater(summary["total_reads"], 2000)
        self.assertGreater(summary["total_writes"], 800)
        self.assertEqual(summary["by_domain"]["execution"]["pg_native_pending"], 0)
        self.assertEqual(summary["by_domain"]["research"]["pg_native_pending"], 0)
        # Ensure all 7 domains are represented
        for dom in ("learning", "market", "ops", "core", "paper", "research", "execution"):
            self.assertGreater(summary["by_domain"][dom]["total"], 0, f"Domain {dom} missing")

    def test_mutation_removing_statement_fails_ratchet(self) -> None:
        inv_path = SCRIPT_DIR / "all_sql_inventory.json"
        data = json.loads(inv_path.read_text(encoding="utf-8"))
        data["statements"].pop(0)
        with tempfile.TemporaryDirectory() as td:
            mut = Path(td) / "mutated.json"
            mut.write_text(json.dumps(data), encoding="utf-8")
            res = inv_mod.check_inventory_ratchet(REPO_ROOT, mut)
            self.assertFalse(res["ok"])
            self.assertTrue(any("added_statements" in e for e in res["errors"]))
            self.assertIn("python3 scripts/cloudsql/inventory_all_sql.py --write", res["hint"])

    def test_inventory_records_are_line_number_independent(self) -> None:
        inv_path = SCRIPT_DIR / "all_sql_inventory.json"
        data = json.loads(inv_path.read_text(encoding="utf-8"))
        for rec in data["statements"][:50]:
            self.assertNotIn("line", rec)
            self.assertNotIn("lineno", rec)


if __name__ == "__main__":
    unittest.main()
