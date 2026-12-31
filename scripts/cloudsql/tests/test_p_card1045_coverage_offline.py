#!/usr/bin/env python3
"""Card #1045 (cloudsql-migration): Offline coverage, lock, placeholder, and guardrail tests."""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

from p_card1045_sql_catalog import (  # noqa: E402
    CARD1045_INVENTORY_KEYS,
    load_card1045_sql_pairs,
)


class TestCard1045CoverageOffline(unittest.TestCase):
    def test_01_all_27_inventory_keys_covered_with_zero_exemptions(self) -> None:
        pairs = load_card1045_sql_pairs(REPO_ROOT)
        covered = {p.inventory_key for p in pairs}
        expected = set(CARD1045_INVENTORY_KEYS)
        self.assertEqual(len(expected), 28)
        self.assertEqual(covered, expected)
        # 27 single-entry statements (incl. duplicate storage_capacity_45d site) + 15 non-empty subsets for adminControlRoutes.ts:1135 = 42 pairs
        self.assertEqual(len(pairs), 27 + 15)

        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        inv_by_key = {s["statement_key"]: s for s in inv["statements"]}
        for key in expected:
            self.assertIn(key, inv_by_key, f"Inventory missing {key}")

    def test_02_placeholders_schema_qualification_and_no_read_row_locks(self) -> None:
        pairs = load_card1045_sql_pairs(REPO_ROOT)
        seen_ids: set[str] = set()
        for p in pairs:
            self.assertNotIn(p.statement_id, seen_ids)
            seen_ids.add(p.statement_id)
            self.assertIn(p.domain, ("ops", "market"), f"Unexpected domain {p.domain} in {p.statement_id}")
            self.assertIn(f"{p.domain}.", p.pg_sql, f"Missing schema qualification in {p.statement_id}")
            d1_q = p.d1_sql.count("?")
            pg_nums = {int(m) for m in re.findall(r"\$(\d+)", p.pg_sql)}
            self.assertEqual(pg_nums, set(range(1, d1_q + 1)), f"Placeholder mismatch in {p.statement_id}")
            if p.direction == "read":
                self.assertIsNone(re.search(r"\bFOR\s+(?:SHARE|UPDATE)\b", p.pg_sql, re.IGNORECASE), p.statement_id)
            self.assertNotIn("CURRENT_TIMESTAMP", p.pg_sql.upper(), p.statement_id)
            self.assertNotIn("datetime('now')", p.pg_sql.lower(), p.statement_id)

    def test_03_write_locks_registered_for_all_3_writes(self) -> None:
        pairs = load_card1045_sql_pairs(REPO_ROOT)
        write_keys = {p.inventory_key for p in pairs if p.direction == "write"}
        self.assertEqual(
            write_keys,
            {
                "ops:write:45a2959ff2f6fb8c",
                "ops:write:353ce5edbc572c75",
                "ops:write:a85ad950a3ff05cc",
            },
        )
        locks = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8-sig"))
        rules = locks["rules"]
        ac_rules = [r for r in rules if r.get("file") == "worker/src/routes/adminControlRoutes.ts" and "scheduler_execution_tickets_v1" in str(r.get("sql_contains", ""))]
        aw_rules = [r for r in rules if r.get("file") == "worker/src/routes/adminWriteRoutes.ts" and "artifact_expected_digests_v1" in str(r.get("sql_contains", ""))]
        self.assertEqual(len(ac_rules), 1)
        self.assertEqual(ac_rules[0]["lock"], "single_row")
        self.assertEqual(len(aw_rules), 1)
        self.assertEqual(aw_rules[0]["lock"], "single_row")

    def test_04_duplicate_d1_sql_produces_identical_pg_sql(self) -> None:
        pairs = load_card1045_sql_pairs(REPO_ROOT)
        by_d1: dict[str, set[str]] = {}
        for p in pairs:
            norm_d1 = re.sub(r"\s+", " ", p.d1_sql.strip())
            by_d1.setdefault(norm_d1, set()).add(p.pg_sql)
        for d1, pgs in by_d1.items():
            self.assertEqual(len(pgs), 1, f"Duplicate D1 SQL mapped to multiple PG SQLs: {d1}")


if __name__ == "__main__":
    unittest.main()
