#!/usr/bin/env python3
"""Card #1046 (cloudsql-migration): Offline coverage, lock, placeholder, and guardrail tests."""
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

from p_card1046_sql_catalog import (  # noqa: E402
    CARD1046_INVENTORY_KEYS,
    LINUCB_PAIR_MAX_ARITY,
    _load_py_pg_symbols,
    load_card1046_sql_pairs,
)


class TestCard1046CoverageOffline(unittest.TestCase):
    def test_01_all_25_inventory_keys_covered_with_zero_exemptions(self) -> None:
        pairs = load_card1046_sql_pairs(REPO_ROOT)
        covered = {p.inventory_key for p in pairs}
        expected = set(CARD1046_INVENTORY_KEYS)
        self.assertEqual(len(expected), 25)
        self.assertEqual(covered, expected)
        # 24 single-entry statements + 40 static OR-pair arities for metaLearningRewardLedger.ts = 64 pairs
        self.assertEqual(len(pairs), 24 + LINUCB_PAIR_MAX_ARITY)

        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        inv_by_key = {s["statement_key"]: s for s in inv["statements"]}
        for key in expected:
            self.assertIn(key, inv_by_key, f"Inventory missing {key}")

    def test_02_placeholders_schema_qualification_and_no_read_row_locks(self) -> None:
        pairs = load_card1046_sql_pairs(REPO_ROOT)
        seen_ids: set[str] = set()
        for p in pairs:
            self.assertNotIn(p.statement_id, seen_ids)
            seen_ids.add(p.statement_id)
            self.assertNotEqual(p.domain, "learning", f"Learning statement out of scope: {p.statement_id}")
            self.assertIn(f"{p.domain}.", p.pg_sql, f"Missing schema qualification in {p.statement_id}")
            # Placeholder parity
            d1_q = p.d1_sql.count("?")
            pg_nums = {int(m) for m in re.findall(r"\$(\d+)", p.pg_sql)}
            self.assertEqual(pg_nums, set(range(1, d1_q + 1)), f"Placeholder mismatch in {p.statement_id}")
            # Never FOR SHARE / FOR UPDATE on reads; never CURRENT_TIMESTAMP
            if p.direction == "read":
                self.assertIsNone(re.search(r"\bFOR\s+(?:SHARE|UPDATE)\b", p.pg_sql, re.IGNORECASE), p.statement_id)
            self.assertNotIn("CURRENT_TIMESTAMP", p.pg_sql.upper(), p.statement_id)
            self.assertNotIn("datetime('now')", p.pg_sql.lower(), p.statement_id)

    def test_03_write_lock_registered_for_all_writes(self) -> None:
        pairs = load_card1046_sql_pairs(REPO_ROOT)
        writes = [p for p in pairs if p.direction == "write"]
        self.assertEqual([w.inventory_key for w in writes], ["ops:write:d6e636d4aa506496"])
        locks = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8-sig"))
        matching = [
            r for r in locks["rules"]
            if r.get("file") == "ml-controller/routers/walk_forward.py"
            and "UPDATE webhook_log" in str(r.get("sql_contains", ""))
        ]
        self.assertEqual(len(matching), 1)
        self.assertEqual(matching[0]["lock"], "single_row")

    def test_04_duplicate_d1_sql_produces_identical_pg_sql(self) -> None:
        pairs = load_card1046_sql_pairs(REPO_ROOT)
        by_d1: dict[str, set[str]] = {}
        for p in pairs:
            norm_d1 = re.sub(r"\s+", " ", p.d1_sql.strip())
            by_d1.setdefault(norm_d1, set()).add(p.pg_sql)
        for d1, pgs in by_d1.items():
            self.assertEqual(len(pgs), 1, f"Duplicate D1 SQL mapped to multiple PG SQLs: {d1}")

    def test_05_dynamic_builders_validate_arity(self) -> None:
        rep_pg = _load_py_pg_symbols("ml-controller/services/l4_opb_arm_replay.py", REPO_ROOT)
        warm_pg = _load_py_pg_symbols("ml-controller/services/l4_opb_cutover_warm_start.py", REPO_ROOT)
        for fn in (
            rep_pg["build_load_session_prices_pg_sql"],
            warm_pg["build_load_pool_volumes_pg_sql"],
            warm_pg["build_load_canonical_risk_prices_pg_sql"],
        ):
            with self.assertRaises(ValueError):
                fn(0)
            sql5 = fn(5)
            self.assertIn("$1, $2, $3, $4, $5", sql5)
            self.assertIn("$6", sql5)
            self.assertIn("$7", sql5)


if __name__ == "__main__":
    unittest.main()
