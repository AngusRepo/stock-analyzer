#!/usr/bin/env python3
"""CI ratchet test for Card #953 (P0, Deliverable 2): 7-domain full SQL inventory."""
from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402
import p0_pilot_sql_catalog as p0_mod  # noqa: E402
import p1_learning_batch1_sql_catalog as p1_mod  # noqa: E402
import p2_core_batch1_sql_catalog as p2_mod  # noqa: E402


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

    def test_ts_enclosing_function_matches_a_full_rescan_at_every_offset(self) -> None:
        def rescan(txt: str, offset: int) -> str:
            best = "<module>"
            for m in inv_mod._TS_FUNC_RE.finditer(txt, 0, offset):
                name = m.group(1) or m.group(2) or m.group(3)
                if name and name not in ("if", "for", "while", "switch", "catch", "return", "new"):
                    best = name
            return best

        txt = (
            "const top = 1\n"
            "export async function first(a: string) { if (a) { return a } }\n"
            "const second = async (b: number) => { for (const x of []) {} }\n"
            "class C { private async third(c: number): Promise<{ v: number }> { while (c) {} }\n"
            "  static fourth(d = (1)) { return d } }\n"
            "  on(function inner() { return 1 })\n"
            "function fifth(\n  e: string,\n) { switch (e) {} }\n"
        )
        for offset in range(len(txt) + 1):
            self.assertEqual(inv_mod._find_ts_enclosing_function(txt, offset), rescan(txt, offset), offset)
        self.assertEqual(inv_mod._find_ts_enclosing_function(txt, len(txt)), "fifth")

    def test_extract_ts_sql_literals_returns_fresh_list_copy(self) -> None:
        txt = (
            "export function loadOrders() {\n"
            "  return db.prepare(`SELECT id FROM broker_execution_intents WHERE status = ?`)\n"
            "}\n"
        )
        first = inv_mod._extract_ts_sql_literals(txt, "fresh_copy_test.ts")
        self.assertEqual(len(first), 1)
        expected = list(first)
        first.clear()
        first.append(("mutated", "DELETE FROM tampered"))

        second = inv_mod._extract_ts_sql_literals(txt, "fresh_copy_test.ts")
        self.assertIsNot(second, first)
        self.assertEqual(second, expected)

    def test_sql_scanner_regexes_are_linear_on_pathological_inputs(self) -> None:
        # Adversarial CodeQL py/redos payloads (unclosed strings with repeated backslash escapes).
        cases = [
            ("inventory_join_double", inv_mod._TS_JOIN_SEP_RE, '.join("' + "\\!" * 20_000),
            ("inventory_join_single", inv_mod._TS_JOIN_SEP_RE, ".join('" + "\\&" * 20_000),
            ("p0_backtick", p0_mod._TS_EXPORT_STR_RE, "export\tconst\tA=`" + "\\_" * 20_000),
            ("p0_single", p0_mod._TS_EXPORT_STR_RE, "export\tconst\tA='" + "\\&" * 20_000),
            ("p0_double", p0_mod._TS_EXPORT_STR_RE, 'export\tconst\tA="' + "\\!" * 20_000),
            ("p1_backtick", p1_mod._TS_CONST_STR_RE, "const\tA=`" + "\\_" * 20_000),
            ("p1_single", p1_mod._TS_CONST_STR_RE, "const\tA='" + "\\&" * 20_000),
            ("p1_double", p1_mod._TS_CONST_STR_RE, 'const\tA="' + "\\!" * 20_000),
            ("p2_db_prepare", p2_mod._TS_DB_PREPARE_TEMPLATE_RE, "db.prepare(`" + "\\_" * 20_000),
        ]
        for label, pattern, payload in cases:
            t0 = time.perf_counter()
            matched = pattern.search(payload)
            elapsed = time.perf_counter() - t0
            self.assertIsNone(matched, label)
            self.assertLess(elapsed, 0.1, f"{label} took {elapsed:.3f}s on pathological input")

        # Sanity-check valid escaped strings still match identically.
        m_join = inv_mod._TS_JOIN_SEP_RE.match(".join('\\n')")
        self.assertIsNotNone(m_join)
        assert m_join is not None
        self.assertEqual(m_join.group(1), "\\n")
        m_empty = inv_mod._TS_JOIN_SEP_RE.match('.join("")')
        self.assertIsNotNone(m_empty)
        assert m_empty is not None
        self.assertEqual(m_empty.group(2), "")
        m_p0 = p0_mod._TS_EXPORT_STR_RE.search("export const SQL_A = 'SELECT \\'x\\' FROM t'")
        self.assertIsNotNone(m_p0)
        assert m_p0 is not None
        self.assertEqual(m_p0.group(1), "SQL_A")
        m_p1 = p1_mod._TS_CONST_STR_RE.search('const SQL_B = "SELECT \\"y\\" FROM t"')
        self.assertIsNotNone(m_p1)
        assert m_p1 is not None
        self.assertEqual(m_p1.group(1), "SQL_B")
        m_p2 = p2_mod._TS_DB_PREPARE_TEMPLATE_RE.findall("db.prepare(`SELECT \\`z\\` FROM t`)")
        self.assertEqual(m_p2, ["`SELECT \\`z\\` FROM t`"])

    def test_f3_previously_missed_files_fail_closed_parsing_unclassified_and_locks(self) -> None:
        inv_path = SCRIPT_DIR / "all_sql_inventory.json"
        data = json.loads(inv_path.read_text(encoding="utf-8"))
        by_file: dict[str, list[dict]] = {}
        for st in data["statements"]:
            by_file.setdefault(st["file"], []).append(st)

        # 1. All 5 previously-missed files MUST be present with expected minimum counts!
        self.assertGreaterEqual(len(by_file.get("worker/src/routes/auth.ts", [])), 10)
        self.assertGreaterEqual(len(by_file.get("worker/src/lib/pttBuzz.ts", [])), 2)
        self.assertGreaterEqual(len(by_file.get("ml-controller/services/finlab_canonical_materializer.py", [])), 10)
        self.assertGreaterEqual(len(by_file.get("tools/screener_l05_receipt_backfill.ts", [])), 10)
        # Array-joined SQL collapses the 3-line INSERT..SELECT..WHERE NOT EXISTS fragment into 1 complete statement (8 total)
        self.assertGreaterEqual(len(by_file.get("tools/screener_funnel_universe_backfill.ts", [])), 8)

        # 2. Fail-closed parsing: SyntaxError in Python and unterminated string/regex in TS MUST raise!
        with self.assertRaises(RuntimeError):
            inv_mod._extract_python_sql_literals("def broken(:\n  pass\n", "broken.py")
        with self.assertRaises(RuntimeError):
            inv_mod._extract_ts_sql_literals("const x = 'unterminated", "broken.ts")
        with self.assertRaises(RuntimeError):
            inv_mod._extract_ts_sql_literals("const r = /unterminated\n", "broken_re.ts")

        # 3. F3 Supplement: unknown/dynamic table SQL MUST classify as `unclassified` (NEVER silent non_domain!)
        tbd, dbt = inv_mod.load_all_domain_tables(REPO_ROOT)
        dom, _, _, _ = inv_mod._extract_tables_and_domains(
            "worker/src/lib/unknownNewFile.ts",
            "SELECT * FROM ${unknownDynamicTable} WHERE id = ?",
            tbd,
            dbt,
        )
        self.assertEqual(dom, "unclassified")

        # 4. Catalog-driven pg_native_status: an unmigrated execution SQL must NOT match catalog!
        exact_pairs, by_cat_file = inv_mod._build_verified_catalog_matcher(REPO_ROOT)
        self.assertFalse(
            inv_mod._is_in_verified_catalog(
                "worker/src/lib/riskAudit.ts",
                "SELECT * FROM risk_audit_log WHERE symbol = ?",
                exact_pairs,
                by_cat_file,
            )
        )

        # 5. SPEC concurrency rule #5: every write statement has `requires_lock` & `lock`;
        # every migrated execution/research write has a non-empty lock value.
        for st in data["statements"]:
            self.assertIn("lock", st)
            self.assertIn("requires_lock", st)
            if st["direction"] == "write" and st["pg_native_status"] == "migrated_verified":
                self.assertTrue(bool(st["lock"]), f"Migrated write missing lock: {st['statement_key']}")


if __name__ == "__main__":
    unittest.main()
