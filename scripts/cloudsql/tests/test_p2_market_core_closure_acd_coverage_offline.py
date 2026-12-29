#!/usr/bin/env python3
"""Card #955 Closure Items A + D: Offline CI Coverage, SHA-256 Lockfile, Structural Parity,
Lock-Contract Alignment, Local-SQLite Exemption, Non-Wiring & Mutation Guard Tests.

Runs in CI WITHOUT PostgreSQL and WITHOUT `worker/node_modules`.
"""
from __future__ import annotations

import ast
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import check_batch_inventory_coverage as cov  # noqa: E402
from p2_market_core_closure_a_sql_catalog import (  # noqa: E402
    CLOSURE_A_D1_FILES,
    CLOSURE_A_FILES,
    EXEMPT_LOCAL_SQLITE_ONLY_FILES,
    EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS,
    load_all_closure_a_sql_pairs,
)
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_closure_acd_parity_sha_lock.json"
LIVE_TEST_PATH = TESTS_DIR / "test_p2_market_core_closure_acd_parity_live.py"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_RE = re.compile(r"'((?:''|[^'])*)'")
_FORBIDDEN_SQLITE_IN_PG = (
    ("INSERT OR IGNORE", re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE)),
    ("INSERT OR REPLACE", re.compile(r"\bINSERT\s+OR\s+REPLACE\b", re.IGNORECASE)),
    ("INDEXED BY", re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE)),
    ("unqualified julianday()", re.compile(r"(?<!sv_compat\.)\bjulianday\s*\(", re.IGNORECASE)),
    ("bare rowid", re.compile(r"(?<!legacy_)\browid\b", re.IGNORECASE)),
    ("sqlite_master", re.compile(r"\bsqlite_master\b", re.IGNORECASE)),
)


def _strip_quotes(sql: str) -> str:
    return _SINGLE_QUOTED_RE.sub("''", sql)


class TestP2MarketCoreClosureAcdCoverageOffline(unittest.TestCase):
    def test_01_100pct_inventory_accounting_for_all_5_closure_a_files(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        pairs = load_all_closure_a_sql_pairs(REPO_ROOT)

        inv_keys = {
            st["statement_key"]
            for st in inv["statements"]
            if st["file"] in set(CLOSURE_A_FILES)
        }
        migrated_keys = {p.inventory_key for p in pairs.values()}
        exempt_keys = set(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS.keys())

        self.assertEqual(len(pairs), 21)
        self.assertEqual(len(migrated_keys), 17)
        self.assertEqual(len(exempt_keys), 7)
        self.assertEqual(migrated_keys & exempt_keys, set(), "Overlap between migrated and exempt keys!")
        self.assertEqual(migrated_keys | exempt_keys, inv_keys, "Inventory accounting mismatch!")

    def test_02_100pct_live_parity_suite_coverage_and_zero_hardcoded_paths(self) -> None:
        pairs = load_all_closure_a_sql_pairs(REPO_ROOT)
        live_src = LIVE_TEST_PATH.read_text(encoding="utf-8")
        cat_src = (CLOUDSQL_DIR / "p2_market_core_closure_a_sql_catalog.py").read_text(encoding="utf-8")

        for sid in sorted(pairs):
            self.assertIn(f'"{sid}"', live_src, f"Live test missing coverage for {sid}")

        for name, txt in (("live_test", live_src), ("catalog", cat_src)):
            self.assertNotIn("/Volumes/", txt, f"Hardcoded Mac path in {name}")
            self.assertNotIn("/Users/", txt, f"Hardcoded Mac path in {name}")
            self.assertNotIn("C:\\Users", txt, f"Hardcoded Windows path in {name}")

    def test_03_sha_lockfile_matches_live_catalog_and_mutation_fails_red(self) -> None:
        pairs = load_all_closure_a_sql_pairs(REPO_ROOT)
        entries = {sid: (p.d1_sql, p.pg_sql) for sid, p in sorted(pairs.items())}
        self.assertEqual(verify_parity_sha_lockfile(SHA_LOCK_PATH, entries), [])

        # Mutation RED: changing any 1 char in PG SQL without re-running live parity MUST fail!
        mut_entries = dict(entries)
        sid0 = next(iter(mut_entries))
        d1_0, pg_0 = mut_entries[sid0]
        mut_entries[sid0] = (d1_0, pg_0 + " /* mutated */")
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, mut_entries)
        self.assertTrue(any(sid0 in e for e in errs), f"SHA lockfile mutation did not fail RED: {errs}")

    def test_04_structural_pg_sql_hygiene_and_placeholder_parity(self) -> None:
        pairs = load_all_closure_a_sql_pairs(REPO_ROOT)
        for sid, p in sorted(pairs.items()):
            d1_n = _strip_quotes(p.d1_sql).count("?")
            pg_nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_quotes(p.pg_sql))]
            pg_n = max(pg_nums) if pg_nums else 0
            self.assertEqual(d1_n, pg_n, f"Placeholder count mismatch on {sid}: d1={d1_n} pg={pg_n}")
            if pg_nums:
                self.assertEqual(set(pg_nums), set(range(1, pg_n + 1)), f"Non-contiguous PG params on {sid}")
            for label, pat in _FORBIDDEN_SQLITE_IN_PG:
                self.assertIsNone(pat.search(p.pg_sql), f"SQLite leak ({label}) in {sid}")
            # Zero GREATEST/LEAST in PG SQL (PG007)
            self.assertNotRegex(p.pg_sql, r"\b(?:GREATEST|LEAST)\s*\(", f"PG007 GREATEST/LEAST in {sid}")

    def test_05_write_locks_and_item_d_shared_predictions_lock_markers(self) -> None:
        locks = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8-sig"))
        rules = locks["rules"]

        # twNewsIngest.ts registered single_row
        self.assertTrue(
            any(r["file"] == "worker/src/lib/twNewsIngest.ts" and r["lock"] == "single_row" for r in rules)
        )
        # screener_core_replay.py 5 exempt writes registered
        scr_rules = [r for r in rules if r["file"] == "ml-controller/services/screener_core_replay.py"]
        self.assertEqual(len(scr_rules), 5)

        # Item D: verify_service.py has shared predictions lock & markers exist verbatim in verify_service.py
        ver_rules = [r for r in rules if r["file"] == "ml-controller/services/verify_service.py"]
        self.assertEqual(len(ver_rules), 1)
        ver_rule = ver_rules[0]
        self.assertIn("retention_exact_delete:", ver_rule["lock"])
        self.assertEqual(ver_rule["lock_timeout"], "SET LOCAL lock_timeout = '5s'")
        ver_src = (REPO_ROOT / "ml-controller" / "services" / "verify_service.py").read_text(encoding="utf-8-sig")
        for marker in ver_rule["code_lock_markers"]:
            self.assertIn(marker, ver_src, f"Missing lock marker {marker!r} in verify_service.py")

        # `write_verified_predictions` sends UPDATE_VERIFY_SQL, whose text lives in _predictions_schema.py
        schema_rules = [r for r in rules if r["file"] == "ml-controller/services/_predictions_schema.py"]
        self.assertEqual(len(schema_rules), 2)
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        for file, verb in (("verify_service.py", "UPDATE"), ("_predictions_schema.py", "UPDATE"), ("_predictions_schema.py", "INSERT INTO")):
            locks_used = {
                s["lock"]
                for s in inv["statements"]
                if s["file"] == f"ml-controller/services/{file}" and s["verb"] == verb and s["tables"] == ["predictions"]
            }
            self.assertEqual(locks_used, {ver_rule["lock"]}, f"{file} {verb} predictions must share the lock")

        # Item D: routes/other.ts INSERT INTO predictions registered single_row with empirical rationale
        oth_rules = [
            r
            for r in rules
            if r["file"] == "worker/src/routes/other.ts" and "INSERT INTO predictions" in r["sql_contains"]
        ]
        self.assertEqual(len(oth_rules), 1)
        self.assertEqual(oth_rules[0]["lock"], "single_row")

    def test_06_local_sqlite_exempt_file_untouched_and_phase1_non_wiring(self) -> None:
        for rel in EXEMPT_LOCAL_SQLITE_ONLY_FILES:
            errs = cov.verify_local_sqlite_exempt_file(REPO_ROOT, rel)
            self.assertEqual(errs, [], f"Local SQLite exemption check failed for {rel}: {errs}")

        for rel in CLOSURE_A_D1_FILES:
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("pgNativeRouting", txt, f"Phase 1 non-wiring violated in {rel}")
            self.assertNotIn("pg_native_routing", txt, f"Phase 1 non-wiring violated in {rel}")

    def test_08_d1_sql_is_exactly_what_production_sends(self) -> None:
        """The cut-over registry looks PG SQL up by the full D1 text, whitespace and separators included."""
        pairs = load_all_closure_a_sql_pairs(REPO_ROOT)
        hh = "worker/src/lib/haltedHoldings.ts"
        for sid, p in sorted(pairs.items()):
            if p.file.endswith(".py") or "IN (?" in p.d1_sql:
                continue
            src = (REPO_ROOT / p.file).read_text(encoding="utf-8-sig")
            self.assertIn(p.d1_sql, src, f"{sid}: catalog D1 text is not the production text")
        for sid in ("live_2sym", "hist_2sym"):
            self.assertTrue(pairs[f"halted.active_halt_lookup.{sid}"].d1_sql.startswith("\n    SELECT symbol"))
        self.assertIn("AND stock_id IN (?,?)\n", pairs["rotc_audit.traded_symbols_2sym"].d1_sql)
        self.assertIn("stock_id IN (?,?) AND", pairs["news_sentiment.group_scoped_2"].d1_sql)
        # Every query of the production fallback loop has a PG version (a missing one aborts the loop on PG).
        src = (REPO_ROOT / hh).read_text(encoding="utf-8-sig")
        loop = re.search(r"const coreQueries = \[(.*?)\n  \]", src, re.DOTALL)
        self.assertIsNotNone(loop)
        sent = [q.replace("${MARKET_CLOSE_SAMPLE_LIMIT}", "60") for q in re.findall(r"`([^`]+)`", loop.group(1))]
        core = {p.d1_sql for sid, p in pairs.items() if sid.startswith("halted.market_close_sample_core")}
        self.assertEqual(core, set(sent))

    def test_09_lock_test_opponents_match_production_once_merged(self) -> None:
        """The 2-connection test carries copies of SQL that lives in unmerged PRs. As each PR merges, its
        production text must equal the copy, otherwise the lock proof no longer covers production."""
        copies = {
            node.targets[0].id: node.value
            for node in ast.parse(LIVE_TEST_PATH.read_text(encoding="utf-8")).body
            if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
        }

        def copied(name: str) -> str:
            value = copies[name]
            if isinstance(value, ast.Call):  # """...""".strip()
                value = value.func.value
            return " ".join(ast.literal_eval(value).split())

        for name, rel in (
            ("VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL", "ml-controller/services/verify_service.py"),  # PR #951
            ("OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL", "worker/src/routes/other.ts"),  # PR #929
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            if f"{name} = " in src:
                self.assertIn(copied(name), " ".join(src.split()), f"{rel}:{name} differs from the lock test copy")

        lock_expr = "hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0)"
        for rel in (
            "worker/src/lib/retentionExactRows.ts",  # PR #927
            "worker/src/lib/retentionPredictionColdStats.ts",  # PR #937
            "ml-controller/services/learning_write_outbox.py",  # PR #946
            "ml-controller/services/recommendation_service.py",  # PR #952
            "ml-controller/services/verify_service.py",
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            if "retention_exact_delete:" in src:
                self.assertIn(lock_expr, src, f"{rel} takes a different predictions lock")

    def test_07_screener_core_replay_ast_zero_remote_clients(self) -> None:
        p = REPO_ROOT / "ml-controller" / "services" / "screener_core_replay.py"
        tree = ast.parse(p.read_text(encoding="utf-8-sig"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(a.name for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)
        self.assertIn("sqlite3", imported)
        for bad in ("psycopg", "services.d1_domain_client", "services.pg_native_routing"):
            self.assertNotIn(bad, imported)


if __name__ == "__main__":
    unittest.main()
