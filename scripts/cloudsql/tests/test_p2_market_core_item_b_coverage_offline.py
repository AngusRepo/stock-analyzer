#!/usr/bin/env python3
"""Card #955 Item B (`955-wait` + `955-tool` + `955-D1only`):
Offline CI Coverage, SHA-256 Lockfile, Structural Parity, Write-Lock Contract Alignment,
Local-SQLite AST Exemption, Disposition Accounting, Non-Wiring & Mutation Guard Tests.

Runs in CI WITHOUT PostgreSQL, WITHOUT pandas/polars, and WITHOUT `worker/node_modules`.
"""
from __future__ import annotations

import ast
import json
import re
import sys
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p2_market_core_item_b_sql_catalog import (  # noqa: E402
    DISPOSITIONS_PATH,
    EXEMPT_ITEM_B_NON_PG_STATEMENTS,
    ITEM_B_D1ONLY_FILES,
    ITEM_B_DELETED_ON_MAIN_FILES,
    ITEM_B_LOCAL_SQLITE_EXEMPT_FILES,
    ITEM_B_MIGRATED_FILES,
    load_all_item_b_sql_pairs,
)
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_item_b_parity_sha_lock.json"
LIVE_TEST_PATH = TESTS_DIR / "test_p2_market_core_item_b_parity_live.py"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_RE = re.compile(r"'((?:''|[^'])*)'")
_FORBIDDEN_SQLITE_IN_PG = (
    ("INSERT OR IGNORE", re.compile(r"\bINSERT\s+OR\s+IGNORE\b", re.IGNORECASE)),
    ("INSERT OR REPLACE", re.compile(r"\bINSERT\s+OR\s+REPLACE\b", re.IGNORECASE)),
    ("INDEXED BY", re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE)),
    ("unqualified julianday()", re.compile(r"(?<!sv_compat\.)\bjulianday\s*\(", re.IGNORECASE)),
    ("unqualified json_extract()", re.compile(r"(?<!sv_compat\.)\bjson_extract\s*\(", re.IGNORECASE)),
    ("unqualified json_set()", re.compile(r"(?<!sv_compat\.)\bjson_set\s*\(", re.IGNORECASE)),
    ("bare rowid", re.compile(r"(?<!legacy_)\browid\b", re.IGNORECASE)),
    ("sqlite_master", re.compile(r"\bsqlite_master\b", re.IGNORECASE)),
)


def _strip_quotes(sql: str) -> str:
    return _SINGLE_QUOTED_RE.sub("''", sql)


class TestP2MarketCoreItemBCoverageOffline(unittest.TestCase):
    def test_01_100pct_inventory_accounting_across_all_27_files_198_statements(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        disp = json.loads(DISPOSITIONS_PATH.read_text(encoding="utf-8-sig"))
        pairs = load_all_item_b_sql_pairs(REPO_ROOT)

        all_item_b_files = {f["file"] for f in disp["files"]}
        self.assertEqual(len(all_item_b_files), 27)
        inv_keys = {st["statement_key"] for st in inv["statements"] if st["file"] in all_item_b_files}

        migrated_keys = {p.inventory_key for p in pairs.values()}
        exempt_keys = set(EXEMPT_ITEM_B_NON_PG_STATEMENTS.keys())

        self.assertEqual(len(pairs), 138)
        self.assertEqual(len(migrated_keys), 122)
        self.assertEqual(len(exempt_keys), 76)
        # 6 of the 198 statements sit in files PR #888 deleted; main's inventory no longer lists them.
        retired_keys = {
            k for k, m in disp["non_pg_statements"].items() if m["disposition"] == "retired_deleted_on_main"
        }
        self.assertEqual(len(retired_keys), 6)
        self.assertEqual(len(inv_keys), 192)
        self.assertEqual(migrated_keys & exempt_keys, set(), "Overlap between migrated and non-PG keys!")
        self.assertEqual((migrated_keys | exempt_keys) - retired_keys, inv_keys, "Item B inventory accounting mismatch!")

        # Batch breakdown: 68 (955-wait) + 106 (955-tool) + 24 (955-D1only) = 198
        by_batch = disp["summary"]["by_batch"]
        self.assertEqual(by_batch["955-wait"]["statements"], 68)
        self.assertEqual(by_batch["955-tool"]["statements"], 106)
        self.assertEqual(by_batch["955-D1only"]["statements"], 24)
        self.assertEqual(by_batch["955-tool"]["tool_retire_candidate"], 38)
        self.assertEqual(by_batch["955-tool"]["local_sqlite_exempt"], 6)

        # SA Decision #5: dataDomainShadowManifest.ts marked "after cutover, admin endpoint must return disabled" (Card #1010)
        ddsm = next(f for f in disp["files"] if f["file"] == "worker/src/lib/dataDomainShadowManifest.ts")
        self.assertIn("after cutover, admin endpoint must return disabled", ddsm.get("post_cutover_action", ""))
        self.assertIn("1010", ddsm.get("post_cutover_action", ""))

        # Every non-PG disposition must have a concrete non-empty reason (>= 30 chars)
        for sk, meta in EXEMPT_ITEM_B_NON_PG_STATEMENTS.items():
            self.assertGreaterEqual(len(meta["reason"].strip()), 30, f"Short rationale on {sk}")

    def test_02_100pct_live_parity_suite_coverage_and_zero_hardcoded_paths(self) -> None:
        pairs = load_all_item_b_sql_pairs(REPO_ROOT)
        live_src = LIVE_TEST_PATH.read_text(encoding="utf-8")
        cat_src = (CLOUDSQL_DIR / "p2_market_core_item_b_sql_catalog.py").read_text(encoding="utf-8")

        for sid in sorted(pairs):
            self.assertIn(f'"{sid}"', live_src, f"Live parity test missing coverage for {sid}")

        for name, txt in (("live_test", live_src), ("catalog", cat_src)):
            self.assertNotIn("/Volumes/", txt, f"Hardcoded Mac path in {name}")
            self.assertNotIn("/Users/", txt, f"Hardcoded Mac path in {name}")
            self.assertNotIn("C:\\Users", txt, f"Hardcoded Windows path in {name}")

    def test_03_sha_lockfile_matches_live_catalog_and_mutation_fails_red(self) -> None:
        pairs = load_all_item_b_sql_pairs(REPO_ROOT)
        entries = {sid: (p.d1_sql, p.pg_sql) for sid, p in sorted(pairs.items())}
        self.assertEqual(verify_parity_sha_lockfile(SHA_LOCK_PATH, entries), [])

        # Mutation RED (PG SQL)
        mut_pg = dict(entries)
        sid0 = next(iter(mut_pg))
        d1_0, pg_0 = mut_pg[sid0]
        mut_pg[sid0] = (d1_0, pg_0 + " /* mutated */")
        errs_pg = verify_parity_sha_lockfile(SHA_LOCK_PATH, mut_pg)
        self.assertTrue(any(sid0 in e for e in errs_pg), f"PG mutation did not fail RED: {errs_pg}")

        # Mutation RED (D1 SQL)
        mut_d1 = dict(entries)
        mut_d1[sid0] = (d1_0 + " /* d1 mutated */", pg_0)
        errs_d1 = verify_parity_sha_lockfile(SHA_LOCK_PATH, mut_d1)
        self.assertTrue(any(sid0 in e for e in errs_d1), f"D1 mutation did not fail RED: {errs_d1}")

    def test_04_structural_pg_sql_hygiene_and_placeholder_parity(self) -> None:
        pairs = load_all_item_b_sql_pairs(REPO_ROOT)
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
            # Zero substr(..., -N) negative offset in PG SQL (SQLite semantics diverge in PG!)
            self.assertNotRegex(p.pg_sql, r"\bsubstr\s*\([^)]*,\s*-\d+", f"PG negative substr bug in {sid}")

    def test_05_all_write_locks_registered_and_aligned_with_sibling_prs(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        locks = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8-sig"))
        rules = locks["rules"]

        # Zero unregistered writes in all 10 migrated files (39 prod writes + 2 local replay inserts = 41)
        migrated_set = set(ITEM_B_MIGRATED_FILES)
        writes = [s for s in inv["statements"] if s["file"] in migrated_set and s["direction"] == "write"]
        self.assertEqual(len(writes), 41)
        for w in writes:
            self.assertTrue(w.get("lock"), f"Missing lock on {w['file']}::{w['statement_key']}")
            self.assertTrue(w.get("lock_rationale"), f"Missing lock_rationale on {w['file']}::{w['statement_key']}")

        # All 4 financials writes in updateOrchestrator.ts share market:financials lock
        fin_locks = {
            w["lock"]
            for w in writes
            if w["file"] == "worker/src/lib/updateOrchestrator.ts" and "financials" in (w.get("tables") or [])
        }
        self.assertEqual(
            fin_locks,
            {"pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))"},
        )

        # external_evidence_items writes in finlab_v4_remote_backfill.py aligned verbatim with PR #902
        ext_locks = {
            w["lock"]
            for w in writes
            if w["file"] == "tools/finlab_v4_remote_backfill.py" and "external_evidence_items" in (w.get("tables") or [])
        }
        self.assertEqual(ext_locks, {"pg_advisory_xact_lock(hashtext($1::text))"})

        # canonical_trading_restrictions writes aligned verbatim with PR #952
        tr_locks = {
            w["lock"]
            for w in writes
            if w["file"] == "tools/finlab_v4_remote_backfill.py"
            and "canonical_trading_restrictions" in (w.get("tables") or [])
        }
        self.assertEqual(
            tr_locks,
            {"pg_advisory_xact_lock(hashtextextended('market:canonical_trading_restrictions:' || $1::text, 0))"},
        )

        # Every declared code_lock_marker exists verbatim in its source file
        for r in rules:
            if r["file"] not in migrated_set:
                continue
            markers = r.get("code_lock_markers") or []
            if not markers:
                continue
            src = (REPO_ROOT / r["file"]).read_text(encoding="utf-8-sig")
            for mk in markers:
                self.assertIn(mk, src, f"Missing lock marker {mk!r} in {r['file']}")

    def test_06_local_sqlite_exempt_d1only_deleted_untouched_and_phase1_non_wiring(self) -> None:
        # 1. tools/finlab_rights_adjustment.py AST proves zero D1/PG/network imports, uses sqlite3 for replay(),
        #    and exposes PG16 SQL emitter functions + --dialect d1|pg (SA Decision #3).
        for rel in ITEM_B_LOCAL_SQLITE_EXEMPT_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertIn("def first_stored_pg_sql(", src)
            self.assertIn("def build_rights_adjustment_pg_sql(", src)
            self.assertIn("--dialect", src)
            tree = ast.parse(src, filename=rel)
            imported: set[str] = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.update(a.name for a in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.add(node.module)
            self.assertIn("sqlite3", imported)
            for bad in ("psycopg", "psycopg2", "asyncpg", "services.d1_domain_client", "services.d1_client", "httpx"):
                self.assertNotIn(bad, imported, f"Forbidden import {bad} in {rel}")

        # 2. D1-only files have ZERO PG_SQL symbols (untouched per SPEC); deleted-on-main files stay deleted
        for rel in ITEM_B_DELETED_ON_MAIN_FILES:
            self.assertFalse((REPO_ROOT / rel).exists(), f"{rel} was deleted by PR #888")
        for rel in ITEM_B_D1ONLY_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotRegex(src, r"\b[A-Z][A-Z0-9_]*_PG_SQL\b", f"Untouched file {rel} contains PG SQL")

        # 3. Phase 1 non-wiring: none of the 10 migrated files import pgNativeRouting / pg_native_routing
        for rel in ITEM_B_MIGRATED_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("pgNativeRouting", src, f"Phase 1 non-wiring violated in {rel}")
            self.assertNotIn("pg_native_routing", src, f"Phase 1 non-wiring violated in {rel}")

    def test_07_d1_sql_matches_verbatim_production_source(self) -> None:
        pairs = load_all_item_b_sql_pairs(REPO_ROOT)
        for sid, p in sorted(pairs.items()):
            # Skip dynamic IN-clause / multi-table / split-semicolon / f-string expanded statements
            if (
                "IN (?,?)" in p.d1_sql
                or sid.startswith("uo.finlab_stats_")
                or sid == "uo.shard_stocks_scan"
                or sid.startswith("deploy_preflight.learning_s12_cold_")
                or sid == "finlab_bf.canonical_lineage_storage_probe"
                or p.file.endswith(".py")
            ):
                continue
            src = (REPO_ROOT / p.file).read_text(encoding="utf-8-sig")
            self.assertIn(p.d1_sql, src, f"{sid}: catalog D1 text not found verbatim in {p.file}")


if __name__ == "__main__":
    unittest.main()
