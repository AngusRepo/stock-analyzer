#!/usr/bin/env python3
"""Card #955 Closure Item C: 6-Domain Batch vs SQL Inventory Auto-Coverage Ratchet Tests.

Verifies (offline, without PostgreSQL or `worker/node_modules`):
  1. Full 6-domain + P0 + multi_domain + system_meta coverage ratchet passes GREEN on
     both committed `all_sql_inventory.json` and live repo scan (`live_scan=True`).
  2. Negative mutation RED #1: injecting 1 unregistered SQL statement into an existing
     real production file (`worker/src/lib/twNewsIngest.ts`) MUST FAIL RED and report
     the exact `file:line`, `domain`, and `statement_key`.
  3. Negative mutation RED #2: injecting 1 unregistered SQL statement into a new file
     absent from `batches.json` (`worker/src/lib/unregisteredCoverageProbe.ts`) MUST FAIL
     RED with `UNBATCHED` and exact `file:line`.
  4. Negative mutation RED #3: injecting 1 unregistered SQL statement into an existing
     known-incomplete batch file (`worker/src/lib/updateOrchestrator.ts` in `955-wait`)
     MUST FAIL RED with exact `file:line` (proving statement-key ratchet, zero file wildcard).
  5. Monotonicity & shrink-only enforcement: growing `batch_inventory_known_incomplete.json`
     or changing `zero_by` MUST FAIL RED; `shrink_known_incomplete_allowlist` refuses to run
     if any uncovered statement exists and monotonically shrinks when statements become covered.
  6. Local-SQLite exemption AST guard: adding a D1/PG import or `_PG_SQL` symbol to an
     `exempt_non_d1_local_sqlite` file (`ml-controller/services/screener_core_replay.py`)
     MUST FAIL RED.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import check_batch_inventory_coverage as cov  # noqa: E402
import p0_pilot_sql_catalog as p0_cat  # noqa: E402

_P0_PILOT_FILES: tuple[str, ...] = tuple(
    sorted({spec.file for spec in p0_cat.load_all_pilot_dual_sql().values()})
)


def _allowlist_overlay_gaps(overlay: Path) -> None:
    """Allowlist whatever the unmodified overlay does not cover (it carries only two catalogs), so these tests
    keep working while the real allowlist shrinks to zero."""
    path = overlay / "scripts" / "cloudsql" / "batch_inventory_known_incomplete.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    batches = data["incomplete_batches"]
    for gap in cov.check_batch_inventory_coverage(overlay, live_scan=True)["uncovered"]:
        batches.setdefault(gap["batch"], {"allowed_statement_keys": []})["allowed_statement_keys"].append(gap["statement_key"])
    data["baseline_max_incomplete_statements"] = sum(len(b["allowed_statement_keys"]) for b in batches.values())
    data["baseline_max_incomplete_batches"] = len(batches)
    path.write_text(json.dumps(data), encoding="utf-8")


def _build_minimal_overlay(td: Path, overrides: dict[str, str]) -> Path:
    """Create an isolated temp repo overlay containing the real schemas, catalogs, batches,
    P0 pilot files, and target production files (with `overrides` applied) so `live_scan=True`
    runs the real `inventory_all_sql` + `check_batch_inventory_coverage` pipeline without touching
    any file in the real worktree.
    """
    overlay = td / "repo"
    overlay.mkdir(parents=True, exist_ok=True)

    # Symlink worker/domain-schemas/*.sql (needed by inventory_all_sql.load_all_domain_tables)
    dst_schemas = overlay / "worker" / "domain-schemas"
    dst_schemas.mkdir(parents=True, exist_ok=True)
    for sql_file in (REPO_ROOT / "worker" / "domain-schemas").glob("*.sql"):
        os.symlink(sql_file, dst_schemas / sql_file.name)

    # Copy scripts/cloudsql config + catalogs
    dst_cs = overlay / "scripts" / "cloudsql"
    dst_cs.mkdir(parents=True, exist_ok=True)
    for fname in (
        "batches.json",
        "batch_inventory_known_incomplete.json",
        "sql_write_locks.json",
        "inventory_all_sql.py",
        "p0_pilot_sql_catalog.py",
        "p2_market_core_closure_a_sql_catalog.py",
        "pg_read_draft_generator.py",
        "scan_domain_writers.py",
        "scan_types.py",
        "schema_logical.py",
        "sqlite_expr_to_pg.py",
    ):
        src = REPO_ROOT / "scripts" / "cloudsql" / fname
        if src.is_file():
            shutil.copy2(src, dst_cs / fname)

    # Copy required production files for P0 + Closure A catalogs & local-SQLite exemption AST checks
    base_prod_files = sorted(
        set(
            [
                *_P0_PILOT_FILES,
                "worker/src/lib/haltedHoldings.ts",
                "worker/src/lib/rotcToListedAudit.ts",
                "worker/src/lib/twNewsIngest.ts",
                "worker/src/lib/updateOrchestrator.ts",
                "ml-controller/services/news_sentiment_buckets.py",
                "ml-controller/services/payload_builder.py",
                "ml-controller/services/screener_core_replay.py",
                "ml-controller/services/retention_archive.py",
            ]
        )
    )
    for rel in base_prod_files:
        src = REPO_ROOT / rel
        if src.is_file():
            dst = overlay / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)

    _allowlist_overlay_gaps(overlay)

    for rel, content in overrides.items():
        dst = overlay / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(content, encoding="utf-8")

    return overlay


_FAKE_CATALOG = '''
from dataclasses import dataclass

@dataclass(frozen=True)
class Pair:
    statement_key: str
    d1_sql: str = "SELECT 1"
    pg_sql: str = "SELECT 1"

def {loader}(repo_root=None):
    return {{"a": Pair({key!r})}}
'''


class TestBatchInventoryCoverageRatchet(unittest.TestCase):
    def test_01_committed_and_live_repo_pass_6domain_ratchet(self) -> None:
        res_comm = cov.check_batch_inventory_coverage(REPO_ROOT, live_scan=False)
        self.assertTrue(res_comm["ok"], f"Committed ratchet failed: {res_comm['errors'][:10]}")
        self.assertEqual(res_comm["unbatched_count"], 0)
        self.assertEqual(res_comm["uncovered_count"], 0)
        self.assertEqual(res_comm["zero_by"], "2027-01-08")
        self.assertGreaterEqual(res_comm["covered_statements"], 112)
        for dom in ("learning", "market", "core", "ops", "paper", "research", "execution"):
            self.assertIn(dom, res_comm["by_domain"], f"Domain {dom} missing from ratchet report")
            self.assertGreater(res_comm["by_domain"][dom]["total"], 0)

        # Also verify live scan of the real repo matches cleanly
        res_live = cov.check_batch_inventory_coverage(REPO_ROOT, live_scan=True)
        self.assertTrue(res_live["ok"], f"Live-scan ratchet failed: {res_live['errors'][:10]}")
        self.assertEqual(res_live["total_statements"], res_comm["total_statements"])

    def test_02_negative_inject_unregistered_sql_in_real_migrated_file_fails_red(self) -> None:
        target = "worker/src/lib/twNewsIngest.ts"
        orig_text = (REPO_ROOT / target).read_text(encoding="utf-8-sig")
        injected_line = len(orig_text.splitlines()) + 3
        mutated_text = (
            orig_text
            + "\n\nexport const UNREGISTERED_PROBE_SQL = `SELECT id FROM stock_prices WHERE date = ? LIMIT 1`\n"
        )
        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(Path(td), {target: mutated_text})
            res = cov.check_batch_inventory_coverage(overlay, live_scan=True)
            self.assertFalse(res["ok"], "Injecting 1 unregistered SQL into a real prod file MUST fail RED")
            self.assertEqual(res["uncovered_count"], 1, f"Expected exactly 1 uncovered stmt, got: {res['uncovered']}")
            hit = res["uncovered"][0]
            self.assertEqual(hit["file"], target)
            self.assertEqual(hit["domain"], "market")
            self.assertEqual(hit["line"], injected_line)
            self.assertTrue(
                any(f"{target}:{injected_line}" in err for err in res["errors"]),
                f"Error output must cite exact file:line ({target}:{injected_line}); got {res['errors']}",
            )

    def test_03_negative_inject_unregistered_sql_in_unbatched_file_fails_red(self) -> None:
        new_file = "worker/src/lib/unregisteredCoverageProbe.ts"
        code = (
            "// Synthetic unregistered file not present in batches.json\n"
            "export const ROGUE_QUERY = `\n"
            "  SELECT symbol FROM stocks WHERE listing_market = 'TWSE'\n"
            "`\n"
        )
        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(Path(td), {new_file: code})
            res = cov.check_batch_inventory_coverage(overlay, live_scan=True)
            self.assertFalse(res["ok"], "SQL in a file missing from batches.json MUST fail RED")
            self.assertEqual(res["unbatched_count"], 1)
            hit = res["unbatched"][0]
            self.assertEqual(hit["file"], new_file)
            self.assertEqual(hit["domain"], "core")
            self.assertGreaterEqual(hit["line"], 2)
            self.assertTrue(
                any(f"UNBATCHED {new_file}:{hit['line']}" in err for err in res["errors"]),
                f"Expected UNBATCHED file:line error; got {res['errors']}",
            )

    def test_04_negative_inject_unregistered_sql_in_incomplete_batch_file_fails_red(self) -> None:
        target = "worker/src/lib/updateOrchestrator.ts"
        orig_text = (REPO_ROOT / target).read_text(encoding="utf-8-sig")
        injected_line = len(orig_text.splitlines()) + 3
        mutated_text = (
            orig_text
            + "\n\nexport const ROGUE_INCOMPLETE_BATCH_SQL = `SELECT symbol FROM stocks WHERE market = ?`\n"
        )
        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(Path(td), {})
            self.assertTrue(cov.check_batch_inventory_coverage(overlay, live_scan=True)["ok"])
            (overlay / target).write_text(mutated_text, encoding="utf-8")
            res = cov.check_batch_inventory_coverage(overlay, live_scan=True)
            self.assertFalse(
                res["ok"],
                "Injecting a new SQL statement into a known-incomplete batch file MUST still fail RED",
            )
            self.assertEqual(res["uncovered_count"], 1)
            hit = res["uncovered"][0]
            self.assertEqual(hit["file"], target)
            self.assertTrue(hit["batch"])
            self.assertEqual(hit["line"], injected_line)

    def test_05_monotonicity_and_shrink_only_allowlist_enforcement(self) -> None:
        inc_src = CLOUDSQL_DIR / "batch_inventory_known_incomplete.json"
        orig = json.loads(inc_src.read_text(encoding="utf-8-sig"))

        # (a) Growing allowlist beyond baseline_max_incomplete_statements -> RED
        with tempfile.TemporaryDirectory() as td:
            mut = json.loads(json.dumps(orig))
            first_batch = mut["incomplete_batches"].setdefault("955-wait", {"allowed_statement_keys": []})
            first_batch["allowed_statement_keys"].append("market:read:deadbeefdeadbeef")
            mut_path = Path(td) / "inc_grown.json"
            mut_path.write_text(json.dumps(mut), encoding="utf-8")
            res = cov.check_batch_inventory_coverage(REPO_ROOT, incomplete_path=mut_path, live_scan=False)
            self.assertFalse(res["ok"])
            self.assertTrue(any("monotonicity_violation" in e for e in res["errors"]))

        # (a2) Raising the caps inside the allowlist file in the same edit -> RED (ceiling is in the script)
        with tempfile.TemporaryDirectory() as td:
            mut = json.loads(json.dumps(orig))
            mut["baseline_max_incomplete_statements"] = cov.CEILING_INCOMPLETE_STATEMENTS + 1
            mut_path = Path(td) / "inc_raised.json"
            mut_path.write_text(json.dumps(mut), encoding="utf-8")
            res = cov.check_batch_inventory_coverage(REPO_ROOT, incomplete_path=mut_path, live_scan=False)
            self.assertTrue(any("ceiling_violation" in e for e in res["errors"]))

        # (b) Bad zero_by deadline -> RED
        with tempfile.TemporaryDirectory() as td:
            mut = json.loads(json.dumps(orig))
            mut["zero_by"] = "2027-12-31"
            mut_path = Path(td) / "inc_bad_date.json"
            mut_path.write_text(json.dumps(mut), encoding="utf-8")
            res = cov.check_batch_inventory_coverage(REPO_ROOT, incomplete_path=mut_path, live_scan=False)
            self.assertFalse(res["ok"])
            self.assertTrue(any("zero_by_invalid" in e for e in res["errors"]))

        # (c) shrink_known_incomplete_allowlist shrinks cleanly when an allowlisted key becomes covered
        with tempfile.TemporaryDirectory() as td:
            mut_inc = json.loads(json.dumps(orig))
            # Pick one allowlisted key and mark it migrated_verified in a temp inventory copy
            if not mut_inc["incomplete_batches"]:
                return  # every batch is done: nothing left to shrink
            target_batch = max(mut_inc["incomplete_batches"], key=lambda b: len(mut_inc["incomplete_batches"][b]["allowed_statement_keys"]))
            sample_key = mut_inc["incomplete_batches"][target_batch]["allowed_statement_keys"][0]
            mut_inc_path = Path(td) / "inc_shrink.json"
            mut_inc_path.write_text(json.dumps(mut_inc), encoding="utf-8")

            inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
            for st in inv_data["statements"]:
                if st["statement_key"] == sample_key:
                    st["pg_native_status"] = "migrated_verified"
                    break
            mut_inv_path = Path(td) / "inv_shrink.json"
            mut_inv_path.write_text(json.dumps(inv_data), encoding="utf-8")

            out = cov.shrink_known_incomplete_allowlist(
                REPO_ROOT, inventory_path=mut_inv_path, incomplete_path=mut_inc_path
            )
            self.assertTrue(out["ok"])
            self.assertEqual(out["removed_keys"], 1)
            self.assertEqual(out["remaining_statements"], orig["baseline_max_incomplete_statements"] - 1)
            shrunk = json.loads(mut_inc_path.read_text(encoding="utf-8"))
            self.assertEqual(shrunk["baseline_max_incomplete_statements"], orig["baseline_max_incomplete_statements"] - 1)
            self.assertNotIn(sample_key, shrunk["incomplete_batches"][target_batch]["allowed_statement_keys"])

    def test_07_catalogs_of_every_batch_naming_style_are_recognised(self) -> None:
        key = "paper:read:0123456789abcdef"
        for loader in ("load_all_b2_dual_sql", "load_batch1_dual_sql", "load_all_batch1_sql_pairs"):
            for suffix in ("", "::variant", ":table", "#2"):
                with self.subTest(loader=loader, suffix=suffix), tempfile.TemporaryDirectory() as td:
                    cs = Path(td) / "scripts" / "cloudsql"
                    cs.mkdir(parents=True)
                    (cs / "fake_sql_catalog.py").write_text(
                        _FAKE_CATALOG.format(loader=loader, key=key + suffix), encoding="utf-8"
                    )
                    self.assertEqual(cov.discover_catalog_covered_keys(Path(td))[0], {key})
        with tempfile.TemporaryDirectory() as td:
            cs = Path(td) / "scripts" / "cloudsql"
            cs.mkdir(parents=True)
            (cs / "fake_sql_catalog.py").write_text(_FAKE_CATALOG.format(loader="read_pairs", key=key), encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "catalog_without_inventory_keys:fake_sql_catalog.py"):
                cov.discover_catalog_covered_keys(Path(td))

    def test_08_d1_only_statement_needs_its_own_written_reason(self) -> None:
        target = "worker/src/lib/updateOrchestrator.ts"
        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(Path(td), {})
            cs = overlay / "scripts" / "cloudsql"
            inc_path, b_path = cs / "batch_inventory_known_incomplete.json", cs / "batches.json"
            inc = json.loads(inc_path.read_text(encoding="utf-8"))
            batches = json.loads(b_path.read_text(encoding="utf-8"))["batches"]
            batch = next(b for b, entries in batches.items() if any(e["file"] == target for e in entries))
            key = next(
                s["statement_key"] for s in cov.inv.build_inventory(overlay)["statements"] if s["file"] == target
            )
            inc["incomplete_batches"][batch]["allowed_statement_keys"].remove(key)
            inc_path.write_text(json.dumps(inc), encoding="utf-8")
            self.assertEqual(cov.check_batch_inventory_coverage(overlay, live_scan=True)["uncovered_count"], 1)
            for reason, ok in (("only used to rebuild D1", True), ("  ", False)):
                batches = json.loads(b_path.read_text(encoding="utf-8"))
                entry = next(e for e in batches["batches"][batch] if e["file"] == target)
                entry["non_pg_statements"] = {key: reason}
                b_path.write_text(json.dumps(batches), encoding="utf-8")
                self.assertIs(cov.check_batch_inventory_coverage(overlay, live_scan=True)["ok"], ok, reason)

    def test_06_local_sqlite_exempt_ast_guard_catches_pg_or_d1_leak(self) -> None:
        target = "ml-controller/services/screener_core_replay.py"
        orig_text = (REPO_ROOT / target).read_text(encoding="utf-8-sig")

        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(
                Path(td),
                {target: orig_text + "\nSCREENER_LEAK_PG_SQL = 'SELECT 1 FROM core.stocks'\n"},
            )
            res = cov.check_batch_inventory_coverage(overlay, live_scan=True)
            self.assertFalse(res["ok"])
            self.assertTrue(any("exempt_local_sqlite_has_pg_sql_symbol" in e for e in res["errors"]))

        with tempfile.TemporaryDirectory() as td:
            overlay = _build_minimal_overlay(
                Path(td),
                {target: "from services.d1_domain_client import D1DataDomain\n" + orig_text},
            )
            res = cov.check_batch_inventory_coverage(overlay, live_scan=True)
            self.assertFalse(res["ok"])
            self.assertTrue(any("exempt_local_sqlite_forbidden_import" in e for e in res["errors"]))


if __name__ == "__main__":
    unittest.main()
