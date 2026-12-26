#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-ng`) + Card #979 (P7 Query Perf):
Offline CI coverage, SQL semantic parity, A10 legacy_rowid guard, NULLS LAST/FIRST
guard, F1 non-domain allowlist ratchet, SPEC concurrency lock metadata check,
Card #979 pg_rules_lint zero-PG-error check, SPEC #7 live SHA lockfile check,
and Phase 1 unwired guardrails (runs WITHOUT PG16).
"""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TOOLS_CLOUDSQL_DIR = REPO_ROOT / "tools" / "cloudsql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TOOLS_CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p1_learning_ng_sql_catalog import (  # noqa: E402
    NG_ALL_FILES,
    audit_ng_non_domain_sql,
    build_ng_sha_lock_entries,
    load_all_ng_dual_sql,
    load_ng_lock_sql,
    load_ng_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import pg_rules_lint as lint  # noqa: E402


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_ng_parity_sha_lock.json"
WRITE_LOCKS_PATH = CLOUDSQL_DIR / "sql_write_locks.json"
INVENTORY_PATH = CLOUDSQL_DIR / "all_sql_inventory.json"
P7_PARTIAL_INDEX_MIGRATION = (
    CLOUDSQL_DIR / "pg_migrations" / "pg_only" / "0001_learning_p7_r33_partial_index.sql"
)

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[a-z_][a-z0-9_]*\.)?\*", re.IGNORECASE)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


class TestP1LearningNgCoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ng_dual_sql(REPO_ROOT)
        cls.variants = load_ng_secondary_variants(REPO_ROOT)
        cls.locks = load_ng_lock_sql(REPO_ROOT)
        cls.inventory = json.loads(INVENTORY_PATH.read_text(encoding="utf-8"))
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("learning", "market", "paper")
        }

    def test_100_percent_inventory_coverage_86_statements(self) -> None:
        ng_set = set(NG_ALL_FILES)
        inv_keys = {
            st["statement_key"]
            for st in self.inventory["statements"]
            if st["file"] in ng_set
        }
        self.assertEqual(len(inv_keys), 86, f"Expected 86 statements in 954-ng, got {len(inv_keys)}")
        self.assertEqual(set(self.catalog.keys()), inv_keys)

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        violations = audit_ng_non_domain_sql(REPO_ROOT)
        self.assertEqual(violations, [], f"Non-domain SQL violations: {violations}")

    def test_a10_zero_select_star_in_pg_sql(self) -> None:
        all_specs = list(self.catalog.values()) + list(self.variants.values())
        for spec in all_specs:
            stripped = _strip_single_quoted(spec.pg_sql)
            self.assertIsNone(
                _SELECT_STAR_RE.search(stripped),
                f"A10 violation: SELECT * forbidden in PG SQL ({spec.statement_key} / {spec.pg_symbol})",
            )

    def test_placeholder_arity_and_contiguous_pg_params(self) -> None:
        for sk, spec in self.catalog.items():
            d1_q = _strip_single_quoted(spec.d1_sql).count("?")
            pg_nums = {int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(spec.pg_sql))}
            if pg_nums:
                self.assertEqual(
                    pg_nums,
                    set(range(1, max(pg_nums) + 1)),
                    f"Non-contiguous PG placeholders in {sk}: {sorted(pg_nums)}",
                )
            self.assertEqual(
                len(pg_nums),
                d1_q,
                f"Placeholder count mismatch in {sk} ({spec.pg_symbol}): d1={d1_q} pg={len(pg_nums)}",
            )

    def test_all_lock_constants_valid_64bit_or_for_update_with_timeout(self) -> None:
        self.assertEqual(len(self.locks), 6)
        for name, sql in self.locks.items():
            if "TIMEOUT" in name:
                self.assertIn("SET LOCAL lock_timeout", sql)
            elif "FOR_UPDATE" in name:
                self.assertIn("FOR UPDATE", sql)
                self.assertIn("ORDER BY", sql)
            else:
                self.assertIn("pg_advisory_xact_lock(hashtextextended(", sql)

    def test_spec_concurrency_locks_registered_and_present_in_code(self) -> None:
        lock_cfg = json.loads(WRITE_LOCKS_PATH.read_text(encoding="utf-8"))
        ng_set = set(NG_ALL_FILES)
        ng_rules = [r for r in lock_cfg["rules"] if r["file"] in ng_set]
        self.assertGreaterEqual(len(ng_rules), 3)
        for rule in ng_rules:
            self.assertTrue(rule.get("lock_timeout"), f"Missing lock_timeout in {rule['file']}")
            markers = rule.get("code_lock_markers", [])
            self.assertTrue(markers, f"Missing code_lock_markers in {rule['file']}")
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8")
            for marker in markers:
                self.assertIn(marker, src, f"Missing lock marker {marker!r} in {rule['file']}")

        # Verify zero requires_lock=True writes in 954-ng lack a lock in committed inventory
        for st in self.inventory["statements"]:
            if st["file"] in ng_set and st["requires_lock"]:
                self.assertTrue(bool(st["lock"]), f"954-ng write missing lock: {st['statement_key']}")

    def test_card_979_p7_partial_index_migration_omits_role_pool_and_uses_concurrently(self) -> None:
        self.assertTrue(P7_PARTIAL_INDEX_MIGRATION.is_file())
        sql = P7_PARTIAL_INDEX_MIGRATION.read_text(encoding="utf-8")
        # Strip comments for predicate verification
        code_only = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
        self.assertIn("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pred_p7_r33_valid_pg", code_only)
        self.assertIn("ON learning.predictions", code_only)
        self.assertIn("position('r33-roster-isotonic-v1' in forecast_data) > 0", code_only)
        self.assertIn("forecast_data IS JSON OBJECT", code_only)
        self.assertIn("indisvalid", code_only, "Online CONCURRENTLY SQL must guard and readback-verify indisvalid!")
        self.assertNotIn("role", code_only.lower(), "SPEC prohibits role='pool' in partial index predicate!")

        # CR r1 delivery #1: partial index MUST also be registered in build_pg_ddl.PG_ONLY_INDEXES (20_indexes.sql)
        import build_pg_ddl as bpd
        learning_pg_only = bpd.PG_ONLY_INDEXES.get("learning", ())
        names = [x["name"] for x in learning_pg_only]
        self.assertIn("idx_pred_p7_r33_valid_pg", names)
        p7_ddl = next(x["ddl"] for x in learning_pg_only if x["name"] == "idx_pred_p7_r33_valid_pg")
        self.assertNotIn("role", p7_ddl.lower())
        self.assertIn("IS JSON OBJECT", p7_ddl)

    def test_card_979_pg_rules_lint_zero_pg_errors_on_all_15_ng_files(self) -> None:
        report = lint.scan_repo(REPO_ROOT, explicit_paths=list(NG_ALL_FILES), dialect_filter="pg")
        self.assertEqual(
            report["findings"],
            [],
            f"pg_rules_lint reported PG findings on 954-ng files: {report['findings']}",
        )
        # Also verify PG009 lock symmetry & PG001..PG010 pair rules across entire 954-ng catalog!
        self.assertEqual(lint.lint_write_locks_symmetry(REPO_ROOT), [])
        exemptions = lint.load_exemptions()
        tbd, dbt = lint.inv.load_all_domain_tables(REPO_ROOT)
        pair_findings = []
        for sk, spec in sorted(self.catalog.items()):
            pair_findings.extend(
                lint.lint_dual_sql_pair(
                    statement_key=sk,
                    d1_sql=spec.d1_sql,
                    pg_sql=spec.pg_sql,
                    rel_path=spec.file,
                    function=spec.function,
                    tables_by_domain=tbd,
                    domains_by_table=dbt,
                    exemptions=exemptions,
                )
            )
        self.assertEqual(pair_findings, [], f"pg_rules_lint pair findings on 954-ng: {pair_findings}")

    def test_spec_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        self.assertTrue(LOCKFILE_PATH.is_file(), f"Missing SHA lockfile: {LOCKFILE_PATH}")
        entries = build_ng_sha_lock_entries(REPO_ROOT)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"SHA lockfile mismatch: {errs}")

    def test_phase1_unwired_contract_no_new_pg_routing_imports_in_ng_files(self) -> None:
        for rel in NG_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertNotIn("pg_client", src, f"Phase 1 unwired breach: pg_client referenced in {rel}")
            self.assertNotIn("routedExecute", src, f"Phase 1 unwired breach: routedExecute referenced in {rel}")


if __name__ == "__main__":
    unittest.main()
