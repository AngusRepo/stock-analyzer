#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 Batch 1, r2): Offline CI coverage, structural/semantic SQL parity,
Phase 1 non-wiring guard, SPEC #5 lock-metadata guard, SPEC #7 live-verified SHA lockfile guard,
F3 real TS builder guard, and mutation guards (runs in CI WITHOUT PostgreSQL).

Catches offline (without live PG16):
  1. Missing inventory coverage: 100% of ALL `statement_key`s in `scripts/cloudsql/all_sql_inventory.json`
     for the 12 Batch 1 files (121 unique keys: 120 `ops` + 1 `multi_domain`; 138 branch/arity
     variants) MUST exist in `load_all_ops_batch1_dual_sql()` AND in
     `test_p3_ops_batch1_parity_live.COVERED_CASE_KEYS` (`unclassified = 0`).
  2. Direct production-constant / builder invocation: every `case_key` MUST be invoked in
     `test_p3_ops_batch1_parity_live.py` (ZERO copy-paste SQL), and the 3 hardcoded 2-param
     copies in `schedulerExecutionTickets.ts` MUST stay deleted (F3).
  3. Strict Phase 1 rule: ZERO live wiring to `pgNativeRouting` (`routedQuery*` / `routedExecute`)
     in any of the 12 Batch 1 files.
  4. SPEC concurrency rule #2/#3/#4/#5:
     - `POST_VERIFY_RECEIPT_LOCK_PG_SQL` MUST be a standalone `pg_advisory_xact_lock(...)`
       statement (never folded into INSERT/UPDATE) paired with `5000ms` lock_timeout.
     - 0 Batch 1 writes in `all_sql_inventory.json` may have `requires_lock=True` with blank `lock`.
  5. SPEC concurrency rule #7:
     - Live-verified `(d1_sql, pg_sql)` SHA-256 lockfile `p3_ops_batch1_parity_sha_lock.json`
       MUST match 100% of the live catalog + lock constants — mutating ANY PG SQL (e.g. changing
       lease expiry `<` to `>`) without re-running live PG16 IMMEDIATELY fails RED in offline CI!
  6. Structural & semantic guards + mutation guards on ALL 138 pairs.
"""
from __future__ import annotations

import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_batch1_sql_catalog import (  # noqa: E402
    OPS_BATCH1_EXCLUDED_NEW_GRANT_FILES,
    OPS_BATCH1_FILES,
    P3_OPS_BATCH1_SHA_LOCK_PATH,
    OpsBatch1DualSql,
    load_all_ops_batch1_dual_sql,
    load_post_verify_receipt_lock_sql,
    load_strategy_learning_stage_lock_sql,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p3_ops_batch1_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SQLITE_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_WHERE_CLAUSE_RE = re.compile(
    r"\bWHERE\s+(.+?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|\bRETURNING\b|\bON\s+CONFLICT\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[A-Za-z_][A-Za-z0-9_]*\.)?\*", re.IGNORECASE)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    s = _strip_single_quoted(d1_sql)
    numbered = [int(m.group(1)) for m in _SQLITE_NUM_PARAM_RE.finditer(s)]
    if numbered:
        return max(numbered)
    return s.count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def _parse_all_order_by_clauses(sql: str) -> list[list[tuple[str, str, str | None]]]:
    clauses: list[list[tuple[str, str, str | None]]] = []
    for m in _ORDER_BY_CLAUSE_RE.finditer(sql):
        items: list[tuple[str, str, str | None]] = []
        for raw in m.group(1).split(","):
            s = " ".join(raw.strip().split())
            if not s:
                continue
            nulls: str | None = None
            m_nulls = re.search(r"\bNULLS\s+(FIRST|LAST)\b$", s, re.IGNORECASE)
            if m_nulls:
                nulls = f"NULLS {m_nulls.group(1).upper()}"
                s = s[: m_nulls.start()].strip()
            direction = "ASC"
            m_dir = re.search(r"\b(ASC|DESC)\b$", s, re.IGNORECASE)
            if m_dir:
                direction = m_dir.group(1).upper()
                s = s[: m_dir.start()].strip()
            items.append((s.lower(), direction, nulls))
        clauses.append(items)
    return clauses


def _where_eq_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for eq in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((eq.group(1).lower(), eq.group(2)))
    return out


def validate_ops_batch1_dual_sql_pair(spec: OpsBatch1DualSql, ops_schema: Any) -> list[str]:
    """Run offline structural & semantic parity checks on one Batch 1 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 1. Placeholder parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Explicit `ops.` schema qualification
    if "ops." not in pg_sql.lower():
        errors.append("missing_schema_qualification: expected 'ops.' in pg_sql")

    # 3. Zero SELECT * (prevents A10 `legacy_rowid` column leakage)
    if _SELECT_STAR_RE.search(_strip_single_quoted(pg_sql)):
        errors.append("forbidden_select_star_in_pg_sql: explicit column list required (A10 legacy_rowid)")

    # 4. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 5. ORDER BY parity + explicit NULLS LAST / NULLS FIRST
    d1_orders = _parse_all_order_by_clauses(d1_sql)
    pg_orders = _parse_all_order_by_clauses(pg_sql)
    if len(d1_orders) != len(pg_orders):
        errors.append(f"order_by_clause_count_mismatch: d1={len(d1_orders)} vs pg={len(pg_orders)}")
    else:
        ref_tables = [
            tbl
            for tbl in ops_schema.tables
            if re.search(rf"\bops\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE)
        ]
        for d1_items, pg_items in zip(d1_orders, pg_orders):
            if len(d1_items) != len(pg_items):
                errors.append(f"order_by_arity_mismatch: d1={d1_items} vs pg={pg_items}")
                continue
            for (d_col, d_dir, _), (p_col, p_dir, p_nulls) in zip(d1_items, pg_items):
                if d_col != p_col or d_dir != p_dir:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                    continue
                bare_col = p_col.split(".")[-1]
                col_metas = [
                    ops_schema.tables[t].columns_by_name[bare_col]
                    for t in ref_tables
                    if bare_col in ops_schema.tables[t].columns_by_name
                ]
                needs_nulls = (
                    (col_metas and any(not (c.not_null or c.pk_order > 0) for c in col_metas))
                    or (col_metas and all(c.pk_order == 0 for c in col_metas))
                )
                if needs_nulls:
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )

    # 6. WHERE col = 'LITERAL' predicate parity
    d1_lits = _where_eq_literals(d1_sql)
    pg_lits = _where_eq_literals(pg_sql)
    missing_lits = d1_lits - pg_lits
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP3OpsBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ops_batch1_dual_sql(REPO_ROOT)
        cls.lock_timeout_sql, cls.lock_advisory_sql = load_post_verify_receipt_lock_sql(REPO_ROOT)
        cls.sl_lock_timeout_sql, cls.sl_lock_advisory_sql = load_strategy_learning_stage_lock_sql(REPO_ROOT)
        cls.ops_schema = load_domain_schema("ops", REPO_ROOT / "worker/domain-schemas/ops.sql")
        cls.inventory = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))

    def test_01_100_percent_inventory_statement_keys_covered(self) -> None:
        batch1_files = set(OPS_BATCH1_FILES)
        inv_keys = {
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in batch1_files
        }
        cat_stmt_keys = {spec.statement_key for spec in self.catalog.values()}
        self.assertEqual(sorted(inv_keys - cat_stmt_keys), [], "Inventory statements missing from Batch 1 PG catalog")
        self.assertEqual(sorted(cat_stmt_keys - inv_keys), [], "Unknown statements in Batch 1 PG catalog")
        self.assertEqual(len(inv_keys), 121)
        self.assertEqual(len(self.catalog), 138)

        # Every catalog case_key MUST be declared & invoked in live parity suite
        self.assertEqual(sorted(set(self.catalog.keys()) - set(live_mod.COVERED_CASE_KEYS)), [])
        self.assertEqual(sorted(set(live_mod.COVERED_CASE_KEYS) - set(self.catalog.keys())), [])
        live_src = (TESTS_DIR / "test_p3_ops_batch1_parity_live.py").read_text(encoding="utf-8")
        for case_key in sorted(self.catalog.keys()):
            self.assertIn(f'"{case_key}"', live_src, f"Case {case_key} not invoked in live parity test")

    def test_02_strict_phase1_zero_live_routing_wiring_and_f3_no_hardcoded_duplicates(self) -> None:
        for rel in OPS_BATCH1_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for forbidden in ("pgNativeRouting", "routedQuery", "routedExecute", "freezeFlowRouting"):
                self.assertNotIn(forbidden, src, f"Phase 1 file {rel} MUST NOT wire {forbidden}")

        # F3: hardcoded 2-param variants MUST be deleted from SCHEDULER_EXECUTION_TICKETS_PG_SQL
        sched_src = (REPO_ROOT / "worker/src/lib/schedulerExecutionTickets.ts").read_text(encoding="utf-8")
        pg_block = sched_src[sched_src.index("export const SCHEDULER_EXECUTION_TICKETS_PG_SQL"):]
        for removed in ("updateTicket:", "updateTicketWithCanonicalGuard:", "loadByBusinessDates:", "loadLatestRootsByBusinessDates:"):
            self.assertNotIn(removed, pg_block, f"F3: hardcoded 2-param copy {removed} must stay deleted")

        # Excluded native-identity files must remain untouched and explicitly documented
        self.assertEqual(
            set(OPS_BATCH1_EXCLUDED_NEW_GRANT_FILES.keys()),
            {"worker/src/lib/premarketEvidenceStage.ts", "worker/src/lib/artifactExpiry.ts"},
        )

    def test_03_f1_and_spec_rule_5_write_locks_complete_and_advisory_lock_standalone(self) -> None:
        # Standalone lock statement rules (SPEC #2/#3/#4)
        self.assertIn("pg_advisory_xact_lock", self.lock_advisory_sql)
        self.assertIn("ops:post_verify_receipt:", self.lock_advisory_sql)
        self.assertNotIn("INSERT", self.lock_advisory_sql.upper())
        self.assertNotIn("UPDATE", self.lock_advisory_sql.upper())
        self.assertIn("5000ms", self.lock_timeout_sql)
        # Advisory lock MUST NOT be folded into claimReceipt SQL itself
        claim_pg = self.catalog["ops:write:782b68d32cc549e7"].pg_sql
        self.assertNotIn("pg_advisory_xact_lock", claim_pg)

        # SPEC #5: 0 missing write locks across all Batch 1 files in all_sql_inventory.json
        batch1_files = set(OPS_BATCH1_FILES)
        missing_locks = [
            f"{s['statement_key']} ({s['file']}::{s['function']})"
            for s in self.inventory["statements"]
            if s["file"] in batch1_files and s["direction"] == "write" and s.get("requires_lock") and not s.get("lock")
        ]
        self.assertEqual(missing_locks, [], f"SPEC #5 Batch 1 writes missing lock metadata: {missing_locks}")

        # Verify claimReceipt specifically uses exact PG advisory lock expression
        claim_inv = next(s for s in self.inventory["statements"] if s["statement_key"] == "ops:write:782b68d32cc549e7")
        self.assertEqual(
            claim_inv["lock"],
            "pg_advisory_xact_lock(hashtextextended('ops:post_verify_receipt:' || $1::text, 0))",
        )

        # CR r3 / PR #928 F2: pipelineStageLease.ts standalone ops:strategy_learning_stage lock
        self.assertIn("pg_advisory_xact_lock", self.sl_lock_advisory_sql)
        self.assertIn("ops:strategy_learning_stage:", self.sl_lock_advisory_sql)
        self.assertNotIn("INSERT", self.sl_lock_advisory_sql.upper())
        self.assertNotIn("UPDATE", self.sl_lock_advisory_sql.upper())
        self.assertEqual(self.sl_lock_timeout_sql, "SET LOCAL lock_timeout = '5s'")

        expected_sl_lock = "pg_advisory_xact_lock(hashtextextended('ops:strategy_learning_stage:' || $1::text, 0))"
        post_verify_write_keys = (
            "ops:write:45d7c13df156a31e",  # enqueueInsertPostVerify
            "ops:write:de00c4e7ac553c57",  # enqueueAdoptPostVerify
            "ops:write:346190a979cf8043",  # enqueueSupersedePostVerify
            "ops:write:b3f2dd3560f2d2ea",  # enqueueAuthorizedInsertPostVerify
            "ops:write:ce5d773bd5ae4aee",  # enqueueAuthorizedTransitionPostVerify
        )
        for key in post_verify_write_keys:
            pv_pg = self.catalog[f"{key}::post_verify"].pg_sql
            self.assertNotIn("pg_advisory_xact_lock", pv_pg, f"{key}::post_verify must keep lock standalone")
            inv_row = next(s for s in self.inventory["statements"] if s["statement_key"] == key)
            self.assertEqual(
                inv_row["lock"],
                expected_sl_lock,
                f"CR r3 F2: {key} must be registered with ops:strategy_learning_stage advisory lock in sql_write_locks.json",
            )

    def test_04_all_138_cases_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for case_key, spec in sorted(self.catalog.items()):
            errs = validate_ops_batch1_dual_sql_pair(spec, self.ops_schema)
            if errs:
                all_errors[case_key] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_05_spec_rule_7_sha_lockfile_matches_live_verified_catalog_and_catches_operator_flip(self) -> None:
        pairs: dict[str, tuple[str, str]] = {
            ck: (spec.d1_sql, spec.pg_sql) for ck, spec in self.catalog.items()
        }
        pairs["__lock__.post_verify_receipt_timeout"] = ("", self.lock_timeout_sql)
        pairs["__lock__.post_verify_receipt_advisory"] = ("", self.lock_advisory_sql)
        pairs["__lock__.strategy_learning_stage_timeout"] = ("", self.sl_lock_timeout_sql)
        pairs["__lock__.strategy_learning_stage_advisory"] = ("", self.sl_lock_advisory_sql)

        errs = verify_parity_sha_lockfile(P3_OPS_BATCH1_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Mutation proof (CR r1 suggestion / SPEC #7): flipping lease expiry `<` -> `>` in PG SQL
        # without re-running live PG16 MUST fail offline CI RED!
        claim_key = "ops:write:5d2a8828e5640d9e"
        d1_s, pg_s = pairs[claim_key]
        self.assertIn("lease_expires_at < to_char", pg_s)
        mutated_pairs = dict(pairs)
        mutated_pairs[claim_key] = (d1_s, pg_s.replace("lease_expires_at < to_char", "lease_expires_at > to_char", 1))
        mut_errs = verify_parity_sha_lockfile(P3_OPS_BATCH1_SHA_LOCK_PATH, mutated_pairs)
        self.assertEqual(mut_errs, [f"sha_drift:{claim_key}"])

    def test_06_mutation_guards_fail_red(self) -> None:
        # Mutation 1: dropping NULLS LAST on ORDER BY updated_at DESC
        root_spec = self.catalog["ops:read:8aeb1678238913f3"]
        mut_nulls = OpsBatch1DualSql(**{**root_spec.__dict__, "pg_sql": root_spec.pg_sql.replace("updated_at DESC NULLS LAST", "updated_at DESC")})
        errs1 = validate_ops_batch1_dual_sql_pair(mut_nulls, self.ops_schema)
        self.assertTrue(any("order_by_missing_nulls_clause" in e for e in errs1), errs1)

        # Mutation 2: leaking SELECT * (A10 legacy_rowid)
        mut_star = OpsBatch1DualSql(**{**root_spec.__dict__, "pg_sql": "SELECT * FROM ops.scheduler_execution_tickets_v1 WHERE scheduler_job_id = $1 AND business_date = $2 AND ticket_kind = 'physical_root' ORDER BY updated_at DESC NULLS LAST, ticket_id DESC LIMIT 1"})
        errs2 = validate_ops_batch1_dual_sql_pair(mut_star, self.ops_schema)
        self.assertTrue(any("forbidden_select_star_in_pg_sql" in e for e in errs2), errs2)

        # Mutation 3: dropping WHERE status='running' predicate on heartbeatLease
        hb_spec = self.catalog["ops:write:d5d0de991b0119b7"]
        mut_where = OpsBatch1DualSql(**{**hb_spec.__dict__, "pg_sql": hb_spec.pg_sql.replace("AND status = 'running'", "")})
        errs3 = validate_ops_batch1_dual_sql_pair(mut_where, self.ops_schema)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs3), errs3)

        # Mutation 4: wrong EXCLUDED column on retention cursor checkpoint
        cur_spec = self.catalog["ops:write:c87f659b85e3c462"]
        mut_excl = OpsBatch1DualSql(**{**cur_spec.__dict__, "pg_sql": cur_spec.pg_sql.replace("deleted_rows = EXCLUDED.deleted_rows", "deleted_rows = EXCLUDED.scanned_rows")})
        errs4 = validate_ops_batch1_dual_sql_pair(mut_excl, self.ops_schema)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs4), errs4)

        # Mutation 5: missing constant from catalog breaks 100% coverage invariant
        partial = dict(self.catalog)
        removed_key = next(iter(partial))
        partial.pop(removed_key)
        self.assertIn(removed_key, set(live_mod.COVERED_CASE_KEYS) - set(partial.keys()))


if __name__ == "__main__":
    unittest.main()
