#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 2 — `956-b2`): Offline CI coverage, structural/semantic parity,
write-lock, and SHA-256 lockfile ratchet guardrails (runs in CI WITHOUT PostgreSQL).

Catches offline:
  1. 100% of all 97 `all_sql_inventory.json` statement_keys across all 26 `956-b2` files are
     accounted for: 95 real D1/Cloud SQL statements (+ 1 explicit-producer branch in
     `strategyLearningRunState.ts` = 96 PG-translated statements, 103 branch/arity cases) loaded
     from live production source and invoked in `test_p3_ops_b2_parity_live.py`, PLUS 2 explicitly
     exempted local ephemeral temp-dir `sqlite3` PRAGMA statements in `retention_history_keys.py`
     (CR r1 S3: zero fake PG SQL).
  2. Strict additive-only guard: ZERO live `ops` PG routing wiring in any of the 26 files.
  3. SPEC concurrency rules #2–#5:
     - All 5 advisory lock pairs (`SET LOCAL lock_timeout = '5s'` +
       `SELECT pg_advisory_xact_lock(hashtextextended(..., 0))`) are standalone statements
       (never folded into INSERT/UPDATE).
     - 0 `956-b2` writes in `all_sql_inventory.json` have `requires_lock=True` with blank `lock`.
  4. SPEC concurrency rule #7:
     - Live-verified `(d1_sql, pg_sql)` SHA-256 lockfile `p3_ops_b2_parity_sha_lock.json`
       MUST match 100% of all 103 cases + 10 lock SQL entries (113 total) — mutating ANY PG SQL
       without re-running live PG16 IMMEDIATELY fails RED in offline CI!
  5. Structural & semantic parity guards + mutation proofs on all 103 pairs (placeholders,
     schema qualification, zero `SELECT *`, `ON CONFLICT` column self-alignment, `ORDER BY` +
     `NULLS LAST/FIRST`, `WHERE` literal predicates, CR r1 F1 `pg_index` boolean preflight).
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
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_b2_sql_catalog import (  # noqa: E402
    EXTRA_STRATEGY_LEARNING_KEY,
    OPS_B2_FILES,
    P3_OPS_B2_SHA_LOCK_PATH,
    OpsB2DualSql,
    load_all_ops_b2_dual_sql,
    load_ops_b2_exempt_sql,
    load_ops_b2_lock_sql,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p3_ops_b2_parity_live as live_mod  # noqa: E402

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


def validate_ops_b2_dual_sql_pair(spec: OpsB2DualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one `956-b2` `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Explicit schema qualification in PG SQL (exempt system_meta: pg_indexes & local sqlite PRAGMA)
    if spec.domain != "system_meta":
        if spec.domain == "multi_domain":
            if "learning." not in pg_sql.lower() or "ops." not in pg_sql.lower():
                errors.append("missing_schema_qualification: expected both 'learning.' and 'ops.' in multi_domain pg_sql")
        elif f"{spec.domain}." not in pg_sql.lower():
            errors.append(f"missing_schema_qualification: expected '{spec.domain}.' in pg_sql")

    # 3. Zero SELECT * (prevents A10 `legacy_rowid` column leakage)
    if _SELECT_STAR_RE.search(_strip_single_quoted(pg_sql)):
        errors.append("forbidden_select_star_in_pg_sql: explicit column list required (A10 legacy_rowid)")

    # 4. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 5. ORDER BY parity + NULLS LAST / NULLS FIRST on nullable columns
    d1_orders = _parse_all_order_by_clauses(d1_sql)
    pg_orders = _parse_all_order_by_clauses(pg_sql)
    if len(d1_orders) != len(pg_orders):
        errors.append(f"order_by_clause_count_mismatch: d1={len(d1_orders)} vs pg={len(pg_orders)}")
    else:
        for d1_items, pg_items in zip(d1_orders, pg_orders):
            # Card #1044: allow trailing deterministic PG tie-breaker columns (`table_name ASC`, `legacy_rowid ASC`).
            cmp_pg = list(pg_items)
            while len(cmp_pg) > len(d1_items) and cmp_pg[-1] in (
                ("legacy_rowid", "ASC", None),
                ("table_name", "ASC", None),
            ):
                cmp_pg.pop()
            if len(d1_items) != len(cmp_pg):
                errors.append(f"order_by_arity_mismatch: d1={d1_items} vs pg={pg_items}")
                continue
            for (d_col, d_dir, _), (p_col, p_dir, p_nulls) in zip(d1_items, cmp_pg):
                if d_col != p_col or d_dir != p_dir:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                    continue
                bare_col = p_col.split(".")[-1]
                # Check nullability across all referenced tables
                col_metas = []
                for dom_name, schema in schemas.items():
                    for tbl_name, tbl in schema.tables.items():
                        if re.search(rf"\b{re.escape(dom_name)}\.{re.escape(tbl_name)}\b", pg_sql, re.IGNORECASE):
                            if bare_col in tbl.columns_by_name:
                                col_metas.append(tbl.columns_by_name[bare_col])
                if col_metas and any(not (c.not_null or c.pk_order > 0) for c in col_metas):
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )

    # 6. WHERE col = 'LITERAL' predicate parity (exempt sqlite_master -> pg_indexes)
    if spec.domain != "system_meta":
        d1_lits = _where_eq_literals(d1_sql)
        pg_lits = _where_eq_literals(pg_sql)
        missing_lits = d1_lits - pg_lits
        if missing_lits:
            errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP3OpsB2CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ops_b2_dual_sql(REPO_ROOT)
        cls.exempt = load_ops_b2_exempt_sql(REPO_ROOT)
        cls.locks = load_ops_b2_lock_sql(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("ops", "learning", "market")
        }
        cls.inventory = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))

    def test_01_100_percent_inventory_statement_keys_covered(self) -> None:
        b2_files = set(OPS_B2_FILES)
        self.assertEqual(len(b2_files), 26)
        inv_keys = {
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in b2_files
        }
        cat_inv_keys = {
            spec.statement_key
            for spec in self.catalog.values()
            if not spec.statement_key.startswith("extra:")
        }
        exempt_keys = set(self.exempt.keys())
        self.assertEqual(sorted(cat_inv_keys & exempt_keys), [], "Statement keys cannot be both verified and exempt")
        accounted_keys = cat_inv_keys | exempt_keys
        self.assertEqual(sorted(inv_keys - accounted_keys), [], "Inventory statements missing from 956-b2 catalog/exemptions")
        self.assertEqual(sorted(accounted_keys - inv_keys), [], "Unknown statements in 956-b2 catalog/exemptions")
        self.assertEqual(len(inv_keys), 97)
        self.assertEqual(len(cat_inv_keys), 95, "CR r1 S3: 95 real D1/PG verified statements")
        self.assertEqual(len(exempt_keys), 2, "CR r1 S3: 2 local ephemeral SQLite PRAGMA exemptions")
        self.assertIn(EXTRA_STRATEGY_LEARNING_KEY, self.catalog)
        self.assertEqual(len(self.catalog), 103)

        # CR r1 F1: preflightActiveReferenceIndex MUST query pg_index (boolean), never pg_indexes.indexdef text
        preflight_pg = self.catalog["system_meta:read:05e649069d02e0be"].pg_sql
        self.assertIn("pg_index", preflight_pg)
        self.assertIn("indisvalid", preflight_pg)
        self.assertIn("AS index_ready", preflight_pg)
        self.assertNotIn("pg_indexes", preflight_pg)
        self.assertNotIn("indexdef", preflight_pg)

        # Every catalog case_key MUST be declared & invoked in live parity suite
        self.assertEqual(sorted(set(self.catalog.keys()) - set(live_mod.COVERED_CASE_KEYS)), [])
        self.assertEqual(sorted(set(live_mod.COVERED_CASE_KEYS) - set(self.catalog.keys())), [])
        live_src = (TESTS_DIR / "test_p3_ops_b2_parity_live.py").read_text(encoding="utf-8")
        for case_key in sorted(self.catalog.keys()):
            if case_key == EXTRA_STRATEGY_LEARNING_KEY:
                self.assertIn("EXTRA_STRATEGY_LEARNING_KEY", live_src)
            else:
                self.assertIn(f'"{case_key}"', live_src, f"Case {case_key} not invoked in live parity test")

    def test_02_strict_additive_only_zero_ops_routing_wiring(self) -> None:
        for rel in OPS_B2_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            if rel.endswith(".ts"):
                for forbidden in ("pgNativeRouting", "routedQuery", "routedExecute", "freezeFlowRouting"):
                    self.assertNotIn(forbidden, src, f"Additive-only 956-b2 TS file {rel} MUST NOT wire {forbidden}")
            else:
                for forbidden in ("routed_query", "routed_execute", "routed_batch_execute"):
                    self.assertNotIn(forbidden, src, f"Additive-only 956-b2 Python file {rel} MUST NOT wire {forbidden}")

    def test_03_spec_rules_2_to_5_write_locks_complete_and_standalone(self) -> None:
        self.assertEqual(
            sorted(self.locks.keys()),
            [
                "allocator_ev_feature_archive",
                "data_domain_formal_cutover",
                "premarket_readiness_settle",
                "strategy_learning_stage",
                "workers_ai_debate_budget",
            ],
        )
        for lk_name, (_rel, to_sql, adv_sql) in self.locks.items():
            self.assertEqual(to_sql, "SET LOCAL lock_timeout = '5s'", f"Lock {lk_name} must use 5s lock_timeout")
            self.assertIn("pg_advisory_xact_lock(hashtextextended('ops:", adv_sql)
            self.assertNotIn("INSERT", adv_sql.upper())
            self.assertNotIn("UPDATE", adv_sql.upper())

        # No advisory lock may be folded into DML statements themselves
        for ck, spec in self.catalog.items():
            self.assertNotIn("pg_advisory_xact_lock", spec.pg_sql, f"Advisory lock folded into DML {ck}")

        # SPEC #5: 0 missing write locks across all 26 956-b2 files in all_sql_inventory.json
        b2_files = set(OPS_B2_FILES)
        missing_locks = [
            f"{s['statement_key']} ({s['file']}::{s['function']})"
            for s in self.inventory["statements"]
            if s["file"] in b2_files and s["direction"] == "write" and s.get("requires_lock") and not s.get("lock")
        ]
        self.assertEqual(missing_locks, [], f"SPEC #5 956-b2 writes missing lock metadata: {missing_locks}")

    def test_04_all_103_cases_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for case_key, spec in sorted(self.catalog.items()):
            errs = validate_ops_b2_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[case_key] = errs
        self.assertEqual(all_errors, {}, f"Offline 956-b2 SQL parity violations: {all_errors}")

    def test_05_spec_rule_7_sha_lockfile_matches_live_verified_catalog_and_catches_mutations(self) -> None:
        pairs: dict[str, tuple[str, str]] = {
            ck: (spec.d1_sql, spec.pg_sql) for ck, spec in self.catalog.items()
        }
        for lk_name, (_rel, to_sql, adv_sql) in sorted(self.locks.items()):
            pairs[f"__lock__.{lk_name}.timeout"] = ("", to_sql)
            pairs[f"__lock__.{lk_name}.advisory"] = ("", adv_sql)

        errs = verify_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Real mutation proof 1: flipping lease expiry `<` -> `>` in claimStrategyLearningPage MUST fail RED!
        claim_key = "ops:write:6904585200be0de0"
        d1_s, pg_s = pairs[claim_key]
        self.assertIn("lease_expires_at < to_char", pg_s)
        mut1 = dict(pairs)
        mut1[claim_key] = (d1_s, pg_s.replace("lease_expires_at < to_char", "lease_expires_at > to_char", 1))
        self.assertEqual(verify_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, mut1), [f"sha_drift:{claim_key}"])

        # Real mutation proof 2: flipping `<=` -> `>=` on workers_ai_debate_budget RESERVE_SQL MUST fail RED!
        res_key = "ops:write:420b8be28f54d955"
        r_d1, r_pg = pairs[res_key]
        self.assertIn("<= $7::double precision", r_pg)
        mut2 = dict(pairs)
        mut2[res_key] = (r_d1, r_pg.replace("<= $7::double precision", ">= $7::double precision", 1))
        self.assertEqual(verify_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, mut2), [f"sha_drift:{res_key}"])

        # Real mutation proof 3: changing advisory lock key MUST fail RED!
        lk_key = "__lock__.strategy_learning_stage.advisory"
        mut3 = dict(pairs)
        mut3[lk_key] = ("", pairs[lk_key][1].replace("ops:strategy_learning_stage:", "ops:wrong_key:"))
        self.assertEqual(verify_parity_sha_lockfile(P3_OPS_B2_SHA_LOCK_PATH, mut3), [f"sha_drift:{lk_key}"])

    def test_06_structural_mutation_guards_fail_red(self) -> None:
        # Mutation 1: leaking SELECT * (A10 legacy_rowid)
        wk_spec = self.catalog["ops:read:332d9c0e0840f85b"]
        mut_star = OpsB2DualSql(**{**wk_spec.__dict__, "pg_sql": "SELECT * FROM ops.weekly_audit_reports WHERE report_date = $1"})
        errs1 = validate_ops_b2_dual_sql_pair(mut_star, self.schemas)
        self.assertTrue(any("forbidden_select_star_in_pg_sql" in e for e in errs1), errs1)

        # Mutation 2: wrong EXCLUDED column on webhook_log upsert
        rf_spec = self.catalog["ops:write:7f512b45c6c0b495"]
        mut_excl = OpsB2DualSql(**{**rf_spec.__dict__, "pg_sql": rf_spec.pg_sql.replace("status = EXCLUDED.status", "status = EXCLUDED.source")})
        errs2 = validate_ops_b2_dual_sql_pair(mut_excl, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs2), errs2)

        # Mutation 3: dropping WHERE literal predicate `stage = 'post_verify_chain'`
        pv_spec = self.catalog["ops:read:a552ea9995be3f1f"]
        mut_where = OpsB2DualSql(**{**pv_spec.__dict__, "pg_sql": pv_spec.pg_sql.replace("AND stage = 'post_verify_chain'", "")})
        errs3 = validate_ops_b2_dual_sql_pair(mut_where, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs3), errs3)

        # Mutation 4: reversing ORDER BY DESC -> ASC
        pc_spec = self.catalog["ops:read:1d0813af3d144229"]
        mut_ord = OpsB2DualSql(**{**pc_spec.__dict__, "pg_sql": pc_spec.pg_sql.replace("business_date DESC", "business_date ASC")})
        errs4 = validate_ops_b2_dual_sql_pair(mut_ord, self.schemas)
        self.assertTrue(any("order_by_mismatch" in e for e in errs4), errs4)


if __name__ == "__main__":
    unittest.main()
