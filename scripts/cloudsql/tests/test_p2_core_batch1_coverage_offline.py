#!/usr/bin/env python3
"""Card #955 (P2 `market+core` Phase 1 Batch 1, r2): Offline CI coverage, SQL semantic parity,
SPEC concurrency lock & SHA-256 lockfile enforcement, Phase 1 non-wiring guard, and mutation
guard tests (runs in CI WITHOUT PostgreSQL).

Catches offline (without needing live PG16):
  1. 100% inventory accounting: EVERY `statement_key` in `scripts/cloudsql/all_sql_inventory.json`
     belonging to the 12 Batch 1 files is EITHER in the verified parity catalog (79/79) OR
     explicitly tracked in `DESIGN_CHANGE_REQUIRED_STATEMENTS` (2 `system_meta` reads in
     `screenerSeedPersistence.ts` — CR r1 F2, total 81/81, missing = 0, overlap = 0).
  2. 100% live parity suite coverage: EVERY verified catalog `statement_id` (84/84) MUST appear
     in `test_p2_core_batch1_parity_live.COVERED_STATEMENT_IDS` and be invoked in the live test.
  3. SPEC concurrency rule #7 (SHA-256 lockfile): `p2_core_batch1_parity_sha_lock.json` MUST
     match every `(d1_sql, pg_sql)` pair in the catalog; mutating ANY PG SQL or D1 SQL without
     re-running live PG16 parity FAILS RED!
  4. SPEC concurrency rule #5 (`lock` column): EVERY write statement in `all_sql_inventory.json`
     belonging to the 12 Batch 1 files MUST have a non-empty `lock` and `lock_rationale` (0 blank).
  5. Structural & semantic SQL parity across all 84 verified Batch 1 pairs:
     - Placeholder count parity (`?` vs max `$N`).
     - Schema qualification (`core.` / `market.`).
     - `ON CONFLICT DO UPDATE` `EXCLUDED.<col>` self-alignment.
     - `ORDER BY` prefix column & direction parity (allowing deterministic trailing tie-breakers
       such as `, stock_id ASC` / `, score DESC, id ASC`) + mandatory `NULLS LAST` (DESC) /
       `NULLS FIRST` (ASC) on nullable columns AND `sv_compat.sqlite_date(...)` expressions.
     - `WHERE col = 'LITERAL'` predicate parity.
     - Zero SQLite `rowid` leakage in PG SQL.
  6. Mutation guards (including SHA lockfile drift mutation!).
  7. Phase 1 non-wiring guard: Batch 1 files MUST NOT wire into `pgNativeRouting` /
     `pg_native_routing`.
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

from p2_core_batch1_sql_catalog import (  # noqa: E402
    BATCH1_FILES,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    Batch1SqlPair,
    load_all_batch1_sql_pairs,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p2_core_batch1_parity_live as live_mod  # noqa: E402

SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_core_batch1_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_WHERE_CLAUSE_RE = re.compile(
    r"\bWHERE\s+(.+?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|\bRETURNING\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def _parse_order_items(sql: str) -> list[tuple[str, str, str | None]]:
    matches = list(_ORDER_BY_CLAUSE_RE.finditer(sql))
    if not matches:
        return []
    clause = matches[-1].group(1)
    items: list[tuple[str, str, str | None]] = []
    for raw in clause.split(","):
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
    return items


def _where_eq_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for eq in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((eq.group(1).lower(), eq.group(2)))
    return out


def validate_batch1_sql_pair(spec: Batch1SqlPair, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one Batch 1 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    dom = spec.domain

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Schema qualification in PG SQL
    if f"{dom}." not in pg_sql.lower():
        errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 4. ORDER BY prefix column & direction parity (allowing deterministic trailing tie-breakers)
    #    + mandatory NULLS LAST/FIRST on every nullable column in pg_order
    schema = schemas[dom]
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if len(pg_order) < len(d1_order):
        errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")
    else:
        for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order):
            if d_col != p_col or d_dir != p_dir:
                errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
        ref_tables = [
            tbl
            for tbl in schema.tables
            if re.search(rf"\b{re.escape(dom)}\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE)
        ]
        for p_col, p_dir, p_nulls in pg_order:
            bare_col = p_col.split(".")[-1]
            col_metas = [
                schema.tables[t].columns_by_name[bare_col]
                for t in ref_tables
                if bare_col in schema.tables[t].columns_by_name
            ]
            if col_metas and any(not (c.not_null or c.pk_order > 0) for c in col_metas):
                expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                if p_nulls != expected_nulls:
                    errors.append(
                        f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                    )

    # Window-function `ORDER BY sv_compat.sqlite_date(...) DESC` requires `NULLS LAST`
    for wm in re.finditer(r"sv_compat\.sqlite_date\([^)]+\)\s+(DESC|ASC)(?:\s+NULLS\s+(FIRST|LAST))?", pg_sql, re.IGNORECASE):
        wdir = wm.group(1).upper()
        wnulls = f"NULLS {wm.group(2).upper()}" if wm.group(2) else None
        expected = "NULLS LAST" if wdir == "DESC" else "NULLS FIRST"
        if wnulls != expected:
            errors.append(f"window_sqlite_date_missing_nulls_clause: {wm.group(0)!r} expected {expected}")

    # 5. WHERE col = 'LITERAL' predicate parity
    d1_lits = _where_eq_literals(d1_sql)
    pg_lits = _where_eq_literals(pg_sql)
    missing_lits = d1_lits - pg_lits
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    # 6. Zero SQLite `rowid` leakage in PG SQL
    if re.search(r"\browid\b", _strip_single_quoted(pg_sql), re.IGNORECASE):
        errors.append("sqlite_rowid_forbidden_in_pg_sql")

    return errors


class TestP2CoreBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch1_sql_pairs(REPO_ROOT)
        cls.schemas = {
            "core": load_domain_schema("core", REPO_ROOT / "worker/domain-schemas/core.sql"),
            "market": load_domain_schema("market", REPO_ROOT / "worker/domain-schemas/market.sql"),
        }
        inv_data = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        cls.inventory_batch1_rows = [
            row for row in inv_data["statements"] if row["file"] in BATCH1_FILES
        ]
        cls.inventory_batch1_keys = {row["statement_key"] for row in cls.inventory_batch1_rows}

    def test_100_percent_inventory_statement_keys_accounted_with_f2_design_change(self) -> None:
        verified_inv_keys = {spec.inventory_key for spec in self.catalog.values()}
        design_change_keys = set(DESIGN_CHANGE_REQUIRED_STATEMENTS.keys())

        # F2: design_change_required statements MUST NOT be counted as parity-verified
        self.assertEqual(sorted(verified_inv_keys & design_change_keys), [])
        self.assertEqual(len(design_change_keys), 2)
        self.assertEqual(len(verified_inv_keys), 79)

        accounted = verified_inv_keys | design_change_keys
        missing = sorted(self.inventory_batch1_keys - accounted)
        extra = sorted(accounted - self.inventory_batch1_keys)
        self.assertEqual(missing, [], f"Inventory statement_keys missing from Batch 1 accounting: {missing}")
        self.assertEqual(extra, [], f"Stale inventory statement_keys in Batch 1 accounting: {extra}")
        self.assertEqual(len(self.inventory_batch1_keys), 81)

    def test_100_percent_catalog_coverage_in_live_parity_suite(self) -> None:
        catalog_ids = set(self.catalog.keys())
        covered_ids = set(live_mod.COVERED_STATEMENT_IDS)
        missing = sorted(catalog_ids - covered_ids)
        extra = sorted(covered_ids - catalog_ids)
        self.assertEqual(missing, [], f"Batch 1 statements missing from live parity suite: {missing}")
        self.assertEqual(extra, [], f"Stale statement_ids in live parity suite: {extra}")
        self.assertEqual(len(catalog_ids), 84)

        live_src = (TESTS_DIR / "test_p2_core_batch1_parity_live.py").read_text(encoding="utf-8")
        for stmt_id in sorted(catalog_ids):
            self.assertIn(f'"{stmt_id}"', live_src, f"Statement {stmt_id} not invoked in live parity test")

    def test_spec_concurrency_rule_5_zero_blank_locks_on_batch1_writes(self) -> None:
        writes = [row for row in self.inventory_batch1_rows if row["direction"] == "write"]
        self.assertEqual(len(writes), 28)
        blank_locks = [row["statement_key"] for row in writes if not (row.get("lock") or "").strip()]
        blank_rationales = [row["statement_key"] for row in writes if not (row.get("lock_rationale") or "").strip()]
        self.assertEqual(blank_locks, [], f"Batch 1 writes missing SPEC rule #5 `lock`: {blank_locks}")
        self.assertEqual(blank_rationales, [], f"Batch 1 writes missing `lock_rationale`: {blank_rationales}")

    def test_lock_constants_really_lock_with_5s_timeout(self) -> None:
        """The SHA lockfile covers parity pairs only, so pin the lock and timeout SQL text here."""
        for rel, prefix in (
            ("tools/materialize_external_evidence_once.py", "UPSERT_EXTERNAL"),
            ("tools/repair_finlab_taxonomy_owner.py", "REPAIR_TAXONOMY"),
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn(f"\n{prefix}_LOCK_TIMEOUT_PG_SQL = \"SET LOCAL lock_timeout = '5s'\"\n", src)
            self.assertIn(f'\n{prefix}_LOCK_PG_SQL = "SELECT pg_advisory_xact_lock(hashtext($1::text))"\n', src)

    def test_spec_concurrency_rule_7_sha_lockfile_matches_and_catches_drift(self) -> None:
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Mutation proof (CR r1 Suggestion 1): mutating PG SQL (`<=` -> `<`) without re-running live FAILS RED!
        mutated_pairs = dict(pairs)
        d1_s, pg_s = mutated_pairs["market.hmm_inputs.trading_sessions"]
        self.assertIn("session_date <=", pg_s)
        mutated_pairs["market.hmm_inputs.trading_sessions"] = (d1_s, pg_s.replace("session_date <=", "session_date <", 1))
        mut_errs = verify_parity_sha_lockfile(SHA_LOCK_PATH, mutated_pairs)
        self.assertEqual(mut_errs, ["sha_drift:market.hmm_inputs.trading_sessions"])

    def test_all_84_pairs_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_id, spec in sorted(self.catalog.items()):
            errs = validate_batch1_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_id] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_offline_mutation_guards_fail_red(self) -> None:
        # Mutation 1: break ON CONFLICT EXCLUDED column alignment
        spec_ups = self.catalog["core.market_risk_mat.stress_v2_upsert"]
        mut_ups = Batch1SqlPair(
            **{**spec_ups.__dict__, "pg_sql": spec_ups.pg_sql.replace("score = EXCLUDED.score", "score = EXCLUDED.level")}
        )
        errs1 = validate_batch1_sql_pair(mut_ups, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs1), errs1)

        # Mutation 2: drop NULLS FIRST on nullable stock_tags.tag_type / source ORDER BY
        spec_tags = self.catalog["market.repair_taxonomy.owner_audit_legacy_tags"]
        mut_tags = Batch1SqlPair(
            **{**spec_tags.__dict__, "pg_sql": spec_tags.pg_sql.replace("tag_type ASC NULLS FIRST", "tag_type ASC")}
        )
        errs2 = validate_batch1_sql_pair(mut_tags, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs2), errs2)

        # Mutation 3: drop NULLS LAST on window sv_compat.sqlite_date(as_of_date) DESC
        spec_win = self.catalog["market.finlab_taxonomy.load_primary_industries"]
        mut_win = Batch1SqlPair(
            **{**spec_win.__dict__, "pg_sql": spec_win.pg_sql.replace("DESC NULLS LAST", "DESC")}
        )
        errs3 = validate_batch1_sql_pair(mut_win, self.schemas)
        self.assertTrue(any("window_sqlite_date_missing_nulls_clause" in e for e in errs3), errs3)

        # Mutation 4: reverse ORDER BY direction on HMM index prices
        spec_hmm = self.catalog["market.hmm_inputs.index_prices"]
        mut_hmm = Batch1SqlPair(
            **{**spec_hmm.__dict__, "pg_sql": spec_hmm.pg_sql.replace("ORDER BY date DESC", "ORDER BY date ASC")}
        )
        errs4 = validate_batch1_sql_pair(mut_hmm, self.schemas)
        self.assertTrue(any("order_by_mismatch" in e for e in errs4), errs4)

        # Mutation 5: drop WHERE literal predicate
        spec_del = self.catalog["market.repair_taxonomy.cleanup_delete_concept_runs"]
        mut_del = Batch1SqlPair(
            **{**spec_del.__dict__, "pg_sql": spec_del.pg_sql.replace("WHERE tag_type = 'concept'", "")}
        )
        errs5 = validate_batch1_sql_pair(mut_del, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs5), errs5)

    def test_phase1_non_wiring_guard(self) -> None:
        """Phase 1 strict rule: Batch 1 files MUST NOT wire into pgNativeRouting / pg_native_routing."""
        for rel in BATCH1_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for forbidden in ("pgNativeRouting", "pg_native_routing", "routedQuery", "routed_query", "routed_execute"):
                self.assertNotIn(forbidden, src, f"Phase 1 violation: {rel} must not wire {forbidden}")


if __name__ == "__main__":
    unittest.main()
