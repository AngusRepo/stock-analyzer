#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1): Offline CI coverage, structural parity,
Phase 1 isolation, and mutation guardrails (runs in CI WITHOUT PostgreSQL).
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

from p4_paper_batch1_sql_catalog import (  # noqa: E402
    BATCH1_FILES,
    PaperBatch1DualSql,
    load_batch1_dual_sql,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
import test_p4_paper_batch1_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_ORDER_BY_CLAUSE_RE = re.compile(
    r"\bORDER\s+BY\s+(.+?)(?=\bLIMIT\b|\bOFFSET\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_WHERE_CLAUSE_RE = re.compile(
    r"\bWHERE\s+(.+?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|\bRETURNING\b|\bON\s+CONFLICT\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_FORBIDDEN_PG_SQLITE_SYNTAX = (
    re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    re.compile(r"\bNOT\s+INDEXED\b", re.IGNORECASE),
    re.compile(r"\bjson_each\s*\(", re.IGNORECASE),
    re.compile(r"\bdatetime\s*\(\s*'now'", re.IGNORECASE),
)

# Aggregate aliases in ORDER BY that can evaluate to NULL and therefore MUST declare NULLS LAST/FIRST
_NULLABLE_AGG_ORDER_ALIASES = frozenset({"last_seen"})


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    # Ignore SQLite JSON operator `->` / `json_extract` — `?` in SQLite SQL outside quotes is always bind param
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


def validate_batch1_dual_sql_pair(spec: PaperBatch1DualSql, schemas: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    dom = spec.domain
    schema = schemas[dom]

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Schema qualification in PG SQL
    if f"{dom}." not in pg_sql.lower():
        errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. Forbidden SQLite-only syntax in PG SQL
    for pat in _FORBIDDEN_PG_SQLITE_SYNTAX:
        if pat.search(pg_sql):
            errors.append(f"forbidden_sqlite_syntax_in_pg: {pat.pattern}")

    # 4. ORDER BY parity + explicit NULLS LAST / NULLS FIRST on nullable/aggregate columns
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if len(d1_order) != len(pg_order):
        errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")
    else:
        ref_tables = [
            tbl
            for tbl in schema.tables
            if re.search(rf"\b{re.escape(dom)}\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE)
        ]
        for (d_col, d_dir, _), (p_col, p_dir, p_nulls) in zip(d1_order, pg_order):
            if d_col != p_col or d_dir != p_dir:
                errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                continue
            bare_col = p_col.split(".")[-1]
            col_metas = [
                schema.tables[t].columns_by_name[bare_col]
                for t in ref_tables
                if bare_col in schema.tables[t].columns_by_name
            ]
            is_nullable = (
                bare_col in _NULLABLE_AGG_ORDER_ALIASES
                or (bool(col_metas) and any(not (c.not_null or c.pk_order > 0) for c in col_metas))
            )
            if is_nullable:
                expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                if p_nulls != expected_nulls:
                    errors.append(
                        f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                    )

    # 5. WHERE col = 'LITERAL' predicate parity
    d1_lits = _where_eq_literals(d1_sql)
    pg_lits = _where_eq_literals(pg_sql)
    missing_lits = d1_lits - pg_lits
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP4PaperBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_batch1_dual_sql(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("paper", "core", "ops")
        }

    def test_100_percent_inventory_and_live_parity_coverage(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        inv_keys = {s["statement_key"] for s in inv["statements"] if s["file"] in set(BATCH1_FILES)}
        catalog_inv_keys = {k for k, v in self.catalog.items() if v.in_inventory}
        self.assertEqual(inv_keys, catalog_inv_keys, "Catalog inventory keys mismatch all_sql_inventory.json")
        self.assertEqual(len(inv_keys), 91)
        self.assertEqual(len(self.catalog), 92)

        covered = set(live_mod.COVERED_STATEMENT_KEYS)
        self.assertEqual(set(self.catalog.keys()), covered)

        live_src = (TESTS_DIR / "test_p4_paper_batch1_parity_live.py").read_text(encoding="utf-8")
        for stmt_key in sorted(self.catalog.keys()):
            self.assertIn(f'"{stmt_key}"', live_src, f"Statement {stmt_key} not invoked in live parity test")

    def test_phase1_scope_excludes_entry_exit_and_routing_files(self) -> None:
        for forbidden in (
            "worker/src/lib/paperEntryTasks.ts",
            "worker/src/lib/paperExitTasks.ts",
            "worker/src/lib/pgNativeRouting.ts",
            "ml-controller/services/pg_native_routing.py",
        ):
            self.assertNotIn(forbidden, BATCH1_FILES)

    def test_all_92_statements_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_key, spec in sorted(self.catalog.items()):
            errs = validate_batch1_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_key] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_mutation_guards_fail_red(self) -> None:
        # Mutation 1: Dropping NULLS LAST on nullable aggregate `last_seen DESC` FAILS RED
        gate_spec = self.catalog["paper:read:5d90121adf177d1d"]
        mut_nulls = PaperBatch1DualSql(
            **{**gate_spec.__dict__, "pg_sql": gate_spec.pg_sql.replace("last_seen DESC NULLS LAST", "last_seen DESC")}
        )
        errs1 = validate_batch1_dual_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs1), errs1)

        # Mutation 2: Dropping `AND side = 'buy'` literal predicate FAILS RED
        cron_spec = self.catalog["paper:read:8034e4181737e499"]
        mut_where = PaperBatch1DualSql(
            **{**cron_spec.__dict__, "pg_sql": cron_spec.pg_sql.replace("AND side = 'buy'", "")}
        )
        errs2 = validate_batch1_dual_sql_pair(mut_where, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs2), errs2)

        # Mutation 3: Breaking placeholder count FAILS RED
        mut_param = PaperBatch1DualSql(
            **{**cron_spec.__dict__, "pg_sql": cron_spec.pg_sql.replace("$1", "'2026-12-25'")}
        )
        errs3 = validate_batch1_dual_sql_pair(mut_param, self.schemas)
        self.assertTrue(any("placeholder_count_mismatch" in e for e in errs3), errs3)

        # Mutation 4: Removing a production PG constant FAILS RED in catalog loader
        with tempfile.TemporaryDirectory() as td:
            td_root = Path(td)
            # Symlink repo files except paperRescoreTasks.ts where we remove the PG constant
            (td_root / "scripts").symlink_to(REPO_ROOT / "scripts")
            (td_root / "ml-controller").symlink_to(REPO_ROOT / "ml-controller")
            (td_root / "ml-service").symlink_to(REPO_ROOT / "ml-service")
            (td_root / "tools").symlink_to(REPO_ROOT / "tools")
            (td_root / "worker" / "src" / "lib").mkdir(parents=True)
            (td_root / "worker" / "domain-schemas").symlink_to(REPO_ROOT / "worker" / "domain-schemas")
            (td_root / "worker" / "src" / "monitoring").symlink_to(REPO_ROOT / "worker" / "src" / "monitoring")
            for p in (REPO_ROOT / "worker" / "src" / "lib").iterdir():
                target = td_root / "worker" / "src" / "lib" / p.name
                if p.name == "paperRescoreTasks.ts":
                    broken = re.sub(
                        r"export const PAPER_RESCORE_OPEN_POSITIONS_PG_SQL = `[\s\S]*?`",
                        "",
                        p.read_text(encoding="utf-8"),
                    )
                    target.write_text(broken, encoding="utf-8")
                else:
                    target.symlink_to(p)
            with self.assertRaises(ValueError) as ctx:
                load_batch1_dual_sql(td_root)
            self.assertIn("PAPER_RESCORE_OPEN_POSITIONS_PG_SQL", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
