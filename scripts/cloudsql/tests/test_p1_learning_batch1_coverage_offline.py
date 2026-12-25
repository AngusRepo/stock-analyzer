#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Offline CI coverage, SQL semantic parity,
A10 legacy_rowid guard, NULLS LAST/FIRST guard, and Phase 1 unwired guardrails
(runs in CI WITHOUT PostgreSQL).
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

from p1_learning_batch1_sql_catalog import (  # noqa: E402
    BATCH1_ALL_FILES,
    Batch1DualSql,
    load_all_batch1_dual_sql,
    load_batch1_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
import test_p1_learning_batch1_parity_live as live_mod  # noqa: E402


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
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[a-z_][a-z0-9_]*\.)?\*", re.IGNORECASE)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def _split_top_level_commas(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    buf: list[str] = []
    for ch in text:
        if ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    if buf:
        parts.append("".join(buf))
    return parts


def _extract_last_order_by_clause(sql: str) -> str:
    """Extract the final ORDER BY clause with parenthesis-aware termination."""
    matches = list(re.finditer(r"\bORDER\s+BY\s+", sql, re.IGNORECASE))
    if not matches:
        return ""
    start = matches[-1].end()
    depth = 0
    i = start
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            if depth == 0:
                break
            depth -= 1
        elif depth == 0:
            if ch == ";":
                break
            if re.match(r"\b(?:LIMIT|OFFSET)\b", sql[i:], re.IGNORECASE):
                break
        i += 1
    return sql[start:i]


def _parse_order_items(sql: str) -> list[tuple[str, str, str | None]]:
    """Extract `(col_expr_lower, direction, nulls_clause_or_none)` from the final ORDER BY."""
    clause = _extract_last_order_by_clause(sql)
    if not clause.strip():
        return []
    items: list[tuple[str, str, str | None]] = []
    for raw in _split_top_level_commas(clause):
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


def _normalize_order_expr(expr: str) -> str:
    s = expr.lower().replace(" ", "")
    s = re.sub(
        r"to_char\(date_trunc\('second',to_timestamp\(round\(\(sv_compat\.julianday\(([^)]+)\)-2440587\.5\)\*86400\.0\*1000\.0\)/1000\.0\)attimezone'utc'\),'yyyy-mm-ddhh24:mi:ss'\)",
        r"datetime(\1)",
        s,
    )
    s = s.replace("sv_compat.sqlite_datetime(", "datetime(")
    s = s.replace("sv_compat.julianday(", "julianday(")
    return s


def _is_nullable_order_expr(pg_expr: str, ref_tables: list[str], schema: Any) -> bool:
    low = pg_expr.lower()
    if any(fn in low for fn in ("sv_compat.sqlite_datetime(", "sv_compat.julianday(", "sv_compat.json_extract(", "to_char(")):
        return True
    bare_col = low.split(".")[-1]
    col_metas = [
        schema.tables[t].columns_by_name[bare_col]
        for t in ref_tables
        if bare_col in schema.tables[t].columns_by_name
    ]
    if col_metas and any(not (c.not_null or c.pk_order > 0) for c in col_metas):
        return True
    return False


def _where_eq_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for eq in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((eq.group(1).lower(), eq.group(2)))
    return out


def _table_has_legacy_rowid(tbl: Any) -> bool:
    pk_cols = [c for c in tbl.columns if c.pk_order > 0]
    return not (len(pk_cols) == 1 and pk_cols[0].pg_type == "BIGINT")


def validate_batch1_dual_sql_pair(spec: Batch1DualSql, learning_schema: Any) -> list[str]:
    """Run offline structural & semantic parity checks on one Batch 1 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    if spec.domain == "system_meta":
        low = pg_sql.lower()
        if "pg_catalog." not in low and "information_schema." not in low:
            errors.append("system_meta_pg_sql_missing_pg_catalog_or_information_schema")
        return errors

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Schema qualification in PG SQL
    if "learning." not in pg_sql.lower():
        errors.append("missing_schema_qualification: expected 'learning.' in pg_sql")

    # 3. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 4. A10 legacy_rowid leak guard: disallow SELECT * on any table with legacy_rowid
    ref_tables = [
        tbl
        for tbl in learning_schema.tables
        if re.search(rf"\blearning\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE)
    ]
    if _SELECT_STAR_RE.search(pg_sql):
        rowid_tables = [t for t in ref_tables if _table_has_legacy_rowid(learning_schema.tables[t])]
        if rowid_tables:
            errors.append(f"select_star_on_legacy_rowid_table: {rowid_tables}")

    # 5. ORDER BY parity + NULLS LAST/FIRST on nullable columns & expressions
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    # Exempt CTE/subquery-only ORDER BY where final SELECT has no ORDER BY (e.g. LIVE_EV_STATE_SQL)
    if not (("json_build_array(" in pg_sql.lower() or "string_agg(" in pg_sql.lower()) and "order by" not in pg_sql.lower().rsplit(")", 1)[-1]):
        if len(d1_order) != len(pg_order):
            errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")
        else:
            for (d_col, d_dir, _), (p_col, p_dir, p_nulls) in zip(d1_order, pg_order):
                if _normalize_order_expr(d_col) != _normalize_order_expr(p_col) or d_dir != p_dir:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                    continue
                if _is_nullable_order_expr(p_col, ref_tables, learning_schema):
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )
            # Also check alias ORDER BY over json_extract (e.g. LATEST_METRIC_V2_ROWS_PG_SQL)
            for p_col, p_dir, p_nulls in pg_order:
                if re.search(
                    rf"sv_compat\.json_extract\([^)]*\)\s+AS\s+{re.escape(p_col)}\b",
                    pg_sql,
                    re.IGNORECASE,
                ):
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"nullable_alias_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )

    # 6. WHERE col = 'LITERAL' predicate parity
    d1_lits = _where_eq_literals(d1_sql)
    pg_lits = _where_eq_literals(pg_sql)
    missing_lits = d1_lits - pg_lits
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP1LearningBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch1_dual_sql(REPO_ROOT)
        cls.variants = load_batch1_secondary_variants(REPO_ROOT)
        cls.learning_schema = load_domain_schema("learning", REPO_ROOT / "worker/domain-schemas/learning.sql")

    def test_100_percent_inventory_and_live_parity_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        inv_keys = {
            st["statement_key"]
            for st in inv_doc["statements"]
            if st["file"] in set(BATCH1_ALL_FILES)
        }
        catalog_keys = set(self.catalog.keys())
        covered_keys = set(live_mod.COVERED_STATEMENT_KEYS)

        self.assertEqual(sorted(inv_keys - catalog_keys), [], "Inventory statements missing from Batch 1 catalog")
        self.assertEqual(sorted(catalog_keys - inv_keys), [], "Extra statements in Batch 1 catalog")
        self.assertEqual(sorted(catalog_keys - covered_keys), [], "Batch 1 catalog statements missing from live parity suite")
        self.assertEqual(sorted(covered_keys - catalog_keys), [], "Stale statement_keys in live parity suite")
        self.assertEqual(len(catalog_keys), 133)

        # Verify every single statement_key is referenced in the live test source (no dead manifest entries)
        live_src = (TESTS_DIR / "test_p1_learning_batch1_parity_live.py").read_text(encoding="utf-8")
        for sk in sorted(catalog_keys):
            self.assertIn(f'"{sk}"', live_src, f"statement_key {sk} not invoked in live parity suite")

    def test_all_133_plus_variants_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for sk, spec in sorted({**self.catalog, **self.variants}.items()):
            errs = validate_batch1_dual_sql_pair(spec, self.learning_schema)
            if errs:
                all_errors[sk] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_mutation_guards_fail_red_on_structural_and_nulls_regressions(self) -> None:
        # Mutation 1: Dropping NULLS LAST on nullable UTC datetime ORDER BY
        v1_spec = self.catalog["learning:read:848508bb2d8e2c2a"]
        mut_nulls = Batch1DualSql(
            **{
                **v1_spec.__dict__,
                "pg_sql": v1_spec.pg_sql.replace("DESC NULLS LAST", "DESC"),
            }
        )
        errs_nulls = validate_batch1_dual_sql_pair(mut_nulls, self.learning_schema)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs_nulls), errs_nulls)

        # Mutation 2: Dropping NULLS FIRST on nullable json_extract alias ORDER BY
        v2_rows = self.catalog["learning:read:ea0181c8e281319d"]
        mut_alias = Batch1DualSql(
            **{
                **v2_rows.__dict__,
                "pg_sql": v2_rows.pg_sql.replace("strategy_id ASC NULLS FIRST", "strategy_id ASC"),
            }
        )
        errs_alias = validate_batch1_dual_sql_pair(mut_alias, self.learning_schema)
        self.assertTrue(any("nullable_alias_order_by_missing_nulls_clause" in e for e in errs_alias), errs_alias)

        # Mutation 3: A10 SELECT * on a legacy_rowid table (model_artifact_registry)
        reg_spec = self.catalog["learning:read:da52b95fb1522909"]
        mut_star = Batch1DualSql(
            **{
                **reg_spec.__dict__,
                "pg_sql": "SELECT * FROM learning.model_artifact_registry WHERE artifact_id = $1",
            }
        )
        errs_star = validate_batch1_dual_sql_pair(mut_star, self.learning_schema)
        self.assertTrue(any("select_star_on_legacy_rowid_table" in e for e in errs_star), errs_star)

        # Mutation 4: ON CONFLICT DO UPDATE wrong EXCLUDED column
        upsert_spec = self.catalog["learning:write:0585e539ca473427"]
        mut_upsert = Batch1DualSql(
            **{
                **upsert_spec.__dict__,
                "pg_sql": upsert_spec.pg_sql.replace(
                    "champion_version = EXCLUDED.champion_version",
                    "champion_version = EXCLUDED.rollback_version",
                ),
            }
        )
        errs_upsert = validate_batch1_dual_sql_pair(mut_upsert, self.learning_schema)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs_upsert), errs_upsert)

        # Mutation 5: Reversed ORDER BY direction
        obs_spec = self.catalog["learning:read:dcd201f7cf83040f"]
        mut_dir = Batch1DualSql(
            **{
                **obs_spec.__dict__,
                "pg_sql": obs_spec.pg_sql.replace("ORDER BY c.symbol ASC", "ORDER BY c.symbol DESC"),
            }
        )
        errs_dir = validate_batch1_dual_sql_pair(mut_dir, self.learning_schema)
        self.assertTrue(any("order_by_mismatch" in e for e in errs_dir), errs_dir)

    def test_phase1_unwired_contract_no_routing_imports_in_batch1_files(self) -> None:
        forbidden_markers = (
            "pgNativeRouting",
            "pg_native_routing",
            "routedQuery",
            "routedExecute",
            "routed_query",
            "routed_execute",
            "try_routed_pg_query",
        )
        for rel in BATCH1_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for marker in forbidden_markers:
                self.assertNotIn(marker, src, f"Phase 1 Batch 1 file {rel} must not wire routing ({marker})")


if __name__ == "__main__":
    unittest.main()
