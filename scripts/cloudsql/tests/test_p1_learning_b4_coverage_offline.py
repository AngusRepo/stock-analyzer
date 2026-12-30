#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b4`): Offline CI coverage, SQL semantic parity,
A10 legacy_rowid guard, NULLS LAST/FIRST guard, duplicate-JSON-parse guard (Card #979),
F1 non-domain allowlist ratchet, SPEC concurrency lock & cross-batch symmetry checks,
real-code TS/Python extraction mutation guards (BOTH tsx and stdlib fallback),
DSN safety guard check, SPEC #7 live SHA lockfile verification + mutation RED, and
Phase 1 unwired guardrails (runs WITHOUT PG16).
"""
from __future__ import annotations

import json
import os
import re
import shutil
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

from p1_learning_b4_sql_catalog import (  # noqa: E402
    B4_ALL_FILES,
    B4_LOCAL_SQLITE_EXEMPT_STATEMENTS,
    B4_NON_DOMAIN_ALLOWLIST,
    B4_PRE_MIGRATED_P0_KEYS,
    B4_RUNTIME_DDL_AND_PRAGMA_KEYS,
    B4_RUNTIME_DDL_AND_PRAGMA_STATEMENTS,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    EXCLUDED_NEW_GRANT_FILES,
    B4DualSql,
    audit_b4_non_domain_sql,
    build_b4_sha_lock_entries,
    load_all_b4_dual_sql,
    load_b4_lock_sql,
    load_b4_pg_catalog_helpers,
    load_b4_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import compute_dual_sql_sha, verify_parity_sha_lockfile  # noqa: E402


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b4_parity_sha_lock.json"

_DOMAINS = ("learning", "market", "ops", "paper", "core", "execution", "research")
_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_WHERE_CLAUSE_RE = re.compile(
    r"\bWHERE\s+(.+?)(?=\bGROUP\s+BY\b|\bORDER\s+BY\b|\bLIMIT\b|\bRETURNING\b|\)|;|$)",
    re.IGNORECASE | re.DOTALL,
)
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[a-z_][a-z0-9_]*\.)?\*", re.IGNORECASE)
_JSON_PARSE_COL_RE = re.compile(
    r"\b([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)\s*::\s*jsonb\b",
    re.IGNORECASE,
)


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
    s = s.replace("sv_compat.sqlite_datetime(", "datetime(")
    s = s.replace("sv_compat.sqlite_date(", "date(")
    s = s.replace("sv_compat.julianday(", "julianday(")
    s = s.replace("sv_compat.json_valid(", "json_valid(")
    s = s.replace("sv_compat.json_extract(", "json_extract(")
    s = s.replace("legacy_rowid", "rowid")
    return s


def _is_nullable_order_expr(
    pg_expr: str,
    ref_tables: list[tuple[str, str]],
    schemas: dict[str, Any],
) -> bool:
    low = pg_expr.lower()
    if any(fn in low for fn in ("sv_compat.sqlite_datetime(", "sv_compat.julianday(", "sv_compat.json_extract(")):
        if "coalesce(" in low:
            return False
        return True
    if "coalesce(" in low or low.startswith("case ") or low.endswith("legacy_rowid") or low == "legacy_rowid":
        return False
    bare_col = low.split(".")[-1]
    col_metas = [
        schemas[dom].tables[tbl].columns_by_name[bare_col]
        for dom, tbl in ref_tables
        if dom in schemas and tbl in schemas[dom].tables and bare_col in schemas[dom].tables[tbl].columns_by_name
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


def _where_ne_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for ne in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*(?:<>|!=)\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((ne.group(1).lower(), ne.group(2)))
    return out


def _table_has_legacy_rowid(tbl: Any) -> bool:
    pk_cols = [c for c in tbl.columns if c.pk_order > 0]
    return not (len(pk_cols) == 1 and pk_cols[0].pg_type == "BIGINT")


def validate_b4_dual_sql_pair(spec: B4DualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one 954-b4 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

    # 0. Unresolved template placeholder guard
    if "${" in d1_sql or "${" in pg_sql:
        errors.append("unresolved_template_placeholder_found")

    if spec.domain == "system_meta":
        low = pg_sql.lower()
        if "pg_catalog." not in low and "information_schema." not in low:
            errors.append("system_meta_pg_sql_missing_pg_catalog_or_information_schema")
        d1_n = _count_d1_placeholders(d1_sql)
        pg_n = _max_pg_placeholder(pg_sql)
        if d1_n != pg_n:
            errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")
        return errors

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_n = _max_pg_placeholder(pg_sql)
    if d1_n != pg_n:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_n}")

    # 2. Schema qualification in PG SQL
    low_pg = pg_sql.lower()
    if spec.domain == "multi_domain":
        if not any(f"{dom}." in low_pg for dom in _DOMAINS):
            errors.append("missing_schema_qualification: expected domain prefix in multi_domain pg_sql")
    else:
        if f"{spec.domain}." not in low_pg:
            errors.append(f"missing_schema_qualification: expected '{spec.domain}.' in pg_sql")

    # 3. ON CONFLICT DO UPDATE SET col = EXCLUDED.col self-alignment & full column-set parity
    d1_do_update = {(m.group(1).lower(), m.group(2).lower()) for m in _DO_UPDATE_ASSIGN_RE.finditer(d1_sql)}
    pg_do_update = {(m.group(1).lower(), m.group(2).lower()) for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql)}
    for lhs, rhs in pg_do_update:
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")
    missing_do_update = d1_do_update - pg_do_update
    if missing_do_update:
        errors.append(f"on_conflict_do_update_missing_columns: {sorted(missing_do_update)}")

    # 3b. INSERT OR IGNORE -> PG MUST have ON CONFLICT ... DO NOTHING
    if re.search(r"\bINSERT\s+OR\s+IGNORE\b", d1_sql, re.IGNORECASE):
        if not re.search(r"\bON\s+CONFLICT\b[\s\S]*?\bDO\s+NOTHING\b", pg_sql, re.IGNORECASE):
            errors.append("insert_or_ignore_missing_on_conflict_do_nothing")

    # 4. A10 legacy_rowid leak guard: disallow SELECT * on any table with legacy_rowid
    ref_tables: list[tuple[str, str]] = []
    for dom, schema in schemas.items():
        for tbl in schema.tables:
            if re.search(rf"\b{re.escape(dom)}\.{re.escape(tbl)}\b", pg_sql, re.IGNORECASE):
                ref_tables.append((dom, tbl))
    if _SELECT_STAR_RE.search(pg_sql):
        rowid_tables = [f"{dom}.{tbl}" for dom, tbl in ref_tables if _table_has_legacy_rowid(schemas[dom].tables[tbl])]
        if rowid_tables:
            errors.append(f"select_star_on_legacy_rowid_table: {rowid_tables}")

    # 5. ORDER BY parity + NULLS LAST/FIRST on nullable columns & expressions
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    tail_after_paren = low_pg.rsplit(")", 1)[-1]
    has_outer_order = "order by" in tail_after_paren
    if has_outer_order and not spec.is_guard_abort and "distinct on" not in low_pg:
        if len(d1_order) > 0 and len(pg_order) >= len(d1_order):
            for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order[: len(d1_order)]):
                dn = _normalize_order_expr(d_col)
                pn = _normalize_order_expr(p_col)
                if dn != pn and dn.split(".")[-1] != pn.split(".")[-1]:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                elif d_dir != p_dir:
                    errors.append(f"order_by_direction_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
            for p_col, p_dir, p_nulls in pg_order:
                if _is_nullable_order_expr(p_col, ref_tables, schemas):
                    expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                    if p_nulls != expected_nulls:
                        errors.append(
                            f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                        )
        elif len(d1_order) > 0 and len(pg_order) < len(d1_order):
            errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")

    # 6. WHERE literal predicate parity (= and <> / !=)
    missing_eq = _where_eq_literals(d1_sql) - _where_eq_literals(pg_sql)
    if missing_eq:
        errors.append(f"where_eq_literal_missing: {sorted(missing_eq)}")
    missing_ne = _where_ne_literals(d1_sql) - _where_ne_literals(pg_sql)
    if missing_ne:
        errors.append(f"where_ne_literal_missing: {sorted(missing_ne)}")

    # 7. Card #979 duplicate JSON parsing guard: never cast the same table JSON column to ::jsonb >= 2 times
    stripped_pg = _strip_single_quoted(pg_sql)
    col_casts: dict[str, int] = {}
    for m in _JSON_PARSE_COL_RE.finditer(stripped_pg):
        tok = m.group(1).lower()
        if tok == "text" or tok.startswith("$"):
            continue
        col_casts[tok] = col_casts.get(tok, 0) + 1
    dup_json = {k: v for k, v in col_casts.items() if v >= 2}
    if dup_json:
        errors.append(f"duplicate_jsonb_column_parse: {dup_json}")

    # 8. SQLite-only syntax must not leak into PG SQL
    if re.search(r"\bjson_each\s*\(", stripped_pg, re.IGNORECASE):
        errors.append("sqlite_json_each_in_pg_sql")
    if re.search(r"\bjson_extract\s*\(", stripped_pg, re.IGNORECASE) and "sv_compat.json_extract(" not in low_pg:
        errors.append("unqualified_json_extract_in_pg_sql")
    if re.search(r"\bdatetime\s*\(\s*'now'", pg_sql, re.IGNORECASE):
        errors.append("sqlite_datetime_now_in_pg_sql")
    if re.search(r"sv_compat\.sqlite_date(?:time)?\s*\(\s*'now'", pg_sql, re.IGNORECASE):
        errors.append("sv_compat_sqlite_datetime_now_returns_null_in_pg")
    if re.search(r"\bCURRENT_TIMESTAMP\b", stripped_pg, re.IGNORECASE):
        errors.append("bare_current_timestamp_in_pg_sql")

    return errors


class TestP1LearningB4CoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_b4_dual_sql(REPO_ROOT)
        cls.variants = load_b4_secondary_variants(REPO_ROOT)
        cls.locks = load_b4_lock_sql(REPO_ROOT)
        cls.helpers = load_b4_pg_catalog_helpers(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in _DOMAINS
        }

    def test_inventory_100pct_coverage_and_new_grant_exclusion(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b4_set = set(B4_ALL_FILES)
        active_inv_keys = {
            s["statement_key"]
            for s in inv["statements"]
            if s["file"] in b4_set and s["statement_key"] not in B4_PRE_MIGRATED_P0_KEYS
        }
        excluded_inv_keys = {
            s["statement_key"]
            for s in inv["statements"]
            if s["file"] in set(EXCLUDED_NEW_GRANT_FILES)
        }
        # Batch 954-b4 manifest: 29 files / 161 stmts = 28 active (160 stmts) + 1 excluded new-grant (1 stmt)
        self.assertEqual(len(B4_ALL_FILES), 28)
        self.assertEqual(EXCLUDED_NEW_GRANT_FILES, ("ml-controller/services/alpha_model_roster.py",))
        self.assertEqual(len(excluded_inv_keys), 1)
        self.assertEqual(len(active_inv_keys), 160)
        self.assertEqual(len(B4_RUNTIME_DDL_AND_PRAGMA_KEYS), 5)
        self.assertEqual(len(B4_LOCAL_SQLITE_EXEMPT_STATEMENTS), 2)

        expected_parity_inv_keys = (
            active_inv_keys
            - set(B4_RUNTIME_DDL_AND_PRAGMA_KEYS)
            - set(B4_LOCAL_SQLITE_EXEMPT_STATEMENTS.keys())
        )
        self.assertEqual(len(expected_parity_inv_keys), 153)

        catalog_inv_keys = {k for k in self.catalog if not k.startswith("extra:")}
        catalog_extra_keys = {k for k in self.catalog if k.startswith("extra:")}
        self.assertEqual(catalog_inv_keys, expected_parity_inv_keys)
        self.assertEqual(len(catalog_extra_keys), 2)
        self.assertEqual(len(self.catalog), 155)
        self.assertEqual(len(self.variants), 15)
        self.assertEqual(DESIGN_CHANGE_REQUIRED_STATEMENTS, {})

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        self.assertEqual(audit_b4_non_domain_sql(REPO_ROOT), [])
        self.assertEqual(B4_NON_DOMAIN_ALLOWLIST, ())

    def test_all_primary_and_variant_pairs_pass_semantic_validation(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for k, spec in {**self.catalog, **self.variants}.items():
            errs = validate_b4_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[f"{k} ({spec.file}::{spec.symbol})"] = errs
        self.assertEqual(all_errors, {}, json.dumps(all_errors, indent=2))

    def test_runtime_pragma_and_schema_reflection_helpers_registered(self) -> None:
        self.assertIn("ml-controller/services/paired_nav_review_store.py::validate_review_store", B4_RUNTIME_DDL_AND_PRAGMA_STATEMENTS)
        self.assertIn("ml-controller/services/retention_prediction_projection.py::read_latest_prediction_projection", B4_RUNTIME_DDL_AND_PRAGMA_STATEMENTS)
        for key in (
            "review_columns_pg_sql",
            "review_unique_indexes_pg_sql",
            "review_triggers_pg_sql",
            "predictions_schema_columns_pg_sql",
        ):
            sql = self.helpers[key]
            self.assertTrue(
                "pg_catalog." in sql.lower() or "information_schema." in sql.lower(),
                f"Expected PG catalog query for {key}: {sql}",
            )
        self.assertTrue(callable(self.helpers["validate_review_store_pg"]))
        self.assertTrue(callable(self.helpers["build_sqlite_create_table_from_pg_columns"]))

    def test_spec_write_locks_and_cross_batch_symmetry(self) -> None:
        lock_cfg = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        b4_set = set(B4_ALL_FILES)
        b4_rules = [r for r in lock_cfg["rules"] if r["file"] in b4_set]
        self.assertEqual(len(b4_rules), 15)  # 12 from 954-b4 + 2 for _predictions_schema.py from PR #955 + 1 for Card #1044 C36 recommendation_service.py
        for rule in b4_rules:
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8-sig")
            for lock_stmt in rule["lock"].split(";"):
                lock_stmt = lock_stmt.strip()
                if lock_stmt:
                    self.assertIn(lock_stmt, src, f"Missing lock SQL in {rule['file']}: {lock_stmt}")
            self.assertIn(rule["lock_timeout"], src)
            for marker in rule["code_lock_markers"]:
                self.assertIn(marker, src, f"Missing code_lock_marker in {rule['file']}: {marker}")

        # Cross-batch lock alignment checks against 954-b3 & 957-b2 & 954-ng
        self.assertEqual(
            self.locks["outbox.journal_advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))",
        )
        self.assertEqual(
            self.locks["outbox.frozen_parts_advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))",
        )
        self.assertEqual(
            self.locks["oof_hot_archive.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_oof_cohort:' || $1::text, 0))",
        )
        self.assertEqual(
            self.locks["ga_shadow.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:ga_production_shadow', 0))",
        )
        self.assertEqual(
            self.locks["s12_replay_release.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
        )
        self.assertEqual(
            self.locks["sel_ref_repair.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))",
        )

        # All 21 standalone lock SQLs must be valid PG lock statements
        self.assertEqual(len(self.locks), 21)
        for name, sql in self.locks.items():
            self.assertTrue(
                any(tok in sql for tok in ("lock_timeout", "pg_advisory_xact_lock", "FOR UPDATE", "FOR SHARE")),
                f"Unexpected lock SQL {name}: {sql}",
            )

    def test_phase1_unwired_contract(self) -> None:
        for rel in B4_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("pg_native_router", src, f"Phase 1 must not wire pg_native_router in {rel}")
            self.assertNotIn("queryLearningPg", src, f"Phase 1 must not wire queryLearningPg in {rel}")
            self.assertNotIn("routePgNative", src, f"Phase 1 must not wire routePgNative in {rel}")

    def test_mutation_guards_fail_red_on_structural_and_semantic_regressions(self) -> None:
        # Mutation 1: Dropping NULLS LAST on nullable ORDER BY column (`admin.py` generated_at DESC NULLS LAST)
        spec = self.catalog["learning:read:c2714abeee0f8437"]
        mut_nulls = B4DualSql(**{**spec.__dict__, "pg_sql": spec.pg_sql.replace("verified_at ASC NULLS FIRST", "verified_at ASC")})
        self.assertTrue(
            any("nullable_order_by_missing_nulls_clause" in e for e in validate_b4_dual_sql_pair(mut_nulls, self.schemas))
        )

        # Mutation 2: A10 SELECT * on a legacy_rowid table (paired_nav_cold_objects_v1)
        m_spec = self.catalog["learning:read:a1a0ad4ac4a47f9a"]
        mut_star = B4DualSql(
            **{**m_spec.__dict__, "pg_sql": "SELECT * FROM learning.paired_nav_cold_objects_v1 WHERE snapshot_id = $1"}
        )
        self.assertTrue(
            any("select_star_on_legacy_rowid_table" in e for e in validate_b4_dual_sql_pair(mut_star, self.schemas))
        )

        # Mutation 3: ON CONFLICT DO UPDATE wrong EXCLUDED column (expected_return_forward_guard_state)
        up_spec = self.catalog["learning:write:ca2f7728b0439355"]
        mut_up = B4DualSql(
            **{
                **up_spec.__dict__,
                "pg_sql": up_spec.pg_sql.replace(
                    "degraded_streak = EXCLUDED.degraded_streak",
                    "degraded_streak = EXCLUDED.recovery_streak",
                ),
            }
        )
        self.assertTrue(
            any("on_conflict_excluded_column_mismatch" in e for e in validate_b4_dual_sql_pair(mut_up, self.schemas))
        )

        # Mutation 4: Duplicate ::jsonb cast on same column (Card #979 guard)
        j_spec = self.catalog["learning:read:83a3e636d3cc67e4"]
        mut_json = B4DualSql(
            **{
                **j_spec.__dict__,
                "pg_sql": "SELECT (payload_json::jsonb)->>'a', (payload_json::jsonb)->>'b' FROM learning.rfs_sparse_comparisons_v1 WHERE policy_identity = $1 AND $2 IS NOT NULL",
            }
        )
        self.assertTrue(
            any("duplicate_jsonb_column_parse" in e for e in validate_b4_dual_sql_pair(mut_json, self.schemas))
        )

        # Mutation 5: Dropping WHERE literal predicate (`status = 'ACTIVE'`) on gaProductionShadow
        ga_spec = self.catalog["learning:write:9e3d666c5448b786"]
        mut_where = B4DualSql(
            **{**ga_spec.__dict__, "pg_sql": ga_spec.pg_sql.replace("AND status = 'ACTIVE'", "")}
        )
        self.assertTrue(
            any("where_eq_literal_missing" in e for e in validate_b4_dual_sql_pair(mut_where, self.schemas))
        )

        # Mutation 6: sv_compat.sqlite_datetime('now') regression guard
        mut_now = B4DualSql(
            **{**ga_spec.__dict__, "pg_sql": ga_spec.pg_sql.replace("to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')", "sv_compat.sqlite_datetime('now')")}
        )
        self.assertTrue(
            any("sv_compat_sqlite_datetime_now_returns_null_in_pg" in e for e in validate_b4_dual_sql_pair(mut_now, self.schemas))
        )

    def test_real_code_extraction_mutation_red_both_tsx_and_stdlib(self) -> None:
        """Verify catalog loads REAL production TS & Python SQL (never hand-copied):
        mutating production source in a temp mirror MUST change extracted SQL in BOTH
        `CLOUDSQL_B4_DISABLE_TSX=0` and `CLOUDSQL_B4_DISABLE_TSX=1`, and both modes MUST
        agree byte-for-byte on the real repo.
        """
        prev_disable = os.environ.get("CLOUDSQL_B4_DISABLE_TSX")
        try:
            os.environ["CLOUDSQL_B4_DISABLE_TSX"] = "1"
            py_entries = build_b4_sha_lock_entries(REPO_ROOT)
            os.environ.pop("CLOUDSQL_B4_DISABLE_TSX", None)
            default_entries = build_b4_sha_lock_entries(REPO_ROOT)
            self.assertEqual(py_entries, default_entries, "tsx mode and stdlib fallback mode diverged!")
        finally:
            if prev_disable is None:
                os.environ.pop("CLOUDSQL_B4_DISABLE_TSX", None)
            else:
                os.environ["CLOUDSQL_B4_DISABLE_TSX"] = prev_disable

        base_ph_pg = self.catalog["learning:write:590b4abeb868cc51"].pg_sql
        base_oof_pg = self.catalog["learning:write:4906d917fd6402ef"].pg_sql

        with tempfile.TemporaryDirectory(prefix="b4_real_mut_") as tmpdir:
            tmp_root = Path(tmpdir)
            for item in REPO_ROOT.iterdir():
                if item.name in ("worker", "ml-controller", ".git"):
                    continue
                (tmp_root / item.name).symlink_to(item)
            shutil.copytree(REPO_ROOT / "worker/src", tmp_root / "worker/src")
            shutil.copytree(REPO_ROOT / "worker/domain-schemas", tmp_root / "worker/domain-schemas")
            for cfg in ("package.json", "tsconfig.json"):
                if (REPO_ROOT / "worker" / cfg).exists():
                    shutil.copy2(REPO_ROOT / "worker" / cfg, tmp_root / "worker" / cfg)
            if (REPO_ROOT / "worker/node_modules").exists():
                (tmp_root / "worker/node_modules").symlink_to(REPO_ROOT / "worker/node_modules")
            for sub in ("routers", "services"):
                shutil.copytree(
                    REPO_ROOT / "ml-controller" / sub,
                    tmp_root / "ml-controller" / sub,
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
                )

            # Mutation A (TS builder): mutate priceHorizonProjection.ts upsert builder
            ph_p = tmp_root / "worker/src/lib/priceHorizonProjection.ts"
            ph_orig = ph_p.read_text(encoding="utf-8-sig")
            ph_mut = ph_orig.replace(
                "projection_version = EXCLUDED.projection_version,",
                "projection_version = EXCLUDED.source,",
                1,
            )
            self.assertNotEqual(ph_mut, ph_orig)
            ph_p.write_text(ph_mut, encoding="utf-8")

            # Mutation B (Python builder): mutate oof_hot_archive.py delete builder
            oof_p = tmp_root / "ml-controller/services/oof_hot_archive.py"
            oof_orig = oof_p.read_text(encoding="utf-8-sig")
            oof_mut = oof_orig.replace(
                '"WHERE cohort_id = $1 ORDER BY legacy_rowid ASC LIMIT $2)"',
                '"WHERE cohort_id = $1 ORDER BY legacy_rowid DESC LIMIT $2)"',
                1,
            )
            self.assertNotEqual(oof_mut, oof_orig)
            oof_p.write_text(oof_mut, encoding="utf-8")

            for disable_flag in ("0", "1"):
                if disable_flag == "1":
                    os.environ["CLOUDSQL_B4_DISABLE_TSX"] = "1"
                else:
                    os.environ.pop("CLOUDSQL_B4_DISABLE_TSX", None)
                try:
                    mut_cat = load_all_b4_dual_sql(tmp_root)
                    self.assertNotEqual(
                        mut_cat["learning:write:590b4abeb868cc51"].pg_sql,
                        base_ph_pg,
                        f"TS builder mutation undetected (disable_tsx={disable_flag})",
                    )
                    self.assertIn("projection_version = EXCLUDED.source", mut_cat["learning:write:590b4abeb868cc51"].pg_sql)
                    self.assertNotEqual(
                        mut_cat["learning:write:4906d917fd6402ef"].pg_sql,
                        base_oof_pg,
                        f"Python builder mutation undetected (disable_tsx={disable_flag})",
                    )
                    self.assertIn("ORDER BY legacy_rowid DESC", mut_cat["learning:write:4906d917fd6402ef"].pg_sql)
                finally:
                    os.environ.pop("CLOUDSQL_B4_DISABLE_TSX", None)

    def test_s1_live_parity_dsn_guard_rejects_non_test_database(self) -> None:
        """PR #895 r8: test_p1_learning_b4_parity_live._require_pg_dsn MUST reject non-`sv_test_` DB names."""
        import test_p1_learning_b4_parity_live as live_mod

        prev = os.environ.get("CLOUDSQL_TEST_PG_DSN")
        try:
            os.environ["CLOUDSQL_TEST_PG_DSN"] = "postgresql://postgres@127.0.0.1:55503/postgres"
            with self.assertRaises(RuntimeError):
                live_mod._require_pg_dsn()
            os.environ["CLOUDSQL_TEST_PG_DSN"] = "postgresql://postgres@127.0.0.1:55503/sv_b4_bad"
            with self.assertRaises(RuntimeError):
                live_mod._require_pg_dsn()
            os.environ["CLOUDSQL_TEST_PG_DSN"] = "postgresql://postgres@127.0.0.1:55503/sv_test_p1_b4"
            self.assertEqual(live_mod._require_pg_dsn(), "postgresql://postgres@127.0.0.1:55503/sv_test_p1_b4")
        finally:
            if prev is None:
                os.environ.pop("CLOUDSQL_TEST_PG_DSN", None)
            else:
                os.environ["CLOUDSQL_TEST_PG_DSN"] = prev

    def test_spec7_parity_sha_lockfile_matches_live_catalog(self) -> None:
        self.assertTrue(
            LOCKFILE_PATH.exists(),
            f"Missing live-parity SHA lockfile: {LOCKFILE_PATH}. Run test_p1_learning_b4_parity_live.py with SV_WRITE_B4_SHA_LOCK=1",
        )
        entries = build_b4_sha_lock_entries(REPO_ROOT)
        self.assertEqual(len(entries), 195)
        mismatches = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches[:10]}")

        # Mutation proof: 1-character SQL mutation MUST trip the SHA lockfile guard
        sample_key = next(iter(entries))
        mut_entries = dict(entries)
        d1_s, pg_s = mut_entries[sample_key]
        mut_entries[sample_key] = (d1_s, pg_s + " ")
        self.assertNotEqual(
            compute_dual_sql_sha(d1_s, pg_s),
            compute_dual_sql_sha(d1_s, pg_s + " "),
        )
        self.assertTrue(verify_parity_sha_lockfile(LOCKFILE_PATH, mut_entries))


if __name__ == "__main__":
    unittest.main()
