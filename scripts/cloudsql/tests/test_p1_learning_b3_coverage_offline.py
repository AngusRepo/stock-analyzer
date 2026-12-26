#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b3`): Offline CI coverage, SQL semantic parity,
A10 legacy_rowid guard, NULLS LAST/FIRST guard, duplicate-JSON-parse guard (Card #979),
F1 non-domain allowlist ratchet, SPEC concurrency lock & cross-batch symmetry checks,
F5 source-fragment extraction/mutation guards, SPEC #7 live SHA lockfile check, and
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

from p1_learning_b3_sql_catalog import (  # noqa: E402
    B3_ALL_FILES,
    B3_NON_DOMAIN_ALLOWLIST,
    B3_PRE_MIGRATED_P0_KEYS,
    B3_RUNTIME_DDL_AND_PRAGMA_STATEMENTS,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    EXCLUDED_NEW_GRANT_FILES,
    B3DualSql,
    audit_b3_non_domain_sql,
    build_b3_sha_lock_entries,
    extract_b3_source_fragments,
    load_all_b3_dual_sql,
    load_b3_lock_sql,
    load_b3_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import compute_dual_sql_sha, verify_parity_sha_lockfile  # noqa: E402


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b3_parity_sha_lock.json"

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


def validate_b3_dual_sql_pair(spec: B3DualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one 954-b3 `(d1_sql, pg_sql)` pair."""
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
        # Ignore bound parameters ($1::text::jsonb)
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
    if re.search(r"\bCURRENT_TIMESTAMP\b", stripped_pg, re.IGNORECASE):
        errors.append("bare_current_timestamp_in_pg_sql")

    return errors


class TestP1LearningB3CoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_b3_dual_sql(REPO_ROOT)
        cls.variants = load_b3_secondary_variants(REPO_ROOT)
        cls.locks = load_b3_lock_sql(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in _DOMAINS
        }

    def test_inventory_100pct_coverage(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b3_set = set(B3_ALL_FILES)
        expected_keys = {
            s["statement_key"]
            for s in inv["statements"]
            if s["file"] in b3_set and s["statement_key"] not in B3_PRE_MIGRATED_P0_KEYS
        }
        self.assertEqual(len(B3_ALL_FILES), 27)
        self.assertEqual(len(EXCLUDED_NEW_GRANT_FILES), 0)
        self.assertEqual(len(expected_keys), 167)
        self.assertEqual(set(self.catalog.keys()), expected_keys)
        self.assertEqual(DESIGN_CHANGE_REQUIRED_STATEMENTS, {})

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        self.assertEqual(audit_b3_non_domain_sql(REPO_ROOT), [])
        self.assertEqual(B3_NON_DOMAIN_ALLOWLIST, ())

    def test_all_primary_and_variant_pairs_pass_semantic_validation(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for k, spec in {**self.catalog, **self.variants}.items():
            errs = validate_b3_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[f"{k} ({spec.file}::{spec.symbol})"] = errs
        self.assertEqual(all_errors, {}, json.dumps(all_errors, indent=2))

    def test_runtime_ddl_registry_has_pg_schema_verifier(self) -> None:
        self.assertIn("worker/src/lib/entryModelReplay.ts::ensureEntryModelReplayReportTable", B3_RUNTIME_DDL_AND_PRAGMA_STATEMENTS)
        src = (REPO_ROOT / "worker/src/lib/entryModelReplay.ts").read_text(encoding="utf-8-sig")
        self.assertIn("export async function ensureEntryModelReplayReportTablePg", src)
        self.assertIn("pg_catalog.pg_class", src)

    def test_spec_write_locks_and_cross_batch_symmetry(self) -> None:
        lock_cfg = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        b3_set = set(B3_ALL_FILES)
        b3_rules = [r for r in lock_cfg["rules"] if r["file"] in b3_set]
        self.assertGreaterEqual(len(b3_rules), 5)
        for rule in b3_rules:
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8-sig")
            for lock_stmt in rule["lock"].split(";"):
                lock_stmt = lock_stmt.strip()
                if lock_stmt:
                    self.assertIn(lock_stmt, src, f"Missing lock SQL in {rule['file']}: {lock_stmt}")
            self.assertIn(rule["lock_timeout"], src)
            for marker in rule["code_lock_markers"]:
                self.assertIn(marker, src, f"Missing code_lock_marker in {rule['file']}: {marker}")

        # Cross-batch lock alignment check 1: strategyNeutralRelabel.ts MUST use exact same lock key as strategyLearning.ts
        self.assertEqual(
            self.locks["strategy_neutral_relabel.lock_grid_repair"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))",
        )
        # Cross-batch lock alignment check 2: retentionPredictionColdStats.ts MUST use exact same lock key as retentionExactRows.ts
        self.assertEqual(
            self.locks["retention_cold_stats.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
        )
        # Cross-batch lock alignment check 3 (CR r1 F1): paired_nav_orphan_archive.py MUST match PR #935 paired_nav_journal.py / paired_nav_cold.py
        self.assertEqual(
            self.locks["paired_nav_orphan.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_frozen_parts:' || $1::text, 0))",
        )
        # Cross-batch lock alignment check 4 (CR r1 F1): pairedNavJournalFrontier.ts MUST match PR #935 paired_nav_journal.py
        self.assertEqual(
            self.locks["paired_nav_journal.advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))",
        )
        # Verify all 29 standalone lock SQLs are non-empty and valid PG lock statements
        self.assertEqual(len(self.locks), 29)
        for name, sql in self.locks.items():
            self.assertTrue(
                any(tok in sql for tok in ("lock_timeout", "pg_advisory_xact_lock", "FOR UPDATE", "FOR SHARE")),
                f"Unexpected lock SQL {name}: {sql}",
            )

    def test_phase1_unwired_contract(self) -> None:
        for rel in B3_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            if rel == "worker/src/lib/strategyPortfolioMetrics.ts":
                # P0 research routing exists; learning routing MUST NOT exist in Phase 1
                self.assertNotIn("routeLearning", src)
                self.assertNotIn("queryLearningPg", src)
            else:
                self.assertNotIn("pg_native_router", src, f"Phase 1 must not wire pg_native_router in {rel}")
                self.assertNotIn("queryLearningPg", src, f"Phase 1 must not wire queryLearningPg in {rel}")
                self.assertNotIn("routePgNative", src, f"Phase 1 must not wire routePgNative in {rel}")

    def test_f5_source_fragment_mutation_changes_extracted_sql(self) -> None:
        base_frags = extract_b3_source_fragments(REPO_ROOT)
        with tempfile.TemporaryDirectory(prefix="b3_frag_mut_") as tmpdir:
            tmp_root = Path(tmpdir)
            shutil.copytree(REPO_ROOT / "worker/src", tmp_root / "worker/src")
            (tmp_root / "scripts").symlink_to(REPO_ROOT / "scripts")
            for rel in (
                "ml-controller/routers/model_pool.py",
                "ml-controller/services/l4_oof_lifecycle.py",
                "ml-controller/services/l4_opb_replay_dispatch.py",
                "ml-controller/services/paired_nav_orphan_archive.py",
            ):
                src_p = REPO_ROOT / rel
                if src_p.exists():
                    dst = tmp_root / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src_p, dst)

            # Mutation A: mutate PREDICTION_COLD_STATS_COLUMNS in retentionPredictionColdStats.ts
            rp_p = tmp_root / "worker/src/lib/retentionPredictionColdStats.ts"
            rp_orig = rp_p.read_text(encoding="utf-8-sig")
            rp_p.write_text(rp_orig.replace("'t_max', 'max', 'MAX(p.trade_pnl_pct)'", "'t_max_mut', 'max', 'MAX(p.trade_pnl_pct)'", 1), encoding="utf-8")
            mut_a = extract_b3_source_fragments(tmp_root)
            self.assertNotEqual(mut_a["retention_cold_stats.pg_merge"], base_frags["retention_cold_stats.pg_merge"])
            rp_p.write_text(rp_orig, encoding="utf-8")

            # Mutation B: mutate MATRIX_RUN_SUMMARY_SELECT in strategyLabelMatrixRunSummary.ts
            ms_p = tmp_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts"
            ms_orig = ms_p.read_text(encoding="utf-8-sig")
            ms_p.write_text(ms_orig.replace("mr.summary_matched_rows", "mr.summary_matched_rows_mut", 1), encoding="utf-8")
            mut_b = extract_b3_source_fragments(tmp_root)
            self.assertNotEqual(mut_b["matrix_run_summary.select"], base_frags["matrix_run_summary.select"])
            ms_p.write_text(ms_orig, encoding="utf-8")

            # Mutation C: mutate _WEEKLY_IC_FORECAST_PATHS in model_pool.py
            mp_p = tmp_root / "ml-controller/routers/model_pool.py"
            mp_orig = mp_p.read_text(encoding="utf-8-sig")
            mp_p.write_text(mp_orig.replace("$.rank_score", "$.rank_score_mut", 1), encoding="utf-8")
            mut_c = extract_b3_source_fragments(tmp_root)
            self.assertNotEqual(mut_c["model_pool.d1_forecast_columns"], base_frags["model_pool.d1_forecast_columns"])
            mp_p.write_text(mp_orig, encoding="utf-8")

            # Mutation D: mutate SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY in selectionReferenceEvidence.ts
            sre_p = tmp_root / "worker/src/lib/selectionReferenceEvidence.ts"
            sre_orig = sre_p.read_text(encoding="utf-8-sig")
            sre_p.write_text(
                sre_orig.replace(
                    "    labelerVersions: [\n      STRATEGY_FORMAL_LABELER_LEGACY_VERSION,",
                    "    labelerVersions: [\n      STRATEGY_FORMAL_LABELER_LEGACY_VERSION,\n      STRATEGY_FORMAL_LABELER_PRIOR_VERSION,",
                    1,
                ),
                encoding="utf-8",
            )
            mut_d = extract_b3_source_fragments(tmp_root)
            self.assertNotEqual(mut_d["selection_ref.formal_mature_compat_pg"], base_frags["selection_ref.formal_mature_compat_pg"])
            sre_p.write_text(sre_orig, encoding="utf-8")

    def test_mutation_guards_fail_red_on_structural_and_semantic_regressions(self) -> None:
        # Mutation 1: Dropping NULLS FIRST on nullable ORDER BY column (S12_REWARD_HOT_PG_SQL signal_date ASC NULLS FIRST)
        spec = self.catalog["learning:read:7023021f3c8fcc7e"]
        mut_nulls = B3DualSql(**{**spec.__dict__, "pg_sql": spec.pg_sql.replace("ASC NULLS FIRST", "ASC")})
        self.assertTrue(
            any("nullable_order_by_missing_nulls_clause" in e for e in validate_b3_dual_sql_pair(mut_nulls, self.schemas))
        )

        # Mutation 2: A10 SELECT * on a legacy_rowid table (paired_nav_orphan_archives_v1)
        m_spec = self.catalog["learning:read:e938e13a04791556"]
        mut_star = B3DualSql(
            **{**m_spec.__dict__, "pg_sql": "SELECT * FROM learning.paired_nav_orphan_archives_v1 WHERE snapshot_id = $1"}
        )
        self.assertTrue(
            any("select_star_on_legacy_rowid_table" in e for e in validate_b3_dual_sql_pair(mut_star, self.schemas))
        )

        # Mutation 3: ON CONFLICT DO UPDATE wrong EXCLUDED column (signalStrengthBuckets)
        up_spec = self.catalog["learning:write:9c729f8c5479eea0"]
        mut_up = B3DualSql(
            **{
                **up_spec.__dict__,
                "pg_sql": up_spec.pg_sql.replace(
                    "day_rows = EXCLUDED.day_rows",
                    "day_rows = EXCLUDED.n_total",
                ),
            }
        )
        self.assertTrue(
            any("on_conflict_excluded_column_mismatch" in e for e in validate_b3_dual_sql_pair(mut_up, self.schemas))
        )

        # Mutation 4: Duplicate ::jsonb cast on same column (Card #979 guard)
        j_spec = self.catalog["learning:read:4e752ba830e9a10e"]
        mut_json = B3DualSql(
            **{
                **j_spec.__dict__,
                "pg_sql": "SELECT (payload_json::jsonb)->>'a', (payload_json::jsonb)->>'b' FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_kind = $1",
            }
        )
        self.assertTrue(
            any("duplicate_jsonb_column_parse" in e for e in validate_b3_dual_sql_pair(mut_json, self.schemas))
        )

        # Mutation 5: Dropping WHERE literal predicate (`status = 'ACTIVE'`) on GA_SHADOW_UPDATE_CANDIDATE_PG_SQL
        ga_spec = self.catalog["learning:write:eb5cb27d82315967"]
        mut_where = B3DualSql(
            **{**ga_spec.__dict__, "pg_sql": ga_spec.pg_sql.replace("AND status = 'ACTIVE'", "")}
        )
        self.assertTrue(
            any("where_eq_literal_missing" in e for e in validate_b3_dual_sql_pair(mut_where, self.schemas))
        )

        # Mutation 6: Unresolved template placeholder in PG SQL
        mut_tmpl = B3DualSql(**{**ga_spec.__dict__, "pg_sql": ga_spec.pg_sql + " -- ${unresolved}"})
        self.assertTrue(
            any("unresolved_template_placeholder_found" in e for e in validate_b3_dual_sql_pair(mut_tmpl, self.schemas))
        )

    def test_f2_real_ts_runtime_and_mutation_red_for_cold_stats_and_formal_compat(self) -> None:
        """CR r1 F2: mutating GREATEST -> LEAST in retentionPredictionColdStats.ts::mergePg OR
        mutating `=` -> `<>` in selectionReferenceEvidence.ts::buildStrategyFormalMatureCompatibilityPgSql
        MUST change extracted SQL and trip SHA lockfile verification (in BOTH tsx & fallback modes).
        """
        base_cold_pg = self.catalog["learning:write:5b6934987ac87ee5"].pg_sql
        base_backfill_pg = self.catalog["learning:read:0a70c23c951a7122"].pg_sql
        self.assertIn("ORDER BY p.stock_id ASC, p.model_name ASC", base_cold_pg)
        self.assertIn("GREATEST(prediction_cold_stats_v1.t_max, EXCLUDED.t_max)", base_cold_pg)

        # Verify tsx runtime output and pure-Python source fallback agree byte-for-byte on real repo
        prev_disable = os.environ.get("CLOUDSQL_B3_DISABLE_TSX")
        try:
            os.environ["CLOUDSQL_B3_DISABLE_TSX"] = "1"
            py_cat = load_all_b3_dual_sql(REPO_ROOT)
            self.assertEqual(py_cat["learning:write:5b6934987ac87ee5"].d1_sql, self.catalog["learning:write:5b6934987ac87ee5"].d1_sql)
            self.assertEqual(py_cat["learning:write:5b6934987ac87ee5"].pg_sql, base_cold_pg)
            self.assertEqual(py_cat["learning:read:0a70c23c951a7122"].d1_sql, self.catalog["learning:read:0a70c23c951a7122"].d1_sql)
            self.assertEqual(py_cat["learning:read:0a70c23c951a7122"].pg_sql, base_backfill_pg)
        finally:
            if prev_disable is None:
                os.environ.pop("CLOUDSQL_B3_DISABLE_TSX", None)
            else:
                os.environ["CLOUDSQL_B3_DISABLE_TSX"] = prev_disable

        # Build isolated temp mirror with worker/src copied so BOTH tsx and fallback execute against mutated TS!
        with tempfile.TemporaryDirectory(prefix="b3_f2_mut_") as tmpdir:
            tmp_root = Path(tmpdir)
            shutil.copytree(REPO_ROOT / "worker/src", tmp_root / "worker/src")
            shutil.copytree(REPO_ROOT / "worker/domain-schemas", tmp_root / "worker/domain-schemas")
            (tmp_root / "scripts").symlink_to(REPO_ROOT / "scripts")
            for rel in B3_ALL_FILES:
                dst = tmp_root / rel
                if not dst.exists():
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(REPO_ROOT / rel, dst)

            # Mutation F2-A (Claude's exact repro): GREATEST -> LEAST in retentionPredictionColdStats.ts::mergePg
            rp_p = tmp_root / "worker/src/lib/retentionPredictionColdStats.ts"
            rp_orig = rp_p.read_text(encoding="utf-8-sig")
            rp_mut = rp_orig.replace("`GREATEST(${col}, EXCLUDED.${name})`", "`LEAST(${col}, EXCLUDED.${name})`", 1)
            self.assertNotEqual(rp_mut, rp_orig)
            rp_p.write_text(rp_mut, encoding="utf-8")

            for disable_flag in ("0", "1"):
                if disable_flag == "1":
                    os.environ["CLOUDSQL_B3_DISABLE_TSX"] = "1"
                else:
                    os.environ.pop("CLOUDSQL_B3_DISABLE_TSX", None)
                try:
                    mut_cat = load_all_b3_dual_sql(tmp_root)
                    mut_pg = mut_cat["learning:write:5b6934987ac87ee5"].pg_sql
                    self.assertNotEqual(mut_pg, base_cold_pg, f"F2-A mutation undetected (disable_tsx={disable_flag})")
                    self.assertIn("LEAST(prediction_cold_stats_v1.t_max, EXCLUDED.t_max)", mut_pg)
                finally:
                    os.environ.pop("CLOUDSQL_B3_DISABLE_TSX", None)
            rp_p.write_text(rp_orig, encoding="utf-8")

            # Mutation F2-B: mutate `=` -> `<>` in selectionReferenceEvidence.ts::buildStrategyFormalMatureCompatibilityPgSql
            sre_p = tmp_root / "worker/src/lib/selectionReferenceEvidence.ts"
            sre_orig = sre_p.read_text(encoding="utf-8-sig")
            sre_mut = sre_orig.replace(
                "(${tableAlias}.reference_contract_version = ${pContract} AND",
                "(${tableAlias}.reference_contract_version <> ${pContract} AND",
                1,
            )
            self.assertNotEqual(sre_mut, sre_orig)
            sre_p.write_text(sre_mut, encoding="utf-8")

            for disable_flag in ("0", "1"):
                if disable_flag == "1":
                    os.environ["CLOUDSQL_B3_DISABLE_TSX"] = "1"
                else:
                    os.environ.pop("CLOUDSQL_B3_DISABLE_TSX", None)
                try:
                    mut_cat = load_all_b3_dual_sql(tmp_root)
                    mut_pg = mut_cat["learning:read:0a70c23c951a7122"].pg_sql
                    self.assertNotEqual(mut_pg, base_backfill_pg, f"F2-B mutation undetected (disable_tsx={disable_flag})")
                    self.assertIn("mr.reference_contract_version <> $4", mut_pg)
                finally:
                    os.environ.pop("CLOUDSQL_B3_DISABLE_TSX", None)
            sre_p.write_text(sre_orig, encoding="utf-8")

    def test_s1_live_parity_dsn_guard_rejects_non_test_database(self) -> None:
        """CR r1 S1: test_p1_learning_b3_parity_live._require_pg_dsn MUST reject non-test DB names."""
        import test_p1_learning_b3_parity_live as live_mod

        prev = os.environ.get("CLOUDSQL_TEST_PG_DSN")
        try:
            os.environ["CLOUDSQL_TEST_PG_DSN"] = "postgresql://postgres@127.0.0.1:55484/postgres"
            with self.assertRaises(RuntimeError):
                live_mod._require_pg_dsn()
            os.environ["CLOUDSQL_TEST_PG_DSN"] = "postgresql://postgres@127.0.0.1:55484/sv_b3_test"
            self.assertEqual(live_mod._require_pg_dsn(), "postgresql://postgres@127.0.0.1:55484/sv_b3_test")
        finally:
            if prev is None:
                os.environ.pop("CLOUDSQL_TEST_PG_DSN", None)
            else:
                os.environ["CLOUDSQL_TEST_PG_DSN"] = prev

    def test_spec7_parity_sha_lockfile_matches_live_catalog(self) -> None:
        self.assertTrue(
            LOCKFILE_PATH.exists(),
            f"Missing live-parity SHA lockfile: {LOCKFILE_PATH}. Run test_p1_learning_b3_parity_live.py with SV_WRITE_B3_SHA_LOCK=1",
        )
        entries = build_b3_sha_lock_entries(REPO_ROOT)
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
