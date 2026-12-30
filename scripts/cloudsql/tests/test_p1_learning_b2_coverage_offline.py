#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b2`): Offline CI coverage, SQL semantic parity,
A10 legacy_rowid guard, NULLS LAST/FIRST guard, F1 non-domain allowlist ratchet,
SPEC concurrency lock metadata check, F5 source-fragment extraction/mutation guards,
SPEC #7 live SHA lockfile check, and Phase 1 unwired guardrails (runs WITHOUT PG16).
"""
from __future__ import annotations

import json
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

from p1_learning_b2_sql_catalog import (  # noqa: E402
    B2_ALL_FILES,
    B2_NON_DOMAIN_ALLOWLIST,
    B2_PRE_MIGRATED_P0_KEYS,
    B2_RUNTIME_DDL_AND_PRAGMA_STATEMENTS,
    DESIGN_CHANGE_REQUIRED_STATEMENTS,
    EXCLUDED_NEW_GRANT_FILES,
    B2DualSql,
    audit_b2_non_domain_sql,
    build_b2_sha_lock_entries,
    extract_b2_source_fragments,
    load_all_b2_dual_sql,
    load_b2_lock_sql,
    load_b2_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import compute_dual_sql_sha, verify_parity_sha_lockfile  # noqa: E402


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b2_parity_sha_lock.json"

_DOMAINS = ("learning", "market", "ops", "paper", "core", "execution", "research")
_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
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


def validate_b2_dual_sql_pair(spec: B2DualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one 954-b2 `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql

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
    # Exempt queries whose final SELECT has no ORDER BY (e.g. window/aggregate-internal ORDER BY or guard abort)
    tail_after_paren = low_pg.rsplit(")", 1)[-1]
    has_outer_order = "order by" in tail_after_paren
    if has_outer_order and not spec.is_guard_abort and not (
        "distinct on" in low_pg  # DISTINCT ON in PG adds ORDER BY to match SQLite GROUP BY d.symbol
    ):
        if len(d1_order) > 0 and len(pg_order) >= len(d1_order):
            # Allow PG to add deterministic tie-breaker columns at the end; check prefix parity + NULLS on ALL pg items
            for (d_col, d_dir, _), (p_col, p_dir, _) in zip(d1_order, pg_order[: len(d1_order)]):
                # Strip optional table alias prefix when CTE/rewrite changes alias (e.g. d.outcome_known_date vs o.outcome_known_date)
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
        elif len(d1_order) == 0 and pg_order == [("id", "ASC", None)]:
            pass  # Card #1044: deterministic PK order unified with peer callers
        elif len(d1_order) != len(pg_order):
            errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")

    # 6. WHERE literal predicate parity (= and <> / !=)
    missing_lits = _where_eq_literals(d1_sql) - _where_eq_literals(pg_sql)
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")
    missing_ne_lits = _where_ne_literals(d1_sql) - _where_ne_literals(pg_sql)
    if missing_ne_lits:
        errors.append(f"where_ne_literal_predicate_missing_in_pg: {sorted(missing_ne_lits)}")

    return errors


class TestP1LearningB2CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_b2_dual_sql(REPO_ROOT)
        cls.variants = load_b2_secondary_variants(REPO_ROOT)
        cls.locks = load_b2_lock_sql(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("learning", "market", "ops", "paper", "core")
        }

    def test_100_percent_inventory_and_live_parity_coverage(self) -> None:
        import test_p1_learning_b2_parity_live as live_mod  # noqa: E402

        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        inv_keys = {
            st["statement_key"]
            for st in inv_doc["statements"]
            if st["file"] in set(B2_ALL_FILES) and st["statement_key"] not in B2_PRE_MIGRATED_P0_KEYS
        }
        dcr_keys = set(DESIGN_CHANGE_REQUIRED_STATEMENTS.keys())
        catalog_keys = set(self.catalog.keys())
        covered_keys = set(live_mod.COVERED_STATEMENT_KEYS)

        self.assertEqual(sorted(catalog_keys & dcr_keys), [], "Overlap between verified catalog and DESIGN_CHANGE_REQUIRED")
        self.assertEqual(sorted(inv_keys - (catalog_keys | dcr_keys)), [], "Inventory statements missing from 954-b2 catalog")
        self.assertEqual(sorted((catalog_keys | dcr_keys) - inv_keys), [], "Extra statements in 954-b2 catalog")
        self.assertEqual(sorted(catalog_keys - covered_keys), [], "954-b2 catalog statements missing from live parity suite")
        self.assertEqual(sorted(covered_keys - catalog_keys), [], "Stale statement_keys in live parity suite")
        self.assertEqual(len(B2_ALL_FILES), 25)
        self.assertEqual(len(EXCLUDED_NEW_GRANT_FILES), 1)
        self.assertEqual(len(catalog_keys), 160)
        self.assertEqual(len(dcr_keys), 1)
        self.assertEqual(len(self.variants), 17)
        self.assertEqual(len(self.locks), 13)
        self.assertEqual(len(B2_RUNTIME_DDL_AND_PRAGMA_STATEMENTS), 2)

        live_src = (TESTS_DIR / "test_p1_learning_b2_parity_live.py").read_text(encoding="utf-8-sig")
        for key in sorted(catalog_keys):
            self.assertGreaterEqual(
                live_src.count(key),
                2,
                f"statement_key {key} must appear in both COVERED_STATEMENT_KEYS and an actual ParityCase call",
            )
        for vkey in sorted(self.variants.keys()):
            self.assertIn(vkey, live_src, f"secondary variant {vkey} not exercised in live parity suite")

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        errs = audit_b2_non_domain_sql(REPO_ROOT)
        self.assertEqual(errs, [], f"Non-domain/unclassified SQL ratchet violations: {errs}")
        for entry in B2_NON_DOMAIN_ALLOWLIST:
            self.assertTrue(entry.get("rationale", "").strip())

    def test_all_160_statements_and_17_variants_pass_offline_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for key, spec in list(self.catalog.items()) + list(self.variants.items()):
            errs = validate_b2_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[f"{key} ({spec.symbol})"] = errs
        self.assertEqual(all_errors, {}, f"Offline SQL parity guard failures:\n{json.dumps(all_errors, indent=2)}")

    def test_all_13_lock_constants_are_valid_64bit_for_share_or_timeout_sql(self) -> None:
        for name, sql in self.locks.items():
            if name.endswith(".lock_timeout"):
                self.assertEqual(sql, "SET LOCAL lock_timeout = '5s'")
            elif name.endswith("_for_share"):
                self.assertIn("FOR SHARE", sql, f"Expected row-level FOR SHARE lock for {name}")
                self.assertIn("learning.", sql, f"Expected schema-qualified learning.* table in {name}")
            else:
                self.assertIn("pg_advisory_xact_lock(hashtextextended(", sql, f"Expected 64-bit hashtextextended lock for {name}")
                self.assertNotIn("hashtext(", sql, f"32-bit hashtext forbidden for {name}")

    def test_spec_concurrency_locks_registered_and_present_in_code(self) -> None:
        locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        b2_files_set = set(B2_ALL_FILES)
        b2_rules = [r for r in locks_doc.get("rules", []) if r.get("file") in b2_files_set]
        non_single = [r for r in b2_rules if r.get("lock") != "single_row"]
        self.assertGreaterEqual(len(non_single), 12, "Expected all 12 954-b2 locked rules (11 writes + 1 FOR SHARE guard) in sql_write_locks.json")
        for rule in non_single:
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8-sig")
            for lock_stmt in rule["lock"].split(";"):
                lock_stmt = lock_stmt.strip()
                if lock_stmt:
                    self.assertIn(lock_stmt, src)
            self.assertIn(rule["lock_timeout"], src)
            for marker in rule["code_lock_markers"]:
                self.assertIn(marker, src)

    def test_f5_source_fragment_mutation_changes_extracted_sql(self) -> None:
        base_frags = extract_b2_source_fragments(REPO_ROOT)
        with tempfile.TemporaryDirectory(prefix="b2_frag_mut_") as tmpdir:
            tmp_root = Path(tmpdir)
            for rel in (
                "worker/src/lib/strategySpec.ts",
                "worker/src/lib/selectionReferenceEvidence.ts",
                "worker/src/lib/priceHorizonProjection.ts",
                "worker/src/lib/learningReleasedDateFloor.ts",
                "worker/src/lib/strategyLabelMatrixRunSummary.ts",
                "worker/src/lib/strategyEvidenceMetrics.ts",
                "worker/src/lib/retentionPredictionsReader.ts",
                "worker/src/lib/strategyProductionPolicyStore.ts",
                "worker/src/monitoring/evidenceClocks.ts",
                "worker/src/lib/adaptiveEngine.ts",
                "worker/src/lib/navRouteDependency.ts",
                "ml-controller/services/expected_return_candidate_forward_evaluator.py",
                "ml-controller/services/shadow_ab_service.py",
            ):
                dst = tmp_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, dst)

            # Mutation A: mutate SHADOW_A_COLUMNS in evidenceClocks.ts
            ec_p = tmp_root / "worker/src/monitoring/evidenceClocks.ts"
            ec_orig = ec_p.read_text(encoding="utf-8-sig")
            ec_p.write_text(ec_orig.replace("evidence_artifact_id, created_at", "evidence_artifact_id", 1), encoding="utf-8")
            mut_a = extract_b2_source_fragments(tmp_root)
            self.assertNotEqual(mut_a["evidence_clocks.shadow_a_columns"], base_frags["evidence_clocks.shadow_a_columns"])
            ec_p.write_text(ec_orig, encoding="utf-8")

            # Mutation B: mutate evidence_guard in expected_return_candidate_forward_evaluator.py
            cfe_p = tmp_root / "ml-controller/services/expected_return_candidate_forward_evaluator.py"
            cfe_orig = cfe_p.read_text(encoding="utf-8-sig")
            cfe_p.write_text(cfe_orig.replace("promotion_decision,'')=?", "promotion_decision,'')<>?", 1), encoding="utf-8")
            mut_b = extract_b2_source_fragments(tmp_root)
            self.assertNotEqual(mut_b["candidate_forward.evidence_guard"], base_frags["candidate_forward.evidence_guard"])
            cfe_p.write_text(cfe_orig, encoding="utf-8")

            # Mutation C: mutate accGlobal in adaptiveEngine.ts
            ae_p = tmp_root / "worker/src/lib/adaptiveEngine.ts"
            ae_orig = ae_p.read_text(encoding="utf-8-sig")
            ae_p.write_text(ae_orig.replace("total_count >= 3", "total_count >= 5", 1), encoding="utf-8")
            mut_c = extract_b2_source_fragments(tmp_root)
            self.assertNotEqual(mut_c["adaptive_engine.acc_global_d1_sql"], base_frags["adaptive_engine.acc_global_d1_sql"])
            ae_p.write_text(ae_orig, encoding="utf-8")

    def test_mutation_guards_fail_red_on_structural_and_nulls_regressions(self) -> None:
        # Mutation 1: Dropping NULLS LAST on nullable ORDER BY column
        spec = self.catalog["learning:read:38f78df66597d022"]
        mut_nulls = B2DualSql(**{**spec.__dict__, "pg_sql": spec.pg_sql.replace("DESC NULLS LAST", "DESC")})
        self.assertTrue(
            any("nullable_order_by_missing_nulls_clause" in e for e in validate_b2_dual_sql_pair(mut_nulls, self.schemas))
        )

        # Mutation 2: A10 SELECT * on a legacy_rowid table (paired_nav_frozen_manifests_v1)
        m_spec = self.catalog["learning:read:b6120650947143ff"]
        mut_star = B2DualSql(
            **{**m_spec.__dict__, "pg_sql": "SELECT * FROM learning.paired_nav_frozen_manifests_v1 WHERE snapshot_kind = $1 AND signal_date >= $2 AND signal_date <= $3"}
        )
        self.assertTrue(
            any("select_star_on_legacy_rowid_table" in e for e in validate_b2_dual_sql_pair(mut_star, self.schemas))
        )

        # Mutation 3: ON CONFLICT DO UPDATE wrong EXCLUDED column
        up_spec = self.catalog["learning:write:58f1902a1f650208"]
        mut_up = B2DualSql(
            **{
                **up_spec.__dict__,
                "pg_sql": up_spec.pg_sql.replace(
                    "sample_count = EXCLUDED.sample_count",
                    "sample_count = EXCLUDED.spread",
                ),
            }
        )
        self.assertTrue(
            any("on_conflict_excluded_column_mismatch" in e for e in validate_b2_dual_sql_pair(mut_up, self.schemas))
        )

        # Mutation 4: Dropping ON CONFLICT DO NOTHING on INSERT OR IGNORE
        ig_spec = self.catalog["learning:write:1f3fc45bc7a14c2a"]
        mut_ig = B2DualSql(**{**ig_spec.__dict__, "pg_sql": ig_spec.pg_sql.replace("ON CONFLICT DO NOTHING", "")})
        self.assertTrue(
            any("insert_or_ignore_missing_on_conflict_do_nothing" in e for e in validate_b2_dual_sql_pair(mut_ig, self.schemas))
        )

        # Mutation 5: SHA lockfile catches single-character PG SQL mutation
        entries = build_b2_sha_lock_entries(REPO_ROOT)
        sample_key = next(iter(entries))
        d1_orig, pg_orig = entries[sample_key]
        self.assertNotEqual(
            compute_dual_sql_sha(d1_orig, pg_orig),
            compute_dual_sql_sha(d1_orig, pg_orig + " "),
        )

    def test_spec_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        entries = build_b2_sha_lock_entries(REPO_ROOT)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def test_phase1_unwired_contract_no_new_routing_imports_in_b2_files(self) -> None:
        # evidenceClocks.ts already imports pgNativeRouting exclusively for P0's `execution` query;
        # all other 25 files must have ZERO routing imports, and evidenceClocks.ts must not wire `learning`/`paper`.
        forbidden_markers = (
            "pgNativeRouting",
            "pg_native_routing",
            "routed_query",
            "routed_execute",
            "routed_batch_execute",
            "freeze_flow_routing",
        )
        for rel in B2_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            if rel == "worker/src/monitoring/evidenceClocks.ts":
                self.assertNotIn("routedQuery(env, 'learning'", src)
                self.assertNotIn("routedQuery(env, 'paper'", src)
                self.assertNotIn('routedQuery(env, "learning"', src)
                self.assertNotIn('routedQuery(env, "paper"', src)
                continue
            for marker in forbidden_markers:
                self.assertNotIn(marker, src, f"Phase 1 unwired violation: {marker} found in {rel}")


if __name__ == "__main__":
    unittest.main()
