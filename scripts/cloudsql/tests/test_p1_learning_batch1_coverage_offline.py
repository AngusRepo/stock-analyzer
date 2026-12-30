#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Offline CI coverage, SQL semantic parity,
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

from p1_learning_batch1_sql_catalog import (  # noqa: E402
    BATCH1_ALL_FILES,
    BATCH1_NON_DOMAIN_ALLOWLIST,
    Batch1DualSql,
    audit_batch1_non_domain_sql,
    build_batch1_sha_lock_entries,
    extract_batch1_source_fragments,
    load_all_batch1_dual_sql,
    load_batch1_lock_sql,
    load_batch1_secondary_variants,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import compute_dual_sql_sha, verify_parity_sha_lockfile  # noqa: E402
import test_p1_learning_batch1_parity_live as live_mod  # noqa: E402


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_batch1_parity_sha_lock.json"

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


def _where_ne_literals(sql: str) -> set[tuple[str, str]]:
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for ne in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*(?:<>|!=)\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((ne.group(1).lower(), ne.group(2)))
    return out


_UNIQUE_TIE_BREAKS = (
    ("legacy_rowid", "ASC", None),
    ("artifact_id", "ASC", None),
    ("session_date", "ASC", None),
    ("model_name", "ASC", None),
)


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
    # Exempt subquery-only ORDER BY where final SELECT has no ORDER BY (e.g. LIVE_EV_STATE_SQL / EV_FENCE / guard)
    if not (
        ("json_build_array(" in pg_sql.lower() or "string_agg(" in pg_sql.lower() or spec.is_guard_abort)
        and "order by" not in pg_sql.lower().rsplit(")", 1)[-1]
    ):
        # PG-only trailing tie-break: D1 returns ties in rowid order, PG has no stable order.
        if len(pg_order) == len(d1_order) + 1 and pg_order[-1] in _UNIQUE_TIE_BREAKS:
            pg_order = pg_order[:-1]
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

    # 6. WHERE literal predicate parity (= and <> / !=)
    missing_lits = _where_eq_literals(d1_sql) - _where_eq_literals(pg_sql)
    if missing_lits:
        errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")
    missing_ne_lits = _where_ne_literals(d1_sql) - _where_ne_literals(pg_sql)
    if missing_ne_lits:
        errors.append(f"where_ne_literal_predicate_missing_in_pg: {sorted(missing_ne_lits)}")

    return errors


class TestP1LearningBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_batch1_dual_sql(REPO_ROOT)
        cls.variants = load_batch1_secondary_variants(REPO_ROOT)
        cls.locks = load_batch1_lock_sql(REPO_ROOT)
        cls.learning_schema = load_domain_schema("learning", REPO_ROOT / "worker/domain-schemas/learning.sql")

    def test_100_percent_inventory_and_live_parity_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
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
        self.assertEqual(len(catalog_keys), 145)
        self.assertEqual(len(self.variants), 7)
        self.assertEqual(len(self.locks), 17)

        live_src = (TESTS_DIR / "test_p1_learning_batch1_parity_live.py").read_text(encoding="utf-8-sig")
        for sk in sorted(catalog_keys):
            self.assertIn(f'"{sk}"', live_src, f"statement_key {sk} not invoked in live parity suite")
        for vk in sorted(self.variants.keys()):
            self.assertIn(f'"{vk}"', live_src, f"variant {vk} not invoked in live parity suite")

    def test_f1_non_domain_allowlist_ratchet_and_zero_unclassified(self) -> None:
        self.assertTrue(all(e.get("rationale", "").strip() for e in BATCH1_NON_DOMAIN_ALLOWLIST))
        errs = audit_batch1_non_domain_sql(REPO_ROOT)
        self.assertEqual(errs, [], f"Unclassified or unallowlisted non-domain SQL in Batch 1: {errs}")

    def test_spec_concurrency_rule_5_all_batch1_writes_have_explicit_lock_metadata(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        b1_writes = [
            st
            for st in inv_doc["statements"]
            if st["file"] in set(BATCH1_ALL_FILES) and st["direction"] == "write"
        ]
        self.assertGreaterEqual(len(b1_writes), 30)
        missing = [
            f"{st['statement_key']} ({st['file']}::{st['function']})"
            for st in b1_writes
            if not (st.get("lock") or "").strip() or not (st.get("lock_rationale") or "").strip()
        ]
        self.assertEqual(missing, [], f"Batch 1 writes missing SPEC #5 lock metadata: {missing}")
        promo_locks = {st["lock"] for st in b1_writes if st["function"] == "run_promotion_controller"}
        self.assertEqual(
            promo_locks,
            {"pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"},
            "every run_promotion_controller write must share PR #954's active8_bundle_promotion lock (taken before the owner lock)",
        )

    def test_registry_reads_on_second_precision_timestamps_have_unique_tie_break(self) -> None:
        symbols = (
            "build_list_artifact_registry_pg_sql", "build_list_artifacts_by_ids_pg_sql",
            "MODEL_CHAMPION_POINTERS_LIST_ALL_PG_SQL", "ACTIVE8_ENSEMBLE_ARTIFACTS_BY_RUN_PG_SQL",
            "ACTIVE8_ENSEMBLE_ARTIFACTS_RECENT_PG_SQL",
        )
        for symbol in symbols:
            specs = [s for s in [*self.catalog.values(), *self.variants.values()] if symbol in s.symbol]
            self.assertTrue(specs, symbol)
            for spec in specs:
                self.assertIn(_parse_order_items(spec.pg_sql)[-1], _UNIQUE_TIE_BREAKS, spec.symbol)

    def test_all_145_plus_variants_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for sk, spec in sorted({**self.catalog, **self.variants}.items()):
            errs = validate_batch1_dual_sql_pair(spec, self.learning_schema)
            if errs:
                all_errors[sk] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_f1_opb_serving_ev_fence_reused_not_duplicated(self) -> None:
        pub_sql = self.variants["variant:opb_nav_publication.serving_ev_fence"].pg_sql
        guard_sql = self.catalog["learning:read:9c1b0438432adff7"].pg_sql
        ret_ctx_sql = self.catalog["learning:read:9a77aadcb4dfd279"].pg_sql
        self.assertIn(pub_sql.strip(), guard_sql)
        self.assertIn(pub_sql.strip(), ret_ctx_sql)
        ret_src = (REPO_ROOT / "worker/src/lib/opbNavRetirement.ts").read_text(encoding="utf-8-sig")
        self.assertIn("OPB_NAV_RETIREMENT_SERVING_EV_FENCE_PG_SQL = OPB_NAV_SERVING_EV_FENCE_PG_SQL", ret_src)

    def test_f6_unified_64bit_shared_locks_and_named_lock_timeout_constants(self) -> None:
        """CR r2 F6 + Suggestions 1-2:
        1. Strategy adoption, route adoption, and route calibration head writes MUST share the exact
           same 64-bit `learning:nav_adoption` advisory lock.
        2. OPB NAV publication, OPB NAV retirement, and model_artifact_registry single-model promotion
           MUST share the exact same 64-bit `learning:model_champion_pointer:<model_name>` lock.
        3. ALL Batch 1 advisory locks MUST use 64-bit `hashtextextended(..., 0)` (ZERO 32-bit `hashtext(`).
        4. ALL 7 lock-bearing files MUST export a named `SET LOCAL lock_timeout = '5s'` constant.
        """
        norm = lambda s: " ".join(s.split())
        nav_expected = "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"
        for k in (
            "lock:strategy_atomic_nav_adoption.policy",
            "lock:strategy_route_nav_adoption.head",
            "lock:strategy_route_calibration.head",
        ):
            self.assertEqual(norm(self.locks[k][1]), nav_expected, f"F6 nav lock mismatch for {k}")

        ptr_expected = "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"
        for k in (
            "lock:opb_nav_publication.owner",
            "lock:opb_nav_retirement.owner",
            "lock:model_artifact_registry.model_promotion",
        ):
            self.assertEqual(norm(self.locks[k][1]), ptr_expected, f"F6 pointer lock mismatch for {k}")

        for k, (src_file, sql) in self.locks.items():
            if k.endswith(".timeout"):
                self.assertEqual(norm(sql), "SET LOCAL lock_timeout = '5s'", f"Bad lock_timeout constant in {src_file}")
            elif "pg_advisory_xact_lock" in sql:
                self.assertIn("hashtextextended(", sql, f"Advisory lock {k} must use 64-bit hashtextextended")
                self.assertNotIn("hashtext(", sql, f"Advisory lock {k} must not use 32-bit hashtext")

    def test_f1_atomic_row_guard_preserves_bigint_version_on_policy_history(self) -> None:
        pol_guard = self.variants["variant:strategy_atomic_nav.row_guard_policy_history"].pg_sql
        reg_guard = self.catalog["learning:read:771588db16be5ac5"].pg_sql
        self.assertIn("version IS NOT DISTINCT FROM $3::BIGINT", pol_guard)
        self.assertNotIn("version IS NOT DISTINCT FROM $3::TEXT", pol_guard)
        self.assertIn("version IS NOT DISTINCT FROM $2::TEXT", reg_guard)

    def test_spec_concurrency_rule_7_sha_lockfile_matches_and_catches_pg_mutation(self) -> None:
        entries = build_batch1_sha_lock_entries(REPO_ROOT)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

        # Negative mutation: flipping `retired_at IS NULL` in PG SQL MUST drift lockfile RED!
        target_key = "learning:read:ac0361a38bcb0350"
        d1_orig, pg_orig = entries[target_key]
        self.assertIn("retired_at IS NULL", pg_orig)
        mut_entries = dict(entries)
        mut_entries[target_key] = (d1_orig, pg_orig.replace("retired_at IS NULL", "retired_at IS NOT NULL"))
        mut_errs = verify_parity_sha_lockfile(LOCKFILE_PATH, mut_entries)
        self.assertIn(f"sha_drift:{target_key}", mut_errs)

    def test_f5_source_fragment_mutations_turn_offline_tests_red(self) -> None:
        """CR r1 F5: mutating cursorSql, evidence_reference, or ev_fence_sql in source files
        MUST change extracted fragments and trigger SHA lockfile RED."""
        base_frags = extract_batch1_source_fragments(REPO_ROOT)
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            rel_files = (
                "worker/src/lib/expectedReturnPointerSemanticGuard.ts",
                "ml-controller/services/model_artifact_registry.py",
                "ml-controller/services/opb_nav_serving_source.json",
                "worker/src/lib/strategyAtomicNavAdoption.ts",
            )
            for rel in rel_files:
                dst = tmp_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, dst)

            # Mutation A: expectedReturnPointerSemanticGuard.ts cursorSql `h.event_id > ?` -> `>=`
            erg_p = tmp_root / "worker/src/lib/expectedReturnPointerSemanticGuard.ts"
            erg_orig = erg_p.read_text(encoding="utf-8-sig")
            erg_p.write_text(erg_orig.replace("h.event_id > ?", "h.event_id >= ?", 1), encoding="utf-8")
            mut_a = extract_batch1_source_fragments(tmp_root)
            self.assertNotEqual(mut_a["expected_return.cursor_sql"], base_frags["expected_return.cursor_sql"])
            self.assertNotEqual(
                compute_dual_sql_sha(mut_a["expected_return.cursor_sql"], ""),
                compute_dual_sql_sha(base_frags["expected_return.cursor_sql"], ""),
            )
            erg_p.write_text(erg_orig, encoding="utf-8")

            # Mutation B: model_artifact_registry.py evidence_reference
            mar_p = tmp_root / "ml-controller/services/model_artifact_registry.py"
            mar_orig = mar_p.read_text(encoding="utf-8-sig")
            mar_p.write_text(
                mar_orig.replace(
                    "evidence_reference = '(SELECT promotion_evidence_json FROM model_champion_pointers WHERE model_name=?)'",
                    "evidence_reference = '(SELECT promotion_reason FROM model_champion_pointers WHERE model_name=?)'",
                    1,
                ),
                encoding="utf-8",
            )
            mut_b = extract_batch1_source_fragments(tmp_root)
            self.assertNotEqual(
                mut_b["model_artifact_registry.evidence_reference"],
                base_frags["model_artifact_registry.evidence_reference"],
            )
            mar_p.write_text(mar_orig, encoding="utf-8")

            # Mutation C: opb_nav_serving_source.json ev_fence_sql
            ev_p = tmp_root / "ml-controller/services/opb_nav_serving_source.json"
            ev_orig = ev_p.read_text(encoding="utf-8-sig")
            ev_p.write_text(ev_orig.replace("ORDER BY p.model_name", "ORDER BY p.model_name DESC", 1), encoding="utf-8")
            mut_c = extract_batch1_source_fragments(tmp_root)
            self.assertNotEqual(mut_c["opb_nav.ev_fence_sql"], base_frags["opb_nav.ev_fence_sql"])
            ev_p.write_text(ev_orig, encoding="utf-8")

    def test_mutation_guards_fail_red_on_structural_and_nulls_regressions(self) -> None:
        # Mutation 1: Dropping NULLS LAST on nullable UTC datetime ORDER BY
        v1_spec = self.catalog["learning:read:848508bb2d8e2c2a"]
        mut_nulls = Batch1DualSql(
            **{**v1_spec.__dict__, "pg_sql": v1_spec.pg_sql.replace("DESC NULLS LAST", "DESC")}
        )
        self.assertTrue(
            any("nullable_order_by_missing_nulls_clause" in e for e in validate_batch1_dual_sql_pair(mut_nulls, self.learning_schema))
        )

        # Mutation 2: Dropping NULLS FIRST on nullable json_extract alias ORDER BY
        v2_rows = self.catalog["learning:read:ea0181c8e281319d"]
        mut_alias = Batch1DualSql(
            **{**v2_rows.__dict__, "pg_sql": v2_rows.pg_sql.replace("strategy_id ASC NULLS FIRST", "strategy_id ASC")}
        )
        self.assertTrue(
            any("nullable_alias_order_by_missing_nulls_clause" in e for e in validate_batch1_dual_sql_pair(mut_alias, self.learning_schema))
        )

        # Mutation 3: A10 SELECT * on a legacy_rowid table (model_artifact_registry)
        reg_spec = self.catalog["learning:read:da52b95fb1522909"]
        mut_star = Batch1DualSql(
            **{**reg_spec.__dict__, "pg_sql": "SELECT * FROM learning.model_artifact_registry WHERE artifact_id = $1"}
        )
        self.assertTrue(
            any("select_star_on_legacy_rowid_table" in e for e in validate_batch1_dual_sql_pair(mut_star, self.learning_schema))
        )

        # Mutation 4: ON CONFLICT DO UPDATE wrong EXCLUDED column (covers CR r1 F2 #1 & #6)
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
        self.assertTrue(
            any("on_conflict_excluded_column_mismatch" in e for e in validate_batch1_dual_sql_pair(mut_upsert, self.learning_schema))
        )

        # Mutation 5: Dropping a DO UPDATE column (covers CR r1 F2 #3 & #5)
        run_upsert = self.catalog["learning:write:4c6a0c44b70fa41e"]
        mut_drop_col = Batch1DualSql(
            **{**run_upsert.__dict__, "pg_sql": run_upsert.pg_sql.replace("    log_loss = EXCLUDED.log_loss,\n", "")}
        )
        self.assertTrue(
            any("on_conflict_do_update_missing_columns" in e for e in validate_batch1_dual_sql_pair(mut_drop_col, self.learning_schema))
        )

        # Mutation 6: Dropping WHERE status <> 'promoted' (covers CR r1 F2 #2)
        mut_drop_where = Batch1DualSql(
            **{**run_upsert.__dict__, "pg_sql": run_upsert.pg_sql.replace("WHERE learning.strategy_route_calibration_runs_v1.status <> 'promoted'", "")}
        )
        self.assertTrue(
            any("where_ne_literal_predicate_missing_in_pg" in e for e in validate_batch1_dual_sql_pair(mut_drop_where, self.learning_schema))
        )

        # Mutation 7: Dropping ON CONFLICT DO NOTHING on INSERT OR IGNORE (covers CR r1 F2 #7 & #8)
        nom_ins = self.catalog["learning:write:01d496080c307a7e"]
        mut_drop_ignore = Batch1DualSql(
            **{**nom_ins.__dict__, "pg_sql": nom_ins.pg_sql.replace("ON CONFLICT DO NOTHING", "")}
        )
        self.assertTrue(
            any("insert_or_ignore_missing_on_conflict_do_nothing" in e for e in validate_batch1_dual_sql_pair(mut_drop_ignore, self.learning_schema))
        )

    def test_phase1_unwired_contract_no_routing_imports_in_batch1_files(self) -> None:
        forbidden_markers = (
            "pgNativeRouting",
            "pg_native_routing",
            "routed_query",
            "routed_execute",
            "routed_batch_execute",
            "freeze_flow_routing",
        )
        for rel in BATCH1_ALL_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            for marker in forbidden_markers:
                self.assertNotIn(marker, src, f"Phase 1 unwired violation: {marker} found in {rel}")


if __name__ == "__main__":
    unittest.main()
