#!/usr/bin/env python3
"""Card #957 (P4 paper Batch 2): Offline CI coverage, structural/semantic SQL parity,
SPEC #5 write-lock enforcement (incl. F1 rowLockSql FOR UPDATE), F2 retention_archive
exemption/design_change checks, F3 48-source & fail-closed checks, F4 tie-breaker checks,
F5 zero-Mac-path check, SPEC #7 live-verified SHA-256 lockfile check, and real mutation
proofs turning offline CI RED (runs WITHOUT PostgreSQL).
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

from p4_paper_b2_sql_catalog import (  # noqa: E402
    BATCH2_FILES,
    PENDING_BUY_ITEMS_FRAGMENT_FILE,
    PENDING_BUY_ITEMS_FRAGMENT_KEY,
    PaperB2DualSql,
    _find_tsx_bin,
    load_b2_dual_sql,
    load_b2_lock_statements,
    load_b2_retention_runtime_bundle,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p4_paper_b2_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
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
_CAMEL_ALIAS_RE = re.compile(r"\bAS\s+([a-z][A-Za-z0-9]*[A-Z][A-Za-z0-9]*)\b")
_FORBIDDEN_PG_SQLITE_SYNTAX = (
    re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    re.compile(r"\bNOT\s+INDEXED\b", re.IGNORECASE),
    re.compile(r"\bjson_each\s*\(", re.IGNORECASE),
    re.compile(r"\bdatetime\s*\(\s*'now'", re.IGNORECASE),
    re.compile(r"(?<!legacy_)\browid\b", re.IGNORECASE),
)

# CR r2 F4: Deterministic tie-breaker requirements on same-second `paper_orders` / `paper_execution_events` queries
F4_TIEBREAKER_REQUIREMENTS: dict[str, tuple[str, str]] = {
    "core:read:19b39321a1d94890": ("id", "ASC"),    # Card #1044 unified deterministic PK order
    "paper:read:3405a03681f68f72": ("id", "ASC"),   # PG_OBSIDIAN_DECISION_LOGS_SQL (Card #1044 unified tiebreaker)
    "paper:read:11219a3871f0467d": ("id", "DESC"),  # PG_PBO_PAPER_ORDERS_SQL
    "paper:read:01acabbee0c5dd57": ("id", "DESC"),  # PAPER_GET_JOURNAL_ORDERS_PG_SQL
    "paper:read:2ee6f91fefce0db5": ("id", "DESC"),  # PG_WEEKLY_AUDIT_ORDERS_SQL
    "paper:read:07d031fbe8ffa2a5": ("id", "DESC"),  # PG_OBSIDIAN_DAILY_ORDERS_SQL
    "paper:read:3d37ecaca498d799": ("id", "DESC"),  # PG_OBSIDIAN_WEEKLY_TRADES_SQL
    "paper:read:93635e2b2e8619f5": ("id", "ASC"),   # PAPER_GET_EXECUTION_EVENTS_PG_SQL
}


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _pg_placeholder_numbers(pg_sql: str) -> list[int]:
    return [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]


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


def validate_b2_dual_sql_pair(spec: PaperB2DualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    dom = spec.domain

    # 1. Placeholder count & contiguous coverage parity (`$1..$N`)
    d1_n = _count_d1_placeholders(d1_sql)
    pg_nums = _pg_placeholder_numbers(pg_sql)
    pg_max = max(pg_nums) if pg_nums else 0
    if d1_n != pg_max:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_max}")
    expected_set = set(range(1, d1_n + 1))
    if set(pg_nums) != expected_set:
        errors.append(f"placeholder_set_mismatch: expected={sorted(expected_set)} actual={sorted(set(pg_nums))}")

    # 2. Schema qualification in PG SQL (exempt system_meta catalog queries)
    if not spec.is_system_meta:
        if f"{dom}." not in pg_sql.lower():
            errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. Forbidden SQLite-only syntax in PG SQL (incl. unary `+table.col`!)
    stripped_pg = _strip_single_quoted(pg_sql)
    for pat in _FORBIDDEN_PG_SQLITE_SYNTAX:
        if pat.search(stripped_pg):
            errors.append(f"forbidden_sqlite_syntax_in_pg:{pat.pattern}")
    if re.search(r"\+[A-Za-z_][A-Za-z0-9_]*\.", stripped_pg):
        errors.append("forbidden_sqlite_unary_plus_in_pg")

    # For SQL predicate fragments, skip full-statement ORDER BY / WHERE checks (verified live on all 9 tables!)
    if spec.is_fragment:
        return errors

    # 4. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 5. Unquoted CamelCase alias check in PG SQL (PG folds unquoted aliases to lowercase!)
    for m in _CAMEL_ALIAS_RE.finditer(stripped_pg):
        errors.append(f"unquoted_camelcase_alias_in_pg:{m.group(1)}")

    # 6. ORDER BY parity + nullable NULLS LAST / NULLS FIRST + F4 deterministic tie-breaker check
    if not spec.is_system_meta and dom in schemas:
        schema = schemas[dom]
        d1_order = _parse_order_items(d1_sql)
        pg_order = _parse_order_items(pg_sql)
        req_tb = F4_TIEBREAKER_REQUIREMENTS.get(spec.statement_key)
        expected_pg_len = len(d1_order) + (1 if req_tb is not None else 0)
        if len(pg_order) != expected_pg_len:
            errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order} (req_tiebreaker={req_tb})")
        else:
            ref_tables = [
                tbl
                for tbl in schema.tables
                if re.search(rf'\b{re.escape(dom)}\."?{re.escape(tbl)}"?\b', pg_sql, re.IGNORECASE)
            ]
            for (d_col, d_dir, _), (p_col, p_dir, p_nulls) in zip(d1_order, pg_order[: len(d1_order)]):
                d_norm = "legacy_rowid" if d_col == "rowid" else d_col
                if d_norm != p_col or d_dir != p_dir:
                    errors.append(f"order_by_mismatch: d1=({d_col} {d_dir}) vs pg=({p_col} {p_dir})")
                    continue
                bare_col = p_col.split(".")[-1].strip('"')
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
            if req_tb is not None:
                tb_col, tb_dir, _ = pg_order[-1]
                if (tb_col, tb_dir) != req_tb:
                    errors.append(f"f4_tiebreaker_mismatch: expected={req_tb} actual={(tb_col, tb_dir)}")

        # 7. WHERE col = 'LITERAL' predicate parity
        d1_lits = _where_eq_literals(d1_sql)
        pg_lits = _where_eq_literals(pg_sql)
        missing_lits = d1_lits - pg_lits
        if missing_lits:
            errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP4PaperB2CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_b2_dual_sql(REPO_ROOT)
        cls.locks = load_b2_lock_statements(REPO_ROOT)
        cls.retention_bundle = load_b2_retention_runtime_bundle(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("paper", "core", "market", "learning", "ops", "execution", "research")
        }

    def test_01_100_percent_inventory_and_live_suite_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        b2_set = set(BATCH2_FILES)
        expected_inv_keys = {
            e["statement_key"]
            for e in inv_doc["statements"]
            if (
                (e["file"] in b2_set and e["pg_native_status"] == "pending")
                or e["file"] == "worker/src/lib/retentionSourceProtection.ts"
                or e["statement_key"] == PENDING_BUY_ITEMS_FRAGMENT_KEY
            )
        }
        actual_inv_keys = {spec.inventory_key for spec in self.catalog.values()}
        self.assertEqual(len(BATCH2_FILES), 14)
        self.assertEqual(len(expected_inv_keys), 99)
        self.assertEqual(actual_inv_keys, expected_inv_keys)

        catalog_keys = set(self.catalog.keys())
        covered_keys = set(live_mod.COVERED_STATEMENT_KEYS)
        self.assertEqual(catalog_keys, covered_keys)
        self.assertEqual(len(catalog_keys), 103)

        live_src = (TESTS_DIR / "test_p4_paper_b2_parity_live.py").read_text(encoding="utf-8")
        for stmt_key in sorted(catalog_keys):
            if stmt_key.startswith(f"{live_mod.POST_VERIFY_PAPER_ROWS_KEY}:"):
                tbl = stmt_key.split(":")[-1]
                self.assertIn(tbl, live_src)
            elif stmt_key.endswith(":archive_scan"):
                self.assertIn(":archive_scan", live_src)
            elif self.catalog[stmt_key].is_fragment:
                self.assertIn("FRAGMENT_INVENTORY_KEYS", live_src)
            else:
                self.assertIn(f'"{stmt_key}"', live_src, f"{stmt_key} not directly invoked in live test")

    def test_02_all_103_entries_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_key, spec in sorted(self.catalog.items()):
            errs = validate_b2_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_key] = errs
        self.assertEqual(all_errors, {}, f"Offline SQL parity violations: {all_errors}")

    def test_03_spec_rule_5_all_14_writes_registered_with_live_code_lock_markers_and_f1_row_lock(self) -> None:
        locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8-sig"))
        b2_set = set(BATCH2_FILES)
        b2_rules = [r for r in locks_doc.get("rules", []) if r.get("file") in b2_set]
        self.assertEqual(len(b2_rules), 14, f"Expected all 14 957-b2 writes in sql_write_locks.json, got {len(b2_rules)}")

        non_single = [r for r in b2_rules if r.get("lock") != "single_row"]
        single = [r for r in b2_rules if r.get("lock") == "single_row"]
        self.assertEqual(len(non_single), 12)  # 11 paper.ts + 1 retentionExactRows.ts
        self.assertEqual(len(single), 2)       # 1 weekly_audit + 1 backfill

        # F2: retention_archive.py must NOT be in sql_write_locks.json
        ret_arch_rules = [r for r in locks_doc.get("rules", []) if r.get("file") == "ml-controller/services/retention_archive.py"]
        self.assertEqual(ret_arch_rules, [])

        for rule in non_single:
            rel_file = str(rule["file"])
            src = (REPO_ROOT / rel_file).read_text(encoding="utf-8-sig")
            self.assertIn(rule["lock"], src)
            self.assertEqual(rule.get("lock_timeout"), "SET LOCAL lock_timeout = '5s'")
            self.assertIn(rule["lock_timeout"], src)
            markers = rule.get("code_lock_markers") or []
            self.assertGreaterEqual(len(markers), 3)
            for m in markers:
                self.assertIn(m, src)

        # F1: Verify retention row-level FOR UPDATE lock SQL (both `id` and `legacy_rowid`!)
        self.assertEqual(self.locks["paper_route_lock_timeout"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(
            self.locks["paper_route_head_for_update"],
            "SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE",
        )
        self.assertEqual(self.locks["retention_lock_timeout"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(
            self.locks["retention_advisory_lock"],
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
        )
        self.assertIn("ORDER BY \"id\" ASC FOR UPDATE", self.locks["retention_row_lock_id"])
        self.assertIn("$1::text::jsonb", self.locks["retention_row_lock_id"])
        self.assertIn("ORDER BY \"legacy_rowid\" ASC FOR UPDATE", self.locks["retention_row_lock_legacy_rowid"])

    def test_04_f2_f3_f5_guards_offline(self) -> None:
        # F2: retention_archive.py has ZERO PG_* constants/builders and inventory marks 7 local_sqlite_exempt + 1 design_change_required
        ret_arch_src = (REPO_ROOT / "ml-controller/services/retention_archive.py").read_text(encoding="utf-8-sig")
        self.assertNotIn("PG_RETENTION_ARCHIVE", ret_arch_src)
        self.assertNotIn("build_pg_", ret_arch_src)

        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        ra_rows = [s for s in inv_doc["statements"] if s["file"] == "ml-controller/services/retention_archive.py"]
        self.assertEqual(len(ra_rows), 8)
        self.assertEqual(sum(1 for r in ra_rows if r["pg_native_status"] == "local_sqlite_exempt"), 7)
        self.assertEqual(sum(1 for r in ra_rows if r["pg_native_status"] == "design_change_required"), 1)

        # F3: All 48 real retention sources build cleanly + all 9 protected tables present + fail-closed works
        self.assertEqual(len(self.retention_bundle["all48RetentionSources"]), 48)
        self.assertEqual(len(self.retention_bundle["protected9Tables"]), 9)
        self.assertEqual(
            self.retention_bundle["failClosedErrors"],
            {
                "delete": "retention_pg_condition_required",
                "probe": "retention_pg_condition_required",
                "select": "retention_pg_condition_required",
            },
        )

        # F5: Zero hardcoded local machine volume paths in b2 scripts/tests!
        for rel in (
            "scripts/cloudsql/p4_paper_b2_sql_catalog.py",
            "scripts/cloudsql/extract_p4_b2_ts_runtime.ts",
            "scripts/cloudsql/tests/test_p4_paper_b2_coverage_offline.py",
            "scripts/cloudsql/tests/test_p4_paper_b2_parity_live.py",
        ):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("/Volumes/" + "FireCuda", src, f"Hardcoded Mac path in {rel}")
        # Verify `_find_tsx_bin` resolves from REPO_ROOT even when passed a nonexistent temp dir
        with tempfile.TemporaryDirectory(prefix="p4_b2_tsx_check_") as empty_dir:
            resolved = _find_tsx_bin(Path(empty_dir))
            self.assertTrue(resolved.exists())

    def test_05_spec_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        lock_path = CLOUDSQL_DIR / "p4_paper_b2_parity_sha_lock.json"
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def test_06_real_mutations_turn_offline_ci_red(self) -> None:
        # Mutation 1: dropping NULLS LAST on nullable decision_logs.total_score DESC
        obs_spec = self.catalog["paper:read:3405a03681f68f72"]
        mut_nulls = PaperB2DualSql(
            **{**obs_spec.__dict__, "pg_sql": obs_spec.pg_sql.replace("DESC NULLS LAST", "DESC")}
        )
        errs1 = validate_b2_dual_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs1), errs1)

        # Mutation 2: swapping EXCLUDED column on paper_positions ON CONFLICT DO UPDATE
        pos_spec = self.catalog["paper:write:0fdc896fb33b4389"]
        mut_excl = PaperB2DualSql(
            **{**pos_spec.__dict__, "pg_sql": pos_spec.pg_sql.replace("shares = EXCLUDED.shares", "shares = EXCLUDED.avg_cost")}
        )
        errs2 = validate_b2_dual_sql_pair(mut_excl, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs2), errs2)

        # Mutation 3: unquoting CamelCase alias in postVerifyOwnerEvidence.ts
        pv_spec = self.catalog["paper:read:46dc447aa71fa798:paper_challenger_candidates"]
        mut_alias = PaperB2DualSql(
            **{**pv_spec.__dict__, "pg_sql": pv_spec.pg_sql.replace('AS "candidateId"', "AS candidateId")}
        )
        errs3 = validate_b2_dual_sql_pair(mut_alias, self.schemas)
        self.assertTrue(any("unquoted_camelcase_alias_in_pg" in e for e in errs3), errs3)

        # Mutation 4 (F4): removing `, id DESC` from PBO orders OR `, id ASC` from execution events turns offline CI RED!
        pbo_spec = self.catalog["paper:read:11219a3871f0467d"]
        mut_f4_pbo = PaperB2DualSql(
            **{**pbo_spec.__dict__, "pg_sql": pbo_spec.pg_sql.replace(", id DESC", "")}
        )
        errs4a = validate_b2_dual_sql_pair(mut_f4_pbo, self.schemas)
        self.assertTrue(any("order_by_arity_mismatch" in e for e in errs4a), errs4a)

        ev_spec = self.catalog["paper:read:93635e2b2e8619f5"]
        mut_f4_ev = PaperB2DualSql(
            **{**ev_spec.__dict__, "pg_sql": ev_spec.pg_sql.replace(", id ASC", ", id DESC")}
        )
        errs4b = validate_b2_dual_sql_pair(mut_f4_ev, self.schemas)
        self.assertTrue(any("f4_tiebreaker_mismatch" in e for e in errs4b), errs4b)

        # Mutation 5: REAL production file edit in isolated temp copy (NO node_modules in temp dir!) turns SHA-256 lockfile RED!
        with tempfile.TemporaryDirectory(prefix="p4_b2_mut_") as tmp:
            tmp_root = Path(tmp)
            for rel in (*BATCH2_FILES, PENDING_BUY_ITEMS_FRAGMENT_FILE):
                dst = tmp_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, dst)
            for extra in (
                "scripts/cloudsql/all_sql_inventory.json",
                "worker/domain-schemas",
                "worker/src/generated",
                "worker/src/lib",
                "worker/src/types.ts",
                "worker/src/types",
                "worker/package.json",
                "infra",
            ):
                src = REPO_ROOT / extra
                dst = tmp_root / extra
                if src.is_dir():
                    shutil.copytree(src, dst, dirs_exist_ok=True)
                elif src.is_file():
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
            mc_path = tmp_root / "ml-controller/services/monte_carlo_service.py"
            mc_src = mc_path.read_text(encoding="utf-8")
            self.assertIn("ORDER BY date ASC, created_at ASC, id ASC", mc_src)
            mc_path.write_text(
                mc_src.replace("ORDER BY date ASC, created_at ASC, id ASC", "ORDER BY date DESC, created_at ASC, id ASC", 1),
                encoding="utf-8",
            )
            dd_path = tmp_root / "worker/src/lib/paperDrawdownCheck.ts"
            dd_src = dd_path.read_text(encoding="utf-8")
            dd_target = "FROM paper.paper_daily_snapshots\n   WHERE account_id = $1\n   ORDER BY date ASC`"
            self.assertIn(dd_target, dd_src)
            dd_path.write_text(
                dd_src.replace(
                    dd_target,
                    "FROM paper.paper_daily_snapshots\n   WHERE account_id = $1\n   ORDER BY date DESC`",
                    1,
                ),
                encoding="utf-8",
            )
            mutated_catalog = load_b2_dual_sql(tmp_root)
            mutated_pairs = {sid: (s.d1_sql, s.pg_sql) for sid, s in mutated_catalog.items()}
            lock_errs = verify_parity_sha_lockfile(CLOUDSQL_DIR / "p4_paper_b2_parity_sha_lock.json", mutated_pairs)
            self.assertIn("sha_drift:paper:read:455d8d0965b78b5e", lock_errs)
            self.assertIn("sha_drift:paper:read:c797baee386c8698", lock_errs)


if __name__ == "__main__":
    unittest.main()
