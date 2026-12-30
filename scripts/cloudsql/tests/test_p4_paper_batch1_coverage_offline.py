#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 1, r2): Offline CI coverage, structural parity,
lock metadata enforcement (SPEC #5), live-verified SHA-256 lockfile check (SPEC #7),
and ALL 5 CR r1 F4 real-TS mutation guards (runs in CI WITHOUT PostgreSQL).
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
    load_batch1_lock_statements,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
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
_NULLABLE_AGG_ORDER_ALIASES = frozenset({"last_seen"})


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


def validate_batch1_dual_sql_pair(spec: PaperBatch1DualSql, schemas: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    dom = spec.domain
    schema = schemas[dom]

    # 1. Placeholder count & contiguous coverage parity (`$1..$N`)
    d1_n = _count_d1_placeholders(d1_sql)
    pg_nums = _pg_placeholder_numbers(pg_sql)
    pg_max = max(pg_nums) if pg_nums else 0
    if d1_n != pg_max:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_max}")
    expected_set = set(range(1, d1_n + 1))
    if set(pg_nums) != expected_set:
        errors.append(f"placeholder_set_mismatch: expected={sorted(expected_set)} actual={sorted(set(pg_nums))}")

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
    # PG may add one trailing unique tie-breaker (`id ASC` = SQLite rowid order, or `symbol ASC` on core.stocks).
    if len(pg_order) == len(d1_order) + 1 and (
        (d1_order and pg_order[-1] == ("id", "ASC", None))
        or (not d1_order and pg_order[-1] == ("symbol", "ASC", None))
    ):
        pg_order = pg_order[:-1]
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


def _make_mutated_repo_copy(td: Path, target_lib_file: str, mutator) -> Path:
    """Create a lightweight symlinked repo copy with ONE mutated `worker/src/lib/<file>`."""
    (td / "scripts").symlink_to(REPO_ROOT / "scripts")
    (td / "ml-controller").symlink_to(REPO_ROOT / "ml-controller")
    (td / "ml-service").symlink_to(REPO_ROOT / "ml-service")
    (td / "tools").symlink_to(REPO_ROOT / "tools")
    (td / "worker" / "src" / "lib").mkdir(parents=True)
    (td / "worker" / "domain-schemas").symlink_to(REPO_ROOT / "worker" / "domain-schemas")
    (td / "worker" / "src" / "monitoring").symlink_to(REPO_ROOT / "worker" / "src" / "monitoring")
    for p in (REPO_ROOT / "worker" / "src").iterdir():
        if p.name not in ("lib", "monitoring"):
            (td / "worker" / "src" / p.name).symlink_to(p)
    for p in (REPO_ROOT / "worker" / "src" / "lib").iterdir():
        target = td / "worker" / "src" / "lib" / p.name
        if p.name == target_lib_file:
            orig = p.read_text(encoding="utf-8")
            mutated = mutator(orig)
            assert mutated != orig, f"Mutator did not modify {target_lib_file}"
            target.write_text(mutated, encoding="utf-8")
        else:
            target.symlink_to(p)
    return td


class TestP4PaperBatch1CoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_batch1_dual_sql(REPO_ROOT)
        cls.locks = load_batch1_lock_statements(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / f"worker/domain-schemas/{dom}.sql")
            for dom in ("paper", "core", "ops")
        }

    def test_100_percent_inventory_and_live_parity_coverage(self) -> None:
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        inv_keys = {s["statement_key"] for s in inv["statements"] if s["file"] in set(BATCH1_FILES)}
        catalog_inv_keys = {v.inventory_key for v in self.catalog.values()}
        self.assertEqual(inv_keys, catalog_inv_keys, "Catalog inventory keys mismatch all_sql_inventory.json")
        self.assertEqual(len(inv_keys), 89)
        self.assertEqual(len(self.catalog), 91)

        covered = set(live_mod.COVERED_STATEMENT_KEYS)
        self.assertEqual(set(self.catalog.keys()), covered)

        live_src = (TESTS_DIR / "test_p4_paper_batch1_parity_live.py").read_text(encoding="utf-8")
        for stmt_key in sorted(self.catalog.keys()):
            self.assertIn(f'"{stmt_key}"', live_src, f"Statement {stmt_key} not invoked in live parity test")

    def test_spec_concurrency_lock_constants_and_inventory_lock_column(self) -> None:
        # F1 + SPEC #2–#4: standalone lock + 5s timeout constants exist and match contract verbatim
        expected_lock = "SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE"
        self.assertEqual(self.locks["rebuild_lock_timeout"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(self.locks["rebuild_head_for_update"], expected_lock)
        self.assertEqual(self.locks["p5_lock_timeout"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(self.locks["p5_head_for_update"], expected_lock)

        # SPEC #5: ZERO blank lock / lock_rationale on ANY Batch 1 write in all_sql_inventory.json
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        missing_locks = [
            s["statement_key"]
            for s in inv["statements"]
            if s["file"] in set(BATCH1_FILES)
            and s["direction"] == "write"
            and (not s.get("lock") or not s.get("lock_rationale"))
        ]
        self.assertEqual(missing_locks, [], f"Batch 1 writes missing lock metadata: {missing_locks}")

    def test_phase1_scope_excludes_entry_exit_and_routing_files(self) -> None:
        for forbidden in (
            "worker/src/lib/paperEntryTasks.ts",
            "worker/src/lib/paperExitTasks.ts",
            "worker/src/lib/pgNativeRouting.ts",
            "ml-controller/services/pg_native_routing.py",
        ):
            self.assertNotIn(forbidden, BATCH1_FILES)

    def test_all_91_statements_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_key, spec in sorted(self.catalog.items()):
            errs = validate_batch1_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_key] = errs
        self.assertEqual(all_errors, {}, f"Offline Batch 1 SQL parity violations: {all_errors}")

    def test_spec_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        lock_path = CLOUDSQL_DIR / "p4_paper_batch1_parity_sha_lock.json"
        pairs = {k: (spec.d1_sql, spec.pg_sql) for k, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(errs, [], f"Live-verified SHA-256 lockfile drift: {errs}")

        # Mutation: changing PG SQL `plan_id = $2` -> `plan_id <> $2` MUST fail SHA lockfile RED
        mut_pairs = dict(pairs)
        k_swap = "paper:write:8b4df942fcd801d9"
        d1_s, pg_s = mut_pairs[k_swap]
        mut_pairs[k_swap] = (d1_s, pg_s.replace("AND plan_id = $2", "AND plan_id <> $2"))
        mut_errs = verify_parity_sha_lockfile(lock_path, mut_pairs)
        self.assertTrue(any(f"sha_drift:{k_swap}" == e for e in mut_errs), mut_errs)

    def test_f4_all_five_cr_r1_real_ts_mutations_fail_red(self) -> None:
        """CR r1 F4: Verify ALL 5 exact mutations on REAL production TS files fail RED via live `tsx` extraction."""
        lock_path = CLOUDSQL_DIR / "p4_paper_batch1_parity_sha_lock.json"

        cases: list[tuple[str, str, Any, str]] = [
            (
                "1_positionEhat_SLICE_COLUMNS",
                "positionEhat.ts",
                lambda s: s.replace("p.plan_id, p.signal_date", "p.plan_id, p.created_at"),
                "paper:read:eabd06efbe60a1dc",
            ),
            (
                "2_pendingBuyExecutionPreview_not_in_reason",
                "pendingBuyExecutionPreview.ts",
                lambda s: s.replace("'swing_second_breakout_waiting'", "'swing_second_breakout_mutated'", 1),
                "paper:read:9cca251c7e7bcbe2",
            ),
            (
                "3_premarketInfraHaltRebuild_cas_predicate",
                "premarketInfraHaltRebuild.ts",
                lambda s: s.replace("AND plan_id = $2", "AND plan_id <> $2", 1),
                "paper:write:8b4df942fcd801d9",
            ),
            (
                "4_paperBarHealth_source_name",
                "paperBarHealth.ts",
                lambda s: s.replace("'or15-5m-orl8-20-v1'", "'or15-mutated-source'"),
                "paper:read:3e8ed2134bbafd10",
            ),
            (
                "5_pendingBuyDisplayContext_pg_param_index",
                "pendingBuyDisplayContext.ts",
                lambda s: s.replace("i + 3", "i + 2"),
                "paper:read:df3094051cd78d28",
            ),
        ]

        for label, fname, mutator, expected_key in cases:
            with self.subTest(mutation=label), tempfile.TemporaryDirectory() as td:
                mut_root = _make_mutated_repo_copy(Path(td), fname, mutator)
                mut_cat = load_batch1_dual_sql(mut_root)
                mut_pairs = {k: (spec.d1_sql, spec.pg_sql) for k, spec in mut_cat.items()}
                sha_errs = verify_parity_sha_lockfile(lock_path, mut_pairs)
                self.assertTrue(
                    any(f"sha_drift:{expected_key}" == e for e in sha_errs),
                    f"{label}: expected sha_drift:{expected_key}, got {sha_errs}",
                )
                if label == "5_pendingBuyDisplayContext_pg_param_index":
                    # Must ALSO fail structural placeholder guard offline (max=$3 != 4)!
                    struct_errs = validate_batch1_dual_sql_pair(mut_cat[expected_key], self.schemas)
                    self.assertTrue(
                        any("placeholder_count_mismatch" in e for e in struct_errs),
                        f"{label}: expected placeholder_count_mismatch, got {struct_errs}",
                    )

    def test_structural_mutation_guards_fail_red(self) -> None:
        sltp_spec = self.catalog["paper:read:8be2e606824532f3"]
        # Synthetic nullable-column ORDER BY (`note` is nullable in paper_orders) without NULLS LAST MUST fail RED
        mut_nulls = PaperBatch1DualSql(
            **{
                **sltp_spec.__dict__,
                "d1_sql": sltp_spec.d1_sql.replace("ORDER BY created_at ASC", "ORDER BY note DESC"),
                "pg_sql": sltp_spec.pg_sql.replace("ORDER BY created_at ASC NULLS FIRST", "ORDER BY note DESC"),
            }
        )
        self.assertIn("ORDER BY created_at ASC NULLS FIRST, id ASC", sltp_spec.pg_sql)
        errs1 = validate_batch1_dual_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs1), errs1)

        # Reversed ORDER BY direction MUST fail RED
        mut_dir = PaperBatch1DualSql(
            **{**sltp_spec.__dict__, "pg_sql": sltp_spec.pg_sql.replace("created_at ASC NULLS FIRST", "created_at DESC NULLS LAST")}
        )
        errs_dir = validate_batch1_dual_sql_pair(mut_dir, self.schemas)
        self.assertTrue(any("order_by_mismatch" in e for e in errs_dir), errs_dir)

        cron_spec = self.catalog["paper:read:8034e4181737e499"]
        mut_where = PaperBatch1DualSql(
            **{**cron_spec.__dict__, "pg_sql": cron_spec.pg_sql.replace("AND side = 'buy'", "")}
        )
        errs2 = validate_batch1_dual_sql_pair(mut_where, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs2), errs2)

        with tempfile.TemporaryDirectory() as td:
            mut_root = _make_mutated_repo_copy(
                Path(td),
                "paperRescoreTasks.ts",
                lambda s: re.sub(r"export const PAPER_RESCORE_OPEN_POSITIONS_PG_SQL = `[\s\S]*?`", "", s),
            )
            with self.assertRaises(ValueError) as ctx:
                load_batch1_dual_sql(mut_root)
            self.assertIn("PAPER_RESCORE_OPEN_POSITIONS_PG_SQL", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
