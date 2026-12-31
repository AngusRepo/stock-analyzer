#!/usr/bin/env python3
"""Card #953 (P0, CR r1 F2/F5/F6): Offline CI coverage, SQL semantic parity, and
routing-wiring guardrails (runs in CI WITHOUT PostgreSQL).

Catches offline (without needing live PG16):
  1. Missing parity test coverage: 100% of `load_all_pilot_dual_sql()` statement_ids MUST
     be in `test_p0_execution_research_parity_live.COVERED_STATEMENT_IDS`.
  2. Copy-pasted SQL in live tests: `test_p0_execution_research_parity_live.py` must drive
     every catalog statement through `_run_catalog_case(..., stmt_id)` rather than
     duplicating production SQL literals.
  3. Structural SQL mutations (CR r1 F5 mutation repros):
     - `pbo_audit_store`: mutating `pbo = EXCLUDED.pbo` -> `pbo = EXCLUDED.degradation` FAILS RED!
     - `promotion_service`: reversing `ORDER BY run_date DESC` -> `ASC` FAILS RED!
     - `claim_leg`: dropping `status = 'RESERVED'` from `WHERE` FAILS RED!
     - Nullable `ORDER BY` column missing `NULLS LAST` (DESC) / `NULLS FIRST` (ASC) FAILS RED!
     - Placeholder count mismatch (`?` vs max `$N`) FAILS RED!
     - Missing schema qualification (`execution.` / `research.`) FAILS RED!
  4. F2 Python routing wiring guard:
     - Zero env-var routing fallback (`DB_ROUTING_V1_`, `DB_ROUTING_STRICT`, `resolve_domain_routing_from_env`)
       in `ml-controller/services/pg_native_routing.py`.
     - Every execution/research Controller/Job/Gateway entrypoint wires `freeze_flow_routing` or
       `flow_routing_dependency`.
"""
from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p0_pilot_sql_catalog import PilotDualSql, load_all_pilot_dual_sql  # noqa: E402
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p0_execution_research_parity_live as live_mod  # noqa: E402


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
    """Extract `(col_expr_lower, direction, nulls_clause_or_none)` from the final ORDER BY."""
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
    """Extract `(col_lower, literal)` pairs from `WHERE ... col = 'LIT'` predicates."""
    out: set[tuple[str, str]] = set()
    for m in _WHERE_CLAUSE_RE.finditer(sql):
        clause = m.group(1)
        for eq in re.finditer(r"\b([a-z_][a-z0-9_]*)\s*=\s*'([^']*)'", clause, re.IGNORECASE):
            out.add((eq.group(1).lower(), eq.group(2)))
    return out


def validate_pilot_dual_sql_pair(spec: PilotDualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one `(d1_sql, pg_sql)` pair."""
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

    # 2. Schema qualification in PG SQL (exempt pg_trigger metadata check)
    if spec.statement_id != "research.trial_ledger.assert_immutable_triggers":
        if f"{dom}." not in pg_sql.lower():
            errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment (catches pbo_audit_store mutation!)
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 4. ORDER BY column & direction parity + NULLS LAST/FIRST on nullable columns (catches promotion_service + F6!)
    d1_order = _parse_order_items(d1_sql)
    pg_order = _parse_order_items(pg_sql)
    if len(d1_order) != len(pg_order):
        errors.append(f"order_by_arity_mismatch: d1={d1_order} vs pg={pg_order}")
    else:
        # Determine referenced domain tables to check column nullability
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
            if col_metas and any(not (c.not_null or c.pk_order > 0) for c in col_metas):
                expected_nulls = "NULLS LAST" if p_dir == "DESC" else "NULLS FIRST"
                if p_nulls != expected_nulls:
                    errors.append(
                        f"nullable_order_by_missing_nulls_clause: {p_col} {p_dir} expected {expected_nulls}, got {p_nulls}"
                    )

    # 5. WHERE col = 'LITERAL' predicate parity (catches claim_leg removing status = 'RESERVED'!)
    d1_lits = _where_eq_literals(d1_sql)
    pg_lits = _where_eq_literals(pg_sql)
    # Exempt sqlite_master -> pg_trigger system catalog translation
    if spec.statement_id != "research.trial_ledger.assert_immutable_triggers":
        missing_lits = d1_lits - pg_lits
        if missing_lits:
            errors.append(f"where_literal_predicate_missing_in_pg: {sorted(missing_lits)}")

    return errors


class TestP0PilotCoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_pilot_dual_sql(REPO_ROOT)
        cls.schemas = {
            "execution": load_domain_schema("execution", REPO_ROOT / "worker/domain-schemas/execution.sql"),
            "research": load_domain_schema("research", REPO_ROOT / "worker/domain-schemas/research.sql"),
        }

    def test_f5_100_percent_catalog_coverage_in_live_parity_suite(self) -> None:
        catalog_ids = set(self.catalog.keys())
        covered_ids = set(live_mod.COVERED_STATEMENT_IDS)
        missing = sorted(catalog_ids - covered_ids)
        extra = sorted(covered_ids - catalog_ids)
        self.assertEqual(missing, [], f"Pilot statements missing from live parity suite: {missing}")
        self.assertEqual(extra, [], f"Stale statement_ids in live parity suite: {extra}")
        self.assertEqual(len(catalog_ids), 89)

        # Verify every single statement_id is referenced in a `_run_catalog_case` call in the live test source
        live_src = (TESTS_DIR / "test_p0_execution_research_parity_live.py").read_text(encoding="utf-8")
        for stmt_id in sorted(catalog_ids):
            if ".trial_ledger." in stmt_id and stmt_id != "research.trial_ledger.assert_immutable_triggers":
                # Executed dynamically via loop over rtl.TABLES
                prefix = stmt_id.rsplit(".", 1)[0]
                self.assertIn(prefix, live_src, f"Dynamic trial_ledger prefix {prefix} not found in live test")
            else:
                self.assertIn(f'"{stmt_id}"', live_src, f"Statement {stmt_id} not invoked in live parity test")

    def test_f5_all_87_statements_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for stmt_id, spec in sorted(self.catalog.items()):
            errs = validate_pilot_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[stmt_id] = errs
        self.assertEqual(all_errors, {}, f"Offline SQL parity violations: {all_errors}")

    def test_f5_offline_guard_catches_all_three_cr_r1_mutations(self) -> None:
        # Mutation 1: pbo_audit_store wrong EXCLUDED column
        pbo_spec = self.catalog["research.pbo_audit.upsert"]
        mut_pbo = PilotDualSql(
            **{
                **pbo_spec.__dict__,
                "pg_sql": pbo_spec.pg_sql.replace("pbo = EXCLUDED.pbo", "pbo = EXCLUDED.degradation"),
            }
        )
        errs1 = validate_pilot_dual_sql_pair(mut_pbo, self.schemas)
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in errs1), errs1)

        # Mutation 2: promotion_service reversed ORDER BY direction
        promo_spec = self.catalog["research.promotion.latest_backtest"]
        mut_promo = PilotDualSql(
            **{
                **promo_spec.__dict__,
                "pg_sql": promo_spec.pg_sql.replace("run_date DESC", "run_date ASC"),
            }
        )
        errs2 = validate_pilot_dual_sql_pair(mut_promo, self.schemas)
        self.assertTrue(any("order_by_mismatch" in e for e in errs2), errs2)

        # Mutation 3: claim_leg dropping `status = 'RESERVED'`
        claim_spec = self.catalog["exec.legs.claim"]
        mut_claim = PilotDualSql(
            **{
                **claim_spec.__dict__,
                "pg_sql": claim_spec.pg_sql.replace("AND status = 'RESERVED'", ""),
            }
        )
        errs3 = validate_pilot_dual_sql_pair(mut_claim, self.schemas)
        self.assertTrue(any("where_literal_predicate_missing_in_pg" in e for e in errs3), errs3)

        # Mutation 4 (F6): dropping NULLS LAST on nullable created_at DESC
        mut_nulls = PilotDualSql(
            **{
                **promo_spec.__dict__,
                "pg_sql": promo_spec.pg_sql.replace("created_at DESC NULLS LAST", "created_at DESC"),
            }
        )
        errs4 = validate_pilot_dual_sql_pair(mut_nulls, self.schemas)
        self.assertTrue(any("nullable_order_by_missing_nulls_clause" in e for e in errs4), errs4)

    def test_f2_python_routing_has_zero_env_fallback_and_all_entrypoints_wired(self) -> None:
        routing_src = (ML_CONTROLLER_DIR / "services" / "pg_native_routing.py").read_text(encoding="utf-8")
        for forbidden in ("DB_ROUTING_V1_", "DB_ROUTING_STRICT", "resolve_domain_routing_from_env", "os.environ"):
            self.assertNotIn(forbidden, routing_src, f"Forbidden env fallback {forbidden} in pg_native_routing.py")

        required_entrypoints = [
            "ml-controller/execution_gateway_app.py",
            "ml-controller/routers/audit.py",
            "ml-controller/routers/backtest.py",
            "ml-controller/routers/research_validation.py",
            "ml-controller/routers/config_pool.py",
            "ml-controller/routers/optuna.py",
            "ml-controller/routers/strategy_mining.py",
            "ml-controller/optuna_job_main.py",
            "ml-controller/strategy_mining_job_main.py",
            "ml-controller/services/weekly_operations.py",
        ]
        for rel in required_entrypoints:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertTrue(
                any(
                    marker in src
                    for marker in ("freeze_flow_routing", "flow_routing_dependency", "parse_domain_routing_raw")
                ),
                f"Entrypoint {rel} does not freeze or validate flow routing!",
            )

    def test_f2_threaded_callers_propagate_or_freeze_routing_context(self) -> None:
        """CR r2 F2 static guard: any routed Python module spawning Thread()/.submit()
        must either propagate contextvars (copy_context) or explicitly call
        freeze_flow_routing inside every spawned thread target function!
        """
        import ast

        routed_markers = (
            "pg_native_routing",
            "routed_query",
            "routed_execute",
            "routed_batch_execute",
            "broker_execution_repository",
            "research_trial_ledger",
            "pbo_service",
            "pbo_audit_store",
            "monte_carlo_service",
            "promotion_service",
            "backtest_result_store",
        )
        violations: list[str] = []
        checked_spawns = 0

        for py_path in sorted(ML_CONTROLLER_DIR.rglob("*.py")):
            if "tests" in py_path.parts or "__pycache__" in py_path.parts:
                continue
            src = py_path.read_text(encoding="utf-8-sig")
            if not any(m in src for m in routed_markers):
                continue
            tree = ast.parse(src, filename=str(py_path))
            # Index function/method bodies by name so we can verify Thread(target=self._foo)
            func_nodes: dict[str, list[ast.AST]] = {}
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    func_nodes.setdefault(node.name, []).append(node)

            rel = py_path.relative_to(REPO_ROOT).as_posix()
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                is_thread = (
                    (isinstance(func, ast.Name) and func.id == "Thread")
                    or (isinstance(func, ast.Attribute) and func.attr == "Thread")
                )
                is_submit = isinstance(func, ast.Attribute) and func.attr == "submit"
                if not (is_thread or is_submit):
                    continue

                checked_spawns += 1
                call_src = ast.get_source_segment(src, node) or ""
                if "copy_context" in call_src:
                    continue

                # Check target function body for explicit freeze_flow_routing
                target_name: str | None = None
                if is_thread:
                    for kw in node.keywords:
                        if kw.arg == "target":
                            if isinstance(kw.value, ast.Attribute):
                                target_name = kw.value.attr
                            elif isinstance(kw.value, ast.Name):
                                target_name = kw.value.id
                elif is_submit and node.args:
                    arg0 = node.args[0]
                    if isinstance(arg0, ast.Attribute):
                        target_name = arg0.attr
                    elif isinstance(arg0, ast.Name):
                        target_name = arg0.id

                target_bodies = func_nodes.get(target_name or "", [])
                has_freeze_in_target = any(
                    "freeze_flow_routing" in (ast.get_source_segment(src, fn) or "")
                    for fn in target_bodies
                )
                if not has_freeze_in_target:
                    violations.append(f"{rel}:{node.lineno} (target={target_name})")

        self.assertGreaterEqual(checked_spawns, 3, "Expected >=3 thread spawns in routed modules (gateway + optuna)")
        self.assertEqual(violations, [], f"Thread spawns missing routing context propagation/freeze: {violations}")

    def test_spec_concurrency_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        """SPEC concurrency rule #7: offline CI verifies every live-tested (d1_sql, pg_sql) SHA-256."""
        lock_path = CLOUDSQL_DIR / "p0_pilot_parity_sha_lock.json"
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def _assert_declared_write_lock_rule(
        self,
        rule: dict[str, object],
        tx_helper_src: str,
    ) -> None:
        lock_expr = str(rule.get("lock") or "").strip()
        rel_file = str(rule["file"])
        src = (REPO_ROOT / rel_file).read_text(encoding="utf-8-sig")
        lock_timeout = str(rule.get("lock_timeout") or "").strip()
        markers = list(rule.get("code_lock_markers") or [])
        self.assertTrue(markers, f"Non-single_row lock rule for {rel_file} must declare code_lock_markers")

        if "withDomainTransaction" in markers:
            # Card #1027 CR r3 #2: withDomainTransaction delegates the raw PG advisory lock SQL
            # and SET LOCAL lock_timeout to worker/src/lib/pgDomainTransaction.ts. Verify:
            #   1) declared lock key literal appears in the caller file
            #   2) caller file invokes advisoryLock(...)
            #   3) pgDomainTransaction.ts executes pg_advisory_xact_lock(hashtextextended($1::text, 0))
            #      and the declared 5s lock_timeout.
            m = re.search(r"hashtextextended\('([^']+)'", lock_expr)
            self.assertIsNotNone(
                m,
                f"withDomainTransaction lock rule for {rel_file} must specify hashtextextended('<key>', 0), got {lock_expr!r}",
            )
            lock_key = m.group(1)
            self.assertIn(
                lock_key,
                src,
                f"Declared lock key {lock_key!r} missing from production file {rel_file}!",
            )
            self.assertIn(
                "advisoryLock(",
                src,
                f"withDomainTransaction caller {rel_file} must acquire lock via advisoryLock(...)",
            )
            self.assertIn(
                "pg_advisory_xact_lock(hashtextextended($1::text, 0))",
                tx_helper_src,
                "worker/src/lib/pgDomainTransaction.ts missing pg_advisory_xact_lock(hashtextextended($1::text, 0))",
            )
            self.assertTrue(
                lock_timeout and lock_timeout in tx_helper_src,
                f"Declared lock_timeout {lock_timeout!r} missing from worker/src/lib/pgDomainTransaction.ts!",
            )
        else:
            self.assertIn(
                lock_expr,
                src,
                f"Declared lock {lock_expr!r} missing from production file {rel_file}!",
            )
            self.assertTrue(
                lock_timeout and lock_timeout in src,
                f"Declared lock_timeout {lock_timeout!r} missing from production file {rel_file}!",
            )

        for marker in markers:
            self.assertIn(
                str(marker),
                src,
                f"Lock execution marker {marker!r} missing from production file {rel_file}!",
            )

    def test_f6_declared_write_locks_exist_in_production_code(self) -> None:
        """CR r3 F6 offline guard: every non-single_row lock declared in sql_write_locks.json
        MUST actually appear and be executed in the target production file (never a JSON-only promise!).
        """
        import json

        locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        tx_helper_src = (REPO_ROOT / "worker/src/lib/pgDomainTransaction.ts").read_text(encoding="utf-8-sig")
        rules = locks_doc.get("rules") or []
        checked_non_single = 0
        sample_tx_rule: dict[str, object] | None = None
        for rule in rules:
            lock_expr = str(rule.get("lock") or "").strip()
            if not lock_expr or lock_expr == "single_row":
                continue
            checked_non_single += 1
            self._assert_declared_write_lock_rule(rule, tx_helper_src)
            if sample_tx_rule is None and "withDomainTransaction" in (rule.get("code_lock_markers") or []):
                sample_tx_rule = dict(rule)
        self.assertGreaterEqual(
            checked_non_single,
            1,
            "Expected at least 1 non-single_row PG lock rule verified in production code",
        )
        # Card #1027 CR r3 #2 mutation RED guard: mutating the lock key name in a
        # withDomainTransaction rule MUST fail verification.
        self.assertIsNotNone(sample_tx_rule, "Expected at least 1 withDomainTransaction lock rule")
        mutated_rule = dict(sample_tx_rule)
        mutated_rule["lock"] = "pg_advisory_xact_lock(hashtextextended('ops:mutated_wrong_lock_key', 0))"
        with self.assertRaises(AssertionError):
            self._assert_declared_write_lock_rule(mutated_rule, tx_helper_src)


if __name__ == "__main__":
    unittest.main()
