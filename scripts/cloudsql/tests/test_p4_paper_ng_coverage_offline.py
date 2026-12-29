#!/usr/bin/env python3
"""Card #957 (P4 paper Phase 1 Batch 957-ng): Offline CI coverage, structural/semantic SQL parity,
SPEC #5 write-lock enforcement, local-SQLite exemption guard (SPEC Rule #3 / PG010),
deterministic tie-breaker & NULL-propagating scalar MAX checks, CamelCase alias checks,
zero-hardcoded-Mac-path check, pure-Python vs tsx cross-verification, live-verified SHA-256
lockfile check (SPEC #7), and real mutation proofs turning offline CI RED (runs WITHOUT PostgreSQL
and works BOTH WITH and WITHOUT `worker/node_modules`).
"""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys
import unittest
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p4_paper_ng_sql_catalog import (  # noqa: E402
    BATCH_NG_FILES,
    CORP_OPENING_EVENT_QUERY_KEY,
    LOCAL_SQLITE_EXEMPT_FILES,
    LOCAL_SQLITE_EXEMPT_KEYS,
    ORDER_INTENT_ACQUIRE_KEY,
    ORDER_INTENT_RECOVER_KEY,
    P0_ALREADY_MIGRATED_KEYS,
    P5_WINDOW_ROWS_KEY,
    PENDING_BUY_TOGGLE_KEYS,
    PaperNgDualSql,
    _find_tsx_bin,
    load_ng_dual_sql,
    load_ng_lock_statements,
)
from pg_mirror.translate import load_domain_schema  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p4_paper_ng_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_CAMEL_ALIAS_RE = re.compile(r"\bAS\s+([a-z][A-Za-z0-9]*[A-Z][A-Za-z0-9]*)\b")
_FORBIDDEN_PG_SQLITE_SYNTAX = (
    re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    re.compile(r"\bNOT\s+INDEXED\b", re.IGNORECASE),
    re.compile(r"\bjson_each\s*\(", re.IGNORECASE),
    re.compile(r"\bdatetime\s*\(\s*'now'", re.IGNORECASE),
    re.compile(r"\bsv_compat\.sqlite_datetime\s*\(\s*'now'", re.IGNORECASE),
    re.compile(r"\blast_insert_rowid\s*\(", re.IGNORECASE),
    re.compile(r"\bINSERT\s+OR\s+(?:IGNORE|REPLACE)\b", re.IGNORECASE),
    re.compile(r"(?<!legacy_)\browid\b", re.IGNORECASE),
    re.compile(r"\bGREATEST\s*\(", re.IGNORECASE),
)

TIEBREAKER_REQUIREMENTS: dict[str, tuple[str, ...]] = {
    "paper:read:07a5a32ea369a333": ("created_at DESC", "id ASC"),
    "paper:read:2fc2bdf5e4907bb7": ("created_at DESC", "id ASC"),
    "paper:read:96265562bd0eac86": ("created_at DESC", "id ASC"),
    "paper:read:13ff1c65b1bcb385": ("created_at DESC", "id ASC"),
    "paper:read:787c3aa07447ac33": ("legacy_rowid ASC", "plan_id ASC"),
    "paper:read:9c1614c91fba0290": ("legacy_rowid ASC", "plan_id ASC"),
    "paper:read:ddbf41ca2a185f4e": ("legacy_rowid ASC", "plan_id ASC"),
    "paper:read:7f13db3c3813e45a": ("id ASC",),
    "learning:read:019d7f6af1c443b8": ("generated_at DESC", "id DESC"),
    "core:read:68239d573a5178e8": ("p.confidence DESC NULLS LAST", "p.id ASC"),
    "core:read:1083a3bba4d074aa": ("p.symbol ASC", "p.id ASC"),
    "market:read:437f921d4a7aa302": ("t2.date DESC", "t2.id DESC"),
    "paper:read:d20ad4692b08d7df": ("stock_id ASC", "prediction_date ASC"),
}


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _pg_placeholder_numbers(pg_sql: str) -> list[int]:
    return [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]


def validate_ng_dual_sql_pair(spec: PaperNgDualSql, schemas: dict[str, Any]) -> list[str]:
    """Run offline structural & semantic parity checks on one `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    dom = spec.domain

    # 1. Placeholder count parity
    d1_n = _count_d1_placeholders(d1_sql)
    pg_nums = _pg_placeholder_numbers(pg_sql)
    pg_max = max(pg_nums) if pg_nums else 0
    if d1_n != pg_max:
        errors.append(f"placeholder_count_mismatch: d1={d1_n} vs pg_max=${pg_max}")
    if pg_nums and set(pg_nums) != set(range(1, pg_max + 1)):
        errors.append(f"placeholder_gap: used={sorted(set(pg_nums))} max=${pg_max}")

    # 2. Schema qualification in PG SQL (exempt system_meta information_schema query)
    if not spec.is_system_meta:
        if f"{dom}." not in pg_sql.lower():
            errors.append(f"missing_schema_qualification: expected '{dom}.' in pg_sql")

    # 3. Forbidden SQLite-only syntax & unary `+col=` in PG SQL
    stripped_pg = _strip_single_quoted(pg_sql)
    for pat in _FORBIDDEN_PG_SQLITE_SYNTAX:
        if pat.search(stripped_pg):
            errors.append(f"forbidden_sqlite_syntax_in_pg:{pat.pattern}")
    if re.search(r"(?:WHERE|AND)\s+\+[A-Za-z_][A-Za-z0-9_]*\s*=", stripped_pg, re.IGNORECASE):
        errors.append("forbidden_sqlite_unary_plus_in_pg")

    # 4. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_sql):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 5. Unquoted CamelCase alias check in PG SQL (PG folds unquoted aliases to lowercase!)
    for m in _CAMEL_ALIAS_RE.finditer(stripped_pg):
        errors.append(f"unquoted_camelcase_alias_in_pg:{m.group(1)}")

    # 6. Explicit SELECT * forbidden on tables with PG `legacy_rowid`
    if not spec.is_system_meta and re.search(r"\bSELECT\s+\*\s+FROM\b", stripped_pg, re.IGNORECASE):
        schema = schemas.get(dom)
        if schema is not None:
            for tname, t in schema.tables.items():
                if re.search(rf"\b{re.escape(dom)}\.{re.escape(tname)}\b", stripped_pg, re.IGNORECASE):
                    pks = [c.name for c in t.columns if c.pk_order > 0]
                    int_single_pk = len(pks) == 1 and any(
                        c.name == pks[0] and "INT" in c.decl_type.upper() for c in t.columns
                    )
                    if not int_single_pk:
                        errors.append(f"select_star_on_legacy_rowid_table:{dom}.{tname}")

    # 7. Deterministic tie-breaker requirements on ordered / LIMIT queries
    req_tbs = TIEBREAKER_REQUIREMENTS.get(spec.statement_key)
    if req_tbs:
        for req_frag in req_tbs:
            if req_frag not in pg_sql:
                errors.append(f"missing_tiebreaker:{req_frag}")

    return errors


class TestP4PaperNgCoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_ng_dual_sql(REPO_ROOT)
        cls.locks = load_ng_lock_statements(REPO_ROOT)
        cls.schemas = {
            dom: load_domain_schema(dom, REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql")
            for dom in ("paper", "core", "learning", "ops", "market", "execution")
        }

    def test_01_100_percent_inventory_and_live_coverage_accounting(self) -> None:
        self.assertEqual(len(BATCH_NG_FILES), 42)
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        ng_set = set(BATCH_NG_FILES)
        ng_inv = [s for s in inv_doc["statements"] if s["file"] in ng_set]
        self.assertEqual(len(ng_inv), 260)

        pending_keys = {s["statement_key"] for s in ng_inv if s["pg_native_status"] == "pending"}
        exempt_keys = {s["statement_key"] for s in ng_inv if s["pg_native_status"] == "local_sqlite_exempt"}
        p0_keys = {s["statement_key"] for s in ng_inv if s["pg_native_status"] == "migrated_verified"}
        self.assertEqual(len(pending_keys), 248)
        self.assertEqual(exempt_keys, LOCAL_SQLITE_EXEMPT_KEYS)
        self.assertEqual(p0_keys, P0_ALREADY_MIGRATED_KEYS)

        catalog_inv_keys = {s.inventory_key for s in self.catalog.values()}
        self.assertEqual(catalog_inv_keys, pending_keys)

        # 100% of 262 concrete catalog entries MUST be covered in live parity suite
        self.assertEqual(set(self.catalog.keys()), live_mod.COVERED_STATEMENT_KEYS)
        self.assertEqual(len(self.catalog), 262)

        live_src = (TESTS_DIR / "test_p4_paper_ng_parity_live.py").read_text(encoding="utf-8-sig")
        symbolic_families = {
            ORDER_INTENT_ACQUIRE_KEY: "ORDER_INTENT_ACQUIRE_KEY",
            ORDER_INTENT_RECOVER_KEY: "ORDER_INTENT_RECOVER_KEY",
            P5_WINDOW_ROWS_KEY: "P5_WINDOW_ROWS_KEY",
            CORP_OPENING_EVENT_QUERY_KEY: "CORP_OPENING_EVENT_QUERY_KEY",
            **{k: "PENDING_BUY_TOGGLE_KEYS" for k in PENDING_BUY_TOGGLE_KEYS},
        }
        for stmt_key in sorted(self.catalog.keys()):
            base_key = ":".join(stmt_key.split(":")[:3])
            sym_name = symbolic_families.get(base_key)
            self.assertTrue(
                f'"{stmt_key}"' in live_src
                or f'"{base_key}"' in live_src
                or (sym_name is not None and sym_name in live_src),
                f"Catalog statement {stmt_key} not referenced in live parity test!",
            )

    def test_02_local_sqlite_exempt_files_have_zero_pg_sql(self) -> None:
        """SPEC Rule #3 / PG010: Local-SQLite-only Python files MUST NOT contain PG SQL constants."""
        for rel in sorted(LOCAL_SQLITE_EXEMPT_FILES):
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertIsNone(
                re.search(r"^PG_[A-Z0-9_]+\s*=", src, re.MULTILINE),
                f"Local SQLite file {rel} must NOT define PG_* constants!",
            )
            self.assertNotIn("paper.", src)

        reg_src = (REPO_ROOT / "ml-controller/services/paired_native_registration.py").read_text(encoding="utf-8-sig")
        py_pg_syms = re.findall(r"^(PG_[A-Z0-9_]+)\s*=", reg_src, re.MULTILINE)
        self.assertEqual(
            sorted(py_pg_syms),
            ["PG_PAIRED_NATIVE_INITIAL_MARK_SQL", "PG_PAIRED_NATIVE_REGISTRATION_EXISTS_SQL"],
        )

    def test_03_all_262_pairs_pass_offline_structural_and_semantic_guards(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for sid, spec in sorted(self.catalog.items()):
            errs = validate_ng_dual_sql_pair(spec, self.schemas)
            if errs:
                all_errors[sid] = errs
        self.assertEqual(all_errors, {}, f"Offline SQL parity violations: {all_errors}")

    def test_04_write_locks_complete_and_verified_in_production_code(self) -> None:
        """SPEC #5: Every requires_lock write in 957-ng has a registered lock; every non-single_row
        lock & lock_timeout & marker exists verbatim in its target production file.
        """
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        ng_set = set(BATCH_NG_FILES)
        missing_locks = [
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in ng_set and s["requires_lock"] and not s.get("lock")
        ]
        self.assertEqual(missing_locks, [], f"957-ng writes missing lock registration: {missing_locks}")

        # Verify shared Paper head FOR UPDATE lock matches batch1/b2 byte-for-byte
        canonical_head_lock = "SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE"
        for k, sql in self.locks.items():
            if k.endswith("_head_for_update"):
                self.assertEqual(sql, canonical_head_lock, f"Lock drift in {k}: {sql}")
            elif k.endswith("_lock_timeout"):
                self.assertEqual(sql, "SET LOCAL lock_timeout = '5s'", f"Timeout drift in {k}: {sql}")

    def test_05_real_mutations_turn_offline_guards_red(self) -> None:
        """Mutation RED suite proving offline structural guards catch real regressions."""
        # Mutation 1: unquoting CamelCase alias `AS "obvTemperature60"` -> `AS obvTemperature60`
        s1 = self.catalog["market:read:437f921d4a7aa302"]
        m1 = PaperNgDualSql(**{**s1.__dict__, "pg_sql": s1.pg_sql.replace('"obvTemperature60"', "obvTemperature60")})
        e1 = validate_ng_dual_sql_pair(m1, self.schemas)
        self.assertTrue(any("unquoted_camelcase_alias_in_pg" in e for e in e1), e1)

        # Mutation 2: flipping tie-breaker `id ASC` -> `id DESC` on l4RotationGate
        s2 = self.catalog["paper:read:07a5a32ea369a333"]
        m2 = PaperNgDualSql(**{**s2.__dict__, "pg_sql": s2.pg_sql.replace("id ASC", "id DESC")})
        e2 = validate_ng_dual_sql_pair(m2, self.schemas)
        self.assertTrue(any("missing_tiebreaker:id ASC" in e for e in e2), e2)

        # Mutation 3: using `GREATEST(...)` on scalar MAX in intradayPortfolioRisk
        s3 = self.catalog["paper:write:de4a89c9a15f6085"]
        m3 = PaperNgDualSql(**{**s3.__dict__, "pg_sql": s3.pg_sql.replace("CASE", "GREATEST(1, 2) -- CASE", 1)})
        e3 = validate_ng_dual_sql_pair(m3, self.schemas)
        self.assertTrue(any("GREATEST" in e for e in e3), e3)

        # Mutation 4: reintroducing `SELECT *` on legacy_rowid table `paper_corporate_entitlements_v1`
        s4 = self.catalog["paper:read:4764d76ef695f8b7"]
        m4 = PaperNgDualSql(
            **{
                **s4.__dict__,
                "pg_sql": "SELECT * FROM paper.paper_corporate_entitlements_v1 WHERE account_id = $1",
            }
        )
        e4 = validate_ng_dual_sql_pair(m4, self.schemas)
        self.assertTrue(any("select_star_on_legacy_rowid_table" in e for e in e4), e4)

        # Mutation 5: leaking SQLite `INDEXED BY` into PG SQL
        s5 = self.catalog["paper:read:42be761f3f718b98"]
        m5 = PaperNgDualSql(
            **{
                **s5.__dict__,
                "pg_sql": s5.pg_sql.replace(
                    "paper.paper_execution_events",
                    "paper.paper_execution_events INDEXED BY idx_paper_execution_events_date",
                ),
            }
        )
        e5 = validate_ng_dual_sql_pair(m5, self.schemas)
        self.assertTrue(any("INDEXED" in e for e in e5), e5)

        # Mutation 6: dropping NULLS LAST on postExit nullable confidence DESC
        s6 = self.catalog["core:read:68239d573a5178e8"]
        m6 = PaperNgDualSql(**{**s6.__dict__, "pg_sql": s6.pg_sql.replace("p.confidence DESC NULLS LAST", "p.confidence DESC")})
        e6 = validate_ng_dual_sql_pair(m6, self.schemas)
        self.assertTrue(any("missing_tiebreaker:p.confidence DESC NULLS LAST" in e for e in e6), e6)

    def test_06_pure_python_and_tsx_extractors_match_byte_for_byte(self) -> None:
        """Pure-Python live-TS extraction always works without `worker/node_modules`; when `tsx`
        is present, both paths MUST produce 100% byte-for-byte identical SQL.
        """
        cat_py = load_ng_dual_sql(REPO_ROOT, force_pure_python=True)
        self.assertEqual(len(cat_py), 262)
        if _find_tsx_bin(REPO_ROOT) is not None:
            cat_tsx = load_ng_dual_sql(REPO_ROOT, force_pure_python=False)
            self.assertEqual(cat_py, cat_tsx)
            self.assertEqual(
                load_ng_lock_statements(REPO_ROOT, force_pure_python=True),
                load_ng_lock_statements(REPO_ROOT, force_pure_python=False),
            )

    def test_07_zero_hardcoded_machine_paths(self) -> None:
        """SPEC Rule #6: zero hardcoded workstation paths in new 957-ng tools/tests."""
        checked = (
            CLOUDSQL_DIR / "extract_p4_ng_ts_runtime.ts",
            CLOUDSQL_DIR / "p4_paper_ng_sql_catalog.py",
            TESTS_DIR / "test_p4_paper_ng_parity_live.py",
            TESTS_DIR / "test_p4_paper_ng_coverage_offline.py",
        )
        forbidden = (
            "/" + "Volumes/FireCuda/",
            "/" + "Users/",
            "C:\\" + "Users\\",
        )
        for p in checked:
            txt = p.read_text(encoding="utf-8-sig")
            for bad in forbidden:
                self.assertNotIn(bad, txt, f"Hardcoded machine path {bad!r} found in {p.name}!")

    def test_08_spec_rule_7_sha_lockfile_matches_live_verified_catalog(self) -> None:
        lock_path = CLOUDSQL_DIR / "p4_paper_ng_parity_sha_lock.json"
        self.assertTrue(lock_path.is_file(), f"Missing live-verified SHA lockfile: {lock_path}")
        pairs = {sid: (spec.d1_sql, spec.pg_sql) for sid, spec in self.catalog.items()}
        errs = verify_parity_sha_lockfile(lock_path, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
