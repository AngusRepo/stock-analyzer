#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 4 — `956-b4`): Offline coverage, structural parity, duplicate JSON
parse guard, SHA-256 lockfile verification, and mutation proof suite (zero live PG required).

Catches offline:
  1. 100% of all 89 `all_sql_inventory.json` statement_keys across all 27 `identity=reuse`
     `956-b4` files are accounted for (expanded to 114 branch/arity/domain cases loaded
     directly from live production source and invoked in `test_p3_ops_b4_parity_live.py`).
  2. Strict additive-only guard: ZERO live `ops` PG routing wiring in any of the 27 files.
  3. SPEC concurrency rules #2–#5:
     - All 3 standalone advisory lock pairs (`SET LOCAL lock_timeout = '5s'` +
       `SELECT pg_advisory_xact_lock(hashtextextended(..., 0))`) and all 5 standalone
       `FOR SHARE`/`FOR UPDATE` guard/row-lock statements are standalone (never folded into
       INSERT/UPDATE).
     - `pipelineProgress.ts` shares the EXACT byte-for-byte lock expression
       `pg_advisory_xact_lock(hashtextextended('ops:pipeline_execution_stage:' || $1::text, 0))`
       with `956-b3` (`pipelineBatchProgress.ts`, `pipelineL3SealAcceptance.ts`).
     - `dataDomainCutoverCompletion.ts` shares the EXACT byte-for-byte lock expression
       `pg_advisory_xact_lock(hashtextextended('ops:data_domain_formal_cutover:' || $1::text, 0))`
       with `956-b2` (`dataDomainFormalCutover.ts`).
     - 0 `956-b4` writes in `all_sql_inventory.json` have `requires_lock=True` with blank `lock`.
  4. SPEC concurrency rule #7:
     - Live-verified `(d1_sql, pg_sql)` SHA-256 lockfile `p3_ops_b4_parity_sha_lock.json`
       MUST match 100% of all 114 cases + 6 lock SQL entries + 5 guard/row-lock entries
       (125 total) — mutating ANY PG SQL without re-running live PG16 IMMEDIATELY fails RED!
  5. Structural & semantic parity guards + mutation proofs on all 114 pairs (placeholders,
     schema qualification, zero `SELECT *`, `ON CONFLICT` column self-alignment, duplicate JSON
     parsing guard: no column cast to `::jsonb` >= 2 times in one query, `sv_compat.json_valid`
     CASE-WHEN guard, RFC 7396 `sv_compat.json_patch_jsonb` never shallow `||`, NULL-propagating
     `LEAST` guard on `started_at`, `sv_compat.sqlite_datetime` TW +8h guard).
"""
from __future__ import annotations

import json
import re
import sys
import unittest
from collections import Counter
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_b4_sql_catalog import (  # noqa: E402
    OPS_B4_EXCLUDED_NEW_GRANT_FILES,
    OPS_B4_FILES,
    P3_OPS_B4_SHA_LOCK_PATH,
    OpsB4DualSql,
    load_all_ops_b4_dual_sql,
    load_ops_b4_guard_lock_sql,
    load_ops_b4_lock_sql,
)
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p3_ops_b4_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SQLITE_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[A-Za-z_][A-Za-z0-9_]*\.)?\*", re.IGNORECASE)
_JSONB_CAST_COL_RE = re.compile(r"\b([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)::jsonb\b", re.IGNORECASE)
_UNGUARDED_JSON_VALID_AND_CAST_RE = re.compile(
    r"sv_compat\.json_valid\s*\(([^)]+)\)\s+AND\s+(?:sv_compat\.json_valid\s*\([^)]+\)\s+AND\s+)?(?:EXISTS\s*\([\s\S]{0,160}|\(\s*)?[A-Za-z_][A-Za-z0-9_.]*::jsonb\b",
    re.IGNORECASE,
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    s = _strip_single_quoted(d1_sql)
    numbered = [int(m.group(1)) for m in _SQLITE_NUM_PARAM_RE.finditer(s)]
    if numbered:
        return max(numbered)
    return s.count("?")


def audit_pair_structural_parity(spec: OpsB4DualSql) -> list[str]:
    """Offline structural & semantic parity checks for a single `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    pg_stripped = _strip_single_quoted(pg_sql)

    # 1. Placeholder count parity (contiguous $1..$N matching D1 ? count)
    d1_params = _count_d1_placeholders(d1_sql)
    pg_nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(pg_stripped)]
    pg_max = max(pg_nums) if pg_nums else 0
    if pg_nums:
        expected_set = set(range(1, pg_max + 1))
        if set(pg_nums) != expected_set:
            errors.append(f"non_contiguous_pg_placeholders: got={sorted(set(pg_nums))} expected={sorted(expected_set)}")
    if pg_max != d1_params:
        errors.append(f"placeholder_count_mismatch: d1={d1_params} pg_max={pg_max}")

    # 2. Zero SQLite `?` placeholders leaked into PG SQL
    if "?" in pg_stripped:
        errors.append("sqlite_question_mark_leaked_in_pg_sql")

    # 3. Zero `SELECT *` in PG SQL
    if _SELECT_STAR_RE.search(pg_stripped):
        errors.append("select_star_forbidden_in_pg_sql")

    # 4. Zero SQLite-only tokens in PG SQL
    if re.search(
        r"\bINDEXED\s+BY\b|\bCURRENT_TIMESTAMP\b|\bINSERT\s+OR\s+IGNORE\b|\bpragma_table_info\b|\bsqlite_master\b|\bjson_each\b|\bjson_set\b|\bjson_remove\b|\bjson_type\b|\bchanges\s*\(|\binstr\s*\(",
        pg_stripped,
        re.IGNORECASE,
    ):
        errors.append("sqlite_only_syntax_leaked_in_pg_sql")
    if re.search(r"(?<!legacy_)\browid\b", pg_stripped, re.IGNORECASE):
        errors.append("untranslated_rowid_leaked_in_pg_sql")

    # 5. Schema qualification in PG SQL (non-system_meta queries MUST reference schema.table)
    if spec.domain != "system_meta":
        if not re.search(r"\b(?:ops|learning|market|paper|core|execution|research)\.[a-z_][a-z0-9_]*\b", pg_stripped):
            errors.append("missing_schema_qualification_in_pg_sql")

    # 6. ON CONFLICT DO UPDATE SET col = EXCLUDED.col column self-alignment
    if re.search(r"\bON\s+CONFLICT\b[\s\S]*\bDO\s+UPDATE\b", pg_stripped, re.IGNORECASE):
        for lhs, rhs in _DO_UPDATE_ASSIGN_RE.findall(pg_stripped):
            if lhs.lower() != rhs.lower():
                errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 7. Duplicate JSON parsing check: no column cast to ::jsonb >= 2 times in one query
    col_casts = Counter(m.group(1).lower() for m in _JSONB_CAST_COL_RE.finditer(pg_stripped))
    for col, cnt in col_casts.items():
        if cnt >= 2:
            errors.append(f"duplicate_jsonb_parse: {col}::jsonb appears {cnt} times")

    # 8. Malformed JSON guard: `sv_compat.json_valid(x) AND x::jsonb` does NOT guarantee
    #    short-circuit evaluation in PG; MUST wrap in `CASE WHEN sv_compat.json_valid(x) THEN ...`.
    if _UNGUARDED_JSON_VALID_AND_CAST_RE.search(pg_stripped):
        errors.append("unguarded_json_valid_and_jsonb_cast_must_use_case_when")

    # 9. `json_patch` in D1 MUST use RFC 7396 `sv_compat.json_patch*` (never shallow `||`)
    if re.search(r"\bjson_patch\s*\(", d1_sql, re.IGNORECASE):
        if "sv_compat.json_patch" not in pg_sql:
            errors.append("json_patch_must_use_sv_compat_json_patch")

    # 10. SQLite 2-arg `min(a, b)` propagates NULL (unlike PG `LEAST`)
    if re.search(r"\bmin\s*\([^,)]+,[^)]+\)", d1_sql, re.IGNORECASE):
        if "LEAST(" in pg_stripped and "IS NULL" not in pg_stripped:
            errors.append("least_missing_null_propagation_guard")

    return errors


class TestP3OpsB4CoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ops_b4_dual_sql(REPO_ROOT)
        cls.locks = load_ops_b4_lock_sql(REPO_ROOT)
        cls.guards = load_ops_b4_guard_lock_sql(REPO_ROOT)
        cls.inventory = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))

    def test_01_100pct_inventory_statement_coverage(self) -> None:
        b4_file_set = set(OPS_B4_FILES)
        self.assertEqual(len(OPS_B4_FILES), 27)
        self.assertEqual(OPS_B4_EXCLUDED_NEW_GRANT_FILES, ())
        inv_keys = {
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in b4_file_set
        }
        cat_keys = {spec.statement_key for spec in self.catalog.values()}
        self.assertEqual(len(inv_keys), 89, f"Expected 89 inventory keys across 27 reuse files, got {len(inv_keys)}")
        self.assertEqual(cat_keys, inv_keys, f"Missing={inv_keys - cat_keys}, Extra={cat_keys - inv_keys}")
        self.assertEqual(
            live_mod.COVERED_CASE_KEYS,
            set(self.catalog.keys()),
            f"Live COVERED_CASE_KEYS drift: missing={set(self.catalog.keys()) - live_mod.COVERED_CASE_KEYS}, "
            f"extra={live_mod.COVERED_CASE_KEYS - set(self.catalog.keys())}",
        )

    def test_02_strict_additive_only_no_live_ops_routing(self) -> None:
        for rel in OPS_B4_FILES:
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn("routedExecute(", txt, f"Phase 1 must not wire live PG routing in {rel}")
            self.assertNotIn("routedLockedExecute(", txt, f"Phase 1 must not wire live PG routing in {rel}")

    def test_03_concurrency_locks_and_cross_batch_symmetry(self) -> None:
        self.assertEqual(
            set(self.locks.keys()),
            {"pipeline_progress", "data_domain_cutover_completion", "pit_residual_funnel_enrichment"},
        )
        for name, (_rel, to_sql, lk_sql) in self.locks.items():
            self.assertEqual(to_sql, "SET LOCAL lock_timeout = '5s'", f"Unexpected lock_timeout in {name}")
            self.assertTrue(
                lk_sql.startswith("SELECT pg_advisory_xact_lock(hashtextextended("),
                f"Advisory lock must be standalone SELECT pg_advisory_xact_lock(hashtextextended(...)): {lk_sql}",
            )
            self.assertNotIn("INSERT", lk_sql.upper())
            self.assertNotIn("UPDATE", lk_sql.upper())
            self.assertNotIn("DELETE", lk_sql.upper())

        # Exact cross-batch lock key alignment
        self.assertEqual(
            self.locks["pipeline_progress"][2],
            "SELECT pg_advisory_xact_lock(hashtextextended('ops:pipeline_execution_stage:' || $1::text, 0))",
        )
        self.assertEqual(
            self.locks["data_domain_cutover_completion"][2],
            "SELECT pg_advisory_xact_lock(hashtextextended('ops:data_domain_formal_cutover:' || $1::text, 0))",
        )
        self.assertEqual(
            self.locks["pit_residual_funnel_enrichment"][2],
            "SELECT pg_advisory_xact_lock(hashtextextended('ops:pit_residual_funnel_enrichment:' || $1::text, 0))",
        )

        # Standalone FOR SHARE / FOR UPDATE guard & row-lock SQL checks
        self.assertEqual(len(self.guards), 5)
        for g_name, (_rel, g_sql) in self.guards.items():
            self.assertTrue(g_sql.upper().startswith("SELECT "), f"Guard {g_name} must be standalone SELECT")
            self.assertTrue(
                "FOR SHARE" in g_sql.upper() or "FOR UPDATE" in g_sql.upper(),
                f"Guard {g_name} must declare FOR SHARE or FOR UPDATE",
            )

        # Zero missing locks for any 956-b4 write in all_sql_inventory.json
        b4_file_set = set(OPS_B4_FILES)
        missing = [
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in b4_file_set and s.get("requires_lock") and not str(s.get("lock") or "").strip()
        ]
        self.assertEqual(missing, [], f"956-b4 writes requiring lock with blank lock: {missing}")

    def test_04_all_114_cases_pass_structural_parity_audit(self) -> None:
        failures: dict[str, list[str]] = {}
        for case_key, spec in sorted(self.catalog.items()):
            errs = audit_pair_structural_parity(spec)
            if errs:
                failures[case_key] = errs
        self.assertEqual(failures, {}, f"Structural parity failures: {json.dumps(failures, indent=2)}")

    def test_05_offline_mutation_proofs_fail_red(self) -> None:
        # Mutation 1: duplicate ::jsonb parse on pipelineProgress
        pp = self.catalog["ops:write:b10f547a583c9248"]
        mut_dup = OpsB4DualSql(
            **{
                **pp.__dict__,
                "pg_sql": pp.pg_sql + "\n-- dup: ops.pipeline_stage_runs.cursor_key::jsonb",
            }
        )
        self.assertTrue(any("duplicate_jsonb_parse" in e for e in audit_pair_structural_parity(mut_dup)))

        # Mutation 2: shallow `||` replacing `sv_compat.json_patch_jsonb` on pipelineProgress
        mut_patch = OpsB4DualSql(
            **{
                **pp.__dict__,
                "pg_sql": pp.pg_sql.replace("sv_compat.json_patch_jsonb", "jsonb_concat"),
            }
        )
        self.assertTrue(any("json_patch_must_use_sv_compat_json_patch" in e for e in audit_pair_structural_parity(mut_patch)))

        # Mutation 3: wrong EXCLUDED column on ON CONFLICT DO UPDATE
        s12 = self.catalog["ops:write:af7c1e0807235721"]
        mut_excl = OpsB4DualSql(
            **{**s12.__dict__, "pg_sql": s12.pg_sql.replace("owner = EXCLUDED.owner", "owner = EXCLUDED.run_id")}
        )
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in audit_pair_structural_parity(mut_excl)))

        # Mutation 4: unguarded `sv_compat.json_valid(x) AND x::jsonb`
        sample = self.catalog["ops:read:0f9a054eec845a89"]
        mut_json_and = OpsB4DualSql(
            **{
                **sample.__dict__,
                "d1_sql": "SELECT 1 FROM screener_funnel_items WHERE id = ?",
                "pg_sql": "SELECT 1 FROM ops.screener_funnel_items WHERE id = $1 AND sv_compat.json_valid(evidence) AND (evidence::jsonb ->> 'artifact_id') IS NULL",
            }
        )
        self.assertTrue(
            any("unguarded_json_valid_and_jsonb_cast_must_use_case_when" in e for e in audit_pair_structural_parity(mut_json_and))
        )

        # Mutation 5: `SELECT *` leaked into PG SQL
        gw = self.catalog["ops:read:f3be41442e993582"]
        mut_star = OpsB4DualSql(
            **{**gw.__dict__, "pg_sql": "SELECT * FROM ops.scheduler_execution_tickets_v1 WHERE task = $1 AND business_date = $2 AND strpos(COALESCE(last_summary, ''), $3) > 0 LIMIT 2"}
        )
        self.assertTrue(any("select_star_forbidden_in_pg_sql" in e for e in audit_pair_structural_parity(mut_star)))

    def test_06_live_verified_sha_lockfile_matches_100pct(self) -> None:
        self.assertTrue(
            P3_OPS_B4_SHA_LOCK_PATH.is_file(),
            f"Missing live-verified SHA-256 lockfile: {P3_OPS_B4_SHA_LOCK_PATH}",
        )
        entries: dict[str, tuple[str, str]] = {k: (v.d1_sql, v.pg_sql) for k, v in self.catalog.items()}
        for lk_name, (_rel, to_sql, lk_sql) in self.locks.items():
            entries[f"lock:{lk_name}:timeout"] = ("", to_sql)
            entries[f"lock:{lk_name}:advisory"] = ("", lk_sql)
        for g_name, (_rel, g_sql) in self.guards.items():
            entries[f"guard:{g_name}"] = ("", g_sql)
        diffs = verify_parity_sha_lockfile(P3_OPS_B4_SHA_LOCK_PATH, entries)
        self.assertEqual(diffs, [], f"SHA-256 lockfile drift detected (re-run live PG16 parity!): {diffs}")


if __name__ == "__main__":
    unittest.main()
