#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 3 — `956-b3`): Offline coverage, structural parity, duplicate JSON
parse guard, SHA-256 lockfile verification, and mutation proof suite (zero live PG required).

Catches offline:
  1. 100% of all 96 `all_sql_inventory.json` statement_keys across all 26 `identity=reuse`
     `956-b3` files are accounted for (expanded to 122 branch/arity/fragment cases loaded
     directly from live production source and invoked in `test_p3_ops_b3_parity_live.py`).
  2. `worker/src/node-runner/screenerJobMain.ts` (deferred to `956-ng` for `identity=reuse`)
     carries only the PG constant that `956-ng` registers.
  3. Strict additive-only guard: ZERO live `ops` PG routing wiring in any of the 26 files.
  4. SPEC concurrency rules #2–#5:
     - All 6 standalone advisory lock pairs (`SET LOCAL lock_timeout = '5s'` +
       `SELECT pg_advisory_xact_lock(hashtextextended(..., 0))`) and all 7 standalone
       `FOR SHARE`/`FOR UPDATE` guard/row-lock statements are standalone (never folded into
       INSERT/UPDATE).
     - `retentionColdRestamp.ts` uses the EXACT byte-for-byte lock expression
       `pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))`
       from PR #930 (`954-b2`, `worker/src/lib/strategyLearning.ts`).
     - 0 `956-b3` writes in `all_sql_inventory.json` have `requires_lock=True` with blank `lock`.
  5. SPEC concurrency rule #7:
     - Live-verified `(d1_sql, pg_sql)` SHA-256 lockfile `p3_ops_b3_parity_sha_lock.json`
       MUST match 100% of all 122 cases + 12 lock SQL entries + 7 guard/row-lock entries
       (141 total) — mutating ANY PG SQL without re-running live PG16 IMMEDIATELY fails RED!
  6. Structural & semantic parity guards + mutation proofs on all 122 pairs (placeholders,
     schema qualification, zero `SELECT *`, `ON CONFLICT` column self-alignment, `ORDER BY` +
     `NULLS LAST/FIRST`, `WHERE` literal predicates, duplicate JSON parsing guard: no column
     cast to `::jsonb` >= 2 times in one query).
"""
from __future__ import annotations

import json
import re
import sqlite3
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

from p3_ops_b3_sql_catalog import (  # noqa: E402
    OPS_B3_EXCLUDED_NEW_GRANT_FILES,
    OPS_B3_FILES,
    P3_OPS_B3_SHA_LOCK_PATH,
    OpsB3DualSql,
    load_all_ops_b3_dual_sql,
    load_ops_b3_guard_lock_sql,
    load_ops_b3_lock_sql,
    load_ops_b3_non_pg_sql,
    load_ops_b3_restore_schema_map,
)
from p3_ops_ng_sql_catalog import load_all_ops_ng_dual_sql  # noqa: E402
from p4_paper_b2_sql_catalog import PENDING_BUY_ITEMS_FRAGMENT_KEY  # noqa: E402
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p3_ops_b3_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SQLITE_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[A-Za-z_][A-Za-z0-9_]*\.)?\*", re.IGNORECASE)
_JSONB_CAST_COL_RE = re.compile(r"\b([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)::jsonb\b", re.IGNORECASE)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    s = _strip_single_quoted(d1_sql)
    numbered = [int(m.group(1)) for m in _SQLITE_NUM_PARAM_RE.finditer(s)]
    if numbered:
        return max(numbered)
    return s.count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


# System-meta queries where PG requires explicit `(table_schema, table_name)` ($1, $2) instead of
# SQLite's single-argument `(table_name)` (?).
_SYSTEM_META_SCHEMA_PARAM_KEYS: frozenset[str] = frozenset(
    {
        "system_meta:read:706685f2288ccb2e",
    }
)
_UNGUARDED_JSON_VALID_AND_CAST_RE = re.compile(
    r"sv_compat\.json_valid\s*\(([^)]+)\)\s+AND\s+(?:sv_compat\.json_valid\s*\([^)]+\)\s+AND\s+)?(?:EXISTS\s*\([\s\S]{0,160})?[A-Za-z_][A-Za-z0-9_.]*::jsonb\b",
    re.IGNORECASE,
)


def audit_pair_structural_parity(spec: OpsB3DualSql) -> list[str]:
    """Offline structural & semantic parity checks for a single `(d1_sql, pg_sql)` pair."""
    errors: list[str] = []
    d1_sql = spec.d1_sql
    pg_sql = spec.pg_sql
    pg_stripped = _strip_single_quoted(pg_sql)

    # 1. Placeholder count parity (contiguous $1..$N matching D1 ? count, except 2-arg schema+table meta)
    d1_params = _count_d1_placeholders(d1_sql)
    pg_nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(pg_stripped)]
    pg_max = max(pg_nums) if pg_nums else 0
    if pg_nums:
        expected_set = set(range(1, pg_max + 1))
        if set(pg_nums) != expected_set:
            errors.append(f"non_contiguous_pg_placeholders: got={sorted(set(pg_nums))} expected={sorted(expected_set)}")
    expected_pg_params = d1_params + 1 if spec.statement_key in _SYSTEM_META_SCHEMA_PARAM_KEYS else d1_params
    if pg_max != expected_pg_params:
        errors.append(f"placeholder_count_mismatch: d1={d1_params} pg_max={pg_max} expected={expected_pg_params}")

    # 2. Zero SQLite `?` placeholders leaked into PG SQL
    if "?" in pg_stripped:
        errors.append("sqlite_question_mark_leaked_in_pg_sql")

    # 3. Zero `SELECT *` in PG SQL (explicit column lists prevent legacy_rowid/schema-drift leaks)
    if _SELECT_STAR_RE.search(pg_stripped):
        errors.append("select_star_forbidden_in_pg_sql")

    # 4. Zero SQLite-only tokens in PG SQL
    if re.search(r"\bINDEXED\s+BY\b|\bCURRENT_TIMESTAMP\b|\bINSERT\s+OR\s+IGNORE\b|\bpragma_table_info\b|\bsqlite_master\b|\bjson_each\b|\bjson_set\b|\bjson_remove\b|\bjson_type\b|\bchanges\s*\(", pg_stripped, re.IGNORECASE):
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

    # 7. Duplicate JSON parsing check (Rule #8): no column cast to ::jsonb >= 2 times in one query
    col_casts = Counter(m.group(1).lower() for m in _JSONB_CAST_COL_RE.finditer(pg_stripped))
    for col, cnt in col_casts.items():
        if cnt >= 2:
            errors.append(f"duplicate_jsonb_parse: {col}::jsonb appears {cnt} times")

    # 8. Never use bare `LEAST($1, ...)` for market archiveScan dateBound without NULL propagation
    if "_archive_bound" in pg_stripped and "IS NULL THEN NULL" not in pg_stripped:
        errors.append("missing_null_propagating_min_guard_for_archive_bound")

    # 9. Malformed JSON guard (CR r1 Merge-Prep #2): `sv_compat.json_valid(x) AND x::jsonb` does NOT
    #    guarantee short-circuit evaluation in PG; MUST wrap in `CASE WHEN sv_compat.json_valid(x) THEN ...`.
    if _UNGUARDED_JSON_VALID_AND_CAST_RE.search(pg_stripped):
        errors.append("unguarded_json_valid_and_jsonb_cast_must_use_case_when")

    return errors


class TestP3OpsB3CoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ops_b3_dual_sql(REPO_ROOT)
        cls.non_pg = load_ops_b3_non_pg_sql(REPO_ROOT)
        cls.restore_schemas = load_ops_b3_restore_schema_map(REPO_ROOT)
        cls.locks = load_ops_b3_lock_sql(REPO_ROOT)
        cls.guards = load_ops_b3_guard_lock_sql(REPO_ROOT)
        cls.inventory = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))

    def test_01_100pct_inventory_statement_coverage(self) -> None:
        b3_file_set = set(OPS_B3_FILES)
        inv_keys = {
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in b3_file_set
        }
        # retentionSourceAtCutoff's pending_buy_items fragment belongs to 957-b2.
        p4_b2_lock = json.loads((CLOUDSQL_DIR / "p4_paper_b2_parity_sha_lock.json").read_text(encoding="utf-8"))
        self.assertIn(PENDING_BUY_ITEMS_FRAGMENT_KEY, json.dumps(p4_b2_lock))
        self.assertIn(PENDING_BUY_ITEMS_FRAGMENT_KEY, inv_keys)
        inv_keys.remove(PENDING_BUY_ITEMS_FRAGMENT_KEY)
        cat_keys = {spec.statement_key for spec in self.catalog.values()}
        non_pg_keys = set(self.non_pg.keys())
        self.assertEqual(cat_keys & non_pg_keys, set(), f"Overlap between PG and non-PG keys: {cat_keys & non_pg_keys}")
        self.assertEqual(len(inv_keys), 102, f"Expected 102 inventory keys across 26 reuse files, got {len(inv_keys)}")
        self.assertEqual(len(cat_keys), 99, f"Expected 99 PG-translated inventory keys, got {len(cat_keys)}")
        self.assertEqual(
            {k: v.status for k, v in self.non_pg.items()},
            {
                "system_meta:read:ea8df28197d9b3b4": "design_change_required",
                "system_meta:read:56376e883ee0a16e": "legacy_d1_only_exempt",
                "system_meta:read:08ec8984e7e5f0b3": "legacy_d1_only_exempt",
            },
        )
        self.assertEqual(cat_keys | non_pg_keys, inv_keys, f"Missing={inv_keys - (cat_keys | non_pg_keys)}, Extra={(cat_keys | non_pg_keys) - inv_keys}")
        self.assertEqual(
            live_mod.COVERED_CASE_KEYS,
            set(self.catalog.keys()),
            f"Live COVERED_CASE_KEYS drift: missing={set(self.catalog.keys()) - live_mod.COVERED_CASE_KEYS}, "
            f"extra={live_mod.COVERED_CASE_KEYS - set(self.catalog.keys())}",
        )

    def test_02_new_grant_excluded_file_belongs_to_956_ng(self) -> None:
        """956-b3 owns no SQL here; the only PG constant is the one 956-ng registers."""
        ng = load_all_ops_ng_dual_sql(REPO_ROOT)
        for rel in OPS_B3_EXCLUDED_NEW_GRANT_FILES:
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertEqual([s for s in self.catalog.values() if s.file == rel], [])
            self.assertEqual(re.findall(r"\b\w+_PG_SQL\b", txt), ["SCREENER_JOB_MAIN_PG_SQL"])
            self.assertEqual(
                set(re.findall(r"statementKey: '([^']+)'", txt)),
                {s.statement_key for s in ng.values() if s.file == rel},
            )

    def test_03_additive_only_zero_ops_live_pg_routing_wiring(self) -> None:
        forbidden = ("routedOpsQuery", "routedOpsExecute", "pgOpsPool", "CLOUD_SQL_OPS_PG_URL")
        for rel in OPS_B3_FILES:
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            for tok in forbidden:
                self.assertNotIn(tok, txt, f"Forbidden live routing token {tok!r} found in {rel}")

    def test_04_write_locks_standalone_and_cross_batch_aligned(self) -> None:
        b3_file_set = set(OPS_B3_FILES)
        missing = [
            (s["file"], s["statement_key"])
            for s in self.inventory["statements"]
            if s["file"] in b3_file_set and s.get("requires_lock") and not s.get("lock")
        ]
        self.assertEqual(missing, [], f"Writes requiring lock with blank lock: {missing}")

        # All 6 lock pairs are standalone SET LOCAL lock_timeout + SELECT pg_advisory_xact_lock
        self.assertEqual(len(self.locks), 6)
        for name, (rel, to_sql, lk_sql) in self.locks.items():
            self.assertEqual(to_sql, "SET LOCAL lock_timeout = '5s'", f"{name} in {rel}")
            self.assertTrue(lk_sql.startswith("SELECT pg_advisory_xact_lock(hashtextextended("), f"{name}: {lk_sql}")
            self.assertNotIn("INSERT ", lk_sql.upper())
            self.assertNotIn("UPDATE ", lk_sql.upper())
            self.assertNotIn("DELETE ", lk_sql.upper())

        # CRITICAL cross-batch alignment with PR #930 (954-b2 strategyLearning.ts)
        _rel, _to, restamp_lk = self.locks["retention_cold_restamp_learning"]
        self.assertEqual(
            restamp_lk,
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))",
        )

        # Shared lock symmetry: pipelineBatchProgress & pipelineL3SealAcceptance share identical lock key
        self.assertEqual(self.locks["pipeline_batch_progress"][2], self.locks["pipeline_l3_seal"][2])

        # All 7 guard/row-lock SQLs are standalone SELECT ... FOR SHARE / FOR UPDATE
        self.assertEqual(len(self.guards), 7)
        for name, (_rel, g_sql) in self.guards.items():
            self.assertTrue(g_sql.lstrip().upper().startswith("SELECT "), f"{name}: must start with SELECT")
            self.assertRegex(g_sql, r"\bFOR\s+(?:SHARE|UPDATE)\b", f"{name}: missing FOR SHARE/FOR UPDATE")

    def test_05_all_122_pairs_pass_structural_and_duplicate_json_audit(self) -> None:
        all_errors: dict[str, list[str]] = {}
        for case_key, spec in sorted(self.catalog.items()):
            errs = audit_pair_structural_parity(spec)
            if errs:
                all_errors[case_key] = errs
        self.assertEqual(all_errors, {}, f"Structural parity failures: {json.dumps(all_errors, indent=2)}")

    def test_06_offline_mutation_proofs_turn_red(self) -> None:
        sample = next(iter(self.catalog.values()))
        # Mutation 1: SELECT * leaked into PG SQL
        mut_star = OpsB3DualSql(**{**sample.__dict__, "pg_sql": "SELECT * FROM ops.pipeline_stage_runs WHERE stage = $1"})
        self.assertTrue(any("select_star_forbidden_in_pg_sql" in e for e in audit_pair_structural_parity(mut_star)))

        # Mutation 2: duplicate ::jsonb parse of same column
        mut_json = OpsB3DualSql(
            **{
                **sample.__dict__,
                "d1_sql": "SELECT 1 FROM pipeline_stage_runs WHERE stage = ?",
                "pg_sql": "SELECT 1 FROM ops.pipeline_stage_runs WHERE stage = $1 AND (cursor_key::jsonb ->> 'a') = '1' AND (cursor_key::jsonb ->> 'b') = '2'",
            }
        )
        self.assertTrue(any("duplicate_jsonb_parse" in e for e in audit_pair_structural_parity(mut_json)))

        # Mutation 3: wrong EXCLUDED column on ON CONFLICT DO UPDATE
        fence_spec = self.catalog["ops:write:e6cf4dcc7529a02a"]
        mut_excl = OpsB3DualSql(
            **{**fence_spec.__dict__, "pg_sql": fence_spec.pg_sql.replace("owner = EXCLUDED.owner", "owner = EXCLUDED.run_id")}
        )
        self.assertTrue(any("on_conflict_excluded_column_mismatch" in e for e in audit_pair_structural_parity(mut_excl)))

        # Mutation 4: dropping NULL-propagating min guard on market archiveScan
        mkt_spec = self.catalog["multi_domain:read:e963dd1121f4c000::stock_prices_no_cursor_k2"]
        mut_least = OpsB3DualSql(
            **{
                **mkt_spec.__dict__,
                "pg_sql": mkt_spec.pg_sql.replace(
                    "CASE WHEN $1::text IS NULL OR (SELECT bound FROM _archive_bound) IS NULL THEN NULL ELSE LEAST($1::text, (SELECT bound FROM _archive_bound)) END",
                    "LEAST($1::text, (SELECT bound FROM _archive_bound))",
                ),
            }
        )
        self.assertTrue(
            any("missing_null_propagating_min_guard_for_archive_bound" in e for e in audit_pair_structural_parity(mut_least))
        )

        # Mutation 5: unguarded `sv_compat.json_valid(x) AND x::jsonb` (CR r1 Merge-Prep #2)
        mut_json_and = OpsB3DualSql(
            **{
                **sample.__dict__,
                "d1_sql": "SELECT 1 FROM run_artifacts WHERE artifact_id = ?",
                "pg_sql": "SELECT 1 FROM ops.run_artifacts WHERE artifact_id = $1 AND sv_compat.json_valid(metadata_json) AND metadata_json::jsonb @> '{}'::jsonb",
            }
        )
        self.assertTrue(
            any("unguarded_json_valid_and_jsonb_cast_must_use_case_when" in e for e in audit_pair_structural_parity(mut_json_and))
        )

    def test_07_live_verified_sha_lockfile_matches_100pct(self) -> None:
        self.assertTrue(
            P3_OPS_B3_SHA_LOCK_PATH.is_file(),
            f"Missing live-verified SHA-256 lockfile: {P3_OPS_B3_SHA_LOCK_PATH}",
        )
        entries: dict[str, tuple[str, str]] = {k: (v.d1_sql, v.pg_sql) for k, v in self.catalog.items()}
        for lk_name, (_rel, to_sql, lk_sql) in self.locks.items():
            entries[f"lock:{lk_name}:timeout"] = ("", to_sql)
            entries[f"lock:{lk_name}:advisory"] = ("", lk_sql)
        for g_name, (_rel, g_sql) in self.guards.items():
            entries[f"guard:{g_name}"] = ("", g_sql)
        diffs = verify_parity_sha_lockfile(P3_OPS_B3_SHA_LOCK_PATH, entries)
        self.assertEqual(diffs, [], f"SHA-256 lockfile drift detected (re-run live PG16 parity!): {diffs}")

    def test_08_f1_restore_schema_map_matches_domain_schemas_and_p1_join_rewrite(self) -> None:
        # F1: Every entry in PG_RETENTION_RESTORE_SCHEMA_SQL_BY_TABLE matches exact SQLite replay
        # of worker/domain-schemas/<domain>.sql (unqualified CREATE TABLE, PRIMARY KEY & NOT NULL intact).
        self.assertEqual(len(self.restore_schemas), 47, f"Expected all 47 archive tables, got {len(self.restore_schemas)}")
        scons: dict[str, sqlite3.Connection] = {}
        try:
            for key, ddl in sorted(self.restore_schemas.items()):
                dom, tbl = key.split(".", 1)
                if dom not in scons:
                    c = sqlite3.connect(":memory:")
                    c.executescript((REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
                    scons[dom] = c
                row = scons[dom].execute(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (tbl,)
                ).fetchone()
                self.assertIsNotNone(row, f"Table {key} missing from worker/domain-schemas/{dom}.sql")
                self.assertEqual(ddl, row[0], f"Restore schema DDL drift for {key} vs worker/domain-schemas/{dom}.sql")
                self.assertRegex(
                    ddl,
                    rf"^CREATE\s+TABLE\s+{re.escape(tbl)}\s*\(",
                    f"Restore schema DDL for {key} must use unqualified table name",
                )
        finally:
            for c in scons.values():
                c.close()

        # P1: Fundamental anchor scan uses set-based `legacy_rowid IN (WITH RECURSIVE ... JOIN)` (Fix A),
        # never correlated `available_date < (SELECT oldest_protected_date FROM fundamental_anchors ...)`.
        fund_pg = self.catalog["multi_domain:read:e963dd1121f4c000::canonical_fundamental_features"].pg_sql
        self.assertIn("canonical_fundamental_features.legacy_rowid IN (", fund_pg)
        self.assertIn("JOIN market.canonical_fundamental_features AS c", fund_pg)
        self.assertNotIn("SELECT oldest_protected_date FROM fundamental_anchors", fund_pg)


if __name__ == "__main__":
    unittest.main()
