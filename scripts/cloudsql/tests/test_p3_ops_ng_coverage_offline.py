#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 `new-grant` Batch — `956-ng`): Offline coverage, structural parity,
cross-batch lock alignment, exempt local SQLite proof, SHA-256 lockfile verification, and
mutation proof suite (zero live PG required; works WITH or WITHOUT `worker/node_modules`).

Catches offline:
  1. 100% of all 77 `all_sql_inventory.json` statement_keys across ALL 12 `956-ng` files
     (11 manifest files + deferred `worker/src/node-runner/screenerJobMain.ts`) are accounted for:
       - 76 translated statement_keys -> 86 concrete dual-SQL parity cases loaded directly from
         live production source and invoked in `test_p3_ops_ng_parity_live.py`.
       - 1 exempt non-D1 local SQLite statement (`system_meta:read:9fa8effba80c46bf` in
         `ml-controller/services/native_paper_sandbox.py`: `PRAGMA foreign_keys=ON` on local
         `:memory:` SQLite) -> tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS`, ZERO `_PG_SQL`
         symbols added.
  2. Strict additive-only guard: ZERO live `ops` PG routing wiring in any of the 12 files.
  3. SPEC concurrency rules #2–#5 & PR #928 S2 cross-batch lock contract:
     - `artifactLifecycle.ts` (`ARTIFACT_HARD_REF_LOCK_PG_SQL`) and `artifactExpiry.ts`
       (`ARTIFACT_EXPIRY_LOCK_PG_SQL`) share the EXACT byte-for-byte lock expression
       `SELECT pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))`
       and `SET LOCAL lock_timeout = '5s'` with `PR #928` (`956-b2`,
       `worker/src/lib/allocatorEvFeatureArchive.ts`).
     - All 3 standalone advisory lock pairs and all 5 standalone `FOR UPDATE`/`FOR SHARE`
       guard/row-lock statements are standalone (never folded into INSERT/UPDATE).
     - 0 `956-ng` writes in `all_sql_inventory.json` have `requires_lock=True` with blank `lock`.
  4. SPEC concurrency rule #7:
     - Live-verified `(d1_sql, pg_sql)` SHA-256 lockfile `p3_ops_ng_parity_sha_lock.json`
       MUST match 100% of all 86 cases + 6 advisory lock SQL entries + 5 guard/row-lock entries
       (97 total) — mutating ANY PG SQL without re-running live PG16 IMMEDIATELY fails RED!
  5. Structural & semantic parity guards + mutation proofs on all 86 pairs (placeholders,
     schema qualification, zero `SELECT *`, `ON CONFLICT` column self-alignment, zero
     `sv_compat.sqlite_datetime('now', ...)`, `NOT ILIKE`/`ILIKE` parity for `NOT LIKE`/`LIKE`,
     `tgenabled` + `tgqual` + `tgattr` trigger verifier contract, zero hardcoded local paths).
"""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[3]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p3_ops_ng_sql_catalog import (  # noqa: E402
    EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS,
    OPS_NG_FILES,
    P3_OPS_NG_SHA_LOCK_PATH,
    OpsNgDualSql,
    build_lockfile_pairs,
    load_all_ops_ng_dual_sql,
    load_ops_ng_guard_lock_sql,
    load_ops_ng_lock_sql,
)
from pg_native_parity import verify_parity_sha_lockfile  # noqa: E402
import test_p3_ops_ng_parity_live as live_mod  # noqa: E402

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SQLITE_NUM_PARAM_RE = re.compile(r"\?(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_DO_UPDATE_ASSIGN_RE = re.compile(r"\b([a-z_][a-z0-9_]*)\s*=\s*EXCLUDED\.([a-z_][a-z0-9_]*)", re.IGNORECASE)
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[A-Za-z_][A-Za-z0-9_]*\.)?\*", re.IGNORECASE)
_BAD_SQLITE_DATETIME_NOW_RE = re.compile(r"sv_compat\.sqlite_datetime\s*\(\s*'now'", re.IGNORECASE)
_CASE_SENSITIVE_LIKE_RE = re.compile(r"\b(?:NOT\s+)?LIKE\b", re.IGNORECASE)

EXPECTED_SHARED_ARTIFACT_HARD_REF_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"
EXPECTED_SHARED_ARTIFACT_HARD_REF_LOCK_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"
)

# System-meta queries where PG scopes by schema/table parameter `$1` while D1 embeds table or runs on per-domain DB.
_SYSTEM_META_EXTRA_PG_PARAM_KEYS: frozenset[str] = frozenset(
    {
        "system_meta:read:414ca9f0db21e58d",  # D1 per-domain sqlite_schema (0 ?) -> PG n.nspname = $1 (1 $)
        "system_meta:read:cdbaa894759588e6",  # D1 PRAGMA table_info({table}) (0 ?) -> PG c.relname = $1 (1 $)
    }
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    s = _strip_single_quoted(d1_sql)
    numbered = [int(m.group(1)) for m in _SQLITE_NUM_PARAM_RE.finditer(s)]
    if numbered:
        return max(numbered)
    return s.count("?")


def audit_pair_structural_parity(spec: OpsNgDualSql) -> list[str]:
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
            errors.append(
                f"non_contiguous_pg_placeholders: got={sorted(set(pg_nums))} expected={sorted(expected_set)}"
            )
    expected_pg_max = 1 if spec.statement_key in _SYSTEM_META_EXTRA_PG_PARAM_KEYS else d1_params
    if pg_max != expected_pg_max:
        errors.append(f"placeholder_count_mismatch: d1={d1_params} expected_pg={expected_pg_max} actual_pg=${pg_max}")

    # 2. Schema qualification in PG SQL
    if spec.domain == "system_meta":
        if "pg_catalog." not in pg_sql.lower():
            errors.append("missing_pg_catalog_qualification")
    elif spec.domain == "multi_domain":
        for req_dom in ("learning.", "ops.", "paper."):
            if req_dom not in pg_sql.lower():
                errors.append(f"missing_multi_domain_schema_qualification:{req_dom}")
    else:
        if f"{spec.domain}." not in pg_sql.lower():
            errors.append(f"missing_schema_qualification: expected '{spec.domain}.' in pg_sql")

    # 3. Zero SELECT *
    if _SELECT_STAR_RE.search(pg_stripped):
        errors.append("select_star_forbidden")

    # 4. ON CONFLICT DO UPDATE SET col = EXCLUDED.col self-alignment
    for m in _DO_UPDATE_ASSIGN_RE.finditer(pg_stripped):
        lhs, rhs = m.group(1).lower(), m.group(2).lower()
        if lhs != rhs:
            errors.append(f"on_conflict_excluded_column_mismatch: {lhs} = EXCLUDED.{rhs}")

    # 5. NEVER sv_compat.sqlite_datetime('now', ...)
    if _BAD_SQLITE_DATETIME_NOW_RE.search(pg_sql):
        errors.append("forbidden_sqlite_datetime_now_literal")

    # 6. Case-insensitive LIKE parity (SQLite LIKE -> PG ILIKE)
    if _CASE_SENSITIVE_LIKE_RE.search(pg_stripped):
        errors.append("case_sensitive_like_in_pg_use_ilike")

    # 7. Zero SQLite CURRENT_TIMESTAMP or datetime('now') remnants
    if re.search(r"\bCURRENT_TIMESTAMP\b", pg_stripped, re.IGNORECASE):
        errors.append("sqlite_current_timestamp_remnant_in_pg")
    if re.search(r"\bdatetime\s*\(", pg_stripped, re.IGNORECASE) and "sv_compat.sqlite_datetime" not in pg_sql:
        errors.append("sqlite_datetime_remnant_in_pg")

    # 8. Trigger metadata query MUST check tgenabled, tgtype, tgqual, tgattr, pg_get_functiondef
    if spec.statement_key == "system_meta:read:6ea17bf277fe442e":
        for req in ("t.tgenabled", "t.tgtype", "t.tgqual IS NULL", "t.tgattr", "pg_get_functiondef"):
            if req not in pg_sql:
                errors.append(f"trigger_verifier_missing_column:{req}")

    return errors


class TestP3OpsNgCoverageAndGuardsOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = load_all_ops_ng_dual_sql(REPO_ROOT)
        cls.locks = load_ops_ng_lock_sql(REPO_ROOT)
        cls.guards = load_ops_ng_guard_lock_sql(REPO_ROOT)
        cls.inventory = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))

    def test_01_100pct_inventory_statement_coverage_across_all_12_files(self) -> None:
        self.assertEqual(len(OPS_NG_FILES), 12)
        inv_keys = {
            s["statement_key"]
            for s in self.inventory["statements"]
            if s["file"] in set(OPS_NG_FILES)
        }
        self.assertEqual(len(inv_keys), 77, f"Expected 77 inventory keys across 12 956-ng files, got {len(inv_keys)}")

        translated_keys = {spec.statement_key for spec in self.catalog.values()}
        exempt_keys = set(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS.keys())
        self.assertEqual(len(exempt_keys), 1)
        self.assertEqual(translated_keys & exempt_keys, set(), "Exempt statement must never be translated")
        self.assertEqual(
            translated_keys | exempt_keys,
            inv_keys,
            f"Coverage mismatch: missing={sorted(inv_keys - (translated_keys | exempt_keys))} "
            f"extra={sorted((translated_keys | exempt_keys) - inv_keys)}",
        )
        self.assertEqual(len(self.catalog), 86, f"Expected 86 expanded parity cases, got {len(self.catalog)}")

    def test_02_live_parity_test_covers_100pct_of_catalog_cases(self) -> None:
        cat_keys = set(self.catalog.keys())
        self.assertEqual(
            live_mod.COVERED_CASE_KEYS,
            cat_keys,
            f"Live COVERED_CASE_KEYS drift: missing={sorted(cat_keys - live_mod.COVERED_CASE_KEYS)} "
            f"extra={sorted(live_mod.COVERED_CASE_KEYS - cat_keys)}",
        )

    def test_03_exempt_local_sqlite_file_has_zero_pg_sql_symbols(self) -> None:
        src = (REPO_ROOT / "ml-controller/services/native_paper_sandbox.py").read_text(encoding="utf-8")
        self.assertNotIn("_PG_SQL", src)
        self.assertNotIn("PG_", src)
        self.assertIn("sqlite3.connect(':memory:'", src)
        self.assertIn("PRAGMA foreign_keys=ON", src)

    def test_04_strict_additive_only_no_live_ops_pg_routing_wiring(self) -> None:
        forbidden_wiring = ("routedExecute", "routedQuery", "routedLockedExecute", "routedBatchExecute", "pg_native_routing")
        for rel in OPS_NG_FILES:
            src = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            for sym in forbidden_wiring:
                self.assertNotIn(sym, src, f"Additive-only batch 956-ng must not wire {sym} in {rel}")

    def test_05_zero_missing_locks_in_inventory_and_exact_cross_batch_lock_contract(self) -> None:
        # 0 writes in 956-ng with requires_lock=True and blank lock
        missing = [
            (s["file"], s["statement_key"])
            for s in self.inventory["statements"]
            if s["file"] in set(OPS_NG_FILES)
            and s.get("requires_lock")
            and not str(s.get("lock") or "").strip()
        ]
        self.assertEqual(missing, [], f"956-ng writes missing lock in inventory: {missing}")

        # Exact byte-for-byte cross-batch lock alignment with PR #928 (`ops:artifact_hard_ref:<artifact_id>`)
        self.assertEqual(len(self.locks), 3)
        for key in ("artifact_lifecycle_hard_ref", "artifact_expiry_hard_ref"):
            _rel, timeout_sql, lock_sql = self.locks[key]
            self.assertEqual(timeout_sql, EXPECTED_SHARED_ARTIFACT_HARD_REF_LOCK_TIMEOUT)
            self.assertEqual(lock_sql, EXPECTED_SHARED_ARTIFACT_HARD_REF_LOCK_SQL)

        # Canonical head lock is distinct and standalone
        _rel, head_to, head_lk = self.locks["artifact_lifecycle_canonical_head"]
        self.assertEqual(head_to, "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(
            head_lk,
            "SELECT pg_advisory_xact_lock(hashtextextended('ops:canonical_run_head:' || $1::text, 0))",
        )

        # All 5 guard/row-lock statements are standalone SELECT ... FOR UPDATE / FOR SHARE
        self.assertEqual(len(self.guards), 5)
        for g_name, (_rel, sql) in self.guards.items():
            self.assertTrue(sql.lstrip().upper().startswith("SELECT "), f"{g_name} must be standalone SELECT")
            self.assertTrue(
                "FOR UPDATE" in sql.upper() or "FOR SHARE" in sql.upper(),
                f"{g_name} must specify FOR UPDATE or FOR SHARE",
            )

    def test_06_all_86_pairs_pass_structural_parity_audit(self) -> None:
        failures: dict[str, list[str]] = {}
        for case_key, spec in sorted(self.catalog.items()):
            errs = audit_pair_structural_parity(spec)
            if errs:
                failures[case_key] = errs
        self.assertEqual(failures, {}, f"Structural parity failures: {json.dumps(failures, indent=2)}")

    def test_07_offline_mutation_proofs_fail_red(self) -> None:
        # 1) Mutate EXCLUDED column alignment -> MUST fail RED
        upsert_spec = self.catalog["ops:write:f1db77a0171f388a"]
        bad_upsert = OpsNgDualSql(
            **{**upsert_spec.__dict__, "pg_sql": upsert_spec.pg_sql.replace("checksum = EXCLUDED.checksum", "checksum = EXCLUDED.r2_key")}
        )
        self.assertTrue(
            any("on_conflict_excluded_column_mismatch" in e for e in audit_pair_structural_parity(bad_upsert)),
            "Mutation proof failed: misaligned EXCLUDED column did not fail RED",
        )

        # 2) Mutate statement_timestamp() -> sv_compat.sqlite_datetime('now', ...) -> MUST fail RED
        lease_spec = self.catalog["ops:write:f43e61de116ba227"]
        bad_now = OpsNgDualSql(
            **{
                **lease_spec.__dict__,
                "pg_sql": lease_spec.pg_sql.replace(
                    "sv_compat.sqlite_datetime(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $4)",
                    "sv_compat.sqlite_datetime('now', $4)",
                ),
            }
        )
        self.assertTrue(
            any("forbidden_sqlite_datetime_now_literal" in e for e in audit_pair_structural_parity(bad_now)),
            "Mutation proof failed: sv_compat.sqlite_datetime('now', ...) did not fail RED",
        )

        # 3) Mutate NOT ILIKE -> NOT LIKE -> MUST fail RED
        legacy_spec = self.catalog["multi_domain:read:ece062f86b421bd5"]
        bad_like = OpsNgDualSql(
            **{**legacy_spec.__dict__, "pg_sql": legacy_spec.pg_sql.replace("NOT ILIKE", "NOT LIKE", 1)}
        )
        self.assertTrue(
            any("case_sensitive_like_in_pg_use_ilike" in e for e in audit_pair_structural_parity(bad_like)),
            "Mutation proof failed: case-sensitive NOT LIKE did not fail RED",
        )

        # 4) Drop t.tgqual IS NULL from trigger verifier -> MUST fail RED
        trig_spec = self.catalog["system_meta:read:6ea17bf277fe442e"]
        bad_trig = OpsNgDualSql(
            **{**trig_spec.__dict__, "pg_sql": trig_spec.pg_sql.replace("(t.tgqual IS NULL) AS no_when, ", "")}
        )
        self.assertTrue(
            any("trigger_verifier_missing_column:t.tgqual IS NULL" in e for e in audit_pair_structural_parity(bad_trig)),
            "Mutation proof failed: missing tgqual check did not fail RED",
        )

    def test_08_zero_hardcoded_local_paths_in_batch_files(self) -> None:
        check_files = [
            *OPS_NG_FILES,
            "scripts/cloudsql/p3_ops_ng_sql_catalog.py",
            "scripts/cloudsql/tests/test_p3_ops_ng_coverage_offline.py",
            "scripts/cloudsql/tests/test_p3_ops_ng_parity_live.py",
        ]
        # Build pattern dynamically so this test file itself does not contain the forbidden literal
        forbidden = "/" + "Volumes/" + "FireCuda/"
        for rel in check_files:
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8-sig")
            self.assertNotIn(forbidden, txt, f"Hardcoded local path found in {rel}")

    def test_08b_dynamic_d1_fragments_come_from_live_production_source(self) -> None:
        """Changing a dynamic D1 fragment in the production file must change the catalog (so the SHA lock goes red)."""
        lifecycle = "worker/src/lib/artifactLifecycle.ts"
        legacy_db = "worker/src/lib/legacyDatabase.ts"
        mutations = (
            (lifecycle, "q.status='pending' AND q.next_attempt_at IS NULL", "q.status='pending'", "ops:read:675e8158b651a9a1::pending"),
            (lifecycle, "q.status='failed' AND q.next_attempt_at <= ?", "q.status='failed' AND q.next_attempt_at < ?", "ops:read:675e8158b651a9a1::failed"),
            (lifecycle, "'q.next_attempt_at, q.created_at'", "'q.created_at, q.next_attempt_at'", "ops:read:675e8158b651a9a1::failed"),
            (lifecycle, "\"('ready','validating','integrity_blocked')\"", "\"('ready','integrity_blocked')\"", "ops:read:6b5e42a954790264::include_blocked_true"),
            (legacy_db, "'execution', 'paper', 'research'] as const", "'execution', 'paper'] as const", "ops:read:d62172d04a33d5d3::domains_7"),
        )
        real_read = Path.read_text
        for rel, old, new, case_key in mutations:
            target = (REPO_ROOT / rel).resolve()

            def fake_read(path: Path, *args: Any, **kwargs: Any) -> str:
                text = real_read(path, *args, **kwargs)
                if path.resolve() != target:
                    return text
                self.assertIn(old, text)
                return text.replace(old, new, 1)

            with self.subTest(case=case_key, old=old), mock.patch.object(Path, "read_text", fake_read):
                mutated = load_all_ops_ng_dual_sql(REPO_ROOT)
                self.assertNotEqual(mutated[case_key].d1_sql, self.catalog[case_key].d1_sql)

    def test_08c_all_shared_row_writes_register_their_real_lock(self) -> None:
        """Writes on hard references, canonical heads and the manifest upsert must not be listed as `single_row`."""
        inv = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        locks = {s["statement_key"]: s["lock"] or "" for s in inv["statements"]}
        ref_lock, head_lock = "ops:artifact_hard_ref:", "ops:canonical_run_head:"
        expected = {
            "ops:write:0b0c0509d3b78d2c": ref_lock,
            "ops:write:b3029d4383a247f3": ref_lock,
            "ops:write:ec4ee3825363e906": ref_lock,
            "ops:write:7e4be7ce876a7c27": ref_lock,
            "ops:write:f1db77a0171f388a": ref_lock,
            "ops:write:b11419d55b66b962": head_lock,
            "ops:write:b4f0af9053fa8972": head_lock,
            "ops:write:76943b2947c1eca6": head_lock,
        }
        wrong = {key: locks.get(key) for key, lock in expected.items() if lock not in locks.get(key, "")}
        self.assertEqual(wrong, {})

    def test_09_sha256_lockfile_matches_live_verified_catalog(self) -> None:
        pairs = build_lockfile_pairs(REPO_ROOT)
        self.assertEqual(len(pairs), 97)
        errs = verify_parity_sha_lockfile(P3_OPS_NG_SHA_LOCK_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA-256 lockfile drift: {errs}")


if __name__ == "__main__":
    unittest.main()
