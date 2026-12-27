#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b5`): Offline CI coverage, SQL semantic parity,
A10 legacy_rowid guard, NULLS LAST/FIRST guard, duplicate-JSON-parse guard (Card #979),
F1 non-domain allowlist ratchet, SPEC concurrency lock & cross-batch symmetry checks
(`learning:nav_adoption` <-> PR #930, `learning:selection_evidence_run` <-> PR #937,
`learning:active8_oof_cohort` <-> PR #937), TSX vs pure-Python fallback parity,
source-fragment mutation guards, SPEC #7 live SHA lockfile check, and Phase 1 unwired
guardrails (runs WITHOUT PG16).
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
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import p1_learning_b5_sql_catalog as cat  # noqa: E402
from pg_native_parity import (  # noqa: E402
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    compute_dual_sql_sha,
    verify_parity_sha_lockfile,
)


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b5_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[a-z_][a-z0-9_]*\.)?\*", re.IGNORECASE)
_JSON_PARSE_COL_RE = re.compile(r"\b([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)\s*::\s*jsonb\b", re.IGNORECASE)
_NEG_SUBSTR_RE = re.compile(r"\bsubstr\s*\([^,]+,\s*-\d+", re.IGNORECASE)
_BARE_LIKE_RE = re.compile(r"\b(?:NOT\s+)?LIKE\b", re.IGNORECASE)
_DO_UPDATE_LEGACY_ROWID_RE = re.compile(r"\bDO\s+UPDATE\s+SET\b.*\blegacy_rowid\s*=", re.IGNORECASE | re.DOTALL)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(d1_sql: str) -> int:
    return _strip_single_quoted(d1_sql).count("?")


def _max_pg_placeholder(pg_sql: str) -> int:
    nums = [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(pg_sql))]
    return max(nums) if nums else 0


def validate_dual_sql_semantics(item: cat.B5DualSql) -> list[str]:
    """Static semantic checks enforced on EVERY primary + secondary dual SQL pair."""
    errs: list[str] = []
    d1 = item.d1_sql
    pg = item.pg_sql
    pg_no_str = _strip_single_quoted(pg)

    # 1. Placeholder count parity (`?` vs `$1..$N`)
    d1_n = _count_d1_placeholders(d1)
    pg_n = _max_pg_placeholder(pg)
    if d1_n != pg_n:
        errs.append(f"{item.statement_key}: placeholder mismatch d1={d1_n} vs pg_max=${pg_n}")
    if pg_n > 0:
        used = {int(m.group(1)) for m in _PG_PARAM_RE.finditer(pg_no_str)}
        expected = set(range(1, pg_n + 1))
        if used != expected:
            errs.append(f"{item.statement_key}: non-contiguous PG params used={sorted(used)} expected={sorted(expected)}")

    # 2. No SELECT * on base domain tables (prevents leaking PG-only `legacy_rowid`)
    # (`SELECT *, DENSE_RANK() OVER (...) FROM metric_snapshot_rows` over a CTE is safe)
    if _SELECT_STAR_RE.search(pg_no_str):
        if "FROM metric_snapshot_rows" not in pg_no_str:
            errs.append(f"{item.statement_key}: forbidden SELECT * in PG SQL")

    # 3. Never parse the same JSON text column >= 2x in one query (Card #979)
    parsed_cols = [m.group(1).lower() for m in _JSON_PARSE_COL_RE.finditer(pg_no_str)]
    for col in set(parsed_cols):
        if col.startswith("$"):
            continue
        if parsed_cols.count(col) >= 2:
            errs.append(f"{item.statement_key}: duplicate ::jsonb parse on column {col!r} ({parsed_cols.count(col)}x)")

    # 4. Never use SQLite negative-offset substr(x, -N) in PG SQL
    if _NEG_SUBSTR_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: SQLite negative-offset substr() in PG SQL (use RIGHT())")

    # 5. SQLite LIKE is ASCII case-insensitive -> PG must use ILIKE / NOT ILIKE
    if _BARE_LIKE_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: bare LIKE in PG SQL (use ILIKE / NOT ILIKE)")

    # 6. Never move `legacy_rowid` in ON CONFLICT DO UPDATE (A10)
    if _DO_UPDATE_LEGACY_ROWID_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: ON CONFLICT DO UPDATE mutates legacy_rowid (A10 violation)")

    # 7. No raw SQLite PRAGMA / sqlite_master / json_each / json_extract / json_type / CURRENT_TIMESTAMP
    for bad in ("PRAGMA ", "sqlite_master", "json_each(", "json_extract(", "json_type(", "INSERT OR IGNORE", "CURRENT_TIMESTAMP"):
        if bad.lower() in pg_no_str.lower():
            errs.append(f"{item.statement_key}: untranslated SQLite token {bad!r} in PG SQL")

    # 8. No hardcoded local FireCuda paths
    if ("/Volumes/" + "FireCuda") in pg or ("C:\\" + "Users\\") in pg:
        errs.append(f"{item.statement_key}: hardcoded local path in PG SQL")

    return errs


class TestP1LearningB5CoverageOffline(unittest.TestCase):
    def test_inventory_100pct_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b5_set = set(cat.B5_ALL_FILES)
        expected_pending = {
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in b5_set and s["pg_native_status"] == "pending"
        }
        pre_migrated = {
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in b5_set and s["pg_native_status"] == "migrated_verified"
        }
        self.assertEqual(pre_migrated, set(cat.B5_PRE_MIGRATED_P0_KEYS))
        self.assertEqual(len(cat.B5_ALL_FILES), 26)
        self.assertEqual(len(cat.EXCLUDED_NEW_GRANT_FILES), 3)
        loaded = cat.load_all_b5_dual_sql()
        loaded_keys = {item.statement_key for item in loaded}
        self.assertEqual(len(loaded), 161)
        self.assertEqual(loaded_keys, expected_pending)

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        self.assertEqual(cat.audit_b5_non_domain_sql(), [])

    def test_all_primary_and_variant_pairs_pass_semantic_validation(self) -> None:
        all_pairs = [*cat.load_all_b5_dual_sql(), *cat.load_b5_secondary_variants()]
        self.assertEqual(len(all_pairs), 174)
        all_errs: list[str] = []
        for item in all_pairs:
            all_errs.extend(validate_dual_sql_semantics(item))
        self.assertEqual(all_errs, [])

    def test_runtime_ddl_registry_has_pg_schema_verifiers(self) -> None:
        self.assertEqual(len(cat.B5_RUNTIME_DDL_AND_PRAGMA_STATEMENTS), 3)
        for key, meta in cat.B5_RUNTIME_DDL_AND_PRAGMA_STATEMENTS.items():
            rel_file = key.split("::", 1)[0]
            src = (REPO_ROOT / rel_file).read_text(encoding="utf-8-sig")
            for sym in [s.strip() for s in meta["pg_sql_symbols"].split(",")]:
                self.assertIn(sym, src, f"Missing PG verifier symbol {sym} in {rel_file}")
            self.assertIn("pg_catalog.", src, f"Expected pg_catalog schema check in {rel_file}")

    def test_spec_write_locks_and_cross_batch_symmetry(self) -> None:
        locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        rules = locks_doc["rules"]
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b5_set = set(cat.B5_ALL_FILES)

        # Zero unlocked requires_lock writes in 954-b5
        unlocked = [
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in b5_set and s["requires_lock"] and not s.get("lock")
        ]
        self.assertEqual(unlocked, [])

        # Cross-batch lock byte-for-byte alignment assertions
        lock_sqls = cat.load_b5_lock_sql()
        self.assertEqual(
            lock_sqls["strategyMarginalEdgeV4.ts"]["STRATEGY_MARGINAL_EDGE_LOCK_NAV_ADOPTION_PG_SQL"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))",
        )
        self.assertEqual(
            lock_sqls["strategyLabelMatrixRunSummary.ts"]["MATRIX_RUN_SUMMARY_ADVISORY_LOCK_PG_SQL"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))",
        )
        self.assertEqual(
            lock_sqls["active8_oof_cohort_materializer.py"]["ACTIVE8_OOF_COHORT_ADVISORY_LOCK_PG_SQL"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_oof_cohort:' || $1::text, 0))",
        )
        # Same ops:observability_event lock shared by observabilityEvents.ts and strategyMarginalEdgeV4.ts
        self.assertEqual(
            lock_sqls["observabilityEvents.ts"]["OBSERVABILITY_EVENT_ADVISORY_LOCK_PG_SQL"],
            lock_sqls["strategyMarginalEdgeV4.ts"]["STRATEGY_MARGINAL_EDGE_LOCK_OBS_EVENT_PG_SQL"],
        )

        # Verify all b5 lock rules have code_lock_markers & 5s lock_timeout present in real source
        b5_rules = [r for r in rules if r["file"] in b5_set]
        self.assertGreaterEqual(len(b5_rules), 16)
        for rule in b5_rules:
            src = (REPO_ROOT / rule["file"]).read_text(encoding="utf-8-sig")
            self.assertIn(rule["lock"], src)
            self.assertEqual(rule["lock_timeout"], "SET LOCAL lock_timeout = '5s'")
            self.assertIn(rule["lock_timeout"], src)
            for marker in rule["code_lock_markers"]:
                self.assertIn(marker, src)

    def test_locked_writes_and_headers_cover_every_writer_of_the_guarded_rows(self) -> None:
        """A write whose row is read by another locked write takes the same lock (never `single_row`)."""
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        locks = {s["statement_key"]: s["lock"] for s in inv_doc["statements"]}
        for group in (
            # allocator run start / run fail <-> publish upsert
            ("learning:write:1472e0127f82afec", "learning:write:038b656c8f8891af", "learning:write:1b88f7bde9ba7299"),
            # parameter candidate upsert / evidence update / mark promoted <-> evidence CAS insert
            ("learning:write:49d4501615b773e1", "learning:write:9dfca58214b0d562", "learning:write:11dedc350775b3dd", "learning:write:2538d3737ca8700b"),
            # metric snapshot receipt <-> metric snapshot rows
            ("learning:write:3aa25d5859cf29dd", "learning:write:8e51704bc531ac54"),
        ):
            self.assertEqual(len({locks[key] for key in group}), 1, group)
            self.assertIn("pg_advisory_xact_lock", locks[group[0]])

        # Promotion cutover: ops lock before learning lock, observability insert in the same transaction.
        sme = (REPO_ROOT / "worker/src/lib/strategyMarginalEdgeV4.ts").read_text(encoding="utf-8")
        header = sme.split("// Transaction lock sequence for the promotion cutover", 1)[1].split("\nconst ", 1)[0]
        order = [header.index(f"STRATEGY_MARGINAL_EDGE_{name}_PG_SQL") for name in (
            "LOCK_TIMEOUT", "LOCK_OBS_EVENT", "LOCK_NAV_ADOPTION", "ROW_LOCK_SPEC_PAIR", "OBS_EVENT_INSERT", "RUN_MARK_PROMOTED",
        )]
        self.assertEqual(order, sorted(order))
        self.assertIn("strategyLearning.ts (954-b2", (REPO_ROOT / "worker/src/lib/strategyLabelMatrixRunSummary.ts").read_text(encoding="utf-8"))

    def test_d1_runtime_clauses_match_production_source(self) -> None:
        self.assertEqual(cat.audit_b5_d1_runtime_clauses(), [])
        rels = {rel for rel, _ in cat.B5_D1_RUNTIME_CLAUSES} | {"worker/src/lib/selectionReferenceEvidence.ts"}
        with tempfile.TemporaryDirectory() as tmp:
            for rel in rels:
                (Path(tmp) / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, Path(tmp) / rel)
            target = Path(tmp) / "worker/src/lib/strategyMultiHorizonOutcomes.ts"
            src = target.read_text(encoding="utf-8")
            for changed in (
                src.replace("'hard_gate_passed=1',", "'hard_gate_passed=0',"),
                src.replace("'hard_gate_passed=1',", "'hard_gate_passed=1', 'symbol <> ?',"),
            ):
                self.assertNotEqual(changed, src)
                target.write_text(changed, encoding="utf-8")
                self.assertEqual(len(cat.audit_b5_d1_runtime_clauses(Path(tmp))), 1)

    def test_tsx_and_pure_python_fallback_match_byte_for_byte(self) -> None:
        fb = cat._extract_ts_pg_fallback()
        self.assertEqual(len(fb), 107)
        tsx = cat._load_real_ts_builders_via_tsx()
        if tsx is not None:
            self.assertEqual(tsx, fb)

    def test_source_fragment_mutation_changes_extracted_sql(self) -> None:
        """Mutating a production file in a temp copy MUST change extracted SQL & SHA (proves zero hand-copy)."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            # Copy required files into temp root
            for rel in (
                "worker/domain-schemas",
                "ml-controller/services/alpha_policy_search.py",
                "worker/src/lib/strategyMultiHorizonOutcomes.ts",
                "worker/src/lib/learningReleasedDateFloor.ts",
                "worker/src/lib/strategyMetricSnapshots.ts",
                "worker/src/lib/strategyLabelMatrixRunSummary.ts",
                "worker/src/lib/strategySpec.ts",
                "worker/src/lib/s12ReplayRewardHistory.ts",
                "worker/src/lib/expectedReturnControlTableSemanticValidation.ts",
                "worker/src/lib/active8NavBaseline.ts",
                "ml-controller/services/active8_nav_execution.py",
                "ml-controller/services/allocator_ev_feature_snapshot_backfill.py",
                "ml-controller/services/retention_prediction_reads.py",
                "ml-controller/services/model_pool_registry_view.py",
            ):
                src = REPO_ROOT / rel
                dst = tmp_root / rel
                if src.is_dir():
                    shutil.copytree(src, dst)
                else:
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
            orig_frags = cat.extract_b5_source_fragments(tmp_root)
            # Mutate STORED_OUTCOME_COLUMNS in strategyMultiHorizonOutcomes.ts
            target = tmp_root / "worker/src/lib/strategyMultiHorizonOutcomes.ts"
            target.write_text(
                target.read_text(encoding="utf-8").replace("'cross_section_rank'", "'mutated_rank_col'"),
                encoding="utf-8",
            )
            mut_frags = cat.extract_b5_source_fragments(tmp_root)
            self.assertNotEqual(orig_frags["smho_stored_cols"], mut_frags["smho_stored_cols"])

            # Mutate PG constant in alpha_policy_search.py
            orig_py = cat._extract_py_pg_exports("ml-controller/services/alpha_policy_search.py", tmp_root)
            aps_path = tmp_root / "ml-controller/services/alpha_policy_search.py"
            aps_path.write_text(
                aps_path.read_text(encoding="utf-8").replace("ILIKE '%alpha_context%'", "ILIKE '%mutated%'"),
                encoding="utf-8",
            )
            mut_py = cat._extract_py_pg_exports("ml-controller/services/alpha_policy_search.py", tmp_root)
            self.assertNotEqual(
                orig_py["ALPHA_POLICY_LOAD_OUTCOME_ROWS_PG_SQL"],
                mut_py["ALPHA_POLICY_LOAD_OUTCOME_ROWS_PG_SQL"],
            )

    def test_mutation_guards_fail_red_on_regressions(self) -> None:
        base = cat.B5DualSql(
            statement_key="test:read:0000000000000001",
            domain="learning",
            file="test.py",
            function="fn",
            symbol="SYM",
            direction="read",
            d1_sql="SELECT id FROM predictions WHERE model_name = ?",
            pg_sql="SELECT id FROM learning.predictions WHERE model_name = $1",
        )
        self.assertEqual(validate_dual_sql_semantics(base), [])

        # Placeholder mismatch RED
        bad_param = cat.B5DualSql(**{**base.__dict__, "pg_sql": "SELECT id FROM learning.predictions WHERE model_name = $1 AND stock_id = $2"})
        self.assertTrue(validate_dual_sql_semantics(bad_param))

        # SELECT * RED
        bad_star = cat.B5DualSql(**{**base.__dict__, "pg_sql": "SELECT * FROM learning.predictions WHERE model_name = $1"})
        self.assertTrue(validate_dual_sql_semantics(bad_star))

        # Duplicate ::jsonb RED (Card #979)
        bad_json = cat.B5DualSql(**{**base.__dict__, "pg_sql": "SELECT forecast_data::jsonb->>'a', forecast_data::jsonb->>'b' FROM learning.predictions WHERE model_name = $1"})
        self.assertTrue(validate_dual_sql_semantics(bad_json))

        # Negative substr RED
        bad_sub = cat.B5DualSql(**{**base.__dict__, "pg_sql": "SELECT substr(model_name, -10) FROM learning.predictions WHERE model_name = $1"})
        self.assertTrue(validate_dual_sql_semantics(bad_sub))

        # Bare LIKE RED
        bad_like = cat.B5DualSql(**{**base.__dict__, "pg_sql": "SELECT id FROM learning.predictions WHERE model_name LIKE $1"})
        self.assertTrue(validate_dual_sql_semantics(bad_like))

        # A10 legacy_rowid mutation RED
        bad_a10 = cat.B5DualSql(**{**base.__dict__, "d1_sql": "INSERT INTO t VALUES (?)", "pg_sql": "INSERT INTO learning.t VALUES ($1) ON CONFLICT(id) DO UPDATE SET legacy_rowid = EXCLUDED.legacy_rowid"})
        self.assertTrue(validate_dual_sql_semantics(bad_a10))

    def test_s1_live_parity_dsn_guard_rejects_non_test_database(self) -> None:
        self.assertEqual(assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55506/sv_test_p1_b5"), "sv_test_p1_b5")
        for bad_dsn in (
            "postgresql://postgres@127.0.0.1:55506/stockvision_prod",
            "postgresql://postgres@10.0.0.5:55506/sv_test_p1_b5",
            "postgresql://postgres@127.0.0.1:55506/postgres",
            "",
        ):
            with self.assertRaises(UnsafeParityDatabaseError):
                assert_safe_local_test_dsn(bad_dsn)

    def test_spec7_parity_sha_lockfile_matches_live_catalog(self) -> None:
        self.assertTrue(LOCKFILE_PATH.exists(), f"Missing SHA lockfile {LOCKFILE_PATH}")
        live = cat.build_b5_sha_lock_entries()
        self.assertEqual(len(live), 205, f"Expected 161 primary + 13 variants + 31 lock SQLs = 205, got {len(live)}")
        self.assertEqual(verify_parity_sha_lockfile(LOCKFILE_PATH, live), [])
        # Mutation RED: altering any single SQL entry must fail SHA lockfile verification
        mutated = dict(live)
        first_key = next(iter(mutated))
        d1, pg = mutated[first_key]
        mutated[first_key] = (d1, pg + " /* mutated */")
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, mutated)
        self.assertEqual(errs, [f"sha_drift:{first_key}"])


if __name__ == "__main__":
    unittest.main()
