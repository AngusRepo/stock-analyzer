#!/usr/bin/env python3
"""Card #954 (P1 learning Batch `954-ng-2`): Offline CI coverage, semantic parity,
D1 runtime source mutation ratchet, Card #954 Item 1 (`strategyLearning.ts` `loadDecisionGrid`
write lock symmetry), Card #954 Item 2 (unified ascending `learning:*` champion promotion
lock order across ALL 7 callers), SPEC #7 live SHA lockfile verification, and safe-DSN guard.
Runs WITHOUT PG16 and works BOTH with and without `worker/node_modules`.
"""
from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import p1_learning_ng2_sql_catalog as cat  # noqa: E402
import test_p1_learning_ng2_parity_live as live_mod  # noqa: E402
from pg_native_parity import (  # noqa: E402
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    verify_parity_sha_lockfile,
)


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_ng2_parity_sha_lock.json"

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


def validate_dual_sql_semantics(item: cat.Ng2DualSql) -> list[str]:
    errs: list[str] = []
    d1 = item.d1_sql
    pg = item.pg_sql
    pg_no_str = _strip_single_quoted(pg)

    d1_n = _count_d1_placeholders(d1)
    pg_n = _max_pg_placeholder(pg)
    if d1_n != pg_n:
        errs.append(f"{item.statement_key}: placeholder mismatch d1={d1_n} vs pg_max=${pg_n}")
    if pg_n > 0:
        used = {int(m.group(1)) for m in _PG_PARAM_RE.finditer(pg_no_str)}
        expected = set(range(1, pg_n + 1))
        if used != expected:
            errs.append(f"{item.statement_key}: non-contiguous PG params used={sorted(used)} expected={sorted(expected)}")

    if _SELECT_STAR_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: forbidden SELECT * in PG SQL")

    parsed_cols = [m.group(1).lower() for m in _JSON_PARSE_COL_RE.finditer(pg_no_str)]
    for col in set(parsed_cols):
        if col.startswith("$"):
            continue
        if parsed_cols.count(col) >= 2:
            errs.append(f"{item.statement_key}: duplicate ::jsonb parse on column {col!r} ({parsed_cols.count(col)}x)")

    if _NEG_SUBSTR_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: SQLite negative-offset substr() in PG SQL")

    if _BARE_LIKE_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: bare LIKE in PG SQL")

    if _DO_UPDATE_LEGACY_ROWID_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: ON CONFLICT DO UPDATE mutates legacy_rowid (A10 violation)")

    for bad in ("PRAGMA ", "sqlite_master", "json_each(", "json_type(", "INSERT OR IGNORE", "CURRENT_TIMESTAMP"):
        if bad.lower() in pg_no_str.lower():
            errs.append(f"{item.statement_key}: untranslated SQLite token {bad!r} in PG SQL")

    if ("/Volumes/" + "FireCuda") in pg or ("C:\\" + "Users\\") in pg:
        errs.append(f"{item.statement_key}: hardcoded local path in PG SQL")

    return errs


class TestP1LearningNg2CoverageOffline(unittest.TestCase):
    def test_inventory_100pct_coverage_for_6_deferred_files(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        ng2_set = set(cat.NG2_DEFERRED_PY_FILES)
        expected_pending = {
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in ng2_set and s["pg_native_status"] == "pending"
        }
        self.assertEqual(len(cat.NG2_DEFERRED_PY_FILES), 6)
        loaded = cat.load_all_ng2_dual_sql()
        loaded_keys = {item.statement_key for item in loaded}
        self.assertEqual(len(loaded), 20)
        self.assertEqual(loaded_keys, expected_pending)

        all_keys = {item.statement_key for item in [*loaded, *cat.load_ng2_secondary_variants()]}
        self.assertEqual(len(all_keys), 26)
        self.assertEqual(all_keys, live_mod.COVERED_STATEMENT_IDS)

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        errs = cat.audit_ng2_non_domain_sql()
        self.assertEqual(errs, [], f"F1 non-domain SQL ratchet failures: {errs}")

    def test_all_26_primary_and_secondary_sql_semantics(self) -> None:
        items = [*cat.load_all_ng2_dual_sql(), *cat.load_ng2_secondary_variants()]
        self.assertEqual(len(items), 26)
        all_errs: list[str] = []
        for item in items:
            all_errs.extend(validate_dual_sql_semantics(item))
        self.assertEqual(all_errs, [], f"Semantic parity errors: {all_errs}")

    def test_d1_runtime_sources_match_production_and_mutation_fails_red(self) -> None:
        self.assertEqual(cat.audit_ng2_d1_runtime_sources(), [])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for rel in {rel for rel, _, _ in cat.NG2_D1_RUNTIME_SOURCES}:
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, root / rel)
            for rel, old, new in (
                (
                    "ml-controller/services/active8_nav_adoption.py",
                    "('paired_nav_frozen_manifests_v1', 'prospective=1 AND signal_date<=?', [business_date])",
                    "('paired_nav_frozen_manifests_v1', 'prospective=1 AND signal_date<?', [business_date])",
                ),
                (
                    "ml-controller/services/paired_nav_l3_dispatch.py",
                    "AND knowledge_cutoff_date<=? ORDER BY created_at,artifact_id",
                    "AND knowledge_cutoff_date<? ORDER BY created_at,artifact_id",
                ),
                (
                    "ml-controller/services/opb_nav_control.py",
                    "WHERE p.model_name IN ('l4_alpha_ev','allocator_ev_fusion') ORDER BY p.model_name",
                    "WHERE p.model_name IN ('l4_alpha_ev') ORDER BY p.model_name",
                ),
                (
                    "ml-controller/services/opb_nav_serving_source.json",
                    "WHERE p.model_name='opb_arm_prior'",
                    "WHERE p.model_name='other'",
                ),
                (
                    "worker/src/lib/strategyLearning.ts",
                    "SET strategy_challenger_affinity_version=?",
                    "SET strategy_challenger_affinity_version='mutated'",
                ),
            ):
                src = (root / rel).read_text(encoding="utf-8")
                self.assertIn(old, src, (rel, old))
                (root / rel).write_text(src.replace(old, new, 1), encoding="utf-8")
                self.assertNotEqual(cat.audit_ng2_d1_runtime_sources(root), [], (rel, old))
                (root / rel).write_text(src, encoding="utf-8")

    def test_item1_load_decision_grid_lock_symmetry_and_inventory(self) -> None:
        locks = cat.load_ng2_lock_sql()["strategy_learning_v5_projection"]
        self.assertEqual(locks["timeout"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(
            locks["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))",
        )
        self.assertIn("FROM learning.strategy_label_matrix_runs_v4", locks["row_lock_header"])
        self.assertIn("FOR UPDATE", locks["row_lock_header"])
        self.assertIn("FROM learning.strategy_label_matrix_v4", locks["row_lock_matrix_cells"])
        self.assertIn("FOR UPDATE", locks["row_lock_matrix_cells"])
        self.assertIn("FROM learning.selection_reference_snapshots_v1", locks["row_lock_references"])
        self.assertIn("FOR UPDATE", locks["row_lock_references"])

        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        by_key = {s["statement_key"]: s for s in inv_doc["statements"]}
        for key in ("learning:write:a9df8884cc9f99c8", "learning:write:432a6492c9c358fb"):
            self.assertEqual(
                by_key[key]["lock"],
                "pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))",
                f"loadDecisionGrid write {key} must use shared selection_evidence_run lock",
            )

        # Header lock order check
        sl_txt = (REPO_ROOT / "worker/src/lib/strategyLearning.ts").read_text(encoding="utf-8")
        header = sl_txt.split("Single-transaction PG lock & write order", 1)[1].split("export const STRATEGY_LEARNING_V5", 1)[0]
        names = (
            "STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL",
            "STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL",
            "STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL",
            "STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL",
            "STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL",
        )
        positions = [header.index(n) for n in names]
        self.assertEqual(positions, sorted(positions))

    def test_item2_unified_champion_promotion_lock_order_all_7_callers(self) -> None:
        locks = cat.load_ng2_lock_sql()
        ssot = locks["paired_nav_promotion_ssot"]
        expected_timeout = "SET LOCAL lock_timeout = '5s'"
        expected_bundle = "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"
        expected_owner = "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"
        expected_nav = "SELECT pg_advisory_xact_lock(hashtextextended('learning:nav_adoption', 0))"
        expected_journal = "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"

        # Byte-for-byte identity across ALL 7 callers
        for caller_name in (
            "expected_return_serving",
            "opb_nav_publication",
            "opb_nav_retirement",
            "strategy_atomic_nav_adoption",
            "strategy_route_nav_adoption",
            "active8_nav_adoption",
            "model_artifact_registry",
        ):
            entry = locks[caller_name]
            self.assertEqual(entry["timeout"], expected_timeout, caller_name)
            self.assertEqual(entry["active8_bundle"], expected_bundle, caller_name)
            self.assertEqual(entry["owner"], expected_owner, caller_name)
            if "nav_adoption" in entry:
                self.assertEqual(entry["nav_adoption"], expected_nav, caller_name)
            if "journal" in entry:
                self.assertEqual(entry["journal"], expected_journal, caller_name)

        # Verify SSOT plans produce strict ascending SPEC §4 learning:* advisory order
        def _advisory_keys(plan: list[dict[str, object]]) -> list[str]:
            keys: list[str] = []
            for step in plan:
                name = str(step["step"])
                if name == "advisory_active8_bundle":
                    keys.append("learning:active8_bundle_promotion")
                elif name.startswith("advisory_model_champion_pointer:"):
                    keys.append("learning:model_champion_pointer:" + name.split(":", 1)[1])
                elif name == "advisory_nav_adoption":
                    keys.append("learning:nav_adoption")
                elif name.startswith("advisory_paired_nav_journal:"):
                    keys.append("learning:paired_nav_daily_journal:" + name.split(":", 1)[1])
            return keys

        for plan_name, plan in ssot["plans"].items():
            self.assertEqual(plan[0]["step"], "lock_timeout", plan_name)
            self.assertEqual(plan[1]["step"], "advisory_active8_bundle", plan_name)
            adv_keys = _advisory_keys(plan)
            self.assertEqual(adv_keys, sorted(adv_keys), f"Non-ascending advisory order in {plan_name}: {adv_keys}")
            # All advisory locks precede all FOR SHARE locks
            last_adv = max(i for i, s in enumerate(plan) if str(s["step"]).startswith("advisory_"))
            first_share = min(i for i, s in enumerate(plan) if str(s["step"]).startswith("for_share_"))
            self.assertLess(last_adv, first_share, f"Advisory lock after FOR SHARE in {plan_name}")

        # Exact owner key coverage per caller
        self.assertEqual(locks["expected_return_serving"]["owner_keys_l4"], ["l4_alpha_ev"])
        self.assertEqual(
            locks["expected_return_serving"]["owner_keys_fusion"],
            ["allocator_ev_fusion", "l4_alpha_ev"],
        )
        self.assertEqual(
            locks["opb_nav_publication"]["owner_keys"],
            ["allocator_ev_fusion", "l4_alpha_ev", "opb_arm_prior"],
        )
        self.assertEqual(
            locks["opb_nav_retirement"]["owner_keys"],
            ["allocator_ev_fusion", "l4_alpha_ev", "opb_arm_prior"],
        )
        self.assertEqual(
            locks["strategy_atomic_nav_adoption"]["owner_keys"],
            ["atomic_strategy", "l4_alpha_ev"],
        )
        self.assertEqual(
            locks["strategy_route_nav_adoption"]["owner_keys"],
            ["l15_route", "l4_alpha_ev"],
        )
        # Python model_artifact_registry plan matches TS SSOT plan step-for-step on advisory prefix
        py_bundle = [step for step, _, _ in locks["model_artifact_registry"]["plan_bundle"]]
        ts_bundle = [s["step"] for s in ssot["plans"]["active8_bundle_promotion"] if not s["step"].startswith("for_share_")]
        self.assertEqual(py_bundle, ts_bundle)

        # Each caller file's owner keys equal the advisory owner keys of its SSOT plan
        for plan_name, keys in {
            "expected_return_l4": locks["expected_return_serving"]["owner_keys_l4"],
            "expected_return_fusion": locks["expected_return_serving"]["owner_keys_fusion"],
            "opb_nav_publication": locks["opb_nav_publication"]["owner_keys"],
            "opb_nav_retirement": locks["opb_nav_retirement"]["owner_keys"],
            "strategy_atomic_nav_adoption": locks["strategy_atomic_nav_adoption"]["owner_keys"],
            "strategy_route_nav_adoption": locks["strategy_route_nav_adoption"]["owner_keys"],
        }.items():
            plan_keys = [s["params"][0] for s in ssot["plans"][plan_name] if s["step"].startswith("advisory_model_champion_pointer:")]
            self.assertEqual(plan_keys, keys, plan_name)
            share = next(s for s in ssot["plans"][plan_name] if s["step"] == "for_share_champion_pointers")
            self.assertEqual(share["params"], keys, plan_name)

    def test_lock_ledger_covers_every_write_of_the_promotion_transactions(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        promotion_functions = {
            "worker/src/lib/expectedReturnServingRegistry.ts": 7,
            "worker/src/lib/opbNavPublication.ts": 5,
            "worker/src/lib/opbNavRetirement.ts": 4,
            "worker/src/lib/strategyAtomicNavAdoption.ts": 3,
            "worker/src/lib/strategyRouteNavAdoption.ts": 2,
            "ml-controller/services/model_artifact_registry.py": 13,
        }
        for rel, count in promotion_functions.items():
            writes = [
                s for s in inv_doc["statements"]
                if s["file"] == rel and s["direction"] == "write" and s["function"] != "upsert_artifact_record"
            ]
            self.assertGreaterEqual(len(writes), count, rel)
            for s in writes:
                self.assertEqual(
                    s["lock"],
                    "pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))",
                    f"{rel} {s['statement_key']} {s['tables']}",
                )

    def test_two_rules_with_different_locks_for_one_statement_fail(self) -> None:
        import inventory_all_sql as inv

        rules = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))["rules"]
        rel = "worker/src/lib/strategyLearning.ts"
        sql = "UPDATE strategy_label_matrix_v4 SET production_owner=?, challenger_affinity=0"
        self.assertEqual(inv._conflicting_write_locks(rel, sql, rules), [])
        old = {"file": rel, "sql_contains": "UPDATE strategy_label_matrix_v4 SET production_owner=?", "lock": "single_row"}
        self.assertEqual(len(inv._conflicting_write_locks(rel, sql, [old, *rules])), 2)

    def test_spec_rule_7_sha_lockfile_matches_catalog(self) -> None:
        pairs = cat.build_ng2_sha_lock_entries(REPO_ROOT)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def test_safe_local_test_dsn_guard(self) -> None:
        assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55526/sv_test_954_ng2")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@10.0.0.5:5432/stockvision")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55526/stockvision")


if __name__ == "__main__":
    unittest.main()
