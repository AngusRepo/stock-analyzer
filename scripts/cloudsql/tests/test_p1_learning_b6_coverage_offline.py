#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b6`, FINAL `reuse` batch): Offline CI coverage,
SQL semantic parity, A10 legacy_rowid guard, duplicate-JSON-parse guard (Card #979),
F1 non-domain allowlist ratchet, SPEC concurrency lock & cross-batch symmetry checks
(`learning:decision_log_released_floor` <-> PR #930/#934,
`learning:strategy_decision_grid_repair:<date>` <-> PR #930/#937,
`learning:model_champion_pointer:<model>` <-> PR #905/#930,
`learning:paired_nav_daily_journal:<pair_id>` <-> PR #935/#937,
`learning:selection_evidence_run:<producer_run_id>` <-> PR #937),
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

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
TESTS_DIR = CLOUDSQL_DIR / "tests"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import p1_learning_b6_sql_catalog as cat  # noqa: E402
import test_p1_learning_b6_parity_live as live_mod  # noqa: E402
from pg_native_parity import (  # noqa: E402
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    verify_parity_sha_lockfile,
)


LOCKFILE_PATH = CLOUDSQL_DIR / "p1_learning_b6_parity_sha_lock.json"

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


def validate_dual_sql_semantics(item: cat.B6DualSql) -> list[str]:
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
    if _SELECT_STAR_RE.search(pg_no_str):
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
        errs.append(f"{item.statement_key}: SQLite negative-offset substr() in PG SQL")

    # 5. SQLite LIKE is ASCII case-insensitive -> PG must use ILIKE / NOT ILIKE
    if _BARE_LIKE_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: bare LIKE in PG SQL (use ILIKE / NOT ILIKE)")

    # 6. Never move `legacy_rowid` in ON CONFLICT DO UPDATE (A10)
    if _DO_UPDATE_LEGACY_ROWID_RE.search(pg_no_str):
        errs.append(f"{item.statement_key}: ON CONFLICT DO UPDATE mutates legacy_rowid (A10 violation)")

    # 7. No raw SQLite PRAGMA / sqlite_master / json_each / json_type / CURRENT_TIMESTAMP / immutable 'now'
    for bad in ("PRAGMA ", "sqlite_master", "json_each(", "json_type(", "INSERT OR IGNORE", "CURRENT_TIMESTAMP"):
        if bad.lower() in pg_no_str.lower():
            errs.append(f"{item.statement_key}: untranslated SQLite token {bad!r} in PG SQL")
    if "sv_compat.sqlite_datetime('now'" in pg.lower() or "sv_compat.sqlite_date('now'" in pg.lower():
        errs.append(f"{item.statement_key}: forbidden IMMUTABLE sv_compat.sqlite_datetime('now', ...) in PG SQL")

    # 8. No hardcoded local FireCuda / Windows paths
    if ("/Volumes/" + "FireCuda") in pg or ("C:\\" + "Users\\") in pg:
        errs.append(f"{item.statement_key}: hardcoded local path in PG SQL")

    return errs


class TestP1LearningB6CoverageOffline(unittest.TestCase):
    def test_inventory_100pct_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b6_set = set(cat.B6_ALL_FILES)
        expected_pending = {
            s["statement_key"]
            for s in inv_doc["statements"]
            if s["file"] in b6_set and s["pg_native_status"] == "pending"
        }
        self.assertEqual(len(cat.B6_ALL_FILES), 27)
        self.assertEqual(len(cat.EXCLUDED_NEW_GRANT_FILES), 2)
        loaded = cat.load_all_b6_dual_sql()
        loaded_keys = {item.statement_key for item in loaded}
        self.assertEqual(len(loaded), 146)
        self.assertEqual(loaded_keys, expected_pending)

        # Live parity test suite must cover 100% of primary + secondary keys
        all_keys = {item.statement_key for item in [*loaded, *cat.load_b6_secondary_variants()]}
        self.assertEqual(all_keys, live_mod.COVERED_STATEMENT_IDS)

    def test_f1_zero_unclassified_or_unallowlisted_non_domain_sql(self) -> None:
        errs = cat.audit_b6_non_domain_sql()
        self.assertEqual(errs, [], f"F1 non-domain SQL ratchet failures: {errs}")

    def test_all_primary_and_secondary_sql_semantics(self) -> None:
        items = [*cat.load_all_b6_dual_sql(), *cat.load_b6_secondary_variants()]
        self.assertEqual(len(items), 169)
        all_errs: list[str] = []
        for item in items:
            all_errs.extend(validate_dual_sql_semantics(item))
        self.assertEqual(all_errs, [], f"Semantic parity errors: {all_errs}")

    def test_cross_batch_lock_byte_for_byte_symmetry(self) -> None:
        locks = cat.load_b6_lock_sql()
        self.assertEqual(len(locks), 9)
        for group, lock_map in locks.items():
            self.assertEqual(lock_map["timeout"], "SET LOCAL lock_timeout = '5s'", f"Bad lock_timeout for {group}")
            self.assertIn("pg_advisory_xact_lock(hashtextextended(", lock_map["advisory"])

        # Byte-for-byte cross-batch lock key alignment checks:
        self.assertEqual(
            locks["learning_released_floor"]["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))",
        )
        self.assertEqual(
            locks["legacy_strategy_evidence"]["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:strategy_decision_grid_repair:' || $1::text, 0))",
        )
        self.assertEqual(
            locks["expected_return_serving"]["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))",
        )
        self.assertEqual(
            locks["paired_nav_journal_frontier"]["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))",
        )
        self.assertEqual(
            locks["expected_return_serving"]["journal_advisory"],
            locks["paired_nav_journal_frontier"]["advisory"],
        )
        self.assertEqual(
            locks["strategy_learning_cutover_continuity"]["advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:selection_evidence_run:' || $1::text, 0))",
        )

    def test_d1_runtime_sources_match_production(self) -> None:
        """Changing or adding a run-time D1 condition in production must fail the catalog load."""
        self.assertEqual(cat.audit_b6_d1_runtime_sources(), [])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for rel in {rel for rel, _, _ in cat.B6_D1_RUNTIME_SOURCES}:
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(REPO_ROOT / rel, root / rel)
            for rel, old, new in (
                ("worker/src/lib/postVerifyLabelEvidence.ts", "hard_gate_passed=1`", "hard_gate_passed=0`"),
                ("worker/src/lib/postVerifyLabelEvidence.ts", "'horizon_days IN (3,5,10) AND outcome_known_date>? AND '", "'horizon_days IN (3,5) AND outcome_known_date>? AND '"),
                ("worker/src/lib/allocatorEvDailyLifecycle.ts", "AND authority.lease_owner=?\n             AND", "AND"),
                ("ml-controller/services/verify_service.py", '"AND generated_at >= ?"', '"AND generated_at > ?"'),
                ("ml-controller/services/dataset_snapshots.py", 'where.append("business_date <= ?")', 'where.append("business_date <= ?")\n        where.append("row_count > 0")'),
                ("ml-controller/routers/optuna.py", "'-180 days'", "'-90 days'"),
            ):
                src = (root / rel).read_text(encoding="utf-8")
                self.assertIn(old, src)
                (root / rel).write_text(src.replace(old, new), encoding="utf-8")
                self.assertNotEqual(cat.audit_b6_d1_runtime_sources(root), [], (rel, old))
                (root / rel).write_text(src, encoding="utf-8")

    def test_lock_headers_state_the_real_order(self) -> None:
        """`ops` locks come before `learning` locks, and the champion commit lists every lock its two guards need."""
        def header_order(rel: str, start: str, end: str, names: tuple[str, ...]) -> None:
            header = (REPO_ROOT / rel).read_text(encoding="utf-8").split(start, 1)[1].split(end, 1)[0]
            order = [header.index(name) for name in names]
            self.assertEqual(order, sorted(order), rel)

        header_order("worker/src/lib/allocatorEvDailyLifecycle.ts", "Card #954", "\nconst ", (
            "ALLOCATOR_EV_LIFECYCLE_LOCK_TIMEOUT_PG_SQL", "ALLOCATOR_EV_LIFECYCLE_GUARD_AUTHORITY_SHARE_PG_SQL",
            "ALLOCATOR_EV_LIFECYCLE_LOCK_DATE_PG_SQL", "ALLOCATOR_EV_LIFECYCLE_ROW_LOCK_PG_SQL",
        ))
        header_order("worker/src/lib/expectedReturnServingRegistry.ts", "On PG it is ONE transaction", "\nconst ", (
            "EXPECTED_RETURN_SERVING_LOCK_TIMEOUT_PG_SQL", "EXPECTED_RETURN_SERVING_LOCK_ACTIVE8_BUNDLE_PG_SQL",
            "EXPECTED_RETURN_SERVING_LOCK_OWNER_PG_SQL", "EXPECTED_RETURN_SERVING_LOCK_JOURNAL_PG_SQL",
            "EXPECTED_RETURN_SERVING_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL", "EXPECTED_RETURN_SERVING_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL",
            "PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL", "EXPECTED_RETURN_SERVING_ROW_LOCK_REGISTRY_PG_SQL",
            "EXPECTED_RETURN_PREVIOUS_POINTER_PG_SQL", "NAV_JOURNAL_FRONTIER_GUARD_PG_SQL", "buildNavPointerCompareAndSwapGuardPgSql", "7 commit writes",
        ))
        self.assertEqual(
            cat.load_b6_lock_sql()["expected_return_serving"]["active8_bundle_advisory"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))",
        )

    def test_sql_write_locks_registry_complete_for_b6(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8"))
        b6_set = set(cat.B6_ALL_FILES)
        req_locks = [s for s in inv_doc["statements"] if s["file"] in b6_set and s.get("requires_lock")]
        self.assertEqual(len(req_locks), 4)
        for s in req_locks:
            self.assertTrue(s.get("lock") and s["lock"] != "single_row", f"requires_lock stmt missing non-single_row lock: {s}")

    def test_spec_rule_7_sha_lockfile_matches_catalog(self) -> None:
        pairs = cat.build_b6_sha_lock_entries(REPO_ROOT)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, pairs)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def test_safe_local_test_dsn_guard(self) -> None:
        assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55513/sv_test_p1_b6")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@10.0.0.5:5432/stockvision")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55513/stockvision")


if __name__ == "__main__":
    unittest.main()
