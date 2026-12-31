#!/usr/bin/env python3
"""Card #798 PR-A (G1): Offline CI coverage, structural/semantic parity, fixed 7-step
transaction order & cross-batch lock symmetry (aligned byte-for-byte with PR #927 /
PR #937 / PR #951), fail-closed input validation, live-verified SHA-256 lockfile check,
and real offline mutation RED proofs (runs WITHOUT PostgreSQL and WITHOUT `worker/node_modules`).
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

import card_798_pra_retention_source_release_sql_catalog as cat  # noqa: E402
import test_card_798_pra_retention_source_release_parity_live as live_mod  # noqa: E402
from pg_native_parity import (  # noqa: E402
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    verify_parity_sha_lockfile,
)

LOCKFILE_PATH = CLOUDSQL_DIR / "card_798_pra_retention_source_release_parity_sha_lock.json"

_PG_PARAM_RE = re.compile(r"\$(\d+)")
_SINGLE_QUOTED_STR_RE = re.compile(r"'((?:''|[^'])*)'")
_SELECT_STAR_RE = re.compile(r"\bSELECT\s+(?:[a-z_][a-z0-9_]*\.)?\*", re.IGNORECASE)
_JSON_PARSE_COL_RE = re.compile(r"\b([a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?)\s*::\s*jsonb\b", re.IGNORECASE)
_NEG_SUBSTR_RE = re.compile(r"\bsubstr\s*\([^,]+,\s*-\d+", re.IGNORECASE)
_DO_UPDATE_LEGACY_ROWID_RE = re.compile(r"\bDO\s+UPDATE\s+SET\b.*\blegacy_rowid\s*=", re.IGNORECASE | re.DOTALL)
_FORBIDDEN_PG_SQLITE_TOKENS = (
    re.compile(r"\bINDEXED\s+BY\b", re.IGNORECASE),
    re.compile(r"\bINSERT\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK)\b", re.IGNORECASE),
    re.compile(r"\bjson_each\s*\(", re.IGNORECASE),
    re.compile(r"\bjson_extract\s*\(", re.IGNORECASE),
    re.compile(r"\bchanges\s*\(", re.IGNORECASE),
    re.compile(r"\bCURRENT_TIMESTAMP\b", re.IGNORECASE),
    re.compile(r"\bsqlite_master\b", re.IGNORECASE),
    re.compile(r"\bPRAGMA\b", re.IGNORECASE),
    re.compile(r"(?<!legacy_)\browid\b", re.IGNORECASE),
)


def _strip_single_quoted(sql: str) -> str:
    return _SINGLE_QUOTED_STR_RE.sub("''", sql)


def _count_d1_placeholders(sql: str) -> int:
    return _strip_single_quoted(sql).count("?")


def _pg_placeholder_numbers(sql: str) -> list[int]:
    return [int(m.group(1)) for m in _PG_PARAM_RE.finditer(_strip_single_quoted(sql))]


def validate_dual_sql_semantics(spec: cat.RetentionSourceReleaseDualSql) -> list[str]:
    errs: list[str] = []
    pg_sql = spec.pg_sql
    pg_no_str = _strip_single_quoted(pg_sql)

    # 1. Schema qualification
    if f"{spec.domain}." not in pg_sql.lower():
        errs.append(f"{spec.case_key}: missing schema qualification '{spec.domain}.'")

    # 2. No SELECT * (prevents PG-only legacy_rowid leak)
    if _SELECT_STAR_RE.search(pg_no_str):
        errs.append(f"{spec.case_key}: forbidden SELECT * in PG SQL")

    # 3. No SQLite-only tokens
    for pat in _FORBIDDEN_PG_SQLITE_TOKENS:
        if pat.search(pg_no_str):
            errs.append(f"{spec.case_key}: forbidden SQLite syntax in PG SQL ({pat.pattern})")

    # 4. No negative-offset substr
    if _NEG_SUBSTR_RE.search(pg_no_str):
        errs.append(f"{spec.case_key}: negative-offset substr in PG SQL")

    # 5. No duplicate ::jsonb parse on table columns (Card #979)
    parsed_cols = [m.group(1).lower() for m in _JSON_PARSE_COL_RE.finditer(pg_no_str)]
    for col in set(parsed_cols):
        if col.startswith("$"):
            continue
        if parsed_cols.count(col) >= 2:
            errs.append(f"{spec.case_key}: duplicate ::jsonb parse on column {col!r}")

    # 6. Never mutate legacy_rowid in ON CONFLICT DO UPDATE (A10)
    if _DO_UPDATE_LEGACY_ROWID_RE.search(pg_no_str):
        errs.append(f"{spec.case_key}: ON CONFLICT DO UPDATE mutates legacy_rowid")

    # 7. Placeholder contiguity & contract checks
    pg_nums = _pg_placeholder_numbers(pg_sql)
    pg_max = max(pg_nums) if pg_nums else 0
    if set(pg_nums) != set(range(1, pg_max + 1)):
        errs.append(f"{spec.case_key}: non-contiguous PG placeholders {sorted(set(pg_nums))}")

    if spec.inventory_key in {cat.INV_KEY_META_SHADOW_COLD_STATS, cat.INV_KEY_SELECT_RECEIPT}:
        d1_n = _count_d1_placeholders(spec.d1_sql)
        if d1_n != pg_max:
            errs.append(f"{spec.case_key}: placeholder count mismatch d1={d1_n} vs pg=${pg_max}")
    elif spec.inventory_key == cat.INV_KEY_INSERT_RECEIPT:
        # Fused atomic DELETE + release receipt statement: $1..$6
        if pg_max != 6:
            errs.append(f"{spec.case_key}: expected $1..$6 in atomic DELETE+receipt, got ${pg_max}")
        for required_tok in (
            "WITH expected AS MATERIALIZED",
            "matched AS MATERIALIZED",
            "del AS (",
            "DELETE FROM",
            "RETURNING 1",
            f"INSERT INTO {spec.domain}.{spec.domain}_retention_releases_v1",
            "CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE -1 END",
            "RETURNING artifact_id, checksum, dataset_id, row_count, released_at",
            "IS NOT DISTINCT FROM",
        ):
            if required_tok not in pg_sql:
                errs.append(f"{spec.case_key}: missing required atomic CTE token {required_tok!r}")

    # 8. No hardcoded local paths
    if ("/Volumes/" + "FireCuda") in pg_sql or ("C:\\" + "Users\\") in pg_sql:
        errs.append(f"{spec.case_key}: hardcoded local path in PG SQL")

    return errs


class TestCard798PrACoverageOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dual = cat.load_all_retention_source_release_dual_sql(REPO_ROOT)
        cls.locks = cat.load_retention_source_release_locks(REPO_ROOT)

    def test_01_100pct_inventory_and_live_suite_coverage(self) -> None:
        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        inv_keys = {
            e["statement_key"]
            for e in inv_doc["statements"]
            if e["file"] == cat.TARGET_FILE
        }
        self.assertEqual(len(inv_keys), 3)
        self.assertEqual(inv_keys, cat.EXPECTED_INVENTORY_KEYS)

        catalog_inv_keys = {s.inventory_key for s in self.dual.values()}
        self.assertEqual(catalog_inv_keys, inv_keys)
        self.assertEqual(len(self.dual), 13)  # 1 meta_shadow + 7 select_receipt + 5 atomic_delete_receipt (PG-eligible domains)
        self.assertEqual(set(self.dual.keys()), live_mod.COVERED_CASE_KEYS)

    def test_02_all_13_dual_sql_pairs_semantics(self) -> None:
        errs: list[str] = []
        for spec in self.dual.values():
            errs.extend(validate_dual_sql_semantics(spec))
        self.assertEqual(errs, [], f"Semantic parity errors: {errs}")

    def test_03_fixed_tx_order_and_cross_batch_lock_symmetry(self) -> None:
        expected_tx_order = [
            "lock_timeout",
            "advisory_xact_lock",
            "table_write_lock",
            "row_lock_for_update",
            "column_by_column_compare",
            "cold_aggregate_stats",
            "atomic_delete_and_receipt",
            "raise_released_date_floor",
        ]
        self.assertEqual(self.locks["tx_order"], expected_tx_order)

        lock_map = self.locks["locks"]
        # Byte-for-byte alignment with PR #927 (`retentionExactRows.ts`), PR #937 (`retentionPredictionColdStats.ts`),
        # and PR #951 (`learningReleasedDateFloor.ts`):
        self.assertEqual(lock_map["lockTimeoutSql"], "SET LOCAL lock_timeout = '5s'")
        self.assertEqual(
            lock_map["advisoryLockSql"],
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
        )
        self.assertEqual(
            lock_map["learningFloorLockSql"],
            "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))",
        )
        self.assertEqual(
            lock_map["marketFloorLockSql"],
            "SELECT pg_advisory_xact_lock(hashtextextended('market:retention_released_floor', 0))",
        )
        self.assertIn("ORDER BY legacy_rowid ASC", lock_map["metaShadowRowLockSql"])
        self.assertIn("FOR UPDATE", lock_map["metaShadowRowLockSql"])

        # Every domain row-lock uses ascending key FOR UPDATE
        for dom, rl_sql in self.locks["row_locks_by_domain"].items():
            self.assertIn(f"{dom}.", rl_sql)
            self.assertIn("ASC FOR UPDATE", rl_sql)

        # Header doc in retentionSourceRelease.ts lists the 7 steps in exact order
        src_text = (REPO_ROOT / cat.TARGET_FILE).read_text(encoding="utf-8")
        header = src_text.split("Card #798 PR-A", 1)[1].split("const PG_SOURCE_RELEASE_NOW_UTC_EXPR", 1)[0]
        ordered_markers = [
            "RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL",
            "RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL",
            "buildRetentionSourceReleaseTableLockPg",
            "buildRetentionSourceReleaseRowLockPg",
            "buildRetentionSourceReleaseVerifyPg",
            "META_SHADOW_COLD_STATS_UPSERT_PG_SQL",
            "buildAtomicDeleteAndReleaseReceiptPg",
            "buildRetentionSourceReleaseRaiseFloorPg",
        ]
        positions = [header.index(tok) for tok in ordered_markers]
        self.assertEqual(positions, sorted(positions))

        # sql_write_locks.json & all_sql_inventory.json both register the two write statements
        write_locks_doc = json.loads((CLOUDSQL_DIR / "sql_write_locks.json").read_text(encoding="utf-8"))
        rsr_rules = [r for r in write_locks_doc["rules"] if r["file"] == cat.TARGET_FILE]
        self.assertEqual(len(rsr_rules), 2)
        for r in rsr_rules:
            self.assertEqual(r["lock"], lock_map["advisoryLockSql"])
            self.assertEqual(r["lock_timeout"], "SET LOCAL lock_timeout = '5s'")
            for marker in r.get("code_lock_markers", []):
                self.assertIn(marker, src_text, f"Missing code_lock_marker {marker!r} in {cat.TARGET_FILE}")

        inv_doc = json.loads((CLOUDSQL_DIR / "all_sql_inventory.json").read_text(encoding="utf-8-sig"))
        rsr_writes = [
            e for e in inv_doc["statements"] if e["file"] == cat.TARGET_FILE and e["direction"] == "write"
        ]
        self.assertEqual(len(rsr_writes), 2)
        for e in rsr_writes:
            self.assertEqual(e["lock"], lock_map["advisoryLockSql"])

    def test_04_offline_mutation_red_d1_and_pg_in_source_file(self) -> None:
        """Changing D1 SQL, PG SQL, or lock SQL in `worker/src/lib/retentionSourceRelease.ts` MUST fail offline CI."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            # Copy minimal files needed by inventory_all_sql + node TS loader
            shutil.copytree(REPO_ROOT / "worker" / "src" / "lib", tmp_root / "worker" / "src" / "lib")
            shutil.copytree(REPO_ROOT / "worker" / "src" / "generated", tmp_root / "worker" / "src" / "generated")
            shutil.copytree(REPO_ROOT / "worker" / "domain-schemas", tmp_root / "worker" / "domain-schemas")
            (tmp_root / "scripts" / "cloudsql").mkdir(parents=True, exist_ok=True)
            for fname in ("sql_write_locks.json", "d1_commit_outcome_rules.json"):
                shutil.copy2(
                    REPO_ROOT / "scripts" / "cloudsql" / fname,
                    tmp_root / "scripts" / "cloudsql" / fname,
                )

            # Baseline clean copy MUST match committed lockfile
            clean_entries = cat.build_sha_lock_entries(tmp_root)
            self.assertEqual(verify_parity_sha_lockfile(LOCKFILE_PATH, clean_entries), [])

            target_path = tmp_root / cat.TARGET_FILE
            orig = target_path.read_text(encoding="utf-8")

            # Mutation A: mutate D1 SQL in retentionSourceRelease.ts -> must fail RED (KeyError or sha_drift)
            mut_d1 = orig.replace("COUNT(counterfactual_reward) AS reward_count", "COUNT(policy_id) AS reward_count", 1)
            self.assertNotEqual(mut_d1, orig)
            target_path.write_text(mut_d1, encoding="utf-8")
            with self.assertRaises(KeyError):
                cat.build_sha_lock_entries(tmp_root)
            target_path.write_text(orig, encoding="utf-8")

            # Mutation B: mutate PG atomic count-check (`ELSE -1` -> `ELSE $6::bigint`) in executable SQL -> must fail RED
            mut_pg_count = orig.replace(
                "       CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE -1 END",
                "       CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE $6::bigint END",
            )
            self.assertNotEqual(mut_pg_count, orig)
            target_path.write_text(mut_pg_count, encoding="utf-8")
            errs_b = verify_parity_sha_lockfile(LOCKFILE_PATH, cat.build_sha_lock_entries(tmp_root))
            self.assertTrue(any(e.startswith(f"sha_drift:{cat.INV_KEY_INSERT_RECEIPT}:") for e in errs_b), errs_b)
            sem_b = []
            for spec in cat.load_all_retention_source_release_dual_sql(tmp_root).values():
                sem_b.extend(validate_dual_sql_semantics(spec))
            self.assertTrue(len(sem_b) > 0, "Expected semantic failure when ELSE -1 is dropped")
            target_path.write_text(orig, encoding="utf-8")

            # Mutation C: mutate PG advisory lock name in exported constant -> must fail RED
            mut_lock = orig.replace("'retention_exact_delete:'", "'retention_wrong_lock:'")
            self.assertNotEqual(mut_lock, orig)
            target_path.write_text(mut_lock, encoding="utf-8")
            errs_c = verify_parity_sha_lockfile(LOCKFILE_PATH, cat.build_sha_lock_entries(tmp_root))
            self.assertIn("sha_drift:lock:advisoryLockSql", errs_c)
            target_path.write_text(orig, encoding="utf-8")

            # Mutation D: mutate PG select receipt to `SELECT *` -> must fail BOTH semantic & lockfile RED
            mut_star = orig.replace(
                "SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM ${domain}.${releaseTable}",
                "SELECT * FROM ${domain}.${releaseTable}",
                1,
            )
            self.assertNotEqual(mut_star, orig)
            target_path.write_text(mut_star, encoding="utf-8")
            errs_d = verify_parity_sha_lockfile(LOCKFILE_PATH, cat.build_sha_lock_entries(tmp_root))
            self.assertTrue(any(e.startswith(f"sha_drift:{cat.INV_KEY_SELECT_RECEIPT}:") for e in errs_d), errs_d)
            sem_d = []
            for spec in cat.load_all_retention_source_release_dual_sql(tmp_root).values():
                sem_d.extend(validate_dual_sql_semantics(spec))
            self.assertTrue(any("forbidden SELECT *" in s for s in sem_d), sem_d)
            target_path.write_text(orig, encoding="utf-8")

    def test_05_sha_lockfile_matches_live_catalog(self) -> None:
        entries = cat.build_sha_lock_entries(REPO_ROOT)
        self.assertEqual(len(entries), 90)
        errs = verify_parity_sha_lockfile(LOCKFILE_PATH, entries)
        self.assertEqual(errs, [], f"Live parity SHA lockfile drift: {errs}")

    def test_06_fail_closed_validation_and_safe_dsn_guard(self) -> None:
        base_source = {
            "datasetId": "meta_shadow_decisions",
            "sourceDomain": "learning",
            "fromSql": "meta_shadow_decisions",
            "selectSql": "meta_shadow_decisions.*",
            "keyExpression": "meta_shadow_decisions.rowid",
            "dateExpression": "meta_shadow_decisions.business_date",
            "eligibilitySql": "1=1",
            "deleteTable": "meta_shadow_decisions",
            "deleteKeyColumn": "rowid",
        }
        good_row = {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "decision_id": "d1",
            "policy_id": "p1",
            "business_date": "2024-01-02",
        }

        # Invalid domain
        with self.assertRaisesRegex(RuntimeError, "retention_source_release_domain_invalid"):
            cat.build_live_plan_for_source({**base_source, "sourceDomain": "bogus"}, [good_row])

        # Empty rows
        with self.assertRaisesRegex(RuntimeError, "retention_exact_delete_contract_invalid"):
            cat.build_live_plan_for_source(base_source, [])

        # Duplicate __cursor_key
        with self.assertRaisesRegex(RuntimeError, "retention_exact_delete_row_identity_invalid"):
            cat.build_live_plan_for_source(base_source, [good_row, good_row])

        # Non-trivial D1 eligibility without pgEligibilitySql
        with self.assertRaisesRegex(RuntimeError, "retention_pg_condition_required"):
            cat.build_live_plan_for_source(
                {**base_source, "eligibilitySql": "EXISTS (SELECT 1 FROM other_tbl)"},
                [good_row],
            )

        # Forbidden SQLite syntax in pgEligibilitySql
        with self.assertRaisesRegex(RuntimeError, "retention_pg_condition_invalid"):
            cat.build_live_plan_for_source(
                base_source,
                [good_row],
                {"pgEligibilitySql": "meta_shadow_decisions.rowid > 0"},
            )

        # Unsupported releasedDateFloor dataset
        with self.assertRaisesRegex(RuntimeError, "retention_date_floor_dataset_unsupported"):
            cat.build_live_plan_for_source(
                {**base_source, "releasedDateFloor": True},
                [good_row],
            )

        # Rows whose derived rollup is missing must be refused, never deleted without it
        for ds in ("predictions", "s12_replay_trade_outcomes"):
            src = {**base_source, "datasetId": ds, "fromSql": ds, "deleteTable": ds, "dateExpression": f"{ds}.{'prediction_date' if ds == 'predictions' else 'signal_date'}"}
            with self.assertRaisesRegex(RuntimeError, "retention_source_release_(cold_stats_required|pg_projection_missing)"):
                cat.build_live_plan_for_source(src, [{"__cursor_key": 1, "__archive_date": "2024-01-02", "id": 1}])
        # Released-date-floor tables lock out writers; other tables do not
        floor_plan = self.locks["decision_log_plan"]
        self.assertEqual(floor_plan["tableLockSql"], "LOCK TABLE learning.strategy_decision_log IN SHARE ROW EXCLUSIVE MODE")
        self.assertIsNone(cat.build_live_plan_for_source(base_source, [good_row])["tableLockSql"])

        # Safe DSN guard
        assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55534/sv_test_798pra")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@10.0.0.5:5432/stockvision")
        with self.assertRaises(UnsafeParityDatabaseError):
            assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55534/stockvision")

    def test_07_static_allowlist_locks_and_fail_closed_rejection(self) -> None:
        """PR #965 CR r3: fixed static allowlists for FOR UPDATE, FOR SHARE, and LOCK TABLE; non-allowlisted tables throw immediately."""
        import scan_domain_writers as sdw

        row_allowlist: dict[str, str] = self.locks["row_lock_allowlist"]
        table_allowlist: dict[str, str] = self.locks["table_lock_allowlist"]
        floor_allowlist: dict[str, str] = self.locks["floor_guard_share_allowlist"]

        expected_targets = {
            f"{dom}.{tbl}"
            for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
            if dom != "execution"
            for tbl in tbls
        }
        self.assertEqual(len(expected_targets), 43)
        self.assertEqual(set(row_allowlist.keys()), expected_targets)
        self.assertEqual(len(table_allowlist), 10)
        self.assertEqual(set(floor_allowlist.keys()), {"learning", "market"})

        # Zero dynamic interpolation in source for FOR UPDATE / FOR SHARE / LOCK TABLE
        src_text = (REPO_ROOT / cat.TARGET_FILE).read_text(encoding="utf-8")
        self.assertNotRegex(src_text, r"FROM\s+\$\{[^}]+\}[^\n`'\"]*FOR\s+(?:UPDATE|SHARE)")
        self.assertNotRegex(src_text, r"LOCK\s+TABLE\s+\$\{")
        self.assertNotIn("FROM ${qualifiedTable} WHERE ${keyIdent}", src_text)

        # Every allowlisted SQL is complete & static (no ${...})
        for target, sql in row_allowlist.items():
            dom, tbl = target.split(".", 1)
            self.assertNotIn("${", sql)
            self.assertIn(f'FROM {dom}."{tbl}"', sql)
            self.assertTrue(sql.endswith("ASC FOR UPDATE"), sql)
        for target, sql in table_allowlist.items():
            self.assertNotIn("${", sql)
            self.assertEqual(sql, f"LOCK TABLE {target} IN SHARE ROW EXCLUSIVE MODE")
        for dom, sql in floor_allowlist.items():
            self.assertNotIn("${", sql)
            self.assertIn(f"FROM {dom}.{dom}_retention_releases_v1", sql)
            self.assertTrue(sql.endswith("FOR SHARE"), sql)

        # Fail-closed rejection: tables outside allowlist (incl. execution.broker_execution_*, strategy_mining_runs, core.*, cross-domain)
        rejected_cases = [
            ("paper", "not_a_retention_table", "id"),
            ("execution", "broker_execution_events", "legacy_rowid"),
            ("execution", "broker_execution_legs", "legacy_rowid"),
            ("execution", "broker_execution_intents", "legacy_rowid"),
            ("research", "strategy_mining_runs", "legacy_rowid"),
            ("core", "daily_recommendations", "id"),
            ("paper", "theme_signals", "id"),
            ("learning", "exit_shadow_log", "id"),
        ]
        for dom, tbl, key_col in rejected_cases:
            with self.assertRaisesRegex(RuntimeError, "retention_source_release_table_not_allowlisted"):
                cat.call_live_lock_builder("buildRetentionSourceReleaseRowLockPg", [dom, tbl, key_col], repo_root=REPO_ROOT)

        # Wrong key column on an allowlisted table must fail closed
        with self.assertRaisesRegex(RuntimeError, "retention_pg_key_column_invalid"):
            cat.call_live_lock_builder("buildRetentionSourceReleaseRowLockPg", ["paper", "exit_shadow_log", "legacy_rowid"], repo_root=REPO_ROOT)

        # Invalid floor-guard domain & non-floor table lock must fail closed
        for bad_dom in ("paper", "execution", "core", "ops", "research", "bogus"):
            with self.assertRaisesRegex(RuntimeError, "retention_source_release_floor_domain_invalid"):
                cat.call_live_lock_builder("buildRetentionSourceReleaseFloorGuardSharePg", [bad_dom], repo_root=REPO_ROOT)
        for dom, tbl in (("paper", "exit_shadow_log"), ("learning", "predictions"), ("execution", "broker_execution_events")):
            with self.assertRaisesRegex(RuntimeError, "retention_source_release_table_lock_not_allowlisted"):
                cat.call_live_lock_builder("buildRetentionSourceReleaseTableLockPg", [dom, tbl], repo_root=REPO_ROOT)


if __name__ == "__main__":
    unittest.main()
