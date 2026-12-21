"""S1-1 (Card #785): Unit, security, golden-corpus, and live PG 16 dual-run tests for pg_mirror.translate.

Test groups:
  1. Offline / SQLite tests (run in GitHub CI controller shards with `-m "not live_pg"`):
     - Language-independent JSON golden corpus freshness & schema validation
     - Appendix A static DML translatability >= 90% with explicit overrides audit
     - A3 (OR IGNORE / OR REPLACE), A8 (types / affinity / NaN / Inf / bigint / bool),
       A9 (UTC clock / cross-day / post-holiday), A10 (rowid-alias PK injection)
     - Security §10-4: 100% `unsupported` on all injection vectors & unsupported SQL constructs
     - GLOB -> POSIX ERE escaping & ReDoS/F5 compliance
     - S-F sentinel test: sensitive parameter values never appear in reason/logs/stdout/stderr
  2. Live local PostgreSQL 16 dual-run parity tests (`@pytest.mark.live_pg`):
     - Reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (NEVER skips) if unset!
     - F4 safety guard: refuses any non-localhost DSN or database name without 'test'.
     - Applies learning DDL via S0-1/S0-2 (`schema_logical` + `build_pg_ddl`) and executes every
       executable golden corpus case on BOTH local SQLite and local PG 16 (`psycopg.RawCursor`
       with native `$1..$n` binds), asserting row-by-row, column-by-column semantic parity.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import logging
import math
import os
import re
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
CLOUDSQL_SCRIPTS_DIR = REPO_ROOT / "scripts" / "cloudsql"
CORPUS_PATH = CLOUDSQL_SCRIPTS_DIR / "pg_mirror_golden_corpus.json"
LEARNING_SCHEMA_PATH = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"

for _p in (str(ML_CONTROLLER_DIR), str(CLOUDSQL_SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_mirror_corpus as corpus_builder  # noqa: E402
from pg_mirror import (  # noqa: E402
    ALLOWED_FUNCTIONS,
    default_learning_schema,
    glob_to_posix_regex,
    load_learning_schema,
    normalize_param,
    translate_dml,
)

_UTC_SEC_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_UTC_ISO_MS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
_UTC_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _parse_utc_clock(val: str) -> dt.datetime:
    if _UTC_ISO_MS_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=dt.timezone.utc)
    if _UTC_SEC_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    if _UTC_DATE_RE.match(val):
        return dt.datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    raise AssertionError(f"Clock value does not match expected UTC TEXT format: {val!r}")


def _decode_for_sqlite(val: Any) -> Any:
    return normalize_param(val, None)


def _decode_for_pg_assert(val: Any) -> Any:
    return normalize_param(val, None)


def _assert_rows_parity(
    tc: unittest.TestCase,
    case_id: str,
    sqlite_rows: list[dict[str, Any]],
    pg_rows: list[dict[str, Any]],
    clock_columns: list[str],
) -> None:
    tc.assertEqual(
        len(sqlite_rows),
        len(pg_rows),
        f"[{case_id}] row count mismatch: sqlite={len(sqlite_rows)} pg={len(pg_rows)}",
    )
    clock_set = set(clock_columns)
    for idx, (srow, prow) in enumerate(zip(sqlite_rows, pg_rows)):
        tc.assertEqual(
            set(srow.keys()),
            set(prow.keys()),
            f"[{case_id}] row {idx} column set mismatch",
        )
        for col in srow.keys():
            sv = srow[col]
            pv = prow[col]
            if col in clock_set and sv is not None and pv is not None:
                st = _parse_utc_clock(str(sv))
                pt = _parse_utc_clock(str(pv))
                diff_s = abs((pt - st).total_seconds())
                tc.assertLessEqual(
                    diff_s,
                    2.0,
                    f"[{case_id}] clock column {col} drifted by {diff_s:.3f}s (>2.0s): sqlite={sv!r} pg={pv!r}",
                )
            elif isinstance(sv, float) and isinstance(pv, float):
                if math.isnan(sv) and math.isnan(pv):
                    continue
                if math.isinf(sv) or math.isinf(pv):
                    tc.assertEqual(sv, pv, f"[{case_id}] row {idx} col {col} inf mismatch")
                else:
                    tc.assertAlmostEqual(
                        sv, pv, places=9, msg=f"[{case_id}] row {idx} col {col} float mismatch"
                    )
            else:
                tc.assertEqual(
                    sv,
                    pv,
                    f"[{case_id}] row {idx} col {col} mismatch: sqlite={sv!r} ({type(sv).__name__}) vs pg={pv!r} ({type(pv).__name__})",
                )


class TestPgMirrorTranslateOffline(unittest.TestCase):
    """Offline unit, security, golden-corpus, and SQLite verification suite (runs in CI)."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.schema = default_learning_schema()
        cls.learning_sql = LEARNING_SCHEMA_PATH.read_text(encoding="utf-8")
        cls.corpus = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))

    def test_corpus_file_matches_builder_and_meets_static_coverage_gate(self) -> None:
        fresh = corpus_builder.build_corpus_document(repo_root=REPO_ROOT, schema=self.schema)
        self.assertEqual(fresh["schema_version"], "stockvision-pg-mirror-corpus-v1")
        self.assertEqual(
            self.corpus,
            fresh,
            "pg_mirror_golden_corpus.json is stale; regenerate via scripts/cloudsql/build_pg_mirror_corpus.py",
        )
        cov = fresh["static_coverage"]
        self.assertGreaterEqual(
            cov["total_static_statements"],
            150,
            f"Expected >=150 Appendix A static DML statements, got {cov['total_static_statements']}",
        )
        self.assertGreaterEqual(
            cov["translatable_rate"],
            0.90,
            f"Appendix A static translatability {cov['translatable_rate']:.2%} < 90% target; overrides={cov['overrides']}",
        )
        self.assertEqual(cov["translatable_count"] + cov["unsupported_count"], cov["total_static_statements"])
        # Every override entry must have complete audit metadata
        for ov in cov["overrides"]:
            for key in ("file", "line", "verb", "table", "reason"):
                self.assertIn(key, ov)
                self.assertTrue(ov[key], f"Override missing non-empty {key}: {ov}")

    def test_builder_supports_s1_0_inventory_json_input(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            inv_path = Path(td) / "learning_writer_inventory.json"
            inv_path.write_text(
                json.dumps(
                    {
                        "rows": [
                            {"file": "worker/src/lib/dataDomainWriterEpoch.ts", "line": 226, "verb": "INSERT INTO", "table": "data_domain_cutover_probe_canary"},
                            {"file": "worker/src/lib/datasetSnapshots.ts", "line": 243, "verb": "INSERT OR REPLACE INTO", "table": "dataset_snapshots"},
                        ]
                    }
                ),
                encoding="utf-8",
            )
            cov = corpus_builder.measure_static_coverage(REPO_ROOT, self.schema, inventory_path=inv_path)
            self.assertEqual(cov["source"], "s1_0_inventory")
            self.assertGreaterEqual(cov["total_static_statements"], 5)
            self.assertEqual(cov["translatable_rate"], 1.0)

    def test_all_golden_corpus_cases_translate_and_match_sqlite_expected_rows(self) -> None:
        categories_seen: set[str] = set()
        for case in self.corpus["cases"]:
            cid = case["id"]
            categories_seen.add(case["category"])
            res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                schema=self.schema,
            )
            self.assertEqual(res.status, case["expected_status"], f"[{cid}] status mismatch: reason={res.reason}")
            self.assertEqual(res.reason, case["expected_reason"], f"[{cid}] reason mismatch")
            self.assertEqual(res.injected_identity, case["expected_injected_identity"], f"[{cid}] injected_identity mismatch")

            if res.status == "ok":
                self.assertEqual(len(res.statements), len(case["expected_pg_statements"]), f"[{cid}] stmt count mismatch")
                for stmt, exp in zip(res.statements, case["expected_pg_statements"]):
                    self.assertEqual(stmt.sql, exp["sql"], f"[{cid}] PG SQL mismatch")
                    # Every emitted statement must explicitly target learning.<table> and use $1..$n
                    self.assertIn(f"learning.{case['expected_table']}", stmt.sql, f"[{cid}] missing learning schema qualification")
                    self.assertNotIn("?", stmt.sql, f"[{cid}] raw SQLite '?' leaked into PG SQL")
                    self.assertEqual(
                        [corpus_builder._encode_json_param(p) for p in stmt.params],
                        exp["params"],
                        f"[{cid}] bound params mismatch",
                    )

                # Verify SQLite execution produces expected_rows
                if case.get("verify_table"):
                    con = sqlite3.connect(":memory:")
                    con.row_factory = sqlite3.Row
                    try:
                        con.executescript(self.learning_sql)
                        for st in case["setup_sqlite_sql"]:
                            con.execute(st["sql"], [_decode_for_sqlite(p) for p in st.get("params", [])])
                        d1_meta = case.get("d1_meta")
                        if d1_meta and isinstance(d1_meta.get("last_row_id"), int) and d1_meta["last_row_id"] > 1:
                            con.execute(
                                "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                                (case["verify_table"], d1_meta["last_row_id"] - 1),
                            )
                        con.execute(case["input_sql"], [_decode_for_sqlite(p) for p in case["input_params"]])
                        order_by = f" ORDER BY {', '.join(case['verify_order_by'])}" if case["verify_order_by"] else ""
                        actual_rows = [
                            dict(r) for r in con.execute(f"SELECT * FROM {case['verify_table']}{order_by}").fetchall()
                        ]
                        clock_set = set(case.get("clock_columns", []))
                        self.assertEqual(len(actual_rows), len(case["expected_rows"]), f"[{cid}] SQLite row count")
                        for ar, er in zip(actual_rows, case["expected_rows"]):
                            for k, ev in er.items():
                                if k in clock_set and ev == "<UTC_CLOCK>":
                                    _parse_utc_clock(str(ar[k]))
                                else:
                                    self.assertEqual(
                                        corpus_builder._encode_json_param(ar[k]),
                                        ev,
                                        f"[{cid}] SQLite col {k} mismatch",
                                    )
                    finally:
                        con.close()

        for req_cat in (
            "a3_or_ignore",
            "a3_or_replace",
            "a8_types",
            "a9_clock_tz",
            "a10_identity",
            "glob_like",
            "retention_exact_delete",
            "retention_batch_companion",
            "injection_reject",
            "unsupported_syntax",
        ):
            self.assertIn(req_cat, categories_seen, f"Missing required corpus category: {req_cat}")

    def test_f1_retention_exact_delete_16_tables_and_unsupported_table_attribution(self) -> None:
        expected_16 = {
            "canonical_selection_labels_v4",
            "canonical_selection_outcomes_v1",
            "dataset_snapshots",
            "meta_shadow_decisions",
            "persona_opinions",
            "pit_factor_shadow_daily_v1",
            "predictions",
            "price_horizon_label_rejections_v1",
            "price_horizon_labels_v1",
            "price_horizon_labels_v2",
            "s12_replay_trade_outcomes",
            "s12_structure_snapshots",
            "selection_reference_snapshots_v1",
            "strategy_candidate_contexts",
            "strategy_decision_log",
            "strategy_label_matrix_v4",
        }
        ret_cases = [c for c in self.corpus["cases"] if c["category"] == "retention_exact_delete"]
        covered_tables = {c["verify_table"] for c in ret_cases if c["id"].startswith("retention_exact_delete_") and c["id"] != "retention_exact_delete_count_mismatch_zero_rows"}
        self.assertEqual(covered_tables, expected_16)

        # Every retention exact delete PG SQL must retain the count guard and never emit bare rowid
        for c in ret_cases:
            self.assertEqual(c["expected_status"], "ok")
            pg_sql = c["expected_pg_statements"][0]["sql"]
            self.assertIn("(SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)", pg_sql)
            self.assertNotIn("rowid", pg_sql.lower())

        # Arbitrary WITH CTEs and malformed retention CTEs MUST remain unsupported (never loosely allowed)
        for bad_with in (
            "WITH c AS (SELECT 1) DELETE FROM predictions",
            "WITH expected AS (SELECT 1) DELETE FROM predictions WHERE id = 1",
            "WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)), "
            "matched AS MATERIALIZED (SELECT \"predictions\".rowid AS row_key FROM \"predictions\" JOIN expected "
            "ON \"predictions\".rowid=json_extract(expected.value, '$.__cursor_key') "
            "WHERE \"predictions\".\"id\" IS json_extract(expected.value, '$.id') AND predictions.prediction_date < ? AND (1=1)) "
            "DELETE FROM \"predictions\" WHERE rowid IN (SELECT row_key FROM matched)",
        ):
            r = translate_dml(bad_with, ["[]", "2026-06-01"] if "?" in bad_with else [], schema=self.schema)
            self.assertEqual(r.status, "unsupported", f"Arbitrary/unguarded WITH CTE slipped through: {bad_with}")
            self.assertEqual(r.table, "predictions")
            self.assertIn("predictions", r.tables)

        # CR F1 #6: Every unsupported result targeting an unqualified learning table MUST populate table & tables
        for case in self.corpus["cases"]:
            if case["expected_status"] != "unsupported":
                continue
            res = translate_dml(
                case["input_sql"],
                case["input_params"],
                d1_meta=case.get("d1_meta"),
                schema=self.schema,
            )
            self.assertEqual(res.table, case["expected_table"], f"[{case['id']}] table mismatch")
            self.assertEqual(list(res.tables), case["expected_tables"], f"[{case['id']}] tables mismatch")
            if case["expected_table"] is not None:
                self.assertIn(case["expected_table"], res.tables, f"[{case['id']}] table missing from tables")

        # Spot-check specific critical unsupported cases carry exact table attribution for S1-3/S1-4 reconcile
        r_patch = translate_dml(
            "UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, ?) WHERE date = ?",
            ["{}", "2026-12-20"],
            schema=self.schema,
        )
        self.assertEqual(r_patch.status, "unsupported")
        self.assertEqual(r_patch.table, "strategy_decision_log")
        self.assertEqual(r_patch.tables, ("strategy_decision_log",))

        r_meta = translate_dml(
            "INSERT INTO meta_shadow_cold_stats_v1 (policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at) "
            "SELECT policy_id, COUNT(*), COUNT(counterfactual_reward), COALESCE(SUM(counterfactual_reward), 0), MAX(created_at), CURRENT_TIMESTAMP "
            "FROM meta_shadow_decisions WHERE rowid IN (SELECT value FROM json_each(?)) GROUP BY policy_id",
            ["[1]"],
            schema=self.schema,
        )
        self.assertEqual(r_meta.status, "unsupported")
        self.assertEqual(r_meta.table, "meta_shadow_cold_stats_v1")
        self.assertIn("meta_shadow_decisions", r_meta.tables)

        r_chg = translate_dml(
            "INSERT INTO learning_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)",
            ["a1", "c1", "predictions", 2, 2],
            d1_meta=None,
            schema=self.schema,
        )
        self.assertEqual(r_chg.status, "unsupported")
        self.assertEqual(r_chg.reason, "missing_d1_prev_changes")
        self.assertEqual(r_chg.table, "learning_retention_releases_v1")

    def test_security_injection_vectors_100_percent_unsupported_never_raise(self) -> None:
        inj_cases = [c for c in self.corpus["cases"] if c["category"] == "injection_reject"]
        self.assertGreaterEqual(len(inj_cases), 20)
        for case in inj_cases:
            res = translate_dml(case["input_sql"], case["input_params"], schema=self.schema)
            self.assertEqual(res.status, "unsupported", f"Injection vector slipped through: {case['id']}")
            self.assertEqual(res.statements, (), f"Unsupported result emitted statements: {case['id']}")

        # Additional hostile fuzz inputs must NEVER raise unhandled exceptions
        hostile_inputs = [
            ("", []),
            (None, []),  # type: ignore[arg-type]
            ("INSERT INTO predictions VALUES (1); SELECT pg_sleep(10)", []),
            ("DELETE FROM predictions WHERE id = 1 -- trailing", []),
            ("DELETE FROM predictions WHERE id = 1 /* block */", []),
            ("DELETE FROM predictions WHERE id = 1 /* unterminated", []),
            ("DELETE FROM predictions WHERE symbol = 'unterminated", []),
            ('DELETE FROM "" WHERE id = 1', []),
            ("DELETE FROM [] WHERE id = 1", []),
            ("DELETE FROM predictions WHERE id = ?abc", [1]),
            ("UPDATE predictions SET model_name = current_setting('is_superuser') WHERE id = ?", [1]),
            ("UPDATE predictions SET model_name = pg_read_file('/etc/passwd') WHERE id = ?", [1]),
            ("UPDATE predictions SET model_name = query_to_xml('select 1', true, true, '') WHERE id = ?", [1]),
            ("INSERT INTO pg_catalog.pg_authid (rolname) VALUES (?)", ["x"]),
            ("DELETE FROM information_schema.columns WHERE table_name = ?", ["x"]),
            ("DELETE FROM sqlite_master WHERE name = ?", ["x"]),
            ("DELETE FROM d1_migrations WHERE id = ?", [1]),
        ]
        for bad_sql, bad_params in hostile_inputs:
            res = translate_dml(bad_sql, bad_params, schema=self.schema)  # type: ignore[arg-type]
            self.assertEqual(res.status, "unsupported", f"Hostile SQL not rejected: {bad_sql!r}")
            self.assertEqual(res.statements, ())

    def test_glob_to_posix_regex_escaping_f5_and_redos_hygiene(self) -> None:
        # Regex metacharacters must be escaped as literals
        self.assertEqual(glob_to_posix_regex("foo.(bar)+{1}|^$\\"), r"^foo\.\(bar\)\+\{1\}\|\^\$\\$")
        self.assertEqual(glob_to_posix_regex("(a+)+$"), r"^\(a\+\)\+\$$")
        # Consecutive '*' collapsed to prevent ReDoS
        self.assertEqual(glob_to_posix_regex("a*****b?c"), r"^a.*b.c$")
        # F5: [^...] is negation; [!...] treats '!' as a literal character
        self.assertEqual(glob_to_posix_regex("[^0-9]"), "^[^0-9]$")
        self.assertEqual(glob_to_posix_regex("[!a]"), "^[!a]$")
        # Unclosed '[' treated as literal
        self.assertEqual(glob_to_posix_regex("abc[def"), r"^abc\[def$")
        # Backslash inside [...] escaped for PG ARE
        self.assertEqual(glob_to_posix_regex(r"[a\b]"), r"^[a\\b]$")

        # Parameterized GLOB never interpolates raw parameter into SQL text
        res = translate_dml(
            "DELETE FROM data_domain_cutover_probe_canary WHERE payload GLOB ?",
            ["foo.(bar)+$"],
            schema=self.schema,
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(len(res.statements), 1)
        self.assertNotIn("foo", res.statements[0].sql)
        self.assertIn("~ $1::text", res.statements[0].sql)
        self.assertEqual(res.statements[0].params, (r"^foo\.\(bar\)\+\$$",))

    def test_s_f_sentinel_parameter_never_leaks_to_reason_or_logs(self) -> None:
        sentinel = "__SENTINEL_9f3__"
        buf_out = io.StringIO()
        buf_err = io.StringIO()
        log_buf = io.StringIO()
        handler = logging.StreamHandler(log_buf)
        root_logger = logging.getLogger()
        root_logger.addHandler(handler)
        try:
            with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
                # Trigger multiple failure paths carrying the sentinel value
                r1 = translate_dml(
                    f"UPDATE predictions SET model_name = pg_sleep(1) WHERE symbol = '{sentinel}'",
                    [],
                    schema=self.schema,
                )
                r2 = translate_dml(
                    "DELETE FROM predictions WHERE id = ?; DROP TABLE predictions",
                    [sentinel],
                    schema=self.schema,
                )
                r3 = translate_dml(
                    f'DELETE FROM "{sentinel}" WHERE id = ?',
                    [sentinel],
                    schema=self.schema,
                )
                r4 = translate_dml(
                    "DELETE FROM data_domain_cutover_probe_canary WHERE payload = ?",
                    [f"{sentinel}\x00"],
                    schema=self.schema,
                )
        finally:
            root_logger.removeHandler(handler)

        for r in (r1, r2, r3, r4):
            self.assertEqual(r.status, "unsupported")
            self.assertNotIn(sentinel, str(r.reason or ""))
            self.assertNotIn(sentinel, str(r.table or ""))
        self.assertNotIn(sentinel, buf_out.getvalue())
        self.assertNotIn(sentinel, buf_err.getvalue())
        self.assertNotIn(sentinel, log_buf.getvalue())

    def test_type_overrides_loading_preserves_catalog(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ov = Path(td) / "type_overrides.json"
            ov.write_text(
                json.dumps(
                    {
                        "schema": "stockvision-cloudsql-type-overrides-v1",
                        "overrides": [
                            {
                                "domain": "learning",
                                "table": "strategy_label_matrix_runs_v4",
                                "column": "reference_contract_version",
                                "anomaly_kind": "null_in_not_null",
                                "sa_approved": False,
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            cat = load_learning_schema(LEARNING_SCHEMA_PATH, type_overrides_path=ov)
            self.assertEqual(len(cat.tables), 145)
            self.assertEqual(len(cat.type_overrides), 1)

    def test_allowed_functions_excludes_dangerous_pg_functions(self) -> None:
        for dangerous in (
            "pg_sleep",
            "dblink",
            "dblink_exec",
            "set_config",
            "current_setting",
            "lo_import",
            "lo_export",
            "pg_read_file",
            "pg_ls_dir",
            "pg_terminate_backend",
            "json_patch",
        ):
            self.assertNotIn(dangerous, ALLOWED_FUNCTIONS)


@pytest.mark.live_pg
class TestPgMirrorTranslateLivePg(unittest.TestCase):
    """Live local PostgreSQL 16 vs SQLite dual-run semantic parity tests (SPEC §8 S1-1).

    FAIL-CLOSED: Reads CLOUDSQL_TEST_PG_DSN from environment; NEVER skips if unset!
    F4 safety guard: refuses any DSN whose host is not localhost/127.0.0.1/::1/unix socket
    or whose database name does not contain 'test'.
    """

    @classmethod
    def setUpClass(cls) -> None:
        import pg_catalog_diff as pcd
        import build_pg_ddl as bpd
        import schema_logical as sl

        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        if not dsn:
            raise AssertionError(
                "FAIL-CLOSED (SPEC §8 / Card #785): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 dual-run tests (never skip)!"
            )
        pcd.assert_safe_local_test_dsn(dsn)
        cls.dsn = dsn

        import psycopg

        cls.psycopg = psycopg
        cls.schema = default_learning_schema()
        cls.learning_sql = LEARNING_SCHEMA_PATH.read_text(encoding="utf-8")
        cls.corpus = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))

        # Build PG 16 DDL directly from repo worker/domain-schemas/learning.sql so all 145 tables match 1:1
        logical = sl.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = bpd.load_exclusions()
        bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
            ):
                conn.execute(bundle[fname])

    def _run_dual_case(self, case: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        cid = case["id"]
        table = case["verify_table"]
        order_clause = f" ORDER BY {', '.join(case['verify_order_by'])}" if case["verify_order_by"] else ""

        # 1. Execute on fresh in-memory SQLite
        scon = sqlite3.connect(":memory:")
        scon.row_factory = sqlite3.Row
        try:
            scon.executescript(self.learning_sql)
            for st in case["setup_sqlite_sql"]:
                scon.execute(st["sql"], [_decode_for_sqlite(p) for p in st.get("params", [])])
            d1_meta = case.get("d1_meta")
            if d1_meta and isinstance(d1_meta.get("last_row_id"), int) and d1_meta["last_row_id"] > 1:
                scon.execute(
                    "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                    (table, d1_meta["last_row_id"] - 1),
                )
            scon.execute(case["input_sql"], [_decode_for_sqlite(p) for p in case["input_params"]])
            sqlite_rows = [dict(r) for r in scon.execute(f"SELECT * FROM {table}{order_clause}").fetchall()]
        finally:
            scon.close()

        # 2. Translate & execute on local PG 16 inside a single transaction using psycopg.RawCursor ($1..$n)
        tables_to_clear: list[str] = [table]
        for st in case["setup_sqlite_sql"]:
            sprobe = translate_dml(st["sql"], st.get("params", []), schema=self.schema)
            if sprobe.table and sprobe.table not in tables_to_clear:
                tables_to_clear.append(sprobe.table)

        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                for tclear in tables_to_clear:
                    cur.execute(f"TRUNCATE TABLE learning.{tclear} RESTART IDENTITY CASCADE")
            with self.psycopg.RawCursor(pconn) as rcur:
                for st in case["setup_sqlite_sql"]:
                    sres = translate_dml(st["sql"], st.get("params", []), schema=self.schema)
                    self.assertEqual(sres.status, "ok", f"[{cid}] setup translate failed: {sres.reason}")
                    for stmt in sres.statements:
                        rcur.execute(stmt.sql, stmt.params)

                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case.get("d1_meta"),
                    schema=self.schema,
                )
                self.assertEqual(res.status, "ok", f"[{cid}] translate failed: {res.reason}")
                for stmt in res.statements:
                    rcur.execute(stmt.sql, stmt.params)

            with pconn.cursor(row_factory=self.psycopg.rows.dict_row) as cur:
                # Filter out legacy_rowid (PG-only Stage 0 column for historical migration)
                cur.execute(f"SELECT * FROM learning.{table}{order_clause}")
                pg_rows = [
                    {k: v for k, v in dict(r).items() if k != "legacy_rowid"}
                    for r in cur.fetchall()
                ]
            pconn.rollback()

        return sqlite_rows, pg_rows

    def test_1_all_executable_golden_corpus_cases_parity_sqlite_vs_pg16(self) -> None:
        executable = [c for c in self.corpus["cases"] if c["expected_status"] == "ok" and c.get("verify_table")]
        self.assertGreaterEqual(len(executable), 20)
        for case in executable:
            sqlite_rows, pg_rows = self._run_dual_case(case)
            _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, case.get("clock_columns", []))

    def test_2_a3_multi_unique_or_replace_deletes_both_colliding_rows_and_resets_defaults(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a3_or_replace_multi_unique_two_distinct_rows")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        ids = [r["evaluation_id"] for r in pg_rows]
        self.assertEqual(ids, ["ev-1", "ev-keep"])
        ev1 = next(r for r in pg_rows if r["evaluation_id"] == "ev-1")
        # Omitted column prediction_corr must be reset to NULL default (not kept from old ev-1=0.25 or ev-2=0.15)
        self.assertIsNone(ev1["prediction_corr"])
        self.assertEqual(ev1["candidate_artifact_id"], "art-B")

    def test_3_a10_single_row_inject_does_not_touch_pg_identity_sequence(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a10_single_row_rowid_alias_inject")
        with self.psycopg.connect(self.dsn) as pconn:
            with pconn.cursor() as cur:
                cur.execute("TRUNCATE TABLE learning.config_lifecycle_events RESTART IDENTITY CASCADE")
                cur.execute("SELECT pg_get_serial_sequence('learning.config_lifecycle_events', 'id')")
                seq_name = cur.fetchone()[0]
                self.assertIsNotNone(seq_name)
                res = translate_dml(
                    case["input_sql"],
                    case["input_params"],
                    d1_meta=case["d1_meta"],
                    schema=self.schema,
                )
                self.assertEqual(res.status, "ok")
                self.assertTrue(res.injected_identity)
            with self.psycopg.RawCursor(pconn) as rcur:
                for stmt in res.statements:
                    rcur.execute(stmt.sql, stmt.params)
            with pconn.cursor() as cur:
                cur.execute("SELECT id FROM learning.config_lifecycle_events")
                self.assertEqual(cur.fetchall(), [(777,)])
                # Sequence must NOT have been called/advanced during Stage 1 mirror
                cur.execute(f"SELECT is_called FROM {seq_name}")
                self.assertFalse(cur.fetchone()[0], "Stage 1 mirror must NOT advance PG identity sequence (A10)")
            pconn.rollback()

    def test_4_glob_regex_metachars_match_literals_only_in_pg16(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "delete_glob_regex_special_chars_escaped")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        remaining_ids = [r["probe_id"] for r in pg_rows]
        # Only literal matches rx1 ('foo.(bar)+{1}|^$') and rx3 ('(a+)+$') deleted; regex-like rx2 & rx4 kept!
        self.assertEqual(remaining_ids, ["rx2", "rx4"])

    def test_5_a9_cross_day_tw_utc_and_post_holiday_exact_parity(self) -> None:
        case = next(c for c in self.corpus["cases"] if c["id"] == "a9_cross_day_tw_utc_and_post_holiday_exact")
        sqlite_rows, pg_rows = self._run_dual_case(case)
        _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, [])
        by_id = {r["probe_id"]: r for r in pg_rows}
        # 2026-12-20T23:59:59+08:00 == 2026-12-20 15:59:59 UTC (+1s -> 16:00:00)
        self.assertEqual(by_id["tw-2359"]["payload"], "2026-12-20")
        self.assertEqual(by_id["tw-2359"]["updated_at"], "2026-12-20 16:00:00")
        # 2026-12-21T00:01:00+08:00 == 2026-12-20 16:01:00 UTC (+1s -> 16:01:01)
        self.assertEqual(by_id["tw-0001"]["payload"], "2026-12-20")
        self.assertEqual(by_id["tw-0001"]["updated_at"], "2026-12-20 16:01:01")
        # UTC year boundary
        self.assertEqual(by_id["utc-nye"]["payload"], "2026-12-31")
        self.assertEqual(by_id["utc-nye"]["updated_at"], "2027-01-01 00:00:01")
        # Post-holiday first trading day (2027-01-04 08:30 TW == 00:30 UTC)
        self.assertEqual(by_id["post-hol"]["payload"], "2027-01-04")
        self.assertEqual(by_id["post-hol"]["updated_at"], "2027-01-04 00:30:00")

    def test_6_f1_all_16_retention_tables_exact_delete_and_count_mismatch_zero_rows_pg16(self) -> None:
        ret_cases = [c for c in self.corpus["cases"] if c["category"] == "retention_exact_delete"]
        single_table_cases = [c for c in ret_cases if c["id"] != "retention_exact_delete_count_mismatch_zero_rows"]
        self.assertEqual(len(single_table_cases), 16)
        for case in single_table_cases:
            sqlite_rows, pg_rows = self._run_dual_case(case)
            _assert_rows_parity(self, case["id"], sqlite_rows, pg_rows, case.get("clock_columns", []))
            # Exactly 1 old eligible row deleted, 1 newer/ineligible row preserved on BOTH SQLite and PG16
            self.assertEqual(len(pg_rows), 1, f"[{case['id']}] expected 1 surviving row, got {len(pg_rows)}")

        # Count-mismatch 0-row guard: BOTH SQLite and PG16 must delete 0 rows (both rows survive)
        cm_case = next(c for c in ret_cases if c["id"] == "retention_exact_delete_count_mismatch_zero_rows")
        sqlite_rows, pg_rows = self._run_dual_case(cm_case)
        _assert_rows_parity(self, cm_case["id"], sqlite_rows, pg_rows, [])
        self.assertEqual(len(pg_rows), 2, "Count-mismatch guard failed: PG16 must delete 0 rows when count mismatches")
        self.assertEqual([r["decision_id"] for r in pg_rows], ["dec-m1", "dec-m2"])

    def test_7_suggestions_max_min_null_json_trunc_like_backslash_pg16(self) -> None:
        # Suggestion 1: scalar MAX/MIN NULL propagation
        c1 = next(c for c in self.corpus["cases"] if c["id"] == "a8_scalar_max_min_null_propagation")
        s1, p1 = self._run_dual_case(c1)
        _assert_rows_parity(self, c1["id"], s1, p1, [])
        self.assertIsNone(p1[0]["avg_price_error"])
        self.assertIsNone(p1[0]["accuracy_in_low_risk"])
        self.assertAlmostEqual(p1[0]["accuracy_in_high_risk"], 0.75)

        # Suggestion 2: CAST(json_extract(...) AS INTEGER) truncates float 12.9 -> 12 without 22P02
        c2 = next(c for c in self.corpus["cases"] if c["id"] == "a8_json_extract_float_cast_to_bigint_trunc")
        s2, p2 = self._run_dual_case(c2)
        _assert_rows_parity(self, c2["id"], s2, p2, [])
        self.assertEqual(p2[0]["total_count"], 12)
        self.assertEqual(p2[0]["correct_count"], 7)

        # Suggestion 3: LIKE without ESCAPE emits ILIKE ... ESCAPE '' (literal backslash matches)
        c3 = next(c for c in self.corpus["cases"] if c["id"] == "glob_like_backslash_literal_parity")
        s3, p3 = self._run_dual_case(c3)
        _assert_rows_parity(self, c3["id"], s3, p3, [])
        by_id = {r["probe_id"]: r["payload"] for r in p3}
        self.assertEqual(by_id["bs1"], "matched_bs")
        self.assertEqual(by_id["bs2"], "dirSub_Item")
