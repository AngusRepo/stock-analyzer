#!/usr/bin/env python3
"""Unit & mutation tests for tools/cloudsql/pg_rules_lint.py (Card #979)."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
TOOLS_CLOUDSQL_DIR = REPO_ROOT / "tools" / "cloudsql"
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"

for _p in (str(TOOLS_CLOUDSQL_DIR), str(CLOUDSQL_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import inventory_all_sql as inv  # noqa: E402
import pg_rules_lint as lint  # noqa: E402


OLD_PG_P7_COHORT_SQL = """
WITH e AS (
  SELECT prediction_date AS date, verification_label_end_date AS end_date, actual_return_pct AS r,
    forecast_data::jsonb #>> '{ensemble_v2,r33,role}' AS role,
    NULLIF(forecast_data::jsonb #>> '{ensemble_v2,forecast_return_5bar}','')::float8 AS eh,
    NULLIF(forecast_data::jsonb #>> '{ensemble_v2,signal_policy,round_trip_cost}','')::float8 AS cost,
    forecast_data::jsonb #>> '{ensemble_v2,artifact_id}' AS artifact_id,
    ROW_NUMBER() OVER (PARTITION BY prediction_date, stock_id ORDER BY generated_at DESC NULLS LAST, id DESC) AS n
  FROM learning.predictions
  WHERE model_name = 'ensemble'
    AND forecast_data::jsonb #>> '{ensemble_v2,semantic_version}' = 'r33-roster-isotonic-v1'
    AND forecast_data::jsonb #>> '{ensemble_v2,target_semantic_version}' = 'five_session_relative_pool_decimal'
    AND forecast_data::jsonb #>> '{ensemble_v2,signal_policy,schema_version}' = 'r33-ehat-round-trip-cost-signal-v1'
    AND (forecast_data::jsonb #>> '{ensemble_v2,forecast_horizon_bars}')::int = 5
)
SELECT date, MAX(end_date) AS end_date FROM e WHERE n = 1 AND role = 'pool' GROUP BY date
"""

SINGLE_PARSE_PG_P7_SQL = """
WITH valid_rows AS MATERIALIZED (
  SELECT id, stock_id, generated_at, prediction_date, verification_label_end_date, actual_return_pct, forecast_data
  FROM learning.predictions
  WHERE model_name = 'ensemble'
    AND position('r33-roster-isotonic-v1' in forecast_data) > 0
    AND forecast_data IS JSON OBJECT
), src AS MATERIALIZED (
  SELECT id, stock_id, generated_at, prediction_date, verification_label_end_date, actual_return_pct,
         ((forecast_data::json)->'ensemble_v2')::jsonb AS v
  FROM valid_rows
)
SELECT prediction_date, v #>> '{r33,role}' AS role, v #>> '{artifact_id}' AS artifact_id
FROM src
WHERE v IS NOT NULL AND (v->'semantic_version') = '"r33-roster-isotonic-v1"'::jsonb
"""


class TestPgRulesLint(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tbd, cls.dbt = inv.load_all_domain_tables(REPO_ROOT)

    def test_pg001_mutation_catches_old_8x_p7_pg_query_red(self) -> None:
        findings = lint.lint_sql_statement(
            sql=OLD_PG_P7_COHORT_SQL,
            rel_path="worker/src/lib/riskChecks/p7Streak.ts",
            function="P7_R33_COHORT_PG_SQL",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        pg001 = [f for f in findings if f.rule == "PG001"]
        self.assertEqual(len(pg001), 1)
        self.assertEqual(pg001[0].column, "forecast_data")
        self.assertEqual(pg001[0].parse_count, 8)
        self.assertEqual(pg001[0].dialect, "pg")
        self.assertEqual(pg001[0].severity, "error")

    def test_pg001_passes_clean_single_parse_materialized_pg_query(self) -> None:
        findings = lint.lint_sql_statement(
            sql=SINGLE_PARSE_PG_P7_SQL,
            rel_path="worker/src/lib/riskChecks/p7Streak.ts",
            function="P7_R33_COHORT_PG_SQL",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertEqual(findings, [])

    def test_pg001_detects_sqlite_json_extract_and_arrow_operators(self) -> None:
        d1_arrow = (
            "SELECT a.payload_json -> '$.model_order', a.payload_json -> '$.payload_checksum' "
            "FROM active8_ensemble_artifacts_v1 a WHERE a.artifact_id = ?"
        )
        f_arrow = lint.lint_sql_statement(
            sql=d1_arrow,
            rel_path="worker/src/lib/alphaModelRoster.ts",
            function="publishedAlphaModelOrderProjected",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertEqual(len(f_arrow), 1)
        self.assertEqual(f_arrow[0].column, "payload_json")
        self.assertEqual(f_arrow[0].parse_count, 2)

        d1_fn = (
            "SELECT json_extract(p.forecast_data, '$.a'), json_extract(forecast_data, '$.b') "
            "FROM predictions p WHERE p.id = ?"
        )
        f_fn = lint.lint_sql_statement(
            sql=d1_fn,
            rel_path="worker/src/lib/example.ts",
            function="example",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertEqual(len(f_fn), 1)
        self.assertEqual(f_fn[0].column, "forecast_data")
        self.assertEqual(f_fn[0].parse_count, 2)

    def test_pg001_ignores_sql_keywords_and_param_casts(self) -> None:
        sql = (
            "SELECT json_extract(CASE WHEN a = 1 THEN payload_json ELSE '{}' END, '$.x'), "
            "json_extract(CASE WHEN a = 2 THEN other_json ELSE '{}' END, '$.y') "
            "FROM learning.predictions WHERE id = $1 AND meta = $2::text::jsonb AND extra = $3::text::jsonb"
        )
        counts = lint.count_json_column_parses(sql)
        self.assertNotIn("case", counts)
        self.assertNotIn("text", counts)

    def test_pg002_catches_sqlite_syntax_leak_in_pg_sql(self) -> None:
        bad_pg = (
            "SELECT id FROM learning.predictions INDEXED BY idx_pred_stock "
            "WHERE julianday(created_at) <= julianday($1)"
        )
        findings = lint.lint_sql_statement(
            sql=bad_pg,
            rel_path="worker/src/lib/example.ts",
            function="badPg",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
            rules={"PG002"},
        )
        msgs = [f.message for f in findings]
        self.assertTrue(any("INDEXED BY" in m for m in msgs))
        self.assertTrue(any("unqualified julianday()" in m for m in msgs))

    def test_pg003_catches_advisory_lock_without_lock_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            f = root / "bad_lock.py"
            f.write_text(
                "LOCK_SQL = \"SELECT pg_advisory_xact_lock(hashtextextended('learning:x:' || $1::text, 0))\"\n",
                encoding="utf-8",
            )
            findings = lint.lint_file(
                f,
                root,
                tables_by_domain=self.tbd,
                domains_by_table=self.dbt,
                dialect_filter="pg",
                rules={"PG003"},
            )
            self.assertEqual(len(findings), 1)
            self.assertEqual(findings[0].rule, "PG003")

            f_ok = root / "good_lock.py"
            f_ok.write_text(
                "LOCK_TIMEOUT = \"SET LOCAL lock_timeout = '5s'\"\n"
                "LOCK_SQL = \"SELECT pg_advisory_xact_lock(hashtextextended('learning:x:' || $1::text, 0))\"\n",
                encoding="utf-8",
            )
            findings_ok = lint.lint_file(
                f_ok,
                root,
                tables_by_domain=self.tbd,
                domains_by_table=self.dbt,
                dialect_filter="pg",
                rules={"PG003"},
            )
            self.assertEqual(findings_ok, [])

    def test_p7_streak_d1_old_detected_and_new_pg_zero_hits(self) -> None:
        report_d1 = lint.scan_repo(
            REPO_ROOT,
            explicit_paths=["worker/src/lib/riskChecks/p7Streak.ts"],
            dialect_filter="d1",
            rules={"PG001"},
        )
        self.assertGreaterEqual(len(report_d1["predictions_forecast_data_hits"]), 2)
        counts = sorted(h["parse_count"] for h in report_d1["predictions_forecast_data_hits"])
        self.assertIn(8, counts)  # P7_R33_COHORT_SQL (4 + 4 via R33_FAMILY expansion)
        self.assertIn(6, counts)  # P7_POOL_COVERAGE_SQL (2 + 4 via R33_FAMILY expansion)

        report_pg = lint.scan_repo(
            REPO_ROOT,
            explicit_paths=["worker/src/lib/riskChecks/p7Streak.ts"],
            dialect_filter="pg",
        )
        self.assertEqual(report_pg["findings"], [])

    def test_pg004_to_pg010_spec_shared_rules_catch_mutations(self) -> None:
        # PG004: json_patch -> shallow ||
        f4 = lint.lint_dual_sql_pair(
            statement_key="learning:write:test004",
            d1_sql="UPDATE t SET meta = json_patch(meta, ?) WHERE id = ?",
            pg_sql="UPDATE learning.t SET meta = (meta::jsonb || $1::text::jsonb)::text WHERE id = $2",
            rel_path="worker/src/lib/x.ts",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertTrue(any(f.rule == "PG004" for f in f4), f4)

        # PG005: last_row_id without RETURNING
        f5 = lint.lint_dual_sql_pair(
            statement_key="learning:write:test005",
            d1_sql="INSERT INTO predictions(stock_id) VALUES(?)",
            pg_sql="INSERT INTO learning.predictions(stock_id) VALUES($1)",
            rel_path="worker/src/lib/x.ts",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
            caller_uses_last_row_id=True,
        )
        self.assertTrue(any(f.rule == "PG005" for f in f5), f5)

        # PG006: LIMIT without unique tie-breaker
        f6 = lint.lint_dual_sql_pair(
            statement_key="learning:read:test006",
            d1_sql="SELECT status FROM predictions ORDER BY created_at DESC LIMIT 1",
            pg_sql="SELECT status FROM learning.predictions ORDER BY created_at DESC LIMIT 1",
            rel_path="worker/src/lib/x.ts",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertTrue(any(f.rule == "PG006" for f in f6), f6)

        # PG007: MAX(a,b) -> GREATEST(a,b)
        f7 = lint.lint_dual_sql_pair(
            statement_key="learning:write:test007",
            d1_sql="UPDATE legs SET filled_shares = MAX(filled_shares, ?) WHERE leg_id = ?",
            pg_sql="UPDATE execution.legs SET filled_shares = GREATEST(filled_shares, $1) WHERE leg_id = $2",
            rel_path="ml-controller/services/x.py",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertTrue(any(f.rule == "PG007" for f in f7), f7)

        # PG008: julianday(x, '-1 day') truncated via sqlite_datetime
        f8 = lint.lint_dual_sql_pair(
            statement_key="learning:read:test008",
            d1_sql="SELECT id FROM active8_ensemble_artifacts_v1 WHERE julianday(created_at) <= julianday(?, '-1 day')",
            pg_sql="SELECT id FROM learning.active8_ensemble_artifacts_v1 WHERE sv_compat.sqlite_datetime(created_at) <= sv_compat.sqlite_datetime($1)",
            rel_path="ml-controller/services/x.py",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertTrue(any(f.rule == "PG008" for f in f8), f8)

        # PG010: local-only SQLite table translated to PG
        f10 = lint.lint_dual_sql_pair(
            statement_key="local:read:test010",
            d1_sql="SELECT v FROM _native_private_kv WHERE k = ?",
            pg_sql="SELECT v FROM learning._native_private_kv WHERE k = $1",
            rel_path="ml-controller/services/paired_native_session.py",
            function="fn",
            tables_by_domain=self.tbd,
            domains_by_table=self.dbt,
        )
        self.assertTrue(any(f.rule == "PG010" for f in f10), f10)

    def test_pg009_and_exemptions_forbid_whole_file_exempt(self) -> None:
        # Live repo sql_write_locks.json passes PG009
        self.assertEqual(lint.lint_write_locks_symmetry(REPO_ROOT), [])

        # Whole-file exemption ('*' or missing statement_key) MUST fail closed
        with tempfile.TemporaryDirectory() as td:
            bad = Path(td) / "bad_exempt.json"
            bad.write_text(
                '{"schema_version":"stockvision-pg-rules-exempt-v1","exemptions":[{"rule":"PG006","statement_key":"*","reason":"nope"}]}',
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                lint.load_exemptions(bad)

            good = Path(td) / "good_exempt.json"
            good.write_text(
                '{"schema_version":"stockvision-pg-rules-exempt-v1","exemptions":[{"rule":"PG006","statement_key":"learning:read:test006","reason":"tested"}]}',
                encoding="utf-8",
            )
            ex = lint.load_exemptions(good)
            f6_ex = lint.lint_dual_sql_pair(
                statement_key="learning:read:test006",
                d1_sql="SELECT status FROM predictions ORDER BY created_at DESC LIMIT 1",
                pg_sql="SELECT status FROM learning.predictions ORDER BY created_at DESC LIMIT 1",
                rel_path="worker/src/lib/x.ts",
                function="fn",
                tables_by_domain=self.tbd,
                domains_by_table=self.dbt,
                exemptions=ex,
            )
            self.assertEqual(f6_ex, [])


if __name__ == "__main__":
    unittest.main()
