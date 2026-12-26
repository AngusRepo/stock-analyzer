#!/usr/bin/env python3
"""Unit & mutation tests for Card #953 (P0, Deliverable 4): SQLite vs PG16 parity tool."""
from __future__ import annotations

import datetime as dt
import decimal
import sys
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from pg_native_parity import (  # noqa: E402
    DualDbParityRunner,
    PARITY_RULES,
    PARITY_TEST_DB_PREFIX,
    ParityCase,
    UnsafeParityDatabaseError,
    assert_safe_local_test_dsn,
    assert_safe_parity_test_database,
    bootstrap_domain_schemas_for_parity,
    compare_result_sets,
    compute_dual_sql_sha,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)


class TestPgNativeParityRules(unittest.TestCase):
    def test_rules_document_all_required_dimensions(self) -> None:
        for key in (
            "schema",
            "row_count",
            "null_and_types",
            "floats",
            "timestamps_and_dates",
            "ordering",
            "json",
            "financial_redaction",
        ):
            self.assertIn(key, PARITY_RULES)
            self.assertTrue(PARITY_RULES[key].strip())

    def test_exact_match_passes(self) -> None:
        rep = compare_result_sets(
            "exact_ok",
            ["id", "val", "flag", "payload", "ts"],
            [(1, 1.25, None, '{"b":2,"a":1}', "2026-12-25 01:02:03")],
            ["id", "val", "flag", "payload", "ts"],
            [(1, 1.25, None, '{"a": 1, "b": 2}', "2026-12-25 01:02:03")],
            clock_columns=("ts",),
            json_columns=("payload",),
        )
        self.assertTrue(rep.ok, rep.to_dict())

    def test_f4_strict_decimal_int_float_empty_write_verify_and_tie_warning(self) -> None:
        # 1. Decimal vs int FAILS (forces explicit ::bigint in PG SQL!)
        rep_dec_int = compare_result_sets("dec_vs_int", ["s"], [(3,)], ["s"], [(decimal.Decimal("3"),)])
        self.assertFalse(rep_dec_int.ok)
        self.assertEqual(rep_dec_int.diffs[0].diff_code, "decimal_type_mismatch")

        # 2. Decimal vs float FAILS (forces explicit ::double precision in PG SQL!)
        rep_dec_flt = compare_result_sets("dec_vs_flt", ["a"], [(0.3333,)], ["a"], [(decimal.Decimal("0.3333"),)])
        self.assertFalse(rep_dec_flt.ok)
        self.assertEqual(rep_dec_flt.diffs[0].diff_code, "decimal_type_mismatch")

        # 3. int vs float FAILS!
        rep_int_flt = compare_result_sets("int_vs_flt", ["x"], [(3,)], ["x"], [(3.0,)])
        self.assertFalse(rep_int_flt.ok)
        self.assertEqual(rep_int_flt.diffs[0].diff_code, "numeric_type_mismatch")

        # 4. Both sides 0 rows FAILS unless allow_empty=True!
        rep_empty = compare_result_sets("empty_fail", ["x"], [], ["x"], [])
        self.assertFalse(rep_empty.ok)
        self.assertEqual(rep_empty.diffs[0].diff_code, "empty_result_set_not_allowed")

        rep_empty_ok = compare_result_sets("empty_ok", ["x"], [], ["x"], [], allow_empty=True)
        self.assertTrue(rep_empty_ok.ok)

        # 5. Write parity case without verify_* SQL FAILS!
        import sqlite3
        scon = sqlite3.connect(":memory:")
        scon.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")

        class _StubRunner(DualDbParityRunner):
            def _run_pg(self, sql, params):
                return [], [], 1

        runner = _StubRunner(scon, None)
        rep_no_verify = runner.run_case(
            ParityCase(
                case_id="w_no_verify",
                domain="execution",
                direction="write",
                d1_sql="INSERT INTO t VALUES (1)",
                pg_sql="INSERT INTO execution.t VALUES (1)",
            )
        )
        self.assertFalse(rep_no_verify.ok)
        self.assertEqual(rep_no_verify.diffs[0].diff_code, "write_missing_verify_sql")
        scon.close()

        # 6. Suggestion 2: ordered=True emits warning when consecutive rows tie on sort key
        rep_tie = compare_result_sets(
            "tie_warn",
            ["run_date", "id"],
            [("2026-12-25", 1), ("2026-12-25", 2)],
            ["run_date", "id"],
            [("2026-12-25", 1), ("2026-12-25", 2)],
            ordered=True,
            order_by_columns=("run_date",),
        )
        self.assertTrue(rep_tie.ok)
        self.assertIn("ordered_tie_on_sort_key:run_date", rep_tie.warnings)

        # 7. SPEC concurrency rule #7: SHA lockfile verifies exact (d1_sql, pg_sql) pairs
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            lp = Path(td) / "sha_lock.json"
            pairs = {"s1": ("SELECT 1", "SELECT 1")}
            write_parity_sha_lockfile(lp, pairs)
            self.assertEqual(verify_parity_sha_lockfile(lp, pairs), [])
            self.assertEqual(
                verify_parity_sha_lockfile(lp, {"s1": ("SELECT 1", "SELECT 2")}),
                ["sha_drift:s1"],
            )
            self.assertEqual(len(compute_dual_sql_sha("SELECT 1", "SELECT 1")), 64)

    def test_mutation_column_schema_and_row_count_fail_red(self) -> None:
        rep_col = compare_result_sets("mut_col", ["a"], [(1,)], ["b"], [(1,)])
        self.assertFalse(rep_col.ok)
        self.assertEqual(rep_col.diffs[0].diff_code, "column_schema_mismatch")

        rep_cnt = compare_result_sets("mut_cnt", ["a"], [(1,)], ["a"], [(1,), (2,)])
        self.assertFalse(rep_cnt.ok)
        self.assertEqual(rep_cnt.diffs[0].diff_code, "row_count_mismatch")

    def test_mutation_null_vs_empty_and_zero_fail_red(self) -> None:
        for pg_val in ("", 0, False):
            rep = compare_result_sets("mut_null", ["x"], [(None,)], ["x"], [(pg_val,)])
            self.assertFalse(rep.ok)
            self.assertEqual(rep.diffs[0].diff_code, "null_mismatch")

    def test_mutation_float_drift_and_nan_inf_fail_red(self) -> None:
        # Even small 1e-6 float drift MUST fail red (no loose tolerance hiding drift!)
        rep = compare_result_sets("mut_float", ["x"], [(1.0,)], ["x"], [(1.000001,)])
        self.assertFalse(rep.ok)
        self.assertEqual(rep.diffs[0].diff_code, "float_mismatch")

        # NaN vs None / 0.0 must fail red
        rep_nan = compare_result_sets("mut_nan", ["x"], [(float("nan"),)], ["x"], [(None,)])
        self.assertFalse(rep_nan.ok)
        self.assertEqual(rep_nan.diffs[0].diff_code, "null_mismatch")

        rep_nan2 = compare_result_sets("mut_nan2", ["x"], [(float("nan"),)], ["x"], [(0.0,)])
        self.assertFalse(rep_nan2.ok)
        self.assertEqual(rep_nan2.diffs[0].diff_code, "float_nan_mismatch")

        # +Inf vs -Inf must fail red
        rep_inf = compare_result_sets("mut_inf", ["x"], [(float("inf"),)], ["x"], [(float("-inf"),)])
        self.assertFalse(rep_inf.ok)
        self.assertEqual(rep_inf.diffs[0].diff_code, "float_inf_mismatch")

    def test_mutation_timestamp_format_tz_and_skew_fail_red(self) -> None:
        # Skew > 2s fails red
        rep_skew = compare_result_sets(
            "mut_skew",
            ["ts"],
            [("2026-12-25 01:02:03",)],
            ["ts"],
            [("2026-12-25 01:02:09",)],
            clock_columns=("ts",),
        )
        self.assertFalse(rep_skew.ok)
        self.assertEqual(rep_skew.diffs[0].diff_code, "timestamp_skew_mismatch")

        # Format mismatch fails red (sqlite sec vs ISO Z)
        rep_fmt = compare_result_sets(
            "mut_fmt",
            ["ts"],
            [("2026-12-25 01:02:03",)],
            ["ts"],
            [("2026-12-25T01:02:03.000Z",)],
            clock_columns=("ts",),
        )
        self.assertFalse(rep_fmt.ok)
        self.assertEqual(rep_fmt.diffs[0].diff_code, "timestamp_format_mismatch")

        # Naive PG datetime fails red
        rep_naive = compare_result_sets(
            "mut_naive",
            ["ts"],
            [("2026-12-25 01:02:03",)],
            ["ts"],
            [(dt.datetime(2026, 12, 25, 1, 2, 3),)],
        )
        self.assertFalse(rep_naive.ok)
        self.assertEqual(rep_naive.diffs[0].diff_code, "timestamp_naive_pg")

    def test_mutation_row_order_swap_fails_red_when_ordered(self) -> None:
        rep = compare_result_sets("mut_order", ["id"], [(1,), (2,)], ["id"], [(2,), (1,)], ordered=True)
        self.assertFalse(rep.ok)
        self.assertEqual(rep.diffs[0].diff_code, "int_mismatch")

        rep_unord = compare_result_sets("unord_ok", ["id"], [(1,), (2,)], ["id"], [(2,), (1,)], ordered=False)
        self.assertTrue(rep_unord.ok)
        self.assertIn("unordered_comparison_no_order_by", rep_unord.warnings)

    def test_mutation_json_diff_and_array_order_fail_red(self) -> None:
        rep_arr = compare_result_sets(
            "mut_json_arr",
            ["j"],
            [('{"xs":[1,2]}',)],
            ["j"],
            [('{"xs":[2,1]}',)],
            json_columns=("j",),
        )
        self.assertFalse(rep_arr.ok)
        self.assertEqual(rep_arr.diffs[0].diff_code, "json_mismatch")

        # bool vs int inside JSON must fail red
        rep_bool = compare_result_sets(
            "mut_json_bool",
            ["j"],
            [('{"ok":true}',)],
            ["j"],
            [('{"ok":1}',)],
            json_columns=("j",),
        )
        self.assertFalse(rep_bool.ok)
        self.assertEqual(rep_bool.diffs[0].diff_code, "json_mismatch")

    def test_financial_redaction_never_prints_amounts_or_values(self) -> None:
        rep = compare_result_sets(
            "fin_redact",
            ["limit_price", "symbol"],
            [(987.65, "2330")],
            ["limit_price", "symbol"],
            [(999.99, "2330")],
            redact_values=True,
        )
        self.assertFalse(rep.ok)
        self.assertTrue(rep.redacted)
        serialized = str(rep.to_dict())
        self.assertNotIn("987.65", serialized)
        self.assertNotIn("999.99", serialized)
        self.assertIn("limit_price", serialized)
        self.assertIn("float_mismatch", serialized)

    def test_f6_null_ordering_mismatch_fails_red(self) -> None:
        # SQLite DESC puts NULL last; unfixed PG DESC puts NULL first -> must fail red
        rep = compare_result_sets(
            "null_order_desc",
            ["id", "created_at"],
            [(2, "2026-12-25 01:00:00"), (1, None)],
            ["id", "created_at"],
            [(1, None), (2, "2026-12-25 01:00:00")],
            clock_columns=("created_at",),
        )
        self.assertFalse(rep.ok)
        self.assertGreaterEqual(len(rep.diffs), 1)
        # Matching NULLS LAST order passes green
        rep_ok = compare_result_sets(
            "null_order_desc_fixed",
            ["id", "created_at"],
            [(2, "2026-12-25 01:00:00"), (1, None)],
            ["id", "created_at"],
            [(2, "2026-12-25 01:00:00"), (1, None)],
            clock_columns=("created_at",),
        )
        self.assertTrue(rep_ok.ok)

    def test_r8_f2_safe_test_dsn_and_no_bypass_guard(self) -> None:
        import inspect

        # 1. Valid local sv_test_* DSNs pass
        self.assertEqual(
            assert_safe_local_test_dsn("postgresql://postgres@127.0.0.1:55482/sv_test_p0_parity"),
            "sv_test_p0_parity",
        )
        self.assertEqual(
            assert_safe_local_test_dsn("host=localhost port=55482 user=postgres dbname=sv_test_unit_1"),
            "sv_test_unit_1",
        )

        # 2. Non-test DB names on localhost MUST fail closed (Cloud SQL proxy runs on localhost!)
        for bad_dsn in (
            "",
            "postgresql://postgres@127.0.0.1:5432/postgres",
            "postgresql://postgres@127.0.0.1:5432/stockvision",
            "postgresql://postgres@localhost:5432/stockvision_p0_test",
            "postgresql://postgres@127.0.0.1:5432/test",
            "postgresql://postgres@127.0.0.1:5432/sv_test_",
            "postgresql://postgres@127.0.0.1:5432/SV_TEST_UPPER",
            "postgresql://postgres@10.0.0.5:5432/sv_test_remote",
            "postgresql://postgres@cloudsql.example.invalid:5432/sv_test_remote",
        ):
            with self.assertRaises(UnsafeParityDatabaseError, msg=f"must refuse {bad_dsn!r}"):
                assert_safe_local_test_dsn(bad_dsn)

        # 3. Rule 3: NO skip/force/bypass parameters exist on guard or bootstrap helpers
        self.assertEqual(list(inspect.signature(assert_safe_local_test_dsn).parameters.keys()), ["dsn"])
        self.assertEqual(list(inspect.signature(assert_safe_parity_test_database).parameters.keys()), ["pg_conn"])
        self.assertEqual(
            list(inspect.signature(bootstrap_domain_schemas_for_parity).parameters.keys()),
            ["domain", "pg_conn", "repo_root"],
        )
        self.assertEqual(PARITY_TEST_DB_PREFIX, "sv_test_")


if __name__ == "__main__":
    unittest.main()
