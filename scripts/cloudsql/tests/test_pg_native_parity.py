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

from pg_native_parity import PARITY_RULES, compare_result_sets  # noqa: E402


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
            [(decimal.Decimal("1"), 1.25, None, '{"a": 1, "b": 2}', "2026-12-25 01:02:03")],
            clock_columns=("ts",),
            json_columns=("payload",),
        )
        self.assertTrue(rep.ok, rep.to_dict())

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


if __name__ == "__main__":
    unittest.main()
