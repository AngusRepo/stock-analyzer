#!/usr/bin/env python3
"""Card #895 (PR-A, #773 follow-up): Offline Unit, Mutation, Export & Optional Local-Parity Tests.

All committed tests use 100% synthetic fixture data (ZERO FinLab raw rows committed; public repo).
Local-cache parity test skips cleanly when the local FinLab feather file is absent (e.g. GitHub CI).
"""
from __future__ import annotations

import ast
import datetime as dt
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from typing import Any
from unittest import mock

INDUSTRY_PIT_DIR = Path(__file__).resolve().parents[1]
if str(INDUSTRY_PIT_DIR) not in sys.path:
    sys.path.insert(0, str(INDUSTRY_PIT_DIR))

import export_parquet as exp  # noqa: E402
import loader as ldr  # noqa: E402
import rebuild as rb  # noqa: E402

SYNTH_URL = "https://example.invalid/reclass/notice-001"
SYNTH_SOURCE_SHA = "a" * 64


def _snap(symbol: str, market: str, category: str) -> dict[str, Any]:
    return {
        "stock_id": symbol,
        "source_kind": "snapshot",
        "market": market,
        "category": category,
        "old_category": "",
        "announced_on": None,
        "effective_on": None,
        "source_url": "security_categories",
    }


def _chg(
    symbol: str,
    market: str,
    old_category: str,
    category: str,
    announced_on: str,
    effective_on: str,
    source_url: str = SYNTH_URL,
) -> dict[str, Any]:
    return {
        "stock_id": symbol,
        "source_kind": "official_change",
        "market": market,
        "category": category,
        "old_category": old_category,
        "announced_on": announced_on,
        "effective_on": effective_on,
        "source_url": source_url,
    }


def _load_mutated_rebuild(target: str, replacement: str) -> Any:
    """Create a temporary mutated copy of `rebuild.py` and load it as an isolated module."""
    src_path = INDUSTRY_PIT_DIR / "rebuild.py"
    src = src_path.read_text(encoding="utf-8")
    count = src.count(target)
    if count != 1:
        raise AssertionError(f"Mutation target matched {count} times (expected 1): {target!r}")
    mutated_src = src.replace(target, replacement, 1)

    with tempfile.TemporaryDirectory() as tmpdir:
        mut_path = Path(tmpdir) / "rebuild_mutated.py"
        mut_path.write_text(mutated_src, encoding="utf-8")
        spec = importlib.util.spec_from_file_location("rebuild_mutated", mut_path)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        sys.modules["rebuild_mutated"] = mod
        try:
            spec.loader.exec_module(mod)
        finally:
            sys.modules.pop("rebuild_mutated", None)
        return mod


class TestIndustryPitRules(unittest.TestCase):
    """SPEC §3 Rules 1–9 + SPEC §4/§6 structural invariants (synthetic fixtures only)."""

    def test_rule_1_market_filter_excludes_etf_and_other_securities(self) -> None:
        records = [
            _snap("9011", "sii", "水泥工業"),
            _snap("9012", "otc", "食品工業"),
            _snap("9013", "rotc", "鋼鐵工業"),
            _snap("9014", "pub", "化學工業"),
            _snap("0091", "etf", "domestic_etf"),
            _snap("0092", "other_securities", "其他證券"),
        ]
        res = rb.rebuild_industry_pit(records, {"9011", "9012", "9013", "9014"}, source_sha256=SYNTH_SOURCE_SHA)
        symbols = [r.symbol for r in res.intervals]
        self.assertEqual(symbols, ["9011", "9012", "9013", "9014"])

        with self.assertRaises(rb.IndustryPitValidationError):
            rb.rebuild_industry_pit(
                [{"stock_id": "9011", "source_kind": "bogus", "market": "sii", "category": "水泥工業"}],
                {"9011"},
            )

    def test_rule_2_normalization_and_allowlist_fail_closed(self) -> None:
        # Every alias maps into ALLOWED_INDUSTRIES
        for raw, expected in rb.CATEGORY_NORMALIZATION_MAP.items():
            self.assertEqual(rb.normalize_industry(raw), expected)
            self.assertIn(expected, rb.ALLOWED_INDUSTRIES)

        records = [
            _snap("9001", "sii", "其他業"),
            _snap("9002", "otc", "半導體"),
            _snap("9003", "rotc", "金融業"),
            _snap("9004", "sii", "觀光事業"),
            _snap("9005", "otc", "生技醫療"),
            _snap("9006", "otc", "文化創意"),
            _snap("9007", "rotc", "電子商務"),
        ]
        res = rb.rebuild_industry_pit(
            records,
            {"9001", "9002", "9003", "9004", "9005", "9006", "9007"},
            source_sha256=SYNTH_SOURCE_SHA,
        )
        by_sym = {r.symbol: r.industry for r in res.intervals}
        self.assertEqual(
            by_sym,
            {
                "9001": "其他",
                "9002": "半導體業",
                "9003": "金融保險業",
                "9004": "觀光餐旅",
                "9005": "生技醫療業",
                "9006": "文化創意業",
                "9007": "電子商務業",
            },
        )

        # Unknown category MUST fail closed in snapshot and official_change
        with self.assertRaises(rb.UnknownIndustryError):
            rb.rebuild_industry_pit([_snap("9099", "sii", "太空採礦業")], {"9099"})
        with self.assertRaises(rb.UnknownIndustryError):
            rb.rebuild_industry_pit(
                [
                    _snap("9099", "sii", "食品工業"),
                    _chg("9099", "sii", "量子種田業", "食品工業", "2023-05-01", "2023-07-01"),
                ],
                {"9099"},
            )
        with self.assertRaises(rb.UnknownIndustryError):
            rb.normalize_industry("")
        with self.assertRaises(rb.UnknownIndustryError):
            rb.normalize_industry(None)

    def test_rule_3_snapshot_market_priority_and_conflict_unknown(self) -> None:
        records = [
            # Multi-market: sii wins over otc/rotc/pub
            _snap("9211", "pub", "食品工業"),
            _snap("9211", "otc", "鋼鐵工業"),
            _snap("9211", "sii", "水泥工業"),
            # otc wins over rotc/pub
            _snap("9212", "rotc", "造紙工業"),
            _snap("9212", "otc", "橡膠工業"),
            # Same-market conflict -> unknown (industry=None)
            _snap("9213", "rotc", "電子工業"),
            _snap("9213", "rotc", "電子零組件業"),
            _snap("9213", "pub", "食品工業"),
        ]
        res = rb.rebuild_industry_pit(records, {"9211", "9212", "9213"}, source_sha256=SYNTH_SOURCE_SHA)
        by_sym = {r.symbol: r for r in res.intervals}
        self.assertEqual(by_sym["9211"].industry, "水泥工業")
        self.assertEqual(by_sym["9211"].basis, "snapshot_inferred")
        self.assertEqual(by_sym["9212"].industry, "橡膠工業")
        self.assertEqual(by_sym["9213"].basis, "unknown")
        self.assertIsNone(by_sym["9213"].industry)

    def test_rule_4_skip_blank_old_category_reclass(self) -> None:
        records = [
            _snap("9201", "sii", "綠能環保"),
            _chg("9201", "rotc", "其他", "綠能環保", "2021-03-10", "2021-04-01"),
            # Listing transfer with blank old_category MUST be skipped
            _chg("9201", "sii", "", "綠能環保", "2022-08-10", "2022-08-15"),
        ]
        res = rb.rebuild_industry_pit(records, {"9201"}, source_sha256=SYNTH_SOURCE_SHA)
        self.assertEqual(len(res.intervals), 2)
        self.assertEqual(res.intervals[0].effective_from, dt.date(2017, 7, 1))
        self.assertEqual(res.intervals[0].effective_to, dt.date(2021, 4, 1))
        self.assertEqual(res.intervals[0].industry, "其他")
        self.assertEqual(res.intervals[0].basis, "official_change")
        self.assertEqual(res.intervals[1].effective_from, dt.date(2021, 4, 1))
        self.assertIsNone(res.intervals[1].effective_to)
        self.assertEqual(res.intervals[1].industry, "綠能環保")
        self.assertEqual(res.intervals[1].basis, "official_change")

    def test_rule_5_chronological_chain_and_base_date_edge(self) -> None:
        records = [
            # Two-step change (unsorted input order)
            _snap("9301", "sii", "造紙工業"),
            _chg("9301", "sii", "玻璃陶瓷", "造紙工業", "2024-08-10", "2024-09-02"),
            _chg("9301", "sii", "半導體", "玻璃陶瓷", "2020-04-10", "2020-05-04"),
            # Change effective exactly on 2017-07-01 -> no zero-length prefix interval
            _snap("9302", "sii", "貿易百貨"),
            _chg("9302", "sii", "紡織纖維", "貿易百貨", "2017-06-05", "2017-07-01"),
        ]
        res = rb.rebuild_industry_pit(records, {"9301", "9302"}, source_sha256=SYNTH_SOURCE_SHA)
        r9301 = [r for r in res.intervals if r.symbol == "9301"]
        self.assertEqual(
            [(r.effective_from.isoformat(), None if r.effective_to is None else r.effective_to.isoformat(), r.industry, r.basis) for r in r9301],
            [
                ("2017-07-01", "2020-05-04", "半導體業", "official_change"),
                ("2020-05-04", "2024-09-02", "玻璃陶瓷", "official_change"),
                ("2024-09-02", None, "造紙工業", "official_change"),
            ],
        )
        r9302 = [r for r in res.intervals if r.symbol == "9302"]
        self.assertEqual(len(r9302), 1)
        self.assertEqual(r9302[0].effective_from, dt.date(2017, 7, 1))
        self.assertIsNone(r9302[0].effective_to)
        self.assertEqual(r9302[0].industry, "貿易百貨")

        # Duplicate effective_on for same symbol MUST fail closed
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.rebuild_industry_pit(
                [
                    _snap("9303", "sii", "食品工業"),
                    _chg("9303", "sii", "水泥工業", "鋼鐵工業", "2023-05-01", "2023-07-03"),
                    _chg("9303", "sii", "鋼鐵工業", "食品工業", "2023-05-02", "2023-07-03"),
                ],
                {"9303"},
            )

    def test_rule_6_mismatch_with_snapshot_or_next_change_marks_unknown(self) -> None:
        records = [
            # Last change new_category ('其他') != snapshot ('化學工業') -> unknown from 2024-06-03
            _snap("9401", "otc", "化學工業"),
            _chg("9401", "otc", "食品工業", "其他", "2024-05-15", "2024-06-03"),
            # Internal chain break: ch[0].new ('鋼鐵工業') != ch[1].old ('塑膠工業')
            _snap("9402", "sii", "汽車工業"),
            _chg("9402", "sii", "水泥工業", "鋼鐵工業", "2020-05-01", "2020-07-01"),
            _chg("9402", "sii", "塑膠工業", "汽車工業", "2023-05-01", "2023-07-01"),
        ]
        res = rb.rebuild_industry_pit(records, {"9401", "9402"}, source_sha256=SYNTH_SOURCE_SHA)
        r9401 = [r for r in res.intervals if r.symbol == "9401"]
        self.assertEqual(r9401[0].industry, "食品工業")
        self.assertEqual(r9401[0].basis, "official_change")
        self.assertIsNone(r9401[1].industry)
        self.assertEqual(r9401[1].basis, "unknown")
        self.assertEqual(r9401[1].effective_from, dt.date(2024, 6, 3))

        r9402 = [r for r in res.intervals if r.symbol == "9402"]
        self.assertEqual(
            [(r.industry, r.basis) for r in r9402],
            [
                ("水泥工業", "official_change"),
                (None, "unknown"),
                ("汽車工業", "official_change"),
            ],
        )

    def test_rule_7_delisted_other_unknown_vs_non_other_inferred_vs_official_other(self) -> None:
        records = [
            # Alive, snapshot='其他', no change -> snapshot_inferred (NOT unknown)
            _snap("9501", "sii", "其他"),
            # Delisted, snapshot='其他', no change -> unknown (industry=None, is_delisted_inferred=False)
            _snap("9502", "otc", "其他"),
            # Delisted, snapshot='食品工業', no change -> snapshot_inferred + is_delisted_inferred=True
            _snap("9503", "otc", "食品工業"),
            # Official change INTO '其他' (even if delisted) -> official_change, NOT unknown
            _snap("9504", "sii", "其他"),
            _chg("9504", "sii", "電子零組件業", "其他", "2019-04-11", "2019-05-02"),
        ]
        res = rb.rebuild_industry_pit(records, alive_symbols={"9501"}, source_sha256=SYNTH_SOURCE_SHA)
        by_sym: dict[str, list[rb.IndustryInterval]] = {}
        for row in res.intervals:
            by_sym.setdefault(row.symbol, []).append(row)

        self.assertEqual(by_sym["9501"][0].basis, "snapshot_inferred")
        self.assertEqual(by_sym["9501"][0].industry, "其他")
        self.assertFalse(by_sym["9501"][0].is_delisted_inferred)

        self.assertEqual(by_sym["9502"][0].basis, "unknown")
        self.assertIsNone(by_sym["9502"][0].industry)
        self.assertFalse(by_sym["9502"][0].is_delisted_inferred)

        self.assertEqual(by_sym["9503"][0].basis, "snapshot_inferred")
        self.assertEqual(by_sym["9503"][0].industry, "食品工業")
        self.assertTrue(by_sym["9503"][0].is_delisted_inferred)

        self.assertEqual(by_sym["9504"][1].basis, "official_change")
        self.assertEqual(by_sym["9504"][1].industry, "其他")
        self.assertFalse(by_sym["9504"][1].is_delisted_inferred)

    def test_rule_7_close_price_20_trading_day_lookback_window(self) -> None:
        """Offline CI test verifying exact 20-trading-day alive lookback boundary (S3)."""
        import pyarrow as pa
        import pyarrow.feather as pf

        # Build 25 synthetic trading dates; tail 20 are indices 5..24 (inclusive).
        base = dt.date(2025, 1, 2)
        dates = [base + dt.timedelta(days=i) for i in range(25)]
        # 9511: traded on latest day (idx 24) -> alive
        col_9511 = [None] * 24 + [100.0]
        # 9512: last traded on exact 20th day from end (idx 5) -> MUST be alive
        col_9512 = [None] * 5 + [55.5] + [None] * 19
        # 9513: last traded on 21st day from end (idx 4) -> MUST be delisted
        col_9513 = [None] * 4 + [42.0] + [None] * 20
        # 0091: ETF-like symbol starting with '0' -> excluded by common-stock filter
        col_0091 = [None] * 24 + [30.0]

        table = pa.table(
            {
                "date": pa.array(dates, type=pa.date32()),
                "9511": pa.array(col_9511, type=pa.float64()),
                "9512": pa.array(col_9512, type=pa.float64()),
                "9513": pa.array(col_9513, type=pa.float64()),
                "0091": pa.array(col_0091, type=pa.float64()),
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            close_path = Path(tmpdir) / "close_synth.feather"
            pf.write_feather(table, close_path)
            alive, _traded = rb.read_close_price_info(close_path, audit_dates=())

        self.assertEqual(rb.ALIVE_LOOKBACK_TRADING_DAYS, 20)
        self.assertEqual(alive, frozenset({"9511", "9512"}))

        # Feed into rebuild_industry_pit: 9512 ('其他', alive) stays snapshot_inferred;
        # 9513 ('其他', delisted) becomes unknown.
        records = [
            _snap("9511", "sii", "其他"),
            _snap("9512", "sii", "其他"),
            _snap("9513", "otc", "其他"),
        ]
        res = rb.rebuild_industry_pit(records, alive, source_sha256=SYNTH_SOURCE_SHA)
        by_sym = {r.symbol: r for r in res.intervals}
        self.assertEqual(by_sym["9512"].basis, "snapshot_inferred")
        self.assertEqual(by_sym["9512"].industry, "其他")
        self.assertEqual(by_sym["9513"].basis, "unknown")
        self.assertIsNone(by_sym["9513"].industry)

    def test_rule_8_unknown_industry_must_be_null_and_interval_invariants(self) -> None:
        # Unknown with non-null industry -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2017, 7, 1), None, "其他", "unknown", False, None, None)
                ]
            )
        # Non-unknown with None industry -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2017, 7, 1), None, None, "snapshot_inferred", False, None, None)
                ]
            )
        # Overlapping intervals -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2017, 7, 1), dt.date(2023, 8, 1), "紡織纖維", "official_change", False, None, None),
                    rb.IndustryInterval("9601", dt.date(2023, 7, 1), None, "建材營造", "official_change", False, dt.date(2023, 5, 1), SYNTH_URL),
                ]
            )
        # Gap between intervals -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2017, 7, 1), dt.date(2023, 6, 1), "紡織纖維", "official_change", False, None, None),
                    rb.IndustryInterval("9601", dt.date(2023, 7, 1), None, "建材營造", "official_change", False, dt.date(2023, 5, 1), SYNTH_URL),
                ]
            )
        # effective_to <= effective_from -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2023, 7, 1), dt.date(2023, 7, 1), "紡織纖維", "official_change", False, None, None),
                ]
            )
        # is_delisted_inferred=True on official_change -> fail
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.validate_intervals(
                [
                    rb.IndustryInterval("9601", dt.date(2017, 7, 1), None, "紡織纖維", "official_change", True, None, None),
                ]
            )

    def test_rule_9_as_of_uses_effective_date_and_rejects_announced_gt_effective(self) -> None:
        records = [
            _snap("9701", "sii", "橡膠工業"),
            _chg("9701", "sii", "玻璃陶瓷", "橡膠工業", "2021-04-12", "2021-05-03"),
        ]
        res = rb.rebuild_industry_pit(records, {"9701"}, source_sha256=SYNTH_SOURCE_SHA)

        # On announcement date & between announced_on and effective_from -> STILL old industry!
        self.assertEqual(rb.industry_as_of(res.intervals, "2021-04-12")["9701"], ("玻璃陶瓷", "official_change"))
        self.assertEqual(rb.industry_as_of(res.intervals, "2021-04-20")["9701"], ("玻璃陶瓷", "official_change"))
        self.assertEqual(rb.industry_as_of(res.intervals, "2021-05-02")["9701"], ("玻璃陶瓷", "official_change"))
        # On effective_from -> switches to new industry!
        self.assertEqual(rb.industry_as_of(res.intervals, "2021-05-03")["9701"], ("橡膠工業", "official_change"))

        # announced_on > effective_on MUST fail closed
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.rebuild_industry_pit(
                [
                    _snap("9702", "sii", "橡膠工業"),
                    _chg("9702", "sii", "玻璃陶瓷", "橡膠工業", "2021-05-10", "2021-05-03"),
                ],
                {"9702"},
            )
        # Invalid date string MUST fail closed
        with self.assertRaises(rb.IndustryPitValidationError):
            rb.rebuild_industry_pit(
                [
                    _snap("9703", "sii", "橡膠工業"),
                    _chg("9703", "sii", "玻璃陶瓷", "橡膠工業", "2021-13-99", "2021-05-03"),
                ],
                {"9703"},
            )


class TestIndustryPitMutations(unittest.TestCase):
    """SPEC §6: Four mandatory mutations against production `rebuild.py` MUST turn RED."""

    def test_mutation_1_removing_rule_4_turns_red(self) -> None:
        # Remove Rule 4 blank old_category skip in production rebuild.py
        mut = _load_mutated_rebuild(
            "            if raw_old is None or (isinstance(raw_old, str) and not raw_old.strip()):\n"
            "                continue",
            "            if False:\n"
            "                continue",
        )
        records = [
            _snap("9201", "sii", "綠能環保"),
            _chg("9201", "rotc", "其他", "綠能環保", "2021-03-10", "2021-04-01"),
            _chg("9201", "sii", "", "綠能環保", "2022-08-10", "2022-08-15"),
        ]
        # Under unmutated code, rebuild succeeds with 2 clean official_change intervals.
        clean = rb.rebuild_industry_pit(records, {"9201"}, source_sha256=SYNTH_SOURCE_SHA)
        self.assertEqual(len(clean.intervals), 2)
        self.assertTrue(all(r.basis == "official_change" for r in clean.intervals))

        # Under mutated code (Rule 4 removed), rebuild MUST fail (UnknownIndustryError on blank old_category)
        # or corrupt the intervals.
        with self.assertRaises(mut.IndustryPitError):
            mut.rebuild_industry_pit(records, {"9201"}, source_sha256=SYNTH_SOURCE_SHA)

    def test_mutation_2_rule_6_fallback_to_snapshot_turns_red(self) -> None:
        # Mutate Rule 6 so mismatch uses snapshot `cur_cat` instead of marking `unknown`
        mut = _load_mutated_rebuild(
            "            else:\n"
            "                intervals.append(\n"
            "                    IndustryInterval(\n"
            "                        symbol=symbol,\n"
            "                        effective_from=eff_date,\n"
            "                        effective_to=next_eff,\n"
            "                        industry=None,\n"
            "                        basis=\"unknown\",",
            "            else:\n"
            "                intervals.append(\n"
            "                    IndustryInterval(\n"
            "                        symbol=symbol,\n"
            "                        effective_from=eff_date,\n"
            "                        effective_to=next_eff,\n"
            "                        industry=cur_cat,\n"
            "                        basis=\"snapshot_inferred\",",
        )
        records = [
            _snap("9401", "otc", "化學工業"),
            _chg("9401", "otc", "食品工業", "其他", "2024-05-15", "2024-06-03"),
        ]
        clean = rb.rebuild_industry_pit(records, {"9401"}, source_sha256=SYNTH_SOURCE_SHA)
        self.assertEqual(clean.intervals[1].basis, "unknown")
        self.assertIsNone(clean.intervals[1].industry)

        mutated = mut.rebuild_industry_pit(records, {"9401"}, source_sha256=SYNTH_SOURCE_SHA)
        with self.assertRaises(AssertionError):
            self.assertEqual(mutated.intervals[1].basis, "unknown")
            self.assertIsNone(mutated.intervals[1].industry)

    def test_mutation_3_rule_7_delisted_other_not_unknown_turns_red(self) -> None:
        # Mutate Rule 7 so delisted '其他' is NOT marked unknown
        mut = _load_mutated_rebuild(
            "            if cur_cat is None or (not is_alive and cur_cat == CATCHALL_OTHER_CATEGORY):",
            "            if cur_cat is None:",
        )
        records = [_snap("9502", "otc", "其他")]
        clean = rb.rebuild_industry_pit(records, alive_symbols=set(), source_sha256=SYNTH_SOURCE_SHA)
        self.assertEqual(clean.intervals[0].basis, "unknown")
        self.assertIsNone(clean.intervals[0].industry)

        mutated = mut.rebuild_industry_pit(records, alive_symbols=set(), source_sha256=SYNTH_SOURCE_SHA)
        with self.assertRaises(AssertionError):
            self.assertEqual(mutated.intervals[0].basis, "unknown")
            self.assertIsNone(mutated.intervals[0].industry)

    def test_mutation_4_as_of_using_announced_on_turns_red(self) -> None:
        # 4a: Mutate industry_as_of to switch using announced_on instead of effective_from (PIT leak!)
        mut_lookup = _load_mutated_rebuild(
            "    result: dict[str, tuple[str | None, str]] = {}\n"
            "    for row in intervals:\n"
            "        if row.effective_from <= target and (row.effective_to is None or target < row.effective_to):",
            "    result: dict[str, tuple[str | None, str]] = {}\n"
            "    for row in intervals:\n"
            "        start_dt = row.announced_on if row.announced_on is not None else row.effective_from\n"
            "        if start_dt <= target and (row.effective_to is None or target < row.effective_to):",
        )
        # 4b: Mutate rebuild_industry_pit to key intervals on announced_on instead of effective_on (PIT leak!)
        mut_build = _load_mutated_rebuild(
            "            changes_by_symbol.setdefault(symbol, []).append(\n"
            "                (eff_date, old_cat, new_cat, ann_date, source_url)\n"
            "            )",
            "            changes_by_symbol.setdefault(symbol, []).append(\n"
            "                (ann_date, old_cat, new_cat, ann_date, source_url)\n"
            "            )",
        )
        records = [
            _snap("9701", "sii", "橡膠工業"),
            _chg("9701", "sii", "玻璃陶瓷", "橡膠工業", "2021-04-12", "2021-05-03"),
        ]
        clean = rb.rebuild_industry_pit(records, {"9701"}, source_sha256=SYNTH_SOURCE_SHA)
        self.assertEqual(rb.industry_as_of(clean.intervals, "2021-04-20")["9701"], ("玻璃陶瓷", "official_change"))

        # Under mutated as-of lookup (using announced_on), 2021-04-20 fails overlap check or leaks new industry!
        mutated_res_a = mut_lookup.rebuild_industry_pit(records, {"9701"}, source_sha256=SYNTH_SOURCE_SHA)
        with self.assertRaises((mut_lookup.IndustryPitValidationError, AssertionError)):
            got = mut_lookup.industry_as_of(mutated_res_a.intervals, "2021-04-20")["9701"]
            self.assertEqual(got, ("玻璃陶瓷", "official_change"))

        # Under mutated interval builder (using announced_on as interval boundary), 2021-04-20 leaks new industry!
        mutated_res_b = mut_build.rebuild_industry_pit(records, {"9701"}, source_sha256=SYNTH_SOURCE_SHA)
        with self.assertRaises(AssertionError):
            got_b = mut_build.industry_as_of(mutated_res_b.intervals, "2021-04-20")["9701"]
            self.assertEqual(got_b, ("玻璃陶瓷", "official_change"))


class _FakePgCursor:
    def __init__(self, conn: "_FakePgConn") -> None:
        self.conn = conn
        self._result: list[tuple[Any, ...]] = []

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        norm = " ".join(sql.split()).upper()
        if norm.startswith("LOCK TABLE"):
            return
        if norm.startswith("SELECT RUN_ID, SOURCE_SHA256, RESULT_SHA256, TOTAL_ROWS FROM MARKET.INDUSTRY_PIT_RUNS_V1"):
            self._result = [
                (r["run_id"], r["source_sha256"], r["result_sha256"], r["total_rows"])
                for r in self.conn._tx_runs
                if r["is_current"]
            ]
            return
        if norm.startswith("SELECT RUN_ID, RESULT_SHA256 FROM MARKET.INDUSTRY_PIT_RUNS_V1"):
            self._result = [
                (r["run_id"], r["result_sha256"])
                for r in self.conn._tx_runs
                if r["is_current"]
            ]
            return
        if norm.startswith("SELECT SYMBOL, EFFECTIVE_FROM, EFFECTIVE_TO, INDUSTRY, BASIS"):
            rid = params[0]
            matched = [row[:8] for row in self.conn._tx_rows if row[8] == rid]
            matched.sort(key=lambda r: (r[0], r[1]))
            self._result = matched
            return
        if norm.startswith("UPDATE MARKET.INDUSTRY_PIT_RUNS_V1 SET IS_CURRENT = FALSE"):
            for r in self.conn._tx_runs:
                r["is_current"] = False
            return
        if norm.startswith("INSERT INTO MARKET.INDUSTRY_PIT_RUNS_V1"):
            self.conn._tx_runs.append(
                {
                    "run_id": params[0],
                    "source_sha256": params[1],
                    "result_sha256": params[2],
                    "total_rows": params[3],
                    "symbol_count": params[4],
                    "snapshot_inferred_rows": params[5],
                    "official_change_rows": params[6],
                    "unknown_rows": params[7],
                    "is_current": True,
                }
            )
            return
        if norm.startswith("DELETE FROM MARKET.INDUSTRY_PIT_HISTORY_V1"):
            self.conn._tx_rows.clear()
            return
        if norm.startswith("SELECT COUNT(*) FROM MARKET.INDUSTRY_PIT_HISTORY_V1"):
            rid = params[0]
            actual = sum(1 for row in self.conn._tx_rows if row[8] == rid)
            self._result = [(actual + self.conn.readback_count_delta,)]
            return
        raise NotImplementedError(f"Unexpected SQL in fake cursor: {sql}")

    def executemany(self, sql: str, seq: list[tuple[Any, ...]]) -> None:
        norm = " ".join(sql.split()).upper()
        if norm.startswith("INSERT INTO MARKET.INDUSTRY_PIT_HISTORY_V1"):
            self.conn._tx_rows.extend(seq)
            return
        raise NotImplementedError(f"Unexpected executemany SQL: {sql}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result[0] if self._result else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._result)


class _FakePgConn:
    """Minimal transactional PG mock verifying commit/rollback semantics offline."""

    def __init__(self, *, readback_count_delta: int = 0) -> None:
        self.runs: list[dict[str, Any]] = []
        self.rows: list[tuple[Any, ...]] = []
        self._tx_runs: list[dict[str, Any]] = []
        self._tx_rows: list[tuple[Any, ...]] = []
        self.readback_count_delta = readback_count_delta

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.runs = [dict(r) for r in self._tx_runs]
        self.rows = list(self._tx_rows)

    def rollback(self) -> None:
        self._tx_runs = [dict(r) for r in self.runs]
        self._tx_rows = list(self.rows)


class TestLoaderAndParquetExportOffline(unittest.TestCase):
    """Offline tests for loader safety, transactional rollback, DSN redaction, and Parquet export."""

    def _sample_result(self, *, cat_override: str = "水泥工業") -> rb.RebuildResult:
        records = [
            _snap("9611", "sii", cat_override),
            _snap("9612", "sii", "橡膠工業"),
            _chg("9612", "sii", "玻璃陶瓷", "橡膠工業", "2021-04-12", "2021-05-03"),
            _snap("9502", "otc", "其他"),
        ]
        return rb.rebuild_industry_pit(records, {"9611", "9612"}, source_sha256=SYNTH_SOURCE_SHA)

    def test_loader_cli_defaults_to_dry_run_and_forbids_dsn_flag(self) -> None:
        parser = ldr._build_cli()
        args = parser.parse_args(["--history-feather", "h.feather", "--close-feather", "c.feather"])
        self.assertFalse(args.apply)
        # Ensure no --dsn flag exists on CLI (credentials MUST come from env only)
        option_strings = {opt for act in parser._actions for opt in act.option_strings}
        self.assertNotIn("--dsn", option_strings)
        self.assertIn("--dsn-env", option_strings)

    def test_dsn_env_missing_fails_closed_without_leaking_secret(self) -> None:
        fake_token = "SYNTH_TEST_CRED_999"
        fake_secret = "postgresql://" + "testuser:" + fake_token + "@127.0.0.1:54329/db"
        with mock.patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ldr.IndustryPitLoadError) as ctx:
                ldr.read_dsn_from_env("CLOUDSQL_PG_DSN")
            self.assertIn("CLOUDSQL_PG_DSN", str(ctx.exception))

        # sanitize_pg_error MUST strip raw message / DSN
        class _FakeDiag:
            constraint_name = "chk_industry_pit_history_v1_unknown_null"
            table_name = "industry_pit_history_v1"
            column_name = "industry"

        class _FakePgExc(Exception):
            sqlstate = "23514"
            diag = _FakeDiag()

        msg = ldr.sanitize_pg_error(_FakePgExc(f"DETAIL: leaked {fake_secret}"))
        self.assertNotIn(fake_token, msg)
        self.assertNotIn("DETAIL", msg)
        self.assertIn("sqlstate=23514", msg)
        self.assertIn("chk_industry_pit_history_v1_unknown_null", msg)

    def test_loader_transactional_idempotency_and_rollback(self) -> None:
        conn = _FakePgConn()
        res_v1 = self._sample_result(cat_override="水泥工業")
        rep1 = ldr.load_into_pg_connection(conn, res_v1, run_id="pit_run_1")
        self.assertEqual(rep1.status, "LOADED")
        self.assertEqual(rep1.rows_written, res_v1.total_rows)
        self.assertEqual(len(conn.runs), 1)
        self.assertTrue(conn.runs[0]["is_current"])

        # Same SHA -> UNCHANGED_SKIPPED
        rep2 = ldr.load_into_pg_connection(conn, res_v1, run_id="pit_run_2")
        self.assertEqual(rep2.status, "UNCHANGED_SKIPPED")
        self.assertEqual(rep2.rows_written, 0)
        self.assertEqual(rep2.run_id, "pit_run_1")
        self.assertEqual(len(conn.runs), 1)

        # Mid-transaction failure AFTER DELETE -> rolls back to v1!
        res_v2 = self._sample_result(cat_override="食品工業")

        def _boom(_cur: Any) -> None:
            raise RuntimeError("injected mid-tx failure")

        with self.assertRaises(ldr.IndustryPitLoadError):
            ldr.load_into_pg_connection(conn, res_v2, run_id="pit_run_3_fail", _after_delete_hook=_boom)
        self.assertEqual(len(conn.runs), 1)
        self.assertEqual(conn.runs[0]["run_id"], "pit_run_1")
        self.assertTrue(conn.runs[0]["is_current"])
        self.assertEqual(len(conn.rows), res_v1.total_rows)
        self.assertTrue(all(row[8] == "pit_run_1" for row in conn.rows))

        # Successful v2 load flips v1 to is_current=False and replaces rows
        rep3 = ldr.load_into_pg_connection(conn, res_v2, run_id="pit_run_3_ok")
        self.assertEqual(rep3.status, "LOADED")
        self.assertEqual(rep3.previous_run_id, "pit_run_1")
        self.assertEqual(len(conn.runs), 2)
        self.assertFalse(conn.runs[0]["is_current"])
        self.assertTrue(conn.runs[1]["is_current"])
        self.assertTrue(all(row[8] == "pit_run_3_ok" for row in conn.rows))

    def test_parquet_export_dry_run_and_apply_roundtrip(self) -> None:
        import pyarrow.parquet as pq

        res = self._sample_result()
        audit_metrics = {
            "2022-01-03": {"universe": 2, "missing": 0, "unknown": 0, "known": 2, "industries": 2, "delisted_inferred": 0}
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            out_dir = Path(tmpdir) / "export_out"
            # Dry-run writes 0 files
            dry_receipt = exp.write_parquet_and_receipt(
                res, run_id="pit_dry_1", out_dir=out_dir, audit_metrics=audit_metrics, apply=False
            )
            self.assertEqual(dry_receipt["mode"], "dry-run")
            self.assertIsNone(dry_receipt["parquet_sha256"])
            self.assertFalse(out_dir.exists())

            # Apply writes industry_pit_v1.parquet + receipt.json
            receipt = exp.write_parquet_and_receipt(
                res, run_id="pit_apply_1", out_dir=out_dir, audit_metrics=audit_metrics, apply=True
            )
            pq_path = out_dir / exp.PARQUET_FILENAME
            rc_path = out_dir / exp.RECEIPT_FILENAME
            self.assertTrue(pq_path.is_file())
            self.assertTrue(rc_path.is_file())
            self.assertEqual(receipt["parquet_sha256"], rb.sha256_file(pq_path))
            self.assertEqual(json.loads(rc_path.read_text(encoding="utf-8"))["run_id"], "pit_apply_1")

            tbl = pq.read_table(pq_path)
            self.assertEqual(
                tbl.column_names,
                [
                    "symbol",
                    "effective_from",
                    "effective_to",
                    "industry",
                    "basis",
                    "is_delisted_inferred",
                    "announced_on",
                    "source_url",
                    "run_id",
                ],
            )
            self.assertEqual(tbl.num_rows, res.total_rows)
            self.assertEqual(set(tbl.column("run_id").to_pylist()), {"pit_apply_1"})

    def test_loader_post_write_readback_count_mismatch_rolls_back(self) -> None:
        """Offline CI test catching removal of post-write row-count readback in loader.py (S3)."""
        conn = _FakePgConn()
        res_v1 = self._sample_result(cat_override="水泥工業")
        ldr.load_into_pg_connection(conn, res_v1, run_id="pit_rb_v1")

        # Simulate readback returning 1 fewer row than inserted -> MUST fail and roll back to v1
        conn.readback_count_delta = -1
        res_v2 = self._sample_result(cat_override="食品工業")
        with self.assertRaises(ldr.IndustryPitLoadError) as ctx:
            ldr.load_into_pg_connection(conn, res_v2, run_id="pit_rb_v2_bad")
        self.assertIn("Readback count mismatch", str(ctx.exception))
        self.assertEqual(len(conn.runs), 1)
        self.assertEqual(conn.runs[0]["run_id"], "pit_rb_v1")
        self.assertTrue(conn.runs[0]["is_current"])
        self.assertTrue(all(row[8] == "pit_rb_v1" for row in conn.rows))

    def test_export_fetch_current_from_pg_verifies_sha_and_row_count(self) -> None:
        """Offline CI test catching removal of SHA / row-count verification in export_parquet.py (S3)."""
        conn = _FakePgConn()
        res = self._sample_result(cat_override="水泥工業")
        ldr.load_into_pg_connection(conn, res, run_id="pit_exp_v1")

        # Happy path: matching SHA + row count
        rid, fetched = exp.fetch_current_from_pg_connection(conn)
        self.assertEqual(rid, "pit_exp_v1")
        self.assertEqual(fetched.result_sha256, res.result_sha256)
        self.assertEqual(fetched.total_rows, res.total_rows)

        # Tampered expected result_sha256 -> MUST fail closed
        conn.runs[0]["result_sha256"] = "0" * 64
        conn._tx_runs[0]["result_sha256"] = "0" * 64
        with self.assertRaises(ldr.IndustryPitLoadError) as ctx_sha:
            exp.fetch_current_from_pg_connection(conn)
        self.assertIn("SHA mismatch", str(ctx_sha.exception))

        # Restore SHA, tamper expected total_rows -> MUST fail closed
        conn.runs[0]["result_sha256"] = res.result_sha256
        conn._tx_runs[0]["result_sha256"] = res.result_sha256
        conn.runs[0]["total_rows"] = res.total_rows + 1
        conn._tx_runs[0]["total_rows"] = res.total_rows + 1
        with self.assertRaises(ldr.IndustryPitLoadError) as ctx_rows:
            exp.fetch_current_from_pg_connection(conn)
        self.assertIn("row count mismatch", str(ctx_rows.exception))

    def test_export_cli_from_pg_requires_close_feather_for_audit_dates(self) -> None:
        """S1: --from-pg without --close-feather MUST fail closed before connecting to PG."""
        with self.assertRaises(SystemExit) as ctx:
            exp.main(["--from-pg"])
        self.assertIn("--close-feather", str(ctx.exception))


class TestStaticHygieneZeroExchangeRequests(unittest.TestCase):
    """SPEC §6: Zero TWSE/TPEx/MOPS URL requests, zero HTTP clients, zero D1/wrangler refs."""

    def test_zero_http_clients_and_zero_exchange_urls_in_industry_pit_dir(self) -> None:
        forbidden_imports = {
            "urllib.request",
            "requests",
            "httpx",
            "aiohttp",
            "http.client",
            "finlab",
        }
        forbidden_substrings = (
            "twse" + ".com.tw",
            "tpex" + ".org.tw",
            "mops" + ".twse",
            "wrangler" + " d1",
        )
        for path in sorted(INDUSTRY_PIT_DIR.rglob("*")):
            if not path.is_file() or path.suffix not in {".py", ".sql"}:
                continue
            text = path.read_text(encoding="utf-8")
            for needle in forbidden_substrings:
                self.assertNotIn(
                    needle,
                    text.lower(),
                    f"Forbidden exchange/D1 substring {needle!r} found in {path}",
                )
            if path.suffix == ".py":
                tree = ast.parse(text, filename=str(path))
                for node in ast.walk(tree):
                    if isinstance(node, ast.Import):
                        for alias in node.names:
                            self.assertNotIn(alias.name, forbidden_imports, f"Forbidden import in {path}")
                    elif isinstance(node, ast.ImportFrom) and node.module:
                        for forb in forbidden_imports:
                            self.assertFalse(
                                node.module == forb or node.module.startswith(forb + "."),
                                f"Forbidden import-from {node.module} in {path}",
                            )


class TestLocalFinlabCacheParity(unittest.TestCase):
    """SPEC §6: Full parity check against local FinLab feather cache (skips cleanly if file absent)."""

    DEFAULT_CACHE_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/ten-year-1221/finlab_cache")
    DEFAULT_REF_CSV = Path(
        "/Volumes/FireCuda/CloudCode/stockvision-cloudflare-v12/output/"
        "industry-pit-history-773-20261222/m1c/ref_intervals.csv"
    )

    def test_local_finlab_cache_matches_spec_section_3_and_ref_intervals_row_for_row(self) -> None:
        cache_dir = Path(os.environ.get("INDUSTRY_PIT_LOCAL_CACHE_DIR", str(self.DEFAULT_CACHE_DIR)))
        hist_path = cache_dir / "security_categories_history.feather"
        close_path = cache_dir / "price#收盤價.feather"
        if not hist_path.is_file() or not close_path.is_file():
            self.skipTest(f"Local FinLab cache not present at {cache_dir} (expected on CI)")

        result, audit = rb.rebuild_from_feathers(hist_path, close_path)

        # SPEC §2 & §3 headline numbers
        self.assertTrue(result.source_sha256.startswith("1dadaa7058cb"))
        self.assertEqual(result.total_rows, 3187)
        self.assertEqual(result.symbol_count, 2944)
        self.assertEqual(
            result.basis_counts,
            {"snapshot_inferred": 2616, "official_change": 471, "unknown": 100},
        )

        # SPEC §3 4 audit dates
        expected_audit = {
            "2022-01-03": {"universe": 1727, "missing": 0, "unknown": 15, "delisted_inferred": 28},
            "2024-07-01": {"universe": 1834, "missing": 0, "unknown": 5, "delisted_inferred": 15},
            "2025-01-02": {"universe": 1860, "missing": 0, "unknown": 2, "delisted_inferred": 13},
            "2026-12-21": {"universe": 1966, "missing": 0, "unknown": 0, "delisted_inferred": 0},
        }
        for day, exp_counts in expected_audit.items():
            for metric, exp_val in exp_counts.items():
                self.assertEqual(
                    audit[day][metric],
                    exp_val,
                    f"Audit mismatch on {day} metric {metric}: got {audit[day][metric]}, want {exp_val}",
                )

        # SPEC §3 spot checks
        self.assertEqual(rb.industry_as_of(result.intervals, "2023-07-02")["1472"], ("紡織纖維", "official_change"))
        self.assertEqual(rb.industry_as_of(result.intervals, "2023-07-03")["1472"], ("建材營造", "official_change"))
        self.assertEqual(rb.industry_as_of(result.intervals, "2023-07-02")["3054"], ("半導體業", "official_change"))
        self.assertEqual(rb.industry_as_of(result.intervals, "2023-07-03")["3054"], ("食品工業", "official_change"))
        self.assertEqual(rb.industry_as_of(result.intervals, "2026-09-01")["3054"], ("電子通路業", "official_change"))
        self.assertEqual(rb.industry_as_of(result.intervals, "2018-07-01")["2443"], ("其他", "official_change"))

        # Row-for-row, byte-for-byte parity with m1c/ref_intervals.csv when present
        ref_csv = Path(os.environ.get("INDUSTRY_PIT_REF_CSV", str(self.DEFAULT_REF_CSV)))
        if ref_csv.is_file():
            ref_bytes = ref_csv.read_bytes()
            actual_bytes = rb.render_ref_csv_bytes(result.intervals)
            self.assertEqual(actual_bytes, ref_bytes)
            self.assertEqual(
                result.ref_csv_sha256,
                hashlib.sha256(ref_bytes).hexdigest(),
            )


if __name__ == "__main__":
    unittest.main()
