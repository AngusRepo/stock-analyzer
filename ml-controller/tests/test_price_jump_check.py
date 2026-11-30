import hashlib
import importlib.util
import sys
from pathlib import Path

import polars as pl

TOOL = Path(__file__).resolve().parents[2] / "tools" / "price_jump_check.py"


def _tool():
    spec = importlib.util.spec_from_file_location("price_jump_check_tool", TOOL)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


DATES = [f"2026-09-{d:02d}" for d in range(1, 11)]


def _wide(series):
    return pl.DataFrame({"date": DATES, **series})


def _path(*moves):
    """Ten closes starting at 100, applying `moves` (day index -> return) on the way."""
    out, price = [], 100.0
    for i in range(len(DATES)):
        price *= 1 + dict(moves).get(i, 0.0)
        out.append(price)
    return out


def _kinds(close, open_=None):
    tool = _tool()
    bad = tool.classify(tool.returns(_wide(close), _wide(open_ or close)))
    return {(r["symbol"], r["date"]): r["kind"] for r in bad.iter_rows(named=True)}


def test_leveraged_etn_within_twenty_percent_is_not_other():
    kinds = _kinds({"02001L": _path((7, 0.18)), "020025": _path((8, -0.19))})
    assert kinds == {("02001L", DATES[7]): "etn_02", ("020025", DATES[8]): "etn_02"}


def test_etn_beyond_twenty_percent_stays_other():
    assert _kinds({"02001L": _path((7, 0.25))}) == {("02001L", DATES[7]): "other"}


def test_stock_etf_listing_and_gap_kinds_are_unchanged():
    gap = _path((8, -0.2))
    gap[6] = gap[7] = None  # suspended two sessions, resumes on day 8
    kinds = _kinds({"2208": _path((6, -0.15)), "00631L": _path((6, 0.18)),
                    "6999": [None] * 5 + _path((2, 0.3))[:5], "3004": gap})
    assert kinds == {("2208", DATES[6]): "other", ("00631L", DATES[6]): "etf_00",
                     ("6999", DATES[7]): "first5_after_listing", ("3004", DATES[8]): "after_gap"}


def test_open_gap_alone_is_flagged_and_within_limit_is_not():
    close = {"2330": _path((5, 0.02))}
    opens = {"2330": [c * (0.85 if i == 5 else 1) for i, c in enumerate(close["2330"])]}
    assert _kinds(close, opens) == {("2330", DATES[5]): "other"}
    assert _kinds({"2330": _path((5, 0.10))}) == {}


def test_other_digest_matches_runbook_formula():
    tool = _tool()
    wide = _wide({"9105": _path((6, -0.16)), "2208": _path((7, -0.15)), "02001L": _path((7, 0.18))})
    count, digest, keys = tool.other_digest(tool.classify(tool.returns(wide, wide)))
    assert keys == [f"2208:{DATES[7]}", f"9105:{DATES[6]}"]
    assert (count, digest) == (2, hashlib.sha256(",".join(keys).encode()).hexdigest()[:12])


def test_applied_rights_ex_dates_are_their_own_kind(tmp_path):
    tool = _tool()
    wide = _wide({"6225": _path((6, 0.6)), "2208": _path((7, -0.15))})
    (tmp_path / "rights_adjustment_plan.csv").write_text(
        f"symbol,ex_date,status\n6225,{DATES[6]},applied\n2208,{DATES[7]},exchange_reference_mismatch\n")
    bad = tool.classify(tool.returns(wide, wide), tool.rights_ex_dates(tmp_path))
    kinds = {(r["symbol"], r["date"]): r["kind"] for r in bad.iter_rows(named=True)}
    assert kinds == {("6225", DATES[6]): "rights_ex_date", ("2208", DATES[7]): "other"}
    assert tool.rights_ex_dates(tmp_path / "missing") == set()
