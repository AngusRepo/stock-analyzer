"""mkt18 (X-DEC-HY): the HY credit proxy sidecar, its PIT rule and its isolated us_credit block."""
import json
import math
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / "ml-controller") not in sys.path:
    sys.path.append(str(ROOT / "ml-controller"))

from app import market_conditioner as mc
from services import training_us_credit_capture as credit
from tests.test_market_conditioner_extra import PRICE_ROOT, capture, small_market  # noqa: F401 - fixture

CREDIT = ["us_hy_proxy_chg_5d", "us_hy_proxy_chg_20d"]


def yahoo(symbol, days, closes):
    stamps = [int(datetime.combine(date.fromisoformat(d), datetime.min.time(), timezone.utc).timestamp()) for d in days]
    return {"meta": {"symbol": symbol}, "timestamp": stamps,
            "indicators": {"quote": [{"close": [c * 1.01 for c in closes]}], "adjclose": [{"adjclose": list(closes)}]}}


def us_days(start, end):
    out, day = [], date.fromisoformat(start)
    while day.isoformat() <= end:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += timedelta(days=1)
    return out


def fake_fetch(seed=7):
    rng = np.random.default_rng(seed)

    def fetch(symbol, start, end):
        days = us_days(start.isoformat(), end.isoformat())
        closes = 80 * np.exp(np.cumsum(rng.normal(0, 0.004, size=len(days))))
        return yahoo(symbol, days, [float(v) for v in closes])
    return fetch


def sidecar(tmp_path, bucket, start, end, fetch=None):
    run = tmp_path / "cap"
    receipt = credit.write_us_credit_capture(run_dir=run, start=start, end=end, fetch=fetch or fake_fetch())
    folder = run / "raw/daily_price_full_vintage"
    bucket.values[f"{PRICE_ROOT}/{credit.RECEIPT}"] = (folder / credit.RECEIPT).read_bytes()
    for field in credit.SYMBOLS:
        bucket.values[f"{PRICE_ROOT}/{credit.FOLDER}/{field}.json"] = (folder / credit.FOLDER / f"{field}.json").read_bytes()
    return receipt


def test_contract_declares_mkt18_as_mkt16_plus_the_credit_proxy():
    declared = mc._declared()
    assert all(declared[n]["status"] == "available" and declared[n]["block"] == "us_credit"
               and declared[n]["null_fill"] is None for n in CREDIT)
    assert {declared[n]["status"] for n in ("us_hy_spread", "us_hy_spread_chg")} == {"excluded_with_reason"}
    names = mc.arm_feature_names("mkt18")
    assert names[:145] == mc.arm_feature_names("mkt16") and names[145:] == CREDIT and len(names) == 147
    # Wei 2026-12-06: mkt18 trains on ExtraTrees only (the lgbm/tabm mkt18 slots are retired).
    assert {slot for slot in mc.LIFECYCLE_SLOTS if slot.endswith("_mkt18")} == {"et_mkt18"}
    assert mc.GPU_ARM_ORDER.index("mkt18") > max(mc.GPU_ARM_ORDER.index(a) for a in ("mkt16", "mkt9", "mkt0"))


def test_credit_values_read_only_us_dates_strictly_before_the_tw_date():
    days = us_days("2026-01-01", "2026-03-06")
    hyg = {d: 100 * math.exp(0.001 * i) for i, d in enumerate(days)}
    iei = {d: 100.0 for d in days}
    tw = "2026-03-04"  # a Wednesday: the owner is Tuesday 03-03, never 03-04 itself
    values, owners = credit.credit_values({"hyg": hyg, "iei": iei}, [tw])
    i = days.index("2026-03-03")
    assert owners[tw] == "2026-03-03"
    assert values[tw]["us_hy_proxy_chg_5d"] == pytest.approx(-(0.001 * i - 0.001 * (i - 5)))
    # a later bar must never change the value: drop everything on/after the TW date
    clipped = {k: {d: v for d, v in s.items() if d < tw} for k, s in (("hyg", hyg), ("iei", iei))}
    assert credit.credit_values(clipped, [tw])[0] == values
    early, _ = credit.credit_values({"hyg": hyg, "iei": iei}, ["2026-01-07"])
    assert early["2026-01-07"] == {"us_hy_proxy_chg_5d": None, "us_hy_proxy_chg_20d": None}
    with pytest.raises(ValueError, match="training_us_credit_date_gap"):
        credit.credit_values({"hyg": hyg, "iei": iei}, ["2026-03-20"])


def test_capture_keeps_only_bars_before_the_end_and_seals_them(tmp_path):
    receipt = credit.write_us_credit_capture(run_dir=tmp_path / "cap", start="2026-02-02", end="2026-03-04",
                                             fetch=fake_fetch())
    body = json.loads((tmp_path / "cap/raw/daily_price_full_vintage/us_credit/hyg.json").read_bytes())
    last = datetime.fromtimestamp(body["timestamp"][-1], tz=timezone.utc).date().isoformat()
    assert last == "2026-03-03" and receipt["download_start"] == "2025-12-19"
    assert receipt["schema_version"] == credit.SCHEMA and set(receipt["sources"]) == {"hyg", "iei"}


def test_soft_capture_never_raises_and_leaves_no_receipt(tmp_path, capsys):
    def broken(symbol, start, end):
        raise OSError("yahoo down")
    assert credit.write_us_credit_capture_soft(run_dir=tmp_path / "cap", start="2026-02-02", end="2026-03-04",
                                               fetch=broken) is None
    assert not (tmp_path / "cap/raw/daily_price_full_vintage" / credit.RECEIPT).exists()
    assert "[training-us-credit] skipped OSError" in capsys.readouterr().out


def test_us_credit_block_is_built_on_the_breadth_sessions(tmp_path):
    bucket, prep, days = capture()
    sidecar(tmp_path, bucket, days[0], days[-1])
    block = mc.build_us_credit_block(bucket, prep)
    assert block["columns"] == CREDIT and sorted(block["values"]) == days
    assert block["inputs"]["us_credit_receipt_sha256"]
    conditioner, reason = mc.conditioner_for_arm("mkt18", {"us_credit": block, "history": {"x": 1},
                                                           "capture_extra": {"x": 1}})
    assert reason is None and set(conditioner["blocks"]) == {"history", "capture_extra", "us_credit"}


def test_a_missing_or_tampered_sidecar_fails_only_mkt18(tmp_path):
    bucket, prep, days = capture()
    sidecar(tmp_path, bucket, days[0], days[-1])
    bucket.values[f"{PRICE_ROOT}/{credit.FOLDER}/iei.json"] += b" "
    blocks = {"history": {"schema_version": mc.BLOCK_SCHEMA}, "capture_extra": {"schema_version": mc.BLOCK_SCHEMA}}
    with pytest.raises(ValueError, match="training_us_credit_checksum_mismatch"):
        mc.build_us_credit_block(bucket, prep)
    blocks["us_credit"] = {"error": "ValueError:training_us_credit_checksum_mismatch"}
    assert mc.conditioner_for_arm("mkt18", blocks)[1].startswith("market_conditioner_block_unavailable:us_credit")
    for arm in ("mkt0", "mkt9", "mkt16"):
        assert mc.conditioner_for_arm(arm, blocks)[1] is None
    del bucket.values[f"{PRICE_ROOT}/{credit.RECEIPT}"]
    with pytest.raises(KeyError):
        mc.build_us_credit_block(bucket, prep)


def test_receipt_must_match_the_capture_end(tmp_path):
    bucket, prep, days = capture()
    sidecar(tmp_path, bucket, days[0], days[-2])
    with pytest.raises(ValueError, match="training_us_credit_identity_mismatch"):
        mc.build_us_credit_block(bucket, prep)


def test_sidecar_stores_the_dividend_adjusted_close_not_the_raw_close(tmp_path):
    days = us_days("2026-01-01", "2026-03-06")
    def fetch(symbol, start, end):
        body = yahoo(symbol, days, [100.0 + i for i in range(len(days))])
        body["indicators"]["quote"][0]["close"][10] = 1.0  # an ex-dividend style step only in the raw close
        return body
    credit.write_us_credit_capture(run_dir=tmp_path / "cap", start="2026-02-20", end="2026-03-06", fetch=fetch)
    stored = json.loads((tmp_path / "cap/raw/daily_price_full_vintage" / credit.FOLDER / "hyg.json").read_text())
    assert stored["indicators"]["quote"][0]["close"][:12] == [100.0 + i for i in range(12)]


def test_sidecar_without_adjclose_is_skipped_never_falls_back_to_close(tmp_path):
    def fetch(symbol, start, end):
        body = yahoo(symbol, us_days("2026-01-01", "2026-03-06"), [100.0] * len(us_days("2026-01-01", "2026-03-06")))
        del body["indicators"]["adjclose"]
        return body
    with pytest.raises(ValueError, match="training_us_credit_adjclose_missing"):
        credit.write_us_credit_capture(run_dir=tmp_path / "cap", start="2026-02-20", end="2026-03-06", fetch=fetch)
    assert credit.write_us_credit_capture_soft(run_dir=tmp_path / "cap2", start="2026-02-20", end="2026-03-06", fetch=fetch) is None


# ---- FinMind fallback (Wei 2026-12-06): Yahoo primary, FinMind USStockPrice Adj_Close per symbol --------------

def finmind(symbol, days, adj):
    return [{"date": d, "stock_id": symbol, "Adj_Close": a, "Close": a * 1.03} for d, a in zip(days, adj)]


def finmind_fetch(calls=None):
    def fetch(symbol, start, end):
        if calls is not None:
            calls.append(symbol)
        days = us_days(start.isoformat(), end.isoformat())  # end inclusive: the cut must drop end itself
        wiggle = 0.3 if symbol == "HYG" else 0.1  # the two paths differ, so the HYG/IEI ratio moves
        return finmind(symbol, days, [70.0 + 0.01 * i + (wiggle if i % 3 else 0.0) for i in range(len(days))])
    return fetch


def yahoo_failing_for(*bad, stale=False):
    good = fake_fetch()

    def fetch(symbol, start, end):
        if symbol in bad:
            if stale:  # bars stop ten days before the end: the PIT rule cannot bridge it
                return yahoo(symbol, us_days(start.isoformat(), (end - timedelta(days=10)).isoformat()),
                             [80.0] * len(us_days(start.isoformat(), (end - timedelta(days=10)).isoformat())))
            raise OSError("yahoo down")
        return good(symbol, start, end)
    return fetch


def test_yahoo_success_never_calls_finmind_and_records_the_provider(tmp_path):
    calls = []
    receipt = credit.write_us_credit_capture(run_dir=tmp_path / "cap", start="2026-02-02", end="2026-03-04",
                                             fetch=fake_fetch(), fallback_fetch=finmind_fetch(calls))
    assert calls == [] and {s["provider"] for s in receipt["sources"].values()} == {"yahoo"}
    assert not any("primary_error" in s for s in receipt["sources"].values())


@pytest.mark.parametrize("stale", [False, True])
def test_yahoo_failure_uses_finmind_adj_close_for_that_symbol_only(tmp_path, stale):
    calls = []
    receipt = credit.write_us_credit_capture(run_dir=tmp_path / "cap", start="2026-02-02", end="2026-03-04",
                                             fetch=yahoo_failing_for("HYG", stale=stale), fallback_fetch=finmind_fetch(calls))
    assert calls == ["HYG"]
    assert receipt["sources"]["hyg"]["provider"] == "finmind" and receipt["sources"]["iei"]["provider"] == "yahoo"
    assert receipt["sources"]["hyg"]["primary_error"].startswith(
        "ValueError:training_us_credit_date_gap" if stale else "OSError:yahoo down")
    body = json.loads((tmp_path / "cap/raw/daily_price_full_vintage/us_credit/hyg.json").read_bytes())
    days = [datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat() for t in body["timestamp"]]
    # The same PIT cut as Yahoo: nothing on/after the end; Adj_Close, never Close.
    assert days[-1] == "2026-03-03" and days[0] == "2025-12-19"
    assert body["indicators"]["quote"][0]["close"][:3] == [70.0, 70.31, 70.32]
    assert receipt["sources"]["hyg"]["rows"] == len(days)


def test_a_finmind_sidecar_reads_back_like_a_yahoo_one(tmp_path):
    bucket, prep, days = capture()
    run = tmp_path / "cap"
    credit.write_us_credit_capture(run_dir=run, start=days[0], end=days[-1], fetch=yahoo_failing_for("HYG", "IEI"),
                                   fallback_fetch=finmind_fetch())
    folder = run / "raw/daily_price_full_vintage"
    bucket.values[f"{PRICE_ROOT}/{credit.RECEIPT}"] = (folder / credit.RECEIPT).read_bytes()
    for field in credit.SYMBOLS:
        bucket.values[f"{PRICE_ROOT}/{credit.FOLDER}/{field}.json"] = (folder / credit.FOLDER / f"{field}.json").read_bytes()
    block = mc.build_us_credit_block(bucket, prep)
    assert block["columns"] == CREDIT and sorted(block["values"]) == days


def test_both_providers_failing_is_todays_behavior(tmp_path, capsys):
    def finmind_down(symbol, start, end):
        raise OSError("finmind down")
    kwargs = dict(start="2026-02-02", end="2026-03-04", fetch=yahoo_failing_for("IEI"), fallback_fetch=finmind_down)
    with pytest.raises(OSError, match="yahoo down"):  # the primary's error, as before the fallback existed
        credit.write_us_credit_capture(run_dir=tmp_path / "cap", **kwargs)
    assert credit.write_us_credit_capture_soft(run_dir=tmp_path / "cap2", **kwargs) is None
    assert not (tmp_path / "cap2/raw/daily_price_full_vintage" / credit.RECEIPT).exists()
    out = capsys.readouterr().out
    assert "IEI FinMind fallback failed OSError: finmind down" in out and "[training-us-credit] skipped OSError" in out
    # A FinMind body without Adj_Close is a failure too (never the unadjusted Close).
    def no_adj(symbol, start, end):
        return [{k: v for k, v in row.items() if k != "Adj_Close"} for row in finmind_fetch()(symbol, start, end)]
    with pytest.raises(OSError, match="yahoo down"):
        credit.write_us_credit_capture(run_dir=tmp_path / "cap3", start="2026-02-02", end="2026-03-04",
                                       fetch=yahoo_failing_for("IEI"), fallback_fetch=no_adj)


def test_production_call_wires_yahoo_then_finmind(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(credit, "_network", yahoo_failing_for("HYG", "IEI"))
    monkeypatch.setattr(credit, "_finmind_network", finmind_fetch(calls))
    receipt = credit.write_us_credit_capture_soft(run_dir=tmp_path / "cap", start="2026-02-02", end="2026-03-04")
    assert calls == ["HYG", "IEI"] and {s["provider"] for s in receipt["sources"].values()} == {"finmind"}
