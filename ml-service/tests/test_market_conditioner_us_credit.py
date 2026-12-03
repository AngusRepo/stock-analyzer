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
    assert {f"{short}_mkt18" for short in ("lgbm", "et", "tabm")} <= set(mc.LIFECYCLE_SLOTS)
    assert mc.GPU_ARM_ORDER[-1] == "mkt18"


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
