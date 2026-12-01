"""TAIFEX night session date semantic on real TAIFEX futDataDown rows (TX, 2026)."""
import csv
import importlib.util
from pathlib import Path

import pytest

from app.features import NIGHT_SESSION_COLS
from app.taifex_night import (night_session_features, night_sessions, open_date_for,
                              parse_taifex_daily_csv, trade_date_for_open, trading_days)

FIXTURE = Path(__file__).parent / "fixtures" / "taifex_tx_daily_sample.csv"
# Three contiguous TAIFEX report windows: Lunar New Year, typhoon closure, Friday -> Monday.
WINDOWS = ("2026-02", "2026-10", "2026-11")


@pytest.fixture(scope="module")
def rows():
    return parse_taifex_daily_csv(FIXTURE.read_text(encoding="utf-8"))


def window(rows, prefix):
    return [r for r in rows if r["trade_date"].startswith(prefix)]


@pytest.fixture(scope="module")
def sessions(rows):
    return {s["trade_date"]: s for p in WINDOWS for s in night_sessions(window(rows, p))}


def test_ordinary_day_session_is_keyed_on_the_next_trading_day(sessions):
    s = sessions["2026-11-26"]
    assert (s["open_date"], s["closes_at"]) == ("2026-11-25", "2026-11-26T05:00:00+08:00")
    # 盤後 38397 is quoted against the 11/25 regular settlement 38123 (+274, +0.72%).
    assert (s["close"], s["ref_price"], s["contract_month"]) == (38397, 38123, "202612")
    assert s["change_pct"] == pytest.approx(274 / 38123 * 100, abs=1e-4)
    assert s["range_pct"] == pytest.approx((38397 - 35933) / 38123 * 100, abs=1e-4)


def test_friday_session_lands_on_monday_never_saturday(sessions):
    s = sessions["2026-11-30"]
    assert (s["open_date"], s["closes_at"]) == ("2026-11-27", "2026-11-28T05:00:00+08:00")
    assert (s["close"], s["ref_price"]) == (39153, 39350)  # Friday settlement 39350
    assert not [d for d in sessions if d in ("2026-11-28", "2026-11-29")]


@pytest.mark.parametrize("trade_date,open_date,close,change_pct", [
    # Lunar New Year closure; TX202602 (expiry moved to 2/23 by the closure) is the most traded.
    ("2026-02-23", "2026-02-11", 33969, 283 / 33686 * 100),
    ("2026-10-27", "2026-10-22", 45654, -580 / 46234 * 100),  # typhoon 10/23, weekend, 10/26 holiday
])
def test_pre_closure_session_lands_on_the_first_trading_day_after(sessions, trade_date, open_date, close, change_pct):
    s = sessions[trade_date]
    assert (s["open_date"], s["close"]) == (open_date, close)
    assert s["change_pct"] == pytest.approx(change_pct, abs=1e-4)


def test_every_session_is_quoted_against_its_open_date_settlement(rows, sessions):
    # Independent check of open_date: TAIFEX quotes each 盤後 move against the settlement of
    # the regular session on the day the night session opened.
    settle = {(r["trade_date"], r["contract_month"]): r["settlement"] for r in rows if r["session"] == "day"}
    assert len(sessions) == 10
    for s in sessions.values():
        assert s["ref_price"] == settle[(s["open_date"], s["contract_month"])], s["trade_date"]


def test_mis_open_date_maps_to_the_taifex_trade_date(rows, sessions):
    # Worker fixtures/prod: MIS CDate is the opening date of the same sessions.
    calendar = trading_days(rows)
    for cdate, last_price, trade_date in [("2026-11-26", 39492, "2026-11-27"),  # prod 11/27 news report
                                          ("2026-10-22", 45654, "2026-10-27"),  # premarketEvidence.test.ts
                                          ("2026-11-27", None, "2026-11-30"),
                                          ("2026-02-11", None, "2026-02-23")]:
        assert trade_date_for_open(cdate, calendar) == trade_date
        assert open_date_for(trade_date, calendar) == cdate
        if last_price is not None:
            assert sessions[trade_date]["close"] == last_price


def test_calendar_comes_from_the_report_and_spreads_are_dropped(rows, sessions):
    assert "2026-02-12" not in trading_days(rows) and "2026-10-23" not in trading_days(rows)
    assert not [r for r in rows if "/" in r["contract_month"]]
    # The first trade_date has no earlier trading day in the report: no official open_date, dropped.
    assert min(trading_days(rows)) == "2026-02-10" and "2026-02-10" not in sessions
    # Expiry week: the most traded month wins (10/21 TX202610 expiry -> 202611 afterwards).
    assert sessions["2026-10-22"]["contract_month"] == "202611"


def test_report_missing_a_trading_day_fails_closed(rows):
    # Stitching Feb and Oct makes 2026-02-24 look like the day before 2026-10-20.
    with pytest.raises(ValueError, match="taifex_night_open_date_mismatch:2026-10-20:2026-02-24"):
        night_sessions(window(rows, "2026-02") + window(rows, "2026-10"))


def test_report_missing_one_day_fails_on_the_settlement_value(rows):
    # 11/26 absent: 11/25 looks like 11/27's open day, but the 11/27 session (39492, +0) is quoted
    # against the 11/26 settlement 39492, not the 11/25 one (38123).
    nov = [r for r in window(rows, "2026-11") if r["trade_date"] != "2026-11-26"]
    with pytest.raises(ValueError, match="taifex_night_open_date_mismatch:2026-11-27:2026-11-25"):
        night_sessions(nov)


def test_calendar_takes_only_regular_session_rows(rows):
    # A night row on a date with no regular session is not a trading day (e.g. a closure FinLab
    # booked on 2026-07-10); it must not join the calendar.
    nov = [r for r in window(rows, "2026-11") if not (r["trade_date"] == "2026-11-27" and r["session"] == "day")]
    with pytest.raises(ValueError, match="taifex_night_trade_date_not_trading_day:2026-11-27"):
        night_sessions(nov)


def test_feature_date_reads_its_own_trade_date_and_missing_is_unavailable(sessions):
    out = night_session_features(list(sessions.values()), ["2026-11-26", "2026-11-30", "2026-02-12"])
    assert set(out["2026-11-26"]) == set(NIGHT_SESSION_COLS)
    assert out["2026-11-26"]["taifex_night_available"] == 1.0
    assert out["2026-11-26"]["taifex_night_change_pct"] == sessions["2026-11-26"]["change_pct"]
    assert out["2026-11-30"]["taifex_night_change_pct"] == sessions["2026-11-30"]["change_pct"]
    assert out["2026-02-12"] == {c: 0.0 for c in NIGHT_SESSION_COLS}


def test_session_not_closed_before_the_feature_date_open_fails_closed(sessions):
    # The old script keyed the session on open_date (and label_date = +1 calendar day);
    # a session keyed on the day it opens is only known after that day's K(t).
    s = dict(sessions["2026-11-30"], trade_date="2026-11-27")
    with pytest.raises(ValueError, match="taifex_night_not_available_before_open:2026-11-27"):
        night_session_features([s], ["2026-11-27"])


def test_non_csv_response_fails_instead_of_writing_an_empty_history():
    with pytest.raises(ValueError, match="taifex_daily_csv_header_missing"):
        parse_taifex_daily_csv("<!DOCTYPE HTML PUBLIC>\n<head></head>")


def test_history_script_writes_trade_date_rows(tmp_path, monkeypatch, rows):
    path = Path(__file__).resolve().parents[1] / "scripts" / "fetch_taifex_history.py"
    spec = importlib.util.spec_from_file_location("fetch_taifex_history", path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    spans = list(script.windows(*map(__import__("datetime").date.fromisoformat, ("2026-01-01", "2026-03-31"))))
    assert all((hi - lo).days <= 27 for lo, hi in spans) and spans[0][0].isoformat() == "2026-01-01"
    assert spans[-1][1].isoformat() == "2026-03-31"
    seen = []
    monkeypatch.setattr(script, "fetch_window", lambda lo, hi: seen.append((lo, hi)) or (window(rows, "2026-11") if not seen[1:] else []))
    monkeypatch.setattr(script.time, "sleep", lambda s: None)
    out = tmp_path / "night.csv"
    monkeypatch.setattr("sys.argv", ["x", "--start", "2026-11-26", "--end", "2026-11-30", "--output", str(out)])
    script.main()
    assert seen[0][0].isoformat() == "2026-10-26"  # LEAD_DAYS before --start
    got = list(csv.DictReader(out.open(encoding="utf-8")))
    assert [(r["trade_date"], r["open_date"]) for r in got] == [
        ("2026-11-26", "2026-11-25"), ("2026-11-27", "2026-11-26"), ("2026-11-30", "2026-11-27")]
    assert "label_date" not in got[0]
