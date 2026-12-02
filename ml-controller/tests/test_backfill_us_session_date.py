"""US-DATE-ALIGN backfill derivation on the prod rows the 2026-11-23 audit flagged (values from D1/Yahoo)."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools" / "d1"))

import backfill_us_session_date as backfill  # noqa: E402

CLOSES = {
    "gspc": {"2026-03-24": 6520.0, "2026-03-25": 6591.89990234375, "2026-03-26": 6477.16015625,
             "2026-03-27": 6368.85009765625, "2026-08-26": 7675.7001953125, "2026-08-27": 7730.990234375,
             "2026-08-28": 7711.759765625, "2026-11-17": 7340.52978515625, "2026-11-18": 7323.6298828125,
             "2026-11-19": 7175.830078125},
    "sox": {"2026-03-25": 7967.75, "2026-03-26": 7585.8701171875, "2026-03-27": 7457.669921875,
            "2026-08-27": 11882.169921875, "2026-08-28": 11469.66015625, "2026-11-18": 9652.7998046875,
            "2026-11-19": 9419.7197265625},
}


def _row(date, gspc_close, gspc_return, sox_close, created_at):
    return {"date": date, "gspc_close": gspc_close, "gspc_return": gspc_return, "sox_close": sox_close,
            "created_at": created_at}


def test_legacy_us_keyed_row_is_its_own_session():
    got = backfill.derive(_row("2026-03-26", 6477.16015625, -0.0174, 7585.87060546875, "2026-03-26 22:30:23"), CLOSES)
    assert got == {"us_session_date": "2026-03-26", "method": "close_match", "rel_diff": 0.0}


def test_stale_vendor_bar_keeps_the_session_it_really_holds():
    # TW 08-31 (Mon) should hold US 08-28 (Fri) but Yahoo still served US 08-27.
    got = backfill.derive(_row("2026-08-31", 7730.990234375, 0.0072, 11882.169921875, "2026-08-30 22:30:08"), CLOSES)
    assert got["us_session_date"] == "2026-08-27" and got["method"] == "close_match"


def test_unfinalized_close_is_placed_by_its_own_return():
    # 22:30Z capture of US 11-18 before the final close (7323.63); its return is against US 11-17.
    got = backfill.derive(_row("2026-11-19", 7303.97998046875, -0.004979178037177872, 9607.271484375,
                               "2026-11-18 22:30:14"), CLOSES)
    assert got["us_session_date"] == "2026-11-18" and got["method"] == "unfinalized_close"


def test_capture_before_its_session_closed_stays_null():
    # 2026-03-27 00:34Z: measured against US 03-26, so it is US 03-27 before that session closed.
    got = backfill.derive(_row("2026-03-27", 6416.35009765625, -0.009388382736695589, 7487.40966796875,
                               "2026-03-27 00:34:58"), CLOSES)
    assert got["us_session_date"] is None and got["method"] == "unverifiable"


def test_plan_never_touches_producer_rows_and_sql_is_null_guarded():
    rows = [_row("2026-03-26", 6477.16015625, -0.0174, 7585.87060546875, "2026-03-26 22:30:23"),
            {**_row("2026-11-20", 7175.830078125, -0.0202, 9419.72265625, "2026-11-19 22:30:08"),
             "us_session_date": "2026-11-19"}]
    items = backfill.plan(rows, CLOSES)
    assert [i["date"] for i in items] == ["2026-03-26"]
    assert items[0]["available_at"] == "2026-03-26T22:30:23Z"
    sql = backfill.update_sql(items)
    assert ("UPDATE us_market_signals SET us_session_date='2026-03-26', available_at='2026-03-26T22:30:23Z' "
            "WHERE date='2026-03-26' AND us_session_date IS NULL;") in sql
