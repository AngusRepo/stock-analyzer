"""US-DATE-ALIGN: market_env.history joins us_market_signals as of us_session_date < TW date."""
from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import payload_builder  # noqa: E402
from services.payload_builder import UsSessionAsOf  # noqa: E402

TW_DAYS = ["2026-03-24", "2026-03-25", "2026-03-26", "2026-03-27", "2026-03-30", "2026-03-31",
           "2026-04-01", "2026-04-13"]


def _us(date, session, available_at, *, gspc, vix=18.0, sentiment="neutral"):
    return {"date": date, "us_session_date": session, "available_at": available_at, "vix_close": vix,
            "hy_spread": 3.0, "hy_spread_chg": 0.0, "sox_return": 0.0, "gspc_return": gspc,
            "dxy_return": 0.0, "sentiment": sentiment}


# Legacy backfill: date = US session. Live producer: date = TW pre-open date, session = prior US day.
US_ROWS = [
    _us("2026-03-23", "2026-03-23", "2026-04-10T14:18:00Z", gspc=0.023),
    _us("2026-03-24", "2026-03-24", "2026-04-10T14:18:00Z", gspc=0.024),
    _us("2026-03-25", "2026-03-25", "2026-03-25T22:30:00Z", gspc=0.025, vix=41.0, sentiment="bearish"),
    _us("2026-03-26", "2026-03-26", "2026-03-26T22:30:00Z", gspc=0.026),
    _us("2026-03-27", None, "2026-03-27T00:34:58Z", gspc=0.999),           # unverifiable row
    _us("2026-03-28", "2026-03-27", "2026-03-27T22:30:00Z", gspc=0.0271),  # Saturday TW key
    _us("2026-03-30", "2026-03-27", "2026-03-29T22:30:00Z", gspc=0.0272, vix=40.5),  # Monday capture
    _us("2026-03-31", "2026-03-30", "2026-03-30T22:30:00Z", gspc=0.030),
]


def _visible(run_date):
    """The SQL filter: us_session_date < run_date (NULL compares false) AND date <= run_date."""
    rows = [r for r in US_ROWS if r["us_session_date"] and r["us_session_date"] < run_date and r["date"] <= run_date]
    return sorted(rows, key=lambda r: (r["us_session_date"], r["available_at"]))


def test_asof_takes_the_last_session_strictly_before_the_tw_date():
    asof = UsSessionAsOf(_visible("2026-12-31"))
    expected = {
        "2026-03-24": "2026-03-23",  # the same-date backfill row (US 03-24) is the future session
        "2026-03-25": "2026-03-24",
        "2026-03-26": "2026-03-25",
        "2026-03-27": "2026-03-26",
        "2026-03-30": "2026-03-27",
        "2026-03-31": "2026-03-30",
        "2026-04-01": "2026-03-30",  # no later row: the last session within seven days
        "2026-04-13": None,          # 14 days stale: left missing, as the sealed capture would fail
    }
    assert {day: asof.session_for(day) for day in TW_DAYS} == expected
    # Two rows hold US 03-27: TW 03-30 takes its own (latest visible) capture.
    assert asof.at("2026-03-30")["gspc_return"] == 0.0272
    assert asof.at("2026-03-30")["vix_close"] == 40.5
    # The unverifiable 03-27 row never enters.
    assert all(asof.at(day) is None or asof.at(day)["gspc_return"] != 0.999 for day in TW_DAYS)


def test_a_capture_keyed_after_the_tw_date_never_leaks_into_it():
    # 2026-08-31 kept the US 08-27 ^GSPC bar while its DXY was already US 08-28.
    rows = [_us("2026-08-27", "2026-08-26", "2026-08-26T22:30:00Z", gspc=0.0826),
            _us("2026-08-28", "2026-08-27", "2026-08-27T22:30:00Z", gspc=0.0827),
            _us("2026-08-31", "2026-08-27", "2026-08-30T22:30:00Z", gspc=0.0827, vix=33.0)]
    asof = UsSessionAsOf(rows)
    assert asof.at("2026-08-28")["vix_close"] == 18.0   # its own capture, not the later one
    assert asof.at("2026-08-31")["vix_close"] == 33.0   # the latest capture visible to 08-31
    # Without the 08-28 capture, TW 08-28 falls back to the earlier session instead of the future key.
    only_late = UsSessionAsOf([rows[0], rows[2]])
    assert only_late.session_for("2026-08-28") == "2026-08-26"
    assert only_late.session_for("2026-08-31") == "2026-08-27"


def _history(monkeypatch, run_date, risk_dates, etf_dates):
    seen = []

    def market_query(sql, params, **_kwargs):
        if "FROM us_market_signals" in sql:
            seen.append((sql, params))
            assert "us_session_date < ? AND date <= ?" in sql and params == [run_date, run_date]
            return _visible(params[0])
        if "advance_count AS advances" in sql or "sample_size" in sql or "advance_ratio, bull_alignment_pct" in sql:
            return []
        raise AssertionError(sql)

    def core_query(sql, params, **_kwargs):
        if "LIMIT 500" in sql:
            return [{"date": d, "twii_close": 20000.0 + i, "risk_score": 30, "risk_level": "yellow",
                     "market_bias_20d": 0.0, "foreign_consecutive_sell": 0, "foreign_net_5d": 0,
                     "limit_down_count": 0, "limit_down_pct": 0, "adl_value": 0, "adl_trend": "flat"}
                    for i, d in enumerate(risk_dates)]
        if "LIMIT 1" in sql:
            return []
        raise AssertionError(sql)

    monkeypatch.setattr(payload_builder.CORE_D1_CLIENT, "query", core_query)
    monkeypatch.setattr(payload_builder.MARKET_D1_CLIENT, "query", market_query)
    etf = [{"date": d, "close": 100.0 + i, "adj_close": 100.0 + i, "symbol": "0050"} for i, d in enumerate(etf_dates)]
    monkeypatch.setattr(payload_builder, "_load_market_symbol_price_rows",
                        lambda symbols, run_date, limit: list(reversed(etf)) if symbols == ["0050"] else [])
    monkeypatch.setattr(payload_builder, "_stored_risk_v1_level_cuts", lambda: (20.0, 40.0, 60.0, 80.0))
    monkeypatch.setattr(payload_builder.kv_client, "get_json", lambda key, default=None: default)
    env, *_ = payload_builder.load_market_env(run_date, include_pipeline_context=False)
    assert seen
    return env.history


def test_history_us_values_are_the_prior_session(monkeypatch):
    history = _history(monkeypatch, "2026-03-31", risk_dates=TW_DAYS[:6], etf_dates=[])
    assert history["2026-03-24"]["us_gspc_return"] == 0.023
    assert history["2026-03-26"]["us_gspc_return"] == 0.025
    assert history["2026-03-26"]["us_sentiment_score"] == -1.0
    assert history["2026-03-27"]["us_gspc_return"] == 0.026
    assert history["2026-03-30"]["us_gspc_return"] == 0.0272
    # Run date 03-31: the row holding US 03-31 or later is never visible (PIT); TW 03-31 sees US 03-30.
    assert history["2026-03-31"]["us_gspc_return"] == 0.030


def test_0050_fallback_risk_score_uses_the_asof_vix(monkeypatch):
    # TW 03-26 is a 0050-only date: its VIX is US 03-25 (41 -> +35), not the same-date US 03-26 row.
    history = _history(monkeypatch, "2026-03-27", risk_dates=[], etf_dates=["2026-03-26", "2026-03-27"])
    assert history["2026-03-26"]["risk_score"] == 35
    assert history["2026-03-27"]["risk_score"] == 5  # US 03-26 VIX 18 -> +5


class _Blob:
    def __init__(self, data):
        self.data = data

    def download_as_bytes(self):
        return self.data


class _Bucket:
    def __init__(self, files):
        self.files = files

    def blob(self, path):
        return _Blob(self.files[path])


def test_asof_matches_the_sealed_training_capture_owner_dates():
    """Same US sessions, same TW days: the D1 as-of join picks the session training uses."""
    from services.training_us_capture import SYMBOLS, read_us_quote_history
    us_days = ["2026-03-19", "2026-03-20", "2026-03-23", "2026-03-24", "2026-03-25", "2026-03-26",
               "2026-03-27", "2026-03-30", "2026-03-31", "2026-04-01", "2026-04-02"]
    tw_days = ["2026-03-23", "2026-03-24", "2026-03-25", "2026-03-26", "2026-03-27", "2026-03-30",
               "2026-03-31", "2026-04-01", "2026-04-02", "2026-04-07"]
    files, sources = {}, {}
    for field, symbol in SYMBOLS.items():
        body = {"meta": {"symbol": symbol},
                "timestamp": [int(datetime.fromisoformat(d + "T14:30:00+00:00").timestamp()) for d in us_days],
                "indicators": {"quote": [{"close": [100.0 + i for i in range(len(us_days))]}]}}
        raw = json.dumps(body).encode()
        files["cap/us_quotes/" + field + ".json"] = raw
        sources[field] = {"symbol": symbol, "sha256": hashlib.sha256(raw).hexdigest(), "rows": len(us_days)}
    files["cap/training_us_quotes.json"] = json.dumps(
        {"schema_version": "training-us-quotes-v1", "capture_id": "c", "end": tw_days[-1], "sources": sources,
         "hy_policy": "none"}).encode()
    _values, proof = read_us_quote_history(
        _Bucket(files), price_capture={"capture_manifest_path": "cap/manifest.json", "capture_id": "c"}, days=tw_days)
    # D1 rows as the backfill writes them: legacy keyed by US date, live keyed by the next TW date.
    rows = [{"us_session_date": d, "available_at": datetime.now(timezone.utc).isoformat()} for d in us_days]
    asof = UsSessionAsOf(rows)
    for day in tw_days:
        assert asof.session_for(day) == proof["owner_dates"][day]["gspc"], day
