"""KD-03: walk-forward dispatch cuts one HMM contract env per window at its train_end, from the live producer."""
import hashlib
import json
from datetime import date, timedelta

import pytest

from services import hmm_market_inputs as hmi
from services.hmm_input_contract import SOURCE, validate_environment

VERIFIED_FROM = "2026-07-27"  # first market_risk_quality_v1 session in production
# One window before verified risk, one with too few verified sessions, three the HMM can train on.
TRAIN_ENDS = {0: "2026-05-29", 1: "2026-08-14", 2: "2026-09-15", 3: "2026-10-15", 4: "2026-11-13"}


def sessions():
    day, out = date(2026, 2, 2), []
    while day <= date(2026, 11, 27):
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += timedelta(days=1)
    return out


def tables():
    days = sessions()
    prices = [{"date": d, "close": 20000 + 300 * ((i * 7) % 11) + 15 * i, "source": SOURCE} for i, d in enumerate(days)]
    risks = []
    for i, d in enumerate(days):
        if d < VERIFIED_FROM:
            continue
        score = 20 + (i * 13) % 60
        raw = json.dumps({"date": d, "status": "complete", "upper_score": score, "known_score": score})
        risks.append({"date": d, "risk_score": score, "vix": None, "quality_version": "market-risk-quality-v1",
                      "quality_status": "complete", "quality_known_score": score, "quality_upper_score": score,
                      "quality_checksum": hashlib.sha256(raw.encode()).hexdigest(), "quality_json": raw})
    return {"sessions": days, "prices": prices, "risks": risks}


class FakeD1:
    """Answers the five producer queries like D1 (date <= bound, newest first, LIMIT) and records each bound."""

    def __init__(self, data, bounds):
        self.data, self.bounds = data, bounds

    def query(self, sql, params):
        bound = params[-1]
        self.bounds.append(bound)

        def upto(rows, key, limit):
            return sorted((r for r in rows if r[key] <= bound), key=lambda r: r[key], reverse=True)[:limit]
        if "MAX(r.date)" in sql:
            dates = [r["date"] for r in self.data["risks"] if r["date"] <= bound]
            return [{"date": max(dates) if dates else None}]
        if "canonical_market_index_daily" in sql:
            return upto(self.data["prices"], "date", 1200)
        if "market_trading_sessions" in sql:
            return upto([{"session_date": d} for d in self.data["sessions"]], "session_date", 1200)
        if "market_risk_quality_v1" in sql:
            return upto(self.data["risks"], "date", 600)
        return []  # market_breadth, us_market_signals: annotations, not HMM features


def load(monkeypatch, data, train_ends=TRAIN_ENDS):
    bounds = []
    monkeypatch.setattr(hmi, "CORE", FakeD1(data, bounds))
    monkeypatch.setattr(hmi, "MARKET", FakeD1(data, bounds))
    return hmi.load_hmm_window_envs(train_ends), bounds


def test_every_window_with_verified_sessions_gets_its_history(monkeypatch):
    out, _ = load(monkeypatch, tables())
    for wid in (2, 3, 4):
        env = out[str(wid)]["env"]
        validate_environment(env)
        assert out[str(wid)]["history_days"] == len(env["history"]) >= 30
        assert min(env["history"]) == VERIFIED_FROM
    assert out["2"]["history_days"] < out["3"]["history_days"] < out["4"]["history_days"]
    # No verified session at all, then fewer than the contract's 20: reported with the reason, never padded.
    assert out["0"] == {"status": "not_trained", "history_days": 0,
                        "reason": "ValueError:HMM_INPUT_QUALIFIED_SESSION_MISSING"}
    assert out["1"]["status"] == "not_trained" and "HMM_INPUT_HISTORY_INCOMPLETE_OR_STALE" in out["1"]["reason"]


def test_no_window_reads_or_holds_anything_after_its_train_end(monkeypatch):
    for wid, train_end in TRAIN_ENDS.items():
        out, bounds = load(monkeypatch, tables(), {wid: train_end})
        assert bounds and max(b[:10] for b in bounds) <= train_end  # every D1 read is bounded by the cut (us capture: 00:00Z of it)
        if "env" in out[str(wid)]:
            env = out[str(wid)]["env"]
            assert env["requested_run_date"] <= train_end and max(env["history"]) <= train_end
            # Rewriting every price and risk score after the cut leaves the window's input bit-identical.
            future = tables()
            for row in future["prices"]:
                if row["date"] > train_end:
                    row["close"] *= 2
            for row in future["risks"]:
                if row["date"] > train_end:
                    row["risk_score"] = row["quality_known_score"] = row["quality_upper_score"] = 99
            again, _ = load(monkeypatch, future, {wid: train_end})
            assert again[str(wid)]["env"]["hmm_input_checksum"] == env["hmm_input_checksum"]


def test_window_cut_equals_the_live_producer_on_that_day(monkeypatch):
    data = tables()
    out, _ = load(monkeypatch, data, {3: TRAIN_ENDS[3]})
    assert out["3"]["env"] == hmi.load_hmm_market_env(TRAIN_ENDS[3])


def test_a_d1_outage_reports_every_window_and_never_raises(monkeypatch):
    class Down:
        def query(self, *a):
            raise RuntimeError("d1 unavailable")
    monkeypatch.setattr(hmi, "CORE", Down())
    monkeypatch.setattr(hmi, "MARKET", Down())
    out = hmi.load_hmm_window_envs(TRAIN_ENDS)
    assert {k: v["reason"] for k, v in out.items()} == {str(k): "RuntimeError:d1 unavailable" for k in TRAIN_ENDS}


@pytest.mark.parametrize("train_end", ["2026-09-13", "2026-09-14"])  # Sunday, then the Monday session
def test_non_session_train_end_cuts_at_the_last_verified_session(monkeypatch, train_end):
    out, _ = load(monkeypatch, tables(), {0: train_end})
    assert out["0"]["hmm_input_date"] == ("2026-09-11" if train_end == "2026-09-13" else "2026-09-14")
