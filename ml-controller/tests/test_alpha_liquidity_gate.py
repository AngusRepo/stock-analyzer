"""Relative liquidity buy ban (overlay A, Wei 2026-11-29; audits/l3-lowbeta-l4-lowmom-20261128 F15-F16).

A candidate whose lots20 (mean daily volume in lots over the pool's last 20 sessions, at least 15
observed) is below liquidityPoolMedianRatio x the day's scored-pool median lots20 is never bought.
"""
from __future__ import annotations

import math
import sys
from copy import deepcopy
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import alpha_framework as af  # noqa: E402
from services.alpha_framework import (  # noqa: E402
    LIQUIDITY_POOL_SCHEMA,
    build_alpha_context,
    build_liquidity_pool,
    build_risk_overlay,
    liquidity_gate,
    liquidity_pool_median_ratio,
    liquidity_pool_member,
    lots20,
    normalize_alpha_policy,
)

START = date(2026, 9, 1)


def _days(n, start=START):
    return [(start + timedelta(days=i)).isoformat() for i in range(n)]


def _payload(symbol, volumes, *, days=None, close=100.0):
    days = days or _days(len(volumes))
    return {"symbol": symbol, "prices": [
        {"date": d, "close": close, "adj_close": close, "open": close, "high": close * 1.005, "low": close * 0.995, "volume": v}
        for d, v in zip(days, volumes)], "indicators": [{}], "chips": []}


# ---------------------------------------------------------------- ratio (KV) parsing

@pytest.mark.parametrize("raw, expected", [(None, 1.0), (1, 1.0), (0.5, 0.5), (10, 10.0)])
def test_ratio_absent_is_the_default_and_valid_values_are_kept(raw, expected):
    assert liquidity_pool_median_ratio(raw) == expected
    overlay = {} if raw is None else {"liquidityPoolMedianRatio": raw}
    assert normalize_alpha_policy({"riskOverlay": overlay})["risk_overlay"]["liquidity_pool_median_ratio"] == expected


@pytest.mark.parametrize("raw", [0, 0.0, -1.0, 10.0001, math.nan, math.inf, -math.inf, True, False, "1.0", [1.0], {}])
def test_invalid_stored_ratio_raises_never_a_silent_default(raw):
    with pytest.raises(ValueError, match="alpha_policy_liquidity_pool_median_ratio_invalid"):
        liquidity_pool_median_ratio(raw)
    for key in ("liquidityPoolMedianRatio", "liquidity_pool_median_ratio"):
        with pytest.raises(ValueError, match="liquidity_pool_median_ratio_invalid"):
            normalize_alpha_policy({"riskOverlay": {key: raw}})
    payload = _payload("2330", [1e6] * 20)
    with pytest.raises(ValueError, match="liquidity_pool_median_ratio_invalid"):
        build_alpha_context({}, None, payload, "bull", policy={"riskOverlay": {"liquidityPoolMedianRatio": raw}},
                            liquidity_pool=build_liquidity_pool([payload]))


def test_retired_absolute_rule_is_gone():
    overlay = normalize_alpha_policy({"riskOverlay": {"liquidityLowVolume": 1e12}})["risk_overlay"]
    assert "liquidity_low_volume" not in overlay and "liquidity_low_volume" not in af.DEFAULT_ALPHA_POLICY["risk_overlay"]
    # A stored legacy value bans nothing: a name far below 1e12 shares but at the pool median is bought.
    payload = _payload("2330", [1e4] * 20)
    ctx = build_alpha_context({}, None, payload, "bull", policy={"riskOverlay": {"liquidityLowVolume": 1e12}},
                              liquidity_pool=build_liquidity_pool([payload]))
    assert ctx.risk_overlay.skip is False and ctx.risk_overlay.liquidity_level != "low"


# ---------------------------------------------------------------- lots20

def test_lots20_is_the_mean_volume_in_lots_over_the_pool_sessions():
    days = _days(25)
    payload = _payload("A", [1000.0 * (i + 1) for i in range(25)], days=days)
    value, observed = lots20(payload, days[-20:])
    assert observed == 20 and value == pytest.approx(sum(range(6, 26)) / 20)


def test_lots20_needs_fifteen_observations_in_the_window():
    days = _days(20)
    fourteen = _payload("A", [2000.0] * 14, days=days[-14:])
    fifteen = _payload("B", [2000.0] * 15, days=days[-15:])
    assert lots20(fourteen, days) == (None, 14)
    assert lots20(fifteen, days) == (pytest.approx(2.0), 15)


@pytest.mark.parametrize("bad", [None, math.nan, math.inf, -5.0, True, "1000"])
def test_lots20_skips_missing_or_invalid_volumes_never_zero_fills(bad):
    days = _days(20)
    volumes = [3000.0] * 20
    volumes[0] = bad
    value, observed = lots20(_payload("A", volumes, days=days), days)
    assert observed == 19 and value == pytest.approx(3.0)
    volumes = [bad] * 6 + [3000.0] * 14
    assert lots20(_payload("A", volumes, days=days), days) == (None, 14)


def test_lots20_zero_volume_is_an_observation():
    days = _days(20)
    value, observed = lots20(_payload("A", [0.0] * 10 + [2000.0] * 10, days=days), days)
    assert observed == 20 and value == pytest.approx(1.0)


def test_lots20_is_ex_ante_and_a_suspended_name_does_not_reach_back():
    days = _days(30)
    # Bars after the signal date are never read.
    late = _payload("A", [1000.0] * 20 + [9e9] * 10, days=days)
    pool = build_liquidity_pool([late], signal_date=days[19])
    assert pool["sessions"] == days[:20] and pool["signal_date"] == days[19]
    assert lots20(late, pool["sessions"], days[19]) == (pytest.approx(1.0), 20)
    # A name suspended for the last 8 pool sessions: 12 observations, no lots20 (not an older window).
    active = _payload("B", [1000.0] * 30, days=days)
    halted = _payload("C", [5e6] * 22, days=days[:22])
    pool = build_liquidity_pool([active, halted])
    assert pool["sessions"] == days[-20:]
    assert lots20(halted, pool["sessions"]) == (None, 12)


def test_duplicate_dates_keep_the_last_row():
    days = _days(20)
    payload = _payload("A", [1000.0] * 20, days=days)
    payload["prices"].append({"date": days[-1], "close": 100.0, "volume": 21000.0})
    assert lots20(payload, days)[0] == pytest.approx(2.0)


# ---------------------------------------------------------------- pool and gate

def test_pool_median_over_names_with_lots20_and_nan_names_do_not_count():
    pool = build_liquidity_pool([_payload("A", [1e3] * 20), _payload("B", [3e3] * 20), _payload("C", [5e3] * 20),
                                 _payload("D", [None] * 20), None])
    assert pool["schema_version"] == LIQUIDITY_POOL_SCHEMA
    assert pool["pool_size"] == 5 and pool["pool_lots20_observed"] == 3 and pool["pool_median_lots20"] == 3.0
    even = build_liquidity_pool([_payload(s, [v] * 20) for s, v in (("A", 1e3), ("B", 2e3), ("C", 4e3), ("D", 8e3))])
    assert even["pool_median_lots20"] == 3.0


@pytest.mark.parametrize("payloads", [[], [None, None], [_payload("A", [None] * 20)], [_payload("A", [1e6] * 10)]])
def test_empty_or_unmeasurable_pool_blocks_every_name(payloads):
    pool = build_liquidity_pool(payloads)
    assert pool["pool_median_lots20"] is None
    record = liquidity_gate(_payload("Z", [1e9] * 20), pool, 1.0)
    assert record["status"] == "blocked" and record["reason"] == "pool_median_unavailable"
    assert record["pool_median_lots20"] is None and record["threshold_lots"] is None


def test_gate_compares_lots20_with_ratio_times_pool_median():
    names = {"A": 1e6, "B": 2e6, "C": 3e6, "D": 4e6, "E": 5e6}
    payloads = {s: _payload(s, [v] * 20) for s, v in names.items()}
    pool = build_liquidity_pool(list(payloads.values()))
    assert pool["pool_median_lots20"] == 3000.0
    verdicts = {s: liquidity_gate(p, pool, 1.0) for s, p in payloads.items()}
    assert {s: r["status"] for s, r in verdicts.items()} == {
        "A": "blocked", "B": "blocked", "C": "admitted", "D": "admitted", "E": "admitted"}
    b = verdicts["B"]
    assert b["reason"] == "lots20_below_pool_median_ratio"
    assert b["lots20"] == 2000.0 and b["pool_median_lots20"] == 3000.0 and b["threshold_lots"] == 3000.0
    assert b["ratio"] == 1.0 and b["lots20_to_pool_median"] == pytest.approx(2 / 3, abs=1e-6)
    assert b["lots20_observations"] == 20 and b["window_sessions"] == 20 and b["min_sessions"] == 15
    assert b["pool_size"] == 5 and b["pool_lots20_observed"] == 5 and b["window_end"] == _days(20)[-1]
    assert verdicts["C"]["reason"] is None            # exactly at the median is admitted
    half = {s: liquidity_gate(p, pool, 0.5)["status"] for s, p in payloads.items()}
    assert half == {"A": "blocked", "B": "admitted", "C": "admitted", "D": "admitted", "E": "admitted"}


def test_a_zero_pool_median_blocks_instead_of_admitting_dead_names():
    days = _days(20)
    dead = [_payload(s, [0.0] * 20, days=days) for s in ("A", "B")]
    pool = build_liquidity_pool(dead + [_payload("C", [5e6] * 20, days=days)])
    assert pool["pool_median_lots20"] == 0.0
    record = liquidity_gate(dead[0], pool, 1.0)
    assert record["status"] == "blocked" and record["reason"] == "pool_median_unavailable"
    for bad in (math.nan, -1.0, "3000"):
        record = liquidity_gate(dead[0], {**pool, "pool_median_lots20": bad}, 1.0)
        assert record["reason"] == "pool_median_unavailable" and record["pool_median_lots20"] is None
        assert record["lots20_to_pool_median"] is None and record["threshold_lots"] is None


def test_null_camel_ratio_falls_through_to_snake_like_the_worker():
    read = lambda overlay: normalize_alpha_policy({"riskOverlay": overlay})["risk_overlay"]["liquidity_pool_median_ratio"]
    assert read({"liquidityPoolMedianRatio": None, "liquidity_pool_median_ratio": 0.5}) == 0.5
    assert read({"liquidityPoolMedianRatio": 0.8, "liquidity_pool_median_ratio": 0.5}) == 0.8
    with pytest.raises(ValueError, match="liquidity_pool_median_ratio_invalid"):
        read({"liquidityPoolMedianRatio": None, "liquidity_pool_median_ratio": -3})


def test_gate_without_a_pool_blocks():
    payload = _payload("A", [1e9] * 20)
    for pool in (None, {}, {"schema_version": "other"}):
        assert liquidity_gate(payload, pool, 1.0) == {
            "schema_version": LIQUIDITY_POOL_SCHEMA, "ratio": 1.0, "status": "blocked", "reason": "liquidity_pool_missing"}
    overlay = build_risk_overlay(payload)
    assert overlay.skip is True and overlay.liquidity_level == "low"
    assert overlay.liquidity_gate["reason"] == "liquidity_pool_missing"


def test_gate_with_too_few_sessions_blocks_the_name():
    days = _days(20)
    pool = build_liquidity_pool([_payload("A", [1e6] * 20, days=days), _payload("B", [1e6] * 20, days=days)])
    young = _payload("N", [9e9] * 14, days=days[-14:])
    record = liquidity_gate(young, pool, 1.0)
    assert record["reason"] == "lots20_unavailable" and record["lots20"] is None and record["lots20_observations"] == 14


# ---------------------------------------------------------------- overlay integration

def test_overlay_skips_the_banned_name_and_records_why():
    liquid, illiquid = _payload("A", [5e6] * 30), _payload("B", [1e5] * 30)
    pool = build_liquidity_pool([liquid, illiquid, _payload("C", [3e6] * 30)])
    banned = build_risk_overlay(illiquid, liquidity_pool=pool)
    assert banned.skip is True and banned.liquidity_level == "low" and "low_liquidity" in banned.flags
    assert banned.penalty >= af.DEFAULT_ALPHA_POLICY["risk_overlay"]["low_liquidity_penalty"]
    assert banned.to_dict()["liquidity_gate"]["reason"] == "lots20_below_pool_median_ratio"
    kept = build_risk_overlay(liquid, liquidity_pool=pool)
    assert kept.skip is False and kept.liquidity_level == "normal" and kept.liquidity_gate["status"] == "admitted"


def test_thin_tier_is_unchanged_and_never_a_ban():
    thin = _payload("A", [100_000.0] * 30)       # 1280-row median 100,000 shares < liquidityThinVolume 250,000
    overlay = build_risk_overlay(thin, liquidity_pool=build_liquidity_pool([thin]))
    assert overlay.liquidity_level == "thin" and overlay.skip is False and "thin_liquidity" in overlay.flags


def test_alpha_context_caps_sizing_for_the_banned_name():
    liquid, illiquid = _payload("A", [5e6] * 30), _payload("B", [1e5] * 30)
    pool = build_liquidity_pool([liquid, illiquid])
    ctx = build_alpha_context({}, {"forecast_pct": 0.0}, illiquid, "bull", liquidity_pool=pool)
    assert ctx.risk_overlay.skip is True
    assert ctx.sizing_multiplier <= af.DEFAULT_ALPHA_POLICY["risk_overlay"]["skip_sizing_cap"]


def _rec(symbol):
    return {"id": 1, "date": "2026-09-30", "symbol": symbol, "name": symbol, "sector": "S", "industry": "I",
            "score_components": {"version": "score_v2", "seedComponents": {
                "chipFlowSeed40": 10.0, "technicalSeed30": 10.0, "screenerMomentumSeed20": 0.0,
                "mlEdgeSeed30": 0.0, "personaAlphaSeed": 0.0},
                "weights": {"mlEdge": 25, "chipFlow": 25, "technicalStructure": 25, "fundamentalQuality": 25,
                            "newsTheme": 0},
                "components": {"mlEdge": 0.0, "chipFlow": 5.0, "technicalStructure": 5.0, "fundamentalQuality": 0.0,
                               "newsTheme": 0.0}, "total": 10.0, "alphaAdjustment": 0.0, "finalScore": 10.0}}


def _prediction(score=0.1, role="pool"):
    return {"r33_rank_evidence": {"role": role, "score": score}, "signal": "BUY", "confidence": 0.7, "forecast_pct": 0.02, "entry_price": 100.0, "stop_loss": 95.0,
            "target1": 105.0, "target2": 110.0, "ensemble_v2": {
                "signal": "BUY", "confidence": 0.7, "forecast_pct": 0.02, "signal_source": "active8_ensemble_artifact",
                "probability_positive_net_return": 0.7, "artifact_checksum": "b" * 64, "validation": {"decision": "PASS"}}}


@pytest.mark.parametrize("evidence,member", [
    ({"role": "pool", "score": -1.5}, True),
    ({"role": "pool", "score": 0}, True),
    ({"role": "pool", "score": None, "unscored_reason": "no_model_available"}, False),
    ({"role": "pool", "score": math.nan}, False),
    ({"role": "pool", "score": math.inf}, False),
    ({"role": "pool", "score": True}, False),
    ({"role": "pool", "score": "0.1"}, False),
    ({"role": "holding_outside_pool", "score": 0.1}, False),
    ({"score": 0.1}, False),
    (None, False),
    ("pool", False),
])
def test_pool_members_are_the_names_the_rank_pool_scored(evidence, member):
    assert liquidity_pool_member(evidence) is member


def test_recommendations_judge_every_name_against_the_scored_pool():
    from services.recommendation_service import filter_and_score_recommendations
    days = _days(30)
    volumes = {"1101": 1e5, "1102": 2e6, "1103": 3e6, "1104": 4e6, "1105": 5e6, "1106": 9e6, "1107": 8e6}
    recs = [_rec(s) for s in volumes]
    payloads = [_payload(s, [v] * 30, days=days) for s, v in volumes.items()]
    # Pool = names the R33 rank pool scored (1101-1104). 1105 has no prediction, 1106 no score and
    # 1107 is a held name outside the pool: all are judged against the pool, none sets its median.
    predictions = {s: _prediction() for s in list(volumes)[:4]}
    predictions["1106"] = _prediction(score=None)
    predictions["1107"] = _prediction(role="holding_outside_pool")
    final, _ = filter_and_score_recommendations(recs, predictions, payloads, regime_label="bull", run_date=days[-1])
    gates = {row["symbol"]: row["alpha_context"]["risk_overlay"]["liquidity_gate"] for row in final}
    assert set(gates) == {"1101", "1102", "1103", "1104", "1106", "1107"}     # 1105: no prediction, filtered
    assert {g["pool_median_lots20"] for g in gates.values()} == {2500.0}
    assert {g["pool_size"] for g in gates.values()} == {4}
    assert {s: g["status"] for s, g in gates.items() if s in {"1101", "1102", "1103", "1104"}} == {
        "1101": "blocked", "1102": "blocked", "1103": "admitted", "1104": "admitted"}
    assert gates["1106"]["status"] == gates["1107"]["status"] == "admitted"
    skips = {row["symbol"]: row["alpha_context"]["risk_overlay"]["skip"] for row in final}
    assert {s: skips[s] for s in ("1101", "1102", "1103", "1104")} == {
        "1101": True, "1102": True, "1103": False, "1104": False}     # overlay skip -> L4 forbidden_buys
    from graphs.daily_pipeline_v2 import liquidity_gate_summary
    summary = liquidity_gate_summary(final)
    assert summary["judged"] == len(final) and summary["by_reason"]["lots20_below_pool_median_ratio"] == 2
    assert summary["pools"] == [{"schema_version": LIQUIDITY_POOL_SCHEMA, "ratio": 1.0, "pool_median_lots20": 2500.0,
                                 "threshold_lots": 2500.0, "pool_size": 4, "pool_lots20_observed": 4,
                                 "window_start": days[-20], "window_end": days[-1]}]


def test_recommendations_without_a_scored_pool_block_every_name():
    from services.recommendation_service import filter_and_score_recommendations
    days = _days(30)
    recs = [_rec(s) for s in ("1101", "1102")]
    payloads = [_payload(s, [3e6] * 30, days=days) for s in ("1101", "1102")]
    predictions = {s: _prediction(score=None) for s in ("1101", "1102")}
    final, _ = filter_and_score_recommendations(recs, predictions, payloads, regime_label="bull", run_date=days[-1])
    reasons = {row["alpha_context"]["risk_overlay"]["liquidity_gate"]["reason"] for row in final}
    assert final and reasons == {"pool_median_unavailable"}


def test_summary_counts_every_non_admitted_reason_as_blocked():
    from graphs.daily_pipeline_v2 import liquidity_gate_summary

    def row(gate):
        return {"alpha_context": {"risk_overlay": {} if gate is None else {"liquidity_gate": gate}}}

    pool = {"schema_version": LIQUIDITY_POOL_SCHEMA, "ratio": 1.0, "pool_median_lots20": 10.0}
    rows = [row({**pool, "status": "admitted", "reason": None}),
            row({**pool, "status": "blocked", "reason": "lots20_below_pool_median_ratio"}),
            row({**pool, "status": "blocked", "reason": "lots20_unavailable"}),
            row(None), {"alpha_context": None}]
    summary = liquidity_gate_summary(rows)
    assert (summary["judged"], summary["admitted"], summary["blocked"]) == (3, 1, 2)
    assert summary["by_reason"] == {"admitted": 1, "lots20_below_pool_median_ratio": 1, "lots20_unavailable": 1}
    assert len(summary["pools"]) == 1


def test_backtest_candidates_form_the_day_pool():
    from services.backtest_engine import Candidate, apply_alpha_framework_to_candidates
    days = _days(30)
    payloads = {s: _payload(s, [v] * 30, days=days) for s, v in (("A", 1e5), ("B", 3e6), ("C", 5e6))}
    candidates = [Candidate(symbol=s, date=days[-1], close=100.0, industry="x", base_score=1.0, chip_score=1.0,
                            tech_score=0.0, momentum_score=0.0, combined_score=1.0) for s in payloads]
    out = apply_alpha_framework_to_candidates(deepcopy(candidates), alpha_policy={"allocation": {"slateSize": 3}},
                                              regime_label="bull", payload_by_symbol=payloads, slate_size=3)
    gates = {c.symbol: c.alpha_context["risk_overlay"]["liquidity_gate"] for c in out}
    assert gates["A"]["reason"] == "lots20_below_pool_median_ratio" and gates["A"]["pool_median_lots20"] == 3000.0
    assert gates["B"]["status"] == gates["C"]["status"] == "admitted"


def test_backtest_screener_replay_dates_every_bar(monkeypatch):
    import numpy as np
    import polars as pl
    from services import backtest_engine as be
    days = _days(30)
    vols = {"A": 1e5, "B": 3e6, "C": 5e6}

    class Dataset:
        stocks = pl.DataFrame({"symbol": list(vols), "sector": ["x", "y", "z"]})

        def get_universe_at(self, day):
            return set(vols)

        def get_price_history_np(self, symbol, day, lookback):
            flat = np.full(30, 100.0)
            return {"n": 30, "dates": np.array(days), "open": flat, "high": flat, "low": flat, "close": flat,
                    "volume": np.full(30, vols[symbol])}

        def get_chip_history_np(self, *args, **kwargs):
            return None

    seen = {}

    def capture(candidates, **kwargs):
        seen.update(kwargs["payload_by_symbol"])
        return candidates

    monkeypatch.setattr(be, "_calc_market_return_5d", lambda dataset, day: 0.0)
    monkeypatch.setattr(be, "score_multi_factor_np", lambda *args: (1.0, 1.0, 0.0, 0.0, []))
    monkeypatch.setattr(be, "apply_alpha_framework_to_candidates", capture)
    be.replay_screener_for_date(Dataset(), days[-1], be.ScreenerParams(min_daily_turnover=0), be.RankingParams(),
                                alpha_policy={"allocation": {"slateSize": 3}})
    assert set(seen) == set(vols) and all([bar["date"] for bar in seen[s]["prices"]] == days for s in vols)
    pool = build_liquidity_pool(list(seen.values()), signal_date=days[-1])
    assert pool["pool_median_lots20"] == 3000.0 and pool["pool_lots20_observed"] == 3
