from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.backtest_engine import Candidate, apply_alpha_framework_to_candidates  # noqa: E402


def _candidate(symbol: str, score: float) -> Candidate:
    return Candidate(
        symbol=symbol,
        date="2026-01-10",
        close=100.0,
        industry="semi",
        base_score=score,
        chip_score=score,
        tech_score=0.0,
        momentum_score=0.0,
        combined_score=score,
    )


def _payload(closes: list[float], volumes: list[float]) -> dict:
    return {
        "prices": [
            {"close": close, "adj_close": close, "high": close, "low": close, "volume": volume}
            for close, volume in zip(closes, volumes)
        ],
    }


def test_alpha_framework_allocation_changes_backtest_candidate_selection():
    breakout = _candidate("2330", 10.0)
    defensive = _candidate("0050", 5.0)

    out = apply_alpha_framework_to_candidates(
        [breakout, defensive],
        alpha_policy={
            "allocation": {
                "slateSize": 1,
                "weights": {
                    "bull": {
                        "defensive_accumulation": 1.0,
                        "breakout_vol_expansion": 0.0,
                        "trend_following": 0.0,
                        "mean_reversion": 0.0,
                    }
                },
            }
        },
        regime_label="bull",
        payload_by_symbol={
            "2330": _payload([100, 101, 102, 103, 104, 109], [100, 100, 100, 100, 100, 180]),
            "0050": _payload([100, 100, 100, 100, 100, 100], [100, 100, 100, 100, 100, 100]),
        },
        slate_size=1,
    )

    assert out[0].symbol == "0050"
    assert out[0].has_buy_signal == 1
    assert out[0].alpha_allocation["selected"] is True
    assert out[0].alpha_context["edge_bucket"] == "defensive_accumulation"
    assert out[1].has_buy_signal == 0


def test_backtest_extreme_vol_follows_the_e_star_gate_not_confidence():
    # Plan A: same judgment as live. Without a gate on the candidate (no loader yet) every
    # extreme-vol name is skipped whatever its confidence; with the date's gate view, E-hat decides.
    from test_l4_extreme_vol_admission import _extreme_payload, _fit, _table, _view
    view = _view(_fit(*_table()), signal_date="2026-12-07")  # E* = 0.01
    payload = _extreme_payload()
    no_gate = _candidate("3265", 10.0)
    no_gate.confidence = 0.99
    admitted = _candidate("3265", 10.0)
    admitted.r33_expected_excess, admitted.extreme_vol_admission = 0.02, view
    below = _candidate("3265", 10.0)
    below.r33_expected_excess, below.extreme_vol_admission = 0.0, view
    for candidate in (no_gate, admitted, below):
        candidate.date = "2026-12-07"   # on or after the payload's bars (the liquidity pool's window)
    for candidate, skip, status in ((no_gate, True, "blocked_gate_missing"), (admitted, False, "admitted"),
                                    (below, True, "blocked_below_floor")):
        apply_alpha_framework_to_candidates([candidate], alpha_policy={"allocation": {"slateSize": 1}},
                                            regime_label="bull", payload_by_symbol={"3265": payload}, slate_size=1)
        overlay = candidate.alpha_context["risk_overlay"]
        assert overlay["volatility_level"] == "extreme"
        assert overlay["skip"] is skip and overlay["extreme_vol_admission"]["status"] == status, status


def test_screener_replay_grades_its_own_prices_instead_of_adj_close_missing(monkeypatch):
    # Runs the real replay payload builder (no hand-made payload): the replay dataset has no
    # adj_close, and a payload without one turns every candidate into extreme volatility / skip.
    import numpy as np
    import polars as pl
    from datetime import date, timedelta
    from services import backtest_engine as be
    days = [(date(2026, 9, 1) + timedelta(days=i)).isoformat() for i in range(30)]
    series = {"CALM": np.cumprod(np.r_[100.0, np.full(29, 1.0005)]),
              "WILD": np.cumprod(np.r_[100.0, np.tile([1.12, 0.90], 15)[:29]])}

    class Dataset:
        stocks = pl.DataFrame({"symbol": list(series), "sector": ["x", "y"]})

        def get_universe_at(self, day):
            return set(series)

        def get_price_history_np(self, symbol, day, lookback):
            close = series[symbol]
            return {"n": 30, "dates": np.array(days), "open": close, "high": close * 1.01, "low": close * 0.99,
                    "close": close, "volume": np.full(30, 3e6)}

        def get_chip_history_np(self, *args, **kwargs):
            return None

    monkeypatch.setattr(be, "_calc_market_return_5d", lambda dataset, day: 0.0)
    out = be.replay_screener_for_date(Dataset(), days[-1], be.ScreenerParams(min_daily_turnover=0, min_price=1),
                                      be.RankingParams(), alpha_policy={"allocation": {"slateSize": 2}},
                                      regime_label="bull")
    overlay = {c.symbol: c.alpha_context["risk_overlay"] for c in out}
    assert set(overlay) == set(series)
    assert all("adj_close_missing" not in o["flags"] for o in overlay.values())
    assert overlay["CALM"]["volatility_level"] == "normal" and overlay["CALM"]["skip"] is False
    assert overlay["WILD"]["volatility_level"] == "extreme" and overlay["WILD"]["skip"] is True
