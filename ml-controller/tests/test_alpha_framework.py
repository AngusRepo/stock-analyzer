from __future__ import annotations

import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.alpha_framework import (  # noqa: E402
    AlphaBucket,
    apply_alpha_context,
    build_alpha_context,
    build_liquidity_pool,
    build_risk_overlay,
    regime_aware_allocate,
    normalize_alpha_policy,
    normalize_regime_surface,
)
from services import recommendation_service  # noqa: E402
from services.recommendation_service import filter_and_score_recommendations  # noqa: E402
from services.recommendation_service import write_predictions_to_d1  # noqa: E402
from services.recommendation_service import merge_llm_reasons_into_recommendations  # noqa: E402


def _payload(symbol: str, closes: list[float], rsi: float = 58.0, volume: float = 1_500_000) -> dict:
    prices = [
        {
            "date": f"2026-04-{idx + 1:02d}",
            "close": close,
            "adj_close": close,
            "open": close * 0.99,
            "high": close * 1.02,
            "low": close * 0.98,
            "volume": volume,
        }
        for idx, close in enumerate(closes)
    ]
    return {
        "symbol": symbol,
        "prices": prices,
        "indicators": [{"rsi14": rsi, "macdHist": 0.5, "ma20": sum(closes[-20:]) / min(len(closes), 20)}],
        "chips": [{"foreign_net": 1_000_000, "trust_net": 300_000}],
    }


def _payload_with_volumes(symbol: str, closes: list[float], volumes: list[float]) -> dict:
    start = date(2026, 3, 1)
    prices = [
        {
            "date": (start + timedelta(days=idx)).isoformat(),
            "close": close,
            "adj_close": close,
            "open": close * 0.995,
            "high": close * 1.01,
            "low": close * 0.99,
            "volume": volumes[idx],
        }
        for idx, close in enumerate(closes)
    ]
    return {
        "symbol": symbol,
        "prices": prices,
        "indicators": [{"rsi14": 61.0, "macdHist": 0.3, "ma20": sum(closes[-20:]) / min(len(closes), 20)}],
        "chips": [],
    }


def test_build_alpha_context_classifies_breakout_and_applies_bull_regime_weight():
    payload = _payload("2330", [90] * 10 + [90, 91, 92, 93, 94, 95, 96, 98, 100, 106], rsi=64)
    rec = {"chip_score": 18.0, "tech_score": 18.0}
    ml = {"signal": "BUY", "confidence": 0.74, "forecast_pct": 0.045}

    ctx = build_alpha_context(rec, ml, payload, "bull", liquidity_pool=build_liquidity_pool([payload]))

    assert ctx.edge_bucket == AlphaBucket.BREAKOUT_VOL_EXPANSION
    assert ctx.regime_weight > 1.0
    assert ctx.score_adjustment > 0
    assert ctx.risk_overlay.skip is False
    assert ctx.sizing_multiplier >= 1.0


def test_build_alpha_context_penalizes_high_volatility_low_liquidity_setup():
    payload = _payload("2317", [100, 82, 110, 76, 118, 72, 121, 69, 116, 70], rsi=48, volume=10_000)
    rec = {"chip_score": 8.0, "tech_score": 9.0}
    ml = {"signal": "BUY", "confidence": 0.55, "forecast_pct": 0.012}

    ctx = build_alpha_context(rec, ml, payload, "bear")

    assert ctx.risk_overlay.skip is True
    assert ctx.sizing_multiplier < 1.0
    assert ctx.stop_multiplier > 1.0
    assert ctx.score_adjustment < 0
    assert "low_liquidity" in ctx.risk_overlay.flags


def test_risk_overlay_exposes_multi_horizon_volatility_and_market_structure():
    closes = [
        96, 97, 98, 99, 100, 101, 103, 105, 104, 106,
        107, 108, 109, 110, 111, 113, 112, 114, 116, 118,
        119, 121, 124, 126,
    ]
    volumes = [
        500_000, 520_000, 530_000, 540_000, 560_000, 580_000,
        600_000, 4_500_000, 620_000, 640_000, 660_000, 680_000,
        700_000, 720_000, 740_000, 760_000, 780_000, 800_000,
        820_000, 840_000, 860_000, 880_000, 900_000, 920_000,
    ]
    ctx = build_alpha_context(
        {"chip_score": 18.0, "tech_score": 17.0},
        {"signal": "BUY", "confidence": 0.76, "forecast_pct": 0.04},
        _payload_with_volumes("2454", closes, volumes),
        "bull",
    )

    overlay = ctx.risk_overlay.to_dict()
    assert overlay["volatility_detail"]["vol_3d"] > 0
    assert overlay["volatility_detail"]["vol_10d"] > 0
    assert overlay["volatility_detail"]["expansion_ratio"] >= 0
    assert overlay["liquidity_detail"]["median_volume"] >= 500_000
    assert overlay["liquidity_detail"]["last_volume_ratio"] > 0
    assert overlay["structure_detail"]["structure_method"] == "volume_profile_value_area"
    assert overlay["structure_detail"]["poc_price"] > 0
    assert overlay["structure_detail"]["fair_value_low"] < overlay["structure_detail"]["fair_value_high"]
    assert overlay["structure_detail"]["optimistic_value_low"] >= overlay["structure_detail"]["fair_value_high"]
    assert overlay["structure_detail"]["optimistic_value_high"] >= overlay["structure_detail"]["optimistic_value_low"]
    assert overlay["structure_detail"]["optimistic_value_status"] in {
        "upside_available",
        "inside_optimistic_range",
        "exceeded",
    }
    assert "upside_to_optimistic_high_pct" in overlay["structure_detail"]
    assert overlay["structure_detail"]["price_location"] in {
        "below_fair_value",
        "in_fair_value",
        "above_fair_value",
    }


def test_market_structure_uses_recent_value_area_not_full_history_vwap():
    old_prices = [100 + idx for idx in range(30)]
    recent_prices = [250, 252, 251, 253, 252, 254, 253, 255, 254, 253]
    closes = old_prices + recent_prices
    volumes = [2_000_000] * len(old_prices) + [800_000] * len(recent_prices)
    payload = _payload_with_volumes("5292", closes, volumes)

    overlay = build_risk_overlay(payload)
    structure = overlay.structure_detail

    assert structure["volume_weighted_price"] == pytest.approx(252.7, abs=3.0)
    assert structure["fair_value_low"] > 230
    assert structure["price_location"] in {"in_fair_value", "above_fair_value"}


def test_market_structure_value_area_uses_volume_profile_bins():
    closes = [100, 101, 102, 150, 151, 152, 153, 154, 155, 156]
    volumes = [100_000, 100_000, 100_000, 5_000_000, 6_000_000, 5_500_000, 5_200_000, 5_100_000, 5_000_000, 4_900_000]
    payload = _payload_with_volumes("3037", closes, volumes)

    overlay = build_risk_overlay(payload)
    structure = overlay.structure_detail

    assert structure["structure_method"] == "volume_profile_value_area"
    assert 149 <= structure["poc_price"] <= 153
    assert structure["fair_value_low"] >= 145
    assert structure["fair_value_high"] >= structure["fair_value_low"]
    assert structure["value_area_volume_pct"] >= 0.65
    assert structure["window_start_date"] == "2026-03-01"
    assert structure["window_end_date"] == "2026-03-10"


def test_market_structure_sorts_price_rows_by_date_before_recent_window():
    old_prices = [100 + idx for idx in range(30)]
    recent_prices = [250, 252, 251, 253, 252, 254, 253, 255, 254, 253]
    closes = old_prices + recent_prices
    volumes = [2_000_000] * len(old_prices) + [800_000] * len(recent_prices)
    payload = _payload_with_volumes("2330", closes, volumes)
    payload["prices"] = list(reversed(payload["prices"]))

    overlay = build_risk_overlay(payload)
    structure = overlay.structure_detail

    assert structure["volume_weighted_price"] == pytest.approx(252.7, abs=3.0)
    assert structure["poc_price"] > 240
    assert structure["latest_close"] == 253
    assert structure["window_start_date"] == "2026-03-31"
    assert structure["window_end_date"] == "2026-04-09"


def test_market_structure_rejects_price_source_mismatch():
    old_prices = [100 + idx for idx in range(30)]
    recent_prices = [250, 252, 251, 253, 252, 254, 253, 255, 254, 253]
    closes = old_prices + recent_prices
    volumes = [2_000_000] * len(old_prices) + [800_000] * len(recent_prices)
    payload = _payload_with_volumes("2330", closes, volumes)

    overlay = build_risk_overlay(payload, expected_current_price=120.0)
    structure = overlay.structure_detail

    assert structure["structure_status"] == "price_mismatch"
    assert structure["poc_price"] is None
    assert structure["latest_close"] == 253


def test_apply_alpha_context_adjusts_recommendation_and_prediction_targets():
    payload = _payload("2454", [90, 91, 93, 95, 98, 101, 104, 108, 112, 116], rsi=62)
    rec = {
        "symbol": "2454",
        "score": 58.0,
        "confidence": 0.72,
        "has_buy_signal": 1,
        "watch_points": [],
    }
    ml = {
        "signal": "BUY",
        "confidence": 0.72,
        "forecast_pct": 0.04,
        "entry_price": 116.0,
        "stop_loss": 110.0,
        "target1": 124.0,
        "target2": 130.0,
    }

    ctx = build_alpha_context(rec, ml, payload, "bull")
    out = apply_alpha_context(rec, ml, ctx)

    assert out["alpha_context"]["edge_bucket"] in {"breakout_vol_expansion", "trend_following"}
    assert out["score"] > 58.0
    assert ml["alpha_context"]["risk_overlay"]["volatility_level"] in {"normal", "high"}
    assert ml["stop_loss"] <= 110.0
    assert ml["target1"] >= 124.0


def test_filter_and_score_recommendations_embeds_alpha_context(monkeypatch):

    prediction = {
        "signal": "BUY",
        "confidence": 0.74,
        "forecast_pct": 0.04,
        "entry_price": 106.0,
        "stop_loss": 100.0,
        "target1": 114.0,
        "target2": 120.0,
        "ensemble_v2": {
            "signal": "BUY",
            "confidence": 0.74,
            "forecast_pct": 0.04,
            "signal_source": "active8_ensemble_artifact",
            "probability_positive_net_return": 0.74,
            "artifact_checksum": "b" * 64,
            "validation": {"decision": "PASS"},
        },
    }
    rec = {
        "id": 1,
        "date": "2026-04-26",
        "symbol": "2330",
        "name": "TSMC",
        "sector": "Semis",
        "industry": "IC",
        "chip_score": 18.0,
        "tech_score": 18.0,
        "score_components": {
            "version": "score_v2",
            "seedComponents": {
                "chipFlowSeed40": 18.0,
                "technicalSeed30": 18.0,
                "screenerMomentumSeed20": 0.0,
                "mlEdgeSeed30": 0.0,
                "personaAlphaSeed": 0.0,
            },
            "weights": {
                "mlEdge": 25,
                "chipFlow": 25,
                "technicalStructure": 25,
                "fundamentalQuality": 25,
                "newsTheme": 0,
            },
            "components": {
                "mlEdge": 0.0,
                "chipFlow": 11.3,
                "technicalStructure": 9.0,
                "fundamentalQuality": 0.0,
                "newsTheme": 0.0,
            },
            "total": 20.3,
            "alphaAdjustment": 0.0,
            "finalScore": 20.3,
        },
    }

    final, sell_count = filter_and_score_recommendations(
        [rec],
        {"2330": prediction},
        [_payload("2330", [90, 91, 92, 93, 94, 95, 96, 98, 100, 106], rsi=64)],
        regime_label="bull",
    )

    assert sell_count == 0
    assert final[0]["alpha_context"]["edge_bucket"] == "breakout_vol_expansion"
    assert prediction["alpha_context"]["edge_bucket"] == "breakout_vol_expansion"
    assert any("Alpha bucket:" in point for point in final[0]["watch_points"])
    assert any(
        point.startswith("entry_price_model_v2:") and "source=daily_proxy_fallback" in point
        for point in final[0]["watch_points"]
    )


def test_write_predictions_to_d1_persists_alpha_context(monkeypatch):
    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    write_predictions_to_d1(
        {
            "2330": {
                "signal": "BUY",
                "confidence": 0.74,
                "forecast_pct": 0.04,
                "entry_price": 106.0,
                "stop_loss": 100.0,
                "target1": 114.0,
                "target2": 120.0,
                "feature_version": "v2",
                "ensemble_v2": {"signal": "BUY", "signal_source": "ensemble_v2"},
                "alpha_context": {
                    "edge_bucket": "breakout_vol_expansion",
                    "regime": "bull",
                    "sizing_multiplier": 1.12,
                },
            }
        },
        {"2330": 1},
    )

    forecast_data = next(
        param
        for _sql, params in captured["statements"]
        for param in params
        if isinstance(param, str) and '"alpha_context"' in param
    )
    assert '"alpha_context"' in forecast_data
    assert '"edge_bucket": "breakout_vol_expansion"' in forecast_data


def test_write_predictions_to_d1_persists_state_space_overlay_context(monkeypatch):
    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    write_predictions_to_d1(
        {
            "2330": {
                "signal": "BUY",
                "confidence": 0.74,
                "entry_price": 106.0,
                "stop_loss": 100.0,
                "target1": 114.0,
                "target2": 120.0,
                "feature_version": "v2",
                "ensemble_v2": {"signal": "BUY", "signal_source": "ensemble_v2"},
                "kalman_filter": {"forecast_pct": 0.012, "confidence": 0.61},
                "markov_switching": {
                    "forecast_pct": -0.018,
                    "confidence": 0.67,
                    "direction": "down",
                    "fallback_reason": "svd_not_converged",
                },
            }
        },
        {"2330": 1},
        run_date="2026-06-05",
    )

    forecast_data = next(
        param
        for _sql, params in captured["statements"]
        for param in params
        if isinstance(param, str) and '"state_space_overlays"' in param
    )
    payload = json.loads(forecast_data)
    overlays = payload["state_space_overlays"]
    assert overlays["schema_version"] == "state-space-overlays-v1"
    assert overlays["kalman_filter"]["forecast_pct"] == 0.012
    assert "markov_switching" not in overlays
    assert "MarkovSwitching" not in [
        param
        for _sql, params in captured["statements"]
        for param in params
        if isinstance(param, str)
    ]


def test_merge_llm_reasons_preserves_domain_watch_points():
    rows = [{
        "symbol": "2330",
        "reason": "template",
        "score_components": {"version": "score_v2", "components": {}, "total": 0, "finalScore": 0},
        "watch_points": [
            "ML 信心中等，方向未明確，可等待訊號確認",
            "Alpha bucket: breakout_vol_expansion, regime=bull, sizing x0.9, risk=normal/normal",
            "Market structure: POC=2265, fair_value=2062~2123, location=above_fair_value, window=2026-04-13~2026-04-27, latest_close=2265",
        ],
    }]

    merge_llm_reasons_into_recommendations(
        rows,
        {
            "2330": {
                "reason": "LLM reason",
                "tradePlan": {"bias": "偏多", "entry": "轉強確認", "risk": "跌破支撐", "target": "壓力區"},
                "watchPoints": ["觀察 2265 支撐", "留意成交量"],
            }
        },
    )

    assert rows[0]["reason"] == "LLM reason"
    assert rows[0]["watch_points"][:2] == ["觀察 2265 支撐", "留意成交量"]
    assert rows[0]["score_components"]["reasonVariants"]["llm"]["tradePlan"]["entry"] == "轉強確認"
    assert any(point.startswith("Alpha bucket:") for point in rows[0]["watch_points"])
    assert any("window=2026-04-13~2026-04-27" in point for point in rows[0]["watch_points"])


def _allocation_row(symbol: str, score: float, bucket: str) -> dict:
    return {
        "symbol": symbol,
        "score": score,
        "alpha_context": {
            "edge_bucket": bucket,
            "regime": "sideways",
        },
    }


def test_regime_aware_allocate_diversifies_sideways_top_slate():
    rows = [
        _allocation_row("A1", 99, "trend_following"),
        _allocation_row("A2", 98, "trend_following"),
        _allocation_row("A3", 97, "trend_following"),
        _allocation_row("M1", 88, "mean_reversion"),
        _allocation_row("M2", 87, "mean_reversion"),
        _allocation_row("D1", 86, "defensive_accumulation"),
        _allocation_row("B1", 85, "breakout_vol_expansion"),
    ]

    allocated = regime_aware_allocate(rows, "sideways", slate_size=4)

    top = allocated[:4]
    top_buckets = [row["alpha_context"]["edge_bucket"] for row in top]
    assert top_buckets.count("mean_reversion") >= 1
    assert top_buckets.count("defensive_accumulation") >= 1
    assert top_buckets.count("trend_following") <= 2
    assert all(row["alpha_allocation"]["selected"] is True for row in top)
    original_scores = {row["symbol"]: row["score"] for row in rows}
    assert all(row["score"] == original_scores[row["symbol"]] for row in allocated)


def test_regime_aware_allocate_keeps_score_order_when_no_alpha_context():
    rows = [
        {"symbol": "A", "score": 30.0},
        {"symbol": "B", "score": 20.0},
        {"symbol": "C", "score": 10.0},
    ]

    allocated = regime_aware_allocate(rows, "bull", slate_size=2)

    assert [row["symbol"] for row in allocated] == ["A", "B", "C"]
    assert all("alpha_allocation" not in row for row in allocated)


def test_normalize_alpha_policy_preserves_sparse_allocator_defaults():
    policy = normalize_alpha_policy()

    assert policy["allocation"]["engine"] == "sparse_tangent_inverse_risk"
    assert policy["allocation"]["controller"] == "OnlinePortfolioBandit"
    assert policy["allocation"]["buy_signal_count"] == 5      # worker DEFAULT_TRADING_CONFIG
    assert policy["allocation"]["objective"] == "mean_variance_alpha_utility"
    # Policy v2 owns the objective knobs (NEW-H1f): no allocation default stands in for them.
    assert not {"alpha_strength", "risk_aversion", "turnover_penalty", "l2_penalty"} & set(policy["allocation"])
    assert policy["scoring"]["market_heat_impact"] > 0
    assert policy["scoring"]["market_heat_expected_return_max"] > 0


def test_normalize_alpha_policy_preserves_worker_allocator_contract():
    policy = normalize_alpha_policy({
        "allocation": {
            "engine": "sparse_tangent_inverse_risk",
            "controller": "OnlinePortfolioBandit",
            "buySignalCount": 5,
            "slateSize": 12,
            "alphaStrength": 1.25,
            "riskAversion": 3.5,
            "turnoverPenalty": 0.002,
            "utilityIterations": 220,
        }
    })

    assert policy["allocation"]["engine"] == "sparse_tangent_inverse_risk"
    assert policy["allocation"]["controller"] == "OnlinePortfolioBandit"
    assert policy["allocation"]["buy_signal_count"] == 5
    assert policy["allocation"]["slate_size"] == 12
    assert policy["allocation"]["alpha_strength"] == 1.25
    assert policy["allocation"]["risk_aversion"] == 3.5
    assert policy["allocation"]["turnover_penalty"] == 0.002
    assert policy["allocation"]["utility_iterations"] == 220


def _sparse_score_v2(final_score: float, ml_edge: float) -> dict:
    return {
        "version": "score_v2",
        "components": {
            "mlEdge": ml_edge,
            "chipFlow": max(0.0, final_score - ml_edge),
            "technicalStructure": 0.0,
            "fundamentalQuality": 0.0,
            "newsTheme": 0.0,
        },
        "total": final_score,
        "finalScore": final_score,
    }


def _sparse_l4_alpha_ev(value: float) -> dict:
    return {
        "schema_version": "l4-alpha-ev-v1",
        "artifact_contract_version": "l4-alpha-ev-contract-v4",
        "feature_semantic_version": "l4-directional-score-components-v2-lineage-bound",
        "label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "expected_return_owner": "l4_alpha_ev",
        "expected_return_mean": value,
        "expected_return_source": "l4_alpha_ev:test_fixture",
        "promotion_state": "production_approved",
        "validation_packet": {"decision": "PASS", "failed_gates": []},
        "resolver_method": "test_fixture",
        "model_version": "l4-v4-sparse-test",
        "feature_snapshot_version": "l4-v4-test-features",
        "trained_until": "2026-07-01",
        "horizon_days": 5,
        "cost_model_bps": 18.0,
        "output_is_net_of_costs": True,
    }


def _sparse_recommendation_row(
    symbol: str,
    *,
    forecast_pct: float,
    final_score: float,
    signal: str = "HOLD",
) -> dict:
    return {
        "symbol": symbol,
        "name": symbol,
        "score": final_score,
        "signal": signal,
        "signal_source": "ensemble_v2",
        "confidence": 0.72,
        "ml_forecast_pct": forecast_pct,
        "l4_alpha_ev": _sparse_l4_alpha_ev(forecast_pct),
        "market_heat_expected_return": forecast_pct,
        "recommendation_lane": "tradable",
        "eligible_for_pending_buy": True,
        "has_buy_signal": 1 if signal == "BUY" else 0,
        # fa58528c6: L4 admission also requires formal family evidence on the row.
        "score_components": {**_sparse_score_v2(final_score, ml_edge=12.0), "coreFamilyEvidence": {
            "formal_model_contract_passed": True,
            "evidence_status": "sufficient_family_breadth",
            "active_family_count": 3,
        }},
        "watch_points": [],
    }


def _test_fusion_policy_value_artifact() -> dict:
    return {
        "artifact_contract_version": "allocator-ev-fusion-contract-v14",
        "feature_semantic_version": "allocator-ev-fusion-l4-residual-overlay-day-t-causal-v1-lineage-bound",
        "label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "expected_return_owner": "allocator_ev_fusion",
        "base_expected_return_owner": "l4_alpha_ev",
        "promotion_state": "production_primary",
        "promotion_tier": "primary",
        "primary_expected_return_allowed": True,
        "validation_packet": {"decision": "PASS"},
        "expected_return_semantic": "l4_base_expected_return_plus_validated_residual_adjustment",
        "resolver_method": "day_t_causal_l4_residual_overlay",
        "model_version": "fusion-v14-test",
        "feature_snapshot_version": "fusion-v14-test-features",
        "trained_until": "2026-07-01",
        "horizon_days": 5,
        "cost_model_bps": 18.0,
        "output_is_net_of_costs": True,
        "policy_value_head_count": 1,
        "policy_value_heads": ["residual_adjustment_model"],
        "residual_adjustment_model": {
            "status": "fitted", "decision": "PASS", "intercept": 0.0,
            "coefficients": {"market_heat_expected_return": 0.0},
        },
        "residual_output_clip": {"min": -0.08, "max": 0.08},
    }

def test_sparse_allocator_marks_positive_zero_weight_as_potential_buy(monkeypatch):
    def _fake_sparse_allocator(candidates, return_history, **kwargs):
        assert [row["symbol"] for row in candidates] == ["AAA", "BBB", "DDD", "CCC"]
        return {
            "weights": {"AAA": 1.0},
            "candidate_diagnostics": {},
            "allocation_objective": "test_sparse_allocator",
            "evaluated_candidate_count": len(candidates),
        }

    monkeypatch.setattr(
        recommendation_service,
        "allocate_sparse_tangent_with_evidence",
        _fake_sparse_allocator,
    )

    rows = [
        _sparse_recommendation_row("AAA", forecast_pct=0.04, final_score=82.0),
        _sparse_recommendation_row("BBB", forecast_pct=0.025, final_score=78.0),
        _sparse_recommendation_row("DDD", forecast_pct=0.003, final_score=76.0),
        _sparse_recommendation_row("CCC", forecast_pct=0.0, final_score=74.0, signal="POTENTIAL_BUY"),
    ]
    allocated = recommendation_service._apply_sparse_tangent_buy_selection(
        rows,
        {"enabled": True, "promoteMinForecastPct": 0.0, "promoteMinMlEdge": 0.0},
        {
            "allocation": {
                "engine": "sparse_tangent_inverse_risk",
                "controller": "SparseTangent",
                "buy_signal_count": 1,
            }
            ,"allocatorEvFusion": _test_fusion_policy_value_artifact()
        },
        confidence_floor=0.60,
        return_history={},
    )

    by_symbol = {row["symbol"]: row for row in allocated}

    assert by_symbol["AAA"]["signal"] == "BUY"
    assert by_symbol["AAA"]["has_buy_signal"] == 1
    assert by_symbol["AAA"]["alpha_allocation"]["selected"] is True
    assert by_symbol["AAA"]["alpha_allocation"]["potential_buy"] is False

    bbb = by_symbol["BBB"]
    assert bbb["signal"] == "POTENTIAL_BUY"
    assert bbb["has_buy_signal"] == 0
    assert bbb["sparse_tangent_selected"] is False
    assert bbb["signal_raw"] == "HOLD"
    assert bbb["alpha_allocation"]["selected"] is False
    assert bbb["alpha_allocation"]["potential_buy"] is True
    assert bbb["alpha_allocation"]["selection_reason"] == (
        "positive_edge_but_zero_weight_due_to_better_alternative"
    )
    assert bbb["alpha_allocation"]["potential_buy_policy"] == (
        "positive_expected_edge_zero_sparse_weight_not_final_buy"
    )
    assert bbb["alpha_allocation"]["potential_buy_min_expected_return"] == pytest.approx(0.005)
    assert "allocation:potential_buy:positive_edge_zero_weight" in bbb["watch_points"]

    ddd = by_symbol["DDD"]
    assert ddd["signal"] == "HOLD"
    assert ddd["has_buy_signal"] == 0
    assert ddd["alpha_allocation"]["selected"] is False
    assert ddd["alpha_allocation"]["positive_expected_edge"] is True
    assert ddd["alpha_allocation"]["potential_buy"] is False
    assert ddd["alpha_allocation"]["selection_reason"] == (
        "positive_edge_but_zero_weight_due_to_better_alternative"
    )

    ccc = by_symbol["CCC"]
    assert ccc["signal"] == "HOLD"
    assert ccc["has_buy_signal"] == 0
    assert ccc["alpha_allocation"]["selected"] is False
    assert ccc["alpha_allocation"]["potential_buy"] is False
    assert ccc["alpha_allocation"]["selection_reason"] == "no_positive_expected_return"


def test_potential_buy_is_not_a_formal_buy_signal():
    assert recommendation_service._is_formal_buy_signal("BUY") is True
    assert recommendation_service._is_formal_buy_signal("STRONG_BUY") is True
    assert recommendation_service._is_formal_buy_signal("POTENTIAL_BUY") is False
    assert recommendation_service._signal_tier("POTENTIAL_BUY") == 0.0
    with pytest.raises(ValueError, match="active8_ensemble_calibrated_probability_required"):
        recommendation_service.calculate_ml_score({
            "signal": "POTENTIAL_BUY",
            "confidence": 0.70,
            "forecast_pct": 0.02,
        })

    assert recommendation_service.calculate_ml_score({}, {"ensemble_v2": {
        "probability_positive_net_return": 0.70,
        "artifact_checksum": "c" * 64,
        "validation": {"decision": "PASS"},
    }}) == pytest.approx(21.0)



def test_regime_aware_allocate_uses_policy_weights_and_slate_size():
    rows = [
        _allocation_row("A1", 99, "trend_following"),
        _allocation_row("A2", 98, "trend_following"),
        _allocation_row("B1", 90, "breakout_vol_expansion"),
        _allocation_row("M1", 89, "mean_reversion"),
        _allocation_row("D1", 88, "defensive_accumulation"),
    ]
    policy = normalize_alpha_policy({
        "allocation": {
            "slateSize": 3,
            "weights": {
                "bull": {
                    "trend_following": 0.0,
                    "breakout_vol_expansion": 0.0,
                    "mean_reversion": 0.0,
                    "defensive_accumulation": 1.0,
                }
            },
        }
    })

    allocated = regime_aware_allocate(rows, "bull", policy=policy)

    assert allocated[0]["symbol"] == "D1"
    assert allocated[0]["alpha_allocation"]["quota"] == 3
    assert sum(1 for row in allocated if row.get("alpha_allocation", {}).get("selected")) == 3


def test_regime_aware_allocate_does_not_mutate_predictive_score():
    rows = [
        _allocation_row("T1", 99.03, "trend_following"),
        _allocation_row("D1", 88.02, "defensive_accumulation"),
    ]
    policy = normalize_alpha_policy({
        "allocation": {
            "slateSize": 1,
            "scoreRoundDecimals": 3,
            "weights": {
                "bull": {
                    "trend_following": 0.0,
                    "breakout_vol_expansion": 0.0,
                    "mean_reversion": 0.0,
                    "defensive_accumulation": 1.0,
                }
            },
        }
    })

    allocated = regime_aware_allocate(rows, "bull", policy=policy)

    assert allocated[0]["symbol"] == "D1"
    assert allocated[0]["score"] == 88.02
    assert "score_boost" not in allocated[0]["alpha_allocation"]


def test_build_alpha_context_uses_policy_overlay_thresholds():
    closes = [100, 82, 110, 76, 118, 72, 121, 69, 116, 70] * 2
    payload = _payload("2317", closes, rsi=48, volume=80_000)
    pool = build_liquidity_pool([payload, _payload("2330", closes, volume=1_000_000)])   # median 540 lots

    def ctx(ratio):
        policy = normalize_alpha_policy({
            "riskOverlay": {
                "liquidityPoolMedianRatio": ratio,
                "liquidityThinVolume": 300_000,
                "extremeVolThreshold": 0.5,
                "highVolThreshold": 0.4,
            }
        })
        return build_alpha_context(
            {"chip_score": 8.0, "tech_score": 9.0},
            {"signal": "BUY", "confidence": 0.75, "forecast_pct": 0.02},
            payload,
            "bear",
            policy=policy,
            liquidity_pool=pool,
        )

    banned = ctx(0.5)      # 80 lots < 0.5 x 540
    assert banned.risk_overlay.liquidity_level == "low"
    assert banned.risk_overlay.skip is True
    assert banned.risk_overlay.liquidity_gate["threshold_lots"] == 270.0
    kept = ctx(0.1)        # 80 lots >= 0.1 x 540: thin (80,000 shares < 300,000), never a ban
    assert kept.risk_overlay.liquidity_level == "thin"
    assert kept.risk_overlay.liquidity_gate["status"] == "admitted"


def test_risk_overlay_uses_policy_penalties_and_structure_thresholds():
    payload = _payload("2317", [100, 82, 110, 76, 118, 72, 121, 69, 116, 70], rsi=48, volume=10_000)
    policy = normalize_alpha_policy({
        "riskOverlay": {
            "volatilityExpansionRatio": 99.0,
            "highVolThreshold": 0.001,
            "extremeVolThreshold": 0.5,
            "liquidityThinVolume": 300_000,
            "highVolPenalty": 7.0,
            "lowLiquidityPenalty": 9.0,
            "fragileReturnMax": -0.02,
            "fragileStructurePenalty": 4.0,
        }
    })

    # 10 of the pool's 20 sessions: fewer than the 15 lots20 needs, so the relative ban blocks the name.
    pool = build_liquidity_pool([payload, _payload("2330", [100.0] * 20, volume=1_000_000)])
    overlay = build_risk_overlay(payload, policy=policy, liquidity_pool=pool)

    assert overlay.volatility_level == "high"
    assert overlay.liquidity_level == "low"
    assert overlay.liquidity_gate["reason"] == "lots20_unavailable"
    assert overlay.structure == "fragile"
    assert overlay.penalty == 20.0


def test_risk_overlay_uses_policy_fair_value_zone_width():
    closes = [100, 101, 102, 103, 104, 105]
    payload = _payload_with_volumes("2454", closes, [1_000_000] * len(closes))
    narrow = normalize_alpha_policy({
        "riskOverlay": {
            "fairValueRangeLookback": 3,
            "fairValueAtrMultiplier": 0.1,
            "fairValueMinPct": 0.001,
        }
    })
    wide = normalize_alpha_policy({
        "riskOverlay": {
            "fairValueRangeLookback": 3,
            "fairValueAtrMultiplier": 3.0,
            "fairValueMinPct": 0.10,
        }
    })

    narrow_overlay = build_risk_overlay(payload, policy=narrow)
    wide_overlay = build_risk_overlay(payload, policy=wide)

    assert narrow_overlay.structure_detail["price_location"] == "above_fair_value"
    assert wide_overlay.structure_detail["price_location"] == "in_fair_value"


def test_build_alpha_context_uses_policy_scoring_and_execution_overlay():
    payload = _payload("2454", [90, 91, 93, 95, 98, 101, 104, 108, 112, 116], rsi=62)
    policy = normalize_alpha_policy({
        "scoring": {
            "bucketBonus": {
                "breakout_vol_expansion": 6.0,
            },
            "scoreMax": 4.0,
            "confidenceMax": 1.02,
        },
        "executionOverlay": {
            "sizingMax": 0.90,
            "bullTrendTargetMultiplier": 1.30,
            "highVolStopMultiplier": 1.40,
        },
        "riskOverlay": {
            "highVolThreshold": 0.001,
            "extremeVolThreshold": 0.50,
        },
    })

    ctx = build_alpha_context(
        {"chip_score": 18.0, "tech_score": 18.0},
        {"signal": "BUY", "confidence": 0.82, "forecast_pct": 0.04},
        payload,
        "bull",
        policy=policy,
    )

    assert ctx.edge_bucket == AlphaBucket.BREAKOUT_VOL_EXPANSION
    assert ctx.score_adjustment <= 4.0
    assert ctx.confidence_multiplier <= 1.02
    assert ctx.sizing_multiplier <= 0.90
    assert ctx.stop_multiplier == 1.40
    assert ctx.target_multiplier == 1.30


def test_build_alpha_context_adds_market_heat_alpha_and_expected_edge():
    hot_payload = _payload_with_volumes(
        "6669",
        [
            80, 81, 82, 83, 84, 85, 87, 89, 91, 93,
            95, 97, 100, 103, 107, 111, 116, 121, 127, 134,
            142, 151, 160, 170,
        ],
        [800_000] * 20 + [1_600_000, 1_900_000, 2_200_000, 2_500_000],
    )
    quiet_payload = _payload_with_volumes(
        "6670",
        [
            80, 80.1, 80.2, 80.1, 80.3, 80.2, 80.4, 80.3,
            80.5, 80.4, 80.6, 80.5, 80.7, 80.8, 80.7, 80.9,
            81.0, 80.9, 81.1, 81.0, 81.2, 81.1, 81.3, 81.2,
        ],
        [900_000] * 24,
    )
    rec = {"chip_score": 12.0, "tech_score": 18.0, "momentum_score": 14.0}
    ml = {"signal": "HOLD", "confidence": 0.70, "forecast_pct": 0.0}

    hot = build_alpha_context(rec, ml, hot_payload, "bull")
    quiet = build_alpha_context(rec, ml, quiet_payload, "bull")

    assert hot.market_heat_score > quiet.market_heat_score
    assert hot.market_heat_alpha > quiet.market_heat_alpha
    assert hot.market_heat_expected_return > 0
    assert hot.score_adjustment > quiet.score_adjustment


def test_build_alpha_context_uses_policy_classification_thresholds():
    payload = _payload("2330", [90, 91, 92, 93, 94, 95, 96, 98, 100, 106], rsi=64)
    policy = normalize_alpha_policy({
        "classification": {
            "breakoutReturnMin": 0.20,
            "breakoutVolumeRatioMin": 3.0,
            "breakoutForecastMin": 0.20,
        }
    })

    ctx = build_alpha_context(
        {"chip_score": 18.0, "tech_score": 18.0},
        {"signal": "BUY", "confidence": 0.74, "forecast_pct": 0.045},
        payload,
        "bull",
        policy=policy,
    )

    assert ctx.edge_bucket == AlphaBucket.TREND_FOLLOWING


def test_build_alpha_context_uses_policy_regime_bucket_multipliers():
    payload = _payload("2330", [90, 91, 92, 93, 94, 95, 96, 98, 100, 106], rsi=64)
    policy = normalize_alpha_policy({
        "regimeBucketMultipliers": {
            "bear": {
                "breakout_vol_expansion": 1.55,
            }
        }
    })

    ctx = build_alpha_context(
        {"chip_score": 18.0, "tech_score": 18.0},
        {"signal": "BUY", "confidence": 0.74, "forecast_pct": 0.045},
        payload,
        "bear",
        policy=policy,
    )

    assert ctx.edge_bucket == AlphaBucket.BREAKOUT_VOL_EXPANSION
    assert ctx.regime_weight == 1.55


def test_regime_surface_blends_context_weight_instead_of_hard_label():
    payload = _payload("2330", [90, 91, 92, 93, 94, 95, 96, 98, 100, 106], rsi=64)
    rec = {"chip_score": 18.0, "tech_score": 18.0}
    ml = {"signal": "BUY", "confidence": 0.74, "forecast_pct": 0.045}

    ctx = build_alpha_context(
        rec,
        ml,
        payload,
        "bull_market",
        regime_surface={"bull_market": 0.55, "bear_market": 0.25, "sideways": 0.20},
    )

    assert ctx.regime == "bull"
    assert ctx.regime_surface == {"bull": 0.55, "bear": 0.25, "volatile": 0.0, "sideways": 0.2}
    assert 1.0 < ctx.regime_weight < 1.12


def test_regime_surface_blends_allocation_quotas():
    rows = [
        _allocation_row("T1", 99, "trend_following"),
        _allocation_row("T2", 98, "trend_following"),
        _allocation_row("B1", 92, "breakout_vol_expansion"),
        _allocation_row("M1", 88, "mean_reversion"),
        _allocation_row("D1", 87, "defensive_accumulation"),
    ]

    allocated = regime_aware_allocate(
        rows,
        "bull_market",
        slate_size=4,
        regime_surface={"bull_market": 0.5, "sideways": 0.5},
    )

    selected = [row for row in allocated if row.get("alpha_allocation", {}).get("selected")]
    assert len(selected) == 4
    assert selected[0]["alpha_allocation"]["regime_surface"]["bull"] == 0.5
    assert any(row["alpha_allocation"]["bucket"] == "mean_reversion" for row in selected)


def test_normalize_regime_surface_falls_back_to_one_hot_label():
    assert normalize_regime_surface("volatile", {}) == {
        "bull": 0.0,
        "bear": 0.0,
        "volatile": 1.0,
        "sideways": 0.0,
    }


def test_build_risk_overlay_uses_adj_close_and_ignores_ex_dividend_raw_drop():
    # Raw close suffers a -22% ex-dividend drop (would exceed extreme_vol_threshold=0.07),
    # while canonical adj_close is steady: overlay must use adj_close and remain normal.
    start = date(2026, 6, 1)
    prices = []
    for idx in range(25):
        raw_close = 100.0 if idx < 20 else 78.0
        adj_close = 78.0 + idx * 0.05
        prices.append({
            "date": (start + timedelta(days=idx)).isoformat(),
            "close": raw_close,
            "adj_close": adj_close,
            "open": raw_close,
            "high": raw_close * 1.005,
            "low": raw_close * 0.995,
            "volume": 2_000_000,
        })
    payload = {"symbol": "2330", "prices": prices, "indicators": [{}], "chips": []}
    overlay = build_risk_overlay(payload, liquidity_pool=build_liquidity_pool([payload]))

    assert overlay.volatility_level == "normal"
    assert overlay.skip is False
    assert "extreme_volatility" not in overlay.flags
    assert overlay.volatility_detail["price_basis"] == "adj_close"
    assert overlay.volatility_detail["adj_close_missing"] is False
    assert overlay.volatility_detail["vol_10d"] < 0.01


def test_build_risk_overlay_missing_adj_close_treats_as_extreme_forbid_buy_and_logs(caplog):
    # SPEC §C.3: missing adj_close must be treated as extreme_volatility (forbid buy), logged,
    # never fall back to raw close, and never be admitted even if a valid E* gate is supplied.
    start = date(2026, 6, 1)
    calm_raw_only = {
        "symbol": "2330",
        "prices": [
            {
                "date": (start + timedelta(days=idx)).isoformat(),
                "close": 100.0 + idx * 0.05,
                "volume": 2_000_000,
            }
            for idx in range(25)
        ],
        "indicators": [{}],
        "chips": [],
    }
    pool = build_liquidity_pool([calm_raw_only])
    valid_view = {
        "schema_version": "l4-extreme-vol-admission-view-v1",
        "status": "valid",
        "reason": None,
        "ehat_floor": 0.005,
        "gate_checksum": "a" * 64,
        "params_checksum": "b" * 64,
        "label_known_date_max": "2026-05-01",
        "signal_date": "2026-06-25",
    }
    with caplog.at_level("WARNING", logger="services.alpha_framework"):
        overlay = build_risk_overlay(
            calm_raw_only,
            expected_excess=0.05,
            extreme_vol_admission=valid_view,
            liquidity_pool=pool,
        )
    assert overlay.volatility_level == "extreme"
    assert overlay.skip is True
    assert "extreme_volatility" in overlay.flags
    assert "adj_close_missing" in overlay.flags
    assert overlay.volatility_detail["adj_close_missing"] is True
    assert overlay.extreme_vol_admission["status"] == "blocked_adj_close_missing"
    assert any("adj_close missing" in rec.message and "2330" in rec.message for rec in caplog.records)

    # A single None adj_close inside the 11-bar window also fails closed.
    gap_in_window = _payload("2317", [100.0 + i * 0.1 for i in range(25)], volume=2_000_000)
    gap_in_window["prices"][-5]["adj_close"] = None
    overlay_gap = build_risk_overlay(
        gap_in_window,
        expected_excess=0.05,
        extreme_vol_admission=valid_view,
        liquidity_pool=build_liquidity_pool([gap_in_window]),
    )
    assert overlay_gap.volatility_level == "extreme"
    assert overlay_gap.skip is True
    assert overlay_gap.extreme_vol_admission["status"] == "blocked_adj_close_missing"

    # An older pre-window gap (outside last 11 bars) does not invalidate recent valid adj_close.
    old_gap = _payload("2454", [100.0 + i * 0.1 for i in range(25)], volume=2_000_000)
    old_gap["prices"][2]["adj_close"] = None
    overlay_old_gap = build_risk_overlay(old_gap, liquidity_pool=build_liquidity_pool([old_gap]))
    assert overlay_old_gap.volatility_level == "normal"
    assert overlay_old_gap.skip is False
    assert overlay_old_gap.volatility_detail["adj_close_missing"] is False

    # Empty prices also fail closed as extreme_volatility / adj_close_missing.
    overlay_empty = build_risk_overlay({"symbol": "9999", "prices": []})
    assert overlay_empty.volatility_level == "extreme"
    assert overlay_empty.skip is True
    assert "adj_close_missing" in overlay_empty.flags


def test_display_only_consumers_use_adj_close_and_ignore_ex_dividend_raw_drop():
    # Card #1015 (Claude SA 12/28): ret_5d (risk_overlay.structure), classify_edge_bucket, and
    # market_heat_score are display/diagnostic-only and must read canonical adj_close so ex-dividend
    # drops in raw close do not create fake negative returns or raw-vs-adjusted MA scale mismatches.
    from services.alpha_framework import classify_edge_bucket, market_heat_score

    start = date(2026, 6, 1)
    adj_series = [150.0] * 15 + [151.0, 152.5, 154.0, 156.0, 158.0, 160.5, 163.0, 166.0, 169.0, 173.0]
    # Simulate an ex-dividend drop of ~18% in raw close on bar 21 while adj_close keeps rising.
    ex_div_prices = []
    clean_prices = []
    for idx, adj in enumerate(adj_series):
        raw_ex_div = adj / 1.5 if idx < 21 else (adj / 1.5) * 0.82
        raw_clean = adj
        ex_div_prices.append({
            "date": (start + timedelta(days=idx)).isoformat(),
            "close": raw_ex_div,
            "adj_close": adj,
            "open": raw_ex_div,
            "high": raw_ex_div * 1.01,
            "low": raw_ex_div * 0.99,
            "volume": 2_000_000,
        })
        clean_prices.append({
            "date": (start + timedelta(days=idx)).isoformat(),
            "close": raw_clean,
            "adj_close": adj,
            "open": raw_clean,
            "high": raw_clean * 1.01,
            "low": raw_clean * 0.99,
            "volume": 2_000_000,
        })
    # Raw indicator ma20/ma60 sit on the unadjusted scale (~100), far below adj_close (~173).
    ex_div_payload = {
        "symbol": "2330",
        "prices": ex_div_prices,
        "indicators": [{"rsi14": 64.0, "macdHist": 0.4, "adx14": 28.0, "ma20": 98.0, "ma60": 95.0}],
        "chips": [],
    }
    clean_payload = {
        "symbol": "2330",
        "prices": clean_prices,
        "indicators": [{"rsi14": 64.0, "macdHist": 0.4, "adx14": 28.0, "ma20": 160.0, "ma60": 155.0}],
        "chips": [],
    }
    rec = {"chip_score": 15.0, "tech_score": 18.0, "momentum_score": 12.0, "current_price": 94.0}
    ml = {"signal": "BUY", "confidence": 0.72, "forecast_pct": 0.04}

    overlay = build_risk_overlay(ex_div_payload, liquidity_pool=build_liquidity_pool([ex_div_payload]))
    assert overlay.structure == "constructive"
    assert "fragile_structure" not in overlay.flags
    assert overlay.volatility_level == "normal"

    assert classify_edge_bucket(rec, ml, ex_div_payload) == AlphaBucket.BREAKOUT_VOL_EXPANSION
    assert classify_edge_bucket(rec, ml, ex_div_payload) == classify_edge_bucket(rec, ml, clean_payload)
    assert market_heat_score(rec, ml, ex_div_payload) == market_heat_score(rec, ml, clean_payload)

    # Missing adj_close never falls back to raw close for ret_5d / structure.
    raw_drop_only = {
        "symbol": "2317",
        "prices": [
            {"date": (start + timedelta(days=i)).isoformat(), "close": 100.0 if i < 20 else 75.0, "volume": 2_000_000}
            for i in range(25)
        ],
        "indicators": [{"rsi14": 50.0}],
    }
    overlay_missing = build_risk_overlay(raw_drop_only, liquidity_pool=build_liquidity_pool([raw_drop_only]))
    assert overlay_missing.structure == "neutral"  # ret_5d=0.0 from empty adj_tail, never -25% from raw close
    assert "fragile_structure" not in overlay_missing.flags
