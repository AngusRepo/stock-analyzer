from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import recommendation_service  # noqa: E402
from services import trading_config_loader  # noqa: E402
from services.pit_sector_alpha import SECTOR_ALPHA_FEATURE_NAMES  # noqa: E402
from services.recommendation_service import (  # noqa: E402
    apply_sparse_tangent_allocation as _apply_sparse_tangent_allocation,
    build_reason,
    build_core_family_vote,
    build_ml_vote_summary_data,
    filter_and_score_recommendations,
    prune_predictions_outside_universe,
    update_recommendations_in_d1,
    write_predictions_to_d1,
)


def apply_sparse_tangent_allocation(rows, *args, **kwargs):
    """Keep legacy allocator unit fixtures explicit about their execution grant."""
    eligible_rows = [
        {
            **row,
            "recommendation_lane": row.get("recommendation_lane", "tradable"),
            "eligible_for_pending_buy": row.get("eligible_for_pending_buy", 1),
        }
        for row in rows
    ]
    return _apply_sparse_tangent_allocation(eligible_rows, *args, **kwargs)


def _retired_test_ensemble_v2_toggle_does_not_hide_trading_config_failure(monkeypatch):
    def fail_config():
        raise trading_config_loader.TradingConfigUnavailable("worker config unavailable")

    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config", fail_config)

    with pytest.raises(trading_config_loader.TradingConfigUnavailable):
        recommendation_service._is_use_ensemble_v2()


def _score_components(
    *,
    final_score: float = 60.0,
    chip_flow: float = 10.0,
    technical_structure: float = 12.0,
    fundamental_quality: float = 0.0,
    ml_edge: float = 0.0,
) -> dict:
    return {
        "version": "score_v2",
        "weights": {
            "mlEdge": 25,
            "chipFlow": 25,
            "technicalStructure": 25,
            "fundamentalQuality": 25,
            "newsTheme": 0,
        },
        "components": {
            "mlEdge": ml_edge,
            "chipFlow": chip_flow,
            "technicalStructure": technical_structure,
            "fundamentalQuality": fundamental_quality,
            "newsTheme": 0.0,
        },
        "total": final_score,
        "finalScore": final_score,
        "mlEdgePolicy": {"signal": "BUY"},
        "coreFamilyEvidence": {
            "formal_model_contract_passed": True,
            "evidence_status": "sufficient_family_breadth",
            "active_family_count": 3,
        },
        "seedComponents": {
            "chipFlowSeed40": 16.0,
            "technicalSeed30": 18.0,
            "screenerMomentumSeed20": 6.0,
            "mlEdgeSeed30": ml_edge,
            "personaAlphaSeed": 0.0,
        },
        "technicalBreakdown": {
            "trendStructure": 3.0,
            "volatilityStructure": 2.0,
            "reversalExtreme": 2.0,
            "volumeConfirmation": 3.0,
            "executionRisk": 1.0,
        },
        "legacyComponents": {
            "chip": 18.0,
            "technical": 12.0,
        },
    }


def _score_seed_inputs() -> dict:
    return _score_components()["seedComponents"]


def _screener_rec(symbol: str) -> dict:
    return {
        "id": 1,
        "stock_id": 1,
        "date": "2026-04-22",
        "symbol": symbol,
        "name": symbol,
        "sector": "Semis",
        "industry": "IC",
        "market_segment": "LISTED",
        "recommendation_lane": "tradable",
        "eligible_for_pending_buy": 1,
        "chip_score": 18.0,
        "tech_score": 12.0,
        "score_components": _score_components(),
    }


def test_score_v2_projection_uses_fresh_seed_inputs_for_all_owned_components():
    payload = _score_components(
        chip_flow=20.0,
        technical_structure=20.0,
        ml_edge=11.1,
    )
    components = recommendation_service._score_v2_components_from_row({
        "score_components": payload,
        "score_seed_inputs": {
            "chipFlowSeed40": 24.2,
            "technicalSeed30": 19.8,
            "screenerMomentumSeed20": 9.7,
            "mlEdgeSeed30": 9.1,
            "personaAlphaSeed": 0.0,
        },
        "fundamental_quality_score": 15.6,
    })

    assert components["mlEdge"] == pytest.approx(7.6)
    assert components["chipFlow"] == pytest.approx(15.1)
    assert components["technicalStructure"] == pytest.approx(14.8)
    assert components["fundamentalQuality"] == pytest.approx(15.6)


def test_listed_broker_cash_billion_normalizes_legacy_lot_amounts():
    prices = [{"date": "2026-06-30", "close": 271.5}]
    listed = [{
        "date": "2026-06-30",
        "broker_net_shares": -104,
        "broker_estimated_amount": -28236,
        "chip_source": "finlab.broker_transactions",
    }]
    rotc = [{
        "date": "2026-06-30",
        "broker_net_shares": -104,
        "broker_estimated_amount": -28236,
        "chip_source": "finlab.rotc_broker_transactions",
    }]

    assert recommendation_service._sum_broker_cash_billion(listed, prices) == pytest.approx(-0.28236)
    assert recommendation_service._sum_broker_cash_billion(rotc, prices) == pytest.approx(-0.000282)


def _payload(symbol: str) -> dict:
    return {
        "symbol": symbol,
        "prices": [{"date": "2026-04-21", "close": 100.0, "adj_close": 100.0, "open": 99.0, "high": 101.0, "low": 98.0}],
        "indicators": [{"date": "2026-04-21", "rsi14": 58.0, "macdHist": 0.4, "ma20": 96.0}],
        "chips": [{"date": "2026-04-21", "foreign_net": 1200, "trust_net": 300}],
        "market_env": {},
    }


def _sparse_policy(
    buy_signal_count: int = 1,
    slate_size: int = 3,
    *,
    include_fusion: bool = True,
) -> dict:
    policy = {
        "allocation": {
            "engine": "sparse_tangent_inverse_risk",
            "controller": "sparse_tangent_inverse_risk",
            "buy_signal_count": buy_signal_count,
            "slate_size": slate_size,
        },
    }
    if include_fusion:
        policy["allocatorEvFusion"] = _allocator_ev_fusion_artifact()
    return policy


def _assert_l4_ev_abstention(row: dict) -> dict:
    allocation = row["alpha_allocation"]
    assert row["signal"] == "HOLD"
    assert row["has_buy_signal"] == 0
    assert row["sparse_tangent_selected"] is False
    assert allocation["selected"] is False
    assert allocation["eligible_for_sparse"] is False
    assert allocation["expected_return"] == 0.0
    assert allocation["expected_return_owner"] == "risk_abstention"
    assert allocation["positive_expected_edge"] is False
    assert allocation["positive_allocation_utility"] is False
    assert row["promotion_blocked_reason"] == "validated_l4_expected_return_unavailable"
    resolver = allocation["allocator_edge_resolver"]
    assert resolver["formal_expected_return_owner"] is None
    assert resolver["allocation_utility_owner"] == "risk_abstention"
    assert resolver["execution_owner"] == "allocator_opb_policy"
    assert resolver["action_gate"] == "validated_expected_return_required"
    return allocation


def _trade_ev(value: float, source: str = "l4_alpha_ev:test_fixture") -> dict:
    payload = _l4_alpha_ev(value)
    payload["expected_return_source"] = source
    return {"l4_alpha_ev": payload}


def _l4_alpha_ev(value: float, *, method: str = "stacked_meta_calibrator") -> dict:
    return {
        "schema_version": "l4-alpha-ev-v1",
        "artifact_contract_version": "l4-alpha-ev-contract-v5",
        "feature_semantic_version": "l4-directional-score-sector-components-v3-lineage-bound",
        "label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "expected_return_owner": "l4_alpha_ev",
        "expected_return_mean": value,
        "expected_return_source": "l4_alpha_ev:stacked_meta_calibrator",
        "promotion_state": "production_approved",
        "validation_packet": {"decision": "PASS", "failed_gates": []},
        "resolver_method": method,
        "model_version": "l4-alpha-ev-ridge-v5-sector-20260707",
        "feature_snapshot_version": "l4-alpha-features-v1",
        "trained_until": "2026-07-06",
        "horizon_days": 5,
        "cost_model_bps": 18.0,
        "output_is_net_of_costs": True,
        "feature_families": ["fundamental", "formal_ml", "chip", "technical", "regime", "s12_context"],
        "feature_names": [
            "ml_edge_norm",
            "fundamental_quality_norm",
            "chip_flow_norm",
            "technical_structure_norm",
            "ensemble_directional_margin",
            *SECTOR_ALPHA_FEATURE_NAMES,
        ],
        "coefficients": {
            **{
                name: 0.0
                for name in [
                    "ml_edge_norm",
                    "fundamental_quality_norm",
                    "chip_flow_norm",
                    "technical_structure_norm",
                    "ensemble_directional_margin",
                    *SECTOR_ALPHA_FEATURE_NAMES,
                ]
            },
            "ml_edge_norm": 0.01,
        },
    }


def _allocator_ev_fusion_artifact(**overrides) -> dict:
    artifact = {
        "schema_version": "allocator-ev-fusion-artifact-v14",
        "artifact_contract_version": "allocator-ev-fusion-contract-v14",
        "feature_semantic_version": "allocator-ev-fusion-l4-residual-overlay-day-t-causal-v1-lineage-bound",
        "label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "expected_return_owner": "allocator_ev_fusion",
        "promotion_state": "production_primary",
        "promotion_tier": "primary",
        "primary_expected_return_allowed": True,
        "validation_packet": {"decision": "PASS", "failed_gates": []},
        "resolver_method": "day_t_causal_l4_residual_overlay",
        "model_version": "allocator-ev-fusion-residual-v14-20260708",
        "feature_snapshot_version": "allocator-ev-fusion-feature-snapshot-v14-day-t-causal",
        "trained_until": "2026-07-07",
        "horizon_days": 5,
        "cost_model_bps": 18.0,
        "output_is_net_of_costs": True,
        "expected_return_semantic": "l4_base_expected_return_plus_validated_residual_adjustment",
        "base_expected_return_owner": "l4_alpha_ev",
        "policy_value_head_count": 1,
        "policy_value_heads": ["residual_adjustment_model"],
        "feature_names": ["l4_expected_return", "l4_available"],
        "residual_adjustment_model": {
            "status": "fitted",
            "intercept": 0.0,
            "coefficients": {"l4_expected_return": 0.0},
            "head_semantic": "canonical_five_session_net_return_minus_point_in_time_l4_alpha_ev",
        },
        "residual_output_clip": {"min": -0.08, "max": 0.08},
    }
    artifact.update(overrides)
    return artifact


def _prediction_with_ensemble_v2() -> dict:
    return {
        "signal": "HOLD",
        "confidence": 0.31,
        "forecast_pct": 0.004,
        "direction": "neutral",
        "ensemble_v2": {
            "signal": "BUY",
            "confidence": 0.79,
            "forecast_pct": 0.034,
            "signal_source": "active8_ensemble_artifact",
            "signal_raw": "HOLD",
            "probability_positive_net_return": 0.79,
            "artifact_checksum": "a" * 64,
            "validation": {"decision": "PASS"},
        },
        "models": {
            "XGBoost": {"direction": "up"},
            "ExtraTrees": {"direction": "up"},
            "DLinear": {"direction": "up"},
        },
    }


def test_filter_and_score_uses_ensemble_v2_consistently(monkeypatch):

    final, sell_count = filter_and_score_recommendations(
        [_screener_rec("2330")],
        {"2330": _prediction_with_ensemble_v2()},
        [_payload("2330")],
    )

    assert sell_count == 0
    assert len(final) == 1
    row = final[0]

    assert row["signal"] == "BUY"
    assert row["confidence"] == pytest.approx(0.79, abs=1e-6)
    assert row["signal_source"] == "active8_ensemble_artifact"
    assert row["signal_raw"] == "BUY"
    assert row["has_buy_signal"] == 0
    assert row["ml_advisory"]["signal"] == "BUY"
    assert row["ml_advisory"]["role"] == "advisory_only"
    assert row["ml_score"] == pytest.approx(23.7)
    assert row["stock_id"] == 1


def test_filter_and_score_materializes_allocator_ev_diagnostic_for_sell_rows(monkeypatch):
    prediction = _prediction_with_ensemble_v2()
    prediction["ensemble_v2"].update({
        "signal": "SELL",
        "signal_source": "ensemble_v2_threshold_policy",
        "confidence": 0.64,
        "l4_alpha_ev": _l4_alpha_ev(0.021),
        "trade_expected_return_net_pct": -0.006,
        "trade_expected_return_source": "s12_replay_trade_outcomes",
    })

    final, sell_count, diagnostics = filter_and_score_recommendations(
        [_screener_rec("2330")],
        {"2330": prediction},
        [_payload("2330")],
        alpha_policy={"allocatorEvFusion": _allocator_ev_fusion_artifact()},
        include_filtered_diagnostics=True,
    )

    assert len(final) == 1 and sell_count == 0 and diagnostics == {}
    assert final[0]["ml_advisory"]["signal"] == "SELL"
    assert final[0]["has_buy_signal"] == 0
    fusion = final[0]["allocator_ev_fusion"]
    assert fusion["status"] == "loaded"
    assert fusion["expected_return"] == pytest.approx(0.021)
    assert fusion["primary_expected_return_allowed"] is True


def test_filter_and_score_derives_technical_snapshot_when_indicator_rows_missing(monkeypatch):
    prices = [
        {
            "date": f"2026-04-{i + 1:02d}",
            "close": 50.0 + i,
            "open": 49.5 + i,
            "high": 51.0 + i,
            "low": 49.0 + i,
        }
        for i in range(40)
    ]
    payload = {
        "symbol": "3585",
        "prices": prices,
        "indicators": [],
        "chips": [],
        "stock_meta": {
            "market_segment": "EMERGING",
            "recommendation_lane": "emerging_watchlist",
            "eligible_for_ml": True,
            "eligible_for_execution": False,
        },
    }

    final, sell_count = filter_and_score_recommendations(
        [{**_screener_rec("3585"), "market_segment": "EMERGING", "eligible_for_pending_buy": 0}],
        {"3585": _prediction_with_ensemble_v2()},
        [payload],
    )

    assert sell_count == 0
    assert len(final) == 1
    assert final[0]["rsi14"] is not None
    assert final[0]["macd_hist"] is not None
    assert final[0]["macd_hist"] > 0
    assert final[0]["current_price"] == 89.0


def test_filter_and_score_persists_score_v2_technical_signals(monkeypatch):
    payload = _payload("2330")
    payload["indicators"][0].update({
        "atr14": 2.0,
        "plusDi14": 34.0,
        "minusDi14": 12.0,
        "adx14": 29.0,
        "parabolicSar": 95.0,
        "cci20": 88.0,
        "volumeWeightedRsi14": 64.0,
        "volumeMomentumDivergence132710": 125000.0,
    })

    final, sell_count = filter_and_score_recommendations(
        [_screener_rec("2330")],
        {"2330": _prediction_with_ensemble_v2()},
        [payload],
    )

    assert sell_count == 0
    score_components = final[0]["score_components"]
    signals = score_components["technicalSignals"]
    breakdown = score_components["technicalBreakdown"]
    assert signals["adx14"] == pytest.approx(29.0)
    assert signals["parabolicSar"] == pytest.approx(95.0)
    assert signals["volumeMomentumDivergence132710"] == pytest.approx(125000.0)
    assert breakdown["trendStructure"] > 0
    assert breakdown["volatilityStructure"] > 0
    assert breakdown["reversalExtreme"] > 0
    assert breakdown["volumeConfirmation"] > 0
    assert "Score V2" in final[0]["reason"]
    assert "ML Edge" in final[0]["reason"]
    assert "Chip Flow" in final[0]["reason"]
    assert "ADX" in final[0]["reason"]
    assert "【籌碼】" not in final[0]["reason"]


def test_emerging_segment_overrides_dirty_tradable_lane(monkeypatch):
    rec = {
        **_screener_rec("7879"),
        "market_segment": "EMERGING",
        "recommendation_lane": "tradable",
        "eligible_for_pending_buy": 0,
    }

    final, _sell_count = filter_and_score_recommendations(
        [rec],
        {"7879": _prediction_with_ensemble_v2()},
        [_payload("7879")],
    )

    row = final[0]
    assert row["market_segment"] == "EMERGING"
    assert row["recommendation_lane"] == "emerging_watchlist"
    assert row["eligible_for_pending_buy"] is False
    assert row["has_buy_signal"] == 0
    assert "research_only:emerging_not_for_auto_trade" in row["watch_points"]


def test_tradable_recommendation_preserves_zero_pending_buy_eligibility(monkeypatch):
    rec = {**_screener_rec("2330"), "eligible_for_pending_buy": 0}
    payload = _payload("2330")
    payload["stock_meta"] = {
        "market_segment": "LISTED",
        "recommendation_lane": "tradable",
        "eligible_for_pending_buy": 0,
    }

    final, _sell_count = filter_and_score_recommendations(
        [rec],
        {"2330": _prediction_with_ensemble_v2()},
        [payload],
    )

    assert final[0]["recommendation_lane"] == "tradable"
    assert final[0]["eligible_for_pending_buy"] is False
    assert final[0]["has_buy_signal"] == 0


def test_ensemble_v2_zero_forecast_does_not_fall_back_to_legacy_negative(monkeypatch):

    prediction = {
        "signal": "HOLD",
        "confidence": 0.44,
        "forecast_pct": -0.01,
        "ensemble_v2": {
            "signal": "HOLD",
            "confidence": 0.5,
            "forecast_pct": 0.0,
            "signal_source": "active8_ensemble_artifact",
            "reason": "no_positive_lifecycle_weight",
            "weight_total": 0.0,
            "probability_positive_net_return": 0.5,
            "artifact_checksum": "d" * 64,
            "validation": {"decision": "PASS"},
        },
        "models": {"XGBoost": {"direction": "up"}},
    }

    final, _sell_count = filter_and_score_recommendations(
        [_screener_rec("5292")],
        {"5292": prediction},
        [_payload("5292")],
    )

    assert final[0]["signal"] == "HOLD"
    assert final[0]["ml_forecast_pct"] == 0.0
    assert final[0]["ml_score"] == pytest.approx(15.0)


def test_build_reason_formats_chip_cash_billions_without_raw_share_scaling():
    reason = build_reason({
        "foreign_net_5d": 6.0,
        "trust_net_5d": 0,
        "rsi14": 63,
        "macd_hist": 0.2,
        "current_price": 100,
        "ma20": 95,
        "ml_vote_summary": "ML 資料不足",
        "score_components": _score_components(),
    })

    assert "600000000" not in reason
    assert "6.0" in reason
    assert "億" in reason


def test_emerging_recommendation_uses_finlab_broker_chip_evidence(monkeypatch):
    payload = {
        "symbol": "7737",
        "prices": [{"date": "2026-05-15", "close": 44.65, "open": 44.2, "high": 45.0, "low": 44.0}],
        "indicators": [{"date": "2026-05-15", "rsi14": 55.0, "macdHist": -0.1, "ma20": 43.0}],
        "chips": [{
            "date": "2026-05-15",
            "dealer_net": 30_000,
            "broker_net_shares": 30_000,
            "broker_estimated_amount": 1_339_500,
            "broker_count": 8,
            "broker_concentration": 0.3118,
            "chip_source": "finlab.rotc_broker_transactions",
            "market_segment": "EMERGING",
        }],
        "stock_meta": {
            "market_segment": "EMERGING",
            "recommendation_lane": "emerging_watchlist",
            "eligible_for_ml": True,
            "eligible_for_execution": False,
        },
    }

    final, sell_count = filter_and_score_recommendations(
        [{
            **_screener_rec("7737"),
            "date": "2026-05-15",
            "market_segment": "EMERGING",
            "recommendation_lane": "emerging_watchlist",
            "eligible_for_pending_buy": 0,
            "chip_score": 16.0,
        }],
        {"7737": _prediction_with_ensemble_v2()},
        [payload],
    )

    assert sell_count == 0
    row = final[0]
    assert "券商分點" in row["reason"]
    assert "法人買賣超接近平衡" not in row["reason"]
    assert not any("籌碼資料不足" in point for point in row["watch_points"])
    assert row["score_components"]["version"] == "score_v2"
    assert row["score_components"]["weights"]["mlEdge"] == 25
    assert row["score_components"]["components"]["chipFlow"] == pytest.approx(10.0)
    assert row["score"] == pytest.approx(row["score_components"]["finalScore"])
    assert row["score_components"]["seedComponents"]["chipFlowSeed40"] == pytest.approx(16.0)
    assert row["score_components"]["chipEvidence"]["source"] == "finlab.rotc_broker_transactions"
    assert row["score_components"]["chipEvidence"]["evidence_status"] == "materialized_bullish_broker_chip_evidence"
    assert row["score_components"]["chipEvidence"]["evidenceStatus"] == "materialized_bullish_broker_chip_evidence"
    assert row["score_components"]["chipEvidence"]["brokerEvidenceStatus"] == "present_bullish"
    assert row["score_components"]["chipEvidence"]["brokerFlowUsed"] is True
    assert row["score_components"]["chipEvidence"]["broker_net_amount_5d_billion"] == pytest.approx(0.013395)


def test_recommendation_preserves_upstream_screener_chip_evidence(monkeypatch):
    upstream_evidence = {
        "schema_version": "canonical_chip_evidence_v2",
        "evidence_status": "materialized_chip_evidence",
        "evidenceStatus": "materialized_chip_evidence",
        "scoring_policy": "single_owner_institutional_broker_credit_lending_seed",
        "scoringPolicy": "single_owner_institutional_broker_credit_lending_seed",
        "source": "canonical_chip_daily+canonical_broker_flow_daily+credit_lending",
        "brokerFlowUsed": True,
        "brokerEvidenceStatus": "present_bullish",
        "broker": {"score40": 18.5, "estimatedAmount5d": 2_500_000},
        "creditLending": {"adjustment": -1.2, "lendingSellNet5d": 60_000},
    }
    score_components = _score_components()
    score_components["chipEvidence"] = upstream_evidence
    payload = _payload("2406")
    payload["chips"] = [{
        "date": "2026-04-21",
        "foreign_net": 1200,
        "trust_net": 300,
        "broker_net_shares": 50_000,
        "broker_estimated_amount": 2_500_000,
        "broker_count": 7,
        "broker_concentration": 0.2,
    }]

    final, sell_count = filter_and_score_recommendations(
        [{**_screener_rec("2406"), "score_components": score_components}],
        {"2406": _prediction_with_ensemble_v2()},
        [payload],
    )

    assert sell_count == 0
    assert final[0]["score_components"]["chipEvidence"] == upstream_evidence


def test_update_recommendations_in_d1_upserts_seed_rows(monkeypatch):
    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements), "changes_total": len(statements)}

    def _fake_execute(sql, params, timeout=60):
        captured["cleanup_sql"] = sql
        captured["cleanup_params"] = params
        captured["cleanup_timeout"] = timeout
        return {"meta": {"changes": 2}}

    monkeypatch.setattr(
        recommendation_service,
        "OPS_D1_CLIENT",
        SimpleNamespace(query=lambda *_args, **_kwargs: [{"run_id": "run-1", "symbol": "2330"}]),
    )
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "batch_execute", _fake_batch_execute)
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "execute", _fake_execute)
    monkeypatch.setattr(
        recommendation_service.CORE_D1_CLIENT,
        "query",
        lambda *_args, **_kwargs: [{"stock_id": 1, "symbol": "2330"}],
    )

    update_recommendations_in_d1([{
        "date": "2026-04-27",
        "stock_id": 1,
        "symbol": "2330",
        "name": "TSMC",
        "sector": "Semis",
        "industry": "IC",
        "chip_score": 12.0,
        "tech_score": 20.0,
        "ml_score": 25.0,
        "score": 57.0,
        "signal": "BUY",
        "confidence": 0.78,
        "has_buy_signal": 1,
        "reason": "ok",
        "watch_points": ["watch"],
        "current_price": 100.0,
        "score_seed_inputs": _score_seed_inputs(),
        "score_components": _score_components(),
    }], "2026-04-27")

    assert "cleanup_sql" not in captured

    sql, params = captured["statements"][0]
    assert "UPDATE daily_recommendations SET" in sql
    assert "WHERE date=? AND stock_id=?" in sql
    assert params[:4] == ["2330", "TSMC", "Semis", 1]
    assert params[-2:] == ["2026-04-27", 1]


def test_update_recommendations_in_d1_skips_partial_ml_only_rows(monkeypatch):
    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements), "changes_total": len(statements)}

    def _fake_execute(sql, params, timeout=60):
        captured["cleanup_params"] = params
        return {"meta": {"changes": 0}}

    monkeypatch.setattr(
        recommendation_service,
        "OPS_D1_CLIENT",
        SimpleNamespace(query=lambda *_args, **_kwargs: [{"run_id": "run-1", "symbol": "2330"}]),
    )
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "batch_execute", _fake_batch_execute)
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "execute", _fake_execute)
    monkeypatch.setattr(
        recommendation_service.CORE_D1_CLIENT,
        "query",
        lambda *_args, **_kwargs: [{"stock_id": 1, "symbol": "2330"}],
    )

    updated = update_recommendations_in_d1([
        {
            "date": "2026-04-27",
            "stock_id": 1,
            "symbol": "2330",
            "name": "TSMC",
            "sector": "Semis",
            "industry": "IC",
            "chip_score": 12.0,
            "tech_score": 20.0,
            "ml_score": 25.0,
            "score": 57.0,
            "signal": "BUY",
            "confidence": 0.78,
            "has_buy_signal": 1,
            "reason": "ok",
            "watch_points": ["watch"],
            "current_price": 100.0,
            "score_seed_inputs": _score_seed_inputs(),
            "score_components": _score_components(),
        },
        {
            "date": "2026-04-27",
            "stock_id": 2,
            "symbol": "9999",
            "name": "ML-only",
            "sector": "Other",
            "industry": "Other",
            "chip_score": 0,
            "tech_score": 0,
            "ml_score": 30.0,
            "score": 30.0,
            "signal": "BUY",
            "confidence": 0.7,
            "has_buy_signal": 1,
            "reason": "orphan",
            "watch_points": [],
            "current_price": 10.0,
            "score_seed_inputs": _score_seed_inputs(),
            "score_components": _score_components(final_score=30.0),
        },
    ], "2026-04-27")

    assert updated == 1
    assert len(captured["statements"]) == 1
    assert captured["statements"][0][1][0] == "2330"
    assert "cleanup_params" not in captured


def test_update_recommendations_clears_stale_alpha_selected_for_non_buy(monkeypatch):
    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements), "changes_total": len(statements)}

    monkeypatch.setattr(
        recommendation_service,
        "OPS_D1_CLIENT",
        SimpleNamespace(query=lambda *_args, **_kwargs: [{"run_id": "run-1", "symbol": "2885"}]),
    )
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "batch_execute", _fake_batch_execute)
    monkeypatch.setattr(
        recommendation_service.CORE_D1_CLIENT,
        "execute",
        lambda *_args, **_kwargs: {"meta": {"changes": 0}},
    )
    monkeypatch.setattr(
        recommendation_service.CORE_D1_CLIENT,
        "query",
        lambda *_args, **_kwargs: [{"stock_id": 1, "symbol": "2885"}],
    )

    updated = update_recommendations_in_d1([
        {
            "date": "2026-04-27",
            "stock_id": 1,
            "symbol": "2885",
            "name": "Yuanta",
            "sector": "Finance",
            "industry": "Securities",
            "chip_score": 12.0,
            "tech_score": 20.0,
            "ml_score": 25.0,
            "score": 57.0,
            "signal": "HOLD",
            "confidence": 0.60,
            "has_buy_signal": 0,
            "reason": "not selected",
            "watch_points": ["watch"],
            "current_price": 30.0,
            "score_seed_inputs": _score_seed_inputs(),
            "score_components": _score_components(),
            "alpha_allocation": {
                "engine": "sparse_tangent_inverse_risk",
                "selected": True,
                "allocation_weight": 0.25,
            },
        }
    ], "2026-04-27")

    assert updated == 1
    alpha_allocation = json.loads(captured["statements"][0][1][-5])
    assert alpha_allocation["selected"] is False
    assert alpha_allocation["stale_selection_cleared_reason"] == "final_signal_not_buy"


def test_update_recommendations_in_d1_fails_when_no_seed_rows_exist(monkeypatch):
    monkeypatch.setattr(
        recommendation_service,
        "OPS_D1_CLIENT",
        SimpleNamespace(query=lambda *_args, **_kwargs: [{"run_id": "run-1", "symbol": "9999"}]),
    )
    monkeypatch.setattr(recommendation_service.CORE_D1_CLIENT, "query", lambda *_args, **_kwargs: [])

    with pytest.raises(RuntimeError, match="Missing screener-owned daily_recommendations seed rows"):
        update_recommendations_in_d1([{
            "date": "2026-04-27",
            "stock_id": 2,
            "symbol": "9999",
            "name": "ML-only",
            "sector": "Other",
            "industry": "Other",
            "score": 30.0,
        }], "2026-04-27")


def test_sparse_tangent_allocation_marks_signal_source():
    rows = [{
        "symbol": "2330",
        "chip_score": 20.0,
        "tech_score": 15.0,
        "confidence": 0.38,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "score": 70.0,
        "ml_forecast_pct": 0.03,
        **_trade_ev(0.03),
        "score_components": _score_components(final_score=70.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinConf": 0.72},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    assert promoted[0]["sparse_tangent_selected"] is True
    assert promoted[0]["ranking_promoted"] is False
    assert promoted[0]["signal"] == "BUY"
    assert promoted[0]["signal_raw"] == "HOLD"
    assert promoted[0]["signal_source"] == "sparse_tangent_inverse_risk"
    allocation = promoted[0]["alpha_allocation"]
    assert allocation["selection_reason"] == "selected_positive_edge_sparse_weight"
    assert allocation["sparse_weight_state"] == "selected_positive_sparse_weight"
    assert allocation["expected_return"] == 0.03
    assert allocation["expected_return_source"] == "allocator_ev_fusion:day_t_causal_l4_residual_overlay"
    assert allocation["positive_expected_edge"] is True
    assert allocation["eligible_for_sparse"] is True
    assert allocation["allocation_rank"] == 1
    assert allocation["allocation_rank_policy"] == "diagnostic_only_not_capacity_gate"
    assert allocation["input_candidate_pool_policy"] == "full_eligible_pool_no_buy_signal_rank_gate"
    assert allocation["buy_signal_count_role"] == "legacy_display_setting_ignored_by_allocator"
    assert allocation["sparse_diagnostics"]["candidate_count"] == 1
    assert allocation["sparse_diagnostics"]["selected_count"] == 1
    assert allocation["optimizer_objective"] == "mean_variance_alpha_utility_with_cash"
    assert allocation["alpha_utility"]["alpha_input"] == pytest.approx(0.03)


def test_sparse_tangent_allocation_rejects_legacy_row_level_expected_return():
    rows = [{
        "symbol": "2406",
        "chip_score": 20.0,
        "tech_score": 15.0,
        "confidence": 0.72,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "score": 70.0,
        "ml_forecast_pct": 0.001,
        "ml_forecast_pct_source": "legacy_compat_should_not_own_allocator",
        "expected_return": 0.035,
        "expected_return_source": "s12_trade_ev",
        "score_components": _score_components(final_score=70.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinConf": 0.72},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["allocator_edge_resolver"]["selection_signal_owner"] == "allocator_opb_policy"


def test_sparse_tangent_allocation_applies_dispersion_uncertainty_haircut():
    rows = [{
        "symbol": "2407",
        "chip_score": 20.0,
        "tech_score": 15.0,
        "confidence": 0.72,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "score": 70.0,
        **_trade_ev(0.04),
        "dispersion_diagnostics": {
            "active_weight_count": 2,
            "weight_hhi": 0.6,
            "merge_compression": 0.12,
            "raw_model_count": 3,
        },
        "score_components": _score_components(final_score=70.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinConf": 0.72},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    allocation = promoted[0]["alpha_allocation"]
    assert allocation["expected_return"] < 0.04
    assert allocation["expected_return_source"].endswith("_dispersion_adjusted")
    adjustment = allocation["expected_return_uncertainty_adjustment"]
    assert adjustment["policy"] == "positive_expected_return_haircut_not_signal_override"
    assert set(adjustment["reasons"]) == {
        "low_active_weight_count",
        "high_weight_concentration",
        "high_merge_compression",
        "low_raw_model_count",
    }


def test_sparse_tangent_allocation_accepts_valid_l4_ev_despite_zero_ml_score():
    rows = [{
        "symbol": "3152",
        "chip_score": 19.0,
        "tech_score": 16.0,
        "confidence": 0.74,
        "signal": "BUY",
        "signal_source": "ensemble_v2_topk_policy",
        "has_buy_signal": 1,
        "score": 72.0,
        "ml_forecast_pct": 0.03,
        **_trade_ev(0.03),
        "score_components": _score_components(final_score=72.0, ml_edge=0.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    assert promoted[0]["signal"] == "BUY"
    assert promoted[0]["has_buy_signal"] == 1
    assert promoted[0]["alpha_allocation"]["selected"] is True
    assert promoted[0]["alpha_allocation"]["expected_return_owner"] in {"l4_alpha_ev", "allocator_ev_fusion"}


def test_sparse_tangent_allocation_blocks_negative_forecast():
    rows = [{
        "symbol": "5292",
        "chip_score": 36.0,
        "tech_score": 30.0,
        "confidence": 0.5,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "ml_forecast_pct": -0.01,
        **_trade_ev(-0.01),
        "score": 80.0,
        "score_components": _score_components(final_score=80.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    assert promoted[0]["signal"] == "HOLD"
    assert promoted[0].get("sparse_tangent_selected") is not True
    assert promoted[0]["promotion_blocked_reason"] == "negative_or_below_min_forecast"


def test_sparse_tangent_allocation_explains_missing_expected_return_input():
    rows = [{
        "symbol": "6446",
        "chip_score": 36.0,
        "tech_score": 30.0,
        "confidence": 0.70,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "ml_forecast_pct": None,
        "ml_forecast_pct_source": "uncalibrated_rank_score",
        "score": 80.0,
        "score_components": _score_components(final_score=80.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, include_fusion=False),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["expected_return_source"] == "l4_alpha_ev_missing_no_expected_return"
    assert allocation["allocator_edge_resolver"]["abstention"] is True
    assert allocation["expected_return_abstention"]["candidate_contract"] == (
        "expected_return_abstention_selection_utility_may_remain_available"
    )


def test_sparse_tangent_allocation_reowns_existing_buy_labels():
    rows = [{
        "symbol": "2330",
        "chip_score": 20.0,
        "tech_score": 15.0,
        "confidence": 0.72,
        "signal": "BUY",
        "signal_source": "ensemble_v2_topk_policy",
        "has_buy_signal": 1,
        "topk_forced": True,
        "score": 72.0,
        "ml_forecast_pct": 0.03,
        **_trade_ev(0.03),
        "score_components": _score_components(final_score=72.0, ml_edge=21.0),
    }, {
        "symbol": "2317",
        "chip_score": 19.0,
        "tech_score": 14.0,
        "confidence": 0.41,
        "signal": "HOLD",
        "signal_source": "ensemble_v2",
        "has_buy_signal": 0,
        "score": 62.0,
        "ml_forecast_pct": 0.01,
        **_trade_ev(0.01),
        "score_components": _score_components(final_score=62.0, ml_edge=18.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1),
    )

    assert promoted[0]["signal_source_raw"] == "ensemble_v2_topk_policy"
    assert promoted[0]["signal_source"] == "sparse_tangent_inverse_risk"
    assert promoted[0]["sparse_tangent_selected"] is True
    assert promoted[1]["signal"] == "BUY"
    assert promoted[1]["has_buy_signal"] == 1
    assert promoted[1]["alpha_allocation"]["selected"] is True
    assert promoted[1]["alpha_allocation"]["potential_buy"] is False
    assert promoted[1].get("sparse_tangent_selected") is True


def test_sparse_tangent_allocation_uses_alpha_policy_buy_signal_count():
    rows = [
        {
            "symbol": "2330",
            "chip_score": 20.0,
            "tech_score": 15.0,
            "confidence": 0.76,
            "signal": "BUY",
            "has_buy_signal": 1,
            "score": 70.0,
            "ml_forecast_pct": 0.03,
            **_trade_ev(0.03),
            "alpha_context": {"edge_bucket": "trend_following"},
            "score_components": _score_components(final_score=70.0, ml_edge=21.0),
        },
        {
            "symbol": "2317",
            "chip_score": 19.0,
            "tech_score": 14.0,
            "confidence": 0.72,
            "signal": "BUY",
            "has_buy_signal": 1,
            "score": 69.0,
            "ml_forecast_pct": 0.02,
            **_trade_ev(0.02),
            "alpha_context": {"edge_bucket": "mean_reversion"},
            "score_components": _score_components(final_score=69.0, ml_edge=20.0),
        },
        {
            "symbol": "2454",
            "chip_score": 18.0,
            "tech_score": 13.0,
            "confidence": 0.70,
            "signal": "BUY",
            "has_buy_signal": 1,
            "score": 68.0,
            "ml_forecast_pct": 0.01,
            **_trade_ev(0.01),
            "alpha_context": {"edge_bucket": "defensive_accumulation"},
            "score_components": _score_components(final_score=68.0, ml_edge=19.0),
        },
    ]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=2, slate_size=2),
        regime_label="sideways",
    )

    selected = [row for row in promoted if row.get("alpha_allocation", {}).get("selected")]
    assert len(selected) == 2
    assert selected[0]["alpha_allocation"]["capacity_policy"] == "endogenous_positive_marginal_utility_no_hard_top_k"
    assert selected[0]["alpha_allocation"]["hard_minimum_fill"] is False


def test_sparse_tangent_allocation_does_not_pre_cut_by_buy_signal_rank():
    rows = [
        {
            "symbol": "1111",
            "chip_score": 25.0,
            "tech_score": 25.0,
            "confidence": 0.80,
            "signal": "HOLD",
            "has_buy_signal": 0,
            "score": 99.0,
            "ml_forecast_pct": 0.001,
            **_trade_ev(0.001),
            "score_components": _score_components(final_score=99.0, ml_edge=25.0),
        },
        {
            "symbol": "2222",
            "chip_score": 18.0,
            "tech_score": 18.0,
            "confidence": 0.78,
            "signal": "HOLD",
            "has_buy_signal": 0,
            "score": 75.0,
            "ml_forecast_pct": 0.05,
            **_trade_ev(0.05),
            "score_components": _score_components(final_score=75.0, ml_edge=20.0),
        },
    ]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=2),
    )

    selected = [row for row in promoted if row.get("alpha_allocation", {}).get("selected")]
    assert [row["symbol"] for row in selected] == ["1111", "2222"]
    allocations = {row["symbol"]: row["alpha_allocation"] for row in promoted}
    assert allocations["1111"]["selection_reason"] == "selected_positive_edge_sparse_weight"
    assert allocations["1111"]["sparse_weight_state"] == "selected_positive_sparse_weight"
    assert allocations["1111"]["allocation_rank"] == 1
    assert allocations["1111"]["allocation_rank_policy"] == "diagnostic_only_not_capacity_gate"
    assert allocations["2222"]["allocation_rank"] == 2
    assert allocations["2222"]["sparse_weight_state"] == "selected_positive_sparse_weight"
    assert allocations["2222"]["sparse_diagnostics"]["evaluated_candidate_count"] == 2
    assert allocations["2222"]["sparse_diagnostics"]["optimizer_evaluated_candidate_count"] == 2


def test_sparse_tangent_allocation_keeps_cash_when_explicit_forecast_has_no_edge():
    rows = [
        {
            "symbol": "2330",
            "chip_score": 20.0,
            "tech_score": 15.0,
            "confidence": 0.80,
            "signal": "HOLD",
            "has_buy_signal": 0,
            "score": 95.0,
            "ml_forecast_pct": 0.0,
            **_trade_ev(0.0),
            "score_components": _score_components(final_score=95.0, ml_edge=20.0),
        },
        {
            "symbol": "2317",
            "chip_score": 19.0,
            "tech_score": 14.0,
            "confidence": 0.78,
            "signal": "HOLD",
            "has_buy_signal": 0,
            "score": 94.0,
            "ml_forecast_pct": 0.0,
            **_trade_ev(0.0),
            "score_components": _score_components(final_score=94.0, ml_edge=19.0),
        },
    ]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=2, slate_size=2),
    )

    assert all(row["signal"] == "HOLD" for row in promoted)
    assert all(row.get("has_buy_signal") == 0 for row in promoted)
    assert all(row.get("sparse_tangent_selected") is not True for row in promoted)
    allocations = [row.get("alpha_allocation") for row in promoted]
    assert all(isinstance(allocation, dict) for allocation in allocations)
    assert all(allocation["selected"] is False for allocation in allocations)
    assert all(allocation["allows_empty_portfolio"] is True for allocation in allocations)
    assert all(allocation["hard_minimum_fill"] is False for allocation in allocations)
    assert all(allocation["selection_policy"] == "positive_expected_return_sparse_weights_no_forced_fill" for allocation in allocations)
    assert all(allocation["selection_reason"] == "no_positive_expected_return" for allocation in allocations)
    assert all(allocation["sparse_weight_state"] == "zero_sparse_weight_after_inverse_risk" for allocation in allocations)
    assert all(allocation["expected_return"] == 0.0 for allocation in allocations)
    assert all(allocation["positive_expected_edge"] is False for allocation in allocations)
    assert all("single_name_weight" in allocation for allocation in allocations)
    assert all("single_name_weight_limit" in allocation for allocation in allocations)
    assert all("drawdown_state" in allocation for allocation in allocations)
    assert all("live_backtest_divergence" in allocation for allocation in allocations)
    assert all("turnover_pressure" in allocation for allocation in allocations)
    assert all(allocation["sparse_diagnostics"]["candidate_count"] == 2 for allocation in allocations)
    assert all(allocation["sparse_diagnostics"]["evaluated_candidate_count"] == 2 for allocation in allocations)
    assert all(allocation["sparse_diagnostics"]["positive_edge_count"] == 0 for allocation in allocations)
    assert all(allocation["sparse_diagnostics"]["selected_count"] == 0 for allocation in allocations)
    assert all(allocation["sparse_diagnostics"]["zero_selection_allowed"] is True for allocation in allocations)


def test_sparse_tangent_allocation_blocks_score_only_expected_return_fallback():
    rows = [{
        "symbol": "2330",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 96.0,
        "score_components": _score_components(final_score=96.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1, include_fusion=False),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["expected_return_source"] == "l4_alpha_ev_missing_no_expected_return"
    assert allocation["selection_reason"] == "not_eligible_for_sparse_input"


def test_sparse_tangent_allocation_does_not_persist_candidate_time_s12_payload():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "insufficient_samples",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": None,
        "trade_expected_return_source": "s12_replay_trade_outcomes:global_insufficient_samples",
        "sampleCount": 0,
        "sample_policy": "verified_s12_buy_trade_outcomes_only",
        "s12_entry_context": {
            "vwap_fast_acceptance": True,
            "vwap_slow_context": "overhead_supply",
            "htf_hard_block": False,
            "equity_mutation_risk_haircuts": ["1h_short_risk_haircut"],
            "multiplier": 0.81,
        },
        "cold_start_policy": {
            "s12_context_multiplier": 0.81,
            "s12_context_haircuts": ["1h_short_risk_haircut"],
        },
    }
    rows = [{
        "symbol": "2330",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 96.0,
        "s12_trade_ev": payload,
        "score_components": _score_components(final_score=96.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert "s12_trade_ev" not in allocation
    assert allocation["allocator_edge_resolver"]["abstention"] is True
    assert allocation["allocator_edge_resolver"]["candidate_contract"] == (
        "expected_return_abstention_selection_utility_may_remain_available"
    )


def test_sparse_tangent_allocation_ignores_s12_setup_ev_in_evening_allocation():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "setup_only",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.012,
        "trade_expected_return_source": "s12_structural_setup_cold_start_ev",
        "execution_ready": False,
        "execution_gate_required": "s12_reaction_ready",
        "sample_policy": "s12_structural_setup_cold_start_no_replay",
    }
    rows = [{
        "symbol": "2330",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 96.0,
        "s12_trade_ev": payload,
        "score_components": _score_components(final_score=96.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert "s12_trade_ev" not in allocation
    assert allocation["allocator_edge_resolver"]["abstention"] is True


def test_sparse_tangent_allocation_records_allocator_edge_resolver_without_heat_override():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.0031,
        "trade_expected_return_source": "s12_structural_cold_start_ev",
        "sample_policy": "s12_structural_cold_start_no_replay",
        "s12_structural_targets": {
            "target_quality_state": "structure_targets",
            "reward_confidence_multiplier": 1.0,
            "structure_stop_source": "s12_structure_stop",
        },
        "candidate_s12_entry_context": {
            "detail_available": True,
            "vwap_fast_acceptance": True,
            "state": "reaction_ready",
        },
    }
    rows = [{
        "symbol": "6257",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 96.0,
        "s12_trade_ev": payload,
        "market_heat_expected_return": 0.0088,
        "score_components": _score_components(final_score=96.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = promoted[0]["alpha_allocation"]
    resolver = allocation["allocator_edge_resolver"]
    assert allocation["expected_return"] == 0.0
    assert allocation["expected_return_owner"] == "risk_abstention"
    assert resolver["expected_return_owner"] == "risk_abstention"
    assert resolver["expected_return"] == 0.0
    assert resolver["abstention"] is True
    assert resolver["candidate_contract"] == (
        "expected_return_abstention_selection_utility_may_remain_available"
    )
    assert resolver["expected_return_source"] == "l4_alpha_ev_missing_no_expected_return"
    assert resolver["policy"] == (
        "invalid_or_missing_canonical_l4_blocks_expected_return_ownership_not_score_v2_allocation"
    )
    assert resolver["primary_expected_return_available"] is False
    assert "s12_trade_ev" not in allocation


def test_sparse_tangent_allocation_rejects_positive_candidate_time_s12_as_conditional_edge():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.0031,
        "trade_expected_return_source": "s12_structural_cold_start_ev",
        "sample_policy": "s12_structural_cold_start_no_replay",
        "s12_structural_targets": {
            "target_quality_state": "structure_targets",
            "reward_confidence_multiplier": 1.0,
            "structure_stop_source": "s12_structure_stop",
        },
        "candidate_s12_entry_context": {
            "detail_available": True,
            "vwap_fast_acceptance": True,
            "state": "reaction_ready",
        },
    }
    rows = [{
        "symbol": "6257",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 96.0,
        "s12_trade_ev": payload,
        "market_heat_expected_return": 0.0088,
        "score_components": _score_components(final_score=96.0, chip_flow=24.0, technical_structure=22.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["promotion_conditional_admission"] is False
    assert allocation["allocator_edge_resolver"]["abstention"] is True


def test_sparse_tangent_allocation_ignores_negative_candidate_s12_peer_replay():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.0002534981,
        "trade_expected_return_source": "s12_structural_cold_start_ev",
        "sample_policy": "s12_structural_cold_start_no_replay",
        "s12_structural_targets": {
            "target_quality_state": "r_multiple_fallback_both",
            "reward_confidence_multiplier": 0.65,
            "target1_source": "s12_structure_exit_plan.r_multiple_fallback_1r",
            "target2_source": "s12_structure_exit_plan.r_multiple_fallback_2r",
            "structure_stop_source": "s12_structure_stop",
        },
        "candidate_s12_entry_context": {
            "detail_available": False,
        },
        "replay_bootstrap": {
            "bootstrap_scope": "market_segment_alpha_bucket",
            "sampleCount": 178,
            "minSamples": 30,
            "sampleDateCount": 3,
            "minSampleDates": 8,
            "trade_expected_return_net_pct": -0.005258,
            "expected_R": -0.365635,
            "trade_expected_return_source": "s12_replay_trade_outcomes:market_segment_alpha_bucket_insufficient_sample_dates",
        },
    }
    rows = [{
        "symbol": "6781",
        "chip_score": 38.7,
        "tech_score": 21.5,
        "confidence": 0.60,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 63.9,
        "s12_trade_ev": payload,
        "market_heat_expected_return": 0.00493754,
        "score_components": _score_components(
            final_score=63.9,
            chip_flow=24.2,
            technical_structure=15.1,
            fundamental_quality=14.4,
            ml_edge=6.9,
        ),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.0, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["allocator_edge_resolver"]["abstention"] is True
    assert "s12_trade_ev" not in allocation


def test_sparse_tangent_allocation_does_not_use_positive_peer_replay_as_candidate_edge():
    payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.0031,
        "trade_expected_return_source": "s12_structural_cold_start_ev",
        "sample_policy": "s12_structural_cold_start_no_replay",
        "s12_structural_targets": {
            "target_quality_state": "r_multiple_fallback_both",
            "reward_confidence_multiplier": 0.65,
            "target1_source": "s12_structure_exit_plan.r_multiple_fallback_1r",
            "target2_source": "s12_structure_exit_plan.r_multiple_fallback_2r",
            "structure_stop_source": "s12_structure_stop",
        },
        "candidate_s12_entry_context": {
            "detail_available": False,
        },
        "replay_bootstrap": {
            "bootstrap_scope": "market_segment_alpha_bucket",
            "sampleCount": 72,
            "minSamples": 30,
            "sampleDateCount": 3,
            "minSampleDates": 8,
            "trade_expected_return_net_pct": 0.0062,
            "expected_R": 0.18,
            "trade_expected_return_source": "s12_replay_trade_outcomes:market_segment_alpha_bucket_insufficient_sample_dates",
        },
    }
    rows = [{
        "symbol": "2330",
        "chip_score": 24.0,
        "tech_score": 22.0,
        "confidence": 0.82,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "s12_trade_ev": payload,
        "market_heat_expected_return": 0.0088,
        "score_components": _score_components(final_score=82.0, chip_flow=24.0, technical_structure=22.0, ml_edge=12.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["promotion_conditional_admission"] is False
    assert allocation["allocator_edge_resolver"]["abstention"] is True


def test_sparse_tangent_allocation_does_not_accept_market_heat_as_expected_edge():
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
        "market_heat_score": 0.82,
        "market_heat_expected_return": 0.0042,
        "alpha_context": {
            "market_heat_score": 0.82,
            "market_heat_alpha": 1.64,
            "market_heat_expected_return": 0.0042,
        },
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1, include_fusion=False),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["expected_return_source"] == "l4_alpha_ev_missing_no_expected_return"
    assert allocation["market_heat_score"] == pytest.approx(0.82)
    assert allocation["market_heat_expected_return"] == pytest.approx(0.0042)


def test_sparse_tangent_allocation_uses_validated_l4_as_fusion_upstream():
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "l4_alpha_ev": _l4_alpha_ev(0.021),
        "score_components": _score_components(
            final_score=82.0,
            chip_flow=22.0,
            technical_structure=23.0,
            fundamental_quality=18.0,
            ml_edge=20.0,
        ),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = promoted[0]["alpha_allocation"]
    resolver = allocation["allocator_edge_resolver"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return"] == pytest.approx(0.021)
    assert allocation["expected_return_source"] == "allocator_ev_fusion:day_t_causal_l4_residual_overlay"
    assert allocation["expected_return_owner"] == "allocator_ev_fusion"
    assert allocation["l4_alpha_ev"]["validation_decision"] == "PASS"
    assert "s12_trade_ev" not in allocation
    assert resolver["expected_return_owner"] == "allocator_ev_fusion"
    assert resolver["candidate_contract"] == "production_allocator_ev_fusion_l4_residual_overlay"


def test_sparse_tangent_allocation_does_not_turn_unvalidated_l4_into_fallback_edge():
    payload = _l4_alpha_ev(0.021, method="empirical_bucket")
    payload["promotion_state"] = "shadow_only"
    payload["validation_packet"] = {"decision": "FAIL", "failed_gates": ["walk_forward"]}
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "l4_alpha_ev": payload,
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["expected_return_source"] == "l4_alpha_ev:stacked_meta_calibrator_validation_failed_no_expected_return"
    assert "validation_packet_not_pass" in allocation["l4_alpha_ev"]["blockers"]
    assert allocation["allocator_edge_resolver"]["abstention"] is True
    assert "empirical_bucket_not_production_alpha_ev_owner" in allocation["l4_alpha_ev"]["blockers"]


def test_sparse_tangent_allocation_uses_l4_fusion_value_and_ignores_candidate_s12():
    cold_payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.0002534981,
        "trade_expected_return_source": "s12_structural_cold_start_ev",
        "sample_policy": "s12_structural_cold_start_no_replay",
        "s12_structural_targets": {
            "target_quality_state": "r_multiple_fallback_both",
            "reward_confidence_multiplier": 0.65,
        },
        "candidate_s12_entry_context": {"detail_available": False},
    }
    rows = [{
        "symbol": "6781",
        "chip_score": 38.7,
        "tech_score": 21.5,
        "confidence": 0.60,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 72.0,
        "s12_trade_ev": cold_payload,
        "l4_alpha_ev": _l4_alpha_ev(0.018),
        "score_components": _score_components(
            final_score=72.0,
            chip_flow=24.2,
            technical_structure=15.1,
            fundamental_quality=14.4,
            ml_edge=6.9,
        ),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy=_sparse_policy(buy_signal_count=1, slate_size=1),
    )

    allocation = promoted[0]["alpha_allocation"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return"] == pytest.approx(0.018)
    assert allocation["expected_return_owner"] == "allocator_ev_fusion"
    assert allocation["allocator_edge_resolver"]["conditional_admission_allowed"] is False
    assert "s12_trade_ev" not in allocation


def test_sparse_tangent_allocation_uses_allocator_ev_fusion_when_artifact_is_configured():
    s12_payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": 0.006,
        "trade_expected_return_source": "s12_replay_trade_outcomes",
        "sample_policy": "verified_s12_symbol_replay",
        "bootstrap_scope": "symbol",
        "s12_structural_targets": {
            "target_quality_state": "structure_targets",
            "reward_confidence_multiplier": 0.92,
        },
        "candidate_s12_entry_context": {"detail_available": True, "ready": True},
    }
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "s12_trade_ev": s12_payload,
        "l4_alpha_ev": _l4_alpha_ev(0.018),
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy={
            **_sparse_policy(buy_signal_count=1, slate_size=1),
            "allocatorEvFusion": _allocator_ev_fusion_artifact(),
        },
    )

    allocation = promoted[0]["alpha_allocation"]
    resolver = allocation["allocator_edge_resolver"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return_owner"] == "allocator_ev_fusion"
    assert allocation["expected_return"] == pytest.approx(0.018)
    assert allocation["allocator_ev_fusion"]["status"] == "loaded"
    assert allocation["allocator_ev_fusion"]["l4_expected_return"] == pytest.approx(0.018)
    assert allocation["l4_alpha_ev"]["expected_return_owner"] == "l4_alpha_ev"
    assert "s12_trade_ev" not in allocation
    assert resolver["expected_return_owner"] == "allocator_ev_fusion"
    assert resolver["candidate_contract"] == "production_allocator_ev_fusion_l4_residual_overlay"
    assert resolver["conditional_admission_allowed"] is False


def test_sparse_tangent_allocation_abstains_assistive_fusion_to_valid_l4():
    s12_payload = {
        "schema_version": "s12-trade-ev-v1",
        "status": "loaded",
        "semantic": "trade_expected_return_not_5bar_close_forecast",
        "trade_expected_return_net_pct": -0.02,
        "trade_expected_return_source": "s12_replay_trade_outcomes",
        "sample_policy": "verified_s12_symbol_replay",
        "bootstrap_scope": "symbol",
        "candidate_s12_entry_context": {"detail_available": True, "ready": True},
    }
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "s12_trade_ev": s12_payload,
        "l4_alpha_ev": _l4_alpha_ev(0.018),
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]
    assistive_artifact = _allocator_ev_fusion_artifact(
        promotion_state="production_assistive",
        promotion_tier="assistive",
        primary_expected_return_allowed=False,
    )

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy={
            **_sparse_policy(buy_signal_count=1, slate_size=1),
            "allocatorEvFusion": assistive_artifact,
        },
    )

    allocation = promoted[0]["alpha_allocation"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return_owner"] == "l4_alpha_ev"
    assert allocation["allocator_edge_resolver"]["candidate_contract"] == "production_l4_alpha_ev_base"
    assert allocation["expected_return"] == pytest.approx(0.018)
    assert allocation["allocator_ev_fusion"]["status"] == "rejected"
    assert allocation["allocator_ev_fusion"]["promotion_tier"] == "assistive"
    assert allocation["allocator_ev_fusion"]["primary_expected_return_allowed"] is False
    assert "production_approval_missing" in allocation["allocator_ev_fusion"]["blockers"]
    assert allocation["allocator_ev_fusion"]["overlay_status"] == "rejected"
    assert allocation["allocator_ev_fusion"]["fusion_residual_adjustment"] == 0.0


def test_legacy_fusion_heads_are_rejected_without_discarding_valid_l4():
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "l4_alpha_ev": _l4_alpha_ev(0.018),
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]
    fusion_v5 = _allocator_ev_fusion_artifact(
        schema_version="allocator-ev-fusion-artifact-v11",
        expected_return_semantic="execution_probability_times_conditional_replay_net_return",
        selection_model={
            "status": "fitted",
            "intercept": 0.0,
            "coefficients": {"l4_expected_return": 1.0},
        },
        conditional_execution_return_model={
            "status": "fitted",
            "intercept": 0.02,
            "coefficients": {"s12_trade_expected_return": 1.0},
        },
        execution_probability_model={
            "status": "fitted",
            "intercept": 0.0,
            "link_function": "logit",
            "coefficients": {"s12_available": 1.0},
        },
    )

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy={
            **_sparse_policy(buy_signal_count=1, slate_size=1),
            "allocatorEvFusion": fusion_v5,
        },
    )

    allocation = promoted[0]["alpha_allocation"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return_owner"] == "l4_alpha_ev"
    assert allocation["allocator_edge_resolver"]["candidate_contract"] == "production_l4_alpha_ev_base"
    assert allocation["expected_return"] == pytest.approx(0.018)
    assert allocation["allocator_ev_fusion"]["status"] == "rejected"
    assert "third_selection_serving_head_forbidden" in allocation["allocator_ev_fusion"]["blockers"]
    assert "legacy_s12_serving_heads_forbidden" in allocation["allocator_ev_fusion"]["blockers"]
    assert allocation["allocator_ev_fusion"]["overlay_status"] == "rejected"


def test_sparse_tangent_allocation_abstains_invalid_fusion_to_valid_l4():
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "s12_trade_ev": {
            "schema_version": "s12-trade-ev-v1",
            "status": "loaded",
            "trade_expected_return_net_pct": 0.006,
            "trade_expected_return_source": "s12_replay_trade_outcomes",
            "bootstrap_scope": "symbol",
            "sample_policy": "verified_s12_symbol_replay",
        },
        "l4_alpha_ev": _l4_alpha_ev(0.018),
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]
    invalid_artifact = _allocator_ev_fusion_artifact(
        validation_packet={"decision": "FAIL", "failed_gates": ["walk_forward"]},
        coefficients={"l4_expected_return": 1.0},
    )

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy={
            **_sparse_policy(buy_signal_count=1, slate_size=1),
            "allocatorEvFusion": invalid_artifact,
        },
    )

    allocation = promoted[0]["alpha_allocation"]
    assert promoted[0]["signal"] == "BUY"
    assert allocation["expected_return_owner"] == "l4_alpha_ev"
    assert allocation["allocator_edge_resolver"]["candidate_contract"] == "production_l4_alpha_ev_base"
    assert allocation["expected_return"] == pytest.approx(0.018)
    assert allocation["allocator_ev_fusion"]["status"] == "rejected"
    assert "validation_packet_not_pass" in allocation["allocator_ev_fusion"]["blockers"]
    assert "third_selection_serving_head_forbidden" in allocation["allocator_ev_fusion"]["blockers"]
    assert allocation["allocator_ev_fusion"]["overlay_status"] == "rejected"


def test_sparse_tangent_allocation_rejects_legacy_safe_abstention_baseline_without_s12_fallback():
    rows = [{
        "symbol": "3661",
        "chip_score": 22.0,
        "tech_score": 23.0,
        "confidence": 0.78,
        "signal": "HOLD",
        "has_buy_signal": 0,
        "score": 82.0,
        "s12_trade_ev": {
            "schema_version": "s12-trade-ev-v1",
            "status": "loaded",
            "trade_expected_return_net_pct": 0.012,
            "trade_expected_return_source": "s12_replay_trade_outcomes:symbol",
            "bootstrap_scope": "symbol",
            "sample_policy": "verified_s12_symbol_replay",
        },
        "score_components": _score_components(final_score=82.0, ml_edge=20.0),
    }]
    baseline = {
        "artifact_contract_version": "allocator-ev-fusion-contract-v12",
        "expected_return_owner": "allocator_ev_fusion",
        "feature_semantic_version": "allocator-ev-fusion-market-conditioned-components-v3-lineage-bound",
        "label_schema_version": "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4",
        "model_version": "allocator-ev-fusion-abstention-baseline-v1",
        "output_is_net_of_costs": True,
        "primary_expected_return_allowed": False,
        "promotion_state": "safe_abstention",
        "serving_mode": "abstention_baseline",
        "validation_packet": {
            "alpha_quality_passed": False,
            "decision": "PASS",
            "scope": "operational_safety_only",
        },
    }

    promoted = apply_sparse_tangent_allocation(
        rows,
        ranking_config={"enabled": True, "promoteMinForecastPct": 0.005, "promoteMinMlEdge": 0.0},
        alpha_policy={
            **_sparse_policy(buy_signal_count=1, slate_size=1),
            "allocatorEvFusion": baseline,
        },
    )

    allocation = _assert_l4_ev_abstention(promoted[0])
    assert allocation["allocator_ev_fusion"]["status"] == "rejected"


def test_batch_predict_http_fallback_uses_predict_v2(monkeypatch):
    pytest.importorskip("httpx")
    from services import modal_client

    monkeypatch.setattr(modal_client, "_USE_MODAL", False)
    monkeypatch.setattr(modal_client, "_ML_SERVICE_URL", "https://ml.example.com")

    observed = {}

    async def _fake_http_batch(path: str, payloads: list[dict], concurrency: int):
        observed["path"] = path
        observed["concurrency"] = concurrency
        observed["payloads"] = payloads
        return [{"ok": True}]

    monkeypatch.setattr(modal_client, "_http_batch", _fake_http_batch)

    result = asyncio.run(modal_client.batch_predict([{"symbol": "2330"}]))

    assert result == [{"ok": True}]
    assert observed["path"] == "/predict/v2"


def test_write_predictions_to_d1_preserves_policy_signal_source(monkeypatch):

    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    predictions = {
        "2330": {
            "signal": "HOLD",
            "confidence": 0.31,
            "forecast_pct": 0.004,
            "entry_price": 100.0,
            "stop_loss": 95.0,
            "target1": 108.0,
            "target2": 112.0,
            "feature_version": "v2",
            "ensemble_v2": {
                "signal": "BUY",
                "signal_source": "ensemble_v2_topk_policy",
            },
            "models": {},
            "forecasts": {},
            "arf_features": {},
        }
    }

    write_predictions_to_d1(predictions, {"2330": 1})

    insert_params = captured["statements"][2][1]
    forecast_data = insert_params[4]
    assert '"signal_source": "ensemble_v2_topk_policy"' in forecast_data


def test_ml_vote_summary_counts_weight_gated_models_as_reported():
    summary = build_ml_vote_summary_data(
        {
            "rank_scores": {
                "LightGBM": 0.61,
                "XGBoost": 0.61,
                "ExtraTrees": 0.52,
                "TabM": 0.56,
                "GNN": 0.47,
                "DLinear": 0.40,
                "PatchTST": 0.60,
                "iTransformer": 0.65,
            },
            "dlinear": {"forecast_pct": -0.01},
            "patchtst": {"forecast_pct": 0.015},
            "itransformer": {"forecast_pct": 0.02},
            "timesfm": {"forecast_pct": -0.02},
            "ensemble_v2": {
                "forecast_pct": 0.0066,
                "weights": {
                    "LightGBM": 0.02,
                    "XGBoost": 0.02,
                    "ExtraTrees": 0.02,
                    "TabM": 0.0,
                    "GNN": 0.06,
                    "DLinear": 0.0,
                    "PatchTST": 0.17,
                    "iTransformer": 0.24,
                    "TimesFM": 0.0,
                },
                "contributing_models": ["LightGBM", "XGBoost", "ExtraTrees", "GNN", "PatchTST", "iTransformer"],
            },
        },
        {"up": 0, "down": 0, "total": 0},
    )

    assert summary["reported"] == 8
    assert summary["missing"] == 0
    assert summary["activeWeightCount"] == 6
    assert summary["zeroWeightModels"] == ["TabM", "DLinear"]


_SERVED_ROSTERS = (
    ("GNN",),
    ("LightGBM", "ExtraTrees", "TabM", "GNN"),
    ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer"),
    ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN", "DLinear", "PatchTST", "iTransformer"),
)


def _served_roster_prediction(roster):
    stale = {} if "XGBoost" in roster else {"XGBoost": 0.9}
    return {
        "rank_scores": {**stale, **{name: 0.3 + 0.1 * index for index, name in enumerate(roster)}},
        "ensemble_v2": {
            "model_order": list(roster),
            "weights": {name: round(1 / len(roster), 8) for name in roster},
            "contributing_models": list(roster),
        },
    }


@pytest.mark.parametrize("roster", _SERVED_ROSTERS, ids=lambda roster: f"{len(roster)}_models")
def test_ml_vote_summary_tracks_the_served_ensemble_roster(roster):
    summary = build_ml_vote_summary_data(_served_roster_prediction(roster), {"up": 0, "down": 0, "total": 0})

    assert summary["total"] == len(roster)
    assert summary["reported"] == len(roster)
    assert summary["missing"] == 0
    assert summary["bullish"] + summary["bearish"] + summary["flat"] == len(roster)
    assert summary["activeWeightCount"] == len(roster)
    assert summary["contributingModels"] == list(roster)


def test_ml_vote_summary_roster_does_not_follow_the_checkout_r33_constant(monkeypatch):
    from services import alpha_model_roster

    core4 = ("LightGBM", "ExtraTrees", "TabM", "GNN")
    monkeypatch.setattr(alpha_model_roster, "R33_MODELS", ("GNN",))
    summary = build_ml_vote_summary_data(_served_roster_prediction(core4), {"up": 0, "down": 0, "total": 0})

    assert summary["total"] == 4
    assert summary["missing"] == 0
    assert summary["contributingModels"] == list(core4)


def test_core_family_vote_deduplicates_exact_same_model_scores_within_family():
    vote = build_core_family_vote(
        {
            "rank_scores": {
                "LightGBM": 0.72,
                "XGBoost": 0.72,
                "ExtraTrees": 0.63,
                "TabM": 0.61,
                "GNN": 0.58,
                "DLinear": 0.40,
                "PatchTST": 0.60,
                "iTransformer": 0.60,
            },
            "patchtst": {"forecast_pct": 0.01},
            "itransformer": {"forecast_pct": 0.01},
            "dlinear": {"forecast_pct": -0.01},
            "ensemble_v2": {
                "weights": {
                    "LightGBM": 0.2,
                    "XGBoost": 0.3,
                    "ExtraTrees": 0.1,
                    "TabM": 0.1,
                    "GNN": 0.1,
                    "PatchTST": 0.2,
                    "iTransformer": 0.2,
                    "DLinear": 0.1,
                }
            },
        }
    )

    assert vote["families"]["tree"]["effective_model_count"] == 2
    assert vote["families"]["tree"]["duplicate_model_groups"] == [["XGBoost", "LightGBM"]]
    assert vote["families"]["learned_sequence"]["effective_model_count"] == 2
    assert vote["families"]["learned_sequence"]["duplicate_guard_applied"] is True
    assert vote["effective_model_vote_count"] < 8


def test_write_predictions_to_d1_clears_stale_per_model_rows(monkeypatch):

    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    written = write_predictions_to_d1(
        {
            "2330": {
                "signal": "HOLD",
                "confidence": 0.31,
                "entry_price": 100.0,
                "stop_loss": 95.0,
                "target1": 108.0,
                "target2": 112.0,
                "feature_version": "v2",
                "ensemble_v2": {"signal": "HOLD", "signal_source": "ensemble_v2"},
                "rank_scores": {"XGBoost": 0.6},
            }
        },
        {"2330": 1},
        run_date="2026-04-29",
    )

    stale_cleanup_sql, stale_cleanup_params = captured["statements"][1]
    assert "model_name!='ensemble'" in stale_cleanup_sql
    assert "prediction_date = ?" in stale_cleanup_sql
    assert stale_cleanup_params == [1, "2026-04-29"]
    assert written == 2


def test_write_predictions_to_d1_persists_active8_challenger_rows(monkeypatch):
    from services.active8_score_semantics import MODEL_TARGET_SEMANTIC_VERSION


    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    written = write_predictions_to_d1(
        {
            "2330": {
                "signal": "HOLD",
                "confidence": 0.31,
                "entry_price": 100.0,
                "stop_loss": 95.0,
                "target1": 108.0,
                "target2": 112.0,
                "feature_version": "v2",
                "ensemble_v2": {"signal": "HOLD", "signal_source": "ensemble_v2"},
                "rank_scores": {"XGBoost": 0.6},
                "challenger_rank_scores": {"XGBoost": 0.67, "CatBoost": 0.9},
                "challenger_model_score_lineage": {
                    "semantic_version": "active8-same-market-percentile-v1",
                    "target_semantic_version": MODEL_TARGET_SEMANTIC_VERSION,
                    "market_segment": "LISTED",
                    "model_set_signature": "sha256:test",
                    "artifact_versions": {"XGBoost": "vCandidate"},
                    "artifact_ids": {
                        "XGBoost": "XGBoost:vCandidate:monthly_release",
                    },
                    "artifact_checksums": {
                        "XGBoost": "sha256:" + "a" * 64,
                    },
                    "candidate_types": {"XGBoost": "monthly_release"},
                    "raw_scores": {"XGBoost": 0.73},
                },
            }
        },
        {"2330": 1},
        run_date="2026-06-27",
    )

    challenger_rows = [
        params
        for sql, params in captured["statements"]
        if "model_name" in sql and len(params) > 1 and params[1] == "XGBoost::challenger"
    ]
    retired_rows = [
        params
        for sql, params in captured["statements"]
        if "model_name" in sql and len(params) > 1 and params[1] == "CatBoost::challenger"
    ]
    challenger_payload = json.loads(challenger_rows[0][5])

    assert written == 3
    assert len(challenger_rows) == 1
    assert retired_rows == []
    assert challenger_payload["rank_score"] == 0.67
    assert challenger_payload["source"] == "model_pool_stage2_challenger"
    signal = challenger_payload["model_signal"]
    assert signal["artifact_version"] == "vCandidate"
    assert signal["artifact_id"] == "XGBoost:vCandidate:monthly_release"
    assert signal["artifact_checksum"] == "sha256:" + "a" * 64
    assert signal["candidate_type"] == "monthly_release"
    assert signal["raw_score"] == 0.73
    assert signal["rank_score"] == 0.67
    assert signal["production_effect"] is False
    assert signal["vote_weight"] == 0.0


def test_write_predictions_to_d1_keeps_timesfm_sidecar_out_of_alpha_rows(monkeypatch):

    captured = {}

    def _fake_batch_execute(statements):
        captured["statements"] = statements
        return {"success_count": len(statements)}

    monkeypatch.setattr(recommendation_service, "_predictions_batch_execute", _fake_batch_execute)

    written = write_predictions_to_d1(
        {
            "2330": {
                "signal": "HOLD",
                "confidence": 0.31,
                "entry_price": 100.0,
                "stop_loss": 95.0,
                "target1": 108.0,
                "target2": 112.0,
                "feature_version": "v2",
                "ensemble_v2": {"signal": "HOLD", "signal_source": "ensemble_v2"},
                "timesfm": {
                    "forecast_pct": -0.0123,
                    "confidence": 0.61,
                    "n_used": 1024,
                    "model_version": "v20260612T160113_timesfm25_ctx1024",
                },
            }
        },
        {"2330": 1},
        run_date="2026-06-14",
    )

    timesfm_rows = [
        params
        for sql, params in captured["statements"]
        if "model_name" in sql and len(params) > 1 and params[1] == "TimesFM"
    ]
    ensemble_payload = json.loads(captured["statements"][2][1][4])

    assert written == 1
    assert timesfm_rows == []
    assert ensemble_payload["timesfm"]["forecast_pct"] == -0.0123
    assert ensemble_payload["timesfm"]["n_used"] == 1024
    assert ensemble_payload["timesfm_sidecar"]["schema_version"] == "timesfm-l1-75-sidecar-v1"
    assert ensemble_payload["timesfm_sidecar"]["direct_alpha_blocked"] is True
    assert ensemble_payload["timesfm_sidecar"]["l2_feature_input_active"] is False
    assert ensemble_payload["timesfm_sidecar"]["l2_feature_input_blocked_reason"] == "requires_formal137_registry_retrain_release"
    assert ensemble_payload["timesfm_sidecar"]["features"]["forecast_return"] == -0.0123


def test_prune_predictions_outside_universe_deletes_same_date_non_universe(monkeypatch):
    captured = {}

    def _fake_execute(sql, params, timeout=60):
        captured["sql"] = sql
        captured["params"] = params
        captured["timeout"] = timeout
        return {"meta": {"changes": 12}}

    monkeypatch.setattr(recommendation_service, "_predictions_execute", _fake_execute)
    monkeypatch.setattr(recommendation_service, "_predictions_query", lambda *_args, **_kwargs: [{"stock_id": 9}])

    deleted = prune_predictions_outside_universe([1, 2, 3], "2026-04-30")

    assert deleted == 12
    assert "DELETE FROM predictions" in captured["sql"]
    assert "prediction_date = ?" in captured["sql"]
    assert "stock_id IN (?)" in captured["sql"]
    assert captured["params"] == ["2026-04-30", 9]
