"""Board #38 PR-2 tests: Score V2 chipFlow=None renormalization, component_floor mask, allocator_ev_fusion flag, backtest parity."""
import json
import polars as pl
import pytest

from services.allocator_ev_fusion import _feature_values
from services.allocator_ev_fusion_artifact_builder import _selection_raw_features
from services.backtest_engine import ScreenerParams, score_multi_factor
from services.recommendation_service import (
    _allocator_edge_quality,
    _renormalize_score_v2_total,
    _score_v2_components_from_row,
    build_score_components,
)


def test_t5_recommendation_service_renormalizes_when_chip_flow_is_none():
    row = {
        "symbol": "8272",
        "score_components": json.dumps({
            "version": "score_v2",
            "components": {
                "mlEdge": 18.0,
                "chipFlow": None,
                "technicalStructure": 18.0,
                "fundamentalQuality": 18.0,
                "newsTheme": 0.0,
            },
        }),
        "score_seed_inputs": {
            "chipFlowSeed40": None,
            "technicalSeed30": 21.6,
            "screenerMomentumSeed20": 14.4,
            "mlEdgeSeed30": 21.6,
            "personaAlphaSeed": 0.0,
        },
        "fundamental_quality_score": 18.0,
    }
    comps = _score_v2_components_from_row(row)
    assert comps["chipFlow"] is None
    total, coverage = _renormalize_score_v2_total(comps)
    assert total == 72.0  # (18 + 18 + 18) * 100 / 75 = 72.0
    assert coverage == 0.75

    # Contrast: genuine 0 chipFlow is NOT renormalized
    comps_zero = {**comps, "chipFlow": 0.0}
    total_zero, cov_zero = _renormalize_score_v2_total(comps_zero)
    assert total_zero == 54.0
    assert cov_zero == 1.0

    payload = build_score_components(row, raw_score=72.0, alpha_policy=None)
    assert payload["components"]["chipFlow"] is None
    assert payload["total"] == 72.0
    assert payload["coverage"] == 0.75


def test_t6_allocator_edge_quality_component_floor_ignores_none_chip_flow():
    row_masked = {
        "symbol": "8272",
        "score": 72.0,
        "score_components": json.dumps({
            "version": "score_v2",
            "components": {
                "mlEdge": 18.0,
                "chipFlow": None,
                "technicalStructure": 20.0,
                "fundamentalQuality": 15.0,
                "newsTheme": 0.0,
            },
        }),
    }
    res = _allocator_edge_quality(
        row_masked,
        payload={"status": "loaded", "execution_ready": True},
        market_heat_expected_return=0.005,
        target_quality={"reward_confidence_multiplier": 1.0},
    )
    # min(20/25, 15/25) = 0.6 (NOT 0.0 from chipFlow=None!)
    assert res["component_floor_quality"] == pytest.approx(0.6, abs=1e-6)

    # Contrast: genuine 0 chipFlow keeps component_floor = 0.0
    row_zero = {
        **row_masked,
        "score_components": json.dumps({
            "version": "score_v2",
            "components": {
                "mlEdge": 18.0,
                "chipFlow": 0.0,
                "technicalStructure": 20.0,
                "fundamentalQuality": 15.0,
                "newsTheme": 0.0,
            },
        }),
    }
    res_zero = _allocator_edge_quality(
        row_zero,
        payload={"status": "loaded", "execution_ready": True},
        market_heat_expected_return=0.005,
        target_quality={"reward_confidence_multiplier": 1.0},
    )
    assert res_zero["component_floor_quality"] == 0.0


def test_t7_allocator_ev_fusion_and_artifact_builder_expose_chip_flow_available_flag():
    masked_row = {
        "score": 72.0,
        "score_components": json.dumps({
            "version": "score_v2",
            "total": 72.0,
            "finalScore": 72.0,
            "components": {
                "mlEdge": 18.0,
                "chipFlow": None,
                "technicalStructure": 20.0,
                "fundamentalQuality": 15.0,
            },
        }),
        "forecast_data": json.dumps({"ensemble_v2": {"avg_rank": 0.7}}),
    }
    present_row = {
        **masked_row,
        "score_components": json.dumps({
            "version": "score_v2",
            "total": 53.0,
            "finalScore": 53.0,
            "components": {
                "mlEdge": 18.0,
                "chipFlow": 0.0,
                "technicalStructure": 20.0,
                "fundamentalQuality": 15.0,
            },
        }),
    }

    f_masked = _feature_values(l4_value=0.01, market_heat_expected_return=0.005, row=masked_row)
    f_present = _feature_values(l4_value=0.01, market_heat_expected_return=0.005, row=present_row)
    assert f_masked["chip_flow_available"] == 0.0
    assert f_masked["chip_flow_norm"] == 0.0
    assert f_present["chip_flow_available"] == 1.0
    assert f_present["chip_flow_norm"] == 0.0

    # Artifact builder parity
    b_masked = _selection_raw_features(masked_row)
    b_present = _selection_raw_features(present_row)
    assert b_masked["chip_flow_available"] == 0.0
    assert b_present["chip_flow_available"] == 1.0


def test_backtest_engine_missing_institutional_rows_do_not_award_neutral_15():
    prices = pl.DataFrame({
        "date": [f"2026-11-{i + 1:02d}" for i in range(25)],
        "open": [100.0 + i for i in range(25)],
        "high": [102.0 + i for i in range(25)],
        "low": [99.0 + i for i in range(25)],
        "close": [101.0 + i for i in range(25)],
        "volume": [1_000_000.0] * 25,
    })
    # Margin-only / null-institutional rows (no foreign/trust/dealer)
    null_inst_chips = pl.DataFrame({
        "date": [f"2026-11-{i + 21:02d}" for i in range(5)],
        "foreign_net": [None] * 5,
        "trust_net": [None] * 5,
        "dealer_net": [None] * 5,
    })
    _, chip_score, _, _, reasons = score_multi_factor(prices, null_inst_chips, 0.0, ScreenerParams())
    assert chip_score == 0.0
    assert "missing_institutional_chip" in reasons
