"""Board #38 PR-2 tests: Score V2 chipFlow=None renormalization, component_floor mask, allocator_ev_fusion flag, backtest parity."""
import json
import math
import polars as pl
import pytest

from services.allocator_ev_fusion import _feature_values
from services.allocator_ev_fusion_artifact_builder import (
    EXECUTION_FEATURE_NAMES,
    RESIDUAL_FEATURE_NAMES,
    SELECTION_FEATURE_NAMES,
    _selection_raw_features,
)
from services.backtest_engine import ScreenerParams, score_multi_factor
from services.recommendation_service import (
    _allocator_edge_quality,
    _compute_seed_total_score,
    _renormalize_score_v2_total,
    _score_v2_components_from_row,
    _score_v2_seed_inputs,
    _score_v2_seed_inputs_from_payload,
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


def test_m3_python_nan_non_finite_masks_while_omitted_key_keeps_legacy_zero():
    # Non-finite values (NaN, Inf, invalid string) -> masked (None) across all entrypoints
    for bad_val in (float("nan"), float("inf"), "abc"):
        row_comp = {
            "score_components": {
                "version": "score_v2",
                "components": {
                    "mlEdge": 18.0,
                    "chipFlow": bad_val,
                    "technicalStructure": 18.0,
                    "fundamentalQuality": 18.0,
                },
            }
        }
        assert _score_v2_components_from_row(row_comp)["chipFlow"] is None

        seeds = _score_v2_seed_inputs({
            "score_seed_inputs": {
                "chipFlowSeed40": bad_val,
                "technicalSeed30": 20.0,
                "screenerMomentumSeed20": 10.0,
                "mlEdgeSeed30": 15.0,
                "personaAlphaSeed": 0.0,
            }
        })
        assert seeds["chipFlowSeed40"] is None

        from_payload_seeds = _score_v2_seed_inputs_from_payload(
            {"seedComponents": {"chipFlowSeed40": bad_val, "technicalSeed30": 20.0}},
            ml_score=15.0,
        )
        assert from_payload_seeds is not None
        assert from_payload_seeds["chipFlowSeed40"] is None

        from_payload_comp = _score_v2_seed_inputs_from_payload(
            {"components": {"chipFlow": bad_val, "technicalStructure": 15.0}},
            ml_score=15.0,
        )
        assert from_payload_comp is not None
        assert from_payload_comp["chipFlowSeed40"] is None

    # Omitted key -> legacy 0.0 (not masked) across all entrypoints
    row_omitted = {
        "score_components": {
            "version": "score_v2",
            "components": {
                "mlEdge": 18.0,
                "technicalStructure": 18.0,
                "fundamentalQuality": 18.0,
            },
        }
    }
    comps_omitted = _score_v2_components_from_row(row_omitted)
    assert comps_omitted["chipFlow"] == 0.0
    total_omitted, cov_omitted = _renormalize_score_v2_total(comps_omitted)
    assert total_omitted == 54.0
    assert cov_omitted == 1.0

    seeds_omitted = _score_v2_seed_inputs({
        "score_seed_inputs": {
            "technicalSeed30": 20.0,
            "screenerMomentumSeed20": 10.0,
            "mlEdgeSeed30": 15.0,
            "personaAlphaSeed": 0.0,
        }
    })
    assert seeds_omitted["chipFlowSeed40"] == 0.0

    from_payload_omitted = _score_v2_seed_inputs_from_payload(
        {"components": {"technicalStructure": 15.0}},
        ml_score=15.0,
    )
    assert from_payload_omitted is not None
    assert from_payload_omitted["chipFlowSeed40"] == 0.0


def test_s1_compute_seed_total_score_renormalizes_without_scaling_persona_bonus():
    masked_seed = _compute_seed_total_score({
        "chipFlowSeed40": None,
        "technicalSeed30": 18.0,
        "mlEdgeSeed30": 18.0,
        "personaAlphaSeed": 5.0,
    })
    # (18 + 18) * (100 / 60) + 5.0 = 65.0 (personaAlphaSeed is additive, NOT scaled to 8.3!)
    assert masked_seed == 65.0

    present_seed = _compute_seed_total_score({
        "chipFlowSeed40": 0.0,
        "technicalSeed30": 18.0,
        "mlEdgeSeed30": 18.0,
        "personaAlphaSeed": 5.0,
    })
    assert present_seed == 41.0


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
    # M4: chip_flow_available MUST be wired into feature name lists used for training & inference
    assert "chip_flow_available" in SELECTION_FEATURE_NAMES
    assert "chip_flow_available" in RESIDUAL_FEATURE_NAMES
    assert "chip_flow_available" in EXECUTION_FEATURE_NAMES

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
    # M4: score_v2_available stays 1.0 when only chipFlow is masked (chip availability is carried by chip_flow_available)
    assert f_masked["score_v2_available"] == 1.0
    assert f_present["chip_flow_available"] == 1.0
    assert f_present["chip_flow_norm"] == 0.0
    assert f_present["score_v2_available"] == 1.0

    # Artifact builder parity
    b_masked = _selection_raw_features(masked_row)
    b_present = _selection_raw_features(present_row)
    assert b_masked["chip_flow_available"] == 0.0
    assert b_masked["score_v2_available"] == 1.0
    assert b_present["chip_flow_available"] == 1.0
    assert b_present["score_v2_available"] == 1.0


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
