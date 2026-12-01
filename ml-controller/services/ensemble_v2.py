"""Serving adapter for the immutable Active-8 OOF ensemble artifact.

Cross-sectional rank is input normalization only.  Production coefficients,
probability calibration, uncertainty intervals and signals are learned from
chronological label-resolved OOF evidence.
"""
from __future__ import annotations

import hashlib
import json
import math
from bisect import bisect_right
from typing import Any

import numpy as np

from services.ensemble_qualification import qualify_directional_signal

from services.alpha_model_roster import model_order, validate_order, stacker_features
from services.active_model_policy import (
    ACTIVE_ALPHA_MODELS,
    CORE_CROSS_SECTIONAL_ALPHA_MODELS,
    OPTIONAL_SEQUENCE_ALPHA_MODELS,
)
from services.active8_score_semantics import (
    MIN_REQUIRED_CROSS_SECTIONAL_MODELS,
    MODEL_SCORE_LINEAGE_SCHEMA_VERSION,
    MODEL_SCORE_SEMANTIC_VERSION,
    MODEL_TARGET_SEMANTIC_VERSION,
)

from services.ensemble_qualification import qualify_directional_signal

ENSEMBLE_V2_SCHEMA_VERSION = "active8-oof-ensemble-runtime-v1"
ENSEMBLE_V2_SEMANTIC_VERSION = "active8-purged-oof-chronological-nonnegative-ridge-v5"
ARTIFACT_SCHEMA_VERSION = "active8-oof-ensemble-serving-artifact-v1"
CALIBRATION_SCHEMA_VERSION = "active8-chronological-conformal-isotonic-v1"
SIGNAL_POLICY_VERSION = "active8-net-return-conformal-signal-policy-v1"
FEATURE_NAMES = tuple(
    [f"{model}.rank" for model in ACTIVE_ALPHA_MODELS]
    + [f"{model}.available" for model in ACTIVE_ALPHA_MODELS]
)


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def ensemble_artifact_id(payload: dict) -> str:
    """Registry ID is derived, not inserted into the checksummed model payload.

    An R33 object's id is derived from its own cohort and checksum (r33-roster:...)."""
    from services.r33_ensemble import is_r33, r33_artifact_id
    if is_r33(payload):
        return r33_artifact_id(payload)
    return f"active8-ensemble:{payload.get('cohort_id')}:{str(payload.get('payload_checksum'))[:16]}"


def _finite_rank(value: object) -> float | None:
    try:
        rank = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(rank):
        return None
    return max(0.0, min(1.0, rank))


def _formal_model_scores(pred: dict, *, order=None) -> dict[str, float]:
    raw = pred.get("rank_scores") if isinstance(pred.get("rank_scores"), dict) else {}
    order = validate_order(order) if order is not None else model_order(raw)
    return {
        model: score
        for model in order
        if (score := _finite_rank(raw.get(model))) is not None
    }


def build_formal_model_input_contract(pred: dict | None, *, selected_models: list[str] | None = None, order=None) -> dict[str, Any]:
    prediction = pred if isinstance(pred, dict) else {}
    declared = order if order is not None else (prediction.get("ensemble_v2") or {}).get("model_order") or (prediction.get("model_score_lineage") or {}).get("model_order")
    order = validate_order(declared) if declared is not None else model_order(prediction.get("rank_scores") or {})
    from services.r33_ensemble import COVERAGE_POLICY, RUNTIME_SCHEMA, formal_contract
    lineage_policy = (prediction.get("model_score_lineage") or {}).get("coverage_policy") if isinstance(prediction.get("model_score_lineage"), dict) else None
    if lineage_policy == COVERAGE_POLICY or (prediction.get("ensemble_v2") or {}).get("schema_version") == RUNTIME_SCHEMA:
        # R33 is recognised by its own lineage/runtime schema, never by comparing the
        # roster with this checkout's constant (a published object may carry another roster).
        return formal_contract(prediction, order)
    scores = _formal_model_scores(prediction, order=order)
    lineage = prediction.get("model_score_lineage") if isinstance(prediction.get("model_score_lineage"), dict) else {}
    if selected_models is None and lineage.get('coverage_policy') == 'validated-bundle-selected-core-sequence-missingness-v1' and lineage.get('ensemble_payload_checksum'):
        selected_models = lineage.get('selected_models')
    bundle_selected = isinstance(selected_models, list) and bool(selected_models) and set(selected_models).issubset(set(order))
    required = [name for name in CORE_CROSS_SECTIONAL_ALPHA_MODELS if not bundle_selected or name in selected_models]
    minimum_core_models = len(required) if bundle_selected else MIN_REQUIRED_CROSS_SECTIONAL_MODELS
    missing_core = [name for name in required if name not in scores]
    missing_optional = [name for name in order[5:] if name not in scores]
    lineage_blockers: list[str] = []
    if lineage.get("schema_version") != MODEL_SCORE_LINEAGE_SCHEMA_VERSION:
        lineage_blockers.append("score_lineage_schema_mismatch")
    if lineage.get("semantic_version") != MODEL_SCORE_SEMANTIC_VERSION:
        lineage_blockers.append("score_semantic_mismatch")
    if lineage.get("target_semantic_version") != MODEL_TARGET_SEMANTIC_VERSION:
        lineage_blockers.append("target_semantic_mismatch")
    if lineage.get("complete") is not True:
        lineage_blockers.extend(str(value) for value in (lineage.get("blockers") or []))
    if len(required) < minimum_core_models:
        lineage_blockers.append("required_cross_sectional_model_count_below_minimum")
    return {
        "schema_version": "formal-layer3-active8-input-contract-v4",
        "active_models": list(order),
        "required_models": required,
        "minimum_required_cross_sectional_models": minimum_core_models,
        "optional_sequence_models": list(order[5:]),
        "available_models": [name for name in order if name in scores],
        "missing_models": [name for name in order if name not in scores],
        "missing_core_models": missing_core,
        "missing_optional_models": missing_optional,
        "model_availability": {name: name in scores for name in order},
        "full_active8_coverage": len(scores) == len(order),
        "complete": not missing_core and not lineage_blockers,
        "coverage_policy": "validated-bundle-selected-core-sequence-missingness-v1" if bundle_selected else "core5-required-sequence-missingness-learned-v1",
        "finite_scores_required": True,
        "score_semantic_version": lineage.get("semantic_version"),
        "target_semantic_version": lineage.get("target_semantic_version"),
        "lineage_blockers": list(dict.fromkeys(lineage_blockers)),
    }


def _isotonic_predict(xs: list[float], ys: list[float], value: float) -> float:
    if len(xs) != len(ys) or not xs:
        raise RuntimeError("active8_ensemble_probability_thresholds_invalid")
    if value <= xs[0]:
        return float(ys[0])
    if value >= xs[-1]:
        return float(ys[-1])
    right = bisect_right(xs, value)
    left = right - 1
    span = xs[right] - xs[left]
    ratio = 1.0 if span <= 0.0 else (value - xs[left]) / span
    return float(ys[left] + ratio * (ys[right] - ys[left]))


def validate_active8_ensemble_candidate(payload: dict[str, Any]) -> None:
    """Executable immutable model + truthful diagnostics, never serving approval."""
    from services.active8_ensemble_artifact import OFFLINE_DIAGNOSTIC_GATES
    try:
        order = validate_order(payload.get("model_order") or [])
    except ValueError as exc:
        raise RuntimeError("active8_ensemble_artifact_contract_invalid") from exc
    names = stacker_features(order)
    unsigned = {key: value for key, value in payload.items() if key != "payload_checksum"}
    checksum = hashlib.sha256(_canonical_json(unsigned).encode("utf-8")).hexdigest()
    fit = payload.get("fit") if isinstance(payload.get("fit"), dict) else {}
    validation = payload.get("validation") if isinstance(payload.get("validation"), dict) else {}
    policy = payload.get("signal_policy") if isinstance(payload.get("signal_policy"), dict) else {}
    if (
        payload.get("schema_version") != ARTIFACT_SCHEMA_VERSION
        or payload.get("ensemble_semantic_version") != ENSEMBLE_V2_SEMANTIC_VERSION
        or payload.get("calibration_schema_version") != CALIBRATION_SCHEMA_VERSION
        or checksum != str(payload.get("payload_checksum") or "")
        or list(payload.get("model_order") or []) != list(order)
        or list(payload.get("feature_names") or []) != list(names)
        or fit.get("method") != "nonnegative_rank_ridge_full_fit_after_heldout_chronological_oof_validation"
        or fit.get("rank_coefficient_constraint") != "nonnegative"
        or int(fit.get("outer_folds") or 0) < 5
        or len(fit.get("coefficients") or []) != len(names)
        or any(
            float(value) < -1e-12
            for value in (fit.get("coefficients") or [])[: len(order)]
        )
        or validation.get("decision") not in {"PASS", "FAIL"}
        or not isinstance(validation.get("failed_gates"), list)
        or any(not isinstance(reason, str) or reason not in OFFLINE_DIAGNOSTIC_GATES
               for reason in validation.get("failed_gates", []))
        or (validation.get("decision") == "PASS") != (not validation.get("failed_gates"))
        or policy.get("schema_version") != SIGNAL_POLICY_VERSION
        or policy.get("top_k") is not None
        or policy.get("buy_rule") != "conformal_lower_bound_gt_zero"
        or policy.get("sell_rule") != "conformal_upper_bound_lt_zero"
    ):
        raise RuntimeError("active8_ensemble_artifact_contract_invalid")
    if validation['decision'] == 'PASS' and (
        float(validation.get('rank_ic_equal_date_market_lcb90') or 0.) <= 0.
        or float(validation.get('top_bottom_net_return_spread_lcb90') or 0.) <= 0.
    ):
        raise RuntimeError('active8_ensemble_diagnostic_contract_invalid')
    calibration = payload.get('calibration') or {}
    quantiles = calibration.get('absolute_residual_quantiles') or {}
    xs = calibration.get('probability_x_thresholds')
    ys = calibration.get('probability_y_thresholds')
    def finite(value):
        return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    if (not finite(fit.get('intercept')) or not all(finite(v) for v in fit['coefficients'])
            or policy.get('buy_coverage') != .9 or policy.get('strong_coverage') != .95
            or not finite(quantiles.get('0.9')) or not finite(quantiles.get('0.95'))
            or not 0 <= quantiles['0.9'] <= quantiles['0.95']
            or not isinstance(xs, list) or not isinstance(ys, list) or len(xs) < 2 or len(xs) != len(ys)
            or not all(finite(v) for v in [*xs, *ys])
            or any(a >= b for a, b in zip(xs, xs[1:]))
            or any(a > b for a, b in zip(ys, ys[1:])) or any(not 0 <= y <= 1 for y in ys)):
        raise RuntimeError('active8_ensemble_calibration_contract_invalid')
    selected = payload.get("selected_models")
    excluded = payload.get("excluded_models")
    coefficient = [float(value) for value in fit.get("coefficients") or []]
    if (
        not isinstance(selected, list)
        or not selected
        or len(selected) != len(set(selected))
        or not set(selected).issubset(set(order))
        or not isinstance(excluded, list)
        or set(excluded) != set(order) - set(selected)
    ):
        raise RuntimeError("active8_ensemble_selected_model_set_invalid")
    observation = (
        payload.get("observation_artifacts")
        if isinstance(payload.get("observation_artifacts"), dict)
        else {}
    )
    if set(observation) != set(order):
        raise RuntimeError("active8_ensemble_observation_set_invalid")
    base = payload.get("base_artifacts") if isinstance(payload.get("base_artifacts"), dict) else {}
    if set(base) != set(selected):
        raise RuntimeError("active8_ensemble_base_set_invalid")
    for model in excluded:
        index = list(order).index(model)
        if (
            abs(coefficient[index]) > 1e-12
            or abs(coefficient[index + len(order)]) > 1e-12
        ):
            raise RuntimeError(f"active8_ensemble_excluded_model_has_weight:{model}")


def validate_active8_ensemble_payload(payload: dict[str, Any]) -> None:
    """Legacy serving validation; candidate admission alone grants no authority."""
    validate_active8_ensemble_candidate(payload)
    if payload['validation']['decision'] != 'PASS':
        raise RuntimeError('active8_ensemble_artifact_contract_invalid')


def validate_active8_ensemble_artifact(payload: dict[str, Any], pool_models: dict[str, dict[str, Any]], *, nav_authority=None) -> None:
    from services.r33_ensemble import is_r33, validate_ensemble
    if is_r33(payload):
        # R33: the whole object is validated by its own owner (no stacker fit/signal policy);
        # a paper/NAV inference grant must also name exactly this object and its base artifacts.
        validate_ensemble(payload)
        if nav_authority is not None:
            from services.active8_nav_inference import permits_inference
            if not permits_inference(nav_authority, artifact=payload, pool_models=pool_models):
                raise RuntimeError('active8_nav_inference_authority_invalid')
    elif nav_authority is None:
        validate_active8_ensemble_payload(payload)
    else:
        from services.active8_nav_inference import permits_inference
        validate_active8_ensemble_candidate(payload)
        if not permits_inference(nav_authority, artifact=payload, pool_models=pool_models):
            raise RuntimeError('active8_nav_inference_authority_invalid')
    base = payload['base_artifacts']
    for model in payload['selected_models']:
        expected = base.get(model) if isinstance(base.get(model), dict) else {}
        actual = pool_models.get(model) if isinstance(pool_models.get(model), dict) else {}
        actual_identity = {
            "artifact_id": str(actual.get("serving_artifact_id") or ""),
            "version": str(actual.get("version") or ""),
            "checksum": str(actual.get("checksum") or "").lower(),
        }
        expected_identity = {
            "artifact_id": str(expected.get("artifact_id") or ""),
            "version": str(expected.get("version") or ""),
            "checksum": str(expected.get("checksum") or "").lower(),
        }
        if actual_identity != expected_identity:
            raise RuntimeError(f"active8_ensemble_base_identity_mismatch:{model}")
        if actual.get('serving_eligible') is not True:
            reason = actual.get('serving_block_reason') or 'eligibility_missing'
            raise RuntimeError(f'active8_ensemble_base_not_serving:{model}:{reason}')


def attach_ensemble_v2(
    pred: dict,
    artifact: dict[str, Any],
    pool_models: dict[str, dict[str, Any]],
    *, nav_authority=None, round_trip_cost: float | None = None,
) -> None:
    pred.pop('ensemble_v2', None)
    pred.pop('ensemble_v2_error', None)
    pred.pop('extreme_vol_admission', None)
    validate_active8_ensemble_artifact(artifact, pool_models, nav_authority=nav_authority)
    from services.r33_ensemble import EVIDENCE_KEY, is_r33, serving_view
    if is_r33(artifact):
        if round_trip_cost is None:
            raise ValueError('r33_round_trip_cost_invalid')
        pred['ensemble_v2'] = serving_view(pred, artifact, cost=round_trip_cost)
        # The risk overlay's extreme-vol E* (plan A), from the serving table that made this E-hat.
        # Beside ensemble_v2, not in it: forecast_data persists ensemble_v2 for every name.
        from services.l4_extreme_vol_admission import serving_view as admission_view
        evidence = pred.get(EVIDENCE_KEY) if isinstance(pred.get(EVIDENCE_KEY), dict) else {}
        pred['extreme_vol_admission'] = admission_view(artifact['serving_calibration'], round_trip_cost=round_trip_cost,
                                                       signal_date=evidence.get('signal_date'))
        pred['formal_layer3_contract'] = pred['ensemble_v2']['formal_model_input_contract']
        if nav_authority is not None:
            pred['ensemble_v2'].update(adoption_basis='committed_paired_nav',
                nav_inference_context_checksum=nav_authority.context_checksum)
        return
    formal = build_formal_model_input_contract(pred, selected_models=artifact['selected_models'], order=artifact['model_order'])
    pred["formal_layer3_contract"] = formal
    if not formal["complete"]:
        pred["ensemble_v2_error"] = "formal_layer3_contract_incomplete"
        return
    pred['ensemble_v2'] = _evaluate_validated_ensemble(pred, artifact, formal)
    if nav_authority is not None:
        pred['ensemble_v2'].update(adoption_basis='committed_paired_nav',
            nav_inference_context_checksum=nav_authority.context_checksum)


def _evaluate_validated_ensemble(pred: dict, artifact: dict, formal: dict) -> dict:
    """Pure shared arithmetic; callers own artifact/input validation and scope."""
    order = validate_order(artifact.get("model_order", ACTIVE_ALPHA_MODELS))
    scores = {name:value for name,value in _formal_model_scores(pred, order=order).items()
              if name in artifact["selected_models"]}
    values = [scores.get(name, 0.5) for name in order]
    available = [1.0 if name in scores else 0.0 for name in order]
    vector = np.asarray([*values, *available], dtype=float)
    fit = artifact["fit"]
    expected_return = float(fit["intercept"] + np.dot(vector, fit["coefficients"]))
    calibration = artifact["calibration"]
    policy = artifact["signal_policy"]
    quantiles = calibration["absolute_residual_quantiles"]
    q90 = float(quantiles[str(float(policy["buy_coverage"]))])
    q95 = float(quantiles[str(float(policy["strong_coverage"]))])
    lower90, upper90 = expected_return - q90, expected_return + q90
    lower95, upper95 = expected_return - q95, expected_return + q95
    if lower95 > 0.0:
        signal = "STRONG_BUY"
    elif lower90 > 0.0:
        signal = "BUY"
    elif upper95 < 0.0:
        signal = "STRONG_SELL"
    elif upper90 < 0.0:
        signal = "SELL"
    else:
        signal = "HOLD"
    signal_decision = qualify_directional_signal(signal, artifact)
    signal = signal_decision['signal']
    probability = _isotonic_predict(
        [float(value) for value in calibration["probability_x_thresholds"]],
        [float(value) for value in calibration["probability_y_thresholds"]],
        expected_return,
    )
    coefficient = [float(value) for value in fit["coefficients"]]
    influence = {
        model: abs(coefficient[index]) + abs(coefficient[index + len(order)])
        for index, model in enumerate(order)
    }
    total_influence = sum(influence.values())
    weights = {
        model: (value / total_influence if total_influence > 0.0 else 0.0)
        for model, value in influence.items()
    }
    contributing = [
        name for name in artifact["selected_models"]
        if name in scores
    ]
    confidence = probability if signal in {"BUY", "STRONG_BUY"} else 1.0 - probability if signal in {"SELL", "STRONG_SELL"} else max(probability, 1.0 - probability)
    return {
        "model_order": list(order),
        "schema_version": ENSEMBLE_V2_SCHEMA_VERSION,
        "semantic_version": ENSEMBLE_V2_SEMANTIC_VERSION,
        "artifact_id": ensemble_artifact_id(artifact),
        "artifact_checksum": artifact.get("payload_checksum"),
        "cohort_id": artifact.get("cohort_id"),
        "base_artifact_set_checksum": artifact.get("base_artifact_set_checksum"),
        "target_semantic_version": policy.get("target_semantic_version"),
        "lineage_status": "complete",
        "lineage_blockers": [],
        **signal_decision,
        "signal_source": "active8_ensemble_artifact",
        "confidence": round(max(0.0, min(1.0, confidence)), 6),
        "probability_positive_net_return": round(probability, 6),
        "avg_rank": round(probability, 6),
        "avg_rank_semantic": "compatibility_alias_probability_positive_net_return",
        "forecast_pct": round(expected_return, 8),
        "forecast_pct_source": "active8_ensemble_expected_net_return",
        "forecast_return_5bar": round(expected_return, 8),
        "forecast_return_5bar_source": "active8_ensemble_expected_net_return",
        "forecast_return_5bar_owner": "active8_ensemble_artifact",
        "forecast_horizon_bars": 5,
        "ml_expected_net_return": round(expected_return, 8),
        "expected_return": None,
        "expected_return_source": "allocator_ev_fusion_required",
        "expected_return_owner": "allocator_ev_fusion",
        "trade_expected_return_net_pct": None,
        "trade_expected_return_source": "allocator_ev_fusion_required",
        "interval_90": {"lower": lower90, "upper": upper90},
        "interval_95": {"lower": lower95, "upper": upper95},
        "contributing_models": contributing,
        "model_availability": {name: name in scores for name in order},
        "weights": {name: round(value, 8) for name, value in weights.items()},
        "weight_semantic": "learned_absolute_coefficient_influence_diagnostic_only",
        "weight_total": round(sum(weights.values()), 8),
        "formal_model_input_contract": formal,
        "signal_policy": policy,
        "validation": artifact.get("validation"),
        "top_k": None,
    }
