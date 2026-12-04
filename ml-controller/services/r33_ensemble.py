"""R33 ensemble object: an equal-weight model roster and the cross-fit serving table (slice A §2).

The roster is the object's own model_order (the serving table's, set by the monthly
lifecycle's R33_MODELS when it was trained), never this checkout's constant, so a
published object stays valid when the training roster changes. The object binds the base artifacts, the sealed monthly bundle it came from
and the serving calibration under one payload checksum. Every consumer validates
the whole object first, so a pointer cannot claim one identity and carry another
roster or table.
"""
from __future__ import annotations

import math
import re

from services.r33_crossfit_serving import score_position, serving_range, validate_serving
from services.alpha_model_roster import validate_r33_roster
from services.r33_isotonic_calibration import checksum

EVIDENCE_KEY = "r33_rank_evidence"     # predictions[symbol][EVIDENCE_KEY], written by services.r33_rank_pool

SCHEMA = "r33-roster-ensemble-v1"
KIND = "r33_roster_isotonic"
_BODY = ("schema_version", "kind", "cohort_id", "model_order", "selected_models", "base_artifacts",
         "observation_artifacts", "base_artifact_set_checksum", "variant", "source_bundle",
         "serving_calibration", "validation")
_ARTIFACT = ("artifact_id", "version", "checksum")
_SOURCE = ("path", "sha256", "manifest_checksum", "oof_checks_checksum", "source_calibration_checksum")
_VALIDATION = ("decision", "oof_checks_status", "pit_certified", "pit_certification_sha256")
_HEX = re.compile(r"[0-9a-f]{64}")
_REGISTRY_CHECKSUM = re.compile(r"(?:sha256:)?[0-9a-f]{64}")     # model_artifact_registry stores "sha256:<hex>"


def _sha(value) -> bool:
    return isinstance(value, str) and _HEX.fullmatch(value) is not None


def r33_artifact_id(ensemble: dict) -> str:
    """Derived from the claimed payload checksum, like the active8 id; validate_ensemble proves it."""
    return f"r33-roster:{ensemble.get('cohort_id')}:{str(ensemble.get('payload_checksum'))[:16]}"


def _sealed(body: dict) -> dict:
    payload = checksum(body)
    return {**body, "artifact_id": r33_artifact_id({**body, "payload_checksum": payload}), "payload_checksum": payload}


def build_ensemble(*, cohort_id: str, base_artifacts: dict, source_bundle: dict, serving_calibration: dict,
                   validation: dict) -> dict:
    roster = validate_r33_roster(serving_calibration.get("model_order"))
    if set(base_artifacts) != set(roster):
        raise ValueError("r33_ensemble_contract")
    artifacts = {m: {k: base_artifacts[m][k] for k in _ARTIFACT} for m in roster}
    body = dict(schema_version=SCHEMA, kind=KIND, cohort_id=cohort_id, model_order=list(roster),
                selected_models=list(roster), base_artifacts=artifacts,
                observation_artifacts={m: dict(v) for m, v in artifacts.items()},
                base_artifact_set_checksum=checksum(artifacts), variant=serving_calibration["variant"],
                source_bundle={k: source_bundle[k] for k in _SOURCE}, serving_calibration=serving_calibration,
                validation={k: validation[k] for k in _VALIDATION})
    ensemble = _sealed(body)
    validate_ensemble(ensemble)
    return ensemble


def is_r33(ensemble) -> bool:
    return isinstance(ensemble, dict) and ensemble.get("kind") == KIND


def validate_ensemble(ensemble: dict) -> dict:
    """The whole object, recomputed: roster, artifact set, source, serving table, checksum, id.

    payload_checksum covers every field except artifact_id (derived from it) and
    itself; this is not the active8 convention, so r33 objects are validated here only.
    """
    if not isinstance(ensemble, dict) or set(ensemble) != {*_BODY, "artifact_id", "payload_checksum"}:
        raise ValueError("r33_ensemble_contract")
    artifacts, source = ensemble["base_artifacts"], ensemble["source_bundle"]
    validation = ensemble["validation"]
    try:
        roster = validate_r33_roster(ensemble["model_order"])
    except ValueError:
        raise ValueError("r33_ensemble_contract") from None
    if (ensemble["schema_version"] != SCHEMA or ensemble["kind"] != KIND
            or not isinstance(ensemble["cohort_id"], str) or not ensemble["cohort_id"]
            or ensemble["selected_models"] != list(roster)
            or not isinstance(ensemble["serving_calibration"], dict)
            or ensemble["serving_calibration"].get("model_order") != list(roster)
            or not isinstance(artifacts, dict) or set(artifacts) != set(roster)
            or any(not isinstance(artifacts[m], dict) or set(artifacts[m]) != set(_ARTIFACT)
                   or not isinstance(artifacts[m]["artifact_id"], str) or not artifacts[m]["artifact_id"]
                   or not isinstance(artifacts[m]["version"], str) or not artifacts[m]["version"]
                   or not isinstance(artifacts[m]["checksum"], str)
                   or _REGISTRY_CHECKSUM.fullmatch(artifacts[m]["checksum"]) is None for m in roster)
            or ensemble["observation_artifacts"] != artifacts
            or not isinstance(source, dict) or set(source) != set(_SOURCE)
            or not isinstance(source["path"], str) or not source["path"]
            or not all(_sha(source[k]) for k in _SOURCE[1:])
            or not isinstance(validation, dict) or set(validation) != set(_VALIDATION)
            or validation["decision"] != "PASS" or validation["oof_checks_status"] != "pass"
            or validation["pit_certified"] is not True or not _sha(validation["pit_certification_sha256"])):
        raise ValueError("r33_ensemble_contract")
    if ensemble["base_artifact_set_checksum"] != checksum(artifacts):
        raise ValueError("r33_ensemble_artifact_set_checksum")
    calibration = validate_serving(ensemble["serving_calibration"],
                                   source_checksum=source["source_calibration_checksum"])
    if ensemble["variant"] != calibration["variant"]:
        raise ValueError("r33_ensemble_contract")
    if _sealed({k: ensemble[k] for k in _BODY}) != ensemble:
        raise ValueError("r33_ensemble_payload_checksum")
    return ensemble


RUNTIME_SCHEMA = "r33-roster-runtime-v1"
RECIPE = "r33-roster-isotonic-v1"
SIGNAL_POLICY = "r33-ehat-round-trip-cost-signal-v1"
COVERAGE_POLICY = "r33-roster-missing-model-z0-v1"
EHAT_SEMANTIC = "five_session_relative_pool_decimal"


COST_OWNER = "trading:config.fees(decision buy_cost+sell_cost; commission x commissionDiscountFactor)"


def commission_discount_factor(fees: dict) -> float:
    """The decision commission factor trading:config.fees.commissionDiscountFactor (Wei 12/2: 0.25, the
    2.5 discount the broker leaves after the month-end rebate, written by the prepare-fees policy step).
    Absent or None (as in the Worker merge) is no discount: decisions keep the charged commission.
    Fills are always charged the full commission; only decisions use the factor. Invalid fails closed."""
    factor = fees.get("commissionDiscountFactor")
    if factor is None:
        return 1.0
    if not (isinstance(factor, (int, float)) and not isinstance(factor, bool) and math.isfinite(factor)
            and 0 < factor <= 1):
        raise ValueError("r33_commission_discount_factor_invalid")
    return float(factor)


def round_trip_cost(fees: dict) -> float:
    """Decision entry plus exit cost from the trading:config.fees owner: buy = commission x factor,
    sell = buy + tax, the round trip buy + sell. The Worker's L4 account fees (tradingConfig
    decisionFees) use the same operations, so the allocator's entry cost, R33 serving's E-hat
    threshold and the E* gate's recorded cost are equal floats."""
    commission, tax = float(fees["commission"]), float(fees["tax"])
    buy = commission * commission_discount_factor(fees)
    cost = buy + (buy + tax)
    if not (math.isfinite(cost) and cost > 0):
        raise ValueError("r33_round_trip_cost_invalid")
    return cost


def formal_contract(prediction: dict | None, models) -> dict:
    """R33 coverage contract: a missing model is z=0 and an unscored name is a per-name gap
    reported downstream (L4 unavailable with its reason), never a drop here (R4).
    `models` is the published object's model_order."""
    models = validate_r33_roster(models)
    evidence = (prediction or {}).get(EVIDENCE_KEY) if isinstance(prediction, dict) else None
    available = (evidence or {}).get("available") or {}
    reason = ("r33_rank_pool_missing" if evidence is None
              else None if evidence.get("expected_excess") is not None else "r33_unscored:" + evidence["unscored_reason"])
    return {
        "schema_version": "formal-layer3-r33-coverage-contract-v1",
        "active_models": list(models), "required_models": [], "minimum_required_cross_sectional_models": 0,
        "optional_sequence_models": [], "available_models": [m for m in models if available.get(m)],
        "missing_models": [m for m in models if not available.get(m)], "missing_core_models": [],
        "missing_optional_models": [], "model_availability": {m: bool(available.get(m)) for m in models},
        "full_active8_coverage": all(available.get(m) for m in models), "complete": True,
        "coverage_policy": COVERAGE_POLICY, "finite_scores_required": True,
        "score_semantic_version": None, "target_semantic_version": EHAT_SEMANTIC,
        "lineage_blockers": [], "r33_scored": reason is None, "r33_unscored_reason": reason}


def serving_view(prediction: dict, ensemble: dict, *, cost: float) -> dict:
    """ensemble_v2 for an R33 row: E-hat from the attested rank pool, signal from E-hat vs cost.

    The signal is display and evidence only (BUY: E-hat > round trip; SELL: E-hat <= 0;
    otherwise HOLD; NO_SIGNAL when the pool did not score the name). The allocator owns
    the decision. There is no probability and no confidence estimate for R33.
    """
    if not (isinstance(cost, float) and math.isfinite(cost) and cost > 0):
        raise ValueError("r33_round_trip_cost_invalid")
    calibration = ensemble["serving_calibration"]
    evidence = prediction.get(EVIDENCE_KEY)
    if evidence is not None and evidence.get("calibration_checksum") != calibration["payload_checksum"]:
        raise ValueError("r33_rank_evidence_calibration_mismatch")
    ehat = None if evidence is None else evidence.get("expected_excess")
    if ehat is None:
        signal = "NO_SIGNAL"
    else:
        signal = "BUY" if ehat > cost else "SELL" if ehat <= 0 else "HOLD"
    low, high = serving_range(calibration)
    position = None if ehat is None else (0.5 if high == low else (ehat - low) / (high - low))
    # Display edge: on a hinge table most of the pool shares the flat E-hat (range position 0),
    # so the card shows where the score sits in the fit's own pool instead (monotone in E-hat).
    score_cdf = None if ehat is None else score_position(calibration, [evidence["score"]])
    if score_cdf is not None:
        edge, edge_semantic = float(score_cdf[0]), "r33_score_in_oof_pool_distribution"
    else:
        edge, edge_semantic = position, None if position is None else "ehat_in_serving_range"
    models = ensemble["model_order"]
    contract = formal_contract(prediction, models)
    weights = {m: round(1 / len(models), 8) for m in models}
    return {
        "model_order": list(models), "schema_version": RUNTIME_SCHEMA, "semantic_version": RECIPE,
        "artifact_id": ensemble["artifact_id"], "artifact_checksum": ensemble["payload_checksum"],
        "cohort_id": ensemble["cohort_id"], "base_artifact_set_checksum": ensemble["base_artifact_set_checksum"],
        "calibration_checksum": calibration["payload_checksum"], "target_semantic_version": EHAT_SEMANTIC,
        "lineage_status": "complete" if ehat is not None else "unscored",
        "lineage_blockers": [] if ehat is not None else [contract["r33_unscored_reason"]],
        "signal": signal, "unqualified_signal": signal, "advisory_signal": signal, "signal_role": "advisory_only",
        "final_decision_owner": "allocator_opb_policy",
        "signal_status": "unscored" if ehat is None else "market_hold" if signal == "HOLD" else "qualified",
        "signal_blockers": [], "qualifications": None, "signal_source": "r33_roster_isotonic",
        "signal_policy": {"schema_version": SIGNAL_POLICY, "buy_rule": "ehat_gt_round_trip_cost",
                          "sell_rule": "ehat_le_zero", "round_trip_cost": cost,
                          "cost_owner": COST_OWNER, "top_k": None},
        "confidence": 0.0, "confidence_semantic": "not_estimated_r33",
        "probability_positive_net_return": None,
        "ehat_range_position": None if position is None else round(min(1.0, max(0.0, position)), 6),
        "edge_position": None if edge is None else round(min(1.0, max(0.0, edge)), 6),
        "edge_position_semantic": edge_semantic,
        "forecast_pct": ehat, "forecast_pct_source": "r33_isotonic_pool_relative_excess",
        "forecast_return_5bar": ehat, "forecast_return_5bar_source": "r33_isotonic_pool_relative_excess",
        "forecast_return_5bar_owner": "r33_roster_isotonic", "forecast_horizon_bars": 5,
        "ml_expected_net_return": None,
        "expected_return": None, "expected_return_source": "allocator_ev_fusion_required",
        "expected_return_owner": "allocator_ev_fusion",
        "trade_expected_return_net_pct": None, "trade_expected_return_source": "allocator_ev_fusion_required",
        "contributing_models": contract["available_models"], "model_availability": contract["model_availability"],
        "weights": weights, "weight_semantic": "r33_equal_weight_denominator_roster", "weight_total": 1.0,
        "formal_model_input_contract": contract, "validation": ensemble["validation"], "top_k": None,
        "r33": None if evidence is None else {k: evidence[k] for k in
                                              ("role", "held", "z", "available", "score", "expected_excess", "unscored_reason")},
    }
