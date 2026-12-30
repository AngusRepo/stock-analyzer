"""
recommendation_service.py ??Compute recommendations + write D1
2026-04-07 LangGraph A+B refactor

Direct port of worker/src/lib/dailyRecommendation.ts:540-758 core logic:
  - filter SELL/NO_SIGNAL
  - compute ml_score (0-30)
  - hybrid ranking promotion (Sprint 3 P0-4 Architecture C)
  - build template reason / watchPoints
  - bulk D1 update via d1_client.batch_execute
"""
from __future__ import annotations
import json
import logging
import math
from datetime import date, datetime, timedelta, timezone
from numbers import Integral, Real
from typing import Any, Callable, Optional

from services.alpha_model_roster import model_order, validate_order
from services import d1_client
from services.d1_domain_client import D1DataDomain, client_for_domain, client_proxy_for_domain
from services._predictions_schema import (
    COL_STOCK_ID,
    COL_MODEL_NAME,
    COL_GENERATED_AT,
    COL_PREDICTION_DATE,
    COL_HORIZON,
    COL_DIRECTION_ACCURACY,
    COL_FORECAST_DATA,
    COL_ENTRY_PRICE,
    COL_STOP_LOSS,
    COL_TARGET1,
    COL_TARGET2,
    COL_TRADE_SIGNAL,
    COL_FEATURE_VERSION,
    COL_SIGNAL_RAW,
    INSERT_PREDICTIONS_SQL,
)
from services.alpha_framework import (
    apply_alpha_context,
    build_alpha_context,
    build_liquidity_pool,
    liquidity_pool_member,
    normalize_alpha_policy,
    regime_aware_allocate,
)
from services.active_model_policy import (
    ACTIVE_ALPHA_MODELS,
    OPTIONAL_SEQUENCE_ALPHA_MODELS,
)
from services.ensemble_v2 import ENSEMBLE_V2_SEMANTIC_VERSION, build_formal_model_input_contract
from services.r33_ensemble import EVIDENCE_KEY as R33_EVIDENCE_KEY, RUNTIME_SCHEMA as R33_RUNTIME_SCHEMA
from services.fundamental_quality import score_fundamental_quality
from services.market_segment_policy import is_explicitly_enabled, normalize_segment, policy_for_segment
from services.decision_owner_contract import resolve_decision_owner_contract
from services.evidence_contracts import (
    ALLOCATOR_EV_ARTIFACT_CONTRACT_VERSION,
    ALLOCATOR_EV_EXPECTED_RETURN_SEMANTIC,
    L4_ARTIFACT_CONTRACT_VERSION,
    L4_EXPECTED_RETURN_SEMANTIC,
    L4_FEATURE_SEMANTIC_VERSION,
    ALLOCATOR_EV_FEATURE_SEMANTIC_VERSION,
)
from services.portfolio_allocation import (
    allocate_sparse_tangent_with_evidence,
    apply_categorical_exposure_cap,
)
from services.rfs_implementable_frontier_shadow import build_rfs_implementable_frontier_shadow
from services.portfolio_ml_shadow_inputs import (
    build_portfolio_ml_shadow_inputs,
    load_inherited_paper_weights,
)
from services.similarity_evidence import (
    apply_cluster_exposure_cap,
    similarity_components,
    symbol_cluster_evidence,
)
from services.l4_alpha_ev_producer import materialize_l4_alpha_ev
from services.l4_alpha_ev_resolver import extract_l4_alpha_ev
from services.allocator_ev_fusion import materialize_allocator_ev_fusion
from services.timesfm_l175_sidecar import build_timesfm_l175_sidecar
from services.fusion_market_context import build_runtime_market_context
from services.price_horizon_projection_contract import (
    PRICE_HORIZONS_CTE,
    PRICE_HORIZON_PROJECTION_VERSION,
)

logger = logging.getLogger(__name__)
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
OPS_D1_CLIENT = client_for_domain(D1DataDomain.OPS)
PREDICTIONS_D1_CLIENT = client_for_domain(D1DataDomain.LEARNING)
LEARNING_LABELS_D1_CLIENT = client_for_domain(D1DataDomain.LEARNING)
MARKET_D1_CLIENT = client_for_domain(D1DataDomain.MARKET)
PAPER_D1_CLIENT = client_for_domain(D1DataDomain.PAPER)

D1_IN_CLAUSE_CHUNK_SIZE = 80
FORMAL_ML_CONTINUITY_ADMISSION_CONTRACT_VERSION = "formal-ml-buy-continuity-admission-v2"
FORMAL_ML_CONTINUITY_ADMISSION_SEMANTIC = (
    "binary_formal_ml_buy_eligibility_not_expected_return_not_weight_magnitude"
)
CONTINUITY_RISK_BUDGET_OBJECTIVE = "full_pool_inverse_volatility_risk_budget"


def _predictions_query(sql: str, params: list[Any] | None = None, timeout: float = 60.0) -> list[dict]:
    return PREDICTIONS_D1_CLIENT.query(sql, params, timeout)


def _predictions_execute(sql: str, params: list[Any] | None = None, timeout: float = 60.0) -> dict:
    return PREDICTIONS_D1_CLIENT.execute(sql, params, timeout)


def _predictions_batch_execute(statements: list[tuple[str, list[Any]]]) -> dict:
    return PREDICTIONS_D1_CLIENT.batch_execute(statements)


POTENTIAL_BUY_SIGNAL = "POTENTIAL_BUY"
POTENTIAL_BUY_SELECTION_REASON = "positive_edge_but_zero_weight_due_to_better_alternative"
POTENTIAL_BUY_POLICY = "positive_expected_edge_zero_sparse_weight_not_final_buy"
POTENTIAL_BUY_MIN_EXPECTED_RETURN = 0.005
OBSERVATIONAL_POTENTIAL_BUY_SELECTION_REASON = "formal_ml_buy_awaiting_validated_expected_return"
OBSERVATIONAL_POTENTIAL_BUY_POLICY = "non_executable_formal_ml_observation_missing_expected_return_v1"
FORMAL_BUY_SIGNALS = {"BUY", "STRONG_BUY"}


def _normalized_signal(value: Any) -> str:
    return str(value or "").strip().upper()


def _is_formal_buy_signal(value: Any) -> bool:
    return _normalized_signal(value) in FORMAL_BUY_SIGNALS


def _dedupe_preserve_order(values: list[Any]) -> list[Any]:
    seen: set[Any] = set()
    out: list[Any] = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _chunked(values: list[Any], size: int = D1_IN_CLAUSE_CHUNK_SIZE) -> list[list[Any]]:
    if size <= 0:
        raise ValueError("chunk size must be positive")
    unique_values = _dedupe_preserve_order(values)
    return [unique_values[i:i + size] for i in range(0, len(unique_values), size)]


def _prediction_delete_date_expr(run_date: str | None) -> tuple[str, list[Any]]:
    """Align prediction dedupe with the pipeline business date when available."""
    if run_date:
        return f"{COL_PREDICTION_DATE} = ?", [run_date]
    return f"{COL_PREDICTION_DATE} = date('now', '+8 hours')", []


def _require_prediction_feature_version(symbol: str, data: dict) -> str:
    feature_version = str(data.get("feature_version") or "").strip()
    if not feature_version:
        raise ValueError(
            f"missing_feature_version_contract: symbol={symbol} "
            "prediction writer requires canonical feature_version"
        )
    return feature_version


def prune_predictions_outside_universe(stock_ids: list[int], run_date: str) -> int:
    """Remove same-date prediction rows that no longer belong to the current V2 universe."""
    safe_ids = {int(stock_id) for stock_id in stock_ids if stock_id}
    if not safe_ids:
        result = _predictions_execute(
            f"DELETE FROM predictions WHERE {COL_PREDICTION_DATE} = ?",
            [run_date],
            timeout=60,
        )
        return int(((result or {}).get("meta") or {}).get("changes") or 0)

    existing_rows = _predictions_query(
        f"SELECT DISTINCT {COL_STOCK_ID} AS stock_id FROM predictions WHERE {COL_PREDICTION_DATE} = ?",
        [run_date],
        timeout=60,
    )
    stale_ids = sorted({
        int(row["stock_id"])
        for row in existing_rows or []
        if row.get("stock_id") is not None and int(row["stock_id"]) not in safe_ids
    })
    deleted = 0
    for chunk in _chunked(stale_ids):
        placeholders = ",".join("?" for _ in chunk)
        result = _predictions_execute(
            f"DELETE FROM predictions WHERE {COL_PREDICTION_DATE} = ? AND {COL_STOCK_ID} IN ({placeholders})",
            [run_date, *chunk],
            timeout=60,
        )
        deleted += int(((result or {}).get("meta") or {}).get("changes") or 0)
    return deleted


def _sanitize_non_finite(value: Any) -> tuple[Any, int]:
    """Convert NaN/Inf values to None before JSON encoding / HTTP transport."""
    if value is None or isinstance(value, (str, bool)):
        return value, 0
    if isinstance(value, Integral):
        return int(value), 0
    if isinstance(value, Real):
        numeric = float(value)
        if not math.isfinite(numeric):
            return None, 1
        return numeric, 0
    if isinstance(value, dict):
        sanitized: dict[Any, Any] = {}
        replaced = 0
        for key, nested in value.items():
            sanitized_value, nested_replaced = _sanitize_non_finite(nested)
            sanitized[key] = sanitized_value
            replaced += nested_replaced
        return sanitized, replaced
    if isinstance(value, (list, tuple, set)):
        sanitized_list: list[Any] = []
        replaced = 0
        for nested in value:
            sanitized_value, nested_replaced = _sanitize_non_finite(nested)
            sanitized_list.append(sanitized_value)
            replaced += nested_replaced
        return sanitized_list, replaced
    return value, 0


def _enrich_stock_meta_with_segment_policy(stock_meta: dict | None) -> dict:
    """Attach segment calibration/parity metadata and enforce execution hard gates."""
    meta = dict(stock_meta or {})
    segment = normalize_segment(meta.get("market_segment") or meta.get("market"))
    policy = policy_for_segment(segment)
    lane = str(meta.get("recommendation_lane") or "").strip() or policy.recommendation_lane
    if not policy.eligible_for_execution:
        lane = policy.recommendation_lane
    eligible_for_execution = bool(
        policy.eligible_for_execution
        and lane == "tradable"
        and is_explicitly_enabled(meta.get("eligible_for_pending_buy"))
    )

    meta.update({
        "market_segment": segment,
        "recommendation_lane": lane,
        "eligible_for_ml": bool(meta.get("eligible_for_ml", policy.eligible_for_ml)),
        "eligible_for_execution": eligible_for_execution,
        "eligible_for_pending_buy": eligible_for_execution,
        "segment_serving_mode": policy.serving_mode,
        "segment_model_pool_scope": policy.model_pool_scope,
        "segment_calibration_scope": policy.calibration_scope,
        "segment_calibration_artifact_prefix": policy.calibration_artifact_prefix,
        "train_serve_parity_required": policy.train_serve_parity_required,
        "segment_min_ic_samples": policy.min_ic_samples,
        "segment_min_active_days": policy.min_active_days,
    })
    return meta


def _state_space_overlay_payload(data: dict) -> dict[str, Any] | None:
    """Persist state-space overlays for shadow attribution, not alpha voting."""
    overlays: dict[str, Any] = {}
    for source_key, output_key in (
        ("kalman_filter", "kalman_filter"),
        ("markov_switching", "markov_switching"),
    ):
        value = data.get(source_key)
        if (
            isinstance(value, dict)
            and not value.get("error")
            and not value.get("degraded")
            and not value.get("fallback_reason")
        ):
            overlays[output_key] = value
    if not overlays:
        return None
    return {
        "schema_version": "state-space-overlays-v1",
        **overlays,
    }


def _finite_float_or_none(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _price_log_return(forecast_price: Any, reference_price: Any) -> float | None:
    forecast = _finite_float_or_none(forecast_price)
    reference = _finite_float_or_none(reference_price)
    if forecast is None or reference is None or forecast <= 0 or reference <= 0:
        return None
    return math.log(forecast / reference)


def _numeric_series_from_signal(signal: dict[str, Any]) -> list[float]:
    for key in (
        "forecast_return_path",
        "forecast_pct_path",
        "forecast_path_pct",
        "path_pct",
        "return_path",
    ):
        raw = signal.get(key)
        if not isinstance(raw, list):
            continue
        values = [_finite_float_or_none(item) for item in raw]
        values = [item for item in values if item is not None]
        if values:
            return values
    return []


def _series_curvature(values: list[float]) -> float | None:
    if len(values) < 3:
        return None
    mid = len(values) // 2
    return values[-1] - (2.0 * values[mid]) + values[0]


def _quantile_width(signal: dict[str, Any]) -> float | None:
    direct = _finite_float_or_none(signal.get("quantile_width"))
    if direct is not None:
        return direct

    for lo_key, hi_key in (
        ("q10", "q90"),
        ("p10", "p90"),
        ("forecast_p10", "forecast_p90"),
        ("lower80", "upper80"),
        ("lower95", "upper95"),
    ):
        lo = _finite_float_or_none(signal.get(lo_key))
        hi = _finite_float_or_none(signal.get(hi_key))
        if lo is not None and hi is not None:
            return abs(hi - lo)

    raw = signal.get("quantile_forecast") or signal.get("quantile_forecasts")
    if isinstance(raw, list):
        values = [_finite_float_or_none(item) for item in raw]
        values = [item for item in values if item is not None]
        if len(values) >= 2:
            return max(values) - min(values)
    return None


def _timesfm_sidecar_payload(data: dict) -> dict[str, Any] | None:
    """Build L2 TimesFM feature sidecar without restoring direct-alpha voting."""
    stock_meta = data.get("stock_meta") if isinstance(data.get("stock_meta"), dict) else {}
    existing = stock_meta.get("timesfm_l175_sidecar") if isinstance(stock_meta, dict) else None
    if isinstance(existing, dict):
        return existing
    return build_timesfm_l175_sidecar(
        data,
        release_policy=data.get("timesfm_l175_release_policy")
        if isinstance(data.get("timesfm_l175_release_policy"), dict)
        else None,
    )


# ?????????????????????????????????????????????????????????????????????????????
# ML score calculation (port from dailyRecommendation.ts:558-568)
# ?????????????????????????????????????????????????????????????????????????????





def _ml_threshold_policy_edge_seed30(ev2: dict[str, Any]) -> tuple[float | None, dict[str, Any] | None]:
    """Project learned positive-net-return probability onto the 0-30 UI scale.

    The affine scale is presentation only. ML direction remains advisory;
    validated L4 EV and the allocator own final selection. Artifact admission
    and serving authorization belong to the upstream model owner; an offline
    efficacy diagnostic must not veto this pure projection again.
    """
    if not isinstance(ev2, dict) or not ev2:
        return None, None
    if ev2.get("schema_version") == R33_RUNTIME_SCHEMA:
        return _r33_edge_seed30(ev2)
    probability = _finite_float_or_none(ev2.get("probability_positive_net_return"))
    validation = ev2.get("validation") if isinstance(ev2.get("validation"), dict) else {}
    checksum = str(ev2.get("artifact_checksum") or "").strip().lower()
    if (
        probability is None
        or not 0.0 <= probability <= 1.0
        or len(checksum) != 64
        or any(char not in '0123456789abcdef' for char in checksum)
        or validation.get("decision") not in {"PASS", "FAIL"}
    ):
        return None, None
    score = _round1(30.0 * probability)
    return score, {
        "schema_version": "score-v2-ml-edge-calibrated-probability-v1",
        "source": "ensemble_v2.probability_positive_net_return",
        "artifact_checksum": checksum,
        "cohort_id": ev2.get("cohort_id"),
        "signal": ev2.get("signal"),
        "unqualified_signal": ev2.get("unqualified_signal"),
        "signal_status": ev2.get("signal_status"),
        "signal_blockers": ev2.get("signal_blockers") or [],
        "qualifications": ev2.get("qualifications"),
        "probability_positive_net_return": probability,
        "score_seed30": score,
        "status": "scored",
        "decision_owner": "allocator_opb_policy",
        "signal_role": "advisory_only",
        "advisory_signal": ev2.get("advisory_signal") or ev2.get("unqualified_signal") or ev2.get("signal"),
        "scale_role": "presentation_only",
        "offline_diagnostic_decision": validation['decision'],
    }

def _r33_edge_seed30(ev2: dict[str, Any]) -> tuple[float | None, dict[str, Any] | None]:
    """R33 has no probability: show the serving view's edge position (0..1) as 0..30.

    A hinge table gives the score's position in the fit's own pool (most names share the flat
    E-hat, so E-hat's range position would be 0 for them); a legacy step table gives E-hat's
    position inside the table's value range. Presentation only (the allocator reads E-hat
    itself). An unscored name has no score.
    """
    by_score = ev2.get("edge_position_semantic") == "r33_score_in_oof_pool_distribution"
    position = _finite_float_or_none(ev2.get("edge_position") if by_score else ev2.get("ehat_range_position"))
    checksum = str(ev2.get("artifact_checksum") or "")
    if position is None or not 0.0 <= position <= 1.0 or len(checksum) != 64:
        return None, None
    score = _round1(30.0 * position)
    # The legacy evidence keeps its exact fields; the hinge names its own position field.
    position_field = ({"edge_position": position, "edge_position_semantic": ev2.get("edge_position_semantic")}
                      if by_score else {"ehat_range_position": position})
    return score, {
        "schema_version": ("score-v2-ml-edge-r33-score-position-v1" if by_score
                           else "score-v2-ml-edge-r33-ehat-range-position-v1"),
        "source": "ensemble_v2.edge_position" if by_score else "ensemble_v2.ehat_range_position",
        "artifact_checksum": checksum, "cohort_id": ev2.get("cohort_id"),
        "calibration_checksum": ev2.get("calibration_checksum"),
        "signal": ev2.get("signal"), "unqualified_signal": ev2.get("unqualified_signal"),
        "signal_status": ev2.get("signal_status"), "signal_blockers": [], "qualifications": None,
        "expected_excess": ev2.get("forecast_pct"), **position_field,
        "score_seed30": score, "status": "scored", "decision_owner": "allocator_opb_policy",
        "signal_role": "advisory_only", "advisory_signal": ev2.get("advisory_signal"),
        "scale_role": "presentation_only",
        "offline_diagnostic_decision": (ev2.get("validation") or {}).get("decision"),
    }


def _ml_edge_policy_evidence(raw_prediction: dict | None) -> dict[str, Any] | None:
    ev2 = (raw_prediction or {}).get("ensemble_v2") or {}
    _score, evidence = _ml_threshold_policy_edge_seed30(ev2)
    return evidence




def calculate_ml_score(prediction: dict, raw_prediction: dict | None = None) -> float:
    """Return the calibrated artifact probability on the existing 0-30 score scale."""
    ev2 = (raw_prediction or {}).get("ensemble_v2") or {}
    if ev2.get("schema_version") == R33_RUNTIME_SCHEMA and ev2.get("signal") == "NO_SIGNAL":
        return 0.0      # the rank pool did not score this name; same as a missing prediction
    score, evidence = _ml_threshold_policy_edge_seed30(ev2)
    if score is None or not isinstance(evidence, dict):
        raise ValueError("active8_ensemble_calibrated_probability_required")
    return _round1(score)

def _effective_prediction_view(ml: dict | None, use_ensemble_v2: bool = True) -> dict:
    """Expose only the immutable learned Active-8 ensemble to recommendations."""
    if not ml:
        return {
            "signal": None,
            "confidence": 0.0,
            "forecast_pct": None,
            "forecast_pct_source": "missing",
            "forecast_return_5bar": None,
            "forecast_return_5bar_source": "missing",
            "expected_return": None,
            "expected_return_source": "missing",
            "expected_return_owner": "missing",
            "trade_expected_return_net_pct": None,
            "trade_expected_return_source": "missing",
            "l4_alpha_ev": None,
            "signal_source": "missing",
            "signal_raw": None,
        }
    ev2 = ml.get("ensemble_v2")
    if not isinstance(ev2, dict) or not ev2.get("signal"):
        raise ValueError("active8_ensemble_evidence_required")
    return {
        "signal": ev2.get("signal"),
        "confidence": ev2.get("confidence") or 0.0,
        "forecast_pct": ev2.get("forecast_pct"),
        "forecast_pct_source": ev2.get("forecast_pct_source") or "active8_ensemble_expected_net_return",
        "forecast_return_5bar": ev2.get("forecast_return_5bar", ev2.get("forecast_pct")),
        "forecast_return_5bar_source": ev2.get("forecast_return_5bar_source") or "active8_ensemble_expected_net_return",
        "expected_return": ev2.get("expected_return"),
        "expected_return_source": ev2.get("expected_return_source") or "allocator_ev_fusion_required",
        "expected_return_owner": ev2.get("expected_return_owner") or "allocator_ev_fusion",
        "trade_expected_return_net_pct": ev2.get("trade_expected_return_net_pct"),
        "trade_expected_return_source": ev2.get("trade_expected_return_source") or "allocator_ev_fusion_required",
        "l4_alpha_ev": ev2.get("l4_alpha_ev") or ml.get("l4_alpha_ev"),
        "signal_source": ev2.get("signal_source") or "active8_ensemble_artifact",
        "signal_raw": ev2.get("signal"),
        # The risk overlay's extreme-vol gate: E-hat against the serving table's E* (plan A).
        "r33_expected_excess": (ev2.get("r33") or {}).get("expected_excess"),
        "extreme_vol_admission": ml.get("extreme_vol_admission"),
    }

def _effective_signal(ml: dict | None, use_ensemble_v2: bool = True) -> str | None:
    effective = _effective_prediction_view(ml)
    return (effective.get("signal") or "").upper() or None

def _sorted_payload_rows(payload: dict, key: str) -> list[dict]:
    rows = [row for row in (payload.get(key) or []) if isinstance(row, dict)]
    if any(row.get("date") for row in rows):
        return sorted(rows, key=lambda row: str(row.get("date") or ""))
    return rows


def build_ml_vote_summary(ml: dict | None, eff_ml: dict, legacy_counts: dict[str, int]) -> str:
    """Build recommendation-facing ML text from the same source used for scoring."""
    signal = _normalized_signal(eff_ml.get("signal"))
    source = str(eff_ml.get("signal_source") or "")
    forecast_raw = eff_ml.get("forecast_pct")
    forecast_text = "forecast unavailable" if forecast_raw is None else f"{float(forecast_raw) * 100:+.1f}%"
    ev2 = (ml or {}).get("ensemble_v2") or {}

    contributors = ev2.get("contributing_models") or []
    if ev2 and float(ev2.get("weight_total") or 0.0) <= 0:
        return "Active-8 ensemble 係數影響為零；artifact 不可用。"
    if contributors:
        label = "buy" if _is_formal_buy_signal(signal) else "hold" if signal == "HOLD" else "sell"
        return f"Active-8 learned ensemble {label}: {len(contributors)} contributing models, forecast {forecast_text}."

    total = legacy_counts.get("total", 0)
    up = legacy_counts.get("up", 0)
    down = legacy_counts.get("down", 0)
    if total <= 0:
        return "ML evidence unavailable"
    if _is_formal_buy_signal(signal):
        return f"ML buy: {up}/{total} models point up, forecast {forecast_text}."
    if signal == "HOLD":
        if up > down:
            return f"ML hold: {up}/{total} models lean up but signal stayed below buy threshold."
        if down > up:
            return f"ML hold: {down}/{total} models lean down, no positive edge."
        return f"ML hold: mixed direction {up}/{down}."
    return "ML sell"


def _forecast_fraction_to_pct(raw: Any) -> float | None:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None
    return round(value * 100.0, 4)


def build_ml_vote_summary_data(ml: dict | None, legacy_counts: dict[str, int]) -> dict[str, Any]:
    """Expose normalized base evidence and the learned ensemble without hand transforms."""
    ev2 = (ml or {}).get("ensemble_v2") or {}
    raw_scores = (ml or {}).get("rank_scores")
    raw_scores = raw_scores if isinstance(raw_scores, dict) else {}
    # The prediction's own ensemble model_order is the served roster; legacy rows declare none.
    declared = ev2.get("model_order")
    tracked = validate_order(declared) if declared else model_order(raw_scores)
    weights = ev2.get("weights") if isinstance(ev2.get("weights"), dict) else {}
    model_scores: dict[str, float] = {}
    for name in tracked:
        score = _finite_float_or_none(raw_scores.get(name))
        if score is not None:
            model_scores[name] = score
    bullish = sum(value > 0.5 for value in model_scores.values())
    bearish = sum(value < 0.5 for value in model_scores.values())
    flat = len(model_scores) - bullish - bearish
    raw_forecast_pct = ev2.get("forecast_pct")
    return {
        "bullish": bullish,
        "bearish": bearish,
        "flat": flat,
        "reported": len(model_scores),
        "missing": len(tracked) - len(model_scores),
        "total": len(tracked),
        "forecast_pct": raw_forecast_pct,
        "forecastPct": _forecast_fraction_to_pct(raw_forecast_pct),
        "forecastPctSource": ev2.get("forecast_pct_source"),
        "activeWeightCount": sum(
            1 for name in tracked
            if (_finite_float_or_none(weights.get(name)) or 0.0) > 0.0
        ),
        "zeroWeightModels": [
            name for name in tracked
            if name in weights and (_finite_float_or_none(weights.get(name)) or 0.0) == 0.0
        ],
        "thresholds": None,
        "icWeightScope": None,
        "validationBlockedModels": [],
        "source": ev2.get("signal_source") or "active8_ensemble_missing",
        "signalRaw": ev2.get("signal"),
        "contributingModels": [
            name for name in (ev2.get("contributing_models") or []) if name in tracked
        ],
        "artifactChecksum": ev2.get("artifact_checksum"),
        "cohortId": ev2.get("cohort_id"),
        "probabilityPositiveNetReturn": ev2.get("probability_positive_net_return"),
        "interval90": ev2.get("interval_90"),
        "interval95": ev2.get("interval_95"),
        "normalizationRole": "tie_safe_cross_sectional_scale_only",
    }

def _build_alpha_adjustment_details(alpha_context: dict[str, Any], alpha_policy: dict | None = None) -> list[dict[str, Any]]:
    if not isinstance(alpha_context, dict):
        return []
    bucket = alpha_context.get("edge_bucket")
    regime_weight = alpha_context.get("regime_weight")
    risk_overlay = alpha_context.get("risk_overlay") or {}
    risk_flags = risk_overlay.get("flags") or []
    scoring = normalize_alpha_policy(alpha_policy)["scoring"]
    bucket_bonus = _float_or_none(scoring["bucket_bonus"].get(str(bucket))) if bucket else None
    regime_delta = None
    if regime_weight is not None:
        regime_delta = (float(regime_weight) - 1.0) * scoring["regime_weight_impact"]
    risk_penalty = float(risk_overlay.get("penalty") or 0.0) * scoring["overlay_penalty_impact"]
    details: list[dict[str, Any]] = []
    if bucket_bonus is not None:
        details.append({
            "key": "bucket_bonus",
            "label": "Edge bucket",
            "value": round(bucket_bonus, 2),
            "explain": "Adds the configured score bonus for the ML edge bucket.",
        })
    if regime_delta is not None:
        details.append({
            "key": "regime_weight",
            "label": "Regime weight",
            "value": round(regime_delta, 2),
            "explain": "Applies the market-regime weight adjustment.",
        })
    market_heat_alpha = _float_or_none(alpha_context.get("market_heat_alpha"))
    if market_heat_alpha:
        details.append({
            "key": "market_heat_alpha",
            "label": "Market heat",
            "value": round(market_heat_alpha, 2),
            "score": alpha_context.get("market_heat_score"),
            "marketHeatOverlay": alpha_context.get("market_heat_expected_return"),
            "explain": "Adds the momentum/relative-strength score overlay; it is not allocator expected return.",
        })
    if risk_penalty:
        flag_text = ", ".join(str(flag) for flag in risk_flags) if risk_flags else "risk_overlay"
        details.append({
            "key": "risk_overlay",
            "label": "Risk overlay",
            "value": -round(risk_penalty, 2),
            "flags": risk_flags,
            "explain": f"Subtracts the configured risk-overlay penalty for {flag_text}.",
        })
    return details


SCORE_V2_VERSION = "score_v2"
SCORE_V2_SEMANTIC_VERSION = "score-v2-active8-components-v3"
SCORE_V2_WEIGHTS = {
    "mlEdge": 25,
    "chipFlow": 25,
    "technicalStructure": 25,
    "fundamentalQuality": 25,
    "newsTheme": 0,
}


def _score_number(value: Any, fallback: float = 0.0) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return fallback
    return number if math.isfinite(number) else fallback


def _parse_score_components_payload(value: Any) -> dict[str, Any] | None:
    if isinstance(value, dict):
        payload = value
    elif isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None
        payload = parsed if isinstance(parsed, dict) else None
    else:
        payload = None
    if not (isinstance(payload, dict) and payload.get("version") == SCORE_V2_VERSION):
        return None
    return payload


def _parse_json_dict(value: Any) -> dict[str, Any] | None:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _round1(value: float) -> float:
    return math.floor(float(value) * 10 + 0.5) / 10


def _clamp_score(value: Any, maximum: float) -> float:
    return _round1(max(0.0, min(float(maximum), _score_number(value))))


def _rescale_score(value: Any, old_max: float, new_max: float) -> float:
    if old_max <= 0:
        return 0.0
    return _clamp_score((_score_number(value) / old_max) * new_max, new_max)


def _first_float(*values: Any) -> float | None:
    for value in values:
        parsed = _float_or_none(value)
        if parsed is not None:
            return parsed
    return None


def _optional_chip_value(mapping: dict[str, Any], key: str) -> float | None:
    """Unified chip mask contract (parity with Worker scoreV2Taxonomy):
    - key omitted -> legacy 0.0 (backward-compatible with pre-mask payloads)
    - key present with None or non-finite value (NaN/Inf/invalid) -> None (masked)
    - key present with finite value -> float value
    """
    if key not in mapping:
        return 0.0
    raw = mapping[key]
    if raw is None:
        return None
    return _float_or_none(raw)


def _compute_seed_total_score(score_seed_inputs: dict[str, float | None]) -> float:
    chip_seed_val = score_seed_inputs["chipFlowSeed40"]
    base_non_chip_seed_sum = (
        (score_seed_inputs["technicalSeed30"] or 0.0)
        + (score_seed_inputs["mlEdgeSeed30"] or 0.0)
    )
    persona_seed_val = score_seed_inputs["personaAlphaSeed"] or 0.0
    # Derive non-chip seed weight from seed maxima (technicalSeed30=30 + mlEdgeSeed30=30 = 60 of 100);
    # personaAlphaSeed is an additive bonus and must not be scaled up when chip is masked.
    non_chip_seed_weight = 30.0 + 30.0
    if chip_seed_val is None:
        return round((base_non_chip_seed_sum * (100.0 / non_chip_seed_weight) + persona_seed_val) * 10) / 10
    return round((chip_seed_val + base_non_chip_seed_sum + persona_seed_val) * 10) / 10


def _score_v2_seed_inputs(row: dict) -> dict[str, float | None]:
    seeds = row.get("score_seed_inputs")
    if not isinstance(seeds, dict):
        seeds = row.get("seedComponents")
    if isinstance(seeds, dict):
        raw_chip = _optional_chip_value(seeds, "chipFlowSeed40")
        return {
            "chipFlowSeed40": None if raw_chip is None else _score_number(raw_chip),
            "technicalSeed30": _score_number(seeds.get("technicalSeed30")),
            "screenerMomentumSeed20": _score_number(seeds.get("screenerMomentumSeed20")),
            "mlEdgeSeed30": _score_number(seeds.get("mlEdgeSeed30")),
            "personaAlphaSeed": _score_number(seeds.get("personaAlphaSeed")),
        }
    raise ValueError("Score V2 seed inputs required: missing score_seed_inputs")


def _score_v2_seed_inputs_from_payload(payload: dict[str, Any] | None, *, ml_score: float) -> dict[str, float | None] | None:
    if not payload:
        return None
    seeds = payload.get("seedComponents")
    if isinstance(seeds, dict):
        raw_chip = _optional_chip_value(seeds, "chipFlowSeed40")
        return {
            "chipFlowSeed40": None if raw_chip is None else _score_number(raw_chip),
            "technicalSeed30": _score_number(seeds.get("technicalSeed30")),
            "screenerMomentumSeed20": _score_number(seeds.get("screenerMomentumSeed20")),
            "mlEdgeSeed30": ml_score,
            "personaAlphaSeed": 0.0,
        }
    components = payload.get("components")
    if not isinstance(components, dict):
        return None
    raw_comp_chip = _optional_chip_value(components, "chipFlow")
    chip_seed = (
        None
        if raw_comp_chip is None
        else _rescale_score(raw_comp_chip, SCORE_V2_WEIGHTS["chipFlow"], 40)
    )
    combined_technical_seed = _rescale_score(
        components.get("technicalStructure"),
        SCORE_V2_WEIGHTS["technicalStructure"],
        50,
    )
    technical_breakdown = payload.get("technicalBreakdown")
    volume_confirmation = (
        _score_number(technical_breakdown.get("volumeConfirmation"))
        if isinstance(technical_breakdown, dict)
        else 0.0
    )
    momentum_seed = _rescale_score(volume_confirmation, 6, 20) if volume_confirmation > 0 else 0.0
    momentum_seed = _round1(min(momentum_seed, combined_technical_seed, 20.0))
    technical_seed = _round1(min(max(combined_technical_seed - momentum_seed, 0.0), 30.0))
    if technical_seed + momentum_seed < combined_technical_seed:
        momentum_seed = _round1(min(20.0, momentum_seed + (combined_technical_seed - technical_seed - momentum_seed)))
    return {
        "chipFlowSeed40": chip_seed,
        "technicalSeed30": technical_seed,
        "screenerMomentumSeed20": momentum_seed,
        "mlEdgeSeed30": ml_score,
        "personaAlphaSeed": 0.0,
    }


def load_fundamental_quality_by_symbol(screener_recs: list[dict], decision_date: str, *, query_fn=None) -> dict[str, dict[str, Any]]:
    """Read D1 fundamental inputs and return Score V2 fundamental-quality payloads.

    This is read-only and fail-soft. Missing FinLab canonical rows should not
    block the daily pipeline; they leave fundamentalQuality at 0 until FinLab
    structured materialization is available.
    """

    if not screener_recs:
        return {}
    query = query_fn or MARKET_D1_CLIENT.query
    symbols = sorted({str(row.get("symbol") or "").strip() for row in screener_recs if row.get("symbol")})
    revenue_by_symbol: dict[str, list[dict[str, Any]]] = {symbol: [] for symbol in symbols}
    canonical_financial_by_symbol: dict[str, list[dict[str, Any]]] = {symbol: [] for symbol in symbols}

    if symbols:
        try:
            for chunk in _chunked(symbols):
                placeholders = ",".join("?" for _ in chunk)
                rows = query(
                    f"""
                    SELECT stock_id, revenue_month, market_segment, revenue, mom, yoy, source, as_of_date
                    FROM canonical_revenue_monthly
                    WHERE stock_id IN ({placeholders})
                    ORDER BY stock_id, revenue_month
                    """,
                    chunk,
                    timeout=60,
                )
                for row in rows or []:
                    symbol = str(row.get("stock_id") or "").strip()
                    if symbol in revenue_by_symbol:
                        revenue_by_symbol[symbol].append(dict(row))
        except Exception as exc:  # noqa: BLE001
            logger.warning("[reco] canonical_revenue_monthly unavailable for fundamental quality: %s", exc)

        try:
            for chunk in _chunked(symbols):
                placeholders = ",".join("?" for _ in chunk)
                rows = query(
                    f"""
                    SELECT stock_id, period, market_segment, report_date, available_date,
                           revenue_growth_yoy, gross_margin, operating_margin, roe, eps,
                           pe, pb, dividend_yield, debt_ratio, current_ratio,
                           operating_cash_flow, industry_quality_percentile,
                           roa, roa_comprehensive, roe_comprehensive,
                           free_cash_flow, net_margin, quick_ratio, cash_flow_ratio,
                           equity_to_assets, liabilities_to_equity,
                           gross_margin_growth, operating_income_growth,
                           net_income_growth, recurring_income_growth,
                           total_asset_turnover, receivables_turnover,
                           inventory_turnover, interest_expense_ratio,
                           source, as_of_date
                    FROM canonical_fundamental_features
                    WHERE stock_id IN ({placeholders})
                      AND available_date <= ?
                      AND as_of_date <= ?
                      AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
                    ORDER BY stock_id, available_date, period
                    """,
                    [*chunk, decision_date, decision_date],
                    timeout=60,
                )
                for row in rows or []:
                    symbol = str(row.get("stock_id") or "").strip()
                    if symbol in canonical_financial_by_symbol:
                        canonical_financial_by_symbol[symbol].append(dict(row))
        except Exception as exc:  # noqa: BLE001
            logger.warning("[reco] canonical_fundamental_features unavailable for fundamental quality: %s", exc)

    out: dict[str, dict[str, Any]] = {}
    for rec in screener_recs:
        symbol = str(rec.get("symbol") or "").strip()
        if not symbol:
            continue
        out[symbol] = score_fundamental_quality(
            decision_date=decision_date,
            revenue_rows=revenue_by_symbol.get(symbol, []),
            financial_rows=canonical_financial_by_symbol.get(symbol, []),
        )
    return out


def _renormalize_score_v2_total(components: dict[str, float | None]) -> tuple[float, float]:
    """Renormalize Score V2 total over available weights when chipFlow is masked (None)."""
    if components.get("chipFlow") is None:
        available_weight = (
            SCORE_V2_WEIGHTS["mlEdge"]
            + SCORE_V2_WEIGHTS["technicalStructure"]
            + SCORE_V2_WEIGHTS["fundamentalQuality"]
        )
        raw_sum = (
            float(components.get("mlEdge") or 0.0)
            + float(components.get("technicalStructure") or 0.0)
            + float(components.get("fundamentalQuality") or 0.0)
            + float(components.get("newsTheme") or 0.0)
        )
        return _clamp_score(raw_sum * 100.0 / available_weight, 100), round(available_weight / 100.0, 2)
    return _round1(sum(float(v) for v in components.values() if v is not None)), 1.0


def _score_v2_components_from_row(row: dict) -> dict[str, float | None]:
    payload = _parse_score_components_payload(row.get("score_components"))
    if isinstance(payload, dict) and payload.get("version") == SCORE_V2_VERSION and isinstance(payload.get("components"), dict):
        components = payload["components"]
        ml_edge = _clamp_score(components.get("mlEdge"), SCORE_V2_WEIGHTS["mlEdge"])
        raw_chip = _optional_chip_value(components, "chipFlow")
        chip_flow: float | None = None if raw_chip is None else _clamp_score(raw_chip, SCORE_V2_WEIGHTS["chipFlow"])
        technical_structure = _clamp_score(
            components.get("technicalStructure"),
            SCORE_V2_WEIGHTS["technicalStructure"],
        )
        fundamental_quality = row.get("fundamental_quality_score")
        if fundamental_quality is None and isinstance(row.get("fundamental_quality"), dict):
            fundamental_quality = row["fundamental_quality"].get("score")
        if "score_seed_inputs" in row:
            seeds = _score_v2_seed_inputs(row)
            ml_edge = _rescale_score(seeds["mlEdgeSeed30"], 30, SCORE_V2_WEIGHTS["mlEdge"])
            chip_flow = (
                None
                if seeds["chipFlowSeed40"] is None
                else _rescale_score(seeds["chipFlowSeed40"], 40, SCORE_V2_WEIGHTS["chipFlow"])
            )
            technical_structure = _rescale_score(
                (seeds["technicalSeed30"] or 0.0) + (seeds["screenerMomentumSeed20"] or 0.0),
                50,
                SCORE_V2_WEIGHTS["technicalStructure"],
            )
        return {
            "mlEdge": ml_edge,
            "chipFlow": chip_flow,
            "technicalStructure": technical_structure,
            "fundamentalQuality": _clamp_score(
                components.get("fundamentalQuality") if fundamental_quality is None else fundamental_quality,
                SCORE_V2_WEIGHTS["fundamentalQuality"],
            ),
            "newsTheme": _clamp_score(components.get("newsTheme"), SCORE_V2_WEIGHTS["newsTheme"]),
        }
    seeds = _score_v2_seed_inputs(row)
    return {
        "mlEdge": _rescale_score(seeds["mlEdgeSeed30"], 30, SCORE_V2_WEIGHTS["mlEdge"]),
        "chipFlow": (
            None
            if seeds["chipFlowSeed40"] is None
            else _rescale_score(seeds["chipFlowSeed40"], 40, SCORE_V2_WEIGHTS["chipFlow"])
        ),
        "technicalStructure": _rescale_score(
            (seeds["technicalSeed30"] or 0.0) + (seeds["screenerMomentumSeed20"] or 0.0),
            50,
            SCORE_V2_WEIGHTS["technicalStructure"],
        ),
        "fundamentalQuality": 0.0,
        "newsTheme": 0.0,
    }


def _require_canonical_score_v2_components(row: dict) -> dict[str, float | None]:
    payload = _parse_score_components_payload(row.get("score_components"))
    if not isinstance(payload, dict) or not isinstance(payload.get("components"), dict):
        symbol = row.get("symbol") or row.get("stock_id") or "unknown"
        raise ValueError(f"Score V2 score_components required for ranking promotion: {symbol}")
    return _score_v2_components_from_row({"score_components": payload})


def _score_v2_final_score_for_ranking(row: dict) -> float:
    payload = _parse_score_components_payload(row.get("score_components"))
    if not isinstance(payload, dict) or payload.get("version") != SCORE_V2_VERSION:
        symbol = row.get("symbol") or row.get("stock_id") or "unknown"
        raise ValueError(f"Score V2 score_components required for ranking promotion: {symbol}")
    final = payload.get("finalScore")
    if final is None:
        final = payload.get("total")
    if final is None:
        final, _ = _renormalize_score_v2_total(_score_v2_components_from_row({"score_components": payload}))
    return _clamp_score(final, 100)


def _score_v2_technical_breakdown(row: dict, target: float) -> dict[str, float]:
    maxima = {
        "trendStructure": 7.0,
        "volatilityStructure": 5.0,
        "reversalExtreme": 5.0,
        "volumeConfirmation": 6.0,
        "executionRisk": 2.0,
    }
    target = _clamp_score(target, SCORE_V2_WEIGHTS["technicalStructure"])
    seeds = _score_v2_seed_inputs(row)

    current_price = _first_float(row.get("current_price"))
    ma20 = _first_float(row.get("ma20"))
    macd_hist = _first_float(row.get("macd_hist"))
    plus_di = _first_float(row.get("plus_di14"), row.get("plusDi14"))
    minus_di = _first_float(row.get("minus_di14"), row.get("minusDi14"))
    adx = _first_float(row.get("adx14"))
    atr = _first_float(row.get("atr14"))
    sar = _first_float(row.get("parabolic_sar"), row.get("parabolicSar"))
    cci = _first_float(row.get("cci20"))
    rsi = _first_float(row.get("rsi14"))
    vw_rsi = _first_float(row.get("volume_weighted_rsi14"), row.get("volumeWeightedRsi14"))
    vmd = _first_float(row.get("volume_momentum_divergence_13_27_10"), row.get("volumeMomentumDivergence132710"))
    squeeze_on = _first_float(row.get("squeeze_on"), row.get("squeezeOn"))
    squeeze_release = _first_float(row.get("squeeze_release"), row.get("squeezeRelease"))
    squeeze_momentum = _first_float(row.get("squeeze_momentum"), row.get("squeezeMomentum"))
    obv_temperature = _first_float(row.get("obv_temperature_60"), row.get("obvTemperature60"))
    adaptive_rsi_midline = _first_float(row.get("adaptive_rsi_midline_50"), row.get("adaptiveRsiMidline50"))
    adaptive_rsi_upper = _first_float(row.get("adaptive_rsi_upper_50"), row.get("adaptiveRsiUpper50"))
    adaptive_rsi_lower = _first_float(row.get("adaptive_rsi_lower_50"), row.get("adaptiveRsiLower50"))
    adaptive_rsi_overbought = _first_float(row.get("adaptive_rsi_overbought"), row.get("adaptiveRsiOverbought"))
    adaptive_rsi_oversold = _first_float(row.get("adaptive_rsi_oversold"), row.get("adaptiveRsiOversold"))

    detailed_values = [
        plus_di,
        minus_di,
        adx,
        atr,
        sar,
        cci,
        vw_rsi,
        vmd,
        squeeze_on,
        squeeze_release,
        squeeze_momentum,
        obv_temperature,
        adaptive_rsi_midline,
        adaptive_rsi_upper,
        adaptive_rsi_lower,
        adaptive_rsi_overbought,
        adaptive_rsi_oversold,
    ]
    if not any(value is not None for value in detailed_values):
        return {
            "trendStructure": _rescale_score(seeds["technicalSeed30"], 30, maxima["trendStructure"]),
            "volatilityStructure": 0.0,
            "reversalExtreme": 0.0,
            "volumeConfirmation": _rescale_score(seeds["screenerMomentumSeed20"], 20, maxima["volumeConfirmation"]),
            "executionRisk": 0.0,
        }

    natr = (atr / current_price * 100.0) if atr is not None and current_price and current_price > 0 else None
    raw = {
        "trendStructure": 0.0,
        "volatilityStructure": 0.0,
        "reversalExtreme": 0.0,
        "volumeConfirmation": 0.0,
        "executionRisk": 0.0,
    }
    if current_price is not None and ma20 is not None and current_price > ma20:
        raw["trendStructure"] += 2.0
    if macd_hist is not None and macd_hist > 0:
        raw["trendStructure"] += 1.5
    if plus_di is not None and minus_di is not None and plus_di > minus_di:
        raw["trendStructure"] += 1.5
    if adx is not None:
        raw["trendStructure"] += 2.0 if adx >= 25 else 1.0 if adx >= 18 else 0.0
    if squeeze_momentum is not None:
        raw["trendStructure"] += 1.0 if squeeze_momentum > 0 else 0.0

    if natr is not None:
        if 1.0 <= natr <= 4.0:
            raw["volatilityStructure"] += 5.0
        elif 0.5 <= natr <= 6.0:
            raw["volatilityStructure"] += 3.0
        elif natr > 0:
            raw["volatilityStructure"] += 1.0
    if squeeze_release is not None and squeeze_release > 0:
        raw["volatilityStructure"] += 3.0
    elif squeeze_on is not None and squeeze_on > 0:
        raw["volatilityStructure"] += 1.5

    if sar is not None and current_price is not None and current_price > sar:
        raw["reversalExtreme"] += 2.0
    if cci is not None:
        raw["reversalExtreme"] += 2.0 if -100 <= cci <= 150 else 1.0
    if rsi is not None:
        has_adaptive_rsi = adaptive_rsi_upper is not None and adaptive_rsi_lower is not None
        if has_adaptive_rsi:
            if adaptive_rsi_oversold is not None and adaptive_rsi_oversold > 0:
                raw["reversalExtreme"] += 1.5
            elif adaptive_rsi_overbought is not None and adaptive_rsi_overbought > 0:
                raw["reversalExtreme"] += 0.0
            elif adaptive_rsi_lower <= rsi <= adaptive_rsi_upper:
                raw["reversalExtreme"] += 1.2
        elif 35 <= rsi <= 75:
            raw["reversalExtreme"] += 1.0

    if obv_temperature is not None:
        if 60 <= obv_temperature <= 85:
            raw["volumeConfirmation"] += 3.0
        elif 45 <= obv_temperature < 60 or 85 < obv_temperature <= 95:
            raw["volumeConfirmation"] += 1.5
    if vmd is not None and vmd > 0:
        raw["volumeConfirmation"] += 1.0 if obv_temperature is not None else 2.0
    if vw_rsi is not None:
        raw["volumeConfirmation"] += 2.0 if 55 <= vw_rsi <= 80 else 1.0 if vw_rsi > 80 else 0.0
    raw["volumeConfirmation"] += _rescale_score(seeds["screenerMomentumSeed20"], 20, 1.0)

    if rsi is not None:
        if adaptive_rsi_upper is not None and adaptive_rsi_lower is not None:
            if adaptive_rsi_lower <= rsi <= adaptive_rsi_upper:
                raw["executionRisk"] += 1.0
        elif 35 <= rsi <= 75:
            raw["executionRisk"] += 1.0
    if obv_temperature is not None and 20 <= obv_temperature <= 90:
        raw["executionRisk"] += 0.5
    if natr is None or natr <= 6.0:
        raw["executionRisk"] += 1.0

    clamped = {key: _clamp_score(value, maxima[key]) for key, value in raw.items()}
    raw_sum = sum(clamped.values())
    if raw_sum <= 0 or target <= 0:
        return {key: 0.0 for key in maxima}
    scale = target / raw_sum
    return {key: _clamp_score(value * scale, maxima[key]) for key, value in clamped.items()}


def build_score_components(row: dict, *, raw_score: float, alpha_policy: dict | None = None) -> dict[str, Any]:
    """Persist canonical Score V2 payload from normalized seed inputs."""
    alpha_context = row.get("alpha_context") or {}
    alpha_adjustment = alpha_context.get("score_adjustment") if isinstance(alpha_context, dict) else 0
    seeds = _score_v2_seed_inputs(row)
    risk_flags = ((alpha_context.get("risk_overlay") or {}).get("flags") if isinstance(alpha_context, dict) else []) or []
    alpha_reason = {
        "bucket": alpha_context.get("edge_bucket") if isinstance(alpha_context, dict) else None,
        "regime": alpha_context.get("regime") if isinstance(alpha_context, dict) else None,
        "regimeWeight": alpha_context.get("regime_weight") if isinstance(alpha_context, dict) else None,
        "riskFlags": risk_flags,
        "riskPenalty": ((alpha_context.get("risk_overlay") or {}).get("penalty") if isinstance(alpha_context, dict) else 0) or 0,
        "marketHeatScore": alpha_context.get("market_heat_score") if isinstance(alpha_context, dict) else None,
        "marketHeatAlpha": alpha_context.get("market_heat_alpha") if isinstance(alpha_context, dict) else None,
        "marketHeatExpectedReturn": alpha_context.get("market_heat_expected_return") if isinstance(alpha_context, dict) else None,
        "details": _build_alpha_adjustment_details(alpha_context if isinstance(alpha_context, dict) else {}, alpha_policy),
    }
    components = _score_v2_components_from_row(row)
    total, coverage = _renormalize_score_v2_total(components)
    technical_breakdown = _score_v2_technical_breakdown(row, components["technicalStructure"])
    final_score = _clamp_score(total + _score_number(alpha_adjustment), 100)
    payload: dict[str, Any] = {
        "version": SCORE_V2_VERSION,
        "semanticVersion": SCORE_V2_SEMANTIC_VERSION,
        "weights": SCORE_V2_WEIGHTS,
        "components": components,
        "total": total,
        "coverage": coverage,
        "technicalBreakdown": technical_breakdown,
        "technicalSignals": {
            "plusDi14": _first_float(row.get("plus_di14"), row.get("plusDi14")),
            "minusDi14": _first_float(row.get("minus_di14"), row.get("minusDi14")),
            "adx14": _first_float(row.get("adx14")),
            "parabolicSar": _first_float(row.get("parabolic_sar"), row.get("parabolicSar")),
            "cci20": _first_float(row.get("cci20")),
            "volumeWeightedRsi14": _first_float(row.get("volume_weighted_rsi14"), row.get("volumeWeightedRsi14")),
            "volumeMomentumDivergence132710": _first_float(row.get("volume_momentum_divergence_13_27_10"), row.get("volumeMomentumDivergence132710")),
            "squeezeOn": _first_float(row.get("squeeze_on"), row.get("squeezeOn")),
            "squeezeRelease": _first_float(row.get("squeeze_release"), row.get("squeezeRelease")),
            "squeezeMomentum": _first_float(row.get("squeeze_momentum"), row.get("squeezeMomentum")),
            "obvTemperature60": _first_float(row.get("obv_temperature_60"), row.get("obvTemperature60")),
            "adaptiveRsiMidline50": _first_float(row.get("adaptive_rsi_midline_50"), row.get("adaptiveRsiMidline50")),
            "adaptiveRsiUpper50": _first_float(row.get("adaptive_rsi_upper_50"), row.get("adaptiveRsiUpper50")),
            "adaptiveRsiLower50": _first_float(row.get("adaptive_rsi_lower_50"), row.get("adaptiveRsiLower50")),
            "adaptiveRsiOverbought": _first_float(row.get("adaptive_rsi_overbought"), row.get("adaptiveRsiOverbought")),
            "adaptiveRsiOversold": _first_float(row.get("adaptive_rsi_oversold"), row.get("adaptiveRsiOversold")),
        },
        "riskFlags": list(dict.fromkeys(str(flag) for flag in risk_flags if flag)),
        "reasons": [],
        "seedComponents": {
            **seeds,
        },
        "rawScore": raw_score,
        "alphaAdjustment": alpha_adjustment or 0,
        "finalScore": final_score,
        "formula": "score_v2_total + alphaAdjustment",
        "alphaReason": alpha_reason,
        "upstreamEnsembleContract": row.get("upstream_ensemble_contract"),
    }
    if isinstance(row.get("fundamental_quality"), dict):
        payload["fundamentalQuality"] = row["fundamental_quality"]
    if isinstance(row.get("chip_evidence"), dict):
        payload["chipEvidence"] = row["chip_evidence"]
    if isinstance(row.get("ml_edge_policy"), dict):
        payload["mlEdgePolicy"] = row["ml_edge_policy"]
    if isinstance(row.get("ml_advisory"), dict):
        payload["mlAdvisory"] = row["ml_advisory"]
    return payload


def _sum_chip_cash_billion(chips: list[dict], prices: list[dict], field: str) -> float:
    """Convert chip share counts to TWD billions using same-day close."""
    if not chips:
        return 0.0
    price_by_date = {p.get("date"): float(p.get("close") or 0.0) for p in prices if p.get("date")}
    fallback_close = 0.0
    for p in reversed(prices):
        close = float(p.get("close") or 0.0)
        if close > 0:
            fallback_close = close
            break
    total = 0.0
    for c in chips:
        close = price_by_date.get(c.get("date")) or fallback_close
        if close <= 0:
            continue
        total += float(c.get(field) or 0.0) * close / 1e8
    return round(total, 6)


def _broker_estimated_amount_twd(amount: Any, shares: Any, close: float, source: Any = None) -> float:
    try:
        amount_value = float(amount) if amount is not None else None
    except (TypeError, ValueError):
        amount_value = None
    try:
        share_value = float(shares or 0.0)
    except (TypeError, ValueError):
        share_value = 0.0
    source_text = str(source or "")
    listed_broker_lots = "finlab.broker_transactions" in source_text and "rotc" not in source_text
    unit_multiplier = 1000.0 if listed_broker_lots else 1.0
    fallback = share_value * close * unit_multiplier if close > 0 else 0.0
    if amount_value is None or not math.isfinite(amount_value):
        return fallback
    nominal_lot_amount = abs(share_value * close)
    if listed_broker_lots and nominal_lot_amount > 0:
        ratio = abs(amount_value) / nominal_lot_amount
        if 0.2 <= ratio <= 5:
            return amount_value * 1000.0
    return amount_value


def _sum_broker_cash_billion(chips: list[dict], prices: list[dict]) -> float:
    """Prefer FinLab estimated broker amount, fallback to broker shares * close."""
    if not chips:
        return 0.0
    total_amount = 0.0
    price_by_date = {p.get("date"): float(p.get("close") or 0.0) for p in prices if p.get("date")}
    fallback_close = 0.0
    for p in reversed(prices):
        close = float(p.get("close") or 0.0)
        if close > 0:
            fallback_close = close
            break
    for c in chips:
        if c.get("broker_estimated_amount") is None and c.get("broker_net_shares") is None:
            continue
        close = price_by_date.get(c.get("date")) or fallback_close
        total_amount += _broker_estimated_amount_twd(
            c.get("broker_estimated_amount"),
            c.get("broker_net_shares"),
            close,
            c.get("chip_source") or c.get("source"),
        )
    return round(total_amount / 1e8, 6)


def _sum_numeric(chips: list[dict], field: str) -> float:
    return round(sum(float(c.get(field) or 0.0) for c in chips), 6)


def _latest_broker_chip(chips: list[dict]) -> dict:
    for c in reversed(chips):
        if c.get("broker_net_shares") is not None or c.get("broker_estimated_amount") is not None:
            return c
    return {}


def _broker_chip_seed40(
    *,
    broker_net_amount_5d_billion: float,
    broker_count_latest: Any = None,
    concentration_latest: Any = None,
) -> float:
    amount = float(broker_net_amount_5d_billion or 0.0) * 1e8
    if amount > 0:
        amount_score = max(4.0, min(18.0, math.log10(1 + abs(amount) / 1_000_000) * 4.5))
        intensity_score = max(0.0, min(14.0, float(broker_net_amount_5d_billion or 0.0) * 80.0))
        broker_count = _float_or_none(broker_count_latest)
        breadth_score = 3.0 if broker_count is None else max(1.0, min(6.0, math.log2(max(1.0, broker_count)) * 1.2))
        concentration = _float_or_none(concentration_latest)
        concentration_penalty = 0.0
        if concentration is not None:
            if concentration > 0.85:
                concentration_penalty = 5.0
            elif concentration > 0.65:
                concentration_penalty = 3.0
        score = amount_score + intensity_score + breadth_score - concentration_penalty
    elif amount > -1_000_000:
        score = 2.0
    else:
        sell_pressure = max(2.0, min(10.0, math.log10(1 + abs(amount) / 1_000_000) * 2.5))
        score = max(0.0, 6.0 - sell_pressure)
    return _round1(max(0.0, min(40.0, score)))


def _canonical_chip_evidence_status(
    *,
    broker_rows: int,
    broker_net_amount_5d_billion: float,
    broker_seed40: float,
) -> tuple[str, str]:
    if broker_rows <= 0:
        return "missing", "broker_missing_or_not_materialized"
    if broker_net_amount_5d_billion > 0 and broker_seed40 > 0:
        return "present_bullish", "materialized_bullish_broker_chip_evidence"
    if broker_net_amount_5d_billion < 0:
        return "present_bearish", "materialized_bearish_broker_chip_evidence"
    return "present_neutral", "materialized_neutral_broker_chip_evidence"


def _format_abs_cash_billion(value: float) -> str:
    abs_value = abs(value)
    if 0 < abs_value < 0.01:
        return f"TWD {abs_value * 100:.1f}m"
    return f"{abs_value:.2f}億"


def _float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _ema(values: list[float], span: int) -> list[float]:
    if not values:
        return []
    alpha = 2.0 / (span + 1.0)
    out = [values[0]]
    for value in values[1:]:
        out.append(value * alpha + out[-1] * (1.0 - alpha))
    return out


def _derive_technical_snapshot(payload: dict, rec: dict) -> dict[str, float | None]:
    """Return latest RSI/MACD/MA20 for recommendation text.

    The screener can emit research-only/emerging seeds before technical_indicators
    are materialized. In that case, derive the same snapshot from payload prices
    instead of treating missing fields as bearish.
    """
    indicators = _sorted_payload_rows(payload, "indicators") if payload else []
    latest_ind = indicators[-1] if indicators else {}
    prices = _sorted_payload_rows(payload, "prices") if payload else []
    closes = [
        float(p.get("close"))
        for p in prices
        if _float_or_none(p.get("close")) is not None
    ]

    ma20 = _float_or_none(latest_ind.get("ma20"))
    rsi14 = _float_or_none(latest_ind.get("rsi14"))
    macd_hist = _float_or_none(latest_ind.get("macdHist"))
    atr14 = _first_float(latest_ind.get("atr14"))
    plus_di14 = _first_float(latest_ind.get("plusDi14"), latest_ind.get("plus_di14"))
    minus_di14 = _first_float(latest_ind.get("minusDi14"), latest_ind.get("minus_di14"))
    adx14 = _first_float(latest_ind.get("adx14"))
    parabolic_sar = _first_float(latest_ind.get("parabolicSar"), latest_ind.get("parabolic_sar"))
    cci20 = _first_float(latest_ind.get("cci20"))
    volume_weighted_rsi14 = _first_float(latest_ind.get("volumeWeightedRsi14"), latest_ind.get("volume_weighted_rsi14"))
    volume_momentum_divergence = _first_float(
        latest_ind.get("volumeMomentumDivergence132710"),
        latest_ind.get("volume_momentum_divergence_13_27_10"),
    )
    squeeze_on = _first_float(latest_ind.get("squeezeOn"), latest_ind.get("squeeze_on"))
    squeeze_release = _first_float(latest_ind.get("squeezeRelease"), latest_ind.get("squeeze_release"))
    squeeze_momentum = _first_float(latest_ind.get("squeezeMomentum"), latest_ind.get("squeeze_momentum"))
    obv_temperature_60 = _first_float(latest_ind.get("obvTemperature60"), latest_ind.get("obv_temperature_60"))
    adaptive_rsi_midline_50 = _first_float(latest_ind.get("adaptiveRsiMidline50"), latest_ind.get("adaptive_rsi_midline_50"))
    adaptive_rsi_upper_50 = _first_float(latest_ind.get("adaptiveRsiUpper50"), latest_ind.get("adaptive_rsi_upper_50"))
    adaptive_rsi_lower_50 = _first_float(latest_ind.get("adaptiveRsiLower50"), latest_ind.get("adaptive_rsi_lower_50"))
    adaptive_rsi_overbought = _first_float(latest_ind.get("adaptiveRsiOverbought"), latest_ind.get("adaptive_rsi_overbought"))
    adaptive_rsi_oversold = _first_float(latest_ind.get("adaptiveRsiOversold"), latest_ind.get("adaptive_rsi_oversold"))

    if ma20 is None and len(closes) >= 20:
        ma20 = sum(closes[-20:]) / 20.0

    if rsi14 is None and len(closes) >= 15:
        gains = 0.0
        losses = 0.0
        for i in range(len(closes) - 14, len(closes)):
            delta = closes[i] - closes[i - 1]
            if delta > 0:
                gains += delta
            else:
                losses -= delta
        avg_gain = gains / 14.0
        avg_loss = losses / 14.0
        rsi14 = 100.0 if avg_loss == 0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)

    if macd_hist is None and len(closes) >= 35:
        from services.technical_signal_math import macd_histogram_last
        macd_hist = macd_histogram_last(closes)

    return {
        "ma20": ma20,
        "rsi14": rsi14 if rsi14 is not None else _float_or_none(rec.get("rsi14")),
        "macd_hist": macd_hist if macd_hist is not None else _float_or_none(rec.get("macd_hist")),
        "atr14": atr14,
        "plus_di14": plus_di14,
        "minus_di14": minus_di14,
        "adx14": adx14,
        "parabolic_sar": parabolic_sar,
        "cci20": cci20,
        "volume_weighted_rsi14": volume_weighted_rsi14,
        "volume_momentum_divergence_13_27_10": volume_momentum_divergence,
        "squeeze_on": squeeze_on,
        "squeeze_release": squeeze_release,
        "squeeze_momentum": squeeze_momentum,
        "obv_temperature_60": obv_temperature_60,
        "adaptive_rsi_midline_50": adaptive_rsi_midline_50,
        "adaptive_rsi_upper_50": adaptive_rsi_upper_50,
        "adaptive_rsi_lower_50": adaptive_rsi_lower_50,
        "adaptive_rsi_overbought": adaptive_rsi_overbought,
        "adaptive_rsi_oversold": adaptive_rsi_oversold,
    }


def build_reason(s: dict) -> str:
    """Build fallback reason from canonical Score V2 payload."""
    payload = s.get("score_components")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except (json.JSONDecodeError, TypeError):
            payload = None
    if not (isinstance(payload, dict) and payload.get("version") == SCORE_V2_VERSION):
        return "Score V2 missing: canonical score_components unavailable"
    components = _score_v2_components_from_row({"score_components": payload})
    final_score = _clamp_score(payload.get("finalScore", payload.get("total")), 100)
    total = _clamp_score(payload.get("total"), 100)
    alpha = _round1(_score_number(payload.get("alphaAdjustment"), final_score - total))

    market_segment = str(s.get("market_segment") or "").upper()
    broker_rows = int(s.get("broker_rows") or 0)
    broker_cash_5d = _score_number(s.get("broker_net_amount_5d"))
    if market_segment == "EMERGING" and broker_rows > 0:
        chip_context = (
            f"興櫃券商分點 5d {_format_abs_cash_billion(broker_cash_5d)}"
            f", 分點數={s.get('broker_count_latest', 'N/A')}"
        )
    elif market_segment == "EMERGING":
        chip_context = "emerging broker flow evidence unavailable"
    else:
        net_amount = _score_number(s.get("foreign_net_5d")) + _score_number(s.get("trust_net_5d")) + _score_number(s.get("dealer_net_5d"))
        chip_context = f"上市櫃法人買賣超 5d {net_amount:.1f}億"

    technical_parts: list[str] = []
    rsi = _first_float(s.get("rsi14"))
    if rsi is not None:
        technical_parts.append(f"RSI {rsi:.0f}")
    macd_hist = _first_float(s.get("macd_hist"))
    if macd_hist is not None:
        technical_parts.append("MACD positive" if macd_hist > 0 else "MACD non-positive")
    adx = _first_float(s.get("adx14"))
    if adx is not None:
        plus_di = _first_float(s.get("plus_di14"))
        minus_di = _first_float(s.get("minus_di14"))
        direction = ""
        if plus_di is not None and minus_di is not None:
            direction = " bullish" if plus_di > minus_di else " bearish"
        technical_parts.append(f"ADX {adx:.0f}{direction}")
    technical_context = ", ".join(technical_parts) if technical_parts else "technical signals limited"
    ml_context = str(s.get("ml_vote_summary_text") or s.get("ml_vote_summary") or "ML evidence limited")

    return (
        f"Score V2 {final_score:.1f}/100 (base {total:.1f}, alpha {alpha:+.1f}): "
        f"ML Edge {components['mlEdge']:.1f}/25, "
        f"Chip Flow {components['chipFlow']:.1f}/25, "
        f"Technical {components['technicalStructure']:.1f}/25. "
        f"Chip Flow: {chip_context}; Technical: {technical_context}; ML Edge: {ml_context}"
    )


def build_watch_points(s: dict) -> list[str]:
    """Build concise risk watch points used when LLM reasons are unavailable."""
    points: list[str] = []
    rsi = float(s.get("rsi14") or 50.0)
    conf = float(s.get("ml_confidence") or 0.0)
    sig = _normalized_signal(s.get("_signal"))
    forecast_pct = float(s.get("ml_forecast_pct") or 0.0)

    if rsi > 80:
        points.append("RSI above 80; watch for overheated momentum.")
    elif rsi > 75:
        points.append("RSI above 75; confirm follow-through before adding risk.")
    if float(s.get("macd_hist") or 0.0) < 0 and float(s.get("current_price") or 0.0) > float(s.get("ma20") or 0.0):
        points.append("Price is above MA20 but MACD histogram is negative; momentum confirmation is weak.")
    adx = _float_or_none(s.get("adx14"))
    vmd = _float_or_none(s.get("volume_momentum_divergence_13_27_10"))
    if adx is not None and adx < 15:
        points.append("ADX below 15; trend strength is limited.")
    if vmd is not None and vmd < 0:
        points.append("Volume momentum divergence is negative; confirm demand before entry.")
    if float(s.get("foreign_net_5d") or 0.0) < 0:
        points.append("Foreign net flow is negative over 5d.")
    if float(s.get("trust_net_5d") or 0.0) < 0 < float(s.get("foreign_net_5d") or 0.0):
        points.append("Trust flow conflicts with foreign buying; chip confirmation is mixed.")
    market_segment = str(s.get("market_segment") or "").upper()
    broker_rows = int(s.get("broker_rows") or 0)
    if market_segment == "EMERGING" and broker_rows > 0:
        points.append("Emerging-market chip evidence uses FinLab broker flow; validate liquidity and broker concentration.")
    elif market_segment == "EMERGING" or int(s.get("chip_rows") or 0) == 0:
        points.append("Emerging-market chip evidence is limited; rely more on price, volume, and ML confirmation.")
    if _is_formal_buy_signal(sig) and forecast_pct < 0:
        points.append("BUY signal has a negative forecast; require stronger confirmation.")
    elif conf < 0.45:
        points.append("ML confidence is below 0.45; treat as low-conviction evidence.")
    elif sig == "HOLD":
        points.append("ML signal is HOLD; wait for stronger evidence before promotion.")
    if not points:
        points.append("No major risk flags detected; continue monitoring price, volume, and ML evidence.")
    return points


def _filtered_allocator_ev_diagnostic(row: dict[str, Any], eff_ml: dict[str, Any]) -> dict[str, Any]:
    fusion_payload = row.get("allocator_ev_fusion") if isinstance(row.get("allocator_ev_fusion"), dict) else None
    resolver = row.get("_allocator_edge_resolver") if isinstance(row.get("_allocator_edge_resolver"), dict) else None
    expected_payload = row.get("_expected_return_payload") if isinstance(row.get("_expected_return_payload"), dict) else None
    diagnostic: dict[str, Any] = {
        "status": "loaded" if fusion_payload and fusion_payload.get("status") == "loaded" else "not_evaluated",
        "reason": "ml_filter_preserved_non_buy",
        "diagnostic_role": "filtered_row_diagnostic_not_expected_return_owner",
        "sparse_decision_coverage": False,
        "decision_pool_reason": "ml_filter_preserved_non_buy",
        "filtered_signal": eff_ml.get("signal") or row.get("signal"),
        "filtered_signal_source": eff_ml.get("signal_source") or row.get("signal_source"),
        "filtered_confidence": eff_ml.get("confidence") or row.get("confidence"),
        "expected_return": row.get("promotion_expected_return"),
        "expected_return_source": row.get("promotion_expected_return_source"),
        "expected_return_owner": (resolver or {}).get("expected_return_owner"),
        "allocator_edge_resolver": resolver,
    }
    if fusion_payload:
        diagnostic.update({
            "fusion_status": fusion_payload.get("status"),
            "fusion_expected_return": fusion_payload.get("expected_return"),
            "fusion_expected_return_source": fusion_payload.get("expected_return_source"),
            "fusion_promotion_tier": fusion_payload.get("promotion_tier"),
            "fusion_primary_expected_return_allowed": fusion_payload.get("primary_expected_return_allowed"),
            "allocator_ev_fusion": fusion_payload,
        })
    elif expected_payload:
        diagnostic["expected_return_payload"] = expected_payload
    return {k: v for k, v in diagnostic.items() if v is not None}


def filter_and_score_recommendations(
    screener_recs: list[dict],
    predictions: dict[str, dict],   # symbol ??ml result from ml-service
    payloads: list[dict],            # PredictPayload as dict (for reason data)
    persona_opinions: dict | None = None,  # symbol ??{trust:{...}, retail:{...}}
    persona_weight: float = 1.0,   # 0 = disable, 1 = default, 0.5 = shadow mode
    regime_label: str | None = None,
    regime_surface: dict | None = None,
    alpha_policy: dict | None = None,
    fundamental_quality_by_symbol: dict[str, dict[str, Any]] | None = None,
    pit_sector_alpha_by_symbol: dict[str, dict[str, Any]] | None = None,
    run_date: str | None = None,
    include_filtered_diagnostics: bool = False,
) -> tuple[list[dict], int] | tuple[list[dict], int, dict[str, dict[str, Any]]]:
    """
    Returns (final_recs, sell_filtered_count).
    When include_filtered_diagnostics=True, also returns diagnostics for
    Invalid prediction rows after L4/S12/fusion materialization.

    For each screener_rec:
      1. Look up matching prediction
      2. Preserve ML direction as advisory; only reject unavailable evidence
      3. Compute ml_score, persona_score, total_score
      4. Build template reason / watchPoints
      5. Return updated row dict

    persona_score integration (Batch B):
      - Reads persona_opinions[symbol] ??{trust, retail}
      - compute_persona_score maps to [-20, +20] scalar
      - Multiplied by persona_weight (KV-driven dial for rollout safety)
      - Stored as Score V2 alphaAdjustment before finalScore is persisted
      - Opinion-less symbols contribute 0 (NEUTRAL default)
    """
    payload_by_sym = {p["symbol"]: p for p in payloads}
    # The relative liquidity ban's pool: the day's screener names the R33 rank pool scored (the
    # names L4 can buy), taken before any is filtered. Every name is judged against it.
    liquidity_pool = build_liquidity_pool(
        [payload_by_sym.get(rec["symbol"]) for rec in screener_recs
         if isinstance(predictions.get(rec["symbol"]), dict)
         and liquidity_pool_member(predictions[rec["symbol"]].get(R33_EVIDENCE_KEY))], signal_date=run_date)
    if screener_recs and not (liquidity_pool["pool_median_lots20"] or 0) > 0:
        # Fail-closed, not silent: every name is blocked (pool_median_unavailable) today.
        logger.warning("[Recommendation] liquidity ban: no pool median (scored pool %s of %s names, %s with lots20); "
                       "every buy is blocked", liquidity_pool["pool_size"], len(screener_recs),
                       liquidity_pool["pool_lots20_observed"])
    final: list[dict] = []
    filtered_diagnostics: dict[str, dict[str, Any]] = {}
    sell_count = 0

    # The promoted ensemble supplies advisory direction and prediction evidence.
    # L4 owns final selection; no legacy signal gate or alternate direction owner.

    # Lazy-import persona helpers so this module stays import-safe even if
    # persona_service has a downstream issue.
    _persona_helpers = None
    if persona_opinions and persona_weight != 0:
        try:
            from services.persona_service import (
                TrustOpinion, RetailOpinion, compute_persona_score,
            )
            _persona_helpers = (TrustOpinion, RetailOpinion, compute_persona_score)
        except Exception as e:
            logger.warning(f"[reco] persona helpers unavailable ({e}); disabling persona_score")
            _persona_helpers = None


    for rec in screener_recs:
        symbol = rec["symbol"]
        ml = predictions.get(symbol)
        eff_ml = _effective_prediction_view(ml)
        sig = (eff_ml.get("signal") or "").upper() or None

        # ML score reflects model evidence only; ranking/top-K promotion is
        # tracked in signal_source/reason but should not inflate ML votes.
        ml_score = calculate_ml_score(eff_ml, ml) if ml else 0.0
        ml_edge_policy = _ml_edge_policy_evidence(ml) if ml else None
        existing_score_components = _parse_score_components_payload(rec.get("score_components"))
        score_seed_inputs = _score_v2_seed_inputs_from_payload(existing_score_components, ml_score=ml_score)
        if score_seed_inputs is None:
            raise ValueError(f"Score V2 screener score_components required for {symbol}")

        # Persona score (Batch B: ?縑/?? augmentation)
        persona_score = 0.0
        persona_applied = None  # for downstream reason text
        if _persona_helpers is not None and persona_opinions:
            TrustOp, RetailOp, compute_score = _persona_helpers
            op = persona_opinions.get(symbol)
            if op:
                try:
                    trust = TrustOp(**op.get("trust", {})) if op.get("trust") else None
                    retail = RetailOp(**op.get("retail", {})) if op.get("retail") else None
                    if trust and retail:
                        persona_score = compute_score(trust, retail) * persona_weight
                        score_seed_inputs["personaAlphaSeed"] = persona_score
                        persona_applied = {
                            "trust_signal": trust.signal, "trust_strength": trust.strength,
                            "retail_signal": retail.signal, "retail_strength": retail.strength,
                        }
                except Exception as e:
                    logger.debug(f"[reco] persona_score failed for {symbol}: {e}")

        payload = payload_by_sym.get(symbol, {})
        raw_stock_meta = payload.get("stock_meta", {}) if payload else {}
        if not raw_stock_meta:
            raw_stock_meta = {
                "market_segment": rec.get("market_segment") or rec.get("market"),
                "recommendation_lane": rec.get("recommendation_lane"),
                "eligible_for_ml": rec.get("eligible_for_ml", True),
                "eligible_for_pending_buy": rec.get("eligible_for_pending_buy"),
            }
        stock_meta = _enrich_stock_meta_with_segment_policy(raw_stock_meta)
        recommendation_lane = stock_meta.get("recommendation_lane") or "tradable"
        market_segment = stock_meta.get("market_segment") or "UNKNOWN"
        eligible_for_pending_buy = is_explicitly_enabled(stock_meta.get("eligible_for_pending_buy"))
        env_for_stock = payload.get("market_env", {}) if payload else {}

        # Extract latest indicator values from payload. If the indicator table
        # is not ready for a research-only seed, derive from payload prices.
        technical = _derive_technical_snapshot(payload, rec)

        # Latest price from payload
        prices = _sorted_payload_rows(payload, "prices") if payload else []
        current_price = prices[-1]["close"] if prices else (rec.get("current_price"))

        # Foreign / trust net (5d sum from chips)
        chips = _sorted_payload_rows(payload, "chips") if payload else []
        recent_chips = chips[-5:]
        foreign_net_5d = _sum_chip_cash_billion(recent_chips, prices, "foreign_net")
        trust_net_5d = _sum_chip_cash_billion(recent_chips, prices, "trust_net")
        dealer_net_5d = _sum_chip_cash_billion(recent_chips, prices, "dealer_net")
        broker_net_amount_5d = _sum_broker_cash_billion(recent_chips, prices)
        broker_net_shares_5d = _sum_numeric(recent_chips, "broker_net_shares")
        latest_broker = _latest_broker_chip(recent_chips)
        broker_rows = sum(
            1 for chip in recent_chips
            if chip.get("broker_net_shares") is not None or chip.get("broker_estimated_amount") is not None
        )
        upstream_chip_evidence = (
            existing_score_components.get("chipEvidence")
            if isinstance(existing_score_components, dict)
            and isinstance(existing_score_components.get("chipEvidence"), dict)
            else None
        )
        chip_evidence = None
        if broker_rows > 0:
            broker_seed40 = _broker_chip_seed40(
                broker_net_amount_5d_billion=broker_net_amount_5d,
                broker_count_latest=latest_broker.get("broker_count"),
                concentration_latest=latest_broker.get("broker_concentration"),
            )
            broker_evidence_status, evidence_status = _canonical_chip_evidence_status(
                broker_rows=broker_rows,
                broker_net_amount_5d_billion=broker_net_amount_5d,
                broker_seed40=broker_seed40,
            )
            previous_chip_seed40 = float(score_seed_inputs["chipFlowSeed40"] or 0.0)
            chip_evidence = {
                "schema_version": "canonical_chip_evidence_v2",
                "evidence_status": evidence_status,
                "evidenceStatus": evidence_status,
                "brokerEvidenceStatus": broker_evidence_status,
                "scoring_policy": "screener_score_v2_seed_owner_evidence_only",
                "scoringPolicy": "screener_score_v2_seed_owner_evidence_only",
                "source": latest_broker.get("chip_source") or "finlab.rotc_broker_transactions",
                "source_date": latest_broker.get("date"),
                "sourceDate": latest_broker.get("date"),
                "brokerFlowUsed": True,
                "broker_net_amount_5d_billion": broker_net_amount_5d,
                "broker_net_shares_5d": broker_net_shares_5d,
                "broker_count_latest": latest_broker.get("broker_count"),
                "concentration_latest": latest_broker.get("broker_concentration"),
                "broker_chip_seed40": broker_seed40,
                "previous_chip_seed40": previous_chip_seed40,
                "chip_seed_override_applied": False,
                "as_of_date": latest_broker.get("as_of_date"),
            }
        else:
            chip_evidence = {
                "schema_version": "canonical_chip_evidence_v2",
                "evidence_status": "broker_missing_or_not_materialized",
                "evidenceStatus": "broker_missing_or_not_materialized",
                "brokerEvidenceStatus": "missing",
                "scoring_policy": "existing_screener_chip_seed_only",
                "scoringPolicy": "existing_screener_chip_seed_only",
                "brokerFlowUsed": False,
            }
        if upstream_chip_evidence is not None:
            chip_evidence = upstream_chip_evidence

        total_score = _compute_seed_total_score(score_seed_inputs)

        # ML model votes from prediction
        ml_models_total = 0
        ml_models_up = 0
        ml_models_down = 0
        if ml:
            models = ml.get("models")
            # ml-service can return models as dict {name: {...}} or list [{name, ...}]
            iterable = []
            if isinstance(models, dict):
                iterable = models.values()
            elif isinstance(models, list):
                iterable = models
            for m in iterable:
                if isinstance(m, dict):
                    direction = m.get("direction") or ""
                    ml_models_total += 1
                    if direction == "up":
                        ml_models_up += 1
                    elif direction == "down":
                        ml_models_down += 1

        legacy_counts = {"total": ml_models_total, "up": ml_models_up, "down": ml_models_down}
        ml_vote_text = build_ml_vote_summary(
            ml,
            eff_ml,
            legacy_counts,
        )
        ml_vote_summary = build_ml_vote_summary_data(ml, legacy_counts)
        reason_data = {
            "foreign_consecutive": 0,  # TODO: compute consec from chips if needed
            "foreign_net_5d": foreign_net_5d,
            "trust_net_5d": trust_net_5d,
            "dealer_net_5d": dealer_net_5d,
            "broker_net_amount_5d": broker_net_amount_5d,
            "broker_net_shares_5d": broker_net_shares_5d,
            "broker_count_latest": latest_broker.get("broker_count"),
            "broker_concentration_latest": latest_broker.get("broker_concentration"),
            "broker_rows": broker_rows,
            "rsi14": technical.get("rsi14"),
            "macd_hist": technical.get("macd_hist"),
            "adx14": technical.get("adx14"),
            "cci20": technical.get("cci20"),
            "volume_weighted_rsi14": technical.get("volume_weighted_rsi14"),
            "volume_momentum_divergence_13_27_10": technical.get("volume_momentum_divergence_13_27_10"),
            "squeeze_on": technical.get("squeeze_on"),
            "squeeze_release": technical.get("squeeze_release"),
            "squeeze_momentum": technical.get("squeeze_momentum"),
            "obv_temperature_60": technical.get("obv_temperature_60"),
            "adaptive_rsi_midline_50": technical.get("adaptive_rsi_midline_50"),
            "adaptive_rsi_upper_50": technical.get("adaptive_rsi_upper_50"),
            "adaptive_rsi_lower_50": technical.get("adaptive_rsi_lower_50"),
            "adaptive_rsi_overbought": technical.get("adaptive_rsi_overbought"),
            "adaptive_rsi_oversold": technical.get("adaptive_rsi_oversold"),
            "current_price": current_price,
            "ma20": technical.get("ma20"),
            "_signal": eff_ml.get("signal"),
            "ml_confidence": eff_ml.get("confidence") or 0,
            "ml_forecast_pct": eff_ml.get("forecast_pct"),
            "ml_forecast_pct_source": eff_ml.get("forecast_pct_source"),
            "forecast_return_5bar": eff_ml.get("forecast_return_5bar"),
            "forecast_return_5bar_source": eff_ml.get("forecast_return_5bar_source"),
            "expected_return": eff_ml.get("expected_return"),
            "expected_return_source": eff_ml.get("expected_return_source"),
            "trade_expected_return_net_pct": eff_ml.get("trade_expected_return_net_pct"),
            "trade_expected_return_source": eff_ml.get("trade_expected_return_source"),
            "l4_alpha_ev": eff_ml.get("l4_alpha_ev"),
            "ml_models_total": ml_models_total,
            "ml_models_up": ml_models_up,
            "ml_models_down": ml_models_down,
            "ml_vote_summary": ml_vote_text,
            "chip_rows": len(chips),
            "market_segment": market_segment,
        }

        watch_points = build_watch_points(reason_data)
        if recommendation_lane == "emerging_watchlist" or not eligible_for_pending_buy:
            watch_points = [
                *watch_points,
                "research_only:emerging_not_for_auto_trade",
                f"market_segment:{market_segment}",
            ]

        row = {
            "date": rec["date"],
            "stock_id": rec.get("stock_id"),
            "symbol": symbol,
            "rec_id": rec.get("id"),
            "name": rec.get("name"),
            "sector": rec.get("sector"),
            "industry": rec.get("industry") or rec.get("sector"),
            "score_seed_inputs": score_seed_inputs,
            "chip_score": score_seed_inputs["chipFlowSeed40"],
            "tech_score": score_seed_inputs["technicalSeed30"],
            "momentum_score": score_seed_inputs["screenerMomentumSeed20"],
            "ml_score": score_seed_inputs["mlEdgeSeed30"],
            "ml_edge_policy": ml_edge_policy,
            "persona_score": persona_score,
            "persona_applied": persona_applied,  # None if no persona data
            "score": total_score,
            "signal": eff_ml.get("signal"),
            "signal_raw": eff_ml.get("signal_raw"),
            "signal_source": eff_ml.get("signal_source"),
            "confidence": eff_ml.get("confidence"),
            "ml_forecast_pct": eff_ml.get("forecast_pct"),
            "ml_forecast_pct_source": eff_ml.get("forecast_pct_source"),
            "forecast_return_5bar": eff_ml.get("forecast_return_5bar"),
            "forecast_return_5bar_source": eff_ml.get("forecast_return_5bar_source"),
            "expected_return": eff_ml.get("expected_return"),
            "expected_return_source": eff_ml.get("expected_return_source"),
            "expected_return_owner": eff_ml.get("expected_return_owner"),
            "trade_expected_return_net_pct": eff_ml.get("trade_expected_return_net_pct"),
            "trade_expected_return_source": eff_ml.get("trade_expected_return_source"),
            "l4_alpha_ev": eff_ml.get("l4_alpha_ev"),
            "dispersion_diagnostics": ml.get("dispersion_diagnostics") if isinstance(ml, dict) else None,
            "ml_vote_summary": ml_vote_summary,
            "ml_vote_summary_text": ml_vote_text,
            "current_price": current_price,
            "market_segment": market_segment,
            "recommendation_lane": recommendation_lane,
            "eligible_for_ml": bool(stock_meta.get("eligible_for_ml", True)),
            "eligible_for_pending_buy": eligible_for_pending_buy,
            "has_buy_signal": 1 if (eligible_for_pending_buy and _is_formal_buy_signal(sig)) else 0,
            "watch_points": watch_points,
            "foreign_net_5d": foreign_net_5d,
            "trust_net_5d": trust_net_5d,
            "chip_evidence": chip_evidence,
            "ma20": technical.get("ma20"),
            "rsi14": technical.get("rsi14"),
            "macd_hist": technical.get("macd_hist"),
            "atr14": technical.get("atr14"),
            "plus_di14": technical.get("plus_di14"),
            "minus_di14": technical.get("minus_di14"),
            "adx14": technical.get("adx14"),
            "parabolic_sar": technical.get("parabolic_sar"),
            "cci20": technical.get("cci20"),
            "volume_weighted_rsi14": technical.get("volume_weighted_rsi14"),
            "volume_momentum_divergence_13_27_10": technical.get("volume_momentum_divergence_13_27_10"),
            "squeeze_on": technical.get("squeeze_on"),
            "squeeze_release": technical.get("squeeze_release"),
            "squeeze_momentum": technical.get("squeeze_momentum"),
            "obv_temperature_60": technical.get("obv_temperature_60"),
            "adaptive_rsi_midline_50": technical.get("adaptive_rsi_midline_50"),
            "adaptive_rsi_upper_50": technical.get("adaptive_rsi_upper_50"),
            "adaptive_rsi_lower_50": technical.get("adaptive_rsi_lower_50"),
            "adaptive_rsi_overbought": technical.get("adaptive_rsi_overbought"),
            "adaptive_rsi_oversold": technical.get("adaptive_rsi_oversold"),
        }
        fundamental_quality = (fundamental_quality_by_symbol or {}).get(symbol)
        if isinstance(fundamental_quality, dict):
            row["fundamental_quality"] = fundamental_quality
        if existing_score_components:
            row["score_components"] = existing_score_components
        if regime_label:
            alpha_context = build_alpha_context(row, eff_ml, payload, regime_label, regime_surface=regime_surface,
                                                policy=alpha_policy, liquidity_pool=liquidity_pool)
            apply_alpha_context(row, ml, alpha_context)
        market_context = build_runtime_market_context(
            signal_date=str(rec.get("date") or run_date or "")[:10],
            market_env=payload.get("market_env") if isinstance(payload, dict) else None,
            regime_label=regime_label,
            regime_surface=regime_surface,
            market_segment=market_segment,
        )
        row["market_regime_context"] = market_context
        persisted_alpha_context = (
            dict(row.get("alpha_context"))
            if isinstance(row.get("alpha_context"), dict)
            else {}
        )
        persisted_alpha_context["market_regime_context"] = market_context
        sector_expert = (pit_sector_alpha_by_symbol or {}).get(symbol)
        if isinstance(sector_expert, dict):
            # Late PIT evidence only; the L1.5 decision universe is already frozen.
            persisted_alpha_context["pit_sector_alpha_expert"] = sector_expert
            row["pit_sector_alpha_expert"] = sector_expert
        row["alpha_context"] = persisted_alpha_context
        ensemble_payload = (
            ml.get("ensemble_v2")
            if isinstance(ml, dict) and isinstance(ml.get("ensemble_v2"), dict)
            else {}
        )
        row["upstream_ensemble_contract"] = {
            key: ensemble_payload.get(key)
            for key in (
                "schema_version",
                "semantic_version",
                "input_contract_version",
                "artifact_versions",
                "model_set_signature",
                "contributing_models",
                "weights",
            )
        }
        row["upstream_ensemble_contract"]["expected_semantic_version"] = ENSEMBLE_V2_SEMANTIC_VERSION
        row["score_components"] = build_score_components(row, raw_score=total_score, alpha_policy=alpha_policy)
        row["score"] = row["score_components"]["finalScore"]
        l4_alpha_ev = materialize_l4_alpha_ev(row, prediction=ml, policy=alpha_policy)
        if isinstance(l4_alpha_ev, dict):
            row["l4_alpha_ev"] = l4_alpha_ev
            if isinstance(ml, dict):
                ml["l4_alpha_ev"] = l4_alpha_ev
                ev2 = ml.get("ensemble_v2") if isinstance(ml.get("ensemble_v2"), dict) else None
                if ev2 is not None:
                    ev2["l4_alpha_ev"] = l4_alpha_ev
        expected_return, expected_return_source = _row_expected_return_with_source(row, alpha_policy=alpha_policy)
        row["promotion_expected_return"] = expected_return
        row["promotion_expected_return_source"] = expected_return_source

        # Direction is advisory, including SELL and HOLD. Missing inference is
        # different from a valid abstaining forecast and remains fail-closed.
        if not ml or ml.get("error") or not sig:
            sell_count += 1
            if include_filtered_diagnostics:
                filtered_diagnostics[symbol] = {
                    **_filtered_allocator_ev_diagnostic(row, eff_ml),
                    "reason": "formal_ml_prediction_unavailable",
                    "decision_pool_reason": "formal_ml_prediction_unavailable",
                }
            continue
        row["ml_advisory"] = {
            "signal": (ml_edge_policy or {}).get("unqualified_signal") or sig,
            "qualified_signal": sig,
            "signal_status": (ml_edge_policy or {}).get("signal_status"),
            "role": "advisory_only",
            "final_decision_owner": "allocator_opb_policy",
        }
        row["has_buy_signal"] = 0
        row["score_components"]["mlAdvisory"] = row["ml_advisory"]

        row["reason"] = build_reason({**reason_data, **row})
        final.append(row)

    if include_filtered_diagnostics:
        return final, sell_count, filtered_diagnostics
    return final, sell_count


# ?????????????????????????????????????????????????????????????????????????????
# Hybrid Ranking promotion (port from dailyRecommendation.ts:639-697)
# ?????????????????????????????????????????????????????????????????????????????

def _signal_tier(sig: Optional[str]) -> float:
    s = _normalized_signal(sig)
    if not s:
        return 0.20
    if s == "STRONG_BUY":
        return 1.00
    if s == "BUY":
        return 0.70
    if s == "HOLD":
        return 0.35
    return 0.0


def _formal_ml_continuity_admission(
    row: dict,
    *,
    ml_edge: float,
    formal_ml_evidence: dict[str, Any],
) -> tuple[float, dict[str, Any]]:
    score_v2 = _score_v2_final_score_for_ranking(row)
    admission_value = 1.0
    return admission_value, {
        "schema_version": FORMAL_ML_CONTINUITY_ADMISSION_CONTRACT_VERSION,
        "allocation_utility_owner": "formal_ml_buy_admission",
        "allocation_utility_semantic": FORMAL_ML_CONTINUITY_ADMISSION_SEMANTIC,
        "allocation_utility": admission_value,
        "score_v2_final_score": round(score_v2, 6),
        "formal_ml_edge": round(ml_edge, 6),
        "formal_ml_signal": formal_ml_evidence.get("formal_ml_signal"),
        "active_family_count": formal_ml_evidence.get("active_family_count"),
        "admission_only_not_weight_magnitude": True,
        "handwritten_score_formula_used_for_weighting": False,
        "rank_or_topk_gate": False,
        "expected_return_owner": None,
        "expected_return_promotion_allowed": False,
        "can_submit_real_order": False,
        "policy": "formal_ml_direction_plus_risk_only_weighting_until_current_contract_l4_passes",
    }


def _formal_ml_buy_admission(row: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
    score_components = row.get("score_components")
    if isinstance(score_components, str):
        try:
            score_components = json.loads(score_components)
        except (TypeError, json.JSONDecodeError):
            score_components = {}
    if not isinstance(score_components, dict):
        score_components = {}
    ml_policy = score_components.get("mlEdgePolicy")
    if not isinstance(ml_policy, dict):
        ml_policy = row.get("ml_edge_policy") if isinstance(row.get("ml_edge_policy"), dict) else {}
    formal_signal = _normalized_signal(ml_policy.get("signal") or row.get("signal_raw") or row.get("signal"))
    family_evidence = score_components.get("coreFamilyEvidence")
    if not isinstance(family_evidence, dict):
        family_evidence = row.get("core_family_evidence") if isinstance(row.get("core_family_evidence"), dict) else {}
    try:
        active_family_count = int(family_evidence.get("active_family_count") or 0)
    except (TypeError, ValueError):
        active_family_count = 0
    family_contract_passed = (
        family_evidence.get("formal_model_contract_passed") is True
        and family_evidence.get("evidence_status") == "sufficient_family_breadth"
        and active_family_count >= 2
    )
    qualifications = ml_policy.get("qualifications") if isinstance(ml_policy.get("qualifications"), dict) else {}
    directional = qualifications.get("directional") if isinstance(qualifications.get("directional"), dict) else {}
    bundle_signal = len(str(ml_policy.get("artifact_checksum") or "")) == 64
    direction_qualified = (
        formal_signal in (directional.get("allowed_signals") or [])
        if bundle_signal or qualifications else ml_policy.get("signal_status") != "policy_blocked"
    )
    allowed = _is_formal_buy_signal(formal_signal) and family_contract_passed and direction_qualified
    return allowed, {
        "schema_version": "formal-ml-continuity-admission-v1",
        "direction_owner": "formal_ml_signal",
        "formal_signal": formal_signal or None,
        "formal_buy_signal": _is_formal_buy_signal(formal_signal),
        "formal_model_contract_passed": family_evidence.get("formal_model_contract_passed") is True,
        "family_evidence_status": family_evidence.get("evidence_status"),
        "active_family_count": active_family_count,
        "minimum_active_family_count": 2,
        "admission_allowed": allowed,
        "direction_qualified": direction_qualified,
        "signal_status": ml_policy.get("signal_status"),
        "signal_blockers": ml_policy.get("signal_blockers") or [],
        "allocator_role": "weight_only_not_direction_owner",
    }


def _risk_overlay_blocks_allocation(row: dict[str, Any]) -> bool:
    context = row.get("alpha_context")
    if not isinstance(context, dict):
        return False
    overlay = context.get("risk_overlay")
    return isinstance(overlay, dict) and overlay.get("skip") is True


def _can_promote_ranking_candidate(row: dict, ranking_config: dict, alpha_policy: dict | None = None) -> bool:
    """L4 admits valid evidence and tradable rows, never an ML BUY grant."""
    lane = row.get("recommendation_lane") or "tradable"
    if not is_explicitly_enabled(row.get("eligible_for_pending_buy")) or lane != "tradable":
        row["promotion_blocked_reason"] = "research_only_or_not_tradable"
        return False
    if _risk_overlay_blocks_allocation(row):
        row["promotion_blocked_reason"] = "risk_overlay_skip"
        return False
    components = _parse_score_components_payload(row.get("score_components")) or {}
    family = components.get("coreFamilyEvidence") or row.get("core_family_evidence") or {}
    # Upstream artifact/NAV authority owns model efficacy. Rechecking offline
    # ranking here would veto valid NAV adoption and shadow comparisons again.
    if (family.get("formal_model_contract_passed") is not True
            or family.get("evidence_status") != "sufficient_family_breadth"
            or (_finite_float_or_none(family.get("active_family_count")) or 0) < 2):
        row["promotion_blocked_reason"] = "formal_ml_evidence_not_qualified"
        return False
    expected_return, source = _row_expected_return_with_source(row, alpha_policy=alpha_policy)
    row["promotion_expected_return"] = expected_return
    row["promotion_expected_return_source"] = source
    # No binary ML BUY / inverse-volatility fallback when the L4 owner abstains.
    if _expected_return_source_missing(source):
        row["promotion_blocked_reason"] = "validated_l4_expected_return_unavailable"
        return False
    min_expected_return = max(0.0, float(ranking_config.get("promoteMinForecastPct", 0.0)))
    if expected_return < min_expected_return:
        row["promotion_blocked_reason"] = "negative_or_below_min_forecast"
        row["promotion_blocked_expected_return"] = expected_return
        row["promotion_blocked_min_expected_return"] = min_expected_return
        return False
    row.pop("promotion_blocked_reason", None)
    row.pop("_selection_allocation_utility", None)
    return True


def build_return_history_from_payloads(payloads: list[dict], *, lookback: int) -> dict[str, list[float]]:
    """Build split/dividend-adjusted return history for allocator risk estimates."""
    if lookback is None or isinstance(lookback, bool):
        raise ValueError("allocator_return_history_lookback_required")
    history: dict[str, list[float]] = {}
    safe_lookback = max(2, min(int(lookback), 504))
    for payload in payloads or []:
        symbol = str(payload.get("symbol") or payload.get("stock_id") or "").strip()
        if not symbol:
            continue
        prices = _sorted_payload_rows(payload, "prices")[-(safe_lookback + 1):]
        closes: list[float] = []
        for row in prices:
            close = _float_or_none(row.get("adj_close"))
            if close is not None and close > 0:
                closes.append(close)
        if len(closes) != len(prices):
            continue
        returns: list[float] = []
        for idx in range(1, len(closes)):
            prev = closes[idx - 1]
            cur = closes[idx]
            if prev > 0:
                value = cur / prev - 1.0
                if math.isfinite(value):
                    returns.append(round(value, 8))
        if returns:
            history[symbol] = returns
    return history


def _l2_timesfm_sidecar_from_prediction(prediction: dict | None) -> dict[str, Any] | None:
    pred = prediction if isinstance(prediction, dict) else {}
    stock_meta = pred.get("stock_meta") if isinstance(pred.get("stock_meta"), dict) else {}
    candidates = [
        stock_meta.get("timesfm_l175_sidecar"),
        stock_meta.get("timesfm_l2_sidecar"),
        pred.get("timesfm_sidecar"),
    ]
    for candidate in candidates:
        if isinstance(candidate, dict) and candidate:
            return {**candidate, "layer": "L2"}
    return None


def _l2_timesfm_evidence_from_sidecar(sidecar: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(sidecar, dict) or not sidecar:
        return None
    features = sidecar.get("features") if isinstance(sidecar.get("features"), dict) else {}
    return {
        "schema_version": "l2_timesfm_enrichment_evidence_v1",
        "source": "timesfm_l2_sidecar",
        "stage": "L2",
        "selection_role": "feature_enrichment_not_gate",
        "final_recommendation_gate": False,
        "l3_formal_inference_selected": True,
        "direct_alpha_blocked": bool(sidecar.get("direct_alpha_blocked", True)),
        "sidecar_schema_version": sidecar.get("schema_version"),
        "sidecar_layer": "L2",
        "role": sidecar.get("role") or "feature_sidecar",
        "eligible_for_l2_feature_enrichment": bool(sidecar.get("eligible_for_l2_feature_enrichment")),
        "l2_feature_input_active": bool(sidecar.get("l2_feature_input_active")),
        "l2_feature_input_blocked_reason": sidecar.get("l2_feature_input_blocked_reason"),
        "l2_feature_schema_version": sidecar.get("l2_feature_schema_version"),
        "l2_feature_names": sidecar.get("l2_feature_names") if isinstance(sidecar.get("l2_feature_names"), list) else [],
        "current_allowed_use": sidecar.get("current_allowed_use") if isinstance(sidecar.get("current_allowed_use"), list) else [],
        "populated_feature_count": sum(
            1 for value in features.values()
            if value is not None and value != ""
        ),
    }


def _l2_timesfm_missing_evidence(l2_summary: dict[str, Any] | None = None) -> dict[str, Any]:
    summary = l2_summary if isinstance(l2_summary, dict) else {}
    gate = summary.get("gate") if isinstance(summary.get("gate"), dict) else {}
    gate_reason = str(gate.get("reason") or summary.get("reason") or "missing_sidecar").strip()
    gate_status = str(gate.get("status") or summary.get("status") or "").strip() or None
    return {
        "schema_version": "l2_timesfm_enrichment_evidence_v1",
        "source": "timesfm_l2_sidecar",
        "stage": "L2",
        "selection_role": "feature_enrichment_not_gate",
        "final_recommendation_gate": False,
        "l3_formal_inference_selected": True,
        "direct_alpha_blocked": True,
        "evidence_status": "missing_sidecar",
        "l2_summary_status": summary.get("status"),
        "l2_gate_allowed": gate.get("allowed"),
        "l2_gate_reason": gate_reason,
        "l2_gate_status": gate_status,
    }


def apply_l2_timesfm_evidence(
    recommendations: list[dict],
    predictions: dict[str, dict],
    *,
    fallback_size: int | None = None,
    l2_summary: dict[str, Any] | None = None,
) -> list[dict]:
    """Attach Layer 2 TimesFM enrichment evidence without gating L3/L4 input."""
    _ = fallback_size
    enriched: list[dict] = []
    for row in recommendations:
        row = dict(row)
        pred = predictions.get(str(row.get("symbol") or "")) or {}
        sidecar = _l2_timesfm_sidecar_from_prediction(pred)
        evidence = _l2_timesfm_evidence_from_sidecar(sidecar)
        if evidence:
            row["l2_timesfm_evidence"] = evidence
            row["timesfm_sidecar"] = sidecar
            row["watch_points"] = [
                *(row.get("watch_points") if isinstance(row.get("watch_points"), list) else []),
                (
                    "l2_timesfm_evidence:"
                    f"active={bool(evidence.get('l2_feature_input_active'))}:"
                    f"features={evidence.get('populated_feature_count')}"
                ),
            ]
        else:
            evidence = _l2_timesfm_missing_evidence(l2_summary)
            gate_reason = str(evidence.get("l2_gate_reason") or "missing_sidecar")
            row["l2_timesfm_evidence"] = evidence
            row["watch_points"] = [
                *(row.get("watch_points") if isinstance(row.get("watch_points"), list) else []),
                f"l2_timesfm_evidence:missing_sidecar:{gate_reason}",
            ]
        enriched.append(row)
    return enriched


_CORE_FAMILY_MODEL_GROUPS: dict[str, tuple[str, ...]] = {
    "tree": ("XGBoost", "ExtraTrees", "LightGBM"),
    "tabular_neural": ("TabM",),
    "graph": ("GNN",),
    "learned_sequence": ("DLinear", "TimeXer", "PatchTST", "iTransformer"),
}
_DIRECT_ALPHA_BLOCKED_MODELS = {"TimesFM"}

_SEQUENCE_MODEL_SOURCE_KEYS: dict[str, str] = {
    "DLinear": "dlinear",
        "TimeXer": "timexer",
    "PatchTST": "patchtst",
    "iTransformer": "itransformer",
}


def _finite_rank_score(value: Any) -> float | None:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric):
        return None
    return max(0.0, min(1.0, numeric))


def _model_rank_score(prediction: dict, model_name: str) -> float | None:
    if model_name in _DIRECT_ALPHA_BLOCKED_MODELS:
        return None
    rank_scores = prediction.get("rank_scores")
    score = _finite_rank_score(rank_scores.get(model_name)) if isinstance(rank_scores, dict) else None
    if score is not None:
        return score
    if model_name == "GNN":
        gnn_payload = prediction.get("gnn") if isinstance(prediction.get("gnn"), dict) else {}
        return _finite_rank_score(gnn_payload.get("rank_score"))
    return None


def _positive_lifecycle_weights(prediction: dict) -> dict[str, float] | None:
    ev2 = prediction.get("ensemble_v2")
    if not isinstance(ev2, dict):
        return None
    weights = ev2.get("weights")
    if isinstance(weights, dict):
        out: dict[str, float] = {}
        for name, raw in weights.items():
            if str(name) in _DIRECT_ALPHA_BLOCKED_MODELS:
                continue
            try:
                value = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                out[str(name)] = value
        return out
    contributors = ev2.get("contributing_models")
    if isinstance(contributors, list):
        return {
            str(name): 1.0
            for name in contributors
            if str(name) and str(name) not in _DIRECT_ALPHA_BLOCKED_MODELS
        }
    return None


def build_core_family_evidence(
    prediction: dict | None,
    *,
    require_lifecycle_weights: bool = False,
) -> dict[str, Any]:
    """Layer 3 formal family evidence from lifecycle-positive production outputs."""
    pred = prediction if isinstance(prediction, dict) else {}
    lifecycle_weights = _positive_lifecycle_weights(pred)
    families: dict[str, dict[str, Any]] = {}
    active_families: list[str] = []
    family_scores: list[float] = []
    inactive_models: list[str] = []
    inactive_lifecycle_models: list[str] = []
    duplicate_groups_all: dict[str, list[list[str]]] = {}
    effective_model_vote_count = 0

    for family_name, model_names in _CORE_FAMILY_MODEL_GROUPS.items():
        model_scores: dict[str, float] = {}
        score_buckets: dict[float, dict[str, Any]] = {}
        for model_name in model_names:
            lifecycle_weight = lifecycle_weights.get(model_name) if lifecycle_weights is not None else None
            if require_lifecycle_weights and lifecycle_weights is None:
                inactive_lifecycle_models.append(model_name)
                continue
            if lifecycle_weights is not None and lifecycle_weight is None:
                inactive_lifecycle_models.append(model_name)
                continue
            score = _model_rank_score(pred, model_name)
            if score is not None:
                model_scores[model_name] = round(score, 6)
                weight = float(lifecycle_weight if lifecycle_weight is not None else 1.0)
                bucket_key = round(float(score), 6)
                bucket = score_buckets.setdefault(bucket_key, {"score": float(score), "weight": 0.0, "models": []})
                bucket["weight"] = max(float(bucket["weight"]), weight)
                bucket["models"].append(model_name)
            else:
                inactive_models.append(model_name)
        if model_scores:
            weighted_sum = sum(float(row["score"]) * float(row["weight"]) for row in score_buckets.values())
            weight_sum = sum(float(row["weight"]) for row in score_buckets.values())
            family_score = weighted_sum / weight_sum if weight_sum > 0 else sum(model_scores.values()) / len(model_scores)
            duplicate_groups = [
                list(row["models"])
                for row in score_buckets.values()
                if len(row.get("models") or []) > 1
            ]
            if duplicate_groups:
                duplicate_groups_all[family_name] = duplicate_groups
            effective_count = len(score_buckets)
            effective_model_vote_count += effective_count
            score_values = list(model_scores.values())
            active_families.append(family_name)
            family_scores.append(family_score)
            families[family_name] = {
                "status": "active",
                "score": round(family_score, 6),
                "models": model_scores,
                "model_count": len(model_scores),
                "effective_model_count": effective_count,
                "duplicate_model_groups": duplicate_groups,
                "duplicate_guard_applied": bool(duplicate_groups),
                "model_score_range": round(max(score_values) - min(score_values), 6) if score_values else 0.0,
                "lifecycle_weighted": lifecycle_weights is not None,
            }
        else:
            families[family_name] = {
                "status": (
                    "inactive_lifecycle_weight"
                    if lifecycle_weights is not None or require_lifecycle_weights
                    else "inactive_missing_artifact"
                ),
                "score": None,
                "models": {},
                "expected_models": list(model_names),
            }

    family_score = sum(family_scores) / len(family_scores) if family_scores else 0.0
    return {
        "schema_version": "core_family_evidence_v1",
        "evidence_source": "formal_core_family_evidence",
        "rank_source": "deprecated_formal_core_family_vote",
        "family_score": round(family_score, 6),
        "active_family_count": len(active_families),
        "active_families": active_families,
        "families": families,
        "effective_model_vote_count": effective_model_vote_count,
        "duplicate_model_groups": duplicate_groups_all,
        "inactive_formal_models": sorted(set(inactive_models)),
        "inactive_lifecycle_models": sorted(set(inactive_lifecycle_models)),
        "lifecycle_weight_source": (
            "ensemble_v2.weights"
            if lifecycle_weights is not None
            else "ensemble_v2_required_missing" if require_lifecycle_weights else "model_output_fallback"
        ),
    }


def build_core_family_vote(
    prediction: dict | None,
    *,
    require_lifecycle_weights: bool = False,
) -> dict[str, Any]:
    """Backward-compatible alias; new callers should use core family evidence."""
    return build_core_family_evidence(
        prediction,
        require_lifecycle_weights=require_lifecycle_weights,
    )


def _merge_core_family_evidence(row: dict, evidence: dict[str, Any]) -> None:
    row["core_family_evidence"] = evidence
    row["core_family_vote"] = evidence
    row["watch_points"] = [
        *(row.get("watch_points") if isinstance(row.get("watch_points"), list) else []),
        (
            "core_family_evidence:"
            f"families={evidence.get('active_family_count')}:"
            f"score={evidence.get('family_score')}"
        ),
    ]

    summary = row.get("ml_vote_summary")
    if isinstance(summary, str):
        try:
            summary = json.loads(summary)
        except json.JSONDecodeError:
            summary = {"text": row.get("ml_vote_summary")}
    if not isinstance(summary, dict):
        summary = {}
    evidence_summary = {
        "schema_version": evidence.get("schema_version"),
        "family_score": evidence.get("family_score"),
        "active_family_count": evidence.get("active_family_count"),
        "active_families": evidence.get("active_families"),
        "effective_model_vote_count": evidence.get("effective_model_vote_count"),
        "duplicate_model_groups": evidence.get("duplicate_model_groups"),
        "inactive_formal_models": evidence.get("inactive_formal_models"),
        "selection_role": "evidence_only_not_capacity_gate",
    }
    summary["coreFamilyEvidence"] = evidence_summary
    summary["coreFamilyVote"] = evidence_summary
    row["ml_vote_summary"] = summary

    components = row.get("score_components")
    if isinstance(components, str):
        components = _parse_score_components_payload(components) or {"raw": row.get("score_components")}
    if isinstance(components, dict):
        components["coreFamilyEvidence"] = evidence
        components["coreFamilyVote"] = evidence
        row["score_components"] = components


def apply_core_family_evidence(
    recommendations: list[dict],
    predictions: dict[str, dict],
    *,
    target_size: int | None = None,
    min_active_families: int = 2,
    strict: bool = True,
    require_lifecycle_weights: bool = False,
    require_complete_active_models: bool = False,
) -> list[dict]:
    """Attach Layer 3 family evidence without ranking or truncating the candidate pool."""
    if not recommendations:
        return []

    enriched: list[dict] = []
    insufficient: list[str] = []
    for row in recommendations:
        symbol = str(row.get("symbol") or "")
        pred = predictions.get(symbol) if isinstance(predictions, dict) else None
        evidence = build_core_family_evidence(pred, require_lifecycle_weights=require_lifecycle_weights)
        formal_contract = build_formal_model_input_contract(pred)
        available_models = set(formal_contract["available_models"])
        missing_active_models = list(formal_contract["missing_models"])
        missing_core_models = list(formal_contract.get("missing_core_models") or [])
        missing_optional_models = list(formal_contract.get("missing_optional_models") or [])
        ensemble_available = isinstance((pred or {}).get("ensemble_v2"), dict) and bool((pred or {}).get("ensemble_v2"))
        formal_contract_passed = bool(formal_contract["complete"] and ensemble_available)
        evidence["active_model_contract"] = formal_contract["active_models"]
        evidence["available_active_models"] = sorted(set(formal_contract["active_models"]) & available_models)
        evidence["missing_active_models"] = missing_active_models
        evidence["missing_core_models"] = missing_core_models
        evidence["missing_optional_models"] = missing_optional_models
        evidence["model_availability"] = formal_contract.get("model_availability") or {}
        evidence["formal_model_coverage_complete"] = bool(formal_contract["complete"])
        evidence["full_active8_coverage_complete"] = bool(formal_contract.get("full_active8_coverage"))
        evidence["formal_model_contract_passed"] = formal_contract_passed
        evidence["ensemble_v2_available"] = ensemble_available
        evidence["formal_model_contract_blockers"] = [
            *(["core_model_output_incomplete"] if missing_core_models else []),
            *(["ensemble_v2_missing"] if not ensemble_available else []),
            *[f"lineage:{value}" for value in (formal_contract.get("lineage_blockers") or [])],
        ]
        evidence["coverage_policy"] = formal_contract.get("coverage_policy")
        evidence["min_active_families"] = int(min_active_families)
        evidence["evidence_status"] = (
            "sufficient_family_breadth"
            if int(evidence.get("active_family_count") or 0) >= int(min_active_families)
            else "insufficient_family_breadth"
        )
        evidence["selection_role"] = "evidence_only_not_capacity_gate"
        if isinstance(pred, dict):
            pred["core_family_evidence"] = evidence
            pred["core_family_vote"] = evidence
        if int(evidence.get("active_family_count") or 0) < min_active_families:
            insufficient.append(symbol)
        enriched_row = {**row, "core_family_evidence": evidence, "core_family_vote": evidence}
        _merge_core_family_evidence(enriched_row, evidence)
        if strict and require_complete_active_models and not formal_contract_passed:
            continue
        enriched.append(enriched_row)

    if strict and insufficient and len(insufficient) == len(recommendations):
        logger.warning(
            "core_family_evidence_all_insufficient: %s/%s rows lack production family breadth",
            len(insufficient),
            len(recommendations),
        )
    return enriched


def apply_core_family_rank(
    recommendations: list[dict],
    predictions: dict[str, dict],
    *,
    target_size: int | None = None,
    min_active_families: int = 2,
    strict: bool = True,
    require_lifecycle_weights: bool = False,
) -> list[dict]:
    """Deprecated alias for apply_core_family_evidence; no rank/capacity cutoff."""
    return apply_core_family_evidence(
        recommendations,
        predictions,
        target_size=target_size,
        min_active_families=min_active_families,
        strict=strict,
        require_lifecycle_weights=require_lifecycle_weights,
    )


def _allocation_method(policy: dict) -> str:
    allocation = policy.get("allocation") if isinstance(policy, dict) else {}
    value = (allocation or {}).get("engine") or (allocation or {}).get("method") or ""
    return str(value or "").strip()


def _is_sparse_potential_buy_evidence(evidence: dict[str, Any]) -> bool:
    if evidence.get("selection_reason") != POTENTIAL_BUY_SELECTION_REASON:
        return False
    if evidence.get("eligible_for_sparse") is not True:
        return False
    if evidence.get("positive_expected_edge") is not True:
        return False
    try:
        expected_return = float(evidence.get("expected_return") or 0.0)
        single_name_weight = float(evidence.get("single_name_weight") or 0.0)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(expected_return) or expected_return < POTENTIAL_BUY_MIN_EXPECTED_RETURN:
        return False
    return math.isfinite(single_name_weight) and single_name_weight <= 0.0


def _observational_potential_buy_evidence(
    row: dict[str, Any],
    allocation_evidence: dict[str, Any],
) -> dict[str, Any] | None:
    """Expose formal upstream BUY while Fusion is unavailable, without making it executable."""
    lane = str(row.get("recommendation_lane") or "tradable").strip().lower()
    if lane != "tradable" or not is_explicitly_enabled(row.get("eligible_for_pending_buy")):
        return None
    formal_ml_allowed, formal_ml_evidence = _formal_ml_buy_admission(row)
    if not formal_ml_allowed:
        return None
    formal_signal = str(formal_ml_evidence.get("formal_signal") or "")
    active_family_count = int(formal_ml_evidence.get("active_family_count") or 0)
    if (
        allocation_evidence.get("eligible_for_sparse") is True
        and allocation_evidence.get("allocation_utility_owner") == "formal_ml_buy_admission"
    ):
        return None
    resolver = allocation_evidence.get("allocator_edge_resolver")
    if not isinstance(resolver, dict) or resolver.get("expected_return_owner") != "risk_abstention":
        return None
    abstention_reason = str(
        resolver.get("abstention_reason")
        or allocation_evidence.get("expected_return_source")
        or ""
    ).strip()
    missing_canonical_l4 = (
        abstention_reason in {
            "allocator_ev_fusion_primary_required",
            "l4_alpha_ev_missing_no_expected_return",
            "allocator_ev_fusion_required",
            "allocator_ev_fusion_missing",
        }
        or _expected_return_source_missing(abstention_reason)
    )
    if not missing_canonical_l4:
        return None
    return {
        "selection_reason": OBSERVATIONAL_POTENTIAL_BUY_SELECTION_REASON,
        "potential_buy_policy": OBSERVATIONAL_POTENTIAL_BUY_POLICY,
        "potential_buy_reason": OBSERVATIONAL_POTENTIAL_BUY_SELECTION_REASON,
        "potential_buy_formal_signal": formal_signal,
        "potential_buy_active_family_count": active_family_count,
        "potential_buy_expected_return_state": "canonical_l4_unavailable",
        "potential_buy_executable": False,
        "potential_buy_execution_eligible": False,
        "eligible_for_sparse": False,
        "positive_expected_edge": False,
        "single_name_weight": 0.0,
    }

def _row_expected_return(row: dict, alpha_policy: dict | None = None) -> float:
    value, _source = _row_expected_return_with_source(row, alpha_policy=alpha_policy)
    return value


_MISSING_EXPECTED_RETURN_SOURCES = {
    "missing",
    "uncalibrated_rank_score",
    "missing_calibrated_forecast_pct",
    "no_positive_lifecycle_weight",
    "legacy_forecast_pct_not_trade_ev",
    "forecast_return_5bar_not_trade_ev",
    "calibrated_rank_bin_forecast_not_trade_ev",
    "calibrated_rank_tail_clamp_forecast_not_trade_ev",
    "market_heat_factor_overlay_not_expected_return",
    "missing_no_expected_return",
    "uncalibrated_rank_score_no_expected_return",
    "missing_calibrated_forecast_pct_no_expected_return",
    "no_positive_lifecycle_weight_no_expected_return",
    "missing_expected_return_no_allocation_edge",
    "l4_alpha_ev_missing_no_expected_return",
    "allocator_ev_fusion_primary_required",
    "allocator_ev_fusion_required",
    "allocator_ev_fusion_missing",
}


def _dict_payload(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _expected_return_source_missing(source: str) -> bool:
    normalized = str(source or "").strip()
    return (
        normalized in _MISSING_EXPECTED_RETURN_SOURCES
        or normalized.endswith("_no_expected_return")
        or normalized.endswith("_not_trade_ev")
        or normalized.endswith("_insufficient_samples")
        or normalized.endswith("_missing")
    )


def _canonical_expected_return_from_row(
    row: dict,
    *,
    alpha_policy: dict | None = None,
    market_heat_expected_return: float = 0.0,
) -> tuple[float | None, str, dict[str, Any] | None]:
    from services.paired_nav_intervention import counterfactual_ev
    hypothetical = counterfactual_ev(row)
    if hypothetical is not None:
        return hypothetical
    alpha_ev_value, alpha_ev_source, alpha_ev_payload = extract_l4_alpha_ev(row)
    if isinstance(alpha_ev_payload, dict):
        row["l4_alpha_ev"] = alpha_ev_payload
    fusion_payload = materialize_allocator_ev_fusion(
        row,
        l4_value=alpha_ev_value,
        l4_source=alpha_ev_source,
        l4_payload=alpha_ev_payload,
        market_heat_expected_return=market_heat_expected_return,
        policy=alpha_policy,
    )
    if isinstance(fusion_payload, dict):
        row["allocator_ev_fusion"] = fusion_payload
        status = str(fusion_payload.get("status") or "").strip().lower()
        value = _float_or_none(fusion_payload.get("expected_return"))
        primary_allowed = fusion_payload.get("primary_expected_return_allowed") is True
        if status == "loaded" and value is not None and primary_allowed:
            return value, str(fusion_payload.get("expected_return_source") or "allocator_ev_fusion"), fusion_payload

    artifact_blockers = list(fusion_payload.get("blockers") or []) if isinstance(fusion_payload, dict) else ["production_primary_artifact_missing"]
    if alpha_ev_value is None:
        fallback_payload = dict(fusion_payload) if isinstance(fusion_payload, dict) else {}
        fallback_payload.update({
            "status": fallback_payload.get("status") or "missing",
            "overlay_status": "unavailable",
            "overlay_candidate_artifact_contract_version": fallback_payload.get("artifact_contract_version"),
            "artifact_contract_version": ALLOCATOR_EV_ARTIFACT_CONTRACT_VERSION,
            "feature_semantic_version": ALLOCATOR_EV_FEATURE_SEMANTIC_VERSION,
            "expected_return_semantic": ALLOCATOR_EV_EXPECTED_RETURN_SEMANTIC,
            "expected_return_owner": "risk_abstention",
            "expected_return": None,
            "expected_return_mean": None,
            "expected_return_source": alpha_ev_source or "l4_alpha_ev_missing",
            "selection_feature_owner": "l4_alpha_ev",
            "base_expected_return_owner": "l4_alpha_ev",
            "base_expected_return": None,
            "fusion_residual_adjustment": 0.0,
            "final_expected_return": None,
            "primary_expected_return_allowed": False,
            "fusion_adjustment_allowed": False,
            "l4_alpha_ev": alpha_ev_payload,
            "blockers": list(dict.fromkeys([*artifact_blockers, "l4_base_expected_return_missing"])),
        })
        row["allocator_ev_fusion"] = fallback_payload
        return None, str(fallback_payload["expected_return_source"]), fallback_payload

    fallback_payload = dict(fusion_payload) if isinstance(fusion_payload, dict) else {}
    fallback_payload.update({
        "status": "loaded",
        "overlay_status": "abstained",
        "overlay_candidate_model_version": fallback_payload.get("model_version"),
        "overlay_candidate_trained_until": fallback_payload.get("trained_until"),
        "model_version": (alpha_ev_payload or {}).get("model_version"),
        "trained_until": (alpha_ev_payload or {}).get("trained_until"),
        "feature_snapshot_version": (alpha_ev_payload or {}).get("feature_snapshot_version"),
        "overlay_candidate_artifact_contract_version": fallback_payload.get("artifact_contract_version"),
        "artifact_contract_version": L4_ARTIFACT_CONTRACT_VERSION,
        "feature_semantic_version": L4_FEATURE_SEMANTIC_VERSION,
        "expected_return_semantic": L4_EXPECTED_RETURN_SEMANTIC,
        "expected_return_owner": "l4_alpha_ev",
        "expected_return": round(alpha_ev_value, 10),
        "expected_return_mean": round(alpha_ev_value, 10),
        "expected_return_source": "l4_alpha_ev:validated_base_fusion_overlay_abstained",
        "selection_feature_owner": "l4_alpha_ev",
        "base_expected_return_owner": "l4_alpha_ev",
        "base_expected_return": round(alpha_ev_value, 10),
        "fusion_residual_adjustment": 0.0,
        "final_expected_return": round(alpha_ev_value, 10),
        "primary_expected_return_allowed": True,
        "fusion_adjustment_allowed": False,
        "l4_alpha_ev": alpha_ev_payload,
        "blockers": [],
        "overlay_blockers": artifact_blockers,
    })
    return alpha_ev_value, str(fallback_payload["expected_return_source"]), fallback_payload


def _expected_return_uncertainty_adjustment(row: dict, value: float) -> tuple[float, dict[str, Any] | None]:
    if value <= 0:
        return value, None
    diagnostics = row.get("dispersion_diagnostics")
    if not isinstance(diagnostics, dict):
        forecast_data = _dict_payload(row.get("forecast_data"))
        diagnostics = forecast_data.get("dispersion_diagnostics")
    if not isinstance(diagnostics, dict):
        return value, None

    multiplier = 1.0
    reasons: list[str] = []
    active_count = _float_or_none(diagnostics.get("active_weight_count"))
    weight_hhi = _float_or_none(diagnostics.get("weight_hhi"))
    merge_compression = _float_or_none(diagnostics.get("merge_compression"))
    raw_model_count = _float_or_none(diagnostics.get("raw_model_count"))
    if active_count is not None and active_count < 4:
        multiplier *= 0.85
        reasons.append("low_active_weight_count")
    if weight_hhi is not None and weight_hhi > 0.45:
        multiplier *= 0.90
        reasons.append("high_weight_concentration")
    if merge_compression is not None and merge_compression > 0.08:
        multiplier *= 0.90
        reasons.append("high_merge_compression")
    if raw_model_count is not None and raw_model_count < 4:
        multiplier *= 0.90
        reasons.append("low_raw_model_count")
    multiplier = max(0.65, min(1.0, multiplier))
    if not reasons or multiplier >= 0.999999:
        return value, None
    adjusted = round(value * multiplier, 10)
    evidence = {
        "schema_version": "expected-return-uncertainty-adjustment-v1",
        "source": "prediction_dispersion",
        "raw_expected_return": round(value, 10),
        "adjusted_expected_return": adjusted,
        "multiplier": round(multiplier, 6),
        "reasons": reasons,
        "active_weight_count": active_count,
        "weight_hhi": weight_hhi,
        "merge_compression": merge_compression,
        "raw_model_count": raw_model_count,
        "policy": "positive_expected_return_haircut_not_signal_override",
    }
    row["_expected_return_uncertainty_adjustment"] = evidence
    return adjusted, evidence


def _allocator_edge_quality(
    row: dict,
    *,
    payload: dict[str, Any],
    market_heat_expected_return: float,
    target_quality: dict[str, Any],
) -> dict[str, Any]:
    components = _score_v2_components_from_row(row)
    final_score = _float_or_none(row.get("score"))
    if final_score is None:
        final_score = _float_or_none(row.get("_combined_score"))
        if final_score is not None:
            final_score *= 100.0
    score_quality = max(0.0, min(1.0, (final_score or 0.0) / 100.0))
    heat_quality = max(0.0, min(1.0, market_heat_expected_return / 0.01))
    target_multiplier = float(target_quality.get("reward_confidence_multiplier") or 1.0)
    status = str(payload.get("status") or "").strip().lower()
    execution_ready = payload.get("execution_ready")
    status_quality = 0.90 if status == "loaded" else 0.72 if status == "setup_only" else 0.50
    if execution_ready is False:
        status_quality = min(status_quality, 0.72)
    floor_parts = [
        float(val) / 25.0
        for key in ("chipFlow", "technicalStructure", "fundamentalQuality")
        if (val := components.get(key)) is not None
    ]
    component_floor = min(floor_parts) if floor_parts else 0.0
    quality = (
        (0.35 * score_quality)
        + (0.20 * heat_quality)
        + (0.25 * target_multiplier)
        + (0.10 * status_quality)
        + (0.10 * max(0.0, min(1.0, component_floor)))
    )
    return {
        "allocator_edge_quality_score": round(quality * 100.0, 4),
        "score_quality": round(score_quality, 6),
        "market_heat_quality": round(heat_quality, 6),
        "target_quality_multiplier": round(target_multiplier, 6),
        "status_quality": round(status_quality, 6),
        "component_floor_quality": round(max(0.0, min(1.0, component_floor)), 6),
        "components": components,
    }


def _allocator_edge_resolver(
    row: dict,
    *,
    expected_return: float,
    expected_return_source: str,
    payload: dict[str, Any] | None,
    market_heat_expected_return: float,
) -> tuple[float, str, dict[str, Any]]:
    payload_dict = payload if isinstance(payload, dict) else {}
    source = str(expected_return_source or "").strip()
    expected_return_owner = str(payload_dict.get("expected_return_owner") or "").strip()
    decision_owners = resolve_decision_owner_contract(
        expected_return_owner if expected_return_owner in {"l4_alpha_ev", "allocator_ev_fusion"} else None
    )
    target_quality = {
        "target_quality_state": "canonical_five_session_price_horizon_labels",
        "reward_confidence_multiplier": 1.0,
        "candidate_time_s12_features": 0,
        "s12_serving_role": "retired",
    }
    edge_quality = _allocator_edge_quality(
        row,
        payload=payload_dict,
        market_heat_expected_return=market_heat_expected_return,
        target_quality=target_quality,
    )
    evidence = {
        "schema_version": "allocator-edge-resolver-v1",
        "expected_return_owner": expected_return_owner,
        "selection_signal_owner": decision_owners["selection_signal_owner"],
        "formal_expected_return_owner": decision_owners["expected_return_owner"],
        "allocation_utility_owner": decision_owners["allocation_utility_owner"],
        "execution_owner": decision_owners["execution_owner"],
        "execution_scope": decision_owners["execution_scope"],
        "action_gate": decision_owners["action_gate"],
        "expected_return": round(float(expected_return), 10),
        "expected_return_source": source,
        "payload_status": payload_dict.get("status"),
        "expected_return_contract_version": payload_dict.get("artifact_contract_version"),
        "expected_return_semantic": payload_dict.get("expected_return_semantic"),
        "payload_semantic": payload_dict.get("semantic"),
        "overlay_status": payload_dict.get("overlay_status"),
        "selection_feature_owner": payload_dict.get("selection_feature_owner"),
        "base_expected_return_owner": payload_dict.get("base_expected_return_owner"),
        "base_expected_return": payload_dict.get("base_expected_return"),
        "fusion_residual_adjustment": payload_dict.get("fusion_residual_adjustment"),
        "final_expected_return": payload_dict.get("final_expected_return"),
        "fusion_adjustment_allowed": payload_dict.get("fusion_adjustment_allowed"),
        "validation_decision": payload_dict.get("validation_decision"),
        "approval_state": payload_dict.get("approval_state"),
        "model_version": payload_dict.get("model_version"),
        "feature_snapshot_version": payload_dict.get("feature_snapshot_version"),
        "trained_until": payload_dict.get("trained_until"),
        "sample_policy": payload_dict.get("sample_policy"),
        "execution_ready": payload_dict.get("execution_ready"),
        "execution_gate_required": payload_dict.get("execution_gate_required"),
        "market_heat_expected_return": round(float(market_heat_expected_return), 10),
        "market_heat_role": "diagnostic_context_not_expected_return_owner",
        "policy": "allocator_expected_edge_accepts_valid_l4_plus_optional_validated_fusion_residual",
        "adjustment_applied": payload_dict.get("overlay_status") == "applied",
        "allocator_edge_quality_score": edge_quality["allocator_edge_quality_score"],
        "edge_quality": edge_quality,
        "residual_label_quality": target_quality,
        "conditional_admission_allowed": False,
        "conditional_admission_policy": "retired_s12_serving_path",
    }
    evidence["candidate_contract"] = (
        "production_allocator_ev_fusion_l4_residual_overlay"
        if expected_return_owner == "allocator_ev_fusion"
        else "production_l4_alpha_ev_base"
    )
    row["_allocator_edge_resolver"] = evidence
    return expected_return, source, evidence


def _allocator_abstention_resolver(
    row: dict,
    *,
    source: str,
    payload: dict[str, Any] | None,
) -> dict[str, Any]:
    l4_payload = row.get("l4_alpha_ev") if isinstance(row.get("l4_alpha_ev"), dict) else {}
    fusion_payload = row.get("allocator_ev_fusion") if isinstance(row.get("allocator_ev_fusion"), dict) else {}
    rejected_owner = str((payload or {}).get("expected_return_owner") or "").strip()
    if rejected_owner == "l4_alpha_ev":
        l4_payload = payload or {}
    elif rejected_owner == "allocator_ev_fusion":
        fusion_payload = payload or {}
    decision_owners = resolve_decision_owner_contract(None)
    evidence = {
        "schema_version": "allocator-edge-abstention-v1",
        "selection_signal_owner": decision_owners["selection_signal_owner"],
        "formal_expected_return_owner": decision_owners["expected_return_owner"],
        "allocation_utility_owner": decision_owners["allocation_utility_owner"],
        "execution_owner": decision_owners["execution_owner"],
        "execution_scope": decision_owners["execution_scope"],
        "action_gate": decision_owners["action_gate"],
        "expected_return_owner": "risk_abstention",
        "expected_return": 0.0,
        "expected_return_source": source or "missing_expected_return_no_allocation_edge",
        "primary_expected_return_available": False,
        "abstention": True,
        "abstention_reason": source or "missing_expected_return_no_allocation_edge",
        "candidate_contract": "expected_return_abstention_selection_utility_may_remain_available",
        "policy": "invalid_or_missing_canonical_l4_blocks_expected_return_ownership_not_score_v2_allocation",
        "l4_candidate": {
            "status": l4_payload.get("status"),
            "model_version": l4_payload.get("model_version"),
            "expected_return_source": l4_payload.get("expected_return_source"),
            "blockers": list(l4_payload.get("blockers") or []),
        } if l4_payload else None,
        "fusion_candidate": {
            "status": fusion_payload.get("status"),
            "model_version": fusion_payload.get("model_version"),
            "expected_return_source": fusion_payload.get("expected_return_source"),
            "blockers": list(fusion_payload.get("blockers") or []),
        } if fusion_payload else None,
        "rejected_payload_owner": (payload or {}).get("expected_return_owner") if isinstance(payload, dict) else None,
    }
    evidence = {
        key: value
        for key, value in evidence.items()
        if value is not None or key == "formal_expected_return_owner"
    }
    row["_allocator_edge_resolver"] = evidence
    row["_expected_return_abstention"] = evidence
    return evidence


def _row_expected_return_with_source(row: dict, *, alpha_policy: dict | None = None) -> tuple[float, str]:
    alpha_context = row.get("alpha_context") if isinstance(row.get("alpha_context"), dict) else {}
    heat_edge = _float_or_none(row.get("market_heat_expected_return"))
    if heat_edge is None:
        heat_edge = _float_or_none(alpha_context.get("market_heat_expected_return"))
    heat_edge = max(0.0, heat_edge or 0.0)
    if heat_edge > 0:
        row["_market_heat_allocator_overlay"] = {
            "source": "market_heat_factor",
            "market_heat_expected_return": heat_edge,
            "policy": "diagnostic_overlay_not_expected_return",
        }

    canonical_value, canonical_source, payload = _canonical_expected_return_from_row(
        row,
        alpha_policy=alpha_policy,
        market_heat_expected_return=heat_edge,
    )
    if isinstance(payload, dict):
        row["_expected_return_payload"] = payload
    if canonical_value is None:
        _allocator_abstention_resolver(
            row,
            source=canonical_source,
            payload=payload,
        )
        if (
            canonical_source != "missing_expected_return_no_allocation_edge"
            and _expected_return_source_missing(canonical_source)
        ):
            return 0.0, canonical_source
        if canonical_source != "missing_expected_return_no_allocation_edge":
            return 0.0, canonical_source
    else:
        resolved_value, resolved_source, resolver_evidence = _allocator_edge_resolver(
            row,
            expected_return=canonical_value,
            expected_return_source=canonical_source,
            payload=payload,
            market_heat_expected_return=heat_edge,
        )
        adjusted_value, adjustment = _expected_return_uncertainty_adjustment(row, resolved_value)
        source = resolved_source
        if adjustment:
            source = f"{source}_dispersion_adjusted"
            resolver_evidence["dispersion_adjusted"] = True
            resolver_evidence["post_dispersion_expected_return"] = round(adjusted_value, 10)
        return adjusted_value, source

    return 0.0, "missing_expected_return_no_allocation_edge"


def _opb_trade_ev_payload(allocation: dict[str, Any]) -> dict[str, Any]:
    for key in ("s12_trade_ev", "expected_return_payload", "trade_ev"):
        payload = allocation.get(key)
        if isinstance(payload, dict):
            return payload
    return {}


OPB_CANONICAL_SELECTION_ROUNDTRIP_COST_BPS = 18.0


def _opb_reward_from_row(row: dict[str, Any], allocation: dict[str, Any]) -> tuple[float | None, dict[str, Any]]:
    trade_pnl_pct = _float_or_none(row.get("trade_pnl_pct"))
    trade_pnl_r = _float_or_none(row.get("trade_pnl_r"))
    canonical_selection_return_pct = _float_or_none(row.get("canonical_selection_return_pct"))
    trade_ev = _opb_trade_ev_payload(allocation)
    risk_pct = _float_or_none(trade_ev.get("risk_pct"))
    source = "missing"
    if trade_pnl_pct is not None:
        reward = trade_pnl_pct
        source = "trade_pnl_pct"
    elif trade_pnl_r is not None:
        scale = risk_pct if risk_pct is not None and risk_pct > 0 else 0.01
        reward = trade_pnl_r * scale
        source = "trade_pnl_r_scaled_by_s12_risk_pct" if risk_pct else "trade_pnl_r_scaled_default_1pct_risk"
    elif canonical_selection_return_pct is not None:
        reward = canonical_selection_return_pct - OPB_CANONICAL_SELECTION_ROUNDTRIP_COST_BPS / 10000.0
        source = "canonical_adjusted_five_session_selection_return_net_cost"
    else:
        return None, {"reward_source": "censored_no_mature_trade_or_selection_outcome"}
    clamped = max(-0.20, min(0.20, reward))
    return clamped, {
        "reward_source": source,
        "raw_reward": round(reward, 10),
        "reward": round(clamped, 10),
        "trade_pnl_pct": None if trade_pnl_pct is None else round(trade_pnl_pct, 10),
        "trade_pnl_r": None if trade_pnl_r is None else round(trade_pnl_r, 6),
        "canonical_selection_return_pct": (
            None if canonical_selection_return_pct is None else round(canonical_selection_return_pct, 10)
        ),
        "roundtrip_cost_bps": (
            OPB_CANONICAL_SELECTION_ROUNDTRIP_COST_BPS
            if source == "canonical_adjusted_five_session_selection_return_net_cost"
            else None
        ),
        "risk_pct": None if risk_pct is None else round(risk_pct, 10),
    }


def _row_daily_risk_estimate(symbol: str, risk_history: dict[str, list[float]], daily_vol_floor: float = 0.01) -> float:
    values: list[float] = []
    for value in risk_history.get(symbol, []) or []:
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(numeric):
            values.append(numeric)
    if len(values) < 2:
        return daily_vol_floor
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / max(len(values) - 1, 1)
    return max(daily_vol_floor, math.sqrt(max(0.0, variance)))


def _load_canonical_opb_reward_rows(
    *,
    cutoff: str,
    knowledge_date: str,
    max_rows: int,
) -> list[dict[str, Any]]:
    recommendation_rows = CORE_D1_CLIENT.query(
        """
        SELECT date, stock_id, symbol, rank, alpha_allocation
        FROM daily_recommendations
        WHERE date >= ?
          AND date < ?
          AND alpha_allocation IS NOT NULL
          AND json_valid(alpha_allocation)
          AND json_extract(alpha_allocation, '$.selected') = 1
          AND json_extract(alpha_allocation, '$.opb_controller.enabled') = 1
        ORDER BY date DESC, rank ASC
        LIMIT ?
        """,
        [cutoff, knowledge_date, max_rows],
        timeout=30.0,
    )
    if not recommendation_rows:
        return []

    requested_pairs = _dedupe_preserve_order([
        (row.get("stock_id"), str(row.get("date") or "").strip())
        for row in recommendation_rows
        if row.get("stock_id") is not None and str(row.get("date") or "").strip()
    ])
    horizon_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    for chunk in _chunked(requested_pairs, 40):
        values_sql = ",".join("(?, ?)" for _ in chunk)
        params = [value for pair in chunk for value in pair]
        rows = LEARNING_LABELS_D1_CLIENT.query(
            f"""
            WITH requested(stock_id, price_date) AS (VALUES {values_sql})
            SELECT ph.stock_id,
                   ph.price_date,
                   ph.entry_date,
                   ph.entry_raw_open,
                   ph.entry_adjustment_factor,
                   ph.exit_date,
                   ph.exit_raw_close,
                   ph.exit_adjustment_factor,
                   ph.outcome_known_date
            FROM requested requested
            JOIN price_horizon_labels_v1 ph
              ON ph.stock_id = requested.stock_id
             AND ph.price_date = requested.price_date
            WHERE ph.projection_version = ?
            """,
            [*params, PRICE_HORIZON_PROJECTION_VERSION],
            timeout=30.0,
        )
        for row in rows or []:
            key = (str(row.get("stock_id")), str(row.get("price_date") or "").strip())
            horizon_by_pair[key] = dict(row)

    prediction_requests = []
    for stock_id, prediction_date in requested_pairs:
        horizon = horizon_by_pair.get((str(stock_id), prediction_date)) or {}
        entry_date = str(horizon.get("entry_date") or "").strip()
        if entry_date:
            prediction_requests.append((stock_id, prediction_date, entry_date))

    prediction_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    for chunk in _chunked(prediction_requests, 30):
        values_sql = ",".join("(?, ?, ?)" for _ in chunk)
        params = [value for item in chunk for value in item]
        rows = PREDICTIONS_D1_CLIENT.query(
            f"""
            WITH requested(stock_id, prediction_date, entry_date) AS (VALUES {values_sql})
            SELECT stock_id,
                   prediction_date,
                   trade_pnl_pct,
                   trade_pnl_r,
                   verified_at,
                   verification_label_known_date
            FROM (
                SELECT p.stock_id,
                       date(p.prediction_date) AS prediction_date,
                       p.trade_pnl_pct,
                       p.trade_pnl_r,
                       p.verified_at,
                       p.verification_label_known_date,
                       ROW_NUMBER() OVER (
                           PARTITION BY p.stock_id, date(p.prediction_date)
                           ORDER BY datetime(p.generated_at) DESC, p.id DESC
                       ) AS row_number
                FROM predictions p
                JOIN requested requested
                  ON requested.stock_id = p.stock_id
                 AND requested.prediction_date = date(p.prediction_date)
                WHERE p.model_name = 'ensemble'
                  AND datetime(p.generated_at) < datetime(requested.entry_date || ' 01:00:00')
            ) ranked
            WHERE row_number = 1
            """,
            params,
            timeout=30.0,
        )
        for row in rows or []:
            key = (str(row.get("stock_id")), str(row.get("prediction_date") or "").strip())
            prediction_by_pair[key] = dict(row)

    merged: list[dict[str, Any]] = []
    for source_row in recommendation_rows:
        business_date = str(source_row.get("date") or "").strip()
        key = (str(source_row.get("stock_id")), business_date)
        prediction = prediction_by_pair.get(key) or {}
        horizon = horizon_by_pair.get(key) or {}
        known_date = str(
            prediction.get("verification_label_known_date")
            or prediction.get("verified_at")
            or ""
        ).strip()[:10]
        verified_ready = (
            (prediction.get("trade_pnl_pct") is not None or prediction.get("trade_pnl_r") is not None)
            and bool(prediction.get("verified_at"))
            and bool(known_date)
            and known_date <= knowledge_date
        )
        exit_date = str(horizon.get("exit_date") or "").strip()[:10]
        try:
            entry_value = float(horizon.get("entry_raw_open")) * float(horizon.get("entry_adjustment_factor"))
            exit_value = float(horizon.get("exit_raw_close")) * float(horizon.get("exit_adjustment_factor"))
        except (TypeError, ValueError):
            entry_value = 0.0
            exit_value = 0.0
        canonical_ready = bool(exit_date) and exit_date <= knowledge_date and entry_value > 0 and exit_value > 0
        if not verified_ready and not canonical_ready:
            continue
        merged.append({
            **dict(source_row),
            "trade_pnl_pct": prediction.get("trade_pnl_pct"),
            "trade_pnl_r": prediction.get("trade_pnl_r"),
            "verified_at": prediction.get("verified_at"),
            "verification_label_known_date": prediction.get("verification_label_known_date"),
            "canonical_selection_outcome_known_date": exit_date or None,
            "canonical_selection_return_pct": (
                (exit_value / entry_value) - 1.0
                if canonical_ready
                else None
            ),
        })
    return merged


def _canonical_opb_query_adapter(
    _sql: str,
    params: list[Any],
    timeout: float = 30.0,
) -> list[dict[str, Any]]:
    del timeout
    return _load_canonical_opb_reward_rows(
        cutoff=str(params[0]),
        knowledge_date=str(params[1]),
        max_rows=int(params[-1]),
    )


def load_online_portfolio_bandit_reward_ledger(
    *,
    lookback_days: int = 180,
    limit: int = 5000,
    as_of_date: str | None = None,
    query_fn: Any | None = None,
) -> list[dict[str, Any]]:
    """Build OPB arm rewards from realized recommendation outcomes."""

    knowledge_date = (
        datetime.fromisoformat(as_of_date).date()
        if as_of_date
        else datetime.now(timezone.utc).date()
    )
    cutoff = (knowledge_date - timedelta(days=max(1, int(lookback_days)))).isoformat()
    max_rows = max(1, min(int(limit), 20000))
    query = query_fn or _canonical_opb_query_adapter
    try:
        rows = query(
            f"""
            WITH {PRICE_HORIZONS_CTE},
            latest_ensemble_prediction AS (
                SELECT *
                FROM (
                    SELECT
                        p.stock_id,
                        date(p.prediction_date) AS prediction_date,
                        p.trade_pnl_pct,
                        p.trade_pnl_r,
                        p.verified_at,
                        p.verification_label_known_date,
                        ROW_NUMBER() OVER (
                            PARTITION BY p.stock_id, date(p.prediction_date)
                            ORDER BY datetime(p.generated_at) DESC, p.id DESC
                        ) AS row_number
                    FROM predictions p
                    JOIN price_horizons timing
                      ON timing.stock_id = p.stock_id
                     AND timing.price_date = date(p.prediction_date)
                    WHERE p.model_name = 'ensemble'
                      AND date(p.prediction_date) >= date(?)
                      AND date(p.prediction_date) < date(?)
                      AND timing.entry_date IS NOT NULL
                      AND datetime(p.generated_at) < datetime(timing.entry_date || ' 01:00:00')
                ) ranked
                WHERE row_number = 1
            )
            SELECT dr.date,
                   dr.stock_id,
                   dr.symbol,
                   dr.alpha_allocation,
                   p.trade_pnl_pct,
                   p.trade_pnl_r,
                   ph.exit_date AS canonical_selection_outcome_known_date,
                   CASE
                     WHEN ph.entry_raw_open > 0
                      AND ph.exit_raw_close > 0
                      AND ph.entry_adjustment_factor > 0
                      AND ph.exit_adjustment_factor > 0
                      AND date(ph.exit_date) <= date(?)
                     THEN ((ph.exit_raw_close * ph.exit_adjustment_factor)
                           / (ph.entry_raw_open * ph.entry_adjustment_factor)) - 1.0
                   END AS canonical_selection_return_pct
              FROM daily_recommendations dr
              LEFT JOIN latest_ensemble_prediction p
                ON p.stock_id = dr.stock_id
               AND p.prediction_date = dr.date
              LEFT JOIN price_horizons ph
                ON ph.stock_id = dr.stock_id
               AND ph.price_date = date(dr.date)
               WHERE dr.date >= ?
                 AND dr.date < ?
                 AND dr.alpha_allocation IS NOT NULL
               AND json_valid(dr.alpha_allocation)
                 AND json_extract(dr.alpha_allocation, '$.selected') = 1
                 AND json_extract(dr.alpha_allocation, '$.opb_controller.enabled') = 1
                 AND (
                   (
                     (p.trade_pnl_pct IS NOT NULL OR p.trade_pnl_r IS NOT NULL)
                     AND p.verified_at IS NOT NULL
                     AND date(COALESCE(p.verification_label_known_date, p.verified_at)) <= date(?)
                   )
                   OR (
                     ph.entry_raw_open > 0
                     AND ph.exit_raw_close > 0
                     AND ph.entry_adjustment_factor > 0
                     AND ph.exit_adjustment_factor > 0
                     AND date(ph.exit_date) <= date(?)
                   )
                 )
             ORDER BY dr.date DESC, dr.rank ASC
             LIMIT ?
            """,
              [
                  cutoff,
                  knowledge_date.isoformat(),
                  knowledge_date.isoformat(),
                  cutoff,
                  knowledge_date.isoformat(),
                  knowledge_date.isoformat(),
                  knowledge_date.isoformat(),
                  max_rows,
              ],
            timeout=30.0,
        )
    except Exception as exc:  # noqa: BLE001 - OPB learning must not block serving.
        logger.warning("[Ranking] OnlinePortfolioBandit reward ledger unavailable; using priors: %s", exc)
        return []

    daily_rewards: dict[tuple[str, str], dict[str, float]] = {}
    for row in rows or []:
        allocation = _parse_json_dict(row.get("alpha_allocation"))
        opb = allocation.get("opb_controller") if isinstance(allocation, dict) else None
        selected_arm = opb.get("selected_arm") if isinstance(opb, dict) else None
        arm_id = str((selected_arm or {}).get("arm_id") or "").strip()
        business_date = str(row.get("date") or "").strip()
        if not arm_id or not business_date:
            continue
        reward, reward_meta = _opb_reward_from_row(row, allocation or {})
        if reward is None:
            continue
        weight = _float_or_none((allocation or {}).get("allocation_weight"))
        if weight is None:
            weight = _float_or_none((allocation or {}).get("single_name_weight"))
        if weight is None or weight <= 0:
            weight = 1.0
        bucket = daily_rewards.setdefault((business_date, arm_id), {
            "weighted_reward": 0.0,
            "weight": 0.0,
            "weighted_r": 0.0,
            "r_weight": 0.0,
            "source_counts": {},
            "risk_pct_rows": 0.0,
        })
        bucket["weighted_reward"] += reward * weight
        bucket["weight"] += weight
        trade_pnl_r = _float_or_none(reward_meta.get("trade_pnl_r"))
        if trade_pnl_r is not None:
            bucket["weighted_r"] += trade_pnl_r * weight
            bucket["r_weight"] += weight
        reward_source = str(reward_meta.get("reward_source") or "unknown")
        source_counts = bucket.setdefault("source_counts", {})
        source_counts[reward_source] = float(source_counts.get(reward_source, 0.0) or 0.0) + 1.0
        if reward_meta.get("risk_pct") is not None:
            bucket["risk_pct_rows"] += 1.0

    by_arm: dict[str, dict[str, Any]] = {}
    for (business_date, arm_id), bucket in daily_rewards.items():
        total_weight = bucket["weight"]
        if total_weight <= 0:
            continue
        arm_bucket = by_arm.setdefault(arm_id, {
            "rewards": [],
            "r_rewards": [],
            "source_counts": {},
            "risk_pct_rows": 0.0,
            "reward_history": [],
        })
        daily_reward = bucket["weighted_reward"] / total_weight
        arm_bucket["rewards"].append(daily_reward)
        daily_r = None
        if bucket["r_weight"] > 0:
            daily_r = bucket["weighted_r"] / bucket["r_weight"]
            arm_bucket["r_rewards"].append(daily_r)
        arm_bucket["reward_history"].append({
            "date": business_date,
            "reward": daily_reward,
            "reward_r": daily_r,
        })
        for source, count in (bucket.get("source_counts") or {}).items():
            source_counts = arm_bucket.setdefault("source_counts", {})
            source_counts[source] = float(source_counts.get(source, 0.0) or 0.0) + float(count or 0.0)
        arm_bucket["risk_pct_rows"] += float(bucket.get("risk_pct_rows") or 0.0)

    ledger: list[dict[str, Any]] = []
    for arm_id, stats in sorted(by_arm.items()):
        rewards = stats.get("rewards") or []
        if not rewards:
            continue
        reward_sum = sum(rewards)
        samples = len(rewards)
        r_rewards = stats.get("r_rewards") or []
        ledger.append({
            "policy_id": "OnlinePortfolioBandit",
            "arm_id": arm_id,
            "samples": samples,
            "reward_sum": reward_sum,
            "reward_mean": reward_sum / samples,
            "reward_mean_r": (sum(r_rewards) / len(r_rewards)) if r_rewards else None,
            "reward_r_samples": len(r_rewards),
            "reward_source_counts": {
                key: int(value)
                for key, value in sorted((stats.get("source_counts") or {}).items())
            },
            "risk_pct_rows": int(stats.get("risk_pct_rows") or 0),
            "reward_history": sorted(stats.get("reward_history") or [], key=lambda row: row["date"]),
            "source": "daily_recommendations.alpha_allocation+verified_trade_or_canonical_adjusted_selection_outcome",
            "reward_policy": (
                "verified_trade_pnl_pct_then_trade_pnl_r_scaled_by_s12_risk_then_"
                "canonical_adjusted_five_session_selection_return_net_18bps"
            ),
        })
    return ledger


def _apply_sparse_tangent_buy_selection(
    scored: list[dict],
    ranking_config: dict,
    policy: dict,
    *,
    confidence_floor: float,
    return_history: dict[str, list[float]] | None = None,
    opb_reward_ledger: list[dict[str, Any]] | None = None,
    allocation_evidence_sink: Callable[[dict[str, Any]], None] | None = None,
) -> list[dict]:
    allocation = policy.get("allocation") or {}
    buy_signal_count = int(allocation.get("buy_signal_count") or 3)
    buy_signal_count = max(1, min(30, buy_signal_count))
    risk_history = return_history or {}
    def _allocation_float(keys: list[str], default: float | None) -> float | None:
        for key in keys:
            raw = allocation.get(key)
            if raw is None:
                continue
            try:
                value = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value):
                return value
        return default

    def _allocation_int(keys: list[str], default: int) -> int:
        value = _allocation_float(keys, float(default))
        if value is None:
            return default
        return int(value)

    def _allocation_text(keys: list[str], default: str) -> str:
        for key in keys:
            raw = allocation.get(key)
            if raw is None:
                continue
            text = str(raw or "").strip()
            if text:
                return text
        return default

    max_weight = float(_allocation_float(["max_weight", "maxWeight"], 0.55) or 0.55)
    cluster_edge_threshold = _allocation_float(["cluster_edge_threshold", "clusterEdgeThreshold"], None)
    cluster_threshold_quantile = float(
        _allocation_float(["cluster_threshold_quantile", "clusterThresholdQuantile"], 0.9) or 0.9
    )
    max_cluster_weight = float(
        _allocation_float(["max_cluster_weight", "maxClusterWeight"], max_weight) or max_weight
    )
    sector_concentration_cap = _allocation_float(["sector_concentration_cap", "sectorConcentrationCap"], 0.5)
    strategy_concentration_cap = _allocation_float(["strategy_concentration_cap", "strategyConcentrationCap"], 0.5)
    family_concentration_cap = _allocation_float(["family_concentration_cap", "familyConcentrationCap"], 0.5)
    allocation_objective = _allocation_text(
        ["objective", "allocationObjective", "allocation_objective"],
        "mean_variance_alpha_utility",
    )
    alpha_strength = float(_allocation_float(["alpha_strength", "alphaStrength"], 1.0) or 1.0)
    risk_aversion = float(_allocation_float(["risk_aversion", "riskAversion"], 2.0) or 2.0)
    turnover_penalty = float(_allocation_float(["turnover_penalty", "turnoverPenalty"], 0.0) or 0.0)
    l2_penalty = float(_allocation_float(["l2_penalty", "l2Penalty"], 0.0) or 0.0)
    utility_iterations = max(40, min(500, _allocation_int(["utility_iterations", "utilityIterations"], 180)))

    def _sanitize_final_weights(
        weights: dict[str, Any],
        *,
        preserve_total_exposure: bool = False,
    ) -> dict[str, float]:
        cleaned: list[tuple[str, float]] = []
        for symbol, raw_weight in weights.items():
            symbol_text = str(symbol or "").strip()
            if not symbol_text:
                continue
            try:
                weight = float(raw_weight or 0.0)
            except (TypeError, ValueError):
                continue
            if math.isfinite(weight) and weight > 0:
                cleaned.append((symbol_text, weight))
        total = sum(weight for _symbol, weight in cleaned)
        if total <= 0:
            return {}
        if preserve_total_exposure:
            if total > 1.0:
                return {symbol: round(weight / total, 10) for symbol, weight in cleaned}
            return {symbol: round(weight, 10) for symbol, weight in cleaned}
        return {symbol: round(weight / total, 10) for symbol, weight in cleaned}

    allocation_contract = {
        "engine": "sparse_tangent_inverse_risk",
        "allocation_method": "sparse_tangent_inverse_risk_final_allocation",
        "input_scope": "post_l3_5_evidence_fusion_candidates",
        "ml_signal_role": "advisory_only",
        "final_decision_owner": "allocator_opb_policy",
        "input_candidate_pool_policy": "full_eligible_pool_no_buy_signal_rank_gate",
        "selection_policy": "positive_allocation_utility_sparse_weights_no_forced_fill",
        "capacity_policy": "endogenous_positive_marginal_utility_no_hard_top_k",
        "max_capacity_not_target": True,
        "hard_minimum_fill": False,
        "allows_empty_portfolio": True,
        "legacy_rank_topk_fallback_allowed": False,
        "buy_signal_count": buy_signal_count,
        "allocation_capacity": buy_signal_count,
        "buy_signal_count_role": "legacy_display_setting_ignored_by_allocator",
        "sector_concentration_cap": sector_concentration_cap,
        "strategy_concentration_cap": strategy_concentration_cap,
        "family_concentration_cap": family_concentration_cap,
        "allocation_objective": allocation_objective,
        "alpha_strength": alpha_strength,
        "risk_aversion": risk_aversion,
        "turnover_penalty": turnover_penalty,
        "l2_penalty": l2_penalty,
        "diversity_loss_report_scope": "l3_to_l4_sparse_allocation_capacity_and_concentration",
    }

    eligible_rows = [
        row for row in scored
        if _can_promote_ranking_candidate(row, ranking_config, alpha_policy=policy)
    ]
    eligible_row_ids = {id(row) for row in eligible_rows}
    allocation_contract["allocation_candidate_pool_size"] = len(eligible_rows)
    controller = str(allocation.get("controller") or "OnlinePortfolioBandit").strip()

    def _preserve_signal_raw(row: dict) -> None:
        if "signal_raw" not in row:
            row["signal_raw"] = row.get("signal")
        if "signal_source_raw" not in row:
            row["signal_source_raw"] = row.get("signal_source")

    for row in scored:
        _preserve_signal_raw(row)
        row.setdefault("ml_advisory", {
            "signal": row.get("signal_raw"),
            "role": "advisory_only",
            "final_decision_owner": "allocator_opb_policy",
        })
        if isinstance(row.get("score_components"), dict):
            row["score_components"]["mlAdvisory"] = row["ml_advisory"]
        row["has_buy_signal"] = 0
        row["signal"] = "HOLD"
        row["signal_source"] = "sparse_tangent_inverse_risk"
        row["sparse_tangent_selected"] = False
        row["ranking_promoted"] = False
        row["allocation_weight"] = 0.0
        row["alpha_allocation"] = {
            **(row.get("alpha_allocation") or {}),
            **allocation_contract,
            "selected": False,
            "controller": controller,
            "allocation_weight": 0.0,
            "potential_buy": False,
        }

    raw_allocation_candidates: list[dict[str, Any]] = []
    candidate_rows_by_symbol = {
        str(row.get("symbol") or "").strip(): row
        for row in eligible_rows
        if str(row.get("symbol") or "").strip()
    }
    for row in eligible_rows:
        symbol = str(row.get("symbol") or "").strip()
        expected_return, expected_return_source = _row_expected_return_with_source(row, alpha_policy=policy)
        resolver = row.get("_allocator_edge_resolver") if isinstance(row.get("_allocator_edge_resolver"), dict) else {}
        expected_return_owner = str(resolver.get("expected_return_owner") or "")
        formal_expected_return = expected_return_owner in {"l4_alpha_ev", "allocator_ev_fusion"}
        selection_utility = (
            row.get("_selection_allocation_utility")
            if isinstance(row.get("_selection_allocation_utility"), dict)
            else {}
        )
        allocation_utility = (
            expected_return
            if formal_expected_return
            else _float_or_none(selection_utility.get("allocation_utility")) or 0.0
        )
        if (formal_expected_return and allocation_utility < 0.0) or (
            not formal_expected_return and allocation_utility <= 0.0
        ):
            row["promotion_blocked_reason"] = (
                "negative_expected_return"
                if formal_expected_return
                else "formal_ml_buy_admission_failed"
            )
            continue
        allocation_utility_owner = (
            "expected_return_owner"
            if formal_expected_return
            else "formal_ml_buy_admission"
        )
        allocation_utility_semantic = (
            "expected_return_net_of_costs"
            if formal_expected_return
            else FORMAL_ML_CONTINUITY_ADMISSION_SEMANTIC
        )
        candidate = {
            "symbol": symbol,
            "score": row.get("score"),
            "expected_return": expected_return if formal_expected_return else 0.0,
            "expected_return_source": expected_return_source,
            "expected_return_owner": expected_return_owner or None,
            "expected_return_contract_version": resolver.get("expected_return_contract_version"),
            "expected_return_semantic": resolver.get("expected_return_semantic"),
            "expected_return_model_version": resolver.get("model_version"),
            "expected_return_trained_until": resolver.get("trained_until"),
            "allocation_utility": allocation_utility,
            "allocation_utility_owner": allocation_utility_owner,
            "allocation_utility_contract_version": (
                resolver.get("expected_return_contract_version")
                if formal_expected_return
                else FORMAL_ML_CONTINUITY_ADMISSION_CONTRACT_VERSION
            ),
            "allocation_utility_semantic": allocation_utility_semantic,
            "allocator_edge_quality_score": resolver.get("allocator_edge_quality_score"),
            "conditional_admission_allowed": resolver.get("conditional_admission_allowed"),
            "s12_target_quality_state": (
                (resolver.get("s12_target_quality") or {}).get("target_quality_state")
                if isinstance(resolver.get("s12_target_quality"), dict)
                else None
            ),
            "market_heat_score": row.get("market_heat_score"),
            "market_heat_expected_return": row.get("market_heat_expected_return"),
            "turnover_pressure": row.get("turnover_pressure") or row.get("turnover") or row.get("expected_turnover"),
            "current_price": row.get("current_price"),
            "avg_volume_20": row.get("avg_volume_20") or row.get("average_volume_20"),
            "avg_daily_turnover_twd": row.get("avg_daily_turnover_twd") or row.get("adv_twd"),
            "_evidence": {
                "expected_return": expected_return if formal_expected_return else 0.0,
                "expected_return_source": expected_return_source,
                "expected_return_payload": row.get("_expected_return_payload"),
                "allocator_edge_resolver": resolver,
                "expected_return_owner": expected_return_owner or None,
                "allocation_utility": allocation_utility,
                "allocation_utility_owner": allocation_utility_owner,
                "allocation_utility_contract_version": (
                    resolver.get("expected_return_contract_version")
                    if formal_expected_return
                    else FORMAL_ML_CONTINUITY_ADMISSION_CONTRACT_VERSION
                ),
                "allocation_utility_semantic": allocation_utility_semantic,
                "selection_allocation_utility": selection_utility or None,
                "promotion_conditional_admission": row.get("promotion_conditional_admission"),
                "promotion_conditional_admission_policy": row.get("promotion_conditional_admission_policy"),
                "promotion_static_min_expected_return": row.get("promotion_static_min_expected_return"),
                "expected_return_uncertainty_adjustment": row.get("_expected_return_uncertainty_adjustment"),
                "market_heat_score": row.get("market_heat_score"),
                "market_heat_expected_return": row.get("market_heat_expected_return"),
                "risk_estimate": _row_daily_risk_estimate(symbol, risk_history),
                "risk_estimate_source": (
                    "return_history_sample_std" if len(risk_history.get(symbol, []) or []) >= 2 else "daily_vol_floor"
                ),
            },
        }
        raw_allocation_candidates.append(candidate)

    # Admission requires a validated L4 owner, including when the pool is empty.
    allocation_candidates = raw_allocation_candidates
    # A valid model does not disappear when every row is unselected. Preserve
    # its validated identity so OPB can execute a real empty allocation instead
    # of dropping negative-EV/risk-off days from a continuing NAV comparison.
    # These identity rows NEVER enter the optimizer or authorize any purchase.
    expected_return_identity_rows = allocation_candidates
    if not allocation_candidates:
        expected_return_identity_rows = []
        for identity_row in scored:
            _, identity_source = _row_expected_return_with_source(identity_row, alpha_policy=policy)
            resolver = identity_row.get('_allocator_edge_resolver') or {}
            if (_expected_return_source_missing(identity_source)
                    or resolver.get('expected_return_owner') not in {'l4_alpha_ev', 'allocator_ev_fusion'}):
                continue
            expected_return_identity_rows.append({
                'expected_return_owner': resolver.get('expected_return_owner'),
                'expected_return_contract_version': resolver.get('expected_return_contract_version'),
                'expected_return_semantic': resolver.get('expected_return_semantic'),
                'expected_return_model_version': resolver.get('model_version'),
                'expected_return_trained_until': resolver.get('trained_until'),
            })
    allocation_mode = "learned_expected_return_owner"
    allocation_input_semantic = "expected_return_net_of_costs"
    effective_allocation_objective = allocation_objective

    candidate_evidence_by_symbol: dict[str, dict[str, Any]] = {}
    for candidate in allocation_candidates:
        evidence = candidate.pop("_evidence")
        symbol = str(candidate.get("symbol") or "").strip()
        if symbol:
            candidate_evidence_by_symbol[symbol] = evidence
    allocation_contract.update({
        "pre_owner_filter_candidate_pool_size": len(raw_allocation_candidates),
        "allocation_candidate_pool_size": len(allocation_candidates),
        "allocation_mode": allocation_mode,
        "allocation_input_field": "allocation_utility",
        "allocation_input_semantic": allocation_input_semantic,
        "allocation_utility_owner": (
            "expected_return_owner"
            if allocation_mode == "learned_expected_return_owner"
            else "formal_ml_buy_admission"
        ),
        "selection_policy": (
            "positive_expected_return_sparse_weights_no_forced_fill"
            if allocation_mode == "learned_expected_return_owner"
            else "formal_ml_buy_admission_full_pool_inverse_volatility_no_topk"
        ),
        "allocation_objective": effective_allocation_objective,
        "admission_signal_used_for_weight_magnitude": False,
        "expected_return_used_for_weight_magnitude": allocation_mode == "learned_expected_return_owner",
        "expected_return_promotion_independent": True,
        "continuity_admission_cannot_promote_l4": True,
    })
    optimizer_candidates = sorted(
        [row for row in allocation_candidates if str(row.get("symbol") or "").strip()],
        key=lambda row: float(row.get("score") or 0.0),
        reverse=True,
    )
    allocation_rank_by_symbol = {
        str(row.get("symbol") or "").strip(): idx + 1
        for idx, row in enumerate(optimizer_candidates)
    }
    optimizer_symbols = set(allocation_rank_by_symbol)
    positive_edge_count = sum(
        1 for row in optimizer_candidates
        if row.get("expected_return_owner") in {"l4_alpha_ev", "allocator_ev_fusion"}
        and max(0.0, float(row.get("expected_return") or 0.0)) > 0.0
    )
    positive_utility_count = sum(
        1 for row in optimizer_candidates
        if max(0.0, float(row.get("allocation_utility") or 0.0)) > 0.0
    )
    return_history_candidate_symbols = sorted(
        symbol for symbol in optimizer_symbols
        if risk_history.get(symbol)
    )
    opb_packet: dict[str, Any] | None = None
    allocation_result: dict[str, Any] = {}
    opb_empty_is_authoritative = False
    from services.paired_nav_intervention import active_intervention
    isolated_context = active_intervention()
    isolated_opb = isolated_context is not None and isolated_context.opb_prior is not None
    if isolated_opb:
        # Only the in-process isolated runner can change this controller.
        # Config/JSON flags and artifact approval claims cannot enter this path.
        controller = 'OnlinePortfolioBandit'
    if controller == "OnlinePortfolioBandit":
        try:
            from services.online_portfolio_bandit import (
                build_online_portfolio_bandit_l2_packet,
                resolve_portfolio_bandit_arms,
            )

            expected_return_owners = {
                str(row.get("expected_return_owner") or "").strip()
                for row in expected_return_identity_rows
                if str(row.get("expected_return_owner") or "").strip()
                in {"l4_alpha_ev", "allocator_ev_fusion"}
            }
            expected_return_contracts = {
                str(row.get("expected_return_contract_version") or "").strip()
                for row in expected_return_identity_rows
                if str(row.get("expected_return_contract_version") or "").strip()
            }
            expected_return_semantics = {
                str(row.get("expected_return_semantic") or "").strip()
                for row in expected_return_identity_rows
                if str(row.get("expected_return_semantic") or "").strip()
            }
            runtime_owner = next(iter(expected_return_owners)) if len(expected_return_owners) == 1 else None
            runtime_contract = next(iter(expected_return_contracts)) if len(expected_return_contracts) == 1 else None
            runtime_semantic = next(iter(expected_return_semantics)) if len(expected_return_semantics) == 1 else None
            runtime_versions = {row.get('expected_return_model_version') for row in expected_return_identity_rows}
            runtime_cutoffs = {row.get('expected_return_trained_until') for row in expected_return_identity_rows}
            resolved_arms, prior_artifact_evidence = resolve_portfolio_bandit_arms(
                allocation.get("opb_arm_prior"),
                expected_return_owner=runtime_owner,
                expected_return_contract_version=runtime_contract,
                expected_return_semantic=runtime_semantic,
                expected_return_model_version=next(iter(runtime_versions)) if len(runtime_versions) == 1 else None,
                expected_return_trained_until=next(iter(runtime_cutoffs)) if len(runtime_cutoffs) == 1 else None,
            )
            opb_control_allowed = (
                allocation_mode == "learned_expected_return_owner"
                and runtime_owner in {"l4_alpha_ev", "allocator_ev_fusion"}
                and prior_artifact_evidence.get("status") == "artifact_loaded"
                and prior_artifact_evidence.get("production_control_ready") is True
            )
            if isolated_opb:
                prior = isolated_context.opb_prior
                if (allocation_mode != 'learned_expected_return_owner'
                        or (runtime_owner, runtime_contract, runtime_semantic) != (
                            prior['expected_return_owner'], prior['source_expected_return_contract_version'],
                            prior['source_expected_return_semantic'])):
                    raise ValueError('paired_nav_opb_serving_ev_incompatible')
                resolved_arms = isolated_context.opb_arms
                prior_artifact_evidence = {'status': 'isolated_candidate_loaded',
                    'artifact_id': prior['artifact_id'], 'model_version': prior['model_version'],
                    'candidate_checksum': isolated_context.candidate_checksum,
                    'production_control_ready': False, 'production_effect': False,
                    'promotion_allowed': False, 'can_write_order': False}
            if opb_control_allowed or isolated_opb:
                opb_packet = build_online_portfolio_bandit_l2_packet(
                    candidates=allocation_candidates,
                    return_history=risk_history,
                    reward_ledger=opb_reward_ledger or [],
                    arms=resolved_arms,
                    stage='isolated_nav_candidate_allocation' if isolated_opb else "L3_production_allocation_controller",
                    candidate_cap_limit=None,
                    max_cluster_weight=max_cluster_weight,
                    cluster_edge_threshold=cluster_edge_threshold,
                    cluster_threshold_quantile=cluster_threshold_quantile,
                    allocation_objective=effective_allocation_objective,
                    alpha_strength=alpha_strength,
                    risk_aversion=risk_aversion,
                    turnover_penalty=turnover_penalty,
                    l2_penalty=l2_penalty,
                    utility_iterations=utility_iterations,
                    utility_field="allocation_utility",
                    utility_semantic=allocation_input_semantic,
                    prior_artifact_evidence=prior_artifact_evidence,
                )
                if isolated_opb and opb_packet.get('status') != 'ok':
                    raise RuntimeError('paired_nav_opb_solver_incomplete')
                weights = dict(((opb_packet.get("controlled_allocation") or {}).get("weights") or {}))
                weights = _sanitize_final_weights(weights, preserve_total_exposure=True)
                opb_empty_is_authoritative = opb_packet.get("status") == "ok" and not weights
            else:
                opb_packet = {
                    "status": "shadow_only",
                    "stage": "L3_5_policy_observation",
                    "allocation_role": "evidence_only_not_weight_controller",
                    "selection_policy": "requires_formal_expected_return_owner_and_evidence_ready_owner_compatible_prior",
                    "selected_arm": None,
                    "prior_artifact": prior_artifact_evidence,
                    "fallback_engine": "sparse_tangent_inverse_risk",
                }
                weights = {}
        except Exception as exc:  # noqa: BLE001 - allocator must fall back deterministically.
            if isolated_opb:
                raise  # Never report an OPB comparison using silent sparse fallback.
            logger.warning("[Ranking] OnlinePortfolioBandit controller failed; fallback sparse tangent: %s", exc)
            opb_packet = {
                "status": "error",
                "stage": "L3_production_allocation_controller",
                "allocation_role": "fallback_sparse_tangent_only",
                "selection_policy": "controller_failed_no_arm_applied",
                "selected_arm": None,
                "error": str(exc),
                "fallback_engine": "sparse_tangent_inverse_risk",
            }
            weights = {}
    else:
        weights = {}

    if not weights and not opb_empty_is_authoritative:
        # Legacy buy_signal_count cannot truncate the utility optimizer.
        allocation_result = allocate_sparse_tangent_with_evidence(
            allocation_candidates,
            risk_history,
            top_k=max(1, len(allocation_candidates)),
            max_weight=max_weight,
            max_cluster_weight=max_cluster_weight,
            cluster_edge_threshold=cluster_edge_threshold,
            cluster_threshold_quantile=cluster_threshold_quantile,
            allocation_objective=effective_allocation_objective,
            alpha_strength=alpha_strength,
            risk_aversion=risk_aversion,
            turnover_penalty=turnover_penalty,
            l2_penalty=l2_penalty,
            utility_iterations=utility_iterations,
            utility_field="allocation_utility",
            utility_semantic=allocation_input_semantic,
        )
        weights = dict(allocation_result.get("weights") or {})
    else:
        opb_allocation = (opb_packet.get("controlled_allocation") or {}) if opb_packet else {}
        opb_sparse_evidence = (
            opb_allocation.get("sparse_evidence")
            if isinstance(opb_allocation.get("sparse_evidence"), dict)
            else {}
        )
        if weights:
            opb_similarity_symbols = sorted({
                *[str(row.get("symbol") or "").strip() for row in optimizer_candidates],
                *[str(symbol or "").strip() for symbol in weights],
            })
            opb_similarity = similarity_components(
                opb_similarity_symbols,
                risk_history,
                weights=weights,
                edge_threshold=cluster_edge_threshold,
                threshold_quantile=cluster_threshold_quantile,
            )
            weights, cluster_penalty_applied = apply_cluster_exposure_cap(
                weights,
                opb_similarity,
                max_cluster_weight=max_cluster_weight,
                preserve_total_weight=True,
            )
            if cluster_penalty_applied:
                opb_similarity = similarity_components(
                    opb_similarity_symbols,
                    risk_history,
                    weights=weights,
                    edge_threshold=cluster_edge_threshold,
                    threshold_quantile=cluster_threshold_quantile,
                )
        else:
            opb_similarity = {
                "schema_version": "similarity-evidence-v1",
                "method": "not_evaluated_empty_allocation",
                "components": [],
                "component_count": 0,
            }
            cluster_penalty_applied = False
        opb_candidate_diagnostics = dict(opb_sparse_evidence.get("candidate_diagnostics") or {})
        if opb_candidate_diagnostics:
            opb_candidate_diagnostics = {
                symbol: {
                    **diagnostic,
                    "final_weight": round(float(weights.get(symbol, 0.0) or 0.0), 10),
                    "opb_controller_diagnostics": True,
                }
                for symbol, diagnostic in opb_candidate_diagnostics.items()
            }
        allocation_result = {
            **opb_sparse_evidence,
            "weights": weights,
            "similarity_evidence": opb_similarity,
            "cluster_penalty_applied": cluster_penalty_applied,
            "max_cluster_weight": max_cluster_weight,
            "unallocated_cash_weight": round(max(0.0, 1.0 - sum(float(value or 0.0) for value in weights.values())), 10),
            "candidate_diagnostics": opb_candidate_diagnostics,
        }
    controller_effective = (
        "OnlinePortfolioBandit"
        if opb_packet and opb_packet.get("status") == "ok"
        else "SparseTangent" if controller == "OnlinePortfolioBandit" else controller
    )
    allocation_contract.update({
        "controller_requested": controller,
        "controller_effective": controller_effective,
        "opb_production_control_allowed": controller_effective == "OnlinePortfolioBandit" and not isolated_opb,
    })
    selected_by_symbol = {
        str(row.get("symbol") or "").strip(): row
        for row in eligible_rows
        if str(row.get("symbol") or "").strip()
    }
    authority_filtered_weights: dict[str, float] = {}
    for symbol, weight in weights.items():
        row = selected_by_symbol.get(str(symbol or "").strip())
        if not row:
            continue
        if _risk_overlay_blocks_allocation(row):
            row["promotion_blocked_reason"] = "risk_overlay_skip_post_optimizer"
            continue
        if allocation_mode == "formal_ml_buy_risk_budget_continuity" and not _formal_ml_buy_admission(row)[0]:
            row["promotion_blocked_reason"] = "formal_ml_buy_admission_failed_post_optimizer"
            continue
        authority_filtered_weights[str(symbol)] = float(weight)
    weights = authority_filtered_weights
    sector_by_symbol = {
        str(row.get("symbol") or "").strip(): str(row.get("sector") or "").strip()
        for row in scored
        if str(row.get("symbol") or "").strip()
    }
    weights, sector_cap_applied, sector_exposure_evidence = apply_categorical_exposure_cap(
        weights,
        sector_by_symbol,
        max_category_weight=sector_concentration_cap,
    )
    allocation_result = {
        **allocation_result,
        "weights": weights,
        "sector_exposure_cap_applied": sector_cap_applied,
        "sector_exposure_evidence": sector_exposure_evidence,
        "unallocated_cash_weight": round(
            max(0.0, 1.0 - sum(float(value or 0.0) for value in weights.values())),
            10,
        ),
    }
    shadow_dates = sorted({
        str(row.get("date") or row.get("prediction_date") or row.get("recommendation_date") or "")[:10]
        for row in allocation_candidates
        if str(row.get("date") or row.get("prediction_date") or row.get("recommendation_date") or "")[:10]
    })
    from services.paired_nav_intervention import active_intervention
    isolated_context = active_intervention()
    shadow_as_of_date = shadow_dates[-1] if shadow_dates else (
        None if isolated_context is not None else datetime.now(timezone.utc).date().isoformat())
    try:
        if isolated_context is not None:
            inherited_state = isolated_context.inherited_state
            portfolio_ml_inputs = {'status': 'not_requested_in_isolated_allocation', 'production_effect': False}
        else:
            inherited_state = load_inherited_paper_weights(
                allocation_candidates, as_of_date=shadow_as_of_date
            )
            portfolio_ml_inputs = build_portfolio_ml_shadow_inputs(
                allocation_candidates,
                as_of_date=shadow_as_of_date,
                inherited_state=inherited_state,
            )
    except Exception as exc:  # noqa: BLE001 - unavailable shadow inputs never block serving.
        inherited_state = {
            "status": "unavailable",
            "weights": {},
            "portfolio_value_twd": 1_000_000.0,
            "source": "portfolio_ml_shadow_input_error",
        }
        portfolio_ml_inputs = {
            "schema_version": "portfolio-ml-shadow-inputs-v1",
            "status": "shadow_observation_only",
            "production_effect": False,
            "promotion_eligible": False,
            "validation_blockers": ["portfolio_ml_input_load_error"],
            "error": str(exc),
        }
    try:
        rfs_shadow_packet = {'status': 'not_requested_in_isolated_allocation'} if isolated_context is not None else build_rfs_implementable_frontier_shadow(
            allocation_candidates,
            risk_history,
            incumbent_weights=weights,
            inherited_weights=inherited_state.get("weights") or {},
            portfolio_value_twd=float(inherited_state.get("portfolio_value_twd") or 1_000_000.0),
            portfolio_ml_inputs=portfolio_ml_inputs,
            max_weight=max_weight,
            risk_aversion=risk_aversion,
            l2_penalty=l2_penalty,
            as_of_date=shadow_as_of_date,
        )
    except Exception as exc:  # noqa: BLE001 - shadow failure must not affect incumbent.
        rfs_shadow_packet = {
            "schema_version": "portfolio-ml-implementable-frontier-shadow-v2",
            "method": "portfolio_ml_inspired_direct_weight_cost_aware_shadow",
            "status": "shadow_error",
            "production_effect": False,
            "promotion_eligible": False,
            "validation_blockers": ["shadow_builder_error"],
            "error": str(exc),
            "weights": {},
            "metrics": {},
            "cost_by_symbol": {},
        }
    allocation_contract["rfs_shadow_challenger"] = {
        "schema_version": rfs_shadow_packet.get("schema_version"),
        "method": rfs_shadow_packet.get("method"),
        "as_of_date": rfs_shadow_packet.get("as_of_date") or shadow_as_of_date,
        "status": rfs_shadow_packet.get("status"),
        "production_effect": False,
        "promotion_eligible": False,
        "packet_checksum": rfs_shadow_packet.get("packet_checksum"),
        "validation_blockers": rfs_shadow_packet.get("validation_blockers") or [],
        "candidate_pool_policy": rfs_shadow_packet.get("candidate_pool_policy"),
        "source_expected_return_candidate_count": (
            rfs_shadow_packet.get("source_expected_return_candidate_count") or 0
        ),
        "excluded_missing_adv_symbols": rfs_shadow_packet.get("excluded_missing_adv_symbols") or [],
        "metrics": rfs_shadow_packet.get("metrics") or {},
        "portfolio_ml_inputs": rfs_shadow_packet.get("portfolio_ml_inputs") or {},
        "research_components_not_yet_implemented": (
            rfs_shadow_packet.get("research_components_not_yet_implemented") or []
        ),
        "decision_role": "comparison_only",
    }
    if allocation_evidence_sink is not None:
        # Called only after all formal allocation constraints. A sink observes;
        # its return value cannot replace weights, owner, admission, or orders.
        allocation_evidence_sink({
            "schema_version": "formal-sparse-allocation-capture-v1",
            "allocation_candidates": allocation_candidates,
            **({'empty_pool_expected_return_sources': expected_return_identity_rows}
               if not allocation_candidates else {}),
            "allocation_contract": allocation_contract,
            "effective_weights": weights,
            "allocation_result": allocation_result,
            "opb_packet": opb_packet,
            "inherited_state": inherited_state,
            "sector_by_symbol": sector_by_symbol,
            "solver_settings": {
                "max_weight": max_weight, "max_cluster_weight": max_cluster_weight,
                "cluster_edge_threshold": cluster_edge_threshold,
                "cluster_threshold_quantile": cluster_threshold_quantile,
                "allocation_objective": effective_allocation_objective,
                "alpha_strength": alpha_strength, "risk_aversion": risk_aversion,
                "turnover_penalty": turnover_penalty, "l2_penalty": l2_penalty,
                "utility_iterations": utility_iterations,
                "utility_field": "allocation_utility", "utility_semantic": allocation_input_semantic,
            },
        })
    selected_symbols = set(weights)
    history_coverage = sum(1 for symbol in selected_symbols if risk_history.get(symbol))
    similarity_evidence = allocation_result.get("similarity_evidence") or {}
    objective_evidence = allocation_result.get("objective_evidence") or {}
    allocation_diagnostics_by_symbol = allocation_result.get("candidate_diagnostics") or {}
    cluster_penalty_applied = bool(allocation_result.get("cluster_penalty_applied"))
    cluster_evidence_by_symbol = {
        symbol: symbol_cluster_evidence(symbol, similarity_evidence)
        for symbol in candidate_evidence_by_symbol
    }
    sparse_diagnostics_base = {
        "candidate_count": len(allocation_candidates),
        "evaluated_candidate_count": len(optimizer_candidates),
        "candidate_pool_policy": allocation_result.get(
            "candidate_pool_policy",
            "full_eligible_pool_before_sparse_selection",
        ),
        "optimizer_evaluated_candidate_count": allocation_result.get(
            "evaluated_candidate_count",
            len(optimizer_candidates),
        ),
        "legacy_top_k_ignored": allocation_result.get("legacy_top_k_ignored", buy_signal_count),
        "allocation_capacity": None,
        "positive_edge_count": positive_edge_count,
        "positive_utility_count": positive_utility_count,
        "allocation_mode": allocation_mode,
        "allocation_input_semantic": allocation_input_semantic,
        "selected_count": len(selected_symbols),
        "zero_selection_allowed": True,
        "capacity_policy": (
            "endogenous_positive_marginal_utility_no_hard_top_k"
            if allocation_mode == "learned_expected_return_owner"
            else "full_formal_ml_buy_pool_inverse_volatility_no_hard_top_k"
        ),
        "return_history_candidate_count": len(return_history_candidate_symbols),
        "return_history_candidate_symbols": return_history_candidate_symbols,
        "controller": controller,
        "controller_packet_enabled": bool(opb_packet and opb_packet.get("status") == "ok"),
        "controller_status": opb_packet.get("status") if opb_packet else "not_configured",
        "controller_fallback_reason": opb_packet.get("error") if opb_packet else None,
        "controller_reward_ledger_samples": sum(
            int(float(row.get("samples") or 0))
            for row in (opb_reward_ledger or [])
            if isinstance(row, dict)
        ),
        "covariance_method": similarity_evidence.get("covariance_method"),
        "covariance_shrinkage": similarity_evidence.get("covariance_shrinkage"),
        "cluster_penalty_applied": cluster_penalty_applied,
        "max_cluster_weight": max_cluster_weight,
        "sector_concentration_cap": sector_concentration_cap,
        "sector_exposure_cap_applied": sector_cap_applied,
        "sector_exposure_evidence": sector_exposure_evidence,
        "strategy_concentration_cap": strategy_concentration_cap,
        "family_concentration_cap": family_concentration_cap,
        "unallocated_cash_weight": allocation_result.get("unallocated_cash_weight"),
        "similarity_component_count": similarity_evidence.get("component_count"),
        "effective_independent_count": similarity_evidence.get("effective_independent_count"),
        "pairwise_corr_max": similarity_evidence.get("pairwise_corr_max"),
        "cluster_edge_threshold": similarity_evidence.get("edge_threshold"),
        "cluster_edge_threshold_source": similarity_evidence.get("edge_threshold_source"),
        "allocation_objective": allocation_result.get("allocation_objective", allocation_objective),
        "objective_evidence": objective_evidence,
    }

    def _float_from_row(row: dict, keys: tuple[str, ...]) -> float | None:
        for key in keys:
            value = row.get(key)
            if value is None and isinstance(row.get("score_components"), dict):
                value = row["score_components"].get(key)
            if value is None:
                continue
            try:
                number = float(value)
            except (TypeError, ValueError):
                continue
            if math.isfinite(number):
                return number
        return None

    def _drawdown_state(risk_estimate: float, live_backtest_divergence: float | None) -> str:
        if live_backtest_divergence is not None and live_backtest_divergence >= 0.35:
            return "live_backtest_divergence_elevated"
        if risk_estimate >= 0.12:
            return "drawdown_risk_elevated"
        if risk_estimate > 0:
            return "normal"
        return "unknown"

    def _sparse_allocation_evidence(row: dict, *, selected: bool, weight: float | None = None) -> dict[str, Any]:
        symbol = str(row.get("symbol") or "").strip()
        evidence = candidate_evidence_by_symbol.get(symbol)
        rank = allocation_rank_by_symbol.get(symbol)
        expected_return_raw = (
            (evidence or {}).get("expected_return")
            if evidence
            else row.get("promotion_expected_return")
        )
        expected_return = _float_or_none(expected_return_raw) or 0.0
        allocation_utility = _float_or_none((evidence or {}).get("allocation_utility")) or 0.0
        allocation_utility_owner = str((evidence or {}).get("allocation_utility_owner") or "").strip()
        allocation_utility_semantic = str((evidence or {}).get("allocation_utility_semantic") or "").strip()
        risk_estimate = float((evidence or {}).get("risk_estimate") or 0.0)
        expected_return_payload = (
            (evidence or {}).get("expected_return_payload")
            if isinstance((evidence or {}).get("expected_return_payload"), dict)
            else row.get("_expected_return_payload") if isinstance(row.get("_expected_return_payload"), dict) else None
        )
        resolver = (
            (evidence or {}).get("allocator_edge_resolver")
            if isinstance((evidence or {}).get("allocator_edge_resolver"), dict)
            else row.get("_allocator_edge_resolver")
        )
        expected_return_owner = str((resolver or {}).get("expected_return_owner") or "").strip()
        if expected_return_owner == "risk_abstention":
            expected_return = 0.0
            expected_return_raw = 0.0
        allocator_ev_fusion_payload = (
            expected_return_payload
            if expected_return_owner == "allocator_ev_fusion"
            or str((expected_return_payload or {}).get("expected_return_owner") or "").strip() == "allocator_ev_fusion"
            else None
        )
        if allocator_ev_fusion_payload is None and isinstance(row.get("allocator_ev_fusion"), dict):
            allocator_ev_fusion_payload = row["allocator_ev_fusion"]
        l4_alpha_ev_payload = (
            allocator_ev_fusion_payload.get("l4_alpha_ev")
            if isinstance(allocator_ev_fusion_payload, dict) and isinstance(allocator_ev_fusion_payload.get("l4_alpha_ev"), dict)
            else None)
        if l4_alpha_ev_payload is None and isinstance(row.get("l4_alpha_ev"), dict):
            l4_alpha_ev_payload = row["l4_alpha_ev"]
        market_heat_score = _float_from_row(row, ("market_heat_score",))
        market_heat_expected_return = _float_from_row(row, ("market_heat_expected_return",))
        single_name_weight = round(float(weight or 0.0), 8)
        live_backtest_divergence = _float_from_row(row, ("live_backtest_divergence", "live_vs_backtest_divergence"))
        turnover_pressure = _float_from_row(row, ("turnover_pressure", "turnover", "expected_turnover"))
        positive_expected_edge = (
            expected_return_owner in {"l4_alpha_ev", "allocator_ev_fusion"}
            and expected_return > 0.0
        )
        positive_allocation_utility = allocation_utility > 0.0
        utility_diagnostics = (
            allocation_diagnostics_by_symbol.get(symbol)
            if isinstance(allocation_diagnostics_by_symbol, dict)
            else None
        ) or {}
        marginal_utility = _float_or_none(utility_diagnostics.get("marginal_utility"))
        if selected and positive_expected_edge:
            selection_reason = "selected_positive_edge_sparse_weight"
        elif selected:
            selection_reason = "selected_formal_ml_buy_inverse_volatility_weight"
        elif symbol and symbol not in candidate_evidence_by_symbol:
            selection_reason = "not_eligible_for_sparse_input"
        elif not positive_allocation_utility:
            selection_reason = (
                "no_positive_expected_return"
                if allocation_mode == "learned_expected_return_owner"
                else "formal_ml_buy_admission_failed"
            )
        elif cluster_penalty_applied:
            selection_reason = "positive_utility_but_zero_weight_due_to_correlation"
        elif marginal_utility is not None and marginal_utility <= 0:
            selection_reason = "positive_utility_but_nonpositive_marginal_utility"
        elif positive_expected_edge:
            selection_reason = "positive_edge_but_zero_weight_due_to_better_alternative"
        else:
            selection_reason = "formal_ml_buy_admitted_but_zero_weight_after_risk_constraints"
        sparse_weight_state = (
            "selected_positive_sparse_weight"
            if selected and single_name_weight > 0
            else "zero_sparse_weight_after_inverse_risk"
        )
        cluster_evidence = cluster_evidence_by_symbol.get(symbol) or {}
        rfs_weights = rfs_shadow_packet.get("weights") if isinstance(rfs_shadow_packet.get("weights"), dict) else {}
        rfs_costs = rfs_shadow_packet.get("cost_by_symbol") if isinstance(rfs_shadow_packet.get("cost_by_symbol"), dict) else {}
        rfs_weight = _float_or_none(rfs_weights.get(symbol)) or 0.0
        rfs_cost = rfs_costs.get(symbol) if isinstance(rfs_costs.get(symbol), dict) else {}

        return {
            "eligible_for_sparse": symbol in candidate_evidence_by_symbol,
            "allocation_rank": rank,
            "allocation_rank_policy": "diagnostic_only_not_capacity_gate",
            "sparse_weight_state": sparse_weight_state,
            "expected_return": round(expected_return, 10),
            "expected_return_source": (
                (resolver or {}).get("expected_return_source")
                if expected_return_owner == "risk_abstention"
                else (evidence or {}).get("expected_return_source")
            )
            or row.get("promotion_expected_return_source"),
            "expected_return_owner": expected_return_owner or None,
            "allocation_utility": round(allocation_utility, 10),
            "allocation_utility_owner": allocation_utility_owner or None,
            "allocation_utility_contract_version": (evidence or {}).get("allocation_utility_contract_version"),
            "allocation_utility_semantic": allocation_utility_semantic or None,
            "selection_allocation_utility": (evidence or {}).get("selection_allocation_utility"),
            "allocator_edge_resolver": resolver,
            "promotion_conditional_admission": bool(
                (evidence or {}).get("promotion_conditional_admission")
                or row.get("promotion_conditional_admission")
            ),
            "promotion_conditional_admission_policy": (
                (evidence or {}).get("promotion_conditional_admission_policy")
                or row.get("promotion_conditional_admission_policy")
            ),
            "promotion_static_min_expected_return": (
                (evidence or {}).get("promotion_static_min_expected_return")
                or row.get("promotion_static_min_expected_return")
            ),
            "expected_return_uncertainty_adjustment": (
                (evidence or {}).get("expected_return_uncertainty_adjustment")
                or row.get("_expected_return_uncertainty_adjustment")
            ),
            "expected_return_abstention": row.get("_expected_return_abstention"),
            "allocator_ev_fusion": allocator_ev_fusion_payload,
            "allocator_ev_fusion_diagnostic": allocator_ev_fusion_payload if isinstance(allocator_ev_fusion_payload, dict) else {
                "status": "not_evaluated",
                "reason": "artifact_missing_or_candidate_not_materialized",
                "diagnostic_role": "coverage_marker_not_expected_return_owner",
            },
            "l4_alpha_ev": l4_alpha_ev_payload,
            "market_heat_score": None if market_heat_score is None else round(market_heat_score, 6),
            "market_heat_expected_return": (
                None if market_heat_expected_return is None else round(market_heat_expected_return, 10)
            ),
            "positive_expected_edge": positive_expected_edge,
            "positive_allocation_utility": positive_allocation_utility,
            "risk_estimate": round(risk_estimate, 10),
            "risk_estimate_source": (evidence or {}).get("risk_estimate_source"),
            "single_name_weight": single_name_weight,
            "single_name_weight_limit": max_weight,
            "drawdown_state": _drawdown_state(risk_estimate, live_backtest_divergence),
            "live_backtest_divergence": None if live_backtest_divergence is None else round(live_backtest_divergence, 6),
            "turnover_pressure": None if turnover_pressure is None else round(turnover_pressure, 6),
            "selection_reason": selection_reason,
            "sparse_input_blocked_reason": row.get("promotion_blocked_reason"),
            "promotion_blocked_forecast_pct": row.get("promotion_blocked_forecast_pct"),
            "promotion_blocked_forecast_pct_source": row.get("promotion_blocked_forecast_pct_source"),
            "promotion_blocked_expected_return": row.get("promotion_blocked_expected_return"),
            "promotion_blocked_expected_return_source": row.get("promotion_blocked_expected_return_source"),
            "promotion_blocked_min_expected_return": row.get("promotion_blocked_min_expected_return"),
            "promotion_blocked_ml_edge": row.get("promotion_blocked_ml_edge"),
            "promotion_blocked_min_ml_edge": row.get("promotion_blocked_min_ml_edge"),
            "optimizer_objective": utility_diagnostics.get(
                "optimizer_objective",
                allocation_result.get("allocation_objective", allocation_objective),
            ),
            "alpha_utility": utility_diagnostics,
            "cluster_id": cluster_evidence.get("cluster_id"),
            "cluster_size": cluster_evidence.get("cluster_size"),
            "cluster_exposure": cluster_evidence.get("cluster_exposure"),
            "cluster_pairwise_corr_max": cluster_evidence.get("pairwise_corr_max"),
            "max_cluster_weight": max_cluster_weight,
            "pairwise_corr_max": similarity_evidence.get("pairwise_corr_max"),
            "covariance_method": similarity_evidence.get("covariance_method"),
            "covariance_shrinkage": similarity_evidence.get("covariance_shrinkage"),
            "cluster_penalty_applied": cluster_penalty_applied,
            "rfs_shadow_challenger": {
                **allocation_contract["rfs_shadow_challenger"],
                "status": rfs_shadow_packet.get("status"),
                "production_effect": False,
                "promotion_eligible": False,
                "incumbent_sparse_weight": single_name_weight,
                "challenger_aim_weight": round(rfs_weight, 10),
                "delta_weight": rfs_cost.get("delta_weight"),
                "estimated_incremental_cost": rfs_cost.get("estimated_cost"),
                "adv_twd": rfs_cost.get("adv_twd"),
                "packet_checksum": rfs_shadow_packet.get("packet_checksum"),
            },
            "sparse_diagnostics": {
                **sparse_diagnostics_base,
                "allocation_weight": single_name_weight,
            },
        }

    for symbol, weight in weights.items():
        row = selected_by_symbol.get(symbol)
        if not row:
            continue
        _preserve_signal_raw(row)
        row["signal"] = "BUY"
        row["signal_source"] = "sparse_tangent_inverse_risk"
        row["has_buy_signal"] = 1
        row["confidence"] = max(float(row.get("confidence") or 0.0), confidence_floor)
        row["allocation_weight"] = round(float(weight), 8)
        row["ranking_promoted"] = False
        row["sparse_tangent_selected"] = True
        alpha_allocation = row.get("alpha_allocation") if isinstance(row.get("alpha_allocation"), dict) else {}
        row["alpha_allocation"] = {
            **alpha_allocation,
            **allocation_contract,
            "selected": True,
            "controller": controller_effective,
            "allocation_weight": round(float(weight), 8),
            "return_history_coverage": history_coverage,
            "return_history_symbols": sorted(symbol for symbol in selected_symbols if risk_history.get(symbol)),
            **_sparse_allocation_evidence(row, selected=True, weight=float(weight)),
            "potential_buy": False,
            "opb_controller": {
                "enabled": bool(opb_packet and opb_packet.get("status") == "ok"),
                "status": opb_packet.get("status") if opb_packet else "not_configured",
                "fallback_reason": opb_packet.get("error") if opb_packet else None,
                "fallback_engine": opb_packet.get("fallback_engine") if opb_packet else None,
                "stage": opb_packet.get("stage") if opb_packet else None,
                "allocation_role": opb_packet.get("allocation_role") if opb_packet else None,
                "selection_policy": opb_packet.get("selection_policy") if opb_packet else None,
                "selected_arm": opb_packet.get("selected_arm") if opb_packet else None,
            },
        }
        watch_points = row.get("watch_points")
        if not isinstance(watch_points, list):
            watch_points = []
        watch_points.append(f"allocation:sparse_tangent_inverse_risk:{round(float(weight), 6)}")
        row["watch_points"] = watch_points

    for row in scored:
        if row.get("symbol") in selected_symbols:
            continue
        alpha_allocation = row.get("alpha_allocation")
        if isinstance(alpha_allocation, dict) or id(row) in eligible_row_ids or row.get("promotion_blocked_reason"):
            symbol = str(row.get("symbol") or "").strip()
            allocation_evidence = _sparse_allocation_evidence(
                row,
                selected=False,
                weight=float(weights.get(symbol, 0.0) or 0.0),
            )
            is_optimizer_potential_buy = _is_sparse_potential_buy_evidence(allocation_evidence)
            observation_evidence = None
            is_potential_buy = is_optimizer_potential_buy
            row["alpha_allocation"] = {
                **(alpha_allocation if isinstance(alpha_allocation, dict) else {}),
                **allocation_contract,
                "selected": False,
                "controller": controller_effective,
                **allocation_evidence,
                "potential_buy": is_potential_buy,
                **(observation_evidence or {}),
            }
            if is_potential_buy:
                _preserve_signal_raw(row)
                row["signal"] = POTENTIAL_BUY_SIGNAL
                row["signal_source"] = (
                    "sparse_tangent_inverse_risk_potential_buy"
                    if is_optimizer_potential_buy
                    else "formal_ml_observation_potential_buy"
                )
                row["has_buy_signal"] = 0
                row["ranking_promoted"] = False
                row["sparse_tangent_selected"] = False
                row["alpha_allocation"]["potential_buy_policy"] = (
                    POTENTIAL_BUY_POLICY if is_optimizer_potential_buy else OBSERVATIONAL_POTENTIAL_BUY_POLICY
                )
                row["alpha_allocation"]["potential_buy_reason"] = (
                    POTENTIAL_BUY_SELECTION_REASON if is_optimizer_potential_buy else OBSERVATIONAL_POTENTIAL_BUY_SELECTION_REASON
                )
                if is_optimizer_potential_buy:
                    row["alpha_allocation"]["potential_buy_min_expected_return"] = POTENTIAL_BUY_MIN_EXPECTED_RETURN
                watch_points = row.get("watch_points")
                if not isinstance(watch_points, list):
                    watch_points = []
                watch_points.append(
                    "allocation:potential_buy:positive_edge_zero_weight"
                    if is_optimizer_potential_buy
                    else "allocation:potential_buy:formal_ml_awaiting_validated_expected_return"
                )
                row["watch_points"] = watch_points

    logger.info(
        "[Ranking] sparse_tangent_inverse_risk selected "
        f"{len(selected_symbols)}/{buy_signal_count} capacity BUY rows: {sorted(selected_symbols)}"
    )
    return scored


def apply_sparse_tangent_allocation(
    recommendations: list[dict],
    ranking_config: dict,
    ensemble_v2_cfg: dict | None = None,
    regime_label: str | None = None,
    regime_surface: dict | None = None,
    alpha_policy: dict | None = None,
    return_history: dict[str, list[float]] | None = None,
    opb_reward_ledger: list[dict[str, Any]] | None = None,
    allocation_evidence_sink: Callable[[dict[str, Any]], None] | None = None,
) -> list[dict]:
    """Run the production allocation owner after Score V2 + ML ranking.

    Legacy top-K promotion is retired. BUY rows are now owned by
    sparse_tangent_inverse_risk, optionally controlled by OnlinePortfolioBandit.
    """
    if not ranking_config or not ranking_config.get("enabled", True):
        for row in recommendations:
            row.setdefault("ml_advisory", {"signal": row.get("signal"), "role": "advisory_only"})
            row.setdefault("signal_raw", row.get("signal"))
            row["signal"] = "HOLD"
            row["signal_source"] = "l4_allocation_disabled"
            row["has_buy_signal"] = 0
            row["sparse_tangent_selected"] = False
            row["allocation_weight"] = 0.0
            row["alpha_allocation"] = {"selected": False, "allocation_weight": 0.0,
                "expected_return_owner": "risk_abstention", "selection_reason": "l4_allocation_disabled"}
            if isinstance(row.get("score_components"), dict):
                row["score_components"]["mlAdvisory"] = row["ml_advisory"]
        return recommendations

    distribution = (alpha_policy or {}).get('l4Distribution')
    if distribution is not None:
        from services.l4_distribution_runtime import run as run_distribution
        return run_distribution(recommendations, distribution,
            return_history=return_history or {}, reward_ledger=opb_reward_ledger or [],
            evidence_sink=allocation_evidence_sink)

    policy = normalize_alpha_policy(alpha_policy)
    promote_min_conf = ranking_config.get("promoteMinConf", 0.60)
    effective_boost = float(promote_min_conf)

    promotion_weights = ranking_config.get("scoreV2PromotionWeights") or {}
    score_v2_weight = float(promotion_weights.get("scoreV2", 0.80))
    ml_conf_weight = float(promotion_weights.get("mlConfidence", 0.15))
    signal_tier_weight = float(promotion_weights.get("signalTier", 0.05))
    weight_total = max(1e-9, score_v2_weight + ml_conf_weight + signal_tier_weight)

    # Compute combined_score for each.
    scored = []
    for r in recommendations:
        _require_canonical_score_v2_components(r)
        score_v2_norm = min(1.0, _score_v2_final_score_for_ranking(r) / 100.0)
        ml_conf = max(0.0, min(1.0, r.get("confidence") or 0))
        tier = _signal_tier(r.get("signal"))
        combined = (
            (score_v2_weight * score_v2_norm)
            + (ml_conf_weight * ml_conf)
            + (signal_tier_weight * tier)
        ) / weight_total
        r["_combined_score"] = combined
        r["_combined_score_source"] = "score_v2_final_score_plus_ml_tiebreak"
        scored.append(r)

    if _allocation_method(policy) != "sparse_tangent_inverse_risk":
        raise ValueError(
            "legacy_topk_allocation_retired: "
            "production recommendations require sparse_tangent_inverse_risk"
        )

    allocated = regime_aware_allocate(
        scored,
        regime_label,
        slate_size=len(scored),
        policy=policy,
        regime_surface=regime_surface,
    )
    return _apply_sparse_tangent_buy_selection(
        allocated,
        ranking_config,
        policy,
        confidence_floor=effective_boost,
        return_history=return_history,
        opb_reward_ledger=opb_reward_ledger,
        allocation_evidence_sink=allocation_evidence_sink,
    )


# ?????????????????????????????????????????????????????????????????????????????
# D1 writers
# ?????????????????????????????????????????????????????????????????????????????

def _build_ensemble_serving_row(symbol: str, stock_id: int, data: dict) -> tuple[dict[str, Any] | None, str, str, str | None, str, int]:
    """Build sanitized ensemble payload and price levels shared by Paper serving and Learning projection."""
    feature_version = _require_prediction_feature_version(str(symbol), data)
    sanitized_count = 0
    authority = data.get("active8_action_authority")
    observation_only = (
        isinstance(authority, dict)
        and authority.get("schema_version") == "active8-action-authority-v1"
        and authority.get("mode") == "evidence_only_no_action"
        and authority.get("buy_authorized") is False
        and authority.get("production_effect") is False
    )
    ev2 = data.get("ensemble_v2")
    if observation_only:
        if ev2 is not None:
            raise ValueError(f"active8_evidence_only_ensemble_must_be_absent:{symbol}")
        ev2 = {}
        ev2_signal = "NO_SIGNAL"
        ev2_signal_source = "active8_evidence_only_no_promoted_ensemble"
    else:
        if not isinstance(ev2, dict) or not ev2.get("signal"):
            raise ValueError(f"active8_ensemble_evidence_required:{symbol}")
        ev2_signal = str(ev2["signal"])
        ev2_signal_source = ev2.get("signal_source") or "active8_ensemble_artifact"
    raw_signal = ev2_signal
    if raw_signal == "NO_SIGNAL":
        trade_signal = None
    elif _is_formal_buy_signal(raw_signal):
        trade_signal = "buy"
    elif "SELL" in raw_signal:
        trade_signal = "sell"
    else:
        trade_signal = "hold"

    forecast_payload, replaced = _sanitize_non_finite({
        "signal": raw_signal,
        "base_evidence_signal": data.get("signal"),
        "ensemble_v2": ev2,
        "nav_inference_execution": data.get('nav_inference_execution'),
        "signal_source": ev2_signal_source,
        "alpha_context": data.get("alpha_context"),
        "alpha_allocation": data.get("alpha_allocation"),
        "l4_alpha_ev": data.get("l4_alpha_ev") or data.get("alpha_ev") or data.get("alpha_ev_prediction"),
        "core_ml_evidence": data.get("core_ml_evidence") or data.get("core_ml_gate"),
        "core_ml_gate": data.get("core_ml_gate") or data.get("core_ml_evidence"),
        "core_family_vote": data.get("core_family_vote"),
        "gnn": data.get("gnn"),
        "timesfm": data.get("timesfm"),
        "timesfm_sidecar": _timesfm_sidecar_payload(data),
        "state_space_overlays": _state_space_overlay_payload(data),
        "formal_layer3_blockers": data.get("formal_layer3_blockers"),
        "formal_layer3_contract": data.get("formal_layer3_contract"),
        "model_score_lineage": _ensemble_row_score_lineage(data.get("model_score_lineage")),
        "pipeline_recovery_lineage": data.get("pipeline_recovery_lineage"),
        "feature_schema": data.get("feature_schema"),
        "feature_count": data.get("feature_count"),
        "feature_version": data.get("feature_version"),
        "models": data.get("models"),
        "forecasts": data.get("forecasts"),
        "arf_features": data.get("arf_features"),
        "dispersion_diagnostics": data.get("dispersion_diagnostics"),
        "stock_meta": _enrich_stock_meta_with_segment_policy(data.get("stock_meta")),
    })
    sanitized_count += replaced
    forecast_data = json.dumps(forecast_payload, ensure_ascii=False)
    entry_price, replaced = _sanitize_non_finite(data.get("entry_price"))
    sanitized_count += replaced
    stop_loss, replaced = _sanitize_non_finite(data.get("stop_loss"))
    sanitized_count += replaced
    target1, replaced = _sanitize_non_finite(data.get("target1"))
    sanitized_count += replaced
    target2, replaced = _sanitize_non_finite(data.get("target2"))
    sanitized_count += replaced

    ensemble_row = None if observation_only else {
        "stock_id": int(stock_id),
        "entry_price": entry_price,
        "stop_loss": stop_loss,
        "target1": target1,
        "target2": target2,
        "forecast_data": forecast_data,
        "ev2": ev2,
    }
    return ensemble_row, feature_version, raw_signal, trade_signal, forecast_data, sanitized_count


def serving_predictions_checksum(rows: list[dict[str, Any]]) -> str:
    """Deterministic SHA-256 aligned bit-for-bit with Worker premarketPublicationReceipt.ts."""
    from services.premarket_pipeline import worker_digest

    canonical = [
        {
            "stock_id": int(row["stock_id"]),
            "entry_price": row.get("entry_price"),
            "stop_loss": row.get("stop_loss"),
            "target1": row.get("target1"),
            "target2": row.get("target2"),
            "forecast_data": str(row["forecast_data"]),
        }
        for row in sorted(rows, key=lambda item: int(item["stock_id"]))
    ]
    return worker_digest(canonical)


DEFAULT_SERVING_PREDICTIONS_RETENTION_DAYS = 14


def compute_serving_predictions_cutoff_date(
    run_date: str,
    retention_days: int = DEFAULT_SERVING_PREDICTIONS_RETENTION_DAYS,
) -> str:
    """Compute exclusive YYYY-MM-DD cutoff (`prediction_date < cutoff_date`) for retention pruning."""
    if type(retention_days) is not int or retention_days < 1:
        raise ValueError("premarket_serving_predictions_retention_invalid")
    return (date.fromisoformat(run_date) - timedelta(days=retention_days)).isoformat()


def prune_premarket_serving_predictions(
    *,
    cutoff_date: str,
    paper_writer: Callable[[list[tuple[str, list[Any]]]], dict] | None = None,
) -> dict[str, Any]:
    """Delete expired Paper `premarket_serving_predictions_v1` rows older than `cutoff_date`.

    Uses the table's `PRIMARY KEY (prediction_date, stock_id)` left-prefix index
    for an indexed range delete (PG-compatible, zero table scan).
    """
    if date.fromisoformat(cutoff_date).isoformat() != cutoff_date:
        raise ValueError("premarket_serving_predictions_cutoff_invalid")
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    p_writer = paper_writer or PAPER_D1_CLIENT.batch_execute
    statements = [(
        "DELETE FROM premarket_serving_predictions_v1 WHERE prediction_date < ?",
        [cutoff_date],
    )]
    with with_domain_transaction(
        "paper",
        [advisory_lock("paper", "paper:premarket_serving_predictions")],
    ):
        ack = p_writer(statements)
    if (
        not isinstance(ack, dict)
        or type(ack.get("success_count")) is not int
        or type(ack.get("error_count")) is not int
        or ack["success_count"] != 1
        or ack["error_count"] != 0
        or ack.get("partial_failure")
    ):
        raise RuntimeError("premarket_serving_predictions_prune_incomplete")
    return {"cutoff_date": cutoff_date, "status": "pruned"}


def write_serving_predictions_to_paper(
    *,
    predictions: dict[str, dict],
    stock_id_map: dict[str, int],
    run_date: str,
    producer_run_id: str,
    paper_query: Callable[[str, list[Any]], list[dict]] | None = None,
    paper_writer: Callable[[list[tuple[str, list[Any]]]], dict] | None = None,
    execution_sink: Callable[[dict], None] | None = None,
    retention_days: int | None = DEFAULT_SERVING_PREDICTIONS_RETENTION_DAYS,
) -> dict[str, Any]:
    """Write authoritative ensemble rows to Paper `premarket_serving_predictions_v1` and verify readback.

    Fail-closed (Wei AQ-1 Option A'): any Paper write, readback, checksum, or
    `active8_nav_execution` timing/checksum failure raises before plan publication.
    """
    from services.active8_nav_execution import pending_execution_receipt, read_serving_execution

    if not run_date or not producer_run_id:
        raise ValueError("premarket_serving_predictions_identity_missing")
    nav_execution = pending_execution_receipt(predictions)
    if nav_execution is not None and nav_execution["run_date"] != run_date:
        raise ValueError("active8_nav_execution_write_date_mismatch")

    p_query = paper_query or PAPER_D1_CLIENT.query
    p_writer = paper_writer or PAPER_D1_CLIENT.batch_execute

    expected_rows: list[dict[str, Any]] = []
    for symbol, data in predictions.items():
        if data.get("error"):
            continue
        stock_id = stock_id_map.get(symbol)
        if not stock_id:
            continue
        ensemble_row, *_ = _build_ensemble_serving_row(symbol, int(stock_id), data)
        if ensemble_row is not None:
            expected_rows.append(ensemble_row)

    if not expected_rows:
        return {
            "count": 0,
            "checksum": serving_predictions_checksum([]),
            "generated_at_by_stock": {},
            "nav_observation": None,
        }

    expected_rows.sort(key=lambda item: int(item["stock_id"]))
    expected_checksum = serving_predictions_checksum(expected_rows)
    execution_checksum = nav_execution["execution_checksum"] if nav_execution is not None else None
    safe_ids = sorted({int(r["stock_id"]) for r in expected_rows})

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    # Bounded daily serving predictions replacement (<= ~100 symbols/day, <= 5s lock_timeout).
    with with_domain_transaction(
        "paper",
        [advisory_lock("paper", "paper:premarket_serving_predictions")],
    ):
        existing_paper = p_query(
            "SELECT stock_id FROM premarket_serving_predictions_v1 WHERE prediction_date=?",
            [run_date],
        )
        stale_ids = sorted({
            int(r["stock_id"])
            for r in (existing_paper or [])
            if r.get("stock_id") is not None and int(r["stock_id"]) not in safe_ids
        })

        statements: list[tuple[str, list[Any]]] = []
        for chunk in _chunked(stale_ids):
            placeholders = ",".join("?" for _ in chunk)
            statements.append((
                f"DELETE FROM premarket_serving_predictions_v1 WHERE prediction_date=? AND stock_id IN ({placeholders})",
                [run_date, *chunk],
            ))
        upsert_sql = (
            "INSERT INTO premarket_serving_predictions_v1("
            "prediction_date,stock_id,producer_run_id,model_name,"
            "entry_price,stop_loss,target1,target2,forecast_data,execution_checksum"
            ") VALUES(?,?,?,'ensemble',?,?,?,?,?,?) "
            "ON CONFLICT(prediction_date,stock_id) DO UPDATE SET "
            "producer_run_id=excluded.producer_run_id,"
            "model_name=excluded.model_name,"
            "entry_price=excluded.entry_price,"
            "stop_loss=excluded.stop_loss,"
            "target1=excluded.target1,"
            "target2=excluded.target2,"
            "forecast_data=excluded.forecast_data,"
            "execution_checksum=excluded.execution_checksum,"
            "generated_at=CURRENT_TIMESTAMP"
        )
        for row in expected_rows:
            statements.append((
                upsert_sql,
                [
                    run_date,
                    int(row["stock_id"]),
                    producer_run_id,
                    row["entry_price"],
                    row["stop_loss"],
                    row["target1"],
                    row["target2"],
                    row["forecast_data"],
                    execution_checksum,
                ],
            ))

        retention_cutoff_date: str | None = None
        if retention_days is not None:
            retention_cutoff_date = compute_serving_predictions_cutoff_date(run_date, retention_days)
            statements.append((
                "DELETE FROM premarket_serving_predictions_v1 WHERE prediction_date < ?",
                [retention_cutoff_date],
            ))

        ack = p_writer(statements)
        if (
            not isinstance(ack, dict)
            or type(ack.get("success_count")) is not int
            or type(ack.get("error_count")) is not int
            or ack["success_count"] != len(statements)
            or ack["error_count"] != 0
            or ack.get("partial_failure")
        ):
            raise RuntimeError("premarket_serving_predictions_paper_write_incomplete")

        readback = p_query(
            "SELECT stock_id, model_name, entry_price, stop_loss, target1, target2, "
            "forecast_data, execution_checksum, generated_at "
            "FROM premarket_serving_predictions_v1 "
            "WHERE prediction_date=? AND producer_run_id=? ORDER BY stock_id",
            [run_date, producer_run_id],
        )
        if (
            len(readback) != len(expected_rows)
            or any(r.get("model_name") != "ensemble" for r in readback)
            or serving_predictions_checksum(readback) != expected_checksum
        ):
            raise RuntimeError("premarket_serving_predictions_paper_readback_mismatch")

    generated_at_by_stock = {
        int(row["stock_id"]): str(row["generated_at"])
        for row in readback
    }
    if any(not ts.strip() for ts in generated_at_by_stock.values()):
        raise RuntimeError("premarket_serving_predictions_generated_at_missing")

    nav_observation = None
    if nav_execution is not None:
        nav_observation = read_serving_execution(query=p_query, receipt=nav_execution)
        if nav_observation.get("readback_verified") is not True:
            raise ValueError("active8_nav_execution_paper_readback_failed")
        if execution_sink is not None:
            execution_sink(nav_observation)

    logger.info(
        "[recommendation_service] Wrote & verified %d serving ensemble rows in Paper D1 checksum=%s",
        len(readback),
        expected_checksum[:12],
    )
    return {
        "count": len(readback),
        "checksum": expected_checksum,
        "generated_at_by_stock": generated_at_by_stock,
        "nav_observation": nav_observation,
        "retention_cutoff_date": retention_cutoff_date,
    }


def write_predictions_to_d1(
    predictions: dict[str, dict],
    stock_id_map: dict[str, int],
    run_date: str | None = None,
    *, execution_sink: Callable[[dict], None] | None = None,
    probability_table: dict | None = None,
    generated_at_by_stock: dict[int, str] | None = None,
    allow_outbox_defer: bool = False,
    producer_run_id: str | None = None,
    prune_stock_ids: list[int] | None = None,
    outbox_client=None,
    write_status_sink: Callable[[dict[str, Any]], None] | None = None,
    paper_query: Callable[[str, list], list[dict[str, Any]]] | None = None,
    paper_writer: Callable[[list[tuple[str, list[Any]]]], Any] | None = None,
    serving_result_sink: Callable[[dict[str, Any]], None] | None = None,
) -> int:
    """
    Write predictions table.
    predictions: {symbol: ml_result}
    stock_id_map: {symbol: stock_id} from active stocks

    When paper_query and paper_writer are supplied (Wei AQ-1 Option A'), writes and
    verifies Paper D1 premarket_serving_predictions_v1 FIRST (fail-closed), then
    persists Learning D1 evidence projection (deferring to GCS outbox on failure when
    allow_outbox_defer=True).
    """
    from services.active8_nav_execution import pending_execution_receipt, read_execution
    from services.learning_write_outbox import (
        INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL,
        classify_learning_write_error,
        enqueue_predictions,
    )
    from services.r33_probability_table import probability_for_view
    nav_execution = pending_execution_receipt(predictions)
    if nav_execution is not None and nav_execution['run_date'] != run_date:
        raise ValueError('active8_nav_execution_write_date_mismatch')
    paper_authority_written = False
    if paper_query is not None or paper_writer is not None:
        if paper_query is None or paper_writer is None:
            raise ValueError('paper_serving_predictions_client_incomplete')
        if not run_date or not producer_run_id:
            raise ValueError('paper_serving_predictions_identity_missing')
        serving_result = write_serving_predictions_to_paper(
            predictions=predictions,
            stock_id_map=stock_id_map,
            run_date=run_date,
            producer_run_id=producer_run_id,
            paper_query=paper_query,
            paper_writer=paper_writer,
            execution_sink=execution_sink,
        )
        paper_authority_written = True
        if serving_result_sink is not None:
            serving_result_sink(serving_result)
        generated_at_by_stock = serving_result["generated_at_by_stock"]
    use_explicit_ts = generated_at_by_stock is not None or allow_outbox_defer
    fallback_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    statements: list[tuple[str, list[Any]]] = []
    outbox_rows: list[dict[str, Any]] = []
    delete_stock_ids: list[int] = []
    inserted_rows = 0
    for symbol, data in predictions.items():
        if data.get("error"):
            continue
        stock_id = stock_id_map.get(symbol)
        if not stock_id:
            continue
        stock_id = int(stock_id)
        delete_stock_ids.append(stock_id)
        authority = data.get("active8_action_authority")
        observation_only = (
            isinstance(authority, dict)
            and authority.get("schema_version") == "active8-action-authority-v1"
            and authority.get("mode") == "evidence_only_no_action"
            and authority.get("buy_authorized") is False
            and authority.get("production_effect") is False
        )
        ensemble_row, feature_version, raw_signal, trade_signal, forecast_data, sanitized_count = (
            _build_ensemble_serving_row(symbol, stock_id, data)
        )
        skipped_model_rows: list[str] = []
        ev2 = ensemble_row["ev2"] if ensemble_row is not None else {}
        entry_price = ensemble_row["entry_price"] if ensemble_row is not None else _sanitize_non_finite(data.get("entry_price"))[0]
        stop_loss = ensemble_row["stop_loss"] if ensemble_row is not None else _sanitize_non_finite(data.get("stop_loss"))[0]
        target1 = ensemble_row["target1"] if ensemble_row is not None else _sanitize_non_finite(data.get("target1"))[0]
        target2 = ensemble_row["target2"] if ensemble_row is not None else _sanitize_non_finite(data.get("target2"))[0]
        row_generated_at = (
            (generated_at_by_stock or {}).get(stock_id) or fallback_ts
            if use_explicit_ts
            else None
        )

        delete_date_sql, delete_date_params = _prediction_delete_date_expr(run_date)
        # H2: delete stale before insert
        statements.append((
            f"DELETE FROM predictions WHERE {COL_STOCK_ID}=? AND {COL_MODEL_NAME}='ensemble' "
            f"AND {delete_date_sql}",
            [stock_id, *delete_date_params],
        ))
        statements.append((
            f"DELETE FROM predictions WHERE {COL_STOCK_ID}=? AND {COL_MODEL_NAME}!='ensemble' "
            f"AND {delete_date_sql}",
            [stock_id, *delete_date_params],
        ))
        if not observation_only:
            dir_acc = probability_for_view(probability_table, ev2)
            if use_explicit_ts:
                statements.append((
                    INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL,
                    [
                        stock_id,
                        "ensemble",
                        row_generated_at,
                        run_date,
                        14,
                        dir_acc,
                        forecast_data,
                        entry_price,
                        stop_loss,
                        target1,
                        target2,
                        trade_signal,
                        feature_version,
                        raw_signal,
                    ],
                ))
            else:
                statements.append((
                    INSERT_PREDICTIONS_SQL,
                    [
                        stock_id,
                        run_date,
                        14,
                        dir_acc,   # direction_accuracy
                        forecast_data,
                        entry_price,
                        stop_loss,
                        target1,
                        target2,
                        trade_signal,
                        feature_version,
                        raw_signal,
                    ],
                ))
            if allow_outbox_defer:
                outbox_rows.append({
                    "stock_id": stock_id,
                    "model_name": "ensemble",
                    "generated_at": row_generated_at,
                    "prediction_date": run_date,
                    "horizon": 14,
                    "direction_accuracy": dir_acc,
                    "forecast_data": forecast_data,
                    "entry_price": entry_price,
                    "stop_loss": stop_loss,
                    "target1": target1,
                    "target2": target2,
                    "trade_signal": trade_signal,
                    "feature_version": feature_version,
                    "signal_raw": raw_signal,
                })
            inserted_rows += 1

        # 2026-04-19 ML_POOL Stage 2: per-model rows for weekly IC tracking.
        # 2026-06-27: active-8 challenger rows are non-voting live-gate evidence
        # for artifact registry candidates; TimesFM remains L2 sidecar only.
        per_model_scores = _extract_per_model_scores_for_d1(data)
        missing_observation_rows: dict[str, dict[str, Any]] = {}
        if observation_only:
            per_model_scores = {
                model_name: score
                for model_name, score in per_model_scores.items()
                if model_name.endswith("::challenger")
            }
        # IPO consumes challenger evidence in both authority modes. Optional
        # sequence masks remain observations after the formal ensemble promotes.
        if observation_only or any(name.endswith("::challenger") for name in per_model_scores):
            expected_observation_models = {
                f"{model_name}::challenger"
                for model_name in model_order((data.get("ensemble_v2") or {}).get("model_order") or data.get("challenger_rank_scores") or {})
            }
            missing = sorted(expected_observation_models - set(per_model_scores))
            unexpected = sorted({name for name in per_model_scores if name.endswith("::challenger")}
                                - expected_observation_models)
            eligibility = (
                data.get("l3_model_eligibility")
                if isinstance(data.get("l3_model_eligibility"), dict)
                else {}
            )
            sequence_eligibility = (
                eligibility.get("sequence_models")
                if isinstance(eligibility.get("sequence_models"), dict)
                else {}
            )
            invalid_missing: list[str] = []
            for model_name in missing:
                base_model_name = model_name.removesuffix("::challenger")
                model_eligibility = sequence_eligibility.get(base_model_name)
                valid_optional_mask = (
                    base_model_name in OPTIONAL_SEQUENCE_ALPHA_MODELS
                    and isinstance(model_eligibility, dict)
                    and model_eligibility.get("eligible") is False
                    and model_eligibility.get("reason")
                    == "active8_sequence_history_contract_unmet_optional_masked"
                )
                if not valid_optional_mask:
                    invalid_missing.append(model_name)
                    continue
                missing_observation_rows[model_name] = {
                    "schema_version": "active8-optional-model-missingness-v1",
                    "availability_status": "unavailable",
                    "reason": model_eligibility["reason"],
                    "required_sequence_points": model_eligibility.get("required_sequence_points"),
                    "available_sequence_points": model_eligibility.get("available_sequence_points"),
                    "production_effect": False,
                    "vote_weight": 0.0,
                }
            if observation_only and (unexpected or invalid_missing):
                raise ValueError(
                    "active8_evidence_only_candidate_rows_incomplete:"
                    f"missing={invalid_missing}:unexpected={unexpected}"
                )
        model_rows = sorted(set(per_model_scores) | set(missing_observation_rows))
        for model_name in model_rows:
            missingness = missing_observation_rows.get(model_name)
            model_score = per_model_scores.get(model_name)
            if missingness is None:
                safe_model_score, replaced = _sanitize_non_finite(model_score)
                sanitized_count += replaced
                if safe_model_score is None:
                    skipped_model_rows.append(model_name)
                    continue
            else:
                safe_model_score = None
            signal_payload = _per_model_signal_payload(data, model_name)
            per_model_payload, replaced = _sanitize_non_finite(
                {
                    "signal": raw_signal,
                    "rank_score": safe_model_score,
                    "availability_status": "unavailable" if missingness else "observed",
                    "missingness": missingness,
                    "source": "model_pool_stage2_challenger" if model_name.endswith("::challenger") else "model_pool_stage2",
                    "forecast_pct": signal_payload.get("forecast_pct"),
                    "forecast_pct_source": (
                        f"{signal_payload.get('source_key')}.forecast_pct"
                        if signal_payload.get("forecast_pct") is not None
                        else None
                    ),
                    "model_signal": signal_payload or None,
                    "stock_meta": _enrich_stock_meta_with_segment_policy(data.get("stock_meta")),
                }
            )
            sanitized_count += replaced
            per_model_forecast = json.dumps(
                per_model_payload,
                ensure_ascii=False,
            )
            if use_explicit_ts:
                statements.append((
                    INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL,
                    [
                        stock_id, model_name, row_generated_at,
                        run_date,
                        14,
                        safe_model_score,
                        per_model_forecast,
                        entry_price,
                        stop_loss,
                        target1,
                        target2,
                        trade_signal,
                        feature_version,
                        raw_signal,
                    ],
                ))
            else:
                # Use INSERT with explicit model_name override (INSERT_PREDICTIONS_SQL
                # hardcodes 'ensemble'; build a parallel SQL for per-model name).
                statements.append((
                    _build_per_model_insert_sql(),
                    [
                        stock_id, model_name,
                        run_date,
                        14,                     # horizon
                        safe_model_score,       # direction_accuracy = rank_score
                        per_model_forecast,
                        entry_price,
                        stop_loss,
                        target1,
                        target2,
                        trade_signal,
                        feature_version,
                        raw_signal,
                    ],
                ))
            if allow_outbox_defer:
                outbox_rows.append({
                    "stock_id": stock_id,
                    "model_name": model_name,
                    "generated_at": row_generated_at,
                    "prediction_date": run_date,
                    "horizon": 14,
                    "direction_accuracy": safe_model_score,
                    "forecast_data": per_model_forecast,
                    "entry_price": entry_price,
                    "stop_loss": stop_loss,
                    "target1": target1,
                    "target2": target2,
                    "trade_signal": trade_signal,
                    "feature_version": feature_version,
                    "signal_raw": raw_signal,
                })
            inserted_rows += 1
        if sanitized_count or skipped_model_rows:
            logger.warning(
                "[recommendation_service] Sanitized %s non-finite values before D1 write for %s; skipped_model_rows=%s",
                sanitized_count,
                symbol,
                skipped_model_rows or "none",
            )

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    if not statements:
        return 0
    if allow_outbox_defer:
        if not run_date or not producer_run_id:
            raise ValueError("learning_outbox_predictions_identity_missing")
        try:
            with with_domain_transaction(
                "learning",
                [advisory_lock("learning", "retention_exact_delete:learning:predictions")],
            ):
                stale_deleted = (
                    prune_predictions_outside_universe(prune_stock_ids, run_date)
                    if prune_stock_ids is not None
                    else 0
                )
                _predictions_batch_execute(_compact_prediction_statements(statements, run_date))
                learning_observation = None
                if nav_execution is not None:
                    learning_observation = read_execution(query=_predictions_query, receipt=nav_execution)
                    if execution_sink is not None and not paper_authority_written:
                        execution_sink(learning_observation)
            if write_status_sink is not None:
                write_status_sink({
                    "status": "written",
                    "predictions_persistence": "learning",
                    "learning_execution_readback": "verified" if nav_execution is not None else "not_applicable",
                    "learning_nav_observation": learning_observation,
                    "rows_written": inserted_rows,
                    "stale_predictions_deleted": stale_deleted,
                })
            logger.info(f"[recommendation_service] Wrote {inserted_rows} prediction rows to Learning D1 (incl. per-model)")
            return inserted_rows
        except Exception as learning_exc:  # noqa: BLE001
            outbox_receipt = enqueue_predictions(
                prediction_date=run_date,
                producer_run_id=producer_run_id,
                prune_stock_ids=prune_stock_ids if prune_stock_ids is not None else delete_stock_ids,
                delete_stock_ids=delete_stock_ids,
                rows=outbox_rows,
                nav_execution_receipt=nav_execution,
                error=learning_exc,
                client=outbox_client,
            )
            if write_status_sink is not None:
                write_status_sink({
                    "status": "deferred_to_outbox",
                    "predictions_persistence": "outbox",
                    "learning_execution_readback": "deferred" if nav_execution is not None else "not_applicable",
                    "learning_nav_observation": None,
                    "outbox": outbox_receipt,
                    "error": classify_learning_write_error(learning_exc),
                    "rows_deferred": inserted_rows,
                    "stale_predictions_deleted": 0,
                })
            logger.warning(
                "[recommendation_service] Learning D1 predictions write failed; deferred %d rows to GCS outbox=%s error=%s",
                inserted_rows,
                outbox_receipt["gcs_uri"],
                learning_exc,
            )
            return inserted_rows

    with with_domain_transaction(
        "learning",
        [advisory_lock("learning", "retention_exact_delete:learning:predictions")],
    ):
        _predictions_batch_execute(_compact_prediction_statements(statements, run_date))
        if nav_execution is not None:
            observation = read_execution(query=_predictions_query, receipt=nav_execution)
            if execution_sink is not None:
                execution_sink(observation)
    # Count inserted rows explicitly because cleanup adds delete-only statements.
    logger.info(f"[recommendation_service] Wrote {inserted_rows} prediction rows to D1 (incl. per-model)")
    return inserted_rows


def write_layer2_timesfm_enrichment_audit(
    *,
    predictions: dict[str, dict],
    screener_recs: list[dict],
    run_date: str | None,
    screener_run_id: str | None,
    l2_summary: dict[str, Any] | None = None,
) -> int:
    """Persist L2 TimesFM sidecar enrichment evidence into screener_funnel_items."""
    if not run_date or not screener_run_id:
        return 0
    statements: list[tuple[str, list[Any]]] = [
        (
            "DELETE FROM screener_funnel_items WHERE run_id=? AND date=? AND stage='layer2_timesfm_enrichment'",
            [screener_run_id, run_date],
        )
    ]
    prediction_by_symbol = predictions if isinstance(predictions, dict) else {}
    for idx, source_row in enumerate(screener_recs or [], start=1):
        symbol = str(source_row.get("symbol") or "").strip()
        if not symbol:
            continue
        pred = prediction_by_symbol.get(symbol) if isinstance(prediction_by_symbol.get(symbol), dict) else {}
        sidecar = _l2_timesfm_sidecar_from_prediction(pred)
        evidence = _l2_timesfm_evidence_from_sidecar(sidecar)
        if evidence:
            if evidence.get("l2_feature_input_active"):
                reason_code = "timesfm_l2_feature_input_active"
            elif evidence.get("l2_feature_input_blocked_reason"):
                reason_code = str(evidence.get("l2_feature_input_blocked_reason"))
            else:
                reason_code = "timesfm_l2_sidecar_observe"
        else:
            evidence = _l2_timesfm_missing_evidence(l2_summary)
            reason_code = f"timesfm_l2_sidecar_missing:{evidence.get('l2_gate_reason') or 'unknown'}"

        try:
            score_before = float(source_row.get("score")) if source_row.get("score") is not None else None
        except (TypeError, ValueError):
            score_before = None

        statements.append((
            """
            INSERT INTO screener_funnel_items
              (run_id, date, symbol, name, stage, decision, reason_code,
               score_before, score_after, rank, evidence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.strip(),
            [
                screener_run_id,
                run_date,
                symbol,
                source_row.get("name"),
                "layer2_timesfm_enrichment",
                "observe",
                reason_code,
                score_before,
                None,
                idx,
                json.dumps(evidence, ensure_ascii=False),
            ],
        ))

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "ops",
        [advisory_lock("ops", f"ops:screener_funnel_items:{screener_run_id}:layer2_timesfm_enrichment")],
    ):
        OPS_D1_CLIENT.batch_execute(statements)
    inserted = len(statements) - 1
    logger.info(
        "[recommendation_service] Wrote %s L2 TimesFM enrichment audit rows run_id=%s date=%s",
        inserted,
        screener_run_id,
        run_date,
    )
    return inserted


def write_layer3_formal_gate_audit(
    *,
    predictions: dict[str, dict],
    recommendations: list[dict],
    layer2_symbols: list[str],
    run_date: str,
    screener_run_id: str | None,
    target_size: int | None = None,
) -> int:
    """Persist formal L3 pass/drop evidence into screener_funnel_items."""
    run_id = str(screener_run_id or "").strip()
    if not run_id:
        logger.warning("[recommendation_service] L3 audit skipped: screener_run_id missing")
        return 0

    symbols = _dedupe_preserve_order([str(symbol or "").strip() for symbol in layer2_symbols])
    symbols = [symbol for symbol in symbols if symbol]
    if not symbols:
        logger.info("[recommendation_service] L3 audit skipped: no layer2 symbols")
        return 0

    final_by_symbol = {
        str(row.get("symbol") or ""): row
        for row in recommendations
        if row.get("symbol")
    }
    # Under R33 a pool name with no prediction at all is coverage too (unscored), not an L3 drop.
    r33_mode = any(isinstance(p, dict) and isinstance(p.get("ensemble_v2"), dict)
                   and p["ensemble_v2"].get("schema_version") == R33_RUNTIME_SCHEMA
                   for p in (predictions.values() if isinstance(predictions, dict) else []))
    statements: list[tuple[str, list[Any]]] = [
        (
            "DELETE FROM screener_funnel_items WHERE run_id = ? AND date = ? AND stage = ?",
            [run_id, run_date, "layer3_formal_ml_gate"],
        )
    ]

    for idx, symbol in enumerate(symbols, start=1):
        pred = predictions.get(symbol) if isinstance(predictions, dict) else None
        final_row = final_by_symbol.get(symbol)
        vote = {}
        ev2 = {}
        if isinstance(pred, dict):
            vote = pred.get("core_family_evidence") if isinstance(pred.get("core_family_evidence"), dict) else {}
            if not vote:
                vote = pred.get("core_family_vote") if isinstance(pred.get("core_family_vote"), dict) else {}
            ev2 = pred.get("ensemble_v2") if isinstance(pred.get("ensemble_v2"), dict) else {}
        eligibility = (
            pred.get("l3_model_eligibility")
            if isinstance(pred, dict) and isinstance(pred.get("l3_model_eligibility"), dict)
            else {}
        )
        active_family_count = int((vote or {}).get("active_family_count") or 0)
        r33 = r33_mode and (not isinstance(pred, dict) or ev2.get("schema_version") == R33_RUNTIME_SCHEMA)
        if r33:
            # R4: under R33 the L3 gate is coverage telemetry. An unscored name stays a
            # candidate and L4 marks it unavailable for the day with this reason.
            contract = ev2.get("formal_model_input_contract") or {}
            decision = "pass" if contract.get("r33_scored") else "unscored"
            reason_code = ("r33_scored" if contract.get("r33_scored")
                           else str(contract.get("r33_unscored_reason") or "r33_unscored:prediction_missing"))
            if final_row is None:
                reason_code += ":not_in_final_rows"
        elif not isinstance(pred, dict):
            decision = "drop"
            reason_code = "formal_family_prediction_missing"
        elif eligibility.get("eligible") is False:
            decision = "drop"
            reason_code = "formal_l3_universe_ineligible"
        elif not ev2:
            decision = "drop"
            reason_code = "formal_family_ensemble_v2_missing"
        elif (vote or {}).get("formal_model_coverage_complete") is False:
            decision = "drop"
            reason_code = "formal_active_model_coverage_incomplete"
        elif final_row is None:
            decision = "drop"
            reason_code = "formal_l3_candidate_filtered"
        else:
            decision = "pass"
            reason_code = "formal_family_evidence_pass"

        evidence = {
            "schema_version": "layer3_formal_ml_gate_audit_v1",
            "source": "daily_pipeline_v2.apply_core_family_evidence",
            "target_size": target_size,
            "selection_role": "evidence_only_not_capacity_gate",
            "l3_model_eligibility": eligibility,
            "layer2_count": len(symbols),
            "active_family_count": active_family_count,
            "active_families": (vote or {}).get("active_families") or [],
            "inactive_formal_models": (vote or {}).get("inactive_formal_models") or [],
            "inactive_lifecycle_models": (vote or {}).get("inactive_lifecycle_models") or [],
            "active_model_contract": (vote or {}).get("active_model_contract") or list(ACTIVE_ALPHA_MODELS),
            "available_active_models": (vote or {}).get("available_active_models") or [],
            "missing_active_models": (vote or {}).get("missing_active_models") or [],
            "formal_model_coverage_complete": (vote or {}).get("formal_model_coverage_complete"),
            "formal_model_contract_passed": (vote or {}).get("formal_model_contract_passed"),
            "formal_model_contract_blockers": (vote or {}).get("formal_model_contract_blockers") or [],
            "lifecycle_weight_source": (vote or {}).get("lifecycle_weight_source"),
            "contributing_models": ev2.get("contributing_models") if isinstance(ev2, dict) else [],
            "weights": ev2.get("weights") if isinstance(ev2, dict) else {},
        }
        if r33:
            evidence.update(schema_version="layer3_r33_coverage_audit_v1", r33=ev2.get("r33"),
                            r33_signal=ev2.get("signal"), r33_calibration_checksum=ev2.get("calibration_checksum"),
                            r33_artifact_checksum=ev2.get("artifact_checksum"))
        try:
            score_after = float((vote or {}).get("family_score"))
        except (TypeError, ValueError):
            score_after = None
        source_row = final_row or {"symbol": symbol}
        try:
            score_before = float(source_row.get("score")) if source_row.get("score") is not None else None
        except (TypeError, ValueError):
            score_before = None

        statements.append((
            """
            INSERT INTO screener_funnel_items
              (run_id, date, symbol, name, stage, decision, reason_code,
               score_before, score_after, rank, evidence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """.strip(),
            [
                run_id,
                run_date,
                symbol,
                source_row.get("name"),
                "layer3_formal_ml_gate",
                decision,
                reason_code,
                score_before,
                score_after,
                int(final_row.get("rank") or idx) if final_row else idx,
                json.dumps(evidence, ensure_ascii=False),
            ],
        ))

    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "ops",
        [advisory_lock("ops", f"ops:screener_funnel_items:{run_id}:layer3_formal_ml_gate")],
    ):
        OPS_D1_CLIENT.batch_execute(statements)
    inserted = len(statements) - 1
    logger.info(
        "[recommendation_service] Wrote %s L3 formal gate audit rows run_id=%s date=%s",
        inserted,
        run_id,
        run_date,
    )
    return inserted


# ?????????????????????????????????????????????????????????????????????????????
# 2026-04-19 ML_POOL Stage 2 helpers (per-model row writers)
# ?????????????????????????????????????????????????????????????????????????????

# Models whose rank scores we want stored for alpha IC tracking.
# State-space overlays explain regime/risk context rather than vote as alpha.
_PER_MODEL_TRACKED = (
    "XGBoost", "ExtraTrees", "LightGBM",
    "TabM", "GNN",
    "DLinear", "TimeXer", "PatchTST", "iTransformer",
)

_PER_MODEL_TRACKED_SET = set(_PER_MODEL_TRACKED)


def _extract_per_model_scores_for_d1(pred: dict) -> dict[str, float]:
    """Pull out per-model rank scores from one stock's prediction dict.

    For 5 feature models: read pred["rank_scores"][model_name] (raw 0~1
      from predict_stock_v2).
    For 3 time-series alpha predictors: sigmoid-map .forecast_pct ??0~1
      (mirror of pipeline_v2._ts_to_rank with scale=12).

    Returns formal active/family slots that have a usable score in the dict.
    """
    out: dict[str, float] = {}
    from services.alpha_model_roster import model_order
    for name in model_order(pred.get("rank_scores") or {}):
        score = _model_rank_score(pred, name)
        if score is not None:
            out[name] = score
    challenger_rank_scores = pred.get("challenger_rank_scores") or {}
    if isinstance(challenger_rank_scores, dict):
        for name, value in challenger_rank_scores.items():
            base_name = str(name).replace("::challenger", "")
            if base_name not in _PER_MODEL_TRACKED_SET:
                continue
            try:
                out[f"{base_name}::challenger"] = float(value)
            except (TypeError, ValueError):
                pass
    return out


_LINEAGE_IDENTITY_KEYS = ("artifact_ids", "artifact_checksums")


def _champion_artifact_identity(lineage: dict, model_name: str) -> dict[str, str]:
    """The inferring artifact's id + checksum, recorded with the scores (active8_score_semantics).

    Both or neither: a lineage without a scored version or without a complete
    identity for this model leaves the row unattested (no key, NULL in D1), so a
    consumer never reads a partial or substituted identity.
    """
    ids = lineage.get("artifact_ids") if isinstance(lineage.get("artifact_ids"), dict) else {}
    checksums = (
        lineage.get("artifact_checksums")
        if isinstance(lineage.get("artifact_checksums"), dict)
        else {}
    )
    versions = (
        lineage.get("artifact_versions")
        if isinstance(lineage.get("artifact_versions"), dict)
        else {}
    )
    artifact_id = str(ids.get(model_name) or "").strip()
    checksum = str(checksums.get(model_name) or "").strip().lower()
    if not str(versions.get(model_name) or "").strip() or not artifact_id or not checksum:
        return {}
    return {"artifact_id": artifact_id, "artifact_checksum": checksum}


def _ensemble_row_score_lineage(lineage: Any) -> Any:
    """Per-model rows own artifact identity; the ensemble row keeps its prior lineage shape."""
    if not isinstance(lineage, dict):
        return lineage
    return {key: value for key, value in lineage.items() if key not in _LINEAGE_IDENTITY_KEYS}


def _per_model_signal_payload(pred: dict, model_name: str) -> dict[str, Any]:
    base_model_name = str(model_name).replace("::challenger", "")
    source_key = {
        "DLinear": "dlinear",
        "TimeXer": "timexer",
        "PatchTST": "patchtst",
        "iTransformer": "itransformer",
    }.get(base_model_name)
    is_challenger = model_name.endswith("::challenger")
    challenger_signals = (
        pred.get("challenger_model_signals")
        if isinstance(pred.get("challenger_model_signals"), dict)
        else {}
    )
    signal = (
        challenger_signals.get(base_model_name)
        if is_challenger and isinstance(challenger_signals.get(base_model_name), dict)
        else pred.get(source_key)
        if source_key and isinstance(pred.get(source_key), dict)
        else {}
    )
    payload: dict[str, Any] = {}
    for key in (
        "forecast_pct",
        "forecast_price",
        "direction",
        "confidence",
        "n_used",
        "model_version",
        "model_id",
        "context_len",
        "seq_len",
        "artifact_path",
    ):
        if signal.get(key) is not None:
            payload[key] = signal.get(key)
    if payload and source_key:
        payload["source_key"] = source_key
    lineage = pred.get("model_score_lineage") if isinstance(pred.get("model_score_lineage"), dict) else {}
    versions = lineage.get("artifact_versions") if isinstance(lineage.get("artifact_versions"), dict) else {}
    raw_scores = lineage.get("raw_scores") if isinstance(lineage.get("raw_scores"), dict) else {}
    rank_scores = pred.get("rank_scores") if isinstance(pred.get("rank_scores"), dict) else {}
    if base_model_name in rank_scores and not is_challenger:
        payload.update({
            "artifact_version": versions.get(base_model_name),
            "raw_score": raw_scores.get(base_model_name),
            "rank_score": rank_scores.get(base_model_name),
            "score_semantic_version": lineage.get("semantic_version"),
            "target_semantic_version": lineage.get("target_semantic_version"),
            "model_set_signature": lineage.get("model_set_signature"),
            "market_segment": lineage.get("market_segment"),
        })
        payload.update(_champion_artifact_identity(lineage, base_model_name))
    if is_challenger:
        challenger_lineage = (
            pred.get("challenger_model_score_lineage")
            if isinstance(pred.get("challenger_model_score_lineage"), dict)
            else {}
        )
        challenger_versions = (
            challenger_lineage.get("artifact_versions")
            if isinstance(challenger_lineage.get("artifact_versions"), dict)
            else {}
        )
        challenger_artifact_ids = (
            challenger_lineage.get("artifact_ids")
            if isinstance(challenger_lineage.get("artifact_ids"), dict)
            else {}
        )
        challenger_checksums = (
            challenger_lineage.get("artifact_checksums")
            if isinstance(challenger_lineage.get("artifact_checksums"), dict)
            else {}
        )
        challenger_candidate_types = (
            challenger_lineage.get("candidate_types")
            if isinstance(challenger_lineage.get("candidate_types"), dict)
            else {}
        )
        challenger_raw_scores = (
            challenger_lineage.get("raw_scores")
            if isinstance(challenger_lineage.get("raw_scores"), dict)
            else {}
        )
        candidate_versions = (
            challenger_lineage.get("candidate_artifact_versions")
            if isinstance(challenger_lineage.get("candidate_artifact_versions"), dict)
            else {}
        )
        candidate_artifact_ids = (
            challenger_lineage.get("candidate_artifact_ids")
            if isinstance(challenger_lineage.get("candidate_artifact_ids"), dict)
            else {}
        )
        candidate_checksums = (
            challenger_lineage.get("candidate_artifact_checksums")
            if isinstance(challenger_lineage.get("candidate_artifact_checksums"), dict)
            else {}
        )
        candidate_types_all = (
            challenger_lineage.get("candidate_types_all")
            if isinstance(challenger_lineage.get("candidate_types_all"), dict)
            else {}
        )
        challenger_rank_scores = (
            pred.get("challenger_rank_scores")
            if isinstance(pred.get("challenger_rank_scores"), dict)
            else {}
        )
        payload.update({
            "artifact_version": (
                challenger_versions.get(base_model_name)
                or candidate_versions.get(base_model_name)
            ),
            "artifact_id": (
                challenger_artifact_ids.get(base_model_name)
                or candidate_artifact_ids.get(base_model_name)
            ),
            "artifact_checksum": (
                challenger_checksums.get(base_model_name)
                or candidate_checksums.get(base_model_name)
            ),
            "candidate_type": (
                challenger_candidate_types.get(base_model_name)
                or candidate_types_all.get(base_model_name)
            ),
            "raw_score": challenger_raw_scores.get(base_model_name),
            "rank_score": challenger_rank_scores.get(base_model_name),
            "score_semantic_version": challenger_lineage.get("semantic_version"),
            "target_semantic_version": challenger_lineage.get("target_semantic_version"),
            "model_set_signature": challenger_lineage.get("model_set_signature"),
            "market_segment": challenger_lineage.get("market_segment"),
            "production_effect": False,
            "vote_weight": 0.0,
        })
    return payload


def _compact_prediction_statements(statements: list[tuple[str, list[Any]]], run_date: str | None) -> list[tuple[str, list[Any]]]:
    """M2: shared per-run values move to one R2 contract; readers hydrate byte-exact rows."""
    from services.learning_write_outbox import INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL
    from services.predictions_run_contract import apply_run_contract
    return apply_run_contract(statements, run_date, insert_columns={
        INSERT_PREDICTIONS_SQL: 4,
        _build_per_model_insert_sql(): 5,
        INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL: 6,
    })


def _build_per_model_insert_sql() -> str:
    """Same contract as INSERT_PREDICTIONS_SQL but accepts model_name as parameter."""
    return f"""
INSERT INTO predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES (?, ?, datetime('now'), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""".strip()


def _latest_screener_seed_symbols(run_date: str) -> tuple[bool, set[str]]:
    rows = OPS_D1_CLIENT.query(
        """
        WITH latest_screener_run AS (
            SELECT run_id
              FROM screener_funnel_runs
             WHERE date = ?
               AND status = 'success'
             ORDER BY created_at DESC
             LIMIT 1
        )
        SELECT latest.run_id, sfi.symbol
          FROM latest_screener_run latest
          LEFT JOIN screener_funnel_items sfi
            ON sfi.run_id = latest.run_id
           AND (
                (sfi.stage = 'l1_candidate_seed_after_overlay' AND sfi.decision = 'selected')
             OR (sfi.stage = 'final_selection' AND sfi.decision = 'selected')
           )
        """,
        [run_date],
        timeout=60,
    )
    if not rows:
        return False, set()
    return True, {
        str(row.get("symbol") or "").strip()
        for row in rows
        if str(row.get("symbol") or "").strip()
    }


def _existing_recommendation_seed_stock_ids(recommendations: list[dict], run_date: str) -> set[int]:
    stock_ids = sorted({int(r["stock_id"]) for r in recommendations if r.get("stock_id")})
    if not stock_ids:
        return set()
    run_exists, seed_symbols = _latest_screener_seed_symbols(run_date)
    if not run_exists or not seed_symbols:
        return set()
    existing: set[int] = set()
    chunk_size = 80
    for i in range(0, len(stock_ids), chunk_size):
        chunk = stock_ids[i:i + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        rows = CORE_D1_CLIENT.query(
            f"""
            SELECT stock_id, symbol
              FROM daily_recommendations
             WHERE date = ?
               AND stock_id IN ({placeholders})
            """,
            [run_date, *chunk],
        )
        existing.update(
            int(row["stock_id"])
            for row in rows
            if row.get("stock_id") is not None
            and str(row.get("symbol") or "").strip() in seed_symbols
        )
    return existing


def _assert_recommendation_seed_rows_exist(recommendations: list[dict], run_date: str) -> set[int]:
    stock_ids = sorted({int(r["stock_id"]) for r in recommendations if r.get("stock_id")})
    if not stock_ids:
        return set()
    existing = _existing_recommendation_seed_stock_ids(recommendations, run_date)
    if not existing:
        raise RuntimeError(
            "Missing screener-owned daily_recommendations seed rows for "
            f"run_date={run_date}: {stock_ids[:10]} (missing={len(stock_ids)}/{len(stock_ids)})"
        )
    return existing


def _filter_to_existing_recommendation_seed_rows(recommendations: list[dict], run_date: str) -> list[dict]:
    """Return rows that are still owned by the screener seed table.

    The pipeline may produce ML-only promotion rows that were not in the
    screener-owned daily_recommendations seed set. Those rows should remain in
    prediction/model evidence, but must not abort the post-market chain or
    create controller-owned daily_recommendations rows.
    """
    stock_ids = sorted({int(r["stock_id"]) for r in recommendations if r.get("stock_id")})
    if not stock_ids:
        return recommendations
    existing = _assert_recommendation_seed_rows_exist(recommendations, run_date)
    missing = [sid for sid in stock_ids if sid not in existing]
    if missing:
        logger.warning(
            "[recommendation_service] Skipping %s ML-only recommendation rows without screener seed for run_date=%s: %s",
            len(missing),
            run_date,
            missing[:10],
        )
    return [r for r in recommendations if r.get("stock_id") and int(r["stock_id"]) in existing]


def _delete_stale_recommendation_rows(recommendations: list[dict], run_date: str) -> int:
    """Keep only rows owned by the latest screener candidate seed for run_date."""
    if not recommendations:
        return 0
    run_exists, seed_symbols = _latest_screener_seed_symbols(run_date)
    if not run_exists:
        logger.warning(
            "[recommendation_service] No latest screener candidate-seed run for run_date=%s; skip stale cleanup",
            run_date,
        )
        return 0
    if not seed_symbols:
        logger.warning(
            "[recommendation_service] Latest screener candidate-seed run has no selected symbols for run_date=%s; "
            "skip stale cleanup fail-closed",
            run_date,
        )
        return 0
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "core",
        [advisory_lock("core", f"core:daily_recommendations:date:{run_date}")],
    ):
        rows = CORE_D1_CLIENT.query(
            """
        SELECT stock_id, symbol
          FROM daily_recommendations
         WHERE date = ?
           AND COALESCE(recommendation_lane, 'tradable') = 'tradable'
           AND COALESCE(eligible_for_ml, 1) = 1
        """,
            [run_date],
            timeout=60,
        )
        stale_ids = sorted({
            int(row["stock_id"])
            for row in rows or []
            if row.get("stock_id") is not None
            and str(row.get("symbol") or "").strip() not in seed_symbols
        })
        changes = 0
        for chunk in _chunked(stale_ids):
            placeholders = ",".join("?" for _ in chunk)
            result = CORE_D1_CLIENT.execute(
                f"DELETE FROM daily_recommendations WHERE date = ? AND stock_id IN ({placeholders})",
                [run_date, *chunk],
                timeout=60,
            )
            changes += int(((result or {}).get("meta") or {}).get("changes") or 0)
    if changes:
        logger.warning(
            "[recommendation_service] Deleted %s daily_recommendations rows outside latest screener candidate seed for run_date=%s",
            changes,
            run_date,
        )
    return changes


def build_recommendation_update_statements(
    recommendations: list[dict],
    run_date: str,
) -> list[tuple[str, list[Any]]]:
    """One pure serializer shared by formal writes and private native replay.

    This does not create seed rows or authorize a database write. The caller
    must establish the same screener-owned seed set before applying updates.
    """
    statements: list[tuple[str, list[Any]]] = []
    for idx, r in enumerate(recommendations, start=1):
        is_buy_signal = (
            str(r.get("signal") or "").upper() == "BUY"
            and int(r.get("has_buy_signal") or 0) == 1
        )
        score_seed_inputs = _score_v2_seed_inputs(r)
        chip_flow_seed, replaced_chip_seed = _sanitize_non_finite(score_seed_inputs["chipFlowSeed40"])
        technical_seed, replaced_technical_seed = _sanitize_non_finite(score_seed_inputs["technicalSeed30"])
        screener_momentum_seed, replaced_momentum_seed = _sanitize_non_finite(score_seed_inputs["screenerMomentumSeed20"])
        ml_score, replaced_ml = _sanitize_non_finite(score_seed_inputs["mlEdgeSeed30"])
        score, replaced_score = _sanitize_non_finite(r.get("score") or 0)
        confidence, replaced_conf = _sanitize_non_finite(r.get("confidence"))
        current_price, replaced_price = _sanitize_non_finite(r.get("current_price"))
        foreign_net_5d, replaced_foreign = _sanitize_non_finite(r.get("foreign_net_5d") or 0)
        trust_net_5d, replaced_trust = _sanitize_non_finite(r.get("trust_net_5d") or 0)
        rsi14, replaced_rsi = _sanitize_non_finite(r.get("rsi14"))
        macd_hist, replaced_macd = _sanitize_non_finite(r.get("macd_hist"))
        watch_points, replaced_watch = _sanitize_non_finite(r.get("watch_points") or [])
        alpha_context, replaced_alpha_context = _sanitize_non_finite(r.get("alpha_context"))
        alpha_allocation, replaced_alpha_allocation = _sanitize_non_finite(r.get("alpha_allocation"))
        if not is_buy_signal and isinstance(alpha_allocation, dict) and alpha_allocation.get("selected"):
            alpha_allocation = {
                **alpha_allocation,
                "selected": False,
                "stale_selection_cleared_reason": "final_signal_not_buy",
            }
        ml_vote_summary, replaced_ml_vote_summary = _sanitize_non_finite(r.get("ml_vote_summary"))
        score_components, replaced_score_components = _sanitize_non_finite(r.get("score_components"))
        if isinstance(score_components, dict) and score_components.get("version") == SCORE_V2_VERSION:
            score = _score_number(
                score_components.get("finalScore", score_components.get("total")),
                score,
            )
        sanitized_count = (
            replaced_chip_seed
            + replaced_technical_seed
            + replaced_momentum_seed
            + replaced_ml
            + replaced_score
            + replaced_conf
            + replaced_price
            + replaced_foreign
            + replaced_trust
            + replaced_rsi
            + replaced_macd
            + replaced_watch
            + replaced_alpha_context
            + replaced_alpha_allocation
            + replaced_ml_vote_summary
            + replaced_score_components
        )
        if sanitized_count:
            logger.warning(
                "[recommendation_service] Sanitized %s non-finite recommendation values before D1 update for %s",
                sanitized_count,
                r["symbol"],
            )
        stock_id = r.get("stock_id")
        if not stock_id:
            logger.warning("[recommendation_service] Skip recommendation without stock_id: %s", r.get("symbol"))
            continue
        statements.append((
            """
            UPDATE daily_recommendations SET
                symbol=?,
                name=?,
                sector=?,
                rank=?,
                score=?,
                signal=?,
                confidence=?,
                reason=?,
                watch_points=?,
                has_buy_signal=?,
                current_price=?,
                foreign_net_5d=?,
                trust_net_5d=?,
                rsi14=?,
                macd_hist=?,
                chip_score=?,
                tech_score=?,
                momentum_score=?,
                ml_score=?,
                industry=?,
                market_segment=?,
                recommendation_lane=?,
                eligible_for_ml=?,
                eligible_for_pending_buy=?,
                alpha_context=?,
                alpha_allocation=?,
                ml_vote_summary=?,
                score_components=?
            WHERE date=? AND stock_id=?
            """.strip(),
            [
                r["symbol"],
                r.get("name") or r["symbol"],
                r.get("sector"),
                r.get("rank") or idx,
                score,
                r.get("signal"),
                confidence,
                r.get("reason") or "pipeline_reason_unavailable",
                json.dumps(watch_points, ensure_ascii=False),
                r.get("has_buy_signal") or 0,
                current_price,
                foreign_net_5d,
                trust_net_5d,
                rsi14,
                macd_hist,
                chip_flow_seed,
                technical_seed,
                screener_momentum_seed,
                ml_score,
                r.get("industry"),
                r.get("market_segment") or "UNKNOWN",
                r.get("recommendation_lane") or "tradable",
                1 if r.get("eligible_for_ml", True) else 0,
                1 if is_explicitly_enabled(r.get("eligible_for_pending_buy")) else 0,
                json.dumps(alpha_context, ensure_ascii=False) if alpha_context is not None else None,
                json.dumps(alpha_allocation, ensure_ascii=False) if alpha_allocation is not None else None,
                json.dumps(ml_vote_summary, ensure_ascii=False) if ml_vote_summary is not None else None,
                json.dumps(score_components, ensure_ascii=False) if score_components is not None else None,
                run_date,
                stock_id,
            ],
        ))

    return statements


def update_recommendations_in_d1(recommendations: list[dict], run_date: str) -> int:
    """Update existing screener-owned seeds; never create controller fallbacks."""
    if not recommendations:
        return 0
    recommendations = _filter_to_existing_recommendation_seed_rows(recommendations, run_date)
    if not recommendations:
        return 0
    _delete_stale_recommendation_rows(recommendations, run_date)
    statements = build_recommendation_update_statements(recommendations, run_date)
    if not statements:
        return 0
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "core",
        [advisory_lock("core", f"core:daily_recommendations:date:{run_date}")],
    ):
        result = CORE_D1_CLIENT.batch_execute(statements)
        changes = int(result if isinstance(result, int) else (result or {}).get("changes_total") or 0)
        if changes < len(statements):
            raise RuntimeError(
                f"Recommendation update touched {changes}/{len(statements)} rows; "
                "screener seed ownership may be broken"
            )
    logger.info(f"[recommendation_service] Updated {len(statements)} daily_recommendations rows")
    return len(statements)


def delete_filtered_recommendations(
    filtered_symbols: list[str],
    run_date: str,
    *,
    filtered_diagnostics: dict[str, dict[str, Any]] | None = None,
    rfs_shadow_packet: dict[str, Any] | None = None,
) -> int:
    """Preserve screener-owned rows and mark ML-filtered symbols as non-buy."""
    if not filtered_symbols:
        return 0
    if not isinstance(rfs_shadow_packet, dict):
        rfs_shadow_packet = build_rfs_implementable_frontier_shadow(
            [],
            {},
            incumbent_weights={},
            inherited_weights={},
            portfolio_ml_inputs={
                "status": "not_applicable_no_formal_candidates",
                "validation_blockers": ["formal_expected_return_candidates_missing"],
            },
            as_of_date=run_date,
        )
    statements = build_filtered_recommendation_update_statements(
        filtered_symbols, run_date, filtered_diagnostics=filtered_diagnostics,
        rfs_shadow_packet=rfs_shadow_packet)
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "core",
        [advisory_lock("core", f"core:daily_recommendations:date:{run_date}")],
    ):
        CORE_D1_CLIENT.batch_execute(statements)
    logger.info(f"[recommendation_service] Preserved {len(filtered_symbols)} ML-filtered screener seed rows")
    return len(statements)


def build_filtered_recommendation_update_statements(
    filtered_symbols: list[str], run_date: str, *,
    filtered_diagnostics: dict[str, dict[str, Any]] | None = None,
    rfs_shadow_packet: dict[str, Any] | None = None,
) -> list[tuple[str, list[Any]]]:
    """The same non-buy serializer for formal writes and private paired accounts."""
    rfs_shadow_packet = rfs_shadow_packet or {'status': 'not_requested_in_isolated_allocation'}
    rfs_evidence = {
        "schema_version": rfs_shadow_packet.get("schema_version"),
        "method": rfs_shadow_packet.get("method"),
        "as_of_date": rfs_shadow_packet.get("as_of_date") or run_date,
        "status": rfs_shadow_packet.get("status"),
        "production_effect": False,
        "promotion_eligible": False,
        "packet_checksum": rfs_shadow_packet.get("packet_checksum"),
        "validation_blockers": rfs_shadow_packet.get("validation_blockers") or [],
        "candidate_pool_policy": rfs_shadow_packet.get("candidate_pool_policy"),
        "source_expected_return_candidate_count": (
            rfs_shadow_packet.get("source_expected_return_candidate_count") or 0
        ),
        "excluded_missing_adv_symbols": rfs_shadow_packet.get("excluded_missing_adv_symbols") or [],
        "metrics": rfs_shadow_packet.get("metrics") or {},
        "decision_role": "comparison_only",
    }
    statements: list[tuple[str, list[Any]]] = []
    for sym in filtered_symbols:
        diagnostic = {
            "status": "not_evaluated",
            "reason": "ml_filter_preserved_non_buy",
            "diagnostic_role": "coverage_marker_not_expected_return_owner",
            **((filtered_diagnostics or {}).get(sym) or {}),
        }
        abstention = {
            "schema_version": "allocator-edge-abstention-v1",
            "expected_return_owner": "risk_abstention",
            "expected_return": 0.0,
            "expected_return_source": "ml_filtered_sell_or_no_signal_preserved_seed",
            "primary_expected_return_available": False,
            "abstention": True,
            "abstention_reason": "ml_filter_preserved_non_buy",
            "candidate_contract": "explicit_no_trade_abstention",
            "policy": "ml_filtered_seed_is_preserved_for_counterfactual_learning_but_not_allocation",
        }
        alpha_allocation = {
            "engine": "sparse_tangent_inverse_risk",
            "allocation_method": "sparse_tangent_inverse_risk_final_allocation",
            "input_scope": "post_l3_5_evidence_fusion_candidates",
            "ml_signal_role": "advisory_only",
            "final_decision_owner": "allocator_opb_policy",
            "selection_policy": "positive_allocation_utility_sparse_weights_no_forced_fill",
            "selected": 0,
            "eligible_for_sparse": 0,
            "expected_return": 0,
            "expected_return_source": "ml_filtered_sell_or_no_signal_preserved_seed",
            "expected_return_owner": "risk_abstention",
            "allocator_edge_resolver": abstention,
            "expected_return_abstention": abstention,
            "selection_reason": "preserved_screener_seed_non_buy",
            "stale_selection_cleared_reason": "ml_filter_preserved_non_buy",
            "sparse_input_blocked_reason": "ml_filter_preserved_non_buy",
            "no_l3_allocation_reason": "ml_filtered_sell_or_no_signal_preserved_seed",
            "allocator_ev_fusion_diagnostic": diagnostic,
            "rfs_shadow_challenger": rfs_evidence,
        }
        # No usable formal inference is NO_SIGNAL, not a HOLD forecast, and has no
        # confidence (NEW-1030-15). A non-NULL signal keeps the screener seed upsert
        # from treating the row as untouched; NULL confidence keeps it out of the
        # final-recommendation reads (signal/confidence IS NOT NULL).
        statements.append((
            """
            UPDATE daily_recommendations
               SET score = 0,
                   signal = 'NO_SIGNAL',
                   confidence = NULL,
                   reason = 'Formal ML gate filtered this screener seed; not allocation eligible',
                   has_buy_signal = 0,
                   eligible_for_ml = 0,
                   eligible_for_pending_buy = 0,
                   ml_score = 0,
                   ml_vote_summary = json_object(
                     'status', 'filtered',
                     'reason', 'formal_ml_gate_filtered'
                   ),
                   score_components = json_object(
                     'version', 'score_v2_filtered_v1',
                     'finalScore', 0,
                     'screenerSeedScore', score,
                     'eligibleForAllocation', 0,
                     'reason', 'formal_ml_gate_filtered'
                   ),
                   watch_points = CASE
                     WHEN json_valid(watch_points) THEN json_insert(
                       watch_points,
                       '$[#]',
                       'ml_filter:preserved_screener_seed_not_buy'
                     )
                     ELSE json_array('ml_filter:preserved_screener_seed_not_buy')
                   END,
                   alpha_allocation = json(?)
             WHERE date = ? AND symbol = ?
            """.strip(),
            [
                json.dumps(alpha_allocation, ensure_ascii=False),
                run_date,
                sym,
            ],
        ))
    return statements


def re_rank_recommendations(run_date: str) -> None:
    """Re-rank daily_recommendations after filter+promotion.

    The pipeline writes rows in allocation order. Keep that rank as the primary
    ordering so slate diversification does not need to inflate predictive score.
    """
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    with with_domain_transaction(
        "core",
        [advisory_lock("core", f"core:daily_recommendations:date:{run_date}")],
    ):
        rows = CORE_D1_CLIENT.query(
            "SELECT symbol FROM daily_recommendations WHERE date = ? "
            "ORDER BY rank ASC, CASE WHEN json_valid(score_components) THEN "
            "COALESCE(CAST(json_extract(score_components, '$.finalScore') AS REAL), "
            "CAST(json_extract(score_components, '$.total') AS REAL), 0) ELSE 0 END DESC",
            [run_date],
        )
        statements = [
            ("UPDATE daily_recommendations SET rank = ? WHERE date = ? AND symbol = ?",
             [i + 1, run_date, r["symbol"]])
            for i, r in enumerate(rows)
        ]
        if statements:
            CORE_D1_CLIENT.batch_execute(statements)
    logger.info(f"[recommendation_service] Re-ranked {len(statements)} rows")


def _clean_reason_variant_trade_plan(entry: dict[str, Any]) -> dict[str, str]:
    raw = entry.get("tradePlan") or entry.get("trade_plan") or {}
    if not isinstance(raw, dict):
        return {}
    out: dict[str, str] = {}
    for key, value in raw.items():
        clean_key = str(key or "").strip()
        clean_value = str(value or "").strip()
        if clean_key and clean_value:
            out[clean_key] = clean_value[:260]
    return out


def merge_llm_reasons_into_recommendations(
    recommendations: list[dict],
    llm_reasons: dict[str, dict],
) -> None:
    """Apply LLM-generated reasons in-place. Falls back to template if LLM missing."""
    if not llm_reasons:
        return
    for r in recommendations:
        sym = r["symbol"]
        if sym in llm_reasons:
            entry = llm_reasons[sym]
            reason = str(entry.get("reason") or "").strip()
            llm_points = [
                str(p).strip()
                for p in (entry.get("watchPoints") or [])
                if isinstance(p, str) and p.strip()
            ]
            if reason:
                r["reason"] = reason
            if entry.get("watchPoints"):
                domain_points = [
                    p for p in (r.get("watch_points") or [])
                    if isinstance(p, str)
                    and (
                        p.startswith("Alpha bucket:")
                        or p.startswith("Alpha overlay:")
                        or p.startswith("Market structure:")
                        or p.startswith("Market structure unavailable:")
                        or p.startswith("ML ensemble:")
                    )
                ]
                r["watch_points"] = llm_points + domain_points
            if reason:
                payload = _parse_score_components_payload(r.get("score_components"))
                if payload:
                    variants = payload.get("reasonVariants")
                    if not isinstance(variants, dict):
                        variants = {}
                    provider = str(entry.get("provider") or "llm")
                    variants[provider] = {
                        "source": str(entry.get("source") or provider),
                        "provider": provider,
                        "model": entry.get("model"),
                        "decision_effect": "advisory_only",
                        "reason": reason[:700],
                        "tradePlan": _clean_reason_variant_trade_plan(entry),
                        "watchPoints": llm_points[:5],
                    }
                    payload["reasonVariants"] = variants
                    r["score_components"] = payload


def merge_breeze2_reason_shadow_into_score_components(
    recommendations: list[dict],
    breeze2_shadow: dict[str, dict],
) -> None:
    """Persist Breeze2 as a side-by-side Score V2 reason variant.

    This keeps Template/primary reasons authoritative for the card headline while
    exposing Breeze2's advisory-only text for UI comparison.
    """
    if not breeze2_shadow:
        return
    for row in recommendations:
        symbol = str(row.get("symbol") or "").strip()
        entry = breeze2_shadow.get(symbol)
        if not isinstance(entry, dict):
            continue
        reason = str(entry.get("reason") or "").strip()
        if not reason:
            continue
        payload = _parse_score_components_payload(row.get("score_components"))
        if not payload:
            continue
        variants = payload.get("reasonVariants")
        if not isinstance(variants, dict):
            variants = {}
        watch_points = [
            str(point).strip()
            for point in (entry.get("watchPoints") or [])
            if isinstance(point, str) and point.strip()
        ][:5]
        variants["breeze2"] = {
            "source": str(entry.get("source") or "breeze2_shadow"),
            "decision_effect": "advisory_only",
            "reason": reason[:700],
            "tradePlan": _clean_reason_variant_trade_plan(entry),
            "watchPoints": watch_points,
            "breeze2_context": str(entry.get("breeze2_context") or "unknown"),
            "riskFlags": [str(flag) for flag in (entry.get("riskFlags") or []) if flag][:8],
        }
        payload["reasonVariants"] = variants
        row["score_components"] = payload


# ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL & concurrency locks (additive; D1 unchanged) ──
# Shared writers across domains / batches:
#   - `learning.predictions`:
#       * ml-controller/services/recommendation_service.py (955-ng): `prune_predictions_outside_universe`,
#         `write_predictions_to_d1`, `_build_per_model_insert_sql`
#       * ml-controller/services/learning_write_outbox.py (954-b4 / PR #946): `_replay_predictions`
#       * worker/src/lib/retentionExactRows.ts (957-b2 / PR #927),
#         worker/src/lib/retentionPredictionColdStats.ts (954-b3 / PR #937)
#     Lock sequence (READ COMMITTED — aligned byte-for-byte with PR #946 & PR #927):
#       1. RECOMMENDATION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#       2. RECOMMENDATION_PREDICTIONS_ADVISORY_LOCK_PG_SQL
#          (`retention_exact_delete:'learning':'predictions'`)
#       3. RECOMMENDATION_PREDICTIONS_ROW_LOCK_PG_SQL / RECOMMENDATION_PREDICTIONS_ROW_LOCK_TODAY_TW_PG_SQL
#          (`SELECT id FROM learning.predictions WHERE ... ORDER BY id ASC FOR UPDATE`)
#       4. Read existing stock_ids (when pruning), DELETE stale/existing rows, INSERT replacement rows
#   - `core.daily_recommendations`:
#       * ml-controller/services/recommendation_service.py (955-ng): `_delete_stale_recommendation_rows`,
#         `update_recommendations_in_d1`, `delete_filtered_recommendations`, `re_rank_recommendations`
#       * worker/src/lib/marketScreener.ts (955-b3 / PR #936): seed upsert & prune
#       * worker/src/lib/auditJsonArchive.ts (955-b3 / PR #936)
#       * worker/src/lib/screenerSeedQuality.ts (955-b1 / PR #902)
#     Lock sequence (aligned byte-for-byte with `marketScreener.ts` PR #936):
#       1. RECOMMENDATION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#       2. RECOMMENDATION_DAILY_RECS_ADVISORY_LOCK_PG_SQL (`core:daily_recommendations:date:<date>`)
#       3. RECOMMENDATION_DAILY_RECS_ROW_LOCK_PG_SQL (`ORDER BY id ASC FOR UPDATE`)
#       4. Read existing rows / DELETE stale / UPDATE / re-rank
#   - `ops.screener_funnel_items`:
#       * ml-controller/services/recommendation_service.py (955-ng): `write_layer2_timesfm_enrichment_audit`,
#         `write_layer3_formal_gate_audit`
#       * worker/src/lib/marketScreener.ts (955-b3 / PR #936), worker/src/lib/pitResidualFunnelEnrichment.ts
#     Lock sequence (per `(run_id, stage)` replace):
#       1. RECOMMENDATION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#       2. RECOMMENDATION_FUNNEL_ITEMS_ADVISORY_LOCK_PG_SQL (`ops:screener_funnel_items:<run_id>:<stage>`)
#       3. RECOMMENDATION_FUNNEL_ITEMS_ROW_LOCK_PG_SQL (`ORDER BY id ASC FOR UPDATE`)
#       4. DELETE stage rows + INSERT replacement rows
#   - `paper.premarket_serving_predictions_v1`:
#       * ml-controller/services/recommendation_service.py (955-ng): `write_serving_predictions_to_paper`,
#         `prune_premarket_serving_predictions`
#     Lock sequence:
#       1. RECOMMENDATION_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#       2. RECOMMENDATION_SERVING_PREDICTIONS_ADVISORY_LOCK_PG_SQL (`paper:premarket_serving_predictions`)
#       3. RECOMMENDATION_SERVING_PREDICTIONS_DATE_ROW_LOCK_PG_SQL /
#          RECOMMENDATION_SERVING_PREDICTIONS_PRUNE_ROW_LOCK_PG_SQL
#       4. Read existing stock_ids / DELETE stale / UPSERT / DELETE expired / readback verify

RECOMMENDATION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

RECOMMENDATION_PREDICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"
)

RECOMMENDATION_PREDICTIONS_ROW_LOCK_PG_SQL = """
SELECT id
  FROM learning.predictions
 WHERE prediction_date = $1
 ORDER BY id ASC
   FOR UPDATE
""".strip()

RECOMMENDATION_PREDICTIONS_ROW_LOCK_TODAY_TW_PG_SQL = """
SELECT id
  FROM learning.predictions
 WHERE prediction_date = to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '8 hours', 'YYYY-MM-DD')
 ORDER BY id ASC
   FOR UPDATE
""".strip()

RECOMMENDATION_DAILY_RECS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))"
)

RECOMMENDATION_DAILY_RECS_ROW_LOCK_PG_SQL = """
SELECT id
  FROM core.daily_recommendations
 WHERE date = $1
 ORDER BY id ASC
   FOR UPDATE
""".strip()

RECOMMENDATION_FUNNEL_ITEMS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('ops:screener_funnel_items:' || $1::text || ':' || $2::text, 0))"
)

RECOMMENDATION_FUNNEL_ITEMS_ROW_LOCK_PG_SQL = """
SELECT id
  FROM ops.screener_funnel_items
 WHERE run_id = $1
   AND date = $2
   AND stage = $3
 ORDER BY id ASC
   FOR UPDATE
""".strip()

RECOMMENDATION_SERVING_PREDICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('paper:premarket_serving_predictions', 0))"
)

RECOMMENDATION_SERVING_PREDICTIONS_DATE_ROW_LOCK_PG_SQL = """
SELECT prediction_date, stock_id
  FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date = $1
 ORDER BY prediction_date ASC, stock_id ASC
   FOR UPDATE
""".strip()

RECOMMENDATION_SERVING_PREDICTIONS_PRUNE_ROW_LOCK_PG_SQL = """
SELECT prediction_date, stock_id
  FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date < $1
 ORDER BY prediction_date ASC, stock_id ASC
   FOR UPDATE
""".strip()

PRUNE_PREDICTIONS_BY_DATE_PG_SQL = f"""
DELETE FROM learning.predictions
 WHERE {COL_PREDICTION_DATE} = $1
""".strip()

PRUNE_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL = f"""
SELECT DISTINCT {COL_STOCK_ID} AS stock_id
  FROM learning.predictions
 WHERE {COL_PREDICTION_DATE} = $1
 ORDER BY {COL_STOCK_ID} ASC
""".strip()


def build_prune_predictions_by_stock_ids_pg_sql(stock_id_count: int) -> str:
    """Build PG-native learning.predictions chunked prune DELETE for `prune_predictions_outside_universe`."""
    n = int(stock_id_count)
    if n <= 0:
        raise ValueError("stock_id_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(2, n + 2))
    return (
        f"DELETE FROM learning.predictions "
        f"WHERE {COL_PREDICTION_DATE} = $1 AND {COL_STOCK_ID} IN ({placeholders})"
    )


def build_load_canonical_revenue_monthly_pg_sql(symbol_count: int) -> str:
    """Build PG-native market.canonical_revenue_monthly query for `load_fundamental_quality_by_symbol`."""
    n = int(symbol_count)
    if n <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, n + 1))
    return (
        "SELECT stock_id, revenue_month, market_segment, revenue, mom, yoy, source, as_of_date "
        "FROM market.canonical_revenue_monthly "
        f"WHERE stock_id IN ({placeholders}) "
        "ORDER BY stock_id ASC, revenue_month ASC, source ASC"
    )


def build_load_canonical_fundamental_features_pg_sql(symbol_count: int) -> str:
    """Build PG-native market.canonical_fundamental_features query for `load_fundamental_quality_by_symbol`."""
    n = int(symbol_count)
    if n <= 0:
        raise ValueError("symbol_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(1, n + 1))
    return (
        "SELECT stock_id, period, market_segment, report_date, available_date, "
        "revenue_growth_yoy, gross_margin, operating_margin, roe, eps, "
        "pe, pb, dividend_yield, debt_ratio, current_ratio, "
        "operating_cash_flow, industry_quality_percentile, "
        "roa, roa_comprehensive, roe_comprehensive, "
        "free_cash_flow, net_margin, quick_ratio, cash_flow_ratio, "
        "equity_to_assets, liabilities_to_equity, "
        "gross_margin_growth, operating_income_growth, "
        "net_income_growth, recurring_income_growth, "
        "total_asset_turnover, receivables_turnover, "
        "inventory_turnover, interest_expense_ratio, "
        "source, as_of_date "
        "FROM market.canonical_fundamental_features "
        f"WHERE stock_id IN ({placeholders}) "
        f"AND available_date <= ${n + 1} "
        f"AND as_of_date <= ${n + 2} "
        "AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation') "
        "ORDER BY stock_id ASC, available_date ASC NULLS FIRST, period ASC, source ASC"
    )


LOAD_CANONICAL_OPB_RECOMMENDATIONS_PG_SQL = """
WITH parsed_recs AS MATERIALIZED (
    SELECT id, date, stock_id, symbol, rank, alpha_allocation,
           CASE
             WHEN sv_compat.json_valid(alpha_allocation) THEN alpha_allocation::jsonb
             ELSE NULL
           END AS alloc_json
      FROM core.daily_recommendations
     WHERE date >= $1
       AND date < $2
       AND alpha_allocation IS NOT NULL
)
SELECT date, stock_id, symbol, rank, alpha_allocation
  FROM parsed_recs
 WHERE alloc_json IS NOT NULL
   AND alloc_json -> 'selected' IN ('true'::jsonb, '1'::jsonb)
   AND alloc_json -> 'opb_controller' -> 'enabled' IN ('true'::jsonb, '1'::jsonb)
 ORDER BY date DESC, rank ASC, id ASC
 LIMIT $3
""".strip()


def build_load_canonical_opb_horizons_pg_sql(pair_count: int) -> str:
    """Build PG-native learning.price_horizon_labels_v1 VALUES-join query for `_load_canonical_opb_reward_rows`."""
    n = int(pair_count)
    if n <= 0:
        raise ValueError("pair_count must be positive")
    values_sql = ",".join(f"(${2 * i + 1}::bigint, ${2 * i + 2}::text)" for i in range(n))
    proj_idx = 2 * n + 1
    return (
        f"WITH requested(stock_id, price_date) AS (VALUES {values_sql}) "
        "SELECT ph.stock_id, ph.price_date, ph.entry_date, "
        "ph.entry_raw_open, ph.entry_adjustment_factor, "
        "ph.exit_date, ph.exit_raw_close, ph.exit_adjustment_factor, "
        "ph.outcome_known_date "
        "FROM requested AS requested "
        "JOIN learning.price_horizon_labels_v1 ph "
        "ON ph.stock_id = requested.stock_id "
        "AND ph.price_date = requested.price_date "
        f"WHERE ph.projection_version = ${proj_idx} "
        "ORDER BY ph.stock_id ASC, ph.price_date ASC"
    )


def build_load_canonical_opb_predictions_pg_sql(triple_count: int) -> str:
    """Build PG-native learning.predictions VALUES-join query for `_load_canonical_opb_reward_rows`."""
    n = int(triple_count)
    if n <= 0:
        raise ValueError("triple_count must be positive")
    values_sql = ",".join(
        f"(${3 * i + 1}::bigint, ${3 * i + 2}::text, ${3 * i + 3}::text)" for i in range(n)
    )
    return (
        f"WITH requested(stock_id, prediction_date, entry_date) AS (VALUES {values_sql}) "
        "SELECT stock_id, prediction_date, trade_pnl_pct, trade_pnl_r, "
        "verified_at, verification_label_known_date "
        "FROM ("
        "SELECT p.stock_id, "
        "sv_compat.sqlite_date(p.prediction_date) AS prediction_date, "
        "p.trade_pnl_pct, p.trade_pnl_r, p.verified_at, p.verification_label_known_date, "
        "ROW_NUMBER() OVER ("
        "PARTITION BY p.stock_id, sv_compat.sqlite_date(p.prediction_date) "
        "ORDER BY sv_compat.sqlite_datetime(p.generated_at) DESC NULLS LAST, p.id DESC"
        ") AS row_number "
        "FROM learning.predictions p "
        "JOIN requested AS requested "
        "ON requested.stock_id = p.stock_id "
        "AND requested.prediction_date = sv_compat.sqlite_date(p.prediction_date) "
        "WHERE p.model_name = 'ensemble' "
        "AND sv_compat.sqlite_datetime(p.generated_at) < sv_compat.sqlite_datetime(requested.entry_date || ' 01:00:00')"
        ") AS ranked "
        "WHERE row_number = 1 "
        "ORDER BY stock_id ASC, prediction_date ASC NULLS FIRST"
    )


PRUNE_PREMARKET_SERVING_PREDICTIONS_PG_SQL = """
DELETE FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date < $1
""".strip()

SELECT_EXISTING_SERVING_PREDICTION_STOCK_IDS_PG_SQL = """
SELECT stock_id
  FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date = $1
 ORDER BY stock_id ASC
""".strip()


def build_delete_stale_serving_predictions_pg_sql(stock_id_count: int) -> str:
    """Build PG-native paper.premarket_serving_predictions_v1 stale delete for `write_serving_predictions_to_paper`."""
    n = int(stock_id_count)
    if n <= 0:
        raise ValueError("stock_id_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(2, n + 2))
    return (
        "DELETE FROM paper.premarket_serving_predictions_v1 "
        f"WHERE prediction_date = $1 AND stock_id IN ({placeholders})"
    )


UPSERT_PREMARKET_SERVING_PREDICTION_PG_SQL = """
INSERT INTO paper.premarket_serving_predictions_v1 (
    prediction_date, stock_id, producer_run_id, model_name,
    entry_price, stop_loss, target1, target2, forecast_data, execution_checksum
) VALUES ($1, $2, $3, 'ensemble', $4, $5, $6, $7, $8, $9)
ON CONFLICT (prediction_date, stock_id) DO UPDATE SET
    producer_run_id = EXCLUDED.producer_run_id,
    model_name = EXCLUDED.model_name,
    entry_price = EXCLUDED.entry_price,
    stop_loss = EXCLUDED.stop_loss,
    target1 = EXCLUDED.target1,
    target2 = EXCLUDED.target2,
    forecast_data = EXCLUDED.forecast_data,
    execution_checksum = EXCLUDED.execution_checksum,
    generated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
""".strip()

DELETE_EXPIRED_PREMARKET_SERVING_PREDICTIONS_PG_SQL = """
DELETE FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date < $1
""".strip()

READBACK_PREMARKET_SERVING_PREDICTIONS_PG_SQL = """
SELECT stock_id, model_name, entry_price, stop_loss, target1, target2,
       forecast_data, execution_checksum, generated_at
  FROM paper.premarket_serving_predictions_v1
 WHERE prediction_date = $1
   AND producer_run_id = $2
 ORDER BY stock_id ASC
""".strip()


def build_delete_ensemble_predictions_pg_sql(has_run_date: bool = True) -> str:
    """Build PG-native learning.predictions ensemble DELETE for `write_predictions_to_d1`."""
    date_pred = (
        f"{COL_PREDICTION_DATE} = $2"
        if has_run_date
        else f"{COL_PREDICTION_DATE} = to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '8 hours', 'YYYY-MM-DD')"
    )
    return (
        f"DELETE FROM learning.predictions "
        f"WHERE {COL_STOCK_ID} = $1 AND {COL_MODEL_NAME} = 'ensemble' AND {date_pred}"
    )


def build_delete_non_ensemble_predictions_pg_sql(has_run_date: bool = True) -> str:
    """Build PG-native learning.predictions non-ensemble DELETE for `write_predictions_to_d1`."""
    date_pred = (
        f"{COL_PREDICTION_DATE} = $2"
        if has_run_date
        else f"{COL_PREDICTION_DATE} = to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '8 hours', 'YYYY-MM-DD')"
    )
    return (
        f"DELETE FROM learning.predictions "
        f"WHERE {COL_STOCK_ID} = $1 AND {COL_MODEL_NAME} != 'ensemble' AND {date_pred}"
    )


INSERT_PER_MODEL_PREDICTION_PG_SQL = f"""
INSERT INTO learning.predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES ($1, $2, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
""".strip()

DELETE_L2_TIMESFM_FUNNEL_ITEMS_PG_SQL = """
DELETE FROM ops.screener_funnel_items
 WHERE run_id = $1
   AND date = $2
   AND stage = 'layer2_timesfm_enrichment'
""".strip()

INSERT_L2_TIMESFM_FUNNEL_ITEM_PG_SQL = """
INSERT INTO ops.screener_funnel_items
  (run_id, date, symbol, name, stage, decision, reason_code,
   score_before, score_after, rank, evidence)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
""".strip()

DELETE_L3_GATE_FUNNEL_ITEMS_PG_SQL = """
DELETE FROM ops.screener_funnel_items
 WHERE run_id = $1
   AND date = $2
   AND stage = $3
""".strip()

INSERT_L3_GATE_FUNNEL_ITEM_PG_SQL = """
INSERT INTO ops.screener_funnel_items
  (run_id, date, symbol, name, stage, decision, reason_code,
   score_before, score_after, rank, evidence)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
""".strip()

LATEST_SCREENER_SEED_SYMBOLS_PG_SQL = """
WITH latest_screener_run AS (
    SELECT run_id
      FROM ops.screener_funnel_runs
     WHERE date = $1
       AND status = 'success'
     ORDER BY created_at DESC, run_id ASC
     LIMIT 1
)
SELECT latest.run_id, sfi.symbol
  FROM latest_screener_run latest
  LEFT JOIN ops.screener_funnel_items sfi
    ON sfi.run_id = latest.run_id
   AND (
        (sfi.stage = 'l1_candidate_seed_after_overlay' AND sfi.decision = 'selected')
     OR (sfi.stage = 'final_selection' AND sfi.decision = 'selected')
   )
 ORDER BY sfi.id ASC NULLS FIRST
""".strip()


def build_existing_recommendation_seed_stock_ids_pg_sql(stock_id_count: int) -> str:
    """Build PG-native core.daily_recommendations seed lookup for `_existing_recommendation_seed_stock_ids`."""
    n = int(stock_id_count)
    if n <= 0:
        raise ValueError("stock_id_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(2, n + 2))
    return (
        "SELECT stock_id, symbol "
        "FROM core.daily_recommendations "
        f"WHERE date = $1 AND stock_id IN ({placeholders}) "
        "ORDER BY id ASC"
    )


SELECT_TRADABLE_ML_RECOMMENDATIONS_PG_SQL = """
SELECT stock_id, symbol
  FROM core.daily_recommendations
 WHERE date = $1
   AND COALESCE(recommendation_lane, 'tradable') = 'tradable'
   AND COALESCE(eligible_for_ml, 1) = 1
 ORDER BY id ASC
""".strip()


def build_delete_stale_recommendation_rows_pg_sql(stock_id_count: int) -> str:
    """Build PG-native core.daily_recommendations stale delete for `_delete_stale_recommendation_rows`."""
    n = int(stock_id_count)
    if n <= 0:
        raise ValueError("stock_id_count must be positive")
    placeholders = ",".join(f"${i}" for i in range(2, n + 2))
    return (
        "DELETE FROM core.daily_recommendations "
        f"WHERE date = $1 AND stock_id IN ({placeholders})"
    )


UPDATE_DAILY_RECOMMENDATION_PG_SQL = """
UPDATE core.daily_recommendations SET
    symbol = $1,
    name = $2,
    sector = $3,
    rank = $4,
    score = $5,
    signal = $6,
    confidence = $7,
    reason = $8,
    watch_points = $9,
    has_buy_signal = $10,
    current_price = $11,
    foreign_net_5d = $12,
    trust_net_5d = $13,
    rsi14 = $14,
    macd_hist = $15,
    chip_score = $16,
    tech_score = $17,
    momentum_score = $18,
    ml_score = $19,
    industry = $20,
    market_segment = $21,
    recommendation_lane = $22,
    eligible_for_ml = $23,
    eligible_for_pending_buy = $24,
    alpha_context = $25,
    alpha_allocation = $26,
    ml_vote_summary = $27,
    score_components = $28
 WHERE date = $29 AND stock_id = $30
""".strip()

UPDATE_FILTERED_DAILY_RECOMMENDATION_PG_SQL = """
UPDATE core.daily_recommendations
   SET score = 0,
       signal = 'NO_SIGNAL',
       confidence = NULL,
       reason = 'Formal ML gate filtered this screener seed; not allocation eligible',
       has_buy_signal = 0,
       eligible_for_ml = 0,
       eligible_for_pending_buy = 0,
       ml_score = 0,
       ml_vote_summary = jsonb_build_object(
         'status', 'filtered',
         'reason', 'formal_ml_gate_filtered'
       )::text,
       score_components = jsonb_build_object(
         'version', 'score_v2_filtered_v1',
         'finalScore', 0,
         'screenerSeedScore', score,
         'eligibleForAllocation', 0,
         'reason', 'formal_ml_gate_filtered'
       )::text,
       watch_points = (
         SELECT CASE
                  WHEN wp IS NULL THEN jsonb_build_array('ml_filter:preserved_screener_seed_not_buy')::text
                  WHEN jsonb_typeof(wp) = 'array' THEN (wp || jsonb_build_array('ml_filter:preserved_screener_seed_not_buy'))::text
                  ELSE wp::text
                END
           FROM (
             SELECT CASE WHEN sv_compat.json_valid(watch_points) THEN watch_points::jsonb ELSE NULL END AS wp
           ) AS _wp
       ),
       alpha_allocation = CASE WHEN $1::text IS NULL THEN NULL ELSE ($1::text::jsonb)::text END
 WHERE date = $2 AND symbol = $3
""".strip()

SELECT_RE_RANK_RECOMMENDATIONS_PG_SQL = """
WITH parsed_scores AS MATERIALIZED (
    SELECT id, symbol, rank, score,
           CASE
             WHEN sv_compat.json_valid(score_components) THEN score_components::jsonb
             ELSE NULL
           END AS sc_json
      FROM core.daily_recommendations
     WHERE date = $1
)
SELECT symbol
  FROM parsed_scores
 ORDER BY rank ASC,
          CASE
            WHEN sc_json IS NOT NULL THEN COALESCE(
              CASE
                WHEN jsonb_typeof(sc_json -> 'finalScore') IN ('number', 'string')
                  AND (sc_json ->> 'finalScore') ~ '^[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?$'
                THEN (sc_json ->> 'finalScore')::double precision
                WHEN jsonb_typeof(sc_json -> 'finalScore') = 'boolean'
                THEN CASE WHEN (sc_json -> 'finalScore') = 'true'::jsonb THEN 1.0 ELSE 0.0 END
                WHEN sc_json ? 'finalScore' AND jsonb_typeof(sc_json -> 'finalScore') <> 'null'
                THEN 0.0
                ELSE NULL
              END,
              CASE
                WHEN jsonb_typeof(sc_json -> 'total') IN ('number', 'string')
                  AND (sc_json ->> 'total') ~ '^[+-]?([0-9]+(\\.[0-9]*)?|\\.[0-9]+)([eE][+-]?[0-9]+)?$'
                THEN (sc_json ->> 'total')::double precision
                WHEN jsonb_typeof(sc_json -> 'total') = 'boolean'
                THEN CASE WHEN (sc_json -> 'total') = 'true'::jsonb THEN 1.0 ELSE 0.0 END
                WHEN sc_json ? 'total' AND jsonb_typeof(sc_json -> 'total') <> 'null'
                THEN 0.0
                ELSE NULL
              END,
              0.0
            )
            ELSE 0.0
          END DESC,
          score DESC,
          id ASC
""".strip()

UPDATE_RECOMMENDATION_RANK_PG_SQL = """
UPDATE core.daily_recommendations
   SET rank = $1
 WHERE date = $2 AND symbol = $3
""".strip()
