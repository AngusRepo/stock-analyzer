from __future__ import annotations

import logging
import math
from dataclasses import asdict, dataclass
from enum import StrEnum
from statistics import median
from typing import Any

logger = logging.getLogger(__name__)
OVERLAY_VOL_REQUIRED_WINDOW = 11  # vol_10d reads 11 closes (vol_3d reads 4)


class AlphaBucket(StrEnum):
    TREND_FOLLOWING = "trend_following"
    MEAN_REVERSION = "mean_reversion"
    BREAKOUT_VOL_EXPANSION = "breakout_vol_expansion"
    DEFENSIVE_ACCUMULATION = "defensive_accumulation"


# Deprecated (Worker merged trading:config): alphaFramework.riskOverlay.liquidityLowVolume and
# extremeVolSkipConfidenceMin. 新程式不讀；保留是為了 config identity 跟 live grant 一致；預計 12/1–12/5
# 用移除型 change type 拿掉。The optional fields below (liquidityPoolMedianRatio, extremeVolAdmission*)
# are absent from the Worker merged config unless trading:config sets them; absent reads these defaults.
DEFAULT_ALPHA_POLICY: dict[str, Any] = {
    "risk_overlay": {
        "volatility_expansion_ratio": 1.8,
        "volatility_expansion_min_3d": 0.025,
        "extreme_vol_threshold": 0.07,
        "high_vol_threshold": 0.035,
        # Relative liquidity buy ban (overlay A, Wei 2026-11-29): a candidate whose lots20 is below
        # this multiple of the day's pool median lots20 is skipped (liquidity_gate). Pre-registered
        # (audits/l3-lowbeta-l4-lowmom-20261128 F15-F16), so never searched.
        "liquidity_pool_median_ratio": 1.0,
        "liquidity_thin_volume": 250_000.0,
        "skip_sizing_cap": 0.35,
        "volatility_expansion_penalty": 1.5,
        "high_vol_penalty": 3.0,
        "extreme_vol_penalty": 8.0,
        "thin_liquidity_penalty": 1.5,
        "low_liquidity_penalty": 5.0,
        "extended_above_fair_value_penalty": 1.0,
        "fragile_structure_penalty": 2.0,
        "constructive_return_min": 0.015,
        "fragile_return_max": -0.04,
        # Extreme-vol admission floor E* (services.l4_extreme_vol_admission, plan A): one-sided
        # confidence (Bonferroni over the candidate floors), sample floor, EWC bandwidth (B =
        # floor(0.4 * days^(2/3)) cosine terms, LLSW 2018) and the E-hat row quantiles tried as floors.
        "extreme_vol_admission_confidence": 0.95,
        "extreme_vol_admission_min_days": 20,
        "extreme_vol_admission_min_rows": 60,
        "extreme_vol_admission_ewc_bandwidth": 0.4,
        "extreme_vol_admission_quantiles": [0.0, 0.5, 0.75, 0.9],
        "fair_value_range_lookback": 10,
        "fair_value_atr_multiplier": 0.75,
        "fair_value_min_pct": 0.01,
        "optimistic_value_atr_multiplier": 1.25,
    },
    "allocation": {
        "engine": "sparse_tangent_inverse_risk",
        "controller": "OnlinePortfolioBandit",
        "buy_signal_count": 5,          # worker DEFAULT_TRADING_CONFIG
        "slate_size": 10,
        "score_round_decimals": 1,
        "objective": "mean_variance_alpha_utility",
        # alpha_strength / risk_aversion / turnover_penalty / l2_penalty: policy v2 owns them in
        # l4Distribution.constraints (NEW-H1f); like the Worker merge, no default fills them here.
        "utility_iterations": 180,
        "weights": {
            "bull": {
                "trend_following": 0.35,
                "breakout_vol_expansion": 0.35,
                "mean_reversion": 0.15,
                "defensive_accumulation": 0.15,
            },
            "bear": {
                "defensive_accumulation": 0.40,
                "mean_reversion": 0.25,
                "trend_following": 0.20,
                "breakout_vol_expansion": 0.15,
            },
            "volatile": {
                "defensive_accumulation": 0.45,
                "breakout_vol_expansion": 0.20,
                "trend_following": 0.20,
                "mean_reversion": 0.15,
            },
            "sideways": {
                "mean_reversion": 0.35,
                "defensive_accumulation": 0.25,
                "breakout_vol_expansion": 0.20,
                "trend_following": 0.20,
            },
        },
    },
    "classification": {
        "breakout_near_high_ratio": 0.995,
        "breakout_return_min": 0.03,
        "breakout_volume_ratio_min": 1.15,
        "breakout_forecast_min": 0.03,
        "trend_return_min": 0.015,
        "trend_forecast_min": 0.0,
        "mean_reversion_rsi_max": 45.0,
        "mean_reversion_return_max": 0.0,
        "mean_reversion_forecast_min": 0.0,
    },
    "regime_bucket_multipliers": {
        "bull": {
            "trend_following": 1.15,
            "breakout_vol_expansion": 1.12,
            "mean_reversion": 0.95,
            "defensive_accumulation": 1.00,
        },
        "bear": {
            "trend_following": 0.78,
            "breakout_vol_expansion": 0.82,
            "mean_reversion": 0.90,
            "defensive_accumulation": 1.08,
        },
        "sideways": {
            "trend_following": 0.92,
            "breakout_vol_expansion": 0.96,
            "mean_reversion": 1.12,
            "defensive_accumulation": 1.00,
        },
        "volatile": {
            "trend_following": 0.86,
            "breakout_vol_expansion": 0.92,
            "mean_reversion": 0.84,
            "defensive_accumulation": 1.10,
        },
    },
    "scoring": {
        "bucket_bonus": {
            "trend_following": 2.0,
            "mean_reversion": 1.0,
            "breakout_vol_expansion": 3.0,
            "defensive_accumulation": 0.5,
        },
        "regime_weight_impact": 10.0,
        "overlay_penalty_impact": 1.0,
        "score_min": -12.0,
        "score_max": 8.0,
        "confidence_weight_impact": 0.25,
        "confidence_penalty_impact": 0.01,
        "confidence_min": 0.75,
        "confidence_max": 1.08,
        "market_heat_impact": 2.0,
        "market_heat_expected_return_max": 0.006,
        "market_heat_expected_return_min_score": 0.35,
    },
    "execution_overlay": {
        "sizing_min": 0.25,
        "sizing_max": 1.25,
        "high_vol_sizing_multiplier": 0.80,
        "extreme_vol_sizing_multiplier": 0.55,
        "thin_liquidity_sizing_multiplier": 0.85,
        "low_liquidity_sizing_multiplier": 0.45,
        "high_vol_stop_multiplier": 1.18,
        "extreme_vol_stop_multiplier": 1.35,
        "mean_reversion_stop_multiplier": 0.95,
        "bull_trend_target_multiplier": 1.12,
        "non_bull_trend_target_multiplier": 1.05,
        "defensive_risk_target_multiplier": 0.92,
    },
}


def _camel_or_snake(src: dict, camel: str, snake: str, default: Any) -> Any:
    return src.get(camel, src.get(snake, default))


def _coalesce(src: dict, *keys: str) -> Any:
    """The Worker merge's `camel ?? snake` (`a ?? b ?? c` for more keys): a null value falls
    through to the next key; None when none holds a value (the caller's default)."""
    for key in keys:
        value = src.get(key)
        if value is not None:
            return value
    return None


def _section(src: Any, *keys: str) -> dict:
    """A config section as the Worker merge picks it (`raw.a ?? raw.b ?? {}`): an empty object is
    kept, never replaced by the next key; a non-object reads every key as undefined there, so {}."""
    value = _coalesce(src, *keys) if isinstance(src, dict) else None
    return value if isinstance(value, dict) else {}


def raw_alpha_framework(config: Any) -> dict:
    """trading:config.alphaFramework as the Worker picks it (`alphaFramework ?? alpha_framework`)."""
    return _section(config, "alphaFramework", "alpha_framework")


def raw_risk_overlay(policy: dict | None) -> dict:
    """trading:config.alphaFramework.riskOverlay as the Worker merge picks it (`riskOverlay ??
    risk_overlay ?? {}`): an empty riskOverlay object is kept, never replaced by risk_overlay. A
    non-object (false, 0, "", a list) reads every key as undefined there: all defaults."""
    return _section(policy, "riskOverlay", "risk_overlay")


# Extreme-vol admission parameters: absent (or null, like the Worker's `??`) is the default; a
# present value is only retyped (an integral number to int, a number to float) and otherwise kept
# as stored, so l4_extreme_vol_admission._validate_params rejects it (gate invalid) instead of a
# silent default the Worker's validateTradingConfig would have refused.
def _admission_int(value: Any, default: int) -> Any:
    if value is None:
        return int(default)
    if (not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
            and float(value).is_integer()):
        return int(value)
    return value


def _admission_float(value: Any, default: float) -> Any:
    if value is None:
        return float(default)
    return float(value) if not isinstance(value, bool) and isinstance(value, (int, float)) else value


LIQUIDITY_RATIO_MAX = 10.0


def liquidity_pool_median_ratio(value: Any) -> float:
    """The stored liquidityPoolMedianRatio: absent (or null) is the default 1.0; anything but a
    finite number in (0, LIQUIDITY_RATIO_MAX] raises (never a silent default: a bad KV value would
    otherwise change which names are banned)."""
    if value is None:
        return float(DEFAULT_ALPHA_POLICY["risk_overlay"]["liquidity_pool_median_ratio"])
    if (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
            or not 0.0 < float(value) <= LIQUIDITY_RATIO_MAX):
        raise ValueError("alpha_policy_liquidity_pool_median_ratio_invalid:" + repr(value)[:40])
    return float(value)


def _valid_extreme_vol_threshold(value: Any) -> bool:
    # The Worker's domain (validateTradingConfig); the high < extreme check is the gate's.
    return (not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
            and 0.0 < float(value) <= 0.50)


def _normalized_extreme_vol_threshold(value: Any) -> Any:
    """The normalized policy keeps an out-of-domain stored value as stored (never coerced to a
    number, never replaced by the default), so l4_extreme_vol_admission.params_from_policy still
    rejects it when handed an already-normalized policy (backtest_engine)."""
    if value is None:
        return float(DEFAULT_ALPHA_POLICY["risk_overlay"]["extreme_vol_threshold"])
    return float(value) if _valid_extreme_vol_threshold(value) else value


def stored_extreme_vol_threshold(value: Any) -> float:
    """The overlay's extreme-vol classification threshold. An out-of-domain value classifies at the
    default 0.07, never at a coerced True->1.0, "0.2" or 0.9 that would silently stop every
    extreme-vol skip; the gate rejects that same value (params_invalid), so every extreme-vol name
    is skipped."""
    if _valid_extreme_vol_threshold(value):
        return float(value)
    return float(DEFAULT_ALPHA_POLICY["risk_overlay"]["extreme_vol_threshold"])


def _admission_quantiles(value: Any, default: list[float]) -> Any:
    if value is None:
        return [float(q) for q in default]
    if isinstance(value, list) and all(isinstance(q, (int, float)) and not isinstance(q, bool) for q in value):
        return [float(q) for q in value]
    return value


def normalize_alpha_policy(raw: dict | None = None) -> dict[str, Any]:
    # Every section and key is read like the Worker's mergeAlphaFrameworkConfig (`??`).
    raw = raw if isinstance(raw, dict) else {}
    default = DEFAULT_ALPHA_POLICY
    raw_overlay = raw_risk_overlay(raw)
    overlay_default = default["risk_overlay"]
    overlay = {
        "volatility_expansion_ratio": _to_float(
            _coalesce(raw_overlay, "volatilityExpansionRatio", "volatility_expansion_ratio"),
            overlay_default["volatility_expansion_ratio"],
        ),
        "volatility_expansion_min_3d": _to_float(
            _coalesce(raw_overlay, "volatilityExpansionMin3d", "volatility_expansion_min_3d"),
            overlay_default["volatility_expansion_min_3d"],
        ),
        "extreme_vol_threshold": _normalized_extreme_vol_threshold(
            _coalesce(raw_overlay, "extremeVolThreshold", "extreme_vol_threshold")),
        "high_vol_threshold": _to_float(
            _coalesce(raw_overlay, "highVolThreshold", "high_vol_threshold"),
            overlay_default["high_vol_threshold"],
        ),
        "liquidity_pool_median_ratio": liquidity_pool_median_ratio(
            _coalesce(raw_overlay, "liquidityPoolMedianRatio", "liquidity_pool_median_ratio")),
        "liquidity_thin_volume": _to_float(
            _coalesce(raw_overlay, "liquidityThinVolume", "liquidity_thin_volume"),
            overlay_default["liquidity_thin_volume"],
        ),
        "skip_sizing_cap": _to_float(
            _coalesce(raw_overlay, "skipSizingCap", "skip_sizing_cap"),
            overlay_default["skip_sizing_cap"],
        ),
        "volatility_expansion_penalty": _to_float(
            _coalesce(raw_overlay, "volatilityExpansionPenalty", "volatility_expansion_penalty"),
            overlay_default["volatility_expansion_penalty"],
        ),
        "high_vol_penalty": _to_float(
            _coalesce(raw_overlay, "highVolPenalty", "high_vol_penalty"),
            overlay_default["high_vol_penalty"],
        ),
        "extreme_vol_penalty": _to_float(
            _coalesce(raw_overlay, "extremeVolPenalty", "extreme_vol_penalty"),
            overlay_default["extreme_vol_penalty"],
        ),
        "thin_liquidity_penalty": _to_float(
            _coalesce(raw_overlay, "thinLiquidityPenalty", "thin_liquidity_penalty"),
            overlay_default["thin_liquidity_penalty"],
        ),
        "low_liquidity_penalty": _to_float(
            _coalesce(raw_overlay, "lowLiquidityPenalty", "low_liquidity_penalty"),
            overlay_default["low_liquidity_penalty"],
        ),
        "extended_above_fair_value_penalty": _to_float(
            _coalesce(raw_overlay, "extendedAboveFairValuePenalty", "extended_above_fair_value_penalty"),
            overlay_default["extended_above_fair_value_penalty"],
        ),
        "fragile_structure_penalty": _to_float(
            _coalesce(raw_overlay, "fragileStructurePenalty", "fragile_structure_penalty"),
            overlay_default["fragile_structure_penalty"],
        ),
        "constructive_return_min": _to_float(
            _coalesce(raw_overlay, "constructiveReturnMin", "constructive_return_min"),
            overlay_default["constructive_return_min"],
        ),
        "fragile_return_max": _to_float(
            _coalesce(raw_overlay, "fragileReturnMax", "fragile_return_max"),
            overlay_default["fragile_return_max"],
        ),
        "extreme_vol_admission_confidence": _admission_float(
            _coalesce(raw_overlay, "extremeVolAdmissionConfidence", "extreme_vol_admission_confidence"),
            overlay_default["extreme_vol_admission_confidence"],
        ),
        "extreme_vol_admission_min_days": _admission_int(
            _coalesce(raw_overlay, "extremeVolAdmissionMinDays", "extreme_vol_admission_min_days"),
            overlay_default["extreme_vol_admission_min_days"],
        ),
        "extreme_vol_admission_min_rows": _admission_int(
            _coalesce(raw_overlay, "extremeVolAdmissionMinRows", "extreme_vol_admission_min_rows"),
            overlay_default["extreme_vol_admission_min_rows"],
        ),
        "extreme_vol_admission_ewc_bandwidth": _admission_float(
            _coalesce(raw_overlay, "extremeVolAdmissionEwcBandwidth", "extreme_vol_admission_ewc_bandwidth"),
            overlay_default["extreme_vol_admission_ewc_bandwidth"],
        ),
        "extreme_vol_admission_quantiles": _admission_quantiles(
            _coalesce(raw_overlay, "extremeVolAdmissionQuantiles", "extreme_vol_admission_quantiles"),
            overlay_default["extreme_vol_admission_quantiles"],
        ),
        "fair_value_range_lookback": int(max(1, min(60, _to_float(
            _coalesce(raw_overlay, "fairValueRangeLookback", "fair_value_range_lookback"),
            overlay_default["fair_value_range_lookback"],
        )))),
        "fair_value_atr_multiplier": _to_float(
            _coalesce(raw_overlay, "fairValueAtrMultiplier", "fair_value_atr_multiplier"),
            overlay_default["fair_value_atr_multiplier"],
        ),
        "fair_value_min_pct": _to_float(
            _coalesce(raw_overlay, "fairValueMinPct", "fair_value_min_pct"),
            overlay_default["fair_value_min_pct"],
        ),
        "optimistic_value_atr_multiplier": _to_float(
            _coalesce(raw_overlay, "optimisticValueAtrMultiplier", "optimistic_value_atr_multiplier"),
            overlay_default["optimistic_value_atr_multiplier"],
        ),
    }

    raw_alloc = _section(raw, "allocation")
    alloc_default = default["allocation"]
    weights = {
        regime: dict(bucket_weights)
        for regime, bucket_weights in alloc_default["weights"].items()
    }
    raw_weights = _section(raw_alloc, "weights")
    for regime, current in weights.items():       # the Worker merges these four regimes only
        bucket_weights = raw_weights.get(regime)
        if isinstance(bucket_weights, dict):
            for bucket in AlphaBucket:
                value = bucket_weights.get(bucket.value)
                if value is not None:
                    current[bucket.value] = max(0.0, _to_float(value, current.get(bucket.value, 0.0)))
    slate_size = int(max(1, min(30, _to_float(
        _coalesce(raw_alloc, "slateSize", "slate_size"),
        alloc_default["slate_size"],
    ))))
    buy_signal_count = int(max(1, min(30, _to_float(
        _coalesce(raw_alloc, "buySignalCount", "buy_signal_count"),
        alloc_default["buy_signal_count"],
    ))))
    allocation_engine = str(
        _coalesce(raw_alloc, "engine", "method")
        or alloc_default["engine"]
    ).strip()
    allocation_controller = str(
        _coalesce(raw_alloc, "controller")
        or alloc_default["controller"]
    ).strip()
    score_round_decimals = int(max(0, min(6, _to_float(
        _coalesce(raw_alloc, "scoreRoundDecimals", "score_round_decimals"),
        alloc_default["score_round_decimals"],
    ))))
    allocation_objective = str(
        _coalesce(raw_alloc, "objective", "allocationObjective", "allocation_objective")
        or alloc_default["objective"]
    ).strip()
    # NEW-H1f stage 1: a copy of a v2-owned knob is read back only while raw KV still holds it.
    v2_owned_copies = {}
    for key, camel in (("alpha_strength", "alphaStrength"), ("risk_aversion", "riskAversion"),
                       ("turnover_penalty", "turnoverPenalty"), ("l2_penalty", "l2Penalty")):
        raw_value = _coalesce(raw_alloc, camel, key)
        if raw_value is not None:
            v2_owned_copies[key] = max(0.0, _to_float(raw_value, 0.0))
    utility_iterations = int(max(40, min(500, _to_float(
        _coalesce(raw_alloc, "utilityIterations", "utility_iterations"),
        alloc_default["utility_iterations"],
    ))))
    raw_scoring = _section(raw, "scoring")
    scoring_default = default["scoring"]
    raw_bucket_bonus = _section(raw_scoring, "bucketBonus", "bucket_bonus")
    scoring = {
        "bucket_bonus": {
            bucket.value: max(0.0, _to_float(
                raw_bucket_bonus.get(bucket.value),
                scoring_default["bucket_bonus"][bucket.value],
            ))
            for bucket in AlphaBucket
        },
        "regime_weight_impact": _to_float(
            _coalesce(raw_scoring, "regimeWeightImpact", "regime_weight_impact"),
            scoring_default["regime_weight_impact"],
        ),
        "overlay_penalty_impact": _to_float(
            _coalesce(raw_scoring, "overlayPenaltyImpact", "overlay_penalty_impact"),
            scoring_default["overlay_penalty_impact"],
        ),
        "score_min": _to_float(_coalesce(raw_scoring, "scoreMin", "score_min"), scoring_default["score_min"]),
        "score_max": _to_float(_coalesce(raw_scoring, "scoreMax", "score_max"), scoring_default["score_max"]),
        "confidence_weight_impact": _to_float(
            _coalesce(raw_scoring, "confidenceWeightImpact", "confidence_weight_impact"),
            scoring_default["confidence_weight_impact"],
        ),
        "confidence_penalty_impact": _to_float(
            _coalesce(raw_scoring, "confidencePenaltyImpact", "confidence_penalty_impact"),
            scoring_default["confidence_penalty_impact"],
        ),
        "confidence_min": _to_float(
            _coalesce(raw_scoring, "confidenceMin", "confidence_min"),
            scoring_default["confidence_min"],
        ),
        "confidence_max": _to_float(
            _coalesce(raw_scoring, "confidenceMax", "confidence_max"),
            scoring_default["confidence_max"],
        ),
        "market_heat_impact": _to_float(
            _coalesce(raw_scoring, "marketHeatImpact", "market_heat_impact"),
            scoring_default["market_heat_impact"],
        ),
        "market_heat_expected_return_max": max(0.0, _to_float(
            _coalesce(raw_scoring, "marketHeatExpectedReturnMax", "market_heat_expected_return_max"),
            scoring_default["market_heat_expected_return_max"],
        )),
        "market_heat_expected_return_min_score": min(1.0, max(0.0, _to_float(
            _coalesce(raw_scoring, "marketHeatExpectedReturnMinScore", "market_heat_expected_return_min_score"),
            scoring_default["market_heat_expected_return_min_score"],
        ))),
    }
    if scoring["score_min"] > scoring["score_max"]:
        scoring["score_min"], scoring["score_max"] = scoring["score_max"], scoring["score_min"]
    if scoring["confidence_min"] > scoring["confidence_max"]:
        scoring["confidence_min"], scoring["confidence_max"] = scoring["confidence_max"], scoring["confidence_min"]

    raw_execution = _section(raw, "executionOverlay", "execution_overlay")
    execution_default = default["execution_overlay"]
    execution_overlay = {
        "sizing_min": _to_float(_coalesce(raw_execution, "sizingMin", "sizing_min"), execution_default["sizing_min"]),
        "sizing_max": _to_float(_coalesce(raw_execution, "sizingMax", "sizing_max"), execution_default["sizing_max"]),
        "high_vol_sizing_multiplier": _to_float(
            _coalesce(raw_execution, "highVolSizingMultiplier", "high_vol_sizing_multiplier"),
            execution_default["high_vol_sizing_multiplier"],
        ),
        "extreme_vol_sizing_multiplier": _to_float(
            _coalesce(raw_execution, "extremeVolSizingMultiplier", "extreme_vol_sizing_multiplier"),
            execution_default["extreme_vol_sizing_multiplier"],
        ),
        "thin_liquidity_sizing_multiplier": _to_float(
            _coalesce(raw_execution, "thinLiquiditySizingMultiplier", "thin_liquidity_sizing_multiplier"),
            execution_default["thin_liquidity_sizing_multiplier"],
        ),
        "low_liquidity_sizing_multiplier": _to_float(
            _coalesce(raw_execution, "lowLiquiditySizingMultiplier", "low_liquidity_sizing_multiplier"),
            execution_default["low_liquidity_sizing_multiplier"],
        ),
        "high_vol_stop_multiplier": _to_float(
            _coalesce(raw_execution, "highVolStopMultiplier", "high_vol_stop_multiplier"),
            execution_default["high_vol_stop_multiplier"],
        ),
        "extreme_vol_stop_multiplier": _to_float(
            _coalesce(raw_execution, "extremeVolStopMultiplier", "extreme_vol_stop_multiplier"),
            execution_default["extreme_vol_stop_multiplier"],
        ),
        "mean_reversion_stop_multiplier": _to_float(
            _coalesce(raw_execution, "meanReversionStopMultiplier", "mean_reversion_stop_multiplier"),
            execution_default["mean_reversion_stop_multiplier"],
        ),
        "bull_trend_target_multiplier": _to_float(
            _coalesce(raw_execution, "bullTrendTargetMultiplier", "bull_trend_target_multiplier"),
            execution_default["bull_trend_target_multiplier"],
        ),
        "non_bull_trend_target_multiplier": _to_float(
            _coalesce(raw_execution, "nonBullTrendTargetMultiplier", "non_bull_trend_target_multiplier"),
            execution_default["non_bull_trend_target_multiplier"],
        ),
        "defensive_risk_target_multiplier": _to_float(
            _coalesce(raw_execution, "defensiveRiskTargetMultiplier", "defensive_risk_target_multiplier"),
            execution_default["defensive_risk_target_multiplier"],
        ),
    }
    if execution_overlay["sizing_min"] > execution_overlay["sizing_max"]:
        execution_overlay["sizing_min"], execution_overlay["sizing_max"] = execution_overlay["sizing_max"], execution_overlay["sizing_min"]

    raw_classification = _section(raw, "classification")
    classification_default = default["classification"]
    classification = {
        "breakout_near_high_ratio": _to_float(
            _coalesce(raw_classification, "breakoutNearHighRatio", "breakout_near_high_ratio"),
            classification_default["breakout_near_high_ratio"],
        ),
        "breakout_return_min": _to_float(
            _coalesce(raw_classification, "breakoutReturnMin", "breakout_return_min"),
            classification_default["breakout_return_min"],
        ),
        "breakout_volume_ratio_min": _to_float(
            _coalesce(raw_classification, "breakoutVolumeRatioMin", "breakout_volume_ratio_min"),
            classification_default["breakout_volume_ratio_min"],
        ),
        "breakout_forecast_min": _to_float(
            _coalesce(raw_classification, "breakoutForecastMin", "breakout_forecast_min"),
            classification_default["breakout_forecast_min"],
        ),
        "trend_return_min": _to_float(
            _coalesce(raw_classification, "trendReturnMin", "trend_return_min"),
            classification_default["trend_return_min"],
        ),
        "trend_forecast_min": _to_float(
            _coalesce(raw_classification, "trendForecastMin", "trend_forecast_min"),
            classification_default["trend_forecast_min"],
        ),
        "mean_reversion_rsi_max": _to_float(
            _coalesce(raw_classification, "meanReversionRsiMax", "mean_reversion_rsi_max"),
            classification_default["mean_reversion_rsi_max"],
        ),
        "mean_reversion_return_max": _to_float(
            _coalesce(raw_classification, "meanReversionReturnMax", "mean_reversion_return_max"),
            classification_default["mean_reversion_return_max"],
        ),
        "mean_reversion_forecast_min": _to_float(
            _coalesce(raw_classification, "meanReversionForecastMin", "mean_reversion_forecast_min"),
            classification_default["mean_reversion_forecast_min"],
        ),
    }
    classification["breakout_near_high_ratio"] = _to_float(
        min(1.0, max(0.80, classification["breakout_near_high_ratio"])),
        classification_default["breakout_near_high_ratio"],
    )

    raw_multipliers = _section(raw, "regimeBucketMultipliers", "regime_bucket_multipliers")
    multiplier_default = default["regime_bucket_multipliers"]
    regime_bucket_multipliers = {
        regime: dict(bucket_weights)
        for regime, bucket_weights in multiplier_default.items()
    }
    for regime, current in regime_bucket_multipliers.items():     # the Worker's four regimes only
        bucket_weights = raw_multipliers.get(regime)
        if isinstance(bucket_weights, dict):
            for bucket in AlphaBucket:
                if bucket.value in bucket_weights:
                    current[bucket.value] = max(0.0, min(3.0, _to_float(bucket_weights[bucket.value], current[bucket.value])))

    allocator_ev_fusion = (
        raw.get("allocator_ev_fusion")
        or raw.get("allocatorEvFusion")
        or raw.get("allocatorEVFusion")
        or raw.get("allocationEvFusion")
    )
    raw_ensemble_v2 = raw.get("ensemble_v2") if isinstance(raw.get("ensemble_v2"), dict) else {}
    if allocator_ev_fusion is None and raw_ensemble_v2:
        allocator_ev_fusion = (
            raw_ensemble_v2.get("allocator_ev_fusion")
            or raw_ensemble_v2.get("allocatorEvFusion")
            or raw_ensemble_v2.get("allocatorEVFusion")
            or raw_ensemble_v2.get("allocationEvFusion")
        )

    # Match the canonical Worker owner: presence, not truthiness, determines
    # precedence. Explicit null clears a prior; {} cannot revive a stale alias. Only
    # alphaFramework.allocation holds it: the Worker reads no top-level opbArmPrior.
    opb_arm_prior = _camel_or_snake(raw_alloc, "opbArmPrior", "opb_arm_prior", None)
    if opb_arm_prior is not None and not isinstance(opb_arm_prior, dict):
        raise ValueError('opb_arm_prior_config_invalid')

    return {
        "risk_overlay": overlay,
        "allocation": {
            "engine": allocation_engine,
            "controller": allocation_controller,
            "buy_signal_count": buy_signal_count,
            "slate_size": slate_size,
            "score_round_decimals": score_round_decimals,
            "objective": allocation_objective,
            **v2_owned_copies,
            "utility_iterations": utility_iterations,
            "opb_arm_prior": opb_arm_prior,
            "weights": weights,
        },
        "classification": classification,
        "regime_bucket_multipliers": regime_bucket_multipliers,
        "scoring": scoring,
        "execution_overlay": execution_overlay,
        "allocator_ev_fusion": allocator_ev_fusion,
    }


@dataclass(frozen=True)
class RiskOverlay:
    volatility_level: str
    liquidity_level: str
    structure: str
    skip: bool
    penalty: float
    flags: list[str]
    volatility_detail: dict[str, Any]
    liquidity_detail: dict[str, float]
    structure_detail: dict[str, Any]
    # Extreme-vol only: whether the E* evidence floor admitted the name (None otherwise).
    extreme_vol_admission: dict[str, Any] | None = None
    # The relative liquidity buy ban (liquidity_gate): lots20, the pool median, ratio and reason.
    liquidity_gate: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class AlphaContext:
    edge_bucket: AlphaBucket
    regime: str
    regime_surface: dict[str, float]
    regime_weight: float
    score_adjustment: float
    market_heat_score: float
    market_heat_alpha: float
    market_heat_expected_return: float
    confidence_multiplier: float
    sizing_multiplier: float
    stop_multiplier: float
    target_multiplier: float
    risk_overlay: RiskOverlay

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["edge_bucket"] = self.edge_bucket.value
        data["risk_overlay"] = self.risk_overlay.to_dict()
        return data


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
        return out if math.isfinite(out) else default
    except (TypeError, ValueError):
        return default


def _sorted_price_rows(payload: dict | None) -> list[dict]:
    prices = (payload or {}).get("prices") or []
    rows = [row for row in prices if isinstance(row, dict)]
    if any(row.get("date") for row in rows):
        return sorted(rows, key=lambda row: str(row.get("date") or ""))
    return rows


def _finite_positive(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) and out > 0 else None


def _extract_adj_closes(payload: dict | None) -> list[float]:
    """Contiguous tail of finite positive adj_close values (never falls back to raw close)."""
    tail: list[float] = []
    for row in reversed(_sorted_price_rows(payload)):
        value = _finite_positive(row.get("adj_close"))
        if value is None:
            break
        tail.append(value)
    tail.reverse()
    return tail


def _extract_adj_closes_for_volatility(payload: dict | None) -> tuple[list[float], bool]:
    """Extract canonical adjusted closes (adj_close) for overlay volatility.

    Never falls back to unadjusted `close`. Returns `(adj_closes, missing)`: `missing` is True
    when there are no price rows or any row in the required overlay-volatility window
    (`rows[-11:]`, feeding vol_10d and vol_3d) lacks a finite positive `adj_close`.
    """
    rows = _sorted_price_rows(payload)
    if not rows:
        return [], True
    required = min(len(rows), OVERLAY_VOL_REQUIRED_WINDOW)
    tail = _extract_adj_closes(payload)
    if len(tail) < required:
        return [], True
    return tail, False


def _extract_volumes(payload: dict | None) -> list[float]:
    volumes: list[float] = []
    for row in _sorted_price_rows(payload):
        value = row.get("volume") or row.get("Trading_Volume")
        volumes.append(max(0.0, _to_float(value, 0.0)))
    return volumes


def _extract_price_volume_rows(payload: dict | None) -> list[dict[str, float]]:
    rows: list[dict[str, float]] = []
    for row in _sorted_price_rows(payload):
        close = _to_float(row.get("close"), 0.0)
        if close <= 0:
            continue
        rows.append({
            "date": row.get("date") or "",
            "close": close,
            "high": _to_float(row.get("high"), close),
            "low": _to_float(row.get("low"), close),
            "volume": max(0.0, _to_float(row.get("volume") or row.get("Trading_Volume"), 0.0)),
        })
    return rows


def _last_indicator(payload: dict | None) -> dict:
    indicators = (payload or {}).get("indicators") or []
    return indicators[-1] if indicators and isinstance(indicators[-1], dict) else {}


def _pct_change(closes: list[float], lookback: int) -> float:
    if len(closes) <= lookback or closes[-lookback - 1] <= 0:
        return 0.0
    return closes[-1] / closes[-lookback - 1] - 1.0


def _realized_volatility(closes: list[float], lookback: int = 10) -> float:
    if len(closes) < 3:
        return 0.0
    window = closes[-(lookback + 1):]
    returns = [
        window[i] / window[i - 1] - 1.0
        for i in range(1, len(window))
        if window[i - 1] > 0
    ]
    if len(returns) < 2:
        return 0.0
    mean = sum(returns) / len(returns)
    variance = sum((ret - mean) ** 2 for ret in returns) / (len(returns) - 1)
    return math.sqrt(max(0.0, variance))


def overlay_volatility(closes: list[float]) -> tuple[float, dict[str, float]]:
    """The volatility the risk overlay grades (extreme / high / normal) and its detail.

    The single definition: build_risk_overlay and the E* gate (l4_extreme_vol_admission) read it."""
    detail = _multi_horizon_volatility(closes)
    return max(detail["vol_10d"], detail["vol_3d"] * 0.75), detail


def _multi_horizon_volatility(closes: list[float]) -> dict[str, float]:
    vol_3d = _realized_volatility(closes, 3)
    vol_10d = _realized_volatility(closes, 10)
    vol_20d = _realized_volatility(closes, 20)
    base = vol_20d if vol_20d > 0 else vol_10d
    expansion_ratio = vol_3d / base if base > 0 else 0.0
    return {
        "vol_3d": round(vol_3d, 6),
        "vol_10d": round(vol_10d, 6),
        "vol_20d": round(vol_20d, 6),
        "expansion_ratio": round(expansion_ratio, 4),
    }


def _liquidity_detail(volumes: list[float]) -> dict[str, float]:
    positive = [v for v in volumes if v > 0]
    med_volume = median(positive) if positive else 0.0
    last_volume = positive[-1] if positive else 0.0
    last_volume_ratio = last_volume / med_volume if med_volume > 0 else 0.0
    return {
        "median_volume": round(med_volume, 2),
        "last_volume": round(last_volume, 2),
        "last_volume_ratio": round(last_volume_ratio, 4),
    }


# lots20 (audits/l3-lowbeta-l4-lowmom-20261128 analyze.py LOTS20): the mean daily volume in lots
# (1,000 shares) over the last 20 sessions up to the signal date, defined when at least 15 of them
# have a volume. Part of the pre-registered rule's definition, not a tunable: changing any of these
# invalidates the F16 evidence. The sessions are the pool's (every date a pool name has a bar), so a
# suspended name has fewer observations instead of an older window.
LOTS20_WINDOW_SESSIONS = 20
LOTS20_MIN_SESSIONS = 15
SHARES_PER_LOT = 1000.0
LIQUIDITY_POOL_SCHEMA = "l4-liquidity-pool-median-v1"


def _volume_by_date(payload: dict | None, signal_date: str | None) -> dict[str, float | None]:
    """Each bar's volume (None when missing or not a finite number >= 0), latest row per date."""
    out: dict[str, float | None] = {}
    for row in (payload or {}).get("prices") or []:
        if not isinstance(row, dict) or not row.get("date"):
            continue
        day = str(row["date"])[:10]
        if signal_date is not None and day > signal_date:
            continue
        value = row.get("volume", row.get("Trading_Volume"))
        ok = not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value >= 0
        out[day] = float(value) if ok else None
    return out


def lots20(payload: dict | None, sessions: list[str], signal_date: str | None = None) -> tuple[float | None, int]:
    """(lots20, observations) of one name over the pool's sessions; lots20 is None below the minimum."""
    volumes = _volume_by_date(payload, signal_date)
    observed = [volumes[d] for d in sessions if volumes.get(d) is not None]
    if len(observed) < LOTS20_MIN_SESSIONS:
        return None, len(observed)
    return sum(v / SHARES_PER_LOT for v in observed) / len(observed), len(observed)


def build_liquidity_pool(payloads: list[dict | None], signal_date: str | None = None) -> dict[str, Any]:
    """The day's pool (one payload per member, None for a member without one; members per
    liquidity_pool_member) and its median lots20 over the members that have one. Built once per
    day, before any candidate is judged."""
    if signal_date is not None:
        signal_date = str(signal_date)[:10]
    by_payload = [_volume_by_date(p, signal_date) for p in payloads]
    sessions = sorted({d for volumes in by_payload for d in volumes})[-LOTS20_WINDOW_SESSIONS:]
    values = [value for value, _ in (lots20(p, sessions, signal_date) for p in payloads) if value is not None]
    return {
        "schema_version": LIQUIDITY_POOL_SCHEMA,
        "signal_date": signal_date,
        "sessions": sessions,
        "pool_size": len(payloads),
        "pool_lots20_observed": len(values),
        "pool_median_lots20": float(median(values)) if values else None,
    }


def liquidity_pool_member(evidence: dict | None) -> bool:
    """A pool name the L3 rank pool scored (r33_rank_evidence role "pool", finite score): the names
    L4 can buy, and the pool the research rule took its median over. Unscored L1 names (mostly new
    listings) and held names outside the pool are judged against it but never set it."""
    if not isinstance(evidence, dict) or evidence.get("role") != "pool":
        return False
    score = evidence.get("score")
    return isinstance(score, (int, float)) and not isinstance(score, bool) and math.isfinite(score)


def _round_or_none(value: float | None, digits: int = 6) -> float | None:
    return None if value is None else round(value, digits)


def liquidity_gate(payload: dict | None, pool: dict | None, ratio: float) -> dict[str, Any]:
    """Admit the name when lots20 >= ratio * pool median lots20; otherwise blocked with a reason:
    liquidity_pool_missing (the caller built no pool), pool_median_unavailable (no pool name has a
    lots20, or the median is not positive), lots20_unavailable (fewer than LOTS20_MIN_SESSIONS observations) or
    lots20_below_pool_median_ratio. Never a default: an unjudged name is never bought."""
    record: dict[str, Any] = {"schema_version": LIQUIDITY_POOL_SCHEMA, "ratio": ratio}
    if not isinstance(pool, dict) or pool.get("schema_version") != LIQUIDITY_POOL_SCHEMA:
        return {**record, "status": "blocked", "reason": "liquidity_pool_missing"}
    sessions = list(pool.get("sessions") or [])
    value, observations = lots20(payload, sessions, pool.get("signal_date"))
    pool_median = pool.get("pool_median_lots20")
    # A zero median (most of the pool with no volume: a data fault) would admit a dead name.
    usable = (isinstance(pool_median, (int, float)) and not isinstance(pool_median, bool)
              and math.isfinite(pool_median) and pool_median > 0)
    threshold = ratio * pool_median if usable else None
    record.update(
        lots20=_round_or_none(value), lots20_observations=observations,
        window_sessions=LOTS20_WINDOW_SESSIONS, min_sessions=LOTS20_MIN_SESSIONS,
        window_start=sessions[0] if sessions else None, window_end=sessions[-1] if sessions else None,
        pool_size=pool.get("pool_size"), pool_lots20_observed=pool.get("pool_lots20_observed"),
        pool_median_lots20=_round_or_none(pool_median) if usable else None, threshold_lots=_round_or_none(threshold),
        lots20_to_pool_median=(None if value is None or not usable else round(value / pool_median, 6)),
    )
    if threshold is None:    # a day fault, whatever the name: reported before the name's own
        return {**record, "status": "blocked", "reason": "pool_median_unavailable"}
    if value is None:
        return {**record, "status": "blocked", "reason": "lots20_unavailable"}
    if value < threshold:
        return {**record, "status": "blocked", "reason": "lots20_below_pool_median_ratio"}
    return {**record, "status": "admitted", "reason": None}


LIQUIDITY_FLAGS = {"low": "low_liquidity", "thin": "thin_liquidity", "normal": None}
VOLATILITY_FLAGS = frozenset({"volatility_expansion", "extreme_volatility", "adj_close_missing", "high_volatility"})


def volatility_tier(payload: dict | None, overlay_policy: dict) -> tuple[str, float, list[str], dict[str, Any], bool]:
    """(level, penalty, flags, volatility_detail, adj_close_missing) from canonical adj_close.

    The one rule build_risk_overlay and the OPB warm-start replay both apply (SPEC §C.1 / §C.3).
    Never falls back to unadjusted close: missing adj_close is treated as extreme_volatility.
    """
    adj_closes, adj_close_missing = _extract_adj_closes_for_volatility(payload)
    if adj_close_missing:
        vol = 0.0
        volatility_detail: dict[str, Any] = {
            "vol_3d": 0.0,
            "vol_10d": 0.0,
            "vol_20d": 0.0,
            "expansion_ratio": 0.0,
            "adj_close_missing": True,
            "price_basis": "adj_close",
        }
        symbol_label = (payload or {}).get("symbol") or (payload or {}).get("stock_id") or "unknown"
        logger.warning(
            "[AlphaFramework] adj_close missing for volatility calculation; "
            "treating as extreme_volatility (forbid buy): symbol=%s rows=%d",
            symbol_label,
            len(_sorted_price_rows(payload)),
        )
    else:
        vol, raw_detail = overlay_volatility(adj_closes)
        volatility_detail = {**raw_detail, "adj_close_missing": False, "price_basis": "adj_close"}

    flags: list[str] = []
    penalty = 0.0
    if (
        not adj_close_missing
        and volatility_detail["expansion_ratio"] >= overlay_policy["volatility_expansion_ratio"]
        and volatility_detail["vol_3d"] >= overlay_policy["volatility_expansion_min_3d"]
    ):
        penalty += float(overlay_policy["volatility_expansion_penalty"])
        flags.append("volatility_expansion")

    if adj_close_missing:
        volatility_level = "extreme"
        penalty += float(overlay_policy["extreme_vol_penalty"])
        flags.append("extreme_volatility")
        flags.append("adj_close_missing")
    elif vol >= stored_extreme_vol_threshold(overlay_policy["extreme_vol_threshold"]):
        volatility_level = "extreme"
        penalty += float(overlay_policy["extreme_vol_penalty"])
        flags.append("extreme_volatility")
    elif vol >= overlay_policy["high_vol_threshold"]:
        volatility_level = "high"
        penalty += float(overlay_policy["high_vol_penalty"])
        flags.append("high_volatility")
    else:
        volatility_level = "normal"

    return volatility_level, penalty, flags, volatility_detail, adj_close_missing


def blocked_adj_close_missing_admission(
    expected_excess: float | None,
    extreme_vol_admission: dict | None,
) -> dict[str, Any]:
    """Fail-closed admission record when adj_close is missing (never admitted by any E* gate)."""
    from services.l4_extreme_vol_admission import VIEW_SCHEMA

    finite_ehat = (
        isinstance(expected_excess, (int, float))
        and not isinstance(expected_excess, bool)
        and math.isfinite(expected_excess)
    )
    gate_checksum = (
        extreme_vol_admission.get("gate_checksum")
        if isinstance(extreme_vol_admission, dict) and extreme_vol_admission.get("schema_version") == VIEW_SCHEMA
        else None
    )
    return {
        "status": "blocked_adj_close_missing",
        "ehat": float(expected_excess) if finite_ehat else None,
        "ehat_floor": None,
        "gate_checksum": gate_checksum,
    }


def liquidity_tier(gate: dict, median_volume: Any, overlay_policy: dict) -> tuple[str, float, str | None]:
    """(level, penalty, flag) of a judged name: low when the relative ban blocks it, else thin when
    its 1280-row median volume is under liquidityThinVolume (or unknown), else normal. The one
    rule build_risk_overlay and the OPB warm-start replay both apply."""
    if gate.get("status") != "admitted":
        return "low", float(overlay_policy["low_liquidity_penalty"]), LIQUIDITY_FLAGS["low"]
    thin = (not isinstance(median_volume, (int, float)) or isinstance(median_volume, bool)
            or not math.isfinite(median_volume) or median_volume < overlay_policy["liquidity_thin_volume"])
    if thin:
        return "thin", float(overlay_policy["thin_liquidity_penalty"]), LIQUIDITY_FLAGS["thin"]
    return "normal", 0.0, None


def _empty_structure_detail(status: str = "no_price_rows", **extra: Any) -> dict[str, Any]:
    return {
        "poc_price": None,
        "fair_value_low": None,
        "fair_value_high": None,
        "price_location": "unknown",
        "volume_weighted_price": None,
        "structure_status": status,
        **extra,
    }


def _price_mismatch_detail(latest: float, expected_current_price: float | None) -> dict[str, Any]:
    expected = _to_float(expected_current_price, 0.0)
    if latest <= 0 or expected <= 0:
        return {"price_mismatch_pct": 0.0, "expected_current_price": expected or None}
    mismatch = abs(latest - expected) / expected
    return {
        "price_mismatch_pct": round(mismatch, 6),
        "expected_current_price": round(expected, 4),
    }


def _structure_detail(
    payload: dict | None,
    policy: dict | None = None,
    expected_current_price: float | None = None,
) -> dict[str, Any]:
    policy = normalize_alpha_policy(policy)
    overlay_policy = policy["risk_overlay"]
    rows = _extract_price_volume_rows(payload)
    if not rows:
        return _empty_structure_detail()
    lookback = int(overlay_policy["fair_value_range_lookback"])
    valuation_rows = rows[-lookback:]
    window_start = str(valuation_rows[0].get("date") or "") if valuation_rows else ""
    window_end = str(valuation_rows[-1].get("date") or "") if valuation_rows else ""
    latest = rows[-1]["close"]
    mismatch = _price_mismatch_detail(latest, expected_current_price)
    if mismatch["price_mismatch_pct"] > 0.02:
        return _empty_structure_detail(
            "price_mismatch",
            latest_close=round(latest, 4),
            window_start_date=window_start or None,
            window_end_date=window_end or None,
            lookback_rows=len(valuation_rows),
            **mismatch,
        )
    total_volume = sum(row["volume"] for row in valuation_rows)
    weighted_price = (
        sum(row["close"] * row["volume"] for row in valuation_rows) / total_volume
        if total_volume > 0
        else sum(row["close"] for row in valuation_rows) / len(valuation_rows)
    )
    avg_range = sum(max(0.0, row["high"] - row["low"]) for row in rows[-lookback:]) / min(len(rows), lookback)
    profile_low = min(row["low"] for row in valuation_rows)
    profile_high = max(row["high"] for row in valuation_rows)
    bin_count = max(8, min(48, int(math.sqrt(len(valuation_rows)) * 8)))
    bin_width = max((profile_high - profile_low) / bin_count, weighted_price * 0.001, 0.01)
    volume_bins: dict[int, float] = {}
    for row in valuation_rows:
        low_idx = int(math.floor((row["low"] - profile_low) / bin_width))
        high_idx = int(math.floor((row["high"] - profile_low) / bin_width))
        if high_idx < low_idx:
            low_idx, high_idx = high_idx, low_idx
        touched = max(1, high_idx - low_idx + 1)
        volume_share = row["volume"] / touched if row["volume"] > 0 else 1.0 / touched
        for idx in range(low_idx, high_idx + 1):
            volume_bins[idx] = volume_bins.get(idx, 0.0) + volume_share
    fair_half_width = max(
        avg_range * overlay_policy["fair_value_atr_multiplier"],
        weighted_price * overlay_policy["fair_value_min_pct"],
    )
    policy_fair_low = weighted_price - fair_half_width
    policy_fair_high = weighted_price + fair_half_width
    if volume_bins:
        poc_idx = max(volume_bins, key=lambda idx: volume_bins[idx])
        poc = profile_low + (poc_idx + 0.5) * bin_width
        target_volume = sum(volume_bins.values()) * 0.70
        selected = {poc_idx}
        selected_volume = volume_bins[poc_idx]
        left = poc_idx - 1
        right = poc_idx + 1
        while selected_volume < target_volume and (left in volume_bins or right in volume_bins):
            left_vol = volume_bins.get(left, -1.0)
            right_vol = volume_bins.get(right, -1.0)
            if right_vol >= left_vol:
                selected.add(right)
                selected_volume += max(0.0, right_vol)
                right += 1
            else:
                selected.add(left)
                selected_volume += max(0.0, left_vol)
                left -= 1
        value_area_low = profile_low + min(selected) * bin_width
        value_area_high = profile_low + (max(selected) + 1) * bin_width
        fair_low = max(value_area_low, policy_fair_low)
        fair_high = min(value_area_high, policy_fair_high)
        if fair_low > fair_high:
            fair_low = policy_fair_low
            fair_high = policy_fair_high
        value_area_volume_pct = selected_volume / sum(volume_bins.values()) if volume_bins else 0.0
    else:
        poc = weighted_price
        fair_low = policy_fair_low
        fair_high = policy_fair_high
        value_area_volume_pct = 0.0
    optimistic_half_width = max(
        avg_range * overlay_policy["optimistic_value_atr_multiplier"],
        weighted_price * overlay_policy["fair_value_min_pct"],
    )
    optimistic_low = fair_high
    optimistic_high = weighted_price + optimistic_half_width
    if optimistic_high < optimistic_low:
        optimistic_high = optimistic_low
    if latest > optimistic_high:
        optimistic_status = "exceeded"
    elif optimistic_low <= latest <= optimistic_high:
        optimistic_status = "inside_optimistic_range"
    else:
        optimistic_status = "upside_available"
    upside_to_optimistic_high_pct = (
        (optimistic_high - latest) / latest
        if latest > 0
        else 0.0
    )
    if latest < fair_low:
        location = "below_fair_value"
    elif latest > fair_high:
        location = "above_fair_value"
    else:
        location = "in_fair_value"
    return {
        "poc_price": round(poc, 4),
        "fair_value_low": round(fair_low, 4),
        "fair_value_high": round(fair_high, 4),
        "optimistic_value_low": round(optimistic_low, 4),
        "optimistic_value_high": round(optimistic_high, 4),
        "optimistic_value_status": optimistic_status,
        "upside_to_optimistic_high_pct": round(upside_to_optimistic_high_pct, 6),
        "value_area_volume_pct": round(value_area_volume_pct, 4),
        "structure_method": "volume_profile_value_area",
        "price_location": location,
        "volume_weighted_price": round(weighted_price, 4),
        "latest_close": round(latest, 4),
        "lookback_rows": len(valuation_rows),
        "window_start_date": window_start or None,
        "window_end_date": window_end or None,
        "structure_status": "ok",
        **mismatch,
    }


def normalize_regime(regime_label: str | None) -> str:
    raw = (regime_label or "").strip().lower()
    if raw.startswith("bull"):
        return "bull"
    if raw.startswith("bear"):
        return "bear"
    if raw.startswith("volatile") or raw.startswith("crisis"):
        return "volatile"
    return "sideways"


def normalize_regime_surface(regime_label: str | None, surface: dict | None = None) -> dict[str, float]:
    weights: dict[str, float] = {"bull": 0.0, "bear": 0.0, "volatile": 0.0, "sideways": 0.0}
    if isinstance(surface, dict):
        for key, value in surface.items():
            regime = normalize_regime(str(key))
            weights[regime] += max(0.0, _to_float(value, 0.0))
    total = sum(weights.values())
    if total <= 0:
        weights[normalize_regime(regime_label)] = 1.0
        return weights
    return {regime: round(value / total, 6) for regime, value in weights.items()}


def dominant_regime(regime_label: str | None, surface: dict | None = None) -> str:
    normalized = normalize_regime_surface(regime_label, surface)
    return max(normalized, key=lambda regime: normalized[regime])


def classify_edge_bucket(rec: dict, ml: dict | None, payload: dict | None, policy: dict | None = None) -> AlphaBucket:
    policy = normalize_alpha_policy(policy)
    classification = policy["classification"]
    closes = _extract_adj_closes(payload)
    latest = closes[-1] if closes else _to_float(rec.get("current_price"), 0.0)
    prev_high = max(closes[:-1]) if len(closes) > 1 else latest
    ret_5d = _pct_change(closes, 5)
    ind = _last_indicator(payload)
    # Keep ma20 on the same adj_close scale as latest when adj_close is available
    # (technical_indicators.ma20 is computed on raw close).
    ma20 = (sum(closes[-20:]) / min(len(closes), 20)) if closes else _to_float(ind.get("ma20"), 0.0)
    rsi = _to_float(ind.get("rsi14"), 50.0)
    forecast = _to_float((ml or {}).get("forecast_pct"), 0.0)
    volumes = _extract_volumes(payload)
    volume_ratio = 1.0
    if len(volumes) >= 4:
        base = median([v for v in volumes[:-1] if v > 0] or [volumes[-1] or 1.0])
        volume_ratio = (volumes[-1] or 0.0) / base if base > 0 else 1.0

    near_breakout = latest > 0 and prev_high > 0 and latest >= prev_high * classification["breakout_near_high_ratio"]
    if (
        near_breakout
        and ret_5d > classification["breakout_return_min"]
        and (
            volume_ratio >= classification["breakout_volume_ratio_min"]
            or forecast >= classification["breakout_forecast_min"]
        )
    ):
        return AlphaBucket.BREAKOUT_VOL_EXPANSION
    if latest > ma20 and ret_5d > classification["trend_return_min"] and forecast > classification["trend_forecast_min"]:
        return AlphaBucket.TREND_FOLLOWING
    if (
        rsi <= classification["mean_reversion_rsi_max"]
        and ret_5d < classification["mean_reversion_return_max"]
        and forecast >= classification["mean_reversion_forecast_min"]
    ):
        return AlphaBucket.MEAN_REVERSION
    return AlphaBucket.DEFENSIVE_ACCUMULATION


def _regime_weight(bucket: AlphaBucket, regime: str, regime_surface: dict | None = None, policy: dict | None = None) -> float:
    policy = normalize_alpha_policy(policy)
    table: dict[str, dict[str, float]] = policy["regime_bucket_multipliers"]
    surface = normalize_regime_surface(regime, regime_surface)
    return sum(surface[name] * _to_float(table.get(name, table["sideways"]).get(bucket.value), 1.0) for name in surface)


_FROM_POLICY = object()


def build_risk_overlay(
    payload: dict | None,
    policy: dict | None = None,
    expected_current_price: float | None = None,
    *,
    expected_excess: float | None = None,
    extreme_vol_admission: dict | None = None,
    admission_params: Any = _FROM_POLICY,
    liquidity_pool: dict | None = None,
) -> RiskOverlay:
    """Extreme vol is skipped unless the E* gate admits the name (E-hat >= E*, plan A); a
    missing, stale or failed gate skips it. Confidence is never read (R33 has none).

    admission_params: the gate parameters of the stored trading:config (None when a stored value
    is invalid). Read from `policy` unless given: normalize_alpha_policy turns an invalid
    extremeVolThreshold into its default, so a caller holding the stored policy passes them.

    liquidity_pool (build_liquidity_pool over the day's scored pool, liquidity_pool_member): low liquidity, the buy
    ban, is lots20 below liquidityPoolMedianRatio x the pool median (liquidity_gate); without a
    pool every name is low. Thin is the 1280-row median volume tier (penalty and sizing only)."""
    if admission_params is _FROM_POLICY:
        from services.l4_extreme_vol_admission import policy_params_or_none
        admission_params = policy_params_or_none(policy)
    policy = normalize_alpha_policy(policy)
    overlay_policy = policy["risk_overlay"]
    volatility_level, vol_penalty, vol_flags, volatility_detail, adj_close_missing = volatility_tier(
        payload, overlay_policy
    )
    adj_tail = _extract_adj_closes(payload)
    volumes = _extract_volumes(payload)
    liquidity_detail = _liquidity_detail(volumes)
    structure_detail = _structure_detail(payload, policy=policy, expected_current_price=expected_current_price)
    flags: list[str] = list(vol_flags)
    penalty = vol_penalty

    gate = liquidity_gate(payload, liquidity_pool, overlay_policy["liquidity_pool_median_ratio"])
    liquidity_level, liquidity_penalty, liquidity_flag = liquidity_tier(
        gate, liquidity_detail["median_volume"], overlay_policy)
    penalty += liquidity_penalty
    if liquidity_flag:
        flags.append(liquidity_flag)

    ret_5d = _pct_change(adj_tail, 5)
    structure = (
        "constructive"
        if ret_5d >= overlay_policy["constructive_return_min"]
        else "fragile"
        if ret_5d <= overlay_policy["fragile_return_max"]
        else "neutral"
    )
    if structure_detail.get("structure_status") == "ok" and structure_detail["price_location"] == "above_fair_value" and volatility_level in {"high", "extreme"}:
        penalty += overlay_policy["extended_above_fair_value_penalty"]
        flags.append("extended_above_fair_value")
    if structure == "fragile":
        penalty += overlay_policy["fragile_structure_penalty"]
        flags.append("fragile_structure")

    admission = None
    if adj_close_missing:
        admission = blocked_adj_close_missing_admission(expected_excess, extreme_vol_admission)
    elif volatility_level == "extreme":
        from services.l4_extreme_vol_admission import decide
        # An invalid KV parameter blocks every extreme-vol name (params_invalid), never a default.
        admission = decide(extreme_vol_admission, ehat=expected_excess, policy_params=admission_params)
    skip = liquidity_level == "low" or adj_close_missing or (admission is not None and admission["status"] != "admitted")
    return RiskOverlay(
        volatility_level=volatility_level,
        liquidity_level=liquidity_level,
        structure=structure,
        skip=skip,
        penalty=round(penalty, 2),
        flags=flags,
        volatility_detail=volatility_detail,
        liquidity_detail=liquidity_detail,
        structure_detail=structure_detail,
        extreme_vol_admission=admission,
        liquidity_gate=gate,
    )


def market_heat_score(rec: dict, ml: dict | None, payload: dict | None, policy: dict | None = None) -> float:
    """Momentum/relative-strength alpha feature for candidate generation and allocation."""
    closes = _extract_adj_closes(payload)
    latest = closes[-1] if closes else _to_float(rec.get("current_price"), 0.0)
    ind = _last_indicator(payload)
    # Keep ma20/ma60 on the same adj_close scale as latest when adj_close is available.
    ma20 = (sum(closes[-20:]) / min(len(closes), 20)) if closes else _to_float(ind.get("ma20"), 0.0)
    ma60 = (sum(closes[-60:]) / min(len(closes), 60)) if closes else _to_float(ind.get("ma60"), 0.0)
    rsi = _to_float(ind.get("rsi14"), _to_float(rec.get("rsi14"), 50.0))
    adx = _to_float(ind.get("adx14"), _to_float(rec.get("adx14"), 0.0))
    macd_hist = _to_float(ind.get("macdHist", ind.get("macd_hist")), _to_float(rec.get("macd_hist"), 0.0))
    ret_5d = _pct_change(closes, 5)
    ret_20d = _pct_change(closes, 20)
    ret_60d = _pct_change(closes, 60)
    volumes = _extract_volumes(payload)
    if len(volumes) >= 4:
        base = median([value for value in volumes[:-1] if value > 0] or [volumes[-1] or 1.0])
        volume_ratio = (volumes[-1] or 0.0) / base if base > 0 else 1.0
    else:
        volume_ratio = 1.0
    forecast = _to_float((ml or {}).get("forecast_pct"), 0.0)
    tech_score = _to_float(rec.get("tech_score"), 0.0)
    momentum_score = _to_float(rec.get("momentum_score"), 0.0)

    trend = 0.0
    if latest > 0 and ma20 > 0:
        trend += min(1.0, max(0.0, latest / ma20 - 1.0) / 0.08) * 0.18
    if latest > 0 and ma60 > 0:
        trend += min(1.0, max(0.0, latest / ma60 - 1.0) / 0.12) * 0.14
    momentum = (
        min(1.0, max(0.0, ret_5d) / 0.05) * 0.16
        + min(1.0, max(0.0, ret_20d) / 0.15) * 0.22
        + min(1.0, max(0.0, ret_60d) / 0.25) * 0.08
        + min(1.0, max(0.0, momentum_score) / 20.0) * 0.08
    )
    volume = min(1.0, max(0.0, volume_ratio - 1.0) / 1.5) * 0.18
    technical = (
        min(1.0, max(0.0, tech_score) / 30.0) * 0.06
        + min(1.0, max(0.0, adx) / 35.0) * 0.04
        + (0.03 if macd_hist > 0 else 0.0)
        + (0.03 if 52 <= rsi <= 72 else 0.0)
    )
    forecast_component = min(1.0, max(0.0, forecast) / 0.05) * 0.06
    exhaustion_penalty = (0.10 if rsi >= 82 else 0.0) + (0.05 if volume_ratio >= 4.0 else 0.0)
    return round(max(0.0, min(1.0, trend + momentum + volume + technical + forecast_component - exhaustion_penalty)), 4)


def market_heat_expected_return(heat_score: float, policy: dict | None = None) -> float:
    policy = normalize_alpha_policy(policy)
    scoring = policy["scoring"]
    floor = scoring["market_heat_expected_return_min_score"]
    if heat_score <= floor:
        return 0.0
    scaled = (heat_score - floor) / max(1e-9, 1.0 - floor)
    return round(scaled * scoring["market_heat_expected_return_max"], 8)


def build_alpha_context(
    rec: dict,
    ml: dict | None,
    payload: dict | None,
    regime_label: str | None = None,
    regime_surface: dict | None = None,
    policy: dict | None = None,
    *,
    liquidity_pool: dict | None = None,
) -> AlphaContext:
    from services.l4_extreme_vol_admission import policy_params_or_none
    admission_params = policy_params_or_none(policy)  # the stored values, before normalizing
    policy = normalize_alpha_policy(policy)
    bucket = classify_edge_bucket(rec, ml, payload, policy=policy)
    surface = normalize_regime_surface(regime_label, regime_surface)
    regime = dominant_regime(regime_label, surface)
    weight = _regime_weight(bucket, regime, surface, policy=policy)
    overlay = build_risk_overlay(
        payload,
        policy=policy,
        expected_current_price=_to_float(rec.get("current_price"), 0.0),
        expected_excess=(ml or {}).get("r33_expected_excess"),
        extreme_vol_admission=(ml or {}).get("extreme_vol_admission"),
        admission_params=admission_params,
        liquidity_pool=liquidity_pool,
    )

    scoring = policy["scoring"]
    execution_overlay = policy["execution_overlay"]
    bucket_bonus = _to_float(scoring["bucket_bonus"].get(bucket.value), 0.0)
    heat_score = market_heat_score(rec, ml, payload, policy=policy)
    heat_alpha = heat_score * scoring["market_heat_impact"]
    heat_expected_return = market_heat_expected_return(heat_score, policy=policy)
    score_adjustment = max(
        scoring["score_min"],
        min(
            scoring["score_max"],
            bucket_bonus
            + ((weight - 1.0) * scoring["regime_weight_impact"])
            + heat_alpha
            - (overlay.penalty * scoring["overlay_penalty_impact"]),
        ),
    )
    confidence_multiplier = max(
        scoring["confidence_min"],
        min(
            scoring["confidence_max"],
            1.0
            + ((weight - 1.0) * scoring["confidence_weight_impact"])
            - (overlay.penalty * scoring["confidence_penalty_impact"]),
        ),
    )

    sizing_multiplier = weight
    if overlay.volatility_level == "high":
        sizing_multiplier *= execution_overlay["high_vol_sizing_multiplier"]
    elif overlay.volatility_level == "extreme":
        sizing_multiplier *= execution_overlay["extreme_vol_sizing_multiplier"]
    if overlay.liquidity_level == "thin":
        sizing_multiplier *= execution_overlay["thin_liquidity_sizing_multiplier"]
    elif overlay.liquidity_level == "low":
        sizing_multiplier *= execution_overlay["low_liquidity_sizing_multiplier"]
    if overlay.skip:
        sizing_multiplier = min(sizing_multiplier, policy["risk_overlay"]["skip_sizing_cap"])

    stop_multiplier = 1.0
    if overlay.volatility_level == "high":
        stop_multiplier = execution_overlay["high_vol_stop_multiplier"]
    elif overlay.volatility_level == "extreme":
        stop_multiplier = execution_overlay["extreme_vol_stop_multiplier"]
    if bucket == AlphaBucket.MEAN_REVERSION:
        stop_multiplier *= execution_overlay["mean_reversion_stop_multiplier"]

    target_multiplier = 1.0
    if bucket in {AlphaBucket.TREND_FOLLOWING, AlphaBucket.BREAKOUT_VOL_EXPANSION}:
        target_multiplier = (
            execution_overlay["bull_trend_target_multiplier"]
            if regime == "bull"
            else execution_overlay["non_bull_trend_target_multiplier"]
        )
    elif regime in {"bear", "volatile"}:
        target_multiplier = execution_overlay["defensive_risk_target_multiplier"]

    return AlphaContext(
        edge_bucket=bucket,
        regime=regime,
        regime_surface=surface,
        regime_weight=round(weight, 4),
        score_adjustment=round(score_adjustment, 2),
        market_heat_score=round(heat_score, 4),
        market_heat_alpha=round(heat_alpha, 4),
        market_heat_expected_return=heat_expected_return,
        confidence_multiplier=round(confidence_multiplier, 4),
        sizing_multiplier=round(max(execution_overlay["sizing_min"], min(execution_overlay["sizing_max"], sizing_multiplier)), 4),
        stop_multiplier=round(stop_multiplier, 4),
        target_multiplier=round(target_multiplier, 4),
        risk_overlay=overlay,
    )


def apply_alpha_context(rec: dict, ml: dict | None, ctx: AlphaContext) -> dict:
    context_dict = ctx.to_dict()
    rec["alpha_context"] = context_dict
    rec["market_heat_score"] = ctx.market_heat_score
    rec["market_heat_expected_return"] = ctx.market_heat_expected_return
    rec["score"] = round(max(0.0, _to_float(rec.get("score"), 0.0) + ctx.score_adjustment) * 10) / 10
    if ctx.risk_overlay.skip:
        rec["has_buy_signal"] = 0

    points = rec.get("watch_points") or []
    if not isinstance(points, list):
        points = []
    points.append(
        "Alpha bucket: "
        f"{ctx.edge_bucket.value}, regime={ctx.regime}, "
        f"sizing x{ctx.sizing_multiplier}, risk={ctx.risk_overlay.volatility_level}/{ctx.risk_overlay.liquidity_level}"
    )
    if ctx.market_heat_score > 0:
        points.append(
            "Market heat alpha: "
            f"score={ctx.market_heat_score}, "
            f"score_adjustment={ctx.market_heat_alpha}, "
            f"market_heat_overlay={ctx.market_heat_expected_return}"
        )
    structure = ctx.risk_overlay.structure_detail
    if structure.get("poc_price") is not None and structure.get("structure_status") == "ok":
        points.append(
            "entry_price_model_v2: "
            "source=daily_proxy_fallback; "
            f"entry={structure['fair_value_low']}~{structure['fair_value_high']}; "
            f"preferred={structure['poc_price']}; "
            f"chase_ceiling={structure.get('optimistic_value_high') or 'na'}; "
            f"premium={structure.get('optimistic_value_low') or 'na'}~{structure.get('optimistic_value_high') or 'na'}; "
            f"discount={structure['fair_value_low']}~{structure['fair_value_high']}; "
            f"poc={structure['poc_price']}; "
            "fallback=daily_ohlcv_proxy"
        )
        points.append(
            "Market structure: "
            f"POC={structure['poc_price']}, "
            f"fair_value={structure['fair_value_low']}~{structure['fair_value_high']}, "
            f"optimistic_value={structure.get('optimistic_value_low')}~{structure.get('optimistic_value_high')}, "
            f"optimistic_status={structure.get('optimistic_value_status') or 'n/a'}, "
            f"upside_to_optimistic_high_pct={structure.get('upside_to_optimistic_high_pct') or 0}, "
            f"location={structure['price_location']}, "
            f"window={structure.get('window_start_date') or 'n/a'}~{structure.get('window_end_date') or 'n/a'}, "
            f"latest_close={structure.get('latest_close') or 'n/a'}"
        )
    elif structure.get("structure_status") == "price_mismatch":
        points.append(
            "Market structure unavailable: "
            f"payload latest_close={structure.get('latest_close')}, "
            f"current_price={structure.get('expected_current_price')}, "
            "price source mismatch"
        )
    rec["watch_points"] = points

    if ml is None:
        return rec

    ml["alpha_context"] = context_dict
    entry = _to_float(ml.get("entry_price"), 0.0)
    stop = _to_float(ml.get("stop_loss"), 0.0)
    target1 = _to_float(ml.get("target1"), 0.0)
    target2 = _to_float(ml.get("target2"), 0.0)
    if entry > 0 and 0 < stop < entry:
        ml["stop_loss"] = round(entry - ((entry - stop) * ctx.stop_multiplier), 4)
    if entry > 0 and target1 > entry:
        ml["target1"] = round(entry + ((target1 - entry) * ctx.target_multiplier), 4)
    if entry > 0 and target2 > entry:
        ml["target2"] = round(entry + ((target2 - entry) * ctx.target_multiplier), 4)
    return rec


def _allocation_weights(
    regime_label: str | None,
    policy: dict | None = None,
    regime_surface: dict | None = None,
) -> dict[str, float]:
    policy = normalize_alpha_policy(policy)
    surface = normalize_regime_surface(regime_label, regime_surface)
    policy_weights = policy["allocation"]["weights"]
    blended = {bucket.value: 0.0 for bucket in AlphaBucket}
    for regime, regime_prob in surface.items():
        bucket_weights = policy_weights.get(regime, policy_weights["sideways"])
        for bucket in AlphaBucket:
            blended[bucket.value] += regime_prob * _to_float(bucket_weights.get(bucket.value), 0.0)
    total = sum(blended.values())
    if total <= 0:
        return dict(policy_weights["sideways"])
    return {bucket: weight / total for bucket, weight in blended.items()}


def _bucket_of(row: dict) -> str | None:
    bucket = (row.get("alpha_context") or {}).get("edge_bucket")
    return bucket if isinstance(bucket, str) and bucket else None


def _bucket_quotas(weights: dict[str, float], slate_size: int) -> dict[str, int]:
    quotas = {bucket: int(math.floor(weight * slate_size)) for bucket, weight in weights.items()}
    remaining = max(0, slate_size - sum(quotas.values()))
    for bucket, _weight in sorted(weights.items(), key=lambda item: item[1], reverse=True):
        if remaining <= 0:
            break
        quotas[bucket] += 1
        remaining -= 1
    return quotas


def regime_aware_allocate(
    recommendations: list[dict],
    regime_label: str | None,
    slate_size: int | None = None,
    policy: dict | None = None,
    regime_surface: dict | None = None,
) -> list[dict]:
    """Diversify the top recommendation slate by alpha bucket.

    The function annotates selected rows and returns them in allocation order.
    It does not mutate the alpha/model score; portfolio diversification belongs
    to the selection/ranking layer, not the predictive score.
    """
    if not recommendations or not any(_bucket_of(row) for row in recommendations):
        return recommendations

    policy = normalize_alpha_policy(policy)
    if slate_size is None:
        slate_size = int(policy["allocation"]["slate_size"])
    slate_size = max(1, min(slate_size, len(recommendations)))
    weights = _allocation_weights(regime_label, policy, regime_surface=regime_surface)
    quotas = _bucket_quotas(weights, slate_size)
    by_bucket: dict[str, list[dict]] = {bucket: [] for bucket in weights}
    overflow: list[dict] = []
    for row in sorted(recommendations, key=lambda item: _to_float(item.get("score")), reverse=True):
        bucket = _bucket_of(row)
        if bucket in by_bucket:
            by_bucket[bucket].append(row)
        else:
            overflow.append(row)

    selected: list[dict] = []
    selected_ids: set[int] = set()
    for bucket in sorted(weights, key=lambda name: weights[name], reverse=True):
        for row in by_bucket[bucket][:quotas.get(bucket, 0)]:
            selected.append(row)
            selected_ids.add(id(row))

    if len(selected) < slate_size:
        remainder = [
            row for row in sorted(recommendations, key=lambda item: _to_float(item.get("score")), reverse=True)
            if id(row) not in selected_ids
        ]
        for row in remainder[: slate_size - len(selected)]:
            selected.append(row)
            selected_ids.add(id(row))

    tail = [
        row for row in sorted(recommendations, key=lambda item: _to_float(item.get("score")), reverse=True)
        if id(row) not in selected_ids
    ]
    ordered = selected + tail
    for idx, row in enumerate(selected):
        context = row.get("alpha_context") if isinstance(row.get("alpha_context"), dict) else {}
        row["alpha_allocation"] = {
            "selected": True,
            "selection_rank": idx + 1,
            "regime": dominant_regime(regime_label, regime_surface),
            "regime_surface": normalize_regime_surface(regime_label, regime_surface),
            "bucket": _bucket_of(row),
            "quota": quotas.get(_bucket_of(row) or "", 0),
            "market_heat_score": context.get("market_heat_score"),
            "market_heat_alpha": context.get("market_heat_alpha"),
            "market_heat_expected_return": context.get("market_heat_expected_return"),
        }
    for row in tail:
        bucket = _bucket_of(row)
        if bucket:
            context = row.get("alpha_context") if isinstance(row.get("alpha_context"), dict) else {}
            row["alpha_allocation"] = {
                "selected": False,
                "regime": dominant_regime(regime_label, regime_surface),
                "regime_surface": normalize_regime_surface(regime_label, regime_surface),
                "bucket": bucket,
                "quota": quotas.get(bucket, 0),
                "market_heat_score": context.get("market_heat_score"),
                "market_heat_alpha": context.get("market_heat_alpha"),
                "market_heat_expected_return": context.get("market_heat_expected_return"),
            }
    return ordered
