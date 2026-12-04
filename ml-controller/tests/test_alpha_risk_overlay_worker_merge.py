"""normalize_alpha_policy reads riskOverlay the way the Worker merge does (mergeAlphaFrameworkConfig):
`raw.riskOverlay ?? raw.risk_overlay ?? {}`, then `rawOverlay.camel ?? rawOverlay.snake ?? default`
for every key, so a null camel value falls through to snake and an empty riskOverlay is kept."""
from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from services import l4_extreme_vol_admission as gate
from services.alpha_framework import DEFAULT_ALPHA_POLICY, normalize_alpha_policy, raw_risk_overlay
from services.alpha_policy_search import kv_extreme_vol_threshold

TRADING_CONFIG_TS = Path(__file__).resolve().parents[2] / "worker" / "src" / "lib" / "tradingConfig.ts"
CONTROLLER_ONLY = {"optimistic_value_atr_multiplier"}       # not in the Worker's riskOverlay type
# Wei 2026-11-30: optional in the Worker (absent from its merged config unless trading:config sets them,
# so the Paper grant's config identity is unchanged); their defaults are Worker constants, not
# DEFAULT_TRADING_CONFIG. The retired keys (CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS) are carried by the Worker
# merge only while trading:config stores them (no default), unread here.
WORKER_OPTIONAL = {"liquidityPoolMedianRatio", "extremeVolAdmissionConfidence", "extremeVolAdmissionMinDays",
                   "extremeVolAdmissionMinRows", "extremeVolAdmissionEwcBandwidth", "extremeVolAdmissionQuantiles"}
WORKER_DEPRECATED = {"liquidityLowVolume", "extremeVolSkipConfidenceMin"}
DEFAULTS = DEFAULT_ALPHA_POLICY["risk_overlay"]
# A stored value per key that normalize keeps as is (inside every clamp / domain).
SPECIAL = {"extreme_vol_threshold": 0.08, "liquidity_pool_median_ratio": 1.2, "fair_value_range_lookback": 12,
           "extreme_vol_admission_confidence": 0.9, "extreme_vol_admission_min_days": 30,
           "extreme_vol_admission_min_rows": 90, "extreme_vol_admission_ewc_bandwidth": 0.3,
           "extreme_vol_admission_quantiles": [0.0, 0.8]}


def _camel(snake: str) -> str:
    head, *rest = snake.split("_")
    return head + "".join(part[:1].upper() + part[1:] for part in rest)


KEYS = [(_camel(snake), snake, SPECIAL.get(snake, default * 2)) for snake, default in DEFAULTS.items()]


def _merge_source() -> str:
    """The body of the Worker's mergeAlphaFrameworkConfig only (other functions may reuse names)."""
    text = TRADING_CONFIG_TS.read_text()
    start = text.index("export function mergeAlphaFrameworkConfig(")
    depth, body = 0, text.index("{", text.index(")", start))
    for index in range(body, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[start:index + 1]
    raise AssertionError("mergeAlphaFrameworkConfig body not closed")


def _worker_merge_line(camel: str, snake: str) -> str | None:
    if camel in WORKER_OPTIONAL | WORKER_DEPRECATED:
        match = re.search(rf"^\s*\.\.\.optionalOverlayField\('{camel}', (?:Array\.isArray\()?rawOverlay\.{camel} \?\? "
                          rf"rawOverlay\.{snake}\)", _merge_source(), re.M)
    else:
        match = re.search(rf"^\s*{camel}: rawOverlay\.{camel} \?\? rawOverlay\.{snake} \?\? "
                          rf"(?:\[\.\.\.)?d\.riskOverlay\.{camel}\]?,$", _merge_source(), re.M)
    return match.group(0) if match else None


def _worker_optional_defaults() -> dict:
    """LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT and EXTREME_VOL_ADMISSION_DEFAULTS, parsed from the Worker source."""
    text = TRADING_CONFIG_TS.read_text()
    ratio = re.search(r"^export const LIQUIDITY_POOL_MEDIAN_RATIO_DEFAULT = ([0-9.]+)$", text, re.M)
    block = re.search(r"^export const EXTREME_VOL_ADMISSION_DEFAULTS = Object\.freeze\(\{\n(.*?)\n\}\)", text, re.M | re.S)
    assert ratio and block, "worker optional overlay defaults not found"
    out = {"liquidityPoolMedianRatio": json.loads(ratio.group(1))}
    for name, literal in re.findall(r"^\s+(\w+): (?:Object\.freeze\()?(.+?)\)?(?: as readonly number\[\])?,$", block.group(1), re.M):
        out[name] = json.loads(literal)
    return out


def _worker_default_risk_overlay() -> dict:
    """DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay, parsed from the Worker source."""
    text = TRADING_CONFIG_TS.read_text()
    block = re.search(r"^  alphaFramework: \{\n    riskOverlay: \{\n(.*?)\n    \},", text, re.M | re.S)
    assert block, "worker DEFAULT_TRADING_CONFIG.alphaFramework.riskOverlay not found"
    out = {}
    for name, literal in re.findall(r"^\s+(\w+): (.+),$", block.group(1), re.M):
        out[name] = json.loads(literal.replace("_", ""))
    return out


def test_every_risk_overlay_key_is_covered():
    assert len(KEYS) == 25
    assert sorted(normalize_alpha_policy({})["risk_overlay"]) == sorted(DEFAULTS)
    # Both ways: every key the Worker merge reads is normalized here, with the Worker's default.
    worker_keys = set(re.findall(r"^\s*(\w+): rawOverlay\.\1 \?\? ", _merge_source(), re.M))
    optional_keys = set(re.findall(r"^\s*\.\.\.optionalOverlayField\('(\w+)', ", _merge_source(), re.M))
    controller_keys = {camel for camel, snake, _ in KEYS if snake not in CONTROLLER_ONLY}
    assert optional_keys == WORKER_OPTIONAL | WORKER_DEPRECATED
    assert not WORKER_DEPRECATED & worker_keys
    assert worker_keys | (optional_keys - WORKER_DEPRECATED) == controller_keys
    assert not {snake for camel, snake, _ in KEYS if camel in WORKER_DEPRECATED}, "deprecated keys are not read here"
    worker_defaults = _worker_default_risk_overlay()
    assert set(worker_defaults) == controller_keys - WORKER_OPTIONAL
    worker_defaults.update(_worker_optional_defaults())
    assert set(worker_defaults) == controller_keys
    normalized = normalize_alpha_policy({})["risk_overlay"]
    for camel, snake, _ in KEYS:
        if snake not in CONTROLLER_ONLY:
            assert normalized[snake] == worker_defaults[camel], camel


def test_the_worker_picks_risk_overlay_with_nullish_coalescing():
    assert re.search(r"^\s*const rawOverlay = raw\.riskOverlay \?\? raw\.risk_overlay \?\? \{\}$",
                     _merge_source(), re.M)


@pytest.mark.parametrize("camel,snake,value", KEYS)
def test_each_key_reads_camel_then_snake_then_default_like_the_worker(camel, snake, value):
    if snake not in CONTROLLER_ONLY:
        assert _worker_merge_line(camel, snake), f"worker merge no longer reads {camel} ?? {snake}"
    read = lambda overlay: normalize_alpha_policy({"riskOverlay": overlay})["risk_overlay"][snake]
    default = normalize_alpha_policy({})["risk_overlay"][snake]
    assert value != default
    assert read({camel: None, snake: value}) == value          # null camel falls through to snake
    assert read({snake: value}) == value
    assert read({camel: value, snake: default}) == value       # camel wins when it holds a value
    assert read({camel: None, snake: None}) == default
    assert read({}) == default


def test_an_empty_risk_overlay_is_kept_not_replaced_by_risk_overlay():
    snake_only = {"high_vol_threshold": 0.05, "extreme_vol_threshold": 0.09, "skip_sizing_cap": 0.2}
    empty = {"riskOverlay": {}, "risk_overlay": snake_only}
    assert raw_risk_overlay(empty) == {}
    overlay = normalize_alpha_policy(empty)["risk_overlay"]
    assert (overlay["high_vol_threshold"], overlay["extreme_vol_threshold"], overlay["skip_sizing_cap"]) == (
        DEFAULTS["high_vol_threshold"], DEFAULTS["extreme_vol_threshold"], DEFAULTS["skip_sizing_cap"])
    assert gate.params_from_policy(empty)["extreme_vol_threshold"] == DEFAULTS["extreme_vol_threshold"]
    # The Worker never reads risk_overlay behind an empty riskOverlay, so a bad value there does
    # not make the gate invalid.
    assert gate.policy_params_or_none({"riskOverlay": {}, "risk_overlay": {"extreme_vol_threshold": "x"}}) == (
        gate.params_from_policy({}))
    with pytest.raises(ValueError, match="alpha_policy_extreme_vol_threshold_missing"):
        kv_extreme_vol_threshold({"alphaFramework": empty})
    # A null (or absent) riskOverlay falls through to risk_overlay, like `??`.
    for policy in ({"riskOverlay": None, "risk_overlay": snake_only}, {"risk_overlay": snake_only}):
        assert raw_risk_overlay(policy) == snake_only
        overlay = normalize_alpha_policy(policy)["risk_overlay"]
        assert (overlay["high_vol_threshold"], overlay["extreme_vol_threshold"], overlay["skip_sizing_cap"]) == (
            0.05, 0.09, 0.2)
        assert gate.params_from_policy(policy)["extreme_vol_threshold"] == 0.09
        assert kv_extreme_vol_threshold({"alphaFramework": policy}) == 0.09
    assert raw_risk_overlay(None) == {} and raw_risk_overlay({}) == {}


@pytest.mark.parametrize("not_an_object", [False, 0, "", [], "abc", [1], 1.5])
def test_a_non_object_risk_overlay_reads_every_default_like_the_worker(not_an_object):
    # Worker: `false ?? ...` keeps false; false.highVolThreshold is undefined, so every default.
    policy = {"riskOverlay": not_an_object, "risk_overlay": {"high_vol_threshold": 0.05}}
    assert raw_risk_overlay(policy) == {}
    assert normalize_alpha_policy(policy)["risk_overlay"] == normalize_alpha_policy({})["risk_overlay"]
    assert gate.params_from_policy(policy) == gate.params_from_policy({})
