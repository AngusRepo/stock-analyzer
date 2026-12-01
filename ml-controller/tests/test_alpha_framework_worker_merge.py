"""normalize_alpha_policy reads every alphaFramework section the way the Worker merge does
(worker/src/lib/tradingConfig.ts mergeAlphaFrameworkConfig): each section is `raw.a ?? raw.b ?? {}`,
each key `camel ?? snake ?? default`, with the Worker's defaults (the normal path reads the
Worker-merged config, so those are the values live uses). riskOverlay: test_alpha_risk_overlay_worker_merge."""
from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from services.alpha_framework import normalize_alpha_policy, raw_alpha_framework
from services.alpha_policy_search import kv_extreme_vol_threshold

WORKER = Path(__file__).resolve().parents[2] / "worker"
TRADING_CONFIG_TS = WORKER / "src" / "lib" / "tradingConfig.ts"
# Worker section variable -> (parent variable, keys tried with ??). The controller reads the same.
SECTION_PICKS = {
    "rawOverlay": ("raw", ["riskOverlay", "risk_overlay"]),
    "rawAllocation": ("raw", ["allocation"]),
    "rawClassification": ("raw", ["classification"]),
    "rawRegimeMultipliers": ("raw", ["regimeBucketMultipliers", "regime_bucket_multipliers"]),
    "rawScoring": ("raw", ["scoring"]),
    "rawBucketBonus": ("rawScoring", ["bucketBonus", "bucket_bonus"]),
    "rawExecution": ("raw", ["executionOverlay", "execution_overlay"]),
    "rawQuality": ("raw", ["quality"]),
    "rawWeights": ("rawAllocation", ["weights"]),
}
# Worker section variable -> (alphaFramework key, normalize_alpha_policy output key).
KEYED = {"rawAllocation": ("allocation", "allocation"), "rawClassification": ("classification", "classification"),
         "rawScoring": ("scoring", "scoring"), "rawExecution": ("executionOverlay", "execution_overlay")}
# Output keys normalize_alpha_policy owns without a per-key Worker line in that section.
CONTROLLER_EXTRA = {"allocation": {"opb_arm_prior", "weights"}, "scoring": {"bucket_bonus"}}
# Stored values normalize keeps as is (inside its clamps, no min/max swap).
SPECIAL = {"breakoutNearHighRatio": 0.9}
REGIMES = ("bull", "bear", "volatile", "sideways")
BUCKETS = ("trend_following", "breakout_vol_expansion", "mean_reversion", "defensive_accumulation")


def _merge_source() -> str:
    """The body of mergeAlphaFrameworkConfig only (other functions may reuse the same names)."""
    text = TRADING_CONFIG_TS.read_text()
    start = text.index("export function mergeAlphaFrameworkConfig(")
    depth, body = 0, text.index("{", text.index(")", start))
    for index in range(body, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[start:index + 1]
    raise AssertionError("mergeAlphaFrameworkConfig body not closed")


def _snake(camel: str) -> str:
    return re.sub(r"(?<=[a-z0-9])([A-Z])", r"_\1", camel).lower()


def _worker_defaults() -> dict:
    """DEFAULT_TRADING_CONFIG.alphaFramework, parsed from the Worker source."""
    text = TRADING_CONFIG_TS.read_text()
    start = text.index("{", text.index("  alphaFramework: {\n    riskOverlay: {"))
    depth = 0
    for end in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[end], 0)
        if depth == 0:
            break
    literal = re.sub(r"//.*", "", text[start:end + 1])
    literal = re.sub(r"([A-Za-z_]\w*):", r'"\1":', literal).replace("'", '"')
    literal = re.sub(r"(\d)_(\d)", r"\1\2", literal)
    return json.loads(re.sub(r",(\s*[}\]])", r"\1", literal))


def _section_picks() -> dict:
    found = {}
    for var, parent, first, second in re.findall(
            r"^\s*const (raw\w+) = (raw\w*)\.(\w+)(?: \?\? \2\.(\w+))? \?\? \{\}$", _merge_source(), re.M):
        found[var] = (parent, [first] + ([second] if second else []))
    return found


def _key_lines() -> list[tuple[str, str, list[str]]]:
    """(section variable, output key, keys tried in order) for every `out: raw.a ?? raw.b ?? d.x.out`."""
    out = []
    for key, var, chain, section, default_key in re.findall(
            r"^\s*(\w+): (raw\w+)\.(\w+(?: \?\? raw\w+\.\w+)*) \?\? (?:\[\.\.\.)?d\.(\w+)\.(\w+)\]?,$",
            _merge_source(), re.M):
        keys = [part.split(".", 1)[1] for part in ("x." + chain).split(" ?? ")]
        assert all(part.startswith(var + ".") for part in chain.split(" ?? ")[1:]), chain
        assert default_key == key, f"{key} defaults to d.{section}.{default_key}"
        out.append((var, key, keys))
    return out


def _value(key: str, default):
    if key in SPECIAL:
        return SPECIAL[key]
    if isinstance(default, str):
        return "alt_" + default
    if isinstance(default, int):
        return default + 1
    return round(default * 1.1, 6) if default else 0.05


KEY_CASES = [(var, key, keys) for var, key, keys in _key_lines() if var in KEYED]


def _read(var: str, key: str, section: dict):
    af_key, out_key = KEYED[var]
    return normalize_alpha_policy({af_key: section})[out_key][_snake(key)]


def test_the_worker_picks_every_section_with_nullish_coalescing():
    assert _section_picks() == SECTION_PICKS
    assert "partial.alphaFramework ?? partial.alpha_framework" in TRADING_CONFIG_TS.read_text()


def test_every_key_both_ways_with_the_worker_default():
    defaults = _worker_defaults()
    normalized = normalize_alpha_policy({})
    for var, (af_key, out_key) in KEYED.items():
        worker_keys = {_snake(key) for v, key, _ in _key_lines() if v == var}
        assert worker_keys == set(normalized[out_key]) - CONTROLLER_EXTRA.get(out_key, set()), out_key
        for key in (k for v, k, _ in _key_lines() if v == var):
            assert normalized[out_key][_snake(key)] == defaults[af_key][key], (out_key, key)
    assert normalized["allocation"]["buy_signal_count"] == defaults["allocation"]["buySignalCount"] == 5
    assert normalized["allocation"]["weights"] == defaults["allocation"]["weights"]
    assert normalized["scoring"]["bucket_bonus"] == defaults["scoring"]["bucketBonus"]
    assert normalized["regime_bucket_multipliers"] == defaults["regimeBucketMultipliers"]


@pytest.mark.parametrize("var,key,keys", KEY_CASES, ids=[f"{v}.{k}" for v, k, _ in KEY_CASES])
def test_each_key_reads_the_worker_chain_then_the_default(var, key, keys):
    default = _read(var, key, {})
    value = _value(key, default)
    assert value != default
    for index, held in enumerate(keys):
        # Every earlier key null: the first key holding a value wins.
        assert _read(var, key, {**{k: None for k in keys[:index]}, held: value}) == value
        assert _read(var, key, {held: value}) == value
        # Every later key holding another value: still the earlier one (the Worker's order).
        other = {k: _value(key, value) for k in keys[index + 1:]}
        assert _read(var, key, {**{k: None for k in keys[:index]}, held: value, **other}) == value
    assert _read(var, key, {keys[0]: value, **{k: default for k in keys[1:]}}) == value
    assert _read(var, key, {k: None for k in keys}) == default


@pytest.mark.parametrize("var", sorted(set(SECTION_PICKS) - {"rawQuality", "rawOverlay"}))
def test_each_section_pick_keeps_an_empty_object_and_ignores_a_non_object(var):
    parent, keys = SECTION_PICKS[var]
    probes = {"rawAllocation": ({"slateSize": 12}, lambda p: p["allocation"]["slate_size"]),
              "rawClassification": ({"trendReturnMin": 0.05}, lambda p: p["classification"]["trend_return_min"]),
              "rawScoring": ({"scoreMax": 9.0}, lambda p: p["scoring"]["score_max"]),
              "rawExecution": ({"sizingMax": 1.5}, lambda p: p["execution_overlay"]["sizing_max"]),
              "rawRegimeMultipliers": ({"bull": {"trend_following": 1.5}},
                                       lambda p: p["regime_bucket_multipliers"]["bull"]["trend_following"]),
              "rawBucketBonus": ({"trend_following": 4.0}, lambda p: p["scoring"]["bucket_bonus"]["trend_following"]),
              "rawWeights": ({"bull": {"trend_following": 0.9}}, lambda p: p["allocation"]["weights"]["bull"]["trend_following"])}
    content, read = probes[var]

    def policy(section: dict) -> dict:
        if parent == "raw":
            return section
        return {{"rawScoring": "scoring", "rawAllocation": "allocation"}[parent]: section}

    default = read(normalize_alpha_policy({}))
    assert read(normalize_alpha_policy(policy({keys[0]: content}))) != default
    for not_an_object in (None, False, 0, "", [], "abc", [1]):
        assert read(normalize_alpha_policy(policy({keys[0]: not_an_object}))) == default
    if len(keys) == 2:
        assert read(normalize_alpha_policy(policy({keys[1]: content}))) != default
        assert read(normalize_alpha_policy(policy({keys[0]: None, keys[1]: content}))) != default
        assert read(normalize_alpha_policy(policy({keys[0]: {}, keys[1]: content}))) == default   # {} is kept


def test_only_the_four_worker_regimes_are_merged():
    defaults = normalize_alpha_policy({})
    for alias in ("Bull", "bullish", "crisis", "foo"):
        policy = normalize_alpha_policy({"allocation": {"weights": {alias: {"trend_following": 0.9}}},
                                         "regimeBucketMultipliers": {alias: {"trend_following": 2.5}}})
        assert policy["allocation"]["weights"] == defaults["allocation"]["weights"]
        assert policy["regime_bucket_multipliers"] == defaults["regime_bucket_multipliers"]
    for regime in REGIMES:
        policy = normalize_alpha_policy({"allocation": {"weights": {regime: {"trend_following": 0.9}}},
                                         "regimeBucketMultipliers": {regime: {"trend_following": 2.5}}})
        assert policy["allocation"]["weights"][regime]["trend_following"] == 0.9
        assert policy["regime_bucket_multipliers"][regime]["trend_following"] == 2.5


def test_opb_arm_prior_is_read_from_allocation_only_like_the_worker():
    prior = {"artifact_id": "x"}
    assert normalize_alpha_policy({"opbArmPrior": prior})["allocation"]["opb_arm_prior"] is None
    assert normalize_alpha_policy({"opb_arm_prior": prior})["allocation"]["opb_arm_prior"] is None
    assert normalize_alpha_policy({"allocation": {"opbArmPrior": prior}})["allocation"]["opb_arm_prior"] == prior


def test_the_alpha_framework_layer_is_picked_like_the_worker():
    snake = {"riskOverlay": {"extremeVolThreshold": 0.09}}
    assert raw_alpha_framework({"alphaFramework": {}, "alpha_framework": snake}) == {}
    assert raw_alpha_framework({"alphaFramework": None, "alpha_framework": snake}) == snake
    assert raw_alpha_framework({"alpha_framework": snake}) == snake
    for not_an_object in (False, 0, "", [], "abc"):
        assert raw_alpha_framework({"alphaFramework": not_an_object, "alpha_framework": snake}) == {}
    assert raw_alpha_framework(None) == {} and raw_alpha_framework("x") == {}
    with pytest.raises(ValueError, match="alpha_policy_extreme_vol_threshold_missing"):
        kv_extreme_vol_threshold({"alphaFramework": {}, "alpha_framework": snake})
    assert kv_extreme_vol_threshold({"alphaFramework": None, "alpha_framework": snake}) == 0.09
    assert normalize_alpha_policy("abc") == normalize_alpha_policy({})


def _worker_cases() -> list[dict]:
    cases = [{}, {"allocation": {}, "scoring": {}, "classification": {}, "executionOverlay": {}}]
    for var, key, keys in KEY_CASES:
        af_key = KEYED[var][0]
        value = _value(key, _read(var, key, {}))
        cases.append({af_key: {keys[0]: None, keys[-1]: value}})
        cases.append({af_key: {keys[-1]: value}})
        cases.append({af_key: {k: _value(key, value) if i else value for i, k in enumerate(keys)}})  # first wins
    cases += [{"executionOverlay": {}, "execution_overlay": {"sizingMax": 1.5}},
              {"executionOverlay": None, "execution_overlay": {"sizingMax": 1.5}},
              {"regimeBucketMultipliers": {}, "regime_bucket_multipliers": {"bull": {"trend_following": 1.5}}},
              {"scoring": {"bucketBonus": {}, "bucket_bonus": {"trend_following": 4.0}}},
              {"scoring": {"bucketBonus": None, "bucket_bonus": {"trend_following": 4.0}}},
              {"allocation": {"weights": {"Bull": {"trend_following": 0.9}, "bear": {"mean_reversion": 0.5}}}},
              {"allocation": False, "classification": [], "scoring": "x", "executionOverlay": 0}]
    return cases


def _comparable_worker(merged: dict) -> dict:
    allocation = {(_snake(k) if k not in ("weights",) else k): v for k, v in merged["allocation"].items()}
    allocation.setdefault("opb_arm_prior", None)
    scoring = {_snake(k): v for k, v in merged["scoring"].items() if k != "bucketBonus"}
    scoring["bucket_bonus"] = merged["scoring"]["bucketBonus"]
    return {"allocation": allocation, "scoring": scoring,
            "classification": {_snake(k): v for k, v in merged["classification"].items()},
            "execution_overlay": {_snake(k): v for k, v in merged["executionOverlay"].items()},
            "regime_bucket_multipliers": merged["regimeBucketMultipliers"]}


def _numbers_as_float(value):
    if isinstance(value, dict):
        return {k: _numbers_as_float(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_numbers_as_float(v) for v in value]
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else value


def test_normalize_matches_the_actual_worker_merge():
    # The Worker merge itself, bundled with esbuild (as test_opb_prior_config_owner does).
    source = """
const esbuild = require('esbuild');
const code = `import { mergeAlphaFrameworkConfig } from './src/lib/tradingConfig';
console.log(JSON.stringify(JSON.parse(process.env.AF_CASES).map(c => mergeAlphaFrameworkConfig(c))));`;
const built = esbuild.buildSync({stdin:{contents:code,resolveDir:process.cwd(),loader:'ts'},
  bundle:true,platform:'node',format:'cjs',write:false});
eval(built.outputFiles[0].text);
"""
    cases = _worker_cases()
    checked = subprocess.run(["node", "-e", source], cwd=WORKER, env={**os.environ, "AF_CASES": json.dumps(cases)},
                             capture_output=True, encoding="utf-8", check=True, timeout=60)
    for case, merged in zip(cases, json.loads(checked.stdout)):
        worker = _comparable_worker(merged)
        normalized = normalize_alpha_policy(case)
        for section, values in worker.items():
            controller = {k: normalized[section][k] for k in values if k in normalized[section]}
            assert set(controller) == set(values), (case, section)
            assert _numbers_as_float(controller) == _numbers_as_float(values), (case, section)   # JS has one number type
