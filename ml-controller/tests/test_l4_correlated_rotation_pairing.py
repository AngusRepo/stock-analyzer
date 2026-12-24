"""Card #916 Part A: correlated target-0 sell legs prioritize their excluded_pairs buy legs."""
from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import numpy as np
import pytest

from services.l4_sealed_execution import (
    REDUCTION_TOLERANCE,
    SCHEMA,
    forced_reductions,
    is_reduction,
    seal_execution_evidence,
)

SEALED_CONFIG = {
    "schema_version": SCHEMA,
    "rotation_mode": "selected_ready_or_filled",
    "expiry": "retain_until_next_seal",
}
UTILITY_PARAMS = {
    "alpha_strength": 1.0,
    "risk_aversion": 2.0,
    "l2_penalty": 0.0,
    "turnover_penalty": 0.0,
}
FIXTURE_1204 = Path(__file__).resolve().parent / "fixtures" / "plan_3a3945d6_20261204_7names.json"


def _legacy_exit_rules(symbols, current, mu, result, nav, locked_symbols=()):
    """Exact pre-Card-#916 single-pass expected-return-only pairing (for bit-for-bit equivalence check)."""
    current = np.asarray(current, float)
    mu = np.asarray(mu, float)
    targets = np.array([result["weights"][s] for s in symbols])
    c = result["constraints"]
    forced_map = forced_reductions(symbols, current, targets, mu, c, locked=locked_symbols)
    buy_capacity = {s: max(0.0, targets[i] - current[i]) * nav for i, s in enumerate(symbols)}
    used = {s: 0.0 for s in symbols}
    rules = {}
    for i, s in enumerate(symbols):
        if not is_reduction(current[i], targets[i], nav):
            continue
        reduction_w = max(0.0, float(current[i] - targets[i]))
        if mu[i] <= 0:
            rules[s] = {"mode": "unconditional", "reason": "ehat_nonpositive"}
            continue
        forced_w, f_constraints = forced_map.get(s, (0.0, []))
        if forced_w >= reduction_w - 1e-12:
            rules[s] = {
                "mode": "unconditional",
                "reason": "constraint_excess",
                "forced_constraints": list(f_constraints),
            }
            continue
        cond_val = max(0.0, reduction_w - forced_w) * nav
        sell_rate = result.get("_sell_costs", [result["_sell_cost"]] * len(symbols))[i]
        buy_rate = max(result.get("_buy_costs", [result["_buy_cost"]] * len(symbols)), default=result["_buy_cost"])
        remaining = cond_val * (1 - sell_rate) / (1 + buy_rate)
        credits = []
        for candidate in sorted(symbols, key=lambda v: (-mu[symbols.index(v)], v)):
            available = buy_capacity[candidate] - used[candidate]
            take = min(remaining, available)
            if take <= 1e-8:
                continue
            credits.append({"symbol": candidate, "credit_start": used[candidate], "credit_end": used[candidate] + take})
            used[candidate] += take
            remaining -= take
            if remaining <= 1e-8:
                break
        if remaining > 1e-8:
            for credit in credits:
                used[credit["symbol"]] -= credit["credit_end"] - credit["credit_start"]
            credits = []
        rule = {
            "mode": "selected_ready_or_filled" if remaining <= 1e-8 else "retain_until_next_seal",
            "credits": credits,
            "expiry": "retain_until_next_seal",
            "reason": "positive_incumbent_conditional_rotation",
            "release": "proportional_v1",
        }
        if forced_w * nav > REDUCTION_TOLERANCE:
            rule["forced_weight"] = float(forced_w)
            rule["forced_constraints"] = list(f_constraints)
        rules[s] = rule
    return rules


def _seal(symbols, current, target_weights, mu, excluded_pairs=None, nav=952_130.0):
    n = len(symbols)
    result = {
        "weights": dict(target_weights),
        "constraints": {
            "exposure_cap": 0.90,
            "name_cap": 0.25,
            "min_weight": 0.03,
            "max_positions": 5,
            "excluded_pairs": excluded_pairs or [],
        },
        "utility_parameters": UTILITY_PARAMS,
        "_buy_cost": 0.001425,
        "_sell_cost": 0.004425,
    }
    return seal_execution_evidence(
        SEALED_CONFIG,
        symbols,
        current,
        mu,
        np.eye(n) * 0.0004,
        result,
        nav,
        np.zeros(n),
    ), result


def _assert_disjoint_within_capacity(saved, symbols, current, targets, nav):
    buy_cap = {s: max(0.0, targets[s] - current[i]) * nav for i, s in enumerate(symbols)}
    intervals: dict[str, list[tuple[float, float]]] = {}
    for rule in saved["exit_rules"].values():
        for c in rule.get("credits") or []:
            sym = c["symbol"]
            s0, s1 = c["credit_start"], c["credit_end"]
            assert s0 >= 0.0
            assert s1 > s0
            assert s1 <= buy_cap[sym] + 1e-6
            for a0, a1 in intervals.get(sym, []):
                assert not (s0 < a1 - 1e-9 and s1 > a0 + 1e-9), f"overlapping credits on {sym}: {(s0, s1)} vs {(a0, a1)}"
            intervals.setdefault(sym, []).append((s0, s1))


def test_1223_scenario_2412_pairs_with_3045_instead_of_higher_mu_2880():
    """SPEC §4.1: On 12/23, 2412 (3.66%->0) and 3045 (0->17.89%) are in excluded_pairs;
    2880 has higher expected return than 3045, so legacy bound 2412 to 2880 while fixed binds 2412 to 3045."""
    symbols = ["1216", "2412", "2880", "3045"]
    current = [0.0500, 0.0366, 0.0, 0.0]
    targets = {"1216": 0.0, "2412": 0.0, "2880": 0.1000, "3045": 0.1789}
    # 2880 has higher expected return than 3045 (legacy picked 2880 first for both 1216 and 2412).
    mu = [0.005, 0.004, 0.030, 0.022]
    nav = 952_130.0

    saved, result = _seal(symbols, current, targets, mu, excluded_pairs=[["2412", "3045"]], nav=nav)
    legacy = _legacy_exit_rules(symbols, current, mu, result, nav)

    # Confirm pre-fix bug: legacy paired 2412 with 2880, NOT 3045.
    assert [c["symbol"] for c in legacy["2412"]["credits"]] == ["2880"]

    # After fix: 2412 is paired with 3045 starting at credit_start=0; 1216 stays on 2880.
    r2412 = saved["exit_rules"]["2412"]
    r1216 = saved["exit_rules"]["1216"]
    assert r2412["mode"] == "selected_ready_or_filled"
    assert [c["symbol"] for c in r2412["credits"]] == ["3045"]
    assert r2412["credits"][0]["credit_start"] == pytest.approx(0.0, abs=1e-9)
    assert r1216["mode"] == "selected_ready_or_filled"
    assert [c["symbol"] for c in r1216["credits"]] == ["2880"]
    _assert_disjoint_within_capacity(saved, symbols, current, targets, nav)


def test_no_correlated_pair_is_bit_for_bit_identical_to_legacy():
    """SPEC §4.2: Without a target-0 correlated sell/buy excluded pair, output is bit-for-bit identical."""
    # 1. Real 2026-12-04 7-name production fixture (no excluded_pairs).
    fx = json.loads(FIXTURE_1204.read_text(encoding="utf-8"))
    n = len(fx["symbols"])
    result_1204 = {
        "weights": fx["target_weights"],
        "constraints": fx["constraints"],
        "utility_parameters": fx["utility_parameters"],
        "_buy_cost": fx["buy_cost"],
        "_sell_cost": fx["sell_cost"],
    }
    saved_1204 = seal_execution_evidence(
        SEALED_CONFIG,
        fx["symbols"],
        fx["current_weights"],
        fx["expected_gross"],
        np.eye(n) * 0.0004,
        result_1204,
        fx["nav_at_decision"],
        np.zeros(n),
        locked_symbols=tuple(fx.get("locked") or ()),
    )
    legacy_1204 = _legacy_exit_rules(
        fx["symbols"],
        fx["current_weights"],
        fx["expected_gross"],
        result_1204,
        fx["nav_at_decision"],
        locked_symbols=tuple(fx.get("locked") or ()),
    )
    assert json.dumps(saved_1204["exit_rules"], sort_keys=True) == json.dumps(legacy_1204, sort_keys=True)

    # 2. Multi-leg synthetic plan with NO excluded_pairs.
    symbols = ["1216", "2412", "2880", "3045"]
    current = [0.0500, 0.0366, 0.0, 0.0]
    targets = {"1216": 0.0, "2412": 0.0, "2880": 0.1000, "3045": 0.1789}
    mu = [0.005, 0.004, 0.030, 0.022]
    saved_no_pair, res_no_pair = _seal(symbols, current, targets, mu, excluded_pairs=[])
    legacy_no_pair = _legacy_exit_rules(symbols, current, mu, res_no_pair, 952_130.0)
    assert json.dumps(saved_no_pair["exit_rules"], sort_keys=True) == json.dumps(legacy_no_pair, sort_keys=True)

    # 3. Partial trim (target > 0, NOT target 0) even if in excluded_pairs: unchanged bit-for-bit.
    targets_partial = {"1216": 0.0, "2412": 0.0300, "2880": 0.1000, "3045": 0.1789}
    saved_partial, res_partial = _seal(symbols, [0.05, 0.08, 0.0, 0.0], targets_partial, mu, excluded_pairs=[["2412", "3045"]])
    legacy_partial = _legacy_exit_rules(symbols, [0.05, 0.08, 0.0, 0.0], mu, res_partial, 952_130.0)
    assert json.dumps(saved_partial["exit_rules"], sort_keys=True) == json.dumps(legacy_partial, sort_keys=True)


def test_one_to_many_correlated_sell_orders_by_expected_return_desc_then_leftover():
    """SPEC §4.6 (1-to-many): 1 sell leg correlated with 2 buy legs allocates by mu descending,
    then spills leftover demand to non-correlated buy legs by mu descending."""
    symbols = ["S1", "B0", "B1", "B2"]
    # S1 sells 24% (~238.6k net credit needed).
    # B0 (uncorrelated) has highest mu=0.08 (cap 200k).
    # B1 (correlated) has mu=0.05 (cap 100k), B2 (correlated) has mu=0.03 (cap 100k).
    current = [0.24, 0.0, 0.0, 0.0]
    targets = {"S1": 0.0, "B0": 0.20, "B1": 0.10, "B2": 0.10}
    mu = [0.005, 0.080, 0.050, 0.030]
    nav = 1_000_000.0

    saved, _ = _seal(symbols, current, targets, mu, excluded_pairs=[["S1", "B1"], ["S1", "B2"]], nav=nav)
    credits = saved["exit_rules"]["S1"]["credits"]
    assert [c["symbol"] for c in credits] == ["B1", "B2", "B0"]
    assert credits[0]["credit_end"] - credits[0]["credit_start"] == pytest.approx(100_000.0, abs=1e-6)
    assert credits[1]["credit_end"] - credits[1]["credit_start"] == pytest.approx(100_000.0, abs=1e-6)
    expected_b0 = 240_000.0 * (1 - 0.004425) / (1 + 0.001425) - 200_000.0
    assert credits[2]["credit_end"] - credits[2]["credit_start"] == pytest.approx(expected_b0, abs=1e-4)
    _assert_disjoint_within_capacity(saved, symbols, current, targets, nav)

    # When S1 only needs 150k, it fills B1 (100k) first, then B2 (50k), and takes 0 from B0.
    saved_small, _ = _seal(symbols, [0.15, 0.0, 0.0, 0.0], targets, mu, excluded_pairs=[["S1", "B1"], ["S1", "B2"]], nav=nav)
    credits_small = saved_small["exit_rules"]["S1"]["credits"]
    assert [c["symbol"] for c in credits_small] == ["B1", "B2"]
    assert credits_small[0]["credit_end"] == pytest.approx(100_000.0, abs=1e-6)
    _assert_disjoint_within_capacity(saved_small, symbols, [0.15, 0.0, 0.0, 0.0], targets, nav)


def test_many_to_one_correlated_sells_split_buy_capacity_equally_and_both_pair():
    """SPEC §4.6 (many-to-1): 2 sell legs correlated with 1 buy leg; when combined sell demand
    exceeds buy capacity, both sell legs are paired with equal split on the correlated buy leg
    and take leftover demand from other buy legs."""
    symbols = ["S1", "S2", "B1", "B2"]
    current = [0.10, 0.10, 0.0, 0.0]
    targets = {"S1": 0.0, "S2": 0.0, "B1": 0.12, "B2": 0.20}
    mu = [0.005, 0.006, 0.020, 0.050]  # B2 has higher mu than B1
    nav = 1_000_000.0

    saved, _ = _seal(symbols, current, targets, mu, excluded_pairs=[["S1", "B1"], ["S2", "B1"]], nav=nav)
    r1 = saved["exit_rules"]["S1"]
    r2 = saved["exit_rules"]["S2"]
    assert r1["mode"] == "selected_ready_or_filled"
    assert r2["mode"] == "selected_ready_or_filled"

    b1_s1 = [c for c in r1["credits"] if c["symbol"] == "B1"]
    b1_s2 = [c for c in r2["credits"] if c["symbol"] == "B1"]
    assert len(b1_s1) == 1 and len(b1_s2) == 1
    assert b1_s1[0]["credit_start"] == pytest.approx(0.0, abs=1e-9)
    assert b1_s1[0]["credit_end"] == pytest.approx(60_000.0, abs=1e-6)
    assert b1_s2[0]["credit_start"] == pytest.approx(60_000.0, abs=1e-6)
    assert b1_s2[0]["credit_end"] == pytest.approx(120_000.0, abs=1e-6)

    # Leftover demand for both S1 and S2 spills cleanly to B2 without overlap.
    assert [c["symbol"] for c in r1["credits"]] == ["B1", "B2"]
    assert [c["symbol"] for c in r2["credits"]] == ["B1", "B2"]
    _assert_disjoint_within_capacity(saved, symbols, current, targets, nav)

    # Asymmetric many-to-1: S1 needs ~20k, S2 needs ~100k, B1 cap = 100k -> S1 gets full ~20k, S2 gets remaining ~80k.
    saved_asym, _ = _seal(symbols, [0.02, 0.10, 0.0, 0.0], {"S1": 0.0, "S2": 0.0, "B1": 0.10, "B2": 0.10}, mu,
                          excluded_pairs=[["S1", "B1"], ["S2", "B1"]], nav=nav)
    s1_need = 20_000.0 * (1 - 0.004425) / (1 + 0.001425)
    b1_a1 = [c for c in saved_asym["exit_rules"]["S1"]["credits"] if c["symbol"] == "B1"][0]
    b1_a2 = [c for c in saved_asym["exit_rules"]["S2"]["credits"] if c["symbol"] == "B1"][0]
    assert b1_a1["credit_end"] - b1_a1["credit_start"] == pytest.approx(s1_need, abs=1e-4)
    assert b1_a2["credit_end"] - b1_a2["credit_start"] == pytest.approx(100_000.0 - s1_need, abs=1e-4)
    _assert_disjoint_within_capacity(saved_asym, symbols, [0.02, 0.10, 0.0, 0.0],
                                     {"S1": 0.0, "S2": 0.0, "B1": 0.10, "B2": 0.10}, nav)


def test_uncorrelated_earlier_symbol_cannot_starve_later_correlated_pair():
    """Even when uncorrelated 1216 appears before 2412 in symbols and 3045 has highest mu,
    Phase 1 reserves 3045 credit for 2412 first so 2412 is never starved."""
    symbols = ["1216", "2412", "2880", "3045"]
    current = [0.20, 0.04, 0.0, 0.0]
    targets = {"1216": 0.0, "2412": 0.0, "2880": 0.10, "3045": 0.1789}
    mu = [0.005, 0.004, 0.015, 0.030]  # 3045 has HIGHER mu than 2880
    nav = 1_000_000.0

    saved, _ = _seal(symbols, current, targets, mu, excluded_pairs=[["2412", "3045"]], nav=nav)
    r2412 = saved["exit_rules"]["2412"]
    r1216 = saved["exit_rules"]["1216"]
    assert [c["symbol"] for c in r2412["credits"]] == ["3045"]
    assert r2412["credits"][0]["credit_start"] == pytest.approx(0.0, abs=1e-9)
    # 1216 gets the remaining slice of 3045 AFTER 2412, then spills into 2880.
    c3045_1216 = [c for c in r1216["credits"] if c["symbol"] == "3045"][0]
    assert c3045_1216["credit_start"] == pytest.approx(r2412["credits"][0]["credit_end"], abs=1e-9)
    _assert_disjoint_within_capacity(saved, symbols, current, targets, nav)


def test_d4_unfunded_correlated_sell_blocks_its_buy_leg_from_other_sellers():
    """SPEC Appendix D4: if a correlated target-0 sell leg cannot be fully funded and falls back
    to retain_until_next_seal, its correlated buy leg cannot be bought today, so NO other sell leg
    may bind to that blocked buy leg (direct AND cascading)."""
    # 1. Direct D4 (same-pair companion): S1 (200k) and S2 (50k) both correlated with B1 (100k), no B2.
    # S1 fails -> B1 is blocked -> S2 MUST NOT bind to dead B1 (falls back to retain_until_next_seal).
    symbols = ["S1", "S2", "B1"]
    current = [0.20, 0.05, 0.0]
    targets = {"S1": 0.0, "S2": 0.0, "B1": 0.10}
    mu = [0.005, 0.006, 0.030]
    nav = 1_000_000.0
    saved, _ = _seal(symbols, current, targets, mu, excluded_pairs=[["S1", "B1"], ["S2", "B1"]], nav=nav)
    assert saved["exit_rules"]["S1"]["mode"] == "retain_until_next_seal"
    assert saved["exit_rules"]["S1"]["credits"] == []
    assert saved["exit_rules"]["S2"]["mode"] == "retain_until_next_seal"
    assert saved["exit_rules"]["S2"]["credits"] == []

    # 2. Direct D4 (uncorrelated seller redirected to live B2 instead of dead B1):
    # S1 (200k, correlated with B1) fails -> B1 (100k, highest mu) is blocked ->
    # uncorrelated S2 (50k) binds to B2 (60k) instead of wasting its pairing on dead B1!
    symbols2 = ["S1", "S2", "B1", "B2"]
    current2 = [0.20, 0.05, 0.0, 0.0]
    targets2 = {"S1": 0.0, "S2": 0.0, "B1": 0.10, "B2": 0.06}
    mu2 = [0.005, 0.006, 0.050, 0.020]  # B1 has higher mu than B2
    saved2, _ = _seal(symbols2, current2, targets2, mu2, excluded_pairs=[["S1", "B1"]], nav=nav)
    assert saved2["exit_rules"]["S1"]["mode"] == "retain_until_next_seal"
    assert saved2["exit_rules"]["S1"]["credits"] == []
    assert saved2["exit_rules"]["S2"]["mode"] == "selected_ready_or_filled"
    assert [c["symbol"] for c in saved2["exit_rules"]["S2"]["credits"]] == ["B2"]
    _assert_disjoint_within_capacity(saved2, symbols2, current2, targets2, nav)

    # 3. Cascading D4: S1 (200k, corr B1=100k) fails -> blocks B1 -> S3 (80k, corr B2=60k) can no longer
    # spill into B1 -> S3 fails -> blocks B2 -> uncorrelated S2 (40k) cannot bind to either B1 or B2!
    symbols3 = ["S1", "S2", "S3", "B1", "B2"]
    current3 = [0.20, 0.04, 0.08, 0.0, 0.0]
    targets3 = {"S1": 0.0, "S2": 0.0, "S3": 0.0, "B1": 0.10, "B2": 0.06}
    mu3 = [0.005, 0.006, 0.007, 0.050, 0.030]
    saved3, _ = _seal(symbols3, current3, targets3, mu3, excluded_pairs=[["S1", "B1"], ["S3", "B2"]], nav=nav)
    for sym in ("S1", "S2", "S3"):
        assert saved3["exit_rules"][sym]["mode"] == "retain_until_next_seal"
        assert saved3["exit_rules"][sym]["credits"] == []


def _has_strict_overlap(exit_rules: dict) -> bool:
    """Exact mirror of Worker l4PortfolioPlan.ts:87 strict overlap check (no tolerance)."""
    intervals: dict[str, list[tuple[float, float]]] = {}
    for rule in exit_rules.values():
        for c in rule.get("credits") or []:
            sym = c["symbol"]
            s0, s1 = c["credit_start"], c["credit_end"]
            assert s0 >= 0.0 and s1 > s0
            for a0, a1 in intervals.get(sym, []):
                if s0 < a1 and s1 > a0:
                    return True
            intervals.setdefault(sym, []).append((s0, s1))
    return False


def test_d5_fixed_deterministic_rollback_has_zero_float_overlap():
    """SPEC Appendix D5: deterministic rollback case where legacy `used -= (end - start)` drifts
    downward by ~1e-11 and triggers Worker `l4_rotation_credit_reused`; snapshot restore has 0 overlap."""
    # Find/verify exact deterministic case where legacy subtraction drifts < prev credit_end.
    symbols = ["S0", "S1", "S2", "B1", "B2"]
    current = [0.0713, 0.1977, 0.0311, 0.0, 0.0]
    targets = {"S0": 0.0, "S1": 0.0, "S2": 0.0, "B1": 0.1117, "B2": 0.0431}
    mu = [0.003, 0.004, 0.005, 0.031, 0.019]
    nav = 987_654.321
    # S0 fills on B1 (~70k); S1 needs ~194k > remaining (~84k) -> tries B1+B2 then rolls back;
    # S2 needs ~30.5k -> allocates right after S0 on B1.
    saved, res = _seal(symbols, current, targets, mu, excluded_pairs=[], nav=nav)
    assert saved["exit_rules"]["S0"]["mode"] == "selected_ready_or_filled"
    assert saved["exit_rules"]["S1"]["mode"] == "retain_until_next_seal"
    assert saved["exit_rules"]["S2"]["mode"] == "selected_ready_or_filled"
    assert not _has_strict_overlap(saved["exit_rules"])
    # Exact float equality: S2's credit_start on B1 must equal S0's credit_end (not 1 ulp below!).
    s0_b1 = [c for c in saved["exit_rules"]["S0"]["credits"] if c["symbol"] == "B1"][0]
    s2_b1 = [c for c in saved["exit_rules"]["S2"]["credits"] if c["symbol"] == "B1"][0]
    assert s2_b1["credit_start"] == s0_b1["credit_end"]

    # Confirm the exact float64 subtraction bug on a known ulp-drifting triple (reproduces main's bug):
    # start + take -> end, then end - (end - start) < start!
    rng = np.random.default_rng(20261223)
    reproduced_legacy_drift = False
    for _ in range(500):
        w0 = float(rng.uniform(0.03, 0.09))
        w1 = float(rng.uniform(0.16, 0.24))
        w2 = float(rng.uniform(0.03, 0.06))
        wb1 = float(rng.uniform(0.10, 0.15))
        wb2 = float(rng.uniform(0.03, 0.05))
        cur_f = [w0, w1, w2, 0.0, 0.0]
        tgt_f = {"S0": 0.0, "S1": 0.0, "S2": 0.0, "B1": wb1, "B2": wb2}
        saved_f, res_f = _seal(symbols, cur_f, tgt_f, mu, excluded_pairs=[], nav=nav)
        assert not _has_strict_overlap(saved_f["exit_rules"])
        legacy_f = _legacy_exit_rules(symbols, cur_f, mu, res_f, nav)
        if _has_strict_overlap(legacy_f):
            reproduced_legacy_drift = True
            break
    assert reproduced_legacy_drift, "sanity check: legacy subtraction path must reproduce float overlap"


def test_d5_fuzz_40000_random_cases_zero_strict_credit_overlaps():
    """SPEC Appendix D5 + D6: >= 40,000 randomized fuzz cases across both legacy and correlated
    paths must yield 0 strict credit overlaps (matching Worker l4PortfolioPlan.ts:87)."""
    rng = np.random.default_rng(91620261223)
    n_cases = 40_000
    overlaps = 0
    rollback_hits = 0
    corr_hits = 0
    symbols = ["S0", "S1", "S2", "B0", "B1"]
    cov = np.eye(5) * 0.0004
    zeros = np.zeros(5)

    for case_idx in range(n_cases):
        s_w = rng.uniform(0.03, 0.22, size=3)
        b_w = rng.uniform(0.03, 0.20, size=2)
        nav = float(rng.uniform(500_000.0, 2_000_000.0))
        mu = [0.002, 0.004, 0.006, float(rng.uniform(0.01, 0.05)), float(rng.uniform(0.01, 0.05))]
        pairs = []
        if case_idx % 2 == 1:
            corr_hits += 1
            pairs.append([symbols[int(rng.integers(0, 3))], symbols[int(rng.integers(3, 5))]])
            if case_idx % 4 == 3:
                pairs.append([symbols[int(rng.integers(0, 3))], symbols[int(rng.integers(3, 5))]])
        result = {
            "weights": {"S0": 0.0, "S1": 0.0, "S2": 0.0, "B0": float(b_w[0]), "B1": float(b_w[1])},
            "constraints": {
                "exposure_cap": 0.99,
                "name_cap": 0.50,
                "min_weight": 0.01,
                "max_positions": 5,
                "excluded_pairs": pairs,
            },
            "utility_parameters": UTILITY_PARAMS,
            "_buy_cost": 0.001425,
            "_sell_cost": 0.004425,
        }
        saved = seal_execution_evidence(
            SEALED_CONFIG,
            symbols,
            [float(s_w[0]), float(s_w[1]), float(s_w[2]), 0.0, 0.0],
            mu,
            cov,
            result,
            nav,
            zeros,
        )
        rules = saved["exit_rules"]
        if any(r.get("mode") == "retain_until_next_seal" for r in rules.values()):
            rollback_hits += 1
        if _has_strict_overlap(rules):
            overlaps += 1

    assert rollback_hits > 1000, f"fuzz must exercise rollbacks (got {rollback_hits})"
    assert corr_hits == 20_000
    assert overlaps == 0, f"expected 0 strict credit overlaps across {n_cases} fuzz cases, got {overlaps}"
