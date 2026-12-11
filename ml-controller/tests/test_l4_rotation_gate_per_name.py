"""Card #643 (Phase 1-A): per-name feasibility, forced reductions, and proportional rotation sealing."""
from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import numpy as np
import pytest

from services.l4_portfolio import allocate
from services.l4_sealed_execution import SCHEMA, forced_reductions, seal_execution_evidence

FIXTURE_PATH = Path(__file__).resolve().parent / "fixtures" / "plan_3a3945d6_20261204_7names.json"
SEALED_CONFIG = {
    "schema_version": SCHEMA,
    "rotation_mode": "selected_ready_or_filled",
    "expiry": "retain_until_next_seal",
}


def _load_1204_fixture() -> dict:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


def _seal_1204(overrides: dict | None = None) -> dict:
    fx = _load_1204_fixture()
    if overrides:
        for k, v in overrides.items():
            fx[k] = v
    n = len(fx["symbols"])
    cov = np.eye(n) * 0.0004
    result = {
        "weights": fx["target_weights"],
        "constraints": fx["constraints"],
        "utility_parameters": fx["utility_parameters"],
        "_buy_cost": fx["buy_cost"],
        "_sell_cost": fx["sell_cost"],
    }
    return seal_execution_evidence(
        SEALED_CONFIG,
        fx["symbols"],
        fx["current_weights"],
        fx["expected_gross"],
        cov,
        result,
        fx["nav_at_decision"],
        np.zeros(n),
        locked_symbols=tuple(fx.get("locked") or ()),
    )


def test_t_a1_1207_fixture_5880_proportional_with_forced_and_2543_ehat_unconditional():
    saved = _seal_1204()
    rules = saved["exit_rules"]
    assert set(rules) == {"2543", "5880"}

    # 5880: only the 0.51pp name_cap excess is forced; remaining 11.84pp waits for 8932 via proportional_v1.
    r5880 = rules["5880"]
    assert r5880["mode"] == "selected_ready_or_filled"
    assert r5880["release"] == "proportional_v1"
    assert r5880["forced_constraints"] == ["name_cap"]
    assert r5880["forced_weight"] == pytest.approx(0.0050701, abs=1e-6)
    assert len(r5880["credits"]) == 1
    assert r5880["credits"][0]["symbol"] == "8932"
    assert r5880["credits"][0]["credit_start"] == pytest.approx(0.0, abs=1e-9)
    assert r5880["credits"][0]["credit_end"] == pytest.approx(111537.38, abs=1.0)

    # 2543: mu = -0.001143 <= 0 -> unconditional ehat_nonpositive (matches Wei 11/30 decay rule).
    r2543 = rules["2543"]
    assert r2543["mode"] == "unconditional"
    assert r2543["reason"] == "ehat_nonpositive"

    # decision_comparisons keeps hold_current.feasible == False as sealed evidence and adds forced_only.
    dc = saved["decision_comparisons"]
    assert dc["hold_current"]["feasible"] is False
    assert "forced_only" in dc
    # In forced_only: 2412 (0.094995) + 9925 (0.041640) + 5880 reduced to name_cap (0.118421); 2543 sold.
    expected_forced_only_exp = 0.094995 + 0.041640 + 0.11842105263157895
    assert dc["forced_only"]["exposure"] == pytest.approx(expected_forced_only_exp, abs=1e-4)
    assert dc["no_new_fills"]["exposure"] == pytest.approx(expected_forced_only_exp, abs=1e-4)


def test_t_a4_controller_e_drop_to_020_assigns_exposure_cap_excess_by_lowest_mu_first():
    fx = _load_1204_fixture()
    # Lower exposure_cap from 0.45 to 0.20 and scale targets accordingly so total target <= 0.20.
    cons = deepcopy(fx["constraints"])
    cons["exposure_cap"] = 0.20
    # Make 2543 also positive mu so we test pure mu-ascending order across 2543, 5880, 2412!
    # Keep 2412 (mu=0.003643), 5880 (mu=0.004051), 9925 (mu=0.010385), 2543 (mu=0.001000).
    symbols = ["2412", "2543", "5880", "9925"]
    current = [0.095, 0.063, 0.1235, 0.0416]  # sum = 0.3231 > 0.20
    # Targets feasible under E=0.20, name_cap=0.118421: keep 9925 (0.0416) + 2412 (0.05) + 5880 (0.05) + 2543 (0.0) = 0.1416
    targets = [0.05, 0.0, 0.05, 0.0416]
    # Intentionally make symbol order ('2412' < '2543' < '5880') DIFFER from mu order (2543 < 5880 < 2412)!
    mu = [0.009, 0.001, 0.004, 0.010]
    forced = forced_reductions(symbols, current, targets, mu, cons)

    # Step a (name_cap=0.118421): 5880 loses 0.1235 - 0.118421 = 0.005079 -> total weight becomes 0.318021.
    # Step c (exposure_cap=0.20): remaining excess = 0.118021.
    # Ordered by mu ascending: 2543 (mu=0.001, cap=0.063) takes 0.063 -> rem 0.055021;
    # next lowest mu is 5880 (mu=0.004, rem cap = 0.0735 - 0.005079 = 0.068421) takes 0.055021 -> rem 0!
    # 2412 (mu=0.009, highest mu among reducible, even though lexicographically first!) takes ZERO forced!
    assert "2412" not in forced
    assert forced["2543"][0] == pytest.approx(0.063, abs=1e-6)
    assert forced["2543"][1] == ["exposure_cap"]
    assert forced["5880"][0] == pytest.approx(0.00507895 + 0.05502105, abs=1e-5)
    assert forced["5880"][1] == ["name_cap", "exposure_cap"]
    for sym, (fw, _) in forced.items():
        idx = symbols.index(sym)
        assert fw <= current[idx] - targets[idx] + 1e-12


def test_t_a6_forced_classes_max_positions_membership_exposure_group_min_weight_and_uncovered():
    # 1. max_positions exceeded: 6 held, max 5 -> lowest mu with target=0 gets full forced.
    syms = ["A", "B", "C", "D", "E", "F"]
    cur = [0.10] * 6
    tgt = [0.10, 0.10, 0.10, 0.10, 0.0, 0.0]
    mu = [0.05, 0.04, 0.03, 0.02, 0.015, 0.005]  # F has lowest mu among target=0
    c_mp = {"exposure_cap": 0.90, "name_cap": 0.25, "min_weight": 0.03, "max_positions": 5}
    f_mp = forced_reductions(syms, cur, tgt, mu, c_mp)
    assert set(f_mp) == {"F"}
    assert f_mp["F"] == (pytest.approx(0.10), ["max_positions"])

    # 2. membership_groups effective_count exceeded: 3 held in sector, effective_count=2 -> lowest mu target=0 forced.
    c_mg = {
        "exposure_cap": 0.90, "name_cap": 0.25, "min_weight": 0.03, "max_positions": 10,
        "membership_groups": {"sector:tech": {"symbols": ["A", "E", "F"], "max_count": 2, "effective_count": 2, "inherited_count": 0}},
    }
    f_mg = forced_reductions(syms, cur, tgt, mu, c_mg)
    assert set(f_mg) == {"F"}
    assert f_mg["F"] == (pytest.approx(0.10), ["membership_count"])

    # 3. exposure_groups effective_cap exceeded: group sum 0.30 > 0.22 -> 0.08 excess taken from lowest mu (F).
    c_eg = {
        "exposure_cap": 0.90, "name_cap": 0.25, "min_weight": 0.03, "max_positions": 10,
        "exposure_groups": {"cluster:c1": {"symbols": ["A", "E", "F"], "cap": 0.22, "effective_cap": 0.22, "locked_inherited_weight": 0.0}},
    }
    f_eg = forced_reductions(syms, cur, tgt, mu, c_eg)
    assert set(f_eg) == {"F"}
    assert f_eg["F"][0] == pytest.approx(0.08)
    assert f_eg["F"][1] == ["exposure_group"]

    # 4. min_weight shortfall (10/20 6187 shape: 2.92% < 3.17%, mu > 0): NOT forced!
    c_mw = {"exposure_cap": 0.45, "name_cap": 0.125, "min_weight": 0.0317, "max_positions": 5}
    f_mw = forced_reductions(["6187", "2330"], [0.0292, 0.0], [0.0, 0.10], [0.012, 0.025], c_mw)
    assert f_mw == {}
    saved_mw = seal_execution_evidence(
        SEALED_CONFIG,
        ["6187", "2330"],
        [0.0292, 0.0],
        [0.012, 0.025],
        np.eye(2) * 0.0004,
        {
            "weights": {"6187": 0.0, "2330": 0.10},
            "constraints": c_mw,
            "utility_parameters": {"alpha_strength": 1.0, "risk_aversion": 2.0, "l2_penalty": 0.0, "turnover_penalty": 0.0},
            "_buy_cost": 0.001425,
            "_sell_cost": 0.004425,
        },
        950_000.0,
        np.zeros(2),
    )
    assert saved_mw["decision_comparisons"]["hold_current"]["feasible"] is False
    assert saved_mw["exit_rules"]["6187"]["mode"] == "selected_ready_or_filled"
    assert saved_mw["exit_rules"]["6187"]["release"] == "proportional_v1"
    assert "forced_weight" not in saved_mw["exit_rules"]["6187"]

    # 5. Infeasible targets cannot absorb constraint excess -> raises l4_sealed_forced_uncovered (fail-closed).
    with pytest.raises(ValueError, match="l4_sealed_forced_uncovered"):
        forced_reductions(["A", "B"], [0.30, 0.30], [0.25, 0.25], [0.01, 0.02],
                          {"exposure_cap": 0.40, "name_cap": 0.30, "min_weight": 0.03, "max_positions": 5})


def test_mutation4_hold_utility_below_cash_utility_with_positive_mu_still_stays_conditional():
    """Synthetic fixture where hold.utility <= cash.utility (high risk_aversion) but mu > 0:
    under design A2-4, whole-portfolio hold<=cash is removed, so the positive-mu stock stays conditional."""
    symbols = ["3374", "2327"]
    current = [0.10, 0.0]
    mu = [0.002, 0.030]
    cov = np.array([[0.05, 0.0], [0.0, 0.0004]])
    result = {
        "weights": {"3374": 0.0, "2327": 0.125},
        "constraints": {"exposure_cap": 0.45, "name_cap": 0.125, "min_weight": 0.03, "max_positions": 5},
        "utility_parameters": {"alpha_strength": 1.0, "risk_aversion": 5.0, "l2_penalty": 0.0, "turnover_penalty": 0.0},
        "_buy_cost": 0.001425,
        "_sell_cost": 0.004425,
    }
    saved = seal_execution_evidence(SEALED_CONFIG, symbols, current, mu, cov, result, 1_000_000.0, np.zeros(2))
    dc = saved["decision_comparisons"]
    assert dc["hold_current"]["feasible"] is True
    assert dc["hold_current"]["utility"] < dc["cash_after_exit"]["utility"]
    rule = saved["exit_rules"]["3374"]
    assert rule["mode"] == "selected_ready_or_filled"
    assert rule["release"] == "proportional_v1"
    assert "forced_weight" not in rule
