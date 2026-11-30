from __future__ import annotations

import pytest

from services.ga_optimizer_service import (
    GAOptimizerRequest,
    attach_ga_candidate_evidence,
    build_ga_candidate,
    evaluate_ga_population,
    run_ga_optimizer,
)


def _score(candidate: dict) -> dict:
    params = candidate["params"]
    weights = params["alphaFramework"]["allocation"]["weights"]["bull"]
    risk = params["alphaFramework"]["riskOverlay"]
    trend = weights["trend_following"]
    high_vol = risk["highVolThreshold"]
    score = 1.0 - abs(trend - 0.62) - abs(high_vol - 0.045) * 5.0
    return {
        "score": score,
        "sharpe": 1.2 + score,
        "max_drawdown": 0.12,
        "trade_count": 80,
        "pbo": 0.25,
        "mdd_95th": 0.18,
        "evidence_semantic": "candidate_specific_pit_mode_b_replay",
        "promotion_eligible": True,
        "oos_applied": True,
        "pbo_applied": True,
        "monte_carlo_applied": True,
        "look_ahead_check": "PASS",
    }


def test_ga_candidate_is_alpha_framework_learning_state_not_predictor():
    candidate = build_ga_candidate(
        {"allocation": {"weights": {"bull": {"trend_following": 0.62}}}},
        generation=3,
        candidate_index=7,
        extreme_vol_threshold=0.07,
    )

    assert candidate["source"] == "ga_optimizer"
    assert candidate["target"] == "meta_optimizer_learning"
    assert candidate["metadata"]["optimizer"] == "GAOptimizer"
    assert candidate["metadata"]["direct_prediction"] is False
    assert candidate["metadata"]["learning_mode"] == "direct"
    assert candidate["params"]["alphaFramework"]["allocation"]["weights"]["bull"]["trend_following"] == 0.62


def test_evaluate_ga_population_uses_gate_and_plateau_not_raw_score_only():
    candidates = [
        build_ga_candidate({"allocation": {"weights": {"bull": {"trend_following": 0.62}}}}, generation=0, candidate_index=0, extreme_vol_threshold=0.07),
        build_ga_candidate({"allocation": {"weights": {"bull": {"trend_following": 0.20}}}}, generation=0, candidate_index=1, extreme_vol_threshold=0.07),
    ]

    result = evaluate_ga_population(candidates, evaluator=_score)

    assert result["best"]["gate"]["decision"] == "PASS"
    assert result["best"]["gate"]["passed"] is True
    assert result["best"]["plateau"]["plateau_size"] >= 1
    assert result["best"]["candidate"]["target"] == "meta_optimizer_learning"
    assert result["ranked"][0]["score"] >= result["ranked"][1]["score"]


def test_run_ga_optimizer_generates_learning_state_without_prod_mutation():
    result = run_ga_optimizer(
        GAOptimizerRequest(population_size=8, generations=3, seed=11, mutation_rate=0.35, extreme_vol_threshold=0.07),
        evaluator=_score,
    )

    assert result["status"] == "completed"
    assert result["contract"]["applies_to_production"] is False
    assert result["contract"]["push_target"] == "worker_kv_ga_optimizer_state"
    assert result["contract"]["learning_mode"] == "direct"
    assert result["best"]["candidate"]["target"] == "meta_optimizer_learning"
    assert result["best"]["candidate"]["params"]["alphaFramework"]
    assert len(result["ranked"]) <= 8


def test_ga_without_real_evaluator_cannot_pass_promotion_evidence_gate():
    candidate = build_ga_candidate(None, generation=0, candidate_index=0, extreme_vol_threshold=0.07)
    result = evaluate_ga_population([candidate])

    assert result["best"]["metrics"]["evidence_semantic"] == "synthetic_parameter_prior_proxy"
    assert result["best"]["metrics"]["promotion_eligible"] is False
    assert result["best"]["gate"]["passed"] is False
    assert "real_oos_evidence" in result["best"]["gate"]["failed_gates"]
    assert "pbo_evidence" in result["best"]["gate"]["failed_gates"]
    assert "monte_carlo_evidence" in result["best"]["gate"]["failed_gates"]


def test_attached_candidate_evidence_replaces_search_proxy_with_real_pit_gate():
    candidate = build_ga_candidate(None, generation=0, candidate_index=0, extreme_vol_threshold=0.07)
    search = evaluate_ga_population([candidate])
    evidence = {
        "backtest": {
            "mode": "B",
            "total_trades": 90,
            "sharpe": 1.1,
            "profit_factor": 1.2,
            "max_drawdown": 0.12,
        },
        "monte_carlo": {
            "simulation_method": "regime_block_bootstrap",
            "mdd_95th": 0.18,
        },
        "pbo": {
            "method": "cscv_rank_logit",
            "pbo": 0.2,
            "oos_mean_return": 0.01,
        },
        "gate": {
            "decision": "PASS",
            "failed_gates": [],
            "validation_packet": {"decision": "PASS", "failed_gates": []},
        },
    }

    result = attach_ga_candidate_evidence(
        search,
        evidence,
        evidence_clock={
            "look_ahead_check": "PASS",
            "snapshot_id": "snapshot-1",
            "snapshot_business_date": "2026-09-01",
            "data_end_date": "2026-09-01",
        },
    )

    assert result["validation"]["status"] == "completed"
    assert result["best"]["search_metrics"]["evidence_semantic"] == "synthetic_parameter_prior_proxy"
    assert result["best"]["metrics"]["evidence_semantic"] == "candidate_specific_pit_mode_b_replay"
    assert result["best"]["gate"]["passed"] is True
    assert result["best"]["gate"]["failed_gates"] == []


def test_full_evolution_requires_fitness_instead_of_silently_using_parameter_prior():
    import pytest
    with pytest.raises(ValueError, match='ga_real_fitness_evaluator_required'):
        run_ga_optimizer(GAOptimizerRequest(population_size=6,generations=1, extreme_vol_threshold=0.07))
    result=run_ga_optimizer(GAOptimizerRequest(population_size=6,generations=1, extreme_vol_threshold=0.07),evaluator=_score)
    assert result['algorithm']=='genetic_algorithm'
    assert result['learning_method']=='selection_crossover_mutation'


@pytest.mark.parametrize("value", [None, "0.07", True, float("nan"), 0, 0.6])
def test_ga_requires_the_stored_extreme_vol_threshold(value):
    # Never a silent 0.07: the router passes alpha_policy_search.kv_extreme_vol_threshold(baseline).
    with pytest.raises(ValueError, match="ga_extreme_vol_threshold_required"):
        build_ga_candidate(None, generation=0, candidate_index=0, extreme_vol_threshold=value)
    with pytest.raises(ValueError, match="ga_extreme_vol_threshold_required"):
        run_ga_optimizer(GAOptimizerRequest(population_size=6, generations=1, extreme_vol_threshold=value),
                         evaluator=_score)
    with pytest.raises(TypeError):
        build_ga_candidate(None, generation=0, candidate_index=0)          # no default to fall back on


def test_ga_never_searches_extreme_vol_threshold_and_keeps_high_below_it():
    # Plan A (Wei 11/29, S2 a): the monthly E* calibration owns extremeVolThreshold. A GA
    # candidate never carries it (the fitness merges the candidate over trading:config, so a
    # default here would override the live value) and highVolThreshold stays below it - 0.005.
    candidate = build_ga_candidate({"riskOverlay": {"extremeVolThreshold": 0.2, "extreme_vol_threshold": 0.2,
                                                    "highVolThreshold": 0.3}},
                                   generation=0, candidate_index=0, extreme_vol_threshold=0.06)
    overlay = candidate["alphaFramework"]["riskOverlay"]
    assert "extremeVolThreshold" not in overlay and "extreme_vol_threshold" not in overlay
    assert overlay["highVolThreshold"] == 0.055
    low = build_ga_candidate(None, generation=0, candidate_index=0, extreme_vol_threshold=0.03)
    assert low["alphaFramework"]["riskOverlay"]["highVolThreshold"] == 0.025
    seen = []

    def evaluator(candidate):
        seen.append(candidate["params"]["alphaFramework"]["riskOverlay"])
        return _score(candidate)

    run_ga_optimizer(GAOptimizerRequest(population_size=12, generations=3, seed=5, extreme_vol_threshold=0.05),
                     evaluator=evaluator)
    assert seen and all("extremeVolThreshold" not in o for o in seen)
    assert max(o["highVolThreshold"] for o in seen) <= 0.045 + 1e-12
