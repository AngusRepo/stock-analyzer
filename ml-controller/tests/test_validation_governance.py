from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.validation_governance import (  # noqa: E402
    VALIDATION_PACKET_SCHEMA_VERSION,
    build_strategy_lab_record,
    build_strategy_replay_contract,
    build_validation_packet,
    data_snooping_reality_check,
    deflated_sharpe_evidence,
    deflated_sharpe_exact,
    deflated_sharpe_proxy,
    explain_backtest_metrics,
    hansen_spa_reality_check,
)


def _mode_b_backtest() -> dict:
    return {
        "mode": "B",
        "total_trades": 120,
        "sharpe": 1.2,
        "profit_factor": 1.5,
        "max_drawdown": 0.1,
        "win_rate": 0.55,
        "expectancy": 0.01,
        "fill_rate": 0.35,
        "absolute_confidence": "moderate",
        "sanity_flags": [],
        "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
    }


def _exact_dsr_fields() -> dict:
    distribution = [-0.08, -0.03, 0.0, 0.02, 0.04, 0.06, 0.09, 0.12]
    payload = json.dumps([round(value, 12) for value in distribution], separators=(",", ":"))
    return {
        "trial_sharpe_distribution": distribution,
        "effective_trials": 8,
        "trial_distribution_lineage": {
            "artifact_id": "trial-sharpe-distribution-2026-08-24",
            "as_of_date": "2026-08-24",
            "pit_fenced": True,
            "payload_checksum": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        },
    }


def _mode_b_backtest_with_returns() -> dict:
    returns = [
        0.018,
        0.011,
        -0.006,
        0.014,
        0.009,
        -0.004,
        0.016,
        0.012,
        -0.005,
        0.013,
    ] * 12
    return {**_mode_b_backtest(), "return_series": returns, **_exact_dsr_fields()}


def _promotion_grade_backtest() -> dict:
    return {
        **_mode_b_backtest_with_returns(),
        "per_regime": {
            "bull": {"trades": 40, "return": 0.08},
            "bear": {"trades": 20, "return": 0.01},
            "volatile": {"trades": 25, "return": 0.02},
            "sideways": {"trades": 35, "return": 0.03},
        },
    }


def _monte_carlo() -> dict:
    return {
        "source": "backtest",
        "simulation_method": "block_bootstrap",
        "mdd_95th": 0.16,
        "go_live_verdict": "PASS",
    }


def _pbo() -> dict:
    return {
        "source": "backtest",
        "method": "cscv_rank_logit",
        "pbo": 0.31,
        "oos_mean_return": 0.03,
        "go_live_verdict": "PASS",
    }


def _data_snooping_pass() -> dict:
    return hansen_spa_reality_check(
        {"champion": [0.001] * 40, "candidate": [0.02, 0.018, 0.021, 0.019] * 10},
        search_candidate_ids=["candidate"], n_bootstrap=200,
    )


def test_metric_explanations_are_human_readable_chinese():
    explanations = explain_backtest_metrics(_mode_b_backtest())
    by_metric = {item["metric"]: item for item in explanations}

    assert "sharpe" in by_metric
    assert "max_drawdown" in by_metric
    assert "fill_rate" in by_metric
    assert "交易次數" in by_metric["total_trades"]["meaning_zh"]
    assert "最大回撤" in by_metric["max_drawdown"]["meaning_zh"]
    assert "Monte Carlo" in by_metric["max_drawdown"]["interpretation_zh"]


def test_deflated_sharpe_proxy_is_fail_closed_for_low_samples():
    out = deflated_sharpe_proxy(2.0, 1)

    assert out["status"] == "FAIL"
    assert out["reason"] == "sample_count_lt_2"
    assert out["method"] == "deflated_sharpe_proxy"
    assert out["exact_formula"] is False
    assert "skew" in out["missing_inputs"]


def test_high_sharpe_proxy_cannot_control_formal_promotion():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest={**_promotion_grade_backtest(), "return_series": None},
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )
    gate = next(g for g in packet["gates"] if g["name"] == "deflated_sharpe")
    assert gate["status"] == "FAIL"
    assert gate["evidence"]["exact_formula"] is False
    assert gate["evidence"]["reason"] == "proxy_diagnostic_not_promotion_evidence"


def test_validation_packet_declares_cpcv_cscv_governance_scope():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_mode_b_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
    )

    assert packet["validation_scope"]["purged_cv"] == "required"
    assert packet["validation_scope"]["cpcv_cscv"] == "required"
    assert packet["validation_scope"]["pbo_method"] == "cscv_rank_logit"
    assert packet["validation_scope"]["deflated_sharpe"] == "exact_trial_distribution_lineage_required"
    assert packet["validation_scope"]["train_serve_parity"] == "required"
    assert packet["validation_scope"]["data_snooping"] == "promotion_grade_stationary_bootstrap_white_or_studentized_spa_required"
    assert "model_family_validation_owners_are_declared_in_training_metadata" in packet["validation_scope"]
    assert "non_tree_model_cpcv_requires_family_specific_fit_predict_adapters" not in packet["validation_scope"]["known_gaps"]


def test_data_snooping_reality_check_passes_clear_robust_edge():
    out = data_snooping_reality_check(
        {
            "robust_alpha": [0.018, 0.017, 0.016, 0.019, 0.018, 0.017, 0.016, 0.019],
            "weak_alpha": [0.002, -0.001, 0.001, 0.000, 0.002, -0.001, 0.001, 0.000],
            "bad_alpha": [-0.01, -0.008, -0.006, -0.009, -0.01, -0.008, -0.006, -0.009],
        },
        n_bootstrap=200,
        seed=7,
    )

    assert out["method"] == "white_reality_check_stationary_bootstrap_v2"
    assert out["promotion_eligible"] is False
    assert out["exact_formula"] is True
    assert out["passed"] is True
    assert out["go_live_verdict"] == "FAIL"  # No search manifest supplied.
    assert out["best_candidate"] == "robust_alpha"
    assert out["p_value"] <= 0.20


def test_data_snooping_reality_check_fails_when_edge_is_not_distinct():
    out = data_snooping_reality_check(
        {
            "candidate_a": [0.003, -0.002, 0.002, -0.001, 0.003, -0.002, 0.002, -0.001],
            "candidate_b": [0.002, -0.001, 0.003, -0.002, 0.002, -0.001, 0.003, -0.002],
            "candidate_c": [0.001, -0.001, 0.002, -0.002, 0.001, -0.001, 0.002, -0.002],
        },
        n_bootstrap=200,
        seed=11,
    )

    assert out["method"] == "white_reality_check_stationary_bootstrap_v2"
    assert out["promotion_eligible"] is False
    assert out["exact_formula"] is True
    assert out["go_live_verdict"] == "FAIL"
    assert out["p_value"] > 0.20


def test_hansen_spa_reality_check_passes_clear_candidate_edge():
    out = hansen_spa_reality_check(
        {
            "champion": [0.003, 0.001, 0.002, 0.001, 0.003, 0.001, 0.002, 0.001],
            "candidate": [0.015, 0.013, 0.014, 0.016, 0.015, 0.013, 0.014, 0.016],
            "noisy": [0.001, -0.001, 0.002, -0.002, 0.001, -0.001, 0.002, -0.002],
        },
        benchmark="champion",
        n_bootstrap=200,
        seed=17,
    )

    assert out["method"] == "hansen_spa_studentized_stationary_bootstrap_v2"
    assert out["promotion_eligible"] is False
    assert out["exact_formula"] is True
    assert out["passed"] is True
    assert out["go_live_verdict"] == "FAIL"  # No search manifest supplied.
    assert out["best_candidate"] == "candidate"
    assert out["p_value"] <= 0.20


def test_hansen_spa_reality_check_fails_when_candidate_does_not_beat_benchmark():
    out = hansen_spa_reality_check(
        {
            "champion": [0.004, 0.003, 0.005, 0.004, 0.004, 0.003, 0.005, 0.004],
            "candidate": [0.003, 0.002, 0.004, 0.003, 0.003, 0.002, 0.004, 0.003],
        },
        benchmark="champion",
        n_bootstrap=200,
        seed=19,
    )

    assert out["method"] == "hansen_spa_studentized_stationary_bootstrap_v2"
    assert out["promotion_eligible"] is False
    assert out["exact_formula"] is True
    assert out["go_live_verdict"] == "FAIL"
    assert out["reason"] == "degenerate_long_run_variance"


def test_validation_packet_accepts_hansen_spa_data_snooping_guard():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_promotion_grade_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )
    gate = next(g for g in packet["gates"] if g["name"] == "data_snooping_overfit_guard")

    assert packet["decision"] == "PASS"
    assert gate["evidence"]["method"] == "hansen_spa_studentized_stationary_bootstrap_v2"


def test_validation_packet_uses_exact_dsr_when_return_series_exists():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_mode_b_backtest_with_returns(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
    )
    dsr_gate = next(g for g in packet["gates"] if g["name"] == "deflated_sharpe")

    assert dsr_gate["evidence"]["method"] == "deflated_sharpe_bailey_lopez_de_prado_v2"
    assert dsr_gate["evidence"]["exact_formula"] is True
    assert dsr_gate["evidence"]["trial_distribution_lineage_valid"] is True
    assert dsr_gate["evidence"]["skew"] is not None
    assert dsr_gate["evidence"]["kurtosis"] is not None


def test_replay_packet_keeps_missing_walk_forward_advisory_only():
    packet = build_validation_packet(
        source="backtest_replay",
        backtest=_mode_b_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
    )

    assert packet["schema_version"] == VALIDATION_PACKET_SCHEMA_VERSION
    assert packet["decision"] == "PASS"
    assert "walk_forward" in packet["warnings"]
    assert "deflated_sharpe" not in packet["failed_gates"]
    assert "data_snooping_overfit_guard" not in packet["failed_gates"]


def test_promotion_validation_packet_fails_closed_without_walk_forward():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_mode_b_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
    )

    assert packet["decision"] == "FAIL"
    assert "walk_forward" in packet["failed_gates"]


def test_promotion_validation_packet_fails_closed_without_regime_split():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_mode_b_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )

    assert packet["decision"] == "FAIL"
    assert "regime_split_validation" in packet["failed_gates"]


def test_promotion_validation_packet_passes_with_walk_forward_and_regime_split():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest=_promotion_grade_backtest(),
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )

    assert packet["decision"] == "PASS"
    assert "walk_forward" not in packet["failed_gates"]
    assert "regime_split_validation" not in packet["failed_gates"]


def test_validation_packet_fails_mode_a_for_promotion_context():
    backtest = {**_mode_b_backtest(), "mode": "A"}

    packet = build_validation_packet(
        source="promotion_gate",
        backtest=backtest,
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
    )

    assert packet["decision"] == "FAIL"
    assert "backtest_mode_b" in packet["failed_gates"]


def test_replay_only_packet_warns_instead_of_failing_missing_mc_pbo():
    packet = build_validation_packet(
        source="backtest_replay",
        backtest=_mode_b_backtest(),
        external_risk_required=False,
    )

    assert packet["decision"] == "PASS"
    assert "monte_carlo_tail_risk" in packet["warnings"]
    assert "pbo_overfit_risk" in packet["warnings"]


def test_strategy_replay_contract_is_read_only_by_default():
    contract = build_strategy_replay_contract(
        mode="B",
        start_date="2026-01-01",
        end_date="2026-04-30",
        persisted=False,
        symbols_count=50,
    )

    assert contract["mutation_scope"] == "read_only"
    assert contract["production_promotion_allowed"] is False
    assert "Purged CV / dynamic embargo" in contract["promotion_requires"]
    assert "CPCV/CSCV rank-logit PBO PASS" in contract["promotion_requires"]


def test_strategy_lab_record_requires_reproducibility_evidence():
    validation_packet = build_validation_packet(
        source="backtest_replay",
        backtest=_mode_b_backtest(),
        external_risk_required=False,
    )
    replay_contract = build_strategy_replay_contract(
        mode="B",
        start_date="2026-01-01",
        end_date="2026-04-30",
        persisted=False,
        symbols_count=50,
    )

    record = build_strategy_lab_record(
        hypothesis="Test whether breakout bucket improves Mode B replay.",
        data_slice={"start_date": "2026-01-01", "end_date": "2026-04-30", "symbols_count": 50},
        dataset_snapshot={"prices_snapshot": "gcs://stockvision/snapshots/prices/2026-04-30.parquet"},
        model_versions={"xgboost": "2026-04-30T1700Z"},
        metrics=_mode_b_backtest(),
        validation_packet=validation_packet,
        strategy_replay_contract=replay_contract,
        follow_up=["Run alpha candidate evidence gate"],
    )

    assert record["schema_version"] == "strategy-lab-record-v1"
    assert record["owner"] == "ml-controller.validation_governance"
    assert record["decision"] == "PASS"
    assert record["production_promotion_allowed"] is False
    assert record["promotion_owner"] == "model_pool/promote_check"
    assert record["dataset_snapshot"]["prices_snapshot"].startswith("gcs://")


def test_strategy_lab_record_fails_closed_without_snapshot_or_packet():
    record = build_strategy_lab_record(
        hypothesis="",
        data_slice={},
        dataset_snapshot=None,
        model_versions={},
        metrics=_mode_b_backtest(),
        validation_packet=None,
        strategy_replay_contract=None,
    )

    assert record["decision"] == "FAIL"
    assert "hypothesis_present" in record["failed_gates"]
    assert "dataset_snapshot_present" in record["failed_gates"]
    assert "validation_packet_present" in record["failed_gates"]


def test_regime_split_reads_backtest_engine_n_trades_and_avg_return():
    packet = build_validation_packet(
        source="promotion_gate",
        backtest={
            **_promotion_grade_backtest(),
            "total_trades": 9,
            "per_regime": {
                "yellow": {"n_trades": 8, "avg_return": -0.0288},
                "orange": {"n_trades": 1, "avg_return": -0.0464},
            },
        },
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )
    gate = next(g for g in packet["gates"] if g["name"] == "regime_split_validation")

    assert gate["status"] == "FAIL"
    assert gate["evidence"]["regime_count"] == 2
    assert gate["evidence"]["eligible_regime_count"] == 0
    assert gate["evidence"]["per_regime"] == {
        "yellow": {"trades": 8, "return": -0.0288},
        "orange": {"trades": 1, "return": -0.0464},
    }


def _declared_dsr_fields(
    declared_total_trials: int = 20,
    *,
    distribution: list[float] | None = None,
    trial_sharpe_count: int | None = None,
    lineage_declared_total_trials: int | None = None,
) -> dict:
    base = _exact_dsr_fields()
    dist = list(base["trial_sharpe_distribution"]) if distribution is None else list(distribution)
    finite_dist = [v for v in dist if isinstance(v, (int, float)) and v == v]
    payload = json.dumps([round(float(value), 12) for value in finite_dist], separators=(",", ":"))
    lineage = {
        **base["trial_distribution_lineage"],
        "payload_checksum": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        "declared_total_trials": (
            declared_total_trials
            if lineage_declared_total_trials is None
            else lineage_declared_total_trials
        ),
        "trial_sharpe_count": len(finite_dist) if trial_sharpe_count is None else trial_sharpe_count,
    }
    return {
        "trial_sharpe_distribution": dist,
        "declared_total_trials": declared_total_trials,
        "trial_distribution_lineage": lineage,
    }


def test_dsr_exact_t1_legacy_path_unchanged():
    bt = _mode_b_backtest_with_returns()
    out = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=bt["trial_sharpe_distribution"],
        effective_trials=bt["effective_trials"],
        trial_distribution_lineage=bt["trial_distribution_lineage"],
    )

    expected = {
        "method": "deflated_sharpe_bailey_lopez_de_prado_v2",
        "exact_formula": True,
        "trial_distribution_lineage_valid": True,
        "trial_distribution_artifact_id": "trial-sharpe-distribution-2026-08-24",
        "trial_distribution_checksum": "cf63485f41aeef8b26535fd45462aa5a81cb42f8bcea8091db43e439510a2286",
        "trial_distribution_count": 8,
        "effective_trials": 8,
        "sample_count": 120,
        "status": "PASS",
        "passed": True,
        "reason": "ok",
        "raw_sharpe": 0.89122,
        "benchmark_sharpe": 0.121974,
        "probability": 1.0,
        "min_probability": 0.7,
        "skew": -0.636666,
        "kurtosis": 1.712391,
    }
    assert out == expected
    assert set(out.keys()) == set(expected.keys())
    for new_key in ("trial_count_source", "declared_total_trials", "trials_without_sr"):
        assert new_key not in out


def test_dsr_exact_t2_declared_total_trials_passes():
    bt = _mode_b_backtest_with_returns()
    fields = _declared_dsr_fields(20)
    out = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=fields["trial_sharpe_distribution"],
        declared_total_trials=fields["declared_total_trials"],
        trial_distribution_lineage=fields["trial_distribution_lineage"],
    )

    assert out["status"] == "PASS"
    assert out["passed"] is True
    assert out["reason"] == "ok"
    assert out["method"] == "deflated_sharpe_bailey_lopez_de_prado_v2"
    assert out["benchmark_sharpe"] == 0.150575
    assert out["effective_trials"] == 20
    assert out["declared_total_trials"] == 20
    assert out["trials_without_sr"] == 12
    assert out["trial_count_source"] == "declared_total_trials"
    assert out["trial_distribution_lineage_valid"] is True


def test_dsr_exact_t3_larger_declared_n_is_more_conservative():
    bt = _mode_b_backtest_with_returns()
    legacy = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=bt["trial_sharpe_distribution"],
        effective_trials=8,
        trial_distribution_lineage=bt["trial_distribution_lineage"],
    )
    fields_20 = _declared_dsr_fields(20)
    out_20 = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=fields_20["trial_sharpe_distribution"],
        declared_total_trials=20,
        trial_distribution_lineage=fields_20["trial_distribution_lineage"],
    )
    fields_15344 = _declared_dsr_fields(15344)
    out_15344 = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=fields_15344["trial_sharpe_distribution"],
        declared_total_trials=15344,
        trial_distribution_lineage=fields_15344["trial_distribution_lineage"],
    )

    assert out_20["benchmark_sharpe"] > legacy["benchmark_sharpe"]
    assert out_15344["benchmark_sharpe"] == 0.284185
    assert out_15344["benchmark_sharpe"] > out_20["benchmark_sharpe"]
    assert out_15344["trials_without_sr"] == 15344 - 8


def test_dsr_exact_t4_declared_total_trials_failure_reasons():
    bt = _mode_b_backtest_with_returns()
    returns = bt["return_series"]
    fields = _declared_dsr_fields(20)

    # (a) return_series_lt_5
    out_a = deflated_sharpe_exact(
        returns[:4],
        trial_sharpe_distribution=fields["trial_sharpe_distribution"],
        declared_total_trials=20,
        trial_distribution_lineage=fields["trial_distribution_lineage"],
    )
    assert out_a["status"] == "FAIL"
    assert out_a["passed"] is False
    assert out_a["probability"] == 0.0
    assert out_a["reason"] == "return_series_lt_5"

    # (b) effective_trials and declared_total_trials both set
    out_b = deflated_sharpe_exact(
        returns,
        trial_sharpe_distribution=fields["trial_sharpe_distribution"],
        effective_trials=8,
        declared_total_trials=20,
        trial_distribution_lineage=fields["trial_distribution_lineage"],
    )
    assert out_b["status"] == "FAIL"
    assert out_b["passed"] is False
    assert out_b["probability"] == 0.0
    assert out_b["reason"] == "effective_trials_and_declared_total_trials_both_set"

    # (c) invalid declared_total_trials values
    for invalid_n in (True, False, 2.5, "abc", 0, -3, float("nan"), float("inf")):
        out_c = deflated_sharpe_exact(
            returns,
            trial_sharpe_distribution=fields["trial_sharpe_distribution"],
            declared_total_trials=invalid_n,
            trial_distribution_lineage=fields["trial_distribution_lineage"],
        )
        assert out_c["status"] == "FAIL"
        assert out_c["passed"] is False
        assert out_c["probability"] == 0.0
        assert out_c["reason"] == "declared_total_trials_invalid"

    # (d) N < 2 or len(trial_sharpes) < 2
    fields_n1 = _declared_dsr_fields(1)
    out_d1 = deflated_sharpe_exact(
        returns,
        trial_sharpe_distribution=fields_n1["trial_sharpe_distribution"],
        declared_total_trials=1,
        trial_distribution_lineage=fields_n1["trial_distribution_lineage"],
    )
    assert out_d1["status"] == "FAIL"
    assert out_d1["reason"] == "immutable_trial_sharpe_distribution_missing_or_invalid"

    fields_short = _declared_dsr_fields(20, distribution=[0.05])
    out_d2 = deflated_sharpe_exact(
        returns,
        trial_sharpe_distribution=fields_short["trial_sharpe_distribution"],
        declared_total_trials=20,
        trial_distribution_lineage=fields_short["trial_distribution_lineage"],
    )
    assert out_d2["status"] == "FAIL"
    assert out_d2["reason"] == "immutable_trial_sharpe_distribution_missing_or_invalid"

    # (e) declared_total_trials < len(trial_sharpes)
    fields_e = _declared_dsr_fields(7)
    out_e = deflated_sharpe_exact(
        returns,
        trial_sharpe_distribution=fields_e["trial_sharpe_distribution"],
        declared_total_trials=7,
        trial_distribution_lineage=fields_e["trial_distribution_lineage"],
    )
    assert out_e["status"] == "FAIL"
    assert out_e["passed"] is False
    assert out_e["probability"] == 0.0
    assert out_e["reason"] == "declared_total_trials_lt_trial_sharpe_count"

    # (f) base lineage invalid (bad checksum / pit_fenced=False)
    bad_lineage = {**fields["trial_distribution_lineage"], "pit_fenced": False}
    out_f = deflated_sharpe_exact(
        returns,
        trial_sharpe_distribution=fields["trial_sharpe_distribution"],
        declared_total_trials=20,
        trial_distribution_lineage=bad_lineage,
    )
    assert out_f["status"] == "FAIL"
    assert out_f["reason"] == "trial_distribution_lineage_missing_or_checksum_mismatch"
    assert out_f["trial_distribution_lineage_valid"] is False

    # (g) declared_total_trials lineage mismatch: missing key, N mismatch, trial_sharpe_count mismatch
    lineage_missing_n = dict(fields["trial_distribution_lineage"])
    del lineage_missing_n["declared_total_trials"]
    lineage_missing_count = dict(fields["trial_distribution_lineage"])
    del lineage_missing_count["trial_sharpe_count"]
    lineage_wrong_n = {**fields["trial_distribution_lineage"], "declared_total_trials": 19}
    lineage_wrong_count = {**fields["trial_distribution_lineage"], "trial_sharpe_count": 7}

    for lineage_case in (lineage_missing_n, lineage_missing_count, lineage_wrong_n, lineage_wrong_count):
        out_g = deflated_sharpe_exact(
            returns,
            trial_sharpe_distribution=fields["trial_sharpe_distribution"],
            declared_total_trials=20,
            trial_distribution_lineage=lineage_case,
        )
        assert out_g["status"] == "FAIL"
        assert out_g["passed"] is False
        assert out_g["probability"] == 0.0
        assert out_g["reason"] == "declared_total_trials_lineage_mismatch"
        assert out_g["trial_distribution_lineage_valid"] is False


def test_dsr_exact_t5_silent_nan_drop_caught_by_trial_sharpe_count():
    bt = _mode_b_backtest_with_returns()
    raw_dist = [*bt["trial_sharpe_distribution"], float("nan")]
    fields = _declared_dsr_fields(20, distribution=raw_dist, trial_sharpe_count=len(raw_dist))

    out = deflated_sharpe_exact(
        bt["return_series"],
        trial_sharpe_distribution=fields["trial_sharpe_distribution"],
        declared_total_trials=20,
        trial_distribution_lineage=fields["trial_distribution_lineage"],
    )
    assert out["status"] == "FAIL"
    assert out["passed"] is False
    assert out["reason"] == "declared_total_trials_lineage_mismatch"
    assert out["trial_distribution_lineage_valid"] is False


def test_dsr_evidence_t6_forwards_declared_total_trials_and_ignores_total_trials():
    bt = _mode_b_backtest_with_returns()
    legacy_out = deflated_sharpe_evidence(bt)
    optuna_like_out = deflated_sharpe_evidence({**bt, "total_trials": 20})
    assert optuna_like_out == legacy_out
    assert "trial_count_source" not in optuna_like_out

    declared_bt = {
        **bt,
        **_declared_dsr_fields(20),
    }
    del declared_bt["effective_trials"]
    declared_out = deflated_sharpe_evidence(declared_bt)
    assert declared_out["status"] == "PASS"
    assert declared_out["benchmark_sharpe"] == 0.150575
    assert declared_out["effective_trials"] == 20
    assert declared_out["trials_without_sr"] == 12
    assert declared_out["trial_count_source"] == "declared_total_trials"


def test_validation_packet_t7_passes_dsr_gate_with_declared_total_trials():
    backtest = {
        **_promotion_grade_backtest(),
        **_declared_dsr_fields(20),
    }
    del backtest["effective_trials"]

    packet = build_validation_packet(
        source="promotion_gate",
        backtest=backtest,
        monte_carlo=_monte_carlo(),
        pbo=_pbo(),
        data_snooping=_data_snooping_pass(),
        walk_forward={"passed": True, "windows": 6},
    )
    dsr_gate = next(g for g in packet["gates"] if g["name"] == "deflated_sharpe")

    assert dsr_gate["status"] == "PASS"
    assert dsr_gate["passed"] is True
    assert dsr_gate["evidence"]["trial_count_source"] == "declared_total_trials"
    assert dsr_gate["evidence"]["benchmark_sharpe"] == 0.150575
    assert dsr_gate["evidence"]["trial_distribution_lineage_valid"] is True
    assert packet["decision"] == "PASS"
