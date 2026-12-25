from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services.promotion_service import (  # noqa: E402
    build_alpha_policy_evidence_bundle,
    build_parameter_candidate_evidence_bundle,
    evaluate_alpha_policy_evidence_gate,
    evaluate_latest_alpha_policy_gate,
    evaluate_latest_promotion_gate,
    evaluate_parameter_candidate_evidence_gate,
    normalize_latest_backtest_row,
    normalize_latest_monte_carlo_row,
    normalize_latest_pbo_row,
)


def _exact_dsr_inputs() -> dict:
    trial_distribution = [0.05, 0.08, 0.1, 0.12, 0.15]
    canonical = json.dumps(
        [round(float(value), 12) for value in trial_distribution],
        separators=(",", ":"),
        allow_nan=False,
    )
    return {
        "return_series": [0.01 + (index % 5) * 0.001 for index in range(120)],
        "trial_sharpe_distribution": trial_distribution,
        "effective_trials": len(trial_distribution),
        "trial_distribution_lineage": {
            "artifact_id": "trial-distribution-test-v1",
            "as_of_date": "2026-04-25",
            "pit_fenced": True,
            "payload_checksum": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        },
    }


def _promotion_grade_data_snooping() -> dict:
    from services.validation_governance import hansen_spa_reality_check
    return hansen_spa_reality_check(
        {"champion": [0.001] * 40, "candidate": [0.02, 0.018, 0.021, 0.019] * 10},
        search_candidate_ids=["candidate"], n_bootstrap=200,
    )


def test_normalization_preserves_zero_and_rejects_nonfinite_instead_of_using_better_summary():
    row = {'sharpe': 0, 'profit_factor': 0, 'max_drawdown': 0,
           'raw_results': {'mode': 'B', 'summary': {'sharpe': 3, 'profit_factor': 3, 'max_drawdown': .2}}}
    result = normalize_latest_backtest_row(row)
    assert result['sharpe'] == result['profit_factor'] == result['max_drawdown'] == 0
    row['max_drawdown'] = float('nan')
    assert normalize_latest_backtest_row(row)['max_drawdown'] is None
    from services.validation_governance import _as_float
    assert _as_float(float('nan'), 1) == 1


def test_normalize_latest_backtest_row_prefers_raw_summary_and_preserves_mode_b():
    row = {
        "total_trades": 50,
        "sharpe": 0.7,
        "profit_factor": 1.2,
        "max_drawdown": 0.2,
        "raw_results": json.dumps({
            "mode": "B",
            "summary": {"total_trades": 120},
            "per_regime": {"sideways": {"trades": 20, "return": 0.03}},
            "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
            "walk_forward": {"passed": True, "windows": 6},
            "sanity_flags": [],
            "absolute_confidence": "moderate",
        }),
    }

    out = normalize_latest_backtest_row(row)

    assert out["mode"] == "B"
    assert out["total_trades"] == 120
    assert out["per_regime"]["sideways"]["return"] == 0.03
    assert out["parity_audit"]["worker_parity"]["decision"] == "PASS"
    assert out["walk_forward"]["windows"] == 6


def test_normalize_latest_backtest_row_ignores_loose_mode_column_without_raw_provenance():
    row = {
        "mode": "B",
        "total_trades": 120,
        "sharpe": 1.1,
        "profit_factor": 1.4,
        "max_drawdown": 0.11,
        "raw_results": json.dumps({"summary": {"total_trades": 120}}),
    }

    out = normalize_latest_backtest_row(row)

    assert out["mode"] == "legacy"


def test_normalize_latest_monte_carlo_row_uses_numeric_mdd():
    row = {
        "source": "backtest",
        "n_trades": 120,
        "mdd_95th": 0.18,
        "go_live_verdict": "PASS",
        "raw_distribution": json.dumps({
            "simulation_method": "block_bootstrap",
            "block_size": 10,
            "regime_counts": {"green": 60, "red": 60},
        }),
    }

    out = normalize_latest_monte_carlo_row(row)

    assert out == {
        "source": "backtest",
        "n_trades": 120,
        "simulation_method": "block_bootstrap",
        "block_size": 10,
        "regime_counts": {"green": 60, "red": 60},
        "mdd_95th": 0.18,
        "go_live_verdict": "PASS",
    }


def test_normalize_latest_pbo_row_uses_numeric_oos():
    row = {
        "source": "backtest",
        "n_trades": 120,
        "pbo": 0.35,
        "oos_mean_return": 0.04,
        "go_live_verdict": "PASS",
        "raw_details": json.dumps({"method": "cscv_rank_logit"}),
    }

    out = normalize_latest_pbo_row(row)

    assert out == {
        "source": "backtest",
        "n_trades": 120,
        "method": "cscv_rank_logit",
        "pbo": 0.35,
        "oos_mean_return": 0.04,
        "go_live_verdict": "PASS",
    }


def test_evaluate_latest_promotion_gate_joins_latest_mode_b_risk_checks(monkeypatch):
    rows = {
        "backtest_results": [{
            "run_date": "2026-04-25",
            "strategy": "mode-b",
            "total_trades": 50,
            "sharpe": 1.1,
            "profit_factor": 1.4,
            "max_drawdown": 0.11,
            "raw_results": json.dumps({
            "mode": "B",
            "summary": {"total_trades": 120},
            "per_regime": {
                "bull": {"trades": 40, "return": 0.08},
                "sideways": {"trades": 30, "return": 0.03},
            },
            "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
            "sanity_flags": [],
            "absolute_confidence": "moderate",
            "walk_forward": {"passed": True, "windows": 8},
            **_exact_dsr_inputs(),
            "data_snooping": _promotion_grade_data_snooping(),
        }),
        }],
        "monte_carlo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap", "block_size": 10}),
        }],
        "pbo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
        }],
    }

    def fake_query(sql, params=None, timeout=60.0):
        for table, result in rows.items():
            if table in sql:
                return result
        return []

    import services.promotion_service as promotion_service

    monkeypatch.setattr(promotion_service, "query", fake_query)

    out = evaluate_latest_promotion_gate(source="backtest")

    assert out["decision"] == "PASS"
    assert out["inputs"]["backtest"]["mode"] == "B"
    assert out["metrics"]["mc_mdd_95th"] == 0.16
    assert out["validation_packet"]["decision"] == "PASS"
    assert out["validation_packet"]["schema_version"] == "validation-governance-packet-v1"
    assert "walk_forward" not in out["validation_packet"]["warnings"]


def test_evaluate_latest_promotion_gate_can_use_separate_pbo_source(monkeypatch):
    calls = []
    rows = {
        "backtest_results": [{
            "run_date": "2026-04-25",
            "strategy": "mode-b",
            "total_trades": 120,
            "sharpe": 1.1,
            "profit_factor": 1.4,
            "max_drawdown": 0.11,
            "raw_results": json.dumps({
            "mode": "B",
            "summary": {"total_trades": 120},
            "per_regime": {
                "bull": {"trades": 40, "return": 0.08},
                "sideways": {"trades": 30, "return": 0.03},
            },
            "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
            "sanity_flags": [],
            "absolute_confidence": "moderate",
            "walk_forward": {"passed": True, "windows": 6},
            **_exact_dsr_inputs(),
            "data_snooping": _promotion_grade_data_snooping(),
        }),
        }],
        "monte_carlo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap", "block_size": 10}),
        }],
        "pbo_results": [{
            "source": "optuna_l2",
            "n_trades": 0,
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
            "pbo": 0.25,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
        }],
    }

    def fake_query(sql, params=None, timeout=60.0):
        calls.append((sql, params))
        for table, result in rows.items():
            if table in sql:
                return result
        return []

    import services.promotion_service as promotion_service

    monkeypatch.setattr(promotion_service, "query", fake_query)

    out = evaluate_latest_promotion_gate(source="backtest", pbo_source="optuna_l2")

    assert out["decision"] == "PASS"
    assert out["inputs"]["source"] == "backtest"
    assert out["inputs"]["pbo_source"] == "optuna_l2"
    assert ["optuna_l2"] in [params for _, params in calls if params]


def test_evaluate_latest_promotion_gate_fails_closed_when_risk_rows_missing(monkeypatch):
    def fake_query(sql, params=None, timeout=60.0):
        if "backtest_results" in sql:
            return [{
                "run_date": "2026-04-25",
                "strategy": "mode-b",
                "total_trades": 80,
                "sharpe": 1.0,
                "profit_factor": 1.3,
                "max_drawdown": 0.12,
                "raw_results": json.dumps({
                    "mode": "B",
                    "summary": {"total_trades": 80},
                    "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
                    "sanity_flags": [],
                    "absolute_confidence": "moderate",
                }),
            }]
        return []

    import services.promotion_service as promotion_service

    monkeypatch.setattr(promotion_service, "query", fake_query)

    out = evaluate_latest_promotion_gate(source="backtest")

    assert out["decision"] == "FAIL"
    assert "missing_monte_carlo_results" in out["failed_gates"]
    assert "missing_pbo_results" in out["failed_gates"]
    assert out["validation_packet"]["decision"] == "FAIL"


def test_evaluate_latest_promotion_gate_fails_when_validation_packet_fails(monkeypatch):
    rows = {
        "backtest_results": [{
            "run_date": "2026-04-25",
            "strategy": "mode-b",
            "total_trades": 120,
            "sharpe": 1.1,
            "profit_factor": 1.4,
            "max_drawdown": 0.11,
            "raw_results": json.dumps({
                "mode": "B",
                "summary": {"total_trades": 120},
                "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
                "sanity_flags": [],
                "absolute_confidence": "moderate",
            }),
        }],
        "monte_carlo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap", "block_size": 10}),
        }],
        "pbo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
        }],
    }

    def fake_query(sql, params=None, timeout=60.0):
        for table, result in rows.items():
            if table in sql:
                return result
        return []

    import services.promotion_service as promotion_service

    monkeypatch.setattr(promotion_service, "query", fake_query)

    out = evaluate_latest_promotion_gate(source="backtest")

    assert out["decision"] == "FAIL"
    assert out["validation_packet"]["decision"] == "FAIL"
    assert "validation_packet:walk_forward" in out["failed_gates"]
    assert "validation_packet:regime_split_validation" in out["failed_gates"]


def test_evaluate_latest_alpha_policy_gate_combines_candidate_and_latest_risk_gates(monkeypatch):
    rows = {
        "backtest_results": [{
            "run_date": "2026-04-25",
            "strategy": "mode-b",
            "total_trades": 120,
            "sharpe": 1.2,
            "profit_factor": 1.5,
            "max_drawdown": 0.1,
            "raw_results": json.dumps({
                "mode": "B",
                "summary": {"total_trades": 120},
                "per_regime": {
                    "bull": {"trades": 40, "return": 0.08},
                    "sideways": {"trades": 30, "return": 0.03},
                },
                "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
                "sanity_flags": [],
                "absolute_confidence": "moderate",
                "walk_forward": {"passed": True, "windows": 6},
            **_exact_dsr_inputs(),
            "data_snooping": _promotion_grade_data_snooping(),
            }),
        }],
        "monte_carlo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap", "block_size": 10}),
        }],
        "pbo_results": [{
            "source": "backtest",
            "n_trades": 120,
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
        }],
    }

    def fake_query(sql, params=None, timeout=60.0):
        for table, result in rows.items():
            if table in sql:
                return result
        return []

    import services.promotion_service as promotion_service

    monkeypatch.setattr(promotion_service, "query", fake_query)
    candidate = {
        "status": "completed",
        "target": "sandbox",
        "sample_count": 96,
        "regime_counts": {"bull": 24, "bear": 24, "volatile": 24, "sideways": 24},
        "alphaFramework": {"allocation": {"weights": {}}},
    }

    out = evaluate_latest_alpha_policy_gate(candidate)

    assert out["decision"] == "PASS"
    assert out["candidate"]["sample_count"] == 96
    assert out["inputs"]["source"] == "backtest"
    assert out["validation_packet"]["decision"] == "PASS"


def _alpha_candidate() -> dict:
    return {
        "id": "trading:config:sandbox:alpha_framework:2026-04-26T00:00:00Z:abcd1234",
        "source": "alpha_framework",
        "config": {"alphaFramework": {"allocation": {"weights": {}}}},
        "metadata": {
            "status": "completed",
            "target": "sandbox",
            "sample_count": 96,
            "regime_counts": {"bull": 24, "bear": 24, "volatile": 24, "sideways": 24},
        },
        "walk_forward": {"passed": True, "windows": 5},
    }


def _evidence_bundle(candidate_id: str | None = "trading:config:sandbox:alpha_framework:2026-04-26T00:00:00Z:abcd1234") -> dict:
    return {
        "candidate_id": candidate_id,
        "backtest": {
            "mode": "B",
            "total_trades": 120,
            "sharpe": 1.2,
            "profit_factor": 1.5,
            "max_drawdown": 0.1,
            "per_regime": {
                "bull": {"trades": 40, "return": 0.08},
                "sideways": {"trades": 30, "return": 0.03},
            },
            "absolute_confidence": "moderate",
            "sanity_flags": [],
            "parity_audit": {"worker_parity": {"decision": "PASS", "drift_rate": 0.0}},
            **_exact_dsr_inputs(),
        },
        "monte_carlo": {
            "source": "backtest",
            "n_trades": 120,
            "simulation_method": "block_bootstrap",
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
        },
        "pbo": {
            "source": "backtest",
            "n_trades": 120,
            "method": "cscv_rank_logit",
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
        },
        "data_snooping": _promotion_grade_data_snooping(),
        "walk_forward": {"passed": True, "windows": 5},
    }


def test_alpha_policy_evidence_gate_passes_candidate_specific_bundle():
    out = evaluate_alpha_policy_evidence_gate(_alpha_candidate(), _evidence_bundle())

    assert out["decision"] == "PASS"
    assert out["inputs"]["source"] == "evidence_bundle"
    assert out["inputs"]["candidate_id"] == _alpha_candidate()["id"]
    assert out["validation_packet"]["decision"] == "PASS"
    assert out["inputs"]["walk_forward"]["windows"] == 5


def test_alpha_policy_evidence_gate_rejects_mismatched_candidate_id():
    out = evaluate_alpha_policy_evidence_gate(_alpha_candidate(), _evidence_bundle(candidate_id="wrong"))

    assert out["decision"] == "FAIL"
    assert "alpha_evidence_candidate_mismatch" in out["failed_gates"]


def test_build_alpha_policy_evidence_bundle_normalizes_artifact_shapes():
    bundle = build_alpha_policy_evidence_bundle(
        candidate_id=_alpha_candidate()["id"],
        backtest={
            "raw_results": json.dumps({
                "mode": "B",
                "summary": {"total_trades": 120, "sharpe": 1.2, "profit_factor": 1.5, "max_drawdown": 0.1},
                "per_regime": {
                    "bull": {"trades": 40, "return": 0.08},
                    "sideways": {"trades": 30, "return": 0.03},
                },
                "parity_audit": {"worker_parity": {"decision": "PASS"}},
                "sanity_flags": [],
                "absolute_confidence": "moderate",
                **_exact_dsr_inputs(),
            })
        },
        monte_carlo={
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap"}),
        },
        pbo={
            "source": "backtest",
            "n_trades": 120,
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
        },
        data_snooping=_promotion_grade_data_snooping(),
        walk_forward={"passed": True, "windows": 6},
    )

    assert bundle["candidate_id"] == _alpha_candidate()["id"]
    assert bundle["backtest"]["mode"] == "B"
    assert bundle["backtest"]["total_trades"] == 120
    assert bundle["monte_carlo"]["simulation_method"] == "block_bootstrap"
    assert bundle["pbo"]["method"] == "cscv_rank_logit"
    assert bundle["walk_forward"]["windows"] == 6
    assert bundle["validation_packet"]["decision"] == "PASS"


def test_parameter_candidate_evidence_bundle_and_gate_are_available():
    candidate = {"id": "parameter-candidate-1", "config": {"l2_keep_ratio": 0.75}}
    bundle = build_parameter_candidate_evidence_bundle(
        candidate_id="parameter-candidate-1",
        backtest={
            "raw_results": json.dumps({
                "mode": "B",
                "summary": {"total_trades": 120, "sharpe": 1.2, "profit_factor": 1.5, "max_drawdown": 0.1},
                "per_regime": {
                    "bull": {"trades": 40, "return": 0.08},
                    "sideways": {"trades": 30, "return": 0.03},
                },
                "parity_audit": {"worker_parity": {"decision": "PASS"}},
                "sanity_flags": [],
                "absolute_confidence": "moderate",
                **_exact_dsr_inputs(),
            })
        },
        monte_carlo={
            "source": "backtest",
            "n_trades": 120,
            "mdd_95th": 0.16,
            "go_live_verdict": "PASS",
            "raw_distribution": json.dumps({"simulation_method": "block_bootstrap"}),
        },
        pbo={
            "source": "backtest",
            "n_trades": 120,
            "pbo": 0.31,
            "oos_mean_return": 0.03,
            "go_live_verdict": "PASS",
            "raw_details": json.dumps({"method": "cscv_rank_logit"}),
        },
        data_snooping=_promotion_grade_data_snooping(),
        walk_forward={"passed": True, "windows": 6},
    )

    gate = evaluate_parameter_candidate_evidence_gate(candidate, bundle)

    assert bundle["candidate_id"] == "parameter-candidate-1"
    assert bundle["backtest"]["mode"] == "B"
    assert gate["decision"] == "FAIL"
    assert "parameter_search_binding:immutable_search_binding_missing" in gate["failed_gates"]
    assert gate["inputs"]["source"] == "parameter_candidate_evidence_bundle"
    assert gate["validation_packet"]["decision"] == "PASS"


def test_normalize_latest_backtest_row_preserves_execution_and_optimizer_evidence():
    row = {
        "entry_attempts": 900,
        "entries_filled": 9,
        "fill_rate": 0.01,
        "return_series": [0.01, -0.02],
        "trial_sharpe_distribution": [0.1, 0.2],
        "effective_trials": 2,
        "trial_distribution_lineage": {"artifact_id": "ga-trials"},
        "raw_results": json.dumps({
            "mode": "B",
            "summary": {
                "total_trades": 9,
                "sharpe": -2.35,
                "profit_factor": 0.118,
                "max_drawdown": 0.036,
            },
            "entry_attempts": 900,
            "entries_filled": 9,
            "fill_rate": 0.01,
            "skip_reasons": {"no_fill": 891, "filled": 9},
            "per_regime": {
                "yellow": {"n_trades": 8, "avg_return": -0.0288},
                "orange": {"n_trades": 1, "avg_return": -0.0464},
            },
        }),
    }

    out = normalize_latest_backtest_row(row)

    assert out["entry_attempts"] == 900
    assert out["entries_filled"] == 9
    assert out["fill_rate"] == 0.01
    assert out["skip_reasons"] == {"no_fill": 891, "filled": 9}
    assert out["return_series"] == [0.01, -0.02]
    assert out["trial_sharpe_distribution"] == [0.1, 0.2]
    assert out["effective_trials"] == 2
    assert out["trial_distribution_lineage"]["artifact_id"] == "ga-trials"

import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({'research': "d1"})):
        yield
