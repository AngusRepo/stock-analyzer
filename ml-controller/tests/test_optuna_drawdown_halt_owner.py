"""Contract tests for Card #132 (Phase 1, Q1=A):
circuit.drawdownHalt and circuit.maxPositionPct are risk-owner limits, never searched by Optuna.
"""
from __future__ import annotations

from types import SimpleNamespace
import pytest
from fastapi import HTTPException


class _FixedTrial:
    """Deterministic Optuna trial double for testing objective(trial, ..., drawdown_halt=...)."""

    def __init__(self, params: dict[str, float | int]):
        self._params = params
        self.suggested: list[str] = []

    def suggest_float(self, name: str, low: float, high: float) -> float:
        self.suggested.append(name)
        return float(self._params.get(name, (low + high) / 2))

    def suggest_int(self, name: str, low: int, high: int) -> int:
        self.suggested.append(name)
        return int(self._params.get(name, low))


def test_search_risk_params_excludes_drawdown_halt_and_max_position_pct(monkeypatch):
    import optuna as optuna_lib
    from optuna_scripts import optuna_risk_params

    monkeypatch.setattr(optuna_risk_params, "N_TRIALS", 5)
    created_studies = []
    real_create_study = optuna_lib.create_study

    def _capture_study(*args, **kwargs):
        study = real_create_study(*args, **kwargs)
        created_studies.append(study)
        return study

    monkeypatch.setattr(optuna_lib, "create_study", _capture_study)
    returns = [0.005, -0.002, 0.004, 0.003, -0.001, 0.006, -0.003, 0.002, 0.005, 0.001, 0.004, -0.002] * 3

    result = optuna_risk_params.search_risk_params(returns, drawdown_halt=0.15)
    best = result["best_params"]
    assert "drawdown_halt" not in best
    assert "max_position_pct" not in best
    assert {"trail_switch_1", "trail_switch_2", "trail_mult_1", "trail_mult_2", "trail_mult_3",
            "risk_pct", "min_hold_days"} == set(best.keys())
    assert len(created_studies) == 1
    assert len(created_studies[0].trials) == 5
    for trial in created_studies[0].trials:
        assert "drawdown_halt" not in trial.distributions
        assert "max_position_pct" not in trial.distributions


def test_risk_params_objective_uses_injected_drawdown_halt():
    from optuna_scripts.optuna_risk_params import objective

    # Early -12% drawdown followed by 15 positive returns:
    # at drawdown_halt=0.10 it halts immediately (<10 filtered returns -> -1.0);
    # at drawdown_halt=0.20 it continues and scores positive Sharpe.
    returns = [-0.12] + [0.01, 0.005, 0.012, 0.008, 0.006] * 3
    fixed = {"risk_pct": 0.015}

    tight_trial = _FixedTrial(fixed)
    loose_trial = _FixedTrial(fixed)
    tight_score = objective(tight_trial, returns, drawdown_halt=0.10)
    loose_score = objective(loose_trial, returns, drawdown_halt=0.20)

    assert "drawdown_halt" not in tight_trial.suggested
    assert "max_position_pct" not in tight_trial.suggested
    assert tight_score == -1.0
    assert loose_score > 0.0


@pytest.mark.parametrize(
    "bad_portfolio",
    [
        None,
        {},
        {"drawdownHalt": None},
        {"drawdownHalt": 0},
        {"drawdownHalt": 1.0},
        {"drawdownHalt": -0.05},
        {"drawdownHalt": float("nan")},
        {"drawdownHalt": True},
        {"drawdownHalt": "0.15"},
    ],
)
def test_run_risk_params_fails_closed_when_owner_drawdown_halt_unavailable(monkeypatch, bad_portfolio):
    from routers import optuna
    from services import kv_client, trading_config_loader

    risk_cfg = None if bad_portfolio is None else {"portfolio": bad_portfolio}
    monkeypatch.setattr(kv_client, "get_json", lambda key, default=None, timeout=30.0, strict=False: risk_cfg)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(config={"circuit": {"drawdownScaleStart": 0.03}}, contract=SimpleNamespace(degraded=False)),
    )
    pnl_called = False

    def _boom_load_daily_pnl(*args, **kwargs):
        nonlocal pnl_called
        pnl_called = True
        raise AssertionError("_load_daily_pnl must not be called when drawdownHalt owner is unavailable")

    monkeypatch.setattr(optuna, "_load_daily_pnl", _boom_load_daily_pnl)

    with pytest.raises(HTTPException) as exc:
        optuna.run_risk_params(optuna.OptunaReq(push_kv=False, dry_run=True))

    assert exc.value.status_code == 409
    assert str(exc.value.detail).startswith("drawdown_halt_owner_unavailable")
    assert pnl_called is False


def test_run_risk_params_rejects_retired_trading_config_drawdown_halt(monkeypatch):
    """board#688 Phase 3: trading:config-only transition state is rejected with 409."""
    from routers import optuna
    from services import kv_client, trading_config_loader

    monkeypatch.setattr(kv_client, "get_json", lambda key, default=None, timeout=30.0, strict=False: {"portfolio": {}})
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"circuit": {"drawdownHalt": 0.15, "maxPositionPct": 0.08}},
            contract=SimpleNamespace(degraded=False),
        ),
    )
    pnl_called = False

    def _boom_load_daily_pnl(*args, **kwargs):
        nonlocal pnl_called
        pnl_called = True
        raise AssertionError("_load_daily_pnl must not be called on retired circuit.drawdownHalt")

    monkeypatch.setattr(optuna, "_load_daily_pnl", _boom_load_daily_pnl)

    with pytest.raises(HTTPException) as exc:
        optuna.run_risk_params(optuna.OptunaReq(push_kv=False, dry_run=True))

    assert exc.value.status_code == 409
    assert "drawdown_halt_owner_conflict:trading_config_present" in str(exc.value.detail)
    assert pnl_called is False


def test_run_risk_params_forwards_live_drawdown_halt_from_risk_config(monkeypatch):
    from routers import optuna
    from services import kv_client, trading_config_loader
    import optuna_risk_params  # type: ignore

    monkeypatch.setattr(
        kv_client,
        "get_json",
        lambda key, default=None, timeout=30.0, strict=False: {"portfolio": {"drawdownHalt": 0.15}},
    )
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"circuit": {"drawdownScaleStart": 0.03, "maxPositionPct": 0.08}},
            contract=SimpleNamespace(degraded=False),
        ),
    )
    monkeypatch.setattr(
        optuna,
        "_load_daily_pnl",
        lambda limit=365: [{"pnl_pct": 0.005 if i % 2 == 0 else -0.002} for i in range(40)],
    )
    captured: dict = {}

    def _fake_search(trade_returns, *, drawdown_halt):
        captured["len"] = len(trade_returns)
        captured["drawdown_halt"] = drawdown_halt
        return {"best_params": {"risk_pct": 0.014, "min_hold_days": 5}, "best_sharpe": 1.2, "total_trials": 5}

    monkeypatch.setattr(optuna_risk_params, "search_risk_params", _fake_search)

    resp = optuna.run_risk_params(optuna.OptunaReq(push_kv=False, dry_run=True))

    assert captured == {"len": 40, "drawdown_halt": 0.15}
    assert resp["status"] == "completed"
    assert resp["source"] == "risk_params"
    assert resp["drawdown_halt_source"] == "trading:risk_config.portfolio.drawdownHalt"
    assert "drawdown_halt" not in resp["best_params"]
    assert "max_position_pct" not in resp["best_params"]
