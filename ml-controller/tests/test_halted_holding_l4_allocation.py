"""Card #208: Controller L4 allocation & runtime tests for halted holdings."""
from __future__ import annotations

from copy import deepcopy
from datetime import date, timedelta
import pytest

from services.l4_dated_risk import build_dated_risk
from services.l4_distribution import SCHEMA, digest
from services.l4_distribution_runtime import run as run_l4
from services.l4_portfolio import allocate
from services.l4_sealed_execution import seal_execution_evidence


def _trading_days(count: int, end: str = "2026-09-15") -> list[str]:
    cursor = date.fromisoformat(end)
    days = []
    while len(days) < count:
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
        cursor -= timedelta(days=1)
    return list(reversed(days))


def _runtime_fixture(*, halted_holding: bool = False, long_halted: bool = False,
                     exposure_cap: float = 0.80, name_cap: float = 0.20,
                     halted_weight: float = 0.25, tradable_weight: float = 0.25):
    days = _trading_days(65, "2026-09-15")
    signal_date = days[-1]
    l3_id = {"schema": "active8-ensemble-v1", "artifact_id": "a" * 64, "cohort_id": "c1",
             "payload_checksum": "b" * 64, "base_artifact_set_checksum": "d" * 64}
    model = {"recipe": {"names": ["f1"]}, "intercept": 0.02, "coefficients": [0.01], "baseline_weight": 0.0}
    bundle = {
        "schema_version": SCHEMA,
        "model_checksum": digest(model),
        "model": model,
        "l3_identity": l3_id,
        "signal_date": signal_date,
        "release": {"paper_release": True},
    }
    # Build dated risk packet; if long_halted, omit the last 25 days of prices for 2330 so
    # it misses multiple 5-session windows.
    payloads = []
    for idx, sym in enumerate(["2330", "2454", "2317"]):
        prices = []
        p = 100.0 + idx * 10
        for d_idx, d in enumerate(days):
            if sym == "2330" and long_halted and d_idx >= len(days) - 25:
                continue
            if sym == "2330" and halted_holding and not long_halted and d == signal_date:
                continue
            p *= 1.0 + (0.004 if (d_idx + idx) % 2 == 0 else -0.002)
            prices.append({"date": d, "adj_close": round(p, 4)})
        payloads.append({"symbol": sym, "prices": prices})
    risk_packet = build_dated_risk(payloads, signal_date=signal_date, lookback=60)

    nav = 1_000_000.0
    holdings = [
        {"symbol": "2330", "sector": "半導體業", "shares": int(halted_weight * nav / 100),
         "price": 100.0, "market_value": halted_weight * nav},
    ]
    if tradable_weight > 0:
        holdings.append({"symbol": "2454", "sector": "半導體業", "shares": int(tradable_weight * nav / 100),
                         "price": 100.0, "market_value": tradable_weight * nav})
    used_cash = sum(h["market_value"] for h in holdings)
    account = {
        "schema_version": "l4-account-context-v1",
        "account_id": 1,
        "signal_date": signal_date,
        "active_plan_id": None,
        "nav": nav,
        "available_cash": max(0.0, nav - used_cash),
        "complete": True,
        "holdings": holdings,
        "locked_symbols": ["2330"] if halted_holding else [],
        "forbidden_buys": ["2330"] if halted_holding else [],
        "name_caps": {},
        "risk_limits": {
            "exposure_cap": exposure_cap,
            "name_cap": name_cap,
            "max_positions": 5,
            "min_trade_value": 30_000,
            "buys_halted": False,
            "max_per_sector": 5,
            "correlation_threshold": 0.99,
            "correlation_window": 60,
            "min_correlation_overlap": 20,
        },
        "fees": {"buy_cost": 0.001425, "sell_cost": 0.004425},
        "account_anchor": {
            "order_watermark": 1,
            "cash": max(0.0, nav - used_cash),
            "positions": [{"symbol": h["symbol"], "shares": h["shares"]} for h in holdings],
            "settlement": {"unsettledBuyAmount": 0, "unsettledSellAmount": 0},
        },
    }
    if halted_holding:
        account["halted_holdings"] = [{
            "symbol": "2330",
            "price": 100.0,
            "price_date": days[-26] if long_halted else days[-2],
            "source": "halted_last_close",
            "halt_start_date": days[-25] if long_halted else signal_date,
            "official_source": "official.twse_halt",
            "halted_trading_days": 25 if long_halted else 1,
        }]

    preds = {
        sym: {
            "symbol": sym, "signal_date": signal_date, "l3_identity": l3_id,
            "features": {"f1": 1.0 + i}, "expected_return_gross": 0.02 + 0.01 * i,
            "baseline_return_gross": 0.01,
        }
        for i, sym in enumerate(["2330", "2454", "2317"])
    }
    recs = [
        {"symbol": sym, "sector": "半導體業", "eligible_for_pending_buy": 1, "signal": "BUY",
         "features": {"f1": 1.0 + i}}
        for i, sym in enumerate(["2330", "2454", "2317"])
    ]
    policy = {
        "policy_schema": "l4-distribution-policy-v2",
        "scope": "paper",
        "artifact": bundle,
        "constraints": {
            "risk_aversion": 2.0,
            "alpha_strength": 1.0,
            "turnover_penalty": 0.0,
            "l2_penalty": 0.0,
            "return_history_lookback_sessions": 60,
            "cost_objective": "entry_round_trip_v1",
        },
        "opb": {
            "schema_version": "l4-opb-relative-arms-v2",
            "enabled": False,
            "reward_window_observations": 60,
            "reward_half_life_observations": 20,
            "arms": [{"id": "base"}],
        },
        "sealedExecution": {
            "schema_version": "l4-sealed-execution-v1",
            "rotation_mode": "selected_ready_or_filled",
            "expiry": "retain_until_next_seal",
            "require_matched_risk_horizon": True,
            "minimum_covariance_windows": 10,
        },
        "runtime": {
            "signal_date": signal_date,
            "l3_identity": l3_id,
            "account": account,
            "predictions": preds,
        },
    }
    return recs, policy, risk_packet


def test_halted_holding_single_name_over_cap_and_derisk():
    # Halted 2330 at 0.35 (> name_cap 0.20) + tradable 2454 at 0.25, exposure_cap drops to 0.20 (< locked 0.35).
    res = allocate(
        symbols=["2330", "2454", "2317"],
        expected_gross=[0.0, 0.01, 0.05],
        covariance=[[0.0004, 0.0, 0.0], [0.0, 0.0004, 0.0], [0.0, 0.0, 0.0004]],
        current_weights=[0.35, 0.25, 0.0],
        exposure_cap=0.20,
        name_cap=0.20,
        min_weight=0.03,
        max_positions=5,
        buy_cost=0.001425,
        sell_cost=0.004425,
        locked_symbols=["2330"],
        forbidden_buys=["2330"],
        capital_available=1.0,
    )
    assert res["weights"]["2330"] == pytest.approx(0.35, abs=1e-8)
    assert res["weights"]["2454"] == pytest.approx(0.0, abs=1e-8)
    assert res["weights"]["2317"] == pytest.approx(0.0, abs=1e-8)

    sealed = seal_execution_evidence(
        {"schema_version": "l4-sealed-execution-v1", "rotation_mode": "selected_ready_or_filled", "expiry": "retain_until_next_seal"},
        ["2330", "2454", "2317"],
        [0.35, 0.25, 0.0],
        [0.0, 0.01, 0.05],
        [[0.0004, 0.0, 0.0], [0.0, 0.0004, 0.0], [0.0, 0.0, 0.0004]],
        {**res, "_buy_cost": 0.001425, "_sell_cost": 0.004425},
        1_000_000.0,
        [0.0, 0.0, 0.0],
        locked_symbols=["2330"],
    )
    assert "2330" not in sealed["exit_rules"]
    assert sealed["exit_rules"]["2454"]["mode"] == "unconditional"


def test_l4_runtime_multi_week_halted_holding_plan_evidence_and_no_observation_crash(monkeypatch):
    monkeypatch.setattr("services.l4_distribution_runtime.validate_bundle", lambda *a, **k: None)
    monkeypatch.setattr("services.l4_distribution_runtime.missing_l3_evidence", lambda *a, **k: [])
    monkeypatch.setattr("services.l4_distribution_runtime.native_features", lambda row, pred, ident: pred["features"])
    monkeypatch.setattr("services.l4_distribution_runtime.native_baseline", lambda pred, ident: pred["baseline_return_gross"])
    monkeypatch.setattr("services.l4_distribution_runtime.predict", lambda rows, model: [
        {"expected_return_gross": 0.03 + 0.005 * i} for i, _ in enumerate(rows)
    ])
    monkeypatch.setattr("services.l4_distribution_runtime.attach_baseline", lambda out, base: out)

    # 2330 halted for 25 trading days -> misses 5 of 12 five-session windows (7 < minimum_covariance_windows 10),
    # yet because it is in account['halted_holdings'], runtime locks it instead of crashing.
    recs, policy, risk_packet = _runtime_fixture(
        halted_holding=True, long_halted=True, exposure_cap=0.50, name_cap=0.20,
        halted_weight=0.30, tradable_weight=0.25,
    )
    rows = run_l4(recs, policy, return_history=risk_packet)
    plan = rows[0]["_l4_portfolio_plan"]
    assert plan["targets"]["2330"]["locked"] is True
    assert plan["targets"]["2330"]["weight"] == pytest.approx(0.30, abs=1e-8)
    assert "2330" in plan["forbidden_buys"]
    assert len(plan["halted_holdings"]) == 1
    assert plan["halted_holdings"][0]["symbol"] == "2330"
    assert plan["halted_holdings"][0]["source"] == "halted_last_close"
    assert "2330" not in (plan.get("sealed_execution", {}).get("exit_rules") or {})


def test_l4_runtime_no_halted_holding_omits_halted_holdings_for_bit_for_bit_parity(monkeypatch):
    monkeypatch.setattr("services.l4_distribution_runtime.validate_bundle", lambda *a, **k: None)
    monkeypatch.setattr("services.l4_distribution_runtime.missing_l3_evidence", lambda *a, **k: [])
    monkeypatch.setattr("services.l4_distribution_runtime.native_features", lambda row, pred, ident: pred["features"])
    monkeypatch.setattr("services.l4_distribution_runtime.native_baseline", lambda pred, ident: pred["baseline_return_gross"])
    monkeypatch.setattr("services.l4_distribution_runtime.predict", lambda rows, model: [
        {"expected_return_gross": 0.03 + 0.005 * i} for i, _ in enumerate(rows)
    ])
    monkeypatch.setattr("services.l4_distribution_runtime.attach_baseline", lambda out, base: out)

    recs, policy, risk_packet = _runtime_fixture(halted_holding=False, halted_weight=0.15, tradable_weight=0.15)
    rows = run_l4(recs, deepcopy(policy), return_history=risk_packet)
    plan = rows[0]["_l4_portfolio_plan"]
    assert "halted_holdings" not in plan
    assert all(not t["locked"] for t in plan["targets"].values())
