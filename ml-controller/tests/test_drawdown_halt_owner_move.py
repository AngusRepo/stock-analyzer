"""Contract tests for Card #589 (Phase 2 PR-B):
Move P1 drawdownHalt owner from trading:config.circuit to trading:risk_config.portfolio.drawdownHalt.
"""
from __future__ import annotations

from copy import deepcopy
from types import SimpleNamespace
import pytest
from fastapi import HTTPException
from test_strategy_nav_runtime_approval import native_runner, source_grant  # noqa: F401  # pytest fixtures

from services.l4_policy_activation import (
    CIRCUIT_SCALES_SCHEMA,
    DRAWDOWN_HALT_MOVE_SCHEMA,
    SCHEMAS,
    circuit_scales_change_document,
    declared_risk_fields,
    drawdown_halt_move_document,
    expected_configuration,
    next_drawdown_halt_owner,
    policy_grants,
    validate_activation_chain,
)
from services.l4_release_packet import (
    POLICY_PACKET_SCHEMAS,
    prepare_policy_drawdown_halt_packet,
)
from services.paired_nav_journal import digest
from services.position_risk_owner import (
    RISK_CONFIG_DRAWDOWN_HALT_SOURCE,
    formal_position_risk,
    resolve_drawdown_halt,
)


def _sample_p1_world():
    from test_l4_policy_activation import _v2_world

    raw, merged, risk = _v2_world()
    for cfg in (raw, merged):
        cfg.setdefault("circuit", {})
        cfg["circuit"]["drawdownHalt"] = 0.15
        cfg["circuit"]["drawdownScaleStart"] = 0.03
        cfg["circuit"]["lossGuard"] = {
            "lookbackSessions": 20,
            "releaseAfterSessions": 10,
            "channel": "stopouts",
            "minimumClosedTrades": 3,
            "maximumClosedTrades": 5,
            "scale": 0.5,
            "minimumLossValue": 0,
        }
    return raw, merged, risk


def test_resolve_drawdown_halt_rules():
    # Risk only (sole Phase 3 owner)
    assert resolve_drawdown_halt({"drawdownScaleStart": 0.03}, {"drawdownHalt": 0.12}) == (
        0.12,
        RISK_CONFIG_DRAWDOWN_HALT_SOURCE,
    )
    # Trading only (former transition state) -> rejected
    with pytest.raises(ValueError, match="drawdown_halt_owner_conflict:trading_config_present"):
        resolve_drawdown_halt({"drawdownHalt": 0.15, "drawdownScaleStart": 0.03}, {})
    # Both equal -> rejected (retired field present on trading:config)
    with pytest.raises(ValueError, match="drawdown_halt_owner_conflict:trading_config_present"):
        resolve_drawdown_halt({"drawdownHalt": 0.15, "drawdownScaleStart": 0.03}, {"drawdownHalt": 0.15})
    # Trading null -> rejected
    with pytest.raises(ValueError, match="drawdown_halt_owner_conflict:trading_config_present"):
        resolve_drawdown_halt({"drawdownHalt": None, "drawdownScaleStart": 0.03}, {"drawdownHalt": 0.15})
    # Conflict -> rejected
    with pytest.raises(ValueError, match="drawdown_halt_owner_conflict:trading_config_present"):
        resolve_drawdown_halt({"drawdownHalt": 0.15}, {"drawdownHalt": 0.12})
    # Missing on both
    with pytest.raises(ValueError, match="drawdown_halt_owner_missing"):
        resolve_drawdown_halt({}, {})
    # Invalid risk_config value
    for bad in (0, 1.0, -0.05, float("nan"), True, "0.15"):
        with pytest.raises(ValueError, match="drawdown_halt_owner_invalid:risk_config"):
            resolve_drawdown_halt({}, {"drawdownHalt": bad})
    # Bounds invalid
    with pytest.raises(ValueError, match="drawdown_bounds_invalid"):
        resolve_drawdown_halt({"drawdownScaleStart": 0.15}, {"drawdownHalt": 0.15})


def test_formal_position_risk_carries_optional_drawdown_halt():
    base = {
        "position": {
            "maxPerSector": 2,
            "maxSingleNamePct": 0.25,
            "correlationThreshold": 0.7,
            "correlationWindow": 60,
            "minCorrelationOverlap": 20,
        },
    }
    assert formal_position_risk(base)["drawdownHalt"] is None
    with_halt = {**base, "portfolio": {"drawdownHalt": 0.15}}
    assert formal_position_risk(with_halt)["drawdownHalt"] == 0.15


def test_drawdown_halt_move_link_happy_path_packet_and_declared_risk_fields():
    raw, merged, risk = _sample_p1_world()
    assert DRAWDOWN_HALT_MOVE_SCHEMA in SCHEMAS
    assert "l4-policy-drawdown-halt-packet-v1" in POLICY_PACKET_SCHEMAS

    activation, next_trading, next_risk = drawdown_halt_move_document(
        merged,
        risk,
        engineering_receipt_checksum="e" * 64,
        source_reference="card-589-test",
    )
    assert activation["schema_version"] == DRAWDOWN_HALT_MOVE_SCHEMA
    assert activation["moved_value"] == 0.15
    assert activation["risk_config_added_fields"] == {"portfolio.drawdownHalt": 0.15}
    assert activation["removed_circuit_paths"] == ["drawdownHalt"]
    assert activation["previous_policy_checksum"] == activation["next_policy_checksum"]
    assert "drawdownHalt" not in next_trading["circuit"]
    assert next_risk["portfolio"]["drawdownHalt"] == 0.15
    assert declared_risk_fields(activation) == {"portfolio.drawdownHalt": 0.15}

    # Recompute check via expected_configuration
    recomputed_t, recomputed_r = expected_configuration({"trading_config": merged, "risk_config": risk}, activation)
    assert recomputed_t == next_trading
    assert recomputed_r == next_risk

    # Packet write_order & rollback_order
    pkt = prepare_policy_drawdown_halt_packet(
        raw_config=raw,
        merged_config=merged,
        risk_config=risk,
        engineering_receipt={"ok": True},
        source_reference="card-589-test",
    )
    assert pkt["schema_version"] == "l4-policy-drawdown-halt-packet-v1"
    assert pkt["write_order"] == ["trading:risk_config", "trading:config"]
    assert pkt["rollback_order"] == ["trading:config", "trading:risk_config"]
    assert "drawdownHalt" not in pkt["next_config"]["circuit"]
    assert "drawdownHalt" not in pkt["next_merged_config"]["circuit"]
    assert pkt["next_risk_config"]["portfolio"]["drawdownHalt"] == 0.15
    assert pkt["rollback_config"]["circuit"]["drawdownHalt"] == 0.15
    assert "drawdownHalt" not in pkt["rollback_risk_config"].get("portfolio", {})


def test_drawdown_halt_move_preconditions_and_half_move_rejected():
    _, merged, risk = _sample_p1_world()

    # risk_field_present when portfolio.drawdownHalt already exists
    risk_present = deepcopy(risk)
    risk_present.setdefault("portfolio", {})["drawdownHalt"] = 0.15
    with pytest.raises(ValueError, match="risk_field_present:portfolio.drawdownHalt"):
        next_drawdown_halt_owner(merged, risk_present)

    # drawdown_halt_source_invalid when missing, out-of-range, or <= drawdownScaleStart
    no_halt = deepcopy(merged)
    del no_halt["circuit"]["drawdownHalt"]
    with pytest.raises(ValueError, match="drawdown_halt_source_invalid"):
        next_drawdown_halt_owner(no_halt, risk)

    bad_bounds = deepcopy(merged)
    bad_bounds["circuit"]["drawdownScaleStart"] = 0.15
    with pytest.raises(ValueError, match="drawdown_halt_source_invalid"):
        next_drawdown_halt_owner(bad_bounds, risk)

    bad_val = deepcopy(merged)
    bad_val["circuit"]["drawdownHalt"] = 1.0
    with pytest.raises(ValueError, match="drawdown_halt_source_invalid"):
        next_drawdown_halt_owner(bad_val, risk)

    # validate_activation_chain accepts exact move, rejects half-moved states
    activation, next_trading, next_risk = drawdown_halt_move_document(
        merged,
        risk,
        engineering_receipt_checksum="e" * 64,
        source_reference="card-589-test",
    )
    before = {
        "trading_config": deepcopy(merged),
        "risk_config": deepcopy(risk),
        "native_execution_policy": {"variables": {"LIVE_EXECUTION_CLIENT_ENABLED": "0", "LIVE_EXECUTION_SUBMIT_GUARD_ENABLED": "0"}},
    }
    after_ok = {
        "trading_config": deepcopy(next_trading),
        "risk_config": deepcopy(next_risk),
        "native_execution_policy": {"variables": {"LIVE_EXECUTION_CLIENT_ENABLED": "0", "LIVE_EXECUTION_SUBMIT_GUARD_ENABLED": "0"}},
    }
    validate_activation_chain(before, after_ok, [activation])

    # Half-moved: risk added, trading:config still has circuit.drawdownHalt -> MUST fail
    after_half_1 = {
        "trading_config": deepcopy(merged),
        "risk_config": deepcopy(next_risk),
        "native_execution_policy": {"variables": {"LIVE_EXECUTION_CLIENT_ENABLED": "0", "LIVE_EXECUTION_SUBMIT_GUARD_ENABLED": "0"}},
    }
    with pytest.raises(RuntimeError, match="l4_execution_policy_activation_invalid"):
        validate_activation_chain(before, after_half_1, [activation])

    # Half-moved: trading:config removed, risk_config missing portfolio.drawdownHalt -> MUST fail
    after_half_2 = {
        "trading_config": deepcopy(next_trading),
        "risk_config": deepcopy(risk),
        "native_execution_policy": {"variables": {"LIVE_EXECUTION_CLIENT_ENABLED": "0", "LIVE_EXECUTION_SUBMIT_GUARD_ENABLED": "0"}},
    }
    with pytest.raises(RuntimeError, match="l4_execution_policy_activation_invalid"):
        validate_activation_chain(before, after_half_2, [activation])


def test_paper_runtime_approval_accepts_p1_circuit_scales_then_p2_drawdown_halt_chain(source_grant):
    from services.active8_paper_admission import validate_runtime_approval
    from test_strategy_nav_runtime_approval import CLOCK, RISK_DEFAULTS, V1_POLICY, seal
    from services.l4_policy_activation import activation_document

    admission, approval, manifest = source_grant
    prior = approval["prior_runtime_approval"]
    config = prior["configuration"]
    trading = {
        **config["trading_config"],
        "l4Distribution": deepcopy(V1_POLICY),
        "position": {"maxPctOfPortfolio": 0.25, "maxPositions": 5},
        "circuit": {
            "maxPositionPct": 0.08,
            "highVolReducedPosPct": 0.04,
            "drawdownHalt": 0.15,
            "drawdownScaleStart": 0.03,
            "lossGuard": {
                "lookbackSessions": 20,
                "releaseAfterSessions": 10,
                "channel": "stopouts",
                "minimumClosedTrades": 3,
                "maximumClosedTrades": 5,
                "scale": 0.5,
                "minimumLossValue": 0,
            },
        },
    }
    risk = {
        "system": {"killSwitch": False},
        "portfolio": {"dailyPnlLossLimitPct": -0.03},
        "position": {"maxSingleNamePct": 0.25},
        "order": {},
    }
    _, v2_trading, v2_risk = activation_document(
        trading,
        risk,
        lookback=252,
        cost_objective="entry_round_trip_v1",
        risk_defaults=RISK_DEFAULTS,
        engineering_receipt_checksum="c" * 64,
        source_reference="test-s",
    )
    config["trading_config"], config["risk_config"] = v2_trading, v2_risk
    config["native_execution_policy"]["variables"]["LIVE_EXECUTION_SUBMIT_GUARD_ENABLED"] = "0"
    seal(prior)
    manifest["prior_approval_checksum"] = prior["approval_checksum"]
    manifest["prior_configuration_checksum"] = digest(config)
    for name in ("trading_config", "risk_config"):
        approval["configuration"][name] = deepcopy(config[name])
    approval["configuration"]["native_execution_policy"]["variables"]["LIVE_EXECUTION_SUBMIT_GUARD_ENABLED"] = "0"

    act1, p1_trading = circuit_scales_change_document(
        v2_trading, engineering_receipt_checksum="d" * 64, source_reference="p1-scales"
    )
    act2, p2_trading, p2_risk = drawdown_halt_move_document(
        p1_trading, v2_risk, engineering_receipt_checksum="e" * 64, source_reference="p2-halt"
    )
    assert act1["schema_version"] == CIRCUIT_SCALES_SCHEMA
    assert act2["schema_version"] == DRAWDOWN_HALT_MOVE_SCHEMA
    manifest["policy_activations"] = [act1, act2]
    approval["approved_strategy_nav_source_change"]["release_manifest_checksum"] = digest(manifest)
    source = seal(approval)
    p1, p2 = policy_grants(
        source,
        [
            {"activation": act1, "next_merged_config": p1_trading, "next_risk_config": deepcopy(v2_risk)},
            {"activation": act2, "next_merged_config": p2_trading, "next_risk_config": p2_risk},
        ],
    )
    assert validate_runtime_approval(source, admission, now=CLOCK) == source
    assert validate_runtime_approval(p1, admission, now=CLOCK) == p1
    assert validate_runtime_approval(p2, admission, now=CLOCK) == p2
    assert p2["configuration"]["risk_config"]["portfolio"]["drawdownHalt"] == 0.15
    assert "drawdownHalt" not in p2["configuration"]["trading_config"]["circuit"]


def test_run_risk_params_prefers_risk_config_and_rejects_conflict(monkeypatch):
    from routers import optuna
    from services import kv_client, trading_config_loader
    import optuna_risk_params  # type: ignore

    # 1) risk_config alone (P2 state) -> uses risk_config value and source
    monkeypatch.setattr(
        kv_client,
        "get_json",
        lambda key, default=None, timeout=30.0, strict=False: {"portfolio": {"drawdownHalt": 0.12}},
    )
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"circuit": {"drawdownScaleStart": 0.03}},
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
        captured["drawdown_halt"] = drawdown_halt
        return {"best_params": {"risk_pct": 0.015}, "best_sharpe": 1.1, "total_trials": 5}

    monkeypatch.setattr(optuna_risk_params, "search_risk_params", _fake_search)

    resp = optuna.run_risk_params(optuna.OptunaReq(push_kv=False, dry_run=True))
    assert captured["drawdown_halt"] == 0.12
    assert resp["drawdown_halt_source"] == RISK_CONFIG_DRAWDOWN_HALT_SOURCE

    # 2) Conflict between risk_config (0.12) and trading:config (0.15) -> 409 without reading PnL
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda: SimpleNamespace(
            config={"circuit": {"drawdownHalt": 0.15, "drawdownScaleStart": 0.03}},
            contract=SimpleNamespace(degraded=False),
        ),
    )
    pnl_called = False

    def _boom_pnl(*args, **kwargs):
        nonlocal pnl_called
        pnl_called = True
        raise AssertionError("must not read PnL on conflict")

    monkeypatch.setattr(optuna, "_load_daily_pnl", _boom_pnl)
    with pytest.raises(HTTPException) as exc:
        optuna.run_risk_params(optuna.OptunaReq(push_kv=False, dry_run=True))
    assert exc.value.status_code == 409
    assert "drawdown_halt_owner_unavailable" in str(exc.value.detail)
    assert "drawdown_halt_owner_conflict" in str(exc.value.detail)
    assert pnl_called is False
