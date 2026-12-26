"""Card #926 (832-TR): Fail-closed live trial switch unit & end-to-end integration tests."""

from __future__ import annotations

import copy
import json
import logging
import sqlite3
import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = ROOT.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(REPO_ROOT / "tools" / "live") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "tools" / "live"))

from services import live_intake as intake  # noqa: E402
from services import live_intake_runner as runner  # noqa: E402
from services import live_trial as trial  # noqa: E402
from services.broker_execution_contract import sign_packet, validate_execution_packet  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402
from services.execution_gateway_live_relay import relay_execution_live_submit  # noqa: E402
from services.execution_submission_control import (  # noqa: E402
    D1SubmissionControl,
    OPEN,
    PAUSED,
    SubmissionControlConflict,
    row_sha256,
)
from services.finlab_execution_gateway import BrokerOrderRejected, LiveSubmissionBlocked  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.live_market import GatewayLiveMarket, LiveMarketUnavailable  # noqa: E402
from test_live_intake import (  # noqa: E402
    FEES,
    RISK,
    FakeBroker,
    Gateway,
    _config,
    _order,
    _repo,
    _tw,
)

TW = ZoneInfo("Asia/Taipei")
CONTROL_MIGRATION = REPO_ROOT / "worker/domain-migrations/execution/0005_live_submission_control.sql"
EXECUTION_BASELINE = REPO_ROOT / "worker/domain-migrations/execution/0001_execution_baseline.sql"
CONTROLLER_SHA = "a" * 40
GATEWAY_SHA = "d" * 40
OTHER_SHA = "b" * 40
FORMAL_RECEIPT = "c" * 64
HMAC_SECRET = "unit-test-trial-signing-secret"
START_DAY = "2027-01-15"
END_DAY = "2027-01-19"
BEFORE_START = "2027-01-14"
AFTER_END = "2027-01-20"
APPROVED_AT = "2027-01-14T20:00:00+08:00"
TRADING_CONFIG = {
    "fees": FEES,
    "position": {
        "executionQuoteMaxAgeMs": {
            "book": 2500,
            "l5Board": 5000,
            "l5OddLot": 10000,
            "signal": 60000,
        }
    },
}


def _trial_auth(**overrides: Any) -> dict[str, Any]:
    auth: dict[str, Any] = {
        "schema_version": trial.SCHEMA_VERSION,
        "start_date": START_DAY,
        "end_date": END_DAY,
        "max_single_order_twd": 5000,
        "max_cumulative_buy_twd": 10000,
        "max_concurrent_symbols": 2,
        "controller_release_sha": CONTROLLER_SHA,
        "gateway_release_sha": GATEWAY_SHA,
        "wei_approval_text": "1/15 先試單，單筆 5000、累計 10000、最多 2 檔",
        "wei_approved_at": APPROVED_AT,
    }
    auth.update(overrides)
    return auth


def _trial_env(auth: dict[str, Any] | None = None, **overrides: str) -> dict[str, str]:
    payload = _trial_auth() if auth is None else auth
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(payload, ensure_ascii=False),
        "STOCKVISION_SOURCE_SHA": CONTROLLER_SHA,
        "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET,
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.example.test",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-token",
    }
    env.update(overrides)
    return env


def _control_db(
    env: dict[str, str],
    now_ref: dict[str, datetime],
    loader=None,
    *,
    service: str | None = None,
    alert_sender=None,
):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.executescript(CONTROL_MIGRATION.read_text())

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    ctrl = D1SubmissionControl(
        query=query,
        execute=execute,
        env=env,
        now=lambda: now_ref["now"],
        trial_authorization_loader=loader,
        service=service,
        alert_sender=alert_sender,
    )
    return ctrl, conn


def _exec_repo():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.executescript(EXECUTION_BASELINE.read_text())

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        cur = conn.execute(sql, params or [])
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"success": True, "results": rows}

    return D1BrokerExecutionRepository(query_fn=query, execute_fn=execute), conn


def _seed_system_buy(
    conn: sqlite3.Connection,
    *,
    symbol: str = "2330",
    shares: int = 100,
    price: float = 100.0,
    trade_date: str = BEFORE_START,
    key: str = "seed-system-buy-0001",
    approval_scope: str = "seed-prior-scope",
) -> None:
    """Seed a filled system-owned buy intent + leg so PR #913 F5 system_sellable_shares allows selling."""
    intent_id = f"intent-{key}"
    leg_id = f"leg-{key}"
    ts = f"{trade_date}T09:30:00+08:00"
    conn.execute(
        """INSERT INTO broker_execution_intents
           (intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash,
            approval_scope, requested_shares, limit_price, intent_json, packet_json, created_at, updated_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        [
            intent_id, key, 1, trade_date, symbol, "buy", "FILLED", f"hash-{key}",
            approval_scope, int(shares), float(price), "{}", "{}", ts, ts,
        ],
    )
    conn.execute(
        """INSERT INTO broker_execution_legs
           (leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity,
            status, broker_order_id, filled_shares, created_at, updated_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        [
            leg_id, intent_id, "0:odd_lot", f"SD{abs(hash(key)) % 10000:04d}", "odd_lot",
            int(shares), int(shares), "FILLED", f"brk-{key}", int(shares), ts, ts,
        ],
    )
    conn.commit()


def _trial_order(order_id: int, side: str, shares: int, price: float, *, symbol: str = "2330",
                 day: str = START_DAY, clock: str = "10:00") -> dict[str, Any]:
    return _order(order_id, side, shares, price, symbol=symbol, day=day, hhmm=clock)


FULL_RISK = {
    "system": {"killSwitch": False},
    "order": {
        "maxSingleOrderValue": 1_000_000,
        "maxDailyBuyOrders": 10,
        "maxDailySellOrders": 10,
        "maxPriceDeviationPct": 0.07,
    },
}


def _paper_config() -> dict[str, Any]:
    return _config(mode="paper")


# ---------------------------------------------------------------------------
# 1. Default OFF & fail-closed validation of every required field
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("raw", [None, "", "0", "false", "False", "no", "off", "random"])
def test_trial_switch_defaults_off(raw):
    env = {} if raw is None else {"LIVE_TRIAL_ENABLED": raw}
    assert trial.is_trial_enabled(env) is False
    assert trial.is_trial_enabled(None) is False


def test_default_off_blocks_intake_and_sends_zero_orders():
    repo, _ = _repo()
    gw = Gateway(repo)
    broker = FakeBroker(cash=1_000_000.0)
    now = _tw(START_DAY, "10:01")
    out = intake.run_live_intake(
        paper_orders=[_trial_order(1, "buy", 100, 100.0)],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=lambda: {"status": OPEN, "authorization_kind": "trial", "last_pause_at": "1970-01-01T00:00:00+00:00"},
        market=broker,
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        env={},  # default OFF
    )
    assert out["status"] == "idle" and out["reason"] == "live_config_mode_paper"
    assert gw.calls == [] and repo.get("paper_orders:1") is None


@pytest.mark.parametrize("missing_key", sorted(trial.REQUIRED_KEYS))
def test_missing_each_required_field_is_rejected(missing_key):
    auth = _trial_auth()
    del auth[missing_key]
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_keys_invalid$"):
        trial.validate_trial_authorization(auth)


def test_extra_unknown_key_is_rejected():
    auth = {**_trial_auth(), "extra": "nope"}
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_keys_invalid$"):
        trial.validate_trial_authorization(auth)


@pytest.mark.parametrize("overrides,expected_reason", [
    ({"schema_version": "live-trial-authorization-v0"}, "trial_authorization_schema_invalid"),
    ({"start_date": "2027-1-15"}, "trial_authorization_start_date_invalid"),
    ({"start_date": "2027-02-30"}, "trial_authorization_start_date_invalid"),
    ({"end_date": "2027/01/19"}, "trial_authorization_end_date_invalid"),
    ({"start_date": "2027-01-20", "end_date": "2027-01-19"}, "trial_authorization_window_invalid"),
    ({"max_single_order_twd": 0}, "trial_authorization_max_single_order_twd_invalid"),
    ({"max_single_order_twd": -100}, "trial_authorization_max_single_order_twd_invalid"),
    ({"max_single_order_twd": True}, "trial_authorization_max_single_order_twd_invalid"),
    ({"max_single_order_twd": float("nan")}, "trial_authorization_max_single_order_twd_invalid"),
    ({"max_single_order_twd": "5000"}, "trial_authorization_max_single_order_twd_invalid"),
    ({"max_cumulative_buy_twd": 0}, "trial_authorization_max_cumulative_buy_twd_invalid"),
    ({"max_cumulative_buy_twd": -1}, "trial_authorization_max_cumulative_buy_twd_invalid"),
    ({"max_cumulative_buy_twd": False}, "trial_authorization_max_cumulative_buy_twd_invalid"),
    ({"max_cumulative_buy_twd": float("inf")}, "trial_authorization_max_cumulative_buy_twd_invalid"),
    ({"max_concurrent_symbols": 0}, "trial_authorization_max_concurrent_symbols_invalid"),
    ({"max_concurrent_symbols": -2}, "trial_authorization_max_concurrent_symbols_invalid"),
    ({"max_concurrent_symbols": True}, "trial_authorization_max_concurrent_symbols_invalid"),
    ({"max_concurrent_symbols": 2.0}, "trial_authorization_max_concurrent_symbols_invalid"),
    ({"controller_release_sha": "abc123"}, "trial_authorization_controller_release_sha_invalid"),
    ({"controller_release_sha": "A" * 40}, "trial_authorization_controller_release_sha_invalid"),
    ({"controller_release_sha": "g" * 40}, "trial_authorization_controller_release_sha_invalid"),
    ({"gateway_release_sha": "abc123"}, "trial_authorization_gateway_release_sha_invalid"),
    ({"gateway_release_sha": "D" * 40}, "trial_authorization_gateway_release_sha_invalid"),
    ({"gateway_release_sha": "z" * 40}, "trial_authorization_gateway_release_sha_invalid"),
    ({"wei_approval_text": ""}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approval_text": "   "}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approval_text": "<Wei 核准原文>"}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approval_text": "  <placeholder>"}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approved_at": "2027-01-14T20:00:00"}, "trial_authorization_wei_approved_at_invalid"),  # naive
    ({"wei_approved_at": "not-a-timestamp"}, "trial_authorization_wei_approved_at_invalid"),
])
def test_invalid_field_values_fail_closed_with_no_defaults(overrides, expected_reason):
    with pytest.raises(trial.TrialAuthorizationError, match=f"^{expected_reason}$"):
        trial.validate_trial_authorization(_trial_auth(**overrides))


def test_missing_or_corrupt_or_unreadable_authorization_fails_closed():
    now = _tw(START_DAY, "10:00").astimezone(timezone.utc)
    env_missing = {**_trial_env(), "LIVE_TRIAL_AUTHORIZATION_JSON": ""}
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_missing$"):
        trial.load_trial_authorization(env_missing, now=now)

    env_corrupt = {**_trial_env(), "LIVE_TRIAL_AUTHORIZATION_JSON": "{not-json"}
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_read_failed$"):
        trial.load_trial_authorization(env_corrupt, now=now)

    def broken_loader():
        raise OSError("secret manager timeout")

    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_read_failed$"):
        trial.load_trial_authorization(_trial_env(), loader=broken_loader, now=now)


def test_release_sha_mismatch_or_missing_blocks_orders():
    now = _tw(START_DAY, "10:00").astimezone(timezone.utc)
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_release_sha_mismatch$"):
        trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=OTHER_SHA), service="controller", now=now)
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_release_sha_mismatch$"):
        trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=""), service="controller", now=now)
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_release_sha_mismatch$"):
        trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=CONTROLLER_SHA), service="gateway", now=now)
    # Matching each service's own SHA produces the identical hash!
    _, sha_ctrl = trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=CONTROLLER_SHA), service="controller", now=now)
    _, sha_gw = trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=GATEWAY_SHA), service="gateway", now=now)
    assert sha_ctrl == sha_gw


# ---------------------------------------------------------------------------
# 2. Mutual exclusion with formal R4 receipt & R4 G7 compatibility (Rules 1 & 7)
# ---------------------------------------------------------------------------

def test_formal_receipt_and_trial_authorization_cannot_substitute_for_each_other():
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    auth = _trial_auth()
    auth_sha = trial.trial_authorization_sha256(auth)

    # 1) Trial auth SHA matching LIVE_GATE_RECEIPT_SHA256 is rejected.
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_conflicts_with_formal_receipt$"):
        trial.load_trial_authorization(_trial_env(auth, LIVE_GATE_RECEIPT_SHA256=auth_sha), now=now_ref["now"])

    # 2) Formal resume is rejected while LIVE_TRIAL_ENABLED=1.
    env_both = {
        **_trial_env(auth),
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-formal-2027-01",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2027-02-01T00:00:00+08:00",
        "LIVE_GATE_RECEIPT_SHA256": FORMAL_RECEIPT,
    }
    ctrl, _ = _control_db(env_both, now_ref)
    with pytest.raises(SubmissionControlConflict, match="live_resume_blocked_while_trial_enabled"):
        ctrl.resume(
            request_id="r-formal",
            actor="admin:wei",
            reason="formal",
            approval_scope="wei-formal-2027-01",
            approval_expires_at="2027-02-01T00:00:00+08:00",
            gate_receipt_sha256=FORMAL_RECEIPT,
        )

    # 3) Formal resume rejects trial-prefixed scope even when LIVE_TRIAL_ENABLED=0.
    env_formal_only = {
        "LIVE_TRIAL_ENABLED": "0",
        "LIVE_TRADING_APPROVAL_SCOPE": trial.trial_approval_scope(auth_sha),
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2027-02-01T00:00:00+08:00",
        "LIVE_GATE_RECEIPT_SHA256": FORMAL_RECEIPT,
    }
    ctrl_formal, _ = _control_db(env_formal_only, now_ref)
    with pytest.raises(SubmissionControlConflict, match="live_resume_trial_scope_not_allowed_for_formal"):
        ctrl_formal.resume(
            request_id="r-spoof",
            actor="admin:wei",
            reason="spoof",
            approval_scope=trial.trial_approval_scope(auth_sha),
            approval_expires_at="2027-02-01T00:00:00+08:00",
            gate_receipt_sha256=FORMAL_RECEIPT,
        )

    # 4) Formal live mode ('live') conflicts with LIVE_TRIAL_ENABLED=1 in intake.
    repo, _ = _repo()
    gw = Gateway(repo)
    out = intake.run_live_intake(
        paper_orders=[_trial_order(1, "buy", 100, 100.0)],
        live_config=_config(mode="live"),
        trading_day_confirmed=True,
        submission_state=lambda: {"status": OPEN, "authorization_kind": "formal", "last_pause_at": "1970-01-01T00:00:00+00:00"},
        market=FakeBroker(),
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=_tw(START_DAY, "10:01"),
        env=_trial_env(auth),
    )
    assert out["status"] == "blocked" and out["reason"] == "live_trial_conflicts_with_formal_mode"
    assert gw.calls == []

    # 5) Formal R4 open state cannot authorize trial intake (mode='paper').
    out_mismatch = intake.run_live_intake(
        paper_orders=[_trial_order(1, "buy", 80, 100.0)],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=lambda: {"status": OPEN, "authorization_kind": "formal", "last_pause_at": "1970-01-01T00:00:00+00:00"},
        market=FakeBroker(),
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=_tw(START_DAY, "10:01"),
        env=_trial_env(auth),
    )
    assert gw.calls == [] and out_mismatch["relayed"] == []


def test_r4_gate_g7_passes_while_live_config_stays_paper_during_trial():
    """Rule 7: trading:live_config.mode remains 'paper' during trial so frozen R4 G7 never conflicts."""
    import r4_gate_check as gate

    ev = {
        "live_config": _paper_config(),
        "account_observation": {
            "schema_version": "live-account-observation-v1",
            "account_scope": "live:sinopac:1234567",
            "sha256": "d" * 64,
        },
        "slippage_band": {"artifact_sha256": "e" * 64},
    }
    passed, details = gate.gate_config({}, ev)
    assert passed is True and details["mode_is_paper"] is True


# ---------------------------------------------------------------------------
# 3. Intake end-to-end: caps (no shrinking), expiry, sell-only, read failure, pause priority
# ---------------------------------------------------------------------------

def _run_trial_intake(
    *,
    orders: list[dict[str, Any]],
    now: datetime,
    auth: dict[str, Any] | None = None,
    env: dict[str, str] | None = None,
    broker: FakeBroker | None = None,
    repo=None,
    ctrl: D1SubmissionControl | None = None,
    loader=None,
    paper_pv: float = 2_000_000.0,
    system_sellable_shares=None,
    notify_control_unreadable=None,
    notify_trial_degraded=None,
    relay=None,
):
    auth = _trial_auth() if auth is None else auth
    env = _trial_env(auth) if env is None else env
    if repo is None:
        repo, _ = _repo()
    broker = broker or FakeBroker(cash=1_000_000.0)
    gw = Gateway(repo)
    now_ref = {"now": now.astimezone(timezone.utc)}
    if ctrl is None:
        ctrl, _ = _control_db(env, now_ref, loader=loader)
        sha = trial.trial_authorization_sha256(auth)
        ctrl.resume_trial(request_id="trial-open-1", actor="admin:wei", reason="trial", trial_authorization_sha256=sha)
    sellable_fn = (
        system_sellable_shares
        if system_sellable_shares is not None
        else (lambda symbol: int(broker.holdings.get(symbol, 0)))
    )
    out = intake.run_live_intake(
        paper_orders=orders,
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl.state,
        market=broker,
        repository=repo,
        relay=relay or gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: paper_pv,
        now=now,
        clock=lambda: now,
        system_sellable_shares=sellable_fn,
        notify_control_unreadable=notify_control_unreadable,
        notify_trial_degraded=notify_trial_degraded,
        env=env,
        trial_authorization_loader=loader,
    )
    return out, gw, repo, ctrl


def test_valid_trial_buy_within_window_and_caps_succeeds():
    # Live NAV=1,000,000, Paper PV=2,000,000 => ratio=0.5. Paper 80 shares @ 100 => Live 40 shares = 4,000 TWD <= 5,000 cap.
    out, gw, repo, _ = _run_trial_intake(
        orders=[_trial_order(1, "buy", 80, 100.0, symbol="2330")],
        now=_tw(START_DAY, "10:01"),
    )
    assert out["status"] == "ok" and out["relayed"] == ["paper_orders:1"]
    assert len(gw.calls) == 1
    assert gw.calls[0]["intent"]["requestedShares"] == 40
    assert repo.get("paper_orders:1")["status"] == "RELAYED"


def test_before_start_date_blocks_both_buy_and_sell():
    auth = _trial_auth(wei_approved_at="2027-01-13T20:00:00+08:00")
    env = _trial_env(auth)
    now = _tw(BEFORE_START, "10:01")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="pre-open",
        actor="admin:wei",
        reason="arm before start",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    # Control itself reports PAUSED before start_date.
    assert ctrl.state()["status"] == PAUSED and ctrl.state()["reason"] == "trial_authorization_not_started"
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 80, 100.0, day=BEFORE_START),
            _trial_order(2, "sell", 40, 100.0, day=BEFORE_START),
        ],
        now=now,
        auth=auth,
        broker=FakeBroker(cash=1_000_000.0, holdings={"2330": 100}),
        ctrl=ctrl,
        env=env,
    )
    assert out["status"] == "blocked" and out["reason"] == "trial_authorization_not_started"
    assert gw.calls == [] and repo.get("paper_orders:1") is None


def test_single_order_cap_exceeded_rejects_without_shrinking():
    # Paper 120 shares @ 100 => Live 60 shares = 6,000 TWD > 5,000 cap. MUST reject, NOT shrink to 50!
    out, gw, repo, _ = _run_trial_intake(
        orders=[_trial_order(1, "buy", 120, 100.0, symbol="2330")],
        now=_tw(START_DAY, "10:01"),
    )
    assert gw.calls == []
    assert out["blocked"] == ["paper_orders:1"]
    row = repo.get("paper_orders:1")
    assert row["status"] == "BLOCKED" and "trial_single_order_cap_exceeded" in row["status_reason"]


def test_cumulative_buy_cap_blocks_excess_buy_without_shrinking_and_still_allows_sell():
    # Cap: single=5000, cumulative=7000, symbols=2.
    # Order 1: buy 2330 40 live shares @ 100 = 4,000 <= 5,000 (cum=4,000 <= 7,000) -> RELAYED
    # Order 2: buy 2317 40 live shares @ 100 = 4,000 <= 5,000 (cum=8,000 > 7,000) -> BLOCKED (NOT shrunk to 30!)
    # Order 3: sell 2330 80 live shares @ 100 = 8,000 (> single cap AND cum cap!) -> RELAYED (Rule 4!)
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=7000, max_concurrent_symbols=2)
    broker = FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0})
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 80, 100.0, symbol="2330", clock="09:30"),
            _trial_order(2, "buy", 80, 100.0, symbol="2317", clock="09:35"),
            _trial_order(3, "sell", 80, 100.0, symbol="2330", clock="09:40"),
        ],
        now=_tw(START_DAY, "10:01"),
        auth=auth,
        broker=broker,
    )
    assert out["relayed"] == ["paper_orders:1", "paper_orders:3"]
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_cumulative_buy_cap_exceeded" in repo.get("paper_orders:2")["status_reason"]
    assert [c["intent"]["symbol"] for c in gw.calls] == ["2330", "2330"]
    assert [c["intent"]["side"] for c in gw.calls] == ["buy", "sell"]


def test_max_concurrent_symbols_blocks_third_symbol_but_allows_existing_symbol():
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=20000, max_concurrent_symbols=2)
    # Broker already holds 2330 and 2317 (2 symbols == cap).
    broker = FakeBroker(
        cash=980_000.0,
        holdings={"2330": 100, "2317": 100},
        marks={"2330": 100.0, "2317": 100.0},
    )
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 40, 100.0, symbol="2454", clock="09:30"),  # 3rd symbol -> BLOCKED
            _trial_order(2, "buy", 40, 100.0, symbol="2330", clock="09:35"),  # already held -> RELAYED
        ],
        now=_tw(START_DAY, "10:01"),
        auth=auth,
        broker=broker,
    )
    assert out["blocked"] == ["paper_orders:1"]
    assert "trial_max_concurrent_symbols_exceeded" in repo.get("paper_orders:1")["status_reason"]
    assert out["relayed"] == ["paper_orders:2"]
    assert len(gw.calls) == 1 and gw.calls[0]["intent"]["symbol"] == "2330"


def test_same_pass_three_distinct_buys_enforce_max_concurrent_symbols():
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=20000, max_concurrent_symbols=2)
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 40, 100.0, symbol="2330", clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:31"),
            _trial_order(3, "buy", 40, 100.0, symbol="2454", clock="09:32"),
        ],
        now=_tw(START_DAY, "10:01"),
        auth=auth,
    )
    assert out["relayed"] == ["paper_orders:1", "paper_orders:2"]
    assert out["blocked"] == ["paper_orders:3"]
    assert "trial_max_concurrent_symbols_exceeded" in repo.get("paper_orders:3")["status_reason"]
    assert len(gw.calls) == 2


def test_expired_trial_blocks_all_buys_but_allows_sells_including_large_stop_loss():
    """Rule 4: After end_date, 0 buys may be sent, while sells/stop-loss continue unrestricted by buy caps."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=10000, max_concurrent_symbols=2)
    env = _trial_env(auth)
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="open-on-start",
        actor="admin:wei",
        reason="trial start",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    # Advance clock past end_date (2027-01-20 > 2027-01-19).
    expired_now = _tw(AFTER_END, "10:01")
    now_ref["now"] = expired_now.astimezone(timezone.utc)

    assert ctrl.state()["status"] == OPEN and ctrl.state()["trial_phase"] == "expired_sell_only"
    assert ctrl.closed_reason() == "live_submission_paused:trial_authorization_expired"
    assert ctrl.closed_reason_for_side("buy") == "live_submission_paused:trial_authorization_expired"
    assert ctrl.closed_reason_for_side("sell") is None

    # Broker holds 100 shares of 2330 @ 100 = 10,000 TWD (> max_single_order_twd 5,000).
    broker = FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0})
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=START_DAY, clock="09:30"),  # historical Paper buy
            _trial_order(2, "buy", 40, 100.0, symbol="2317", day=AFTER_END, clock="09:35"),   # expired buy -> BLOCKED
            _trial_order(3, "sell", 100, 100.0, symbol="2330", day=AFTER_END, clock="09:40"),  # expired sell -> RELAYED
        ],
        now=expired_now,
        auth=auth,
        env=env,
        broker=broker,
        ctrl=ctrl,
    )
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_authorization_expired" in repo.get("paper_orders:2")["status_reason"]
    assert out["relayed"] == ["paper_orders:3"]
    assert len(gw.calls) == 1
    assert gw.calls[0]["intent"]["side"] == "sell"
    assert gw.calls[0]["intent"]["requestedShares"] == 100  # full flatten, > single-order buy cap!


def test_authorization_reread_failure_before_second_order_blocks_immediately():
    """Rule 3: Authorization is re-read before EVERY order; read failure blocks immediately."""
    auth = _trial_auth()
    fail_now = {"broken": False}

    def flaky_loader():
        if fail_now["broken"]:
            raise RuntimeError("secret read failed mid-pass")
        return auth

    env = _trial_env(auth)
    now = _tw(START_DAY, "10:01")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, loader=flaky_loader)
    ctrl.resume_trial(
        request_id="open-flaky",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    repo, _ = _repo()
    gw = Gateway(repo)

    def relay_and_break(packet, sig):
        res = gw.relay(packet, sig)
        fail_now["broken"] = True
        return res

    out = intake.run_live_intake(
        paper_orders=[
            _trial_order(1, "buy", 40, 100.0, symbol="2330", clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:31"),
        ],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl.state,
        market=FakeBroker(cash=1_000_000.0),
        repository=repo,
        relay=relay_and_break,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        env=env,
        trial_authorization_loader=flaky_loader,
    )
    assert out["relayed"] == ["paper_orders:1"]
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_authorization_read_failed" in repo.get("paper_orders:2")["status_reason"]
    assert len(gw.calls) == 1


def test_authorization_read_failure_at_pass_start_blocks_zero_buys():
    def always_fail():
        raise RuntimeError("vault unreachable")

    env = _trial_env()
    repo, _ = _repo()
    gw = Gateway(repo)
    now = _tw(START_DAY, "10:01")
    out = intake.run_live_intake(
        paper_orders=[_trial_order(1, "buy", 40, 100.0)],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=lambda: {"status": OPEN, "authorization_kind": "trial", "last_pause_at": "1970-01-01T00:00:00+00:00"},
        market=FakeBroker(),
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        env=env,
        trial_authorization_loader=always_fail,
    )
    assert out["status"] == "blocked" and out["reason"] == "trial_authorization_read_failed"
    assert gw.calls == []


def test_one_click_return_to_paper_overrides_trial_and_requires_new_authorization_to_reopen():
    """Rule 5: One-click pause has highest priority (stops buy & sell); retry with old auth fails; new auth reopens."""
    auth_v1 = _trial_auth(wei_approved_at="2027-01-14T20:00:00+08:00")
    sha_v1 = trial.trial_authorization_sha256(auth_v1)
    env = _trial_env(auth_v1)
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    ctrl, conn = _control_db(env, now_ref)

    opened = ctrl.resume_trial(request_id="t-open-1", actor="admin:wei", reason="start trial", trial_authorization_sha256=sha_v1)
    assert opened["status"] == OPEN and opened["authorization_kind"] == "trial"

    # Wei hits one-click return-to-paper at 10:00 TW.
    now_ref["now"] = _tw(START_DAY, "10:00").astimezone(timezone.utc)
    paused = ctrl.pause(request_id="t-pause-1", actor="admin:wei", reason="one-click return to paper")
    assert paused["status"] == PAUSED
    assert ctrl.state()["durable_pause"] is True
    assert ctrl.closed_reason_for_side("buy") == "live_submission_paused:paused"
    assert ctrl.closed_reason_for_side("sell") == "live_submission_paused:paused"

    # Intake sends 0 orders (both buy AND sell blocked!).
    broker = FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0})
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),  # prior Paper holding
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="10:01"),
            _trial_order(3, "sell", 50, 100.0, symbol="2330", clock="10:02"),
        ],
        now=_tw(START_DAY, "10:03"),
        auth=auth_v1,
        env=env,
        broker=broker,
        ctrl=ctrl,
    )
    assert gw.calls == [] and set(out["blocked"]) == {"paper_orders:2", "paper_orders:3"}

    # Retrying resume_trial with the SAME auth_v1 MUST FAIL!
    now_ref["now"] = _tw(START_DAY, "10:05").astimezone(timezone.utc)
    with pytest.raises(SubmissionControlConflict, match="live_trial_authorization_revoked_by_pause"):
        ctrl.resume_trial(request_id="t-reopen-old", actor="admin:wei", reason="retry old", trial_authorization_sha256=sha_v1)
    assert ctrl.state()["status"] == PAUSED

    # Even a different auth text whose wei_approved_at <= pause timestamp MUST FAIL!
    auth_stale_ts = _trial_auth(wei_approval_text="re-signed but old timestamp", wei_approved_at="2027-01-15T10:00:00+08:00")
    sha_stale = trial.trial_authorization_sha256(auth_stale_ts)
    env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(auth_stale_ts, ensure_ascii=False)
    with pytest.raises(SubmissionControlConflict, match="live_trial_authorization_revoked_by_pause"):
        ctrl.resume_trial(request_id="t-reopen-stale", actor="admin:wei", reason="stale ts", trial_authorization_sha256=sha_stale)

    # Even an out-of-band forged resume row reusing sha_v1 after pause reads as PAUSED!
    env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(auth_v1, ensure_ascii=False)
    last_row = dict(conn.execute("SELECT * FROM live_submission_control_v1 ORDER BY sequence DESC LIMIT 1").fetchone())
    forged = {
        "sequence": last_row["sequence"] + 1,
        "action": "resume",
        "request_id": "forged-reopen",
        "actor": "oob",
        "reason": "oob",
        "approval_scope": trial.trial_approval_scope(sha_v1),
        "approval_expires_at": f"{END_DAY}T23:59:59+08:00",
        "gate_receipt_sha256": sha_v1,
        "created_at": now_ref["now"].isoformat(),
        "previous_sha256": last_row["row_sha256"],
    }
    forged["row_sha256"] = row_sha256(forged)
    conn.execute(
        f"INSERT INTO live_submission_control_v1 ({','.join(forged)}) VALUES ({','.join('?' * len(forged))})",
        list(forged.values()),
    )
    assert ctrl.state()["status"] == PAUSED and ctrl.state()["reason"] == "live_trial_authorization_revoked_by_pause"

    # Now pause again and issue a BRAND-NEW authorization approved AFTER the pause -> succeeds!
    now_ref["now"] = _tw(START_DAY, "10:10").astimezone(timezone.utc)
    ctrl.pause(request_id="t-pause-2", actor="admin:wei", reason="clean pause")
    now_ref["now"] = _tw(START_DAY, "10:15").astimezone(timezone.utc)
    auth_v2 = _trial_auth(
        wei_approval_text="1/15 10:12 重新核准試單 v2",
        wei_approved_at="2027-01-15T10:12:00+08:00",
    )
    sha_v2 = trial.trial_authorization_sha256(auth_v2)
    env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(auth_v2, ensure_ascii=False)
    reopened = ctrl.resume_trial(
        request_id="t-reopen-v2",
        actor="admin:wei",
        reason="new wei auth",
        trial_authorization_sha256=sha_v2,
    )
    assert reopened["status"] == OPEN and reopened["authorization_kind"] == "trial"


def test_one_click_pause_also_overrides_expired_sell_only_mode():
    """Rule 5 beats Rule 4: pausing during post-expiry wind-down stops sells too."""
    auth = _trial_auth()
    env = _trial_env(auth)
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="open-1",
        actor="admin:wei",
        reason="start",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    now_ref["now"] = _tw(AFTER_END, "09:30").astimezone(timezone.utc)
    assert ctrl.closed_reason_for_side("sell") is None
    ctrl.pause(request_id="pause-winddown", actor="admin:wei", reason="stop all")
    assert ctrl.closed_reason_for_side("sell") == "live_submission_paused:paused"


# ---------------------------------------------------------------------------
# 4. End-to-end Market -> Relay -> Contract -> Gateway Submit + Router + Control State
# ---------------------------------------------------------------------------

def _gateway_env(tmp_path: Path, auth: dict[str, Any] | None = None, **overrides: str) -> dict[str, str]:
    cert = tmp_path / "cert.pfx"
    cert.write_text("dummy", encoding="utf-8")
    env = {
        **_trial_env(auth),
        "STOCKVISION_SOURCE_SHA": GATEWAY_SHA,
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "SHIOAJI_API_KEY": "api-key",
        "SHIOAJI_SECRET_KEY": "secret-key",
        "SHIOAJI_CERT_PASSWORD": "cert-password",
        "SHIOAJI_CERT_PATH": str(cert),
        "SHIOAJI_CERT_PERSON_ID": "A123456789",
        "SHIOAJI_ACCOUNT_ID": "unit-test-account",
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
    }
    env.update(overrides)
    return env


def _build_trial_packet(
    *,
    env: dict[str, str],
    auth: dict[str, Any],
    now: datetime,
    side: str,
    symbol: str,
    shares: int,
    price: float,
    key: str,
    degraded_sell_only_reason: str | None = None,
) -> tuple[dict[str, Any], str]:
    sha = trial.trial_authorization_sha256(auth)
    trade_date = now.astimezone(TW).date().isoformat()
    lot = "odd_lot" if shares < 1000 else "board_lot"
    qty = shares if lot == "odd_lot" else shares // 1000
    approval: dict[str, Any] = {
        "approved_by": "Wei",
        "kind": "trial",
        "scope": trial.trial_approval_scope(sha),
        "trial_authorization_sha256": sha,
    }
    if degraded_sell_only_reason is not None:
        approval["degraded_sell_only_reason"] = degraded_sell_only_reason
    else:
        approval["controller_release_sha"] = auth["controller_release_sha"]
        approval["gateway_release_sha"] = auth["gateway_release_sha"]
    packet = {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": key,
        "trade_date": trade_date,
        "generated_at": now.astimezone(timezone.utc).isoformat(),
        "expires_at": (now.astimezone(timezone.utc) + timedelta(seconds=5)).isoformat(),
        "approval": approval,
        "controls": {
            "risk_checks_passed": True,
            "kill_switch_active": False,
            "market_session_open": True,
            "trading_day_confirmed": True,
            "market_phase": "continuous",
            "broker_truth_ready": True,
        },
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1",
            "accountId": 1,
            "tradeDate": trade_date,
            "symbol": symbol,
            "side": side,
            "liveSubmitRequested": False,
            "requestedShares": shares,
            "limitPrice": price,
            "minPrice": price,
            "maxPrice": price,
            "orderLegs": [{"lotType": lot, "shares": shares, "finlabQuantity": qty, "oddLot": lot == "odd_lot"}],
        },
        "execution_snapshots": {
            lot: {
                "schema_version": "authoritative_execution_snapshot_v1",
                "status": "ready",
                "lot_type": lot,
                "selected_source": "shioaji_proxy_orderbook",
                "max_age_ms": 500,
                "age_ms": 100,
                "bid": price,
                "ask": price,
            }
        },
        "broker_truth": {
            "status": "ready",
            "observed_at": now.astimezone(timezone.utc).isoformat(),
            "exchange": "TSE",
            "reference_price": price,
            "limit_up": round(price * 1.1, 2),
            "limit_down": round(price * 0.9, 2),
            "available_cash": 100_000.0,
            "position_shares": 100,
        },
    }
    return packet, sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"])


class _FakeSubmitGateway:
    def __init__(self, control: D1SubmissionControl, held_symbols: list[str] | None = None, *, omit_held: bool = False):
        self.control = control
        self.submission_control = control
        self.held_symbols = list(held_symbols or [])
        self.omit_held = omit_held
        self.submitted: list[dict[str, Any]] = []

    def assert_live_submission_allowed(self, *, side: str | None = None, trading_date: str | None = None) -> None:
        reason = self.control.closed_reason_for_side(side, trading_date=trading_date)
        if reason is not None:
            raise LiveSubmissionBlocked(reason)

    def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "status": "ready",
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "available_cash": 100_000.0,
            "position_shares": 100,
            "account_match": True,
        }
        if not self.omit_held:
            payload["held_symbols"] = list(self.held_symbols)
        return payload

    def submit_leg(self, **kwargs: Any) -> str:
        self.assert_live_submission_allowed(side=kwargs.get("side"))
        self.submitted.append(kwargs)
        return f"broker-{len(self.submitted)}"

    def health(self) -> dict[str, Any]:
        return {"healthy": True}


def test_gateway_defense_in_depth_enforces_trial_caps_expiry_and_pause(tmp_path):
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=7000, max_concurrent_symbols=2)
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="gw-open-1",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-gw-defense-buy-1")
    gw = _FakeSubmitGateway(ctrl, held_symbols=[])

    def submit(packet, sig, *, at=now):
        return run_finlab_live_submit(
            packet=packet,
            signature=sig,
            allow_live_submit=True,
            env=env,
            repository=exec_repo,
            gateway=gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=at.astimezone(timezone.utc),
        )

    # 1) Valid buy: 40 @ 100 = 4,000 <= 5,000 -> submitted!
    p1, s1 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=40, price=100.0, key="trial-buy-00000001")
    r1 = submit(p1, s1)
    assert r1["status"] == "submitted" and len(gw.submitted) == 1

    # 2) Single-order cap exceeded: 60 @ 100 = 6,000 > 5,000 -> blocked!
    p2, s2 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2317", shares=60, price=100.0, key="trial-buy-00000002")
    r2 = submit(p2, s2)
    assert r2["status"] == "blocked" and "trial_single_order_cap_exceeded" in r2["blocked_reasons"]

    # 3) Cumulative buy cap exceeded: 4,000 + 3,500 = 7,500 > 7,000 -> blocked (before reservation)!
    p3, s3 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2317", shares=35, price=100.0, key="trial-buy-00000003")
    r3 = submit(p3, s3)
    assert r3["status"] == "blocked" and r3["reason"] == "trial_cumulative_buy_cap_exceeded"
    assert r3["blocked_before_reservation"] is True

    # 4) Concurrent symbol cap exceeded (2330 open buy + 2317 held = 2; buying 2454 => 3 > 2) -> blocked!
    gw.held_symbols = ["2330", "2317"]
    p4, s4 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2454", shares=20, price=100.0, key="trial-buy-00000004")
    r4 = submit(p4, s4)
    assert r4["status"] == "blocked" and r4["reason"] == "trial_max_concurrent_symbols_exceeded"

    # 5) Missing held_symbols fails closed!
    gw.omit_held = True
    p5, s5 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=20, price=100.0, key="trial-buy-00000005")
    r5 = submit(p5, s5)
    assert r5["status"] == "blocked" and r5["reason"] == "trial_held_symbols_unavailable"
    gw.omit_held = False

    # 6) After end_date: buy blocked, large sell (8,000 > 5,000 single cap) submitted!
    expired_now = _tw(AFTER_END, "10:00")
    now_ref["now"] = expired_now.astimezone(timezone.utc)
    p6, s6 = _build_trial_packet(env=env, auth=auth, now=expired_now, side="buy", symbol="2330", shares=10, price=100.0, key="trial-buy-00000006")
    r6 = submit(p6, s6, at=expired_now)
    assert r6["status"] == "blocked" and "trial_authorization_expired" in r6["blocked_reasons"]

    p7, s7 = _build_trial_packet(env=env, auth=auth, now=expired_now, side="sell", symbol="2330", shares=80, price=100.0, key="trial-sell-0000007")
    r7 = submit(p7, s7, at=expired_now)
    assert r7["status"] == "submitted" and len(gw.submitted) == 2

    # 7) One-click pause blocks even sells immediately!
    ctrl.pause(request_id="gw-pause-1", actor="admin:wei", reason="stop")
    p8, s8 = _build_trial_packet(env=env, auth=auth, now=expired_now, side="sell", symbol="2330", shares=20, price=100.0, key="trial-sell-0000008")
    r8 = submit(p8, s8, at=expired_now)
    assert r8["status"] == "blocked" and r8["reason"] == "live_submission_paused:paused"
    assert len(gw.submitted) == 2


def test_relay_enforces_trial_switch_sha_expiry_single_cap_and_pause():
    auth = _trial_auth(max_single_order_twd=5000)
    env = _trial_env(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="relay-open-1",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )

    posted = []

    class _Resp:
        status_code = 200

        def json(self):
            return {"status": "submitted"}

    def fake_post(url, **kw):
        posted.append((url, kw))
        return _Resp()

    # Valid buy passes relay
    p_ok, s_ok = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=40, price=100.0, key="relay-trial-000001")
    res = relay_execution_live_submit(
        packet=p_ok, signature=s_ok, allow_live_submit=True, env=env,
        identity_token_provider=lambda aud: "id-tok", post_fn=fake_post, submission_control=ctrl,
        now=now.astimezone(timezone.utc),
    )
    assert res["status"] == "submitted" and len(posted) == 1

    # Exceeding single cap blocked BEFORE POST
    p_big, s_big = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=60, price=100.0, key="relay-trial-000002")
    res_big = relay_execution_live_submit(
        packet=p_big, signature=s_big, allow_live_submit=True, env=env,
        identity_token_provider=lambda aud: "id-tok", post_fn=fake_post, submission_control=ctrl,
        now=now.astimezone(timezone.utc),
    )
    assert res_big["status"] == "blocked" and res_big["reason"] == "trial_single_order_cap_exceeded"
    assert len(posted) == 1

    # Expired buy blocked, expired sell passes relay
    expired_now = _tw(AFTER_END, "10:00")
    now_ref["now"] = expired_now.astimezone(timezone.utc)
    p_exp_buy, s_exp_buy = _build_trial_packet(env=env, auth=auth, now=expired_now, side="buy", symbol="2330", shares=10, price=100.0, key="relay-trial-000003")
    res_exp_buy = relay_execution_live_submit(
        packet=p_exp_buy, signature=s_exp_buy, allow_live_submit=True, env=env,
        identity_token_provider=lambda aud: "id-tok", post_fn=fake_post, submission_control=ctrl,
        now=expired_now.astimezone(timezone.utc),
    )
    assert res_exp_buy["status"] == "blocked" and res_exp_buy["reason"] == "trial_authorization_expired"

    p_exp_sell, s_exp_sell = _build_trial_packet(env=env, auth=auth, now=expired_now, side="sell", symbol="2330", shares=80, price=100.0, key="relay-trial-000004")
    res_exp_sell = relay_execution_live_submit(
        packet=p_exp_sell, signature=s_exp_sell, allow_live_submit=True, env=env,
        identity_token_provider=lambda aud: "id-tok", post_fn=fake_post, submission_control=ctrl,
        now=expired_now.astimezone(timezone.utc),
    )
    assert res_exp_sell["status"] == "submitted" and len(posted) == 2

    # Default OFF blocks trial packet at relay
    env_off = {**env, "LIVE_TRIAL_ENABLED": "0"}
    res_off = relay_execution_live_submit(
        packet=p_ok, signature=s_ok, allow_live_submit=True, env=env_off,
        identity_token_provider=lambda aud: "id-tok", post_fn=fake_post, submission_control=ctrl,
        now=now.astimezone(timezone.utc),
    )
    assert res_off["status"] == "blocked" and res_off["reason"] == "live_trial_disabled"


def test_gateway_live_market_builds_trial_packet_and_rejects_expired_buy(monkeypatch):
    from services import live_market as lm

    auth = _trial_auth()
    env = _trial_env(auth)
    now = _tw(START_DAY, "10:00").astimezone(timezone.utc)

    class _Resp:
        def __init__(self, payload):
            self.status_code = 200
            self._payload = payload

        def json(self):
            return self._payload

    def fake_books(packet, *, env, post_fn):
        return {
            "errors": [],
            "observations": {
                "odd_lot": {
                    "lot_type": "odd_lot", "age_ms": 100, "bid": 100.0, "ask": 100.0,
                    "source_time": now.isoformat(), "received_at": now.isoformat(),
                    "confirmed_at": now.isoformat(), "session_epoch": 7,
                }
            },
        }

    monkeypatch.setattr(lm, "revalidate_authoritative_snapshots", fake_books)

    def fake_post(url, **kw):
        return _Resp({
            "status": "ready", "observed_at": now.isoformat(), "exchange": "TSE",
            "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0,
            "available_cash": 100_000.0, "position_shares": 100,
        })

    market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=env,
        post_fn=fake_post,
        identity_token_provider=lambda aud: "id-tok",
        now=lambda: now,
    )
    intent = {
        "schemaVersion": "stockvision-order-intent-v1", "tradeDate": START_DAY,
        "symbol": "2330", "side": "buy", "requestedShares": 40, "limitPrice": 100.0,
        "maxPrice": 100.0, "orderLegs": [{"lotType": "odd_lot", "shares": 40, "finlabQuantity": 40, "oddLot": True}],
    }
    packet, sig = market.signed_packet(intent, "live-intake:paper_orders:1", START_DAY)
    assert packet["approval"]["kind"] == "trial"
    assert packet["approval"]["controller_release_sha"] == CONTROLLER_SHA
    assert packet["approval"]["gateway_release_sha"] == GATEWAY_SHA
    assert sig

    # Contract validates the trial packet cleanly on gateway with GATEWAY_SHA != CONTROLLER_SHA.
    gw_check_env = {**env, "STOCKVISION_SOURCE_SHA": GATEWAY_SHA, "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway"}
    errors = validate_execution_packet(
        packet, signature=sig, env=gw_check_env, risk_config=FULL_RISK, daily_side_order_count=0,
        live_config=_paper_config(), fees=FEES, now=now, service="gateway",
    )
    assert errors == []

    # Expired market rejects buy packet, but allows sell packet!
    expired_now = _tw(AFTER_END, "10:00").astimezone(timezone.utc)
    expired_market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=env,
        post_fn=fake_post,
        identity_token_provider=lambda aud: "id-tok",
        now=lambda: expired_now,
    )
    with pytest.raises(LiveMarketUnavailable, match="trial_authorization_expired"):
        expired_market.signed_packet(intent, "live-intake:paper_orders:2", AFTER_END)

    sell_intent = {**intent, "side": "sell", "tradeDate": AFTER_END, "minPrice": 100.0}
    sell_packet, sell_sig = expired_market.signed_packet(sell_intent, "live-intake:paper_orders:3", AFTER_END)
    assert sell_packet["approval"]["kind"] == "trial" and sell_sig


def test_router_resume_trial_and_gateway_submission_state_hide_approval_values(monkeypatch):
    import execution_gateway_app as gw_app
    from fastapi import HTTPException
    from routers import finlab as finlab_router

    auth = _trial_auth(wei_approval_text="SUPER_SECRET_APPROVAL_TEXT")
    sha = trial.trial_authorization_sha256(auth)
    env = _trial_env(auth)
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda: ctrl)

    with pytest.raises(HTTPException) as bad:
        finlab_router.resume_trial_live(b"{bad json")
    assert bad.value.status_code == 422

    opened = finlab_router.resume_trial_live(json.dumps({
        "request_id": "router-trial-1",
        "actor": "admin:wei",
        "reason": "open trial",
        "trial_authorization_sha256": sha,
    }).encode())
    assert opened["status"] == OPEN and opened["authorization_kind"] == "trial"
    assert "SUPER_SECRET_APPROVAL_TEXT" not in repr(opened)
    assert sha not in repr(opened)

    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "unit-tok")
    monkeypatch.setenv("LIVE_TRIAL_ENABLED", "1")
    monkeypatch.setenv("LIVE_TRIAL_AUTHORIZATION_JSON", env["LIVE_TRIAL_AUTHORIZATION_JSON"])
    monkeypatch.setattr(gw_app.gateway, "submission_control", ctrl)
    state_out = gw_app.submission_state(authorization="Bearer unit-tok")
    assert state_out["live_trial_enabled"] is True
    assert state_out["trial_authorization_present"] is True
    assert "SUPER_SECRET_APPROVAL_TEXT" not in repr(state_out)
    assert sha not in repr(state_out)


def test_runner_passes_trial_loader_and_env_through():
    auth = _trial_auth()
    env = _trial_env(auth)
    now = _tw(START_DAY, "10:01")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, loader=lambda: auth)
    ctrl.resume_trial(
        request_id="runner-open",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    repo, _ = _repo()
    gw = Gateway(repo)

    class _Reader:
        def orders(self):
            return [_trial_order(1, "buy", 80, 100.0)]

        def portfolio_value(self, order):
            return 2_000_000.0

    kv = {"trading:live_config": _paper_config(), "trading:config": {"fees": FEES}, "trading:risk_config": RISK}
    out = runner.run_live_intake_pass(
        allow_live_submit=True,
        now=now,
        clock=lambda: now,
        env=env,
        kv_json=kv.__getitem__,
        read_holiday=lambda k: None,
        reader=_Reader(),
        repository=repo,
        control=ctrl,
        market_factory=lambda **kw: FakeBroker(),
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        trial_authorization_loader=lambda: auth,
    )
    assert out["status"] == "ok" and out["relayed"] == ["paper_orders:1"]
    assert len(gw.calls) == 1


# ---------------------------------------------------------------------------
# 5. CR r1 F1 & Wei 12/25 AQ: Dual release SHAs & degraded sell-only with alert
# ---------------------------------------------------------------------------

def test_f1_different_controller_and_gateway_shas_both_matching_submit_cleanly(tmp_path):
    """F1: controller SHA != gateway SHA, both matching their own field -> submits cleanly end-to-end."""
    assert CONTROLLER_SHA != GATEWAY_SHA
    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    ctrl_env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    # Shared control chain DB read by both controller and gateway with their own SHAs.
    ctrl_controller, conn = _control_db(ctrl_env, now_ref, service="controller")

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    ctrl_gateway = D1SubmissionControl(
        query=query, execute=execute, env=gw_env, now=lambda: now_ref["now"], service="gateway"
    )
    sha = trial.trial_authorization_sha256(auth)
    ctrl_controller.resume_trial(request_id="f1-open", actor="admin:wei", reason="trial", trial_authorization_sha256=sha)
    assert ctrl_controller.state()["status"] == OPEN
    assert ctrl_gateway.state()["status"] == OPEN

    exec_repo, _ = _exec_repo()
    submit_gw = _FakeSubmitGateway(ctrl_gateway, held_symbols=[])
    packet, sig = _build_trial_packet(
        env=ctrl_env, auth=auth, now=now, side="buy", symbol="2330", shares=40, price=100.0, key="f1-dual-sha-000001"
    )

    class _Resp:
        def __init__(self, body):
            self.status_code = 200
            self._body = body

        def json(self):
            return self._body

    def relay_post(url, **kw):
        out = run_finlab_live_submit(
            packet=kw["json"]["packet"],
            signature=kw["headers"]["X-Execution-Signature"],
            allow_live_submit=kw["json"]["allow_live_submit"],
            env=gw_env,
            repository=exec_repo,
            gateway=submit_gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=now.astimezone(timezone.utc),
        )
        return _Resp(out)

    relayed = relay_execution_live_submit(
        packet=packet,
        signature=sig,
        allow_live_submit=True,
        env=ctrl_env,
        identity_token_provider=lambda aud: "id-tok",
        post_fn=relay_post,
        submission_control=ctrl_controller,
        now=now.astimezone(timezone.utc),
    )
    assert relayed["status"] == "submitted" and len(submit_gw.submitted) == 1


def test_f1_and_wei_1225_aq_controller_sha_mismatch_blocks_buy_allows_sell_with_alert_and_pause_stops_sell(
    tmp_path, monkeypatch
):
    """F1 + Wei 12/25 AQ: controller deploys new SHA -> 0 buys, stop-loss sell proceeds + alert; pause -> 0 sells."""
    from services import live_market as lm

    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    ctrl_env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    alerts: list[dict[str, Any]] = []
    ctrl_controller, conn = _control_db(ctrl_env, now_ref, service="controller", alert_sender=alerts.append)

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    ctrl_gateway = D1SubmissionControl(
        query=query, execute=execute, env=gw_env, now=lambda: now_ref["now"], service="gateway", alert_sender=alerts.append
    )
    sha = trial.trial_authorization_sha256(auth)
    ctrl_controller.resume_trial(request_id="f1-open-ctrl", actor="admin:wei", reason="trial", trial_authorization_sha256=sha)

    # Controller redeploys with a brand-new commit SHA (OTHER_SHA != CONTROLLER_SHA)!
    ctrl_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    # 1) Control state enters degraded_sell_only: buys blocked, sells allowed, ZERO network I/O in closed_reason_for_side (F1)!
    st = ctrl_controller.state()
    assert st["status"] == OPEN and st["trial_phase"] == "degraded_sell_only"
    assert st["reason"] == "trial_release_sha_mismatch"
    assert ctrl_controller.closed_reason_for_side("buy", trading_date=START_DAY) == "live_submission_paused:trial_release_sha_mismatch"
    assert ctrl_controller.closed_reason_for_side("sell", trading_date=START_DAY) is None
    assert len(alerts) == 0  # F1: pure check with ZERO network I/O!

    # 2) Intake blocks buy (0 buys), proceeds with stop-loss sell, and emits intake warning + post-submit alert!
    broker = FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0})
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="10:00"),
            _trial_order(3, "sell", 100, 100.0, symbol="2330", clock="10:00"),
        ],
        now=now,
        auth=auth,
        env=ctrl_env,
        broker=broker,
        ctrl=ctrl_controller,
    )
    assert out["status"] == "ok"
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_release_sha_mismatch" in repo.get("paper_orders:2")["status_reason"]
    assert out["relayed"] == ["paper_orders:3"]
    assert len(gw.calls) == 1 and gw.calls[0]["intent"]["side"] == "sell"
    assert any(w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT for w in out["warnings"])
    assert len(alerts) == 1
    assert "trial_release_sha_mismatch" in alerts[0]["embeds"][0]["description"]

    # 3) GatewayLiveMarket + Relay + Gateway Submit end-to-end with controller SHA mismatch!
    def fake_books(packet, *, env, post_fn):
        return {
            "errors": [],
            "observations": {
                "odd_lot": {
                    "lot_type": "odd_lot", "age_ms": 100, "bid": 100.0, "ask": 100.0,
                    "source_time": now.astimezone(timezone.utc).isoformat(),
                    "received_at": now.astimezone(timezone.utc).isoformat(),
                    "confirmed_at": now.astimezone(timezone.utc).isoformat(),
                    "session_epoch": 7,
                }
            },
        }

    monkeypatch.setattr(lm, "revalidate_authoritative_snapshots", fake_books)

    class _Resp:
        def __init__(self, body):
            self.status_code = 200
            self._body = body

        def json(self):
            return self._body

    def fake_truth_post(url, **kw):
        return _Resp({
            "status": "ready", "observed_at": now.astimezone(timezone.utc).isoformat(),
            "exchange": "TSE", "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0,
            "available_cash": 100_000.0, "position_shares": 100,
        })

    market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=ctrl_env,
        post_fn=fake_truth_post,
        identity_token_provider=lambda aud: "id-tok",
        now=lambda: now.astimezone(timezone.utc),
        submission_state=ctrl_controller.active_trial_binding,
    )
    buy_intent = {
        "schemaVersion": "stockvision-order-intent-v1", "tradeDate": START_DAY,
        "symbol": "2317", "side": "buy", "requestedShares": 40, "limitPrice": 100.0,
        "maxPrice": 100.0, "orderLegs": [{"lotType": "odd_lot", "shares": 40, "finlabQuantity": 40, "oddLot": True}],
    }
    with pytest.raises(LiveMarketUnavailable, match="trial_release_sha_mismatch"):
        market.signed_packet(buy_intent, "live-intake:paper_orders:buy-blocked", START_DAY)

    sell_intent = {
        "schemaVersion": "stockvision-order-intent-v1", "tradeDate": START_DAY,
        "symbol": "2330", "side": "sell", "requestedShares": 80, "limitPrice": 100.0,
        "minPrice": 100.0, "orderLegs": [{"lotType": "odd_lot", "shares": 80, "finlabQuantity": 80, "oddLot": True}],
    }
    sell_packet, sell_sig = market.signed_packet(sell_intent, "live-intake:paper_orders:sell-degraded", START_DAY)
    assert sell_packet["approval"]["degraded_sell_only_reason"] == "trial_release_sha_mismatch"

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-f1-ctrl-buy-1")
    submit_gw = _FakeSubmitGateway(ctrl_gateway, held_symbols=["2330"])

    def relay_to_gw(url, **kw):
        res = run_finlab_live_submit(
            packet=kw["json"]["packet"],
            signature=kw["headers"]["X-Execution-Signature"],
            allow_live_submit=kw["json"]["allow_live_submit"],
            env=gw_env,
            repository=exec_repo,
            gateway=submit_gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=now.astimezone(timezone.utc),
        )
        return _Resp(res)

    relayed_sell = relay_execution_live_submit(
        packet=sell_packet,
        signature=sell_sig,
        allow_live_submit=True,
        env=ctrl_env,
        identity_token_provider=lambda aud: "id-tok",
        post_fn=relay_to_gw,
        submission_control=ctrl_controller,
        now=now.astimezone(timezone.utc),
    )
    assert relayed_sell["status"] == "submitted"
    assert relayed_sell["trial_degraded_alert"] == "trial_release_sha_mismatch"
    assert len(submit_gw.submitted) == 1

    # 4) Once Wei hits one-click pause -> sells are 0 too!
    ctrl_controller.pause(request_id="f1-pause-all", actor="admin:wei", reason="stop all")
    assert ctrl_controller.closed_reason_for_side("sell", trading_date=START_DAY) == "live_submission_paused:paused"
    blocked_after_pause = relay_execution_live_submit(
        packet=sell_packet,
        signature=sell_sig,
        allow_live_submit=True,
        env=ctrl_env,
        identity_token_provider=lambda aud: "id-tok",
        post_fn=relay_to_gw,
        submission_control=ctrl_controller,
        now=now.astimezone(timezone.utc),
    )
    assert blocked_after_pause["status"] == "blocked"
    assert len(submit_gw.submitted) == 1


def test_f1_gateway_sha_mismatch_blocks_buy_allows_sell_with_alert_and_pause_stops_sell(tmp_path):
    """F1 + Wei 12/25 AQ on gateway side: gateway SHA changed -> 0 buys, sell proceeds + alert; pause -> 0 sells."""
    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    alerts: list[dict[str, Any]] = []
    ctrl_gw, _ = _control_db(gw_env, now_ref, service="gateway", alert_sender=alerts.append)
    ctrl_gw.resume_trial(
        request_id="f1-gw-open",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )

    # Gateway deploys new SHA (OTHER_SHA != GATEWAY_SHA).
    gw_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA
    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-f1-gw-buy-1")
    submit_gw = _FakeSubmitGateway(ctrl_gw, held_symbols=["2330"])

    # Buy packet is blocked at gateway (0 buys)!
    p_buy, s_buy = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="buy", symbol="2317", shares=40, price=100.0, key="f1-gw-buy-00000001"
    )
    res_buy = run_finlab_live_submit(
        packet=p_buy, signature=s_buy, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now.astimezone(timezone.utc),
    )
    assert res_buy["status"] == "blocked" and "trial_release_sha_mismatch" in res_buy["blocked_reasons"]
    assert len(submit_gw.submitted) == 0

    # Sell packet proceeds at gateway + emits alert!
    p_sell, s_sell = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="sell", symbol="2330", shares=80, price=100.0, key="f1-gw-sell-0000001"
    )
    res_sell = run_finlab_live_submit(
        packet=p_sell, signature=s_sell, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now.astimezone(timezone.utc),
    )
    assert res_sell["status"] == "submitted"
    assert res_sell["trial_degraded_alert"] == "trial_release_sha_mismatch"
    assert len(submit_gw.submitted) == 1
    assert len(alerts) == 1

    # Pause stops sells immediately (0 sells)!
    ctrl_gw.pause(request_id="f1-gw-pause", actor="admin:wei", reason="stop")
    p_sell2, s_sell2 = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="sell", symbol="2330", shares=20, price=100.0, key="f1-gw-sell-0000002"
    )
    res_sell2 = run_finlab_live_submit(
        packet=p_sell2, signature=s_sell2, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now.astimezone(timezone.utc),
    )
    assert res_sell2["status"] == "blocked"
    assert len(submit_gw.submitted) == 1


def test_wei_1225_aq_unreadable_auth_allows_sell_with_alert_while_unreadable_control_blocks_both(tmp_path):
    """Wei 12/25 AQ: unreadable auth (control readable & unpaused) -> 0 buys, sell + alert; unreadable control -> 0 both + alert."""
    auth = _trial_auth()
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    alerts: list[dict[str, Any]] = []
    broken_flag = {"fail": False}

    def flaky_auth():
        if broken_flag["fail"]:
            raise OSError("secret manager unreachable")
        return auth

    ctrl_gw, conn = _control_db(gw_env, now_ref, loader=flaky_auth, service="gateway", alert_sender=alerts.append)
    ctrl_gw.resume_trial(
        request_id="aq-open-1",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    # Authorization becomes unreadable!
    broken_flag["fail"] = True
    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-aq-unreadable-buy-1")
    submit_gw = _FakeSubmitGateway(ctrl_gw, held_symbols=["2330"])

    # Buy blocked!
    p_buy, s_buy = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="buy", symbol="2317", shares=40, price=100.0, key="aq-unreadable-buy1"
    )
    res_buy = run_finlab_live_submit(
        packet=p_buy, signature=s_buy, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []},
        now=now.astimezone(timezone.utc), trial_authorization_loader=flaky_auth,
    )
    assert res_buy["status"] == "blocked" and "trial_authorization_read_failed" in res_buy["blocked_reasons"]

    # Sell proceeds + alert!
    p_sell, s_sell = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="sell", symbol="2330", shares=50, price=100.0, key="aq-unreadable-sel1",
        degraded_sell_only_reason="trial_authorization_read_failed",
    )
    res_sell = run_finlab_live_submit(
        packet=p_sell, signature=s_sell, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []},
        now=now.astimezone(timezone.utc), trial_authorization_loader=flaky_auth,
    )
    assert res_sell["status"] == "submitted" and res_sell["trial_degraded_alert"] == "trial_authorization_read_failed"
    assert len(submit_gw.submitted) == 1
    assert len(alerts) == 1

    # Now control DB itself becomes unreadable -> BOTH buy and sell stop + unreadable control alert!
    unreadable_alerts: list[dict[str, Any]] = []

    def broken_query(sql, params, timeout):
        raise RuntimeError("d1 unavailable")

    def broken_exec(sql, params, timeout):
        raise RuntimeError("d1 unavailable")

    broken_ctrl = D1SubmissionControl(
        query=broken_query, execute=broken_exec, env=gw_env, now=lambda: now_ref["now"],
        trial_authorization_loader=flaky_auth, service="gateway", alert_sender=unreadable_alerts.append,
    )
    assert broken_ctrl.closed_reason_for_side("sell", trading_date=START_DAY) == "live_submission_paused:live_submission_control_unavailable"
    assert broken_ctrl.notify_blocked_if_unreadable(
        "live_submission_paused:live_submission_control_unavailable", side="sell", trading_date=START_DAY
    ) is True
    assert len(unreadable_alerts) == 1
    submit_gw_broken = _FakeSubmitGateway(broken_ctrl, held_symbols=["2330"])
    p_sell2, s_sell2 = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="sell", symbol="2330", shares=20, price=100.0, key="aq-unreadable-sel2",
        degraded_sell_only_reason="trial_authorization_read_failed",
    )
    res_sell2 = run_finlab_live_submit(
        packet=p_sell2, signature=s_sell2, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw_broken, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []},
        now=now.astimezone(timezone.utc), trial_authorization_loader=flaky_auth,
    )
    assert res_sell2["status"] == "blocked" and len(submit_gw_broken.submitted) == 0


# ---------------------------------------------------------------------------
# 6. CR r1 F2: Reject future wei_approved_at (2099 & wrong Z timezone)
# ---------------------------------------------------------------------------

def test_f2_future_wei_approved_at_2099_rejected_at_resume_and_before_order(tmp_path):
    """F2 repro 1: 2099 wei_approved_at is rejected at resume_trial AND before every order submission."""
    auth_2099 = _trial_auth(wei_approved_at="2099-01-01T00:00:00+08:00")
    sha_2099 = trial.trial_authorization_sha256(auth_2099)
    ctrl_env = _trial_env(auth_2099)
    gw_env = _gateway_env(tmp_path, auth_2099)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    ctrl, _ = _control_db(ctrl_env, now_ref)
    with pytest.raises(SubmissionControlConflict, match="^trial_authorization_wei_approved_at_future$"):
        ctrl.resume_trial(request_id="f2-2099", actor="admin:wei", reason="future", trial_authorization_sha256=sha_2099)

    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_wei_approved_at_future$"):
        trial.load_trial_authorization(ctrl_env, now=now_ref["now"])

    # Before order submission at relay & gateway contract/submit -> rejected!
    packet, sig = _build_trial_packet(
        env=gw_env, auth=auth_2099, now=now, side="buy", symbol="2330", shares=40, price=100.0, key="f2-2099-order-0001"
    )
    relayed = relay_execution_live_submit(
        packet=packet, signature=sig, allow_live_submit=True, env=ctrl_env,
        identity_token_provider=lambda aud: "id-tok", submission_control=ctrl, now=now_ref["now"],
    )
    assert relayed["status"] == "blocked" and relayed["reason"] == "trial_authorization_wei_approved_at_future"

    exec_repo, _ = _exec_repo()
    gw_ctrl, _ = _control_db(gw_env, now_ref, service="gateway")
    submit_gw = _FakeSubmitGateway(gw_ctrl, held_symbols=[])
    submitted = run_finlab_live_submit(
        packet=packet, signature=sig, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now_ref["now"],
    )
    assert submitted["status"] == "blocked" and "trial_authorization_wei_approved_at_future" in submitted["blocked_reasons"]
    assert len(submit_gw.submitted) == 0


def test_f2_wrong_z_timezone_future_wei_approved_at_rejected_after_pause_and_before_order():
    """F2 repro 2: Wei approves 09:30 TW but mistypes Z (= 17:30 TW). Pause at 10:00 TW -> 10:05 TW resume & order rejected."""
    auth_bad_tz = _trial_auth(wei_approved_at=f"{START_DAY}T09:30:00Z")  # 17:30+08:00, future at 10:05+08:00!
    sha_bad_tz = trial.trial_authorization_sha256(auth_bad_tz)
    env = _trial_env(auth_bad_tz)
    now_ref = {"now": _tw(START_DAY, "10:00").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.pause(request_id="f2-pause", actor="admin:wei", reason="stop at 10:00")

    now_ref["now"] = _tw(START_DAY, "10:05").astimezone(timezone.utc)
    with pytest.raises(SubmissionControlConflict, match="^trial_authorization_wei_approved_at_future$"):
        ctrl.resume_trial(request_id="f2-reopen-z", actor="admin:wei", reason="reopen", trial_authorization_sha256=sha_bad_tz)

    # Also rejected before order submission in intake!
    out, gw, _, _ = _run_trial_intake(
        orders=[_trial_order(1, "buy", 40, 100.0, symbol="2330", clock="10:05")],
        now=_tw(START_DAY, "10:05"),
        auth=auth_bad_tz,
        env=env,
        ctrl=ctrl,
    )
    assert out["status"] == "blocked" and out["reason"] == "trial_authorization_wei_approved_at_future"
    assert gw.calls == []


# ---------------------------------------------------------------------------
# 7. CR r1 F3: Cancel-failed / broker-submitted orders stay in cumulative buy & symbol caps
# ---------------------------------------------------------------------------

def test_f3_cancel_failed_partially_filled_order_still_counts_in_gateway_buy_cap_and_symbols(tmp_path):
    """F3 repro: cap 5,000 -> buy 5,000 -> partial fill 30 -> cancel-failed marks REJECTED -> 2nd 5,000 buy BLOCKED."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=5000, max_concurrent_symbols=1)
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    sha = trial.trial_authorization_sha256(auth)
    ctrl.resume_trial(request_id="f3-open", actor="admin:wei", reason="trial", trial_authorization_sha256=sha)

    exec_repo, _ = _exec_repo()
    submit_gw = _FakeSubmitGateway(ctrl, held_symbols=[])

    # 1) First buy: 50 shares @ 100 = 5,000 -> submitted & acknowledged with broker_order_id="broker-1".
    p1, s1 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=50, price=100.0, key="f3-buy-00000000001")
    r1 = run_finlab_live_submit(
        packet=p1, signature=s1, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now_ref["now"],
    )
    assert r1["status"] == "submitted" and len(submit_gw.submitted) == 1

    # 2) Partial fill 30 shares, then cancel-failed callback (success=False) -> leg & intent become REJECTED!
    exec_repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "broker-1", "event_id": "deal-1", "filled_shares": 30, "price": 100.0},
        source="shioaji_deal_callback",
    )
    exec_repo.record_broker_event(
        "ORDER_CALLBACK",
        {"broker_order_id": "broker-1", "event_id": "cancel-fail-1", "operation": "Cancel", "success": False, "status": "Failed"},
        source="shioaji_order_callback",
    )
    intent_row = exec_repo.find_intent("f3-buy-00000000001")
    assert intent_row["status"] == "REJECTED"

    # 3) F3: MUST still count full 5,000 notional and symbol "2330"!
    scope = trial.trial_approval_scope(sha)
    assert exec_repo.scope_buy_notional(scope, start_date=START_DAY) == 5000.0
    assert exec_repo.open_buy_symbols(START_DAY) == ["2330"]

    # 4) Second 5,000 buy MUST be blocked at gateway!
    p2, s2 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2317", shares=50, price=100.0, key="f3-buy-00000000002")
    r2 = run_finlab_live_submit(
        packet=p2, signature=s2, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now_ref["now"],
    )
    assert r2["status"] == "blocked" and r2["reason"] == "trial_cumulative_buy_cap_exceeded"
    assert len(submit_gw.submitted) == 1

    # 5) Contrast: a pre-broker rejected buy (no broker_order_id, 0 filled_shares) is excluded!
    exec_repo2, _ = _exec_repo()
    res_pre = exec_repo2.reserve_intent(p2)
    leg_pre = exec_repo2.claim_leg(res_pre["intent_id"], "0:odd_lot")
    exec_repo2.mark_submit_rejected(leg_pre["leg_id"], "pre_broker_reject", {"intent_id": res_pre["intent_id"]})
    assert exec_repo2.scope_buy_notional(scope, start_date=START_DAY) == 0.0
    assert exec_repo2.open_buy_symbols(START_DAY) == []


def test_f3_intake_reconcile_treats_cancel_failed_rejected_with_broker_order_id_as_relayed():
    """F3 intake half: UNKNOWN buy whose gateway leg is REJECTED with broker_order_id/filled_shares settles RELAYED."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=5000, max_concurrent_symbols=2)
    env = _trial_env(auth)
    repo, _ = _repo()
    now = _tw(START_DAY, "10:05")
    expired = (now - timedelta(seconds=30)).astimezone(timezone.utc).isoformat()
    conv = {"schema_version": intake.SCHEMA_VERSION, "limit_price": 100.0, "inputs": {"paper_price": 100.0}}
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": START_DAY, "symbol": "2330", "side": "buy",
        "paper_shares": 100, "live_shares": 50, "idempotency_key": "live-intake:paper_orders:1",
        "conversion_json": json.dumps(conv), "conversion_sha256": "e" * 64,
        "status": "UNKNOWN",
        "status_reason": json.dumps({"reason": "relay_in_flight", "packet_expires_at": expired, "shares": 50, "limit_price": 100.0}),
        "sent_on": START_DAY,
    })

    def status_fn(key):
        return {
            "status": "ok",
            "legs": [{"status": "REJECTED", "broker_order_id": "broker-1", "filled_shares": 30}],
        }

    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="f3-intake-open", actor="admin:wei", reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    gw = Gateway(repo)
    out = intake.run_live_intake(
        paper_orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", clock="09:30"),
            _trial_order(2, "buy", 80, 100.0, symbol="2317", clock="10:01"),
        ],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl.state,
        market=FakeBroker(cash=1_000_000.0),
        repository=repo,
        relay=gw.relay,
        status=status_fn,
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        env=env,
    )
    assert repo.get("paper_orders:1")["status"] == "RELAYED"
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_cumulative_buy_cap_exceeded" in repo.get("paper_orders:2")["status_reason"]
    assert gw.calls == []


# ---------------------------------------------------------------------------
# 8. CR r1 F4: Trial hash cannot be used as formal LIVE_GATE_RECEIPT_SHA256 even when switch is OFF
# ---------------------------------------------------------------------------

def test_f4_formal_resume_and_state_reject_trial_auth_hash_when_trial_switch_is_off():
    """F4: LIVE_TRIAL_ENABLED=0 + LIVE_GATE_RECEIPT_SHA256 == trial_sha -> rejected by resume() & _resume_invalid_reason()."""
    auth = _trial_auth()
    trial_sha = trial.trial_authorization_sha256(auth)
    now_ref = {"now": _tw(START_DAY, "10:00").astimezone(timezone.utc)}

    # Case 1: Trial switch OFF, LIVE_TRIAL_AUTHORIZATION_JSON present in env, formal receipt == trial_sha.
    env_case1 = {
        "LIVE_TRIAL_ENABLED": "0",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth, ensure_ascii=False),
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-formal-2027-01",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2027-02-01T00:00:00+08:00",
        "LIVE_GATE_RECEIPT_SHA256": trial_sha,
    }
    ctrl1, conn1 = _control_db(env_case1, now_ref)
    with pytest.raises(SubmissionControlConflict, match="^live_formal_receipt_conflicts_with_trial_authorization$"):
        ctrl1.resume(
            request_id="f4-formal-1",
            actor="admin:wei",
            reason="try using trial hash as formal",
            approval_scope="wei-formal-2027-01",
            approval_expires_at="2027-02-01T00:00:00+08:00",
            gate_receipt_sha256=trial_sha,
        )
    # Out-of-band formal resume row with trial_sha also reads PAUSED!
    last1 = dict(conn1.execute("SELECT * FROM live_submission_control_v1 ORDER BY sequence DESC LIMIT 1").fetchone())
    forged1 = {
        "sequence": last1["sequence"] + 1, "action": "resume", "request_id": "forged-f4-1",
        "actor": "oob", "reason": "oob", "approval_scope": "wei-formal-2027-01",
        "approval_expires_at": "2027-02-01T00:00:00+08:00", "gate_receipt_sha256": trial_sha,
        "created_at": now_ref["now"].isoformat(), "previous_sha256": last1["row_sha256"],
    }
    forged1["row_sha256"] = row_sha256(forged1)
    conn1.execute(
        f"INSERT INTO live_submission_control_v1 ({','.join(forged1)}) VALUES ({','.join('?' * len(forged1))})",
        list(forged1.values()),
    )
    assert ctrl1.state()["status"] == PAUSED
    assert ctrl1.state()["reason"] == "live_formal_receipt_conflicts_with_trial_authorization"

    # Case 2: Trial was opened & paused; later LIVE_TRIAL_AUTHORIZATION_JSON is REMOVED and switch is OFF;
    # formal resume STILL rejects trial_sha because it appeared in the control chain's trial history!
    env_case2 = _trial_env(auth)
    ctrl2, conn2 = _control_db(env_case2, now_ref)
    ctrl2.resume_trial(request_id="f4-trial-open", actor="admin:wei", reason="trial", trial_authorization_sha256=trial_sha)
    now_ref["now"] = _tw(START_DAY, "10:05").astimezone(timezone.utc)
    ctrl2.pause(request_id="f4-trial-pause", actor="admin:wei", reason="stop trial")

    env_case2.clear()
    env_case2.update({
        "LIVE_TRIAL_ENABLED": "0",
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-formal-2027-01",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2027-02-01T00:00:00+08:00",
        "LIVE_GATE_RECEIPT_SHA256": trial_sha,
    })
    with pytest.raises(SubmissionControlConflict, match="^live_formal_receipt_conflicts_with_trial_authorization$"):
        ctrl2.resume(
            request_id="f4-formal-history",
            actor="admin:wei",
            reason="reuse historical trial hash",
            approval_scope="wei-formal-2027-01",
            approval_expires_at="2027-02-01T00:00:00+08:00",
            gate_receipt_sha256=trial_sha,
        )
    last2 = dict(conn2.execute("SELECT * FROM live_submission_control_v1 ORDER BY sequence DESC LIMIT 1").fetchone())
    forged2 = {
        "sequence": last2["sequence"] + 1, "action": "resume", "request_id": "forged-f4-2",
        "actor": "oob", "reason": "oob", "approval_scope": "wei-formal-2027-01",
        "approval_expires_at": "2027-02-01T00:00:00+08:00", "gate_receipt_sha256": trial_sha,
        "created_at": now_ref["now"].isoformat(), "previous_sha256": last2["row_sha256"],
    }
    forged2["row_sha256"] = row_sha256(forged2)
    conn2.execute(
        f"INSERT INTO live_submission_control_v1 ({','.join(forged2)}) VALUES ({','.join('?' * len(forged2))})",
        list(forged2.values()),
    )
    assert ctrl2.state()["status"] == PAUSED
    assert ctrl2.state()["reason"] == "live_formal_receipt_conflicts_with_trial_authorization"


# ---------------------------------------------------------------------------
# 9. CR r1 F5: All 7 mutation-killing tests (read failure, open buys, CANCELLED/UNKNOWN, lock window, revoked hash, concurrency)
# ---------------------------------------------------------------------------

def test_f5_1_gateway_unreadable_cumulative_buy_blocks_order(tmp_path):
    """F5-1: Gateway repo.scope_buy_notional read failure MUST fail closed (never treat as 0)."""
    auth = _trial_auth()
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="f5-1", actor="admin:wei", reason="t", trial_authorization_sha256=trial.trial_authorization_sha256(auth))
    exec_repo, _ = _exec_repo()

    def broken_scope_buy(*args, **kwargs):
        raise RuntimeError("d1 read timeout")

    exec_repo.scope_buy_notional = broken_scope_buy  # type: ignore[method-assign]
    submit_gw = _FakeSubmitGateway(ctrl, held_symbols=[])
    p, s = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=20, price=100.0, key="f5-1-unreadable-01")
    res = run_finlab_live_submit(
        packet=p, signature=s, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
    )
    assert res["status"] == "blocked" and res["reason"] == "trial_cumulative_buy_unreadable"
    assert len(submit_gw.submitted) == 0


def test_f5_2_gateway_symbol_cap_counts_todays_in_flight_open_buy_symbols(tmp_path):
    """F5-2: Even when broker held_symbols=[], today's in-flight buy intents count toward max_concurrent_symbols."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=20000, max_concurrent_symbols=2)
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="f5-2", actor="admin:wei", reason="t", trial_authorization_sha256=trial.trial_authorization_sha256(auth))
    exec_repo, _ = _exec_repo()
    # Broker reports NO positions yet (buys are still open/in-flight).
    submit_gw = _FakeSubmitGateway(ctrl, held_symbols=[])

    for idx, sym in enumerate(("2330", "2317"), start=1):
        p, s = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol=sym, shares=20, price=100.0, key=f"f5-2-open-buy-000{idx}")
        r = run_finlab_live_submit(
            packet=p, signature=s, allow_live_submit=True, env=env, repository=exec_repo,
            gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
            fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
        )
        assert r["status"] == "submitted"

    p3, s3 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2454", shares=20, price=100.0, key="f5-2-open-buy-0003")
    r3 = run_finlab_live_submit(
        packet=p3, signature=s3, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
    )
    assert r3["status"] == "blocked" and r3["reason"] == "trial_max_concurrent_symbols_exceeded"
    assert len(submit_gw.submitted) == 2


def test_f5_3_gateway_cumulative_buy_counts_cancelled_and_unknown_intents(tmp_path):
    """F5-3: Gateway cumulative buy cap MUST count CANCELLED and UNKNOWN buy intents at full requested notional."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=7000, max_concurrent_symbols=3)
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="f5-3", actor="admin:wei", reason="t", trial_authorization_sha256=trial.trial_authorization_sha256(auth))
    exec_repo, _ = _exec_repo()
    submit_gw = _FakeSubmitGateway(ctrl, held_symbols=[])

    # Buy 1: 3,000 -> CANCELLED
    p1, s1 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=30, price=100.0, key="f5-3-cancelled-001")
    r1 = run_finlab_live_submit(
        packet=p1, signature=s1, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
    )
    assert r1["status"] == "submitted"
    exec_repo.record_broker_event(
        "ORDER_CALLBACK",
        {"broker_order_id": "broker-1", "event_id": "cancel-1", "status": "Cancelled", "success": True},
        source="shioaji_order_callback",
    )
    assert exec_repo.find_intent("f5-3-cancelled-001")["status"] == "CANCELLED"

    # Buy 2: 3,000 -> UNKNOWN (simulate submit exception)
    p2, _ = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2317", shares=30, price=100.0, key="f5-3-unknown-00002")
    res2 = exec_repo.reserve_intent(p2)
    leg2 = exec_repo.claim_leg(res2["intent_id"], "0:odd_lot")
    exec_repo.mark_submit_unknown(leg2["leg_id"], "TimeoutError:socket", {"intent_id": res2["intent_id"]})
    assert exec_repo.find_intent("f5-3-unknown-00002")["status"] == "UNKNOWN"

    # Buy 3: 2,000 -> 3,000 + 3,000 + 2,000 = 8,000 > 7,000 -> MUST BE BLOCKED!
    p3, s3 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2454", shares=20, price=100.0, key="f5-3-exceed-000003")
    r3 = run_finlab_live_submit(
        packet=p3, signature=s3, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
    )
    assert r3["status"] == "blocked" and r3["reason"] == "trial_cumulative_buy_cap_exceeded"
    assert len(submit_gw.submitted) == 1


def test_f5_4_intake_cumulative_buy_counts_unknown_buy_rows():
    """F5-4: Intake cumulative buy cap MUST count UNKNOWN buy rows."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=7000, max_concurrent_symbols=3)
    env = _trial_env(auth)
    repo, _ = _repo()
    now = _tw(START_DAY, "10:05")
    not_expired = (now + timedelta(seconds=60)).astimezone(timezone.utc).isoformat()
    conv = {"schema_version": intake.SCHEMA_VERSION, "limit_price": 100.0, "inputs": {"paper_price": 100.0}}
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": START_DAY, "symbol": "2330", "side": "buy",
        "paper_shares": 80, "live_shares": 40, "idempotency_key": "live-intake:paper_orders:1",
        "conversion_json": json.dumps(conv), "conversion_sha256": "f" * 64,
        "status": "UNKNOWN",
        "status_reason": json.dumps({"reason": "relay_in_flight", "packet_expires_at": not_expired, "shares": 40, "limit_price": 100.0}),
        "sent_on": START_DAY,
    })
    out, gw, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 80, 100.0, symbol="2330", clock="09:30"),
            _trial_order(2, "buy", 80, 100.0, symbol="2317", clock="10:01"),  # 40 live @ 100 = 4,000; 4,000 + 4,000 = 8,000 > 7,000
        ],
        now=now,
        auth=auth,
        env=env,
        repo=repo,
    )
    assert out["blocked"] == ["paper_orders:2"]
    assert "trial_cumulative_buy_cap_exceeded" in repo.get("paper_orders:2")["status_reason"]
    assert gw.calls == []


def test_f5_5_gateway_rechecks_trial_window_inside_submit_lock(tmp_path):
    """F5-5: If trial expires between validate_execution_packet and entering _SUBMIT_LOCK, lock re-check blocks buy."""
    auth = _trial_auth(start_date=START_DAY, end_date=END_DAY)
    env = _gateway_env(tmp_path, auth)
    before_expiry = _tw(END_DAY, "13:29").astimezone(timezone.utc)
    after_expiry = _tw(AFTER_END, "09:01").astimezone(timezone.utc)
    now_ref = {"now": before_expiry}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="f5-5", actor="admin:wei", reason="t", trial_authorization_sha256=trial.trial_authorization_sha256(auth))
    exec_repo, _ = _exec_repo()

    class _ClockAdvancingGateway(_FakeSubmitGateway):
        def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
            # Advance clock past end_date right before entering _SUBMIT_LOCK!
            now_ref["now"] = after_expiry
            return super().revalidate_broker_truth(symbol=symbol)

    submit_gw = _ClockAdvancingGateway(ctrl, held_symbols=[])
    p, s = _build_trial_packet(env=env, auth=auth, now=_tw(END_DAY, "13:29"), side="buy", symbol="2330", shares=20, price=100.0, key="f5-5-lock-window01")
    res = run_finlab_live_submit(
        packet=p, signature=s, allow_live_submit=True, env=env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []},
        now=lambda: now_ref["now"],
    )
    assert res["status"] == "blocked" and res["reason"] == "trial_authorization_expired"
    assert len(submit_gw.submitted) == 0


def test_f5_6_revoked_trial_hash_check_blocks_reuse_even_with_clock_skew():
    """F5-6: Explicitly exercises _revoked_trial_hashes so removing it turns RED even if approved_at > last_pause_at."""
    auth = _trial_auth(wei_approved_at=f"{START_DAY}T09:30:00+08:00")
    sha = trial.trial_authorization_sha256(auth)
    env = _trial_env(auth)
    now_ref = {"now": _tw(START_DAY, "09:35").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(request_id="f5-6-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)

    # Simulate backward NTP clock skew on pause so last_pause_at (09:29) < wei_approved_at (09:30)!
    now_ref["now"] = _tw(START_DAY, "09:29").astimezone(timezone.utc)
    ctrl.pause(request_id="f5-6-pause-skew", actor="admin:wei", reason="pause during clock skew")

    # At 09:40, approved_at (09:30) > last_pause_at (09:29) AND approved_at <= now (09:40):
    # ONLY _revoked_trial_hashes blocks reusing `sha`!
    now_ref["now"] = _tw(START_DAY, "09:40").astimezone(timezone.utc)
    with pytest.raises(SubmissionControlConflict, match="^live_trial_authorization_revoked_by_pause$"):
        ctrl.resume_trial(request_id="f5-6-reopen-revoked", actor="admin:wei", reason="reopen", trial_authorization_sha256=sha)


def test_f5_7_concurrent_two_buys_under_submit_lock_admit_only_one(tmp_path):
    """F5-7: Two concurrent buys each within single cap (4,000) but sum (8,000) > cumulative cap (7,000) -> exactly 1 admitted."""
    auth = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=7000, max_concurrent_symbols=2)
    env = _gateway_env(tmp_path, auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="f5-7-open", actor="admin:wei", reason="t", trial_authorization_sha256=trial.trial_authorization_sha256(auth))

    # Thread-safe SQLite repo for concurrent test.
    db_lock = threading.Lock()
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.executescript(EXECUTION_BASELINE.read_text())

    def safe_query(sql, params, timeout):
        with db_lock:
            return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def safe_execute(sql, params, timeout):
        with db_lock:
            cur = conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            conn.commit()
            return {"success": True, "results": rows}

    exec_repo = D1BrokerExecutionRepository(query_fn=safe_query, execute_fn=safe_execute)
    barrier = threading.Barrier(2, timeout=5.0)

    class _BarrierGateway(_FakeSubmitGateway):
        def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
            result = super().revalidate_broker_truth(symbol=symbol)
            barrier.wait()  # Both threads race into _SUBMIT_LOCK simultaneously!
            return result

    submit_gw = _BarrierGateway(ctrl, held_symbols=[])
    p1, s1 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2330", shares=40, price=100.0, key="f5-7-concurrent-01")
    p2, s2 = _build_trial_packet(env=env, auth=auth, now=now, side="buy", symbol="2317", shares=40, price=100.0, key="f5-7-concurrent-02")
    results: list[dict[str, Any]] = []

    def worker(packet, sig):
        results.append(
            run_finlab_live_submit(
                packet=packet, signature=sig, allow_live_submit=True, env=env, repository=exec_repo,
                gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
                fees_loader=lambda: FEES, snapshot_revalidator=lambda pkt: {"errors": []}, now=now_ref["now"],
            )
        )

    t1 = threading.Thread(target=worker, args=(p1, s1))
    t2 = threading.Thread(target=worker, args=(p2, s2))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    assert len(results) == 2
    statuses = sorted(r["status"] for r in results)
    assert statuses == ["blocked", "submitted"]
    blocked = [r for r in results if r["status"] == "blocked"][0]
    assert blocked["reason"] == "trial_cumulative_buy_cap_exceeded"
    assert len(submit_gw.submitted) == 1


def test_post_pause_new_authorization_resets_intake_cumulative_buy_like_gateway():
    """Suggestion: after pause + new authorization (same start_date), intake resets cumulative buy to 0 like gateway."""
    auth_v1 = _trial_auth(max_single_order_twd=5000, max_cumulative_buy_twd=5000, wei_approved_at="2027-01-14T20:00:00+08:00")
    env = _trial_env(auth_v1)
    repo, _ = _repo()
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(request_id="reset-open-1", actor="admin:wei", reason="v1", trial_authorization_sha256=trial.trial_authorization_sha256(auth_v1))

    # Order 1 uses full 4,000 under auth_v1 at 09:35 TW.
    now_ref["now"] = _tw(START_DAY, "09:35").astimezone(timezone.utc)
    # Use a controlled repo clock aligned with now_ref so row timestamps reflect 09:35 TW!
    repo._now = lambda: now_ref["now"]  # type: ignore[attr-defined]
    out1, gw1, _, _ = _run_trial_intake(
        orders=[_trial_order(1, "buy", 80, 100.0, symbol="2330", clock="09:31")],
        now=_tw(START_DAY, "09:35"),
        auth=auth_v1,
        env=env,
        repo=repo,
        ctrl=ctrl,
    )
    assert out1["relayed"] == ["paper_orders:1"] and len(gw1.calls) == 1

    # Pause at 10:00 TW, then reopen with brand-new auth_v2 (same start_date!) at 10:05 TW.
    now_ref["now"] = _tw(START_DAY, "10:00").astimezone(timezone.utc)
    ctrl.pause(request_id="reset-pause", actor="admin:wei", reason="pause")
    auth_v2 = _trial_auth(
        max_single_order_twd=5000,
        max_cumulative_buy_twd=5000,
        wei_approval_text="1/15 10:03 新授權重開",
        wei_approved_at="2027-01-15T10:03:00+08:00",
    )
    env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(auth_v2, ensure_ascii=False)
    now_ref["now"] = _tw(START_DAY, "10:05").astimezone(timezone.utc)
    ctrl.resume_trial(request_id="reset-open-2", actor="admin:wei", reason="v2", trial_authorization_sha256=trial.trial_authorization_sha256(auth_v2))

    # Order 2 (4,000) under auth_v2 succeeds because old buy (09:35 <= pause 10:00) is excluded!
    out2, gw2, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 80, 100.0, symbol="2330", clock="09:31"),
            _trial_order(2, "buy", 80, 100.0, symbol="2317", clock="10:04"),
        ],
        now=_tw(START_DAY, "10:05"),
        auth=auth_v2,
        env=env,
        repo=repo,
        ctrl=ctrl,
    )
    assert out2["relayed"] == ["paper_orders:2"] and len(gw2.calls) == 1


# ---------------------------------------------------------------------------
# 10. CR r2 F1: Alerts NEVER block before submit (2s timeout, strictly AFTER, <=1 call, logger.error)
# ---------------------------------------------------------------------------

def test_cr_r2_f1_closed_reason_for_side_has_zero_network_io():
    """F1(1): closed_reason_for_side MUST be a pure check with zero Discord / network calls."""
    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    now_ref = {"now": _tw(START_DAY, "10:00").astimezone(timezone.utc)}
    calls: list[dict[str, Any]] = []
    ctrl, _ = _control_db(env, now_ref, service="controller", alert_sender=calls.append)
    ctrl.resume_trial(
        request_id="f1-pure-open",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    # Trigger degraded sell-only via release SHA mismatch
    env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA
    assert ctrl.closed_reason_for_side("buy", trading_date=START_DAY) == "live_submission_paused:trial_release_sha_mismatch"
    assert ctrl.closed_reason_for_side("sell", trading_date=START_DAY) is None
    assert calls == []


@pytest.mark.parametrize("mismatch_mode", ["one_side_controller", "one_side_gateway", "both_sides"])
def test_cr_r2_f1_discord_2s_timeout_still_submits_sell_and_alerts_strictly_after_once(
    tmp_path, monkeypatch, caplog, mismatch_mode
):
    """F1(1-3): Even when Discord times out for 2 seconds (1-side or 2-side SHA mismatch),
    sell order STILL submits 1 order before 5s packet expires, Discord is called at most 1 time
    strictly AFTER broker submit_leg, logs 1 logger.error (no account/amount/symbol/secrets),
    does NOT retry for the same order, and retries on the next order."""
    from services import live_market as lm

    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    ctrl_env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    base_now = _tw(START_DAY, "10:00").astimezone(timezone.utc)
    now_ref = {"now": base_now}
    events: list[str] = []

    def timeout_discord_sender(payload: dict[str, Any]) -> bool:
        events.append("discord_call")
        # Simulate a 2-second blocking Discord webhook timeout advancing the clock by 2s!
        now_ref["now"] = now_ref["now"] + timedelta(seconds=2)
        raise TimeoutError("discord webhook 2s timeout")

    ctrl_controller, conn = _control_db(
        ctrl_env, now_ref, service="controller", alert_sender=timeout_discord_sender
    )

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    ctrl_gateway = D1SubmissionControl(
        query=query,
        execute=execute,
        env=gw_env,
        now=lambda: now_ref["now"],
        service="gateway",
        alert_sender=timeout_discord_sender,
    )
    sha = trial.trial_authorization_sha256(auth)
    ctrl_controller.resume_trial(
        request_id=f"f1-to-{mismatch_mode}",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=sha,
    )

    if mismatch_mode in {"one_side_controller", "both_sides"}:
        ctrl_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA
    if mismatch_mode in {"one_side_gateway", "both_sides"}:
        gw_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    def fake_books(packet, *, env, post_fn):
        return {
            "errors": [],
            "observations": {
                "odd_lot": {
                    "lot_type": "odd_lot", "age_ms": 100, "bid": 100.0, "ask": 100.0,
                    "source_time": now_ref["now"].isoformat(),
                    "received_at": now_ref["now"].isoformat(),
                    "confirmed_at": now_ref["now"].isoformat(),
                    "session_epoch": 7,
                }
            },
        }

    monkeypatch.setattr(lm, "revalidate_authoritative_snapshots", fake_books)

    class _Resp:
        def __init__(self, body):
            self.status_code = 200
            self._body = body

        def json(self):
            return self._body

    def fake_truth_post(url, **kw):
        return _Resp({
            "status": "ready", "observed_at": now_ref["now"].isoformat(),
            "exchange": "TSE", "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0,
            "available_cash": 100_000.0, "position_shares": 100,
        })

    market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=ctrl_env,
        post_fn=fake_truth_post,
        identity_token_provider=lambda aud: "id-tok",
        now=lambda: now_ref["now"],
        submission_state=ctrl_controller.active_trial_binding,
    )

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key=f"seed-f1-to-{mismatch_mode}")

    class _RecordingGateway(_FakeSubmitGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            # Verify packet has NOT expired before submit_leg (no 2s Discord wait occurred beforehand!).
            expires_at = kwargs["expires_at"]
            assert now_ref["now"] < expires_at, "packet expired before submit_leg!"
            events.append("submit_leg")
            return super().submit_leg(**kwargs)

    submit_gw = _RecordingGateway(ctrl_gateway, held_symbols=["2330"])

    def relay_to_gw(url, **kw):
        res = run_finlab_live_submit(
            packet=kw["json"]["packet"],
            signature=kw["headers"]["X-Execution-Signature"],
            allow_live_submit=kw["json"]["allow_live_submit"],
            env=gw_env,
            repository=exec_repo,
            gateway=submit_gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=lambda: now_ref["now"],
        )
        return _Resp(res)

    sell_intent = {
        "schemaVersion": "stockvision-order-intent-v1", "tradeDate": START_DAY,
        "symbol": "2330", "side": "sell", "requestedShares": 50, "limitPrice": 100.0,
        "minPrice": 100.0, "orderLegs": [{"lotType": "odd_lot", "shares": 50, "finlabQuantity": 50, "oddLot": True}],
    }
    sell_packet, sell_sig = market.signed_packet(sell_intent, f"live-intake:f1-to-{mismatch_mode}-1", START_DAY)

    with caplog.at_level(logging.ERROR, logger="services.execution_submission_control"):
        res = relay_execution_live_submit(
            packet=sell_packet,
            signature=sell_sig,
            allow_live_submit=True,
            env=ctrl_env,
            identity_token_provider=lambda aud: "id-tok",
            post_fn=relay_to_gw,
            submission_control=ctrl_controller,
            now=now_ref["now"],
        )

    assert res["status"] == "submitted"
    assert len(submit_gw.submitted) == 1
    assert events == ["submit_leg", "discord_call"]  # strictly AFTER submit_leg, AT MOST 1 call!
    error_logs = [rec.getMessage() for rec in caplog.records if rec.levelno == logging.ERROR]
    assert len(error_logs) == 1
    assert "unit-test-account" not in error_logs[0]
    assert "2330" not in error_logs[0]
    assert HMAC_SECRET not in error_logs[0]
    assert "5000" not in error_logs[0]

    # Same order_key does NOT retry Discord again; a NEW order_key (next pass) CAN retry once!
    assert ctrl_gateway.notify_trial_degraded_sell(
        "trial_release_sha_mismatch",
        side="sell",
        trading_date=START_DAY,
        order_key=f"live-intake:f1-to-{mismatch_mode}-1",
    ) is False
    assert events == ["submit_leg", "discord_call"]

    # Next order / next pass CAN retry Discord once
    sell_packet2, sell_sig2 = market.signed_packet(sell_intent, f"live-intake:f1-to-{mismatch_mode}-2", START_DAY)
    res2 = relay_execution_live_submit(
        packet=sell_packet2,
        signature=sell_sig2,
        allow_live_submit=True,
        env=ctrl_env,
        identity_token_provider=lambda aud: "id-tok",
        post_fn=relay_to_gw,
        submission_control=ctrl_controller,
        now=now_ref["now"],
    )
    assert res2["status"] == "submitted"
    assert len(submit_gw.submitted) == 2
    assert events == ["submit_leg", "discord_call", "submit_leg", "discord_call"]


def test_cr_r2_f1_degraded_alert_still_emitted_after_submit_failure(tmp_path):
    """F1(2): Even when submit_leg fails (BrokerOrderRejected), degraded alert is STILL sent strictly AFTER."""
    auth = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    events: list[str] = []

    def track_alert(payload: dict[str, Any]) -> bool:
        events.append("discord_call")
        return True

    ctrl_gw, _ = _control_db(gw_env, now_ref, service="gateway", alert_sender=track_alert)
    ctrl_gw.resume_trial(
        request_id="f1-fail-open",
        actor="admin:wei",
        reason="trial",
        trial_authorization_sha256=trial.trial_authorization_sha256(auth),
    )
    gw_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-f1-fail-buy-1")

    class _RejectingGateway(_FakeSubmitGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            events.append("submit_leg_reject")
            raise BrokerOrderRejected("broker_rejected_price_band")

    submit_gw = _RejectingGateway(ctrl_gw, held_symbols=["2330"])
    p_sell, s_sell = _build_trial_packet(
        env=gw_env, auth=auth, now=now, side="sell", symbol="2330", shares=50, price=100.0, key="f1-fail-sell-00001"
    )
    res = run_finlab_live_submit(
        packet=p_sell, signature=s_sell, allow_live_submit=True, env=gw_env, repository=exec_repo,
        gateway=submit_gw, risk_loader=lambda: FULL_RISK, live_config_loader=_paper_config,
        fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []}, now=now_ref["now"],
    )
    assert res["status"] == "rejected"
    assert res["trial_degraded_alert"] == "trial_release_sha_mismatch"
    assert res["trial_degraded_alert_attempted"] is True
    assert events == ["submit_leg_reject", "discord_call"]


# ---------------------------------------------------------------------------
# 11. CR r2 F2 + Wei 12/26 AQ: 5 degraded scenarios (0 buys, 1 sell, 1 daily-once alert)
#     & failing conditions (0 sells) & default-off idle preservation
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "scenario,expected_reason",
    [
        ("missing_field", "trial_authorization_keys_invalid"),
        ("non_numeric_amount", "trial_authorization_max_single_order_twd_invalid"),
        ("empty_approval_text", "trial_authorization_wei_approval_text_invalid"),
        ("replaced_with_new_valid_auth", "trial_authorization_changed_since_resume"),
        ("unset_live_trial_enabled", "live_trial_disabled"),
    ],
)
def test_cr_r2_f2_wei_1226_aq_five_degraded_scenarios_end_to_end(
    tmp_path, monkeypatch, scenario, expected_reason
):
    """Wei 12/26 AQ + CR r2 F2: For ALL 5 broken/changed/missing-switch auth scenarios when
    (a) control readable, (b) latest row is active trial resume, (c) never paused:
    -> 0 buys, 1 sell submitted end-to-end (intake + market + relay + gateway),
    -> 1 daily-once alert per reason emitted strictly AFTER sell submit!"""
    from services import live_market as lm

    auth_v1 = _trial_auth(controller_release_sha=CONTROLLER_SHA, gateway_release_sha=GATEWAY_SHA)
    sha_v1 = trial.trial_authorization_sha256(auth_v1)
    ctrl_env = _trial_env(auth_v1, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    gw_env = _gateway_env(tmp_path, auth_v1, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    events: list[str] = []
    alerts: list[dict[str, Any]] = []

    def capture_alert(payload: dict[str, Any]) -> bool:
        events.append("discord_alert")
        alerts.append(payload)
        return True

    ctrl_controller, conn = _control_db(ctrl_env, now_ref, service="controller", alert_sender=capture_alert)

    def query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    ctrl_gateway = D1SubmissionControl(
        query=query, execute=execute, env=gw_env, now=lambda: now_ref["now"],
        service="gateway", alert_sender=capture_alert,
    )
    ctrl_controller.resume_trial(
        request_id=f"f2-open-{scenario}",
        actor="admin:wei",
        reason="trial start",
        trial_authorization_sha256=sha_v1,
    )

    # Apply the exact F2 degradation mutation to BOTH controller & gateway envs!
    if scenario == "missing_field":
        broken = copy.deepcopy(auth_v1)
        del broken["max_concurrent_symbols"]
        raw = json.dumps(broken, ensure_ascii=False)
        ctrl_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
        gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
    elif scenario == "non_numeric_amount":
        broken = _trial_auth(max_single_order_twd="five_thousand")
        raw = json.dumps(broken, ensure_ascii=False)
        ctrl_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
        gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
    elif scenario == "empty_approval_text":
        broken = _trial_auth(wei_approval_text="   ")
        raw = json.dumps(broken, ensure_ascii=False)
        ctrl_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
        gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
    elif scenario == "replaced_with_new_valid_auth":
        # Valid brand-new auth_v2 (even with tomorrow's start_date!) replaced before Wei re-opens.
        # Active trial resume MUST be evaluated against stored sha_v1, NOT auth_v2!
        auth_v2 = _trial_auth(
            start_date="2027-01-16",
            end_date="2027-01-20",
            wei_approval_text="1/16 新版授權尚未重新開啟",
            wei_approved_at="2027-01-15T09:50:00+08:00",
        )
        raw = json.dumps(auth_v2, ensure_ascii=False)
        ctrl_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
        gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw
    elif scenario == "unset_live_trial_enabled":
        ctrl_env.pop("LIVE_TRIAL_ENABLED", None)
        gw_env.pop("LIVE_TRIAL_ENABLED", None)

    # 1) Control state enters degraded_sell_only (pure check, 0 alerts yet!)
    st_ctrl = ctrl_controller.state()
    st_gw = ctrl_gateway.state()
    assert st_ctrl["status"] == OPEN and st_ctrl["trial_phase"] == "degraded_sell_only"
    assert st_ctrl["reason"] == expected_reason
    assert st_gw["status"] == OPEN and st_gw["trial_phase"] == "degraded_sell_only"
    assert st_gw["reason"] == expected_reason
    assert ctrl_controller.closed_reason_for_side("buy") == f"live_submission_paused:{expected_reason}"
    assert ctrl_controller.closed_reason_for_side("sell") is None
    assert len(alerts) == 0

    # 2) End-to-end: Intake -> GatewayLiveMarket -> Relay -> Gateway Submit!
    def fake_books(packet, *, env, post_fn):
        return {
            "errors": [],
            "observations": {
                "odd_lot": {
                    "lot_type": "odd_lot", "age_ms": 100, "bid": 100.0, "ask": 100.0,
                    "source_time": now_ref["now"].isoformat(),
                    "received_at": now_ref["now"].isoformat(),
                    "confirmed_at": now_ref["now"].isoformat(),
                    "session_epoch": 7,
                }
            },
        }

    monkeypatch.setattr(lm, "revalidate_authoritative_snapshots", fake_books)

    class _Resp:
        def __init__(self, body):
            self.status_code = 200
            self._body = body

        def json(self):
            return self._body

    def fake_gw_post(url, **kw):
        if url.endswith("/v1/account/observations"):
            obs = {
                "schema_version": "live-account-observation-v1",
                "account_scope": "live:sinopac:" + "f" * 64,
                "request_id": kw["json"]["request_id"],
                "observed_at": now_ref["now"].isoformat(),
                "bank_balance": 990_000.0,
                "settlements": [],
                "positions": [{"symbol": "2330", "shares": 100, "direction": "Buy"}],
            }
            import hashlib
            obs["sha256"] = hashlib.sha256(
                json.dumps(obs, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            ).hexdigest()
            return _Resp(obs)
        if url.endswith("/v1/marks"):
            return _Resp({"marks": {"2330": {"price": 100.0, "date": START_DAY, "source": "snapshot_last_trade"}}})
        if url.endswith("/v1/broker-truth"):
            return _Resp({
                "status": "ready", "observed_at": now_ref["now"].isoformat(),
                "exchange": "TSE", "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0,
                "available_cash": 990_000.0, "position_shares": 100,
            })
        raise AssertionError(f"unexpected url {url}")

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key=f"seed-f2-{scenario}")

    class _TrackingGateway(_FakeSubmitGateway):
        def submit_leg(self, **kwargs: Any) -> str:
            events.append(f"submit:{kwargs['side']}")
            return super().submit_leg(**kwargs)

    submit_gw = _TrackingGateway(ctrl_gateway, held_symbols=["2330"])

    def relay_post(url, **kw):
        res = run_finlab_live_submit(
            packet=kw["json"]["packet"],
            signature=kw["headers"]["X-Execution-Signature"],
            allow_live_submit=kw["json"]["allow_live_submit"],
            env=gw_env,
            repository=exec_repo,
            gateway=submit_gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=lambda: now_ref["now"],
        )
        return _Resp(res)

    market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=ctrl_env,
        post_fn=fake_gw_post,
        identity_token_provider=lambda aud: "id-tok",
        now=lambda: now_ref["now"],
        submission_state=ctrl_controller.active_trial_binding,
    )
    repo, _ = _repo()
    out = intake.run_live_intake(
        paper_orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:50"),
            _trial_order(3, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl_controller.state,
        market=market,
        repository=repo,
        relay=lambda pkt, sig: relay_execution_live_submit(
            packet=pkt,
            signature=sig,
            allow_live_submit=True,
            env=ctrl_env,
            identity_token_provider=lambda aud: "id-tok",
            post_fn=relay_post,
            submission_control=ctrl_controller,
            now=now_ref["now"],
        ),
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        system_sellable_shares=exec_repo.system_sellable_shares,
        env=ctrl_env,
    )

    assert out["status"] == "ok"
    assert out["blocked"] == ["paper_orders:2"]
    assert out["relayed"] == ["paper_orders:3"]
    assert len(submit_gw.submitted) == 1 and submit_gw.submitted[0]["side"] == "sell"
    assert events == ["submit:sell", "discord_alert"]  # strictly AFTER sell submit!
    assert len(alerts) == 1
    assert expected_reason in alerts[0]["embeds"][0]["description"]
    degraded_warnings = [w for w in out["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT]
    assert len(degraded_warnings) == 1 and degraded_warnings[0]["reason"] == expected_reason

    # Daily-once dedup: a second sell on the SAME day with the SAME reason submits cleanly with 0 extra alerts!
    later = _tw(START_DAY, "10:10")
    now_ref["now"] = later.astimezone(timezone.utc)
    out2 = intake.run_live_intake(
        paper_orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:50"),
            _trial_order(3, "sell", 50, 100.0, symbol="2330", clock="09:55"),
            _trial_order(4, "sell", 30, 100.0, symbol="2330", clock="10:05"),
        ],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl_controller.state,
        market=market,
        repository=repo,
        relay=lambda pkt, sig: relay_execution_live_submit(
            packet=pkt,
            signature=sig,
            allow_live_submit=True,
            env=ctrl_env,
            identity_token_provider=lambda aud: "id-tok",
            post_fn=relay_post,
            submission_control=ctrl_controller,
            now=now_ref["now"],
        ),
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=later,
        clock=lambda: later,
        system_sellable_shares=exec_repo.system_sellable_shares,
        env=ctrl_env,
    )
    assert out2["relayed"] == ["paper_orders:4"]
    assert len(submit_gw.submitted) == 2
    assert len(alerts) == 1  # daily-once dedup!
    assert [w for w in out2["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT] == []


def test_cr_r2_f2_failing_conditions_block_sells_and_fresh_default_off_stays_idle(tmp_path):
    """Wei 12/26 AQ + CR r2 F2:
    - Condition (a) fails (control unreadable) -> 0 sells + unreadable control alert with actual buy/sell counts (not 0/0, not twice)
    - Condition (b) fails (never resumed / fresh default LIVE_TRIAL_ENABLED unset) -> idle, 0 buys, 0 sells, 0 alerts
    - Condition (c) fails (paused after resume) -> 0 sells even when auth is broken/missing/unset switch."""
    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    # (b) Fresh default deployment: LIVE_TRIAL_ENABLED unset, initial seed pause (no active trial resume) -> idle, 0 alerts!
    fresh_env = {"STOCKVISION_SOURCE_SHA": CONTROLLER_SHA, "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET}
    fresh_alerts: list[dict[str, Any]] = []
    fresh_ctrl, _ = _control_db(fresh_env, now_ref, alert_sender=fresh_alerts.append)
    out_fresh, gw_fresh, repo_fresh, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        now=now,
        env=fresh_env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=fresh_ctrl,
    )
    assert out_fresh["status"] == "idle" and out_fresh["reason"] == "live_config_mode_paper"
    assert gw_fresh.calls == [] and fresh_alerts == [] and out_fresh["warnings"] == []
    assert repo_fresh.get("paper_orders:2") is None

    # (c) Paused after resume + unset LIVE_TRIAL_ENABLED / broken auth -> 0 sells!
    paused_env = _trial_env(auth)
    paused_alerts: list[dict[str, Any]] = []
    paused_ctrl, _ = _control_db(paused_env, now_ref, alert_sender=paused_alerts.append)
    paused_ctrl.resume_trial(request_id="f2-fail-c-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)
    paused_ctrl.pause(request_id="f2-fail-c-pause", actor="admin:wei", reason="stop")
    # Unset LIVE_TRIAL_ENABLED after pause -> stays idle / 0 sells!
    paused_env.pop("LIVE_TRIAL_ENABLED", None)
    assert paused_ctrl.state()["status"] == PAUSED
    assert paused_ctrl.closed_reason_for_side("sell") == "live_submission_paused:paused"
    out_p1, gw_p1, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "sell", 50, 100.0, symbol="2330", clock="10:00"),
        ],
        now=now,
        env=paused_env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=paused_ctrl,
    )
    assert gw_p1.calls == [] and out_p1["relayed"] == []

    # Re-enable switch with broken auth while paused -> still 0 sells!
    paused_env["LIVE_TRIAL_ENABLED"] = "1"
    broken_auth = copy.deepcopy(auth)
    del broken_auth["max_single_order_twd"]
    paused_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(broken_auth)
    assert paused_ctrl.state()["status"] == PAUSED
    out_p2, gw_p2, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "sell", 50, 100.0, symbol="2330", clock="10:00"),
        ],
        now=now,
        env=paused_env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=paused_ctrl,
    )
    assert gw_p2.calls == [] and out_p2["relayed"] == []

    # (a) Control unreadable + auth unreadable -> 0 sells, unreadable-control alert called ONCE with real buy/sell counts (NOT 0, 0)!
    unreadable_calls: list[tuple[str, int, int, str]] = []
    unreadable_env = _trial_env(auth)
    unreadable_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = "{broken-json"
    broken_ctrl = D1SubmissionControl(
        query=lambda sql, params, timeout: (_ for _ in ()).throw(RuntimeError("d1 down")),
        execute=lambda sql, params, timeout: {"success": True},
        env=unreadable_env,
        now=lambda: now_ref["now"],
    )
    out_u, gw_u, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:50"),
            _trial_order(3, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        now=now,
        env=unreadable_env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=broken_ctrl,
        notify_control_unreadable=lambda r, b, s, d: unreadable_calls.append((r, b, s, d)),
    )
    assert out_u["status"] == "blocked" and gw_u.calls == []
    assert len(unreadable_calls) == 1
    assert unreadable_calls[0][1:] == (1, 1, START_DAY)  # actual 1 buy, 1 sell (NOT 0, 0) and fired ONCE!


def test_cr_r2_f2_stopped_sell_with_holdings_emits_daily_once_alert():
    """F2(4): Whenever holdings exist and a sell is stopped due to a non-pause auth/switch issue,
    emit a daily-once alert per reason (never silent)."""
    auth = _trial_auth()
    env = _trial_env(auth)
    broken = copy.deepcopy(auth)
    del broken["wei_approval_text"]
    env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(broken)
    now = _tw(START_DAY, "10:00")
    repo, _ = _repo()
    gw = Gateway(repo)
    # Non-durable-pause control (e.g. trial not in degraded_sell_only) stops sell due to broken auth -> emits alert!
    out = intake.run_live_intake(
        paper_orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=lambda: {"status": PAUSED, "reason": "trial_authorization_keys_invalid", "durable_pause": False},
        market=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        system_sellable_shares=lambda sym: 100 if sym == "2330" else 0,
        env=env,
    )
    assert out["status"] == "blocked" and gw.calls == []
    sell_alerts = [w for w in out["warnings"] if w["event"] == intake.SELL_UNSENT_ALERT]
    assert len(sell_alerts) == 1 and sell_alerts[0]["reason"] == "trial_authorization_keys_invalid"


# ---------------------------------------------------------------------------
# 12. CR r2 Missing Mutation Test: revoked-by-pause auth when auth is unreadable -> 0 sells
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("degrade_kind", ["unreadable_auth", "missing_field", "unset_switch"])
def test_cr_r2_missing_mutation_revoked_auth_when_auth_unreadable_blocks_sells(tmp_path, degrade_kind):
    """Kills mutation at execution_submission_control.py (_revoked_trial_hashes check):
    Trial was resumed with auth hash H, then pause revoked H, then a resume row reuses H,
    and auth becomes unreadable / broken / switch unset -> state MUST be PAUSED (0 sells)!"""
    auth = _trial_auth()
    sha_h = trial.trial_authorization_sha256(auth)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    broken = {"fail": False}

    def flaky_loader():
        if broken["fail"]:
            raise OSError("vault unreadable")
        return json.loads(gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"])

    ctrl, conn = _control_db(gw_env, now_ref, loader=flaky_loader, service="gateway")
    # 1) Resume with H
    ctrl.resume_trial(request_id="mut-open-1", actor="admin:wei", reason="open", trial_authorization_sha256=sha_h)
    # 2) Pause revokes H!
    now_ref["now"] = _tw(START_DAY, "09:45").astimezone(timezone.utc)
    ctrl.pause(request_id="mut-pause-1", actor="admin:wei", reason="stop")
    # 3) Out-of-band / forged resume row reusing revoked hash H
    now_ref["now"] = _tw(START_DAY, "09:50").astimezone(timezone.utc)
    last_row = dict(conn.execute("SELECT * FROM live_submission_control_v1 ORDER BY sequence DESC LIMIT 1").fetchone())
    forged = {
        "sequence": last_row["sequence"] + 1,
        "action": "resume",
        "request_id": "mut-forged-reuse-h",
        "actor": "oob",
        "reason": "oob reuse",
        "approval_scope": trial.trial_approval_scope(sha_h),
        "approval_expires_at": f"{END_DAY}T23:59:59+08:00",
        "gate_receipt_sha256": sha_h,
        "created_at": now_ref["now"].isoformat(),
        "previous_sha256": last_row["row_sha256"],
    }
    forged["row_sha256"] = row_sha256(forged)
    conn.execute(
        f"INSERT INTO live_submission_control_v1 ({','.join(forged)}) VALUES ({','.join('?' * len(forged))})",
        list(forged.values()),
    )
    conn.commit()

    # 4) Now auth becomes unreadable (or broken field / unset switch)!
    if degrade_kind == "unreadable_auth":
        broken["fail"] = True
    elif degrade_kind == "missing_field":
        bad = copy.deepcopy(auth)
        del bad["end_date"]
        gw_env["LIVE_TRIAL_AUTHORIZATION_JSON"] = json.dumps(bad)
    elif degrade_kind == "unset_switch":
        gw_env.pop("LIVE_TRIAL_ENABLED", None)

    st = ctrl.state()
    assert st["status"] == PAUSED and st["reason"] == "live_trial_authorization_revoked_by_pause"
    assert ctrl.active_trial_binding() is None
    assert ctrl.closed_reason_for_side("sell") == "live_submission_paused:live_trial_authorization_revoked_by_pause"

    # Gateway submit MUST block sells (0 sells)!
    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key=f"seed-mut-{degrade_kind}")
    submit_gw = _FakeSubmitGateway(ctrl, held_symbols=["2330"])
    p_sell, s_sell = _build_trial_packet(
        env=gw_env,
        auth=auth,
        now=_tw(START_DAY, "09:50"),
        side="sell",
        symbol="2330",
        shares=50,
        price=100.0,
        key=f"mut-revoked-sell-{degrade_kind}",
        degraded_sell_only_reason="trial_authorization_read_failed",
    )
    res_sell = run_finlab_live_submit(
        packet=p_sell,
        signature=s_sell,
        allow_live_submit=True,
        env=gw_env,
        repository=exec_repo,
        gateway=submit_gw,
        risk_loader=lambda: FULL_RISK,
        live_config_loader=_paper_config,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda p: {"errors": []},
        now=now_ref["now"],
        trial_authorization_loader=flaky_loader,
    )
    assert res_sell["status"] == "blocked"
    assert len(submit_gw.submitted) == 0


# ---------------------------------------------------------------------------
# 13. CR r3 Follow-ups (S1-S4) & Hardening
# ---------------------------------------------------------------------------

def test_cr_r3_s1_gateway_only_sha_mismatch_buy_only_day_emits_degraded_alert(tmp_path):
    """S1: Gateway-only release SHA mismatch on a buy-only day MUST block the buy AND emit 1 degraded alert."""
    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    # Controller has matching controller_release_sha; Gateway has mismatched gateway_release_sha!
    ctl_env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=OTHER_SHA)
    ctl_alerts: list[dict[str, Any]] = []
    ctl_ctrl, conn = _control_db(ctl_env, now_ref, alert_sender=ctl_alerts.append, service="controller")
    ctl_ctrl.resume_trial(request_id="s1-open-1", actor="admin:wei", reason="open", trial_authorization_sha256=sha)

    def gw_query(sql, params, timeout):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def gw_execute(sql, params, timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"success": True}

    gw_ctrl = D1SubmissionControl(
        query=gw_query,
        execute=gw_execute,
        env=gw_env,
        now=lambda: now_ref["now"],
        service="gateway",
    )
    exec_repo, _ = _exec_repo()
    submit_gw = _FakeSubmitGateway(gw_ctrl, held_symbols=[])

    def real_gateway_relay(packet, signature):
        return run_finlab_live_submit(
            packet=packet,
            signature=signature,
            allow_live_submit=True,
            env=gw_env,
            repository=exec_repo,
            gateway=submit_gw,
            risk_loader=lambda: FULL_RISK,
            live_config_loader=_paper_config,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda p: {"errors": []},
            now=now_ref["now"],
        )

    repo, _ = _repo()
    broker = FakeBroker(cash=1_000_000.0, holdings={}, marks={"2330": 100.0})
    out, _, repo_out, _ = _run_trial_intake(
        orders=[_trial_order(1, "buy", 50, 100.0, symbol="2330", clock="09:55")],
        now=now,
        auth=auth,
        env=ctl_env,
        broker=broker,
        repo=repo,
        ctrl=ctl_ctrl,
        relay=real_gateway_relay,
    )
    assert len(submit_gw.submitted) == 0
    assert out["relayed"] == []
    assert "paper_orders:1" in out["blocked"]
    row = repo_out.get("paper_orders:1")
    assert row is not None and row["status"] == "BLOCKED"
    degraded_warnings = [w for w in out["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT]
    assert len(degraded_warnings) == 1
    assert degraded_warnings[0]["reason"] == "trial_release_sha_mismatch"
    assert len(ctl_alerts) == 1


@pytest.mark.parametrize("case_name,mutator,expected_reason", [
    (
        "huge_single_order_cap",
        lambda a: {**a, "max_single_order_twd": 10**400},
        "trial_authorization_max_single_order_twd_invalid",
    ),
    (
        "huge_cumulative_buy_cap",
        lambda a: {**a, "max_cumulative_buy_twd": 10**400},
        "trial_authorization_max_cumulative_buy_twd_invalid",
    ),
    (
        "invalid_unicode_surrogate",
        lambda a: {**a, "wei_approval_text": "Wei 核准 \ud800 試單"},
        "trial_authorization_wei_approval_text_invalid",
    ),
    (
        "extreme_year_9999_overflow",
        lambda a: {**a, "wei_approved_at": "9999-12-31T23:59:59-08:00"},
        "trial_authorization_wei_approved_at_invalid",
    ),
    (
        "extreme_year_9999_tw",
        lambda a: {**a, "wei_approved_at": "9999-12-31T23:59:59+08:00"},
        "trial_authorization_wei_approved_at_future",
    ),
    (
        "extreme_year_0001_overflow",
        lambda a: {**a, "wei_approved_at": "0001-01-01T00:00:00+08:00"},
        "trial_authorization_wei_approved_at_invalid",
    ),
])
def test_cr_r3_s2_five_extreme_auth_values_degrade_to_sell_only_with_alert(case_name, mutator, expected_reason):
    """S2: Extreme auth values never throw uncaught OverflowError/UnicodeEncodeError; each degrades cleanly
    to 0 buys, 1 sell, 1 alert."""
    valid_auth = _trial_auth()
    sha = trial.trial_authorization_sha256(valid_auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    bad_auth = mutator(copy.deepcopy(valid_auth))
    # Direct validate_trial_authorization / load_trial_authorization MUST raise TrialAuthorizationError
    # (never OverflowError/UnicodeEncodeError).
    if expected_reason != "trial_authorization_wei_approved_at_future":
        with pytest.raises(trial.TrialAuthorizationError) as val_exc:
            trial.validate_trial_authorization(bad_auth)
        assert val_exc.value.reason == expected_reason
    with pytest.raises(trial.TrialAuthorizationError) as exc_info:
        trial.load_trial_authorization(
            _trial_env(valid_auth),
            loader=lambda: bad_auth,
            service="controller",
            now=now_ref["now"],
        )
    assert exc_info.value.reason == expected_reason

    # Full intake flow under active unpaused trial resume: 0 buys, 1 sell, 1 alert!
    state_holder: dict[str, Any] = {"auth": valid_auth}
    env = _trial_env(valid_auth)
    alerts: list[dict[str, Any]] = []
    ctrl, _ = _control_db(
        env,
        now_ref,
        loader=lambda: state_holder["auth"],
        alert_sender=alerts.append,
        service="controller",
    )
    ctrl.resume_trial(request_id=f"s2-open-{case_name}", actor="admin:wei", reason="open", trial_authorization_sha256=sha)

    # Swap loader to return the extreme invalid auth value!
    state_holder["auth"] = bad_auth
    st = ctrl.state()
    assert st["status"] == OPEN and st["trial_phase"] == "degraded_sell_only"
    assert st["reason"] == expected_reason

    out, gw, _, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "buy", 40, 100.0, symbol="2317", clock="09:50"),
            _trial_order(3, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        now=now,
        auth=valid_auth,
        env=env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0, "2317": 100.0}),
        ctrl=ctrl,
        loader=lambda: state_holder["auth"],
    )
    buys_sent = [p for p in gw.calls if p["intent"]["side"] == "buy"]
    sells_sent = [p for p in gw.calls if p["intent"]["side"] == "sell"]
    assert len(buys_sent) == 0
    assert len(sells_sent) == 1
    degraded_warnings = [w for w in out["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT]
    assert len(degraded_warnings) == 1 and degraded_warnings[0]["reason"] == expected_reason
    assert len(alerts) == 1


def test_cr_r3_s3_gateway_submission_state_readback_accepts_on(monkeypatch):
    """S3: execution_gateway_app /v1/control/submission-state uses is_trial_enabled(os.environ) so 'on' reads True."""
    import execution_gateway_app as gw_app

    token = "test-s3-gateway-token"
    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", token)
    monkeypatch.setattr(
        gw_app.gateway,
        "submission_control",
        type("_StubCtrl", (), {"state": staticmethod(lambda: {"status": PAUSED, "reason": "paused", "durable_pause": True, "policy": "r17", "last_pause_at": None, "receipt": None})})(),
    )

    for truthy_val in ("on", "ON", "1", "true", "yes", "enabled"):
        monkeypatch.setenv("LIVE_TRIAL_ENABLED", truthy_val)
        resp = gw_app.submission_state(authorization=f"Bearer {token}")
        assert resp["live_trial_enabled"] is True, f"expected True for LIVE_TRIAL_ENABLED={truthy_val!r}"

    for falsy_val in ("", "0", "false", "off"):
        monkeypatch.setenv("LIVE_TRIAL_ENABLED", falsy_val)
        resp = gw_app.submission_state(authorization=f"Bearer {token}")
        assert resp["live_trial_enabled"] is False, f"expected False for LIVE_TRIAL_ENABLED={falsy_val!r}"

    monkeypatch.delenv("LIVE_TRIAL_ENABLED", raising=False)
    resp = gw_app.submission_state(authorization=f"Bearer {token}")
    assert resp["live_trial_enabled"] is False


def test_cr_r3_s4_matches_degraded_sell_approval_rejects_mismatched_auth_hash(tmp_path):
    """S4 #1 mutation kill: matches_degraded_sell_approval MUST compare trial_authorization_sha256,
    rejecting a sell carrying a DIFFERENT auth hash even if scope matches (or if both differ)."""
    auth = _trial_auth()
    active_sha = trial.trial_authorization_sha256(auth)
    other_sha = "f" * 64
    assert other_sha != active_sha

    control_binding = {
        "status": OPEN,
        "authorization_kind": "trial",
        "trial_phase": "degraded_sell_only",
        "reason": "trial_release_sha_mismatch",
        "trial_approval_scope": trial.trial_approval_scope(active_sha),
        "trial_authorization_sha256": active_sha,
    }

    # Positive control: exact scope + exact auth hash matches.
    assert trial.matches_degraded_sell_approval(
        control_binding,
        {
            "approved_by": "Wei",
            "kind": "trial",
            "scope": trial.trial_approval_scope(active_sha),
            "trial_authorization_sha256": active_sha,
        },
    ) is True

    # Mutation kill A: SAME scope as active binding, DIFFERENT trial_authorization_sha256 -> MUST be False!
    mismatched_hash_same_scope = {
        "approved_by": "Wei",
        "kind": "trial",
        "scope": trial.trial_approval_scope(active_sha),
        "trial_authorization_sha256": other_sha,
    }
    assert trial.matches_degraded_sell_approval(control_binding, mismatched_hash_same_scope) is False

    # Mutation kill B: DIFFERENT scope AND DIFFERENT trial_authorization_sha256 -> MUST be False!
    mismatched_both = {
        "approved_by": "Wei",
        "kind": "trial",
        "scope": trial.trial_approval_scope(other_sha),
        "trial_authorization_sha256": other_sha,
    }
    assert trial.matches_degraded_sell_approval(control_binding, mismatched_both) is False

    # End-to-end gateway submit: forged degraded sell packet with mismatched auth hash MUST be blocked (0 broker calls)!
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=OTHER_SHA)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}
    gw_ctrl, _ = _control_db(
        _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA),
        now_ref,
        service="gateway",
    )
    gw_ctrl.resume_trial(request_id="s4-hash-open", actor="admin:wei", reason="open", trial_authorization_sha256=active_sha)
    # Switch gateway control env to mismatched SHA so control is in degraded_sell_only.
    gw_ctrl._env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-s4-hash")
    submit_gw = _FakeSubmitGateway(gw_ctrl, held_symbols=["2330"])

    packet, _ = _build_trial_packet(
        env=gw_env,
        auth=auth,
        now=now,
        side="sell",
        symbol="2330",
        shares=50,
        price=100.0,
        key="s4-forged-different-hash-sell",
        degraded_sell_only_reason="trial_release_sha_mismatch",
    )
    packet["approval"]["trial_authorization_sha256"] = other_sha
    forged_sig = sign_packet(packet, HMAC_SECRET)

    res = run_finlab_live_submit(
        packet=packet,
        signature=forged_sig,
        allow_live_submit=True,
        env=gw_env,
        repository=exec_repo,
        gateway=submit_gw,
        risk_loader=lambda: FULL_RISK,
        live_config_loader=_paper_config,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda p: {"errors": []},
        now=now_ref["now"],
    )
    assert res["status"] == "blocked"
    assert len(submit_gw.submitted) == 0


def test_cr_r3_s4_relay_timeout_and_exception_still_emit_degraded_alert():
    """S4 #2 mutation kill: relay timeout or network exception MUST still emit the degraded alert."""
    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    # (A) Direct relay_execution_live_submit layer: post_fn raises TimeoutError under degraded sell-only.
    relay_alerts: list[dict[str, Any]] = []
    relay_env = {
        **_trial_env(auth, STOCKVISION_SOURCE_SHA=OTHER_SHA),
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.example.invalid",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-token-s4",
    }
    relay_ctrl, _ = _control_db(
        _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA),
        now_ref,
        alert_sender=relay_alerts.append,
        service="controller",
    )
    relay_ctrl.resume_trial(request_id="s4-relay-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)
    relay_ctrl._env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    packet, sig = _build_trial_packet(
        env=relay_env,
        auth=auth,
        now=now,
        side="sell",
        symbol="2330",
        shares=50,
        price=100.0,
        key="s4-relay-timeout-sell-0001",
        degraded_sell_only_reason="trial_release_sha_mismatch",
    )

    def _timeout_post(*args, **kwargs):
        raise TimeoutError("gateway POST timed out")

    relay_res = relay_execution_live_submit(
        packet=packet,
        signature=sig,
        allow_live_submit=True,
        env=relay_env,
        identity_token_provider=lambda aud: "fake-id-token",
        post_fn=_timeout_post,
        submission_control=relay_ctrl,
        now=now_ref["now"],
    )
    assert relay_res["status"] == "unknown"
    assert relay_res.get("trial_degraded_alert") == "trial_release_sha_mismatch"
    assert relay_res.get("trial_degraded_alert_attempted") is True
    assert len(relay_alerts) == 1

    # (B) live_intake _send layer: pass starts healthy (so pending_pass_degraded_reasons is empty),
    # then controller SHA mismatches right before _send AND relay raises TimeoutError ->
    # sell stays UNKNOWN AND _send's post-relay dispatch_degraded_alert MUST still fire!
    intake_alerts: list[dict[str, Any]] = []
    intake_env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    intake_ctrl, _ = _control_db(intake_env, now_ref, alert_sender=intake_alerts.append, service="controller")
    intake_ctrl.resume_trial(request_id="s4-intake-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)

    state_calls = {"n": 0}
    orig_state = intake_ctrl.state

    def _mid_pass_degrade_state(*args, **kwargs):
        state_calls["n"] += 1
        if state_calls["n"] >= 2:
            intake_env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA
        return orig_state(*args, **kwargs)

    intake_ctrl.state = _mid_pass_degrade_state  # type: ignore[method-assign]

    def _raising_relay(pkt, signature):
        raise TimeoutError("relay socket timeout")

    out, _, repo_out, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 100, 100.0, symbol="2330", day=BEFORE_START, clock="09:30"),
            _trial_order(2, "sell", 50, 100.0, symbol="2330", clock="09:55"),
        ],
        now=now,
        auth=auth,
        env=intake_env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=intake_ctrl,
        notify_trial_degraded=intake_ctrl.notify_trial_degraded_sell,
        relay=_raising_relay,
    )
    assert "paper_orders:2" in out["unknown"]
    assert repo_out.get("paper_orders:2")["status"] == "UNKNOWN"
    degraded_warnings = [w for w in out["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT]
    assert len(degraded_warnings) == 1 and degraded_warnings[0]["reason"] == "trial_release_sha_mismatch"
    assert len(intake_alerts) == 1


def test_cr_r3_s4_intake_pass_with_zero_sells_still_emits_degraded_alert():
    """S4 #3 mutation kill: an intake pass with 0 sell orders under degraded trial state MUST still emit
    the degraded alert (only recovery path after a post-submit crash)."""
    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    env = _trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    alerts: list[dict[str, Any]] = []
    ctrl, _ = _control_db(env, now_ref, alert_sender=alerts.append, service="controller")
    ctrl.resume_trial(request_id="s4-zero-sell-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)
    # Trigger controller SHA mismatch -> degraded_sell_only.
    env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    out, gw, _, _ = _run_trial_intake(
        orders=[],  # 0 orders, 0 sells!
        now=now,
        auth=auth,
        env=env,
        broker=FakeBroker(cash=990_000.0, holdings={"2330": 100}, marks={"2330": 100.0}),
        ctrl=ctrl,
    )
    assert gw.calls == []
    degraded_warnings = [w for w in out["warnings"] if w["event"] == intake.TRIAL_DEGRADED_SELL_ALERT]
    assert len(degraded_warnings) == 1
    assert degraded_warnings[0]["reason"] == "trial_release_sha_mismatch"
    assert len(alerts) == 1


def test_cr_r3_hardening_gateway_blocks_formal_sell_on_stale_trial_resume(tmp_path):
    """Hardening: when mode='live' and LIVE_TRIAL_ENABLED is off, a stale trial resume row in D1
    (Wei forgot to press pause before switching from trial to formal) MUST NOT accept a formal-mode sell."""
    from services.finlab_execution_gateway import PersistentFinlabExecutionGateway

    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_ref = {"now": now.astimezone(timezone.utc)}

    # Step 1: Trial was opened with resume_trial and NEVER paused.
    trial_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    ctrl, conn = _control_db(trial_env, now_ref, service="gateway")
    ctrl.resume_trial(request_id="hardening-trial-open", actor="admin:wei", reason="trial", trial_authorization_sha256=sha)

    # Step 2: Operator switches live_config.mode='live' and turns LIVE_TRIAL_ENABLED off WITHOUT pressing pause!
    formal_env = {
        **trial_env,
        "LIVE_TRADING_APPROVAL_SCOPE": "formal-2027-01-26",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2027-02-26T23:59:59+08:00",
        "LIVE_GATE_RECEIPT_SHA256": FORMAL_RECEIPT,
    }
    formal_env.pop("LIVE_TRIAL_ENABLED", None)
    formal_env.pop("LIVE_TRIAL_AUTHORIZATION_JSON", None)
    ctrl._env = formal_env
    st = ctrl.state()
    # Latest control row is still the stale trial resume (degraded_sell_only), authorization_kind == 'trial'.
    assert st["status"] == OPEN and st["authorization_kind"] == "trial"
    assert ctrl.closed_reason_for_side("sell", expected_kind="formal") == (
        "live_submission_paused:live_trial_formal_authorization_mismatch"
    )

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-formal-sell")
    placed: list[dict[str, Any]] = []

    class _FakeRealGateway(PersistentFinlabExecutionGateway):
        def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
            return {
                "status": "ready",
                "account_match": True,
                "available_cash": 1_000_000.0,
                "position_shares": 100,
                "held_symbols": ["2330"],
                "exchange": "TSE",
            }

        def submit_leg(self, **kwargs):
            self.assert_live_submission_allowed(
                side=kwargs.get("side"),
                trading_date=kwargs.get("trading_date"),
                expected_kind=kwargs.get("expected_kind"),
            )
            placed.append(kwargs)
            return "brk-formal-sell-001"

        def health(self) -> dict[str, Any]:
            return {"healthy": True}

    gw = _FakeRealGateway(exec_repo, env=formal_env, submission_control=ctrl, now=lambda: now_ref["now"])

    # Build a valid formal-mode sell packet.
    formal_packet, _ = _build_trial_packet(
        env=trial_env,
        auth=auth,
        now=now,
        side="sell",
        symbol="2330",
        shares=50,
        price=100.0,
        key="formal-sell-on-stale-trial-0001",
    )
    formal_packet["approval"] = {"approved_by": "Wei", "scope": "formal-2027-01-26"}
    formal_sig = sign_packet(formal_packet, HMAC_SECRET)

    res_blocked = run_finlab_live_submit(
        packet=formal_packet,
        signature=formal_sig,
        allow_live_submit=True,
        env=formal_env,
        repository=exec_repo,
        gateway=gw,
        risk_loader=lambda: FULL_RISK,
        live_config_loader=lambda: _config(mode="live"),
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda p: {"errors": []},
        now=now_ref["now"],
    )
    assert res_blocked["status"] == "blocked"
    assert res_blocked["reason"] == "live_submission_paused:live_trial_formal_authorization_mismatch"
    assert placed == []

    # Step 3: After Wei presses pause and opens formal mode with resume(), formal sell succeeds!
    ctrl.pause(request_id="hardening-pause-before-formal", actor="admin:wei", reason="end trial")
    ctrl.resume(
        request_id="hardening-formal-open",
        actor="admin:wei",
        reason="go live",
        approval_scope="formal-2027-01-26",
        approval_expires_at="2027-02-26T23:59:59+08:00",
        gate_receipt_sha256=FORMAL_RECEIPT,
    )
    res_ok = run_finlab_live_submit(
        packet=formal_packet,
        signature=formal_sig,
        allow_live_submit=True,
        env=formal_env,
        repository=exec_repo,
        gateway=gw,
        risk_loader=lambda: FULL_RISK,
        live_config_loader=lambda: _config(mode="live"),
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda p: {"errors": []},
        now=now_ref["now"],
    )
    assert res_ok["status"] == "submitted"
    assert len(placed) == 1


def test_cr_r3_s4_bonus_defense_in_depth_mutations(tmp_path):
    """Extra S4 defense-in-depth mutation kills noted by Claude CR r3."""
    auth = _trial_auth()
    sha = trial.trial_authorization_sha256(auth)
    now = _tw(START_DAY, "10:00")
    now_utc = now.astimezone(timezone.utc)

    # (1) Packet validator blocks a trial BUY packet even when degraded_sell_control is active and
    # LIVE_TRIAL_ENABLED is unset (kills mutation removing `side_preview == "sell"` in degraded_disabled_sell).
    unset_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA)
    unset_env.pop("LIVE_TRIAL_ENABLED", None)
    p_buy, s_buy = _build_trial_packet(
        env=_gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA),
        auth=auth,
        now=now,
        side="buy",
        symbol="2330",
        shares=50,
        price=100.0,
        key="s4-bonus-unset-switch-buy",
    )
    errs = validate_execution_packet(
        p_buy,
        signature=s_buy,
        env=unset_env,
        risk_config=FULL_RISK,
        daily_side_order_count=0,
        live_config=_paper_config(),
        fees=FEES,
        now=now_utc,
        service="gateway",
        degraded_sell_control={
            "status": OPEN,
            "authorization_kind": "trial",
            "trial_phase": "degraded_sell_only",
            "reason": "live_trial_disabled",
            "trial_approval_scope": trial.trial_approval_scope(sha),
            "trial_authorization_sha256": sha,
        },
    )
    assert "live_config_mode_not_live" in errs

    # (2) live_market.py blocks a BUY intent when auth was replaced since resume (control is degraded_sell_only).
    replaced_auth = _trial_auth(wei_approval_text="Wei 2nd trial approval")
    ctl_env = _trial_env(replaced_auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA)
    market = GatewayLiveMarket(
        live_config=_paper_config(),
        trading_config=TRADING_CONFIG,
        risk_config=FULL_RISK,
        trading_day_confirmed=True,
        env=ctl_env,
        now=lambda: now_utc,
        submission_state=lambda: {
            "status": OPEN,
            "authorization_kind": "trial",
            "trial_phase": "degraded_sell_only",
            "reason": "trial_authorization_changed_since_resume",
            "trial_approval_scope": trial.trial_approval_scope(sha),
            "trial_authorization_sha256": sha,
        },
    )
    with pytest.raises(LiveMarketUnavailable, match="trial_authorization_changed_since_resume"):
        market.signed_packet(
            {
                "symbol": "2330",
                "side": "buy",
                "requestedShares": 50,
                "maxPrice": 100.0,
                "limitPrice": 100.0,
                "orderLegs": [{"lotType": "odd_lot", "shares": 50, "finlabQuantity": 50, "oddLot": True}],
            },
            "s4-bonus-market-replaced-buy",
            START_DAY,
        )

    # (3) live_intake distinguishes formal vs trial resume rows: trial mode rejects formal control state!
    repo, _ = _repo()
    gw = Gateway(repo)
    out_mismatch = intake.run_live_intake(
        paper_orders=[_trial_order(1, "buy", 50, 100.0, symbol="2330", clock="09:55")],
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=lambda: {
            "status": OPEN,
            "authorization_kind": "formal",
            "last_pause_at": "1970-01-01T00:00:00+00:00",
        },
        market=FakeBroker(cash=1_000_000.0, holdings={}, marks={"2330": 100.0}),
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: 2_000_000.0,
        now=now,
        clock=lambda: now,
        env=_trial_env(auth, STOCKVISION_SOURCE_SHA=CONTROLLER_SHA),
    )
    assert gw.calls == [] and out_mismatch["relayed"] == []

    # (4) Gateway _SUBMIT_LOCK re-checks pause right before degraded sell submit!
    now_ref = {"now": now_utc}
    gw_env = _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=OTHER_SHA)
    gw_ctrl, _ = _control_db(
        _gateway_env(tmp_path, auth, STOCKVISION_SOURCE_SHA=GATEWAY_SHA),
        now_ref,
        service="gateway",
    )
    gw_ctrl.resume_trial(request_id="s4-lock-open", actor="admin:wei", reason="open", trial_authorization_sha256=sha)
    gw_ctrl._env["STOCKVISION_SOURCE_SHA"] = OTHER_SHA

    exec_repo, exec_conn = _exec_repo()
    _seed_system_buy(exec_conn, symbol="2330", shares=100, trade_date=BEFORE_START, key="seed-s4-lock")

    class _PauseBeforeLockGateway(_FakeSubmitGateway):
        def revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
            # Pause arrives right after pre-check and BEFORE _SUBMIT_LOCK!
            gw_ctrl.pause(request_id="s4-mid-flight-pause", actor="admin:wei", reason="stop mid flight")
            return super().revalidate_broker_truth(symbol=symbol)

    lock_gw = _PauseBeforeLockGateway(gw_ctrl, held_symbols=["2330"])
    p_sell, s_sell = _build_trial_packet(
        env=gw_env,
        auth=auth,
        now=now,
        side="sell",
        symbol="2330",
        shares=50,
        price=100.0,
        key="s4-lock-pause-sell-0001",
        degraded_sell_only_reason="trial_release_sha_mismatch",
    )
    res_lock = run_finlab_live_submit(
        packet=p_sell,
        signature=s_sell,
        allow_live_submit=True,
        env=gw_env,
        repository=exec_repo,
        gateway=lock_gw,
        risk_loader=lambda: FULL_RISK,
        live_config_loader=_paper_config,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda p: {"errors": []},
        now=now_ref["now"],
    )
    assert res_lock["status"] == "blocked"
    assert "paused" in res_lock["reason"]
    assert len(lock_gw.submitted) == 0
