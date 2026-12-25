"""Card #926 (832-TR): Fail-closed live trial switch unit & end-to-end integration tests."""

from __future__ import annotations

import copy
import json
import sqlite3
import sys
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
from services.finlab_execution_gateway import LiveSubmissionBlocked  # noqa: E402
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
RELEASE_SHA = "a" * 40
OTHER_SHA = "b" * 40
FORMAL_RECEIPT = "c" * 64
HMAC_SECRET = "unit-test-trial-signing-secret"
START_DAY = "2027-01-15"
END_DAY = "2027-01-19"
BEFORE_START = "2027-01-14"
AFTER_END = "2027-01-20"
APPROVED_AT = "2027-01-14T20:00:00+08:00"


def _trial_auth(**overrides: Any) -> dict[str, Any]:
    auth: dict[str, Any] = {
        "schema_version": trial.SCHEMA_VERSION,
        "start_date": START_DAY,
        "end_date": END_DAY,
        "max_single_order_twd": 5000,
        "max_cumulative_buy_twd": 10000,
        "max_concurrent_symbols": 2,
        "release_sha": RELEASE_SHA,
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
        "STOCKVISION_SOURCE_SHA": RELEASE_SHA,
        "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET,
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.example.test",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-token",
    }
    env.update(overrides)
    return env


def _control_db(env: dict[str, str], now_ref: dict[str, datetime], loader=None):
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
    ({"release_sha": "abc123"}, "trial_authorization_release_sha_invalid"),
    ({"release_sha": "A" * 40}, "trial_authorization_release_sha_invalid"),
    ({"release_sha": "g" * 40}, "trial_authorization_release_sha_invalid"),
    ({"wei_approval_text": ""}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approval_text": "   "}, "trial_authorization_wei_approval_text_invalid"),
    ({"wei_approved_at": "2027-01-14T20:00:00"}, "trial_authorization_wei_approved_at_invalid"),  # naive
    ({"wei_approved_at": "not-a-timestamp"}, "trial_authorization_wei_approved_at_invalid"),
])
def test_invalid_field_values_fail_closed_with_no_defaults(overrides, expected_reason):
    with pytest.raises(trial.TrialAuthorizationError, match=f"^{expected_reason}$"):
        trial.validate_trial_authorization(_trial_auth(**overrides))


def test_missing_or_corrupt_or_unreadable_authorization_fails_closed():
    env_missing = {**_trial_env(), "LIVE_TRIAL_AUTHORIZATION_JSON": ""}
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_missing$"):
        trial.load_trial_authorization(env_missing)

    env_corrupt = {**_trial_env(), "LIVE_TRIAL_AUTHORIZATION_JSON": "{not-json"}
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_read_failed$"):
        trial.load_trial_authorization(env_corrupt)

    def broken_loader():
        raise OSError("secret manager timeout")

    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_read_failed$"):
        trial.load_trial_authorization(_trial_env(), loader=broken_loader)


def test_release_sha_mismatch_or_missing_blocks_orders():
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_release_sha_mismatch$"):
        trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=OTHER_SHA))
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_release_sha_mismatch$"):
        trial.load_trial_authorization(_trial_env(STOCKVISION_SOURCE_SHA=""))


# ---------------------------------------------------------------------------
# 2. Mutual exclusion with formal R4 receipt & R4 G7 compatibility (Rules 1 & 7)
# ---------------------------------------------------------------------------

def test_formal_receipt_and_trial_authorization_cannot_substitute_for_each_other():
    now_ref = {"now": _tw(START_DAY, "09:30").astimezone(timezone.utc)}
    auth = _trial_auth()
    auth_sha = trial.trial_authorization_sha256(auth)

    # 1) Trial auth SHA matching LIVE_GATE_RECEIPT_SHA256 is rejected.
    with pytest.raises(trial.TrialAuthorizationError, match="^trial_authorization_conflicts_with_formal_receipt$"):
        trial.load_trial_authorization(_trial_env(auth, LIVE_GATE_RECEIPT_SHA256=auth_sha))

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
    out = intake.run_live_intake(
        paper_orders=orders,
        live_config=_paper_config(),
        trading_day_confirmed=True,
        submission_state=ctrl.state,
        market=broker,
        repository=repo,
        relay=gw.relay,
        status=lambda k: {"status": "error"},
        fees=FEES,
        risk_config=RISK,
        paper_portfolio_value=lambda o: paper_pv,
        now=now,
        clock=lambda: now,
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
    env = _trial_env()
    now = _tw(BEFORE_START, "10:01")
    now_ref = {"now": now.astimezone(timezone.utc)}
    ctrl, _ = _control_db(env, now_ref)
    ctrl.resume_trial(
        request_id="pre-open",
        actor="admin:wei",
        reason="arm before start",
        trial_authorization_sha256=trial.trial_authorization_sha256(_trial_auth()),
    )
    # Control itself reports PAUSED before start_date.
    assert ctrl.state()["status"] == PAUSED and ctrl.state()["reason"] == "trial_authorization_not_started"
    out, gw, repo, _ = _run_trial_intake(
        orders=[
            _trial_order(1, "buy", 80, 100.0, day=BEFORE_START),
            _trial_order(2, "sell", 40, 100.0, day=BEFORE_START),
        ],
        now=now,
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
) -> tuple[dict[str, Any], str]:
    sha = trial.trial_authorization_sha256(auth)
    trade_date = now.astimezone(TW).date().isoformat()
    lot = "odd_lot" if shares < 1000 else "board_lot"
    qty = shares if lot == "odd_lot" else shares // 1000
    packet = {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": key,
        "trade_date": trade_date,
        "generated_at": now.astimezone(timezone.utc).isoformat(),
        "expires_at": (now.astimezone(timezone.utc) + timedelta(seconds=5)).isoformat(),
        "approval": {
            "approved_by": "Wei",
            "kind": "trial",
            "scope": trial.trial_approval_scope(sha),
            "trial_authorization_sha256": sha,
            "release_sha": auth["release_sha"],
        },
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
        self.held_symbols = list(held_symbols or [])
        self.omit_held = omit_held
        self.submitted: list[dict[str, Any]] = []

    def assert_live_submission_allowed(self, *, side: str | None = None) -> None:
        reason = self.control.closed_reason_for_side(side)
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
    exec_repo, _ = _exec_repo()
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

    def fake_books(packet, *, env, post_fn, max_snapshot_age_ms):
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
    assert packet["approval"]["release_sha"] == RELEASE_SHA
    assert sig

    # Contract validates the trial packet cleanly when mode='paper' + LIVE_TRIAL_ENABLED=1.
    errors = validate_execution_packet(
        packet, signature=sig, env=env, risk_config=FULL_RISK, daily_side_order_count=0,
        live_config=_paper_config(), fees=FEES, now=now,
    )
    assert errors == []

    # Expired market rejects buy packet, but allows sell packet!
    expired_now = _tw(AFTER_END, "10:00").astimezone(timezone.utc)
    expired_market = GatewayLiveMarket(
        live_config=_paper_config(),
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
