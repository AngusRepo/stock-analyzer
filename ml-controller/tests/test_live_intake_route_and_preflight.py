"""Card #964 (W1-W5): Comprehensive tests and mutation kills for:
- W1: POST /live/intake/run auth, LIVE_INTAKE_ENABLED default OFF (0 reads/0 sends),
      execution-DB 90s distributed lease (already_running + expired takeover reconcile-only + next pass normal),
      45s per-pass time cap (reconcile runs, stops starting new orders), sanitized response (counts + reasons only).
- W2: 13:35 close pass (0 new orders, waiting buys resolved incl. Day-1 missing denominator/fees/NAV),
      per-order telemetry (paper_fill_time, live_submit_time, lag_seconds, price_diff, price_diff_bps).
- W3: summary["warnings"] forwarded to Discord + ops log, deduped 1x/day/reason, symbol+shares+reason ONLY.
- W4: Controller trial_authorization_ui_status & resume_trial_deployed (no hash leaked in state).
- W5: tools/live/trial_preflight_check.py checking all 10 items (holdings count ONLY — 0 symbols/amounts/secrets).
"""

from __future__ import annotations

import json
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping
from zoneinfo import ZoneInfo

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CTRL = REPO_ROOT / "ml-controller"
TOOLS_LIVE = REPO_ROOT / "tools" / "live"
for p in (str(ML_CTRL), str(TOOLS_LIVE)):
    if p not in sys.path:
        sys.path.insert(0, p)

from routers import live_intake as live_intake_router  # noqa: E402
from services.execution_submission_control import D1SubmissionControl, GENESIS_SHA256, row_sha256  # noqa: E402
from services.live_intake import D1IntakeRepository, _sha as intake_sha, run_live_intake  # noqa: E402
from services.live_intake_alerts import (  # noqa: E402
    build_intake_warning_discord_payload,
    dispatch_intake_warnings,
    reset_fallback_warning_dedupe,
    sanitize_warning_record,
)
from services.live_intake_lease import D1IntakeLease  # noqa: E402
from services.live_intake_runner import run_live_intake_pass  # noqa: E402
from services.live_paper_reader import PaperDenominatorNotReady  # noqa: E402
from services.live_trial import inspect_trial_authorization_status, trial_authorization_sha256  # noqa: E402
import trial_preflight_check as preflight_mod  # noqa: E402

TW = ZoneInfo("Asia/Taipei")
EXEC_MIGRATIONS = REPO_ROOT / "worker" / "domain-migrations" / "execution"
CTRL_SHA = "a" * 40
GW_SHA = "b" * 40


def _make_exec_db() -> tuple[sqlite3.Connection, Any, Any]:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    for sql_file in sorted(EXEC_MIGRATIONS.glob("*.sql")):
        conn.executescript(sql_file.read_text(encoding="utf-8"))
    lock = threading.Lock()

    def query(sql: str, params: list[Any], timeout: float = 5.0, **kwargs: Any) -> list[dict[str, Any]]:
        with lock:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]

    def execute(sql: str, params: list[Any], timeout: float = 5.0) -> None:
        with lock:
            conn.execute(sql, params)
            conn.commit()

    return conn, query, execute


def _live_config(mode: str = "live") -> dict[str, Any]:
    return {
        "schema_version": "live-config-v1",
        "mode": mode,
        "capital_source": "broker_nav_authoritative_marks",
        "session": {
            "timezone": "Asia/Taipei",
            "continuous_open": "09:00",
            "continuous_close": "13:30",
            "deferred_sell_release": "09:00",
        },
        "freshness": {
            "max_packet_age_seconds": 5,
            "max_broker_truth_age_seconds": 5,
        },
        "pause": {
            "enabled": False,
            "daily_loss_pct": None,
            "cumulative_drawdown_pct": None,
        },
    }


def _fees() -> dict[str, Any]:
    return {"commission": 0.001425, "minCommission": 20}


def _risk_config() -> dict[str, Any]:
    return {"system": {"killSwitch": False}, "order": {"maxSingleOrderValue": 500_000}}


def _trial_auth(**overrides: Any) -> dict[str, Any]:
    base = {
        "schema_version": "live-trial-authorization-v1",
        "start_date": "2027-01-15",
        "end_date": "2027-01-22",
        "max_single_order_twd": 20000,
        "max_cumulative_buy_twd": 50000,
        "max_concurrent_symbols": 2,
        "controller_release_sha": CTRL_SHA,
        "gateway_release_sha": GW_SHA,
        "wei_approval_text": "Wei approves Jan 2027 live trial",
        "wei_approved_at": "2027-01-14T20:00:00+08:00",
    }
    base.update(overrides)
    return base


class _FakeMarket:
    def __init__(self, *, nav_available: bool = True, holdings: dict[str, int] | None = None, cash: float = 1_000_000.0):
        self.nav_available = nav_available
        self.holdings = holdings or {}
        self.cash = cash
        self.account_calls = 0
        self.packet_calls = 0
        self.marks_error = None if nav_available else "marks_unavailable"

    def account(self, business_date: str) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
        self.account_calls += 1
        positions = [{"symbol": sym, "shares": qty, "direction": "Buy"} for sym, qty in self.holdings.items()]
        if not self.nav_available and not positions:
            positions = [{"symbol": "2330", "shares": 100, "direction": "Buy"}]
        payload = {
            "schema_version": "live-account-observation-v1",
            "account_scope": "live:sinopac:test",
            "observed_at": f"{business_date}T09:05:00+08:00",
            "bank_balance": self.cash,
            "settlements": [],
            "positions": positions,
        }
        obs = {**payload, "sha256": intake_sha(payload)}
        if not self.nav_available:
            return obs, {}
        marks = {
            p["symbol"]: {"price": 100.0, "date": business_date, "source": "shioaji_snapshot_last_trade"}
            for p in obs["positions"]
        }
        return obs, marks

    def deferred_sell_price(self, symbol: str) -> float | None:
        return 100.0

    def signed_packet(self, intent: Mapping[str, Any], idempotency_key: str, trade_date: str) -> tuple[dict[str, Any], str]:
        self.packet_calls += 1
        return {
            "idempotency_key": idempotency_key,
            "trade_date": trade_date,
            "expires_at": f"{trade_date}T09:30:00+08:00",
            "intent": dict(intent),
        }, "sig-" + ("d" * 60)


def _open_control(last_pause_at: str = "2027-01-14T00:00:00+00:00") -> dict[str, Any]:
    return {
        "status": "live_submission_open",
        "reason": None,
        "durable_pause": False,
        "authorization_kind": "formal",
        "last_pause_at": last_pause_at,
    }


def _paper_order(oid: int, symbol: str = "2330", side: str = "buy", shares: int = 1000, price: float = 100.0,
                 created_at: str = "2027-01-15 01:05:00") -> dict[str, Any]:
    # 01:05:00 UTC == 09:05:00 TW
    return {
        "id": oid,
        "symbol": symbol,
        "side": side,
        "shares": shares,
        "price": price,
        "source": "auto_ml",
        "created_at": created_at,
    }


# ─── Scenario 1: LIVE_INTAKE_ENABLED unset -> 0 reads, 0 submits, immediate idle ───


def test_s1_switch_unset_zero_reads_zero_submits():
    db_calls = 0
    runner_calls = 0

    def fail_lease():
        nonlocal db_calls
        db_calls += 1
        raise AssertionError("lease DB must not be touched when LIVE_INTAKE_ENABLED is unset")

    def fail_runner(**kwargs: Any) -> dict[str, Any]:
        nonlocal runner_calls
        runner_calls += 1
        raise AssertionError("runner must not be called when LIVE_INTAKE_ENABLED is unset")

    for env in ({}, {"LIVE_INTAKE_ENABLED": ""}, {"LIVE_INTAKE_ENABLED": "0"}, {"LIVE_INTAKE_ENABLED": "false"}):
        res = live_intake_router.execute_live_intake_run(
            env=env,
            lease_factory=fail_lease,
            pass_runner=fail_runner,
        )
        assert res["status"] == "idle"
        assert res["reason"] == "live_intake_disabled"
        assert db_calls == 0
        assert runner_calls == 0
        assert all(v == 0 for v in res["counts"].values())


def test_s1_route_requires_controller_service_token():
    """POST /live/intake/run uses the exact same X-Controller-Token dependency as PR #913 routes."""
    import main as controller_main

    app = FastAPI()
    app.include_router(live_intake_router.router, dependencies=[Depends(controller_main.verify_token)])
    orig_token = controller_main._CONTROLLER_TOKEN
    try:
        controller_main._CONTROLLER_TOKEN = "secret-live-intake-test"
        client = TestClient(app)
        assert client.post("/live/intake/run", json={}).status_code == 401
        assert client.post("/live/intake/run", headers={"X-Controller-Token": "wrong"}, json={}).status_code == 401
        ok = client.post("/live/intake/run", headers={"X-Controller-Token": "secret-live-intake-test"}, json={})
        assert ok.status_code == 200
        body = ok.json()
        assert body["status"] == "idle"
        assert body["reason"] == "live_intake_disabled"
    finally:
        controller_main._CONTROLLER_TOKEN = orig_token


# ─── Scenario 2: Two concurrent requests -> only one executes, second gets already_running ───


def test_s2_concurrent_requests_only_one_runs_second_already_running():
    _, query, execute = _make_exec_db()
    t0 = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    entered = threading.Event()
    release_gate = threading.Event()
    run_count = 0
    results: list[dict[str, Any]] = []

    def slow_runner(**kwargs: Any) -> dict[str, Any]:
        nonlocal run_count
        run_count += 1
        entered.set()
        release_gate.wait(timeout=3.0)
        return {"status": "ok", "recorded": ["paper_orders:1"], "relayed": ["paper_orders:1"],
                "blocked": [], "unknown": [], "deferred": [], "waiting": [], "warnings": []}

    def worker(idx: int) -> None:
        res = live_intake_router.execute_live_intake_run(
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t0, ttl_seconds=90.0),
            pass_runner=slow_runner,
        )
        results.append(res)

    t1 = threading.Thread(target=worker, args=(1,))
    t1.start()
    assert entered.wait(timeout=2.0)

    t2 = threading.Thread(target=worker, args=(2,))
    t2.start()
    t2.join(timeout=2.0)

    release_gate.set()
    t1.join(timeout=2.0)

    assert run_count == 1
    statuses = sorted(r["status"] for r in results)
    assert statuses == ["already_running", "ok"]
    # Response contains ONLY counts & reason codes (zero account/amount/auth hash)
    for r in results:
        assert set(r.keys()) == {
            "status", "mode", "reason", "control", "time_budget_exceeded",
            "remaining_unsent_count", "expired_lease_takeover", "counts",
            "warning_reasons", "duration_ms",
        }


# ─── Scenario 3: Previous pass died mid-flight -> 90s takeover runs reconcile-only (0 new orders), next pass normal ───


def test_s3_dead_holder_90s_takeover_reconcile_only_then_normal_next_pass():
    _, query, execute = _make_exec_db()
    clock = [datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)]  # 09:10:00 TW
    lease_factory = lambda: D1IntakeLease(query=query, execute=execute, now=lambda: clock[0], ttl_seconds=90.0)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: clock[0])

    # Seed an existing UNKNOWN order from the crashed pass + a brand-new Paper order ready to submit.
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": "2027-01-15", "symbol": "2330", "side": "buy",
        "paper_shares": 1000, "live_shares": 1000, "idempotency_key": "live-intake:paper_orders:1",
        "conversion_json": json.dumps(conv), "conversion_sha256": "e" * 64,
        "status": "UNKNOWN", "status_reason": json.dumps({"shares": 1000, "limit_price": 100.0}),
        "sent_on": "2027-01-15",
    })

    # Pass A acquires lease and crashes without releasing!
    acq_a = lease_factory().acquire(holder_id="dead-instance-a")
    assert acq_a.acquired is True and acq_a.expired_takeover is False

    # At +89s: lease NOT expired yet -> already_running
    clock[0] = datetime(2027, 1, 15, 1, 11, 29, tzinfo=timezone.utc)
    before_expiry = live_intake_router.execute_live_intake_run(
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lease_factory,
        pass_runner=lambda **kw: (_ for _ in ()).throw(AssertionError("must not run before 90s")),
    )
    assert before_expiry["status"] == "already_running"

    # At +91s: lease expired -> Pass B takes over in reconcile_only mode!
    clock[0] = datetime(2027, 1, 15, 1, 11, 31, tzinfo=timezone.utc)
    relayed_orders: list[str] = []
    market = _FakeMarket()
    paper_orders = [_paper_order(1), _paper_order(2, symbol="2317")]

    def _run_pass(**kwargs: Any) -> dict[str, Any]:
        return run_live_intake(
            paper_orders=paper_orders,
            live_config=_live_config("live"),
            trading_day_confirmed=True,
            submission_state=_open_control,
            market=market,
            repository=repo,
            relay=lambda pkt, sig: (relayed_orders.append(pkt["idempotency_key"]), {"status": "submitted"})[1],
            status=lambda key: {"status": "ok", "legs": [{"status": "FILLED", "broker_order_id": "BRK-1", "filled_shares": 1000}]},
            fees=_fees(),
            risk_config=_risk_config(),
            paper_portfolio_value=lambda o: 1_000_000.0,
            now=clock[0],
            clock=lambda: clock[0],
            reconcile_only=kwargs["reconcile_only"],
            close_pass=kwargs["close_pass"],
            pass_deadline_seconds=kwargs["pass_deadline_seconds"],
        )

    takeover = live_intake_router.execute_live_intake_run(
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lease_factory,
        pass_runner=_run_pass,
    )
    assert takeover["status"] == "ok"
    assert takeover["mode"] == "reconcile_only"
    assert takeover["expired_lease_takeover"] is True
    assert takeover["counts"]["relayed"] == 1  # reconciled paper_orders:1 -> RELAYED
    assert takeover["counts"]["recorded"] == 0  # 0 new orders recorded
    assert relayed_orders == []  # 0 new orders sent to gateway!
    assert repo.get("paper_orders:1")["status"] == "RELAYED"
    assert repo.get("paper_orders:2") is None

    # Pass C (+1s later): lease was cleanly released to idle -> resumes normal submission!
    clock[0] = datetime(2027, 1, 15, 1, 11, 32, tzinfo=timezone.utc)
    resumed = live_intake_router.execute_live_intake_run(
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lease_factory,
        pass_runner=_run_pass,
    )
    assert resumed["status"] == "ok"
    assert resumed["mode"] == "normal"
    assert resumed["expired_lease_takeover"] is False
    assert resumed["counts"]["recorded"] == 1
    assert resumed["counts"]["relayed"] == 1
    assert relayed_orders == ["live-intake:paper_orders:2"]


# ─── Scenario 4: 45s per-pass time cap -> stops starting new orders, still reconciles submitted ones ───


def test_s4_45s_time_cap_reconciles_existing_and_stops_new_orders():
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)  # 09:10:00 TW
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)

    # Seed one already-submitted UNKNOWN order to prove reconciliation still runs even past 45s.
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": "2027-01-15", "symbol": "2330", "side": "buy",
        "paper_shares": 1000, "live_shares": 1000, "idempotency_key": "live-intake:paper_orders:1",
        "conversion_json": json.dumps(conv), "conversion_sha256": "f" * 64,
        "status": "UNKNOWN", "status_reason": json.dumps({"shares": 1000, "limit_price": 100.0}),
        "sent_on": "2027-01-15",
    })

    # Two already-recorded RECEIVED orders; monotonic clock hits 46.0s right after order #2 is sent!
    for oid, sym in ((2, "2317"), (3, "2454")):
        c = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0,
             "paper_order_time_tw": "2027-01-15T09:05:00+08:00"}
        repo.insert({
            "paper_order_ref": f"paper_orders:{oid}", "trade_date": "2027-01-15", "symbol": sym, "side": "buy",
            "paper_shares": 1000, "live_shares": 1000, "idempotency_key": None,
            "conversion_json": json.dumps(c), "conversion_sha256": f"{oid}" * 64,
            "status": "RECEIVED", "status_reason": None,
        })

    mono_now = [100.0]
    relayed: list[str] = []

    def relay_and_advance(pkt: Mapping[str, Any], sig: str) -> dict[str, Any]:
        relayed.append(str(pkt["idempotency_key"]))
        mono_now[0] = 146.0  # Cross 45s deadline during first order send!
        return {"status": "submitted"}

    summary = run_live_intake(
        paper_orders=[_paper_order(1), _paper_order(2, symbol="2317"), _paper_order(3, symbol="2454"), _paper_order(4, symbol="2308")],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(cash=5_000_000.0),
        repository=repo,
        relay=relay_and_advance,
        status=lambda key: {"status": "ok", "legs": [{"status": "FILLED", "broker_order_id": "B-1", "filled_shares": 1000}]},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=now,
        clock=lambda: now,
        pass_deadline_seconds=45.0,
        monotonic_clock=lambda: mono_now[0],
    )
    assert summary["time_budget_exceeded"] is True
    # Order 1 reconciled -> RELAYED
    assert repo.get("paper_orders:1")["status"] == "RELAYED"
    # Order 2 sent before cap -> RELAYED
    assert relayed == ["live-intake:paper_orders:2"]
    assert repo.get("paper_orders:2")["status"] == "RELAYED"
    # Order 3 NOT started (left RECEIVED in deferred list for next pass!)
    assert repo.get("paper_orders:3")["status"] == "RECEIVED"
    assert "paper_orders:3" in summary["deferred"]
    # W2 telemetry recorded on paper_orders:2!
    reason_payload = json.loads(repo.get("paper_orders:2")["status_reason"])
    assert reason_payload["paper_fill_time"] == "2027-01-15T09:05:00+08:00"
    assert reason_payload["live_submit_time"] == "2027-01-15T09:10:00+08:00"
    assert reason_payload["lag_seconds"] == 300.0
    assert reason_payload["price_diff"] == 0.0
    assert reason_payload["price_diff_bps"] == 0.0


# ─── Scenario 5: 13:35 close pass -> 0 new orders, waiting buys have durable conclusion ───


def test_s5_1335_close_pass_zero_new_orders_and_resolves_waiting_buys():
    _, query, execute = _make_exec_db()
    now_1335_tw = datetime(2027, 1, 15, 5, 35, 0, tzinfo=timezone.utc)  # 13:35:00 TW
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now_1335_tw)

    # Seed 1 UNKNOWN order to verify reconcile still settles it at 13:35
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": "2027-01-15", "symbol": "2330", "side": "buy",
        "paper_shares": 1000, "live_shares": 1000, "idempotency_key": "live-intake:paper_orders:1",
        "conversion_json": json.dumps(conv), "conversion_sha256": "1" * 64,
        "status": "UNKNOWN", "status_reason": json.dumps({"shares": 1000, "limit_price": 100.0}),
        "sent_on": "2027-01-15",
    })

    # Order 2: waiting buy whose paper_order_sizing_v1 never arrived (Day-1 gap!)
    # Order 3: ready buy placed during session, not yet sent before close
    # Order 4: sell placed during session, not yet sent before close -> DEFERRED (never sent at 13:35!)
    orders = [
        _paper_order(1, symbol="2330", side="buy", shares=1000, created_at="2027-01-15 01:05:00"),
        _paper_order(2, symbol="2317", side="buy", shares=500, created_at="2027-01-15 02:00:00"),
        _paper_order(3, symbol="2454", side="buy", shares=200, created_at="2027-01-15 04:00:00"),
        _paper_order(4, symbol="2330", side="sell", shares=500, created_at="2027-01-15 05:20:00"),
    ]
    relayed: list[Any] = []

    def pv(order: Mapping[str, Any]) -> float | None:
        if int(order["id"]) == 2:
            raise PaperDenominatorNotReady("missing")
        return 1_000_000.0

    summary = run_live_intake(
        paper_orders=orders,
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(holdings={"2330": 1000}),
        repository=repo,
        relay=lambda pkt, sig: (relayed.append(pkt), {"status": "submitted"})[1],
        status=lambda key: {"status": "ok", "legs": [{"status": "FILLED", "broker_order_id": "B-1", "filled_shares": 1000}]},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=pv,
        now=now_1335_tw,
        clock=lambda: now_1335_tw,
        system_sellable_shares=lambda sym: 1000 if sym == "2330" else 0,
        close_pass=True,
    )
    assert summary["status"] == "ok"
    assert summary["mode"] == "close"
    assert relayed == []  # 0 new orders!
    assert repo.get("paper_orders:1")["status"] == "RELAYED"  # reconciled!
    # Waiting buy #2 has a durable conclusion (BLOCKED paper_denominator_unavailable)
    row2 = repo.get("paper_orders:2")
    assert row2 is not None and row2["status"] == "BLOCKED"
    assert row2["status_reason"] == "paper_denominator_unavailable"
    # Ready-but-unsent buy #3 concluded as BLOCKED received_buy_not_sent_on_its_day
    row3 = repo.get("paper_orders:3")
    assert row3 is not None and row3["status"] == "BLOCKED"
    assert row3["status_reason"] == "received_buy_not_sent_on_its_day"
    # Unsent sell #4 carried over as DEFERRED (0 sent at 13:35)
    row4 = repo.get("paper_orders:4")
    assert row4 is not None and row4["status"] == "DEFERRED"


def test_s5_1335_close_pass_concludes_day1_nav_unavailable_waiting_buy():
    """Day-1 waiting buy blocked by live_nav_unavailable gets a terminal BLOCKED row at 13:35 close."""
    _, query, execute = _make_exec_db()
    now_1335_tw = datetime(2027, 1, 15, 5, 35, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now_1335_tw)
    relayed: list[Any] = []

    summary = run_live_intake(
        paper_orders=[_paper_order(10, symbol="2330", side="buy", shares=300, created_at="2027-01-15 02:00:00")],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(nav_available=False),
        repository=repo,
        relay=lambda pkt, sig: (relayed.append(pkt), {"status": "submitted"})[1],
        status=lambda key: {"status": "unknown"},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=now_1335_tw,
        clock=lambda: now_1335_tw,
        system_sellable_shares=lambda sym: 1000 if sym == "2330" else 0,
        close_pass=True,
    )
    assert relayed == []
    row10 = repo.get("paper_orders:10")
    assert row10 is not None
    assert row10["status"] == "BLOCKED"
    assert row10["status_reason"] == "live_nav_unavailable"
    assert "paper_orders:10" in summary["blocked"]


# ─── W3: summary["warnings"] forwarded to Discord + ops log, deduped 1x/day/reason, zero account/amount ───


def test_w3_warnings_discord_and_ops_log_deduped_and_sanitized():
    reset_fallback_warning_dedupe()
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)

    discord_sent: list[dict[str, Any]] = []
    ops_logged: list[tuple[str, str, str, dict[str, Any]]] = []

    warnings = [
        {
            "event": "live_intake_sell_blocked",
            "symbol": "2330",
            "shares": 150,
            "reason": "deferred_nothing_to_sell",
            "account_number": "9876-543210",  # MUST BE STRIPPED
            "cash": 999999.0,  # MUST BE STRIPPED
            "notional_twd": 150000.0,  # MUST BE STRIPPED
            "ops_log": True,
        },
        # Duplicate same day + same reason -> must be deduped!
        {
            "event": "live_intake_sell_blocked",
            "symbol": "2330",
            "shares": 150,
            "reason": "deferred_nothing_to_sell",
            "ops_log": True,
        },
        # ops_log=False (already deduped upstream) -> skipped
        {
            "event": "live_intake_nav_unavailable",
            "reason": "live_marks_unavailable",
            "ops_log": False,
        },
    ]
    res = dispatch_intake_warnings(
        warnings,
        today="2027-01-15",
        now=now,
        repository=repo,
        discord_sender=lambda p: (discord_sent.append(p), True)[1],
        ops_log_writer=lambda lvl, cron, msg, meta: (ops_logged.append((lvl, cron, msg, dict(meta))), True)[1],
    )
    assert res == {"discord_sent": 1, "ops_logged": 1, "deduped": 2}
    assert len(discord_sent) == 1
    assert len(ops_logged) == 1

    discord_text = json.dumps(discord_sent[0], ensure_ascii=False)
    ops_text = json.dumps(ops_logged[0], ensure_ascii=False)
    for text in (discord_text, ops_text):
        assert "2330" in text
        assert "150" in text
        assert "deferred_nothing_to_sell" in text
        assert "9876-543210" not in text
        assert "999999" not in text
        assert "150000" not in text

    # Different day -> alerts again!
    res_next_day = dispatch_intake_warnings(
        [warnings[0]],
        today="2027-01-16",
        now=now + timedelta(days=1),
        repository=repo,
        discord_sender=lambda p: (discord_sent.append(p), True)[1],
        ops_log_writer=lambda lvl, cron, msg, meta: (ops_logged.append((lvl, cron, msg, dict(meta))), True)[1],
    )
    assert res_next_day["discord_sent"] == 1
    assert res_next_day["ops_logged"] == 1


# ─── W4: Controller trial_authorization_ui_status & resume_trial_deployed ───


def test_w4_trial_authorization_ui_status_and_deployed_resume():
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()
    auth_sha = trial_authorization_sha256(auth)

    # Missing LIVE_TRIAL_ENABLED & JSON -> invalid with explicit missing_fields
    missing = inspect_trial_authorization_status({}, now=now)
    assert missing["valid"] is False
    assert "LIVE_TRIAL_ENABLED" in missing["missing_fields"]
    assert "LIVE_TRIAL_AUTHORIZATION_JSON" in missing["missing_fields"]
    assert missing["summary"] is None

    # Valid env -> valid=True, exposes ONLY 5 display fields (never hash or wei_approval_text!)
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
    }
    ctrl = D1SubmissionControl(
        query=query,
        execute=execute,
        env=env,
        now=lambda: now,
        broker_state_reader=lambda: {"holdings": {}, "open_orders": []},
    )
    ui_status = ctrl.trial_authorization_ui_status()
    assert ui_status["valid"] is True
    assert ui_status["missing_fields"] == []
    assert ui_status["summary"] == {
        "start_date": "2027-01-15",
        "end_date": "2027-01-22",
        "max_single_order_twd": 20000.0,
        "max_cumulative_buy_twd": 50000.0,
        "max_concurrent_symbols": 2,
    }
    serialized = json.dumps(ui_status, ensure_ascii=False)
    assert auth_sha not in serialized
    assert auth["wei_approval_text"] not in serialized
    assert CTRL_SHA not in serialized

    # Deployed resume opens trial cleanly and records chain receipt (bound to confirmation_code)
    assert ui_status["confirmation_code"] and ui_status["confirmation_code"].startswith("trial-confirm-")
    assert ui_status["confirmation_code"] != auth_sha
    resumed = ctrl.resume_trial_deployed(
        request_id="ui-start-1",
        actor="admin:1",
        reason="admin_ui_start_trial",
        confirmation_code=ui_status["confirmation_code"],
    )
    assert resumed["status"] == "live_submission_open"
    assert resumed["authorization_kind"] == "trial"
    assert resumed["resume_receipt"]["action"] == "resume"

    # After pause, old authorization is revoked -> UI status marks valid=False!
    paused = ctrl.pause(request_id="ui-stop-1", actor="admin:1", reason="admin_return_to_paper")
    assert paused["status"] == "live_submission_paused"
    after_pause = ctrl.trial_authorization_ui_status()
    assert after_pause["valid"] is False
    assert after_pause["confirmation_code"] is None
    assert after_pause["reason"] == "live_trial_authorization_revoked_by_pause"


# ─── W5: Pre-flight 10-item read-only checklist & holdings count-only privacy ───


def _green_preflight_snapshot(*, holdings_positions: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    from services.live_trial import trial_authorization_confirmation_code

    _, query, _ = _make_exec_db()
    chain = query(
        "SELECT sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
        "gate_receipt_sha256,created_at,previous_sha256,row_sha256 "
        "FROM live_submission_control_v1 ORDER BY sequence",
        [],
    )
    auth = _trial_auth()
    code = trial_authorization_confirmation_code(auth)
    return {
        "gateway_scaling": {"min_instances": 1, "max_instances": 1},
        "switches": {
            "LIVE_INTAKE_ENABLED": "1",
            "LIVE_TRIAL_ENABLED": "1",
            "GATEWAY_LIVE_TRIAL_ENABLED": "1",
            "FINLAB_LIVE_SUBMIT_ENABLED": "1",
            "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        },
        "resume_auth": {
            "controller_worker_secret_present": True,
            "admin_email_present": True,
        },
        "trial_authorization": auth,
        "gateway_trial_status": {
            "trial_enabled": True,
            "valid": True,
            "reason": None,
            "release_sha_match": True,
            "confirmation_code": code,
        },
        "release_shas": {"controller": CTRL_SHA, "gateway": GW_SHA},
        "trading_live_config": _live_config("paper"),
        "trading_config": {
            "fees": _fees(),
            "position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 5000, "l5OddLot": 10000, "signal": 60000}},
        },
        "execution_tables": list(preflight_mod.REQUIRED_EXECUTION_TABLES),
        "execution_indexes": list(preflight_mod.REQUIRED_EXECUTION_INDEXES),
        "scheduler_states": {"live-intake": "ENABLED", "live-intake-close": "ENABLED"},
        "control_chain": chain,
        "broker_positions": [] if holdings_positions is None else holdings_positions,
        "broker_open_orders_count": 0,
    }


def test_w5_preflight_all_10_green_and_holdings_count_only_privacy():
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    # First trial start: holdings MUST be 0 to be all_green (SA Ruling #2).
    snap = _green_preflight_snapshot()
    report = preflight_mod.evaluate_trial_preflight(snap, now=now)
    assert report["all_green"] is True
    assert report["pass_count"] == 10
    assert report["total_count"] == 10
    holdings_item = next(c for c in report["checks"] if c["id"] == "broker_holdings_count")
    assert holdings_item["detail"]["holdings_count"] == 0
    assert holdings_item["detail"]["first_trial_start"] is True

    # Privacy guardrail: even when broker_positions contains sensitive fields (e.g. aligned resume after pause),
    # ZERO symbols, ZERO amounts, ZERO account numbers, ZERO approval text appear in output!
    snap_with_pos = _green_preflight_snapshot(
        holdings_positions=[
            {"symbol": "SECRET2330", "shares": 1000, "market_value": 987654, "account": "ACCT-9999"},
        ]
    )
    snap_with_pos["has_prior_trial_resume"] = True
    snap_with_pos["broker_ledger_alignment"] = {
        "aligned": True,
        "can_resume_buys": True,
        "mismatches": [],
        "open_order_mismatches": [],
    }
    report_pos = preflight_mod.evaluate_trial_preflight(snap_with_pos, now=now)
    assert report_pos["all_green"] is True
    dumped = json.dumps(report_pos, ensure_ascii=False) + "\n" + preflight_mod.format_human_report(report_pos)
    assert "SECRET2330" not in dumped
    assert "987654" not in dumped
    assert "ACCT-9999" not in dumped
    assert "Wei approves Jan 2027" not in dumped
    holdings_pos = next(c for c in report_pos["checks"] if c["id"] == "broker_holdings_count")
    assert holdings_pos["detail"]["holdings_count"] == 1


@pytest.mark.parametrize("mutator,expected_fail_id", [
    (lambda s: s["gateway_scaling"].update({"min_instances": 0}), "gateway_min_instances"),
    (lambda s: s["switches"].update({"LIVE_INTAKE_ENABLED": "0"}), "three_switches"),
    (lambda s: s["trial_authorization"].pop("wei_approval_text"), "trial_authorization_fields"),
    (lambda s: s["release_shas"].update({"gateway": "9" * 40}), "release_shas"),
    (lambda s: s["trading_live_config"].update({"mode": "live"}), "trading_live_config"),
    (lambda s: s["trading_config"].pop("fees"), "trading_fees"),
    (lambda s: s["execution_tables"].remove("live_intake_lease_v1"), "execution_migrations"),
    (lambda s: s["scheduler_states"].update({"live-intake": "PAUSED"}), "scheduler_states"),
    (lambda s: s.update({"control_chain": []}), "latest_control_record"),
    (lambda s: s.update({"broker_holdings_count": 1}), "broker_holdings_count"),  # SA #2: >0 on first start -> FAIL
])
def test_w5_preflight_each_of_10_checks_fails_when_violated(mutator, expected_fail_id):
    """Mutation kill: breaking ANY ONE of the 10 checklist items turns all_green False."""
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    snap = _green_preflight_snapshot()
    mutator(snap)
    report = preflight_mod.evaluate_trial_preflight(snap, now=now)
    assert report["all_green"] is False
    failed_ids = [c["id"] for c in report["checks"] if not c["ok"]]
    assert expected_fail_id in failed_ids


# ─── Scenario 8: Explicit mutation kills proving removing each W1/W2/W3 guard turns tests RED ───


def test_s8_mutation_kills_for_w1_w2_w3_guards(monkeypatch):
    # M1: Removing LIVE_INTAKE_ENABLED check would call lease_factory -> caught!
    called = False
    monkeypatch.setattr(live_intake_router, "is_live_intake_enabled", lambda env: True)
    try:
        def _record_lease():
            nonlocal called
            called = True
            raise RuntimeError("boom")
        live_intake_router.execute_live_intake_run(env={}, lease_factory=_record_lease)
        assert called is True, "mutation M1 must reach lease_factory when guard is removed"
    finally:
        monkeypatch.undo()
    # With real guard restored, lease_factory is NOT called.
    called = False
    res = live_intake_router.execute_live_intake_run(env={}, lease_factory=lambda: (_ for _ in ()).throw(AssertionError("called")))
    assert res["status"] == "idle" and called is False

    # M2: Removing 45s cap (pass_deadline_seconds=None) sends BOTH orders instead of stopping after 1st!
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)
    for oid, sym in ((2, "2317"), (3, "2454")):
        c = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
        repo.insert({
            "paper_order_ref": f"paper_orders:{oid}", "trade_date": "2027-01-15", "symbol": sym, "side": "buy",
            "paper_shares": 1000, "live_shares": 1000, "idempotency_key": None,
            "conversion_json": json.dumps(c), "conversion_sha256": f"{oid}" * 64,
            "status": "RECEIVED", "status_reason": None,
        })
    mono_now = [100.0]
    sent_without_cap: list[str] = []
    run_live_intake(
        paper_orders=[_paper_order(2, symbol="2317"), _paper_order(3, symbol="2454")],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(cash=5_000_000.0),
        repository=repo,
        relay=lambda pkt, sig: (sent_without_cap.append(pkt["idempotency_key"]), mono_now.__setitem__(0, 200.0), {"status": "submitted"})[2],
        status=lambda key: {"status": "unknown"},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=now,
        clock=lambda: now,
        pass_deadline_seconds=None,  # Guard removed!
        monotonic_clock=lambda: mono_now[0],
    )
    assert len(sent_without_cap) == 2, "mutation M2 proves 45s cap is what stops the 2nd order"

    # M3: Removing sanitize_warning_record check — verify sanitizer strips account/amount keys
    sanitized = sanitize_warning_record({
        "event": "live_intake_sell_blocked",
        "symbol": "2330",
        "shares": 100,
        "reason": "test_reason",
        "account_id": "SECRET_ACC",
        "amount": 50000,
    })
    assert set(sanitized.keys()) == {"event", "reason", "symbol", "shares"}
    payload = build_intake_warning_discord_payload(sanitized, trading_date="2027-01-15", at=now)
    assert "SECRET_ACC" not in json.dumps(payload)
    assert "50000" not in json.dumps(payload)


# ─── CR r1 Mandatory Fixes F1–F6 Tests & Mutation Kills ─────────────────────


def test_f1_1335_close_pass_still_finalizes_on_lease_takeover_and_1337_retry_idempotent():
    """F1: 13:30 pass dies -> 13:35 close takeover STILL finalizes Day-1 waiting buy (0 new buys); 13:37 retry exits ok."""
    _, query, execute = _make_exec_db()
    t_1330 = datetime(2027, 1, 15, 5, 30, 0, tzinfo=timezone.utc)
    t_1335 = datetime(2027, 1, 15, 5, 35, 0, tzinfo=timezone.utc)
    t_1337 = datetime(2027, 1, 15, 5, 37, 0, tzinfo=timezone.utc)

    # 13:30 pass acquires lease and crashes without releasing it
    lease_1330 = D1IntakeLease(query=query, execute=execute, now=lambda: t_1330, ttl_seconds=90.0)
    acq_1330 = lease_1330.acquire(holder_id="holder-1330")
    assert acq_1330.acquired is True

    # Seed Day-1 waiting buy in RECEIVED state + paper order missing denominator
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: t_1335)
    c = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:901", "trade_date": "2027-01-15", "symbol": "2330", "side": "buy",
        "paper_shares": 1000, "live_shares": 100, "idempotency_key": None,
        "conversion_json": json.dumps(c), "conversion_sha256": "9" * 64,
        "status": "RECEIVED", "status_reason": None,
    })
    relay_calls: list[dict[str, Any]] = []

    class _WaitingReader:
        def orders(self):
            return [_paper_order(901, symbol="2330"), _paper_order(902, symbol="2317")]

        def portfolio_value(self, order):
            if int(order["id"]) == 902:
                raise PaperDenominatorNotReady("paper_denominator_not_ready")
            return 1_000_000.0

    class _OpenCtrl:
        def state(self, **kw):
            return _open_control()

    # 13:35 close pass takes over expired 13:30 lease -> MUST still finalize waiting buys, 0 new orders!
    res_1335 = live_intake_router.execute_live_intake_run(
        mode="close",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t_1335, ttl_seconds=90.0),
        runner_kwargs={
            "now": t_1335,
            "clock": lambda: t_1335,
            "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                {"fees": _fees()} if k == "trading:config" else _risk_config()
            ),
            "read_holiday": lambda k: None,
            "reader": _WaitingReader(),
            "repository": repo,
            "control": _OpenCtrl(),
            "market_factory": lambda **kw: _FakeMarket(cash=5_000_000.0),
            "relay": lambda pkt, sig: (relay_calls.append(dict(pkt)), {"status": "submitted"})[1],
            "status": lambda key: {"status": "unknown"},
            "discord_sender": lambda p: True,
            "ops_log_writer": lambda *a: True,
        },
    )
    assert res_1335["status"] == "ok"
    assert res_1335["mode"] == "close"
    assert res_1335["expired_lease_takeover"] is True
    assert len(relay_calls) == 0, "close pass on takeover must submit 0 new orders"
    assert repo.get("paper_orders:901")["status"] == "BLOCKED"
    assert repo.get("paper_orders:902")["status"] == "BLOCKED"
    assert "paper_denominator_unavailable" in str(repo.get("paper_orders:902")["status_reason"])

    # 13:37 retry after finalized -> idempotent ok, 0 new orders!
    res_1337 = live_intake_router.execute_live_intake_run(
        mode="close",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t_1337, ttl_seconds=90.0),
        runner_kwargs={
            "now": t_1337,
            "clock": lambda: t_1337,
            "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                {"fees": _fees()} if k == "trading:config" else _risk_config()
            ),
            "read_holiday": lambda k: None,
            "reader": _WaitingReader(),
            "repository": repo,
            "control": _OpenCtrl(),
            "market_factory": lambda **kw: _FakeMarket(cash=5_000_000.0),
            "relay": lambda pkt, sig: (relay_calls.append(dict(pkt)), {"status": "submitted"})[1],
            "status": lambda key: {"status": "unknown"},
            "discord_sender": lambda p: True,
            "ops_log_writer": lambda *a: True,
        },
    )
    assert res_1337["status"] == "ok"
    assert res_1337["expired_lease_takeover"] is False
    assert len(relay_calls) == 0


def test_f2_controller_takeover_never_stamps_last_success_at():
    """F2: Only a normal non-takeover completed pass updates live_intake_lease_v1.last_success_at."""
    _, query, execute = _make_exec_db()
    t0 = datetime(2027, 1, 15, 1, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2027, 1, 15, 1, 1, 0, tzinfo=timezone.utc)
    t3 = datetime(2027, 1, 15, 1, 3, 0, tzinfo=timezone.utc)

    # Normal pass at t0 -> stamps last_success_at
    r0 = live_intake_router.execute_live_intake_run(
        mode="normal",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t0, ttl_seconds=90.0),
        pass_runner=lambda **kw: {**{k: [] for k in live_intake_router.SUMMARY_LISTS}, "status": "ok"},
    )
    assert r0["status"] == "ok"
    row_after_t0 = query("SELECT last_success_at FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner'", [])[0]
    assert row_after_t0["last_success_at"] == t0.isoformat()

    # Pass at t1 crashes (lease expires)
    assert D1IntakeLease(query=query, execute=execute, now=lambda: t1, ttl_seconds=90.0).acquire("crash-1").acquired

    # Takeover pass at t3 -> MUST NOT advance last_success_at!
    r3 = live_intake_router.execute_live_intake_run(
        mode="normal",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t3, ttl_seconds=90.0),
        pass_runner=lambda **kw: {**{k: [] for k in live_intake_router.SUMMARY_LISTS}, "status": "ok"},
    )
    assert r3["expired_lease_takeover"] is True
    row_after_t3 = query("SELECT last_success_at FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner'", [])[0]
    assert row_after_t3["last_success_at"] == t0.isoformat(), "takeover must NEVER advance last_success_at"


def test_f3_lease_outage_and_pass_exception_log_error_alert_once_and_release_before_discord(caplog):
    """F3 + lease-before-alert: lease error & pass exception log logger.error + alert once; 2nd pass deduped; lease released before Discord."""
    reset_fallback_warning_dedupe()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    alerts: list[dict[str, Any]] = []

    def _broken_lease():
        raise ConnectionError("d1_down")

    with caplog.at_level("ERROR", logger="routers.live_intake"):
        r1 = live_intake_router.execute_live_intake_run(
            mode="normal",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=_broken_lease,
            runner_kwargs={"now": now},
            discord_sender=lambda p: (alerts.append(p), True)[1],
            ops_log_writer=lambda *a: True,
        )
        r2 = live_intake_router.execute_live_intake_run(
            mode="normal",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=_broken_lease,
            runner_kwargs={"now": now},
            discord_sender=lambda p: (alerts.append(p), True)[1],
            ops_log_writer=lambda *a: True,
        )
    assert r1["status"] == "blocked" and r2["status"] == "blocked"
    assert len(alerts) == 1, "2nd pass with same lease error must be deduped via in-memory fallback"
    assert any("2027-01-15" in rec.message and "live_intake_lease_unavailable" in rec.message for rec in caplog.records)

    # Pass raises after emitting a warning -> preserves accumulated warning + emits error alert, releases lease BEFORE Discord!
    reset_fallback_warning_dedupe()
    _, query, execute = _make_exec_db()
    lease_states_during_discord: list[str] = []
    pass_alerts: list[dict[str, Any]] = []

    def _check_lease_and_send(payload: dict[str, Any]) -> bool:
        rows = query("SELECT state FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner'", [])
        lease_states_during_discord.append(rows[0]["state"] if rows else "missing")
        pass_alerts.append(payload)
        return True

    def _exploding_runner(*, warn=None, **kw):
        if callable(warn):
            warn("live_intake_sell_blocked", {"paper_order_ref": "paper_orders:77", "symbol": "2330", "shares": 100, "reason": "pre_crash_warn"})
        raise RuntimeError("unexpected_boom")

    caplog.clear()
    with caplog.at_level("ERROR", logger="routers.live_intake"):
        e1 = live_intake_router.execute_live_intake_run(
            mode="normal",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: now, ttl_seconds=90.0),
            pass_runner=_exploding_runner,
            runner_kwargs={"now": now},
            discord_sender=_check_lease_and_send,
            ops_log_writer=lambda *a: True,
        )
        e2 = live_intake_router.execute_live_intake_run(
            mode="normal",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: now, ttl_seconds=90.0),
            pass_runner=_exploding_runner,
            runner_kwargs={"now": now},
            discord_sender=_check_lease_and_send,
            ops_log_writer=lambda *a: True,
        )
    assert e1["status"] == "error" and e2["status"] == "error"
    assert len(pass_alerts) == 2, "1st pass emits preserved warning + pass error; 2nd pass dedupes both"
    combined_text = json.dumps(pass_alerts, ensure_ascii=False)
    assert "pre_crash_warn" in combined_text and "2330" in combined_text
    assert "live_intake_run_failed" in combined_text
    assert all(st == "idle" for st in lease_states_during_discord), "lease MUST be released BEFORE Discord dispatch"
    assert any("2027-01-15" in rec.message and "live_intake_run_failed" in rec.message for rec in caplog.records)


def test_f4_alert_dedup_per_order_batching_retry_on_failure_and_unset_webhook_log(caplog):
    """F4: 2 stocks same reason -> both emit; >5 -> 1 batched alert; send fail -> retries next pass; unset webhook -> logger.error."""
    reset_fallback_warning_dedupe()
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 20, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)

    # 1. Two different stocks/orders failing with the SAME reason -> BOTH emit!
    #    AND a second distinct order for the SAME symbol (2330) also emits (order_id in dedup key)!
    sent: list[dict[str, Any]] = []
    w2 = [
        {"event": "live_intake_sell_blocked", "paper_order_ref": "paper_orders:101", "symbol": "2330", "shares": 100, "reason": "stop_loss_gateway_timeout"},
        {"event": "live_intake_sell_blocked", "paper_order_ref": "paper_orders:102", "symbol": "2317", "shares": 200, "reason": "stop_loss_gateway_timeout"},
        {"event": "live_intake_sell_blocked", "paper_order_ref": "paper_orders:103", "symbol": "2330", "shares": 150, "reason": "stop_loss_gateway_timeout"},
    ]
    r_two = dispatch_intake_warnings(w2, today="2027-01-15", now=now, repository=repo, discord_sender=lambda p: (sent.append(p), True)[1], ops_log_writer=lambda *a: True)
    assert r_two["discord_sent"] == 3
    assert "2330" in json.dumps(sent[0]) and "2317" in json.dumps(sent[1]) and "150" in json.dumps(sent[2])

    # Re-sending the exact same 3 orders -> deduped!
    r_dup = dispatch_intake_warnings(w2, today="2027-01-15", now=now, repository=repo, discord_sender=lambda p: (sent.append(p), True)[1], ops_log_writer=lambda *a: True)
    assert r_dup["discord_sent"] == 0 and r_dup["deduped"] == 3

    # 2. >5 alerts in 1 pass -> merged into 1 single combined message listing ALL 6 items!
    batched_sent: list[dict[str, Any]] = []
    w6 = [
        {"event": "live_intake_sell_blocked", "paper_order_ref": f"paper_orders:20{i}", "symbol": f"230{i}", "shares": 10 * i, "reason": "batch_fail", "account_id": "SECRET-ACC", "amount": 99999}
        for i in range(1, 7)
    ]
    r_batch = dispatch_intake_warnings(w6, today="2027-01-15", now=now, repository=repo, discord_sender=lambda p: (batched_sent.append(p), True)[1], ops_log_writer=lambda *a: True)
    assert r_batch["discord_sent"] == 1
    assert len(batched_sent) == 1
    batch_body = json.dumps(batched_sent[0], ensure_ascii=False)
    for i in range(1, 7):
        assert f"230{i}" in batch_body
        assert f"{10 * i}" in batch_body
    assert "SECRET-ACC" not in batch_body and "99999" not in batch_body

    # 3. First send fails -> rolls back dedup -> 2nd pass retries and succeeds!
    attempts = {"count": 0}
    retried_payloads: list[dict[str, Any]] = []

    def _flaky_sender(payload: dict[str, Any]) -> bool:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return False
        retried_payloads.append(payload)
        return True

    w_retry = [{"event": "live_intake_sell_blocked", "paper_order_ref": "paper_orders:301", "symbol": "2454", "shares": 50, "reason": "transient_err"}]
    with caplog.at_level("ERROR", logger="services.live_intake_alerts"):
        r_fail = dispatch_intake_warnings(w_retry, today="2027-01-15", now=now, repository=repo, discord_sender=_flaky_sender, ops_log_writer=lambda *a: True)
        r_ok = dispatch_intake_warnings(w_retry, today="2027-01-15", now=now, repository=repo, discord_sender=_flaky_sender, ops_log_writer=lambda *a: True)
    assert r_fail["discord_sent"] == 0
    assert r_ok["discord_sent"] == 1 and len(retried_payloads) == 1
    assert any("2027-01-15" in rec.message for rec in caplog.records)

    # 4. Unset DISCORD_WEBHOOK_URL -> logs logger.error (date + reason)
    caplog.clear()
    with caplog.at_level("ERROR", logger="services.live_intake_alerts"):
        r_no_hook = dispatch_intake_warnings(
            [{"event": "live_intake_sell_blocked", "paper_order_ref": "paper_orders:401", "symbol": "2881", "shares": 30, "reason": "no_hook_err"}],
            today="2027-01-15",
            now=now,
            repository=repo,
            env={},
            ops_log_writer=lambda *a: True,
        )
    assert r_no_hook["discord_sent"] == 0
    assert any("2027-01-15" in rec.message and "discord_webhook_unconfigured" in rec.message for rec in caplog.records)


def test_f5_resume_trial_requires_worker_hmac_and_matching_confirmation_code(monkeypatch):
    """F5: Bare service token without Worker HMAC or confirmation_code -> 422; swapped auth -> 409; valid flow -> 200."""
    from fastapi import HTTPException
    from routers import finlab as finlab_router
    from services.live_trial import sign_trial_resume_worker_request, trial_authorization_confirmation_code

    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth_v1 = _trial_auth(max_single_order_twd=20000)
    auth_v2 = _trial_auth(max_single_order_twd=30000)
    code_v1 = trial_authorization_confirmation_code(auth_v1)
    code_v2 = trial_authorization_confirmation_code(auth_v2)
    assert code_v1 != code_v2
    assert code_v1 != trial_authorization_sha256(auth_v1)

    worker_secret = "dedicated-worker-trial-hmac-secret-v1"
    active_env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v1),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
        "ML_CONTROLLER_SECRET": "service-token-not-worker-secret",
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }
    monkeypatch.setattr(
        finlab_router,
        "D1SubmissionControl",
        lambda env=None: D1SubmissionControl(
            query=query,
            execute=execute,
            env=env if env is not None else active_env,
            now=lambda: now,
            broker_state_reader=lambda: {"holdings": {}, "open_orders": []},
        ),
    )

    # 1. Bare service token call (no confirmation_code, no Worker HMAC) -> 422
    with pytest.raises(HTTPException) as exc1:
        finlab_router.resume_trial_live(
            {"request_id": "req-1", "actor": "svc", "reason": "unauth", "use_deployed_authorization": True},
            headers={},
            env=active_env,
            now=now,
        )
    assert exc1.value.status_code == 422

    # 2. Has confirmation_code but missing Worker HMAC -> 422
    with pytest.raises(HTTPException) as exc2:
        finlab_router.resume_trial_live(
            {"request_id": "req-2", "actor": "svc", "reason": "unauth", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers={},
            env=active_env,
            now=now,
        )
    assert exc2.value.status_code == 422

    # 3. LIVE_TRIAL_RESUME_WORKER_SECRET unset on controller -> fail-closed 422
    env_no_secret = {k: v for k, v in active_env.items() if k != "LIVE_TRIAL_RESUME_WORKER_SECRET"}
    sig_headers = sign_trial_resume_worker_request(secret=worker_secret, request_id="req-3", confirmation_code=code_v1, actor="admin:1", timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as exc3:
        finlab_router.resume_trial_live(
            {"request_id": "req-3", "actor": "admin:1", "reason": "ui", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers=sig_headers,
            env=env_no_secret,
            now=now,
        )
    assert exc3.value.status_code == 422

    # 4. Expired timestamp (>300s skew) -> 422
    stale_headers = sign_trial_resume_worker_request(secret=worker_secret, request_id="req-4", confirmation_code=code_v1, actor="admin:1", timestamp=int(now.timestamp()) - 600)
    with pytest.raises(HTTPException) as exc4:
        finlab_router.resume_trial_live(
            {"request_id": "req-4", "actor": "admin:1", "reason": "ui", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers=stale_headers,
            env=active_env,
            now=now,
        )
    assert exc4.value.status_code == 422

    # 5. Authorization swapped between UI view (v1) and submit (v2 deployed) -> 409 rejected!
    env_swapped = {**active_env, "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v2)}
    sig_v1 = sign_trial_resume_worker_request(secret=worker_secret, request_id="req-5", confirmation_code=code_v1, actor="admin:1", timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as exc5:
        finlab_router.resume_trial_live(
            {"request_id": "req-5", "actor": "admin:1", "reason": "ui", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers=sig_v1,
            env=env_swapped,
            now=now,
        )
    assert exc5.value.status_code == 409
    assert exc5.value.detail == "trial_authorization_confirmation_code_mismatch"

    # 6. Full valid flow (matching confirmation_code + valid Worker HMAC binding actor within skew) -> succeeds!
    sig_ok = sign_trial_resume_worker_request(secret=worker_secret, request_id="req-6", confirmation_code=code_v1, actor="admin:1", timestamp=int(now.timestamp()))
    ok_res = finlab_router.resume_trial_live(
        {"request_id": "req-6", "actor": "admin:1", "reason": "admin_ui_start_trial", "use_deployed_authorization": True, "confirmation_code": code_v1},
        headers=sig_ok,
        env=active_env,
        now=now,
    )
    assert ok_res["status"] == "live_submission_open"
    assert ok_res["authorization_kind"] == "trial"


def test_f6_preflight_never_uses_local_env_fallback_and_enforces_strict_checks(monkeypatch):
    """F6: Deployed service empty + local env populated -> FAIL; missing relay/max_instances/pause -> FAIL; Secret via controller status -> PASS."""
    from services.live_trial import trial_authorization_confirmation_code

    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()

    # 1. Local env fully populated, deployed Cloud Run returns empty -> MUST FAIL (zero local fallback!)
    monkeypatch.setenv("LIVE_INTAKE_ENABLED", "1")
    monkeypatch.setenv("LIVE_TRIAL_ENABLED", "1")
    monkeypatch.setenv("FINLAB_LIVE_SUBMIT_ENABLED", "1")
    monkeypatch.setenv("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED", "1")
    monkeypatch.setenv("CONTROLLER_RELEASE_SHA", CTRL_SHA)
    monkeypatch.setenv("GATEWAY_RELEASE_SHA", GW_SHA)
    monkeypatch.setenv("LIVE_TRIAL_AUTHORIZATION_JSON", json.dumps(auth))
    monkeypatch.setattr(preflight_mod, "_run_gcloud_json", lambda args: {})

    snap_empty_deployed = preflight_mod.collect_live_readonly_snapshot()
    assert snap_empty_deployed["switches"]["LIVE_INTAKE_ENABLED"] is None
    assert snap_empty_deployed["switches"]["LIVE_TRIAL_ENABLED"] is None
    assert snap_empty_deployed["switches"]["FINLAB_LIVE_SUBMIT_ENABLED"] is None
    assert snap_empty_deployed["switches"]["EXECUTION_GATEWAY_LIVE_RELAY_ENABLED"] is None
    assert snap_empty_deployed["release_shas"] == {"controller": "", "gateway": ""}
    assert "trial_authorization" not in snap_empty_deployed
    report_empty = preflight_mod.evaluate_trial_preflight(snap_empty_deployed, now=now)
    assert report_empty["all_green"] is False
    failed_empty = {c["id"] for c in report_empty["checks"] if not c["ok"]}
    assert {"gateway_min_instances", "three_switches", "trial_authorization_fields", "release_shas"} <= failed_empty

    # 2. Strict check mutations: unset EXECUTION_GATEWAY_LIVE_RELAY_ENABLED, unset max_instances, pause.enabled=True -> ALL FAIL
    for mutator, expected_id in [
        (lambda s: s["switches"].pop("EXECUTION_GATEWAY_LIVE_RELAY_ENABLED"), "three_switches"),
        (lambda s: s["gateway_scaling"].update({"max_instances": None}), "gateway_min_instances"),
        (lambda s: s["gateway_scaling"].update({"max_instances": 2}), "gateway_min_instances"),
        (lambda s: s["trading_live_config"]["pause"].update({"enabled": True}), "trading_live_config"),
        (lambda s: s.update({"trading_live_config": None}), "trading_live_config"),
    ]:
        snap = _green_preflight_snapshot()
        mutator(snap)
        rep = preflight_mod.evaluate_trial_preflight(snap, now=now)
        assert rep["all_green"] is False
        assert expected_id in {c["id"] for c in rep["checks"] if not c["ok"]}

    # 3. Secret-mounted authorization verified via controller status + confirmation_code (never prints auth content)
    snap_secret = _green_preflight_snapshot()
    snap_secret.pop("trial_authorization")
    snap_secret["controller_trial_status"] = {
        "trial_enabled": True,
        "valid": True,
        "missing_fields": [],
        "reason": None,
        "confirmation_code": trial_authorization_confirmation_code(auth),
        "summary": {
            "start_date": auth["start_date"],
            "end_date": auth["end_date"],
            "max_single_order_twd": auth["max_single_order_twd"],
            "max_cumulative_buy_twd": auth["max_cumulative_buy_twd"],
            "max_concurrent_symbols": auth["max_concurrent_symbols"],
        },
    }
    snap_secret["gateway_trial_sha_verified"] = True
    rep_secret = preflight_mod.evaluate_trial_preflight(snap_secret, now=now)
    assert rep_secret["all_green"] is True
    assert auth["wei_approval_text"] not in json.dumps(rep_secret, ensure_ascii=False)
    # Missing confirmation_code -> FAIL!
    snap_secret["controller_trial_status"]["confirmation_code"] = None
    rep_no_code = preflight_mod.evaluate_trial_preflight(snap_secret, now=now)
    assert rep_no_code["all_green"] is False
    assert "trial_authorization_fields" in {c["id"] for c in rep_no_code["checks"] if not c["ok"]}


def test_pass_budget_starts_before_config_and_paper_order_reads():
    """Non-blocking suggestion: 45s pass budget starts at start of run_live_intake_pass (including config + paper-order reads)."""
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)
    c = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:555", "trade_date": "2027-01-15", "symbol": "2330", "side": "buy",
        "paper_shares": 1000, "live_shares": 100, "idempotency_key": None,
        "conversion_json": json.dumps(c), "conversion_sha256": "5" * 64,
        "status": "RECEIVED", "status_reason": None,
    })
    mono_t = [100.0]

    class _SlowReader:
        def orders(self):
            mono_t[0] += 46.0  # Paper order read alone consumes 46s (> 45s budget!)
            return [_paper_order(555, symbol="2330")]

        def portfolio_value(self, o):
            return 1_000_000.0

    class _OpenCtrl:
        def state(self, **kw):
            return _open_control()

    relayed: list[Any] = []
    res = run_live_intake_pass(
        allow_live_submit=True,
        now=now,
        clock=lambda: now,
        env={"LIVE_INTAKE_ENABLED": "1"},
        kv_json=lambda k: _live_config("live") if k == "trading:live_config" else (
            {"fees": _fees()} if k == "trading:config" else _risk_config()
        ),
        read_holiday=lambda k: None,
        reader=_SlowReader(),
        repository=repo,
        control=_OpenCtrl(),
        market_factory=lambda **kw: _FakeMarket(cash=5_000_000.0),
        relay=lambda pkt, sig: (relayed.append(pkt), {"status": "submitted"})[1],
        status=lambda key: {"status": "unknown"},
        pass_deadline_seconds=45.0,
        monotonic_clock=lambda: mono_t[0],
        dispatch_warnings=False,
    )
    assert res["time_budget_exceeded"] is True
    assert res["status"] == "timeout"
    assert res["remaining_unsent_count"] == 1
    assert len(relayed) == 0, "slow paper-order read exceeding 45s budget must stop new order submission"


# ─── CR r2 (R1–R5) & SA Mandatory Rulings (#1–#3) + Non-Blocking Improvements ───


def test_r1_sa1_raw_trial_authorization_sha256_http_entry_removed_returns_422_zero_rows(monkeypatch):
    """R1 + SA #1: Passing raw trial_authorization_sha256 (even with service token & valid SHA) -> 422, 0 rows written."""
    from fastapi import HTTPException
    from routers import finlab as finlab_router
    from services.live_trial import sign_trial_resume_worker_request, trial_authorization_confirmation_code

    conn, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()
    auth_sha = trial_authorization_sha256(auth)
    code = trial_authorization_confirmation_code(auth)
    worker_secret = "dedicated-r1-worker-secret"
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
        "ML_CONTROLLER_SECRET": "svc-token-distinct",
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }
    monkeypatch.setattr(
        finlab_router,
        "D1SubmissionControl",
        lambda env=None: D1SubmissionControl(
            query=query, execute=execute, env=env if env is not None else {},
            now=lambda: now, broker_state_reader=lambda: {"holdings": {}, "open_orders": []},
        ),
    )
    rows_before = conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]

    # Case A: bare raw SHA only -> 422, 0 rows written
    with pytest.raises(HTTPException) as exc_a:
        finlab_router.resume_trial_live(
            {"request_id": "r1-raw-1", "actor": "svc", "reason": "bypass", "trial_authorization_sha256": auth_sha},
            headers={},
            env=env,
            now=now,
        )
    assert exc_a.value.status_code == 422
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_before

    # Case B: raw SHA PLUS valid confirmation_code PLUS valid Worker HMAC -> STILL 422 (extra field forbidden!), 0 rows!
    sig = sign_trial_resume_worker_request(secret=worker_secret, request_id="r1-raw-2", confirmation_code=code, actor="admin:wei", timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as exc_b:
        finlab_router.resume_trial_live(
            {
                "request_id": "r1-raw-2",
                "actor": "admin:wei",
                "reason": "mixed",
                "use_deployed_authorization": True,
                "confirmation_code": code,
                "trial_authorization_sha256": auth_sha,
            },
            headers=sig,
            env=env,
            now=now,
        )
    assert exc_b.value.status_code == 422
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_before


def test_r2_e2e_three_passes_two_blocked_sells_discord_fail_then_succeed_zero_duplicates():
    """R2 E2E via execute_live_intake_run across 3 passes:
    2 stop-loss sells (2330, 2317) blocked by gateway ->
    Pass 1 Discord fails -> Pass 2 Discord succeeds delivering BOTH stocks -> Pass 3 sends 0 duplicates!
    """
    reset_fallback_warning_dedupe()
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc)  # 10:00 TW
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)

    for oid, sym in ((801, "2330"), (802, "2317")):
        conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
        repo.insert({
            "paper_order_ref": f"paper_orders:{oid}",
            "trade_date": "2027-01-15",
            "symbol": sym,
            "side": "sell",
            "paper_shares": 1000,
            "live_shares": 1000,
            "idempotency_key": None,
            "conversion_json": json.dumps(conv),
            "conversion_sha256": f"{oid:064d}",
            "status": "RECEIVED",
            "status_reason": None,
        })

    # Seed system buy legs so sell guard permits sending both 2330 & 2317.
    for sym in ("2330", "2317"):
        execute(
            "INSERT INTO broker_execution_intents (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,"
            "packet_hash,approval_scope,requested_shares,limit_price,intent_json,packet_json) "
            "VALUES (?,?,1,'2027-01-14',?,'buy','FILLED',?,'scope',1000,100.0,'{}','{}')",
            [f"int-{sym}", f"key-buy-{sym}", sym, "a" * 64],
        )
        execute(
            "INSERT INTO broker_execution_legs (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,"
            "broker_quantity,status,broker_order_id,filled_shares) VALUES (?,?, 'L1', ?, 'board_lot', 1000, 1, 'FILLED', ?, 1000)",
            [f"leg-{sym}", f"int-{sym}", f"tag-{sym}", f"brk-{sym}"],
        )

    class _TwoSellReader:
        def orders(self):
            return []

        def portfolio_value(self, o):
            return 1_000_000.0

    class _OpenCtrl:
        def state(self, **kw):
            return _open_control()

    def _run_pass(pass_idx: int, discord_fn):
        return live_intake_router.execute_live_intake_run(
            mode="normal",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: now + timedelta(minutes=pass_idx)),
            discord_sender=discord_fn,
            ops_log_writer=lambda lvl, cron, msg, meta: True,
            runner_kwargs={
                "now": now + timedelta(minutes=pass_idx),
                "clock": lambda: now + timedelta(minutes=pass_idx),
                "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                    {"fees": _fees()} if k == "trading:config" else _risk_config()
                ),
                "read_holiday": lambda k: None,
                "reader": _TwoSellReader(),
                "repository": repo,
                "control": _OpenCtrl(),
                "market_factory": lambda **kw: _FakeMarket(holdings={"2330": 1000, "2317": 1000}),
                # Gateway policy-blocks both stop-loss sells before reservation!
                "relay": lambda pkt, sig: {
                    "status": "blocked",
                    "reason": "risk_max_price_deviation",
                    "blocked_before_reservation": True,
                },
                "status": lambda key: {"status": "unknown"},
            },
        )

    # Pass 1: Discord fails (returns False) -> both sells settled DEFERRED, warnings persisted for retry!
    pass1_attempts: list[dict[str, Any]] = []
    res1 = _run_pass(0, lambda payload: (pass1_attempts.append(payload), False)[1])
    assert res1["status"] == "ok"
    assert len(pass1_attempts) == 2

    # Pass 2: Discord recovers -> BOTH stocks (2330 and 2317) delivered!
    pass2_delivered: list[dict[str, Any]] = []
    res2 = _run_pass(1, lambda payload: (pass2_delivered.append(payload), True)[1])
    assert res2["status"] == "ok"
    assert len(pass2_delivered) == 2
    dumped_p2 = json.dumps(pass2_delivered, ensure_ascii=False)
    assert "2330" in dumped_p2 and "2317" in dumped_p2

    # Pass 3: 0 duplicates!
    pass3_delivered: list[dict[str, Any]] = []
    res3 = _run_pass(2, lambda payload: (pass3_delivered.append(payload), True)[1])
    assert res3["status"] == "ok"
    assert len(pass3_delivered) == 0


def test_r3_time_budget_exceeded_with_unsent_sell_not_success_and_zero_remaining_is_ok():
    """R3: 46s paper-order read with 1 unsent sell -> status=timeout, last_success_at NOT updated;
    46s pass with 0 remaining orders -> status=ok, last_success_at IS updated!
    """
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)
    lease = D1IntakeLease(query=query, execute=execute, now=lambda: now)

    # Case A: 46s paper-order read with 1 unsent sell -> timeout, last_success_at stays None!
    mono_a = [10.0]

    class _SlowSellReader:
        def orders(self):
            mono_a[0] += 46.0
            return [_paper_order(901, side="sell", symbol="2330")]

        def portfolio_value(self, o):
            return 1_000_000.0

    class _OpenCtrl:
        def state(self, **kw):
            return _open_control()

    res_a = live_intake_router.execute_live_intake_run(
        mode="normal",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: lease,
        pass_deadline_seconds=45.0,
        monotonic_clock=lambda: mono_a[0],
        discord_sender=lambda p: True,
        ops_log_writer=lambda *a: True,
        runner_kwargs={
            "now": now,
            "clock": lambda: now,
            "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                {"fees": _fees()} if k == "trading:config" else _risk_config()
            ),
            "read_holiday": lambda k: None,
            "reader": _SlowSellReader(),
            "repository": repo,
            "control": _OpenCtrl(),
            "market_factory": lambda **kw: _FakeMarket(holdings={"2330": 1000}),
            "relay": lambda pkt, sig: {"status": "submitted"},
            "status": lambda key: {"status": "unknown"},
        },
    )
    assert res_a["status"] == "timeout"
    assert res_a["time_budget_exceeded"] is True
    assert res_a["remaining_unsent_count"] == 1
    lease_rows_a = query("SELECT last_success_at FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner'", [])
    assert lease_rows_a and lease_rows_a[0]["last_success_at"] is None, "timeout with remaining unsent order MUST NOT update last_success_at"

    # Case B: 46s elapsed with 0 remaining unsent orders -> ok, last_success_at IS updated!
    mono_b = [100.0]

    class _SlowEmptyReader:
        def orders(self):
            mono_b[0] += 46.0
            return []

        def portfolio_value(self, o):
            return 1_000_000.0

    res_b = live_intake_router.execute_live_intake_run(
        mode="normal",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: now + timedelta(minutes=1)),
        pass_deadline_seconds=45.0,
        monotonic_clock=lambda: mono_b[0],
        discord_sender=lambda p: True,
        ops_log_writer=lambda *a: True,
        runner_kwargs={
            "now": now + timedelta(minutes=1),
            "clock": lambda: now + timedelta(minutes=1),
            "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                {"fees": _fees()} if k == "trading:config" else _risk_config()
            ),
            "read_holiday": lambda k: None,
            "reader": _SlowEmptyReader(),
            "repository": repo,
            "control": _OpenCtrl(),
            "market_factory": lambda **kw: _FakeMarket(holdings={}),
            "relay": lambda pkt, sig: {"status": "submitted"},
            "status": lambda key: {"status": "unknown"},
        },
    )
    assert res_b["status"] == "ok"
    assert res_b["time_budget_exceeded"] is True
    assert res_b["remaining_unsent_count"] == 0
    lease_rows_b = query("SELECT last_success_at FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner'", [])
    assert lease_rows_b and lease_rows_b[0]["last_success_at"] is not None, "0 remaining unsent orders must still count as success"


def test_r4_preflight_checks_all_three_gateway_conditions_and_secret_presence():
    """R4: All 3 gateway-side failure cases -> FAIL; matching gateway + controller -> PASS."""
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)

    # 1. Gateway LIVE_TRIAL_ENABLED=False -> FAIL
    snap_gw_off = _green_preflight_snapshot()
    snap_gw_off["gateway_trial_status"]["trial_enabled"] = False
    snap_gw_off["gateway_trial_status"]["valid"] = False
    rep1 = preflight_mod.evaluate_trial_preflight(snap_gw_off, now=now)
    assert rep1["all_green"] is False
    failed1 = {c["id"]: c["reason"] for c in rep1["checks"] if not c["ok"]}
    assert "three_switches" in failed1 and "release_shas" in failed1

    # 2. Gateway release SHA mismatch (even if secret is mounted) -> FAIL
    snap_gw_sha = _green_preflight_snapshot()
    snap_gw_sha["gateway_trial_status"]["release_sha_match"] = False
    snap_gw_sha["gateway_trial_status"]["valid"] = False
    snap_gw_sha["gateway_trial_status"]["reason"] = "trial_release_sha_mismatch"
    rep2 = preflight_mod.evaluate_trial_preflight(snap_gw_sha, now=now)
    assert rep2["all_green"] is False
    failed2 = {c["id"]: c["reason"] for c in rep2["checks"] if not c["ok"]}
    assert failed2.get("release_shas") == "gateway_release_sha_mismatch"

    # 3. Gateway confirmation_code != controller confirmation_code -> FAIL
    snap_gw_code = _green_preflight_snapshot()
    snap_gw_code["gateway_trial_status"]["confirmation_code"] = "trial-confirm-" + ("0" * 24)
    rep3 = preflight_mod.evaluate_trial_preflight(snap_gw_code, now=now)
    assert rep3["all_green"] is False
    failed3 = {c["id"]: c["reason"] for c in rep3["checks"] if not c["ok"]}
    assert failed3.get("release_shas") == "gateway_controller_confirmation_code_mismatch"

    # 4. Missing gateway_trial_status altogether -> FAIL closed!
    snap_no_gw = _green_preflight_snapshot()
    snap_no_gw.pop("gateway_trial_status")
    rep4 = preflight_mod.evaluate_trial_preflight(snap_no_gw, now=now)
    assert rep4["all_green"] is False
    assert "release_shas" in {c["id"] for c in rep4["checks"] if not c["ok"]}

    # 5. Missing LIVE_TRIAL_RESUME_WORKER_SECRET or ADMIN_EMAIL -> FAIL (never logs values)
    snap_no_sec = _green_preflight_snapshot()
    snap_no_sec["resume_auth"]["controller_worker_secret_present"] = False
    rep5 = preflight_mod.evaluate_trial_preflight(snap_no_sec, now=now)
    assert rep5["all_green"] is False
    assert {c["id"]: c["reason"] for c in rep5["checks"] if not c["ok"]}.get("three_switches") == "live_trial_resume_worker_secret_missing"

    snap_no_admin = _green_preflight_snapshot()
    snap_no_admin["resume_auth"]["admin_email_present"] = False
    rep6 = preflight_mod.evaluate_trial_preflight(snap_no_admin, now=now)
    assert rep6["all_green"] is False
    assert {c["id"]: c["reason"] for c in rep6["checks"] if not c["ok"]}.get("three_switches") == "admin_email_missing"


def test_r5_mode_close_rejected_before_continuous_close_without_mutating_orders():
    """R5: Calling mode=close at 09:15 TW or 13:29 TW is rejected without reading or mutating any order;
    calling mode=close at 13:35 TW closes normally!
    """
    _, query, execute = _make_exec_db()
    day = "2027-01-15"
    t_0915 = datetime(2027, 1, 15, 1, 15, 0, tzinfo=timezone.utc)  # 09:15 TW
    t_1329 = datetime(2027, 1, 15, 5, 29, 0, tzinfo=timezone.utc)  # 13:29 TW
    t_1335 = datetime(2027, 1, 15, 5, 35, 0, tzinfo=timezone.utc)  # 13:35 TW
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: t_0915)
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    repo.insert({
        "paper_order_ref": "paper_orders:701",
        "trade_date": day,
        "symbol": "2330",
        "side": "sell",
        "paper_shares": 1000,
        "live_shares": 1000,
        "idempotency_key": None,
        "conversion_json": json.dumps(conv),
        "conversion_sha256": "7" * 64,
        "status": "RECEIVED",
        "status_reason": None,
    })

    reader_calls = 0

    class _CountingReader:
        def orders(self):
            nonlocal reader_calls
            reader_calls += 1
            return []

        def portfolio_value(self, o):
            return 1_000_000.0

    class _OpenCtrl:
        def state(self, **kw):
            return _open_control()

    for early_t in (t_0915, t_1329):
        res_early = live_intake_router.execute_live_intake_run(
            mode="close",
            env={"LIVE_INTAKE_ENABLED": "1"},
            lease_factory=lambda t=early_t: D1IntakeLease(query=query, execute=execute, now=lambda: t),
            discord_sender=lambda p: True,
            ops_log_writer=lambda *a: True,
            runner_kwargs={
                "now": early_t,
                "clock": lambda t=early_t: t,
                "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                    {"fees": _fees()} if k == "trading:config" else _risk_config()
                ),
                "read_holiday": lambda k: None,
                "reader": _CountingReader(),
                "repository": repo,
                "control": _OpenCtrl(),
                "market_factory": lambda **kw: _FakeMarket(holdings={"2330": 1000}),
                "relay": lambda pkt, sig: {"status": "submitted"},
                "status": lambda key: {"status": "unknown"},
            },
        )
        assert res_early["status"] == "blocked"
        assert res_early["reason"] == "close_pass_before_continuous_close"
        assert reader_calls == 0, "early mode=close MUST NOT read paper_orders"
        assert repo.get("paper_orders:701")["status"] == "RECEIVED", "early mode=close MUST NOT mutate order status"

    # At 13:35 TW (>= 13:30 continuous_close) -> closes normally!
    res_1335 = live_intake_router.execute_live_intake_run(
        mode="close",
        env={"LIVE_INTAKE_ENABLED": "1"},
        lease_factory=lambda: D1IntakeLease(query=query, execute=execute, now=lambda: t_1335),
        discord_sender=lambda p: True,
        ops_log_writer=lambda *a: True,
        runner_kwargs={
            "now": t_1335,
            "clock": lambda: t_1335,
            "kv_json": lambda k: _live_config("live") if k == "trading:live_config" else (
                {"fees": _fees()} if k == "trading:config" else _risk_config()
            ),
            "read_holiday": lambda k: None,
            "reader": _CountingReader(),
            "repository": repo,
            "control": _OpenCtrl(),
            "market_factory": lambda **kw: _FakeMarket(holdings={"2330": 1000}),
            "relay": lambda pkt, sig: {"status": "submitted"},
            "status": lambda key: {"status": "unknown"},
        },
    )
    assert res_1335["status"] == "ok"
    assert res_1335["mode"] == "close"
    assert repo.get("paper_orders:701")["status"] == "DEFERRED"


def test_sa2_sa3_first_start_requires_zero_holdings_and_resume_after_pause_requires_alignment(monkeypatch):
    """SA #2 & SA #3:
    - First trial start: holdings > 0 OR unreadable -> UI disabled + controller 409 (0 rows written).
    - Resume after pause: reuses live_position_alignment.check_broker_ledger_alignment; mismatch or open-order
      mismatch -> 409 with exact mismatches/open_order_mismatches; after align_ledger_with_broker -> succeeds!
    """
    from fastapi import HTTPException
    from routers import finlab as finlab_router
    from services.live_position_alignment import align_ledger_with_broker
    from services.live_trial import sign_trial_resume_worker_request, trial_authorization_confirmation_code

    conn, query, execute = _make_exec_db()
    now_v1 = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth_v1 = _trial_auth(wei_approved_at="2027-01-14T20:00:00+08:00")
    code_v1 = trial_authorization_confirmation_code(auth_v1)
    worker_secret = "sa23-worker-secret"
    env_v1 = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v1),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
        "ML_CONTROLLER_SECRET": "svc-token-sa23",
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }

    broker_state: dict[str, Any] = {"holdings": {"2330": 1000}, "open_orders": []}
    now_ref = {"now": now_v1}
    active_env = {"env": env_v1}
    monkeypatch.setattr(
        finlab_router,
        "D1SubmissionControl",
        lambda env=None: D1SubmissionControl(
            query=query,
            execute=execute,
            env=env if env is not None else active_env["env"],
            now=lambda: now_ref["now"],
            broker_state_reader=lambda: broker_state["val"] if "val" in broker_state else broker_state,
        ),
    )

    # SA #2a + CR r3 F2: submission-state stays fast & broker-free; dedicated trial-broker-check reports holdings > 0,
    # and resume-trial returns 409 (0 new rows).
    rows_before = conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]
    ui_held = finlab_router.submission_state_route()
    assert ui_held["trial_authorization"]["valid"] is True
    broker_held = finlab_router.trial_broker_check_live()
    assert broker_held["ok"] is False
    assert broker_held["reason"] == "first_trial_start_requires_zero_broker_holdings"
    assert broker_held["holdings_count"] == 1

    sig1 = sign_trial_resume_worker_request(secret=worker_secret, request_id="sa2-held", confirmation_code=code_v1, actor="admin:wei", timestamp=int(now_v1.timestamp()))
    with pytest.raises(HTTPException) as exc_held:
        finlab_router.resume_trial_live(
            {"request_id": "sa2-held", "actor": "admin:wei", "reason": "start", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers=sig1,
            env=env_v1,
            now=now_v1,
        )
    assert exc_held.value.status_code == 409
    assert exc_held.value.detail["reason"] == "first_trial_start_requires_zero_broker_holdings"
    assert exc_held.value.detail["broker_holdings_count"] == 1
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_before

    # SA #2b: First trial start with unreadable broker -> trial-broker-check fails + resume-trial 409
    broker_state["val"] = None
    broker_unreadable = finlab_router.trial_broker_check_live()
    assert broker_unreadable["ok"] is False
    assert broker_unreadable["reason"] == "broker_holdings_unreadable"

    sig2 = sign_trial_resume_worker_request(secret=worker_secret, request_id="sa2-unreadable", confirmation_code=code_v1, actor="admin:wei", timestamp=int(now_v1.timestamp()))
    with pytest.raises(HTTPException) as exc_unread:
        finlab_router.resume_trial_live(
            {"request_id": "sa2-unreadable", "actor": "admin:wei", "reason": "start", "use_deployed_authorization": True, "confirmation_code": code_v1},
            headers=sig2,
            env=env_v1,
            now=now_v1,
        )
    assert exc_unread.value.status_code == 409
    assert exc_unread.value.detail["reason"] == "broker_holdings_unreadable"

    # First trial start with 0 holdings AND 0 open_orders -> SUCCEEDS!
    broker_state.pop("val")
    broker_state["holdings"] = {}
    broker_state["open_orders"] = []
    sig3 = sign_trial_resume_worker_request(secret=worker_secret, request_id="sa2-open-ok", confirmation_code=code_v1, actor="admin:wei", timestamp=int(now_v1.timestamp()))
    opened = finlab_router.resume_trial_live(
        {"request_id": "sa2-open-ok", "actor": "admin:wei", "reason": "start", "use_deployed_authorization": True, "confirmation_code": code_v1},
        headers=sig3,
        env=env_v1,
        now=now_v1,
    )
    assert opened["status"] == "live_submission_open"

    # System buys 1000 shares of 2330, then Wei clicks Pause and manually sells 400 shares at broker (broker=600, ledger=1000).
    execute(
        "INSERT INTO broker_execution_intents (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,"
        "packet_hash,approval_scope,requested_shares,limit_price,intent_json,packet_json) "
        "VALUES ('int-2330','key-buy-2330',1,'2027-01-15','2330','buy','FILLED',?,'scope',1000,100.0,'{}','{}')",
        ["a" * 64],
    )
    execute(
        "INSERT INTO broker_execution_legs (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,"
        "broker_quantity,status,broker_order_id,filled_shares) VALUES ('leg-2330','int-2330','L1','tag-2330','board_lot',1000,1,'FILLED','brk-2330',1000)",
        [],
    )
    now_pause = datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc)
    now_ref["now"] = now_pause
    ctrl_pause = D1SubmissionControl(query=query, execute=execute, env=env_v1, now=lambda: now_pause)
    paused = ctrl_pause.pause(request_id="sa3-pause-1", actor="admin:wei", reason="manual_pause")
    assert paused["status"] == "live_submission_paused"

    # Wei issues new authorization v2 strictly after pause.
    now_v2 = datetime(2027, 1, 15, 3, 0, 0, tzinfo=timezone.utc)
    now_ref["now"] = now_v2
    auth_v2 = _trial_auth(wei_approved_at="2027-01-15T10:30:00+08:00")
    code_v2 = trial_authorization_confirmation_code(auth_v2)
    env_v2 = {**env_v1, "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v2)}
    active_env["env"] = env_v2

    # SA #3a: Unaligned holdings (broker 600 vs ledger 1000) + unexpected broker open order -> 409 with exact mismatch details!
    broker_state["holdings"] = {"2330": 600}
    broker_state["open_orders"] = [{"broker_order_id": "manual-99", "symbol": "2330", "side": "sell", "remaining_shares": 200}]
    rows_pre_resume = conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]
    sig4 = sign_trial_resume_worker_request(secret=worker_secret, request_id="sa3-unaligned", confirmation_code=code_v2, actor="admin:wei", timestamp=int(now_v2.timestamp()))
    with pytest.raises(HTTPException) as exc_align:
        finlab_router.resume_trial_live(
            {"request_id": "sa3-unaligned", "actor": "admin:wei", "reason": "resume", "use_deployed_authorization": True, "confirmation_code": code_v2},
            headers=sig4,
            env=env_v2,
            now=now_v2,
        )
    assert exc_align.value.status_code == 409
    assert exc_align.value.detail["reason"] == "broker_ledger_alignment_required_before_resume"
    assert len(exc_align.value.detail["mismatches"]) == 1
    assert exc_align.value.detail["mismatches"][0]["symbol"] == "2330"
    assert exc_align.value.detail["mismatches"][0]["broker_shares"] == 600
    assert exc_align.value.detail["mismatches"][0]["ledger_shares"] == 1000
    assert len(exc_align.value.detail["open_order_mismatches"]) == 1
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_pre_resume

    # SA #3b: Clear open order and align via shared align_ledger_with_broker -> resume SUCCEEDS!
    broker_state["open_orders"] = []
    aligned_res = align_ledger_with_broker(
        query, execute, {"2330": 600}, actor="admin:wei", reason="align manual partial sell", request_id="align-sa3-1", now=now_v2,
    )
    assert aligned_res["aligned"] is True
    sig5 = sign_trial_resume_worker_request(secret=worker_secret, request_id="sa3-aligned-ok", confirmation_code=code_v2, actor="admin:wei", timestamp=int(now_v2.timestamp()))
    resumed_v2 = finlab_router.resume_trial_live(
        {"request_id": "sa3-aligned-ok", "actor": "admin:wei", "reason": "resume", "use_deployed_authorization": True, "confirmation_code": code_v2},
        headers=sig5,
        env=env_v2,
        now=now_v2,
    )
    assert resumed_v2["status"] == "live_submission_open"


def test_non_blocking_sell_prioritized_before_buy_and_single_d1_read_on_submission_state(monkeypatch):
    """Non-blocking improvements:
    1. Stop-loss sell is sent BEFORE buy when both are pending in the same pass under 45s budget.
    2. GET /finlab/execution/submission-state queries live_submission_control_v1 ONLY ONCE (not twice).
    """
    from routers import finlab as finlab_router

    # 1. Sell prioritized before buy under 45s budget allowing 1 order
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    # Insert BUY first (earlier id/timestamp), SELL second!
    repo.insert({
        "paper_order_ref": "paper_orders:1", "trade_date": "2027-01-15", "symbol": "2317", "side": "buy",
        "paper_shares": 1000, "live_shares": 100, "idempotency_key": None,
        "conversion_json": json.dumps(conv), "conversion_sha256": "1" * 64,
        "status": "RECEIVED", "status_reason": None,
    })
    repo.insert({
        "paper_order_ref": "paper_orders:2", "trade_date": "2027-01-15", "symbol": "2330", "side": "sell",
        "paper_shares": 1000, "live_shares": 100, "idempotency_key": None,
        "conversion_json": json.dumps(conv), "conversion_sha256": "2" * 64,
        "status": "RECEIVED", "status_reason": None,
    })
    execute(
        "INSERT INTO broker_execution_intents (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,"
        "packet_hash,approval_scope,requested_shares,limit_price,intent_json,packet_json) "
        "VALUES ('int-s','key-s',1,'2027-01-14','2330','buy','FILLED',?,'scope',1000,100.0,'{}','{}')",
        ["b" * 64],
    )
    execute(
        "INSERT INTO broker_execution_legs (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,"
        "broker_quantity,status,broker_order_id,filled_shares) VALUES ('leg-s','int-s','L1','tag-s','board_lot',1000,1,'FILLED','brk-s',1000)",
        [],
    )
    mono_t = [0.0]
    sent_refs: list[str] = []

    def _slow_relay(pkt, sig):
        sent_refs.append(pkt["intent"]["paperOrderRef"])
        mono_t[0] += 46.0
        return {"status": "submitted"}

    out = run_live_intake(
        paper_orders=[],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(cash=5_000_000.0, holdings={"2330": 1000}),
        repository=repo,
        relay=_slow_relay,
        status=lambda k: {"status": "unknown"},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=now,
        clock=lambda: now,
        pass_deadline_seconds=45.0,
        monotonic_clock=lambda: mono_t[0],
    )
    assert sent_refs == ["paper_orders:2"], "stop-loss sell MUST be sent before buy!"
    assert out["status"] == "timeout" and out["remaining_unsent_count"] == 1

    # 2. Single D1 chain read in GET /finlab/execution/submission-state
    control_queries = 0

    def _counting_query(sql, params=None, timeout=5.0):
        nonlocal control_queries
        if "live_submission_control_v1" in sql:
            control_queries += 1
        return query(sql, params, timeout)

    auth = _trial_auth()
    env = {"LIVE_TRIAL_ENABLED": "1", "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth), "STOCKVISION_SOURCE_SHA": CTRL_SHA}
    monkeypatch.setattr(
        finlab_router,
        "D1SubmissionControl",
        lambda: D1SubmissionControl(
            query=_counting_query, execute=execute, env=env, now=lambda: now,
            broker_state_reader=lambda: {"holdings": {}},
        ),
    )
    resp = finlab_router.submission_state_route()
    assert resp["trial_authorization"]["valid"] is True
    assert control_queries == 1, f"expected exactly 1 D1 control-chain query, got {control_queries}"


# ─── CR r3 Mandatory Fixes F1–F4 + SA 12/26 Formal Resume HMAC + PR #913/#914 Sync ───


def test_cr_r3_f1_real_build_observation_open_orders_all_four_reject_and_exact_match_allows(monkeypatch):
    """CR r3 F1: Using REAL build_observation output:
    1. Broker missing 1 open order -> REJECTED
    2. Broker extra 1 open order -> REJECTED
    3. Remaining shares mismatch -> REJECTED
    4. open_orders key absent / None -> REJECTED (NEVER defaults to []!)
    5. Exact match -> ALLOWED
    6. First trial start with holdings == [] AND open_orders != [] -> REJECTED!
    """
    from types import SimpleNamespace
    from services.live_account_snapshot import LiveAccountObservations, build_observation, capture_observation

    conn, query, execute = _make_exec_db()
    now_v1 = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth_v1 = _trial_auth(wei_approved_at="2027-01-14T20:00:00+08:00")
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v1),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
    }
    scope = "live:sinopac:" + "a" * 64
    balance = {"acc_balance": 500_000, "date": "2027-01-15 09:05:00", "errmsg": ""}

    # Verify real build_observation includes open_orders with zero secrets/accounts
    real_obs_with_order = build_observation(
        scope=scope,
        request_id="obs-f1-1",
        balance=balance,
        positions=[],
        settlements=[],
        open_orders=[
            SimpleNamespace(
                status=SimpleNamespace(id="brk-open-1", status="Submitted", deal_quantity=0, deals=[], cancel_quantity=0),
                order=SimpleNamespace(id="brk-open-1", action="Buy", quantity=1, order_lot="Common", custom_field="tag-open-1"),
                contract=SimpleNamespace(code="2330"),
            )
        ],
        observed_at=now_v1.isoformat(),
    )
    assert real_obs_with_order["open_orders"] == [{
        "broker_order_id": "brk-open-1",
        "symbol": "2330",
        "side": "buy",
        "remaining_shares": 1000,
        "client_tag": "tag-open-1",
    }]

    # First trial start: holdings == [] but open_orders != [] -> REJECTED!
    ctrl_first = D1SubmissionControl(
        query=query, execute=execute, env=env, now=lambda: now_v1,
        broker_state_reader=lambda: {"holdings": real_obs_with_order, "open_orders": real_obs_with_order["open_orders"]},
    )
    rows_first = ctrl_first._chain()
    first_res = ctrl_first.check_trial_broker_readiness(rows_first, now=now_v1)
    assert first_res["ok"] is False
    assert first_res["reason"] == "first_trial_start_requires_zero_broker_open_orders"
    assert first_res["open_orders_count"] == 1

    # Open trial cleanly, then pause, and insert 1 open buy leg (brk-open-1, 1000 shares) in ledger!
    ctrl_first._broker_state_reader = lambda: {"holdings": {}, "open_orders": []}
    ctrl_first.resume_trial(
        request_id="f1-open-1", actor="admin:wei", reason="open",
        trial_authorization_sha256=trial_authorization_sha256(auth_v1),
    )
    execute(
        "INSERT INTO broker_execution_intents (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,"
        "packet_hash,approval_scope,requested_shares,limit_price,intent_json,packet_json) "
        "VALUES ('int-open-1','key-open-1',1,'2027-01-15','2330','buy','ACKNOWLEDGED',?,'scope',1000,100.0,'{}','{}')",
        ["c" * 64],
    )
    execute(
        "INSERT INTO broker_execution_legs (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,"
        "broker_quantity,status,broker_order_id,filled_shares) "
        "VALUES ('leg-open-1','int-open-1','L1','tag-open-1','board_lot',1000,1,'ACKNOWLEDGED','brk-open-1',0)",
        [],
    )
    ctrl_first.pause(request_id="f1-pause-1", actor="admin:wei", reason="pause")
    rows_paused = ctrl_first._chain()

    def _obs_reader(obs_dict: dict[str, Any]):
        return lambda: ({"holdings": obs_dict, "open_orders": obs_dict["open_orders"]} if "open_orders" in obs_dict else {"holdings": obs_dict})

    # Case 1: Broker missing 1 open order (broker open_orders=[]) -> REJECTED!
    obs_missing = build_observation(
        scope=scope, request_id="obs-f1-miss", balance=balance, positions=[], settlements=[],
        open_orders=[], observed_at=now_v1.isoformat(),
    )
    ctrl_first._broker_state_reader = _obs_reader(obs_missing)
    r_miss = ctrl_first.check_trial_broker_readiness(rows_paused, now=now_v1)
    assert r_miss["ok"] is False and r_miss["reason"] == "broker_ledger_alignment_required_before_resume"
    assert any(m["kind"] == "missing_at_broker" for m in r_miss["open_order_mismatches"])

    # Case 2: Broker extra 1 open order -> REJECTED!
    obs_extra = build_observation(
        scope=scope, request_id="obs-f1-extra", balance=balance, positions=[], settlements=[],
        open_orders=[
            {"broker_order_id": "brk-open-1", "symbol": "2330", "side": "buy", "remaining_shares": 1000},
            {"broker_order_id": "brk-extra-2", "symbol": "2317", "side": "buy", "remaining_shares": 500},
        ],
        observed_at=now_v1.isoformat(),
    )
    ctrl_first._broker_state_reader = _obs_reader(obs_extra)
    r_extra = ctrl_first.check_trial_broker_readiness(rows_paused, now=now_v1)
    assert r_extra["ok"] is False and r_extra["reason"] == "broker_ledger_alignment_required_before_resume"
    assert any(m["kind"] == "unexpected_at_broker" for m in r_extra["open_order_mismatches"])

    # Case 3: Remaining shares mismatch (broker 600 vs ledger 1000) -> REJECTED!
    obs_rem = build_observation(
        scope=scope, request_id="obs-f1-rem", balance=balance, positions=[], settlements=[],
        open_orders=[{"broker_order_id": "brk-open-1", "symbol": "2330", "side": "buy", "remaining_shares": 600}],
        observed_at=now_v1.isoformat(),
    )
    ctrl_first._broker_state_reader = _obs_reader(obs_rem)
    r_rem = ctrl_first.check_trial_broker_readiness(rows_paused, now=now_v1)
    assert r_rem["ok"] is False and r_rem["reason"] == "broker_ledger_alignment_required_before_resume"
    assert any(m["kind"] == "remaining_shares_mismatch" for m in r_rem["open_order_mismatches"])

    # Case 4: open_orders key absent (simulating old gateway or broken payload) -> FAIL-CLOSED REJECTED!
    obs_absent = dict(obs_missing)
    obs_absent.pop("open_orders")
    ctrl_first._broker_state_reader = _obs_reader(obs_absent)
    r_absent = ctrl_first.check_trial_broker_readiness(rows_paused, now=now_v1)
    assert r_absent["ok"] is False and r_absent["reason"] == "broker_open_orders_unreadable"

    # Also test preflight fails closed when broker_open_orders_count is absent!
    snap_absent = _green_preflight_snapshot()
    snap_absent.pop("broker_open_orders_count")
    rep_absent = preflight_mod.evaluate_trial_preflight(snap_absent, now=now_v1)
    assert rep_absent["all_green"] is False
    assert next(c for c in rep_absent["checks"] if c["id"] == "broker_holdings_count")["reason"] == "broker_open_orders_unreadable"

    # Case 5: Exact match with real build_observation output -> ALLOWED!
    ctrl_first._broker_state_reader = _obs_reader(real_obs_with_order)
    r_exact = ctrl_first.check_trial_broker_readiness(rows_paused, now=now_v1)
    assert r_exact["ok"] is True and r_exact["aligned"] is True and r_exact["open_orders_count"] == 1

    # Verify capture_observation(persist=False) writes ZERO rows to live_account_observations_v1!
    obs_repo = LiveAccountObservations(query=query, execute=execute)
    fake_api = SimpleNamespace(
        stock_account=SimpleNamespace(account_id="acct-1", broker_id="brk-1"),
        account_balance=lambda account: balance,
        list_positions=lambda account, unit: [],
        settlements=lambda account: [],
        update_status=lambda account, timeout=2000: None,
        list_trades=lambda: [],
    )
    obs_ro = capture_observation(
        SimpleNamespace(api=fake_api),
        expected_account_id="acct-1",
        request_id="ro-f1-1",
        repository=obs_repo,
        share_unit="Share",
        persist=False,
    )
    assert obs_ro["open_orders"] == []
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 0


def test_cr_r3_f2_submission_state_never_polls_broker_and_trial_broker_check_zero_db_writes(monkeypatch):
    """CR r3 F2:
    1. Even if broker/gateway stalls 9 seconds, GET /finlab/execution/submission-state returns < 1s with intact control state.
    2. 60 consecutive status polls execute 0 broker calls and insert 0 rows into live_account_observations_v1.
    3. Dedicated GET /finlab/execution/trial-broker-check calls gateway with persist=False -> 0 observation DB rows.
    """
    import time as time_mod
    from types import SimpleNamespace
    from routers import finlab as finlab_router
    from services.live_account_snapshot import LiveAccountObservations, capture_observation

    conn, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
    }
    broker_calls = {"count": 0}

    def _stalling_broker():
        broker_calls["count"] += 1
        time_mod.sleep(9.0)
        return {"holdings": {}, "open_orders": []}

    ctrl = D1SubmissionControl(
        query=query, execute=execute, env=env, now=lambda: now,
        broker_state_reader=_stalling_broker,
    )
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda env=None: ctrl)

    # 60 consecutive polls of submission-state -> < 1s total, 0 broker calls, 0 observation rows!
    t0 = time_mod.monotonic()
    for _ in range(60):
        out = finlab_router.submission_state_route()
        assert out["status"] == "live_submission_paused"
        assert out["durable_pause"] is True
        assert out["trial_authorization"]["valid"] is True
    elapsed = time_mod.monotonic() - t0
    assert elapsed < 1.0, f"60 submission-state polls must finish well under 1s (took {elapsed:.3f}s)"
    assert broker_calls["count"] == 0, "submission-state MUST NEVER call broker!"
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 0

    # Dedicated trial-broker-check invokes broker once with persist=False -> 0 observation rows written!
    obs_repo = LiveAccountObservations(query=query, execute=execute)
    fake_api = SimpleNamespace(
        stock_account=SimpleNamespace(account_id="acct-f2", broker_id="brk-f2"),
        account_balance=lambda account: {"acc_balance": 100_000, "date": "2027-01-15 09:05:00", "errmsg": ""},
        list_positions=lambda account, unit: [],
        settlements=lambda account: [],
        update_status=lambda account, timeout=2000: None,
        list_trades=lambda: [],
    )
    ctrl._broker_state_reader = lambda: capture_observation(
        SimpleNamespace(api=fake_api),
        expected_account_id="acct-f2",
        request_id="ro-f2-check",
        repository=obs_repo,
        share_unit="Share",
        persist=False,
    )
    # _broker_state_reader returns observation containing positions + open_orders
    obs_sample = ctrl._broker_state_reader()
    ctrl._broker_state_reader = lambda: {"holdings": obs_sample, "open_orders": obs_sample["open_orders"]}
    chk = finlab_router.trial_broker_check_live()
    assert chk["status"] == "ok" and chk["ok"] is True
    assert chk["holdings_count"] == 0 and chk["open_orders_count"] == 0
    assert chk["alignment_tool"] == "tools/live/live_position_align.py"
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 0


def test_cr_r3_f3_all_seven_scenarios_for_both_trial_and_formal_resume(monkeypatch):
    """CR r3 F3 + SA 12/26 Mandatory Expansion:
    Verify ALL 7 security scenarios on BOTH POST /finlab/execution/resume-trial AND POST /finlab/execution/resume:
      1. Only controller token (no HMAC) -> 422
      2. Only hash (with/without bad sig) -> 422
      3. Expired or future timestamp -> 422
      4. Signed with controller token / swapped request_id / swapped code or approval -> 422
      5. Same signature replayed 2nd time -> 409 (0 new control rows!)
      6. Same signature with actor changed to agent:someone-else -> 422 (0 new control rows!)
      7. 1st attempt rejected (holdings > 0 on trial; approval mismatch on formal) replayed within 5 min -> 409!
    """
    from fastapi import HTTPException
    from routers import finlab as finlab_router
    from services.live_trial import (
        sign_formal_resume_worker_request,
        sign_trial_resume_worker_request,
        trial_authorization_confirmation_code,
    )

    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    worker_secret = "f3-dedicated-worker-hmac-secret"
    ctrl_token = "f3-controller-service-token"
    wei_actor = "admin:wei"

    # ── Part A: Trial Resume (POST /finlab/execution/resume-trial) ──
    conn_t, qt, xt = _make_exec_db()
    auth = _trial_auth()
    auth_sha = trial_authorization_sha256(auth)
    code = trial_authorization_confirmation_code(auth)
    env_t = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
        "ML_CONTROLLER_SECRET": ctrl_token,
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }
    broker_t = {"holdings": {}, "open_orders": []}
    ctrl_t = D1SubmissionControl(
        query=qt, execute=xt, env=env_t, now=lambda: now,
        broker_state_reader=lambda: broker_t,
    )
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda env=None: ctrl_t)
    rows0_t = conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]

    # T1: Only controller token (no HMAC headers) -> 422
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-1", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code},
            headers={}, env=env_t, now=now,
        )
    assert e.value.status_code == 422

    # T2: Only hash (with and without bad sig) -> 422
    for hdrs in ({}, {"X-Trial-Resume-Timestamp": str(int(now.timestamp())), "X-Trial-Resume-Signature": "0" * 64, "X-Trial-Resume-Actor": wei_actor}):
        with pytest.raises(HTTPException) as e:
            finlab_router.resume_trial_live(
                {"request_id": "t-2", "actor": wei_actor, "reason": "go", "trial_authorization_sha256": auth_sha},
                headers=hdrs, env=env_t, now=now,
            )
        assert e.value.status_code == 422

    # T3: Expired (-600s) and future (+600s) timestamp -> 422
    for offset in (-600, 600):
        hdrs = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-3", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()) + offset)
        with pytest.raises(HTTPException) as e:
            finlab_router.resume_trial_live(
                {"request_id": "t-3", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code},
                headers=hdrs, env=env_t, now=now,
            )
        assert e.value.status_code == 422

    # T4: Signed with controller token / swapped request_id / swapped confirmation_code -> 422
    bad_key_hdrs = sign_trial_resume_worker_request(secret=ctrl_token, request_id="t-4a", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-4a", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code},
            headers=bad_key_hdrs, env=env_t, now=now,
        )
    assert e.value.status_code == 422
    swap_req_hdrs = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-4b-orig", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-4b-swapped", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code},
            headers=swap_req_hdrs, env=env_t, now=now,
        )
    assert e.value.status_code == 422
    swap_code_hdrs = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-4c", confirmation_code="trial-confirm-" + "0" * 24, actor=wei_actor, timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-4c", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code},
            headers=swap_code_hdrs, env=env_t, now=now,
        )
    assert e.value.status_code == 422
    assert conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_t

    # T6: Same valid signature with actor changed to agent:someone-else -> 422 (0 new rows!)
    sig_t6 = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-6", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()))
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-6", "actor": "agent:someone-else", "reason": "spoof", "use_deployed_authorization": True, "confirmation_code": code},
            headers=sig_t6, env=env_t, now=now,
        )
    assert e.value.status_code == 422
    # Even if attacker also alters X-Trial-Resume-Actor header -> HMAC fails -> 422!
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_trial_live(
            {"request_id": "t-6", "actor": "agent:someone-else", "reason": "spoof", "use_deployed_authorization": True, "confirmation_code": code},
            headers={**sig_t6, "X-Trial-Resume-Actor": "agent:someone-else"}, env=env_t, now=now,
        )
    assert e.value.status_code == 422
    assert conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_t

    # T7: 1st attempt rejected (holdings > 0) replayed within 5 min after holdings cleared -> 409!
    broker_t["holdings"] = {"2330": 1000}
    sig_t7 = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-7", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()))
    body_t7 = {"request_id": "t-7", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code}
    with pytest.raises(HTTPException) as e_first:
        finlab_router.resume_trial_live(body_t7, headers=sig_t7, env=env_t, now=now)
    assert e_first.value.status_code == 409
    broker_t["holdings"] = {}  # Clear holdings within 5 min, replay SAME signature -> MUST STILL BE 409!
    with pytest.raises(HTTPException) as e_replay_rej:
        finlab_router.resume_trial_live(body_t7, headers=sig_t7, env=env_t, now=now + timedelta(seconds=30))
    assert e_replay_rej.value.status_code == 409
    assert e_replay_rej.value.detail == "live_resume_request_id_replayed"
    assert conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_t

    # T5: Valid open succeeds once, then replaying SAME signature 2nd time -> 409 (0 new rows!)
    sig_t5 = sign_trial_resume_worker_request(secret=worker_secret, request_id="t-5", confirmation_code=code, actor=wei_actor, timestamp=int(now.timestamp()))
    body_t5 = {"request_id": "t-5", "actor": wei_actor, "reason": "go", "use_deployed_authorization": True, "confirmation_code": code}
    opened_t = finlab_router.resume_trial_live(body_t5, headers=sig_t5, env=env_t, now=now)
    assert opened_t["status"] == "live_submission_open" and opened_t["resume_receipt"]["actor"] == wei_actor
    rows_after_open_t = conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]
    assert rows_after_open_t == rows0_t + 1
    with pytest.raises(HTTPException) as e_rep:
        finlab_router.resume_trial_live(body_t5, headers=sig_t5, env=env_t, now=now + timedelta(seconds=5))
    assert e_rep.value.status_code == 409
    assert e_rep.value.detail == "live_resume_request_id_replayed"
    assert conn_t.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_after_open_t

    # ── Part B: Formal Resume (POST /finlab/execution/resume — SA 12/26 Mandatory Expansion) ──
    conn_f, qf, xf = _make_exec_db()
    formal_scope = "wei-formal-r4-scope"
    formal_exp = "2027-02-01T23:59:59+08:00"
    formal_sha = "d" * 64
    env_f = {
        "LIVE_TRADING_APPROVAL_SCOPE": formal_scope,
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": formal_exp,
        "LIVE_GATE_RECEIPT_SHA256": formal_sha,
        "ML_CONTROLLER_SECRET": ctrl_token,
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }
    ctrl_f = D1SubmissionControl(query=qf, execute=xf, env=env_f, now=lambda: now)
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda env=None: ctrl_f)
    rows0_f = conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]

    def _fbody(req_id: str, actor: str = wei_actor, scope_v: str = formal_scope, exp_v: str = formal_exp, sha_v: str = formal_sha):
        return {
            "request_id": req_id, "actor": actor, "reason": "formal go",
            "approval_scope": scope_v, "approval_expires_at": exp_v, "gate_receipt_sha256": sha_v,
        }

    # F1: Only controller token (no HMAC) -> 422
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(_fbody("f-1"), headers={}, env=env_f, now=now)
    assert e.value.status_code == 422

    # F2: Only 3 approval values + bad sig -> 422
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(
            _fbody("f-2"),
            headers={"X-Trial-Resume-Timestamp": str(int(now.timestamp())), "X-Trial-Resume-Signature": "0" * 64, "X-Trial-Resume-Actor": wei_actor},
            env=env_f, now=now,
        )
    assert e.value.status_code == 422

    # F3: Expired (-600s) and future (+600s) timestamp -> 422
    for offset in (-600, 600):
        hdrs = sign_formal_resume_worker_request(
            secret=worker_secret, request_id="f-3", approval_scope=formal_scope,
            approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
            actor=wei_actor, timestamp=int(now.timestamp()) + offset,
        )
        with pytest.raises(HTTPException) as e:
            finlab_router.resume_live(_fbody("f-3"), headers=hdrs, env=env_f, now=now)
        assert e.value.status_code == 422

    # F4: Signed with controller token / swapped request_id / swapped approval_scope -> 422
    bad_key_f = sign_formal_resume_worker_request(
        secret=ctrl_token, request_id="f-4a", approval_scope=formal_scope,
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(_fbody("f-4a"), headers=bad_key_f, env=env_f, now=now)
    assert e.value.status_code == 422
    swap_req_f = sign_formal_resume_worker_request(
        secret=worker_secret, request_id="f-4b-orig", approval_scope=formal_scope,
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(_fbody("f-4b-swapped"), headers=swap_req_f, env=env_f, now=now)
    assert e.value.status_code == 422
    swap_scope_f = sign_formal_resume_worker_request(
        secret=worker_secret, request_id="f-4c", approval_scope="other-scope",
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(_fbody("f-4c"), headers=swap_scope_f, env=env_f, now=now)
    assert e.value.status_code == 422
    assert conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_f

    # F6: Same valid signature with actor changed to agent:someone-else -> 422 (0 new rows!)
    sig_f6 = sign_formal_resume_worker_request(
        secret=worker_secret, request_id="f-6", approval_scope=formal_scope,
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(_fbody("f-6", actor="agent:someone-else"), headers=sig_f6, env=env_f, now=now)
    assert e.value.status_code == 422
    with pytest.raises(HTTPException) as e:
        finlab_router.resume_live(
            _fbody("f-6", actor="agent:someone-else"),
            headers={**sig_f6, "X-Trial-Resume-Actor": "agent:someone-else"}, env=env_f, now=now,
        )
    assert e.value.status_code == 422
    assert conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_f

    # F7: 1st attempt rejected (approval mismatch while env wrong) replayed within 5 min after env fixed -> 409!
    sig_f7 = sign_formal_resume_worker_request(
        secret=worker_secret, request_id="f-7", approval_scope=formal_scope,
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    env_f_bad = {**env_f, "LIVE_TRADING_APPROVAL_SCOPE": "different-deployed-scope"}
    ctrl_f._env = env_f_bad
    with pytest.raises(HTTPException) as e_f7_1:
        finlab_router.resume_live(_fbody("f-7"), headers=sig_f7, env=env_f_bad, now=now)
    assert e_f7_1.value.status_code == 409
    ctrl_f._env = env_f  # Fix env within 5 min and replay SAME request_id -> MUST STILL BE 409!
    with pytest.raises(HTTPException) as e_f7_2:
        finlab_router.resume_live(_fbody("f-7"), headers=sig_f7, env=env_f, now=now + timedelta(seconds=30))
    assert e_f7_2.value.status_code == 409
    assert e_f7_2.value.detail == "live_resume_request_id_replayed"
    assert conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows0_f

    # F5: Valid formal open succeeds once, then replaying SAME signature 2nd time -> 409 (0 new rows!)
    sig_f5 = sign_formal_resume_worker_request(
        secret=worker_secret, request_id="f-5", approval_scope=formal_scope,
        approval_expires_at=formal_exp, gate_receipt_sha256=formal_sha,
        actor=wei_actor, timestamp=int(now.timestamp()),
    )
    opened_f = finlab_router.resume_live(_fbody("f-5"), headers=sig_f5, env=env_f, now=now)
    assert opened_f["status"] == "live_submission_open" and opened_f["resume_receipt"]["actor"] == wei_actor
    rows_after_open_f = conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]
    assert rows_after_open_f == rows0_f + 1
    with pytest.raises(HTTPException) as e_f5_rep:
        finlab_router.resume_live(_fbody("f-5"), headers=sig_f5, env=env_f, now=now + timedelta(seconds=5))
    assert e_f5_rep.value.status_code == 409
    assert e_f5_rep.value.detail == "live_resume_request_id_replayed"
    assert conn_f.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_after_open_f


def test_cr_r3_f4_mac_preflight_without_metadata_server_uses_controller_endpoint_and_gcloud_all_10_green(monkeypatch):
    """CR r3 F4: Simulate Mac environment (metadata.google.internal raises ConnectionError, gcloud available).
    Controller GET /finlab/execution/trial-preflight-status + gcloud identity token fallback -> ALL 10 checks PASS!
    """
    import subprocess
    from types import SimpleNamespace
    from routers import finlab as finlab_router
    from services import execution_gateway_shadow_relay as shadow_relay
    from services.live_trial import trial_authorization_confirmation_code

    conn, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()
    code = trial_authorization_confirmation_code(auth)
    ctrl_env = {
        "LIVE_INTAKE_ENABLED": "1",
        "LIVE_TRIAL_ENABLED": "1",
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "LIVE_TRIAL_RESUME_WORKER_SECRET": "worker-hmac-secret",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
    }
    ctrl = D1SubmissionControl(
        query=query, execute=execute, env=ctrl_env, now=lambda: now,
        broker_state_reader=lambda: {"holdings": {}, "open_orders": []},
        gateway_status_reader=lambda: {
            "trial_enabled": True,
            "valid": True,
            "reason": None,
            "release_sha_match": True,
            "confirmation_code": code,
            "finlab_live_submit_enabled": True,
            "live_trial_enabled": True,
        },
    )
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda env=None: ctrl)

    # Verify controller endpoint returns zero secrets/auth text/hashes and 0 DB writes
    preflight_payload = finlab_router.trial_preflight_status_live()
    serialized = json.dumps(preflight_payload, ensure_ascii=False)
    assert auth["wei_approval_text"] not in serialized
    assert trial_authorization_sha256(auth) not in serialized
    assert "worker-hmac-secret" not in serialized
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 0

    # Simulate Mac: metadata.google.internal ALWAYS raises, gcloud succeeds!
    monkeypatch.setattr(
        shadow_relay,
        "fetch_google_identity_token",
        lambda audience: (_ for _ in ()).throw(ConnectionError("metadata.google.internal unreachable on Mac")),
    )

    def _fake_subprocess_run(cmd, **kwargs):
        if cmd[:3] == ["gcloud", "auth", "print-identity-token"]:
            return SimpleNamespace(returncode=0, stdout="mac-gcloud-id-token\n", stderr="")
        if cmd[:4] == ["gcloud", "run", "services", "describe"]:
            svc = cmd[4]
            if svc == "stockvision-execution-gateway":
                return SimpleNamespace(returncode=0, stdout=json.dumps({
                    "status": {"url": "https://gw.run.app"},
                    "spec": {"template": {
                        "metadata": {"annotations": {"autoscaling.knative.dev/minScale": "1", "autoscaling.knative.dev/maxScale": "1"}},
                        "spec": {"containers": [{"env": [
                            {"name": "LIVE_TRIAL_ENABLED", "value": "1"},
                            {"name": "FINLAB_LIVE_SUBMIT_ENABLED", "value": "1"},
                            {"name": "STOCKVISION_SOURCE_SHA", "value": GW_SHA},
                        ]}]},
                    }},
                }), stderr="")
            return SimpleNamespace(returncode=0, stdout=json.dumps({
                "status": {"url": "https://ctrl.run.app"},
                "spec": {"template": {"spec": {"containers": [{"env": [
                    {"name": "LIVE_INTAKE_ENABLED", "value": "1"},
                    {"name": "LIVE_TRIAL_ENABLED", "value": "1"},
                    {"name": "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED", "value": "1"},
                    {"name": "STOCKVISION_SOURCE_SHA", "value": CTRL_SHA},
                    {"name": "LIVE_TRIAL_AUTHORIZATION_JSON", "valueFrom": {"secretKeyRef": {"name": "s1"}}},
                    {"name": "LIVE_TRIAL_RESUME_WORKER_SECRET", "valueFrom": {"secretKeyRef": {"name": "s2"}}},
                ]}]}}},
            }), stderr="")
        if cmd[:4] == ["gcloud", "scheduler", "jobs", "describe"]:
            return SimpleNamespace(returncode=0, stdout=json.dumps({"state": "ENABLED"}), stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="unknown")

    monkeypatch.setattr(subprocess, "run", _fake_subprocess_run)
    monkeypatch.setenv("ML_CONTROLLER_SECRET", "mac-ctrl-token")

    import httpx

    seen_urls: list[str] = []

    def _fake_httpx_get(url, headers=None, timeout=None):
        seen_urls.append(url)
        assert headers and headers.get("Authorization") == "Bearer mac-gcloud-id-token"
        assert headers.get("X-Controller-Token") == "mac-ctrl-token"
        return SimpleNamespace(status_code=200, json=lambda: preflight_payload)

    monkeypatch.setattr(httpx, "get", _fake_httpx_get)

    from services import kv_client
    from services import d1_domain_client

    monkeypatch.setattr(
        kv_client,
        "get_json",
        lambda key, **kw: _live_config("paper") if key == "trading:live_config" else {
            "fees": _fees(),
            "position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 5000, "l5OddLot": 10000, "signal": 60000}},
        },
    )

    class _FakeExecClient:
        def __init__(self, *args, **kwargs):
            pass

        def query(self, sql, params=None, timeout=5.0):
            return query(sql, params, timeout)

    monkeypatch.setattr(d1_domain_client, "DomainD1Client", _FakeExecClient)

    snap = preflight_mod.collect_live_readonly_snapshot()
    assert any(u.endswith("/finlab/execution/trial-preflight-status") for u in seen_urls)
    report = preflight_mod.evaluate_trial_preflight(snap, now=now)
    assert report["all_green"] is True, f"Expected all 10 green on Mac without metadata server, got: {report['checks']}"
    assert report["pass_count"] == 10 and report["total_count"] == 10


def test_pr913_child_refs_budget_dedupe_f4_close_unsent_alert_and_pr914_zh_labels():
    """PR #913 r5 + PR #914 r5 sync:
    1. Child refs (:sdr:N, :rem:N, :fill:N) in 45s budget do NOT double-count remaining_unsent_count.
    2. F4 sell waiting on in-flight buy is treated as unsent + alerted at 13:35 close pass.
    3. PR #914 F1/F2 Chinese labels render cleanly in Discord alerts.
    """
    from services.live_intake_alerts import reason_zh_label

    # 1. Child refs budget dedupe (parent + :sdr:1 + :rem:1 + :fill:1 all belong to paper_orders:50 -> counted as 1!)
    _, query, execute = _make_exec_db()
    now = datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc)
    repo = D1IntakeRepository(query=query, execute=execute, now=lambda: now)
    conv = {"schema_version": "live-intake-conversion-v1", "inputs": {"paper_price": 100.0}, "limit_price": 100.0}
    for ref, idx in (("paper_orders:50:sdr:1", 1), ("paper_orders:50:rem:1", 2), ("paper_orders:50:fill:1", 3)):
        repo.insert({
            "paper_order_ref": ref, "trade_date": "2027-01-15", "symbol": "2330", "side": "sell",
            "paper_shares": 1000, "live_shares": 100, "idempotency_key": None,
            "conversion_json": json.dumps(conv), "conversion_sha256": f"{idx}" * 64,
            "status": "DEFERRED",
            "status_reason": json.dumps({"reason": "reconciled_post_reserve_rejected_same_day_retry", "same_day_retry": True}),
            "sent_on": "2027-01-15",
        })
    mono = [50.0]  # Already >= 45s budget!
    out_budget = run_live_intake(
        paper_orders=[],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(holdings={"2330": 1000}),
        repository=repo,
        relay=lambda p, s: {"status": "submitted"},
        status=lambda k: {"status": "unknown"},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=now,
        clock=lambda: now,
        pass_deadline_seconds=45.0,
        pass_started_monotonic=0.0,
        monotonic_clock=lambda: mono[0],
    )
    assert out_budget["status"] == "timeout"
    assert out_budget["remaining_unsent_count"] == 1, "child refs of same paper order must NOT double-count!"

    # 2. F4 waiting on in-flight buy -> treated as unsent + alerted at 13:35 close pass!
    _, q2, x2 = _make_exec_db()
    t_close = datetime(2027, 1, 15, 5, 35, 0, tzinfo=timezone.utc)  # 13:35 TW
    repo2 = D1IntakeRepository(query=q2, execute=x2, now=lambda: t_close)
    # Seed open in-flight buy leg for 2330 (broker has 0 shares yet)
    x2(
        "INSERT INTO broker_execution_intents (intent_id,idempotency_key,account_id,trade_date,symbol,side,status,"
        "packet_hash,approval_scope,requested_shares,limit_price,intent_json,packet_json) "
        "VALUES ('int-f4','key-f4',1,'2027-01-15','2330','buy','ACKNOWLEDGED',?,'scope',1000,100.0,'{}','{}')",
        ["e" * 64],
    )
    x2(
        "INSERT INTO broker_execution_legs (leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,"
        "broker_quantity,status,broker_order_id,filled_shares) "
        "VALUES ('leg-f4','int-f4','L1','tag-f4','board_lot',1000,1,'ACKNOWLEDGED','brk-f4',0)",
        [],
    )
    close_warns: list[tuple[str, dict[str, Any]]] = []
    out_close = run_live_intake(
        paper_orders=[
            _paper_order(1, side="buy", symbol="2330", shares=1000, created_at="2027-01-15T09:10:00+08:00"),
            _paper_order(2, side="sell", symbol="2330", shares=1000, created_at="2027-01-15T13:20:00+08:00"),
        ],
        live_config=_live_config("live"),
        trading_day_confirmed=True,
        submission_state=_open_control,
        market=_FakeMarket(holdings={}),
        repository=repo2,
        relay=lambda p, s: {"status": "submitted"},
        status=lambda k: {"status": "unknown"},
        fees=_fees(),
        risk_config=_risk_config(),
        paper_portfolio_value=lambda o: 1_000_000.0,
        now=t_close,
        clock=lambda: t_close,
        close_pass=True,
        warn=lambda ev, d: close_warns.append((ev, dict(d))),
    )
    assert out_close["status"] == "ok" and out_close["mode"] == "close"
    sell_row = repo2.get("paper_orders:2")
    assert sell_row is not None and sell_row["status"] == "DEFERRED"
    assert sell_row["status_reason"] == "exit_waits_for_open_buy_at_close"
    assert any(ev == "live_intake_sell_unsent" and d.get("reason") == "exit_waits_for_open_buy_at_close" for ev, d in close_warns)

    # 3. PR #914 F1/F2 Chinese labels present in Discord embed
    for code_name in (
        "live_trial_conflicts_with_formal_mode",
        "trial_authorization_not_started",
        "live_trial_disabled",
        "trial_authorization_changed_since_resume",
        "exit_waits_for_open_buy_at_close",
    ):
        label = reason_zh_label(code_name)
        assert label and len(label) >= 4
        payload = build_intake_warning_discord_payload(
            {"event": "live_intake_warning", "reason": code_name, "symbol": "2330", "shares": 100},
            trading_date="2027-01-15",
            at=now,
        )
        assert label in json.dumps(payload, ensure_ascii=False)


# ---------------------------------------------------------------------------
# CR r4 F1 + Suggestions #1 & #3
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "trade_failure_mode",
    [
        "update_status_timeout",
        "update_status_error",
        "list_trades_raises",
        "list_trades_none",
        "missing_order_id",
        "duplicate_order_id",
        "unknown_side",
    ],
)
def test_cr_r4_f1_persist_true_reads_holdings_despite_all_7_trade_list_failures(trade_failure_mode):
    """CR r4 F1 (917r4.patch):
    Per-minute intake read (persist=True) MUST NOT call update_status/list_trades, MUST NOT
    fabricate open_orders=[], and MUST succeed in reading holdings under all 7 broker trade-list
    failure modes so exits/stop-losses are NEVER blocked.
    """
    from types import SimpleNamespace
    from services.live_account_snapshot import LiveAccountObservations, capture_observation

    conn, query, execute = _make_exec_db()
    repo = LiveAccountObservations(query=query, execute=execute)
    calls = {"update_status": 0, "list_trades": 0}

    def bad_update_status(account, timeout=2000):
        calls["update_status"] += 1
        if trade_failure_mode == "update_status_timeout":
            raise TimeoutError("broker update_status timed out")
        if trade_failure_mode == "update_status_error":
            raise RuntimeError("broker update_status error")

    def bad_list_trades():
        calls["list_trades"] += 1
        if trade_failure_mode == "list_trades_raises":
            raise RuntimeError("broker list_trades unavailable")
        if trade_failure_mode == "list_trades_none":
            return None
        if trade_failure_mode == "missing_order_id":
            return [{"symbol": "2330", "side": "buy", "remaining_shares": 100, "status": "Submitted"}]
        if trade_failure_mode == "duplicate_order_id":
            return [
                {"broker_order_id": "dup-1", "symbol": "2330", "side": "buy", "remaining_shares": 100},
                {"broker_order_id": "dup-1", "symbol": "2330", "side": "buy", "remaining_shares": 200},
            ]
        if trade_failure_mode == "unknown_side":
            return [{"broker_order_id": "unk-1", "symbol": "2330", "side": "mystery", "remaining_shares": 100}]
        return []

    fake_api = SimpleNamespace(
        stock_account=SimpleNamespace(account_id="acct-r4", broker_id="brk-r4"),
        account_balance=lambda account: {"acc_balance": 250_000, "date": "2027-01-15 09:05:00", "errmsg": ""},
        list_positions=lambda account, unit: [
            {"id": "pos-1", "code": "2330", "quantity": 500, "direction": "Buy", "cond": "Cash"}
        ],
        settlements=lambda account: [{"date": "2027-01-16", "amount": 10_000, "T": 1}],
        update_status=bad_update_status,
        list_trades=bad_list_trades,
    )

    obs = capture_observation(
        SimpleNamespace(api=fake_api),
        expected_account_id="acct-r4",
        request_id=f"intake-r4-{trade_failure_mode}",
        repository=repo,
        share_unit="Share",
        persist=True,
    )
    assert calls["update_status"] == 0, "persist=True must NEVER call update_status"
    assert calls["list_trades"] == 0, "persist=True must NEVER call list_trades"
    assert obs["positions"] == [
        {"position_id": "pos-1", "symbol": "2330", "shares": 500, "direction": "Buy", "condition": "Cash"}
    ]
    assert "open_orders" not in obs, "unread open_orders must be omitted, NEVER written as []"
    assert "open_orders" not in obs["sources"], "sources.open_orders must be omitted when unread"
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 1


@pytest.mark.parametrize(
    "failure_mode,expected_exc,expected_match",
    [
        ("no_list_trades", ValueError, "live_account_open_orders_unavailable"),
        ("update_status_timeout", TimeoutError, "timed out"),
        ("update_status_error", RuntimeError, "status error"),
        ("list_trades_raises", RuntimeError, "trades unavailable"),
        ("list_trades_none", ValueError, "live_account_source_incomplete"),
        ("missing_order_id", ValueError, "live_account_open_order_invalid"),
        ("duplicate_order_id", ValueError, "live_account_duplicate_open_order"),
        ("unknown_side", ValueError, "live_account_open_order_invalid"),
    ],
)
def test_cr_r4_f1_persist_false_readiness_still_fails_closed_on_open_order_failures(
    failure_mode, expected_exc, expected_match
):
    """CR r4 F1 (917r4.patch):
    Start/resume readiness read (persist=False) MUST still query update_status + list_trades
    and fail-closed on missing list_trades, update_status failure, None trades, or malformed
    active orders, writing 0 DB rows.
    """
    from types import SimpleNamespace
    from services.live_account_snapshot import LiveAccountObservations, capture_observation

    conn, query, execute = _make_exec_db()
    repo = LiveAccountObservations(query=query, execute=execute)

    def _update_status(account, timeout=2000):
        assert timeout == 2000
        if failure_mode == "update_status_timeout":
            raise TimeoutError("broker update_status timed out")
        if failure_mode == "update_status_error":
            raise RuntimeError("broker status error")

    def _list_trades():
        if failure_mode == "list_trades_raises":
            raise RuntimeError("broker trades unavailable")
        if failure_mode == "list_trades_none":
            return None
        if failure_mode == "missing_order_id":
            return [{"symbol": "2330", "side": "buy", "remaining_shares": 100, "status": "Submitted"}]
        if failure_mode == "duplicate_order_id":
            return [
                {"broker_order_id": "dup-1", "symbol": "2330", "side": "buy", "remaining_shares": 100},
                {"broker_order_id": "dup-1", "symbol": "2330", "side": "buy", "remaining_shares": 200},
            ]
        if failure_mode == "unknown_side":
            return [{"broker_order_id": "unk-1", "symbol": "2330", "side": "mystery", "remaining_shares": 100}]
        return []

    api_attrs: dict[str, Any] = {
        "stock_account": SimpleNamespace(account_id="acct-r4", broker_id="brk-r4"),
        "account_balance": lambda account: {"acc_balance": 250_000, "date": "2027-01-15 09:05:00", "errmsg": ""},
        "list_positions": lambda account, unit: [],
        "settlements": lambda account: [],
        "update_status": _update_status,
    }
    if failure_mode != "no_list_trades":
        api_attrs["list_trades"] = _list_trades
    fake_api = SimpleNamespace(**api_attrs)

    with pytest.raises(expected_exc, match=expected_match):
        capture_observation(
            SimpleNamespace(api=fake_api),
            expected_account_id="acct-r4",
            request_id=f"readiness-r4-{failure_mode}",
            repository=repo,
            share_unit="Share",
            persist=False,
        )
    assert conn.execute("SELECT COUNT(*) FROM live_account_observations_v1").fetchone()[0] == 0


def test_cr_r4_suggestion_1_missing_open_orders_rejected_directly_in_readiness_and_default_reader(monkeypatch):
    """CR r4 Suggestion #1 (mutation-killable):
    Directly invoke BOTH `_default_read_broker_state` AND `check_trial_broker_readiness` with
    observations missing `open_orders` (or containing None / non-list iterables like `{}` or `"bad"`).
    Deleting either missing-open_orders guard MUST turn this test RED.
    """
    from types import SimpleNamespace
    import services.execution_submission_control as ctrl_mod
    from services.live_account_snapshot import account_scope, build_observation

    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    scope = account_scope(SimpleNamespace(account_id="acct-s1", broker_id="brk-s1"), "acct-s1")
    balance = {"acc_balance": 100_000, "date": "2027-01-15 09:05:00", "errmsg": ""}

    # 1. Direct test on `_default_read_broker_state` with real `build_observation(..., open_orders=None)`
    #    (which omits `open_orders` per 917r4.patch), plus malformed non-list `open_orders` payloads.
    env = {
        "EXECUTION_GATEWAY_URL": "https://gateway.example.test",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-tok",
    }
    monkeypatch.setattr(ctrl_mod, "_fetch_cloud_run_id_token", lambda audience, timeout=2.0: "fake-id-tok")

    for variant in ("omitted", "none", "dict_iterable", "string_iterable"):
        def _fake_post(url, *, headers=None, json=None, timeout=None, _variant=variant):
            assert json["persist"] is False
            obs = build_observation(
                scope=scope,
                request_id=json["request_id"],
                balance=balance,
                positions=[],
                settlements=[],
                open_orders=None,
                observed_at=now.isoformat(),
            )
            if _variant != "omitted":
                payload = {k: v for k, v in obs.items() if k != "sha256"}
                payload["open_orders"] = (
                    None if _variant == "none"
                    else {} if _variant == "dict_iterable"
                    else "invalid"
                )
                import hashlib as _hl
                import json as _js
                sha = _hl.sha256(
                    _js.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
                ).hexdigest()
                obs = {**payload, "sha256": sha}
            return SimpleNamespace(status_code=200, json=lambda _obs=obs: _obs)

        monkeypatch.setattr(ctrl_mod, "httpx", SimpleNamespace(post=_fake_post))
        with pytest.raises(RuntimeError, match="broker_open_orders_missing"):
            ctrl_mod._default_read_broker_state(env, timeout=3.0)

    # 2. Direct test on `check_trial_broker_readiness` via the real default reader (no custom reader!)
    _, query, execute = _make_exec_db()
    auth = _trial_auth()
    ctrl_env = {
        **env,
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
    }
    def _post_omitted(url, *, headers=None, json=None, timeout=None):
        obs = build_observation(
            scope=scope,
            request_id=json["request_id"],
            balance=balance,
            positions=[],
            settlements=[],
            open_orders=None,
            observed_at=now.isoformat(),
        )
        assert "open_orders" not in obs
        return SimpleNamespace(status_code=200, json=lambda: obs)

    monkeypatch.setattr(ctrl_mod, "httpx", SimpleNamespace(post=_post_omitted))
    ctrl_default = D1SubmissionControl(query=query, execute=execute, env=ctrl_env, now=lambda: now)
    res_default = ctrl_default.check_trial_broker_readiness(ctrl_default._chain(), now=now)
    assert res_default["ok"] is False
    assert res_default["reason"] == "broker_open_orders_unreadable"
    assert res_default["open_orders_count"] is None

    # 3. Direct test on `check_trial_broker_readiness` for BOTH first_start and resume_after_pause
    #    with omitted key, None, empty dict `{}` (non-list iterable!), and string `"bad"`.
    #    Deleting the explicit check in `check_trial_broker_readiness` breaks `{}` (turns ok=True),
    #    None (returns wrong reason), and omitted key (loses holdings_count=0).
    for bad_state in (
        {"holdings": {}},
        {"holdings": {}, "open_orders": None},
        {"holdings": {}, "open_orders": {}},
        {"holdings": {}, "open_orders": "bad"},
    ):
        ctrl_direct = D1SubmissionControl(
            query=query,
            execute=execute,
            env=ctrl_env,
            now=lambda: now,
            broker_state_reader=lambda _s=bad_state: _s,
        )
        res = ctrl_direct.check_trial_broker_readiness(ctrl_direct._chain(), now=now)
        assert res["ok"] is False
        assert res["reason"] == "broker_open_orders_unreadable"
        assert res["holdings_count"] == 0
        assert res["open_orders_count"] is None


def test_cr_r4_suggestion_3_missing_alert_state_table_fails_closed_for_resume_replay_guard(monkeypatch):
    """CR r4 Suggestion #3:
    When `live_intake_alert_state_v1` is absent, HMAC replay-guard MUST fail-closed (409
    `live_resume_request_id_store_unavailable`) rather than silently falling back to memory.
    """
    from fastapi import HTTPException
    from routers import finlab as finlab_router
    from services.execution_submission_control import SubmissionControlConflict
    from services.live_trial import (
        sign_formal_resume_worker_request,
        sign_trial_resume_worker_request,
        trial_authorization_confirmation_code,
    )

    # Create DB with ONLY 0005_live_submission_control.sql (NO 0009 live_intake_alert_state_v1!).
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        (REPO_ROOT / "worker/domain-migrations/execution/0005_live_submission_control.sql").read_text()
    )
    assert (
        conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='live_intake_alert_state_v1'"
        ).fetchone()
        is None
    )

    def query(sql, params=None, timeout=5.0):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def execute(sql, params=None, timeout=5.0):
        cur = conn.execute(sql, params or [])
        conn.commit()
        return {"changes": cur.rowcount}

    rows_before = conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0]
    now = datetime(2027, 1, 15, 1, 5, 0, tzinfo=timezone.utc)
    auth = _trial_auth()
    code = trial_authorization_confirmation_code(auth)
    worker_secret = "dedicated-worker-secret-s3-test"
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth),
        "STOCKVISION_SOURCE_SHA": CTRL_SHA,
        "LIVE_TRIAL_RESUME_WORKER_SECRET": worker_secret,
    }
    ctrl = D1SubmissionControl(
        query=query,
        execute=execute,
        env=env,
        now=lambda: now,
        broker_state_reader=lambda: {"holdings": {}, "open_orders": []},
    )
    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda env=None: ctrl)

    # 1. Direct claim_resume_request_id MUST fail-closed.
    with pytest.raises(SubmissionControlConflict, match="live_resume_request_id_store_unavailable"):
        ctrl.claim_resume_request_id("s3-direct-1", kind="trial")

    # 2. Trial resume route MUST fail-closed with 409 and write 0 rows to control chain.
    sig_trial = sign_trial_resume_worker_request(
        secret=worker_secret,
        request_id="s3-trial-1",
        confirmation_code=code,
        actor="admin:wei",
        timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as exc_trial:
        finlab_router.resume_trial_live(
            json.dumps({
                "request_id": "s3-trial-1",
                "actor": "admin:wei",
                "reason": "start trial",
                "use_deployed_authorization": True,
                "confirmation_code": code,
            }).encode(),
            headers=sig_trial,
            env=env,
            now=now,
        )
    assert exc_trial.value.status_code == 409
    assert exc_trial.value.detail == "live_resume_request_id_store_unavailable"

    # 3. Formal resume route MUST also fail-closed with 409 and write 0 rows.
    receipt_sha = "a" * 64
    sig_formal = sign_formal_resume_worker_request(
        secret=worker_secret,
        request_id="s3-formal-1",
        gate_receipt_sha256=receipt_sha,
        approval_scope="r4_formal_live",
        approval_expires_at="2027-01-20T00:00:00+00:00",
        actor="admin:wei",
        timestamp=int(now.timestamp()),
    )
    with pytest.raises(HTTPException) as exc_formal:
        finlab_router.resume_live(
            json.dumps({
                "request_id": "s3-formal-1",
                "actor": "admin:wei",
                "reason": "formal resume",
                "approval_scope": "r4_formal_live",
                "approval_expires_at": "2027-01-20T00:00:00+00:00",
                "gate_receipt_sha256": receipt_sha,
            }).encode(),
            headers=sig_formal,
            env=env,
            now=now,
        )
    assert exc_formal.value.status_code == 409
    assert exc_formal.value.detail == "live_resume_request_id_store_unavailable"
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == rows_before


def test_trim_retry_15_reason_zh_labels_present_and_rendered():
    """Verify all 15 trim-retry reason codes from 913r6-zh-917.patch have non-empty Chinese labels."""
    import re
    from services.live_intake_alerts import REASON_ZH_LABELS, reason_zh_label

    expected_codes = [
        "partial_trim_next_day_retry_scheduled",
        "partial_trim_retry_skipped_new_plan",
        "partial_trim_retry_unfilled_stopping",
        "partial_trim_retry_window_expired",
        "partial_trim_retry_zero_sellable_shares",
        "partial_trim_retry_gateway_blocked",
        "prior_day_fill_uncertain_broker_below_ledger",
        "prior_day_leg_unreconciled",
        "prior_day_leg",
        "prior_trading_day_sells_unavailable",
        "another_sell_already_sent_today",
        "trim_retry_check_failed",
        "trim_retry_insert_failed",
        "deferred_quote_unavailable",
        "ledger_untrustworthy",
    ]
    assert len(expected_codes) == 15
    now = datetime(2027, 1, 15, 1, 10, 0, tzinfo=timezone.utc)
    for code in expected_codes:
        assert code in REASON_ZH_LABELS, f"missing REASON_ZH_LABELS entry for {code}"
        label = REASON_ZH_LABELS[code]
        assert isinstance(label, str) and label.strip(), f"empty label for {code}"
        assert re.search(r"[\u4e00-\u9fff]", label), f"non-Chinese label for {code}: {label!r}"
        assert reason_zh_label(code) == label
        payload = build_intake_warning_discord_payload(
            {"event": "live_intake_sell_trim_retry_failed", "reason": code, "symbol": "2330", "shares": 100},
            trading_date="2027-01-15",
            at=now,
        )
        assert label in payload["embeds"][0]["description"]

    # Prefix-matched error variants (e.g. :ExceptionName) also resolve to Chinese labels.
    assert reason_zh_label("prior_day_leg_status_unavailable:TimeoutError") == REASON_ZH_LABELS["prior_day_leg"]
    assert reason_zh_label("prior_trading_day_sells_unavailable:ValueError") == REASON_ZH_LABELS["prior_trading_day_sells_unavailable"]
    assert reason_zh_label("trim_retry_check_failed:KeyError") == REASON_ZH_LABELS["trim_retry_check_failed"]
    assert reason_zh_label("trim_retry_insert_failed:OSError") == REASON_ZH_LABELS["trim_retry_insert_failed"]


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests(monkeypatch):
    ctx = _create_frozen_flow_routing({"execution": "d1"})
    monkeypatch.setattr(live_intake_router, "freeze_flow_routing", lambda _domains, **_kw: ctx)
    with _flow_routing_scope(ctx):
        yield
