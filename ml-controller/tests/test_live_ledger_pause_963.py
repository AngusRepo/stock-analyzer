"""Card #963 W1-W4 tests: daily Live NAV ledger, W2 CLI, W3 cash reconciliation, W4 buy-pause & mutation kills.

Covers SPEC §5 scenarios 1-5 & 7 (all local, zero broker/order calls):
1. Consecutive 5 trading days with 1 deposit and 1 withdrawal -> drawdown unaffected by cashflows;
   same-day idempotent rerun vs mismatch conflict; not_started when paper/zero orders.
2. Unrecorded cashflow -> day NOT closed + Discord alert; exact integer fee/tax rounding tolerance
   (0 NT$ on 0-fill day); dividend/ex-rights separated (never misclassified as cashflow, never ignored);
   W1 30m retry until 21:00 TW -> Discord alert naming missing symbol / failed check; W2 CLI dry-run & --apply.
3. Intraday data (before trading:live_config.session.continuous_close) -> rejected.
4. Missing / stale / SHA-tampered / unreadable previous day -> pause.enabled=true blocks buys and
   allows sells/stop-losses; pause.enabled=false allows both.
5. Daily loss or cumulative drawdown threshold breached -> blocks buys, allows sells & stop-losses
   across intake, relay, and gateway _SUBMIT_LOCK gates.
7. Mutation kills: removing each check turns the corresponding assertion RED.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
CONTROLLER_DIR = ROOT / "ml-controller"
TOOLS_LIVE_DIR = ROOT / "tools" / "live"
for _p in (str(CONTROLLER_DIR), str(TOOLS_LIVE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import live_cash_flow as cash_flow_cli  # noqa: E402
from services import live_ledger as ll  # noqa: E402
from services import live_ledger_runner as runner  # noqa: E402
from services.broker_execution_contract import SCHEMA_VERSION as PACKET_SCHEMA, sign_packet  # noqa: E402
from services.execution_gateway_live_relay import relay_execution_live_submit  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.live_intake import D1IntakeRepository, run_live_intake  # noqa: E402

TW = ll.TW
SCOPE = "live:sinopac:" + "a" * 64
EVIDENCE = "b" * 64
SEED_CONFIG = json.loads((ROOT / "docs/live/trading_live_config_v1.seed.json").read_text())
FEES = {"commission": 0.001425, "tax": 0.003, "dayTradeTax": 0.0015, "minCommission": 20}
RISK_CONFIG = {
    "system": {"killSwitch": False},
    "order": {
        "maxSingleOrderValue": 500_000,
        "maxDailyBuyOrders": 20,
        "maxDailySellOrders": 20,
        "maxPriceDeviationPct": 0.1,
    },
}


def _live_config(*, mode: str = "live", pause_enabled: bool = False,
                 daily_loss_pct: float | None = None,
                 cumulative_drawdown_pct: float | None = None,
                 continuous_close: str = "13:30") -> dict[str, Any]:
    cfg = copy.deepcopy(SEED_CONFIG)
    cfg["mode"] = mode
    cfg["session"]["continuous_close"] = continuous_close
    cfg["pause"] = {
        "enabled": pause_enabled,
        "daily_loss_pct": daily_loss_pct,
        "cumulative_drawdown_pct": cumulative_drawdown_pct,
    }
    return cfg


def _seal_obs(payload: dict[str, Any]) -> dict[str, Any]:
    body = {k: v for k, v in payload.items() if k != "sha256"}
    digest = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    return {**body, "sha256": digest}


def _obs(day: str, cash: float, positions: list[tuple[str, int]] = (),
         settlements: list[tuple[str, float]] = (), *, observed_at: str | None = None,
         scope: str = SCOPE) -> dict[str, Any]:
    return _seal_obs({
        "schema_version": "live-account-observation-v1",
        "account_scope": scope,
        "request_id": f"obs-{day}",
        "observed_at": observed_at or f"{day}T14:00:00+08:00",
        "bank_balance": cash,
        "positions": [{"symbol": s, "shares": n, "direction": "Buy"} for s, n in positions],
        "settlements": [{"date": d, "net_amount": a} for d, a in settlements],
    })


def _mark(day: str, price: float, source: str = "shioaji_snapshot_last_trade") -> dict[str, Any]:
    return {"price": price, "date": day, "source": source}


def _sqlite_env():
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    for mig in (
        "0001_execution_baseline.sql",
        "0007_live_ledger.sql",
        "0008_live_intake_orders.sql",
        "0009_live_intake_alert_state.sql",
    ):
        conn.executescript((ROOT / "worker/domain-migrations/execution" / mig).read_text())

    def query(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]

    def execute(sql: str, params: list[Any], timeout: float) -> dict[str, Any]:
        conn.execute(sql, params)
        conn.commit()
        return {"ok": True}

    return ll.LiveLedger(query=query, execute=execute), D1IntakeRepository(query=query, execute=execute), conn


def _kv_reader(
    live_cfg: dict[str, Any],
    fees: dict[str, Any] = FEES,
    *,
    corporate_actions_by_day: dict[str, list[dict[str, Any]]] | None = None,
    corporate_actions_error: Exception | None = None,
    corporate_actions_missing: bool = False,
):
    def _read(key: str) -> Any:
        if key == "trading:live_config":
            return live_cfg
        if key == "trading:config":
            return {"fees": fees}
        if key == "trading:risk_config":
            return RISK_CONFIG
        if key.startswith("market:corporate_actions:v1:"):
            if corporate_actions_error is not None:
                raise corporate_actions_error
            if corporate_actions_missing:
                return None
            day = key.split("market:corporate_actions:v1:", 1)[1]
            actions = (corporate_actions_by_day or {}).get(day, [])
            return {
                "schema_version": "paper-corporate-source-v1",
                "session_date": day,
                "actions": actions,
            }
        return None
    return _read


# ---------------------------------------------------------------------------
# Scenario 1: 5 consecutive trading days with 1 deposit & 1 withdrawal
# ---------------------------------------------------------------------------

def test_scenario_1_five_days_with_deposit_and_withdrawal_keeps_drawdown_flow_neutral():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    def run_day(day: str, obs: dict[str, Any], marks: dict[str, Any], *, fills=(), now_tw_hhmm="14:05"):
        hh, mm = map(int, now_tw_hhmm.split(":"))
        now = datetime.fromisoformat(f"{day}T{hh:02d}:{mm:02d}:00+08:00")
        return runner.run_live_daily_snapshot(
            business_date=day,
            now=now,
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=obs,
            marks=marks,
            fills_loader=lambda _d: fills,
            alert_store=alert_store,
            alert_sender=lambda p: alerts.append(p) or True,
            skip_if_closed=False,
        )

    # Day 1 (2026-12-14 Mon): Initial 100,000 cash + 100 shares @ 1000 = 200,000 NAV.
    ledger.record_cash_flow(
        flow_id="init-1", account_scope=SCOPE, flow_date="2026-12-14",
        kind="deposit", amount=200_000, source="wei_manual", evidence_sha256=EVIDENCE,
    )
    r1 = run_day("2026-12-14", _obs("2026-12-14", 100_000, [("2330", 100)]), {"2330": _mark("2026-12-14", 1000)})
    assert r1["status"] == "ok" and r1["return_index"] == pytest.approx(1.0) and r1["drawdown"] == pytest.approx(0.0)

    # Day 2 (2026-12-15 Tue): Deposit +100,000 before close; price flat @ 1000 -> NAV 300,000, return_index stays 1.0!
    ledger.record_cash_flow(
        flow_id="dep-2", account_scope=SCOPE, flow_date="2026-12-15",
        kind="deposit", amount=100_000, source="broker_statement", evidence_sha256=EVIDENCE,
    )
    r2 = run_day("2026-12-15", _obs("2026-12-15", 200_000, [("2330", 100)]), {"2330": _mark("2026-12-15", 1000)})
    assert r2["status"] == "ok"
    assert r2["return_index"] == pytest.approx(1.0)
    assert r2["drawdown"] == pytest.approx(0.0)

    # Day 3 (2026-12-16 Wed): Stock rises to 1300 (+30,000 on 300,000 = +10%) -> return_index = 1.1, peak = 1.1, dd = 0.
    r3 = run_day("2026-12-16", _obs("2026-12-16", 200_000, [("2330", 100)]), {"2330": _mark("2026-12-16", 1300)})
    assert r3["status"] == "ok"
    assert r3["return_index"] == pytest.approx(1.1)
    assert r3["peak_return_index"] == pytest.approx(1.1)
    assert r3["drawdown"] == pytest.approx(0.0)

    # Day 4 (2026-12-17 Thu): Withdrawal -50,000 before close; stock drops from 1300 to 970 (-33,000 on 330,000 = -10%).
    # Flow-adjusted return = (247,000 - (-50,000)) / 330,000 = 297,000 / 330,000 = 0.90 -> index = 1.1 * 0.9 = 0.99, dd = -10%.
    ledger.record_cash_flow(
        flow_id="wd-4", account_scope=SCOPE, flow_date="2026-12-17",
        kind="withdrawal", amount=-50_000, source="wei_manual", evidence_sha256=EVIDENCE,
    )
    r4 = run_day("2026-12-17", _obs("2026-12-17", 150_000, [("2330", 100)]), {"2330": _mark("2026-12-17", 970)})
    assert r4["status"] == "ok"
    assert r4["return_index"] == pytest.approx(0.99)
    assert r4["drawdown"] == pytest.approx(-0.10)

    # Day 5 (2026-12-18 Fri): Flat @ 970, no flows -> index stays 0.99, drawdown stays -10%.
    obs5 = _obs("2026-12-18", 150_000, [("2330", 100)])
    r5 = run_day("2026-12-18", obs5, {"2330": _mark("2026-12-18", 970)})
    assert r5["status"] == "ok"
    assert r5["return_index"] == pytest.approx(0.99)
    assert r5["drawdown"] == pytest.approx(-0.10)
    assert alerts == []
    assert conn.execute("SELECT COUNT(*) FROM live_daily_snapshots_v1").fetchone()[0] == 5

    # Same-day idempotent rerun with identical content -> succeeds, still 5 rows.
    r5_idem = run_day("2026-12-18", obs5, {"2330": _mark("2026-12-18", 970)})
    assert r5_idem["status"] == "ok" and r5_idem["idempotent"] is True
    assert conn.execute("SELECT COUNT(*) FROM live_daily_snapshots_v1").fetchone()[0] == 5

    # Same-day rerun with different content -> error live_snapshot_conflict, NEVER overwrites!
    obs5_diff = _obs("2026-12-18", 150_000, [("2330", 100)], observed_at="2026-12-18T14:30:00+08:00")
    r5_conflict = run_day("2026-12-18", obs5_diff, {"2330": _mark("2026-12-18", 975)})
    assert r5_conflict["status"] in {"retry_pending", "failed_alerted"}
    assert r5_conflict["reason"] == "live_snapshot_conflict"
    assert conn.execute(
        "SELECT nav FROM live_daily_snapshots_v1 WHERE business_date='2026-12-18'"
    ).fetchone()[0] == pytest.approx(247_000.0)


def test_w1_not_started_when_paper_or_zero_orders_writes_nothing_and_no_alert():
    ledger, alert_store, conn = _sqlite_env()
    alerts: list[dict[str, Any]] = []

    # mode='paper' without trial -> not_started
    res_paper = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 10, tzinfo=TW),
        env={},
        kv_json=_kv_reader(_live_config(mode="paper")),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert res_paper["status"] == "not_started"
    assert res_paper["alerted"] is False and alerts == []

    # mode='live' (or trial active) with zero live orders and zero snapshots -> not_started
    res_zero = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 10, tzinfo=TW),
        env={"LIVE_TRIAL_ENABLED": "1"},
        kv_json=_kv_reader(_live_config(mode="paper")),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: False,
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert res_zero["status"] == "not_started"
    assert res_zero["alerted"] is False and alerts == []
    assert conn.execute("SELECT COUNT(*) FROM live_daily_snapshots_v1").fetchone()[0] == 0


def test_w1_retry_until_2100_alerts_with_missing_symbol():
    ledger, alert_store, conn = _sqlite_env()
    alerts: list[dict[str, Any]] = []
    obs = _obs("2026-12-14", 100_000, [("2330", 100), ("2454", 50)])
    # Missing mark for 2454
    marks = {"2330": _mark("2026-12-14", 1000)}

    # 14:30 TW (< 21:00): retry_pending, no Discord alert yet.
    early = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 30, tzinfo=TW),
        env={},
        kv_json=_kv_reader(_live_config(mode="live")),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=obs,
        marks=marks,
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert early["status"] == "retry_pending"
    assert early["missing_symbols"] == ["2454"]
    assert early["alerted"] is False and alerts == []

    # 21:00 TW: deadline reached -> Discord alert naming missing symbol 2454!
    final = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 21, 0, tzinfo=TW),
        env={},
        kv_json=_kv_reader(_live_config(mode="live")),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=obs,
        marks=marks,
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert final["status"] == "failed_alerted"
    assert final["alerted"] is True and len(alerts) == 1
    embed_desc = alerts[0]["embeds"][0]["description"]
    assert "2454" in embed_desc
    assert SCOPE not in embed_desc
    assert conn.execute("SELECT COUNT(*) FROM live_daily_snapshots_v1").fetchone()[0] == 0


# ---------------------------------------------------------------------------
# Scenario 2: Unrecorded cashflow -> no close + alert; rounding & dividends; W2 CLI
# ---------------------------------------------------------------------------

def test_scenario_2_unrecorded_cashflow_blocks_close_and_alerts():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    # Day 1 closed cleanly
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000),
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2: Bank cash jumped +50,000 with NO recorded cash flow and NO fills -> MUST NOT close + MUST alert!
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 150_000),
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2["status"] == "reconciliation_failed"
    assert d2["reason"] == "live_ledger_cash_reconciliation_mismatch"
    assert d2["reconciliation"]["tolerance_twd"] == 0
    assert d2["reconciliation"]["diff_twd"] == pytest.approx(50_000.0)
    assert d2["alerted"] is True and len(alerts) == 1
    # Day 2 is NOT closed!
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # Now Wei approves recording the +50,000 deposit via W2 CLI (--apply) -> retry closes Day 2!
    code_dry, out_dry = cash_flow_cli.run_cli([
        "--flow-id", "dep-1215", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "deposit", "--amount", "50000", "--source", "wei_manual",
        "--evidence-sha256", EVIDENCE,
    ], ledger=ledger)
    assert code_dry == 0 and out_dry["applied"] is False and out_dry["mode"] == "dry_run"
    assert ledger.net_flow(SCOPE, "2026-12-15", after="2026-12-14") == 0.0

    code_apply, out_apply = cash_flow_cli.run_cli([
        "--flow-id", "dep-1215", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "deposit", "--amount", "50000", "--source", "wei_manual",
        "--evidence-sha256", EVIDENCE, "--apply",
    ], ledger=ledger)
    assert code_apply == 0 and out_apply["applied"] is True

    d2_retry = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 30, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 150_000),
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_retry["status"] == "ok" and d2_retry["return_index"] == pytest.approx(1.0)

    # W2 CLI rejects already-closed date in both dry-run and --apply!
    for extra in ([], ["--apply"]):
        code_closed, out_closed = cash_flow_cli.run_cli([
            "--flow-id", "late-1215", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
            "--kind", "deposit", "--amount", "1000", "--source", "wei_manual",
            "--evidence-sha256", EVIDENCE, *extra,
        ], ledger=ledger)
        assert code_closed == 1 and out_closed["reason"] == "live_cash_flow_date_already_closed"


def test_w3_rounding_tolerance_is_strictly_integer_fee_tax_and_dividend_is_separate():
    prev = {"cash": 100_000.0, "unsettled_net": 0.0, "business_date": "2026-12-14"}

    # Zero fills => tolerance strictly 0; even NT$1 discrepancy fails!
    recon_zero = ll.reconcile_live_cash(
        previous_snapshot=prev,
        observation=_obs("2026-12-15", 100_001.0),
        business_date="2026-12-15",
        recorded_cashflows=0.0,
        today_fills=[],
        fees=FEES,
    )
    assert recon_zero["tolerance_twd"] == 0 and recon_zero["matched"] is False

    # Sell 1000 shares @ 33.35 => notional = 33,350; raw comm = 47.52375 (non-int > 20 -> +1);
    # raw tax = 100.05 (non-int -> +1) => tolerance = 2 NT$.
    # Expected net sell = 33,350 - 47 - 100 = 33,203 (pending T+2 settlement).
    sell_fill = [{"symbol": "2330", "side": "sell", "lot_type": "board_lot", "filled_shares": 1000, "average_fill_price": 33.35}]
    # Broker rounded both comm & tax up by 1 NT$ each -> unsettled = 33,201 (diff = +2 NT$ in cash+unsettled) -> PASS!
    recon_within = ll.reconcile_live_cash(
        previous_snapshot=prev,
        observation=_obs("2026-12-15", 100_000.0, settlements=[("2026-12-17", 33_201.0)]),
        business_date="2026-12-15",
        recorded_cashflows=0.0,
        today_fills=sell_fill,
        fees=FEES,
    )
    assert recon_within["tolerance_twd"] == 2 and recon_within["matched"] is True

    # Diff of 3 NT$ exceeds 2 NT$ rounding tolerance -> FAIL!
    recon_over = ll.reconcile_live_cash(
        previous_snapshot=prev,
        observation=_obs("2026-12-15", 100_000.0, settlements=[("2026-12-17", 33_200.0)]),
        business_date="2026-12-15",
        recorded_cashflows=0.0,
        today_fills=sell_fill,
        fees=FEES,
    )
    assert recon_over["tolerance_twd"] == 2 and recon_over["matched"] is False
    assert recon_over["reason"] == "live_ledger_cash_reconciliation_mismatch"

    # Dividend payout day: separate reason, never misclassified as cashflow, never silently ignored!
    recon_div = ll.reconcile_live_cash(
        previous_snapshot=prev,
        observation=_obs("2026-12-15", 102_500.0),
        business_date="2026-12-15",
        recorded_cashflows=0.0,
        today_fills=[],
        fees=FEES,
        corporate_actions=[{"symbol": "2330", "event_type": "cash_dividend", "date": "2026-12-15"}],
    )
    assert recon_div["matched"] is False and recon_div["close_allowed"] is False
    assert recon_div["reason"] == "live_ledger_cash_reconciliation_dividend_event"
    assert recon_div["recorded_cashflows"] == 0.0

    # Ex-rights day even with 0 cash delta: never silently ignored!
    recon_xr = ll.reconcile_live_cash(
        previous_snapshot=prev,
        observation=_obs("2026-12-15", 100_000.0),
        business_date="2026-12-15",
        recorded_cashflows=0.0,
        today_fills=[],
        fees=FEES,
        corporate_actions=[{"symbol": "2330", "event_type": "ex_rights", "date": "2026-12-15"}],
    )
    assert recon_xr["matched"] is False and recon_xr["close_allowed"] is False
    assert recon_xr["reason"] == "live_ledger_corporate_action_ex_rights_review_required"


# ---------------------------------------------------------------------------
# Scenario 3: Intraday data rejected (session close derived from live_config)
# ---------------------------------------------------------------------------

def test_scenario_3_intraday_data_rejected_using_live_config_session():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live", continuous_close="13:30")

    # Triggered before close (13:29:59 TW) -> rejected, 0 rows written.
    r_before_now = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 13, 29, 59, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000, observed_at="2026-12-14T13:29:59+08:00"),
        marks={},
        alert_store=alert_store,
    )
    assert r_before_now["status"] == "rejected"
    assert r_before_now["reason"] == "live_ledger_observation_before_session_close"

    # Triggered at 14:00 TW, but broker observation was captured intraday at 11:00 TW -> rejected (PR #912 F3)!
    r_intraday_obs = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 0, 0, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000, observed_at="2026-12-14T11:00:00+08:00"),
        marks={},
        alert_store=alert_store,
    )
    assert r_intraday_obs["status"] == "rejected"
    assert r_intraday_obs["reason"] == "live_ledger_observation_before_session_close"
    assert conn.execute("SELECT COUNT(*) FROM live_daily_snapshots_v1").fetchone()[0] == 0

    # Custom session close (12:00) is honored without hardcoding 13:30!
    custom_cfg = _live_config(mode="live", continuous_close="12:00")
    r_custom = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 12, 5, 0, tzinfo=TW),
        env={},
        kv_json=_kv_reader(custom_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000, observed_at="2026-12-14T12:01:00+08:00"),
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store,
    )
    assert r_custom["status"] == "ok"


# ---------------------------------------------------------------------------
# Scenario 4 & 5: Missing day / SHA tamper / unreadable & Breach -> Buy blocked, Sell & SL pass
# ---------------------------------------------------------------------------

def _seed_snapshot(ledger: ll.LiveLedger, day: str, cash: float, prev=None, flow: float = 0.0):
    if flow != 0:
        ledger.record_cash_flow(
            flow_id=f"f-{day}", account_scope=SCOPE, flow_date=day,
            kind="deposit" if flow > 0 else "withdrawal", amount=flow,
            source="wei_manual", evidence_sha256=EVIDENCE,
        )
    snap = ll.build_daily_snapshot(
        observation=_obs(day, cash),
        business_date=day,
        marks={},
        net_external_flow=flow,
        previous=prev,
        session_close=SEED_CONFIG["session"],
    )
    return ledger.append_snapshot(snap)


def test_scenario_4_missing_stale_tampered_unreadable_day_blocks_buy_allows_sell():
    ledger, _, conn = _sqlite_env()
    # Seed 2026-12-14 (Mon); skip 2026-12-15 (Tue); today is 2026-12-16 (Wed).
    _seed_snapshot(ledger, "2026-12-14", 100_000, prev=None, flow=100_000)

    cfg_on = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.03, cumulative_drawdown_pct=-0.10)
    cfg_off = _live_config(mode="live", pause_enabled=False)

    # pause.enabled=true on 2026-12-16 (missing 2026-12-15): buy BLOCKED, sell PASS!
    buy_res = ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    sell_res = ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=ledger, today="2026-12-16", side="sell", is_holiday=lambda _d: False,
    )
    assert buy_res["allowed"] is False and buy_res["reason"] == "live_pause_previous_snapshot_stale"
    assert sell_res["allowed"] is True

    # pause.enabled=false on 2026-12-16: BOTH buy and sell PASS!
    assert ll.evaluate_live_drawdown_pause(
        live_config=cfg_off, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )["allowed"] is True
    assert ll.evaluate_live_drawdown_pause(
        live_config=cfg_off, ledger=ledger, today="2026-12-16", side="sell", is_holiday=lambda _d: False,
    )["allowed"] is True

    # Unreadable ledger (DB error): buy BLOCKED, sell PASS!
    class BrokenLedger:
        def latest_account_scope(self, **kw):
            raise RuntimeError("d1_timeout")
    assert ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=BrokenLedger(), today="2026-12-15", side="buy", is_holiday=lambda _d: False,
    )["reason"] == "live_pause_ledger_unreadable"
    assert ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=BrokenLedger(), today="2026-12-15", side="sell", is_holiday=lambda _d: False,
    )["allowed"] is True

    # Tampered SHA on previous trading day (2026-12-14 checked on 2026-12-15): buy BLOCKED, sell PASS!
    conn.execute("DROP TRIGGER live_daily_snapshots_v1_no_update")
    conn.execute("UPDATE live_daily_snapshots_v1 SET drawdown = -0.001 WHERE business_date = '2026-12-14'")
    conn.commit()
    tampered_buy = ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=ledger, today="2026-12-15", side="buy", is_holiday=lambda _d: False,
    )
    tampered_sell = ll.evaluate_live_drawdown_pause(
        live_config=cfg_on, ledger=ledger, today="2026-12-15", side="sell", is_holiday=lambda _d: False,
    )
    assert tampered_buy["allowed"] is False and tampered_buy["reason"] == "live_pause_snapshot_sha_mismatch"
    assert tampered_sell["allowed"] is True


def test_scenario_5_breach_blocks_buy_allows_sell_and_stop_loss_at_intake_relay_and_gateway(tmp_path: Path):
    ledger, repo, _ = _sqlite_env()
    s1 = _seed_snapshot(ledger, "2026-12-14", 100_000, prev=None, flow=100_000)
    # Day 2 drops -5% (95,000) -> daily_return = -0.05, drawdown = -0.05.
    _seed_snapshot(ledger, "2026-12-15", 95_000, prev=s1, flow=0.0)

    cfg_daily_breach = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.04, cumulative_drawdown_pct=-0.15)
    cfg_dd_breach = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.10, cumulative_drawdown_pct=-0.05)

    # 1. Direct gate evaluation on 2026-12-16:
    r_daily_buy = ll.evaluate_live_drawdown_pause(
        live_config=cfg_daily_breach, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    r_daily_sell = ll.evaluate_live_drawdown_pause(
        live_config=cfg_daily_breach, ledger=ledger, today="2026-12-16", side="sell", is_holiday=lambda _d: False,
    )
    assert r_daily_buy["allowed"] is False and r_daily_buy["reason"] == "live_pause_daily_loss_breached"
    assert r_daily_sell["allowed"] is True

    r_dd_buy = ll.evaluate_live_drawdown_pause(
        live_config=cfg_dd_breach, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    assert r_dd_buy["allowed"] is False and r_dd_buy["reason"] == "live_pause_cumulative_drawdown_breached"

    # 2. Live intake pre-buy gate: BUY is BLOCKED with reason code; SELL (stop-loss) is RELAYED!
    today = "2026-12-16"
    now = datetime(2026, 12, 16, 10, 0, tzinfo=TW)
    relayed_sides: list[str] = []

    class FakeMarket:
        def account(self, day: str):
            return (
                _obs(day, 60_000, [("2330", 100)], observed_at=f"{day}T10:00:00+08:00"),
                {"2330": _mark(day, 350.0)},
            )

        def deferred_sell_price(self, symbol: str):
            return 350.0

        def signed_packet(self, intent, key, trade_date):
            return {"idempotency_key": key, "trade_date": trade_date, "intent": intent,
                    "expires_at": (now + timedelta(seconds=5)).isoformat()}, "sig"

    def fake_relay(packet, _sig):
        relayed_sides.append(packet["intent"]["side"])
        return {"status": "submitted", "intent_id": "id-1"}

    paper_orders = [
        {"id": 1, "symbol": "2330", "side": "buy", "shares": 100, "price": 350.0, "created_at": "2026-12-15 02:00:00"},
        {"id": 2, "symbol": "2330", "side": "sell", "shares": 100, "price": 345.0, "created_at": "2026-12-16 01:30:00", "note": "stop_loss"},
        {"id": 3, "symbol": "2454", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:40:00"},
    ]
    summary = run_live_intake(
        paper_orders=paper_orders,
        live_config=cfg_daily_breach,
        trading_day_confirmed=True,
        submission_state=lambda: {"status": "live_submission_open", "durable_pause": False,
                                  "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "formal"},
        market=FakeMarket(),
        repository=repo,
        relay=fake_relay,
        status=lambda _k: {"status": "unknown"},
        fees=FEES,
        risk_config=RISK_CONFIG,
        paper_portfolio_value=lambda _o: 100_000.0,
        now=now,
        clock=lambda: now,
        system_sellable_shares=lambda _s: 100,
        live_ledger=ledger,
        is_holiday=lambda _d: False,
    )
    assert "paper_orders:3" in summary["blocked"]
    buy_row = repo.get("paper_orders:3")
    assert buy_row is not None and "live_pause_daily_loss_breached" in str(buy_row["status_reason"])
    assert "paper_orders:2" in summary["relayed"]
    assert relayed_sides == ["sell"]

    # 3. Relay pre-buy gate: blocks BUY with live_pause_daily_loss_breached, allows SELL!
    hmac_secret = "s" * 32
    env = {
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.run.app",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-tok",
        "LIVE_EXECUTION_HMAC_SECRET": hmac_secret,
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-scope-1",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T00:00:00+00:00",
    }
    buy_pkt = {
        "schema_version": PACKET_SCHEMA,
        "idempotency_key": "live-intake:paper_orders:99",
        "trade_date": today,
        "approval": {"approved_by": "Wei", "scope": "wei-scope-1"},
        "intent": {"symbol": "2454", "side": "buy", "requestedShares": 100, "limitPrice": 100.0},
    }
    relay_blocked = relay_execution_live_submit(
        packet=buy_pkt,
        signature=sign_packet(buy_pkt, hmac_secret),
        allow_live_submit=True,
        env=env,
        now=now,
        live_config=cfg_daily_breach,
        live_ledger=ledger,
        is_holiday=lambda _d: False,
    )
    assert relay_blocked["status"] == "blocked"
    assert relay_blocked["reason"] == "live_pause_daily_loss_breached"
    assert relay_blocked["blocked_before_reservation"] is True

    # 4. Gateway _SUBMIT_LOCK gate: blocks BUY with live_pause_daily_loss_breached!
    cert_path = tmp_path / "fake.pfx"
    cert_path.write_bytes(b"fake-cert")
    gw_env = {
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "LIVE_EXECUTION_HMAC_SECRET": hmac_secret,
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-scope-1",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T00:00:00+00:00",
        "SHIOAJI_API_KEY": "k", "SHIOAJI_SECRET_KEY": "s", "SHIOAJI_ACCOUNT_ID": "acc",
        "SHIOAJI_CERT_PATH": str(cert_path), "SHIOAJI_CERT_PASSWORD": "pw", "SHIOAJI_CERT_PERSON_ID": "A123456789",
    }

    class FakeRepo:
        def find_intent(self, key):
            return None
        def daily_side_order_count(self, td, side):
            return 0
        def open_sell_shares(self, td, sym, exclude_key=""):
            return 0
        def reserve_intent(self, pkt):
            raise AssertionError("buy must be blocked before reserve_intent")

    class FakeGateway:
        def assert_live_submission_allowed(self, side=None, trading_date=None):
            return None
        def revalidate_broker_truth(self, symbol):
            return {"account_match": True, "available_cash": 100_000.0, "position_shares": 100, "held_symbols": ["2330"]}

    full_buy_pkt = {
        "schema_version": PACKET_SCHEMA,
        "idempotency_key": "live-intake:paper_orders:100",
        "trade_date": today,
        "generated_at": now.astimezone(timezone.utc).isoformat(),
        "expires_at": (now + timedelta(seconds=5)).astimezone(timezone.utc).isoformat(),
        "approval": {"approved_by": "Wei", "scope": "wei-scope-1"},
        "controls": {"risk_checks_passed": True, "kill_switch_active": False, "market_session_open": True,
                     "trading_day_confirmed": True, "market_phase": "continuous", "broker_truth_ready": True},
        "execution_quote_max_age_ms": {"book": 1500, "l5_board": 5000, "l5_odd_lot": 5000, "signal": 15000},
        "intent": {
            "schemaVersion": "stockvision-order-intent-v1", "tradeDate": today, "symbol": "2454", "side": "buy",
            "liveSubmitRequested": False, "requestedShares": 100, "limitPrice": 100.0, "minPrice": 100.0,
            "maxPrice": 100.0, "orderLegs": [{"lotType": "odd_lot", "shares": 100, "finlabQuantity": 100, "oddLot": True}],
        },
        "execution_snapshots": {"odd_lot": {"schema_version": "authoritative_execution_snapshot_v1", "lot_type": "odd_lot",
                                            "status": "ready", "selected_source": "shioaji_proxy_orderbook",
                                            "max_age_ms": 1500, "bid": 99.5, "ask": 100.0, "age_ms": 100}},
        "broker_truth": {"status": "ready", "observed_at": now.astimezone(timezone.utc).isoformat(),
                         "exchange": "TSE", "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0,
                         "available_cash": 100_000.0, "position_shares": 0},
    }
    gw_res = run_finlab_live_submit(
        packet=full_buy_pkt,
        signature=sign_packet(full_buy_pkt, hmac_secret),
        allow_live_submit=True,
        env=gw_env,
        repository=FakeRepo(),
        gateway=FakeGateway(),
        risk_loader=lambda: RISK_CONFIG,
        live_config_loader=lambda: cfg_daily_breach,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
        now=now.astimezone(timezone.utc),
        live_ledger=ledger,
        is_holiday=lambda _d: False,
    )
    assert gw_res["status"] == "blocked"
    assert gw_res["reason"] == "live_pause_daily_loss_breached"
    assert gw_res["blocked_before_reservation"] is True


# ---------------------------------------------------------------------------
# Scenario 7: Mutation kills (removing each check MUST turn assertions RED)
# ---------------------------------------------------------------------------

def test_scenario_7_mutation_kills_for_w1_w3_w4_checks(monkeypatch):
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.03, cumulative_drawdown_pct=-0.10)

    # Mutation 1: Remove session close check -> intraday observation would wrongly succeed (proves check is load-bearing).
    orig_session_close_at = runner.session_close_at
    monkeypatch.setattr(runner, "session_close_at", lambda _cfg, dt: dt.replace(hour=0, minute=0, second=0, microsecond=0))
    intraday_obs = _obs("2026-12-14", 100_000, observed_at="2026-12-14T10:00:00+08:00")
    # Even with runner bypassed, build_daily_snapshot still enforces F3; neutralizing both proves test catches mutation.
    orig_parse_close = ll._parse_session_close
    monkeypatch.setattr(ll, "_parse_session_close", lambda _s: (0, 0, 0))
    mutated_intraday = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 10, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=intraday_obs,
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store,
    )
    assert mutated_intraday["status"] == "ok", "mutating away session close check must flip rejection to ok"
    monkeypatch.setattr(runner, "session_close_at", orig_session_close_at)
    monkeypatch.setattr(ll, "_parse_session_close", orig_parse_close)

    # Mutation 2: Remove W3 cash reconciliation check -> unrecorded cashflow would wrongly close Day 2.
    ledger2, alert_store2, _ = _sqlite_env()
    _seed_snapshot(ledger2, "2026-12-14", 100_000, prev=None, flow=100_000)
    monkeypatch.setattr(runner, "reconcile_live_cash", lambda **kw: {"matched": True, "close_allowed": True, "reason": None})
    mutated_recon = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger2,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 150_000),
        marks={},
        fills_loader=lambda _d: [],
        alert_store=alert_store2,
    )
    assert mutated_recon["status"] == "ok", "mutating away W3 reconciliation must flip mismatch refusal to ok"

    # Mutation 3: Remove SHA verification -> tampered snapshot would wrongly allow buys.
    ledger3, _, conn3 = _sqlite_env()
    _seed_snapshot(ledger3, "2026-12-14", 100_000, prev=None, flow=100_000)
    conn3.execute("DROP TRIGGER live_daily_snapshots_v1_no_update")
    conn3.execute("UPDATE live_daily_snapshots_v1 SET nav = 999999 WHERE business_date = '2026-12-14'")
    conn3.commit()
    assert ll.evaluate_live_drawdown_pause(
        live_config=live_cfg, ledger=ledger3, today="2026-12-15", side="buy", is_holiday=lambda _d: False,
    )["allowed"] is False
    monkeypatch.setattr(ll, "verify_snapshot_row", lambda _row, _prev: (True, None))
    assert ll.evaluate_live_drawdown_pause(
        live_config=live_cfg, ledger=ledger3, today="2026-12-15", side="buy", is_holiday=lambda _d: False,
    )["allowed"] is True, "mutating away SHA verification must flip tampered-row refusal to allowed"


def test_w4_status_readout_exposes_reason_code_without_secrets():
    ledger, _, _ = _sqlite_env()
    s1 = _seed_snapshot(ledger, "2026-12-14", 100_000, prev=None, flow=100_000)
    _seed_snapshot(ledger, "2026-12-15", 95_000, prev=s1, flow=0.0)
    cfg_on = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.04, cumulative_drawdown_pct=-0.10)

    status = runner.get_live_ledger_status(
        now=datetime(2026, 12, 16, 10, 0, tzinfo=TW),
        kv_json=_kv_reader(cfg_on),
        read_holiday=lambda _k: None,
        ledger=ledger,
    )
    assert status["enabled"] is True
    assert status["buy_paused"] is True
    assert status["reason"] == "live_pause_daily_loss_breached"
    assert status["latest_business_date"] == "2026-12-15"
    assert SCOPE not in json.dumps(status)

    unreadable = runner.get_live_ledger_status(
        now=datetime(2026, 12, 16, 10, 0, tzinfo=TW),
        kv_json=lambda _k: None,
        read_holiday=lambda _k: None,
        ledger=ledger,
    )
    assert unreadable["status"] == "unreadable"
    assert unreadable["reason"] == "live_config_unavailable"


# ---------------------------------------------------------------------------
# CR r1 F2: Missing 1 or 2 close days with fills still closes cleanly
# ---------------------------------------------------------------------------

def _insert_fill(
    conn: sqlite3.Connection,
    *,
    intent_id: str,
    leg_id: str,
    trade_date: str,
    symbol: str,
    side: str,
    lot_type: str,
    filled_shares: int,
    price: float,
    is_day_trade: bool = False,
) -> None:
    intent_json = json.dumps({"symbol": symbol, "side": side, "is_day_trade": is_day_trade})
    conn.execute(
        "INSERT INTO broker_execution_intents "
        "(intent_id,idempotency_key,account_id,trade_date,symbol,side,status,packet_hash,approval_scope,"
        "requested_shares,limit_price,intent_json,packet_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (intent_id, f"idem-{intent_id}", 1, trade_date, symbol, side, "FILLED", "h" * 64, "scope-1",
         filled_shares, price, intent_json, "{}"),
    )
    conn.execute(
        "INSERT INTO broker_execution_legs "
        "(leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,broker_quantity,status,"
        "filled_shares,average_fill_price) VALUES (?,?,?,?,?,?,?,?,?,?)",
        (leg_id, intent_id, "leg-1", f"tag-{leg_id}", lot_type, filled_shares, filled_shares,
         "FILLED", filled_shares, price),
    )
    conn.commit()


def test_f2_missing_one_and_two_close_days_with_fills_closes_cleanly():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")

    def query(sql: str, params: list[Any], timeout: float) -> list[dict[str, Any]]:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]

    fills_loader = lambda day, after=None: runner._default_day_fills(day, query_fn=query, after_date=after)

    # Day 0 (2026-12-14 Mon): closed with 100,000 cash, 0 positions.
    d0 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0),
        marks={},
        fills_loader=fills_loader,
        alert_store=alert_store,
    )
    assert d0["status"] == "ok"

    # 2026-12-15 Tue: Buy 100 shares @ 100 (odd_lot, min comm 1, raw comm 14.25 -> 14, net -10,014).
    # Miss closing on 12/15 (quote unavailable).
    _insert_fill(
        conn, intent_id="i-1215", leg_id="l-1215", trade_date="2026-12-15",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )

    # 2026-12-16 Wed (T+1 for 12/15): bank still 100,000; unsettled = -10,014 (settles 12/17).
    # Must close cleanly by reading fills over (2026-12-14, 2026-12-16]!
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-16",
        now=datetime(2026, 12, 16, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-16", 100_000.0, [("2330", 100)], [("2026-12-17", -10_014.0)]),
        marks={"2330": _mark("2026-12-16", 102.0)},
        fills_loader=fills_loader,
        alert_store=alert_store,
    )
    assert d2["status"] == "ok"
    assert d2["reconciliation"]["matched"] is True

    # Now miss TWO days with fills (2026-12-17 Thu & 2026-12-18 Fri), close on 2026-12-21 Mon!
    # 12/17 buy 100 @ 100 (-10,014, settles 12/21 -> already debited from bank on 12/21)
    # 12/18 buy 100 @ 100 (-10,014, settles 12/22 -> still in unsettled on 12/21)
    # Plus 12/15 settled on 12/17 (-10,014 debited from bank).
    _insert_fill(
        conn, intent_id="i-1217", leg_id="l-1217", trade_date="2026-12-17",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    _insert_fill(
        conn, intent_id="i-1218", leg_id="l-1218", trade_date="2026-12-18",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    # On 12/21: bank = 100,000 - 10,014 (12/15) - 10,014 (12/17) = 79,972; unsettled = -10,014 (12/18).
    d5 = runner.run_live_daily_snapshot(
        business_date="2026-12-21",
        now=datetime(2026, 12, 21, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-21", 79_972.0, [("2330", 300)], [("2026-12-22", -10_014.0)]),
        marks={"2330": _mark("2026-12-21", 105.0)},
        fills_loader=fills_loader,
        alert_store=alert_store,
    )
    assert d5["status"] == "ok"
    assert d5["reconciliation"]["filled_leg_count"] == 2

    # Non-blocking: _default_day_fills extracts is_day_trade from intent_json.
    _insert_fill(
        conn, intent_id="i-dt", leg_id="l-dt", trade_date="2026-12-22",
        symbol="2330", side="sell", lot_type="board_lot", filled_shares=1000, price=100.0, is_day_trade=True,
    )
    dt_fills = runner._default_day_fills("2026-12-22", query_fn=query, after_date="2026-12-21")
    assert len(dt_fills) == 1 and dt_fills[0]["is_day_trade"] is True
    dt_math = ll.compute_fills_cash_impact_and_rounding_tolerance(dt_fills, FEES)
    assert dt_math["tax_twd"] == 150  # 100,000 * 0.0015 dayTradeTax (not 300 normal tax)


# ---------------------------------------------------------------------------
# CR r1 F3: Real corporate actions source, cash_dividend reconciliation & TWR
# ---------------------------------------------------------------------------

def test_f3_dividend_event_unrecorded_blocks_then_cash_dividend_closes_with_twr_return_and_zero_external_flow():
    ledger, alert_store, _ = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    # Day 1: 100,000 cash + 100 shares 2330 @ 1000 = 200,000 NAV.
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-14", 1000.0)},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2: 2330 pays NT$2,500 cash dividend into bank (bank=102,500).
    # Canonical KV market:corporate_actions:v1:2026-12-15 reports cash payable_date=2026-12-15.
    ca_kv = _kv_reader(
        live_cfg,
        corporate_actions_by_day={
            "2026-12-15": [
                {
                    "action_id": "div-2330-2026",
                    "symbol": "2330",
                    "kind": "cash",
                    "ex_date": "2026-11-15",
                    "payable_date": "2026-12-15",
                    "cash_per_share": 25.0,
                    "stock_per_share": 0.0,
                }
            ]
        },
    )

    # 1. Before recording cash_dividend -> does NOT close; reason is dividend event (NOT generic mismatch).
    d2_before = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=ca_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 102_500.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 1000.0)},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_before["status"] == "reconciliation_failed"
    assert d2_before["reason"] == "live_ledger_cash_reconciliation_dividend_event"
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # 2. Record cash_dividend via W2 CLI (dry-run then --apply).
    code_dry, out_dry = cash_flow_cli.run_cli([
        "--flow-id", "div-2330-1215", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "cash_dividend", "--amount", "2500", "--source", "broker_statement",
        "--evidence-sha256", EVIDENCE,
    ], ledger=ledger)
    assert code_dry == 0 and out_dry["applied"] is False

    code_apply, out_apply = cash_flow_cli.run_cli([
        "--flow-id", "div-2330-1215", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "cash_dividend", "--amount", "2500", "--source", "broker_statement",
        "--evidence-sha256", EVIDENCE, "--apply",
    ], ledger=ledger)
    assert code_apply == 0 and out_apply["applied"] is True
    assert ledger.net_flow(SCOPE, "2026-12-15", after="2026-12-14") == 0.0
    assert ledger.cash_dividends_total(SCOPE, "2026-12-15", after="2026-12-14") == 2_500.0

    # 3. Retry closes cleanly; net_external_flow == 0; return_index includes dividend (+1.25% = 202,500/200,000)!
    d2_after = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 30, tzinfo=TW),
        env={},
        kv_json=ca_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 102_500.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 1000.0)},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_after["status"] == "ok"
    assert d2_after["net_external_flow"] == 0.0
    assert d2_after["return_index"] == pytest.approx(202_500.0 / 200_000.0)
    assert d2_after["reconciliation"]["reason"] == "live_ledger_cash_reconciliation_dividend_event_reconciled"
    assert len(d2_after["reconciliation"]["corporate_action_events"]) == 1


def test_f3_corporate_actions_unreadable_never_treated_as_empty():
    ledger, alert_store, _ = _sqlite_env()
    live_cfg = _live_config(mode="live")
    _seed_snapshot(ledger, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)

    # Missing KV key -> corporate_actions_unavailable (never silently [])
    r_missing = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_missing=True),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0),
        marks={},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
    )
    assert r_missing["status"] != "ok"
    assert r_missing["reason"].startswith("live_ledger_corporate_actions_unavailable")
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # KV read exception -> corporate_actions_unavailable
    r_err = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_error=TimeoutError("kv_timeout")),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0),
        marks={},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
    )
    assert r_err["status"] != "ok"
    assert r_err["reason"].startswith("live_ledger_corporate_actions_unavailable")


# ---------------------------------------------------------------------------
# CR r1 F4: Default persistent dedup (16 passes -> 1 alert), rollback on failure, error log when unset
# ---------------------------------------------------------------------------

def test_f4_alert_dedup_16_passes_retry_after_send_failure_and_unset_webhook_logs_error(monkeypatch, caplog):
    ledger, alert_store, _ = _sqlite_env()
    live_cfg = _live_config(mode="live")
    _seed_snapshot(ledger, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)

    # Wire _default_alert_store to our SQLite alert_store (verifies production route uses default store).
    monkeypatch.setattr(runner, "_default_alert_store", lambda: alert_store)

    # Part A: 16 passes in 1 day (14:00..21:30 every 30m) emit ONLY 1 alert!
    sent_alerts: list[dict[str, Any]] = []
    for i in range(16):
        ts = datetime(2026, 12, 15, 14, 0, tzinfo=TW) + timedelta(minutes=30 * i)
        res = runner.run_live_daily_snapshot(
            business_date="2026-12-15",
            now=ts,
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs("2026-12-15", 150_000.0),  # unrecorded +50k mismatch
            marks={},
            fills_loader=lambda _d, _a=None: [],
            alert_sender=lambda p: sent_alerts.append(p) or True,
        )
        assert res["status"] == "reconciliation_failed"
    assert len(sent_alerts) == 1

    # Part B: First send fails -> dedup rolled back -> 2nd pass retries and succeeds -> 3rd pass deduped!
    _, alert_store2, _ = _sqlite_env()
    monkeypatch.setattr(runner, "_default_alert_store", lambda: alert_store2)
    attempts = {"n": 0}

    def flaky_sender(_payload: dict[str, Any]) -> bool:
        attempts["n"] += 1
        return attempts["n"] >= 2

    with caplog.at_level(logging.ERROR, logger=runner.logger.name):
        r1 = runner.run_live_daily_snapshot(
            business_date="2026-12-15",
            now=datetime(2026, 12, 15, 14, 0, tzinfo=TW),
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs("2026-12-15", 150_000.0),
            marks={},
            fills_loader=lambda _d, _a=None: [],
            alert_sender=flaky_sender,
        )
        r2 = runner.run_live_daily_snapshot(
            business_date="2026-12-15",
            now=datetime(2026, 12, 15, 14, 30, tzinfo=TW),
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs("2026-12-15", 150_000.0),
            marks={},
            fills_loader=lambda _d, _a=None: [],
            alert_sender=flaky_sender,
        )
        r3 = runner.run_live_daily_snapshot(
            business_date="2026-12-15",
            now=datetime(2026, 12, 15, 15, 0, tzinfo=TW),
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs("2026-12-15", 150_000.0),
            marks={},
            fills_loader=lambda _d, _a=None: [],
            alert_sender=flaky_sender,
        )
    assert r1["alerted"] is False and r2["alerted"] is True and r3["alerted"] is False
    assert attempts["n"] == 2

    # Part C: Unset DISCORD_WEBHOOK_URL writes logger.error with date + reason (zero secrets/accounts/amounts).
    _, alert_store3, _ = _sqlite_env()
    monkeypatch.setattr(runner, "_default_alert_store", lambda: alert_store3)
    caplog.clear()
    with caplog.at_level(logging.ERROR, logger=runner.logger.name):
        r_unset = runner.run_live_daily_snapshot(
            business_date="2026-12-15",
            now=datetime(2026, 12, 15, 14, 0, tzinfo=TW),
            env={},  # DISCORD_WEBHOOK_URL unset!
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs("2026-12-15", 150_000.0),
            marks={},
            fills_loader=lambda _d, _a=None: [],
        )
    assert r_unset["alerted"] is False
    error_messages = [rec.getMessage() for rec in caplog.records if rec.levelno >= logging.ERROR]
    assert any("2026-12-15" in m and "live_ledger_cash_reconciliation_mismatch" in m for m in error_messages)
    assert all(SCOPE not in m and "150000" not in m for m in error_messages)


# ---------------------------------------------------------------------------
# CR r1 F5: Hung drawdown pause DB check NEVER stalls concurrent stop-loss sells!
# ---------------------------------------------------------------------------

def test_f5_gateway_and_controller_hung_pause_db_never_stalls_concurrent_sell(monkeypatch, tmp_path):
    import services.finlab_live_submit_service as submit_mod

    live_cfg = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.03, cumulative_drawdown_pct=-0.10)
    hmac_secret = "s" * 32
    now = datetime(2026, 12, 16, 10, 0, 0, tzinfo=TW)
    cert_path = tmp_path / "fake.pfx"
    cert_path.write_bytes(b"fake-cert")
    env = {
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "LIVE_EXECUTION_HMAC_SECRET": hmac_secret,
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-scope-1",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T00:00:00+00:00",
        "SHIOAJI_API_KEY": "k", "SHIOAJI_SECRET_KEY": "s", "SHIOAJI_ACCOUNT_ID": "acc",
        "SHIOAJI_CERT_PATH": str(cert_path), "SHIOAJI_CERT_PASSWORD": "pw", "SHIOAJI_CERT_PERSON_ID": "A123456789",
    }

    ledger_entered = threading.Event()
    release_ledger = threading.Event()

    class HangingLedger:
        def latest_account_scope(self, *, before_date: str | None = None):
            ledger_entered.set()
            release_ledger.wait(timeout=5.0)
            return SCOPE

        def latest_two_snapshots(self, account_scope: str, *, before_date: str | None = None):
            return []

    class FakeGateway:
        def __init__(self):
            self.submitted_sides: list[str] = []

        def assert_live_submission_allowed(self, side=None, trading_date=None):
            return None

        def revalidate_broker_truth(self, symbol: str):
            return {"account_match": True, "available_cash": 100_000.0, "position_shares": 100, "held_symbols": ["2330"]}

        def submit_leg(self, **kwargs):
            self.submitted_sides.append(str(kwargs.get("side") or ""))
            return "ord-sell-1"

        def health(self):
            return {"ok": True}

    class FakeRepo:
        def __init__(self):
            self.submitted = 0
            self.legs = [{"leg_id": "l-sell", "leg_key": "0:odd_lot", "lot_type": "odd_lot",
                          "requested_shares": 100, "client_tag": "tag-1", "status": "RESERVED"}]

        def find_intent(self, key: str):
            return None

        def daily_side_order_count(self, td: str, side: str):
            return 0

        def open_sell_shares(self, trade_date: str, symbol: str, *, exclude_key: str = ""):
            return 0

        def system_sellable_shares(self, symbol: str, *, exclude_key: str = ""):
            return 100

        def reserve_intent(self, packet):
            return {"status": "reserved", "intent_id": "i-sell"}

        def list_legs(self, intent_id: str):
            return list(self.legs)

        def claim_leg(self, intent_id: str, leg_key: str):
            return dict(self.legs[0])

        def mark_submit_ack(self, leg_id: str, order_id: str, meta: dict[str, Any]):
            self.submitted += 1
            self.legs[0]["status"] = "ACKNOWLEDGED"
            return {"status": "ACKNOWLEDGED", "broker_order_id": order_id}

        def refresh_intent_status(self, intent_id: str):
            return "ACKNOWLEDGED"

    def _pkt(key: str, side: str, symbol: str, price: float):
        return {
            "schema_version": PACKET_SCHEMA,
            "idempotency_key": f"live-intake:{key}",
            "trade_date": "2026-12-16",
            "generated_at": now.astimezone(timezone.utc).isoformat(),
            "expires_at": (now + timedelta(seconds=5)).astimezone(timezone.utc).isoformat(),
            "approval": {"approved_by": "Wei", "scope": "wei-scope-1"},
            "controls": {
                "risk_checks_passed": True, "kill_switch_active": False, "market_session_open": True,
                "trading_day_confirmed": True, "market_phase": "continuous", "broker_truth_ready": True,
            },
            "execution_quote_max_age_ms": {"book": 1500, "l5_board": 5000, "l5_odd_lot": 5000, "signal": 15000},
            "intent": {
                "schemaVersion": "stockvision-order-intent-v1", "tradeDate": "2026-12-16",
                "symbol": symbol, "side": side, "liveSubmitRequested": False,
                "requestedShares": 100, "limitPrice": price, "minPrice": price, "maxPrice": price,
                "orderLegs": [{"lotType": "odd_lot", "shares": 100, "finlabQuantity": 100, "oddLot": True}],
            },
            "execution_snapshots": {
                "odd_lot": {
                    "schema_version": "authoritative_execution_snapshot_v1", "lot_type": "odd_lot",
                    "status": "ready", "selected_source": "shioaji_proxy_orderbook",
                    "max_age_ms": 1500,
                    "bid": price if side == "sell" else price - 0.5,
                    "ask": price + 0.5 if side == "sell" else price,
                    "age_ms": 100,
                }
            },
            "broker_truth": {
                "status": "ready", "observed_at": now.astimezone(timezone.utc).isoformat(),
                "exchange": "TSE", "reference_price": price, "limit_up": price * 1.1, "limit_down": price * 0.9,
                "available_cash": 100_000.0, "position_shares": 100 if side == "sell" else 0,
            },
        }

    # Shorten timeout to 0.6s in test so test runs fast while still proving concurrent sell doesn't wait!
    monkeypatch.setattr(submit_mod, "PAUSE_CHECK_TIMEOUT_SECONDS", 0.6)
    buy_pkt = _pkt("f5-buy", "buy", "2454", 100.0)
    sell_pkt = _pkt("f5-sell", "sell", "2330", 350.0)
    repo = FakeRepo()
    gw = FakeGateway()
    buy_out: dict[str, Any] = {}

    def _run_buy():
        buy_out["res"] = run_finlab_live_submit(
            packet=buy_pkt,
            signature=sign_packet(buy_pkt, hmac_secret),
            allow_live_submit=True,
            env=env,
            repository=repo,
            gateway=gw,
            risk_loader=lambda: RISK_CONFIG,
            live_config_loader=lambda: live_cfg,
            fees_loader=lambda: FEES,
            snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
            now=now.astimezone(timezone.utc),
            live_ledger=HangingLedger(),
            is_holiday=lambda _d: False,
        )

    t_buy = threading.Thread(target=_run_buy)
    t_buy.start()
    assert ledger_entered.wait(timeout=1.0), "buy thread must enter hanging ledger read"

    # While buy thread is blocked inside HangingLedger, submit concurrent SELL!
    t0 = time.monotonic()
    sell_res = run_finlab_live_submit(
        packet=sell_pkt,
        signature=sign_packet(sell_pkt, hmac_secret),
        allow_live_submit=True,
        env=env,
        repository=repo,
        gateway=gw,
        risk_loader=lambda: RISK_CONFIG,
        live_config_loader=lambda: live_cfg,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
        now=now.astimezone(timezone.utc),
        live_ledger=HangingLedger(),
        is_holiday=lambda _d: False,
    )
    sell_elapsed = time.monotonic() - t0
    assert sell_elapsed < 0.35, f"sell stalled for {sell_elapsed:.3f}s behind hung buy ledger check!"
    assert sell_res["status"] != "blocked" and repo.submitted == 1 and gw.submitted_sides == ["sell"]

    t_buy.join(timeout=2.0)
    release_ledger.set()
    assert buy_out["res"]["status"] == "blocked"
    assert "live_pause_ledger_timeout" in str(buy_out["res"])

    # Controller per-pass check: 3 buys + 1 sell in one pass -> reads ledger ONCE and sell still relays!
    import services.live_intake as intake_mod

    monkeypatch.setattr(intake_mod, "PAUSE_CHECK_TIMEOUT_SECONDS", 0.3)
    _, repo_intake, _ = _sqlite_env()
    ledger_calls = {"n": 0}

    class CountingSlowLedger:
        def latest_account_scope(self, *, before_date: str | None = None):
            ledger_calls["n"] += 1
            time.sleep(0.5)  # exceeds 0.3s cap -> times out cleanly
            return SCOPE

        def latest_two_snapshots(self, account_scope: str, *, before_date: str | None = None):
            ledger_calls["n"] += 1
            time.sleep(0.5)  # exceeds 0.3s cap -> times out cleanly
            return []

    class FakeMarketF5:
        def account(self, day: str):
            return (
                _obs(day, 80_000.0, [("2330", 100)], observed_at=f"{day}T10:00:00+08:00"),
                {"2330": _mark(day, 350.0)},
            )

        def deferred_sell_price(self, symbol: str):
            return 350.0

        def signed_packet(self, intent, key, trade_date):
            return {"idempotency_key": key, "trade_date": trade_date, "intent": intent,
                    "expires_at": (now + timedelta(seconds=5)).isoformat()}, "sig"

    relayed_refs: list[str] = []
    paper_orders = [
        {"id": 1, "symbol": "2330", "side": "buy", "shares": 100, "price": 350.0, "created_at": "2026-12-15 02:00:00"},
        {"id": 2, "symbol": "2454", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:30:00"},
        {"id": 3, "symbol": "2317", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:31:00"},
        {"id": 4, "symbol": "2308", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:32:00"},
        {"id": 5, "symbol": "2330", "side": "sell", "shares": 100, "price": 345.0, "created_at": "2026-12-16 01:33:00", "note": "stop_loss"},
    ]
    summary = run_live_intake(
        paper_orders=paper_orders,
        live_config=live_cfg,
        trading_day_confirmed=True,
        submission_state=lambda: {"status": "live_submission_open", "durable_pause": False,
                                  "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "formal"},
        market=FakeMarketF5(),
        repository=repo_intake,
        relay=lambda pkt, _sig: relayed_refs.append(pkt["intent"]["paperOrderRef"]) or {"status": "submitted"},
        status=lambda _k: {"status": "unknown"},
        fees=FEES,
        risk_config=RISK_CONFIG,
        paper_portfolio_value=lambda _o: 100_000.0,
        now=now,
        clock=lambda: now,
        system_sellable_shares=lambda _s: 100,
        live_ledger=CountingSlowLedger(),
        is_holiday=lambda _d: False,
    )
    assert ledger_calls["n"] == 1, f"expected 1 ledger read per pass across 3 buys, got {ledger_calls['n']}"
    assert relayed_refs == ["paper_orders:5"]
    assert all(f"paper_orders:{i}" in summary["blocked"] for i in (2, 3, 4))


# ---------------------------------------------------------------------------
# CR r1 F6: Day-1 unsettled reconciliation (never closes until broker unsettled reflects Day-1 fills)
# ---------------------------------------------------------------------------

def test_f6_day_one_reconciles_fills_against_broker_unsettled_then_closes_day1_and_day2():
    ledger, alert_store, _ = _sqlite_env()
    live_cfg = _live_config(mode="live")
    day1_fills = [{"symbol": "2330", "side": "buy", "lot_type": "odd_lot", "filled_shares": 100, "average_fill_price": 100.0}]

    # Pass 1 (14:00 TW): Day 1 has buy fill (-10,014), but broker unsettled list is still EMPTY -> MUST NOT close!
    p1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 0, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 100)], settlements=[]),
        marks={"2330": _mark("2026-12-14", 100.0)},
        fills_loader=lambda _d, _a=None: day1_fills,
        alert_store=alert_store,
    )
    assert p1["status"] == "reconciliation_failed"
    assert p1["reason"] == "live_ledger_day1_unsettled_mismatch"
    assert ledger.snapshot_for_date(SCOPE, "2026-12-14") is None

    # Pass 2 (14:30 TW): Broker unsettled now lists -10,014 (settles 12/16) -> Day 1 closes cleanly!
    p2 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 30, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 100)], settlements=[("2026-12-16", -10_014.0)]),
        marks={"2330": _mark("2026-12-14", 100.0)},
        fills_loader=lambda _d, _a=None: day1_fills,
        alert_store=alert_store,
    )
    assert p2["status"] == "ok"
    assert p2["reconciliation"]["day_one"] is True and p2["reconciliation"]["matched"] is True

    # Day 2 (2026-12-15): No new fills, T+1 unsettled still -10,014 -> Day 2 closes cleanly!
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)], settlements=[("2026-12-16", -10_014.0)]),
        marks={"2330": _mark("2026-12-15", 105.0)},
        fills_loader=lambda _d, _a=None: [],
        alert_store=alert_store,
    )
    assert d2["status"] == "ok"


# ---------------------------------------------------------------------------
# Non-blocking: live_cash_flow.py requires explicit --target d1|pg
# ---------------------------------------------------------------------------

def test_live_cash_flow_cli_requires_explicit_target_and_never_implicitly_switches_to_pg(monkeypatch):
    monkeypatch.setenv("CLOUDSQL_EXECUTION_PG_DSN", "postgresql://should-not-auto-connect/db")

    # Missing --target and no --sqlite-path -> fails closed!
    code_missing, out_missing = cash_flow_cli.run_cli([
        "--flow-id", "dep-no-target", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "deposit", "--amount", "10000", "--source", "wei_manual",
        "--evidence-sha256", EVIDENCE,
    ])
    assert code_missing == 1 and out_missing["reason"] == "live_cash_flow_target_required"

    # Explicit --target d1 MUST instantiate LiveLedger (D1) even though CLOUDSQL_EXECUTION_PG_DSN is set!
    called = {"d1": 0, "pg": 0}
    ledger_mem, _, _ = _sqlite_env()
    monkeypatch.setattr(cash_flow_cli, "LiveLedger", lambda *a, **kw: called.__setitem__("d1", called["d1"] + 1) or ledger_mem)
    monkeypatch.setattr(cash_flow_cli, "PgLiveLedger", lambda *a, **kw: called.__setitem__("pg", called["pg"] + 1) or ledger_mem)
    code_d1, out_d1 = cash_flow_cli.run_cli([
        "--target", "d1",
        "--flow-id", "dep-d1-explicit", "--account-scope", SCOPE, "--flow-date", "2026-12-15",
        "--kind", "deposit", "--amount", "10000", "--source", "wei_manual",
        "--evidence-sha256", EVIDENCE,
    ])
    assert code_d1 == 0 and out_d1["ok"] is True
    assert called == {"d1": 1, "pg": 0}
