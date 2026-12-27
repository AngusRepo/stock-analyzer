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
    covered_symbols_by_day: dict[str, list[str]] | None = None,
    default_covered_symbols: list[str] | None = None,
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
            if covered_symbols_by_day is not None and day in covered_symbols_by_day:
                covered = covered_symbols_by_day[day]
            elif default_covered_symbols is not None:
                covered = default_covered_symbols
            else:
                covered = ["2330", "2454", "2317"]
            return {
                "schema_version": "paper-corporate-source-v1",
                "session_date": day,
                "covered_symbols": covered,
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
    _insert_fill(
        conn, intent_id="s1-init-buy", leg_id="s1-init-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=1000.0,
    )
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

    # Ex-rights day even with 0 cash delta: held in pending manual confirmation (SA Ruling #1)!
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
    assert recon_xr["reason"] == "live_ledger_corporate_action_pending_manual_confirmation"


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
    assert unreadable["status"] == "unavailable"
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
        "broker_order_id,filled_shares,average_fill_price) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (leg_id, intent_id, "leg-1", f"tag-{leg_id}", lot_type, filled_shares, filled_shares,
         "FILLED", f"ord-{leg_id}", filled_shares, price),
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

    # CR r3 F4: default day_trade_eligible_account=False charges regular 0.3% tax even if intent_json
    # sets is_day_trade=True; only same-day round-lot buy+sell with day_trade_eligible_account=True gets 0.15%.
    _insert_fill(
        conn, intent_id="i-dt-buy", leg_id="l-dt-buy", trade_date="2026-12-22",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0, is_day_trade=False,
    )
    _insert_fill(
        conn, intent_id="i-dt", leg_id="l-dt", trade_date="2026-12-22",
        symbol="2330", side="sell", lot_type="board_lot", filled_shares=1000, price=100.0, is_day_trade=True,
    )
    dt_fills = runner._default_day_fills("2026-12-22", query_fn=query, after_date="2026-12-21")
    assert len(dt_fills) == 2
    dt_math_off = ll.compute_fills_cash_impact_and_rounding_tolerance(dt_fills, FEES)
    assert dt_math_off["tax_twd"] == 300  # default day_trade_eligible_account=False -> 0.3%
    dt_math_on = ll.compute_fills_cash_impact_and_rounding_tolerance(
        dt_fills, FEES, day_trade_eligible_account=True
    )
    assert dt_math_on["tax_twd"] == 150  # 100,000 * 0.0015 dayTradeTax when eligible + same-day buy+sell


# ---------------------------------------------------------------------------
# CR r1 F3: Real corporate actions source, cash_dividend reconciliation & TWR
# ---------------------------------------------------------------------------

def test_f3_dividend_event_unrecorded_blocks_then_cash_dividend_closes_with_twr_return_and_zero_external_flow():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []
    _insert_fill(
        conn, intent_id="f3-init-buy", leg_id="f3-init-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=1000.0,
    )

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
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    _insert_fill(
        conn, intent_id="f6-d1-buy", leg_id="f6-d1-leg", trade_date="2026-12-14",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    day1_fills = [{"symbol": "2330", "side": "buy", "trade_date": "2026-12-14", "lot_type": "odd_lot", "filled_shares": 100, "average_fill_price": 100.0}]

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


# ---------------------------------------------------------------------------
# CR r2 R1: Real D1BrokerExecutionRepository weighted-avg fill price end-to-end
# ---------------------------------------------------------------------------

def _real_broker_repo(conn: sqlite3.Connection):
    from services.broker_execution_repository import D1BrokerExecutionRepository

    def query(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> list[dict[str, Any]]:
        return [dict(row) for row in conn.execute(sql, params or []).fetchall()]

    def execute(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> dict[str, Any]:
        cur = conn.execute(sql, params or [])
        rows = [dict(row) for row in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"ok": True, "results": rows}

    return D1BrokerExecutionRepository(query_fn=query, execute_fn=execute), query


def _reserve_and_ack_leg(
    repo: Any,
    *,
    key: str,
    trade_date: str,
    symbol: str,
    side: str,
    requested_shares: int,
    limit_price: float,
    lot_type: str,
    broker_order_id: str,
) -> dict[str, Any]:
    finlab_qty = requested_shares // 1000 if lot_type == "board_lot" else requested_shares
    packet = {
        "schema_version": PACKET_SCHEMA,
        "idempotency_key": key,
        "trade_date": trade_date,
        "approval": {"scope": "scope-r1"},
        "intent": {
            "accountId": 1,
            "symbol": symbol,
            "side": side,
            "requestedShares": requested_shares,
            "limitPrice": limit_price,
            "orderLegs": [
                {
                    "lotType": lot_type,
                    "shares": requested_shares,
                    "finlabQuantity": finlab_qty,
                    "oddLot": lot_type == "odd_lot",
                }
            ],
        },
    }
    res = repo.reserve_intent(packet)
    intent_id = str(res["intent_id"])
    claimed = repo.claim_leg(intent_id, f"0:{lot_type}")
    assert claimed is not None
    return repo.mark_submit_ack(str(claimed["leg_id"]), broker_order_id, {"intent_id": intent_id})


def test_r1_real_broker_repo_two_price_three_partial_and_partial_cancel_close_cleanly():
    """CR r2 R1: Real D1BrokerExecutionRepository recomputes weighted average_fill_price from
    DEAL_CALLBACK events (two-price fill, three partial fills, partial fill then cancel) so
    daily ledger closes cleanly within exact rounding tolerance."""
    ledger, alert_store, conn = _sqlite_env()
    repo, query = _real_broker_repo(conn)
    live_cfg = _live_config(mode="live")

    # Day 0: 500,000 cash, 0 positions.
    d0 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 500_000.0),
        marks={},
        execution_query=query,
        alert_store=alert_store,
    )
    assert d0["status"] == "ok"

    # Day 1 (2026-12-15): Two-price fill on 2330: 1,000 @ 100.0 + 1,000 @ 100.5 => 2,000 @ 100.25!
    # Notional = 200,500; comm = floor(200,500 * 0.001425 = 285.7125) = 285; net = -200,785 (tol = 1).
    leg1 = _reserve_and_ack_leg(
        repo, key="r1-two-price", trade_date="2026-12-15", symbol="2330", side="buy",
        requested_shares=2000, limit_price=101.0, lot_type="board_lot", broker_order_id="B-R1-1",
    )
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "B-R1-1", "client_tag": leg1["client_tag"], "filled_shares": 1000, "price": 100.0, "exchange_sequence": "seq-1"},
        source="shioaji_callback",
    )
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "B-R1-1", "client_tag": leg1["client_tag"], "filled_shares": 1000, "price": 100.5, "exchange_sequence": "seq-2"},
        source="shioaji_callback",
    )
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 500_000.0, [("2330", 2000)], [("2026-12-17", -200_785.0)]),
        marks={"2330": _mark("2026-12-15", 101.0)},
        execution_query=query,
        alert_store=alert_store,
    )
    assert d1["status"] == "ok" and d1["reconciliation"]["matched"] is True

    # Day 2 (2026-12-16): Three partial fills on 2454 odd_lot: 100 @ 50.0 + 200 @ 51.0 + 100 @ 52.0 => 400 @ 51.0!
    # Notional = 20,400; comm = floor(20,400 * 0.001425 = 29.07) = 29; net = -20,429 (tol = 1).
    leg2 = _reserve_and_ack_leg(
        repo, key="r1-three-partial", trade_date="2026-12-16", symbol="2454", side="buy",
        requested_shares=400, limit_price=52.0, lot_type="odd_lot", broker_order_id="B-R1-2",
    )
    for seq, sh, px in (("s1", 100, 50.0), ("s2", 200, 51.0), ("s3", 100, 52.0)):
        repo.record_broker_event(
            "DEAL_CALLBACK",
            {"broker_order_id": "B-R1-2", "client_tag": leg2["client_tag"], "filled_shares": sh, "price": px, "exchange_sequence": seq},
            source="shioaji_callback",
        )
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-16",
        now=datetime(2026, 12, 16, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs(
            "2026-12-16", 500_000.0, [("2330", 2000), ("2454", 400)],
            [("2026-12-17", -200_785.0), ("2026-12-18", -20_429.0)],
        ),
        marks={"2330": _mark("2026-12-16", 101.0), "2454": _mark("2026-12-16", 51.5)},
        execution_query=query,
        alert_store=alert_store,
    )
    assert d2["status"] == "ok" and d2["reconciliation"]["matched"] is True

    # Day 3 (2026-12-17): Partial fill (200 of 500 @ 40.0) then CANCELLED on 2317!
    # Notional = 8,000; comm = floor(8,000 * 0.001425 = 11.4) = 11; net = -8,011.
    # Also Day 1 (-200,785) settled in bank today => bank = 500,000 - 200,785 = 299,215.
    leg3 = _reserve_and_ack_leg(
        repo, key="r1-partial-cancel", trade_date="2026-12-17", symbol="2317", side="buy",
        requested_shares=500, limit_price=40.0, lot_type="odd_lot", broker_order_id="B-R1-3",
    )
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "B-R1-3", "client_tag": leg3["client_tag"], "filled_shares": 200, "price": 40.0, "exchange_sequence": "c1"},
        source="shioaji_callback",
    )
    repo.record_broker_event(
        "ORDER_CALLBACK",
        {"broker_order_id": "B-R1-3", "client_tag": leg3["client_tag"], "status": "Cancelled", "exchange_sequence": "c2"},
        source="shioaji_callback",
    )
    d3 = runner.run_live_daily_snapshot(
        business_date="2026-12-17",
        now=datetime(2026, 12, 17, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs(
            "2026-12-17", 299_215.0, [("2330", 2000), ("2454", 400), ("2317", 200)],
            [("2026-12-18", -20_429.0), ("2026-12-21", -8_011.0)],
        ),
        marks={"2330": _mark("2026-12-17", 101.0), "2454": _mark("2026-12-17", 51.5), "2317": _mark("2026-12-17", 40.5)},
        execution_query=query,
        alert_store=alert_store,
    )
    assert d3["status"] == "ok" and d3["reconciliation"]["matched"] is True


# ---------------------------------------------------------------------------
# CR r2 R2: Day-1 compares ONLY unsettled T+2 fills using TW trading calendar
# ---------------------------------------------------------------------------

def test_r2_day_one_delayed_1_2_3_5_days_and_holiday_only_compares_unsettled_fills():
    """CR r2 R2: Day-1 delayed by 1, 2, 3, and 5 trading days (and spanning holidays) closes cleanly;
    same-day fill still missing from broker unsettled list STILL refuses to close."""
    live_cfg = _live_config(mode="live")

    # Fill on Mon 2026-12-14: 100 shares @ 100 => -10,014, T+2 settlement = Wed 2026-12-16 (no holiday).
    for close_day, settlements, expect_settled_excluded in [
        ("2026-12-15", [("2026-12-16", -10_014.0)], 0),  # +1 trading day: still unsettled!
        ("2026-12-16", [], 1),                            # +2 trading days: already settled in bank!
        ("2026-12-17", [], 1),                            # +3 trading days: already settled in bank!
        ("2026-12-21", [], 1),                            # +5 trading days: already settled in bank!
    ]:
        ledger, alert_store, conn = _sqlite_env()
        _insert_fill(
            conn, intent_id="r2-buy", leg_id="r2-leg", trade_date="2026-12-14",
            symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
        )
        bank_cash = 100_000.0 if settlements else 89_986.0
        res = runner.run_live_daily_snapshot(
            business_date=close_day,
            now=datetime.fromisoformat(f"{close_day}T14:05:00+08:00"),
            env={},
            kv_json=_kv_reader(live_cfg),
            read_holiday=lambda _k: None,
            ledger=ledger,
            has_live_orders=lambda: True,
            observation=_obs(close_day, bank_cash, [("2330", 100)], settlements=settlements),
            marks={"2330": _mark(close_day, 102.0)},
            alert_store=alert_store,
        )
        assert res["status"] == "ok", f"close_day={close_day} failed: {res}"
        assert res["reconciliation"]["settled_excluded_fill_count"] == expect_settled_excluded

    # Spanning a TWSE holiday: Tue 2026-12-15 is a holiday -> Mon 12/14 fill settles Thu 2026-12-17!
    def holiday_1215(key: str) -> Any:
        return "1" if key == "holiday:2026-12-15" else None

    ledger_h, alert_h, conn_h = _sqlite_env()
    _insert_fill(
        conn_h, intent_id="r2-h-buy", leg_id="r2-h-leg", trade_date="2026-12-14",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    # On Wed 2026-12-16 with holiday on 12/15, fill is STILL unsettled (settles 12/17) -> empty unsettled MUST fail!
    res_h_missing = runner.run_live_daily_snapshot(
        business_date="2026-12-16",
        now=datetime(2026, 12, 16, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=holiday_1215,
        ledger=ledger_h,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-16", 100_000.0, [("2330", 100)], settlements=[]),
        marks={"2330": _mark("2026-12-16", 102.0)},
        alert_store=alert_h,
    )
    assert res_h_missing["status"] == "reconciliation_failed"
    assert res_h_missing["reason"] == "live_ledger_day1_unsettled_mismatch"

    # On Thu 2026-12-17 (T+2 with holiday skipped), fill is settled -> closes cleanly!
    res_h_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-17",
        now=datetime(2026, 12, 17, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=holiday_1215,
        ledger=ledger_h,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-17", 89_986.0, [("2330", 100)], settlements=[]),
        marks={"2330": _mark("2026-12-17", 102.0)},
        alert_store=alert_h,
    )
    assert res_h_ok["status"] == "ok" and res_h_ok["reconciliation"]["settled_excluded_fill_count"] == 1

    # Mixed old settled fill (12/14) + same-day unsettled fill (12/17) missing from broker unsettled -> STILL refuses!
    ledger_m, alert_m, conn_m = _sqlite_env()
    _insert_fill(
        conn_m, intent_id="r2-old", leg_id="r2-old-leg", trade_date="2026-12-14",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    _insert_fill(
        conn_m, intent_id="r2-today", leg_id="r2-today-leg", trade_date="2026-12-17",
        symbol="2454", side="buy", lot_type="odd_lot", filled_shares=50, price=200.0,
    )
    res_same_day_missing = runner.run_live_daily_snapshot(
        business_date="2026-12-17",
        now=datetime(2026, 12, 17, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger_m,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-17", 89_986.0, [("2330", 100), ("2454", 50)], settlements=[]),
        marks={"2330": _mark("2026-12-17", 100.0), "2454": _mark("2026-12-17", 200.0)},
        alert_store=alert_m,
    )
    assert res_same_day_missing["status"] == "reconciliation_failed"
    assert res_same_day_missing["reason"] == "live_ledger_day1_unsettled_mismatch"
    assert res_same_day_missing["reconciliation"]["settled_excluded_fill_count"] == 1


# ---------------------------------------------------------------------------
# CR r2 R3 + SA Ruling #1: Ex-rights / Stock Dividend / Capital Reduction / Cash Capital Increase
# ---------------------------------------------------------------------------

def test_r3_sa1_ex_rights_holds_pending_manual_confirmation_until_m1c_confirms_and_cash_matches():
    """SA Ruling #1: ex-rights/stock-dividend/capital-reduction/cash-capital-increase blocks close
    + alerts until M1-c records confirmation with Wei approval text; after confirmation closes
    cleanly; mismatched cash STILL blocks!"""
    import live_corporate_action_confirm as ca_confirm_cli

    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []
    _insert_fill(
        conn, intent_id="r3-buy", leg_id="r3-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=1000.0,
    )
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
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2 (2026-12-15): Stock dividend (kind='stock') on 2330.
    xr_kv = _kv_reader(
        live_cfg,
        corporate_actions_by_day={
            "2026-12-15": [
                {
                    "action_id": "xr-2330-2026",
                    "symbol": "2330",
                    "kind": "stock",
                    "ex_date": "2026-12-15",
                    "payable_date": "2026-12-30",
                    "stock_per_share": 0.1,
                }
            ]
        },
    )
    # Before M1-c confirmation: blocks in pending_manual_confirmation + alerts!
    d2_before = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=xr_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 910.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_before["status"] == "reconciliation_failed"
    assert d2_before["reason"] == "live_ledger_corporate_action_pending_manual_confirmation"
    assert d2_before["alerted"] is True and len(alerts) == 1
    assert "live_corporate_action_confirm.py" in alerts[0]["embeds"][0]["description"]
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # Empty wei_approval_text rejected by CLI (exit 2).
    bad_code, bad_out = ca_confirm_cli.run_cli([
        "--confirmation-id", "ca-bad-1", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "stock_dividend",
        "--wei-approval-text", "   ", "--evidence-sha256", EVIDENCE,
    ], ledger=ledger)
    assert bad_code == 2 and bad_out["reason"] == "live_corporate_action_confirmation_approval_text_required"

    # Dry-run succeeds without writing; --apply writes append-only confirmation!
    dry_code, dry_out = ca_confirm_cli.run_cli([
        "--confirmation-id", "ca-2330-20261215", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "stock_dividend",
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 配股確認，照券商持股與現金關帳",
        "--evidence-sha256", EVIDENCE,
    ], ledger=ledger)
    assert dry_code == 0 and dry_out["ok"] is True and dry_out["applied"] is False
    assert ledger.list_corporate_action_confirmations(SCOPE, "2026-12-15") == []

    apply_code, apply_out = ca_confirm_cli.run_cli([
        "--confirmation-id", "ca-2330-20261215", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "stock_dividend",
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 配股確認，照券商持股與現金關帳",
        "--evidence-sha256", EVIDENCE, "--apply",
    ], ledger=ledger)
    assert apply_code == 0 and apply_out["applied"] is True

    # Even AFTER confirmation, mismatched cash amount STILL blocks!
    d2_bad_cash = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 30, tzinfo=TW),
        env={},
        kv_json=xr_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 105_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 910.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_bad_cash["status"] == "reconciliation_failed"
    assert d2_bad_cash["reason"] == "live_ledger_cash_reconciliation_ex_rights_event"
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # With matching cash after confirmation: closes cleanly preserving confirmation metadata!
    d2_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 15, 0, tzinfo=TW),
        env={},
        kv_json=xr_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 910.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_ok["status"] == "ok"
    assert d2_ok["reconciliation"]["reason"] == "live_ledger_corporate_action_ex_rights_confirmed"
    assert d2_ok["reconciliation"]["confirmed_corporate_actions"][0]["confirmation_id"] == "ca-2330-20261215"

    # Also verify capital_reduction and cash_capital_increase hold in pending_manual_confirmation.
    for ev_type in ("capital_reduction", "cash_capital_increase"):
        rec = ll.reconcile_live_cash(
            previous_snapshot={"cash": 100_000.0, "unsettled_net": 0.0, "business_date": "2026-12-15"},
            observation=_obs("2026-12-16", 100_000.0),
            business_date="2026-12-16",
            recorded_cashflows=0.0,
            today_fills=[],
            fees=FEES,
            corporate_actions=[{"symbol": "2330", "event_type": ev_type, "date": "2026-12-16"}],
        )
        assert rec["matched"] is False
        assert rec["reason"] == "live_ledger_corporate_action_pending_manual_confirmation"


# ---------------------------------------------------------------------------
# CR r2 R4 + SA Ruling #2: Status route hard 4s budget using fast_fail=True
# ---------------------------------------------------------------------------

def test_r4_sa2_submission_state_route_returns_under_4s_when_ledger_stalls_5s(monkeypatch):
    """CR r2 R4 + SA #2: Even when ledger stalls for 5s (both pause.enabled=true and false),
    GET /finlab/execution/submission-state returns in < 2.0s (well under 4.0s), primary
    submission control status stays intact, and drawdown_pause reports status='unavailable'."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    import routers.finlab as finlab_router

    class FastControl:
        def state_with_trial_ui_status(self, **kw):
            return {
                "status": "live_submission_open",
                "durable_pause": False,
                "trial_authorization": {"trial_enabled": True, "valid": True},
            }

    seen_init: list[dict[str, Any]] = []

    class StallingLedger:
        def __init__(self, *, fast_fail: bool = False, read_timeout: float = 5.0, **kw):
            seen_init.append({"fast_fail": fast_fail, "read_timeout": read_timeout})

        def latest_account_scope(self, **kw):
            time.sleep(5.0)
            return SCOPE

        def latest_two_snapshots(self, *a, **kw):
            time.sleep(5.0)
            return []

    monkeypatch.setattr(finlab_router, "D1SubmissionControl", lambda: FastControl())
    monkeypatch.setattr(runner, "LiveLedger", StallingLedger)

    app = FastAPI()
    app.include_router(finlab_router.router)
    client = TestClient(app)

    for pause_enabled in (False, True):
        cfg = _live_config(mode="live", pause_enabled=pause_enabled, daily_loss_pct=-0.05 if pause_enabled else None)
        monkeypatch.setattr("services.kv_client.get_json", lambda key, **kw: cfg if key == "trading:live_config" else None)
        monkeypatch.setattr("services.kv_client.get", lambda key, **kw: None)

        t0 = time.monotonic()
        resp = client.get("/finlab/execution/submission-state")
        elapsed = time.monotonic() - t0
        assert resp.status_code == 200
        body = resp.json()
        assert elapsed < 2.0, f"Status route must return < 2.0s (hard cap 4.0s), took {elapsed:.2f}s"
        assert body["status"] == "live_submission_open", "Primary control status must stay intact!"
        assert body["drawdown_pause"]["status"] == "unavailable"
        assert body["drawdown_pause"]["reason"] == "live_ledger_status_timeout"

    assert len(seen_init) >= 2
    assert all(item["fast_fail"] is True and item["read_timeout"] <= 1.0 for item in seen_init)


# ---------------------------------------------------------------------------
# CR r2 R5: Closed-day guard (cash_dividend & commission_rebate), not-yet-settled & covered_symbols
# ---------------------------------------------------------------------------

def test_r5_hole1_closed_day_dividend_and_rebate_rejected_with_next_open_date_and_not_yet_settled_reason():
    """CR r2 R5 Hole 1:
    - Recording cash_dividend or commission_rebate for flow_date <= latest_closed_business_date
      is REJECTED with live_cash_flow_date_already_closed and CLI prints next_open_trading_date.
    - Dividend event day with 0 cash diff sets reason='live_ledger_dividend_not_yet_settled'."""
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    _insert_fill(
        conn, intent_id="r5-buy", leg_id="r5-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=1000.0,
    )
    # Day 1 (2026-12-14 Mon): closed cleanly.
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
        alert_store=alert_store,
    )
    assert d1["status"] == "ok"

    # Day 2 (2026-12-18 Fri): Dividend event day, but dividend NOT yet credited at 14:00 (0 cash diff).
    # Closes with reason='live_ledger_dividend_not_yet_settled' (NOT 'reconciled')!
    div_kv = _kv_reader(
        live_cfg,
        corporate_actions_by_day={
            "2026-12-18": [
                {"action_id": "div-1", "symbol": "2330", "kind": "cash", "ex_date": "2026-11-20", "payable_date": "2026-12-18"}
            ]
        },
    )
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-18",
        now=datetime(2026, 12, 18, 14, 5, tzinfo=TW),
        env={},
        kv_json=div_kv,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-18", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-18", 1000.0)},
        alert_store=alert_store,
    )
    assert d2["status"] == "ok"
    assert d2["reconciliation"]["reason"] == "live_ledger_dividend_not_yet_settled"

    # Evening dividend arrives (+500): trying to record on closed Fri 2026-12-18 MUST be rejected
    # and recommend Mon 2026-12-21 (skipping weekend)! Same for commission_rebate!
    for kind in ("cash_dividend", "commission_rebate"):
        c_dry, out_dry = cash_flow_cli.run_cli([
            "--flow-id", f"{kind}-closed-dry", "--account-scope", SCOPE,
            "--flow-date", "2026-12-18", "--kind", kind, "--amount", "500",
            "--source", "broker_statement", "--evidence-sha256", EVIDENCE,
        ], ledger=ledger)
        assert c_dry == 1 and out_dry["reason"] == "live_cash_flow_date_already_closed"
        assert out_dry["next_open_trading_date"] == "2026-12-21"

        c_app, out_app = cash_flow_cli.run_cli([
            "--flow-id", f"{kind}-closed-apply", "--account-scope", SCOPE,
            "--flow-date", "2026-12-18", "--kind", kind, "--amount", "500",
            "--source", "broker_statement", "--evidence-sha256", EVIDENCE, "--apply",
        ], ledger=ledger)
        assert c_app == 1 and out_app["reason"] == "live_cash_flow_date_already_closed"
        assert out_app["next_open_trading_date"] == "2026-12-21"

    # Recording on recommended next open trading date (2026-12-21 Mon) succeeds, and 12/21 closes cleanly!
    c_ok, out_ok = cash_flow_cli.run_cli([
        "--flow-id", "div-20261221", "--account-scope", SCOPE,
        "--flow-date", "2026-12-21", "--kind", "cash_dividend", "--amount", "500",
        "--source", "broker_statement", "--evidence-sha256", EVIDENCE, "--apply",
    ], ledger=ledger)
    assert c_ok == 0 and out_ok["applied"] is True
    d3 = runner.run_live_daily_snapshot(
        business_date="2026-12-21",
        now=datetime(2026, 12, 21, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-21", 100_500.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-21", 1000.0)},
        alert_store=alert_store,
    )
    assert d3["status"] == "ok" and d3["net_external_flow"] == 0.0
    assert d3["return_index"] == pytest.approx(200_500.0 / 200_000.0)


def test_r5_hole2_covered_symbols_distinguishes_uncovered_held_symbol_on_cash_mismatch():
    """CR r2 R5 Hole 2: If live holds 2330 but market:corporate_actions:v1 only covers [2454],
    clean cash still closes (recording uncovered symbol), while cash mismatch emits
    live_ledger_corporate_actions_symbol_not_covered:2330."""
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []
    _insert_fill(
        conn, intent_id="r5h2-buy", leg_id="r5h2-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=1000.0,
    )
    kv_uncovered = _kv_reader(live_cfg, default_covered_symbols=["2454"])

    # Day 1: Cash matches cleanly -> closes cleanly while preserving uncovered_corporate_action_symbols=['2330'].
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=kv_uncovered,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-14", 1000.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"
    assert d1["reconciliation"]["uncovered_corporate_action_symbols"] == ["2330"]

    # Day 2: 2330 received +500 dividend (not in corporate_actions because 2330 is NOT in covered_symbols!)
    # Cash mismatches -> MUST emit live_ledger_corporate_actions_symbol_not_covered:2330!
    d2 = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=kv_uncovered,
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_500.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 1000.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2["status"] == "reconciliation_failed"
    assert d2["reason"] == "live_ledger_corporate_actions_symbol_not_covered:2330"
    assert d2["alerted"] is True
    assert "2330" in alerts[0]["embeds"][0]["description"]


# ---------------------------------------------------------------------------
# CR r2 R6: commission_rebate wired end-to-end into CLI, reconcile_live_cash & TWR
# ---------------------------------------------------------------------------

def test_r6_commission_rebate_cli_reconciles_cash_and_counts_toward_twr_return():
    ledger, alert_store, _ = _sqlite_env()
    live_cfg = _live_config(mode="live")
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0),
        marks={},
        alert_store=alert_store,
    )
    assert d1["status"] == "ok"

    # Day 2: +534 monthly commission rebate arrives -> fails before recording.
    d2_before = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_534.0),
        marks={},
        alert_store=alert_store,
    )
    assert d2_before["status"] == "reconciliation_failed"

    # Record via tools/live/live_cash_flow.py --kind commission_rebate --apply
    code, out = cash_flow_cli.run_cli([
        "--flow-id", "rebate-20261215", "--account-scope", SCOPE,
        "--flow-date", "2026-12-15", "--kind", "commission_rebate", "--amount", "534",
        "--source", "broker_statement", "--evidence-sha256", EVIDENCE, "--apply",
    ], ledger=ledger)
    assert code == 0 and out["applied"] is True

    d2_after = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 30, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_534.0),
        marks={},
        alert_store=alert_store,
    )
    assert d2_after["status"] == "ok"
    assert d2_after["net_external_flow"] == 0.0
    assert d2_after["reconciliation"]["recorded_commission_rebates"] == 534.0
    assert d2_after["return_index"] == pytest.approx(100_534.0 / 100_000.0)


# ---------------------------------------------------------------------------
# CR r2 W1 & W2 + SA Ruling #3: Holdings reconciliation + emergency manual sell recovery
# ---------------------------------------------------------------------------

def test_w2_sa3_broker_holdings_changed_while_fills_late_refuses_close_zero_inflated_nav():
    """W2 + SA #3: Broker holdings updated (+100 shares 2330) while fills & unsettled are still late
    -> refuses to close (0 snapshot written, no inflated NAV!), emits alert naming symbol & diff;
    once fills & unsettled arrive, closes cleanly."""
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=datetime(2026, 12, 14, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0),
        marks={},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2 Pass 1: Broker already shows 100 shares of 2330 (+10,000), but fill callback & unsettled are LATE!
    # Cash is still 100,000, unsettled is still 0 -> cash alone would match, inflating NAV by +10%!
    # W2 holdings check MUST refuse to close!
    d2_late = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 5, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)], settlements=[]),
        marks={"2330": _mark("2026-12-15", 100.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_late["status"] == "reconciliation_failed"
    assert d2_late["reason"] == "live_ledger_holdings_mismatch"
    assert d2_late["alerted"] is True and len(alerts) == 1
    assert "2330" in alerts[0]["embeds"][0]["description"]
    assert "+100" in alerts[0]["embeds"][0]["description"]
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # Day 2 Pass 2 (30m later): Fill & unsettled (-10,014) arrive -> closes cleanly with exact NAV!
    _insert_fill(
        conn, intent_id="w2-buy", leg_id="w2-leg", trade_date="2026-12-15",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    d2_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 35, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)], settlements=[("2026-12-17", -10_014.0)]),
        marks={"2330": _mark("2026-12-15", 100.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_ok["status"] == "ok"
    assert d2_ok["return_index"] == pytest.approx(99_986.0 / 100_000.0)


def test_w1_emergency_manual_sell_blocks_until_aligned_then_closes_preserving_twr_return():
    """W1: When Wei manually sells 100 shares of 2330 without a system sell order, daily close
    refuses + alerts (naming 2330 & -100 diff); after align_ledger_with_broker, daily close
    succeeds cleanly preserving return continuity (NOT treated as external deposit), and Day 3
    resumes strict cash reconciliation."""
    from services.live_position_alignment import align_ledger_with_broker

    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []
    _insert_fill(
        conn, intent_id="w1-buy", leg_id="w1-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=350.0,
    )

    # Use explicit ledger clock matching day timestamps so alignment event_time orders strictly after Day 1.
    clock_box = [datetime(2026, 12, 14, 14, 5, tzinfo=TW)]
    ledger._now = lambda: clock_box[0]

    # Day 1 (2026-12-14): 100,000 cash + 100 shares 2330 @ 350 = 135,000 NAV.
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14",
        now=clock_box[0],
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-14", 350.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok" and d1["return_index"] == pytest.approx(1.0)

    # Day 2 (2026-12-15): Wei manually sold 100 shares of 2330 in broker app for +34,846 unsettled!
    # Broker observation: 100,000 cash, +34,846 unsettled (settles 12/17), 0 shares!
    clock_box[0] = datetime(2026, 12, 15, 14, 5, tzinfo=TW)
    obs_d2 = _obs("2026-12-15", 100_000.0, [], settlements=[("2026-12-17", 34_846.0)])
    d2_before = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=clock_box[0],
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=obs_d2,
        marks={},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_before["status"] == "reconciliation_failed"
    assert d2_before["reason"] == "live_ledger_holdings_mismatch"
    assert d2_before["alerted"] is True and len(alerts) == 1
    assert "2330" in alerts[0]["embeds"][0]["description"]
    assert "-100" in alerts[0]["embeds"][0]["description"]
    assert ledger.snapshot_for_date(SCOPE, "2026-12-15") is None

    # Shared alignment helper aligns ledger to broker holdings (100 -> 0, delta_shares = -100)
    # with explicit alignment_kind='manual_sell' & exact net_proceeds_twd=34,846 (CR r3 F1).
    align_res = align_ledger_with_broker(
        ledger._query,
        ledger._execute,
        obs_d2,
        actor="m1-c",
        reason="Wei emergency manual sell 2330 100 shares",
        request_id="align-w1-20261215",
        alignment_kind="manual_sell",
        net_proceeds_twd=34_846.0,
        business_date="2026-12-15",
        account_scope=SCOPE,
        today="2026-12-15",
        now=datetime(2026, 12, 15, 14, 20, tzinfo=TW),
    )
    assert align_res["aligned"] is True and align_res["adjustments"][0]["delta_shares"] == -100
    assert align_res["net_proceeds_twd"] == 34_846.0

    # Day 2 retry after alignment: closes cleanly preserving TWR return (134,846 / 135,000), net_external_flow=0!
    clock_box[0] = datetime(2026, 12, 15, 14, 30, tzinfo=TW)
    d2_after = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=clock_box[0],
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=obs_d2,
        marks={},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_after["status"] == "ok"
    assert d2_after["net_external_flow"] == 0.0
    assert d2_after["reconciliation"]["reason"] == "live_ledger_cash_reconciliation_broker_alignment_reconciled"
    assert d2_after["return_index"] == pytest.approx(134_846.0 / 135_000.0)

    # Day 3 (2026-12-16): Alignment was consumed by Day 2; an unrecorded +1,000 cash jump MUST STILL fail!
    clock_box[0] = datetime(2026, 12, 16, 14, 5, tzinfo=TW)
    d3_mismatch = runner.run_live_daily_snapshot(
        business_date="2026-12-16",
        now=clock_box[0],
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-16", 101_000.0, [], settlements=[("2026-12-17", 34_846.0)]),
        marks={},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d3_mismatch["status"] == "reconciliation_failed"
    assert d3_mismatch["reason"] == "live_ledger_cash_reconciliation_mismatch"


# ---------------------------------------------------------------------------
# CR r2 SA Ruling #4 & Non-blocking: exact threshold boundary, gateway fast_fail, relay cache share
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("line", [-0.07, -0.08, -0.09, -0.10, -0.11, -0.19, -0.20])
def test_sa4_drawdown_exact_threshold_boundary_always_triggers_pause(line: float):
    """SA #4: Exact hits at -7%, -8%, -9%, -10%, -11%, -19%, -20% MUST pause despite float rounding."""
    ledger, _, _ = _sqlite_env()
    s1 = _seed_snapshot(ledger, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    exact_nav = round(100_000.0 * (1.0 + line), 2)
    _seed_snapshot(ledger, "2026-12-15", exact_nav, prev=s1, flow=0.0)

    cfg_daily = _live_config(mode="live", pause_enabled=True, daily_loss_pct=line, cumulative_drawdown_pct=-0.50)
    res_daily = ll.evaluate_live_drawdown_pause(
        live_config=cfg_daily, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    assert res_daily["allowed"] is False and res_daily["reason"] == "live_pause_daily_loss_breached"

    cfg_cum = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.50, cumulative_drawdown_pct=line)
    res_cum = ll.evaluate_live_drawdown_pause(
        live_config=cfg_cum, ledger=ledger, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    assert res_cum["allowed"] is False and res_cum["reason"] == "live_pause_cumulative_drawdown_breached"

    # Strictly better than line by 1 bps MUST still allow!
    ledger_ok, _, _ = _sqlite_env()
    s1_ok = _seed_snapshot(ledger_ok, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    _seed_snapshot(ledger_ok, "2026-12-15", round(100_000.0 * (1.0 + line + 0.0001), 2), prev=s1_ok, flow=0.0)
    res_ok = ll.evaluate_live_drawdown_pause(
        live_config=cfg_daily, ledger=ledger_ok, today="2026-12-16", side="buy", is_holiday=lambda _d: False,
    )
    assert res_ok["allowed"] is True


def test_sa4_drawdown_boundary_kills_lt_vs_le_mutation():
    """Exact IEEE 754 equality at line + DRAWDOWN_THRESHOLD_EPSILON pauses (<=), while strictly above allows."""
    ledger, _, _ = _sqlite_env()
    # Power-of-2 NAV (65,536 -> 57,344) gives exact -0.125; line = -0.125 - eps => line + eps == -0.125 bit-for-bit.
    _seed_snapshot(ledger, "2026-12-14", 65_536.0, prev=None, flow=65_536.0)
    line = -0.125 - ll.DRAWDOWN_THRESHOLD_EPSILON
    assert (57_344.0 / 65_536.0 - 1.0) == (line + ll.DRAWDOWN_THRESHOLD_EPSILON)
    cfg = _live_config(mode="live", pause_enabled=True, daily_loss_pct=line, cumulative_drawdown_pct=-0.50)
    res_at_bound = ll.evaluate_live_drawdown_pause(
        live_config=cfg, ledger=ledger, today="2026-12-15", side="buy",
        is_holiday=lambda _d: False, current_nav=57_344.0,
    )
    assert res_at_bound["allowed"] is False and res_at_bound["reason"] == "live_pause_daily_loss_breached"

    res_above = ll.evaluate_live_drawdown_pause(
        live_config=cfg, ledger=ledger, today="2026-12-15", side="buy",
        is_holiday=lambda _d: False, current_nav=57_345.0,
    )
    assert res_above["allowed"] is True


def test_sa4_gateway_instantiates_live_ledger_with_fast_fail_true(monkeypatch, tmp_path):
    """SA #4: Changing gateway's LiveLedger(fast_fail=True) -> False MUST turn this test RED!"""
    import services.finlab_live_submit_service as submit_svc

    captured: list[dict[str, Any]] = []
    ledger_mem, _, _ = _sqlite_env()
    s1 = _seed_snapshot(ledger_mem, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    _seed_snapshot(ledger_mem, "2026-12-15", 90_000.0, prev=s1, flow=0.0)

    def spy_live_ledger(*, fast_fail: bool = False, read_timeout: float = 5.0, **kw):
        captured.append({"fast_fail": fast_fail, "read_timeout": read_timeout})
        return ledger_mem

    monkeypatch.setattr(submit_svc, "LiveLedger", spy_live_ledger)
    cfg_on = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.05, cumulative_drawdown_pct=-0.10)
    hmac_secret = "s" * 32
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
            return {"account_match": True, "available_cash": 100_000.0, "position_shares": 0, "held_symbols": []}

    now = datetime(2026, 12, 16, 10, 0, tzinfo=TW)
    today = "2026-12-16"
    pkt = {
        "schema_version": PACKET_SCHEMA,
        "idempotency_key": "live-intake:paper_orders:gw-ff-buy",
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
    res = run_finlab_live_submit(
        packet=pkt,
        signature=sign_packet(pkt, hmac_secret),
        allow_live_submit=True,
        env=gw_env,
        gateway=FakeGateway(),
        repository=FakeRepo(),
        risk_loader=lambda: RISK_CONFIG,
        live_config_loader=lambda: cfg_on,
        fees_loader=lambda: FEES,
        snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
        is_holiday=lambda _d: False,
        now=now.astimezone(timezone.utc),
    )
    assert res["status"] == "blocked" and res["reason"] == "live_pause_daily_loss_breached"
    assert len(captured) == 1
    assert captured[0]["fast_fail"] is True, "Gateway MUST construct LiveLedger(fast_fail=True)!"
    assert captured[0]["read_timeout"] <= ll.PAUSE_CHECK_TIMEOUT_SECONDS


def test_cr2_intake_shares_per_pass_drawdown_result_with_relay_single_ledger_read():
    """CR r2 #2: Controller evaluates drawdown pause ONCE per pass and forwards drawdown_pause_eval
    to relay_execution_live_submit so 3 buy orders read the ledger 1 time total (not 4 times!)."""
    ledger, intake_repo, _ = _sqlite_env()
    s1 = _seed_snapshot(ledger, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    _seed_snapshot(ledger, "2026-12-15", 101_000.0, prev=s1, flow=0.0)
    cfg_on = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.05, cumulative_drawdown_pct=-0.10)

    read_count = {"calls": 0}

    class CountingLedger:
        def latest_account_scope(self, **kw):
            return ledger.latest_account_scope(**kw)

        def latest_two_snapshots(self, scope, **kw):
            read_count["calls"] += 1
            return ledger.latest_two_snapshots(scope, **kw)

        def net_flow(self, scope, day, *, after=None):
            return ledger.net_flow(scope, day, after=after)

    env = {
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.example.com",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "svc-tok",
        "LIVE_EXECUTION_HMAC_SECRET": "test-secret-key",
        "LIVE_TRADING_APPROVAL_SCOPE": "formal:test",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T23:59:59+00:00",
    }

    class StubResp:
        status_code = 200
        def json(self):
            return {"status": "submitted", "submitted_orders": [{"broker_order_id": "O1"}]}

    class OpenCtrl:
        def closed_reason_for_side(self, side, **kw):
            return None
        def closed_reason(self):
            return None

    counting = CountingLedger()

    def relay_fn(packet, signature, *, drawdown_pause_eval=None):
        return relay_execution_live_submit(
            packet=packet,
            signature=signature,
            allow_live_submit=True,
            env=env,
            identity_token_provider=lambda _aud: "id-tok",
            post_fn=lambda *a, **kw: StubResp(),
            submission_control=OpenCtrl(),
            now=datetime(2026, 12, 16, 10, 0, tzinfo=TW),
            live_config=cfg_on,
            live_ledger=counting,
            is_holiday=lambda _d: False,
            drawdown_pause_eval=drawdown_pause_eval,
        )

    class StubMarket:
        def account(self, day):
            return _obs(day, 500_000.0, observed_at=f"{day}T09:10:00+08:00"), {}
        def quote(self, symbol, side, day):
            return {"price": 100.0, "source": "shioaji_snapshot_last_trade", "date": day}
        def signed_packet(self, intent, key, day):
            pkt = {
                "schema_version": PACKET_SCHEMA,
                "idempotency_key": key,
                "trade_date": day,
                "generated_at": f"{day}T09:59:59+08:00",
                "expires_at": f"{day}T10:05:00+08:00",
                "approval": {"scope": "formal:test"},
                "intent": {**intent, "accountId": 1, "limitPrice": 100.0, "requestedShares": int(intent["requestedShares"]),
                           "orderLegs": [{"lotType": "odd_lot", "shares": int(intent["requestedShares"]),
                                          "finlabQuantity": int(intent["requestedShares"]), "oddLot": True}]},
            }
            return pkt, sign_packet(pkt, env["LIVE_EXECUTION_HMAC_SECRET"])

    now = datetime(2026, 12, 16, 10, 0, tzinfo=TW)
    paper_orders = [
        {"id": 101, "symbol": "2330", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:10:00"},
        {"id": 102, "symbol": "2454", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:11:00"},
        {"id": 103, "symbol": "2317", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:12:00"},
    ]
    summary = run_live_intake(
        paper_orders=paper_orders,
        live_config=cfg_on,
        trading_day_confirmed=True,
        submission_state=lambda: {"status": "live_submission_open", "durable_pause": False,
                                  "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "formal"},
        market=StubMarket(),
        repository=intake_repo,
        relay=relay_fn,
        status=lambda _k: {"status": "submitted"},
        fees=FEES,
        risk_config=RISK_CONFIG,
        paper_portfolio_value=lambda _d: 500_000.0,
        now=now,
        clock=lambda: now,
        env=env,
        live_ledger=counting,
        is_holiday=lambda _d: False,
    )
    assert len(summary["relayed"]) == 3
    assert read_count["calls"] == 1, f"Expected 1 shared ledger read for 3 buy orders, got {read_count['calls']}"


# ---------------------------------------------------------------------------
# CR r3 F1: Manual-sell alignment MUST reconcile exact net_proceeds_twd
# (ALL 5 CR rows + missing proceeds + share-reduction direction check)
# ---------------------------------------------------------------------------

def test_cr_r3_f1_manual_sell_exact_proceeds_all_five_rows_and_direction_check():
    prev_snap = {
        "business_date": "2026-12-14",
        "cash": 100_000.0,
        "unsettled_net": 0.0,
    }
    manual_sell_align = [{
        "event_id": "ev-ms-1",
        "alignment_kind": "manual_sell",
        "net_proceeds_twd": 99_557.0,
        "business_date": "2026-12-15",
        "adjustments": [{
            "symbol": "2330",
            "ledger_shares_before": 1000,
            "broker_shares": 0,
            "delta_shares": -1000,
            "alignment_kind": "manual_sell",
            "net_proceeds_twd": 99_557.0,
        }],
    }]

    # Row 1a: exact net_proceeds_twd in broker unsettled -> closes cleanly!
    obs_unsettled = _obs("2026-12-15", 100_000.0, [], settlements=[("2026-12-17", 99_557.0)])
    r_exact = ll.reconcile_live_cash(
        previous_snapshot=prev_snap, observation=obs_unsettled, business_date="2026-12-15",
        recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=manual_sell_align,
    )
    assert r_exact["matched"] is True and r_exact["close_allowed"] is True
    assert r_exact["manual_sell_proceeds_twd"] == 99_557.0
    assert r_exact["reason"] == "live_ledger_cash_reconciliation_broker_alignment_reconciled"

    # Row 1b: exact net_proceeds_twd already settled in bank cash -> closes cleanly!
    obs_settled = _obs("2026-12-15", 199_557.0, [], settlements=[])
    r_settled = ll.reconcile_live_cash(
        previous_snapshot=prev_snap, observation=obs_settled, business_date="2026-12-15",
        recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=manual_sell_align,
    )
    assert r_settled["matched"] is True and r_settled["close_allowed"] is True

    # Rows 2, 3, 4: +5k, +500k, +5M unrecorded cash on top of manual sell -> ALL REFUSE TO CLOSE!
    for extra_unrecorded in (5_000.0, 500_000.0, 5_000_000.0):
        obs_extra = _obs(
            "2026-12-15",
            100_000.0 + extra_unrecorded,
            [],
            settlements=[("2026-12-17", 99_557.0)],
        )
        r_extra = ll.reconcile_live_cash(
            previous_snapshot=prev_snap, observation=obs_extra, business_date="2026-12-15",
            recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=manual_sell_align,
        )
        assert r_extra["matched"] is False and r_extra["close_allowed"] is False, (
            f"Unrecorded +{extra_unrecorded} TWD must NEVER bypass reconciliation"
        )
        assert r_extra["reason"] == "live_ledger_cash_reconciliation_mismatch"
        assert r_extra["diff_twd"] == pytest.approx(extra_unrecorded)

    # Row 5: manual-sell proceeds NOT YET present in broker unsettled/cash -> REFUSES to close,
    # then closes cleanly once broker unsettled reflects the proceeds!
    obs_not_yet = _obs("2026-12-15", 100_000.0, [], settlements=[])
    r_not_yet = ll.reconcile_live_cash(
        previous_snapshot=prev_snap, observation=obs_not_yet, business_date="2026-12-15",
        recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=manual_sell_align,
    )
    assert r_not_yet["matched"] is False and r_not_yet["close_allowed"] is False
    assert r_not_yet["reason"] == "live_ledger_cash_reconciliation_mismatch"
    assert r_not_yet["diff_twd"] == pytest.approx(-99_557.0)

    # Missing net_proceeds_twd on manual_sell alignment -> refuses with live_ledger_manual_sell_proceeds_required!
    missing_proceeds_align = [{
        "event_id": "ev-ms-missing",
        "alignment_kind": "manual_sell",
        "business_date": "2026-12-15",
        "adjustments": [{
            "symbol": "2330",
            "ledger_shares_before": 1000,
            "broker_shares": 0,
            "delta_shares": -1000,
            "alignment_kind": "manual_sell",
        }],
    }]
    r_missing = ll.reconcile_live_cash(
        previous_snapshot=prev_snap, observation=obs_unsettled, business_date="2026-12-15",
        recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=missing_proceeds_align,
    )
    assert r_missing["matched"] is False and r_missing["close_allowed"] is False
    assert r_missing["reason"] == "live_ledger_manual_sell_proceeds_required"

    # Mutation-killing share-reduction direction check: a share-INCREASE alignment (delta_shares > 0)
    # MUST NEVER be treated as manual-sell proceeds even if mislabelled manual_sell with net_proceeds_twd!
    share_increase_spoof = [{
        "event_id": "ev-inc-spoof",
        "alignment_kind": "manual_sell",
        "net_proceeds_twd": 500_000.0,
        "business_date": "2026-12-15",
        "adjustments": [{
            "symbol": "2330",
            "ledger_shares_before": 1000,
            "broker_shares": 2000,
            "delta_shares": 1000,
            "alignment_kind": "manual_sell",
            "net_proceeds_twd": 500_000.0,
        }],
    }]
    obs_spoof_cash = _obs("2026-12-15", 600_000.0, [("2330", 2000)], settlements=[])
    r_spoof = ll.reconcile_live_cash(
        previous_snapshot=prev_snap, observation=obs_spoof_cash, business_date="2026-12-15",
        recorded_cashflows=0.0, today_fills=[], fees=FEES, broker_alignments=share_increase_spoof,
    )
    assert r_spoof["manual_sell_proceeds_twd"] == 0.0
    assert r_spoof["matched"] is False and r_spoof["close_allowed"] is False
    assert r_spoof["reason"] == "live_ledger_cash_reconciliation_mismatch"


# ---------------------------------------------------------------------------
# CR r3 F2: 3 full end-to-end CLI tests walking mismatch alert ->
# tools/live/live_position_align.py --apply (+ live_corporate_action_confirm.py) -> daily close
# ---------------------------------------------------------------------------

def _load_tool_module(rel_path: str, name: str):
    import importlib.util

    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _sqlite_file_env(db_path: Path):
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    for mig in (
        "worker/domain-migrations/execution/0001_execution_baseline.sql",
        "worker/domain-migrations/execution/0007_live_ledger.sql",
        "worker/domain-migrations/execution/0009_live_intake_alert_state.sql",
    ):
        conn.executescript((ROOT / mig).read_text())

    def query(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> list[dict[str, Any]]:
        return [dict(row) for row in conn.execute(sql, params or []).fetchall()]

    def execute(sql: str, params: list[Any] | None = None, timeout: float = 5.0) -> dict[str, Any]:
        conn.execute(sql, params or [])
        conn.commit()
        return {"ok": True}

    return ll.LiveLedger(query=query, execute=execute), D1IntakeRepository(query=query, execute=execute), conn


def test_cr_r3_f2_e2e_manual_sell_cli_to_daily_close(tmp_path: Path):
    align_cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_f2_ms")
    db_path = tmp_path / "exec_ms.sqlite"
    ledger, alert_store, conn = _sqlite_file_env(db_path)
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    _insert_fill(
        conn, intent_id="ms-init-buy", leg_id="ms-init-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )
    clock_box = [datetime(2026, 12, 14, 14, 5, tzinfo=TW)]
    ledger._now = lambda: clock_box[0]

    # Day 1 closes cleanly: 100,000 cash + 1,000 shares @100 = 200,000 NAV.
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 1000)]),
        marks={"2330": _mark("2026-12-14", 100.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2: Wei manually sold 1,000 shares @100 for exact net proceeds 99,558 unsettled.
    clock_box[0] = datetime(2026, 12, 15, 14, 5, tzinfo=TW)
    obs_d2 = _obs("2026-12-15", 100_000.0, [], settlements=[("2026-12-17", 99_558.0)])
    d2_fail = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_fail["status"] == "reconciliation_failed"
    assert d2_fail["reason"] == "live_ledger_holdings_mismatch"
    assert d2_fail["alignment_tool"] == "tools/live/live_position_align.py"
    assert "tools/live/live_position_align.py" in alerts[0]["embeds"][0]["description"]

    # Operator runs PR #913's tools/live/live_position_align.py --kind manual_sell --apply
    code, out = align_cli.run_cli([
        "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-1000",
        "--broker-shares", "0", "--net-proceeds-twd", "99558",
        "--business-date", "2026-12-15", "--account-scope", SCOPE,
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 手動緊急賣出 1000 股對齊",
        "--evidence-sha256", "1" * 64, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 0 and out["applied"] is True and out["can_resume_buys"] is True

    # Daily close now succeeds cleanly!
    clock_box[0] = datetime(2026, 12, 15, 14, 30, tzinfo=TW)
    d2_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_ok["status"] == "ok" and d2_ok["net_external_flow"] == 0.0
    assert d2_ok["reconciliation"]["manual_sell_proceeds_twd"] == 99_558.0
    assert d2_ok["return_index"] == pytest.approx(199_558.0 / 200_000.0)


def test_cr_r3_f2_e2e_stock_dividend_cli_and_confirm_to_daily_close(tmp_path: Path):
    align_cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_f2_sd")
    ca_cli = _load_tool_module("tools/live/live_corporate_action_confirm.py", "live_ca_confirm_f2_sd")
    db_path = tmp_path / "exec_sd.sqlite"
    ledger, alert_store, conn = _sqlite_file_env(db_path)
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    _insert_fill(
        conn, intent_id="sd-init-buy", leg_id="sd-init-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )
    clock_box = [datetime(2026, 12, 14, 14, 5, tzinfo=TW)]
    ledger._now = lambda: clock_box[0]

    # Day 1 closes cleanly.
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 1000)]),
        marks={"2330": _mark("2026-12-14", 100.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2: stock dividend +100 shares credited (1000 -> 1100 shares @92), cash unchanged 100,000.
    ca_by_day = {"2026-12-15": [{"symbol": "2330", "kind": "stock", "payable_date": "2026-12-15"}]}
    clock_box[0] = datetime(2026, 12, 15, 14, 5, tzinfo=TW)
    obs_d2 = _obs("2026-12-15", 100_000.0, [("2330", 1100)])
    # Step 1: Holdings mismatch alert fires first!
    d2_step1 = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_by_day=ca_by_day), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={"2330": _mark("2026-12-15", 92.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_step1["status"] == "reconciliation_failed"
    assert d2_step1["reason"] == "live_ledger_holdings_mismatch"
    assert "tools/live/live_position_align.py" in alerts[0]["embeds"][0]["description"]

    # Step 2: Operator runs live_position_align.py --kind stock_dividend --apply
    c_align, out_align = align_cli.run_cli([
        "--kind", "stock_dividend", "--symbol", "2330", "--expected-delta-shares", "100",
        "--broker-shares", "1100", "--business-date", "2026-12-15", "--account-scope", SCOPE,
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 配股 +100 股對齊",
        "--evidence-sha256", "2" * 64, "--sqlite-path", str(db_path), "--apply",
    ])
    assert c_align == 0 and out_align["applied"] is True

    # Step 3: Retry now hits pending corporate action confirmation!
    d2_step2 = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_by_day=ca_by_day), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={"2330": _mark("2026-12-15", 92.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_step2["status"] == "reconciliation_failed"
    assert d2_step2["reason"] == "live_ledger_corporate_action_pending_manual_confirmation"

    # Step 4: Operator runs live_corporate_action_confirm.py --event-type stock_dividend --apply
    c_ca, out_ca = ca_cli.run_cli([
        "--confirmation-id", "ca-sd-2330-20261215", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "stock_dividend",
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 配股關帳確認",
        "--evidence-sha256", "2" * 64, "--sqlite-path", str(db_path), "--apply",
    ])
    assert c_ca == 0 and out_ca["applied"] is True

    # Step 5: Daily close now succeeds cleanly!
    clock_box[0] = datetime(2026, 12, 15, 14, 30, tzinfo=TW)
    d2_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_by_day=ca_by_day), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={"2330": _mark("2026-12-15", 92.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_ok["status"] == "ok" and d2_ok["net_external_flow"] == 0.0
    assert d2_ok["reconciliation"]["reason"] == "live_ledger_corporate_action_ex_rights_confirmed"


def test_cr_r3_f2_e2e_capital_reduction_cli_and_confirm_to_daily_close(tmp_path: Path):
    align_cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_f2_cr")
    ca_cli = _load_tool_module("tools/live/live_corporate_action_confirm.py", "live_ca_confirm_f2_cr")
    db_path = tmp_path / "exec_cr.sqlite"
    ledger, alert_store, conn = _sqlite_file_env(db_path)
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    _insert_fill(
        conn, intent_id="cr-init-buy", leg_id="cr-init-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )
    clock_box = [datetime(2026, 12, 14, 14, 5, tzinfo=TW)]
    ledger._now = lambda: clock_box[0]

    # Day 1 closes cleanly.
    d1 = runner.run_live_daily_snapshot(
        business_date="2026-12-14", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=_obs("2026-12-14", 100_000.0, [("2330", 1000)]),
        marks={"2330": _mark("2026-12-14", 100.0)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d1["status"] == "ok"

    # Day 2: 20% cash-return capital reduction (-200 shares, 1000 -> 800 shares @122.5, +2,000 cash returned).
    ca_by_day = {"2026-12-15": [{"symbol": "2330", "kind": "capital_reduction", "ex_date": "2026-12-15"}]}
    clock_box[0] = datetime(2026, 12, 15, 14, 5, tzinfo=TW)
    obs_d2 = _obs("2026-12-15", 102_000.0, [("2330", 800)])
    d2_step1 = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_by_day=ca_by_day), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={"2330": _mark("2026-12-15", 122.5)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_step1["status"] == "reconciliation_failed"
    assert d2_step1["reason"] == "live_ledger_holdings_mismatch"
    assert "tools/live/live_position_align.py" in alerts[0]["embeds"][0]["description"]

    # Operator runs live_position_align.py --kind capital_reduction --net-proceeds-twd 2000 --apply
    c_align, out_align = align_cli.run_cli([
        "--kind", "capital_reduction", "--symbol", "2330", "--expected-delta-shares", "-200",
        "--broker-shares", "800", "--net-proceeds-twd", "2000",
        "--business-date", "2026-12-15", "--account-scope", SCOPE,
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 現金減資 -200 股對齊",
        "--evidence-sha256", "3" * 64, "--sqlite-path", str(db_path), "--apply",
    ])
    assert c_align == 0 and out_align["applied"] is True

    # Operator runs live_corporate_action_confirm.py --event-type capital_reduction --apply
    c_ca, out_ca = ca_cli.run_cli([
        "--confirmation-id", "ca-cr-2330-20261215", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "capital_reduction",
        "--wei-approval-text", "Wei 核准 2026-12-15 2330 減資關帳確認",
        "--evidence-sha256", "3" * 64, "--sqlite-path", str(db_path), "--apply",
    ])
    assert c_ca == 0 and out_ca["applied"] is True

    # Daily close succeeds cleanly with exact NAV = 102,000 + 800*122.5 = 200,000 (return_index = 1.0)!
    clock_box[0] = datetime(2026, 12, 15, 14, 30, tzinfo=TW)
    d2_ok = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=clock_box[0], env={},
        kv_json=_kv_reader(live_cfg, corporate_actions_by_day=ca_by_day), read_holiday=lambda _k: None,
        ledger=ledger, has_live_orders=lambda: True,
        observation=obs_d2, marks={"2330": _mark("2026-12-15", 122.5)},
        alert_store=alert_store, alert_sender=lambda p: alerts.append(p) or True,
    )
    assert d2_ok["status"] == "ok" and d2_ok["net_external_flow"] == 0.0
    assert d2_ok["reconciliation"]["capital_reduction_proceeds_twd"] == 2_000.0
    assert d2_ok["return_index"] == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# CR r3 F3: D1 LiveLedger.append_snapshot aborts on ALL 5 concurrent-write types
# ---------------------------------------------------------------------------

def test_cr_r3_f3_d1_append_snapshot_rejects_all_five_concurrent_writes():
    def _build_d1_snap(day: str = "2026-12-14") -> dict[str, Any]:
        return ll.build_daily_snapshot(
            observation=_obs(day, 100_000.0),
            business_date=day,
            marks={},
            net_external_flow=0.0,
            previous=None,
            session_close=SEED_CONFIG["session"],
        )

    # 1. deposit lands after snapshot calculation
    ledger, _, _ = _sqlite_env()
    snap = _build_d1_snap()
    ledger.record_cash_flow(
        flow_id="f3-dep", account_scope=SCOPE, flow_date="2026-12-14",
        kind="deposit", amount=10_000.0, source="wei_manual", evidence_sha256=EVIDENCE,
    )
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(snap)

    # 2. cash_dividend lands after snapshot calculation
    ledger, _, _ = _sqlite_env()
    snap = _build_d1_snap()
    ledger.record_cash_flow(
        flow_id="f3-div", account_scope=SCOPE, flow_date="2026-12-14",
        kind="cash_dividend", amount=2_500.0, source="broker_statement", evidence_sha256=EVIDENCE,
    )
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(snap)

    # 3. commission_rebate lands after snapshot calculation
    ledger, _, _ = _sqlite_env()
    snap = _build_d1_snap()
    ledger.record_cash_flow(
        flow_id="f3-rebate", account_scope=SCOPE, flow_date="2026-12-14",
        kind="commission_rebate", amount=534.0, source="broker_statement", evidence_sha256=EVIDENCE,
    )
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(snap)

    # 4. corporate action confirmation lands after snapshot calculation
    ledger, _, _ = _sqlite_env()
    snap = _build_d1_snap()
    ledger.record_corporate_action_confirmation(
        confirmation_id="f3-ca", account_scope=SCOPE, business_date="2026-12-14",
        symbol="2330", event_type="stock_dividend",
        wei_approval_text="Wei 核准確認", evidence_sha256=EVIDENCE,
    )
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(snap)

    # 5. position alignment lands after snapshot calculation (AND late alignment on closed day rejected!)
    ledger, _, conn = _sqlite_env()
    _insert_fill(
        conn, intent_id="f3-pa-buy", leg_id="f3-pa-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )
    snap = _build_d1_snap()
    ledger.record_position_alignment(
        account_scope=SCOPE, business_date="2026-12-14", broker_holdings={},
        actor="m1-c", reason="Wei manual sell", request_id="f3-align-1",
        evidence_sha256=EVIDENCE, wei_approval={"approved_by": "Wei", "verbatim_text": "OK"},
        alignment_kind="manual_sell", net_proceeds_twd=99_558.0, expected_deltas={"2330": -1000},
    )
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(snap)
    # Passing matching position alignment digest closes, and subsequent closed-day alignment is rejected!
    aligns = ledger.list_position_alignments(SCOPE, "2026-12-14")
    ledger.append_snapshot(snap, expected_position_alignments_digest=ll.position_alignments_digest(aligns))
    with pytest.raises(ValueError, match="live_position_alignment_date_already_closed"):
        ledger.record_position_alignment(
            account_scope=SCOPE, business_date="2026-12-14", broker_holdings={},
            actor="m1-c", reason="Late align", request_id="f3-align-late",
            evidence_sha256="a" * 64, wei_approval={"approved_by": "Wei", "verbatim_text": "OK"},
            alignment_kind="manual_sell", net_proceeds_twd=1_000.0,
        )


# ---------------------------------------------------------------------------
# CR r3 F4: Same-day buy + sell day-trade tax calculation (ALL 4 cases)
# ---------------------------------------------------------------------------

def test_cr_r3_f4_day_trade_tax_all_four_hand_calculated_cases():
    prev_snap = {"business_date": "2026-12-14", "cash": 500_000.0, "unsettled_net": 0.0}

    # Case 1: Full day-trade (eligible=True, 1,000 buy + 1,000 sell @100 -> tax = 150)
    # Buy: -(100,000 + floor(142.5)=142) = -100,142; Sell: +(100,000 - 142 - 150) = +99,708 -> net = -434
    fills_full = [
        {"symbol": "2330", "side": "buy", "trade_date": "2026-12-15", "lot_type": "board_lot", "filled_shares": 1000, "average_fill_price": 100.0},
        {"symbol": "2330", "side": "sell", "trade_date": "2026-12-15", "lot_type": "board_lot", "filled_shares": 1000, "average_fill_price": 100.0},
    ]
    m1 = ll.compute_fills_cash_impact_and_rounding_tolerance(fills_full, FEES, day_trade_eligible_account=True)
    assert m1["tax_twd"] == 150
    assert m1["commission_twd"] == 284
    assert m1["fills_net_cash"] == -434.0
    assert m1["day_trade_shares_by_symbol"] == {"2330": 1000}
    r1 = ll.reconcile_live_cash(
        previous_snapshot=prev_snap,
        observation=_obs("2026-12-15", 500_000.0, [], settlements=[("2026-12-17", -434.0)]),
        business_date="2026-12-15", recorded_cashflows=0.0, today_fills=fills_full,
        fees=FEES, day_trade_eligible_account=True,
    )
    assert r1["matched"] is True and r1["diff_twd"] == 0.0

    # Case 2: Half day-trade (eligible=True, 1,000 buy + 2,000 sell @100 -> 150 + 300 = 450 tax)
    # Buy 1,000: -(100,000 + 142) = -100,142
    # Sell 2,000: comm = floor(200,000*0.001425=285) = 285; tax = 150 (1,000 DT) + 300 (1,000 reg) = 450
    # Sell net = 200,000 - 285 - 450 = 199,265 -> total fills_net_cash = +99,123
    fills_half = [
        {"symbol": "2330", "side": "buy", "trade_date": "2026-12-15", "lot_type": "board_lot", "filled_shares": 1000, "average_fill_price": 100.0},
        {"symbol": "2330", "side": "sell", "trade_date": "2026-12-15", "lot_type": "board_lot", "filled_shares": 2000, "average_fill_price": 100.0},
    ]
    m2 = ll.compute_fills_cash_impact_and_rounding_tolerance(fills_half, FEES, day_trade_eligible_account=True)
    assert m2["tax_twd"] == 450
    assert m2["commission_twd"] == 427
    assert m2["fills_net_cash"] == 99_123.0
    r2 = ll.reconcile_live_cash(
        previous_snapshot=prev_snap,
        observation=_obs("2026-12-15", 500_000.0, [], settlements=[("2026-12-17", 99_123.0)]),
        business_date="2026-12-15", recorded_cashflows=0.0, today_fills=fills_half,
        fees=FEES, day_trade_eligible_account=True,
    )
    assert r2["matched"] is True and r2["diff_twd"] == 0.0

    # Case 3: Odd lot (eligible=True, 500 buy + 500 sell @100 -> 0.3% tax = 150, NEVER 75!)
    # Buy 500: -(50,000 + floor(71.25)=71) = -50,071; Sell 500: +(50,000 - 71 - 150) = +49,779 -> net = -292
    fills_odd = [
        {"symbol": "2330", "side": "buy", "trade_date": "2026-12-15", "lot_type": "odd_lot", "filled_shares": 500, "average_fill_price": 100.0},
        {"symbol": "2330", "side": "sell", "trade_date": "2026-12-15", "lot_type": "odd_lot", "filled_shares": 500, "average_fill_price": 100.0},
    ]
    m3 = ll.compute_fills_cash_impact_and_rounding_tolerance(fills_odd, FEES, day_trade_eligible_account=True)
    assert m3["tax_twd"] == 150  # 50,000 * 0.003 = 150 (NOT 75!)
    assert m3["fills_net_cash"] == -292.0
    assert m3["day_trade_shares_by_symbol"] == {}
    # Even two 500-share odd-lot buys + two 500-share odd-lot sells (1,000 total odd-lot) still pay 0.3%!
    m3_multi_odd = ll.compute_fills_cash_impact_and_rounding_tolerance(
        fills_odd + fills_odd, FEES, day_trade_eligible_account=True
    )
    assert m3_multi_odd["tax_twd"] == 300
    assert m3_multi_odd["day_trade_shares_by_symbol"] == {}

    # Case 4: Account not eligible (day_trade_eligible_account=False default, 1,000 buy + 1,000 sell @100 -> 0.3% = 300)
    # Buy: -100,142; Sell: +(100,000 - 142 - 300) = +99,558 -> net = -584
    fills_flagged = [
        {**fills_full[0], "is_day_trade": True},
        {**fills_full[1], "is_day_trade": True},
    ]
    m4 = ll.compute_fills_cash_impact_and_rounding_tolerance(fills_flagged, FEES, day_trade_eligible_account=False)
    assert m4["tax_twd"] == 300
    assert m4["fills_net_cash"] == -584.0
    assert m4["day_trade_shares_by_symbol"] == {}
    r4 = ll.reconcile_live_cash(
        previous_snapshot=prev_snap,
        observation=_obs("2026-12-15", 500_000.0, [], settlements=[("2026-12-17", -584.0)]),
        business_date="2026-12-15", recorded_cashflows=0.0, today_fills=fills_flagged,
        fees=FEES, day_trade_eligible_account=False,
    )
    assert r4["matched"] is True and r4["diff_twd"] == 0.0


# ---------------------------------------------------------------------------
# SA G1 Ruling: Reject --target pg pre-cutover across all 3 CLIs
# ---------------------------------------------------------------------------

def test_sa_g1_reject_target_pg_before_execution_cutover_all_three_clis(monkeypatch):
    ca_cli = _load_tool_module("tools/live/live_corporate_action_confirm.py", "live_ca_confirm_g1")
    align_cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_g1")

    monkeypatch.delenv("EXECUTION_PG_CUTOVER_ACTIVE", raising=False)
    monkeypatch.setenv("CLOUDSQL_EXECUTION_PG_DSN", "postgresql://should-not-connect-pre-cutover/db")

    # 1. live_cash_flow.py --target pg rejected before cutover
    c1, o1 = cash_flow_cli.run_cli([
        "--target", "pg", "--flow-id", "g1-dep", "--account-scope", SCOPE,
        "--flow-date", "2026-12-15", "--kind", "deposit", "--amount", "10000",
        "--source", "wei_manual", "--evidence-sha256", EVIDENCE,
    ])
    assert c1 == 1 and o1["reason"] == "live_cash_flow_pg_cutover_not_active"

    # 2. live_corporate_action_confirm.py --target pg rejected before cutover
    c2, o2 = ca_cli.run_cli([
        "--target", "pg", "--confirmation-id", "g1-ca", "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--symbol", "2330", "--event-type", "stock_dividend",
        "--wei-approval-text", "Wei 核准", "--evidence-sha256", EVIDENCE,
    ])
    assert c2 == 1 and o2["reason"] == "live_corporate_action_confirm_pg_cutover_not_active"

    # 3. live_position_align.py --target pg rejected before cutover
    c3, o3 = align_cli.run_cli([
        "--target", "pg", "--kind", "manual_sell", "--symbol", "2330",
        "--expected-delta-shares", "-100", "--broker-shares", "0", "--net-proceeds-twd", "10000",
        "--wei-approval-text", "Wei 核准", "--evidence-sha256", EVIDENCE,
    ])
    assert c3 == 1 and o3["reason"] == "live_position_align_pg_cutover_not_active"

    # Explicit opt-in EXECUTION_PG_CUTOVER_ACTIVE=1 passes the cutover gate (reaches DSN validation).
    monkeypatch.setenv("EXECUTION_PG_CUTOVER_ACTIVE", "1")
    monkeypatch.delenv("CLOUDSQL_EXECUTION_PG_DSN", raising=False)
    c1_opt, o1_opt = cash_flow_cli.run_cli([
        "--target", "pg", "--flow-id", "g1-dep", "--account-scope", SCOPE,
        "--flow-date", "2026-12-15", "--kind", "deposit", "--amount", "10000",
        "--source", "wei_manual", "--evidence-sha256", EVIDENCE,
    ])
    assert c1_opt == 1 and o1_opt["reason"] == "live_cash_flow_pg_dsn_required"


# ---------------------------------------------------------------------------
# Sync #1: Unreconciled prior-day legs emit specific reason & cite live_position_align.py
# ---------------------------------------------------------------------------

def test_sync_unreconciled_prior_day_legs_emits_specific_reason_and_names_legs():
    ledger, alert_store, conn = _sqlite_env()
    live_cfg = _live_config(mode="live")
    alerts: list[dict[str, Any]] = []

    # Prior-day (2026-12-14) buy leg filled 100 shares (ledger=100, broker=100 -> ZERO symbol diffs),
    # PLUS an unreconciled prior-day sell leg left in ACKNOWLEDGED (0 filled).
    _insert_fill(
        conn, intent_id="prior-buy", leg_id="prior-buy-leg", trade_date="2026-12-14",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    conn.execute(
        "INSERT INTO broker_execution_intents "
        "(intent_id,idempotency_key,account_id,trade_date,symbol,side,status,packet_hash,approval_scope,"
        "requested_shares,limit_price,intent_json,packet_json) "
        "VALUES ('prior-open-sell','k-prior-open-sell',1,'2026-12-14','2330','sell','ACKNOWLEDGED',"
        "?, 'scope-1', 100, 100.0, '{}', '{}')",
        ("h" * 64,),
    )
    conn.execute(
        "INSERT INTO broker_execution_legs "
        "(leg_id,intent_id,leg_key,client_tag,lot_type,requested_shares,broker_quantity,status,"
        "broker_order_id,filled_shares,average_fill_price) "
        "VALUES ('leg-prior-stale-99','prior-open-sell','leg-1','tag-prior-99','odd_lot',100,100,"
        "'ACKNOWLEDGED','BO-PRIOR-99',0,NULL)"
    )
    conn.commit()

    res = runner.run_live_daily_snapshot(
        business_date="2026-12-15",
        now=datetime(2026, 12, 15, 14, 10, tzinfo=TW),
        env={},
        kv_json=_kv_reader(live_cfg),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 100_000.0, [("2330", 100)]),
        marks={"2330": _mark("2026-12-15", 100.0)},
        alert_store=alert_store,
        alert_sender=lambda p: alerts.append(p) or True,
    )
    assert res["status"] == "reconciliation_failed"
    assert res["reason"] == "live_ledger_unreconciled_prior_day_legs"
    assert res["holdings_mismatches"] == []
    assert len(res["unreconciled_prior_day_legs"]) == 1
    assert res["alignment_tool"] == "tools/live/live_position_align.py"
    desc = alerts[0]["embeds"][0]["description"]
    assert "leg-prior-stale-99" in desc
    assert "tools/live/live_position_align.py" in desc
    assert "前一日未結" in alerts[0]["embeds"][0]["title"]


# ---------------------------------------------------------------------------
# Sync #2: PR #913 r5 same-day child keys (:sdr:N, :rem:N, :fill:N) aggregation
# ---------------------------------------------------------------------------

def test_sync_pr913_r5_same_day_child_keys_aggregated_without_missing_or_double_count():
    ledger, _, conn = _sqlite_env()
    repo, query = _real_broker_repo(conn)
    day = "2026-12-15"

    # Parent intent partially fills 400 @ 100, then cancelled;
    # :sdr:1 retries and gets rejected (0 fills);
    # :rem:1 partially fills 300 @ 101;
    # :fill:1 fills final 300 @ 102 -> total 1,000 shares bought across 3 filled legs (0 missing, 0 double-counted!).
    leg_parent = _reserve_and_ack_leg(repo, key="live-intake:po:1", trade_date=day, symbol="2330", side="buy", requested_shares=1000, limit_price=100.0, lot_type="board_lot", broker_order_id="BO-P1")
    repo.record_broker_event("DEAL_CALLBACK", {"broker_order_id": "BO-P1", "filled_shares": 400, "price": 100.0, "exchange_sequence": "seq-p1"}, source="test")
    repo.record_broker_event("ORDER_CALLBACK", {"broker_order_id": "BO-P1", "status": "CANCELLED", "exchange_sequence": "seq-p1-c"}, source="test")

    leg_sdr = _reserve_and_ack_leg(repo, key="live-intake:po:1:sdr:1", trade_date=day, symbol="2330", side="buy", requested_shares=600, limit_price=101.0, lot_type="odd_lot", broker_order_id="BO-SDR1")
    repo.record_broker_event("ORDER_CALLBACK", {"broker_order_id": "BO-SDR1", "status": "REJECTED", "exchange_sequence": "seq-sdr1-r"}, source="test")

    leg_rem = _reserve_and_ack_leg(repo, key="live-intake:po:1:rem:1", trade_date=day, symbol="2330", side="buy", requested_shares=600, limit_price=101.0, lot_type="odd_lot", broker_order_id="BO-REM1")
    repo.record_broker_event("DEAL_CALLBACK", {"broker_order_id": "BO-REM1", "filled_shares": 300, "price": 101.0, "exchange_sequence": "seq-rem1"}, source="test")
    repo.record_broker_event("ORDER_CALLBACK", {"broker_order_id": "BO-REM1", "status": "CANCELLED", "exchange_sequence": "seq-rem1-c"}, source="test")

    leg_fill = _reserve_and_ack_leg(repo, key="live-intake:po:1:fill:1", trade_date=day, symbol="2330", side="buy", requested_shares=300, limit_price=102.0, lot_type="odd_lot", broker_order_id="BO-FILL1")
    repo.record_broker_event("DEAL_CALLBACK", {"broker_order_id": "BO-FILL1", "filled_shares": 300, "price": 102.0, "exchange_sequence": "seq-fill1"}, source="test")

    fills = runner._default_day_fills(day, query_fn=query, after_date="2026-12-14")
    assert len(fills) == 3  # parent (400) + :rem:1 (300) + :fill:1 (300); rejected :sdr:1 (0) excluded
    assert sum(int(f["filled_shares"]) for f in fills) == 1000
    assert sorted(int(f["filled_shares"]) for f in fills) == [300, 300, 400]
    assert leg_parent and leg_sdr and leg_rem and leg_fill

    # Exact cash reconciliation:
    # 400@100=40,000 (comm=floor(57.0)=57); 300@101=30,300 (comm=floor(43.1775)=43); 300@102=30,600 (comm=floor(43.605)=43)
    # Total outflow = -(40057 + 30343 + 30643) = -101,043
    math_res = ll.compute_fills_cash_impact_and_rounding_tolerance(fills, FEES)
    assert math_res["fills_net_cash"] == -101_043.0
    recon = ll.reconcile_live_cash(
        previous_snapshot={"business_date": "2026-12-14", "cash": 500_000.0, "unsettled_net": 0.0},
        observation=_obs(day, 500_000.0, [("2330", 1000)], settlements=[("2026-12-17", -101_043.0)]),
        business_date=day, recorded_cashflows=0.0, today_fills=fills, fees=FEES,
    )
    assert recon["matched"] is True and recon["diff_twd"] == 0.0


# ---------------------------------------------------------------------------
# Sync #3: PR #914 r5 ordering — trial checks (not_started / degraded) run BEFORE drawdown pause
# ---------------------------------------------------------------------------

def test_sync_pr914_r5_trial_not_started_and_degraded_precede_drawdown_pause_and_sells_pass():
    from services.live_trial import trial_authorization_sha256

    ledger, intake_repo, conn = _sqlite_env()
    _insert_fill(
        conn, intent_id="r5-buy-2330", leg_id="r5-leg-2330", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    # Breached drawdown (-15% vs -5% line) so drawdown pause WOULD block buys if reached.
    s1 = _seed_snapshot(ledger, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    _seed_snapshot(ledger, "2026-12-15", 85_000.0, prev=s1, flow=0.0)

    cfg_trial_pause = _live_config(mode="paper", pause_enabled=True, daily_loss_pct=-0.05, cumulative_drawdown_pct=-0.08)
    trial_auth = {
        "schema_version": "live-trial-authorization-v1",
        "start_date": "2026-12-20",  # Future start_date -> trial_authorization_not_started!
        "end_date": "2026-12-30",
        "max_single_order_twd": 50_000,
        "max_cumulative_buy_twd": 100_000,
        "max_concurrent_symbols": 3,
        "controller_release_sha": "a" * 40,
        "gateway_release_sha": "b" * 40,
        "wei_approval_text": "Wei 核准試單",
        "wei_approved_at": "2026-12-14T09:00:00+08:00",
    }
    trial_sha = trial_authorization_sha256(trial_auth)
    env = {
        "LIVE_TRIAL_ENABLED": "1",
        "LIVE_EXECUTION_HMAC_SECRET": "test-hmac-secret",
        "TRIAL_AUTHORIZATION_SHA256": trial_sha,
        "STOCKVISION_SOURCE_SHA": "a" * 40,
    }
    relayed: list[dict[str, Any]] = []
    ledger_called = {"n": 0}

    class SpyLedger:
        def latest_account_scope(self, **kw):
            ledger_called["n"] += 1
            return ledger.latest_account_scope(**kw)
        def latest_two_snapshots(self, *a, **kw):
            ledger_called["n"] += 1
            return ledger.latest_two_snapshots(*a, **kw)
        def net_flow(self, *a, **kw):
            return ledger.net_flow(*a, **kw)

    class StubMarket:
        def account(self, day: str):
            return _obs(day, 85_000.0, [("2330", 100)]), {"2330": _mark(day, 100.0)}
        def deferred_sell_price(self, sym: str):
            return 100.0
        def signed_packet(self, intent, key, day):
            pkt = {
                "schema_version": PACKET_SCHEMA, "idempotency_key": key, "trade_date": day,
                "generated_at": f"{day}T09:59:59+08:00", "expires_at": f"{day}T10:05:00+08:00",
                "approval": {"kind": "trial", "scope": f"trial:{trial_sha[:16]}", "trial_authorization_sha256": trial_sha,
                             "controller_release_sha": "a" * 40, "gateway_release_sha": "b" * 40},
                "intent": {**intent, "accountId": 1, "limitPrice": 100.0, "requestedShares": int(intent["requestedShares"]),
                           "orderLegs": [{"lotType": "odd_lot", "shares": int(intent["requestedShares"]),
                                          "finlabQuantity": int(intent["requestedShares"]), "oddLot": True}]},
            }
            return pkt, sign_packet(pkt, env["LIVE_EXECUTION_HMAC_SECRET"])

    now = datetime(2026, 12, 16, 10, 0, tzinfo=TW)
    paper_orders = [
        {"id": 1, "symbol": "2330", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-10 01:10:00"},
        {"id": 2, "symbol": "2454", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:10:00"},
        {"id": 3, "symbol": "2330", "side": "sell", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:11:00"},
    ]
    summary = run_live_intake(
        paper_orders=paper_orders,
        live_config=cfg_trial_pause,
        trading_day_confirmed=True,
        submission_state=lambda: {
            "status": "live_submission_open", "durable_pause": False,
            "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "trial",
            "trial_phase": "not_started_sell_only", "trial_authorization_sha256": trial_sha,
        },
        market=StubMarket(),
        repository=intake_repo,
        relay=lambda pkt, sig, **kw: relayed.append(pkt) or {"status": "submitted"},
        status=lambda _k: {"status": "submitted"},
        fees=FEES,
        risk_config=RISK_CONFIG,
        paper_portfolio_value=lambda _d: 100_000.0,
        now=now, clock=lambda: now, env=env,
        trial_authorization_loader=lambda: trial_auth,
        live_ledger=SpyLedger(), is_holiday=lambda _d: False,
    )
    # Buy blocked by trial_authorization_not_started BEFORE drawdown pause even touches the ledger!
    assert len(summary["blocked"]) == 1
    assert json.loads(intake_repo.get(summary["blocked"][0])["status_reason"])["reason"] == "trial_authorization_not_started"
    assert ledger_called["n"] == 0
    # Sell STILL relays despite both trial_authorization_not_started AND breached drawdown pause!
    assert len(summary["relayed"]) == 1 and relayed[0]["intent"]["side"] == "sell"

    # Also verify degraded_sell_only (e.g. trial_authorization_sha256_mismatch) precedes drawdown pause & lets sells pass!
    ledger2, intake_repo2, conn2 = _sqlite_env()
    _insert_fill(
        conn2, intent_id="r5d-buy-2330", leg_id="r5d-leg-2330", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    relayed_deg: list[dict[str, Any]] = []
    ledger_called_deg = {"n": 0}

    class SpyLedger2:
        def latest_account_scope(self, **kw):
            ledger_called_deg["n"] += 1
            return ledger.latest_account_scope(**kw)
        def latest_two_snapshots(self, *a, **kw):
            ledger_called_deg["n"] += 1
            return ledger.latest_two_snapshots(*a, **kw)
        def net_flow(self, *a, **kw):
            return 0.0

    summary_deg = run_live_intake(
        paper_orders=paper_orders,
        live_config=cfg_trial_pause,
        trading_day_confirmed=True,
        submission_state=lambda: {
            "status": "live_submission_open", "durable_pause": False,
            "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "trial",
            "trial_phase": "degraded_sell_only", "reason": "trial_authorization_sha256_mismatch",
            "trial_authorization_sha256": trial_sha,
        },
        market=StubMarket(),
        repository=intake_repo2,
        relay=lambda pkt, sig, **kw: relayed_deg.append(pkt) or {"status": "submitted"},
        status=lambda _k: {"status": "submitted"},
        fees=FEES,
        risk_config=RISK_CONFIG,
        paper_portfolio_value=lambda _d: 100_000.0,
        now=now, clock=lambda: now, env=env,
        trial_authorization_loader=lambda: trial_auth,
        live_ledger=SpyLedger2(), is_holiday=lambda _d: False,
    )
    assert len(summary_deg["blocked"]) == 1
    assert json.loads(intake_repo2.get(summary_deg["blocked"][0])["status_reason"])["reason"] == "trial_authorization_sha256_mismatch"
    assert ledger_called_deg["n"] == 0
    assert len(summary_deg["relayed"]) == 1 and relayed_deg[0]["intent"]["side"] == "sell"


# ---------------------------------------------------------------------------
# Non-blocking #1: Controller intake 1.5s ledger-read timeout protection
# (Removing total_timeout_seconds=PAUSE_CHECK_TIMEOUT_SECONDS in live_intake.py MUST turn RED!)
# ---------------------------------------------------------------------------

def test_non_blocking_1_controller_intake_enforces_1_5s_ledger_read_timeout():
    import threading
    import time as time_mod

    assert ll.PAUSE_CHECK_TIMEOUT_SECONDS == 1.5
    release_stall = threading.Event()
    ledger_valid, intake_repo, conn = _sqlite_env()
    _insert_fill(
        conn, intent_id="nb1-buy-2330", leg_id="nb1-leg-2330", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="odd_lot", filled_shares=100, price=100.0,
    )
    s1 = _seed_snapshot(ledger_valid, "2026-12-14", 100_000.0, prev=None, flow=100_000.0)
    _seed_snapshot(ledger_valid, "2026-12-15", 100_000.0, prev=s1, flow=0.0)
    valid_two = ledger_valid.latest_two_snapshots(SCOPE, before_date="2026-12-16")

    class HangingLedger:
        def latest_account_scope(self, **kw):
            return SCOPE

        def latest_two_snapshots(self, *a, **kw):
            # Blocks 2.2s (> 1.5s timeout). If live_intake drops total_timeout_seconds, this returns
            # healthy valid snapshots after 2.2s and the buy RELAYS instead of timing out (test turns RED!).
            release_stall.wait(timeout=2.2)
            return valid_two

        def net_flow(self, *a, **kw):
            return 0.0

    cfg_on = _live_config(mode="live", pause_enabled=True, daily_loss_pct=-0.05, cumulative_drawdown_pct=-0.08)
    env = {"LIVE_EXECUTION_HMAC_SECRET": "test-hmac-secret", "LIVE_TRADING_APPROVAL_SCOPE": "formal:test",
           "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T23:59:59+08:00"}
    relayed: list[dict[str, Any]] = []

    class StubMarket:
        def account(self, day: str):
            return _obs(day, 500_000.0, [("2330", 100)]), {"2330": _mark(day, 100.0)}
        def deferred_sell_price(self, sym: str):
            return 100.0
        def signed_packet(self, intent, key, day):
            pkt = {
                "schema_version": PACKET_SCHEMA, "idempotency_key": key, "trade_date": day,
                "generated_at": f"{day}T09:59:59+08:00", "expires_at": f"{day}T10:05:00+08:00",
                "approval": {"scope": "formal:test"},
                "intent": {**intent, "accountId": 1, "limitPrice": 100.0, "requestedShares": int(intent["requestedShares"]),
                           "orderLegs": [{"lotType": "odd_lot", "shares": int(intent["requestedShares"]),
                                          "finlabQuantity": int(intent["requestedShares"]), "oddLot": True}]},
            }
            return pkt, sign_packet(pkt, env["LIVE_EXECUTION_HMAC_SECRET"])

    now = datetime(2026, 12, 16, 10, 0, tzinfo=TW)
    paper_orders = [
        {"id": 1, "symbol": "2330", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-10 01:10:00"},
        {"id": 2, "symbol": "2454", "side": "buy", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:10:00"},
        {"id": 3, "symbol": "2330", "side": "sell", "shares": 100, "price": 100.0, "created_at": "2026-12-16 01:11:00"},
    ]
    started = time_mod.monotonic()
    try:
        summary = run_live_intake(
            paper_orders=paper_orders,
            live_config=cfg_on,
            trading_day_confirmed=True,
            submission_state=lambda: {"status": "live_submission_open", "durable_pause": False,
                                      "last_pause_at": "2026-12-10T00:00:00+00:00", "authorization_kind": "formal"},
            market=StubMarket(),
            repository=intake_repo,
            relay=lambda pkt, sig, **kw: relayed.append(pkt) or {"status": "submitted"},
            status=lambda _k: {"status": "submitted"},
            fees=FEES,
            risk_config=RISK_CONFIG,
            paper_portfolio_value=lambda _d: 500_000.0,
            now=now, clock=lambda: now, env=env,
            live_ledger=HangingLedger(), is_holiday=lambda _d: False,
        )
        elapsed = time_mod.monotonic() - started
    finally:
        release_stall.set()

    assert elapsed < 1.9, f"Controller intake ledger-read timeout exceeded 1.5s budget: {elapsed:.2f}s"
    assert len(summary["blocked"]) == 1
    assert json.loads(intake_repo.get(summary["blocked"][0])["status_reason"])["reason"] == "live_pause_ledger_timeout"
    assert len(summary["relayed"]) == 1 and relayed[0]["intent"]["side"] == "sell"


# ---------------------------------------------------------------------------
# CR r4: the align CLI must be able to finish every case the close alert sends it to
# ---------------------------------------------------------------------------

def _cr4_env(tmp_path: Path):
    """12/14 closed with 1,000 shares @100; returns (close(day, hhmm, cash, positions, settlements), cli, conn)."""
    cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_cr4")
    ledger, store, conn = _sqlite_file_env(tmp_path / "cr4.sqlite")
    cfg = _live_config(mode="live")
    _insert_fill(
        conn, intent_id="cr4-buy", leg_id="cr4-buy-leg", trade_date="2026-12-10",
        symbol="2330", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )

    def close(day: str, hhmm: str, cash: float, positions=(), settlements=()):
        now = datetime.fromisoformat(f"{day}T{hhmm}:00+08:00")
        ledger._now = lambda: now
        return runner.run_live_daily_snapshot(
            business_date=day, now=now, env={}, kv_json=_kv_reader(cfg), read_holiday=lambda _k: None,
            ledger=ledger, has_live_orders=lambda: True,
            observation=_obs(day, cash, list(positions), settlements=list(settlements)),
            marks={sym: _mark(day, 100.0) for sym, _ in positions},
            alert_store=store, alert_sender=lambda _p: True,
        )

    def run(*args: str):
        return cli.run_cli([
            "--business-date", "2026-12-15", "--account-scope", SCOPE, "--wei-approval-text", "Wei 核准",
            "--sqlite-path", str(tmp_path / "cr4.sqlite"), "--apply", *args,
        ])

    assert close("2026-12-14", "14:05", 100_000.0, [("2330", 1000)])["status"] == "ok"
    return close, run, conn


def test_cr_r4_prior_day_leg_without_share_diff_is_settled_by_cli_then_closes(tmp_path: Path):
    close, run, conn = _cr4_env(tmp_path)
    _insert_fill(
        conn, intent_id="cr4-open", leg_id="cr4-open-leg", trade_date="2026-12-14",
        symbol="2330", side="sell", lot_type="odd_lot", filled_shares=0, price=100.0,
    )
    conn.execute(
        "UPDATE broker_execution_legs SET status='ACKNOWLEDGED', requested_shares=100, broker_order_id='BO-9' "
        "WHERE leg_id='cr4-open-leg'"
    )
    conn.commit()
    blocked = close("2026-12-15", "14:05", 100_000.0, [("2330", 1000)])
    assert blocked["reason"] == "live_ledger_unreconciled_prior_day_legs"

    base = ("--kind", "reconciliation", "--symbol", "2330", "--evidence-sha256", "5" * 64)
    # Shares that do not match the ledger are never settled this way.
    assert run(*base, "--expected-delta-shares", "0", "--broker-shares", "900")[0] == 1
    assert run(*base, "--expected-delta-shares", "-100", "--broker-shares", "900")[0] == 2
    code, out = run(*base, "--expected-delta-shares", "0", "--broker-shares", "1000")
    assert code == 0 and [leg["leg_id"] for leg in out["resolved_prior_day_legs"]] == ["cr4-open-leg"]
    assert close("2026-12-15", "14:30", 100_000.0, [("2330", 1000)])["status"] == "ok"


def test_cr_r4_mistyped_proceeds_are_corrected_append_only_then_closes(tmp_path: Path):
    close, run, conn = _cr4_env(tmp_path)
    base = ("--kind", "manual_sell", "--symbol", "2330", "--broker-shares", "0", "--evidence-sha256", "6" * 64)
    code, wrong = run(*base, "--expected-delta-shares", "-1000", "--net-proceeds-twd", "995580")
    assert code == 0
    sett = [("2026-12-17", 99_558.0)]
    assert close("2026-12-15", "14:05", 100_000.0, settlements=sett)["reason"] == "live_ledger_cash_reconciliation_mismatch"

    fix = (*base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558")
    assert run(*fix, "--supersedes-alignment-id", "align-unknown")[1]["reason"] == "alignment_supersedes_target_invalid"
    code, out = run(*fix, "--supersedes-alignment-id", wrong["alignment_id"])
    assert code == 0 and out["applied"] is True and out["adjustments"] == []
    assert run(*fix, "--supersedes-alignment-id", wrong["alignment_id"])[1]["idempotent_replay"] is True

    done = close("2026-12-15", "14:30", 100_000.0, settlements=sett)
    assert done["status"] == "ok" and done["reconciliation"]["manual_sell_proceeds_twd"] == 99_558.0
    # The wrong row stays: append-only.
    assert conn.execute(
        "SELECT COUNT(*) FROM broker_execution_events WHERE source='broker_holdings_alignment'"
    ).fetchone()[0] == 2


def test_pre_merge_supersedes_already_superseded_rejected_with_latest_id_and_closes_cleanly(tmp_path: Path):
    """Pre-merge fix: 3rd correction targeting 1st (already superseded by 2nd) MUST be rejected
    naming 2nd's alignment_id; targeting 2nd succeeds & closes with 99558; multi-hop reports tip;
    idempotent reruns of 2nd/3rd still return replay cleanly."""
    close, run, conn = _cr4_env(tmp_path)
    base = ("--kind", "manual_sell", "--symbol", "2330", "--broker-shares", "0", "--evidence-sha256", "9" * 64)

    # 1st wrong: 995580
    code1, first = run(*base, "--expected-delta-shares", "-1000", "--net-proceeds-twd", "995580")
    assert code1 == 0 and first["applied"] is True
    # 2nd wrong: 98558 (supersedes 1st)
    code2, second = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "98558",
        "--supersedes-alignment-id", first["alignment_id"],
    )
    assert code2 == 0 and second["applied"] is True

    # 3rd accidentally targeting 1st -> REJECTED with alignment_supersedes_target_already_superseded naming 2nd!
    code_bad, bad = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
        "--supersedes-alignment-id", first["alignment_id"],
    )
    assert code_bad == 1 and bad["applied"] is False
    assert "alignment_supersedes_target_already_superseded" in bad["reason"]
    assert second["alignment_id"] in bad["reason"]

    # Also verify dry-run catches it before --apply!
    cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_dryrun_superseded")
    db_path = tmp_path / "cr4.sqlite"
    code_dry, dry = cli.run_cli([
        "--sqlite-path", str(db_path), "--account-scope", SCOPE,
        "--business-date", "2026-12-15", "--wei-approval-text", "Wei 核准",
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
        "--supersedes-alignment-id", first["alignment_id"],
    ], now=datetime(2026, 12, 15, 14, 10, tzinfo=TW))
    assert code_dry == 1 and dry["ok"] is False
    assert "alignment_supersedes_target_already_superseded" in dry["reason"]
    assert dry.get("latest_alignment_id") == second["alignment_id"]

    # 3rd targeting 2nd (99558) -> SUCCEEDS!
    code3, third = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
        "--supersedes-alignment-id", second["alignment_id"],
    )
    assert code3 == 0 and third["applied"] is True

    # Multi-hop check: targeting 1st AFTER 1st -> 2nd -> 3rd reports the true tip (3rd's alignment_id)!
    code_hop, hop = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99559",
        "--supersedes-alignment-id", first["alignment_id"],
    )
    assert code_hop == 1 and "alignment_supersedes_target_already_superseded" in hop["reason"]
    assert third["alignment_id"] in hop["reason"]

    # Idempotent reruns of BOTH 2nd and 3rd still return replay cleanly (never falsely rejected)!
    code_r2, replay2 = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "98558",
        "--supersedes-alignment-id", first["alignment_id"],
    )
    assert code_r2 == 0 and replay2["idempotent_replay"] is True
    code_r3, replay3 = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
        "--supersedes-alignment-id", second["alignment_id"],
    )
    assert code_r3 == 0 and replay3["idempotent_replay"] is True

    # Daily close succeeds cleanly with exact 99558.0 (append-only: 3 rows total).
    done = close("2026-12-15", "14:30", 100_000.0, settlements=[("2026-12-17", 99_558.0)])
    assert done["status"] == "ok" and done["reconciliation"]["manual_sell_proceeds_twd"] == 99_558.0
    assert conn.execute(
        "SELECT COUNT(*) FROM broker_execution_events WHERE source='broker_holdings_alignment'"
    ).fetchone()[0] == 3


def test_pre_merge_supersedes_already_superseded_mutation_kill(monkeypatch, tmp_path: Path):
    """Mutation kill: with the read-side guard disabled, the INSERT itself still refuses the 3rd
    correction targeting 1st, so 98558 + 99558 = 198116 can never be summed."""
    from services import live_position_alignment as lpa

    close, run, _ = _cr4_env(tmp_path)
    base = ("--kind", "manual_sell", "--symbol", "2330", "--broker-shares", "0", "--evidence-sha256", "a" * 64)
    _, first = run(*base, "--expected-delta-shares", "-1000", "--net-proceeds-twd", "995580")
    _, second = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "98558",
        "--supersedes-alignment-id", first["alignment_id"],
    )

    with monkeypatch.context() as patched:
        patched.setattr(lpa, "find_latest_superseding_alignment_id", lambda *a, **kw: None)
        code_mut, mut_out = run(
            *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
            "--supersedes-alignment-id", first["alignment_id"],
        )
    assert code_mut == 1 and mut_out["reason"] == "live_position_alignment_not_persisted"
    code, _ = run(
        *base, "--expected-delta-shares", "0", "--net-proceeds-twd", "99558",
        "--supersedes-alignment-id", second["alignment_id"],
    )
    assert code == 0
    done = close("2026-12-15", "14:30", 100_000.0, settlements=[("2026-12-17", 99_558.0)])
    assert done["status"] == "ok" and done["reconciliation"]["manual_sell_proceeds_twd"] == 99_558.0


def test_two_corrections_of_same_alignment_race_on_d1_writes_only_one(tmp_path: Path):
    """D1 has no advisory lock: B finishes between A's check and A's INSERT; A must be refused."""
    from services.live_position_alignment import align_ledger_with_broker

    close, run, conn = _cr4_env(tmp_path)
    code, first = run(
        "--kind", "manual_sell", "--symbol", "2330", "--broker-shares", "0", "--evidence-sha256", "c" * 64,
        "--expected-delta-shares", "-1000", "--net-proceeds-twd", "995580",
    )
    assert code == 0

    def query(sql, params, _timeout):
        cur = conn.execute(sql, params or [])
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, tuple(row))) for row in cur.fetchall()]

    def execute(sql, params, _timeout):
        conn.execute(sql, params or [])
        conn.commit()
        return {"ok": True}

    def correct(request_id, amount, execute_fn):
        return align_ledger_with_broker(
            query, execute_fn, {}, actor="m1-c", reason=request_id, request_id=request_id,
            evidence_sha256="c" * 64, alignment_kind="manual_sell", net_proceeds_twd=amount,
            business_date="2026-12-15", account_scope=SCOPE, enforce_unclosed_snapshot=True,
            expected_deltas={"2330": 0}, supersedes_alignment_id=first["alignment_id"], today="2026-12-15",
        )

    raced: list[str] = []

    def execute_after_b(sql, params, timeout):
        if "INSERT INTO broker_execution_events" in sql and not raced:
            raced.append(correct("race-b", 99_558, execute)["status"])
        return execute(sql, params, timeout)

    with pytest.raises(ValueError, match="alignment_supersedes_target_already_superseded:latest=race-b"):
        correct("race-a", 98_558, execute_after_b)
    assert raced == ["aligned"]
    done = close("2026-12-15", "14:30", 100_000.0, settlements=[("2026-12-17", 99_558.0)])
    assert done["status"] == "ok" and done["reconciliation"]["manual_sell_proceeds_twd"] == 99_558.0


def test_cr_r4_one_statement_covers_two_manual_sells(tmp_path: Path):
    close, run, conn = _cr4_env(tmp_path)
    _insert_fill(
        conn, intent_id="cr4-b2", leg_id="cr4-b2-leg", trade_date="2026-12-10",
        symbol="2454", side="buy", lot_type="board_lot", filled_shares=1000, price=100.0,
    )
    for symbol in ("2330", "2454"):
        code, out = run(
            "--kind", "manual_sell", "--symbol", symbol, "--expected-delta-shares", "-1000", "--broker-shares", "0",
            "--net-proceeds-twd", "99558", "--evidence-sha256", "7" * 64,
        )
        assert code == 0 and out["applied"] is True
    done = close("2026-12-15", "14:30", 100_000.0, settlements=[("2026-12-17", 199_116.0)])
    assert done["status"] == "ok" and done["reconciliation"]["manual_sell_proceeds_twd"] == 199_116.0


def test_cr_r4_align_cli_requires_account_scope_for_real_target():
    cli = _load_tool_module("tools/live/live_position_align.py", "live_position_align_cr4_scope")
    code, out = cli.run_cli([
        "--target", "d1", "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-1000",
        "--broker-holdings", "{}", "--net-proceeds-twd", "99558", "--business-date", "2026-12-15",
        "--wei-approval-text", "Wei 核准", "--evidence-sha256", "8" * 64, "--apply",
    ])
    assert code == 2 and out["reason"] == "live_position_align_account_scope_required"


def test_cr_r4_d1_guards_hold_between_check_and_insert(tmp_path: Path):
    """D1 has no lock: a write landing after the pre-check but before the INSERT must still lose."""
    def confirm(ledger):
        ledger.record_corporate_action_confirmation(
            confirmation_id="cr4-ca", account_scope=SCOPE, business_date="2026-12-15", symbol="2330",
            event_type="stock_dividend", wei_approval_text="Wei 核准", evidence_sha256=EVIDENCE,
        )

    def align(ledger):
        ledger.record_position_alignment(
            account_scope=SCOPE, business_date="2026-12-15", broker_holdings={}, actor="m1-c", reason="manual sell",
            request_id="cr4-race", evidence_sha256=EVIDENCE, alignment_kind="manual_sell", net_proceeds_twd=99_558.0,
        )

    def snap():
        return ll.build_daily_snapshot(
            observation=_obs("2026-12-15", 100_000.0), business_date="2026-12-15", marks={}, net_external_flow=0.0,
            previous=None, session_close=SEED_CONFIG["session"],
        )

    def inject_before(ledger, marker, action):
        real, fired = ledger._execute, []

        def execute(sql, params, timeout):
            if marker in sql and not fired:
                fired.append(True)
                action(ledger)
            return real(sql, params, timeout)
        ledger._execute = execute

    for late_write in (confirm, align):
        ledger, _, conn = _sqlite_env()
        _insert_fill(conn, intent_id="g-buy", leg_id="g-leg", trade_date="2026-12-10", symbol="2330", side="buy",
                     lot_type="board_lot", filled_shares=1000, price=100.0)
        inject_before(ledger, "INSERT INTO live_daily_snapshots_v1", late_write)
        with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
            ledger.append_snapshot(snap())

    # Reverse order: the day closes after the alignment's own closed-day pre-check.
    ledger, _, conn = _sqlite_env()
    _insert_fill(conn, intent_id="g-buy", leg_id="g-leg", trade_date="2026-12-10", symbol="2330", side="buy",
                 lot_type="board_lot", filled_shares=1000, price=100.0)
    inject_before(ledger, "INSERT INTO broker_execution_events", lambda led: led.append_snapshot(snap()))
    with pytest.raises(ValueError, match="live_position_alignment_date_already_closed"):
        align(ledger)
    assert ledger.list_position_alignments(SCOPE, "2026-12-15") == []


@pytest.mark.parametrize("eligible,settled,ok", [(True, -434.0, True), (True, -584.0, False), (False, -584.0, True), (False, -434.0, False)])
def test_cr_r4_day_trade_setting_reaches_the_daily_close(eligible: bool, settled: float, ok: bool):
    ledger, store, conn = _sqlite_env()
    _seed_snapshot(ledger, "2026-12-14", 500_000.0, prev=None, flow=500_000.0)
    for side in ("buy", "sell"):
        _insert_fill(conn, intent_id=f"dt-{side}", leg_id=f"dt-{side}", trade_date="2026-12-15", symbol="2330",
                     side=side, lot_type="board_lot", filled_shares=1000, price=100.0)
    res = runner.run_live_daily_snapshot(
        business_date="2026-12-15", now=datetime(2026, 12, 15, 14, 5, tzinfo=TW), env={},
        kv_json=_kv_reader({**_live_config(mode="live"), "day_trade_eligible_account": eligible}),
        read_holiday=lambda _k: None, ledger=ledger, has_live_orders=lambda: True,
        observation=_obs("2026-12-15", 500_000.0, settlements=[("2026-12-17", settled)]), marks={},
        alert_store=store, alert_sender=lambda _p: True,
    )
    assert (res["status"] == "ok") is ok, res["reason"]
