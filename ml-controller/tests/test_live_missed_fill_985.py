"""Card #985: Missed broker fill detection, pre-open auto-backfill, CLI manual backfill,
anti-double-sell protection, and daily ledger close + buy-halt lift.

Permanent self-contained tests covering ALL 5 Acceptance Criteria (AC1-AC5) + mutation kills
against real in-memory SQLite (migrations 0001..0010), real D1IntakeRepository,
real D1BrokerExecutionRepository, real PersistentFinlabExecutionGateway, real LiveLedger,
real run_live_daily_snapshot, real run_live_intake, and real tools/live/live_position_align.py.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import math
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
ML_DIR = ROOT / "ml-controller"
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

from services import finlab_execution_gateway as gw_mod  # noqa: E402
from services import live_intake as li  # noqa: E402
from services import live_ledger as ll  # noqa: E402
from services import live_ledger_runner as runner  # noqa: E402
from services import live_position_alignment as lpa  # noqa: E402
from services.live_intake_alerts import REASON_ZH_LABELS, reason_zh_label  # noqa: E402

from test_live_cr_r3_end_to_end import BUY_500, D0, D3, SharedExecutionWorld  # noqa: E402
from test_live_intake import DAY, NEXT, _order, _tw  # noqa: E402

SCOPE = "live:sinopac:" + "9" * 64
EVIDENCE_SHA = "c" * 64
FEES = {"commission": 0.001425, "minCommission": 20, "tax": 0.003, "dayTradeTax": 0.0015}
SESSION = {
    "timezone": "Asia/Taipei",
    "continuous_open": "09:00",
    "continuous_close": "13:30",
    "deferred_sell_release": "09:05",
}


def _load_align_cli():
    cli_path = ROOT / "tools" / "live" / "live_position_align.py"
    spec = importlib.util.spec_from_file_location("live_position_align_985", cli_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _seal_obs(payload: dict[str, Any]) -> dict[str, Any]:
    body = {k: v for k, v in payload.items() if k != "sha256"}
    digest = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    ).hexdigest()
    return {**body, "sha256": digest}


SEED_CONFIG = json.loads((ROOT / "docs" / "live" / "trading_live_config_v1.seed.json").read_text(encoding="utf-8"))


def _live_config() -> dict[str, Any]:
    cfg = json.loads(json.dumps(SEED_CONFIG))
    cfg["mode"] = "live"
    cfg["session"]["continuous_close"] = "13:30"
    cfg["pause"] = {"enabled": False, "daily_loss_pct": None, "cumulative_drawdown_pct": None}
    return cfg


def _kv_for(day: str, symbols: list[str]):
    cfg = _live_config()
    tcfg = {"fees": dict(FEES)}
    ca = {"business_date": day, "covered_symbols": sorted(set(symbols)), "actions": []}

    def kv_json(key: str) -> Any:
        if key == "trading:live_config":
            return cfg
        if key == "trading:config":
            return tcfg
        if key.startswith("market:corporate_actions:v1:"):
            return ca
        return None

    return kv_json


def _std_buy_cash_outflow(shares: int, price: float) -> float:
    notional = shares * price
    min_comm = 1.0 if shares < 1000 else float(FEES["minCommission"])
    comm = max(math.floor(notional * FEES["commission"]), int(round(min_comm)))
    return float(notional + comm)


def _std_sell_cash_inflow(shares: int, price: float) -> float:
    notional = shares * price
    min_comm = 1.0 if shares < 1000 else float(FEES["minCommission"])
    comm = max(math.floor(notional * FEES["commission"]), int(round(min_comm)))
    tax = math.floor(notional * FEES["tax"])
    return float(notional - comm - tax)


def _make_gateway(
    w: SharedExecutionWorld,
    *,
    day: str,
    hhmm: str = "08:45",
    trades: tuple[Any, ...] = (),
    list_positions_fn=None,
    fill_history_query=None,
    alert_callback=None,
) -> gw_mod.PersistentFinlabExecutionGateway:
    if list_positions_fn is None:
        list_positions_fn = lambda *a, **k: [
            NS(code=sym, quantity=qty) for sym, qty in w.broker.holdings.items() if qty > 0
        ]
    api_attrs: dict[str, Any] = {
        "stock_account": NS(account_id="ACC-985"),
        "update_status": lambda *a, **k: None,
        "list_trades": lambda: list(trades),
    }
    if list_positions_fn is not False:
        api_attrs["list_positions"] = list_positions_fn
    g = gw_mod.PersistentFinlabExecutionGateway(
        w.gw_repo,
        env={"LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton"},
        submission_control=NS(closed_reason=lambda: None),
        clock=lambda: _tw(day, hhmm),
        now=lambda: _tw(day, hhmm).astimezone(timezone.utc),
        fill_history_query=fill_history_query,
        alert_callback=alert_callback,
    )
    g._account = NS(api=NS(**api_attrs))
    return g


def _ensure_live_ledger_tables(w: SharedExecutionWorld) -> None:
    sql_path = ROOT / "worker" / "domain-migrations" / "execution" / "0007_live_ledger.sql"
    w.conn.executescript(sql_path.read_text(encoding="utf-8"))
    w.conn.commit()


def _seed_prior_snapshot(
    w: SharedExecutionWorld,
    *,
    day: str,
    cash: float,
    holdings: dict[str, int],
    marks: dict[str, dict[str, Any]],
    settlements: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    _ensure_live_ledger_tables(w)
    ledger = ll.LiveLedger(query=w.q, execute=w.x, now=lambda: _tw(day, "14:05"))
    obs = _seal_obs({
        "schema_version": "live-account-observation-v1",
        "account_scope": SCOPE,
        "request_id": f"obs-seed-{day}",
        "observed_at": f"{day}T14:00:00+08:00",
        "bank_balance": cash,
        "positions": [{"symbol": s, "shares": q, "direction": "buy"} for s, q in sorted(holdings.items()) if q > 0],
        "settlements": list(settlements or []),
    })
    snap = ll.build_daily_snapshot(
        observation=obs,
        business_date=day,
        marks=marks,
        net_external_flow=0.0,
        previous=ledger.previous_snapshot(SCOPE, day),
        session_close=SESSION,
    )
    return ledger.append_snapshot(snap)


def _close_day(
    w: SharedExecutionWorld,
    *,
    day: str,
    cash: float,
    holdings: dict[str, int],
    marks: dict[str, dict[str, Any]],
    settlements: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    ledger = ll.LiveLedger(query=w.q, execute=w.x, now=lambda: _tw(day, "14:05"))
    obs = _seal_obs({
        "schema_version": "live-account-observation-v1",
        "account_scope": SCOPE,
        "request_id": f"obs-close-{day}",
        "observed_at": f"{day}T14:00:00+08:00",
        "bank_balance": cash,
        "positions": [{"symbol": s, "shares": q, "direction": "buy"} for s, q in sorted(holdings.items()) if q > 0],
        "settlements": list(settlements or []),
    })
    symbols = list(holdings.keys()) + list(marks.keys())
    return runner.run_live_daily_snapshot(
        business_date=day,
        now=_tw(day, "14:05"),
        kv_json=_kv_for(day, symbols),
        read_holiday=lambda _k: None,
        ledger=ledger,
        has_live_orders=lambda: True,
        observation=obs,
        marks=marks,
        execution_query=w.q,
        alert_store=None,
        alert_sender=lambda _p: True,
    )


def _leg_by_boid(w: SharedExecutionWorld, boid: str) -> dict[str, Any]:
    rows = w.q("SELECT * FROM broker_execution_legs WHERE broker_order_id = ?", [boid])
    assert len(rows) == 1
    return dict(rows[0])


def _events_for_boid(w: SharedExecutionWorld, boid: str) -> list[dict[str, Any]]:
    return [dict(r) for r in w.q("SELECT * FROM broker_execution_events WHERE broker_order_id = ? ORDER BY event_time, event_id", [boid])]


# ============================================================================
# AC1: 4 core cases (buy full/partial, sell full/partial) x (auto & manual)
#      -> 4-way consistency -> daily close succeeds -> next-day buy allowed!
# ============================================================================


@pytest.mark.parametrize("method", ["auto", "manual"])
@pytest.mark.parametrize(
    "requested,filled",
    [
        (500, 500),  # BUY full missed fill
        (500, 300),  # BUY partial missed fill
    ],
)
def test_ac1_buy_missed_fill_auto_and_manual_close_and_unblock_buys(
    tmp_path: Path, method: str, requested: int, filled: int
):
    """AC1 (BUY full & partial x auto & manual):
    1. Day 1 buy order ACKed -> gateway crashes -> broker fills `filled` @ 100.0 (callback lost).
    2. Day 1 EOD daily close FAILS (holdings mismatch, never falsely closes).
    3. Day 2 pre-open: without fill history, holdings comparison refuses CANCELLED(0) -> marks UNKNOWN + alerts + halts buys.
    4. Auto-backfill OR CLI manual `--kind missed_fill` restores 4-way consistency.
    5. Daily close succeeds with 0 holdings mismatch and 0 cash mismatch.
    6. Next intake pass lifts buy-halt automatically and submits new Day 2 buy!
    """
    w = SharedExecutionWorld({})
    # Seed Day 0 baseline snapshot (cash=1_000_000, no positions).
    _seed_prior_snapshot(w, day=D0, cash=1_000_000.0, holdings={}, marks={})

    # Day 1: submit BUY order, gateway loses deal callback after ACK (BO-1).
    buy_ord = _order(1, "buy", requested, 100.0, day=DAY, hhmm="10:00")
    w.run([buy_ord], _tw(DAY, "10:01"))
    boid = "BO-1"
    # Broker actually filled `filled` shares @ 100.0 (T+2 settlement = D3).
    outflow = _std_buy_cash_outflow(filled, 100.0)
    w.broker.holdings["2330"] = filled
    marks_d1 = {"2330": {"price": 100.0, "date": DAY, "source": "shioaji_snapshot_last_trade"}}
    settlements_d1 = [{"date": D3, "net_amount": -outflow}]

    # Day 1 close MUST fail because ledger=0 != broker=filled.
    d1_fail = _close_day(w, day=DAY, cash=1_000_000.0, holdings={"2330": filled}, marks=marks_d1, settlements=settlements_d1)
    assert d1_fail["status"] == "reconciliation_failed"
    assert d1_fail["reason"] == "live_ledger_holdings_mismatch"

    # Day 2 pre-open (Step 1 — holdings comparison BEFORE fill backfill): MUST NOT mark CANCELLED(0)!
    gw_alerts: list[dict[str, Any]] = []
    gw = _make_gateway(w, day=NEXT, hhmm="08:40", alert_callback=gw_alerts.append)
    pre = gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    leg = _leg_by_boid(w, boid)
    assert leg["status"] == "UNKNOWN", "Must NOT mark CANCELLED(0) when broker holdings increased matching BUY!"
    assert leg["last_error"] == lpa.PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON
    assert leg["filled_shares"] == 0
    assert pre["buys_halted"] is True
    assert len(pre["uncertain_legs"]) == 1
    assert any(a["reason"] == lpa.PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON and a["zh_label"] for a in gw_alerts)

    # While uncertain, Day 2 buy MUST be halted by intake!
    buy_d2 = _order(2, "buy", 100, 50.0, symbol="2317", day=NEXT, hhmm="09:05")
    w.run([buy_ord, buy_d2], _tw(NEXT, "09:06"))
    assert not any(c[0] == "paper_orders:2" for c in w.calls), "Buys MUST remain halted while missed fill is unresolved"

    # Step 2 — Backfill via auto OR manual CLI!
    filled_at = f"{DAY}T10:02:15+08:00"
    if method == "auto":
        def fake_fill_query(*, broker_order_ids, trade_date):
            assert boid in broker_order_ids
            return [{
                "broker_order_id": boid,
                "symbol": "2330",
                "side": "buy",
                "filled_shares": filled,
                "price": 100.0,
                "filled_at": filled_at,
                "fill_seq": f"ex-buy-{filled}",
                "account_scope": SCOPE,
            }]

        auto_res = gw.reconcile_prior_day_fills_before_open(
            trade_date=NEXT,
            query_broker_fills=fake_fill_query,
            account_scope=SCOPE,
        )
        assert auto_res["status"] == "ok"
        assert auto_res["buys_halted"] is False
        assert len(auto_res["backfilled_legs"]) == 1
        # Re-running auto-backfill is strictly idempotent (zero duplicate events / shares)!
        auto_res_2 = gw.reconcile_prior_day_fills_before_open(
            trade_date=NEXT,
            query_broker_fills=fake_fill_query,
            account_scope=SCOPE,
        )
        assert auto_res_2["checked_legs"] == 0
    else:
        cli = _load_align_cli()
        ev_file = tmp_path / "broker_fill.txt"
        ev_file.write_text(f"broker fill {boid} 2330 buy {filled} @ 100.0", encoding="utf-8")
        # Dry-run first -> ok=True, applied=False
        d_code, d_out = cli.run_cli(
            [
                "--kind", "missed_fill",
                "--broker-order-id", boid,
                "--shares", str(filled),
                "--price", "100.0",
                "--filled-at", filled_at,
                "--broker-shares", str(filled),
                "--business-date", NEXT,
                "--account-scope", SCOPE,
                "--evidence", str(ev_file),
                "--evidence-note", f"broker statement {boid} buy {filled} @ 100",
            ],
            query_fn=w.q,
            execute_fn=w.x,
            now=_tw(NEXT, "08:50"),
        )
        assert d_code == 0 and d_out["ok"] is True and d_out["applied"] is False
        # Apply!
        a_code, a_out = cli.run_cli(
            [
                "--kind", "missed_fill",
                "--broker-order-id", boid,
                "--shares", str(filled),
                "--price", "100.0",
                "--filled-at", filled_at,
                "--broker-shares", str(filled),
                "--business-date", NEXT,
                "--account-scope", SCOPE,
                "--evidence", str(ev_file),
                "--evidence-note", f"broker statement {boid} buy {filled} @ 100",
                "--apply",
            ],
            query_fn=w.q,
            execute_fn=w.x,
            now=_tw(NEXT, "08:50"),
        )
        assert a_code == 0 and a_out["ok"] is True and a_out["applied"] is True
        assert a_out["can_resume_buys"] is True

    # Verify 4-way consistency (1: leg, 2: event, 3: position ledger, 4: daily close)!
    leg_after = _leg_by_boid(w, boid)
    assert leg_after["filled_shares"] == filled
    assert leg_after["average_fill_price"] == pytest.approx(100.0)
    assert leg_after["status"] == ("FILLED" if filled == requested else "CANCELLED")
    deal_events = [e for e in _events_for_boid(w, boid) if e["event_type"] == "DEAL_CALLBACK"]
    assert len(deal_events) == 1
    align_check = lpa.check_broker_ledger_alignment(w.q, {"2330": filled}, today=NEXT)
    assert align_check["aligned"] is True
    assert align_check["can_resume_buys"] is True

    # Day 1 (or Day 2 across window (D0, NEXT]) daily close now succeeds cleanly!
    d1_ok = _close_day(w, day=DAY, cash=1_000_000.0, holdings={"2330": filled}, marks=marks_d1, settlements=settlements_d1)
    assert d1_ok["status"] == "ok", f"Daily close must succeed after backfill, got: {d1_ok}"
    assert d1_ok["reconciliation"]["matched"] is True

    # Next intake pass lifts buy-halt automatically -> new buy on Day 2 goes through!
    w.run([buy_ord, buy_d2], _tw(NEXT, "09:10"))
    assert any(c[0] == "paper_orders:2" and c[1] == "buy" for c in w.calls), "Buy-halt MUST lift automatically after backfill!"


@pytest.mark.parametrize("method", ["auto", "manual"])
@pytest.mark.parametrize(
    "requested,filled",
    [
        (500, 500),  # SELL full missed fill
        (300, 200),  # SELL partial missed fill
    ],
)
def test_ac1_sell_missed_fill_auto_and_manual_close_and_unblock_buys(
    tmp_path: Path, method: str, requested: int, filled: int
):
    """AC1 (SELL full & partial x auto & manual):
    1. Prior position of 500 shares of 2330 bought cleanly on D0 (Day 0 closed).
    2. Day 1 sell order ACKed -> gateway crashes -> broker fills `filled` @ 110.0 (callback lost).
    3. Day 2 pre-open holdings check refuses CANCELLED(0) -> marks UNKNOWN + halts buys.
    4. Auto-backfill OR CLI manual `--kind missed_fill` restores 4-way consistency.
    5. Daily close succeeds (exact proceeds & T+2 settlement) and next-day buy is allowed!
    """
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    marks_d0 = {"2330": {"price": 100.0, "date": D0, "source": "shioaji_snapshot_last_trade"}}
    _seed_prior_snapshot(w, day=D0, cash=900_000.0, holdings={"2330": 500}, marks=marks_d0)

    # Day 1 sell order (BO-2), broker fills `filled` @ 110.0 while gateway misses callback.
    sell_ord = _order(2, "sell", requested, 110.0, day=DAY, hhmm="10:00")
    w.run([BUY_500, sell_ord], _tw(DAY, "10:01"))
    boid = "BO-2"
    remaining_held = 500 - filled
    w.broker.holdings["2330"] = remaining_held
    inflow = _std_sell_cash_inflow(filled, 110.0)
    marks_d1 = ({"2330": {"price": 110.0, "date": DAY, "source": "shioaji_snapshot_last_trade"}} if remaining_held > 0 else {})
    holdings_d1 = ({"2330": remaining_held} if remaining_held > 0 else {})
    settlements_d1 = [{"date": D3, "net_amount": inflow}]

    # Day 1 close fails before backfill.
    d1_fail = _close_day(w, day=DAY, cash=900_000.0, holdings=holdings_d1, marks=marks_d1, settlements=settlements_d1)
    assert d1_fail["status"] == "reconciliation_failed"
    assert d1_fail["reason"] == "live_ledger_holdings_mismatch"

    # Day 2 pre-open holdings check keeps SELL leg UNKNOWN (never CANCELLED(0)!).
    gw = _make_gateway(w, day=NEXT, hhmm="08:40")
    pre = gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    leg = _leg_by_boid(w, boid)
    assert leg["status"] == "UNKNOWN"
    assert leg["last_error"] == lpa.PAST_DAY_FILL_UNCERTAIN_HOLDINGS_CHANGED_REASON
    assert pre["buys_halted"] is True

    # Backfill!
    filled_at = f"{DAY}T10:03:00+08:00"
    if method == "auto":
        def fake_fill_query(*, broker_order_ids, trade_date):
            return [{
                "broker_order_id": boid,
                "symbol": "2330",
                "side": "sell",
                "filled_shares": filled,
                "price": 110.0,
                "filled_at": filled_at,
                "fill_seq": f"ex-sell-{filled}",
                "account_scope": SCOPE,
            }]

        auto_res = gw.reconcile_prior_day_fills_before_open(
            trade_date=NEXT,
            query_broker_fills=fake_fill_query,
            account_scope=SCOPE,
        )
        assert auto_res["status"] == "ok" and auto_res["buys_halted"] is False
    else:
        cli = _load_align_cli()
        code, out = cli.run_cli(
            [
                "--kind", "missed_fill",
                "--broker-order-id", boid,
                "--shares", str(filled),
                "--price", "110.0",
                "--filled-at", filled_at,
                "--broker-shares", str(remaining_held),
                "--business-date", NEXT,
                "--account-scope", SCOPE,
                "--evidence-note", f"broker statement {boid} sell {filled} @ 110",
                "--apply",
            ],
            query_fn=w.q,
            execute_fn=w.x,
            now=_tw(NEXT, "08:50"),
        )
        assert code == 0 and out["ok"] is True and out["applied"] is True and out["can_resume_buys"] is True

    # Verify 4-way consistency & clean close!
    leg_after = _leg_by_boid(w, boid)
    assert leg_after["filled_shares"] == filled
    assert leg_after["average_fill_price"] == pytest.approx(110.0)
    assert leg_after["status"] == ("FILLED" if filled == requested else "CANCELLED")
    d1_ok = _close_day(w, day=DAY, cash=900_000.0, holdings=holdings_d1, marks=marks_d1, settlements=settlements_d1)
    assert d1_ok["status"] == "ok" and d1_ok["reconciliation"]["matched"] is True

    # Next-day buy on another stock (2317) is automatically allowed!
    buy_d2 = _order(3, "buy", 100, 50.0, symbol="2317", day=NEXT, hhmm="09:05")
    w.run([BUY_500, sell_ord, buy_d2], _tw(NEXT, "09:10"))
    assert any(c[0] == "paper_orders:3" and c[1] == "buy" for c in w.calls)


def test_ac1_exact_broker_fee_and_tax_override_reconciles_to_exact_dollar():
    """Explicit broker-reported --fee / --tax (e.g. discounted broker commission) reconciles
    daily close cash to the exact dollar without falling back to standard fee estimate."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    marks_d0 = {"2330": {"price": 100.0, "date": D0, "source": "shioaji_snapshot_last_trade"}}
    _seed_prior_snapshot(w, day=D0, cash=900_000.0, holdings={"2330": 500}, marks=marks_d0)

    sell_ord = _order(2, "sell", 500, 120.0, day=DAY, hhmm="10:00")
    w.run([BUY_500, sell_ord], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 0

    # Broker gave 50% commission discount (42 NT$ instead of 85 NT$) and tax=180 NT$.
    exact_fee = 42.0
    exact_tax = 180.0
    exact_net = 500 * 120.0 - exact_fee - exact_tax  # 59,778.0
    cli = _load_align_cli()
    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-2",
            "--shares", "500",
            "--price", "120.0",
            "--filled-at", f"{DAY}T10:05:00+08:00",
            "--fee", str(exact_fee),
            "--tax", str(exact_tax),
            "--net-proceeds", str(exact_net),
            "--broker-shares", "0",
            "--business-date", NEXT,
            "--account-scope", SCOPE,
            "--evidence-note", "broker statement with discounted commission 42 TWD",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 0 and out["ok"] is True

    d1_ok = _close_day(
        w,
        day=DAY,
        cash=900_000.0,
        holdings={},
        marks={},
        settlements=[{"date": D3, "net_amount": exact_net}],
    )
    assert d1_ok["status"] == "ok"
    assert d1_ok["reconciliation"]["diff_twd"] == pytest.approx(0.0)


# ============================================================================
# AC2: Missed SELL fill (full & partial, before & after backfill) -> NEVER double-sells!
# ============================================================================


@pytest.mark.parametrize("requested,filled", [(500, 500), (300, 300), (300, 200)])
def test_ac2_missed_sell_fill_never_double_sells_before_or_after_backfill(requested: int, filled: int):
    """AC2:
    - Full flatten sell missed (500/500): ZERO extra sells before AND after backfill.
    - Full trim sell missed (300/300): ZERO trim retry before AND after backfill.
    - Partial trim sell missed (200/300): ZERO trim retry before backfill; after backfill,
      trim retry sells AT MOST the genuinely unfilled 100 shares (NEVER re-sells the 200 sold!).
    """
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    sell_ord = _order(2, "sell", requested, 100.0, day=DAY, hhmm="10:00")
    w.run([BUY_500, sell_ord], _tw(DAY, "10:01"))
    assert len([c for c in w.calls if c[1] == "sell"]) == 1
    w.broker.holdings["2330"] = 500 - filled

    # Next morning pre-open holdings check keeps BO-2 UNKNOWN.
    gw = _make_gateway(w, day=NEXT, hhmm="08:45")
    gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    assert _leg_by_boid(w, "BO-2")["status"] == "UNKNOWN"

    # BEFORE backfill: run intake across multiple passes -> NEVER re-sells!
    for hhmm in ("09:05", "09:10", "13:40"):
        w.run([BUY_500, sell_ord], _tw(NEXT, hhmm))
    sells_before = [c for c in w.calls if c[1] == "sell"]
    assert len(sells_before) == 1, f"Must NEVER re-sell before backfill! Got: {sells_before}"

    # AFTER auto-backfill:
    def fill_query(*, broker_order_ids, trade_date):
        return [{
            "broker_order_id": "BO-2",
            "symbol": "2330",
            "side": "sell",
            "filled_shares": filled,
            "price": 100.0,
            "filled_at": f"{DAY}T10:02:00+08:00",
            "fill_seq": f"ac2-{filled}",
        }]

    res = gw.reconcile_prior_day_fills_before_open(trade_date=NEXT, query_broker_fills=fill_query)
    assert res["status"] == "ok"

    w.run([BUY_500, sell_ord], _tw(NEXT, "10:00"))
    sells_after = [c for c in w.calls if c[1] == "sell"]
    if filled == requested:
        assert len(sells_after) == 1, f"Full missed sell MUST NOT fire any extra sell after backfill: {sells_after}"
    else:
        # Partial trim (200 filled of 300): trim retry may ONLY sell the remaining 100 shares, NEVER 200 or 300!
        extra = sells_after[1:]
        assert len(extra) == 1
        assert extra[0][2] == requested - filled == 100


def test_ac2_stop_loss_after_missed_partial_sell_sells_only_remaining_broker_shares():
    """AC2 + Rule 1: If Day 1 partial sell (200 of 300) filled at broker while missed by gateway,
    and Day 2 triggers a Paper full stop-loss exit BEFORE backfill, stop-loss MUST keep running
    AND sell ONLY the remaining 300 shares at broker (NEVER re-selling the 200 already sold!)."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    trim_ord = _order(2, "sell", 300, 100.0, day=DAY, hhmm="10:00")
    w.run([BUY_500, trim_ord], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 300  # 200 already sold at broker!

    gw = _make_gateway(w, day=NEXT, hhmm="08:45")
    gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    assert _leg_by_boid(w, "BO-2")["status"] == "UNKNOWN"

    # Paper issues stop-loss flatten of its remaining 200 shares on Day 2.
    stop_loss = _order(3, "sell", 200, 95.0, day=NEXT, hhmm="09:05")
    w.run([BUY_500, trim_ord, stop_loss], _tw(NEXT, "09:06"))
    d2_sells = [c for c in w.calls if c[0] == "paper_orders:3"]
    assert d2_sells == [("paper_orders:3", "sell", 300)], "Stop-loss must sell remaining 300 only, never 500!"


# ============================================================================
# AC3: Broker fill-history query timeout / exception / empty / holdings unavailable
#      -> NEVER guesses filled=0, keeps leg UNKNOWN, halts buys, emits alert!
# ============================================================================


@pytest.mark.parametrize(
    "failure_mode,expected_alert_reason",
    [
        ("timeout", "broker_fill_history_query_timeout"),
        ("error", "broker_fill_history_query_failed"),
        ("empty", "broker_fill_history_empty_or_unmatched"),
        ("wrong_order_id", "broker_fill_history_empty_or_unmatched"),
    ],
)
def test_ac3_broker_query_failure_or_empty_never_guesses_zero_halts_buys_and_alerts(
    failure_mode: str, expected_alert_reason: str
):
    w = SharedExecutionWorld({})
    buy_ord = _order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")
    w.run([buy_ord], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    def failing_query(*, broker_order_ids, trade_date):
        if failure_mode == "timeout":
            raise TimeoutError("shioaji fill history timed out")
        if failure_mode == "error":
            raise RuntimeError("shioaji connection dropped")
        if failure_mode == "empty":
            return []
        return [{
            "broker_order_id": "BO-DIFFERENT-999",
            "symbol": "2330",
            "side": "buy",
            "filled_shares": 500,
            "price": 100.0,
            "filled_at": f"{DAY}T10:02:00+08:00",
        }]

    emitted_alerts: list[dict[str, Any]] = []
    gw = _make_gateway(
        w,
        day=NEXT,
        hhmm="08:45",
        fill_history_query=failing_query,
        alert_callback=emitted_alerts.append,
    )
    res = gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    leg = _leg_by_boid(w, "BO-1")
    assert leg["status"] == "UNKNOWN", "Must NEVER guess CANCELLED(filled=0) when broker fill query fails/returns empty!"
    assert leg["filled_shares"] == 0
    assert res["buys_halted"] is True
    assert len(res["uncertain_legs"]) == 1
    assert any(a["reason"] == expected_alert_reason and a["zh_label"] for a in emitted_alerts)
    assert reason_zh_label(expected_alert_reason) is not None

    # Intake keeps buys halted!
    buy_d2 = _order(2, "buy", 100, 50.0, symbol="2317", day=NEXT, hhmm="09:05")
    w.run([buy_ord, buy_d2], _tw(NEXT, "09:06"))
    assert not any(c[0] == "paper_orders:2" for c in w.calls)


def test_ac3_broker_positions_unavailable_fails_closed_on_prior_day_leg():
    """AC3: When broker holdings observation is unavailable or list_positions raises,
    pre-close reconciliation MUST fail-closed (UNKNOWN + buys halted + alert), NEVER CANCELLED(0)."""
    w = SharedExecutionWorld({})
    buy_ord = _order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")
    w.run([buy_ord], _tw(DAY, "10:01"))

    def broken_positions(*a, **k):
        raise TimeoutError("list_positions timed out")

    alerts: list[dict[str, Any]] = []
    gw = _make_gateway(w, day=NEXT, hhmm="08:45", list_positions_fn=broken_positions, alert_callback=alerts.append)
    res = gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    leg = _leg_by_boid(w, "BO-1")
    assert leg["status"] == "UNKNOWN"
    assert leg["last_error"] == lpa.PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON
    assert res["buys_halted"] is True
    assert any(a["reason"] == lpa.PAST_DAY_FILL_UNCERTAIN_HOLDINGS_UNAVAILABLE_REASON and a["zh_label"] for a in alerts)


# ============================================================================
# AC4: Rejections & Idempotency (double-fill, overfill, wrong order ID,
#      post-backfill holdings mismatch, closed day, missing CLI args)
# ============================================================================


def test_ac4_manual_backfill_rejections_and_idempotent_replay():
    cli = _load_align_cli()
    w = SharedExecutionWorld({})
    buy_ord = _order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")
    w.run([buy_ord], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 300
    filled_at = f"{DAY}T10:05:00+08:00"

    # 1. Unknown / mismatched broker_order_id -> REJECTED!
    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-DOES-NOT-EXIST",
            "--shares", "300",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 300}',
            "--business-date", NEXT,
            "--evidence-note", "test unknown order id",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 1 and out["ok"] is False and out["reason"] == "missed_fill_broker_order_id_not_found"

    # 2. Wrong symbol -> REJECTED!
    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--symbol", "2317",
            "--shares", "300",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 300}',
            "--business-date", NEXT,
            "--evidence-note", "test wrong symbol",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 1 and out["ok"] is False and out["reason"] == "missed_fill_symbol_mismatch"

    # 3. Shares > requested_shares (600 > 500) -> REJECTED!
    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "600",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 600}',
            "--business-date", NEXT,
            "--evidence-note", "test overfill",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 1 and out["ok"] is False and out["reason"] == "missed_fill_exceeds_requested_shares"

    # 4. Post-backfill broker holdings mismatch (broker holds 300, attempting to backfill 200 -> 200 != 300) -> REJECTED with ZERO writes!
    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "200",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 300}',
            "--business-date", NEXT,
            "--evidence-note", "test post-backfill holdings mismatch",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 1 and out["ok"] is False and out["reason"] == "missed_fill_post_backfill_holdings_mismatch"
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0
    assert not [e for e in _events_for_boid(w, "BO-1") if e["event_type"] == "DEAL_CALLBACK"]

    # 5. Valid partial backfill (300 shares, request_id="mf-req-1") -> SUCCEEDS!
    valid_args = [
        "--kind", "missed_fill",
        "--broker-order-id", "BO-1",
        "--shares", "300",
        "--price", "100.0",
        "--filled-at", filled_at,
        "--broker-holdings", '{"2330": 300}',
        "--business-date", NEXT,
        "--request-id", "mf-req-1",
        "--fill-seq", "seq-A",
        "--evidence-note", "broker fill 300 shares",
        "--apply",
    ]
    code, out = cli.run_cli(valid_args, query_fn=w.q, execute_fn=w.x, now=_tw(NEXT, "08:50"))
    assert code == 0 and out["ok"] is True and out["applied"] is True and out["idempotent_replay"] is False

    # 6. Same request_id rerun -> idempotent REPLAY (zero duplicate writes)!
    code_rep, out_rep = cli.run_cli(valid_args, query_fn=w.q, execute_fn=w.x, now=_tw(NEXT, "08:51"))
    assert code_rep == 0 and out_rep["ok"] is True and out_rep["applied"] is False and out_rep["idempotent_replay"] is True
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 300
    assert len([e for e in _events_for_boid(w, "BO-1") if e["event_type"] == "DEAL_CALLBACK"]) == 1

    # 7. Same request_id with DIFFERENT price -> CONFLICT!
    code_conf, out_conf = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "300",
            "--price", "101.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 300}',
            "--business-date", NEXT,
            "--request-id", "mf-req-1",
            "--evidence-note", "tampered price",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:51"),
    )
    assert code_conf == 1 and out_conf["ok"] is False and out_conf["reason"] == "missed_fill_request_id_conflict"

    # 8. Double backfill of SAME fill with BRAND-NEW request_id (even if broker_holdings changed to 600 or 500) -> REJECTED!
    # 8a: Same fill_seq with new request_id -> rejected!
    code_dup_seq, out_dup_seq = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "100",
            "--price", "100.0",
            "--filled-at", f"{DAY}T10:06:00+08:00",
            "--broker-holdings", '{"2330": 400}',
            "--business-date", NEXT,
            "--request-id", "mf-req-2-dup-seq",
            "--fill-seq", "seq-A",
            "--evidence-note", "duplicate seq",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:52"),
    )
    assert code_dup_seq == 1 and out_dup_seq["reason"] == "missed_fill_duplicate_fill_seq"

    # 8b: Same (broker_order_id, filled_at, shares, price) with new request_id and no fill_seq -> rejected!
    # Use a 2nd 1000-share order where 300+300 <= 1000 so overfill guard doesn't mask duplicate-fingerprint guard!
    w2 = SharedExecutionWorld({})
    w2.run([_order(1, "buy", 1000, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    c1, o1 = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "300",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 300}',
            "--business-date", NEXT,
            "--request-id", "mf-first",
            "--evidence-note", "first backfill",
            "--apply",
        ],
        query_fn=w2.q,
        execute_fn=w2.x,
        now=_tw(NEXT, "08:50"),
    )
    assert c1 == 0 and o1["applied"] is True
    c2, o2 = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "300",
            "--price", "100.0",
            "--filled-at", filled_at,
            "--broker-holdings", '{"2330": 600}',
            "--business-date", NEXT,
            "--request-id", "mf-second-different-id",
            "--evidence-note", "accidental double backfill",
            "--apply",
        ],
        query_fn=w2.q,
        execute_fn=w2.x,
        now=_tw(NEXT, "08:51"),
    )
    assert c2 == 1 and o2["reason"] == "missed_fill_duplicate_fill_already_recorded"
    assert _leg_by_boid(w2, "BO-1")["filled_shares"] == 300

    # 9. Remaining shares overfill (300 already filled on 500-share order, attempting +250 = 550 > 500) -> REJECTED!
    code_over, out_over = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "250",
            "--price", "100.0",
            "--filled-at", f"{DAY}T10:07:00+08:00",
            "--broker-holdings", '{"2330": 550}',
            "--business-date", NEXT,
            "--request-id", "mf-req-3-over",
            "--evidence-note", "exceeds remaining",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:52"),
    )
    assert code_over == 1 and out_over["reason"] == "missed_fill_exceeds_requested_shares"


def test_ac4_closed_day_protection_and_missing_required_cli_args():
    cli = _load_align_cli()
    w = SharedExecutionWorld({})
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    # Close DAY snapshot first -> backfilling a DAY fill MUST be rejected!
    _seed_prior_snapshot(w, day=DAY, cash=1_000_000.0, holdings={}, marks={})

    code, out = cli.run_cli(
        [
            "--kind", "missed_fill",
            "--broker-order-id", "BO-1",
            "--shares", "500",
            "--price", "100.0",
            "--filled-at", f"{DAY}T10:02:00+08:00",
            "--broker-holdings", '{"2330": 500}',
            "--business-date", NEXT,
            "--account-scope", SCOPE,
            "--evidence-note", "late backfill on closed day",
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(NEXT, "08:50"),
    )
    assert code == 1 and out["reason"] == "live_missed_fill_date_already_closed"

    # Missing required evidence / broker-order-id / shares / price / filled-at -> exit 2!
    for bad_args, expected_err in [
        (["--kind", "missed_fill", "--shares", "100", "--price", "100", "--filled-at", f"{DAY}T10:02:00+08:00", "--evidence-note", "x", "--broker-shares", "100"], "missed_fill_broker_order_id_required"),
        (["--kind", "missed_fill", "--broker-order-id", "BO-1", "--shares", "0", "--price", "100", "--filled-at", f"{DAY}T10:02:00+08:00", "--evidence-note", "x", "--broker-shares", "100"], "missed_fill_shares_invalid"),
        (["--kind", "missed_fill", "--broker-order-id", "BO-1", "--shares", "100", "--price", "0", "--filled-at", f"{DAY}T10:02:00+08:00", "--evidence-note", "x", "--broker-shares", "100"], "missed_fill_price_invalid"),
        (["--kind", "missed_fill", "--broker-order-id", "BO-1", "--shares", "100", "--price", "100", "--filled-at", "not-a-timestamp", "--evidence-note", "x", "--broker-shares", "100"], "missed_fill_filled_at_invalid"),
        (["--kind", "missed_fill", "--broker-order-id", "BO-1", "--shares", "100", "--price", "100", "--filled-at", f"{DAY}T10:02:00+08:00", "--broker-shares", "100"], "missed_fill_evidence_required"),
    ]:
        c, o = cli.run_cli(bad_args, query_fn=w.q, execute_fn=w.x, now=_tw(NEXT, "08:50"))
        assert c == 2 and o["reason"] == expected_err


# ============================================================================
# AC5: Single shared implementation + mutation-kill verification + boundary checks
# ============================================================================


def test_ac5_single_shared_uncertainty_helper_used_by_both_intake_and_gateway(monkeypatch):
    """AC5: Prove BOTH live_intake.py (PR #913 F1) and finlab_execution_gateway.py call the
    exact same shared `assess_prior_day_leg_fill_uncertainty` helper (no second implementation!)."""
    calls: list[tuple[str, int, int | None]] = []
    real_fn = lpa.assess_prior_day_leg_fill_uncertainty

    def spy(**kwargs):
        calls.append((str(kwargs["side"]), int(kwargs["ledger_shares"]), kwargs["broker_shares"]))
        return real_fn(**kwargs)

    monkeypatch.setattr(li, "assess_prior_day_leg_fill_uncertainty", spy)
    monkeypatch.setattr(gw_mod, "assess_prior_day_leg_fill_uncertainty", spy)

    # 1. Gateway path calls spy:
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    sell_ord = _order(2, "sell", 200, 100.0, day=DAY, hhmm="10:00")
    w.run([BUY_500, sell_ord], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 300
    _make_gateway(w, day=NEXT, hhmm="08:45").reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    assert ("sell", 500, 300) in calls

    # 2. Intake path calls the exact same spy:
    before_intake = len(calls)
    w.run([BUY_500, sell_ord], _tw(NEXT, "09:05"))
    assert len(calls) > before_intake
    assert ("sell", 500, 300) in calls[before_intake:]


def test_ac5_mutation_kill_removing_holdings_comparison_would_falsely_cancel_missed_fill(monkeypatch):
    """AC5 Mutation kill #1: If `assess_prior_day_leg_fill_uncertainty` were mutated to always
    return uncertain=False, gateway would wrongly cancel a filled prior-day BUY leg as filled=0!"""
    w = SharedExecutionWorld({})
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    # Real code keeps UNKNOWN:
    gw = _make_gateway(w, day=NEXT, hhmm="08:45")
    gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    assert _leg_by_boid(w, "BO-1")["status"] == "UNKNOWN"

    # Mutated code (disabling holdings check) falsely marks CANCELLED(0) -> proves test kills mutation!
    monkeypatch.setattr(
        gw_mod,
        "assess_prior_day_leg_fill_uncertainty",
        lambda **k: {"uncertain": False, "reason": None, "gateway_reason": None},
    )
    gw.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    assert _leg_by_boid(w, "BO-1")["status"] == "CANCELLED"
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0


def test_ac5_mutation_kill_access_boundary_no_http_route_or_scheduler_for_missed_fill():
    """AC5 Boundary: manual missed_fill is CLI-only (M1-c / Wei) — zero HTTP endpoints,
    zero scheduler jobs, and never auto-resumes trial."""
    main_src = (ROOT / "ml-controller" / "main.py").read_text(encoding="utf-8")
    assert "missed_fill" not in main_src
    assert "record_missed_fill" not in main_src
    sched_src = (ROOT / "infra" / "gcp-scheduler-jobs.json").read_text(encoding="utf-8")
    assert "missed_fill" not in sched_src
    # All new alert reasons have non-empty Chinese labels in REASON_ZH_LABELS.
    for code in (
        "past_trading_day_fill_uncertain_holdings_changed",
        "past_trading_day_fill_uncertain_holdings_unavailable",
        "prior_day_fill_uncertain_broker_above_ledger",
        "prior_day_fill_uncertain_broker_below_ledger",
        "broker_fill_history_query_timeout",
        "broker_fill_history_query_failed",
        "broker_fill_history_empty_or_unmatched",
        "missed_fill_auto_backfill_rejected",
    ):
        assert code in REASON_ZH_LABELS and REASON_ZH_LABELS[code].strip()


def test_ac2_and_ac5_auto_backfill_multi_tranche_weighted_avg_and_invalid_record_rejection():
    """Verify multi-tranche auto-backfill computes exact weighted average price (never overwrites
    with last tranche price) AND invalid broker records (overfill / symbol mismatch) fail closed
    without guessing filled=0."""
    # Case A: multi-tranche fill (200 @ 99.0 + 300 @ 101.0 = 500 @ 100.2)
    w = SharedExecutionWorld({})
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500
    gw = _make_gateway(w, day=NEXT, hhmm="08:45")
    res = gw.reconcile_prior_day_fills_before_open(
        trade_date=NEXT,
        query_broker_fills=lambda *, broker_order_ids, trade_date: [
            {"broker_order_id": "BO-1", "symbol": "2330", "side": "buy", "filled_shares": 200, "price": 99.0, "filled_at": f"{DAY}T10:01:30+08:00", "fill_seq": "tr-1"},
            {"broker_order_id": "BO-1", "symbol": "2330", "side": "buy", "filled_shares": 300, "price": 101.0, "filled_at": f"{DAY}T10:02:30+08:00", "fill_seq": "tr-2"},
        ],
    )
    assert res["status"] == "ok" and res["buys_halted"] is False
    leg = _leg_by_boid(w, "BO-1")
    assert leg["status"] == "FILLED"
    assert leg["filled_shares"] == 500
    assert leg["average_fill_price"] == pytest.approx((200 * 99.0 + 300 * 101.0) / 500.0)

    # Case B: invalid broker fill record (shares 600 > requested 500) -> rejected, leg stays UNKNOWN + alert!
    w2 = SharedExecutionWorld({})
    w2.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w2.broker.holdings["2330"] = 500
    alerts2: list[dict[str, Any]] = []
    gw2 = _make_gateway(w2, day=NEXT, hhmm="08:45", alert_callback=alerts2.append)
    res2 = gw2.reconcile_prior_day_fills_before_open(
        trade_date=NEXT,
        query_broker_fills=lambda *, broker_order_ids, trade_date: [
            {"broker_order_id": "BO-1", "symbol": "2330", "side": "buy", "filled_shares": 600, "price": 100.0, "filled_at": f"{DAY}T10:02:00+08:00", "fill_seq": "bad-over"},
        ],
    )
    assert res2["status"] == "uncertain" and res2["buys_halted"] is True
    assert _leg_by_boid(w2, "BO-1")["status"] == "UNKNOWN"
    assert _leg_by_boid(w2, "BO-1")["filled_shares"] == 0
    assert any(a["reason"] == "missed_fill_auto_backfill_rejected" for a in alerts2)

