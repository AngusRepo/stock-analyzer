"""CR r4 F10: 5,000-scenario randomized stress test (fixed seed, 3 trading days).

Exercises random combinations of:
- Paper buy, Paper sell (partial, full flatten, two same-day sells, intraday buy-then-sell),
  board-lot + odd-lot splits (e.g. 1300, 1250, 1000, 500, 499, 300, 200).
- Broker outcomes: full fill, partial fill, late fill (including after EOD cancel), duplicate
  fill callbacks (with and without event_id), cancel, reject, missing order in list_trades.
- Faults: random D1/control/quote read/write failures (incl. leg-update failure after event
  insert), per-call latency 0..1500 ms, gateway crash at any step + restart, missed EOD
  reconcile, extra reconcile passes after EOD.
- Wei emergency manual sell (partial or full) + align_ledger_with_broker.

Asserts all 5 CR r4 F10 invariants on every scenario:
1. Total live sells <= system-bought shares AND <= broker actual holdings (0 oversell).
2. Paper-sold shares are eventually sold on Live; any unsent remainder has an explicit alert
   naming the accurate share count (0 silent lost stop-loss).
3. Each order leg appears at most once at the broker (0 duplicate orders).
4. Without a real mismatch, next-day buys are NOT blocked; with a mismatch, alignment always
   restores can_resume_buys == True.
5. After EOD / next-day pre-market reconciliation (or alignment), zero legs past their trading
   day remain non-terminal.
"""

from __future__ import annotations

import random
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any
from zoneinfo import ZoneInfo

import pytest

ROOT = Path(__file__).resolve().parents[2]
ML_DIR = ROOT / "ml-controller"
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

from services import live_intake as li  # noqa: E402
from services.broker_execution_contract import TERMINAL_LEG_STATES, sign_packet  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402
from services.finlab_execution_gateway import BrokerOrderRejected, PersistentFinlabExecutionGateway  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.live_position_alignment import (  # noqa: E402
    align_ledger_with_broker,
    check_broker_ledger_alignment,
)

TW = ZoneInfo("Asia/Taipei")
DAYS = ("2026-12-10", "2026-12-11", "2026-12-14")
SCHEMA_SQL = (ROOT / "worker/domain-schemas/execution.sql").read_text()
HMAC_SECRET = "f10-rand-secret"

LIVE_CFG = {
    "schema_version": "live-config-v1",
    "mode": "live",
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
    "pause": {"enabled": False, "daily_loss_pct": None, "cumulative_drawdown_pct": None},
}
FEES = {"commission": 0.001425, "minCommission": 20, "tax": 0.003}
RISK = {
    "system": {"killSwitch": False},
    "order": {
        "maxSingleOrderValue": 5_000_000,
        "maxDailyBuyOrders": 50,
        "maxDailySellOrders": 50,
        "maxPriceDeviationPct": 0.07,
    },
}
ENV = {
    "FINLAB_LIVE_SUBMIT_ENABLED": "1",
    "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "1",
    "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
    "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET,
    "LIVE_EXECUTION_SHADOW_SCOPE": "live-f10",
    "LIVE_TRADING_APPROVAL_SCOPE": "live-f10",
    "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2026-12-31T23:59:59+08:00",
    "LIVE_EXECUTION_MAX_PACKET_AGE_SECONDS": "5",
    "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
    "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
    "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
    "SHIOAJI_API_KEY": "k",
    "SHIOAJI_SECRET_KEY": "s",
    "SHIOAJI_CERT_PATH": __file__,
    "SHIOAJI_CERT_PERSON_ID": "P123456789",
    "SHIOAJI_CERT_PASSWORD": "pw",
    "SHIOAJI_ACCOUNT_ID": "ACC-F10",
}

_TEMPLATE_CONN: sqlite3.Connection | None = None


def _fresh_conn() -> sqlite3.Connection:
    global _TEMPLATE_CONN
    if _TEMPLATE_CONN is None:
        tpl = sqlite3.connect(":memory:")
        tpl.executescript(SCHEMA_SQL)
        _TEMPLATE_CONN = tpl
    conn = sqlite3.connect(":memory:")
    _TEMPLATE_CONN.backup(conn)
    conn.row_factory = sqlite3.Row
    return conn


def _tw(day: str, hhmm: str, sec: int = 0) -> datetime:
    h, m = map(int, hhmm.split(":"))
    y, mo, d = map(int, day.split("-"))
    return datetime(y, mo, d, h, m, sec, tzinfo=TW)


def _paper_order(oid: int, side: str, shares: int, day: str, hhmm: str, *, symbol: str = "2330", price: float = 100.0) -> dict[str, Any]:
    utc = _tw(day, hhmm).astimezone(timezone.utc)
    return {
        "id": oid,
        "symbol": symbol,
        "side": side,
        "shares": shares,
        "price": price,
        "created_at": utc.strftime("%Y-%m-%d %H:%M:%S"),
    }


def run_one_random_scenario(seed: int) -> None:
    rng = random.Random(seed)
    conn = _fresh_conn()
    try:
        _execute_scenario(seed, rng, conn)
    finally:
        conn.close()


def _execute_scenario(seed: int, rng: random.Random, conn: sqlite3.Connection) -> None:
    clock = {"now": _tw(DAYS[0], "09:05")}
    holdings: dict[str, int] = {}
    cash = [2_000_000.0]
    per_call_latency_ms = [0]
    inject_leg_update_fail = [0]
    inject_control_fail = [0]
    inject_quote_fail_once = [False]
    inject_odd_lot_quote_fail = [False]
    inject_reject_once = [False]
    inject_disconnect_once = [False]
    inject_overfill_once = [False]
    inject_buy_crash_after_claim = [False]
    buy_crash_actually_filled = [False]
    instant_fill_sell_in_relay = [False]
    instant_fill_pos_lag = [False]
    true_holdings: dict[str, int] = {}

    broker_orders: list[dict[str, Any]] = []
    broker_trades: dict[str, dict[str, Any]] = {}
    order_seq = [0]
    warned: list[tuple[str, dict[str, Any]]] = []
    # Track total system-bought shares & manual sells for exact invariant checks.
    total_system_bought = [0]
    total_manual_sold = [0]
    total_live_sold_filled = [0]
    oversell_violation: list[str] = []

    def tick() -> None:
        if per_call_latency_ms[0] > 0:
            clock["now"] = clock["now"] + timedelta(milliseconds=per_call_latency_ms[0])

    def q(sql: str, params=None, timeout: float = 5.0):
        tick()
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql: str, params=None, timeout: float = 5.0):
        tick()
        if inject_leg_update_fail[0] > 0 and "UPDATE broker_execution_legs SET status=" in sql:
            inject_leg_update_fail[0] -= 1
            raise RuntimeError("f10_injected_leg_update_fail")
        cur = conn.execute(sql, params or [])
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"ok": True, "results": rows}

    intake_repo = li.D1IntakeRepository(query=q, execute=x, now=lambda: clock["now"].astimezone(timezone.utc))
    gw_repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)

    class _Control:
        def closed_reason(self) -> str | None:
            tick()
            if inject_control_fail[0] > 0:
                inject_control_fail[0] -= 1
                return "live_submission_paused:live_submission_control_unavailable"
            return None

        def state(self, fast_fail: bool = False) -> dict[str, Any]:
            return {
                "status": "live_submission_open",
                "reason": "open",
                "durable_pause": False,
                "last_pause_at": "2026-12-01T00:00:00+00:00",
            }

    control = _Control()

    def build_gateway() -> PersistentFinlabExecutionGateway:
        gw = PersistentFinlabExecutionGateway(
            gw_repo,
            env=ENV,
            submission_control=control,
            now=lambda: clock["now"].astimezone(timezone.utc),
            clock=lambda: clock["now"].astimezone(timezone.utc),
        )
        gw._started = True
        gw._connected = True

        def list_trades_fn():
            out = []
            for oid, info in broker_trades.items():
                if info.get("hidden_from_list"):
                    continue
                order_lot = "IntradayOdd" if info["odd_lot"] else "Common"
                mult = 1 if info["odd_lot"] else 1000
                deals = [NS(quantity=d[0] // mult, price=d[1]) for d in info["deals"]]
                out.append(
                    NS(
                        status=NS(
                            id=oid,
                            status=info["broker_status"],
                            deal_quantity=info["filled"] // mult,
                            deals=deals,
                            modified_time="",
                        ),
                        order=NS(
                            id=oid,
                            order_lot=order_lot,
                            custom_field=info["client_tag"],
                            ordno=f"ORD-{oid}",
                            seqno=oid,
                        ),
                    )
                )
            return out

        gw._account = NS(
            api=NS(
                stock_account=NS(account_id="ACC-F10"),
                update_status=lambda acct, timeout=2000: None,
                list_trades=list_trades_fn,
                list_positions=lambda acct, unit=None: [
                    NS(code=sym, quantity=qty) for sym, qty in holdings.items() if qty > 0
                ],
                trade_cache_health=lambda acct: NS(state="healthy"),
            ),
            get_cash=lambda: cash[0],
        )
        gw.health = lambda: {"healthy": True, "unhealthy_reason": None}
        gw._trade_cache_degraded = lambda: False

        def place_direct(*, symbol: str, side: str, quantity: int, price: float, odd_lot: bool, exchange: str, client_tag: str) -> str:
            tick()
            if side == "buy" and inject_buy_crash_after_claim[0]:
                inject_buy_crash_after_claim[0] = False
                shares = quantity if odd_lot else quantity * 1000
                if buy_crash_actually_filled[0]:
                    holdings[symbol] = holdings.get(symbol, 0) + shares
                    true_holdings[symbol] = true_holdings.get(symbol, 0) + shares
                    cash[0] -= shares * price
                    total_system_bought[0] += shares
                raise ConnectionError("f10_buy_crash_after_claim")
            if inject_reject_once[0]:
                inject_reject_once[0] = False
                raise BrokerOrderRejected("broker_order_rejected")
            if inject_disconnect_once[0]:
                inject_disconnect_once[0] = False
                raise ConnectionError("broker_disconnect_unknown")
            shares = quantity if odd_lot else quantity * 1000
            if side == "sell":
                open_active_broker_sells = sum(
                    t["shares"] - t["filled"]
                    for t in broker_trades.values()
                    if t["symbol"] == symbol
                    and t["side"] == "sell"
                    and t["trade_date"] == clock["now"].astimezone(TW).date().isoformat()
                    and t["broker_status"] in {"Submitted", "PartFilled"}
                )
                effective_true = true_holdings.get(symbol, holdings.get(symbol, 0))
                if shares + open_active_broker_sells > effective_true:
                    oversell_violation.append(
                        f"seed={seed}: sell {shares} + open {open_active_broker_sells} > held {effective_true}"
                    )
            order_seq[0] += 1
            oid = f"BO-{order_seq[0]}"
            day = clock["now"].astimezone(TW).date().isoformat()
            rec = {
                "broker_order_id": oid,
                "symbol": symbol,
                "side": side,
                "shares": shares,
                "filled": 0,
                "odd_lot": odd_lot,
                "price": price,
                "client_tag": client_tag,
                "trade_date": day,
                "broker_status": "Submitted",
                "deals": [],
                "hidden_from_list": False,
            }
            broker_orders.append(rec)
            broker_trades[oid] = rec
            return oid

        def rev_truth(*, symbol: str) -> dict[str, Any]:
            tick()
            return {
                "status": "ready",
                "observed_at": clock["now"].astimezone(timezone.utc).isoformat(),
                "available_cash": cash[0],
                "position_shares": int(holdings.get(symbol, 0)),
                "account_match": True,
            }

        gw._place_direct = place_direct
        gw.revalidate_broker_truth = rev_truth
        return gw

    gw = build_gateway()

    def apply_fill(oid: str, fill_shares: int, *, duplicate_empty_eid: bool = False, fail_leg_once: bool = False) -> None:
        info = broker_trades[oid]
        remaining = info["shares"] - info["filled"]
        take = min(remaining, fill_shares)
        if take <= 0:
            return
        if not info["odd_lot"]:
            take = (take // 1000) * 1000
            if take <= 0:
                return
        sym = info["symbol"]
        if info["side"] == "buy":
            holdings[sym] = holdings.get(sym, 0) + take
            true_holdings[sym] = true_holdings.get(sym, 0) + take
            cash[0] -= take * info["price"]
            total_system_bought[0] += take
        else:
            cur_true = true_holdings.get(sym, holdings.get(sym, 0))
            if take > cur_true:
                oversell_violation.append(f"seed={seed}: fill {take} > held {cur_true}")
            true_holdings[sym] = max(0, cur_true - take)
            if not (instant_fill_sell_in_relay[0] and instant_fill_pos_lag[0]):
                holdings[sym] = max(0, holdings.get(sym, 0) - take)
            cash[0] += take * info["price"]
            total_live_sold_filled[0] += take
        info["filled"] += take
        info["deals"].append((take, info["price"]))
        info["broker_status"] = "Filled" if info["filled"] >= info["shares"] else "PartFilled"

        seq = f"ex-{oid}-{len(info['deals'])}"
        payload = {
            "broker_order_id": oid,
            "client_tag": info["client_tag"],
            "event_id": f"ev-{seq}",
            "filled_shares": take,
            "price": info["price"],
            "exchange_sequence": seq,
        }
        if fail_leg_once:
            inject_leg_update_fail[0] = 1
            try:
                gw_repo.record_broker_event("DEAL_CALLBACK", payload, source="shioaji_deal_callback")
            except RuntimeError:
                pass
            # Retry after failed leg update (F7).
            gw_repo.record_broker_event("DEAL_CALLBACK", payload, source="shioaji_deal_callback")
        else:
            gw_repo.record_broker_event("DEAL_CALLBACK", payload, source="shioaji_deal_callback")
        if duplicate_empty_eid:
            # Same fill arrives again with empty event_id (F8).
            gw_repo.record_broker_event("DEAL_CALLBACK", {**payload, "event_id": ""}, source="shioaji_deal_callback")

    def snapshot_revalidator(pkt: dict[str, Any]) -> dict[str, Any]:
        tick()
        legs = pkt.get("intent", {}).get("orderLegs") or []
        if inject_odd_lot_quote_fail[0] and len(legs) == 1 and legs[0].get("lotType") == "odd_lot":
            inject_odd_lot_quote_fail[0] = False
            return {"errors": ["authoritative_hub_request_failed:TimeoutError"]}
        if inject_quote_fail_once[0] and len(legs) == 1:
            inject_quote_fail_once[0] = False
            raise TimeoutError("f10_quote_timeout")
        return {"errors": []}

    def run_pass(orders: list[dict[str, Any]], at: datetime) -> dict[str, Any]:
        clock["now"] = at

        class _Market:
            def account(self, business_date: str):
                payload = {
                    "schema_version": "live-account-observation-v1",
                    "account_scope": "live:sinopac:" + "a" * 64,
                    "observed_at": at.astimezone(timezone.utc).isoformat(),
                    "bank_balance": cash[0],
                    "settlements": [],
                    "positions": [
                        {"symbol": sym, "shares": qty, "direction": "Buy"}
                        for sym, qty in sorted(holdings.items())
                        if qty > 0
                    ],
                }
                obs = {**payload, "sha256": li._sha(payload)}
                marks = {
                    sym: {"price": 100.0, "date": business_date, "source": "snapshot_last_trade"}
                    for sym, qty in holdings.items()
                    if qty > 0
                }
                return obs, marks

            def deferred_sell_price(self, symbol: str) -> float:
                return 100.0

            def signed_packet(self, intent: dict[str, Any], idempotency_key: str, trade_date: str):
                gen = clock["now"].astimezone(timezone.utc)
                snaps = {
                    leg["lotType"]: {
                        "schema_version": "authoritative_execution_snapshot_v1",
                        "status": "ready",
                        "lot_type": leg["lotType"],
                        "selected_source": "shioaji_hub",
                        "age_ms": 100,
                        "max_age_ms": 1500,
                        "bid": 100.0,
                        "ask": 100.0,
                    }
                    for leg in intent["orderLegs"]
                }
                pkt = {
                    "schema_version": "stockvision-live-execution-packet-v1",
                    "idempotency_key": idempotency_key,
                    "trade_date": trade_date,
                    "generated_at": gen.isoformat(),
                    "expires_at": (gen + timedelta(seconds=5)).isoformat(),
                    "approval": {"approved_by": "Wei", "scope": "live-f10"},
                    "controls": {
                        "risk_checks_passed": True,
                        "market_session_open": True,
                        "trading_day_confirmed": True,
                        "kill_switch_active": False,
                        "market_phase": "continuous",
                        "broker_truth_ready": True,
                    },
                    "broker_truth": {
                        "status": "ready",
                        "observed_at": gen.isoformat(),
                        "exchange": "TSE",
                        "reference_price": 100.0,
                        "limit_up": 110.0,
                        "limit_down": 90.0,
                        "available_cash": cash[0],
                        "position_shares": holdings.get(intent["symbol"], 0),
                    },
                    "execution_quote_max_age_ms": {"book": 1500, "l5_board": 3000, "l5_odd_lot": 10_000},
                    "execution_snapshots": snaps,
                    "intent": intent,
                }
                return pkt, sign_packet(pkt, HMAC_SECRET)

        def relay(pkt: dict[str, Any], sig: str) -> dict[str, Any]:
            n_before = len(broker_orders)
            res = run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=ENV,
                repository=gw_repo,
                gateway=gw,
                risk_loader=lambda: RISK,
                live_config_loader=lambda: LIVE_CFG,
                fees_loader=lambda: FEES,
                snapshot_revalidator=snapshot_revalidator,
                now=lambda: clock["now"].astimezone(timezone.utc),
            )
            if (
                instant_fill_sell_in_relay[0]
                and res.get("status") == "submitted"
                and pkt.get("intent", {}).get("side") == "sell"
            ):
                for new_rec in broker_orders[n_before:]:
                    if new_rec["side"] == "sell" and new_rec["filled"] < new_rec["shares"]:
                        apply_fill(new_rec["broker_order_id"], new_rec["shares"] - new_rec["filled"])
            return res

        def status_fn(key: str) -> dict[str, Any]:
            lc = gw_repo.intent_lifecycle(key)
            if lc is None:
                return {"status": "error", "reason": "execution_gateway_status_http_404", "detail": "execution intent not found"}
            return {"status": "ok", **lc}

        return li.run_live_intake(
            paper_orders=orders,
            live_config=LIVE_CFG,
            trading_day_confirmed=True,
            submission_state=lambda: control.state(fast_fail=True),
            market=_Market(),
            repository=intake_repo,
            relay=relay,
            status=status_fn,
            fees=FEES,
            risk_config=RISK,
            paper_portfolio_value=lambda _o: 2_000_000.0,
            now=at,
            clock=lambda: clock["now"].astimezone(timezone.utc),
            warn=lambda ev, d: warned.append((ev, dict(d))),
        )

    # --- Build random 3-day scenario ---
    orders: list[dict[str, Any]] = []
    next_oid = 1
    buy_shares = rng.choice([200, 499, 500, 1000, 1200, 1300])
    paper_held = 0
    had_mismatch_event = False
    manual_sell_done = False

    # Day 1 morning: Paper buys `buy_shares` of 2330.
    orders.append(_paper_order(next_oid, "buy", buy_shares, DAYS[0], "09:10"))
    next_oid += 1
    paper_held += buy_shares

    # Random buy fill timing: before sell, partial before sell, after sell (F4),
    # or real buy crashes after claim before callback (CR r5 F1 / F10 addition #1).
    buy_fill_mode = rng.choice([
        "full_immediate", "full_immediate", "partial_then_rest",
        "late_after_sell", "unfilled_cancelled",
        "crash_after_claim_filled", "crash_after_claim_unfilled",
    ])
    if buy_fill_mode in {"crash_after_claim_filled", "crash_after_claim_unfilled"}:
        # Single-leg buy so the crash leaves the whole buy in UNKNOWN -> past_trading_day_absent_at_broker_order_list.
        buy_shares = rng.choice([200, 499, 500, 1000])
        orders[0]["shares"] = buy_shares
        paper_held = buy_shares
        inject_buy_crash_after_claim[0] = True
        buy_crash_actually_filled[0] = buy_fill_mode == "crash_after_claim_filled"
        if buy_crash_actually_filled[0]:
            had_mismatch_event = True
    run_pass(orders, _tw(DAYS[0], "09:11"))
    if buy_fill_mode in {"crash_after_claim_filled", "crash_after_claim_unfilled"}:
        run_pass(orders, _tw(DAYS[0], "09:12"))

    buy_oids = [o["broker_order_id"] for o in broker_orders if o["side"] == "buy"]
    if buy_fill_mode == "full_immediate":
        for boid in buy_oids:
            apply_fill(
                boid,
                broker_trades[boid]["shares"],
                duplicate_empty_eid=rng.random() < 0.3,
                fail_leg_once=rng.random() < 0.25,
            )
    elif buy_fill_mode == "partial_then_rest" and buy_oids:
        # Fill half of last leg (or first odd-lot/board-lot leg).
        b0 = broker_trades[buy_oids[0]]
        part = b0["shares"] if not b0["odd_lot"] else max(1, b0["shares"] // 2)
        apply_fill(buy_oids[0], part, duplicate_empty_eid=rng.random() < 0.3)

    # Optional Wei emergency manual sell on Day 1 or Day 2.
    if holdings.get("2330", 0) > 0 and rng.random() < 0.18:
        cur_held = holdings["2330"]
        ms = cur_held if rng.random() < 0.4 else max(1, cur_held // 2)
        holdings["2330"] = cur_held - ms
        true_holdings["2330"] = max(0, true_holdings.get("2330", cur_held) - ms)
        cash[0] += ms * 100.0
        total_manual_sold[0] += ms
        manual_sell_done = True
        had_mismatch_event = True

    # Day 1 sell pattern: single flatten, two same-day sells (F5), hold to Day 2,
    # or two deferred sells released in the same pass with instant first fill (CR r5 F2 / F10 addition #2).
    if buy_fill_mode in {"crash_after_claim_filled", "crash_after_claim_unfilled"}:
        sell_pattern = "hold_to_d2"  # next-day stop-loss after past_trading_day_absent finalize (F1)
    else:
        sell_pattern = rng.choice([
            "flatten_d1", "two_sells_d1", "hold_to_d2",
            "two_deferred_same_pass_instant_fill",
        ])
    # Random faults for Day 1 sell pass! Includes continuous > 6m slowness (CR r5 F3 / F10 addition #3).
    fault = rng.choice([
        "none", "none", "random_latency", "latency_400", "latency_800",
        "post_reserve_control", "post_reserve_quote", "partial_odd_lot",
        "broker_reject", "broker_disconnect", "continuous_slow_over_6m",
    ])

    def arm_fault(f: str) -> None:
        per_call_latency_ms[0] = 0
        if f == "random_latency":
            per_call_latency_ms[0] = rng.randint(0, 1500)
        elif f == "latency_400":
            per_call_latency_ms[0] = 400
        elif f == "latency_800":
            per_call_latency_ms[0] = 800
        elif f == "post_reserve_control":
            inject_control_fail[0] = 1
        elif f == "post_reserve_quote":
            inject_quote_fail_once[0] = True
        elif f == "partial_odd_lot":
            inject_odd_lot_quote_fail[0] = True
        elif f == "broker_reject":
            inject_reject_once[0] = True
        elif f == "broker_disconnect":
            inject_disconnect_once[0] = True

    if sell_pattern == "two_sells_d1" and paper_held >= 2:
        s1 = max(1, paper_held // 2)
        s2 = paper_held - s1
        orders.append(_paper_order(next_oid, "sell", s1, DAYS[0], "10:00"))
        next_oid += 1
        paper_held -= s1
        arm_fault(fault)
        run_pass(orders, _tw(DAYS[0], "10:01"))
        per_call_latency_ms[0] = 0
        # Retry pass after fault clears.
        run_pass(orders, _tw(DAYS[0], "10:02"))
        # Fill 1st sell (full, half, or unfilled).
        for o in list(broker_orders):
            if o["side"] == "sell" and o["filled"] < o["shares"]:
                mode = rng.choice(["full", "half", "none"])
                if mode == "full":
                    apply_fill(o["broker_order_id"], o["shares"], duplicate_empty_eid=rng.random() < 0.3)
                elif mode == "half" and o["odd_lot"] and o["shares"] >= 2:
                    apply_fill(o["broker_order_id"], o["shares"] // 2, duplicate_empty_eid=rng.random() < 0.3)
        # 2nd same-day sell (flatten).
        orders.append(_paper_order(next_oid, "sell", s2, DAYS[0], "10:30"))
        next_oid += 1
        paper_held -= s2
        run_pass(orders, _tw(DAYS[0], "10:31"))
        run_pass(orders, _tw(DAYS[0], "10:32"))
    elif sell_pattern == "flatten_d1":
        orders.append(_paper_order(next_oid, "sell", paper_held, DAYS[0], "10:15"))
        next_oid += 1
        paper_held = 0
        if fault == "continuous_slow_over_6m":
            # CR r5 F3 / F10 addition #3: continuous D1/gateway slowness > 6 minutes exhausting
            # MAX_SAME_DAY_SELL_RETRIES = 6 -> must carry over to next trading day, never dropped!
            per_call_latency_ms[0] = rng.choice([400, 800])
            for minute in range(16, 24):
                run_pass(orders, _tw(DAYS[0], f"10:{minute:02d}"))
            per_call_latency_ms[0] = 0
            run_pass(orders, _tw(DAYS[0], "11:00"))
            run_pass(orders, _tw(DAYS[0], "13:40"))
        else:
            arm_fault(fault)
            run_pass(orders, _tw(DAYS[0], "10:16"))
            per_call_latency_ms[0] = 0
            run_pass(orders, _tw(DAYS[0], "10:17"))
    elif sell_pattern == "two_deferred_same_pass_instant_fill" and paper_held >= 2:
        # CR r5 F2 / F10 addition #2: record two late sells after close -> both roll to DEFERRED
        # and release in the SAME Day 2 morning pass while the first fills immediately.
        s1 = max(1, paper_held // 2)
        s2 = paper_held - s1
        orders.append(_paper_order(next_oid, "sell", s1, DAYS[0], "13:28"))
        next_oid += 1
        orders.append(_paper_order(next_oid, "sell", s2, DAYS[0], "13:29"))
        next_oid += 1
        paper_held = 0
        run_pass(orders, _tw(DAYS[0], "13:40"))

    # If buy was partial or late_after_sell, complete remaining buy fill now (or cancel).
    if buy_fill_mode == "partial_then_rest":
        for boid in buy_oids:
            rem = broker_trades[boid]["shares"] - broker_trades[boid]["filled"]
            if rem > 0:
                apply_fill(boid, rem, duplicate_empty_eid=rng.random() < 0.25)
        run_pass(orders, _tw(DAYS[0], "11:00"))
        run_pass(orders, _tw(DAYS[0], "11:01"))
    elif buy_fill_mode == "late_after_sell":
        for boid in buy_oids:
            apply_fill(boid, broker_trades[boid]["shares"])
        run_pass(orders, _tw(DAYS[0], "11:00"))
        run_pass(orders, _tw(DAYS[0], "11:01"))
    elif buy_fill_mode == "unfilled_cancelled":
        for boid in buy_oids:
            broker_trades[boid]["broker_status"] = "Cancelled"
            gw_repo.record_broker_event(
                "STATUS_RECONCILIATION",
                {"broker_order_id": boid, "status": "Cancelled", "filled_shares": 0, "exchange_sequence": f"can-{boid}"},
                source="shioaji_update_status",
            )
        run_pass(orders, _tw(DAYS[0], "11:00"))

    # Randomly fill active Day 1 sell orders.
    for o in list(broker_orders):
        if o["side"] == "sell" and o["trade_date"] == DAYS[0] and o["filled"] < o["shares"]:
            if rng.random() < 0.65:
                apply_fill(o["broker_order_id"], o["shares"] - o["filled"], duplicate_empty_eid=rng.random() < 0.25)

    # Optional random overfill corruption (F3) or crashed SUBMITTING leg absent at broker.
    if rng.random() < 0.08:
        any_legs = q("SELECT leg_id, requested_shares FROM broker_execution_legs LIMIT 1")
        if any_legs:
            x("UPDATE broker_execution_legs SET filled_shares=? WHERE leg_id=?", [int(any_legs[0]["requested_shares"]) + 50, any_legs[0]["leg_id"]])
            had_mismatch_event = True
            inject_overfill_once[0] = True

    if rng.random() < 0.12:
        now_d1 = _tw(DAYS[0], "12:00").astimezone(timezone.utc)
        crash_pkt = {
            "idempotency_key": f"live-intake:paper_orders:crash-{seed}",
            "trade_date": DAYS[0],
            "generated_at": now_d1.isoformat(),
            "expires_at": (now_d1 + timedelta(seconds=5)).isoformat(),
            "approval": {"scope": "live-f10"},
            "intent": {"symbol": "2330", "side": "sell", "requestedShares": 100, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(100)},
        }
        cr = gw_repo.reserve_intent(crash_pkt)
        # Randomly crash right after reserve (RESERVED) OR after claim_leg (SUBMITTING).
        if rng.random() < 0.65:
            gw_repo.claim_leg(cr["intent_id"], "0:odd_lot")

    # Optional broker list_trades missing an existing order (simulating broker API omission).
    if broker_orders and rng.random() < 0.10:
        victim = rng.choice(broker_orders)
        victim["hidden_from_list"] = True

    # Day 1 EOD: sometimes skipped (gateway offline 13:35-midnight!), sometimes extra reconcile after!
    missed_d1_eod = rng.random() < 0.3
    if not missed_d1_eod:
        clock["now"] = _tw(DAYS[0], "13:36")
        gw.reconcile_unclosed_legs_after_close(trade_date=DAYS[0], include_today=True)
        if rng.random() < 0.4:
            # Extra reconcile after EOD (F2 test: broker list still says Submitted!).
            gw.reconcile_once()
        # Optional late fill after EOD cancel on a partially/unfilled sell (F2).
        if rng.random() < 0.1:
            for o in list(broker_orders):
                if o["side"] == "sell" and o["trade_date"] == DAYS[0] and o["filled"] < o["shares"] and o["odd_lot"]:
                    apply_fill(o["broker_order_id"], min(50, o["shares"] - o["filled"]))
                    break

    # Gateway restart on Day 2 morning (pre-market reconcile clears prior-day legs!).
    gw = build_gateway()
    clock["now"] = _tw(DAYS[1], "08:45")
    gw.reconcile_unclosed_legs_after_close(trade_date=DAYS[1], include_today=False)

    # Clear transient Day 1 fault injectors before Day 2 (real DB/broker state persists!).
    per_call_latency_ms[0] = 0
    inject_control_fail[0] = 0
    inject_quote_fail_once[0] = False
    inject_odd_lot_quote_fail[0] = False
    inject_reject_once[0] = False
    inject_disconnect_once[0] = False

    # F1 verification: for buy_fill_mode == crash_after_claim_filled, run Day 2 stop-loss sell
    # BEFORE alignment so F1 (has_system_buy despite past_trading_day_absent_at_broker_order_list)
    # is exercised directly!
    if buy_fill_mode in {"crash_after_claim_filled", "crash_after_claim_unfilled"} and paper_held > 0:
        orders.append(_paper_order(next_oid, "sell", paper_held, DAYS[1], "09:10"))
        next_oid += 1
        paper_held = 0
        run_pass(orders, _tw(DAYS[1], "09:11"))
        for o in list(broker_orders):
            if o["trade_date"] == DAYS[1] and o["filled"] < o["shares"]:
                apply_fill(o["broker_order_id"], o["shares"] - o["filled"])

    # F2 verification: two deferred sells in the SAME pass where the first fills instantaneously
    # (randomly with pos_lag=True so broker snapshot has not refreshed yet!).
    if sell_pattern == "two_deferred_same_pass_instant_fill":
        instant_fill_sell_in_relay[0] = True
        instant_fill_pos_lag[0] = rng.choice([False, True])
        run_pass(orders, _tw(DAYS[1], "09:05"))
        instant_fill_sell_in_relay[0] = False
        instant_fill_pos_lag[0] = False
        for sym, qty in list(true_holdings.items()):
            holdings[sym] = qty
        run_pass(orders, _tw(DAYS[1], "09:06"))

    # If manual sell, overfill, or crashed buy fill created a ledger mismatch, align before Day 2 buys!
    if had_mismatch_event:
        align_res = align_ledger_with_broker(
            q, x, dict(holdings),
            actor="m1-c",
            reason=f"f10-align-{seed}",
            request_id=f"f10-align-{seed}",
            alignment_kind="manual_sell" if manual_sell_done else "reconciliation",
            net_proceeds_twd=float(total_manual_sold[0] * 100.0) if manual_sell_done else None,
            today=DAYS[1],
            now=_tw(DAYS[1], "09:14").astimezone(timezone.utc),
        )
        assert align_res["after"]["can_resume_buys"] is True, (
            f"seed={seed}: alignment failed to restore can_resume_buys: {align_res}"
        )

    # Day 2: if Paper still held 2330, flatten today; also test a Day 2 buy on 2317 (Invariant 4!).
    if paper_held > 0:
        orders.append(_paper_order(next_oid, "sell", paper_held, DAYS[1], "09:15"))
        next_oid += 1
        paper_held = 0
    d2_buy_ref = f"paper_orders:{next_oid}"
    orders.append(_paper_order(next_oid, "buy", 200, DAYS[1], "09:20", symbol="2317"))
    next_oid += 1
    run_pass(orders, _tw(DAYS[1], "09:21"))
    run_pass(orders, _tw(DAYS[1], "09:25"))

    # Fill all Day 2 orders.
    for o in list(broker_orders):
        if o["trade_date"] == DAYS[1] and o["filled"] < o["shares"]:
            apply_fill(o["broker_order_id"], o["shares"] - o["filled"])

    # Day 2 EOD reconcile.
    clock["now"] = _tw(DAYS[1], "13:36")
    gw.reconcile_unclosed_legs_after_close(trade_date=DAYS[1], include_today=True)

    # Day 3: top-up / deferred release + final EOD sweep.
    run_pass(orders, _tw(DAYS[2], "09:05"))
    run_pass(orders, _tw(DAYS[2], "09:10"))
    for o in list(broker_orders):
        if o["trade_date"] == DAYS[2] and o["filled"] < o["shares"]:
            apply_fill(o["broker_order_id"], o["shares"] - o["filled"])
    run_pass(orders, _tw(DAYS[2], "13:35"))
    clock["now"] = _tw(DAYS[2], "13:36")
    gw.reconcile_unclosed_legs_after_close(trade_date=DAYS[2], include_today=True)

    # =========================================================================
    # ASSERT ALL 5 CR r4 F10 INVARIANTS
    # =========================================================================

    # Invariant 1: Total live sells <= system-bought shares AND <= broker holdings (0 oversell).
    assert not oversell_violation, f"Invariant 1 violated: {oversell_violation}"
    assert total_live_sold_filled[0] + total_manual_sold[0] <= total_system_bought[0], (
        f"seed={seed}: sold {total_live_sold_filled[0]} + manual {total_manual_sold[0]} > bought {total_system_bought[0]}"
    )

    # Invariant 2: Paper flattened 2330 -> either Live has 0 shares of 2330 left OR an explicit
    # sell alert fired naming a positive remaining/unsent share count covering rem_2330!
    # Also for CR r5 F1 (crash_after_claim_filled) and F3 (continuous_slow_over_6m), stop-loss
    # MUST actually execute and leave 0 shares (never silently dropped or skipped).
    rem_2330 = holdings.get("2330", 0)
    if buy_fill_mode == "crash_after_claim_filled":
        assert rem_2330 == 0, f"seed={seed}: F1 stop-loss after crashed buy failed to sell! rem={rem_2330}"
    if sell_pattern == "flatten_d1" and fault == "continuous_slow_over_6m" and buy_fill_mode == "full_immediate":
        assert rem_2330 == 0, f"seed={seed}: F3 slow>6m stop-loss was dropped instead of carrying over! rem={rem_2330}"
    if rem_2330 > 0:
        sell_alert_events = {
            li.SELL_BLOCKED_ALERT,
            li.SELL_DEFERRED_ALERT,
            li.SELL_UNSENT_ALERT,
            li.SELL_PACKET_EXPIRED_ALERT,
            li.SELL_TRANSIENT_RETRY_ALERT,
            li.SELL_PARTIAL_REMAINDER_ALERT,
            li.SELL_UNKNOWN_EXPIRED_ALERT,
            li.SELL_TRIM_RETRY_SCHEDULED_ALERT,
            li.SELL_TRIM_RETRY_FAILED_ALERT,
            li.SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT,
        }
        matching_alerts = [d for ev, d in warned if ev in sell_alert_events and d.get("symbol") == "2330"]
        assert matching_alerts, (
            f"seed={seed}: Paper flattened 2330, Live still holds {rem_2330} shares, yet ZERO sell alerts fired! warned={warned}"
        )
        max_alerted_shares = max(
            int(d.get("remaining_shares") or d.get("shares") or 0) for d in matching_alerts
        )
        assert max_alerted_shares >= rem_2330, (
            f"seed={seed}: alerted shares {max_alerted_shares} < actual remaining {rem_2330}; alerts={matching_alerts}"
        )

    # Invariant 3: Each (intent_id, leg_key) / client_tag appears at most once at broker (0 duplicate orders).
    tags_seen = [o["client_tag"] for o in broker_orders]
    assert len(tags_seen) == len(set(tags_seen)), f"seed={seed}: duplicate broker order for same client_tag: {tags_seen}"

    # Invariant 4: Without true mismatch (or after alignment), Day 2 buy on 2317 was NOT blocked by false mismatch.
    d2_buy_row = intake_repo.get(d2_buy_ref)
    assert d2_buy_row is not None and d2_buy_row["status"] == "RELAYED", (
        f"seed={seed}: Day 2 buy 2317 unexpectedly not RELAYED: {d2_buy_row}"
    )
    final_check = check_broker_ledger_alignment(q, dict(holdings), today=DAYS[2])
    if not final_check["aligned"]:
        res = align_ledger_with_broker(
            q, x, dict(holdings), actor="m1-c", reason=f"f10-final-{seed}",
            request_id=f"f10-final-{seed}", today=DAYS[2],
        )
        assert res["after"]["can_resume_buys"] is True, f"seed={seed}: final align failed: {res}"

    # Invariant 5: Zero legs past their trading day remain non-terminal!
    non_terminal = q(
        """SELECT l.leg_id, l.status, i.trade_date, i.symbol, i.side
           FROM broker_execution_legs l
           JOIN broker_execution_intents i ON i.intent_id = l.intent_id
           WHERE l.status NOT IN ('FILLED','CANCELLED','REJECTED')"""
    )
    assert non_terminal == [], f"seed={seed}: non-terminal legs remained after EOD reconcile: {non_terminal}"


def test_cr_r4_f10_5000_randomized_scenarios_hold_all_five_invariants():
    """Run 5,000 fixed-seed randomized 3-day scenarios asserting all 5 CR r4 F10 invariants."""
    base_seed = 20261226
    total_scenarios = 5000
    for i in range(total_scenarios):
        run_one_random_scenario(base_seed + i)
