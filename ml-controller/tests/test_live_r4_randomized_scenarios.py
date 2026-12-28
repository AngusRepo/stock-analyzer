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
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@pytest.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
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


# ===========================================================================
# CR r4 F10 Trial Extension (PR #914 / Card #926)
# ===========================================================================

def _run_one_trial_random_scenario(seed: int) -> None:
    """Randomized 3-day trial scenario exercising all 7 CR r4 trial events:
    live_trial_disabled, replaced auth, SHA mismatch, expired, before-start-date,
    pause + reopen (with new auth & cumulative cap reset), and mode switch conflict.

    Asserts on every scenario:
    1. Cumulative buy notional per trial auth scope NEVER exceeds max_cumulative_buy_twd.
    2. Single buy notional NEVER exceeds max_single_order_twd.
    3. Strictly 0 buys placed while degraded, expired, before-start-date, paused, or mode-conflicted.
    4. Total live sells <= system-bought shares AND <= broker holdings (0 oversell).
    5. Any unsent sell when not durably paused by human MUST emit an alert (0 silent lost stop-loss).
    6. Zero duplicate broker orders & zero non-terminal legs past their trading day.
    """
    import hashlib
    import json
    from services import live_trial as trial
    from services.execution_submission_control import (
        COLUMNS as CTRL_COLUMNS,
        D1SubmissionControl,
        GENESIS_SHA256,
        row_sha256,
    )

    rng = random.Random(seed)
    conn = _fresh_conn()
    try:
        # Seed initial genesis pause row in live_submission_control_v1.
        seed_row = {
            "sequence": 1,
            "action": "pause",
            "request_id": "seed-pause-1",
            "actor": "system:seed",
            "reason": "initial_seed_pause",
            "approval_scope": None,
            "approval_expires_at": None,
            "gate_receipt_sha256": None,
            "created_at": "2026-12-01T00:00:00+00:00",
            "previous_sha256": GENESIS_SHA256,
        }
        seed_row["row_sha256"] = row_sha256(seed_row)
        conn.execute(
            "INSERT INTO live_submission_control_v1 "
            "(sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
            "gate_receipt_sha256,created_at,previous_sha256,row_sha256) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            [seed_row[k] for k in (*CTRL_COLUMNS, "row_sha256")],
        )
        conn.commit()
        ctl_sha = "a" * 40
        gw_sha = "d" * 40
        bad_sha = "b" * 40
        d1, d2, d3 = DAYS[0], DAYS[1], DAYS[2]
        clock = {"now": _tw(d1, "09:05")}
        holdings: dict[str, int] = {}
        cash = [2_000_000.0]
        warned: list[tuple[str, dict[str, Any]]] = []
        discord_alerts: list[dict[str, Any]] = []
        broker_orders: list[dict[str, Any]] = []
        broker_trades: dict[str, dict[str, Any]] = {}
        order_seq = [0]
        total_system_bought: dict[str, int] = {}
        total_live_sold: dict[str, int] = {}
        oversell_violation: list[str] = []
        degraded_buy_violation: list[str] = []

        # Pick randomized trial window & event profile covering all 7 PR #914 trial events
        # + PR #917 3 operational events (lease_expiry, time_budget_exceeded, close_pass)!
        event_kind = rng.choice([
            "live_trial_disabled",
            "replaced_auth",
            "sha_mismatch",
            "expired",
            "before_start_date",
            "pause_and_reopen",
            "mode_switch_conflict",
            "lease_expiry",
            "time_budget_exceeded",
            "close_pass",
        ])
        max_single = rng.choice([5_000, 10_000, 15_000])
        max_cum = max_single * rng.choice([2, 3])
        max_syms = rng.choice([2, 3])

        start_date = d2 if event_kind == "before_start_date" else d1
        end_date = d1 if event_kind == "expired" else d3
        auth_v1 = {
            "schema_version": trial.SCHEMA_VERSION,
            "start_date": start_date,
            "end_date": end_date,
            "max_single_order_twd": max_single,
            "max_cumulative_buy_twd": max_cum,
            "max_concurrent_symbols": max_syms,
            "controller_release_sha": ctl_sha,
            "gateway_release_sha": gw_sha,
            "wei_approval_text": f"trial-f10-{seed}",
            "wei_approved_at": "2026-12-09T20:00:00+08:00",
        }
        sha_v1 = trial.trial_authorization_sha256(auth_v1)

        ce = {
            "LIVE_TRIAL_ENABLED": "1",
            "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v1),
            "STOCKVISION_SOURCE_SHA": ctl_sha,
            "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET,
            "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gw.local",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "tok",
        }
        ge = {
            **ENV,
            "LIVE_TRIAL_ENABLED": "1",
            "LIVE_TRIAL_AUTHORIZATION_JSON": json.dumps(auth_v1),
            "STOCKVISION_SOURCE_SHA": gw_sha,
        }
        live_cfg: dict[str, Any] = {**LIVE_CFG, "mode": "paper"}

        def q(sql: str, params=None, timeout: float = 5.0):
            return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

        def x(sql: str, params=None, timeout: float = 5.0):
            cur = conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            conn.commit()
            return {"ok": True, "results": rows}

        intake_repo = li.D1IntakeRepository(query=q, execute=x, now=lambda: clock["now"].astimezone(timezone.utc))
        gw_repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)
        cc = D1SubmissionControl(
            query=q, execute=x, env=ce, now=lambda: clock["now"].astimezone(timezone.utc),
            service="controller", alert_sender=discord_alerts.append,
        )
        gc = D1SubmissionControl(
            query=q, execute=x, env=ge, now=lambda: clock["now"].astimezone(timezone.utc),
            service="gateway", alert_sender=discord_alerts.append,
        )

        # Open trial v1 (seed initial pause row is already in execution.sql).
        cc.resume_trial(request_id=f"open-v1-{seed}", actor="admin:wei", reason="trial", trial_authorization_sha256=sha_v1)
        discord_alerts.clear()

        # Seed prior holding on 2330 when starting before_start_date or degraded so stop-loss sell can be exercised!
        seed_shares = rng.choice([50, 80, 100])
        if event_kind in {
            "before_start_date", "expired", "mode_switch_conflict",
            "live_trial_disabled", "replaced_auth", "sha_mismatch",
            "lease_expiry", "time_budget_exceeded", "close_pass",
        }:
            seed_ts = _tw("2026-12-09", "10:00").astimezone(timezone.utc)
            seed_pkt = {
                "schema_version": "stockvision-live-execution-packet-v1",
                "idempotency_key": f"seed-buy-{seed}",
                "trade_date": "2026-12-09",
                "generated_at": seed_ts.isoformat(),
                "expires_at": (seed_ts + timedelta(seconds=5)).isoformat(),
                "approval": {"approved_by": "Wei", "kind": "trial", "scope": "prior-trial-scope"},
                "intent": {"symbol": "2330", "side": "buy", "requestedShares": seed_shares, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(seed_shares)},
            }
            sr = gw_repo.reserve_intent(seed_pkt)
            sleg = gw_repo.list_legs(str(sr["intent_id"]))[0]
            gw_repo.claim_leg(str(sr["intent_id"]), str(sleg["leg_key"]))
            gw_repo.mark_submit_ack(str(sleg["leg_id"]), f"BRK-SEED-{seed}", {"intent_id": sr["intent_id"]})
            gw_repo.record_broker_event(
                "DEAL_CALLBACK",
                {"broker_order_id": f"BRK-SEED-{seed}", "quantity": seed_shares, "price": 100.0, "exchange_sequence": f"seed-{seed}"},
                source="seed",
            )
            holdings["2330"] = seed_shares
            total_system_bought["2330"] = seed_shares

        def apply_fill(oid: str, fill_qty: int) -> None:
            info = broker_trades[oid]
            add = min(fill_qty, info["shares"] - info["filled"])
            if add <= 0:
                return
            info["filled"] += add
            info["broker_status"] = "Filled" if info["filled"] >= info["shares"] else "PartFilled"
            sym = info["symbol"]
            if info["side"] == "buy":
                holdings[sym] = holdings.get(sym, 0) + add
                total_system_bought[sym] = total_system_bought.get(sym, 0) + add
                cash[0] -= add * 100.0
            else:
                if holdings.get(sym, 0) < add:
                    oversell_violation.append(f"seed={seed} sym={sym} sold {add} > held {holdings.get(sym, 0)}")
                holdings[sym] = max(0, holdings.get(sym, 0) - add)
                total_live_sold[sym] = total_live_sold.get(sym, 0) + add
                cash[0] += add * 100.0
            gw_repo.record_broker_event(
                "DEAL_CALLBACK",
                {"broker_order_id": oid, "client_tag": info["client_tag"], "quantity": add, "price": 100.0, "exchange_sequence": f"ev-{oid}-{info['filled']}"},
                source="shioaji_deal_callback",
            )

        buys_disallowed_now = [False]
        active_auth_scope = [trial.trial_approval_scope(sha_v1)]
        per_scope_buy_notional: dict[str, float] = {}
        per_scope_max_cum: dict[str, float] = {trial.trial_approval_scope(sha_v1): float(max_cum)}

        gw = PersistentFinlabExecutionGateway(
            gw_repo, env=ge, submission_control=gc,
            now=lambda: clock["now"].astimezone(timezone.utc),
            clock=lambda: clock["now"].astimezone(timezone.utc),
        )
        gw._started = True
        gw._connected = True
        gw._account = NS(
            api=NS(
                stock_account=NS(account_id="ACC-F10"),
                update_status=lambda acct, timeout=2000: None,
                list_trades=lambda: [],
            )
        )

        def _revalidate_broker_truth(*, symbol: str) -> dict[str, Any]:
            return {
                "account_match": True,
                "available_cash": cash[0],
                "position_shares": holdings.get(symbol, 0),
                "held_symbols": sorted(s for s, q_ in holdings.items() if q_ > 0),
            }

        def _submit_leg(
            *, symbol: str, side: str, quantity: int, price: float, odd_lot: bool,
            exchange: str, client_tag: str, expires_at: datetime, trading_date: str | None = None,
            now: Any = None,
        ) -> str:
            gw.assert_live_submission_allowed(side=side, trading_date=trading_date)
            cur = now() if callable(now) else clock["now"].astimezone(timezone.utc)
            if cur >= expires_at:
                raise BrokerOrderRejected("execution_packet_expired_before_place_order")
            shares = quantity if odd_lot else quantity * 1000
            if side == "buy":
                if buys_disallowed_now[0]:
                    degraded_buy_violation.append(f"seed={seed} buy submitted while disallowed ({event_kind})")
                notional = shares * price
                assert notional <= max_single, f"seed={seed}: single buy {notional} > {max_single}"
                sc = active_auth_scope[0]
                per_scope_buy_notional[sc] = per_scope_buy_notional.get(sc, 0.0) + notional
                assert per_scope_buy_notional[sc] <= per_scope_max_cum[sc], (
                    f"seed={seed}: cumulative buy {per_scope_buy_notional[sc]} > {per_scope_max_cum[sc]} for {sc}"
                )
            else:
                if shares > holdings.get(symbol, 0):
                    oversell_violation.append(f"seed={seed} submit sell {shares} > held {holdings.get(symbol, 0)}")
            order_seq[0] += 1
            oid = f"BRK-T-{seed}-{order_seq[0]}"
            info = {
                "broker_order_id": oid, "symbol": symbol, "side": side, "shares": shares,
                "filled": 0, "odd_lot": odd_lot, "client_tag": client_tag,
                "trade_date": trading_date or clock["now"].astimezone(TW).date().isoformat(),
                "broker_status": "Submitted",
            }
            broker_orders.append(info)
            broker_trades[oid] = info
            return oid

        gw.revalidate_broker_truth = _revalidate_broker_truth  # type: ignore[method-assign]
        gw.submit_leg = _submit_leg  # type: ignore[method-assign]

        class _Market:
            marks_error = None

            def account(self, business_date: str):
                n = clock["now"].astimezone(timezone.utc).isoformat()
                pos = [{"symbol": s, "shares": q_, "direction": "Buy"} for s, q_ in holdings.items() if q_ > 0]
                obs = {
                    "schema_version": "live-account-observation-v1",
                    "account_scope": "live:sinopac:" + "f" * 64,
                    "request_id": f"req-{seed}-{n}",
                    "observed_at": n,
                    "bank_balance": cash[0],
                    "settlements": [],
                    "positions": pos,
                }
                obs["sha256"] = hashlib.sha256(
                    json.dumps(obs, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
                ).hexdigest()
                marks = {s: {"price": 100.0, "date": business_date, "source": "shioaji_snapshot_last_trade"} for s, q_ in holdings.items() if q_ > 0}
                return obs, marks

            def deferred_sell_price(self, symbol: str) -> float:
                return 100.0

            def signed_packet(self, intent: dict[str, Any], key: str, trade_date: str):
                side = str(intent.get("side") or "").lower()
                now_u = clock["now"].astimezone(timezone.utc)
                binding = cc.active_trial_binding(fast_fail=True)
                if trial.is_degraded_sell_control_binding(binding) and side == "sell":
                    approval = {
                        "approved_by": "Wei", "kind": "trial",
                        "scope": binding["trial_approval_scope"],
                        "trial_authorization_sha256": binding["trial_authorization_sha256"],
                        "degraded_sell_only_reason": binding["reason"],
                    }
                else:
                    cur_auth, cur_sha = trial.load_trial_authorization(ce, service="controller", now=now_u)
                    approval = {
                        "approved_by": "Wei", "kind": "trial",
                        "scope": trial.trial_approval_scope(cur_sha),
                        "trial_authorization_sha256": cur_sha,
                        "controller_release_sha": cur_auth["controller_release_sha"],
                        "gateway_release_sha": cur_auth["gateway_release_sha"],
                    }
                snaps = {
                    leg["lotType"]: {
                        "schema_version": "authoritative_execution_snapshot_v1",
                        "lot_type": leg["lotType"], "status": "ready",
                        "selected_source": "shioaji_proxy_orderbook",
                        "bid": 100.0, "ask": 100.0, "age_ms": 100, "max_age_ms": 2500,
                    }
                    for leg in intent["orderLegs"]
                }
                pkt = {
                    "schema_version": "stockvision-live-execution-packet-v1",
                    "idempotency_key": key, "trade_date": trade_date,
                    "generated_at": now_u.isoformat(),
                    "expires_at": (now_u + timedelta(seconds=5)).isoformat(),
                    "approval": approval,
                    "controls": {"risk_checks_passed": True, "kill_switch_active": False, "market_session_open": True, "trading_day_confirmed": True, "market_phase": "continuous", "broker_truth_ready": True},
                    "execution_quote_max_age_ms": {"book": 2500, "l5Board": 5000, "l5OddLot": 10000, "signal": 60000},
                    "intent": dict(intent),
                    "execution_snapshots": snaps,
                    "broker_truth": {"status": "ready", "observed_at": now_u.isoformat(), "exchange": "TSE", "reference_price": 100.0, "limit_up": 110.0, "limit_down": 90.0, "available_cash": cash[0], "position_shares": holdings.get(str(intent["symbol"]), 0)},
                }
                return pkt, sign_packet(pkt, HMAC_SECRET)

        market = _Market()

        def relay_fn(pkt: dict[str, Any], sig: str) -> dict[str, Any]:
            return run_finlab_live_submit(
                packet=pkt, signature=sig, allow_live_submit=True, env=ge, repository=gw_repo,
                gateway=gw, risk_loader=lambda: RISK, live_config_loader=lambda: live_cfg,
                fees_loader=lambda: FEES, snapshot_revalidator=lambda p: {"errors": []},
                now=lambda: clock["now"].astimezone(timezone.utc),
            )

        def status_fn(key: str) -> dict[str, Any]:
            lc = gw_repo.intent_lifecycle(key)
            return {"status": "error", "http_status": 404} if lc is None else {"status": "ok", **lc}

        def run_pass(
            orders: list[dict[str, Any]],
            moment: datetime,
            *,
            reconcile_only: bool = False,
            close_pass: bool = False,
            pass_deadline_seconds: float | None = None,
            monotonic_clock: Any = None,
            relay_override: Any = None,
        ) -> dict[str, Any]:
            clock["now"] = moment
            return li.run_live_intake(
                paper_orders=orders, live_config=live_cfg, trading_day_confirmed=True,
                submission_state=lambda: cc.state(fast_fail=True),
                notify_trial_degraded=cc.notify_trial_degraded_sell,
                notify_control_unreadable=lambda r, b, s, d: cc.notify_blocked_if_unreadable(r, buy_count=b, sell_count=s, trading_date=d),
                market=market, repository=intake_repo, relay=relay_override or relay_fn, status=status_fn,
                fees=FEES, risk_config=RISK,
                paper_portfolio_value=lambda o: 2_000_000.0,
                now=moment, clock=lambda: clock["now"],
                warn=lambda ev, d: warned.append((ev, dict(d))),
                system_position_ledger=gw_repo.system_position_ledger,
                all_system_position_ledgers=gw_repo.all_system_position_ledgers,
                env=ce,
                reconcile_only=reconcile_only,
                close_pass=close_pass,
                pass_deadline_seconds=pass_deadline_seconds,
                monotonic_clock=monotonic_clock,
            )

        orders: list[dict[str, Any]] = []
        next_oid = 1
        if holdings.get("2330", 0) > 0:
            orders.append(_paper_order(next_oid, "buy", seed_shares, "2026-12-09", "10:00", symbol="2330"))
            next_oid += 1

        # Trigger the chosen trial event on Day 1 (or Day 2 for expired)!
        human_paused_at_end = False
        if event_kind == "before_start_date":
            buys_disallowed_now[0] = True
            orders.append(_paper_order(next_oid, "buy", 40, d1, "09:30", symbol="2317"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "09:45", symbol="2330"))
            next_oid += 1
            run_pass(orders, _tw(d1, "09:46"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
            # Day 2: inside window now -> buys allowed!
            buys_disallowed_now[0] = False
            orders.append(_paper_order(next_oid, "buy", 40, d2, "09:30", symbol="2317"))
            next_oid += 1
            run_pass(orders, _tw(d2, "09:31"))
        elif event_kind in {"live_trial_disabled", "replaced_auth", "sha_mismatch"}:
            # Place a healthy buy first (or directly degrade).
            if rng.random() < 0.5:
                orders.append(_paper_order(next_oid, "buy", 40, d1, "09:15", symbol="2317"))
                next_oid += 1
                run_pass(orders, _tw(d1, "09:16"))
                for o in list(broker_orders):
                    apply_fill(o["broker_order_id"], o["shares"])
            # Inject degradation on ctrl, gw, or both!
            who = rng.choice(["ctrl", "gw", "both"])
            if event_kind == "live_trial_disabled":
                if who != "gw":
                    ce.pop("LIVE_TRIAL_ENABLED", None)
                if who != "ctrl":
                    ge.pop("LIVE_TRIAL_ENABLED", None)
            elif event_kind == "sha_mismatch":
                if who != "gw":
                    ce["STOCKVISION_SOURCE_SHA"] = bad_sha
                if who != "ctrl":
                    ge["STOCKVISION_SOURCE_SHA"] = bad_sha
            else:
                rep = json.dumps({**auth_v1, "wei_approval_text": f"replaced-{seed}"})
                if who != "gw":
                    ce["LIVE_TRIAL_AUTHORIZATION_JSON"] = rep
                if who != "ctrl":
                    ge["LIVE_TRIAL_AUTHORIZATION_JSON"] = rep
            buys_disallowed_now[0] = True
            orders.append(_paper_order(next_oid, "buy", 40, d1, "09:50", symbol="2454"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "10:00", symbol="2330"))
            next_oid += 1
            run_pass(orders, _tw(d1, "10:01"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
        elif event_kind == "expired":
            # Day 1 inside window: buy up to cap (multiple buys)
            for idx in range(4):
                orders.append(_paper_order(next_oid, "buy", int(max_single // 100), d1, f"09:{15 + idx*5:02d}", symbol="2317"))
                next_oid += 1
            run_pass(orders, _tw(d1, "09:40"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
            # Day 2 (expired: d2 > end_date=d1): buys MUST be 0, sell MUST proceed!
            buys_disallowed_now[0] = True
            orders.append(_paper_order(next_oid, "buy", 30, d2, "09:30", symbol="2454"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d2, "09:45", symbol="2330"))
            next_oid += 1
            run_pass(orders, _tw(d2, "09:46"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
        elif event_kind == "pause_and_reopen":
            # Buy under auth v1 up to cap, then pause, then reopen with auth v2!
            for idx in range(3):
                orders.append(_paper_order(next_oid, "buy", int(max_single // 100), d1, f"09:{15 + idx*5:02d}", symbol="2317"))
                next_oid += 1
            run_pass(orders, _tw(d1, "09:35"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
            clock["now"] = _tw(d1, "13:40")
            cc.pause(request_id=f"pause-{seed}", actor="admin:wei", reason="reopen test")
            buys_disallowed_now[0] = True
            orders.append(_paper_order(next_oid, "buy", 20, d2, "09:10", symbol="2454"))
            next_oid += 1
            run_pass(orders, _tw(d2, "09:11"))
            # Reopen on Day 2 with brand-new auth v2!
            clock["now"] = _tw(d2, "09:20")
            auth_v2 = {**auth_v1, "wei_approved_at": clock["now"].astimezone(timezone.utc).isoformat(), "wei_approval_text": f"v2-{seed}"}
            sha_v2 = trial.trial_authorization_sha256(auth_v2)
            raw_v2 = json.dumps(auth_v2)
            ce["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw_v2
            ge["LIVE_TRIAL_AUTHORIZATION_JSON"] = raw_v2
            clock["now"] = _tw(d2, "09:21")
            cc.resume_trial(request_id=f"open-v2-{seed}", actor="admin:wei", reason="reopen", trial_authorization_sha256=sha_v2)
            active_auth_scope[0] = trial.trial_approval_scope(sha_v2)
            per_scope_max_cum[active_auth_scope[0]] = float(max_cum)
            buys_disallowed_now[0] = False
            orders.append(_paper_order(next_oid, "buy", int(max_single // 100), d2, "09:30", symbol="2454"))
            next_oid += 1
            run_pass(orders, _tw(d2, "09:31"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
        elif event_kind == "mode_switch_conflict":
            # Switch mode='live' while LIVE_TRIAL_ENABLED='1' -> buys & sells BOTH stop, MUST alert!
            live_cfg["mode"] = "live"
            buys_disallowed_now[0] = True
            orders.append(_paper_order(next_oid, "buy", 30, d1, "09:30", symbol="2317"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "09:45", symbol="2330"))
            next_oid += 1
            run_pass(orders, _tw(d1, "09:46"))
            run_pass(orders, _tw(d1, "13:40"))
        elif event_kind == "lease_expiry":
            # PR #917 W1: crashed holder leaves active lease -> 90s takeover runs reconcile_only (0 new orders),
            # releasing lease so the next pass resumes normally!
            from services.live_intake_lease import D1IntakeLease

            t_crash = _tw(d1, "09:30").astimezone(timezone.utc)
            lease_crash = D1IntakeLease(query=q, execute=x, now=lambda: t_crash, ttl_seconds=90.0)
            acq_crash = lease_crash.acquire(holder_id=f"crashed-{seed}")
            assert acq_crash.acquired is True
            t_takeover = t_crash + timedelta(seconds=120)
            lease_take = D1IntakeLease(query=q, execute=x, now=lambda: t_takeover, ttl_seconds=90.0)
            acq_take = lease_take.acquire(holder_id=f"takeover-{seed}")
            assert acq_take.acquired is True and acq_take.expired_takeover is True

            orders.append(_paper_order(next_oid, "buy", 40, d1, "09:31", symbol="2317"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "09:31", symbol="2330"))
            next_oid += 1
            before_takeover_count = len(broker_orders)
            out_take = run_pass(orders, _tw(d1, "09:32"), reconcile_only=True)
            assert len(broker_orders) == before_takeover_count, f"seed={seed}: takeover must submit 0 new orders"
            lease_take.release(acq_take.holder_id, status=out_take["status"], succeeded=False)
            # Next pass runs normally -> sells & buys sent!
            run_pass(orders, _tw(d1, "09:33"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
        elif event_kind == "time_budget_exceeded":
            # PR #917 R3: 45s pass budget exceeded mid-pass -> sell prioritized BEFORE buy, remaining buy deferred
            # with status='timeout' & remaining_unsent_count > 0; next pass sends remaining buy!
            orders.append(_paper_order(next_oid, "buy", 40, d1, "09:30", symbol="2317"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "09:31", symbol="2330"))
            next_oid += 1
            mono = [0.0]

            def _slow_relay(pkt: dict[str, Any], sig: str) -> dict[str, Any]:
                res = relay_fn(pkt, sig)
                mono[0] += 46.0
                return res

            out_slow = run_pass(
                orders, _tw(d1, "09:32"),
                pass_deadline_seconds=45.0,
                monotonic_clock=lambda: mono[0],
                relay_override=_slow_relay,
            )
            assert out_slow["status"] == "timeout"
            assert out_slow["time_budget_exceeded"] is True
            assert out_slow["remaining_unsent_count"] >= 1
            # Sell MUST have been sent first!
            assert any(o["side"] == "sell" and o["symbol"] == "2330" for o in broker_orders)
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
            # Next pass finishes remaining buy!
            run_pass(orders, _tw(d1, "09:33"))
            for o in list(broker_orders):
                apply_fill(o["broker_order_id"], o["shares"])
        elif event_kind == "close_pass":
            # PR #917 W2/R5: 13:35 close pass concludes Day-1 unsent buy as BLOCKED & unsent sell as DEFERRED + alert,
            # with 0 new broker orders placed!
            orders.append(_paper_order(next_oid, "buy", 40, d1, "13:29", symbol="2317"))
            next_oid += 1
            orders.append(_paper_order(next_oid, "sell", seed_shares, d1, "13:29", symbol="2330"))
            next_oid += 1
            before_close_count = len(broker_orders)
            out_close = run_pass(orders, _tw(d1, "13:35"), close_pass=True)
            assert out_close["status"] == "ok" and out_close["mode"] == "close"
            assert len(broker_orders) == before_close_count, f"seed={seed}: close pass must place 0 new orders"

        # Final EOD reconciliation.
        clock["now"] = _tw(d3, "13:36")
        gw.reconcile_unclosed_legs_after_close(trade_date=d3, include_today=True)

        # ---- Assert ALL trial F10 invariants ----
        assert not degraded_buy_violation, f"Buy placed while disallowed: {degraded_buy_violation}"
        assert not oversell_violation, f"Oversell violation: {oversell_violation}"
        for sym, sold in total_live_sold.items():
            assert sold <= total_system_bought.get(sym, 0), f"seed={seed} {sym}: sold {sold} > bought {total_system_bought.get(sym, 0)}"
        # Unsent sell invariant: if 2330 was sold by Paper and still held on Live (not human-paused), MUST have alerted!
        if any(o["side"] == "sell" and o["symbol"] == "2330" for o in orders) and holdings.get("2330", 0) > 0 and not human_paused_at_end:
            assert any(
                ev in {li.PASS_BLOCKED_ALERT, li.SELL_UNSENT_ALERT, li.SELL_BLOCKED_ALERT, li.SELL_DEFERRED_ALERT}
                for ev, _ in warned
            ), f"seed={seed} ({event_kind}): unsent sell with 0 alerts! warned={warned}"
        # Zero duplicate broker client tags.
        tags = [o["client_tag"] for o in broker_orders]
        assert len(tags) == len(set(tags)), f"seed={seed}: duplicate client_tag"
        # Zero non-terminal legs past trading day.
        non_term = q(
            "SELECT leg_id, status FROM broker_execution_legs WHERE status NOT IN ('FILLED','CANCELLED','REJECTED')"
        )
        assert non_term == [], f"seed={seed}: non-terminal legs left: {non_term}"
    finally:
        conn.close()


def test_cr_r4_f10_trial_randomized_scenarios_hold_all_invariants():
    """Run 1,000 fixed-seed randomized 3-day trial scenarios covering all 7 CR r4 trial events."""
    base_seed = 20261227
    for i in range(1000):
        _run_one_trial_random_scenario(base_seed + i)
