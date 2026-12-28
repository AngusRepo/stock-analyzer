"""CR r4 F1–F8 + SA 12/26 live_position_align CLI + 0010 index end-to-end tests.

All tests execute against real in-memory SQLite (migrations 0001..0010) sharing a single DB
between D1BrokerExecutionRepository, D1IntakeRepository, PersistentFinlabExecutionGateway,
run_finlab_live_submit, run_live_intake, align_ledger_with_broker, and tools/live/live_position_align.py.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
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
from services.broker_execution_contract import reduce_leg_state, sign_packet  # noqa: E402
from services.broker_execution_repository import D1BrokerExecutionRepository  # noqa: E402
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.live_position_alignment import (  # noqa: E402
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    list_broker_ledger_alignments,
)

TW = ZoneInfo("Asia/Taipei")
DAY1 = "2026-12-10"
DAY2 = "2026-12-11"
DAY3 = "2026-12-14"
MIGRATIONS = [
    "worker/domain-schemas/execution.sql",
]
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
        "maxDailyBuyOrders": 20,
        "maxDailySellOrders": 20,
        "maxPriceDeviationPct": 0.07,
    },
}
HMAC_SECRET = "cr-r4-test-secret"


def _tw(day: str, hhmm: str, sec: int = 0) -> datetime:
    h, m = map(int, hhmm.split(":"))
    y, mo, d = map(int, day.split("-"))
    return datetime(y, mo, d, h, m, sec, tzinfo=TW)


def _order(oid: int, side: str, shares: int, price: float, *, symbol: str = "2330", day: str = DAY1, hhmm: str = "10:00") -> dict[str, Any]:
    utc = _tw(day, hhmm).astimezone(timezone.utc)
    return {
        "id": oid,
        "symbol": symbol,
        "side": side,
        "shares": shares,
        "price": price,
        "created_at": utc.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _gw_env() -> dict[str, str]:
    return {
        "FINLAB_LIVE_SUBMIT_ENABLED": "1",
        "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "1",
        "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
        "LIVE_EXECUTION_HMAC_SECRET": HMAC_SECRET,
        "LIVE_EXECUTION_SHADOW_SCOPE": "live-r4",
        "LIVE_TRADING_APPROVAL_SCOPE": "live-r4",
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
        "SHIOAJI_ACCOUNT_ID": "ACC-R4",
    }


def _open_db(path: str = ":memory:") -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    for rel in MIGRATIONS:
        conn.executescript((ROOT / rel).read_text())
    return conn


class FakeShioajiWorld:
    """Full end-to-end harness wiring real run_live_intake + real run_finlab_live_submit +
    real PersistentFinlabExecutionGateway + real D1BrokerExecutionRepository + real D1IntakeRepository
    on a single SQLite DB, with controllable latency, transient failures, and broker fills."""

    def __init__(self, holdings: dict[str, int] | None = None, *, cash: float = 1_000_000.0, now: datetime | None = None) -> None:
        self.conn = _open_db()
        self.clock = {"now": now or _tw(DAY1, "10:00")}
        self.holdings: dict[str, int] = dict(holdings or {})
        self.cash = cash
        self.per_call_latency_ms = 0
        self.broker_orders: list[dict[str, Any]] = []
        self.broker_trades: list[Any] = []
        self.warned: list[tuple[str, dict[str, Any]]] = []
        self.control_closed_reason: str | None = None
        self.control_fail_on_submit_leg: int = 0
        self.leg_quote_fail_predicate: Any = None
        self.auto_fill_placed = False
        self.order_seq = 0

        def q(sql: str, params=None, timeout: float = 5.0):
            self._tick_latency()
            return [dict(r) for r in self.conn.execute(sql, params or []).fetchall()]

        def x(sql: str, params=None, timeout: float = 5.0):
            self._tick_latency()
            cur = self.conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            self.conn.commit()
            return {"ok": True, "results": rows}

        self.q = q
        self.x = x
        self.intake_repo = li.D1IntakeRepository(query=q, execute=x, now=lambda: self.clock["now"].astimezone(timezone.utc))
        self.gw_repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)
        self.env = _gw_env()

        world = self

        class _Control:
            def closed_reason(self) -> str | None:
                world._tick_latency()
                if world.control_fail_on_submit_leg > 0:
                    world.control_fail_on_submit_leg -= 1
                    return "live_submission_paused:live_submission_control_unavailable"
                return world.control_closed_reason

            def state(self, fast_fail: bool = False) -> dict[str, Any]:
                if world.control_closed_reason:
                    return {
                        "status": "live_submission_paused",
                        "reason": world.control_closed_reason,
                        "durable_pause": False,
                        "last_pause_at": "2026-12-01T00:00:00+00:00",
                    }
                return {
                    "status": "live_submission_open",
                    "reason": "open",
                    "durable_pause": False,
                    "last_pause_at": "2026-12-01T00:00:00+00:00",
                }

        self.control = _Control()
        self.gateway = PersistentFinlabExecutionGateway(
            self.gw_repo,
            env=self.env,
            submission_control=self.control,
            now=lambda: self.clock["now"].astimezone(timezone.utc),
            clock=lambda: self.clock["now"].astimezone(timezone.utc),
        )
        self.gateway._started = True
        self.gateway._connected = True
        self.gateway._account = NS(
            api=NS(
                stock_account=NS(account_id="ACC-R4"),
                update_status=lambda acct, timeout=2000: None,
                list_trades=lambda: list(self.broker_trades),
                list_positions=lambda acct, unit=None: [
                    NS(code=sym, quantity=qty) for sym, qty in self.holdings.items() if qty > 0
                ],
                trade_cache_health=lambda acct: NS(state="healthy"),
            ),
            get_cash=lambda: self.cash,
        )
        self.gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
        self.gateway._trade_cache_degraded = lambda: False

        def place_direct(*, symbol: str, side: str, quantity: int, price: float, odd_lot: bool, exchange: str, client_tag: str) -> str:
            self._tick_latency()
            self.order_seq += 1
            oid = f"BO-{self.order_seq}"
            shares = quantity if odd_lot else quantity * 1000
            self.broker_orders.append({
                "broker_order_id": oid,
                "symbol": symbol,
                "side": side,
                "shares": shares,
                "odd_lot": odd_lot,
                "price": price,
                "client_tag": client_tag,
                "trade_date": self.clock["now"].astimezone(TW).date().isoformat(),
            })
            order_lot = "IntradayOdd" if odd_lot else "Common"
            self.broker_trades.append(
                NS(
                    status=NS(id=oid, status="Submitted", deal_quantity=0, deals=[], modified_time=""),
                    order=NS(id=oid, order_lot=order_lot, custom_field=client_tag, ordno=f"ORD-{self.order_seq}", seqno=str(self.order_seq)),
                )
            )
            return oid

        self.gateway._place_direct = place_direct
        self.gateway.revalidate_broker_truth = self._revalidate_broker_truth

    def _tick_latency(self) -> None:
        if self.per_call_latency_ms > 0:
            self.clock["now"] = self.clock["now"] + timedelta(milliseconds=self.per_call_latency_ms)

    def _revalidate_broker_truth(self, *, symbol: str) -> dict[str, Any]:
        self._tick_latency()
        return {
            "status": "ready",
            "observed_at": self.clock["now"].astimezone(timezone.utc).isoformat(),
            "available_cash": self.cash,
            "position_shares": int(self.holdings.get(symbol, 0)),
            "account_match": True,
        }

    def _snapshot_revalidator(self, packet: dict[str, Any]) -> dict[str, Any]:
        self._tick_latency()
        if callable(self.leg_quote_fail_predicate):
            err = self.leg_quote_fail_predicate(packet)
            if err:
                if isinstance(err, Exception):
                    raise err
                return {"errors": [err]}
        return {"errors": []}

    def seed_system_buy(self, symbol: str, shares: int, *, filled: int | None = None, day: str = DAY1, status_override: str | None = None) -> tuple[str, str]:
        """Seed a real broker_execution_intents + broker_execution_legs row for a system buy."""
        f_qty = shares if filled is None else filled
        now_utc = _tw(day, "09:05").astimezone(timezone.utc)
        key = f"live-intake:paper_orders:seed-{symbol}-{self.order_seq + 1}"
        legs = li.tw_order_legs(shares)
        pkt = {
            "schema_version": "stockvision-live-execution-packet-v1",
            "idempotency_key": key,
            "trade_date": day,
            "generated_at": now_utc.isoformat(),
            "expires_at": (now_utc + timedelta(seconds=5)).isoformat(),
            "approval": {"approved_by": "Wei", "scope": "live-r4"},
            "intent": {
                "symbol": symbol,
                "side": "buy",
                "requestedShares": shares,
                "limitPrice": 100.0,
                "orderLegs": legs,
            },
        }
        res = self.gw_repo.reserve_intent(pkt)
        iid = res["intent_id"]
        first_leg_id = ""
        rem_fill = f_qty
        for leg in self.gw_repo.list_legs(iid):
            claimed = self.gw_repo.claim_leg(iid, leg["leg_key"])
            assert claimed is not None
            first_leg_id = first_leg_id or claimed["leg_id"]
            if status_override == "SUBMITTING":
                continue
            self.order_seq += 1
            oid = f"BO-SEED-{self.order_seq}"
            self.gw_repo.mark_submit_ack(claimed["leg_id"], oid, {"intent_id": iid})
            take = min(int(claimed["requested_shares"]), rem_fill)
            if take > 0:
                self.gw_repo.record_broker_event(
                    "DEAL_CALLBACK",
                    {
                        "broker_order_id": oid,
                        "client_tag": claimed["client_tag"],
                        "filled_shares": take,
                        "price": 100.0,
                        "exchange_sequence": f"seed-deal-{self.order_seq}",
                    },
                    source="test",
                )
                rem_fill -= take
            if status_override == "CANCELLED":
                self.gw_repo.record_broker_event(
                    "STATUS_RECONCILIATION",
                    {"broker_order_id": oid, "status": "Cancelled", "filled_shares": take, "exchange_sequence": f"seed-c-{self.order_seq}"},
                    source="test",
                )
        return iid, first_leg_id

    def fill_order(self, broker_order_id: str, fill_shares: int, price: float = 100.0, *, seq: str | None = None, event_id: str = "") -> None:
        """Apply a broker fill and update broker holdings accordingly."""
        order = next(o for o in self.broker_orders if o["broker_order_id"] == broker_order_id)
        sym = order["symbol"]
        if order["side"] == "buy":
            self.holdings[sym] = self.holdings.get(sym, 0) + fill_shares
            self.cash -= fill_shares * price
        else:
            self.holdings[sym] = max(0, self.holdings.get(sym, 0) - fill_shares)
            self.cash += fill_shares * price
        payload = {
            "broker_order_id": broker_order_id,
            "client_tag": order["client_tag"],
            "filled_shares": fill_shares,
            "price": price,
            "exchange_sequence": seq or f"seq-{broker_order_id}-{fill_shares}",
        }
        if event_id:
            payload["event_id"] = event_id
        self.gw_repo.record_broker_event("DEAL_CALLBACK", payload, source="shioaji_deal_callback")

    def run_pass(self, orders: list[dict[str, Any]], at: datetime) -> dict[str, Any]:
        self.clock["now"] = at
        world = self

        class _Market:
            def account(self, business_date: str):
                payload = {
                    "schema_version": "live-account-observation-v1",
                    "account_scope": "live:sinopac:" + "a" * 64,
                    "observed_at": at.astimezone(timezone.utc).isoformat(),
                    "bank_balance": world.cash,
                    "settlements": [],
                    "positions": [
                        {"symbol": sym, "shares": qty, "direction": "Buy"}
                        for sym, qty in sorted(world.holdings.items())
                        if qty > 0
                    ],
                }
                obs = {**payload, "sha256": li._sha(payload)}
                marks = {
                    sym: {"price": 100.0, "date": business_date, "source": "snapshot_last_trade"}
                    for sym, qty in world.holdings.items()
                    if qty > 0
                }
                return obs, marks

            def deferred_sell_price(self, symbol: str) -> float:
                return 100.0

            def signed_packet(self, intent: dict[str, Any], idempotency_key: str, trade_date: str):
                gen = world.clock["now"].astimezone(timezone.utc)
                legs = intent["orderLegs"]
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
                    for leg in legs
                }
                pkt = {
                    "schema_version": "stockvision-live-execution-packet-v1",
                    "idempotency_key": idempotency_key,
                    "trade_date": trade_date,
                    "generated_at": gen.isoformat(),
                    "expires_at": (gen + timedelta(seconds=5)).isoformat(),
                    "approval": {"approved_by": "Wei", "scope": "live-r4"},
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
                        "available_cash": world.cash,
                        "position_shares": world.holdings.get(intent["symbol"], 0),
                    },
                    "execution_quote_max_age_ms": {"book": 1500, "l5_board": 3000, "l5_odd_lot": 10_000},
                    "execution_snapshots": snaps,
                    "intent": intent,
                }
                return pkt, sign_packet(pkt, HMAC_SECRET)

        def relay(pkt: dict[str, Any], sig: str) -> dict[str, Any]:
            return run_finlab_live_submit(
                packet=pkt,
                signature=sig,
                allow_live_submit=True,
                env=world.env,
                repository=world.gw_repo,
                gateway=world.gateway,
                risk_loader=lambda: RISK,
                live_config_loader=lambda: LIVE_CFG,
                fees_loader=lambda: FEES,
                snapshot_revalidator=world._snapshot_revalidator,
                now=lambda: world.clock["now"].astimezone(timezone.utc),
            )

        def status_fn(key: str) -> dict[str, Any]:
            lc = world.gw_repo.intent_lifecycle(key)
            if lc is None:
                return {"status": "error", "reason": "execution_gateway_status_http_404", "detail": "execution intent not found"}
            return {"status": "ok", **lc}

        return li.run_live_intake(
            paper_orders=orders,
            live_config=LIVE_CFG,
            trading_day_confirmed=True,
            submission_state=lambda: world.control.state(fast_fail=True),
            market=_Market(),
            repository=world.intake_repo,
            relay=relay,
            status=status_fn,
            fees=FEES,
            risk_config=RISK,
            paper_portfolio_value=lambda _o: 1_000_000.0,
            now=at,
            clock=lambda: world.clock["now"].astimezone(timezone.utc),
            warn=lambda ev, d: world.warned.append((ev, dict(d))),
        )


# ---------------------------------------------------------------------------
# F1: Pre-reserve TTL, post-reserve expiry/read failure, 2-leg partial submit
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("latency_ms", [400, 800])
def test_cr_r4_f1_400ms_and_800ms_per_call_latency_submits_same_day_single_order(latency_ms: int):
    """F1: 400ms / 800ms per-call latency on pass 1 (causing post-reserve or pre-reserve expiry),
    then normal latency on pass 2 -> submits SAME DAY with strictly 1 broker order + alert."""
    w = FakeShioajiWorld(holdings={"2330": 500})
    w.seed_system_buy("2330", 500, filled=500)
    orders = [_order(1, "buy", 500, 100.0, hhmm="09:10"), _order(2, "sell", 500, 100.0, hhmm="10:00")]

    # Pass 1: high per-call latency causes packet expiry (pre-reserve or post-reserve).
    w.per_call_latency_ms = latency_ms
    w.run_pass(orders, _tw(DAY1, "10:01"))
    assert len(w.broker_orders) == 0
    assert any(e == li.SELL_PACKET_EXPIRED_ALERT for e, _ in w.warned), f"expected expiry alert, got {w.warned}"

    # Pass 2 (1 minute later, same day): latency recovers -> submits SAME DAY!
    w.per_call_latency_ms = 0
    w.run_pass(orders, _tw(DAY1, "10:02"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert len(sells) == 1 and sells[0]["shares"] == 500
    assert sells[0]["trade_date"] == DAY1


def test_cr_r4_f1_post_reserve_control_unavailable_retries_same_day_new_key():
    """F1: post-reserve live_submission_control_unavailable at submit_leg -> all legs REJECTED ->
    retries SAME DAY with a brand-new idempotency key + alert, strictly 1 broker order."""
    w = FakeShioajiWorld(holdings={"2330": 500})
    w.seed_system_buy("2330", 500, filled=500)
    orders = [_order(1, "buy", 500, 100.0, hhmm="09:10"), _order(2, "sell", 500, 100.0, hhmm="10:00")]

    # Pre-reserve assert_live_submission_allowed passes (call 1), then submit_leg fails (call 2).
    call_count = {"n": 0}
    orig_closed = w.control.closed_reason

    def flaky_closed() -> str | None:
        call_count["n"] += 1
        if call_count["n"] == 2:
            return "live_submission_paused:live_submission_control_unavailable"
        return orig_closed()

    w.control.closed_reason = flaky_closed
    w.run_pass(orders, _tw(DAY1, "10:01"))
    assert len(w.broker_orders) == 0
    assert any(e == li.SELL_TRANSIENT_RETRY_ALERT for e, _ in w.warned)

    # Next minute (same day): retries with a NEW idempotency key and places exactly 1 order!
    w.run_pass(orders, _tw(DAY1, "10:02"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert len(sells) == 1 and sells[0]["shares"] == 500
    sell_intents = w.q("SELECT idempotency_key FROM broker_execution_intents WHERE side='sell' ORDER BY created_at")
    assert len(sell_intents) == 2
    assert sell_intents[0]["idempotency_key"] != sell_intents[1]["idempotency_key"]


def test_cr_r4_f1_post_reserve_leg_quote_timeout_retries_same_day_new_key():
    """F1: post-reserve per-leg quote timeout -> all legs REJECTED -> retries SAME DAY with new key."""
    w = FakeShioajiWorld(holdings={"2330": 500})
    w.seed_system_buy("2330", 500, filled=500)
    orders = [_order(1, "buy", 500, 100.0, hhmm="09:10"), _order(2, "sell", 500, 100.0, hhmm="10:00")]

    # First call is pre-reserve hub check (passes); second call is post-reserve leg check (times out).
    calls = {"n": 0}

    def fail_on_leg(pkt: dict[str, Any]):
        calls["n"] += 1
        if calls["n"] == 2:
            return TimeoutError("hub_timeout")
        return None

    w.leg_quote_fail_predicate = fail_on_leg
    w.run_pass(orders, _tw(DAY1, "10:01"))
    assert len(w.broker_orders) == 0
    assert any(e == li.SELL_TRANSIENT_RETRY_ALERT for e, _ in w.warned)

    w.leg_quote_fail_predicate = None
    w.run_pass(orders, _tw(DAY1, "10:02"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert len(sells) == 1 and sells[0]["shares"] == 500


def test_cr_r4_f1_two_leg_partial_submit_resubmits_remaining_odd_lot_same_day():
    """F1: 1300-share sell (1000 board_lot + 300 odd_lot): board_lot submits, odd_lot quote read fails ->
    emits alert naming remaining_shares=300, resubmits 300 SAME DAY, strictly 1 order per leg."""
    w = FakeShioajiWorld(holdings={"2330": 1300})
    w.seed_system_buy("2330", 1300, filled=1300)
    orders = [_order(1, "buy", 1300, 100.0, hhmm="09:10"), _order(2, "sell", 1300, 100.0, hhmm="10:00")]

    # Fail ONLY on the odd-lot leg's post-reserve revalidation during pass 1.
    failed_once = {"done": False}

    def fail_odd_leg(pkt: dict[str, Any]):
        legs = pkt.get("intent", {}).get("orderLegs") or []
        if len(legs) == 1 and legs[0].get("lotType") == "odd_lot" and not failed_once["done"]:
            failed_once["done"] = True
            return "authoritative_hub_request_failed:TimeoutError"
        return None

    w.leg_quote_fail_predicate = fail_odd_leg
    w.run_pass(orders, _tw(DAY1, "10:01"))
    assert len(w.broker_orders) == 1 and w.broker_orders[0]["shares"] == 1000 and not w.broker_orders[0]["odd_lot"]
    rem_alerts = [(e, d) for e, d in w.warned if e == li.SELL_PARTIAL_REMAINDER_ALERT]
    assert len(rem_alerts) == 1 and rem_alerts[0][1]["remaining_shares"] == 300

    # Pass 2 (1 minute later, same day): submits remaining 300 odd-lot shares!
    w.run_pass(orders, _tw(DAY1, "10:02"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert [(s["shares"], s["odd_lot"]) for s in sells] == [(1000, False), (300, True)]
    assert sum(s["shares"] for s in sells) == 1300


# ---------------------------------------------------------------------------
# F2: Terminal CANCELLED / REJECTED legs never revert to open
# ---------------------------------------------------------------------------


def test_cr_r4_f2_cancelled_and_rejected_stay_terminal_across_reconciles_and_late_fills():
    """F2: CANCELLED & REJECTED reconciled twice + late partial fill stay terminal; only full fill -> FILLED."""
    assert reduce_leg_state("CANCELLED", "STATUS_RECONCILIATION", broker_status="Submitted", filled_shares=0, requested=500) == "CANCELLED"
    assert reduce_leg_state("CANCELLED", "STATUS_RECONCILIATION", broker_status="PartFilled", filled_shares=200, requested=500) == "CANCELLED"
    assert reduce_leg_state("CANCELLED", "DEAL_CALLBACK", filled_shares=200, requested=500) == "CANCELLED"
    assert reduce_leg_state("CANCELLED", "DEAL_CALLBACK", filled_shares=500, requested=500) == "FILLED"
    assert reduce_leg_state("REJECTED", "STATUS_RECONCILIATION", broker_status="Submitted", filled_shares=0, requested=500) == "REJECTED"
    assert reduce_leg_state("REJECTED", "DEAL_CALLBACK", filled_shares=100, requested=500) == "REJECTED"
    assert reduce_leg_state("REJECTED", "DEAL_CALLBACK", filled_shares=500, requested=500) == "FILLED"

    w = FakeShioajiWorld(holdings={"2330": 500})
    w.seed_system_buy("2330", 500, filled=500)
    orders = [_order(1, "buy", 500, 100.0, hhmm="09:10"), _order(2, "sell", 500, 100.0, hhmm="10:00")]
    w.run_pass(orders, _tw(DAY1, "10:01"))
    sell_oid = w.broker_orders[0]["broker_order_id"]

    # EOD finalizes unfilled sell to CANCELLED.
    w.gateway.reconcile_unclosed_legs_after_close(trade_date=DAY1)
    leg = w.q("SELECT * FROM broker_execution_legs WHERE broker_order_id=?", [sell_oid])[0]
    assert leg["status"] == "CANCELLED"

    # Subsequent broker reconciles STILL show status="Submitted" and empty modified_time -> MUST stay CANCELLED!
    w.gateway.reconcile_once()
    w.gateway.reconcile_once()
    leg = w.q("SELECT * FROM broker_execution_legs WHERE broker_order_id=?", [sell_oid])[0]
    assert leg["status"] == "CANCELLED"

    # Suggestion 3: unchanged empty modified_time reconcile did not bloat duplicate rows.
    rec_rows = w.q("SELECT COUNT(*) AS n FROM broker_execution_events WHERE broker_order_id=? AND source='shioaji_update_status'", [sell_oid])
    assert rec_rows[0]["n"] == 1

    # Late partial fill updates filled_shares & average_fill_price, but status STAYS CANCELLED!
    w.gw_repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": sell_oid, "filled_shares": 200, "price": 102.5, "exchange_sequence": "late-1"},
        source="shioaji_deal_callback",
    )
    leg = w.q("SELECT * FROM broker_execution_legs WHERE broker_order_id=?", [sell_oid])[0]
    assert leg["status"] == "CANCELLED" and leg["filled_shares"] == 200 and leg["average_fill_price"] == pytest.approx(102.5)


# ---------------------------------------------------------------------------
# F3: Prior-day unclosed legs, gateway startup autostart, overfilled alignment
# ---------------------------------------------------------------------------


def test_cr_r4_f3_three_scenarios_next_day_sell_succeeds_and_alignment_restores_buys():
    """F3: (1) gateway offline 13:35-midnight; (2) gateway crashed at SUBMITTING absent at broker;
    (3) overfilled leg -> next-day sells succeed AND alignment restores can_resume_buys=True."""
    # Scenario 1: gateway offline 13:35-midnight (missed Day 1 EOD reconcile on unfilled sell 200).
    w1 = FakeShioajiWorld(holdings={"2330": 500})
    w1.seed_system_buy("2330", 500, filled=500, day=DAY1)
    orders1 = [_order(1, "buy", 500, 100.0, day=DAY1, hhmm="09:10"), _order(2, "sell", 200, 100.0, day=DAY1, hhmm="10:00")]
    w1.run_pass(orders1, _tw(DAY1, "10:01"))
    # No EOD reconcile ran on DAY1! On DAY2, Paper flattens remaining 300 (which represents 100% of broker 500).
    orders1_d2 = orders1 + [
        _order(3, "sell", 300, 100.0, day=DAY2, hhmm="09:10"),
        _order(4, "buy", 100, 100.0, symbol="2317", day=DAY2, hhmm="09:10"),
    ]
    w1.run_pass(orders1_d2, _tw(DAY2, "09:11"))
    d2_sells = [o for o in w1.broker_orders if o["side"] == "sell" and o["trade_date"] == DAY2]
    assert len(d2_sells) == 1 and d2_sells[0]["shares"] == 500, "prior-day ROD sell MUST NOT lock Day 2 sell!"
    assert not any(o["side"] == "buy" and o["symbol"] == "2317" for o in w1.broker_orders), "buys blocked while prior-day leg open"
    assert any(e == li.PRIOR_DAY_UNRECONCILED_ALERT for e, _ in w1.warned)

    # Pre-market / Day 2 EOD reconcile processes prior-day unclosed legs too!
    eod_d2 = w1.gateway.reconcile_unclosed_legs_after_close(trade_date=DAY2, include_today=False)
    assert len(eod_d2["finalized_legs"]) == 1 and eod_d2["finalized_legs"][0]["trade_date"] == DAY1
    assert w1.gw_repo.unreconciled_prior_day_legs(DAY2) == []

    # Scenario 2: gateway crashed at SUBMITTING on DAY1, broker list_trades succeeds without containing order.
    w2 = FakeShioajiWorld(holdings={"2330": 500})
    w2.seed_system_buy("2330", 500, filled=500, day=DAY1)
    # Seed a crashed SUBMITTING sell leg on DAY1 (not in w2.broker_trades!).
    now_d1 = _tw(DAY1, "10:00").astimezone(timezone.utc)
    crash_pkt = {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": "live-intake:paper_orders:crash-sell",
        "trade_date": DAY1,
        "generated_at": now_d1.isoformat(),
        "expires_at": (now_d1 + timedelta(seconds=5)).isoformat(),
        "approval": {"approved_by": "Wei", "scope": "live-r4"},
        "intent": {"symbol": "2330", "side": "sell", "requestedShares": 500, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(500)},
    }
    res2 = w2.gw_repo.reserve_intent(crash_pkt)
    w2.gw_repo.claim_leg(res2["intent_id"], "0:odd_lot")
    # Day 2 pre-market reconcile sees past trading day + broker list succeeded without this order -> finalizes!
    eod2 = w2.gateway.reconcile_unclosed_legs_after_close(trade_date=DAY2, include_today=False)
    assert len(eod2["finalized_legs"]) == 1
    assert eod2["finalized_legs"][0]["status"] == "CANCELLED"
    assert eod2["finalized_legs"][0]["resolution_reason"] == "past_trading_day_absent_at_broker_order_list"
    assert w2.gw_repo.unreconciled_prior_day_legs(DAY2) == []

    # Scenario 3: overfilled leg (filled > requested) + prior-day unclosed leg -> align_ledger_with_broker unlocks buys!
    w3 = FakeShioajiWorld(holdings={"2330": 500})
    _, leg_id = w3.seed_system_buy("2330", 500, filled=500, day=DAY1)
    # Corrupt filled_shares to 600 (> requested 500) to simulate overfilled leg.
    w3.x("UPDATE broker_execution_legs SET filled_shares=600 WHERE leg_id=?", [leg_id])
    # Also add a prior-day SUBMITTING leg.
    res3 = w3.gw_repo.reserve_intent(crash_pkt)
    w3.gw_repo.claim_leg(res3["intent_id"], "0:odd_lot")

    before = check_broker_ledger_alignment(w3.q, {"2330": 500}, today=DAY2)
    assert before["can_resume_buys"] is False
    assert "2330" in before["untrustworthy_symbols"]
    assert len(before["unreconciled_prior_day_legs"]) == 1

    aligned = align_ledger_with_broker(
        w3.q, w3.x, {"2330": 500},
        actor="m1-c",
        reason="resolve prior-day submitting and overfilled buy leg",
        today=DAY2,
    )
    assert aligned["status"] == "aligned"
    assert aligned["after"]["can_resume_buys"] is True
    assert len(aligned["resolved_prior_day_legs"]) == 1
    assert len(aligned["resolved_overfilled_legs"]) == 1


def test_cr_r4_f3_gateway_lifespan_autostarts_without_waiting_for_first_http_request(monkeypatch):
    """F3: gateway startup MUST log in & start background reconcile automatically in lifespan."""
    import execution_gateway_app as app_mod

    started = {"calls": 0}
    closed = {"calls": 0}
    for k, v in _gw_env().items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(app_mod.gateway, "ensure_started", lambda: started.__setitem__("calls", started["calls"] + 1))
    monkeypatch.setattr(app_mod.gateway, "close", lambda: closed.__setitem__("calls", closed["calls"] + 1))

    async def _run_lifespan():
        async with app_mod.lifespan(app_mod.app):
            assert started["calls"] == 1
        assert closed["calls"] == 1

    asyncio.run(_run_lifespan())


# ---------------------------------------------------------------------------
# F4: In-flight buy + immediate Paper sell
# ---------------------------------------------------------------------------


def test_cr_r4_f4_paper_exits_before_buy_fills_sells_all_once_filled():
    """F4 case 1: buy 500 in-flight (0 filled), Paper exits 500 -> NOT marked SKIPPED;
    once buy fills 500 -> sell executes all 500!"""
    w = FakeShioajiWorld(holdings={})
    orders = [_order(1, "buy", 500, 100.0, hhmm="10:00")]
    w.run_pass(orders, _tw(DAY1, "10:01"))
    assert len(w.broker_orders) == 1 and w.broker_orders[0]["side"] == "buy"
    buy_oid = w.broker_orders[0]["broker_order_id"]

    # 10:30: Paper exits ALL 500 while buy is still unfilled (broker_held == 0)!
    orders.append(_order(2, "sell", 500, 100.0, hhmm="10:30"))
    w.run_pass(orders, _tw(DAY1, "10:30"))
    assert w.intake_repo.get("paper_orders:2") is None, "sell MUST NOT be marked terminal SKIPPED while buy is open!"

    # 10:35: Buy fills 500 -> next pass sells all 500!
    w.fill_order(buy_oid, 500, 100.0, seq="buy-fill-1")
    w.run_pass(orders, _tw(DAY1, "10:36"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert sum(s["shares"] for s in sells) == 500


def test_cr_r4_f4_paper_exits_after_partial_buy_fill_sells_all_filled_shares():
    """F4 case 2: buy 500 partially fills 200 -> Paper exits -> sells 200 now;
    later remaining 300 fills -> sells remaining 300 same day -> total sold 500!"""
    w = FakeShioajiWorld(holdings={})
    orders = [_order(1, "buy", 500, 100.0, hhmm="10:00")]
    w.run_pass(orders, _tw(DAY1, "10:01"))
    buy_oid = w.broker_orders[0]["broker_order_id"]

    # Partial buy fill of 200 (300 still open).
    w.fill_order(buy_oid, 200, 100.0, seq="buy-part-1")
    orders.append(_order(2, "sell", 500, 100.0, hhmm="10:30"))
    w.run_pass(orders, _tw(DAY1, "10:30"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert sum(s["shares"] for s in sells) == 200
    w.fill_order(sells[0]["broker_order_id"], 200, 100.0, seq="sell-part-1")

    # Remaining 300 of buy fills at 10:35 -> 10:36 pass sells remaining 300!
    w.fill_order(buy_oid, 300, 100.0, seq="buy-part-2")
    w.run_pass(orders, _tw(DAY1, "10:36"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert sum(s["shares"] for s in sells) == 500


# ---------------------------------------------------------------------------
# F5: 2nd same-day sell does NOT double-deduct already-filled 1st sell
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "first_sell,first_fill,second_paper_sell,expected_second_live",
    [
        (200, 200, 300, 300),  # 500 held, sell 200 filled -> sell 300 sends 300
        (300, 300, 200, 200),  # 500 held, sell 300 filled -> sell 200 sends 200
        (200, 100, 300, 300),  # 500 held, sell 200 half-filled (100 filled, 100 open) -> flatten sells 300 (broker 400 - open 100)
    ],
)
def test_cr_r4_f5_second_same_day_sell_deducts_only_unfilled_shares(
    first_sell: int, first_fill: int, second_paper_sell: int, expected_second_live: int
):
    w = FakeShioajiWorld(holdings={"2330": 500})
    w.seed_system_buy("2330", 500, filled=500)
    orders = [
        _order(1, "buy", 500, 100.0, hhmm="09:10"),
        _order(2, "sell", first_sell, 100.0, hhmm="10:00"),
    ]
    w.run_pass(orders, _tw(DAY1, "10:01"))
    first_oid = w.broker_orders[0]["broker_order_id"]
    assert w.broker_orders[0]["shares"] == first_sell

    # Fill first_fill shares on sell #1.
    w.fill_order(first_oid, first_fill, 100.0, seq="s1-fill")

    # 2nd same-day sell (Paper flattens remaining shares).
    orders.append(_order(3, "sell", second_paper_sell, 100.0, hhmm="10:15"))
    w.run_pass(orders, _tw(DAY1, "10:16"))
    sells = [o for o in w.broker_orders if o["side"] == "sell"]
    assert len(sells) == 2
    assert sells[1]["shares"] == expected_second_live


# ---------------------------------------------------------------------------
# F6: Buy held during ledger mismatch skipped after Paper already sold
# ---------------------------------------------------------------------------


def test_cr_r4_f6_held_buy_skipped_after_alignment_when_paper_already_sold():
    """F6: 09:30 Paper buy held on mismatch -> 11:00 Paper sell -> 11:02 aligned -> buy sends 0 shares!"""
    # Create an initial mismatch on another symbol (2317: broker has 100, ledger has 0) so buys are blocked.
    w = FakeShioajiWorld(holdings={"2317": 100})
    orders = [_order(1, "buy", 530, 100.0, symbol="2330", hhmm="09:30")]
    w.run_pass(orders, _tw(DAY1, "09:31"))
    assert w.intake_repo.get("paper_orders:1")["status"] == "RECEIVED"
    assert len(w.broker_orders) == 0

    # 11:00 Paper sells 2330 (Live records SKIPPED: system_never_bought_symbol).
    orders.append(_order(2, "sell", 530, 101.0, symbol="2330", hhmm="11:00"))
    w.run_pass(orders, _tw(DAY1, "11:00"))

    # 11:02 Ledger is aligned (2317 adopted/cleared).
    align_ledger_with_broker(
        w.q, w.x, {"2317": 100}, actor="m1-c", reason="align 2317",
        allow_adopt_unbought=True, today=DAY1,
    )
    w.run_pass(orders, _tw(DAY1, "11:02"))
    assert len(w.broker_orders) == 0, "stale buy MUST send 0 shares once Paper has already sold!"
    assert w.intake_repo.get("paper_orders:1")["status"] == "SKIPPED"


# ---------------------------------------------------------------------------
# F7: Duplicate fill event after failed leg update still recomputes leg
# ---------------------------------------------------------------------------


def test_cr_r4_f7_duplicate_fill_event_recomputes_leg_after_prior_leg_update_failure():
    conn = _open_db()
    fail_leg_update = {"remaining": 0}

    def q(sql: str, params=None, timeout: float = 5.0):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql: str, params=None, timeout: float = 5.0):
        if "UPDATE broker_execution_legs SET status=" in sql and fail_leg_update["remaining"] > 0:
            fail_leg_update["remaining"] -= 1
            raise RuntimeError("injected_d1_leg_update_failure")
        cur = conn.execute(sql, params or [])
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"ok": True, "results": rows}

    repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)
    now_utc = _tw(DAY1, "10:00").astimezone(timezone.utc)
    pkt = {
        "idempotency_key": "live-intake:paper_orders:f7",
        "trade_date": DAY1,
        "generated_at": now_utc.isoformat(),
        "expires_at": (now_utc + timedelta(seconds=5)).isoformat(),
        "approval": {"scope": "live-r4"},
        "intent": {"symbol": "2330", "side": "buy", "requestedShares": 500, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(500)},
    }
    res = repo.reserve_intent(pkt)
    leg = repo.claim_leg(res["intent_id"], "0:odd_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "BO-F7", {"intent_id": res["intent_id"]})

    fail_leg_update["remaining"] = 1
    fill = {"broker_order_id": "BO-F7", "filled_shares": 500, "price": 100.0, "exchange_sequence": "ex-f7-1"}
    with pytest.raises(RuntimeError, match="injected_d1_leg_update_failure"):
        repo.record_broker_event("DEAL_CALLBACK", fill, source="shioaji_deal_callback")

    # Event is persisted, leg is still 0.
    assert repo.list_legs(res["intent_id"])[0]["filled_shares"] == 0

    # Retry sees duplicate event, MUST STILL recompute leg cleanly to 500!
    ret = repo.record_broker_event("DEAL_CALLBACK", fill, source="shioaji_deal_callback")
    assert ret["duplicate"] is True
    updated = repo.list_legs(res["intent_id"])[0]
    assert updated["filled_shares"] == 500 and updated["status"] == "FILLED"


# ---------------------------------------------------------------------------
# F8: Fill dedup by (broker_order_id, exchange_seqno) independent of event_id
# ---------------------------------------------------------------------------


def test_cr_r4_f8_fill_dedup_ignores_missing_event_id_when_exchange_seqno_matches():
    conn = _open_db()

    def q(sql: str, params=None, timeout: float = 5.0):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql: str, params=None, timeout: float = 5.0):
        cur = conn.execute(sql, params or [])
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"ok": True, "results": rows}

    repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)
    now_utc = _tw(DAY1, "10:00").astimezone(timezone.utc)
    pkt = {
        "idempotency_key": "live-intake:paper_orders:f8",
        "trade_date": DAY1,
        "generated_at": now_utc.isoformat(),
        "expires_at": (now_utc + timedelta(seconds=5)).isoformat(),
        "approval": {"scope": "live-r4"},
        "intent": {"symbol": "2330", "side": "sell", "requestedShares": 499, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(499)},
    }
    res = repo.reserve_intent(pkt)
    leg = repo.claim_leg(res["intent_id"], "0:odd_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "BO-F8", {"intent_id": res["intent_id"]})

    # Same 250-share fill arrives once WITH event_id and once with EMPTY event_id!
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "BO-F8", "event_id": "shioaji-ev-123", "filled_shares": 250, "price": 101.0, "exchange_sequence": "EX-999"},
        source="shioaji_deal_callback",
    )
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "BO-F8", "event_id": "", "filled_shares": 250, "price": 101.0, "exchange_sequence": "EX-999"},
        source="shioaji_deal_callback",
    )
    stored = repo.list_legs(res["intent_id"])[0]
    assert stored["filled_shares"] == 250
    assert stored["status"] == "PARTIALLY_FILLED"
    assert repo.open_sell_shares(DAY1, "2330") == 249


# ---------------------------------------------------------------------------
# SA 12/26 Addition #1: tools/live/live_position_align.py CLI
# ---------------------------------------------------------------------------


def _load_align_cli():
    spec = importlib.util.spec_from_file_location("live_position_align_cli", ROOT / "tools/live/live_position_align.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_sa_live_position_align_cli_manual_sell_dividend_cap_reduction_and_guards(tmp_path: Path):
    cli = _load_align_cli()
    db_path = tmp_path / "exec.sqlite"
    conn = _open_db(str(db_path))

    def q(sql, params=None, timeout=5.0):
        return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql, params=None, timeout=5.0):
        cur = conn.execute(sql, params or [])
        rows = [dict(r) for r in cur.fetchall()] if cur.description else []
        conn.commit()
        return {"ok": True, "results": rows}

    # Seed 500 shares of 2330 bought by system.
    repo = D1BrokerExecutionRepository(query_fn=q, execute_fn=x)
    now_utc = _tw(DAY1, "09:10").astimezone(timezone.utc)
    pkt = {
        "idempotency_key": "live-intake:paper_orders:seed-cli",
        "trade_date": DAY1,
        "generated_at": now_utc.isoformat(),
        "expires_at": (now_utc + timedelta(seconds=5)).isoformat(),
        "approval": {"scope": "live-r4"},
        "intent": {"symbol": "2330", "side": "buy", "requestedShares": 500, "limitPrice": 100.0, "orderLegs": li.tw_order_legs(500)},
    }
    res = repo.reserve_intent(pkt)
    leg = repo.claim_leg(res["intent_id"], "0:odd_lot")
    assert leg is not None
    repo.mark_submit_ack(leg["leg_id"], "BO-CLI-1", {"intent_id": res["intent_id"]})
    repo.record_broker_event(
        "DEAL_CALLBACK",
        {"broker_order_id": "BO-CLI-1", "filled_shares": 500, "price": 100.0, "exchange_sequence": "cli-fill-1"},
        source="test",
    )

    sha_sell = "1" * 64
    sha_div = "2" * 64
    sha_cap = "3" * 64

    # 1. manual_sell WITHOUT --net-proceeds-twd -> REFUSED (exit 2, zero writes).
    code, out = cli.run_cli([
        "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-200",
        "--broker-shares", "300", "--wei-approval-text", "Wei: approve manual sell 200",
        "--evidence-sha256", sha_sell, "--business-date", DAY1, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 2 and out["reason"] == "alignment_manual_sell_net_proceeds_required" and out["applied"] is False

    # 2. Off-by-1 share (+1 and -1) -> REFUSED on dry-run AND apply!
    for bad_delta in ("-199", "-201"):
        code, out = cli.run_cli([
            "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", bad_delta,
            "--broker-shares", "300", "--net-proceeds-twd", "20500",
            "--wei-approval-text", "Wei: approve manual sell 200",
            "--evidence-sha256", sha_sell, "--business-date", DAY1, "--sqlite-path", str(db_path), "--apply",
        ])
        assert code == 1 and out["reason"] == "alignment_share_diff_mismatch" and out["applied"] is False

    # 3. Default dry-run -> exit 0, ZERO writes!
    code, out = cli.run_cli([
        "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-200",
        "--broker-shares", "300", "--net-proceeds-twd", "20500",
        "--wei-approval-text", "Wei: approve manual sell 200",
        "--evidence-sha256", sha_sell, "--business-date", DAY1, "--sqlite-path", str(db_path),
    ])
    assert code == 0 and out["mode"] == "dry_run" and out["applied"] is False
    assert list_broker_ledger_alignments(q) == []

    # 4. --apply manual_sell -> writes once with net_proceeds_twd & alignment_kind!
    code, out = cli.run_cli([
        "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-200",
        "--broker-shares", "300", "--net-proceeds-twd", "20500",
        "--wei-approval-text", "Wei: approve manual sell 200",
        "--evidence-sha256", sha_sell, "--business-date", DAY1, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 0 and out["applied"] is True and out["can_resume_buys"] is True
    assert out["alignment_kind"] == "manual_sell" and out["net_proceeds_twd"] == 20500.0
    assert len(list_broker_ledger_alignments(q)) == 1

    # 5. Idempotent replay with SAME evidence_sha256 (even with different --request-id!) -> writes ONLY ONCE!
    code, out = cli.run_cli([
        "--kind", "manual_sell", "--symbol", "2330", "--expected-delta-shares", "-200",
        "--broker-shares", "300", "--net-proceeds-twd", "20500", "--request-id", "different-req-id",
        "--wei-approval-text", "Wei: approve manual sell 200",
        "--evidence-sha256", sha_sell, "--business-date", DAY1, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 0 and out["idempotent_replay"] is True and out["applied"] is False
    assert len(list_broker_ledger_alignments(q)) == 1

    # 6. stock_dividend (+100 -> 300 -> 400): off-by-1 rejected, exact +100 succeeds!
    code, out = cli.run_cli([
        "--kind", "stock_dividend", "--symbol", "2330", "--expected-delta-shares", "99",
        "--broker-shares", "400", "--wei-approval-text", "Wei: stock dividend +100",
        "--evidence-sha256", sha_div, "--business-date", DAY2, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 1 and out["reason"] == "alignment_share_diff_mismatch"

    code, out = cli.run_cli([
        "--kind", "stock_dividend", "--symbol", "2330", "--expected-delta-shares", "100",
        "--broker-shares", "400", "--wei-approval-text", "Wei: stock dividend +100",
        "--evidence-sha256", sha_div, "--business-date", DAY2, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 0 and out["applied"] is True and out["alignment_kind"] == "stock_dividend"
    assert check_broker_ledger_alignment(q, {"2330": 400}, today=DAY2)["aligned"] is True

    # 7. capital_reduction (-150 -> 400 -> 250): off-by-1 rejected, exact -150 succeeds!
    code, out = cli.run_cli([
        "--kind", "capital_reduction", "--symbol", "2330", "--expected-delta-shares", "-151",
        "--broker-shares", "250", "--wei-approval-text", "Wei: capital reduction -150",
        "--evidence-sha256", sha_cap, "--business-date", DAY3, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 1 and out["reason"] == "alignment_share_diff_mismatch"

    code, out = cli.run_cli([
        "--kind", "capital_reduction", "--symbol", "2330", "--expected-delta-shares", "-150",
        "--broker-shares", "250", "--wei-approval-text", "Wei: capital reduction -150",
        "--evidence-sha256", sha_cap, "--business-date", DAY3, "--sqlite-path", str(db_path), "--apply",
    ])
    assert code == 0 and out["applied"] is True and out["alignment_kind"] == "capital_reduction"
    assert check_broker_ledger_alignment(q, {"2330": 250}, today=DAY3)["aligned"] is True

    # Verify stored payload contract for PR #916 F1 cash reconciliation.
    records = list_broker_ledger_alignments(q)
    assert len(records) == 3
    manual_rec = next(r for r in records if r.get("alignment_kind") == "manual_sell")
    assert manual_rec["net_proceeds_twd"] == 20500.0
    assert manual_rec["adjustments"][0]["delta_shares"] == -200
    assert manual_rec["adjustments"][0]["net_proceeds_twd"] == 20500.0
    conn.close()


# ---------------------------------------------------------------------------
# SA 12/26 Addition #2 + CR r4 Suggestion 2: EXPLAIN QUERY PLAN uses indexes
# ---------------------------------------------------------------------------


def test_sa_0010_and_event_queries_use_indexes_no_full_table_scan():
    conn = _open_db()

    plan1 = "\n".join(
        r["detail"]
        for r in conn.execute(
            """EXPLAIN QUERY PLAN
               SELECT l.leg_id, i.symbol, i.side
               FROM broker_execution_legs l
               JOIN broker_execution_intents i ON i.intent_id = l.intent_id
               WHERE i.symbol = ?""",
            ["2330"],
        ).fetchall()
    )
    assert "idx_broker_execution_intents_symbol_side" in plan1
    assert "SCAN i" not in plan1

    plan2 = "\n".join(
        r["detail"]
        for r in conn.execute(
            """EXPLAIN QUERY PLAN
               SELECT * FROM broker_execution_events WHERE leg_id = ?
               UNION
               SELECT * FROM broker_execution_events WHERE broker_order_id = ?
               UNION
               SELECT * FROM broker_execution_events WHERE client_tag = ?""",
            ["leg-1", "BO-1", "TAG123"],
        ).fetchall()
    )
    assert "SCAN broker_execution_events" not in plan2

    plan3 = "\n".join(
        r["detail"]
        for r in conn.execute(
            """EXPLAIN QUERY PLAN
               SELECT event_id, event_time, payload_json
               FROM broker_execution_events
               WHERE broker_order_id IS NULL AND leg_id IS NULL
                 AND event_type = ? AND source = ? AND event_status = ?""",
            ["RECOVERY", "broker_holdings_alignment", "aligned"],
        ).fetchall()
    )
    assert "idx_broker_events_unmatched" in plan3
    assert "SCAN broker_execution_events" not in plan3
    conn.close()


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
