"""CR r3 end-to-end tests: REAL D1BrokerExecutionRepository + REAL D1IntakeRepository
sharing ONE SQLite DB, covering:
- F1 + PR #916 R1 (idempotent fill recompute, volume-weighted average_fill_price, overfill cap & untrustworthy flag)
- F2 (gateway EOD close reconcile, expired RESERVED release, prior-day unreconciled alert, shared ledger function)
- F3 (open buy intent / late fill callback stop-loss proceeds + alerts + blocks buys; _event_loop retry + reconcile recovery)
- F4 (transient pre-reserve unreadable blocks retry same day, not next trading day)
- F5 (unified EOD sweep, DEFERRED sell alerts, immediate early-return alerts, manual pause silence)
- Wei 12/26 AQ dedicated-account rules & shared broker-holdings alignment (PR #917 / #916 reusable)
- Card #162 11:42 TW 5s packet latency optimization & sign_to_submit_ms
"""

from __future__ import annotations

import json
import threading
import time
from datetime import timedelta
from types import SimpleNamespace as NS

import pytest

from services import live_intake as li
from services import live_intake_runner as runner
from services.broker_execution_contract import sign_packet
from services.broker_execution_repository import (
    D1BrokerExecutionRepository,
    recompute_leg_fills_from_events,
)
from services.execution_gateway_live_relay import relay_execution_live_submit
from services.execution_submission_control import (
    COLUMNS,
    GENESIS_SHA256,
    D1SubmissionControl,
    row_sha256,
)
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
from services.live_position_alignment import (
    ALIGNMENT_SCHEMA_VERSION,
    align_ledger_with_broker,
    check_broker_ledger_alignment,
    compute_system_position_ledger,
)
from test_live_intake import (
    DAY,
    FEES,
    NEXT,
    NOT_FOUND_404,
    OPEN,
    PAUSED,
    RISK,
    UTC,
    FakeBroker,
    _config,
    _order,
    _repo,
    _tw,
)

D0 = "2026-12-09"
D3 = "2026-12-14"
D4 = "2026-12-15"
BUY_500 = _order(1, "buy", 500, 100.0, day=D0)


class SharedExecutionWorld:
    """One SQLite execution DB shared by REAL D1IntakeRepository AND REAL D1BrokerExecutionRepository."""

    def __init__(self, holdings: dict[str, int] | None = None, *, bid: float | None = 99.5, ttl: int = 5):
        self.repo, self.conn = _repo()

        def q(sql, params=None, timeout=5.0):
            return [dict(r) for r in self.conn.execute(sql, params or []).fetchall()]

        def x(sql, params=None, timeout=5.0):
            cur = self.conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            self.conn.commit()
            return {"results": rows}

        self.q = q
        self.x = x
        self.gw_repo = D1BrokerExecutionRepository(q, x)
        self.broker = FakeBroker(holdings=dict(holdings or {}), bid=bid)
        self.calls: list[tuple[str, str, int]] = []
        self.mode = "ack"
        self.seq = 0
        self.warned: list[tuple[str, dict]] = []
        self.clock = _tw(D0, "10:01")
        self.ttl = ttl

        outer = self
        orig_signed = self.broker.signed_packet

        def signed_packet(intent, key, trade_date):
            packet, sig = orig_signed(intent, key, trade_date)
            packet["generated_at"] = outer.clock.astimezone(UTC).isoformat()
            packet["expires_at"] = (outer.clock + timedelta(seconds=outer.ttl)).astimezone(UTC).isoformat()
            return packet, sig

        self.broker.signed_packet = signed_packet

    def relay(self, packet, sig):
        ref = packet["idempotency_key"].replace("live-intake:", "")
        side = packet["intent"]["side"]
        shares = int(packet["intent"]["requestedShares"])
        self.calls.append((ref, side, shares))
        if self.mode == "timeout_before_gateway":
            raise TimeoutError("relay timeout")
        if self.mode == "expired_once":
            self.mode = "ack"
            return {
                "status": "blocked",
                "reason": "execution_packet_expired",
                "blocked_reasons": ["execution_packet_expired"],
                "submitted_orders": [],
                "intent_id": None,
                "blocked_before_reservation": True,
            }
        ex = packet["idempotency_key"]
        if side == "sell":
            ledger = self.gw_repo.system_position_ledger(
                packet["intent"]["symbol"], exclude_key=ex, today=packet["trade_date"], now=self.clock
            )
            if not ledger["has_system_buy"]:
                return {
                    "status": "blocked",
                    "reason": "system_ledger_no_buy_record_at_submit",
                    "blocked_reasons": ["system_ledger_no_buy_record_at_submit"],
                    "submitted_orders": [],
                    "intent_id": None,
                    "blocked_before_reservation": True,
                }
            broker_pos = self.broker.holdings.get(packet["intent"]["symbol"], 0)
            if broker_pos - int(ledger["open_sell_shares"]) < shares:
                return {
                    "status": "blocked",
                    "reason": "broker_position_insufficient_at_submit",
                    "blocked_reasons": ["broker_position_insufficient_at_submit"],
                    "submitted_orders": [],
                    "intent_id": None,
                    "blocked_before_reservation": True,
                }
        iid = self.gw_repo.reserve_intent(packet)["intent_id"]
        if self.mode == "crash_after_reserve":
            raise TimeoutError("gateway died after reserve")
        for leg in self.gw_repo.list_legs(iid):
            claimed = self.gw_repo.claim_leg(iid, leg["leg_key"])
            if self.mode == "crash_after_claim":
                raise TimeoutError("gateway died after claim")
            self.seq += 1
            self.gw_repo.mark_submit_ack(
                claimed["leg_id"],
                f"BO-{self.seq}",
                {"intent_id": iid, "sign_to_submit_ms": 12.5},
            )
        return {"status": "submitted", "submitted_orders": [], "sign_to_submit_ms": 12.5}

    def fill(self, order_num: int, qty: int, price: float, seq: str):
        return self.gw_repo.record_broker_event(
            "DEAL_CALLBACK",
            {
                "broker_order_id": f"BO-{order_num}",
                "filled_shares": qty,
                "quantity": qty,
                "price": price,
                "status": "deal",
                "exchange_sequence": seq,
            },
            source="shioaji_deal_callback",
        )

    def recon(self, order_num: int, total_qty: int, status: str, *, avg_price: float | None = None, seq: str | None = None):
        payload = {
            "broker_order_id": f"BO-{order_num}",
            "filled_shares": total_qty,
            "status": status,
            "exchange_sequence": seq or f"r-{order_num}-{total_qty}-{status}",
            "event_time": f"2026-12-10T05:35:{order_num:02d}+00:00",
        }
        if avg_price is not None:
            payload["average_fill_price"] = avg_price
        return self.gw_repo.record_broker_event("STATUS_RECONCILIATION", payload, source="shioaji_update_status")

    def status(self, key: str):
        lc = self.gw_repo.intent_lifecycle(key)
        return dict(NOT_FOUND_404) if lc is None else {"status": "ok", "legs": lc["legs"]}

    def run(self, orders, now, *, control=OPEN, **kw):
        self.clock = now
        args = dict(
            paper_orders=orders,
            live_config=_config(),
            trading_day_confirmed=True,
            submission_state=lambda: control,
            market=self.broker,
            repository=self.repo,
            relay=self.relay,
            status=self.status,
            fees=FEES,
            risk_config=RISK,
            paper_portfolio_value=lambda o: 1_000_000.0,
            now=now,
            clock=lambda: now,
            warn=lambda e, d: self.warned.append((e, dict(d))),
        )
        args.update(kw)
        return li.run_live_intake(**args)

    def buy_500_clean(self, *, filled: int = 500, broker_shares: int = 500):
        self.run([BUY_500], _tw(D0, "10:01"))
        if filled > 0:
            self.fill(1, filled, 100.0, "b-init")
        self.broker.holdings["2330"] = broker_shares


# ---------------------------------------------------------------------------
# F1 + PR #916 R1: idempotent fill recompute, weighted average price, overfill cap
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("order", ["deal_then_recon", "recon_then_deal"])
def test_f1_deal_and_reconcile_never_double_count_in_either_order(order):
    w = SharedExecutionWorld({})
    w.run([BUY_500], _tw(D0, "10:01"))
    steps = [
        lambda: w.fill(1, 300, 100.0, "b1"),
        lambda: w.recon(1, 300, "PartFilled", avg_price=100.0),
    ]
    for step in (steps if order == "deal_then_recon" else steps[::-1]):
        step()
    ledger = w.gw_repo.system_position_ledger("2330")
    assert ledger["filled_buy_shares"] == 300, "DEAL_CALLBACK + STATUS_RECONCILIATION must NEVER sum to 600"
    assert ledger["ledger_shares"] == 300
    assert ledger["ledger_untrustworthy"] is False


def test_f1_multi_price_weighted_average_fill_price_exact():
    """PR #916 R1: 100 @ 100.0 + 100 @ 100.5 -> exact weighted avg 100.25 (NEVER last price 100.5!)."""
    w = SharedExecutionWorld({})
    w.run([BUY_500], _tw(D0, "10:01"))
    w.fill(1, 100, 100.0, "seq-1")
    w.fill(1, 100, 100.5, "seq-2")
    leg = w.gw_repo.list_legs(w.gw_repo.find_intent("live-intake:paper_orders:1")["intent_id"])[0]
    assert leg["filled_shares"] == 200
    assert leg["average_fill_price"] == pytest.approx(100.25)

    # Unequal weights: add 200 @ 101.25 -> (100*100.0 + 100*100.5 + 200*101.25) / 400 = 100.75
    w.fill(1, 200, 101.25, "seq-3")
    leg2 = w.gw_repo.list_legs(w.gw_repo.find_intent("live-intake:paper_orders:1")["intent_id"])[0]
    assert leg2["filled_shares"] == 400
    assert leg2["average_fill_price"] == pytest.approx(100.75)

    # Duplicate event replay does NOT change filled_shares or average_fill_price.
    w.fill(1, 100, 100.5, "seq-2")
    leg3 = w.gw_repo.list_legs(w.gw_repo.find_intent("live-intake:paper_orders:1")["intent_id"])[0]
    assert leg3["filled_shares"] == 400
    assert leg3["average_fill_price"] == pytest.approx(100.75)


def test_f1_real_gateway_recovery_then_late_deal_callback_weighted_avg():
    w = SharedExecutionWorld({})
    w.run([BUY_500], _tw(D0, "10:01"))
    trade = NS(
        status=NS(
            id="BO-1",
            status="PartFilled",
            deal_quantity=300,
            deals=[NS(quantity=100, price=100.0), NS(quantity=200, price=101.5)],
            modified_time="2026-12-09T02:05:00+00:00",
        ),
        order=NS(id="BO-1", order_lot="IntradayOdd", custom_field="", ordno="A1", seqno="1"),
    )
    api = NS(stock_account=NS(), update_status=lambda *a, **k: None, list_trades=lambda: [trade])
    g = PersistentFinlabExecutionGateway(
        w.gw_repo, env={"X": "1"}, submission_control=NS(closed_reason=lambda: None)
    )
    g._account = NS(api=api)
    g._on_fill(
        NS(org_event={"trade_id": "BO-1", "order_lot": "IntradayOdd", "quantity": 100, "price": 100.0, "ts": 1, "exchange_seq": "E1"})
    )
    g.reconcile_once()
    while not g._events.empty():
        ev, pl, src = g._events.get_nowait()
        w.gw_repo.record_broker_event(ev, pl, source=src)
    leg = w.gw_repo.list_legs(w.gw_repo.find_intent("live-intake:paper_orders:1")["intent_id"])[0]
    assert leg["filled_shares"] == 300
    assert leg["average_fill_price"] == pytest.approx((100 * 100.0 + 200 * 101.5) / 300)


def test_f1_overfill_caps_trusted_shares_and_blocks_buys_with_alert():
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    # Inject a spurious second fill pushing raw filled_shares to 650 > requested 500.
    w.fill(1, 150, 100.0, "b-overfill")
    ledger = w.gw_repo.system_position_ledger("2330")
    assert ledger["filled_buy_shares"] == 500, "trusted filled_shares must be capped at requested_shares"
    assert ledger["ledger_untrustworthy"] is True
    assert ledger["overfilled_leg_count"] == 1

    # Intake blocks new buys + emits LEDGER_UNTRUSTWORTHY_ALERT!
    orders = [BUY_500, _order(2, "buy", 500, 100.0, symbol="2317")]
    out = w.run(orders, _tw(DAY, "10:01"))
    assert [c for c in w.calls if c[0] == "paper_orders:2"] == []
    assert any(e == li.LEDGER_UNTRUSTWORTHY_ALERT and d["symbol"] == "2330" for e, d in w.warned)
    assert out["status"] == "ok"


# ---------------------------------------------------------------------------
# F2: EOD close reconciliation, expired RESERVED release, prior-day alert
# ---------------------------------------------------------------------------


def test_f2_eod_close_reconcile_releases_unfilled_rod_for_next_day_topup_and_new_sell():
    """Unfilled ROD sell expires at 13:30; gateway EOD close reconcile writes CANCELLED,
    releasing shares so next-day top-up sells full 500 cleanly."""
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    o = [BUY_500, _order(2, "sell", 500, 100.0)]
    w.run(o, _tw(DAY, "10:01"))  # sell 500 ACK, 0 filled
    assert len([c for c in w.calls if c[1] == "sell"]) == 1

    # Gateway runs EOD close reconciliation after 13:35 TW.
    api = NS(stock_account=NS(), update_status=lambda *a, **k: None, list_trades=lambda: [])
    gw = PersistentFinlabExecutionGateway(
        w.gw_repo,
        env={"X": "1"},
        submission_control=NS(closed_reason=lambda: None),
        clock=lambda: _tw(DAY, "13:36"),
    )
    gw._account = api_acc = NS(api=api)
    assert api_acc is not None
    eod = gw.reconcile_unclosed_legs_after_close(trade_date=DAY)
    assert len(eod["finalized_legs"]) == 1
    assert eod["finalized_legs"][0]["status"] == "CANCELLED"
    assert eod["unresolved_legs"] == []

    # Next trading day: open_sell_shares is 0 -> top-up sells all 500 shares!
    assert w.gw_repo.open_sell_shares(NEXT, "2330") == 0
    assert w.repo.system_position_ledger("2330", today=NEXT)["open_sell_shares"] == 0
    w.run(o, _tw(NEXT, "09:05"))
    sell_calls = [c for c in w.calls if c[1] == "sell"]
    assert len(sell_calls) == 2
    assert sell_calls[1] == (f"paper_orders:2:topup:{NEXT}", "sell", 500)


def test_f2_eod_close_reconcile_partial_sell_then_next_day_flatten_sells_full_500():
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    o = [BUY_500, _order(2, "sell", 200, 100.0)]
    w.run(o, _tw(DAY, "10:01"))  # 200 ACK, lapses unfilled

    gw = PersistentFinlabExecutionGateway(
        w.gw_repo,
        env={"X": "1"},
        submission_control=NS(closed_reason=lambda: None),
        clock=lambda: _tw(DAY, "13:36"),
    )
    gw.reconcile_unclosed_legs_after_close(trade_date=DAY)

    o2 = o + [_order(3, "sell", 300, 99.0, day=NEXT)]
    w.run(o2, _tw(NEXT, "10:01"))
    assert [c[2] for c in w.calls if c[0] == "paper_orders:3"] == [500]


def test_f2_expired_reserved_leg_released_immediately_while_submitting_alerts_and_blocks_buys():
    # Case A: crash after reserve_intent -> RESERVED with expired packet & no broker_order_id -> released!
    w1 = SharedExecutionWorld({})
    w1.buy_500_clean(filled=500, broker_shares=500)
    w1.mode = "crash_after_reserve"
    o = [BUY_500, _order(2, "sell", 500, 100.0)]
    w1.run(o, _tw(DAY, "10:01"))
    w1.mode = "ack"
    w1.run(o, _tw(NEXT, "09:05"))
    assert [c for c in w1.calls if c[1] == "sell"] == [
        ("paper_orders:2", "sell", 500),
        ("paper_orders:2:retry", "sell", 500),
    ]

    # Case B: crash after claim_leg -> SUBMITTING prior-day leg is NEVER silently 0 -> EOD reports unresolved & intake alerts!
    w2 = SharedExecutionWorld({})
    w2.buy_500_clean(filled=500, broker_shares=500)
    w2.mode = "crash_after_claim"
    w2.run(o, _tw(DAY, "10:01"))
    gw = PersistentFinlabExecutionGateway(
        w2.gw_repo, env={"X": "1"}, submission_control=NS(closed_reason=lambda: None)
    )
    eod = gw.reconcile_unclosed_legs_after_close(trade_date=DAY)
    assert len(eod["unresolved_legs"]) == 1 and eod["unresolved_legs"][0]["status"] == "SUBMITTING"

    w2.mode = "ack"
    w2.run(o + [_order(3, "buy", 500, 100.0, symbol="2317", day=NEXT)], _tw(NEXT, "09:05"))
    assert any(
        e == li.PRIOR_DAY_UNRECONCILED_ALERT and d["symbol"] == "2330" and "SUBMITTING" in d["statuses"]
        for e, d in w2.warned
    )
    # Buy on 2317 must be blocked while prior-day SUBMITTING leg is unreconciled!
    assert [c for c in w2.calls if c[0] == "paper_orders:3"] == []


# ---------------------------------------------------------------------------
# F3: Open buy intent / late fill callback + gateway _event_loop retry/reconcile
# ---------------------------------------------------------------------------


def test_f3_late_buy_fill_still_allows_stoploss_sell_while_blocking_buys_and_alerting():
    """System submitted buy (ACKNOWLEDGED, filled_shares=0), broker already holds 500.
    Stop-loss sell MUST execute for 500 (NOT SKIPPED), while new buys are blocked + mismatch alerted."""
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=0, broker_shares=500)
    orders = [
        BUY_500,
        _order(2, "sell", 500, 100.0),
        _order(3, "buy", 500, 100.0, symbol="2317"),
    ]
    w.run(orders, _tw(DAY, "10:01"))
    assert [c for c in w.calls if c[1] == "sell"] == [("paper_orders:2", "sell", 500)]
    assert [c for c in w.calls if c[0] == "paper_orders:3"] == []
    assert any(
        e == li.SELL_LEDGER_MISMATCH_ALERT and d["symbol"] == "2330" and d["ledger_shares"] == 0 and d["broker_shares"] == 500
        for e, d in w.warned
    )


def test_f3_gateway_event_loop_retries_failed_fill_write_and_recovers_via_reconcile():
    import sqlite3
    from pathlib import Path

    # Use a thread-safe SQLite connection so background _event_loop can write cleanly.
    root = Path(__file__).resolve().parents[2]
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    for mig in (
        "worker/domain-migrations/execution/0001_execution_baseline.sql",
        "worker/domain-migrations/execution/0008_live_intake_orders.sql",
        "worker/domain-migrations/execution/0009_live_intake_alert_state.sql",
    ):
        conn.executescript((root / mig).read_text())
    lock = threading.Lock()

    def q(sql, params=None, timeout=5.0):
        with lock:
            return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql, params=None, timeout=5.0):
        with lock:
            cur = conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            conn.commit()
            return {"results": rows}

    gw_repo = D1BrokerExecutionRepository(q, x)
    pkt = {
        "schema_version": "stockvision-live-execution-packet-v1",
        "idempotency_key": "live-intake:paper_orders:1",
        "trade_date": D0,
        "generated_at": _tw(D0, "10:01").astimezone(UTC).isoformat(),
        "expires_at": (_tw(D0, "10:01") + timedelta(seconds=5)).astimezone(UTC).isoformat(),
        "approval": {"scope": "live-rehearsal"},
        "intent": {
            "symbol": "2330",
            "side": "buy",
            "requestedShares": 500,
            "limitPrice": 100.0,
            "orderLegs": [{"lotType": "odd_lot", "shares": 500, "finlabQuantity": 500, "oddLot": True}],
        },
    }
    iid = gw_repo.reserve_intent(pkt)["intent_id"]
    leg = gw_repo.claim_leg(iid, "0:odd_lot")
    gw_repo.mark_submit_ack(leg["leg_id"], "BO-1", {"intent_id": iid})

    real_record = gw_repo.record_broker_event
    attempts = {"count": 0}

    class FlakyRepo:
        def record_broker_event(self, event_type, payload, *, source):
            attempts["count"] += 1
            if attempts["count"] <= 3:
                raise TimeoutError("transient d1 outage")
            return real_record(event_type, payload, source=source)

        def recoverable_legs(self):
            return gw_repo.recoverable_legs()

    trade = NS(
        status=NS(
            id="BO-1",
            status="Filled",
            deal_quantity=500,
            deals=[NS(quantity=500, price=100.0)],
            modified_time="2026-12-09T02:05:00+00:00",
        ),
        order=NS(id="BO-1", order_lot="IntradayOdd", custom_field="", ordno="A1", seqno="1"),
    )
    api = NS(stock_account=NS(), update_status=lambda *a, **k: None, list_trades=lambda: [trade])
    g = PersistentFinlabExecutionGateway(
        FlakyRepo(), env={"X": "1"}, submission_control=NS(closed_reason=lambda: None)
    )
    g._account = NS(api=api)
    g._connected = True
    g._started = True
    g._on_fill(
        NS(org_event={"trade_id": "BO-1", "order_lot": "IntradayOdd", "quantity": 500, "price": 100.0, "ts": 1, "exchange_seq": "E1"})
    )
    t = threading.Thread(target=g._event_loop, daemon=True)
    t.start()
    time.sleep(0.45)
    g._stop.set()
    t.join(2)
    assert attempts["count"] >= 4, "must retry 3x then reconcile_once on D1 recovery"
    assert g.health()["healthy"] is True, "gateway health must restore once reconcile succeeds"
    assert gw_repo.system_position_ledger("2330")["filled_buy_shares"] == 500


# ---------------------------------------------------------------------------
# F4: Transient pre-reserve unreadable blocks retry SAME DAY
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("where", ["relay_control_read", "gateway_d1_read", "gateway_hub_timeout"])
def test_f4_transient_pre_reserve_failure_retries_same_day(where):
    env = {
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gw.example.test",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "t",
        "LIVE_EXECUTION_HMAC_SECRET": "s",
        "LIVE_TRADING_APPROVAL_SCOPE": "x",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": "2099-01-01T00:00:00Z",
        "LIVE_GATE_RECEIPT_SHA256": "a" * 64,
    }
    rows = []
    prev = GENESIS_SHA256
    for i, (act, extra) in enumerate(
        [
            ("pause", {}),
            ("resume", {"approval_scope": "x", "approval_expires_at": "2099-01-01T00:00:00Z", "gate_receipt_sha256": "a" * 64}),
        ],
        1,
    ):
        r = {c: None for c in COLUMNS}
        r.update(
            sequence=i,
            action=act,
            request_id=f"r{i}",
            actor="wei",
            reason="x",
            created_at="2026-01-01T00:00:00+00:00",
            previous_sha256=prev,
            **extra,
        )
        r["row_sha256"] = prev = row_sha256(r)
        rows.append(r)

    reads = {"c": 0, "fail": None}

    def q_ctl(sql, p, t, max_attempts=None):
        reads["c"] += 1
        if reads["c"] == reads["fail"]:
            raise TimeoutError("d1 timeout")
        return rows

    alerts = []
    ctl = D1SubmissionControl(query=q_ctl, execute=lambda *a, **k: {}, env=env, alert_sender=alerts.append)
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    o = [BUY_500, _order(2, "sell", 500, 100.0)]

    orig_sp = w.broker.signed_packet

    def sp(i, k, d):
        p, _ = orig_sp(i, k, d)
        p["approval"] = {"scope": "x"}
        return p, sign_packet(p, "s")

    w.broker.signed_packet = sp
    first = {"fail": True}

    def post(url, headers, json, timeout):
        if where != "relay_control_read" and first["fail"]:
            first["fail"] = False
            reason = (
                "pre_submit_revalidation_failed:TimeoutError"
                if where == "gateway_d1_read"
                else "authoritative_hub_request_failed:odd_lot:ReadTimeout"
            )
            return NS(
                status_code=200,
                json=lambda: {
                    "status": "blocked",
                    "reason": reason,
                    "blocked_reasons": [reason],
                    "submitted_orders": [],
                    "intent_id": None,
                    "blocked_before_reservation": True,
                },
            )
        res = w.relay(json["packet"], "sig")
        return NS(status_code=200, json=lambda: res)

    rel = lambda p, s: relay_execution_live_submit(
        packet=p, signature=s, allow_live_submit=True, env=env,
        identity_token_provider=lambda a: "id", post_fn=post, submission_control=ctl,
    )
    assert ctl.state()["status"] == "live_submission_open"
    reads["c"] = 0
    if where == "relay_control_read":
        reads["fail"] = 3
    kw = dict(submission_state=lambda: ctl.state(fast_fail=True), relay=rel)
    w.run(o, _tw(DAY, "10:01"), **kw)
    assert [c for c in w.calls if c[1] == "sell"] == [], "must halt during outage"
    assert any(e == li.SELL_TRANSIENT_RETRY_ALERT for e, _ in w.warned)
    # Next minute SAME DAY -> succeeds immediately (NOT pushed to NEXT trading day!)
    w.run(o, _tw(DAY, "10:02"), **kw)
    assert [c for c in w.calls if c[1] == "sell"] == [("paper_orders:2", "sell", 500)]


# ---------------------------------------------------------------------------
# F5: Unified EOD sweep, DEFERRED alert, immediate early-return alert, pause silence
# ---------------------------------------------------------------------------


def test_f5_immediate_alerts_and_eod_sweep_and_pause_silence():
    # 1) Missing quote on deferred sell emits immediate daily-once alert!
    w1 = SharedExecutionWorld({}, bid=None)
    w1.buy_500_clean(filled=500, broker_shares=500)
    o = [BUY_500, _order(2, "sell", 500, 100.0, hhmm="13:40")]
    w1.run(o, _tw(DAY, "13:45"))
    assert any(e == li.SELL_DEFERRED_ALERT for e, _ in w1.warned)
    w1.warned.clear()
    w1.run(o, _tw(NEXT, "09:05"))
    assert any(e == li.SELL_UNSENT_ALERT and d["reason"] == "deferred_quote_unavailable" for e, d in w1.warned)
    count_after_first = len(w1.warned)
    w1.run(o, _tw(NEXT, "09:10"))
    assert len(w1.warned) == count_after_first, "same reason same day must dedupe to once"

    # 2) Unreadable broker account emits immediate daily-once PASS_BLOCKED_ALERT + EOD sweep for unrecorded Paper sell!
    w2 = SharedExecutionWorld({})
    w2.buy_500_clean(filled=500, broker_shares=500)
    w2.broker.fail_account = True
    o2 = [BUY_500, _order(2, "sell", 500, 100.0)]
    w2.run(o2, _tw(DAY, "10:01"))
    assert any(e == li.PASS_BLOCKED_ALERT for e, _ in w2.warned)
    w2.run(o2, _tw(DAY, "13:35"))
    assert any(e == li.SELL_UNSENT_ALERT and d["paper_order_ref"] == "paper_orders:2" for e, d in w2.warned)

    # 3) Manual durable_pause stays silent on early-return / EOD sweep!
    w3 = SharedExecutionWorld({})
    w3.buy_500_clean(filled=500, broker_shares=500)
    w3.broker.fail_account = True
    w3.warned.clear()
    w3.run(o2, _tw(DAY, "13:35"), control=PAUSED)
    assert w3.warned == []


# ---------------------------------------------------------------------------
# Wei 12/26 AQ Shared Alignment (reusable by PR #917 / #916) + Top-up cap
# ---------------------------------------------------------------------------


def test_wei_1226_emergency_manual_sell_blocks_resume_buys_until_shared_alignment():
    """After manual pause + Wei emergency manual sell, shared alignment detects mismatch,
    blocks buys until align_ledger_with_broker is recorded, supports idempotent replay &
    conflict detection, and restores clean buy admission once aligned."""
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    # Simulate Wei pausing and manually selling all 500 shares in broker App.
    w.broker.holdings = {}

    check1 = w.gw_repo.check_broker_ledger_alignment(w.broker.holdings, broker_open_orders=[], today=DAY)
    assert check1["schema_version"] == ALIGNMENT_SCHEMA_VERSION
    assert check1["aligned"] is False and check1["can_resume_buys"] is False
    assert check1["mismatches"][0]["symbol"] == "2330"
    assert check1["mismatches"][0]["ledger_shares"] == 500
    assert check1["mismatches"][0]["broker_shares"] == 0
    assert check1["mismatches"][0]["diff_shares"] == -500

    # Live intake blocks new buys while misaligned and emits mismatch alert!
    buy2 = _order(2, "buy", 500, 100.0, symbol="2317", day=DAY)
    w.run([BUY_500, buy2], _tw(DAY, "10:01"))
    assert [c for c in w.calls if c[0] == "paper_orders:2"] == []
    assert any(
        e == li.SELL_LEDGER_MISMATCH_ALERT and d["symbol"] == "2330" and d["diff_shares"] == -500
        for e, d in w.warned
    )

    # Align ledger with broker via shared helper.
    res = w.gw_repo.align_ledger_with_broker(
        w.broker.holdings,
        actor="wei",
        reason="emergency manual sell during pause",
        request_id="align-20261210-1",
        broker_open_orders=[],
        today=DAY,
    )
    assert res["status"] == "aligned" and res["aligned"] is True
    assert res["after"]["can_resume_buys"] is True
    assert len(w.gw_repo.list_broker_ledger_alignments()) == 1

    # Idempotent replay with same request_id + holdings + actor succeeds without double-adjusting.
    replay = w.gw_repo.align_ledger_with_broker(
        w.broker.holdings,
        actor="wei",
        reason="emergency manual sell during pause",
        request_id="align-20261210-1",
        broker_open_orders=[],
        today=DAY,
    )
    assert replay["status"] == "idempotent_replay" and replay["aligned"] is True
    assert w.gw_repo.system_position_ledger("2330")["ledger_shares"] == 0

    # Conflicting request_id with different holdings fails closed.
    conflict = w.gw_repo.align_ledger_with_broker(
        {"2330": 100},
        actor="wei",
        reason="tampered",
        request_id="align-20261210-1",
        broker_open_orders=[],
        today=DAY,
    )
    assert conflict["status"] == "conflict" and conflict["aligned"] is False

    # Now buys resume cleanly on the next pass!
    w.run([BUY_500, buy2], _tw(DAY, "10:02"))
    assert [c for c in w.calls if c[0] == "paper_orders:2"] == [("paper_orders:2", "buy", 500)]


def test_topup_cap_never_sells_unbought_symbol_and_caps_at_broker_minus_open_sells():
    """CR r4 F3(1): prior-day ROD sell legs do NOT deduct from next-day sellable shares (so
    next-day top-up sells residual 200 immediately!), while still blocking buys + alerting."""
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    o = [BUY_500, _order(2, "sell", 500, 100.0)]
    w.run(o, _tw(DAY, "10:01"))
    # Partial fill of 300 on BO-2 -> broker has 200 left; BO-2 still PARTIALLY_FILLED on DAY (EOD missed).
    w.fill(2, 300, 100.0, "s-part")
    w.broker.holdings["2330"] = 200
    # Next trading day: prior-day ROD sell is dead -> topup sells residual 200, while new buys are blocked + alerted!
    o_next = o + [_order(3, "buy", 500, 100.0, symbol="2317", day=NEXT)]
    w.run(o_next, _tw(NEXT, "09:05"))
    topups = [c for c in w.calls if ":topup:" in c[0]]
    assert topups == [(f"paper_orders:2:topup:{NEXT}", "sell", 200)]
    assert not any(c[0] == "paper_orders:3" for c in w.calls), "prior-day unclosed leg must still block new buys"
    assert any(e == li.PRIOR_DAY_UNRECONCILED_ALERT and d["symbol"] == "2330" for e, d in w.warned)


# ---------------------------------------------------------------------------
# Card #162 11:42 TW: Immediate bounded re-sign on expired sell + sign_to_submit_ms
# ---------------------------------------------------------------------------


def test_card162_expired_unsent_sell_packet_alerts_and_resigns_same_pass_with_latency():
    w = SharedExecutionWorld({})
    w.buy_500_clean(filled=500, broker_shares=500)
    w.mode = "expired_once"
    o = [BUY_500, _order(2, "sell", 500, 100.0)]
    out = w.run(o, _tw(DAY, "10:01"))
    assert out["relayed"] == ["paper_orders:2"]
    assert len([c for c in w.calls if c[1] == "sell"]) == 2, "1 expired + 1 immediate bounded re-sign in same pass"
    assert any(e == li.SELL_PACKET_EXPIRED_ALERT for e, _ in w.warned)
    row = w.repo.get("paper_orders:2")
    assert row["status"] == "RELAYED"
    reason = json.loads(row["status_reason"])
    assert isinstance(reason["sign_to_submit_ms"], (int, float)) and reason["sign_to_submit_ms"] >= 0.0
    assert len(out["submit_latencies"]) == 2
    assert out["submit_latencies"][-1]["outcome"] == "submitted"


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests(monkeypatch):
    ctx = _create_frozen_flow_routing({"execution": "d1"})
    from services import finlab_execution_gateway as _gw_mod

    monkeypatch.setattr(_gw_mod, "freeze_flow_routing", lambda _domains, **_kw: ctx)
    with _flow_routing_scope(ctx):
        yield
