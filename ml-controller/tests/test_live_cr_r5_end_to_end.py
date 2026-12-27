"""CR r5 F1–F4 repros, Wei 12/26 night AQ partial-trim next-day retry (6 rules),
and non-blocking suggestion #3 (live_position_align future business_date guard).

All tests are self-contained permanent tests (zero external scratch dependencies)
running against real in-memory SQLite (migrations 0001..0010), real D1IntakeRepository,
real D1BrokerExecutionRepository, real PersistentFinlabExecutionGateway, and real
run_finlab_live_submit / run_live_intake / tools/live/live_position_align.py.
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
ML_DIR = ROOT / "ml-controller"
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

from services import live_intake as li  # noqa: E402
from services.broker_execution_contract import sign_packet  # noqa: E402
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway  # noqa: E402
from services.finlab_live_submit_service import run_finlab_live_submit  # noqa: E402
from services.live_position_alignment import PAST_DAY_ABSENT_REASON  # noqa: E402

import test_finlab_live_submit_service as S  # noqa: E402
from test_live_cr_r3_end_to_end import BUY_500, D0, D3, D4, SharedExecutionWorld  # noqa: E402
from test_live_intake import DAY, NEXT, UTC, _order, _tw  # noqa: E402


def _sells(w: SharedExecutionWorld) -> list[tuple[str, str, int]]:
    return [c for c in w.calls if c[1] == "sell"]


def _gw(w: SharedExecutionWorld, trades: tuple[Any, ...] = (), clock=None) -> PersistentFinlabExecutionGateway:
    api = NS(
        stock_account=NS(),
        update_status=lambda *a, **k: None,
        list_trades=lambda: list(trades),
    )
    g = PersistentFinlabExecutionGateway(
        w.gw_repo,
        env={"X": "1"},
        submission_control=NS(closed_reason=lambda: None),
        clock=clock or (lambda: _tw(DAY, "13:36")),
    )
    g._account = NS(api=api)
    return g


def _load_align_cli():
    cli_path = ROOT / "tools" / "live" / "live_position_align.py"
    spec = importlib.util.spec_from_file_location("live_position_align_r5", cli_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _RealSubmitHarness:
    """Intake relay -> real run_finlab_live_submit with simulated per-call D1/KV RTT."""

    def __init__(self, w: SharedExecutionWorld, tmp_path: Path, rtt_ms: int) -> None:
        self.w = w
        self.rtt = timedelta(milliseconds=rtt_ms)
        self.placed: list[tuple[str, str, int, bool]] = []
        self.results: list[tuple[Any, Any, Any]] = []
        self.env = S._ready_env(tmp_path / "c.pfx")
        self.t = None
        self.on = False
        q, x = w.gw_repo._query, w.gw_repo._execute

        def tq(*a, **k):
            self.tick()
            return q(*a, **k)

        def tx(*a, **k):
            self.tick()
            return x(*a, **k)

        w.gw_repo._query, w.gw_repo._execute = tq, tx
        self.g = PersistentFinlabExecutionGateway(
            w.gw_repo,
            env=self.env,
            submission_control=NS(closed_reason=self.ctl),
            now=lambda: self.t,
        )
        self.g._started = self.g._connected = True
        self.g._account = NS(api=NS())
        self.g.revalidate_broker_truth = lambda symbol: {
            "account_match": True,
            "available_cash": 1e6,
            "position_shares": w.broker.holdings.get(symbol, 0),
        }

        def place(**k):
            self.placed.append((k["symbol"], k["side"], k["quantity"], k["odd_lot"]))
            return f"RB-{len(self.placed)}"

        self.g._place_direct = place

        def signed(intent, key, d):
            p = S._packet(
                dict(intent),
                idempotency_key=key,
                trade_date=d,
                generated_at=self.t.astimezone(UTC).isoformat(),
                expires_at=(self.t + timedelta(seconds=5)).astimezone(UTC).isoformat(),
            )
            pr = float(intent["limitPrice"])
            for snap in p["execution_snapshots"].values():
                snap["bid"], snap["ask"] = pr, pr + 0.5
            p["broker_truth"].update(
                observed_at=self.t.astimezone(UTC).isoformat(),
                reference_price=pr,
                limit_up=pr * 1.09,
                limit_down=pr * 0.91,
                position_shares=w.broker.holdings.get(intent["symbol"], 0),
            )
            return p, sign_packet(p, self.env["LIVE_EXECUTION_HMAC_SECRET"])

        w.broker.signed_packet = signed

    def tick(self) -> None:
        if self.on and self.t is not None:
            self.t += self.rtt

    def ctl(self):
        self.tick()
        return None

    def relay(self, p, sig):
        self.w.calls.append((p["idempotency_key"].replace("live-intake:", ""), p["intent"]["side"], p["intent"]["requestedShares"]))

        def kv(v):
            return lambda: v

        self.on = True
        self.tick()
        self.tick()
        r = run_finlab_live_submit(
            packet=p,
            signature=sig,
            allow_live_submit=True,
            env=self.env,
            repository=self.w.gw_repo,
            gateway=self.g,
            risk_loader=kv(S._risk()),
            live_config_loader=lambda: (self.tick(), S._live_config())[1],
            fees_loader=kv(S._fees()),
            snapshot_revalidator=lambda _p: {"errors": [], "observations": {}},
            now=lambda: self.t,
        )
        self.on = False
        self.results.append((r["status"], r["reason"], r.get("blocked_before_reservation")))
        return r

    def run(self, orders, now, **k):
        self.t = now
        return self.w.run(orders, now, relay=self.relay, clock=lambda: self.t, **k)


# ============================================================================
# CR r5 F1: Buy crash after claim -> finalized absent next day -> stop-loss sells
# ============================================================================


def test_cr_r5_f1_buy_crash_after_claim_filled_then_stop_loss():
    """F1: Buy crashed after claim, broker filled 500, next morning finalized with
    past_trading_day_absent_at_broker_order_list -> stop-loss sell sends 500."""
    w = SharedExecutionWorld({})
    w.mode = "crash_after_claim"
    w.run([BUY_500], _tw(D0, "10:01"))
    w.mode = "ack"
    w.broker.holdings["2330"] = 500
    w.run([BUY_500], _tw(D0, "10:02"))
    _gw(w, clock=lambda: _tw(DAY, "08:45")).reconcile_unclosed_legs_after_close(trade_date=DAY, include_today=False)
    ledger = w.gw_repo.system_position_ledger("2330", today=DAY)
    assert ledger["has_system_buy"] is True
    orders = [BUY_500, _order(2, "sell", 500, 95.0)]
    for d, h in ((DAY, "10:01"), (DAY, "10:02"), (DAY, "13:40"), (NEXT, "09:05"), (D3, "09:05")):
        w.run(orders, _tw(d, h))
    # Day 1 sends stop-loss 500 (unfilled by fake broker -> liquidation top-up retries on NEXT/D3).
    assert any(c[0] == "paper_orders:2" and c[2] == 500 for c in _sells(w))
    assert _sells(w)[0] == ("paper_orders:2", "sell", 500)


def test_cr_r5_f1_sells_once_when_filled():
    """F1 control: Once the stop-loss sell fills 500, zero extra sells fire on later passes/days."""
    w = SharedExecutionWorld({})
    w.mode = "crash_after_claim"
    w.run([BUY_500], _tw(D0, "10:01"))
    w.mode = "ack"
    w.broker.holdings["2330"] = 500
    w.run([BUY_500], _tw(D0, "10:02"))
    _gw(w, clock=lambda: _tw(DAY, "08:45")).reconcile_unclosed_legs_after_close(trade_date=DAY, include_today=False)
    orders = [BUY_500, _order(2, "sell", 500, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    assert len(_sells(w)) == 1
    w.fill(w.seq, 500, 95.0, "x")
    w.broker.holdings["2330"] = 0
    for d, h in ((DAY, "10:02"), (DAY, "13:40"), (NEXT, "09:05"), (D3, "09:05")):
        w.run(orders, _tw(d, h))
    assert sum(c[2] for c in _sells(w)) == 500


def test_cr_r5_f1_not_filled_never_sells():
    """F1 safety: If the crashed buy did NOT fill at the broker (holdings=0), stop-loss NEVER sells."""
    w = SharedExecutionWorld({})
    w.mode = "crash_after_claim"
    w.run([BUY_500], _tw(D0, "10:01"))
    w.mode = "ack"
    w.run([BUY_500], _tw(D0, "10:02"))
    _gw(w, clock=lambda: _tw(DAY, "08:45")).reconcile_unclosed_legs_after_close(trade_date=DAY, include_today=False)
    orders = [BUY_500, _order(2, "sell", 500, 95.0)]
    for d, h in ((DAY, "10:01"), (DAY, "13:40"), (NEXT, "09:05")):
        w.run(orders, _tw(d, h))
    assert not _sells(w)


def test_cr_r5_f1_control_without_finalize():
    """F1 baseline control: Without next-morning finalize, stop-loss also sells 500."""
    w = SharedExecutionWorld({})
    w.mode = "crash_after_claim"
    w.run([BUY_500], _tw(D0, "10:01"))
    w.mode = "ack"
    w.broker.holdings["2330"] = 500
    orders = [BUY_500, _order(2, "sell", 500, 95.0)]
    for d, h in ((DAY, "10:01"), (DAY, "10:02"), (DAY, "13:40"), (NEXT, "09:05")):
        w.run(orders, _tw(d, h))
    assert _sells(w)[0] == ("paper_orders:2", "sell", 500)


# ============================================================================
# CR r5 F2: Two deferred sells in the same pass, first fills instantaneously
# ============================================================================


@pytest.mark.parametrize("pos_lag", [False, True])
def test_cr_r5_f2_two_deferred_same_pass_first_fills_instantly(pos_lag: bool):
    """F2: Two deferred sells (200 + 300 flatten) in the same pass; when first fills immediately,
    second deducts post-snapshot filled sells and sends exactly 300 (never 500) under both lag modes."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 100.0, hhmm="13:28"), _order(3, "sell", 300, 100.0, hhmm="13:29")]
    w.run(orders, _tw(DAY, "13:40"))
    assert not _sells(w)

    real_relay = w.relay
    true_holdings = {"h": 500}

    def relay(p, sig):
        r = real_relay(p, sig)
        if r["status"] == "submitted" and p["intent"]["side"] == "sell":
            q = int(p["intent"]["requestedShares"])
            true_holdings["h"] -= q
            w.fill(w.seq, q, 100.0, f"s{w.seq}")
            if not pos_lag:
                w.broker.holdings["2330"] -= q
        return r

    w.relay = relay
    w.run(orders, _tw(NEXT, "09:05"))
    if pos_lag:
        w.broker.holdings["2330"] = max(0, true_holdings["h"])
    for h in ("09:06", "10:00", "13:40"):
        w.run(orders, _tw(NEXT, h))
    assert true_holdings["h"] == 0
    assert [c[2] for c in _sells(w)] == [200, 300]


# ============================================================================
# CR r5 F3: Continuous slowness > 6 min exhausts same-day retries -> carries over to next day
# ============================================================================


@pytest.mark.parametrize("rtt,mins", [(800, 5), (800, 8), (800, 30), (400, 30)])
def test_cr_r5_f3_long_slow_window_carries_over_to_next_day(tmp_path: Path, rtt: int, mins: int):
    """F3: When D1/KV slowness lasts > 6 minutes and exhausts MAX_SAME_DAY_SELL_RETRIES,
    stop-loss carries over to the next trading day via :retry (never permanently dropped)."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    r = _RealSubmitHarness(w, tmp_path, rtt)
    orders = [BUY_500, _order(2, "sell", 500, 100.0)]
    for m in range(1, mins + 1):
        r.run(orders, _tw(DAY, f"10:{m:02d}"))
    r.rtt = timedelta(milliseconds=50)
    for h in ("11:00", "11:01", "13:20", "13:40"):
        r.run(orders, _tw(DAY, h))
    r.run(orders, _tw(NEXT, "09:05"))
    r.run(orders, _tw(NEXT, "09:06"))
    assert len(r.placed) >= 1
    assert any(p[1] == "sell" and p[2] == 500 for p in r.placed)


# ============================================================================
# CR r5 F4: Unsubmitted RESERVED sell closed next morning -> treated as never submitted -> :retry
# ============================================================================


@pytest.mark.parametrize("sell", [500, 200])
def test_cr_r5_f4_unsubmitted_reserved_sell_closed_next_morning_retries(sell: int):
    """F4: Sell crashed after reserve (RESERVED, never claimed), gateway down until next morning,
    finalized as past_trading_day_unsubmitted_reserved_lapsed -> :retry sends full sell + alert."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    w.mode = "crash_after_reserve"
    real_status = w.status
    w.status = lambda k: {"status": "error", "reason": "execution_gateway_status_http_503"}
    orders = [BUY_500, _order(2, "sell", sell, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    w.mode = "ack"
    for h in ("10:02", "11:00", "13:40"):
        w.run(orders, _tw(DAY, h))
    n0 = len(_sells(w))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    w.status = real_status
    for d, hs in ((NEXT, ("09:05", "09:06", "10:00", "13:40")), (D3, ("09:05", "13:40"))):
        for h in hs:
            w.run(orders, _tw(d, h))
    new_sells = _sells(w)[n0:]
    assert new_sells[0] == ("paper_orders:2:retry", "sell", sell)
    if sell == 200:
        assert sum(c[2] for c in new_sells) == 200
    assert any(ev == li.SELL_RESUBMIT_ALERT and d.get("symbol") == "2330" for ev, d in w.warned)


# ============================================================================
# Non-blocking suggestion #3: live_position_align rejects future --business-date
# ============================================================================


def test_live_position_align_rejects_future_business_date_without_touching_today_legs():
    """Suggestion #3: Passing future --business-date must fail closed (exit 2) and never
    close today's live orders as CANCELLED."""
    cli = _load_align_cli()
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 100.0)]
    w.run(orders, _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 400

    # Absolute future date (2027-01-15)
    code, out = cli.run_cli(
        [
            "--kind", "manual_sell",
            "--symbol", "2330",
            "--expected-delta-shares", "-100",
            "--broker-shares", "400",
            "--net-proceeds-twd", "10000",
            "--business-date", "2027-01-15",
            "--wei-approval-text", "Wei: manual sell",
            "--evidence-sha256", "a" * 64,
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
    )
    assert code == 2
    assert out["ok"] is False and out["applied"] is False
    assert out["reason"] == "alignment_business_date_in_future"

    # Relative future date against explicit `now` (DAY -> NEXT is future)
    code2, out2 = cli.run_cli(
        [
            "--kind", "manual_sell",
            "--symbol", "2330",
            "--expected-delta-shares", "-100",
            "--broker-shares", "400",
            "--net-proceeds-twd", "10000",
            "--business-date", NEXT,
            "--wei-approval-text", "Wei: manual sell",
            "--evidence-sha256", "a" * 64,
            "--apply",
        ],
        query_fn=w.q,
        execute_fn=w.x,
        now=_tw(DAY, "10:05"),
    )
    assert code2 == 2
    assert out2["reason"] == "alignment_business_date_in_future"

    # Today's live sell leg MUST still be ACKNOWLEDGED, NEVER CANCELLED!
    legs = [
        dict(r)
        for r in w.conn.execute(
            "SELECT l.status, i.side FROM broker_execution_legs l JOIN broker_execution_intents i USING(intent_id)"
        ).fetchall()
    ]
    sell_legs = [lg for lg in legs if lg["side"] == "sell"]
    assert len(sell_legs) == 1 and sell_legs[0]["status"] == "ACKNOWLEDGED"


# ============================================================================
# Wei 12/26 Night AQ: Partial-trim sell next-day retry ONCE + 3 distinct alerts
# (1+ mutation-killable test per rule for Rules 1–5)
# ============================================================================


def test_wei_trim_rule1_unfilled_partial_trim_retries_once_and_never_third_day():
    """Rule 1 + Rule 5(a)/(b): Unfilled partial-trim sell (200 of 500) retries ONCE on NEXT
    with scheduled alert (symbol+shares). If NEXT retry also goes unfilled and is finalized,
    D3 & D4 MUST NOT retry a 3rd day and emit failure alert (symbol+shares)."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]

    # Day 1: send partial trim 200 -> stays ACKed, 0 fills.
    for h in ("10:01", "10:02", "13:40"):
        w.run(orders, _tw(DAY, h))
    assert [(c[0], c[2]) for c in _sells(w)] == [("paper_orders:2", 200)]

    # Next morning finalize Day 1 leg -> CANCELLED (past_trading_day_rod_lapsed).
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    # Day 2 (NEXT): retries ONCE for 200 shares + emits SELL_TRIM_RETRY_SCHEDULED_ALERT.
    w.run(orders, _tw(NEXT, "09:05"))
    w.run(orders, _tw(NEXT, "13:40"))
    assert [(c[0], c[2]) for c in _sells(w)] == [
        ("paper_orders:2", 200),
        ("paper_orders:2:trim_retry", 200),
    ]
    sched_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_SCHEDULED_ALERT]
    assert len(sched_alerts) == 1
    assert sched_alerts[0]["symbol"] == "2330" and sched_alerts[0]["shares"] == 200
    assert sched_alerts[0]["ops_log"] is True

    # Day 2 retry ALSO goes unfilled -> finalized at Day 2 EOD -> Day 3 & Day 4 MUST NOT retry!
    _gw(w, clock=lambda: _tw(D3, "08:45")).reconcile_unclosed_legs_after_close(trade_date=D3, include_today=False)
    w.run(orders, _tw(D3, "09:05"))
    w.run(orders, _tw(D3, "13:40"))
    w.run(orders, _tw(D4, "09:05"))

    assert [(c[0], c[2]) for c in _sells(w)] == [
        ("paper_orders:2", 200),
        ("paper_orders:2:trim_retry", 200),
    ], "Partial-trim sell must NEVER retry on Day 3 or Day 4"
    fail_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_FAILED_ALERT]
    assert len(fail_alerts) == 1
    assert fail_alerts[0]["symbol"] == "2330" and fail_alerts[0]["shares"] == 200
    assert fail_alerts[0]["reason"] == "partial_trim_retry_unfilled_stopping"


def test_wei_trim_rule1_deferred_trim_retry_never_slips_to_third_day():
    """Rule 1 + Rule 5(b): If the Day 2 trim retry cannot be sent on Day 2 (e.g. quote unavailable
    all day), on Day 3 it is marked BLOCKED (window expired) + failure alert, NEVER sent on Day 3."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    # On Day 2, deferred quote is unavailable so :trim_retry is recorded DEFERRED but cannot send.
    orig_price = w.broker.deferred_sell_price
    w.broker.deferred_sell_price = lambda sym: None
    w.run(orders, _tw(NEXT, "09:05"))
    assert w.repo.get("paper_orders:2:trim_retry")["status"] == "DEFERRED"
    assert len(_sells(w)) == 1

    # On Day 3, quote recovers — MUST NOT send on Day 3; must transition BLOCKED + emit failure alert!
    w.broker.deferred_sell_price = orig_price
    w.run(orders, _tw(D3, "09:05"))
    assert len(_sells(w)) == 1, "Missed Day 2 trim retry must NEVER execute on Day 3"
    assert w.repo.get("paper_orders:2:trim_retry")["status"] == "BLOCKED"
    assert any(
        ev == li.SELL_TRIM_RETRY_FAILED_ALERT
        and d.get("symbol") == "2330"
        and d.get("shares") == 200
        and d.get("reason") == "partial_trim_retry_window_expired"
        for ev, d in w.warned
    )


def test_wei_trim_rule1_full_exit_stop_loss_unaffected_and_keeps_topup_on_day3():
    """Rule 1 negative: Stop-loss / full exit (paper_flattened=True) is NOT capped to 1 retry day
    and does NOT use :trim_retry or emit trim-retry alerts; _liquidation_topups keeps retrying on D3."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 500, 95.0)]  # full exit / stop-loss (paper_flattened=True)

    w.run(orders, _tw(DAY, "10:01"))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    w.run(orders, _tw(NEXT, "09:05"))
    _gw(w, clock=lambda: _tw(D3, "08:45")).reconcile_unclosed_legs_after_close(trade_date=D3, include_today=False)
    w.run(orders, _tw(D3, "09:05"))

    sell_refs = [c[0] for c in _sells(w)]
    assert "paper_orders:2:trim_retry" not in sell_refs
    assert f"paper_orders:2:topup:{NEXT}" in sell_refs
    assert f"paper_orders:2:topup:{D3}" in sell_refs
    assert not any(
        ev in {
            li.SELL_TRIM_RETRY_SCHEDULED_ALERT,
            li.SELL_TRIM_RETRY_FAILED_ALERT,
            li.SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT,
        }
        for ev, _ in w.warned
    )


def test_wei_trim_rule2_cap_by_remaining_after_partial_fill():
    """Rule 2 (cap 1 = orig_requested - filled_shares): Trim requested 200, filled 80 on Day 1
    -> retries exactly 120 shares (not 200) and alert names 120 shares."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    w.fill(2, 80, 95.0, "p1")
    w.broker.holdings["2330"] = 420
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    w.run(orders, _tw(NEXT, "09:05"))
    assert [(c[0], c[2]) for c in _sells(w)] == [
        ("paper_orders:2", 200),
        ("paper_orders:2:trim_retry", 120),
    ]
    sched = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_SCHEDULED_ALERT]
    assert len(sched) == 1 and sched[0]["symbol"] == "2330" and sched[0]["shares"] == 120


@pytest.mark.parametrize("broker_left", [300, 380, 75])
def test_wei_trim_rule4_broker_below_ledger_means_fill_unknown(broker_left: int):
    """Rule 4: the fill callback was lost and the leg was closed as unfilled, but the broker holds fewer
    shares than the ledger says. Yesterday's sell may have filled -> DO NOT send, notify only."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = broker_left
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    w.run(orders, _tw(NEXT, "09:05"))
    assert len(_sells(w)) == 1
    assert [d["reason"] for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_FAILED_ALERT] == [
        "prior_day_fill_uncertain_broker_below_ledger"
    ]


def test_wei_trim_rule2_cap_by_system_bought_shares_and_zero_blocks():
    """Rule 2 (cap 3 = system_bought_shares): System bought only 90 shares while broker holds 500
    (410 external shares); trim requested 200 unfilled -> retries at most 90 shares!
    And when broker_holdings == 0 -> sends 0 and emits failure alert."""
    w = SharedExecutionWorld({})
    # System buys 90 shares cleanly; broker also has 410 external shares (total 500).
    buy_90 = _order(1, "buy", 90, 100.0, day=D0)
    w.run([buy_90], _tw(D0, "10:01"))
    w.fill(1, 90, 100.0, "b90")
    w.broker.holdings["2330"] = 500

    # Paper trims 45 of 90 (50%); Live scales 50% * 500 = 250 on Day 1 (unfilled).
    orders = [buy_90, _order(2, "sell", 45, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    assert _sells(w) == [("paper_orders:2", "sell", 250)]
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    # Day 2 trim retry MUST cap at system_bought_shares (90), NOT 250 and NOT 500!
    w.run(orders, _tw(NEXT, "09:05"))
    assert [(c[0], c[2]) for c in _sells(w)] == [
        ("paper_orders:2", 250),
        ("paper_orders:2:trim_retry", 90),
    ]
    sched = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_SCHEDULED_ALERT]
    assert len(sched) == 1 and sched[0]["symbol"] == "2330" and sched[0]["shares"] == 90

    # Zero-cap case: broker_holdings == 0 -> DO NOT send, emit SELL_TRIM_RETRY_FAILED_ALERT.
    w2 = SharedExecutionWorld({})
    w2.buy_500_clean()
    o2 = [BUY_500, _order(2, "sell", 200, 95.0)]
    w2.run(o2, _tw(DAY, "10:01"))
    _gw(w2, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    w2.broker.holdings["2330"] = 0
    w2.run(o2, _tw(NEXT, "09:05"))
    assert len(_sells(w2)) == 1
    assert any(
        ev == li.SELL_TRIM_RETRY_FAILED_ALERT
        and d.get("symbol") == "2330"
        and d.get("shares") == 200
        and d.get("reason") == "partial_trim_retry_zero_sellable_shares"
        for ev, d in w2.warned
    )


@pytest.mark.parametrize("next_day_side,next_day_shares", [("sell", 100), ("buy", 100)])
def test_wei_trim_rule3_superseded_by_next_day_plan_skips_and_alerts(next_day_side: str, next_day_shares: int):
    """Rule 3 + Rule 5(c): When NEXT trading day's plan already mentions symbol (sell OR buy/rebalance),
    defer to new plan, DO NOT send :trim_retry, and emit SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT (symbol+shares)."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    day1_orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(day1_orders, _tw(DAY, "10:01"))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    # Next-day plan mentions 2330 (either another sell or a rebalance buy).
    next_plan_order = _order(3, next_day_side, next_day_shares, 96.0, day=NEXT, hhmm="09:01")
    day2_orders = [*day1_orders, next_plan_order]
    w.run(day2_orders, _tw(NEXT, "09:05"))

    assert w.repo.get("paper_orders:2:trim_retry") is None
    assert not any(c[0] == "paper_orders:2:trim_retry" for c in _sells(w))
    skipped_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT]
    assert len(skipped_alerts) == 1
    assert skipped_alerts[0]["symbol"] == "2330"
    assert skipped_alerts[0]["shares"] == 200
    assert skipped_alerts[0]["ops_log"] is True
    assert "paper_orders:3" in skipped_alerts[0]["new_plan_refs"]


def test_wei_trim_rule3_other_symbol_in_next_day_plan_does_not_suppress_trim_retry():
    """Rule 3 control: When NEXT trading day's plan only mentions a DIFFERENT symbol (2317),
    2330 partial-trim retry STILL sends 200 shares."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    day1_orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(day1_orders, _tw(DAY, "10:01"))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    day2_orders = [*day1_orders, _order(3, "buy", 100, 100.0, symbol="2317", day=NEXT, hhmm="09:01")]
    w.run(day2_orders, _tw(NEXT, "09:05"))

    assert any(c[0] == "paper_orders:2:trim_retry" and c[2] == 200 for c in _sells(w))
    assert not any(ev == li.SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT for ev, _ in w.warned)


def test_wei_trim_rule4_unreconciled_open_prior_day_leg_blocks_retry_and_alerts():
    """Rule 4 (case a) + Rule 5(b): If prior-day trim leg is still ACKNOWLEDGED (not terminal/reconciled),
    DO NOT send trim retry — emit SELL_TRIM_RETRY_FAILED_ALERT (symbol+shares) only."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    # Intentionally DO NOT run reconcile_unclosed_legs_after_close -> BO-2 stays ACKNOWLEDGED!
    w.run(orders, _tw(NEXT, "09:05"))

    assert w.repo.get("paper_orders:2:trim_retry") is None
    assert len(_sells(w)) == 1
    fail_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_FAILED_ALERT]
    assert len(fail_alerts) == 1
    assert fail_alerts[0]["symbol"] == "2330" and fail_alerts[0]["shares"] == 200
    assert fail_alerts[0]["reason"] == "prior_day_leg_unreconciled"


@pytest.mark.parametrize("broker_actually_filled", [False, True])
def test_wei_trim_rule4_past_day_absent_uncertain_leg_blocks_retry_and_alerts(broker_actually_filled: bool):
    """Rule 4 (case b) + Rule 5(b): If prior-day trim leg crashed after claim and was closed next morning
    as past_trading_day_absent_at_broker_order_list, its fill outcome is UNCERTAIN -> DO NOT send
    (prevents double-sell when broker actually filled!) and emit SELL_TRIM_RETRY_FAILED_ALERT."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    w.mode = "crash_after_claim"
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    w.mode = "ack"
    w.run(orders, _tw(DAY, "10:02"))
    if broker_actually_filled:
        w.broker.holdings["2330"] = 300
    n0 = len(_sells(w))

    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)
    w.run(orders, _tw(NEXT, "09:05"))

    assert w.repo.get("paper_orders:2:trim_retry") is None
    assert len(_sells(w)) == n0, "Uncertain prior-day leg must NEVER trigger trim retry"
    fail_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_FAILED_ALERT]
    assert len(fail_alerts) == 1
    assert fail_alerts[0]["symbol"] == "2330" and fail_alerts[0]["shares"] == 200
    assert PAST_DAY_ABSENT_REASON in fail_alerts[0]["reason"]


def test_wei_trim_rule4_status_unavailable_blocks_retry_and_alerts():
    """Rule 4 (case c) + Rule 5(b): If gateway status(key) cannot confirm the prior-day leg
    (returns HTTP 503 error), DO NOT send trim retry — emit SELL_TRIM_RETRY_FAILED_ALERT."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    _gw(w, clock=lambda: _tw(NEXT, "08:45")).reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)

    w.status = lambda _key: {"status": "error", "reason": "execution_gateway_status_http_503"}
    w.run(orders, _tw(NEXT, "09:05"))

    assert w.repo.get("paper_orders:2:trim_retry") is None
    assert len(_sells(w)) == 1
    fail_alerts = [d for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_FAILED_ALERT]
    assert len(fail_alerts) == 1
    assert fail_alerts[0]["symbol"] == "2330" and fail_alerts[0]["shares"] == 200
    assert "prior_day_leg_status_unavailable" in fail_alerts[0]["reason"]


# ============================================================================
# CR r6: the retry must hold up when yesterday's fill, today's pace or today's plan is not simple
# ============================================================================


def _close_morning(w: SharedExecutionWorld, day: str) -> None:
    _gw(w, clock=lambda: _tw(day, "08:45")).reconcile_unclosed_legs_after_close(trade_date=day, include_today=False)


@pytest.mark.parametrize("second_filled", [False, True])
def test_cr_r6_every_trim_of_the_day_is_retried(second_filled: bool):
    """Two trims the same day: the unfilled first one counts, not only the last one."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 100, 95.0), _order(3, "sell", 150, 95.0, hhmm="11:00")]
    w.run(orders[:2], _tw(DAY, "10:01"))
    w.run(orders, _tw(DAY, "11:01"))
    first, second = (c[2] for c in _sells(w))
    if second_filled:
        w.fill(3, second, 95.0, "t3")
        w.broker.holdings["2330"] -= second
    _close_morning(w, NEXT)
    for hhmm in ("09:05", "09:06", "13:40"):
        w.run(orders, _tw(NEXT, hhmm))
    assert [(c[0], c[2]) for c in _sells(w)[2:]] == [
        ("paper_orders:3:trim_retry", first if second_filled else first + second)
    ]


def test_cr_r6_slow_retry_day_never_reaches_a_third_day(tmp_path: Path):
    """Retry day too slow to submit: the :sdr: children are still that one retry -> nothing on day 3, one notice."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    r = _RealSubmitHarness(w, tmp_path, 1)
    r.run(orders, _tw(DAY, "10:01"))
    _close_morning(w, NEXT)
    r.rtt = timedelta(milliseconds=400)
    for minute in range(5, 16):
        r.run(orders, _tw(NEXT, f"09:{minute:02d}"))
    r.rtt = timedelta(milliseconds=1)
    r.run(orders, _tw(NEXT, "13:40"))
    placed = len(r.placed)
    for day in (D3, D4):
        for hhmm in ("09:05", "09:06"):
            r.run(orders, _tw(day, hhmm))
    assert len(r.placed) == placed == 1
    assert any(ev == li.SELL_TRIM_RETRY_FAILED_ALERT and d.get("symbol") == "2330" for ev, d in w.warned)


def test_cr_r6_retry_sent_by_a_same_day_child_still_reports_unfilled(tmp_path: Path):
    """The retry's first packet expired and its :sdr: child was sent but did not fill -> failure notice next day."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    r = _RealSubmitHarness(w, tmp_path, 1)
    r.run(orders, _tw(DAY, "10:01"))
    _close_morning(w, NEXT)
    r.rtt = timedelta(milliseconds=400)
    r.run(orders, _tw(NEXT, "09:05"))
    r.rtt = timedelta(milliseconds=1)
    r.run(orders, _tw(NEXT, "09:06"))
    assert len(r.placed) == 2
    _close_morning(w, D3)
    seen = len(w.warned)
    r.run(orders, _tw(D3, "09:05"))
    assert len(r.placed) == 2
    assert [d["shares"] for ev, d in w.warned[seen:] if ev == li.SELL_TRIM_RETRY_FAILED_ALERT] == [200]


def test_cr_r6_unclear_on_the_next_day_is_not_sent_later():
    """Only the NEXT trading day may retry: unclear all day 2, readable on day 3/4 -> still nothing."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    _close_morning(w, NEXT)
    real_status = w.status
    w.status = lambda _key: {"status": "error", "reason": "execution_gateway_status_http_503"}
    w.run(orders, _tw(NEXT, "09:05"))
    w.status = real_status
    for day in (D3, D4):
        w.run(orders, _tw(day, "09:05"))
    assert len(_sells(w)) == 1


@pytest.mark.parametrize("side", ["sell", "buy"])
def test_cr_r6_new_plan_wins_while_the_retry_still_waits(side: str):
    """The retry is recorded but has no quote yet; the new plan arrives first -> the retry is dropped with a notice."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    orders = [BUY_500, _order(2, "sell", 200, 95.0)]
    w.run(orders, _tw(DAY, "10:01"))
    _close_morning(w, NEXT)
    quote = w.broker.deferred_sell_price
    w.broker.deferred_sell_price = lambda _symbol: None
    w.run(orders, _tw(NEXT, "09:05"))
    assert w.repo.get("paper_orders:2:trim_retry")["status"] == "DEFERRED"
    w.broker.deferred_sell_price = quote
    orders.append(_order(3, side, 100, 95.0, day=NEXT, hhmm="09:10"))
    w.run(orders, _tw(NEXT, "09:11"))
    assert w.repo.get("paper_orders:2:trim_retry")["status"] == "BLOCKED"
    assert not any(":trim_retry" in c[0] for c in w.calls)
    assert [d["shares"] for ev, d in w.warned if ev == li.SELL_TRIM_RETRY_SKIPPED_PLAN_ALERT] == [200]


def test_cr_r6_retry_check_does_not_read_every_symbol_ever_sold():
    """This check runs every minute before the exits: its reads must not grow with the Paper history."""
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    history = []
    for i in range(60):
        symbol = str(3000 + i)
        history += [_order(100 + 2 * i, "buy", 100, 10.0, symbol=symbol, day="2026-10-01"),
                    _order(101 + 2 * i, "sell", 100, 10.0, symbol=symbol, day="2026-10-02")]
    reads: list[str] = []
    symbol_rows = w.repo.symbol_rows
    w.repo.symbol_rows = lambda symbol: (reads.append(symbol), symbol_rows(symbol))[1]
    w.run([*history, BUY_500], _tw(DAY, "09:21"))
    assert not [s for s in reads if s.startswith("30")]


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
