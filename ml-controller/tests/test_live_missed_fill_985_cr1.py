"""Card #985 Claude CR r1: counterexamples for missed-fill backfill.

Board + odd legs, several prices, broker history that repeats known fills, a write that dies midway,
a lost submit ack, a failed fill query, and orders the broker list never showed.
"""

from __future__ import annotations

import json as J

import pytest

from test_live_cr_r3_end_to_end import BUY_500, D0, D3, SharedExecutionWorld
from test_live_intake import DAY, NEXT, _order, _tw
from test_live_missed_fill_985 import (
    SCOPE,
    _close_day,
    _load_align_cli,
    _make_gateway,
    _seed_prior_snapshot,
    _std_buy_cash_outflow,
)

from services import live_position_alignment as lpa

FA = f"{DAY}T10:02:15+08:00"


def legs(w):
    return [
        dict(r)
        for r in w.q(
            "SELECT l.broker_order_id b,l.lot_type lt,l.requested_shares r,l.filled_shares f,l.status s,l.last_error e,l.average_fill_price p FROM broker_execution_legs l ORDER BY l.broker_order_id"
        )
    ]


def led(w, s="2330", day=NEXT):
    return w.gw_repo.system_position_ledger(s, today=day, now=_tw(day, "08:50"))


def man(w, boid, sh, held, px=100.0, extra=(), now=None, fa=FA, x=None):
    c = _load_align_cli()
    return c.run_cli(
        [
            "--kind",
            "missed_fill",
            "--broker-order-id",
            boid,
            "--shares",
            str(sh),
            "--price",
            str(px),
            "--filled-at",
            fa,
            "--broker-shares",
            str(held),
            "--symbol",
            "2330",
            "--business-date",
            NEXT,
            "--account-scope",
            SCOPE,
            "--evidence-note",
            "n",
            "--apply",
            *extra,
        ],
        query_fn=w.q,
        execute_fn=x or w.x,
        now=now or _tw(NEXT, "08:50"),
    )


def F(b, sh, px=100.0, seq=None, side="buy", fa=FA):
    return dict(
        broker_order_id=b,
        symbol="2330",
        side=side,
        filled_shares=sh,
        price=px,
        filled_at=fa,
        fill_seq=seq or f"E-{b}-{sh}-{px}",
    )


def buy(sh=500):
    w = SharedExecutionWorld({})
    _seed_prior_snapshot(w, day=D0, cash=1e6, holdings={}, marks={})
    w.run([_order(1, "buy", sh, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    return w


def pre(w, q=None, **k):
    g = _make_gateway(w, day=NEXT, hhmm="08:40", fill_history_query=q, **k)
    return g, g.reconcile_unclosed_legs_after_close(trade_date=NEXT, include_today=False)


def test_cr2_auto_two_legs_buy1500():
    w = buy(1500)
    w.broker.holdings["2330"] = 1500
    g, r = pre(w, lambda **k: [F("BO-1", 1000), F("BO-2", 500)])
    assert led(w)["ledger_shares"] == 1500 and not r["buys_halted"]


def test_cr3_auto_two_legs_sell1500():
    w = SharedExecutionWorld({})
    w.run([_order(1, "buy", 1500, 100.0, day=D0)], _tw(D0, "10:01"))
    w.fill(1, 1000, 100.0, "a")
    w.fill(2, 500, 100.0, "b")
    w.broker.holdings["2330"] = 1500
    w.run([_order(1, "buy", 1500, 100.0, day=D0), _order(2, "sell", 1500, 100.0, day=DAY)], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 0
    g, r = pre(w, lambda **k: [F("BO-3", 1000, side="sell"), F("BO-4", 500, side="sell")])
    assert led(w)["ledger_shares"] == 0 and not r["buys_halted"]


def test_cr4_auto_partial_known_history_returns_all():
    w = buy(500)
    w.fill(1, 200, 100.0, "E1")
    w.broker.holdings["2330"] = 500
    g, r = pre(w, lambda **k: [F("BO-1", 200, seq="E1"), F("BO-1", 300, seq="E2")])
    assert led(w)["ledger_shares"] == 500 and not r["buys_halted"]


def test_cr5_auto_two_tranches_incomplete_is_all_or_nothing():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    g, r = pre(w, lambda **k: [F("BO-1", 200, seq="E1"), F("BO-1", 200, 101.0, seq="E2")])
    l = legs(w)[0]
    assert l["f"] == 0 and l["s"] == "UNKNOWN"


def test_cr6_manual_db_dies_midway_then_rerun_heals():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    pre(w)
    n = [0]

    def x(sql, p=None, t=5.0):
        if "UPDATE broker_execution_legs" in sql and not n[0]:
            n[0] = 1
            raise TimeoutError("d1")
        return w.x(sql, p, t)

    assert man(w, "BO-1", 500, 500, x=x)[0] != 0
    assert man(w, "BO-1", 500, 500)[0] == 0
    assert led(w)["ledger_shares"] == 500


def test_cr6b_auto_db_dies_midway_then_rerun_heals():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    q = lambda **k: [F("BO-1", 500, seq="E1")]
    n = [0]
    ox = w.gw_repo._execute

    def x(sql, p=None, t=5.0):
        if "UPDATE broker_execution_legs" in sql and "completed_at = COALESCE" in sql and not n[0]:
            n[0] = 1
            raise TimeoutError("d1")
        return ox(sql, p, t)

    w.gw_repo._execute = x
    with pytest.raises(TimeoutError):
        pre(w, q)
    pre(w, q)
    assert n[0] == 1 and led(w)["ledger_shares"] == 500


def test_cr12_topup_when_sell_partial_unknown():
    w = SharedExecutionWorld({})
    w.buy_500_clean()
    s = _order(2, "sell", 500, 100.0, day=DAY)
    w.run([BUY_500, s], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 300
    pre(w)
    w.run([BUY_500, s], _tw(NEXT, "09:05"))
    assert [c[2] for c in w.calls if c[1] == "sell"] == [500, 300]


def test_cr13_only_m1c_or_wei_may_backfill():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    pre(w)
    r = man(w, "BO-1", 500, 500, extra=("--actor", "agy-bot"))
    assert r[0] != 0


def also(tmp, rows):
    p = tmp / "also.json"
    p.write_text(J.dumps(rows))
    return ("--also-fills-file", str(p))


def close(w, held, px=100.0, cash=1e6, net=None, day=DAY):
    return _close_day(
        w,
        day=day,
        cash=cash,
        holdings=held,
        marks={"2330": {"price": px, "date": day, "source": "shioaji_snapshot_last_trade"}},
        settlements=[{"date": D3, "net_amount": net}],
    )


def test_cr1_two_legs_manual_close_then_buy(tmp_path):
    w = buy(1500)
    w.broker.holdings["2330"] = 1500
    pre(w)
    ex = also(tmp_path, [dict(broker_order_id="BO-2", shares=500, price=100.0, filled_at=FA)])
    n = len(w.q("select * from broker_execution_events"))
    d = man(w, "BO-1", 1000, 1500, extra=ex)
    assert d[0] == 0
    r = man(w, "BO-1", 1000, 1500, extra=ex)
    assert r[0] == 0 and r[1]["applied"] is False
    assert led(w)["ledger_shares"] == 1500
    net = -(_std_buy_cash_outflow(1000, 100.0) + _std_buy_cash_outflow(500, 100.0))
    c = close(w, {"2330": 1500}, net=net)
    assert c["status"] == "ok"
    w.run(
        [
            _order(1, "buy", 1500, 100.0, day=DAY, hhmm="10:00"),
            _order(2, "buy", 100, 50.0, symbol="2317", day=NEXT, hhmm="09:05"),
        ],
        _tw(NEXT, "09:06"),
    )
    assert any(c[0] == "paper_orders:2" for c in w.calls)


def test_cr14_two_prices_manual(tmp_path):
    w = buy(500)
    w.broker.holdings["2330"] = 500
    pre(w)
    r = man(
        w,
        "BO-1",
        200,
        500,
        px=99.0,
        extra=also(tmp_path, [dict(broker_order_id="BO-1", shares=300, price=101.0, filled_at=FA)]),
    )
    l = legs(w)[0]
    assert l["f"] == 500 and l["s"] == "FILLED" and abs(l["p"] - 100.2) < 1e-9


@pytest.mark.parametrize(
    "rows,why",
    [
        (
            [dict(broker_order_id="BO-2", shares=600, price=100.0, filled_at=FA)],
            "missed_fill_exceeds_requested_shares",
        ),
        (
            [dict(broker_order_id="BO-9", shares=500, price=100.0, filled_at=FA)],
            "missed_fill_broker_order_id_not_found",
        ),
        (
            [dict(broker_order_id="BO-2", shares=400, price=100.0, filled_at=FA)],
            "missed_fill_post_backfill_holdings_mismatch",
        ),
        (
            [dict(broker_order_id="BO-1", shares=500, price=100.0, filled_at=FA)],
            "missed_fill_exceeds_requested_shares",
        ),
        (
            [dict(broker_order_id="BO-1", shares=1000, price=100.0, filled_at=FA)],
            "missed_fill_exceeds_requested_shares",
        ),
    ],
)
def test_cr15_bad_companion_zero_write(tmp_path, rows, why):
    w = buy(1500)
    w.broker.holdings["2330"] = 1500
    pre(w)
    b = len(w.q("select * from broker_execution_events"))
    r = man(w, "BO-1", 1000, 1500, extra=also(tmp_path, rows))
    assert r[0] and r[1]["reason"] == why
    assert len(w.q("select * from broker_execution_events")) == b and all(l["f"] == 0 for l in legs(w))


def test_cr16_client_tag(tmp_path):
    w = SharedExecutionWorld({})
    _seed_prior_snapshot(w, day=D0, cash=1e6, holdings={}, marks={})
    w.mode = "crash_after_claim"
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.mode = "ack"
    w.broker.holdings["2330"] = 500
    pre(w)
    tag = w.q("select client_tag t from broker_execution_legs")[0]["t"]
    a = man(w, "REAL", 500, 500, extra=("--client-tag", tag))
    assert a[0] and a[1]["reason"] == "missed_fill_client_tag_requires_symbol_side_trade_date"
    a = man(w, "REAL", 500, 500, extra=("--client-tag", "zzzzzz", "--side", "buy", "--trade-date", DAY))
    assert a[0]
    a = man(w, "REAL", 500, 500, extra=("--client-tag", tag, "--side", "buy", "--trade-date", DAY))
    assert a[0] == 0
    a = man(w, "REAL", 500, 500, extra=("--client-tag", tag, "--side", "buy", "--trade-date", DAY))
    assert a[0] == 0 and a[1]["idempotent_replay"]
    a = man(w, "OTHER", 500, 500, extra=("--client-tag", tag, "--side", "buy", "--trade-date", DAY))
    assert a[0]
    assert legs(w)[0]["b"] == "REAL" and led(w)["ledger_shares"] == 500
    assert close(w, {"2330": 500}, net=-_std_buy_cash_outflow(500, 100.0))["status"] == "ok"


def test_cr17_auto_two_identical_fills_diff_seq():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    g, r = pre(w, lambda **k: [F("BO-1", 250, seq="E1"), F("BO-1", 250, seq="E2")])
    assert legs(w)[0]["f"] == 500


def test_cr18_auto_one_of_two_orders_bad_zero_write():
    w = buy(1500)
    w.broker.holdings["2330"] = 1500
    g, r = pre(w, lambda **k: [F("BO-1", 1000)])
    assert all(l["f"] == 0 and l["s"] == "UNKNOWN" for l in legs(w)) and r["buys_halted"]
    g, r = pre(w, lambda **k: [F("BO-1", 1000), F("BO-2", 500)])
    assert led(w)["ledger_shares"] == 1500 and not r["buys_halted"]


def test_cr7_auto_bad_time_second_tranche_zero_write():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    pre(w, lambda **k: [F("BO-1", 200, seq="E1"), F("BO-1", 300, seq="E2", fa="bad")])
    assert legs(w)[0]["f"] == 0


def test_cr8_partial_recon_then_auto_avg_and_event_recompute():
    w = buy(500)
    w.recon(1, 200, "PartFilled", avg_price=100.0)
    w.broker.holdings["2330"] = 500
    pre(w, lambda **k: [F("BO-1", 200, 100.0, seq="E1"), F("BO-1", 300, 101.0, seq="E2")])
    l = legs(w)[0]
    assert l["f"] == 500 and abs(l["p"] - 100.6) < 1e-9
    from services.broker_execution_repository import recompute_leg_fills_from_events as rc

    e = rc(w.q("select * from broker_execution_events where broker_order_id='BO-1'"), requested_shares=500)
    assert e["raw_filled_shares"] == 500 and abs(e["average_fill_price"] - 100.6) < 1e-9


def test_cr9_partial_recon_then_manual_recompute_and_crash_each_write(tmp_path):
    from services.broker_execution_repository import recompute_leg_fills_from_events as rc

    for k in range(6):
        w = buy(500)
        w.recon(1, 200, "PartFilled", avg_price=100.0)
        w.broker.holdings["2330"] = 500
        pre(w)
        n = [0]

        def x(sql, p=None, t=5.0):
            n[0] += 1
            if n[0] == k + 1:
                raise TimeoutError("d1")
            return w.x(sql, p, t)

        a = man(w, "BO-1", 300, 500, px=101.0, x=x)
        b = man(w, "BO-1", 300, 500, px=101.0)
        l = legs(w)[0]
        assert b[0] == 0 and l["f"] == 500 and abs(l["p"] - 100.6) < 1e-9
        assert w.q("SELECT status FROM broker_execution_intents")[0]["status"] == "FILLED"
        e = rc(w.q("select * from broker_execution_events where broker_order_id='BO-1'"), requested_shares=500)
        assert e["raw_filled_shares"] == 500 and abs(e["average_fill_price"] - 100.6) < 1e-9


def test_cr10_query_fail_same_holdings_stays_unknown():
    w = buy(500)

    def q(**k):
        raise TimeoutError("x")

    g, r = pre(w, q)
    assert r["buys_halted"] and legs(w)[0]["s"] == "UNKNOWN"
    w.run(
        [
            _order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00"),
            _order(2, "buy", 100, 50.0, symbol="2317", day=NEXT, hhmm="09:05"),
        ],
        _tw(NEXT, "09:06"),
    )
    assert not any(c[0] == "paper_orders:2" for c in w.calls)
    g, r = pre(w, lambda **k: [])
    assert legs(w)[0]["s"] == "CANCELLED"


def test_cr11_same_day_unseen_then_auto():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    g = _make_gateway(w, day=DAY, hhmm="13:36")
    r = g.reconcile_unclosed_legs_after_close(trade_date=DAY, include_today=True)
    assert not r["finalized_legs"] and r["buys_halted"]
    pre(w, lambda **k: [F("BO-1", 500)])
    assert led(w)["ledger_shares"] == 500


def test_cr19_sell_two_legs_never_resell():
    o1 = _order(1, "buy", 1500, 100.0, day=D0)
    w = SharedExecutionWorld({})
    w.run([o1], _tw(D0, "10:01"))
    w.fill(1, 1000, 100.0, "a")
    w.fill(2, 500, 100.0, "b")
    w.broker.holdings["2330"] = 1500
    s = _order(2, "sell", 1500, 100.0, day=DAY)
    w.run([o1, s], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 0
    pre(w)
    w.run([o1, s], _tw(NEXT, "09:05"))
    assert len([c for c in w.calls if c[1] == "sell"]) == 1
    pre(w, lambda **k: [F("BO-3", 1000, side="sell"), F("BO-4", 500, side="sell")])
    w.run([o1, s], _tw(NEXT, "09:10"))
    w.run([o1, s], _tw(D3, "09:10"))
    assert len([c for c in w.calls if c[1] == "sell"]) == 1


def test_cr20_align_kind_missed_fill_blocked():
    w = buy(500)
    with pytest.raises(ValueError):
        lpa.align_ledger_with_broker(
            w.q,
            w.x,
            {"2330": 500},
            actor="m1-c",
            reason="x",
            wei_approval={"approved_by": "Wei", "verbatim_text": "x"},
            evidence_sha256="c" * 64,
            alignment_kind="missed_fill",
        )


def test_cr21_two_legs_manual_dies_between_fills_then_rerun(tmp_path):
    w = buy(1500)
    w.broker.holdings["2330"] = 1500
    pre(w)
    ex = also(tmp_path, [dict(broker_order_id="BO-2", shares=500, price=100.0, filled_at=FA)])
    n = [0]

    def x(sql, p=None, t=5.0):
        if "INSERT INTO broker_execution_events" in sql:
            n[0] += 1
            if n[0] == 2:
                raise TimeoutError("d1")
        return w.x(sql, p, t)

    assert man(w, "BO-1", 1000, 1500, extra=ex, x=x)[0] != 0
    assert man(w, "BO-1", 1000, 1500, extra=ex)[0] == 0
    assert led(w)["ledger_shares"] == 1500


def test_cr22_auto_bad_fee_second_tranche_zero_write():
    w = buy(500)
    w.broker.holdings["2330"] = 500
    pre(w, lambda **k: [F("BO-1", 200, seq="E1"), {**F("BO-1", 300, seq="E2"), "fee": "x"}])
    assert legs(w)[0]["f"] == 0 and legs(w)[0]["s"] == "UNKNOWN"


def test_cr23_overfill_rejected_by_the_writer_itself():
    w = buy(500)
    res = lpa.record_missed_fill(
        w.q,
        w.x,
        broker_order_id="BO-1",
        shares=600,
        price=100.0,
        filled_at=FA,
        actor="m1-c",
        evidence_note="n",
        business_date=NEXT,
        now=_tw(NEXT, "08:50"),
    )
    assert res["reason"] == "missed_fill_exceeds_requested_shares" and legs(w)[0]["f"] == 0
