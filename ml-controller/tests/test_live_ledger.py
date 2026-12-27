"""R18 / NEW-H1g: flow-adjusted Live NAV, drawdown and the immutable ledger."""

from __future__ import annotations

import ast
import hashlib
import json
import re
import sqlite3
from pathlib import Path

import pytest

from services.live_account_snapshot import build_observation
from services.live_ledger import LiveLedger, account_holdings, account_nav, build_daily_snapshot, pending_settlement_total

ROOT = Path(__file__).resolve().parents[2]
SCOPE = "live:sinopac:" + "f" * 64
EVIDENCE = "e" * 64
SESSION = {"timezone": "Asia/Taipei", "continuous_open": "09:00", "continuous_close": "13:30", "deferred_sell_release": "09:05"}


def _ledger():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript((ROOT / "worker/domain-migrations/execution/0007_live_ledger.sql").read_text())

    def query(sql, params, timeout):
        return [dict(row) for row in conn.execute(sql, params).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params)
        conn.commit()

    return LiveLedger(query=query, execute=execute), conn


def _seal(payload: dict) -> dict:
    body = {k: v for k, v in payload.items() if k != "sha256"}
    digest = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()
    return {**body, "sha256": digest}


def _observation(day, cash, positions=(), settlements=(), *, observed_at=None):
    return _seal({
        "schema_version": "live-account-observation-v1", "account_scope": SCOPE,
        "observed_at": observed_at or f"{day}T06:00:00+00:00", "bank_balance": cash,
        "positions": [{"symbol": s, "shares": n, "direction": "Buy"} for s, n in positions],
        "settlements": [{"date": d, "net_amount": a} for d, a in settlements],
    })


def _mark(day, price):
    return {"price": price, "date": day, "source": "twse_close"}


def test_deposit_is_not_a_gain_and_drawdown_tracks_the_return_index():
    first = build_daily_snapshot(observation=_observation("2026-12-10", 100_000), business_date="2026-12-10",
                                 marks={}, net_external_flow=100_000, previous=None, session_close=SESSION)
    assert (first["nav"], first["return_index"], first["drawdown"]) == (100_000, 1.0, 0.0)
    # Day 2: Wei deposits 50,000 and the account is otherwise flat.
    second = build_daily_snapshot(observation=_observation("2026-12-11", 150_000), business_date="2026-12-11",
                                  marks={}, net_external_flow=50_000, previous=first, session_close=SESSION)
    assert second["return_index"] == pytest.approx(1.0) and second["drawdown"] == 0.0
    # Day 3: a 10% loss on 150,000 then a 20,000 withdrawal.
    third = build_daily_snapshot(observation=_observation("2026-12-14", 115_000), business_date="2026-12-14",
                                 marks={}, net_external_flow=-20_000, previous=second, session_close=SESSION)
    assert third["return_index"] == pytest.approx(0.9)
    assert third["drawdown"] == pytest.approx(-0.1)
    assert third["peak_return_index"] == pytest.approx(1.0)


def test_nav_uses_dated_marks_and_pending_settlements_only():
    obs = _observation("2026-12-10", 50_000, positions=[("2330", 37), ("6488", 0)],
                       settlements=[("2026-12-09", -999), ("2026-12-10", -5), ("2026-12-12", -40_000)])
    assert pending_settlement_total(obs, "2026-12-10") == -40_000
    snap = build_daily_snapshot(observation=obs, business_date="2026-12-10",
                                marks={"2330": _mark("2026-12-10", 1000)}, net_external_flow=0, previous=None,
                                session_close=SESSION)
    assert snap["positions_value"] == 37_000
    assert snap["nav"] == 50_000 - 40_000 + 37_000
    assert snap["marks"] == {"2330": {"price": 1000.0, "date": "2026-12-10", "source": "twse_close"}}


def test_intraday_observation_before_session_close_is_rejected_for_daily_snapshot():
    # CR r1 F3 reproduction: 09:05 TW observation with 40k same-day settlement not yet debited
    # would inflate NAV to 140k (return_index=1.4) and poison peak_return_index permanently.
    intraday = _observation(
        "2026-12-10",
        140_000,
        settlements=[("2026-12-10", -40_000)],
        observed_at="2026-12-10T09:05:00+08:00",
    )
    with pytest.raises(ValueError, match="before_session_close"):
        build_daily_snapshot(
            observation=intraday,
            business_date="2026-12-10",
            marks={},
            net_external_flow=100_000,
            previous=None,
            session_close=SESSION,
        )
    # 1 second before close is still rejected.
    before_close = _observation("2026-12-10", 100_000, observed_at="2026-12-10T13:29:59+08:00")
    with pytest.raises(ValueError, match="before_session_close"):
        build_daily_snapshot(
            observation=before_close,
            business_date="2026-12-10",
            marks={},
            net_external_flow=100_000,
            previous=None,
            session_close="13:30",
        )
    # Exactly at close (or after close) succeeds for both session dict and HH:MM string.
    at_close = _observation("2026-12-10", 100_000, observed_at="2026-12-10T13:30:00+08:00")
    snap = build_daily_snapshot(
        observation=at_close,
        business_date="2026-12-10",
        marks={},
        net_external_flow=100_000,
        previous=None,
        session_close="13:30",
    )
    assert snap["nav"] == 100_000
    # Caller-supplied close time must be valid (no hardcoded fallback).
    for bad_session in ("", "25:00", {"timezone": "UTC", "continuous_close": "13:30"}, {"timezone": "Asia/Taipei"}):
        with pytest.raises(ValueError, match="session_close_invalid"):
            build_daily_snapshot(
                observation=at_close,
                business_date="2026-12-10",
                marks={},
                net_external_flow=100_000,
                previous=None,
                session_close=bad_session,  # type: ignore[arg-type]
            )


def test_tampered_observation_cash_or_positions_fails_sha256_recompute():
    # CR r1 F3: _verified_positions must recompute sha256, not just check 64-hex format.
    genuine = build_observation(
        scope=SCOPE,
        request_id="obs-real-1",
        balance={"acc_balance": 100_000, "date": "2026-12-10 14:00:00", "errmsg": ""},
        positions=[{"id": "p1", "code": "2330", "quantity": 100, "direction": "Buy", "cond": "Cash"}],
        settlements=[],
        observed_at="2026-12-10T06:00:00+00:00",
    )
    # Authentic observation passes all three consumers.
    assert account_holdings(genuine, "2026-12-10")["cash"] == 100_000
    assert account_nav(genuine, "2026-12-10", {"2330": _mark("2026-12-10", 1000)})["nav"] == 200_000
    snap = build_daily_snapshot(
        observation=genuine,
        business_date="2026-12-10",
        marks={"2330": _mark("2026-12-10", 1000)},
        net_external_flow=200_000,
        previous=None,
        session_close=SESSION,
    )
    assert snap["nav"] == 200_000

    # Tampering bank_balance while keeping the original 64-hex sha256 MUST fail closed.
    tampered_cash = {**genuine, "bank_balance": 999_999.0}
    with pytest.raises(ValueError, match="integrity_failed"):
        account_holdings(tampered_cash, "2026-12-10")
    with pytest.raises(ValueError, match="integrity_failed"):
        account_nav(tampered_cash, "2026-12-10", {"2330": _mark("2026-12-10", 1000)})
    with pytest.raises(ValueError, match="integrity_failed"):
        build_daily_snapshot(
            observation=tampered_cash,
            business_date="2026-12-10",
            marks={"2330": _mark("2026-12-10", 1000)},
            net_external_flow=200_000,
            previous=None,
            session_close=SESSION,
        )

    # Tampering positions also fails closed.
    tampered_pos = {**genuine, "positions": [{**genuine["positions"][0], "shares": 999}]}
    with pytest.raises(ValueError, match="integrity_failed"):
        account_nav(tampered_pos, "2026-12-10", {"2330": _mark("2026-12-10", 1000)})


def test_a_snapshot_values_an_untraded_holding_at_todays_contract_reference_price():
    """Wei 10/30: the daily snapshot takes the same marks as the intake (Q1), labelled by source."""
    from services.live_market import MARK_SOURCE, REFERENCE_MARK_SOURCE
    obs = _observation("2026-12-10", 50_000, positions=[("2330", 10), ("6488", 20)])
    marks = {"2330": {"price": 1000.0, "date": "2026-12-10", "source": MARK_SOURCE},
             "6488": {"price": 50.0, "date": "2026-12-10", "source": REFERENCE_MARK_SOURCE}}
    snap = build_daily_snapshot(observation=obs, business_date="2026-12-10", marks=marks,
                                net_external_flow=0, previous=None, session_close=SESSION)
    assert snap["nav"] == 50_000 + 10_000 + 1_000 and snap["marks"] == marks
    stale = {**marks, "6488": {**marks["6488"], "date": "2026-12-09"}}  # a table from another day: no mark
    with pytest.raises(ValueError, match="live_ledger_mark_missing:6488"):
        build_daily_snapshot(observation=obs, business_date="2026-12-10", marks=stale, net_external_flow=0,
                             previous=None, session_close=SESSION)


@pytest.mark.parametrize("marks", [{}, {"2330": _mark("2026-12-09", 1000)}, {"2330": {"price": 0, "date": "2026-12-10", "source": "x"}},
                                   {"2330": {"price": 1000, "date": "2026-12-10", "source": ""}}])
def test_missing_stale_or_unsourced_marks_fail_closed(marks):
    obs = _observation("2026-12-10", 50_000, positions=[("2330", 37)])
    with pytest.raises(ValueError):
        build_daily_snapshot(observation=obs, business_date="2026-12-10", marks=marks, net_external_flow=0,
                             previous=None, session_close=SESSION)


def test_observation_scope_schema_date_and_hash_are_required():
    base = _observation("2026-12-10", 1)
    for change in ({"account_scope": "paper:1"}, {"schema_version": "x"}, {"sha256": ""},
                   {"observed_at": "2026-12-09T06:00:00+00:00"}, {"observed_at": "2026-12-10T06:00:00"}):
        mutated = _seal({**base, **change}) if "sha256" not in change else {**base, **change}
        with pytest.raises(ValueError):
            build_daily_snapshot(observation=mutated, business_date="2026-12-10",
                                 marks={}, net_external_flow=0, previous=None, session_close=SESSION)
    short = _seal({**base, "positions": [{"symbol": "2330", "shares": 1, "direction": "Sell"}]})
    with pytest.raises(ValueError, match="direction"):
        build_daily_snapshot(observation=short, business_date="2026-12-10",
                             marks={"2330": _mark("2026-12-10", 1)}, net_external_flow=0, previous=None,
                             session_close=SESSION)


def test_previous_snapshot_must_be_earlier_same_scope_and_positive():
    first = build_daily_snapshot(observation=_observation("2026-12-10", 100), business_date="2026-12-10",
                                 marks={}, net_external_flow=100, previous=None, session_close=SESSION)
    for previous in ({**first, "business_date": "2026-12-11"}, {**first, "account_scope": "live:sinopac:other"},
                     {**first, "nav": 0}):
        with pytest.raises(ValueError):
            build_daily_snapshot(observation=_observation("2026-12-11", 100), business_date="2026-12-11",
                                 marks={}, net_external_flow=0, previous=previous, session_close=SESSION)
    with pytest.raises(ValueError, match="return_not_positive"):
        build_daily_snapshot(observation=_observation("2026-12-11", 10), business_date="2026-12-11",
                             marks={}, net_external_flow=50, previous=first, session_close=SESSION)


def test_cash_flows_are_idempotent_signed_and_immutable():
    ledger, conn = _ledger()
    flow = dict(flow_id="dep-1", account_scope=SCOPE, flow_date="2026-12-10", kind="deposit",
                amount=100_000, source="wei_manual", evidence_sha256=EVIDENCE)
    first = ledger.record_cash_flow(**flow)
    assert ledger.record_cash_flow(**flow) == first
    with pytest.raises(ValueError, match="conflict"):
        ledger.record_cash_flow(**{**flow, "amount": 1})
    for bad in ({"kind": "deposit", "amount": -1}, {"kind": "withdrawal", "amount": 1}, {"amount": 0},
                {"source": "paper"}, {"evidence_sha256": "x"}, {"account_scope": "paper:1"}):
        with pytest.raises(ValueError):
            ledger.record_cash_flow(**{**flow, "flow_id": "f2", **bad})
    ledger.record_cash_flow(**{**flow, "flow_id": "wd-1", "kind": "withdrawal", "amount": -30_000})
    assert ledger.net_flow(SCOPE, "2026-12-10", after=None) == 70_000
    # Another account's flows never count.
    other = "live:sinopac:" + "0" * 64
    ledger.record_cash_flow(**{**flow, "flow_id": "other-1", "account_scope": other})
    assert ledger.net_flow(SCOPE, "2026-12-10", after=None) == 70_000
    assert ledger.net_flow(SCOPE, "2026-12-10", after="2026-12-09") == 70_000
    with pytest.raises(ValueError, match="window"):
        ledger.net_flow(SCOPE, "2026-12-10", after="2026-12-10")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("UPDATE live_cash_flows_v1 SET amount=1")


def _deposit(ledger, flow_id, day, amount):
    return ledger.record_cash_flow(flow_id=flow_id, account_scope=SCOPE, flow_date=day, kind="deposit",
                                   amount=amount, source="wei_manual", evidence_sha256=EVIDENCE)


def test_weekend_deposit_between_snapshots_is_not_a_gain():
    ledger, _ = _ledger()
    _deposit(ledger, "initial", "2026-12-11", 100_000)
    friday = build_daily_snapshot(observation=_observation("2026-12-11", 100_000), business_date="2026-12-11",
                                  marks={}, net_external_flow=100_000, previous=None, session_close=SESSION)
    ledger.append_snapshot(friday)
    ledger.record_cash_flow(flow_id="sat-dep", account_scope=SCOPE, flow_date="2026-12-12", kind="deposit",
                            amount=50_000, source="wei_manual", evidence_sha256=EVIDENCE)
    previous = ledger.previous_snapshot(SCOPE, "2026-12-14")
    flow = ledger.net_flow(SCOPE, "2026-12-14", after=previous["business_date"])
    monday = build_daily_snapshot(observation=_observation("2026-12-14", 150_000), business_date="2026-12-14",
                                  marks={}, net_external_flow=flow, previous=previous, session_close=SESSION)
    assert flow == 50_000 and monday["return_index"] == pytest.approx(1.0) and monday["drawdown"] == 0.0
    ledger.append_snapshot(monday)
    # A flow back-dated into a closed day would never enter any return index.
    with pytest.raises(ValueError, match="already_closed"):
        ledger.record_cash_flow(flow_id="late", account_scope=SCOPE, flow_date="2026-12-12", kind="deposit",
                                amount=1, source="wei_manual", evidence_sha256=EVIDENCE)


def test_peak_follows_a_new_high_and_drawdown_measures_from_it():
    first = build_daily_snapshot(observation=_observation("2026-12-10", 100), business_date="2026-12-10",
                                 marks={}, net_external_flow=100, previous=None, session_close=SESSION)
    high = build_daily_snapshot(observation=_observation("2026-12-11", 120), business_date="2026-12-11",
                                marks={}, net_external_flow=0, previous=first, session_close=SESSION)
    assert high["peak_return_index"] == pytest.approx(1.2) and high["drawdown"] == 0.0
    low = build_daily_snapshot(observation=_observation("2026-12-14", 90), business_date="2026-12-14",
                               marks={}, net_external_flow=0, previous=high, session_close=SESSION)
    assert low["peak_return_index"] == pytest.approx(1.2) and low["drawdown"] == pytest.approx(-0.25)


def test_snapshot_append_verifies_payload_and_refuses_a_different_rewrite():
    ledger, _ = _ledger()
    _deposit(ledger, "initial", "2026-12-10", 100)
    snap = build_daily_snapshot(observation=_observation("2026-12-10", 100), business_date="2026-12-10",
                                marks={}, net_external_flow=100, previous=None, session_close=SESSION)
    assert ledger.append_snapshot(snap) == snap
    assert ledger.append_snapshot(snap) == snap
    assert ledger.previous_snapshot(SCOPE, "2026-12-11")["payload_sha256"] == snap["payload_sha256"]
    with pytest.raises(ValueError, match="integrity"):
        ledger.append_snapshot({**snap, "nav": 1})
    other = build_daily_snapshot(observation=_observation("2026-12-10", 200), business_date="2026-12-10",
                                 marks={}, net_external_flow=100, previous=None, session_close=SESSION)
    with pytest.raises(RuntimeError, match="conflict"):
        ledger.append_snapshot(other)


def test_live_ledger_module_never_touches_paper_tables():
    for name in ("live_ledger.py", "live_account_snapshot.py", "execution_submission_control.py"):
        source = (ROOT / "ml-controller/services" / name).read_text()
        tree = ast.parse(source)
        strings = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)]
        sql = " ".join(text for text in strings if re.search(r"\b(SELECT|INSERT|UPDATE|DELETE)\b", text))
        assert not re.search(r"\b(FROM|INTO|UPDATE|JOIN)\s+paper_", sql, re.I), name
        assert "D1DataDomain.PAPER" not in source


def test_flow_window_boundaries_and_the_closed_day_are_exact():
    ledger, _ = _ledger()
    _deposit(ledger, "d1", "2026-12-10", 100_000)
    first = build_daily_snapshot(observation=_observation("2026-12-10", 100_000), business_date="2026-12-10",
                                 marks={}, net_external_flow=ledger.net_flow(SCOPE, "2026-12-10", after=None),
                                 previous=None, session_close=SESSION)
    ledger.append_snapshot(first)
    # A flow dated on the closed day itself is refused, not silently moved.
    with pytest.raises(ValueError, match="already_closed"):
        _deposit(ledger, "same-day", "2026-12-10", 5)
    _deposit(ledger, "d2", "2026-12-11", 7)
    # Flows on the previous snapshot's day are outside (after, business_date].
    assert ledger.net_flow(SCOPE, "2026-12-11", after="2026-12-10") == 7
    assert ledger.net_flow(SCOPE, "2026-12-11", after=None) == 100_007


@pytest.mark.parametrize("bad", ["20261212", "2026-W50-6", "2026-12-1", "2026-12-12T00:00:00", ""])
def test_only_strict_iso_days_reach_the_text_compared_columns(bad):
    ledger, conn = _ledger()
    with pytest.raises(ValueError, match="invalid"):
        _deposit(ledger, "x", bad, 1)
    with pytest.raises(ValueError, match="invalid"):
        ledger.net_flow(SCOPE, bad, after=None)
    with pytest.raises(ValueError, match="invalid"):
        ledger.net_flow(SCOPE, "2026-12-14", after=bad or "x")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("INSERT INTO live_cash_flows_v1 VALUES ('raw',?,'20261212','deposit',1,'wei_manual',?,'t')",
                     [SCOPE, EVIDENCE])


def test_a_flow_recorded_after_the_snapshot_read_its_window_blocks_the_append():
    ledger, _ = _ledger()
    _deposit(ledger, "d1", "2026-12-10", 100)
    snap = build_daily_snapshot(observation=_observation("2026-12-10", 100), business_date="2026-12-10",
                                marks={}, net_external_flow=ledger.net_flow(SCOPE, "2026-12-10", after=None),
                                previous=None, session_close=SESSION)
    _deposit(ledger, "late", "2026-12-10", 50)  # lands between the read and the append
    with pytest.raises(RuntimeError, match="flow_changed"):
        ledger.append_snapshot(snap)
    assert ledger.previous_snapshot(SCOPE, "2026-12-11") is None


def test_snapshots_chain_to_their_previous_and_never_reset_or_backfill():
    ledger, _ = _ledger()
    _deposit(ledger, "d1", "2026-12-10", 100)
    first = build_daily_snapshot(observation=_observation("2026-12-10", 100), business_date="2026-12-10",
                                 marks={}, net_external_flow=100, previous=None, session_close=SESSION)
    ledger.append_snapshot(first)
    loss = build_daily_snapshot(observation=_observation("2026-12-11", 80), business_date="2026-12-11",
                                marks={}, net_external_flow=0, previous=ledger.previous_snapshot(SCOPE, "2026-12-11"),
                                session_close=SESSION)
    assert loss["previous_payload_sha256"] == first["payload_sha256"]
    ledger.append_snapshot(loss)
    # A caller that forgets the previous would reset index and peak to 1 and erase the drawdown.
    reset = build_daily_snapshot(observation=_observation("2026-12-14", 80), business_date="2026-12-14",
                                 marks={}, net_external_flow=0, previous=None, session_close=SESSION)
    with pytest.raises(RuntimeError, match="previous_mismatch"):
        ledger.append_snapshot(reset)
    # Backfilling an earlier day once a later one exists is refused.
    early = build_daily_snapshot(observation=_observation("2026-12-09", 100), business_date="2026-12-09",
                                 marks={}, net_external_flow=0, previous=None, session_close=SESSION)
    with pytest.raises(RuntimeError, match="out_of_order"):
        ledger.append_snapshot(early)
    # Replaying a stored snapshot stays idempotent even after later days exist.
    assert ledger.append_snapshot(first) == first
    with pytest.raises(ValueError, match="unverified"):
        build_daily_snapshot(observation=_observation("2026-12-14", 80), business_date="2026-12-14", marks={},
                             net_external_flow=0, previous={**loss, "payload_sha256": None}, session_close=SESSION)


def test_previous_snapshot_lookup_and_flow_amounts_are_strict():
    ledger, conn = _ledger()
    with pytest.raises(ValueError, match="invalid"):
        ledger.previous_snapshot(SCOPE, "20261212")
    with pytest.raises(ValueError, match="whole_twd"):
        _deposit(ledger, "frac", "2026-12-10", 100.5)
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("INSERT INTO live_cash_flows_v1 VALUES ('raw',?,'2026-12-10','deposit',0.5,'wei_manual',?,'t')",
                     [SCOPE, EVIDENCE])


def test_split_broker_rows_of_one_symbol_add_up():
    day = "2026-12-10"
    out = account_nav(_observation(day, 1000, positions=[("2330", 1000), ("2330", 37)]), day, {"2330": _mark(day, 10.0)})
    assert out["holdings"] == {"2330": 1037} and out["nav"] == 1000 + 10_370


def test_an_intraday_reader_also_counts_a_settlement_due_that_day():
    obs = {"settlements": [{"date": "2026-12-10", "net_amount": -60_000}, {"date": "2026-12-11", "net_amount": -5}]}
    assert pending_settlement_total(obs, "2026-12-10") == -5
    assert pending_settlement_total(obs, "2026-12-10", include_business_date=True) == -60_005


def test_account_holdings_need_no_marks_but_a_verified_observation():
    obs = _observation("2026-12-10", 500_000, positions=[("2330", 1000), ("2330", 500), ("2317", 0)],
                       settlements=[("2026-12-11", -120_000)])
    got = account_holdings(obs, "2026-12-10")
    assert got == {"cash": 500_000.0, "unsettled": -120_000.0, "holdings": {"2330": 1500}}
    with pytest.raises(ValueError, match="live_ledger_mark_missing:2330"):
        account_nav(obs, "2026-12-10", {})
    for bad in ({"sha256": ""}, {"observed_at": "2026-12-09T06:00:00+00:00"}, {"schema_version": "x"}):
        mutated = _seal({**obs, **bad}) if "sha256" not in bad else {**obs, **bad}
        with pytest.raises(ValueError):
            account_holdings(mutated, "2026-12-10")
    with pytest.raises(ValueError, match="direction_unsupported"):
        account_holdings(_seal({**obs, "positions": [{"symbol": "2330", "shares": 1, "direction": "Sell"}]}), "2026-12-10")


def test_cash_dividend_is_recorded_immutable_and_excluded_from_net_external_flow():
    """Card #160 (12/26 09:23 TW): cash_dividend records broker dividends for cash reconciliation,
    is NOT an external flow, and counts toward portfolio return in TWR."""
    ledger, conn = _ledger()
    _deposit(ledger, "dep-init", "2026-12-10", 100_000)
    day1 = build_daily_snapshot(
        observation=_observation("2026-12-10", 100_000),
        business_date="2026-12-10",
        marks={},
        net_external_flow=ledger.net_flow(SCOPE, "2026-12-10", after=None),
        previous=None,
        session_close=SESSION,
    )
    ledger.append_snapshot(day1)

    # Validation: cash_dividend requires whole-TWD amount > 0.
    for bad_amount in (0, -500, 12.5):
        with pytest.raises(ValueError):
            ledger.record_cash_flow(
                flow_id=f"div-bad-{bad_amount}",
                account_scope=SCOPE,
                flow_date="2026-12-11",
                kind="cash_dividend",
                amount=bad_amount,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            )

    # Day 2: 5,000 TWD cash dividend credited to bank balance (no external deposit/withdrawal).
    div = ledger.record_cash_flow(
        flow_id="div-2330-20261211",
        account_scope=SCOPE,
        flow_date="2026-12-11",
        kind="cash_dividend",
        amount=5_000,
        source="broker_statement",
        evidence_sha256=EVIDENCE,
    )
    # Idempotent on flow_id; conflict on different amount.
    assert ledger.record_cash_flow(
        flow_id="div-2330-20261211",
        account_scope=SCOPE,
        flow_date="2026-12-11",
        kind="cash_dividend",
        amount=5_000,
        source="broker_statement",
        evidence_sha256=EVIDENCE,
    ) == div
    with pytest.raises(ValueError, match="conflict"):
        ledger.record_cash_flow(
            flow_id="div-2330-20261211",
            account_scope=SCOPE,
            flow_date="2026-12-11",
            kind="cash_dividend",
            amount=6_000,
            source="broker_statement",
            evidence_sha256=EVIDENCE,
        )

    # Excluded from net_flow (external flows only), exposed via cash_dividends_total & list_cash_flows.
    assert ledger.net_flow(SCOPE, "2026-12-11", after="2026-12-10") == 0.0
    assert ledger.cash_dividends_total(SCOPE, "2026-12-11", after="2026-12-10") == 5_000.0
    assert [r["flow_id"] for r in ledger.list_cash_flows(SCOPE, "2026-12-11", kinds=("cash_dividend",))] == ["div-2330-20261211"]
    assert [r["flow_id"] for r in ledger.list_cash_flows(SCOPE, "2026-12-11", kinds=("deposit", "withdrawal"))] == ["dep-init"]
    assert [r["flow_id"] for r in ledger.list_cash_flows(SCOPE, "2026-12-11")] == ["dep-init", "div-2330-20261211"]

    # TWR treats the +5,000 cash dividend as a +5% portfolio return (return_index = 1.05).
    day2 = build_daily_snapshot(
        observation=_observation("2026-12-11", 105_000),
        business_date="2026-12-11",
        marks={},
        net_external_flow=ledger.net_flow(SCOPE, "2026-12-11", after="2026-12-10"),
        previous=day1,
        session_close=SESSION,
    )
    assert day2["net_external_flow"] == 0.0
    assert day2["return_index"] == pytest.approx(1.05)
    # CR r3 F3: appending with stale expected_cash_dividends=0 MUST fail closed!
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(day2)
    assert ledger.append_snapshot(
        day2,
        expected_cash_dividends=ledger.cash_dividends_total(SCOPE, "2026-12-11", after="2026-12-10"),
    ) == day2

    # CR r2 R5: Post-close cash_dividend on an already-closed day MUST be refused
    # (live_cash_flow_date_already_closed); late payouts must be recorded on the next open trading day.
    with pytest.raises(ValueError, match="already_closed"):
        ledger.record_cash_flow(
            flow_id="div-late-reconcile",
            account_scope=SCOPE,
            flow_date="2026-12-11",
            kind="cash_dividend",
            amount=1_200,
            source="wei_manual",
            evidence_sha256=EVIDENCE,
        )
    next_open_div = ledger.record_cash_flow(
        flow_id="div-next-open",
        account_scope=SCOPE,
        flow_date="2026-12-14",
        kind="cash_dividend",
        amount=1_200,
        source="wei_manual",
        evidence_sha256=EVIDENCE,
    )
    assert next_open_div["amount"] == 1_200
    assert ledger.cash_dividends_total(SCOPE, "2026-12-14", after="2026-12-11") == 1_200.0
    assert ledger.net_flow(SCOPE, "2026-12-14", after="2026-12-11") == 0.0
    with pytest.raises(ValueError, match="already_closed"):
        _deposit(ledger, "late-dep", "2026-12-11", 1_000)

    # Immutable at SQLite trigger layer.
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("UPDATE live_cash_flows_v1 SET amount=999 WHERE flow_id='div-2330-20261211'")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("DELETE FROM live_cash_flows_v1 WHERE flow_id='div-2330-20261211'")


def test_commission_rebate_is_recorded_immutable_and_excluded_from_net_external_flow():
    """Card #160 (12/26 11:52 TW): commission_rebate records broker monthly commission rebates
    for cash reconciliation, is NOT an external flow, and counts toward portfolio return in TWR."""
    ledger, conn = _ledger()
    _deposit(ledger, "dep-init", "2026-12-10", 100_000)
    day1 = build_daily_snapshot(
        observation=_observation("2026-12-10", 100_000),
        business_date="2026-12-10",
        marks={},
        net_external_flow=ledger.net_flow(SCOPE, "2026-12-10", after=None),
        previous=None,
        session_close=SESSION,
    )
    ledger.append_snapshot(day1)

    # Validation: commission_rebate requires whole-TWD amount > 0.
    for bad_amount in (0, -200, 15.5):
        with pytest.raises(ValueError):
            ledger.record_cash_flow(
                flow_id=f"rebate-bad-{bad_amount}",
                account_scope=SCOPE,
                flow_date="2026-12-11",
                kind="commission_rebate",
                amount=bad_amount,
                source="broker_statement",
                evidence_sha256=EVIDENCE,
            )

    # Day 2: 2,000 TWD broker commission rebate credited to bank balance.
    rebate = ledger.record_cash_flow(
        flow_id="rebate-20261211",
        account_scope=SCOPE,
        flow_date="2026-12-11",
        kind="commission_rebate",
        amount=2_000,
        source="broker_statement",
        evidence_sha256=EVIDENCE,
    )
    assert ledger.record_cash_flow(
        flow_id="rebate-20261211",
        account_scope=SCOPE,
        flow_date="2026-12-11",
        kind="commission_rebate",
        amount=2_000,
        source="broker_statement",
        evidence_sha256=EVIDENCE,
    ) == rebate
    with pytest.raises(ValueError, match="conflict"):
        ledger.record_cash_flow(
            flow_id="rebate-20261211",
            account_scope=SCOPE,
            flow_date="2026-12-11",
            kind="commission_rebate",
            amount=2_500,
            source="broker_statement",
            evidence_sha256=EVIDENCE,
        )

    # Excluded from net_flow and cash_dividends_total; exposed via commission_rebates_total & list_cash_flows.
    assert ledger.net_flow(SCOPE, "2026-12-11", after="2026-12-10") == 0.0
    assert ledger.cash_dividends_total(SCOPE, "2026-12-11", after="2026-12-10") == 0.0
    assert ledger.commission_rebates_total(SCOPE, "2026-12-11", after="2026-12-10") == 2_000.0
    assert [r["flow_id"] for r in ledger.list_cash_flows(SCOPE, "2026-12-11", kinds=("commission_rebate",))] == ["rebate-20261211"]
    assert [r["flow_id"] for r in ledger.list_cash_flows(SCOPE, "2026-12-11", kinds=("deposit", "withdrawal"))] == ["dep-init"]

    # TWR treats the +2,000 commission rebate as a +2% portfolio return (return_index = 1.02).
    day2 = build_daily_snapshot(
        observation=_observation("2026-12-11", 102_000),
        business_date="2026-12-11",
        marks={},
        net_external_flow=ledger.net_flow(SCOPE, "2026-12-11", after="2026-12-10"),
        previous=day1,
        session_close=SESSION,
    )
    assert day2["net_external_flow"] == 0.0
    assert day2["return_index"] == pytest.approx(1.02)
    # CR r3 F3: appending with stale expected_commission_rebates=0 MUST fail closed!
    with pytest.raises(RuntimeError, match="live_snapshot_flow_changed"):
        ledger.append_snapshot(day2)
    assert ledger.append_snapshot(
        day2,
        expected_commission_rebates=ledger.commission_rebates_total(SCOPE, "2026-12-11", after="2026-12-10"),
    ) == day2

    # CR r2 R5: Post-close commission_rebate on an already-closed day MUST be refused
    # (live_cash_flow_date_already_closed); late rebates must be recorded on the next open trading day.
    with pytest.raises(ValueError, match="already_closed"):
        ledger.record_cash_flow(
            flow_id="rebate-late-reconcile",
            account_scope=SCOPE,
            flow_date="2026-12-11",
            kind="commission_rebate",
            amount=350,
            source="wei_manual",
            evidence_sha256=EVIDENCE,
        )
    next_open_rebate = ledger.record_cash_flow(
        flow_id="rebate-next-open",
        account_scope=SCOPE,
        flow_date="2026-12-14",
        kind="commission_rebate",
        amount=350,
        source="wei_manual",
        evidence_sha256=EVIDENCE,
    )
    assert next_open_rebate["amount"] == 350
    assert ledger.commission_rebates_total(SCOPE, "2026-12-14", after="2026-12-11") == 350.0
    assert ledger.net_flow(SCOPE, "2026-12-14", after="2026-12-11") == 0.0
    with pytest.raises(ValueError, match="already_closed"):
        _deposit(ledger, "late-dep-rebate", "2026-12-11", 1_000)

    # Immutable at SQLite trigger layer.
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("UPDATE live_cash_flows_v1 SET amount=999 WHERE flow_id='rebate-20261211'")
    with pytest.raises(sqlite3.DatabaseError):
        conn.execute("DELETE FROM live_cash_flows_v1 WHERE flow_id='rebate-20261211'")
