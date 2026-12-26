"""R17: durable pause/resume chain, gateway leg boundary, fail-closed reads (fake broker only)."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from services.execution_submission_control import (
    D1SubmissionControl,
    OPEN,
    PAUSED,
    SubmissionControlConflict,
    row_sha256,
)
from services.finlab_execution_gateway import LiveSubmissionBlocked, PersistentFinlabExecutionGateway
from test_finlab_execution_gateway import Repository, _env

MIGRATION = Path(__file__).resolve().parents[2] / "worker/domain-migrations/execution/0005_live_submission_control.sql"
NOW = datetime(2026, 12, 9, 1, 0, tzinfo=timezone.utc)
RECEIPT = "a" * 64


def _approval_env(**overrides):
    values = {
        "LIVE_TRADING_APPROVAL_SCOPE": "wei-live-2026-12",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": (NOW + timedelta(days=7)).isoformat(),
        "LIVE_GATE_RECEIPT_SHA256": RECEIPT,
    }
    values.update(overrides)
    return values


def _control(env=None, now=NOW):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.executescript(MIGRATION.read_text())

    def query(sql, params, timeout):
        return [dict(row) for row in conn.execute(sql, params).fetchall()]

    def execute(sql, params, timeout):
        conn.execute(sql, params)
        conn.commit()
        return {"success": True}

    clock = {"now": now}
    control = D1SubmissionControl(query=query, execute=execute,
                                  env=_approval_env() if env is None else env, now=lambda: clock["now"])
    return control, conn, clock


def _resume(control, **overrides):
    args = {"request_id": "resume-1", "actor": "admin:wei", "reason": "R4 gate passed",
            "approval_scope": "wei-live-2026-12",
            "approval_expires_at": (NOW + timedelta(days=7)).isoformat(),
            "gate_receipt_sha256": RECEIPT}
    args.update(overrides)
    return control.resume(**args)


def test_live_starts_paused_from_the_migration_seed():
    control, _, _ = _control()
    state = control.state()
    assert state["status"] == PAUSED and state["reason"] == "paused" and state["durable_pause"] is True
    assert state["receipt"]["request_id"] == "initial_seed"
    assert state["receipt"]["sha256"] == row_sha256(control._chain()[-1])


def test_no_receipt_carries_the_approval_values():
    control, _, _ = _control()
    opened = _resume(control)
    paused = control.pause(request_id="p-1", actor="wei", reason="stop")
    for receipt in (opened["receipt"], opened["resume_receipt"], paused["receipt"], control.state()["receipt"]):
        assert set(receipt) == {"sequence", "action", "request_id", "actor", "created_at", "previous_sha256", "sha256"}
    text = repr((opened, paused, control.state()))
    assert "approval_scope" not in text and "gate_receipt_sha256" not in text and "approval_expires_at" not in text
    assert control.closed_reason() == "live_submission_paused:paused"


def test_resume_needs_matching_scope_expiry_and_gate_receipt_then_pause_closes_again():
    control, conn, _ = _control()
    for bad in ({"approval_scope": "other"}, {"gate_receipt_sha256": "b" * 64},
                {"gate_receipt_sha256": "not-a-sha"},
                {"approval_expires_at": (NOW + timedelta(days=8)).isoformat()}):
        with pytest.raises(SubmissionControlConflict):
            _resume(control, **bad)
    assert control.state()["status"] == PAUSED
    opened = _resume(control)
    assert opened["status"] == OPEN and opened["resume_receipt"]["action"] == "resume"
    assert control.closed_reason() is None
    # Replaying the same resume adds nothing; a second resume while open is refused.
    assert _resume(control)["resume_receipt"] == opened["resume_receipt"]
    with pytest.raises(SubmissionControlConflict, match="not_paused"):
        _resume(control, request_id="resume-2")
    paused = control.pause(request_id="pause-1", actor="admin:wei", reason="return to paper")
    assert paused["status"] == PAUSED and paused["existing_orders_and_positions"] == "preserved"
    # Replaying the exact same request_id is idempotent (no new row).
    replay = control.pause(request_id="pause-1", actor="admin:wei", reason="return to paper")
    assert replay["receipt"] == paused["receipt"]
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == 3
    # Clicking stop again with a new request_id while already paused writes a new pause row.
    again = control.pause(request_id="pause-2", actor="admin:wei", reason="second click")
    assert again["status"] == PAUSED and again["receipt"]["action"] == "pause"
    assert again["receipt"]["sequence"] == 4
    assert again["receipt"]["previous_sha256"] == paused["receipt"]["sha256"]
    assert conn.execute("SELECT COUNT(*) FROM live_submission_control_v1").fetchone()[0] == 4
    with pytest.raises(SubmissionControlConflict, match="reused"):
        _resume(control, request_id="pause-1")


@pytest.mark.parametrize("env", [
    _approval_env(LIVE_TRADING_APPROVAL_SCOPE=""),
    _approval_env(LIVE_GATE_RECEIPT_SHA256=""),
    _approval_env(LIVE_TRADING_APPROVAL_EXPIRES_AT=""),
])
def test_resume_refused_when_any_deployed_approval_value_is_missing(env):
    control, _, _ = _control(env=env)
    with pytest.raises(SubmissionControlConflict):
        _resume(control, approval_scope=env["LIVE_TRADING_APPROVAL_SCOPE"] or "x",
                approval_expires_at=env["LIVE_TRADING_APPROVAL_EXPIRES_AT"] or (NOW + timedelta(days=7)).isoformat(),
                gate_receipt_sha256=env["LIVE_GATE_RECEIPT_SHA256"] or RECEIPT)
    assert control.state()["status"] == PAUSED


def test_expired_approval_cannot_resume_and_an_open_state_closes_at_expiry():
    expired = _approval_env(LIVE_TRADING_APPROVAL_EXPIRES_AT=(NOW - timedelta(seconds=1)).isoformat())
    control, _, _ = _control(env=expired)
    with pytest.raises(SubmissionControlConflict, match="expired"):
        _resume(control, approval_expires_at=expired["LIVE_TRADING_APPROVAL_EXPIRES_AT"])
    control, _, clock = _control()
    _resume(control)
    clock["now"] = NOW + timedelta(days=7)
    assert control.state()["reason"] == "live_approval_expired"
    assert control.closed_reason() is not None


@pytest.mark.parametrize("key,value", [
    ("LIVE_GATE_RECEIPT_SHA256", "c" * 64),
    ("LIVE_TRADING_APPROVAL_SCOPE", "wei-live-other"),
    # A shortened expiry must take effect even though the stored row allows longer.
    ("LIVE_TRADING_APPROVAL_EXPIRES_AT", (NOW + timedelta(days=1)).isoformat()),
])
def test_env_drift_after_resume_reads_as_lapsed_not_durably_paused(key, value):
    env = _approval_env()
    control, _, _ = _control(env=env)
    _resume(control)
    assert control.state()["status"] == OPEN
    env[key] = value
    assert control.state() | {"receipt": None} == {
        "status": PAUSED, "reason": "live_approval_changed_since_resume", "receipt": None,
        "durable_pause": False, "policy": "stop_new_live_orders_preserve_broker_lifecycle_v1"}
    assert control.closed_reason() is not None
    # The lapsed resume is not a stop: a pause still writes a durable row.
    paused = control.pause(request_id="pause-after-lapse", actor="admin", reason="stop")
    assert paused["receipt"]["action"] == "pause" and control.state()["durable_pause"] is True


def test_non_hex_gate_receipt_in_env_never_opens():
    bad = "z" * 64
    env = _approval_env(LIVE_GATE_RECEIPT_SHA256=bad)
    control, conn, _ = _control(env=env)
    with pytest.raises(SubmissionControlConflict, match="gate_receipt_invalid"):
        _resume(control, gate_receipt_sha256=bad)
    # Even a row written out of band with that receipt reads closed.
    seed = dict(conn.execute("SELECT * FROM live_submission_control_v1").fetchone())
    row = {"sequence": 2, "action": "resume", "request_id": "oob", "actor": "x", "reason": "x",
           "approval_scope": env["LIVE_TRADING_APPROVAL_SCOPE"],
           "approval_expires_at": env["LIVE_TRADING_APPROVAL_EXPIRES_AT"], "gate_receipt_sha256": bad,
           "created_at": NOW.isoformat(), "previous_sha256": seed["row_sha256"]}
    row["row_sha256"] = row_sha256(row)
    conn.execute(f"INSERT INTO live_submission_control_v1 ({','.join(row)}) VALUES ({','.join('?' * len(row))})",
                 list(row.values()))
    assert control.state()["reason"] == "live_approval_env_invalid"


def test_chain_that_does_not_start_with_a_pause_never_opens():
    control, conn, _ = _control()
    conn.execute("DROP TRIGGER live_submission_control_v1_no_delete")
    conn.execute("DROP TRIGGER live_submission_control_v1_append_only")
    conn.execute("DELETE FROM live_submission_control_v1")
    env = _approval_env()
    row = {"sequence": 1, "action": "resume", "request_id": "forged", "actor": "x", "reason": "x",
           "approval_scope": env["LIVE_TRADING_APPROVAL_SCOPE"],
           "approval_expires_at": env["LIVE_TRADING_APPROVAL_EXPIRES_AT"], "gate_receipt_sha256": RECEIPT,
           "created_at": NOW.isoformat(), "previous_sha256": "0" * 64}
    row["row_sha256"] = row_sha256(row)
    conn.execute(f"INSERT INTO live_submission_control_v1 ({','.join(row)}) VALUES ({','.join('?' * len(row))})",
                 list(row.values()))
    assert control.state()["reason"] == "live_submission_control_seed_invalid"
    assert control.closed_reason() is not None


def test_replaying_a_superseded_command_is_a_conflict_not_a_receipt():
    control, _, _ = _control()
    _resume(control)
    control.pause(request_id="pause-1", actor="admin", reason="stop")
    _resume(control, request_id="resume-2")
    assert control.state()["status"] == OPEN
    # A retried old pause must not report "paused" while Live is open.
    with pytest.raises(SubmissionControlConflict, match="superseded"):
        control.pause(request_id="pause-1", actor="admin", reason="stop")
    control.pause(request_id="pause-3", actor="admin", reason="stop")
    # Nor may a retried old resume report a resume while Live is paused.
    with pytest.raises(SubmissionControlConflict, match="superseded"):
        _resume(control, request_id="resume-2")
    assert control.state()["status"] == PAUSED


def test_tampered_empty_or_unreadable_chain_fails_closed():
    control, conn, _ = _control()
    _resume(control)
    # Simulate an out-of-band edit (triggers dropped) that rewrites history.
    conn.execute("DROP TRIGGER live_submission_control_v1_no_update")
    conn.execute("UPDATE live_submission_control_v1 SET reason='edited' WHERE sequence=2")
    assert control.state()["reason"] == "live_submission_control_chain_invalid"
    assert control.closed_reason() is not None
    empty, conn2, _ = _control()
    conn2.execute("DROP TRIGGER live_submission_control_v1_no_delete")
    conn2.execute("DELETE FROM live_submission_control_v1")
    assert empty.state()["reason"] == "live_submission_control_empty"
    broken, conn3, _ = _control()
    conn3.close()
    assert broken.state()["reason"] == "live_submission_control_unavailable"
    with pytest.raises(Exception):
        broken.pause(request_id="p", actor="a", reason="r")


def _submit(gateway, side="buy", *, expires_at=None):
    return gateway.submit_leg(
        symbol="4953",
        side=side,
        quantity=209,
        price=142,
        odd_lot=True,
        exchange="TSE",
        client_tag="ABC123",
        expires_at=expires_at if expires_at is not None else datetime(2099, 1, 1, tzinfo=timezone.utc),
    )


def test_gateway_blocks_every_side_while_paused_without_broker_login():
    control, _, _ = _control()
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control)
    for side in ("buy", "sell"):
        with pytest.raises(LiveSubmissionBlocked, match="live_submission_paused:paused"):
            _submit(gateway, side)
    assert not gateway._started  # No broker login just to reject an order.


def test_pause_between_legs_blocks_later_legs_and_keeps_reconciling():
    control, _, _ = _control()
    _resume(control)
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control)
    gateway._started, gateway._connected = True, True
    placed = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "existing-order"
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
    gateway._trade_cache_degraded = lambda: False
    assert _submit(gateway) == "existing-order"
    control.pause(request_id="pause-1", actor="admin", reason="return to paper")
    for side in ("buy", "sell"):
        with pytest.raises(LiveSubmissionBlocked, match="paused"):
            _submit(gateway, side)
    assert len(placed) == 1
    # The pause never closes the broker session; fills for the earlier order still arrive.
    assert gateway._started and gateway._connected and not gateway._stop.is_set()
    gateway._on_fill(type("Fill", (), {"org_event": {
        "trade_id": "existing-order", "order_lot": "IntradayOdd", "quantity": 209,
    }})())
    assert gateway._events.get_nowait()[0] == "DEAL_CALLBACK"


def test_pause_landing_during_reconciliation_blocks_the_leg():
    control, _, _ = _control()
    _resume(control)
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control)
    gateway._started, gateway._connected = True, True
    placed = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "order"
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
    gateway._trade_cache_degraded = lambda: True
    gateway.reconcile_once = lambda: control.pause(request_id="p-mid", actor="admin", reason="stop")
    with pytest.raises(LiveSubmissionBlocked, match="paused"):
        _submit(gateway)
    assert placed == []


def test_pause_landing_during_broker_login_blocks_the_leg():
    control, _, _ = _control()
    _resume(control)
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control)
    placed = []

    def login():
        control.pause(request_id="p-login", actor="admin", reason="stop")
        gateway._started, gateway._connected = True, True

    gateway.ensure_started = login
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "order"
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
    gateway._trade_cache_degraded = lambda: False
    with pytest.raises(LiveSubmissionBlocked, match="paused"):
        _submit(gateway)
    assert placed == []


def test_durable_pause_is_false_when_open_or_unreadable():
    control, _, _ = _control()
    _resume(control)
    assert control.state()["status"] == OPEN and control.state()["durable_pause"] is False
    broken, conn, _ = _control()
    conn.close()
    assert broken.state()["durable_pause"] is False


def test_unreadable_control_blocks_gateway():
    class Broken:
        def closed_reason(self):
            raise RuntimeError("d1 down")

    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=Broken())
    with pytest.raises(LiveSubmissionBlocked, match="control_unavailable"):
        _submit(gateway)


def test_default_control_requires_execution_domain_without_legacy_fallback():
    control = D1SubmissionControl(env={})
    assert control._query.__self__.domain.value == "execution"
    assert control._query.__self__.require_specific is True


def test_f2_d1_429_fails_closed_single_attempt_without_retry_storm(monkeypatch):
    """CR r1 F2: submission path tries ONCE with <=2s timeout; D1 429 blocks fast with 0 orders sent."""
    from services import d1_client

    monkeypatch.setenv("CF_D1_EXECUTION_DB_ID", "exec-db-id")
    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "tok")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "acct")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "legacy")
    monkeypatch.setattr(d1_client, "pooled_http_client", lambda module=None: None)
    monkeypatch.setattr(d1_client.time, "sleep", lambda _: (_ for _ in ()).throw(AssertionError("must not sleep/retry")))

    attempts: list[float] = []

    class FakeResp:
        status_code = 429
        text = '{"errors":[{"code":7429,"message":"D1 DB is overloaded"}]}'
        headers: dict[str, str] = {}
        content = b"{}"

    class FakeHttpx:
        RequestError = Exception

        @staticmethod
        def post(url, headers, json, timeout):
            attempts.append(timeout)
            return FakeResp()

    monkeypatch.setattr(d1_client, "httpx", FakeHttpx)

    alerts: list[dict] = []
    control = D1SubmissionControl(env=_approval_env(), alert_sender=alerts.append)
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control)
    placed: list[dict] = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "should-not-place"

    with pytest.raises(LiveSubmissionBlocked, match="live_submission_control_unavailable"):
        _submit(gateway, "buy")

    assert placed == [], "0 orders must be placed when D1 returns 429"
    assert len(attempts) == 1, f"submission path must make exactly 1 attempt (got {len(attempts)})"
    assert 1.0 <= attempts[0] <= 2.0, f"submission path timeout must be 1-2s (got {attempts[0]})"
    assert len(alerts) == 1, "unreadable control record blocking order must emit 1 Discord alert"


def test_f2_ui_read_retains_retries_while_submit_caps_at_one():
    """CR r1 F2: admin UI state() keeps default retries; closed_reason() caps max_attempts=1."""
    seen: list[tuple[float, int | None]] = []

    def query(sql, params, timeout, *, max_attempts=None):
        seen.append((timeout, max_attempts))
        raise RuntimeError("d1 busy")

    control = D1SubmissionControl(query=query, execute=lambda *a, **k: {}, env=_approval_env())
    control.state()
    control.closed_reason()
    assert seen[0] == (5.0, None)
    assert seen[1][1] == 1 and 1.0 <= seen[1][0] <= 2.0


def test_f2_order_expiring_during_control_read_blocks_before_place_order():
    """CR r1 F2: re-check order expiry AFTER reading control state and BEFORE place_order -> 0 orders sent."""
    clock = {"now": NOW}
    expires_at = NOW + timedelta(seconds=2)

    class SlowOpenControl:
        def closed_reason(self):
            # Simulate control read taking 3 seconds, crossing expires_at.
            clock["now"] = clock["now"] + timedelta(seconds=3)
            return None

    gateway = PersistentFinlabExecutionGateway(
        Repository(),
        env=_env(),
        submission_control=SlowOpenControl(),
        now=lambda: clock["now"],
    )
    gateway._started, gateway._connected = True, True
    placed: list[dict] = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "order-stale"
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
    gateway._trade_cache_degraded = lambda: False

    with pytest.raises(LiveSubmissionBlocked, match="execution_packet_expired_before_place_order"):
        gateway.submit_leg(
            symbol="4953",
            side="buy",
            quantity=209,
            price=142,
            odd_lot=True,
            exchange="TSE",
            client_tag="ABC123",
            expires_at=expires_at,
        )
    assert placed == [], "0 orders must be sent when packet expires during control read"


def test_wei_aq_unreadable_control_emits_discord_alert_no_account_or_amount_and_dedupes_10m():
    """Wei 12/25 AQ (Card #160): unreadable control -> 0 orders sent, 1 alert with buy/sell counts,
    zero account numbers or amounts, deduped once per 10 minutes per trading day per reason."""
    alerts: list[dict] = []
    clock = {"now": datetime(2026, 12, 25, 1, 10, tzinfo=timezone.utc)}  # 09:10 TW

    def failing_query(sql, params, timeout, *, max_attempts=None):
        raise RuntimeError("d1 connection refused")

    env = {
        **_approval_env(),
        "SHIOAJI_ACCOUNT_ID": "SECRET-ACCT-99887766",
    }
    control = D1SubmissionControl(
        query=failing_query,
        execute=lambda *a, **k: {},
        env=env,
        now=lambda: clock["now"],
        alert_sender=alerts.append,
    )
    gateway = PersistentFinlabExecutionGateway(
        Repository(),
        env={**_env(), "SHIOAJI_ACCOUNT_ID": "SECRET-ACCT-99887766"},
        submission_control=control,
        now=lambda: clock["now"],
    )
    placed: list[dict] = []
    gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "never"

    # 1) First unreadable block on a buy order -> 0 orders sent, 1 alert emitted.
    future_exp = clock["now"] + timedelta(minutes=30)
    with pytest.raises(LiveSubmissionBlocked, match="live_submission_control_unavailable"):
        gateway.submit_leg(
            symbol="2330",
            side="buy",
            quantity=209,
            price=142.5,
            odd_lot=True,
            exchange="TSE",
            client_tag="ABC123",
            expires_at=future_exp,
            trading_date="2026-12-25",
        )
    assert placed == []
    assert len(alerts) == 1
    first_desc = alerts[0]["embeds"][0]["description"]
    assert "買單 `1` 筆" in first_desc and "賣單 `0` 筆" in first_desc
    assert "2026-12-25" in first_desc
    assert "live_submission_control_unavailable" in first_desc
    # Must NEVER contain account numbers, amounts, prices, or dollar figures.
    serialized = repr(alerts[0])
    for forbidden in ("SECRET-ACCT-99887766", "live:sinopac:", "142.5", "209", "29782", "$", "2330"):
        assert forbidden not in serialized, f"alert must not leak {forbidden!r}"

    # 2) Same-side repeat within 10 minutes -> still 0 orders, NO 2nd alert (accumulated).
    clock["now"] = clock["now"] + timedelta(minutes=9, seconds=59)
    with pytest.raises(LiveSubmissionBlocked, match="live_submission_control_unavailable"):
        gateway.submit_leg(
            symbol="2330",
            side="buy",
            quantity=100,
            price=142.5,
            odd_lot=True,
            exchange="TSE",
            client_tag="DEF456",
            expires_at=future_exp,
            trading_date="2026-12-25",
        )
    assert placed == []
    assert len(alerts) == 1, "same trading day + same reason + same side within 10 minutes must dedupe"

    # 3) Different reason within 10 minutes on same trading day -> emits a new alert (with batch counts).
    assert control.notify_blocked_if_unreadable(
        "live_submission_paused:live_submission_control_timeout",
        buy_count=3,
        sell_count=2,
        trading_date="2026-12-25",
    ) is True
    assert len(alerts) == 2
    assert "買單 `3` 筆" in alerts[1]["embeds"][0]["description"]
    assert "賣單 `2` 筆" in alerts[1]["embeds"][0]["description"]

    # 4) After 10 minutes (>= 600s) for original reason -> emits again with accumulated buy count (1 suppressed + 1 new = 2).
    clock["now"] = clock["now"] + timedelta(seconds=1)  # total 10m00s since alert #1
    with pytest.raises(LiveSubmissionBlocked, match="live_submission_control_unavailable"):
        gateway.submit_leg(
            symbol="2330",
            side="buy",
            quantity=100,
            price=142.5,
            odd_lot=True,
            exchange="TSE",
            client_tag="GHI789",
            expires_at=future_exp,
            trading_date="2026-12-25",
        )
    assert len(alerts) == 3
    assert "買單 `2` 筆" in alerts[2]["embeds"][0]["description"]
    assert "賣單 `0` 筆" in alerts[2]["embeds"][0]["description"]

    # 5) Next trading day even 1 minute later -> emits again.
    clock["now"] = clock["now"] + timedelta(minutes=1)
    assert control.notify_blocked_if_unreadable(
        "live_submission_paused:live_submission_control_unavailable",
        buy_count=1,
        sell_count=1,
        trading_date="2026-12-26",
    ) is True
    assert len(alerts) == 4

    # 6) Normal durable pause does NOT trigger an unreadable-control alert.
    assert control.notify_blocked_if_unreadable("live_submission_paused:paused", buy_count=1, sell_count=0) is False
    assert len(alerts) == 4


def _extract_alert_counts(alert: dict) -> tuple[int, int]:
    import re

    desc = alert["embeds"][0]["description"]
    buy_m = re.search(r"買單 `(\d+)` 筆", desc)
    sell_m = re.search(r"賣單 `(\d+)` 筆", desc)
    assert buy_m and sell_m, desc
    return int(buy_m.group(1)), int(sell_m.group(1))


def test_cr_r2_f2_split_buy_sell_dedup_and_accumulated_counts():
    """CR r2 F2 reproduction: unreadable control blocks 1 buy, 3 sells, 1 buy, then 10 min later 1 buy
    -> blocked sells appear immediately and emitted alerts accurately report total 3 buys and 3 sells."""
    alerts: list[dict] = []
    clock = {"now": datetime(2026, 12, 26, 1, 10, tzinfo=timezone.utc)}  # 09:10 TW

    def failing_query(sql, params, timeout, *, max_attempts=None):
        raise RuntimeError("d1 unavailable")

    control = D1SubmissionControl(
        query=failing_query,
        execute=lambda *a, **k: {},
        env=_approval_env(),
        now=lambda: clock["now"],
        alert_sender=alerts.append,
    )
    gateway = PersistentFinlabExecutionGateway(
        Repository(),
        env=_env(),
        submission_control=control,
        now=lambda: clock["now"],
    )
    future_exp = clock["now"] + timedelta(hours=1)

    def block(side: str, tag: str) -> None:
        with pytest.raises(LiveSubmissionBlocked, match="live_submission_control_unavailable"):
            gateway.submit_leg(
                symbol="2330",
                side=side,
                quantity=100,
                price=142.0,
                odd_lot=True,
                exchange="TSE",
                client_tag=tag,
                expires_at=future_exp,
                trading_date="2026-12-26",
            )

    # 1 buy -> emits immediately (alert #1: 1 buy, 0 sell)
    block("buy", "BUY001")
    assert len(alerts) == 1
    assert _extract_alert_counts(alerts[0]) == (1, 0)

    # 3 sells right after (<10m) -> first sell MUST emit immediately (not suppressed by buy window!)
    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL001")
    assert len(alerts) == 2, "first blocked sell must emit immediately despite recent buy alert"
    assert _extract_alert_counts(alerts[1]) == (0, 1)

    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL002")
    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL003")
    assert len(alerts) == 2, "subsequent sells within 10m dedup window accumulate"

    # 1 more buy within 10m -> suppressed and accumulated
    clock["now"] += timedelta(seconds=5)
    block("buy", "BUY002")
    assert len(alerts) == 2

    # 10 minutes after first buy -> 1 buy arrives, emits accumulated suppressed buys & sells
    clock["now"] = datetime(2026, 12, 26, 1, 20, tzinfo=timezone.utc)
    block("buy", "BUY003")
    assert len(alerts) == 3
    assert _extract_alert_counts(alerts[2]) == (2, 2)

    total_buys = sum(_extract_alert_counts(a)[0] for a in alerts)
    total_sells = sum(_extract_alert_counts(a)[1] for a in alerts)
    assert (total_buys, total_sells) == (3, 3)


def test_cr_r2_f2_failed_send_and_unset_webhook_preserve_counts_and_log_error(caplog):
    """CR r2 F2: send failure preserves accumulated counts (no reset to 0) and logs logger.error without secrets."""
    clock = {"now": datetime(2026, 12, 26, 1, 10, tzinfo=timezone.utc)}
    emitted: list[dict] = []
    should_fail = {"flag": True}

    def flaky_sender(payload: dict) -> bool:
        if should_fail["flag"]:
            return False
        emitted.append(payload)
        return True

    control = D1SubmissionControl(
        query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
        execute=lambda *a, **k: {},
        env={**_approval_env(), "SHIOAJI_ACCOUNT_ID": "SECRET-99999"},
        now=lambda: clock["now"],
        alert_sender=flaky_sender,
    )

    with caplog.at_level("ERROR", logger="services.execution_submission_control"):
        assert control.notify_blocked_if_unreadable(
            "live_submission_paused:live_submission_control_unavailable",
            side="buy",
            trading_date="2026-12-26",
        ) is False
        assert control.notify_blocked_if_unreadable(
            "live_submission_paused:live_submission_control_unavailable",
            side="sell",
            trading_date="2026-12-26",
        ) is False
    error_lines = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert len(error_lines) >= 2
    assert all("SECRET-99999" not in line for line in error_lines)

    # Next attempt succeeds and reports BOTH previously failed counts plus the new one.
    should_fail["flag"] = False
    assert control.notify_blocked_if_unreadable(
        "live_submission_paused:live_submission_control_unavailable",
        side="buy",
        trading_date="2026-12-26",
    ) is True
    assert len(emitted) == 1
    assert _extract_alert_counts(emitted[0]) == (2, 1)

    # Unset DISCORD_WEBHOOK_URL writes at least one logger.error line without leaking secrets.
    caplog.clear()
    no_webhook = D1SubmissionControl(
        query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
        execute=lambda *a, **k: {},
        env={**_approval_env(), "DISCORD_WEBHOOK_URL": "", "SHIOAJI_ACCOUNT_ID": "SECRET-99999"},
        now=lambda: clock["now"],
    )
    with caplog.at_level("ERROR", logger="services.execution_submission_control"):
        assert no_webhook.notify_blocked_if_unreadable(
            "live_submission_paused:live_submission_control_unavailable",
            side="buy",
            trading_date="2026-12-26",
        ) is False
    unset_errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert any("DISCORD_WEBHOOK_URL" in line for line in unset_errors)
    assert all("SECRET-99999" not in line for line in unset_errors)


def test_submit_leg_requires_valid_expires_at():
    """submit_leg requires expires_at and rejects invalid/naive values before placing an order."""
    control, _, _ = _control()
    _resume(control)
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), submission_control=control, now=lambda: NOW)
    gateway._started, gateway._connected = True, True
    gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
    gateway._trade_cache_degraded = lambda: False
    gateway._place_direct = lambda **kwargs: pytest.fail("must not place order without valid expires_at")

    with pytest.raises(TypeError):
        gateway.submit_leg(  # type: ignore[call-arg]
            symbol="4953", side="buy", quantity=100, price=142, odd_lot=True, exchange="TSE", client_tag="ABC123"
        )
    for bad in ("", "not-a-timestamp", datetime(2099, 1, 1)):  # naive datetime has no tzinfo
        with pytest.raises(LiveSubmissionBlocked, match="execution_packet_expired_before_place_order"):
            gateway.submit_leg(
                symbol="4953",
                side="buy",
                quantity=100,
                price=142,
                odd_lot=True,
                exchange="TSE",
                client_tag="ABC123",
                expires_at=bad,
            )
