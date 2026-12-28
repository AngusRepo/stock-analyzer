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
    SubmissionControlAlerter,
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
    genesis_pause = control.state()["last_pause_at"]
    assert control.state() | {"receipt": None} == {
        "status": PAUSED, "reason": "live_approval_changed_since_resume", "receipt": None,
        "durable_pause": False, "policy": "stop_new_live_orders_preserve_broker_lifecycle_v1",
        "last_pause_at": genesis_pause}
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
    assert gateway.flush_alerts(timeout=1.0) is True
    gateway.close()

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
    assert gateway.flush_alerts(timeout=1.0) is True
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
    assert gateway.flush_alerts(timeout=1.0) is True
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
    assert gateway.flush_alerts(timeout=1.0) is True
    gateway.close()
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
    assert gateway.flush_alerts(timeout=1.0) is True
    assert len(alerts) == 1
    assert _extract_alert_counts(alerts[0]) == (1, 0)

    # 3 sells right after (<10m) -> first sell MUST emit immediately (not suppressed by buy window!)
    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL001")
    assert gateway.flush_alerts(timeout=1.0) is True
    assert len(alerts) == 2, "first blocked sell must emit immediately despite recent buy alert"
    assert _extract_alert_counts(alerts[1]) == (0, 1)

    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL002")
    clock["now"] += timedelta(seconds=5)
    block("sell", "SEL003")
    assert gateway.flush_alerts(timeout=1.0) is True
    assert len(alerts) == 2, "subsequent sells within 10m dedup window accumulate"

    # 1 more buy within 10m -> suppressed and accumulated
    clock["now"] += timedelta(seconds=5)
    block("buy", "BUY002")
    assert gateway.flush_alerts(timeout=1.0) is True
    assert len(alerts) == 2

    # 10 minutes after first buy -> 1 buy arrives, emits accumulated suppressed buys & sells
    clock["now"] = datetime(2026, 12, 26, 1, 20, tzinfo=timezone.utc)
    block("buy", "BUY003")
    assert gateway.flush_alerts(timeout=1.0) is True
    gateway.close()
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
        alerter=SubmissionControlAlerter(now=lambda: clock["now"]),
    )
    with caplog.at_level("ERROR", logger="services.execution_submission_control"):
        assert no_webhook.notify_blocked_if_unreadable(
            "live_submission_paused:live_submission_control_unavailable",
            side="buy",
            trading_date="2026-12-26",
        ) is False
    unset_errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
    assert any(
        "DISCORD_WEBHOOK_URL" in line
        and "live_submission_control_unavailable" in line
        and "buys=1" in line
        and "sells=0" in line
        for line in unset_errors
    ), unset_errors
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


class _SlowDiscordServer:
    """Minimal local TCP HTTP server simulating 5s stalls and 1-byte/sec drips."""

    def __init__(self, *, mode: str, delay_seconds: float = 5.0, drip_bytes: int = 6):
        import socket
        import threading

        self.mode = mode
        self.delay_seconds = delay_seconds
        self.drip_bytes = drip_bytes
        self.received: list[dict] = []
        self.received_event = threading.Event()
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(8)
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}/webhook"
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        import json
        import threading
        import time

        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            def _handle(c) -> None:
                try:
                    c.settimeout(2.0)
                    raw = b""
                    while b"\r\n\r\n" not in raw:
                        chunk = c.recv(4096)
                        if not chunk:
                            break
                        raw += chunk
                    head, _, body = raw.partition(b"\r\n\r\n")
                    content_length = 0
                    for line in head.decode("latin1", errors="ignore").split("\r\n"):
                        if line.lower().startswith("content-length:"):
                            content_length = int(line.split(":", 1)[1].strip())
                    while len(body) < content_length:
                        chunk = c.recv(4096)
                        if not chunk:
                            break
                        body += chunk
                    if body:
                        self.received.append(json.loads(body[:content_length].decode("utf-8")))
                        self.received_event.set()
                    if self.mode == "stall":
                        self._stop.wait(self.delay_seconds)
                        if not self._stop.is_set():
                            c.sendall(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    elif self.mode == "drip_body":
                        c.sendall(
                            f"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {self.drip_bytes}\r\nConnection: close\r\n\r\n".encode()
                        )
                        for _ in range(self.drip_bytes):
                            if self._stop.wait(1.0):
                                break
                            c.sendall(b"x")
                    elif self.mode == "drip_headers":
                        c.sendall(b"HTTP/1.1 200 OK\r\n")
                        for idx in range(self.drip_bytes):
                            if self._stop.wait(1.0):
                                break
                            c.sendall(f"X-Drip-{idx}: 1\r\n".encode())
                        if not self._stop.is_set():
                            c.sendall(b"Content-Length: 0\r\nConnection: close\r\n\r\n")
                    else:
                        time.sleep(self.delay_seconds)
                        c.sendall(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                except OSError:
                    pass
                finally:
                    try:
                        c.close()
                    except OSError:
                        pass

            threading.Thread(target=_handle, args=(conn,), daemon=True).start()

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=1.0)


@pytest.mark.parametrize("mode", ["stall", "drip_body"])
def test_cr_r3_f1_gateway_async_alert_does_not_block_sell_a_or_expire_concurrent_sell_b(mode):
    """CR r3 F1: Discord stalling 5s or dripping 1 byte/sec must NOT block submit_leg / _lock:
    (a) blocked sell A responds in <0.5s;
    (b) concurrent valid sell B arriving 0.2s later submits cleanly (not expired);
    (c) alert payload is still delivered asynchronously with exact counts."""
    import threading
    import time

    server = _SlowDiscordServer(mode=mode, delay_seconds=5.0, drip_bytes=6)
    try:
        unreadable = {"flag": True}

        def dynamic_query(sql, params, timeout, *, max_attempts=None):
            if unreadable["flag"]:
                raise RuntimeError("d1 transient read error")
            return open_rows

        # Build a valid open control chain in memory for sell B after transient D1 error clears.
        now_utc = datetime.now(timezone.utc)
        future_approval_expiry = (now_utc + timedelta(days=1)).isoformat()
        live_approval_env = _approval_env(LIVE_TRADING_APPROVAL_EXPIRES_AT=future_approval_expiry)
        open_control, _, _ = _control(env=live_approval_env, now=now_utc)
        _resume(open_control, approval_expires_at=future_approval_expiry)
        open_rows = open_control._chain()

        control = D1SubmissionControl(
            query=dynamic_query,
            execute=lambda *a, **k: {},
            env={
                **live_approval_env,
                "DISCORD_WEBHOOK_URL": server.url,
            },
            now=lambda: datetime.now(timezone.utc),
            alerter=SubmissionControlAlerter(now=lambda: datetime.now(timezone.utc)),
        )
        gateway = PersistentFinlabExecutionGateway(
            Repository(),
            env=_env(),
            submission_control=control,
            now=lambda: datetime.now(timezone.utc),
        )
        gateway._started, gateway._connected = True, True
        gateway.health = lambda: {"healthy": True, "unhealthy_reason": None}
        gateway._trade_cache_degraded = lambda: False
        placed: list[dict] = []
        gateway._place_direct = lambda **kwargs: placed.append(kwargs) or "order-sell-b"

        sell_a_result: dict = {}
        sell_b_result: dict = {}

        def run_sell_a() -> None:
            t0 = time.monotonic()
            try:
                gateway.submit_leg(
                    symbol="2330",
                    side="sell",
                    quantity=100,
                    price=142.0,
                    odd_lot=True,
                    exchange="TSE",
                    client_tag="SELA01",
                    expires_at=datetime.now(timezone.utc) + timedelta(seconds=3),
                    trading_date="2026-12-26",
                )
            except LiveSubmissionBlocked as exc:
                sell_a_result["reason"] = str(exc)
            sell_a_result["elapsed"] = time.monotonic() - t0

        def run_sell_b() -> None:
            time.sleep(0.2)
            unreadable["flag"] = False
            t0 = time.monotonic()
            try:
                sell_b_result["order_id"] = gateway.submit_leg(
                    symbol="2330",
                    side="sell",
                    quantity=100,
                    price=142.0,
                    odd_lot=True,
                    exchange="TSE",
                    client_tag="SELB02",
                    # 1.5s TTL: if sell A held _lock during a synchronous 2s-5s Discord send, sell B would expire!
                    expires_at=datetime.now(timezone.utc) + timedelta(seconds=1.5),
                    trading_date="2026-12-26",
                )
            except Exception as exc:
                sell_b_result["error"] = f"{exc.__class__.__name__}:{exc}"
            sell_b_result["elapsed"] = time.monotonic() - t0

        t_a = threading.Thread(target=run_sell_a)
        t_b = threading.Thread(target=run_sell_b)
        t_a.start()
        t_b.start()
        t_a.join(timeout=3.0)
        t_b.join(timeout=3.0)

        # (a) Blocked sell A responds in < 0.5s.
        assert sell_a_result.get("reason") == "live_submission_paused:live_submission_control_unavailable"
        assert sell_a_result["elapsed"] < 0.5, f"sell A stalled for {sell_a_result['elapsed']:.3f}s"

        # (b) Concurrent valid sell B (arriving 0.2s later) submits cleanly, NOT expired.
        assert sell_b_result.get("order_id") == "order-sell-b", sell_b_result
        assert len(placed) == 1 and placed[0]["client_tag"] == "SELB02"

        # (c) Alert still gets delivered asynchronously to Discord with exact counts.
        assert server.received_event.wait(timeout=1.5), "async alert never reached Discord server"
        assert len(server.received) == 1
        assert _extract_alert_counts(server.received[0]) == (0, 1)

        # gateway.close() flush wait must stay bounded (<= 2.0s max even when Discord is stalled).
        close_t0 = time.monotonic()
        gateway.close()
        close_elapsed = time.monotonic() - close_t0
        assert close_elapsed <= 2.1, f"gateway.close() exceeded bounded wait: {close_elapsed:.2f}s"
    finally:
        server.close()


def test_cr_r3_f1_gateway_close_flushes_slow_completing_alert():
    """On gateway.close(), remaining queued alerts flush within the bounded 1-2s window."""
    import time

    server = _SlowDiscordServer(mode="delayed_ok", delay_seconds=0.4)
    try:
        control = D1SubmissionControl(
            query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
            execute=lambda *a, **k: {},
            env={**_approval_env(), "DISCORD_WEBHOOK_URL": server.url},
            now=lambda: datetime.now(timezone.utc),
            alerter=SubmissionControlAlerter(now=lambda: datetime.now(timezone.utc)),
        )
        gateway = PersistentFinlabExecutionGateway(
            Repository(),
            env=_env(),
            submission_control=control,
            now=lambda: datetime.now(timezone.utc),
        )
        t0 = time.monotonic()
        with pytest.raises(LiveSubmissionBlocked):
            _submit(gateway, "sell")
        assert (time.monotonic() - t0) < 0.5
        gateway.close()
        assert len(server.received) == 1
        assert _extract_alert_counts(server.received[0]) == (0, 1)
    finally:
        server.close()


@pytest.mark.parametrize("mode", ["stall", "drip_body", "drip_headers"])
def test_cr_r3_f1_relay_hard_2s_wall_clock_timeout_cap(mode):
    """CR r3 F1: Controller relay enforces a hard 2.0s total wall-clock cap even against
    a 5s stalling server or a 1-byte/sec dripping body/header server."""
    import time
    from services.broker_execution_contract import sign_packet
    from services.execution_gateway_live_relay import relay_execution_live_submit

    server = _SlowDiscordServer(mode=mode, delay_seconds=5.0, drip_bytes=6)
    try:
        relay_env = {
            "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "app-token",
            "LIVE_EXECUTION_HMAC_SECRET": "hmac-secret",
            "LIVE_TRADING_APPROVAL_SCOPE": "pilot-scope",
            "LIVE_TRADING_APPROVAL_EXPIRES_AT": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
            "DISCORD_WEBHOOK_URL": server.url,
        }
        control = D1SubmissionControl(
            query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
            execute=lambda *a, **k: {},
            env=relay_env,
            now=lambda: datetime.now(timezone.utc),
            alerter=SubmissionControlAlerter(now=lambda: datetime.now(timezone.utc)),
        )
        packet = {
            "idempotency_key": "live-relay-slow-discord-001",
            "trade_date": "2026-12-26",
            "approval": {"approved_by": "Wei", "scope": "pilot-scope"},
            "intent": {"side": "sell", "symbol": "2330", "requestedShares": 100},
        }
        t0 = time.monotonic()
        result = relay_execution_live_submit(
            packet=packet,
            signature=sign_packet(packet, relay_env["LIVE_EXECUTION_HMAC_SECRET"]),
            allow_live_submit=True,
            env=relay_env,
            identity_token_provider=lambda _: (_ for _ in ()).throw(AssertionError("IAM called")),
            post_fn=lambda *a, **k: (_ for _ in ()).throw(AssertionError("gateway called")),
            submission_control=control,
        )
        elapsed = time.monotonic() - t0
        assert result == {
            "status": "blocked",
            "reason": "live_submission_paused:live_submission_control_unavailable",
            "blocked_before_reservation": True,
        }
        assert elapsed <= 2.5, f"relay stalled for {elapsed:.2f}s in mode={mode} (must cap at 2.0s)"
        # Because send timed out (failed), accumulated sell count must be preserved for next attempt.
        assert control._alerter._pending_counts.get(("2026-12-26", "live_submission_control_unavailable")) == (0, 1)
    finally:
        server.close()


def test_cr_r3_suppressed_dedup_orders_log_warning_with_accumulated_counts(caplog):
    """CR r3 tail ('連擋 5 筆只寫 1 筆'): each dedup-suppressed block logs a warning carrying
    reason and accumulated suppressed buy/sell counts, with zero secrets/accounts/amounts/symbols."""
    alerts: list[dict] = []
    clock = {"now": datetime(2026, 12, 26, 1, 10, tzinfo=timezone.utc)}
    control = D1SubmissionControl(
        query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
        execute=lambda *a, **k: {},
        env={**_approval_env(), "SHIOAJI_ACCOUNT_ID": "SECRET-ACCT-777"},
        now=lambda: clock["now"],
        alert_sender=alerts.append,
    )
    with caplog.at_level("WARNING", logger="services.execution_submission_control"):
        for idx in range(5):
            clock["now"] += timedelta(seconds=10)
            control.notify_blocked_if_unreadable(
                "live_submission_paused:live_submission_control_unavailable",
                side="buy",
                trading_date="2026-12-26",
            )
    assert len(alerts) == 1
    warn_lines = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warn_lines) == 4, f"expected 4 suppressed warnings for 5 consecutive blocks, got {warn_lines}"
    for expected_suppressed, line in enumerate(warn_lines, start=1):
        assert "live_submission_control_unavailable" in line
        assert f"suppressed_buys={expected_suppressed}" in line
        assert "suppressed_sells=0" in line
        assert "SECRET-ACCT-777" not in line


def test_state_reports_when_the_latest_pause_was_written():
    """D-7: the intake blocks orders that became sendable before this pause, even after a resume."""
    control, _, clock = _control()
    first = control.state()["last_pause_at"]
    assert first is not None
    clock["now"] = NOW + timedelta(minutes=1)
    _resume(control)
    assert control.state()["last_pause_at"] == first
    clock["now"] = NOW + timedelta(minutes=2)
    control.pause(request_id="p-2", actor="admin", reason="stop")
    clock["now"] = NOW + timedelta(minutes=3)
    _resume(control, request_id="resume-2")
    state = control.state()
    assert state["status"] == OPEN and state["last_pause_at"] == (NOW + timedelta(minutes=2)).isoformat()


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
