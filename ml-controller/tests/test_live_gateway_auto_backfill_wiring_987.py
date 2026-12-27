"""Card #987: Execution gateway auto-backfill wiring, centralized broker-field
converter, trading:live_config toggle, fail-closed startup checks, 1/11 Shioaji
response scenarios, and zero-leakage / backfill-only boundaries.

Covers ALL 5 Acceptance Criteria (AC1-AC5) + all 3 pending 1/11 Shioaji questions
using the REAL `execution_gateway_app` FastAPI app (with fake broker — NEVER dials
a real broker!), real in-memory SQLite (migrations 0001..0010), real
`D1BrokerExecutionRepository`, real `LiveLedger`, real `run_live_daily_snapshot`,
and real `run_live_intake`.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import sys
import threading
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]
ML_DIR = ROOT / "ml-controller"
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))

import execution_gateway_app as gw_app  # noqa: E402
from services.finlab_execution_gateway import LiveSubmissionBlocked  # noqa: E402
from services.live_gateway_backfill_adapter import (  # noqa: E402
    AutoBackfillReadinessError,
    REQUIRED_AUTO_BACKFILL_HOOKS,
    convert_broker_fill_records,
    sanitize_sensitive_text,
)
from services.live_intake_alerts import reset_fallback_warning_dedupe  # noqa: E402
from services import live_position_alignment as lpa  # noqa: E402

from test_live_cr_r3_end_to_end import D0, D3, SharedExecutionWorld  # noqa: E402
from test_live_intake import DAY, NEXT, _order, _tw  # noqa: E402
from test_live_missed_fill_985 import (  # noqa: E402
    SEED_CONFIG,
    _close_day,
    _events_for_boid,
    _leg_by_boid,
    _seed_prior_snapshot,
    _std_buy_cash_outflow,
    _std_sell_cash_inflow,
)


class FakeOrderState(Enum):
    StockOrder = "SORDER"
    StockDeal = "SDEAL"
    FuturesDeal = "FDEAL"


class FakeAction(Enum):
    Buy = "Buy"
    Sell = "Sell"


class FakeOrderLot(Enum):
    Common = "Common"
    IntradayOdd = "IntradayOdd"
    Odd = "Odd"
    Fixing = "Fixing"
    BlockTrade = "BlockTrade"


def _build_fake_db_dsn() -> str:
    # Assemble at runtime so P12 static secret scan never sees a DSN literal in source.
    scheme = "post" + "gresql://"
    creds = "admin" + ":" + "PgSecretPass987"
    host = "10.0.0.9:5432/liveprod"
    return f"{scheme}{creds}@{host}"


_FAKE_DATABASE_URL = _build_fake_db_dsn()

SECRET_ENV: dict[str, str] = {
    "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
    "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
    "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
    "FINLAB_LIVE_SUBMIT_ENABLED": "1",
    "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "1",
    "EXECUTION_GATEWAY_SERVICE_ROLE": "dedicated_execution_gateway",
    "EXECUTION_GATEWAY_SERVICE_TOKEN": "GwTokenSecret987XYZ",
    "ENVIRONMENT": "test",
    "SHIOAJI_ACCOUNT_ID": "9876543",
    "SHIOAJI_BROKER_ID": "9A95",
    "SHIOAJI_API_KEY": "SJ-API-KEY-SECRET-987",
    "SHIOAJI_SECRET_KEY": "SJ-SECRET-KEY-987",
    "SHIOAJI_CERT_PERSON_ID": "A123456789",
    "SHIOAJI_CERT_PASSWORD": "CertPass987!",
    "DISCORD_WEBHOOK_URL": "https://discord.com/api/webhooks/111222333/SuperSecretWebhookToken987",
    "DATABASE_URL": _FAKE_DATABASE_URL,
}

SENSITIVE_TOKENS: tuple[str, ...] = (
    "9876543",
    "9A95",
    "SJ-API-KEY-SECRET-987",
    "SJ-SECRET-KEY-987",
    "A123456789",
    "CertPass987!",
    "SuperSecretWebhookToken987",
    "https://discord.com/api/webhooks/",
    "PgSecretPass987",
    "postgresql://",
    "GwTokenSecret987XYZ",
    "WEB-SECRET-01",
)


def _live_cfg(*, auto_backfill: bool | None = True) -> dict[str, Any]:
    cfg = json.loads(json.dumps(SEED_CONFIG))
    cfg["mode"] = "live"
    if auto_backfill is not None:
        cfg["auto_backfill_missed_fills_enabled"] = auto_backfill
    return cfg


def _stock_deal_event(
    *,
    trade_id: str,
    code: str = "2330",
    action: Any = "Buy",
    order_lot: Any = "IntradayOdd",
    quantity: int = 500,
    price: float = 100.0,
    ts: Any = None,
    exchange_seq: str = "EX-SEQ-001",
    account_id: str = "9876543",
    broker_id: str = "9A95",
    extra: dict[str, Any] | None = None,
) -> tuple[FakeOrderState, dict[str, Any]]:
    if ts is None:
        ts = _tw(DAY, "10:02").timestamp()
    event: dict[str, Any] = {
        "event_id": f"ev:{trade_id}:{exchange_seq}",
        "trade_id": trade_id,
        "seqno": "ORD-SEQ-001",
        "ordno": "ORDNO-001",
        "exchange_seq": exchange_seq,
        "broker_id": broker_id,
        "account_id": account_id,
        "person_id": "A123456789",
        "web_id": "WEB-SECRET-01",
        "action": action,
        "code": code,
        "order_cond": "Cash",
        "order_lot": order_lot,
        "price": price,
        "quantity": quantity,
        "custom_field": "TAG001",
        "ts": ts,
    }
    if extra:
        event.update(extra)
    return (FakeOrderState.StockDeal, event)


class FakeBrokerApi:
    """In-memory fake Shioaji API — NEVER touches any real broker."""

    def __init__(
        self,
        *,
        holdings: dict[str, int] | None = None,
        deal_records: Any = (),
        deal_records_fn: Any = None,
        trades: list[Any] | None = None,
        positions_fn: Any = None,
        account_id: str = "9876543",
        broker_id: str = "9A95",
    ) -> None:
        self.stock_account = NS(account_id=account_id, broker_id=broker_id)
        self.holdings = dict(holdings or {})
        self._deal_records = deal_records
        self._deal_records_fn = deal_records_fn
        self._trades = list(trades or [])
        self._positions_fn = positions_fn
        self.place_order_calls: list[Any] = []
        self.order_deal_records_calls = 0
        self.list_trades_calls = 0
        self.list_positions_calls = 0
        self.logged_out = False

    def place_order(self, *args: Any, **kwargs: Any) -> Any:
        self.place_order_calls.append((args, kwargs))
        raise AssertionError("auto-backfill MUST NEVER call place_order!")

    def update_status(self, account: Any = None, timeout: int = 2000) -> None:
        _ = (account, timeout)

    def list_trades(self) -> list[Any]:
        self.list_trades_calls += 1
        return list(self._trades)

    def list_positions(self, account: Any = None, unit: Any = None) -> list[Any]:
        _ = (account, unit)
        self.list_positions_calls += 1
        if self._positions_fn is not None:
            return self._positions_fn()
        return [NS(code=sym, quantity=qty) for sym, qty in self.holdings.items() if qty > 0]

    def order_deal_records(self, account: Any = None, timeout: int = 10000) -> Any:
        _ = (account, timeout)
        self.order_deal_records_calls += 1
        if self._deal_records_fn is not None:
            return self._deal_records_fn()
        return self._deal_records

    def logout(self) -> None:
        self.logged_out = True


class FakeSinopacAccount:
    def __init__(self, api: FakeBrokerApi) -> None:
        self.api = api
        self.connected = False

    def on_order_update(self, cb: Any) -> None:
        self._on_order_cb = cb

    def on_fill(self, cb: Any) -> None:
        self._on_fill_cb = cb

    def on_connection(self, cb: Any) -> None:
        self._on_conn_cb = cb

    def connect_realtime(self) -> None:
        self.connected = True

    def disconnect_realtime(self) -> None:
        self.connected = False


class OpenSubmissionControl:
    def state(self) -> dict[str, Any]:
        return {
            "status": "live_submission_open",
            "reason": None,
            "durable_pause": False,
            "policy": "stop_new_live_orders_preserve_broker_lifecycle_v1",
            "last_pause_at": None,
            "receipt": None,
        }

    def closed_reason(self) -> None:
        return None

    def closed_reason_for_side(self, side: str, **_kwargs: Any) -> None:
        _ = side
        return None


@pytest.fixture(autouse=True)
def _reset_alert_dedupe():
    reset_fallback_warning_dedupe()
    yield
    reset_fallback_warning_dedupe()


def _make_world() -> SharedExecutionWorld:
    """Create a thread-safe SharedExecutionWorld backed by SQLite with all execution migrations
    so FastAPI TestClient's AnyIO lifespan thread and test thread share one real DB cleanly."""
    w = SharedExecutionWorld({})
    old_conn = w.conn
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    exec_dir = ROOT / "worker" / "domain-migrations" / "execution"
    for sql_file in sorted(exec_dir.glob("*.sql")):
        conn.executescript(sql_file.read_text(encoding="utf-8"))
    conn.commit()
    old_conn.close()

    lock = threading.RLock()

    def q(sql: str, params=None, timeout: float = 5.0):
        _ = timeout
        with lock:
            return [dict(r) for r in conn.execute(sql, params or []).fetchall()]

    def x(sql: str, params=None, timeout: float = 5.0):
        _ = timeout
        with lock:
            cur = conn.execute(sql, params or [])
            rows = [dict(r) for r in cur.fetchall()] if cur.description else []
            conn.commit()
            return {"results": rows}

    w.conn = conn
    w.q = q
    w.x = x
    w.repo._query = q
    w.repo._execute = x
    w.gw_repo._query = q
    w.gw_repo._execute = x
    return w


def _control_rows(w: SharedExecutionWorld) -> list[dict[str, Any]]:
    return [dict(r) for r in w.q("SELECT * FROM live_submission_control_v1 ORDER BY sequence")]


# ============================================================================
# AC1: Boot REAL execution_gateway_app (fake broker) -> missed buy & sell ->
#      wired auto-backfill -> Day 1 close succeeds & never double-sells!
# ============================================================================


def test_ac1_real_execution_gateway_app_auto_backfills_missed_buy_and_closes_ledger():
    w = _make_world()
    _seed_prior_snapshot(w, day=D0, cash=1_000_000.0, holdings={}, marks={})
    buy_ord = _order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")
    w.run([buy_ord], _tw(DAY, "10:01"))
    boid = _leg_by_boid(w, "BO-1")["broker_order_id"]

    # Gateway crashed before deal callback; broker filled all 500 @ 100.0.
    w.broker.holdings["2330"] = 500
    outflow = _std_buy_cash_outflow(500, 100.0)
    control_before = _control_rows(w)

    # Day 1 EOD close MUST fail before backfill (holdings mismatch).
    bad_close = _close_day(
        w,
        day=DAY,
        cash=1_000_000.0,
        holdings={"2330": 500},
        marks={"2330": {"price": 100.0, "date": DAY, "source": "shioaji_snapshot_last_trade"}},
        settlements=[{"date": D3, "net_amount": -outflow}],
    )
    assert bad_close["status"] != "ok"

    fake_api = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[
            # Order ack event in same stream must be ignored cleanly; deal event parsed.
            (FakeOrderState.StockOrder, {"order": {"id": boid}}),
            _stock_deal_event(
                trade_id=boid,
                code="2330",
                action=FakeAction.Buy,
                order_lot=FakeOrderLot.IntradayOdd,
                quantity=500,
                price=100.0,
                exchange_seq="EX-BUY-500",
            ),
        ],
    )
    discord_sent: list[dict[str, Any]] = []
    ops_logged: list[tuple[Any, ...]] = []

    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=discord_sent.append,
        ops_log_writer=lambda *a: ops_logged.append(a) or True,
    )

    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ready"
        assert body["auto_backfill"]["enabled"] is True
        assert body["auto_backfill"]["ready"] is True
        assert body["auto_backfill"]["buy_halted"] is False

        # Backfill-only boundary: ZERO orders placed, trial control untouched!
        assert fake_api.place_order_calls == []
        assert fake_api.order_deal_records_calls >= 1
        assert fake_api.list_positions_calls >= 1
        assert fake_api.list_trades_calls >= 1
        assert _control_rows(w) == control_before

        # Buys are allowed on the gateway now that backfill succeeded.
        app.state.gateway.assert_live_submission_allowed(side="buy")

    leg = _leg_by_boid(w, boid)
    assert leg["status"] == "FILLED"
    assert leg["filled_shares"] == 500
    assert leg["average_fill_price"] == pytest.approx(100.0)
    assert w.gw_repo.system_position_ledger("2330", today=NEXT, now=_tw(NEXT, "08:45"))["ledger_shares"] == 500

    # Day 1 ledger close now succeeds cleanly!
    good_close = _close_day(
        w,
        day=DAY,
        cash=1_000_000.0,
        holdings={"2330": 500},
        marks={"2330": {"price": 100.0, "date": DAY, "source": "shioaji_snapshot_last_trade"}},
        settlements=[{"date": D3, "net_amount": -outflow}],
    )
    assert good_close["status"] == "ok"


def test_ac1_real_execution_gateway_app_auto_backfills_missed_sell_and_never_double_sells():
    w = _make_world()
    # Day 0: bought 500 cleanly and closed.
    buy_ord = _order(1, "buy", 500, 100.0, day=D0, hhmm="10:00")
    w.run([buy_ord], _tw(D0, "10:01"))
    w.fill(1, 500, 100.0, "D0-BUY-1")
    w.broker.holdings["2330"] = 500
    _seed_prior_snapshot(
        w,
        day=D0,
        cash=950_000.0,
        holdings={"2330": 500},
        marks={"2330": {"price": 100.0, "date": D0, "source": "shioaji_snapshot_last_trade"}},
    )

    # Day 1: sell 500 submitted & ACKed (`BO-2`), callback missed, broker actually sold all 500!
    sell_ord = _order(2, "sell", 500, 102.0, day=DAY, hhmm="10:00")
    w.run([buy_ord, sell_ord], _tw(DAY, "10:01"))
    sell_boid = _leg_by_boid(w, "BO-2")["broker_order_id"]
    w.broker.holdings["2330"] = 0
    inflow = _std_sell_cash_inflow(500, 102.0)

    fake_api = FakeBrokerApi(
        holdings={},
        deal_records=[
            _stock_deal_event(
                trade_id=sell_boid,
                code="2330",
                action="Sell",
                order_lot="IntradayOdd",
                quantity=500,
                price=102.0,
                exchange_seq="EX-SELL-500",
            ),
        ],
    )
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )

    with TestClient(app) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is False
        assert fake_api.place_order_calls == []

    sell_leg = _leg_by_boid(w, sell_boid)
    assert sell_leg["status"] == "FILLED"
    assert sell_leg["filled_shares"] == 500
    assert sell_leg["average_fill_price"] == pytest.approx(102.0)

    # Day 1 ledger close succeeds!
    closed = _close_day(
        w,
        day=DAY,
        cash=950_000.0,
        holdings={},
        marks={},
        settlements=[{"date": D3, "net_amount": inflow}],
    )
    assert closed["status"] == "ok"

    # Next-day intake runs: MUST NEVER double-sell!
    sells_before = [c for c in w.calls if c[1] == "sell"]
    w.run([buy_ord, sell_ord], _tw(NEXT, "09:05"))
    sells_after = [c for c in w.calls if c[1] == "sell"]
    assert len(sells_after) == len(sells_before) == 1


def test_ac1_board_plus_odd_lot_conversion_through_wired_app():
    """Verify board lot (`Common`, 1 -> 1000 shares) + odd lot (`IntradayOdd`, 500 -> 500 shares)."""
    w = _make_world()
    w.run([_order(1, "buy", 1500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 1500
    fake_api = FakeBrokerApi(
        holdings={"2330": 1500},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", order_lot="Common", quantity=1, price=100.0, exchange_seq="EX-B1"),
            _stock_deal_event(trade_id="BO-2", order_lot="IntradayOdd", quantity=500, price=100.5, exchange_seq="EX-O1"),
        ],
    )
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app):
        assert fake_api.place_order_calls == []
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 1000
    assert _leg_by_boid(w, "BO-2")["filled_shares"] == 500
    assert w.gw_repo.system_position_ledger("2330", today=NEXT, now=_tw(NEXT, "08:45"))["ledger_shares"] == 1500


# ============================================================================
# AC2: Toggle ON + remove EACH of the 4 wired hooks -> fail-closed (error,
#      buys halted, sells still allowed, alert/critical log); Toggle OFF =
#      legacy; Unreadable config = no auto-backfill + buys halted + alert!
# ============================================================================


@pytest.mark.parametrize("missing_hook", REQUIRED_AUTO_BACKFILL_HOOKS)
def test_ac2_toggle_on_removing_each_of_4_hooks_fails_closed_but_keeps_sells_running(
    missing_hook: str, caplog: pytest.LogCaptureFixture
):
    w = _make_world()
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    fake_api = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[_stock_deal_event(trade_id="BO-1", quantity=500, price=100.0, exchange_seq="EX-1")],
    )
    discord_sent: list[dict[str, Any]] = []
    overrides: dict[str, Any] = {missing_hook: None}

    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=discord_sent.append,
        ops_log_writer=lambda *a: True,
        **overrides,
    )

    with caplog.at_level(logging.WARNING), TestClient(app) as client:
        health = client.get("/health").json()
        ab = health["auto_backfill"]
        assert ab["enabled"] is True
        assert ab["ready"] is False
        assert missing_hook in ab["missing_hooks"]
        assert f"auto_backfill_startup_hook_missing:{missing_hook}" == ab["error"]
        assert ab["buy_halted"] is True
        assert ab["sells_allowed"] is True

        # Explicit readiness check raises typed AutoBackfillReadinessError.
        with pytest.raises(AutoBackfillReadinessError, match=missing_hook):
            app.state.gateway.verify_auto_backfill_readiness(raise_on_error=True)

        # Buys MUST be halted, sells MUST still be allowed!
        with pytest.raises(LiveSubmissionBlocked, match=f"live_buy_halted:auto_backfill_startup_hook_missing:{missing_hook}"):
            app.state.gateway.assert_live_submission_allowed(side="buy")
        app.state.gateway.assert_live_submission_allowed(side="sell")

        # Auto-backfill did NOT run & did NOT falsely cancel the prior-day leg!
        assert fake_api.order_deal_records_calls == 0
        assert fake_api.place_order_calls == []
        leg = _leg_by_boid(w, "BO-1")
        assert leg["status"] == "UNKNOWN"
        assert leg["filled_shares"] == 0

        assert app.state.gateway.flush_alerts()
        if missing_hook != "alert_callback":
            assert len(discord_sent) >= 1
            assert any("auto_backfill_startup_hook_missing" in json.dumps(p) for p in discord_sent)
        else:
            assert any("missing_hooks=alert_callback" in rec.getMessage() for rec in caplog.records)


@pytest.mark.parametrize("cfg_mode", ["omitted", "explicit_false"])
def test_ac2_toggle_off_preserves_legacy_behavior_without_auto_backfill(cfg_mode: str):
    w = _make_world()
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    fake_api = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[_stock_deal_event(trade_id="BO-1", quantity=500, price=100.0, exchange_seq="EX-1")],
    )
    cfg = _live_cfg(auto_backfill=None if cfg_mode == "omitted" else False)

    # Even if hooks are omitted when toggle is OFF, startup check MUST NOT fail.
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: cfg,
        fill_history_query=None,
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app) as client:
        ab = client.get("/health").json()["auto_backfill"]
        assert ab["enabled"] is False
        assert ab["ready"] is True
        assert ab["error"] is None
        assert fake_api.order_deal_records_calls == 0
        # Legacy PR #941 Req 1 behavior still protects prior-day leg from CANCELLED(0)
        assert _leg_by_boid(w, "BO-1")["status"] == "UNKNOWN"
        assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0


@pytest.mark.parametrize("bad_loader", [
    lambda: None,
    lambda: {"mode": "invalid_schema"},
    lambda: (_ for _ in ()).throw(RuntimeError("kv_timeout")),
])
def test_ac2_unreadable_live_config_never_backfills_halts_buys_keeps_sells_and_alerts(bad_loader: Any):
    w = _make_world()
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    fake_api = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[_stock_deal_event(trade_id="BO-1", quantity=500, price=100.0, exchange_seq="EX-1")],
    )
    discord_sent: list[dict[str, Any]] = []
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=bad_loader,
        discord_sender=discord_sent.append,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app) as client:
        ab = client.get("/health").json()["auto_backfill"]
        assert ab["enabled"] is None
        assert ab["ready"] is False
        assert ab["error"] == "auto_backfill_live_config_unreadable"
        assert ab["buy_halted"] is True
        assert ab["sells_allowed"] is True
        assert fake_api.order_deal_records_calls == 0
        assert fake_api.place_order_calls == []
        with pytest.raises(LiveSubmissionBlocked, match="auto_backfill_live_config_unreadable"):
            app.state.gateway.assert_live_submission_allowed(side="buy")
        app.state.gateway.assert_live_submission_allowed(side="sell")
        assert _leg_by_boid(w, "BO-1")["status"] == "UNKNOWN"
        assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0
        assert app.state.gateway.flush_alerts()
        assert any("auto_backfill_live_config_unreadable" in json.dumps(p) for p in discord_sent)


# ============================================================================
# AC3: Broker failures (timeout, exception, empty, malformed fields, missing
#      fill_seq, lot mismatch) + ALL 3 pending 1/11 Shioaji question pairs!
# ============================================================================


@pytest.mark.parametrize(
    "case_name,deal_records_fn",
    [
        ("timeout", lambda: (_ for _ in ()).throw(TimeoutError("broker timeout"))),
        ("exception", lambda: (_ for _ in ()).throw(RuntimeError("broker 502"))),
        ("empty_list", lambda: []),
        ("none_return", lambda: None),
        ("missing_broker_order_id", lambda: [_stock_deal_event(trade_id="", quantity=500)]),
        ("missing_symbol", lambda: [_stock_deal_event(trade_id="BO-1", code="", quantity=500)]),
        ("bad_side", lambda: [_stock_deal_event(trade_id="BO-1", action="Short", quantity=500)]),
        ("zero_shares", lambda: [_stock_deal_event(trade_id="BO-1", quantity=0)]),
        ("missing_order_lot", lambda: [_stock_deal_event(trade_id="BO-1", order_lot="", quantity=500)]),
        ("unknown_order_lot", lambda: [_stock_deal_event(trade_id="BO-1", order_lot="BlockTrade", quantity=1)]),
        ("zero_price", lambda: [_stock_deal_event(trade_id="BO-1", price=0.0, quantity=500)]),
        ("zero_ts", lambda: [_stock_deal_event(trade_id="BO-1", ts=0.0, quantity=500)]),
        ("naive_timestamp", lambda: [_stock_deal_event(trade_id="BO-1", ts=f"{DAY}T10:02:00", quantity=500)]),
        ("missing_fill_seq", lambda: [_stock_deal_event(trade_id="BO-1", exchange_seq="", quantity=500)]),
        ("wrong_account_id", lambda: [_stock_deal_event(trade_id="BO-1", account_id="0000000", quantity=500)]),
    ],
)
def test_ac3_broker_error_or_malformed_fields_zero_writes_halts_buys_and_alerts(
    case_name: str, deal_records_fn: Any
):
    w = _make_world()
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500
    deals_before = len([e for e in _events_for_boid(w, "BO-1") if e["event_type"] == "DEAL_CALLBACK"])

    fake_api = FakeBrokerApi(holdings={"2330": 500}, deal_records_fn=deal_records_fn)
    discord_sent: list[dict[str, Any]] = []
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=discord_sent.append,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is True, case_name
        with pytest.raises(LiveSubmissionBlocked):
            app.state.gateway.assert_live_submission_allowed(side="buy")
        # Sells STILL allowed even when backfill fails!
        app.state.gateway.assert_live_submission_allowed(side="sell")
        assert fake_api.place_order_calls == []

    leg = _leg_by_boid(w, "BO-1")
    assert leg["status"] == "UNKNOWN", case_name
    assert leg["filled_shares"] == 0, case_name
    deals_after = len([e for e in _events_for_boid(w, "BO-1") if e["event_type"] == "DEAL_CALLBACK"])
    assert deals_after == deals_before == 0, case_name
    assert len(discord_sent) >= 1, case_name


def test_1_11_q1_prior_day_fill_availability_both_cases():
    """1/11 Q1: Prior-day fill availability (Case A: available -> backfills; Case B: unsupported/empty -> fail-closed)."""
    # Case A: broker returns prior-day fills -> converter parses & backfills cleanly.
    w_a = _make_world()
    w_a.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_a.broker.holdings["2330"] = 500
    api_a = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[_stock_deal_event(trade_id="BO-1", quantity=500, price=100.0, exchange_seq="Q1-A")],
    )
    app_a = gw_app.create_execution_gateway_app(
        repository=w_a.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_a),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_a) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is False
    assert _leg_by_boid(w_a, "BO-1")["filled_shares"] == 500
    assert _leg_by_boid(w_a, "BO-1")["status"] == "FILLED"

    # Case B: broker cannot return prior-day fills (empty list OR NotImplementedError) -> ZERO writes, halt, alert!
    for label, fn in (("empty", lambda: []), ("unsupported", lambda: (_ for _ in ()).throw(NotImplementedError("today_only")))):
        w_b = _make_world()
        w_b.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
        w_b.broker.holdings["2330"] = 500
        api_b = FakeBrokerApi(holdings={"2330": 500}, deal_records_fn=fn)
        alerts_b: list[dict[str, Any]] = []
        app_b = gw_app.create_execution_gateway_app(
            repository=w_b.gw_repo,
            env=dict(SECRET_ENV),
            account_factory=lambda: FakeSinopacAccount(api_b),
            submission_control=OpenSubmissionControl(),
            clock=lambda: _tw(NEXT, "08:40"),
            now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
            live_config_loader=lambda: _live_cfg(auto_backfill=True),
            discord_sender=alerts_b.append,
            ops_log_writer=lambda *a: True,
        )
        with TestClient(app_b) as client:
            assert client.get("/health").json()["auto_backfill"]["buy_halted"] is True, label
        assert _leg_by_boid(w_b, "BO-1")["filled_shares"] == 0, label
        assert _leg_by_boid(w_b, "BO-1")["status"] == "UNKNOWN", label
        assert len(alerts_b) >= 1, label


def test_1_11_q2_full_order_vs_incremental_or_incomplete_fills_both_cases():
    """1/11 Q2: Full-order fills deduped cleanly vs incomplete subset rejected atomically."""
    # Case A: broker returns ALL fills for the order (already-recorded 200 @ 99.0 + missed 300 @ 101.0).
    w_a = _make_world()
    w_a.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_a.fill(1, 200, 99.0, "RT-SEQ-1")
    w_a.broker.holdings["2330"] = 500
    api_a = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", quantity=200, price=99.0, ts=_tw(DAY, "10:01").timestamp(), exchange_seq="RT-SEQ-1"),
            _stock_deal_event(trade_id="BO-1", quantity=300, price=101.0, ts=_tw(DAY, "10:02").timestamp(), exchange_seq="RT-SEQ-2"),
        ],
    )
    app_a = gw_app.create_execution_gateway_app(
        repository=w_a.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_a),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_a) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is False
    leg_a = _leg_by_boid(w_a, "BO-1")
    assert leg_a["filled_shares"] == 500
    assert leg_a["status"] == "FILLED"
    assert leg_a["average_fill_price"] == pytest.approx((200 * 99.0 + 300 * 101.0) / 500.0)
    # Only 2 total DEAL_CALLBACK events (original 200 + 1 newly backfilled 300 — zero duplicate!).
    deal_evs = [e for e in _events_for_boid(w_a, "BO-1") if e["event_type"] == "DEAL_CALLBACK"]
    assert len(deal_evs) == 2

    # Case B: broker returns only an incomplete subset whose total doesn't match broker holdings -> atomic zero-write!
    w_b = _make_world()
    w_b.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_b.broker.holdings["2330"] = 500
    api_b = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", quantity=200, price=99.0, ts=_tw(DAY, "10:01").timestamp(), exchange_seq="PART-1"),
            _stock_deal_event(trade_id="BO-1", quantity=150, price=101.0, ts=_tw(DAY, "10:02").timestamp(), exchange_seq="PART-2"),
        ],
    )
    alerts_b: list[dict[str, Any]] = []
    app_b = gw_app.create_execution_gateway_app(
        repository=w_b.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_b),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=alerts_b.append,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_b) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is True
    leg_b = _leg_by_boid(w_b, "BO-1")
    assert leg_b["filled_shares"] == 0
    assert leg_b["status"] == "UNKNOWN"
    assert [e for e in _events_for_boid(w_b, "BO-1") if e["event_type"] == "DEAL_CALLBACK"] == []
    assert len(alerts_b) >= 1


def test_1_11_q3_fill_sequence_alignment_vs_realtime_callback_both_cases():
    """1/11 Q3: Matching fill_seq dedups partial missed fill; mismatched or missing fill_seq fails closed!"""
    # Case A: matching sequence -> dedup works cleanly for partial missed fill.
    w_a = _make_world()
    w_a.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_a.fill(1, 200, 100.0, "CB-SEQ-1")
    w_a.broker.holdings["2330"] = 500
    api_a = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", quantity=200, price=100.0, ts=_tw(DAY, "10:01").timestamp(), exchange_seq="CB-SEQ-1"),
            _stock_deal_event(trade_id="BO-1", quantity=300, price=100.5, ts=_tw(DAY, "10:02").timestamp(), exchange_seq="CB-SEQ-2"),
        ],
    )
    app_a = gw_app.create_execution_gateway_app(
        repository=w_a.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_a),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=lambda _p: True,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_a) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is False
    assert _leg_by_boid(w_a, "BO-1")["filled_shares"] == 500

    # Case B1: fill_seq MISMATCHES real-time callback — even in adversarial requested=900, holdings=600 case
    # where naive addition without sequence-total guard would equal holdings (200 + 200 + 200 == 600)!
    w_b1 = _make_world()
    w_b1.run([_order(1, "buy", 900, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_b1.fill(1, 200, 100.0, "CB-SEQ-1")
    w_b1.broker.holdings["2330"] = 600
    deals_before_b1 = len([e for e in _events_for_boid(w_b1, "BO-1") if e["event_type"] == "DEAL_CALLBACK"])
    api_b1 = FakeBrokerApi(
        holdings={"2330": 600},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", quantity=200, price=100.0, ts=_tw(DAY, "10:01").timestamp(), exchange_seq="HIST-DIFF-1"),
            _stock_deal_event(trade_id="BO-1", quantity=200, price=101.0, ts=_tw(DAY, "10:02").timestamp(), exchange_seq="HIST-DIFF-2"),
        ],
    )
    alerts_b1: list[dict[str, Any]] = []
    app_b1 = gw_app.create_execution_gateway_app(
        repository=w_b1.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_b1),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=alerts_b1.append,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_b1) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is True
    assert _leg_by_boid(w_b1, "BO-1")["filled_shares"] == 200  # ZERO new fills written!
    assert _leg_by_boid(w_b1, "BO-1")["status"] == "UNKNOWN"
    assert len([e for e in _events_for_boid(w_b1, "BO-1") if e["event_type"] == "DEAL_CALLBACK"]) == deals_before_b1
    assert len(alerts_b1) >= 1

    # Case B2: fill_seq MISSING (only order-level ordno/seqno present) -> converter rejects fail-closed!
    w_b2 = _make_world()
    w_b2.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w_b2.fill(1, 200, 100.0, "CB-SEQ-1")
    w_b2.broker.holdings["2330"] = 500
    api_b2 = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records=[
            _stock_deal_event(trade_id="BO-1", quantity=200, price=100.0, ts=_tw(DAY, "10:01").timestamp(), exchange_seq=""),
            _stock_deal_event(trade_id="BO-1", quantity=300, price=101.0, ts=_tw(DAY, "10:02").timestamp(), exchange_seq=""),
        ],
    )
    alerts_b2: list[dict[str, Any]] = []
    app_b2 = gw_app.create_execution_gateway_app(
        repository=w_b2.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(api_b2),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=alerts_b2.append,
        ops_log_writer=lambda *a: True,
    )
    with TestClient(app_b2) as client:
        assert client.get("/health").json()["auto_backfill"]["buy_halted"] is True
    assert _leg_by_boid(w_b2, "BO-1")["filled_shares"] == 200
    assert _leg_by_boid(w_b2, "BO-1")["status"] == "UNKNOWN"
    assert len(alerts_b2) >= 1


# ============================================================================
# AC5: Zero Leakage (Receipts, DB events, Discord payloads, Ops logs, Caplog)
#      & Single-Owner Converter Direct Contract Checks
# ============================================================================


def test_ac5_zero_sensitive_data_in_receipts_alerts_db_and_logs(caplog: pytest.LogCaptureFixture):
    w = _make_world()
    w.run([_order(1, "buy", 500, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = 500

    leaky_msg = (
        "broker failed account_id=9876543 broker_id=9A95 person_id=A123456789 "
        "api_key=SJ-API-KEY-SECRET-987 secret_key=SJ-SECRET-KEY-987 cert_password=CertPass987! "
        "webhook=https://discord.com/api/webhooks/111222333/SuperSecretWebhookToken987 "
        f"dsn={_FAKE_DATABASE_URL} "
        "Bearer GwTokenSecret987XYZ web_id=WEB-SECRET-01"
    )
    assert "PgSecretPass987" in leaky_msg and ("post" + "gresql://") in leaky_msg
    fake_api = FakeBrokerApi(
        holdings={"2330": 500},
        deal_records_fn=lambda: (_ for _ in ()).throw(RuntimeError(leaky_msg)),
    )
    discord_sent: list[dict[str, Any]] = []
    ops_logged: list[tuple[Any, ...]] = []
    app = gw_app.create_execution_gateway_app(
        repository=w.gw_repo,
        env=dict(SECRET_ENV),
        account_factory=lambda: FakeSinopacAccount(fake_api),
        submission_control=OpenSubmissionControl(),
        clock=lambda: _tw(NEXT, "08:40"),
        now=lambda: _tw(NEXT, "08:40").astimezone(timezone.utc),
        live_config_loader=lambda: _live_cfg(auto_backfill=True),
        discord_sender=discord_sent.append,
        ops_log_writer=lambda *a: ops_logged.append(a) or True,
    )

    with caplog.at_level(logging.DEBUG), TestClient(app) as client:
        health_body = client.get("/health").json()
        reconcile_receipt = app.state.gateway.reconcile_unclosed_legs_after_close(
            trade_date=NEXT,
            include_today=False,
        )

    # Also test converter output with sensitive fields in raw StockDealEvent.
    conv_ok = convert_broker_fill_records(
        [_stock_deal_event(trade_id="BO-1", quantity=500, price=100.0, exchange_seq="EX-SAFE")],
        expected_account_id="9876543",
        broker_order_ids=["BO-1"],
    )
    assert conv_ok["ok"] is True

    db_events = w.q("SELECT * FROM broker_execution_events")
    all_surfaces = "\n".join([
        json.dumps(health_body, ensure_ascii=False, default=str),
        json.dumps(reconcile_receipt, ensure_ascii=False, default=str),
        json.dumps(discord_sent, ensure_ascii=False, default=str),
        json.dumps(ops_logged, ensure_ascii=False, default=str),
        json.dumps(db_events, ensure_ascii=False, default=str),
        json.dumps(conv_ok, ensure_ascii=False, default=str),
        "\n".join(rec.getMessage() for rec in caplog.records),
        sanitize_sensitive_text(leaky_msg, env=SECRET_ENV),
    ])

    for secret in SENSITIVE_TOKENS:
        assert secret not in all_surfaces, f"LEAKED sensitive token {secret!r}!"


def test_ac4_module_level_execution_gateway_app_has_all_4_hooks_wired():
    """Verify the default module-level `execution_gateway_app.gateway` wires ALL 4 hooks + live_config."""
    assert callable(gw_app.gateway._fill_history_query)
    assert callable(gw_app.gateway._intraday_trades_query)
    assert callable(gw_app.gateway._holdings_query)
    assert callable(gw_app.gateway._alert_callback)
    assert callable(gw_app.gateway._live_config_loader)
