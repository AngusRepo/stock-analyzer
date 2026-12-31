from pathlib import Path
from enum import Enum
import logging
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.finlab_execution_gateway import BrokerOrderRejected, PersistentFinlabExecutionGateway  # noqa: E402


class Repository:
    def __init__(self) -> None:
        self.events = []

    def record_broker_event(self, event_type, payload, *, source):
        self.events.append((event_type, payload, source))
        return {"matched": False}

    def recoverable_legs(self):
        return []


def _env(**overrides: str) -> dict[str, str]:
    values = {
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
    }
    values.update(overrides)
    return values


def test_runtime_guard_blocks_request_scoped_or_scaled_gateway() -> None:
    gateway = PersistentFinlabExecutionGateway(Repository(), env={})  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="persistent_execution_gateway_mode_required"):
        gateway.ensure_started()


def test_fill_callback_uses_official_trade_id_and_common_lot_share_units() -> None:
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._on_fill(
        type(
            "Fill",
            (),
            {
                "org_event": {
                    "trade_id": "trade-id-001",
                    "exchange_seq": "deal-seq-1",
                    "order_lot": "Common",
                    "quantity": 1,
                    "price": 142,
                    "ts": 123.0,
                }
            },
        )()
    )
    event_type, payload, source = gateway._events.get_nowait()
    assert event_type == "DEAL_CALLBACK"
    assert payload["broker_order_id"] == "trade-id-001"
    assert payload["filled_shares"] == 1000
    assert source == "shioaji_deal_callback"


def test_odd_lot_fill_keeps_share_units_and_official_event_id() -> None:
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._on_fill(type("Fill", (), {"org_event": {
        "event_id": "v1:SD:session:7", "trade_id": "odd-order-1", "order_lot": "IntradayOdd",
        "quantity": 209, "price": 142, "ts": 123.0,
    }})())
    event_type, payload, _ = gateway._events.get_nowait()
    assert event_type == "DEAL_CALLBACK"
    assert payload["event_id"] == "v1:SD:session:7"
    assert payload["filled_shares"] == 209


def test_fill_without_lot_type_never_assumes_board_lot() -> None:
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._on_fill(type("Fill", (), {"org_event": {
        "event_id": "v1:SD:session:8", "trade_id": "unknown-order", "quantity": 209,
    }})())
    event_type, payload, _ = gateway._events.get_nowait()
    assert event_type == "RECOVERY"
    assert "filled_shares" not in payload
    assert gateway.health()["unhealthy_reason"] == "broker_fill_lot_type_unrecognized"


def test_reconciliation_uses_enum_lot_values_for_share_units() -> None:
    class Lot(Enum):
        Common = "Common"
        IntradayOdd = "IntradayOdd"

    class Api:
        stock_account = object()

        def update_status(self, account, timeout):
            return None

        def list_trades(self):
            return [
                {"order": {"order_lot": Lot.Common, "id": "board-1"},
                 "status": {"id": "board-1", "deal_quantity": 1}},
                {"order": {"order_lot": Lot.IntradayOdd, "id": "odd-1"},
                 "status": {"id": "odd-1", "deal_quantity": 209}},
            ]

    repository = Repository()
    gateway = PersistentFinlabExecutionGateway(repository, env=_env())  # type: ignore[arg-type]
    gateway._account = type("Account", (), {"api": Api()})()
    result = gateway.reconcile_once()
    assert result["trade_count"] == 2
    assert [event[1]["filled_shares"] for event in repository.events] == [1000, 209]
    assert gateway.health()["unhealthy_reason"] is None


def test_unverified_fill_stays_unhealthy_until_its_order_is_reconciled() -> None:
    class Api:
        stock_account = object()
        trades = []

        def update_status(self, account, timeout):
            return None

        def list_trades(self):
            return self.trades

    api = Api()
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._account = type("Account", (), {"api": api})()
    gateway._on_fill(type("Fill", (), {"org_event": {
        "trade_id": "odd-1", "quantity": 209,
    }})())
    gateway.reconcile_once()
    assert gateway.health()["unhealthy_reason"] == "broker_fill_lot_type_unrecognized"
    api.trades = [{"order": {"order_lot": "IntradayOdd", "id": "odd-1"},
                   "status": {"id": "odd-1", "deal_quantity": 209}}]
    gateway.reconcile_once()
    assert gateway.health()["unhealthy_reason"] is None


def test_submit_reconciles_degraded_trade_cache_before_placing_order() -> None:
    class Api:
        stock_account = object()
        degraded = True
        refresh_count = 0

        def trade_cache_health(self, account):
            return type("Health", (), {"state": "Degraded" if self.degraded else "Healthy"})()

        def update_status(self, account, timeout):
            self.refresh_count += 1
            self.degraded = False

        def list_trades(self):
            return []

    api = Api()
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._account = type("Account", (), {"api": api})()
    gateway._started = True
    gateway._connected = True
    placements = []
    gateway._place_direct = lambda **kwargs: placements.append(kwargs) or "order-1"  # type: ignore[method-assign]
    assert gateway.submit_leg(symbol="4953", side="buy", quantity=209, price=142,
                              odd_lot=True, exchange="TSE", client_tag="ABC123") == "order-1"
    assert api.refresh_count == 1
    assert len(placements) == 1


def test_submit_does_not_place_order_while_trade_cache_remains_degraded() -> None:
    class Api:
        stock_account = object()

        def trade_cache_health(self, account):
            return type("Health", (), {"state": "Degraded"})()

        def update_status(self, account, timeout):
            return None

        def list_trades(self):
            return []

    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]
    gateway._account = type("Account", (), {"api": Api()})()
    gateway._started = True
    gateway._connected = True
    with pytest.raises(RuntimeError, match="broker_trade_cache_degraded"):
        gateway.submit_leg(symbol="4953", side="buy", quantity=209, price=142,
                           odd_lot=True, exchange="TSE", client_tag="ABC123")


def test_broker_explicit_rejection_is_distinct_from_unknown_outcome() -> None:
    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env())  # type: ignore[arg-type]

    class Api:
        stock_account = object()

        def Order(self, **kwargs):
            return kwargs

        def place_order(self, contract, order):
            return {"status": {"id": "order-1", "status": "Failed", "status_code": "88"}}

    gateway._account = type("Account", (), {"api": Api()})()
    with pytest.raises(BrokerOrderRejected):
        gateway._place_direct(symbol="4953", side="buy", quantity=209, price=142,
                              odd_lot=True, exchange="TSE", client_tag="ABC123")


def test_disconnected_session_is_replaced_by_one_controlled_recovery() -> None:
    created = []

    class Api:
        def __init__(self):
            self.stock_account = type("Account", (), {"account_id": "A1"})()
            self.logged_out = False

        def update_status(self, account, timeout):
            return None

        def list_trades(self):
            return []

        def logout(self):
            self.logged_out = True

    class Account:
        def __init__(self):
            self.api = Api()
            self.disconnected = False

        def on_order_update(self, callback): self.order_callback = callback
        def on_fill(self, callback): self.fill_callback = callback
        def on_connection(self, callback): self.connection_callback = callback
        def connect_realtime(self): return None
        def disconnect_realtime(self): self.disconnected = True

    def factory():
        account = Account()
        created.append(account)
        return account

    gateway = PersistentFinlabExecutionGateway(Repository(), env=_env(), account_factory=factory)  # type: ignore[arg-type]
    gateway.ensure_started()
    assert len(created) == 1
    gateway._on_connection("disconnected", "test")
    gateway._recover_connection()
    assert len(created) == 2
    assert created[0].disconnected is True
    assert created[0].api.logged_out is True
    assert gateway.health()["connected"] is True
    gateway.close()


def _assert_safe_gateway_log_records(records: list[logging.LogRecord], *, expected_count: int) -> None:
    assert len(records) == expected_count
    formatter = logging.Formatter()
    for rec in records:
        assert rec.exc_info is None
        formatted = formatter.format(rec)
        assert "\n" not in formatted and "\r" not in formatted
        assert "error_type=RuntimeError" in formatted
        assert "status_code=502" in formatted
        assert "msg_sha256=" in formatted
        assert "frames=" in formatted
        for forbidden in ("gw_secret_tok", "142.0", "1234567", "2330", "Authorization: Basic"):
            assert forbidden not in formatted


def _secret_broker_exc() -> RuntimeError:
    exc = RuntimeError(
        '{"token":"gw_secret_tok","price":142.0,"balance":1234567,"stock_id":"2330"} Authorization: Basic c2VjcmV0'
    )
    exc.status_code = 502  # type: ignore[attr-defined]
    return exc


def test_gateway_recover_and_close_log_allowlisted_summaries_without_raw_broker_text(caplog) -> None:
    class FailingApi:
        def __init__(self, fail_logout: bool = False) -> None:
            self.stock_account = type("Account", (), {"account_id": "A1"})()
            self.fail_logout = fail_logout

        def update_status(self, account, timeout):
            return None

        def list_trades(self):
            return []

        def logout(self):
            if self.fail_logout:
                raise _secret_broker_exc()

    class FailingAccount:
        def __init__(self, *, fail_disconnect: bool = False, fail_logout: bool = False) -> None:
            self.api = FailingApi(fail_logout=fail_logout)
            self.fail_disconnect = fail_disconnect

        def on_order_update(self, callback):
            return None

        def on_fill(self, callback):
            return None

        def on_connection(self, callback):
            return None

        def connect_realtime(self):
            return None

        def disconnect_realtime(self):
            if self.fail_disconnect:
                raise _secret_broker_exc()

    created = [
        FailingAccount(fail_disconnect=True, fail_logout=True),
        FailingAccount(fail_disconnect=True, fail_logout=True),
    ]
    gateway = PersistentFinlabExecutionGateway(
        Repository(),  # type: ignore[arg-type]
        env=_env(),
        account_factory=lambda: created.pop(0),
    )
    gateway._account = created.pop(0)
    gateway._started = True
    gateway._connected = False

    with caplog.at_level(logging.WARNING, logger="services.finlab_execution_gateway"):
        gateway._recover_connection()
        gateway.close()

    # 2 warnings in _recover_connection (disconnect + logout) + 2 errors in close (disconnect + logout)
    _assert_safe_gateway_log_records(
        [rec for rec in caplog.records if rec.levelno >= logging.WARNING],
        expected_count=4,
    )


def test_gateway_background_event_and_reconcile_loops_log_allowlisted_summaries(caplog, monkeypatch) -> None:
    from services import finlab_execution_gateway as gw_mod
    from contextlib import nullcontext

    class FailingRepo(Repository):
        def record_broker_event(self, event_type, payload, *, source):
            raise _secret_broker_exc()

        def recoverable_legs(self):
            return [{"leg_id": "leg-1", "status": "UNKNOWN"}]

    gateway = PersistentFinlabExecutionGateway(FailingRepo(), env=_env())  # type: ignore[arg-type]
    monkeypatch.setattr(gateway, "_freeze_flow_routing_with_retry", lambda **kwargs: object())
    monkeypatch.setattr(gw_mod, "flow_routing_scope", lambda routing: nullcontext())
    monkeypatch.setattr(gateway, "reconcile_once", lambda: (_ for _ in ()).throw(_secret_broker_exc()))
    gateway._connected = True

    # Trigger one iteration of _event_loop without sleeping
    gateway._enqueue("ORDER_CALLBACK", {"broker_order_id": "ord-1"}, "shioaji_order_callback")
    original_get = gateway._events.get

    def get_once(*args, **kwargs):
        item = original_get(*args, **kwargs)
        gateway._stop.set()
        return item

    monkeypatch.setattr(gateway._events, "get", get_once)
    with caplog.at_level(logging.ERROR, logger="services.finlab_execution_gateway"):
        gateway._event_loop()

    assert gateway.health()["unhealthy_reason"] == "broker_event_persistence_failed"
    _assert_safe_gateway_log_records(
        [rec for rec in caplog.records if rec.levelno >= logging.ERROR],
        expected_count=1,
    )

    # Trigger one iteration of _reconcile_loop without waiting 10s
    caplog.clear()
    gateway._stop.clear()
    gateway._unhealthy_reason = None
    wait_calls = {"count": 0}

    def fake_wait(_timeout):
        wait_calls["count"] += 1
        return wait_calls["count"] > 1

    monkeypatch.setattr(gateway._stop, "wait", fake_wait)
    with caplog.at_level(logging.ERROR, logger="services.finlab_execution_gateway"):
        gateway._reconcile_loop()

    assert gateway.health()["unhealthy_reason"] == "broker_reconciliation_failed"
    _assert_safe_gateway_log_records(
        [rec for rec in caplog.records if rec.levelno >= logging.ERROR],
        expected_count=1,
    )


def test_cr_r2_broken_exception_str_and_response_keep_event_loop_alive_and_finish_recover_close(
    caplog, monkeypatch
) -> None:
    """CR r2 Must-Fix #1: an exception whose `__str__` or `.response` property raises
    MUST NOT kill `_event_loop`, abort `_recover_connection`, or leave `_account` set in `close()`."""
    from contextlib import nullcontext
    from services import finlab_execution_gateway as gw_mod
    from services.broker_execution_contract import format_safe_exception_summary

    class BrokenStrExc(RuntimeError):
        def __str__(self) -> str:
            raise RuntimeError("boom_in_str")

    class BrokenResponseExc(RuntimeError):
        @property
        def response(self):
            raise RuntimeError("boom_in_response")

    for bad_exc in (BrokenStrExc("x"), BrokenResponseExc("y")):
        assert format_safe_exception_summary(bad_exc) == "diagnostic_unavailable"

        # 1. _event_loop survives broken exception on event #1 and processes event #2
        processed: list[str] = []

        class FirstFailsRepo(Repository):
            def record_broker_event(self, event_type, payload, *, source):
                if payload.get("broker_order_id") == "ord-1":
                    raise bad_exc
                processed.append(str(payload.get("broker_order_id")))

        gateway = PersistentFinlabExecutionGateway(FirstFailsRepo(), env=_env())  # type: ignore[arg-type]
        monkeypatch.setattr(gateway, "_freeze_flow_routing_with_retry", lambda **kwargs: object())
        monkeypatch.setattr(gw_mod, "flow_routing_scope", lambda routing: nullcontext())
        gateway._connected = True
        gateway._enqueue("ORDER_CALLBACK", {"broker_order_id": "ord-1"}, "shioaji_order_callback")
        gateway._enqueue("ORDER_CALLBACK", {"broker_order_id": "ord-2"}, "shioaji_order_callback")

        orig_get = gateway._events.get
        seen_count = {"n": 0}

        def get_two(*args, **kwargs):
            item = orig_get(*args, **kwargs)
            seen_count["n"] += 1
            if seen_count["n"] >= 2:
                gateway._stop.set()
            return item

        monkeypatch.setattr(gateway._events, "get", get_two)
        with caplog.at_level(logging.ERROR, logger="services.finlab_execution_gateway"):
            gateway._event_loop()
        assert processed == ["ord-2"]
        assert any("diagnostic_unavailable" in rec.getMessage() for rec in caplog.records)

        # 2. _recover_connection still reconnects even when disconnect & logout raise broken exceptions
        reconnected = {"called": False}

        class BrokenApi:
            def logout(self):
                raise bad_exc

        class BrokenAccount:
            def __init__(self) -> None:
                self.api = BrokenApi()

            def disconnect_realtime(self):
                raise bad_exc

        fresh_account = object()
        gateway._account = BrokenAccount()
        monkeypatch.setattr(gateway, "_connect_account", lambda: (reconnected.__setitem__("called", True), fresh_account)[1])
        monkeypatch.setattr(gateway, "reconcile_once", lambda: None)
        gateway._recover_connection()
        assert reconnected["called"] is True
        assert gateway._account is fresh_account
        assert gateway._connected is True

        # 3. close() still clears _account even when disconnect & logout raise broken exceptions
        gateway._account = BrokenAccount()
        gateway._started = True
        gateway._connected = True
        gateway.close()
        assert gateway._account is None
        assert gateway._connected is False

