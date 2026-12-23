from __future__ import annotations

import importlib.util
import sys
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.routing import APIRoute


MODULE_PATH = Path(__file__).resolve().parents[1] / "main.py"
SPEC = importlib.util.spec_from_file_location("shioaji_research_test", MODULE_PATH)
assert SPEC and SPEC.loader
research = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(research)


UNKNOWN_SYMBOL = "ZZZZ99"


class FakeContracts:
    """Shape of SDK 1.8 ``ContractsApi``: no ``.stocks``; ``get`` answers None for an unknown code."""

    @staticmethod
    def get(code: str, region=None, security_type=None, exchange=None):
        assert getattr(security_type, "name", security_type) == "Stock", security_type
        return None if code == UNKNOWN_SYMBOL else {"code": code}


class FakeApi:
    contracts = FakeContracts()

    @staticmethod
    def logout() -> None:
        pass

    @staticmethod
    def kbars(contract, start: str, end: str):
        assert contract == {"code": "2441"}
        assert start == "2026-07-07"
        assert end == "2026-07-14"
        return {
            "ts": [datetime(2026, 7, 14, 1, 1, tzinfo=timezone.utc)],
            "Open": [143],
            "High": [145],
            "Low": [142],
            "Close": [144.5],
            "Volume": [1000],
        }

    @staticmethod
    def usage():
        return type("Usage", (), {
            "connections": 1,
            "bytes": 1000,
            "limit_bytes": 500_000_000,
            "remaining_bytes": 499_999_000,
        })()


def _iter_api_routes(routes):
    for route in routes:
        if isinstance(route, APIRoute):
            yield route
        else:
            orig_router = getattr(route, "original_router", None)
            if orig_router is not None:
                yield from _iter_api_routes(orig_router.routes)
            elif hasattr(route, "routes"):
                yield from _iter_api_routes(route.routes)


def test_kbars_are_normalized_without_execution_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(research, "api", FakeApi())
    monkeypatch.setattr(research, "connected", True)
    rows = research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert rows == [{
        "ts": "2026-07-14T09:01:00+08:00",
        "open": 143.0,
        "high": 145.0,
        "low": 142.0,
        "close": 144.5,
        "volume": 1000.0,
    }]
    paths = {route.path for route in _iter_api_routes(research.app.routes)}
    assert "/kbars/{symbol}" in paths
    assert not paths.intersection({"/quote/{symbol}", "/orders", "/market-risk"})
    assert "/kbars/batch" in paths


def test_batch_kbars_preserves_per_symbol_results(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    calls: list[str] = []

    def fake_get(symbol: str, start: str, end: str, limit: int = 5000):
        calls.append(symbol)
        if symbol == "1785":
            raise LookupError("stock_contract_not_found:1785")
        return [{"ts": "2026-07-24T09:01:00+08:00", "close": 100.0}]

    monkeypatch.setattr(research, "get_kbars", fake_get)
    result = research.kbars_batch_endpoint(
        research.KbarsBatchRequest(
            symbols=["2441", "1785", "2441"],
            start="2026-07-17",
            end="2026-07-24",
        ),
        authorization="Bearer test-token",
    )

    assert calls == ["2441", "1785"]
    assert result["status"] == "partial"
    assert result["requested"] == 2
    assert result["succeeded"] == 1
    assert result["failed"] == 1
    assert [row["status"] for row in result["results"]] == ["ok", "error"]


def test_auth_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(research, "SERVICE_TOKEN", "")
    with pytest.raises(HTTPException) as exc:
        research.verify_token(None)
    assert exc.value.status_code == 503


def test_kbars_fail_with_explicit_bandwidth_error(monkeypatch: pytest.MonkeyPatch) -> None:
    class ExhaustedApi(FakeApi):
        @staticmethod
        def usage():
            return type("Usage", (), {
                "connections": 1,
                "bytes": 600_000_000,
                "limit_bytes": 500_000_000,
                "remaining_bytes": -100_000_000,
            })()

    monkeypatch.setattr(research, "api", ExhaustedApi())
    monkeypatch.setattr(research, "connected", True)
    monkeypatch.setattr(research, "_usage_cache", None)
    monkeypatch.setattr(research, "_usage_cache_at", 0.0)
    with pytest.raises(HTTPException) as exc:
        research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert exc.value.status_code == 429
    assert "bandwidth_exhausted" in str(exc.value.detail)


def test_3004_sparse_tail_is_rebuilt_from_ticks_not_missing_kbars():
    rows = research.warmup_bars_from_ticks({
        "ts": ["2026-10-06T13:19:30+08:00", "2026-10-06T13:23:10+08:00",
               "2026-10-06T13:24:20+08:00", "2026-10-06T13:30:00+08:00"],
        "close": [122, 121.5, 121.5, 999], "volume": [1, 1, 7, 1000],
    }, "2026-10-06")
    assert len(rows) == 6
    assert [row["volume"] for row in rows] == [1, 0, 0, 0, 1, 7]
    assert [row["close"] for row in rows] == [122, 122, 122, 122, 121.5, 121.5]
    assert rows[-1]["ts"] == "2026-10-06T13:25:00+08:00"
    assert max(row["high"] for row in rows) == 122  # auction excluded


def test_warmup_uses_previous_real_trade_for_empty_tail_minutes():
    rows = research.warmup_bars_from_ticks({
        "ts": ["2026-10-06T13:12:00+08:00"], "close": [121], "volume": [2],
    }, "2026-10-06")
    assert all(row["volume"] == 0 and row["close"] == 121 for row in rows)


@pytest.mark.parametrize("payload,reason", [
    ({"ts": [], "close": [], "volume": []}, "seed_missing"),
    ({"ts": ["2026-10-06T13:19:00+08:00"], "close": [122], "volume": []}, "length_mismatch"),
    ({"ts": ["2026-10-06T13:19:00+08:00"], "close": [float("nan")], "volume": [1]}, "invalid_trade"),
    ({"ts": ["2026-10-06T13:19:00+08:00"], "close": [122], "volume": [-1]}, "invalid_trade"),
    ({"ts": ["2026-10-06T13:19:00+08:00"], "close": [122], "volume": [1], "simtrade": [1]}, "seed_missing"),
])
def test_warmup_never_fabricates_prices_for_bad_or_missing_ticks(payload, reason):
    with pytest.raises(HTTPException, match=reason):
        research.warmup_bars_from_ticks(payload, "2026-10-06")


def test_warmup_endpoint_requires_auth_and_a_completed_previous_session(monkeypatch):
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    with pytest.raises(HTTPException) as exc:
        research.atr_warmup_endpoint("3004", "2026-10-06", authorization="Bearer wrong")
    assert exc.value.status_code == 401
    with pytest.raises(HTTPException) as exc:
        research.atr_warmup_endpoint("3004", research.datetime.now(research.TW_TZ).date().isoformat(), authorization="Bearer test-token")
    assert exc.value.status_code == 400


def test_atr_warmup_blocks_1_legacy_snapshot_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    payload = {
        "ts": ["2026-10-06T13:19:30+08:00", "2026-10-06T13:23:10+08:00", "2026-10-06T13:24:20+08:00"],
        "close": [122.0, 121.5, 121.5],
        "volume": [1, 1, 7],
    }
    monkeypatch.setattr(research, "api", FakeApi())
    monkeypatch.setattr(research, "connected", True)
    monkeypatch.setattr(research, "_query_warmup_ticks", lambda symbol, date: payload)

    body = research.atr_warmup_endpoint("3004", "2026-10-06", authorization="Bearer test-token")
    assert set(body.keys()) == {"status", "symbol", "date", "source", "completed_only", "count", "data"}
    assert "blocks" not in body
    assert body["status"] == "ok"
    assert body["symbol"] == "3004"
    assert body["date"] == "2026-10-06"
    assert body["source"] == "shioaji_ticks_atr_warmup_v1"
    assert body["completed_only"] is True
    assert body["count"] == 6
    assert len(body["data"]) == 6
    assert body["data"][0]["ts"] == "2026-10-06T13:20:00+08:00"
    assert body["data"][-1]["ts"] == "2026-10-06T13:25:00+08:00"


def test_atr_warmup_blocks_4_returns_21_rows_with_seed_forward_fill_and_simtrade_exclusion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    payload = {
        "ts": [
            "2026-10-06T12:58:00+08:00",  # real seed trade before 13:04
            "2026-10-06T13:03:00+08:00",  # simtrade must be ignored
            "2026-10-06T13:05:10+08:00",  # block 1 (13:05-13:09)
            "2026-10-06T13:11:30+08:00",  # block 2 (13:10-13:14)
            "2026-10-06T13:19:45+08:00",  # block 3 (13:15-13:19)
            "2026-10-06T13:24:15+08:00",  # block 4 (13:20-13:24)
            "2026-10-06T13:30:00+08:00",  # closing auction excluded
        ],
        "close": [100.0, 999.0, 102.0, 101.0, 103.5, 104.0, 500.0],
        "volume": [5, 50, 2, 3, 4, 6, 1000],
        "simtrade": [0, 1, 0, 0, 0, 0, 0],
    }
    monkeypatch.setattr(research, "api", FakeApi())
    monkeypatch.setattr(research, "connected", True)
    monkeypatch.setattr(research, "_query_warmup_ticks", lambda symbol, date: payload)

    body = research.atr_warmup_endpoint("3004", "2026-10-06", blocks=4, authorization="Bearer test-token")
    assert body["status"] == "ok"
    assert body["source"] == "shioaji_ticks_atr_warmup_v1"
    assert body["completed_only"] is True
    assert body["blocks"] == 4
    assert body["count"] == 21
    rows = body["data"]
    assert len(rows) == 21
    assert rows[0]["ts"] == "2026-10-06T13:05:00+08:00"  # end-label for 13:04 start
    assert rows[-1]["ts"] == "2026-10-06T13:25:00+08:00"  # end-label for 13:24 start
    # 13:04 minute forward-filled from 12:58 seed (100.0), ignoring 13:03 simtrade (999.0)
    assert rows[0]["close"] == 100.0 and rows[0]["volume"] == 0.0
    # 13:05 has real trade 102.0; 13:06..13:10 forward-fill 102.0 with volume 0
    assert rows[1]["close"] == 102.0 and rows[1]["volume"] == 2.0
    assert all(rows[i]["close"] == 102.0 and rows[i]["volume"] == 0.0 for i in range(2, 7))
    # 13:11 has 101.0, 13:19 has 103.5, 13:24 has 104.0; auction 500.0 never leaks
    assert rows[7]["close"] == 101.0 and rows[7]["volume"] == 3.0
    assert rows[15]["close"] == 103.5 and rows[15]["volume"] == 4.0
    assert rows[20]["close"] == 104.0 and rows[20]["volume"] == 6.0
    assert max(r["high"] for r in rows) == 104.0


@pytest.mark.parametrize("blocks,expected_count,first_ts", [
    (2, 11, "2026-10-06T13:15:00+08:00"),
    (3, 16, "2026-10-06T13:10:00+08:00"),
])
def test_atr_warmup_intermediate_block_counts(blocks: int, expected_count: int, first_ts: str) -> None:
    rows = research.warmup_bars_from_ticks({
        "ts": ["2026-10-06T13:00:00+08:00"],
        "close": [50.0],
        "volume": [10],
    }, "2026-10-06", blocks=blocks)
    assert len(rows) == expected_count
    assert rows[0]["ts"] == first_ts
    assert rows[-1]["ts"] == "2026-10-06T13:25:00+08:00"


@pytest.mark.parametrize("bad_blocks", [0, -1, 5, 99, True])
def test_atr_warmup_rejects_out_of_range_blocks_with_400(monkeypatch: pytest.MonkeyPatch, bad_blocks: int) -> None:
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    with pytest.raises(HTTPException) as exc:
        research.atr_warmup_endpoint("3004", "2026-10-06", blocks=bad_blocks, authorization="Bearer test-token")
    assert exc.value.status_code == 400
    with pytest.raises(HTTPException) as exc2:
        research.warmup_bars_from_ticks({"ts": [], "close": [], "volume": []}, "2026-10-06", blocks=bad_blocks)
    assert exc2.value.status_code == 400


class ShioajiConnectionError(Exception):
    """Same class name as the SDK error raised after a broker-side session reset."""


class DeadSessionApi(FakeApi):
    @staticmethod
    def usage():
        raise ShioajiConnectionError("SessionNotEstablished")


def _dead_session(monkeypatch: pytest.MonkeyPatch, logins: list[str], *, login_ok: bool = True) -> None:
    monkeypatch.setattr(research, "api", DeadSessionApi())
    monkeypatch.setattr(research, "connected", True)
    monkeypatch.setattr(research, "_usage_cache", None)
    monkeypatch.setattr(research, "_usage_cache_at", 0.0)
    monkeypatch.setattr(research, "_last_reconnect_at", -research.math.inf)
    monkeypatch.setattr(research, "_reconnect_failures", 0)
    monkeypatch.setattr(research, "_relogin_unverified", False)

    def fake_init() -> None:
        logins.append("login")
        if not login_ok:
            raise ConnectionError("broker login refused")
        research.api = FakeApi()
        research.connected = True

    monkeypatch.setattr(research, "init_shioaji", fake_init)


def test_dead_session_reconnects_once_and_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    rows = research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert logins == ["login"]
    assert rows[0]["close"] == 144.5
    assert research.connected is True


def test_failed_relogin_answers_503_not_500(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins, login_ok=False)
    with pytest.raises(HTTPException) as caught:
        research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert caught.value.status_code == 503
    assert "shioaji_research_session_unavailable" in str(caught.value.detail)
    assert research.connected is False


def test_relogin_is_rate_limited_by_cooldown(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins, login_ok=False)
    for _ in range(3):
        with pytest.raises(HTTPException) as caught:
            research.get_kbars("2441", "2026-07-07", "2026-07-14")
        assert caught.value.status_code == 503
    assert logins == ["login"]


def test_non_session_errors_do_not_trigger_relogin(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    monkeypatch.setattr(research, "api", FakeApi())

    def missing_contract(symbol: str, start: str, end: str):
        raise LookupError(f"stock_contract_not_found:{symbol}")

    monkeypatch.setattr(research, "_query_kbars", missing_contract)
    with pytest.raises(LookupError):
        research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert logins == []


def test_warmup_recovers_a_dead_session_too(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    monkeypatch.setattr(research, "_query_warmup_ticks", lambda symbol, date: {"ok": True})
    monkeypatch.setattr(research, "warmup_bars_from_ticks", lambda payload, date: [{"seen": payload}])
    assert research.get_atr_warmup("2441", "2026-07-13") == [{"seen": {"ok": True}}]
    assert logins == ["login"]


def test_login_in_progress_answers_503_without_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    assert research._session_lock.acquire(blocking=False)  # another request is mid-login
    try:
        with pytest.raises(HTTPException) as caught:
            research.get_kbars("2441", "2026-07-07", "2026-07-14")
    finally:
        research._session_lock.release()
    assert caught.value.status_code == 503
    assert logins == []


def test_usage_probe_heals_a_dead_session(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    body = research.usage_endpoint("Bearer test-token")
    assert body["status"] == "ok"
    assert logins == ["login"]


def test_usage_probe_with_no_session_reconnects(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    monkeypatch.setattr(research, "api", None)
    monkeypatch.setattr(research, "connected", False)
    monkeypatch.setattr(research, "SERVICE_TOKEN", "test-token")
    assert research.usage_endpoint("Bearer test-token")["status"] == "ok"
    assert logins == ["login"]


def test_half_open_login_is_logged_out(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    logged_out: list[bool] = []

    class HalfOpen:
        def __init__(self, simulation: bool) -> None:
            pass

        def login(self, **_: object) -> None:
            raise ShioajiConnectionError("login failed after session opened")

        def logout(self) -> None:
            logged_out.append(True)

    monkeypatch.setitem(sys.modules, "shioaji", types.SimpleNamespace(Shioaji=HalfOpen))
    monkeypatch.setattr(research, "API_KEY", "k")
    monkeypatch.setattr(research, "SECRET_KEY", "s")
    monkeypatch.setattr(research, "api", None)
    monkeypatch.setattr(research, "connected", False)
    with pytest.raises(ShioajiConnectionError):
        research.init_shioaji()
    assert logged_out == [True]
    assert research.api is None


def test_cooldown_starts_when_the_attempt_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins, login_ok=False)
    clock = iter([0.0, 100.0, 110.0])  # attempt starts at 0, ends at 100, next check at 110
    monkeypatch.setattr(research.time, "monotonic", lambda: next(clock))
    assert research._reconnect_session() is False
    assert research._reconnect_session() is False  # 10 s after the end: still cooling down
    assert logins == ["login"]


class MarketDataQueryUsageLimitError(Exception):
    """Same class name as the SDK 1.8 error for a spent daily data quota."""


def test_sdk_usage_limit_error_keeps_the_429_bandwidth_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    class QuotaSpentApi(FakeApi):
        @staticmethod
        def kbars(contract, start: str, end: str):
            raise MarketDataQueryUsageLimitError("daily usage limit")

        @staticmethod
        def ticks(contract, **_: object):
            raise MarketDataQueryUsageLimitError("daily usage limit")

    monkeypatch.setattr(research, "api", QuotaSpentApi())
    monkeypatch.setattr(research, "connected", True)
    monkeypatch.setattr(research, "_usage_cache", None)
    monkeypatch.setattr(research, "_usage_cache_at", 0.0)
    monkeypatch.setitem(sys.modules, "shioaji", types.SimpleNamespace(
        TicksQueryType=types.SimpleNamespace(RangeTime="RangeTime"),
        SecurityType=types.SimpleNamespace(Stock=types.SimpleNamespace(name="Stock")),
    ))
    for call in (
        lambda: research.get_kbars("2441", "2026-07-07", "2026-07-14"),
        lambda: research.get_atr_warmup("2441", "2026-07-14"),
    ):
        with pytest.raises(HTTPException) as exc:
            call()
        assert exc.value.status_code == 429
        assert "shioaji_research_bandwidth_exhausted" in str(exc.value.detail)


def test_pinned_sdk_still_exposes_the_names_this_service_uses() -> None:
    import inspect

    sj = pytest.importorskip("shioaji")
    if not hasattr(sj, "__version__"):
        pytest.skip("shioaji is stubbed in this process")
    assert sj.__version__ == "1.8.0"
    assert sj.TicksQueryType.RangeTime is not None
    assert {"ShioajiConnectionError", "MarketDataQueryUsageLimitError", "AuthError", "TokenError"} <= set(dir(sj))
    assert {"api_key", "secret_key", "subscribe_trade"} <= set(inspect.signature(sj.Shioaji.login).parameters)
    assert {"contract", "date", "query_type", "time_start", "time_end", "timeout"} <= set(
        inspect.signature(sj.Shioaji.ticks).parameters
    )
    assert {"contract", "start", "end"} <= set(inspect.signature(sj.Shioaji.kbars).parameters)
    for name in ("logout", "usage", "contracts"):
        assert hasattr(sj.Shioaji, name), name
    # 1.8 api.contracts is a ContractsApi: lookups go through get(code, security_type=...);
    # there is no .stocks, so the fake above must not offer one either.
    assert sj.ContractsApi.__name__ == "ContractsApi"
    assert callable(getattr(sj.ContractsApi, "get", None))
    assert not hasattr(sj.ContractsApi, "stocks")
    get_params = set(inspect.signature(sj.ContractsApi.get).parameters)
    assert {"code", "security_type"} <= get_params
    assert set(inspect.signature(FakeContracts.get).parameters) <= get_params
    assert not hasattr(FakeContracts, "stocks")
    assert sj.SecurityType.Stock.name == "Stock"


class AuthError(Exception):
    """Same class name as the SDK 1.8 error for a logged-out or expired session."""


def test_sdk_auth_error_counts_as_a_dead_session(monkeypatch: pytest.MonkeyPatch) -> None:
    assert research._is_session_error(AuthError("Not authenticated"))
    assert not research._is_session_error(LookupError("stock_contract_not_found:1785"))
    logins: list[str] = []
    _dead_session(monkeypatch, logins)

    class LoggedOutApi(FakeApi):
        @staticmethod
        def usage():
            raise AuthError("Not authenticated")

    monkeypatch.setattr(research, "api", LoggedOutApi())
    rows = research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert logins == ["login"]
    assert rows[0]["close"] == 144.5


def test_unknown_symbol_is_a_lookup_error_not_a_dead_session(monkeypatch: pytest.MonkeyPatch) -> None:
    logins: list[str] = []
    _dead_session(monkeypatch, logins)
    monkeypatch.setattr(research, "api", FakeApi())

    def ticks(*_: object, **__: object):
        raise AssertionError("no tick query for an unknown contract")

    monkeypatch.setattr(FakeApi, "ticks", staticmethod(ticks), raising=False)
    with pytest.raises(LookupError, match=f"stock_contract_not_found:{UNKNOWN_SYMBOL}"):
        research.get_kbars(UNKNOWN_SYMBOL, "2026-07-07", "2026-07-14")
    with pytest.raises(LookupError, match=f"stock_contract_not_found:{UNKNOWN_SYMBOL}"):
        research.get_atr_warmup(UNKNOWN_SYMBOL, "2026-07-14")
    assert logins == []


def test_login_does_not_subscribe_to_trade_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict = {}

    class Client:
        def __init__(self, simulation: bool) -> None:
            seen["simulation"] = simulation

        def login(self, **kwargs: object) -> list:
            seen.update(kwargs)
            return []

    monkeypatch.setitem(sys.modules, "shioaji", types.SimpleNamespace(Shioaji=Client))
    monkeypatch.setattr(research, "API_KEY", "k")
    monkeypatch.setattr(research, "SECRET_KEY", "s")
    monkeypatch.setattr(research, "api", None)
    monkeypatch.setattr(research, "connected", False)
    research.init_shioaji()
    assert seen["simulation"] is True
    assert seen["subscribe_trade"] is False  # SDK 1.8 defaults to True
    assert research.connected is True


def test_failed_logout_is_counted_and_shown_on_health(monkeypatch: pytest.MonkeyPatch) -> None:
    class Busy(FakeApi):
        @staticmethod
        def logout() -> None:
            raise RuntimeError("concurrent API call(s) still in progress")

    monkeypatch.setattr(research, "_logout_failures", 0)
    monkeypatch.setattr(research, "_last_logout_failure", None)
    monkeypatch.setattr(research, "api", Busy())
    monkeypatch.setattr(research, "connected", True)
    research.shutdown_shioaji()  # never raises
    assert research.api is None and research.connected is False
    assert research._logout_failures == 1
    body = research.health()
    assert body["logout_failures"] == 1
    assert body["last_logout_failure"] == "shutdown:RuntimeError"
    research.shutdown_shioaji()  # nothing left to log out
    assert research._logout_failures == 1


class DeadAuthApi(FakeApi):
    """Logged in, yet every call answers like an expired session."""

    @staticmethod
    def usage():
        raise AuthError("Not authenticated")


@pytest.mark.parametrize("relogin", ["refused", "accepted_but_queries_unauthorized"])
def test_relogins_that_do_not_heal_back_off(monkeypatch: pytest.MonkeyPatch, relogin: str) -> None:
    logins: list[float] = []
    now = [0.0]
    _dead_session(monkeypatch, [])
    monkeypatch.setattr(research, "api", DeadAuthApi())
    monkeypatch.setattr(research.time, "monotonic", lambda: now[0])

    def fake_init() -> None:
        logins.append(now[0])
        if relogin == "refused":
            raise ConnectionError("broker login refused")
        research.api = DeadAuthApi()
        research.connected = True

    monkeypatch.setattr(research, "init_shioaji", fake_init)
    for second in range(0, 3600, 5):  # one request every 5 s for an hour
        now[0] = float(second)
        with pytest.raises(HTTPException) as caught:
            research.get_kbars("2441", "2026-07-07", "2026-07-14")
        assert caught.value.status_code == 503
    gaps = [later - earlier for earlier, later in zip(logins, logins[1:])]
    assert gaps == [60, 120, 240, 480, 600, 600, 600, 600]  # was a flat 30 s: 120 logins an hour
    assert research.health()["reconnect_failures"] == len(logins)

    # Once a re-login works, the cooldown is back to its base.
    def healthy_init() -> None:
        logins.append(now[0])
        research.api = FakeApi()
        research.connected = True

    monkeypatch.setattr(research, "init_shioaji", healthy_init)
    now[0] = logins[-1] + 600
    assert research.get_kbars("2441", "2026-07-07", "2026-07-14")[0]["close"] == 144.5
    assert research._reconnect_failures == 0
    assert research.health()["reconnect_cooldown_seconds"] == 30


class TokenError(Exception):
    """Same class name as the SDK 1.8 error for an expired token; the text carries no session marker."""


def test_session_error_is_recognised_by_type_alone() -> None:
    assert research._is_session_error(TokenError("expired"))
    assert research._is_session_error(AuthError("denied"))


def test_a_working_first_call_resets_the_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    _dead_session(monkeypatch, [])
    monkeypatch.setattr(research, "api", FakeApi())
    monkeypatch.setattr(research, "_reconnect_failures", 4)
    assert research._effective_reconnect_cooldown() == 480
    research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert research._reconnect_failures == 0
    assert research._effective_reconnect_cooldown() == 30


def _naive_tw_epoch_ns(text: str) -> int:
    """SDK Taiwan kbar/tick ts: Taipei wall-clock time encoded as if it were UTC."""
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp()) * 1_000_000_000


# 14:30 is outside the regular session: a numeric ts is never re-guessed from a session window.
@pytest.mark.parametrize("wall_clock", [
    "2026-10-30T09:01:00", "2026-10-30T13:25:00", "2026-10-30T13:30:00", "2026-10-30T14:30:00",
])
def test_numeric_sdk_ts_is_taipei_wall_clock_including_the_closing_auction(wall_clock: str) -> None:
    raw = _naive_tw_epoch_ns(wall_clock)
    for value in (raw, raw // 1_000_000, str(raw)):
        assert research._normalize_datetime(value).isoformat() == wall_clock + "+08:00"


def test_kbars_keep_the_1330_closing_auction_bar(monkeypatch: pytest.MonkeyPatch) -> None:
    class Api(FakeApi):
        @staticmethod
        def kbars(contract, start: str, end: str):
            stamps = ["2026-07-14T09:01:00", "2026-07-14T13:25:00", "2026-07-14T13:30:00"]
            return {
                "ts": [_naive_tw_epoch_ns(text) for text in stamps],
                "Open": [143, 144, 145], "High": [145, 145, 146], "Low": [142, 143, 144],
                "Close": [144.5, 144, 145.5], "Volume": [1000, 10, 900],
            }

    monkeypatch.setattr(research, "api", Api())
    monkeypatch.setattr(research, "connected", True)
    rows = research.get_kbars("2441", "2026-07-07", "2026-07-14")
    assert [row["ts"] for row in rows] == [
        "2026-07-14T09:01:00+08:00", "2026-07-14T13:25:00+08:00", "2026-07-14T13:30:00+08:00",
    ]
    assert rows[-1]["close"] == 145.5


def test_warmup_reads_numeric_tick_ts_as_taipei_wall_clock():
    rows = research.warmup_bars_from_ticks({
        "ts": [_naive_tw_epoch_ns(t) for t in ("2026-10-06T13:12:00", "2026-10-06T13:21:30")],
        "close": [121, 123], "volume": [2, 3],
    }, "2026-10-06")
    assert [row["ts"] for row in rows][0] == "2026-10-06T13:20:00+08:00"
    assert rows[2]["close"] == 123 and rows[1]["close"] == 121


@pytest.mark.parametrize("value,expected", [
    (datetime(2026, 10, 30, 13, 30, tzinfo=timezone.utc), "2026-10-30T13:30:00+08:00"),
    ("2026-10-30T13:30:00Z", "2026-10-30T13:30:00+08:00"),
    (datetime(2026, 10, 30, 5, 30, tzinfo=timezone.utc), "2026-10-30T13:30:00+08:00"),
    ("2026-10-30T13:30:00+08:00", "2026-10-30T13:30:00+08:00"),
    ("2026-10-30T13:30:00", "2026-10-30T13:30:00+08:00"),
])
def test_aware_and_text_inputs_keep_the_closing_auction_at_1330(value, expected: str) -> None:
    assert research._normalize_datetime(value).isoformat() == expected
