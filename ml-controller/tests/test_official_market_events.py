"""Ex-dividend forecast and TPEX restriction proxy against responses recorded 2026-12-03."""
import asyncio
import json
from pathlib import Path

import httpx
import pytest

from routers import sector_flow
from services import official_market_events as events

FIXTURES = Path(__file__).parent / "fixtures" / "official_market_events"


def fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def test_twse_twt48u_all_parses_dates_types_and_amounts():
    rows = events.parse_twse_ex_dividend(json.loads(fixture("twse_twt48u_all_20261203.json")))
    assert len(rows) == 46  # 61 rows, 15 are lettered ETF/ETN codes outside the forecast's symbol rule
    by_symbol = {row["symbol"]: row for row in rows}
    assert by_symbol["00713"] == {"symbol": "00713", "ex_date": "2026-12-21", "type": "cash",
                                  "cash_dividend": None, "stock_dividend": None}
    assert all(row["ex_date"].startswith("202") for row in rows)


def test_tpex_exright_prepost_parses_dates_types_and_amounts():
    rows = events.parse_tpex_ex_dividend(json.loads(fixture("tpex_exright_prepost_20261203.json")))
    assert len(rows) == 14
    darfon = next(row for row in rows if row["symbol"] == "6523")
    assert darfon == {"symbol": "6523", "ex_date": "2026-11-26", "type": "cash", "cash_dividend": 4.0, "stock_dividend": None}
    assert {row["type"] for row in rows} <= {"cash", "stock", "both"}


def test_schema_drift_and_html_bodies_raise():
    with pytest.raises(events.OfficialSourceUnavailable, match="schema_missing"):
        events.parse_twse_ex_dividend([{"證券代號": "2330", "除權息日期": "115/12/08"}])  # retired TWT48U shape
    with pytest.raises(events.OfficialSourceUnavailable, match="body_not_array"):
        events.parse_tpex_ex_dividend({"message": "maintenance"})
    with pytest.raises(events.OfficialSourceUnavailable, match="non_json:<html>"):
        events.decode_json_array(fixture("twse_twt48u_retired_302.html"), "twse_ex_dividend")
    assert events.parse_tpex_ex_dividend([]) == []


class _Client:
    """Serves recorded bodies by URL; a URL listed in `redirects` answers like the retired endpoints."""

    def __init__(self, bodies: dict[str, str], redirects: set[str] = frozenset(), failures: dict[str, int] | None = None, **_):
        self.bodies, self.redirects, self.failures, self.calls = bodies, redirects, dict(failures or {}), []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def get(self, url, **kwargs):
        self.calls.append(url)
        assert kwargs.get("follow_redirects") is False
        request = httpx.Request("GET", url)
        if url in self.redirects:
            return httpx.Response(302, request=request, headers={"location": "https://openapi.twse.com.tw/404.html"},
                                  text=fixture("twse_twt48u_retired_302.html"))
        if self.failures.get(url, 0) > 0:
            self.failures[url] -= 1
            return httpx.Response(503, request=request, text="busy")
        return httpx.Response(200, request=request, text=self.bodies[url])


def _install(monkeypatch, client):
    async def no_sleep(_):
        return None
    monkeypatch.setattr(sector_flow.httpx, "AsyncClient", lambda **_: client)
    monkeypatch.setattr(events.asyncio, "sleep", no_sleep)


def test_ex_dividend_endpoint_returns_both_markets(monkeypatch):
    client = _Client({
        events.TWSE_EX_DIVIDEND_URL: fixture("twse_twt48u_all_20261203.json"),
        events.TPEX_EX_DIVIDEND_URL: fixture("tpex_exright_prepost_20261203.json"),
    }, failures={events.TPEX_EX_DIVIDEND_URL: 1})
    _install(monkeypatch, client)
    rows = asyncio.run(sector_flow.proxy_twse_ex_dividend())
    assert len(rows) == 46 + 14
    assert client.calls.count(events.TPEX_EX_DIVIDEND_URL) == 2  # one 503 retried


def test_ex_dividend_endpoint_fails_loudly_on_a_retired_endpoint(monkeypatch):
    client = _Client({events.TWSE_EX_DIVIDEND_URL: fixture("twse_twt48u_all_20261203.json")},
                     redirects={events.TPEX_EX_DIVIDEND_URL})
    _install(monkeypatch, client)
    with pytest.raises(sector_flow.HTTPException) as caught:
        asyncio.run(sector_flow.proxy_twse_ex_dividend())
    assert caught.value.status_code == 502
    assert "tpex_ex_dividend:http_302" in caught.value.detail


def test_tpex_openapi_proxy_is_allowlisted_and_verbatim(monkeypatch):
    url = events.TPEX_OPENAPI_BASE + "tpex_disposal_information"
    client = _Client({url: fixture("tpex_disposal_information_20261203.json")})
    _install(monkeypatch, client)
    body = asyncio.run(sector_flow.proxy_tpex_openapi("tpex_disposal_information"))
    assert body == json.loads(fixture("tpex_disposal_information_20261203.json"))
    with pytest.raises(sector_flow.HTTPException) as caught:
        asyncio.run(sector_flow.proxy_tpex_openapi("tpex_mainboard_daily_close_quotes"))
    assert caught.value.status_code == 404


def test_tpex_openapi_proxy_allows_financials_and_valuation_datasets(monkeypatch):
    expected = {
        "tpex_mainboard_peratio_analysis",
        "mopsfin_t187ap06_O_ci",
        "mopsfin_t187ap06_O_bd",
        "mopsfin_t187ap06_O_basi",
        "mopsfin_t187ap06_O_ins",
        "mopsfin_t187ap06_O_fh",
        "mopsfin_t187ap06_O_mim",
        "mopsfin_t187ap07_O_ci",
        "mopsfin_t187ap07_O_bd",
        "mopsfin_t187ap07_O_basi",
        "mopsfin_t187ap07_O_ins",
        "mopsfin_t187ap07_O_fh",
        "mopsfin_t187ap07_O_mim",
        "mopsfin_t187ap04_O",
    }
    assert expected <= events.TPEX_PROXY_DATASETS
    sample_payload = json.dumps([{"SecuritiesCompanyCode": "3529", "Year": "115", "Season": "3"}])
    client = _Client({events.TPEX_OPENAPI_BASE + ds: sample_payload for ds in expected})
    _install(monkeypatch, client)
    for ds in sorted(expected):
        body = asyncio.run(sector_flow.proxy_tpex_openapi(ds))
        assert body == [{"SecuritiesCompanyCode": "3529", "Year": "115", "Season": "3"}]
    with pytest.raises(sector_flow.HTTPException) as caught:
        asyncio.run(sector_flow.proxy_tpex_openapi("mopsfin_t187ap06_O"))
    assert caught.value.status_code == 404


def test_tpex_openapi_proxy_reports_html_as_502(monkeypatch):
    url = events.TPEX_OPENAPI_BASE + "tpex_trading_warning_information"
    client = _Client({url: "<html><body>blocked</body></html>"})
    _install(monkeypatch, client)
    with pytest.raises(sector_flow.HTTPException) as caught:
        asyncio.run(sector_flow.proxy_tpex_openapi("tpex_trading_warning_information"))
    assert caught.value.status_code == 502 and "non_json" in caught.value.detail


def test_each_attempt_is_bounded_and_retries_stay_under_the_worker_timeout(monkeypatch):
    # Worker CONTROLLER_PROXY_TIMEOUT_MS = 40_000: 3 attempts x deadline + 0.5 s + 1 s backoff must fit.
    assert 3 * events.ATTEMPT_DEADLINE_SECONDS + 0.5 + 1.0 < 40.0
    monkeypatch.setattr(events, "ATTEMPT_DEADLINE_SECONDS", 0.01)
    sleeps = []

    async def no_sleep(seconds):
        sleeps.append(seconds)

    monkeypatch.setattr(events.asyncio, "sleep", no_sleep)

    class Hanging:
        calls = 0

        async def get(self, url, **kwargs):
            Hanging.calls += 1
            await asyncio.Event().wait()  # a TPEX socket that never answers

    with pytest.raises(events.OfficialSourceUnavailable, match="transport:TimeoutError"):
        asyncio.run(events.fetch_json_array(Hanging(), "https://x.invalid", "s"))
    assert Hanging.calls == 3
    assert sleeps == [0.5, 1.0]
