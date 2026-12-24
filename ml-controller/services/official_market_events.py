"""Official TWSE/TPEX open-data market events: ex-dividend forecasts and the TPEX
restriction datasets the Worker cannot fetch itself (TPEX blocks Cloudflare egress).

Every reader raises OfficialSourceUnavailable on an HTTP, redirect, HTML or schema
failure, so an upstream outage can never be served as an empty success.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

import httpx

TWSE_EX_DIVIDEND_URL = "https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL"
TPEX_EX_DIVIDEND_URL = "https://www.tpex.org.tw/openapi/v1/tpex_exright_prepost"
TPEX_OPENAPI_BASE = "https://www.tpex.org.tw/openapi/v1/"
# Allowlisted TPEX OpenAPI datasets proxied for the Worker (TPEX blocks Cloudflare egress):
# - officialRestrictionSources.ts (3 restriction datasets)
# - tpexFinancialsApi.ts (12 quarterly financials datasets + daily valuation)
# - twNewsIngest.ts (1 material information dataset)
TPEX_PROXY_DATASETS = frozenset({
    "tpex_disposal_information",
    "tpex_trading_warning_information",
    "tpex_spendi_history",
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
})

_SYMBOL_RE = re.compile(r"^\d{4,6}$")
_RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}


class OfficialSourceUnavailable(Exception):
    def __init__(self, source: str, reason: str):
        super().__init__(f"official_source_failed:{source}:{reason}")
        self.source = source
        self.reason = reason


def roc_to_iso(value: Any) -> str | None:
    """'1151208', '115/12/08' or '115.12.08' -> '2026-12-08'."""
    text = str(value or "").strip()
    match = re.fullmatch(r"(\d{2,3})[/.\-](\d{1,2})[/.\-](\d{1,2})", text) or re.fullmatch(r"(\d{3})(\d{2})(\d{2})", text)
    if not match:
        return None
    from datetime import date
    try:
        return date(int(match[1]) + 1911, int(match[2]), int(match[3])).isoformat()
    except ValueError:
        return None


def _amount(value: Any) -> float | None:
    text = str(value or "").replace(",", "").strip()
    if not text:
        return None
    try:
        number = float(text)
    except ValueError:
        return None
    return number or None


def _ex_type(label: str) -> str:
    has_cash = "息" in label
    has_stock = "權" in label
    return "both" if has_cash and has_stock else ("stock" if has_stock else "cash")


def _records(body: Any, source: str, required: tuple[str, ...]) -> list[dict]:
    if not isinstance(body, list):
        raise OfficialSourceUnavailable(source, "body_not_array")
    rows = []
    for index, row in enumerate(body):
        if not isinstance(row, dict):
            raise OfficialSourceUnavailable(source, f"row_not_object:{index}")
        missing = [field for field in required if field not in row]
        if missing:
            raise OfficialSourceUnavailable(source, "schema_missing:" + "|".join(missing))
        rows.append(row)
    return rows


def parse_twse_ex_dividend(body: Any) -> list[dict]:
    """TWT48U_ALL (上市股票除權除息預告表)."""
    rows = []
    for row in _records(body, "twse_ex_dividend", ("Date", "Code", "Exdividend", "CashDividend", "StockDividendRatio")):
        symbol = str(row["Code"] or "").strip()
        if not _SYMBOL_RE.match(symbol):
            continue
        ex_date = roc_to_iso(row["Date"])
        if not ex_date:
            raise OfficialSourceUnavailable("twse_ex_dividend", f"date_unparseable:{symbol}:{row['Date']}")
        rows.append({
            "symbol": symbol,
            "ex_date": ex_date,
            "type": _ex_type(str(row["Exdividend"] or "")),
            "cash_dividend": _amount(row["CashDividend"]),
            "stock_dividend": _amount(row["StockDividendRatio"]),
        })
    return rows


def parse_tpex_ex_dividend(body: Any) -> list[dict]:
    """tpex_exright_prepost (上櫃股票除權除息預告表)."""
    rows = []
    required = ("ExRrightsExDividendDate", "SecuritiesCompanyCode", "ExRrightsExDividend", "CashDividend", "StockDividendRatio")
    for row in _records(body, "tpex_ex_dividend", required):
        symbol = str(row["SecuritiesCompanyCode"] or "").strip()
        if not _SYMBOL_RE.match(symbol):
            continue
        ex_date = roc_to_iso(row["ExRrightsExDividendDate"])
        if not ex_date:
            raise OfficialSourceUnavailable("tpex_ex_dividend", f"date_unparseable:{symbol}:{row['ExRrightsExDividendDate']}")
        rows.append({
            "symbol": symbol,
            "ex_date": ex_date,
            "type": _ex_type(str(row["ExRrightsExDividend"] or "")),
            "cash_dividend": _amount(row["CashDividend"]),
            "stock_dividend": _amount(row["StockDividendRatio"]),
        })
    return rows


def decode_json_array(text: str, source: str) -> list:
    normalized = text.lstrip("﻿").lstrip()
    if not normalized.startswith("["):
        raise OfficialSourceUnavailable(source, "non_json:" + re.sub(r"\s+", " ", normalized[:40]))
    try:
        body = json.loads(normalized)
    except ValueError as exc:
        raise OfficialSourceUnavailable(source, "invalid_json") from exc
    if not isinstance(body, list):
        raise OfficialSourceUnavailable(source, "body_not_array")
    return body


# Worst case per source: 3 x 10 s + 0.5 s + 1 s backoff = 31.5 s, under the Worker's
# 40 s CONTROLLER_PROXY_TIMEOUT_MS, so the Worker always sees the controller's answer
# (a 502 naming the failure) instead of aborting mid-retry.
ATTEMPT_DEADLINE_SECONDS = 10.0


async def fetch_json_array(client: httpx.AsyncClient, url: str, source: str, *, attempts: int = 3) -> list:
    """GET an open-data JSON array. Redirects are failures: both retired ex-dividend
    endpoints answered 302 to an HTML page (11/25-12/02 incident)."""
    for attempt in range(attempts):
        try:
            # httpx timeouts are per phase; wait_for bounds the whole attempt.
            response = await asyncio.wait_for(
                client.get(url, timeout=ATTEMPT_DEADLINE_SECONDS, follow_redirects=False),
                ATTEMPT_DEADLINE_SECONDS,
            )
        except (httpx.RequestError, asyncio.TimeoutError) as exc:
            if attempt == attempts - 1:
                raise OfficialSourceUnavailable(source, f"transport:{type(exc).__name__}") from exc
        else:
            if response.status_code == 200:
                return decode_json_array(response.text, source)
            if response.status_code not in _RETRYABLE_STATUS or attempt == attempts - 1:
                location = response.headers.get("location", "")
                raise OfficialSourceUnavailable(source, f"http_{response.status_code}" + (f":{location}" if location else ""))
        await asyncio.sleep(0.5 * (2 ** attempt))
    raise OfficialSourceUnavailable(source, "unreachable")
