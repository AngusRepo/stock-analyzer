from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT, ROOT / "ml-controller"):
    if str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

from services.finlab_auth import login_finlab_sdk


@dataclass(frozen=True)
class DatasetSpec:
    lane: str
    kind: str
    keys: dict[str, str]


CORE_SPECS = [
    DatasetSpec(
        lane="daily_price",
        kind="wide_fields",
        keys={
            "open": "price:開盤價",
            "high": "price:最高價",
            "low": "price:最低價",
            "close": "price:收盤價",
            "adj_open": "etl:adj_open",
            "adj_high": "etl:adj_high",
            "adj_low": "etl:adj_low",
            "adj_close": "etl:adj_close",
            "volume": "price:成交股數",
            "trade_count": "price:成交筆數",
            "value": "price:成交金額",
            "last_bid_price": "price:最後揭示買價",
            "last_ask_price": "price:最後揭示賣價",
            "last_bid_volume": "price:最後揭示買量",
            "last_ask_volume": "price:最後揭示賣量",
            "market_value": "etl:market_value",
        },
    ),
    DatasetSpec(
        lane="chip_diversity",
        kind="wide_fields",
        keys={
            "foreign_buy": "institutional_investors_trading_summary:外陸資買進股數(不含外資自營商)",
            "foreign_sell": "institutional_investors_trading_summary:外陸資賣出股數(不含外資自營商)",
            "foreign_net": "institutional_investors_trading_summary:外陸資買賣超股數(不含外資自營商)",
            "foreign_dealer_buy": "institutional_investors_trading_summary:外資自營商買進股數",
            "foreign_dealer_sell": "institutional_investors_trading_summary:外資自營商賣出股數",
            "foreign_dealer_net": "institutional_investors_trading_summary:外資自營商買賣超股數",
            "trust_buy": "institutional_investors_trading_summary:投信買進股數",
            "trust_sell": "institutional_investors_trading_summary:投信賣出股數",
            "trust_net": "institutional_investors_trading_summary:投信買賣超股數",
            "dealer_self_buy": "institutional_investors_trading_summary:自營商買進股數(自行買賣)",
            "dealer_self_sell": "institutional_investors_trading_summary:自營商賣出股數(自行買賣)",
            "dealer_self_net": "institutional_investors_trading_summary:自營商買賣超股數(自行買賣)",
            "dealer_hedge_buy": "institutional_investors_trading_summary:自營商買進股數(避險)",
            "dealer_hedge_sell": "institutional_investors_trading_summary:自營商賣出股數(避險)",
            "dealer_hedge_net": "institutional_investors_trading_summary:自營商買賣超股數(避險)",
            "margin_buy": "margin_transactions:融資買進",
            "margin_sell": "margin_transactions:融資賣出",
            "margin_cash_repayment": "margin_transactions:融資現金償還",
            "margin_prev_balance": "margin_transactions:融資前日餘額",
            "margin_balance": "margin_transactions:融資今日餘額",
            "margin_limit": "margin_transactions:融資限額",
            "short_buy": "margin_transactions:融券買進",
            "short_sell": "margin_transactions:融券賣出",
            "short_stock_repayment": "margin_transactions:融券現券償還",
            "short_prev_balance": "margin_transactions:融券前日餘額",
            "short_balance": "margin_transactions:融券今日餘額",
            "short_limit": "margin_transactions:融券限額",
            "margin_short_offset": "margin_transactions:資券互抵",
            "margin_usage_ratio": "margin_transactions:融資使用率",
            "short_usage_ratio": "margin_transactions:融券使用率",
            "margin_balance_total_buy": "margin_balance:融資券總買進",
            "margin_balance_total_sell": "margin_balance:融資券總賣出",
            "margin_balance_total_repayment": "margin_balance:現金(券)總償還",
            "margin_balance_total_balance": "margin_balance:融資券總餘額",
            "security_lending_prev_balance": "security_lending:前日借券餘額",
            "security_lending_borrow": "security_lending:借券",
            "security_lending_return": "security_lending:借券還券",
            "security_lending_delta": "security_lending:借券增減",
            "security_lending_balance": "security_lending:借券餘額",
            "security_lending_sell": "security_lending_sell:借券賣出",
            "security_lending_sell_return": "security_lending_sell:借券賣出還券",
            "security_lending_sell_balance": "security_lending_sell:借券賣出餘額",
            "security_lending_sell_limit": "security_lending_sell:借券賣出限額",
            "broker_top15_buy": "etl:broker_transactions:top15_buy",
            "broker_top15_sell": "etl:broker_transactions:top15_sell",
            "broker_buy_sell_ratio": "etl:broker_transactions:buy_sell_ratio",
            "broker_balance_index": "etl:broker_transactions:balance_index",
        },
    ),
    DatasetSpec(
        lane="broker_flow_diversity",
        kind="broker_aggregate",
        keys={"broker_transactions": "broker_transactions"},
    ),
    DatasetSpec(
        lane="institutional_amount_summary",
        kind="wide_fields",
        keys={
            "buy_amount": "institutional_investors_trading_all_market_summary:買進金額",
            "sell_amount": "institutional_investors_trading_all_market_summary:賣出金額",
            "net_amount": "institutional_investors_trading_all_market_summary:買賣超",
        },
    ),
    DatasetSpec(
        lane="market_summary",
        kind="official_market_summary",
        keys={},
    ),
    DatasetSpec(
        lane="revenue",
        kind="wide_fields",
        keys={
            "revenue": "monthly_revenue:當月營收",
            "previous_month_revenue": "monthly_revenue:上月營收",
            "last_year_month_revenue": "monthly_revenue:去年當月營收",
            "mom": "monthly_revenue:上月比較增減(%)",
            "yoy": "monthly_revenue:去年同月增減(%)",
            "cumulative_revenue": "monthly_revenue:當月累計營收",
            "last_year_cumulative_revenue": "monthly_revenue:去年累計營收",
            "previous_comparison_pct": "monthly_revenue:前期比較增減(%)",
        },
    ),
    DatasetSpec(
        lane="emerging_price_diversity",
        kind="wide_fields",
        keys={
            "open": "rotc_price:開盤價",
            "high": "rotc_price:最高價",
            "low": "rotc_price:最低價",
            "close": "rotc_price:收盤價",
            "avg_price": "rotc_price:日均價",
            "volume": "rotc_price:成交股數",
            "trade_count": "rotc_price:成交筆數",
            "value": "rotc_price:成交金額",
            "last_bid_price": "rotc_price:最後揭示買價",
            "last_ask_price": "rotc_price:最後揭示賣價",
        },
    ),
    DatasetSpec(
        lane="fundamental_factor_diversity",
        kind="wide_fields",
        keys={
            "revenue_growth_yoy": "fundamental_features:營收成長率",
            "gross_margin": "fundamental_features:營業毛利率",
            "operating_margin": "fundamental_features:營業利益率",
            "roe": "fundamental_features:ROE稅後",
            "eps": "fundamental_features:每股稅後淨利",
            "pe": "price_earning_ratio:本益比",
            "pb": "price_earning_ratio:股價淨值比",
            "dividend_yield": "price_earning_ratio:殖利率(%)",
            "debt_ratio": "fundamental_features:負債比率",
            "current_ratio": "fundamental_features:流動比率",
            "operating_cash_flow": "fundamental_features:營運現金流",
            "roa": "fundamental_features:ROA稅後息前",
            "roa_comprehensive": "fundamental_features:ROA綜合損益",
            "roe_comprehensive": "fundamental_features:ROE綜合損益",
            "ebitda": "fundamental_features:EBITDA",
            "free_cash_flow": "fundamental_features:自由現金流量",
            "ebitda_margin": "fundamental_features:稅前息前折舊前淨利率",
            "pretax_margin": "fundamental_features:稅前淨利率",
            "net_margin": "fundamental_features:稅後淨利率",
            "non_operating_income_revenue_ratio": "fundamental_features:業外收支營收率",
            "berry_ratio": "fundamental_features:貝里比率",
            "operating_expense_ratio": "fundamental_features:營業費用率",
            "sales_expense_ratio": "fundamental_features:推銷費用率",
            "admin_expense_ratio": "fundamental_features:管理費用率",
            "rd_expense_ratio": "fundamental_features:研究發展費用率",
            "cash_flow_ratio": "fundamental_features:現金流量比率",
            "tax_rate": "fundamental_features:稅率",
            "sales_per_share": "fundamental_features:每股營業額",
            "operating_income_per_share": "fundamental_features:每股營業利益",
            "comprehensive_income_per_share": "fundamental_features:每股綜合損益",
            "liabilities_to_equity": "fundamental_features:總負債除總淨值",
            "equity_to_assets": "fundamental_features:淨值除資產",
            "gross_margin_growth": "fundamental_features:營業毛利成長率",
            "operating_income_growth": "fundamental_features:營業利益成長率",
            "pretax_income_growth": "fundamental_features:稅前淨利成長率",
            "net_income_growth": "fundamental_features:稅後淨利成長率",
            "recurring_income_growth": "fundamental_features:經常利益成長率",
            "total_assets_growth": "fundamental_features:資產總額成長率",
            "equity_growth": "fundamental_features:淨值成長率",
            "quick_ratio": "fundamental_features:速動比率",
            "interest_expense_ratio": "fundamental_features:利息支出率",
            "total_asset_turnover": "fundamental_features:總資產週轉次數",
            "receivables_turnover": "fundamental_features:應收帳款週轉率",
            "inventory_turnover": "fundamental_features:存貨週轉率",
            "fixed_asset_turnover": "fundamental_features:固定資產週轉次數",
            "equity_turnover": "fundamental_features:淨值週轉率次數",
            "revenue": "financial_statement:營業收入淨額",
            "operating_income": "financial_statement:營業利益",
            "net_income": "financial_statement:歸屬母公司淨利_損",
            "financial_cost": "financial_statement:財務成本",
            "operating_expenses": "financial_statement:營業費用",
            "cash_flow_per_share": "fundamental_features:每股現金流量",
            "pretax_income_per_share": "fundamental_features:每股稅前淨利",
            "property_plant_equipment": "financial_statement:不動產廠房及設備",
            "working_capital": "fundamental_features:營運資金",
            "current_liabilities": "financial_statement:流動負債",
            "operating_cash_flow_statement": "financial_statement:營業活動之淨現金流入_流出",
            "capital_amount": "financial_statement:股本",
            "common_stock_capital": "financial_statement:普通股股本",
            "preferred_stock_capital": "financial_statement:特別股股本",
            "total_assets": "financial_statement:資產總額",
            "total_liabilities": "financial_statement:負債總額",
            "equity_parent": "financial_statement:母公司股東權益合計",
        },
    ),
    DatasetSpec(
        lane="emerging_revenue_diversity",
        kind="wide_fields",
        keys={
            "revenue": "rotc_monthly_revenue:當月營收",
            "previous_month_revenue": "rotc_monthly_revenue:上月營收",
            "last_year_month_revenue": "rotc_monthly_revenue:去年當月營收",
            "mom": "rotc_monthly_revenue:上月比較增減(%)",
            "yoy": "rotc_monthly_revenue:去年同月增減(%)",
            "cumulative_revenue": "rotc_monthly_revenue:當月累計營收",
            "last_year_cumulative_revenue": "rotc_monthly_revenue:去年累計營收",
            "previous_comparison_pct": "rotc_monthly_revenue:前期比較增減(%)",
        },
    ),
    DatasetSpec(
        lane="global_context",
        kind="wide_fields",
        keys={
            "world_open": "world_index:open",
            "world_high": "world_index:high",
            "world_low": "world_index:low",
            "world_close": "world_index:close",
            "world_adj_close": "world_index:adj_close",
            "world_volume": "world_index:volume",
        },
    ),
    DatasetSpec(
        lane="regime_context",
        kind="raw_frames",
        keys={
            "taiex_open": "taiex_total_index:開盤指數",
            "taiex_high": "taiex_total_index:最高指數",
            "taiex_low": "taiex_total_index:最低指數",
            "taiex_close": "taiex_total_index:收盤指數",
            "tw_stock_market_ind": "etl:finlab_tw_stock_market_ind",
            "benchmark_twii_return_index": "benchmark_return:發行量加權股價報酬指數",
            "futures_contract_month": "futures_price:到期月份(週別)",
            "futures_open": "futures_price:開盤價",
            "futures_high": "futures_price:最高價",
            "futures_low": "futures_price:最低價",
            "futures_close": "futures_price:收盤價",
            "futures_change": "futures_price:漲跌價",
            "futures_change_pct": "futures_price:漲跌幅",
            "futures_volume": "futures_price:成交量",
            "futures_open_interest": "futures_price:未沖銷契約數",
            "business_signal_score": "tw_business_indicators:景氣對策信號(分)",
            "tw_option_put_call_ratio": "tw_option_put_call_ratio",
            "tw_taifex_futures_large_trader": "tw_taifex_futures_large_trader",
            "tw_taifex_option_large_trader": "tw_taifex_option_large_trader",
            "futures_inst_long_trade_lots": "futures_institutional_investors_trading_summary:多方交易口數",
            "futures_inst_short_trade_lots": "futures_institutional_investors_trading_summary:空方交易口數",
            "futures_inst_net_trade_lots": "futures_institutional_investors_trading_summary:多空交易口數淨額",
            "futures_inst_long_oi_lots": "futures_institutional_investors_trading_summary:多方未平倉口數",
            "futures_inst_short_oi_lots": "futures_institutional_investors_trading_summary:空方未平倉口數",
            "futures_inst_net_oi_lots": "futures_institutional_investors_trading_summary:多空未平倉口數淨額",
            "futures_inst_long_trade_amount_k": "futures_institutional_investors_trading_summary:多方交易契約金額(千元)",
            "futures_inst_short_trade_amount_k": "futures_institutional_investors_trading_summary:空方交易契約金額(千元)",
            "futures_inst_net_trade_amount_k": "futures_institutional_investors_trading_summary:多空交易契約金額淨額(千元)",
            "futures_inst_long_oi_amount_k": "futures_institutional_investors_trading_summary:多方未平倉契約金額(千元)",
            "futures_inst_short_oi_amount_k": "futures_institutional_investors_trading_summary:空方未平倉契約金額(千元)",
            "futures_inst_net_oi_amount_k": "futures_institutional_investors_trading_summary:多空未平倉契約金額淨額(千元)",
        },
    ),
    DatasetSpec(
        lane="security_master",
        kind="table",
        keys={"table": "security_categories", "company_basic_info": "company_basic_info",
              "tw_etf_basic_info": "tw_etf_basic_info"},
    ),
    DatasetSpec(
        lane="taxonomy_expansion",
        kind="table",
        keys={"security_industry_themes": "security_industry_themes"},
    ),
    DatasetSpec(
        lane="trading_restrictions",
        kind="table",
        keys={"trading_attention": "trading_attention"},
    ),
    DatasetSpec(
        lane="trading_restrictions",
        kind="wide_fields",
        keys={
            "esb_attention_flag": "esb_attention_disposal:注意有價證券",
            "esb_attention_info": "esb_attention_disposal:注意交易資訊",
            "esb_disposition_flag": "esb_attention_disposal:處置有價證券",
            "esb_disposition_reason": "esb_attention_disposal:處置原因",
            "esb_disposition_start": "esb_attention_disposal:處置開始時間",
            "esb_disposition_end": "esb_attention_disposal:處置結束時間",
        },
    ),
    DatasetSpec(
        lane="emerging_chip_diversity",
        kind="rotc_broker_aggregate",
        keys={"rotc_broker_transactions": "rotc_broker_transactions"},
    ),
]

CORE_SPECS.append(DatasetSpec(lane="training_shareholding",kind="raw_frames",keys={"inventory":"inventory"}))

for spec in CORE_SPECS:
    if spec.lane == "fundamental_factor_diversity":
        spec.keys.update({
            "non_current_assets": "financial_statement:非流動資產",
            "cash_and_cash_equivalents_increase_decrease": "financial_statement:本期現金及約當現金增加_減少_數",
            "other_payables": "financial_statement:其他應付款",
        })

TRADING_RESTRICTION_RETENTION_DAYS = int(os.environ.get("FINLAB_TRADING_RESTRICTION_RETENTION_DAYS", "31"))
TRADING_RESTRICTION_CLEANUP_ENABLED = str(
    os.environ.get("FINLAB_TRADING_RESTRICTION_CLEANUP_ENABLED", "0")
).strip().lower() in {"1", "true", "yes", "on"}
DEFAULT_CANONICAL_DATASETS = [
    "stocks",
    "canonical_market_daily",
    "canonical_chip_daily",
    "canonical_institutional_amount_daily",
    "canonical_market_index_daily",
    "canonical_futures_daily",
    "canonical_market_summary_daily",
    "canonical_regime_context_daily",
    "canonical_revenue_monthly",
    "canonical_fundamental_features",
    "canonical_broker_flow_daily",
    "canonical_broker_rank_daily",
    "finlab_taxonomy_tags",
]
EMERGING_LANES = {
    "emerging_price_diversity",
    "emerging_revenue_diversity",
    "emerging_chip_diversity",
}

OPTIONAL_NEWS_SPECS = [
    DatasetSpec(
        lane="tw_news_cnyes",
        kind="table",
        keys={"tw_news_cnyes": "tw_news_cnyes"},
    ),
]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def start_date_for_years(years: int) -> str:
    today = datetime.now(timezone.utc).date()
    return today.replace(year=today.year - years).isoformat()


# Backoff for one D1 POST that hit a transient edge failure (ops knob, not a trading constant).
D1_PROXY_RETRY_DELAYS_SECONDS = tuple(
    max(0.0, float(part)) for part in os.environ.get("FINLAB_D1_PROXY_RETRY_DELAYS_SECONDS", "2,8,20").split(",") if part.strip())
D1_PROXY_TRANSIENT_HTTP_STATUS = frozenset({429, 502, 503, 504})
# Every replayed D1 POST of this run (recorded in the manifest).
D1_PROXY_RETRIES: list[dict[str, Any]] = []


def d1_post_json(
    url: str,
    body: dict[str, Any],
    headers: dict[str, str],
    *,
    timeout: float,
    label: str,
    retry_transient: bool = False,
    error_limit: int = 800,
) -> dict[str, Any]:
    """POST one D1 request. With retry_transient the same body is replayed on HTTP 429/502/503/504,
    connection errors and timeouts, so only reads and upsert-only writes may opt in. Other HTTP
    statuses and SQL errors reported inside a 200 body are never replayed."""
    data = json.dumps(body).encode("utf-8")
    delays = D1_PROXY_RETRY_DELAYS_SECONDS if retry_transient else ()
    for attempt in range(len(delays) + 1):
        req = urllib.request.Request(
            url, data=data, headers={**headers, "Content-Type": "application/json"}, method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:error_limit]
            if exc.code not in D1_PROXY_TRANSIENT_HTTP_STATUS or attempt >= len(delays):
                suffix = f" (http_{exc.code} after {attempt + 1} attempts)" if attempt else ""
                raise RuntimeError(f"{detail}{suffix}") from exc
            reason = f"http_{exc.code}"
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt >= len(delays):
                raise
            reason = type(exc).__name__
        D1_PROXY_RETRIES.append({"label": label, "attempt": attempt + 1, "reason": reason})
        print(
            f"[finlab-backfill] d1_post_retry label={label} attempt={attempt + 1}/{len(delays)} "
            f"reason={reason} sleep={delays[attempt]}",
            file=sys.stderr,
            flush=True,
        )
        time.sleep(delays[attempt])
    raise AssertionError("unreachable")


def d1_request(sql: str, params: list[Any] | None = None, *, retry_transient: bool = False) -> dict[str, Any]:
    proxied = controller_d1_request(sql, params, retry_transient=retry_transient)
    if proxied is not None:
        return proxied

    token = os.environ["CF_API_TOKEN"]
    account = os.environ["CF_ACCOUNT_ID"]
    db = os.environ["CF_D1_DB_ID"]
    url = f"https://api.cloudflare.com/client/v4/accounts/{account}/d1/database/{db}/query"
    body: dict[str, Any] = {"sql": sql}
    if params:
        body["params"] = params
    payload = d1_post_json(
        url, body, {"Authorization": f"Bearer {token}"},
        timeout=120, label="cloudflare_d1_query", retry_transient=retry_transient, error_limit=500,
    )
    if not payload.get("success"):
        raise RuntimeError(str(payload.get("errors") or payload)[:500])
    result = payload.get("result") or []
    return result[0] or {}


def controller_proxy_token() -> str:
    return (
        os.environ.get("FINLAB_CONTROLLER_TOKEN", "").strip()
        or os.environ.get("ML_CONTROLLER_TOKEN", "").strip()
        or os.environ.get("ML_CONTROLLER_SECRET", "").strip()
    )


def controller_d1_query_url() -> str:
    return (
        os.environ.get("FINLAB_CONTROLLER_D1_QUERY_URL", "").strip()
        or os.environ.get("ML_CONTROLLER_D1_QUERY_URL", "").strip()
    )


def controller_d1_batch_url() -> str:
    return (
        os.environ.get("FINLAB_CONTROLLER_D1_BATCH_URL", "").strip()
        or os.environ.get("ML_CONTROLLER_D1_BATCH_URL", "").strip()
    )


def controller_d1_proxy_configured() -> bool:
    return bool(controller_proxy_token() and controller_d1_query_url())


CF_D1_ENV = ("CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_D1_DB_ID")
# Read-only D1 steps skipped because this run has no D1 credentials (recorded in the manifest).
D1_UNAVAILABLE_SKIPS: list[str] = []


def d1_credentials_available() -> bool:
    return controller_d1_proxy_configured() or all(os.environ.get(key) for key in CF_D1_ENV)


def d1_unavailable(step: str) -> bool:
    """True (and recorded) when a read-only D1 step must be skipped for missing credentials."""
    if d1_credentials_available():
        return False
    if step not in D1_UNAVAILABLE_SKIPS:
        D1_UNAVAILABLE_SKIPS.append(step)
    return True


def controller_d1_request(
    sql: str,
    params: list[Any] | None = None,
    *,
    domain: str | None = None,
    retry_transient: bool = False,
) -> dict[str, Any] | None:
    url = controller_d1_query_url()
    token = controller_proxy_token()
    if not url or not token:
        return None
    body = {"sql": sql, "params": params or []}
    if domain:
        body["domain"] = domain
    payload = d1_post_json(
        url, body, {"X-Controller-Token": token},
        timeout=180, label=f"controller_d1_query:{domain or 'default'}", retry_transient=retry_transient,
    )
    if not payload.get("success"):
        raise RuntimeError(str(payload.get("errors") or payload)[:800])
    result = payload.get("result") or []
    return result[0] or {}


def controller_d1_batch_execute(
    statements: list[tuple[str, list[Any]]],
    *,
    timeout: float = 120.0,
    chunk_size: int = 250,
    domain: str | None = None,
    retry_transient: bool = False,
) -> dict[str, Any] | None:
    url = controller_d1_batch_url()
    token = controller_proxy_token()
    if not url or not token:
        return None
    chunk = max(1, min(int(chunk_size or 250), 500))
    total = 0
    success_count = 0
    error_count = 0
    changes_total = 0
    first_error: str | None = None
    chunk_count = (len(statements) + chunk - 1) // chunk
    for i in range(0, len(statements), chunk):
        part = statements[i:i + chunk]
        chunk_no = (i // chunk) + 1
        body = {
            "statements": [{"sql": sql, "params": params or []} for sql, params in part],
            "chunk_size": chunk,
        }
        if domain:
            body["domain"] = domain
        if chunk_no == 1 or chunk_no == chunk_count or chunk_no % 10 == 0:
            print(
                f"[finlab-backfill] controller_d1_batch chunk={chunk_no}/{chunk_count} statements={len(part)}",
                file=sys.stderr,
                flush=True,
            )
        payload = d1_post_json(
            url, body, {"X-Controller-Token": token},
            timeout=timeout, label=f"controller_d1_batch:{domain or 'default'}:chunk={chunk_no}/{chunk_count}",
            retry_transient=retry_transient,
        )
        if not payload.get("ok"):
            raise RuntimeError(str(payload)[:800])
        part_total = int(payload["total"]) if payload.get("total") is not None else len(part)
        part_success = int(payload["success_count"]) if payload.get("success_count") is not None else len(part)
        part_errors = int(payload.get("error_count") or 0)
        total += part_total
        success_count += part_success
        error_count += part_errors
        changes_total += int(payload.get("changes_total") or 0)
        if payload.get("first_error") and first_error is None:
            first_error = str(payload["first_error"])
        if part_errors > 0:
            raise RuntimeError(
                f"controller_d1_batch failed chunk={chunk_no}/{chunk_count} "
                f"success_count={part_success} error_count={part_errors} "
                f"first_error={payload.get('first_error')}"
            )
        if chunk_no == 1 or chunk_no == chunk_count or chunk_no % 10 == 0:
            print(
                f"[finlab-backfill] controller_d1_batch done={chunk_no}/{chunk_count} success={success_count} errors={error_count}",
                file=sys.stderr,
                flush=True,
            )
    return {
        "total": total,
        "success_count": success_count,
        "error_count": error_count,
        "changes_total": changes_total,
        "first_error": first_error,
        "partial_failure": error_count > 0 and success_count > 0,
        "mode": "controller_d1_batch_proxy",
        "chunk_size": chunk,
        "chunk_count": chunk_count,
    }


DATASET_D1_CHUNK_SIZE_CAPS = {
    # Fundamental SQL packs ten 75-column rows per statement. Ten statements
    # keep each controller request near 100 rows and below the prior timeout
    # payload while removing row-at-a-time network round trips.
    "canonical_fundamental_features": 10,
}


def canonical_dataset_chunk_size(dataset: str, default_chunk_size: int | None = None) -> int:
    default = max(1, min(int(default_chunk_size or 250), 500))
    cap = DATASET_D1_CHUNK_SIZE_CAPS.get(str(dataset or "").strip())
    if cap is None:
        return default
    return max(1, min(default, int(cap)))


def d1_query(
    sql: str,
    params: list[Any] | None = None,
    *,
    domain: str | None = None,
) -> list[dict[str, Any]]:
    if domain:
        proxied = controller_d1_request(sql, params, domain=domain, retry_transient=True)
        if proxied is not None:
            return proxied.get("results") or []
        from services.d1_domain_client import D1DataDomain, client_for_domain

        return client_for_domain(D1DataDomain(domain)).query(sql, params=params, timeout=120.0)
    return d1_request(sql, params, retry_transient=True).get("results") or []


def d1_exec(
    sql: str,
    params: list[Any] | None = None,
    *,
    domain: str | None = None,
) -> dict[str, Any]:
    if domain:
        proxied = controller_d1_request(sql, params, domain=domain)
        if proxied is not None:
            return proxied
        from services.d1_domain_client import D1DataDomain, client_for_domain

        return client_for_domain(D1DataDomain(domain)).execute(sql, params=params, timeout=120.0)
    return d1_request(sql, params)


def d1_batch_execute(
    statements: list[tuple[str, list[Any]]],
    *,
    timeout: float = 120.0,
    chunk_size: int = 250,
    domain: str | None = None,
    retry_transient: bool = False,
) -> dict[str, Any]:
    proxied = controller_d1_batch_execute(statements, timeout=timeout, chunk_size=chunk_size, domain=domain,
                                          retry_transient=retry_transient)
    if proxied is not None:
        return proxied
    if domain:
        from services.d1_domain_client import D1DataDomain, client_for_domain

        return client_for_domain(D1DataDomain(domain)).batch_execute(
            statements, timeout=timeout, chunk_size=chunk_size,
        )
    from services.d1_client import batch_execute

    return batch_execute(statements, timeout=timeout, chunk_size=chunk_size)


def ops_d1_query(sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    return d1_query(sql, params, domain="ops")


def ops_d1_exec(sql: str, params: list[Any] | None = None) -> dict[str, Any]:
    return d1_exec(sql, params, domain="ops")


def ops_d1_batch_execute(
    statements: list[tuple[str, list[Any]]],
    *,
    timeout: float = 120.0,
    chunk_size: int = 250,
    retry_transient: bool = False,
) -> dict[str, Any]:
    return d1_batch_execute(
        statements, timeout=timeout, chunk_size=chunk_size, domain="ops", retry_transient=retry_transient,
    )


def multi_d1_active_domains() -> set[str]:
    return {
        value.strip().lower()
        for value in os.environ.get("MULTI_D1_ACTIVE_DOMAINS", "").split(",")
        if value.strip()
    }


def market_domain_active() -> bool:
    return "market" in multi_d1_active_domains()


def market_owner_domain() -> str | None:
    return "market" if market_domain_active() else None


def market_d1_query(sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    return d1_query(sql, params, domain=market_owner_domain())


def market_d1_exec(sql: str, params: list[Any] | None = None) -> dict[str, Any]:
    return d1_exec(sql, params, domain=market_owner_domain())


def report_taxonomy_prune_skips(materialization_id: str) -> list[dict[str, Any]]:
    """Q02: record each skipped taxonomy prune in ops system_logs; warn-only, never raises."""
    try:
        from services.finlab_canonical_materializer import (
            taxonomy_prune_guard_receipt_query,
            taxonomy_prune_skip_escalate_after,
            taxonomy_prune_skip_log_statements,
        )

        receipts = market_d1_query(*taxonomy_prune_guard_receipt_query(materialization_id))
        logs = taxonomy_prune_skip_log_statements(receipts, escalate_after=taxonomy_prune_skip_escalate_after())
        for _, params in logs:
            print(f"[finlab-taxonomy] {params[0]} {params[2]}", file=sys.stderr)
        if logs and int((ops_d1_batch_execute(logs, timeout=60.0) or {}).get("error_count") or 0):
            print("[finlab-taxonomy] prune_guard_report_failed system_logs write errors", file=sys.stderr)
        return [json.loads(params[3]) for _, params in logs]
    except Exception as exc:
        print(f"[finlab-taxonomy] prune_guard_report_failed {type(exc).__name__}: {exc}", file=sys.stderr)
        return []


FINLAB_BACKFILL_TX_MAX_ROWS = 250
FINLAB_BACKFILL_TX_MAX_DURATION_MS = 5_000


def _optional_market_domain_tx(*, lock_key: str, hash_fn: str = "hashtextextended"):
    """Enter a `market` PG domain transaction when PG routing is active; D1 mode is a no-op."""
    import contextlib

    if controller_d1_proxy_configured():
        # The controller executes these writes and takes the lock there; holding it here would block it.
        return contextlib.nullcontext()
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction

    return with_domain_transaction("market", [advisory_lock("market", lock_key, hash_fn=hash_fn)])


def _run_locked_market_chunks(
    statements: list[tuple[str, list[Any]]],
    *,
    lock_key: str,
    hash_fn: str = "hashtextextended",
    chunk_size: int = FINLAB_BACKFILL_TX_MAX_ROWS,
    timeout: float = 120.0,
) -> None:
    """Execute market statements in bounded <= 250-statement PG transactions."""
    bounded = max(1, min(int(chunk_size or FINLAB_BACKFILL_TX_MAX_ROWS), FINLAB_BACKFILL_TX_MAX_ROWS))
    for offset in range(0, len(statements), bounded):
        chunk = statements[offset : offset + bounded]
        with _optional_market_domain_tx(lock_key=lock_key, hash_fn=hash_fn):
            market_d1_batch_execute(chunk, timeout=timeout, chunk_size=bounded)


def market_d1_batch_execute(
    statements: list[tuple[str, list[Any]]],
    *,
    timeout: float = 120.0,
    chunk_size: int = 250,
) -> dict[str, Any]:
    return d1_batch_execute(
        statements, timeout=timeout, chunk_size=chunk_size, domain=market_owner_domain(),
    )


STOCK_ID_VALIDATED_WIDE_LANES = frozenset(("chip_diversity",))


def normalize_wide_stock_id_columns(
    frame: pd.DataFrame,
    *,
    lane: str,
    field: str,
    max_isolated_ratio: float | None = None,
) -> tuple[pd.DataFrame, list[str], list[str]]:
    """Normalize and validate stock_id column headers on security-keyed FinLab wide frames.

    Per Wei 2026-12-17 AQ:
    - Strips trailing security names (`"00400A 主動國泰動能高息"`, `"6741 91APP*-KY"`, including full-width space/NBSP)
      and merges non-conflicting duplicates.
    - When `isolated_count / non_empty_col_count > max_isolated_ratio` (default 0.05 from
      `data/finlab_source_contract.json` `stock_id_validation.max_isolated_non_empty_col_ratio`, overridable via
      `FINLAB_STOCK_ID_MAX_ISOLATED_RATIO`): fails closed (`CanonicalStockIdError`) + alerts so the lane is blocked.
    - When `ratio <= max_isolated_ratio`: isolates invalid headers (drops them), emits alert, and returns them in
      `isolated_invalid_cols` so `source_key_reports` and Modal callback alerts record them WITHOUT blocking the lane.
    - Fails closed (raises `CanonicalStockIdError` + emits alert) on conflicting duplicate values for the same stock_id.
    """
    from services.finlab_canonical_materializer import (
        CanonicalStockIdError,
        _alert_invalid_stock_id,
        parse_canonical_wide_stock_id,
        stock_id_max_isolated_ratio,
    )

    if frame.empty or frame.shape[1] == 0:
        return frame, [], []
    allow_margin_total = lane == "chip_diversity"
    active_col_set = {col for col in frame.columns if frame[col].notna().any()}
    active_col_count = len(active_col_set)
    threshold = stock_id_max_isolated_ratio() if max_isolated_ratio is None else float(max_isolated_ratio)

    isolated_invalid_cols: list[str] = []
    dropped_empty_invalid_cols: list[str] = []
    stripped_cols: list[str] = []
    target_groups: dict[str, list[Any]] = {}
    empty_valid_cols: dict[str, Any] = {}

    for col in frame.columns:
        is_active = col in active_col_set
        try:
            clean_id, stripped = parse_canonical_wide_stock_id(
                col,
                field=field,
                allow_margin_total_market_keys=allow_margin_total,
            )
        except CanonicalStockIdError:
            if is_active:
                isolated_invalid_cols.append(str(col))
            else:
                dropped_empty_invalid_cols.append(str(col))
            continue
        if is_active:
            if stripped:
                stripped_cols.append(str(col))
            target_groups.setdefault(clean_id, []).append(col)
        else:
            if clean_id not in empty_valid_cols:
                empty_valid_cols[clean_id] = col

    if isolated_invalid_cols:
        samples = sorted(isolated_invalid_cols)[:10]
        isolated_count = len(isolated_invalid_cols)
        ratio = isolated_count / active_col_count if active_col_count > 0 else 1.0
        if ratio > threshold:
            detail = (
                f"finlab_canonical_invalid_stock_id_ratio_exceeded:lane={lane}:field={field}:"
                f"isolated={isolated_count}/{active_col_count} ({ratio:.4f} > {threshold:.4f}):samples={samples}"
            )
            _alert_invalid_stock_id("finlab_canonical_invalid_stock_id_ratio_exceeded", detail)
            raise CanonicalStockIdError(
                detail,
                field=field,
                invalid_samples=samples,
                invalid_count=isolated_count,
                non_empty_col_count=active_col_count,
                isolated_ratio=ratio,
                max_isolated_ratio=threshold,
                reason="invalid_stock_id_isolation_ratio_exceeded",
            )
        detail = (
            f"finlab_canonical_invalid_stock_id_isolated:lane={lane}:field={field}:"
            f"count={isolated_count}/{active_col_count} ({ratio:.4f} <= {threshold:.4f}):samples={samples}"
        )
        _alert_invalid_stock_id("finlab_canonical_invalid_stock_id_isolated", detail)

    if (
        not isolated_invalid_cols
        and not dropped_empty_invalid_cols
        and not stripped_cols
        and all(len(cols) == 1 and str(cols[0]) == clean for clean, cols in target_groups.items())
        and all(str(col) == clean for clean, col in empty_valid_cols.items())
    ):
        return frame, [], []

    merged_series: dict[str, pd.Series] = {}
    for clean_id, cols in target_groups.items():
        if len(cols) == 1:
            merged_series[clean_id] = frame[cols[0]]
            continue
        combined = frame[cols[0]].copy()
        for dup_col in cols[1:]:
            other = frame[dup_col]
            both_valid = combined.notna() & other.notna()
            if both_valid.any():
                lhs = pd.to_numeric(combined[both_valid], errors="coerce")
                rhs = pd.to_numeric(other[both_valid], errors="coerce")
                diff_mask = (lhs - rhs).abs() > 1e-9
                if diff_mask.any() or (lhs.isna() != rhs.isna()).any():
                    detail = f"finlab_canonical_duplicate_stock_id_conflict:lane={lane}:field={field}:stock_id={clean_id}:raw_cols={cols}"
                    _alert_invalid_stock_id("finlab_canonical_duplicate_stock_id_conflict", detail)
                    raise CanonicalStockIdError(detail, field=field, invalid_samples=[clean_id], invalid_count=1)
            combined = combined.combine_first(other)
        merged_series[clean_id] = combined

    for clean_id, col in empty_valid_cols.items():
        if clean_id not in merged_series:
            merged_series[clean_id] = frame[col]

    out = pd.DataFrame(merged_series, index=frame.index)
    out.index.name = frame.index.name
    out.attrs = dict(getattr(frame, "attrs", {}) or {})
    out.attrs["_stock_id_validation_non_empty_col_count"] = active_col_count
    return out, sorted(stripped_cols), sorted(isolated_invalid_cols)


def collect_stock_id_validation_alerts(
    source_key_reports: list[dict[str, Any]],
    source_key_blockers: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Build a deduplicated list of stock_id isolation/blocking alerts for the Modal->Worker callback (Board #746 F1)."""
    from services.finlab_canonical_materializer import stock_id_max_isolated_ratio

    max_ratio = stock_id_max_isolated_ratio()
    by_key: dict[tuple[str, str], dict[str, Any]] = {}

    for report in source_key_reports or []:
        if not isinstance(report, dict):
            continue
        meta_raw = report.get("metadata_json")
        meta: dict[str, Any] = {}
        if isinstance(meta_raw, dict):
            meta = meta_raw
        elif isinstance(meta_raw, str) and meta_raw.strip():
            try:
                parsed = json.loads(meta_raw)
                if isinstance(parsed, dict):
                    meta = parsed
            except json.JSONDecodeError:
                meta = {}
        iso = meta.get("isolated_invalid_stock_id_headers")
        if not isinstance(iso, dict):
            continue
        iso_count = int(iso.get("count") or 0)
        if iso_count <= 0:
            continue
        lane = str(report.get("lane") or "unknown")
        field = str(report.get("field") or "")
        non_empty = int(iso.get("non_empty_col_count") or 0)
        ratio = round(iso_count / non_empty, 6) if non_empty > 0 else None
        by_key[(lane, field)] = {
            "lane": lane,
            "field": field,
            "isolated_count": iso_count,
            "non_empty_col_count": non_empty,
            "ratio": ratio,
            "max_isolated_ratio": max_ratio,
            "blocked": False,
            "reason": "isolated_invalid_stock_id",
            "samples": list(iso.get("samples") or [])[:10],
        }

    for blocker in source_key_blockers or []:
        if not isinstance(blocker, dict):
            continue
        reason = str(blocker.get("reason") or "")
        if not reason.startswith("invalid_stock_id"):
            continue
        lane = str(blocker.get("lane") or "unknown")
        field = str(blocker.get("field") or "")
        iso_count = int(blocker.get("invalid_count") or 0)
        non_empty = int(blocker.get("non_empty_col_count") or 0)
        ratio = blocker.get("isolated_ratio")
        by_key[(lane, field)] = {
            "lane": lane,
            "field": field,
            "isolated_count": max(1, iso_count),
            "non_empty_col_count": non_empty,
            "ratio": round(float(ratio), 6) if ratio is not None else None,
            "max_isolated_ratio": blocker.get("max_isolated_ratio", max_ratio),
            "blocked": True,
            "reason": reason,
            "samples": list(blocker.get("invalid_samples") or [])[:10],
        }

    return [by_key[k] for k in sorted(by_key)]


def normalize_wide_index(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(df).copy()
    out.index = pd.to_datetime(out.index, errors="coerce")
    out = out[~out.index.isna()]
    out = out.sort_index()
    out.index.name = "date"
    out.columns = [str(col).strip() for col in out.columns]
    return out


PIT_DEADLINE_NAMESPACES = ("fundamental_features:", "financial_statement:")
# FinLab ratio/growth fields carry +/-inf when the vendor divides by zero. Treat those
# cells as missing (no value, so no publication date is needed), but a field where more
# than this share of valued cells is non-finite is a broken vendor field and still fails.
# The share is checked for the whole field and for every quarter row (at least one cell
# per row is tolerated), so a broken latest quarter is not diluted by 50 quarters of history.
FINANCIAL_NONFINITE_MASK_MAX_SHARE = 0.01


TRAINING_AUX_FIELDS = {
    "chip_diversity": {"margin_balance":"margin_balance", "short_balance":"short_balance"},
    "revenue": {"revenue":"revenue", "yoy":"revenue_yoy", "mom":"revenue_mom"},
    "fundamental_factor_diversity": {"eps":"eps", "roe":"roe", "pe":"pe", "pb":"pb",
        "dividend_yield":"dividend_yield", "revenue_growth_yoy":"revenue_growth_yoy"},
}
# Training (training_auxiliary_full_vintage) and serving (canonical_fundamental_features /
# daily composition) consume only these fundamental fields; the other ~60 lane fields
# feed neither, so a training capture need not fetch or gate them.
MONTHLY_RELEASE_LANES = frozenset({"revenue"})
MONTHLY_RELEASE_WINDOW_DAYS = 45
FUNDAMENTAL_TRAINING_KEY_SCOPE = {"fundamental_factor_diversity": set(TRAINING_AUX_FIELDS["fundamental_factor_diversity"])}

def write_training_auxiliary_vintage(frames, *, lane, run_dir, years, end_date, start_date=None, requested_fields=None):
    """Preserve full vendor windows before daily-tail materialization clips them."""
    required=TRAINING_AUX_FIELDS.get(lane,{})
    if requested_fields is not None:
        selected=set(requested_fields)
        if selected-set(required):
            raise ValueError("training_auxiliary_requested_field_unknown:"+lane)
        required={key:value for key,value in required.items() if key in selected}
    if not required:return
    missing=sorted(set(required)-set(frames))
    if missing:raise ValueError("training_auxiliary_source_missing:"+lane+":"+",".join(missing))
    root=run_dir/"raw"/"training_auxiliary_full_vintage";root.mkdir(parents=True,exist_ok=True)
    path=root/"manifest.json"
    manifest=json.loads(path.read_text(encoding="utf8")) if path.exists() else {
        "schema_version":"finlab-training-auxiliary-single-capture-v1", "capture_id":run_dir.name,
        "end_date":end_date, "fields":{}, "financial_value_vintage":"retrospective_vendor_not_original_revision_certified",
        **sealed_raw_source_binding(run_dir)}
    if manifest["capture_id"]!=run_dir.name or manifest["end_date"]!=end_date:
        raise ValueError("training_auxiliary_capture_identity_mismatch")
    normalized_aux: list[tuple[str, str, pd.DataFrame, str, bool]] = []
    for source,target in required.items():
        requested_start=start_date or start_date_for_years(years)
        persistent=target in {"eps","roe","revenue_growth_yoy","revenue","revenue_yoy","revenue_mom"}
        # The reader needs the last already-published value before its first session.
        # Keep observed availability dates; never manufacture a boundary observation.
        frame=filter_date_range(frames[source],start_date=None if persistent else requested_start,end_date=end_date)
        if lane in STOCK_ID_VALIDATED_WIDE_LANES:
            frame, _, _ = normalize_wide_stock_id_columns(frame, lane=lane, field=source)
        if frame.empty or not frame.notna().any().any():raise ValueError("training_auxiliary_empty:"+target)
        normalized_aux.append((source, target, frame, requested_start, persistent))
    for source, target, frame, requested_start, persistent in normalized_aux:
        output=root/(target+".parquet");write_parquet(output,frame)
        manifest["fields"][target]={"sha256":hashlib.sha256(output.read_bytes()).hexdigest(),
            "rows":len(frame),"columns":list(frame.columns),"start_date":str(frame.index.min())[:10],
            "end_date":str(frame.index.max())[:10],"availability":"deadline_and_vendor_disclosure_next_session" if target in {"eps","roe","revenue_growth_yoy"} else "vendor_date_index",
            "null_count":int(frame.isna().sum().sum()),
            "requested_start_date":requested_start,
            "history_policy":"available_history_through_end_for_persistent_boundary" if persistent else "explicit_daily_window",
            "availability_proof":frames[source].attrs.get("financial_availability_proof"),
            "monthly_availability_proof":frames[source].attrs.get("monthly_availability_proof")}
        if manifest["fields"][target]["monthly_availability_proof"] is not None:
            manifest["fields"][target]["availability"]="vendor_locked_key_date_next_observed_session"
    path.write_text(json.dumps(manifest,ensure_ascii=False,sort_keys=True),encoding="utf8")


def normalize_finlab_wide_field(df: pd.DataFrame, *, api_key_name: str, date_owners=None, sessions=None) -> pd.DataFrame:
    """Normalize one FinLab field after applying its point-in-time date owner."""

    requires_deadline = str(api_key_name or "").startswith(PIT_DEADLINE_NAMESPACES)
    if requires_deadline:
        deadline = getattr(df, "deadline", None)
        if date_owners is None and not callable(deadline):
            raise ValueError(f"finlab_deadline_alignment_unavailable:{api_key_name}")
        from services.financial_availability import align_financial_availability
        df, masked = mask_nonfinite_financial_cells(df, api_key_name=api_key_name)
        aligned = align_financial_availability(df, date_owners, sessions)
        aligned.attrs["financial_availability_proof"].update(masked)
        return aligned
    return normalize_wide_index(df)


def mask_nonfinite_financial_cells(df: pd.DataFrame, *, api_key_name: str):
    """Turn vendor +/-inf cells into missing values, bounded by a per-field share."""

    values = pd.DataFrame(df).to_numpy(dtype=float)
    nonfinite = np.isinf(values)
    count = int(nonfinite.sum())
    valued = int((~np.isnan(values)).sum())
    proof = {"nonfinite_masked_cells": count, "nonfinite_valued_cells": valued,
             "nonfinite_mask_max_share": FINANCIAL_NONFINITE_MASK_MAX_SHARE}
    if not count:
        return df, proof
    if count > valued * FINANCIAL_NONFINITE_MASK_MAX_SHARE:
        raise ValueError("financial_publication_nonfinite_excess:%s:%d/%d" % (api_key_name, count, valued))
    row_count = nonfinite.sum(axis=1)
    row_valued = (~np.isnan(values)).sum(axis=1)
    row_allowed = np.maximum(1, np.floor(row_valued * FINANCIAL_NONFINITE_MASK_MAX_SHARE))
    broken = np.nonzero(row_count > row_allowed)[0]
    if broken.size:
        r = broken[0]
        raise ValueError("financial_publication_nonfinite_excess:%s:%s:%d/%d" % (
            api_key_name, df.index[r], int(row_count[r]), int(row_valued[r])))
    rows, cols = np.nonzero(nonfinite)
    proof["nonfinite_masked_sample"] = [[str(df.index[r]), str(df.columns[c])] for r, c in zip(rows[:5], cols[:5])]
    return df.mask(nonfinite), proof


def normalize_context_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(df).copy()
    out.columns = [str(col).strip() for col in out.columns]
    date_col = next((col for col in out.columns if col.lower() in {"date", "trading_date", "data_date"} or col in {"日期", "年月", "月份"}), None)
    if date_col:
        parsed = pd.to_datetime(out[date_col], errors="coerce")
        out = out[~parsed.isna()].copy()
        out["date"] = parsed[~parsed.isna()].dt.strftime("%Y-%m-%d")
        out.index = pd.to_datetime(out["date"], errors="coerce")
        out = out[~out.index.isna()].sort_index()
        return out
    out = normalize_wide_index(out)
    out.insert(0, "date", out.index.strftime("%Y-%m-%d"))
    return out


def filter_years(df: pd.DataFrame, years: int) -> pd.DataFrame:
    start = pd.Timestamp(start_date_for_years(years))
    return df[df.index >= start]


def filter_date_range(
    df: pd.DataFrame,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    out = pd.DataFrame(df).copy()
    if out.empty or (not start_date and not end_date):
        return out
    parsed_index = pd.to_datetime(out.index, errors="coerce")
    mask = pd.Series(True, index=out.index)
    if start_date:
        mask &= parsed_index >= pd.Timestamp(start_date)
    if end_date:
        mask &= parsed_index <= pd.Timestamp(end_date)
    return out[mask.to_numpy()]


def filter_rows_date_range(
    df: pd.DataFrame,
    *,
    date_col: str = "date",
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    out = pd.DataFrame(df)
    if out.empty or date_col not in out.columns or (not start_date and not end_date):
        return out.copy()
    # take() equals out[mask].copy() (same rows/labels, no is_copy flag) but makes
    # one row-filtered copy instead of full copy + masked copy + copy.
    parsed = pd.to_datetime(out[date_col], errors="coerce")
    mask = parsed.notna()
    if start_date:
        mask &= parsed >= pd.Timestamp(start_date)
    if end_date:
        mask &= parsed <= pd.Timestamp(end_date)
    return out.take(np.flatnonzero(mask.to_numpy()))


def non_null_cells(df: pd.DataFrame) -> int:
    return int(df.notna().sum().sum())


FINLAB_SOURCE_CONTRACT_PATH = ROOT / "data" / "finlab_source_contract.json"


def load_finlab_source_contract() -> dict[str, Any]:
    return json.loads(FINLAB_SOURCE_CONTRACT_PATH.read_text(encoding="utf-8"))


FINLAB_SOURCE_CONTRACT = load_finlab_source_contract()
FINLAB_SOURCE_STATUSES = set(FINLAB_SOURCE_CONTRACT.get("statuses") or [])
FINLAB_SOURCE_LANES = FINLAB_SOURCE_CONTRACT.get("lanes") or {}
REQUIRED_ATOMIC_WIDE_FIELDS = {
    lane: set(meta.get("required_fields") or [])
    for lane, meta in FINLAB_SOURCE_LANES.items()
    if meta.get("required_fields")
}
FINLAB_CANONICAL_DATASETS_BY_LANE = {
    lane: list(meta.get("canonical_datasets") or [])
    for lane, meta in FINLAB_SOURCE_LANES.items()
    if meta.get("canonical_datasets")
}
SENTINEL_FIELD_BY_LANE = {
    lane: str(meta.get("sentinel_field") or "")
    for lane, meta in FINLAB_SOURCE_LANES.items()
    if meta.get("sentinel_field")
}


def canonical_datasets_for_lane(lane: str) -> str:
    return ",".join(FINLAB_CANONICAL_DATASETS_BY_LANE.get(lane, [canonical_table_for_lane(lane)]))


def parse_key_scope_json(raw: str | None) -> dict[str, set[str]]:
    text = str(raw or "").strip()
    if not text:
        return {}
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid key_scope_json: {exc}") from exc

    scope: dict[str, set[str]] = {}
    if isinstance(payload, dict):
        items = payload.items()
    elif isinstance(payload, list):
        items = []
        normalized: list[tuple[str, Any]] = []
        for item in payload:
            if not isinstance(item, dict):
                continue
            normalized.append((str(item.get("lane") or "").strip(), item.get("fields") or item.get("keys") or []))
        items = normalized
    else:
        raise ValueError("key_scope_json must be an object or list")

    for lane, fields in items:
        lane_text = str(lane or "").strip()
        if not lane_text:
            continue
        if isinstance(fields, str):
            field_set = {part.strip() for part in fields.split(",") if part.strip()}
        else:
            field_set = {str(part).strip() for part in fields or [] if str(part).strip()}
        scope[lane_text] = field_set
    return scope


def spec_keys_for_scope(spec: DatasetSpec, key_scope: dict[str, set[str]]) -> dict[str, str]:
    keys = dict(spec.keys)
    if not key_scope or spec.lane not in key_scope:
        return keys
    requested = key_scope.get(spec.lane) or set()
    if not requested:
        return keys
    selected = {
        field: api_key
        for field, api_key in keys.items()
        if field in requested or api_key in requested
    }
    if selected:
        return selected
    if spec.kind in {"broker_aggregate", "rotc_broker_aggregate"} and spec.lane in key_scope:
        return keys
    return {}


def source_key_required(lane: str, field: str) -> bool:
    required = REQUIRED_ATOMIC_WIDE_FIELDS.get(lane)
    if required is not None:
        return field in required
    return True


def file_sha256(path: Path) -> str | None:
    if not path.exists() or not path.is_file():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def gcs_uri_for_artifact(
    path: Path,
    *,
    run_dir: Path,
    gcs_bucket: str | None,
    gcs_prefix: str | None,
) -> str | None:
    bucket = str(gcs_bucket or "").strip()
    if not bucket:
        return None
    rel = path.relative_to(run_dir).as_posix()
    prefix = str(gcs_prefix or "").strip().strip("/")
    return f"gs://{bucket}/{prefix}/{run_dir.name}/{rel}"


def _target_non_null_cells(frame: pd.DataFrame, target_date: str | None, *, date_col: str | None = None) -> int:
    if not target_date:
        return non_null_cells(frame)
    if date_col:
        target = filter_rows_date_range(frame, date_col=date_col, start_date=target_date, end_date=target_date)
    else:
        target = filter_date_range(frame, start_date=target_date, end_date=target_date)
    return non_null_cells(target)


def source_key_status(*, rows: int, target_rows: int, target_date: str | None) -> str:
    if rows <= 0:
        return "empty"
    if target_date and target_rows <= 0:
        return "missing_target_date"
    return "ok"


def is_finlab_quota_error(exc: Exception) -> bool:
    return bool(re.search(r"Usage exceed|quota|VIP program|5000\s*MB/day", str(exc), re.I))


def source_key_status_for_exception(exc: Exception) -> str:
    text = str(exc)
    if is_finlab_quota_error(exc):
        return "quota_blocked"
    if re.search(r"ColumnNotFound|unable to find column|schema|field.*not.*found|key.*not.*found", text, re.I):
        return "schema_mismatch"
    return "failed"


def env_flag(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None or str(value).strip() == "":
        return default
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "y", "on"}:
        return True
    if text in {"0", "false", "no", "n", "off"}:
        return False
    return default


def finlab_contract_flag_default(name: str) -> bool:
    return bool((FINLAB_SOURCE_CONTRACT.get("feature_flags") or {}).get(name))


def finlab_key_report_enabled() -> bool:
    return env_flag("FINLAB_KEY_REPORT_ENABLED", finlab_contract_flag_default("FINLAB_KEY_REPORT_ENABLED"))


def finlab_artifact_reuse_enabled() -> bool:
    return env_flag("FINLAB_ARTIFACT_REUSE_ENABLED", finlab_contract_flag_default("FINLAB_ARTIFACT_REUSE_ENABLED"))


def source_key_report_row(
    *,
    run_id: str,
    generated_at: str,
    target_date: str,
    lane: str,
    field: str,
    api_key: str,
    status: str,
    rows: int = 0,
    target_rows: int = 0,
    latest_date: str | None = None,
    path: Path | None = None,
    run_dir: Path | None = None,
    gcs_bucket: str | None = None,
    gcs_prefix: str | None = None,
    error: Exception | None = None,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    artifact_uri = (
        gcs_uri_for_artifact(path, run_dir=run_dir, gcs_bucket=gcs_bucket, gcs_prefix=gcs_prefix)
        if path is not None and run_dir is not None
        else None
    )
    return {
        "run_id": run_id,
        "target_date": target_date,
        "lane": lane,
        "canonical_dataset": canonical_datasets_for_lane(lane),
        "field": field,
        "api_key": api_key,
        "source": "finlab" if not str(api_key).startswith("official.") else "official",
        "required": source_key_required(lane, field),
        "status": status,
        "rows": int(rows or 0),
        "target_rows": int(target_rows or 0),
        "latest_date": latest_date,
        "artifact_uri": artifact_uri,
        "artifact_path": str(path) if path else None,
        "artifact_checksum": file_sha256(path) if path else None,
        "error_code": type(error).__name__ if error else None,
        "error_message": str(error)[:500] if error else None,
        "generated_at": generated_at,
        # C28-02 C8: wall-clock time this run held the field (generated_at is the run start).
        "observed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "metadata_json": json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True, default=str),
    }


def lane_first_seen(reports: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """C28-02 C8: when this capture itself first held each lane field's target-date rows.

    Comparing these across daily captures lets a later month reach PIT level O
    (observed vintage). Only a field that held target-date rows (status ok) is a
    sighting; reused, empty, missing-target or failed fields are not.
    """
    seen: dict[str, dict[str, Any]] = {}
    for row in reports:
        if (row.get("status") != "ok" or row.get("error_code") or not row.get("observed_at")
                or int(row.get("target_rows") or 0) <= 0):
            continue
        key = f"{row.get('lane')}:{row.get('field')}"
        if key not in seen or row["observed_at"] < seen[key]["observed_at"]:
            seen[key] = {"target_date": row.get("target_date"), "observed_at": row["observed_at"],
                         "status": row.get("status"), "rows": row.get("rows"), "target_rows": row.get("target_rows"),
                         "latest_date": row.get("latest_date"), "artifact_checksum": row.get("artifact_checksum")}
    return dict(sorted(seen.items()))


def parse_gcs_uri(uri: str) -> tuple[str, str] | None:
    text = str(uri or "").strip()
    if not text.startswith("gs://"):
        return None
    without_scheme = text[5:]
    if "/" not in without_scheme:
        return None
    bucket, blob = without_scheme.split("/", 1)
    bucket = bucket.strip()
    blob = blob.strip("/")
    if not bucket or not blob:
        return None
    return bucket, blob


def download_gcs_artifact(uri: str, destination: Path) -> bool:
    parsed = parse_gcs_uri(uri)
    if parsed is None:
        return False
    bucket_name, blob_name = parsed
    from google.cloud import storage

    destination.parent.mkdir(parents=True, exist_ok=True)
    storage.Client().bucket(bucket_name).blob(blob_name).download_to_filename(str(destination))
    return destination.exists()


def copy_or_download_artifact(*, artifact_path: str | None, artifact_uri: str | None, destination: Path) -> bool:
    local_path_text = str(artifact_path or "").strip()
    if local_path_text:
        local_path = Path(local_path_text)
        if local_path.exists():
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(local_path, destination)
            return True
    if str(artifact_uri or "").strip().startswith("gs://"):
        return download_gcs_artifact(str(artifact_uri), destination)
    return False


def read_ready_source_key_artifacts(
    *,
    target_date: str,
    lane: str,
    fields: Iterable[str],
) -> dict[str, dict[str, Any]]:
    wanted = sorted({str(field).strip() for field in fields if str(field).strip()})
    if not wanted or d1_unavailable("source_key_report_reuse"):
        return {}
    placeholders = ",".join("?" for _ in wanted)
    try:
        rows = ops_d1_query(
            f"""
            SELECT field, api_key, status, rows, target_rows, latest_date,
                   artifact_uri, artifact_path, artifact_checksum, last_run_id
              FROM source_key_report
             WHERE target_date = ?
               AND lane = ?
               AND field IN ({placeholders})
               AND status IN ('ok', 'skipped_reused')
               AND COALESCE(target_rows, rows, 0) > 0
            """,
            [target_date, lane, *wanted],
        )
    except Exception as exc:
        print(
            f"[finlab-backfill] source_key_report_reuse_lookup_failed lane={lane} error={type(exc).__name__}:{exc}",
            flush=True,
        )
        return {}
    return {str(row.get("field") or ""): row for row in rows if str(row.get("field") or "").strip()}


def reuse_ready_field_artifacts(
    *,
    run_id: str,
    generated_at: str,
    target_date: str,
    lane: str,
    lane_dir: Path,
    requested_field_frames: dict[str, pd.DataFrame],
    all_keys: dict[str, str],
    run_dir: Path,
    gcs_bucket: str | None,
    gcs_prefix: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    missing_fields = [field for field in all_keys if field not in requested_field_frames]
    ready = read_ready_source_key_artifacts(target_date=target_date, lane=lane, fields=missing_fields)
    artifacts: list[dict[str, Any]] = []
    reports: list[dict[str, Any]] = []
    for field in missing_fields:
        row = ready.get(field)
        if not row:
            continue
        path = lane_dir / f"{field}.parquet"
        try:
            copied = copy_or_download_artifact(
                artifact_path=row.get("artifact_path"),
                artifact_uri=row.get("artifact_uri"),
                destination=path,
            )
            if not copied:
                continue
            expected_checksum = str(row.get("artifact_checksum") or "").strip()
            actual_checksum = file_sha256(path)
            if not expected_checksum.startswith("sha256:") or actual_checksum != expected_checksum:
                path.unlink(missing_ok=True)
                print(
                    f"[finlab-backfill] source_key_artifact_checksum_rejected lane={lane} field={field} "
                    f"expected={expected_checksum or 'missing'} actual={actual_checksum or 'missing'}",
                    flush=True,
                )
                continue
            frame = pd.read_parquet(path)
        except Exception as exc:
            print(
                f"[finlab-backfill] source_key_artifact_reuse_failed lane={lane} field={field} "
                f"error={type(exc).__name__}:{exc}",
                flush=True,
            )
            continue
        requested_field_frames[field] = frame
        rows = non_null_cells(frame)
        target_rows = _target_non_null_cells(frame, target_date)
        api_key = str(row.get("api_key") or all_keys[field])
        artifacts.append({
            "field": field,
            "api_key": api_key,
            "path": str(path),
            "shape": list(frame.shape),
            "non_null_cells": rows,
            "reused": True,
            "reused_from_run_id": row.get("last_run_id"),
        })
        reports.append(source_key_report_row(
            run_id=run_id,
            generated_at=generated_at,
            target_date=target_date,
            lane=lane,
            field=field,
            api_key=api_key,
            status="skipped_reused",
            rows=rows,
            target_rows=target_rows,
            latest_date=latest_index(frame),
            path=path,
            run_dir=run_dir,
            gcs_bucket=gcs_bucket,
            gcs_prefix=gcs_prefix,
            metadata={
                "kind": "artifact_reuse",
                "reused_from_run_id": row.get("last_run_id"),
                "previous_artifact_uri": row.get("artifact_uri"),
            },
        ))
    return artifacts, reports


def validate_required_wide_field_completeness(
    lane: str,
    field_frames: dict[str, pd.DataFrame],
    *,
    target_date: str | None = None,
) -> None:
    errors = required_wide_field_errors(lane, field_frames, target_date=target_date)
    if errors:
        raise RuntimeError(
            f"finlab_required_wide_field_incomplete lane={lane}: "
            + "; ".join(errors)
            + "; source artifact is partial and must be refetched"
        )


def required_wide_field_errors(
    lane: str,
    field_frames: dict[str, pd.DataFrame],
    *,
    target_date: str | None = None,
    requested_fields: set[str] | None = None,
    target_window_days: int = 0,
) -> list[str]:
    required = REQUIRED_ATOMIC_WIDE_FIELDS.get(lane)
    if not required:
        return []
    if requested_fields is not None:
        required = set(required) & set(requested_fields)

    errors: list[str] = []
    for field in sorted(required):
        frame = field_frames.get(field)
        if frame is None or frame.empty:
            errors.append(f"{field}=missing")
            continue
        if target_date:
            window_start = (str((pd.Timestamp(target_date) - pd.Timedelta(days=target_window_days)).date())
                            if target_window_days else target_date)
            target = filter_date_range(frame, start_date=window_start, end_date=target_date)
            if non_null_cells(target) <= 0:
                errors.append(f"{field}=missing_target_date:{target_date}"
                              + (f":window_days={target_window_days}" if target_window_days else ""))
                continue
        elif non_null_cells(frame) <= 0:
            errors.append(f"{field}=empty")

    return errors


def latest_date_value(values: Any) -> str | None:
    series = pd.Series(values).dropna()
    if series.empty:
        return None

    if pd.api.types.is_datetime64_any_dtype(series):
        parsed = pd.to_datetime(series, errors="coerce")
    else:
        text = series.astype(str).str.strip()
        text = text[text.ne("") & ~text.str.lower().isin({"nan", "nat", "none"})]
        if text.empty:
            return None
        text = text.str.replace(r"\.0$", "", regex=True)
        ymd_mask = text.str.fullmatch(r"\d{8}")
        roc_mask = text.str.fullmatch(r"\d{7}")
        numeric_mask = text.str.fullmatch(r"\d+")

        parts: list[pd.Series] = []
        if ymd_mask.any():
            parts.append(pd.to_datetime(text[ymd_mask], format="%Y%m%d", errors="coerce"))
        if roc_mask.any():
            roc_dates = text[roc_mask].map(lambda value: f"{int(value[:3]) + 1911}-{value[3:5]}-{value[5:7]}")
            parts.append(pd.to_datetime(roc_dates, errors="coerce"))
        textual = text[~ymd_mask & ~roc_mask & ~numeric_mask]
        if not textual.empty:
            parts.append(pd.to_datetime(textual, errors="coerce"))
        if not parts:
            return None
        parsed = pd.concat(parts)

    parsed = parsed[pd.notna(parsed)]
    if parsed.empty:
        return None
    return str(parsed.max().date())


def latest_index(df: pd.DataFrame) -> str | None:
    if df.empty:
        return None
    date_col = _first_existing_column(df, ("date", "trading_date", "data_date"))
    if date_col:
        latest = latest_date_value(df[date_col])
        if latest:
            return latest
    return latest_date_value(df.index)


def write_parquet(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    output = df.copy(deep=False)
    output.attrs = {}
    output.to_parquet(path, compression="zstd")


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str), encoding="utf-8")


def sealed_raw_source_binding(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "sealed-raw-source.json"
    if not path.exists():
        return {}
    raw = path.read_bytes()
    return {"sealed_raw_source": json.loads(raw), "sealed_raw_source_sha256": hashlib.sha256(raw).hexdigest()}


RIGHTS_ADJUSTED_FIELDS = ("adj_open", "adj_high", "adj_low", "adj_close")
RIGHTS_NOT_APPLIED_SEALED = {"status": "not_applied", "reason": "sealed_raw_source_has_no_dividend_announcement"}
RIGHTS_NOT_APPLIED_OUT_OF_SCOPE = {"status": "not_applied", "reason": "adj_fields_not_in_key_scope"}


class RightsAdjustmentUnavailable(RuntimeError):
    """The 現增 correction could not be planned: the adj_* fields are withheld, the lane's other fields still write."""


def _rights_module():
    import importlib.util

    path = Path(__file__).resolve().with_name("finlab_rights_adjustment.py")
    spec = importlib.util.spec_from_file_location("finlab_rights_adjustment", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def daily_price_rights_hook(data, *, spec: DatasetSpec, frames: dict[str, pd.DataFrame], end_date: str | None, sealed: bool):
    """FinLab etl:adj_* omits 現增 ex-rights; plan the correction once from the vendor's own close/adj_close.
    A sealed raw source carries no dividend_announcement, so it keeps vendor values and says so in the manifest."""
    if sealed:
        return None
    return _rights_module().capture_rights(
        data, close_key=spec.keys["close"], adj_close_key=spec.keys["adj_close"], adj_open_key=spec.keys["adj_open"], frames=frames,
        normalize=normalize_finlab_wide_field, end_date=end_date, sealed=False)


def write_adjusted_price_vintage(frames: dict[str, pd.DataFrame], *, run_dir: Path,
                                 years: int, end_date: str | None, start_date: str | None = None,
                                 rights_adjustment: dict | None = None, rights_plan: pd.DataFrame | None = None) -> None:
    """Seal one complete SDK capture separately from canonical daily rows."""
    required = ("adj_close", "adj_open")
    if not all(field in frames for field in required):
        return
    fields = tuple(field for field in ("adj_close", "adj_open", "open", "high", "low", "close", "volume", "value", "market_value") if field in frames)
    root = run_dir / "raw" / "daily_price_full_vintage"
    checksums = {}
    for field in fields:
        frame = filter_date_range(frames[field], start_date=start_date or start_date_for_years(years), end_date=end_date)
        path = root / f"{field}.parquet"
        write_parquet(path, frame)
        checksums[field] = hashlib.sha256(path.read_bytes()).hexdigest()
    write_json(root / "manifest.json", {
        "schema_version": "finlab-adjusted-price-single-capture-v1",
        "capture_id": run_dir.name,
        "end_date": end_date,
        "checksums": checksums,
        **({"rights_adjustment": rights_adjustment} if rights_adjustment is not None else {}),
        **sealed_raw_source_binding(run_dir),
    })
    if rights_plan is not None:
        rights_plan.to_csv(root / "rights_adjustment_plan.csv", index=False)


def write_official_training_calendar(*, run_dir: Path, allow_historical_fetch: bool = True) -> None:
    """Seal whole-history official sessions before publishing a new full capture."""
    from services.training_session_calendar import official_month_sessions, price_session_dates, require_session_equality
    root=run_dir/"raw/daily_price_full_vintage"
    manifest_path=root/"manifest.json"
    if not manifest_path.exists():return  # Scoped fetches cannot publish a full training capture.
    manifest=json.loads(manifest_path.read_bytes())
    close=root/"close.parquet"
    if not close.exists():raise ValueError("training_calendar_close_required")
    observed=price_session_dates(close.read_bytes())
    if not observed:raise ValueError("training_calendar_prices_empty")
    start,end=min(observed),manifest["end_date"]
    # At month rollover the last month needs its first closed-month cache key.
    previous_month = (pd.Timestamp(end).replace(day=1) - pd.Timedelta(days=1)).strftime("%Y-%m")
    sources=[];sessions={"TWSE":[],"TPEX":[]}
    for year in range(int(start[:4]),int(end[:4])+1):
        for month in range(1,13):
            ym=f"{year:04}-{month:02}"
            if not start[:7]<=ym<=end[:7]:continue
            for market in sessions:
                path=root/"official_calendar"/f"{market}-{ym}.json"
                if not path.exists():
                    url=(f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date={year:04}{month:02}01&response=json"
                        if market=="TWSE" else f"https://www.tpex.org.tw/www/indexInfo/inx?date={year:04}/{month:02}/01&response=json")
                    from services.official_history_cache import read_cached,write_cached
                    # Closed months are immutable evidence. Current month is keyed
                    # by decision date so yesterday's response cannot hide today.
                    cache_key=f"calendar/{market}-{ym}"+(f"-{end}" if ym==end[:7] else "")+".json"
                    cached=read_cached(cache_key)
                    if cached is None and not allow_historical_fetch and ym not in {end[:7], previous_month}:
                        raise ValueError(f"daily_official_history_cache_missing:{cache_key}")
                    body=json.loads(cached) if cached is not None else official_history_json_get(url,label=f"training_calendar_{market}_{ym}")
                    official_month_sessions(body,market,ym)
                    write_json(path,body)
                    if cached is None:
                        write_cached(cache_key,path.read_bytes())
                        time.sleep(2)
                raw=path.read_bytes();body=json.loads(raw)
                sessions[market].extend(official_month_sessions(body,market,ym))
                sources.append({"market":market,"month":ym,"sha256":hashlib.sha256(raw).hexdigest()})
    require_session_equality(observed,sessions,start=start,end=end)
    receipt={"schema_version":"official-training-calendar-v1","capture_id":manifest["capture_id"],
        "start":start,"end":end,"close_sha256":manifest["checksums"]["close"],"sources":sources}
    path=root/"training_calendar.json";write_json(path,receipt)
    manifest["official_calendar_sha256"]=hashlib.sha256(path.read_bytes()).hexdigest()
    write_json(manifest_path,manifest)


def write_training_breadth_capture(*,run_dir: Path, allow_historical_fetch: bool = True) -> None:
    from services.training_global_capture import parse_breadth
    from services.training_session_calendar import price_session_dates
    from services.official_history_cache import read_cached,write_cached
    root=run_dir/"raw/daily_price_full_vintage"
    if not (root/"manifest.json").exists():return
    manifest=json.loads((root/"manifest.json").read_bytes())
    days=price_session_dates((root/"close.parquet").read_bytes());sources=[]
    print(f"[finlab-backfill] training_breadth start sessions={len(days)}", file=sys.stderr, flush=True)
    for index, day in enumerate(days, 1):
        path=root/"official_breadth"/(day+".json")
        if not path.exists():
            key="breadth/TWSE-"+day+".json";raw=read_cached(key)
            if raw is None and not allow_historical_fetch and day != manifest["end_date"]:
                raise ValueError(f"daily_official_history_cache_missing:{key}")
            body=json.loads(raw) if raw is not None else official_history_json_get("https://www.twse.com.tw/exchangeReport/MI_INDEX?date="+day.replace("-","")+"&response=json&type=MS",label="training_breadth_"+day)
            parse_breadth(body,day);write_json(path,body)
            if raw is None:write_cached(key,path.read_bytes());time.sleep(4)
        raw=path.read_bytes();parse_breadth(json.loads(raw),day)
        sources.append({"date":day,"sha256":hashlib.sha256(raw).hexdigest()})
        if index == 1 or index % 25 == 0 or index == len(days):
            print(f"[finlab-backfill] training_breadth progress={index}/{len(days)} date={day}", file=sys.stderr, flush=True)
    write_json(root/"training_breadth.json",{"schema_version":"training-breadth-capture-v1","capture_id":manifest["capture_id"],"end":manifest["end_date"],"sources":sources})


def write_institutional_vintage(frames: dict[str, pd.DataFrame], *, run_dir: Path,
                                years: int, end_date: str | None, start_date: str | None = None) -> None:
    # Per-stock institutional share layer (Card #38 / L3 owner). Market-level
    # foreign flow MUST NOT be derived by summing these per-stock shares; use
    # `institutional_amount_summary_full_vintage` (#747 / #753) instead.
    fields = ("foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net")
    if not all(field in frames for field in fields):
        return
    normalized_inst: dict[str, pd.DataFrame] = {}
    for field in fields:
        frame = filter_date_range(frames[field], start_date=start_date or start_date_for_years(years), end_date=end_date)
        frame, _, _ = normalize_wide_stock_id_columns(frame, lane="chip_diversity", field=field)
        normalized_inst[field] = frame
    root = run_dir / "raw" / "chip_diversity_full_vintage"
    checksums = {}
    for field in fields:
        path = root / f"{field}.parquet"
        write_parquet(path, normalized_inst[field])
        checksums[field] = hashlib.sha256(path.read_bytes()).hexdigest()
    write_json(root / "manifest.json", {
        "schema_version": "finlab-institutional-single-capture-v1", "capture_id": run_dir.name,
        "end_date": end_date, "checksums": checksums,
        **sealed_raw_source_binding(run_dir),
    })


# Market-level official foreign institutional amount vintage (Card #747 / #753).
# Single-owner SPEC:
# - Market-level foreign flow MUST come from official TWSE BFI82U + TPEx summary
#   amounts (excluding foreign dealers and excluding TPEx bond ETFs 00xxxB).
# - Market-level foreign values MUST NOT be derived by summing per-stock shares
#   (`#38` owns the per-stock share layer in L3 `chip_diversity_full_vintage`;
#   `#747`/`#753` owns the market-level official amount layer sealed here).
INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_SCHEMA = "finlab-institutional-amount-summary-single-capture-v1"
INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_FIELDS = ("buy_amount", "sell_amount", "net_amount")
OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS = (
    "上市外資及陸資(不含外資自營商)",  # TWSE BFI82U foreign & Mainland investors excl. foreign dealers (TWD)
    "上櫃外資及陸資(不含自營商)",      # TPEx insti/summary foreign & Mainland investors excl. foreign dealers & TPEx bond ETFs 00xxxB (TWD)
)
EXCLUDED_MARKET_FOREIGN_AMOUNT_COLUMNS = (
    "上市外資自營商",
    "上櫃外資自營商",
    "上櫃外資及陸資合計",
    "上市外資",
)


def select_official_market_foreign_amount_columns(frame: pd.DataFrame) -> pd.DataFrame:
    """Slice FinLab all-market institutional summary to the exact official ex-dealer foreign columns.

    Preserves verbatim vendor values (including NaNs) without imputation. Fails closed
    if either canonical TWSE/TPEx ex-dealer foreign column is missing, and excludes
    foreign_dealer columns, OTC subtotals that include foreign_dealer, and legacy aliases.
    TPEx bond ETFs (00xxxB) are already excluded upstream by TPEx insti/summary.
    """
    missing = [col for col in OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS if col not in frame.columns]
    if missing:
        raise ValueError("institutional_amount_summary_official_foreign_columns_missing:" + ",".join(missing))
    out = frame.loc[:, list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS)].copy()
    for col in OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    return out


def write_institutional_amount_summary_vintage(
    frames: dict[str, pd.DataFrame],
    *,
    run_dir: Path,
    years: int,
    end_date: str | None,
    start_date: str | None = None,
) -> None:
    """Seal official market-level foreign institutional amounts (TWSE BFI82U + TPEx summary).

    Market-level foreign values MUST NOT be derived by summing per-stock shares
    (Card #38 owns per-stock shares in L3; Card #747/#753 owns official market amounts).
    """
    if not all(field in frames for field in INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_FIELDS):
        return
    root = run_dir / "raw" / "institutional_amount_summary_full_vintage"
    requested_start = start_date or start_date_for_years(years)
    checksums: dict[str, str] = {}
    selected_frames: dict[str, pd.DataFrame] = {}
    for field in INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_FIELDS:
        filtered = filter_date_range(frames[field], start_date=requested_start, end_date=end_date)
        frame = select_official_market_foreign_amount_columns(filtered)
        if frame.empty or not frame.notna().any().any():
            raise ValueError("institutional_amount_summary_vintage_empty:" + field)
        path = root / f"{field}.parquet"
        write_parquet(path, frame)
        checksums[field] = hashlib.sha256(path.read_bytes()).hexdigest()
        selected_frames[field] = frame
    net_frame = selected_frames["net_amount"]
    write_json(root / "manifest.json", {
        "schema_version": INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_SCHEMA,
        "capture_id": run_dir.name,
        "start_date": str(net_frame.index.min())[:10],
        "end_date": end_date,
        "unit": "TWD",
        "owner_contract": "official_market_amount_twse_bfi82u_plus_tpex_summary_excl_foreign_dealer_excl_tpex_bond_etf",
        "owner_rule": "market_level_foreign_must_not_be_summed_from_per_stock_shares",
        "columns": list(OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS),
        "excluded_columns": list(EXCLUDED_MARKET_FOREIGN_AMOUNT_COLUMNS),
        "checksums": checksums,
        **sealed_raw_source_binding(run_dir),
    })


def chip_pit_daily_enabled() -> bool:
    """Off unless CHIP_PIT_DAILY_RECORD=1; when off the FinLab daily refresh path is unchanged."""
    return os.environ.get("CHIP_PIT_DAILY_RECORD", "0") == "1"


def chip_pit_lane_fields(lane: str) -> tuple[str, ...]:
    from services.chip_pit import lane_fields
    return lane_fields(lane)


def write_chip_pit_window(frames: dict[str, pd.DataFrame], *, lane: str, run_dir: Path, end_date: str | None) -> None:
    """Trailing sessions for the chip PIT log: a table the vendor publishes after this capture
    (margin/lending usually land after 21:00) is still observed by the next day's capture."""
    from services.chip_pit import CAPTURE_WINDOW_SESSIONS
    for field in chip_pit_lane_fields(lane):
        if field in frames:
            frame = filter_date_range(frames[field], end_date=end_date).tail(CAPTURE_WINDOW_SESSIONS)
            if lane in STOCK_ID_VALIDATED_WIDE_LANES:
                frame, _, _ = normalize_wide_stock_id_columns(frame, lane=lane, field=field)
            write_parquet(run_dir / "raw" / "chip_pit_window" / f"{field}.parquet", frame)


def chip_pit_window_failed(errors: list[dict[str, Any]], *, lane: str, step: str, exc: Exception) -> None:
    print(f"[finlab-backfill] chip_pit_window {step} failed lane={lane}: {type(exc).__name__}: {exc}",
          file=sys.stderr, flush=True)
    errors.append({"lane": lane, "step": step, "error": f"{type(exc).__name__}: {exc}"[:500]})


def chip_pit_lane_fields_soft(lane: str, errors: list[dict[str, Any]]) -> tuple[str, ...]:
    """Evidence only: on failure the lane is captured exactly as with the flag off."""
    try:
        return chip_pit_lane_fields(lane)
    except Exception as exc:
        chip_pit_window_failed(errors, lane=lane, step="lane_fields", exc=exc)
        return ()


def write_chip_pit_window_soft(frames: dict[str, pd.DataFrame], *, lane: str, fields: tuple[str, ...], run_dir: Path,
                               end_date: str | None, errors: list[dict[str, Any]]) -> None:
    """Evidence only: a failed window write never fails the lane."""
    try:
        write_chip_pit_window(frames, lane=lane, run_dir=run_dir, end_date=end_date)
    except Exception as exc:
        chip_pit_window_failed(errors, lane=lane, step="write_window", exc=exc)
        # record_daily_capture reads the lane's own files when a class's window is incomplete.
        for field in fields:
            try:
                (run_dir / "raw" / "chip_pit_window" / f"{field}.parquet").unlink(missing_ok=True)
            except OSError:
                pass


OFFICIAL_USER_AGENT = "StockVisionDataPipeline/1.0 (+GCP materialization)"
OFFICIAL_MARKET_SUMMARY_LOOKBACK_DAYS = int(os.environ.get("OFFICIAL_MARKET_SUMMARY_LOOKBACK_DAYS", "10"))
# Ops pacing for a late exchange index publication; not a trading parameter.
OFFICIAL_INDEX_FETCH_ATTEMPTS = max(1, int(os.environ.get("OFFICIAL_INDEX_FETCH_ATTEMPTS", "3")))
OFFICIAL_INDEX_RETRY_DELAYS_SECONDS = tuple(
    max(0.0, float(part)) for part in os.environ.get("OFFICIAL_INDEX_RETRY_DELAYS_SECONDS", "2,5").split(",") if part.strip())


def official_json_get(url: str, *, label: str, timeout: float = 30.0) -> Any:
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": OFFICIAL_USER_AGENT,
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8-sig"))
    except Exception as exc:
        print(f"[finlab-backfill] official_fetch_failed label={label} error={type(exc).__name__}:{exc}", flush=True)
        return None


# A full training capture fetches ~1600 uncached history days; one throttled
# non-JSON reply used to abort it, and on 11/30 one failed calendar request ended
# the daily capture. Bounded backoff (at most 3 x 30 s timeout + 120 s), then fail closed.
OFFICIAL_HISTORY_RETRY_SLEEPS = (30, 90)


def official_history_json_get(url: str, *, label: str) -> Any:
    for pause in (*OFFICIAL_HISTORY_RETRY_SLEEPS, None):
        body = official_json_get(url, label=label)
        if body is not None:
            return body
        if pause is not None:
            time.sleep(pause)
    # A transport error, not a data error: the Worker (classifyFinLabTransientFailure) reads the
    # `ConnectionError:` head and its FinLab watchdog sends the date's one transient resend before the cutoff.
    raise ConnectionError(f"official_fetch_failed:{label}:attempts={len(OFFICIAL_HISTORY_RETRY_SLEEPS) + 1}")


def parse_official_number(value: Any) -> float | None:
    if value is None:
        return None
    text = str(value).replace(",", "").replace("%", "").strip()
    if not text or text in {"-", "--", "N/A", "nan"}:
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if parsed == parsed else None


def parse_official_date(value: Any, fallback: str) -> str:
    text = str(value or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    if len(text) == 7 and text.isdigit():
        year = int(text[:3]) + 1911
        return f"{year}-{text[3:5]}-{text[5:7]}"
    if "/" in text:
        parts = [part.strip() for part in text.split("/") if part.strip()]
        if len(parts) == 3 and all(part.isdigit() for part in parts):
            year = int(parts[0])
            if year < 1911:
                year += 1911
            return f"{year:04d}-{int(parts[1]):02d}-{int(parts[2]):02d}"
    parsed = pd.to_datetime(text, errors="coerce")
    if pd.notna(parsed):
        return str(parsed.date())
    return fallback


def taipei_today() -> str:
    return (datetime.now(timezone.utc) + timedelta(hours=8)).date().isoformat()


def recent_calendar_dates(days: int) -> list[str]:
    today = datetime.fromisoformat(taipei_today()).date()
    return [(today - timedelta(days=offset)).isoformat() for offset in range(max(1, days))]


def fetch_official_twse_index_frame(target_date: str | None = None) -> pd.DataFrame:
    # A gated daily read queries the target month and never stamps an unparsed row as today.
    query_day = (target_date or taipei_today()).replace("-", "")
    body = official_json_get(
        f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date={query_day}&response=json",
        label="twse_mi_5mins_hist",
    )
    rows = body.get("data") if isinstance(body, dict) else []
    output: list[dict[str, Any]] = []
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, list) or len(row) < 5:
            continue
        date = parse_official_date(row[0], None if target_date else taipei_today())
        close = parse_official_number(row[4])
        if close is None:
            continue
        open_value = parse_official_number(row[1])
        high = parse_official_number(row[2])
        low = parse_official_number(row[3])
        output.append({
            "date": date,
            "symbol": "TWII",
            "name": "發行量加權股價指數",
            "open": open_value,
            "high": high,
            "low": low,
            "close": close,
            "change": None,
            "change_pct": None,
            "volume": None,
            "value": None,
        })
    if not output:
        return pd.DataFrame(columns=["date", "symbol", "name", "open", "high", "low", "close", "change", "change_pct", "volume", "value"])
    frame = pd.DataFrame(output).drop_duplicates(["date", "symbol"], keep="last")
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
    frame = frame[frame["date"].notna()].sort_values("date")
    frame["date"] = frame["date"].dt.strftime("%Y-%m-%d")
    return frame


# Exchange-published daily rosters. FinLab's 市場別 can stay rotc after a board
# transfer (6467/7812 traded on TWSE while still labelled rotc on 2026-10-22).
OFFICIAL_BOARD_SOURCES = (
    ("TWSE", "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", "Code"),
    ("OTC", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", "SecuritiesCompanyCode"),
    ("ROTC", "https://www.tpex.org.tw/openapi/v1/tpex_esb_latest_statistics", "SecuritiesCompanyCode"),
)


def fetch_official_board_frame() -> pd.DataFrame:
    """One row per (symbol, board); a board whose roster is unavailable has no rows."""
    observed_at = utc_now()
    output: list[dict[str, Any]] = []
    for board, url, code_field in OFFICIAL_BOARD_SOURCES:
        body = official_json_get(url, label=f"official_board_{board.lower()}")
        rows = body if isinstance(body, list) else []
        for row in rows:
            symbol = str(row.get(code_field) or "").strip() if isinstance(row, dict) else ""
            if symbol:
                output.append({"symbol": symbol, "board": board, "source": url,
                               "report_date": str(row.get("Date") or ""), "observed_at": observed_at})
    columns = ["symbol", "board", "source", "report_date", "observed_at"]
    return pd.DataFrame(output, columns=columns).drop_duplicates(["symbol", "board"])


def fetch_official_tpex_index_frame(target_date: str | None = None) -> pd.DataFrame:
    body = official_json_get("https://www.tpex.org.tw/openapi/v1/tpex_index", label="tpex_index")
    rows = body if isinstance(body, list) else []
    output: list[dict[str, Any]] = []
    fallback = None if target_date else taipei_today()
    for row in rows:
        if not isinstance(row, dict):
            continue
        date = parse_official_date(row.get("Date") or row.get("date") or row.get("日期"), fallback)
        close = parse_official_number(row.get("Close") or row.get("close") or row.get("TPExIndex") or row.get("櫃買指數"))
        if close is None:
            continue
        output.append({
            "date": date,
            "symbol": "TWOII",
            "name": "櫃買指數",
            "close": close,
            "change": parse_official_number(row.get("Change") or row.get("change") or row.get("漲跌")),
            "change_pct": parse_official_number(row.get("ChangePercent") or row.get("change_pct") or row.get("漲跌幅")),
            "volume": parse_official_number(row.get("Volume") or row.get("volume") or row.get("成交量")),
            "value": parse_official_number(row.get("Value") or row.get("value") or row.get("成交值") or row.get("成交金額")),
        })
    if not output:
        return pd.DataFrame(columns=["date", "symbol", "name", "close", "change", "change_pct", "volume", "value"])
    frame = pd.DataFrame(output).drop_duplicates(["date", "symbol"], keep="last")
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
    frame = frame[frame["date"].notna()].sort_values("date")
    frame["date"] = frame["date"].dt.strftime("%Y-%m-%d")
    return frame


def official_index_frame_for_target(fetch, *, field: str, api_key: str, target_date: str | None,
                                    report: dict[str, Any], reports: list, blockers: list) -> pd.DataFrame:
    """Daily refresh needs the target session; a failed or stale exchange read is a not-ready lane."""
    if not target_date:
        return fetch()
    frame = pd.DataFrame()
    for attempt in range(OFFICIAL_INDEX_FETCH_ATTEMPTS):
        if attempt:
            delays = OFFICIAL_INDEX_RETRY_DELAYS_SECONDS or (0.0,)
            time.sleep(delays[min(attempt, len(delays)) - 1])
        frame = fetch(target_date)
        if not frame.empty and (frame["date"] == target_date).any():
            return frame
    latest = str(frame["date"].max()) if not frame.empty else None
    reports.append({**source_key_report_row(**report, target_date=target_date, field=field, api_key=api_key,
        status="missing_target_date", rows=len(frame), latest_date=latest,
        metadata={"kind": "official_index", "attempts": OFFICIAL_INDEX_FETCH_ATTEMPTS}), "source": "official"})
    blockers.append({"lane": report["lane"], "kind": "official_index", "reason": "official_index_target_date_missing",
                     "field": field, "target_date": target_date, "latest_date": latest,
                     "attempts": OFFICIAL_INDEX_FETCH_ATTEMPTS})
    return frame.iloc[0:0]


# Lanes whose materialization writes the local inputs read by
# produce_daily_inference_composition (raw/daily_price_full_vintage,
# raw/training_auxiliary_full_vintage, raw/training_long_full_vintage).
COMPOSITION_INPUT_LANES = frozenset({"daily_price", "training_shareholding", *TRAINING_AUX_FIELDS}
                                    | {spec.lane for spec in CORE_SPECS if spec.kind == "broker_aggregate"})


def composition_seal_allowed(blockers: Iterable[dict[str, Any]], failed_datasets: Iterable[str] = ()) -> bool:
    """The daily composition may be sealed and its head published only when every blocker names a
    known lane outside its inputs (e.g. regime_context waiting on TPEx) and no canonical apply failed."""
    sealable = {spec.lane for spec in CORE_SPECS} - COMPOSITION_INPUT_LANES
    return not list(failed_datasets or []) and all(
        isinstance(blocker, dict) and blocker.get("lane") in sealable for blocker in blockers or [])


LATE_PUBLICATION_READY_STATUSES = frozenset({"ok", "skipped_reused"})


def late_publication_not_ready(reports: Iterable[dict[str, Any]], blockers: Iterable[dict[str, Any]], *,
                               expected_fields: dict[str, Iterable[str]] | None = None) -> str | None:
    """C28-25 (ii): with the composition skipped, nothing checks the contract's late-published fields, and a
    lane that is not blocked itself would apply its target-date rows with those fields NULL. Name the lane as
    not ready instead, the same late-lane retry the composition's market-dates check leads to.

    expected_fields names, per lane, the late fields this run fetched and will write. A fetch that raised
    (failed / schema_mismatch) or left no report is not ready either: the canonical upsert writes every
    column, so applying without them would NULL the whole window's margin/short, prior days included.
    Without expected_fields only the reported late fields are checked."""
    reports = [report for report in reports or [] if isinstance(report, dict)]
    blocked = {str(blocker.get("lane") or "") for blocker in blockers or [] if isinstance(blocker, dict)}
    lanes = expected_fields if expected_fields is not None else {
        lane: (meta.get("late_publication") or {}).get("fields") or [] for lane, meta in FINLAB_SOURCE_LANES.items()}
    for lane, lane_fields in lanes.items():
        if lane in blocked:
            continue
        late = set((FINLAB_SOURCE_LANES.get(lane, {}).get("late_publication") or {}).get("fields") or [])
        fields = sorted(set(lane_fields or []) & late)
        lane_reports = [report for report in reports if report.get("lane") == lane and report.get("field") in late]
        not_ready = [report for report in lane_reports if report.get("status") not in LATE_PUBLICATION_READY_STATUSES]
        unreported = [field for field in fields if expected_fields is not None
                      and not any(report.get("field") == field for report in lane_reports)]
        if not_ready or unreported:
            latest = max((str(report.get("latest_date") or "") for report in not_ready), default="") or "none"
            target = next((report.get("target_date") for report in reports
                           if report.get("lane") == lane and report.get("target_date")), None)
            statuses = sorted({str(report.get("status") or "unknown") for report in not_ready}
                              | ({"no_report"} if unreported else set()))
            return (f"finlab_source_not_ready lane={lane} "
                    f"fields={','.join(sorted({str(report['field']) for report in not_ready} | set(unreported)))} "
                    f"target_date={target} latest={latest} statuses={','.join(statuses)} "
                    f"composition_blocked_lanes={','.join(sorted(blocked - {''})) or 'unknown'}")
    return None


def late_publication_fields_to_write(*, requested_lanes: Iterable[str], key_scope: dict[str, set[str]],
                                     canonical_datasets: Iterable[str] | None,
                                     blockers: Iterable[dict[str, Any]]) -> dict[str, list[str]]:
    """Late fields, per lane run here, whose canonical dataset this run will actually upsert:
    a run that writes none of a late lane's datasets needs no late-lane verdict (the blockers already make
    it partial_failed)."""
    requested = set(requested_lanes or []) | set(key_scope or {})
    datasets = set(canonical_datasets or [])
    blocked = canonical_datasets_for_source_key_blockers(blockers)
    out: dict[str, list[str]] = {}
    for spec in CORE_SPECS:
        late = (FINLAB_SOURCE_LANES.get(spec.lane, {}).get("late_publication") or {}).get("fields") or []
        if not late or (requested and spec.lane not in requested) or (key_scope and spec.lane not in key_scope):
            continue
        if not (set(FINLAB_CANONICAL_DATASETS_BY_LANE.get(spec.lane, [])) & datasets) - blocked:
            continue
        # Every late field, not only the key-scoped ones: the chip upsert writes all its columns, so a
        # foreign_net-only retry without a margin artifact (fetched or reused) would NULL margin/short too.
        out[spec.lane] = list(late)
    return out


def reuse_sealed_daily_inference_head(bucket, business_date: str | None, run_id: str) -> dict[str, Any]:
    """A lane repair without composition inputs may only point at a head sealed by this same run_id:
    the sequence refresh after a success callback reads the price vintage under the callback's run prefix."""
    from services.daily_inference_composition import read_frame, read_verified, validate_composition
    from services.daily_inference_producer import HEAD_PREFIX
    if not business_date:
        raise ValueError("daily_inference_head_business_date_missing")
    blob = bucket.blob(HEAD_PREFIX + business_date + ".json")
    if not blob.exists():
        raise FileNotFoundError("daily_inference_head_missing:" + business_date)
    reference = json.loads(blob.download_as_bytes())
    value = json.loads(read_verified(bucket, reference))
    if reference.get("business_date") != business_date:
        raise ValueError("daily_composition_head_date_mismatch")
    if reference.get("capture_id") != run_id:
        raise ValueError("daily_composition_head_capture_mismatch")
    validated = validate_composition(bucket, value, source=reference, run_date=business_date, price_capture={
        "capture_id": reference.get("capture_id"), "capture_manifest_sha256": value.get("price_manifest_sha256")})
    for item in (*validated["auxiliary"].values(), *validated["long"].values()):
        read_frame(bucket, item, run_date=business_date)
    return {"status": "reused_sealed_head", "business_date": business_date, "capture_id": reference.get("capture_id"),
            "path": reference.get("path"), "sha256": reference.get("sha256")}


def _sum_values(rows: list[Any], column_index: int) -> float | None:
    values = [
        parse_official_number(row[column_index])
        for row in rows
        if isinstance(row, list) and len(row) > column_index
    ]
    values = [value for value in values if value is not None]
    return float(sum(values)) if values else None


def fetch_twse_margin_summary_rows(dates: list[str]) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    for iso_date in dates:
        twse_day = iso_date.replace("-", "")
        body = official_json_get(
            f"https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date={twse_day}&selectType=ALL&response=json",
            label=f"twse_mi_margn_{twse_day}",
        )
        if not isinstance(body, dict) or body.get("stat") != "OK":
            continue
        tables = body.get("tables") or []
        table = tables[1] if len(tables) > 1 and isinstance(tables[1], dict) else {}
        rows = table.get("data") if isinstance(table, dict) else None
        if not isinstance(rows, list) or not rows:
            continue
        output.append({
            "date": parse_official_date(body.get("date") or twse_day, iso_date),
            "market_segment": "LISTED",
            "margin_buy_units": _sum_values(rows, 2),
            "margin_sell_units": _sum_values(rows, 3),
            "margin_return_units": _sum_values(rows, 4),
            "margin_balance_units": _sum_values(rows, 6),
            "short_buy_units": _sum_values(rows, 8),
            "short_sell_units": _sum_values(rows, 9),
            "short_return_units": _sum_values(rows, 10),
            "short_balance_units": _sum_values(rows, 12),
        })
    return output


def fetch_tpex_margin_summary_rows() -> list[dict[str, Any]]:
    body = official_json_get("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance", label="tpex_margin_balance")
    rows = body if isinstance(body, list) else []
    if not rows:
        return []
    fallback = taipei_today()
    date = fallback
    for row in rows:
        if isinstance(row, dict):
            date = parse_official_date(row.get("Date") or row.get("date") or row.get("資料日期"), fallback)
            break

    def sum_field(*names: str) -> float | None:
        values: list[float] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            for name in names:
                value = parse_official_number(row.get(name))
                if value is not None:
                    values.append(value)
                    break
        return float(sum(values)) if values else None

    return [{
        "date": date,
        "market_segment": "OTC",
        "margin_buy_units": sum_field("MarginPurchase", "margin_buy", "融資買進"),
        "margin_sell_units": sum_field("MarginSales", "margin_sell", "融資賣出"),
        "margin_balance_units": sum_field("MarginPurchaseBalance", "margin_balance", "融資今日餘額"),
        "short_buy_units": sum_field("ShortBuy", "ShortCovering", "short_buy", "融券買進"),
        "short_sell_units": sum_field("ShortSale", "short_sell", "融券賣出"),
        "short_balance_units": sum_field("ShortSaleBalance", "short_balance", "融券今日餘額"),
    }]


def fetch_market_breadth_summary_rows() -> list[dict[str, Any]]:
    body = official_json_get("https://openapi.twse.com.tw/v1/opendata/twtazu_od", label="twse_twtazu_od")
    rows = body if isinstance(body, list) else []
    output: list[dict[str, Any]] = []
    fallback = taipei_today()
    for row in rows:
        if not isinstance(row, dict):
            continue
        market = str(row.get("市場") or row.get("market") or "")
        segment = "LISTED" if "上市" in market else "OTC" if "上櫃" in market else "ALL"
        output.append({
            "date": parse_official_date(row.get("出表日期") or row.get("date") or row.get("日期"), fallback),
            "market_segment": segment,
            "advance_count": parse_official_number(row.get("上漲") or row.get("advance_count")),
            "unchanged_count": parse_official_number(row.get("持平") or row.get("unchanged_count")),
            "decline_count": parse_official_number(row.get("下跌") or row.get("decline_count")),
        })
    return output


def fetch_official_market_summary_frames(lookback_days: int) -> dict[str, pd.DataFrame]:
    dates = recent_calendar_dates(lookback_days)
    frames = {
        "market_breadth_summary": pd.DataFrame(fetch_market_breadth_summary_rows()),
        "twse_margin_trading_summary": pd.DataFrame(fetch_twse_margin_summary_rows(dates)),
        "tpex_margin_trading_summary": pd.DataFrame(fetch_tpex_margin_summary_rows()),
    }
    return {
        name: frame
        for name, frame in frames.items()
        if not frame.empty
    }


def validate_official_market_summary_frames(
    frames: dict[str, pd.DataFrame],
    *,
    target_date: str | None = None,
) -> None:
    required = {
        "twse_margin_trading_summary": "LISTED",
        "tpex_margin_trading_summary": "OTC",
    }
    errors: list[str] = []
    for name, segment in required.items():
        frame = frames.get(name)
        if frame is None or frame.empty:
            errors.append(f"{name}=missing")
            continue
        normalized = normalize_context_frame(frame)
        if "market_segment" in normalized.columns:
            segments = {str(value).upper() for value in normalized["market_segment"].dropna().tolist()}
            if segment not in segments:
                errors.append(f"{name}=missing_segment:{segment}")
        if target_date and "date" in normalized.columns:
            dates = set(pd.to_datetime(normalized["date"], errors="coerce").dt.strftime("%Y-%m-%d").dropna().tolist())
            if target_date not in dates:
                sample = ",".join(sorted(dates)[-3:]) or "none"
                errors.append(f"{name}=missing_target_date:{target_date};dates={sample}")
    if errors:
        raise RuntimeError("official_market_summary_missing: " + "; ".join(errors))


def upload_dir_to_gcs(local_dir: Path, *, bucket_name: str, prefix: str,
                      uploaded_files: dict | None = None) -> dict[str, Any]:
    from google.cloud import storage
    from tools.finlab_gcs_upload import upload_capture
    return upload_capture(local_dir, bucket=storage.Client().bucket(bucket_name), prefix=prefix,
                          uploaded_files=uploaded_files if uploaded_files is not None else {})


def d1_counts(start: str, keys: Iterable[str] | None = None) -> dict[str, int] | None:
    """StockVision row counts for the diff report; None when D1 is not observable."""
    selected = None if keys is None else set(keys)
    if selected is not None and not selected:
        return {}
    if d1_unavailable("d1_counts"):
        return None
    queries = {
        "daily_price": "SELECT COUNT(*) AS n FROM stock_prices WHERE date >= ?",
        "chip_diversity": "SELECT COUNT(*) AS n FROM chip_data WHERE date >= ?",
        "revenue": "SELECT COUNT(*) AS n FROM monthly_revenue WHERE date >= ?",
        # The daily_price / chip_diversity counterparts: listed FinLab rows only (emerging finlab.rotc_price, paper
        # benchmark and the Worker margin fallback share these tables). Prod 11/27: SEARCH, 2,416 and 2,408 rows.
        "canonical_market_daily": "SELECT COUNT(*) AS n FROM canonical_market_daily WHERE date >= ? AND source = 'finlab.price'",
        "canonical_chip_daily": ("SELECT COUNT(*) AS n FROM canonical_chip_daily WHERE date >= ? "
                                 "AND market_segment = 'LISTED_OTC' AND source LIKE 'finlab.%'"),
        "canonical_institutional_amount_daily": "SELECT COUNT(*) AS n FROM canonical_institutional_amount_daily WHERE date >= ?",
        "canonical_market_index_daily": "SELECT COUNT(*) AS n FROM canonical_market_index_daily WHERE date >= ?",
        # Q-9 (Card #631 PR-1 MK-6a): clamp missing-data count window to market_retention_releases_v1
        # released-date floor in-SQL (single covering-index query) so dates drained by market_short_hot_v1
        # are not miscounted as missing.
        "canonical_futures_daily": (
            "SELECT COUNT(*) AS n FROM canonical_futures_daily "
            "WHERE date >= MAX(?, COALESCE((SELECT substr(MAX(artifact_id), -10) "
            "FROM market_retention_releases_v1 WHERE dataset_id = 'canonical_futures_daily:released_floor'), ''))"
        ),
        "canonical_market_summary_daily": "SELECT COUNT(*) AS n FROM canonical_market_summary_daily WHERE date >= ?",
        "canonical_regime_context_daily": (
            "SELECT COUNT(*) AS n FROM canonical_regime_context_daily "
            "WHERE date >= MAX(?, COALESCE((SELECT MIN(floor_date) FROM ("
            "SELECT substr(MAX(artifact_id), -10) AS floor_date FROM market_retention_releases_v1 "
            "WHERE dataset_id IN ('canonical_regime_context_daily:released_floor',"
            "'canonical_regime_context_tw_business_indicators:released_floor') "
            "GROUP BY dataset_id)), ''))"
        ),
        "canonical_revenue_monthly": "SELECT COUNT(*) AS n FROM canonical_revenue_monthly WHERE revenue_month >= ?",
        "canonical_broker_flow_daily": "SELECT COUNT(*) AS n FROM canonical_broker_flow_daily WHERE date >= ?",
        "canonical_broker_rank_daily": (
            "SELECT COUNT(*) AS n FROM canonical_broker_rank_daily "
            "WHERE date >= MAX(?, COALESCE((SELECT substr(MAX(artifact_id), -10) "
            "FROM market_retention_releases_v1 WHERE dataset_id = 'canonical_broker_rank_daily:released_floor'), ''))"
        ),
    }
    counts: dict[str, int] = {}
    for key, sql in queries.items():
        if selected is not None and key not in selected:
            continue
        try:
            rows = market_d1_query(sql, [start])
            counts[key] = int((rows[0] if rows else {}).get("n") or 0)
        except Exception as exc:
            # An unread count is unobserved, not zero: a zero reads as every FinLab row missing.
            print(f"[finlab-backfill] d1_counts {key} unread {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
    return counts


# lane -> (combine, StockVision count keys). daily_price and chip_diversity compare against the canonical
# tables this run writes; stock_prices / chip_data are written later by the Worker (11/27: chip_data
# 23:13 UTC, after the run's 23:07 canonical apply).
STOCKVISION_COUNT_KEYS_BY_LANE: dict[str, tuple[Any, tuple[str, ...]]] = {
    "daily_price": (min, ("canonical_market_daily",)),
    "emerging_price_diversity": (min, ("daily_price",)),
    "global_context": (min, ("daily_price",)),
    "chip_diversity": (min, ("canonical_chip_daily",)),
    "emerging_chip_diversity": (min, ("chip_diversity",)),
    "broker_flow_diversity": (min, ("canonical_broker_flow_daily", "canonical_broker_rank_daily")),
    "institutional_amount_summary": (min, ("canonical_institutional_amount_daily",)),
    "regime_context": (max, ("canonical_market_index_daily", "canonical_futures_daily",
                             "canonical_market_summary_daily", "canonical_regime_context_daily")),
    "revenue": (min, ("revenue",)),
    "emerging_revenue_diversity": (min, ("revenue",)),
}


def stockvision_count_keys_for_lanes(lanes: Iterable[str]) -> set[str]:
    """Union of STOCKVISION_COUNT_KEYS_BY_LANE keys needed by the given lanes."""
    keys: set[str] = set()
    for lane in lanes:
        _, lane_keys = STOCKVISION_COUNT_KEYS_BY_LANE.get(str(lane), (None, ()))
        keys.update(lane_keys)
    return keys


def stockvision_count_for_lane(counts: dict[str, int], lane: str) -> int | None:
    """None when the lane has no StockVision counterpart (trading_restrictions, fundamental_factor_diversity)
    or one of its counts was not read: unobserved, never a fake zero."""
    combine, keys = STOCKVISION_COUNT_KEYS_BY_LANE.get(lane, (None, ()))
    values = [counts.get(key) for key in keys]
    if not values or any(value is None for value in values):
        return None
    return int(combine(values))


def aggregate_diff_summary(finlab_rows: int, stockvision_rows: int | None, schema_fields: Iterable[str]) -> dict[str, Any]:
    observed = stockvision_rows is not None
    return {
        "finlab_rows": finlab_rows,
        "stockvision_rows": stockvision_rows,
        "stockvision_observed": observed,
        "matched": min(finlab_rows, stockvision_rows) if observed else None,
        "missing_in_stockvision": max(finlab_rows - stockvision_rows, 0) if observed else None,
        "missing_in_finlab": max(stockvision_rows - finlab_rows, 0) if observed else None,
        "value_conflicts": 0,
        "schema_extra_fields": list(schema_fields),
    }


def refresh_stockvision_diff_counts(manifest: dict[str, Any], *, start: str) -> None:
    """Recount the StockVision side after this run's canonical D1 apply. Counted before it, every row the
    run was about to write read as missing (11/27 run: diff 22:55 UTC, canonical rows 23:07-23:08)."""
    diff_reports = manifest.get("diff_reports") or []
    counts = d1_counts(start, keys=stockvision_count_keys_for_lanes(str(diff["dataset_lane"]) for diff in diff_reports))
    if counts is None:
        return
    for diff in diff_reports:
        summary = diff["summary"]
        diff["summary"] = {**summary, **aggregate_diff_summary(
            int(summary.get("finlab_rows") or 0),
            stockvision_count_for_lane(counts, str(diff["dataset_lane"])),
            summary.get("schema_extra_fields") or [],
        )}
        diff["stockvision_counted_after_apply"] = True
    missing = [int(diff["summary"]["missing_in_stockvision"] or 0) for diff in diff_reports]
    manifest["summary"]["gap_fill_rows"] = sum(1 for value in missing if value > 0)
    manifest["summary"]["missing_in_stockvision"] = sum(missing)


def table_rows(df: pd.DataFrame) -> list[dict[str, Any]]:
    data = pd.DataFrame(df).copy()
    for col in data.columns:
        if pd.api.types.is_datetime64_any_dtype(data[col]):
            data[col] = data[col].astype(str)
        elif str(data[col].dtype) == "category":
            data[col] = data[col].astype(str)
    return data.to_dict(orient="records")


def _row_value(row: dict[str, Any], names: list[str]) -> Any:
    lowered = {str(k).strip().lower(): v for k, v in row.items()}
    for name in names:
        key = name.strip().lower()
        if key in lowered and pd.notna(lowered[key]):
            return lowered[key]
    return None


def _clean_symbol(value: Any, row: dict[str, Any] | None = None) -> str:
    """Read an explicit security-code field; never infer identity from prose."""
    candidates = [value]
    if row:
        candidates.extend(row.get(key) for key in
                          ("stock_id", "symbol", "code", "股票代號", "證券代號", "公司代號"))
    symbols = set()
    for candidate in candidates:
        if candidate is None:
            continue
        text = str(candidate).strip()
        # Keep leading zeroes and letter suffixes. Date strings, float IDs,
        # lists, URLs and embedded numeric fragments are not stock identities.
        match = re.fullmatch(r"(\d{4,6}(?:[A-Z][A-Z0-9]?)?)(?:[ \t]+[^\d].*)?", text)
        if match and len(match.group(1)) <= 6:
            symbols.add(match.group(1))
    return next(iter(symbols)) if len(symbols) == 1 else ""


def _clean_date(value: Any, fallback: str) -> str:
    parsed = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return fallback
    return str(parsed.date())


def _add_days(value: str, days: int) -> str:
    parsed = datetime.fromisoformat(value)
    return (parsed + timedelta(days=days)).date().isoformat()


def _source_url(value: Any, fallback: str) -> str:
    text = str(value or "").strip()
    if text.startswith("http://") or text.startswith("https://"):
        return text
    return fallback


def _first_existing_column(frame: pd.DataFrame, candidates: tuple[str, ...]) -> str | None:
    columns = [str(col) for col in frame.columns]
    lowered = {col.lower(): col for col in columns}
    for candidate in candidates:
        direct = lowered.get(candidate.lower())
        if direct:
            return direct
    for col in columns:
        text = col.lower()
        if any(candidate.lower() in text for candidate in candidates):
            return col
    return None


def build_broker_rank_daily(
    broker_daily: pd.DataFrame,
    *,
    market_segment: str,
    source: str,
) -> pd.DataFrame:
    columns = [
        "date",
        "stock_id",
        "market_segment",
        "rank_side",
        "rank_no",
        "broker_code",
        "broker_name",
        "buy_lots",
        "sell_lots",
        "net_lots",
        "source",
    ]
    if broker_daily.empty:
        return pd.DataFrame(columns=columns)
    buy, sell = _broker_rank_sides(broker_daily)
    return _finish_broker_rank([buy], [sell], market_segment=market_segment, source=source)


def _broker_rank_sides(broker_daily: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    base = broker_daily.copy()
    base["broker_code"] = base["broker_code"].astype(str).str.strip()
    base["broker_name"] = None

    buy = base[base["broker_net"] > 0].sort_values(
        ["date", "stock_id", "broker_net"],
        ascending=[True, True, False],
    ).groupby(["date", "stock_id"], observed=True).head(3).copy()
    buy["rank_side"] = "buy"
    buy["rank_no"] = buy.groupby(["date", "stock_id"], observed=True).cumcount() + 1

    sell = base[base["broker_net"] < 0].sort_values(
        ["date", "stock_id", "broker_net"],
        ascending=[True, True, True],
    ).groupby(["date", "stock_id"], observed=True).head(3).copy()
    sell["rank_side"] = "sell"
    sell["rank_no"] = sell.groupby(["date", "stock_id"], observed=True).cumcount() + 1
    return buy, sell


def _finish_broker_rank(buys: list[pd.DataFrame], sells: list[pd.DataFrame], *, market_segment: str, source: str) -> pd.DataFrame:
    columns = ["date", "stock_id", "market_segment", "rank_side", "rank_no", "broker_code",
               "broker_name", "buy_lots", "sell_lots", "net_lots", "source"]
    # Date-ordered window pieces concatenate to the same rows as one global pass.
    ranked = pd.concat([*buys, *sells], ignore_index=True)
    buys.clear(), sells.clear()  # release window pieces before the column copy below
    if ranked.empty:
        return pd.DataFrame(columns=columns)
    ranked["market_segment"] = market_segment
    ranked["source"] = source
    ranked.rename(columns={
        "broker_buy_shares": "buy_lots",
        "broker_sell_shares": "sell_lots",
        "broker_net": "net_lots",
    }, inplace=True)
    return ranked[columns]


def broker_source_observation(frame: pd.DataFrame, target_date: str) -> dict[str, Any]:
    """Retain pre-filter availability; an empty target slice is not a schema pass."""
    date_col = _first_existing_column(frame, ("date", "日期", "trade_date"))
    required = [date_col,
        _first_existing_column(frame, ("stock_id", "symbol", "股票代號", "證券代號")),
        _first_existing_column(frame, ("buy_shares", "buy_volume", "buy_qty", "buy", "買進股數", "買進張數")),
        _first_existing_column(frame, ("sell_shares", "sell_volume", "sell_qty", "sell", "賣出股數", "賣出張數"))]
    dates = pd.to_datetime(frame[date_col], errors="coerce") if date_col else pd.Series(dtype="datetime64[ns]")
    return {"schema_version": "finlab-broker-source-observation-v1", "raw_rows": len(frame),
        "required_columns_valid": all(required), "valid_date_rows": int(dates.notna().sum()),
        "raw_min_date": str(dates.min().date()) if dates.notna().any() else None,
        "raw_max_date": str(dates.max().date()) if dates.notna().any() else None,
        "target_date": target_date, "target_rows": int((dates == pd.Timestamp(target_date)).sum())}


def normalize_broker_transactions_daily(frame: pd.DataFrame, start: str) -> pd.DataFrame:
    """Normalize FinLab broker_transactions into daily symbol broker-flow evidence."""
    if frame.empty:
        return pd.DataFrame()
    date_col = _first_existing_column(frame, ("date", "日期", "trade_date"))
    stock_col = _first_existing_column(frame, ("stock_id", "symbol", "股票代號", "證券代號"))
    broker_col = _first_existing_column(frame, ("broker", "broker_code", "securities_broker", "分點", "券商", "證券商"))
    buy_col = _first_existing_column(frame, ("buy_shares", "buy_volume", "buy_qty", "buy", "買進股數", "買進張數"))
    sell_col = _first_existing_column(frame, ("sell_shares", "sell_volume", "sell_qty", "sell", "賣出股數", "賣出張數"))
    if not date_col or not stock_col or not buy_col or not sell_col:
        missing = {
            "date": not bool(date_col),
            "stock_id": not bool(stock_col),
            "buy_shares": not bool(buy_col),
            "sell_shares": not bool(sell_col),
        }
        print(f"[finlab-backfill] broker_transactions schema unsupported missing={missing} columns={list(frame.columns)[:12]}", flush=True)
        return pd.DataFrame()

    columns = (date_col, stock_col, broker_col, buy_col, sell_col)
    if not frame.columns.is_unique:
        return _broker_pandas_fallback("duplicate_columns", frame, start, columns)
    # Groups never span dates, so 7-day windows give the same rows as one pass
    # while only one window is copied; the vendor archive itself is never copied.
    parsed = pd.to_datetime(frame[date_col], errors="coerce")
    if not pd.api.types.is_datetime64_dtype(parsed.dtype):  # pyarrow or tz-aware dates
        return _broker_pandas_fallback("date_dtype", frame, start, columns)
    first = pd.Timestamp(start)
    if not (parsed >= first).any():
        return pd.DataFrame()
    values = parsed.to_numpy()
    keys = [key for key in _SYMBOL_ROW_KEYS if key in frame.columns]
    window_columns = list(dict.fromkeys([date_col, stock_col, *([broker_col] if broker_col else []), buy_col, sell_col, *keys]))
    positions = [frame.columns.get_loc(column) for column in window_columns]
    pieces, buys, sells = [], [], []
    lower, last = first, parsed.max()
    while lower <= last:
        upper = lower + pd.Timedelta(days=7)
        rows = np.flatnonzero((values >= lower.to_datetime64()) & (values < upper.to_datetime64()))
        lower = upper
        if not len(rows):
            continue
        # take() rows first: iloc[rows, cols] copies the chosen columns in full first.
        out = frame.take(rows).iloc[:, positions].copy()
        out["date"] = values[rows]
        piece = _normalize_broker_window(out, stock_col=stock_col, broker_col=broker_col,
                                         buy_col=buy_col, sell_col=sell_col, keys=keys)
        if piece is not None:
            pieces.append(piece[0]);buys.append(piece[1]);sells.append(piece[2])
    if not pieces:
        return pd.DataFrame()
    grouped = pd.concat(pieces, ignore_index=True)
    pieces.clear()
    grouped.attrs["broker_rank_daily"] = _finish_broker_rank(
        buys, sells, market_segment="LISTED_OTC", source="finlab.broker_transactions")
    return grouped


_SYMBOL_ROW_KEYS = ("stock_id", "symbol", "code", "股票代號", "證券代號", "公司代號")


def _clean_symbol_column(out: pd.DataFrame, stock_col: str, keys: list[str]) -> list[str]:
    """_clean_symbol(row[stock_col], row) memoized on the identity fields it reads."""
    memo: dict[tuple, str] = {}
    result = []
    for item in zip(out[stock_col].tolist(), *(out[key].tolist() for key in keys)):
        try:
            symbol = memo[item]
        except KeyError:
            symbol = memo[item] = _clean_symbol(item[0], dict(zip(keys, item[1:])))
        except TypeError:
            symbol = _clean_symbol(item[0], dict(zip(keys, item[1:])))
        result.append(symbol)
    return result


def _normalize_broker_window(out: pd.DataFrame, *, stock_col: str, broker_col: str | None,
                             buy_col: str, sell_col: str, keys: list[str]):
    out["stock_id"] = _clean_symbol_column(out, stock_col, keys)
    out["broker_code"] = out[broker_col].astype(str).str.strip() if broker_col else "unknown"
    out["buy_shares_raw"] = pd.to_numeric(out[buy_col], errors="coerce").fillna(0)
    out["sell_shares_raw"] = pd.to_numeric(out[sell_col], errors="coerce").fillna(0)
    out["broker_net"] = out["buy_shares_raw"] - out["sell_shares_raw"]
    out = out[(out["stock_id"] != "") & out["date"].notna()]
    if out.empty:
        return None

    broker_daily = out.groupby(["date", "stock_id", "broker_code"], observed=True).agg(
        broker_buy_shares=("buy_shares_raw", "sum"),
        broker_sell_shares=("sell_shares_raw", "sum"),
        broker_net=("broker_net", "sum"),
    ).reset_index()
    broker_daily["abs_broker_net"] = broker_daily["broker_net"].abs()
    dominant = (
        broker_daily.sort_values(["date", "stock_id", "abs_broker_net"], ascending=[True, True, False])
        .groupby(["date", "stock_id"], observed=True)
        .head(1)[["date", "stock_id", "broker_code", "broker_net", "abs_broker_net"]]
        .rename(columns={
            "broker_code": "dominant_broker_code",
            "broker_net": "dominant_net_shares",
            "abs_broker_net": "dominant_abs_net_shares",
        })
    )
    pressure = broker_daily.groupby(["date", "stock_id"], observed=True).agg(
        gross_imbalance_shares=("abs_broker_net", "sum"),
        directional_broker_count=("abs_broker_net", lambda values: int((values > 0).sum())),
    ).reset_index()
    grouped = out.groupby(["date", "stock_id"], observed=True).agg(
        buy_shares=("buy_shares_raw", "sum"),
        sell_shares=("sell_shares_raw", "sum"),
        broker_count=("broker_code", "nunique"),
    ).reset_index()
    grouped = grouped.merge(dominant, on=["date", "stock_id"], how="left").merge(pressure, on=["date", "stock_id"], how="left")
    grouped["buy_sell_net"] = grouped["dominant_net_shares"].fillna(0)
    grouped["source"] = "finlab.broker_transactions"
    grouped["market_segment"] = "LISTED_OTC"
    return (grouped, *_broker_rank_sides(broker_daily))


def _broker_pandas_fallback(reason: str, frame: pd.DataFrame, start: str, columns: tuple) -> pd.DataFrame:
    print(f"[finlab-backfill] broker normalize path=pandas reason={reason}", flush=True)
    return _normalize_broker_transactions_daily_pandas(frame, start, *columns)


def _finish_broker_daily(grouped: pd.DataFrame, broker_daily: pd.DataFrame) -> pd.DataFrame:
    grouped["buy_sell_net"] = grouped["dominant_net_shares"].fillna(0)
    grouped["source"] = "finlab.broker_transactions"
    grouped["market_segment"] = "LISTED_OTC"
    grouped.attrs["broker_rank_daily"] = build_broker_rank_daily(
        broker_daily,
        market_segment="LISTED_OTC",
        source="finlab.broker_transactions",
    )
    return grouped


def _normalize_broker_transactions_daily_pandas(
    frame: pd.DataFrame,
    start: str,
    date_col: str,
    stock_col: str,
    broker_col: str | None,
    buy_col: str,
    sell_col: str,
) -> pd.DataFrame:
    """Reference pandas path for inputs outside the windowed path (pyarrow or
    tz-aware dates, duplicate column labels)."""
    out = frame.copy()
    out["date"] = pd.to_datetime(out[date_col], errors="coerce")
    out = out[out["date"] >= pd.Timestamp(start)]
    out["stock_id"] = [
        _clean_symbol(row.get(stock_col), row)
        for row in out.to_dict(orient="records")
    ]
    out["broker_code"] = out[broker_col].astype(str).str.strip() if broker_col else "unknown"
    out["buy_shares_raw"] = pd.to_numeric(out[buy_col], errors="coerce").fillna(0)
    out["sell_shares_raw"] = pd.to_numeric(out[sell_col], errors="coerce").fillna(0)
    out["broker_net"] = out["buy_shares_raw"] - out["sell_shares_raw"]
    out = out[(out["stock_id"] != "") & out["date"].notna()]
    if out.empty:
        return pd.DataFrame()

    broker_daily = out.groupby(["date", "stock_id", "broker_code"], observed=True).agg(
        broker_buy_shares=("buy_shares_raw", "sum"),
        broker_sell_shares=("sell_shares_raw", "sum"),
        broker_net=("broker_net", "sum"),
    ).reset_index()
    broker_daily["abs_broker_net"] = broker_daily["broker_net"].abs()
    dominant = (
        broker_daily.sort_values(["date", "stock_id", "abs_broker_net"], ascending=[True, True, False])
        .groupby(["date", "stock_id"], observed=True)
        .head(1)[["date", "stock_id", "broker_code", "broker_net", "abs_broker_net"]]
        .rename(columns={
            "broker_code": "dominant_broker_code",
            "broker_net": "dominant_net_shares",
            "abs_broker_net": "dominant_abs_net_shares",
        })
    )
    pressure = broker_daily.groupby(["date", "stock_id"], observed=True).agg(
        gross_imbalance_shares=("abs_broker_net", "sum"),
        directional_broker_count=("abs_broker_net", lambda values: int((values > 0).sum())),
    ).reset_index()
    grouped = out.groupby(["date", "stock_id"], observed=True).agg(
        buy_shares=("buy_shares_raw", "sum"),
        sell_shares=("sell_shares_raw", "sum"),
        broker_count=("broker_code", "nunique"),
    ).reset_index()
    grouped = grouped.merge(dominant, on=["date", "stock_id"], how="left").merge(pressure, on=["date", "stock_id"], how="left")
    return _finish_broker_daily(grouped, broker_daily)


def write_source_session_calendar(source_close: pd.DataFrame, *, run_dir: Path, years: int, end_date: str | None) -> Path:
    import polars as pl
    from services.finlab_canonical_materializer import source_session_counts

    source = filter_date_range(source_close, start_date=start_date_for_years(years), end_date=end_date)
    calendar = source_session_counts(pl.from_pandas(source.reset_index()))
    if calendar.is_empty():
        raise ValueError("finlab_source_calendar_source_empty")
    path = run_dir / "raw" / "source_calendar" / "sessions.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    calendar.write_parquet(path, compression="zstd")
    return path


def materialize_specs(
    *,
    years: int,
    run_dir: Path,
    lanes: list[str] | None = None,
    source_start_date: str | None = None,
    count_stockvision: bool = True,
    source_end_date: str | None = None,
    training_capture_start_date: str | None = None,
    daily_refresh: bool = False,
    daily_history: dict | None = None,
    require_official_market_summary: bool = False,
    generated_at: str | None = None,
    key_scope: dict[str, set[str]] | None = None,
    reuse_successful_artifacts: bool = False,
    gcs_bucket: str | None = None,
    gcs_prefix: str | None = None,
    sealed_raw_root: str | Path | None = None,
    sealed_raw_receipt_sha256: str | None = None,
    financial_lifecycle_manifest: str | Path | None = None,
    financial_lifecycle_sha256: str | None = None,
    monthly_contract_manifest: str | Path | None = None,
    monthly_contract_sha256: str | None = None,
    price_venue_scope_manifest: str | Path | None = None,
    price_venue_scope_sha256: str | None = None,
    chip_pit_window_errors: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    start = source_start_date or start_date_for_years(years)
    chip_pit_daily = daily_refresh and chip_pit_daily_enabled()
    chip_pit_errors = chip_pit_window_errors if chip_pit_window_errors is not None else []
    if bool(price_venue_scope_manifest) != bool(price_venue_scope_sha256):
        raise ValueError("price_venue_scope_pair_required")
    if price_venue_scope_manifest and (reuse_successful_artifacts or not sealed_raw_root):
        raise ValueError("price_venue_scope_requires_new_sealed_materialization")
    if training_capture_start_date is not None:
        try:
            parsed = datetime.strptime(training_capture_start_date, "%Y-%m-%d")
            if parsed.strftime("%Y-%m-%d") != training_capture_start_date or training_capture_start_date > start:
                raise ValueError("training_capture_start_after_materialization_start")
        except (TypeError, ValueError) as exc:
            raise ValueError("training_capture_start_invalid") from exc
    dataset_summaries: list[dict[str, Any]] = []
    diff_reports: list[dict[str, Any]] = []
    source_key_reports: list[dict[str, Any]] = []
    source_key_blockers: list[dict[str, Any]] = []
    generated_at = generated_at or utc_now()
    target_date = source_end_date or generated_at[:10]
    key_scope = key_scope or {}

    requested_lanes = {str(lane).strip() for lane in lanes or [] if str(lane).strip()}
    if key_scope:
        requested_lanes.update(key_scope)
    all_lanes = {spec.lane for spec in CORE_SPECS}
    unknown_lanes = sorted(requested_lanes - all_lanes)
    if unknown_lanes:
        raise ValueError(f"unknown FinLab lanes: {','.join(unknown_lanes)}")

    specs = [spec for spec in CORE_SPECS if not requested_lanes or spec.lane in requested_lanes]
    if os.environ.get("INCLUDE_FINLAB_CNYES_NEWS", "0").lower() in {"1", "true", "yes"}:
        specs.extend(OPTIONAL_NEWS_SPECS)

    financial_keys = {key for spec in specs for key in spec_keys_for_scope(spec, key_scope).values()
                      if key.startswith(PIT_DEADLINE_NAMESPACES)}
    # Old aligned artifacts do not preserve the native quarter/disclosure proof.
    if financial_keys and reuse_successful_artifacts:
        raise ValueError("financial_publication_artifact_reuse_unverified")
    monthly_keys = {key for spec in specs for key in spec_keys_for_scope(spec, key_scope).values()
                    if key.startswith("monthly_revenue:")}
    if monthly_contract_manifest or monthly_contract_sha256:
        if not (monthly_contract_manifest and monthly_contract_sha256 and sealed_raw_root and monthly_keys and source_end_date):
            raise ValueError("monthly_contract_requires_sealed_source_and_explicit_end")
    sealed_source = None
    if bool(sealed_raw_root) != bool(sealed_raw_receipt_sha256):
        raise ValueError("sealed_root_and_receipt_sha_required_together")
    if sealed_raw_root:
        if not requested_lanes or reuse_successful_artifacts:
            raise ValueError("sealed_source_requires_explicit_scope_no_reuse")
        if (run_dir / "raw").exists() or (run_dir / "sealed-raw-source.json").exists():
            raise ValueError("sealed_source_requires_fresh_output")
        selected = [spec for spec in specs if not key_scope or spec.lane in key_scope]
        if any(key_scope.get(spec.lane, set()) - set(spec.keys) for spec in selected):
            raise ValueError("sealed_source_unknown_scoped_field")
        if any(spec.kind != "wide_fields" for spec in selected):
            raise ValueError("sealed_source_cannot_mix_other_source_kinds")
        requested = {key for spec in selected for key in spec_keys_for_scope(spec, key_scope).values()}
        for spec in selected:
            if spec.lane == "daily_price":
                requested.add(spec.keys["close"])
        from services.finlab_sealed_raw import SealedDailySource, SealedFinancialSource
        if monthly_keys:
            if not (monthly_contract_manifest and monthly_contract_sha256 and source_end_date):
                raise ValueError("sealed_monthly_requires_explicit_contract_and_end")
            from services.monthly_availability import SealedMonthlySource
            sealed_source = SealedMonthlySource(sealed_raw_root, sealed_raw_receipt_sha256, requested,
                contract_path=monthly_contract_manifest, contract_sha=monthly_contract_sha256,
                start_date=start, end_date=source_end_date)
        else:
            source_class = SealedFinancialSource if financial_keys else SealedDailySource
            sealed_source = source_class(sealed_raw_root, sealed_raw_receipt_sha256, requested)
        data = sealed_source
    else:
        from finlab import data, login
        login_finlab_sdk(login)
    lifecycle = None
    if financial_lifecycle_manifest or financial_lifecycle_sha256:
        if not (financial_lifecycle_manifest and financial_lifecycle_sha256 and sealed_source is not None and financial_keys and source_end_date):
            raise ValueError('financial_lifecycle_requires_pinned_financial_source_and_window')
        from services.financial_lifecycle import verify_financial_lifecycle
        lifecycle = verify_financial_lifecycle(financial_lifecycle_manifest, financial_lifecycle_sha256,
            sealed_source, start_date=start, end_date=source_end_date)
        sealed_source.binding['financial_lifecycle'] = lifecycle
    # Preflight every requested financial field before D1 reads or any batch output.
    # Preserve the deadline lower bound and resolve later vendor disclosure before output.
    financial_frames = {}
    if financial_keys:
        date_owners = (data.get("etl:financial_statements_disclosure_dates"),
                       data.get("etl:financial_statements_deadline"))
        financial_prices = data.get("price:收盤價")
        financial_sessions = financial_prices.index
        financial_native = {}
        for key in sorted(financial_keys):
            financial_native[key] = data.get(key)
            selected_native = financial_native[key]
            scope_proof = None
            if sealed_source is not None:
                from services.financial_scope import scope_financial_history
                selected_native, scope_proof = scope_financial_history(
                    selected_native, date_owners, financial_sessions,
                    symbols=sealed_source.roster, start_date=start, lifecycle=lifecycle)
            elif training_capture_start_date is not None:
                # Live training capture: gate the requested window, not 2013+ delisted history.
                from services.financial_scope import live_price_universe_symbols, scope_financial_history
                symbols, roster_proof = live_price_universe_symbols(
                    selected_native, financial_prices,
                    start_date=training_capture_start_date, end_date=target_date)
                selected_native, scope_proof = scope_financial_history(
                    selected_native, date_owners, financial_sessions, symbols=symbols,
                    start_date=training_capture_start_date, omit_deadline_absent_from_start=True)
                scope_proof["live_roster"] = roster_proof
                if scope_proof["remaining_unresolved_cells"]:
                    raise ValueError("financial_request_unresolved_cells:%s:%d:%s" % (
                        key, scope_proof["remaining_unresolved_cells"],
                        json.dumps(scope_proof["remaining_unresolved_sample"][:5], ensure_ascii=False)))
            financial_frames[key] = normalize_finlab_wide_field(
                selected_native, api_key_name=key, date_owners=date_owners, sessions=financial_sessions)
            if scope_proof is not None:
                financial_frames[key].attrs["financial_availability_proof"]["request_scope"] = scope_proof
    # A D1-writing run counts after its canonical apply instead (refresh_stockvision_diff_counts).
    counts = d1_counts(start, keys=stockvision_count_keys_for_lanes(spec.lane for spec in specs)) if count_stockvision else None
    if financial_keys:
        owner_root = run_dir / "raw" / "financial_availability"
        bindings = {}
        for name, owner in zip(("disclosure", "deadline"), date_owners):
            path = owner_root / (name + ".parquet")
            write_parquet(path, owner)
            bindings[name] = {"path": str(path.relative_to(run_dir)), "sha256": file_sha256(path)}
        path = owner_root / "sessions.parquet"
        write_parquet(path, pd.DataFrame(index=financial_sessions))
        bindings["sessions"] = {"path": str(path.relative_to(run_dir)), "sha256": file_sha256(path)}
        stems = {key: hashlib.sha256(key.encode("utf8")).hexdigest()[:16] for key in financial_frames}
        if len(set(stems.values())) != len(stems):
            raise ValueError("financial_availability_filename_collision")
        for key, frame in financial_frames.items():
            stem = stems[key]
            native_path = owner_root / (stem + "-native.parquet")
            events_path = owner_root / (stem + "-events.parquet")
            write_parquet(native_path, financial_native[key])
            frame.attrs["financial_availability_events"].write_parquet(events_path)
            proof = {**frame.attrs["financial_availability_proof"], "date_owners": bindings,
                     "dataset_sha256": hashlib.sha256(key.encode("utf8")).hexdigest(),
                     "native_sha256": file_sha256(native_path), "events_sha256": file_sha256(events_path),
                     "native_path": str(native_path.relative_to(run_dir)), "events_path": str(events_path.relative_to(run_dir))}
            frame.attrs = {"financial_availability_proof": proof}
            write_json(owner_root / (stem + ".json"), {"dataset": key, **proof})
    if sealed_source is not None and monthly_keys:
        owner_root = run_dir / "raw" / "monthly_availability"
        owner_root.mkdir(parents=True, exist_ok=True)
        for key in sorted(monthly_keys):
            stem = hashlib.sha256(key.encode("utf8")).hexdigest()[:16]
            native_path = owner_root / (stem + "-native.parquet")
            events_path = owner_root / (stem + "-events.parquet")
            sealed_source.monthly_native[key].write_parquet(native_path)
            sealed_source.monthly_events[key].write_parquet(events_path)
            write_json(owner_root / (stem + ".json"), {
                **sealed_source.monthly_proofs[key], "dataset": key,
                "native_sha256": file_sha256(native_path), "events_sha256": file_sha256(events_path),
                "native_path": str(native_path.relative_to(run_dir)),
                "events_path": str(events_path.relative_to(run_dir)),
                "contract": sealed_source.binding["monthly_contract"]})
    if sealed_source is not None:
        write_json(run_dir / "sealed-raw-source.json", sealed_source.binding)

    from tools.finlab_capture_guard import check_deadline
    for spec in specs:
        t0 = time.time()
        print(f"[finlab-backfill] start lane={spec.lane} kind={spec.kind}", file=sys.stderr, flush=True)
        lane_dir = run_dir / "raw" / spec.lane
        spec_keys = spec_keys_for_scope(spec, key_scope)
        if key_scope and spec.lane not in key_scope:
            continue
        check_deadline("lane:" + spec.lane)
        special_scoped_fields = key_scope.get(spec.lane, set()) - set(spec.keys)
        supports_special_scoped_fields = spec.lane == "regime_context" and bool(
            special_scoped_fields & {"official_twse_index", "official_tpex_index"}
        )
        if key_scope and spec.kind not in {"official_market_summary"} and not spec_keys and not supports_special_scoped_fields:
            continue
        artifacts: list[dict[str, Any]] = []
        finlab_rows = 0
        # wide_fields finlab_rows is dates x every column (symbols without a value included: 11/27 close has
        # 2,804 columns, 2,365 with a close). The diff compares the stock-days that have a value.
        finlab_stock_days: int | None = None
        latest = None
        schema_fields: list[str] = []

        if spec.kind == "wide_fields":
            field_frames: dict[str, pd.DataFrame] = {}
            unsliced_frames: dict[str, pd.DataFrame] = {}
            reused_fields: set[str] = set()
            chip_pit_fields = chip_pit_lane_fields_soft(spec.lane, chip_pit_errors) if chip_pit_daily else ()
            if spec.lane == "daily_price":
                # Daily raw prices are clipped to one date. Keep source-calendar
                # facts from the full FinLab window so a failed prior date is
                # still observed by the next successful native run.
                calendar_path = run_dir / "raw" / "source_calendar" / "sessions.parquet"
                if not calendar_path.exists():
                    source_close = normalize_finlab_wide_field(data.get(spec.keys["close"]), api_key_name=spec.keys["close"])
                    write_source_session_calendar(source_close, run_dir=run_dir, years=years, end_date=source_end_date)
                    unsliced_frames["close"] = source_close
            if reuse_successful_artifacts and key_scope and spec.lane in key_scope:
                reused_artifacts, reused_reports = reuse_ready_field_artifacts(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    lane_dir=lane_dir,
                    requested_field_frames=field_frames,
                    all_keys=spec.keys,
                    run_dir=run_dir,
                    gcs_bucket=gcs_bucket,
                    gcs_prefix=gcs_prefix,
                )
                reused_fields = {str(artifact.get("field") or "") for artifact in reused_artifacts}
                artifacts.extend(reused_artifacts)
                source_key_reports.extend(reused_reports)
                for artifact in reused_artifacts:
                    field = str(artifact.get("field") or "")
                    frame = field_frames.get(field)
                    if frame is None:
                        continue
                    finlab_rows = max(finlab_rows, int(frame.notna().any(axis=1).sum() * frame.shape[1]))
                    finlab_stock_days = max(finlab_stock_days or 0, int(frame.notna().sum().sum()))
                    latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                    if field and field not in schema_fields:
                        schema_fields.append(field)
            rights, rights_error = None, None
            rights_receipt = RIGHTS_NOT_APPLIED_SEALED if sealed_source is not None else RIGHTS_NOT_APPLIED_OUT_OF_SCOPE
            if spec.lane == "daily_price" and sealed_source is None and set(RIGHTS_ADJUSTED_FIELDS) & set(spec_keys):
                # Never write vendor adj_* without the correction (a capture must not mix bases): a failed plan
                # withholds only the adj_* fields, each reported below, and the vintage is not sealed.
                try:
                    rights = daily_price_rights_hook(data, spec=spec, frames=unsliced_frames, end_date=source_end_date,
                                                     sealed=False)
                    rights_receipt = rights.receipt
                except Exception as exc:
                    if is_finlab_quota_error(exc):
                        raise
                    rights_error = exc
                    print(f"[finlab-backfill] rights_adjustment_unavailable lane={spec.lane} "
                          f"error={type(exc).__name__}:{exc}", file=sys.stderr, flush=True)
            for field, api_key_name in spec_keys.items():
                if field in field_frames:
                    continue
                path = lane_dir / f"{field}.parquet"
                try:
                    if rights_error is not None and field in RIGHTS_ADJUSTED_FIELDS:
                        raise RightsAdjustmentUnavailable(
                            f"rights_adjustment_unavailable: {type(rights_error).__name__}: {rights_error}") from rights_error
                    source_frame = unsliced_frames.get(field)
                    if source_frame is None:
                        if api_key_name in financial_frames:
                            source_frame = financial_frames[api_key_name]
                        else:
                            source_frame = normalize_finlab_wide_field(data.get(api_key_name), api_key_name=api_key_name)
                            if sealed_source is not None and api_key_name in monthly_keys:
                                source_frame.attrs["monthly_availability_proof"] = {
                                    **sealed_source.monthly_proofs[api_key_name],
                                    "contract": sealed_source.binding["monthly_contract"]}
                    if rights is not None and field in RIGHTS_ADJUSTED_FIELDS:
                        source_frame = rights.apply(source_frame)
                    if spec.lane == "daily_price" and field in {"adj_close", "adj_open", "open", "high", "low", "close", "volume", "value", "market_value"}:
                        unsliced_frames[field] = source_frame
                    if ((spec.lane == "chip_diversity" and field in {"foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net"})
                            or (spec.lane == "institutional_amount_summary" and field in INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_FIELDS)
                            or field in TRAINING_AUX_FIELDS.get(spec.lane, {})
                            or field in chip_pit_fields):
                        unsliced_frames[field] = source_frame
                    frame = filter_date_range(
                        source_frame,
                        start_date=start,
                        end_date=source_end_date,
                    )
                    normalized_stock_id_headers: list[str] = []
                    isolated_invalid_stock_id_headers: list[str] = []
                    if spec.lane in STOCK_ID_VALIDATED_WIDE_LANES:
                        frame, normalized_stock_id_headers, isolated_invalid_stock_id_headers = normalize_wide_stock_id_columns(
                            frame,
                            lane=spec.lane,
                            field=field,
                        )
                        if normalized_stock_id_headers:
                            print(
                                f"[finlab-backfill] WARNING normalized {len(normalized_stock_id_headers)} stock_id headers "
                                f"in lane={spec.lane} field={field} samples={normalized_stock_id_headers[:5]}",
                                file=sys.stderr,
                                flush=True,
                            )
                        if isolated_invalid_stock_id_headers:
                            print(
                                f"[finlab-backfill] WARNING isolated {len(isolated_invalid_stock_id_headers)} invalid stock_id headers "
                                f"in lane={spec.lane} field={field} samples={isolated_invalid_stock_id_headers[:5]}",
                                file=sys.stderr,
                                flush=True,
                            )
                except Exception as exc:
                    from services.finlab_canonical_materializer import CanonicalStockIdError

                    is_invalid_stock_id = isinstance(exc, CanonicalStockIdError)
                    status = "invalid_stock_id_format" if is_invalid_stock_id else source_key_status_for_exception(exc)
                    source_key_reports.append(source_key_report_row(
                        run_id=run_dir.name,
                        generated_at=generated_at,
                        target_date=target_date,
                        lane=spec.lane,
                        field=field,
                        api_key=api_key_name,
                        status=status,
                        error=exc,
                        metadata={
                            "kind": spec.kind,
                            **(
                                {
                                    "invalid_stock_id_count": exc.invalid_count,
                                    "invalid_stock_id_samples": exc.invalid_samples[:10],
                                }
                                if is_invalid_stock_id
                                else {}
                            ),
                        },
                    ))
                    if is_invalid_stock_id:
                        source_key_blockers.append({
                            "lane": spec.lane,
                            "field": field,
                            "api_key": api_key_name,
                            "kind": spec.kind,
                            "reason": getattr(exc, "reason", "invalid_stock_id_format"),
                            "error": str(exc),
                            "invalid_count": exc.invalid_count,
                            "non_empty_col_count": getattr(exc, "non_empty_col_count", 0),
                            "isolated_ratio": getattr(exc, "isolated_ratio", None),
                            "max_isolated_ratio": getattr(exc, "max_isolated_ratio", None),
                            "invalid_samples": exc.invalid_samples[:10],
                        })
                    if sealed_source is not None or status == "quota_blocked":
                        raise
                    continue
                field_frames[field] = frame
                finlab_rows = max(finlab_rows, int(frame.notna().any(axis=1).sum() * frame.shape[1]))
                finlab_stock_days = max(finlab_stock_days or 0, int(frame.notna().sum().sum()))
                latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                schema_fields.append(field)
                write_parquet(path, frame)
                rows = non_null_cells(frame)
                target_rows = _target_non_null_cells(frame, target_date)
                status = source_key_status(rows=rows, target_rows=target_rows, target_date=target_date)
                artifacts.append({"field": field, "api_key": api_key_name, "path": str(path), "shape": list(frame.shape), "non_null_cells": rows})
                source_key_reports.append(source_key_report_row(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    field=field,
                    api_key=api_key_name,
                    status=status,
                    rows=rows,
                    target_rows=target_rows,
                    latest_date=latest_index(frame),
                    path=path,
                    run_dir=run_dir,
                    gcs_bucket=gcs_bucket,
                    gcs_prefix=gcs_prefix,
                    metadata={
                        "kind": spec.kind,
                        "shape": list(frame.shape),
                        "availability_proof": frame.attrs.get("financial_availability_proof"),
                        **(
                            {
                                "normalized_stock_id_headers": {
                                    "count": len(normalized_stock_id_headers),
                                    "samples": normalized_stock_id_headers[:10],
                                }
                            }
                            if normalized_stock_id_headers
                            else {}
                        ),
                        **(
                            {
                                "isolated_invalid_stock_id_headers": {
                                    "count": len(isolated_invalid_stock_id_headers),
                                    "non_empty_col_count": int(
                                        frame.attrs.get("_stock_id_validation_non_empty_col_count")
                                        or (int(frame.notna().any(axis=0).sum()) + len(isolated_invalid_stock_id_headers))
                                    ),
                                    "samples": isolated_invalid_stock_id_headers[:10],
                                }
                            }
                            if isolated_invalid_stock_id_headers
                            else {}
                        ),
                        "date_alignment": (
                            "deadline_and_vendor_disclosure_next_session"
                            if api_key_name.startswith(PIT_DEADLINE_NAMESPACES)
                            else "source_observation_date"
                        ),
                    },
                ))
            if spec.lane == "daily_price":
                write_adjusted_price_vintage(unsliced_frames, run_dir=run_dir, years=years, end_date=source_end_date, start_date=training_capture_start_date,
                                             rights_adjustment=rights_receipt,
                                             rights_plan=rights.plan if rights is not None else None)
                if price_venue_scope_manifest:
                    from services.training_price_venue_scope import write_scope_manifest
                    write_scope_manifest(run_dir, price_venue_scope_manifest, price_venue_scope_sha256)
                elif daily_refresh:
                    from services.training_price_venue_scope import seal_daily_scope
                    seal_daily_scope(run_dir)
                if daily_history is not None:
                    from services.daily_history_capture import update_official_history
                    updated_history = update_official_history(run_dir=run_dir, baseline=daily_history,
                        fetch=official_history_json_get, pause=time.sleep)
                else:
                    write_official_training_calendar(run_dir=run_dir, allow_historical_fetch=not daily_refresh)
                    write_training_breadth_capture(run_dir=run_dir, allow_historical_fetch=not daily_refresh)
                if (run_dir/"raw/daily_price_full_vintage/training_calendar.json").exists():
                    from services.training_us_capture import write_us_quote_capture
                    capture=json.loads((run_dir/"raw/daily_price_full_vintage/training_calendar.json").read_text(encoding="utf8"))
                    write_us_quote_capture(run_dir=run_dir,start=capture["start"],end=capture["end"],
                                           **({'baseline':daily_history} if daily_history is not None else {}))
                    # Optional HY credit proxy sidecar: never fails the capture (only the mkt18 arm needs it).
                    try:
                        from services.training_us_credit_capture import write_us_credit_capture_soft
                    except Exception as exc:  # noqa: BLE001
                        print(f"[training-us-credit] skipped import {type(exc).__name__}")
                    else:
                        write_us_credit_capture_soft(run_dir=run_dir,start=capture["start"],end=capture["end"])
                    if daily_history is not None:
                        from services.daily_history_capture import seal_daily_history
                        seal_daily_history(run_dir,updated_history)
            if spec.lane == "chip_diversity":
                from services.finlab_canonical_materializer import CanonicalStockIdError

                try:
                    write_institutional_vintage(unsliced_frames, run_dir=run_dir, years=years, end_date=source_end_date, start_date=training_capture_start_date)
                except CanonicalStockIdError as exc:
                    blocker_field = str(getattr(exc, "field", "") or "institutional_vintage")
                    source_key_blockers.append({
                        "lane": spec.lane,
                        "field": blocker_field,
                        "api_key": spec_keys.get(blocker_field, ""),
                        "kind": spec.kind,
                        "reason": getattr(exc, "reason", "invalid_stock_id_format"),
                        "error": str(exc),
                        "invalid_count": exc.invalid_count,
                        "non_empty_col_count": getattr(exc, "non_empty_col_count", 0),
                        "isolated_ratio": getattr(exc, "isolated_ratio", None),
                        "max_isolated_ratio": getattr(exc, "max_isolated_ratio", None),
                        "invalid_samples": exc.invalid_samples[:10],
                    })
            if spec.lane == "institutional_amount_summary":
                write_institutional_amount_summary_vintage(unsliced_frames, run_dir=run_dir, years=years, end_date=source_end_date, start_date=training_capture_start_date)
            if chip_pit_fields:
                write_chip_pit_window_soft(unsliced_frames, lane=spec.lane, fields=chip_pit_fields, run_dir=run_dir,
                                           end_date=source_end_date, errors=chip_pit_errors)
            if spec.lane in TRAINING_AUX_FIELDS:
                from services.finlab_canonical_materializer import CanonicalStockIdError

                try:
                    write_training_auxiliary_vintage(unsliced_frames, lane=spec.lane, run_dir=run_dir,
                        years=years, end_date=source_end_date,
                        start_date=training_capture_start_date if daily_refresh else start,
                        # A reused artifact is the clipped daily-tail frame, never the full vendor window this
                        # vintage preserves; it was sealed by the capture that fetched it, so it is not requested here.
                        requested_fields=(set(spec_keys)&set(TRAINING_AUX_FIELDS[spec.lane])) - reused_fields)
                except CanonicalStockIdError as exc:
                    blocker_field = str(getattr(exc, "field", "") or "training_auxiliary_vintage")
                    source_key_blockers.append({
                        "lane": spec.lane,
                        "field": blocker_field,
                        "api_key": spec_keys.get(blocker_field, ""),
                        "kind": spec.kind,
                        "reason": getattr(exc, "reason", "invalid_stock_id_format"),
                        "error": str(exc),
                        "invalid_count": exc.invalid_count,
                        "non_empty_col_count": getattr(exc, "non_empty_col_count", 0),
                        "isolated_ratio": getattr(exc, "isolated_ratio", None),
                        "max_isolated_ratio": getattr(exc, "max_isolated_ratio", None),
                        "invalid_samples": exc.invalid_samples[:10],
                    })
            field_errors = required_wide_field_errors(
                spec.lane,
                field_frames,
                target_date=target_date,
                # Monthly revenue is indexed by release date (~10th); a training capture ending
                # on any other session still requires a release within the last 45 days.
                target_window_days=(MONTHLY_RELEASE_WINDOW_DAYS
                                    if training_capture_start_date and spec.lane in MONTHLY_RELEASE_LANES else 0),
                requested_fields=(
                    set(spec_keys)
                    if key_scope and spec.lane in key_scope
                    else None
                ),
            )
            if field_errors:
                source_key_blockers.append({
                    "lane": spec.lane,
                    "kind": spec.kind,
                    "reason": "required_wide_field_incomplete",
                    "errors": field_errors,
                    "required_fields": sorted(REQUIRED_ATOMIC_WIDE_FIELDS.get(spec.lane) or []),
                })
        elif spec.kind == "raw_frames":
            field_frames: dict[str, pd.DataFrame] = {}
            if reuse_successful_artifacts and key_scope and spec.lane in key_scope:
                reused_artifacts, reused_reports = reuse_ready_field_artifacts(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    lane_dir=lane_dir,
                    requested_field_frames=field_frames,
                    all_keys=spec.keys,
                    run_dir=run_dir,
                    gcs_bucket=gcs_bucket,
                    gcs_prefix=gcs_prefix,
                )
                artifacts.extend(reused_artifacts)
                source_key_reports.extend(reused_reports)
                for artifact in reused_artifacts:
                    field = str(artifact.get("field") or "")
                    frame = field_frames.get(field)
                    if frame is None:
                        continue
                    finlab_rows = max(finlab_rows, int(frame.notna().any(axis=1).sum()))
                    latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                    if field and field not in schema_fields:
                        schema_fields.append(field)
            for field, api_key_name in spec_keys.items():
                if field in field_frames:
                    continue
                path = lane_dir / f"{field}.parquet"
                try:
                    source_frame = data.get(api_key_name)
                    if spec.lane == "training_shareholding":
                        from services.training_long_sources import write_holding_capture
                        write_holding_capture(source_frame,run_dir=run_dir,start=start_date_for_years(years),end=target_date)
                    frame = filter_date_range(
                        normalize_context_frame(source_frame),
                        start_date=start,
                        end_date=source_end_date,
                    )
                except Exception as exc:
                    status = source_key_status_for_exception(exc)
                    source_key_reports.append(source_key_report_row(
                        run_id=run_dir.name,
                        generated_at=generated_at,
                        target_date=target_date,
                        lane=spec.lane,
                        field=field,
                        api_key=api_key_name,
                        status=status,
                        error=exc,
                        metadata={"kind": spec.kind},
                    ))
                    if status == "quota_blocked":
                        raise
                    continue
                field_frames[field] = frame
                finlab_rows = max(finlab_rows, int(frame.notna().any(axis=1).sum()))
                latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                schema_fields.append(field)
                write_parquet(path, frame)
                rows = non_null_cells(frame)
                target_rows = _target_non_null_cells(frame, target_date)
                status = source_key_status(rows=rows, target_rows=target_rows, target_date=target_date)
                artifacts.append({"field": field, "api_key": api_key_name, "path": str(path), "shape": list(frame.shape), "non_null_cells": rows})
                source_key_reports.append(source_key_report_row(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    field=field,
                    api_key=api_key_name,
                    status=status,
                    rows=rows,
                    target_rows=target_rows,
                    latest_date=latest_index(frame),
                    path=path,
                    run_dir=run_dir,
                    gcs_bucket=gcs_bucket,
                    gcs_prefix=gcs_prefix,
                    metadata={"kind": spec.kind, "shape": list(frame.shape)},
                ))
            if spec.lane == "regime_context":
                index_target = source_end_date if daily_refresh else None
                index_check = {"target_date": index_target, "reports": source_key_reports, "blockers": source_key_blockers,
                               "report": {"run_id": run_dir.name, "generated_at": generated_at, "lane": spec.lane}}
                frame = official_index_frame_for_target(fetch_official_twse_index_frame, field="official_twse_index",
                                                        api_key="twse.mi_5mins_hist.official", **index_check)
                if not frame.empty:
                    field = "official_twse_index"
                    path = lane_dir / f"{field}.parquet"
                    write_parquet(path, frame)
                    finlab_rows = max(finlab_rows, int(len(frame)))
                    latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                    schema_fields.append(field)
                    artifacts.append({
                        "field": field,
                        "api_key": "twse.mi_5mins_hist.official",
                        "path": str(path),
                        "shape": list(frame.shape),
                        "non_null_cells": non_null_cells(frame),
                    })
                frame = official_index_frame_for_target(fetch_official_tpex_index_frame, field="official_tpex_index",
                                                        api_key="tpex.openapi.tpex_index", **index_check)
                if not frame.empty:
                    field = "official_tpex_index"
                    path = lane_dir / f"{field}.parquet"
                    write_parquet(path, frame)
                    finlab_rows = max(finlab_rows, int(len(frame)))
                    latest = max([x for x in [latest, latest_index(frame)] if x], default=None)
                    schema_fields.append(field)
                    artifacts.append({
                        "field": field,
                        "api_key": "tpex.openapi.tpex_index",
                        "path": str(path),
                        "shape": list(frame.shape),
                        "non_null_cells": non_null_cells(frame),
                    })
                for artifact in artifacts if index_target else []:
                    if artifact["field"] in {"official_twse_index", "official_tpex_index"}:
                        written = pd.read_parquet(artifact["path"])
                        source_key_reports.append({**source_key_report_row(
                            run_id=run_dir.name, generated_at=generated_at, target_date=index_target, lane=spec.lane,
                            field=artifact["field"], api_key=artifact["api_key"], status="ok", rows=len(written),
                            target_rows=int((written["date"] == index_target).sum()), latest_date=latest_index(written),
                            path=Path(artifact["path"]), run_dir=run_dir, gcs_bucket=gcs_bucket, gcs_prefix=gcs_prefix,
                            metadata={"kind": "official_index"}), "source": "official"})
        elif spec.kind == "table":
            # Multiple source tables share one lane/manifest, but never a path
            # or field receipt. Do not overwrite the taxonomy table with a master.
            for field, api_key_name in spec_keys.items():
                listing_source = api_key_name in {"company_basic_info", "tw_etf_basic_info"}
                path = lane_dir / (f"{api_key_name}.parquet" if listing_source else "table.parquet")
                table_error: Exception | None = None
                try:
                    frame = pd.DataFrame(data.get(api_key_name))
                    if listing_source:
                        frame['__observed_at'] = utc_now()
                except Exception as exc:
                    table_error = exc
                    status = source_key_status_for_exception(exc)
                    source_key_reports.append(source_key_report_row(
                        run_id=run_dir.name, generated_at=generated_at, target_date=target_date,
                        lane=spec.lane, field=field, api_key=api_key_name,
                        status=status, error=exc, metadata={"kind": spec.kind},
                    ))
                    if status == "quota_blocked":
                        raise
                    frame = pd.DataFrame()
                write_parquet(path, frame)
                field_rows = int(len(frame))
                finlab_rows += field_rows
                latest = utc_now()
                schema_fields.extend(str(col) for col in frame.columns if str(col) not in schema_fields)
                target_rows = int(len(filter_rows_date_range(frame, start_date=target_date, end_date=target_date))) if "date" in frame.columns else field_rows
                status = source_key_status(rows=field_rows, target_rows=target_rows, target_date=target_date)
                if source_key_required(spec.lane, field) and (table_error is not None or status != 'ok'):
                    source_key_blockers.append({
                        'lane': spec.lane, 'kind': spec.kind, 'reason': 'required_table_field_incomplete',
                        'required_fields': [field],
                        'errors': [{'field': field, 'status': source_key_status_for_exception(table_error)
                                    if table_error is not None else status}],
                    })
                artifacts.append({"field": field, "api_key": api_key_name, "path": str(path), "shape": list(frame.shape)})
                if table_error is None:
                    source_key_reports.append(source_key_report_row(
                        run_id=run_dir.name, generated_at=generated_at, target_date=target_date,
                        lane=spec.lane, field=field, api_key=api_key_name, status=status,
                        rows=field_rows, target_rows=target_rows, latest_date=latest_index(frame),
                        path=path, run_dir=run_dir, gcs_bucket=gcs_bucket, gcs_prefix=gcs_prefix,
                        metadata={"kind": spec.kind, "shape": list(frame.shape)},
                    ))
            if spec.lane == "security_master":
                # Venue arbitration input for the materializer; never a blocker.
                frame = fetch_official_board_frame()
                path = lane_dir / "official_boards.parquet"
                write_parquet(path, frame)
                artifacts.append({"field": "official_boards", "api_key": "twse_tpex.openapi.daily_rosters",
                                  "path": str(path), "shape": list(frame.shape),
                                  "boards": sorted(set(frame["board"])) if not frame.empty else []})
        elif spec.kind == "official_market_summary":
            frames = fetch_official_market_summary_frames(OFFICIAL_MARKET_SUMMARY_LOOKBACK_DAYS)
            if require_official_market_summary:
                validate_official_market_summary_frames(frames, target_date=source_end_date)
            for field, frame in frames.items():
                frame = filter_rows_date_range(
                    frame,
                    start_date=start,
                    end_date=source_end_date,
                )
                if frame.empty:
                    continue
                path = lane_dir / f"{field}.parquet"
                write_parquet(path, normalize_context_frame(frame))
                finlab_rows += int(len(frame))
                latest = max([x for x in [latest, latest_index(normalize_context_frame(frame))] if x], default=None)
                schema_fields.extend(str(col) for col in frame.columns if str(col) not in schema_fields)
                artifacts.append({
                    "field": field,
                    "api_key": f"official.{field}",
                    "path": str(path),
                    "shape": list(frame.shape),
                    "non_null_cells": non_null_cells(frame),
                })
        elif spec.kind == "broker_aggregate":
            api_key_name = "broker_transactions"
            try:
                frame = pd.DataFrame(data.get(api_key_name))
            except Exception as exc:
                # The daily composition needs this capture. Fail here with the fetch error, not later
                # as a FileNotFoundError on broker.json (11/16); a transport error stays resendable.
                print(f"[finlab-backfill] broker_fetch_failed lane={spec.lane} "
                      f"status={source_key_status_for_exception(exc)} error_type={type(exc).__name__}",
                      file=sys.stderr, flush=True)
                raise
            if frame.empty and daily_refresh:
                raise ValueError("finlab_broker_source_empty:broker_transactions")
            if not frame.empty:
                from services.training_long_sources import write_broker_capture
                write_broker_capture(frame,run_dir=run_dir,
                    start=start if daily_refresh else (training_capture_start_date or start_date_for_years(years)),
                    end=source_end_date or target_date)
            source_observation = broker_source_observation(frame, target_date)
            # broker_daily/broker_rank_daily feed only canonical D1 windows, never
            # training (that reads training_long_full_vintage/broker.parquet), so a
            # longer --source-start-date does not widen them past --years.
            grouped = normalize_broker_transactions_daily(frame, max(start, start_date_for_years(years)))
            rank_rows = grouped.attrs.get("broker_rank_daily")
            grouped = filter_rows_date_range(
                grouped,
                start_date=start,
                end_date=source_end_date,
            )
            path = lane_dir / "broker_daily.parquet"
            write_parquet(path, grouped)
            if not isinstance(rank_rows, pd.DataFrame):
                rank_rows = build_broker_rank_daily(
                    pd.DataFrame(),
                    market_segment="LISTED_OTC",
                    source="finlab.broker_transactions",
                )
            rank_rows = filter_rows_date_range(
                rank_rows,
                start_date=start,
                end_date=source_end_date,
            )
            rank_path = lane_dir / "broker_rank_daily.parquet"
            write_parquet(rank_path, rank_rows)
            finlab_rows = int(len(grouped))
            latest = str(grouped["date"].max().date()) if len(grouped) and "date" in grouped.columns else None
            schema_fields = [
                "buy_shares",
                "sell_shares",
                "buy_sell_net",
                "broker_count",
                "dominant_broker_code",
                "dominant_net_shares",
                "dominant_abs_net_shares",
                "gross_imbalance_shares",
                "directional_broker_count",
                "source",
                "market_segment",
                "broker_rank_top3",
            ]
            artifacts.append({"field": "broker_daily", "api_key": "broker_transactions", "path": str(path), "shape": list(grouped.shape)})
            artifacts.append({"field": "broker_rank_daily", "api_key": "broker_transactions", "path": str(rank_path), "shape": list(rank_rows.shape)})
            target_rows = int(len(filter_rows_date_range(grouped, start_date=target_date, end_date=target_date))) if "date" in grouped.columns else finlab_rows
            status = source_key_status(rows=finlab_rows, target_rows=target_rows, target_date=target_date)
            source_key_reports.append(source_key_report_row(
                run_id=run_dir.name,
                generated_at=generated_at,
                target_date=target_date,
                lane=spec.lane,
                field=api_key_name,
                api_key=api_key_name,
                status=status,
                rows=finlab_rows,
                target_rows=target_rows,
                latest_date=latest,
                path=path,
                run_dir=run_dir,
                gcs_bucket=gcs_bucket,
                gcs_prefix=gcs_prefix,
                metadata={"kind": spec.kind, "rank_path": str(rank_path), "rank_shape": list(rank_rows.shape),
                          "source_observation": source_observation},
            ))
        elif spec.kind == "rotc_broker_aggregate":
            api_key_name = "rotc_broker_transactions"
            rotc_error: Exception | None = None
            try:
                frame = pd.DataFrame(data.get(api_key_name))
            except Exception as exc:
                rotc_error = exc
                status = source_key_status_for_exception(exc)
                source_key_reports.append(source_key_report_row(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    field=api_key_name,
                    api_key=api_key_name,
                    status=status,
                    error=exc,
                    metadata={"kind": spec.kind},
                ))
                if status == "quota_blocked":
                    raise
                frame = pd.DataFrame()
            if frame.empty or "date" not in frame.columns:
                grouped = pd.DataFrame(columns=[
                    "date",
                    "stock_id",
                    "buy_shares",
                    "sell_shares",
                    "broker_count",
                    "dominant_broker_code",
                    "dominant_net_shares",
                    "dominant_abs_net_shares",
                    "gross_imbalance_shares",
                    "directional_broker_count",
                    "buy_sell_net",
                ])
            else:
                frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
                frame = frame[frame["date"] >= pd.Timestamp(start)]
                if source_end_date:
                    frame = frame[frame["date"] <= pd.Timestamp(source_end_date)]
                frame["buy_shares_raw"] = pd.to_numeric(frame["買進股數"], errors="coerce").fillna(0)
                frame["sell_shares_raw"] = pd.to_numeric(frame["賣出股數"], errors="coerce").fillna(0)
                frame["broker_net"] = frame["buy_shares_raw"] - frame["sell_shares_raw"]
                broker_daily = frame.groupby(["date", "stock_id", "證券商代號"], observed=True).agg(
                    broker_buy_shares=("buy_shares_raw", "sum"),
                    broker_sell_shares=("sell_shares_raw", "sum"),
                    broker_net=("broker_net", "sum"),
                ).reset_index()
                broker_daily["abs_broker_net"] = broker_daily["broker_net"].abs()
                dominant = (
                    broker_daily.sort_values(["date", "stock_id", "abs_broker_net"], ascending=[True, True, False])
                    .groupby(["date", "stock_id"], observed=True)
                    .head(1)[["date", "stock_id", "證券商代號", "broker_net", "abs_broker_net"]]
                    .rename(columns={
                        "證券商代號": "dominant_broker_code",
                        "broker_net": "dominant_net_shares",
                        "abs_broker_net": "dominant_abs_net_shares",
                    })
                )
                pressure = broker_daily.groupby(["date", "stock_id"], observed=True).agg(
                    gross_imbalance_shares=("abs_broker_net", "sum"),
                    directional_broker_count=("abs_broker_net", lambda values: int((values > 0).sum())),
                ).reset_index()
                grouped = frame.groupby(["date", "stock_id"], observed=True).agg(
                    buy_shares=("buy_shares_raw", "sum"),
                    sell_shares=("sell_shares_raw", "sum"),
                    broker_count=("證券商代號", "nunique"),
                ).reset_index()
                grouped = grouped.merge(dominant, on=["date", "stock_id"], how="left").merge(pressure, on=["date", "stock_id"], how="left")
                # Backward-compatible field consumed by older previews. The all-broker
                # net is always zero by market mechanics, so V4.1 uses the dominant
                # broker imbalance as the signed proxy instead.
                grouped["buy_sell_net"] = grouped["dominant_net_shares"].fillna(0)
            path = lane_dir / "rotc_broker_daily.parquet"
            write_parquet(path, grouped)
            finlab_rows = int(len(grouped))
            latest = str(grouped["date"].max().date()) if len(grouped) else None
            schema_fields = [
                "buy_shares",
                "sell_shares",
                "buy_sell_net",
                "broker_count",
                "dominant_broker_code",
                "dominant_net_shares",
                "dominant_abs_net_shares",
                "gross_imbalance_shares",
                "directional_broker_count",
            ]
            artifacts.append({"field": "rotc_broker_daily", "api_key": "rotc_broker_transactions", "path": str(path), "shape": list(grouped.shape)})
            target_rows = int(len(filter_rows_date_range(grouped, start_date=target_date, end_date=target_date))) if "date" in grouped.columns else finlab_rows
            status = source_key_status(rows=finlab_rows, target_rows=target_rows, target_date=target_date)
            if rotc_error is None:
                source_key_reports.append(source_key_report_row(
                    run_id=run_dir.name,
                    generated_at=generated_at,
                    target_date=target_date,
                    lane=spec.lane,
                    field=api_key_name,
                    api_key=api_key_name,
                    status=status,
                    rows=finlab_rows,
                    target_rows=target_rows,
                    latest_date=latest,
                    path=path,
                    run_dir=run_dir,
                    gcs_bucket=gcs_bucket,
                    gcs_prefix=gcs_prefix,
                    metadata={"kind": spec.kind},
                ))
        else:
            raise ValueError(f"unsupported spec kind: {spec.kind}")

        # Without D1 the StockVision side is unobserved: report None, never a fake zero.
        stockvision_rows = None if counts is None else stockvision_count_for_lane(counts, spec.lane)
        diff = {
            "schema_version": "finlab-remote-diff-aggregate-v1",
            "run_id": run_dir.name,
            "dataset_lane": spec.lane,
            "source": "finlab",
            "generated_at": utc_now(),
            "primary_keys": ["stock_id", "date"],
            "compare_fields": schema_fields,
            "aggregate_diff": True,
            "summary": aggregate_diff_summary(
                finlab_rows if finlab_stock_days is None else finlab_stock_days, stockvision_rows, schema_fields),
        }
        diff_reports.append(diff)
        dataset_summaries.append({
            "lane": spec.lane,
            "kind": spec.kind,
            "finlab_rows": finlab_rows,
            "stockvision_rows": stockvision_rows,
            "latest": latest,
            "seconds": round(time.time() - t0, 2),
            "artifacts": artifacts,
        })
        write_json(run_dir / "diff" / f"{spec.lane}.json", diff)
        print(
            f"[finlab-backfill] done lane={spec.lane} rows={finlab_rows} latest={latest} seconds={round(time.time() - t0, 2)}",
            flush=True,
        )

    if training_capture_start_date is not None:
        # Training captures fail closed: a requested lane that was skipped or came back empty
        # without its own recorded blocker makes the run partial_failed (exit 2), never ready.
        produced = {s["lane"] for s in dataset_summaries if s["artifacts"] or s["finlab_rows"]}
        blocked = {str(b.get("lane")) for b in source_key_blockers}
        for lane in sorted({spec.lane for spec in specs} - produced - blocked):
            source_key_blockers.append({"lane": lane, "reason": "requested_lane_produced_no_dataset"})
    return dataset_summaries, diff_reports, source_key_reports, source_key_blockers


def insert_d1_summary(manifest: dict[str, Any]) -> None:
    run_id = manifest["run_id"]
    generated_at = manifest["generated_at"]
    source_quality_as_of_date = (
        str(manifest.get("source_end_date") or manifest.get("canonical_end_date") or generated_at)[:10]
    )
    summary = manifest["summary"]
    ops_d1_exec(
        """
        INSERT OR REPLACE INTO finlab_backfill_runs (
          run_id, generated_at, lookback_years, dataset_count, finlab_rows,
          gap_fill_rows, value_conflicts, checksum, status, metadata_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            run_id,
            generated_at,
            manifest["lookback_years"],
            summary["dataset_count"],
            summary["finlab_rows"],
            summary["gap_fill_rows"],
            summary["value_conflicts"],
            manifest["checksum"],
            "partial_failed" if manifest.get("backfill_status") == "partial_failed" else "ready",
            json.dumps({
                "artifact_root": manifest["artifact_root"],
                "mode": manifest["mode"],
                "backfill_status": manifest.get("backfill_status"),
                "source_key_blockers": manifest.get("source_key_blockers") or [],
            }, ensure_ascii=False, sort_keys=True),
        ],
    )

    quality_by_lane: dict[str, dict[str, Any]] = {}
    for diff in manifest["diff_reports"]:
        diff_summary = diff["summary"]
        lane = str(diff["dataset_lane"])
        lane_quality = quality_by_lane.setdefault(
            lane,
            {
                "finlab_rows": 0,
                "stockvision_rows": 0,
                "matched": 0,
                "missing_in_stockvision": 0,
                "missing_in_finlab": 0,
                "value_conflicts": 0,
                "schema_extra_fields": set(),
                "reports": [],
            },
        )
        for key in ("finlab_rows", "stockvision_rows", "matched", "missing_in_stockvision", "missing_in_finlab", "value_conflicts"):
            lane_quality[key] += int(diff_summary.get(key) or 0)
        lane_quality["schema_extra_fields"].update(str(field) for field in diff_summary.get("schema_extra_fields") or [])
        lane_quality["reports"].append(diff_summary)
        ops_d1_exec(
            """
            INSERT INTO source_diff_report (
              run_id, dataset_lane, source, generated_at, finlab_rows, stockvision_rows,
              matched_rows, missing_in_stockvision, missing_in_finlab, value_conflicts,
              schema_extra_fields, report_json, checksum
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                run_id,
                diff["dataset_lane"],
                "finlab",
                diff["generated_at"],
                # NOT NULL columns: an unobserved lane writes 0 here; report_json summary.stockvision_observed=false tells them apart.
                *(int(diff_summary.get(key) or 0) for key in (
                    "finlab_rows", "stockvision_rows", "matched", "missing_in_stockvision", "missing_in_finlab", "value_conflicts")),
                json.dumps(diff_summary["schema_extra_fields"], ensure_ascii=False),
                json.dumps(diff, ensure_ascii=False, sort_keys=True, default=str),
                f"{run_id}:{diff['dataset_lane']}",
            ],
        )
        if int(diff_summary.get("missing_in_stockvision") or 0) > 0:
            ops_d1_exec(
                """
                INSERT INTO gap_fill_candidates (
                  run_id, dataset_lane, canonical_table, stock_id, symbol, date, market_segment,
                  field, finlab_value, stockvision_value, source, lineage_json, decision, generated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    run_id,
                    diff["dataset_lane"],
                    canonical_table_for_lane(diff["dataset_lane"]),
                    None,
                    None,
                    source_quality_as_of_date,
                    None,
                    "__aggregate_missing_rows__",
                    str(diff_summary["missing_in_stockvision"]),
                    str(diff_summary["stockvision_rows"]),
                    "finlab",
                    json.dumps({"aggregate_diff": True, "run_id": run_id, "dataset_lane": diff["dataset_lane"]}, ensure_ascii=False),
                    "candidate",
                    generated_at,
                ],
            )

    for dataset_lane, lane_summary in quality_by_lane.items():
        source_quality_status = "ok" if int(lane_summary.get("finlab_rows") or 0) > 0 else "empty"
        metrics_payload = {
            **{key: lane_summary[key] for key in (
                "finlab_rows",
                "stockvision_rows",
                "matched",
                "missing_in_stockvision",
                "missing_in_finlab",
                "value_conflicts",
            )},
            "schema_extra_fields": sorted(lane_summary["schema_extra_fields"]),
            "report_count": len(lane_summary["reports"]),
            "as_of_date_owner": "source_end_date_or_canonical_end_date",
        }
        market_d1_exec(
            """
            INSERT INTO source_quality_metrics (
              source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
              schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, dataset, as_of_date) DO UPDATE SET
              freshness_status=excluded.freshness_status,
              missing_rate=excluded.missing_rate,
              duplicate_rate=excluded.duplicate_rate,
              schema_drift_status=excluded.schema_drift_status,
              entity_link_confidence=excluded.entity_link_confidence,
              latest_materialization=excluded.latest_materialization,
              metrics_json=excluded.metrics_json
            """,
            [
                "finlab",
                dataset_lane,
                source_quality_as_of_date,
                source_quality_status,
                0.0 if int(lane_summary.get("finlab_rows") or 0) > 0 else 1.0,
                0.0,
                "aggregate_diff",
                0.95,
                generated_at,
                json.dumps(metrics_payload, ensure_ascii=False, sort_keys=True),
            ],
        )


def insert_source_key_report(manifest: dict[str, Any], *, chunk_size: int = 250) -> dict[str, Any]:
    rows = [row for row in manifest.get("source_key_reports") or [] if isinstance(row, dict)]
    if not rows:
        return {"status": "skipped", "reason": "no_source_key_reports", "rows": 0}

    statements: list[tuple[str, list[Any]]] = []
    for row in rows:
        params = [
            row.get("run_id") or manifest.get("run_id"),
            row.get("target_date") or manifest.get("source_end_date") or str(manifest.get("generated_at") or "")[:10],
            row.get("lane"),
            row.get("canonical_dataset"),
            row.get("field"),
            row.get("api_key"),
            row.get("source") or "finlab",
            1 if row.get("required", True) else 0,
            row.get("status"),
            int(row.get("rows") or 0),
            int(row.get("target_rows") or 0),
            row.get("latest_date"),
            row.get("artifact_uri"),
            row.get("artifact_path"),
            row.get("artifact_checksum"),
            row.get("error_code"),
            row.get("error_message"),
            row.get("generated_at") or manifest.get("generated_at"),
            row.get("metadata_json"),
        ]
        statements.append((
            """
            INSERT INTO source_key_attempts (
              run_id, target_date, lane, canonical_dataset, field, api_key, source, required,
              status, rows, target_rows, latest_date, artifact_uri, artifact_path,
              artifact_checksum, error_code, error_message, generated_at, metadata_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            params,
        ))
        statements.append((
            """
            INSERT INTO source_key_report (
              target_date, lane, field, api_key, source, canonical_dataset, required, status,
              rows, target_rows, latest_date, artifact_uri, artifact_path, artifact_checksum,
              last_run_id, attempt_count, error_code, error_message, generated_at, updated_at,
              metadata_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, CURRENT_TIMESTAMP, ?)
            ON CONFLICT(target_date, lane, field, api_key) DO UPDATE SET
              source=excluded.source,
              canonical_dataset=excluded.canonical_dataset,
              required=excluded.required,
              status=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.status ELSE excluded.status END,
              rows=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.rows ELSE excluded.rows END,
              target_rows=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.target_rows ELSE excluded.target_rows END,
              latest_date=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.latest_date ELSE excluded.latest_date END,
              artifact_uri=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.artifact_uri ELSE excluded.artifact_uri END,
              artifact_path=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.artifact_path ELSE excluded.artifact_path END,
              artifact_checksum=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.artifact_checksum ELSE excluded.artifact_checksum END,
              last_run_id=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.last_run_id ELSE excluded.last_run_id END,
              attempt_count=source_key_report.attempt_count + 1,
              error_code=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.error_code ELSE excluded.error_code END,
              error_message=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.error_message ELSE excluded.error_message END,
              generated_at=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.generated_at ELSE excluded.generated_at END,
              updated_at=CURRENT_TIMESTAMP,
              metadata_json=CASE
                WHEN source_key_report.status IN ('ok', 'skipped_reused')
                 AND COALESCE(source_key_report.target_rows, source_key_report.rows, 0) > 0
                 AND excluded.status NOT IN ('ok', 'skipped_reused')
                THEN source_key_report.metadata_json ELSE excluded.metadata_json END
            """,
            [
                params[1],
                params[2],
                params[4],
                params[5],
                params[6],
                params[3],
                params[7],
                params[8],
                params[9],
                params[10],
                params[11],
                params[12],
                params[13],
                params[14],
                params[0],
                params[15],
                params[16],
                params[17],
                params[18],
            ],
        ))

    result = ops_d1_batch_execute(statements, chunk_size=chunk_size)
    return {"status": "written", "rows": len(rows), "statements": len(statements), "result": result}


def _artifact_path(manifest: dict[str, Any], lane: str) -> Path | None:
    for dataset in manifest.get("datasets") or []:
        if dataset.get("lane") != lane:
            continue
        artifacts = dataset.get("artifacts") or []
        if not artifacts:
            return None
        path = artifacts[0].get("path")
        return Path(path) if path else None
    return None


def _artifact_paths(manifest: dict[str, Any], lane: str) -> list[Path]:
    paths: list[Path] = []
    for dataset in manifest.get("datasets") or []:
        if dataset.get("lane") != lane:
            continue
        for artifact in dataset.get("artifacts") or []:
            path = artifact.get("path")
            if path:
                paths.append(Path(path))
    return paths


def _is_missing_value(value: Any) -> bool:
    if value is None:
        return True
    try:
        missing = pd.isna(value)
        if isinstance(missing, bool):
            return missing
    except Exception:
        return False
    return False


def _truthy_finlab_flag(value: Any) -> bool:
    if _is_missing_value(value):
        return False
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if not text or text in {"0", "false", "f", "no", "n", "nan", "none", "null", "-"}:
        return False
    if text in {"1", "true", "t", "yes", "y"}:
        return True
    return False


def _read_wide_artifact(path: Path) -> pd.DataFrame:
    frame = pd.read_parquet(path)
    if "date" in frame.columns:
        frame = frame.copy()
        frame.index = pd.to_datetime(frame.pop("date"), errors="coerce")
    elif "__index_level_0__" in frame.columns:
        frame = frame.copy()
        frame.index = pd.to_datetime(frame.pop("__index_level_0__"), errors="coerce")
    else:
        frame = frame.copy()
        frame.index = pd.to_datetime(frame.index, errors="coerce")
    frame = frame[~frame.index.isna()].sort_index()
    frame.columns = [str(column).strip() for column in frame.columns]
    return frame


def _wide_lookup(frame: pd.DataFrame | None, generated_date: str) -> dict[tuple[str, str], Any]:
    if frame is None or frame.empty:
        return {}
    values: dict[tuple[str, str], Any] = {}
    for idx, row in frame.iterrows():
        source_date = _clean_date(idx, generated_date)
        for raw_symbol, value in row.items():
            if _is_missing_value(value):
                continue
            symbol = _clean_symbol(raw_symbol)
            if symbol:
                values[(source_date, symbol)] = value
    return values


def _restriction_row(
    *,
    symbol: str,
    restriction_type: str,
    source_date: str,
    start_date: str,
    end_date: str,
    title: str,
    source_url: str,
    run_id: str,
    raw: dict[str, Any],
) -> dict[str, Any]:
    return {
        "symbol": symbol,
        "restriction_type": restriction_type,
        "source_date": source_date,
        "start_date": start_date,
        "end_date": end_date,
        "title": title[:240],
        "source_url": source_url,
        "lineage_json": json.dumps(
            {"schema_version": "finlab-trading-attention-v2", "run_id": run_id, "raw": raw},
            ensure_ascii=False,
            default=str,
        ),
    }


def _esb_attention_disposal_rows(
    paths: list[Path],
    *,
    generated_date: str,
    cutoff: str,
    lookback_days: int,
    run_id: str,
) -> list[dict[str, Any]]:
    frames: dict[str, pd.DataFrame] = {}
    for path in paths:
        if path.stem.startswith("esb_") and path.exists():
            frames[path.stem] = _read_wide_artifact(path)
    if not frames:
        return []

    info = _wide_lookup(frames.get("esb_attention_info"), generated_date)
    reason = _wide_lookup(frames.get("esb_disposition_reason"), generated_date)
    starts = _wide_lookup(frames.get("esb_disposition_start"), generated_date)
    ends = _wide_lookup(frames.get("esb_disposition_end"), generated_date)
    rows: list[dict[str, Any]] = []

    for raw_type, frame_name, restriction_type in [
        ("attention", "esb_attention_flag", "attention"),
        ("disposition", "esb_disposition_flag", "disposition"),
    ]:
        frame = frames.get(frame_name)
        if frame is None or frame.empty:
            continue
        for idx, row in frame.iterrows():
            source_date = _clean_date(idx, generated_date)
            if source_date < cutoff:
                continue
            for raw_symbol, value in row.items():
                if not _truthy_finlab_flag(value):
                    continue
                symbol = _clean_symbol(raw_symbol)
                if not symbol:
                    continue
                key = (source_date, symbol)
                start_date = source_date
                end_date = _add_days(source_date, lookback_days)
                detail = info.get(key) if restriction_type == "attention" else reason.get(key)
                if restriction_type == "disposition":
                    start_date = _clean_date(starts.get(key), source_date)
                    end_date = _clean_date(ends.get(key), _add_days(start_date, lookback_days))
                title = f"{restriction_type}:{symbol}"
                if detail and not _is_missing_value(detail):
                    title = f"{title}:{str(detail)[:180]}"
                rows.append(_restriction_row(
                    symbol=symbol,
                    restriction_type=restriction_type,
                    source_date=source_date,
                    start_date=start_date,
                    end_date=end_date,
                    title=title,
                    source_url="https://www.finlab.tw/",
                    run_id=run_id,
                    raw={
                        "dataset": "esb_attention_disposal",
                        "type": raw_type,
                        "date": source_date,
                        "symbol": symbol,
                        "flag": value,
                        "detail": detail,
                        "start_date": start_date,
                        "end_date": end_date,
                    },
                ))
    return rows


def insert_finlab_trading_restrictions(
    manifest: dict[str, Any],
    *,
    lookback_days: int = TRADING_RESTRICTION_RETENTION_DAYS,
    max_rows: int = 1200,
) -> int:
    paths = [path for path in _artifact_paths(manifest, "trading_restrictions") if path.exists()]
    if not paths:
        return 0
    generated_date = str(manifest.get("generated_at") or utc_now())[:10]
    target_date = str(manifest.get("source_end_date") or manifest.get("canonical_end_date") or generated_date)[:10]
    cutoff = (datetime.fromisoformat(generated_date) - timedelta(days=lookback_days)).date().isoformat()
    prepared: list[dict[str, Any]] = []
    for path in paths:
        if path.name != "table.parquet":
            continue
        rows = pd.read_parquet(path).to_dict(orient="records")
        for row in rows:
            source_date = _clean_date(_row_value(row, ["date", "日期", "公布日期", "created_at", "updated_at"]), generated_date)
            if source_date < cutoff:
                continue
            symbol = _clean_symbol(_row_value(row, ["stock_id", "symbol", "code"]), row)
            if not symbol:
                raise ValueError("finlab_restriction_symbol_missing_or_ambiguous")
            raw_type = str(_row_value(row, ["type", "restriction_type"]) or "attention")
            restriction_type = "disposition" if any(word in raw_type.lower() for word in ["punish", "disposition"]) else "attention"
            title = str(_row_value(row, ["title", "name", "reason", "注意交易資訊"]) or f"{restriction_type}:{symbol}")[:240]
            prepared.append(_restriction_row(
                symbol=symbol,
                restriction_type=restriction_type,
                source_date=source_date,
                start_date=source_date,
                end_date=_add_days(source_date, lookback_days),
                title=title,
                source_url=_source_url(_row_value(row, ["url", "source_url", "link"]), "https://www.finlab.tw/"),
                run_id=manifest["run_id"],
                raw=row,
            ))
    prepared.extend(_esb_attention_disposal_rows(
        paths,
        generated_date=generated_date,
        cutoff=cutoff,
        lookback_days=lookback_days,
        run_id=manifest["run_id"],
    ))
    deduped: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in prepared:
        key = (row["symbol"], row["restriction_type"], row["source_date"])
        current = deduped.get(key)
        if current is None or row["restriction_type"] == "disposition":
            deduped[key] = row
    prepared = sorted(deduped.values(), key=lambda row: row["source_date"], reverse=True)

    batch_sql = """
        INSERT INTO canonical_trading_restrictions (
          symbol, restriction_type, market_segment, start_date, end_date, source,
          source_date, title, source_url, lineage_json, active, updated_at
        )
        VALUES (?, ?, NULL, ?, ?, 'finlab.trading_attention', ?, ?, ?, ?, 1, CURRENT_TIMESTAMP)
        ON CONFLICT(symbol, restriction_type, source, source_date) DO UPDATE SET
          title=excluded.title,
          end_date=excluded.end_date,
          source_url=excluded.source_url,
          lineage_json=excluded.lineage_json,
          active=excluded.active,
          updated_at=CURRENT_TIMESTAMP
    """.strip()
    batch_statements: list[tuple[str, list[Any]]] = []
    for row in prepared[:max_rows]:
        batch_statements.append((batch_sql, [
            row["symbol"],
            row["restriction_type"],
            row["start_date"],
            row["end_date"],
            row["source_date"],
            row["title"],
            row["source_url"],
            row["lineage_json"],
        ]))
    if batch_statements:
        # Bounded per-chunk PG transaction (max 250 rows/tx, <= 5s lock_timeout) under shared
        # market:canonical_trading_restrictions:<source> advisory lock (PR #985 + Card #1010).
        _run_locked_market_chunks(
            batch_statements,
            lock_key="market:canonical_trading_restrictions:finlab.trading_attention",
            chunk_size=250,
            timeout=120.0,
        )
    inserted = len(batch_statements)
    market_d1_exec(
        """
        INSERT INTO source_quality_metrics (
          source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
          schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(source, dataset, as_of_date) DO UPDATE SET
          freshness_status=excluded.freshness_status,
          missing_rate=excluded.missing_rate,
          duplicate_rate=excluded.duplicate_rate,
          schema_drift_status=excluded.schema_drift_status,
          entity_link_confidence=excluded.entity_link_confidence,
          latest_materialization=excluded.latest_materialization,
          metrics_json=excluded.metrics_json
        """,
        [
            "finlab",
            "trading_restrictions",
            target_date,
            "ok",
            0.0,
            0.0,
            "canonical_target_materialized",
            0.95,
            manifest.get("generated_at") or utc_now(),
            json.dumps(
                {
                    "schema_version": "trading-restrictions-source-quality-v1",
                    "run_id": manifest.get("run_id"),
                    "target_date": target_date,
                    "artifact_count": len(paths),
                    "canonical_rows": inserted,
                    "policy": "artifact_read_success_marks_daily_micro_lane_ready_even_when_no_active_restrictions",
                },
                ensure_ascii=False,
                sort_keys=True,
            ),
        ],
    )
    return inserted


def cleanup_finlab_trading_restrictions(*, retention_days: int = TRADING_RESTRICTION_RETENTION_DAYS) -> int:
    if not TRADING_RESTRICTION_CLEANUP_ENABLED:
        return 0
    cutoff = (datetime.now(timezone.utc) - timedelta(days=retention_days)).date().isoformat()
    with _optional_market_domain_tx(
        lock_key="market:canonical_trading_restrictions:finlab.trading_attention",
    ):
        result = market_d1_exec(
            """
        DELETE FROM canonical_trading_restrictions
         WHERE source = 'finlab.trading_attention'
           AND source_date < ?
        """,
            [cutoff],
        )
    return int((result or {}).get("meta", {}).get("changes") or 0)


def insert_finlab_cnyes_evidence(manifest: dict[str, Any], *, max_rows: int = 800) -> int:
    path = _artifact_path(manifest, "tw_news_cnyes")
    if not path or not path.exists():
        return 0
    generated_date = str(manifest.get("generated_at") or utc_now())[:10]
    frame = pd.read_parquet(path)
    if frame.empty:
        return 0
    records = table_rows(frame)
    records.sort(
        key=lambda row: str(_row_value(row, ["published_at", "date", "日期", "time", "datetime"]) or ""),
        reverse=True,
    )
    batch_sql = """
        INSERT INTO external_evidence_items (
          source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
          allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
          spam_filter_status, accepted, packet_checksum, raw_json
        )
        SELECT 'anue', 'finlab_tw_news_cnyes', ?, ?, ?, ?, '[]',
               'theme_context', 'theme_context', 0.86, ?, 'clean', 1, ?, ?
        WHERE NOT EXISTS (
          SELECT 1 FROM external_evidence_items
           WHERE source_id='anue' AND source_url=? AND published_at=?
        )
    """.strip()
    batch_statements: list[tuple[str, list[Any]]] = []
    for row in records[:max_rows]:
        symbol = _clean_symbol(_row_value(row, ["stock_id", "symbol", "code"]), row)
        title = str(_row_value(row, ["title", "headline", "name"]) or "").strip()
        url = _source_url(_row_value(row, ["url", "source_url", "link"]), "")
        published_at = _clean_date(_row_value(row, ["published_at", "date", "time", "datetime"]), generated_date)
        if not title or not url:
            continue
        symbols_json = json.dumps([symbol], ensure_ascii=False) if symbol else json.dumps([], ensure_ascii=False)
        batch_statements.append((batch_sql, [
            title[:240],
            published_at,
            url,
            symbols_json,
            0.9 if symbol else 0.35,
            f"finlab_tw_news_cnyes:{manifest['run_id']}:{url}:{published_at}",
            json.dumps({"schema_version": "finlab-cnyes-news-v1", "run_id": manifest["run_id"], "raw": row}, ensure_ascii=False, default=str),
            url,
            published_at,
        ]))
    if batch_statements:
        # Bounded per-chunk PG transaction (max 250 rows/tx, <= 5s lock_timeout) under shared
        # hashtext('market:external_evidence_items:upsert') advisory lock (PR #985 + Card #1010).
        _run_locked_market_chunks(
            batch_statements,
            lock_key=FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY,
            hash_fn="hashtext",
            chunk_size=250,
            timeout=120.0,
        )
    return len(batch_statements)

    inserted = 0
    for row in records[:max_rows]:
        symbol = _clean_symbol(_row_value(row, ["stock_id", "symbol", "股票代號", "code"]), row)
        title = str(_row_value(row, ["title", "標題", "headline", "name"]) or "").strip()
        url = _source_url(_row_value(row, ["url", "source_url", "link", "連結"]), "")
        published_at = _clean_date(_row_value(row, ["published_at", "date", "日期", "time", "datetime"]), generated_date)
        if not title or not url:
            continue
        symbols_json = json.dumps([symbol], ensure_ascii=False) if symbol else json.dumps([], ensure_ascii=False)
        with _optional_market_domain_tx(
            lock_key=FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY,
            hash_fn="hashtext",
        ):
            d1_exec(
                """
            INSERT INTO external_evidence_items (
              source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
              allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
              spam_filter_status, accepted, packet_checksum, raw_json
            )
            SELECT 'anue', 'finlab_tw_news_cnyes', ?, ?, ?, ?, '[]',
                   'theme_context', 'theme_context', 0.86, ?, 'clean', 1, ?, ?
            WHERE NOT EXISTS (
              SELECT 1 FROM external_evidence_items
               WHERE source_id='anue' AND source_url=? AND published_at=?
            )
            """,
                [
                    title[:240],
                    published_at,
                    url,
                    symbols_json,
                    0.9 if symbol else 0.35,
                    f"finlab_tw_news_cnyes:{manifest['run_id']}:{url}:{published_at}",
                    json.dumps({"schema_version": "finlab-cnyes-news-v1", "run_id": manifest["run_id"], "raw": row}, ensure_ascii=False, default=str),
                    url,
                    published_at,
                ],
            )
        inserted += 1
    return inserted


def insert_finlab_runtime_tables(manifest: dict[str, Any]) -> dict[str, int]:
    return {
        "canonical_trading_restrictions": insert_finlab_trading_restrictions(manifest),
        "canonical_trading_restrictions_deleted_old": cleanup_finlab_trading_restrictions(),
        "external_evidence_items": insert_finlab_cnyes_evidence(manifest),
    }


def parse_canonical_datasets(raw: str | None) -> list[str]:
    if not raw:
        return list(DEFAULT_CANONICAL_DATASETS)
    values = [item.strip() for item in raw.split(",") if item.strip()]
    if not values:
        return list(DEFAULT_CANONICAL_DATASETS)
    if "canonical_broker_flow_daily" in values and "canonical_broker_rank_daily" not in values:
        values.append("canonical_broker_rank_daily")
    return values


def parse_lanes(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [item.strip() for item in raw.split(",") if item.strip()]


def default_canonical_window(*, generated_at: str, window_days: int) -> tuple[str, str]:
    end = datetime.fromisoformat(generated_at).date()
    start = end - timedelta(days=max(0, window_days))
    return start.isoformat(), end.isoformat()


FINLAB_OPS_METADATA_TABLES = {
    "data_source_inventory",
    "finlab_materialization_manifest",
    "finlab_materialization_receipts_v1",
}

FINLAB_MARKET_TABLES = {
    "canonical_market_daily",
    "canonical_chip_daily",
    "canonical_institutional_amount_daily",
    "canonical_market_index_daily",
    "canonical_futures_daily",
    "canonical_market_summary_daily",
    "canonical_regime_context_daily",
    "canonical_revenue_monthly",
    "canonical_fundamental_features",
    "canonical_broker_flow_daily",
    "canonical_broker_rank_daily",
    "canonical_lineage_runs",
    "finlab_taxonomy_tags",
    "source_quality_metrics",
}


def canonical_lineage_storage(datasets: Iterable[str], *, dry_run: bool) -> str:
    """'ref' once market migration 0016 is live; otherwise rows keep inline lineage_json.

    The probe prepares every object the ref writes name; LIMIT 0 reads no rows. Inline lineage
    is always a valid write, so a missing migration or a failed probe costs bytes, not the night.
    """
    from services.finlab_canonical_materializer import LINEAGE_REF_TABLES

    if not LINEAGE_REF_TABLES.intersection(datasets):
        return "inline:no_ref_tables"
    if not market_domain_active():
        return "inline:market_domain_inactive"
    if dry_run:
        return "ref:unprobed_dry_run"

    probe = "SELECT " + ", ".join(
        f"(SELECT lineage_id FROM {table} LIMIT 0)"
        for table in ("canonical_lineage_runs", *sorted(LINEAGE_REF_TABLES))
    )
    try:
        market_d1_query(probe)
    except Exception as exc:
        message = str(exc).lower()
        reason = "migration_0016_missing" if "no such" in message else f"probe_failed:{type(exc).__name__}"
        print(f"[finlab-backfill] canonical lineage stays inline: {reason}", flush=True)
        return f"inline:{reason}"
    return "ref"


def partition_finlab_canonical_statements(
    statements: list[tuple[str, list[Any]]],
    *,
    market_active: bool | None = None,
) -> tuple[
    list[tuple[str, list[Any]]],
    list[tuple[str, list[Any]]],
    list[tuple[str, list[Any]]],
]:
    legacy: list[tuple[str, list[Any]]] = []
    ops: list[tuple[str, list[Any]]] = []
    market: list[tuple[str, list[Any]]] = []
    route_market = market_domain_active() if market_active is None else market_active
    for statement in statements:
        sql = statement[0]
        match = re.search(r"\b(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|UPDATE)\s+[\"`]?([a-z_][a-z0-9_]*)", sql, re.IGNORECASE)
        if not match:
            match = re.search(
                r"\bDELETE\s+FROM\s+[\"\x60]?([a-z_][a-z0-9_]*)",
                sql,
                re.IGNORECASE,
            )
        target = match.group(1).lower() if match else ""
        if target in FINLAB_OPS_METADATA_TABLES:
            ops.append(statement)
        elif route_market and target in FINLAB_MARKET_TABLES:
            market.append(statement)
        else:
            legacy.append(statement)
    return legacy, ops, market


def require_finlab_write_ack(result: dict[str, Any], expected: int, *, phase: str) -> None:
    if int(result.get("error_count") or 0) or int(result.get("success_count") or 0) != expected:
        raise RuntimeError(f"finlab_canonical_{phase}_write_incomplete_before_receipt")


def _unverified_rebase(status: str, stage: str, exc: Exception | None = None, **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"status": status, "stage": stage, **extra}
    if exc is not None:
        out["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
    return out


# Daily adjusted-price rebase repair budget (Wei 12/14: keep 50k/day). Events larger than
# this cap are repaired across consecutive daily runs in whole-stock batches, pinned via
# canonical_adjusted_rebase_repairs_v1 until the remaining count reaches zero.
ADJUSTED_REBASE_MAX_STATEMENTS = 50_000
CORE_IDENTITY_CHUNK = 90  # D1 binds at most 100 parameters per query
# Each daily run rewrites its own window from its capture, and the window moves one trading date per run.
# After n runs in a row skip or fail the check, the stale history still shows on the n-th trading date
# before today's window, so comparing the last N dates finds it while fewer than N runs in a row missed.
ADJUSTED_REBASE_ANCHOR_DATES = 20
# Calendar lookback before window_start for pre-repair k-break detection: covers priceHorizonProjection
# DEFAULT_LOOKBACK_DAYS (120) + h10 (~14 calendar days) + buffer (contract-tested against TS constant).
ADJUSTED_REBASE_KBREAK_LOOKBACK_DAYS = 150
ADJUSTED_REBASE_PROJECTED_RUNS_ERROR_THRESHOLD = 20


def load_open_rebase_events(query: Any) -> list[dict[str, Any]]:
    """Return open multi-day rebase events from ops ledger, keeping each event's initial anchor_dates."""
    try:
        rows = query(
            "SELECT run_id, event_id, anchor_dates_json, remaining_count "
            "FROM canonical_adjusted_rebase_repairs_v1 "
            "WHERE event_closed_at IS NULL AND remaining_count > 0 "
            "ORDER BY created_at ASC",
            [],
            domain="ops",
        )
    except Exception as exc:
        if "no such table" in str(exc).lower():
            return []
        raise
    by_event: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        event_id = str(row.get("event_id") or "").strip()
        if not event_id or event_id in by_event:
            continue
        try:
            anchors = json.loads(str(row.get("anchor_dates_json") or "[]"))
            if not isinstance(anchors, list):
                anchors = []
        except Exception:
            anchors = []
        by_event[event_id] = {
            "run_id": str(row.get("run_id") or ""),
            "event_id": event_id,
            "anchor_dates": sorted({str(d) for d in anchors if str(d)}),
            "remaining_count": int(row.get("remaining_count") or 0),
        }
    return list(by_event.values())


def plan_adjusted_rebase_repair(
    manifest: dict[str, Any],
    *,
    end_date: str | None,
    start_date: str | None = None,
    query: Any = None,
) -> tuple[dict[str, Any], list[tuple[str, list[Any]]]]:
    """Compare stored adjusted closes before this run's upsert window with its sealed capture.

    The window [start_date, end_date] is rewritten from this capture whatever the
    check decides, and consecutive daily windows overlap, so the anchors are the
    last ADJUSTED_REBASE_ANCHOR_DATES capture dates before the window (unioned
    with any open multi-day event's initial pinned anchors from ops ledger).
    A stock with any moved anchor is rewritten in the legacy stock_prices mirror
    and then in canonical_market_daily, date ascending, so a write that stops
    part way leaves the stock's latest anchor stale. When total statements exceed
    ADJUSTED_REBASE_MAX_STATEMENTS, whole stocks are batched in ascending stock_id
    order up to the cap (`checked_partial`) and the remainder continues on later
    runs via pinned anchors. Never raises: a failed read or plan returns an
    unverified status and no statements, and the day's prices are written as usual.
    """
    import polars as pl
    from services.finlab_canonical_materializer import (
        adjusted_vintage_rows,
        build_adjusted_rebase_repair,
        compute_adjusted_rebase_kbreaks,
        load_adjusted_price_vintage,
    )

    query = query or d1_query
    if not end_date:
        return {"status": "not_requested", "reason": "end_date_missing"}, []
    window_start = min(start_date or end_date, end_date)
    try:
        vintage = load_adjusted_price_vintage(Path(manifest["artifact_root"]), end_date=end_date)
    except Exception as exc:
        return _unverified_rebase("unverified_plan_failed", "vintage_load", exc), []
    if vintage.is_empty():
        return {"status": "unverified_no_full_vintage"}, []
    try:
        latest = query("SELECT MAX(date) AS max_date FROM canonical_market_daily "
                       "WHERE source='finlab.price' AND adj_close IS NOT NULL", [], domain="market")
    except Exception as exc:
        return _unverified_rebase("unverified_anchor_read_failed", "market_anchor", exc), []
    stored_through = str((latest or [{}])[0].get("max_date") or "")
    if stored_through > end_date:
        # A replayed older capture would put newer, already repaired history back on its old basis.
        return {"status": "skipped_not_latest", "stored_through": stored_through}, []
    try:
        open_events = load_open_rebase_events(query)
    except Exception as exc:
        return _unverified_rebase("unverified_anchor_read_failed", "ops_open_events", exc), []
    try:
        capture_dates = sorted({str(d) for d in vintage.get_column("date").to_list()})
        today_anchors = [d for d in capture_dates if d < window_start][-ADJUSTED_REBASE_ANCHOR_DATES:]
        pinned_anchors = {
            d for event in open_events for d in event.get("anchor_dates") or []
            if d < window_start
        }
        anchor_dates = sorted(set(today_anchors) | pinned_anchors)
        anchor: list[dict[str, Any]] = []
        for i in range(0, len(anchor_dates), CORE_IDENTITY_CHUNK):
            chunk = anchor_dates[i:i + CORE_IDENTITY_CHUNK]
            anchor.extend(query(
                "SELECT stock_id, date, adj_close FROM canonical_market_daily WHERE source='finlab.price' "
                f"AND adj_close IS NOT NULL AND date IN ({','.join('?' * len(chunk))})",
                chunk, domain="market"))
    except Exception as exc:
        return _unverified_rebase("unverified_anchor_read_failed", "market_anchor", exc), []
    try:
        scan = build_adjusted_rebase_repair(
            vintage, anchor, run_id=manifest["run_id"], canonical_before=window_start, symbols=[])
    except Exception as exc:
        return _unverified_rebase("unverified_plan_failed", "plan", exc), []
    scan.pop("statements", None)
    scan.pop("repair_rows", None)
    scan["window_start"] = window_start
    scan["canonical_rows"] = 0
    scan["legacy_mirror_rows"] = 0
    if (anchor and not scan["checked"]) or (not anchor and stored_through):
        # Nothing stored on the compared dates although older history exists: that history goes unchecked.
        return _unverified_rebase("unverified_anchor_not_in_capture", "plan", stored_through=stored_through, **scan), []
    all_symbols = [item["stock_id"] for item in scan["rebased"]]
    if not all_symbols:
        receipt: dict[str, Any] = {
            "status": "checked",
            **scan,
            "rebased_total": 0,
            "repaired_symbols": [],
            "remaining_count": 0,
            "remaining_statements_estimate": 0,
            "kbreak_dates": [],
        }
        if open_events:
            receipt["events_to_close"] = [event["event_id"] for event in open_events]
        return receipt, []
    try:
        v_rows = adjusted_vintage_rows(vintage).filter(pl.col("stock_id").is_in(all_symbols))
        mirror_counts = {str(s): int(n) for s, n in v_rows.group_by("stock_id").len().iter_rows()}
        canon_counts = {
            str(s): int(n)
            for s, n in v_rows.filter(pl.col("date") < window_start).group_by("stock_id").len().iter_rows()
        }
    except Exception as exc:
        return _unverified_rebase("unverified_plan_failed", "plan", exc), []
    selected_symbols: list[str] = []
    selected_cost = 0
    remaining_symbols: list[str] = []
    remaining_cost = 0
    for sym in all_symbols:
        sym_cost = canon_counts.get(sym, 0) + mirror_counts.get(sym, 0)
        if not remaining_symbols and selected_cost + sym_cost <= ADJUSTED_REBASE_MAX_STATEMENTS:
            selected_symbols.append(sym)
            selected_cost += sym_cost
        else:
            remaining_symbols.append(sym)
            remaining_cost += sym_cost
    if not selected_symbols:
        scan["canonical_rows"] = sum(canon_counts.values())
        return _unverified_rebase("unverified_rebase_too_large", "plan", **scan), []
    try:
        repair = build_adjusted_rebase_repair(
            vintage, anchor, run_id=manifest["run_id"], canonical_before=window_start, symbols=selected_symbols)
    except Exception as exc:
        return _unverified_rebase("unverified_plan_failed", "plan", exc), []
    canonical = list(repair.pop("statements"))
    rows = repair.pop("repair_rows")
    repair["window_start"] = window_start
    repair["canonical_rows"] = len(canonical)
    repair["legacy_mirror_rows"] = 0
    # Compute k-breaks from pre-repair stored adj_close across [window_start - 150d, end_date]
    # so both historical vendor corrections and any seam landing at/inside the daily window are captured.
    kbreak_start = (date.fromisoformat(window_start) - timedelta(days=ADJUSTED_REBASE_KBREAK_LOOKBACK_DAYS)).isoformat()
    kbreak_end = (date.fromisoformat(end_date) + timedelta(days=1)).isoformat()
    kbreak_stored: list[dict[str, Any]] = []
    try:
        for i in range(0, len(selected_symbols), CORE_IDENTITY_CHUNK):
            chunk = selected_symbols[i:i + CORE_IDENTITY_CHUNK]
            kbreak_stored.extend(query(
                "SELECT stock_id, date, adj_close FROM canonical_market_daily "
                f"WHERE source='finlab.price' AND stock_id IN ({','.join('?' * len(chunk))}) "
                "AND date>=? AND date<?",
                [*chunk, kbreak_start, kbreak_end], domain="market"))
        kbreak_dates = compute_adjusted_rebase_kbreaks(vintage, kbreak_stored, symbols=selected_symbols)
    except Exception as exc:
        return _unverified_rebase("unverified_anchor_read_failed", "market_kbreak", exc), []
    ids: dict[str, Any] = {}
    try:
        for i in range(0, len(selected_symbols), CORE_IDENTITY_CHUNK):
            chunk = selected_symbols[i:i + CORE_IDENTITY_CHUNK]
            identities = query(f"SELECT id, symbol FROM stocks WHERE symbol IN ({','.join('?' * len(chunk))})",
                               chunk, domain="core")
            ids.update({str(item["symbol"]): item["id"] for item in identities})
    except Exception as exc:
        return _unverified_rebase("unverified_anchor_read_failed", "core_identity", exc), []
    mirror = [("UPDATE stock_prices SET adj_close=? WHERE stock_id=? AND date=?",
               [row["adj_close"], ids[row["stock_id"]], row["date"]])
              for row in rows.iter_rows(named=True) if row["stock_id"] in ids]
    repair["legacy_mirror_rows"] = len(mirror)
    repair["legacy_mirror_unmapped"] = sorted(set(selected_symbols) - set(ids))
    repair["event_id"] = open_events[0]["event_id"] if open_events else str(manifest["run_id"])
    repair["continued_open_event"] = bool(open_events)
    repair["rebased_total"] = len(all_symbols)
    repair["repaired_symbols"] = selected_symbols
    repair["remaining_count"] = len(remaining_symbols)
    repair["remaining_statements_estimate"] = remaining_cost
    repair["kbreak_dates"] = kbreak_dates
    if remaining_symbols:
        repair["projected_runs"] = math.ceil(remaining_cost / ADJUSTED_REBASE_MAX_STATEMENTS)
        return {"status": "checked_partial", **repair}, mirror + canonical
    return {"status": "checked", **repair}, mirror + canonical


UNVERIFIED_ADJUSTED_REBASE_REASONS = {
    "unverified_no_full_vintage": "has no full vintage",
    "unverified_anchor_read_failed": "could not read the stored anchor",
    "unverified_plan_failed": "could not plan the repair",
    "unverified_anchor_not_in_capture": "has no capture rows for the stored anchor",
    "unverified_rebase_too_large": "found a rebase too large for the daily batch (use tools/canonical_adj_repair.py)",
    "ledger_write_failed": "could not record the repair ledger before writing",
    "repair_write_failed": "could not write the repair",
    "skipped_not_latest": "is older than the stored history (a replayed capture)",
}


def report_partial_adjusted_rebase(run_id: str, end_date: str | None, rebase: dict[str, Any]) -> str:
    """Record a multi-day partial adjusted-price rebase progress log in ops system_logs; never raises."""
    repaired_count = len(rebase.get("repaired_symbols") or [])
    rebased_total = int(rebase.get("rebased_total") or repaired_count)
    remaining_count = int(rebase.get("remaining_count") or 0)
    projected_runs = int(rebase.get("projected_runs") or 0)
    level = "error" if projected_runs > ADJUSTED_REBASE_PROJECTED_RUNS_ERROR_THRESHOLD else "warn"
    message = (
        f"finlab adjusted rebase partial for {end_date}: run {run_id} "
        f"repaired {repaired_count}/{rebased_total} stocks, {remaining_count} remaining "
        f"(~{projected_runs} runs)"
    )
    print(f"[finlab-adjusted-rebase] {message}", file=sys.stderr)
    meta = {
        "run_id": run_id,
        "event_id": rebase.get("event_id"),
        "end_date": end_date,
        "status": rebase.get("status"),
        "blocking": False,
        "repaired_count": repaired_count,
        "rebased_total": rebased_total,
        "remaining_count": remaining_count,
        "remaining_statements_estimate": int(rebase.get("remaining_statements_estimate") or 0),
        "projected_runs": projected_runs,
        "kbreak_dates": rebase.get("kbreak_dates") or [],
    }
    try:
        result = ops_d1_batch_execute([(
            "INSERT INTO system_logs (level, cron_name, message, meta, created_at) VALUES (?, ?, ?, ?, datetime('now'))",
            [level, "finlab-adjusted-rebase", message, json.dumps(meta, sort_keys=True)],
        )], timeout=60.0)
        if int((result or {}).get("error_count") or 0):
            print("[finlab-adjusted-rebase] partial_alert_failed system_logs write errors", file=sys.stderr)
            return "failed"
        return "system_logs"
    except Exception as exc:
        print(f"[finlab-adjusted-rebase] partial_alert_failed {type(exc).__name__}: {exc}", file=sys.stderr)
        return "failed"


def report_unverified_adjusted_rebase(run_id: str, end_date: str | None, rebase: dict[str, Any] | None = None) -> str:
    """Record a run whose anchor check or repair did not complete in ops system_logs; warn-only, never raises."""
    rebase = rebase or {"status": "unverified_no_full_vintage"}
    status = rebase["status"]
    message = (f"finlab adjusted rebase unverified for {end_date}: run {run_id} "
               f"{UNVERIFIED_ADJUSTED_REBASE_REASONS[status]}, the run continued without the anchor check")
    if status != "skipped_not_latest":
        # Past this many missed runs in a row the stale rows leave the compared dates and the check goes quiet.
        message += (f"; a stale basis stays detectable only while fewer than {ADJUSTED_REBASE_ANCHOR_DATES} "
                    "sealed runs in a row miss the check (tools/canonical_adj_repair.py repairs it after that)")
    print(f"[finlab-adjusted-rebase] {message}", file=sys.stderr)
    meta = {"run_id": run_id, "end_date": end_date, "status": status, "blocking": False,
            **{key: rebase[key] for key in ("stage", "error", "window_start", "stored_through") if key in rebase},
            **({"rebased_count": len(rebase["rebased"])} if "rebased" in rebase else {}),
            **({"anchor_first": rebase["anchor_dates"][0], "anchor_last": rebase["anchor_dates"][-1]}
               if rebase.get("anchor_dates") else {})}
    try:
        result = ops_d1_batch_execute([(
            "INSERT INTO system_logs (level, cron_name, message, meta, created_at) VALUES (?, ?, ?, ?, datetime('now'))",
            ["warn", "finlab-adjusted-rebase", message, json.dumps(meta, sort_keys=True)],
        )], timeout=60.0)
        if int((result or {}).get("error_count") or 0):
            print("[finlab-adjusted-rebase] alert_failed system_logs write errors", file=sys.stderr)
            return "failed"
        return "system_logs"
    except Exception as exc:
        print(f"[finlab-adjusted-rebase] alert_failed {type(exc).__name__}: {exc}", file=sys.stderr)
        return "failed"


def load_regime_context_released_floors(query_fn: Any = None) -> dict[str, str]:
    """F1 (Card #631 PR-1): read MK-6a released-date floors for canonical_regime_context_daily
    (non-BI 90s + tw_business_indicators 250s) in one covering-index query so 370d lookbacks
    never trigger market/0019 BEFORE INSERT ABORT on already-drained dates."""
    if query_fn is None and d1_unavailable("load_regime_context_released_floors"):
        return {}
    run_query = query_fn or market_d1_query
    try:
        rows = run_query(
            "SELECT dataset_id, substr(MAX(artifact_id), -10) AS floor_date "
            "FROM market_retention_releases_v1 "
            "WHERE dataset_id IN ('canonical_regime_context_daily:released_floor', "
            "'canonical_regime_context_tw_business_indicators:released_floor') "
            "GROUP BY dataset_id",
            [],
        )
    except Exception as exc:
        if "no such table" in str(exc).lower():
            return {}
        print(f"[finlab-backfill] regime_context released floors unread {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return {}
    floors: dict[str, str] = {}
    for row in rows or []:
        ds = str(row.get("dataset_id") or "").strip()
        floor_date = str(row.get("floor_date") or "").strip()
        if ds and len(floor_date) == 10:
            floors[ds] = floor_date
    return floors


def materialize_canonical_to_d1(
    manifest: dict[str, Any],
    *,
    start_date: str | None,
    end_date: str | None,
    datasets: list[str],
    limit_per_dataset: int | None = None,
    chunk_size: int = 250,
    dry_run: bool = False,
    canonical_outputs: Any | None = None,
    rebase_query: Any = None,
    keep_existing_when_null_tables: frozenset[str] | set[str] | None = None,
) -> dict[str, Any]:
    from services.finlab_canonical_materializer import (
        REGIME_CONTEXT_BI_FLOOR_DATASET,
        REGIME_CONTEXT_DEFAULT_FLOOR_DATASET,
        build_d1_upsert_statements,
        build_market_domain_insert_statements,
        filter_regime_context_rows_by_released_floors,
        materialize_finlab_canonical_outputs,
    )

    manifest_lanes = {
        str(dataset.get("lane") or "").strip()
        for dataset in manifest.get("datasets") or []
        if isinstance(dataset, dict)
    }
    include_emerging = bool(manifest_lanes & EMERGING_LANES)
    regime_context_floors: dict[str, str] = {}
    if ("canonical_regime_context_daily" in datasets or not datasets) and (not dry_run or rebase_query is not None):
        regime_context_floors = load_regime_context_released_floors(
            (lambda sql, params=None: rebase_query(sql, params or [], domain="market")) if rebase_query is not None else None,
        )
    outputs = canonical_outputs or materialize_finlab_canonical_outputs(
        manifest["artifact_root"],
        run_id=manifest["run_id"],
        generated_at=manifest["generated_at"],
        start_date=start_date,
        end_date=end_date,
        limit_per_dataset=limit_per_dataset,
        datasets=datasets,
        include_emerging=include_emerging,
        regime_context_floors=regime_context_floors or None,
    )
    if canonical_outputs is not None and regime_context_floors and getattr(outputs, "canonical_regime_context_daily", None):
        outputs.canonical_regime_context_daily = filter_regime_context_rows_by_released_floors(
            outputs.canonical_regime_context_daily,
            default_floor=regime_context_floors.get(REGIME_CONTEXT_DEFAULT_FLOOR_DATASET),
            tw_business_indicators_floor=regime_context_floors.get(REGIME_CONTEXT_BI_FLOOR_DATASET),
        )
    lineage_storage = canonical_lineage_storage(datasets, dry_run=dry_run)
    all_statements = build_d1_upsert_statements(
        outputs,
        lineage_refs=lineage_storage.startswith("ref"),
        keep_when_null_tables=keep_existing_when_null_tables,
    )
    statements, ops_statements, routed_market_statements = partition_finlab_canonical_statements(all_statements)
    core_statements = [s for s in statements if re.match(r'INSERT INTO stocks\b', s[0], re.I)]
    statements = [s for s in statements if not re.match(r'INSERT INTO stocks\b', s[0], re.I)]
    # Calendar observations precede canonical prices. A partial data write must
    # leave a visible session gap, not erase the date from the checking calendar.
    market_statements = build_market_domain_insert_statements(outputs) + routed_market_statements
    # The anchor is read before today's rows land; a dry run checks only with an injected reader.
    adjusted_rebase: dict[str, Any] = {"status": "not_requested"}
    rebase_statements: list[tuple[str, list[Any]]] = []
    if "canonical_market_daily" in datasets and (not dry_run or rebase_query is not None):
        adjusted_rebase, rebase_statements = plan_adjusted_rebase_repair(
            manifest, start_date=start_date, end_date=end_date, query=rebase_query)
    apply_result = {"total": len(statements) + len(core_statements) + len(ops_statements) + len(market_statements) + len(rebase_statements), "success_count": 0, "error_count": 0, "changes_total": 0, "dry_run": True}
    writes_by_domain = {"legacy": len(statements), "ops": len(ops_statements), "market": len(market_statements)}
    if rebase_statements:
        writes_by_domain["market_rebase_repair"] = len(rebase_statements)
    if core_statements:
        writes_by_domain['core'] = len(core_statements)
    if not dry_run:
        apply_result = {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0}
    if not dry_run and core_statements:
        # Refuse before ANY data/receipt writes if rollout prerequisites lag.
        d1_query('SELECT listing_market,listed_date_source,listing_observed_at,listing_checksum FROM stocks LIMIT 0', domain='core')
        triggers = d1_query("SELECT sql FROM sqlite_master WHERE type='trigger' AND name='stocks_listing_capture_conflict'", domain='core')
        trigger = ' '.join(str(triggers[0].get('sql') or '').lower().split()) if len(triggers) == 1 else ''
        if not all(part in trigger for part in (
            'before update of listing_observed_at,listing_checksum on stocks',
            'new.listing_observed_at=old.listing_observed_at',
            'new.listing_checksum is not old.listing_checksum',
            "raise(abort,'stocks_listing_capture_conflict')",
        )):
            raise RuntimeError('finlab_core_listing_immutable_capture_migration_missing')
        core_result = d1_batch_execute(
            core_statements, timeout=120., chunk_size=chunk_size, domain='core', retry_transient=True)
        require_finlab_write_ack(core_result, len(core_statements), phase='core_security_master')
        apply_result = dict(core_result)
    # Canonical statements are upserts, guarded prunes and idempotent metric updates, so a chunk that hit a
    # transient proxy failure is replayed as-is.
    if not dry_run and statements:
        legacy_result = controller_d1_batch_execute(statements, timeout=120.0, chunk_size=chunk_size,
                                                    retry_transient=True)
        if legacy_result is None:
            from services.d1_client import batch_execute

            legacy_result = batch_execute(statements, timeout=120.0, chunk_size=chunk_size)
        require_finlab_write_ack(legacy_result, len(statements), phase="data")
        apply_result = {key: int(apply_result.get(key) or 0) + int(legacy_result.get(key) or 0)
                        for key in ('total', 'success_count', 'error_count', 'changes_total')}
    def market_batch(batch: list[tuple[str, list[Any]]]) -> dict[str, Any]:
        if market_domain_active():
            return d1_batch_execute(batch, timeout=120.0, chunk_size=chunk_size, domain="market", retry_transient=True)
        from services import d1_client
        from services.d1_domain_client import D1DataDomain, shadow_database_id_for_domain

        return d1_client._raw_batch_execute(
            batch, timeout=120.0, chunk_size=chunk_size, database_id=shadow_database_id_for_domain(D1DataDomain.MARKET))

    if not dry_run and market_statements:
        from services.finlab_canonical_materializer import execute_taxonomy_guarded_statements

        if not controller_d1_proxy_configured() and any("finlab_taxonomy_tags" in sql for sql, _ in market_statements):
            market_result = execute_taxonomy_guarded_statements(
                market_statements,
                executor=market_batch,
                chunk_size=chunk_size,
            )
        else:
            market_result = market_batch(market_statements)
        require_finlab_write_ack(market_result, len(market_statements), phase="data")
        apply_result = {
            "total": int(apply_result.get("total") or 0) + int(market_result.get("total") or 0),
            "success_count": int(apply_result.get("success_count") or 0) + int(market_result.get("success_count") or 0),
            "error_count": int(apply_result.get("error_count") or 0) + int(market_result.get("error_count") or 0),
            "changes_total": int(apply_result.get("changes_total") or 0) + int(market_result.get("changes_total") or 0),
        }
    taxonomy_prune_skips = (
        report_taxonomy_prune_skips(outputs.generated_at)
        if not dry_run and outputs.finlab_taxonomy_tags else []
    )
    # Close any open multi-day rebase events once pinned-anchor verification observes 0 remaining stocks.
    if not dry_run and adjusted_rebase.get("events_to_close"):
        close_stmts = [
            (
                "UPDATE canonical_adjusted_rebase_repairs_v1 "
                "SET event_closed_at=CURRENT_TIMESTAMP "
                "WHERE event_id=? AND event_closed_at IS NULL",
                [event_id],
            )
            for event_id in adjusted_rebase["events_to_close"]
        ]
        try:
            close_result = ops_d1_batch_execute(close_stmts, timeout=60.0)
            require_finlab_write_ack(close_result, len(close_stmts), phase="rebase_event_close")
            adjusted_rebase["events_closed"] = list(adjusted_rebase["events_to_close"])
        except Exception as exc:
            print(f"[finlab-adjusted-rebase] event_close_failed {type(exc).__name__}: {exc}", file=sys.stderr)
    # The repair rides its own batch after today's rows: first write ops ledger status='planned'
    # (fail-safe: if ledger write fails, skip market repair so stale anchors retry next run),
    # then apply market repair and update ledger status to 'applied' or 'write_failed'.
    if not dry_run and rebase_statements:
        ledger_planned = False
        try:
            plan_stmt = [(
                "INSERT INTO canonical_adjusted_rebase_repairs_v1 ("
                "run_id, event_id, business_date, window_start, status, "
                "rebased_total, repaired_count, remaining_count, "
                "repair_statements, remaining_statements_estimate, "
                "anchor_dates_json, kbreak_dates_json, repaired_symbols_json"
                ") VALUES (?, ?, ?, ?, 'planned', ?, ?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(run_id) DO UPDATE SET "
                "event_id=excluded.event_id, business_date=excluded.business_date, "
                "window_start=excluded.window_start, status='planned', "
                "rebased_total=excluded.rebased_total, repaired_count=excluded.repaired_count, "
                "remaining_count=excluded.remaining_count, repair_statements=excluded.repair_statements, "
                "remaining_statements_estimate=excluded.remaining_statements_estimate, "
                "anchor_dates_json=excluded.anchor_dates_json, kbreak_dates_json=excluded.kbreak_dates_json, "
                "repaired_symbols_json=excluded.repaired_symbols_json, "
                "applied_at=NULL, labels_done_at=NULL, event_closed_at=NULL",
                [
                    manifest["run_id"],
                    adjusted_rebase.get("event_id") or manifest["run_id"],
                    str(end_date),
                    str(adjusted_rebase.get("window_start") or end_date),
                    int(adjusted_rebase.get("rebased_total") or 0),
                    len(adjusted_rebase.get("repaired_symbols") or []),
                    int(adjusted_rebase.get("remaining_count") or 0),
                    len(rebase_statements),
                    int(adjusted_rebase.get("remaining_statements_estimate") or 0),
                    json.dumps(adjusted_rebase.get("anchor_dates") or []),
                    json.dumps(adjusted_rebase.get("kbreak_dates") or []),
                    json.dumps(adjusted_rebase.get("repaired_symbols") or []),
                ],
            )]
            plan_result = ops_d1_batch_execute(plan_stmt, timeout=60.0)
            require_finlab_write_ack(plan_result, 1, phase="rebase_ledger_plan")
            ledger_planned = True
        except Exception as exc:
            adjusted_rebase.update(_unverified_rebase(
                "ledger_write_failed", "ops_ledger", exc, checked_status=adjusted_rebase["status"]))
        if ledger_planned:
            try:
                repair_result = market_batch(rebase_statements)
                require_finlab_write_ack(repair_result, len(rebase_statements), phase="rebase_repair")
                adjusted_rebase["apply_result"] = repair_result
                close_immediately = (
                    int(adjusted_rebase.get("remaining_count") or 0) == 0
                    and not adjusted_rebase.get("continued_open_event")
                )
                applied_sql = (
                    "UPDATE canonical_adjusted_rebase_repairs_v1 "
                    "SET status='applied', applied_at=CURRENT_TIMESTAMP, event_closed_at=CURRENT_TIMESTAMP "
                    "WHERE run_id=?"
                    if close_immediately else
                    "UPDATE canonical_adjusted_rebase_repairs_v1 "
                    "SET status='applied', applied_at=CURRENT_TIMESTAMP "
                    "WHERE run_id=?"
                )
                try:
                    ops_d1_batch_execute([(applied_sql, [manifest["run_id"]])], timeout=60.0)
                except Exception as ledger_exc:
                    print(f"[finlab-adjusted-rebase] ledger_applied_update_failed {type(ledger_exc).__name__}: {ledger_exc}", file=sys.stderr)
            except Exception as exc:
                try:
                    ops_d1_batch_execute([(
                        "UPDATE canonical_adjusted_rebase_repairs_v1 SET status='write_failed' WHERE run_id=?",
                        [manifest["run_id"]],
                    )], timeout=60.0)
                except Exception as ledger_exc:
                    print(f"[finlab-adjusted-rebase] ledger_fail_update_failed {type(ledger_exc).__name__}: {ledger_exc}", file=sys.stderr)
                adjusted_rebase.update(_unverified_rebase("repair_write_failed", "write", exc, checked_status=adjusted_rebase["status"]))
    if not dry_run and adjusted_rebase.get("status") in UNVERIFIED_ADJUSTED_REBASE_REASONS:
        adjusted_rebase["alert"] = report_unverified_adjusted_rebase(manifest["run_id"], end_date, adjusted_rebase)
    elif not dry_run and adjusted_rebase.get("status") == "checked_partial":
        adjusted_rebase["alert"] = report_partial_adjusted_rebase(manifest["run_id"], end_date, adjusted_rebase)
    # Publish metadata only after all data-domain writes have succeeded.
    if not dry_run and ops_statements:
        require_finlab_write_ack(apply_result, len(statements) + len(core_statements) + len(market_statements), phase="data")
        ops_result = ops_d1_batch_execute(
            ops_statements, timeout=120.0, chunk_size=chunk_size, retry_transient=True)
        require_finlab_write_ack(ops_result, len(ops_statements), phase="ops")
        apply_result = {key: int(apply_result.get(key) or 0) + int(ops_result.get(key) or 0)
                        for key in ("total", "success_count", "error_count", "changes_total")}
    return {
        "schema_version": "finlab-canonical-d1-apply-v1",
        "run_id": manifest["run_id"],
        "generated_at": manifest["generated_at"],
        "artifact_root": manifest["artifact_root"],
        "start_date": start_date,
        "end_date": end_date,
        "datasets": datasets,
        "row_counts": outputs.manifest.get("row_counts", {}),
        "taxonomy_prune_skips": taxonomy_prune_skips,
        "statement_count": len(statements) + len(core_statements) + len(ops_statements) + len(market_statements) + len(rebase_statements),
        "writes_by_domain": writes_by_domain,
        "apply_result": apply_result,
        "adjusted_rebase": adjusted_rebase,
        "lineage_storage": lineage_storage,
        "checksum": outputs.manifest.get("checksum"),
    }


def canonical_datasets_for_source_key_blockers(blockers: Iterable[dict[str, Any]]) -> set[str]:
    datasets: set[str] = set()
    for blocker in blockers or []:
        lane = str((blocker or {}).get("lane") or "").strip()
        if not lane:
            continue
        for dataset in FINLAB_CANONICAL_DATASETS_BY_LANE.get(lane, [canonical_table_for_lane(lane)]):
            datasets.add(dataset)
    return datasets


def materialize_canonical_plan_to_d1(
    manifest: dict[str, Any],
    *,
    start_date: str | None,
    end_date: str | None,
    datasets: list[str],
    source_key_blockers: list[dict[str, Any]] | None = None,
    limit_per_dataset: int | None = None,
    chunk_size: int = 250,
    dry_run: bool = False,
    keep_existing_when_null_tables: frozenset[str] | set[str] | None = None,
) -> dict[str, Any]:
    requested = list(dict.fromkeys(datasets))
    blocked = canonical_datasets_for_source_key_blockers(source_key_blockers or [])
    ready = [dataset for dataset in requested if dataset not in blocked]
    per_dataset: dict[str, dict[str, Any]] = {}
    row_counts: dict[str, int] = {}
    failed: list[str] = []
    totals = {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0, "dry_run": dry_run}

    for dataset in sorted(blocked):
        per_dataset[dataset] = {
            "status": "materializer_blocked",
            "reason": "source_key_blockers",
            "blockers": [
                blocker for blocker in source_key_blockers or []
                if dataset in FINLAB_CANONICAL_DATASETS_BY_LANE.get(str(blocker.get("lane") or ""), [])
            ],
        }

    for dataset in ready:
        effective_chunk_size = canonical_dataset_chunk_size(dataset, chunk_size)
        try:
            if dataset == "canonical_trading_restrictions":
                # FinLab's table and ESB wide frames have a dedicated canonical
                # parser and do not map through FinLabCanonicalOutputs.
                inserted = 0 if dry_run else insert_finlab_trading_restrictions(manifest)
                statement_count = 0 if dry_run else max(1, inserted)
                row_counts[dataset] = inserted
                totals["total"] += statement_count
                totals["success_count"] += statement_count
                totals["changes_total"] += inserted
                per_dataset[dataset] = {
                    "status": "ok",
                    "chunk_size": effective_chunk_size,
                    "materializer": "finlab_trading_restrictions_direct",
                    "canonical_rows": inserted,
                    "empty_is_valid": True,
                }
                continue
            result = materialize_canonical_to_d1(
                manifest,
                start_date=start_date,
                end_date=end_date,
                datasets=[dataset],
                limit_per_dataset=limit_per_dataset,
                chunk_size=effective_chunk_size,
                dry_run=dry_run,
                keep_existing_when_null_tables=keep_existing_when_null_tables,
            )
            validate_canonical_apply_result(result, dry_run=dry_run)
            apply_result = result.get("apply_result") if isinstance(result.get("apply_result"), dict) else {}
            for key in ("total", "success_count", "error_count", "changes_total"):
                totals[key] = int(totals.get(key) or 0) + int(apply_result.get(key) or 0)
            for name, count in (result.get("row_counts") or {}).items():
                row_counts[str(name)] = int(count or 0)
            per_dataset[dataset] = {
                "status": "ok",
                "chunk_size": effective_chunk_size,
                "result": result,
            }
        except Exception as exc:
            failed.append(dataset)
            per_dataset[dataset] = {
                "status": "materializer_failed",
                "chunk_size": effective_chunk_size,
                "error_code": type(exc).__name__,
                "error_message": str(exc)[:500],
            }

    if failed or blocked:
        status = "materializer_blocked" if blocked and not ready and not failed else "partial_failed"
    else:
        status = "ready"
    return {
        "schema_version": "finlab-canonical-d1-apply-plan-v1",
        "run_id": manifest["run_id"],
        "generated_at": manifest["generated_at"],
        "artifact_root": manifest["artifact_root"],
        "start_date": start_date,
        "end_date": end_date,
        "status": status,
        "requested_datasets": requested,
        "ready_datasets": ready,
        "blocked_datasets": sorted(blocked),
        "failed_datasets": failed,
        "materialized_datasets": [dataset for dataset in ready if per_dataset.get(dataset, {}).get("status") == "ok"],
        "per_dataset": per_dataset,
        "row_counts": row_counts,
        "statement_count": int(totals.get("total") or 0),
        "apply_result": totals,
    }


def validate_canonical_apply_result(result: dict[str, Any] | None, *, dry_run: bool = False) -> None:
    if dry_run:
        return
    if not isinstance(result, dict):
        raise RuntimeError("canonical_d1_apply missing after requested apply")

    apply_result = result.get("apply_result") if isinstance(result.get("apply_result"), dict) else {}
    error_count = int(apply_result.get("error_count") or 0)
    success_count = int(apply_result.get("success_count") or 0)
    statement_count = int(result.get("statement_count") or 0)
    if error_count > 0:
        raise RuntimeError(f"canonical_d1_apply failed: error_count={error_count}")
    if statement_count <= 0 or success_count <= 0:
        raise RuntimeError(
            f"canonical_d1_apply wrote no D1 statements: statement_count={statement_count} success_count={success_count}"
        )

    row_counts = result.get("row_counts") if isinstance(result.get("row_counts"), dict) else {}
    row_total = sum(int(value or 0) for value in row_counts.values())
    if row_total <= 0:
        raise RuntimeError("canonical_d1_apply produced zero canonical rows")


def canonical_table_for_lane(lane: str) -> str:
    if lane == "market_summary":
        return "canonical_market_summary_daily"
    if lane == "regime_context":
        return "canonical_regime_context_daily"
    if "price" in lane or lane == "global_context":
        return "canonical_market_daily"
    if "chip" in lane:
        return "canonical_chip_daily"
    if "revenue" in lane:
        return "canonical_revenue_monthly"
    if "fundamental" in lane or lane == "financial_statement":
        return "canonical_fundamental_features"
    return "data_source_inventory"


def checksum_manifest(payload: dict[str, Any]) -> str:
    import hashlib

    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def main() -> int:
    D1_PROXY_RETRIES.clear()  # Modal reuses the container, and with it this module, across runs.
    parser = argparse.ArgumentParser(description="Run FinLab V4 remote backfill and D1 summary writeback.")
    parser.add_argument("--years", type=int, choices=[3, 5], required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--output-dir", default=str(ROOT / "data" / "finlab_remote_backfill"))
    parser.add_argument("--write-d1", action="store_true")
    parser.add_argument("--gcs-bucket", default=os.environ.get("GCS_BUCKET_NAME", ""))
    parser.add_argument("--gcs-prefix", default="finlab/v4/backfill")
    parser.add_argument("--apply-canonical-d1", action="store_true", help="Materialize row-level canonical tables from this run and upsert them to D1.")
    parser.add_argument("--canonical-start-date", default="", help="Inclusive canonical materialization start date. Defaults to generated_at - window days.")
    parser.add_argument("--canonical-end-date", default="", help="Inclusive canonical materialization end date. Defaults to generated_at date.")
    parser.add_argument("--canonical-window-days", type=int, default=7, help="Daily incremental canonical window when explicit dates are omitted.")
    parser.add_argument("--canonical-datasets", default=",".join(DEFAULT_CANONICAL_DATASETS), help="Comma-separated canonical output datasets.")
    parser.add_argument("--canonical-limit-per-dataset", type=int, default=0)
    parser.add_argument("--canonical-d1-chunk-size", type=int, default=250)
    parser.add_argument(
        "--canonical-keep-existing-when-null",
        default="",
        help="Comma-separated canonical tables whose upsert preserves existing non-null columns when incoming values are NULL.",
    )
    parser.add_argument("--canonical-dry-run", action="store_true")
    parser.add_argument("--lanes", default="", help="Comma-separated FinLab source lanes to materialize. Empty means all CORE_SPECS lanes.")
    parser.add_argument("--key-scope-json", default="", help="JSON object/list limiting data.get calls to lane fields.")
    parser.add_argument("--fundamental-training-fields-only", action="store_true",
                        help="Limit fundamental_factor_diversity to the fields training/serving consume.")
    parser.add_argument("--reuse-successful-artifacts", action="store_true", help="Allow materializer repair to reuse previous successful key artifacts.")
    parser.add_argument("--sealed-raw-root", default="", help="Explicit sealed daily numeric capture; no SDK fallback.")
    parser.add_argument("--sealed-raw-receipt-sha256", default="", help="Exact SHA256 of the sealed capture.json.")
    parser.add_argument("--financial-lifecycle-manifest", default="", help="Pinned official lifecycle evidence for this exact sealed financial window.")
    parser.add_argument("--financial-lifecycle-sha256", default="", help="Exact SHA256 of the lifecycle manifest.")
    parser.add_argument("--price-venue-scope-manifest", default="", help="Exact official ROTC-to-listed eligibility comparison contract.")
    parser.add_argument("--price-venue-scope-sha256", default="", help="SHA256 of the exact price venue scope contract.")
    parser.add_argument("--monthly-contract-manifest", default="", help="Pinned FinLab locked-monthly date contract for the sealed capture.")
    parser.add_argument("--monthly-contract-sha256", default="", help="Exact SHA256 of the monthly source contract.")
    parser.add_argument("--source-start-date", default="", help="Inclusive source materialization start date. Defaults to --years lookback.")
    parser.add_argument("--training-capture-start-date", default="", help="Optional full training-history start; must not follow the daily source start. Defaults to --years history.")
    parser.add_argument("--source-end-date", default="", help="Inclusive source materialization end date.")
    parser.add_argument("--daily-refresh", action="store_true", help="Reuse verified official history; never bootstrap missing historical sessions in the daily chain.")
    parser.add_argument("--require-official-market-summary", action="store_true", help="Fail daily refresh when TWSE/TPEX market summary rows are incomplete.")
    args = parser.parse_args()

    required_env = [] if args.sealed_raw_root else ["FINLAB_API_KEY"]
    # D1 credentials are required only when this run writes D1; read-only D1 steps
    # skip cleanly without them and are listed under manifest["d1_unavailable"].
    if args.sealed_raw_root and args.apply_canonical_d1:
        # A sealed raw source has no dividend_announcement, so its adj_* keep FinLab's 現增 omission and
        # would put corrected canonical history back on the vendor basis.
        raise SystemExit("--sealed-raw-root cannot be combined with --apply-canonical-d1")
    if (args.write_d1 or args.apply_canonical_d1) and not controller_d1_proxy_configured():
        required_env.extend(CF_D1_ENV)
    missing = [key for key in required_env if not os.environ.get(key)]
    if missing:
        raise SystemExit(f"missing env vars: {','.join(missing)}")

    run_id = args.run_id
    if run_id == "auto":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        run_id = f"finlab-v4-{args.years}y-{stamp}"

    run_dir = Path(args.output_dir) / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    generated_at = utc_now()
    key_scope = parse_key_scope_json(args.key_scope_json)
    requested_lanes = parse_lanes(args.lanes)
    if key_scope and not requested_lanes:
        requested_lanes = sorted(key_scope)
    if args.fundamental_training_fields_only:
        if key_scope:
            raise SystemExit("fundamental_training_fields_only_conflicts_with_key_scope_json")
        if "fundamental_factor_diversity" not in requested_lanes:
            raise SystemExit("fundamental_training_fields_only_requires_explicit_fundamental_lane")
        # A key_scope skips every lane it does not name; an empty field set keeps all of a lane's keys.
        key_scope = {lane: set() for lane in requested_lanes}
        key_scope.update({lane: set(fields) for lane, fields in FUNDAMENTAL_TRAINING_KEY_SCOPE.items()})
    source_start_date = args.source_start_date or None
    source_end_date = args.source_end_date or None
    effective_reuse_successful_artifacts = bool(args.reuse_successful_artifacts and finlab_artifact_reuse_enabled())
    daily_history = None
    if args.daily_refresh and not args.sealed_raw_root:
        if not args.gcs_bucket or not source_end_date:
            raise ValueError('daily_history_requires_bucket_and_date')
        from google.cloud import storage
        from services.daily_history_capture import load_daily_history
        bootstrap = os.environ.get('FINLAB_DAILY_HISTORY_BOOTSTRAP_REF')
        daily_history = load_daily_history(storage.Client().bucket(args.gcs_bucket),
            run_date=source_end_date,capture_prefix=args.gcs_prefix,
            bootstrap_ref=json.loads(bootstrap) if bootstrap else None)
    chip_pit_window_errors: list[dict[str, Any]] = []
    # The window materialize_specs fetches; the post-apply recount reuses it so a run crossing 00:00 UTC
    # does not count StockVision from a day later than FinLab.
    diff_count_start = source_start_date or start_date_for_years(args.years)
    dataset_summaries, diff_reports, source_key_reports, source_key_blockers = materialize_specs(
        years=args.years,
        run_dir=run_dir,
        lanes=requested_lanes,
        chip_pit_window_errors=chip_pit_window_errors,
        source_start_date=diff_count_start,
        count_stockvision=not args.write_d1,
        training_capture_start_date=args.training_capture_start_date or None,
        daily_refresh=args.daily_refresh,
        daily_history=daily_history,
        source_end_date=source_end_date,
        require_official_market_summary=args.require_official_market_summary,
        generated_at=generated_at,
        key_scope=key_scope,
        reuse_successful_artifacts=effective_reuse_successful_artifacts,
        gcs_bucket=args.gcs_bucket,
        gcs_prefix=args.gcs_prefix.rstrip("/"),
        sealed_raw_root=args.sealed_raw_root or None,
        sealed_raw_receipt_sha256=args.sealed_raw_receipt_sha256 or None,
        financial_lifecycle_manifest=args.financial_lifecycle_manifest or None,
        financial_lifecycle_sha256=args.financial_lifecycle_sha256 or None,
        price_venue_scope_manifest=args.price_venue_scope_manifest or None,
        price_venue_scope_sha256=args.price_venue_scope_sha256 or None,
        monthly_contract_manifest=args.monthly_contract_manifest or None,
        monthly_contract_sha256=args.monthly_contract_sha256 or None,
    )
    from tools.finlab_stage_progress import start_phase
    start_phase('validate')
    summary = {
        "dataset_count": len(dataset_summaries),
        "finlab_rows": sum(int(item["finlab_rows"]) for item in dataset_summaries),
        "gap_fill_rows": sum(1 for item in diff_reports if (item["summary"]["missing_in_stockvision"] or 0) > 0),
        "value_conflicts": sum(int(item["summary"]["value_conflicts"]) for item in diff_reports),
        "missing_in_stockvision": sum(int(item["summary"]["missing_in_stockvision"] or 0) for item in diff_reports),
    }
    manifest = {
        "schema_version": "finlab-v4-remote-backfill-v1",
        "run_id": run_id,
        "generated_at": generated_at,
        "lookback_years": args.years,
        "mode": "remote_summary_writeback_full_artifacts",
        "artifact_root": str(run_dir),
        "requested_lanes": requested_lanes or None,
        "key_scope": {lane: sorted(fields) for lane, fields in key_scope.items()} or None,
        "reuse_successful_artifacts": effective_reuse_successful_artifacts,
        "source_start_date": source_start_date,
        "source_end_date": source_end_date,
        "require_official_market_summary": args.require_official_market_summary,
        "summary": summary,
        "datasets": dataset_summaries,
        "diff_reports": diff_reports,
        "source_key_reports": source_key_reports,
        "lane_first_seen": lane_first_seen(source_key_reports),
        "source_key_blockers": source_key_blockers,
        "backfill_status": "partial_failed" if source_key_blockers else "ready",
        **sealed_raw_source_binding(run_dir),
        **({"d1_unavailable": {"reason": "no_d1_credentials", "skipped": list(D1_UNAVAILABLE_SKIPS),
                               "stockvision_rows_observed": False}} if D1_UNAVAILABLE_SKIPS else {}),
    }
    manifest["checksum"] = checksum_manifest({"run_id": run_id, "summary": summary, "datasets": dataset_summaries})
    write_json(run_dir / "manifest.json", manifest)

    # A daily canonical success must also provide all inference inputs for the
    # same capture; never leave the pipeline relying on a manually dated registry.
    if args.daily_refresh and not composition_seal_allowed(source_key_blockers):
        late_fields = late_publication_fields_to_write(
            requested_lanes=requested_lanes, key_scope=key_scope, blockers=source_key_blockers,
            canonical_datasets=(parse_canonical_datasets(args.canonical_datasets)
                                if args.apply_canonical_d1 and not args.canonical_dry_run else ()))
        late_lane = late_publication_not_ready(source_key_reports, source_key_blockers, expected_fields=late_fields)
        if late_lane:
            raise ValueError(late_lane)
    if args.daily_refresh and composition_seal_allowed(source_key_blockers):
        if not args.gcs_bucket:
            raise ValueError("daily_inference_composition_requires_gcs_bucket")
        from google.cloud import storage
        from services.daily_inference_producer import produce_daily_inference_composition
        scoped_lanes = set(requested_lanes) | set(key_scope)
        if scoped_lanes and not scoped_lanes & COMPOSITION_INPUT_LANES:
            # A lane-only repair wrote no composition inputs: reuse the sealed head or fail closed.
            try:
                manifest["inference_composition"] = reuse_sealed_daily_inference_head(
                    storage.Client().bucket(args.gcs_bucket), source_end_date, run_id)
            except Exception as exc:
                # One blocker per scoped lane also blocks its canonical apply: readiness must not
                # turn green for a date without a sealed composition.
                source_key_blockers.extend({
                    "lane": lane, "kind": "daily_inference_composition",
                    "reason": "daily_inference_composition_requires_full_capture",
                    "business_date": source_end_date, "requested_lanes": sorted(scoped_lanes),
                    "error": f"{type(exc).__name__}:{exc}"[:500]} for lane in sorted(scoped_lanes))
                manifest["backfill_status"] = "partial_failed"
        else:
            manifest["inference_composition"] = produce_daily_inference_composition(
                run_dir=run_dir, bucket=storage.Client().bucket(args.gcs_bucket),
                capture_prefix=f"{args.gcs_prefix.rstrip('/')}/{run_id}",
            )
        write_json(run_dir / "manifest.json", manifest)

    start_phase('publish', previous_status='failed' if source_key_blockers else 'completed')
    uploaded_files: dict = {}
    if args.gcs_bucket:
        gcs = upload_dir_to_gcs(
            run_dir,
            bucket_name=args.gcs_bucket,
            prefix=f"{args.gcs_prefix.rstrip('/')}/{run_id}",
            uploaded_files=uploaded_files,
        )
        manifest["gcs_upload_raw"] = gcs
        write_json(run_dir / "manifest.json", manifest)

    # Chip challenger PIT log (chip-pit/v1/daily). Evidence only: a failure is recorded, never fatal.
    if args.daily_refresh and args.gcs_bucket and chip_pit_daily_enabled():
        try:
            from google.cloud import storage
            from services.chip_pit import record_daily_capture
            manifest["chip_pit_daily"] = record_daily_capture(
                run_dir=run_dir, bucket=storage.Client().bucket(args.gcs_bucket), business_date=source_end_date,
                capture_id=run_id, capture_ready=not source_key_blockers)
        except Exception as exc:
            print(f"[finlab-backfill] chip_pit_daily failed: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            manifest["chip_pit_daily"] = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"[:500]}
        if chip_pit_window_errors:
            manifest["chip_pit_daily"]["window_errors"] = chip_pit_window_errors
        write_json(run_dir / "manifest.json", manifest)

    if args.write_d1 and finlab_key_report_enabled():
        manifest["source_key_report_writeback"] = insert_source_key_report(
            manifest,
            chunk_size=args.canonical_d1_chunk_size,
        )
        write_json(run_dir / "manifest.json", manifest)
    elif args.write_d1:
        manifest["source_key_report_writeback"] = {
            "status": "skipped",
            "reason": "FINLAB_KEY_REPORT_ENABLED=false",
            "rows": 0,
        }
        write_json(run_dir / "manifest.json", manifest)

    if args.apply_canonical_d1:
        default_start, default_end = default_canonical_window(
            generated_at=generated_at,
            window_days=args.canonical_window_days,
        )
        canonical_datasets = parse_canonical_datasets(args.canonical_datasets)
        print("[finlab-backfill] canonical_d1_apply start", file=sys.stderr, flush=True)
        keep_existing_when_null_tables = frozenset(
            t.strip() for t in str(args.canonical_keep_existing_when_null or "").split(",") if t.strip()
        )
        manifest["canonical_d1_apply"] = materialize_canonical_plan_to_d1(
            manifest,
            start_date=args.canonical_start_date or default_start,
            end_date=args.canonical_end_date or default_end,
            datasets=canonical_datasets,
            source_key_blockers=source_key_blockers,
            limit_per_dataset=args.canonical_limit_per_dataset or None,
            chunk_size=args.canonical_d1_chunk_size,
            dry_run=args.canonical_dry_run,
            keep_existing_when_null_tables=keep_existing_when_null_tables or None,
        )
        if manifest["canonical_d1_apply"].get("status") == "ready":
            validate_canonical_apply_result(manifest.get("canonical_d1_apply"), dry_run=args.canonical_dry_run)
        manifest["materialized_datasets"] = manifest["canonical_d1_apply"].get("materialized_datasets") or []
        manifest["blocked_datasets"] = manifest["canonical_d1_apply"].get("blocked_datasets") or []
        manifest["failed_datasets"] = manifest["canonical_d1_apply"].get("failed_datasets") or []
        if manifest["canonical_d1_apply"].get("status") != "ready":
            manifest["backfill_status"] = "partial_failed"
        print("[finlab-backfill] canonical_d1_apply done", file=sys.stderr, flush=True)
        if D1_PROXY_RETRIES:
            manifest["d1_proxy_retries"] = list(D1_PROXY_RETRIES)
        write_json(run_dir / "manifest.json", manifest)

    if args.write_d1:
        refresh_stockvision_diff_counts(manifest, start=diff_count_start)
        insert_d1_summary(manifest)
        print("[finlab-backfill] runtime_table_writeback start", file=sys.stderr, flush=True)
        manifest["runtime_table_writeback"] = insert_finlab_runtime_tables(manifest)
        print("[finlab-backfill] runtime_table_writeback done", file=sys.stderr, flush=True)
        if D1_PROXY_RETRIES:
            manifest["d1_proxy_retries"] = list(D1_PROXY_RETRIES)
        write_json(run_dir / "manifest.json", manifest)

    if args.gcs_bucket:
        gcs = upload_dir_to_gcs(
            run_dir,
            bucket_name=args.gcs_bucket,
            prefix=f"{args.gcs_prefix.rstrip('/')}/{run_id}",
            uploaded_files=uploaded_files,
        )
        manifest["gcs_upload"] = gcs
        write_json(run_dir / "manifest.json", manifest)

        if (manifest.get("inference_composition") and manifest["inference_composition"].get("status") != "reused_sealed_head"
                and composition_seal_allowed(source_key_blockers, manifest.get("failed_datasets"))):
            from services.daily_inference_producer import publish_daily_inference_head
            publish_daily_inference_head(storage.Client().bucket(args.gcs_bucket), manifest["inference_composition"])

    manifest["stock_id_validation_alerts"] = collect_stock_id_validation_alerts(
        source_key_reports,
        source_key_blockers,
    )
    print(json.dumps({
        "run_id": run_id,
        "years": args.years,
        "source_start_date": source_start_date,
        "source_end_date": source_end_date,
        "summary": summary,
        "backfill_status": manifest.get("backfill_status"),
        "inference_composition": manifest.get("inference_composition"),
        "source_key_report_writeback": manifest.get("source_key_report_writeback"),
        "source_key_blockers": manifest.get("source_key_blockers"),
        "stock_id_validation_alerts": manifest.get("stock_id_validation_alerts"),
        "materialized_datasets": manifest.get("materialized_datasets"),
        "blocked_datasets": manifest.get("blocked_datasets"),
        "failed_datasets": manifest.get("failed_datasets"),
        "artifact_root": str(run_dir),
        "gcs_upload": manifest.get("gcs_upload"),
        "runtime_table_writeback": manifest.get("runtime_table_writeback"),
        "canonical_d1_apply": manifest.get("canonical_d1_apply"),
    }, ensure_ascii=False, sort_keys=True))
    return 0 if manifest.get("backfill_status") == "ready" else 2


# ============================================================================
# Card #955 Item B (955-tool active prod) — Additive PG-Native SQL Constants & Builders
# (0 deleted lines; D1 execution path untouched byte-for-byte)
#
# Shared write-lock contracts (SPEC 12/25 & 12/26):
#   - market.external_evidence_items: aligned verbatim with PR #902
#     (tools/materialize_external_evidence_once.py):
#       FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL +
#       FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL('market:external_evidence_items:upsert')
#   - market.canonical_trading_restrictions: aligned verbatim with PR #952
#     (worker/src/lib/tradingRestrictions.ts):
#       FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL +
#       FINLAB_TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL('finlab.trading_attention') +
#       FINLAB_TRADING_RESTRICTIONS_CLEANUP_ROW_LOCK_PG_SQL (before DELETE)
# ============================================================================

FINLAB_BACKFILL_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtext($1::text))"
)
FINLAB_EXTERNAL_EVIDENCE_ADVISORY_LOCK_KEY = "market:external_evidence_items:upsert"

FINLAB_TRADING_RESTRICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('market:canonical_trading_restrictions:' || $1::text, 0))"
)

FINLAB_TRADING_RESTRICTIONS_CLEANUP_ROW_LOCK_PG_SQL = """
SELECT symbol, restriction_type, source, source_date
  FROM market.canonical_trading_restrictions
 WHERE source = 'finlab.trading_attention'
   AND source_date < $1
 ORDER BY symbol ASC, restriction_type ASC, source_date ASC
 FOR UPDATE
""".strip()


def _finlab_pg_placeholders(count: int, start: int = 1) -> str:
    if count <= 0:
        raise ValueError("finlab_pg_placeholder_count_must_be_positive")
    return ",".join(f"${i}" for i in range(start, start + count))


def build_read_ready_source_key_artifacts_pg_sql(field_count: int) -> str:
    ph = _finlab_pg_placeholders(field_count, start=3)
    return (
        "SELECT field, api_key, status, rows, target_rows, latest_date, "
        "       artifact_uri, artifact_path, artifact_checksum, last_run_id "
        "  FROM ops.source_key_report "
        " WHERE target_date = $1 "
        "   AND lane = $2 "
        f"   AND field IN ({ph}) "
        "   AND status IN ('ok', 'skipped_reused') "
        "   AND COALESCE(target_rows, rows, 0) > 0"
    )


D1_COUNT_STOCK_PRICES_PG_SQL = "SELECT COUNT(*) AS n FROM market.stock_prices WHERE date >= $1"
D1_COUNT_CHIP_DATA_PG_SQL = "SELECT COUNT(*) AS n FROM market.chip_data WHERE date >= $1"
D1_COUNT_MONTHLY_REVENUE_PG_SQL = "SELECT COUNT(*) AS n FROM market.monthly_revenue WHERE date >= $1"
D1_COUNT_CANONICAL_MARKET_DAILY_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_market_daily WHERE date >= $1 AND source = 'finlab.price'"
)
D1_COUNT_CANONICAL_CHIP_DAILY_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_chip_daily "
    "WHERE date >= $1 AND market_segment = 'LISTED_OTC' AND source LIKE 'finlab.%'"
)
D1_COUNT_CANONICAL_INSTITUTIONAL_AMOUNT_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_institutional_amount_daily WHERE date >= $1"
)
D1_COUNT_CANONICAL_MARKET_INDEX_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_market_index_daily WHERE date >= $1"
)
D1_COUNT_CANONICAL_FUTURES_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_futures_daily "
    "WHERE date >= CASE WHEN $1::text IS NULL THEN NULL "
    "WHEN $1::text >= COALESCE((SELECT right(MAX(artifact_id), 10) FROM market.market_retention_releases_v1 "
    "WHERE dataset_id = 'canonical_futures_daily:released_floor'), '') THEN $1::text "
    "ELSE COALESCE((SELECT right(MAX(artifact_id), 10) FROM market.market_retention_releases_v1 "
    "WHERE dataset_id = 'canonical_futures_daily:released_floor'), '') END"
)
D1_COUNT_CANONICAL_MARKET_SUMMARY_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_market_summary_daily WHERE date >= $1"
)
D1_COUNT_CANONICAL_REGIME_CONTEXT_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_regime_context_daily "
    "WHERE date >= CASE WHEN $1::text IS NULL THEN NULL "
    "WHEN $1::text >= COALESCE((SELECT MIN(floor_date) FROM ("
    "SELECT right(MAX(artifact_id), 10) AS floor_date FROM market.market_retention_releases_v1 "
    "WHERE dataset_id IN ('canonical_regime_context_daily:released_floor',"
    "'canonical_regime_context_tw_business_indicators:released_floor') GROUP BY dataset_id) AS floors), '') THEN $1::text "
    "ELSE COALESCE((SELECT MIN(floor_date) FROM ("
    "SELECT right(MAX(artifact_id), 10) AS floor_date FROM market.market_retention_releases_v1 "
    "WHERE dataset_id IN ('canonical_regime_context_daily:released_floor',"
    "'canonical_regime_context_tw_business_indicators:released_floor') GROUP BY dataset_id) AS floors), '') END"
)
D1_COUNT_CANONICAL_REVENUE_MONTHLY_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_revenue_monthly WHERE revenue_month >= $1"
)
D1_COUNT_CANONICAL_BROKER_FLOW_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_broker_flow_daily WHERE date >= $1"
)
D1_COUNT_CANONICAL_BROKER_RANK_PG_SQL = (
    "SELECT COUNT(*) AS n FROM market.canonical_broker_rank_daily "
    "WHERE date >= CASE WHEN $1::text IS NULL THEN NULL "
    "WHEN $1::text >= COALESCE((SELECT right(MAX(artifact_id), 10) FROM market.market_retention_releases_v1 "
    "WHERE dataset_id = 'canonical_broker_rank_daily:released_floor'), '') THEN $1::text "
    "ELSE COALESCE((SELECT right(MAX(artifact_id), 10) FROM market.market_retention_releases_v1 "
    "WHERE dataset_id = 'canonical_broker_rank_daily:released_floor'), '') END"
)

# D1 is INSERT OR REPLACE: a rerun of the same run_id gets a new created_at and a new rowid, and the
# monitoring "latest run" read takes MAX(rowid). EXCLUDED carries the column defaults for both.
FINLAB_BACKFILL_RUNS_UPSERT_PG_SQL = """
INSERT INTO ops.finlab_backfill_runs (
  run_id, generated_at, lookback_years, dataset_count, finlab_rows,
  gap_fill_rows, value_conflicts, checksum, status, metadata_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT(run_id) DO UPDATE SET
  generated_at=EXCLUDED.generated_at,
  lookback_years=EXCLUDED.lookback_years,
  dataset_count=EXCLUDED.dataset_count,
  finlab_rows=EXCLUDED.finlab_rows,
  gap_fill_rows=EXCLUDED.gap_fill_rows,
  value_conflicts=EXCLUDED.value_conflicts,
  checksum=EXCLUDED.checksum,
  status=EXCLUDED.status,
  metadata_json=EXCLUDED.metadata_json,
  created_at=EXCLUDED.created_at,
  legacy_rowid=EXCLUDED.legacy_rowid
""".strip()

FINLAB_SOURCE_DIFF_REPORT_INSERT_PG_SQL = """
INSERT INTO ops.source_diff_report (
  run_id, dataset_lane, source, generated_at, finlab_rows, stockvision_rows,
  matched_rows, missing_in_stockvision, missing_in_finlab, value_conflicts,
  schema_extra_fields, report_json, checksum
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
""".strip()

FINLAB_GAP_FILL_CANDIDATES_INSERT_PG_SQL = """
INSERT INTO ops.gap_fill_candidates (
  run_id, dataset_lane, canonical_table, stock_id, symbol, date, market_segment,
  field, finlab_value, stockvision_value, source, lineage_json, decision, generated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
""".strip()

FINLAB_SOURCE_QUALITY_METRICS_UPSERT_PG_SQL = (
    "INSERT INTO market.source_quality_metrics "
    "(source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate, "
    "schema_drift_status, entity_link_confidence, latest_materialization, metrics_json) "
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) "
    "ON CONFLICT (source, dataset, as_of_date) DO UPDATE SET "
    "freshness_status = EXCLUDED.freshness_status, "
    "missing_rate = EXCLUDED.missing_rate, "
    "duplicate_rate = EXCLUDED.duplicate_rate, "
    "schema_drift_status = EXCLUDED.schema_drift_status, "
    "entity_link_confidence = EXCLUDED.entity_link_confidence, "
    "latest_materialization = EXCLUDED.latest_materialization, "
    "metrics_json = EXCLUDED.metrics_json"
)

FINLAB_SOURCE_KEY_ATTEMPTS_INSERT_PG_SQL = """
INSERT INTO ops.source_key_attempts (
  run_id, target_date, lane, canonical_dataset, field, api_key, source, required,
  status, rows, target_rows, latest_date, artifact_uri, artifact_path,
  artifact_checksum, error_code, error_message, generated_at, metadata_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
""".strip()

FINLAB_SOURCE_KEY_REPORT_UPSERT_PG_SQL = """
INSERT INTO ops.source_key_report (
  target_date, lane, field, api_key, source, canonical_dataset, required, status,
  rows, target_rows, latest_date, artifact_uri, artifact_path, artifact_checksum,
  last_run_id, attempt_count, error_code, error_message, generated_at, updated_at,
  metadata_json
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, 1, $16, $17, $18, to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $19)
ON CONFLICT(target_date, lane, field, api_key) DO UPDATE SET
  source=EXCLUDED.source,
  canonical_dataset=EXCLUDED.canonical_dataset,
  required=EXCLUDED.required,
  status=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.status ELSE EXCLUDED.status END,
  rows=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.rows ELSE EXCLUDED.rows END,
  target_rows=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.target_rows ELSE EXCLUDED.target_rows END,
  latest_date=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.latest_date ELSE EXCLUDED.latest_date END,
  artifact_uri=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.artifact_uri ELSE EXCLUDED.artifact_uri END,
  artifact_path=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.artifact_path ELSE EXCLUDED.artifact_path END,
  artifact_checksum=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.artifact_checksum ELSE EXCLUDED.artifact_checksum END,
  last_run_id=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.last_run_id ELSE EXCLUDED.last_run_id END,
  attempt_count=ops.source_key_report.attempt_count + 1,
  error_code=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.error_code ELSE EXCLUDED.error_code END,
  error_message=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.error_message ELSE EXCLUDED.error_message END,
  generated_at=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.generated_at ELSE EXCLUDED.generated_at END,
  updated_at=to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  metadata_json=CASE
    WHEN ops.source_key_report.status IN ('ok', 'skipped_reused')
     AND COALESCE(ops.source_key_report.target_rows, ops.source_key_report.rows, 0) > 0
     AND EXCLUDED.status NOT IN ('ok', 'skipped_reused')
    THEN ops.source_key_report.metadata_json ELSE EXCLUDED.metadata_json END
""".strip()

FINLAB_TRADING_RESTRICTIONS_UPSERT_PG_SQL = """
INSERT INTO market.canonical_trading_restrictions (
  symbol, restriction_type, market_segment, start_date, end_date, source,
  source_date, title, source_url, lineage_json, active, updated_at
)
VALUES ($1, $2, NULL, $3, $4, 'finlab.trading_attention', $5, $6, $7, $8, 1, to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT(symbol, restriction_type, source, source_date) DO UPDATE SET
  title=EXCLUDED.title,
  end_date=EXCLUDED.end_date,
  source_url=EXCLUDED.source_url,
  lineage_json=EXCLUDED.lineage_json,
  active=EXCLUDED.active,
  updated_at=to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
""".strip()

FINLAB_TRADING_RESTRICTIONS_CLEANUP_DELETE_PG_SQL = """
DELETE FROM market.canonical_trading_restrictions
 WHERE source = 'finlab.trading_attention'
   AND source_date < $1
""".strip()

FINLAB_CNYES_EXTERNAL_EVIDENCE_INSERT_PG_SQL = """
INSERT INTO market.external_evidence_items (
  source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
  allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
  spam_filter_status, accepted, packet_checksum, raw_json
)
SELECT 'anue', 'finlab_tw_news_cnyes', $1, $2, $3, $4, '[]',
       'theme_context', 'theme_context', 0.86, $5, 'clean', 1, $6, $7
 WHERE NOT EXISTS (
   SELECT 1 FROM market.external_evidence_items
    WHERE source_id = 'anue' AND source_url = $8 AND published_at = $9
 )
""".strip()

_CANONICAL_LINEAGE_PROBE_PG_SUBQUERY: dict[str, str] = {
    "canonical_lineage_runs": "(SELECT lineage_id FROM market.canonical_lineage_runs ORDER BY lineage_id ASC LIMIT 0) AS canonical_lineage_runs",
    "canonical_broker_flow_daily": "(SELECT lineage_id FROM market.canonical_broker_flow_daily ORDER BY stock_id ASC, date ASC, source ASC LIMIT 0) AS canonical_broker_flow_daily",
    "canonical_broker_rank_daily": "(SELECT lineage_id FROM market.canonical_broker_rank_daily ORDER BY stock_id ASC, date ASC, source ASC, rank_side ASC, rank_no ASC LIMIT 0) AS canonical_broker_rank_daily",
    "canonical_chip_daily": "(SELECT lineage_id FROM market.canonical_chip_daily ORDER BY stock_id ASC, date ASC, source ASC LIMIT 0) AS canonical_chip_daily",
    "canonical_fundamental_features": "(SELECT lineage_id FROM market.canonical_fundamental_features ORDER BY stock_id ASC, period ASC, source ASC LIMIT 0) AS canonical_fundamental_features",
    "canonical_regime_context_daily": "(SELECT lineage_id FROM market.canonical_regime_context_daily ORDER BY date ASC, dataset ASC, field ASC, category ASC, source ASC LIMIT 0) AS canonical_regime_context_daily",
}


def build_canonical_lineage_storage_probe_pg_sql(tables: Iterable[str]) -> str:
    cols: list[str] = []
    for table in tables:
        subquery = _CANONICAL_LINEAGE_PROBE_PG_SUBQUERY.get(table)
        if not subquery:
            raise ValueError(f"invalid_canonical_lineage_probe_table:{table}")
        cols.append(subquery)
    if not cols:
        raise ValueError("canonical_lineage_probe_tables_empty")
    prefix = "SELECT "
    return prefix + ", ".join(cols)


LOAD_OPEN_REBASE_EVENTS_PG_SQL = (
    "SELECT run_id, event_id, anchor_dates_json, remaining_count "
    "FROM ops.canonical_adjusted_rebase_repairs_v1 "
    "WHERE event_closed_at IS NULL AND remaining_count > 0 "
    "ORDER BY created_at ASC, run_id ASC"
)

REBASE_MAX_DATE_PG_SQL = (
    "SELECT MAX(date) AS max_date FROM market.canonical_market_daily "
    "WHERE source = 'finlab.price' AND adj_close IS NOT NULL"
)


def build_rebase_anchor_rows_pg_sql(date_count: int) -> str:
    ph = _finlab_pg_placeholders(date_count, start=1)
    return (
        "SELECT stock_id, date, adj_close FROM market.canonical_market_daily "
        f"WHERE source = 'finlab.price' AND adj_close IS NOT NULL AND date IN ({ph})"
    )


def build_rebase_kbreak_rows_pg_sql(symbol_count: int) -> str:
    ph = _finlab_pg_placeholders(symbol_count, start=1)
    p_lo = symbol_count + 1
    p_hi = symbol_count + 2
    return (
        "SELECT stock_id, date, adj_close FROM market.canonical_market_daily "
        f"WHERE source = 'finlab.price' AND stock_id IN ({ph}) "
        f"AND date >= ${p_lo} AND date < ${p_hi}"
    )


def build_rebase_core_identities_pg_sql(symbol_count: int) -> str:
    ph = ", ".join(f"${i}" for i in range(1, symbol_count + 1))
    return f"SELECT id, symbol FROM core.stocks WHERE symbol IN ({ph}) ORDER BY id ASC"


REBASE_STOCK_PRICES_MIRROR_UPDATE_PG_SQL = (
    "UPDATE market.stock_prices SET adj_close = $1 WHERE stock_id = $2 AND date = $3"
)

REPORT_ADJUSTED_REBASE_SYSTEM_LOG_INSERT_PG_SQL = (
    "INSERT INTO ops.system_logs (level, cron_name, message, meta, created_at) "
    "VALUES ($1, $2, $3, $4, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"
)

LOAD_REGIME_CONTEXT_RELEASED_FLOORS_PG_SQL = (
    "SELECT dataset_id, right(MAX(artifact_id), 10) AS floor_date "
    "FROM market.market_retention_releases_v1 "
    "WHERE dataset_id IN ('canonical_regime_context_daily:released_floor', "
    "'canonical_regime_context_tw_business_indicators:released_floor') "
    "GROUP BY dataset_id"
)

CORE_STOCKS_LISTING_COLUMNS_PROBE_PG_SQL = (
    "SELECT listing_market, listed_date_source, listing_observed_at, listing_checksum "
    "FROM core.stocks ORDER BY id ASC LIMIT 0"
)

CORE_STOCKS_LISTING_CONFLICT_TRIGGER_PROBE_PG_SQL = """
SELECT pg_catalog.pg_get_triggerdef(t.oid) || E'\n' || pg_catalog.pg_get_functiondef(t.tgfoid) AS sql
  FROM pg_catalog.pg_trigger t
  JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'core'
   AND c.relname = 'stocks'
   AND NOT t.tgisinternal
   AND t.tgenabled IN ('O', 'A')
   AND t.tgname = 'stocks_listing_capture_conflict'
""".strip()


def verify_stocks_listing_capture_conflict_pg_trigger(sql_text: str) -> bool:
    normalized = " ".join(str(sql_text or "").lower().split())
    return all(
        part in normalized
        for part in (
            "before update of listing_observed_at, listing_checksum on core.stocks",
            "new.listing_observed_at = old.listing_observed_at",
            "new.listing_checksum is distinct from old.listing_checksum",
            # The trigger name alone does not prove the abort: the function body must raise.
            "begin raise exception using errcode = 'p0001', message = 'stocks_listing_capture_conflict';",
        )
    )


REBASE_CLOSE_EVENT_PG_SQL = (
    "UPDATE ops.canonical_adjusted_rebase_repairs_v1 "
    "SET event_closed_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
    "WHERE event_id = $1 AND event_closed_at IS NULL"
)

REBASE_PLAN_UPSERT_PG_SQL = (
    "INSERT INTO ops.canonical_adjusted_rebase_repairs_v1 ("
    "run_id, event_id, business_date, window_start, status, "
    "rebased_total, repaired_count, remaining_count, "
    "repair_statements, remaining_statements_estimate, "
    "anchor_dates_json, kbreak_dates_json, repaired_symbols_json"
    ") VALUES ($1, $2, $3, $4, 'planned', $5, $6, $7, $8, $9, $10, $11, $12) "
    "ON CONFLICT(run_id) DO UPDATE SET "
    "event_id=EXCLUDED.event_id, business_date=EXCLUDED.business_date, "
    "window_start=EXCLUDED.window_start, status='planned', "
    "rebased_total=EXCLUDED.rebased_total, repaired_count=EXCLUDED.repaired_count, "
    "remaining_count=EXCLUDED.remaining_count, repair_statements=EXCLUDED.repair_statements, "
    "remaining_statements_estimate=EXCLUDED.remaining_statements_estimate, "
    "anchor_dates_json=EXCLUDED.anchor_dates_json, kbreak_dates_json=EXCLUDED.kbreak_dates_json, "
    "repaired_symbols_json=EXCLUDED.repaired_symbols_json, "
    "applied_at=NULL, labels_done_at=NULL, event_closed_at=NULL"
)

REBASE_MARK_APPLIED_CLOSE_PG_SQL = (
    "UPDATE ops.canonical_adjusted_rebase_repairs_v1 "
    "SET status = 'applied', "
    "applied_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), "
    "event_closed_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
    "WHERE run_id = $1"
)

REBASE_MARK_APPLIED_OPEN_PG_SQL = (
    "UPDATE ops.canonical_adjusted_rebase_repairs_v1 "
    "SET status = 'applied', "
    "applied_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') "
    "WHERE run_id = $1"
)

REBASE_MARK_WRITE_FAILED_PG_SQL = (
    "UPDATE ops.canonical_adjusted_rebase_repairs_v1 "
    "SET status = 'write_failed' WHERE run_id = $1"
)


if __name__ == "__main__":
    sys.exit(main())
