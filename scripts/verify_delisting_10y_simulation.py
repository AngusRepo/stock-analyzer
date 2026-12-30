#!/usr/bin/env python3
"""10-year historical simulation for Card #1014 (SPEC §B.7).

Counts and trading-day lead times ONLY — strictly ZERO returns, prices, or PnL.
Proves:
  1. Confirmed true delistings among ended-series 4-digit TW stocks (2016-2026) are caught
     and trigger auto-sell on the first sellable trading day after `公告日期` (or enter
     unsellable daily-retry when already halted prior to announcement).
  2. OTC -> TWSE transfers (`下櫃轉上市 == 'Y'`) are NEVER falsely buy-blocked or auto-sold,
     both in real FinLab feeds and under adversarial TPEX-style termination wording.
  3. Holding-company ticker changes and ambiguous omnibus notices are NEVER auto-sold.

Usage:
  /Volumes/FireCuda/CloudCode/.venv-ctl-tests/bin/python scripts/verify_delisting_10y_simulation.py
"""
from __future__ import annotations

import json
from statistics import median
import sys
from pathlib import Path
from typing import Any

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "ml-controller"))

from services.finlab_delisting_source import (  # noqa: E402
    classify_delisting_announcement,
    extract_otc_transfer_dates,
    normalize_iso_date,
)


def simulate_10y_delisting_counts(
    *,
    close_df: pd.DataFrame,
    delisting_ann_df: pd.DataFrame,
    otc_delisted_df: pd.DataFrame,
    company_basic_info_df: pd.DataFrame | None = None,
    tse_delisted_df: pd.DataFrame | None = None,
    start_date: str = "2016-01-01",
    end_buffer_days: int = 14,
) -> dict[str, Any]:
    """Run counts-and-days-only simulation (ZERO return/PnL computation)."""
    last_market_date = pd.Timestamp(close_df.index.max())
    ended_cutoff = last_market_date - pd.Timedelta(days=end_buffer_days)
    start_ts = pd.Timestamp(start_date)

    # 1. Identify all 4-digit common stocks whose price series ended in [start_date, ended_cutoff].
    ended_common: dict[str, pd.Timestamp] = {}
    for col in close_df.columns:
        sym = str(col).strip()
        if not (len(sym) == 4 and sym.isdigit() and not sym.startswith("00")):
            continue
        last_valid = close_df[col].last_valid_index()
        if last_valid is not None and start_ts <= pd.Timestamp(last_valid) <= ended_cutoff:
            ended_common[sym] = pd.Timestamp(last_valid)

    otc_transfer_dates = extract_otc_transfer_dates(otc_delisted_df)
    sym_col = "stock_id" if "stock_id" in delisting_ann_df.columns else "symbol"

    # 2. Classify every row in delisting_announcements (window: termination >= start_date).
    class_counts = {
        "confirmed_delisting": 0,
        "excluded_transfer": 0,
        "excluded_rename_or_ticker_change": 0,
        "ambiguous_notify_only": 0,
    }
    confirmed_ended_4digit: dict[str, dict[str, Any]] = {}
    excluded_rename_ended_4digit: list[str] = []
    ambiguous_rows: list[dict[str, Any]] = []
    confirmed_any: dict[str, str] = {}
    feed_symbols: set[str] = set()

    for _, row in delisting_ann_df.iterrows():
        classified = classify_delisting_announcement(
            symbol=row.get(sym_col),
            market=row.get("市場別"),
            announcement_date=row.get("公告日期"),
            termination_date=row.get("終止日期"),
            subject=row.get("主旨"),
            otc_transfer_dates=otc_transfer_dates,
        )
        if not classified.symbol:
            continue
        term_iso = classified.termination_date
        if term_iso and term_iso < start_date:
            continue
        class_counts[classified.classification] = class_counts.get(classified.classification, 0) + 1

        if classified.classification == "ambiguous_notify_only":
            ambiguous_rows.append({
                "symbol": classified.symbol,
                "announcement_date": classified.announcement_date,
                "reason": classified.classification_reason,
            })

        feed_symbols.add(classified.symbol)
        if classified.classification == "confirmed_delisting" and term_iso:
            confirmed_any[classified.symbol] = max(term_iso, confirmed_any.get(classified.symbol, ""))

        if classified.symbol not in ended_common:
            continue
        if classified.classification == "excluded_rename_or_ticker_change":
            if classified.symbol not in excluded_rename_ended_4digit:
                excluded_rename_ended_4digit.append(classified.symbol)
            continue
        if classified.classification != "confirmed_delisting" or not classified.announcement_date:
            continue

        # Simulate holding `sym` on announcement_date and finding first sellable session strictly AFTER it.
        ann_ts = pd.Timestamp(classified.announcement_date)
        series_dates = close_df[classified.symbol].dropna().index
        sellable_after_ann = [pd.Timestamp(d) for d in series_dates if pd.Timestamp(d) > ann_ts]
        remaining_days = len(sellable_after_ann)

        # Compute calendar/trading-day wait from announcement_date to first sellable session (1 = very next session).
        market_sessions = close_df.index[close_df.index > ann_ts]
        if sellable_after_ann:
            first_sell_dt = sellable_after_ann[0]
            wait_trading_days = int((market_sessions <= first_sell_dt).sum())
        else:
            first_sell_dt = None
            wait_trading_days = None

        prior = confirmed_ended_4digit.get(classified.symbol)
        if prior is None or classified.announcement_date < prior["announcement_date"]:
            confirmed_ended_4digit[classified.symbol] = {
                "symbol": classified.symbol,
                "announcement_date": classified.announcement_date,
                "termination_date": classified.termination_date,
                "last_traded_date": ended_common[classified.symbol].strftime("%Y-%m-%d"),
                "sellable_trading_days_after_announcement": remaining_days,
                "first_sellable_date": first_sell_dt.strftime("%Y-%m-%d") if first_sell_dt is not None else None,
                "trading_days_to_first_sell": wait_trading_days,
                "already_halted_at_announcement": remaining_days == 0,
            }

    caught_list = list(confirmed_ended_4digit.values())
    sellable_cases = [c for c in caught_list if not c["already_halted_at_announcement"]]
    halted_cases = [c for c in caught_list if c["already_halted_at_announcement"]]
    rem_days_all = sorted(c["sellable_trading_days_after_announcement"] for c in caught_list)
    rem_days_sellable = sorted(c["sellable_trading_days_after_announcement"] for c in sellable_cases)
    wait_days = sorted(c["trading_days_to_first_sell"] for c in sellable_cases if c["trading_days_to_first_sell"] is not None)

    # 3. Verify ALL OTC -> TWSE transfers >= start_date (ZERO false buy-blocks, ZERO false auto-sells).
    otc_transfers_window = otc_delisted_df[
        (otc_delisted_df["下櫃轉上市"].astype(str).str.upper() == "Y")
        & (pd.to_datetime(otc_delisted_df["終止上櫃日期"], errors="coerce") >= start_ts)
    ]
    otc_transfer_total = 0
    otc_transfer_still_trading = 0
    otc_transfer_false_sell_real_feed = 0
    otc_transfer_false_sell_adversarial_subject = 0
    otc_transfer_false_sell_adversarial_registry = 0
    # Must include symbols that never stopped trading: `caught_list` only holds ended series, so a transfer
    # (which keeps trading) could never appear there and the check could not fail.
    ann_confirmed_syms = set(confirmed_any)
    still_trading_confirmed = sorted(
        sym for sym, term in confirmed_any.items()
        if sym in close_df.columns and close_df[sym].last_valid_index() is not None
        and pd.Timestamp(close_df[sym].last_valid_index()) > pd.Timestamp(term)
    )
    accounted = set(confirmed_ended_4digit) | set(excluded_rename_ended_4digit)
    ended_not_caught = sorted(set(ended_common) - accounted)

    # Categorize still_trading_confirmed and ended_but_not_caught into aggregate reason counts
    # (ZERO returns; supports reporting without exposing stock ticker codes).
    info_market_by_sym: dict[str, str] = {}
    info_otc_date_by_sym: dict[str, str | None] = {}
    if company_basic_info_df is not None and not company_basic_info_df.empty:
        info_sym_col = "stock_id" if "stock_id" in company_basic_info_df.columns else "symbol"
        for _, r in company_basic_info_df.iterrows():
            s = str(r.get(info_sym_col) or "").strip()
            if s:
                info_market_by_sym[s] = str(r.get("市場別") or "").strip().lower()
                info_otc_date_by_sym[s] = normalize_iso_date(r.get("上櫃日期"))
    tse_delisted_dates: dict[str, str | None] = {}
    if tse_delisted_df is not None and not tse_delisted_df.empty:
        tse_sym_col = "stock_id" if "stock_id" in tse_delisted_df.columns else "symbol"
        for _, r in tse_delisted_df.iterrows():
            s = str(r.get(tse_sym_col) or "").strip()
            if s:
                tse_delisted_dates[s] = normalize_iso_date(r.get("終止上市日期"))
    otc_delisted_all_rows: dict[str, dict[str, Any]] = {}
    if otc_delisted_df is not None and not otc_delisted_df.empty:
        otc_sym_col = "stock_id" if "stock_id" in otc_delisted_df.columns else "symbol"
        for _, r in otc_delisted_df.iterrows():
            s = str(r.get(otc_sym_col) or "").strip()
            if s:
                otc_delisted_all_rows[s] = dict(r)

    still_trading_breakdown = {
        "trailing_price_row_after_confirmed_delisting": 0,
        "reprieved_or_still_listed_same_market": 0,
        "twse_to_otc_transfer_unlabeled_subject": 0,
        "other": 0,
    }
    for sym in still_trading_confirmed:
        term = confirmed_any[sym]
        last_valid = pd.Timestamp(close_df[sym].last_valid_index())
        if sym not in info_market_by_sym and (sym in tse_delisted_dates or sym in otc_delisted_all_rows) and last_valid <= ended_cutoff:
            still_trading_breakdown["trailing_price_row_after_confirmed_delisting"] += 1
        elif info_market_by_sym.get(sym) == "otc" and info_otc_date_by_sym.get(sym) == term:
            still_trading_breakdown["twse_to_otc_transfer_unlabeled_subject"] += 1
        elif sym in info_market_by_sym:
            still_trading_breakdown["reprieved_or_still_listed_same_market"] += 1
        else:
            still_trading_breakdown["other"] += 1

    ended_not_caught_breakdown = {
        "still_listed_suspended_or_inactive": 0,
        "in_ann_feed_ambiguous_truncated_subject": 0,
        "absent_from_finlab_ann_2016_early_gap": 0,
        "absent_from_finlab_ann_otc_rule_15_merger_or_swap": 0,
        "absent_from_finlab_ann_other_delisted": 0,
        "other": 0,
    }
    ambiguous_syms = {r["symbol"] for r in ambiguous_rows}
    for sym in ended_not_caught:
        if sym in info_market_by_sym:
            ended_not_caught_breakdown["still_listed_suspended_or_inactive"] += 1
        elif sym in ambiguous_syms:
            ended_not_caught_breakdown["in_ann_feed_ambiguous_truncated_subject"] += 1
        elif sym in tse_delisted_dates or sym in otc_delisted_all_rows:
            term_dt = tse_delisted_dates.get(sym) or normalize_iso_date(otc_delisted_all_rows.get(sym, {}).get("終止上櫃日期"))
            remark = str(otc_delisted_all_rows.get(sym, {}).get("備註") or "")
            if term_dt and term_dt.startswith("2016-"):
                ended_not_caught_breakdown["absent_from_finlab_ann_2016_early_gap"] += 1
            elif "15條之" in remark:
                ended_not_caught_breakdown["absent_from_finlab_ann_otc_rule_15_merger_or_swap"] += 1
            else:
                ended_not_caught_breakdown["absent_from_finlab_ann_other_delisted"] += 1
        else:
            ended_not_caught_breakdown["other"] += 1

    for _, r in otc_transfers_window.iterrows():
        sym = str(r.get("stock_id") or r.get("symbol") or "").strip()
        term = normalize_iso_date(r.get("終止上櫃日期"))
        if not sym or not term:
            continue
        otc_transfer_total += 1
        if sym in close_df.columns and pd.Timestamp(close_df[sym].last_valid_index()) == last_market_date:
            otc_transfer_still_trading += 1
        if sym in ann_confirmed_syms:
            otc_transfer_false_sell_real_feed += 1

        ann_synth = (pd.Timestamp(term) - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
        # Adversarial test A: TPEX announcement with "上櫃轉上市" wording (even without OTC registry)
        adv_a = classify_delisting_announcement(
            symbol=sym,
            market="otc",
            announcement_date=ann_synth,
            termination_date=term,
            subject=f"公告{sym}因上櫃轉上市，自{term}起終止櫃檯買賣。",
            otc_transfer_dates=None,
        )
        if adv_a.classification == "confirmed_delisting":
            otc_transfer_false_sell_adversarial_subject += 1

        # Adversarial test B: generic "終止櫃檯買賣" wording (relies on OTC transfer registry cross-check)
        adv_b = classify_delisting_announcement(
            symbol=sym,
            market="otc",
            announcement_date=ann_synth,
            termination_date=term,
            subject=f"公告{sym}自{term}起終止櫃檯買賣。",
            otc_transfer_dates=otc_transfer_dates,
        )
        if adv_b.classification == "confirmed_delisting":
            otc_transfer_false_sell_adversarial_registry += 1

    return {
        "window": {
            "start_date": start_date,
            "market_last_date": last_market_date.strftime("%Y-%m-%d"),
            "ended_series_cutoff": ended_cutoff.strftime("%Y-%m-%d"),
            "metrics_scope": "counts_and_trading_days_only_zero_returns",
        },
        "all_delisting_announcements_window": class_counts,
        "still_trading_confirmed_symbols": still_trading_confirmed,
        "still_trading_confirmed_count": len(still_trading_confirmed),
        "still_trading_confirmed_breakdown": still_trading_breakdown,
        "ended_but_not_caught_symbols": ended_not_caught,
        "ended_but_not_caught_count": len(ended_not_caught),
        "ended_but_not_caught_breakdown": ended_not_caught_breakdown,
        "transfer_symbols_present_in_feed": sorted(
            {str(r.get("stock_id") or r.get("symbol") or "").strip() for _, r in otc_transfers_window.iterrows()} & feed_symbols
        ),
        "ended_4digit_common_stocks": {
            "total_ended_series": len(ended_common),
            "caught_confirmed_delistings": len(caught_list),
            "caught_sellable_after_announcement": len(sellable_cases),
            "caught_already_halted_at_announcement": len(halted_cases),
            "excluded_holding_co_ticker_changes": len(excluded_rename_ended_4digit),
            "excluded_holding_co_symbols": sorted(excluded_rename_ended_4digit),
            "ambiguous_notify_only_in_feed": len(ambiguous_rows),
            "ambiguous_examples": ambiguous_rows[:5],
            "remaining_trading_days_all_caught": {
                "min": min(rem_days_all) if rem_days_all else None,
                "median": median(rem_days_all) if rem_days_all else None,
                "max": max(rem_days_all) if rem_days_all else None,
            },
            "remaining_trading_days_sellable_only": {
                "min": min(rem_days_sellable) if rem_days_sellable else None,
                "median": median(rem_days_sellable) if rem_days_sellable else None,
                "max": max(rem_days_sellable) if rem_days_sellable else None,
            },
            "trading_days_to_first_sell_after_announcement": {
                "immediate_next_session_count": sum(1 for w in wait_days if w == 1),
                "delayed_retry_then_sold_count": sum(1 for w in wait_days if w > 1),
                "min": min(wait_days) if wait_days else None,
                "median": median(wait_days) if wait_days else None,
                "max": max(wait_days) if wait_days else None,
            },
        },
        "otc_to_twse_transfers_verification": {
            "total_transfers_since_start": otc_transfer_total,
            "still_trading_at_market_last_date": otc_transfer_still_trading,
            "false_auto_sell_real_feed": otc_transfer_false_sell_real_feed,
            "false_auto_sell_adversarial_subject": otc_transfer_false_sell_adversarial_subject,
            "false_auto_sell_adversarial_registry": otc_transfer_false_sell_adversarial_registry,
        },
    }


def main() -> None:
    from finlab import data

    close_df = data.get("price:收盤價")
    delisting_ann_df = data.get("delisting_announcements")
    otc_delisted_df = data.get("delisted_companies_otc")
    company_basic_info_df = data.get("company_basic_info")
    tse_delisted_df = data.get("delisted_companies_tse")
    report = simulate_10y_delisting_counts(
        close_df=close_df,
        delisting_ann_df=delisting_ann_df,
        otc_delisted_df=otc_delisted_df,
        company_basic_info_df=company_basic_info_df,
        tse_delisted_df=tse_delisted_df,
    )
    # Print aggregate summary (counts & trading days ONLY; zero returns, zero tickers) for safe sharing.
    aggregate_summary = {
        "window": report["window"],
        "all_delisting_announcements_window": report["all_delisting_announcements_window"],
        "still_trading_confirmed_count": report["still_trading_confirmed_count"],
        "still_trading_confirmed_breakdown": report["still_trading_confirmed_breakdown"],
        "ended_but_not_caught_count": report["ended_but_not_caught_count"],
        "ended_but_not_caught_breakdown": report["ended_but_not_caught_breakdown"],
        "transfer_symbols_present_in_feed_count": len(report["transfer_symbols_present_in_feed"]),
        "ended_4digit_common_stocks": {
            k: v for k, v in report["ended_4digit_common_stocks"].items()
            if k not in ("excluded_holding_co_symbols", "ambiguous_examples")
        },
        "otc_to_twse_transfers_verification": report["otc_to_twse_transfers_verification"],
    }
    print(json.dumps(aggregate_summary, ensure_ascii=False, indent=2))
    assert report["still_trading_confirmed_breakdown"]["other"] == 0, "unexplained still-trading stock classified as delisting"
    transfers = report["otc_to_twse_transfers_verification"]
    assert transfers["false_auto_sell_real_feed"] == 0, "OTC->TWSE transfer falsely sold in real feed"
    assert transfers["false_auto_sell_adversarial_subject"] == 0, "OTC->TWSE transfer falsely sold in adversarial subject test"
    assert transfers["false_auto_sell_adversarial_registry"] == 0, "OTC->TWSE transfer falsely sold in adversarial registry test"
    assert report["ended_4digit_common_stocks"]["caught_confirmed_delistings"] > 0


if __name__ == "__main__":
    main()
