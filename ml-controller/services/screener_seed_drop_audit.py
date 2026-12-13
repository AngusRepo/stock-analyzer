"""Pure audit of OPS/Core screener-seed rows not kept by merge_screener_seed_domains.

Observation-only module outside L3 inference source identity (board#95 / HL2-1g).
Computes dropped symbols, reasons, and row/symbol conservation from the captured
seed-context inputs without modifying the merge itself or touching D1/KV/logging.
"""
from __future__ import annotations

import json
from typing import Any

from services.screener_seed_domain_merge import EMERGING_SEGMENTS, TRADABLE_MARKETS

SCHEMA = "screener-seed-drop-audit-v1"


def _coalesce(*values: Any) -> Any:
    return next((value for value in values if value is not None), None)


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value.strip():
        return {}
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _is_excluded_emerging(seed: dict[str, Any], daily: dict[str, Any], stock: dict[str, Any]) -> bool:
    """Mirror screener_seed_domain_merge.py:214-239 emerging-board exclusion rules."""
    seed_evidence = _json_object(seed.get("seed_evidence"))
    l1_evidence = _json_object(seed.get("l1_evidence"))
    market_segment = _coalesce(
        daily.get("market_segment"),
        seed_evidence.get("market_segment"),
        l1_evidence.get("market_segment"),
        stock.get("market"),
        "LISTED",
    )
    stock_market = str(stock.get("market") or "").upper()
    default_lane = (
        "tradable"
        if stock_market in TRADABLE_MARKETS
        else "emerging_watchlist"
        if stock_market in EMERGING_SEGMENTS
        else "research_only"
    )
    recommendation_lane = _coalesce(daily.get("recommendation_lane"), default_lane)
    if recommendation_lane == "emerging_watchlist" or stock_market in EMERGING_SEGMENTS:
        return True
    if str(market_segment or "").upper() in EMERGING_SEGMENTS:
        return True
    return False


def audit_seed_drops(
    *,
    ops_seed_rows: list[dict[str, Any]],
    daily_rows: list[dict[str, Any]],
    stock_rows: list[dict[str, Any]],
    merged_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Account for every seed row the merge did not keep. Never changes the merge."""
    daily_by_symbol = {
        str(row.get("symbol") or "").strip(): row
        for row in daily_rows
        if str(row.get("symbol") or "").strip()
    }
    stock_by_symbol = {
        str(row.get("symbol") or "").strip(): row
        for row in stock_rows
        if str(row.get("symbol") or "").strip()
    }

    seed_rows_count = len(ops_seed_rows)
    blank_symbol_rows = 0
    seen_seed_symbols: set[str] = set()
    duplicate_symbol_rows = 0

    expected_kept_counts: dict[str, int] = {}
    no_stock_id_row_count = 0
    emerging_row_count = 0
    no_stock_id_ranks: dict[str, Any] = {}
    excluded_emerging_symbols: set[str] = set()

    for seed in ops_seed_rows:
        symbol = str(seed.get("symbol") or "").strip()
        if not symbol:
            blank_symbol_rows += 1
            continue
        if symbol in seen_seed_symbols:
            duplicate_symbol_rows += 1
        else:
            seen_seed_symbols.add(symbol)

        daily = daily_by_symbol.get(symbol, {})
        stock = stock_by_symbol.get(symbol, {})
        stock_id = _coalesce(daily.get("stock_id"), stock.get("stock_id"))
        if stock_id is None:
            no_stock_id_row_count += 1
            if symbol not in no_stock_id_ranks:
                no_stock_id_ranks[symbol] = seed.get("seed_rank")
            continue
        if _is_excluded_emerging(seed, daily, stock):
            emerging_row_count += 1
            excluded_emerging_symbols.add(symbol)
            continue
        expected_kept_counts[symbol] = expected_kept_counts.get(symbol, 0) + 1

    merged_counts: dict[str, int] = {}
    merged_blank_rows = 0
    for row in merged_rows:
        symbol = str(row.get("symbol") or "").strip()
        if not symbol:
            merged_blank_rows += 1
            continue
        merged_counts[symbol] = merged_counts.get(symbol, 0) + 1

    kept_symbols = set(merged_counts)
    unexpected_merged_symbols = kept_symbols - seen_seed_symbols

    # A symbol dropped because of missing stock_id or emerging exclusion must not appear in merged_rows.
    dropped_no_stock_id_symbols = sorted(s for s in no_stock_id_ranks if s not in kept_symbols)
    dropped_no_stock_id_seed_ranks = {s: no_stock_id_ranks[s] for s in dropped_no_stock_id_symbols}
    excluded_emerging_dropped = excluded_emerging_symbols - kept_symbols

    row_conservation_ok = (
        seed_rows_count == len(merged_rows) + blank_symbol_rows + no_stock_id_row_count + emerging_row_count
    )
    per_symbol_exact = (
        merged_blank_rows == 0
        and not unexpected_merged_symbols
        and merged_counts == expected_kept_counts
    )
    status = "balanced" if (row_conservation_ok and per_symbol_exact) else "unbalanced"

    return {
        "schema_version": SCHEMA,
        "status": status,
        "seed_rows": seed_rows_count,
        "merged_rows": len(merged_rows),
        "blank_symbol_rows": blank_symbol_rows,
        "duplicate_symbol_rows": duplicate_symbol_rows,
        "dropped_no_stock_id_count": len(dropped_no_stock_id_symbols),
        "dropped_no_stock_id_symbols": dropped_no_stock_id_symbols,
        "dropped_no_stock_id_seed_ranks": dropped_no_stock_id_seed_ranks,
        "excluded_emerging_count": len(excluded_emerging_dropped),
    }
