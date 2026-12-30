"""
backtest_engine.py — Sprint 6a Backtest Engine (rule-based Mode A)

╔══════════════════════════════════════════════════════════════════════════════╗
║ ⚠️  READ BEFORE EDITING OR ACTING ON OUTPUT ⚠️                              ║
║                                                                              ║
║ This file DUPLICATES 7-layer cascade logic from Worker paper.ts.             ║
║ This is a DELIBERATE duplication forced by runtime boundaries                ║
║ (Worker V8 isolate vs Cloud Run Python) — NOT a design choice.               ║
║                                                                              ║
║ paper.ts is the PRODUCTION live-trading path and WILL NOT BE DEPRECATED.     ║
║ Any logic change in paper.ts MUST be mirrored here and vice versa.           ║
║                                                                              ║
║ Mode A has 15 documented deviations from paper.ts that make its Sharpe       ║
║ UNRELIABLE as an absolute production prediction. Use for RELATIVE            ║
║ comparisons only (e.g. Optuna objective). Check BacktestMetrics              ║
║ .realism_warnings + .absolute_confidence + .sanity_flags before acting.      ║
║                                                                              ║
║ Full design rationale, Mode A impact analysis, drift mitigation plan,        ║
║ parity test design, and paper.ts ↔ backtest_engine symbol table:             ║
║                                                                              ║
║   memory/project_backtest_engine_design_rationale.md                         ║
║                                                                              ║
║ Parity test (tests/test_cascade_parity.py) is NOT yet implemented —          ║
║ scheduled for Sprint 6a.7 smoke test phase along with a new Worker           ║
║ test-only endpoint POST /admin/test/exit-cascade.                            ║
╚══════════════════════════════════════════════════════════════════════════════╝

Parameterized primitive for Optuna objective + robust optimization.

Scope (Sprint 6a, Mode A rule-based replay):
  - Data loader: D1 stock_prices / technical_indicators / chip_data / market_risk
    → in-memory Polars frames, point-in-time correct universe
  - Daily replay: screener → ranking → entry → exit (no ML predictions dep)
  - Parameterized: accepts full (L1 + L2 + L3) params dict matching trading:config shape
  - Metrics: Sharpe / Sortino / Calmar / MaxDD / ProfitFactor / fill_rate + per_regime
  - Helpers: bootstrap_metric() / walk_forward()

Out of scope (deferred):
  - Sprint 6b: walk-forward ML retrain (Mode B)
  - Sprint 4-2 revisit: real HMM regime (placeholder uses market_risk.risk_level)
  - Sprint 5: Optuna wiring (this file is the objective primitive, not the driver)

Relationship to backtest_service.py (existing, NOT deprecated):
  backtest_service.run_full_backtest()  →  fixed config, reads D1 predictions, dashboard use
                                            callers: routers/backtest.py, obsidian_writer.py,
                                            monte_carlo_service.py
  backtest_engine.replay_period(params)  →  parameterized, pure rule-based, Optuna objective
                                            callers: (TODO 6a.6) routers/backtest.py /replay

Sprint 6 author: Claude (Opus 4.6) under Wei's direction, 2026-04-07
"""
from __future__ import annotations

import logging
import math
import json
import tempfile
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import numpy as np
import polars as pl
from services.technical_signal_math import macd_histogram_last
from services.alpha_framework import normalize_regime

from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.dataset_snapshots import latest_dataset_snapshot
from services.research_data_access import ResearchDataMode, resolve_research_data_access
from services.similarity_evidence import similarity_components, symbol_cluster_evidence

logger = logging.getLogger(__name__)
# Same rule as Worker boardTradability.ts isEtfPatternSymbol (C28-27); parity in test_backtest_etf_universe.py.
ETF_PATTERN_SYMBOL_REGEXES = (r'^00\d{2,}[A-Z]*$', r'^0[2-9]\d{3,}[A-Z]*$')
CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)

BACKTEST_SNAPSHOT_COMPONENTS = ("stocks", "prices", "indicators", "chips", "market_risk")

# Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
# Shared tables: core.stocks, core.market_risk, market.stock_prices, market.technical_indicators,
# market.chip_data, market.canonical_chip_daily, market.canonical_broker_flow_daily,
# learning.predictions (all read-only).


def build_backtest_load_stocks_pg_sql(symbol_count: int = 0) -> str:
    """PG-native SQL for BacktestDataset._load_stocks (0 => full universe, >0 => inline IN)."""
    if symbol_count < 0:
        raise ValueError(f"invalid_symbol_count:{symbol_count}")
    where_clauses = [
        "(delisted_date IS NULL OR delisted_date >= $1)",
        "(listed_date IS NULL OR listed_date <= $2)",
    ]
    if symbol_count > 0:
        placeholders = ", ".join(f"${i}" for i in range(3, 3 + symbol_count))
        where_clauses.append(f"symbol IN ({placeholders})")
    return (
        "SELECT id, symbol, name, COALESCE(listing_market, market) AS market, sector, "
        "in_current_watchlist, listed_date, delisted_date, listed_date_source, "
        "listing_observed_at, listing_checksum "
        "FROM core.stocks "
        f"WHERE {' AND '.join(where_clauses)}"
    )


BACKTEST_LOAD_PRICES_PG_SQL = """
    SELECT stock_id, date, open, high, low, close,
           volume, avg_price
    FROM market.stock_prices
    WHERE date >= $1 AND date <= $2
""".strip()

BACKTEST_LOAD_INDICATORS_PG_SQL = """
    SELECT stock_id, date, ma5, ma10, ma20, ma60,
           rsi14, macd, macd_signal, macd_hist,
           atr14, bb_upper, bb_mid, bb_lower
    FROM market.technical_indicators
    WHERE date >= $1 AND date <= $2
""".strip()

BACKTEST_LOAD_CHIPS_PG_SQL = """
    SELECT symbol, date,
           foreign_buy, foreign_sell, foreign_net,
           trust_buy, trust_sell, trust_net,
           dealer_buy, dealer_sell, dealer_net,
           margin_balance, short_balance
    FROM market.chip_data
    WHERE date >= $1 AND date <= $2
""".strip()

BACKTEST_LOAD_CANONICAL_CHIPS_PG_SQL = """
    SELECT stock_id AS symbol, date,
           margin_usage_ratio,
           short_buy, short_sell, short_stock_repayment, short_usage_ratio,
           security_lending_sell, security_lending_sell_return,
           security_lending_sell_balance, security_lending_balance
    FROM market.canonical_chip_daily
    WHERE date >= $1 AND date <= $2
    ORDER BY date DESC, market_segment ASC NULLS FIRST, stock_id ASC, legacy_rowid ASC
""".strip()

BACKTEST_LOAD_CANONICAL_BROKER_FLOW_PG_SQL = """
    SELECT stock_id AS symbol, date,
           net_shares AS broker_net_shares,
           estimated_amount AS broker_estimated_amount,
           broker_count,
           concentration AS broker_concentration
    FROM market.canonical_broker_flow_daily
    WHERE date >= $1 AND date <= $2
    ORDER BY date DESC, market_segment ASC, legacy_rowid ASC
""".strip()

BACKTEST_LOAD_MARKET_RISK_PG_SQL = """
    SELECT date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias,
           foreign_consecutive_sell, foreign_net_5d, margin_ratio,
           limit_down_count, limit_down_pct,
           risk_score, risk_level,
           adl_value, adl_trend,
           bull_alignment_count, bull_alignment_pct
    FROM core.market_risk
    WHERE date >= $1 AND date <= $2
    ORDER BY date
""".strip()

BACKTEST_LOAD_ML_PREDICTIONS_PG_SQL = """
    SELECT id, stock_id, generated_at, prediction_date AS d, direction_accuracy AS conf
    FROM learning.predictions
    WHERE model_name = 'ensemble'
      AND prediction_date >= $1
      AND prediction_date <= $2
      AND direction_accuracy IS NOT NULL
""".strip()


def _snapshot_metadata(manifest: dict[str, Any]) -> dict[str, Any]:
    raw = manifest.get("metadata_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"backtest_snapshot_metadata_invalid_json:{exc}") from exc
    return {}


def _snapshot_component_uris(manifest: dict[str, Any]) -> dict[str, str]:
    metadata = _snapshot_metadata(manifest)
    components = metadata.get("components")
    if isinstance(components, dict):
        out = {str(k): str(v) for k, v in components.items() if v}
    else:
        out = {}

    base_uri = str(manifest.get("gcs_uri") or "").rstrip("/")
    if base_uri and len(out) < len(BACKTEST_SNAPSHOT_COMPONENTS):
        for name in BACKTEST_SNAPSHOT_COMPONENTS:
            out.setdefault(name, f"{base_uri}/{name}.parquet")

    missing = [name for name in BACKTEST_SNAPSHOT_COMPONENTS if not out.get(name)]
    if missing:
        raise RuntimeError(f"backtest_snapshot_components_missing:{','.join(missing)}")
    return out


def _read_snapshot_parquet(uri: str, *, transform=None) -> pl.DataFrame:
    from services.snapshot_parquet import read_snapshot_parquet
    return read_snapshot_parquet(uri, transform=transform)


def _snapshot_lazy_filter(lazy: pl.LazyFrame, *, start_date: str, end_date: str,
                          symbols=None, stocks=None) -> pl.LazyFrame:
    """Execute the original join/filter order lazily, retaining empty schemas."""
    columns = lazy.collect_schema().names()
    if lazy.select(pl.len()).collect().item() == 0:
        return lazy  # Original eager helpers leave empty inputs unchanged.
    if (stocks is not None and 'symbol' not in columns and 'stock_id' in columns
            and {'id', 'symbol'}.issubset(stocks.columns)):
        lazy = lazy.join(stocks.select(pl.col('id').alias('stock_id'), 'symbol').lazy(),
                         on='stock_id', how='inner').drop('stock_id')
        columns = lazy.collect_schema().names()
        if lazy.select(pl.len()).collect().item() == 0:
            return lazy  # Empty join retains source date dtype, including Date.
    if 'date' in columns:
        lazy = lazy.with_columns(pl.col('date').cast(pl.Utf8)).filter(
            (pl.col('date') >= start_date) & (pl.col('date') <= end_date))
    if symbols and 'symbol' in columns:
        lazy = lazy.filter(pl.col('symbol').is_in(set(symbols)))
    return lazy


def _date_filter(df: pl.DataFrame, start_date: str, end_date: str) -> pl.DataFrame:
    if df.is_empty() or "date" not in df.columns:
        return df
    return (
        df.with_columns(pl.col("date").cast(pl.Utf8))
        .filter((pl.col("date") >= start_date) & (pl.col("date") <= end_date))
    )


def _sort_snapshot_frame(df: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    present = [key for key in keys if key in df.columns]
    return df.sort(present) if present and not df.is_empty() else df


def _with_symbol_from_stocks(df: pl.DataFrame, stocks_df: pl.DataFrame) -> pl.DataFrame:
    if df.is_empty() or "symbol" in df.columns:
        return df
    if "stock_id" not in df.columns or not {"id", "symbol"}.issubset(set(stocks_df.columns)):
        return df
    symbol_map = stocks_df.select([pl.col("id").alias("stock_id"), "symbol"])
    return df.join(symbol_map, on="stock_id", how="inner").drop("stock_id", strict=False)


def _filter_snapshot_symbols(df: pl.DataFrame, symbols: Optional[list[str]]) -> pl.DataFrame:
    if not symbols or df.is_empty() or "symbol" not in df.columns:
        return df
    return df.filter(pl.col("symbol").is_in(set(symbols)))


# ═══════════════════════════════════════════════════════════════════════════════
# Data Loader (Phase 6a.0)
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class BacktestDataset:
    """
    In-memory snapshot of all D1 data needed to replay a date range.

    Layout (Phase 2: flat Polars DataFrames, no MultiIndex):
      - prices:      columns: symbol, date, open, high, low, close, volume, avg_price
      - indicators:  columns: symbol, date, ma5/10/20/60 + rsi14 + macd* + atr14 + bb_*
      - chips:       columns: symbol, date, foreign/trust/dealer net + margin + short
      - market_risk: columns: date, vix/twii_* + risk_score/level + adl + bull_alignment
      - universe:    dict[date_str, set[symbol]] — point-in-time tradable symbols

    Memory estimate for full D1 (2,346 stocks × 580 days):
      - prices:      ~1.67M rows × 8 cols × 8 bytes ≈ 107 MB
      - indicators:  ~1.67M rows × 14 cols × 8 bytes ≈ 187 MB
      - chips:       ~1.67M rows × 11 cols × 8 bytes ≈ 147 MB
      - market_risk: ~580 rows × 20 cols × 8 bytes ≈ 93 KB (trivial)
      Total: ~440 MB → fits in Cloud Run mem=2GB with headroom for replay state.
    """
    prices: pl.DataFrame
    indicators: pl.DataFrame
    chips: pl.DataFrame
    market_risk: pl.DataFrame
    stocks: pl.DataFrame           # symbol metadata: sector, listed/delisted dates
    trading_days: list[str]        # sorted unique dates that have price data
    start_date: str
    end_date: str

    # Optional sealed daily source component; absence is not proof of no action.
    corporate_sources: dict[str, dict] = field(default_factory=dict)
    # Research-history datasets only: accounting assumption used when params carry none.
    research_accounting: Optional[dict[str, str]] = None
    replay_frames: Optional[dict[str, pl.DataFrame]] = field(default=None, repr=False)

    # Lazy-computed universe cache — point-in-time tradable set per date
    _universe_cache: dict[str, set[str]] = field(default_factory=dict)

    # ── A1 (Sprint 6a.8, 2026-04-09): Hot-path per-symbol caches ─────────────
    # Two layers of cache, both built once at load_from_d1 tail.
    #
    # Layer 1 — DataFrame cache (backwards compatible):
    #   Per-symbol single-index DataFrames sorted by date. Used by the legacy
    #   `get_price_history` / `get_chip_history` API so external callers (tests,
    #   parity fixtures) still work without code changes.
    #
    # Layer 2 — Numpy-array cache (hot path):
    #   Per-symbol dicts of sorted numpy arrays + a sorted `dates` array that
    #   supports O(log n) binary search via `np.searchsorted`. Used by the new
    #   `get_price_history_np` / `get_chip_history_np` fast paths that return
    #   zero-copy numpy views instead of new DataFrame objects. Profile before
    #   A1: 13k × get_price_history = 8s. After A1 (DataFrame cache): 2.8s.
    #   After A1 (numpy cache + fast scorer): target <0.5s.
    _price_cache: dict[str, pl.DataFrame] = field(default_factory=dict, repr=False)
    _chip_cache: dict[str, pl.DataFrame] = field(default_factory=dict, repr=False)
    # Numpy fast-path cache: {symbol: {"dates": np.ndarray[str],
    #                                  "open"/"high"/"low"/"close"/"volume": np.ndarray[float]}}
    _price_np: dict[str, dict] = field(default_factory=dict, repr=False)
    # Chip numpy cache: {symbol: {"dates": np.ndarray[str],
    #                             "foreign_net"/"trust_net": np.ndarray[float]}}
    _chip_np: dict[str, dict] = field(default_factory=dict, repr=False)

    # ─────────────────────────────────────────────────────────────────────────
    # Loader entrypoint
    # ─────────────────────────────────────────────────────────────────────────
    @classmethod
    def load_from_d1(
        cls,
        start_date: str,
        end_date: str,
        symbols: Optional[list[str]] = None,
    ) -> "BacktestDataset":
        """
        Pull all backtest inputs from D1 in one shot.

        Args:
            start_date: 'YYYY-MM-DD' inclusive lower bound
            end_date:   'YYYY-MM-DD' inclusive upper bound
            symbols:    optional subset filter; None = full universe

        Point-in-time correctness (C1 fix from backtest_service):
          universe includes delisted stocks whose delisted_date >= start_date,
          so backtest doesn't have survivorship bias.
        """
        logger.info(f"[BacktestEngine] Loading D1 data {start_date}~{end_date}...")

        stocks_df = cls._load_stocks(symbols, start_date, end_date)
        if stocks_df.is_empty():
            raise RuntimeError("No stocks matched filter")

        stock_ids = stocks_df.get_column("id").to_list()
        symbol_map = dict(zip(stocks_df.get_column("id").to_list(), stocks_df.get_column("symbol").to_list()))
        logger.info(f"[BacktestEngine]   Universe: {len(stock_ids)} stocks")

        prices_df = cls._load_prices(stock_ids, symbol_map, start_date, end_date)
        logger.info(f"[BacktestEngine]   Prices: {len(prices_df)} rows")

        if prices_df.is_empty():
            raise RuntimeError(f"No prices in range {start_date}~{end_date}")

        indicators_df = cls._load_indicators(stock_ids, symbol_map, start_date, end_date)
        logger.info(f"[BacktestEngine]   Indicators: {len(indicators_df)} rows")

        chip_symbols = stocks_df.get_column("symbol").to_list()
        chips_df = cls._load_chips(chip_symbols, start_date, end_date)
        logger.info(f"[BacktestEngine]   Chips: {len(chips_df)} rows")

        risk_df = cls._load_market_risk(start_date, end_date)
        logger.info(f"[BacktestEngine]   Market risk: {len(risk_df)} rows")

        trading_days = sorted(prices_df.get_column("date").unique().to_list())
        logger.info(f"[BacktestEngine]   Trading days: {len(trading_days)}")

        ds = cls(
            prices=prices_df,
            indicators=indicators_df,
            chips=chips_df,
            market_risk=risk_df,
            stocks=stocks_df,
            trading_days=trading_days,
            start_date=start_date,
            end_date=end_date,
        )
        # A1 hot-path cache: build per-symbol single-index DataFrames ONCE so
        # replay screener can skip MultiIndex .xs() on every stock-day.
        ds._build_hot_caches()
        return ds

    @classmethod
    def load_from_snapshot_manifest(
        cls,
        manifest: dict[str, Any],
        start_date: str,
        end_date: str,
        symbols: Optional[list[str]] = None,
        allow_corporate_history: bool = False,
    ) -> "BacktestDataset":
        """Load replay inputs from a compute snapshot manifest."""
        snapshot_id = manifest.get("snapshot_id") or "unknown"
        logger.info(
            "[BacktestEngine] Loading snapshot %s data %s~%s...",
            snapshot_id,
            start_date,
            end_date,
        )
        component_uris = _snapshot_component_uris(manifest)
        # GA may explicitly consume reconstructed economic history. The live
        # Paper receipt reader remains strict and is never used as a fallback.
        from services.research_corporate_history import load_research_corporate_components
        corporate_sources = load_research_corporate_components(
            component_uris, _read_snapshot_parquet, allow_history=allow_corporate_history)
        stocks_df = _read_snapshot_parquet(component_uris["stocks"])
        if stocks_df.is_empty() or "symbol" not in stocks_df.columns:
            raise RuntimeError(f"backtest_snapshot_stocks_invalid:{snapshot_id}")
        stocks_df = stocks_df.with_columns([
            pl.col("listed_date").cast(pl.Utf8) if "listed_date" in stocks_df.columns else pl.lit(None).alias("listed_date"),
            pl.col("delisted_date").cast(pl.Utf8) if "delisted_date" in stocks_df.columns else pl.lit(None).alias("delisted_date"),
        ])
        stocks_df = stocks_df.filter(
            ((pl.col("delisted_date").is_null()) | (pl.col("delisted_date") >= start_date))
            & ((pl.col("listed_date").is_null()) | (pl.col("listed_date") <= end_date))
        )
        stocks_df = _filter_snapshot_symbols(stocks_df, symbols)
        if stocks_df.is_empty():
            raise RuntimeError(f"backtest_snapshot_no_stocks:{snapshot_id}")

        def load_market_component(name):
            return _read_snapshot_parquet(component_uris[name], transform=lambda lazy:
                _snapshot_lazy_filter(lazy, start_date=start_date, end_date=end_date,
                    symbols=symbols if name != "market_risk" else None,
                    stocks=stocks_df if name != "market_risk" else None))
        frames = {name: load_market_component(name) for name in ("prices", "indicators", "chips", "market_risk")}
        # Mode B must use the same immutable inputs, never today's mutable D1.
        for name in ('signals', 'verified_predictions', 'market_breadth', 'us_market_signals', 'market_regime_state'):
            if name in component_uris:
                frames[name] = _read_snapshot_parquet(component_uris[name])

        prices_df = _with_symbol_from_stocks(frames["prices"], stocks_df)
        indicators_df = _with_symbol_from_stocks(frames["indicators"], stocks_df)
        chips_df = _with_symbol_from_stocks(frames["chips"], stocks_df)

        prices_df = _sort_snapshot_frame(
            _filter_snapshot_symbols(_date_filter(prices_df, start_date, end_date), symbols),
            ["symbol", "date"],
        )
        if prices_df.is_empty():
            raise RuntimeError(f"backtest_snapshot_no_prices:{snapshot_id}:{start_date}~{end_date}")

        indicators_df = _sort_snapshot_frame(
            _filter_snapshot_symbols(_date_filter(indicators_df, start_date, end_date), symbols),
            ["symbol", "date"],
        )
        chips_df = _sort_snapshot_frame(
            _filter_snapshot_symbols(_date_filter(chips_df, start_date, end_date), symbols),
            ["symbol", "date"],
        )
        risk_df = _sort_snapshot_frame(
            _date_filter(frames["market_risk"], start_date, end_date),
            ["date"],
        )

        calendar_prices = prices_df
        if 'market' in stocks_df.columns:
            tradable_symbols = stocks_df.filter(pl.col('market').is_in(['TWSE', 'OTC']))['symbol']
            calendar_prices = prices_df.filter(pl.col('symbol').is_in(tradable_symbols.implode()))
        trading_days = sorted(calendar_prices.get_column("date").cast(pl.Utf8).unique().to_list())
        ds = cls(
            prices=prices_df,
            indicators=indicators_df,
            chips=chips_df,
            market_risk=risk_df,
            stocks=stocks_df,
            trading_days=trading_days,
            start_date=start_date,
            end_date=end_date,
            corporate_sources=corporate_sources,
            replay_frames={k: frames[k] for k in ('signals', 'verified_predictions', 'market_breadth', 'us_market_signals', 'market_regime_state') if k in frames},
        )
        ds._build_hot_caches()
        return ds

    @classmethod
    def load_from_snapshot(
        cls,
        start_date: str,
        end_date: str,
        symbols: Optional[list[str]] = None,
        business_date: Optional[str] = None,
    ) -> "BacktestDataset":
        manifest = latest_dataset_snapshot(
            kind="backtest_dataset",
            business_date=business_date,
            access_tier="compute",
        )
        if not manifest:
            raise RuntimeError(f"backtest_snapshot_manifest_missing:{business_date or 'latest'}")
        return cls.load_from_snapshot_manifest(
            manifest=manifest,
            start_date=start_date,
            end_date=end_date,
            symbols=symbols,
        )

    @classmethod
    def load_for_research(
        cls,
        *,
        lane: str,
        start_date: str,
        end_date: str,
        symbols: Optional[list[str]] = None,
        business_date: Optional[str] = None,
        mode: ResearchDataMode | None = None,
        corporate_history: bool = False,
    ) -> tuple["BacktestDataset", dict[str, Any]]:
        """Research replay inputs.

        corporate_history=True reads reconstructed economic history
        (`ga_research_dataset` with `corporate_history_records`) instead of the
        live Paper receipts, which only cover Paper's own holdings. It needs an
        immutable snapshot (D1 has no history tape) and drops issuers whose
        terms are unresolved; the exclusion report rides in the access dict.
        """
        if corporate_history:
            if mode not in (None, "snapshot", "auto"):
                # A configuration error, not a snapshot that may still arrive.
                raise ValueError(f"corporate_history_requires_snapshot:{mode}")
            from services.research_corporate_history import COMPONENT, RESEARCH_ACCOUNTING_DEFAULTS
            from services.research_corporate_preflight import adopt_corporate_history
            data_access = resolve_research_data_access(
                lane=lane,
                kind="ga_research_dataset",
                business_date=business_date or end_date,
                required_start_date=start_date,
                required_end_date=end_date,
                mode="snapshot",
                required_components=("signals", COMPONENT),
            )
            dataset = cls.load_from_snapshot_manifest(
                manifest=data_access.snapshot,
                start_date=start_date,
                end_date=end_date,
                symbols=symbols,
                allow_corporate_history=True,
            )
            exclusion = adopt_corporate_history(dataset, start_date, end_date)
            access = data_access.to_dict()
            access["corporate_source"] = COMPONENT
            access["research_accounting_assumption"] = dict(RESEARCH_ACCOUNTING_DEFAULTS)
            access["corporate_history_exclusion"] = exclusion
            return dataset, access
        data_access = resolve_research_data_access(
            lane=lane,
            kind="backtest_dataset",
            business_date=business_date or end_date,
            required_start_date=start_date,
            required_end_date=end_date,
            mode=mode,
            required_components=("signals", "corporate_source_records"),
        )
        if data_access.source == "snapshot" and data_access.snapshot:
            dataset = cls.load_from_snapshot_manifest(
                manifest=data_access.snapshot,
                start_date=start_date,
                end_date=end_date,
                symbols=symbols,
            )
        else:
            logger.info("[BacktestEngine] Explicit D1 fallback for %s: %s", lane, data_access.reason)
            dataset = cls.load_from_d1(start_date=start_date, end_date=end_date, symbols=symbols)
        return dataset, data_access.to_dict()

    # ─────────────────────────────────────────────────────────────────────────
    # A1 hot-path cache builder (Sprint 6a.8)
    # ─────────────────────────────────────────────────────────────────────────
    def _build_hot_caches(self) -> None:
        """
        Two-layer cache build (see _price_cache / _price_np docstring above).

        Layer 1 (Polars DataFrame): for backwards-compatible `get_price_history`.
        Layer 2 (Numpy arrays): for zero-copy fast path `get_price_history_np`.

        Cost: ~1s at load_from_d1 tail for ~250 symbols.
        """
        import time as _time
        t0 = _time.perf_counter()

        # Layer 1: Polars DataFrame cache + Layer 2: Numpy snapshot
        # M14: sorted(keys) for deterministic iteration
        #
        # B1 fix (2026-04-20): Polars ≥1.0 `partition_by(..., as_dict=True)` returns
        # tuple keys even for single-column partitions (e.g. ("2330",) not "2330").
        # This silently made `_price_np["2330"]` miss → replay_screener_for_date
        # returned 0 candidates → 0 trades regression since 2.0 migration (73c2c8b).
        # Unwrap to str key so `get_price_history_np(symbol: str)` lookup hits.
        def _unwrap(key):
            return key[0] if isinstance(key, tuple) else key

        if not self.prices.is_empty():
            partitions = self.prices.partition_by("symbol", as_dict=True)
            for key in sorted(partitions.keys()):
                sym = _unwrap(key)
                grp = partitions[key]
                df = grp.drop("symbol").sort("date")
                self._price_cache[sym] = df
                dates_arr = df.get_column("date").to_numpy().astype("U10")
                self._price_np[sym] = {
                    "dates":  dates_arr,
                    "open":   df.get_column("open").to_numpy().astype(np.float64).copy(),
                    "high":   df.get_column("high").to_numpy().astype(np.float64).copy(),
                    "low":    df.get_column("low").to_numpy().astype(np.float64).copy(),
                    "close":  df.get_column("close").to_numpy().astype(np.float64).copy(),
                    "volume": df.get_column("volume").to_numpy().astype(np.float64).copy(),
                }

        if not self.chips.is_empty():
            partitions = self.chips.partition_by("symbol", as_dict=True)
            for key in sorted(partitions.keys()):
                sym = _unwrap(key)
                grp = partitions[key]
                df = grp.drop("symbol").sort("date")
                self._chip_cache[sym] = df
                dates_arr = df.get_column("date").to_numpy().astype("U10")
                chip_np = {"dates": dates_arr}
                for col in (
                    "foreign_net", "trust_net", "dealer_net",
                    "broker_net_shares", "broker_estimated_amount", "broker_count", "broker_concentration",
                    "margin_balance", "short_balance", "margin_usage_ratio",
                    "short_buy", "short_sell", "short_stock_repayment", "short_usage_ratio",
                    "security_lending_sell", "security_lending_sell_return",
                    "security_lending_sell_balance", "security_lending_balance",
                ):
                    chip_np[col] = (
                        df.get_column(col).to_numpy().astype(np.float64).copy()
                        if col in df.columns else np.zeros(len(df), dtype=np.float64)
                    )
                self._chip_np[sym] = chip_np

        elapsed = _time.perf_counter() - t0
        logger.info(
            f"[BacktestEngine]   Hot cache built: "
            f"{len(self._price_cache)} price sym / {len(self._chip_cache)} chip sym "
            f"(2-layer: DataFrame + numpy) in {elapsed:.2f}s"
        )

    # ─────────────────────────────────────────────────────────────────────────
    # A1 numpy fast-path lookups (Sprint 6a.8)
    # ─────────────────────────────────────────────────────────────────────────
    def get_price_history_np(
        self, symbol: str, end_date: str, lookback_days: int
    ) -> Optional[dict]:
        """
        Fast path: return dict of numpy arrays (views, zero-copy) for a symbol's
        trailing bars up to end_date. Returns None if symbol has no data.

        Output dict keys: n, dates, open, high, low, close, volume
        All arrays are zero-copy numpy slices of the cached contiguous arrays.
        The returned dict is a new container each call but the arrays themselves
        share memory with the cache — so DO NOT mutate.
        """
        cache = self._price_np.get(symbol)
        if cache is None:
            return None
        dates = cache["dates"]
        # end_date is a 'YYYY-MM-DD' string; dates array is sorted ascending.
        # searchsorted side='right' → first index STRICTLY after end_date.
        # Our semantic: INCLUDE end_date → use side='right' so end_date itself is included.
        idx = int(np.searchsorted(dates, end_date, side="right"))
        start = max(0, idx - lookback_days)
        if start >= idx:
            return None
        return {
            "n":      idx - start,
            "dates":  dates[start:idx],
            "open":   cache["open"][start:idx],
            "high":   cache["high"][start:idx],
            "low":    cache["low"][start:idx],
            "close":  cache["close"][start:idx],
            "volume": cache["volume"][start:idx],
        }

    def get_chip_history_np(
        self, symbol: str, end_date: str, lookback_days: int = 5
    ) -> Optional[dict]:
        """Fast-path chip history (same semantics as get_price_history_np)."""
        cache = self._chip_np.get(symbol)
        if cache is None:
            return None
        dates = cache["dates"]
        idx = int(np.searchsorted(dates, end_date, side="right"))
        start = max(0, idx - lookback_days)
        if start >= idx:
            return None
        out = {
            "n":           idx - start,
            "dates":       dates[start:idx],
        }
        for key, values in cache.items():
            if key == "dates":
                continue
            out[key] = values[start:idx]
        return out

    # ─────────────────────────────────────────────────────────────────────────
    # SQL helpers — one query per table, whole range at once
    # ─────────────────────────────────────────────────────────────────────────
    @staticmethod
    def _load_stocks(
        symbols: Optional[list[str]], start_date: str, end_date: Optional[str] = None
    ) -> pl.DataFrame:
        """
        Load stock metadata with point-in-time universe filter.
        Include delisted stocks whose delisted_date >= start_date (C1 fix).

        NOTE (2026-04-09 F1 fix): 不濾 in_current_watchlist=1。in_current_watchlist
        是 ML 運算成本收束（每週 ~33 檔進 Modal），不是 tradable universe 定義。
        SLTP/L2 Optuna 需要 vol-branched full universe 樣本。真正的 tradability
        載入與區間相交的股票；上市資格由 get_universe_at 逐日判斷。

        D1 SQLite 變數上限 ~100，若 symbols > 80 改用「無 IN filter 拉全宇宙 +
        Polars 後過濾」避免 too-many-variables。
        """
        base_where = [
            "(delisted_date IS NULL OR delisted_date >= ?)",
            "(listed_date IS NULL OR listed_date <= ?)",
        ]
        base_params: list = [start_date, end_date or start_date]

        # Small subset → inline SQL IN; large subset → Polars post-filter
        if symbols and len(symbols) <= 80:
            placeholders = ",".join("?" * len(symbols))
            base_where.append(f"symbol IN ({placeholders})")
            base_params.extend(symbols)

        sql = f"""
            SELECT id, symbol, name, COALESCE(listing_market,market) AS market, sector, in_current_watchlist,
                   listed_date, delisted_date, listed_date_source, listing_observed_at, listing_checksum
            FROM stocks
            WHERE {' AND '.join(base_where)}
        """
        rows = CORE_D1_CLIENT.query(sql, base_params)
        # 2026-04-18 #32 dry-run fix: delisted_date is sparse (mostly null with
        # occasional date strings) → default schema infer crashes with
        # "could not append value '2026-01-22' of type str". Set infer_schema_length=None
        # to let Polars scan all rows before deciding the column's dtype.
        df = pl.DataFrame(rows, infer_schema_length=None) if rows else pl.DataFrame()

        # Large subset path: filter in Polars after fetching full tradable universe
        if symbols and len(symbols) > 80 and not df.is_empty():
            df = df.filter(pl.col("symbol").is_in(set(symbols)))

        return df

    @staticmethod
    def _load_prices(
        stock_ids: list[int],
        symbol_map: dict[int, str],
        start_date: str,
        end_date: str,
    ) -> pl.DataFrame:
        """
        Load OHLCV for given stock_ids, date range.

        D1 has ~1.67M total rows — for full-range backtest we hit row limits
        (D1 HTTP API caps at ~100k rows per response). Chunk by date window.
        """
        chunks: list[pl.DataFrame] = []
        chunk_start = start_date
        while chunk_start <= end_date:
            chunk_end = _date_add(chunk_start, 60)
            if chunk_end > end_date:
                chunk_end = end_date

            # Raw OHLCV only. The legacy stock_prices.adj_close column mixes
            # FinLab-adjusted values with raw-close copies (2026-06 and the
            # 2026-08-24 / 2026-09-01 mirror writes), so it must not be read here.
            # The engine never consumed it: the numpy hot cache and every replay
            # path use raw open/high/low/close only (no dividend/split adjustment).
            sql = """
                SELECT stock_id, date, open, high, low, close,
                       volume, avg_price
                FROM stock_prices
                WHERE date >= ? AND date <= ?
            """
            rows = MARKET_D1_CLIENT.query(sql, [chunk_start, chunk_end])
            if rows:
                df = pl.DataFrame(rows, infer_schema_length=None)
                # Map stock_id → symbol via join
                map_df = pl.DataFrame({"stock_id": list(symbol_map.keys()), "symbol": list(symbol_map.values())})
                df = df.join(map_df, on="stock_id", how="inner")
                chunks.append(df)

            if chunk_end == end_date:
                break
            chunk_start = _date_add(chunk_end, 1)

        from services.retention_market_history import archived_market_projection
        cold = list(archived_market_projection('stock_prices', sql, [start_date, end_date],
            start_date, end_date, query_hot=MARKET_D1_CLIENT.query))
        if cold:
            cold_frame = pl.DataFrame(cold, infer_schema_length=None)
            cold_frame = cold_frame.join(pl.DataFrame({"stock_id": list(symbol_map), "symbol": list(symbol_map.values())}), on="stock_id", how="inner")
            chunks.append(cold_frame)

        if not chunks:
            return _empty_flat_df()

        df = pl.concat(chunks, how="diagonal_relaxed")
        df = df.drop("stock_id", strict=False)
        df = df.sort(["symbol", "date"])
        return df

    @staticmethod
    def _load_indicators(
        stock_ids: list[int],
        symbol_map: dict[int, str],
        start_date: str,
        end_date: str,
    ) -> pl.DataFrame:
        """Load technical indicators, same chunking strategy as prices."""
        chunks: list[pl.DataFrame] = []
        chunk_start = start_date
        while chunk_start <= end_date:
            chunk_end = _date_add(chunk_start, 60)
            if chunk_end > end_date:
                chunk_end = end_date

            sql = """
                SELECT stock_id, date, ma5, ma10, ma20, ma60,
                       rsi14, macd, macd_signal, macd_hist,
                       atr14, bb_upper, bb_mid, bb_lower
                FROM technical_indicators
                WHERE date >= ? AND date <= ?
            """
            rows = MARKET_D1_CLIENT.query(sql, [chunk_start, chunk_end])
            if rows:
                df = pl.DataFrame(rows, infer_schema_length=None)
                map_df = pl.DataFrame({"stock_id": list(symbol_map.keys()), "symbol": list(symbol_map.values())})
                df = df.join(map_df, on="stock_id", how="inner")
                chunks.append(df)

            if chunk_end == end_date:
                break
            chunk_start = _date_add(chunk_end, 1)

        from services.retention_market_history import archived_market_projection
        cold = list(archived_market_projection('technical_indicators', sql, [start_date, end_date],
            start_date, end_date, query_hot=MARKET_D1_CLIENT.query))
        if cold:
            cold_frame = pl.DataFrame(cold, infer_schema_length=None)
            cold_frame = cold_frame.join(pl.DataFrame({"stock_id": list(symbol_map), "symbol": list(symbol_map.values())}), on="stock_id", how="inner")
            chunks.append(cold_frame)

        if not chunks:
            return _empty_flat_df()

        df = pl.concat(chunks, how="diagonal_relaxed")
        df = df.drop("stock_id", strict=False)
        df = df.sort(["symbol", "date"])
        return df

    @staticmethod
    def _load_chips(
        symbols: list[str], start_date: str, end_date: str
    ) -> pl.DataFrame:
        """
        Load chip data. Note: chip_data uses `symbol` directly (not stock_id).
        Chunk by date to stay under D1 row limit.
        """
        chunks: list[pl.DataFrame] = []
        canonical_detail_chunks: list[pl.DataFrame] = []
        broker_chunks: list[pl.DataFrame] = []
        chunk_start = start_date
        while chunk_start <= end_date:
            chunk_end = _date_add(chunk_start, 60)
            if chunk_end > end_date:
                chunk_end = end_date

            sql = """
                SELECT symbol, date,
                       foreign_buy, foreign_sell, foreign_net,
                       trust_buy, trust_sell, trust_net,
                       dealer_buy, dealer_sell, dealer_net,
                       margin_balance, short_balance
                FROM chip_data
                WHERE date >= ? AND date <= ?
            """
            rows = MARKET_D1_CLIENT.query(sql, [chunk_start, chunk_end])
            if rows:
                chunks.append(pl.DataFrame(rows, infer_schema_length=None))

            try:
                canonical_rows = MARKET_D1_CLIENT.query(
                    """
                    SELECT stock_id AS symbol, date,
                           margin_usage_ratio,
                           short_buy, short_sell, short_stock_repayment, short_usage_ratio,
                           security_lending_sell, security_lending_sell_return,
                           security_lending_sell_balance, security_lending_balance
                    FROM canonical_chip_daily
                    WHERE date >= ? AND date <= ?
                    """,
                    [chunk_start, chunk_end],
                )
                if canonical_rows:
                    canonical_detail_chunks.append(pl.DataFrame(canonical_rows, infer_schema_length=None))
            except Exception:
                pass

            try:
                broker_rows = MARKET_D1_CLIENT.query(
                    """
                    SELECT stock_id AS symbol, date,
                           net_shares AS broker_net_shares,
                           estimated_amount AS broker_estimated_amount,
                           broker_count,
                           concentration AS broker_concentration
                    FROM canonical_broker_flow_daily
                    WHERE date >= ? AND date <= ?
                    """,
                    [chunk_start, chunk_end],
                )
                if broker_rows:
                    broker_chunks.append(pl.DataFrame(broker_rows, infer_schema_length=None))
            except Exception:
                pass

            if chunk_end == end_date:
                break
            chunk_start = _date_add(chunk_end, 1)

        from services.retention_market_history import archived_market_projection
        cold = list(archived_market_projection('chip_data', sql, [start_date, end_date],
            start_date, end_date, query_hot=MARKET_D1_CLIENT.query))
        if cold:
            cold_frame = pl.DataFrame(cold, infer_schema_length=None)
            chunks.append(cold_frame)

        if not chunks:
            return _empty_flat_df()

        df = pl.concat(chunks, how="diagonal_relaxed")
        if canonical_detail_chunks:
            detail_df = pl.concat(canonical_detail_chunks, how="diagonal_relaxed").unique(subset=["symbol", "date"], keep="last")
            df = df.join(detail_df, on=["symbol", "date"], how="left")
        if broker_chunks:
            broker_df = pl.concat(broker_chunks, how="diagonal_relaxed").unique(subset=["symbol", "date"], keep="last")
            df = df.join(broker_df, on=["symbol", "date"], how="left")
        df = df.sort(["symbol", "date"])
        return df

    @staticmethod
    def _load_market_risk(start_date: str, end_date: str) -> pl.DataFrame:
        """Load market-wide risk metrics (~580 rows total — no chunking needed)."""
        sql = """
            SELECT date, vix, vix_level, twii_close, twii_vol20, twii_ma20, twii_bias,
                   foreign_consecutive_sell, foreign_net_5d, margin_ratio,
                   limit_down_count, limit_down_pct,
                   risk_score, risk_level,
                   adl_value, adl_trend,
                   bull_alignment_count, bull_alignment_pct
            FROM market_risk
            WHERE date >= ? AND date <= ?
            ORDER BY date
        """
        rows = CORE_D1_CLIENT.query(sql, [start_date, end_date])
        if not rows:
            return pl.DataFrame()
        df = pl.DataFrame(rows, infer_schema_length=None)
        df = df.sort("date")
        return df

    # ─────────────────────────────────────────────────────────────────────────
    # Accessors (hot path — replay loop calls these every day for every stock)
    # ─────────────────────────────────────────────────────────────────────────
    def exclude_symbols(self, symbols: set[str]) -> None:
        """Remove symbols from the tradable universe; their price bars stay for reference reads."""
        self.stocks = self.stocks.filter(~pl.col("symbol").is_in(sorted(symbols)))
        self._universe_cache = {}

    def get_universe_at(self, date: str) -> set[str]:
        """
        Point-in-time tradable universe for a given date.

        A symbol is tradable at `date` if:
          - it was listed (listed_date <= date or listed_date is NULL), AND
          - it was not yet delisted (delisted_date IS NULL or delisted_date > date), AND
          - it has a price bar in the dataset for that date, AND
          - it is a TWSE/OTC listing and not an ETF (Worker isEtfPatternSymbol)
        """
        if date in self._universe_cache:
            return self._universe_cache[date]

        # Symbols with a price bar on this date
        bars_today = self.prices.filter(pl.col("date") == date)
        has_bar = set(bars_today.get_column("symbol").to_list()) if not bars_today.is_empty() else set()

        # Filter by listed/delisted dates
        active_df = self.stocks.filter(
            ((pl.col("listed_date").is_null()) | (pl.col("listed_date") <= date))
            & ((pl.col("delisted_date").is_null()) | (pl.col("delisted_date") > date))
        )
        # The existing emerging lane is watchlist/shadow only, not a paper-buy
        # universe. Preserve exact FinLab venue instead of treating ROTC as OTC.
        if 'market' in active_df.columns:
            active_df = active_df.filter(pl.col('market').is_in(['TWSE', 'OTC']))
        # Paper L0 hard-gates ETFs (market=='ETF' or ETF symbol pattern), so research replay does too.
        etf = pl.col('symbol').cast(pl.Utf8).str.strip_chars().str.to_uppercase().str.contains('|'.join(ETF_PATTERN_SYMBOL_REGEXES))
        active = set(active_df.filter(~etf.fill_null(False)).get_column('symbol').to_list())

        universe = has_bar & active
        self._universe_cache[date] = universe
        return universe

    def get_bar(self, symbol: str, date: str) -> Optional[dict]:
        """Get OHLCV bar for (symbol, date). Returns None if missing."""
        result = self.prices.filter(
            (pl.col("symbol") == symbol) & (pl.col("date") == date)
        )
        if result.is_empty():
            return None
        return result.row(0, named=True)

    def get_indicator(self, symbol: str, date: str) -> Optional[dict]:
        """Get technical indicator snapshot for (symbol, date)."""
        result = self.indicators.filter(
            (pl.col("symbol") == symbol) & (pl.col("date") == date)
        )
        if result.is_empty():
            return None
        return result.row(0, named=True)

    def get_chip(self, symbol: str, date: str) -> Optional[dict]:
        """Get chip data for (symbol, date)."""
        result = self.chips.filter(
            (pl.col("symbol") == symbol) & (pl.col("date") == date)
        )
        if result.is_empty():
            return None
        return result.row(0, named=True)

    def get_market_risk(self, date: str) -> Optional[dict]:
        """Get market risk row for a date."""
        result = self.market_risk.filter(pl.col("date") == date)
        if result.is_empty():
            return None
        return result.row(0, named=True)

    def get_price_history(
        self, symbol: str, end_date: str, lookback_days: int
    ) -> pl.DataFrame:
        """
        Get trailing N trading bars for a symbol up to (and including) end_date.
        Used by screener for momentum / volatility / ATR calcs.

        A1 fast path (2026-04-09 Sprint 6a.8):
          Uses `_price_cache` if built (normal load_from_d1 path). Falls back to
          filter on main DataFrame if cache is absent (e.g. manual construction in tests).
        """
        cached = self._price_cache.get(symbol)
        if cached is not None:
            return cached.filter(pl.col("date") <= end_date).tail(lookback_days)
        # Fallback: filter main DataFrame
        all_bars = self.prices.filter(pl.col("symbol") == symbol)
        if all_bars.is_empty():
            return pl.DataFrame()
        return all_bars.filter(pl.col("date") <= end_date).tail(lookback_days)

    def get_chip_history(
        self, symbol: str, end_date: str, lookback_days: int = 5
    ) -> pl.DataFrame:
        """
        Get trailing N chip rows for a symbol up to (and including) end_date.
        Returns empty DataFrame if no chip data for this symbol.

        A1 fast path (2026-04-09 Sprint 6a.8):
          Same design as `get_price_history` — cache-first, fallback to filter.
        """
        cached = self._chip_cache.get(symbol)
        if cached is not None:
            return cached.filter(pl.col("date") <= end_date).tail(lookback_days)
        # Fallback
        hist = self.chips.filter(pl.col("symbol") == symbol)
        if hist.is_empty():
            return pl.DataFrame()
        return hist.filter(pl.col("date") <= end_date).tail(lookback_days)


# ═══════════════════════════════════════════════════════════════════════════════
# Utilities
# ═══════════════════════════════════════════════════════════════════════════════

def _empty_flat_df() -> pl.DataFrame:
    """Return an empty DataFrame with symbol + date columns for no-result backtests."""
    return pl.DataFrame(schema={"symbol": pl.Utf8, "date": pl.Utf8})


def _date_add(date_str: str, days: int) -> str:
    """Add N calendar days to a 'YYYY-MM-DD' string."""
    d = datetime.strptime(date_str[:10], "%Y-%m-%d")
    return (d + timedelta(days=days)).strftime("%Y-%m-%d")


def _date_diff(d1: str, d2: str) -> int:
    """Calendar-day diff between two date strings."""
    try:
        a = datetime.strptime(d1[:10], "%Y-%m-%d")
        b = datetime.strptime(d2[:10], "%Y-%m-%d")
        return (b - a).days
    except (ValueError, TypeError):
        return 0


# ═══════════════════════════════════════════════════════════════════════════════
# Screener Replay (Phase 6a.1)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Faithful port of Worker marketScreener.ts scoreMultiFactor() + bottom-up
# pipeline + dailyRecommendation.ts Hybrid Ranking (Architecture C).
#
# Mode A simplifications (documented exclusions):
#   - No news/PTT/Anue buzz (external, non-replayable)
#   - No F-Score / financials (quarterly cadence, Sprint 6b candidate)
#   - No ADX / liquidity-tier filter (optional add in 6a.1b if needed)
#   - Correlation dedup lives in the entry simulator, after candidate generation
#   - No 處置股 filter (external TWSE API, non-replayable)
#   - No industry RRG bonus (complex multi-day sector_flow calc; future 6a.1c)
#   - No DelistingMonitor (handled by point-in-time universe in data loader)
#
# For Hybrid Ranking in Mode A: ml_confidence is absent, so we set it to a
# flat 0.5 placeholder and signal_tier to 0.35 (HOLD-equivalent). This makes
# the combined_score reduce to alpha * screener_norm + const, so top-K by
# combined_score is essentially top-K by screener score — which matches
# "Architecture C acts as safety net" semantics when ML is silent.

@dataclass
class ScreenerParams:
    """Subset of trading:config.screener needed for Mode A replay."""
    min_price: float = 15.0
    max_price: float = 2000.0
    min_avg_volume: float = 300_000  # legacy config compatibility; no selection effect
    min_daily_turnover: float = 13_000_000
    max_per_industry: int = 5
    max_candidates: int = 25
    consec_buy_bonus_tiers: list[float] = field(default_factory=lambda: [3, 1])
    consec_buy_day_thresholds: list[int] = field(default_factory=lambda: [5, 3])
    macd_negative_factor: float = 0.5
    keltner_multiplier: float = 1.5
    natr_threshold: float = 3.0
    excess_return_range: tuple[float, float] = (-0.03, 0.05)
    vol_ratio_range: tuple[float, float] = (0.7, 2.5)
    score_calibration_enabled: bool = True
    score_calibration_min_size: int = 30
    score_calibration_percentile_weight: float = 0.65
    score_calibration_zscore_weight: float = 0.35

    @classmethod
    def from_trading_config(cls, tc: dict) -> "ScreenerParams":
        """Build from trading:config dict (as returned by KV)."""
        sc = tc.get("screener", {})
        return cls(
            min_price=sc.get("minPrice", 15),
            max_price=sc.get("maxPrice", 2000),
            min_avg_volume=sc.get("minAvgVolume", 300_000),
            min_daily_turnover=sc.get("minDailyTurnover", 13_000_000),
            max_per_industry=sc.get("maxPerIndustry", 5),
            max_candidates=sc.get("maxCandidates", 25),
            consec_buy_bonus_tiers=sc.get("consecBuyBonusTiers", [3, 1]),
            consec_buy_day_thresholds=sc.get("consecBuyDayThresholds", [5, 3]),
            macd_negative_factor=sc.get("macdNegativeFactor", 0.5),
            keltner_multiplier=sc.get("keltnerMultiplier", 1.5),
            natr_threshold=sc.get("natrThreshold", 3.0),
            excess_return_range=tuple(sc.get("excessReturnRange", [-0.03, 0.05])),
            vol_ratio_range=tuple(sc.get("volRatioRange", [0.7, 2.5])),
            score_calibration_enabled=sc.get("scoreCalibrationEnabled", True) is not False,
            score_calibration_min_size=int(sc.get("scoreCalibrationMinSize", 30)),
            score_calibration_percentile_weight=float(sc.get("scoreCalibrationPercentileWeight", 0.65)),
            score_calibration_zscore_weight=float(sc.get("scoreCalibrationZScoreWeight", 0.35)),
        )


L05_LIQUIDITY_WINDOW_SESSIONS = 20
L05_LIQUIDITY_MIN_OBSERVATIONS = 3


def _median_daily_traded_value(
    closes: np.ndarray,
    volumes: np.ndarray,
    window_sessions: int = L05_LIQUIDITY_WINDOW_SESSIONS,
) -> float | None:
    window = min(max(0, int(window_sessions)), len(closes), len(volumes))
    if window < L05_LIQUIDITY_MIN_OBSERVATIONS:
        return None
    values = np.asarray(closes[-window:], dtype=float) * np.asarray(volumes[-window:], dtype=float)
    finite = values[np.isfinite(values) & (values >= 0)]
    if len(finite) < L05_LIQUIDITY_MIN_OBSERVATIONS:
        return None
    return float(np.median(finite))


@dataclass
class RankingParams:
    """Subset of trading:config.ranking (Sprint 3 P0-4 Architecture C)."""
    enabled: bool = True
    top_k: int = 3
    alpha: float = 0.40        # screener weight
    beta: float = 0.40         # ml_confidence weight
    gamma: float = 0.20        # signal_tier weight
    screener_denominator: float = 60.0
    promote_min_conf: float = 0.60

    @classmethod
    def from_trading_config(cls, tc: dict) -> "RankingParams":
        rk = tc.get("ranking", {})
        return cls(
            enabled=rk.get("enabled", True),
            top_k=rk.get("topK", 3),
            alpha=rk.get("alpha", 0.40),
            beta=rk.get("beta", 0.40),
            gamma=rk.get("gamma", 0.20),
            screener_denominator=rk.get("screenerDenominator", 60.0),
            promote_min_conf=rk.get("promoteMinConf", 0.60),
        )


@dataclass
class Candidate:
    """Single candidate produced by screener replay for a specific date."""
    symbol: str
    date: str                  # decision date (= T, entry happens T+1)
    close: float
    industry: str
    base_score: float
    chip_score: float
    tech_score: float
    momentum_score: float
    combined_score: float      # Hybrid Ranking (Architecture C)
    reasons: list[str] = field(default_factory=list)
    has_buy_signal: int = 0    # 1 = top-K promoted, 0 = not
    # 2026-04-20 #31 Mode B: real ML confidence loaded from D1 historical
    # predictions (None when running Mode A or no historical row available).
    confidence: Optional[float] = None
    # Plan A extreme-vol E* gate: the R33 E-hat and the gate view of the serving table live on
    # that date (l4_extreme_vol_admission.serving_view with signal_date = date). No loader fills
    # them yet, so every extreme-vol candidate is skipped (a day without a gate, as in live).
    r33_expected_excess: Optional[float] = None
    extreme_vol_admission: Optional[dict[str, Any]] = None
    alpha_context: dict[str, Any] = field(default_factory=dict)
    alpha_allocation: dict[str, Any] = field(default_factory=dict)


# ─────────────────────────────────────────────────────────────────────────────
# 2026-04-20 #31 ML Predictions cache (Mode B prerequisite)
# ─────────────────────────────────────────────────────────────────────────────


class MLPredictionsCache:
    """Pre-loads ensemble-row predictions from D1 for the entire backtest
    date range so simulate_entries_for_date can use the real confidence for
    Kelly sizing (no entry gate) instead of the ml_conf_placeholder=0.60 hardcode.

    Storage: dict {(symbol, date) → confidence float in [0,1]}.
    Returns None on miss (caller decides skip vs default behavior).

    Source:
      D1 predictions WHERE
        model_name='ensemble' AND
        prediction_date BETWEEN start_date AND end_date

    confidence is read from `direction_accuracy` column (set at INSERT time
    by recommendation_service to ml result["confidence"], which is the
    score_to_signal output for the feature-model ensemble; post-Migration C this
    is the same value, ensemble_v2.avg_rank delta is small until time-series
    IC accumulates). Stage 4 follow-up may add ensemble_v2_confidence column.
    """

    def __init__(self, predictions: dict[tuple[str, str], float]):
        self._cache = predictions
        self._n = len(predictions)
        self._symbols = {sym for sym, _ in predictions}
        self._dates = {d for _, d in predictions}

    @classmethod
    def load_from_d1(cls, start_date: str, end_date: str) -> "MLPredictionsCache":
        """Bulk pull historical ensemble predictions for the date range.

        Cross-references stocks.id → symbol so the dict is keyed by symbol
        (matching Candidate.symbol). Returns empty cache if no D1 rows.
        """
        from services.domain_stock_read_models import load_learning_rows_with_symbol, load_core_stock_identities
        from services.retention_history import archived_predictions
        rows = load_learning_rows_with_symbol(
            """SELECT id, stock_id, generated_at, prediction_date AS d, direction_accuracy AS conf
                 FROM predictions
                WHERE model_name='ensemble'
                  AND prediction_date >= ?
                  AND prediction_date <= ?
                  AND direction_accuracy IS NOT NULL""",
            [start_date, end_date],
        )
        identities = load_core_stock_identities()
        for row in archived_predictions(start_date, end_date, model_name='ensemble', hot_ids=[r['id'] for r in rows]):
            stock_id = int(row['stock_id'])
            if stock_id in identities and row.get('direction_accuracy') is not None:
                rows.append({'id': row['id'], 'generated_at': row.get('generated_at'),
                             'symbol': identities[stock_id]['symbol'], 'd': row['prediction_date'],
                             'conf': row['direction_accuracy']})
        out: dict[tuple[str, str], float] = {}
        for r in sorted(rows, key=lambda r: (str(r.get("generated_at") or ""), int(r["id"]))):
            try:
                out[(r["symbol"], r["d"])] = float(r["conf"])
            except (TypeError, ValueError):
                continue
        logger.info(
            f"[MLPredictionsCache] Loaded {len(out)} (symbol,date) "
            f"predictions for {start_date}..{end_date}"
        )
        return cls(out)

    @classmethod
    def empty(cls) -> "MLPredictionsCache":
        return cls({})

    def get(self, symbol: str, date: str) -> Optional[float]:
        """O(1) lookup — returns confidence in [0,1] or None on miss."""
        return self._cache.get((symbol, date))

    def coverage(self, symbol_date_pairs: list[tuple[str, str]]) -> dict:
        """Reports how many of the requested pairs we have predictions for.

        Used by replay_period to log Mode B coverage so user knows what
        fraction of decision points have real ML confidence vs missing.
        """
        n_total = len(symbol_date_pairs)
        n_hit = sum(1 for sd in symbol_date_pairs if sd in self._cache)
        return {
            "total": n_total,
            "hit": n_hit,
            "miss": n_total - n_hit,
            "ratio": round(n_hit / max(n_total, 1), 4),
            "cache_size": self._n,
        }


# ─────────────────────────────────────────────────────────────────────────────
# Scoring (pure function — all inputs are preloaded arrays)
# ─────────────────────────────────────────────────────────────────────────────

def apply_alpha_framework_to_candidates(
    candidates: list[Candidate],
    *,
    alpha_policy: dict | None,
    regime_label: str | None,
    payload_by_symbol: dict[str, dict] | None = None,
    regime_surface: dict | None = None,
    slate_size: int | None = None,
    buy_signal_count: int | None = None,
) -> list[Candidate]:
    """Apply alpha bucket allocation to replay candidates before entry simulation."""
    if not candidates or not alpha_policy:
        return candidates

    from services.alpha_framework import (
        apply_alpha_context,
        build_alpha_context,
        build_liquidity_pool,
        normalize_alpha_policy,
        regime_aware_allocate,
    )

    policy = normalize_alpha_policy(alpha_policy)
    rows: list[dict[str, Any]] = []
    by_symbol = {candidate.symbol: candidate for candidate in candidates}
    # The day's candidates are the pool the relative liquidity ban compares against (live: the scored pool).
    liquidity_pool = build_liquidity_pool(
        [(payload_by_symbol or {}).get(candidate.symbol) for candidate in candidates],
        signal_date=max(str(candidate.date)[:10] for candidate in candidates))
    for candidate in candidates:
        row = {
            "symbol": candidate.symbol,
            "current_price": candidate.close,
            "score": candidate.combined_score,
            "chip_score": candidate.chip_score,
            "tech_score": candidate.tech_score,
            "momentum_score": candidate.momentum_score,
            "confidence": candidate.confidence if candidate.confidence is not None else 0.5,
            "has_buy_signal": candidate.has_buy_signal,
            "watch_points": [],
        }
        ml = {"confidence": row["confidence"], "forecast_pct": 0.0,
              "r33_expected_excess": candidate.r33_expected_excess,
              "extreme_vol_admission": candidate.extreme_vol_admission}
        ctx = build_alpha_context(
            row,
            ml,
            (payload_by_symbol or {}).get(candidate.symbol),
            regime_label,
            regime_surface=regime_surface,
            policy=policy,
            liquidity_pool=liquidity_pool,
        )
        apply_alpha_context(row, ml, ctx)
        candidate.alpha_context = row.get("alpha_context") or {}
        rows.append(row)

    allocated = regime_aware_allocate(
        rows,
        regime_label,
        slate_size=slate_size,
        policy=policy,
        regime_surface=regime_surface,
    )
    selected_count = max(1, buy_signal_count or slate_size or policy["allocation"]["slate_size"])
    selected = {row["symbol"]: row for row in allocated[:selected_count]}
    ordered: list[Candidate] = []
    for row in allocated:
        candidate = by_symbol[row["symbol"]]
        candidate.combined_score = float(row.get("score") or candidate.combined_score)
        candidate.alpha_context = row.get("alpha_context") or candidate.alpha_context
        candidate.alpha_allocation = row.get("alpha_allocation") or {}
        candidate.has_buy_signal = 1 if row["symbol"] in selected else 0
        ordered.append(candidate)
    return ordered


def _clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def _round1(v: float) -> float:
    return round(float(v) * 10) / 10


def _interpolate_clamped(value: float, lower: float, upper: float, lower_score: float, upper_score: float) -> float:
    if not math.isfinite(value):
        return 0.0
    if upper == lower:
        return (lower_score + upper_score) / 2
    t = _clamp((value - lower) / (upper - lower), 0.0, 1.0)
    return lower_score + (upper_score - lower_score) * t


def _score_institutional_chip_intensity(intensity: float) -> float:
    if not math.isfinite(intensity):
        return 0.0
    centered = 15 + math.tanh(intensity / 0.65) * 15
    participation_bonus = _clamp(math.sqrt(max(0.0, intensity)) * 2, 0.0, 2.0) if intensity > 0 else 0.0
    return _round1(_clamp(centered + participation_bonus, 0.0, 32.0))


def _score_rsi_trend_quality(rsi: float) -> float:
    if not math.isfinite(rsi):
        return 0.0
    if rsi < 30:
        score = _interpolate_clamped(rsi, 15, 30, 0, 2)
    elif rsi < 45:
        score = _interpolate_clamped(rsi, 30, 45, 2, 5)
    elif rsi < 55:
        score = _interpolate_clamped(rsi, 45, 55, 5, 7)
    elif rsi <= 65:
        score = _interpolate_clamped(rsi, 55, 65, 7, 10)
    elif rsi <= 72:
        score = _interpolate_clamped(rsi, 65, 72, 10, 6)
    elif rsi <= 80:
        score = _interpolate_clamped(rsi, 72, 80, 6, 2)
    else:
        score = _interpolate_clamped(rsi, 80, 95, 2, 0)
    return _round1(_clamp(score, 0.0, 10.0))


def _chip_array(chip_np: dict, key: str, n: int) -> np.ndarray:
    arr = chip_np.get(key)
    if arr is None:
        return np.zeros(n, dtype=np.float64)
    out = np.asarray(arr[-n:], dtype=np.float64)
    return np.nan_to_num(out, nan=0.0, posinf=0.0, neginf=0.0)


def _last_nonzero_or_none(values: np.ndarray) -> Optional[float]:
    for value in values[::-1]:
        v = float(value)
        if math.isfinite(v) and abs(v) > 1e-12:
            return v
    return None


def _format_abs_twd_amount(amount: float) -> str:
    abs_amount = abs(float(amount or 0.0))
    if abs_amount < 1e8:
        return f"{round(abs_amount / 10_000)}萬"
    return f"{abs_amount / 1e8:.2f}億"


def _pressure_units_score(units: float, latest_close: float, avg_daily_turnover: float, multiplier: float, cap: float) -> float:
    if not math.isfinite(units) or not math.isfinite(latest_close) or not math.isfinite(avg_daily_turnover) or avg_daily_turnover <= 0:
        return 0.0
    intensity = abs(units * latest_close) / avg_daily_turnover
    return _clamp(math.sqrt(intensity) * multiplier, 0.0, cap)


def _normalize_usage_ratio(value: Optional[float]) -> Optional[float]:
    if value is None or not math.isfinite(value):
        return None
    return value / 100.0 if abs(value) > 1.5 else value


def _broker_estimated_amount_twd(amount: float, shares: float, latest_close: float) -> float:
    fallback = shares * latest_close * 1000.0 if math.isfinite(shares) and math.isfinite(latest_close) else 0.0
    if not math.isfinite(amount) or abs(amount) <= 1e-12:
        return fallback
    nominal_lot_amount = abs(shares * latest_close)
    if nominal_lot_amount > 0:
        ratio = abs(amount) / nominal_lot_amount
        if 0.2 <= ratio <= 5:
            return amount * 1000.0
    return amount


def _score_broker_flow_chip_np(
    chip_np: dict,
    recent_n: int,
    closes: np.ndarray,
    volumes: np.ndarray,
    latest_close: float,
) -> tuple[float, list[str]]:
    shares = _chip_array(chip_np, "broker_net_shares", recent_n)
    amounts = _chip_array(chip_np, "broker_estimated_amount", recent_n)
    if not (np.any(np.abs(shares) > 1e-12) or np.any(np.abs(amounts) > 1e-12)):
        return 0.0, []

    row_amounts = np.array([
        _broker_estimated_amount_twd(float(amount), float(share), latest_close)
        for amount, share in zip(amounts, shares)
    ], dtype=float)
    estimated_amount_5d = float(row_amounts.sum())
    net_shares_5d = float(shares.sum())
    avg_daily_turnover = float(np.mean(volumes * closes)) if len(closes) > 0 else 0.0
    window_turnover = avg_daily_turnover * max(1, recent_n)
    intensity = estimated_amount_5d / window_turnover if window_turnover > 0 else None
    broker_count = _last_nonzero_or_none(_chip_array(chip_np, "broker_count", recent_n))
    concentration = _last_nonzero_or_none(_chip_array(chip_np, "broker_concentration", recent_n))

    consec_buy_days = 0
    for i in range(recent_n - 1, -1, -1):
        if shares[i] > 0:
            consec_buy_days += 1
        else:
            break

    score = 0.0
    if estimated_amount_5d > 0:
        amount_score = _clamp(math.log10(1 + abs(estimated_amount_5d) / 1_000_000) * 1.7, 1, 7)
        intensity_score = (
            _clamp((estimated_amount_5d / 1e8) * 8, 0, 4)
            if intensity is None else _clamp(math.sqrt(abs(intensity)) * 7, 0, 5)
        )
        breadth_score = 1 if broker_count is None else _clamp(math.log2(max(1, broker_count)) * 0.8, 0.5, 3)
        concentration_penalty = 0
        if concentration is not None:
            concentration_penalty = 3 if concentration > 0.85 else 1.5 if concentration > 0.65 else 0
        score = _clamp(amount_score + intensity_score + breadth_score - concentration_penalty, 0, 12)
    elif estimated_amount_5d > -1_000_000:
        score = 0
    else:
        sell_pressure = _clamp(math.log10(1 + abs(estimated_amount_5d) / 1_000_000) * 2.0, 1, 10)
        concentration_penalty = 0
        if concentration is not None:
            concentration_penalty = 2 if concentration > 0.85 else 1 if concentration > 0.65 else 0
        score = -_clamp(sell_pressure + concentration_penalty, 0, 12)

    if consec_buy_days >= 3 and estimated_amount_5d > 0:
        score += 3 if consec_buy_days >= 5 else 1
    score = _round1(_clamp(score, -12, 14))

    direction = "buy" if estimated_amount_5d >= 0 else "sell"
    reasons = [f"broker_flow_5d_{direction}_{_format_abs_twd_amount(estimated_amount_5d)}"]
    if intensity is not None:
        reasons.append(f"turnover_intensity_{abs(intensity * 100):.1f}%")
    if broker_count is not None:
        reasons.append(f"broker_count_{int(round(broker_count))}")
    if concentration is not None:
        reasons.append(f"broker_concentration_{concentration:.2f}")
    return score, reasons


def _broker_flow_source_reason(chip_np: dict, recent_n: int) -> str:
    dates = chip_np.get("dates")
    latest_date = ""
    if dates is not None and len(dates) > 0:
        latest_date = str(dates[-1])
    net_shares = float(_chip_array(chip_np, "broker_net_shares", recent_n).sum())
    return f"broker_flow:finlab.rotc_broker_transactions net={round(net_shares)} source_date={latest_date}"


def _score_credit_lending_pressure_np(
    chip_np: dict,
    recent_n: int,
    closes: np.ndarray,
    volumes: np.ndarray,
    latest_close: float,
) -> tuple[float, list[str]]:
    avg_daily_turnover = float(np.mean(volumes * closes)) if len(closes) > 0 else 0.0
    adjustment = 0.0
    reasons: list[str] = []

    margin = _chip_array(chip_np, "margin_balance", recent_n)
    if np.any(np.abs(margin) > 1e-12):
        delta = float(margin[-1] - margin[0])
        if abs(delta) > 1e-12:
            score = _pressure_units_score(delta, latest_close, avg_daily_turnover, 1.2, 1.5)
            if delta > 0:
                adjustment += score
                if score >= 0.3:
                    reasons.append(f"margin_balance_rising_{round(delta)}")
            else:
                adjustment -= _clamp(score, 0, 1.0)
                if score >= 0.3:
                    reasons.append(f"margin_balance_falling_{round(abs(delta))}")

    margin_usage = _normalize_usage_ratio(_last_nonzero_or_none(_chip_array(chip_np, "margin_usage_ratio", recent_n)))
    if margin_usage is not None:
        if margin_usage > 0.8:
            adjustment -= 2
            reasons.append("margin_usage_crowded_gt_80pct")
        elif margin_usage > 0.6:
            adjustment -= 1
            reasons.append("margin_usage_crowded_gt_60pct")

    short_sell = _chip_array(chip_np, "short_sell", recent_n)
    short_buy = _chip_array(chip_np, "short_buy", recent_n)
    short_repay = _chip_array(chip_np, "short_stock_repayment", recent_n)
    short_pressure: Optional[float] = None
    if np.any(np.abs(short_sell) > 1e-12) or np.any(np.abs(short_buy) > 1e-12) or np.any(np.abs(short_repay) > 1e-12):
        short_pressure = float((short_sell - short_buy - short_repay).sum())
    else:
        short_balance = _chip_array(chip_np, "short_balance", recent_n)
        if np.any(np.abs(short_balance) > 1e-12):
            short_pressure = float(short_balance[-1] - short_balance[0])
    if short_pressure is not None and abs(short_pressure) > 1e-12:
        score = _pressure_units_score(short_pressure, latest_close, avg_daily_turnover, 1.8, 2.0)
        if short_pressure > 0:
            adjustment -= score
            if score >= 0.3:
                reasons.append(f"short_pressure_rising_{round(short_pressure)}")
        else:
            adjustment += _clamp(score, 0, 1.5)
            if score >= 0.3:
                reasons.append(f"short_covering_{round(abs(short_pressure))}")

    short_usage = _normalize_usage_ratio(_last_nonzero_or_none(_chip_array(chip_np, "short_usage_ratio", recent_n)))
    if short_usage is not None:
        if short_usage > 0.75:
            adjustment -= 2
            reasons.append("short_usage_crowded_gt_75pct")
        elif short_usage > 0.5:
            adjustment -= 1
            reasons.append("short_usage_crowded_gt_50pct")

    lending_sell = _chip_array(chip_np, "security_lending_sell", recent_n)
    lending_return = _chip_array(chip_np, "security_lending_sell_return", recent_n)
    if np.any(np.abs(lending_sell) > 1e-12) or np.any(np.abs(lending_return) > 1e-12):
        lending_net = float((lending_sell - lending_return).sum())
        if abs(lending_net) > 1e-12:
            score = _pressure_units_score(lending_net, latest_close, avg_daily_turnover, 2.2, 2.5)
            if lending_net > 0:
                adjustment -= score
                if score >= 0.3:
                    reasons.append(f"lending_sell_pressure_{round(lending_net)}")
            else:
                adjustment += _clamp(score, 0, 1.5)
                if score >= 0.3:
                    reasons.append(f"lending_sell_covering_{round(abs(lending_net))}")

    lending_balance = _chip_array(chip_np, "security_lending_sell_balance", recent_n)
    if np.any(np.abs(lending_balance) > 1e-12):
        delta = float(lending_balance[-1] - lending_balance[0])
        if abs(delta) > 1e-12:
            score = _pressure_units_score(delta, latest_close, avg_daily_turnover, 1.4, 1.5)
            if delta > 0:
                adjustment -= score
                if score >= 0.3:
                    reasons.append(f"lending_sell_balance_rising_{round(delta)}")
            else:
                adjustment += _clamp(score, 0, 1.0)
                if score >= 0.3:
                    reasons.append(f"lending_sell_balance_falling_{round(abs(delta))}")

    return round(_clamp(adjustment, -6, 4), 1), reasons


def _chip_np_from_frame(recent: pl.DataFrame) -> dict:
    n = len(recent)
    out: dict[str, Any] = {
        "n": n,
        "dates": recent.get_column("date").to_numpy().astype("U10") if "date" in recent.columns else np.array([], dtype="U10"),
    }
    for col in (
        "foreign_net", "trust_net", "dealer_net",
        "broker_net_shares", "broker_estimated_amount", "broker_count", "broker_concentration",
        "margin_balance", "short_balance", "margin_usage_ratio",
        "short_buy", "short_sell", "short_stock_repayment", "short_usage_ratio",
        "security_lending_sell", "security_lending_sell_return",
        "security_lending_sell_balance", "security_lending_balance",
    ):
        out[col] = (
            recent.get_column(col).to_numpy().astype(np.float64).copy()
            if col in recent.columns else np.zeros(n, dtype=np.float64)
        )
    return out


def _normalize(value: float, lower: float, upper: float, max_score: float) -> float:
    """Linear map [lower, upper] → [0, max_score], clamped."""
    if upper <= lower:
        return 0.0
    if value <= lower:
        return 0.0
    if value >= upper:
        return max_score
    return (value - lower) / (upper - lower) * max_score


def _percentile(values: list[float], value: float) -> float:
    if len(values) <= 1:
        return 0.5
    below = sum(1 for v in values if v < value)
    equal = sum(1 for v in values if v == value)
    return _clamp((below + equal * 0.5) / len(values), 0.0, 1.0)


def _zscore_component(values: list[float], value: float) -> float:
    if len(values) <= 1:
        return 0.5
    arr = np.asarray(values, dtype=np.float64)
    std = float(arr.std())
    if std < 1e-9:
        return 0.5
    z = (value - float(arr.mean())) / std
    return _clamp((z + 2.0) / 4.0, 0.0, 1.0)


def _calibrate_factor_score(raw: float, values: list[float], max_score: float, sc: ScreenerParams) -> float:
    p = _percentile(values, raw)
    z = _zscore_component(values, raw)
    pw = _clamp(sc.score_calibration_percentile_weight, 0.0, 1.0)
    zw = _clamp(sc.score_calibration_zscore_weight, 0.0, 1.0)
    weight_sum = max(0.001, pw + zw)
    normalized = (p * pw + z * zw) / weight_sum
    return round(min(raw, normalized * max_score), 1)


def apply_screener_score_calibration(candidates: list[Candidate], sc: ScreenerParams) -> list[Candidate]:
    if not sc.score_calibration_enabled or len(candidates) < sc.score_calibration_min_size:
        return candidates

    chip_values = [float(c.chip_score or 0.0) for c in candidates]
    tech_values = [float(c.tech_score or 0.0) for c in candidates]
    momentum_values = [float(c.momentum_score or 0.0) for c in candidates]
    for c in candidates:
        raw_chip = float(c.chip_score or 0.0)
        raw_tech = float(c.tech_score or 0.0)
        raw_momentum = float(c.momentum_score or 0.0)
        chip = _calibrate_factor_score(raw_chip, chip_values, 40.0, sc)
        tech = _calibrate_factor_score(raw_tech, tech_values, 30.0, sc)
        momentum = _calibrate_factor_score(raw_momentum, momentum_values, 20.0, sc)
        delta = (chip - raw_chip) + (tech - raw_tech) + (momentum - raw_momentum)
        c.chip_score = chip
        c.tech_score = tech
        c.momentum_score = momentum
        c.base_score = round(float(c.base_score) + delta, 1)
        if delta < -0.5:
            c.reasons = [*c.reasons[:3], f"cross-section calibration {delta:.1f}"][:4]
    return candidates


def score_multi_factor_np(
    prices_np: dict,                  # dict from get_price_history_np()
    chip_np: Optional[dict],          # dict from get_chip_history_np() or None
    market_return_5d: float,
    sc: ScreenerParams,
) -> tuple[float, float, float, float, list[str]]:
    """
    A1 fast path (Sprint 6a.8, 2026-04-09): Numpy-array version of
    `score_multi_factor`. Same output contract — direct port that replaces
    every pandas access with a numpy array slice / scalar.

    Called by `replay_screener_for_date` for every symbol × day in replay.
    Parity with the DataFrame version is enforced by `test_screener_parity.py`
    indirectly (the DataFrame path is still used by test fixtures).

    Inputs:
      prices_np: {"n": int, "open"/"high"/"low"/"close"/"volume": np.ndarray[float64]}
      chip_np:   canonical chip arrays with foreign/trust/dealer plus optional broker and credit-lending fields.
    """
    reasons: list[str] = []
    n = prices_np["n"]
    if n < 3:
        return 0.0, 0.0, 0.0, 0.0, reasons

    closes = prices_np["close"]
    volumes = prices_np["volume"]
    highs = prices_np["high"]
    lows = prices_np["low"]
    latest_close = float(closes[-1])

    # ── P0-1: Chip score (0-40) ─────────────────────────────────────────────
    chip_score = 0.0
    if chip_np is not None and chip_np["n"] > 0:
        recent_n = min(5, chip_np["n"])
        # tail-5 view
        fn = chip_np["foreign_net"][-recent_n:]
        tn = chip_np["trust_net"][-recent_n:]
        dn = _chip_array(chip_np, "dealer_net", recent_n)
        day_nets = fn + tn + dn  # element-wise
        net_buy_shares = float(day_nets.sum())

        # Consec buy days: scan from the most recent day back (tail end of array),
        # count consecutive positive days until the streak breaks.
        consec_buy_days = 0
        for i in range(recent_n - 1, -1, -1):
            if day_nets[i] > 0:
                consec_buy_days += 1
            else:
                break

        net_buy_amount = net_buy_shares * latest_close
        avg_daily_turnover = float(np.mean(volumes * closes)) if n > 0 else 0.0
        chip_intensity = (
            net_buy_amount / avg_daily_turnover if avg_daily_turnover > 0 else 0
        )

        chip_score = _score_institutional_chip_intensity(chip_intensity)

        if abs(chip_intensity) > 0.03:
            sign = "+" if chip_intensity >= 0 else ""
            reasons.append(f"institutional_turnover_intensity_{sign}{chip_intensity * 100:.1f}%")

        cb_bonus = sc.consec_buy_bonus_tiers
        cb_days = sc.consec_buy_day_thresholds
        if chip_intensity > 0 and consec_buy_days >= cb_days[0]:
            chip_score += cb_bonus[0]
            reasons.append(f"consecutive_buy_days_{consec_buy_days}")
        elif chip_intensity > 0 and consec_buy_days >= cb_days[1]:
            chip_score += cb_bonus[1]

        broker_score, broker_reasons = _score_broker_flow_chip_np(chip_np, recent_n, closes, volumes, latest_close)
        if abs(broker_score) > 1e-12:
            reasons.extend(broker_reasons)
            reasons.append(_broker_flow_source_reason(chip_np, recent_n))
        chip_score += broker_score

        credit_adjustment, credit_reasons = _score_credit_lending_pressure_np(chip_np, recent_n, closes, volumes, latest_close)
        if abs(credit_adjustment) > 1e-12:
            chip_score += credit_adjustment
            reasons.extend(credit_reasons)

    chip_score = _clamp(chip_score, 0, 40)

    # ── P0-2: Technical score (0-30) ────────────────────────────────────────
    tech_score = 0.0
    rsi_value = 50.0

    # RSI 14
    if n >= 15:
        changes = np.diff(closes[-15:])
        gains = changes[changes > 0]
        losses = -changes[changes < 0]
        avg_gain = gains.sum() / 14 if len(gains) > 0 else 0
        avg_loss = losses.sum() / 14 if len(losses) > 0 else 0.001
        rsi = 100 - 100 / (1 + avg_gain / avg_loss)
        rsi_value = rsi
        rsi_score = _score_rsi_trend_quality(rsi)
        tech_score += rsi_score
        if rsi_score >= 6:
            reasons.append(f"RSI {rsi:.0f}")

    # Canonical Worker EMA histogram, including identical warmup and seed.
    macd_histogram = macd_histogram_last(closes)
    if macd_histogram is not None:
        if macd_histogram > 0:
            tech_score += 6
            reasons.append("MACD 多頭")
        elif macd_histogram > -sc.macd_negative_factor * latest_close / 100:
            tech_score += 2

    # MA alignment
    if n >= 5 and latest_close > float(closes[-5:].mean()):
        tech_score += 1
    if n >= 20:
        ma20 = float(closes[-20:].mean())
        if latest_close > ma20:
            tech_score += 3
            reasons.append("站上MA20")

    # ATR14 + NATR + Keltner
    if n >= 14:
        # True range on last 14 bars (index n-14 .. n-1), needs close[i-1]
        tr_start = max(1, n - 14)
        atr_sum = 0.0
        atr_count = 0
        for i in range(tr_start, n):
            hl = highs[i] - lows[i]
            hc = abs(highs[i] - closes[i - 1])
            lc = abs(lows[i] - closes[i - 1])
            tr = hl if hl >= hc and hl >= lc else (hc if hc >= lc else lc)
            atr_sum += tr
            atr_count += 1
        atr14 = atr_sum / atr_count if atr_count > 0 else 0.0
        natr = (atr14 / latest_close) * 100 if latest_close > 0 else 0

        ma20_window = min(20, n)
        ma20 = float(closes[-ma20_window:].mean())
        if atr14 > 0 and latest_close > ma20 + sc.keltner_multiplier * atr14:
            tech_score += 2
            reasons.append("突破肯特納")

        if natr < sc.natr_threshold and latest_close > ma20:
            tech_score += 1

    tech_score = _clamp(tech_score, 0, 30)

    # ── Momentum score (0-20) ──────────────────────────────────────────────
    momentum_score = 0.0

    # 5-day excess return vs market
    if n >= 6:
        base6 = float(closes[-6])
        stock_return_5d = (latest_close - base6) / base6 if base6 > 0 else 0.0
        excess = stock_return_5d - market_return_5d
        lo, hi = sc.excess_return_range
        momentum_score += _normalize(excess, lo, hi, 7)
        if excess > 0.02:
            reasons.append(f"超額+{excess * 100:.1f}%")

    # Volume ratio: recent 3d vs 20d average
    if n >= 5:
        recent3 = float(volumes[-3:].mean())
        avg20 = float(volumes[-20:].mean())
        vol_ratio = recent3 / avg20 if avg20 > 0 else 1
        lo, hi = sc.vol_ratio_range
        momentum_score += _normalize(vol_ratio, lo, hi, 5)
        if vol_ratio > 1.5:
            reasons.append(f"量能{vol_ratio:.1f}倍")

    # P1-3: Price intent factor (FinLab linear factor)
    if n >= 15:
        intent_n = min(20, n - 1)
        start_close = float(closes[-1 - intent_n])
        ret_n = (latest_close - start_close) / start_close if start_close > 0 else 0
        sum_abs_ret = 0.0
        for i in range(n - intent_n, n):
            prev = closes[i - 1]
            if prev > 0:
                sum_abs_ret += abs((closes[i] - prev) / prev)
        price_intent = ret_n / sum_abs_ret if sum_abs_ret > 0 else 0
        if price_intent > 0.5:
            momentum_score += 5
            reasons.append(f"意圖{price_intent * 100:.0f}%")
        elif price_intent > 0.3:
            momentum_score += 3
        elif price_intent > 0.1:
            momentum_score += 1

    # RSI blunting: rsi > 75 with 3+ consecutive up days
    if rsi_value > 75 and n >= 6:
        changes = np.diff(closes[-6:])
        consec = 0
        for d in range(len(changes) - 1, -1, -1):
            if changes[d] > 0:
                consec += 1
            else:
                break
        if consec >= 3:
            momentum_score += 3
            reasons.append(f"RSI鈍化{consec}天")

    momentum_score = _clamp(momentum_score, 0, 20)

    base_score = chip_score + tech_score + momentum_score
    return base_score, chip_score, tech_score, momentum_score, reasons


def score_multi_factor(
    prices: pl.DataFrame,        # trailing bars for one symbol, sorted by date ascending
    chip_history: pl.DataFrame,  # trailing chip rows for same symbol (or empty)
    market_return_5d: float,
    sc: ScreenerParams,
) -> tuple[float, float, float, float, list[str]]:
    """
    Direct port of marketScreener.ts scoreMultiFactor().

    Returns (base_score, chip_score, tech_score, momentum_score, reasons).

    Inputs:
      prices: Polars DataFrame with columns date/open/high/low/close/volume.
              Must have at least 3 rows; 20+ rows recommended for full scoring.
      chip_history: Polars DataFrame with canonical chip columns (last 5 days).
                    Pass empty DataFrame if no chip data.
      market_return_5d: 5-day return of market benchmark (0050 ETF close).
      sc: ScreenerParams instance.
    """
    reasons: list[str] = []
    n = len(prices)
    if n < 3:
        return 0.0, 0.0, 0.0, 0.0, reasons

    closes = prices.get_column("close").to_numpy().astype(np.float64)
    volumes = prices.get_column("volume").to_numpy().astype(np.float64)
    latest_close = float(closes[-1])

    # ── P0-1: Chip score (0-40) ─────────────────────────────────────────────
    chip_score = 0.0
    if not chip_history.is_empty():
        # Last 5 days of chip data
        recent = chip_history.tail(5).sort("date")
        inst_rows = [
            row
            for i in range(len(recent))
            for row in (recent.row(i, named=True),)
            if row.get("foreign_net") is not None
            or row.get("trust_net") is not None
            or row.get("dealer_net") is not None
        ]
        if inst_rows:
            net_buy_shares = 0
            consec_buy_days = 0
            counting_consec = True
            for i in range(len(inst_rows) - 1, -1, -1):
                row = inst_rows[i]
                day_net = (row.get("foreign_net") or 0) + (row.get("trust_net") or 0) + (row.get("dealer_net") or 0)
                net_buy_shares += day_net
                if counting_consec:
                    if day_net > 0:
                        consec_buy_days += 1
                    else:
                        counting_consec = False

            net_buy_amount = net_buy_shares * latest_close
            avg_daily_turnover = float(np.mean(volumes * closes)) if n > 0 else 0.0
            chip_intensity = (
                net_buy_amount / avg_daily_turnover if avg_daily_turnover > 0 else 0
            )

            chip_score = _score_institutional_chip_intensity(chip_intensity)

            if abs(chip_intensity) > 0.03:
                sign = "+" if chip_intensity >= 0 else ""
                reasons.append(f"institutional_turnover_intensity_{sign}{chip_intensity * 100:.1f}%")

            cb_bonus = sc.consec_buy_bonus_tiers
            cb_days = sc.consec_buy_day_thresholds
            if chip_intensity > 0 and consec_buy_days >= cb_days[0]:
                chip_score += cb_bonus[0]
                reasons.append(f"consecutive_buy_days_{consec_buy_days}")
            elif chip_intensity > 0 and consec_buy_days >= cb_days[1]:
                chip_score += cb_bonus[1]
        else:
            reasons.append("missing_institutional_chip")

        chip_np_like = _chip_np_from_frame(recent)
        recent_n = min(5, chip_np_like["n"])
        broker_score, broker_reasons = _score_broker_flow_chip_np(chip_np_like, recent_n, closes, volumes, latest_close)
        if abs(broker_score) > 1e-12:
            reasons.extend(broker_reasons)
            reasons.append(_broker_flow_source_reason(chip_np_like, recent_n))
        chip_score += broker_score

        credit_adjustment, credit_reasons = _score_credit_lending_pressure_np(chip_np_like, recent_n, closes, volumes, latest_close)
        if abs(credit_adjustment) > 1e-12:
            chip_score += credit_adjustment
            reasons.extend(credit_reasons)

    chip_score = _clamp(chip_score, 0, 40)

    # ── P0-2: Technical score (0-30) ────────────────────────────────────────
    tech_score = 0.0
    rsi_value = 50.0

    # RSI 14
    if n >= 15:
        changes = np.diff(closes[-15:])
        gains = changes[changes > 0]
        losses = -changes[changes < 0]
        avg_gain = gains.sum() / 14 if len(gains) > 0 else 0
        avg_loss = losses.sum() / 14 if len(losses) > 0 else 0.001
        rsi = 100 - 100 / (1 + avg_gain / avg_loss)
        rsi_value = rsi
        rsi_score = _score_rsi_trend_quality(rsi)
        tech_score += rsi_score
        if rsi_score >= 6:
            reasons.append(f"RSI {rsi:.0f}")

    # Canonical Worker EMA histogram, including identical warmup and seed.
    macd_histogram = macd_histogram_last(closes)
    if macd_histogram is not None:
        if macd_histogram > 0:
            tech_score += 6
            reasons.append("MACD 多頭")
        elif macd_histogram > -sc.macd_negative_factor * latest_close / 100:
            tech_score += 2

    # MA alignment
    if n >= 5 and latest_close > closes[-5:].mean():
        tech_score += 1
    if n >= 20:
        ma20 = closes[-20:].mean()
        if latest_close > ma20:
            tech_score += 3
            reasons.append("站上MA20")

    # ATR14 + NATR + Keltner
    if n >= 14:
        highs = prices.get_column("high").to_numpy().astype(np.float64)
        lows = prices.get_column("low").to_numpy().astype(np.float64)
        trs = []
        for i in range(max(1, n - 14), n):
            tr = max(
                highs[i] - lows[i],
                abs(highs[i] - closes[i - 1]),
                abs(lows[i] - closes[i - 1]),
            )
            trs.append(tr)
        atr14 = float(np.mean(trs)) if trs else 0.0
        natr = (atr14 / latest_close) * 100 if latest_close > 0 else 0

        ma20_window = min(20, n)
        ma20 = closes[-ma20_window:].mean()
        if atr14 > 0 and latest_close > ma20 + sc.keltner_multiplier * atr14:
            tech_score += 2
            reasons.append("突破肯特納")

        if natr < sc.natr_threshold and latest_close > ma20:
            tech_score += 1

    tech_score = _clamp(tech_score, 0, 30)

    # ── Momentum score (0-20) ──────────────────────────────────────────────
    momentum_score = 0.0

    # 5-day excess return vs market
    if n >= 6:
        stock_return_5d = (closes[-1] - closes[-6]) / closes[-6]
        excess = stock_return_5d - market_return_5d
        lo, hi = sc.excess_return_range
        momentum_score += _normalize(excess, lo, hi, 7)
        if excess > 0.02:
            reasons.append(f"超額+{excess * 100:.1f}%")

    # Volume ratio: recent 3d vs 20d average
    if n >= 5:
        recent3 = volumes[-3:].mean()
        avg20 = volumes[-20:].mean()
        vol_ratio = recent3 / avg20 if avg20 > 0 else 1
        lo, hi = sc.vol_ratio_range
        momentum_score += _normalize(vol_ratio, lo, hi, 5)
        if vol_ratio > 1.5:
            reasons.append(f"量能{vol_ratio:.1f}倍")

    # P1-3: Price intent factor (FinLab linear factor)
    if n >= 15:
        intent_n = min(20, n - 1)
        start_close = closes[-1 - intent_n]
        ret_n = (closes[-1] - start_close) / start_close if start_close > 0 else 0
        sum_abs_ret = 0.0
        for i in range(n - intent_n, n):
            if closes[i - 1] > 0:
                sum_abs_ret += abs((closes[i] - closes[i - 1]) / closes[i - 1])
        price_intent = ret_n / sum_abs_ret if sum_abs_ret > 0 else 0
        if price_intent > 0.5:
            momentum_score += 5
            reasons.append(f"意圖{price_intent * 100:.0f}%")
        elif price_intent > 0.3:
            momentum_score += 3
        elif price_intent > 0.1:
            momentum_score += 1

    # RSI blunting: rsi > 75 with 3+ consecutive up days
    if rsi_value > 75 and n >= 6:
        changes = np.diff(closes[-6:])
        consec = 0
        for d in range(len(changes) - 1, -1, -1):
            if changes[d] > 0:
                consec += 1
            else:
                break
        if consec >= 3:
            momentum_score += 3
            reasons.append(f"RSI鈍化{consec}天")

    momentum_score = _clamp(momentum_score, 0, 20)

    base_score = chip_score + tech_score + momentum_score
    return base_score, chip_score, tech_score, momentum_score, reasons


# ─────────────────────────────────────────────────────────────────────────────
# Market benchmark (5d return of 0050 ETF)
# ─────────────────────────────────────────────────────────────────────────────

def _calc_market_return_5d(dataset: BacktestDataset, date: str) -> float:
    """
    5-day return of 0050 ETF (Yuanta Taiwan 50) as market benchmark.
    Falls back to dataset-wide median return if 0050 not available.
    """
    try:
        hist = dataset.get_price_history("0050", date, 6)
        if len(hist) >= 6:
            close_arr = hist.get_column("close").to_numpy()
            latest = float(close_arr[-1])
            old = float(close_arr[0])
            if old > 0:
                return (latest - old) / old
    except Exception:
        pass

    # Fallback: cross-section median return from 5 trading days ago to date
    all_today = dataset.prices.filter(pl.col("date") == date)
    if all_today.is_empty():
        return 0.0
    if date not in dataset.trading_days:
        return 0.0
    idx = dataset.trading_days.index(date)
    if idx < 5:
        return 0.0
    old_date = dataset.trading_days[idx - 5]
    all_old = dataset.prices.filter(pl.col("date") == old_date)
    if all_old.is_empty():
        return 0.0
    # Join on symbol to get common symbols, compute returns
    joined = all_today.select(["symbol", pl.col("close").alias("close_today")]).join(
        all_old.select(["symbol", pl.col("close").alias("close_old")]),
        on="symbol",
        how="inner",
    )
    if joined.is_empty():
        return 0.0
    rets = ((joined.get_column("close_today") - joined.get_column("close_old"))
            / joined.get_column("close_old")).to_numpy()
    rets = rets[np.isfinite(rets)]
    return float(np.median(rets)) if len(rets) > 0 else 0.0


# ─────────────────────────────────────────────────────────────────────────────
# Daily screener replay entrypoint
# ─────────────────────────────────────────────────────────────────────────────

def replay_screener_for_date(
    dataset: BacktestDataset,
    date: str,
    screener: ScreenerParams,
    ranking: RankingParams,
    lookback_days: int = 22,
    alpha_policy: dict | None = None,
    regime_label: str | None = None,
    regime_surface: dict | None = None,
) -> list[Candidate]:
    """
    Replay the Worker bottom-up screener for one decision date T.
    Produces candidate list where `has_buy_signal = 1` rows are the top-K
    selected via Hybrid Ranking (Architecture C) and feed into the entry
    simulator on T+1.

    Pipeline (mirrors marketScreener.ts runBottomUpScreener):
      1. Point-in-time universe from dataset.get_universe_at(date)
      2. Hard filter: price/volume/turnover bounds
      3. score_multi_factor per survivor (reads 22-day trailing window)
      4. Same-industry cap (max_per_industry)
      5. Top-N truncation (max_candidates)
      6. Hybrid Ranking: compute combined_score, promote top_k to has_buy_signal=1
         (Mode A: ml_confidence=0.5 placeholder, signal_tier=0.35 HOLD-eq)

    Returns list of Candidate, sorted by combined_score descending.
    """
    # Determinism fix (2026-04-09 Sprint 6a.8 regression test): `get_universe_at`
    # returns a set[str] whose iteration order is hash-randomized across Python
    # processes (PYTHONHASHSEED). That non-determinism propagates through
    # `scored.sort(...)` tie-breaks → industry-cap order → top-K selection,
    # causing the SAME params to produce different Optuna metrics across
    # container restarts (observed: sharpe drift 1.86 ↔ 1.70 on identical
    # best_params #98). Sort once here to pin iteration order → fully
    # reproducible replays across sessions.
    universe_symbols = sorted(dataset.get_universe_at(date))
    if not universe_symbols:
        return []

    market_return_5d = _calc_market_return_5d(dataset, date)
    scored: list[Candidate] = []
    alpha_payload_by_symbol: dict[str, dict] = {}

    # Preload stocks sector lookup
    sector_map = dict(zip(
        dataset.stocks.get_column("symbol").to_list(),
        dataset.stocks.get_column("sector").fill_null("其他").to_list(),
    ))

    for symbol in universe_symbols:
        # A1 fast path (Sprint 6a.8, 2026-04-09):
        # Use numpy cache lookups + numpy-native scorer for the inner loop.
        # Falls back to DataFrame path on cache miss (should not happen in
        # normal load_from_d1 flow, only in unit tests with manual dataset).
        pnp = dataset.get_price_history_np(symbol, date, lookback_days)
        if pnp is None or pnp["n"] < 3:
            continue

        closes = pnp["close"]
        volumes = pnp["volume"]
        latest_close = float(closes[-1])
        latest_volume = float(volumes[-1])

        # Hard filters
        if latest_close < screener.min_price or latest_close > screener.max_price:
            continue
        if latest_volume == 0:
            continue
        median_daily_traded_value = _median_daily_traded_value(closes, volumes)
        if median_daily_traded_value is None or median_daily_traded_value < screener.min_daily_turnover:
            continue

        # Chip history (last 5 days, as per TS logic)
        cnp = dataset.get_chip_history_np(symbol, date, lookback_days=5)

        base, chip_s, tech_s, mom_s, reasons = score_multi_factor_np(
            pnp, cnp, market_return_5d, screener
        )
        if alpha_policy:
            # The replay is raw-price only (see _load_prices): it holds no adjusted close. The alpha
            # framework reads adj_close alone, so the replay hands it its own single raw series.
            # Without it every candidate is graded adj_close_missing (extreme, skip, no momentum).
            alpha_payload_by_symbol[symbol] = {
                "adj_close_basis": "backtest_raw_close",
                "prices": [
                    {
                        "date": str(day)[:10],
                        "close": float(close),
                        "adj_close": float(close),
                        "high": float(high),
                        "low": float(low),
                        "volume": float(volume),
                    }
                    for day, close, high, low, volume in zip(
                        pnp["dates"],
                        pnp["close"],
                        pnp["high"],
                        pnp["low"],
                        pnp["volume"],
                    )
                ],
            }

        scored.append(Candidate(
            symbol=symbol,
            date=date,
            close=latest_close,
            industry=sector_map.get(symbol, "其他"),
            base_score=base,
            chip_score=chip_s,
            tech_score=tech_s,
            momentum_score=mom_s,
            combined_score=0.0,  # filled below
            reasons=reasons[:3],
        ))

    if not scored:
        return []

    apply_screener_score_calibration(scored, screener)

    # Sort by base_score before industry cap
    scored.sort(key=lambda c: c.base_score, reverse=True)

    # Step 5a+5b: industry cap
    industry_count: dict[str, int] = {}
    after_industry: list[Candidate] = []
    for c in scored:
        cnt = industry_count.get(c.industry, 0)
        if cnt >= screener.max_per_industry:
            continue
        industry_count[c.industry] = cnt + 1
        after_industry.append(c)

    # Step 5d: top-N truncation
    final_candidates = after_industry[: screener.max_candidates]

    # Hybrid Ranking (Architecture C): compute combined_score + promote top_k
    # Mode A placeholder: ml_confidence = 0.5, signal_tier = 0.35 (HOLD-equiv)
    ML_CONF_PLACEHOLDER = 0.5
    SIGNAL_TIER_PLACEHOLDER = 0.35

    for c in final_candidates:
        screener_norm = min(
            1.0, (c.chip_score + c.tech_score) / ranking.screener_denominator
        )
        c.combined_score = (
            ranking.alpha * screener_norm
            + ranking.beta * ML_CONF_PLACEHOLDER
            + ranking.gamma * SIGNAL_TIER_PLACEHOLDER
        )

    final_candidates.sort(key=lambda c: c.combined_score, reverse=True)

    # Promote top_k to has_buy_signal = 1
    if ranking.enabled:
        if alpha_policy:
            from services.alpha_framework import normalize_alpha_policy

            policy = normalize_alpha_policy(alpha_policy)
            final_candidates = apply_alpha_framework_to_candidates(
                final_candidates,
                alpha_policy=policy,
                regime_label=regime_label,
                regime_surface=regime_surface,
                payload_by_symbol=alpha_payload_by_symbol,
                slate_size=max(ranking.top_k, int(policy["allocation"]["slate_size"])),
                buy_signal_count=ranking.top_k,
            )
        else:
            for c in final_candidates[: ranking.top_k]:
                c.has_buy_signal = 1

    return final_candidates


# ═══════════════════════════════════════════════════════════════════════════════
# B1 Diagnostic (2026-04-20 — regression: 0 candidates in Mode A replay)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Screener funnel counters + dataset-level cache sanity, for locating the stage
# where replay_screener_for_date drops symbols to 0. Used by /backtest/diagnose.
# See memory/project_session_2026_04_20_evening.md for the regression story.

def diagnose_replay_for_date(
    dataset: "BacktestDataset",
    date: str,
    screener: ScreenerParams,
    ranking: RankingParams,
    lookback_days: int = 22,
    max_dropped_samples: int = 10,
) -> dict:
    """
    Instrumented clone of `replay_screener_for_date` that returns stage-by-stage
    counts + sample dropped symbols (with the reason each was dropped) instead
    of the candidate list. Read-only — does NOT mutate dataset or write D1.

    Returns shape (all counts are ints; *_samples are lists of str symbols):

        {
          "date": "YYYY-MM-DD",
          "dataset_sanity": {
            "trading_days_count": int,
            "price_np_size": int, "chip_np_size": int,
            "price_np_key_type": "str"|"tuple"|"other",
            "price_np_sample_keys": [...up to 5 raw key reprs],
            "price_cache_df_key_type": "str"|"tuple"|"other",
            "universe_size_at_date": int,
            "universe_sample_5": [...],
            "lookup_2330_as_str":   True if "2330" is a key in _price_np,
            "lookup_2330_as_tuple": True if ("2330",) is a key,
            "get_price_history_np_2330": dict|None summary,
          },
          "funnel": {
            "S0_universe": int,
            "S1_pnp_none": int, "S1_pnp_short": int, "S1_pnp_ok": int,
            "S2_price_low_fail": int, "S2_price_high_fail": int,
            "S2_volume_zero_fail": int,
            "S2_liquidity_capacity_fail": int,
            "S2_avg_vol_fail": 0, "S2_turnover_fail": 0,
            "S2_hard_filter_pass": int,
            "S3_scored": int,
            "S4_after_industry_cap": int,
            "S5_final_candidates": int,
            "S6_has_buy_signal": int,
          },
          "dropped_samples": {
            "pnp_none": [...], "pnp_short": [...],
            "price_low": [...], "price_high": [...], "volume_zero": [...],
            "avg_vol_low": [...], "turnover_low": [...],
          },
          "passed_samples": [{"symbol","close","base","chip","tech","mom"}, ...]
        }
    """
    from dataclasses import asdict as _asdict  # local import to keep top clean

    # ── Stage 0: universe ────────────────────────────────────────────────────
    universe_symbols = sorted(dataset.get_universe_at(date))
    funnel: dict[str, int] = {"S0_universe": len(universe_symbols)}
    dropped: dict[str, list[str]] = {
        "pnp_none": [], "pnp_short": [],
        "price_low": [], "price_high": [],
        "volume_zero": [], "avg_vol_low": [], "turnover_low": [],
    }

    def _push(bucket: str, sym: str) -> None:
        if len(dropped[bucket]) < max_dropped_samples:
            dropped[bucket].append(sym)

    # ── Dataset-level sanity (A1 cache keys — suspected tuple vs str bug) ────
    sample_sym = "2330"
    price_np_keys = list(dataset._price_np.keys())
    price_df_keys = list(dataset._price_cache.keys())

    def _key_type(keys: list) -> str:
        if not keys:
            return "empty"
        k0 = keys[0]
        if isinstance(k0, tuple):
            return "tuple"
        if isinstance(k0, str):
            return "str"
        return f"other:{type(k0).__name__}"

    pnp_2330 = dataset.get_price_history_np(sample_sym, date, lookback_days)
    sanity = {
        "trading_days_count": len(dataset.trading_days),
        "price_np_size": len(price_np_keys),
        "chip_np_size": len(dataset._chip_np),
        "price_np_key_type": _key_type(price_np_keys),
        "price_np_sample_keys": [repr(k) for k in price_np_keys[:5]],
        "price_cache_df_key_type": _key_type(price_df_keys),
        "universe_size_at_date": len(universe_symbols),
        "universe_sample_5": universe_symbols[:5],
        "lookup_2330_as_str":   (sample_sym in dataset._price_np),
        "lookup_2330_as_tuple": ((sample_sym,) in dataset._price_np),
        "get_price_history_np_2330": (
            {"n": pnp_2330["n"],
             "first_date": str(pnp_2330["dates"][0]),
             "last_date":  str(pnp_2330["dates"][-1])}
            if pnp_2330 is not None else None
        ),
    }

    if not universe_symbols:
        funnel.update({
            "S1_pnp_none": 0, "S1_pnp_short": 0, "S1_pnp_ok": 0,
            "S2_price_low_fail": 0, "S2_price_high_fail": 0,
            "S2_volume_zero_fail": 0, "S2_liquidity_capacity_fail": 0,
            "S2_avg_vol_fail": 0, "S2_turnover_fail": 0,
            "S2_hard_filter_pass": 0,
            "S3_scored": 0, "S4_after_industry_cap": 0,
            "S5_final_candidates": 0, "S6_has_buy_signal": 0,
        })
        return {"date": date, "dataset_sanity": sanity,
                "funnel": funnel, "dropped_samples": dropped,
                "passed_samples": []}

    market_return_5d = _calc_market_return_5d(dataset, date)

    # Sector lookup (same as replay_screener_for_date)
    sector_map = dict(zip(
        dataset.stocks.get_column("symbol").to_list(),
        dataset.stocks.get_column("sector").fill_null("其他").to_list(),
    ))

    # ── Stage 1-3: per-symbol filter + scoring ───────────────────────────────
    pnp_none = pnp_short = pnp_ok = 0
    price_low_fail = price_high_fail = 0
    volume_zero_fail = liquidity_capacity_fail = 0

    scored: list[Candidate] = []
    passed_samples: list[dict] = []

    for symbol in universe_symbols:
        pnp = dataset.get_price_history_np(symbol, date, lookback_days)
        if pnp is None:
            pnp_none += 1
            _push("pnp_none", symbol)
            continue
        if pnp["n"] < 3:
            pnp_short += 1
            _push("pnp_short", symbol)
            continue
        pnp_ok += 1

        closes = pnp["close"]
        volumes = pnp["volume"]
        latest_close = float(closes[-1])
        latest_volume = float(volumes[-1])

        if latest_close < screener.min_price:
            price_low_fail += 1
            _push("price_low", symbol)
            continue
        if latest_close > screener.max_price:
            price_high_fail += 1
            _push("price_high", symbol)
            continue
        if latest_volume == 0:
            volume_zero_fail += 1
            _push("volume_zero", symbol)
            continue

        median_daily_traded_value = _median_daily_traded_value(closes, volumes)
        if median_daily_traded_value is None or median_daily_traded_value < screener.min_daily_turnover:
            liquidity_capacity_fail += 1
            _push("median_daily_traded_value_low", symbol)
            continue

        cnp = dataset.get_chip_history_np(symbol, date, lookback_days=5)
        base, chip_s, tech_s, mom_s, reasons = score_multi_factor_np(
            pnp, cnp, market_return_5d, screener
        )
        scored.append(Candidate(
            symbol=symbol, date=date, close=latest_close,
            industry=sector_map.get(symbol, "其他"),
            base_score=base, chip_score=chip_s, tech_score=tech_s,
            momentum_score=mom_s, combined_score=0.0, reasons=reasons[:3],
        ))
        if len(passed_samples) < max_dropped_samples:
            passed_samples.append({
                "symbol": symbol, "close": round(latest_close, 2),
                "base": round(base, 2), "chip": round(chip_s, 2),
                "tech": round(tech_s, 2), "mom": round(mom_s, 2),
            })

    apply_screener_score_calibration(scored, screener)

    # ── Stage 4-6: ranking pipeline (mirrors replay_screener_for_date) ───────
    scored.sort(key=lambda c: c.base_score, reverse=True)
    industry_count: dict[str, int] = {}
    after_industry: list[Candidate] = []
    for c in scored:
        cnt = industry_count.get(c.industry, 0)
        if cnt >= screener.max_per_industry:
            continue
        industry_count[c.industry] = cnt + 1
        after_industry.append(c)

    final_candidates = after_industry[: screener.max_candidates]
    for c in final_candidates:
        screener_norm = min(
            1.0, (c.chip_score + c.tech_score) / ranking.screener_denominator
        )
        c.combined_score = (
            ranking.alpha * screener_norm
            + ranking.beta * 0.5      # ML_CONF_PLACEHOLDER
            + ranking.gamma * 0.35    # SIGNAL_TIER_PLACEHOLDER
        )
    final_candidates.sort(key=lambda c: c.combined_score, reverse=True)
    promoted = 0
    if ranking.enabled:
        for c in final_candidates[: ranking.top_k]:
            c.has_buy_signal = 1
            promoted += 1

    funnel.update({
        "S1_pnp_none": pnp_none,
        "S1_pnp_short": pnp_short,
        "S1_pnp_ok": pnp_ok,
        "S2_price_low_fail": price_low_fail,
        "S2_price_high_fail": price_high_fail,
        "S2_volume_zero_fail": volume_zero_fail,
        "S2_liquidity_capacity_fail": liquidity_capacity_fail,
        "S2_avg_vol_fail": 0,
        "S2_turnover_fail": 0,
        "S2_hard_filter_pass": len(scored),
        "S3_scored": len(scored),
        "S4_after_industry_cap": len(after_industry),
        "S5_final_candidates": len(final_candidates),
        "S6_has_buy_signal": promoted,
    })

    return {
        "date": date,
        "dataset_sanity": sanity,
        "funnel": funnel,
        "dropped_samples": dropped,
        "passed_samples": passed_samples,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Entry Simulator (Phase 6a.2)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Port of paper.ts setupMorningPendingBuys + executeLimitFillsIntraday.
#
# Fill semantics (Mode A):
#   - Decision date T (close) → candidates produced by replay_screener_for_date
#   - T+1 open: attempt limit fill at adjusted_entry price
#   - Fill succeeds iff T+1 low <= adjusted_entry (price reached the limit)
#   - Fill price = adjusted_entry + 1 tick slippage
#   - If no fill, candidate expires ROD (same-day cancel)
#
# Gap-aware proxy (Sprint 3 P0-2):
#   Paper.ts uses TAIFEX night-session changePct. We don't have historical night
#   session data, so Mode A uses 0050 ETF open-vs-prev-close as proxy.
#     gap_pct = (open_T+1 - close_T) / close_T  for 0050
#   This captures the same "overnight market expectation" signal.
#
# Position sizing (Sprint 3 P0-1):
#   - Kelly path: calc_kelly_pct + portfolio cap
#   - Risk-parity fallback: risk_pct / stop_pct formula
#
# Mode A deviations from paper.ts (documented):
#   - No TAIFEX night session (0050 gap proxy instead)
#   - No DebateVerdict (treat all as 'APPROVE', i.e. no downgrade path)
#   - No sector concentration check via D1 (use Candidate.industry + sector_count)
#   - No daily buy limit accumulator across runs (reset per backtest day)
#   - ml_stop_loss / ml_target1 synthesized from ATR * params.sltp.{slMultBase, tpMultBase}
#     (since Mode A has no ML predictions) — Kelly b = tpBase / slBase effectively

@dataclass
class PositionSizeParams:
    """Subset of trading:config.position for sizing.

    max_pct_of_portfolio has a single owner, trading:risk_config.position.maxSingleNamePct,
    carried by the positionRiskDistribution contract (K16a). It has no default.
    """
    risk_pct_per_trade: float = 0.015
    max_pct_of_portfolio: Optional[float] = None
    max_pct_of_cash: float = 0.30
    min_cash_to_trade: float = 10_000
    min_stop_pct: float = 0.03
    min_position_value: float = 30_000
    max_positions: int = 5
    daily_buy_limit: float = 800_000
    # Kelly sub-config
    kelly_enabled: bool = False
    kelly_half: bool = True
    kelly_conf_clip_lo: float = 0.50
    kelly_conf_clip_hi: float = 0.75
    kelly_max_pct: float = 0.15
    # Gap-aware (P0-2)
    gap_aware_min_holiday_days: int = 3
    gap_aware_trigger_pct: float = 0.01
    gap_aware_skip_pct: float = 0.05
    gap_aware_cap_pct: float = 0.05

    @classmethod
    def from_trading_config(cls, tc: dict) -> "PositionSizeParams":
        p = tc.get("position", {})
        k = p.get("kelly", {})
        formal = FormalPositionRiskParams.from_config(position_risk_contract(tc))
        if formal is None:
            raise PositionRiskContractMissing(
                'backtest_position_risk_contract_missing: inject trading:risk_config via '
                'services.position_risk_owner before replay')
        return cls(
            risk_pct_per_trade=p.get("riskPctPerTrade", 0.015),
            max_pct_of_portfolio=formal.max_single_name_pct,
            max_pct_of_cash=p.get("maxPctOfCash", 0.30),
            min_cash_to_trade=p.get("minCashToTrade", 10_000),
            min_stop_pct=p.get("minStopPct", 0.03),
            min_position_value=p.get("minPositionValue", 30_000),
            max_positions=p.get("maxPositions", 5),
            daily_buy_limit=p.get("dailyBuyLimit", 800_000),
            kelly_enabled=k.get("enabled", False),
            kelly_half=k.get("halfKelly", True),
            kelly_conf_clip_lo=k.get("confClipLo", 0.50),
            kelly_conf_clip_hi=k.get("confClipHi", 0.75),
            kelly_max_pct=k.get("maxKellyPct", 0.15),
        )


class PositionRiskContractMissing(RuntimeError):
    """Replay needs the trading:risk_config position contract; there is no fallback cap."""


def position_risk_contract(params: Optional[dict]) -> Optional[dict]:
    params = params or {}
    return params.get('positionRiskDistribution') or params.get('position_risk_distribution')


def _whole_number(value) -> int:
    """A KV count is a whole number; anything else (20.5, '20', True) is 0 and fails validation, as in the Worker."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0
    return int(value) if float(value).is_integer() else 0


@dataclass(frozen=True)
class FormalPositionRiskParams:
    max_per_sector: int
    max_single_name_pct: float
    correlation_threshold: float
    correlation_window: int
    min_correlation_overlap: int

    @classmethod
    def from_config(cls, raw: Optional[dict]) -> Optional[FormalPositionRiskParams]:
        if not isinstance(raw, dict):
            return None
        result = cls(
            max_per_sector=int(raw.get('maxPerSector') or raw.get('max_per_sector') or 0),
            max_single_name_pct=float(raw.get('maxSingleNamePct') or raw.get('max_single_name_pct') or 0),
            correlation_threshold=float(raw.get('correlationThreshold') or raw.get('correlation_threshold') or 0),
            correlation_window=int(raw.get('correlationWindow') or raw.get('correlation_window') or 0),
            min_correlation_overlap=_whole_number(raw.get('minCorrelationOverlap', raw.get('min_correlation_overlap'))),
        )
        result.validate()
        return result

    def validate(self) -> None:
        if self.max_per_sector < 1:
            raise ValueError('position_risk_max_per_sector_invalid')
        if not 0 < self.max_single_name_pct <= 1:
            raise ValueError('position_risk_max_single_name_pct_invalid')
        if not -1 <= self.correlation_threshold <= 1:
            raise ValueError('position_risk_correlation_threshold_invalid')
        if not 10 <= self.correlation_window <= 252:
            raise ValueError('position_risk_correlation_window_invalid')
        if not 3 <= self.min_correlation_overlap <= self.correlation_window:
            raise ValueError('position_risk_min_correlation_overlap_invalid')


@dataclass
class SLTPParams:
    """Subset of trading:config.sltp for synthetic stop/target generation."""
    sl_mult_base: float = 1.6806
    tp_mult_base: float = 2.9632
    vol_threshold_low: float = 0.015
    vol_threshold_high: float = 0.03

    @classmethod
    def from_trading_config(cls, tc: dict, regime_label: Optional[str] = None) -> "SLTPParams":
        """Build from trading:config dict.

        #28b T2.4 (2026-04-21): if regime_label provided AND
        tc["sltp_per_regime"][canonical_label] overlay exists, overlay
        wins over flat sltp fields (matches worker resolveSltpForRegime
        pattern). Backward-compat: regime_label=None or missing overlay
        → uses flat sltp only.
        """
        s = dict(tc.get("sltp", {}))
        if regime_label:
            canonical = _canonical_regime_label(regime_label)
            if canonical:
                overlay = ((tc.get("sltp_per_regime") or {}).get(canonical) or {})
                s = {**s, **overlay}  # shallow merge
        return cls(
            sl_mult_base=s.get("slMultBase", 1.6806),
            tp_mult_base=s.get("tpMultBase", 2.9632),
            vol_threshold_low=s.get("volThresholdLow", 0.015),
            vol_threshold_high=s.get("volThresholdHigh", 0.03),
        )


# #28b T2.4: regime label normalization (mirrors worker _normalizeRegimeLabel)
def _canonical_regime_label(label: str) -> Optional[str]:
    """Normalize 'bull', 'bull_market', 'BULL' → 'bull_market'. Returns None on unknown."""
    if not label:
        return None
    lower = str(label).lower().strip()
    if lower.startswith("bull"):     return "bull_market"
    if lower.startswith("bear"):     return "bear_market"
    if lower.startswith("volatile"): return "volatile"
    if lower.startswith("sideway"):  return "sideways"
    return None


@dataclass
class FeeParams:
    """Taiwan stock fee structure (trading:config.fees)."""
    commission: float = 0.001425
    tax: float = 0.003
    min_commission: float = 20

    @classmethod
    def from_trading_config(cls, tc: dict) -> "FeeParams":
        f = tc.get("fees", {})
        return cls(
            commission=f.get("commission", 0.001425),
            tax=f.get("tax", 0.003),
            min_commission=f.get("minCommission", 20),
        )


@dataclass
class PendingSettlement:
    """T+2 settlement record — buy locks cash, sell releases cash after T+2."""
    trade_date: str
    settlement_date: str
    side: str       # 'buy' | 'sell'
    amount: float   # positive value
    symbol: str


@dataclass
class AccountState:
    """Mutable portfolio state tracked across backtest days."""
    cash: float
    initial_capital: float
    positions: dict[str, "OpenPosition"] = field(default_factory=dict)
    daily_buy_total: float = 0.0
    daily_buy_date: str = ""   # date that daily_buy_total was last reset
    pending_settlements: list[PendingSettlement] = field(default_factory=list)
    corporate_receivables: dict[str, dict] = field(default_factory=dict)
    corporate_sessions: dict[str, str] = field(default_factory=dict)
    corporate_rounding_assumptions: list[dict] = field(default_factory=list)
    corporate_subscription_assumptions: list[dict] = field(default_factory=list)

    @property
    def settlement_adjusted_cash(self) -> float:
        """Economic cash including unsettled T+2 receivables and payables."""
        pending_buy = sum(s.amount for s in self.pending_settlements if s.side == "buy")
        pending_sell = sum(s.amount for s in self.pending_settlements if s.side == "sell")
        return self.cash - pending_buy + pending_sell

    @property
    def total_portfolio(self) -> float:
        """cash + position market value. For sizing we use `cash + sum(cost)`
        as a conservative proxy (paper.ts does same). Uses entry_price as the
        'cost basis' since OpenPosition tracks entry_price (post-slippage fill)."""
        pos_value = sum(p.shares * p.cost_basis for p in self.positions.values())
        # Sizing's conservative cost proxy includes non-spendable rights.
        rights = sum(r['cash_due'] + (r['whole_shares_due'] * r['share_cost_basis'] if r['kind'] != 'subscription' else 0.)
                     for r in self.corporate_receivables.values())
        return self.settlement_adjusted_cash + pos_value + rights

    @property
    def available_cash(self) -> float:
        """T+2: settled cash - pending buys + same-settlement-date sell offsets."""
        pending_buy = sum(s.amount for s in self.pending_settlements if s.side == "buy")
        buy_settle_dates = {s.settlement_date for s in self.pending_settlements if s.side == "buy"}
        sell_offset = sum(
            s.amount for s in self.pending_settlements
            if s.side == "sell" and s.settlement_date in buy_settle_dates
        )
        return self.cash - pending_buy + sell_offset

    def settle_matured(self, current_date: str) -> None:
        """Process settlements that have matured (settlement_date <= current_date)."""
        matured = [s for s in self.pending_settlements if s.settlement_date <= current_date]
        for s in matured:
            if s.side == "buy":
                self.cash -= s.amount
            else:
                self.cash += s.amount
        self.pending_settlements = [s for s in self.pending_settlements if s.settlement_date > current_date]

    def reset_daily(self, date: str) -> None:
        if self.daily_buy_date != date:
            self.daily_buy_total = 0.0
            self.daily_buy_date = date


@dataclass
class OpenPosition:
    """Single open position — consumed by exit cascade in 6a.3."""
    symbol: str
    industry: str
    entry_date: str
    entry_price: float           # post-slippage fill price
    shares: int
    initial_stop: float
    tp1_price: float
    tp2_price: float
    atr14: float
    sl_mult: float
    highest_since_entry: float
    tp1_hit: bool = False
    # For per-regime analytics (6a.4)
    entry_regime: Optional[str] = None
    average_cost: Optional[float] = None

    @property
    def cost_basis(self) -> float:
        # Corporate price anchors are not acquisition cost. In particular a
        # cash dividend adjusts the stop anchor, not the original cash spent.
        return self.entry_price if self.average_cost is None else self.average_cost


@dataclass
class EntryAttempt:
    """Diagnostic record of every candidate that reached the entry stage."""
    symbol: str
    decision_date: str
    entry_date: str              # T+1
    status: str                  # 'filled' | 'no_fill' | 'skipped_gap' | 'skipped_cash' | 'skipped_risk' | 'skipped_industry' | 'skipped_daily_limit' | 'skipped_min_value'
    adjusted_entry: float
    fill_price: Optional[float] = None
    shares: int = 0
    sizing_mode: str = ""        # 'kelly' | 'risk_parity' | ''
    reason: str = ""
    execution_data_missing: bool = False
    missing_execution_fields: tuple[str, ...] = ()


# ─────────────────────────────────────────────────────────────────────────────
# Pure helper functions
# ─────────────────────────────────────────────────────────────────────────────

def calc_kelly_pct(
    confidence: float,
    entry_price: float,
    stop_loss: float,
    target1: float,
    kelly_enabled: bool,
    kelly_half: bool,
    conf_clip_lo: float,
    conf_clip_hi: float,
    max_kelly_pct: float,
) -> Optional[float]:
    """
    Direct port of paper.ts calcKellyPct.
    Returns capped Kelly fraction (0-1) or None if disabled / invalid / negative edge.
    """
    if not kelly_enabled:
        return None
    if stop_loss <= 0 or target1 <= 0:
        return None
    if stop_loss >= entry_price or target1 <= entry_price:
        return None

    p = max(conf_clip_lo, min(conf_clip_hi, confidence))
    q = 1 - p
    win_r = (target1 - entry_price) / entry_price
    loss_r = (entry_price - stop_loss) / entry_price
    if win_r <= 0 or loss_r <= 0:
        return None
    b = win_r / loss_r

    full_kelly = (p * b - q) / b
    if full_kelly <= 0:
        return None

    kelly = full_kelly * 0.5 if kelly_half else full_kelly
    return min(kelly, max_kelly_pct)


def _tick_size(price: float) -> float:
    """Taiwan stock tick size by price level."""
    if price < 10:
        return 0.01
    if price < 50:
        return 0.05
    if price < 100:
        return 0.1
    if price < 500:
        return 0.5
    if price < 1000:
        return 1.0
    return 5.0


def apply_slippage(price: float, side: str, ticks: int = 1) -> float:
    """Tick-based slippage (mirrors backtest_service.py C4 fix)."""
    tick = _tick_size(price)
    slip = tick * ticks
    if side == "buy":
        return price + slip
    return max(price - slip, tick)


def calc_commission(tx_value: float, fees: FeeParams) -> float:
    """Taiwan buy-side commission with min floor."""
    return max(tx_value * fees.commission, fees.min_commission)


def _gap_pct_from_benchmark(
    dataset: BacktestDataset,
    decision_date: str,
    entry_date: str,
    benchmark: str = "0050",
) -> float:
    """
    Proxy for paper.ts TAIFEX night-session changePct.
    Computes overnight gap of 0050 ETF from close(T) to open(T+1).

    Returns gap in PERCENT (not ratio) to match paper.ts.nightDropPct units.
    """
    try:
        close_t = dataset.get_bar(benchmark, decision_date)
        open_t1 = dataset.get_bar(benchmark, entry_date)
    except Exception:
        return 0.0
    if not close_t or not open_t1:
        return 0.0
    prev_close = float(close_t.get("close") or 0)
    next_open = float(open_t1.get("open") or 0)
    if prev_close <= 0 or next_open <= 0:
        return 0.0
    return (next_open - prev_close) / prev_close * 100  # percent


def gap_aware_adjust_entry(
    ml_entry: float,
    ml_stop: float,
    decision_date: str,
    entry_date: str,
    night_drop_pct: float,
    pos: PositionSizeParams,
) -> tuple[float, float, bool, str]:
    """
    Port of paper.ts Sprint 3 P0-2 Gap-aware logic.
    Returns (adjusted_entry, adjusted_stop, skip_flag, note).

    Triggers when holiday_gap_days >= 3 AND night_drop_pct > +1%.
    If night_drop_pct > +5% → skip (gap too extreme).
    Otherwise chase up to 5% cap with 0.5% buffer.
    """
    holiday_gap_days = max(1, _date_diff(decision_date, entry_date))
    if holiday_gap_days < pos.gap_aware_min_holiday_days:
        return ml_entry, ml_stop, False, ""
    if night_drop_pct <= pos.gap_aware_trigger_pct * 100:
        return ml_entry, ml_stop, False, ""

    implied_gap = night_drop_pct / 100
    if implied_gap > pos.gap_aware_skip_pct:
        return ml_entry, ml_stop, True, (
            f"skip: holiday {holiday_gap_days}d + gap +{night_drop_pct:.1f}% too extreme"
        )

    chase_pct = min(implied_gap, pos.gap_aware_cap_pct)
    new_entry = round(ml_entry * (1 + chase_pct) * 0.995, 2)
    if new_entry <= ml_entry:
        return ml_entry, ml_stop, False, ""
    new_stop = round(ml_stop * (1 + chase_pct), 2) if ml_stop > 0 else ml_stop
    note = f"gap+{chase_pct * 100:.1f}% holiday {holiday_gap_days}d"
    return new_entry, new_stop, False, note


def _get_atr14(dataset: BacktestDataset, symbol: str, date: str) -> Optional[float]:
    """Pull pre-computed ATR14 from technical_indicators table."""
    ind = dataset.get_indicator(symbol, date)
    if ind and ind.get("atr14"):
        return float(ind["atr14"])
    return None


def _finite_float(value: object, default: float | None = None) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _bool_config(value: object, default: bool = True) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"0", "false", "no", "off", "disabled"}:
        return False
    if text in {"1", "true", "yes", "on", "enabled"}:
        return True
    return default


def _return_history_from_dataset(
    dataset: BacktestDataset,
    symbols: list[str],
    decision_date: str,
    *,
    lookback_days: int,
) -> dict[str, list[float]]:
    history: dict[str, list[float]] = {}
    for symbol in symbols:
        clean_symbol = str(symbol or "").strip()
        if not clean_symbol:
            continue
        prices_np = dataset.get_price_history_np(clean_symbol, decision_date, lookback_days + 1)
        closes: list[float] = []
        if prices_np and int(prices_np.get("n") or 0) >= 3:
            closes = [
                float(value)
                for value in np.asarray(prices_np.get("close"), dtype=float).tolist()
                if math.isfinite(float(value)) and float(value) > 0
            ]
        else:
            frame = dataset.get_price_history(clean_symbol, decision_date, lookback_days + 1)
            if frame is not None and not frame.is_empty() and "close" in frame.columns:
                closes = [
                    float(value)
                    for value in frame.get_column("close").to_list()
                    if value is not None and math.isfinite(float(value)) and float(value) > 0
                ]
        returns: list[float] = []
        for idx in range(1, len(closes)):
            prev = closes[idx - 1]
            if prev > 0:
                returns.append((closes[idx] / prev) - 1.0)
        if len(returns) >= 3:
            history[clean_symbol] = returns
    return history


def _correlation_dedup_skip(
    dataset: BacktestDataset,
    cand: Candidate,
    account: AccountState,
    filled_entry_symbols: set[str],
    decision_date: str,
    pos: PositionSizeParams,
    correlation_dedup_cfg: Optional[dict],
) -> tuple[str, str] | None:
    cfg = correlation_dedup_cfg if isinstance(correlation_dedup_cfg, dict) else {}
    if not _bool_config(cfg.get("enabled"), default=True):
        return None

    existing_symbols = [
        symbol for symbol in [*account.positions.keys(), *sorted(filled_entry_symbols)]
        if symbol != cand.symbol
    ]
    if not existing_symbols:
        return None

    lookback_days = int(_finite_float(cfg.get("lookbackDays") or cfg.get("lookback_days"), 60) or 60)
    lookback_days = max(10, min(252, lookback_days))
    edge_threshold = _finite_float(cfg.get("edgeThreshold") or cfg.get("edge_threshold"), None)
    threshold_quantile = _finite_float(
        cfg.get("thresholdQuantile") or cfg.get("threshold_quantile"),
        0.9,
    ) or 0.9
    symbols = [*existing_symbols, cand.symbol]
    return_history = _return_history_from_dataset(
        dataset,
        symbols,
        decision_date,
        lookback_days=lookback_days,
    )
    if cand.symbol not in return_history or len(return_history) < 2:
        return None

    evidence = similarity_components(
        symbols,
        return_history,
        edge_threshold=edge_threshold,
        threshold_quantile=threshold_quantile,
    )
    cluster = symbol_cluster_evidence(cand.symbol, evidence)
    cluster_id = cluster.get("cluster_id")
    if not cluster_id:
        return None
    cluster_symbols = {
        symbol
        for item in evidence.get("clusters") or []
        if item.get("cluster_id") == cluster_id
        for symbol in item.get("symbols") or []
    }
    existing_in_cluster = sorted(symbol for symbol in existing_symbols if symbol in cluster_symbols)
    if not existing_in_cluster:
        return None

    max_cluster_positions = _finite_float(
        cfg.get("maxClusterPositions") or cfg.get("max_cluster_positions"),
        None,
    )
    if max_cluster_positions is not None and len(existing_in_cluster) >= int(max_cluster_positions):
        return (
            "skipped_correlation_cluster",
            (
                f"cluster {cluster_id} already has {len(existing_in_cluster)} positions "
                f">= maxClusterPositions {int(max_cluster_positions)}; "
                f"existing={','.join(existing_in_cluster)} method={evidence.get('method')}"
            ),
        )

    max_cluster_share = _finite_float(
        cfg.get("maxClusterPositionShare") or cfg.get("max_cluster_position_share"),
        None,
    )
    if max_cluster_share is not None:
        next_share = (len(existing_in_cluster) + 1) / max(1, int(pos.max_positions))
        if next_share > max_cluster_share:
            return (
                "skipped_correlation_cluster",
                (
                    f"cluster {cluster_id} position share {next_share:.2f} "
                    f"> maxClusterPositionShare {max_cluster_share:.2f}; "
                    f"existing={','.join(existing_in_cluster)} method={evidence.get('method')}"
                ),
            )

    return (
        "skipped_high_pairwise_correlation",
        (
            f"cluster {cluster_id} pairwise_corr_max={float(cluster.get('pairwise_corr_max') or 0.0):.4f} "
            f">= edge_threshold={float(evidence.get('edge_threshold') or 0.0):.4f} "
            f"source={evidence.get('edge_threshold_source')} existing={','.join(existing_in_cluster)}"
        ),
    )


def _dated_return_history(
    dataset: BacktestDataset,
    symbol: str,
    decision_date: str,
    lookback_days: int,
) -> dict[str, float]:
    prices = dataset.get_price_history_np(symbol, decision_date, lookback_days + 1)
    if not prices or int(prices.get('n') or 0) < 3:
        return {}
    dates = np.asarray(prices.get('dates')).tolist()
    closes = np.asarray(prices.get('close'), dtype=float).tolist()
    result: dict[str, float] = {}
    for index in range(1, min(len(dates), len(closes))):
        previous = float(closes[index - 1])
        current = float(closes[index])
        if previous > 0 and current > 0 and math.isfinite(previous) and math.isfinite(current):
            result[str(dates[index])[:10]] = (current / previous) - 1.0
    return result


def _formal_position_correlation_skip(
    dataset: BacktestDataset,
    candidate_symbol: str,
    existing_symbols: list[str],
    decision_date: str,
    risk: FormalPositionRiskParams,
) -> tuple[str, str] | None:
    candidate_returns = _dated_return_history(
        dataset, candidate_symbol, decision_date, risk.correlation_window
    )
    if len(candidate_returns) < risk.min_correlation_overlap:
        return None
    for existing_symbol in sorted(set(existing_symbols)):
        existing_returns = _dated_return_history(
            dataset, existing_symbol, decision_date, risk.correlation_window
        )
        shared_dates = sorted(set(candidate_returns).intersection(existing_returns))
        if len(shared_dates) < risk.min_correlation_overlap:
            continue
        candidate_values = np.asarray([candidate_returns[date] for date in shared_dates], dtype=float)
        existing_values = np.asarray([existing_returns[date] for date in shared_dates], dtype=float)
        correlation = float(np.corrcoef(candidate_values, existing_values)[0, 1])
        if math.isfinite(correlation) and correlation >= risk.correlation_threshold:
            return (
                'skipped_position_correlation_cap',
                f'corr={correlation:.4f} threshold={risk.correlation_threshold:.4f} '
                f'window={risk.correlation_window} overlap={len(shared_dates)} '
                f'existing={existing_symbol}',
            )
    return None


def _synth_stop_target(
    entry: float, atr14: float, sl_mult: float, tp_mult: float
) -> tuple[float, float, float]:
    """
    In Mode A there are no ML predictions, so stop/target are ATR-derived
    using params.sltp (Optuna search space). Returns (stop, tp1, tp2).
    """
    stop = entry - atr14 * sl_mult
    tp1 = entry + atr14 * tp_mult
    tp2 = entry + atr14 * tp_mult * 2
    return stop, tp1, tp2


# ─────────────────────────────────────────────────────────────────────────────
# Main entry simulation entrypoint
# ─────────────────────────────────────────────────────────────────────────────

def simulate_entries_for_date(
    dataset: BacktestDataset,
    decision_date: str,
    entry_date: str,
    candidates: list[Candidate],
    account: AccountState,
    pos: PositionSizeParams,
    sltp: SLTPParams,
    fees: FeeParams,
    ml_conf_placeholder: float = 0.60,
    replay_days: list[str] | None = None,
    # 2026-04-20 #31 Mode B params (None = Mode A behavior; backward compat)
    ml_predictions: Optional["MLPredictionsCache"] = None,
    # Mode B circuit breakers, as Paper applies them (Wei 10/30, replay aligned to Paper):
    #   circuit_cfg: dict view of trading:config.circuit
    #   current_drawdown_30d: from compute_drawdown_30d(equity_curve, day)
    # The drawdown halt and the drawdown position scale remain (Layer 4 bullAlignmentThreshold
    # retired per Wei 10/29 A2 Q5 / Card #213 D12 / #939). Paper computes a
    # buy confidence threshold (circuit.buyConfThreshold, adaptive delta, accuracy
    # raise) but no buy reads it since 06-14: the L4 sparse BUY decides. The replay
    # has no confidence entry gate either. (The same inputs set Paper's sell threshold
    # for the EOD ML SELL exit, which the replay does not model.)
    # Not modeled here (pre-existing gap): Paper's P3 canonical market-risk halt,
    # circuit.positionScales, the targetExposurePct cap and P2's fail-closed halt
    # when accuracy evidence is missing.
    circuit_cfg: Optional[dict] = None,
    current_drawdown_30d: Optional[float] = None,
    #   l2_formula_cfg: dict view of trading:config.L2_formula (night drop, PF blend, opt-in medium scale).
    #   risk_level: stored market_risk.risk_level for the decision date
    #     -> levels in L2_formula.medium_risk_levels (default none) get medium_risk_scale (Paper parity)
    #     -> no risk-level SL/TP add: Paper never consumes ml:adaptive_params.sl_tp_override,
    #        so the replay applies none and Optuna does not search sltp_add_* (Wei 10/30 B).
    l2_formula_cfg: Optional[dict] = None,
    risk_level: Optional[str] = None,
    # 2026-04-20 #28 P5: night drop (US leading) + PF quality blend
    #   prev_night_drop: us_market_signals.gspc_return for most recent US close
    #     (as a ratio, e.g. -0.015 for -1.5%; matches D1 storage convention).
    #     Conservative Mode B: apply adjust factor by magnitude alone, without
    #     paper.ts's debate-verdict gate (backtest has no debate runtime).
    #   pf_30d / pf_90d: rolling portfolio profit factor from replay's own
    #     all_trades (Mode B self-generates). Blended via pf_quality_*_weight
    #     + clipped by pf_quality_clip_lo/hi per adaptive.compute_pf_quality_mults.
    prev_night_drop: Optional[float] = None,
    pf_30d: Optional[float] = None,
    pf_90d: Optional[float] = None,
    correlation_dedup_cfg: Optional[dict] = None,
    position_risk_distribution_cfg: Optional[dict] = None,
) -> list[EntryAttempt]:
    """
    Given screener output for date T, try to open positions on T+1.

    Mutates `account` in place (cash, positions, daily_buy_total).

    Returns list of EntryAttempt records (one per candidate with has_buy_signal=1).

    Pipeline:
      1. Filter candidates by has_buy_signal=1
      2. Compute gap proxy once from 0050 benchmark
      3. For each candidate:
         a. Synthesize ml_stop/ml_target from ATR × sltp params
         b. Gap-aware adjustment
         c. Kelly sizing (if enabled) else risk-parity
         d. Apply portfolio caps (max_positions, cash, daily limit, industry)
         e. Next-day fill simulation: T+1 low <= adjusted_entry?
         f. Mutate account on fill, record EntryAttempt
    """
    account.reset_daily(entry_date)

    attempts: list[EntryAttempt] = []
    buy_candidates = [c for c in candidates if c.has_buy_signal == 1]
    if not buy_candidates:
        return attempts
    filled_entry_symbols: set[str] = set()
    formal_position_risk = FormalPositionRiskParams.from_config(position_risk_distribution_cfg)
    if formal_position_risk is None:
        raise PositionRiskContractMissing('backtest_position_risk_contract_missing')
    pos = replace(pos, max_pct_of_portfolio=formal_position_risk.max_single_name_pct)

    # Layer 1 (Mode B only, circuit_cfg provided): rolling 30d drawdown >
    # drawdownHalt halts ALL entries today, as Paper's P1 does. Mode A skips it.
    # board#688 Phase 3 (Wei 12/21 Q2=a): contract drawdownHalt only; fail closed if absent or if retired circuit.drawdownHalt appears.
    dd_halt_thresh: Optional[float] = None
    if ml_predictions is not None and circuit_cfg is not None:
        from services.position_risk_owner import resolve_drawdown_halt
        contract_dd_halt = (
            position_risk_distribution_cfg.get("drawdownHalt")
            if isinstance(position_risk_distribution_cfg, dict)
            else None
        )
        try:
            dd_halt_thresh, _ = resolve_drawdown_halt(circuit_cfg, {"drawdownHalt": contract_dd_halt})
        except ValueError as exc:
            raise PositionRiskContractMissing(f"backtest_drawdown_halt_owner_missing:{exc}") from exc
        if current_drawdown_30d is not None and current_drawdown_30d > dd_halt_thresh:
            halt_reason = (f"L1 halt: dd_30d {current_drawdown_30d:.1%} "
                           f"> drawdownHalt {dd_halt_thresh:.1%}")
            for c in buy_candidates:
                attempts.append(EntryAttempt(
                    symbol=c.symbol, decision_date=decision_date, entry_date=entry_date,
                    status="skipped_circuit_halt", adjusted_entry=c.close,
                    reason=f"Mode B: {halt_reason}",
                ))
            return attempts

    # Gap proxy (shared across all candidates today)
    gap_pct = _gap_pct_from_benchmark(dataset, decision_date, entry_date)

    # Industry concentration tracker for this day
    industry_count: dict[str, int] = {}
    for p_open in account.positions.values():
        industry_count[p_open.industry] = industry_count.get(p_open.industry, 0) + 1

    for cand in buy_candidates:
        # 2026-04-20 #31 Mode B: pull the real ML confidence (Kelly sizing input) when
        # the ml_predictions cache is provided; no confidence entry gate (Paper has
        # none). Mode A (cache=None) keeps using ml_conf_placeholder=0.60 hardcode.
        if ml_predictions is not None:
            real_conf = ml_predictions.get(cand.symbol, cand.date)
            if real_conf is None:
                attempts.append(EntryAttempt(
                    symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                    status="skipped_no_ml_pred", adjusted_entry=cand.close,
                    reason=f"Mode B: no historical prediction in D1 for ({cand.symbol},{cand.date})",
                ))
                continue

            cand.confidence = real_conf

        # Skip symbols already held — paper.ts merges into existing paper_positions
        # via UPDATE avg_cost, but for Mode A backtest we take the simpler path of
        # skipping dupes to avoid silent overwrite of OpenPosition dict (which would
        # cause a cash leak: old position's cost stays deducted, exit never fires).
        # Optuna relative comparisons are unaffected by losing DCA accumulation.
        if cand.symbol in account.positions:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_duplicate", adjusted_entry=cand.close,
                reason="symbol already held",
            ))
            continue

        # Budget / position count caps
        if len(account.positions) >= pos.max_positions:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_max_positions", adjusted_entry=cand.close,
                reason=f"positions {len(account.positions)} >= {pos.max_positions}",
            ))
            continue

        if account.available_cash < pos.min_cash_to_trade:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_cash", adjusted_entry=cand.close,
                reason=f"cash {account.cash:.0f} < min {pos.min_cash_to_trade}",
            ))
            continue

        sector_limit = formal_position_risk.max_per_sector
        if industry_count.get(cand.industry, 0) >= sector_limit:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_industry", adjusted_entry=cand.close,
                reason=f'industry {cand.industry} already has {sector_limit} positions',
            ))
            continue

        correlation_skip = _formal_position_correlation_skip(
            dataset=dataset,
            candidate_symbol=cand.symbol,
            existing_symbols=[*account.positions.keys(), *filled_entry_symbols],
            decision_date=decision_date,
            risk=formal_position_risk,
        )
        if correlation_skip is not None:
            status, reason = correlation_skip
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status=status, adjusted_entry=cand.close,
                reason=reason,
            ))
            continue

        # Get ATR14 for stop/target synthesis
        atr14 = _get_atr14(dataset, cand.symbol, decision_date)
        if atr14 is None or atr14 <= 0:
            # Fallback: 2% of price (matches paper.ts fallbackAtrPct default)
            atr14 = cand.close * 0.02

        # Synthesize stop/target from ATR × sltp params (Optuna-searchable)
        ml_entry = cand.close
        ml_stop, ml_tp1, _ = _synth_stop_target(
            ml_entry, atr14, sltp.sl_mult_base, sltp.tp_mult_base
        )

        # Gap-aware adjustment
        adjusted_entry, adjusted_stop, skip_gap, gap_note = gap_aware_adjust_entry(
            ml_entry, ml_stop, decision_date, entry_date, gap_pct, pos
        )
        if skip_gap:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_gap", adjusted_entry=adjusted_entry, reason=gap_note,
            ))
            continue

        # 2026-04-20 #28 P5: Night-drop entry/stop adjustment (Mode B only)
        # Paper.ts:1673-1684 gates on debateVerdict in prod; backtest has no
        # debate runtime, so apply adjust purely by drop magnitude (most
        # conservative path — see P5 header note). Ratio convention:
        #   prev_night_drop is a return ratio (-0.015 for -1.5%), so L2 KV
        #   `night_drop_severe_pct` etc. MUST be stored in the same ratio
        #   form (e.g. -0.015, not -1.5). Mismatch = adjust never triggers.
        if (ml_predictions is not None
                and l2_formula_cfg is not None
                and prev_night_drop is not None):
            severe_thr = float(l2_formula_cfg.get("night_drop_severe_pct", -0.015))
            mild_thr   = float(l2_formula_cfg.get("night_drop_mild_pct",   -0.008))
            if prev_night_drop < severe_thr:
                severe_adj = float(l2_formula_cfg.get("night_drop_severe_adjust", 0.98))
                adjusted_entry *= severe_adj
                adjusted_stop  *= severe_adj
            elif prev_night_drop < mild_thr:
                mild_adj = float(l2_formula_cfg.get("night_drop_mild_adjust", 0.99))
                adjusted_entry *= mild_adj
                adjusted_stop  *= mild_adj

        # Kelly or risk-parity sizing — Mode B uses real confidence when available
        effective_conf = cand.confidence if cand.confidence is not None else ml_conf_placeholder
        kelly_pct = calc_kelly_pct(
            confidence=effective_conf,
            entry_price=adjusted_entry,
            stop_loss=adjusted_stop,
            target1=ml_tp1,
            kelly_enabled=pos.kelly_enabled,
            kelly_half=pos.kelly_half,
            conf_clip_lo=pos.kelly_conf_clip_lo,
            conf_clip_hi=pos.kelly_conf_clip_hi,
            max_kelly_pct=pos.kelly_max_pct,
        )

        total_portfolio = account.total_portfolio
        daily_remaining = pos.daily_buy_limit - account.daily_buy_total
        stop_pct = max(
            pos.min_stop_pct,
            (adjusted_entry - adjusted_stop) / adjusted_entry if adjusted_entry > 0 else pos.min_stop_pct,
        )

        if kelly_pct is not None and kelly_pct > 0:
            kelly_budget = total_portfolio * kelly_pct
            budget = min(
                kelly_budget,
                total_portfolio * pos.max_pct_of_portfolio,
                account.available_cash * pos.max_pct_of_cash,
                daily_remaining,
            )
            sizing_mode = "kelly"
        else:
            risk_budget = total_portfolio * pos.risk_pct_per_trade / stop_pct
            budget = min(
                risk_budget,
                total_portfolio * pos.max_pct_of_portfolio,
                account.available_cash * pos.max_pct_of_cash,
                daily_remaining,
            )
            sizing_mode = "risk_parity"

        # 2026-04-20 #28 P4: Mode B budget multiplier (dd scale; bullAlignmentThreshold retired per Card #939).
        # Applied AFTER Kelly/risk-parity so confidence-based sizing stays primary.
        if ml_predictions is not None and circuit_cfg is not None:
            # Layer 3: drawdownScaleStart → mddMultFloor linear scaling.
            # Paper.ts source 269-279: mdd_mult = max(floor, (halt-dd)/(halt-start)).
            # Applied only inside (dd_scale_start, dd_halt]; outside this range no
            # scaling (> dd_halt is caught by Layer 1 halt; ≤ dd_scale_start = 1.0).
            if current_drawdown_30d is not None and dd_halt_thresh is not None:
                dd_scale_start = float(circuit_cfg.get("drawdownScaleStart", 0.03))
                dd_halt = dd_halt_thresh
                mdd_floor = float(circuit_cfg.get("mddMultFloor", 0.2))
                if (current_drawdown_30d > dd_scale_start
                        and current_drawdown_30d <= dd_halt
                        and dd_halt > dd_scale_start):
                    mdd_mult = max(
                        mdd_floor,
                        (dd_halt - current_drawdown_30d) / (dd_halt - dd_scale_start),
                    )
                    budget *= mdd_mult

        # 2026-04-20 #28 P5: medium_risk_scale + PF quality blend (Mode B only).
        # Both live under L2_formula, applied on budget AFTER circuit-level mults.
        if ml_predictions is not None and l2_formula_cfg is not None:
            # medium_risk_scale applies on the levels in L2_formula.medium_risk_levels, the same field Paper
            # reads (worker mediumRiskScaleFor). Default [] = not applied, which is what Paper has always done
            # (its old 'medium' compare never matched); whether to enable yellow is Wei's decision.
            # Parity is exact only at the default []: once a level is listed, backtest keys on the stored v1
            # level and scales the whole budget, Paper on the canonical runtime level and only kelly / risk_pct.
            # A non-numeric / non-finite scale leaves sizing unchanged, like the Worker.
            medium_levels = l2_formula_cfg.get("medium_risk_levels") or []
            if isinstance(medium_levels, list) and risk_level in medium_levels:
                medium_scale = l2_formula_cfg.get("medium_risk_scale", 0.5)
                if isinstance(medium_scale, (int, float)) and not isinstance(medium_scale, bool) and math.isfinite(medium_scale):
                    budget *= min(1.0, max(0.0, float(medium_scale)))

            # PF quality blend: weight 30d + 90d rolling PF then clip.
            # Port of adaptive.compute_pf_quality_mults simplified for Mode B
            # (production version is per-model; backtest has single portfolio).
            if pf_30d is not None and pf_90d is not None:
                w30 = float(l2_formula_cfg.get("pf_quality_30d_weight", 0.7))
                w90 = float(l2_formula_cfg.get("pf_quality_90d_weight", 0.3))
                clip_lo = float(l2_formula_cfg.get("pf_quality_clip_lo", 0.3))
                clip_hi = float(l2_formula_cfg.get("pf_quality_clip_hi", 1.8))
                pf30_c = max(clip_lo, min(clip_hi, pf_30d))
                pf90_c = max(clip_lo, min(clip_hi, pf_90d))
                pf_mult = max(clip_lo, min(clip_hi, pf30_c * w30 + pf90_c * w90))
                budget *= pf_mult

        if budget <= 0:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_daily_limit", adjusted_entry=adjusted_entry,
                reason=f"budget={budget:.0f} daily_remaining={daily_remaining:.0f}",
            ))
            continue

        # Next-day fill simulation
        next_bar = dataset.get_bar(cand.symbol, entry_date)
        if not next_bar:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="no_fill", adjusted_entry=adjusted_entry,
                reason="T+1 bar absent; halt/delisting/source-gap cause unverified",
                execution_data_missing=True,
                missing_execution_fields=("bar",),
            ))
            continue

        required_prices = {}
        invalid_fields = []
        for field_name in ("open", "low"):
            raw_price = next_bar.get(field_name)
            try:
                price = float(raw_price) if raw_price is not None and not isinstance(raw_price, bool) else float('nan')
            except (TypeError, ValueError, OverflowError):
                price = float('nan')
            if not np.isfinite(price) or price <= 0:
                invalid_fields.append(field_name)
            required_prices[field_name] = price
        if not invalid_fields and required_prices['low'] > required_prices['open']:
            invalid_fields.append('low_gt_open')
        if invalid_fields:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="no_fill", adjusted_entry=adjusted_entry,
                reason="invalid T+1 execution fields:" + ','.join(invalid_fields),
                execution_data_missing=True,
                missing_execution_fields=tuple(invalid_fields),
            ))
            continue

        next_low = required_prices['low']
        next_open = required_prices['open']

        # Fill: execution price = min(open, adjusted_entry) + 1 tick slippage
        # (open-or-limit, whichever is worse for buyer)
        exec_px = min(next_open, adjusted_entry) if next_open > 0 else adjusted_entry
        fill_price = apply_slippage(exec_px, "buy", 1)

        # Share sizing — lots first, then odd lot fallback
        full_lots = int(budget // (fill_price * 1000))
        if full_lots >= 1:
            shares = full_lots * 1000
        else:
            shares = int(budget // fill_price)

        if shares < 1:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_min_value", adjusted_entry=adjusted_entry,
                reason=f"shares<1 at budget {budget:.0f}",
            ))
            continue

        tx_value = fill_price * shares
        if tx_value < pos.min_position_value:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_min_value", adjusted_entry=adjusted_entry,
                reason=f"txValue {tx_value:.0f} < min {pos.min_position_value}",
            ))
            continue

        commission = calc_commission(tx_value, fees)
        total_cost = tx_value + commission

        if total_cost > account.available_cash:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_cash", adjusted_entry=adjusted_entry,
                reason=f"cost {total_cost:.0f} > cash {account.cash:.0f}",
            ))
            continue

        if account.daily_buy_total + total_cost > pos.daily_buy_limit:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="skipped_daily_limit", adjusted_entry=adjusted_entry,
                reason=f"would exceed daily limit {pos.daily_buy_limit}",
            ))
            continue

        # Only affordable, sizeable orders can count as execution attempts.
        # Filled orders are unchanged; rejected orders retain their policy cause.
        if next_low > adjusted_entry:
            attempts.append(EntryAttempt(
                symbol=cand.symbol, decision_date=decision_date, entry_date=entry_date,
                status="no_fill", adjusted_entry=adjusted_entry,
                reason=f"low {next_low} > limit {adjusted_entry}",
            ))
            continue

        # Compute vol-adjusted SL multiplier (3-tier from sltp params)
        vol_pct = atr14 / fill_price
        if vol_pct < sltp.vol_threshold_low:
            eff_sl_mult = sltp.sl_mult_base * 0.75
        elif vol_pct < sltp.vol_threshold_high:
            eff_sl_mult = sltp.sl_mult_base
        else:
            eff_sl_mult = sltp.sl_mult_base * 1.25

        initial_stop = fill_price - atr14 * eff_sl_mult
        tp1_price = fill_price + atr14 * sltp.tp_mult_base
        tp2_price = fill_price + atr14 * sltp.tp_mult_base * 2

        # T+2: create pending settlement instead of immediate cash deduction
        settle_date = _get_settlement_date(entry_date, replay_days or [])
        account.pending_settlements.append(PendingSettlement(
            trade_date=entry_date, settlement_date=settle_date,
            side="buy", amount=total_cost, symbol=cand.symbol,
        ))
        account.daily_buy_total += total_cost
        account.positions[cand.symbol] = OpenPosition(
            symbol=cand.symbol,
            industry=cand.industry,
            entry_date=entry_date,
            entry_price=fill_price,
            shares=shares,
            initial_stop=initial_stop,
            tp1_price=tp1_price,
            tp2_price=tp2_price,
            atr14=atr14,
            sl_mult=eff_sl_mult,
            highest_since_entry=fill_price,
        )
        filled_entry_symbols.add(cand.symbol)
        industry_count[cand.industry] = industry_count.get(cand.industry, 0) + 1

        attempts.append(EntryAttempt(
            symbol=cand.symbol,
            decision_date=decision_date,
            entry_date=entry_date,
            status="filled",
            adjusted_entry=adjusted_entry,
            fill_price=fill_price,
            shares=shares,
            sizing_mode=sizing_mode,
            reason=f"{sizing_mode} {gap_note}".strip(),
        ))

    return attempts


# ═══════════════════════════════════════════════════════════════════════════════
# Exit Cascade (Phase 6a.3)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Port of paper.ts checkExitConditions (7-layer cascade) + executor logic.
#
# Cascade order (mirrors paper.ts:327-434):
#   ❶ Hard stop: pnl_pct <= hardStopPct                          → full_sell
#   ❷ ATR initial stop: price <= initial_stop                    → full_sell
#   ❸ ML SELL signal (EOD only)                                  → Mode A skip
#   ❹ Chandelier trailing stop: price <= trailing_stop           → full_sell
#   ❺ TP1: price >= tp1 and not tp1_hit                          → partial_sell (50%)
#   ❻ TP2: price >= tp2 and tp1_hit                              → full_sell
#   ❼ Time stop (EOD only): days > timeStopDays + pnl > minProfit → full_sell
#
# Intra-bar ordering (OHLC ambiguity resolution):
#   Unknown within-bar sequence → conservative pessimistic order:
#     1. Open-gap check: if open triggers hard/initial stop → exit at open
#     2. Low check: if low <= stop → exit at max(stop, open) (stop-loss fill)
#     3. High check: if high >= tp1/tp2 → TP triggered (only if stop didn't hit)
#     4. Trailing update: highest = max(highest_prev, high)
#
# When stop and TP could both hit in the same bar, stop wins (worst case).
# This is the standard backtest convention and matches paper.ts polling order.
#
# Mode A deviations from paper.ts:
#   - Layer ❸ ML SELL: skipped (no ML predictions)
#   - No intraday polling: one decision per daily bar
#   - TP1 partial: sell 50% with 1000-share lot rounding; if shares < 2000
#     → full sell (can't partial a single lot)

@dataclass
class ExitParams:
    """Subset of trading:config.exit for exit cascade."""
    hard_stop_pct: float = -0.10
    fallback_init_stop_mult: float = 0.93
    fallback_tp1_mult: float = 1.03
    fallback_tp2_mult: float = 1.06
    tp1_sell_ratio: float = 0.50
    time_stop_days: int = 30
    time_stop_min_profit: float = 0.005
    trail_mult_default: float = 3.0
    trail_mult_at_3pct: float = 2.5
    trail_mult_at_8pct: float = 2.0
    fallback_atr_pct: float = 0.02
    trail_switch_3pct: float = 0.03   # from sltp.trailSwitch3pct
    trail_switch_8pct: float = 0.08   # from sltp.trailSwitch8pct

    @classmethod
    def from_trading_config(cls, tc: dict) -> "ExitParams":
        e = tc.get("exit", {})
        s = tc.get("sltp", {})
        return cls(
            hard_stop_pct=e.get("hardStopPct", -0.10),
            fallback_init_stop_mult=e.get("fallbackInitStopMult", 0.93),
            fallback_tp1_mult=e.get("fallbackTp1Mult", 1.03),
            fallback_tp2_mult=e.get("fallbackTp2Mult", 1.06),
            tp1_sell_ratio=e.get("tp1SellRatio", 0.50),
            time_stop_days=e.get("timeStopDays", 30),
            time_stop_min_profit=e.get("timeStopMinProfit", 0.005),
            trail_mult_default=e.get("trailMultDefault", 3.0),
            trail_mult_at_3pct=e.get("trailMultAt3pct", 2.5),
            trail_mult_at_8pct=e.get("trailMultAt8pct", 2.0),
            fallback_atr_pct=e.get("fallbackAtrPct", 0.02),
            trail_switch_3pct=s.get("trailSwitch3pct", 0.03),
            trail_switch_8pct=s.get("trailSwitch8pct", 0.08),
        )


@dataclass
class Trade:
    """Completed trade record (one per lot sold). Fed to metrics engine."""
    symbol: str
    industry: str
    entry_date: str
    exit_date: str
    entry_price: float       # post-slippage fill (from OpenPosition)
    exit_price: float        # post-slippage sell price
    shares: int
    profit_ratio: float      # net of fees
    profit_amount: float     # dollar P&L net of fees
    exit_reason: str
    days_held: int
    sizing_mode: str = ""    # 'kelly' | 'risk_parity'
    entry_regime: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────────
# Intra-bar exit resolution
# ─────────────────────────────────────────────────────────────────────────────

def _round_lots(shares: int, lot_size: int = 1000) -> int:
    """Round down to nearest lot for TP1 partial exits."""
    return (shares // lot_size) * lot_size


def _calc_sell_net(
    exit_price: float, shares: int, entry_price: float, fees: FeeParams
) -> tuple[float, float]:
    """
    Returns (profit_ratio, profit_amount) net of TW buy/sell fees.
    Matches paper.ts closeMessages + backtest_service per-lot P&L.
    """
    buy_cost = entry_price * shares * (1 + fees.commission)
    sell_gross = exit_price * shares
    sell_commission = max(sell_gross * fees.commission, fees.min_commission)
    sell_tax = sell_gross * fees.tax
    sell_net = sell_gross - sell_commission - sell_tax

    profit_amount = sell_net - buy_cost
    profit_ratio = profit_amount / buy_cost if buy_cost > 0 else 0.0
    return profit_ratio, profit_amount


def _update_trailing_stop(
    pos: OpenPosition,
    bar_high: float,
    pnl_pct: float,
    exit_p: ExitParams,
) -> None:
    """
    Mirrors paper.ts trailing-stop update block. Mutates `pos` in place.
    Only called when no exit triggered this bar.
    """
    pos.highest_since_entry = max(pos.highest_since_entry, bar_high)

    # Profit-lock: tighter trail as profit grows
    if pnl_pct > exit_p.trail_switch_8pct:
        trail_mult = exit_p.trail_mult_at_8pct
    elif pnl_pct > exit_p.trail_switch_3pct:
        trail_mult = exit_p.trail_mult_at_3pct
    else:
        trail_mult = exit_p.trail_mult_default

    effective_atr = pos.atr14 if pos.atr14 > 0 else pos.entry_price * exit_p.fallback_atr_pct
    new_trailing = pos.highest_since_entry - effective_atr * trail_mult

    # Floor: after TP1, stop at entry (breakeven); before TP1, at initial_stop
    floor_stop = pos.entry_price if pos.tp1_hit else pos.initial_stop
    final_trailing = max(new_trailing, floor_stop)

    # Ratchet: trailing stop only moves up
    pos.initial_stop = max(final_trailing, pos.initial_stop)


@dataclass
class ExitDecision:
    """
    Point-in-time exit decision (mirrors paper.ts ExitDecision interface).

    Used ONLY by check_exit_pointwise() for Sprint 6a.7 parity test with
    Worker /api/admin/test/exit-cascade endpoint. Not consumed by the
    production backtest loop — step_position_one_bar has its own bar-level
    logic. See memory/project_backtest_engine_design_rationale.md §4.
    """
    action: str              # 'full_sell' | 'partial_sell' | 'hold'
    reason: str
    reason_category: str     # matches _categorizeExitReason() in Worker index.ts
    sell_shares: Optional[int] = None
    new_trailing_stop: Optional[float] = None
    new_highest: Optional[float] = None
    move_stop_to_entry: bool = False


def _categorize_exit_reason(reason: str) -> str:
    """Mirror of Worker _categorizeExitReason() for parity comparisons."""
    if "硬上限" in reason or "HardStop" in reason:
        return "HardStop"
    if "ATR 初始止損" in reason or "InitStop" in reason:
        return "InitStop"
    if "Trailing Stop" in reason or "TrailStop" in reason:
        return "TrailStop"
    if "ML SELL" in reason:
        return "ML_SELL"
    if "TP2" in reason:
        return "TP2"
    if "TP1" in reason:
        return "TP1"
    if "時間止損" in reason or "TimeStop" in reason:
        return "TimeStop"
    if "trailing update" in reason:
        return "HoldTrailingUpdate"
    return "HoldNoTrigger"


def check_exit_pointwise(
    pos_dict: dict,
    current_price: float,
    atr14: float,
    has_ml_sell: bool,
    is_eod: bool,
    exit_p: ExitParams,
) -> ExitDecision:
    """
    Point-in-time exit check — direct port of paper.ts checkExitConditions().

    Takes a single current_price (not OHLC bar) and returns the decision
    paper.ts would make at that instant. Used by Sprint 6a.7 parity test
    to verify drift vs paper.ts Worker implementation.

    Args:
        pos_dict: dict with keys matching paper.ts pos param:
                  {shares, avg_cost, entry_price, initial_stop, trailing_stop,
                   highest_since_entry, tp1_price, tp2_price, tp1_hit (0/1),
                   original_shares, entry_date, stop_multiplier}
        current_price: single price (not OHLC)
        atr14: ATR14 value
        has_ml_sell: bool — mimics paper.ts hasMlSell arg
        is_eod: bool — layers 3 (ML SELL) + 7 (time stop) only fire EOD
        exit_p: ExitParams

    Returns:
        ExitDecision with action + reason + reason_category.

    ⚠️ This is PARALLEL to step_position_one_bar(). step_position_one_bar
    processes OHLC bars and has intra-bar priority ordering; this function
    processes single-price snapshots matching paper.ts semantics exactly.
    Production backtest uses step_position_one_bar. This helper exists
    SOLELY for cross-runtime parity verification.
    """
    entry_price = pos_dict.get("entry_price") or pos_dict.get("avg_cost") or 0
    if entry_price <= 0:
        return ExitDecision(action="hold", reason="invalid entry_price",
                            reason_category="HoldNoTrigger")

    pnl_pct = (current_price - entry_price) / entry_price
    tp1_hit = bool(pos_dict.get("tp1_hit") or 0)

    # ❶ Hard stop (port paper.ts:352-355)
    if pnl_pct <= exit_p.hard_stop_pct:
        reason = f"硬上限止損 {pnl_pct * 100:.1f}%"
        return ExitDecision(
            action="full_sell", reason=reason,
            reason_category=_categorize_exit_reason(reason),
        )

    # ❷ ATR initial stop (port paper.ts:357-361)
    init_stop = pos_dict.get("initial_stop")
    if init_stop is None:
        init_stop = entry_price * exit_p.fallback_init_stop_mult
    if current_price <= init_stop:
        reason = f"ATR 初始止損 @ {init_stop:.1f}（{pnl_pct * 100:.1f}%）"
        return ExitDecision(
            action="full_sell", reason=reason,
            reason_category=_categorize_exit_reason(reason),
        )

    # ❸ ML SELL (EOD only) (port paper.ts:363-366)
    if is_eod and has_ml_sell:
        return ExitDecision(
            action="full_sell", reason="ML SELL 訊號",
            reason_category="ML_SELL",
        )

    # ❹ Chandelier trailing stop (port paper.ts:368-372)
    trailing_stop = pos_dict.get("trailing_stop")
    if trailing_stop is None:
        trailing_stop = init_stop
    if current_price <= trailing_stop and trailing_stop > init_stop:
        reason = f"Trailing Stop @ {trailing_stop:.1f}（{pnl_pct * 100:.1f}%）"
        return ExitDecision(
            action="full_sell", reason=reason,
            reason_category=_categorize_exit_reason(reason),
        )

    # ❺ TP1 (port paper.ts:374-386)
    tp1 = pos_dict.get("tp1_price")
    if tp1 is None:
        tp1 = entry_price * exit_p.fallback_tp1_mult
    if current_price >= tp1 and not tp1_hit:
        original_shares = pos_dict.get("original_shares") or pos_dict.get("shares") or 0
        sell_shares = int(original_shares * exit_p.tp1_sell_ratio / 1000) * 1000
        shares = pos_dict.get("shares") or 0
        if 0 < sell_shares < shares:
            reason = f"TP1 達標 @ {current_price:.1f}（+{pnl_pct * 100:.1f}%）"
            return ExitDecision(
                action="partial_sell", reason=reason,
                reason_category="TP1",
                sell_shares=sell_shares, move_stop_to_entry=True,
            )
        reason = f"TP1 達標（單張全出）@ {current_price:.1f}（+{pnl_pct * 100:.1f}%）"
        return ExitDecision(
            action="full_sell", reason=reason, reason_category="TP1",
        )

    # ❻ TP2 (port paper.ts:388-392)
    tp2 = pos_dict.get("tp2_price")
    if tp2 is None:
        tp2 = entry_price * exit_p.fallback_tp2_mult
    if current_price >= tp2 and tp1_hit:
        reason = f"TP2 達標 @ {current_price:.1f}（+{pnl_pct * 100:.1f}%）"
        return ExitDecision(
            action="full_sell", reason=reason, reason_category="TP2",
        )

    # ❼ Time stop (EOD only) (port paper.ts:394-400)
    if is_eod and pos_dict.get("entry_date"):
        # Note: paper.ts uses Date.now() — parity test must supply entry_date
        # far enough in the past to match. We accept the days_since_entry via
        # an optional `_days_since_entry` field for deterministic testing.
        days_since_entry = pos_dict.get("_days_since_entry")
        if days_since_entry is None:
            try:
                d = datetime.strptime(pos_dict["entry_date"][:10], "%Y-%m-%d")
                days_since_entry = (datetime.now() - d).days
            except (ValueError, TypeError, KeyError):
                days_since_entry = 0
        if days_since_entry > exit_p.time_stop_days and pnl_pct > exit_p.time_stop_min_profit:
            reason = f"時間止損（{days_since_entry} 天，+{pnl_pct * 100:.1f}%）"
            return ExitDecision(
                action="full_sell", reason=reason, reason_category="TimeStop",
            )

    # Hold with trailing update (port paper.ts:402-432)
    highest_so_far = max(pos_dict.get("highest_since_entry") or entry_price, current_price)

    if pnl_pct > exit_p.trail_switch_8pct:
        trail_mult = exit_p.trail_mult_at_8pct
    elif pnl_pct > exit_p.trail_switch_3pct:
        trail_mult = exit_p.trail_mult_at_3pct
    else:
        trail_mult = exit_p.trail_mult_default

    effective_atr = atr14 if atr14 > 0 else current_price * exit_p.fallback_atr_pct
    new_trailing = highest_so_far - effective_atr * trail_mult

    floor_stop = entry_price if tp1_hit else init_stop
    final_trailing = max(new_trailing, floor_stop)

    prev_trailing = pos_dict.get("trailing_stop") or init_stop
    updated_trailing = max(final_trailing, prev_trailing)

    if updated_trailing != prev_trailing or highest_so_far != (pos_dict.get("highest_since_entry") or entry_price):
        return ExitDecision(
            action="hold", reason="trailing update",
            reason_category="HoldTrailingUpdate",
            new_trailing_stop=updated_trailing,
            new_highest=highest_so_far,
        )

    return ExitDecision(
        action="hold", reason="no trigger",
        reason_category="HoldNoTrigger",
    )


def step_position_one_bar(
    pos: OpenPosition,
    bar: dict,
    bar_date: str,
    exit_p: ExitParams,
    fees: FeeParams,
) -> tuple[list[Trade], bool]:
    """
    Apply one day's OHLC bar to an open position. Returns (trades, closed_flag).

    If trades is non-empty, one or more lots were sold. If closed_flag is True,
    the position should be removed from account.positions.

    Paper.ts checkExitConditions is called with isEOD=True at day's close,
    so we evaluate time-stop and the full cascade once per bar.

    Intra-bar priority (conservative):
      1. Gap-open check: is open already past hard/initial stop → fill at open
      2. Low check: stops triggered intraday → fill at stop
      3. High check: TPs reached → partial/full TP exit
      4. Close check: final eval for trailing + time stop
    """
    trades: list[Trade] = []

    open_px = float(bar.get("open") or 0)
    high = float(bar.get("high") or 0)
    low = float(bar.get("low") or 0)
    close = float(bar.get("close") or 0)

    if close <= 0 or open_px <= 0:
        return trades, False  # skip invalid bar, position survives

    entry = pos.entry_price

    # ─── Step 1: gap-open hard/initial stop check ──────────────────────────
    open_pnl = (open_px - entry) / entry
    if open_pnl <= exit_p.hard_stop_pct:
        # Gap-down past hard stop → fill at open
        sell_px = apply_slippage(open_px, "sell", 1)
        pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
        trades.append(Trade(
            symbol=pos.symbol, industry=pos.industry,
            entry_date=pos.entry_date, exit_date=bar_date,
            entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
            profit_ratio=pr, profit_amount=pa,
            exit_reason=f"GapHardStop ({open_pnl * 100:.1f}%)",
            days_held=_date_diff(pos.entry_date, bar_date),
            entry_regime=pos.entry_regime,
        ))
        return trades, True

    if open_px <= pos.initial_stop:
        # Gap-down past initial stop → fill at open
        sell_px = apply_slippage(open_px, "sell", 1)
        pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
        trades.append(Trade(
            symbol=pos.symbol, industry=pos.industry,
            entry_date=pos.entry_date, exit_date=bar_date,
            entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
            profit_ratio=pr, profit_amount=pa,
            exit_reason=f"GapStop @ {pos.initial_stop:.1f} ({open_pnl * 100:.1f}%)",
            days_held=_date_diff(pos.entry_date, bar_date),
            entry_regime=pos.entry_regime,
        ))
        return trades, True

    # ─── Step 2: intraday low hits stop? ───────────────────────────────────
    if low <= pos.initial_stop:
        # Stop triggered — fill at stop (slightly worse due to slippage)
        sell_px = apply_slippage(pos.initial_stop, "sell", 1)
        pnl = (sell_px - entry) / entry
        reason = (
            "HardStop" if pnl <= exit_p.hard_stop_pct
            else f"Trail/InitStop @ {pos.initial_stop:.1f}"
        )
        pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
        trades.append(Trade(
            symbol=pos.symbol, industry=pos.industry,
            entry_date=pos.entry_date, exit_date=bar_date,
            entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
            profit_ratio=pr, profit_amount=pa,
            exit_reason=f"{reason} ({pnl * 100:.1f}%)",
            days_held=_date_diff(pos.entry_date, bar_date),
            entry_regime=pos.entry_regime,
        ))
        return trades, True

    # ─── Step 3: intraday high hits TP2 (full) ─────────────────────────────
    if pos.tp1_hit and high >= pos.tp2_price:
        sell_px = apply_slippage(pos.tp2_price, "sell", 1)
        pnl = (sell_px - entry) / entry
        pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
        trades.append(Trade(
            symbol=pos.symbol, industry=pos.industry,
            entry_date=pos.entry_date, exit_date=bar_date,
            entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
            profit_ratio=pr, profit_amount=pa,
            exit_reason=f"TP2 @ {pos.tp2_price:.1f} (+{pnl * 100:.1f}%)",
            days_held=_date_diff(pos.entry_date, bar_date),
            entry_regime=pos.entry_regime,
        ))
        return trades, True

    # ─── Step 4: intraday high hits TP1 (partial) ──────────────────────────
    if not pos.tp1_hit and high >= pos.tp1_price:
        # Sell 50% with lot rounding
        sell_target = int(pos.shares * exit_p.tp1_sell_ratio)
        sell_shares = _round_lots(sell_target)
        if 0 < sell_shares < pos.shares:
            # Partial fill
            sell_px = apply_slippage(pos.tp1_price, "sell", 1)
            pnl = (sell_px - entry) / entry
            pr, pa = _calc_sell_net(sell_px, sell_shares, pos.cost_basis, fees)
            trades.append(Trade(
                symbol=pos.symbol, industry=pos.industry,
                entry_date=pos.entry_date, exit_date=bar_date,
                entry_price=pos.cost_basis, exit_price=sell_px, shares=sell_shares,
                profit_ratio=pr, profit_amount=pa,
                exit_reason=f"TP1 partial @ {pos.tp1_price:.1f} (+{pnl * 100:.1f}%)",
                days_held=_date_diff(pos.entry_date, bar_date),
                entry_regime=pos.entry_regime,
            ))
            pos.shares -= sell_shares
            pos.tp1_hit = True
            # Move stop to breakeven (entry price)
            pos.initial_stop = max(pos.initial_stop, entry)
            # Continue — remaining shares evaluated for trailing/time stop at close
        else:
            # Single lot — full exit
            sell_px = apply_slippage(pos.tp1_price, "sell", 1)
            pnl = (sell_px - entry) / entry
            pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
            trades.append(Trade(
                symbol=pos.symbol, industry=pos.industry,
                entry_date=pos.entry_date, exit_date=bar_date,
                entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
                profit_ratio=pr, profit_amount=pa,
                exit_reason=f"TP1 full (single lot) @ {pos.tp1_price:.1f} (+{pnl * 100:.1f}%)",
                days_held=_date_diff(pos.entry_date, bar_date),
                entry_regime=pos.entry_regime,
            ))
            return trades, True

    # ─── Step 5: close-of-day trailing update + time stop (EOD layer) ──────
    close_pnl = (close - entry) / entry

    # Update trailing stop (ratchet)
    _update_trailing_stop(pos, high, close_pnl, exit_p)

    # Time stop: days_held > timeStopDays AND pnl > timeStopMinProfit
    days_held = _date_diff(pos.entry_date, bar_date)
    if days_held > exit_p.time_stop_days and close_pnl > exit_p.time_stop_min_profit:
        sell_px = apply_slippage(close, "sell", 1)
        pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees)
        trades.append(Trade(
            symbol=pos.symbol, industry=pos.industry,
            entry_date=pos.entry_date, exit_date=bar_date,
            entry_price=pos.cost_basis, exit_price=sell_px, shares=pos.shares,
            profit_ratio=pr, profit_amount=pa,
            exit_reason=f"TimeStop ({days_held}d, +{close_pnl * 100:.1f}%)",
            days_held=days_held,
            entry_regime=pos.entry_regime,
        ))
        return trades, True

    # Position survives — no exit this bar
    return trades, False


def step_all_positions(
    account: AccountState,
    dataset: BacktestDataset,
    bar_date: str,
    exit_p: ExitParams,
    fees: FeeParams,
    replay_days: list[str] | None = None,
) -> list[Trade]:
    """
    Apply one day's bars to every open position in `account`.
    Mutates account (removes closed positions, creates sell settlements).
    Returns list of Trade records realized today.
    """
    all_trades: list[Trade] = []
    symbols_to_close: list[str] = []

    for symbol, pos in list(account.positions.items()):
        bar = dataset.get_bar(symbol, bar_date)
        if not bar:
            # No bar today — could be halted, delisted, or weekend. Skip.
            # Alternative: if delisted_date == bar_date, force-close at last
            # known price. For Mode A we tolerate gaps in data.
            continue

        trades, closed = step_position_one_bar(pos, bar, bar_date, exit_p, fees)

        for t in trades:
            # T+2: create pending settlement instead of immediate cash credit
            sell_gross = t.exit_price * t.shares
            sell_commission = max(sell_gross * fees.commission, fees.min_commission)
            sell_tax = sell_gross * fees.tax
            sell_proceeds = sell_gross - sell_commission - sell_tax
            settle_date = _get_settlement_date(bar_date, replay_days or [])
            account.pending_settlements.append(PendingSettlement(
                trade_date=bar_date, settlement_date=settle_date,
                side="sell", amount=sell_proceeds, symbol=symbol,
            ))

        all_trades.extend(trades)

        if closed:
            symbols_to_close.append(symbol)

    for symbol in symbols_to_close:
        del account.positions[symbol]

    return all_trades


# ═══════════════════════════════════════════════════════════════════════════════
# Metrics Engine (Phase 6a.4)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Aggregates Trade list + equity curve into BacktestMetrics.
# Computes Sharpe / Sortino / Calmar / MaxDD / ProfitFactor / Expectancy / CAGR /
# WinRate / fill_rate + per-regime breakdown.
#
# Per-regime stratification (Mode A):
#   Paper.ts uses market_risk.risk_level (green/yellow/orange/red/black) as a
#   coarse proxy. Sprint 4-2 revisit will replace with real HMM regime.
#   For now we key trades by their entry date's risk_level and group metrics.
#
# REALISM WARNINGS:
#   BacktestMetrics.realism_warnings lists Mode A deviations from production.
#   BacktestMetrics.absolute_confidence is 'relative_only' for Mode A.
#   Anyone reading a Sharpe number MUST check these fields before acting on it.
#   See memory/project_backtest_engine_design_rationale.md section 3.

MODE_B_SNAPSHOT_WITHOUT_HMM_REGIME = (
    "mode_b_snapshot_without_market_regime_state: screened on the neutral regime, "
    "not the pipeline HMM contract (snapshot sealed before NEW-1030-10)"
)

# Mode B alpha regime on a decision day with no HMM row visible before its entry open (before
# the HMM era, or a snapshot without market_regime_state). The ml-service HMM is the only regime
# owner, so the market_risk light (green..black) is never a regime; normalize_regime() read every
# light as sideways, so those days keep their weights. The neutral is the alpha framework's own
# no-regime default (normalize_regime(None), also the label of the pipeline's market_env fallback
# contract), named here instead of implied.
# One path does change: a caller-given replay_period(regime_label=...) no longer reaches the alpha
# framework on such a day. Before, it did on a day without a market_risk row (e.g. 'bull' from
# routers/backtest.py req.regime_label gave bull weights). That label is documented for the SLTP
# overlay only and still drives it; the alpha regime on these days is the neutral.
MODE_B_NO_HMM_REGIME = normalize_regime(None)
MODE_B_NO_HMM_REGIME_WARNING = "mode_b_no_hmm_regime_neutral"

# Canonical list of Mode A deviations from paper.ts (used for realism_warnings)
MODE_A_DEVIATIONS: list[str] = [
    "#1 No news sentiment bonus (pessimistic)",
    "#2 No F-Score / financials (pessimistic)",
    "#3 No PTT/Anue buzz (pessimistic)",
    "#4 No industry RRG rotation bonus (pessimistic)",
    "#5 No 處置股 filter (optimistic)",
    "#6 No ADX / liquidity tier filter (optimistic)",
    "#7 ml_confidence=0.5 placeholder (slightly pessimistic Kelly)",
    "#8 signal_tier=0.35 HOLD placeholder (neutral)",
    "#9 Correlation dedup uses daily close-return graph, not intraday tick correlation (neutral/conservative)",
    "#10 DebateVerdict treated as APPROVE (optimistic)",
    "#11 ml_stop/target synthesized from ATR × sltp (neutral — this is the search target)",
    "#12 Limit fill simplified to low<=limit (pessimistic — no polling)",
    "#13 Kelly confidence=0.60 hardcode (neutral with #7)",
    "#14 Layer 3 ML SELL signal skipped (optimistic)",
    "#15 No intraday tick-level trailing updates (optimistic — close-only)",
]


@dataclass
class BacktestMetrics:
    """
    Full metrics output from a replay_period() run.

    ⚠️ READ BEFORE ACTING: always check `absolute_confidence` and
    `realism_warnings` before interpreting Sharpe/MaxDD as production predictions.
    See memory/project_backtest_engine_design_rationale.md §3.
    """
    # Identification
    mode: str = "A"                              # 'A' or 'B'
    start_date: str = ""
    end_date: str = ""
    initial_capital: float = 0.0
    final_equity: float = 0.0
    corporate_rounding_assumptions: list[dict] = field(default_factory=list)
    corporate_subscription_assumptions: list[dict] = field(default_factory=list)

    # Core return metrics
    total_return: float = 0.0                    # (final / initial) - 1
    cagr: Optional[float] = None
    sharpe: Optional[float] = None
    sortino: Optional[float] = None
    calmar: Optional[float] = None
    max_drawdown: float = 0.0                    # positive fraction (0.15 = 15%)
    max_drawdown_date: str = ""

    # Trade statistics
    total_trades: int = 0
    wins: int = 0
    losses: int = 0
    win_rate: float = 0.0
    gross_profit: float = 0.0                    # sum of winning profit_ratio
    gross_loss: float = 0.0                      # absolute sum of losing profit_ratio
    profit_factor: float = 0.0                   # gross_profit / gross_loss
    expectancy: float = 0.0                      # (avg_win × win_rate) - (avg_loss × loss_rate)
    avg_holding_days: float = 0.0

    # Entry funnel
    candidates_generated: int = 0                # sum of has_buy_signal=1 across days
    entry_attempts: int = 0                      # EntryAttempt count
    entries_filled: int = 0                      # status='filled' count
    fill_rate: float = 0.0                       # entries_filled / entry_attempts
    # Preserve legacy candidate conversion for existing consumers.
    execution_attempts: int = 0
    execution_fill_rate: Optional[float] = None
    execution_data_missing: int = 0
    execution_data_issues: list[dict] = field(default_factory=list)
    candidate_conversion_rate: float = 0.0
    skip_reasons: dict[str, int] = field(default_factory=dict)  # status → count

    # Exit distribution
    exit_distribution: dict[str, int] = field(default_factory=dict)  # reason category → count

    # Per-regime breakdown (key = risk_level: green/yellow/orange/red/black)
    per_regime: dict[str, dict] = field(default_factory=dict)

    # Realism safeguards (Mode A critical)
    realism_warnings: list[str] = field(default_factory=list)
    absolute_confidence: str = "relative_only"   # 'relative_only' | 'moderate' | 'high'
    sanity_flags: list[str] = field(default_factory=list)

    # Raw data for downstream analysis
    equity_curve: list[tuple[str, float]] = field(default_factory=list)  # (date, equity)
    trades: list[Trade] = field(default_factory=list)
    partition_returns: list[float] = field(default_factory=list)


# ─────────────────────────────────────────────────────────────────────────────
# Metric helpers
# ─────────────────────────────────────────────────────────────────────────────

def _exit_category(reason: str) -> str:
    """Bucket exit reasons into coarse categories for distribution display."""
    if "HardStop" in reason or "GapHardStop" in reason:
        return "HardStop"
    if "GapStop" in reason or "Trail/InitStop" in reason:
        return "TrailStop"
    if "TP2" in reason:
        return "TP2"
    if "TP1" in reason:
        return "TP1"
    if "TimeStop" in reason:
        return "TimeStop"
    if "ML_SELL" in reason:
        return "ML_SELL"
    return "Other"


def _safe_stdev(values: list[float]) -> float:
    """Population stdev with guard against <2 samples."""
    if len(values) < 2:
        return 0.0
    return float(np.std(values, ddof=1))


def _compute_sharpe(returns: list[float], periods_per_year: int = 250) -> Optional[float]:
    """Annualized Sharpe from trade-level returns (assumes rf=0)."""
    if len(returns) < 2:
        return None
    mean_r = float(np.mean(returns))
    std_r = _safe_stdev(returns)
    if std_r <= 0:
        return None
    n = min(len(returns), periods_per_year)
    return (mean_r / std_r) * math.sqrt(n)


def _compute_sortino(returns: list[float], periods_per_year: int = 250) -> Optional[float]:
    """Annualized Sortino (downside deviation only)."""
    if len(returns) < 2:
        return None
    downside = [r for r in returns if r < 0]
    if len(downside) < 2:
        return None
    mean_r = float(np.mean(returns))
    ds_std = _safe_stdev(downside)
    if ds_std <= 0:
        return None
    n = min(len(returns), periods_per_year)
    return (mean_r / ds_std) * math.sqrt(n)


def _compute_max_drawdown(equity_curve: list[tuple[str, float]], *, initial_equity: float) -> tuple[float, str]:
    """
    Returns (max_drawdown_fraction, date_of_trough).
    max_drawdown is positive (0.15 = 15% drawdown).
    """
    if isinstance(initial_equity, bool) or not math.isfinite(initial_equity) or initial_equity <= 0:
        raise ValueError('backtest_drawdown_invalid_initial_equity')
    if not equity_curve:
        return 0.0, ""
    # The opening account is the first high-water mark. Starting from the first
    # close silently forgives that session's transaction costs or market loss.
    peak = initial_equity
    max_dd = 0.0
    max_dd_date = ""
    for date, equity in equity_curve:
        if isinstance(equity, bool) or not math.isfinite(equity) or equity < 0:
            raise ValueError('backtest_drawdown_invalid_nav:' + date)
        if equity > peak:
            peak = equity
        if peak > 0:
            dd = (peak - equity) / peak
            if dd > max_dd:
                max_dd = dd
                max_dd_date = date
    return max_dd, max_dd_date


def _compute_cagr(initial: float, final: float, start: str, end: str) -> Optional[float]:
    """Compound annual growth rate."""
    if initial <= 0 or final <= 0:
        return None
    try:
        d1 = datetime.strptime(start[:10], "%Y-%m-%d")
        d2 = datetime.strptime(end[:10], "%Y-%m-%d")
        years = max((d2 - d1).days / 365.25, 0.1)
    except (ValueError, TypeError):
        return None
    return (final / initial) ** (1 / years) - 1


def compute_trade_partition_returns(
    trades: list[Trade],
    n_partitions: int = 6,
) -> list[float]:
    """Time-ordered compound trade returns for CSCV/PBO candidate comparison."""
    if n_partitions <= 0:
        raise ValueError("n_partitions must be positive")
    if not trades:
        return [0.0 for _ in range(n_partitions)]

    sorted_trades = sorted(
        trades,
        key=lambda t: (str(t.exit_date or ""), str(t.entry_date or ""), str(t.symbol or "")),
    )
    buckets: list[list[float]] = [[] for _ in range(n_partitions)]
    total = len(sorted_trades)
    for idx, trade in enumerate(sorted_trades):
        bucket_idx = min((idx * n_partitions) // total, n_partitions - 1)
        buckets[bucket_idx].append(float(trade.profit_ratio or 0.0))

    out: list[float] = []
    for bucket in buckets:
        equity = 1.0
        for ret in bucket:
            equity *= 1.0 + ret
        out.append(round(equity - 1.0, 10))
    return out


def _apply_sanity_flags(m: BacktestMetrics) -> None:
    """
    Realism guard: flag Optuna-dangerous results so callers can reject them.
    Modifies metrics.sanity_flags in place.
    """
    if m.sharpe is not None and m.sharpe > 3.0:
        m.sanity_flags.append(
            f"sharpe={m.sharpe:.2f} > 3.0 — likely overfit, reject for Optuna"
        )
    if m.total_trades < 30:
        m.sanity_flags.append(
            f"n_trades={m.total_trades} < 30 — bootstrap CI too wide, use with caution"
        )
    if 0 < m.max_drawdown < 0.02:
        m.sanity_flags.append(
            f"max_dd={m.max_drawdown:.3f} < 2% — unrealistically low, check data"
        )
    if m.fill_rate > 0 and m.fill_rate < 0.10:
        m.sanity_flags.append(
            f"fill_rate={m.fill_rate:.2f} < 10% — Mode A limit fills rejected most"
        )


# ─────────────────────────────────────────────────────────────────────────────
# Main metrics computation
# ─────────────────────────────────────────────────────────────────────────────

def compute_metrics(
    trades: list[Trade],
    equity_curve: list[tuple[str, float]],
    entry_attempts: list[EntryAttempt],
    initial_capital: float,
    start_date: str,
    end_date: str,
    mode: str = "A",
    regime_by_date: Optional[dict[str, str]] = None,
) -> BacktestMetrics:
    """
    Aggregate backtest outputs into BacktestMetrics.

    Args:
        trades: list of realized Trade records from step_all_positions
        equity_curve: list of (date, total_equity) snapshots per day
        entry_attempts: EntryAttempt list from simulate_entries_for_date
        initial_capital: starting cash
        start_date / end_date: backtest timerange
        mode: 'A' (rule-based) or 'B' (walk-forward ML) — sets realism warnings
        regime_by_date: optional map date → risk_level for per-regime breakdown
    """
    m = BacktestMetrics(
        mode=mode,
        start_date=start_date,
        end_date=end_date,
        initial_capital=initial_capital,
        final_equity=equity_curve[-1][1] if equity_curve else initial_capital,
        equity_curve=equity_curve,
        trades=trades,
    )

    # Realism warnings (Mode A critical)
    if mode == "A":
        m.realism_warnings = list(MODE_A_DEVIATIONS)
        m.absolute_confidence = "relative_only"
    elif mode == "B":
        # Mode B fixes #7, 8, 11, 13, 14 — keep the rest
        fixed = {"#7", "#8", "#11", "#13", "#14"}
        m.realism_warnings = [
            w for w in MODE_A_DEVIATIONS
            if not any(w.startswith(f) for f in fixed)
        ]
        m.absolute_confidence = "moderate"

    # Total return & CAGR
    m.total_return = (m.final_equity / initial_capital) - 1 if initial_capital > 0 else 0.0
    m.cagr = _compute_cagr(initial_capital, m.final_equity, start_date, end_date)

    # Trade stats
    m.total_trades = len(trades)
    if trades:
        wins = [t for t in trades if t.profit_ratio > 0]
        losses = [t for t in trades if t.profit_ratio <= 0]
        m.wins = len(wins)
        m.losses = len(losses)
        m.win_rate = m.wins / m.total_trades

        m.gross_profit = sum(t.profit_ratio for t in wins)
        m.gross_loss = abs(sum(t.profit_ratio for t in losses))
        m.profit_factor = m.gross_profit / m.gross_loss if m.gross_loss > 0 else 0.0

        avg_win = m.gross_profit / m.wins if m.wins > 0 else 0
        avg_loss = m.gross_loss / m.losses if m.losses > 0 else 0
        m.expectancy = avg_win * m.win_rate - avg_loss * (1 - m.win_rate)

        m.avg_holding_days = float(np.mean([t.days_held for t in trades]))

        returns = [t.profit_ratio for t in trades]
        m.sharpe = _compute_sharpe(returns)
        m.sortino = _compute_sortino(returns)

    # Max drawdown
    m.max_drawdown, m.max_drawdown_date = _compute_max_drawdown(
        equity_curve, initial_equity=initial_capital)

    # Calmar
    if m.cagr is not None and m.max_drawdown > 0:
        m.calmar = m.cagr / m.max_drawdown

    # Entry funnel
    m.entry_attempts = len(entry_attempts)
    m.entries_filled = sum(1 for a in entry_attempts if a.status == "filled")
    m.fill_rate = m.entries_filled / m.entry_attempts if m.entry_attempts > 0 else 0.0
    m.candidate_conversion_rate = m.fill_rate
    m.execution_data_missing = sum(a.execution_data_missing for a in entry_attempts)
    m.execution_data_issues = [
        {'symbol': a.symbol, 'decision_date': a.decision_date, 'entry_date': a.entry_date,
         'missing_fields': list(a.missing_execution_fields), 'reason': a.reason,
         'source_cause': 'unverified_requires_source_audit'}
        for a in entry_attempts if a.execution_data_missing
    ]
    m.execution_attempts = sum(
        a.status in {"filled", "no_fill"} and not a.execution_data_missing
        for a in entry_attempts
    )
    m.execution_fill_rate = (
        m.entries_filled / m.execution_attempts if m.execution_attempts else None
    )
    m.candidates_generated = len([a for a in entry_attempts if a.status != "skipped_industry"])

    skip_counts: dict[str, int] = {}
    for a in entry_attempts:
        skip_counts[a.status] = skip_counts.get(a.status, 0) + 1
    m.skip_reasons = skip_counts

    # Exit distribution
    exit_counts: dict[str, int] = {}
    for t in trades:
        cat = _exit_category(t.exit_reason)
        exit_counts[cat] = exit_counts.get(cat, 0) + 1
    m.exit_distribution = exit_counts

    # Per-regime stratification (Mode A uses market_risk.risk_level proxy)
    if regime_by_date and trades:
        regime_trades: dict[str, list[Trade]] = {}
        for t in trades:
            r = regime_by_date.get(t.entry_date, "unknown")
            # Downstream regime-block Monte Carlo consumes this same lineage.
            # Keep per-trade and aggregate regime ownership identical.
            t.entry_regime = r
            regime_trades.setdefault(r, []).append(t)

        for regime, r_trades in regime_trades.items():
            r_wins = [t for t in r_trades if t.profit_ratio > 0]
            r_returns = [t.profit_ratio for t in r_trades]
            m.per_regime[regime] = {
                "n_trades": len(r_trades),
                "win_rate": len(r_wins) / len(r_trades) if r_trades else 0,
                "avg_return": float(np.mean(r_returns)) if r_returns else 0,
                "sharpe": _compute_sharpe(r_returns),
                "total_pnl": sum(t.profit_amount for t in r_trades),
            }

    # Sanity flags (reject overfit Optuna trials)
    _apply_sanity_flags(m)
    m.partition_returns = compute_trade_partition_returns(trades)

    return m


def build_regime_map(dataset: BacktestDataset) -> dict[str, str]:
    """
    Build date → risk_level map from dataset.market_risk.
    Used as Mode A regime proxy (Sprint 4-2 revisit will replace with HMM).
    """
    out: dict[str, str] = {}
    if dataset.market_risk.is_empty():
        return out
    for row in dataset.market_risk.iter_rows(named=True):
        level = row.get("risk_level") or "unknown"
        out[str(row["date"])] = str(level)
    return out


# ═══════════════════════════════════════════════════════════════════════════════
# Bootstrap CI & Walk-forward Helpers (Phase 6a.5)
# ═══════════════════════════════════════════════════════════════════════════════
#
# Two primitives that downstream Optuna callers must use to stay honest about
# small-sample noise and in-sample overfitting.
#
# bootstrap_metric(): resample trades with replacement → confidence interval.
#   Required because Mode A realism caveats mean single-point estimates are
#   meaningless. Always report (mean, ci_low, ci_high) tuples.
#
# walk_forward(): split timerange into rolling train/test windows.
#   Required because any Optuna search that trains and tests on the same range
#   is by definition overfit. The Optuna driver (Sprint 5) is expected to:
#     1. Call walk_forward(start, end, train_days, test_days) → list of windows
#     2. For each window: optimize params on train_range, evaluate on test_range
#     3. Report test_range metrics (not train_range) as the Optuna objective
#     4. Average test metrics across windows for final params selection

from typing import Callable


@dataclass
class BootstrapCI:
    """Confidence interval estimate from bootstrap resampling."""
    mean: float
    ci_low: float
    ci_high: float
    n_bootstrap: int
    confidence: float       # e.g. 0.90 = 90% CI
    sample_size: int        # len(trades) used as input


def bootstrap_metric(
    trades: list[Trade],
    metric_fn: Callable[[list[Trade]], Optional[float]],
    n_bootstrap: int = 1000,
    confidence: float = 0.90,
    seed: Optional[int] = None,
) -> Optional[BootstrapCI]:
    """
    Estimate confidence interval of a metric by resampling trades with replacement.

    Args:
        trades:       input trade list (sample_size = len(trades))
        metric_fn:    callable that takes list[Trade] and returns a scalar
                      (or None if undefined for that sample)
        n_bootstrap:  number of resamples (default 1000, paper.ts convention)
        confidence:   e.g. 0.90 → returns (5th, 95th) percentiles
        seed:         optional RNG seed for deterministic Optuna replays

    Returns:
        BootstrapCI, or None if fewer than 2 trades (CI undefined).

    Example:
        >>> ci = bootstrap_metric(
        ...     trades,
        ...     lambda ts: _compute_sharpe([t.profit_ratio for t in ts]),
        ...     n_bootstrap=1000,
        ... )
        >>> print(f"sharpe = {ci.mean:.2f} [{ci.ci_low:.2f}, {ci.ci_high:.2f}]")
    """
    n = len(trades)
    if n < 2:
        return None

    rng = np.random.default_rng(seed)
    samples: list[float] = []

    for _ in range(n_bootstrap):
        idx = rng.integers(0, n, size=n)
        resampled = [trades[i] for i in idx]
        val = metric_fn(resampled)
        if val is not None and not math.isnan(val) and not math.isinf(val):
            samples.append(float(val))

    if len(samples) < 2:
        return None

    alpha = 1 - confidence
    lo_pct = (alpha / 2) * 100
    hi_pct = (1 - alpha / 2) * 100
    return BootstrapCI(
        mean=float(np.mean(samples)),
        ci_low=float(np.percentile(samples, lo_pct)),
        ci_high=float(np.percentile(samples, hi_pct)),
        n_bootstrap=n_bootstrap,
        confidence=confidence,
        sample_size=n,
    )


# ── Convenience wrappers for common metrics ─────────────────────────────────

def bootstrap_sharpe(
    trades: list[Trade], n_bootstrap: int = 1000, seed: Optional[int] = None
) -> Optional[BootstrapCI]:
    """Bootstrap CI for annualized Sharpe ratio from trade returns."""
    return bootstrap_metric(
        trades,
        lambda ts: _compute_sharpe([t.profit_ratio for t in ts]),
        n_bootstrap=n_bootstrap,
        seed=seed,
    )


def bootstrap_profit_factor(
    trades: list[Trade], n_bootstrap: int = 1000, seed: Optional[int] = None
) -> Optional[BootstrapCI]:
    """Bootstrap CI for profit factor (gross_profit / gross_loss)."""
    def _pf(ts: list[Trade]) -> Optional[float]:
        wins = [t.profit_ratio for t in ts if t.profit_ratio > 0]
        losses = [abs(t.profit_ratio) for t in ts if t.profit_ratio <= 0]
        gp = sum(wins)
        gl = sum(losses)
        if gl <= 0:
            return None  # undefined
        return gp / gl
    return bootstrap_metric(trades, _pf, n_bootstrap=n_bootstrap, seed=seed)


def bootstrap_win_rate(
    trades: list[Trade], n_bootstrap: int = 1000, seed: Optional[int] = None
) -> Optional[BootstrapCI]:
    """Bootstrap CI for win rate."""
    return bootstrap_metric(
        trades,
        lambda ts: len([t for t in ts if t.profit_ratio > 0]) / len(ts) if ts else None,
        n_bootstrap=n_bootstrap,
        seed=seed,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Walk-forward window generation
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class WalkForwardWindow:
    """Single rolling window for walk-forward validation."""
    window_id: int
    train_start: str
    train_end: str
    test_start: str
    test_end: str


def walk_forward_windows(
    trading_days: list[str],
    train_window_days: int = 60,
    test_window_days: int = 30,
    step_days: Optional[int] = None,
) -> list[WalkForwardWindow]:
    """
    Generate rolling train/test windows for walk-forward backtest.

    Windows are aligned to actual trading days (not calendar days), so for a
    60-day train window we take 60 *trading* days ≈ 12 calendar weeks.

    Args:
        trading_days:       sorted list of trading day strings (use dataset.trading_days)
        train_window_days:  number of trading days per training fold
        test_window_days:   number of trading days per OOS test fold
        step_days:          how many days to advance between windows
                            (default = test_window_days → non-overlapping test folds)

    Returns:
        list of WalkForwardWindow, empty if timerange is too short.

    Example (2-year data, default params):
      ~500 trading days, train=60, test=30, step=30
      → ~(500 - 60 - 30) / 30 + 1 ≈ 14 windows

    Usage (Sprint 5 Optuna driver):
        windows = walk_forward_windows(dataset.trading_days)
        oos_metrics = []
        for w in windows:
            best_params = optuna_search(dataset, w.train_start, w.train_end)
            m = replay_period(dataset, w.test_start, w.test_end, best_params)
            oos_metrics.append(m)
        # Final: average test Sharpe across all windows
    """
    if step_days is None:
        step_days = test_window_days

    n = len(trading_days)
    min_required = train_window_days + test_window_days
    if n < min_required:
        return []

    windows: list[WalkForwardWindow] = []
    window_id = 0
    i = 0
    while i + min_required <= n:
        train_start = trading_days[i]
        train_end = trading_days[i + train_window_days - 1]
        test_start = trading_days[i + train_window_days]
        test_end = trading_days[i + train_window_days + test_window_days - 1]

        windows.append(WalkForwardWindow(
            window_id=window_id,
            train_start=train_start,
            train_end=train_end,
            test_start=test_start,
            test_end=test_end,
        ))
        window_id += 1
        i += step_days

    return windows


# ═══════════════════════════════════════════════════════════════════════════════
# replay_period — Main Entrypoint (Phase 6a.6)
# ═══════════════════════════════════════════════════════════════════════════════
#
# The main loop that glues all primitives together.
#
# Daily sequence (mirrors paper.ts timing):
#   Day T open:     exit sweep on all existing positions using T's OHLC
#                   (catches overnight gap downs + intraday stop hits)
#   Day T open:     fill limit orders from T-1's screener candidates
#                   (morning setup → intraday fills)
#   Day T close:    mark-to-market equity snapshot for equity_curve
#   Day T close:    run screener for T+1 candidates
#
# Note the one-day offset between decision and entry:
#   Day T-1 close → screener picks candidates
#   Day T open    → limit orders attempt fill
#   This matches paper.ts setupMorningPendingBuys on day T reading daily_recommendations
#   written by runBottomUpScreener on T-1 evening.


def _valuation_price(dataset: BacktestDataset, symbol: str, date: str) -> float:
    """No cost-price substitution for an unobserved market valuation.

    A missing bar is not evidence of a trading halt. Halt valuation requires
    an independently sourced mark; it cannot be inferred from a data gap.
    """
    bar = dataset.get_bar(symbol, date)
    raw = bar.get('close') if bar else None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = math.nan
    if isinstance(raw, bool) or not math.isfinite(value) or value <= 0:
        raise ValueError(f'backtest_valuation_price_missing:{symbol}:{date}')
    return value


def _mark_to_market(account: AccountState, dataset: BacktestDataset, date: str) -> float:
    """
    Compute total portfolio value = cash + unrealized position value at date's close.

    Missing prices invalidate the NAV; original cost is not a market mark.
    """
    # T+2 settlement changes buying power, not economic NAV.  A pending buy is
    # a payable and a pending sell is a receivable; omitting either creates an
    # artificial equity spike or near-100% drawdown around every settlement.
    total = account.settlement_adjusted_cash
    for symbol, pos in account.positions.items():
        close = _valuation_price(dataset, symbol, date)
        total += close * pos.shares
    from services.backtest_corporate_accounting import receivables_value
    total += receivables_value(account, lambda symbol: _valuation_price(dataset, symbol, date))
    return total


def _apply_daily_corporate(account: AccountState, dataset: BacktestDataset, day: str, *, research_cash_mode=None, research_subscription_policy=None) -> None:
    from services.backtest_corporate_accounting import apply_corporate_session
    snapshot = getattr(dataset, 'corporate_sources', {}).get(day)
    if snapshot and snapshot.get('schema_version') == 'research-corporate-history-v1':
        from services.research_corporate_history import account_history_snapshot
        required = set(account.positions) | {r['symbol'] for r in account.corporate_receivables.values()}
        snapshot = account_history_snapshot(snapshot, required,
            outstanding_action_ids=account.corporate_receivables)
    previous_closes = {}
    if snapshot:
        symbols = {a['symbol'] for a in snapshot['actions'] if a['ex_date'] == day} & set(account.positions)
        for symbol in symbols:
            hist = dataset.get_price_history(symbol, _date_add(day, -1), 1)
            if not hist.is_empty():
                previous_closes[symbol] = hist['close'][-1]
    apply_corporate_session(account, snapshot, day, previous_closes, research_cash_mode=research_cash_mode,
        research_subscription_policy=research_subscription_policy)


def _get_settlement_date(trade_date: str, trading_days: list[str]) -> str:
    """T+2 using the trading_days list (already excludes weekends/holidays)."""
    try:
        idx = trading_days.index(trade_date)
        if idx + 2 < len(trading_days):
            return trading_days[idx + 2]
    except ValueError:
        pass
    # Fallback: +4 calendar days (conservative)
    from datetime import datetime, timedelta
    d = datetime.strptime(trade_date, "%Y-%m-%d") + timedelta(days=4)
    return d.strftime("%Y-%m-%d")


def replay_period(
    dataset: BacktestDataset,
    start_date: str,
    end_date: str,
    params: dict,
    initial_capital: float = 1_000_000,
    mode: str = "A",
    verbose: bool = False,
    regime_label: Optional[str] = None,
    decision_observer=None,
) -> BacktestMetrics:
    """
    Full Mode A rule-based backtest replay over [start_date, end_date].

    Args:
        dataset:          preloaded BacktestDataset (call BacktestDataset.load_from_d1
                          yourself or use replay_period_loading wrapper)
        start_date:       'YYYY-MM-DD' inclusive start of replay
        end_date:         'YYYY-MM-DD' inclusive end of replay
        params:           trading:config shape dict (KV JSON or equivalent).
                          All sub-sections optional — missing sub-sections use
                          dataclass defaults matching production Worker KV defaults.
                          Expected keys: screener, ranking, position, sltp, exit, fees.
                          Required: positionRiskDistribution (the trading:risk_config
                          position contract, services.position_risk_owner); without it
                          the replay raises PositionRiskContractMissing.
        initial_capital:  starting cash (default 1M TWD)
        mode:             'A' for Mode A (rule-based) or 'B' for Mode B (walk-forward ML)
        verbose:          log per-day progress if True

    Returns:
        BacktestMetrics with realism_warnings + sanity_flags populated.
        Trade list + equity curve included for downstream bootstrap_metric.

    ⚠️ READ THIS BEFORE USING THE RESULT:
    Mode A Sharpe is unreliable as absolute production prediction (±0.3~0.8
    deviation from real Sharpe). Use only for RELATIVE comparisons between
    parameter sets. See BacktestMetrics.realism_warnings + sanity_flags +
    memory/project_backtest_engine_design_rationale.md section 3.
    """
    # ── Build typed params from dict (with defaults for missing sections) ──
    screener_p = ScreenerParams.from_trading_config(params)
    ranking_p = RankingParams.from_trading_config(params)
    pos_p = PositionSizeParams.from_trading_config(params)
    # #28b T2.4 (2026-04-21): optional regime_label applies sltp_per_regime overlay
    sltp_p = SLTPParams.from_trading_config(params, regime_label=regime_label)
    exit_p = ExitParams.from_trading_config(params)
    fees_p = FeeParams.from_trading_config(params)

    # ── Filter dataset trading days to requested range ─────────────────────
    replay_days = [
        d for d in dataset.trading_days if start_date <= d <= end_date
    ]
    if not replay_days:
        logger.warning(
            f"[BacktestEngine] No trading days in range {start_date}~{end_date}"
        )
        return BacktestMetrics(
            mode=mode,
            start_date=start_date,
            end_date=end_date,
            initial_capital=initial_capital,
            final_equity=initial_capital,
            realism_warnings=list(MODE_A_DEVIATIONS) if mode == "A" else [],
            absolute_confidence="relative_only" if mode == "A" else "moderate",
            sanity_flags=["No trading days in replay range"],
        )

    logger.info(
        f"[BacktestEngine] replay {replay_days[0]}~{replay_days[-1]} "
        f"({len(replay_days)} days) mode={mode}"
    )

    # ── 2026-04-20 #31 Mode B: load historical ML predictions cache ───────
    # Mode B reads ensemble-row direction_accuracy to derive real per-(symbol, date)
    # confidence (Kelly sizing input; no entry gate). Mode A keeps ml_conf_placeholder.
    ml_cache: Optional[MLPredictionsCache] = None
    circuit_cfg_b: Optional[dict] = None   # #28 P2: shared across days
    from services.backtest_state import (
        BacktestMarketState, compute_drawdown_30d,
        compute_profit_factor, get_prev_night_drop,
    )
    market_state: Optional[BacktestMarketState] = None

    if mode == "B":
        circuit_cfg_b = (params or {}).get("circuit", {}) or {}
        if dataset.replay_frames is not None:
            from services.backtest_snapshot_state import frozen_mode_b
            # Verified outcomes stay part of the sealed input contract; the replay no
            # longer reads them (the accuracy raise only moved Paper's unused threshold).
            ml_cache, market_state, _verified = frozen_mode_b(dataset)
        else:
            # Fail closed on source errors: Mode A cannot be labeled Mode B.
            ml_cache = MLPredictionsCache.load_from_d1(start_date, end_date)
            if ml_cache._n == 0:
                raise ValueError('backtest_mode_b_predictions_empty')
            market_state = BacktestMarketState(start_date, end_date)

    # ── Initialize state ───────────────────────────────────────────────────
    account = AccountState(
        cash=initial_capital,
        initial_capital=initial_capital,
    )

    all_trades: list[Trade] = []
    all_attempts: list[EntryAttempt] = []
    equity_curve: list[tuple[str, float]] = []

    # Candidates decided at the PREVIOUS trading day's close
    prev_decision_date: Optional[str] = None
    prev_candidates: list[Candidate] = []
    # Mode B decision days screened on MODE_B_NO_HMM_REGIME (no HMM visible before the open)
    no_hmm_regime_days: list[str] = []

    # ── Main daily loop ────────────────────────────────────────────────────
    for i, day in enumerate(replay_days):
        attempts = []
        # Step 0: T+2 settle matured settlements
        account.settle_matured(day)
        # Per key: an explicit params choice wins over the dataset's research default.
        accounting = {**(getattr(dataset, 'research_accounting', None) or {}),
                      **(params.get('researchAccounting') or {})}
        _apply_daily_corporate(account, dataset, day,
            research_cash_mode=accounting.get('cashRoundingMode'),
            research_subscription_policy=accounting.get('subscriptionPolicy'))

        # Step 1: exit sweep on existing positions
        trades_today = step_all_positions(account, dataset, day, exit_p, fees_p, replay_days)
        all_trades.extend(trades_today)

        # Step 2: attempt entries from prev day's candidates (T-1 → T fill)
        if prev_candidates and prev_decision_date is not None:
            # 2026-04-20 #28 P2: per-day rolling drawdown for the Mode B halt and
            # position scale, from the equity curve already in memory.
            current_dd_b: Optional[float] = None
            if mode == "B" and circuit_cfg_b is not None:
                current_dd_b = compute_drawdown_30d(equity_curve, day, window_days=30)

            attempts = simulate_entries_for_date(
                dataset=dataset,
                decision_date=prev_decision_date,
                entry_date=day,
                candidates=prev_candidates,
                account=account,
                pos=pos_p,
                sltp=sltp_p,
                fees=fees_p,
                replay_days=replay_days,
                # 2026-04-20 #31 Mode B
                ml_predictions=ml_cache,
                # 2026-04-20 #28 P2 circuit breakers (halt + drawdown scale)
                circuit_cfg=circuit_cfg_b,
                current_drawdown_30d=current_dd_b,
                l2_formula_cfg=(params or {}).get("L2_formula") if mode == "B" else None,
                # 2026-04-20 #28 P4 opt-in medium scale (no SL/TP add, Wei 10/30 B; bullAlignmentThreshold retired, Card #939)
                risk_level=(
                    market_state.get_risk(prev_decision_date).risk_level
                    if (mode == "B" and market_state is not None and market_state.get_risk(prev_decision_date))
                    else None
                ),
                # 2026-04-20 #28 P5 night drop + PF quality blend
                prev_night_drop=(
                    get_prev_night_drop(market_state, day, lookback_days=3)
                    if (mode == "B" and market_state is not None)
                    else None
                ),
                pf_30d=(
                    compute_profit_factor(all_trades, day, window_days=30, min_trades=5)
                    if mode == "B" and circuit_cfg_b is not None else None
                ),
                pf_90d=(
                    compute_profit_factor(all_trades, day, window_days=90, min_trades=10)
                    if mode == "B" and circuit_cfg_b is not None else None
                ),
                position_risk_distribution_cfg=position_risk_contract(params),
                correlation_dedup_cfg=(
                    (params or {}).get("correlationDedup")
                    or (params or {}).get("correlation_dedup")
                ),
            )
            all_attempts.extend(attempts)

        # Step 3: mark-to-market equity snapshot at today's close
        equity = _mark_to_market(account, dataset, day)
        equity_curve.append((day, equity))

        # Step 4: run screener at today's close → tomorrow's candidates
        # (Skip on the last day since there's no T+1 to enter on)
        if i < len(replay_days) - 1:
            # The pipeline hands the alpha framework the HMM contract (family +
            # surface, daily_pipeline_v2.node_recommend) for that day only, as
            # marketScreener's screener_regime_pit_unavailable gate requires; before
            # the HMM era the replay uses the named neutral regime, never the risk light.
            hmm_contract = (market_state.hmm_regime_contract(day, replay_days[i + 1])
                            if mode == "B" and market_state is not None else None)
            if (hmm_contract is None and mode == "B" and market_state is not None
                    and market_state.in_hmm_era(day, replay_days[i + 1])):
                # The pipeline refuses to recommend without a regime contract.
                logger.warning("[replay] no HMM regime contract for %s: no candidates", day)
                prev_candidates = []
            else:
                if hmm_contract:
                    day_regime, day_surface = hmm_contract["alpha_regime"], hmm_contract["regime_surface"]
                elif mode == "B" and market_state is not None:
                    day_regime, day_surface = MODE_B_NO_HMM_REGIME, None
                    no_hmm_regime_days.append(day)
                else:
                    day_regime, day_surface = regime_label, None
                prev_candidates = replay_screener_for_date(
                    dataset=dataset,
                    date=day,
                    screener=screener_p,
                    ranking=ranking_p,
                    alpha_policy=(params or {}).get("alphaFramework") or (params or {}).get("alpha_framework"),
                    regime_label=day_regime,
                    regime_surface=day_surface,
                )
            prev_decision_date = day

        if decision_observer is not None:
            # Capture before artificial terminal liquidation. The audit excludes
            # the terminal date so prefix truncation cannot masquerade as leakage.
            from dataclasses import asdict
            decision_observer({'date': day,
                'candidates': [asdict(c) for c in prev_candidates] if i < len(replay_days)-1 else [],
                'entries': [asdict(a) for a in attempts], 'exits': [asdict(t) for t in trades_today],
                'cash': account.cash, 'equity': equity,
                'positions': {symbol: asdict(position) for symbol, position in sorted(account.positions.items())}})

        if verbose and (i + 1) % 20 == 0:
            logger.info(
                f"[BacktestEngine]   day {i + 1}/{len(replay_days)} ({day}) "
                f"positions={len(account.positions)} cash={account.cash:.0f} "
                f"trades={len(all_trades)}"
            )

    # ── Close any still-open positions at final day's close (forced exit) ──
    if account.positions:
        final_day = replay_days[-1]
        logger.info(
            f"[BacktestEngine] Force-closing {len(account.positions)} "
            f"open positions at {final_day}"
        )
        for symbol in list(account.positions.keys()):
            pos = account.positions[symbol]
            close = _valuation_price(dataset, symbol, final_day)
            sell_px = apply_slippage(close, "sell", 1)
            pr, pa = _calc_sell_net(sell_px, pos.shares, pos.cost_basis, fees_p)
            all_trades.append(Trade(
                symbol=pos.symbol,
                industry=pos.industry,
                entry_date=pos.entry_date,
                exit_date=final_day,
                entry_price=pos.cost_basis,
                exit_price=sell_px,
                shares=pos.shares,
                profit_ratio=pr,
                profit_amount=pa,
                exit_reason=f"ForcedClose @ {sell_px:.1f} ({pr * 100:.1f}%)",
                days_held=_date_diff(pos.entry_date, final_day),
                entry_regime=pos.entry_regime,
            ))
            sell_gross = sell_px * pos.shares
            sell_commission = max(sell_gross * fees_p.commission, fees_p.min_commission)
            sell_tax = sell_gross * fees_p.tax
            account.cash += sell_gross - sell_commission - sell_tax  # direct settle at backtest end
            del account.positions[symbol]

        # Settle all remaining pending settlements at backtest end
        account.settle_matured("9999-12-31")

        # Update final equity snapshot post-force-close
        if equity_curve:
            equity_curve[-1] = (final_day, _mark_to_market(account, dataset, final_day))

    # ── Compute final metrics ──────────────────────────────────────────────
    regime_map = build_regime_map(dataset)
    metrics = compute_metrics(
        trades=all_trades,
        equity_curve=equity_curve,
        entry_attempts=all_attempts,
        initial_capital=initial_capital,
        start_date=replay_days[0],
        end_date=replay_days[-1],
        mode=mode,
        regime_by_date=regime_map,
    )

    metrics.corporate_rounding_assumptions = account.corporate_rounding_assumptions
    metrics.corporate_subscription_assumptions = account.corporate_subscription_assumptions
    if mode == "B" and getattr(market_state, "regime_component_missing", False):
        # A snapshot sealed before the HMM component existed: every day screened on the
        # neutral regime (the pre-HMM-era path), not on the pipeline HMM contract.
        metrics.realism_warnings.append(MODE_B_SNAPSHOT_WITHOUT_HMM_REGIME)
    if no_hmm_regime_days:
        metrics.realism_warnings.append(
            f"{MODE_B_NO_HMM_REGIME_WARNING}: {len(no_hmm_regime_days)}/{len(replay_days) - 1} decision days "
            f"({no_hmm_regime_days[0]}..{no_hmm_regime_days[-1]}) had no HMM regime visible before the "
            f"entry open; the alpha framework used {MODE_B_NO_HMM_REGIME} weights")
    logger.info(
        f"[BacktestEngine] Done: trades={metrics.total_trades} "
        f"sharpe={metrics.sharpe} max_dd={metrics.max_drawdown:.3f} "
        f"fill_rate={metrics.fill_rate:.2f} sanity_flags={len(metrics.sanity_flags)}"
    )

    return metrics


def replay_period_loading(
    start_date: str,
    end_date: str,
    params: dict,
    initial_capital: float = 1_000_000,
    mode: str = "A",
    symbols: Optional[list[str]] = None,
    verbose: bool = False,
    regime_label: Optional[str] = None,
) -> BacktestMetrics:
    """
    Convenience wrapper: resolves the research data source then runs replay.

    Use this for one-shot runs (router endpoint, smoke test). For Optuna
    objective functions that run many trials on the same data, preload
    dataset once with BacktestDataset.load_from_snapshot_manifest() or
    BacktestDataset.load_from_d1() and call replay_period
    directly to avoid re-fetching D1 for every trial.
    """
    dataset, _data_access = BacktestDataset.load_for_research(
        lane="backtest_engine.replay_period_loading",
        start_date=start_date,
        end_date=end_date,
        symbols=symbols,
    )
    return replay_period(
        dataset=dataset,
        start_date=start_date,
        end_date=end_date,
        params=params,
        initial_capital=initial_capital,
        mode=mode,
        verbose=verbose,
        regime_label=regime_label,
    )


# ═══════════════════════════════════════════════════════════════════════════════
# TODO (Phase 6a.7) — final integration
# ═══════════════════════════════════════════════════════════════════════════════

# 6a.7 Router wiring: ml-controller/routers/backtest.py /backtest/replay endpoint
# 6a.7 Smoke test: scripts/backtest_smoke_test.py (tiny universe + short range)
# 6a.7 Parity test: tests/test_cascade_parity.py + Worker /admin/test/exit-cascade
