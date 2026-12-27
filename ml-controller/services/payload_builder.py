"""
payload_builder.py ??Build PredictRequest payloads from D1
2026-04-07 LangGraph A+B refactor

Direct port of worker/src/index.ts:1013-1173 (runMLAndRisk's market_env + per-stock loop).

Key optimization: instead of N stocks ? 8 queries (worker did this serially per stock),
we issue ~10 bulk queries that pull data for ALL active stocks at once, then group
in-memory. Reduces D1 round-trips from ~270 (33 stocks ? 8) to ~10.
"""
from __future__ import annotations
import logging
import json
import math
import time
from dataclasses import dataclass, field, asdict
from datetime import date, timedelta
from typing import Any, Optional

from services import kv_client
from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.adaptive import resolve_adaptive_params_for_regime
from services.active_model_policy import daily_price_history_limit, daily_price_lookback_years
from services.market_regime_state import resolve_market_regime_contract
from services.market_segment_policy import is_explicitly_enabled, policy_for_segment
from services.model_serving_resolver import load_d1_champion_pool

CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)

logger = logging.getLogger(__name__)

DAILY_RECOMMENDATION_PIPELINE_COLUMNS = (
    "id, date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, "
    "reason, watch_points, has_buy_signal, current_price, foreign_net_5d, trust_net_5d, "
    "rsi14, macd_hist, sector_rank, "
    "market_segment, recommendation_lane, eligible_for_ml, eligible_for_pending_buy, "
    "alpha_context, alpha_allocation, ml_vote_summary, score_components"
)


def _load_lifecycle_weights_from_registry() -> dict[str, float]:
    """Transport exact champion eligibility; no independent weighting formula."""
    pool = load_d1_champion_pool()
    models = pool.get("models")
    if not isinstance(models, dict) or not models:
        raise RuntimeError("d1_champion_pool_models_missing")
    return {
        str(name): 1.0 if isinstance(entry, dict) and entry.get("serving_eligible") is True else 0.0
        for name, entry in models.items()
    }

# ?????????????????????????????????????????????????????????????????????????????
# Data shapes (match worker payload schema 1:1)
# ?????????????????????????????????????????????????????????????????????????????

def _load_current_regime_label() -> str | None:
    contract = resolve_market_regime_contract(kv_client)
    if contract.get("missing"):
        return None
    return str(contract.get("alpha_regime") or contract.get("label") or "") or None


ADAPTIVE_PARAMS_KV_KEY = "ml:adaptive_params"


def load_effective_adaptive_params(run_date: str | None = None) -> dict:
    """Load base KV adaptive params and resolve P8 regime overrides for ML runtime.

    Card #662 (Wei 12/14 AQ): adapt is retired so dated `ml:adaptive_params:<date>`
    keys are no longer written; live reads only the base key directly on the caller
    thread (preserving `verified_read_observation` ContextVar scope). `run_date` is
    retained for caller signature compatibility.
    """
    _ = run_date
    source_key = ADAPTIVE_PARAMS_KV_KEY
    raw = kv_client.get_json(source_key, default=None)
    if not isinstance(raw, dict) or not raw:
        raise RuntimeError(f"adaptive params missing: {source_key}")
    provenance = raw.get("provenance")
    if not isinstance(provenance, dict):
        raise RuntimeError(f"adaptive params missing provenance: {source_key}")
    if provenance.get("schema_version") != "adaptive-params-v2":
        raise RuntimeError(f"adaptive params invalid schema_version: {source_key}")
    if provenance.get("fallback") is True:
        raise RuntimeError(f"adaptive params fallback provenance not allowed: source={provenance.get('source')}")
    regime = _load_current_regime_label()
    resolved = resolve_adaptive_params_for_regime(raw, regime)
    resolved["runtime_source_key"] = source_key
    return resolved


@dataclass
class MarketEnv:
    """Shared market environment scalar snapshot; history is populated by sealed capture callers."""
    risk_score: Optional[float] = None
    risk_level: Optional[str] = None
    risk_as_of_date: Optional[str] = None
    history: dict = field(default_factory=dict)
    us_sox_return: Optional[float] = None
    us_gspc_return: Optional[float] = None
    us_dxy_return: Optional[float] = None
    us_hy_spread: Optional[float] = None
    us_hy_spread_chg: Optional[float] = None
    us_vix: Optional[float] = None
    us_sentiment: Optional[str] = None
    advance_ratio: Optional[float] = None
    bull_alignment_pct: Optional[float] = None
    revenue_yoy: Optional[float] = None
    margin_balance: Optional[float] = None
    short_ratio: Optional[float] = None
    margin_change_5d: Optional[float] = None
    retail_pct: Optional[float] = None

@dataclass
class PredictPayload:
    """?株 PredictRequest payload ??撠? ml-service/app/main.py:69-87 PredictRequest schema"""
    stock_id: int
    symbol: str
    prices: list[dict] = field(default_factory=list)
    indicators: list[dict] = field(default_factory=list)
    chips: list[dict] = field(default_factory=list)
    sentiment_scores: list[dict] = field(default_factory=list)
    horizon: int = 14
    real_accuracies: dict[str, float] = field(default_factory=dict)
    model_stats: dict[str, dict] = field(default_factory=dict)
    market: str = "TW"
    market_env: dict = field(default_factory=dict)
    adaptive_params: dict = field(default_factory=dict)
    trading_config: dict = field(default_factory=dict)  # B12 fix (2026-04-08): Optuna baseline (sltp/signal/circuit)
    lifecycle_weights: dict[str, float] = field(default_factory=dict)
    barrier_params: dict = field(default_factory=dict)
    stock_meta: dict = field(default_factory=dict)  # Universal Model: sector/cap/volume/cross-sectional
    strategy_affinity_vector: dict[str, float] = field(default_factory=dict)
    family_affinity_vector: dict[str, float] = field(default_factory=dict)
    strategy_weak_label_vector: dict[str, float] = field(default_factory=dict)
    strategy_hit_vector: dict[str, float] = field(default_factory=dict)
    strategy_position_weight_vector: dict[str, float] = field(default_factory=dict)
    strategy_overlap_vector: dict[str, float] = field(default_factory=dict)
    strategy_similarity_graph: dict = field(default_factory=dict)
    candidate_route_score: float | None = None
    ml_slate_eligibility: float | None = None
    runtime_options: dict = field(default_factory=dict)


# ?????????????????????????????????????????????????????????????????????????????
# Shared market env loader (one-shot, all stocks share)
# ?????????????????????????????????????????????????????????????????????????????

def load_market_env(
    run_date: str, *, include_pipeline_context: bool = True
) -> tuple[MarketEnv, dict, dict, dict[str, float], dict]:
    """
    Load shared market scalar snapshot + adaptive_params + barrier_params + lifecycle_weights + trading_config.

    Returns:
        (market_env, adaptive_params, barrier_params, lifecycle_weights, trading_config)

    History is never assembled here; downstream callers bind sealed global market history
    captures (daily_pipeline_v2.py / retrain_trigger.py). Worker market_risk is the sole
    owner of market risk_score and risk_level; missing or stale dates stay None.
    """
    # 1. Exact-date market_risk row (never silently reuse a stale prior date)
    risk_rows = CORE_D1_CLIENT.query(
        "SELECT date, risk_level, risk_score, risk_summary "
        "FROM market_risk WHERE date = ? LIMIT 1",
        [run_date],
    )
    risk_row = risk_rows[0] if risk_rows else {}
    if str(risk_row.get("date") or "") != run_date:
        risk_row = {}

    # 2. US leading signals (KV us:leading:{date})
    us_signal = kv_client.get_json(f"us:leading:{run_date}", default={}) or {}

    # 3. Latest market_breadth
    try:
        breadth_rows = MARKET_D1_CLIENT.query(
            "SELECT date, advance_ratio, bull_alignment_pct "
            "FROM market_breadth WHERE date <= ? ORDER BY date DESC LIMIT 5",
            [run_date],
        )
    except RuntimeError as e:
        logger.warning("[payload_builder] market_breadth unavailable; degrading market_env: %s", e)
        breadth_rows = []
    latest_breadth = breadth_rows[0] if breadth_rows else {}

    # 4. Adaptive params / trading_config / lifecycle_weights
    if include_pipeline_context:
        adaptive_params = load_effective_adaptive_params(run_date=run_date)

        from services.trading_config_loader import load_merged_trading_config_with_contract
        cfg_result = load_merged_trading_config_with_contract()
        trading_cfg = cfg_result.config
        if cfg_result.contract.degraded:
            logger.warning("[payload_builder] trading:config degraded: %s", cfg_result.contract.to_dict())
        barrier_cfg = trading_cfg.get("barrier", {})
        barrier_params = {
            "upper_mult": barrier_cfg.get("upperMult"),
            "lower_mult": barrier_cfg.get("lowerMult"),
            "upper_pct_cap": barrier_cfg.get("upperPctCap"),
            "lower_pct_cap": barrier_cfg.get("lowerPctCap"),
            "max_days": barrier_cfg.get("maxDays"),
        }

        # Champion eligibility from the exact D1 serving registry.
        lifecycle_weights = _load_lifecycle_weights_from_registry()
    else:
        adaptive_params = {}
        barrier_params = {}
        lifecycle_weights = {}
        trading_cfg = {}

    market_env = MarketEnv(
        risk_score=risk_row.get("risk_score"),
        risk_level=risk_row.get("risk_level"),
        risk_as_of_date=run_date if risk_row else None,
        history={},
        us_sox_return=us_signal.get("sox_return"),
        us_gspc_return=us_signal.get("gspc_return"),
        us_dxy_return=us_signal.get("dxy_return"),
        us_hy_spread=us_signal.get("hy_spread"),
        us_hy_spread_chg=us_signal.get("hy_spread_chg"),
        us_vix=us_signal.get("vix_close"),
        us_sentiment=us_signal.get("sentiment"),
        advance_ratio=latest_breadth.get("advance_ratio"),
        bull_alignment_pct=latest_breadth.get("bull_alignment_pct"),
    )

    return market_env, adaptive_params, barrier_params, lifecycle_weights, trading_cfg


# ?????????????????????????????????????????????????????????????????????????????
# Bulk per-stock loaders ??pull active stocks in D1-safe chunks
# ?????????????????????????????????????????????????????????????????????????????

D1_IN_CLAUSE_CHUNK_SIZE = 80


def _dedupe_preserve_order(values: list) -> list:
    seen = set()
    out = []
    for value in values:
        if value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _d1_bind_chunks(values: list, size: int = D1_IN_CLAUSE_CHUNK_SIZE) -> list[list]:
    items = _dedupe_preserve_order(values)
    return [items[i:i + size] for i in range(0, len(items), size)]


def _bulk_load_prices(
    stock_ids: list[int],
    limit: int | None = None,
    *,
    as_of_date: str,
    stock_symbols: dict[int, str] | None = None,
) -> dict[int, list[dict]]:
    """
    Load last `limit` rows of stock_prices for each stock_id.
    Returns: {stock_id: [{date, close, high, low, open, volume}, ...]} (oldest?ewest).

    D1 doesn't support window functions efficiently, so we pull all rows for the
    relevant date range then group in-memory. Active-8 direct-alpha policy defaults to a
    five-year / 1280-row cap so long rolling features remain available.
    """
    if not stock_ids:
        return {}
    row_limit = daily_price_history_limit() if limit is None else max(1, int(limit))
    years = daily_price_lookback_years()
    rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT stock_id, date, open, high, low, close, volume, adj_close, avg_price "
            f"FROM stock_prices "
            f"WHERE stock_id IN ({placeholders}) "
            f"AND date >= date(?,'-{years} years') AND date <= date(?) "
            f"ORDER BY stock_id ASC, date ASC",
            [*chunk, as_of_date, as_of_date],
            timeout=120.0,
        ))
    grouped: dict[int, list[dict]] = {sid: [] for sid in stock_ids}
    dropped_null_close = 0
    for r in rows:
        sid = r["stock_id"]
        if sid in grouped:
            # A session without an observed close is absent, not a bar: keeping it
            # turns rolling windows null and forward_fill then serves stale values.
            if r.get("close") is None:
                dropped_null_close += 1
                continue
            grouped[sid].append({
                "date": r["date"],
                "open": r["open"], "high": r["high"], "low": r["low"],
                "close": r["close"], "volume": r["volume"],
                "adj_close": r.get("adj_close"), "avg_price": r.get("avg_price"),
            })
    if dropped_null_close:
        logger.warning("[payload_builder] dropped %d stock_prices rows with NULL close", dropped_null_close)
    if stock_symbols:
        # The legacy mirror holds raw-close substitutes (L2-4d), so its adj_close is
        # never served here: a session without a visible canonical adjustment is null.
        symbol_ids = {stock_symbols[sid]: sid for sid in stock_ids if sid in stock_symbols}
        canonical = []
        for chunk in _d1_bind_chunks(list(symbol_ids)):
            placeholders = ",".join("?" * len(chunk))
            canonical.extend(MARKET_D1_CLIENT.query(
                f"SELECT stock_id AS symbol,date,close,adj_close,as_of_date FROM canonical_market_daily "
                f"WHERE stock_id IN ({placeholders}) AND source='finlab.price' "
                f"AND date >= date(?,'-{years} years') AND date <= date(?) "
                f"AND date(as_of_date) <= date(?) ORDER BY stock_id,date",
                [*chunk, as_of_date, as_of_date, as_of_date], timeout=120.0,
            ))
        by_key = {(r['symbol'], r['date']): r for r in canonical}
        for symbol, sid in symbol_ids.items():
            for row in grouped[sid]:
                observed = by_key.get((symbol, row['date']))
                if observed is None or observed.get('adj_close') is None:
                    row.update(adj_close=None, adj_close_source='canonical_market_daily:missing')
                    continue
                adjusted = float(observed['adj_close'])
                close = float('nan') if observed.get('close') is None else float(observed['close'])
                if (not math.isfinite(adjusted) or adjusted <= 0
                        or not math.isfinite(close) or close <= 0):
                    raise ValueError('payload_canonical_adjusted_price_basis_invalid')
                if not math.isclose(close, float(row['close']), rel_tol=1e-8, abs_tol=1e-8):
                    # Legacy closes before 2026-03-27 are partly back-adjusted (L2-4d), so the
                    # canonical factor does not apply to this row's raw close: leave it unknown.
                    row.update(adj_close=None, adj_close_source='canonical_market_daily:raw_close_mismatch')
                    continue
                row.update(adj_close=adjusted, adj_close_source='canonical_market_daily:finlab.price',
                           adj_close_as_of_date=observed['as_of_date'])
    # Truncate to last `limit` per stock (oldest is dropped if > limit)
    for sid in grouped:
        if len(grouped[sid]) > row_limit:
            grouped[sid] = grouped[sid][-row_limit:]
    return grouped


def _bulk_load_indicators(
    stock_ids: list[int],
    limit: int | None = None,
    *,
    as_of_date: str,
) -> dict[int, list[dict]]:
    if not stock_ids:
        return {}
    row_limit = daily_price_history_limit() if limit is None else max(1, int(limit))
    years = daily_price_lookback_years()
    rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT stock_id, date, ma5, ma10, ma20, ma60, rsi14, "
            f"       macd_hist as macdHist, bb_upper, bb_lower, atr14, "
            f"       plus_di14, minus_di14, adx14, parabolic_sar, cci20, "
            f"       volume_weighted_rsi14, volume_momentum_divergence_13_27_10 "
            f"FROM technical_indicators "
            f"WHERE stock_id IN ({placeholders}) "
            f"AND date >= date(?,'-{years} years') AND date <= date(?) "
            f"ORDER BY stock_id ASC, date ASC",
            [*chunk, as_of_date, as_of_date],
            timeout=120.0,
        ))
    grouped: dict[int, list[dict]] = {sid: [] for sid in stock_ids}
    for r in rows:
        sid = r["stock_id"]
        if sid in grouped:
            grouped[sid].append({
                "date": r["date"],
                "ma5": r.get("ma5"), "ma10": r.get("ma10"),
                "ma20": r.get("ma20"), "ma60": r.get("ma60"),
                "rsi14": r.get("rsi14"), "macdHist": r.get("macdHist"),
                "bb_upper": r.get("bb_upper"), "bb_lower": r.get("bb_lower"),
                "atr14": r.get("atr14"),
                "plusDi14": r.get("plus_di14"),
                "minusDi14": r.get("minus_di14"),
                "adx14": r.get("adx14"),
                "parabolicSar": r.get("parabolic_sar"),
                "cci20": r.get("cci20"),
                "volumeWeightedRsi14": r.get("volume_weighted_rsi14"),
                "volumeMomentumDivergence132710": r.get("volume_momentum_divergence_13_27_10"),
            })
    for sid in grouped:
        if len(grouped[sid]) > row_limit:
            grouped[sid] = grouped[sid][-row_limit:]
    return grouped


def _bulk_load_chips(
    symbols: list[str],
    limit: int = 200,
    *,
    as_of_date: str,
    lookback_years: int = 1,
) -> dict[str, list[dict]]:
    """Load Market-domain chip rows with FinLab canonical data preferred.

    `chip_data` stores TWSE/TPEX institution flow by symbol. FinLab V4.1 adds
    canonical tables where listed/OTC keeps institution nets and emerging stocks
    expose ROTC broker proxy flow. The payload must carry that broker evidence
    or recommendation reasons fall back to the old "institution balance" text.
    """
    if not symbols:
        return {}
    lookback_years = max(1, int(lookback_years))
    date_modifier = f"-{lookback_years} years"
    grouped_by_date: dict[str, dict[str, dict]] = {s: {} for s in symbols}

    rows: list[dict] = []
    for chunk in _d1_bind_chunks(symbols):
        placeholders = ",".join("?" * len(chunk))
        rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT symbol, date, foreign_net, trust_net, dealer_net, "
            f"       margin_balance, short_balance "
            f"FROM chip_data "
            f"WHERE symbol IN ({placeholders}) "
            f"AND date >= date(?, ?) AND date <= date(?) "
            f"ORDER BY symbol ASC, date ASC",
            [*chunk, as_of_date, date_modifier, as_of_date],
            timeout=60.0,
        ))
    for r in rows:
        sym = r["symbol"]
        if sym in grouped_by_date:
            grouped_by_date[sym][r["date"]] = {
                "date": r["date"],
                "foreign_net": r.get("foreign_net"),
                "trust_net": r.get("trust_net"),
                "dealer_net": r.get("dealer_net"),
                "margin_balance": r.get("margin_balance"),
                "short_balance": r.get("short_balance"),
                "chip_source": "market.chip_data",
            }

    try:
        canonical_rows: list[dict] = []
        for chunk in _d1_bind_chunks(symbols):
            placeholders = ",".join("?" * len(chunk))
            canonical_rows.extend(MARKET_D1_CLIENT.query(
                f"SELECT stock_id AS symbol, date, market_segment, foreign_net, trust_net, dealer_net, "
                f"       margin_balance, short_balance, source, as_of_date "
                f"FROM canonical_chip_daily "
                f"WHERE stock_id IN ({placeholders}) "
                f"AND date >= date(?, ?) AND date <= date(?) AND date(as_of_date) <= date(?) "
                f"ORDER BY stock_id ASC, date ASC",
                [*chunk, as_of_date, date_modifier, as_of_date, as_of_date],
                timeout=60.0,
            ))
        for r in sorted(canonical_rows, key=lambda value: (
                value['symbol'], value['date'], str(value.get('as_of_date') or ''),
                str(value.get('source') or ''))):
            sym = r["symbol"]
            if sym not in grouped_by_date:
                continue
            current = grouped_by_date[sym].get(r["date"], {"date": r["date"]})
            field_sources = current.setdefault('chip_field_sources', {})
            for field in ('foreign_net', 'trust_net', 'dealer_net', 'margin_balance', 'short_balance'):
                if r.get(field) is not None:
                    current[field] = r[field]
                    field_sources[field] = r.get('source') or 'canonical_chip_daily'
            current.update({
                "chip_source": r.get("source") or "canonical_chip_daily",
                "market_segment": r.get("market_segment"),
                "as_of_date": r.get("as_of_date"),
            })
            grouped_by_date[sym][r["date"]] = current
    except Exception as exc:
        logger.debug("[payload_builder] canonical_chip_daily unavailable, using Market chip_data fallback: %s", exc)

    try:
        broker_rows: list[dict] = []
        for chunk in _d1_bind_chunks(symbols):
            placeholders = ",".join("?" * len(chunk))
            broker_rows.extend(MARKET_D1_CLIENT.query(
                f"SELECT stock_id AS symbol, date, market_segment, net_shares, estimated_amount, "
                f"       broker_count, concentration, source, as_of_date "
                f"FROM canonical_broker_flow_daily "
                f"WHERE stock_id IN ({placeholders}) "
                f"AND date >= date(?, ?) AND date <= date(?) AND date(as_of_date) <= date(?) "
                f"ORDER BY stock_id ASC, date ASC",
                [*chunk, as_of_date, date_modifier, as_of_date, as_of_date],
                timeout=60.0,
            ))
        for r in broker_rows:
            sym = r["symbol"]
            if sym not in grouped_by_date:
                continue
            current = grouped_by_date[sym].get(r["date"], {"date": r["date"]})
            net_shares = float(r.get("net_shares") or 0.0)
            if str(current.get("market_segment") or r.get("market_segment") or "").upper() == "EMERGING":
                current["dealer_net"] = net_shares
                current.setdefault('chip_field_sources', {})['dealer_net'] = r.get('source') or 'finlab.rotc_broker_transactions'
            # Listed/OTC broker flow is not institutional dealer flow.
            current["broker_net_shares"] = float(current.get("broker_net_shares") or 0.0) + net_shares
            current["broker_estimated_amount"] = float(current.get("broker_estimated_amount") or 0.0) + float(r.get("estimated_amount") or 0.0)
            current["broker_count"] = r.get("broker_count")
            current["broker_concentration"] = r.get("concentration")
            current["chip_source"] = r.get("source") or "finlab.rotc_broker_transactions"
            current["market_segment"] = r.get("market_segment") or "EMERGING"
            current["as_of_date"] = r.get("as_of_date")
            grouped_by_date[sym][r["date"]] = current
    except Exception as exc:
        logger.debug("[payload_builder] canonical_broker_flow_daily unavailable, using institution-only chip payload: %s", exc)

    grouped: dict[str, list[dict]] = {}
    for sym, by_date in grouped_by_date.items():
        rows_for_symbol = sorted(by_date.values(), key=lambda row: str(row.get("date") or ""))
        grouped[sym] = rows_for_symbol[-limit:] if len(rows_for_symbol) > limit else rows_for_symbol
    return grouped


def _bulk_load_sentiment(
    stock_ids: list[int],
    limit: int = 90,
    *,
    as_of_date: str,
    read_holiday=None,
) -> dict[int, list[dict]]:
    """Daily news sentiment per stock on Taiwan trading days, visible at as_of's evening cutoff.

    Same buckets as the training snapshot (services/news_sentiment_buckets.py): a row counts on the
    trading day whose 21:45 cutoff first follows max(published_at, created_at); backfilled rows and
    rows ingested more than NEWS_MAX_INGEST_LAG_DAYS late never count. Window: buckets in
    [as_of - 181 days, as_of]; like the exporter it reads SENTIMENT_FOLD_LOOKBACK_DAYS earlier and
    trims after folding, so the oldest bucket also gets rows that roll forward into it.
    Pass one memoized `read_holiday` across chunks.
    """
    if not stock_ids:
        return {}
    from services.news_sentiment_buckets import (
        fold_read_start, fold_sentiment_groups, sentiment_cutoff_utc, sentiment_group_binds, sentiment_group_sql,
    )
    tw_lo = (date.fromisoformat(as_of_date) - timedelta(days=181)).isoformat()
    read_lo = fold_read_start(tw_lo)
    cutoff_utc = sentiment_cutoff_utc(as_of_date)
    rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        rows.extend(MARKET_D1_CLIENT.query(
            sentiment_group_sql(",".join("?" * len(chunk))),
            sentiment_group_binds(read_lo, as_of_date, cutoff_utc, chunk),
            timeout=60.0,
        ))
    try:
        folded = fold_sentiment_groups(rows, start=tw_lo, end=as_of_date, read_holiday=read_holiday)
    except Exception as exc:
        logger.warning(
            "[payload_builder] _bulk_load_sentiment holiday KV calendar unavailable for as_of=%s "
            "(%s); degrading sentiment to missing so evening payload continues",
            as_of_date,
            exc,
        )
        return {sid: [] for sid in stock_ids}
    grouped: dict[int, list[dict]] = {sid: folded.get(sid, []) for sid in stock_ids}
    for sid in grouped:
        if len(grouped[sid]) > limit:
            grouped[sid] = grouped[sid][-limit:]
    return grouped


def _bulk_load_accuracies(
    stock_ids: list[int],
) -> tuple[dict[int, dict[str, float]], dict[int, dict[str, dict]]]:
    """
    Load model_accuracy WHERE period='30d' AND total_count >= 5.
    Returns: (real_accuracies_by_stock, model_stats_by_stock)
    """
    if not stock_ids:
        return {}, {}
    rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        rows.extend(LEARNING_D1_CLIENT.query(
            f"SELECT stock_id, model_name, accuracy, profit_factor, expectancy, "
            f"       avg_win_pct, avg_loss_pct, avg_trade_pnl_r, "
            f"       hit_target_rate, hit_stop_rate "
            f"FROM model_accuracy "
            f"WHERE stock_id IN ({placeholders}) AND period='30d' AND total_count >= 5",
            list(chunk),
            timeout=60.0,
        ))
    real_acc: dict[int, dict[str, float]] = {sid: {} for sid in stock_ids}
    model_stats: dict[int, dict[str, dict]] = {sid: {} for sid in stock_ids}
    for r in rows:
        sid = r["stock_id"]
        if sid not in real_acc:
            continue
        name = r["model_name"]
        real_acc[sid][name] = r.get("accuracy") or 0
        model_stats[sid][name] = {
            "profit_factor": r.get("profit_factor"),
            "expectancy": r.get("expectancy"),
            "avg_win_pct": r.get("avg_win_pct"),
            "avg_loss_pct": r.get("avg_loss_pct"),
            "avg_pnl_r": r.get("avg_trade_pnl_r"),
            "hit_target_rate": r.get("hit_target_rate"),
            "hit_stop_rate": r.get("hit_stop_rate"),
        }
    return real_acc, model_stats


def _bulk_load_per_stock_misc(
    stock_ids: list[int],
    symbol_by_id: dict[int, str] | None = None,
    *,
    decision_date: str,
) -> dict[int, dict]:
    """
    Per-stock margin / shareholding / revenue / fundamentals (latest 1 row each).
    Returns: {stock_id: {margin_balance, short_ratio, retail_pct, revenue_yoy, revenue_mom, eps, roe, pe, pb, dividend_yield}}

    Worker did 4 separate queries per stock ??we do 4 bulk queries total.
    """
    if not stock_ids:
        return {}
    out: dict[int, dict] = {sid: {} for sid in stock_ids}
    symbol_by_id = symbol_by_id or {}
    id_by_symbol = {symbol: sid for sid, symbol in symbol_by_id.items() if symbol}
    # margin: latest
    margin_rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        margin_rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT m1.stock_id, m1.margin_balance, m1.short_ratio "
            f"FROM margin_data m1 "
            f"INNER JOIN ("
            f"  SELECT stock_id, MAX(replace(date, '-', '')) as max_date "
            f"  FROM margin_data WHERE stock_id IN ({placeholders}) AND replace(date, '-', '') <= replace(?, '-', '') GROUP BY stock_id"
            f") m2 ON m1.stock_id = m2.stock_id AND replace(m1.date, '-', '') = m2.max_date",
            [*chunk, decision_date],
            timeout=60.0,
        ))
    for r in margin_rows:
        sid = r["stock_id"]
        if sid in out:
            out[sid]["margin_balance"] = r.get("margin_balance")
            out[sid]["short_ratio"] = r.get("short_ratio")

    # margin: 5 days ago (offset 5 from latest) ??too complex bulk; do nullable fallback
    # Skip for now; worker behavior is non-blocking (catch ??null)

    # shareholding: latest retail_pct
    sh_rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        sh_rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT s1.stock_id, s1.retail_pct "
            f"FROM shareholding s1 "
            f"INNER JOIN ("
            f"  SELECT stock_id, MAX(replace(date, '-', '')) as max_date "
            f"  FROM shareholding WHERE stock_id IN ({placeholders}) AND replace(date, '-', '') <= replace(?, '-', '') "
            f"  AND date(created_at, '+8 hours') <= ? GROUP BY stock_id"
            f") s2 ON s1.stock_id = s2.stock_id AND replace(s1.date, '-', '') = s2.max_date",
            [*chunk, decision_date, decision_date],
            timeout=60.0,
        ))
    for r in sh_rows:
        sid = r["stock_id"]
        if sid in out:
            out[sid]["retail_pct"] = r.get("retail_pct")

    # canonical_revenue_monthly: latest row known by the decision date.
    # revenue_month is FinLab's publication-deadline index (2026-10-12 = September),
    # so it is compared with the full decision date.
    # TODO(HL1-1): as_of_date is the last write date of a mutable natural-key row;
    # rows rewritten on 2026-10-07 are invisible to replays of earlier decision dates.
    rev_rows: list[dict] = []
    symbols = [symbol_by_id.get(sid) for sid in stock_ids if symbol_by_id.get(sid)]
    for chunk in _d1_bind_chunks(symbols):
        placeholders = ",".join("?" * len(chunk))
        rev_rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT stock_id AS symbol, yoy AS revenue_yoy, mom AS revenue_mom, revenue "
            f"FROM ("
            f"  SELECT r.*, ROW_NUMBER() OVER ("
            f"    PARTITION BY r.stock_id ORDER BY r.revenue_month DESC, r.as_of_date DESC"
            f"  ) AS rn "
            f"  FROM canonical_revenue_monthly r "
            f"  WHERE r.stock_id IN ({placeholders}) "
            f"    AND r.revenue_month <= ? "
            f"    AND r.as_of_date <= ?"
            f") WHERE rn = 1",
            [*chunk, decision_date, decision_date],
            timeout=60.0,
        ))
    for r in rev_rows:
        sid = id_by_symbol.get(str(r.get("symbol")))
        if sid in out:
            out[sid]["revenue_yoy"] = r.get("revenue_yoy")
            out[sid]["revenue_mom"] = r.get("revenue_mom")
            out[sid]["revenue"] = r.get("revenue")

    # canonical_fundamental_features: latest point-in-time value per field owner.
    fin_rows: list[dict] = []
    # Query failures must reach the normal retry/error owner, not become an
    # apparently successful empty fundamental observation.
    for chunk in _d1_bind_chunks(symbols):
        placeholders = ",".join("?" * len(chunk))
        fin_rows.extend(MARKET_D1_CLIENT.query(
            f"SELECT f.stock_id AS symbol, f.eps, f.roe, f.pe, f.pb, f.dividend_yield "
            f"FROM canonical_fundamental_features f "
            f"WHERE f.stock_id IN ({placeholders}) "
            f"  AND f.available_date <= ? "
            f"  AND f.as_of_date <= ? "
            f"  AND f.source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation') "
            f"ORDER BY f.stock_id, f.available_date DESC, f.period DESC",
            [*chunk, decision_date, decision_date],
            timeout=60.0,
        ))
    canonical_by_stock: dict[int, dict[str, Any]] = {}
    for r in fin_rows:
        sid = r.get("stock_id")
        if sid is None and r.get("symbol") is not None:
            sid = id_by_symbol.get(str(r.get("symbol")))
        if sid not in out:
            continue
        resolved = canonical_by_stock.setdefault(sid, {})
        for field in ("eps", "roe", "pe", "pb", "dividend_yield"):
            if field not in resolved and r.get(field) is not None:
                resolved[field] = r.get(field)
    for sid, values in canonical_by_stock.items():
        out[sid].update(values)

    return out


# ?????????????????????????????????????????????????????????????????????????????
# Public API
# ?????????????????????????????????????????????????????????????????????????????

def _normalize_market(value: Any) -> str:
    text = str(value or "").strip().upper()
    if text in {"TWSE", "TSE", "LISTED"}:
        return "LISTED"
    if text in {"OTC", "TPEX"}:
        return "OTC"
    if text in {"EMERGING", "ESB"}:
        return "EMERGING"
    return "UNKNOWN"


def _watch_points_list(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(v) for v in value if isinstance(v, (str, int, float))]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return [str(v) for v in parsed if isinstance(v, (str, int, float))]
        except Exception:
            return [value]
    return []


def infer_market_segment(stock: dict, latest_price: dict | None = None) -> str:
    """Single ML-facing market segment contract.

    Price-shape wins over stale stock master metadata: avg_price-only rows are
    emerging-board style even when `stocks.market` still says OTC.
    """
    latest_price = latest_price or {}
    if latest_price.get("open") is None and latest_price.get("avg_price") is not None:
        try:
            if float(latest_price.get("avg_price") or 0) > 0:
                return "EMERGING"
        except Exception:
            pass
    lane = str(stock.get("recommendation_lane") or "").strip()
    if lane == "emerging_watchlist":
        return "EMERGING"
    return _normalize_market(stock.get("market"))


def _lane_for_segment(segment: str, stock: dict | None = None) -> str:
    explicit = str((stock or {}).get("recommendation_lane") or "").strip()
    if explicit:
        return explicit
    if segment == "EMERGING":
        return "emerging_watchlist"
    if segment in {"LISTED", "OTC"}:
        return "tradable"
    return "research_only"


def build_stock_meta_with_segment(
    base_meta: dict,
    stock: dict,
    latest_price: dict | None = None,
) -> dict:
    segment = infer_market_segment(stock, latest_price)
    policy = policy_for_segment(segment)
    lane = str(stock.get("recommendation_lane") or "").strip() or policy.recommendation_lane
    if not policy.eligible_for_execution:
        lane = policy.recommendation_lane
    eligible_for_execution = (
        policy.eligible_for_execution
        and lane == "tradable"
        and is_explicitly_enabled(stock.get("eligible_for_pending_buy"))
    )
    return {
        **base_meta,
        "market_segment": segment,
        "recommendation_lane": lane,
        "eligible_for_ml": policy.eligible_for_ml,
        "eligible_for_execution": eligible_for_execution,
        "eligible_for_pending_buy": eligible_for_execution,
        "segment_serving_mode": policy.serving_mode,
        "segment_model_pool_scope": policy.model_pool_scope,
        "segment_calibration_scope": policy.calibration_scope,
        "segment_calibration_artifact_prefix": policy.calibration_artifact_prefix,
        "train_serve_parity_required": policy.train_serve_parity_required,
        "segment_min_ic_samples": policy.min_ic_samples,
        "segment_min_active_days": policy.min_active_days,
    }


def build_ml_universe(active_stocks: list[dict], screener_recs: list[dict]) -> list[dict]:
    """Union execution watchlist with research-only ML candidates.

    Execution watchlist remains the source for auto-tradable names. Emerging
    recommendations are added only to ML serving so we can collect predictions,
    IC, and calibration evidence without letting them reach pending buys.
    """
    by_symbol: dict[str, dict] = {}
    for stock in active_stocks or []:
        symbol = str(stock.get("symbol") or "").strip()
        if not symbol:
            continue
        segment = infer_market_segment(stock)
        lane = _lane_for_segment(segment, stock)
        eligible_for_execution = (
            lane == "tradable"
            and segment in {"LISTED", "OTC"}
            and is_explicitly_enabled(stock.get("eligible_for_pending_buy"))
        )
        by_symbol[symbol] = {
            **stock,
            "market_segment": segment,
            "recommendation_lane": lane,
            "eligible_for_ml": True,
            "eligible_for_execution": eligible_for_execution,
            "eligible_for_pending_buy": eligible_for_execution,
        }

    for rec in screener_recs or []:
        symbol = str(rec.get("symbol") or "").strip()
        stock_id = rec.get("stock_id") or rec.get("id")
        if not symbol or not stock_id or symbol in by_symbol:
            continue
        points = _watch_points_list(rec.get("watch_points"))
        segment = str(rec.get("market_segment") or rec.get("market") or "").strip().upper()
        if not segment:
            segment = "EMERGING" if str(rec.get("recommendation_lane") or "") == "emerging_watchlist" else "LISTED"
        lane = str(rec.get("recommendation_lane") or "").strip()
        is_emerging_research = (
            "research_only:emerging_not_for_auto_trade" in points
            or "board_lane:emerging_watchlist" in points
            or lane == "emerging_watchlist"
            or _normalize_market(segment) == "EMERGING"
        )
        if is_emerging_research:
            segment = "EMERGING"
            lane = "emerging_watchlist"
        else:
            segment = _normalize_market(segment)
            lane = lane or ("tradable" if segment in {"LISTED", "OTC"} else "research_only")
        eligible_for_execution = (
            lane == "tradable"
            and segment in {"LISTED", "OTC"}
            and is_explicitly_enabled(rec.get("eligible_for_pending_buy"))
        )
        by_symbol[symbol] = {
            "id": stock_id,
            "symbol": symbol,
            "name": rec.get("name") or symbol,
            "market": segment,
            "sector": rec.get("sector"),
            "source": "daily_recommendations",
            "market_segment": segment,
            "recommendation_lane": lane,
            "eligible_for_ml": True,
            "eligible_for_execution": eligible_for_execution,
            "eligible_for_pending_buy": eligible_for_execution,
        }

    return sorted(by_symbol.values(), key=lambda row: int(row.get("id") or 0))


def _build_stock_meta(
    symbol: str,
    sym_to_sector: dict[str, str],
    sector_enc: dict[str, int],
    sector_avg: dict[str, tuple[float, float]],
    stock_returns: dict[str, tuple[float, float]],
    prices: list[dict],
) -> dict:
    """Build stock_meta dict for universal model features."""
    tag = sym_to_sector.get(symbol, "")
    avg = sector_avg.get(tag, (0.0, 0.0))
    sr = stock_returns.get(symbol, (0.0, 0.0))
    # Volume bucket
    vol_bucket = 2
    if prices and len(prices) >= 20:
        avg_vol = sum(float(p.get("volume", 0)) for p in prices[-20:]) / 20
        vol_bucket = 4 if avg_vol > 50_000_000 else 3 if avg_vol > 10_000_000 else 2 if avg_vol > 2_000_000 else 1 if avg_vol > 500_000 else 0
    # Cap bucket
    cap_bucket = 2
    if prices and len(prices) >= 20:
        avg_close = sum(float(p.get("close", 0)) for p in prices[-20:]) / 20
        avg_vol = sum(float(p.get("volume", 0)) for p in prices[-20:]) / 20
        proxy = avg_close * avg_vol
        cap_bucket = 4 if proxy > 5e9 else 3 if proxy > 1e9 else 2 if proxy > 2e8 else 1 if proxy > 5e7 else 0
    return {
        "sector_encoded": sector_enc.get(tag, 0),
        "market_cap_bucket": cap_bucket,
        "avg_volume_bucket": vol_bucket,
        "sector_peer_return_1d": round(avg[0], 6),
        "sector_peer_return_5d": round(avg[1], 6),
        "stock_vs_sector": round(sr[1] - avg[1], 6),
    }


def capture_payload_sources(active_stocks: list[dict], decision_date: str) -> dict:
    """Read the original data owners once; retain observations, not NAV credit.

    A latest accuracy row is captured at observed_at, NOT backdated knowledge.
    The enclosing daily state/publication remains responsible for PIT eligibility.
    """
    from datetime import datetime, timezone
    from services.paired_nav_journal import digest
    date.fromisoformat(decision_date)
    identities = [{'id': stock['id'], 'symbol': stock['symbol']} for stock in active_stocks]
    if (any(type(row['id']) is not int or row['id'] <= 0 or not isinstance(row['symbol'], str)
            or not row['symbol'] or row['symbol'] != row['symbol'].strip() for row in identities)
            or len({row['id'] for row in identities}) != len(identities)
            or len({row['symbol'] for row in identities}) != len(identities)):
        raise ValueError('payload_source_identity_invalid')
    started_at = datetime.now(timezone.utc).isoformat()
    if not active_stocks:
        raw = {name: {} for name in ('prices_by_id', 'indicators_by_id', 'chips_by_sym',
            'sentiment_by_id', 'real_acc_by_id', 'model_stats_by_id', 'misc_by_id')}
        raw['tag_rows'] = []
    else:
        stock_ids = [s["id"] for s in active_stocks]
        symbols = [s["symbol"] for s in active_stocks]
        id_to_sym = {s['id']: s['symbol'] for s in active_stocks}
        logger.info(f"[payload_builder] Building payloads for {len(stock_ids)} active stocks")
    
        # ?? Bulk load all per-stock data ????????????????????????????????????????
        prices_by_id = _bulk_load_prices(stock_ids, as_of_date=decision_date, stock_symbols=id_to_sym)
        indicators_by_id = _bulk_load_indicators(stock_ids, as_of_date=decision_date)
        chips_by_sym = _bulk_load_chips(symbols, as_of_date=decision_date)
        sentiment_by_id = _bulk_load_sentiment(stock_ids, as_of_date=decision_date)
        real_acc_by_id, model_stats_by_id = _bulk_load_accuracies(stock_ids)
        misc_by_id = _bulk_load_per_stock_misc(
            stock_ids,
            {int(s["id"]): str(s["symbol"]) for s in active_stocks},
            decision_date=decision_date,
        )
    
        # ?? Stock meta: sector encoding + cross-sectional features ??????????????
        # Sector tags
        tag_rows = MARKET_D1_CLIENT.query(
            """
            SELECT symbol, tag
              FROM (
                SELECT symbol, tag,
                       ROW_NUMBER() OVER (
                         PARTITION BY symbol ORDER BY date(as_of_date) DESC, tag ASC
                       ) AS rn
                  FROM finlab_taxonomy_tags
                 WHERE tag_type='industry'
                   AND source='finlab.security_categories'
                   AND date(as_of_date)<=date(?)
              )
             WHERE rn=1
            """,
            [decision_date],
        )
        raw = dict(prices_by_id=prices_by_id, indicators_by_id=indicators_by_id, chips_by_sym=chips_by_sym,
            sentiment_by_id=sentiment_by_id, real_acc_by_id=real_acc_by_id, model_stats_by_id=model_stats_by_id,
            misc_by_id=misc_by_id, tag_rows=tag_rows)
    # Successful empty reads are explicit for every requested stock; later
    # missing keys mean an incomplete snapshot, not a zero/default observation.
    for field in ('prices_by_id', 'indicators_by_id', 'sentiment_by_id',
                  'real_acc_by_id', 'model_stats_by_id', 'misc_by_id'):
        empty = [] if field in ('prices_by_id', 'indicators_by_id', 'sentiment_by_id') else {}
        raw[field] = {row['id']: raw[field].get(row['id'], empty) for row in identities}
    raw['chips_by_sym'] = {row['symbol']: raw['chips_by_sym'].get(row['symbol'], []) for row in identities}
    # Normalize map keys exactly as the existing JSON async state transport.
    body = json.loads(json.dumps({'schema_version': 'payload-source-observations-v1',
        'decision_date': decision_date, 'started_at': started_at,
        'observed_at': datetime.now(timezone.utc).isoformat(), 'stocks': identities, 'sources': raw,
        'knowledge_scope': 'observed_at_capture_not_historical_asof'}, ensure_ascii=False, allow_nan=False))
    return {**body, 'source_checksum': digest(body)}


def _read_frozen_payload_sources(packet: dict, active_stocks: list[dict], decision_date: str, *, copy_data=True) -> dict:
    from copy import deepcopy
    from services.paired_nav_journal import digest, _timestamp
    if not isinstance(packet, dict):
        raise ValueError('payload_source_missing')
    body = {key: value for key, value in packet.items() if key != 'source_checksum'}
    if (body.get('schema_version') != 'payload-source-observations-v1'
            or body.get('decision_date') != decision_date
            or body.get('knowledge_scope') != 'observed_at_capture_not_historical_asof'
            or packet.get('source_checksum') != digest(body)
            or _timestamp(body['started_at']) > _timestamp(body['observed_at'])):
        raise ValueError('payload_source_identity_or_checksum_invalid')
    identities = body.get('stocks')
    if not isinstance(identities, list) or any(not isinstance(row, dict) or set(row) != {'id', 'symbol'}
            or type(row['id']) is not int or row['id'] <= 0 or not isinstance(row['symbol'], str)
            or not row['symbol'] or row['symbol'] != row['symbol'].strip() for row in identities):
        raise ValueError('payload_source_stocks_invalid')
    by_symbol = {row['symbol']: row['id'] for row in identities}
    if len(by_symbol) != len(identities) or len({row['id'] for row in identities}) != len(identities):
        raise ValueError('payload_source_stocks_invalid')
    if (len({row['symbol'] for row in active_stocks}) != len(active_stocks)
            or any(by_symbol.get(row['symbol']) != row['id'] for row in active_stocks)):
        raise ValueError('payload_source_slate_not_covered')
    raw = body.get('sources')
    fields = ('prices_by_id', 'indicators_by_id', 'chips_by_sym', 'sentiment_by_id',
              'real_acc_by_id', 'model_stats_by_id', 'misc_by_id')
    if (not isinstance(raw, dict) or set(raw) != {*fields, 'tag_rows'}
            or any(not isinstance(raw[field], dict) for field in fields) or not isinstance(raw['tag_rows'], list)):
        raise ValueError('payload_source_fields_missing')
    ids, symbols = {row['id'] for row in active_stocks}, {row['symbol'] for row in active_stocks}
    for field in fields:
        keys = {str(sid) for sid in ids} if field.endswith('_by_id') else symbols
        if not keys <= set(raw[field]):
            raise ValueError('payload_source_slate_values_missing')
    result = {field: {sid: raw[field][str(sid)] for sid in ids if str(sid) in raw[field]}
              if field.endswith('_by_id') else {symbol: raw[field][symbol] for symbol in symbols if symbol in raw[field]}
              for field in fields}
    result['tag_rows'] = raw['tag_rows']
    for field in ('prices_by_id', 'indicators_by_id', 'sentiment_by_id'):
        for stock in active_stocks:
            rows = result[field].get(stock['id'], [])
            if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get('date'), str)
                    or row['date'][:10] > decision_date for row in rows):
                raise ValueError('payload_source_future_or_invalid_rows')
    for symbol in symbols:
        rows = result['chips_by_sym'].get(symbol, [])
        if not isinstance(rows, list) or any(not isinstance(row, dict) or not isinstance(row.get('date'), str)
                or row['date'][:10] > decision_date for row in rows):
            raise ValueError('payload_source_future_or_invalid_rows')
    # Returned lists/dicts must not alias the state artifact or another slate.
    return deepcopy(result) if copy_data else result


class VerifiedPayloadSources:
    """Synchronous read-only builder view; never hand its rows to a mutating owner."""
    def __init__(self, packet, decision_date):
        self.packet, self.decision_date = packet, decision_date
        self.raw = _read_frozen_payload_sources(packet, packet['stocks'], decision_date, copy_data=False)
        self.identities = {r['symbol']: r['id'] for r in packet['stocks']}

    def read(self, packet, stocks, decision_date):
        if packet is not self.packet or decision_date != self.decision_date:
            raise ValueError('payload_source_verified_view_changed')
        if (len({r['symbol'] for r in stocks}) != len(stocks)
                or any(self.identities.get(r['symbol']) != r['id'] for r in stocks)):
            raise ValueError('payload_source_slate_not_covered')
        return self.raw


def build_payloads(
    active_stocks: list[dict],
    market_env: MarketEnv,
    adaptive_params: dict,
    barrier_params: dict,
    lifecycle_weights: dict[str, float],
    decision_date: str,
    trading_config: dict | None = None,
    *, frozen_sources: dict | None = None, verified_sources: VerifiedPayloadSources | None = None,
) -> list[PredictPayload]:
    """
    Build PredictPayload list for all active stocks.

    Strategy: bulk-load all per-stock data in ~10 queries (vs 8 ? N stocks),
    then assemble payloads in-memory.
    """
    if not active_stocks:
        return []

    try:
        date.fromisoformat(decision_date)
    except (TypeError, ValueError) as exc:
        raise ValueError("build_payloads requires an ISO decision_date") from exc

    started = time.monotonic()
    source_packet = frozen_sources if frozen_sources is not None else capture_payload_sources(active_stocks, decision_date)
    raw = (verified_sources.read(source_packet, active_stocks, decision_date) if verified_sources
           else _read_frozen_payload_sources(source_packet, active_stocks, decision_date))
    read_seconds = time.monotonic() - started
    prices_by_id, indicators_by_id = raw['prices_by_id'], raw['indicators_by_id']
    chips_by_sym, sentiment_by_id = raw['chips_by_sym'], raw['sentiment_by_id']
    real_acc_by_id, model_stats_by_id = raw['real_acc_by_id'], raw['model_stats_by_id']
    misc_by_id, tag_rows = raw['misc_by_id'], raw['tag_rows']
    sym_to_sector: dict[str, str] = {}
    for r in tag_rows:
        sym_to_sector[r["symbol"]] = r["tag"]

    # Build sector encoding (same as retrain_trigger)
    all_sectors = sorted(set(sym_to_sector.values()))
    sector_enc = {s: i for i, s in enumerate(all_sectors)}

    # Per-stock returns for cross-sectional features
    stock_returns: dict[str, tuple[float, float]] = {}  # symbol ??(r1d, r5d)
    for stock in active_stocks:
        px = prices_by_id.get(stock["id"], [])
        if len(px) >= 6:
            cl = float(px[-1].get("close", 0))
            cl1 = float(px[-2].get("close", 0))
            cl5 = float(px[-6].get("close", 0))
            r1d = (cl - cl1) / cl1 if cl1 > 0 else 0
            r5d = (cl - cl5) / cl5 if cl5 > 0 else 0
            stock_returns[stock["symbol"]] = (r1d, r5d)

    # Sector averages
    sector_agg: dict[str, list[tuple[float, float]]] = {}
    for sym, (r1d, r5d) in stock_returns.items():
        tag = sym_to_sector.get(sym, "")
        if tag:
            sector_agg.setdefault(tag, []).append((r1d, r5d))
    sector_avg: dict[str, tuple[float, float]] = {}
    for tag, rets in sector_agg.items():
        sector_avg[tag] = (
            sum(r[0] for r in rets) / len(rets),
            sum(r[1] for r in rets) / len(rets),
        )

    # ?? Assemble payloads ???????????????????????????????????????????????????
    payloads: list[PredictPayload] = []
    base_env = asdict(market_env)
    for stock in active_stocks:
        sid = stock["id"]
        symbol = stock["symbol"]
        misc = misc_by_id.get(sid, {})

        # Per-stock market_env override (margin / retail / revenue)
        env_for_stock = {
            **base_env,
            "revenue_yoy": misc.get("revenue_yoy"),
            "revenue_mom": misc.get("revenue_mom"),
            "revenue": misc.get("revenue"),
            "eps": misc.get("eps"),
            "roe": misc.get("roe"),
            "pe": misc.get("pe"),
            "pb": misc.get("pb"),
            "dividend_yield": misc.get("dividend_yield"),
            "margin_balance": misc.get("margin_balance"),
            "short_ratio": misc.get("short_ratio"),
            "margin_change_5d": None,  # bulk load skipped, fallback null (worker behavior)
            "retail_pct": misc.get("retail_pct"),
        }

        if misc.get("per_stock_ts") is not None:
            env_for_stock["per_stock_ts"] = misc["per_stock_ts"]
        latest_price = prices_by_id.get(sid, [])[-1] if prices_by_id.get(sid) else {}
        stock_meta = _build_stock_meta(symbol, sym_to_sector, sector_enc, sector_avg, stock_returns, prices_by_id.get(sid, []))
        stock_meta = build_stock_meta_with_segment(stock_meta, stock, latest_price)

        payloads.append(PredictPayload(
            stock_id=sid,
            symbol=symbol,
            prices=prices_by_id.get(sid, []),
            indicators=indicators_by_id.get(sid, []),
            chips=chips_by_sym.get(symbol, []),
            sentiment_scores=sentiment_by_id.get(sid, []),
            horizon=14,
            real_accuracies=real_acc_by_id.get(sid, {}),
            model_stats=model_stats_by_id.get(sid, {}),
            market=stock.get("market") or "TW",
            market_env=env_for_stock,
            adaptive_params=adaptive_params,
            trading_config=trading_config or {},
            lifecycle_weights=lifecycle_weights,
            barrier_params=barrier_params,
            stock_meta=stock_meta,
            runtime_options={
                "embedded_time_series": False,
                "embedded_state_space": False,
                "owner": "daily_pipeline_v2.batch_predict",
            },
        ))

    logger.info("[payload_builder] Built %d payloads read_seconds=%.1f assemble_seconds=%.1f",
                len(payloads), read_seconds, time.monotonic() - started - read_seconds)
    return payloads


# ============================================================================
# Card #955 Item B (955-wait) — Additive PG-Native SQL Constants & Builders
# (D1 execution path untouched byte-for-byte)
# ============================================================================

PAYLOAD_MARKET_RISK_PG_SQL = (
    "SELECT date, risk_level, risk_score, risk_summary "
    "FROM core.market_risk WHERE date = $1 ORDER BY id ASC LIMIT 1"
)

PAYLOAD_MARKET_BREADTH_PG_SQL = (
    "SELECT date, advance_ratio, bull_alignment_pct "
    "FROM market.market_breadth WHERE date <= $1 ORDER BY date DESC LIMIT 5"
)

PAYLOAD_FINLAB_TAXONOMY_INDUSTRY_TAGS_PG_SQL = """
SELECT symbol, tag
  FROM (
    SELECT symbol, tag,
           ROW_NUMBER() OVER (
             PARTITION BY symbol
             ORDER BY sv_compat.sqlite_date(as_of_date) DESC, tag ASC, tag_type ASC, source ASC
           ) AS rn
      FROM market.finlab_taxonomy_tags
     WHERE tag_type = 'industry'
       AND source = 'finlab.security_categories'
       AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date($1)
  ) AS sub
 WHERE rn = 1
""".strip()


def _pg_placeholders(count: int, start: int = 1) -> str:
    if count <= 0:
        raise ValueError("pg_placeholder_count_must_be_positive")
    return ",".join(f"${i}" for i in range(start, start + count))


def build_payload_stock_prices_pg_sql(stock_count: int, years: int) -> str:
    ph = _pg_placeholders(stock_count, 1)
    p_lo = stock_count + 1
    p_hi = stock_count + 2
    yrs = int(years)
    return (
        f"SELECT stock_id, date, open, high, low, close, volume, adj_close, avg_price "
        f"FROM market.stock_prices "
        f"WHERE stock_id IN ({ph}) "
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_lo}, '-{yrs} years')) "
        f"AND date <= sv_compat.sqlite_date(${p_hi}) "
        f"ORDER BY stock_id ASC, date ASC"
    )


def build_payload_canonical_prices_pg_sql(symbol_count: int, years: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_lo = symbol_count + 1
    p_hi = symbol_count + 2
    p_asof = symbol_count + 3
    yrs = int(years)
    return (
        f"SELECT stock_id AS symbol, date, close, adj_close, as_of_date "
        f"FROM market.canonical_market_daily "
        f"WHERE stock_id IN ({ph}) AND source = 'finlab.price' "
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_lo}, '-{yrs} years')) "
        f"AND date <= sv_compat.sqlite_date(${p_hi}) "
        f"AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date(${p_asof}) "
        f"ORDER BY stock_id ASC, date ASC, source ASC"
    )


def build_payload_indicators_pg_sql(stock_count: int, years: int) -> str:
    ph = _pg_placeholders(stock_count, 1)
    p_lo = stock_count + 1
    p_hi = stock_count + 2
    yrs = int(years)
    return (
        f'SELECT stock_id, date, ma5, ma10, ma20, ma60, rsi14, '
        f'       macd_hist AS "macdHist", bb_upper, bb_lower, atr14, '
        f'       plus_di14, minus_di14, adx14, parabolic_sar, cci20, '
        f'       volume_weighted_rsi14, volume_momentum_divergence_13_27_10 '
        f'FROM market.technical_indicators '
        f'WHERE stock_id IN ({ph}) '
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_lo}, '-{yrs} years')) "
        f'AND date <= sv_compat.sqlite_date(${p_hi}) '
        f'ORDER BY stock_id ASC, date ASC'
    )


def build_payload_chip_data_pg_sql(symbol_count: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_base = symbol_count + 1
    p_mod = symbol_count + 2
    p_hi = symbol_count + 3
    return (
        f"SELECT symbol, date, foreign_net, trust_net, dealer_net, "
        f"       margin_balance, short_balance "
        f"FROM market.chip_data "
        f"WHERE symbol IN ({ph}) "
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_base}, ${p_mod})) "
        f"AND date <= sv_compat.sqlite_date(${p_hi}) "
        f"ORDER BY symbol ASC, date ASC"
    )


def build_payload_canonical_chip_pg_sql(symbol_count: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_base = symbol_count + 1
    p_mod = symbol_count + 2
    p_hi = symbol_count + 3
    p_asof = symbol_count + 4
    return (
        f"SELECT stock_id AS symbol, date, market_segment, foreign_net, trust_net, dealer_net, "
        f"       margin_balance, short_balance, source, as_of_date "
        f"FROM market.canonical_chip_daily "
        f"WHERE stock_id IN ({ph}) "
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_base}, ${p_mod})) "
        f"AND date <= sv_compat.sqlite_date(${p_hi}) "
        f"AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date(${p_asof}) "
        f"ORDER BY stock_id ASC, date ASC, source ASC"
    )


def build_payload_canonical_broker_flow_pg_sql(symbol_count: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_base = symbol_count + 1
    p_mod = symbol_count + 2
    p_hi = symbol_count + 3
    p_asof = symbol_count + 4
    return (
        f"SELECT stock_id AS symbol, date, market_segment, net_shares, estimated_amount, "
        f"       broker_count, concentration, source, as_of_date "
        f"FROM market.canonical_broker_flow_daily "
        f"WHERE stock_id IN ({ph}) "
        f"AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(${p_base}, ${p_mod})) "
        f"AND date <= sv_compat.sqlite_date(${p_hi}) "
        f"AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date(${p_asof}) "
        f"ORDER BY stock_id ASC, date ASC, source ASC"
    )


def build_payload_model_accuracy_pg_sql(stock_count: int) -> str:
    ph = _pg_placeholders(stock_count, 1)
    return (
        f"SELECT stock_id, model_name, accuracy, profit_factor, expectancy, "
        f"       avg_win_pct, avg_loss_pct, avg_trade_pnl_r, "
        f"       hit_target_rate, hit_stop_rate "
        f"FROM learning.model_accuracy "
        f"WHERE stock_id IN ({ph}) AND period = '30d' AND total_count >= 5"
    )


def build_payload_margin_latest_pg_sql(stock_count: int) -> str:
    ph = _pg_placeholders(stock_count, 1)
    p_date = stock_count + 1
    return (
        f"SELECT m1.stock_id, m1.margin_balance, m1.short_ratio "
        f"FROM market.margin_data m1 "
        f"INNER JOIN ("
        f"  SELECT stock_id, MAX(replace(date, '-', '')) AS max_date "
        f"  FROM market.margin_data WHERE stock_id IN ({ph}) AND replace(date, '-', '') <= replace(${p_date}, '-', '') GROUP BY stock_id"
        f") m2 ON m1.stock_id = m2.stock_id AND replace(m1.date, '-', '') = m2.max_date"
    )


def build_payload_shareholding_latest_pg_sql(stock_count: int) -> str:
    ph = _pg_placeholders(stock_count, 1)
    p_date = stock_count + 1
    p_created = stock_count + 2
    return (
        f"SELECT s1.stock_id, s1.retail_pct "
        f"FROM market.shareholding s1 "
        f"INNER JOIN ("
        f"  SELECT stock_id, MAX(replace(date, '-', '')) AS max_date "
        f"  FROM market.shareholding WHERE stock_id IN ({ph}) AND replace(date, '-', '') <= replace(${p_date}, '-', '') "
        f"  AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(created_at, '+8 hours')) <= ${p_created} GROUP BY stock_id"
        f") s2 ON s1.stock_id = s2.stock_id AND replace(s1.date, '-', '') = s2.max_date"
    )


def build_payload_canonical_revenue_latest_pg_sql(symbol_count: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_month = symbol_count + 1
    p_asof = symbol_count + 2
    return (
        f"SELECT stock_id AS symbol, yoy AS revenue_yoy, mom AS revenue_mom, revenue "
        f"FROM ("
        f"  SELECT r.*, ROW_NUMBER() OVER ("
        f"    PARTITION BY r.stock_id ORDER BY r.revenue_month DESC, r.as_of_date DESC, r.source ASC"
        f"  ) AS rn "
        f"  FROM market.canonical_revenue_monthly r "
        f"  WHERE r.stock_id IN ({ph}) "
        f"    AND r.revenue_month <= ${p_month} "
        f"    AND r.as_of_date <= ${p_asof}"
        f") AS sub WHERE rn = 1"
    )


def build_payload_canonical_fundamentals_pg_sql(symbol_count: int) -> str:
    ph = _pg_placeholders(symbol_count, 1)
    p_avail = symbol_count + 1
    p_asof = symbol_count + 2
    return (
        f"SELECT f.stock_id AS symbol, f.eps, f.roe, f.pe, f.pb, f.dividend_yield "
        f"FROM market.canonical_fundamental_features f "
        f"WHERE f.stock_id IN ({ph}) "
        f"  AND f.available_date <= ${p_avail} "
        f"  AND f.as_of_date <= ${p_asof} "
        f"  AND f.source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation') "
        f"ORDER BY f.stock_id ASC, f.available_date DESC, f.period DESC, f.source ASC"
    )
