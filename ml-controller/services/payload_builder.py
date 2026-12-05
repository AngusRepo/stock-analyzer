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
from concurrent.futures import ThreadPoolExecutor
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
# A TW date takes US values at most this many calendar days old. The sealed training capture owns the
# bound: it is the train/serve date contract, not a tunable trading parameter.
from services.training_us_capture import US_QUOTE_MAX_STALE_DAYS as US_SESSION_MAX_STALE_DAYS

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
ADAPTIVE_PARAMS_LOOKBACK_DAYS = 7
ADAPTIVE_PARAMS_PROBE_WAVE = 4


def _adaptive_param_key_candidates(run_date: str | None = None) -> list[str]:
    keys: list[str] = []
    if run_date:
        try:
            run_dt = date.fromisoformat(str(run_date)[:10])
        except ValueError:
            run_dt = None
        if run_dt:
            for offset in range(0, ADAPTIVE_PARAMS_LOOKBACK_DAYS + 1):
                keys.append(f"{ADAPTIVE_PARAMS_KV_KEY}:{(run_dt - timedelta(days=offset)).isoformat()}")
    keys.append(ADAPTIVE_PARAMS_KV_KEY)
    return keys


def load_effective_adaptive_params(run_date: str | None = None) -> dict:
    """Load KV adaptive params and resolve P8 regime overrides for ML runtime."""
    from services.verified_read_observation import observation_active
    raw: dict | None = None
    source_key = ADAPTIVE_PARAMS_KV_KEY
    candidates = _adaptive_param_key_candidates(run_date)
    # Most dated keys are 404s, so probe a wave at a time; the first hit in
    # candidate order still wins and no wave starts after one has a hit.
    # UI observation scopes live in a ContextVar pool threads do not inherit.
    wave = 1 if observation_active() else ADAPTIVE_PARAMS_PROBE_WAVE
    for start in range(0, len(candidates), wave):
        keys = candidates[start:start + wave]
        with ThreadPoolExecutor(max_workers=len(keys)) as pool:
            values = list(pool.map(lambda key: kv_client.get_json(key, default=None), keys))
        hit = next(((key, value) for key, value in zip(keys, values) if isinstance(value, dict) and value), None)
        if hit:
            source_key, raw = hit
            break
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
    """?梁 market environment ??撠? worker line 1124-1147"""
    risk_score: float = 50.0
    risk_level: str = "medium"
    twii_return_1d: Optional[float] = None
    twii_return_5d: Optional[float] = None
    twii_bias_20d: Optional[float] = None
    market_proxy_symbol: Optional[str] = None
    market_proxy_source: Optional[str] = None
    market_proxy_latest_date: Optional[str] = None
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

# Frozen v1 stored-risk level cuts. Owner: trading:risk_config.portfolio.riskLevelThresholds.storedV1
# (Worker riskConfig.ts default); this fallback reconstruction only mirrors it.
STORED_RISK_V1_LEVEL_CUTS_DEFAULT = (25.0, 45.0, 65.0, 85.0)


def _stored_risk_v1_level_cuts() -> tuple[float, ...]:
    try:
        cfg = kv_client.get_json("trading:risk_config", default=None) or {}
        cuts = ((cfg.get("portfolio") or {}).get("riskLevelThresholds") or {}).get("storedV1")
    except Exception:  # noqa: BLE001 - KV unavailable keeps the frozen v1 default
        cuts = None
    if (isinstance(cuts, list) and len(cuts) == 4
            and all(isinstance(c, (int, float)) and not isinstance(c, bool) and math.isfinite(c) and 0 <= c <= 100 for c in cuts)
            and all(cuts[i] < cuts[i + 1] for i in range(3))):
        return tuple(float(c) for c in cuts)
    if cuts is not None:
        # The Worker blocks on the same invalid value; this fallback history keeps the frozen v1 cuts but says so.
        logger.error("[payload_builder] trading:risk_config storedV1 invalid, using frozen v1 cuts: %r", cuts)
    return STORED_RISK_V1_LEVEL_CUTS_DEFAULT


def _stored_risk_v1_level(score: float, cuts: tuple[float, ...]) -> str:
    for cut, name in zip(cuts, ("green", "yellow", "orange", "red")):
        if score <= cut:
            return name
    return "black"


def _load_market_symbol_price_rows(
    symbols: list[str],
    run_date: str,
    *,
    limit: int,
) -> list[dict]:
    """Resolve Core identities, then read PIT prices from Market without a cross-D1 JOIN."""
    clean_symbols = _dedupe_preserve_order(
        [str(symbol).strip() for symbol in symbols if str(symbol).strip()]
    )
    if not clean_symbols:
        return []
    placeholders = ",".join("?" * len(clean_symbols))
    identities = CORE_D1_CLIENT.query(
        f"SELECT id, symbol FROM stocks WHERE symbol IN ({placeholders})",
        clean_symbols,
    )
    symbol_by_id = {
        int(row["id"]): str(row["symbol"])
        for row in identities
        if row.get("id") is not None and row.get("symbol")
    }
    if not symbol_by_id:
        return []
    stock_ids = list(symbol_by_id)
    id_placeholders = ",".join("?" * len(stock_ids))
    rows = MARKET_D1_CLIENT.query(
        f"SELECT stock_id, date, close, adj_close FROM stock_prices "
        f"WHERE stock_id IN ({id_placeholders}) AND date <= ? "
        f"ORDER BY date DESC, stock_id ASC LIMIT ?",
        [*stock_ids, run_date, max(1, int(limit))],
    )
    resolved = [
        {**row, "symbol": symbol_by_id.get(int(row["stock_id"]))}
        for row in rows
        if row.get("stock_id") is not None and int(row["stock_id"]) in symbol_by_id
    ]
    return sorted(
        resolved,
        key=lambda row: (str(row.get("date") or ""), str(row.get("symbol") or "") == "TAIEX"),
        reverse=True,
    )


def _etf_adjusted_closes(rows: list[dict]) -> list[float | None]:
    """0050 adj_close per row, positional; NULL or non-positive stays None (no raw-close fallback)."""
    values: list[float | None] = []
    for row in rows:
        try:
            number = float(row["adj_close"]) if row.get("adj_close") is not None else None
        except (TypeError, ValueError):
            number = None
        values.append(number if number is not None and math.isfinite(number) and number > 0 else None)
    return values


def _window_return(
    values: list[float | None], i: int, lag: int, *, short_history: float | None = None
) -> float | None:
    """(v[i] - v[i-lag]) / v[i-lag]; None when either end is None; short_history when i < lag."""
    if i < 0 or values[i] is None:
        return None
    if i < lag:
        return short_history
    prev = values[i - lag]
    return None if not prev else (values[i] - prev) / prev


def _window_bias_20d(
    values: list[float | None], i: int, *, min_index: int, short_history: float | None = None
) -> float | None:
    """(v[i] - MA20) / MA20 over v[i-19..i]; None when any value in it is None; short_history when i < min_index."""
    if i < 0 or values[i] is None:
        return None
    if i < min_index:
        return short_history
    window = values[i - 19:i + 1]
    if any(value is None for value in window):
        return None
    ma20 = sum(window) / 20
    return (values[i] - ma20) / ma20 if ma20 else None


class UsSessionAsOf:
    """us_market_signals rows read as of a TW business date D.

    A row is visible to D when it holds a US session strictly before D (us_session_date < D) and
    was captured for a TW date no later than D (date <= D; the backfilled US-keyed rows always
    satisfy this). D takes the latest visible session. Several rows can hold one ^GSPC session
    (weekend and US-holiday TW keys, a stale vendor bar): the latest capture visible to D wins.
    A capture keyed after D is never used for D even when its ^GSPC bar is old, because its
    ^VIX, DXY and HY may already carry a later session (2026-08-31 DXY was US 08-28).
    """

    def __init__(self, rows: list[dict]):
        by_session: dict[str, list[dict]] = {}
        for row in rows:
            session = str(row.get("us_session_date") or "")
            if not session:
                continue
            date.fromisoformat(session)
            by_session.setdefault(session, []).append(row)
        for captures in by_session.values():
            captures.sort(key=lambda r: (str(r.get("date") or ""), str(r.get("available_at") or "")))
        self.sessions = sorted(by_session)
        self._rows = by_session

    def _lookup(self, tw_date: str) -> tuple[str, dict] | None:
        import bisect
        day = date.fromisoformat(tw_date)
        for i in range(bisect.bisect_left(self.sessions, tw_date) - 1, -1, -1):
            session = self.sessions[i]
            if (day - date.fromisoformat(session)).days > US_SESSION_MAX_STALE_DAYS:
                return None
            visible = [r for r in self._rows[session] if str(r.get("date") or "") <= tw_date]
            if visible:
                return session, visible[-1]
        return None

    def session_for(self, tw_date: str) -> str | None:
        found = self._lookup(tw_date)
        return None if found is None else found[0]

    def at(self, tw_date: str) -> dict | None:
        found = self._lookup(tw_date)
        return None if found is None else found[1]


def load_market_env(
    run_date: str, *, include_pipeline_context: bool = True
) -> tuple[MarketEnv, dict, dict, dict[str, float], dict]:
    """
    Load shared market data + adaptive_params + barrier_params + lifecycle_weights + trading_config.

    Returns:
        (market_env, adaptive_params, barrier_params, lifecycle_weights, trading_config)

    HMM callers can omit pipeline-only configuration and model serving context.
    Maps to worker/src/index.ts:1013-1075.
    """
    # ?? 1. Latest market_risk row ???????????????????????????????????????????
    risk_rows = CORE_D1_CLIENT.query(
        "SELECT date, risk_level, risk_score, risk_summary "
        "FROM market_risk WHERE date <= ? ORDER BY date DESC LIMIT 1",
        [run_date],
    )
    risk_row = risk_rows[0] if risk_rows else {}

    # ?? 2. TAIEX 25 days for twii returns ???????????????????????????????????
    # Resolve one point-in-time market proxy. TAIEX is canonical when it is
    # sufficiently populated and as fresh as 0050; otherwise use 0050 explicitly.
    raw_twii_rows = _load_market_symbol_price_rows(
        ["TAIEX", "^TWII"],
        run_date,
        limit=520,
    )
    twii_by_date: dict[str, dict] = {}
    for row in raw_twii_rows or []:
        date_key = str(row.get("date") or "")
        if not date_key:
            continue
        existing = twii_by_date.get(date_key)
        if existing is None or str(row.get("symbol") or "") == "TAIEX":
            twii_by_date[date_key] = row
    twii_rows = [twii_by_date[key] for key in sorted(twii_by_date)][-260:]

    raw_etf_rows = _load_market_symbol_price_rows(
        ["0050"],
        run_date,
        limit=800,
    )
    etf_rows = list(reversed(raw_etf_rows or []))

    latest_twii_date = str(twii_rows[-1].get("date") or "") if twii_rows else ""
    latest_etf_date = str(etf_rows[-1].get("date") or "") if etf_rows else ""
    use_twii = len(twii_rows) >= 20 and latest_twii_date >= latest_etf_date
    market_proxy_rows = twii_rows if use_twii else etf_rows
    market_proxy_symbol = (
        str(market_proxy_rows[-1].get("symbol") or ("TAIEX" if use_twii else "0050"))
        if market_proxy_rows else None
    )
    market_proxy_source = "stock_prices_twii" if use_twii else "stock_prices_0050_fallback"
    market_proxy_latest_date = str(market_proxy_rows[-1].get("date") or "") if market_proxy_rows else None
    # 0050 is read on its adjusted series: its raw close has the 2025-06 4:1 split and cash
    # dividends. A NULL adj_close leaves the metrics it feeds None; it never falls back to close.
    market_proxy_closes = (
        [float(row["close"]) for row in market_proxy_rows if row.get("close") is not None]
        if use_twii else _etf_adjusted_closes(market_proxy_rows)
    )
    latest_proxy_index = len(market_proxy_closes) - 1
    twii_1d = _window_return(market_proxy_closes, latest_proxy_index, 1)
    twii_5d = _window_return(market_proxy_closes, latest_proxy_index, 5)
    twii_bias_20d = _window_bias_20d(market_proxy_closes, latest_proxy_index, min_index=19)
    history_map: dict[str, dict] = {}

    # 3a. market_risk ?潘????交??券?
    history_rows = CORE_D1_CLIENT.query(
        "SELECT * FROM ("
        "  SELECT date, risk_score, risk_level, twii_bias AS market_bias_20d, twii_close, "
        "         foreign_consecutive_sell, foreign_net_5d, limit_down_count, limit_down_pct, "
        "         adl_value, adl_trend "
        "  FROM market_risk WHERE date <= ? ORDER BY date DESC LIMIT 500"
        ") ORDER BY date ASC",
        [run_date],
    )
    adl_trend_map = {"up": 1.0, "flat": 0.0, "down": -1.0}
    valid_twii_closes: list[float] = []
    for row in history_rows:
        try:
            close = float(row.get("twii_close"))
        except (TypeError, ValueError):
            continue
        prev1 = valid_twii_closes[-1] if valid_twii_closes else None
        prev5 = valid_twii_closes[-5] if len(valid_twii_closes) >= 5 else None
        history_map[row["date"]] = {
            "market_proxy_symbol": "TAIEX",
            "market_proxy_source": "market_risk_twii_close",
            "risk_score": row.get("risk_score"),
            "risk_level": row.get("risk_level"),
            "market_bias_20d": row.get("market_bias_20d"),
            "market_return_1d": (close - prev1) / prev1 if prev1 else 0.0,
            "market_return_5d": (close - prev5) / prev5 if prev5 else 0.0,
            "foreign_consecutive_sell": row.get("foreign_consecutive_sell", 0),
            "foreign_net_5d_market": row.get("foreign_net_5d", 0),
            # NULL stays None so the breadth fallback below can fill it; 0 is a real value.
            "limit_down_count": row.get("limit_down_count"),
            "limit_down_pct": row.get("limit_down_pct"),
            "adl_value": row.get("adl_value"),
            "adl_trend_numeric": adl_trend_map.get(str(row.get("adl_trend") or "")),
        }
        valid_twii_closes.append(close)
    # US-DATE-ALIGN: us_market_signals.date is the US trading date up to 2026-03-26 and the TW
    # pre-open date from 2026-03-28, so a same-date merge shifted the old history by one session.
    # Join as of the recorded US session instead: TW date D sees the last session strictly before D
    # (the rule of training_us_capture.read_us_quote_history), from captures keyed no later than D.
    # Rows without us_session_date are not yet backfilled and are left out rather than guessed.
    us_rows = MARKET_D1_CLIENT.query(
        "SELECT date, us_session_date, available_at, vix_close, hy_spread, hy_spread_chg, "
        "sox_return, gspc_return, dxy_return, sentiment "
        "FROM us_market_signals WHERE us_session_date < ? AND date <= ? "
        "ORDER BY us_session_date ASC, available_at ASC",
        [run_date, run_date],
    )
    us_asof = UsSessionAsOf(us_rows or [])

    # 3b. 0050 ETF fallback + ADL from full market prices
    # 3c. ADL (Advance/Decline Line) ??瘥銝撞摰嗆 - 銝?摰嗆?敞蝛?
    # 敺撣 stock_prices 蝞?銝?鞈?market_risk 銵?
    adl_rows = MARKET_D1_CLIENT.query(
        "SELECT date, advance_count AS advances, decline_count AS declines, bull_alignment_pct "
        "FROM market_breadth WHERE date <= ? ORDER BY date ASC",
        [run_date],
    )
    # ADL in the unit market_risk.adl_value stores (Worker marketRisk.ts fetchADL): net advances
    # summed over the last 5 market_breadth sessions; trend = S5 - S1 beyond +/-50.
    # Under 5 sessions or a NULL count in the window leaves the date absent, never 0.
    adl_by_date: dict[str, tuple[float, float]] = {}  # {date: (adl_value, adl_trend_numeric)}
    advance_ratio_by_date: dict[str, float] = {}  # {date: advance_ratio}
    bull_by_date: dict[str, float] = {}  # {date: market_breadth.bull_alignment_pct (%)}
    if adl_rows:
        net_history: list[float | None] = []
        for row in adl_rows:
            advances = row.get("advances") or 0
            declines = row.get("declines") or 0
            known = row.get("advances") is not None and row.get("declines") is not None
            net_history.append(float(advances - declines) if known else None)
            window = net_history[-5:]
            if len(window) == 5 and None not in window:
                adl_value = sum(window)
                diff = adl_value - window[0]
                trend = 1.0 if diff > 50 else (-1.0 if diff < -50 else 0.0)
                adl_by_date[row["date"]] = (adl_value, trend)
            if row.get("bull_alignment_pct") is not None:
                bull_by_date[row["date"]] = float(row["bull_alignment_pct"])
            # advance_ratio for Wave 2 time-series
            total = advances + declines
            advance_ratio_by_date[row["date"]] = round(advances / total, 4) if total > 0 else 0.5
        logger.info(f"[payload_builder] ADL computed for {len(adl_by_date)} dates from stock_prices")

    # 3d. Limit down from market_breadth; a NULL count or sample size stays None.
    breadth_rows = MARKET_D1_CLIENT.query(
        "SELECT date, "
        "  COALESCE(sample_size, advance_count + decline_count + unchanged_count) AS total, "
        "  limit_down_count "
        "FROM market_breadth WHERE date >= '2023-01-01' AND date <= ? ORDER BY date ASC",
        [run_date],
    )
    breadth_by_date: dict[str, tuple[float, float]] = {}  # {date: (limit_down_count, limit_down_pct)}
    if breadth_rows:
        for row in breadth_rows:
            total = row.get("total")
            ld_count = row.get("limit_down_count")
            ld_pct = round(ld_count / total, 4) if ld_count is not None and total else None
            breadth_by_date[row["date"]] = (ld_count, ld_pct)
        logger.info(f"[payload_builder] Breadth computed for {len(breadth_by_date)} dates")

    if etf_rows:
        v1_level_cuts: tuple[float, ...] | None = None  # read lazily, once, only when a fallback row is built
        etf_adjusted = _etf_adjusted_closes(etf_rows)
        skipped_null_adj = 0
        for i, row in enumerate(etf_rows):
            date_str = row["date"]
            # Fail closed per date: a NULL adj_close on this row or inside its 1d/5d/MA20 window
            # leaves the date without a 0050 fallback (like ADL above); raw close is never used.
            market_return_1d = _window_return(etf_adjusted, i, 1, short_history=0.0)
            market_return_5d = _window_return(etf_adjusted, i, 5, short_history=0.0)
            bias_20d = _window_bias_20d(etf_adjusted, i, min_index=20, short_history=0.0)
            adl_val, adl_trend = adl_by_date.get(date_str, (None, None))
            ld_count, ld_pct = breadth_by_date.get(date_str, (None, None))

            if date_str in history_map:
                existing = history_map[date_str]
                if existing.get("market_bias_20d") is None and bias_20d is not None:
                    existing["market_bias_20d"] = round(bias_20d, 6)
                if existing.get("market_return_1d") is None and market_return_1d is not None:
                    existing["market_return_1d"] = round(market_return_1d, 6)
                if existing.get("market_return_5d") is None and market_return_5d is not None:
                    existing["market_return_5d"] = round(market_return_5d, 6)
                if existing.get("adl_value") is None:
                    existing["adl_value"] = adl_val
                    existing["adl_trend_numeric"] = adl_trend
                if existing.get("limit_down_count") is None:
                    existing["limit_down_count"] = ld_count
                    existing["limit_down_pct"] = ld_pct
                existing.setdefault("bull_alignment_pct", bull_by_date.get(date_str))
                continue
            if market_return_1d is None or market_return_5d is None or bias_20d is None:
                skipped_null_adj += 1
                continue

            risk_score = 0
            vix = (us_asof.at(date_str) or {}).get("vix_close")
            if vix is not None:
                if vix >= 40: risk_score += 35
                elif vix >= 30: risk_score += 25
                elif vix >= 20: risk_score += 15
                elif vix >= 15: risk_score += 5
            absolute_bias_pct = abs(bias_20d * 100) if bias_20d else 0
            if absolute_bias_pct >= 10: risk_score += 15
            elif absolute_bias_pct >= 6: risk_score += 8
            elif absolute_bias_pct >= 3: risk_score += 3
            # Worker calcRiskScore: ADL down +8; bull alignment (%) <20 +8, <30 +4; missing adds nothing.
            if adl_trend is not None and adl_trend < 0: risk_score += 8
            bull_alignment = bull_by_date.get(date_str)
            if bull_alignment is not None and bull_alignment < 20: risk_score += 8
            elif bull_alignment is not None and bull_alignment < 30: risk_score += 4
            risk_score = min(100, risk_score)
            if v1_level_cuts is None:
                v1_level_cuts = _stored_risk_v1_level_cuts()
            risk_level = _stored_risk_v1_level(risk_score, v1_level_cuts)

            history_map[date_str] = {
                "market_proxy_symbol": "0050",
                "market_proxy_source": "stock_prices_0050_fallback",
                "risk_score": risk_score,
                "risk_level": risk_level,
                "market_bias_20d": round(bias_20d, 6),
                "market_return_1d": round(market_return_1d, 6),
                "market_return_5d": round(market_return_5d, 6),
                "foreign_consecutive_sell": 0,
                "foreign_net_5d_market": 0,
                "limit_down_count": ld_count,
                "limit_down_pct": ld_pct,
                "adl_value": adl_val,
                "adl_trend_numeric": adl_trend,
                "bull_alignment_pct": bull_by_date.get(date_str),
            }
        if skipped_null_adj:
            logger.warning(
                "[payload_builder] 0050 fallback skipped %s dates with NULL adj_close in window",
                skipped_null_adj,
            )
        logger.info(
            "[payload_builder] Market history: %s valid TAIEX rows + %s 0050 rows = %s total dates",
            len(valid_twii_closes),
            len(etf_rows),
            len(history_map),
        )
    # ?? 3e. Merge US signals + advance_ratio into history_map (Wave 2 time-series) ??
    us_sent_map = {"bullish": 1.0, "neutral": 0.0, "bearish": -1.0}
    merged_us = 0
    for date_str in history_map:
        us_data = us_asof.at(date_str)
        if us_data is None:
            continue
        history_map[date_str]["us_sox_return"] = us_data.get("sox_return") or 0.0
        history_map[date_str]["us_gspc_return"] = us_data.get("gspc_return") or 0.0
        history_map[date_str]["us_dxy_return"] = us_data.get("dxy_return") or 0.0
        history_map[date_str]["us_hy_spread"] = us_data.get("hy_spread") or 3.5
        history_map[date_str]["us_hy_spread_chg"] = us_data.get("hy_spread_chg") or 0.0
        history_map[date_str]["us_vix"] = us_data.get("vix_close") or 20.0
        history_map[date_str]["us_sentiment_score"] = us_sent_map.get(
            str(us_data.get("sentiment") or "neutral"), 0.0
        )
        merged_us += 1
    # advance_ratio from ADL computation
    for date_str, ar_val in advance_ratio_by_date.items():
        if date_str in history_map:
            history_map[date_str]["advance_ratio"] = ar_val
    if merged_us:
        logger.info(f"[payload_builder] Merged {merged_us} US signal dates + {len(advance_ratio_by_date)} advance_ratio dates into history_map")
    logger.info("[payload_builder] US as-of join: sessions=%s latest_session=%s tw_dates_with_us=%s",
                len(us_asof.sessions), us_asof.sessions[-1] if us_asof.sessions else None, merged_us)

    # ?? 4. US leading signals (KV us:leading:{date}) ????????????????????????
    us_signal = kv_client.get_json(f"us:leading:{run_date}", default={}) or {}

    # ?? 5. Latest market_breadth ????????????????????????????????????????????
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

    # ?? 6. Adaptive params from KV ??????????????????????????????????????????
    if include_pipeline_context:
        adaptive_params = load_effective_adaptive_params(run_date=run_date)

        # ?? 7. Trading config ??barrier_params ??????????????????????????????????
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

        # 8. Champion eligibility from the exact D1 serving registry.
        lifecycle_weights = _load_lifecycle_weights_from_registry()
    else:
        adaptive_params = {}
        barrier_params = {}
        lifecycle_weights = {}
        trading_cfg = {}

    # ?? Build MarketEnv ?????????????????????????????????????????????????????
    market_env = MarketEnv(
        risk_score=50 if risk_row.get("risk_score") is None else risk_row["risk_score"],
        risk_level=risk_row.get("risk_level") or "medium",
        twii_return_1d=twii_1d,
        twii_return_5d=twii_5d,
        twii_bias_20d=twii_bias_20d,
        market_proxy_symbol=market_proxy_symbol,
        market_proxy_source=market_proxy_source,
        market_proxy_latest_date=market_proxy_latest_date,
        history=history_map,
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
        # A legacy mirror can retain raw-close substitutes from older writes.
        # Prefer the observable canonical adjustment without rebasing the series.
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
                row['adj_close_source'] = 'legacy.stock_prices'
                if observed is None or observed.get('adj_close') is None:
                    continue
                adjusted = float(observed['adj_close'])
                close = float(observed['close'])
                if (not math.isfinite(adjusted) or adjusted <= 0
                        or not math.isfinite(close) or close <= 0
                        or not math.isclose(close, float(row['close']), rel_tol=1e-8, abs_tol=1e-8)):
                    raise ValueError('payload_canonical_adjusted_price_basis_invalid')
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


# Rows a manual backfill wrote (worker twNewsIngest.ts) carry this source suffix; PIT reads skip them.
NEWS_BACKFILL_SOURCE_SUFFIX = ":backfill"

# Groups news by (stock, TW calendar date, after the evening cutoff); _bulk_load_sentiment folds the
# groups into TW trading-day buckets. The raw published_at range seeks idx_news_stock_date; the two
# julianday() filters are the exact point-in-time bounds. Binds: cutoff TW time, chunk ids...,
# as_of (lower), as_of (upper), cutoff UTC, cutoff UTC, backfill LIKE pattern.
SENTIMENT_BUCKET_SQL = (
    "SELECT stock_id, date(published_at, '+8 hours') AS tw_date, "
    "       CASE WHEN time(published_at, '+8 hours') > ? THEN 1 ELSE 0 END AS after_cutoff, "
    "       SUM(CASE sentiment WHEN 'positive' THEN 1 WHEN 'negative' THEN -1 ELSE 0 END) AS score_sum, "
    "       COUNT(*) AS n "
    "FROM news WHERE stock_id IN ({placeholders}) "
    "AND published_at >= date(?, '-181 days') "
    "AND published_at < date(?, '+2 days') "
    "AND julianday(published_at) <= julianday(?) "
    "AND julianday(created_at) <= julianday(?) "
    "AND COALESCE(source, '') NOT LIKE ? "
    "GROUP BY stock_id, tw_date, after_cutoff "
    "ORDER BY stock_id ASC, tw_date ASC"
)


def sentiment_cutoff_utc(as_of_date: str) -> str:
    """The evening payload freeze of `as_of_date` (chip_pit.RULE_CUTOFF_TW, Taiwan time) in UTC ISO."""
    from services.chip_pit import rule_cutoff
    return rule_cutoff(as_of_date).strftime("%Y-%m-%dT%H:%M:%SZ")


def _bulk_load_sentiment(
    stock_ids: list[int],
    limit: int = 90,
    *,
    as_of_date: str,
    read_holiday=None,
) -> dict[int, list[dict]]:
    """Daily news sentiment per stock on Taiwan trading days, point-in-time at as_of's evening cutoff.

    Bucket: a row published at Taiwan time t belongs to t's TW date when that date is a trading day and
    t is at or before the 21:45 evening cutoff (chip_pit.RULE_CUTOFF_TW), otherwise to the next trading
    day. Visible: published_at and created_at (first ingest) at or before the cutoff of as_of_date, so a
    replay sees exactly what the evening run could; backfilled rows are never read. Calendar: weekend +
    holiday: KV (tw_trading_calendar, strict). Pass one memoized `read_holiday` across chunks.
    """
    if not stock_ids:
        return {}
    from services.chip_pit import RULE_CUTOFF_TW
    from services.tw_trading_calendar import is_trading_day, memoized_reader, next_trading_day
    date.fromisoformat(as_of_date)
    cutoff_utc = sentiment_cutoff_utc(as_of_date)
    cutoff_tw = RULE_CUTOFF_TW + ":00"
    rows: list[dict] = []
    for chunk in _d1_bind_chunks(stock_ids):
        placeholders = ",".join("?" * len(chunk))
        rows.extend(MARKET_D1_CLIENT.query(
            SENTIMENT_BUCKET_SQL.format(placeholders=placeholders),
            [cutoff_tw, *chunk, as_of_date, as_of_date, cutoff_utc, cutoff_utc, "%" + NEWS_BACKFILL_SOURCE_SUFFIX],
            timeout=60.0,
        ))
    reader = read_holiday or memoized_reader()
    tw_dates = sorted({str(r["tw_date"]) for r in rows if r.get("tw_date")})
    # Warm the holiday cache in parallel (one KV read per weekday); the bucket walk below is then local.
    weekdays = [d for d in tw_dates if date.fromisoformat(d).weekday() < 5]
    if weekdays:
        with ThreadPoolExecutor(max_workers=8) as executor:
            list(executor.map(lambda d: reader("holiday:" + d), weekdays))
    bucket_of: dict[tuple[str, int], str] = {}
    sums: dict[int, dict[str, list[float]]] = {}
    for r in rows:
        sid = r["stock_id"]
        key = (str(r["tw_date"]), int(r["after_cutoff"] or 0))
        if key not in bucket_of:
            day, late = key
            bucket_of[key] = day if not late and is_trading_day(day, read_holiday=reader) else next_trading_day(day, read_holiday=reader)
        bucket = bucket_of[key]
        if bucket > as_of_date:
            continue
        acc = sums.setdefault(sid, {}).setdefault(bucket, [0.0, 0.0])
        acc[0] += float(r["score_sum"] or 0)
        acc[1] += float(r["n"] or 0)
    grouped: dict[int, list[dict]] = {sid: [] for sid in stock_ids}
    for sid, by_day in sums.items():
        if sid in grouped:
            grouped[sid] = [{"date": day, "score": total / count}
                            for day, (total, count) in sorted(by_day.items()) if count > 0]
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
