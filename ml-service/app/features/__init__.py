"""
features/__init__.py — 特徵工程 (StockVision 2.0)

零 Pandas 原則：全面使用 Polars → NumPy 直接對接。
Triple Barrier Label (Prado 2018) 保留作為 SLTP 執行層使用。
2.0 新增：Cross-sectional rank label 在 P1 實作。
"""
import os
import hashlib
import json
from functools import reduce
from pathlib import Path
import numpy as np
import polars as pl
from typing import Optional
from app.feature_data_quality import join_available_history, require_unique_dates, feature_missing_masks

# ── Thread 控制（避免與 NumPy/torch 搶 CPU）──────────────────────────────────
# Modal container CPU 配置：prep=1 CPU, train=L4 GPU (~4 CPU), selection=L4 (~4 CPU)
# 策略：Polars 和 NumPy 各拿一半 CPU，避免超訂
_cpu_count = os.cpu_count() or 2
_threads_per_lib = max(1, _cpu_count // 2)
os.environ.setdefault("POLARS_MAX_THREADS", str(_threads_per_lib))
os.environ.setdefault("OMP_NUM_THREADS", str(_threads_per_lib))
os.environ.setdefault("MKL_NUM_THREADS", str(_threads_per_lib))


# ── Triple Barrier Label (Prado 2018) ────────────────────────────────────────
def compute_triple_barrier_labels(
    close: np.ndarray,
    high: np.ndarray,
    low: np.ndarray,
    atr14: np.ndarray,
    upper_atr_mult: float = 3.0,
    lower_atr_mult: float = 2.0,
    upper_pct_cap: float = 0.07,
    lower_pct_cap: float = 0.03,
    max_days: int = 20,
) -> np.ndarray:
    """
    三重屏障標籤（純 NumPy 版）：
      1 = 先觸及上界（停利）→ 賺錢交易
      0 = 先觸及下界（停損）→ 虧錢交易
      NaN = 到期平倉或資料不足

    Input 必須是 np.ndarray（零 Pandas 原則）。
    """
    n = len(close)
    labels = np.full(n, np.nan, dtype=np.float64)

    for i in range(n - 1):
        price = close[i]
        if np.isnan(price) or price <= 0:
            continue

        atr = atr14[i] if not np.isnan(atr14[i]) else price * 0.02
        upper_barrier = price + min(atr * upper_atr_mult, price * upper_pct_cap)
        lower_barrier = price - min(atr * lower_atr_mult, price * lower_pct_cap)

        end_idx = min(i + max_days, n - 1)
        if end_idx <= i:
            continue

        for j in range(i + 1, end_idx + 1):
            h = high[j]
            lo = low[j]
            if np.isnan(h) or np.isnan(lo):
                continue
            hit_upper = h >= upper_barrier
            hit_lower = lo <= lower_barrier
            if hit_upper and hit_lower:
                c_j = close[j] if not np.isnan(close[j]) else price
                labels[i] = 1.0 if c_j >= price else 0.0
                break
            elif hit_upper:
                labels[i] = 1.0
                break
            elif hit_lower:
                labels[i] = 0.0
                break

    return labels


# ── Helper: safe division ────────────────────────────────────────────────────
def _safe_div(num: pl.Expr, den: pl.Expr, default: float = 0.0) -> pl.Expr:
    """Safe division: replace inf/NaN with default."""
    return (
        pl.when(den != 0)
        .then(num / den)
        .otherwise(pl.lit(default))
        .fill_nan(default)
        .fill_null(default)
    )


# ── Cross-sectional Rank Label (2.0) ─────────────────────────────────────────
def compute_cross_sectional_rank(
    pooled: pl.DataFrame,
    return_col: str = "target_5d",
    date_col: str = "_date",
) -> pl.DataFrame:
    """
    Cross-sectional rank label: 每天所有股票的 forward return 排名 → 0~1 percentile。

    為什麼用 rank 不用 binary:
      - Binary label 在牛市 70% 標 UP，model 學的是「市場漲」不是「誰比較強」
      - Rank 每天都有 0~1 分佈，消除 beta，model 學的是「相對強度」
      - IC 0.03 vs 0.05 可區分好壞，accuracy 0.51 vs 0.54 看不出差異

    參數:
      pooled: 已 concat 所有股票的 Polars DataFrame（需含 return_col + date_col）
      return_col: 用來排名的欄位（default: target_5d = 未來 5 日報酬率）
      date_col: 日期欄位（default: _date）

    回傳:
      新增 target_rank 欄位的 DataFrame（0 = 當日最弱，1 = 當日最強）
    """
    if return_col not in pooled.columns or date_col not in pooled.columns:
        # Fallback: 無法 rank，填 0.5（中性）
        return pooled.with_columns(pl.lit(0.5).alias("target_rank"))

    # per-date rank: 同一天的所有股票排名 → 除以當天總數 → [0, 1]
    return pooled.with_columns(
        pl.col(return_col)
        .rank(method="average")
        .over(date_col)
        .truediv(
            pl.col(return_col).count().over(date_col)
        )
        .alias("target_rank")
    )


def _clip_expr(expr: pl.Expr, lo: float, hi: float) -> pl.Expr:
    """Clip expression to [lo, hi]."""
    return expr.clip(lo, hi)


# ── Trend Quality (pure NumPy, reused across timeframes) ─────────────────────
def _trend_quality(arr: np.ndarray) -> tuple[float, float, float]:
    """Return (slope/mean, r2, residual/mean) for a price array."""
    n = len(arr)
    x = np.arange(n, dtype=np.float64)
    y = arr.astype(np.float64)
    mean_y = y.mean()
    if mean_y == 0 or np.isnan(mean_y):
        return 0.0, 0.0, 0.0
    x_mean = x.mean()
    ss_xy = ((x - x_mean) * (y - mean_y)).sum()
    ss_xx = ((x - x_mean) ** 2).sum()
    if ss_xx == 0:
        return 0.0, 0.0, 0.0
    slope = ss_xy / ss_xx
    intercept = mean_y - slope * x_mean
    y_pred = slope * x + intercept
    ss_res = ((y - y_pred) ** 2).sum()
    ss_tot = ((y - mean_y) ** 2).sum()
    r2 = 1 - ss_res / ss_tot if ss_tot > 0 else 0.0
    residual = (y[-1] - y_pred[-1]) / mean_y
    return slope / mean_y, r2, residual


def _compute_trend_arrays(close_vals: np.ndarray, window: int, n: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Compute BETA/RSQR/RESI arrays for a given window."""
    beta = np.zeros(n, dtype=np.float64)
    rsqr = np.zeros(n, dtype=np.float64)
    resi = np.zeros(n, dtype=np.float64)
    for i in range(window - 1, n):
        b, r2, res = _trend_quality(close_vals[i - window + 1: i + 1])
        beta[i] = b
        rsqr[i] = r2
        resi[i] = res
    return (
        np.clip(beta, -0.1, 0.1),
        np.clip(rsqr, 0, 1),
        np.clip(resi, -0.2, 0.2),
    )


def _imax_imin_numpy(high_vals: np.ndarray, low_vals: np.ndarray, window: int, n: int) -> tuple[np.ndarray, np.ndarray]:
    """Compute IMAX/IMIN (time-cycle extremes) via NumPy — Polars has no rolling argmax."""
    imax = np.full(n, 0.5, dtype=np.float64)
    imin = np.full(n, 0.5, dtype=np.float64)
    for i in range(window - 1, n):
        h_win = high_vals[i - window + 1: i + 1]
        l_win = low_vals[i - window + 1: i + 1]
        imax[i] = (window - 1 - np.argmax(h_win)) / window
        imin[i] = (window - 1 - np.argmin(l_win)) / window
    return imax, imin


# ══════════════════════════════════════════════════════════════════════════════
# build_feature_matrix — 核心特徵工程 (Polars 版)
# ══════════════════════════════════════════════════════════════════════════════
def build_feature_matrix(
    prices: list[dict],
    indicators: list[dict],
    chips: list[dict],
    sentiment_scores: list[dict],
    market_env: dict | None = None,
    barrier_params: dict | None = None,
    stock_meta: dict | None = None,
    historical_training: bool = False,
    pit_contract_version: str | None = None,
) -> pl.DataFrame:
    """
    整合所有資料來源，建立特徵矩陣。
    回傳 Polars DataFrame，含 features + target_5d + target_dir。
    pit_contract_version: apply that PIT contract's availability lags (C28-02), fixed
    feature windows (NEW-75) and registry feature definitions;
    None keeps the pre-contract output byte-identical.
    """
    pit_lags, pit_windows, pit_definitions = {}, {}, {}
    if pit_contract_version is not None:
        from ..pit_contract import feature_definitions, feature_lags, feature_windows
        pit_lags = feature_lags(pit_contract_version)
        pit_windows = feature_windows(pit_contract_version)
        pit_definitions = feature_definitions(pit_contract_version)
    # ── 1. Prices base frame ─────────────────────────────────────────────────
    # infer_schema_length=None: D1 JSON 混 int/float（如 close=106 vs 105.5），需掃全量推斷
    df = (
        pl.DataFrame(prices, infer_schema_length=None)
        .with_columns(pl.col("date").cast(pl.Date))
        .sort("date")
    )
    require_unique_dates(df, "prices")
    raw_target = df.select(
        pl.when((pl.col("open").shift(-1) > 0) & (pl.col("close").shift(-5) > 0)
                & pl.col("open").shift(-1).is_finite() & pl.col("close").shift(-5).is_finite())
        .then(pl.col("close").shift(-5) / pl.col("open").shift(-1) - 1.0)
        .otherwise(None).alias("target_5d")
    ).to_series()
    num_cols = ["close", "high", "low", "open", "volume", "adj_close"]
    for col in num_cols:
        if col in df.columns:
            df = df.with_columns(pl.col(col).cast(pl.Float64, strict=False))

    if "adj_close" not in df.columns:
        df = df.with_columns(pl.col("close").alias("adj_close"))

    # ── 2. Technical indicators join ─────────────────────────────────────────
    if indicators:
        df_ind = (
            pl.DataFrame(indicators, infer_schema_length=None)
            .with_columns(pl.col("date").cast(pl.Date))
        )
        require_unique_dates(df_ind, "indicators")
        ind_num_cols = [c for c in df_ind.columns if c != "date"]
        for col in ind_num_cols:
            df_ind = df_ind.with_columns(pl.col(col).cast(pl.Float64, strict=False))
        df = df.join(df_ind, on="date", how="left", suffix="_ind")

    close = df["close"]
    high = df["high"] if "high" in df.columns else close
    low = df["low"] if "low" in df.columns else close

    # Fill each missing observation causally; testing whole-column availability
    # lets a later indicator record change how the past was reconstructed.
    def _fill_indicator(name: str, fallback: pl.Expr) -> None:
        nonlocal df
        if name in df.columns:
            source = pl.col(name).cast(pl.Float64, strict=False)
            fallback = pl.when(source.is_finite()).then(source).otherwise(fallback)
        df = df.with_columns(fallback.alias(name))

    for window in (5, 10, 20, 60):
        _fill_indicator(f"ma{window}", pl.col("close").rolling_mean(window))
    delta = pl.col("close").diff()
    gain = delta.clip(0, None).rolling_mean(14)
    loss = (-delta.clip(None, 0)).rolling_mean(14)
    _fill_indicator("rsi14", 100.0 - 100.0 / (1.0 + _safe_div(gain, loss, 1.0)))
    macd_fallback = pl.col("close").ewm_mean(span=12, adjust=False) - pl.col("close").ewm_mean(span=26, adjust=False)
    signal_fallback = macd_fallback.ewm_mean(span=9, adjust=False)
    _fill_indicator("macd", macd_fallback)
    _fill_indicator("macd_signal", signal_fallback)
    _fill_indicator("macd_hist", macd_fallback - signal_fallback)
    _fill_indicator("macdHist", pl.col("macd_hist"))
    _fill_indicator("atr14", pl.max_horizontal(
        pl.col("high") - pl.col("low"),
        (pl.col("high") - pl.col("close").shift(1)).abs(),
        (pl.col("low") - pl.col("close").shift(1)).abs(),
    ).rolling_mean(14))
    mid = pl.col("close").rolling_mean(20)
    std = pl.col("close").rolling_std(20)
    _fill_indicator("bb_mid", mid)
    _fill_indicator("bb_upper", mid + 2 * std)
    _fill_indicator("bb_lower", mid - 2 * std)

    # Historical keys are availability dates. Join before deriving chip ratios.
    df = join_available_history(df, (market_env or {}).get("per_stock_ts") or {})

    # ── 3. Chips features ────────────────────────────────────────────────────
    if chips:
        df_chip = (
            pl.DataFrame(chips, infer_schema_length=None)
            .with_columns(pl.col("date").cast(pl.Date))
        )
        require_unique_dates(df_chip, "chips")
        chip_cols = [
            "foreign_net", "trust_net", "dealer_net",
            "margin_balance", "short_balance",
            "broker_net_shares", "broker_estimated_amount",
            "broker_count", "broker_concentration",
        ]
        for col in chip_cols:
            if col in df_chip.columns:
                df_chip = df_chip.with_columns(pl.col(col).cast(pl.Float64, strict=False))
        avail_chip = [c for c in chip_cols if c in df_chip.columns]
        df = df.join(df_chip.select(["date"] + avail_chip), on="date", how="left", suffix="_chip")
        overlaps = [c for c in avail_chip if c + "_chip" in df.columns]
        if overlaps:
            df = df.with_columns([pl.coalesce(c, c + "_chip").alias(c) for c in overlaps])
            df = df.drop([c + "_chip" for c in overlaps])

        # institutional_net = foreign + trust + dealer
        fn = pl.col("foreign_net").fill_null(0.0) if "foreign_net" in df.columns else pl.lit(0.0)
        tn = pl.col("trust_net").fill_null(0.0) if "trust_net" in df.columns else pl.lit(0.0)
        dn = pl.col("dealer_net").fill_null(0.0) if "dealer_net" in df.columns else pl.lit(0.0)
        df = df.with_columns((fn + tn + dn).alias("institutional_net"))
        df = df.with_columns([
            pl.col("institutional_net").rolling_sum(5).alias("chip_5d"),
            (pl.col("foreign_net").fill_null(0.0) if "foreign_net" in df.columns else pl.lit(0.0))
            .rolling_sum(5).alias("foreign_5d"),
        ])

        # Tier 0: dealer features
        dealer = pl.col("dealer_net").fill_null(0.0) if "dealer_net" in df.columns else pl.lit(0.0)
        df = df.with_columns(dealer.rolling_sum(5).alias("dealer_5d"))
        df = df.with_columns(
            _clip_expr(
                _safe_div(pl.col("dealer_5d"), pl.col("chip_5d")),
                -5.0, 5.0
            ).alias("dealer_ratio_5d")
        )

    # A value first usable n price rows after its availability date (contract
    # lag_sessions). Rows are this stock's sessions, so a suspension only delays.
    lagged = [(name, lag) for name, lag in pit_lags.items() if name in df.columns]
    if lagged:
        df = df.with_columns([pl.col(name).forward_fill().shift(lag).alias(name) for name, lag in lagged])

    # margin_balance time-series features
    if "margin_balance" in df.columns:
        df = df.with_columns(pl.col("margin_balance").forward_fill().alias("margin_balance"))
        vol_close = pl.col("volume").fill_null(1.0) * pl.col("close").fill_null(1.0)
        df = df.with_columns(
            _clip_expr(_safe_div(pl.col("margin_balance"), vol_close), 0.0, 10.0)
            .alias("margin_ratio")
        )
        # NOTE: shift(5) assumes 5 consecutive rows = 5 trading days. If data has
        # gaps (holidays, trading halts), the actual calendar span may differ.
        # Accepted tradeoff: date-aware shift requires date join (complex + slow).
        # Models are trained on this definition, so changing it requires retrain.
        df = df.with_columns(
            _clip_expr(
                _safe_div(
                    pl.col("margin_balance") - pl.col("margin_balance").shift(5),
                    pl.col("margin_balance").shift(5),
                ),
                -1.0, 1.0
            ).alias("margin_change_5d_ts")
        )

    if "short_balance" in df.columns:
        df = df.with_columns(pl.col("short_balance").forward_fill().alias("short_balance"))
        df = df.with_columns(
            _clip_expr(
                _safe_div(
                    pl.col("short_balance") - pl.col("short_balance").shift(5),
                    pl.col("short_balance").shift(5),
                ),
                -1.0, 1.0
            ).alias("short_change_5d")
        )
        # short_squeeze_proxy
        ret_5d_expr = _safe_div(
            pl.col("close") - pl.col("close").shift(5),
            pl.col("close").shift(5),
        ).clip(0.0, None)
        short_incr = pl.when(pl.col("short_balance") > pl.col("short_balance").shift(5)).then(1.0).otherwise(0.0)
        df = df.with_columns((ret_5d_expr * short_incr).clip(0.0, 1.0).alias("short_squeeze_proxy"))

    # ── 4. Sentiment features ────────────────────────────────────────────────
    # Keep V2 feature schema stable even when chip sources are absent.
    chip_feature_defaults = {
        "institutional_net": 0.0,
        "chip_5d": 0.0,
        "foreign_5d": 0.0,
        "dealer_5d": 0.0,
        "dealer_ratio_5d": 0.0,
        "margin_ratio": 0.0,
        "margin_change_5d_ts": 0.0,
        "short_change_5d": 0.0,
        "short_squeeze_proxy": 0.0,
    }
    missing_chip_feature_exprs = [
        pl.lit(default).alias(name)
        for name, default in chip_feature_defaults.items()
        if name not in df.columns
    ]
    if missing_chip_feature_exprs:
        df = df.with_columns(missing_chip_feature_exprs)

    if sentiment_scores:
        df_sent = (
            pl.DataFrame(sentiment_scores, infer_schema_length=None)
            .with_columns([
                pl.col("date").cast(pl.Date),
                pl.col("score").cast(pl.Float64, strict=False).alias("sentiment"),
            ])
            .select(["date", "sentiment"])
        )
        require_unique_dates(df_sent, "sentiment")
        df = df.join(df_sent, on="date", how="left", suffix="_sent")
        df = df.with_columns([
            pl.col("sentiment").forward_fill(limit=5).alias("sentiment"),
        ])
        df = df.with_columns([
            pl.col("sentiment").is_not_null().cast(pl.Float64).alias("has_sentiment"),
            pl.col("sentiment").fill_null(0.0).alias("sentiment"),
        ])
        df = df.with_columns(
            pl.col("sentiment").rolling_mean(3).fill_null(0.0).alias("sentiment_3d")
        )
    else:
        df = df.with_columns([
            pl.lit(0.0).alias("sentiment"),
            pl.lit(0.0).alias("has_sentiment"),
            pl.lit(0.0).alias("sentiment_3d"),
        ])

    # ── 5. VWAP features ────────────────────────────────────────────────────
    if pit_contract_version is not None:
        # Per row under a PIT contract: a whole-window coverage test would let later
        # rows decide how an earlier row was built (E6, PIT-P0 7).
        _typical_p = (pl.col("high").fill_null(pl.col("close")) + pl.col("low").fill_null(pl.col("close")) + pl.col("close")) / 3.0
        _avg_p = pl.col("avg_price").cast(pl.Float64, strict=False).forward_fill() if "avg_price" in df.columns else pl.lit(None, pl.Float64)
        df = df.with_columns(_avg_p.fill_null(_typical_p).alias("_avg_p"))
    elif "avg_price" in df.columns and df["avg_price"].cast(pl.Float64, strict=False).is_not_null().sum() > len(df) * 0.1:
        df = df.with_columns(pl.col("avg_price").cast(pl.Float64, strict=False).forward_fill().alias("_avg_p"))
    else:
        df = df.with_columns(
            ((pl.col("high").fill_null(pl.col("close")) + pl.col("low").fill_null(pl.col("close")) + pl.col("close")) / 3.0)
            .alias("_avg_p")
        )
    df = df.with_columns([
        _clip_expr(_safe_div(pl.col("close") - pl.col("_avg_p"), pl.col("_avg_p")), -0.5, 0.5).alias("vwap_bias"),
        pl.col("_avg_p").rolling_mean(5).alias("vwap_5d"),
    ])
    df = df.with_columns(
        _clip_expr(
            _safe_div(pl.col("close") - pl.col("vwap_5d"), pl.col("vwap_5d")),
            -0.5, 0.5
        ).alias("vwap_bias_5d")
    )
    df = df.drop("_avg_p")

    # ── 6. Derived price features ────────────────────────────────────────────
    adj = pl.col("adj_close")
    df = df.with_columns([
        _safe_div(adj - adj.shift(1), adj.shift(1)).alias("return_1d"),
        _safe_div(adj - adj.shift(3), adj.shift(3)).alias("return_3d"),
        _safe_div(adj - adj.shift(5), adj.shift(5)).alias("return_5d"),
        _safe_div(adj - adj.shift(10), adj.shift(10)).alias("return_10d"),
    ])
    df = df.with_columns([
        pl.col("return_1d").rolling_std(5).alias("volatility_5d"),
        pl.col("return_1d").rolling_std(20).alias("volatility_20d"),
    ])

    if "bb_upper" in df.columns and "bb_lower" in df.columns:
        bb_range = pl.col("bb_upper") - pl.col("bb_lower")
        df = df.with_columns(
            _safe_div(pl.col("close") - pl.col("bb_lower"), bb_range).alias("bb_position")
        )

    if "volume" in df.columns:
        df = df.with_columns([
            _clip_expr(
                _safe_div(pl.col("volume"), pl.col("volume").rolling_mean(5)),
                0.1, 10.0
            ).alias("vol_ratio_5d"),
            _clip_expr(
                _safe_div(pl.col("volume"), pl.col("volume").rolling_mean(20)),
                0.1, 10.0
            ).alias("vol_ratio_20d"),
        ])

    if "ma20" in df.columns:
        df = df.with_columns(
            _safe_div(pl.col("close") - pl.col("ma20"), pl.col("ma20")).alias("ma20_bias")
        )
    if "ma60" in df.columns:
        df = df.with_columns(
            _safe_div(pl.col("close") - pl.col("ma60"), pl.col("ma60")).alias("ma60_bias")
        )

    # Tier 0.5: raw bias
    if "ma5" in df.columns:
        df = df.with_columns(
            _safe_div(pl.col("close") - pl.col("ma5"), pl.col("ma5")).alias("ma5_bias")
        )
    if "ma10" in df.columns:
        df = df.with_columns(
            _safe_div(pl.col("close") - pl.col("ma10"), pl.col("ma10")).alias("ma10_bias")
        )
    if "bb_upper" in df.columns:
        df = df.with_columns(pl.col("bb_upper").alias("bb_upper_raw"))
    if "bb_lower" in df.columns:
        df = df.with_columns(pl.col("bb_lower").alias("bb_lower_raw"))

    # ── 7. Market env history join (Wave 1+2) ────────────────────────────────
    # market_risk.risk_level is green..black; low..extreme is the retired vocabulary kept for old payloads.
    risk_map = {"green": 0.0, "yellow": 0.5, "orange": 1.0, "red": 1.25, "black": 1.5,
                "low": 0.0, "medium": 0.5, "high": 1.0, "extreme": 1.5}
    market_history: dict = market_env.get("history", {}) if market_env else {}

    if market_history:
        mh_records = []
        for date_str, row in market_history.items():
            rec = {"date": date_str}
            rec["market_risk_score"] = float(row.get("risk_score", 50) or 50) / 100.0
            rec["market_risk_level"] = risk_map.get(str(row.get("risk_level", "medium")).lower(), 0.5)
            for col in ["market_return_1d", "market_return_5d", "market_bias_20d",
                        "foreign_consecutive_sell", "foreign_net_5d_market",
                        "limit_down_count", "limit_down_pct", "adl_value", "adl_trend_numeric",
                        "us_sox_return", "us_gspc_return", "us_dxy_return",
                        "us_hy_spread", "us_hy_spread_chg", "us_vix",
                        "us_sentiment_score", "advance_ratio", "bull_alignment_pct"]:
                rec[col] = float(row.get(col, 0) or 0)
            mh_records.append(rec)

        mh_df = (
            pl.DataFrame(mh_records, infer_schema_length=None)
            .with_columns(pl.col("date").cast(pl.Date))
            .sort("date")
        )
        # Only join columns that exist
        mh_join_cols = [c for c in mh_df.columns if c != "date" and c not in df.columns]
        if mh_join_cols:
            df = df.join(mh_df.select(["date"] + mh_join_cols), on="date", how="left")

    # Fill defaults for market env columns
    market_defaults = {
        "market_risk_score": 0.5, "market_risk_level": 0.5,
        "market_return_1d": 0.0, "market_return_5d": 0.0, "market_bias_20d": 0.0,
        "foreign_consecutive_sell": 0.0, "foreign_net_5d_market": 0.0,
        "limit_down_count": 0.0, "limit_down_pct": 0.0,
        "adl_value": 0.0, "adl_trend_numeric": 0.0,
    }
    for col, default in market_defaults.items():
        if col not in df.columns:
            df = df.with_columns(pl.lit(default).alias(col))
        else:
            df = df.with_columns(pl.col(col).fill_null(default))

    # stock_vs_market
    df = df.with_columns(
        _clip_expr(
            _safe_div(
                _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(5), pl.col("adj_close").shift(5)),
                pl.col("market_return_5d").abs().clip(1e-8, None),
            ),
            -5.0, 5.0
        ).alias("stock_vs_market")
    )

    # ── 8. FinLab factors ────────────────────────────────────────────────────
    # linear_factor: risk-adjusted momentum / volume
    if "volume" in df.columns:
        ret_60d = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(60), pl.col("adj_close").shift(60))
        abs_ret_sum = pl.col("return_1d").abs().rolling_sum(60)
        vol_avg = pl.col("volume").rolling_mean(60)
        raw_intent = _safe_div(ret_60d, abs_ret_sum) / vol_avg.clip(1.0, None)
        # Rolling rank: only use past data (no lookahead). Per-stock time-sorted → Polars rank() is positional.
        pit_intent = raw_intent.fill_nan(None)
        valid_window_count = (
            pit_intent.is_not_null()
            .cast(pl.Float64)
            .rolling_sum(window_size=252, min_samples=1)
        )
        df = df.with_columns(
            pl.when(valid_window_count >= 20)
            .then(
                pit_intent.rolling_rank(window_size=252, method="average", min_samples=20)
                .truediv(valid_window_count).clip(0.0, 1.0)
            )
            .otherwise(None)
            .alias("linear_factor")
        )
    else:
        df = df.with_columns(pl.lit(0.5).alias("linear_factor"))

    # rsi5_dulling: consecutive RSI(5) > 80
    delta_5 = pl.col("close").diff()
    gain_5 = delta_5.clip(0, None).rolling_mean(5)
    loss_5 = (-delta_5.clip(None, 0)).rolling_mean(5)
    rsi_5_expr = pl.lit(100.0) - pl.lit(100.0) / (pl.lit(1.0) + _safe_div(gain_5, loss_5, 1.0))
    df = df.with_columns(rsi_5_expr.fill_null(50.0).alias("_rsi5"))
    # Consecutive > 80 count (compute in numpy — Polars has no cumsum-reset)
    rsi5_vals = df["_rsi5"].to_numpy()
    above_80 = (rsi5_vals > 80).astype(int)
    consec = np.zeros(len(above_80), dtype=int)
    for i in range(len(above_80)):
        if above_80[i]:
            consec[i] = consec[i - 1] + 1 if i > 0 else 1
        else:
            consec[i] = 0
    df = df.with_columns(
        pl.Series("rsi5_dulling", np.clip(consec, 0, 10) / 10.0, dtype=pl.Float64)
    )
    df = df.drop("_rsi5")

    # keltner_position
    if "ma20" in df.columns and "atr14" in df.columns:
        df = df.with_columns(
            _clip_expr(
                _safe_div(pl.col("close") - pl.col("ma20"), pl.col("atr14") * 1.5),
                -3.0, 3.0
            ).alias("keltner_position")
        )
    else:
        df = df.with_columns(pl.lit(0.0).alias("keltner_position"))

    # ── 9. Alpha158 Core (Tier A) ────────────────────────────────────────────
    o = pl.col("open") if "open" in df.columns else pl.col("close")
    h_expr = pl.col("high") if "high" in df.columns else pl.col("close")
    l_expr = pl.col("low") if "low" in df.columns else pl.col("close")

    df = df.with_columns([
        _clip_expr(_safe_div(pl.col("close") - o, o), -0.2, 0.2).alias("KMID"),
        _clip_expr(_safe_div(h_expr - l_expr, o), 0.0, 0.3).alias("KLEN"),
        _clip_expr(_safe_div(pl.col("close") - o, h_expr - l_expr), -1.0, 1.0).alias("KMID2"),
        _clip_expr(_safe_div(h_expr - pl.max_horizontal(o, pl.col("close")), o), 0.0, 0.2).alias("KUP"),
        _clip_expr(_safe_div(h_expr - pl.max_horizontal(o, pl.col("close")), h_expr - l_expr), 0.0, 1.0).alias("KUP2"),
        _clip_expr(_safe_div(pl.min_horizontal(o, pl.col("close")) - l_expr, o), 0.0, 0.2).alias("KLOW"),
        _clip_expr(_safe_div(pl.min_horizontal(o, pl.col("close")) - l_expr, h_expr - l_expr), 0.0, 1.0).alias("KLOW2"),
        _clip_expr(_safe_div(2 * pl.col("close") - h_expr - l_expr, o), -0.2, 0.2).alias("KSFT"),
        _clip_expr(_safe_div(2 * pl.col("close") - h_expr - l_expr, h_expr - l_expr), -1.0, 1.0).alias("KSFT2"),
    ])

    # Time-Cycle + Trend Quality → NumPy (no rolling argmax/custom fn in Polars)
    n = len(df)
    close_np = df["close"].to_numpy().astype(np.float64)
    high_np = df["high"].to_numpy().astype(np.float64) if "high" in df.columns else close_np
    low_np = df["low"].to_numpy().astype(np.float64) if "low" in df.columns else close_np

    # IMAX/IMIN-20
    if n >= 20:
        imax_20, imin_20 = _imax_imin_numpy(high_np, low_np, 20, n)
        df = df.with_columns([
            pl.Series("IMAX_20", imax_20),
            pl.Series("IMIN_20", imin_20),
            pl.Series("IMXD_20", imax_20 - imin_20),
        ])
    else:
        df = df.with_columns([
            pl.lit(0.5).alias("IMAX_20"),
            pl.lit(0.5).alias("IMIN_20"),
            pl.lit(0.0).alias("IMXD_20"),
        ])

    # Trend Quality: BETA/RSQR/RESI × {5, 10, 20, 60}
    for tf in [5, 10, 20, 60]:
        if n >= tf:
            beta, rsqr, resi = _compute_trend_arrays(close_np, tf, n)
            df = df.with_columns([
                pl.Series(f"BETA_{tf}", beta),
                pl.Series(f"RSQR_{tf}", rsqr),
                pl.Series(f"RESI_{tf}", resi),
            ])
        else:
            df = df.with_columns([
                pl.lit(0.0).alias(f"BETA_{tf}"),
                pl.lit(0.0).alias(f"RSQR_{tf}"),
                pl.lit(0.0).alias(f"RESI_{tf}"),
            ])

    # CNTP/CNTN/CNTD × {5, 10, 20}
    df = df.with_columns([
        (pl.col("close") > pl.col("close").shift(1)).cast(pl.Float64).alias("_up"),
        (pl.col("close") < pl.col("close").shift(1)).cast(pl.Float64).alias("_down"),
    ])
    for tf in [5, 10, 20]:
        df = df.with_columns([
            (pl.col("_up").rolling_sum(tf).fill_null(0.0) / tf).alias(f"CNTP_{tf}"),
            (pl.col("_down").rolling_sum(tf).fill_null(0.0) / tf).alias(f"CNTN_{tf}"),
        ])
        df = df.with_columns(
            (pl.col(f"CNTP_{tf}") - pl.col(f"CNTN_{tf}")).alias(f"CNTD_{tf}")
        )
    df = df.drop(["_up", "_down"])

    # VSTD/WVMA
    if "volume" in df.columns:
        df = df.with_columns([
            pl.col("volume").rolling_std(10).fill_null(0.0).alias("VSTD_10"),
            pl.col("volume").rolling_std(20).fill_null(0.0).alias("VSTD_20"),
        ])
        # WVMA: volume-weighted MA of close
        df = df.with_columns(
            _safe_div(
                (pl.col("close") * pl.col("volume")).rolling_sum(10),
                pl.col("volume").rolling_sum(10),
            ).fill_null(pl.col("close")).alias("WVMA")
        )
    else:
        df = df.with_columns([
            pl.lit(0.0).alias("VSTD_10"),
            pl.lit(0.0).alias("VSTD_20"),
            pl.col("close").alias("WVMA"),
        ])

    # CORR/CORD — Polars pl.rolling_corr() 原生支援
    if n >= 10 and "volume" in df.columns:
        # CORR_10: close vs volume 的 10 日 rolling Pearson 相關（量價背離偵測）
        df = df.with_columns(
            pl.rolling_corr(pl.col("close"), pl.col("volume"), window_size=10)
            .fill_null(0.0).fill_nan(0.0).clip(-1.0, 1.0)
            .alias("CORR_10")
        )
        # CORD_10: return_1d vs volume_change 的 10 日 rolling 相關
        df = df.with_columns(
            _safe_div(
                pl.col("volume") - pl.col("volume").shift(1),
                pl.col("volume").shift(1),
            ).clip(-10.0, 10.0).alias("_vol_chg")
        )
        df = df.with_columns(
            pl.rolling_corr(pl.col("return_1d").fill_null(0.0), pl.col("_vol_chg").fill_null(0.0), window_size=10)
            .fill_null(0.0).fill_nan(0.0).clip(-1.0, 1.0)
            .alias("CORD_10")
        )
        df = df.drop("_vol_chg")
    else:
        df = df.with_columns([
            pl.lit(0.0).alias("CORR_10"),
            pl.lit(0.0).alias("CORD_10"),
        ])

    # ── 10. Wave 2/3 defaults + per_stock_ts join ────────────────────────────
    wave2_defaults = {
        "us_sox_return": 0.0, "us_gspc_return": 0.0, "us_dxy_return": 0.0,
        "us_hy_spread": 3.5, "us_hy_spread_chg": 0.0, "us_vix": 20.0,
        "advance_ratio": 0.5, "bull_alignment_pct": 50.0,
        "us_sentiment_score": 0.0,
    }
    for col, default in wave2_defaults.items():
        if col not in df.columns:
            df = df.with_columns(pl.lit(default).alias(col))
        else:
            df = df.with_columns(pl.col(col).fill_null(default).fill_nan(default))

    # Wave 3: per-stock time-series. A scalar is only a serving fallback when
    # no point-in-time history for that field exists; using the latest scalar
    # before its availability date would leak future fundamentals into train.
    per_stock_ts: dict = market_env.get("per_stock_ts", {}) if market_env else {}

    def _pit_default(name: str, default: float = 0.0) -> float:
        has_history = any(
            isinstance(values, dict) and values.get(name) is not None
            for values in per_stock_ts.values()
        )
        # A latest serving scalar is same-day; a lagged field never falls back to it.
        if has_history or historical_training or name in pit_lags:
            return default
        return safe_float((market_env or {}).get(name), default)

    wave3_defaults = {
        "margin_balance": _pit_default("margin_balance"),
        "short_ratio": _pit_default("short_ratio"),
        "margin_change_5d": _pit_default("margin_change_5d"),
        "retail_pct": _pit_default("retail_pct", 50.0),
        "revenue_yoy": _pit_default("revenue_yoy"),
        "revenue_mom": _pit_default("revenue_mom"),
        "revenue": _pit_default("revenue"),
        "eps": _pit_default("eps"),
        "roe": _pit_default("roe"),
        "pe": _pit_default("pe"),
        "pb": _pit_default("pb"),
        "dividend_yield": _pit_default("dividend_yield"),
        "revenue_growth_yoy": _pit_default("revenue_growth_yoy"),
    }
    # Capture missing source values before compatibility defaults hide gaps.
    source_masks = feature_missing_masks(df, market_env or {}, stock_meta or {}, historical_training,
                                         no_scalar=frozenset(pit_lags))
    if "margin_balance" in df.columns and "margin_change_5d" not in df.columns:
        mb = pl.col("margin_balance").cast(pl.Float64, strict=False).forward_fill()
        df = df.with_columns(_clip_expr(_safe_div(mb - mb.shift(5), mb.shift(5)), -1.0, 1.0).alias("margin_change_5d"))

    for col, default in wave3_defaults.items():
        if col not in df.columns:
            df = df.with_columns(pl.lit(default).alias(col))
        else:
            df = df.with_columns(
                pl.col(col)
                .cast(pl.Float64, strict=False)
                .forward_fill()
                .fill_null(default)
                .fill_nan(default)
            )

    # ── 11. Lag features ─────────────────────────────────────────────────────
    for lag_col in ["rsi14", "macdHist", "vol_ratio_5d"]:
        if lag_col in df.columns:
            df = df.with_columns([
                pl.col(lag_col).shift(1).alias(f"{lag_col}_lag1"),
                pl.col(lag_col).shift(3).alias(f"{lag_col}_lag3"),
            ])
    if "chip_5d" in df.columns:
        df = df.with_columns(pl.col("chip_5d").shift(1).alias("chip_5d_lag1"))

    # Tier C lags
    for tier_c_col in ["margin_ratio", "short_change_5d", "vwap_bias",
                        "KMID", "KLEN", "BETA_20", "RSQR_20"]:
        if tier_c_col in df.columns:
            df = df.with_columns(pl.col(tier_c_col).shift(1).alias(f"{tier_c_col}_lag1"))

    # ── 12. Stock-level features ─────────────────────────────────────────────
    if stock_meta and not historical_training:
        df = df.with_columns([
            pl.lit(_meta_float(stock_meta, "sector_encoded", 0.0)).alias("sector_encoded"),
            pl.lit(_meta_float(stock_meta, "market_cap_bucket", 2.0)).alias("market_cap_bucket"),
            pl.lit(_meta_float(stock_meta, "avg_volume_bucket", 2.0)).alias("avg_volume_bucket"),
            pl.lit(_meta_float(stock_meta, "sector_peer_return_1d", 0.0)).alias("sector_peer_return_1d"),
            pl.lit(_meta_float(stock_meta, "sector_peer_return_5d", 0.0)).alias("sector_peer_return_5d"),
            pl.lit(_meta_float(stock_meta, "stock_vs_sector", 0.0)).alias("stock_vs_sector"),
        ])
    else:
        df = df.with_columns([
            pl.lit(0.0).alias("sector_encoded"),
            pl.lit(2.0).alias("market_cap_bucket"),
            pl.lit(2.0).alias("avg_volume_bucket"),
            pl.lit(0.0).alias("sector_peer_return_1d"),
            pl.lit(0.0).alias("sector_peer_return_5d"),
            pl.lit(0.0).alias("stock_vs_sector"),
        ])

    # ── 13. Rolling Z-score normalization ────────────────────────────────────
    # -- 13. formal137 canonical materialization ---------------------------------
    def _series_scalar(name: str, default: float = 0.0) -> float:
        return safe_float((market_env or {}).get(name), default)

    def _meta_scalar(name: str, default: float = 0.0) -> float:
        if historical_training:
            return default
        return _meta_float(stock_meta or {}, name, default)

    def _feature_col(name: str, default: float | pl.Expr = 0.0) -> pl.Expr:
        if name in df.columns:
            return pl.col(name).cast(pl.Float64, strict=False)
        return default if isinstance(default, pl.Expr) else pl.lit(float(default))

    def _point_in_time_feature(name: str, default: float = 0.0) -> pl.Expr:
        if name in df.columns:
            return pl.col(name).cast(pl.Float64, strict=False)
        if historical_training:
            return pl.lit(default)
        return pl.lit(_series_scalar(name, default))

    # Under a PIT contract the fallback is per row: whether a later indicator
    # record exists must not change how an earlier row was built (E6, PIT-P0 7).
    _vmd_expr = _feature_col("volumeMomentumDivergence132710", _feature_col("CORD_10"))
    if pit_contract_version is not None and "volumeMomentumDivergence132710" in df.columns:
        _vmd_source = pl.col("volumeMomentumDivergence132710").cast(pl.Float64, strict=False)
        _vmd_expr = pl.when(_vmd_source.is_finite()).then(_vmd_source).otherwise(_feature_col("CORD_10"))

    def _add_missing(exprs: list[tuple[str, pl.Expr]]) -> None:
        nonlocal df
        todo = [expr.alias(name) for name, expr in exprs if name not in df.columns]
        if todo:
            df = df.with_columns(todo)

    close_expr = pl.col("close")
    high_expr = _feature_col("high", close_expr)
    low_expr = _feature_col("low", close_expr)
    open_expr = _feature_col("open", close_expr)
    volume_expr = _feature_col("volume")
    # Pre-contract gap forms (raw open against raw previous close).
    gap_down_expr = _safe_div(open_expr - close_expr.shift(1), close_expr.shift(1)).clip(None, 0.0)
    gap_up_expr = _safe_div(open_expr - close_expr.shift(1), close_expr.shift(1)).clip(0.0, None)
    if pit_definitions:
        # Registry definitions under a PIT contract (data/feature_registry/pit_feature_definitions_v1.json):
        # adjusted high/low = raw x same-day adj_close/close, which is FinLab's adj_high/adj_low.
        def _positive(expr: pl.Expr) -> pl.Expr:
            return expr.is_finite() & (expr > 0)

        adj_factor = pl.col("adj_close") / close_expr
        factor_ok = _positive(close_expr) & _positive(pl.col("adj_close"))
        adj_high_expr, adj_low_expr = high_expr * adj_factor, low_expr * adj_factor
        high_ok, low_ok = factor_ok & _positive(high_expr), factor_ok & _positive(low_expr)
        if "tech_gap_down" in pit_definitions:
            spec = pit_definitions["tech_gap_down"]
            defined = high_ok & low_ok.shift(1)
            gap_down_expr = (
                pl.when(defined & (adj_high_expr < adj_low_expr.shift(1) * (1.0 - float(spec["tie_rel_tolerance"]))))
                .then(1.0).when(defined).then(0.0).otherwise(float(spec["undefined_value"])))
        if "tech_gap_up" in pit_definitions:
            spec = pit_definitions["tech_gap_up"]
            defined = low_ok & high_ok.shift(1)
            gap_up_expr = (
                pl.when(defined & (adj_low_expr > adj_high_expr.shift(1) * (1.0 + float(spec["tie_rel_tolerance"]))))
                .then(1.0).when(defined).then(0.0).otherwise(float(spec["undefined_value"])))
    dollar_volume = (volume_expr * close_expr).abs().clip(1.0, None)
    bb_mid_expr = ((pl.col("bb_upper") + pl.col("bb_lower")) / 2.0) if {"bb_upper", "bb_lower"}.issubset(set(df.columns)) else close_expr.rolling_mean(20)
    bb_width_expr = _safe_div(_feature_col("bb_upper") - _feature_col("bb_lower"), bb_mid_expr)
    ret1_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(1), pl.col("adj_close").shift(1))
    ret20_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(20), pl.col("adj_close").shift(20))
    ret21_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(21), pl.col("adj_close").shift(21))
    ret126_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(126), pl.col("adj_close").shift(126))
    ret189_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(189), pl.col("adj_close").shift(189))
    ret252_raw = _safe_div(pl.col("adj_close") - pl.col("adj_close").shift(252), pl.col("adj_close").shift(252))
    # Pre-contract form: CV of adjusted daily returns.
    vola_cv_expr = _safe_div(ret1_raw.rolling_std(90), ret1_raw.rolling_mean(90).abs().clip(1e-9, None))
    if "vola_cv_90d" in pit_definitions:
        # Registry price CV on raw close (price_basis in the definitions file), sample std as pandas rolling().std().
        spec = pit_definitions["vola_cv_90d"]
        window = int(spec["window"])
        vola_cv_expr = _safe_div(close_expr.rolling_std(window, ddof=int(spec["ddof"])), close_expr.rolling_mean(window),
                                 default=float(spec["undefined_value"]))
    ma50_expr = close_expr.rolling_mean(50)
    ma200_expr = close_expr.rolling_mean(200)
    ema12_expr = close_expr.ewm_mean(span=12, adjust=False)
    donchian_low20 = low_expr.rolling_min(20)
    donchian_high20 = high_expr.rolling_max(20)
    donchian_range20 = (donchian_high20 - donchian_low20).clip(1e-9, None)
    typical_price = (high_expr + low_expr + close_expr) / 3.0
    money_flow = typical_price * volume_expr
    pos_flow = pl.when(typical_price > typical_price.shift(1)).then(money_flow).otherwise(0.0).rolling_sum(14)
    neg_flow = pl.when(typical_price < typical_price.shift(1)).then(money_flow).otherwise(0.0).rolling_sum(14)
    cmo_num = ret1_raw.clip(0, None).rolling_sum(14) - (-ret1_raw.clip(None, 0)).rolling_sum(14)
    cmo_den = ret1_raw.abs().rolling_sum(14)
    obv_flow = pl.when(close_expr > close_expr.shift(1)).then(volume_expr).when(close_expr < close_expr.shift(1)).then(-volume_expr).otherwise(0.0)
    if pit_windows:
        # Under a PIT contract OBV is the last N rows' signed volume (NEW-75), added in a fixed
        # order per row: a running rolling_sum would carry rounding from where the history starts.
        # The oldest flow needs its previous close, so a value needs N + 1 rows.
        obv_window = pit_windows["tech_obv"]
        obv_flow = obv_flow.fill_nan(0.0).fill_null(0.0)
        obv_expr = pl.when(pl.int_range(pl.len()) >= obv_window).then(
            reduce(lambda total, lag: total + obv_flow.shift(lag), range(1, obv_window), obv_flow))
    else:
        # Pre-contract: cumulative from the payload's first row, so the level depends on its start.
        obv_expr = obv_flow.cum_sum()
    kd_low9 = low_expr.rolling_min(9)
    kd_high9 = high_expr.rolling_max(9)
    kd_k_expr = _safe_div(close_expr - kd_low9, (kd_high9 - kd_low9).clip(1e-9, None)) * 100.0
    kd_d_expr = kd_k_expr.rolling_mean(3)
    trix_expr = close_expr.ewm_mean(span=12, adjust=False).ewm_mean(span=12, adjust=False).ewm_mean(span=12, adjust=False).pct_change()
    vr_up = pl.when(close_expr > close_expr.shift(1)).then(volume_expr).otherwise(0.0).rolling_sum(26)
    vr_down = pl.when(close_expr < close_expr.shift(1)).then(volume_expr).otherwise(0.0).rolling_sum(26)
    fvg_strength = pl.when(low_expr > high_expr.shift(2)).then(_safe_div(low_expr - high_expr.shift(2), close_expr)).otherwise(0.0)
    order_block_strength = _safe_div((close_expr - open_expr).abs(), _feature_col("atr14", 1.0).clip(1e-9, None))
    bos_bullish = (close_expr > high_expr.rolling_max(20).shift(1)).cast(pl.Float64)
    displacement = _safe_div(close_expr - open_expr, open_expr).clip(-0.5, 0.5)
    broker_amount = _feature_col("broker_estimated_amount")
    broker_net_shares = _feature_col("broker_net_shares")
    # broker_net_shares is in lots (張): convert to TWD like training (training_long_sources.py:165).
    broker_net_amount = pl.when(broker_amount.abs() > 0).then(broker_amount).otherwise(broker_net_shares * close_expr * 1000.0)
    eps = _point_in_time_feature("eps")
    roe = _point_in_time_feature("roe")
    pe = _point_in_time_feature("pe")
    pb = _point_in_time_feature("pb")
    dividend_yield = _point_in_time_feature("dividend_yield")
    revenue_yoy = _point_in_time_feature("revenue_yoy")
    revenue_mom = _point_in_time_feature("revenue_mom")
    revenue = _point_in_time_feature("revenue")
    market_cap_proxy = _meta_scalar("market_cap_proxy")
    size_value = np.log1p(max(market_cap_proxy, 0.0)) if market_cap_proxy > 0 else _meta_scalar("market_cap_bucket")

    _add_missing([
        ("l1_bbBandwidthPct", bb_width_expr),
        ("l1_bestFvgStrength", fvg_strength.clip(0.0, 1.0)),
        ("l1_bestOrderBlockStrength", order_block_strength.clip(0.0, 5.0)),
        ("l1_bosBullish", bos_bullish),
        ("l1_brokerConcentration", _feature_col("broker_concentration")),
        ("l1_brokerNetAmount5d", broker_net_amount.rolling_sum(5)),
        ("l1_closeAboveMa60Pct", _safe_div(close_expr - _feature_col("ma60"), _feature_col("ma60"))),
        ("l1_dealerNet5d", _feature_col("dealer_5d")),
        ("l1_diTrend", _feature_col("plusDi14") - _feature_col("minusDi14")),
        ("l1_displacementPct", displacement),
        ("l1_eps", eps),
        ("l1_foreignTrustNet5d", _feature_col("foreign_5d") + _feature_col("trust_net").rolling_sum(5)),
        ("l1_macdHist", _feature_col("macdHist")),
        ("l1_monthlyRevenueMoM", revenue_mom),
        ("l1_monthlyRevenueYoY", revenue_yoy),
        ("l1_return20d", ret20_raw),
        ("l1_revenueGrowthYoY", _point_in_time_feature("revenue_growth_yoy", _series_scalar("revenue_yoy"))),
        ("l1_roe", roe),
        ("l1_sectorFlowCore", _point_in_time_feature("sector_flow_core") if historical_training or "sector_flow_core" in df.columns else pl.lit(_meta_scalar("sector_flow_core", _series_scalar("sector_flow_core")))),
        ("l1_sectorRsRatio", _point_in_time_feature("sector_rs_ratio") if historical_training or "sector_rs_ratio" in df.columns else pl.lit(_meta_scalar("stock_vs_sector", _series_scalar("sector_rs_ratio")))),
        ("l1_sectorTurnoverShareDelta", _point_in_time_feature("sector_turnover_share_delta")),
        ("l1_smcBullishScore", (bos_bullish + fvg_strength.clip(0.0, 1.0) + displacement.clip(0.0, 0.5) * 2.0) / 3.0),
        ("l1_smcNetScore", bos_bullish + displacement + fvg_strength.clip(0.0, 1.0) - (1.0 - bos_bullish) * 0.25),
        ("l1_squeezeMomentum", (bb_width_expr - bb_width_expr.rolling_mean(20)) * close_expr.sign()),
        ("l1_squeezeRelease", (bb_width_expr > bb_width_expr.rolling_mean(20)).cast(pl.Float64)),
        ("l1_volumeExpansion20", _safe_div(volume_expr, volume_expr.rolling_mean(20))),
        ("l1_volumeMomentumDivergence132710", _vmd_expr),
        ("liq_amihud_21d", _safe_div(ret1_raw.abs(), dollar_volume).rolling_mean(21)),
        ("mom_12m_1m", ret252_raw - ret21_raw),
        ("mom_9m", ret189_raw),
        ("mom_close_to_52w_high", _safe_div(close_expr, high_expr.rolling_max(252))),
        ("mom_hl52", _safe_div(close_expr - low_expr.rolling_min(252), (high_expr.rolling_max(252) - low_expr.rolling_min(252)).clip(1e-9, None))),
        ("mom_ma50_200_ratio", _safe_div(ma50_expr, ma200_expr) - 1.0),
        ("mom_macd_trend_10", _feature_col("macdHist").rolling_mean(10)),
        ("mom_reversal_1m", -ret21_raw),
        ("mom_reversal_6m", -ret126_raw),
        ("mom_rsi_14", _feature_col("rsi14")),
        ("mom_vol_adj_12m", _safe_div(ret252_raw, ret1_raw.rolling_std(252).clip(1e-9, None))),
        ("size_log_mktcap", pl.col("market_cap_proxy").clip(0, None).log1p() if "market_cap_proxy" in df.columns else pl.lit(size_value)),
        ("tech_adx_14", _feature_col("adx14")),
        ("tech_atr_14", _feature_col("atr14")),
        ("tech_bbands_pctb_20", _feature_col("bb_position")),
        ("tech_bbi", _safe_div(close_expr, (close_expr.rolling_mean(3) + close_expr.rolling_mean(6) + close_expr.rolling_mean(12) + close_expr.rolling_mean(24)) / 4.0) - 1.0),
        ("tech_bias_20", -_feature_col("ma20_bias")),
        ("tech_bullish_streak_5", (close_expr > close_expr.shift(1)).cast(pl.Float64).rolling_sum(5)),
        ("tech_cmo_14", _safe_div(cmo_num, cmo_den.clip(1e-9, None)) * 100.0),
        ("tech_disposal_active", _point_in_time_feature("disposal_active")),
        ("tech_dma_10_50", _safe_div(close_expr.rolling_mean(10), ma50_expr) - 1.0),
        ("tech_donchian_pos_20", _safe_div(close_expr - donchian_low20, donchian_range20)),
        ("tech_ema_12_pos", _safe_div(close_expr, ema12_expr) - 1.0),
        ("tech_emv_14", _safe_div(((high_expr + low_expr) / 2.0 - (high_expr.shift(1) + low_expr.shift(1)) / 2.0) * (high_expr - low_expr), volume_expr.clip(1.0, None)).rolling_mean(14)),
        ("tech_gap_down", gap_down_expr),
        ("tech_gap_up", gap_up_expr),
        ("tech_granville_score", ((close_expr > close_expr.rolling_mean(20)).cast(pl.Float64) + (close_expr.rolling_mean(20) > close_expr.rolling_mean(20).shift(1)).cast(pl.Float64)) / 2.0),
        ("tech_kd9_k", kd_k_expr),
        ("tech_kdj_j_9", 3.0 * kd_k_expr - 2.0 * kd_d_expr),
        ("tech_keltner_pos_20", _feature_col("keltner_position")),
        ("tech_limit_down_count_10", _point_in_time_feature("issuer_limit_down_count_10")),
        ("tech_limit_up_streak_10", (ret1_raw > 0.095).cast(pl.Float64).rolling_sum(10)),
        ("tech_locked_open_down_10", _point_in_time_feature("locked_open_down")),
        ("tech_locked_open_up_10", (open_expr >= close_expr.shift(1) * 1.095).cast(pl.Float64).rolling_sum(10)),
        ("tech_ma_convergence", (_safe_div(close_expr.rolling_mean(5), close_expr.rolling_mean(20)) - 1.0).abs() + (_safe_div(close_expr.rolling_mean(20), close_expr.rolling_mean(60)) - 1.0).abs()),
        ("tech_mfi_14", 100.0 - 100.0 / (1.0 + _safe_div(pos_flow, neg_flow.clip(1e-9, None)))),
        ("tech_mtm_10", _safe_div(close_expr - close_expr.shift(10), close_expr.shift(10))),
        ("tech_obv", obv_expr),
        ("tech_psy_12", (close_expr > close_expr.shift(1)).cast(pl.Float64).rolling_mean(12)),
        ("tech_roc_10", _safe_div(close_expr, close_expr.shift(10)) - 1.0),
        ("tech_sar", _safe_div(close_expr - _feature_col("parabolicSar", close_expr), close_expr)),
        ("tech_slow_kd_14", _safe_div(close_expr - low_expr.rolling_min(14), (high_expr.rolling_max(14) - low_expr.rolling_min(14)).clip(1e-9, None)) * 100.0),
        ("tech_sma_20_pos", _feature_col("ma20_bias")),
        ("tech_tower_3", (close_expr > close_expr.shift(1)).cast(pl.Float64).rolling_sum(3) - (close_expr < close_expr.shift(1)).cast(pl.Float64).rolling_sum(3)),
        ("tech_trix_12", trix_expr),
        ("tech_volume_ratio_5", _feature_col("vol_ratio_5d")),
        ("tech_vr_26", _safe_div(vr_up, vr_down.clip(1e-9, None))),
        ("tech_williams_r_14", -100.0 * _safe_div(high_expr.rolling_max(14) - close_expr, (high_expr.rolling_max(14) - low_expr.rolling_min(14)).clip(1e-9, None))),
        ("tech_wma_10_pos", _feature_col("ma10_bias")),
        ("val_bp", pl.when(pb > 0).then(1.0 / pb).otherwise(0.0)),
        ("val_dp", pl.when(dividend_yield > 1.0).then(dividend_yield / 100.0).otherwise(dividend_yield)),
        ("val_ep", pl.when(pe > 0).then(1.0 / pe).otherwise(0.0)),
        ("val_sp", revenue / dollar_volume),
        ("vol_chg_turnover_1y", _safe_div(volume_expr.rolling_mean(21), volume_expr.rolling_mean(252)) - 1.0),
        ("vol_cv_volprice_20d", _safe_div((volume_expr * close_expr).rolling_std(20), (volume_expr * close_expr).rolling_mean(20).abs().clip(1.0, None))),
        ("vol_money_flow_5d", money_flow.rolling_sum(5)),
        ("vol_share_turnover_21d", volume_expr.rolling_mean(21)),
        ("vol_signal_5d", _safe_div(volume_expr.rolling_mean(5), volume_expr.rolling_mean(20)) - 1.0),
        ("vola_cv_90d", vola_cv_expr),
        ("vola_min_130d", ret1_raw.rolling_min(130)),
        ("vola_realized_12m", ret1_raw.rolling_std(252)),
        ("vola_realized_1m", ret1_raw.rolling_std(21)),
    ])

    timesfm_l175_features = (
        _timesfm_l175_history(stock_meta)
        if historical_training
        else (_timesfm_l175_feature_map(stock_meta) or _timesfm_l175_history(stock_meta))
    )
    if timesfm_l175_features:
        df = df.with_columns([
            pl.Series(
                col,
                _timesfm_l175_series_values(df, stock_meta, col),
                dtype=pl.Float64,
            )
            for col in TIMESFM_L175_FEATURE_COLS
        ])

    formal_missing = [col for col in FEATURE_COLS if col not in df.columns]
    if formal_missing:
        raise RuntimeError(
            f"{FEATURE_SCHEMA}_materialization_missing:{len(formal_missing)}:"
            f"first_missing={','.join(formal_missing[:25])}"
        )

    # Only raw-scale features (returns, volatility, chip flows, bias) are Z-scored.
    # RSI/MACD/KD are intentionally EXCLUDED — they are already bounded by their
    # own formulas (RSI ∈ [0,100], MACD is differenced). Z-scoring them would be
    # double normalization and attenuate their predictive signal.
    ZSCORE_COLS = [
        "return_1d", "return_3d", "return_5d", "return_10d",
        "volatility_5d", "volatility_20d",
        "vol_ratio_5d", "vol_ratio_20d",
        "institutional_net", "chip_5d", "foreign_5d",
        "ma20_bias", "ma60_bias",
    ]
    # Save raw ATR before Z-score for triple barrier
    atr14_raw = df["atr14"].to_numpy().astype(np.float64) if "atr14" in df.columns else None

    _zscore_const_cols = []
    for col in ZSCORE_COLS:
        if col in df.columns:
            roll_mean = pl.col(col).rolling_mean(60)
            roll_std_raw = pl.col(col).rolling_std(60)
            # Track columns where std ≈ 0 in the latest window (constant feature
            # → Z-score becomes ±5 binary after clip, losing granularity)
            latest_std = df.select(roll_std_raw).to_series()[-1] if len(df) > 60 else None
            if latest_std is not None and latest_std < 1e-6:
                _zscore_const_cols.append(col)
            roll_std = roll_std_raw.clip(1e-8, None)
            df = df.with_columns(
                pl.when(roll_std_raw < 1e-6)
                .then(0.0)
                .otherwise(((pl.col(col) - roll_mean) / roll_std).clip(-5.0, 5.0))
                .alias(col)
            )
    if _zscore_const_cols:
        print(f"[Features] Z-score: {len(_zscore_const_cols)} constant-variance cols "
              f"(neutralized to 0.0): {_zscore_const_cols[:5]}")

    # Audit masks are metadata, never model inputs; record before imputation.
    masks = []
    for name in FEATURE_COLS:
        if name in df.columns:
            missing = ~df[name].cast(pl.Float64, strict=False).is_finite().fill_null(False)
            if name in source_masks:
                missing = missing | source_masks[name]
            masks.append(missing.alias("_source_missing__" + name))
    if masks:
        df = df.with_columns(masks)

    # ── 14. PIT NaN handling (features only, not targets) ────────────────────
    # Carry prior known values forward, then impute only from the prior 252-row
    # window. A full-frame median rewrites early features when future rows arrive.
    target_cols = ["target_5d", "target_dir"]
    feature_cols = [
        c for c in df.columns
        if c not in target_cols
        and c != "date"
        and not c.startswith("_source_missing__")
        and df.schema[c].is_numeric()
    ]
    df = df.with_columns(pl.exclude(target_cols + ["date"] + [c for c in df.columns if c.startswith("_source_missing__")]).forward_fill())
    pit_fills = []
    for col in feature_cols:
        if col in df.columns:
            cast_expr = pl.col(col).cast(pl.Float64, strict=False)
            finite_expr = pl.when(cast_expr.is_finite()).then(cast_expr).otherwise(None)
            prior_median = finite_expr.shift(1).rolling_median(window_size=252, min_samples=1)
            pit_fills.append(
                finite_expr.fill_null(prior_median).fill_null(0.0).alias(col)
            )
    if pit_fills:
        df = df.with_columns(pit_fills)

    # ── 15. Target variables ─────────────────────────────────────────────────
    # Production verification enters at the next observable session open and
    # marks the outcome at the fifth session close. Training must learn that
    # same executable outcome; today's close remains an input, not the entry.
    # Never create an executable label from an imputed entry/exit price.
    df = df.with_columns(raw_target)

    # Triple Barrier Label (using raw ATR, not Z-scored)
    close_np = df["close"].to_numpy().astype(np.float64)
    high_np = df["high"].to_numpy().astype(np.float64) if "high" in df.columns else close_np
    low_np = df["low"].to_numpy().astype(np.float64) if "low" in df.columns else close_np
    if atr14_raw is None:
        # Compute raw ATR from scratch
        h_arr = high_np
        l_arr = low_np
        c_arr = close_np
        tr = np.maximum(h_arr - l_arr, np.maximum(np.abs(h_arr - np.roll(c_arr, 1)), np.abs(l_arr - np.roll(c_arr, 1))))
        tr[0] = h_arr[0] - l_arr[0]
        # Simple rolling mean
        atr14_raw = np.convolve(tr, np.ones(14)/14, mode='full')[:len(tr)]
        atr14_raw[:13] = np.nan

    bp = barrier_params or {}
    target_dir = compute_triple_barrier_labels(
        close=close_np,
        high=high_np,
        low=low_np,
        atr14=atr14_raw,
        upper_atr_mult=bp.get("upper_mult", 3.0),
        lower_atr_mult=bp.get("lower_mult", 2.0),
        upper_pct_cap=bp.get("upper_pct_cap", 0.07),
        lower_pct_cap=bp.get("lower_pct_cap", 0.03),
        max_days=bp.get("max_days", 20),
    )
    # 2026-04-17 #3 fix: compute_triple_barrier_labels returns float NaN for
    # unresolved rows (last max_days rows or missing data). Polars drop_nulls()
    # only removes null values, NOT NaN floats → get_features leaks NaN into y
    # → sklearn model.score(y_test) raises "Input y_true contains NaN" →
    # [LightGBM] fallback across all stocks every predict.
    # Replace float NaN with Polars null so drop_nulls() catches them cleanly.
    df = df.with_columns(
        pl.Series("target_dir", target_dir).fill_nan(None)
    )

    return df


# ── Feature column definitions ───────────────────────────────────────────────
NIGHT_SESSION_COLS = ["taifex_night_change_pct", "taifex_night_range_pct", "taifex_night_available"]
ORDERBOOK_COLS = ["orderbook_imbalance", "orderbook_spread_pct", "orderbook_available"]
OPTIONAL_FEATURE_COLS = NIGHT_SESSION_COLS + ORDERBOOK_COLS
TIMESFM_L175_FEATURE_COLS = [
    "timesfm_l175_forecast_return",
    "timesfm_l175_forecast_log_return",
    "timesfm_l175_forecast_slope",
    "timesfm_l175_forecast_curvature",
    "timesfm_l175_random_walk_residual",
    "timesfm_l175_quantile_width",
    "timesfm_l175_forecast_dispersion",
    "timesfm_l175_peer_sequence_mean_return",
    "timesfm_l175_market_excess_return",
    "timesfm_l175_sector_excess_return",
    "timesfm_l175_sign_flip_flag",
]

FEATURE_SCHEMA = "formal137"
FEATURE_SEMANTIC_VERSION = "formal137-pit-asof-source-quality-v3"
FEATURE_IMPUTATION_SEMANTIC_VERSION = "prior_252_row_median_then_zero_v2"


def _registry_search_paths() -> list[Path]:
    here = Path(__file__).resolve()
    return [
        Path("/root/data/feature_registry/unified_feature_registry_v1.json"),
        Path("/app/data/feature_registry/unified_feature_registry_v1.json"),
        here.parents[3] / "data" / "feature_registry" / "unified_feature_registry_v1.json",
        here.parents[2] / "data" / "feature_registry" / "unified_feature_registry_v1.json",
    ]


FORMAL_FEATURE_DECLARATION = "market_conditioner_contract_v1.json"


def _load_formal_feature_cols() -> list[str]:
    errors: list[str] = []
    for path in _registry_search_paths():
        try:
            if not path.exists():
                continue
            with path.open("r", encoding="utf-8") as fh:
                registry = json.load(fh)
            features = [
                str(row.get("feature_id"))
                for row in registry.get("features", [])
                if isinstance(row, dict)
                and row.get("eligible_for_ml")
                and row.get("active_pool_status") == "candidate"
                and row.get("feature_id")
            ]
            # Count and order are pinned by the declaration next to the registry (W4a S1).
            declared = json.loads(path.with_name(FORMAL_FEATURE_DECLARATION).read_text(encoding="utf-8"))
            names_sha256 = hashlib.sha256(json.dumps(features, separators=(",", ":")).encode()).hexdigest()
            if len(features) != int(declared["formal_feature_count"]):
                raise RuntimeError(f"formal137_feature_count_mismatch:{len(features)}:{path}")
            if names_sha256 != declared["formal_feature_names_sha256"]:
                raise RuntimeError(f"formal137_feature_order_mismatch:{names_sha256}:{path}")
            return features
        except Exception as exc:  # noqa: BLE001 - fail closed with path context.
            errors.append(f"{path}:{exc}")
    raise RuntimeError(f"formal137_registry_unavailable:{'; '.join(errors) or 'no_registry_path_found'}")


FEATURE_COLS = _load_formal_feature_cols()

CATBOOST_EXTRA_COLS = [
    "rsi14_lag1", "rsi14_lag3",
    "macdHist_lag1", "macdHist_lag3",
    "vol_ratio_5d_lag1", "vol_ratio_5d_lag3",
    "chip_5d_lag1",
    "margin_ratio_lag1", "short_change_5d_lag1", "vwap_bias_lag1",
    "KMID_lag1", "KLEN_lag1", "BETA_20_lag1", "RSQR_20_lag1",
]


def sanitize_feature_frame(
    df: pl.DataFrame,
    *,
    feature_cols: list[str],
    required_target_cols: list[str] | None = None,
) -> tuple[pl.DataFrame, dict]:
    """Impute feature gaps and drop rows only for missing required targets."""

    target_cols = [c for c in (required_target_cols or []) if c in df.columns]
    input_rows = int(df.height)
    report = {
        "input_rows": input_rows,
        "output_rows": input_rows,
        "target_rows_dropped": 0,
        "features": {},
    }

    cleaned = df
    feature_exprs = []
    for col in feature_cols:
        if col not in cleaned.columns:
            continue
        arr = cleaned.select(pl.col(col).cast(pl.Float64, strict=False)).to_series().to_numpy()
        arr = np.asarray(arr, dtype=float)
        finite_mask = np.isfinite(arr)
        imputed = int(input_rows - int(finite_mask.sum()))
        if imputed:
            report["features"][col] = {
                "imputed_values": imputed,
                "fill_method": "prior_252_row_median_then_zero",
                "pit_fenced": True,
            }
        cast_expr = pl.col(col).cast(pl.Float64, strict=False)
        finite_expr = pl.when(cast_expr.is_finite()).then(cast_expr).otherwise(None)
        prior_median = finite_expr.shift(1).rolling_median(window_size=252, min_samples=1)
        if "_symbol" in cleaned.columns and "_date" in cleaned.columns:
            prior_median = prior_median.over(["_market", "_symbol"] if "_market" in cleaned.columns else "_symbol", order_by="_date")
        feature_exprs.append(
            finite_expr
            .fill_null(prior_median)
            .fill_null(0.0)
            .alias(col)
        )
    if feature_exprs:
        cleaned = cleaned.with_columns(feature_exprs)

    target_exprs = []
    for col in target_cols:
        target_expr = pl.col(col).cast(pl.Float64, strict=False)
        target_exprs.append(
            pl.when(target_expr.is_finite())
            .then(target_expr)
            .otherwise(None)
            .alias(col)
        )
    if target_exprs:
        cleaned = cleaned.with_columns(target_exprs)
        before = cleaned.height
        cleaned = cleaned.drop_nulls(target_cols)
        report["target_rows_dropped"] = int(before - cleaned.height)

    report["output_rows"] = int(cleaned.height)
    return cleaned, report


def safe_float(value, default: float = 0.0) -> float:
    if value is None:
        return float(default)
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _meta_float(stock_meta: dict, key: str, default: float) -> float:
    return safe_float(stock_meta.get(key, default), default)


def _timesfm_l175_feature_map(stock_meta: dict | None) -> dict:
    if not isinstance(stock_meta, dict):
        return {}
    active = stock_meta.get("timesfm_l175_l2_feature_input_active") is True
    direct = stock_meta.get("timesfm_l175_features")
    if active and isinstance(direct, dict):
        return direct
    sidecar = stock_meta.get("timesfm_l175_sidecar")
    if isinstance(sidecar, dict) and sidecar.get("l2_feature_input_active") is True and isinstance(sidecar.get("features"), dict):
        return sidecar["features"]
    return {}


def _timesfm_l175_history(stock_meta: dict | None) -> dict[str, dict]:
    if not isinstance(stock_meta, dict):
        return {}
    if stock_meta.get("timesfm_l175_l2_feature_input_active") is not True:
        return {}
    history = stock_meta.get("timesfm_l175_history")
    if not isinstance(history, dict):
        return {}
    out: dict[str, dict] = {}
    for date_key, value in history.items():
        if isinstance(value, dict):
            out[str(date_key)] = value
    return out


def _timesfm_l175_source_key(column_name: str) -> str:
    return column_name.replace("timesfm_l175_", "")


def _timesfm_l175_series_values(df: pl.DataFrame, stock_meta: dict | None, column_name: str) -> list[float]:
    feature_key = _timesfm_l175_source_key(column_name)
    direct = _timesfm_l175_feature_map(stock_meta)
    history = _timesfm_l175_history(stock_meta)
    row_count = int(df.height)
    if history and "date" in df.columns:
        dates = [str(value) for value in df["date"].to_list()]
        return [
            safe_float((history.get(date_key) or {}).get(feature_key), 0.0)
            for date_key in dates
        ]
    if direct:
        value = safe_float(direct.get(feature_key), 0.0)
        return [value] * row_count
    return [0.0] * row_count


def close_or_adjusted(row: dict) -> float:
    value = row.get("adj_close")
    if value is None:
        value = row.get("close")
    return safe_float(value, 0.0)


def close_price(row: dict) -> float:
    value = row.get("close")
    if value is None:
        value = row.get("adj_close")
    return safe_float(value, 0.0)


def get_features(
    df: pl.DataFrame,
    target_col: str = "target_rank",
    allow_missing_target: bool = False,
) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """取得可用的特徵欄位，回傳 (X, y, feature_names)。

    target_col:
      - "target_rank": cross-sectional rank 0~1 (regression, batch training)
      - "target_dir": binary triple-barrier (per-stock predict/retrain)
    Caller 必須顯式傳 target_col，不做 fallback。

    allow_missing_target: 2026-04-17
      False (default, training): 若 target_col 不在 df 中 → raise ValueError
      True (predict mode): target_col 不存在時回傳 y=empty array；適用於單股
        predict（target_rank 由 batch pool 產生，單股 df 沒有 rank）。
        Caller 不應讀 y，只用 X_latest。
    """
    missing = [c for c in FEATURE_COLS if c not in df.columns]
    if missing:
        preview = ",".join(missing[:25])
        raise RuntimeError(
            f"{FEATURE_SCHEMA}_feature_schema_missing:{len(missing)}:"
            f"first_missing={preview}"
        )
    available = list(FEATURE_COLS)
    if all(col in df.columns for col in TIMESFM_L175_FEATURE_COLS):
        available = available + TIMESFM_L175_FEATURE_COLS
    if target_col not in df.columns:
        if not allow_missing_target:
            raise ValueError(f"target_col '{target_col}' not found in DataFrame. "
                             f"Available: {[c for c in df.columns if c.startswith('target')]}")
        # Predict mode: drop nulls on features only, y 回傳空陣列 (caller 不該讀)
        df_clean, report = sanitize_feature_frame(
            df.select(available),
            feature_cols=available,
            required_target_cols=[],
        )
        if report.get("features"):
            print(f"[Features] predict feature sanitizer: {report}")
        X = df_clean.to_numpy()
        y = np.empty(len(X), dtype=np.float32)
        return X, y, available
    select_cols = available + [target_col]
    # 加 target_5d 供 drop_nulls 同步過濾
    if "target_5d" in df.columns and "target_5d" not in select_cols:
        select_cols = select_cols + ["target_5d"]
    required_targets = [target_col]
    if "target_5d" in select_cols:
        required_targets.append("target_5d")
    df_clean, report = sanitize_feature_frame(
        df.select(select_cols),
        feature_cols=available,
        required_target_cols=required_targets,
    )
    if report.get("features") or report.get("target_rows_dropped"):
        print(f"[Features] training feature sanitizer: {report}")
    X = df_clean.select(available).to_numpy()
    y = df_clean[target_col].to_numpy()
    return X, y, available


def get_lgbm_features(X: np.ndarray) -> np.ndarray:
    """LightGBM 專用：rank transform"""
    from scipy.stats import rankdata
    return np.apply_along_axis(lambda col: rankdata(col) / len(col), axis=0, arr=X)


def mask_night_session_features(
    X: np.ndarray,
    feature_names: list[str],
    mask_ratio: float = 0.5,
    seed: int = 42,
) -> np.ndarray:
    """Training 時隨機 mask 夜盤特徵"""
    night_indices = [i for i, name in enumerate(feature_names) if name in OPTIONAL_FEATURE_COLS]
    if not night_indices:
        return X
    X_masked = X.copy()
    rng = np.random.RandomState(seed)
    mask = rng.random(len(X_masked)) < mask_ratio
    for idx in night_indices:
        X_masked[mask, idx] = 0.0
    return X_masked


# ── RobustScaler（純 NumPy）─────────────────────────────────────────────────
_robust_scaler_cache: dict[str, tuple[np.ndarray, np.ndarray]] = {}


def fit_robust_scaler(X: np.ndarray, stock_id: str = "default") -> tuple[np.ndarray, np.ndarray]:
    median = np.median(X, axis=0)
    q75 = np.percentile(X, 75, axis=0)
    q25 = np.percentile(X, 25, axis=0)
    iqr = q75 - q25
    iqr[iqr < 1e-8] = 1.0
    _robust_scaler_cache[stock_id] = (median, iqr)
    return median, iqr


def apply_robust_scaler(X: np.ndarray, stock_id: str = "default",
                        median: Optional[np.ndarray] = None,
                        iqr: Optional[np.ndarray] = None) -> np.ndarray:
    if median is None or iqr is None:
        cached = _robust_scaler_cache.get(stock_id)
        if cached is None:
            median, iqr = fit_robust_scaler(X, stock_id)
        else:
            median, iqr = cached
    return np.clip((X - median) / iqr, -5, 5)
