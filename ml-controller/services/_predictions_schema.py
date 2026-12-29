"""
_predictions_schema.py — D1 `predictions` table column constants + shared types

shared between recommendation_service.py (write) and verify_service.py (update).
Source of truth for column names.
"""
from dataclasses import dataclass, field
from typing import Literal


# ── Column name constants (字串常數，避免 typo)─────────────────────────────────
# Insert columns (recommendation_service.py 寫入時用)
COL_STOCK_ID = "stock_id"
COL_MODEL_NAME = "model_name"
COL_GENERATED_AT = "generated_at"
COL_PREDICTION_DATE = "prediction_date"
COL_HORIZON = "horizon"
COL_DIRECTION_ACCURACY = "direction_accuracy"  # 注意: 寫入時是 confidence，verify 後欄位語意不變
COL_FORECAST_DATA = "forecast_data"
COL_ENTRY_PRICE = "entry_price"
COL_STOP_LOSS = "stop_loss"
COL_TARGET1 = "target1"
COL_TARGET2 = "target2"
COL_TRADE_SIGNAL = "trade_signal"
COL_FEATURE_VERSION = "feature_version"
COL_SIGNAL_RAW = "signal_raw"

# Verify-update columns (verify_service.py UPDATE 時用)
COL_PREDICTED_DIRECTION = "predicted_direction"
COL_PREDICTED_PRICE = "predicted_price"
COL_ACTUAL_DIRECTION = "actual_direction"
COL_ACTUAL_PRICE = "actual_price"
COL_DIRECTION_CORRECT = "direction_correct"
COL_PRICE_ERROR_PCT = "price_error_pct"
COL_MARKET_RISK_LEVEL = "market_risk_level"
COL_MARKET_RISK_SCORE = "market_risk_score"
COL_ACTUAL_RETURN_PCT = "actual_return_pct"
COL_TRADE_OUTCOME = "trade_outcome"
COL_TRADE_PNL_PCT = "trade_pnl_pct"
COL_TRADE_PNL_R = "trade_pnl_r"
COL_MAX_FAVORABLE_PCT = "max_favorable_pct"
COL_MAX_ADVERSE_PCT = "max_adverse_pct"
COL_VERIFIED_AT = "verified_at"
COL_VERIFICATION_LABEL_SCHEMA_VERSION = "verification_label_schema_version"
COL_VERIFICATION_LABEL_ENTRY_PRICE = "verification_label_entry_price"
COL_VERIFICATION_LABEL_END_DATE = "verification_label_end_date"
COL_VERIFICATION_LABEL_KNOWN_DATE = "verification_label_known_date"


# ── Insert SQL (recommendation_service 共用) ──────────────────────────────────
INSERT_PREDICTIONS_SQL = f"""
INSERT INTO predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES (?, 'ensemble', datetime('now'), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""".strip()

# ── Verify update SQL ─────────────────────────────────────────────────────────
UPDATE_VERIFY_SQL = f"""
UPDATE predictions SET
    {COL_PREDICTED_DIRECTION} = ?,
    {COL_PREDICTED_PRICE}     = ?,
    {COL_ACTUAL_DIRECTION}    = ?,
    {COL_ACTUAL_PRICE}        = ?,
    {COL_DIRECTION_CORRECT}   = ?,
    {COL_PRICE_ERROR_PCT}     = ?,
    {COL_MARKET_RISK_LEVEL}   = ?,
    {COL_MARKET_RISK_SCORE}   = ?,
    {COL_ACTUAL_RETURN_PCT}   = ?,
    {COL_TRADE_OUTCOME}       = ?,
    {COL_TRADE_PNL_PCT}       = ?,
    {COL_TRADE_PNL_R}         = ?,
    {COL_MAX_FAVORABLE_PCT}   = ?,
    {COL_MAX_ADVERSE_PCT}     = ?,
    {COL_VERIFICATION_LABEL_SCHEMA_VERSION} = ?,
    {COL_VERIFICATION_LABEL_ENTRY_PRICE} = ?,
    {COL_VERIFICATION_LABEL_END_DATE} = ?,
    {COL_VERIFICATION_LABEL_KNOWN_DATE} = ?,
    {COL_VERIFIED_AT}         = datetime('now')
WHERE id = ?
""".strip()


# ── Shared types ──────────────────────────────────────────────────────────────

TradeOutcome = Literal["expired", "hit_target1", "hit_target2", "hit_stop"]
Direction = Literal["up", "down", "neutral"]


@dataclass
class Bar:
    """Single OHLC bar — matches D1 stock_prices row shape"""
    date: str
    open: float
    high: float
    low: float
    close: float


@dataclass
class ForecastEntry:
    """Single horizon point inside forecast_data.forecasts[]"""
    forecast: float
    lower95: float | None = None
    upper95: float | None = None


@dataclass
class ForecastData:
    """JSON payload stored in predictions.forecast_data column"""
    signal: str = ""                              # BUY / SELL / HOLD / STRONG_BUY etc.
    forecasts: list[dict] = field(default_factory=list)  # ForecastEntry-shaped dicts
    arf_features: list[float] = field(default_factory=list)


@dataclass
class TradeSimulationResult:
    """Output of simulate_trade() — matches worker simulateTrade return"""
    outcome: TradeOutcome
    trade_pnl_pct: float
    trade_pnl_r: float
    max_favorable: float
    max_adverse: float


# ── Card #954 (P1 learning Batch 4): PG-native SQL (additive; D1 unchanged) ──

INSERT_PREDICTIONS_PG_SQL = f"""
INSERT INTO learning.predictions (
    {COL_STOCK_ID}, {COL_MODEL_NAME}, {COL_GENERATED_AT}, {COL_PREDICTION_DATE}, {COL_HORIZON}, {COL_DIRECTION_ACCURACY},
    {COL_FORECAST_DATA}, {COL_ENTRY_PRICE}, {COL_STOP_LOSS}, {COL_TARGET1}, {COL_TARGET2},
    {COL_TRADE_SIGNAL}, {COL_FEATURE_VERSION}, {COL_SIGNAL_RAW}
) VALUES ($1, 'ensemble', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
""".strip()

UPDATE_VERIFY_PG_SQL = f"""
UPDATE learning.predictions SET
    {COL_PREDICTED_DIRECTION} = $1,
    {COL_PREDICTED_PRICE}     = $2,
    {COL_ACTUAL_DIRECTION}    = $3,
    {COL_ACTUAL_PRICE}        = $4,
    {COL_DIRECTION_CORRECT}   = $5,
    {COL_PRICE_ERROR_PCT}     = $6,
    {COL_MARKET_RISK_LEVEL}   = $7,
    {COL_MARKET_RISK_SCORE}   = $8,
    {COL_ACTUAL_RETURN_PCT}   = $9,
    {COL_TRADE_OUTCOME}       = $10,
    {COL_TRADE_PNL_PCT}       = $11,
    {COL_TRADE_PNL_R}         = $12,
    {COL_MAX_FAVORABLE_PCT}   = $13,
    {COL_MAX_ADVERSE_PCT}     = $14,
    {COL_VERIFICATION_LABEL_SCHEMA_VERSION} = $15,
    {COL_VERIFICATION_LABEL_ENTRY_PRICE} = $16,
    {COL_VERIFICATION_LABEL_END_DATE} = $17,
    {COL_VERIFICATION_LABEL_KNOWN_DATE} = $18,
    {COL_VERIFIED_AT}         = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
WHERE id = $19
""".strip()


# ── Shared PG-native lock constants for `learning.predictions` writes (Card #955 Item D) ──
# Aligned byte-for-byte with:
#   - worker/src/lib/retentionExactRows.ts (PR #927)
#   - worker/src/lib/retentionPredictionColdStats.ts (PR #937)
#   - ml-controller/services/learning_write_outbox.py (PR #946)
#   - ml-controller/services/recommendation_service.py (PR #952) — sends `INSERT_PREDICTIONS_SQL`
#   - ml-controller/services/verify_service.py (PR #951 + Card #955 Item D) — sends `UPDATE_VERIFY_SQL`
# Purely additive Phase 1 constants (zero runtime D1 behavior change).

PREDICTIONS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

PREDICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"
)


def build_predictions_row_lock_pg_sql(id_count: int) -> str:
    """Standalone ascending `id` FOR UPDATE row lock for `learning.predictions` batches."""
    if not isinstance(id_count, int) or isinstance(id_count, bool) or id_count < 1:
        raise ValueError(f"predictions_invalid_id_count:{id_count}")
    placeholders = ", ".join(f"${i}" for i in range(1, id_count + 1))
    return (
        "SELECT id\n"
        "  FROM learning.predictions\n"
        f" WHERE id IN ({placeholders})\n"
        " ORDER BY id ASC\n"
        "   FOR UPDATE"
    )
