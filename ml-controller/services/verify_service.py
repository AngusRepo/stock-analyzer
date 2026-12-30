"""
verify_service.py — prediction verification + trade simulation (Python port)

1:1 port of worker/src/lib/predictionVerifier.ts for the V2 LangGraph pipeline.
Reads pending predictions from D1, simulates trades against actual OHLC bars,
updates predictions + model_accuracy + trade_performance.

Does NOT port updateStockMemories (cosmetic — LLM can read D1 directly).

Usage (as LangGraph node):
    from services.verify_service import run_verify_pipeline
    result = run_verify_pipeline()  # returns dict with counts
"""
from __future__ import annotations

import json
import logging
from bisect import bisect_right
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .d1_domain_client import D1DataDomain, client_for_domain
from .evidence_contracts import (
    CANONICAL_ROUNDTRIP_COST_RATE,
    LABEL_SCHEMA_VERSION,
)
from ._predictions_schema import (
    UPDATE_VERIFY_SQL,
    TradeSimulationResult,
)
from ._trade_simulator import simulate_trade
from .retention_prediction_reads import combine_prediction_partials, hot_prediction_partials, load_prediction_cold_stats

logger = logging.getLogger(__name__)

LEARNING_D1_CLIENT = client_for_domain(D1DataDomain.LEARNING)
CORE_D1_CLIENT = client_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_for_domain(D1DataDomain.MARKET)

VERIFIABLE_MARKETS = {"TWSE", "OTC", "TPEX", "EMERGING"}
VERIFICATION_HORIZON_SESSIONS = 5
VERIFICATION_RETURN_SEMANTIC_VERSION = LABEL_SCHEMA_VERSION


def _stock_metadata_by_id(
    stock_ids: list[int],
    chunk_size: int = 80,
) -> dict[int, dict]:
    """Resolve stock identity from the Core D1 owner without cross-D1 joins."""
    unique_ids = sorted({int(stock_id) for stock_id in stock_ids})
    metadata: dict[int, dict] = {}
    for index in range(0, len(unique_ids), chunk_size):
        chunk = unique_ids[index:index + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        rows = CORE_D1_CLIENT.query(
            f"SELECT id, symbol, market FROM stocks WHERE id IN ({placeholders})",
            params=chunk,
        )
        for row in rows:
            metadata[int(row["id"])] = row
    return metadata


def _attach_stock_metadata(rows: list[dict]) -> list[dict]:
    """Attach Core-owned identity and preserve the former inner-join semantics."""
    metadata = _stock_metadata_by_id([int(row["stock_id"]) for row in rows])
    enriched: list[dict] = []
    for row in rows:
        stock = metadata.get(int(row["stock_id"]))
        if not stock or str(stock.get("market") or "") not in VERIFIABLE_MARKETS:
            continue
        enriched.append({**row, "symbol": stock.get("symbol"), "market": stock.get("market")})
    return enriched


# ═══════════════════════════════════════════════════════════════════════════════
# Main entry point
# ═══════════════════════════════════════════════════════════════════════════════

def _parse_run_date(run_date: str | None = None) -> date:
    if run_date:
        return datetime.fromisoformat(run_date).date()
    return (datetime.now(timezone.utc) + timedelta(hours=8)).date()


def _resolve_verification_prediction_window(
    as_of: date,
    lookback_days: int,
    stale_grace_days: int,
) -> tuple[str, str]:
    """
    Resolve the mature prediction window from actual price dates.

    The newest verifiable prediction date must have five completed market
    sessions after it. Calendar-day offsets are invalid around holidays and
    unscheduled closures.
    """
    latest_rows = MARKET_D1_CLIENT.query(
        "SELECT MAX(date) AS latest_date FROM canonical_market_daily "
        "WHERE stock_id = '0050' AND source = 'finlab.price' AND date <= ?",
        params=[as_of.isoformat()],
    )
    latest_price_date = latest_rows[0].get("latest_date") if latest_rows else None
    if latest_price_date:
        mature_rows = MARKET_D1_CLIENT.query(
            """
            SELECT date AS mature_prediction_date
            FROM (
              SELECT DISTINCT date FROM canonical_market_daily
              WHERE stock_id = '0050' AND source = 'finlab.price' AND date <= ?
            )
            ORDER BY date DESC
            LIMIT 1 OFFSET ?
            """,
            params=[latest_price_date, VERIFICATION_HORIZON_SESSIONS],
        )
        mature_prediction_date = (
            mature_rows[0].get("mature_prediction_date") if mature_rows else None
        )
        if mature_prediction_date:
            max_prediction_date = str(mature_prediction_date)
            min_prediction_date = (
                datetime.fromisoformat(max_prediction_date).date() - timedelta(days=stale_grace_days)
            ).isoformat()
            return min_prediction_date, max_prediction_date

    max_prediction_date = (as_of - timedelta(days=lookback_days)).isoformat()
    min_prediction_date = (as_of - timedelta(days=lookback_days + stale_grace_days)).isoformat()
    return min_prediction_date, max_prediction_date


def load_pending_predictions(
    lookback_days: int = 5,
    limit: int = 200,
    run_date: str | None = None,
    stale_grace_days: int = 10,
    cursor: tuple[str, str, int] | None = None,
) -> list[dict]:
    """
    Load predictions that need verification.

    Load only the verifiable window for this run.

    The old query used `prediction_date <= today-lookback` with no lower bound,
    so stale unverified rows permanently sat at the front of the queue and every
    nightly verify spent money re-reading old backlog. The V2 contract now uses
    completed price sessions to avoid calendar-day gaps around holidays/weekends.
    """
    as_of = _parse_run_date(run_date)
    min_prediction_date, max_prediction_date = _resolve_verification_prediction_window(
        as_of,
        lookback_days,
        stale_grace_days,
    )
    cursor_sql = ""
    params: list[Any] = [
        VERIFICATION_RETURN_SEMANTIC_VERSION,
        min_prediction_date,
        max_prediction_date,
    ]
    if cursor is not None:
        cursor_date, cursor_generated_at, cursor_id = cursor
        cursor_sql = """
          AND (
               p.prediction_date > ?
            OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') > ?)
            OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') = ? AND p.id > ?)
          )
        """
        params.extend([
            cursor_date,
            cursor_date,
            cursor_generated_at,
            cursor_date,
            cursor_generated_at,
            cursor_id,
        ])
    sql = f"""
        SELECT p.*
        FROM predictions p
        WHERE (
               p.verified_at IS NULL
            OR p.actual_return_pct IS NULL
            OR COALESCE(p.verification_label_schema_version, '') != ?
            OR p.verification_label_entry_price IS NULL
            OR p.verification_label_end_date IS NULL
            OR p.verification_label_known_date IS NULL
        )
          AND p.prediction_date BETWEEN ? AND ?
          AND p.forecast_data IS NOT NULL
          {cursor_sql}
        ORDER BY p.prediction_date ASC, COALESCE(p.generated_at, '') ASC, p.id ASC
        LIMIT ?
    """
    params.append(limit)
    rows = LEARNING_D1_CLIENT.query(sql, params=params)
    enriched = _attach_stock_metadata(rows)
    logger.info(f"[verify] Loaded {len(enriched)} pending predictions")
    return enriched


def load_pending_prediction_workset(
    *,
    lookback_days: int = 5,
    page_size: int = 600,
    run_date: str | None = None,
    stale_grace_days: int = 10,
    max_rows: int = 12_000,
) -> dict[str, Any]:
    """Drain one deterministic verification workset with cursor pagination."""
    size = max(1, min(int(page_size), 1_000))
    cap = max(size, min(int(max_rows), 50_000))
    rows: list[dict] = []
    cursor: tuple[str, str, int] | None = None
    pages = 0
    exhausted = False
    while len(rows) < cap:
        page = load_pending_predictions(
            lookback_days=lookback_days,
            limit=min(size, cap - len(rows)),
            run_date=run_date,
            stale_grace_days=stale_grace_days,
            cursor=cursor,
        )
        pages += 1
        if not page:
            exhausted = True
            break
        rows.extend(page)
        last = page[-1]
        next_cursor = (
            str(last.get("prediction_date") or ""),
            str(last.get("generated_at") or ""),
            int(last["id"]),
        )
        if next_cursor == cursor:
            raise RuntimeError("verification_cursor_did_not_advance")
        cursor = next_cursor
        if len(page) < size:
            exhausted = True
            break
    return {
        "rows": rows,
        "pages": pages,
        "page_size": size,
        "max_rows": cap,
        "exhausted": exhausted,
        "truncated": not exhausted,
        "cursor": cursor,
    }


def load_predictions_for_verification_repair(
    start_date: str,
    end_date: str,
    *,
    limit: int = 5000,
) -> list[dict]:
    """Load an explicit date slice for deterministic five-session label rebuild."""
    rows = LEARNING_D1_CLIENT.query(
        """
        SELECT p.*
        FROM predictions p
        WHERE p.prediction_date BETWEEN ? AND ?
          AND p.forecast_data IS NOT NULL
        ORDER BY p.prediction_date ASC, p.generated_at ASC
        LIMIT ?
        """,
        params=[start_date, end_date, limit],
    )
    return _attach_stock_metadata(rows)


def rebuild_verification_labels(
    start_date: str,
    end_date: str,
    *,
    limit: int = 5000,
    dry_run: bool = True,
) -> dict[str, Any]:
    rows = load_predictions_for_verification_repair(start_date, end_date, limit=limit)
    prepared = prepare_verification_updates(rows)
    updates = prepared["verify_updates"]
    updated_ids = {int(update["id"]) for update in updates}
    stale_ids = [int(row["id"]) for row in rows if int(row["id"]) not in updated_ids]
    written = 0 if dry_run else write_verified_predictions(updates)
    cleared = 0 if dry_run else clear_verification_labels(stale_ids)
    return {
        "status": "ok",
        "dry_run": dry_run,
        "start_date": start_date,
        "end_date": end_date,
        "rows_loaded": len(rows),
        "mature_rows": len(updates),
        "immature_or_invalid_rows": len(rows) - len(updates),
        "written": written,
        "stale_labels_clear_planned": len(stale_ids),
        "stale_labels_cleared": cleared,
        "metrics": prepared.get("metrics") or {},
        "errors": prepared.get("errors") or [],
    }


MARKET_RISK_ASOF_SQL = """
SELECT date, risk_level, risk_score
FROM market_risk
WHERE date <= ?
  AND date >= COALESCE((SELECT MAX(date) FROM market_risk WHERE date <= ?), ?)
ORDER BY date ASC
""".strip()


def load_market_risk_asof(business_dates: list[str]) -> dict[str, dict]:
    """Map each business date to the last market_risk row dated on or before it.

    One indexed range read covers the whole batch: from the last row at or
    before the earliest date up to the latest date. A date with no row on or
    before it maps to nothing, so the caller stamps NULL instead of a later row.
    """
    wanted = sorted({str(d) for d in business_dates if d})
    if not wanted:
        return {}
    rows = CORE_D1_CLIENT.query(
        MARKET_RISK_ASOF_SQL,
        params=[wanted[-1], wanted[0], wanted[0]],
    )
    ordered = sorted((row for row in rows if row.get("date")), key=lambda row: str(row["date"]))
    risk_dates = [str(row["date"]) for row in ordered]
    resolved: dict[str, dict] = {}
    for business_date in wanted:
        index = bisect_right(risk_dates, business_date) - 1
        if index >= 0:
            row = ordered[index]
            resolved[business_date] = {
                "date": risk_dates[index],
                "risk_level": row.get("risk_level"),
                "risk_score": row.get("risk_score"),
            }
    return resolved


def load_bars_for_prediction(stock_id: int, generated_at: str, prediction_date: str | None = None) -> list[dict]:
    """Load the first seven post-prediction sessions from the Market D1 owner."""
    if prediction_date:
        business_date = datetime.fromisoformat(prediction_date).date()
    else:
        business_date = datetime.fromisoformat(generated_at.replace("Z", "+00:00")).date()
    stock = _stock_metadata_by_id([stock_id]).get(int(stock_id))
    if not stock or not stock.get("symbol"):
        return []
    return MARKET_D1_CLIENT.query(
        """
        SELECT date, open, high, low, close,
               adj_open, adj_high, adj_low, adj_close
        FROM canonical_market_daily
        WHERE stock_id = ? AND source = 'finlab.price' AND date > ?
          AND open > 0 AND high > 0 AND low > 0 AND close > 0
          AND adj_open > 0 AND adj_high > 0 AND adj_low > 0 AND adj_close > 0
        ORDER BY date ASC LIMIT 7
        """,
        params=[str(stock["symbol"]), business_date.isoformat()],
    )

def load_bars_for_predictions(predictions: list[dict], chunk_size: int = 80) -> dict[int, list[dict]]:
    """Load OHLC bars from Market D1 after resolving stock identity in Core D1."""
    if not predictions:
        return {}

    windows: list[tuple[int, str]] = []
    for pred in predictions:
        if pred.get("prediction_date"):
            business_date = datetime.fromisoformat(str(pred["prediction_date"])).date()
        else:
            business_date = datetime.fromisoformat(str(pred["generated_at"]).replace("Z", "+00:00")).date()
        windows.append((int(pred["stock_id"]), business_date.isoformat()))

    stock_ids = sorted({window[0] for window in windows})
    min_date = min(window[1] for window in windows)
    metadata = _stock_metadata_by_id(stock_ids)
    id_by_symbol = {
        str(stock["symbol"]): stock_id
        for stock_id, stock in metadata.items()
        if stock.get("symbol")
    }
    symbols = sorted(id_by_symbol)
    bars_by_stock: dict[int, list[dict]] = {}

    for index in range(0, len(symbols), chunk_size):
        chunk = symbols[index:index + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        rows = MARKET_D1_CLIENT.query(
            f"""
            SELECT stock_id AS symbol, date, open, high, low, close,
                   adj_open, adj_high, adj_low, adj_close
            FROM canonical_market_daily
            WHERE stock_id IN ({placeholders})
              AND source = 'finlab.price'
              AND date > ?
              AND open > 0 AND high > 0 AND low > 0 AND close > 0
              AND adj_open > 0 AND adj_high > 0 AND adj_low > 0 AND adj_close > 0
            ORDER BY stock_id ASC, date ASC
            """,
            params=[*chunk, min_date],
        )
        for row in rows:
            stock_id = id_by_symbol.get(str(row.get("symbol") or ""))
            if stock_id is not None:
                bars_by_stock.setdefault(stock_id, []).append(row)

    return bars_by_stock

def _prediction_bar_start(pred: dict) -> str:
    if pred.get("prediction_date"):
        business_date = datetime.fromisoformat(str(pred["prediction_date"])).date()
    else:
        business_date = datetime.fromisoformat(str(pred["generated_at"]).replace("Z", "+00:00")).date()
    return business_date.isoformat()


def verify_single_prediction(
    pred: dict,
    market_risk: dict,
    bars_override: list[dict] | None = None,
) -> dict | None:
    """
    Verify a single prediction: parse forecast_data, load bars, simulate trade.

    Returns update payload dict, or None if skipped (neutral/no bars/bad data).
    Structure matches the 19-parameter UPDATE_VERIFY_SQL binding order.
    """
    # ── Parse forecast_data ──────────────────────────────────────────────────
    try:
        fd = json.loads(pred.get("forecast_data") or "{}")
    except (ValueError, TypeError):
        return None

    signal = fd.get("signal") or ""
    predicted_direction = (
        "up" if "BUY" in signal
        else "down" if "SELL" in signal
        else "neutral"
    )

    # Neutral — mark as -1 (skipped) and return
    # Predicted price (horizon midpoint, fall back to last)
    forecasts: list = fd.get("forecasts") or []
    predicted_price = None
    if forecasts:
        mid = forecasts[4] if len(forecasts) > 4 else forecasts[-1]
        if isinstance(mid, dict):
            predicted_price = mid.get("forecast")

    # ── Load bars ────────────────────────────────────────────────────────────
    if bars_override is None:
        bars = load_bars_for_prediction(pred["stock_id"], pred["generated_at"], pred.get("prediction_date"))
    else:
        bars = bars_override
    if len(bars) < VERIFICATION_HORIZON_SESSIONS:
        return None  # the stock-specific five-session label is not mature

    horizon_bars = bars[:VERIFICATION_HORIZON_SESSIONS]

    # ── Derive entry/stop/targets (fall back to defaults if null) ────────────
    actual_bar = horizon_bars[-1]
    actual_price = actual_bar["close"]
    label_end_price = actual_bar.get("adj_close")
    label_end_date = str(actual_bar.get("date") or "").strip()
    if not label_end_date or not label_end_price or label_end_price <= 0:
        return None
    label_entry_price = horizon_bars[0].get("adj_open")
    if not label_entry_price or label_entry_price <= 0:
        return None
    # Cross-sectional model evaluation requires one stock/date outcome shared by
    # every model. Planned entry remains the trade-simulation input only.
    entry_price = pred.get("entry_price") or label_entry_price
    is_long = predicted_direction == "up"
    stop_loss = pred.get("stop_loss") or (entry_price * (0.95 if is_long else 1.05))
    target1 = pred.get("target1") or (entry_price * (1.05 if is_long else 0.95))
    target2 = pred.get("target2") or (entry_price * (1.08 if is_long else 0.92))

    actual_return_pct = (label_end_price - label_entry_price) / label_entry_price - CANONICAL_ROUNDTRIP_COST_RATE

    # Actual direction with noise band (matches worker 1.001/0.999 bands)
    if actual_return_pct > 0.001:
        actual_direction = "up"
    elif actual_return_pct < -0.001:
        actual_direction = "down"
    else:
        actual_direction = "neutral"
    price_error_pct = None
    if predicted_price is not None:
        price_error_pct = abs((predicted_price - actual_price) / actual_price) * 100

    # Neutral/HOLD rows are not directional trade calls, but weekly IC needs
    # actual_return_pct for every per-model rank_score row.
    if predicted_direction == "neutral":
        return {
            "id": pred["id"],
            "stock_id": pred["stock_id"],
            "model_name": pred.get("model_name"),
            "bind": [
                predicted_direction,
                predicted_price,
                actual_direction,
                actual_price,
                None,
                price_error_pct,
                market_risk.get("risk_level"),
                market_risk.get("risk_score"),
                actual_return_pct,
                None,
                None,
                None,
                None,
                None,
                VERIFICATION_RETURN_SEMANTIC_VERSION,
                label_entry_price,
                label_end_date,
                label_end_date,
                pred["id"],
            ],
            "arf": None,
        }

    is_correct = 1 if predicted_direction == actual_direction else 0

    # ── Simulate trade ───────────────────────────────────────────────────────
    sim: TradeSimulationResult = simulate_trade(
        direction=predicted_direction,  # type: ignore[arg-type]
        entry=entry_price,
        stop=stop_loss,
        target1=target1,
        target2=target2,
        bars=horizon_bars,
    )

    # ── Build update binding (matches UPDATE_VERIFY_SQL parameter order) ─────
    return {
        "id": pred["id"],
        "stock_id": pred["stock_id"],
        "model_name": pred.get("model_name"),
        "bind": [
            predicted_direction,
            predicted_price,
            actual_direction,
            actual_price,
            is_correct,
            price_error_pct,
            market_risk.get("risk_level"),
            market_risk.get("risk_score"),
            actual_return_pct,
            sim.outcome,
            sim.trade_pnl_pct,
            sim.trade_pnl_r,
            sim.max_favorable,
            sim.max_adverse,
            VERIFICATION_RETURN_SEMANTIC_VERSION,
            label_entry_price,
            label_end_date,
            label_end_date,
            pred["id"],
        ],
        "arf": {
            "stock_id": pred["stock_id"],
            "symbol": pred.get("symbol"),
            "predicted_direction": predicted_direction,
            "actual_direction": actual_direction,
            "actual_return_pct": actual_return_pct,
            "realized_pnl_r": sim.trade_pnl_r,
            "forecast_pct": fd.get("forecast_pct") or 0.0,
            "arf_features": fd.get("arf_features") or [],
            "prediction_id": pred["id"],
        } if (fd.get("arf_features") and len(fd.get("arf_features") or []) > 0) else None,
    }


def write_verified_predictions(updates: list[dict]) -> int:
    """Batch-update predictions table with verification results."""
    if not updates:
        return 0
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    with with_domain_transaction("learning", [advisory_lock("learning", "retention_exact_delete:learning:predictions")]):
        result = LEARNING_D1_CLIENT.batch_execute([(UPDATE_VERIFY_SQL, u["bind"]) for u in updates])
    return result.get("changes_total", 0)


def clear_verification_labels(prediction_ids: list[int]) -> int:
    """Fail closed when a repaired row cannot form the canonical horizon label."""
    if not prediction_ids:
        return 0
    sql = """
        UPDATE predictions SET
            actual_direction = NULL,
            actual_price = NULL,
            direction_correct = NULL,
            price_error_pct = NULL,
            actual_return_pct = NULL,
            trade_outcome = NULL,
            trade_pnl_pct = NULL,
            trade_pnl_r = NULL,
            max_favorable_pct = NULL,
            max_adverse_pct = NULL,
            verification_label_schema_version = NULL,
            verification_label_entry_price = NULL,
            verification_label_end_date = NULL,
            verification_label_known_date = NULL,
            verified_at = NULL
        WHERE id = ?
    """.strip()
    from services.pg_d1_adapter import advisory_lock, with_domain_transaction
    with with_domain_transaction("learning", [advisory_lock("learning", "retention_exact_delete:learning:predictions")]):
        result = LEARNING_D1_CLIENT.batch_execute([(sql, [prediction_id]) for prediction_id in prediction_ids])
    return result.get("changes_total", 0)


def prepare_verification_updates(pending: list[dict]) -> dict:
    """Simulate pending predictions and return batched D1/ARF update payloads.

    Each row is stamped with the market risk as of its own prediction date,
    never the latest row at verification time.
    """
    updates: list[dict] = []
    arf_batch: list[dict] = []
    errors: list[str] = []
    skipped_no_bars = 0
    skipped_immature_bars = 0
    skipped_no_update = 0
    bars_by_stock = load_bars_for_predictions(pending)
    business_dates: list[str] = []
    for pred in pending:
        try:
            business_dates.append(_prediction_bar_start(pred))
        except (KeyError, TypeError, ValueError):
            continue  # reported per row in the loop below
    market_risk_by_date = load_market_risk_asof(business_dates)

    for pred in pending:
        try:
            look_from = _prediction_bar_start(pred)
            pred_bars = [
                b for b in bars_by_stock.get(int(pred["stock_id"]), [])
                if str(b.get("date")) > look_from
            ][:7]
            if not pred_bars:
                skipped_no_bars += 1
                continue
            if len(pred_bars) < VERIFICATION_HORIZON_SESSIONS:
                skipped_immature_bars += 1
                continue
            result = verify_single_prediction(
                pred,
                market_risk_by_date.get(look_from) or {},
                bars_override=pred_bars,
            )
            if result is None:
                skipped_no_update += 1
                continue
            updates.append(result)
            if result.get("arf"):
                arf_batch.append(result["arf"])
        except Exception as e:
            msg = f"prediction {pred.get('id')} failed: {e}"
            logger.error(f"[verify] Failed pred {pred.get('id')}: {e}")
            errors.append(msg)

    return {
        "verify_updates": updates,
        "arf_feedback_items": arf_batch,
        "errors": errors,
        "metrics": {
            "skipped_no_bars": skipped_no_bars,
            "skipped_immature_bars": skipped_immature_bars,
            "skipped_no_update": skipped_no_update,
        },
    }


def summarize_verification_updates(pending_count: int, updates: list[dict]) -> dict:
    """Build stable summary metrics for verified prediction updates."""
    verified = len(updates)
    correct = sum(1 for u in updates if u["bind"][4] == 1)
    total_pnl = sum(u["bind"][10] or 0 for u in updates)
    return {
        "pending": pending_count,
        "verified": verified,
        "correct": correct,
        "total_pnl_pct": total_pnl,
    }


def _with_cold_groups(groups: list[dict], cold: dict[tuple[int, str], dict], count_column: str) -> list[dict]:
    """Hot groups plus groups whose rows are all archived, so their 'all' rows stay complete."""
    seen = {(int(g["stock_id"]), str(g["model_name"])) for g in groups}
    return [*groups, *({"stock_id": key[0], "model_name": key[1]} for key, row in cold.items()
                       if key not in seen and int(row.get(count_column) or 0) > 0)]


def _ratio(numerator: Any, denominator: Any) -> float | None:
    return numerator / denominator if (denominator or 0) > 0 else None


# ═══════════════════════════════════════════════════════════════════════════════
# model_accuracy update (port of worker updateModelAccuracy + upsertAccuracy)
# ═══════════════════════════════════════════════════════════════════════════════

def update_model_accuracy() -> int:
    """
    Refresh model_accuracy table for all (stock, model) groups with verified preds.

    1:1 port of predictionVerifier.ts:299-418.
    Returns number of (stock_id, model_name) groups updated.
    """
    groups = LEARNING_D1_CLIENT.query(
        "SELECT DISTINCT stock_id, model_name FROM predictions "
        "WHERE direction_correct IN (0, 1)"
    )
    now = datetime.now(timezone.utc)
    since_30 = (now - timedelta(days=30)).isoformat()
    since_90 = (now - timedelta(days=90)).isoformat()

    count = 0
    # period='all' also covers rows the retention drain archived: their totals live in
    # prediction_cold_stats_v1. 30d/90d stay inside the 120-day hot window.
    cold = load_prediction_cold_stats(LEARNING_D1_CLIENT.query)
    for g in _with_cold_groups(groups, cold, "d_total"):
        archived = cold.get((int(g["stock_id"]), str(g["model_name"])))
        if archived:
            _upsert_accuracy_with_archive(g["stock_id"], g["model_name"], archived)
        else:
            _upsert_accuracy(g["stock_id"], g["model_name"], "all", None)
        _upsert_accuracy(g["stock_id"], g["model_name"], "30d", since_30)
        _upsert_accuracy(g["stock_id"], g["model_name"], "90d", since_90)
        count += 1
    logger.info(f"[verify] model_accuracy updated for {count} groups")
    return count


def _upsert_accuracy_with_archive(stock_id: int, model_name: str, archived: dict) -> None:
    """period='all' over hot rows plus archived totals; same metrics as _upsert_accuracy."""
    t = combine_prediction_partials(hot_prediction_partials(LEARNING_D1_CLIENT.query, stock_id, model_name), archived)
    total, correct = t["d_total"], t["d_correct"]
    accuracy = correct / total if total else 0
    avg_win, avg_loss = _ratio(t["d_win_sum"], t["d_win_n"]), _ratio(t["d_loss_sum"], t["d_loss_n"])
    expectancy = (accuracy * avg_win + (1 - accuracy) * avg_loss
                  if (avg_win is not None and avg_loss is not None) else None)
    _write_model_accuracy([
        stock_id, model_name, "all",
        total, correct, accuracy, _ratio(t["d_err_sum"], t["d_err_n"]),
        _ratio(t["d_low_correct"], t["d_low_total"]), _ratio(t["d_high_correct"], t["d_high_total"]),
        t["d_low_total"], t["d_high_total"],
        avg_win, avg_loss, _ratio(t["d_gross_profit"], t["d_gross_loss"]),
        _ratio(t["d_pnl_sum"], t["d_pnl_n"]), _ratio(t["d_r_sum"], t["d_r_n"]),
        _ratio(t["d_hit_target"], t["d_pnl_n"]), _ratio(t["d_hit_stop"], t["d_pnl_n"]), expectancy,
    ])


def _upsert_accuracy(
    stock_id: int, model_name: str, period: str, since: str | None,
) -> None:
    """Mirrors worker upsertAccuracy (predictionVerifier.ts:315-418)."""
    if since:
        where_base = (
            "stock_id=? AND model_name=? AND direction_correct IN (0,1) "
            "AND generated_at >= ?"
        )
        params: list[Any] = [stock_id, model_name, since]
    else:
        where_base = "stock_id=? AND model_name=? AND direction_correct IN (0,1)"
        params = [stock_id, model_name]

    row = LEARNING_D1_CLIENT.query(
        f"SELECT COUNT(*) as total, SUM(direction_correct) as correct, "
        f"AVG(price_error_pct) as avg_err FROM predictions WHERE {where_base}",
        params=params,
    )
    if not row or (row[0].get("total") or 0) < 1:
        return
    r = row[0]

    low_risk = LEARNING_D1_CLIENT.query(
        f"SELECT COUNT(*) as total, SUM(direction_correct) as correct "
        f"FROM predictions WHERE {where_base} "
        f"AND market_risk_level IN ('green','yellow')",
        params=params,
    )
    high_risk = LEARNING_D1_CLIENT.query(
        f"SELECT COUNT(*) as total, SUM(direction_correct) as correct "
        f"FROM predictions WHERE {where_base} "
        f"AND market_risk_level IN ('red','black')",
        params=params,
    )
    win_rows = LEARNING_D1_CLIENT.query(
        f"SELECT AVG(actual_return_pct) as avg_win FROM predictions "
        f"WHERE {where_base} AND direction_correct=1 "
        f"AND actual_return_pct IS NOT NULL",
        params=params,
    )
    loss_rows = LEARNING_D1_CLIENT.query(
        f"SELECT AVG(actual_return_pct) as avg_loss FROM predictions "
        f"WHERE {where_base} AND direction_correct=0 "
        f"AND actual_return_pct IS NOT NULL",
        params=params,
    )
    trade_rows = LEARNING_D1_CLIENT.query(
        f"SELECT AVG(trade_pnl_pct) as avg_pnl, "
        f"AVG(trade_pnl_r) as avg_r, "
        f"SUM(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct ELSE 0 END) as gross_profit, "
        f"SUM(CASE WHEN trade_pnl_pct < 0 THEN ABS(trade_pnl_pct) ELSE 0 END) as gross_loss, "
        f"SUM(CASE WHEN trade_outcome='hit_target1' OR trade_outcome='hit_target2' "
        f"THEN 1 ELSE 0 END) as hit_target, "
        f"SUM(CASE WHEN trade_outcome='hit_stop' THEN 1 ELSE 0 END) as hit_stop, "
        f"COUNT(CASE WHEN trade_pnl_pct IS NOT NULL THEN 1 END) as trade_count "
        f"FROM predictions WHERE {where_base}",
        params=params,
    )

    total = r["total"] or 0
    correct = r["correct"] or 0
    accuracy = correct / total if total else 0
    lr = low_risk[0] if low_risk else {}
    hr = high_risk[0] if high_risk else {}
    acc_low = (lr.get("correct") / lr.get("total")) if (lr.get("total") or 0) > 0 else None
    acc_high = (hr.get("correct") / hr.get("total")) if (hr.get("total") or 0) > 0 else None
    avg_win = (win_rows[0].get("avg_win") if win_rows else None)
    avg_loss = (loss_rows[0].get("avg_loss") if loss_rows else None)
    tr = trade_rows[0] if trade_rows else {}
    profit_factor = (
        tr.get("gross_profit") / tr.get("gross_loss")
        if (tr.get("gross_loss") or 0) > 0 else None
    )
    win_rate = accuracy
    expectancy = (
        win_rate * avg_win + (1 - win_rate) * avg_loss
        if (avg_win is not None and avg_loss is not None) else None
    )
    tc = tr.get("trade_count") or 0
    hit_target_rate = tr.get("hit_target") / tc if tc > 0 else None
    hit_stop_rate = tr.get("hit_stop") / tc if tc > 0 else None

    _write_model_accuracy([
        stock_id, model_name, period,
        total, correct, accuracy, r.get("avg_err"),
        acc_low, acc_high, lr.get("total") or 0, hr.get("total") or 0,
        avg_win, avg_loss, profit_factor,
        tr.get("avg_pnl"), tr.get("avg_r"),
        hit_target_rate, hit_stop_rate, expectancy,
    ])


def _write_model_accuracy(params: list[Any]) -> None:
    LEARNING_D1_CLIENT.execute(
        """
        INSERT INTO model_accuracy (
          stock_id, model_name, period,
          total_count, correct_count, accuracy, avg_price_error,
          accuracy_in_low_risk, accuracy_in_high_risk, count_low_risk, count_high_risk,
          avg_win_pct, avg_loss_pct, profit_factor, avg_trade_pnl, avg_trade_pnl_r,
          hit_target_rate, hit_stop_rate, expectancy,
          last_updated
        ) VALUES (?,?,?, ?,?,?,?, ?,?,?,?, ?,?,?,?,?, ?,?,?, datetime('now'))
        ON CONFLICT(stock_id, model_name, period) DO UPDATE SET
          total_count          = excluded.total_count,
          correct_count        = excluded.correct_count,
          accuracy             = excluded.accuracy,
          avg_price_error      = excluded.avg_price_error,
          accuracy_in_low_risk = excluded.accuracy_in_low_risk,
          accuracy_in_high_risk= excluded.accuracy_in_high_risk,
          count_low_risk       = excluded.count_low_risk,
          count_high_risk      = excluded.count_high_risk,
          avg_win_pct          = excluded.avg_win_pct,
          avg_loss_pct         = excluded.avg_loss_pct,
          profit_factor        = excluded.profit_factor,
          avg_trade_pnl        = excluded.avg_trade_pnl,
          avg_trade_pnl_r      = excluded.avg_trade_pnl_r,
          hit_target_rate      = excluded.hit_target_rate,
          hit_stop_rate        = excluded.hit_stop_rate,
          expectancy           = excluded.expectancy,
          last_updated         = datetime('now')
        """,
        params=params,
    )


# ═══════════════════════════════════════════════════════════════════════════════
# trade_performance update (port of worker updateTradePerformance + upsertTradePerf)
# ═══════════════════════════════════════════════════════════════════════════════

def update_trade_performance() -> int:
    """1:1 port of predictionVerifier.ts:422-513."""
    groups = LEARNING_D1_CLIENT.query(
        "SELECT DISTINCT stock_id, model_name FROM predictions "
        "WHERE trade_pnl_pct IS NOT NULL"
    )
    now = datetime.now(timezone.utc)
    since_30 = (now - timedelta(days=30)).isoformat()
    since_90 = (now - timedelta(days=90)).isoformat()

    count = 0
    cold = load_prediction_cold_stats(LEARNING_D1_CLIENT.query)
    for g in _with_cold_groups(groups, cold, "t_total"):
        archived = cold.get((int(g["stock_id"]), str(g["model_name"])))
        if archived:
            _upsert_trade_perf_with_archive(g["stock_id"], g["model_name"], archived)
        else:
            _upsert_trade_perf(g["stock_id"], g["model_name"], "all", None)
        _upsert_trade_perf(g["stock_id"], g["model_name"], "30d", since_30)
        _upsert_trade_perf(g["stock_id"], g["model_name"], "90d", since_90)
        count += 1
    logger.info(f"[verify] trade_performance updated for {count} groups")
    return count


def _upsert_trade_perf_with_archive(stock_id: int, model_name: str, archived: dict) -> None:
    """period='all' over hot rows plus archived totals; same metrics as _upsert_trade_perf."""
    t = combine_prediction_partials(hot_prediction_partials(LEARNING_D1_CLIENT.query, stock_id, model_name), archived)
    total = t["t_total"]
    if total < 1:
        return
    wins = t["t_wins"]
    win_rate = wins / total
    avg_win, avg_loss = _ratio(t["t_win_sum"], wins), _ratio(t["t_loss_sum"], t["t_losses"])
    expectancy = (win_rate * avg_win + (1 - win_rate) * avg_loss
                  if (avg_win is not None and avg_loss is not None) else None)
    _write_trade_performance([
        stock_id, model_name, "all",
        total, wins, t["t_losses"], t["t_pnl_sum"],
        avg_win, avg_loss, t["t_max"], t["t_min"],
        _ratio(t["t_gross_profit"], t["t_gross_loss"]), expectancy, _ratio(t["t_r_sum"], t["t_r_n"]),
        t["t_hit_t1"], t["t_hit_t2"], t["t_hit_stop"], t["t_expired"],
        _ratio(t["t_mfe_sum"], t["t_mfe_n"]), _ratio(t["t_mae_sum"], t["t_mae_n"]),
    ])


def _upsert_trade_perf(
    stock_id: int, model_name: str, period: str, since: str | None,
) -> None:
    """Mirrors worker upsertTradePerf (predictionVerifier.ts:438-513)."""
    if since:
        where_base = (
            "stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL "
            "AND generated_at >= ?"
        )
        params: list[Any] = [stock_id, model_name, since]
    else:
        where_base = (
            "stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL"
        )
        params = [stock_id, model_name]

    rows = LEARNING_D1_CLIENT.query(
        f"""
        SELECT
          COUNT(*) as total,
          SUM(CASE WHEN trade_pnl_pct > 0 THEN 1 ELSE 0 END) as wins,
          SUM(CASE WHEN trade_pnl_pct < 0 THEN 1 ELSE 0 END) as losses,
          SUM(trade_pnl_pct) as total_pnl,
          AVG(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct END) as avg_win,
          AVG(CASE WHEN trade_pnl_pct < 0 THEN trade_pnl_pct END) as avg_loss,
          MAX(trade_pnl_pct) as max_win,
          MIN(trade_pnl_pct) as max_loss,
          SUM(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct ELSE 0 END) as gross_profit,
          SUM(CASE WHEN trade_pnl_pct < 0 THEN ABS(trade_pnl_pct) ELSE 0 END) as gross_loss,
          AVG(trade_pnl_r) as avg_r,
          SUM(CASE WHEN trade_outcome='hit_target1' THEN 1 ELSE 0 END) as hit_t1,
          SUM(CASE WHEN trade_outcome='hit_target2' THEN 1 ELSE 0 END) as hit_t2,
          SUM(CASE WHEN trade_outcome='hit_stop'    THEN 1 ELSE 0 END) as hit_stop,
          SUM(CASE WHEN trade_outcome='expired'     THEN 1 ELSE 0 END) as expired,
          AVG(max_favorable_pct) as avg_mfe,
          AVG(max_adverse_pct)   as avg_mae
        FROM predictions WHERE {where_base}
        """,
        params=params,
    )
    if not rows or (rows[0].get("total") or 0) < 1:
        return
    r = rows[0]
    total = r["total"]
    wins = r.get("wins") or 0
    gross_loss = r.get("gross_loss") or 0
    profit_factor = (r["gross_profit"] / gross_loss) if gross_loss > 0 else None
    win_rate = wins / total if total else 0
    avg_win = r.get("avg_win")
    avg_loss = r.get("avg_loss")
    expectancy = (
        win_rate * avg_win + (1 - win_rate) * avg_loss
        if (avg_win is not None and avg_loss is not None) else None
    )

    _write_trade_performance([
        stock_id, model_name, period,
        total, wins, r.get("losses") or 0, r.get("total_pnl"),
        avg_win, avg_loss, r.get("max_win"), r.get("max_loss"),
        profit_factor, expectancy, r.get("avg_r"),
        r.get("hit_t1") or 0, r.get("hit_t2") or 0,
        r.get("hit_stop") or 0, r.get("expired") or 0,
        r.get("avg_mfe"), r.get("avg_mae"),
    ])


def _write_trade_performance(params: list[Any]) -> None:
    LEARNING_D1_CLIENT.execute(
        """
        INSERT INTO trade_performance (
          stock_id, model_name, period,
          total_trades, win_trades, loss_trades, total_pnl_pct,
          avg_win_pct, avg_loss_pct, max_win_pct, max_loss_pct,
          profit_factor, expectancy, avg_pnl_r,
          hit_target1_count, hit_target2_count, hit_stop_count, expired_count,
          avg_mfe, avg_mae, last_updated
        ) VALUES (?,?,?, ?,?,?,?, ?,?,?,?, ?,?,?, ?,?,?,?, ?,?,datetime('now'))
        ON CONFLICT(stock_id, model_name, period) DO UPDATE SET
          total_trades      = excluded.total_trades,
          win_trades        = excluded.win_trades,
          loss_trades       = excluded.loss_trades,
          total_pnl_pct     = excluded.total_pnl_pct,
          avg_win_pct       = excluded.avg_win_pct,
          avg_loss_pct      = excluded.avg_loss_pct,
          max_win_pct       = excluded.max_win_pct,
          max_loss_pct      = excluded.max_loss_pct,
          profit_factor     = excluded.profit_factor,
          expectancy        = excluded.expectancy,
          avg_pnl_r         = excluded.avg_pnl_r,
          hit_target1_count = excluded.hit_target1_count,
          hit_target2_count = excluded.hit_target2_count,
          hit_stop_count    = excluded.hit_stop_count,
          expired_count     = excluded.expired_count,
          avg_mfe           = excluded.avg_mfe,
          avg_mae           = excluded.avg_mae,
          last_updated      = datetime('now')
        """,
        params=params,
    )


# ═══════════════════════════════════════════════════════════════════════════════
# Public run_verify_pipeline — called by LangGraph node
# ═══════════════════════════════════════════════════════════════════════════════

def run_verify_pipeline(lookback_days: int = 5, limit: int = 200) -> dict:
    """
    Main entry: load pending → verify each → write back → update aggregates.

    Returns summary dict for LangGraph state:
        {
          'pending': int,
          'verified': int,
          'correct': int,
          'total_pnl_pct': float,
          'model_accuracy_groups': int,
          'trade_performance_groups': int,
          'arf_feedback_items': list[dict],
        }
    """
    workset = load_pending_prediction_workset(
        lookback_days=lookback_days,
        page_size=limit,
    )
    pending = workset["rows"]
    if not pending:
        logger.info("[verify] No pending predictions to verify")
        return {
            "pending": 0, "verified": 0, "correct": 0, "total_pnl_pct": 0.0,
            "model_accuracy_groups": 0, "trade_performance_groups": 0,
            "arf_feedback_items": [],
            "verification_pages": workset["pages"],
            "verification_workset_truncated": workset["truncated"],
        }

    prepared = prepare_verification_updates(pending)
    updates = prepared["verify_updates"]

    # Write back all at once (batch)
    write_verified_predictions(updates)

    summary = summarize_verification_updates(len(pending), updates)

    accuracy_pct = (summary["correct"] / summary["verified"] * 100) if summary["verified"] else 0
    logger.info(
        f"[verify] Verified {summary['verified']}, correct {summary['correct']} ({accuracy_pct:.1f}%) "
        f"total simulated PnL: {summary['total_pnl_pct'] * 100:.1f}%"
    )

    ma_count = update_model_accuracy()
    tp_count = update_trade_performance()

    return {
        **summary,
        "model_accuracy_groups": ma_count,
        "trade_performance_groups": tp_count,
        "arf_feedback_items": prepared["arf_feedback_items"],
        "verification_pages": workset["pages"],
        "verification_workset_truncated": workset["truncated"],
    }


# ── Card #954 (P1 learning Batch 6): PG-native SQL constants & builders (additive; D1 unchanged) ──

_VERIFY_PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

_VERIFY_PREDICTIONS_PG_COLUMNS = (
    "p.id, p.stock_id, p.model_name, p.generated_at, p.prediction_date, p.horizon, "
    "p.rmse, p.mape, p.direction_accuracy, p.best_model, p.forecast_data, "
    "p.entry_price, p.stop_loss, p.target1, p.target2, p.trade_signal, "
    "p.predicted_direction, p.predicted_price, p.actual_direction, p.actual_price, "
    "p.direction_correct, p.price_error_pct, p.verified_at, p.market_risk_level, "
    "p.market_risk_score, p.feature_version, p.actual_return_pct, p.trade_outcome, "
    "p.trade_pnl_pct, p.trade_pnl_r, p.max_favorable_pct, p.max_adverse_pct, "
    "p.verification_label_schema_version, p.verification_label_entry_price, "
    "p.verification_label_end_date, p.verification_label_known_date, "
    "p.created_at, p.signal_raw"
)


def build_verify_stock_metadata_pg_sql(stock_count: int) -> str:
    if not isinstance(stock_count, int) or stock_count < 1:
        raise ValueError(f"verify_invalid_stock_count:{stock_count}")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    return f"SELECT id, symbol, market FROM core.stocks WHERE id IN ({placeholders})"


VERIFY_LATEST_PRICE_DATE_PG_SQL = """
SELECT MAX(date) AS latest_date
  FROM market.canonical_market_daily
 WHERE stock_id = '0050' AND source = 'finlab.price' AND date <= $1
""".strip()

VERIFY_MATURE_PREDICTION_DATE_PG_SQL = """
SELECT date AS mature_prediction_date
  FROM (
    SELECT DISTINCT date
      FROM market.canonical_market_daily
     WHERE stock_id = '0050' AND source = 'finlab.price' AND date <= $1
  ) AS sub
 ORDER BY date DESC
 LIMIT 1 OFFSET $2
""".strip()


def build_verify_load_pending_predictions_pg_sql(*, has_cursor: bool = False) -> str:
    if has_cursor:
        cursor_sql = (
            "AND (\n"
            "     p.prediction_date > $4\n"
            "  OR (p.prediction_date = $5 AND COALESCE(p.generated_at, '') > $6)\n"
            "  OR (p.prediction_date = $7 AND COALESCE(p.generated_at, '') = $8 AND p.id > $9)\n"
            ")"
        )
        limit_param = "$10"
    else:
        cursor_sql = ""
        limit_param = "$4"
    return f"""
SELECT {_VERIFY_PREDICTIONS_PG_COLUMNS}
  FROM learning.predictions p
 WHERE (
        p.verified_at IS NULL
     OR p.actual_return_pct IS NULL
     OR COALESCE(p.verification_label_schema_version, '') <> $1
     OR p.verification_label_entry_price IS NULL
     OR p.verification_label_end_date IS NULL
     OR p.verification_label_known_date IS NULL
 )
   AND p.prediction_date BETWEEN $2 AND $3
   AND p.forecast_data IS NOT NULL
   {cursor_sql}
 ORDER BY p.prediction_date ASC, COALESCE(p.generated_at, '') ASC, p.id ASC
 LIMIT {limit_param}
""".strip()


VERIFY_LOAD_PREDICTIONS_REPAIR_PG_SQL = f"""
SELECT {_VERIFY_PREDICTIONS_PG_COLUMNS}
  FROM learning.predictions p
 WHERE p.prediction_date BETWEEN $1 AND $2
   AND p.forecast_data IS NOT NULL
 ORDER BY p.prediction_date ASC NULLS FIRST,
          p.generated_at ASC NULLS FIRST,
          p.model_name ASC,
          p.stock_id ASC,
          p.id ASC
 LIMIT $3
""".strip()

MARKET_RISK_ASOF_PG_SQL = """
SELECT date, risk_level, risk_score
  FROM core.market_risk
 WHERE date <= $1
   AND date >= COALESCE((SELECT MAX(date) FROM core.market_risk WHERE date <= $2), $3)
 ORDER BY date ASC
""".strip()

VERIFY_LOAD_BARS_FOR_PREDICTION_PG_SQL = """
SELECT date, open, high, low, close,
       adj_open, adj_high, adj_low, adj_close
  FROM market.canonical_market_daily
 WHERE stock_id = $1 AND source = 'finlab.price' AND date > $2
   AND open > 0 AND high > 0 AND low > 0 AND close > 0
   AND adj_open > 0 AND adj_high > 0 AND adj_low > 0 AND adj_close > 0
 ORDER BY date ASC
 LIMIT 7
""".strip()


def build_verify_load_bars_for_predictions_pg_sql(symbol_count: int) -> str:
    if not isinstance(symbol_count, int) or symbol_count < 1:
        raise ValueError(f"verify_invalid_symbol_count:{symbol_count}")
    placeholders = ",".join(f"${i}" for i in range(1, symbol_count + 1))
    date_param = f"${symbol_count + 1}"
    return f"""
SELECT stock_id AS symbol, date, open, high, low, close,
       adj_open, adj_high, adj_low, adj_close
  FROM market.canonical_market_daily
 WHERE stock_id IN ({placeholders})
   AND source = 'finlab.price'
   AND date > {date_param}
   AND open > 0 AND high > 0 AND low > 0 AND close > 0
   AND adj_open > 0 AND adj_high > 0 AND adj_low > 0 AND adj_close > 0
 ORDER BY stock_id ASC, date ASC
""".strip()


VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL = """
UPDATE learning.predictions
   SET actual_direction = NULL,
       actual_price = NULL,
       direction_correct = NULL,
       price_error_pct = NULL,
       actual_return_pct = NULL,
       trade_outcome = NULL,
       trade_pnl_pct = NULL,
       trade_pnl_r = NULL,
       max_favorable_pct = NULL,
       max_adverse_pct = NULL,
       verification_label_schema_version = NULL,
       verification_label_entry_price = NULL,
       verification_label_end_date = NULL,
       verification_label_known_date = NULL,
       verified_at = NULL
 WHERE id = $1
""".strip()

VERIFY_MODEL_ACCURACY_GROUPS_PG_SQL = """
SELECT DISTINCT stock_id, model_name
  FROM learning.predictions
 WHERE direction_correct IN (0, 1)
""".strip()


def _verify_accuracy_where_pg(*, has_since: bool) -> str:
    base = "stock_id = $1 AND model_name = $2 AND direction_correct IN (0, 1)"
    return f"{base} AND generated_at >= $3" if has_since else base


def build_verify_accuracy_overall_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT COUNT(*) AS total, SUM(direction_correct)::BIGINT AS correct, "
        "AVG(price_error_pct) AS avg_err "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)}"
    )


def build_verify_accuracy_low_risk_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT COUNT(*) AS total, SUM(direction_correct)::BIGINT AS correct "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)} "
        "AND market_risk_level IN ('green', 'yellow')"
    )


def build_verify_accuracy_high_risk_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT COUNT(*) AS total, SUM(direction_correct)::BIGINT AS correct "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)} "
        "AND market_risk_level IN ('red', 'black')"
    )


def build_verify_accuracy_avg_win_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT AVG(actual_return_pct) AS avg_win "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)} "
        "AND direction_correct = 1 AND actual_return_pct IS NOT NULL"
    )


def build_verify_accuracy_avg_loss_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT AVG(actual_return_pct) AS avg_loss "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)} "
        "AND direction_correct = 0 AND actual_return_pct IS NOT NULL"
    )


def build_verify_accuracy_trade_stats_pg_sql(*, has_since: bool = False) -> str:
    return (
        "SELECT AVG(trade_pnl_pct) AS avg_pnl, "
        "AVG(trade_pnl_r) AS avg_r, "
        "SUM(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct ELSE 0 END) AS gross_profit, "
        "SUM(CASE WHEN trade_pnl_pct < 0 THEN ABS(trade_pnl_pct) ELSE 0 END) AS gross_loss, "
        "SUM(CASE WHEN trade_outcome = 'hit_target1' OR trade_outcome = 'hit_target2' THEN 1 ELSE 0 END) AS hit_target, "
        "SUM(CASE WHEN trade_outcome = 'hit_stop' THEN 1 ELSE 0 END) AS hit_stop, "
        "COUNT(CASE WHEN trade_pnl_pct IS NOT NULL THEN 1 END) AS trade_count "
        f"FROM learning.predictions WHERE {_verify_accuracy_where_pg(has_since=has_since)}"
    )


VERIFY_WRITE_MODEL_ACCURACY_PG_SQL = f"""
INSERT INTO learning.model_accuracy (
  stock_id, model_name, period,
  total_count, correct_count, accuracy, avg_price_error,
  accuracy_in_low_risk, accuracy_in_high_risk, count_low_risk, count_high_risk,
  avg_win_pct, avg_loss_pct, profit_factor, avg_trade_pnl, avg_trade_pnl_r,
  hit_target_rate, hit_stop_rate, expectancy,
  last_updated
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
  $17, $18, $19, {_VERIFY_PG_NOW_UTC_EXPR}
)
ON CONFLICT (stock_id, model_name, period) DO UPDATE SET
  total_count           = EXCLUDED.total_count,
  correct_count         = EXCLUDED.correct_count,
  accuracy              = EXCLUDED.accuracy,
  avg_price_error       = EXCLUDED.avg_price_error,
  accuracy_in_low_risk  = EXCLUDED.accuracy_in_low_risk,
  accuracy_in_high_risk = EXCLUDED.accuracy_in_high_risk,
  count_low_risk        = EXCLUDED.count_low_risk,
  count_high_risk       = EXCLUDED.count_high_risk,
  avg_win_pct           = EXCLUDED.avg_win_pct,
  avg_loss_pct          = EXCLUDED.avg_loss_pct,
  profit_factor         = EXCLUDED.profit_factor,
  avg_trade_pnl         = EXCLUDED.avg_trade_pnl,
  avg_trade_pnl_r       = EXCLUDED.avg_trade_pnl_r,
  hit_target_rate       = EXCLUDED.hit_target_rate,
  hit_stop_rate         = EXCLUDED.hit_stop_rate,
  expectancy            = EXCLUDED.expectancy,
  last_updated          = {_VERIFY_PG_NOW_UTC_EXPR}
""".strip()

VERIFY_TRADE_PERF_GROUPS_PG_SQL = """
SELECT DISTINCT stock_id, model_name
  FROM learning.predictions
 WHERE trade_pnl_pct IS NOT NULL
""".strip()


def build_verify_trade_perf_stats_pg_sql(*, has_since: bool = False) -> str:
    where = "stock_id = $1 AND model_name = $2 AND trade_pnl_pct IS NOT NULL"
    if has_since:
        where += " AND generated_at >= $3"
    return f"""
SELECT COUNT(*) AS total,
       SUM(CASE WHEN trade_pnl_pct > 0 THEN 1 ELSE 0 END) AS wins,
       SUM(CASE WHEN trade_pnl_pct < 0 THEN 1 ELSE 0 END) AS losses,
       SUM(trade_pnl_pct) AS total_pnl,
       AVG(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct END) AS avg_win,
       AVG(CASE WHEN trade_pnl_pct < 0 THEN trade_pnl_pct END) AS avg_loss,
       MAX(trade_pnl_pct) AS max_win,
       MIN(trade_pnl_pct) AS max_loss,
       SUM(CASE WHEN trade_pnl_pct > 0 THEN trade_pnl_pct ELSE 0 END) AS gross_profit,
       SUM(CASE WHEN trade_pnl_pct < 0 THEN ABS(trade_pnl_pct) ELSE 0 END) AS gross_loss,
       AVG(trade_pnl_r) AS avg_r,
       SUM(CASE WHEN trade_outcome = 'hit_target1' THEN 1 ELSE 0 END) AS hit_t1,
       SUM(CASE WHEN trade_outcome = 'hit_target2' THEN 1 ELSE 0 END) AS hit_t2,
       SUM(CASE WHEN trade_outcome = 'hit_stop'    THEN 1 ELSE 0 END) AS hit_stop,
       SUM(CASE WHEN trade_outcome = 'expired'     THEN 1 ELSE 0 END) AS expired,
       AVG(max_favorable_pct) AS avg_mfe,
       AVG(max_adverse_pct)   AS avg_mae
  FROM learning.predictions
 WHERE {where}
""".strip()


VERIFY_WRITE_TRADE_PERFORMANCE_PG_SQL = f"""
INSERT INTO learning.trade_performance (
  stock_id, model_name, period,
  total_trades, win_trades, loss_trades, total_pnl_pct,
  avg_win_pct, avg_loss_pct, max_win_pct, max_loss_pct,
  profit_factor, expectancy, avg_pnl_r,
  hit_target1_count, hit_target2_count, hit_stop_count, expired_count,
  avg_mfe, avg_mae, last_updated
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
  $17, $18, $19, $20, {_VERIFY_PG_NOW_UTC_EXPR}
)
ON CONFLICT (stock_id, model_name, period) DO UPDATE SET
  total_trades      = EXCLUDED.total_trades,
  win_trades        = EXCLUDED.win_trades,
  loss_trades       = EXCLUDED.loss_trades,
  total_pnl_pct     = EXCLUDED.total_pnl_pct,
  avg_win_pct       = EXCLUDED.avg_win_pct,
  avg_loss_pct      = EXCLUDED.avg_loss_pct,
  max_win_pct       = EXCLUDED.max_win_pct,
  max_loss_pct      = EXCLUDED.max_loss_pct,
  profit_factor     = EXCLUDED.profit_factor,
  expectancy        = EXCLUDED.expectancy,
  avg_pnl_r         = EXCLUDED.avg_pnl_r,
  hit_target1_count = EXCLUDED.hit_target1_count,
  hit_target2_count = EXCLUDED.hit_target2_count,
  hit_stop_count    = EXCLUDED.hit_stop_count,
  expired_count     = EXCLUDED.expired_count,
  avg_mfe           = EXCLUDED.avg_mfe,
  avg_mae           = EXCLUDED.avg_mae,
  last_updated      = {_VERIFY_PG_NOW_UTC_EXPR}
""".strip()


# ── Card #955 Closure Item D: Shared `learning.predictions` PG concurrency lock contract ──
# All writers mutating existing `learning.predictions` rows MUST serialize under the shared
# table-level advisory lock + ascending `id` row lock in ONE transaction (5s lock_timeout):
#   Shared writers on `learning.predictions`:
#     - worker/src/lib/retentionExactRows.ts (PR #927): `buildExactRetentionDeletePg`
#     - worker/src/lib/retentionPredictionColdStats.ts (PR #937): `predictionColdStatsStatement`
#     - ml-controller/services/learning_write_outbox.py (PR #946): `_replay_predictions`
#     - ml-controller/services/recommendation_service.py (PR #952): `prune_predictions_outside_universe`, `write_predictions_to_d1`
#     - ml-controller/services/verify_service.py (PR #951 + Card #955 Item D): `clear_verification_labels`, `write_verified_predictions`
#       (the latter sends `UPDATE_VERIFY_SQL` from ml-controller/services/_predictions_schema.py, which has its own lock rule)
#   Disjoint writer (proven in 2-conn PG16 test):
#     - worker/src/routes/other.ts (PR #929): `OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL` is an
#       append-only INSERT with surrogate `id`, `model_name='Ensemble'`, `prediction_date=NULL`,
#       and cannot collide with `prediction_date`-scoped or existing-`id`-scoped writers.
#
# Lock sequence for `clear_verification_labels` / `write_verified_predictions` (in ONE PG transaction):
#   1. `VERIFY_PREDICTIONS_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
#   2. `VERIFY_PREDICTIONS_ADVISORY_LOCK_PG_SQL` with params `('learning', 'predictions')`
#   3. `build_verify_predictions_row_lock_pg_sql(len(ids))` (`SELECT id ... ORDER BY id ASC FOR UPDATE`)
#   4. Execute `VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL` / `UPDATE_VERIFY_PG_SQL`

VERIFY_PREDICTIONS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

VERIFY_PREDICTIONS_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"
)


def build_verify_predictions_row_lock_pg_sql(id_count: int) -> str:
    """Standalone ascending `id` FOR UPDATE row lock for `learning.predictions` verification batches."""
    if not isinstance(id_count, int) or isinstance(id_count, bool) or id_count < 1:
        raise ValueError(f"verify_predictions_invalid_id_count:{id_count}")
    placeholders = ", ".join(f"${i}" for i in range(1, id_count + 1))
    return (
        "SELECT id\n"
        "  FROM learning.predictions\n"
        f" WHERE id IN ({placeholders})\n"
        " ORDER BY id ASC\n"
        "   FOR UPDATE"
    )
