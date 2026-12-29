"""
optuna.py — Optuna 自動化 endpoint (Cloud Run 版)
2026-04-07 Phase 1.6: 從 Modal 移到 Cloud Run

7 個 endpoint，對應 7 支 ml-controller/optuna_scripts/optuna_*.py
每個 endpoint:
1. 從 D1 直接抓最新資料 (CF REST API)
2. 呼叫 optuna search function
3. push 結果到 Worker KV (/api/admin/optuna-push)
4. 同步回傳結果

取代 Modal 路徑，避免：
- Modal 150s response timeout (web function 限制)
- 每次改 requirements.txt 都 rebuild image
- 額外的 Modal secret 管理

GCP Scheduler monthly groc `first saturday of month 16:00` 會 call 這個路徑（不再 call Modal）
"""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor, as_completed
import contextvars
import logging
import math
import os
import re
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import polars as pl
from fastapi import APIRouter, HTTPException, Body, Depends
from pydantic import BaseModel, Field

from services.cloud_run_jobs_client import CloudRunJobsClient, JobAlreadyRunningError
from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
from services.domain_stock_read_models import load_top_active_stocks_with_prices as load_domain_top_active_stocks_with_prices

CORE_D1_CLIENT = client_proxy_for_domain(D1DataDomain.CORE)
MARKET_D1_CLIENT = client_proxy_for_domain(D1DataDomain.MARKET)
LEARNING_D1_CLIENT = client_proxy_for_domain(D1DataDomain.LEARNING)
PAPER_D1_CLIENT = client_proxy_for_domain(D1DataDomain.PAPER)
from services.alpha_quality_policy import alpha_quality_policy
from services.alpha_policy_search import build_alpha_policy_candidate, kv_extreme_vol_threshold, load_alpha_outcome_rows
from services.ga_optimizer_service import (
    GAOptimizerRequest,
    mark_ga_candidate_validation_unavailable,
    run_ga_optimizer as run_ga_optimizer_service,
)
from services.kv_pusher import push_optuna_result
from services.optuna_route_policy import OptunaRoutePolicy
from services.optuna_script_contracts import get_optuna_script_contract
from services.pg_native_routing import flow_routing_dependency
from services.research_data_access import (
    ResearchDataMode,
    ResearchSnapshotNotReadyError,
    resolve_research_data_access,
)
from services.snapshot_parquet import read_snapshot_component

# 把 optuna_scripts/ 加到 sys.path 讓 import 可以 work
_SCRIPTS_DIR = Path(__file__).parent.parent / "optuna_scripts"
if str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

logger = logging.getLogger(__name__)
router = APIRouter(
    prefix="/optuna",
    tags=["optuna"],
    dependencies=[Depends(flow_routing_dependency(("research",)))],
)
OPTUNA_D1_READ_CHUNK_SIZE = 80
OPTUNA_JOB_NAME = os.environ.get("OPTUNA_JOB_NAME", "optuna-research-sweep").strip() or "optuna-research-sweep"
_optuna_jobs_client = CloudRunJobsClient(job_name=OPTUNA_JOB_NAME, require_source_alignment=True)


class OptunaReq(BaseModel):
    n_trials: int = 200
    push_kv: bool = True
    dry_run: bool = False
    cadence: str | None = None
    research_data_source: ResearchDataMode | None = None
    # Sprint 5.1: sltp-specific (ignored by other sources)
    subset_size: int = 250
    start_date: str | None = None  # defaults to end_date - 90 days
    end_date: str | None = None    # defaults to today (TW)


class AlphaFrameworkOptunaReq(BaseModel):
    n_trials: int = 200
    push_kv: bool = True
    dry_run: bool = False
    subset_size: int | None = Field(default=None, ge=100, le=5000)


class GAOptimizerReq(BaseModel):
    population_size: int = Field(default=24, ge=6, le=200)
    generations: int = Field(default=8, ge=1, le=50)
    mutation_rate: float = Field(default=0.25, ge=0.0, le=1.0)
    crossover_rate: float = Field(default=0.70, ge=0.0, le=1.0)
    elite_count: int = Field(default=4, ge=1, le=50)
    seed: int = 42
    top_k: int = Field(default=5, ge=1, le=20)
    push_kv: bool = True
    dry_run: bool = False
    validate_top_candidate: bool = True
    validation_as_of_date: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    mc_simulations: int = Field(default=1000, ge=100, le=10000)


class GAProductionShadowDailyReq(BaseModel):
    run_date: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    run_id: str = Field(min_length=8, max_length=240)


class OptunaResearchSweepReq(BaseModel):
    cadence: str = Field(default="weekly", pattern="^(weekly|monthly)$")
    n_trials: int = Field(default=200, ge=1, le=1000)
    subset_size: int = Field(default=1000, ge=50, le=5000)
    max_parallel_sources: int = Field(default=3, ge=1, le=6)
    ga_population_size: int = Field(default=24, ge=6, le=200)
    ga_generations: int = Field(default=8, ge=1, le=50)
    research_data_source: ResearchDataMode | None = "snapshot"
    run_date: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    scheduler_ticket_id: str | None = None
    scheduler_run_id: str | None = None
    push_kv: bool = True
    dry_run: bool = False


def _worker_push_target(push_response: Any) -> str:
    if not isinstance(push_response, dict) or not push_response.get("success"):
        return "not_pushed"
    target = str(push_response.get("target") or "").strip().lower()
    if target == "prod":
        return "worker_kv_production"
    if target == "sandbox" or push_response.get("sandbox_id"):
        return "worker_kv_sandbox"
    if target == "production_meta_optimizer_learning_state":
        return "worker_kv_ga_optimizer_state"
    return f"worker_kv_{target}" if target else "worker_kv_unknown"


def _worker_push_applies_to_production(push_response: Any) -> bool:
    return _worker_push_target(push_response) == "worker_kv_production"


def _worker_push_scope(push_response: Any) -> str:
    target = _worker_push_target(push_response)
    if target == "worker_kv_production":
        return "production_bound"
    if target == "worker_kv_sandbox":
        return "sandbox_challenger"
    return "research_only"


def _research_data_mode_for_request(req) -> ResearchDataMode | None:
    if getattr(req, "research_data_source", None):
        return req.research_data_source
    cadence = str(getattr(req, "cadence", "") or "").strip().lower()
    if cadence in {"weekly", "monthly"}:
        return "snapshot"
    return None


def _contract_meta(
    *,
    source: str,
    scope: str,
    sample_scope: str,
    applies_to_production: bool,
    push_target: str,
    effective_fields: list[str] | None = None,
    excluded_fields: list[str] | None = None,
    notes: list[str] | None = None,
) -> dict[str, Any]:
    script_contract = get_optuna_script_contract(source).to_dict()
    return {
        "source": source,
        "scope": scope,
        "sample_scope": sample_scope,
        "script_contract": script_contract,
        "applies_to_production": applies_to_production,
        "push_target": push_target,
        "effective_fields": effective_fields or [],
        "excluded_fields": excluded_fields or [],
        "notes": notes or [],
    }


# ─── Helpers: D1 loaders ─────────────────────────────────────────────────────


def _load_top_active_stocks_with_prices(
    min_rows: int = 200,
    top_n: int = 10,
    *,
    mode: ResearchDataMode | None = None,
) -> list[dict]:
    """For barrier search — D10 fix: use tradable universe, not just watchlist."""
    data_access = resolve_research_data_access(lane="optuna.barrier", kind="price_history", mode=mode)
    if data_access.source == "snapshot":
        if not data_access.snapshot:
            raise RuntimeError(f"price_snapshot_missing:{data_access.to_dict()}")
        return _load_top_active_stocks_with_prices_from_snapshot(
            data_access.snapshot,
            min_rows=min_rows,
            top_n=top_n,
        )
    return [
        {"symbol": row["symbol"], "rows": row["rows"]}
        for row in load_domain_top_active_stocks_with_prices(min_rows=min_rows, top_n=top_n)
    ]


def _prices_with_symbol_from_snapshot(manifest: dict[str, Any]) -> pl.DataFrame:
    prices = read_snapshot_component(manifest, "prices")
    if prices is None or prices.is_empty():
        return pl.DataFrame()

    stocks = read_snapshot_component(manifest, "stocks", required=False)
    if "symbol" not in prices.columns and stocks is not None and not stocks.is_empty():
        if {"id", "symbol"}.issubset(set(stocks.columns)) and "stock_id" in prices.columns:
            prices = prices.join(
                stocks.select([pl.col("id").alias("stock_id"), "symbol"]),
                on="stock_id",
                how="inner",
            )
    if "symbol" not in prices.columns:
        raise RuntimeError("price_snapshot_symbol_missing")
    if stocks is not None and not stocks.is_empty() and {"symbol", "delisted_date"}.issubset(set(stocks.columns)):
        active_symbols = (
            stocks
            .filter(pl.col("delisted_date").is_null())
            .get_column("symbol")
            .to_list()
        )
        prices = prices.filter(pl.col("symbol").is_in(set(active_symbols)))
    return prices.with_columns(pl.col("date").cast(pl.Utf8)).sort(["symbol", "date"])


def _load_top_active_stocks_with_prices_from_snapshot(
    manifest: dict[str, Any],
    *,
    min_rows: int,
    top_n: int,
) -> list[dict]:
    prices = _prices_with_symbol_from_snapshot(manifest)
    if prices.is_empty():
        return []
    counts = (
        prices
        .group_by("symbol")
        .len()
        .rename({"len": "cnt"})
        .filter(pl.col("cnt") >= min_rows)
        .sort("cnt", descending=True)
        .head(top_n)
    )
    out: list[dict] = []
    for symbol in counts.get_column("symbol").to_list():
        rows = (
            prices
            .filter(pl.col("symbol") == symbol)
            .select([col for col in ["date", "open", "high", "low", "close", "volume"] if col in prices.columns])
            .to_dicts()
        )
        if len(rows) >= min_rows:
            out.append({"symbol": symbol, "rows": rows})
    return out


def _chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _load_price_rows_by_stock_ids(stock_ids: list[int], limit_per_stock: int | None = None) -> dict[int, list[dict]]:
    """Load stock price rows in D1 chunks for Optuna sandbox loaders."""
    grouped: dict[int, list[dict]] = {int(stock_id): [] for stock_id in stock_ids}
    if not stock_ids:
        return grouped
    for ids in _chunks(stock_ids, OPTUNA_D1_READ_CHUNK_SIZE):
        placeholders = ",".join(["?"] * len(ids))
        limit_clause = ""
        params: list[Any] = list(ids)
        if limit_per_stock is not None:
            # SQLite window function keeps one query per chunk while preserving per-stock caps.
            limit_clause = "WHERE rn <= ?"
            params.append(int(limit_per_stock))
        rows = MARKET_D1_CLIENT.query(
            f"""
            SELECT stock_id, date, open, high, low, close, volume
            FROM (
              SELECT stock_id, date, open, high, low, close, volume,
                     ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date ASC) AS rn
              FROM stock_prices
              WHERE stock_id IN ({placeholders})
            )
            {limit_clause}
            ORDER BY stock_id, date ASC
            """,
            params,
        )
        for row in rows:
            grouped.setdefault(int(row["stock_id"]), []).append(row)
    return grouped


def _optuna_data_access_meta(
    lane: str,
    kind: str,
    *,
    mode: ResearchDataMode | None = None,
) -> dict[str, Any]:
    return resolve_research_data_access(lane=lane, kind=kind, mode=mode).to_dict()


def _observed_closes(values: list[Any]) -> list[float]:
    """Drop sessions without an observed close (NULL/NaN) instead of crashing or feeding NaN."""
    closes = [float(v) for v in values if v is not None]
    return [c for c in closes if math.isfinite(c)]


def _load_rrg_inputs_from_snapshot(
    manifest: dict[str, Any],
    *,
    twii_limit: int,
    min_twii_rows: int,
    min_stock_rows: int,
    top_stock_count: int,
    stock_price_limit: int,
) -> tuple[list[float], dict[str, list[float]]]:
    market_risk = read_snapshot_component(manifest, "market_risk", required=False)
    if market_risk is None or market_risk.is_empty() or "twii_close" not in market_risk.columns:
        raise HTTPException(400, "Snapshot missing market_risk.twii_close for RRG benchmark")
    twii_rows = market_risk.sort("date").tail(twii_limit).to_dicts()
    if len(twii_rows) < min_twii_rows:
        raise HTTPException(400, f"Insufficient TWII benchmark in snapshot: {len(twii_rows)}")
    closes = [float(r["twii_close"]) for r in twii_rows]
    benchmark_returns = [(closes[i] - closes[i - 1]) / closes[i - 1] for i in range(1, len(closes))]

    prices = _prices_with_symbol_from_snapshot(manifest)
    counts = (
        prices
        .group_by("symbol")
        .len()
        .rename({"len": "cnt"})
        .filter(pl.col("cnt") >= min_stock_rows)
        .sort("cnt", descending=True)
        .head(top_stock_count)
    )
    prices_by_stock: dict[str, list[float]] = {}
    for symbol in counts.get_column("symbol").to_list():
        closes = _observed_closes(
            prices
            .filter(pl.col("symbol") == symbol)
            .sort("date")
            .tail(stock_price_limit)
            .get_column("close")
            .cast(pl.Float64)
            .to_list()
        )
        if len(closes) >= min_stock_rows:
            prices_by_stock[symbol] = closes
    return benchmark_returns, prices_by_stock


def _load_paper_orders(limit: int = 500) -> list[dict]:
    """For sltp / signal search.
    paper_orders 沒 realized_pnl 欄位，這裡只抓 sell orders 給 sltp/signal scripts，
    它們內部會自己計算 pnl proxy。
    Phase 後續：應該 JOIN buy/sell pairs 算精確 per-trade pnl_pct。
    """
    return PAPER_D1_CLIENT.query(
        "SELECT * FROM paper_orders WHERE side='sell' ORDER BY created_at DESC LIMIT ?",
        [limit],
    )


def _load_predictions(limit: int = 2000) -> list[dict]:
    """For signal search."""
    return LEARNING_D1_CLIENT.query(
        """SELECT stock_id, generated_at, direction_accuracy as confidence,
           signal_raw, forecast_data FROM predictions
           WHERE model_name='ensemble' ORDER BY generated_at DESC LIMIT ?""",
        [limit],
    )


def _load_daily_pnl(limit: int = 200) -> list[dict]:
    """For risk_params search: paper_daily_snapshots 的 pnl_pct 序列"""
    return PAPER_D1_CLIENT.query(
        "SELECT date, pnl_pct, total_value, max_drawdown_to_date FROM paper_daily_snapshots WHERE pnl_pct IS NOT NULL ORDER BY date DESC LIMIT ?",
        [limit],
    )


def _load_twii_history(limit: int = 500) -> list[dict]:
    """For rrg/feature_window: TWII benchmark from market_risk (not stocks table)"""
    return CORE_D1_CLIENT.query(
        "SELECT date, twii_close FROM market_risk WHERE twii_close IS NOT NULL ORDER BY date ASC LIMIT ?",
        [limit],
    )


# ─── /optuna/barrier ─────────────────────────────────────────────────────────

@router.post("/barrier")
def run_barrier(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna #1: Triple Barrier (upper_mult / lower_mult / pct_caps / max_days)"""
    try:
        from optuna_barrier import run_optuna_search  # type: ignore
        import polars as pl
    except ImportError as e:
        raise HTTPException(500, f"optuna_barrier import failed: {e}")

    policy = OptunaRoutePolicy.from_env()
    data_mode = _research_data_mode_for_request(req)
    stocks_data = _load_top_active_stocks_with_prices(
        min_rows=policy.barrier_min_price_rows,
        top_n=policy.barrier_top_n,
        mode=data_mode,
    )
    if not stocks_data:
        raise HTTPException(400, f"No active stocks with >= {policy.barrier_min_price_rows} price rows")

    all_data = {}
    for s in stocks_data:
        df = pl.DataFrame(s["rows"]).with_columns(
            pl.col("date").cast(pl.Utf8),
        )
        all_data[s["symbol"]] = df

    logger.info(f"[Optuna/barrier] {len(all_data)} stocks, {req.n_trials} trials")
    result = run_optuna_search(all_data, n_trials=req.n_trials)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="barrier",
            params=best,
            meta={
                "n_trials": req.n_trials,
                "best_score": result.get("best_score"),
                "stock_count": len(all_data),
                "policy": policy.to_dict(),
                "data_access": _optuna_data_access_meta("optuna.barrier", "price_history", mode=data_mode),
            },
        )

    contract = _contract_meta(
        source="barrier",
        scope=_worker_push_scope(push_response),
        sample_scope=f"top_{policy.barrier_top_n}_active_stocks_with_>={policy.barrier_min_price_rows}_price_rows",
        applies_to_production=_worker_push_applies_to_production(push_response),
        push_target=_worker_push_target(push_response),
        effective_fields=list(best.keys()),
        notes=[
            "Barrier Optuna currently optimizes on a top-10 active-stock sample, not the full trading universe.",
            "Worker writes sandbox by default; production requires a separately confirmed promotion.",
        ],
    )

    return {
        "status": "completed",
        "source": "barrier",
        "best_params": best,
        "best_score": result.get("best_score"),
        "n_trials": req.n_trials,
        "push": push_response,
        "data_access": _optuna_data_access_meta("optuna.barrier", "price_history", mode=data_mode),
        "contract": contract,
    }


# ─── /optuna/signal ──────────────────────────────────────────────────────────

@router.post("/signal")
def run_signal(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna #2: Signal thresholds"""
    try:
        from optuna_signal import run_search  # type: ignore
        import polars as pl
    except ImportError as e:
        raise HTTPException(500, f"optuna_signal import failed: {e}")

    policy = OptunaRoutePolicy.from_env()
    orders_rows = _load_paper_orders(limit=policy.signal_order_limit)
    pred_rows = _load_predictions(limit=policy.signal_prediction_limit)
    if len(orders_rows) < policy.signal_min_orders or len(pred_rows) < policy.signal_min_predictions:
        raise HTTPException(400, f"Insufficient data: orders={len(orders_rows)}, predictions={len(pred_rows)}")

    orders = pl.DataFrame(orders_rows)
    predictions = pl.DataFrame(pred_rows)

    logger.info(f"[Optuna/signal] {len(orders)} orders, {len(predictions)} predictions, {req.n_trials} trials")
    result = run_search(predictions, orders, n_trials=req.n_trials)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="signal", params=best,
            meta={
                "n_trials": req.n_trials,
                "n_orders": len(orders),
                "n_predictions": len(predictions),
                "policy": policy.to_dict(),
            },
        )
    contract = _contract_meta(
        source="signal",
        scope=_worker_push_scope(push_response),
        sample_scope="recent_sell_orders_plus_recent_ensemble_predictions",
        applies_to_production=_worker_push_applies_to_production(push_response),
        push_target=_worker_push_target(push_response),
        effective_fields=list(best.keys()),
        notes=[
            "Signal search uses recent paper-order outcomes plus recent ensemble predictions, not a point-in-time full backtest.",
            "Worker writes sandbox by default; production requires a separately confirmed promotion.",
        ],
    )

    return {"status": "completed", "source": "signal", "best_params": best,
            "n_trials": req.n_trials, "push": push_response, "contract": contract}


# ─── /optuna/sltp ────────────────────────────────────────────────────────────

@router.post("/sltp")
def run_sltp(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna #3: SL/TP + Trailing (Sprint 5.1: via backtest_engine replay)"""
    try:
        from optuna_sltp import run_search  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_sltp import failed: {e}")

    # Sprint 5.1: 讀當前 trading:config 當 baseline (其他 section 鎖定，只搜 sltp/exit)
    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    baseline_params = cfg_result.config
    if cfg_result.contract.degraded:
        logger.warning("[Optuna/sltp] trading:config degraded: %s", cfg_result.contract.to_dict())

    logger.info(
        f"[Optuna/sltp] Sprint 5.1 run: n_trials={req.n_trials} "
        f"subset={req.subset_size} window={req.start_date}~{req.end_date}"
    )
    data_mode = _research_data_mode_for_request(req)
    from services.position_risk_owner import with_formal_position_risk
    try:
        baseline_params = with_formal_position_risk(baseline_params)
        result = run_search(
            n_trials=req.n_trials,
            subset_size=req.subset_size,
            start_date=req.start_date,
            end_date=req.end_date,
            baseline_params=baseline_params,
            data_mode=data_mode,
        )
    except RuntimeError as e:
        raise HTTPException(400, f"Optuna sltp failed: {e}")
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="sltp", params=best,
            meta={
                "n_trials": req.n_trials,
                "subset_size": result.get("subset_size"),
                "date_window": result.get("date_window"),
                "data_source": result.get("data_source"),
                "data_access": result.get("data_access"),
                "mode": result.get("mode"),
                "best_sharpe": result.get("best_sharpe"),
                "best_max_dd": result.get("best_max_dd"),
                "best_n_trades": result.get("best_n_trades"),
                "best_win_rate": result.get("best_win_rate"),
                "best_profit_factor": result.get("best_profit_factor"),
                "pareto_size": result.get("pareto_size"),
                "realism_note": result.get("realism_note"),
            },
        )

    contract = _contract_meta(
        source="sltp",
        scope=_worker_push_scope(push_response),
        sample_scope="paper_backtest_replay_subset",
        applies_to_production=_worker_push_applies_to_production(push_response),
        push_target=_worker_push_target(push_response),
        effective_fields=list(best.keys()),
        notes=[
            "SLTP search replays a subset/window, so results are sensitive to subset_size and date_window.",
            "Worker writes sandbox by default; production requires a separately confirmed promotion.",
        ],
    )

    return {
        "status": "completed", "source": "sltp", "best_params": best,
        "n_trials": req.n_trials, "push": push_response,
        "pareto_front": result.get("pareto_front", []),
        "best_sharpe": result.get("best_sharpe"),
        "best_max_dd": result.get("best_max_dd"),
        "best_n_trades": result.get("best_n_trades"),
        "pareto_size": result.get("pareto_size"),
        "subset_size": result.get("subset_size"),
        "date_window": result.get("date_window"),
        "mode": result.get("mode"),
        "data_access": result.get("data_access"),
        "realism_note": result.get("realism_note"),
        "contract": contract,
    }


# ─── /optuna/screener ────────────────────────────────────────────────────────

@router.post("/screener")
def run_screener(req: OptunaReq = Body(default=OptunaReq())):
    """Relative Mode A screener search; incumbent ranking/risk remain fixed.

    Development-only NSGA-II over portfolio NAV Sharpe/max drawdown, then one
    locked-candidate chronological holdout. This is research evidence, not a
    full production allocator replay or an automatic production promotion.
    """
    from services.screener_search_evidence import ScreenerSearchBlocked
    try:
        from optuna_screener import run_search  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_screener import failed: {e}")

    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    baseline_params = cfg_result.config
    if cfg_result.contract.degraded:
        logger.warning("[Optuna/screener] trading:config degraded: %s", cfg_result.contract.to_dict())

    logger.info(
        f"[Optuna/screener] Sprint 5.2 run: n_trials={req.n_trials} "
        f"subset={req.subset_size} window={req.start_date}~{req.end_date}"
    )
    data_mode = _research_data_mode_for_request(req)
    from services.position_risk_owner import with_formal_position_risk
    try:
        baseline_params = with_formal_position_risk(baseline_params)
        result = run_search(
            n_trials=req.n_trials,
            subset_size=req.subset_size,
            start_date=req.start_date,
            end_date=req.end_date,
            baseline_params=baseline_params,
            data_mode=data_mode,
        )
    except ScreenerSearchBlocked as e:
        raise HTTPException(400, detail={
            'code': 'screener_search_no_feasible', 'message': str(e),
            'diagnostics': e.diagnostics,
        }) from e
    except RuntimeError as e:
        raise HTTPException(400, f"Optuna screener failed: {e}")

    # Push payload: the resolved screener dict (fully expanded, ready for worker merge).
    # Intentionally NOT including ranking.* — Mode A hardcode override must not leak
    # to production KV. See memory/project_sprint_5_2_hardcode_overrides.md Override #3.
    push_payload = result.get("resolved_screener", {})
    raw_best = result.get("best_params", {})
    excluded_fields = [k for k in raw_best.keys() if k.startswith("ranking.")]

    push_response = None
    if req.push_kv and not req.dry_run and push_payload:
        push_response = push_optuna_result(
            source="screener", params=push_payload,
            meta={
                "n_trials": req.n_trials,
                "subset_size": result.get("subset_size"),
                "date_window": result.get("date_window"),
                "data_source": result.get("data_source"),
                "data_access": result.get("data_access"),
                "mode": result.get("mode"),
                "best_sharpe": result.get("best_sharpe"),
                "best_max_dd": result.get("best_max_dd"),
                "best_n_trades": result.get("best_n_trades"),
                "best_win_rate": result.get("best_win_rate"),
                "best_fill_rate": result.get("best_fill_rate"),
                "best_profit_factor": result.get("best_profit_factor"),
                "pareto_size": result.get("pareto_size"),
                "raw_suggest_params": result.get("best_params"),
                "realism_note": result.get("realism_note"),
                "best_sharpe_definition": result.get("best_sharpe_definition"),
                "selection_lock": result.get("selection_lock"),
                "holdout": result.get("holdout"),
                "diagnostics": result.get("diagnostics"),
            },
        )

    contract = _contract_meta(
        source="screener",
        scope=_worker_push_scope(push_response),
        sample_scope="paper_backtest_replay_subset",
        applies_to_production=_worker_push_applies_to_production(push_response),
        push_target=_worker_push_target(push_response),
        effective_fields=list(push_payload.keys()),
        excluded_fields=excluded_fields,
        notes=[
            "Only screener fields are searched; ranking and risk policy remain fixed.",
            "Historical holdout is audited after selection; it cannot reselect or grant prospective credit.",
        ],
    )

    return {
        "status": "completed", "source": "screener",
        "best_params": raw_best,
        "resolved_screener": push_payload,
        "n_trials": req.n_trials, "push": push_response,
        "pareto_front": result.get("pareto_front", []),
        "best_sharpe": result.get("best_sharpe"),
        "best_max_dd": result.get("best_max_dd"),
        "best_n_trades": result.get("best_n_trades"),
        "best_fill_rate": result.get("best_fill_rate"),
        "pareto_size": result.get("pareto_size"),
        "reject_summary": result.get("reject_summary"),
        "reject_details": result.get("reject_details"),
        "diagnostics": result.get("diagnostics"),
        "baseline_comparison": result.get("baseline_comparison"),
        "best_execution_fill_rate": result.get("best_execution_fill_rate"),
        "best_sharpe_definition": result.get("best_sharpe_definition"),
        "best_trade_sharpe_diagnostic": result.get("best_trade_sharpe_diagnostic"),
        "selection_lock": result.get("selection_lock"),
        "holdout": result.get("holdout"),
        "validation_is_promotion_gate": False,
        "subset_size": result.get("subset_size"),
        "date_window": result.get("date_window"),
        "mode": result.get("mode"),
        "data_access": result.get("data_access"),
        "realism_note": result.get("realism_note"),
        "contract": contract,
    }


# ─── /optuna/conformal ───────────────────────────────────────────────────────

@router.post("/conformal")
def run_conformal(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna conformal: coverage / min_cal_size / max_residuals"""
    try:
        from optuna_conformal import search_conformal_params  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_conformal import failed: {e}")

    policy = OptunaRoutePolicy.from_env()
    rows = LEARNING_D1_CLIENT.query("""
        SELECT direction_accuracy as confidence, direction_correct
        FROM predictions
        WHERE direction_correct IN (0, 1) AND direction_accuracy IS NOT NULL
        ORDER BY generated_at DESC LIMIT ?
    """, [policy.conformal_prediction_limit])
    if len(rows) < policy.conformal_min_labeled_predictions:
        raise HTTPException(400, f"Insufficient labeled predictions: {len(rows)}")

    confidences = [float(r["confidence"]) for r in rows]
    actuals = [int(r["direction_correct"]) for r in rows]

    logger.info(f"[Optuna/conformal] {len(confidences)} samples")
    result = search_conformal_params(confidences, actuals)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="conformal", params=best,
            meta={
                "n_samples": len(confidences),
                "best_ece": result.get("best_ece"),
                "policy": policy.to_dict(),
            },
        )

    return {"status": "completed", "source": "conformal", "best_params": best,
            "best_ece": result.get("best_ece"), "push": push_response}


# ─── /optuna/risk_params ─────────────────────────────────────────────────────

@router.post("/risk_params")
def run_risk_params(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna risk_params: trailing / replacement params under live owner drawdownHalt"""
    try:
        from optuna_risk_params import search_risk_params  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_risk_params import failed: {e}")

    # Fail closed before loading daily PnL: drawdownHalt is solely owned by trading:risk_config.portfolio.drawdownHalt
    # (board#688 Phase 3; retired trading:config.circuit.drawdownHalt is rejected), never defaulted or searched.
    from services import kv_client
    from services.position_risk_owner import RISK_CONFIG_KEY, resolve_drawdown_halt
    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    try:
        risk_cfg = kv_client.get_json(RISK_CONFIG_KEY, default=None, strict=True)
    except Exception as e:
        raise HTTPException(409, f"drawdown_halt_owner_unavailable:{e}")
    circuit_cfg = (cfg_result.config or {}).get("circuit")
    portfolio_cfg = risk_cfg.get("portfolio") if isinstance(risk_cfg, dict) else None
    try:
        drawdown_halt, drawdown_halt_source = resolve_drawdown_halt(circuit_cfg, portfolio_cfg)
    except ValueError as e:
        raise HTTPException(409, f"drawdown_halt_owner_unavailable:{e}")

    # Phase 1.5: 改用 paper_daily_snapshots.pnl_pct 作為 daily returns
    policy = OptunaRoutePolicy.from_env()
    rows = _load_daily_pnl(limit=policy.risk_daily_pnl_limit)
    if len(rows) < policy.risk_min_daily_snapshots:
        raise HTTPException(400, f"Insufficient daily snapshots: {len(rows)}")

    trade_returns = [float(r["pnl_pct"]) for r in rows if r.get("pnl_pct") is not None]
    if len(trade_returns) < policy.risk_min_daily_returns:
        raise HTTPException(400, f"Insufficient daily returns: {len(trade_returns)}")

    logger.info(f"[Optuna/risk_params] {len(trade_returns)} daily returns (drawdown_halt={drawdown_halt}, source={drawdown_halt_source})")
    result = search_risk_params(trade_returns, drawdown_halt=drawdown_halt)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="risk_params", params=best,
            meta={"n_returns": len(trade_returns), "policy": policy.to_dict()},
        )

    return {
        "status": "completed",
        "source": "risk_params",
        "best_params": best,
        "drawdown_halt_source": drawdown_halt_source,
        "push": push_response,
    }


@router.post("/s12_smcvwap_tw")
def run_s12_smcvwap_tw(req: OptunaReq = Body(default=OptunaReq())):
    """Research-only Taiwan-equity S12 search; Worker owns artifact promotion."""
    from optuna_s12_smcvwap_tw import search_s12_smcvwap_tw  # type: ignore

    date_pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
    end_date = req.end_date if req.end_date and date_pattern.match(req.end_date) else None
    start_date = req.start_date if req.start_date and date_pattern.match(req.start_date) else None
    where = ["sample_eligible = 1", "trade_pnl_r IS NOT NULL"]
    where.append(f"trade_date >= '{start_date}'" if start_date else "trade_date >= date('now', '-180 days')")
    if end_date:
        where.append(f"trade_date <= '{end_date}'")
    rows = LEARNING_D1_CLIENT.query(
        f"""
        SELECT symbol, trade_date, market, entry_ms, entry_price, stop_price,
               trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json
          FROM s12_replay_trade_outcomes
         WHERE {' AND '.join(where)}
         ORDER BY trade_date ASC, symbol ASC
         LIMIT 100000
        """
    )
    result = search_s12_smcvwap_tw(rows or [], n_trials=req.n_trials)
    result["contract"] = _contract_meta("s12_smcvwap_tw")
    result["push"] = None
    result["dry_run"] = req.dry_run
    return result


# ─── /optuna/rrg ─────────────────────────────────────────────────────────────

@router.post("/rrg")
def run_rrg(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna rrg: rs_window / ema_span / mom_lookback"""
    try:
        from optuna_rrg import search_rrg_params  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_rrg import failed: {e}")

    # Benchmark from market_risk.twii_close
    policy = OptunaRoutePolicy.from_env()
    data_access_decision = resolve_research_data_access(
        lane="optuna.rrg",
        kind="price_history",
        mode=_research_data_mode_for_request(req),
    )
    data_access = data_access_decision.to_dict()
    if data_access_decision.source == "snapshot" and data_access_decision.snapshot:
        benchmark_returns, prices_by_stock = _load_rrg_inputs_from_snapshot(
            data_access_decision.snapshot,
            twii_limit=policy.rrg_twii_limit,
            min_twii_rows=policy.rrg_min_twii_rows,
            min_stock_rows=policy.rrg_top_stock_min_rows,
            top_stock_count=policy.rrg_top_stock_count,
            stock_price_limit=policy.rrg_stock_price_limit,
        )
    else:
        twii_rows = _load_twii_history(limit=policy.rrg_twii_limit)
        if len(twii_rows) < policy.rrg_min_twii_rows:
            raise HTTPException(400, f"Insufficient TWII benchmark: {len(twii_rows)}")

        closes = [float(r["twii_close"]) for r in twii_rows]
        benchmark_returns = [(closes[i] - closes[i - 1]) / closes[i - 1] for i in range(1, len(closes))]

        top_stocks = load_domain_top_active_stocks_with_prices(
            min_rows=policy.rrg_top_stock_min_rows,
            top_n=policy.rrg_top_stock_count,
            limit_per_stock=policy.rrg_stock_price_limit,
        )
        observed = {
            str(stock["symbol"]): _observed_closes([row.get("close") for row in stock["rows"]])
            for stock in top_stocks
        }
        prices_by_stock = {
            symbol: closes for symbol, closes in observed.items()
            if len(closes) >= policy.rrg_top_stock_min_rows
        }

    if not prices_by_stock:
        raise HTTPException(400, "No top stocks with sufficient prices")

    logger.info(f"[Optuna/rrg] {len(prices_by_stock)} stocks, benchmark {len(benchmark_returns)} returns")
    result = search_rrg_params(prices_by_stock, benchmark_returns)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="rrg", params=best,
            meta={"n_stocks": len(prices_by_stock), "policy": policy.to_dict(), "data_access": data_access},
        )

    return {"status": "completed", "source": "rrg", "best_params": best,
            "push": push_response, "data_access": data_access}


# ─── /optuna/feature_window ──────────────────────────────────────────────────

@router.post("/alpha_framework")
def run_alpha_framework(req: AlphaFrameworkOptunaReq = Body(default=AlphaFrameworkOptunaReq())):
    """Alpha framework posterior search from verified alpha_context outcomes."""
    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    if cfg_result.contract.degraded:
        logger.warning("[Optuna/alpha_framework] trading:config degraded: %s", cfg_result.contract.to_dict())
    policy = alpha_quality_policy(cfg_result.config)
    quality_policy = policy.to_dict()
    limit = max(100, min(int(req.subset_size or policy.outcome_limit), 5000))
    rows = load_alpha_outcome_rows(limit=limit)
    result = build_alpha_policy_candidate(
        rows,
        **policy.to_builder_kwargs(),
        # Plan A: extremeVolThreshold is trading:config's (monthly E* calibration), never searched.
        extreme_vol_threshold=kv_extreme_vol_threshold(cfg_result.config),
    )
    contract = _contract_meta(
        source="alpha_framework",
        scope="sandbox_challenger",
        sample_scope=f"latest_{limit}_verified_predictions_with_alpha_context",
        applies_to_production=False,
        push_target="worker_kv_sandbox_by_default",
        effective_fields=["alphaFramework.allocation.weights", "alphaFramework.riskOverlay"],
        notes=[
            "Sample and bucket gates default to trading:config.alphaFramework.quality.",
            "Uses only predictions with alpha_context and verified outcome columns.",
            "Skips with HTTP 200 when samples are insufficient instead of inventing a policy.",
            "Worker optuna-push writes sandbox unless explicitly forced to prod with the double gate.",
        ],
    )

    if result.get("status") == "skipped":
        return {
            **result,
            "source": "alpha_framework",
            "n_trials": req.n_trials,
            "quality_policy": quality_policy,
            "push": None,
            "contract": contract,
        }

    best = result["alphaFramework"]
    push_response = None
    if req.push_kv and not req.dry_run:
        push_response = push_optuna_result(
            source="alpha_framework",
            params=best,
            meta={
                "status": "completed",
                "target": "sandbox",
                "n_trials": req.n_trials,
                "sample_count": result.get("sample_count"),
                "regime_counts": result.get("regime_counts"),
                "bucket_counts": result.get("bucket_counts"),
                "skipped_count": result.get("skipped_count"),
                "quality_policy": quality_policy,
                "risk_overlay_evidence": result.get("risk_overlay_evidence"),
                "note": "alpha framework posterior policy candidate",
            },
        )

    return {
        "status": "completed",
        "source": "alpha_framework",
        "best_params": best,
        "sample_count": result.get("sample_count"),
        "regime_counts": result.get("regime_counts"),
        "bucket_counts": result.get("bucket_counts"),
        "skipped_count": result.get("skipped_count"),
        "quality_policy": quality_policy,
        "risk_overlay_evidence": result.get("risk_overlay_evidence"),
        "n_trials": req.n_trials,
        "push": push_response,
        "contract": contract,
    }


@router.post("/ga_optimizer")
def run_ga_optimizer(req: GAOptimizerReq = Body(default=GAOptimizerReq())):
    """GA meta optimizer direct learning endpoint."""
    from services.weekly_evidence_service import taiwan_today
    # Jobs supply this context through env; direct HTTP calls need their own ID.
    run_id = os.environ.get("OPTUNA_RUN_ID", "").strip() or f"ga-optimizer:{uuid.uuid4()}"
    run_date = os.environ.get("OPTUNA_RUN_DATE", "").strip() or req.validation_as_of_date or taiwan_today()
    cadence = os.environ.get("OPTUNA_CADENCE", "").strip() or "direct"
    contract = _contract_meta(
        source="ga_optimizer",
        scope="production_meta_optimizer_learning",
        sample_scope="generated_policy_population_plus_candidate_bound_pit_replay",
        applies_to_production="learning_state_only_until_gated_promotion",
        push_target="worker_kv_ga_optimizer_state",
        effective_fields=[
            "alphaFramework.allocation.weights",
            "alphaFramework.riskOverlay",
            "alphaFramework.scoring",
        ],
        notes=[
            "GAOptimizer evolves meta policy parameters; it is not a stock prediction model.",
            "This endpoint persists production learning state directly; trading:config changes require promotion gates and Wei approval at L3/L4.",
        ],
    )
    from services.ga_backtest_fitness import prepare_ga_backtest
    try:
        search_context = prepare_ga_backtest(as_of_date=req.validation_as_of_date)
    except Exception as exc:
        logger.exception("[Optuna/ga_optimizer] training source preflight blocked")
        return {"status": "infra_blocked", "source": "ga_optimizer", "best": None,
            "history": [], "ranked": [], "push": None, "contract": contract,
            "validation": {"status": "infra_blocked", "decision": "FAIL",
                "reason": f"{type(exc).__name__}: {str(exc)[:300]}"}}
    try:
        result = run_ga_optimizer_service(
            GAOptimizerRequest(
                population_size=req.population_size,
                generations=req.generations,
                mutation_rate=req.mutation_rate,
                crossover_rate=req.crossover_rate,
                elite_count=req.elite_count,
                seed=req.seed,
                top_k=req.top_k,
                extreme_vol_threshold=kv_extreme_vol_threshold(search_context.baseline),
            ), evaluator=search_context,
        )
    except Exception as exc:
        logger.exception('[Optuna/ga_optimizer] training replay blocked')
        return {'status':'infra_blocked','source':'ga_optimizer','best':None,'history':[],
            'ranked':[],'push':None,'contract':contract,
            'source_requirements':getattr(exc, 'requirements', None),
            'validation':{'status':'infra_blocked','decision':'FAIL','reason':f'{type(exc).__name__}: {str(exc)[:300]}'}}
    result['training'] = {'split': search_context.split, 'unique_backtests': search_context.replays,
        'fitness': 'net_of_cost_training_sharpe', 'mode': 'A',
        'snapshot_id': search_context.snapshot['snapshot_id'], 'holdout_used_for_selection': False}
    if req.validate_top_candidate:
        try:
            from services.ga_candidate_validator import validate_ga_top_candidate

            result = validate_ga_top_candidate(
                result,
                as_of_date=req.validation_as_of_date,
                mc_simulations=req.mc_simulations,
                search_context=search_context,
            )
        except Exception as exc:  # noqa: BLE001
            logger.exception("[Optuna/ga_optimizer] candidate-specific validation unavailable")
            result = mark_ga_candidate_validation_unavailable(
                result,
                reason=f"{type(exc).__name__}: {str(exc)[:300]}",
                as_of_date=req.validation_as_of_date,
            )
            if getattr(exc, 'requirements', None) is not None:
                result['source_requirements'] = {**exc.requirements, 'stage':'validation',
                    'candidate_id':((result.get('best') or {}).get('candidate') or {}).get('id'),
                    'snapshot_id':search_context.snapshot['snapshot_id'],
                    'snapshot_checksum':search_context.snapshot.get('checksum')}
    best = ((result.get("best") or {}).get("candidate") or {}).get("params", {}).get("alphaFramework")
    learning_state = {
        "optimizer": "GAOptimizer",
        "status": "infra_blocked" if result.get("status")=="infra_blocked" else "learning",
        "population_size": result.get("population_size"),
        "generations": result.get("generations"),
        "history": result.get("history") or [],
        "best": result.get("best"),
        "ranked": result.get("ranked") or [],
        "best_alphaFramework": best,
        "contract": result.get("contract"),
        "validation": result.get("validation"),
    }
    push_response = None
    if req.push_kv and not req.dry_run and best:
        push_response = push_optuna_result(
            source="ga_optimizer",
            params=learning_state,
            meta={
                "status": result.get("status", "completed"),
                "target": "production_meta_optimizer_learning_state",
                "run_id": run_id,
                "run_date": run_date,
                "cadence": cadence,
                "optimizer": "GAOptimizer",
                "population_size": result.get("population_size"),
                "generations": result.get("generations"),
                "best_score": (result.get("best") or {}).get("score"),
                "gate": (result.get("best") or {}).get("gate"),
                "plateau": (result.get("best") or {}).get("plateau"),
                "validation": result.get("validation"),
                "validation_status": (result.get("validation") or {}).get("status"),
                "note": "GA production meta optimizer learning state; does not mutate trading:config without gated promotion",
            },
        )

    return {
        **result,
        "source": "ga_optimizer",
        "best_params": best,
        "learning_state": learning_state,
        "push": push_response,
        "contract": contract,
    }


def _run_optuna_sweep_source_inner(source: str, runner) -> dict[str, Any]:
    try:
        result = runner()
        if isinstance(result, dict) and result.get("status") in {"skipped", "insufficient_data"}:
            summary = f"{source}:SKIPPED_NOT_READY({str(result.get('reason') or result.get('status'))[:140]})"
            return {"source": source, "status": "skipped", "summary": summary}
        if not isinstance(result, dict) or result.get("status") in {"error", "failed", "blocked", "infra_blocked"}:
            raise RuntimeError(f"source_result_not_successful:{result}")
        return {
            "source": source,
            "status": "success",
            "summary": f"{source}:OK",
            "candidate_params": (
                result.get("resolved_screener")
                if source == "screener"
                else result.get("learning_state")
                if source == "ga_optimizer"
                else result.get("best_params")
            ) if isinstance(result, dict) else None,
            "contract": result.get("contract") if isinstance(result, dict) else None,
            "push": result.get("push") if isinstance(result, dict) else None,
            "diagnostics": result.get("diagnostics"),
            "baseline_comparison": result.get("baseline_comparison"),
        }
    except HTTPException as exc:
        if isinstance(exc.detail, dict) and exc.detail.get('code') == 'screener_search_no_feasible':
            diagnostics = exc.detail['diagnostics']
            rejects = diagnostics.get('reject_summary') or {}
            infrastructure = (
                diagnostics.get('reason') in {'baseline_not_evaluable', 'holdout_not_evaluable'}
                or any(rejects.get(k, 0) for k in ('replay_error', 'data_missing', 'invalid_metrics'))
            )
            status = 'error' if infrastructure else 'skipped'
            label = 'ERROR' if infrastructure else 'SKIPPED_NOT_READY'
            return {'source': source, 'status': status, 'diagnostics': diagnostics,
                    'summary': f'{source}:{label}(rejects={rejects}; evidence={diagnostics["evidence_id"]})'}
        detail = str(exc.detail)
        if exc.status_code == 400 and any(
            token in detail.lower()
            for token in ("insufficient", "no top stocks", "benchmark", "no feasible pareto")
        ):
            return {
                "source": source,
                "status": "skipped",
                "summary": f"{source}:SKIPPED_NOT_READY({detail[:140]})",
            }
        return {
            "source": source,
            "status": "error",
            "summary": f"{source}:HTTP{exc.status_code}({detail[:180]})",
        }
    except Exception as exc:  # noqa: BLE001
        logger.exception("[Optuna/research_sweep] %s failed", source)
        return {
            "source": source,
            "status": "error",
            "summary": f"{source}:ERROR({type(exc).__name__}: {str(exc)[:180]})",
        }


def _run_optuna_sweep_source(source: str, runner) -> dict[str, Any]:
    started = time.monotonic()
    logger.info("[Optuna/research_sweep] source=%s start", source)
    result = _run_optuna_sweep_source_inner(source, runner)
    elapsed_seconds = round(time.monotonic() - started, 3)
    result["elapsed_seconds"] = elapsed_seconds
    logger.info(
        "[Optuna/research_sweep] source=%s finish status=%s elapsed_seconds=%.3f",
        source,
        result.get("status"),
        elapsed_seconds,
    )
    return result


def _research_sweep_run_id(req: OptunaResearchSweepReq) -> str:
    return os.environ.get("CLOUD_RUN_EXECUTION") or f"optuna-{req.cadence}-{uuid.uuid4().hex[:12]}"


def _commit_ga_research_candidate(
    req: OptunaResearchSweepReq,
    results: list[dict[str, Any]],
    *,
    run_id: str,
) -> dict[str, Any]:
    ga = next((item for item in results if item.get("source") == "ga_optimizer"), None)
    if not ga or ga.get("status") != "success" or not ga.get("candidate_params"):
        return {"status": "not_available", "reason": "ga_source_not_successful"}
    validation = ga["candidate_params"].get("validation") or {}
    push = push_optuna_result(
        source="ga_optimizer",
        params=ga["candidate_params"],
        meta={
            "run_id": run_id,
            "cadence": req.cadence,
            "run_date": req.run_date,
            "source_names": [item["source"] for item in results],
            "validation_status": validation.get("status"),
            "validation_decision": validation.get("decision"),
            "note": "GA candidate committed independently; unrelated Optuna source failures cannot discard it",
        },
    )
    candidate_record = push.get("candidate_record") if isinstance(push.get("candidate_record"), dict) else {}
    candidate_evidence = (
        push.get("candidate_evidence_record")
        if isinstance(push.get("candidate_evidence_record"), dict)
        else {}
    )
    shadow_enrollment = (
        push.get("shadow_enrollment")
        if isinstance(push.get("shadow_enrollment"), dict)
        else {}
    )
    closure_checks = {
        "worker_push": push.get("success") is True,
        "kv_readback": push.get("kv_readback_ok") is True,
        "d1_candidate": bool(candidate_record.get("candidate_id")),
        "d1_candidate_evidence": bool(candidate_evidence.get("status")),
        "d1_frozen_shadow_enrollment": bool(shadow_enrollment.get("shadow_id")),
    }
    failed_closure_checks = [name for name, passed in closure_checks.items() if not passed]
    if failed_closure_checks:
        raise RuntimeError(
            "ga_candidate_materialization_incomplete:"
            + ",".join(failed_closure_checks)
        )
    return {
        "status": "staged",
        "run_id": run_id,
        "validation_status": validation.get("status"),
        "validation_decision": validation.get("decision"),
        "closure_checks": closure_checks,
        "candidate_id": candidate_record.get("candidate_id"),
        "candidate_evidence_status": candidate_evidence.get("status"),
        "shadow_id": shadow_enrollment.get("shadow_id"),
        "shadow_status": shadow_enrollment.get("status"),
        "candidate_key": push.get("candidate_key"),
        "champion_key": push.get("champion_key"),
        "push": push,
    }


def _commit_research_sweep_candidate(
    req: OptunaResearchSweepReq,
    results: list[dict[str, Any]],
    *,
    run_id: str,
    candidate_group: str | None = None,
) -> dict[str, Any]:
    source_params = {
        item["source"]: item.get("candidate_params")
        for item in results
        if item.get("source") != "ga_optimizer" and item.get("candidate_params")
    }
    source_names = [item["source"] for item in results]
    composite = push_optuna_result(
        source="research_sweep",
        params={"sources": source_params},
        meta={
            "run_id": run_id,
            "cadence": req.cadence,
            "run_date": req.run_date,
            "source_names": source_names,
            "candidate_group": candidate_group,
            "optimizer_evidence": {
                item['source']: {'diagnostics': item.get('diagnostics'),
                                 'baseline_comparison': item.get('baseline_comparison')}
                for item in results if item.get('diagnostics')
            },
            "n_trials": req.n_trials,
            "subset_size": req.subset_size,
            "note": "atomic composite Optuna candidate; production unchanged",
        },
    )
    candidate_record = (
        composite.get("candidate_record")
        if isinstance(composite.get("candidate_record"), dict)
        else {}
    )
    closure_checks = {
        "worker_push": composite.get("success") is True,
        "sandbox_readback": composite.get("materialization_complete") is True,
        "d1_candidate": bool(candidate_record.get("candidate_id")),
    }
    failed_closure_checks = [name for name, passed in closure_checks.items() if not passed]
    if failed_closure_checks:
        raise RuntimeError(
            "research_sweep_materialization_incomplete:" + ",".join(failed_closure_checks)
        )
    return {
        "status": "staged",
        "run_id": run_id,
        "closure_checks": closure_checks,
        "candidate_id": candidate_record.get("candidate_id"),
        "composite": composite,
    }


# Shared-field owners remain atomic; unrelated owners can finish independently.
OPTUNA_CANDIDATE_GROUPS = {
    "selection": ("signal", "screener", "rrg", "alpha_framework"),
    "execution_risk": ("sltp", "risk_params"),
    "label_uncertainty": ("barrier", "conformal"),
}


def _stage_research_groups(req: OptunaResearchSweepReq, results: list[dict], run_id: str) -> dict:
    indexed = {item["source"]: item for item in results}
    groups = {}
    for owner, sources in OPTUNA_CANDIDATE_GROUPS.items():
        blocked = [name for name in sources if indexed.get(name, {}).get("status") != "success"
                   or not indexed.get(name, {}).get("candidate_params")]
        if blocked:
            groups[owner] = {"status": "blocked", "reason": "source_incomplete", "sources": blocked}
            continue
        try:
            groups[owner] = _commit_research_sweep_candidate(
                req, [indexed[name] for name in sources], run_id=f"{run_id}:{owner}",
                candidate_group=owner,
            )
        except Exception as exc:
            groups[owner] = {"status": "error", "reason": str(exc)}
    complete = all(group["status"] == "staged" for group in groups.values())
    return {"status": "staged" if complete else "partial", "groups": groups, "run_id": run_id,
            "reason": None if complete else "candidate_groups_incomplete"}


def execute_research_sweep(
    req: OptunaResearchSweepReq, *, successful_results: dict[str, dict] | None = None,
) -> dict[str, Any]:
    """Controller-owned weekly/monthly Optuna sweep with per-route evidence.

    This is intentionally an internal execution function. Production triggers
    must go through /research_sweep/run so Cloud Run Job owns the long lifecycle
    and Worker only receives final callback status.
    """
    sweep_started = time.monotonic()
    common = {
        "cadence": req.cadence,
        "n_trials": req.n_trials,
        "push_kv": False,
        "dry_run": True,
        "research_data_source": req.research_data_source,
    }
    sweep_plan: list[tuple[str, Any]] = [
        ("barrier", lambda: run_barrier(OptunaReq(**common))),
        ("signal", lambda: run_signal(OptunaReq(**common))),
        ("sltp", lambda: run_sltp(OptunaReq(**common, subset_size=req.subset_size))),
        ("screener", lambda: run_screener(OptunaReq(**common, subset_size=req.subset_size))),
        ("conformal", lambda: run_conformal(OptunaReq(**common))),
        ("risk_params", lambda: run_risk_params(OptunaReq(**common))),
        ("rrg", lambda: run_rrg(OptunaReq(**common))),
        (
            "alpha_framework",
            lambda: run_alpha_framework(
                AlphaFrameworkOptunaReq(
                    n_trials=req.n_trials,
                    push_kv=False,
                    dry_run=True,
                    subset_size=req.subset_size,
                )
            ),
        ),
        (
            "ga_optimizer",
            lambda: run_ga_optimizer(
                GAOptimizerReq(
                    population_size=req.ga_population_size,
                    generations=req.ga_generations,
                    validate_top_candidate=True,
                    validation_as_of_date=req.run_date,
                    push_kv=False,
                    dry_run=True,
                )
            ),
        ),
    ]
    max_workers = min(req.max_parallel_sources, len(sweep_plan))
    ordered_results: list[dict[str, Any] | None] = [None] * len(sweep_plan)
    for idx, (source, _) in enumerate(sweep_plan):
        prior = (successful_results or {}).get(source)
        if prior and prior.get("source") == source and prior.get("status") == "success" and prior.get("candidate_params"):
            ordered_results[idx] = {**prior, "reused_in_run": True}
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=f"optuna-{req.cadence}") as executor:
        futures = {
            executor.submit(
                contextvars.copy_context().run,
                _run_optuna_sweep_source,
                source,
                runner,
            ): idx
            for idx, (source, runner) in enumerate(sweep_plan)
            if ordered_results[idx] is None
        }
        for future in as_completed(futures):
            ordered_results[futures[future]] = future.result()

    results = [item for item in ordered_results if item is not None]
    failures = [item["summary"] for item in results if item.get("status") == "error"]
    incomplete = [item["summary"] for item in results if item.get("status") == "skipped"]
    run_id = _research_sweep_run_id(req)
    ga_staging: dict[str, Any] = {
        "status": "not_requested" if not req.push_kv or req.dry_run else "blocked",
        "reason": None,
    }
    if req.push_kv and not req.dry_run:
        try:
            ga_staging = _commit_ga_research_candidate(req, results, run_id=run_id)
        except Exception as exc:  # noqa: BLE001
            logger.exception("[Optuna/research_sweep] independent GA staging failed")
            failures.append(f"ga_staging:ERROR({type(exc).__name__}: {str(exc)[:180]})")
            ga_staging = {"status": "error", "reason": str(exc), "run_id": run_id}
    staging: dict[str, Any] = {
        "status": "not_requested" if not req.push_kv or req.dry_run else "blocked",
        "reason": None,
        "run_id": run_id,
    }
    if req.push_kv and not req.dry_run:
        staging = _stage_research_groups(req, results, run_id)
        for owner, group in staging["groups"].items():
            if group["status"] == "error":
                failures.append(f"{owner}_staging:ERROR({group['reason']})")
            elif group["status"] == "blocked":
                incomplete.append(f"{owner}:candidate_not_materialized:{','.join(group['sources'])}")
    staging["ga_candidate"] = ga_staging
    total_elapsed_seconds = round(time.monotonic() - sweep_started, 3)
    return {
        "status": "error" if failures else "partial" if incomplete else "completed",
        "cadence": req.cadence,
        "max_parallel_sources": max_workers,
        "summary": ", ".join(item["summary"] for item in results),
        "results": results,
        "failures": failures,
        "incomplete": incomplete,
        "closure_status": "failed" if failures else "partial" if incomplete else "complete",
        "staging": staging,
        "ga": next((item for item in results if item["source"] == "ga_optimizer"), None),
        "ga_closure": {
            "status": "completed" if ga_staging.get("status") == "staged" else ga_staging.get("status"),
            "materialized": ga_staging.get("status") == "staged",
            "validation_status": ga_staging.get("validation_status"),
            "closure_checks": ga_staging.get("closure_checks") or {},
            "promotion_decision": ga_staging.get("validation_decision"),
            "run_id": run_id,
            "candidate_id": ga_staging.get("candidate_id"),
            "candidate_evidence_status": ga_staging.get("candidate_evidence_status"),
            "shadow_id": ga_staging.get("shadow_id"),
            "shadow_status": ga_staging.get("shadow_status"),
            "candidate_key": ga_staging.get("candidate_key"),
            "champion_key": ga_staging.get("champion_key"),
        },
        "performance": {
            "total_elapsed_seconds": total_elapsed_seconds,
            "source_elapsed_seconds": {
                item["source"]: item.get("elapsed_seconds") for item in results
            },
            "n_trials": req.n_trials,
            "search_subset_size": req.subset_size,
            "post_sweep_validation": "parameter_candidate_full_universe_replay",
        },
    }


@router.post("/research_sweep")
def run_research_sweep(req: OptunaResearchSweepReq = Body(default=OptunaResearchSweepReq())):
    """Debug-only synchronous sweep endpoint.

    Keep the route for local diagnostics, but fail closed by default so manual
    or legacy production callers cannot accidentally recreate Cloudflare 524.
    """
    if os.environ.get("OPTUNA_ALLOW_SYNC_SWEEP") != "1":
        raise HTTPException(
            status_code=409,
            detail="Synchronous Optuna research sweep is disabled; trigger /optuna/research_sweep/run so Cloud Run Job can callback final status.",
        )
    return execute_research_sweep(req)


@router.post("/research_sweep/run")
def trigger_research_sweep_job(req: OptunaResearchSweepReq = Body(default=OptunaResearchSweepReq())):
    """Trigger the long-running Optuna research sweep as a Cloud Run Job.

    Worker and Cloud Scheduler must not wait for the full research sweep
    sweep over HTTP. The Job owns the long lifecycle and callbacks Worker with
    the final weekly-optuna/monthly-optuna status.
    """
    env_overrides = {
        "OPTUNA_CADENCE": req.cadence,
        "OPTUNA_N_TRIALS": str(req.n_trials),
        "OPTUNA_SUBSET_SIZE": str(req.subset_size),
        "OPTUNA_MAX_PARALLEL_SOURCES": str(req.max_parallel_sources),
        "OPTUNA_GA_POPULATION_SIZE": str(req.ga_population_size),
        "OPTUNA_GA_GENERATIONS": str(req.ga_generations),
        "OPTUNA_RESEARCH_DATA_SOURCE": str(req.research_data_source or "snapshot"),
        "OPTUNA_PUSH_KV": "1" if req.push_kv else "0",
        "OPTUNA_DRY_RUN": "1" if req.dry_run else "0",
    }
    if req.run_date:
        env_overrides["OPTUNA_RUN_DATE"] = req.run_date
    if req.scheduler_ticket_id:
        env_overrides["OPTUNA_SCHEDULER_TICKET_ID"] = req.scheduler_ticket_id
    if req.scheduler_run_id:
        env_overrides["OPTUNA_SCHEDULER_RUN_ID"] = req.scheduler_run_id
    try:
        execution = _optuna_jobs_client.run_job(env_overrides=env_overrides)
    except JobAlreadyRunningError as e:
        raise HTTPException(
            status_code=409,
            detail={
                "message": f"{OPTUNA_JOB_NAME} already has an active execution",
                "execution_id": e.execution.execution_id,
                "execution_name": e.execution.execution_name,
                "cadence": req.cadence,
            },
        ) from e
    except Exception as e:  # noqa: BLE001
        logger.exception("[Optuna/research_sweep/run] failed to trigger Job")
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run Optuna Job trigger failed: {type(e).__name__}: {e}",
        ) from e

    return {
        "status": "triggered",
        "job": OPTUNA_JOB_NAME,
        "cadence": req.cadence,
        "execution_id": execution.execution_id,
        "execution_name": execution.execution_name,
        "remote_execution_id": execution.execution_id,
        "backend": "cloud_run_job",
        "message": (
            "optuna research Job triggered "
            f"backend=cloud_run_job remote_execution_id={execution.execution_id}; callback expected"
        ),
    }


@router.post("/ga_shadow/daily/run")
def trigger_ga_production_shadow_daily_job(req: GAProductionShadowDailyReq):
    """Dispatch the frozen GA challenger replay without blocking Worker HTTP."""
    env_overrides = {
        "OPTUNA_JOB_MODE": "ga_shadow_daily",
        "OPTUNA_CALLBACK_TASK": "ga-shadow-daily",
        "OPTUNA_RUN_DATE": req.run_date,
        "OPTUNA_RUN_ID": req.run_id,
        "OPTUNA_PUSH_KV": "0",
        "OPTUNA_DRY_RUN": "0",
    }
    try:
        execution = _optuna_jobs_client.run_job(
            env_overrides=env_overrides,
            reject_if_running=False,
        )
    except Exception as exc:  # noqa: BLE001
        logger.exception("[Optuna/ga_shadow/daily/run] failed to trigger Job")
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run GA shadow Job trigger failed: {type(exc).__name__}: {exc}",
        ) from exc
    return {
        "status": "triggered",
        "job": OPTUNA_JOB_NAME,
        "mode": "ga_shadow_daily",
        "run_date": req.run_date,
        "run_id": req.run_id,
        "execution_id": execution.execution_id,
        "execution_name": execution.execution_name,
        "remote_execution_id": execution.execution_id,
        "backend": "cloud_run_job",
        "production_effect": False,
        "message": (
            "GA prospective shadow Job triggered "
            f"remote_execution_id={execution.execution_id}; callback expected"
        ),
    }


class L2SensitivityReq(BaseModel):
    """L2 sensitivity search request (#28 P7)."""
    n_trials: int = 50
    start_date: str | None = None   # default: end_date - 90 days
    end_date: str | None = None     # default: today (TW)
    push_kv: bool = True
    dry_run: bool = False
    dd_penalty: float | None = None
    sampler: str = "tpe"            # scalar objective contract: TPE only
    walk_forward_evidence: dict[str, Any] | None = Field(
        default=None,
        description="Promotion-grade walk-forward evidence. KV push requires this to pass.",
    )
    require_walk_forward_evidence: bool = True


@router.post("/l2_sensitivity")
def run_l2_sensitivity(req: L2SensitivityReq = Body(default=L2SensitivityReq())):
    """9-dim L2/circuit Optuna search against Mode B replay (bandit deferred; SLTP-add,
    medium scale, sellConfThreshold, the buy-confidence dims, and bullAlignmentThreshold retired).

    Search space source-of-truth:
      trading:config.optuna_l2.search_space.dims (KV-driven, D4 citation)

    Falls back to DEFAULT_SEARCH_SPACE when the KV key is missing (a KV space with
    only retired dims is refused with 422), so smoke-test
    bootstrapping doesn't block on Wei seeding KV first.

    Results push (source='l2_sensitivity') writes nested params into
    trading:config.circuit + trading:config.L2_formula on the Worker.
    """
    try:
        from optuna_l2_sensitivity import (  # type: ignore
            run_l2_sensitivity_search, DEFAULT_SEARCH_SPACE, UNSEARCHED_PATHS, _l2_push_allowed, _l2_push_blockers,
        )
    except ImportError as e:
        raise HTTPException(500, f"optuna_l2_sensitivity import failed: {e}")

    # ── Load search space + baseline from KV ────────────────────────────────
    from services import kv_client
    from datetime import datetime, timezone, timedelta
    TW = timezone(timedelta(hours=8))

    from services.trading_config_loader import load_merged_trading_config_with_contract
    cfg_result = load_merged_trading_config_with_contract()
    baseline_config = cfg_result.config
    if cfg_result.contract.degraded:
        logger.warning("[Optuna/l2_sensitivity] trading:config degraded: %s", cfg_result.contract.to_dict())
    kv_space = (baseline_config.get("optuna_l2") or {}).get("search_space")
    kv_dims = (kv_space or {}).get("dims") if isinstance(kv_space, dict) else None
    # Retired and risk-owned paths are excluded from Optuna search. A KV space left with none to search
    # fails closed: silently searching the defaults would widen what the KV owner chose.
    search_space = [dim for dim in kv_dims or [] if dim.get("path") not in UNSEARCHED_PATHS]
    if kv_dims and not search_space:
        raise HTTPException(422, "l2_search_space_all_retired")
    used_source = "KV" if search_space else "DEFAULT_SEARCH_SPACE"
    if not search_space:
        search_space = DEFAULT_SEARCH_SPACE

    # ── Resolve date range ──────────────────────────────────────────────────
    # The replay reads research corporate history, so the default window ends
    # at the latest ga_research_dataset snapshot, never at a calendar day.
    # The owner cap fails closed before any data lookup.
    from services.position_risk_owner import with_formal_position_risk
    baseline_config = with_formal_position_risk(baseline_config)
    from services.research_data_access import resolve_research_end_date
    try:
        end_date = resolve_research_end_date(kind="ga_research_dataset",
            as_of_date=datetime.now(TW).strftime("%Y-%m-%d"), explicit_end_date=req.end_date)
    except ResearchSnapshotNotReadyError as e:
        raise HTTPException(409, f"l2_corporate_history_snapshot_not_ready: {e}")
    start_date = req.start_date or (
        datetime.fromisoformat(end_date) - timedelta(days=90)
    ).strftime("%Y-%m-%d")

    logger.info(
        f"[Optuna/l2_sensitivity] n_trials={req.n_trials} "
        f"range={start_date}~{end_date} "
        f"dims={len(search_space)} "
        f"source={used_source} sampler={req.sampler}"
    )

    # ── Run search ──────────────────────────────────────────────────────────
    result = run_l2_sensitivity_search(
        search_space=search_space,
        start_date=start_date,
        end_date=end_date,
        baseline_config=baseline_config,
        n_trials=req.n_trials,
        dd_penalty=req.dd_penalty,
        sampler_name=req.sampler,
    )
    pbo_persist_response = None
    if not req.dry_run and result.get("pbo_audit"):
        from services.pbo_audit_store import persist_pbo_audit

        audit_to_persist = {
            **(result.get("pbo_audit") or {}),
            "date_range": [start_date, end_date],
            "best_value": result.get("best_value"),
            "search_space_source": used_source,
        }
        pbo_persist_response = persist_pbo_audit(
            run_date=datetime.now(TW).strftime("%Y-%m-%d"),
            source="optuna_l2",
            audit=audit_to_persist,
        )

    # ── KV push (nested form matches trading:config shape) ──────────────────
    push_response = None
    push_skipped_reason = None
    push_blockers = _l2_push_blockers(
        push_kv=req.push_kv,
        dry_run=req.dry_run,
        best_params_nested=result.get("best_params_nested"),
        pbo_audit=result.get("pbo_audit"),
        walk_forward_evidence=req.walk_forward_evidence,
        require_walk_forward=req.require_walk_forward_evidence,
    )
    if _l2_push_allowed(
        push_kv=req.push_kv,
        dry_run=req.dry_run,
        best_params_nested=result.get("best_params_nested"),
        pbo_audit=result.get("pbo_audit"),
        walk_forward_evidence=req.walk_forward_evidence,
        require_walk_forward=req.require_walk_forward_evidence,
    ):
        push_response = push_optuna_result(
            source="l2_sensitivity",
            params=result["best_params_nested"],
            meta={
                "n_trials": req.n_trials,
                "best_value": result.get("best_value"),
                "pbo_candidate_count": len(result.get("strategy_returns_by_partition") or {}),
                "pbo_audit": result.get("pbo_audit"),
                "walk_forward_evidence": req.walk_forward_evidence,
                "start_date": start_date,
                "end_date": end_date,
                "sampler": req.sampler,
                "dd_penalty": (result.get("policy") or {}).get("dd_penalty"),
                "search_space_source": used_source,
                "optimizer_evidence": result.get("optimizer_evidence"),
                "data_access": result.get("data_access"),
            },
        )
    elif req.push_kv and not req.dry_run:
        push_skipped_reason = ",".join(push_blockers) if push_blockers else "push_gate_not_passed"
    walk_forward_evidence_passed = (
        not req.require_walk_forward_evidence
        or (
            bool(req.walk_forward_evidence)
            and "walk_forward_evidence_not_passed" not in push_blockers
        )
    )

    return {
        "status": "completed",
        "source": "l2_sensitivity",
        "best_value": result.get("best_value"),
        "best_params": result.get("best_params"),
        "n_trials": result.get("n_trials"),
        "pbo_candidate_count": len(result.get("strategy_returns_by_partition") or {}),
        "pbo_audit": result.get("pbo_audit"),
        "optimizer_evidence": result.get("optimizer_evidence"),
        "data_access": result.get("data_access"),
        "policy": result.get("policy"),
        "strategy_returns_by_partition": result.get("strategy_returns_by_partition"),
        "search_space_source": used_source,
        "date_range": [start_date, end_date],
        "pbo_persist": pbo_persist_response,
        "push": push_response,
        "push_skipped_reason": push_skipped_reason,
        "push_blockers": push_blockers,
        "walk_forward_evidence_status": "passed" if walk_forward_evidence_passed else "missing_or_failed",
    }


@router.post("/feature_window")
def run_feature_window(req: OptunaReq = Body(default=OptunaReq())):
    """Optuna feature_window: vol/ma/return windows"""
    try:
        from optuna_feature_window import search_feature_windows  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_feature_window import failed: {e}")

    # TWII as benchmark for feature window search
    policy = OptunaRoutePolicy.from_env()
    twii_rows = _load_twii_history(limit=policy.feature_window_twii_limit)
    if len(twii_rows) < policy.feature_window_min_twii_rows:
        raise HTTPException(400, f"Insufficient TWII data: {len(twii_rows)}")

    closes = [float(r["twii_close"]) for r in twii_rows]
    # market_risk 沒 volume，用 close 數列充當（feature_window 主要看 closes）
    volumes = [1.0] * len(closes)

    logger.info(f"[Optuna/feature_window] {len(closes)} bars (TWII)")
    result = search_feature_windows(closes, volumes)
    best = result.get("best_params", {})

    push_response = None
    if req.push_kv and not req.dry_run and best:
        # source='feature_window' 在 Worker 是 501 deferred，這次只回 push response
        push_response = push_optuna_result(
            source="feature_window", params=best,
            meta={"n_bars": len(closes), "policy": policy.to_dict()},
        )

    return {"status": "completed", "source": "feature_window", "best_params": best,
            "push": push_response}


# ─── /optuna/per_regime (#28b T2.1, 2026-04-21) ──────────────────────────────

class PerRegimeReq(BaseModel):
    """Per-regime robust Optuna request (#28b T2.1)."""
    target: str = Field(default="sltp", pattern="^(sltp)$",
                        description="Target param family. Only 'sltp' supported initially.")
    n_trials: int = Field(default=50, ge=5, le=500)
    subset_size: int = Field(default=400, ge=50, le=2000)
    window_days: int = Field(default=365, ge=90, le=730)
    cadence: str | None = None
    research_data_source: ResearchDataMode | None = None
    push_kv: bool = Field(default=False,
                          description="If true, push winning params to KV via "
                                      "writeSandbox (secure-by-default through T3.3).")
    dry_run: bool = Field(default=True,
                          description="Default true — set false to actually push "
                                      "via push_optuna_result (which now routes to "
                                      "sandbox unless ?prod=1 header).")
    trigger_source: str | None = Field(default=None, max_length=80)
    trigger_id: str | None = Field(default=None, max_length=240)
    run_date: str | None = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")


@router.post("/per_regime/run")
def trigger_per_regime_job(req: PerRegimeReq = Body(default=PerRegimeReq())):
    """Trigger targeted per-regime research in the Optuna Cloud Run Job."""
    env_overrides = {
        "OPTUNA_JOB_MODE": "per_regime",
        "OPTUNA_PER_REGIME_TARGET": req.target,
        "OPTUNA_N_TRIALS": str(req.n_trials),
        "OPTUNA_SUBSET_SIZE": str(req.subset_size),
        "OPTUNA_WINDOW_DAYS": str(req.window_days),
        "OPTUNA_CADENCE": str(req.cadence or "queue"),
        "OPTUNA_RESEARCH_DATA_SOURCE": str(req.research_data_source or "snapshot"),
        "OPTUNA_PUSH_KV": "1" if req.push_kv else "0",
        "OPTUNA_DRY_RUN": "1" if req.dry_run else "0",
    }
    if req.trigger_source:
        env_overrides["OPTUNA_TRIGGER_SOURCE"] = req.trigger_source
    if req.trigger_id:
        env_overrides["OPTUNA_QUEUE_ENTRY_ID"] = req.trigger_id
    run_date = req.run_date
    if not run_date and req.trigger_id:
        match = re.search(r"(\d{4}-\d{2}-\d{2})$", req.trigger_id)
        run_date = match.group(1) if match else None
    if run_date:
        env_overrides["OPTUNA_RUN_DATE"] = run_date

    try:
        execution = _optuna_jobs_client.run_job(env_overrides=env_overrides)
    except JobAlreadyRunningError as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "message": f"{OPTUNA_JOB_NAME} already has an active execution",
                "execution_id": exc.execution.execution_id,
                "execution_name": exc.execution.execution_name,
                "trigger_id": req.trigger_id,
            },
        ) from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("[Optuna/per_regime/run] failed to trigger Job")
        raise HTTPException(
            status_code=502,
            detail=f"Cloud Run Optuna Job trigger failed: {type(exc).__name__}: {exc}",
        ) from exc

    return {
        "status": "triggered",
        "job": OPTUNA_JOB_NAME,
        "task": "optuna-per-regime",
        "execution_id": execution.execution_id,
        "execution_name": execution.execution_name,
        "remote_execution_id": execution.execution_id,
        "backend": "cloud_run_job",
        "trigger_source": req.trigger_source,
        "trigger_id": req.trigger_id,
        "run_date": run_date,
        "message": (
            "optuna per-regime Job triggered "
            f"backend=cloud_run_job remote_execution_id={execution.execution_id}; callback expected"
        ),
    }


@router.post("/per_regime")
def run_per_regime(req: PerRegimeReq = Body(default=PerRegimeReq())):
    """Per-regime robust Optuna search — maximizes min(sharpe across 4 regimes)
    to avoid regime-specialized overfits. See optuna_per_regime_robust.py
    docstring for full design rationale.

    Writes winning params to sandbox (via push_optuna_result default path) —
    Wei then promotes to challenger slot via POST /api/admin/config/challenger
    and the T3.5 weekly_eval cron compares vs champion before promote.

    Expensive: runs replay_period 50×200 = ~10000 times on 400-stock subset
    × 365-day window. Typical wall-clock 8-15 min on ml-controller Cloud Run.
    """
    try:
        # optuna_scripts/ must be on PYTHONPATH — already set for sibling scripts
        import sys as _sys, os as _os
        _p = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))), "optuna_scripts")
        if _p not in _sys.path:
            _sys.path.insert(0, _p)
        from optuna_per_regime_robust import run_search  # type: ignore
    except ImportError as e:
        raise HTTPException(500, f"optuna_per_regime_robust import failed: {e}")

    logger.info(
        f"[Optuna/per_regime] target={req.target} n_trials={req.n_trials} "
        f"subset={req.subset_size} window={req.window_days}d "
        f"push_kv={req.push_kv} dry_run={req.dry_run}"
    )

    try:
        result = run_search(
            target=req.target,
            n_trials=req.n_trials,
            subset_size=req.subset_size,
            window_days=req.window_days,
            data_mode=_research_data_mode_for_request(req),
            push_kv=req.push_kv and not req.dry_run,
            as_of_date=req.run_date,
        )
    except ResearchSnapshotNotReadyError as e:
        return {
            "status": "skipped",
            "source": "per_regime_robust",
            "reason": str(e),
            "run_date": req.run_date,
            "retryable": True,
        }
    except RuntimeError as e:
        # e.g. "No feasible trials — regime split too sparse"
        raise HTTPException(400, str(e))
    except Exception as e:
        logger.exception("[Optuna/per_regime] unexpected failure")
        raise HTTPException(500, f"per_regime search failed: {type(e).__name__}: {e}")

    contract = _contract_meta(
        source="per_regime_robust",
        scope=_worker_push_scope(result.get("push")),
        sample_scope=f"subset_{req.subset_size}_window_{req.window_days}d_regime_robust_replay",
        applies_to_production=_worker_push_applies_to_production(result.get("push")),
        push_target=_worker_push_target(result.get("push")),
        effective_fields=list((result.get("best_params") or {}).keys()),
        notes=[
            "Per-regime Optuna is intended for sandbox/challenger promotion, not direct production overwrite.",
            "Even when pushed, it should flow through challenger evaluation before champion promotion.",
        ],
    )

    return {
        "status": "completed",
        "source": "per_regime_robust",
        "dry_run": req.dry_run,
        "contract": contract,
        **result,
    }


# ── Card #954 (P1 learning Batch 6): PG-native SQL constants & builders (additive; D1 unchanged) ──

_OPTUNA_PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"
_OPTUNA_PG_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_OPTUNA_PAPER_ORDERS_COLUMNS = (
    "id, account_id, symbol, name, side, shares, price, commission, tax, "
    "total_cost, source, signal, confidence, note, created_at"
)


def build_optuna_price_rows_pg_sql(stock_count: int, *, limit_per_stock: bool = False) -> str:
    if not isinstance(stock_count, int) or stock_count < 1:
        raise ValueError(f"optuna_invalid_stock_count:{stock_count}")
    placeholders = ",".join(f"${i}" for i in range(1, stock_count + 1))
    limit_clause = f"WHERE rn <= ${stock_count + 1}" if limit_per_stock else ""
    return f"""
SELECT stock_id, date, open, high, low, close, volume
  FROM (
    SELECT stock_id, date, open, high, low, close, volume,
           ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date ASC) AS rn
      FROM market.stock_prices
     WHERE stock_id IN ({placeholders})
  ) AS ranked
 {limit_clause}
 ORDER BY stock_id ASC, date ASC
""".strip()


OPTUNA_PAPER_ORDERS_PG_SQL = f"""
SELECT {_OPTUNA_PAPER_ORDERS_COLUMNS}
  FROM paper.paper_orders
 WHERE side = 'sell'
 ORDER BY created_at DESC, account_id ASC, id ASC
 LIMIT $1
""".strip()

OPTUNA_PREDICTIONS_PG_SQL = """
SELECT stock_id, generated_at, direction_accuracy AS confidence,
       signal_raw, forecast_data
  FROM learning.predictions
 WHERE model_name = 'ensemble'
 ORDER BY generated_at DESC, verified_at ASC NULLS FIRST, prediction_date ASC NULLS FIRST, id ASC
 LIMIT $1
""".strip()

OPTUNA_DAILY_PNL_PG_SQL = """
SELECT date, pnl_pct, total_value, max_drawdown_to_date
  FROM paper.paper_daily_snapshots
 WHERE pnl_pct IS NOT NULL
 ORDER BY date DESC, id ASC
 LIMIT $1
""".strip()

OPTUNA_TWII_HISTORY_PG_SQL = """
SELECT date, twii_close
  FROM core.market_risk
 WHERE twii_close IS NOT NULL
 ORDER BY date ASC
 LIMIT $1
""".strip()

OPTUNA_CONFORMAL_PREDICTIONS_PG_SQL = """
SELECT direction_accuracy AS confidence, direction_correct
  FROM learning.predictions
 WHERE direction_correct IN (0, 1)
   AND direction_accuracy IS NOT NULL
 ORDER BY generated_at DESC, direction_correct DESC, verified_at DESC NULLS LAST,
          verification_label_known_date DESC NULLS LAST, id DESC
 LIMIT $1
""".strip()


def build_optuna_s12_smcvwap_tw_pg_sql(
    *,
    start_date: str | None = None,
    end_date: str | None = None,
) -> str:
    where = ["sample_eligible = 1", "trade_pnl_r IS NOT NULL"]
    if start_date is not None:
        if not _OPTUNA_PG_DATE_RE.fullmatch(start_date):
            raise ValueError(f"optuna_invalid_start_date:{start_date}")
        where.append(f"trade_date >= '{start_date}'")
    else:
        where.append(
            f"trade_date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime({_OPTUNA_PG_NOW_UTC_EXPR}, '-180 days'))"
        )
    if end_date is not None:
        if not _OPTUNA_PG_DATE_RE.fullmatch(end_date):
            raise ValueError(f"optuna_invalid_end_date:{end_date}")
        where.append(f"trade_date <= '{end_date}'")
    return f"""
SELECT symbol, trade_date, market, entry_ms, entry_price, stop_price,
       trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json
  FROM learning.s12_replay_trade_outcomes
 WHERE {' AND '.join(where)}
 ORDER BY trade_date ASC, symbol ASC, id DESC
 LIMIT 100000
""".strip()
