"""
FastAPI ML service entrypoint.

Current ensemble groups:
  - Tree alpha models: LightGBM / XGBoost / ExtraTrees
  - Tabular neural / graph targets: TabM / GNN
  - Time-series alpha models: DLinear / PatchTST / iTransformer
  - L2 feature sidecar: TimesFM
  - State-space overlays: KalmanFilter / MarkovSwitching
"""
import asyncio
import hmac
import os
import numpy as np
import polars as pl
from concurrent.futures import ThreadPoolExecutor, as_completed
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

from .features import (
    build_feature_matrix, get_features,
    get_lgbm_features,  # #6 feature input diversity
)
from .models import (
    run_kalman_filter, run_dlinear, run_markov_switching,
    run_xgboost, run_extra_trees, run_lightgbm,
    run_garch_volatility,
)
from .linucb_bandit import linucb_select, load_bandit, build_context, compute_dynamic_alpha
from .arf_aggregator import (
    build_arf_features, load_arf, save_arf, apply_arf_correction, ARF_STATE_DIR,
    get_dynamic_min_obs,
)
from .universal_training import (
    UniversalPrepRequest as CentralUniversalPrepRequest,
    UniversalTrainRequest as CentralUniversalTrainRequest,
)
from .schemas import NightSessionData, PredictRequest

app = FastAPI(title="StockVision ML Service", version="2.0.0")


def _cors_origins() -> list[str]:
    raw = os.environ.get("CORS_ALLOW_ORIGINS", "").strip()
    if raw:
        return [origin.strip() for origin in raw.split(",") if origin.strip()]

    worker_url = os.environ.get("STOCKVISION_WORKER_URL", "").strip().rstrip("/")
    defaults = [
        worker_url,
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:8787",
        "http://127.0.0.1:8787",
    ]
    return list(dict.fromkeys(origin for origin in defaults if origin))

app.add_middleware(
    CORSMiddleware,
    # #21 CORS config for requests coming from StockVision Worker / frontend.
    allow_origins=_cors_origins(),
    allow_methods=["*"],
    allow_headers=["*"],
)

# Service token shared by Worker, ml-controller, and other internal callers.
# Fail closed: a missing ML_SERVICE_SECRET rejects every route except /health.
SERVICE_TOKEN_ENV = "ML_SERVICE_SECRET"
SERVICE_TOKEN_HEADER = "X-Service-Token"
PUBLIC_PATHS = frozenset({"/health"})


def _unauthenticated_local_dev_allowed() -> bool:
    """Explicit local-dev opt-out; never honoured inside Modal or production."""
    if os.environ.get("ML_SERVICE_ALLOW_UNAUTHENTICATED", "").strip() != "1":
        return False
    if os.environ.get("ENVIRONMENT", "").strip().lower() == "production":
        return False
    return not (os.environ.get("MODAL_TASK_ID") or os.environ.get("MODAL_IS_REMOTE"))


def check_service_token(presented: str | None) -> None:
    expected = os.environ.get(SERVICE_TOKEN_ENV, "").strip()
    if not expected:
        if _unauthenticated_local_dev_allowed():
            return
        raise HTTPException(status_code=503, detail=f"{SERVICE_TOKEN_ENV} not configured")
    token = (presented or "").strip()
    if not token or not hmac.compare_digest(token.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid service token")


async def verify_service_token(request: Request) -> None:
    """Verify `X-Service-Token` against `ML_SERVICE_SECRET` (constant-time, fail-closed)."""
    check_service_token(request.headers.get(SERVICE_TOKEN_HEADER))


@app.middleware("http")
async def require_service_token(request: Request, call_next):
    """Every path but /health (including /docs and /openapi.json) needs the service token."""
    if request.method != "OPTIONS" and request.url.path not in PUBLIC_PATHS:
        try:
            check_service_token(request.headers.get(SERVICE_TOKEN_HEADER))
        except HTTPException as exc:
            return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
    return await call_next(request)


@app.get("/health")
def health():
    return {"status": "ok", "service": "stockvision-ml", "version": "2.0.0"}


@app.get("/warmup")
async def warmup(request: Request):
    """
    Preload heavy ML imports to reduce cold-start latency.

    Worker or Queue can hit this endpoint before `/predict` to avoid cold-import timeouts.
    """
    await verify_service_token(request)
    import time
    t0 = time.time()
    # Build a tiny synthetic series to touch model imports without real market data.
    dummy_prices = np.random.randn(100).cumsum() + 100
    dummy_prices = np.maximum(dummy_prices, 1.0)
    # KalmanFilter is lightweight enough for warmup and exercises key dependencies.
    try:
        from .models import run_kalman_filter
        run_kalman_filter(dummy_prices, horizon=5, stock_id=0)
    except Exception as e:
        print(f"[Warmup] KalmanFilter skipped: {e}")
    elapsed = round(time.time() - t0, 3)
    print(f"[Warmup] done in {elapsed}s")
    return {"status": "warm", "elapsed_s": elapsed}


@app.post("/breeze2/research-context")
async def breeze2_research_context_endpoint(request: Request):
    await verify_service_token(request)
    payload = await request.json()
    from .breeze2_context import build_breeze2_research_context

    return build_breeze2_research_context({
        **payload,
        "allowed_use": "research_context_only",
        "mutation_allowed": False,
    })


@app.post("/breeze2/reason-generation")
async def breeze2_reason_generation_endpoint(request: Request):
    await verify_service_token(request)
    payload = await request.json()
    from .breeze2_reason_generation import Breeze2ModelNotAllowed, generate_breeze2_reason_generation

    try:
        return generate_breeze2_reason_generation({
            **payload,
            "allowed_use": "reason_shadow_only",
            "mutation_allowed": False,
            "real_trading_allowed": False,
        })
    except Breeze2ModelNotAllowed as exc:
        # The message echoes the caller's model_id; keep it in the server log, return a fixed code.
        print(f"[Breeze2] rejected: {exc}")
        raise HTTPException(status_code=400, detail="breeze2_model_id_not_allowed")


class FactorAuditRequest(BaseModel):
    prices: list[dict]
    indicators: list[dict] = []
    chips: list[dict] = []
    sentiment_scores: list[dict] = []
    market_env: dict | None = None


class NeuralMetaBanditRequest(BaseModel):
    policy_id: str = Field(..., pattern="^(NeuralUCB|NeuralTS|NeuCB)$")
    contexts: list[list[float]]
    arms: list[int]
    rewards: list[float]
    arm_names: list[str]
    business_date: str
    symbols: list[str]
    baseline_actions: list[str]
    decision_contexts: list[list[float]] | None = None
    decision_symbols: list[str] | None = None
    decision_baseline_actions: list[str] | None = None
    epochs: int = Field(default=120, ge=1, le=2000)
    hidden_dim: int = Field(default=32, ge=4, le=256)
    learning_rate: float = Field(default=0.01, gt=0, le=1)
    seed: int = Field(default=42, ge=0)


class AdaptiveMetaPolicyReplayRequest(BaseModel):
    rows: list[dict]
    min_ic_samples: int = Field(default=5, ge=1, le=200)
    min_windows: int = Field(default=8, ge=1, le=260)
    neural_epochs: int = Field(default=80, ge=1, le=1000)
    seed: int = Field(default=42, ge=0)


class LinUcbMultiplierReplayRequest(BaseModel):
    rows: list[dict]
    candidates: list[dict] | None = None
    search_space: dict[str, list[float]] | None = None
    min_decisions: int = Field(default=30, ge=1, le=10000)
    max_grid_evals: int = Field(default=96, ge=1, le=500)
    recent_loss_window: int = Field(default=5, ge=1, le=60)
    seed: int = Field(default=42, ge=0)


@app.post("/factor-ic-audit")
async def factor_ic_audit(req: FactorAuditRequest, request: Request):
    """
    Weekly IC audit over feature columns using Spearman IC.

    Used by Worker weekly cron to evaluate feature stability and effectiveness.
    """
    await verify_service_token(request)
    from .features import build_feature_matrix, get_features, FEATURE_COLS
    from .feature_selection import ic_icir_check

    df = build_feature_matrix(req.prices, req.indicators, req.chips,
                              req.sentiment_scores, req.market_env)
    X, y, feature_names = get_features(df, target_col="target_dir")

    if len(X) < 60:
        return {"error": "樣本少於 60 筆資料", "features": []}

    # IC/ICIR per-feature (pure NumPy, no Pandas)
    # For per-stock IC audit, dates are implicit (sequential rows = sequential days)
    dates_seq = np.arange(len(X)).astype(str)  # sequential pseudo-dates
    ic_results_dict = ic_icir_check(X, y, dates_seq, feature_names, min_ic=0.0, min_icir=0.0)

    results = [
        {"feature": name, "ic": v["ic"], "icir": v["icir"],
         "effective": v["stable"], "n_dates": v["n_dates"]}
        for name, v in ic_results_dict.items()
    ]

    weak = [r["feature"] for r in results if not r["effective"]]
    strong = [r["feature"] for r in results if r["effective"]]

    print(f"[IC Audit] {len(strong)} effective / {len(weak)} weak out of {len(results)} features")
    return {
        "total": len(results),
        "effective_count": len(strong),
        "weak_count": len(weak),
        "weak_features": weak,
        "details": results,
    }


@app.post("/feature-drift")
async def feature_drift(req: PredictRequest, request: Request):
    """Compare the older 80% and latest 20% feature distributions."""
    await verify_service_token(request)
    from .factor_monitor import detect_feature_drift
    from .features import FEATURE_COLS

    chips_input = req.chips if req.market.upper() not in ("US", "NYSE", "NASDAQ") else []
    df = build_feature_matrix(req.prices, req.indicators, chips_input, req.sentiment_scores, req.market_env)
    if df.height < 30:
        return {"error": "insufficient data for drift detection", "sample_count": df.height}

    split_idx = int(df.height * 0.8)
    df_train = df.slice(0, split_idx)
    df_recent = df.slice(split_idx)
    drift_results = detect_feature_drift(df_train, df_recent, FEATURE_COLS)
    drifted_count = sum(1 for row in drift_results if row["drifted"])

    return {
        "stock_id": req.stock_id,
        "symbol": req.symbol,
        "drift_results": drift_results,
        "drifted_count": drifted_count,
        "total_features": len(drift_results),
        "needs_retrain": drifted_count > len(drift_results) * 0.3,
    }

@app.post("/meta-learning/neural-shadow/train")
async def neural_meta_shadow_train_endpoint(req: NeuralMetaBanditRequest, request: Request):
    """Train NeuralUCB/NeuralTS/NeuCB research challenger and return evidence only."""
    await verify_service_token(request)
    from .neural_meta_bandit import (
        NeuralMetaBanditConfig,
        build_shadow_decisions,
        train_neural_meta_bandit,
    )

    contexts = np.asarray(req.contexts, dtype="float32")
    arms = np.asarray(req.arms, dtype=np.int64)
    rewards = np.asarray(req.rewards, dtype="float32")
    mode = "ts" if req.policy_id == "NeuralTS" else "neucb" if req.policy_id == "NeuCB" else "ucb"
    policy = train_neural_meta_bandit(
        contexts,
        arms,
        rewards,
        arm_names=req.arm_names,
        config=NeuralMetaBanditConfig(
            policy_id=req.policy_id,  # type: ignore[arg-type]
            epochs=req.epochs,
            hidden_dim=req.hidden_dim,
            learning_rate=req.learning_rate,
            seed=req.seed,
        ),
    )
    decision_symbols = req.decision_symbols if req.decision_symbols is not None else req.symbols
    decision_baseline_actions = (
        req.decision_baseline_actions
        if req.decision_baseline_actions is not None
        else req.baseline_actions
    )
    decision_contexts = np.asarray(
        req.decision_contexts
        if req.decision_contexts is not None
        else contexts[:len(decision_symbols)],
        dtype="float32",
    )
    decisions = build_shadow_decisions(
        policy,
        business_date=req.business_date,
        symbols=decision_symbols,
        contexts=decision_contexts,
        baseline_actions=decision_baseline_actions,
        mode=mode,
    )
    return {
        "success": True,
        "mode": "shadow_evidence_only",
        "policy_id": req.policy_id,
        "training_report": policy.training_report.__dict__,
        "shadow_decisions": decisions,
        "production_effect": "none",
    }


@app.post("/meta-learning/adaptive-policy-replay")
async def adaptive_meta_policy_replay_endpoint(req: AdaptiveMetaPolicyReplayRequest, request: Request):
    """Run read-only Mode B-style replay for LinUCB/NeuralUCB/NeuralTS/NeuCB."""
    await verify_service_token(request)
    from .adaptive_meta_policy_replay import ReplayConfig, run_adaptive_meta_policy_replay

    report = run_adaptive_meta_policy_replay(
        req.rows,
        config=ReplayConfig(
            min_ic_samples=req.min_ic_samples,
            min_windows=req.min_windows,
            neural_epochs=req.neural_epochs,
            seed=req.seed,
        ),
    )
    return {
        **report,
        "production_effect": False,
        "mutation_allowed": False,
        "real_trading_allowed": False,
    }


@app.post("/meta-learning/linucb-multiplier-replay")
async def linucb_multiplier_replay_endpoint(req: LinUcbMultiplierReplayRequest, request: Request):
    """Run read-only replay for LinUCB bandit_* L2 multiplier constants."""
    await verify_service_token(request)
    from .linucb_multiplier_replay import MultiplierReplayConfig, run_linucb_multiplier_replay

    report = run_linucb_multiplier_replay(
        req.rows,
        candidates=req.candidates,
        search_space=req.search_space,
        config=MultiplierReplayConfig(
            min_decisions=req.min_decisions,
            max_grid_evals=req.max_grid_evals,
            recent_loss_window=req.recent_loss_window,
            seed=req.seed,
        ),
    )
    return {
        **report,
        "production_effect": False,
        "mutation_allowed": False,
        "real_trading_allowed": False,
    }


def _extract_feature_importance(predictions, feature_names: list[str]) -> dict:
    importance_agg: dict[str, float] = {}
    count = 0
    for pred in predictions:
        model_obj = getattr(pred, "_model", None)
        if model_obj is None:
            continue
        try:
            if hasattr(model_obj, "feature_importances_"):
                imp = model_obj.feature_importances_
                for i, name in enumerate(feature_names):
                    importance_agg[name] = importance_agg.get(name, 0) + float(imp[i])
                count += 1
        except Exception:
            pass
    if count > 0:
        return {k: round(v / count, 4) for k, v in
                sorted(importance_agg.items(), key=lambda x: -x[1])[:15]}
    return {}


def _check_anomaly(X: np.ndarray, X_latest: np.ndarray,
                   contamination: float = 0.05) -> tuple[bool, float]:
    """Run Isolation Forest and return `(is_anomaly, score)`."""
    if len(X) < 30:
        return False, 0.0
    try:
        from sklearn.ensemble import IsolationForest
        iso = IsolationForest(n_estimators=100, contamination=contamination,
                              random_state=42, n_jobs=-1)
        iso.fit(X)
        score    = float(iso.score_samples(X_latest.reshape(1, -1))[0])
        decision = int(iso.predict(X_latest.reshape(1, -1))[0])
        return decision == -1, score
    except Exception as e:
        print(f"[IsolationForest] failed: {e}")
        return False, 0.0


# Prediction endpoints return base-model evidence only; the Controller owns
# cross-sectional normalization and the immutable Active-8 ensemble decision.

_MODEL_NAMES_V2 = [
    "LightGBM",
    "XGBoost",
    "ExtraTrees",
    "TabM",
    "GNN",
    "DLinear",
    "PatchTST",
    "iTransformer",
]


def predict_stock_v2(req: PredictRequest) -> dict:
    """Return governed base-model evidence for Controller aggregation."""
    from .prediction_runtime import predict_stock_v2 as _predict_stock_v2

    return _predict_stock_v2(req)

@app.post("/predict/v2")
async def predict_v2_endpoint(req: PredictRequest, request: Request):
    """HTTP wrapper for 2.0 predict."""
    await verify_service_token(request)
    return predict_stock_v2(req)


# Universal model retrain flow:
# 1. `prep_universal_batch(payloads)` writes `universal/prep/batch_{i}.npz`
# 2. `train_universal_from_gcs()` loads prep batches and trains universal models

UniversalPrepRequest = CentralUniversalPrepRequest
UniversalTrainRequest = CentralUniversalTrainRequest


class FinLabLongSequencePrepRequest(BaseModel):
    source_artifact_root: str | None = None
    source_gcs_prefix: str | None = None
    output_gcs_prefix: str = "universal/sequence_long"
    lanes: list[str] | str | None = None
    min_len: int = Field(65, ge=1)
    batch_size: int = Field(512, ge=1)
    max_series: int | None = Field(None, ge=1)
    start_date: str | None = None
    end_date: str | None = None
    dry_run: bool = False
    return_records: bool = False


def prep_universal_batch(req: UniversalPrepRequest) -> dict:
    from .universal_training import prep_universal_batch as _prep_universal_batch

    return _prep_universal_batch(req)

def train_universal_from_gcs(req: UniversalTrainRequest) -> dict:
    from .universal_training import train_universal_from_gcs as _train_universal_from_gcs

    return _train_universal_from_gcs(req)

@app.post("/retrain/universal/prep")
async def prep_universal_endpoint(req: CentralUniversalPrepRequest, request: Request):
    await verify_service_token(request)
    from .universal_training import prep_universal_batch as _prep_universal_batch

    return _prep_universal_batch(req)


@app.post("/retrain/universal/sequence-prep")
async def prep_finlab_long_sequence_endpoint(req: FinLabLongSequencePrepRequest, request: Request):
    await verify_service_token(request)
    from .long_history_sequence_prep import build_finlab_long_history_sequence_prep

    payload = req.model_dump() if hasattr(req, "model_dump") else req.dict()
    return build_finlab_long_history_sequence_prep(payload)


@app.post("/retrain/universal/train")
async def train_universal_endpoint(req: CentralUniversalTrainRequest, request: Request):
    await verify_service_token(request)
    from .universal_training import train_universal_from_gcs as _train_universal_from_gcs

    return _train_universal_from_gcs(req)


# SHAP feature importance audit
# 2026-04-10: evaluate 5 universal models over 106 features
# TreeExplainer for tree models; retired FT artifacts are excluded from active SHAP.

def run_shap_audit(shap_samples: int = 5000) -> dict:
    from .universal_training import run_shap_audit as _run_shap_audit

    return _run_shap_audit(shap_samples=shap_samples)

@app.post("/audit/shap")
async def shap_audit_endpoint(request: Request):
    await verify_service_token(request)
    body = await request.json() if request.headers.get("content-length", "0") != "0" else {}
    shap_samples = body.get("shap_samples", 5000)
    from .universal_training import run_shap_audit as _run_shap_audit

    return _run_shap_audit(shap_samples=shap_samples)


@app.post("/audit/feature-selection")
async def feature_selection_endpoint(request: Request):
    # V2 Feature Selection: silhouette, grouped powershap, and feature pool update.
    await verify_service_token(request)
    body = await request.json() if request.headers.get("content-length", "0") != "0" else {}
    from .feature_selection import run_feature_selection_pipeline
    from .training_policy import FeatureSelectionPolicy, build_feature_selection_run_kwargs

    selection_params = FeatureSelectionPolicy.from_env().to_selection_params(body)
    return run_feature_selection_pipeline(**build_feature_selection_run_kwargs(selection_params))


# ARF reward update payload consumed by cron / controller callbacks.

class ARFUpdateRequest(BaseModel):
    arf_features: list[float]     # Features returned from `/predict`.
    actual_up: bool               # True if the realized move after 5 days is up.
    # LinUCB reward context
    model_name: Optional[str] = None   # Selected model / LinUCB arm
    hmm_regime: Optional[str] = None
    garch_vol: Optional[float] = None
    current_price: float = 1.0
    market_risk_score: float = 0.5
    # #14 LinUCB reward enrichment
    actual_return: float = 0.0    # Realized return over the evaluation horizon
    forecast_pct: float = 0.0     # Forecasted return used at decision time
    # FT online update metadata
    stock_id: int = 0
    symbol: str = ""

# Friction cost baseline: 0.1425% fee + 0.1425% tax + 0.3% slippage = 0.585%
# Reward logic subtracts friction before evaluating whether the signal added value.
FRICTION_COST_PCT = 0.00585

from .prediction_runtime import ARFUpdateRequest as CentralARFUpdateRequest

ARFUpdateRequest = CentralARFUpdateRequest


def update_arf(req: ARFUpdateRequest) -> dict:
    # Core ARF/LinUCB update logic delegated to prediction_runtime.
    from .prediction_runtime import update_arf as _update_arf

    return _update_arf(req)



@app.post("/arf/update")
async def arf_update_endpoint(req: ARFUpdateRequest, request: Request):
    # HTTP endpoint wrapper for update_arf().
    await verify_service_token(request)
    return update_arf(req)


@app.get("/bandit/stats")
async def bandit_stats(request: Request):
    # Return LinUCB and ARF status summary.
    await verify_service_token(request)
    out: dict = {}
    try:
        _bandit = load_bandit("/tmp/linucb_bandit")
        out["linucb"] = _bandit.stats_summary()
    except Exception as e:
        out["linucb"] = {"error": str(e)}
    try:
        _arf = load_arf(ARF_STATE_DIR)
        out["arf"] = _arf.stats_summary()
    except Exception as e:
        out["arf"] = {"error": str(e)}
    return out


# Regime pipeline (Sprint 4-2 revisit, 2026-04-17 #30).
# Adds `/regime/current` so ml-controller can fetch the latest HMM regime.
# English labels for KV consumption (Worker marketScreener / paper.ts consume
# these via string .includes('bull'/'bear'/'sideways'/'volatile')).
_REGIME_INDEX_TO_EN = {
    0: "bull_market",   # bullish
    1: "volatile",      # high-volatility regime
    2: "sideways",      # neutral / sideways
    3: "bear_market",   # bearish
}


class RegimeRequest(BaseModel):
    market_env: dict | None = None  # same structure used by /predict /predict/v2
    force_retrain: bool = False     # Rejected; the independent HMM maintainer owns fitting.


def _compute_regime_current(req: RegimeRequest) -> dict:
    from .regime_inference import compute_regime_current
    return compute_regime_current(req.market_env, req.force_retrain)


@app.post("/regime/current")
async def regime_current(req: RegimeRequest, request: Request):
    # GCS download + joblib + HMM prediction are synchronous. Keeping them on
    # the event loop caused sibling requests to time out under Modal concurrency.
    await verify_service_token(request)
    return await asyncio.to_thread(_compute_regime_current, req)


class ShadowV4InferRequest(BaseModel):
    candidate: str
    market_env: dict
    force_retrain: bool = False  # Rejected; maintain_shadow_hmm_v4 owns shadow fitting.


def _compute_shadow_v4_infer(req: ShadowV4InferRequest) -> dict:
    from .regime_v4 import compute_shadow_v4_infer
    return compute_shadow_v4_infer(
        req.candidate,
        req.market_env,
        force_retrain=req.force_retrain,
    )


@app.post("/regime/shadow-v4/infer")
async def regime_shadow_v4_infer(req: ShadowV4InferRequest, request: Request):
    """Read-only HMM v4 shadow inference from `market_regime_shadow_v4/` (board#733 S3)."""
    await verify_service_token(request)
    return await asyncio.to_thread(_compute_shadow_v4_infer, req)


# Walk-forward endpoints (Sprint 6b / 2026-04-18 #32)

class WalkForwardHMMTrainRequest(BaseModel):
    # Train HMM on historical window for walk-forward replay.
    window_id: int
    train_end: str                       # HMM sees history up to & including this date
    market_env: dict                     # already-filtered history (caller ensures no future leak)
    gcs_prefix: str                      # e.g. "walk_forward/w3"


@app.post("/regime/train_window")
async def regime_train_window(req: WalkForwardHMMTrainRequest, request: Request):
    # Train HMM on a historical window and save snapshot.
    await verify_service_token(request)
    from .regime import RegimeDetector, build_market_feature_matrix

    feat_mat = build_market_feature_matrix(req.market_env)
    if feat_mat is None or len(feat_mat) < 30:
        raise HTTPException(
            status_code=400,
            detail=f"insufficient market_env.history (got {len(feat_mat) if feat_mat is not None else 0} days, need >=30)",
        )

    from .hmm_input_contract import CONTRACT_HASH
    if req.train_end != req.market_env.get("requested_run_date"):
        raise HTTPException(status_code=400, detail="HMM_TRAIN_END_MISMATCH")
    if req.gcs_prefix != f"walk_forward/w{req.window_id}":
        raise HTTPException(status_code=400, detail="HMM_PRODUCTION_OVERWRITE_FORBIDDEN")
    detector = RegimeDetector().fit(feat_mat, input_contract=CONTRACT_HASH,
                                   training_input_checksum=req.market_env["hmm_input_checksum"])
    if not detector._trained:
        raise HTTPException(status_code=500, detail="HMM fit did not converge")

    saved = detector.save_to_gcs(
        gcs_prefix=req.gcs_prefix,
        extra_metadata={
            "window_id": req.window_id,
            "train_end": req.train_end,
            "history_days": len(feat_mat),
            "train_start": min(req.market_env["history"]),
            "semantic_mapping_version": "emission_direction_vol_v2",
        },
        digest_source_ref=f"regime_train_window:w{req.window_id}",
    )
    identity = getattr(detector, "saved_artifact_identity", None) or {}
    return {
        "window_id": req.window_id,
        "gcs_prefix": req.gcs_prefix.rstrip("/"),
        "n_components": detector.n_components,
        "regime_map": {str(k): v for k, v in detector.regime_map.items()},
        "history_days": len(feat_mat),
        "saved": saved,
        "artifact_path": identity.get("artifact_path"),
        "artifact_generation": identity.get("generation"),
        "artifact_sha256": identity.get("sha256"),
        "digest_registration": identity.get("digest_registration"),
    }


class WalkForwardReplayRequest(BaseModel):
    # Replay HMM prediction for a historical date using a per-window snapshot.
    window_id: int                       # which window's HMM joblib to load
    market_env: dict                      # filtered history + 'current' date's features


@app.post("/regime/replay_at_date")
async def regime_replay_at_date(req: WalkForwardReplayRequest, request: Request):
    # Predict regime at a historical date using the windowed HMM snapshot.
    await verify_service_token(request)
    from .regime import RegimeDetector, build_market_feature_matrix

    gcs_prefix = f"walk_forward/w{req.window_id}"
    detector = RegimeDetector.load_from_gcs(
        gcs_prefix=gcs_prefix,
        skip_freshness_check=True,   # historical snapshots are never "fresh"
    )
    if detector is None:
        raise HTTPException(
            status_code=404,
            detail=f"No HMM snapshot at {gcs_prefix}. Run /regime/train_window first.",
        )

    feature_sequence = build_market_feature_matrix(req.market_env)
    if feature_sequence is None or not len(feature_sequence):
        raise HTTPException(status_code=400, detail="market_env missing PIT feature sequence")

    info = detector.predict_regime(feature_sequence)
    if not info.get("regime_surface"):
        raise HTTPException(status_code=503, detail="HMM posterior surface unavailable")
    reg_idx = int(info.get("regime_index", 1))
    return {
        "window_id":       req.window_id,
        "regime_label_en": _REGIME_INDEX_TO_EN.get(reg_idx, "sideways"),
        "regime_index":    reg_idx,
        "hmm_state":       info.get("hmm_state", -1),
        "label_zh":        info.get("label", "盤整"),
        "regime_surface":  info.get("regime_surface", {}),
        "sequence_length": info.get("sequence_length", 0),
    }


class WalkForwardTrainRequest(BaseModel):
    # Retrain ML models on a walk-forward train range.
    window_id: int
    train_start: str
    train_end: str
    test_start: str
    test_end: str
    models: list[str] | None = None      # None = all 5
    batch_count: int = 5                  # re-uses existing prep npz
    skip_feature_pool: bool = False


@app.post("/retrain/walk_forward")
async def retrain_walk_forward_endpoint(req: WalkForwardTrainRequest, request: Request):
    # Train all specified models on a walk-forward window.
    await verify_service_token(request)
    gcs_prefix = f"walk_forward/w{req.window_id}"

    # Delegate to existing train with walk-forward params
    from .universal_training import UniversalTrainRequest as _UniversalTrainRequest
    from .universal_training import train_universal_from_gcs as _train_universal_from_gcs

    inner_req = _UniversalTrainRequest(
        batch_count=req.batch_count,
        models_filter=req.models,
        skip_feature_pool=req.skip_feature_pool,
        train_start=req.train_start,
        train_end=req.train_end,
        test_start=req.test_start,
        test_end=req.test_end,
        gcs_prefix=gcs_prefix,
        window_id=req.window_id,
        skip_weekly_backup=True,   # windowed paths are themselves versioned
    )
    result = _train_universal_from_gcs(inner_req)
    result["window_id"] = req.window_id
    result["gcs_prefix"] = gcs_prefix
    return result
