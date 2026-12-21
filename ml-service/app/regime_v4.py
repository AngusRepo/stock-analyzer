"""Pure HMM v4 shadow model, causal features, semantic mapping, forward filter, and hysteresis.

Matches SA reconstruction (`sa-733/repro/sa_repro_733.py` & `bt_a_copy.py`) verbatim.
Zero serving side effects; never imports `regime.py` or `regime_inference.py`.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from typing import Any, Mapping, Sequence

import numpy as np

from .hmm_input_contract import (
    SHADOW_CONTRACTS,
    checksum,
    get_shadow_contract,
    shadow_contract_hash,
)

WARMUP_SESSIONS = 60
REGIME_LABELS = ("bull_market", "volatile", "sideways", "bear_market")
SHADOW_GCS_PREFIX = "market_regime_shadow_v4"


@dataclass(frozen=True)
class V4FittedModel:
    """Immutable fitted HMM v4 shadow bundle."""

    candidate: str
    contract_version: str
    contract_hash: str
    model: Any
    mu: np.ndarray
    sd: np.ndarray
    sem_map: dict[int, str]
    raw_means: np.ndarray
    training_input_checksum: str = ""
    training_feature_checksum: str = ""
    bic_used: bool = False


def _candidate_key(candidate_or_version: str) -> str:
    contract = get_shadow_contract(candidate_or_version)
    return str(contract["candidate"])


def features_v4(closes: Sequence[float] | np.ndarray, candidate: str) -> np.ndarray:
    """Compute strictly causal (`<= t`) v4 feature matrix for candidate (`v4c`, `v4d`, `a3`).

    Rows 0..59 contain NaN during the 60-session warmup; rows 60..n-1 are strictly finite.
    Column orders match `SHADOW_CONTRACTS[version]["features"]` and `sa_repro_733.py` verbatim.
    """
    cand = _candidate_key(candidate)
    close = np.asarray(closes, dtype=np.float64)
    if close.ndim != 1 or len(close) == 0:
        raise ValueError("HMM_V4_CLOSES_INVALID")
    if not np.isfinite(close).all() or (close <= 0.0).any():
        raise ValueError("HMM_V4_CLOSES_NON_POSITIVE_OR_NON_FINITE")

    n = len(close)
    r1 = np.full(n, np.nan, dtype=np.float64)
    if n > 1:
        r1[1:] = close[1:] / close[:-1] - 1.0

    r20 = np.full(n, np.nan, dtype=np.float64)
    b20 = np.full(n, np.nan, dtype=np.float64)
    b60 = np.full(n, np.nan, dtype=np.float64)
    vol20 = np.full(n, np.nan, dtype=np.float64)
    dvol20 = np.full(n, np.nan, dtype=np.float64)
    dd60 = np.full(n, np.nan, dtype=np.float64)

    for i in range(n):
        if i >= 20:
            r20[i] = close[i] / close[i - 20] - 1.0
            w = r1[i - 19 : i + 1]
            vol20[i] = float(np.std(w, ddof=0))
            dvol20[i] = float(np.sqrt(np.mean(np.minimum(w, 0.0) ** 2)))
        if i >= 19:
            b20[i] = close[i] / float(np.mean(close[i - 19 : i + 1])) - 1.0
        if i >= 59:
            b60[i] = close[i] / float(np.mean(close[i - 59 : i + 1])) - 1.0
            dd60[i] = close[i] / float(np.max(close[i - 59 : i + 1])) - 1.0

    if cand == "v4c":
        return np.column_stack([r20, b20, b60, dvol20, dd60])
    if cand == "v4d":
        return np.column_stack([r20, b20, b60, dd60])
    if cand == "a3":
        return np.column_stack([r20, b20, b60, vol20, dd60])
    raise ValueError(f"HMM_V4_UNKNOWN_CANDIDATE:{candidate}")


def valid_feature_rows(features: np.ndarray, *, warmup: int = WARMUP_SESSIONS) -> np.ndarray:
    """Slice causal feature matrix after warmup and assert all entries are finite."""
    arr = np.asarray(features, dtype=np.float64)
    if arr.ndim != 2 or len(arr) <= warmup:
        raise ValueError("HMM_V4_FEATURES_TOO_SHORT")
    valid = arr[warmup:]
    if not np.isfinite(valid).all():
        raise ValueError("HMM_V4_FEATURES_NON_FINITE")
    return valid


def _zscore(values: np.ndarray) -> np.ndarray:
    arr = np.asarray(values, dtype=np.float64)
    sd = float(np.std(arr))
    return (arr - float(np.mean(arr))) / (sd if sd > 1e-12 else 1.0)


def semantic_map_v4(
    model_or_raw_means: Any,
    contract: Mapping[str, Any],
    *,
    mu: np.ndarray | None = None,
    sd: np.ndarray | None = None,
) -> dict[int, str]:
    """Deterministic economic state mapping matching `sa_repro_733.py` & `bt_a_copy.py` verbatim."""
    if isinstance(model_or_raw_means, V4FittedModel):
        raw_means = model_or_raw_means.raw_means
    elif hasattr(model_or_raw_means, "means_"):
        if mu is None or sd is None:
            raw_means = np.asarray(model_or_raw_means.means_, dtype=np.float64)
        else:
            raw_means = np.asarray(model_or_raw_means.means_, dtype=np.float64) * sd + mu
    else:
        raw_means = np.asarray(model_or_raw_means, dtype=np.float64)

    cand = str(contract["candidate"])
    k = int(contract["n_components"])
    if raw_means.shape[0] != k:
        raise ValueError(f"HMM_V4_STATE_COUNT_MISMATCH:{raw_means.shape[0]}!={k}")

    if cand == "v4d":
        # Features: [r20, b20, b60, dd60] -> K=3
        score = _zscore(raw_means[:, 2]) + _zscore(raw_means[:, 3])
        order = np.argsort(score)
        return {
            int(order[0]): "bear_market",
            int(order[1]): "sideways",
            int(order[2]): "bull_market",
        }
    if cand == "a3":
        # Features: [r20, b20, b60, vol20, dd60] -> K=3
        score = _zscore(raw_means[:, 2]) + _zscore(raw_means[:, 4]) - _zscore(raw_means[:, 3])
        order = np.argsort(score)
        return {
            int(order[0]): "bear_market",
            int(order[1]): "sideways",
            int(order[2]): "bull_market",
        }
    if cand == "v4c":
        # Features: [r20, b20, b60, dvol20, dd60] -> K=4
        b60 = raw_means[:, 2]
        dvol20 = raw_means[:, 3]
        dd60 = raw_means[:, 4]
        bear_s = int(np.argmin(_zscore(b60) + _zscore(dd60) - 0.5 * _zscore(dvol20)))
        rem = [i for i in range(k) if i != bear_s]
        vol_s = max(rem, key=lambda i: float(dvol20[i]))
        rem2 = [i for i in rem if i != vol_s]
        rem2.sort(key=lambda i: float(b60[i]))
        return {
            bear_s: "bear_market",
            vol_s: "volatile",
            rem2[0]: "sideways",
            rem2[1]: "bull_market",
        }
    raise ValueError(f"HMM_V4_UNKNOWN_CANDIDATE:{cand}")


def fit_v4(
    features: np.ndarray,
    contract: Mapping[str, Any],
    *,
    training_input_checksum: str = "",
    min_sessions: int | None = None,
) -> V4FittedModel:
    """Fit fixed-K sticky diagonal GaussianHMM on valid causal features (no BIC)."""
    from hmmlearn import hmm

    arr = np.asarray(features, dtype=np.float64)
    if arr.ndim != 2:
        raise ValueError("HMM_V4_FEATURES_INVALID_NDIM")
    if arr.shape[1] != len(contract["features"]):
        raise ValueError(
            f"HMM_V4_FEATURE_WIDTH_MISMATCH:{arr.shape[1]}!={len(contract['features'])}"
        )
    if not np.isfinite(arr).all():
        raise ValueError("HMM_V4_FIT_FEATURES_NON_FINITE")

    req_min = int(contract["min_sessions"]) if min_sessions is None else int(min_sessions)
    if len(arr) < req_min:
        raise ValueError(f"HMM_V4_INSUFFICIENT_TRAIN_SESSIONS:{len(arr)}<{req_min}")

    mu = arr.mean(axis=0)
    sd = arr.std(axis=0) + 1e-8
    Z_tr = (arr - mu) / sd

    k = int(contract["n_components"])
    kappa = float(contract["sticky_kappa"])
    cov_type = str(contract["covariance_type"])
    if cov_type != "diag":
        raise ValueError(f"HMM_V4_COVARIANCE_MUST_BE_DIAG:{cov_type}")

    model = hmm.GaussianHMM(
        n_components=k,
        covariance_type=cov_type,
        n_iter=int(contract["n_iter"]),
        random_state=int(contract["random_state"]),
        transmat_prior=np.ones((k, k), dtype=np.float64) + np.eye(k, dtype=np.float64) * kappa,
    )
    model.fit(Z_tr)

    raw_means = np.asarray(model.means_, dtype=np.float64) * sd + mu
    sem_map = semantic_map_v4(raw_means, contract)
    feat_checksum = hashlib.sha256(arr.astype("<f8").tobytes()).hexdigest()

    return V4FittedModel(
        candidate=str(contract["candidate"]),
        contract_version=str(contract["version"]),
        contract_hash=shadow_contract_hash(contract["version"]),
        model=model,
        mu=mu,
        sd=sd,
        sem_map=sem_map,
        raw_means=raw_means,
        training_input_checksum=str(training_input_checksum),
        training_feature_checksum=feat_checksum,
        bic_used=False,
    )


def filter_posterior(
    fitted: V4FittedModel,
    features: np.ndarray,
    *,
    context_window: int | None = None,
) -> dict[str, float]:
    """Causal forward-filtered posterior at the final point `t` (using `<= t` context only).

    At the terminal step of a sequence, hmmlearn `predict_proba(Z_ctx)[-1]` has backward
    variable beta_T = 1 and equals the exact causal filtered posterior P(S_t | X_{ctx_start:t}).
    """
    arr = np.asarray(features, dtype=np.float64)
    if arr.ndim != 2 or len(arr) == 0:
        raise ValueError("HMM_V4_FILTER_EMPTY")
    if arr.shape[1] != len(fitted.mu):
        raise ValueError(f"HMM_V4_FILTER_WIDTH_MISMATCH:{arr.shape[1]}!={len(fitted.mu)}")

    contract = get_shadow_contract(fitted.contract_version)
    ctx_len = int(contract["context_window_sessions"]) if context_window is None else int(context_window)
    ctx = arr[-ctx_len:] if len(arr) > ctx_len else arr
    if not np.isfinite(ctx).all():
        raise ValueError("HMM_V4_FILTER_NON_FINITE")

    Z_ctx = (ctx - fitted.mu) / fitted.sd
    sp = np.asarray(fitted.model.predict_proba(Z_ctx)[-1], dtype=np.float64)
    if not np.isfinite(sp).all() or (sp < 0.0).any():
        raise ValueError("HMM_V4_POSTERIOR_INVALID")

    surface = {label: 0.0 for label in REGIME_LABELS}
    for state_idx, prob in enumerate(sp):
        surface[fitted.sem_map[int(state_idx)]] += float(prob)
    total = sum(surface.values())
    if not np.isfinite(total) or total <= 0.0:
        raise ValueError("HMM_V4_POSTERIOR_ZERO_MASS")
    return {label: value / total for label, value in surface.items()}


def apply_hysteresis(
    prev_effective: str | None,
    posterior_history: Sequence[Mapping[str, float]],
    contract: Mapping[str, Any],
    *,
    prev_pending_label: str | None = None,
    prev_confirm_count: int = 0,
) -> dict[str, Any]:
    """Apply posterior-threshold + consecutive-session hysteresis.

    Requires an explicit `prev_effective` (prior day's shadow state or E0 PIT seed);
    refuses to bootstrap silently with argmax.
    """
    if prev_effective not in REGIME_LABELS:
        raise ValueError(f"HMM_V4_HYSTERESIS_SEED_REQUIRED:{prev_effective}")
    if not posterior_history:
        raise ValueError("HMM_V4_HYSTERESIS_POSTERIOR_EMPTY")

    prob_thresh = float(contract["posterior_threshold"])
    confirm_sessions = int(contract["confirm_sessions"])
    if confirm_sessions < 1:
        raise ValueError(f"HMM_V4_INVALID_CONFIRM_SESSIONS:{confirm_sessions}")

    cur = prev_effective
    pending_label = prev_pending_label
    confirm_count = int(prev_confirm_count)
    last_raw = cur
    switched = False

    for surface in posterior_history:
        if not isinstance(surface, Mapping):
            raise ValueError("HMM_V4_POSTERIOR_INVALID_TYPE")
        raw_l = max(REGIME_LABELS, key=lambda label: float(surface.get(label, 0.0)))
        raw_prob = float(surface.get(raw_l, 0.0))
        if not np.isfinite(raw_prob):
            raise ValueError("HMM_V4_POSTERIOR_NON_FINITE")
        last_raw = raw_l
        switched = False

        if raw_l != cur and raw_prob >= prob_thresh:
            if raw_l == pending_label:
                confirm_count += 1
            else:
                pending_label = raw_l
                confirm_count = 1
            if confirm_count >= confirm_sessions:
                cur = raw_l
                pending_label = None
                confirm_count = 0
                switched = True
        else:
            pending_label = None
            confirm_count = 0

    return {
        "prev_effective_label": prev_effective,
        "raw_label": last_raw,
        "effective_label": cur,
        "pending_label": pending_label,
        "confirm_count": confirm_count,
        "switched": switched,
    }


def validate_v4_market_env(market_env: Any) -> dict[str, Any]:
    """Validate price-only v4 market_env payload before inference or training."""
    if not isinstance(market_env, dict):
        raise ValueError("HMM_V4_ENV_INVALID")
    dates = market_env.get("dates")
    closes = market_env.get("closes")
    requested = str(market_env.get("requested_run_date") or "").strip()
    if not isinstance(dates, list) or not isinstance(closes, list) or len(dates) != len(closes) or not dates:
        raise ValueError("HMM_V4_ENV_SERIES_INVALID")
    if dates[-1] != requested or dates != sorted(dates) or len(set(dates)) != len(dates):
        raise ValueError("HMM_V4_ENV_DATES_INVALID")
    closes_by_date = {str(d): float(c) for d, c in zip(dates, closes)}
    expected_checksum = checksum(closes_by_date)
    if market_env.get("hmm_v4_input_checksum") != expected_checksum:
        raise ValueError("HMM_V4_INPUT_CHECKSUM_MISMATCH")
    return market_env


def _parse_tz_timestamp(value: Any, code: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(str(value or "").replace("Z", "+00:00"))
    except (ValueError, TypeError) as exc:
        raise ValueError(code) from exc
    if parsed.tzinfo is None:
        raise ValueError(code)
    return parsed.astimezone(timezone.utc)


def load_shadow_v4_from_gcs(
    candidate: str,
    *,
    bucket: Any = None,
) -> tuple[V4FittedModel, dict[str, Any]]:
    """Load pinned shadow v4 model + metadata strictly from `market_regime_shadow_v4/<candidate>/`."""
    from google.api_core.exceptions import NotFound
    import joblib
    from .model_store import _get_bucket

    cand = _candidate_key(candidate)
    contract = get_shadow_contract(cand)
    expected_hash = shadow_contract_hash(cand)

    bkt = bucket or _get_bucket()
    if bkt is None:
        raise RuntimeError("HMM_V4_STORAGE_UNAVAILABLE")

    meta_path = f"{SHADOW_GCS_PREFIX}/{cand}/metadata.json"
    meta_blob = bkt.blob(meta_path)
    try:
        meta_blob.reload()
        meta_raw = meta_blob.download_as_bytes(if_generation_match=int(meta_blob.generation))
    except NotFound as exc:
        raise LookupError(f"HMM_V4_MODEL_NOT_FOUND:{cand}") from exc

    metadata = json.loads(meta_raw)
    if metadata.get("contract_hash") != expected_hash:
        raise LookupError(f"HMM_V4_CONTRACT_HASH_MISMATCH:{cand}")
    artifact_path = str(metadata.get("artifact_path") or "")
    if not artifact_path.startswith(f"{SHADOW_GCS_PREFIX}/{cand}/versions/"):
        raise LookupError(f"HMM_V4_ARTIFACT_PREFIX_INVALID:{artifact_path}")
    generation = str(metadata.get("artifact_generation") or "")
    if not generation.isdigit():
        raise LookupError(f"HMM_V4_ARTIFACT_GENERATION_INVALID:{generation}")

    pinned = bkt.blob(artifact_path, generation=int(generation)).download_as_bytes()
    actual_sha = hashlib.sha256(pinned).hexdigest()
    if actual_sha != metadata.get("artifact_sha256"):
        raise LookupError(f"HMM_V4_ARTIFACT_SHA_MISMATCH:{cand}")

    fitted = joblib.load(io.BytesIO(pinned))
    if not isinstance(fitted, V4FittedModel) or fitted.contract_hash != expected_hash or fitted.candidate != cand:
        raise LookupError(f"HMM_V4_ARTIFACT_INCOMPATIBLE:{cand}")
    return fitted, metadata


def compute_shadow_v4_infer(
    candidate: str,
    market_env: dict[str, Any],
    *,
    force_retrain: bool = False,
    bucket: Any = None,
    clock: Any = None,
) -> dict[str, Any]:
    """Read-only inference for `/regime/shadow-v4/infer`. Never trains or writes."""
    from fastapi import HTTPException

    if force_retrain:
        raise HTTPException(status_code=409, detail="HMM_V4_INFERENCE_CANNOT_RETRAIN")

    try:
        contract = get_shadow_contract(candidate)
        cand = str(contract["candidate"])
        validate_v4_market_env(market_env)
    except (ValueError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    now = (clock or (lambda: datetime.now(timezone.utc)))()
    run_date_eod = _parse_tz_timestamp(
        str(market_env["requested_run_date"]) + "T23:59:59+08:00",
        "HMM_V4_AS_OF_INVALID",
    )
    raw_asof = market_env.get("inference_as_of")
    if raw_asof:
        try:
            requested_cutoff = _parse_tz_timestamp(raw_asof, "HMM_V4_AS_OF_INVALID")
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if requested_cutoff > now:
            raise HTTPException(status_code=400, detail="HMM_V4_AS_OF_FUTURE")
        cutoff = min(requested_cutoff, run_date_eod)
    else:
        cutoff = min(now, run_date_eod)

    try:
        fitted, metadata = load_shadow_v4_from_gcs(cand, bucket=bucket)
    except (LookupError, RuntimeError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    try:
        trained = _parse_tz_timestamp(metadata.get("trained_at"), "HMM_V4_TRAINED_AT_INVALID")
    except ValueError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    if trained > cutoff:
        raise HTTPException(status_code=409, detail="HMM_V4_MODEL_TRAINED_AFTER_AS_OF")

    try:
        full_feats = features_v4(market_env["closes"], cand)
        valid_feats = valid_feature_rows(full_feats, warmup=int(contract["warmup_sessions"]))
        posterior = filter_posterior(fitted, valid_feats)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    raw_label = max(REGIME_LABELS, key=lambda label: posterior[label])
    return {
        "candidate": cand,
        "shadow_contract_version": contract["version"],
        "shadow_contract_hash": fitted.contract_hash,
        "requested_run_date": market_env["requested_run_date"],
        "feature_date": market_env["dates"][-1],
        "input_checksum": market_env["hmm_v4_input_checksum"],
        "raw_label": raw_label,
        "posterior": posterior,
        "model": {
            "sha256": metadata["artifact_sha256"],
            "generation": str(metadata["artifact_generation"]),
            "trained_at": metadata["trained_at"],
            "artifact_path": metadata["artifact_path"],
            "contract_hash": metadata["contract_hash"],
        },
        "computed_at": now.astimezone(timezone(timedelta(hours=8))).isoformat(),
    }
