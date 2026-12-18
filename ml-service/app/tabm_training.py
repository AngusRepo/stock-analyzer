"""Formal TabM artifact training and model_pool registration."""

from __future__ import annotations
from .formal_feature_contract import payload_semantic, FEATURE131_SEMANTIC, FEATURES131

import hashlib
import io
import json
import math
import time
from datetime import datetime, timezone
from typing import Any

import numpy as np

from .features import FEATURE_IMPUTATION_SEMANTIC_VERSION, FEATURE_SEMANTIC_VERSION
from .model_store import _get_bucket
from .prep_lineage import (
    attach_prep_lineage_aliases,
    collect_prep_lineage,
    validate_prep_lineage_for_registration,
)
from .model_validation import build_model_cpcv_evidence
from .research_benchmarks.common import direction_accuracy, load_tabular_dataset, load_tabular_dataset_reused, rank_ic

from .target_rank_scope import GLOBAL_CROSS_SECTIONAL_RANK_VERSION, recompute_global_cross_sectional_rank
from .training_policy import (
    build_model_feature_policy_metadata,
    build_model_training_config_attestation,
    validate_release_training_dataset_binding,
)
from .training_reproducibility import configure_training_reproducibility
from .sequence_training import SEQUENCE_RETURN_SEMANTIC_VERSION

from .tabm_output_contract import MEMBER_CONTRACT, member_loss, member_rank_prediction

MODEL_NAME = "TabM"
DEFAULT_BATCH_COUNT = 5
DEFAULT_EPOCHS = 16
DEFAULT_BATCH_SIZE = 1024
DEFAULT_LR = 0.002
DEFAULT_WEIGHT_DECAY = 3e-4
DEFAULT_MAX_ROWS = 120_000
DEFAULT_STANDARDIZATION_CLIP = 8.0
STALE_PROMOTION_FIELDS = (
    "artifact_backfill",
    "ic_4w_avg",
    "last_ic_by_segment",
    "model_cpcv",
    "rolling_ic",
    "weekly_ic",
)


def _version() -> str:
    return "v" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")


def _finite(value: float) -> float:
    return float(value) if math.isfinite(float(value)) else 0.0


def _date_split(dates: np.ndarray, *, test_ratio: float = 0.2, embargo_dates: int = 10) -> tuple[np.ndarray, np.ndarray, dict]:
    unique_dates = np.asarray(sorted({str(date) for date in dates if str(date)}))
    if len(unique_dates) < 40:
        raise ValueError(f"Not enough unique dates for TabM train/test split: {len(unique_dates)}")
    test_count = max(10, int(len(unique_dates) * float(test_ratio)))
    split_at = max(1, len(unique_dates) - test_count)
    train_end = max(1, split_at - max(0, int(embargo_dates)))
    train_dates = set(unique_dates[:train_end])
    test_dates = set(unique_dates[split_at:])
    train_idx = np.asarray([i for i, date in enumerate(dates) if str(date) in train_dates], dtype=np.int64)
    test_idx = np.asarray([i for i, date in enumerate(dates) if str(date) in test_dates], dtype=np.int64)
    if len(train_idx) < 500 or len(test_idx) < 100:
        raise ValueError(f"Insufficient TabM split rows: train={len(train_idx)} test={len(test_idx)}")
    return train_idx, test_idx, {
        "method": "date_holdout_with_embargo",
        "unique_dates": int(len(unique_dates)),
        "embargo_dates": int(embargo_dates),
        "train_range": [str(unique_dates[0]), str(unique_dates[train_end - 1])],
        "validation_range": [str(unique_dates[split_at]), str(unique_dates[-1])],
        "train_dates": int(len(train_dates)),
        "validation_dates": int(len(test_dates)),
    }


def _subsample_indices(indices: np.ndarray, *, max_rows: int) -> np.ndarray:
    if max_rows <= 0 or len(indices) <= max_rows:
        return indices
    keep = np.linspace(0, len(indices) - 1, int(max_rows)).astype(int)
    return indices[keep]


class _RowBatches:
    """torch TensorDataset whose batches are one gather per tensor: the DataLoader's sampler (and so its RNG draws)
    is unchanged, and t[indices] holds the rows default collation stacks one by one, so the batches are equal."""

    def __init__(self, *tensors):
        self.tensors = tensors

    def __len__(self) -> int:
        return len(self.tensors[0])

    def __getitem__(self, index):
        return tuple(tensor[index] for tensor in self.tensors)

    def __getitems__(self, indices):
        return tuple(tensor[indices] for tensor in self.tensors)


def _as_batch(batch):
    return batch


def _robust_standardize(
    x_train: np.ndarray,
    x_all: np.ndarray,
    *,
    clip_value: float | None = DEFAULT_STANDARDIZATION_CLIP,
    scale_fallback: str | None = None,
    fallback_report: dict | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    medians = np.nanmedian(x_train, axis=0).astype(np.float32)
    q75 = np.nanpercentile(x_train, 75, axis=0).astype(np.float32)
    q25 = np.nanpercentile(x_train, 25, axis=0).astype(np.float32)
    scales = (q75 - q25).astype(np.float32)
    if scale_fallback is not None:  # research arm only (C28-11 T2); the formal path never enters here
        from .research_arms import fallback_scales
        scales, report = fallback_scales(x_train, medians, scales, scale_fallback)
        if fallback_report is not None:
            fallback_report.update(report)
    scales = np.where(np.isfinite(scales) & (np.abs(scales) > 1e-9), scales, 1.0).astype(np.float32)
    medians = np.nan_to_num(medians, nan=0.0, posinf=0.0, neginf=0.0).astype(np.float32)
    # One full-size buffer, updated in place: the same element-wise operations as out-of-place, so the same
    # values, without the second full-size temporary the chained expression held at its peak.
    x_scaled = x_all - medians.reshape(1, -1)
    np.divide(x_scaled, scales.reshape(1, -1), out=x_scaled)
    np.nan_to_num(x_scaled, copy=False, nan=0.0, posinf=0.0, neginf=0.0)
    if clip_value is not None and float(clip_value) > 0:
        np.clip(x_scaled, -float(clip_value), float(clip_value), out=x_scaled)
    return x_scaled.astype(np.float32, copy=False), medians, scales


def _build_tabm_ranker(n_features: int):
    from tabm import TabM

    try:
        return TabM.make(n_num_features=n_features, cat_cardinalities=[], d_out=1)
    except TypeError:
        return TabM.make(n_num_features=n_features, d_out=1)


def _tabm_forward(model: Any, x):
    try:
        return model(x)
    except TypeError:
        pass
    try:
        return model(x_num=x, x_cat=None)
    except TypeError:
        pass

    import torch

    x_cat = torch.empty((x.shape[0], 0), dtype=torch.long, device=x.device)
    return model(x, x_cat)


def _reduce_tabm_output(output: Any):
    if isinstance(output, (tuple, list)):
        output = output[0]
    if output.ndim == 3:
        output = output.mean(dim=1)
    return output.reshape(output.shape[0], -1).mean(dim=1)


def _predict_tabm_batches(model: Any, x: np.ndarray, *, batch_size: int, device) -> np.ndarray:
    import torch

    outputs: list[np.ndarray] = []
    model.eval()
    with torch.no_grad():
        for start in range(0, len(x), max(1, batch_size)):
            xb = torch.tensor(x[start:start + batch_size], dtype=torch.float32, device=device)
            pred = member_rank_prediction(_tabm_forward(model, xb)).detach().cpu().numpy().reshape(-1)
            outputs.append(pred)
    return np.concatenate(outputs, axis=0) if outputs else np.array([], dtype=np.float32)


def _date_fold_metrics(dates: np.ndarray, pred: np.ndarray, y_actual: np.ndarray) -> list[dict[str, Any]]:
    dates = np.asarray(dates).astype(str).reshape(-1)
    pred = np.asarray(pred, dtype=float).reshape(-1)
    y_actual = np.asarray(y_actual, dtype=float).reshape(-1)
    fold_metrics: list[dict[str, Any]] = []
    for fold_id, date_value in enumerate(sorted({str(value) for value in dates if str(value)}), start=1):
        idx = np.asarray([i for i, value in enumerate(dates) if str(value) == date_value], dtype=np.int64)
        if len(idx) < 2:
            continue
        fold_metrics.append({
            "fold_id": f"date_panel_{fold_id}",
            "date": date_value,
            "oos_ic": rank_ic(pred[idx], y_actual[idx]),
            "direction_accuracy": direction_accuracy(pred[idx] - 0.5, y_actual[idx] - 0.5),
            "test_rows": int(len(idx)),
            "coverage": 1.0,
            "date_coverage": 1.0,
            "symbol_coverage": 1.0,
            "fold_share": float(len(idx) / max(1, len(y_actual))),
        })
    if fold_metrics:
        return fold_metrics
    return [{
        "fold_id": "date_panel_holdout",
        "oos_ic": rank_ic(pred, y_actual),
        "direction_accuracy": direction_accuracy(pred - 0.5, y_actual - 0.5),
        "test_rows": int(len(y_actual)),
        "coverage": 1.0 if len(y_actual) else 0.0,
    }]


def _json_native_clone(obj: Any) -> Any:
    def _default(value: Any) -> Any:
        if isinstance(value, np.integer):
            return int(value)
        if isinstance(value, np.floating):
            return float(value)
        if isinstance(value, np.bool_):
            return bool(value)
        if isinstance(value, np.ndarray):
            return value.tolist()
        raise TypeError(f"Unsupported non-JSON type in checkpoint metadata: {type(value).__name__}")

    return json.loads(json.dumps(obj, ensure_ascii=False, default=_default))


def _save_artifact(*, bucket, model, version: str, metadata: dict, folder: str = "tabm",
                   root: str = "universal") -> dict:
    import torch

    artifact_path = f"{root}/{folder}/{version}.pt"
    metadata_path = f"{root}/{folder}/metadata_{version}.json"
    clean_metadata = _json_native_clone(metadata)
    clean_architecture = _json_native_clone(metadata["architecture"])
    payload = {
        "state_dict": model.state_dict(),
        "architecture": clean_architecture,
        "metadata": clean_metadata,
    }
    buf = io.BytesIO()
    torch.save(payload, buf)
    raw = buf.getvalue()
    checksum = "sha256:" + hashlib.sha256(raw).hexdigest()
    bucket.blob(artifact_path).upload_from_string(raw, content_type="application/octet-stream")
    metadata = {**clean_metadata, "checksum": checksum, "artifact_path": artifact_path, "metadata_path": metadata_path}
    bucket.blob(metadata_path).upload_from_string(
        json.dumps(metadata, ensure_ascii=False, indent=2, sort_keys=True),
        content_type="application/json",
    )
    return {"artifact_path": artifact_path, "metadata_path": metadata_path, "checksum": checksum, "metadata": metadata}


def train_tabm_universal(payload: dict | None = None, *, research_device=None, execution_device=None,
                         market_conditioner: dict | None = None) -> dict[str, Any]:
    """market_conditioner (W4(a) OOF challengers only): {alias, conditioner} from app.market_conditioner."""
    payload = dict(payload or {})
    if execution_device is not None:
        if research_device is not None:
            raise ValueError("tabm_execution_devices_conflict")
        contract = payload.get("release_training_contract") or {}
        if (
            payload.get("candidate_type") != "oof_full_fit_release"
            or payload.get("generation_mode") != "oof_full_fit_release"
            or contract.get("execution_profile") != "local-cpu-directml-v1"
            or str(execution_device) != "privateuseone:0"
            or ((contract.get("model_profiles") or {}).get(MODEL_NAME) or {}).get(
                "required_effective_config", {}).get("device") != str(execution_device)
        ):
            raise ValueError("tabm_local_execution_contract_invalid")
        validate_release_training_dataset_binding(contract, payload.get("dataset_snapshot"))
    t0 = time.time()
    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")

    version = str(payload.get("output_model_version") or _version())
    epochs = int(payload.get("epochs") or DEFAULT_EPOCHS)
    batch_size = int(payload.get("batch_size") or DEFAULT_BATCH_SIZE)
    eval_batch_size = int(payload.get("eval_batch_size") or min(batch_size, 1024))
    lr = float(payload.get("lr") or DEFAULT_LR)
    weight_decay = float(payload.get("weight_decay") or DEFAULT_WEIGHT_DECAY)
    from .deployment_refit import requested, validate_full_history, row_limit
    full_fit = requested(payload)
    max_rows = row_limit(payload, full_fit=full_fit, default=DEFAULT_MAX_ROWS)
    standardization_clip = float(
        payload.get("standardization_clip")
        if payload.get("standardization_clip") is not None
        else DEFAULT_STANDARDIZATION_CLIP
    )
    seed = int(payload.get("seed") or 42)
    reproducibility = configure_training_reproducibility(seed)

    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    payload.setdefault("batch_count", int(payload.get("batch_count") or DEFAULT_BATCH_COUNT))
    from . import research_arms
    research = research_arms.spec_of(payload)  # None on every formal run
    scale_fallback = research_arms.scale_fallback_mode(payload)
    if research is None and scale_fallback is not None:
        raise ValueError("tabm_research_option_outside_research_arm")
    if research is not None and (market_conditioner is not None or full_fit or generation_mode != "purged_oof"):
        raise ValueError("research_arm_requires_purged_oof_fold")

    # A market challenger (or research arm) container runs one fold after another on one sealed prep:
    # build its dataset once.
    dataset = (load_tabular_dataset(payload) if market_conditioner is None and research is None
               else load_tabular_dataset_reused(payload))
    transform = research_arms.data_transform(payload)
    research_transform_receipt = None
    if transform is not None:  # data-side research arm, right after the prep load (as apply_block)
        arrays = transform(dict(X=dataset.X, target_returns=dataset.target_returns, dates=dataset.dates,
                                sectors=dataset.sectors, symbols=dataset.symbols, markets=dataset.markets,
                                label_known_dates=dataset.label_known_dates,
                                feature_names=list(dataset.feature_names)), payload=payload)
        (dataset.X, dataset.target_returns, dataset.dates, dataset.sectors, dataset.symbols, dataset.markets,
         dataset.label_known_dates) = (arrays[key] for key in (
            "X", "target_returns", "dates", "sectors", "symbols", "markets", "label_known_dates"))
        dataset.feature_names, research_transform_receipt = list(arrays["feature_names"]), arrays.get("receipt")
    feature_semantic = payload_semantic(payload)
    if (feature_semantic == FEATURE131_SEMANTIC and list(dataset.feature_names) != list(FEATURES131)
            and research_transform_receipt is None):
        raise ValueError("formal131_training_inventory_mismatch")
    base_finite = None
    if market_conditioner is not None:
        from .market_conditioner import apply_block
        # The champion's row set: market columns may be NaN by contract and go to _robust_standardize.
        base_finite = np.isfinite(dataset.X).all(axis=1)
        dataset.X, dataset.feature_names, receipt = apply_block(
            dataset.X, dataset.dates, dataset.feature_names, market_conditioner["conditioner"])
        market_conditioner = {**market_conditioner, "receipt": receipt}
    dataset.y = recompute_global_cross_sectional_rank(
        dataset.target_returns,
        dataset.dates,
        dataset.markets,
    )
    from .full_fit_scope import row_mask
    finite_x = np.isfinite(dataset.X).all(axis=1) if base_finite is None else base_finite
    finite_mask = (np.isfinite(dataset.y) & np.isfinite(dataset.target_returns) & finite_x
                   & row_mask(payload, dataset.dates, dataset.label_known_dates))
    x_raw = np.asarray(dataset.X[finite_mask], dtype=np.float32)
    y = np.clip(np.asarray(dataset.y[finite_mask], dtype=np.float32).reshape(-1), 0.0, 1.0)
    target_returns = np.asarray(dataset.target_returns[finite_mask], dtype=np.float32).reshape(-1)
    dates = np.asarray(dataset.dates[finite_mask]).astype(str)
    sectors = np.asarray(dataset.sectors[finite_mask]).astype(str)
    symbols = np.asarray(dataset.symbols[finite_mask]).astype(str)
    markets = np.asarray(dataset.markets[finite_mask]).astype(str)
    label_known_dates = np.asarray(dataset.label_known_dates[finite_mask]).astype(str)
    if market_conditioner is not None:
        # Copied above. The reused prep stays resident for the next fold, so free this fold's arm matrix now.
        dataset.X = dataset.y = None
    if len(y) < 1000:
        raise ValueError(f"TabM training requires at least 1000 finite rows, got {len(y)}")
    gcs_prefix = str(payload.get("gcs_prefix") or payload.get("data_slice", {}).get("gcs_prefix") or "universal").strip().rstrip("/")
    prep_lineage = collect_prep_lineage(
        bucket,
        gcs_prefix=gcs_prefix,
        batch_count=int(payload.get("batch_count") or DEFAULT_BATCH_COUNT),
        feature_names=dataset.feature_names,
        rows=len(y),
        dates=dates,
    )
    prep_freshness = (
        validate_prep_lineage_for_registration(
            prep_lineage,
            as_of_date=payload.get("as_of_date") or payload.get("run_date"),
            max_stale_days=payload.get("max_prep_stale_days"),
            label_horizon_days=payload.get("label_horizon_days"),
        )
        if str(payload.get("candidate_type") or "") == "oof_full_fit_release"
        and dataset.source.startswith("gs://")
        and gcs_prefix == "universal"
        and payload.get("disable_stale_prep_guard") is not True
        else {"status": "skipped"}
    )

    explicit_ranges = all(payload.get(key) for key in ("train_start", "train_end", "test_start", "test_end"))
    if explicit_ranges:
        from .purged_cv import purged_explicit_walk_forward_indices

        train_idx, test_idx, split_meta = purged_explicit_walk_forward_indices(
            dates,
            train_start=str(payload["train_start"]),
            train_end=str(payload["train_end"]),
            test_start=str(payload["test_start"]),
            test_end=str(payload["test_end"]),
            label_horizon_days=int(payload.get("label_horizon_days") or 5),
            label_known_dates=label_known_dates,
        )
        split_meta = {
            **split_meta,
            "train_range": split_meta["effective_train_range"],
            "validation_range": split_meta["test_range"],
        }
    else:
        train_idx, test_idx, split_meta = _date_split(
            dates,
            test_ratio=float(payload.get("test_ratio") or 0.2),
            embargo_dates=int(payload.get("embargo_dates") or 10),
        )
    deployment_fit = None
    if full_fit:
        deployment_fit = validate_full_history(
            signal_dates=dates, label_known_dates=label_known_dates,
            cutoff=payload.get("as_of_date") or payload.get("run_date"),
        )
        from .full_fit_scope import bounds
        deployment_fit["input_scope"] = bounds(payload)
        if 0 < max_rows < len(y):
            raise ValueError("deployment_refit_row_truncation_forbidden")
    # Card #195 D: holdout validation fit uses the same 120k cap as folds (no production gate reads
    # full-fit TabM holdout IC; outer-OOF supplies promotion evidence), while full_refit below
    # always fits on 100% of admitted history.
    holdout_max_rows = DEFAULT_MAX_ROWS if full_fit else max_rows
    train_fit_idx = _subsample_indices(train_idx, max_rows=holdout_max_rows)
    scale_fallback_report: dict = {}
    x, medians, scales = _robust_standardize(x_raw[train_fit_idx], x_raw, clip_value=standardization_clip,
                                             scale_fallback=scale_fallback, fallback_report=scale_fallback_report)

    import torch

    if research_device is not None and (
        generation_mode not in {"purged_oof", "local_full_fit"}
        or payload.get("candidate_type") == "oof_full_fit_release"
        or payload.get("release_training_contract") is not None
    ):
        raise ValueError("research_device_requires_unreleased_training")
    device = execution_device if execution_device is not None else (
        research_device if research_device is not None else torch.device("cuda" if torch.cuda.is_available() else "cpu")
    )
    def fit_model(fit_x, fit_indices):
        model = _build_tabm_ranker(x.shape[1]).to(device)
        optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)
        x_train = torch.tensor(fit_x[fit_indices], dtype=torch.float32)
        y_train = torch.tensor(y[fit_indices], dtype=torch.float32)
        loader = torch.utils.data.DataLoader(
            _RowBatches(x_train, y_train),
            batch_size=batch_size,
            shuffle=True,
            collate_fn=_as_batch,
        )
        train_losses: list[float] = []
        model.train()
        for _epoch in range(max(1, epochs)):
            losses: list[float] = []
            for xb, yb in loader:
                xb = xb.to(device)
                yb = yb.to(device)
                optimizer.zero_grad(set_to_none=True)
                loss = member_loss(_tabm_forward(model, xb), yb)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=3.0)
                optimizer.step()
                losses.append(float(loss.detach().cpu().item()))
            train_losses.append(round(float(np.mean(losses)), 6) if losses else 0.0)
            if research_device is not None or execution_device is not None:
                print(f"[TabMTrain] epoch={_epoch + 1}/{epochs} loss={train_losses[-1]} device={device}", flush=True)
        return model, train_losses

    # Wall-clock only: these reads never touch RNG state, inputs or the persisted artifact.
    stage_timings: dict[str, float] = {"load_s": round(time.time() - t0, 3)}
    print(f"[TabMTrain] stage=load rows={len(y)} elapsed_s={stage_timings['load_s']}", flush=True)
    stage_t0 = time.time()
    model, train_losses = fit_model(x, train_fit_idx)
    stage_timings["holdout_fit_s"] = round(time.time() - stage_t0, 3)
    print(f"[TabMTrain] stage=holdout_fit rows={len(train_fit_idx)} elapsed_s={stage_timings['holdout_fit_s']}", flush=True)

    stage_t0 = time.time()  # holdout_predict covers prediction plus its fold metrics / CPCV evidence
    pred = _predict_tabm_batches(model, x[test_idx], batch_size=eval_batch_size, device=device)
    y_test = y[test_idx]
    fold_metrics = _date_fold_metrics(dates[test_idx], pred, y_test)
    model_cpcv = build_model_cpcv_evidence(
        model=MODEL_NAME,
        fold_metrics=fold_metrics,
        policy=payload.get("model_cpcv_policy") or None,
        family="tabular_neural",
        coverage_mode="date_symbol_panel",
    )
    metrics = {
        "oos_ic": round(_finite(rank_ic(pred, y_test)), 6),
        "direction_accuracy": round(_finite(direction_accuracy(pred - 0.5, y_test - 0.5)), 6),
        "samples": int(len(y_test)),
        "pred_std": round(float(np.std(pred)), 6),
        "loss_first": train_losses[0] if train_losses else None,
        "loss_last": train_losses[-1] if train_losses else None,
        "model_cpcv_decision": model_cpcv.get("decision"),
    }
    stage_timings["holdout_predict_s"] = round(time.time() - stage_t0, 3)
    print(f"[TabMTrain] stage=holdout_predict rows={len(test_idx)} elapsed_s={stage_timings['holdout_predict_s']}", flush=True)

    fitted_rows = len(train_fit_idx)
    if deployment_fit is not None:
        # OOS predictions/metrics above remain exclusively from the validation model.
        stage_t0 = time.time()
        configure_training_reproducibility(seed)
        x, medians, scales = _robust_standardize(x_raw, x_raw, clip_value=standardization_clip)
        model, deployment_losses = fit_model(x, np.arange(len(y)))
        fitted_rows = len(y)
        deployment_fit.update(performed=True, epochs=epochs, loss_history=deployment_losses)
        stage_timings["full_refit_s"] = round(time.time() - stage_t0, 3)
        print(f"[TabMTrain] stage=full_refit rows={len(y)} elapsed_s={stage_timings['full_refit_s']}", flush=True)

    # A released market-conditioner challenger is its own model (app.market_conditioner_release):
    # attestation, metadata model_name and artifact folder carry the alias; a fold keeps TabM's.
    release_alias = (market_conditioner or {}).get("alias") if market_conditioner and generation_mode != "purged_oof" else None
    artifact_model = release_alias or MODEL_NAME
    trained_at = datetime.now(timezone.utc).isoformat()
    training_params = {
        "epochs": epochs,
        "batch_size": batch_size,
        "lr": lr,
        "weight_decay": weight_decay,
        "standardization_clip": standardization_clip,
        "device": str(device),
        "seed": seed,
        "reproducibility": reproducibility,
        "output_contract": MEMBER_CONTRACT,
    }
    training_config_attestation = build_model_training_config_attestation(
        artifact_model,
        payload,
        {
            **training_params,
            "feature_names": dataset.feature_names,
            "validation_split": split_meta,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        },
    )
    architecture = {
        "type": "tabm",
        "n_features": int(x.shape[1]),
    }
    metadata = attach_prep_lineage_aliases({
        "schema_version": "tabm_formal_artifact_v2",
        "artifact_schema": "torch_tabm_ranker_v2",
        "output_contract": MEMBER_CONTRACT,
        "version": version,
        "model_name": artifact_model,
        "model_type": "tabular_neural_tabm",
        "family": "tabular_neural",
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "batch_local_target_rank_used_for_training": False,
        "trained_at": trained_at,
        "feature_names": dataset.feature_names,
        "feature_count": len(dataset.feature_names),
        "feature_medians": {name: float(medians[i]) for i, name in enumerate(dataset.feature_names)},
        "feature_standardization": {
            "method": "robust_median_iqr",
            "medians": [float(value) for value in medians.tolist()],
            "scales": [float(value) for value in scales.tolist()],
            "clip_value": standardization_clip,
            **({"scale_fallback": scale_fallback_report} if scale_fallback is not None else {}),
        },
        "architecture": architecture,
        "output_transform": "sigmoid",
        "metrics": metrics,
        "model_cpcv": model_cpcv,
        "oos_ic": metrics["oos_ic"],
        "direction_accuracy": metrics["direction_accuracy"],
        "train_range": deployment_fit["train_range"] if deployment_fit else split_meta["train_range"],
        "validation_train_range": split_meta["train_range"],
        "deployment_fit": deployment_fit,
        "validation_range": split_meta["validation_range"],
        "validation_split": split_meta,
        "sample_count": int(fitted_rows),
        "validation_train_sample_count": int(len(train_fit_idx)),
        "validation_sample_count": int(len(test_idx)),
        "dataset_snapshot": {
            "source": dataset.source,
            "batch_count": int(payload.get("batch_count") or DEFAULT_BATCH_COUNT),
            "max_rows": max_rows,
            "prep_lineage": prep_lineage,
            "prep_freshness": prep_freshness,
        },
        **build_model_feature_policy_metadata(
            MODEL_NAME,
            dataset.feature_names,
            selection_evidence={"selection_method": "governed_full_feature_contract"},
            feature_release_mode=payload.get("feature_release_mode") or payload.get("candidate_type"),
        ),
        **({"model_training_config_attestation": training_config_attestation} if training_config_attestation else {}),
        "training_params": training_params,
        "market_lanes": sorted({str(value) for value in sectors.tolist()})[:20],
        **({"research_arm": {**research, "data_transform_receipt": research_transform_receipt}}
           if research is not None else {}),
    }, prep_lineage)
    stage_t0 = time.time()
    if release_alias:
        from .market_conditioner_release import artifact_conditioner_metadata
        metadata["market_conditioner"] = artifact_conditioner_metadata(market_conditioner)
    saved = (_save_artifact(bucket=bucket, model=model.cpu(), version=version, metadata=metadata,
                            folder=artifact_model.lower()) if research is None else
             _save_artifact(bucket=bucket, model=model.cpu(), version=version, metadata=metadata,
                            root=research_arms.artifact_folder(payload, ""), folder="fold"))
    oof_artifact = None
    if generation_mode == "purged_oof":
        from .oof_lineage import save_oof_prediction_artifact

        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=feature_semantic,
            bucket=bucket,
            gcs_prefix=research_arms.oof_output_prefix(payload, gcs_prefix),
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=(market_conditioner or {}).get("alias") or research_arms.oof_model_name(payload, MODEL_NAME),
            artifact_version=version,
            raw_scores=pred,
            targets=target_returns[test_idx],
            dates=dates[test_idx],
            symbols=symbols[test_idx],
            markets=markets[test_idx],
            label_known_dates=label_known_dates[test_idx],
            split_metadata=({**split_meta, "market_conditioner": market_conditioner["receipt"]}
                            if market_conditioner is not None else split_meta),
        )
    stage_timings["save_s"] = round(time.time() - stage_t0, 3)
    print(f"[TabMTrain] stage=save path={saved['artifact_path']} elapsed_s={stage_timings['save_s']}", flush=True)
    return {
        "status": "ok",
        "model": artifact_model,
        "version": version,
        "artifact_path": saved["artifact_path"],
        "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"],
        "metadata": saved["metadata"],
        "metrics": saved["metadata"]["metrics"],
        "model_cpcv": saved["metadata"]["model_cpcv"],
        "ic_tracking": {
            artifact_model: {
                "oos_ic": saved["metadata"]["oos_ic"],
                "oos_samples": saved["metadata"]["validation_sample_count"],
                "passed": float(saved["metadata"]["oos_ic"] or 0.0) > 0.0,
                "source": "tabm_date_panel_oos",
                "model_cpcv": saved["metadata"]["model_cpcv"],
            },
        },
        "oos_ic": saved["metadata"]["oos_ic"],
        "train_samples": int(fitted_rows),
        "validation_samples": int(len(test_idx)),
        "feature_count": len(dataset.feature_names),

        "oof_artifact": oof_artifact,
        "stage_timings": stage_timings,
        "elapsed_s": round(time.time() - t0, 3),
        **({"market_conditioner": market_conditioner["receipt"]} if market_conditioner is not None else {}),
    }
