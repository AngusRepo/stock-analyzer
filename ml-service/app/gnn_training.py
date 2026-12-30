"""Formal GraphSAGE artifact training for the GNN alpha family.

The serving runtime scores a full candidate universe with a GraphSAGE model and
batch-built price-correlation edges. This trainer produces the compatible
``.pt`` payload from real universal prep batches and updates model_pool.json only
after the artifact has been written to GCS.
"""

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

from .model_store import _get_bucket
from .gcs_batch_io import download_existing_blobs
from .features import FEATURE_SEMANTIC_VERSION
from .gnn_graph_contract import GNN_GRAPH_SEMANTIC_VERSION, build_feature_sector_edge_index
from .gnn_seed_ensemble import (
    DEFAULT_GNN_BASE_SEED,
    DEFAULT_GNN_N_SEEDS,
    GNN_ARTIFACT_SCHEMA_V2,
    GNN_SEED_AGGREGATION,
    build_gnn_seed_checkpoint_payload,
    gnn_seed_schedule,
    predict_gnn_models_scores,
    validate_gnn_n_seeds,
)
from .prep_lineage import (
    attach_prep_lineage_aliases,
    collect_prep_lineage,
    validate_prep_lineage_for_registration,
)
from .model_validation import build_model_cpcv_evidence

from .target_rank_scope import GLOBAL_CROSS_SECTIONAL_RANK_VERSION, recompute_global_cross_sectional_rank
from .training_policy import (
    MARKET_CONDITIONER_RELEASE_MODE,
    build_model_feature_policy_metadata,
    build_model_training_config_attestation,
)
from .training_reproducibility import configure_training_reproducibility
from .sequence_training import SEQUENCE_RETURN_SEMANTIC_VERSION

MODEL_NAME = "GNN"
DEFAULT_BATCH_COUNT = 5
DEFAULT_EPOCHS = 36
DEFAULT_HIDDEN_DIM = 64
DEFAULT_DROPOUT = 0.12
DEFAULT_LR = 0.003
DEFAULT_WEIGHT_DECAY = 1e-4
DEFAULT_MAX_TRAIN_DATES_PER_EPOCH = 120
DEFAULT_EDGE_TOP_K = 8
DEFAULT_EDGE_THRESHOLD = 0.25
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


def _average_rank(values: np.ndarray) -> np.ndarray:
    array = np.asarray(values, dtype=float)
    order = np.argsort(array, kind="mergesort")
    ranks = np.empty(len(array), dtype=float)
    start = 0
    while start < len(array):
        end = start + 1
        while end < len(array) and array[order[end]] == array[order[start]]:
            end += 1
        ranks[order[start:end]] = (start + end - 1) / 2.0
        start = end
    return ranks


def _spearman(x: np.ndarray, y: np.ndarray) -> float:
    if len(x) < 10:
        return 0.0
    xr = _average_rank(x)
    yr = _average_rank(y)
    if np.std(xr) < 1e-10 or np.std(yr) < 1e-10:
        return 0.0
    value = float(np.corrcoef(xr, yr)[0, 1])
    return 0.0 if not math.isfinite(value) else value


def _load_npz_batches(bucket, *, gcs_prefix: str, batch_count: int) -> tuple[
    np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, dict
]:
    all_x: list[np.ndarray] = []
    all_y: list[np.ndarray] = []
    all_target_returns: list[np.ndarray] = []
    all_dates: list[np.ndarray] = []
    all_sectors: list[np.ndarray] = []
    all_symbols: list[np.ndarray] = []
    all_markets: list[np.ndarray] = []
    all_label_known_dates: list[np.ndarray] = []
    io_report = {"prep_objects": 0, "prep_bytes": 0}
    keys = [
        f"{gcs_prefix}/prep/batch_{idx}.npz"
        for idx in range(max(1, int(batch_count)))
    ]
    for key, raw in download_existing_blobs(bucket, keys, max_workers=4):
        if raw is None:
            continue
        io_report["prep_objects"] += 1
        io_report["prep_bytes"] += len(raw)
        data = np.load(io.BytesIO(raw), allow_pickle=True)
        all_x.append(np.asarray(data["X"], dtype=np.float32))
        all_y.append(np.asarray(data["y"], dtype=np.float32).reshape(-1))
        all_target_returns.append(np.asarray(data["target_returns"] if "target_returns" in data.files else data["y"], dtype=np.float32).reshape(-1))
        all_dates.append(np.asarray(data["dates"]).astype(str).reshape(-1))
        sectors = data["sectors"] if "sectors" in data.files else np.array(["unknown"] * len(data["X"]), dtype=object)
        all_sectors.append(np.asarray(sectors).astype(str).reshape(-1))
        all_symbols.append(np.asarray(data["symbols"] if "symbols" in data.files else [""] * len(data["X"])).astype(str).reshape(-1))
        all_markets.append(np.asarray(data["markets"] if "markets" in data.files else ["TW"] * len(data["X"])).astype(str).reshape(-1))
        all_label_known_dates.append(np.asarray(data["label_known_dates"] if "label_known_dates" in data.files else [""] * len(data["X"])).astype(str).reshape(-1))
    if not all_x:
        raise ValueError(f"No prep batches found at {gcs_prefix}/prep/batch_*.npz")
    x = np.concatenate(all_x, axis=0)
    y = np.concatenate(all_y, axis=0)
    target_returns = np.concatenate(all_target_returns, axis=0)
    dates = np.concatenate(all_dates, axis=0)
    sectors = np.concatenate(all_sectors, axis=0)
    symbols = np.concatenate(all_symbols, axis=0)
    markets = np.concatenate(all_markets, axis=0)
    label_known_dates = np.concatenate(all_label_known_dates, axis=0)
    if not (len(x) == len(y) == len(target_returns) == len(dates) == len(sectors) == len(symbols) == len(markets) == len(label_known_dates)):
        raise ValueError("GNN prep arrays are not aligned")
    return x, y, target_returns, dates, sectors, symbols, markets, label_known_dates, io_report


def _load_feature_names(bucket, *, gcs_prefix: str, n_features: int) -> list[str]:
    blob = bucket.blob(f"{gcs_prefix}/prep/feature_names.json")
    if not blob.exists():
        return [f"f{i}" for i in range(n_features)]
    names = json.loads(blob.download_as_text())
    if not isinstance(names, list) or len(names) != n_features:
        raise ValueError(f"feature_names width mismatch: names={len(names) if isinstance(names, list) else 'invalid'} X={n_features}")
    return [str(name) for name in names]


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
    x_scaled = np.nan_to_num((x_all - medians.reshape(1, -1)) / scales.reshape(1, -1), nan=0.0, posinf=0.0, neginf=0.0)
    if clip_value is not None and float(clip_value) > 0:
        x_scaled = np.clip(x_scaled, -float(clip_value), float(clip_value))
    return x_scaled.astype(np.float32), medians, scales


def _date_split(dates: np.ndarray, *, test_ratio: float = 0.2, embargo_dates: int = 10) -> tuple[np.ndarray, np.ndarray, dict]:
    unique_dates = np.asarray(sorted({str(date) for date in dates if str(date)}))
    if len(unique_dates) < 60:
        raise ValueError(f"Not enough unique dates for GNN train/test split: {len(unique_dates)}")
    test_count = max(20, int(len(unique_dates) * float(test_ratio)))
    split_at = max(1, len(unique_dates) - test_count)
    train_end = max(1, split_at - max(0, int(embargo_dates)))
    train_dates = set(unique_dates[:train_end])
    test_dates = set(unique_dates[split_at:])
    train_idx = np.asarray([i for i, date in enumerate(dates) if str(date) in train_dates], dtype=np.int64)
    test_idx = np.asarray([i for i, date in enumerate(dates) if str(date) in test_dates], dtype=np.int64)
    if len(train_idx) < 500 or len(test_idx) < 100:
        raise ValueError(f"Insufficient GNN split rows: train={len(train_idx)} test={len(test_idx)}")
    return train_idx, test_idx, {
        "method": "date_holdout_with_embargo",
        "unique_dates": int(len(unique_dates)),
        "embargo_dates": int(embargo_dates),
        "train_range": [str(unique_dates[0]), str(unique_dates[train_end - 1])],
        "validation_range": [str(unique_dates[split_at]), str(unique_dates[-1])],
        "train_dates": int(len(train_dates)),
        "validation_dates": int(len(test_dates)),
    }


def _group_by_date(indices: np.ndarray, dates: np.ndarray) -> list[np.ndarray]:
    groups: dict[str, list[int]] = {}
    for idx in indices.tolist():
        groups.setdefault(str(dates[idx]), []).append(int(idx))
    return [np.asarray(values, dtype=np.int64) for _date, values in sorted(groups.items()) if len(values) >= 2]


def _feature_edge_index(x_date: np.ndarray, sectors: np.ndarray, *, top_k: int, threshold: float) -> np.ndarray:
    edge_index, _report = build_feature_sector_edge_index(
        x_date,
        sectors,
        top_k=top_k,
        threshold=threshold,
    )
    return edge_index


def _build_graph_snapshots(
    groups: list[np.ndarray],
    *,
    x: np.ndarray,
    sectors: np.ndarray,
    top_k: int,
    threshold: float,
) -> tuple[list[tuple[np.ndarray, np.ndarray]], dict[str, int]]:
    """Build immutable date graphs once for reuse across epochs and evaluation."""

    snapshots: list[tuple[np.ndarray, np.ndarray]] = []
    edge_count = 0
    node_count = 0
    for idx in groups:
        edge_index = _feature_edge_index(x[idx], sectors[idx], top_k=top_k, threshold=threshold)
        snapshots.append((idx, edge_index))
        node_count += int(len(idx))
        edge_count += int(edge_index.shape[1]) if edge_index.ndim == 2 else 0
    return snapshots, {
        "snapshot_count": len(snapshots),
        "node_count": node_count,
        "edge_count": edge_count,
    }


def _build_model(*, n_features: int, hidden_dim: int, dropout: float, conv2_activation: str = "relu"):
    import torch.nn as nn
    import torch.nn.functional as F
    from torch_geometric.nn import SAGEConv

    if conv2_activation not in ("relu", "leaky_relu_0.01"):
        raise ValueError(f"gnn_conv2_activation_invalid:{conv2_activation}")
    leaky = conv2_activation == "leaky_relu_0.01"

    class GraphSAGERankModel(nn.Module):
        def __init__(self):
            super().__init__()
            self.conv1 = SAGEConv(n_features, hidden_dim)
            self.conv2 = SAGEConv(hidden_dim, hidden_dim)
            self.dropout = nn.Dropout(dropout)
            self.head = nn.Linear(hidden_dim, 1)

        def forward(self, x, edge_index):
            h = self.conv1(x, edge_index).relu()
            h = self.dropout(h)
            h = self.conv2(h, edge_index)
            # C28-10: leaky conv2 only when the payload asks for it (research arm); relu stays the default.
            h = F.leaky_relu(h, 0.01) if leaky else h.relu()
            return self.head(h).reshape(-1)

    return GraphSAGERankModel()


TIE_GUARD_MIN_SHARE = 0.01
TIE_GUARD_MIN_ROWS = 20
TIE_GUARD_ATOL = 1e-7  # a few float32 ulps near 0.5; CPU sigmoid can split one logit by 1 ulp


def _max_same_value_rows(pred: np.ndarray) -> int:
    """Largest block of scores that differ from their sorted neighbour by <= TIE_GUARD_ATOL."""
    if not len(pred):
        return 0
    ordered = np.sort(np.asarray(pred, dtype=np.float64))
    starts = np.flatnonzero(np.diff(ordered) > TIE_GUARD_ATOL) + 1
    return int(np.diff(np.concatenate(([0], starts, [len(ordered)]))).max())


def _evaluate(
    model,
    *,
    groups: list[np.ndarray],
    x: np.ndarray,
    y: np.ndarray,
    sectors: np.ndarray,
    device,
    top_k: int,
    threshold: float,
    graph_snapshots: list[tuple[np.ndarray, np.ndarray]] | None = None,
    include_predictions: bool = False,
    dates: np.ndarray | None = None,
) -> dict:
    """Score graph snapshots with one model or a sequence of seed models.

    When multiple seed models are provided, raw sigmoid outputs are averaged
    before all downstream IC/OOF/tie metrics, and per-seed cross-sectional
    standard deviation is recorded for metadata reporting.

    C28-09 (report only): also counts rows whose conv2 output is all <= 0
    and the largest same-score block per date. Neither changes any prediction.
    """
    import torch

    models = list(model) if isinstance(model, (list, tuple)) else [model]
    if not models:
        raise ValueError("gnn_evaluate_requires_at_least_one_model")
    for m in models:
        m.eval()
    dead_rows: list[int] = []
    tie_days: list[dict[str, Any]] = []
    hooks = []
    for m in models:
        if isinstance(getattr(m, "conv2", None), torch.nn.Module):
            hooks.append(
                m.conv2.register_forward_hook(
                    lambda _module, _inputs, out: dead_rows.append(int((out <= 0).all(dim=-1).sum().item()))
                )
            )
    all_pred: list[np.ndarray] = []
    all_y: list[np.ndarray] = []
    daily_ics: list[float] = []
    fold_metrics: list[dict[str, Any]] = []
    all_indices: list[np.ndarray] = []
    per_seed_daily_stds: list[list[float]] = [[] for _ in models]
    try:
        with torch.no_grad():
            snapshots = graph_snapshots
            if snapshots is None:
                snapshots, _report = _build_graph_snapshots(
                    groups,
                    x=x,
                    sectors=sectors,
                    top_k=top_k,
                    threshold=threshold,
                )
            for fold_idx, (idx, edge_np) in enumerate(snapshots, start=1):
                xb = torch.tensor(x[idx], dtype=torch.float32, device=device)
                yb = y[idx]
                edge = torch.tensor(edge_np, dtype=torch.long, device=device)
                pred, per_seed = predict_gnn_models_scores(models, xb, edge, apply_sigmoid=True)
                for seed_idx, seed_pred in enumerate(per_seed):
                    per_seed_daily_stds[seed_idx].append(float(np.std(seed_pred)) if len(seed_pred) else 0.0)
                all_pred.append(pred)
                all_y.append(np.asarray(yb, dtype=np.float32).reshape(-1))
                all_indices.append(np.asarray(idx, dtype=np.int64).reshape(-1))
                ic = _spearman(pred, yb)
                daily_ics.append(ic)
                fold_metrics.append({
                    "fold_id": f"graph_snapshot_{fold_idx}",
                    "oos_ic": ic,
                    "test_rows": int(len(idx)),
                    "coverage": 1.0 if len(idx) else 0.0,
                    "node_coverage": 1.0 if len(idx) else 0.0,
                    "edge_count": int(edge_np.shape[1]) if edge_np.ndim == 2 else 0,
                })
                max_same = _max_same_value_rows(pred)
                tie_days.append({
                    "signal_date": str(dates[idx[0]]) if dates is not None and len(idx) else f"graph_snapshot_{fold_idx}",
                    "rows": int(len(pred)),
                    "max_same_value_rows": max_same,
                    "max_same_value_share": round(max_same / len(pred), 6) if len(pred) else 0.0,
                })
    finally:
        for hook in hooks:
            hook.remove()
    pred_all = np.concatenate(all_pred) if all_pred else np.asarray([], dtype=float)
    y_all = np.concatenate(all_y) if all_y else np.asarray([], dtype=float)
    per_seed_cs_std = [
        round(float(np.mean(stds)), 6) if stds else 0.0
        for stds in per_seed_daily_stds
    ]
    dead_denom = len(pred_all) * len(hooks)
    result = {
        "oos_ic": round(_spearman(pred_all, y_all), 6),
        "daily_ic_mean": round(float(np.mean(daily_ics)), 6) if daily_ics else 0.0,
        "daily_ic_count": len(daily_ics),
        "samples": int(len(y_all)),
        "pred_std": round(float(np.std(pred_all)), 6) if len(pred_all) else 0.0,
        "per_seed_cross_sectional_std": per_seed_cs_std,
        "fold_metrics": fold_metrics,
        "dead_zone_share": round(sum(dead_rows) / dead_denom, 6) if hooks and dead_denom else None,
        "daily_max_same_value": {
            "threshold_share": TIE_GUARD_MIN_SHARE,
            "threshold_rows": TIE_GUARD_MIN_ROWS,
            "max_share": max((d["max_same_value_share"] for d in tie_days), default=0.0),
            "flagged_days": [d for d in tie_days
                             if d["max_same_value_share"] > TIE_GUARD_MIN_SHARE and d["max_same_value_rows"] >= TIE_GUARD_MIN_ROWS],
        },
    }
    if include_predictions:
        result["_predictions"] = pred_all
        result["_indices"] = np.concatenate(all_indices) if all_indices else np.asarray([], dtype=np.int64)
    return result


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


def _save_artifact(
    *,
    bucket,
    models_by_seed: list[tuple[int, int, Any]],
    version: str,
    metadata: dict,
    folder: str = "universal/gnn",
) -> dict:
    import torch

    artifact_path = f"{folder}/{version}.pt"
    metadata_path = f"{folder}/metadata_{version}.json"
    clean_metadata = _json_native_clone(metadata)
    clean_architecture = _json_native_clone(metadata["architecture"])
    payload = build_gnn_seed_checkpoint_payload(
        seed_entries=[(seed_k, seed_val, model.state_dict()) for seed_k, seed_val, model in models_by_seed],
        architecture=clean_architecture,
        metadata=clean_metadata,
    )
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


def train_graphsage_universal(payload: dict | None = None) -> dict[str, Any]:
    payload = dict(payload or {})
    t0 = time.time()
    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")

    gcs_prefix = str(payload.get("gcs_prefix") or "universal").strip().rstrip("/")
    batch_count = int(payload.get("batch_count") or DEFAULT_BATCH_COUNT)
    version = str(payload.get("output_model_version") or _version())
    epochs = int(payload.get("epochs") or DEFAULT_EPOCHS)
    hidden_dim = int(payload.get("hidden_dim") or DEFAULT_HIDDEN_DIM)
    dropout = float(payload.get("dropout") if payload.get("dropout") is not None else DEFAULT_DROPOUT)
    lr = float(payload.get("lr") or DEFAULT_LR)
    weight_decay = float(payload.get("weight_decay") or DEFAULT_WEIGHT_DECAY)
    max_train_dates_per_epoch = int(payload.get("max_train_dates_per_epoch") or DEFAULT_MAX_TRAIN_DATES_PER_EPOCH)
    edge_top_k = int(payload.get("edge_top_k") or DEFAULT_EDGE_TOP_K)
    edge_threshold = float(payload.get("edge_threshold") if payload.get("edge_threshold") is not None else DEFAULT_EDGE_THRESHOLD)
    standardization_clip = float(
        payload.get("standardization_clip")
        if payload.get("standardization_clip") is not None
        else DEFAULT_STANDARDIZATION_CLIP
    )
    # Payload `seed` (default 42) is the base seed for the 3-seed schedule:
    # seed_k = base_seed + window_id + 1000 * k (k=0,1,2; full-fit uses window_id=0).
    base_seed = int(payload.get("seed") if payload.get("seed") is not None else DEFAULT_GNN_BASE_SEED)
    n_seeds = validate_gnn_n_seeds(
        payload.get("n_seeds") if payload.get("n_seeds") is not None else DEFAULT_GNN_N_SEEDS
    )
    from . import research_arms
    research = research_arms.spec_of(payload)  # None on every formal run
    conv2_activation = research_arms.gnn_conv2_activation(payload)
    scale_fallback = research_arms.scale_fallback_mode(payload)
    if research is None and (conv2_activation != "relu" or scale_fallback is not None):
        raise ValueError("gnn_research_option_outside_research_arm")

    generation_mode = str(payload.get("generation_mode") or "native").strip().lower()
    from .deployment_refit import requested, validate_full_history
    full_fit = requested(payload)
    if research is not None and (full_fit or generation_mode != "purged_oof"):
        raise ValueError("research_arm_requires_purged_oof_fold")
    window_id = 0 if full_fit else int(payload.get("window_id") or 0)
    seeds = gnn_seed_schedule(window_id, n_seeds=n_seeds, base_seed=base_seed)
    # Record k=0 seed and reproducibility (matching MASTER) so full-fit (window_id=0)
    # attests seed=42 and reproducibility.seed=42 rather than the last seed (2042).
    seed = seeds[0]
    reproducibility = configure_training_reproducibility(seed)
    stage_timings: dict[str, float] = {}
    stage_t0 = time.time()
    x_raw, batch_local_y, target_returns, dates, sectors, symbols, markets, label_known_dates, io_report = _load_npz_batches(
        bucket,
        gcs_prefix=gcs_prefix,
        batch_count=batch_count,
    )
    if len(batch_local_y) != len(target_returns):
        raise ValueError("prep_batch_rank_alignment_incomplete")
    feature_names = _load_feature_names(bucket, gcs_prefix=gcs_prefix, n_features=x_raw.shape[1])
    transform = research_arms.data_transform(payload)
    research_transform_receipt = None
    if transform is not None:  # data-side research arm, right after the prep load (as apply_block)
        arrays = transform(dict(X=x_raw, target_returns=target_returns, dates=dates, sectors=sectors,
                                symbols=symbols, markets=markets, label_known_dates=label_known_dates,
                                feature_names=list(feature_names)), payload=payload)
        x_raw, target_returns, dates, sectors, symbols, markets, label_known_dates = (arrays[key] for key in (
            "X", "target_returns", "dates", "sectors", "symbols", "markets", "label_known_dates"))
        feature_names, research_transform_receipt = list(arrays["feature_names"]), arrays.get("receipt")
    y = recompute_global_cross_sectional_rank(target_returns, dates, markets)
    stage_timings["load_batches_s"] = round(time.time() - stage_t0, 3)
    print(
        f"[GNNTrain] loaded rows={len(y)} features={x_raw.shape[1]} "
        f"batches={batch_count} elapsed_s={stage_timings['load_batches_s']}",
        flush=True,
    )
    feature_semantic = payload_semantic(payload)
    if (feature_semantic == FEATURE131_SEMANTIC and list(feature_names) != list(FEATURES131)
            and research_transform_receipt is None):
        raise ValueError("formal131_training_inventory_mismatch")
    # Market research arm (app.research_market_arms): the arm's block columns (and drops) after the 131-column
    # check, as market_conditioner.apply_block does for the tabular challengers. x_raw stays the formal matrix:
    # the date graphs are built from it, so only the node features change.
    market = research_arms.market_conditioner(payload)
    market_receipt = None
    if market is not None:
        from .market_conditioner import apply_block
        x_market, market_names, market_receipt = apply_block(x_raw, dates, feature_names, market)
        market_keep = np.asarray([i for i, name in enumerate(feature_names) if name not in market_receipt["dropped"]],
                                 dtype=np.int64)
        x_market_added = np.asarray(x_market[:, len(market_keep):], dtype=np.float32)
        del x_market
    from .full_fit_scope import row_mask
    finite_mask = np.isfinite(y) & np.isfinite(target_returns) & row_mask(payload, dates, label_known_dates)
    if market is not None:
        x_market_added = x_market_added[finite_mask]
    x_raw = x_raw[finite_mask]
    y = np.clip(y[finite_mask], 0.0, 1.0).astype(np.float32)
    target_returns = target_returns[finite_mask]
    dates = dates[finite_mask]
    sectors = sectors[finite_mask]
    symbols = symbols[finite_mask]
    markets = markets[finite_mask]
    label_known_dates = label_known_dates[finite_mask]
    prep_lineage = collect_prep_lineage(
        bucket,
        gcs_prefix=gcs_prefix,
        batch_count=batch_count,
        feature_names=feature_names,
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
        if str(payload.get("candidate_type") or "") == "oof_full_fit_release" and gcs_prefix == "universal"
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
    deployment_fit = validate_full_history(
        signal_dates=dates, label_known_dates=label_known_dates,
        cutoff=payload.get("as_of_date") or payload.get("run_date"),
    ) if full_fit else None
    if deployment_fit is not None:
        from .full_fit_scope import bounds
        deployment_fit["input_scope"] = bounds(payload)
    stage_t0 = time.time()
    scale_fallback_report: dict = {}
    x, medians, scales = _robust_standardize(x_raw[train_idx], x_raw, clip_value=standardization_clip,
                                             scale_fallback=scale_fallback, fallback_report=scale_fallback_report)
    edge_x = x
    if market is not None:
        # Per-column standardization: the arm's matrix is the formal standardized columns it keeps plus its block
        # columns standardized the same way. Edges keep the formal 131 columns (edge_x).
        x_added, medians_added, scales_added = _robust_standardize(
            x_market_added[train_idx], x_market_added, clip_value=standardization_clip)
        del x_market_added
        x = np.concatenate([x[:, market_keep], x_added], axis=1)
        medians = np.concatenate([medians[market_keep], medians_added])
        scales = np.concatenate([scales[market_keep], scales_added])
        del x_added
        feature_names = list(market_names)
        market_receipt = {**market_receipt, "graph_edges": "formal131_standardized_columns",
                          "node_feature_count": int(x.shape[1])}
    stage_timings["standardize_s"] = round(time.time() - stage_t0, 3)
    train_groups = _group_by_date(train_idx, dates)
    test_groups = _group_by_date(test_idx, dates)
    if not train_groups or not test_groups:
        raise ValueError("GNN training requires non-empty train/test date groups")
    print(
        f"[GNNTrain] standardized train_rows={len(train_idx)} test_rows={len(test_idx)} "
        f"train_dates={len(train_groups)} test_dates={len(test_groups)} "
        f"elapsed_s={stage_timings['standardize_s']}",
        flush=True,
    )

    stage_t0 = time.time()
    train_graphs, train_graph_report = _build_graph_snapshots(
        train_groups,
        x=edge_x,
        sectors=sectors,
        top_k=edge_top_k,
        threshold=edge_threshold,
    )
    test_graphs, test_graph_report = _build_graph_snapshots(
        test_groups,
        x=edge_x,
        sectors=sectors,
        top_k=edge_top_k,
        threshold=edge_threshold,
    )
    del edge_x
    stage_timings["build_graphs_s"] = round(time.time() - stage_t0, 3)
    print(
        f"[GNNTrain] graph cache train={train_graph_report} test={test_graph_report} "
        f"elapsed_s={stage_timings['build_graphs_s']}",
        flush=True,
    )

    import torch
    import torch.nn.functional as F

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

    def fit_model(fit_x, fit_graphs, *, fit_seed: int):
        configure_training_reproducibility(fit_seed)
        model = _build_model(n_features=fit_x.shape[1], hidden_dim=hidden_dim, dropout=dropout,
                             conv2_activation=conv2_activation).to(device)
        optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)
        rng = np.random.default_rng(fit_seed)
        train_losses: list[float] = []

        for epoch in range(max(1, epochs)):
            model.train()
            graph_order = np.arange(len(fit_graphs), dtype=np.int64)
            rng.shuffle(graph_order)
            graph_order = graph_order[: max(1, min(max_train_dates_per_epoch, len(graph_order)))]
            epoch_losses: list[float] = []
            for graph_idx in graph_order.tolist():
                idx, edge_np = fit_graphs[int(graph_idx)]
                xb = torch.tensor(fit_x[idx], dtype=torch.float32, device=device)
                yb = torch.tensor(y[idx], dtype=torch.float32, device=device)
                edge = torch.tensor(edge_np, dtype=torch.long, device=device)
                optimizer.zero_grad(set_to_none=True)
                pred = torch.sigmoid(model(xb, edge))
                loss = F.smooth_l1_loss(pred, yb)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=3.0)
                optimizer.step()
                epoch_losses.append(float(loss.detach().cpu().item()))
            train_losses.append(round(float(np.mean(epoch_losses)), 6) if epoch_losses else 0.0)
        return model, train_losses

    def fit_ensemble(fit_x, fit_graphs):
        fitted: list[tuple[int, int, Any]] = []
        per_seed_losses: list[list[float]] = []
        for seed_k, seed_val in enumerate(seeds):
            model_k, losses_k = fit_model(fit_x, fit_graphs, fit_seed=seed_val)
            fitted.append((seed_k, seed_val, model_k))
            per_seed_losses.append(losses_k)
        mean_losses = [
            round(float(np.mean([losses[e] for losses in per_seed_losses])), 6)
            for e in range(len(per_seed_losses[0]))
        ] if per_seed_losses and per_seed_losses[0] else []
        return fitted, mean_losses, per_seed_losses

    stage_t0 = time.time()
    models_by_seed, train_losses, _per_seed_train_losses = fit_ensemble(x, train_graphs)
    trained_models = [m for _k, _sd, m in models_by_seed]
    stage_timings["train_s"] = round(time.time() - stage_t0, 3)
    print(
        f"[GNNTrain] trained n_seeds={n_seeds} seeds={seeds} epochs={epochs} "
        f"dates_per_epoch={min(max_train_dates_per_epoch, len(train_graphs))} "
        f"elapsed_s={stage_timings['train_s']}",
        flush=True,
    )

    stage_t0 = time.time()
    eval_metrics = _evaluate(
        trained_models,
        groups=test_groups,
        x=x,
        y=y,
        sectors=sectors,
        device=device,
        top_k=edge_top_k,
        threshold=edge_threshold,
        graph_snapshots=test_graphs,
        include_predictions=generation_mode == "purged_oof",
        dates=dates,
    )
    oof_predictions = np.asarray(eval_metrics.pop("_predictions", []), dtype=float)
    oof_indices = np.asarray(eval_metrics.pop("_indices", []), dtype=np.int64)
    recent_train_graphs = train_graphs[-min(60, len(train_graphs)):]
    train_eval = _evaluate(
        trained_models,
        groups=train_groups[-len(recent_train_graphs):],
        x=x,
        y=y,
        sectors=sectors,
        device=device,
        top_k=edge_top_k,
        threshold=edge_threshold,
        graph_snapshots=recent_train_graphs,
    )
    stage_timings["evaluate_s"] = round(time.time() - stage_t0, 3)
    print(
        f"[GNNTrain] evaluated oos_ic={eval_metrics.get('oos_ic')} "
        f"daily_ic_count={eval_metrics.get('daily_ic_count')} "
        f"dead_zone_share={eval_metrics.get('dead_zone_share')} "
        f"tie_flagged_days={len(eval_metrics['daily_max_same_value']['flagged_days'])} "
        f"elapsed_s={stage_timings['evaluate_s']}",
        flush=True,
    )
    model_cpcv = build_model_cpcv_evidence(
        model=MODEL_NAME,
        fold_metrics=eval_metrics.get("fold_metrics") or [],
        policy=payload.get("model_cpcv_policy") or None,
        family="graph",
        coverage_mode="graph_snapshot",
    )

    fitted_rows = len(train_idx)
    deployment_graph_report = None
    if deployment_fit is not None:
        stage_t0 = time.time()
        # Standardize and build full-history graph snapshots once; all 3 seeds share them.
        x, medians, scales = _robust_standardize(x_raw, x_raw, clip_value=standardization_clip)
        deployment_graphs, deployment_graph_report = _build_graph_snapshots(
            _group_by_date(np.arange(len(y)), dates), x=x, sectors=sectors,
            top_k=edge_top_k, threshold=edge_threshold,
        )
        models_by_seed, deployment_losses, _dep_per_seed_losses = fit_ensemble(x, deployment_graphs)
        fitted_rows = len(y)
        deployment_fit.update(performed=True, epochs=epochs, n_seeds=n_seeds, seeds=list(seeds), loss_history=deployment_losses)
        stage_timings["deployment_refit_s"] = round(time.time() - stage_t0, 3)

    trained_at = datetime.now(timezone.utc).isoformat()
    architecture = {
        "type": "graphsage",
        "n_features": int(x.shape[1]),
        "hidden_dim": hidden_dim,
        "dropout": dropout,
        # C28-10: written only when not relu, so a formal artifact keeps its bytes (serving: missing = relu).
        **({"conv2_activation": conv2_activation} if conv2_activation != "relu" else {}),
    }
    training_params = {
        "epochs": epochs,
        "hidden_dim": hidden_dim,
        "dropout": dropout,
        "lr": lr,
        "weight_decay": weight_decay,
        "max_train_dates_per_epoch": max_train_dates_per_epoch,
        "standardization_clip": standardization_clip,
        "device": str(device),
        "seed": seed,
        "base_seed": base_seed,
        "window_id": window_id,
        "n_seeds": n_seeds,
        "seeds": list(seeds),
        "edge_top_k": edge_top_k,
        "edge_threshold": edge_threshold,
        "graph_semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
        "reproducibility": reproducibility,
    }
    training_config_attestation = build_model_training_config_attestation(
        MODEL_NAME,
        payload,
        {
            **training_params,
            "feature_names": feature_names,
            "graph_semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "validation_split": split_meta,
            "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        },
    )
    seed_ensemble_metadata = {
        "n_seeds": n_seeds,
        "seeds": list(seeds),
        "base_seed": base_seed,
        "window_id": window_id,
        "aggregation": GNN_SEED_AGGREGATION,
        "per_seed_cross_sectional_std": list(eval_metrics.get("per_seed_cross_sectional_std") or []),
    }
    metadata = attach_prep_lineage_aliases({
        "schema_version": "graphsage_formal_artifact_v1",
        "artifact_schema": GNN_ARTIFACT_SCHEMA_V2,
        "version": version,
        "model_name": MODEL_NAME,
        "model_type": "graphsage",
        "family": "cross_stock_graph",
        "n_seeds": n_seeds,
        "seeds": list(seeds),
        "seed_ensemble": seed_ensemble_metadata,
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "batch_local_target_rank_used_for_training": False,
        "trained_at": trained_at,
        "feature_names": feature_names,
        "feature_count": len(feature_names),
        "feature_medians": {name: float(medians[i]) for i, name in enumerate(feature_names)},
        "feature_standardization": {
            "method": "robust_median_iqr",
            "medians": [float(v) for v in medians.tolist()],
            "scales": [float(v) for v in scales.tolist()],
            "clip_value": standardization_clip,
            **({"scale_fallback": scale_fallback_report} if scale_fallback is not None else {}),
        },
        "architecture": architecture,
        "graph_context": {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "training_edge_source": "same_date_feature_cosine_plus_sector",
            "serving_edge_source": "same_date_feature_cosine_plus_sector",
            "top_k": edge_top_k,
            "threshold": edge_threshold,
            "training_edge_top_k": edge_top_k,
            "training_edge_threshold": edge_threshold,
            "graph_cache": {
                "schema_version": "date-graph-cache-v1",
                "train": deployment_graph_report or train_graph_report,
                "validation_train": train_graph_report,
                "validation": test_graph_report,
                "reused_across_epochs": True,
            },
        },
        "metrics": {
            **eval_metrics,
            "model_cpcv_decision": model_cpcv.get("decision"),
            "train_recent_daily_ic_mean": train_eval.get("daily_ic_mean"),
            "train_recent_samples": train_eval.get("samples"),
            "loss_last": train_losses[-1] if train_losses else None,
            "loss_first": train_losses[0] if train_losses else None,
        },
        "model_cpcv": model_cpcv,
        "oos_ic": eval_metrics["oos_ic"],
        "daily_ic_count": eval_metrics["daily_ic_count"],
        "train_range": deployment_fit["train_range"] if deployment_fit else split_meta["train_range"],
        "validation_train_range": split_meta["train_range"],
        "deployment_fit": deployment_fit,
        "validation_range": split_meta["validation_range"],
        "validation_split": split_meta,
        "sample_count": int(fitted_rows),
        "validation_train_sample_count": int(len(train_idx)),
        "validation_sample_count": int(len(test_idx)),
        "dataset_snapshot": {
            "gcs_prefix": gcs_prefix,
            "prep_objects": io_report["prep_objects"],
            "prep_bytes": io_report["prep_bytes"],
            "prep_lineage": prep_lineage,
            "prep_freshness": prep_freshness,
        },
        **build_model_feature_policy_metadata(
            MODEL_NAME,
            feature_names,
            selection_evidence={"selection_method": "production_artifact"},
            # A market arm's inputs are a W4(a) arm inventory (checked there), never the formal 131.
            feature_release_mode=(MARKET_CONDITIONER_RELEASE_MODE if market is not None
                                  else payload.get("feature_release_mode") or payload.get("candidate_type")),
        ),
        **({"model_training_config_attestation": training_config_attestation} if training_config_attestation else {}),
        "training_params": training_params,
        "stage_timings": stage_timings,
        **({"research_arm": {**research, "data_transform_receipt": research_transform_receipt,
                             **({"market_receipt": market_receipt} if market_receipt is not None else {})}}
           if research is not None else {}),
    }, prep_lineage)
    stage_t0 = time.time()
    saved = _save_artifact(
        bucket=bucket,
        models_by_seed=[(k, sd, m.cpu()) for k, sd, m in models_by_seed],
        version=version,
        metadata=metadata,
        folder=research_arms.artifact_folder(payload, "universal/gnn"),
    )
    oof_artifact = None
    if generation_mode == "purged_oof":
        from .oof_lineage import save_oof_prediction_artifact

        oof_artifact = save_oof_prediction_artifact(
            feature_semantic_version=feature_semantic,
            bucket=bucket,
            gcs_prefix=research_arms.oof_output_prefix(payload, gcs_prefix),
            cohort_id=str(payload.get("cohort_id") or ""),
            fold_id=str(payload.get("fold_id") or payload.get("window_id") or ""),
            model_name=research_arms.oof_model_name(payload, MODEL_NAME),
            artifact_version=version,
            raw_scores=oof_predictions,
            targets=target_returns[oof_indices],
            dates=dates[oof_indices],
            symbols=symbols[oof_indices],
            markets=markets[oof_indices],
            label_known_dates=label_known_dates[oof_indices],
            split_metadata={**split_meta, "n_seeds": n_seeds, "seeds": list(seeds)},
        )
    stage_timings["upload_s"] = round(time.time() - stage_t0, 3)
    print(
        f"[GNNTrain] artifact saved path={saved['artifact_path']} "
        f"elapsed_s={stage_timings['upload_s']}",
        flush=True,
    )
    return {
        "status": "ok",
        "model": MODEL_NAME,
        "version": version,
        "artifact_path": saved["artifact_path"],
        "metadata_path": saved["metadata_path"],
        "checksum": saved["checksum"],
        "metadata": saved["metadata"],
        "metrics": saved["metadata"]["metrics"],
        "model_cpcv": saved["metadata"]["model_cpcv"],
        "ic_tracking": {
            MODEL_NAME: {
                "oos_ic": saved["metadata"]["oos_ic"],
                "oos_samples": saved["metadata"]["validation_sample_count"],
                "passed": float(saved["metadata"]["oos_ic"] or 0.0) > 0.0,
                "source": "graphsage_graph_snapshot_oos",
                "model_cpcv": saved["metadata"]["model_cpcv"],
            },
        },
        "oos_ic": saved["metadata"]["oos_ic"],
        "daily_ic_count": saved["metadata"]["daily_ic_count"],
        "train_samples": int(fitted_rows),
        "validation_samples": int(len(test_idx)),
        "feature_count": len(feature_names),
        "stage_timings": stage_timings,

        "oof_artifact": oof_artifact,
        "elapsed_s": round(time.time() - t0, 3),
        **({"research_market": market_receipt} if market_receipt is not None else {}),
    }
