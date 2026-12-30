"""GraphSAGE batch-context serving for the GNN alpha family.

GNN is the only feature-family model whose production signal depends on the
other symbols in the same batch. It must therefore run through Modal's batch
runtime, build a cross-stock graph, and score all nodes in one forward pass.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import io
import json
import logging
import time
from typing import Any, Iterable, Sequence

import numpy as np

from .artifact_contract import ArtifactValidationError, verify_artifact_bytes
from .gnn_graph_contract import GNN_GRAPH_SEMANTIC_VERSION, build_feature_sector_edge_index
from . import torch_safe_load

logger = logging.getLogger(__name__)

MODEL_NAME = "GNN"
DEFAULT_CORRELATION_LOOKBACK = 60
DEFAULT_CORRELATION_THRESHOLD = 0.35
DEFAULT_TOP_K = 8
DEFAULT_MULTI_SIMILARITY_THRESHOLD_QUANTILE = 0.9
DEFAULT_MULTI_SIMILARITY_SOURCE_WEIGHTS = {
    "return_correlation": 0.45,
    "feature_similarity": 0.25,
    "strategy_co_hit": 0.15,
    "sector_factor_similarity": 0.08,
    "finlab_chip_flow_similarity": 0.05,
    "regime_co_movement": 0.02,
}

_ARTIFACT_CACHE: dict[tuple[str, ...], "GraphSAGEArtifact"] = {}
_FULL_MARKET_UNIVERSE_CACHE: dict[tuple[str, str, str, int], "FullMarketGnnUniverse"] = {}
_FULL_MARKET_SCORES_CACHE: dict[tuple[str, ...], tuple[dict[str, float], dict[str, Any]]] = {}
_MAX_FULL_MARKET_CACHE_ENTRIES = 4


@dataclass(frozen=True)
class GraphSAGEArtifact:
    model: Any
    metadata: dict
    source_path: str
    version: str


@dataclass(frozen=True)
class FullMarketGnnUniverse:
    """Verified full-market same-date feature slice from immutable prep shards."""

    symbols: tuple[str, ...]
    node_features: np.ndarray
    feature_names: tuple[str, ...]
    sectors: np.ndarray
    signal_date: str
    source_gcs_prefix: str
    source_receipt_checksum: str
    batch_count: int
    feature_semantic_version: str


def clear_graphsage_artifact_cache() -> None:
    _ARTIFACT_CACHE.clear()
    _FULL_MARKET_UNIVERSE_CACHE.clear()
    _FULL_MARKET_SCORES_CACHE.clear()


def _get_bucket():
    from .model_store import _get_bucket as _shared_get_bucket

    bucket = _shared_get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")
    return bucket


def _active_gnn_entry(pool: dict | None = None) -> dict:
    from .model_serving_contract import gcs_path_for, load_pool

    snapshot = pool or load_pool()
    if not snapshot:
        raise RuntimeError("model_pool.json unavailable; GNN batch-context runtime fails closed")
    entry = (snapshot.get("models") or {}).get(MODEL_NAME)
    if not isinstance(entry, dict):
        raise RuntimeError("GNN missing from model_pool.models")
    status = str(entry.get("status") or "retired")
    if status not in {"active", "degraded"}:
        raise RuntimeError(f"GNN skipped by model_pool status={status}")
    version = str(entry.get("version") or "").strip()
    if not version:
        raise RuntimeError("GNN active model_pool entry is missing version")
    resolved = {
        **entry,
        "version": version,
        "gcs_path": str(entry.get("gcs_path") or gcs_path_for(MODEL_NAME, version)),
    }
    if str(entry.get("serving_owner") or "") == "frozen_pipeline_modal_serving_manifest":
        for key in ("gcs_path", "metadata_path", "checksum", "serving_artifact_id"):
            if not str(resolved.get(key) or "").strip():
                raise RuntimeError(f"GNN frozen artifact identity missing {key}")
    return resolved


def _metadata_path_for(artifact_path: str, version: str) -> str:
    folder = artifact_path.rsplit("/", 1)[0]
    return f"{folder}/metadata_{version}.json"


def _build_graphsage_ranker(config: dict):
    import torch
    import torch.nn as nn
    from torch_geometric.nn import SAGEConv

    n_features = int(config.get("n_features") or config.get("input_dim") or 0)
    if n_features <= 0:
        raise RuntimeError("GraphSAGE artifact architecture missing n_features")
    hidden_dim = int(config.get("hidden_dim") or 64)
    dropout = float(config.get("dropout") or 0.0)
    # C28-10: an artifact without conv2_activation (every artifact trained before the fix) keeps relu.
    conv2_activation = str(config.get("conv2_activation") or "relu")
    if conv2_activation not in ("relu", "leaky_relu_0.01"):
        raise RuntimeError(f"GraphSAGE artifact conv2_activation unsupported: {conv2_activation}")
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
            h = torch.nn.functional.leaky_relu(h, 0.01) if leaky else h.relu()
            return torch.sigmoid(self.head(h)).reshape(-1)

    return GraphSAGERankModel()


def load_graphsage_artifact(pool: dict | None = None) -> GraphSAGEArtifact:
    """Load the active GraphSAGE torch artifact from model_pool.json."""

    entry = _active_gnn_entry(pool)
    artifact_path = str(entry["gcs_path"])
    version = str(entry["version"])
    metadata_path = str(entry.get("metadata_path") or "").strip()
    expected_checksum = str(entry.get("checksum") or "").strip().lower()
    artifact_id = str(entry.get("serving_artifact_id") or "").strip()
    if not metadata_path:
        metadata_path = _metadata_path_for(artifact_path, version)
    if not artifact_path.endswith((".pt", ".pth")):
        raise RuntimeError(
            "GNN production artifact must be a GraphSAGE .pt/.pth batch-context artifact; "
            f"got {artifact_path}"
        )

    cache_key = (artifact_path, metadata_path, version, artifact_id, expected_checksum)
    if cache_key in _ARTIFACT_CACHE:
        return _ARTIFACT_CACHE[cache_key]

    bucket = _get_bucket()
    blob = bucket.blob(artifact_path)
    if not blob.exists():
        raise RuntimeError(f"GNN GraphSAGE artifact missing in GCS: {artifact_path}")

    buf = io.BytesIO()
    blob.download_to_file(buf)
    raw = buf.getvalue()
    meta_blob = bucket.blob(metadata_path)
    if not meta_blob.exists():
        raise RuntimeError("GNN production artifact metadata is missing")
    metadata = json.loads(meta_blob.download_as_text().lstrip("\ufeff"))
    metadata_model = str(metadata.get("model_name") or metadata.get("model") or "").strip()
    metadata_version = str(metadata.get("version") or "").strip()
    metadata_artifact_id = str(metadata.get("artifact_id") or "").strip()
    metadata_checksum = str(
        metadata.get("checksum") or metadata.get("artifact_checksum") or ""
    ).strip().lower()
    frozen_owner = (
        str(entry.get("serving_owner") or "") == "frozen_pipeline_modal_serving_manifest"
    )
    if frozen_owner and not metadata_model:
        raise RuntimeError("GNN registry metadata model missing")
    if frozen_owner and not metadata_version:
        raise RuntimeError("GNN registry metadata version missing")
    if metadata_model and metadata_model != MODEL_NAME:
        raise RuntimeError("GNN registry metadata model mismatch")
    if metadata_version and metadata_version != version:
        raise RuntimeError("GNN registry metadata version mismatch")
    if metadata_artifact_id and artifact_id and metadata_artifact_id != artifact_id:
        raise RuntimeError("GNN registry metadata artifact id mismatch")
    if expected_checksum and metadata_checksum != expected_checksum:
        raise RuntimeError("GNN registry/metadata checksum mismatch")
    try:
        metadata["artifact_integrity_report"] = verify_artifact_bytes(
            raw,
            expected_checksum or metadata_checksum,
            artifact_name=artifact_path,
        )
    except ArtifactValidationError as exc:
        raise RuntimeError(f"GNN artifact integrity failed: {exc.report}") from exc
    metadata["serving_identity_report"] = {
        "status": "verified",
        "model_name": MODEL_NAME,
        "version": version,
        "artifact_id": artifact_id or None,
        "artifact_path": artifact_path,
        "metadata_path": metadata_path,
        "checksum": expected_checksum or metadata_checksum,
    }
    buf.seek(0)
    payload = torch_safe_load.load_torch_checkpoint_safe(buf, map_location="cpu")
    if not isinstance(payload, dict):
        raise RuntimeError("GNN GraphSAGE artifact payload must be a dict")

    architecture = payload.get("architecture")
    if not isinstance(architecture, dict):
        architecture = metadata.get("architecture") if isinstance(metadata.get("architecture"), dict) else {}
    if str(architecture.get("type") or metadata.get("model_type") or "").lower() not in {
        "graphsage",
        "graphsage_ranker",
        "cross_stock_graphsage",
    }:
        raise RuntimeError("GNN artifact is not declared as GraphSAGE")

    state_dict = payload.get("state_dict")
    if not isinstance(state_dict, dict):
        raise RuntimeError("GNN GraphSAGE artifact missing state_dict")

    model = _build_graphsage_ranker(architecture)
    model.load_state_dict(state_dict)
    model.eval()
    artifact = GraphSAGEArtifact(
        model=model,
        metadata=metadata,
        source_path=artifact_path,
        version=version,
    )
    _ARTIFACT_CACHE[cache_key] = artifact
    return artifact


def _price_close(value: Any) -> float:
    if isinstance(value, dict):
        for key in ("adjusted_close", "close", "Close"):
            if key in value and value[key] is not None:
                return float(value[key])
    return float(value)


def _returns_from_prices(prices: Iterable[Any], lookback: int) -> np.ndarray:
    closes = np.asarray([_price_close(item) for item in prices], dtype=np.float32)
    closes = closes[np.isfinite(closes)]
    if closes.size < 2:
        return np.zeros(1, dtype=np.float32)
    closes = closes[-max(2, int(lookback) + 1):]
    prev = np.maximum(np.abs(closes[:-1]), 1e-9)
    return ((closes[1:] - closes[:-1]) / prev).astype(np.float32)


def _pad_returns(rows: list[np.ndarray]) -> np.ndarray:
    width = max((len(row) for row in rows), default=1)
    out = np.zeros((len(rows), width), dtype=np.float32)
    for idx, row in enumerate(rows):
        if len(row) == 0:
            continue
        out[idx, -len(row):] = row[-width:]
    return out


def build_correlation_edge_index(
    returns_matrix: np.ndarray,
    *,
    threshold: float = DEFAULT_CORRELATION_THRESHOLD,
    top_k: int = DEFAULT_TOP_K,
) -> tuple[np.ndarray, dict]:
    """Build directed correlation edges for a GraphSAGE batch."""

    n_nodes = int(returns_matrix.shape[0])
    if n_nodes <= 1:
        return np.zeros((2, 0), dtype=np.int64), {
            "n_nodes": n_nodes,
            "n_edges": 0,
            "threshold": float(threshold),
            "top_k": int(top_k),
            "edge_source": "price_correlation_v1",
        }

    corr = np.corrcoef(returns_matrix)
    corr = np.nan_to_num(corr, nan=0.0, posinf=0.0, neginf=0.0)
    np.fill_diagonal(corr, 0.0)

    edges: set[tuple[int, int]] = set()
    abs_corr = np.abs(corr)
    for i in range(n_nodes):
        for j in range(i + 1, n_nodes):
            if abs_corr[i, j] >= float(threshold):
                edges.add((i, j))
                edges.add((j, i))

    k = max(0, min(int(top_k), n_nodes - 1))
    if k:
        for i in range(n_nodes):
            ranked = np.argsort(abs_corr[i])[::-1][:k]
            for j in ranked:
                if i != int(j) and abs_corr[i, int(j)] > 0.0:
                    edges.add((i, int(j)))

    if not edges:
        return np.zeros((2, 0), dtype=np.int64), {
            "n_nodes": n_nodes,
            "n_edges": 0,
            "threshold": float(threshold),
            "top_k": int(top_k),
            "edge_source": "price_correlation_v1",
        }

    edge_index = np.asarray(sorted(edges), dtype=np.int64).T
    return edge_index, {
        "n_nodes": n_nodes,
        "n_edges": int(edge_index.shape[1]),
        "threshold": float(threshold),
        "top_k": int(top_k),
        "edge_source": "price_correlation_v1",
    }


def _empty_multi_similarity_source_coverage() -> dict[str, bool]:
    return {
        "return_correlation": False,
        "feature_similarity": False,
        "strategy_co_hit": False,
        "sector_factor_similarity": False,
        "finlab_chip_flow_similarity": False,
        "regime_co_movement": False,
    }


def _safe_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(out):
        return None
    return out


def _numeric_record_matrix(
    records: list[dict[str, Any]],
    *,
    record_key: str,
    fields: tuple[str, ...],
    n_nodes: int,
) -> np.ndarray | None:
    rows: list[list[float]] = []
    has_value = False
    for record in records[:n_nodes]:
        source = record.get(record_key) if isinstance(record, dict) else None
        source = source if isinstance(source, dict) else {}
        row: list[float] = []
        for field in fields:
            value = _safe_float(source.get(field))
            if value is not None:
                has_value = True
            row.append(float(value) if value is not None else 0.0)
        rows.append(row)
    if len(rows) != n_nodes or not fields or not has_value:
        return None
    return np.asarray(rows, dtype=np.float32)


def _strategy_vector_matrix(records: list[dict[str, Any]], n_nodes: int) -> np.ndarray | None:
    vector_fields = {
        "strategy_hit_vector": 1.0,
        "strategy_affinity_vector": 0.01,
        "family_affinity_vector": 0.01,
        "strategy_weak_label_vector": 1.0,
        "strategy_position_weight_vector": 1.0,
        "strategy_overlap_vector": -1.0,
    }
    keys: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for record in records[:n_nodes]:
        if not isinstance(record, dict):
            continue
        for field in vector_fields:
            values = record.get(field)
            if not isinstance(values, dict):
                continue
            for key in values:
                pair = (field, str(key))
                if pair not in seen:
                    seen.add(pair)
                    keys.append(pair)
    if not keys:
        return None

    matrix = np.zeros((n_nodes, len(keys)), dtype=np.float32)
    has_value = False
    for row_idx, record in enumerate(records[:n_nodes]):
        if not isinstance(record, dict):
            continue
        for col_idx, (field, key) in enumerate(keys):
            values = record.get(field)
            raw = values.get(key) if isinstance(values, dict) else None
            value = _safe_float(raw)
            if value is None:
                continue
            has_value = True
            matrix[row_idx, col_idx] = float(value) * float(vector_fields[field])
    return matrix if has_value else None


def _has_cross_sectional_signal(matrix: np.ndarray | None) -> bool:
    if matrix is None or matrix.ndim != 2 or matrix.shape[0] <= 1 or matrix.shape[1] == 0:
        return False
    if not np.isfinite(matrix).any():
        return False
    finite = np.nan_to_num(matrix.astype(np.float32), nan=0.0, posinf=0.0, neginf=0.0)
    return bool(np.max(np.abs(finite)) > 0.0 and np.max(np.std(finite, axis=0)) > 1e-9)


def _cosine_similarity_matrix(matrix: np.ndarray | None) -> np.ndarray | None:
    if not _has_cross_sectional_signal(matrix):
        return None
    values = np.nan_to_num(np.asarray(matrix, dtype=np.float32), nan=0.0, posinf=0.0, neginf=0.0)
    norms = np.linalg.norm(values, axis=1, keepdims=True)
    normalized = values / np.maximum(norms, 1e-9)
    cosine = np.matmul(normalized, normalized.T)
    cosine = np.nan_to_num(cosine, nan=0.0, posinf=0.0, neginf=0.0)
    np.fill_diagonal(cosine, 0.0)
    return np.maximum(0.0, cosine).astype(np.float32)


def _same_category_similarity(records: list[dict[str, Any]], *, field: str, n_nodes: int) -> np.ndarray | None:
    labels = [
        str((record.get("sector_factor") or {}).get(field) or "").strip().lower()
        if isinstance(record, dict)
        else ""
        for record in records[:n_nodes]
    ]
    if len(labels) != n_nodes or len({label for label in labels if label}) <= 1:
        return None
    matrix = np.zeros((n_nodes, n_nodes), dtype=np.float32)
    for i in range(n_nodes):
        if not labels[i]:
            continue
        for j in range(i + 1, n_nodes):
            if labels[i] and labels[i] == labels[j]:
                matrix[i, j] = 1.0
                matrix[j, i] = 1.0
    return matrix if np.max(matrix) > 0.0 else None


def _add_similarity(
    scores: np.ndarray,
    similarity: np.ndarray | None,
    *,
    weight: float,
) -> bool:
    if similarity is None or similarity.shape != scores.shape:
        return False
    signal = np.nan_to_num(similarity.astype(np.float32), nan=0.0, posinf=0.0, neginf=0.0)
    np.fill_diagonal(signal, 0.0)
    if not np.any(signal > 0.0):
        return False
    scores += signal * float(max(0.0, weight))
    return True


def _multi_similarity_report_base(
    *,
    n_nodes: int,
    t0: float,
    source_coverage: dict[str, bool] | None = None,
) -> dict[str, Any]:
    return {
        "edge_source": "multi_similarity_graph_v1",
        "production_edge_replaces": "price_correlation_v1",
        "allowed_use": "production_gnn_edge_context",
        "production_edge_active": True,
        "selector": False,
        "top_k": None,
        "n_nodes": int(n_nodes),
        "edge_count": 0,
        "component_count": int(n_nodes),
        "avg_degree": 0.0,
        "runtime_delta_ms": round((time.perf_counter() - t0) * 1000, 4),
        "source_coverage": source_coverage or _empty_multi_similarity_source_coverage(),
    }


def build_multi_similarity_edge_index(
    returns_matrix: np.ndarray,
    node_features: np.ndarray,
    *,
    threshold_quantile: float = DEFAULT_MULTI_SIMILARITY_THRESHOLD_QUANTILE,
    context_records: list[dict[str, Any]] | None = None,
    source_weights: dict[str, Any] | None = None,
) -> tuple[np.ndarray, dict]:
    """Build production GraphSAGE edges from multi-source similarity.

    This replaces price_correlation_v1 as the production GNN edge source.
    It remains graph-context evidence only: no selector, no BUY, no top-k.
    """

    t0 = time.perf_counter()
    n_nodes = int(returns_matrix.shape[0])
    weights = {}
    for key, default in DEFAULT_MULTI_SIMILARITY_SOURCE_WEIGHTS.items():
        configured = _safe_float((source_weights or {}).get(key))
        weights[key] = float(configured if configured is not None else default)
    source_coverage = _empty_multi_similarity_source_coverage()
    if n_nodes <= 1:
        return np.zeros((2, 0), dtype=np.int64), _multi_similarity_report_base(
            n_nodes=n_nodes,
            t0=t0,
            source_coverage=source_coverage,
        )

    scores = np.zeros((n_nodes, n_nodes), dtype=np.float32)
    context = list(context_records or [])

    if returns_matrix.size and returns_matrix.shape[0] == n_nodes:
        corr = np.corrcoef(returns_matrix)
        corr = np.nan_to_num(corr, nan=0.0, posinf=0.0, neginf=0.0)
        np.fill_diagonal(corr, 0.0)
        source_coverage["return_correlation"] = _add_similarity(
            scores,
            np.abs(corr).astype(np.float32),
            weight=weights["return_correlation"],
        )

    features = np.asarray(node_features, dtype=np.float32)
    if features.ndim == 2 and features.shape[0] == n_nodes and features.shape[1] > 0:
        source_coverage["feature_similarity"] = _add_similarity(
            scores,
            _cosine_similarity_matrix(features),
            weight=weights["feature_similarity"],
        )

    if context and len(context) == n_nodes:
        source_coverage["strategy_co_hit"] = _add_similarity(
            scores,
            _cosine_similarity_matrix(_strategy_vector_matrix(context, n_nodes)),
            weight=weights["strategy_co_hit"],
        )
        sector_numeric = _numeric_record_matrix(
            context,
            record_key="sector_factor",
            fields=(
                "sector_encoded",
                "market_cap_bucket",
                "avg_volume_bucket",
                "sector_peer_return_1d",
                "sector_peer_return_5d",
                "stock_vs_sector",
            ),
            n_nodes=n_nodes,
        )
        sector_similarity = _cosine_similarity_matrix(sector_numeric)
        category_similarity = _same_category_similarity(context, field="sector_key", n_nodes=n_nodes)
        if category_similarity is not None:
            sector_similarity = (
                np.maximum(sector_similarity, category_similarity)
                if sector_similarity is not None
                else category_similarity
            )
        source_coverage["sector_factor_similarity"] = _add_similarity(
            scores,
            sector_similarity,
            weight=weights["sector_factor_similarity"],
        )
        source_coverage["finlab_chip_flow_similarity"] = _add_similarity(
            scores,
            _cosine_similarity_matrix(_numeric_record_matrix(
                context,
                record_key="finlab_chip_flow",
                fields=(
                    "foreign_net",
                    "trust_net",
                    "dealer_net",
                    "institutional_net",
                    "margin_balance",
                    "short_balance",
                ),
                n_nodes=n_nodes,
            )),
            weight=weights["finlab_chip_flow_similarity"],
        )
        source_coverage["regime_co_movement"] = _add_similarity(
            scores,
            _cosine_similarity_matrix(_numeric_record_matrix(
                context,
                record_key="regime",
                fields=(
                    "risk_score",
                    "risk_level",
                    "us_sox_return",
                    "us_gspc_return",
                    "us_vix",
                    "advance_ratio",
                    "bull_alignment_pct",
                    "revenue_yoy",
                    "margin_balance",
                    "short_ratio",
                    "retail_pct",
                ),
                n_nodes=n_nodes,
            )),
            weight=weights["regime_co_movement"],
        )

    pair_scores = [
        float(scores[i, j])
        for i in range(n_nodes)
        for j in range(i + 1, n_nodes)
        if np.isfinite(scores[i, j]) and scores[i, j] > 0.0
    ]
    if pair_scores:
        q = min(1.0, max(0.0, float(threshold_quantile)))
        threshold = float(np.quantile(np.asarray(pair_scores, dtype=np.float32), q))
        threshold = max(0.35, min(0.95, threshold))
    else:
        threshold = 1.0

    import networkx as nx

    graph = nx.Graph()
    graph.add_nodes_from(range(n_nodes))
    undirected_edges: set[tuple[int, int]] = set()
    for i in range(n_nodes):
        for j in range(i + 1, n_nodes):
            if float(scores[i, j]) >= threshold:
                undirected_edges.add((i, j))
    graph.add_edges_from(undirected_edges)
    component_count = nx.number_connected_components(graph)
    directed_edges = {(left, right) for left, right in undirected_edges}
    directed_edges.update((right, left) for left, right in undirected_edges)
    edge_count = len(directed_edges)

    edge_index = (
        np.asarray(sorted(directed_edges), dtype=np.int64).T
        if directed_edges
        else np.zeros((2, 0), dtype=np.int64)
    )
    return edge_index, {
        "edge_source": "multi_similarity_graph_v1",
        "production_edge_replaces": "price_correlation_v1",
        "allowed_use": "production_gnn_edge_context",
        "production_edge_active": True,
        "selector": False,
        "top_k": None,
        "n_nodes": int(n_nodes),
        "edge_count": int(edge_count),
        "component_count": int(component_count),
        "avg_degree": round(float(edge_count) / max(1, n_nodes), 6),
        "edge_threshold": round(float(threshold), 6),
        "edge_threshold_source": "adaptive_quantile" if pair_scores else "adaptive_empty",
        "runtime_delta_ms": round((time.perf_counter() - t0) * 1000, 4),
        "source_coverage": source_coverage,
        "source_weights": weights,
    }


def _standardize_node_features(node_features: np.ndarray, metadata: dict | None) -> np.ndarray:
    """Apply training-time robust scaling when the GraphSAGE artifact declares it."""

    meta = metadata or {}
    std = meta.get("feature_standardization") if isinstance(meta.get("feature_standardization"), dict) else {}
    medians = std.get("medians") if isinstance(std.get("medians"), list) else None
    scales = std.get("scales") if isinstance(std.get("scales"), list) else None
    if medians is None or scales is None:
        return np.asarray(node_features, dtype=np.float32)

    x = np.asarray(node_features, dtype=np.float32)
    center = np.asarray(medians, dtype=np.float32).reshape(1, -1)
    scale = np.asarray(scales, dtype=np.float32).reshape(1, -1)
    if center.shape[1] != x.shape[1] or scale.shape[1] != x.shape[1]:
        raise RuntimeError(
            "GNN GraphSAGE standardization width mismatch: "
            f"features={x.shape[1]} medians={center.shape[1]} scales={scale.shape[1]}"
        )
    scale = np.where(np.isfinite(scale) & (np.abs(scale) > 1e-9), scale, 1.0)
    out = np.nan_to_num((x - center) / scale, nan=0.0, posinf=0.0, neginf=0.0)
    clip_value = std.get("clip_value")
    if clip_value is not None:
        try:
            clip = float(clip_value)
            if clip > 0:
                out = np.clip(out, -clip, clip)
        except (TypeError, ValueError):
            pass
    return out.astype(np.float32)


def predict_graphsage_scores(
    artifact: GraphSAGEArtifact,
    *,
    node_features: np.ndarray,
    price_series: list[Iterable[Any]],
    context_records: list[dict[str, Any]] | None = None,
) -> tuple[np.ndarray, dict]:
    """Run GraphSAGE over a full batch and return one rank score per node."""

    metadata = artifact.metadata or {}
    graph_cfg = metadata.get("graph_context") if isinstance(metadata.get("graph_context"), dict) else {}
    graph_semantic = str(graph_cfg.get("semantic_version") or "").strip()
    if graph_semantic != GNN_GRAPH_SEMANTIC_VERSION:
        raise ArtifactValidationError(
            "gnn_graph_semantic_mismatch:"
            f"{graph_semantic or 'missing'}:expected={GNN_GRAPH_SEMANTIC_VERSION}"
        )
    top_k = int(graph_cfg.get("top_k") or graph_cfg.get("training_edge_top_k") or DEFAULT_TOP_K)
    threshold = float(
        graph_cfg.get("threshold")
        or graph_cfg.get("training_edge_threshold")
        or DEFAULT_CORRELATION_THRESHOLD
    )

    import torch

    standardized = _standardize_node_features(node_features, metadata)
    records = context_records or []
    sectors = np.asarray([
        str(((records[index] if index < len(records) else {}).get("sector_factor") or {}).get("sector_key") or "")
        for index in range(len(standardized))
    ], dtype=object)
    edge_index_np, graph_report = build_feature_sector_edge_index(
        standardized,
        sectors,
        top_k=top_k,
        threshold=threshold,
    )
    x = torch.tensor(standardized, dtype=torch.float32)
    edge_index = torch.tensor(edge_index_np, dtype=torch.long)
    with torch.no_grad():
        scores = artifact.model(x, edge_index).detach().cpu().numpy().reshape(-1)
    scores = np.clip(scores, 0.0, 1.0)
    return scores, {
        **graph_report,
        "artifact_path": artifact.source_path,
        "version": artifact.version,
        "runtime": "graphsage_batch_context",
        "edge_source": "same_date_feature_cosine_plus_sector",
        "graph_semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
        "graph_scope": "candidate_batch_only",
    }


def _unwrap_gnn_feature_source(
    feature_source: dict[str, Any] | None,
    *,
    preferred_semantic: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Resolve any sealed daily prep source wrapper to its underlying `timexer-feature-source-v1`."""
    from .formal_feature_contract import FEATURE131_SEMANTIC, LEGACY_SEMANTIC

    if not isinstance(feature_source, dict):
        raise ValueError("gnn_full_market_feature_source_invalid")
    current = feature_source
    schema = str(current.get("schema_version") or "").strip()
    if schema == "timexer-feature-source-set-v1":
        sources = current.get("sources")
        if not isinstance(sources, dict) or not sources:
            raise ValueError("gnn_full_market_feature_source_set_empty")
        order: list[str] = []
        if preferred_semantic and preferred_semantic in sources:
            order.append(preferred_semantic)
        for fallback_key in (LEGACY_SEMANTIC, FEATURE131_SEMANTIC):
            if fallback_key in sources and fallback_key not in order:
                order.append(fallback_key)
        for key in sources:
            if key not in order:
                order.append(key)
        chosen = sources.get(order[0])
        if not isinstance(chosen, dict):
            raise ValueError("gnn_full_market_feature_source_invalid")
        current = chosen
        schema = str(current.get("schema_version") or "").strip()
    if schema == "timexer-feature-projection-v1":
        inner = current.get("source")
        if not isinstance(inner, dict):
            raise ValueError("gnn_full_market_feature_projection_invalid")
        current = inner
        schema = str(current.get("schema_version") or "").strip()
    if schema != "timexer-feature-source-v1":
        raise ValueError(f"gnn_full_market_feature_source_schema_unsupported:{schema or 'missing'}")
    expected_semantic = str(current.get("feature_semantic_version") or LEGACY_SEMANTIC).strip() or LEGACY_SEMANTIC
    return current, expected_semantic


def load_full_market_gnn_universe(
    *,
    feature_source: dict[str, Any],
    signal_date: str,
    preferred_semantic: str | None = None,
    bucket: Any = None,
) -> FullMarketGnnUniverse:
    """Load the verified full-market (~2,040 stock) same-date node matrix from prep shards.

    Preserves exact `batch_0..batch_{k-1}` row ordering so `build_feature_sector_edge_index`
    and `np.lexsort` tie-breaking match full-market training/evaluation bit-for-bit.
    """
    from .timexer_inference import feature_receipt

    target_date = str(signal_date or "").strip()[:10]
    if not target_date:
        raise ValueError("gnn_full_market_signal_date_missing")
    raw_source, expected_semantic = _unwrap_gnn_feature_source(
        feature_source,
        preferred_semantic=preferred_semantic,
    )
    resolved_bucket = bucket if bucket is not None else _get_bucket()
    receipt = feature_receipt(
        resolved_bucket,
        raw_source,
        target_date,
        expected_semantic=expected_semantic,
    )
    prefix = str(raw_source["source_gcs_prefix"]).rstrip("/")
    receipt_checksum = str(receipt.get("receipt_checksum") or raw_source.get("source_receipt_checksum") or "")
    cache_key = (prefix, receipt_checksum, target_date, id(resolved_bucket))
    cached = _FULL_MARKET_UNIVERSE_CACHE.get(cache_key)
    if cached is not None:
        return cached

    names_path = str(receipt["feature_names_path"])
    feature_names = tuple(str(name) for name in json.loads(resolved_bucket.blob(names_path).download_as_bytes()))
    batch_count = int(receipt["batch_count"])
    checksums = receipt["output_checksums"]

    all_x: list[np.ndarray] = []
    all_symbols: list[str] = []
    all_sectors: list[str] = []
    seen_symbols: set[str] = set()

    for index in range(batch_count):
        shard_path = f"{prefix}/prep/batch_{index}.npz"
        expected_sha = checksums[shard_path]
        raw_bytes = resolved_bucket.blob(shard_path).download_as_bytes()
        if hashlib.sha256(raw_bytes).hexdigest() != expected_sha:
            raise ValueError(f"gnn_full_market_shard_checksum_mismatch:{shard_path}")
        with np.load(io.BytesIO(raw_bytes), allow_pickle=True) as shard:
            dates = np.asarray(shard["dates"]).astype(str).reshape(-1)
            mask = dates == target_date
            if not np.any(mask):
                continue
            x_slice = np.asarray(shard["X"], dtype=np.float32)[mask]
            if x_slice.ndim != 2 or x_slice.shape[1] != len(feature_names):
                raise ValueError(
                    f"gnn_full_market_feature_width_mismatch:shard={x_slice.shape}:names={len(feature_names)}"
                )
            sym_slice = np.asarray(shard["symbols"]).astype(str).reshape(-1)[mask]
            if "sectors" in shard.files:
                sec_slice = np.asarray(shard["sectors"]).astype(str).reshape(-1)[mask]
            else:
                sec_slice = np.full(len(sym_slice), "unknown", dtype=object)
            for sym in sym_slice.tolist():
                sym_str = str(sym).strip()
                if not sym_str:
                    raise ValueError("gnn_full_market_empty_symbol")
                if sym_str in seen_symbols:
                    raise ValueError(f"gnn_full_market_duplicate_symbol:{sym_str}")
                seen_symbols.add(sym_str)
                all_symbols.append(sym_str)
            all_x.append(x_slice)
            all_sectors.extend(str(s) for s in sec_slice.tolist())

    if not all_x:
        raise ValueError(f"gnn_full_market_signal_date_empty:{target_date}")

    universe = FullMarketGnnUniverse(
        symbols=tuple(all_symbols),
        node_features=np.concatenate(all_x, axis=0).astype(np.float32),
        feature_names=feature_names,
        sectors=np.asarray(all_sectors, dtype=object),
        signal_date=target_date,
        source_gcs_prefix=prefix,
        source_receipt_checksum=receipt_checksum,
        batch_count=batch_count,
        feature_semantic_version=expected_semantic,
    )
    if len(_FULL_MARKET_UNIVERSE_CACHE) >= _MAX_FULL_MARKET_CACHE_ENTRIES:
        _FULL_MARKET_UNIVERSE_CACHE.clear()
    _FULL_MARKET_UNIVERSE_CACHE[cache_key] = universe
    return universe


def full_market_gnn_universe_from_prep_view(view: dict[str, Any]) -> FullMarketGnnUniverse:
    """Build a `FullMarketGnnUniverse` directly from an already-loaded R33 `PREP_VIEWS` entry (0 GCS I/O)."""
    if not isinstance(view, dict):
        raise ValueError("gnn_full_market_prep_view_invalid")
    raw_syms = view.get("day_universe_symbols")
    day_matrix = view.get("day_matrix")
    names = view.get("names")
    if not isinstance(raw_syms, list) or not raw_syms or day_matrix is None or not isinstance(names, list) or not names:
        raise ValueError("gnn_full_market_prep_view_incomplete")
    symbols = tuple(str(s).strip() for s in raw_syms)
    if any(not s for s in symbols) or len(set(symbols)) != len(symbols):
        raise ValueError("gnn_full_market_prep_view_symbols_invalid")
    mat = np.asarray(day_matrix, dtype=np.float32)
    if mat.ndim != 2 or mat.shape != (len(symbols), len(names)):
        raise ValueError("gnn_full_market_prep_view_matrix_invalid")
    raw_sectors = view.get("day_universe_sectors")
    if isinstance(raw_sectors, (list, tuple, np.ndarray)) and len(raw_sectors) == len(symbols):
        sectors = np.asarray([str(s) for s in raw_sectors], dtype=object)
    else:
        sectors = np.full(len(symbols), "unknown", dtype=object)
    return FullMarketGnnUniverse(
        symbols=symbols,
        node_features=mat,
        feature_names=tuple(str(n) for n in names),
        sectors=sectors,
        signal_date=str(view.get("signal_date") or ""),
        source_gcs_prefix=str(view.get("source_gcs_prefix") or "r33_prep_view"),
        source_receipt_checksum=str(view.get("receipt_checksum") or ""),
        batch_count=int(view.get("batch_count") or 0),
        feature_semantic_version=str(view.get("feature_semantic_version") or ""),
    )


def _expected_gnn_feature_names(metadata: dict[str, Any] | None) -> list[str] | None:
    meta = metadata or {}
    for key in ("feature_names", "selected_features", "features"):
        raw = meta.get(key)
        if isinstance(raw, list) and raw:
            return [str(name) for name in raw]
    return None


def _align_full_market_features(
    universe: FullMarketGnnUniverse,
    metadata: dict[str, Any] | None,
) -> np.ndarray:
    expected = _expected_gnn_feature_names(metadata)
    if expected is None:
        return np.asarray(universe.node_features, dtype=np.float32)
    index_by_name = {name: idx for idx, name in enumerate(universe.feature_names)}
    missing = [name for name in expected if name not in index_by_name]
    if missing:
        raise ArtifactValidationError(
            f"gnn_full_market_missing_features:{len(missing)}:first={missing[0]}"
        )
    col_indices = [index_by_name[name] for name in expected]
    return np.asarray(universe.node_features[:, col_indices], dtype=np.float32)


def predict_graphsage_full_market_scores(
    artifact: GraphSAGEArtifact,
    *,
    candidate_symbols: Sequence[str],
    candidate_features: np.ndarray,
    candidate_sectors: Sequence[str] | None = None,
    full_market_universe: FullMarketGnnUniverse,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Build the full-market graph (~2,040 stocks), run GraphSAGE, and return only candidate scores."""
    t0 = time.perf_counter()
    cand_syms = [str(s or "").strip() for s in candidate_symbols]
    cand_x = np.asarray(candidate_features, dtype=np.float32)
    if len(cand_syms) != len(cand_x):
        raise ValueError("gnn_full_market_candidate_length_mismatch")
    if not cand_syms:
        return np.zeros((0,), dtype=np.float32), {
            "graph_scope": "full_market_prep_universe",
            "n_nodes": len(full_market_universe.symbols),
            "n_full_market_nodes": len(full_market_universe.symbols),
            "n_candidate_nodes": 0,
            "n_background_nodes": len(full_market_universe.symbols),
            "appended_missing_candidates": 0,
            "signal_date": full_market_universe.signal_date,
        }

    full_idx_by_sym = {sym: idx for idx, sym in enumerate(full_market_universe.symbols)}
    missing_positions: list[int] = [
        pos for pos, sym in enumerate(cand_syms) if sym not in full_idx_by_sym
    ]

    meta = artifact.metadata or {}
    artifact_checksum = str(meta.get("checksum") or meta.get("artifact_checksum") or "")
    score_cache_key = (
        artifact.source_path,
        artifact.version,
        artifact_checksum,
        full_market_universe.source_gcs_prefix,
        full_market_universe.source_receipt_checksum,
        full_market_universe.signal_date,
    )

    if not missing_positions and score_cache_key in _FULL_MARKET_SCORES_CACHE:
        cached_map, cached_report = _FULL_MARKET_SCORES_CACHE[score_cache_key]
        out_scores = np.asarray([cached_map[sym] for sym in cand_syms], dtype=np.float32)
        return out_scores, {
            **cached_report,
            "n_candidate_nodes": len(cand_syms),
            "n_background_nodes": max(0, int(cached_report["n_nodes"]) - len(cand_syms)),
            "appended_missing_candidates": 0,
            "score_cache_hit": True,
            "runtime_ms": round((time.perf_counter() - t0) * 1000.0, 3),
        }

    full_x = _align_full_market_features(full_market_universe, meta)
    full_records: list[dict[str, Any]] = [
        {"sector_factor": {"sector_key": str(sec)}}
        for sec in full_market_universe.sectors.tolist()
    ]

    appended_idx_by_pos: dict[int, int] = {}
    if missing_positions:
        cand_sec_list = list(candidate_sectors or [""] * len(cand_syms))
        extra_x_rows: list[np.ndarray] = []
        extra_records: list[dict[str, Any]] = []
        base_len = len(full_x)
        for offset, pos in enumerate(missing_positions):
            appended_idx_by_pos[pos] = base_len + offset
            extra_x_rows.append(cand_x[pos : pos + 1])
            sec_val = str(cand_sec_list[pos]) if pos < len(cand_sec_list) else ""
            extra_records.append({"sector_factor": {"sector_key": sec_val}})
        graph_x = np.vstack([full_x, *extra_x_rows]).astype(np.float32)
        graph_records = full_records + extra_records
    else:
        graph_x = full_x
        graph_records = full_records

    full_scores, base_report = predict_graphsage_scores(
        artifact,
        node_features=graph_x,
        price_series=[],
        context_records=graph_records,
    )

    if not missing_positions:
        score_map = {
            sym: float(full_scores[idx])
            for idx, sym in enumerate(full_market_universe.symbols)
        }
        full_report = {
            **base_report,
            "graph_scope": "full_market_prep_universe",
            "n_nodes": int(len(graph_x)),
            "n_full_market_nodes": int(len(full_x)),
            "n_candidate_nodes": len(cand_syms),
            "n_background_nodes": max(0, int(len(graph_x)) - len(cand_syms)),
            "appended_missing_candidates": 0,
            "signal_date": full_market_universe.signal_date,
            "feature_source_prefix": full_market_universe.source_gcs_prefix,
            "feature_receipt_checksum": full_market_universe.source_receipt_checksum,
            "score_cache_hit": False,
            "runtime_ms": round((time.perf_counter() - t0) * 1000.0, 3),
        }
        if len(_FULL_MARKET_SCORES_CACHE) >= _MAX_FULL_MARKET_CACHE_ENTRIES:
            _FULL_MARKET_SCORES_CACHE.clear()
        _FULL_MARKET_SCORES_CACHE[score_cache_key] = (score_map, full_report)
        out_scores = np.asarray([score_map[sym] for sym in cand_syms], dtype=np.float32)
        return out_scores, full_report

    out_scores = np.asarray(
        [
            float(
                full_scores[full_idx_by_sym[sym]]
                if sym in full_idx_by_sym
                else full_scores[appended_idx_by_pos[pos]]
            )
            for pos, sym in enumerate(cand_syms)
        ],
        dtype=np.float32,
    )
    return out_scores, {
        **base_report,
        "graph_scope": "full_market_prep_universe",
        "n_nodes": int(len(graph_x)),
        "n_full_market_nodes": int(len(full_x)),
        "n_candidate_nodes": len(cand_syms),
        "n_background_nodes": max(0, int(len(graph_x)) - len(cand_syms)),
        "appended_missing_candidates": len(missing_positions),
        "signal_date": full_market_universe.signal_date,
        "feature_source_prefix": full_market_universe.source_gcs_prefix,
        "feature_receipt_checksum": full_market_universe.source_receipt_checksum,
        "score_cache_hit": False,
        "runtime_ms": round((time.perf_counter() - t0) * 1000.0, 3),
    }
