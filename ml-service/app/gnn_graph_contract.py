from __future__ import annotations

from typing import Any

import numpy as np

GNN_GRAPH_SEMANTIC_VERSION = "gnn-same-date-feature-cosine-sector-v2"


def _normalized_sector_labels(sectors: np.ndarray) -> np.ndarray:
    missing = {"", "0", "0.0", "nan", "none", "null", "unknown", "n/a"}
    return np.asarray([
        "" if str(value).strip().lower() in missing else str(value).strip()
        for value in np.asarray(sectors).reshape(-1)
    ])


def _top_k_neighbours(absolute: np.ndarray, k: int) -> tuple[np.ndarray, np.ndarray]:
    """(row, column) of each row's first k columns in np.lexsort((node_ids, -absolute[row])) order: largest
    |cos| first, equal values by ascending column. Exact: the k-th largest value per row, every column above
    it, then the lowest columns equal to it until k are taken (the row itself included, as in the ranking)."""
    n = absolute.shape[1]
    kth = np.partition(absolute, n - k, axis=1)[:, n - k:n - k + 1]
    above = absolute > kth
    ties = absolute == kth
    room = k - above.sum(axis=1, keepdims=True)
    take = above | ties
    crowded = ties.sum(axis=1) > room[:, 0]  # rows with more boundary ties than free slots
    if crowded.any():
        boundary = ties[crowded]
        take[crowded] = above[crowded] | (boundary & (np.cumsum(boundary, axis=1) <= room[crowded]))
    rows, cols = np.nonzero(take)
    return rows.astype(np.int64, copy=False), cols.astype(np.int64, copy=False)


def build_feature_sector_edge_index(
    node_features: np.ndarray,
    sectors: np.ndarray,
    *,
    top_k: int,
    threshold: float,
) -> tuple[np.ndarray, dict[str, Any]]:
    """Canonical train/serve graph; same inputs must produce identical edges."""

    x = np.asarray(node_features, dtype=np.float32)
    labels = _normalized_sector_labels(sectors)
    n_nodes = int(x.shape[0])
    if labels.shape[0] != n_nodes:
        raise ValueError("gnn_graph_sector_length_mismatch")
    if n_nodes <= 1:
        return np.zeros((2, 0), dtype=np.int64), {
            "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
            "edge_source": "same_date_feature_cosine_plus_sector",
            "n_nodes": n_nodes,
            "edge_count": 0,
            "top_k": 0,
            "threshold": float(threshold),
        }

    norms = np.linalg.norm(x, axis=1, keepdims=True)
    normalized = x / np.where(norms > 1e-9, norms, 1.0)
    similarity = np.nan_to_num(
        normalized @ normalized.T,
        nan=0.0,
        posinf=0.0,
        neginf=0.0,
    )
    np.fill_diagonal(similarity, 0.0)
    absolute = np.abs(similarity)
    k = max(1, min(int(top_k), n_nodes - 1))
    left, right = _top_k_neighbours(absolute, k)
    keep = left != right
    left, right = left[keep], right[keep]
    # Scalar semantics of the per-pair rule: a float32 |cos| against the Python-float threshold compares in
    # float64 (an array compare would round the threshold to float32 first and admit e.g. |cos| == f32(0.7)).
    above = absolute[left, right].astype(np.float64) >= float(threshold)
    same_sector = (labels[left] != "") & (labels[left] == labels[right])
    chosen = above | same_sector
    left, right = left[chosen], right[chosen]
    if left.size:
        # Undirected, de-duplicated, sorted by (left, right): the order sorted() gave the set of pairs.
        codes = np.unique(np.concatenate([left * n_nodes + right, right * n_nodes + left]))
    else:
        chain = np.arange(n_nodes - 1, dtype=np.int64)
        codes = np.unique(np.concatenate([chain * n_nodes + chain + 1, (chain + 1) * n_nodes + chain]))
    # (E, 2) rows transposed, as np.asarray(sorted(pairs)).T laid it out.
    edge_index = np.stack([codes // n_nodes, codes % n_nodes], axis=1).astype(np.int64, copy=False).T
    return edge_index, {
        "semantic_version": GNN_GRAPH_SEMANTIC_VERSION,
        "edge_source": "same_date_feature_cosine_plus_sector",
        "n_nodes": n_nodes,
        "edge_count": int(edge_index.shape[1]),
        "top_k": k,
        "threshold": float(threshold),
    }
