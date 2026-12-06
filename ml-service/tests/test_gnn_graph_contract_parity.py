"""The vectorized build_feature_sector_edge_index returns exactly the edges of the per-row lexsort loop it
replaced (kept below as the reference): same values, dtype, shape, order and memory layout. Serving
(gnn_batch_runtime) and training (gnn_training) share the function, so any difference changes live scores."""
import numpy as np
import pytest

from app.gnn_graph_contract import _normalized_sector_labels, build_feature_sector_edge_index


def reference_edge_index(node_features, sectors, *, top_k, threshold):
    """The pre-2026-12-03 implementation, verbatim (edge part)."""
    x = np.asarray(node_features, dtype=np.float32)
    labels = _normalized_sector_labels(sectors)
    n_nodes = int(x.shape[0])
    if labels.shape[0] != n_nodes:
        raise ValueError("gnn_graph_sector_length_mismatch")
    if n_nodes <= 1:
        return np.zeros((2, 0), dtype=np.int64), 0
    norms = np.linalg.norm(x, axis=1, keepdims=True)
    normalized = x / np.where(norms > 1e-9, norms, 1.0)
    similarity = np.nan_to_num(normalized @ normalized.T, nan=0.0, posinf=0.0, neginf=0.0)
    np.fill_diagonal(similarity, 0.0)
    absolute = np.abs(similarity)
    k = max(1, min(int(top_k), n_nodes - 1))
    edges: set[tuple[int, int]] = set()
    node_ids = np.arange(n_nodes)
    for left in range(n_nodes):
        ranked = np.lexsort((node_ids, -absolute[left]))[:k]
        for right_raw in ranked:
            right = int(right_raw)
            if left == right:
                continue
            same_sector = bool(labels[left]) and labels[left] == labels[right]
            if absolute[left, right] >= float(threshold) or same_sector:
                edges.add((left, right))
                edges.add((right, left))
    if not edges:
        for left in range(n_nodes - 1):
            edges.add((left, left + 1))
            edges.add((left + 1, left))
    return np.asarray(sorted(edges), dtype=np.int64).T, k


def assert_same(x, sectors, top_k=8, threshold=0.25):
    expected, k = reference_edge_index(x, sectors, top_k=top_k, threshold=threshold)
    actual, report = build_feature_sector_edge_index(x, sectors, top_k=top_k, threshold=threshold)
    assert actual.dtype == expected.dtype == np.int64
    assert actual.shape == expected.shape
    assert np.array_equal(actual, expected)
    assert actual.flags.c_contiguous == expected.flags.c_contiguous
    assert actual.flags.f_contiguous == expected.flags.f_contiguous
    assert report["edge_count"] == expected.shape[1] and report["top_k"] == k
    return expected.shape[1]


RNG = np.random.default_rng(7)
N = 300
SECTORS = RNG.choice([str(i) for i in range(30)] + ["", "nan", "unknown", "0", "None"], size=N)
X = RNG.standard_normal((N, 131)).astype(np.float32)


def _cases():
    xd = X.copy(); xd[50:200] = xd[0]
    xn = X.copy(); xn[::7, 3] = np.nan; xn[5] = np.nan
    xi = X.copy(); xi[::11, 2] = np.inf; xi[3, 4] = -np.inf
    xc = X.copy(); xc[:, :60] = 0; xc[:, 60:90] = 3.0
    xh = X.copy(); xh[:N // 2] = 0
    return {
        "baseline": (X, SECTORS, 8, 0.25),
        "all_identical_rows": (np.ones((N, 131), np.float32), SECTORS, 8, 0.25),
        "all_zero": (np.zeros((N, 131), np.float32), SECTORS, 8, 0.25),
        "150_duplicate_rows": (xd, SECTORS, 8, 0.25),
        "binary_features_heavy_ties": (RNG.integers(0, 2, (N, 6)).astype(np.float32), SECTORS, 8, 0.25),
        "sign_features": (RNG.choice([-1, 0, 1], (N, 4)).astype(np.float32), SECTORS, 8, 0.25),
        "nan_cells_and_rows": (xn, SECTORS, 8, 0.25),
        "inf_cells": (xi, SECTORS, 8, 0.25),
        "constant_columns": (xc, SECTORS, 8, 0.25),
        "clipped_like": (np.clip(np.round(X * 2), -5, 5).astype(np.float32), SECTORS, 8, 0.25),
        "single_sector": (X, np.array(["24"] * N), 8, 0.25),
        "all_missing_sector": (X, np.array([""] * N), 8, 0.25),
        "threshold_0": (X, SECTORS, 8, 0.0),
        "no_cos_edges_no_sector_chain_fallback": (X, np.array([""] * N), 8, 1.1),
        "no_cos_edges_sector_only": (X, SECTORS, 8, 1.1),
        "k_gt_n": (X[:5], SECTORS[:5], 8, 0.25),
        "k_eq_n_minus_1": (X[:9], SECTORS[:9], 8, 0.25),
        "k_1": (X, SECTORS, 1, 0.25),
        "k_50": (X, SECTORS, 50, 0.25),
        "k_0_clamps_to_1": (X, SECTORS, 0, 0.25),
        "n_1": (X[:1], SECTORS[:1], 8, 0.25),
        "n_2": (X[:2], SECTORS[:2], 8, 0.25),
        "n_3_zero": (np.zeros((3, 131), np.float32), SECTORS[:3], 8, 0.25),
        "one_feature_column": (X[:, :1], SECTORS, 8, 0.25),
        "tiny_norm": ((X * 1e-12).astype(np.float32), SECTORS, 8, 0.25),
        "half_zero_rows": (xh, SECTORS, 8, 0.25),
        "float64_input": (X.astype(np.float64) * 1.000000001, SECTORS, 8, 0.25),
        "integer_sectors": (X, RNG.integers(0, 5, N), 8, 0.25),
    }


@pytest.mark.parametrize("name", sorted(_cases()))
def test_named_edge_cases_match_the_lexsort_reference(name):
    x, sectors, top_k, threshold = _cases()[name]
    assert_same(x, sectors, top_k, threshold)


def _cos_exactly(t32):
    """A 2-feature row whose float32 |cos| with [1, 0], computed as the builder does, is exactly t32."""
    a = np.float32(t32)
    b = np.float32(np.sqrt(1 - np.float64(a) ** 2))
    for step in range(200):
        for candidate in (b, np.float32(-1) * b):
            x = np.asarray([[1, 0], [a, candidate]], dtype=np.float32)
            norms = np.linalg.norm(x, axis=1, keepdims=True)
            unit = x / np.where(norms > 1e-9, norms, 1.0)
            if np.abs(unit @ unit.T)[0, 1] == t32:
                return [float(a), float(candidate)]
        b = np.nextafter(b, np.float32(1) if step % 2 else np.float32(0))
    raise AssertionError("no exact row")


@pytest.mark.parametrize("threshold", [0.7, 0.35, 0.45, 0.65, 0.9999])
def test_threshold_not_representable_in_float32_compares_like_the_scalar_loop(threshold):
    # float32(threshold) < threshold here, and every other row has |cos| == float32(threshold) with row 0:
    # the scalar rule compares in float64 and drops those edges (an array compare in float32 would keep them).
    t32 = np.float32(threshold)
    assert float(t32) < threshold
    rows = np.asarray([[1.0, 0.0]] + [_cos_exactly(t32)] * 12, dtype=np.float32)
    sectors = np.array([""] * len(rows))
    edges = assert_same(rows, sectors, 8, threshold)
    actual, _ = build_feature_sector_edge_index(rows, sectors, top_k=8, threshold=threshold)
    assert 0 not in set(actual[0].tolist())  # row 0 kept no edge: |cos| == f32(t) < t
    assert edges > 0
    assert_same(rows, sectors, 8, float(t32))  # at float32(t) itself they are edges


def test_mismatched_sector_length_raises_like_before():
    with pytest.raises(ValueError, match="gnn_graph_sector_length_mismatch"):
        build_feature_sector_edge_index(X[:4], SECTORS[:3], top_k=8, threshold=0.25)


def test_fuzz_matches_the_lexsort_reference():
    rng = np.random.default_rng(20261203)
    for trial in range(400):
        n = int(rng.integers(1, 90))
        f = int(rng.integers(1, 8))
        k = int(rng.integers(0, 12))
        mode = trial % 5
        if mode < 2:
            x = rng.integers(-1, 2, (n, f)).astype(np.float32)
        elif mode == 4:
            x = rng.standard_normal((n, f)).astype(np.float32)
        else:
            x = np.round(rng.standard_normal((n, f)), int(rng.integers(0, 2))).astype(np.float32)
        if mode == 1:
            x[rng.random(n) < 0.3] = 0
        if mode == 3:
            x[rng.random((n, f)) < 0.05] = np.nan
        sectors = rng.choice(["a", "b", "", "nan", "c"], size=n)
        threshold = float(rng.choice([0, 0.25, 0.5, 0.7, 0.9999, 1.0, 1.5]))
        assert_same(x, sectors, k, threshold)


def test_production_sized_date_matches_the_lexsort_reference():
    rng = np.random.default_rng(1)
    n = 1875
    x = rng.standard_normal((n, 131)).astype(np.float32)
    x[:, :40] += rng.standard_normal((n, 1)).astype(np.float32) * 2
    x[rng.random(n) < 0.03] = 0.0
    x = np.clip(np.round(x, 1), -5, 5)
    sectors = rng.choice([str(i) for i in range(30)] + [""], size=n)
    assert assert_same(x, sectors, 8, 0.25) > n
