"""Zero-pickle `.npz` serializer and fail-closed loader for sklearn ExtraTreesRegressor.

Implements Card #715 (SPEC r3 §3.2 B):
- Format: `extratrees-npz-v1` compressed `.npz` with zero `dtype=object` arrays.
- Security validation on load:
  1. Loads archive strictly via `load_oof_npz(..., legacy=False)` (`allow_pickle=False`,
     eager `.npy` header check rejecting any `dtype=object`, Zip-Slip, or non-`.npy`).
  2. Fails closed on `format_version`, `estimator_class`, `sklearn_version`, or
     `nodes_dtype_descr` mismatch.
  3. Validates every tree's topology before calling `Tree.__setstate__`:
     - `left_child`, `right_child` in `[-1, node_count)`
     - Leaf nodes must have both children == -1
     - Non-leaf nodes must satisfy strict forward DAG (`left > idx` and `right > idx`)
       and `0 <= feature < n_features_in`
     - `feature` in `[-2, n_features_in)`
     - `values.shape == (node_count, n_outputs, 1)` with all finite `float64` entries.
  4. Reconstructs a native `sklearn.ensemble.ExtraTreesRegressor` (native `.predict()` and
     `shap.TreeExplainer` compatibility; bit-exact with `n_jobs=1`).
"""
from __future__ import annotations

import io
import json
from typing import Any

import numpy as np

from .oof_npz_safe import load_oof_npz

EXTRATREES_NPZ_FORMAT_VERSION = "extratrees-npz-v1"
EXTRATREES_ESTIMATOR_CLASS = "sklearn.ensemble.ExtraTreesRegressor"


def _sanitize_estimator_params(params: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in params.items():
        if value is None or isinstance(value, (bool, int, float, str)):
            out[str(key)] = value
        elif isinstance(value, np.integer):
            out[str(key)] = int(value)
        elif isinstance(value, np.floating):
            out[str(key)] = float(value)
        elif isinstance(value, np.bool_):
            out[str(key)] = bool(value)
        elif isinstance(value, (list, tuple)):
            out[str(key)] = [
                int(v) if isinstance(v, np.integer)
                else float(v) if isinstance(v, np.floating)
                else v
                for v in value
            ]
        else:
            raise ValueError(f"extratrees_npz_unsupported_param:{key}:{type(value).__name__}")
    return out


def save_extratrees_npz(model: Any) -> bytes:
    """Serialize a fitted `ExtraTreesRegressor` into zero-pickle `extratrees-npz-v1` bytes."""
    import sklearn
    from sklearn.ensemble import ExtraTreesRegressor
    from sklearn.tree._tree import NODE_DTYPE

    if not isinstance(model, ExtraTreesRegressor):
        raise ValueError(f"extratrees_npz_invalid_estimator:{type(model).__name__}")
    estimators = getattr(model, "estimators_", None)
    if not estimators:
        raise ValueError("extratrees_npz_unfitted_estimator")

    n_features_in = int(model.n_features_in_)
    n_outputs = int(model.n_outputs_)
    n_estimators = int(len(estimators))

    meta = {
        "format_version": EXTRATREES_NPZ_FORMAT_VERSION,
        "estimator_class": EXTRATREES_ESTIMATOR_CLASS,
        "sklearn_version": str(sklearn.__version__),
        "nodes_dtype_descr": [list(item) for item in NODE_DTYPE.descr],
        "n_features_in": n_features_in,
        "n_outputs": n_outputs,
        "n_estimators": n_estimators,
        "estimator_params": _sanitize_estimator_params(model.get_params(deep=False)),
    }

    arrays: dict[str, np.ndarray] = {
        "meta": np.asarray(json.dumps(meta, sort_keys=True, allow_nan=False), dtype=str),
    }
    for idx, est in enumerate(estimators):
        state = est.tree_.__getstate__()
        nodes = np.ascontiguousarray(state["nodes"], dtype=NODE_DTYPE)
        values = np.ascontiguousarray(state["values"], dtype=np.float64)
        max_depth = np.asarray(int(state["max_depth"]), dtype=np.int64)
        arrays[f"t{idx}_nodes"] = nodes
        arrays[f"t{idx}_values"] = values
        arrays[f"t{idx}_max_depth"] = max_depth

    for key, arr in arrays.items():
        if arr.dtype.hasobject:
            raise ValueError(f"extratrees_npz_object_dtype_forbidden:{key}")

    buf = io.BytesIO()
    np.savez_compressed(buf, **arrays)
    return buf.getvalue()


def _validate_tree_arrays(
    *,
    tree_idx: int,
    nodes: np.ndarray,
    values: np.ndarray,
    max_depth: int,
    n_features_in: int,
    n_outputs: int,
    expected_node_dtype: np.dtype,
) -> int:
    if nodes.ndim != 1 or len(nodes) == 0:
        raise ValueError(f"extratrees_npz_empty_nodes:t{tree_idx}")
    if nodes.dtype != expected_node_dtype:
        raise ValueError(f"extratrees_npz_nodes_dtype_mismatch:t{tree_idx}")
    if max_depth < 0:
        raise ValueError(f"extratrees_npz_invalid_max_depth:t{tree_idx}:{max_depth}")

    node_count = int(len(nodes))
    expected_values_shape = (node_count, n_outputs, 1)
    if values.shape != expected_values_shape or values.dtype != np.float64:
        raise ValueError(
            f"extratrees_npz_invalid_values:t{tree_idx}:{values.shape}:{values.dtype}"
        )
    if not np.isfinite(values).all():
        raise ValueError(f"extratrees_npz_non_finite_values:t{tree_idx}")

    left = nodes["left_child"]
    right = nodes["right_child"]
    feature = nodes["feature"]

    if not bool(((left >= -1) & (left < node_count)).all()):
        raise ValueError(f"extratrees_npz_left_child_out_of_bounds:t{tree_idx}")
    if not bool(((right >= -1) & (right < node_count)).all()):
        raise ValueError(f"extratrees_npz_right_child_out_of_bounds:t{tree_idx}")
    if not bool(((feature >= -2) & (feature < n_features_in)).all()):
        raise ValueError(f"extratrees_npz_feature_out_of_bounds:t{tree_idx}")

    indices = np.arange(node_count, dtype=np.int64)
    is_leaf_left = left == -1
    is_leaf_right = right == -1
    if not bool(np.array_equal(is_leaf_left, is_leaf_right)):
        raise ValueError(f"extratrees_npz_asymmetric_leaf:t{tree_idx}")

    internal = ~is_leaf_left
    if bool(internal.any()):
        if not bool(((left[internal] > indices[internal]) & (right[internal] > indices[internal])).all()):
            raise ValueError(f"extratrees_npz_non_dag_topology:t{tree_idx}")
        if not bool(((feature[internal] >= 0) & (feature[internal] < n_features_in)).all()):
            raise ValueError(f"extratrees_npz_internal_feature_invalid:t{tree_idx}")

    return node_count


def load_extratrees_npz(raw_or_buf: Any) -> Any:
    """Load and validate an `extratrees-npz-v1` archive into a native `ExtraTreesRegressor`."""
    import sklearn
    from sklearn.ensemble import ExtraTreesRegressor
    from sklearn.tree import ExtraTreeRegressor
    from sklearn.tree._tree import NODE_DTYPE, Tree

    data = load_oof_npz(raw_or_buf, legacy=False)
    if "meta" not in data:
        raise ValueError("extratrees_npz_missing_meta")

    def _reject_nan(token: str) -> Any:
        raise ValueError(f"extratrees_npz_invalid_json_constant:{token}")

    meta = json.loads(str(data["meta"].item()), parse_constant=_reject_nan)
    if not isinstance(meta, dict):
        raise ValueError("extratrees_npz_invalid_meta")
    if meta.get("format_version") != EXTRATREES_NPZ_FORMAT_VERSION:
        raise ValueError(f"extratrees_npz_format_version_mismatch:{meta.get('format_version')}")
    if meta.get("estimator_class") != EXTRATREES_ESTIMATOR_CLASS:
        raise ValueError(f"extratrees_npz_estimator_class_mismatch:{meta.get('estimator_class')}")
    if str(meta.get("sklearn_version") or "") != str(sklearn.__version__):
        raise ValueError(
            f"extratrees_npz_sklearn_version_mismatch:{meta.get('sklearn_version')}!={sklearn.__version__}"
        )
    expected_descr = [list(item) for item in NODE_DTYPE.descr]
    if meta.get("nodes_dtype_descr") != expected_descr:
        raise ValueError("extratrees_npz_nodes_dtype_descr_mismatch")

    n_features_in = int(meta.get("n_features_in") or 0)
    n_outputs = int(meta.get("n_outputs") or 0)
    n_estimators = int(meta.get("n_estimators") or 0)
    if n_features_in < 1 or n_outputs < 1 or n_estimators < 1:
        raise ValueError("extratrees_npz_invalid_dimensions")

    raw_params = meta.get("estimator_params")
    if raw_params is None:
        raw_params = {}
    if not isinstance(raw_params, dict):
        raise ValueError("extratrees_npz_invalid_estimator_params")

    valid_param_keys = set(ExtraTreesRegressor().get_params(deep=False).keys())
    unknown_keys = sorted(set(raw_params.keys()) - valid_param_keys)
    if unknown_keys:
        raise ValueError(f"extratrees_npz_unknown_estimator_params:{unknown_keys}")
    model = ExtraTreesRegressor(**raw_params)

    tree_param_names = set(ExtraTreeRegressor().get_params(deep=False).keys())
    base_tree_params = {k: v for k, v in raw_params.items() if k in tree_param_names}

    estimators: list[ExtraTreeRegressor] = []
    n_classes = np.array([1], dtype=np.intp)
    for idx in range(n_estimators):
        nodes_key = f"t{idx}_nodes"
        values_key = f"t{idx}_values"
        depth_key = f"t{idx}_max_depth"
        if nodes_key not in data or values_key not in data or depth_key not in data:
            raise ValueError(f"extratrees_npz_missing_tree:t{idx}")
        nodes = np.ascontiguousarray(data[nodes_key])
        values = np.ascontiguousarray(data[values_key])
        max_depth = int(np.asarray(data[depth_key]).item())

        node_count = _validate_tree_arrays(
            tree_idx=idx,
            nodes=nodes,
            values=values,
            max_depth=max_depth,
            n_features_in=n_features_in,
            n_outputs=n_outputs,
            expected_node_dtype=NODE_DTYPE,
        )

        tree = Tree(n_features_in, n_classes, n_outputs)
        tree.__setstate__({
            "max_depth": max_depth,
            "node_count": node_count,
            "nodes": np.ascontiguousarray(nodes, dtype=NODE_DTYPE),
            "values": np.ascontiguousarray(values, dtype=np.float64),
        })

        est = ExtraTreeRegressor(**base_tree_params)
        est.tree_ = tree
        est.n_features_in_ = n_features_in
        est.n_outputs_ = n_outputs
        est.max_features_ = n_features_in
        estimators.append(est)

    model.estimator_ = ExtraTreeRegressor(**base_tree_params)
    model.estimators_ = estimators
    model.n_features_in_ = n_features_in
    model.n_outputs_ = n_outputs
    return model
