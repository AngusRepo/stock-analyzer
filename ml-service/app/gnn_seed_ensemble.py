"""Reusable 3-seed GraphSAGE ensemble helpers shared by formal training, serving,
rehearsal worker, and downstream 10-year research callers (Card #1050 / #1051).
"""

from __future__ import annotations

import hashlib
from typing import Any, Callable, Mapping, Sequence

import numpy as np

DEFAULT_GNN_BASE_SEED = 42
DEFAULT_GNN_N_SEEDS = 3
GNN_SEED_STRIDE = 1000
GNN_ARTIFACT_SCHEMA_V1 = "torch_graphsage_ranker_v1"
GNN_ARTIFACT_SCHEMA_V2 = "torch_graphsage_ranker_v2"
GNN_SEED_AGGREGATION = "mean_raw"


class GNNSeedEnsembleError(RuntimeError):
    """Raised when a GNN multi-seed artifact violates the 3-seed contract.

    Unlike per-symbol feature errors, this error must stop the entire GNN model
    rather than degrading to per-symbol prediction errors.
    """


def validate_gnn_n_seeds(n_seeds: Any, *, expected: int = DEFAULT_GNN_N_SEEDS) -> int:
    """Require exact integer n_seeds matching the formal 3-seed contract."""
    if isinstance(n_seeds, bool):
        raise ValueError(f"gnn_n_seeds_invalid:expected={expected}:actual={n_seeds!r}")
    try:
        resolved = int(n_seeds)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"gnn_n_seeds_invalid:expected={expected}:actual={n_seeds!r}") from exc
    if str(n_seeds).strip() != str(resolved) and not isinstance(n_seeds, int):
        raise ValueError(f"gnn_n_seeds_invalid:expected={expected}:actual={n_seeds!r}")
    if resolved != int(expected):
        raise ValueError(f"gnn_n_seeds_invalid:expected={expected}:actual={resolved}")
    return resolved


def gnn_seed_for(
    window_id: int,
    seed_k: int,
    *,
    base_seed: int = DEFAULT_GNN_BASE_SEED,
) -> int:
    """Deterministic seed schedule: base_seed + window_id + 1000 * k (k=0,1,2)."""
    if isinstance(window_id, bool) or isinstance(seed_k, bool) or isinstance(base_seed, bool):
        raise ValueError("gnn_seed_schedule_bool_forbidden")
    return int(base_seed) + int(window_id) + GNN_SEED_STRIDE * int(seed_k)


def gnn_seed_schedule(
    window_id: int,
    *,
    n_seeds: int = DEFAULT_GNN_N_SEEDS,
    base_seed: int = DEFAULT_GNN_BASE_SEED,
) -> list[int]:
    """Return the exact 3-seed schedule for a fold (or window_id=0 for full-fit)."""
    count = validate_gnn_n_seeds(n_seeds)
    return [gnn_seed_for(window_id, k, base_seed=base_seed) for k in range(count)]


def state_dict_digest(state_dict: Mapping[str, Any]) -> str:
    """Compute a deterministic SHA-256 fingerprint over all tensors in a state_dict."""
    if not isinstance(state_dict, Mapping) or not state_dict:
        raise GNNSeedEnsembleError("gnn_seed_state_dict_empty")
    hasher = hashlib.sha256()
    for key in sorted(state_dict.keys(), key=str):
        value = state_dict[key]
        hasher.update(str(key).encode("utf-8"))
        hasher.update(b"\x00")
        if hasattr(value, "detach") and hasattr(value, "cpu") and hasattr(value, "contiguous"):
            tensor = value.detach().cpu().contiguous()
            hasher.update(str(tensor.dtype).encode("utf-8"))
            hasher.update(repr(tuple(tensor.shape)).encode("utf-8"))
            arr = tensor.numpy()
            hasher.update(arr.tobytes())
        else:
            arr = np.ascontiguousarray(np.asarray(value))
            hasher.update(str(arr.dtype).encode("utf-8"))
            hasher.update(repr(tuple(arr.shape)).encode("utf-8"))
            hasher.update(arr.tobytes())
        hasher.update(b"\x01")
    return hasher.hexdigest()


def build_gnn_seed_checkpoint_payload(
    *,
    seed_entries: Sequence[tuple[int, int, Mapping[str, Any]]],
    architecture: dict[str, Any],
    metadata: dict[str, Any],
    expected_n_seeds: int = DEFAULT_GNN_N_SEEDS,
) -> dict[str, Any]:
    """Pack 3 distinct GNN seed state_dicts with NO top-level state_dict key."""
    if len(seed_entries) != int(expected_n_seeds):
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_count_mismatch:expected={expected_n_seeds}:actual={len(seed_entries)}"
        )
    packed: list[dict[str, Any]] = []
    seen_seeds: set[int] = set()
    seen_digests: set[str] = set()
    for expected_k, (seed_k, seed_val, state_dict) in enumerate(seed_entries):
        if isinstance(seed_k, bool) or int(seed_k) != expected_k:
            raise GNNSeedEnsembleError(
                f"gnn_seed_ensemble_seed_k_mismatch:expected={expected_k}:actual={seed_k!r}"
            )
        if isinstance(seed_val, bool):
            raise GNNSeedEnsembleError("gnn_seed_ensemble_seed_bool_forbidden")
        seed_int = int(seed_val)
        if seed_int in seen_seeds:
            raise GNNSeedEnsembleError(f"gnn_seed_ensemble_duplicate_seed:{seed_int}")
        seen_seeds.add(seed_int)
        digest = state_dict_digest(state_dict)
        if digest in seen_digests:
            raise GNNSeedEnsembleError("gnn_seed_ensemble_duplicate_weights")
        seen_digests.add(digest)
        packed.append({
            "seed_k": expected_k,
            "seed": seed_int,
            "state_dict": dict(state_dict),
        })
    return {
        "seeds": packed,
        "architecture": architecture,
        "metadata": metadata,
    }


def _extract_declared_seeds(meta: Mapping[str, Any]) -> tuple[int | None, list[int] | None]:
    """Extract (declared_n_seeds, declared_seeds) from metadata if present."""
    if not isinstance(meta, Mapping):
        return None, None
    declared_n: int | None = None
    declared_seeds: list[int] | None = None

    ensemble = meta.get("seed_ensemble") if isinstance(meta.get("seed_ensemble"), Mapping) else {}
    tparams = meta.get("training_params") if isinstance(meta.get("training_params"), Mapping) else {}

    for candidate_n in (meta.get("n_seeds"), ensemble.get("n_seeds"), tparams.get("n_seeds")):
        if candidate_n is not None:
            if isinstance(candidate_n, bool):
                raise GNNSeedEnsembleError(f"gnn_seed_ensemble_metadata_n_seeds_invalid:{candidate_n!r}")
            try:
                val = int(candidate_n)
            except (TypeError, ValueError) as exc:
                raise GNNSeedEnsembleError(
                    f"gnn_seed_ensemble_metadata_n_seeds_invalid:{candidate_n!r}"
                ) from exc
            if declared_n is not None and declared_n != val:
                raise GNNSeedEnsembleError(
                    f"gnn_seed_ensemble_metadata_n_seeds_conflict:{declared_n}:{val}"
                )
            declared_n = val

    for candidate_seeds in (meta.get("seeds"), ensemble.get("seeds"), tparams.get("seeds")):
        if candidate_seeds is not None:
            if not isinstance(candidate_seeds, (list, tuple)):
                raise GNNSeedEnsembleError("gnn_seed_ensemble_metadata_seeds_not_list")
            parsed: list[int] = []
            for item in candidate_seeds:
                if isinstance(item, bool):
                    raise GNNSeedEnsembleError("gnn_seed_ensemble_metadata_seed_bool")
                try:
                    parsed.append(int(item))
                except (TypeError, ValueError) as exc:
                    raise GNNSeedEnsembleError(f"gnn_seed_ensemble_metadata_seed_invalid:{item!r}") from exc
            if declared_seeds is not None and declared_seeds != parsed:
                raise GNNSeedEnsembleError(
                    f"gnn_seed_ensemble_metadata_seeds_conflict:{declared_seeds}:{parsed}"
                )
            declared_seeds = parsed

    return declared_n, declared_seeds


def load_gnn_models_from_checkpoint_payload(
    payload: Mapping[str, Any],
    *,
    metadata: Mapping[str, Any] | None,
    build_model: Callable[[dict[str, Any]], Any],
    expected_n_seeds: int = DEFAULT_GNN_N_SEEDS,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Load and validate GraphSAGE model(s) from a torch checkpoint payload.

    New multi-seed artifacts (`seeds: [{seed_k, seed, state_dict} x 3]`, no top-level
    `state_dict`) must satisfy:
      1. Exactly `expected_n_seeds` (3) entries with `seed_k == [0, 1, 2]`.
      2. Distinct integer `seed` values matching metadata declarations.
      3. Pairwise distinct `state_dict` weights.
    Any violation raises `GNNSeedEnsembleError`.

    Legacy pre-#1050 single-seed artifacts (`state_dict` at top-level, no multi-seed
    metadata declarations) remain loadable for rollback compatibility.
    """
    if not isinstance(payload, Mapping):
        raise GNNSeedEnsembleError("gnn_checkpoint_payload_not_dict")

    embedded_meta = payload.get("metadata") if isinstance(payload.get("metadata"), Mapping) else {}
    external_meta = metadata if isinstance(metadata, Mapping) else {}
    merged_meta = {**dict(embedded_meta), **dict(external_meta)}

    architecture = payload.get("architecture")
    if not isinstance(architecture, Mapping):
        architecture = (
            merged_meta.get("architecture")
            if isinstance(merged_meta.get("architecture"), Mapping)
            else {}
        )
    architecture_dict = dict(architecture)

    model_type = str(architecture_dict.get("type") or merged_meta.get("model_type") or "").lower()
    if model_type not in {"graphsage", "graphsage_ranker", "cross_stock_graphsage"}:
        raise RuntimeError("GNN artifact is not declared as GraphSAGE")

    declares_multi_seed = (
        "seeds" in payload
        or merged_meta.get("artifact_schema") == GNN_ARTIFACT_SCHEMA_V2
        or merged_meta.get("n_seeds") is not None
        or merged_meta.get("seeds") is not None
        or merged_meta.get("seed_ensemble") is not None
        or (
            isinstance(merged_meta.get("training_params"), Mapping)
            and (
                merged_meta["training_params"].get("n_seeds") is not None
                or merged_meta["training_params"].get("seeds") is not None
            )
        )
    )

    if not declares_multi_seed:
        state_dict = payload.get("state_dict")
        if not isinstance(state_dict, dict):
            raise RuntimeError("GNN artifact missing state_dict")
        model = build_model(architecture_dict)
        model.load_state_dict(state_dict)
        model.eval()
        return (model,), {
            "mode": "legacy_single_seed",
            "n_seeds": 1,
            "seeds": None,
            "aggregation": "single_seed",
        }

    if "state_dict" in payload and payload.get("state_dict") is not None:
        raise GNNSeedEnsembleError("gnn_seed_ensemble_top_level_state_dict_forbidden")

    raw_seeds = payload.get("seeds")
    if not isinstance(raw_seeds, list):
        raise GNNSeedEnsembleError("gnn_seed_ensemble_missing_seeds_list")
    if len(raw_seeds) != int(expected_n_seeds):
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_count_mismatch:expected={expected_n_seeds}:actual={len(raw_seeds)}"
        )

    ext_n, ext_seeds = _extract_declared_seeds(external_meta)
    emb_n, emb_seeds = _extract_declared_seeds(embedded_meta)
    if ext_n is not None and emb_n is not None and ext_n != emb_n:
        raise GNNSeedEnsembleError(f"gnn_seed_ensemble_metadata_n_seeds_conflict:{ext_n}:{emb_n}")
    if ext_seeds is not None and emb_seeds is not None and ext_seeds != emb_seeds:
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_metadata_seeds_conflict:{ext_seeds}:{emb_seeds}"
        )
    declared_n = ext_n if ext_n is not None else emb_n
    declared_seeds = ext_seeds if ext_seeds is not None else emb_seeds
    if declared_n is not None and declared_n != int(expected_n_seeds):
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_metadata_n_seeds_mismatch:expected={expected_n_seeds}:actual={declared_n}"
        )
    if declared_seeds is None:
        raise GNNSeedEnsembleError("gnn_seed_ensemble_metadata_missing_seeds")
    if len(declared_seeds) != int(expected_n_seeds):
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_metadata_seeds_count_mismatch:expected={expected_n_seeds}:actual={len(declared_seeds)}"
        )

    loaded_models: list[Any] = []
    loaded_seeds: list[int] = []
    weight_digests: list[str] = []
    seen_seeds: set[int] = set()
    seen_digests: set[str] = set()

    for expected_k, entry in enumerate(raw_seeds):
        if not isinstance(entry, Mapping):
            raise GNNSeedEnsembleError(f"gnn_seed_ensemble_entry_invalid:seed_k={expected_k}")
        seed_k = entry.get("seed_k")
        if isinstance(seed_k, bool) or seed_k != expected_k:
            raise GNNSeedEnsembleError(
                f"gnn_seed_ensemble_seed_k_mismatch:expected={expected_k}:actual={seed_k!r}"
            )
        seed_val = entry.get("seed")
        if isinstance(seed_val, bool) or not isinstance(seed_val, int):
            raise GNNSeedEnsembleError(
                f"gnn_seed_ensemble_seed_invalid:seed_k={expected_k}:actual={seed_val!r}"
            )
        if seed_val in seen_seeds:
            raise GNNSeedEnsembleError(f"gnn_seed_ensemble_duplicate_seed:{seed_val}")
        seen_seeds.add(seed_val)
        state_dict = entry.get("state_dict")
        if not isinstance(state_dict, Mapping) or not state_dict:
            raise GNNSeedEnsembleError(f"gnn_seed_ensemble_missing_state_dict:seed_k={expected_k}")
        digest = state_dict_digest(state_dict)
        if digest in seen_digests:
            raise GNNSeedEnsembleError(
                f"gnn_seed_ensemble_duplicate_weights:seed_k={expected_k}:seed={seed_val}"
            )
        seen_digests.add(digest)

        model = build_model(architecture_dict)
        try:
            model.load_state_dict(state_dict)
        except Exception as exc:  # noqa: BLE001
            raise GNNSeedEnsembleError(
                f"gnn_seed_ensemble_state_dict_load_failed:seed_k={expected_k}:{exc}"
            ) from exc
        model.eval()
        loaded_models.append(model)
        loaded_seeds.append(seed_val)
        weight_digests.append(digest)

    if declared_seeds is not None and loaded_seeds != declared_seeds:
        raise GNNSeedEnsembleError(
            f"gnn_seed_ensemble_metadata_seed_mismatch:expected={declared_seeds}:actual={loaded_seeds}"
        )

    return tuple(loaded_models), {
        "mode": "multi_seed",
        "n_seeds": int(expected_n_seeds),
        "seeds": loaded_seeds,
        "aggregation": GNN_SEED_AGGREGATION,
        "weight_digests": weight_digests,
    }


def average_gnn_seed_scores(per_seed_scores: Sequence[np.ndarray]) -> np.ndarray:
    """Average raw per-seed prediction arrays; 1-seed input returns bit-identical array."""
    if not per_seed_scores:
        raise GNNSeedEnsembleError("gnn_seed_ensemble_empty_predictions")
    if len(per_seed_scores) == 1:
        return np.asarray(per_seed_scores[0], dtype=np.float32).reshape(-1)
    stacked = np.stack(
        [np.asarray(scores, dtype=np.float32).reshape(-1) for scores in per_seed_scores],
        axis=0,
    )
    return np.mean(stacked, axis=0, dtype=np.float32).reshape(-1)


def predict_gnn_models_scores(
    models: Sequence[Any],
    x_tensor: Any,
    edge_index_tensor: Any,
    *,
    apply_sigmoid: bool = False,
) -> tuple[np.ndarray, list[np.ndarray]]:
    """Run one or more GraphSAGE models over a shared graph snapshot and average raw scores."""
    import torch

    if not models:
        raise GNNSeedEnsembleError("gnn_seed_ensemble_empty_models")
    per_seed: list[np.ndarray] = []
    with torch.no_grad():
        for model in models:
            model.eval()
            out = model(x_tensor, edge_index_tensor)
            if apply_sigmoid:
                out = torch.sigmoid(out)
            per_seed.append(out.detach().cpu().numpy().reshape(-1).astype(np.float32, copy=False))
    return average_gnn_seed_scores(per_seed), per_seed
