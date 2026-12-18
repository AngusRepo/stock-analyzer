"""TabM torch artifact serving for the TabM alpha family.

TabM is a formal L3 slot. Production serving must load a registered torch
artifact, not a legacy joblib object.
"""

from __future__ import annotations

from dataclasses import dataclass
import io
import json
from typing import Any

import numpy as np

from .artifact_contract import ArtifactValidationError, verify_artifact_bytes
from . import torch_safe_load
from .tabm_output_contract import MEMBER_CONTRACT, member_rank_prediction, validate_output_contract

MODEL_NAME = "TabM"

_ARTIFACT_CACHE: dict[tuple[str, ...], "TabMArtifact"] = {}


@dataclass(frozen=True)
class TabMArtifact:
    model: Any
    metadata: dict
    source_path: str
    version: str


def clear_tabm_artifact_cache() -> None:
    _ARTIFACT_CACHE.clear()


def _get_bucket():
    from .model_store import _get_bucket as _shared_get_bucket

    bucket = _shared_get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")
    return bucket


def _active_tabm_entry(pool: dict | None = None, model_name: str = MODEL_NAME) -> dict:
    """model_name: TabM, or a TabM market-conditioner challenger alias (its own pool entry)."""
    from .model_serving_contract import gcs_path_for, load_pool

    snapshot = pool or load_pool()
    if not snapshot:
        raise RuntimeError("model_pool.json unavailable; TabM torch runtime fails closed")
    entry = (snapshot.get("models") or {}).get(model_name)
    if not isinstance(entry, dict):
        raise RuntimeError(f"{model_name} missing from model_pool.models")
    if model_name != MODEL_NAME and not str(entry.get("gcs_path") or "").strip():
        raise RuntimeError(f"{model_name} active model_pool entry is missing gcs_path")
    status = str(entry.get("status") or "retired")
    if status not in {"active", "degraded"}:
        raise RuntimeError(f"TabM skipped by model_pool status={status}")
    version = str(entry.get("version") or "").strip()
    if not version:
        raise RuntimeError("TabM active model_pool entry is missing version")
    resolved = {
        **entry,
        "version": version,
        "gcs_path": str(entry.get("gcs_path") or gcs_path_for(MODEL_NAME, version)),
    }
    if str(entry.get("serving_owner") or "") == "frozen_pipeline_modal_serving_manifest":
        for key in ("gcs_path", "metadata_path", "checksum", "serving_artifact_id"):
            if not str(resolved.get(key) or "").strip():
                raise RuntimeError(f"TabM frozen artifact identity missing {key}")
    return resolved


def _metadata_path_for(artifact_path: str, version: str) -> str:
    folder = artifact_path.rsplit("/", 1)[0]
    return f"{folder}/metadata_{version}.json"


def _build_tabm_ranker(config: dict, metadata: dict):
    from tabm import TabM

    n_features = int(
        config.get("n_features")
        or config.get("input_dim")
        or metadata.get("feature_count")
        or len(metadata.get("feature_names") or [])
        or 0
    )
    if n_features <= 0:
        raise RuntimeError("TabM artifact architecture missing n_features")

    try:
        return TabM.make(n_num_features=n_features, cat_cardinalities=[], d_out=1)
    except TypeError:
        return TabM.make(n_num_features=n_features, d_out=1)


def load_tabm_artifact(pool: dict | None = None, model_name: str = MODEL_NAME) -> TabMArtifact:
    """Load the active TabM torch artifact (or a TabM challenger alias's) from model_pool.json."""

    entry = _active_tabm_entry(pool, model_name)
    artifact_path = str(entry["gcs_path"])
    version = str(entry["version"])
    metadata_path = str(entry.get("metadata_path") or "").strip()
    expected_checksum = str(entry.get("checksum") or "").strip().lower()
    artifact_id = str(entry.get("serving_artifact_id") or "").strip()
    if not metadata_path:
        metadata_path = _metadata_path_for(artifact_path, version)
    if not artifact_path.endswith((".pt", ".pth")):
        raise RuntimeError(
            "TabM production artifact must be a .pt/.pth torch artifact; "
            f"got {artifact_path}"
        )

    cache_key = (artifact_path, metadata_path, version, artifact_id, expected_checksum)
    if cache_key in _ARTIFACT_CACHE:
        return _ARTIFACT_CACHE[cache_key]

    bucket = _get_bucket()
    blob = bucket.blob(artifact_path)
    if not blob.exists():
        raise RuntimeError(f"TabM artifact missing in GCS: {artifact_path}")

    buf = io.BytesIO()
    blob.download_to_file(buf)
    raw = buf.getvalue()
    meta_blob = bucket.blob(metadata_path)
    if not meta_blob.exists():
        raise RuntimeError("TabM production artifact metadata is missing")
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
        raise RuntimeError("TabM registry metadata model missing")
    if frozen_owner and not metadata_version:
        raise RuntimeError("TabM registry metadata version missing")
    if metadata_model and metadata_model != model_name:
        raise RuntimeError("TabM registry metadata model mismatch")
    if model_name != MODEL_NAME and metadata_model != model_name:
        raise RuntimeError("TabM challenger registry metadata model missing")
    if metadata_version and metadata_version != version:
        raise RuntimeError("TabM registry metadata version mismatch")
    if metadata_artifact_id and artifact_id and metadata_artifact_id != artifact_id:
        raise RuntimeError("TabM registry metadata artifact id mismatch")
    if expected_checksum and metadata_checksum != expected_checksum:
        raise RuntimeError("TabM registry/metadata checksum mismatch")
    try:
        metadata["artifact_integrity_report"] = verify_artifact_bytes(
            raw,
            expected_checksum or metadata_checksum,
            artifact_name=artifact_path,
        )
    except ArtifactValidationError as exc:
        raise RuntimeError(f"TabM artifact integrity failed: {exc.report}") from exc
    metadata["serving_identity_report"] = {
        "status": "verified",
        "model_name": model_name,
        "version": version,
        "artifact_id": artifact_id or None,
        "artifact_path": artifact_path,
        "metadata_path": metadata_path,
        "checksum": expected_checksum or metadata_checksum,
    }
    buf.seek(0)
    payload = torch_safe_load.load_torch_checkpoint_safe(buf, map_location="cpu")
    if not isinstance(payload, dict):
        raise RuntimeError("TabM artifact payload must be a dict")

    architecture = payload.get("architecture")
    if not isinstance(architecture, dict):
        architecture = metadata.get("architecture") if isinstance(metadata.get("architecture"), dict) else {}
    declared_type = str(architecture.get("type") or metadata.get("model_type") or "").lower()
    if declared_type not in {"tabm", "tabm_ranker", "tabular_neural", "tabular_neural_tabm"}:
        raise RuntimeError("TabM artifact is not declared as TabM")

    state_dict = payload.get("state_dict")
    if not isinstance(state_dict, dict):
        raise RuntimeError("TabM artifact missing state_dict")

    contract = validate_output_contract(metadata)
    embedded_metadata = payload.get("metadata") or {}
    if contract == MEMBER_CONTRACT and validate_output_contract(embedded_metadata) != contract:
        raise RuntimeError("TabM embedded/registry output contract mismatch")
    if embedded_metadata.get("output_contract") and validate_output_contract(embedded_metadata) != contract:
        raise RuntimeError("TabM embedded/registry output contract mismatch")
    model = _build_tabm_ranker(architecture, metadata)
    model.load_state_dict(state_dict)
    model.eval()
    artifact = TabMArtifact(
        model=model,
        metadata=metadata,
        source_path=artifact_path,
        version=version,
    )
    _ARTIFACT_CACHE[cache_key] = artifact
    return artifact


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


def _reduce_tabm_output(output: Any) -> np.ndarray:
    if isinstance(output, (tuple, list)):
        output = output[0]
    arr = output.detach().cpu().numpy() if hasattr(output, "detach") else np.asarray(output)
    arr = np.asarray(arr, dtype=np.float32)
    if arr.ndim == 3:
        arr = arr.mean(axis=1)
    if arr.ndim > 1:
        arr = arr.reshape(arr.shape[0], -1).mean(axis=1)
    return arr.reshape(-1)


def _standardize_features(features: np.ndarray, metadata: dict | None) -> np.ndarray:
    """Apply training-time robust scaling when the TabM artifact declares it."""

    meta = metadata or {}
    std = meta.get("feature_standardization") if isinstance(meta.get("feature_standardization"), dict) else {}
    medians = std.get("medians") if isinstance(std.get("medians"), list) else None
    scales = std.get("scales") if isinstance(std.get("scales"), list) else None
    x = np.asarray(features, dtype=np.float32)
    if medians is None or scales is None:
        return x

    center = np.asarray(medians, dtype=np.float32).reshape(1, -1)
    scale = np.asarray(scales, dtype=np.float32).reshape(1, -1)
    if center.shape[1] != x.shape[1] or scale.shape[1] != x.shape[1]:
        raise RuntimeError(
            "TabM standardization width mismatch: "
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


def predict_tabm_scores(artifact: TabMArtifact, *, features: np.ndarray) -> np.ndarray:
    """Run TabM batch inference and return one rank score per row."""

    import torch

    x = torch.tensor(_standardize_features(features, artifact.metadata), dtype=torch.float32)
    with torch.no_grad():
        output = _tabm_forward(artifact.model, x)
        if validate_output_contract(artifact.metadata) == MEMBER_CONTRACT:
            return member_rank_prediction(output).detach().cpu().numpy().astype(np.float32)
        raw_scores = _reduce_tabm_output(output)

    transform = str((artifact.metadata or {}).get("output_transform") or "auto").lower()
    if transform == "sigmoid" or (
        transform == "auto" and (np.nanmin(raw_scores) < 0.0 or np.nanmax(raw_scores) > 1.0)
    ):
        raw_scores = 1.0 / (1.0 + np.exp(-raw_scores))
    return np.clip(raw_scores, 0.0, 1.0)
