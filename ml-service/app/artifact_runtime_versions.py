from __future__ import annotations

import logging
import warnings
from typing import Any

logger = logging.getLogger(__name__)


def runtime_library_versions() -> dict[str, str]:
    versions: dict[str, str] = {}
    try:
        import sklearn

        versions["sklearn"] = str(sklearn.__version__)
    except Exception:
        versions["sklearn"] = "unavailable"
    try:
        import numpy as np

        versions["numpy"] = str(np.__version__)
    except Exception:
        versions["numpy"] = "unavailable"
    try:
        import joblib

        versions["joblib"] = str(joblib.__version__)
    except Exception:
        versions["joblib"] = "unavailable"
    return versions


def sklearn_version_report(metadata: dict[str, Any] | None) -> dict[str, Any]:
    meta = metadata or {}
    runtime = runtime_library_versions()
    library_versions = meta.get("library_versions") if isinstance(meta.get("library_versions"), dict) else {}
    artifact_sklearn = (
        library_versions.get("sklearn")
        or meta.get("sklearn_version")
        or meta.get("training_sklearn_version")
    )
    runtime_sklearn = runtime.get("sklearn")
    status = "unknown_artifact_version"
    if artifact_sklearn:
        status = "ok" if str(artifact_sklearn) == str(runtime_sklearn) else "mismatch"
    return {
        "status": status,
        "artifact_sklearn": artifact_sklearn,
        "runtime_sklearn": runtime_sklearn,
        "runtime_versions": runtime,
    }


def load_joblib_with_artifact_health(buffer: Any, *, artifact_name: str) -> tuple[Any, dict[str, Any]]:
    import joblib

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        model = joblib.load(buffer)

    health = {
        "status": "ok",
        "artifact_name": artifact_name,
        "warnings": [],
        "runtime_versions": runtime_library_versions(),
    }
    for item in caught:
        category_name = getattr(item.category, "__name__", str(item.category))
        if category_name == "InconsistentVersionWarning":
            health["status"] = "failed"
            health["warnings"].append({
                "category": category_name,
                "message": str(item.message),
            })
            logger.warning(
                "[ArtifactVersion] sklearn InconsistentVersionWarning while loading %s: %s",
                artifact_name,
                item.message,
            )
        else:
            warnings.warn(item.message, item.category, stacklevel=2)
    return model, health


def load_joblib_with_version_warnings(buffer: Any, *, artifact_name: str):
    model, _health = load_joblib_with_artifact_health(buffer, artifact_name=artifact_name)
    return model


def _read_buffer_bytes(buffer: Any) -> bytes:
    if isinstance(buffer, (bytes, bytearray, memoryview)):
        return bytes(buffer)
    if hasattr(buffer, "seek"):
        buffer.seek(0)
    return bytes(buffer.read())


def load_tree_artifact_with_health(
    buffer: Any,
    *,
    artifact_name: str,
    joblib_loader: Any = None,
) -> tuple[Any, dict[str, Any]]:
    """Dispatch tree artifact loading by extension: `.txt` (LightGBM), `.npz` (ExtraTrees), `.joblib` (legacy)."""
    lower_name = str(artifact_name or "").strip().lower()
    if lower_name.endswith(".txt"):
        health: dict[str, Any] = {
            "status": "ok",
            "format": "lightgbm_text",
            "artifact_name": artifact_name,
            "warnings": [],
            "runtime_versions": runtime_library_versions(),
        }
        try:
            import lightgbm as lgb

            raw = _read_buffer_bytes(buffer)
            if b"\x00" in raw:
                raise ValueError("lightgbm_text_contains_nul_byte")
            text = raw.decode("utf-8")
            model = lgb.Booster(model_str=text)
            return model, health
        except Exception as exc:
            health["status"] = "failed"
            health["error"] = f"{type(exc).__name__}:{exc}"
            logger.warning("[ArtifactVersion] LightGBM text load failed for %s: %s", artifact_name, exc)
            return None, health

    if lower_name.endswith(".npz"):
        health = {
            "status": "ok",
            "format": "extratrees_npz",
            "artifact_name": artifact_name,
            "warnings": [],
            "runtime_versions": runtime_library_versions(),
        }
        try:
            from .extratrees_npz import load_extratrees_npz

            raw = _read_buffer_bytes(buffer)
            model = load_extratrees_npz(raw)
            return model, health
        except Exception as exc:
            health["status"] = "failed"
            health["error"] = f"{type(exc).__name__}:{exc}"
            logger.warning("[ArtifactVersion] ExtraTrees npz load failed for %s: %s", artifact_name, exc)
            return None, health

    loader = joblib_loader or load_joblib_with_artifact_health
    return loader(buffer, artifact_name=artifact_name)
