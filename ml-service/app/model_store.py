"""GCS model artifact storage helpers for StockVision.

Active alpha model artifacts are resolved through ``model_serving_contract.py``
and the universal GCS layout. CatBoost, FT-Transformer/FTTransformer, Chronos, and
Chronos2 aliases are retired from the production alpha path.
"""
import os
import io
import json
import logging
import hashlib
from datetime import datetime, timezone
from typing import Any

from .artifact_contract import (
    ARTIFACT_SCHEMA_VERSION,
    ArtifactValidationError,
    build_model_artifact_metadata,
    verify_artifact_bytes,
    validate_model_artifact_metadata,
)
from .artifact_runtime_versions import (
    load_joblib_with_artifact_health,
    load_tree_artifact_with_health,
    sklearn_version_report,
)

logger = logging.getLogger(__name__)

# ?? GCS ????lazy嚗?璈葫閰行?銋?鋆?google-cloud嚗??????????????????????
_bucket = None
_MODEL_LOAD_CACHE: dict[tuple[Any, ...], tuple[Any, dict]] = {}
_MODEL_CACHE_STATS = {
    "hits": 0,
    "misses": 0,
    "gcs_downloads": 0,
}


def clear_model_cache() -> None:
    """Clear container-local model cache."""
    _MODEL_LOAD_CACHE.clear()
    for key in _MODEL_CACHE_STATS:
        _MODEL_CACHE_STATS[key] = 0


def get_model_cache_stats() -> dict[str, int]:
    """Return container-local model cache counters for batch telemetry."""
    return dict(_MODEL_CACHE_STATS)

def _get_bucket():
    global _bucket
    if _bucket is not None:
        return _bucket

    bucket_name = os.getenv("GCS_BUCKET_NAME")
    if not bucket_name:
        logger.warning("[ModelStore] GCS_BUCKET_NAME not set, model persistence disabled")
        return None
    try:
        from google.cloud import storage

        client = storage.Client()
        _bucket = client.bucket(bucket_name)
        # Object workloads use bucket-scoped IAM. Metadata probes and runtime
        # bucket creation require broader permissions and violate that boundary.
        logger.info(f"[ModelStore] Using configured bucket handle: {bucket_name}")
    except ImportError:
        logger.warning("[ModelStore] google-cloud-storage not installed, model persistence disabled")
        return None
    except Exception as e:
        logger.warning(f"[ModelStore] GCS init failed: {e}, model persistence disabled")
        return None

    return _bucket

def save_model(
    stock_id: int,
    model_name: str,
    model: Any,
    feature_names: list[str],
    sample_count: int,
    feature_medians: dict[str, float] | None = None,  # 2026-04-17: P1 v2 alignment fallback
    gcs_prefix: str | None = None,                     # 2026-04-18 #32: walk-forward override
    extra_metadata: dict | None = None,                # 2026-04-18 #32: windowed metadata
    skip_weekly_backup: bool = False,                   # 2026-04-18 #32: walk-forward wf/w{id}/* doesn't need weekly
) -> bool:
    """
    摨??芋?蒂銝??GCS
    model_name: Active-8 direct-alpha production artifact model name, for example 'LightGBM' | 'XGBoost' | 'ExtraTrees'
    feature_medians: training-time per-feature median, used by predict_stock_v2
                     for name-based alignment when a feature is missing at predict time
    gcs_prefix:      Override default path. If None: 'universal' (stock_id=0) or str(stock_id).
                     For walk-forward: 'walk_forward/w{window_id}'.
    extra_metadata:  Additional keys merged into metadata JSON (e.g. window_id, train_range).
    skip_weekly_backup: when True, don't write weekly/* copy (saves space for walk-forward).
    """
    bucket = _get_bucket()
    if bucket is None:
        return False

    try:
        import joblib

        # 摨??閮擃?
        buf = io.BytesIO()
        joblib.dump(model, buf)
        buf.seek(0)

        # 2026-04-18 #32: gcs_prefix override takes priority, falls back to stock_id-based default
        if gcs_prefix is not None:
            prefix = gcs_prefix.rstrip("/")
        else:
            prefix = "universal" if stock_id == 0 else str(stock_id)
        blob_path = f"{prefix}/{model_name.lower()}.joblib"
        blob = bucket.blob(blob_path)
        blob.upload_from_file(buf, content_type="application/octet-stream")

        # 撖?metadata
        artifact_sha = "sha256:" + hashlib.sha256(buf.getvalue()).hexdigest()
        extra = dict(extra_metadata or {})
        training_run_id = str(
            extra.get("training_run_id")
            or extra.get("run_id")
            or f"{prefix}:{model_name}:{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
        )
        extra["stock_id"] = stock_id
        meta = build_model_artifact_metadata(
            model_name=model_name,
            feature_names=feature_names,
            feature_medians=feature_medians or {},
            sample_count=sample_count,
            training_run_id=training_run_id,
            artifact_payload={"joblib_sha256": artifact_sha},
            gcs_prefix=prefix,
            extra_metadata=extra,
        )
        validate_model_artifact_metadata(meta)
        meta_blob = bucket.blob(f"{prefix}/metadata_{model_name.lower()}.json")
        meta_blob.upload_from_string(json.dumps(meta, ensure_ascii=False), content_type="application/json")

        # 瘥勗?隞踝??嫣噶?滲嚗?walk-forward 銝?閬?? gcs_prefix 撌脫 window-versioned
        if not skip_weekly_backup:
            week_key = datetime.now(timezone.utc).strftime("%Y-W%W")
            weekly_blob = bucket.blob(f"{prefix}/weekly/{week_key}/{model_name.lower()}.joblib")
            buf.seek(0)
            weekly_blob.upload_from_file(buf, content_type="application/octet-stream")

        logger.info(f"[ModelStore] Saved {model_name} ({prefix}) {sample_count} samples")
        return True

    except Exception as e:
        logger.error(f"[ModelStore] Save failed for {model_name} prefix={gcs_prefix or stock_id}: {e}")
        return False


# ?? 頛璅∪? ??????????????????????????????????????????????????????????????????
def load_model(
    stock_id: int,
    model_name: str,
    gcs_prefix: str | None = None,  # 2026-04-18 #32: walk-forward override
    explicit_path: str | None = None,  # 2026-04-19 Stage 3: challenger override
    explicit_metadata_path: str | None = None,
    expected_version: str | None = None,
    expected_artifact_id: str | None = None,
    expected_checksum: str | None = None,
    require_governed_artifact: bool = False,
) -> tuple[Any | None, dict | None]:
    """
    敺?GCS 頛撌脰?蝺渡?璅∪???metadata
    ? (model, metadata) ??(None, None)

    Path resolution priority:
      1. explicit_path:  full GCS path override (Stage 3 challenger uses this).
                         metadata read from sibling 'metadata_v{N}.json' if present.
      2. gcs_prefix:     walk-forward override e.g. 'walk_forward/w0' ??
                         '{prefix}/{model_name.lower()}.joblib'
      3. ML_POOL pool:   when stock_id=0 and no overrides, require active version
                         from model_pool.json; missing pool/artifact fails closed
      5. Per-stock:      stock_id != 0 ??'{stock_id}/{model_name.lower()}.joblib'
    """
    bucket = _get_bucket()
    if bucket is None:
        return None, None

    try:
        import joblib

        blob_path: str | None = None
        meta_path: str | None = None
        used_pool = False
        if explicit_path is not None:
            blob_path = str(explicit_path).strip()
            meta_path = str(explicit_metadata_path or "").strip() or None
            if meta_path is None and not require_governed_artifact:
                # Compatibility only. Governed serving must use the exact
                # metadata path selected by the registry.
                try:
                    folder, fname = explicit_path.rsplit("/", 1)
                    stem, _ext = fname.rsplit(".", 1)
                    meta_path = f"{folder}/metadata_{stem}.json"
                except ValueError:
                    meta_path = None
        elif gcs_prefix is not None:
            if explicit_metadata_path is not None:
                raise ValueError("explicit_metadata_path requires explicit_path")
            prefix = gcs_prefix.rstrip("/")
            blob_path = f"{prefix}/{model_name.lower()}.joblib"
            meta_path = f"{prefix}/metadata_{model_name.lower()}.json"
        elif stock_id == 0:
            # Production universal models have exactly one owner: model_pool.json.
            # Do not fall back to legacy flat files; that creates split-brain artifacts.
            try:
                from .model_serving_contract import get_active_path, gcs_metadata_path_for, get_active_version, load_pool
                pool_snapshot = load_pool()
                if not pool_snapshot:
                    logger.warning(
                        "[ModelStore] model_pool.json unavailable for %s; refusing legacy fallback",
                        model_name,
                    )
                    return None, None
                pool_path = get_active_path(model_name, pool=pool_snapshot)
                if not pool_path:
                    logger.warning(
                        "[ModelStore] no active model_pool path for %s; refusing legacy fallback",
                        model_name,
                    )
                    return None, None
                candidate = bucket.blob(pool_path)
                if not candidate.exists():
                    logger.warning(
                        "[ModelStore] model_pool active artifact missing for %s at %s; refusing legacy fallback",
                        model_name,
                        pool_path,
                    )
                    return None, None
                blob_path = pool_path
                ver = get_active_version(model_name, pool=pool_snapshot)
                if ver:
                    meta_path = gcs_metadata_path_for(model_name, ver)
                used_pool = True
            except Exception as _e:
                logger.warning(
                    "[ModelStore] model_pool lookup failed for %s: %s; refusing legacy fallback",
                    model_name,
                    _e,
                )
                return None, None
        else:
            prefix = str(stock_id)
            blob_path = f"{prefix}/{model_name.lower()}.joblib"
            meta_path = f"{prefix}/metadata_{model_name.lower()}.json"

        if require_governed_artifact:
            required_identity = {
                "artifact_path": blob_path,
                "metadata_path": meta_path,
                "model_name": str(model_name or "").strip(),
                "version": str(expected_version or "").strip(),
                "artifact_id": str(expected_artifact_id or "").strip(),
                "checksum": str(expected_checksum or "").strip().lower(),
            }
            missing_identity = [
                key for key, value in required_identity.items() if not value
            ]
            if missing_identity:
                logger.warning(
                    "[ModelStore] governed identity incomplete for %s: %s",
                    model_name,
                    ",".join(missing_identity),
                )
                return None, None
            used_pool = True
        cache_key = (
            blob_path,
            meta_path,
            used_pool,
            str(model_name or "").strip(),
            str(expected_version or "").strip(),
            str(expected_artifact_id or "").strip(),
            str(expected_checksum or "").strip().lower(),
        )
        cacheable = stock_id == 0 or explicit_path is not None or gcs_prefix is not None
        if cacheable and cache_key in _MODEL_LOAD_CACHE:
            cached_model, cached_meta = _MODEL_LOAD_CACHE[cache_key]
            _MODEL_CACHE_STATS["hits"] += 1
            logger.info(f"[ModelStore] Cache hit {model_name} from {blob_path}")
            return cached_model, dict(cached_meta)

        blob = bucket.blob(blob_path)
        if not blob.exists():
            return None, None

        if cacheable:
            _MODEL_CACHE_STATS["misses"] += 1
        # 銝??啗??園?
        buf = io.BytesIO()
        blob.download_to_file(buf)
        _MODEL_CACHE_STATS["gcs_downloads"] += 1
        raw_artifact = buf.getvalue()
        registry_integrity_report = None
        if require_governed_artifact:
            try:
                registry_integrity_report = verify_artifact_bytes(
                    raw_artifact,
                    expected_checksum,
                    artifact_name=blob_path,
                )
            except ArtifactValidationError as exc:
                logger.warning(
                    "[ModelStore] registry checksum failed for %s: %s report=%s",
                    model_name, exc, exc.report,
                )
                return None, None
        # 頛 metadata
        metadata = {}
        if meta_path:
            meta_blob = bucket.blob(meta_path)
            if meta_blob.exists():
                metadata = json.loads(meta_blob.download_as_text().lstrip("\ufeff"))
                if require_governed_artifact:
                    metadata_model = str(
                        metadata.get("model_name") or metadata.get("model") or ""
                    ).strip()
                    if metadata_model and metadata_model != str(model_name).strip():
                        logger.warning(
                            "[ModelStore] registry metadata model mismatch: expected=%s actual=%s path=%s",
                            model_name, metadata_model or "<missing>", meta_path,
                        )
                        return None, None
                    declared_version = str(metadata.get("version") or "").strip()
                    if declared_version and declared_version != str(expected_version).strip():
                        logger.warning(
                            "[ModelStore] registry metadata version mismatch for %s: expected=%s actual=%s",
                            model_name, expected_version, declared_version,
                        )
                        return None, None
                    declared_artifact_id = str(metadata.get("artifact_id") or "").strip()
                    if declared_artifact_id and declared_artifact_id != str(expected_artifact_id).strip():
                        logger.warning(
                            "[ModelStore] registry metadata artifact id mismatch for %s",
                            model_name,
                        )
                        return None, None
                if metadata.get("schema_version") == ARTIFACT_SCHEMA_VERSION:
                    try:
                        metadata["artifact_contract_report"] = validate_model_artifact_metadata(metadata)
                        metadata["artifact_integrity_report"] = verify_artifact_bytes(
                            buf.getvalue(),
                            metadata.get("artifact_checksum"),
                            artifact_name=blob_path,
                        )
                    except ArtifactValidationError as exc:
                        logger.warning(
                            "[ModelStore] Artifact contract failed for %s: %s report=%s",
                            model_name,
                            exc,
                            exc.report,
                        )
                        return None, None
                elif metadata:
                    metadata["artifact_contract_report"] = {
                        "status": "legacy",
                        "reason": "metadata missing model-artifact-v2 schema",
                    }
                metadata["runtime_version_report"] = sklearn_version_report(metadata)
                if metadata["runtime_version_report"]["status"] == "mismatch":
                    logger.warning(
                        "[ModelStore] Artifact sklearn version mismatch for %s: artifact=%s runtime=%s",
                        model_name,
                        metadata["runtime_version_report"].get("artifact_sklearn"),
                        metadata["runtime_version_report"].get("runtime_sklearn"),
                    )

        if require_governed_artifact and metadata:
            metadata_checksum = str(
                metadata.get("artifact_checksum") or metadata.get("checksum") or ""
            ).strip().lower()
            expected_normalized = str(expected_checksum or "").strip().lower()
            if metadata_checksum != expected_normalized:
                logger.warning(
                    "[ModelStore] registry/metadata checksum mismatch for %s: registry=%s metadata=%s",
                    model_name,
                    expected_normalized or "<missing>",
                    metadata_checksum or "<missing>",
                )
                return None, None
            metadata["serving_identity_report"] = {
                "status": "verified",
                "model_name": str(model_name),
                "version": str(expected_version),
                "artifact_id": str(expected_artifact_id),
                "artifact_path": blob_path,
                "metadata_path": meta_path,
                "checksum": expected_normalized,
                "registry_integrity_report": registry_integrity_report,
            }
        if used_pool:
            if not metadata:
                logger.warning(
                    "[ModelStore] production artifact metadata missing for %s at %s; failing closed",
                    model_name,
                    blob_path,
                )
                return None, None
            if metadata.get("schema_version") != ARTIFACT_SCHEMA_VERSION:
                logger.warning(
                    "[ModelStore] production artifact metadata schema invalid for %s at %s; failing closed",
                    model_name,
                    meta_path,
                )
                return None, None

        # Governed artifacts are verified before any deserialization occurs.
        buf.seek(0)
        model, artifact_health = load_tree_artifact_with_health(
            buf,
            artifact_name=blob_path,
            joblib_loader=load_joblib_with_artifact_health,
        )
        if metadata:
            metadata["artifact_health_report"] = artifact_health

        if used_pool:
            if artifact_health.get("status") != "ok":
                logger.warning(
                    "[ModelStore] production artifact health failed for %s at %s: %s",
                    model_name,
                    blob_path,
                    artifact_health,
                )
                return None, None

        logger.info(f"[ModelStore] Loaded {model_name} from {blob_path} ({'pool' if used_pool else 'legacy/wf'})")
        if cacheable:
            _MODEL_LOAD_CACHE[cache_key] = (model, dict(metadata))
        return model, metadata

    except Exception as e:
        logger.warning(f"[ModelStore] Load failed for {model_name} prefix={gcs_prefix or stock_id}: {e}")
        return None, None


def is_model_fresh(metadata: dict | None, max_age_days: int = 8, *, exact_age: bool = False) -> bool:
    """
    ?斗璅∪??臬憭嚗?閮?8 憭抬?蝣箔?瘥梢?閮?銝??刻?璅∪?嚗?
    """
    if not metadata:
        return False
    trained_at_str = metadata.get("trained_at")
    if not trained_at_str:
        return False
    try:
        trained_at = datetime.fromisoformat(trained_at_str)
        elapsed = datetime.now(timezone.utc) - trained_at
        if exact_age:
            return 0 <= elapsed.total_seconds() <= max_age_days * 86400
        age = elapsed.days
        return age <= max_age_days
    except Exception:
        return False


def feature_names_match(metadata: dict | None, current_features: list[str]) -> bool:
    """
    蝣箄?璅∪?閮毀???feature list ??其???
    憒?銝??湛?靘??啣?鈭之?斤敺蛛?嚗?閬??啗?蝺?
    """
    if not metadata:
        return False
    stored = metadata.get("feature_names", [])
    return sorted(stored) == sorted(current_features)


# ?? 皜???隞踝?靽??餈?12 ?梧??????????????????????????????????????????????
def cleanup_old_weekly(stock_id: int, keep_weeks: int = 12) -> None:
    bucket = _get_bucket()
    if bucket is None:
        return
    try:
        prefix = f"{stock_id}/weekly/"
        blobs = list(bucket.list_blobs(prefix=prefix))
        weeks = sorted(set(b.name.split("/")[2] for b in blobs if len(b.name.split("/")) > 3))
        if len(weeks) > keep_weeks:
            for old_week in weeks[:-keep_weeks]:
                old_blobs = [b for b in blobs if f"/weekly/{old_week}/" in b.name]
                for b in old_blobs:
                    b.delete()
                logger.info(f"[ModelStore] Deleted old backup: {old_week}")
    except Exception as e:
        logger.warning(f"[ModelStore] Cleanup failed: {e}")
