"""
Universal training use-case boundary.

This module owns the public surface for universal prep/train/audit flows.
Callers should stop importing the FastAPI route module directly. Implementations
can be moved here incrementally without changing Modal or controller call sites.
"""
from .formal_feature_contract import payload_semantic, FEATURE131_SEMANTIC, FEATURES131

import gc
import io
import json
import os
import time
import hashlib
from datetime import date, datetime
from importlib.metadata import version as package_version

import numpy as np
import polars as pl
from .prep_input_validation import validate_tabular_batch, validate_prep_keys, validate_feature_names
from joblib import load as joblib_load
from pydantic import BaseModel

from .callback_security import (
    normalize_callback_token,
    sanitize_callback_error,
)
from .artifact_contract import (
    build_model_artifact_metadata,
    build_training_run_manifest,
    now_utc_iso,
    validate_model_artifact_metadata,
)
from .artifact_runtime_versions import (
    load_joblib_with_artifact_health,
    load_tree_artifact_with_health,
    sklearn_version_report,
)
from .model_store import _get_bucket, save_model
from .model_validation_policy import resolve_model_validation_policy
from .prep_lineage import (
    attach_prep_lineage_aliases,
    collect_prep_lineage,
    validate_prep_lineage_for_registration,
)
from .training_policy import (
    TREE_MODEL_NAMES,
    ValidationGovernancePolicy,
    build_model_feature_policy_metadata,
    build_model_training_config_attestation,
    validate_release_training_dataset_binding,
    generated_model_pool_version,
    should_force_artifact_candidate_version,
    should_force_full_feature_pool,
)
from .training_finalizer import build_oos_artifact_path, derive_oos_artifact_group
from .gcs_batch_io import (
    diff_gcs_batch_cache_stats,
    download_existing_blobs as _default_download_existing_blobs,
    get_gcs_batch_cache_stats,
    iter_existing_blobs,
)
download_existing_blobs = _default_download_existing_blobs
from .sequence_training import RANK_IC_SEMANTIC_VERSION, SEQUENCE_RETURN_SEMANTIC_VERSION
from .features import FEATURE_IMPUTATION_SEMANTIC_VERSION, FEATURE_SEMANTIC_VERSION
from .chip_source_coverage import chip_source_coverage, merge_chip_source_coverage


from .target_rank_scope import (
    GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
    recompute_global_cross_sectional_rank,
)


SHAP_AUDIT_REQUIRED_VERSION = "0.49.1"
SHAP_AUDIT_TREE_MODELS = ("xgboost", "extratrees", "lightgbm")
SHAP_AUDIT_EXCLUDED_MODELS = {
    "catboost": "retired_by_active_model_pool_policy",
}


class UniversalPrepRequest(BaseModel):
    """Universal batch prep request."""

    payloads: list[dict]
    barrier_params: dict = {}
    batch_index: int = 0
    shared_market_history: dict = {}
    per_stock_ts_map: dict = {}
    active_features: list[str] | None = None
    feature_semantic_version: str = "formal137-pit-asof-source-quality-v3"
    retain_unlabeled_features: bool = False  # Immutable source stage; canonical prep owns label eligibility.
    gcs_prefix: str = "universal"
    feature_warmup_rows: int = 0  # Leading rows per stock that only feed long-window features.
    pit_contract_version: str | None = None  # C28-02 availability lags; None keeps pre-contract output.
    pit_contract_sha256: str | None = None  # Content sha256 the controller bound; must match the loaded contract.
    # C28-02 P2 T1: daily inference prep also writes these PIT-lagged copies of the same batch,
    # each {"gcs_prefix", "pit_contract_version", "pit_contract_sha256"}. Empty = unchanged output.
    pit_variants: list[dict] = []
    label_horizon_days: int | None = None


SUPPORTED_UNIVERSAL_LABEL_HORIZON_DAYS = 5


def _resolve_supported_label_horizon(label_horizon_days: int | None) -> int:
    if label_horizon_days is None:
        return SUPPORTED_UNIVERSAL_LABEL_HORIZON_DAYS
    if (
        isinstance(label_horizon_days, bool)
        or not isinstance(label_horizon_days, int)
        or label_horizon_days != SUPPORTED_UNIVERSAL_LABEL_HORIZON_DAYS
    ):
        raise ValueError(f"universal_training_label_horizon_unsupported:{label_horizon_days}")
    return label_horizon_days


class UniversalTrainRequest(BaseModel):
    """Universal training request."""

    feature_semantic_version: str | None = None
    batch_count: int = 5
    models_filter: list[str] | None = None
    skip_feature_pool: bool = False
    train_start: str | None = None
    train_end: str | None = None
    test_start: str | None = None
    test_end: str | None = None
    gcs_prefix: str | None = None
    window_id: int | None = None
    skip_weekly_backup: bool = False
    feature_pool_path: str | None = None
    feature_release_mode: str | None = None
    followup_webhook_url: str | None = None
    output_model_version: str | None = None
    register_challengers: bool = False
    embargo_base_days: int | None = None
    embargo_pct: float | None = None
    max_embargo_days: int | None = None
    cpcv_n_groups: int | None = None
    cpcv_n_test_groups: int | None = None
    cpcv_min_train_groups: int | None = None
    enable_model_cpcv: bool = True
    model_cpcv_policy: dict | None = None
    # "nested_cpcv": 15-split nested refits (diagnostic). "outer_test_date_panel": evidence from
    # the fold's own outer-test predictions, as TabM/GNN/NF folds do (R33 OOF folds only).
    fold_model_cpcv: str = "nested_cpcv"
    training_run_suffix: str | None = None
    run_date: str | None = None
    as_of_date: str | None = None
    signal_date_max: str | None = None
    label_known_at_max: str | None = None
    pit_certification: dict | None = None  # {receipt, receipt_sha256} from controller pit_certification
    pit_contract_version: str | None = None  # Version the prep was built under; recorded in the artifact.
    max_prep_stale_days: int | None = None
    label_horizon_days: int | None = None
    disable_stale_prep_guard: bool = False
    dataset_snapshot: dict | None = None
    candidate_type: str | None = None
    release_training_contract: dict | None = None
    generation_mode: str = "native"
    cohort_id: str | None = None
    fold_id: str | None = None


def _ic_summary_value(metrics: dict) -> float | None:
    value = metrics.get("ic")
    if value is None:
        value = metrics.get("oos_ic")
    if value is None:
        value = metrics.get("ic_4w_avg")
    return value


def _controller_callback_token() -> str:
    return normalize_callback_token([
        os.environ.get("RETRAIN_CALLBACK_TOKEN"),
        os.environ.get("ML_CONTROLLER_TOKEN"),
        os.environ.get("INTERNAL_TOKEN"),
        os.environ.get("ML_CONTROLLER_SECRET"),
        os.environ.get("STOCKVISION_AUTH_TOKEN"),
    ])


def requires_immutable_oof_snapshot(req: UniversalTrainRequest) -> bool:
    """Require cohort-bound lineage for OOF folds and their release refits."""

    return str(req.generation_mode or "native").strip().lower() in {
        "purged_oof",
        "oof_full_fit_release",
    }


def _date_min_max_for_manifest(dates: np.ndarray) -> tuple[str | None, str | None]:
    """Return stable manifest date bounds without NumPy string min/max.

    NumPy 2.x does not support min/max reductions on string dtypes. Monthly
    retrain uses this path after model training; failing here incorrectly marks
    a successful train as an orchestrator error.
    """

    if dates is None or len(dates) == 0:
        return None, None
    values = [str(value) for value in np.asarray(dates).reshape(-1).tolist() if str(value)]
    if not values:
        return None, None
    values.sort()
    return values[0], values[-1]


def validate_immutable_oof_snapshot_for_registration(
    snapshot: dict,
    *,
    gcs_prefix: str,
    rows: int,
    dates: np.ndarray,
    label_known_dates: np.ndarray,
    run_date: str | None,
    release_training_contract: dict | None,
    source_rows: int | None = None,
    input_scope: dict | None = None,
) -> dict:
    """Verify exact point-in-time OOF lineage instead of applying native-prep freshness."""

    errors: list[str] = []
    if snapshot.get("schema_version") != "active8-oof-full-fit-prep-lineage-v2":
        errors.append("immutable_oof_snapshot_schema_invalid")
    if str(snapshot.get("gcs_prefix") or "").rstrip("/") != str(gcs_prefix or "").rstrip("/"):
        errors.append("immutable_oof_snapshot_prefix_mismatch")
    if snapshot.get("target_semantic_version") != SEQUENCE_RETURN_SEMANTIC_VERSION:
        errors.append("immutable_oof_snapshot_target_semantic_mismatch")
    if snapshot.get("feature_semantic_version") != payload_semantic({"release_training_contract": release_training_contract or {}, "dataset_snapshot": snapshot}):
        errors.append("immutable_oof_snapshot_feature_semantic_mismatch")
    if snapshot.get("feature_imputation_semantic") != FEATURE_IMPUTATION_SEMANTIC_VERSION:
        errors.append("immutable_oof_snapshot_imputation_semantic_mismatch")
    input_source_sha = str(snapshot.get("producer_source_sha") or "").strip().lower()
    if (
        len(input_source_sha) != 40
        or any(char not in "0123456789abcdef" for char in input_source_sha)
    ):
        errors.append("immutable_oof_snapshot_source_sha_mismatch")
    try:
        validate_release_training_dataset_binding(release_training_contract or {}, snapshot)
    except ValueError as exc:
        errors.append(str(exc))
    if len(str(snapshot.get("manifest_checksum") or "")) != 64:
        errors.append("immutable_oof_snapshot_prep_checksum_missing")
    if len(str(snapshot.get("source_manifest_checksum") or "")) != 64:
        errors.append("immutable_oof_snapshot_source_checksum_missing")
    if not str(snapshot.get("source_cohort_id") or "").strip():
        errors.append("immutable_oof_snapshot_source_cohort_missing")
    feature_pool = snapshot.get("feature_pool") if isinstance(snapshot.get("feature_pool"), dict) else {}
    if (
        feature_pool.get("schema_version") != "active8-oof-full-fit-feature-consensus-v1"
        or len(str(feature_pool.get("artifact_checksum") or "")) != 64
        or not str(feature_pool.get("path") or "").strip()
    ):
        errors.append("immutable_oof_snapshot_feature_pool_invalid")
    archive_rows = int(rows) if source_rows is None else int(source_rows)
    if int(snapshot.get("total_rows") or 0) != archive_rows:
        errors.append("immutable_oof_snapshot_row_count_mismatch")
    if archive_rows < int(rows) or (archive_rows != int(rows) and not input_scope):
        errors.append("immutable_oof_snapshot_scope_missing_or_invalid")

    date_values = [str(value) for value in np.asarray(dates).reshape(-1).tolist() if str(value)]
    label_values = [
        str(value)
        for value in np.asarray(label_known_dates).reshape(-1).tolist()
        if str(value)
    ]
    if len(date_values) != int(rows) or len(label_values) != int(rows):
        errors.append("immutable_oof_snapshot_row_lineage_incomplete")
    date_max = max(date_values) if date_values else None
    label_known_date_max = max(label_values) if label_values else None
    cutoff = str(run_date or "").strip()
    try:
        if cutoff:
            datetime.strptime(cutoff, "%Y-%m-%d")
        else:
            raise ValueError("missing cutoff")
        if label_known_date_max:
            datetime.strptime(label_known_date_max, "%Y-%m-%d")
    except ValueError:
        errors.append("immutable_oof_snapshot_cutoff_or_label_date_invalid")
    if label_known_date_max and cutoff and label_known_date_max > cutoff:
        errors.append("immutable_oof_snapshot_future_label_detected")
    if input_scope:
        if (input_scope.get("label_known_at_max") != cutoff
                or not input_scope.get("signal_date_max")
                or input_scope["signal_date_max"] >= cutoff
                or (date_max and date_max > input_scope["signal_date_max"])):
            errors.append("immutable_oof_snapshot_scope_cutoff_mismatch")
    if date_max and label_known_date_max and date_max > label_known_date_max:
        errors.append("immutable_oof_snapshot_signal_after_label_known_date")

    report = {
        "status": "ok" if not errors else "error",
        "mode": "immutable_oof_point_in_time",
        "source_cohort_id": snapshot.get("source_cohort_id"),
        "source_manifest_checksum": snapshot.get("source_manifest_checksum"),
        "prep_manifest_checksum": snapshot.get("manifest_checksum"),
        "feature_pool_artifact_checksum": feature_pool.get("artifact_checksum"),
        "knowledge_cutoff_date": cutoff or None,
        "date_max": date_max,
        "label_known_date_max": label_known_date_max,
        "rows": int(rows),
        "source_rows": archive_rows,
        "excluded_rows": archive_rows - int(rows),
        "input_scope": input_scope,
        "verification": "manifest_batches_feature_consensus_and_label_known_cutoff_v1",
        "errors": errors,
    }
    if errors:
        raise RuntimeError(f"immutable OOF snapshot blocks artifact registration: {errors}")
    return report


def validate_monthly_dataset_snapshot_for_registration(
    snapshot: dict,
    *,
    prep_lineage: dict,
    rows: int,
    dates: np.ndarray,
    label_known_dates: np.ndarray,
    run_date: str | None,
) -> dict:
    """Validate native monthly artifacts against their immutable PIT compute snapshot."""

    errors: list[str] = []
    if snapshot.get("kind") != "backtest_dataset":
        errors.append("monthly_dataset_snapshot_kind_invalid")
    if snapshot.get("schema_version") != "backtest-dataset-parquet-v2":
        errors.append("monthly_dataset_snapshot_schema_invalid")
    if not str(snapshot.get("snapshot_id") or "").startswith("backtest_dataset:"):
        errors.append("monthly_dataset_snapshot_id_invalid")
    checksum = str(snapshot.get("checksum") or "")
    if not checksum.startswith("sha256:") or len(checksum) != 71:
        errors.append("monthly_dataset_snapshot_checksum_invalid")
    if int(snapshot.get("row_count") or 0) <= 0:
        errors.append("monthly_dataset_snapshot_rows_missing")
    if not str(snapshot.get("gcs_uri") or "").startswith("gs://"):
        errors.append("monthly_dataset_snapshot_gcs_uri_invalid")
    if not str(snapshot.get("producer_run_id") or "").strip():
        errors.append("monthly_dataset_snapshot_producer_missing")
    required_components = {"prices", "indicators", "chips", "canonical_fundamentals"}
    components = {str(value) for value in (snapshot.get("components") or [])}
    missing_components = sorted(required_components - components)
    if missing_components:
        errors.append(
            "monthly_dataset_snapshot_components_missing:" + ",".join(missing_components)
        )

    cutoff = str(run_date or "").strip()
    business_date = str(snapshot.get("business_date") or "").strip()
    try:
        datetime.strptime(cutoff, "%Y-%m-%d")
    except ValueError:
        errors.append("monthly_dataset_snapshot_run_date_invalid")
    if business_date != cutoff:
        errors.append("monthly_dataset_snapshot_business_date_mismatch")

    date_values = [str(value) for value in np.asarray(dates).reshape(-1).tolist()]
    label_values = [str(value) for value in np.asarray(label_known_dates).reshape(-1).tolist()]
    if len(date_values) != int(rows) or len(label_values) != int(rows):
        errors.append("monthly_dataset_snapshot_row_lineage_incomplete")
    else:
        try:
            for value in set(date_values) | set(label_values):
                datetime.strptime(value, "%Y-%m-%d")
        except ValueError:
            errors.append("monthly_dataset_snapshot_signal_or_label_date_invalid")
        if any(signal_date > label_known_date for signal_date, label_known_date in zip(date_values, label_values)):
            errors.append("monthly_dataset_snapshot_signal_after_label_known_date")
        if cutoff and any(label_known_date > cutoff for label_known_date in label_values):
            errors.append("monthly_dataset_snapshot_future_label_detected")

    if int(prep_lineage.get("rows") or 0) != int(rows):
        errors.append("monthly_dataset_snapshot_prep_row_count_mismatch")
    if int(prep_lineage.get("feature_count") or 0) <= 0:
        errors.append("monthly_dataset_snapshot_prep_feature_count_missing")
    if int(prep_lineage.get("prep_objects") or 0) <= 0:
        errors.append("monthly_dataset_snapshot_prep_objects_missing")
    if not str(prep_lineage.get("feature_hash") or "").strip():
        errors.append("monthly_dataset_snapshot_prep_feature_hash_missing")

    date_max = max(date_values) if date_values else None
    label_known_date_max = max(label_values) if label_values else None
    report = {
        "status": "ok" if not errors else "error",
        "mode": "monthly_dataset_snapshot_point_in_time_v1",
        "snapshot_id": snapshot.get("snapshot_id"),
        "snapshot_checksum": checksum or None,
        "snapshot_producer_run_id": snapshot.get("producer_run_id"),
        "knowledge_cutoff_date": cutoff or None,
        "date_max": date_max,
        "label_known_date_max": label_known_date_max,
        "rows": int(rows),
        "verification": "immutable_compute_snapshot_and_per_row_label_known_cutoff_v1",
        "errors": errors,
    }
    if errors:
        raise RuntimeError(f"monthly dataset snapshot blocks artifact registration: {errors}")
    return report


def normalize_universal_lifecycle_request(
    req: UniversalTrainRequest,
    *,
    gcs_prefix: str,
    walk_forward_mode: bool,
    now_fn=now_utc_iso,
) -> UniversalTrainRequest:
    """Ensure production universal retrain emits a versioned candidate artifact.

    Universal production retrain must not silently overwrite flat-file artifacts.
    If an older caller omits output_model_version, generate a candidate version
    so the artifact can be audited/promoted by artifact_registry instead of
    bypassing lifecycle evidence. The legacy model_pool challenger slot is
    intentionally disabled for Active-8 direct-alpha production models.
    """
    if not should_force_artifact_candidate_version(
        gcs_prefix=gcs_prefix,
        walk_forward_mode=walk_forward_mode,
        output_model_version=req.output_model_version,
    ):
        return req

    version = generated_model_pool_version(now_fn())
    update = {
        "output_model_version": version,
        "register_challengers": False,
    }
    if hasattr(req, "model_copy"):
        return req.model_copy(update=update)
    return req.copy(update=update)


def _serialize_tree_versioned_artifact(model_name: str, model) -> tuple[str, bytes, str, str]:
    """Serialize a versioned tree artifact in zero-pickle format for R33 families.

    Returns ``(ext, raw_bytes, content_type, sha_payload_key)``:
    - LightGBM (and its challengers): native text ``.txt`` via ``model_to_string(num_iteration=-1)``.
    - ExtraTrees (and its challengers): zero-pickle ``.npz`` via ``save_extratrees_npz``.
    - XGBoost / non-R33 fallback: legacy ``.joblib``.
    """
    from .alpha_model_roster import R33_CHALLENGER_BASE

    base_family = (
        R33_CHALLENGER_BASE[model_name][0]
        if model_name in R33_CHALLENGER_BASE
        else model_name
    )
    if base_family == "LightGBM":
        booster = getattr(model, "booster_", None) or model
        if not hasattr(booster, "model_to_string"):
            raise ValueError(f"lightgbm_booster_missing_model_to_string:{model_name}")
        model_text = str(booster.model_to_string(num_iteration=-1))
        raw_bytes = model_text.encode("utf-8")
        first_line = model_text.splitlines()[0] if model_text else ""
        if b"\x00" in raw_bytes or "tree" not in first_line:
            raise ValueError(f"lightgbm_text_serialization_invalid:{model_name}")
        return "txt", raw_bytes, "text/plain; charset=utf-8", "artifact_sha256"
    if base_family == "ExtraTrees":
        from .extratrees_npz import save_extratrees_npz

        raw_bytes = save_extratrees_npz(model)
        return "npz", raw_bytes, "application/octet-stream", "artifact_sha256"

    import joblib

    buf = io.BytesIO()
    joblib.dump(model, buf)
    return "joblib", buf.getvalue(), "application/octet-stream", "joblib_sha256"


def _save_universal_versioned_model(
    *,
    bucket,
    model_name: str,
    model,
    feature_names: list[str],
    sample_count: int,
    version: str,
    feature_medians: dict[str, float],
    extra_metadata: dict | None = None,
    artifact_root: str = "universal",
) -> dict:
    """Save an immutable versioned model for candidate or OOF shadow use."""
    folder = model_name.lower().replace("-", "_")
    root = artifact_root.strip().strip("/")
    if not root:
        raise ValueError("versioned_model_artifact_root_required")
    ext, raw_bytes, content_type, sha_key = _serialize_tree_versioned_artifact(model_name, model)
    model_path = f"{root}/{folder}/{version}.{ext}"
    meta_path = f"{root}/{folder}/metadata_{version}.json"

    buf = io.BytesIO(raw_bytes)
    buf.seek(0)
    bucket.blob(model_path).upload_from_file(buf, content_type=content_type)

    artifact_sha = "sha256:" + hashlib.sha256(raw_bytes).hexdigest()
    extra = dict(extra_metadata or {})
    extra.update({
        "stock_id": 0,
        "model_pool_version": version,
    })
    extra.setdefault("artifact_path", model_path)
    training_run_id = str(
        extra.get("training_run_id")
        or extra.get("run_id")
        or f"universal:{model_name}:{version}"
    )
    meta = build_model_artifact_metadata(
        model_name=model_name,
        feature_names=feature_names,
        feature_medians=feature_medians or {},
        sample_count=sample_count,
        training_run_id=training_run_id,
        artifact_payload={sha_key: artifact_sha},
        gcs_prefix="universal",
        extra_metadata=extra,
    )
    validate_model_artifact_metadata(meta)
    bucket.blob(meta_path).upload_from_string(
        json.dumps(meta, ensure_ascii=False),
        content_type="application/json",
    )
    return {
        "artifact_path": model_path,
        "metadata_path": meta_path,
        "checksum": meta.get("artifact_checksum") or artifact_sha,
        "metadata": meta,
    }


def _register_challenger_safe(
    model_name: str,
    version: str,
    *,
    model_cpcv: dict | None = None,
    feature_policy_version: str | None = None,
    feature_policy: dict | None = None,
) -> dict:
    return {
        "status": "disabled",
        "version": version,
        "reason": "legacy_model_pool_challenger_disabled_for_active8_artifact_registry_flow",
        "model_cpcv": model_cpcv,
        "feature_policy_version": feature_policy_version,
        "feature_policy": feature_policy,
    }


def build_validation_split_metadata(
    validation_policy: dict[str, object],
    *,
    enable_model_cpcv: bool,
) -> dict[str, object]:
    from .purged_cv import cpcv_split_count

    split_count = cpcv_split_count(
        n_groups=int(validation_policy["cpcv_n_groups"]),
        n_test_groups=int(validation_policy["cpcv_n_test_groups"]),
    )
    model_count = len(TREE_MODEL_NAMES)
    return {
        "policy_schema_version": "validation-governance-policy-v1",
        "policy": validation_policy,
        "model_cpcv_cost_estimate": {
            "enabled": bool(enable_model_cpcv),
            "supported_models": list(TREE_MODEL_NAMES),
            "model_count": model_count,
            "cpcv_split_count": split_count,
            "baseline_fit_count": model_count,
            "additional_fit_count": model_count * split_count,
            "total_fit_count": model_count * (1 + split_count),
            "tree_fit_multiplier": 1 + split_count,
            "optional_family_adapters": {},
            "artifact_required_targets": {
                "TabM": {"additional_fit_count": 0, "cost_note": "formal L3 slot; artifact-backed serving uses registered artifacts, not this tree retrain job"},
                "GNN": {"additional_fit_count": 0, "cost_note": "formal L3 slot; graph artifact registration owns training/serving readiness"},
                "iTransformer": {"additional_fit_count": 0, "cost_note": "formal L3 sequence slot; artifact-backed serving is owned by sequence artifact registry"},
            },
            "l2_feature_sidecar_targets": {
                "TimesFM": {"additional_fit_count": 0, "cost_note": "L2 feature sidecar; forecast config validation owns serving readiness, direct alpha retrain is not run"},
            },
            "sequence_models": {
                "DLinear": {
                    "default_method": "sequence_oos_fold_rank_ic",
                    "full_cpcv_method": "purged_cpcv_sequence_rank_ic",
                    "enabled_by_policy": "model_cpcv_policy.family_adapters.DLinear.enabled",
                    "additional_fit_count": split_count,
                    "cost_note": "Default governance records the existing OOS holdout evidence; full sequence CPCV retrains one fold per split only when explicitly enabled.",
                },
                "PatchTST": {
                    "default_method": "sequence_oos_fold_rank_ic",
                    "full_cpcv_method": "purged_cpcv_sequence_rank_ic",
                    "enabled_by_policy": "model_cpcv_policy.family_adapters.PatchTST.enabled",
                    "additional_fit_count": split_count,
                    "cost_note": "Default governance records the existing OOS holdout evidence; full sequence CPCV retrains one fold per split only when explicitly enabled.",
                },
            },
            "unsupported_until_family_adapter": {
                "sequence_models": [],
                "reason": "No known production alpha model lacks a validation owner; sequence models use OOS evidence by default and explicit full CPCV when enabled.",
            },
            "cost_formula": (
                "tree_stage_cost_with_cpcv ~= "
                "tree_stage_cost_without_cpcv * (1 + cpcv_split_count)"
            ),
        },
    }


def build_non_tree_model_cpcv_gap_evidence(
    trained_model_names: list[str],
    *,
    validation_split_metadata: dict[str, object],
) -> dict[str, dict]:
    from .model_validation import build_model_cpcv_adapter_missing_evidence

    family_by_model: dict[str, tuple[str, str]] = {}
    cost_estimate = (
        validation_split_metadata.get("model_cpcv_cost_estimate")
        if isinstance(validation_split_metadata, dict)
        else {}
    )
    evidence: dict[str, dict] = {}
    for model_name in trained_model_names:
        if model_name in TREE_MODEL_NAMES or model_name not in family_by_model:
            continue
        family, adapter = family_by_model[model_name]
        evidence[model_name] = build_model_cpcv_adapter_missing_evidence(
            model=model_name,
            family=family,
            adapter=adapter,
            cost_estimate=dict(cost_estimate or {}),
        )
    return evidence


def model_cpcv_family_adapter_enabled(model_name: str, policy: dict | None) -> bool:
    if not isinstance(policy, dict):
        return False
    from .training_policy import MODEL_FEATURE_POLICIES
    if str(model_name) not in MODEL_FEATURE_POLICIES:
        return False
    adapters = policy.get("family_adapters")
    if not isinstance(adapters, dict):
        return False
    cfg = adapters.get(model_name)
    return bool(isinstance(cfg, dict) and cfg.get("enabled") is True)


def _load_active_model_pool_joblib(bucket, model_name: str) -> tuple[object, dict]:
    """Load the active universal artifact through model_pool.json only."""
    from .model_serving_contract import get_active_path, get_active_version, gcs_metadata_path_for, load_pool

    pool = load_pool()
    if not pool:
        raise RuntimeError("model_pool.json unavailable")
    path = get_active_path(model_name, pool=pool)
    if not path:
        raise RuntimeError(f"{model_name} has no active model_pool artifact")
    blob = bucket.blob(path)
    if not blob.exists():
        raise RuntimeError(f"{model_name} active artifact missing: {path}")

    buf = io.BytesIO()
    blob.download_to_file(buf)
    buf.seek(0)
    artifact, artifact_health = load_tree_artifact_with_health(
        buf,
        artifact_name=path,
        joblib_loader=load_joblib_with_artifact_health,
    )

    metadata: dict = {}
    version = get_active_version(model_name, pool=pool)
    if version:
        meta_blob = bucket.blob(gcs_metadata_path_for(model_name, version))
        if meta_blob.exists():
            metadata = json.loads(meta_blob.download_as_text())
            metadata["runtime_version_report"] = sklearn_version_report(metadata)
            metadata["artifact_health_report"] = artifact_health
    if not metadata:
        raise RuntimeError(f"{model_name} production artifact metadata missing: {path}")
    if metadata.get("schema_version") != "model-artifact-v2":
        raise RuntimeError(f"{model_name} production artifact metadata schema invalid: {path}")
    if artifact_health.get("status") != "ok":
        raise RuntimeError(f"{model_name} production artifact health failed: {artifact_health}")
    return artifact, metadata


def _recompute_target_rank_with_score_only(
    target_returns: np.ndarray,
    dates: np.ndarray,
    markets: np.ndarray | None,
    score_only: np.ndarray | None,
) -> np.ndarray:
    """Rebuild global cross-sectional target rank while isolating trainable rows from score_only rows.

    When `score_only` is None or all False, calls `recompute_global_cross_sectional_rank` directly
    (bit-identical for all non-label_horizon runs). When `score_only` rows exist (Card #981),
    trainable rows (`~score_only`) are ranked strictly among trainable rows so adding `score_only`
    rows NEVER alters any training target `y`.
    """
    if score_only is None:
        return recompute_global_cross_sectional_rank(target_returns, dates, markets)
    so_mask = np.asarray(score_only, dtype=bool).reshape(-1)
    if len(so_mask) != len(target_returns):
        raise ValueError("score_only_target_rank_length_mismatch")
    if not so_mask.any():
        return recompute_global_cross_sectional_rank(target_returns, dates, markets)
    y = np.empty(len(target_returns), dtype=float)
    trainable = ~so_mask
    if trainable.any():
        y[trainable] = recompute_global_cross_sectional_rank(
            target_returns[trainable],
            dates[trainable],
            markets[trainable] if markets is not None else None,
        )
    y[so_mask] = recompute_global_cross_sectional_rank(
        target_returns[so_mask],
        dates[so_mask],
        markets[so_mask] if markets is not None else None,
    )
    return y


def _save_oos_rank_artifact(
    *,
    bucket,
    req: UniversalTrainRequest,
    oos_rank_predictions: dict[str, np.ndarray],
    y_test: np.ndarray,
    dates_test: np.ndarray,
    symbols_test: np.ndarray,
    markets_test: np.ndarray,
    label_known_dates_test: np.ndarray,
    feature_names: list[str],
    train_label_known_max: str | None = None,
    market_conditioner: dict | None = None,
    research_arm: dict | None = None,
    variant_challenger: dict | None = None,
    score_only_test_summary: dict | None = None,
) -> dict | None:
    """Persist split-job OOS predictions for the final rank-stacking reducer.

    A W4(a) market challenger writes its fold OOF under its alias, never a roster model's file."""

    if not req.output_model_version or not oos_rank_predictions:
        return None

    group = derive_oos_artifact_group(req.models_filter)
    # A research arm (app.research_arms) writes under its research prefix and alias only.
    spec = (research_arm or {}).get("spec")
    output_prefix = spec["output_prefix"] if spec else (req.gcs_prefix or "universal")
    path = build_oos_artifact_path(output_prefix, req.output_model_version, group)
    model_names = list(oos_rank_predictions.keys())
    pred_matrix = np.vstack([
        np.clip(np.asarray(oos_rank_predictions[name], dtype=float).reshape(-1), 0.0, 1.0)
        for name in model_names
    ])

    from .oof_npz_safe import as_unicode_array

    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        group=np.asarray(str(group), dtype=str),
        version=np.asarray(str(req.output_model_version), dtype=str),
        model_names=as_unicode_array(model_names),
        pred_matrix=pred_matrix,
        y_test=np.asarray(y_test, dtype=float).reshape(-1),
        dates_test=as_unicode_array(dates_test),
        symbols_test=as_unicode_array(symbols_test),
        markets_test=as_unicode_array(markets_test),
        label_known_dates_test=as_unicode_array(label_known_dates_test),
        feature_names=as_unicode_array(feature_names),
    )
    buf.seek(0)
    bucket.blob(path).upload_from_file(buf, content_type="application/octet-stream")
    individual_artifacts = []
    if req.generation_mode == "purged_oof":
        from .oof_lineage import save_oof_prediction_artifact

        for model_name in model_names:
            individual_artifacts.append(save_oof_prediction_artifact(
                feature_semantic_version=payload_semantic(req.model_dump()),
                bucket=bucket,
                gcs_prefix=output_prefix,
                cohort_id=str(req.cohort_id or ""),
                fold_id=str(req.fold_id or req.window_id or ""),
                model_name=((market_conditioner or {}).get("alias") or (variant_challenger or {}).get("alias")
                            or (spec or {}).get("alias") or model_name),
                artifact_version=str(req.output_model_version),
                raw_scores=oos_rank_predictions[model_name],
                targets=y_test,
                dates=dates_test,
                symbols=symbols_test,
                markets=markets_test,
                label_known_dates=label_known_dates_test,
                split_metadata={
                    "window_id": req.window_id,
                    "train_range": [req.train_start, req.train_end],
                    "test_range": [req.test_start, req.test_end],
                    "method": "walk_forward_explicit_label_purged",
                    **({"train_label_known_max": train_label_known_max} if train_label_known_max else {}),
                    **({"market_conditioner": market_conditioner["receipt"]} if market_conditioner else {}),
                    **({"variant_challenger": variant_challenger["receipt"]} if variant_challenger else {}),
                    **(dict(score_only_test_summary) if score_only_test_summary is not None else {}),
                    **({"research_arm": {"alias": spec["alias"], "item": spec.get("item"),
                                         "compare_to": spec.get("compare_to"),
                                         "data_transform": research_arm.get("receipt")}} if spec else {}),
                },
            ))
    return {
        "path": path,
        "group": group,
        "version": req.output_model_version,
        "models": model_names,
        "samples": int(len(y_test)),
        "individual_artifacts": individual_artifacts,
    }


def prep_universal_batch(req: UniversalPrepRequest) -> dict:
    import json

    from .features import (
        FEATURE_COLS,
        TIMESFM_L175_FEATURE_COLS,
        build_feature_matrix,
        compute_cross_sectional_rank,
        sanitize_feature_frame,
        FEATURE_SEMANTIC_VERSION,
    )
    from .sequence_training import build_sequence_record
    # ROSTER-PREP-60: one owner shared with the screener's universe gate (schemas/, not KV).
    from services.price_history_contract import MIN_PRICE_ROWS

    t0 = time.time()
    label_horizon = _resolve_supported_label_horizon(req.label_horizon_days)
    pit_contract_sha256 = None
    pit_lags: dict[str, int] = {}
    if req.pit_contract_sha256 is not None and req.pit_contract_version is None:
        raise ValueError("pit_contract_sha256_without_version")
    if req.pit_contract_version is not None:
        # The lags come from this image's contract file; refuse one the controller did not bind.
        from .pit_contract import content_sha256, feature_lags, load
        pit_contract_sha256 = content_sha256(load(req.pit_contract_version))
        if req.pit_contract_sha256 != pit_contract_sha256:
            raise ValueError("pit_contract_sha256_mismatch")
        pit_lags = feature_lags(req.pit_contract_version)
    payloads = req.payloads
    shared_history = req.shared_market_history or {}
    ps_ts_map = req.per_stock_ts_map or {}

    all_dfs = []
    chip_coverage_items: list[dict] = []
    sequence_series: list[list[float]] = []
    sequence_records: list[dict] = []
    skipped = 0
    for payload in payloads:
        prices_data = payload.get("prices", [])
        if len(prices_data) < MIN_PRICE_ROWS:
            skipped += 1
            continue
        try:
            chips_input = payload.get("chips", [])
            market_upper = payload.get("market", "TW").upper()
            if market_upper in ("US", "NYSE", "NASDAQ"):
                chips_input = []
            me = payload.get("market_env") or {}
            if shared_history and "history" not in me:
                me["history"] = shared_history
            stock_id_str = str(payload.get("stock_id", ""))
            if ps_ts_map and stock_id_str in ps_ts_map:
                me["per_stock_ts"] = ps_ts_map[stock_id_str]
            df = build_feature_matrix(
                prices_data,
                payload.get("indicators", []),
                chips_input,
                payload.get("sentiment_scores", []),
                me,
                req.barrier_params or None,
                payload.get("stock_meta"),
                historical_training=True,
                pit_contract_version=req.pit_contract_version,
            )
            if "date" not in df.columns and len(prices_data) > 0:
                dates = [p.get("date", "") for p in prices_data]
                date_list = dates[-len(df):] if len(dates) >= len(df) else dates + [""] * (len(df) - len(dates))
                df = df.with_columns(pl.Series("_date", date_list))
            elif "date" in df.columns:
                df = df.with_columns(pl.col("date").cast(pl.Utf8).alias("_date"))
            else:
                df = df.with_columns(pl.lit("").alias("_date"))
            symbol = str(payload.get("symbol") or payload.get("stock_id") or "").strip()
            market = str(payload.get("market") or "TW").strip().upper()
            market_expr = pl.lit(market)
            if payload.get("market_since"):
                # C28-02 C3: before the current venue's listing date the venue is not
                # proven; UNKNOWN keeps lineage but is never a ranked label market.
                market_since = date.fromisoformat(str(payload["market_since"])).isoformat()
                market_expr = pl.when(pl.col("_date") < market_since).then(pl.lit("UNKNOWN")).otherwise(market_expr)
            df = df.with_columns(
                pl.lit(symbol).alias("_symbol"),
                market_expr.alias("_market"),
                (pl.col("sector").cast(pl.String).fill_null("unknown") if "sector" in df.columns else pl.lit("unknown")).alias("_sector"),
                pl.col("_date").shift(-label_horizon).alias("_label_known_date"),
            )
            if req.retain_unlabeled_features and market in ("TW", "TWO", "TWSE", "OTC"):
                from .feature_data_quality import require_technical_source_observations
                require_technical_source_observations(df, symbol)
            if req.feature_warmup_rows:
                # ret252/52w windows are undefined (safe-div zero) before this many rows.
                df = df.slice(req.feature_warmup_rows)
            try:
                chip_coverage_items.append(
                    chip_source_coverage(
                        df["_date"].to_list(), chips_input, me.get("per_stock_ts") or {},
                        market=market_upper, pit_lags=pit_lags,
                    )
                )
            except Exception as exc:
                chip_coverage_items.append({"error": type(exc).__name__})
            all_dfs.append(df)
            seq_record = build_sequence_record(
                symbol=str(payload.get("symbol") or payload.get("stock_id") or ""),
                market_type=str(payload.get("market") or "TW"),
                prices_data=prices_data,
                min_len=65,
            )
            if seq_record is not None:
                sequence_records.append(seq_record)
                sequence_series.append(seq_record["close"])
        except Exception as exc:
            if str(exc).startswith("feature_data_quality_"):
                raise
            symbol=str(payload.get("symbol") or payload.get("stock_id") or "unknown")
            raise ValueError(f"feature_data_quality_build_failed:{symbol}:{type(exc).__name__}") from exc

    if not all_dfs:
        return {"batch_index": req.batch_index, "rows": 0, "skipped": skipped, "error": "no valid stocks"}

    pooled = pl.concat(all_dfs, how="diagonal_relaxed")
    pooled = compute_cross_sectional_rank(pooled, return_col="target_5d", date_col="_date")
    print(
        f"[PrepBatch] Cross-sectional rank: mean={pooled['target_rank'].mean()}, "
        f"nulls={pooled['target_rank'].null_count()}"
    )

    from .formal_feature_contract import prep_feature_names, FEATURE131_SEMANTIC
    declared_names = prep_feature_names(req.feature_semantic_version, FEATURE_COLS)
    if req.feature_semantic_version == FEATURE131_SEMANTIC and req.active_features is not None:
        if req.active_features != declared_names:
            raise ValueError("formal131_prep_feature_filter_forbidden")
    active_filter = req.active_features
    if active_filter:
        keep_cols = [c for c in active_filter if c in pooled.columns]
        drop_cols = [c for c in FEATURE_COLS if c in pooled.columns and c not in keep_cols]
        if drop_cols:
            pooled = pooled.drop(drop_cols)
            print(f"[PrepBatch] Feature pool filter: kept {len(keep_cols)}, dropped {len(drop_cols)}")

    candidate_feature_cols = list(FEATURE_COLS) + [
        c for c in TIMESFM_L175_FEATURE_COLS if c not in FEATURE_COLS
    ]
    if req.feature_semantic_version == FEATURE131_SEMANTIC:
        candidate_feature_cols = declared_names
    available = [c for c in candidate_feature_cols if c in pooled.columns]
    if req.feature_semantic_version == FEATURE131_SEMANTIC and available != declared_names:
        raise ValueError("formal131_prep_source_columns_missing")
    quality_cols = ["_source_missing__" + c for c in available if "_source_missing__" + c in pooled.columns]
    select_cols = available + quality_cols + [
        "_sector",
        "target_rank",
        "_date",
        "_symbol",
        "_market",
        "_label_known_date",
    ]
    if "target_5d" in pooled.columns:
        select_cols.append("target_5d")
    # Rank/T5 eligibility must not depend on a separate future barrier hit.
    required_targets = ["target_rank"]
    if "target_5d" in select_cols:
        required_targets.append("target_5d")
    if req.retain_unlabeled_features:
        required_targets = []
    raw_selected = pooled.select(select_cols)
    missingness_by_feature = {
        col: float(raw_selected["_source_missing__" + col].mean())
        if "_source_missing__" + col in raw_selected.columns else
        float((~raw_selected[col].cast(pl.Float64, strict=False).is_finite().fill_null(False)).mean())
        for col in available
    }
    df_clean, cleaning_report = sanitize_feature_frame(
        raw_selected,
        feature_cols=available,
        required_target_cols=required_targets,
    )
    missing_lineage = {
        column: int(
            df_clean.select(
                pl.col(column).is_null()
                | (pl.col(column).cast(pl.Utf8).str.strip_chars() == "")
            ).to_series().sum()
        )
        for column in (("_date", "_symbol", "_market") if req.retain_unlabeled_features else ("_date", "_symbol", "_market", "_label_known_date"))
    }
    missing_lineage = {key: value for key, value in missing_lineage.items() if value > 0}
    if missing_lineage:
        raise ValueError(f"active8_oof_prep_lineage_missing:{missing_lineage}")
    if cleaning_report.get("features") or cleaning_report.get("target_rows_dropped"):
        print(f"[PrepBatch] Feature cleaning report: {cleaning_report}")
    X = df_clean.select(available).to_numpy()
    y = df_clean["target_rank"].to_numpy()
    target_returns_arr = df_clean["target_5d"].to_numpy()
    dates_arr = df_clean["_date"].to_numpy()
    symbols_arr = df_clean["_symbol"].to_numpy()
    markets_arr = df_clean["_market"].to_numpy()
    label_known_dates_arr = df_clean["_label_known_date"].to_numpy()
    sectors_arr = df_clean["_sector"].to_numpy()
    if df_clean.unique(["_market", "_symbol", "_date"]).height != df_clean.height:
        raise ValueError("feature_data_quality_duplicate_training_keys")
    cleaning_report["canonical_targets_required"] = req.retain_unlabeled_features
    if req.pit_contract_version is not None:
        cleaning_report["pit_contract_version"] = req.pit_contract_version
        cleaning_report["pit_contract_sha256"] = pit_contract_sha256
    cleaning_report["source_missingness_by_feature"] = missingness_by_feature
    cleaning_report["chip_source_coverage"] = merge_chip_source_coverage(
        chip_coverage_items,
        pit_lags=pit_lags,
    )
    cleaning_report["source_coverage_complete"] = all(rate < 1.0 for rate in missingness_by_feature.values())
    cleaning_report["sector_unknown_rows"] = int(np.isin(np.char.lower(sectors_arr.astype(str)), ["unknown", "", "0", "0.0"]).sum())
    cleaning_report["constant_features"] = [name for name in available if df_clean[name].n_unique() <= 1]
    cleaning_report["quality_status"] = "needs_source_review" if not cleaning_report["source_coverage_complete"] or cleaning_report["sector_unknown_rows"] else "source_checks_passed"
    missingness_rates_arr = np.array([missingness_by_feature.get(name, 0.0) for name in available], dtype=float)
    feature_names = available
    assert len(X) == len(y) == len(target_returns_arr) == len(dates_arr) == len(sectors_arr) == len(symbols_arr) == len(label_known_dates_arr), (
        "prep alignment broken: "
        f"X={len(X)} y={len(y)} dates={len(dates_arr)} sectors={len(sectors_arr)} "
        f"symbols={len(symbols_arr)} label_known_dates={len(label_known_dates_arr)}"
    )

    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")

    gcs_prefix = req.gcs_prefix.rstrip("/")
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        X=X,
        y=y,
        target_returns=target_returns_arr,
        dates=dates_arr,
        symbols=symbols_arr,
        markets=markets_arr,
        label_known_dates=label_known_dates_arr,
        sectors=sectors_arr,
        missingness_rates=missingness_rates_arr,
        series_close=np.array(sequence_series, dtype=object),
        sequence_records=np.array(sequence_records, dtype=object),
    )
    buf.seek(0)
    blob = bucket.blob(f"{gcs_prefix}/prep/batch_{req.batch_index}.npz")
    blob.upload_from_file(buf, content_type="application/octet-stream")

    if req.batch_index == 0:
        meta_blob = bucket.blob(f"{gcs_prefix}/prep/feature_names.json")
        meta_blob.upload_from_string(json.dumps(feature_names), content_type="application/json")
    report_blob = bucket.blob(f"{gcs_prefix}/prep/cleaning_report_batch_{req.batch_index}.json")
    report_blob.upload_from_string(
        json.dumps(cleaning_report, ensure_ascii=False),
        content_type="application/json",
    )

    elapsed = round(time.time() - t0, 1)
    print(
        f"[PrepBatch] batch_{req.batch_index}: {len(all_dfs)} stocks -> {len(X)} rows, "
        f"skipped {skipped}, {elapsed}s"
    )
    return {
        "batch_index": req.batch_index,
        "stocks_pooled": len(all_dfs),
        "rows": len(X),
        "features": len(feature_names),
        "series_count": len(sequence_series),
        "sequence_record_count": len(sequence_records),
        "cleaning_report": cleaning_report,
        "gcs_prefix": gcs_prefix,
        "skipped": skipped,
        "elapsed_s": elapsed,
    }


def prep_universal_batch_with_variants(req: UniversalPrepRequest, *, deadline: float | None = None) -> dict:
    """Legacy batch first, then each PIT variant of the same payloads (C28-02 P2 T1).

    A variant failure is reported under result["pit_variants"][prefix] and never touches
    the legacy result. deadline (time.monotonic()) skips a variant that would risk the
    function timeout, because a timeout would also lose the legacy batch.
    """
    if not req.pit_variants:
        return prep_universal_batch(req)
    started = time.monotonic()
    result = prep_universal_batch(req.model_copy(update={"pit_variants": []}))
    if not isinstance(result, dict) or result.get("error"):
        return result
    legacy_elapsed = time.monotonic() - started
    variants: dict[str, dict] = {}
    for spec in req.pit_variants:
        spec = spec if isinstance(spec, dict) else {}
        prefix = str(spec.get("gcs_prefix") or "").rstrip("/")
        try:
            version = spec.get("pit_contract_version")
            if (req.pit_contract_version is not None or not req.retain_unlabeled_features or not version
                    or not prefix.startswith("universal/oof_forward_prep_v2/") or ".." in prefix.split("/")
                    or prefix == req.gcs_prefix.rstrip("/") or prefix in variants):
                raise ValueError("pit_variant_spec_invalid")
            if not req.per_stock_ts_map:
                # Lagged fields would silently become 0 without their per-stock history.
                raise ValueError("daily_prep_pit_history_missing")
            if deadline is not None and time.monotonic() + legacy_elapsed * 1.25 > deadline:
                raise ValueError("pit_variant_time_budget_exceeded")
            out = prep_universal_batch(req.model_copy(update={
                "pit_variants": [], "gcs_prefix": prefix, "pit_contract_version": version,
                "pit_contract_sha256": spec.get("pit_contract_sha256")}))
            if not isinstance(out, dict) or out.get("error"):
                raise ValueError(str((out or {}).get("error") if isinstance(out, dict) else "pit_variant_invalid_result"))
            report = out.get("cleaning_report") or {}
            variants[prefix] = {"rows": out.get("rows"), "pit_contract_version": report.get("pit_contract_version"),
                                "pit_contract_sha256": report.get("pit_contract_sha256")}
        except Exception as exc:  # noqa: BLE001 - only this variant fails closed.
            variants[prefix or "<missing>"] = {"error": f"{type(exc).__name__}: {exc}"[:300]}
    return {**result, "pit_variants": variants}


def _iter_prep_blobs(
    bucket,
    keys: list[str],
    *,
    lookahead: int = 2,
    expected_generations: dict[str, str] | None = None,
    recorded_generations: dict[str, str] | None = None,
):
    """Stream prep `.npz` blobs without writing `_BLOB_BYTES_CACHE` (A1).

    Falls back to module-level `download_existing_blobs` only when monkeypatched in tests.
    """
    if download_existing_blobs is not _default_download_existing_blobs:
        return download_existing_blobs(bucket, keys, max_workers=4)
    return iter_existing_blobs(
        bucket,
        keys,
        lookahead=lookahead,
        memory_cache=False,
        expected_generations=expected_generations,
        recorded_generations=recorded_generations,
    )


def _resolve_tree_feature_dtype(models_filter: list[str] | None, raw_dtype: np.dtype) -> np.dtype:
    """Use float32 for ExtraTrees-only children (A6); preserve float64 for LightGBM/XGBoost."""
    if list(models_filter or []) == ["ExtraTrees"]:
        return np.dtype(np.float32)
    return np.dtype(raw_dtype)


def _columnwise_nanmedian(arr: np.ndarray) -> np.ndarray:
    """Compute column-wise nanmedian without copying the full 2D matrix."""
    return np.array(
        [np.nanmedian(arr[:, col_idx]) for col_idx in range(arr.shape[1])],
        dtype=float,
    )


def _stream_float64_columnwise_nanmedian(
    bucket,
    batch_keys: list[str],
    *,
    scope_mask: np.ndarray,
    scope_all_true: bool,
    keep_idx: list[int] | None,
    total_rows: int,
    n_selected_features: int,
    expected_generations: dict[str, str] | None = None,
    target_chunk_bytes: int = 1_200_000_000,
) -> tuple[np.ndarray, int]:
    """Compute exact float64 column-wise nanmedians via bounded-memory column chunks.

    Preserves bit-exact float64 `feature_medians` even when ExtraTrees trains on float32 (A6),
    without holding a full float64 matrix alongside float32 `X` or writing to container `/tmp`.
    """
    bytes_per_col = max(1, total_rows * 8)
    chunk_cols = max(1, min(n_selected_features, target_chunk_bytes // bytes_per_col))
    medians = np.empty(n_selected_features, dtype=float)
    passes = 0
    for col_start in range(0, n_selected_features, chunk_cols):
        col_end = min(n_selected_features, col_start + chunk_cols)
        width = col_end - col_start
        src_cols = keep_idx[col_start:col_end] if keep_idx is not None else slice(col_start, col_end)
        buf = np.empty((total_rows, width), dtype=np.float64)
        raw_off = 0
        out_off = 0
        for key, raw in _iter_prep_blobs(
            bucket,
            batch_keys,
            lookahead=1,
            expected_generations=expected_generations,
        ):
            if raw is None:
                raise ValueError(f"prep_batch_missing:{key}")
            with np.load(io.BytesIO(raw), allow_pickle=True) as data:
                bx = np.asarray(data["X"])
            del raw
            n_raw = len(bx)
            if not scope_all_true:
                bx = bx[scope_mask[raw_off : raw_off + n_raw]]
            raw_off += n_raw
            if len(bx):
                buf[out_off : out_off + len(bx)] = bx[:, src_cols]
                out_off += len(bx)
            del bx
        if out_off != total_rows:
            raise ValueError(f"prep_stream_median_mismatch:{out_off}/{total_rows}")
        chunk_medians = _columnwise_nanmedian(buf)
        medians[col_start:col_end] = chunk_medians
        del buf, chunk_medians
        gc.collect()
        passes += 1
    return medians, passes


def _stream_split_features(
    bucket,
    batch_keys: list[str],
    *,
    scope_mask: np.ndarray,
    scope_all_true: bool,
    train_mask: np.ndarray,
    test_mask: np.ndarray,
    keep_idx: list[int] | None,
    n_selected_features: int,
    x_dtype: np.dtype,
    expected_generations: dict[str, str] | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Stream `X_train` and `X_test` directly from cached `.npz` batches without materializing full `X` (A3/A7)."""
    n_train = int(train_mask.sum())
    n_test = int(test_mask.sum())
    X_train = np.empty((n_train, n_selected_features), dtype=x_dtype)
    X_test = np.empty((n_test, n_selected_features), dtype=x_dtype)
    raw_off = 0
    adm_off = 0
    tr_off = 0
    te_off = 0
    for key, raw in _iter_prep_blobs(
        bucket,
        batch_keys,
        lookahead=1,
        expected_generations=expected_generations,
    ):
        if raw is None:
            raise ValueError(f"prep_batch_missing:{key}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as data:
            bx = np.asarray(data["X"])
        del raw
        n_raw = len(bx)
        if not scope_all_true:
            b_scope = scope_mask[raw_off : raw_off + n_raw]
            bx = bx[b_scope]
        raw_off += n_raw
        n_adm = len(bx)
        if n_adm:
            b_tr = train_mask[adm_off : adm_off + n_adm]
            b_te = test_mask[adm_off : adm_off + n_adm]
            if b_tr.any():
                sel = bx[b_tr]
                if keep_idx is not None:
                    sel = sel[:, keep_idx]
                X_train[tr_off : tr_off + len(sel)] = sel
                tr_off += len(sel)
                del sel
            if b_te.any():
                sel = bx[b_te]
                if keep_idx is not None:
                    sel = sel[:, keep_idx]
                X_test[te_off : te_off + len(sel)] = sel
                te_off += len(sel)
                del sel
            adm_off += n_adm
        del bx
    if tr_off != n_train or te_off != n_test:
        raise ValueError(f"prep_stream_split_mismatch:train={tr_off}/{n_train}:test={te_off}/{n_test}")
    return X_train, X_test


def _stream_full_features(
    bucket,
    batch_keys: list[str],
    *,
    scope_mask: np.ndarray,
    scope_all_true: bool,
    keep_idx: list[int] | None,
    total_rows: int,
    n_selected_features: int,
    x_dtype: np.dtype,
    expected_generations: dict[str, str] | None = None,
) -> np.ndarray:
    """Stream full admitted `X` directly into a single pre-allocated array (A3/A4/A7)."""
    X = np.empty((total_rows, n_selected_features), dtype=x_dtype)
    raw_off = 0
    out_off = 0
    for key, raw in _iter_prep_blobs(
        bucket,
        batch_keys,
        lookahead=1,
        expected_generations=expected_generations,
    ):
        if raw is None:
            raise ValueError(f"prep_batch_missing:{key}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as data:
            bx = np.asarray(data["X"])
        del raw
        n_raw = len(bx)
        if not scope_all_true:
            b_scope = scope_mask[raw_off : raw_off + n_raw]
            bx = bx[b_scope]
        raw_off += n_raw
        if len(bx):
            if keep_idx is not None:
                bx = bx[:, keep_idx]
            X[out_off : out_off + len(bx)] = bx
            out_off += len(bx)
        del bx
    if out_off != total_rows:
        raise ValueError(f"prep_stream_full_mismatch:{out_off}/{total_rows}")
    return X


def train_universal_from_gcs(req: UniversalTrainRequest, *, market_conditioner: dict | None = None,
                             research_arm: dict | None = None, variant_challenger: dict | None = None) -> dict:
    """market_conditioner (W4(a) OOF challengers only): {alias, conditioner} from app.market_conditioner.
    research_arm (C28-11 research A/B only): app.research_arms.research_arm_spec of a one-model fold. Its
    data transform runs on the loaded prep before the scope mask and the rank rebuild; every artifact is
    written under the arm's research prefix and alias, never the prep prefix or a roster name. None (every
    formal run) changes nothing.
    variant_challenger (app.variant_challengers.identity, fold or full-fit): its data transform runs on the
    loaded prep after the archive row count and before the scope mask; artifacts carry the alias."""
    import json

    t0 = time.time()
    bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("GCS bucket not available")

    gcs_prefix = (req.gcs_prefix or "universal").rstrip("/")
    walk_forward_mode = (
        req.train_start is not None
        and req.train_end is not None
        and req.test_start is not None
        and req.test_end is not None
    )
    from .deployment_refit import requested, validate_full_history
    from .full_fit_scope import bounds, row_mask
    full_fit = requested(req.model_dump())
    stream_two_pass = (
        (full_fit or walk_forward_mode)
        and research_arm is None
        and variant_challenger is None
        and market_conditioner is None
    )

    all_X, all_y, all_target_returns, all_dates, all_missingness_rates = [], [], [], [], []
    all_symbols, all_markets, all_label_known_dates = [], [], []
    cache_before = get_gcs_batch_cache_stats()
    gcs_io = {"prep_objects": 0, "prep_bytes": 0, "download_elapsed_s": 0.0, "stream_passes": 1}
    gcs_t0 = time.time()
    batch_keys = [f"{gcs_prefix}/prep/batch_{i}.npz" for i in range(req.batch_count)]
    batch_generations: dict[str, str] = {}
    batches_loaded = 0
    archive_row_count = 0
    n_raw_features = 0
    raw_x_dtype: np.dtype | None = None
    for key, raw in _iter_prep_blobs(
        bucket,
        batch_keys,
        lookahead=2,
        recorded_generations=batch_generations,
    ):
        if raw is None:
            raise ValueError(f"prep_batch_missing:{key}")
        gcs_io["prep_objects"] += 1
        gcs_io["prep_bytes"] += len(raw)
        with np.load(io.BytesIO(raw), allow_pickle=True) as data:
            validate_tabular_batch(data, key=key)
            bx = np.asarray(data["X"])
            n_batch_rows = int(bx.shape[0])
            n_raw_features = int(bx.shape[1])
            if raw_x_dtype is None:
                raw_x_dtype = bx.dtype
            if not stream_two_pass:
                all_X.append(bx)
            del bx
            all_y.append(data["y"])
            if "target_returns" in data.files:
                all_target_returns.append(data["target_returns"])
            all_dates.append(data["dates"])
            if "symbols" in data.files:
                all_symbols.append(data["symbols"])
            if "markets" in data.files:
                all_markets.append(data["markets"])
            if "label_known_dates" in data.files:
                all_label_known_dates.append(data["label_known_dates"])
            if "missingness_rates" in data.files:
                all_missingness_rates.append(np.asarray(data["missingness_rates"], dtype=float))
        del raw
        batches_loaded += 1
        archive_row_count += n_batch_rows
        print(f"[TrainUniversal] {key.split('/')[-1]}: {n_batch_rows} rows loaded")
    gcs_io["download_elapsed_s"] = round(time.time() - gcs_t0, 3)
    gcs_io["cache"] = diff_gcs_batch_cache_stats(cache_before, get_gcs_batch_cache_stats())

    if batches_loaded != req.batch_count:
        raise ValueError("prep_batch_inventory_incomplete")
    if not batches_loaded:
        raise ValueError("No prep batches found in GCS")

    if stream_two_pass:
        X = None
    else:
        X = np.concatenate(all_X, axis=0)
        all_X.clear()
        del all_X
    batch_local_y = np.concatenate(all_y, axis=0)
    all_y.clear()
    target_returns_arr = (
        np.concatenate(all_target_returns, axis=0)
        if len(all_target_returns) == batches_loaded
        else np.asarray([], dtype=float)
    )
    all_target_returns.clear()
    dates_arr = np.concatenate(all_dates, axis=0)
    all_dates.clear()
    symbols_arr = (
        np.concatenate(all_symbols, axis=0)
        if len(all_symbols) == batches_loaded
        else np.asarray([], dtype=object)
    )
    all_symbols.clear()
    markets_arr = (
        np.concatenate(all_markets, axis=0)
        if len(all_markets) == batches_loaded
        else np.asarray([], dtype=object)
    )
    all_markets.clear()
    label_known_dates_arr = (
        np.concatenate(all_label_known_dates, axis=0)
        if len(all_label_known_dates) == batches_loaded
        else np.asarray([], dtype=object)
    )
    all_label_known_dates.clear()
    if len(batch_local_y) != archive_row_count:
        raise ValueError("prep_batch_rank_alignment_incomplete")
    if len(target_returns_arr) != archive_row_count:
        raise ValueError("global_cross_sectional_rank_requires_raw_target_returns")
    output_prefix, research_receipt = gcs_prefix, None
    score_only_arr: np.ndarray | None = None
    if research_arm is not None:
        from .research_arms import PAYLOAD_KEY, data_transform, oof_output_prefix
        arm_payload = {PAYLOAD_KEY: research_arm}
        output_prefix = oof_output_prefix(arm_payload, gcs_prefix)
        if (None in (req.train_start, req.train_end, req.test_start, req.test_end)
                or not req.output_model_version or getattr(req, "followup_webhook_url", None)
                or list(req.models_filter or []) != [research_arm.get("base_model")]):
            raise ValueError("research_arm_requires_one_model_walk_forward_fold")
        transform = data_transform(arm_payload)
        if transform is not None:
            arrays, research_receipt = transform(
                {"X": X, "target_returns": target_returns_arr, "dates": dates_arr, "symbols": symbols_arr,
                 "markets": markets_arr, "label_known_dates": label_known_dates_arr},
                ctx={"bucket": bucket, "prep_prefix": gcs_prefix, "spec": research_arm})
            X, target_returns_arr, dates_arr = arrays["X"], arrays["target_returns"], arrays["dates"]
            symbols_arr, markets_arr = arrays["symbols"], arrays["markets"]
            label_known_dates_arr = arrays["label_known_dates"]
            if "score_only" in arrays:
                score_only_arr = np.asarray(arrays["score_only"], dtype=bool).reshape(-1)
            # The batch-local rank is never trained on (rebuilt below from target_returns); keep it aligned.
            batch_local_y = np.zeros(len(X), dtype=float)
            print(f"[TrainUniversal] research arm {research_arm.get('alias')}: {research_receipt.get('transform')} "
                  f"rows {research_receipt.get('rows_in')} -> {research_receipt.get('rows_out')}")
    variant_feature_names: list[str] | None = None
    if variant_challenger is not None:
        # A data variant (app.variant_challengers): after the archive count, which the immutable full-fit
        # snapshot binds (its dropped rows are excluded rows of the scope, never a rewritten receipt).
        from .variant_challengers import apply_transform
        if (research_arm is not None or market_conditioner is not None
                or list(req.models_filter or []) != [variant_challenger.get("model")]):
            raise ValueError("variant_challenger_requires_one_model_run")
        fn_blob_pre = bucket.blob(f"{gcs_prefix}/prep/feature_names.json")
        if not fn_blob_pre.exists():
            raise ValueError("prep_feature_names_missing")
        raw_fn_pre = json.loads(fn_blob_pre.download_as_text())
        validate_feature_names(raw_fn_pre, X.shape[1] if X is not None else n_raw_features)
        if payload_semantic(req.model_dump()) == FEATURE131_SEMANTIC and raw_fn_pre != list(FEATURES131):
            raise ValueError("formal131_training_inventory_mismatch")
        arrays, variant_receipt = apply_transform(
            variant_challenger,
            {"X": X, "target_returns": target_returns_arr, "dates": dates_arr, "symbols": symbols_arr,
             "markets": markets_arr, "label_known_dates": label_known_dates_arr, "feature_names": list(raw_fn_pre)},
            ctx={"bucket": bucket, "prep_prefix": gcs_prefix, "feature_names": list(raw_fn_pre)})
        X, target_returns_arr, dates_arr = arrays["X"], arrays["target_returns"], arrays["dates"]
        symbols_arr, markets_arr, label_known_dates_arr = arrays["symbols"], arrays["markets"], arrays["label_known_dates"]
        if "score_only" in arrays:
            score_only_arr = np.asarray(arrays["score_only"], dtype=bool).reshape(-1)
        variant_feature_names = list(arrays.get("feature_names") or raw_fn_pre)
        batch_local_y = np.zeros(len(X), dtype=float)  # never trained on (rebuilt below from target_returns)
        variant_challenger = {**variant_challenger, "receipt": variant_receipt}
        print(f"[TrainUniversal] variant {variant_challenger.get('alias')}: {variant_receipt.get('transform')} "
              f"rows {variant_receipt.get('rows_in')} -> {variant_receipt.get('rows_out')} cols={len(variant_feature_names)}")
    if score_only_arr is not None and len(score_only_arr) != len(dates_arr):
        raise ValueError("score_only_row_alignment_mismatch")
    scope_mask = row_mask(req.model_dump(), dates_arr, label_known_dates_arr)
    scope_all_true = bool(scope_mask.all())
    if not scope_all_true:
        if X is not None:
            X = X[scope_mask]
        batch_local_y = batch_local_y[scope_mask]
        target_returns_arr = target_returns_arr[scope_mask]
        dates_arr = dates_arr[scope_mask]
        symbols_arr = symbols_arr[scope_mask]
        markets_arr = markets_arr[scope_mask]
        label_known_dates_arr = label_known_dates_arr[scope_mask]
        if score_only_arr is not None:
            score_only_arr = score_only_arr[scope_mask]
    total_rows = int(len(dates_arr))
    has_score_only = bool(score_only_arr is not None and score_only_arr.any())
    trainable_mask_full = (~score_only_arr) if has_score_only else None
    effective_full_rows = int(trainable_mask_full.sum()) if trainable_mask_full is not None else total_rows
    dates_for_full = dates_arr[trainable_mask_full] if trainable_mask_full is not None else dates_arr
    lkd_for_full = label_known_dates_arr[trainable_mask_full] if trainable_mask_full is not None else label_known_dates_arr
    y = _recompute_target_rank_with_score_only(
        target_returns_arr,
        dates_arr,
        markets_arr if len(markets_arr) == total_rows else None,
        score_only_arr,
    )
    print(
        f"[TrainUniversal] target rank rebuilt after concat: "
        f"version={GLOBAL_CROSS_SECTIONAL_RANK_VERSION} rows={len(y)}"
    )

    fn_blob = bucket.blob(f"{gcs_prefix}/prep/feature_names.json")
    if not fn_blob.exists():
        raise ValueError("prep_feature_names_missing")
    raw_prep_feature_names = json.loads(fn_blob.download_as_text())
    feature_semantic = payload_semantic(req.model_dump())
    if variant_feature_names is not None:
        feature_names = variant_feature_names
        validate_feature_names(feature_names, X.shape[1] if X is not None else len(feature_names))
    else:
        feature_names = raw_prep_feature_names
        validate_feature_names(feature_names, X.shape[1] if X is not None else n_raw_features)
        if feature_semantic == FEATURE131_SEMANTIC and feature_names != list(FEATURES131):
            raise ValueError("formal131_training_inventory_mismatch")
    validate_prep_keys(dates_arr, symbols_arr, markets_arr)
    batch_local_y = None
    if not walk_forward_mode:
        target_returns_arr = None
        symbols_arr = None
        markets_arr = None
    prep_missingness_rates = np.vstack(all_missingness_rates).mean(axis=0)
    if variant_feature_names is not None:
        base_missingness = dict(zip(raw_prep_feature_names, prep_missingness_rates.tolist()))
        prep_missingness_rates = np.asarray([base_missingness.get(name, 0.0) for name in feature_names])
    if market_conditioner is not None:
        from .market_conditioner import apply_block
        if list(req.models_filter or []) != [market_conditioner.get("model")] or not req.skip_feature_pool:
            raise ValueError("market_conditioner_requires_one_model_full_pool")
        base_missingness = dict(zip(feature_names, prep_missingness_rates.tolist()))
        X, feature_names, receipt = apply_block(X, dates_arr, feature_names, market_conditioner["conditioner"])
        market_conditioner = {**market_conditioner, "receipt": receipt}
        prep_missingness_rates = np.asarray([base_missingness.get(name, 0.0) for name in feature_names])

    feature_pool_selection_evidence: dict = {}
    feature_pool_model_policies: dict = {}
    feature_pool_contract: dict = {}
    pool_path = req.feature_pool_path or "universal/feature_pool.json"
    try:
        pool_blob = bucket.blob(pool_path)
        if pool_blob.exists():
            feature_pool_contract = json.loads(pool_blob.download_as_text())
            feature_pool_selection_evidence = dict(feature_pool_contract.get("selection_evidence") or {})
            feature_pool_model_policies = dict(feature_pool_contract.get("model_feature_policies") or {})
    except Exception as exc:
        print(f"[TrainUniversal] Feature pool contract load failed: {exc}")

    force_full_feature_pool = should_force_full_feature_pool(req.models_filter)
    effective_skip_feature_pool = req.skip_feature_pool or force_full_feature_pool
    keep_idx: list[int] | None = None
    if effective_skip_feature_pool:
        reason = "skip_feature_pool=True"
        if force_full_feature_pool and not req.skip_feature_pool:
            reason = f"models_filter={req.models_filter} -> full-feature policy"
        print(f"[TrainUniversal] {reason} -> using all {len(feature_names)} features")
    else:
        try:
            if feature_pool_contract:
                active = feature_pool_contract.get("tree_active") or feature_pool_contract.get("active", [])
                if active:
                    selected_idx = [i for i, name in enumerate(feature_names) if name in set(active)]
                    if selected_idx:
                        orig_count = len(feature_names)
                        keep_idx = selected_idx
                        if X is not None:
                            X = X[:, keep_idx]
                        feature_names = [feature_names[i] for i in keep_idx]
                        prep_missingness_rates = prep_missingness_rates[keep_idx]
                        print(f"[TrainUniversal] Feature pool filter ({pool_path}): {len(keep_idx)} active (from {orig_count} total)")
                    else:
                        print(f"[TrainUniversal] Feature pool {pool_path} has {len(active)} active but none match prep columns, using all")
                else:
                    print(f"[TrainUniversal] Feature pool {pool_path} empty, using all features")
            else:
                print(f"[TrainUniversal] No {pool_path}, using all features")
        except Exception as exc:
            print(f"[TrainUniversal] Feature pool load failed (using all): {exc}")

    n_selected_features = len(feature_names)
    resolved_x_dtype = _resolve_tree_feature_dtype(req.models_filter, raw_x_dtype or np.dtype(np.float64))
    print(f"[TrainUniversal] Total: {total_rows} rows x {n_selected_features} features")

    immutable_oof_mode = requires_immutable_oof_snapshot(req)
    immutable_prep_freshness = None
    if not walk_forward_mode and immutable_oof_mode:
        if not req.dataset_snapshot:
            raise RuntimeError("immutable OOF snapshot contract missing for versioned full-fit registration")
        # The immutable receipt describes the entire archive. The explicit
        # full-fit scope admits only cutoff-safe rows; never rewrite its receipt
        # to make the admitted count look like the original archive count.
        # Fail before any expensive fit when either boundary is invalid.
        immutable_prep_freshness = validate_immutable_oof_snapshot_for_registration(
            req.dataset_snapshot, gcs_prefix=gcs_prefix, rows=effective_full_rows,
            dates=dates_for_full, label_known_dates=lkd_for_full,
            run_date=req.run_date, release_training_contract=req.release_training_contract,
            source_rows=archive_row_count, input_scope=bounds(req.model_dump()),
        )
    deployment_fit = validate_full_history(
        signal_dates=dates_for_full, label_known_dates=lkd_for_full,
        cutoff=req.as_of_date or req.run_date,
    ) if full_fit else None
    if deployment_fit is not None:
        deployment_fit["input_scope"] = bounds(req.model_dump())
    original_output_version = req.output_model_version
    req = normalize_universal_lifecycle_request(
        req,
        gcs_prefix=gcs_prefix,
        walk_forward_mode=walk_forward_mode,
    )
    if req.output_model_version and not original_output_version and gcs_prefix == "universal" and not walk_forward_mode:
        print(
            "[TrainUniversal] Lifecycle guard: generated artifact candidate version "
            f"{req.output_model_version}; flat-file production overwrite disabled"
        )

    validation_policy = ValidationGovernancePolicy.from_env().to_split_params(
        {
            "embargo_base_days": req.embargo_base_days,
            "embargo_pct": req.embargo_pct,
            "max_embargo_days": req.max_embargo_days,
            "cpcv_n_groups": req.cpcv_n_groups,
            "cpcv_n_test_groups": req.cpcv_n_test_groups,
            "cpcv_min_train_groups": req.cpcv_min_train_groups,
        }
    )
    validation_split_metadata: dict[str, object] = build_validation_split_metadata(
        validation_policy,
        enable_model_cpcv=req.enable_model_cpcv,
    )
    score_only_test_summary: dict | None = None
    if walk_forward_mode:
        print(
            f"[TrainUniversal] Walk-forward mode: train={req.train_start}..{req.train_end} "
            f"test={req.test_start}..{req.test_end} window_id={req.window_id}"
        )
        from .purged_cv import purged_explicit_walk_forward_indices

        label_horizon_days = req.label_horizon_days or 5
        if len(target_returns_arr) != total_rows or len(symbols_arr) != total_rows or len(markets_arr) != total_rows or len(label_known_dates_arr) != total_rows:
            raise ValueError("walk_forward_prep_missing_target_return_symbol_market_or_label_known_date_lineage")
        train_idx, test_idx, walk_forward_split_metadata = purged_explicit_walk_forward_indices(
            dates_arr,
            train_start=req.train_start,
            train_end=req.train_end,
            test_start=req.test_start,
            test_end=req.test_end,
            label_horizon_days=label_horizon_days,
            label_known_dates=label_known_dates_arr,
            score_only=score_only_arr,
        )
        if score_only_arr is not None:
            if score_only_arr[train_idx].any():
                raise RuntimeError("score_only_rows_leaked_into_outer_train")
            so_test_mask = score_only_arr[test_idx]
            so_test_dates = sorted({str(d)[:10] for d in dates_arr[test_idx][so_test_mask]}) if so_test_mask.any() else []
            score_only_test_summary = {
                "score_only_rows": int(so_test_mask.sum()),
                "score_only_dates": int(len(so_test_dates)),
                "score_only_date_values": so_test_dates,
            }
            walk_forward_split_metadata = {
                **walk_forward_split_metadata,
                **score_only_test_summary,
            }
        y_train, dates_train = y[train_idx], dates_arr[train_idx]
        y_test, dates_test = y[test_idx], dates_arr[test_idx]
        symbols_test = symbols_arr[test_idx]
        markets_test = markets_arr[test_idx]
        label_known_dates_test = label_known_dates_arr[test_idx]
        target_returns_test = target_returns_arr[test_idx]
        if len(train_idx) < 500:
            raise ValueError(
                f"Walk-forward train window {req.train_start}..{req.train_end} has only "
                f"{len(train_idx)} samples (<500 minimum)"
            )
        if len(test_idx) < 100:
            raise ValueError(
                f"Walk-forward test window {req.test_start}..{req.test_end} has only "
                f"{len(test_idx)} samples (<100 minimum)"
            )
        if stream_two_pass:
            train_mask = np.zeros(total_rows, dtype=bool)
            train_mask[train_idx] = True
            test_mask = np.zeros(total_rows, dtype=bool)
            test_mask[test_idx] = True
            X_train, X_test = _stream_split_features(
                bucket,
                batch_keys,
                scope_mask=scope_mask,
                scope_all_true=scope_all_true,
                train_mask=train_mask,
                test_mask=test_mask,
                keep_idx=keep_idx,
                n_selected_features=n_selected_features,
                x_dtype=resolved_x_dtype,
                expected_generations=batch_generations,
            )
            gcs_io["stream_passes"] += 1
            del train_mask, test_mask
        else:
            X_train = X[train_idx]
            X_test = X[test_idx]
            X = None  # walk-forward never refits or runs full-X CPCV
            gc.collect()
        print(
            f"[TrainUniversal] Walk-forward split: train={len(X_train)}, test={len(X_test)}, "
            f"purged={walk_forward_split_metadata['purged_row_count']} rows/"
            f"{walk_forward_split_metadata['purged_date_count']} dates, "
            f"label_horizon={label_horizon_days}d"
        )
        validation_split_metadata = {
            **validation_split_metadata,
            **walk_forward_split_metadata,
            "window_id": req.window_id,
            "train_range": walk_forward_split_metadata["effective_train_range"],
            "cpcv_available": True,
            "cpcv_default": {
                "method": "combinatorial_purged_cv",
                "n_groups": validation_policy["cpcv_n_groups"],
                "n_test_groups": validation_policy["cpcv_n_test_groups"],
                "min_train_groups": validation_policy["cpcv_min_train_groups"],
            },
        }
    else:
        if effective_full_rows < 1000:
            raise ValueError(f"Pooled rows below 1000 ({effective_full_rows})")
        from .purged_cv import (
            cpcv_split_count,
            dynamic_embargo_days,
            purged_train_test_masks,
            purged_train_test_split,
        )

        embargo_days = dynamic_embargo_days(
            len(np.unique(dates_for_full)),
            base_days=int(validation_policy["embargo_base_days"]),
            embargo_pct=float(validation_policy["embargo_pct"]),
            max_days=int(validation_policy["max_embargo_days"]),
        )
        if stream_two_pass:
            train_mask, test_mask, _ = purged_train_test_masks(
                dates_arr,
                test_ratio=0.2,
                embargo_days=embargo_days,
                score_only=score_only_arr,
            )
            y_train, dates_train = y[train_mask], dates_arr[train_mask]
            y_test, dates_test = y[test_mask], dates_arr[test_mask]
            X_train, X_test = _stream_split_features(
                bucket,
                batch_keys,
                scope_mask=scope_mask,
                scope_all_true=scope_all_true,
                train_mask=train_mask,
                test_mask=test_mask,
                keep_idx=keep_idx,
                n_selected_features=n_selected_features,
                x_dtype=resolved_x_dtype,
                expected_generations=batch_generations,
            )
            gcs_io["stream_passes"] += 1
            del train_mask, test_mask
        else:
            X_train, y_train, dates_train, X_test, y_test, dates_test = purged_train_test_split(
                X,
                y,
                dates_arr,
                test_ratio=0.2,
                embargo_days=embargo_days,
                score_only=score_only_arr,
            )
        symbols_test = np.asarray([""] * len(y_test), dtype=object)
        markets_test = np.asarray([""] * len(y_test), dtype=object)
        label_known_dates_test = np.asarray([""] * len(y_test), dtype=object)
        target_returns_test = y_test
        print(f"[TrainUniversal] Purged split: train={len(X_train)}, test={len(X_test)}, embargo={embargo_days}d")
        validation_split_metadata = {
            **validation_split_metadata,
            "method": "purged_holdout_dynamic_embargo",
            "purged": True,
            "embargo_days": embargo_days,
            "embargo_pct": validation_policy["embargo_pct"],
            "max_embargo_days": validation_policy["max_embargo_days"],
            "cpcv_available": True,
            "cpcv_default": {
                "method": "combinatorial_purged_cv",
                "n_groups": validation_policy["cpcv_n_groups"],
                "n_test_groups": validation_policy["cpcv_n_test_groups"],
                "min_train_groups": validation_policy["cpcv_min_train_groups"],
                "split_count": cpcv_split_count(
                    n_groups=int(validation_policy["cpcv_n_groups"]),
                    n_test_groups=int(validation_policy["cpcv_n_test_groups"]),
                ),
            },
        }

    validation_train_rows = int(len(X_train))
    validation_test_rows = int(len(X_test))
    fitted_rows = effective_full_rows if deployment_fit is not None else validation_train_rows

    results = {}
    trained_models: dict[str, object] = {}
    oos_rank_predictions: dict[str, np.ndarray] = {}
    model_cpcv_evidence_by_model: dict[str, dict] = {}
    _filter = set(req.models_filter) if req.models_filter else None
    _default_trainable_models = set(TREE_MODEL_NAMES)
    _allowed_trainable_models = set(TREE_MODEL_NAMES)

    def _should_train(name: str) -> bool:
        if name not in _allowed_trainable_models:
            return False
        if _filter is None:
            return name in _default_trainable_models
        return name in _filter

    class _SkipModel(Exception):
        pass

    from scipy.stats import spearmanr as _spearmanr

    def _oos_ic(preds: np.ndarray, y_actual: np.ndarray) -> float:
        if len(preds) < 10 or np.std(preds) < 1e-10 or np.std(y_actual) < 1e-10:
            return 0.0
        rho, _ = _spearmanr(preds, y_actual)
        return float(rho) if not np.isnan(rho) else 0.0

    try:
        if not _should_train("XGBoost"):
            raise _SkipModel()
        from xgboost import XGBRegressor

        xgb = XGBRegressor(
            n_estimators=300,
            max_depth=6,
            learning_rate=0.03,
            objective="reg:squarederror",
            subsample=0.8,
            colsample_bytree=0.8,
            eval_metric="rmse",
            random_state=42,
            verbosity=0,
            n_jobs=2,
        )
        print(f"[TrainUniversal] XGBoost fit starting rows={len(X_train)} features={len(feature_names)}")
        xgb.fit(X_train, y_train)
        preds = xgb.predict(X_test)
        ic = _oos_ic(preds, y_test)
        trained_models["XGBoost"] = xgb
        oos_rank_predictions["XGBoost"] = np.clip(np.asarray(preds, dtype=float).reshape(-1), 0.0, 1.0)
        results["XGBoost"] = {"oos_ic": round(ic, 4), "train": len(X_train), "test": len(X_test), "saved": True}
        print(f"[TrainUniversal] XGBoost IC={ic:.4f}")
    except _SkipModel:
        results["XGBoost"] = {"skipped": True}
    except Exception as exc:
        results["XGBoost"] = {"error": str(exc)}
        print(f"[TrainUniversal] XGBoost failed: {exc}")


    try:
        if not _should_train("ExtraTrees"):
            raise _SkipModel()
        from sklearn.ensemble import ExtraTreesRegressor

        et = ExtraTreesRegressor(
            n_estimators=300,
            max_depth=8,
            min_samples_split=10,
            min_samples_leaf=5,
            max_features="sqrt",
            bootstrap=True,
            random_state=42,
            n_jobs=2,
        )
        print(f"[TrainUniversal] ExtraTrees fit starting rows={len(X_train)} features={len(feature_names)}")
        et.fit(X_train, y_train)
        preds = et.predict(X_test)
        ic = _oos_ic(preds, y_test)
        trained_models["ExtraTrees"] = et
        oos_rank_predictions["ExtraTrees"] = np.clip(np.asarray(preds, dtype=float).reshape(-1), 0.0, 1.0)
        results["ExtraTrees"] = {"oos_ic": round(ic, 4), "train": len(X_train), "test": len(X_test), "saved": True}
        print(f"[TrainUniversal] ExtraTrees IC={ic:.4f}")
    except _SkipModel:
        results["ExtraTrees"] = {"skipped": True}
    except Exception as exc:
        results["ExtraTrees"] = {"error": str(exc)}
        print(f"[TrainUniversal] ExtraTrees failed: {exc}")

    try:
        if not _should_train("LightGBM"):
            raise _SkipModel()
        import lightgbm as lgb

        lgbm = lgb.LGBMRegressor(
            n_estimators=300,
            max_depth=6,
            learning_rate=0.03,
            objective="regression",
            num_leaves=63,
            subsample=0.8,
            subsample_freq=1,
            colsample_bytree=0.8,
            min_child_samples=20,
            random_state=42,
            verbose=-1,
            n_jobs=2,
            force_col_wise=True,
        )
        print(f"[TrainUniversal] LightGBM fit starting rows={len(X_train)} features={len(feature_names)}")
        lgbm.fit(X_train, y_train)
        preds = lgbm.predict(X_test)
        ic = _oos_ic(preds, y_test)
        trained_models["LightGBM"] = lgbm
        oos_rank_predictions["LightGBM"] = np.clip(np.asarray(preds, dtype=float).reshape(-1), 0.0, 1.0)
        results["LightGBM"] = {"oos_ic": round(ic, 4), "train": len(X_train), "test": len(X_test), "saved": True}
        print(f"[TrainUniversal] LightGBM IC={ic:.4f}")
    except _SkipModel:
        results["LightGBM"] = {"skipped": True}
    except Exception as exc:
        results["LightGBM"] = {"error": str(exc)}
        print(f"[TrainUniversal] LightGBM failed: {exc}")


    print("[TrainUniversal] Prep data preserved for SHAP audit")
    elapsed = round(time.time() - t0, 1)
    print(f"[TrainUniversal] Done in {elapsed}s -> {len(results)} models")

    outer_test_evidence = req.fold_model_cpcv == "outer_test_date_panel" and walk_forward_mode
    if req.enable_model_cpcv and outer_test_evidence:
        from .model_validation import build_model_cpcv_evidence, date_panel_fold_metrics

        for model_name in TREE_MODEL_NAMES:
            if model_name not in oos_rank_predictions:
                continue
            evidence = build_model_cpcv_evidence(
                model=model_name,
                fold_metrics=date_panel_fold_metrics(dates_test, oos_rank_predictions[model_name], y_test),
                policy=req.model_cpcv_policy,
                family="tree",
                coverage_mode="date_symbol_panel",
                method="outer_test_date_panel_rank_ic",
            )
            evidence["data_scope"] = {"source": "outer_test_fold", "rows": int(len(y_test)),
                                      "nested_cpcv": "skipped_r33_oof_fold"}
            model_cpcv_evidence_by_model[model_name] = evidence
            results.setdefault(model_name, {})["model_cpcv"] = evidence
            print(f"[TrainUniversal] {model_name} outer-test evidence decision={evidence['decision']} "
                  f"folds={evidence['folds']} ic={evidence['oos_ic_mean']}")
    elif req.enable_model_cpcv:
        try:
            from .model_validation import evaluate_model_cpcv_rank_ic

            if not walk_forward_mode and X is None:
                # A5/A7: release split matrices before loading full X for non-WF CPCV (reused for refit).
                X_train = X_test = None
                gc.collect()
                X = _stream_full_features(
                    bucket,
                    batch_keys,
                    scope_mask=scope_mask,
                    scope_all_true=scope_all_true,
                    keep_idx=keep_idx,
                    total_rows=total_rows,
                    n_selected_features=n_selected_features,
                    x_dtype=resolved_x_dtype,
                    expected_generations=batch_generations,
                )
                gcs_io["stream_passes"] += 1

            # Nested diagnostics must not see the outer test, score_only, or later prep rows.
            if walk_forward_mode:
                cpcv_X, cpcv_y, cpcv_dates = (X_train, y_train, dates_train)
            elif trainable_mask_full is not None:
                cpcv_X, cpcv_y, cpcv_dates = (X[trainable_mask_full], y[trainable_mask_full], dates_for_full)
            else:
                cpcv_X, cpcv_y, cpcv_dates = (X, y, dates_arr)

            def _tree_cpcv_fit_predict(model_name: str, train_idx: np.ndarray, test_idx: np.ndarray) -> np.ndarray:
                if model_name == "XGBoost":
                    from xgboost import XGBRegressor

                    model = XGBRegressor(
                        n_estimators=300,
                        max_depth=6,
                        learning_rate=0.03,
                        objective="reg:squarederror",
                        subsample=0.8,
                        colsample_bytree=0.8,
                        eval_metric="rmse",
                        random_state=42,
                        verbosity=0,
                        n_jobs=2,
                    )
                elif model_name == "ExtraTrees":
                    from sklearn.ensemble import ExtraTreesRegressor

                    model = ExtraTreesRegressor(
                        n_estimators=300,
                        max_depth=8,
                        min_samples_split=10,
                        min_samples_leaf=5,
                        max_features="sqrt",
                        bootstrap=True,
                        random_state=42,
                        n_jobs=2,
                    )
                elif model_name == "LightGBM":
                    import lightgbm as lgb

                    model = lgb.LGBMRegressor(
                        n_estimators=300,
                        max_depth=6,
                        learning_rate=0.03,
                        objective="regression",
                        num_leaves=63,
                        subsample=0.8,
                        subsample_freq=1,
                        colsample_bytree=0.8,
                        min_child_samples=20,
                        random_state=42,
                        verbose=-1,
                        n_jobs=2,
                        force_col_wise=True,
                    )
                else:
                    raise ValueError(f"Unsupported CPCV model family: {model_name}")
                model.fit(cpcv_X[train_idx], cpcv_y[train_idx])
                return np.asarray(model.predict(cpcv_X[test_idx]), dtype=float)

            for model_name in TREE_MODEL_NAMES:
                if model_name not in trained_models:
                    continue
                print(f"[TrainUniversal] {model_name} CPCV starting")
                evidence = evaluate_model_cpcv_rank_ic(
                    model=model_name,
                    X=cpcv_X,
                    y=cpcv_y,
                    dates=cpcv_dates,
                    fit_predict=lambda train_idx, test_idx, name=model_name: _tree_cpcv_fit_predict(
                        name,
                        train_idx,
                        test_idx,
                    ),
                    n_groups=int(validation_policy["cpcv_n_groups"]),
                    n_test_groups=int(validation_policy["cpcv_n_test_groups"]),
                    embargo_days=int(validation_policy["embargo_base_days"]),
                    min_train_groups=int(validation_policy["cpcv_min_train_groups"]),
                    embargo_pct=float(validation_policy["embargo_pct"]),
                    max_embargo_days=int(validation_policy["max_embargo_days"]),
                    policy=req.model_cpcv_policy,
                )
                evidence["data_scope"] = {
                    "source": "purged_outer_train" if walk_forward_mode else "full_training_prep",
                    "rows": int(len(cpcv_X)),
                    "date_min": str(min(cpcv_dates)),
                    "date_max": str(max(cpcv_dates)),
                }
                model_cpcv_evidence_by_model[model_name] = evidence
                results.setdefault(model_name, {})["model_cpcv"] = evidence
                print(
                    f"[TrainUniversal] {model_name} CPCV decision={evidence['decision']} "
                    f"folds={evidence['folds']} ic={evidence['oos_ic_mean']}"
                )
        except Exception as exc:
            results["ModelCPCV"] = {"error": str(exc)}
            print(f"[TrainUniversal] Model CPCV failed: {exc}")
        for model_name, evidence in build_non_tree_model_cpcv_gap_evidence(
            list(trained_models.keys()),
            validation_split_metadata=validation_split_metadata,
        ).items():
            if model_name not in model_cpcv_evidence_by_model:
                model_cpcv_evidence_by_model[model_name] = evidence
                results.setdefault(model_name, {})["model_cpcv"] = evidence
                print(
                    f"[TrainUniversal] {model_name} CPCV decision=FAIL "
                    f"reason={evidence['failed_gates'][0]}"
                )

    ic_tracking = {}
    circuit_breaker_triggered = False
    for model_name, model_result in results.items():
        if model_result.get("error"):
            continue
        if model_result.get("skipped"):
            continue
        try:
            oos_ic = float(model_result.get("oos_ic") or 0.0)
        except (TypeError, ValueError):
            oos_ic = 0.0
        validation_policy = resolve_model_validation_policy(
            model_name=model_name,
            family=model_result.get("family"),
            regime=model_result.get("regime"),
            stage="lifecycle",
            sample_count=validation_test_rows,
            fold_count=int((model_cpcv_evidence_by_model.get(model_name) or {}).get("folds") or 0),
            search_trials=model_result.get("search_trials"),
        )
        oos_policy = validation_policy["oos_ic"]
        min_oos_ic = float(oos_policy.get("min_oos_ic_mean") or 0.0)
        weak_oos_ic = float(oos_policy.get("weak_oos_ic_mean") or min_oos_ic)
        ic_tracking[model_name] = {
            "oos_ic": oos_ic,
            "oos_samples": validation_test_rows,
            "passed": oos_ic > min_oos_ic,
            "validation_policy_version": validation_policy["policy_version"],
            "validation_policy_source": validation_policy["source"],
            "validation_policy_family": validation_policy["family"],
            "validation_policy_regime": validation_policy["regime"],
            "min_oos_ic_mean": min_oos_ic,
            "weak_oos_ic_mean": weak_oos_ic,
        }
        if model_name in model_cpcv_evidence_by_model:
            ic_tracking[model_name]["model_cpcv"] = model_cpcv_evidence_by_model[model_name]
        if oos_ic <= min_oos_ic:
            circuit_breaker_triggered = True
            print(
                f"[IC-Breaker] {model_name} OOS IC={oos_ic:.4f} "
                f"<= policy_floor={min_oos_ic:.4f} -> breaker"
            )
        elif oos_ic < weak_oos_ic:
            print(
                f"[IC-Warning] {model_name} OOS IC={oos_ic:.4f} "
                f"< policy_weak={weak_oos_ic:.4f} -> watch drift"
            )

    oos_artifact = None
    if req.output_model_version and oos_rank_predictions:
        try:
            oos_artifact = _save_oos_rank_artifact(
                bucket=bucket,
                req=req,
                oos_rank_predictions=oos_rank_predictions,
                y_test=target_returns_test,
                dates_test=dates_test,
                symbols_test=symbols_test,
                markets_test=markets_test,
                label_known_dates_test=label_known_dates_test,
                feature_names=feature_names,
                train_label_known_max=validation_split_metadata.get("train_label_known_max"),
                **({"market_conditioner": market_conditioner} if market_conditioner is not None else {}),
                **({"research_arm": {"spec": research_arm, "receipt": research_receipt}}
                   if research_arm is not None else {}),
                **({"variant_challenger": variant_challenger} if variant_challenger is not None else {}),
                **({"score_only_test_summary": score_only_test_summary} if score_only_test_summary is not None else {}),
            )
            if oos_artifact:
                print(
                    f"[TrainUniversal] OOS artifact saved: {oos_artifact['path']} "
                    f"models={oos_artifact['models']}"
                )
        except Exception as exc:
            print(f"[TrainUniversal] OOS artifact save failed: {exc}")
            results["OOSArtifact"] = {"error": str(exc)}

    if req.models_filter is not None:
        print(f"[IC-Track] models_filter={req.models_filter} -> skip GCS write (orchestrator will merge)")
    else:
        try:
            ic_record = {
                "computed_at": now_utc_iso(),
                "models": ic_tracking,
                "circuit_breaker": circuit_breaker_triggered,
                "train_samples": fitted_rows,
                "test_samples": validation_test_rows,
            }
            if walk_forward_mode:
                ic_record.update(
                    {
                        "window_id": req.window_id,
                        "train_range": [req.train_start, req.train_end],
                        "test_range": [req.test_start, req.test_end],
                    }
                )
            ic_json = json.dumps(ic_record, indent=2)
            ic_base_prefix = (output_prefix if research_arm is not None
                              else req.gcs_prefix.rstrip("/") if req.gcs_prefix else "universal")
            bucket.blob(f"{ic_base_prefix}/ic_tracking.json").upload_from_string(
                ic_json,
                content_type="application/json",
            )
            if not walk_forward_mode:
                month = now_utc_iso()[:7]
                bucket.blob(f"{ic_base_prefix}/ic_history/{month}.json").upload_from_string(
                    ic_json,
                    content_type="application/json",
                )
            print(
                f"[IC-Track] Saved {ic_base_prefix}/ic_tracking.json "
                f"(breaker={'ON' if circuit_breaker_triggered else 'OFF'})"
            )
        except Exception as exc:
            print(f"[IC-Track] GCS save failed: {exc}")

    if circuit_breaker_triggered:
        print("[IC-Breaker] At least one model OOS IC <= 0; models still saved, ensemble will downweight")

    base_training_run_id = str(
        req.output_model_version
        or f"{gcs_prefix}:{now_utc_iso().replace(':', '').replace('-', '')}"
    )
    training_run_id = (
        f"{base_training_run_id}-{req.training_run_suffix}"
        if req.training_run_suffix
        else base_training_run_id
    )
    manifest_path = f"{output_prefix}/manifests/{training_run_id}.json"
    req_params = req.model_dump() if hasattr(req, "model_dump") else req.dict()
    manifest_dates = dates_arr if walk_forward_mode else dates_for_full
    manifest_lkds = label_known_dates_arr if walk_forward_mode else lkd_for_full
    manifest_rows = total_rows if walk_forward_mode else effective_full_rows
    date_min, date_max = _date_min_max_for_manifest(manifest_dates)
    prep_lineage = collect_prep_lineage(
        bucket,
        gcs_prefix=gcs_prefix,
        batch_count=req.batch_count,
        feature_names=feature_names,
        rows=manifest_rows,
        dates=manifest_dates,
    )
    if not walk_forward_mode and immutable_oof_mode:
        prep_freshness = immutable_prep_freshness
    elif not walk_forward_mode and req.dataset_snapshot:
        prep_freshness = validate_monthly_dataset_snapshot_for_registration(
            req.dataset_snapshot,
            prep_lineage=prep_lineage,
            rows=manifest_rows,
            dates=manifest_dates,
            label_known_dates=manifest_lkds,
            run_date=req.run_date,
        )
    elif not walk_forward_mode and gcs_prefix != "universal":
        raise RuntimeError("immutable OOF snapshot contract missing for versioned full-fit registration")
    elif not walk_forward_mode and not req.disable_stale_prep_guard:
        prep_freshness = validate_prep_lineage_for_registration(
            prep_lineage,
            as_of_date=req.as_of_date or req.run_date,
            max_stale_days=req.max_prep_stale_days,
            label_horizon_days=req.label_horizon_days,
        )
    else:
        prep_freshness = {"status": "skipped", "reason": "walk_forward_or_explicit_native_research"}

    if deployment_fit is not None:
        # A5: release validation split arrays & dead 1D lineage arrays before loading/refitting full X.
        X_train = X_test = None
        y_train = y_test = dates_train = dates_test = None
        symbols_test = markets_test = label_known_dates_test = target_returns_test = None
        dates_arr = label_known_dates_arr = None
        gc.collect()
        if X is None:
            # A7(i): stream full admitted X from disk cache after split matrices are freed.
            X = _stream_full_features(
                bucket,
                batch_keys,
                scope_mask=scope_mask,
                scope_all_true=scope_all_true,
                keep_idx=keep_idx,
                total_rows=total_rows,
                n_selected_features=n_selected_features,
                x_dtype=resolved_x_dtype,
                expected_generations=batch_generations,
            )
            gcs_io["stream_passes"] += 1

    need_streamed_f64_medians = (
        full_fit
        and stream_two_pass
        and resolved_x_dtype != (raw_x_dtype or np.dtype(np.float64))
    )
    feature_medians: dict[str, float] = {}
    if not need_streamed_f64_medians:
        try:
            if full_fit:
                median_source = X[trainable_mask_full] if trainable_mask_full is not None else X
            else:
                median_source = X_train
            medians_arr = _columnwise_nanmedian(median_source)
            feature_medians = {
                feature_names[i]: float(medians_arr[i]) if not np.isnan(medians_arr[i]) else 0.0
                for i in range(len(feature_names))
            }
        except Exception as med_err:
            print(f"[TrainUniversal] feature_medians compute failed: {med_err}")
            feature_medians = {}
    prep_missingness_by_feature = {
        feature_names[i]: round(float(prep_missingness_rates[i]), 6)
        for i in range(min(len(feature_names), len(prep_missingness_rates)))
    }

    if deployment_fit is not None:
        from sklearn.base import clone
        # Card #981: explicitly exclude score_only rows from full-fit refit via the boolean flag.
        X_full_fit = X[trainable_mask_full] if trainable_mask_full is not None else X
        y_full_fit = y[trainable_mask_full] if trainable_mask_full is not None else y
        for model_name, validation_model in list(trained_models.items()):
            print(f"[TrainUniversal] full-history refit {model_name} rows={len(X_full_fit)}", flush=True)
            deployment_model = clone(validation_model)
            deployment_model.fit(X_full_fit, y_full_fit)
            trained_models[model_name] = deployment_model
        deployment_fit["performed"] = True
        X_full_fit = y_full_fit = None
        X = None
        gc.collect()
    if need_streamed_f64_medians:
        # Compute bit-exact float64 feature_medians AFTER releasing float32 X so peak RAM stays flat.
        try:
            medians_arr, med_passes = _stream_float64_columnwise_nanmedian(
                bucket,
                batch_keys,
                scope_mask=scope_mask,
                scope_all_true=scope_all_true,
                keep_idx=keep_idx,
                total_rows=total_rows,
                n_selected_features=n_selected_features,
                expected_generations=batch_generations,
            )
            gcs_io["stream_passes"] += med_passes
            feature_medians = {
                feature_names[i]: float(medians_arr[i]) if not np.isnan(medians_arr[i]) else 0.0
                for i in range(len(feature_names))
            }
        except Exception as med_err:
            if isinstance(med_err, RuntimeError) and "prep_batch_generation_changed" in str(med_err):
                raise
            print(f"[TrainUniversal] feature_medians compute failed: {med_err}")
            feature_medians = {}
    gcs_io["cache"] = diff_gcs_batch_cache_stats(cache_before, get_gcs_batch_cache_stats())
    print(
        f"[TrainUniversal] Prep I/O summary: stream_passes={gcs_io['stream_passes']} "
        f"gcs_downloads={gcs_io['cache'].get('gcs_downloads', 0)}"
    )
    fitted_rows = effective_full_rows if deployment_fit else validation_train_rows
    manifest = build_training_run_manifest(
        run_id=training_run_id,
        model_names=list(trained_models.keys()),
        feature_names=feature_names,
        dataset={
            "source": f"{gcs_prefix}/prep",
            "rows": int(manifest_rows),
            "train_rows": int(fitted_rows),
            "validation_train_rows": int(validation_train_rows),
            "deployment_fit": deployment_fit,
            "test_rows": int(validation_test_rows),
            "date_min": date_min,
            "date_max": date_max,
            "walk_forward": bool(walk_forward_mode),
            "validation_split": validation_split_metadata,
            "prep_lineage": prep_lineage,
            "prep_freshness": prep_freshness,
            "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
            "batch_local_target_rank_used_for_training": False,
        },
        params=req_params,
        code_version=(
            os.environ.get("STOCKVISION_SOURCE_SHA")
            or os.environ.get("GIT_SHA")
            or os.environ.get("SOURCE_VERSION")
            or "unknown"
        ),
    )
    bucket.blob(manifest_path).upload_from_string(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True),
        content_type="application/json",
    )

    extra_meta = attach_prep_lineage_aliases({
        "training_run_id": training_run_id,
        "training_manifest_path": manifest_path,
        "deployment_fit": deployment_fit,
        "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
        "rank_ic_semantic_version": RANK_IC_SEMANTIC_VERSION,
        "feature_semantic_version": feature_semantic,
        "feature_imputation_semantic": FEATURE_IMPUTATION_SEMANTIC_VERSION,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "batch_local_target_rank_used_for_training": False,
        "validation_split": validation_split_metadata,
        "model_cpcv_enabled": bool(req.enable_model_cpcv),
        "prep_freshness": prep_freshness,
    }, prep_lineage)
    if walk_forward_mode:
        extra_meta.update({
            "window_id": req.window_id,
            "train_range": [req.train_start, req.train_end],
            "test_range": [req.test_start, req.test_end],
        })

    challenger_registrations: dict[str, dict] = {}
    artifact_registrations: dict[str, dict] = {}
    artifact_save_failures: list[str] = []
    # A released market-conditioner challenger (app.market_conditioner_release) is its own model:
    # registry name, metadata model_name, artifact folder and attestation all carry the alias.
    release_alias = (market_conditioner or {}).get("alias") if market_conditioner and not walk_forward_mode else None
    for model_name, model_obj in trained_models.items():
        registration_name = (release_alias or (variant_challenger or {}).get("alias")
                             or (research_arm or {}).get("alias") or model_name)
        try:
            model_selection_evidence = {
                "feature_pool_path": req.feature_pool_path or "universal/feature_pool.json",
                "feature_pool_policy": feature_pool_model_policies.get(model_name),
                "selection_evidence": feature_pool_selection_evidence,
                "schema_parity": {
                    "training_feature_count": len(feature_names),
                    "feature_median_count": len(feature_medians or {}),
                },
                "missingness_mask": {
                    "enabled": bool(prep_missingness_by_feature),
                    "zero_fill_after_median_alignment": True,
                    "prep_missingness_by_feature": prep_missingness_by_feature,
                    "source": "universal/prep/*.npz:missingness_rates",
                },
                "validation_split": validation_split_metadata,
                "model_cpcv": model_cpcv_evidence_by_model.get(model_name),
            }
            model_extra_meta = dict(extra_meta)
            feature_policy_meta = build_model_feature_policy_metadata(
                model_name,
                feature_names,
                selection_evidence=model_selection_evidence,
                feature_release_mode=req.feature_release_mode,
                variant_alias=(variant_challenger or {}).get("alias"),
            )
            if req.feature_release_mode == "timesfm_l175_l2_feature_release":
                feature_policy = dict(feature_policy_meta.get("feature_policy") or {})
                feature_policy.update({
                    "feature_policy_type": "formal137_timesfm_l175_feature_release",
                    "feature_source": "prep.full_formal137_plus_timesfm_l175",
                    "selection_required": False,
                    "note": "TimesFM L2 feature release retrains downstream artifacts on full formal137 + timesfm_l175 sidecar columns.",
                })
                feature_policy_meta["feature_policy"] = feature_policy
                model_selection_evidence["feature_release_mode"] = req.feature_release_mode
            training_config_attestation = build_model_training_config_attestation(
                registration_name,
                req.model_dump(),
                {
                    "estimator_params": (
                        model_obj.get_params(deep=False)
                        if hasattr(model_obj, "get_params")
                        else {"estimator_type": type(model_obj).__name__}
                    ),
                    "feature_names": feature_names,
                    "feature_count": len(feature_names),
                    "feature_release_mode": req.feature_release_mode,
                    **({"data_transform": variant_challenger["data_transform"]} if variant_challenger else {}),
                    "validation_split": validation_split_metadata,
                    "target_semantic_version": SEQUENCE_RETURN_SEMANTIC_VERSION,
                    "score_semantic": "same-market-same-date-average-tie-percentile-rank-v2",
                },
            )
            if training_config_attestation is not None:
                feature_policy_meta["model_training_config_attestation"] = training_config_attestation
            model_extra_meta.update(feature_policy_meta)
            if release_alias:
                from .market_conditioner_release import artifact_conditioner_metadata
                model_extra_meta["market_conditioner"] = artifact_conditioner_metadata(market_conditioner)
            if variant_challenger is not None:
                from .variant_challengers import artifact_variant_metadata
                model_extra_meta["variant_challenger"] = artifact_variant_metadata(variant_challenger)
            if req.output_model_version:
                saved_artifact = _save_universal_versioned_model(
                    bucket=bucket,
                    model_name=registration_name,
                    model=model_obj,
                    feature_names=feature_names,
                    sample_count=fitted_rows,
                    version=req.output_model_version,
                    feature_medians=feature_medians,
                    extra_metadata=model_extra_meta or None,
                    artifact_root=(
                        f"{output_prefix}/models" if research_arm is not None
                        else f"{gcs_prefix}/frozen_models"
                        if walk_forward_mode
                        else "universal"
                    ),
                )
                model_path = saved_artifact["artifact_path"]
                artifact_registrations[registration_name] = {
                    "status": "shadow_source" if walk_forward_mode else "registered",
                    "promotion_eligible": not walk_forward_mode,
                    "version": req.output_model_version,
                    "gcs_path": model_path,
                    "metadata_path": saved_artifact["metadata_path"],
                    "checksum": saved_artifact["checksum"],
                    "training_run_id": training_run_id,
                    "training_manifest_path": manifest_path,
                    "feature_policy_version": model_extra_meta.get("feature_policy_schema_version"),
                    "feature_policy": model_extra_meta.get("feature_policy"),
                    "model_cpcv": model_cpcv_evidence_by_model.get(model_name),
                    "oos_ic": (ic_tracking.get(model_name) or {}).get("oos_ic"),
                    "metadata": saved_artifact["metadata"],
                }
                if not walk_forward_mode and req.register_challengers:
                    registration = _register_challenger_safe(
                        model_name,
                        req.output_model_version,
                        model_cpcv=model_cpcv_evidence_by_model.get(model_name),
                        feature_policy_version=str(model_extra_meta.get("feature_policy_schema_version") or ""),
                        feature_policy=model_extra_meta.get("feature_policy") if isinstance(model_extra_meta.get("feature_policy"), dict) else None,
                    )
                    if registration.get("status") != "disabled":
                        registration["training_run_id"] = training_run_id
                        registration["training_manifest_path"] = manifest_path
                        challenger_registrations[model_name] = registration
                print(
                    f"[TrainUniversal] Saved {model_name} "
                    f"{'shadow source' if walk_forward_mode else 'candidate'} artifact "
                    f"to {model_path} (version={req.output_model_version})"
                )
                continue

            save_model(
                0,
                model_name,
                model_obj,
                feature_names,
                fitted_rows,
                feature_medians=feature_medians,
                gcs_prefix=req.gcs_prefix,
                extra_metadata=model_extra_meta or None,
                skip_weekly_backup=req.skip_weekly_backup,
            )
            print(f"[TrainUniversal] Saved {model_name} to GCS (prefix={req.gcs_prefix or 'universal'})")
        except Exception as exc:
            results.setdefault(model_name, {})["saved"] = False
            artifact_save_failures.append(model_name)
            print(f"[TrainUniversal] Failed to save {model_name}: {exc}")

    if artifact_save_failures:
        # An OOF score or weights object alone is not a usable model artifact.
        # Do not publish a success callback when its metadata/contract failed.
        raise RuntimeError("universal_model_artifact_save_failed:" + ",".join(sorted(artifact_save_failures)))

    elapsed = round(time.time() - t0, 1)
    print(f"[TrainUniversal] Done in {elapsed}s -> {len(results)} models")
    trained_at_iso = now_utc_iso()

    if getattr(req, "followup_webhook_url", None):
        try:
            import httpx as _httpx

            _followup_payload = {
                "trained_at": trained_at_iso,
                "gcs_prefix": req.gcs_prefix or "universal",
                "window_id": req.window_id,
                "total_samples": manifest_rows,
                "train_samples": fitted_rows,
                "feature_count": len(feature_names),
                "elapsed_s": elapsed,
                "circuit_breaker": circuit_breaker_triggered,
                "ic_summary": {k: _ic_summary_value(v) for k, v in (ic_tracking or {}).items() if isinstance(v, dict)},
                "candidate_version": req.output_model_version,
                "training_run_id": training_run_id,
                "training_manifest_path": manifest_path,
                "challenger_registrations": challenger_registrations,
            }
            _headers = {"Content-Type": "application/json"}
            _token = _controller_callback_token()
            if _token:
                _headers["X-Service-Token"] = _token
            _resp = _httpx.post(
                req.followup_webhook_url,
                json=_followup_payload,
                headers=_headers,
                timeout=_httpx.Timeout(120.0, connect=15.0),
                follow_redirects=True,
            )
            if _resp.status_code < 200 or _resp.status_code >= 300:
                raise RuntimeError(f"followup webhook returned HTTP {_resp.status_code}")
            print(f"[TrainUniversal] followup webhook -> HTTP {_resp.status_code}")
        except Exception as webhook_err:
            safe_error = sanitize_callback_error(webhook_err, locals().get("_token"))
            print(f"[TrainUniversal] followup webhook failed (safety-net cron will catch): {safe_error}")

    return {
        "type": "universal",
        "total_samples": manifest_rows,
        "train_samples": fitted_rows,
        "test_samples": validation_test_rows,
        "feature_count": len(feature_names),
        "embargo_days": 10,
        "elapsed_s": elapsed,
        "results": results,
        "ic_tracking": ic_tracking,
        "circuit_breaker": circuit_breaker_triggered,
        "candidate_version": req.output_model_version,
        "artifact_registrations": artifact_registrations,
        "challenger_registrations": challenger_registrations,
        "oos_artifact": oos_artifact,
        "gcs_io": gcs_io,
        "trained_at": trained_at_iso,
        "training_run_id": training_run_id,
        "training_manifest_path": manifest_path,
        "target_rank_scope": GLOBAL_CROSS_SECTIONAL_RANK_VERSION,
        "batch_local_target_rank_used_for_training": False,
        **({"market_conditioner": market_conditioner["receipt"]} if market_conditioner is not None else {}),
        **({"variant_challenger": variant_challenger["receipt"]} if variant_challenger is not None else {}),
    }


def _shap_audit_backend(model_name: str) -> str:
    if str(model_name).strip().lower() == "xgboost":
        return "xgboost_native_pred_contribs"
    return "shap_tree_explainer"


def _compute_tree_feature_contributions(
    model_name: str,
    model,
    X_values: np.ndarray,
    *,
    shap_module,
) -> np.ndarray:
    normalized_name = str(model_name).strip().lower()
    if normalized_name == "xgboost":
        import xgboost as xgb

        booster = model.get_booster() if hasattr(model, "get_booster") else model
        feature_names = getattr(booster, "feature_names", None)
        dmatrix_feature_names = (
            feature_names
            if feature_names and len(feature_names) == X_values.shape[1]
            else None
        )
        dmatrix = xgb.DMatrix(
            X_values,
            feature_names=dmatrix_feature_names,
        )
        contributions = np.asarray(
            booster.predict(dmatrix, pred_contribs=True),
            dtype=np.float64,
        )
        if contributions.ndim == 2:
            return np.abs(contributions[:, :-1])
        if contributions.ndim == 3:
            return np.abs(contributions[..., :-1]).mean(axis=1)
        raise RuntimeError(
            f"xgboost_pred_contribs_shape_invalid:{contributions.shape}"
        )

    explainer = shap_module.TreeExplainer(model)
    shap_values = explainer.shap_values(X_values)
    if isinstance(shap_values, list):
        values = np.abs(shap_values[0])
    elif isinstance(shap_values, np.ndarray) and shap_values.ndim == 3:
        values = np.abs(shap_values[:, :, 0])
    else:
        values = np.abs(shap_values)
    return np.asarray(values, dtype=np.float64)


def run_shap_audit(shap_samples: int = 5000) -> dict:
    import json

    import shap

    shap_version = str(getattr(shap, "__version__", "") or "").strip()
    if shap_version != SHAP_AUDIT_REQUIRED_VERSION:
        return {
            "error": "shap_runtime_version_mismatch",
            "expected_shap_version": SHAP_AUDIT_REQUIRED_VERSION,
            "actual_shap_version": shap_version or None,
        }

    t0 = time.time()
    bucket = _get_bucket()
    if bucket is None:
        return {"error": "GCS_BUCKET_NAME not configured or bucket unavailable"}

    prep_blobs = sorted(
        [b for b in bucket.list_blobs(prefix="universal/prep/") if b.name.endswith(".npz")],
        key=lambda b: b.name,
    )
    if not prep_blobs:
        return {"error": "No prep data in GCS. Run retrain first."}

    all_X, all_y, all_dates = [], [], []
    for key, raw in download_existing_blobs(bucket, [b.name for b in prep_blobs], max_workers=4):
        if raw is None:
            continue
        buf = io.BytesIO(raw)
        data = np.load(buf, allow_pickle=True)
        all_X.append(data["X"])
        all_y.append(data["y"])
        all_dates.append(data["dates"])
    X = np.vstack(all_X)
    dates = np.concatenate(all_dates)

    fn_blob = bucket.blob("universal/prep/feature_names.json")
    feature_names = json.loads(fn_blob.download_as_text())
    n_features = len(feature_names)
    print(f"[SHAP] Loaded {len(X)} samples, {n_features} features")

    sorted_dates = np.sort(np.unique(dates))
    cutoff_idx = int(len(sorted_dates) * 0.8)
    cutoff_date = sorted_dates[cutoff_idx]
    test_mask = dates > cutoff_date
    X_test = X[test_mask]
    print(f"[SHAP] Test set: {len(X_test)} samples (cutoff={cutoff_date})")

    if len(X_test) > shap_samples:
        rng = np.random.RandomState(42)
        idx = rng.choice(len(X_test), shap_samples, replace=False)
        idx.sort()
        X_shap = X_test[idx]
    else:
        X_shap = X_test
    print(f"[SHAP] Using {len(X_shap)} samples for SHAP computation")

    model_importance: dict[str, np.ndarray] = {}
    model_backends: dict[str, str] = {}
    for name in SHAP_AUDIT_TREE_MODELS:
        model_backends[name] = _shap_audit_backend(name)
        try:
            blob = bucket.blob(f"universal/{name}.joblib")
            buf = io.BytesIO()
            blob.download_to_file(buf)
            buf.seek(0)
            model = joblib_load(buf)

            name_to_idx = {n: i for i, n in enumerate(feature_names)}
            model_keep_idx = list(range(n_features))
            try:
                meta_blob = bucket.blob(f"universal/metadata_{name}.json")
                if meta_blob.exists():
                    model_meta = json.loads(meta_blob.download_as_text())
                    model_fnames = model_meta.get("feature_names", [])
                    if model_fnames and model_fnames != feature_names:
                        model_keep_idx = [name_to_idx[n] for n in model_fnames if n in name_to_idx]
                        print(f"[SHAP] {name} feature align: {len(model_keep_idx)}/{n_features} features")
            except Exception as meta_err:
                print(f"[SHAP] {name} meta load failed (using all features): {meta_err}")

            X_shap_model = X_shap[:, model_keep_idx] if len(model_keep_idx) < n_features else X_shap
            print(f"[SHAP] Computing TreeExplainer for {name} ({X_shap_model.shape[1]} features)...")
            t1 = time.time()
            sv = _compute_tree_feature_contributions(
                name,
                model,
                X_shap_model,
                shap_module=shap,
            )
            local_importance = sv.mean(axis=0)
            if local_importance.ndim > 1:
                local_importance = local_importance.ravel()
            local_importance = local_importance.astype(np.float64)

            full_importance = np.zeros(n_features, dtype=np.float64)
            for local_i, global_i in enumerate(model_keep_idx):
                if local_i < len(local_importance):
                    full_importance[global_i] = local_importance[local_i]
            total = full_importance.sum()
            if total > 0:
                full_importance = full_importance / total
            model_importance[name] = full_importance
            top_idx = int(full_importance.argmax())
            print(
                f"[SHAP] {name} done in {time.time() - t1:.1f}s, "
                f"top feature: {feature_names[top_idx]} ({full_importance[top_idx]:.4f})"
            )
        except Exception as exc:
            print(f"[SHAP] {name} failed: {exc}")
            model_importance[name] = np.zeros(n_features)

    valid_models = [v.ravel() for v in model_importance.values() if v.sum() > 0]
    if not valid_models:
        return {"error": "All models failed SHAP computation"}

    avg_importance = np.mean(np.stack(valid_models), axis=0)
    total = avg_importance.sum()
    if total > 0:
        avg_importance = avg_importance / total

    ranked = sorted(
        [
            (
                feature_names[i],
                float(avg_importance[i]),
                {k: float(model_importance[k][i]) for k in model_importance},
            )
            for i in range(n_features)
        ],
        key=lambda x: x[1],
        reverse=True,
    )

    features_result = []
    for rank, (fname, avg_imp, per_model) in enumerate(ranked, 1):
        below_1pct_all = all(v < 0.01 for v in per_model.values() if v > 0)
        features_result.append(
            {
                "rank": rank,
                "feature": fname,
                "avg_importance": round(avg_imp, 6),
                "per_model": {k: round(v, 6) for k, v in per_model.items()},
                "below_1pct_all_models": below_1pct_all,
            }
        )

    n_below = sum(1 for f in features_result if f["below_1pct_all_models"])
    elapsed = round(time.time() - t0, 1)
    result = {
        "total_features": n_features,
        "shap_samples": len(X_shap),
        "models_computed": list(model_importance.keys()),
        "models_success": [k for k, v in model_importance.items() if v.sum() > 0],
        "model_backends": model_backends,
        "models_excluded": SHAP_AUDIT_EXCLUDED_MODELS,
        "runtime_versions": {
            "shap": shap_version,
            "xgboost": package_version("xgboost"),
        },
        "below_1pct_count": n_below,
        "keep_count": n_features - n_below,
        "elapsed_s": elapsed,
        "features": features_result,
    }

    try:
        result_json = json.dumps(result, ensure_ascii=False, indent=2)
        bucket.blob("universal/shap_audit.json").upload_from_string(
            result_json, content_type="application/json"
        )
        print("[SHAP] Saved to GCS universal/shap_audit.json")
    except Exception as save_err:
        print(f"[SHAP] Failed to save to GCS: {save_err}")

    print(f"\n[SHAP] === RESULTS ({elapsed}s) ===")
    print(f"[SHAP] Models: {result['models_success']}")
    print(
        f"[SHAP] Features: {n_features} total, {n_below} below 1% (all models agree), "
        f"{n_features - n_below} keep"
    )
    print("\n[SHAP] Top 20:")
    for feature in features_result[:20]:
        print(
            f"  #{feature['rank']:3d} {feature['feature']:30s} "
            f"avg={feature['avg_importance']:.4f}"
        )
    print("\n[SHAP] Bottom 20 (candidates to cut):")
    for feature in features_result[-20:]:
        flag = " *** CUT" if feature["below_1pct_all_models"] else ""
        print(
            f"  #{feature['rank']:3d} {feature['feature']:30s} "
            f"avg={feature['avg_importance']:.4f}{flag}"
        )

    return result


__all__ = [
    "UniversalPrepRequest",
    "UniversalTrainRequest",
    "build_non_tree_model_cpcv_gap_evidence",
    "model_cpcv_family_adapter_enabled",
    "prep_universal_batch",
    "train_universal_from_gcs",
    "run_shap_audit",
]
