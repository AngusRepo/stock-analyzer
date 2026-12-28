"""Exact fitted-artifact contract for frozen OOF forward inference."""

from __future__ import annotations

from typing import Any


TREE_MODELS = ("LightGBM", "XGBoost", "ExtraTrees")
CORE_MODELS = (*TREE_MODELS, "TabM", "GNN")


def sha256_contract_valid(value: object) -> bool:
    raw = str(value or "").strip().lower()
    if raw.startswith("sha256:"):
        raw = raw[7:]
    return len(raw) == 64 and all(char in "0123456789abcdef" for char in raw)


def assess_fold_forward_sources(
    window: dict[str, Any],
    *,
    cohort_id: str,
    bucket: Any | None = None,
    manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Fail closed unless the fold owns all exact core inference artifacts."""

    reasons: list[str] = []
    window_id = int(window.get("window_id") or 0)
    from .oof_forward_source_identity import verified_forward_source_version
    try:
        if window.get('source_cohort_id') and (bucket is None or not manifest):
            raise ValueError('oof_forward_reused_manifest_required')
        expected_version = verified_forward_source_version(bucket, manifest or {'cohort_id':cohort_id}, window)
    except Exception as exc:
        return {'schema_version':'active8-oof-forward-source-contract-v1', 'ready':False,
                'reasons':['reused_forward_source_invalid:' + str(exc)], 'window_id':window_id}

    metrics = window.get("model_metrics") if isinstance(window.get("model_metrics"), dict) else {}
    # A declared roster without a core model (R33 drops XGBoost, or R33_FAMILY_DISABLED drops a family)
    # owns no artifact for it. Prefer requested_models when present (Modal sets it on every fold).
    coverage = window.get("model_coverage") if isinstance(window.get("model_coverage"), dict) else {}
    roster = set(coverage.get("requested_models") or coverage.get("active8_models") or CORE_MODELS)
    core_models = [name for name in CORE_MODELS if name in roster]
    tree_models = [name for name in TREE_MODELS if name in roster]

    def require_object(path: object, reason: str) -> None:
        normalized = str(path or "").strip()
        if not normalized:
            reasons.append(reason)
            return
        if bucket is None:
            return
        try:
            if not bucket.blob(normalized).exists():
                reasons.append(f"{reason}:object_missing")
        except Exception as exc:  # noqa: BLE001 - storage preflight must fail closed.
            reasons.append(f"{reason}:storage_error:{type(exc).__name__}")

    for model_name in core_models:
        metric = metrics.get(model_name) if isinstance(metrics.get(model_name), dict) else {}
        if metric.get("status") != "ready":
            reasons.append(f"core_oof_metric_not_ready:{model_name}")
        require_object(metric.get("oof_artifact"), f"core_oof_artifact_missing:{model_name}")
        if not sha256_contract_valid(metric.get("artifact_checksum")):
            reasons.append(f"core_oof_checksum_invalid:{model_name}")

    tree_result = window.get("tree_result") if isinstance(window.get("tree_result"), dict) else {}
    registrations = (
        tree_result.get("artifact_registrations")
        if isinstance(tree_result.get("artifact_registrations"), dict)
        else {}
    )
    for model_name in tree_models:
        artifact = registrations.get(model_name) if isinstance(registrations.get(model_name), dict) else {}
        if artifact.get("status") != "shadow_source" or artifact.get("promotion_eligible") is not False:
            reasons.append(f"exact_tree_source_state_invalid:{model_name}")
        if str(artifact.get("version") or "") != expected_version:
            reasons.append(f"exact_tree_source_version_mismatch:{model_name}")
        if not sha256_contract_valid(artifact.get("checksum")):
            reasons.append(f"exact_tree_source_checksum_invalid:{model_name}")
        require_object(artifact.get("gcs_path"), f"exact_tree_source_artifact_missing:{model_name}")
        require_object(artifact.get("metadata_path"), f"exact_tree_source_metadata_missing:{model_name}")

    for model_name in ("TabM", "GNN"):
        if model_name not in roster:
            continue
        result = window.get(f"{model_name}_result")
        result = result if isinstance(result, dict) else {}
        if result.get("status") != "ok":
            reasons.append(f"exact_core_source_state_invalid:{model_name}")
        if str(result.get("version") or "") != expected_version:
            reasons.append(f"exact_core_source_version_mismatch:{model_name}")
        if not sha256_contract_valid(result.get("checksum")):
            reasons.append(f"exact_core_source_checksum_invalid:{model_name}")
        require_object(result.get("artifact_path"), f"exact_core_source_artifact_missing:{model_name}")
        require_object(result.get("metadata_path"), f"exact_core_source_metadata_missing:{model_name}")

    return {
        "schema_version": "active8-oof-forward-source-contract-v1",
        "ready": not reasons,
        "reasons": reasons,
        "window_id": window_id,
        "expected_version": expected_version,
    }


def assess_orchestrator_roster_policy(
    *,
    profile_schema: str,
    models: list[str] | tuple[str, ...],
    active8_models: list[str] | tuple[str, ...],
) -> dict[str, Any]:
    """Resolve Modal walk_forward_orchestrator promotion-evidence roster & cohort readiness gate.

    For R33_PROFILE, any valid non-empty R33 training subset (e.g. R33_FAMILY_DISABLED) is accepted
    and promotion evidence is computed over the requested active families only. Non-R33 profiles
    require an exact match with active8_models.
    """
    from app.alpha_model_roster import is_r33_training_model_set
    from app.formal_feature_contract import R33_PROFILE

    r33_training_subset = (
        profile_schema == R33_PROFILE
        and is_r33_training_model_set(models)
        and set(models) <= set(active8_models)
    )
    return {
        "r33_training_subset": r33_training_subset,
        "evidence_models": list(models) if r33_training_subset else list(active8_models),
        "roster_ready": r33_training_subset or list(models) == list(active8_models),
    }
