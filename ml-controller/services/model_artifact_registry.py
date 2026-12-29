from __future__ import annotations
from .formal_feature_contract import PROFILES131, FEATURE131_SEMANTIC, metadata_feature_valid

import hashlib
import json
import math
import os
import re
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Callable, Literal
from services.ensemble_qualification import assess_ensemble_qualifications

from services.alpha_model_roster import model_order, is_complete_roster, serving_roster_order
from services.active8_release_training_contract import (
    ACTIVE8_MODEL_NAMES,
    validate_model_training_config_attestation,
)
from services.d1_domain_client import D1DataDomain, DomainD1Client, client_for_domain
from services.evidence_contracts import LABEL_SCHEMA_VERSION
from services.model_validation_policy import resolve_model_validation_policy
from services.ensemble_qualification import assess_ensemble_qualifications


def _declared_release_roster(models) -> bool:
    """A release contract's own roster: an exact eight-model set, or the R33 roster (any
    validate_r33_roster subset S, ROSTER-MANIFEST) the contract declared and Modal verified
    against the profile. Never compared with the R33_MODELS training constant alone."""
    from services.alpha_model_roster import is_r33_roster
    return isinstance(models, (list, tuple)) and (is_complete_roster(models) or is_r33_roster(models))


def _ensemble_model_order(payload: dict) -> tuple[str, ...]:
    """An R33 object serves its own sealed roster (model_order, any validate_r33_roster subset);
    a legacy ensemble stays an exact eight-model set."""
    from services.r33_ensemble import is_r33
    if is_r33(payload):
        return serving_roster_order(payload["observation_artifacts"], published=payload.get("model_order"))
    return model_order(payload["observation_artifacts"], complete=True)


class _LearningArtifactRegistryD1Client:
    @staticmethod
    def _client() -> DomainD1Client:
        return client_for_domain(D1DataDomain.LEARNING)

    def query(
        self,
        sql: str,
        params: list[Any] | None = None,
        timeout: float = 60.0,
    ) -> list[dict]:
        return self._client().query(sql, params, timeout)

    def execute(
        self,
        sql: str,
        params: list[Any] | None = None,
        timeout: float = 60.0,
    ) -> dict:
        return self._client().execute(sql, params, timeout)

    def atomic_batch_execute(
        self,
        statements: list[tuple[str, list[Any]]],
        timeout: float = 30.0,
    ) -> dict:
        return self._client().atomic_batch_execute(statements, timeout)


d1_client = _LearningArtifactRegistryD1Client()

CandidateType = Literal[
    "opb_arm_prior_refresh",
    "oof_full_fit_release",
    "manual_hotfix",
    "model_family_shadow",
    "research_benchmark",
    "timesfm_l175_l2_feature_release",
    "unknown",
]
ArtifactState = Literal[
    "registered",
    "registration_failed",
    "offline_failed",
    "offline_passed_weak",
    "offline_passed",
    "offline_strong_pass",
    "candidate_selected",
    "shadowing",
    "live_gate_passed",
    "approval_required",
    "approved",
    "production",
    "rejected",
    "archived",
]

PRODUCTION_ARTIFACT_EXTENSIONS: dict[str, str] = {
    "LightGBM": "txt",
    "XGBoost": "joblib",
    "ExtraTrees": "npz",
    "TabM": "pt",
    "GNN": "pt",
    "DLinear": "pt",
    "TimeXer": "pt",
    "PatchTST": "zip",
    "iTransformer": "zip",
    "ALSTM": "pt",
    "ModernNCA": "pt",
    "MASTER": "pt",
    "TimesFM": "json",
}
# N13: a servable market-conditioner challenger the roster selection admitted is a release artifact
# under its alias (universal/<alias lower>/), with its base family's runtime format.
from services.alpha_model_roster import R33_CHALLENGER_BASE as _CHALLENGER_BASE
MARKET_CHALLENGER_ARTIFACT_NAMES = frozenset(_CHALLENGER_BASE)
PRODUCTION_ARTIFACT_EXTENSIONS.update({
    alias: PRODUCTION_ARTIFACT_EXTENSIONS[family] for alias, (family, _arm) in _CHALLENGER_BASE.items()})
# C13 (board#715): validator accepts both legacy (.joblib) and no-pickle (.txt/.npz)
# extensions for tree families while path builders emit the zero-pickle formats.
ALLOWED_ARTIFACT_EXTENSIONS: dict[str, frozenset[str]] = {
    model: frozenset({ext}) for model, ext in PRODUCTION_ARTIFACT_EXTENSIONS.items()
}
ALLOWED_ARTIFACT_EXTENSIONS["LightGBM"] = frozenset({"joblib", "txt"})
ALLOWED_ARTIFACT_EXTENSIONS["ExtraTrees"] = frozenset({"joblib", "npz"})
ALLOWED_ARTIFACT_EXTENSIONS.update({
    alias: ALLOWED_ARTIFACT_EXTENSIONS[family] for alias, (family, _arm) in _CHALLENGER_BASE.items()
})
PRODUCTION_ARTIFACT_MODEL_NAMES = frozenset(PRODUCTION_ARTIFACT_EXTENSIONS)
ACTIVE8_ARTIFACT_MODEL_NAMES = PRODUCTION_ARTIFACT_MODEL_NAMES - {"TimesFM"}
# The legacy zero-weight per-model shadow slots (live shadow / observation selection) are the
# families'; a challenger is served only inside its R33 roster bundle.
ACTIVE8_SHADOW_MODEL_NAMES = ACTIVE8_ARTIFACT_MODEL_NAMES - MARKET_CHALLENGER_ARTIFACT_NAMES
SEQUENCE_ARTIFACT_MODEL_NAMES = frozenset({"DLinear", "TimeXer", "PatchTST", "iTransformer"})
ACTIVE8_FAMILY_FEATURE_CONTRACT_VERSION = "active8-family-feature-contract-v4"
SUPPORTED_ACTIVE8_FAMILY_FEATURE_CONTRACTS = {
    "active8-family-feature-contract-v3", ACTIVE8_FAMILY_FEATURE_CONTRACT_VERSION,
}
ACTIVE8_TARGET_SEMANTIC_VERSION = LABEL_SCHEMA_VERSION
TIMESFM_L175_RELEASE_COHORT = frozenset({"LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"})
PROMOTION_GRADE_SEQUENCE_METHODS = frozenset({
    "purged_cpcv_sequence_rank_ic",
    "purged_walk_forward_retrain_rank_ic",
    "outer_purged_walk_forward_rank_ic",
})


def _positive_int(value: Any) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_safe(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(key): _json_safe(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, tuple):
        return [_json_safe(item) for item in value]
    return value


def _json_dumps(value: Any) -> str:
    return json.dumps(
        _json_safe(value if value is not None else {}),
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
    )


def _json_loads(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return _json_safe(value)
    if not isinstance(value, str) or not value:
        return {}
    try:
        parsed = json.loads(value)
        return _json_safe(parsed) if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def candidate_type_from_retrain(*, explicit: str | None = None) -> CandidateType:
    if explicit in {
        "oof_full_fit_release",
        "manual_hotfix",
        "model_family_shadow",
        "research_benchmark",
        "timesfm_l175_l2_feature_release",
    }:
        return explicit  # type: ignore[return-value]
    return "unknown"

def is_production_artifact_model(model_name: str) -> bool:
    return model_name in PRODUCTION_ARTIFACT_MODEL_NAMES


def model_artifact_path(model_name: str, version: str) -> str:
    folder = model_name.lower().replace("-", "_")
    ext = PRODUCTION_ARTIFACT_EXTENSIONS.get(model_name)
    if ext is None:
        raise ValueError(f"{model_name} is not a managed production artifact model")
    return f"universal/{folder}/{version}.{ext}"


def _legacy_fallback_artifact_path(model_name: str, version: str) -> str:
    """Fallback path when legacy GCS metadata omits artifact_path (pre-C13 tree models used .joblib)."""
    allowed = ALLOWED_ARTIFACT_EXTENSIONS.get(model_name)
    if allowed and "joblib" in allowed:
        folder = model_name.lower().replace("-", "_")
        return f"universal/{folder}/{version}.joblib"
    return model_artifact_path(model_name, version)


def model_metadata_path(model_name: str, version: str) -> str:
    folder = model_name.lower().replace("-", "_")
    return f"universal/{folder}/metadata_{version}.json"


def artifact_extension_blocker(row: dict[str, Any]) -> dict[str, Any] | None:
    model_name = str(row.get("model_name") or "").strip()
    if not model_name or not is_production_artifact_model(model_name):
        return None
    allowed_exts = ALLOWED_ARTIFACT_EXTENSIONS.get(model_name)
    artifact_path = str(row.get("artifact_path") or "").strip()
    if not artifact_path:
        return {
            "code": "artifact_path_missing",
            "label": "Artifact path is missing",
            "next_action": "Register a concrete versioned artifact path before promotion.",
            "severity": "blocker",
        }
    actual_ext = artifact_path.rsplit(".", 1)[-1].lower() if "." in artifact_path else ""
    if allowed_exts and actual_ext not in allowed_exts:
        sorted_exts = sorted(allowed_exts)
        expected_label = "|".join(sorted_exts)
        expected_suffixes = " or ".join(f".{ext}" for ext in sorted_exts)
        return {
            "code": f"artifact_extension_{actual_ext or 'missing'}_expected_{expected_label}",
            "label": "Artifact extension does not match the production runtime",
            "next_action": f"Use a {model_name} artifact ending in {expected_suffixes}, or retrain/register a compatible artifact.",
            "severity": "blocker",
        }
    return None


def evaluate_offline_gate(
    *,
    model_name: str,
    registration: dict[str, Any],
    ic_summary: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Fast artifact-level offline gate from retrain callback evidence.

    This is deliberately a first-pass blessing gate. It does not replace the
    heavier backtest/CPCV/PBO/MC promotion controller; it classifies whether the
    freshly registered artifact is even eligible for candidate selection.
    """
    failed: list[str] = []
    warnings: list[str] = []

    if str(registration.get("status") or "").lower() != "registered":
        failed.append("artifact_registration_failed")

    metrics = _nested_dict(registration.get("metrics"))
    sample_count = _as_float(
        registration.get("last_ic_sample_count")
        or metrics.get("oos_samples")
        or metrics.get("samples")
        or metrics.get("sample_count")
    )
    policy_bundle = resolve_model_validation_policy(
        model_name=model_name,
        family=registration.get("family") or metrics.get("family"),
        regime=registration.get("regime") or metrics.get("regime"),
        stage="lifecycle",
        sample_count=int(sample_count) if sample_count is not None else None,
        search_trials=registration.get("search_trials") or metrics.get("search_trials"),
        baseline_oos_ic=registration.get("baseline_oos_ic") or metrics.get("baseline_oos_ic"),
        champion_oos_ic=registration.get("champion_oos_ic") or metrics.get("champion_oos_ic"),
    )
    oos_policy = policy_bundle["oos_ic"]
    min_oos_ic = _as_float(oos_policy.get("min_oos_ic_mean")) or 0.0
    weak_oos_ic = _as_float(oos_policy.get("weak_oos_ic_mean")) or min_oos_ic
    strong_oos_ic = _as_float(oos_policy.get("strong_oos_ic_mean")) or weak_oos_ic

    model_cpcv = registration.get("model_cpcv")
    if not isinstance(model_cpcv, dict):
        warnings.append("model_cpcv_missing_from_callback")
    else:
        decision = str(model_cpcv.get("decision") or "").upper()
        if decision and decision != "PASS":
            failed.append("model_cpcv_failed")
        if not decision:
            warnings.append("model_cpcv_decision_missing")

    ic_value = _as_float((ic_summary or {}).get(model_name))
    if ic_value is None:
        warnings.append("oos_ic_missing_from_callback")
    elif ic_value <= min_oos_ic:
        failed.append("oos_ic_below_policy_floor")
    elif ic_value < weak_oos_ic:
        warnings.append("oos_ic_weak")

    if failed:
        state: ArtifactState = "offline_failed"
        decision = "FAIL"
        status = "failed"
    elif warnings:
        state = "offline_passed_weak"
        decision = "WEAK_PASS"
        status = "weak_pass"
    elif ic_value is not None and ic_value >= strong_oos_ic:
        state = "offline_strong_pass"
        decision = "STRONG_PASS"
        status = "strong_pass"
    else:
        state = "offline_passed"
        decision = "PASS"
        status = "passed"

    return {
        "state": state,
        "status": status,
        "decision": decision,
        "failed_gates": failed,
        "warnings": warnings,
        "policy": policy_bundle,
        "metrics": {
            "oos_ic": ic_value,
            "validation_policy_version": policy_bundle["policy_version"],
            "validation_policy_source": policy_bundle["source"],
            "min_oos_ic_mean": min_oos_ic,
            "weak_oos_ic_mean": weak_oos_ic,
            "strong_oos_ic_mean": strong_oos_ic,
            "family": policy_bundle["family"],
            "regime": policy_bundle["regime"],
            "model_cpcv_decision": (
                model_cpcv.get("decision")
                if isinstance(model_cpcv, dict)
                else None
            ),
        },
    }


def _nested_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _model_training_evidence(payload_dict: dict[str, Any], model_name: str) -> dict[str, Any]:
    """Extract model-specific evidence from the richer retrain followup stages.

    Older followup payloads kept ``challenger_registrations`` intentionally thin
    while storing CPCV/OOS evidence under ``stages.train.ic_tracking`` and
    sequence metadata under ``stages.train.aux_train``. Registry backfills must
    read those fields or valid artifacts look weaker than they really are.
    """
    stages = _nested_dict(payload_dict.get("stages"))
    train = _nested_dict(stages.get("train"))
    ic_tracking = _nested_dict(train.get("ic_tracking"))
    model_ic = _nested_dict(ic_tracking.get(model_name))

    aux_train = _nested_dict(train.get("aux_train"))
    aux_key = {
        "DLinear": "dlinear",
        "PatchTST": "patchtst",
    }.get(model_name)
    aux = _nested_dict(aux_train.get(aux_key)) if aux_key else {}
    aux_metadata = _nested_dict(aux.get("metadata"))

    evidence: dict[str, Any] = {}
    inner_model_cpcv = (
        model_ic.get("model_cpcv")
        if model_ic.get("model_cpcv") is not None
        else aux_metadata.get("model_cpcv")
    )
    oof_evidence_by_model = _nested_dict(payload_dict.get("oof_promotion_evidence"))
    outer_oof_evidence = _nested_dict(oof_evidence_by_model.get(model_name))
    if outer_oof_evidence:
        evidence["model_cpcv"] = outer_oof_evidence
        evidence["oof_promotion_evidence"] = outer_oof_evidence
        if inner_model_cpcv is not None:
            evidence["full_fit_internal_model_cpcv"] = inner_model_cpcv
    elif inner_model_cpcv is not None:
        evidence["model_cpcv"] = inner_model_cpcv

    if aux_metadata.get("feature_policy") is not None:
        evidence["feature_policy"] = aux_metadata.get("feature_policy")
    if aux_metadata.get("feature_policy_schema_version") is not None:
        evidence["feature_policy_version"] = aux_metadata.get("feature_policy_schema_version")
    if aux_metadata.get("selection_evidence") is not None:
        evidence["selection_evidence"] = aux_metadata.get("selection_evidence")
    if aux_metadata.get("version") is not None:
        evidence["metadata_version"] = aux_metadata.get("version")
    if aux_metadata:
        evidence["metadata"] = aux_metadata
    if model_ic:
        evidence["ic_tracking"] = model_ic
    return evidence


def _normalise_lifecycle_registration(
    *,
    payload_dict: dict[str, Any],
    model_name: str,
    raw_result: Any,
) -> dict[str, Any] | None:
    if not is_production_artifact_model(model_name):
        return None
    if not isinstance(raw_result, dict):
        raw_result = {"status": "unknown", "raw": raw_result}

    metadata = _nested_dict(raw_result.get("metadata"))
    saved = _nested_dict(raw_result.get("saved"))
    metrics = _nested_dict(raw_result.get("metrics"))
    ic_tracking = _nested_dict(raw_result.get("ic_tracking"))
    model_ic = _nested_dict(ic_tracking.get(model_name))


    version = (
        raw_result.get("version")
        or metadata.get("version")


    )
    if not version:
        return None
    version = str(version)

    artifact_path = (
        raw_result.get("artifact_path")
        or raw_result.get("gcs_path")
        or saved.get("weights_path")
        or metadata.get("artifact_path")

    )
    metadata_path = (
        raw_result.get("metadata_path")
        or saved.get("metadata_path")
        or metadata.get("metadata_path")
    )
    checksum = raw_result.get("checksum") or saved.get("checksum") or metadata.get("checksum")
    oos_ic = (
        raw_result.get("oos_ic")
        if raw_result.get("oos_ic") is not None
        else metrics.get("oos_ic")
        if metrics.get("oos_ic") is not None
        else model_ic.get("oos_ic")
    )
    model_cpcv = (
        raw_result.get("model_cpcv")
        or metrics.get("model_cpcv")
        or model_ic.get("model_cpcv")
        or metadata.get("model_cpcv")
    )

    raw_status = str(raw_result.get("status") or "").lower()
    has_artifact = bool(artifact_path or saved or metadata)
    status = "registered" if raw_status in {"ok", "registered", ""} and has_artifact else raw_status or "unknown"


    registration: dict[str, Any] = {
        "status": status,
        "version": version,
        "gcs_path": artifact_path,
        "metadata_path": metadata_path,
        "checksum": checksum,
        "oos_ic": oos_ic,
        "metrics": metrics or model_ic,
        "model_cpcv": model_cpcv,
        "training_run_id": payload_dict.get("run_id") or payload_dict.get("trained_at"),
        "training_manifest_path": (
            raw_result.get("training_manifest_path")
            or metadata.get("training_manifest_path")
            or payload_dict.get("training_manifest_path")
        ),
        "evaluation_baseline_version": (
            raw_result.get("evaluation_baseline_version")

        ),
        "artifact_lifecycle_result": raw_result,
        "artifact_lifecycle_target": model_name,


    }
    if metadata.get("feature_policy_schema_version") is not None:
        registration["feature_policy_version"] = metadata.get("feature_policy_schema_version")
    if metadata.get("feature_policy") is not None:
        registration["feature_policy"] = metadata.get("feature_policy")
    if metadata:
        registration["metadata"] = metadata
    return registration


def _lifecycle_registrations(payload_dict: dict[str, Any]) -> dict[str, dict[str, Any]]:
    stages = _nested_dict(payload_dict.get("stages"))
    lifecycle = _nested_dict(stages.get("artifact_lifecycle"))
    results = _nested_dict(lifecycle.get("results"))
    registrations: dict[str, dict[str, Any]] = {}
    for model_name, raw_result in results.items():
        if str(model_name) == "TimesFM":
            continue
        registration = _normalise_lifecycle_registration(
            payload_dict=payload_dict,
            model_name=str(model_name),
            raw_result=raw_result,
        )
        if registration is not None:
            registrations[str(model_name)] = registration
    return registrations


def _timesfm_l2_feature_release_registrations(payload_dict: dict[str, Any]) -> dict[str, dict[str, Any]]:
    stages = _nested_dict(payload_dict.get("stages"))
    release_stage = _nested_dict(stages.get("timesfm_l2_feature_release"))
    results = _nested_dict(release_stage.get("results"))
    registrations: dict[str, dict[str, Any]] = {}
    raw_result = results.get("TimesFM")
    if not isinstance(raw_result, dict):
        return registrations
    registration = _normalise_lifecycle_registration(
        payload_dict=payload_dict,
        model_name="TimesFM",
        raw_result=raw_result,
    )
    if registration is not None:
        registration["release_stage"] = "timesfm_l2_feature_release"
        registration["candidate_type"] = "timesfm_l175_l2_feature_release"
        registration["direct_alpha_blocked"] = True
        registrations["TimesFM"] = registration
    return registrations


def _train_stage_registrations(payload_dict: dict[str, Any]) -> dict[str, dict[str, Any]]:
    version = payload_dict.get("candidate_version")
    if not version:
        return {}
    version = str(version)
    stages = _nested_dict(payload_dict.get("stages"))
    train = _nested_dict(stages.get("train"))
    ic_tracking = _nested_dict(train.get("ic_tracking"))
    explicit_registrations = _nested_dict(train.get("artifact_registrations"))
    registrations: dict[str, dict[str, Any]] = {
        str(model_name): {
            **dict(raw_registration),
            "status": str(raw_registration.get("status") or "registered"),
            "version": str(raw_registration.get("version") or version),
            "metrics": (
                raw_registration.get("metrics")
                if isinstance(raw_registration.get("metrics"), dict)
                else _nested_dict(ic_tracking.get(str(model_name)))
            ),
            "model_cpcv": (
                raw_registration.get("model_cpcv")
                or _nested_dict(ic_tracking.get(str(model_name))).get("model_cpcv")
            ),
            "training_run_id": (
                raw_registration.get("training_run_id")
                or payload_dict.get("run_id")
                or payload_dict.get("trained_at")
            ),
        }
        for model_name, raw_registration in explicit_registrations.items()
        if is_production_artifact_model(str(model_name)) and isinstance(raw_registration, dict)
    }
    for model_name, raw_metrics in ic_tracking.items():
        model_name = str(model_name)
        if not is_production_artifact_model(model_name) or model_name in registrations:
            continue
        metrics = _nested_dict(raw_metrics)
        model_cpcv = metrics.get("model_cpcv") if isinstance(metrics.get("model_cpcv"), dict) else None
        oos_ic = metrics.get("oos_ic") if metrics.get("oos_ic") is not None else metrics.get("ic")
        model_status = str(metrics.get("status") or metrics.get("training_status") or "").strip().lower()
        model_failed = model_status in {"error", "failed", "fail"}
        registered = not model_failed and bool(metrics or model_cpcv or oos_ic is not None)
        registrations[model_name] = {
            "status": "registered" if registered else "error",
            "version": version,
            "gcs_path": model_artifact_path(model_name, version),
            "metadata_path": model_metadata_path(model_name, version),
            "oos_ic": oos_ic,
            "metrics": metrics,
            "model_cpcv": model_cpcv,
            "training_run_id": payload_dict.get("run_id") or payload_dict.get("trained_at"),
            "training_manifest_path": payload_dict.get("training_manifest_path"),
            "evaluation_baseline_version": None,
            "registration_source": "train_stage_ic_tracking",
        }
    return registrations


def _artifact_record_from_registration(
    *,
    payload_dict: dict[str, Any],
    model_name: str,
    raw_registration: Any,
    candidate_type: CandidateType,
    now: str,
    source: str,
) -> dict[str, Any]:
    if not isinstance(raw_registration, dict):
        raw_registration = {"status": "unknown", "raw": raw_registration}
    if model_name == "TimeXer" and raw_registration.get("checksum"):
        from services.timexer_contract import canonical_checksum
        raw_registration = {**raw_registration, "checksum": canonical_checksum(raw_registration["checksum"])}
    evidence = _model_training_evidence(payload_dict, model_name)
    enriched_registration = {**evidence, **raw_registration}
    child_training_run_id = str(raw_registration.get("training_run_id") or "").strip()
    lifecycle_resume = _nested_dict(payload_dict.get("oof_lifecycle_resume"))
    lifecycle_run_id = str(payload_dict.get("run_id") or "").strip()
    owns_oof_lifecycle = (
        lifecycle_resume.get("schema_version") == "active8-oof-lifecycle-resume-v1"
        and bool(lifecycle_run_id)
    )
    stages = _nested_dict(payload_dict.get("stages"))
    release_contract_stage = _nested_dict(stages.get("release_training_contract"))
    release_completion_stage = _nested_dict(stages.get("release_model_completion"))
    release_contract_checksum = str(release_contract_stage.get("checksum") or "").lower()
    owns_release_lifecycle = (
        owns_oof_lifecycle
        and candidate_type == "oof_full_fit_release"
        and release_contract_stage.get("status") == "verified"
        and len(release_contract_checksum) == 64
        and all(char in "0123456789abcdef" for char in release_contract_checksum)
        and release_completion_stage.get("status") == "complete"
        and release_completion_stage.get("models_completed") == len(release_contract_stage.get("models") or ())
        and release_completion_stage.get("models_required") == len(release_contract_stage.get("models") or ())
        and str(release_completion_stage.get("contract_checksum") or "").lower() == release_contract_checksum
        and _declared_release_roster(release_contract_stage.get("models"))
        and set(_nested_dict(release_completion_stage.get("receipts"))) == set(release_contract_stage.get("models") or [])
    )
    owns_root_lifecycle = owns_release_lifecycle
    deployment_epochs_rejected = False
    if owns_root_lifecycle:
        enriched_registration["oof_lifecycle_resume"] = lifecycle_resume
        enriched_registration["release_training_contract"] = release_contract_stage
        enriched_registration["release_model_completion"] = release_completion_stage
        if child_training_run_id and child_training_run_id != lifecycle_run_id:
            enriched_registration["artifact_training_run_id"] = child_training_run_id
        enriched_registration["training_run_id"] = lifecycle_run_id
        from services.r33_full_fit_epochs import requires_fold_early_stop_epochs
        if requires_fold_early_stop_epochs(model_name):
            dep_map = release_contract_stage.get("deployment_epochs")
            expected_entry = dep_map.get(model_name) if isinstance(dep_map, dict) else None
            meta = _nested_dict(enriched_registration.get("metadata"))
            dep_fit = _nested_dict(meta.get("deployment_fit"))
            fit_rep = _nested_dict(meta.get("fit_report"))
            actual_ep = dep_fit.get("epochs")
            expected_ep = expected_entry.get("epochs") if isinstance(expected_entry, dict) else None
            expected_folds = expected_entry.get("fold_values") if isinstance(expected_entry, dict) else None
            if (
                not isinstance(expected_ep, int)
                or isinstance(expected_ep, bool)
                or not isinstance(actual_ep, int)
                or isinstance(actual_ep, bool)
                or actual_ep != expected_ep
                or fit_rep.get("fold_early_stop_epochs") != expected_folds
            ):
                deployment_epochs_rejected = True
                enriched_registration["status"] = "error"
                enriched_registration["deployment_epochs_mismatch"] = {
                    "expected_epochs": expected_ep,
                    "actual_epochs": actual_ep,
                    "expected_fold_values": expected_folds,
                    "actual_fold_values": fit_rep.get("fold_early_stop_epochs"),
                }
    outer_oof_owner = evidence.get("oof_promotion_evidence")
    if isinstance(outer_oof_owner, dict) and outer_oof_owner:
        enriched_registration["model_cpcv"] = outer_oof_owner
        enriched_registration["oof_promotion_evidence"] = outer_oof_owner
    elif not isinstance(enriched_registration.get("model_cpcv"), dict) and isinstance(evidence.get("model_cpcv"), dict):
        enriched_registration["model_cpcv"] = evidence["model_cpcv"]
    record_version = str(raw_registration.get("version") or payload_dict.get("candidate_version"))
    if not record_version:
        raise ValueError(f"artifact_registration_version_missing:{model_name}")
    artifact_id = str(
        raw_registration.get("artifact_id")
        or f"{model_name}:{record_version}:{candidate_type}"
    )

    ic_summary = payload_dict.get("ic_summary") if isinstance(payload_dict.get("ic_summary"), dict) else {}
    local_ic_summary = dict(ic_summary)
    outer_oof_evidence = _nested_dict(enriched_registration.get("oof_promotion_evidence"))
    if outer_oof_evidence.get("oos_ic_mean") is not None:
        local_ic_summary[model_name] = outer_oof_evidence.get("oos_ic_mean")
    elif model_name not in local_ic_summary and raw_registration.get("oos_ic") is not None:
        local_ic_summary[model_name] = raw_registration.get("oos_ic")

    offline_gate = evaluate_offline_gate(
        model_name=model_name,
        registration=enriched_registration,
        ic_summary=local_ic_summary,
    )
    offline_feature_release_candidate_type = candidate_type == "timesfm_l175_l2_feature_release"
    eligible_pending_approval = (
        offline_feature_release_candidate_type
        and offline_gate["decision"] in {"PASS", "STRONG_PASS"}
    )
    state = "rejected" if deployment_epochs_rejected else offline_gate["state"]
    if deployment_epochs_rejected and "deployment_epochs_mismatch" not in offline_gate["failed_gates"]:
        offline_gate["failed_gates"].append("deployment_epochs_mismatch")
        offline_gate["decision"] = "FAIL"
        offline_gate["status"] = "failed"
        offline_gate["state"] = "rejected"
    promotion_decision = "eligible_pending_approval" if eligible_pending_approval else "not_evaluated"
    snapshot = (
        (payload_dict.get("stages") or {}).get("dataset_snapshot")
        if isinstance(payload_dict.get("stages"), dict)
        else None
    ) or payload_dict.get("dataset_snapshot")
    return {
        "artifact_id": artifact_id,
        "model_name": model_name,
        "version": record_version,
        "candidate_type": candidate_type,
        "state": state,
        "artifact_path": raw_registration.get("gcs_path"),
        "metadata_path": raw_registration.get("metadata_path"),
        "training_run_id": (
            lifecycle_run_id
            if owns_root_lifecycle
            else raw_registration.get("training_run_id")
            or payload_dict.get("training_run_id")
            or payload_dict.get("run_id")
            or payload_dict.get("trained_at")
        ),
        "training_manifest_path": raw_registration.get("training_manifest_path") or payload_dict.get("training_manifest_path"),
        "trained_from_snapshot": _json_dumps(snapshot) if isinstance(snapshot, (dict, list)) else snapshot,
        "evaluation_baseline_version": raw_registration.get("evaluation_baseline_version"),
        "final_compared_to": raw_registration.get("final_compared_to"),
        "feature_policy_version": raw_registration.get("feature_policy_version") or evidence.get("feature_policy_version"),
        "checksum": raw_registration.get("checksum"),
        "source_run_date": payload_dict.get("run_date"),
        "is_monthly": 1 if str((payload_dict.get("oof_lifecycle_resume") or {}).get("cadence") or "") == "monthly" else 0,
        "offline_gate_status": offline_gate["status"],
        "offline_gate_decision": offline_gate["decision"],
        "offline_gate_failed_gates": _json_dumps(offline_gate["failed_gates"]),
        "offline_evidence_json": _json_dumps({
            "schema_version": "artifact-lifecycle-release-bridge-v1" if source == "artifact_lifecycle" else "retrain-followup-registry-v1",
            "source": source,
            "gate": offline_gate,
            "registration": enriched_registration,
            "ic_summary": {model_name: local_ic_summary.get(model_name)},
            "callback_status": payload_dict.get("status"),
            "callback_error": payload_dict.get("error"),





        }),
        "live_gate_status": "not_started",
        "live_evidence_json": "{}",
        "promotion_decision": promotion_decision,
        "approval_state": "required" if eligible_pending_approval else "not_required",
        "created_at": now,
    }


def _is_suppressed_legacy_challenger_registration(raw_registration: Any) -> bool:
    if not isinstance(raw_registration, dict):
        return False
    status = str(raw_registration.get("status") or "").lower()
    reason = str(raw_registration.get("reason") or "")
    return (
        status == "disabled"
        and reason.startswith("legacy_model_pool_challenger_disabled")
    )


def _load_artifact_metadata_from_gcs(metadata_path: str) -> dict[str, Any]:
    bucket_name = str(os.environ.get("GCS_BUCKET_NAME") or "").strip()
    path = str(metadata_path or "").strip()
    if not bucket_name or not path:
        return {}
    try:
        from google.cloud import storage

        blob = storage.Client().bucket(bucket_name).blob(path)
        if not blob.exists():
            return {}
        loaded = json.loads(blob.download_as_text())
        return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def hydrate_retrain_followup_artifact_metadata(payload: Any) -> dict[str, Any]:
    """Repair registry-only lineage from immutable GCS artifact metadata."""

    payload_dict = deepcopy(payload.model_dump() if hasattr(payload, "model_dump") else dict(payload))
    version = str(payload_dict.get("candidate_version") or "").strip()
    if not version:
        return payload_dict
    stages = payload_dict.setdefault("stages", {})
    train = stages.setdefault("train", {}) if isinstance(stages, dict) else {}
    if not isinstance(train, dict):
        return payload_dict
    ic_tracking = _nested_dict(train.get("ic_tracking"))
    registrations = _nested_dict(train.get("artifact_registrations"))
    for model_name in ic_tracking:
        model_name = str(model_name)
        if not is_production_artifact_model(model_name):
            continue
        metadata_path = model_metadata_path(model_name, version)
        metadata = _load_artifact_metadata_from_gcs(metadata_path)
        if not metadata:
            continue
        existing = _nested_dict(registrations.get(model_name))
        registrations[model_name] = {
            **existing,
            "status": existing.get("status") or "registered",
            "version": existing.get("version") or version,
            "gcs_path": (
                existing.get("gcs_path")
                or metadata.get("artifact_path")
                or _legacy_fallback_artifact_path(model_name, version)
            ),
            "metadata_path": existing.get("metadata_path") or metadata.get("metadata_path") or metadata_path,
            "checksum": existing.get("checksum") or metadata.get("checksum") or metadata.get("artifact_checksum"),
            "training_run_id": existing.get("training_run_id") or metadata.get("training_run_id"),
            "training_manifest_path": existing.get("training_manifest_path") or metadata.get("training_manifest_path"),
            "feature_policy_version": existing.get("feature_policy_version") or metadata.get("feature_policy_schema_version"),
            "feature_policy": existing.get("feature_policy") or metadata.get("feature_policy"),
            "model_cpcv": existing.get("model_cpcv") or metadata.get("model_cpcv"),
            "oos_ic": existing.get("oos_ic") if existing.get("oos_ic") is not None else metadata.get("oos_ic"),
            "metadata": metadata,
        }
    train["artifact_registrations"] = registrations

    lifecycle = _nested_dict(stages.get("artifact_lifecycle"))
    lifecycle_results = _nested_dict(lifecycle.get("results"))
    for model_name, raw_result in list(lifecycle_results.items()):
        if not is_production_artifact_model(str(model_name)) or not isinstance(raw_result, dict):
            continue
        version = str(raw_result.get("version") or payload_dict.get("candidate_version") or "").strip()
        if not version:
            continue
        metadata_path = str(raw_result.get("metadata_path") or model_metadata_path(str(model_name), version))
        metadata = _load_artifact_metadata_from_gcs(metadata_path)
        if not metadata:
            continue
        lifecycle_results[str(model_name)] = {
            **raw_result,
            "artifact_path": raw_result.get("artifact_path") or metadata.get("artifact_path"),
            "metadata_path": raw_result.get("metadata_path") or metadata.get("metadata_path") or metadata_path,
            "checksum": raw_result.get("checksum") or metadata.get("checksum") or metadata.get("artifact_checksum"),
            "training_manifest_path": raw_result.get("training_manifest_path") or metadata.get("training_manifest_path"),
            "metadata": metadata,
        }
    lifecycle["results"] = lifecycle_results
    return payload_dict


def build_artifact_records_from_retrain_followup(payload: Any) -> list[dict[str, Any]]:
    payload_dict = payload.model_dump() if hasattr(payload, "model_dump") else dict(payload)
    version = payload_dict.get("candidate_version")
    registrations = payload_dict.get("challenger_registrations") or {}
    train_stage_registrations = _train_stage_registrations(payload_dict)
    lifecycle_registrations = _lifecycle_registrations(payload_dict)
    timesfm_l2_feature_release_registrations = _timesfm_l2_feature_release_registrations(payload_dict)
    # Every Active-8 release artifact is registered. Promotion eligibility is
    # evidence-owned and must never erase failed or diagnostic release outputs.
    if not version or (
        (not isinstance(registrations, dict) or not registrations)
        and not train_stage_registrations
        and not lifecycle_registrations
        and not timesfm_l2_feature_release_registrations
    ):
        return []

    candidate_type = candidate_type_from_retrain(
        explicit=payload_dict.get("candidate_type"),
    )
    now = _now_iso()
    out_by_id: dict[str, dict[str, Any]] = {}

    for model_name, raw_registration in train_stage_registrations.items():
        record = _artifact_record_from_registration(
            payload_dict=payload_dict,
            model_name=model_name,
            raw_registration=raw_registration,
            candidate_type=candidate_type,
            now=now,
            source="train_stage",
        )
        out_by_id[record["artifact_id"]] = record

    for model_name, raw_registration in registrations.items():
        model_name = str(model_name)
        if not is_production_artifact_model(model_name):
            continue
        if _is_suppressed_legacy_challenger_registration(raw_registration):
            continue
        record = _artifact_record_from_registration(
            payload_dict=payload_dict,
            model_name=model_name,
            raw_registration=raw_registration,
            candidate_type=candidate_type,
            now=now,
            source="train",
        )
        out_by_id[record["artifact_id"]] = record

    for model_name, raw_registration in lifecycle_registrations.items():
        record = _artifact_record_from_registration(
            payload_dict=payload_dict,
            model_name=model_name,
            raw_registration=raw_registration,
            candidate_type=candidate_type,
            now=now,
            source="artifact_lifecycle",
        )
        out_by_id[record["artifact_id"]] = record
    for model_name, raw_registration in timesfm_l2_feature_release_registrations.items():
        record = _artifact_record_from_registration(
            payload_dict=payload_dict,
            model_name=model_name,
            raw_registration=raw_registration,
            candidate_type="timesfm_l175_l2_feature_release",
            now=now,
            source="timesfm_l2_feature_release",
        )
        out_by_id[record["artifact_id"]] = record
    return list(out_by_id.values())


def _same_ev_candidate_registration(stored: dict, expected: dict) -> bool:
    """Cadence/call date do not mint a new content-addressed EV candidate.

    Keep the first registry row byte-for-byte; all packet identity columns are
    still checked by immutable upsert. No compatibility rule for ML releases.
    """
    owners = {'l4_alpha_ev': 'l4_alpha_ev_refresh',
              'allocator_ev_fusion': 'allocator_ev_fusion_refresh'}
    owner = expected.get('model_name')
    if owner not in owners or expected.get('candidate_type') != owners[owner]:
        return False
    checksum = str(expected.get('checksum') or '')
    if len(checksum) != 64 or any(c not in '0123456789abcdef' for c in checksum):
        return False
    evidence = []
    for row in (stored, expected):
        try:
            value = json.loads(row.get('offline_evidence_json') or '{}')
        except (TypeError, ValueError):
            return False
        if not isinstance(value, dict) or (
            value.get('identity_schema_version') != 'expected-return-candidate-identity-v3'
            or value.get('expected_return_owner') != owner
            or value.get('artifact_checksum') != checksum
            or value.get('model_version') != expected.get('version')
            or 'active8_oof:' + str(value.get('cohort_id') or '') != expected.get('training_run_id')
            or value.get('cadence') not in {'daily', 'weekly', 'monthly'}
        ):
            return False
        evidence.append({k: v for k, v in value.items() if k != 'cadence'})
    # source_run_date is this registry packet's first registration cutoff,
    # not a new training date on every replay. Never backdate a candidate.
    try:
        from datetime import date
        first_date = date.fromisoformat(str(stored.get('source_run_date') or ''))
        replay_date = date.fromisoformat(str(expected.get('source_run_date') or ''))
    except ValueError:
        return False
    return evidence[0] == evidence[1] and replay_date >= first_date


def upsert_artifact_record(
    record: dict[str, Any],
    *,
    immutable_identity: bool = False,
) -> dict:
    conflict_clause = (
        """
        ON CONFLICT(artifact_id) DO NOTHING
        """
        if immutable_identity
        else """
        ON CONFLICT(artifact_id) DO UPDATE SET
          model_name = excluded.model_name,
          version = excluded.version,
          candidate_type = excluded.candidate_type,
          state = excluded.state,
          artifact_path = excluded.artifact_path,
          metadata_path = excluded.metadata_path,
          training_run_id = excluded.training_run_id,
          training_manifest_path = excluded.training_manifest_path,
          trained_from_snapshot = excluded.trained_from_snapshot,
          evaluation_baseline_version = excluded.evaluation_baseline_version,
          final_compared_to = excluded.final_compared_to,
          feature_policy_version = excluded.feature_policy_version,
          checksum = excluded.checksum,
          source_run_date = excluded.source_run_date,
          is_monthly = excluded.is_monthly,
          offline_gate_status = excluded.offline_gate_status,
          offline_gate_decision = excluded.offline_gate_decision,
          offline_gate_failed_gates = excluded.offline_gate_failed_gates,
          offline_evidence_json = excluded.offline_evidence_json,
          live_gate_status = excluded.live_gate_status,
          live_evidence_json = excluded.live_evidence_json,
          promotion_decision = excluded.promotion_decision,
          approval_state = excluded.approval_state,
          updated_at = CURRENT_TIMESTAMP
        """
    )
    result = d1_client.execute(
        f"""
        INSERT INTO model_artifact_registry (
          artifact_id, model_name, version, candidate_type, state,
          artifact_path, metadata_path, training_run_id, training_manifest_path,
          trained_from_snapshot, evaluation_baseline_version, final_compared_to,
          feature_policy_version, checksum, source_run_date, is_monthly,
          offline_gate_status, offline_gate_decision, offline_gate_failed_gates,
          offline_evidence_json, live_gate_status, live_evidence_json,
          promotion_decision, approval_state, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP), CURRENT_TIMESTAMP)
        {conflict_clause}
        """,
        [
            record["artifact_id"],
            record["model_name"],
            record["version"],
            record["candidate_type"],
            record["state"],
            record.get("artifact_path"),
            record.get("metadata_path"),
            record.get("training_run_id"),
            record.get("training_manifest_path"),
            record.get("trained_from_snapshot"),
            record.get("evaluation_baseline_version"),
            record.get("final_compared_to"),
            record.get("feature_policy_version"),
            record.get("checksum"),
            record.get("source_run_date"),
            int(record.get("is_monthly") or 0),
            record.get("offline_gate_status", "not_evaluated"),
            record.get("offline_gate_decision", "PENDING"),
            record.get("offline_gate_failed_gates", "[]"),
            record.get("offline_evidence_json", "{}"),
            record.get("live_gate_status", "not_started"),
            record.get("live_evidence_json", "{}"),
            record.get("promotion_decision", "not_evaluated"),
            record.get("approval_state", "not_required"),
            record.get("created_at"),
        ],
    )
    if not immutable_identity:
        return result

    # Lifecycle state is intentionally excluded here. A durable candidate is
    # first registered from its immutable packet, then the daily evaluator
    # advances state/live-gate fields in place. Replaying the same packet must
    # verify its identity without rolling those mutable fields back or treating
    # their legitimate advancement as artifact drift.
    immutable_columns = (
        "artifact_id",
        "model_name",
        "version",
        "candidate_type",
        "artifact_path",
        "metadata_path",
        "training_run_id",
        "training_manifest_path",
        "trained_from_snapshot",
        "evaluation_baseline_version",
        "feature_policy_version",
        "checksum",
        "source_run_date",
        "is_monthly",
        "offline_gate_status",
        "offline_gate_decision",
        "offline_gate_failed_gates",
        "offline_evidence_json",
    )
    expected = {
        "artifact_id": record["artifact_id"],
        "model_name": record["model_name"],
        "version": record["version"],
        "candidate_type": record["candidate_type"],
        "artifact_path": record.get("artifact_path"),
        "metadata_path": record.get("metadata_path"),
        "training_run_id": record.get("training_run_id"),
        "training_manifest_path": record.get("training_manifest_path"),
        "trained_from_snapshot": record.get("trained_from_snapshot"),
        "evaluation_baseline_version": record.get("evaluation_baseline_version"),
        "feature_policy_version": record.get("feature_policy_version"),
        "checksum": record.get("checksum"),
        "source_run_date": record.get("source_run_date"),
        "is_monthly": int(record.get("is_monthly") or 0),
        "offline_gate_status": record.get("offline_gate_status", "not_evaluated"),
        "offline_gate_decision": record.get("offline_gate_decision", "PENDING"),
        "offline_gate_failed_gates": record.get("offline_gate_failed_gates", "[]"),
        "offline_evidence_json": record.get("offline_evidence_json", "{}"),
    }
    rows = d1_client.query(
        f"SELECT {', '.join(immutable_columns)} "
        "FROM model_artifact_registry WHERE artifact_id=? LIMIT 2",
        [record["artifact_id"]],
    )
    if len(rows) != 1:
        raise RuntimeError(f"immutable_artifact_persistence_missing:{record['artifact_id']}")
    if _same_ev_candidate_registration(rows[0], expected):
        # INSERT ... DO NOTHING already retained these original values. This
        # only recognizes an equivalent replay; it does not overwrite history.
        for column in ('offline_evidence_json', 'source_run_date'):
            expected[column] = rows[0].get(column)
    mismatches = [
        column for column in immutable_columns
        if rows[0].get(column) != expected[column]
    ]
    if mismatches:
        raise ValueError(
            f"immutable_artifact_identity_conflict:{record['artifact_id']}:"
            f"{','.join(mismatches)}"
        )
    return {**result, "immutable_verified": True}


def upsert_artifact_records(records: list[dict[str, Any]]) -> dict[str, Any]:
    written = 0
    errors: list[str] = []
    for record in records:
        try:
            upsert_artifact_record(record)
            written += 1
        except Exception as exc:  # noqa: BLE001 - caller decides whether registry is fatal.
            errors.append(f"{record.get('artifact_id')}: {exc}")
    return {"attempted": len(records), "written": written, "errors": errors}


def list_artifact_registry(
    *,
    model_name: str | None = None,
    state: str | None = None,
    candidate_type: str | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    where: list[str] = []
    params: list[Any] = []
    if model_name:
        where.append("model_name = ?")
        params.append(model_name)
    if state:
        where.append("state = ?")
        params.append(state)
    if candidate_type:
        where.append("candidate_type = ?")
        params.append(candidate_type)
    sql_where = f"WHERE {' AND '.join(where)}" if where else ""
    rows = d1_client.query(
        f"""
        SELECT *
        FROM model_artifact_registry
        {sql_where}
        ORDER BY updated_at DESC, created_at DESC
        LIMIT ?
        """,
        [*params, max(1, min(int(limit or 100), 500))],
    )
    for row in rows:
        for key in ("offline_gate_failed_gates", "offline_evidence_json", "live_evidence_json"):
            raw = row.get(key)
            if not isinstance(raw, str):
                continue
            try:
                row[key] = _json_safe(json.loads(raw))
            except json.JSONDecodeError:
                row[key] = raw
    return rows


def list_artifacts_by_ids(
    artifact_ids: list[str] | tuple[str, ...],
    *,
    max_ids: int = 9,
) -> list[dict[str, Any]]:
    """Read only the bounded champion artifacts needed for one serving snapshot."""
    normalized = list(dict.fromkeys(
        str(artifact_id or "").strip()
        for artifact_id in artifact_ids
        if str(artifact_id or "").strip()
    ))
    if not normalized:
        return []
    if len(normalized) > max_ids:
        raise ValueError(
            f"artifact_id_query_exceeds_bound:actual={len(normalized)}:max={max_ids}"
        )
    placeholders = ", ".join("?" for _ in normalized)
    rows = d1_client.query(
        f"""
        SELECT *
        FROM model_artifact_registry
        WHERE artifact_id IN ({placeholders})
        ORDER BY updated_at DESC, created_at DESC
        """,
        normalized,
    )
    for row in rows:
        for key in (
            "offline_gate_failed_gates",
            "offline_evidence_json",
            "live_evidence_json",
        ):
            raw = row.get(key)
            if not isinstance(raw, str):
                continue
            try:
                row[key] = _json_safe(json.loads(raw))
            except json.JSONDecodeError:
                row[key] = raw
    return rows


def list_champion_pointers(model_name: str | None = None) -> list[dict[str, Any]]:
    """Read the mandatory Learning-D1 champion pointer table."""
    where = ""
    params: list[Any] = []
    if model_name:
        where = "WHERE model_name = ?"
        params.append(model_name)
    rows = d1_client.query(
        f"""
        SELECT *
        FROM model_champion_pointers
        {where}
        ORDER BY updated_at DESC
        """,
        params,
    )
    for row in rows:
        raw = row.get("promotion_evidence_json")
        if isinstance(raw, str):
            try:
                row["promotion_evidence_json"] = _json_safe(json.loads(raw))
            except json.JSONDecodeError:
                row["promotion_evidence_json"] = raw
    return rows

def _legacy_shadow_selection_row(row: dict[str, Any]) -> bool:
    return str(row.get("state") or "") == "shadowing"


def _candidate_rank(row: dict[str, Any]) -> tuple[int, str]:
    return (
        _STATE_RANK.get(str(row.get("state") or ""), 0),
        str(row.get("updated_at") or row.get("created_at") or ""),
    )


_VERSION_TS_RE = re.compile(r"(\d{8,14})")


def _artifact_time_key(row: dict[str, Any] | None) -> tuple[str, str, str]:
    if not row:
        return ("", "", "")
    version_match = _VERSION_TS_RE.search(str(row.get("version") or ""))
    version_key = version_match.group(1) if version_match else ""
    return (
        str(row.get("source_run_date") or ""),
        version_key,
        str(row.get("updated_at") or row.get("created_at") or ""),
    )


def _promotion_ready(row: dict[str, Any] | None) -> bool:
    if not row:
        return False
    state = str(row.get("state") or "")
    live_status = str(row.get("live_gate_status") or "")
    if (
        _offline_oof_full_fit_release_candidate(row)
        or _offline_timesfm_l175_feature_release_candidate(row)
    ):
        return True
    return state in {"live_gate_passed", "approval_required", "approved", "production"} or live_status in {
        "passed",
        "multi_evidence_passed",
        "rolling_ic_passed",
    }


# Tests replace this with a callable(cohort_id) -> bytes | None | ROSTER_SELECTION_UNREADABLE.
ROSTER_SELECTION_RECEIPT_LOADER = None
# A receipt lookup that failed (transport error): neither "no receipt" nor a receipt. A row whose
# cohort cannot be checked is not admitted by the legacy rule either (fail-closed).
ROSTER_SELECTION_UNREADABLE = object()
_ROSTER_SELECTION_MISS_TTL_S = 600.0
_ROSTER_SELECTION_ERROR_TTL_S = 60.0
_ROSTER_SELECTION_RECEIPTS: dict[str, tuple[float, Any]] = {}
_ROSTER_SELECTION_CLIENT: list[Any] = []


def _load_roster_selection_receipt(cohort_id: str) -> Any:
    """The sealed selection receipt of a cohort: bytes, None (no receipt) or ROSTER_SELECTION_UNREADABLE.
    A found receipt is write-once and cached for the process; a miss is cached for 10 min and a
    transport error for 1 min, so a registry page reads GCS once per cohort, not once per row."""
    if ROSTER_SELECTION_RECEIPT_LOADER is not None:
        return ROSTER_SELECTION_RECEIPT_LOADER(cohort_id)
    import time
    now = time.monotonic()
    cached = _ROSTER_SELECTION_RECEIPTS.get(cohort_id)
    if cached is not None and (isinstance(cached[1], bytes) or cached[0] > now):
        return cached[1]
    from services.r33_roster_selection import RECEIPT_PATH
    if not str(cohort_id or "").strip():
        return None
    bucket_name = str(os.environ.get("GCS_BUCKET_NAME") or "").strip()
    if not bucket_name:
        # A controller that cannot reach the receipt store cannot tell a roster cohort from an
        # earlier one: fail-closed, never the CPCV rule.
        return ROSTER_SELECTION_UNREADABLE
    try:
        from google.cloud import storage

        if not _ROSTER_SELECTION_CLIENT:
            _ROSTER_SELECTION_CLIENT.append(storage.Client())
        blob = _ROSTER_SELECTION_CLIENT[0].bucket(bucket_name).blob(RECEIPT_PATH.format(cohort_id=cohort_id))
        raw = blob.download_as_bytes() if blob.exists() else None
        ttl = _ROSTER_SELECTION_MISS_TTL_S
    except Exception:
        raw, ttl = ROSTER_SELECTION_UNREADABLE, _ROSTER_SELECTION_ERROR_TTL_S
    _ROSTER_SELECTION_RECEIPTS[cohort_id] = (now + ttl, raw)
    return raw


def _roster_selection_stamp(row: dict[str, Any]) -> Any:
    """What registration stamped on a full-fit row of a sealed S (R33 ROSTER-MANIFEST), or None."""
    from services.r33_roster_selection import STAMP_KEY
    return _artifact_offline_evidence(row).get(STAMP_KEY)


def _roster_selected(row: dict[str, Any]) -> bool:
    """The sealed roster selection is this row's performance gate: the row is stamped, or its cohort
    sealed a selection receipt (so an unstamped row of such a cohort, e.g. a model outside S,
    is judged by the receipt and not by its CPCV decision)."""
    if _roster_selection_stamp(row) is not None:
        return True
    if str(row.get("candidate_type") or "") != "oof_full_fit_release":
        return False
    cohort_id = str(_nested_dict(_artifact_registration(row).get("oof_lifecycle_resume")).get("cohort_id") or "")
    # A receipt, or a lookup that failed: judged (and, unreadable, refused) by the receipt rule.
    return bool(cohort_id.strip()) and _load_roster_selection_receipt(cohort_id) is not None


def _roster_selection_block_reason(row: dict[str, Any]) -> str | None:
    """Wei 11/29: for a roster-selected cohort the selection exam is the only performance gate. The
    model must be in the S of the receipt its own cohort sealed (re-read and checksum-verified)."""
    from services.r33_roster_selection import selection_admission
    registration = _artifact_registration(row)
    resume = _nested_dict(registration.get("oof_lifecycle_resume"))
    contract = _nested_dict(registration.get("release_training_contract"))
    loaded = _load_roster_selection_receipt(str(resume.get("cohort_id") or ""))
    if loaded is ROSTER_SELECTION_UNREADABLE:
        return "roster_selection_receipt_unavailable"
    return selection_admission(
        model_name=str(row.get("model_name") or ""), stamp=_roster_selection_stamp(row), resume=resume,
        contract_models=contract.get("models"), receipt_bytes=loaded if isinstance(loaded, bytes) else None)


def _offline_oof_full_fit_base_artifact(row: dict[str, Any] | None) -> bool:
    """A full-fit base artifact: the structural and anti-leakage contract, plus the performance gate.
    The performance gate is the sealed roster selection for a roster-selected row (stamped at
    registration) and the per-model CPCV evidence for every earlier cohort (unchanged)."""
    if not row:
        return False
    if not _offline_oof_full_fit_structure(row):
        return False
    if _roster_selected(row):
        return _roster_selection_block_reason(row) is None
    evidence = _nested_dict(_artifact_registration(row).get("oof_promotion_evidence"))
    return (
        evidence.get("decision") == "PASS"
        and evidence.get("passed") is True
        and not evidence.get("failed_gates")
    )


# The outer-OOF evidence gates that judge performance (ml-service model_validation / model_cpcv_evidence):
# IC level, sign consistency and stability, overall, in the tail folds and per segment. The roster
# selection replaces them for a roster-selected row. Every other evidence gate is structural and still
# blocks: cpcv_fold_count, cpcv_test_rows, cpcv_coverage, cpcv_tail_fold_count,
# cpcv_tail_uncertainty_evidence, cpcv_actual_return_*, oof_fold_artifact_contract, and any new code.
CPCV_PERFORMANCE_GATES = frozenset({"cpcv_oos_ic", "cpcv_positive_fold_ratio", "cpcv_ic_instability",
                                    "cpcv_tail_oos_ic", "cpcv_segment_ic"})


def _cpcv_structural_failures(evidence: dict[str, Any]) -> list[str]:
    """The structural failures in the outer-OOF evidence. A FAIL that lists no gate is unexplained,
    so it counts as structural (fail-closed)."""
    failed = evidence.get("failed_gates")
    failed = [] if failed is None else failed
    if not isinstance(failed, list):
        return ["cpcv_failed_gates_unreadable"]
    structural = [str(code) for code in failed if str(code) not in CPCV_PERFORMANCE_GATES]
    if not failed and str(evidence.get("decision") or "").upper() not in {"", "PASS"}:
        structural.append("cpcv_failed_without_gates")
    return structural


def _offline_oof_full_fit_structure(row: dict[str, Any]) -> bool:
    registration = _artifact_registration(row)
    evidence = _nested_dict(registration.get("oof_promotion_evidence"))
    resume = _nested_dict(registration.get("oof_lifecycle_resume"))
    metadata = _artifact_registration_metadata(row)
    validation_design = _nested_dict(evidence.get("validation_design"))
    base_role = _nested_dict(registration.get("ensemble_base_role"))
    release_contract = _nested_dict(registration.get("release_training_contract"))
    release_contract_validation = _nested_dict(release_contract.get("validation"))
    release_completion = _nested_dict(registration.get("release_model_completion"))
    return (
        str(row.get("candidate_type") or "") == "oof_full_fit_release"
        and str(row.get("state") or "") not in {
            "registration_failed",
            "offline_failed",
            "rejected",
            "archived",
        }
        and evidence.get("schema_version") == "model-cpcv-evidence-v1"
        and evidence.get("method") == "outer_purged_walk_forward_rank_ic"
        and int(_as_float(evidence.get("folds")) or 0) >= 5
        # Data sufficiency and the evidence's own structural gates hold for every row; only the
        # performance verdict is replaced by the roster selection for a roster-selected row.
        and int(_as_float(evidence.get("min_test_rows")) or 0) >= 90
        and float(_as_float(evidence.get("coverage_mean")) or 0.0) >= 0.8
        and not _cpcv_structural_failures(evidence)
        and validation_design.get("refit_each_fold") is True
        and validation_design.get("chronological") is True
        and int(_as_float(validation_design.get("purge_horizon_sessions")) or 0) >= 5
        and release_contract.get("status") == "verified"
        and _declared_release_roster(release_contract.get("models"))
        and int(_as_float(release_contract_validation.get("minimum_outer_folds")) or 0) >= 5
        and release_contract_validation.get("refit_each_fold") is True
        and release_contract_validation.get("promotion_requires_immutable_oof") is True
        and (
            str(row.get("model_name") or "") != "DLinear"
            or release_contract_validation.get("dlinear_single_holdout_is_diagnostic_only") is True
        )
        and release_completion.get("status") == "complete"
        and int(_as_float(release_completion.get("models_completed")) or 0) == len(release_contract.get("models") or ())
        and int(_as_float(release_completion.get("models_required")) or 0) == len(release_contract.get("models") or ())
        and resume.get("schema_version") == "active8-oof-lifecycle-resume-v1"
        and bool(str(resume.get("cohort_id") or "").strip())
        and len(str(resume.get("source_manifest_checksum") or "")) == 64
        and bool(str(resume.get("knowledge_cutoff_date") or "").strip())
        and str(metadata.get("target_semantic_version") or "") == ACTIVE8_TARGET_SEMANTIC_VERSION
        and base_role.get("schema_version") == "active8-ensemble-base-role-v1"
        and base_role.get("role") == "learned_ensemble_feature"
        and base_role.get("individual_performance_selects_weight") is False
        and base_role.get("serving_requires_atomic_bundle") is True
    )


def _offline_oof_full_fit_release_candidate(row: dict[str, Any] | None) -> bool:
    if not _offline_oof_full_fit_base_artifact(row):
        return False
    if _roster_selected(row or {}):
        return True  # the sealed roster selection is the selection authority (no cohort CSCV/PBO)
    registration = _artifact_registration(row or {})
    release_validation = _nested_dict(registration.get("oof_release_validation"))
    selection = _nested_dict(release_validation.get("selection_authority"))
    return (
        selection.get("scope") == "cohort_model_selection_process"
        and selection.get("method") == "label_interval_purged_cscv_rank_logit"
        and selection.get("effect") == "automatic_champion_selection_and_ensemble_weighting_only"
        and selection.get("decision") == "PASS"
        and selection.get("go_live_verdict") == "PASS"
        and not selection.get("failed_gates")
        and _as_float(selection.get("pbo")) is not None
        and _as_float(selection.get("max_pbo")) is not None
        and float(_as_float(selection.get("pbo")))
        < float(_as_float(selection.get("max_pbo")))
        and float(_as_float(selection.get("oos_mean_spread")) or 0.0) > 0.0
        and float(_as_float(selection.get("selection_identifiability_ratio")) or 0.0)
        >= 0.75
    )


def _offline_oof_full_fit_release_blockers(
    row: dict[str, Any],
    *,
    champion_artifact: dict[str, Any] | None,
    blockers: list[dict[str, Any]],
    model_validation_publication: bool = False,
) -> list[dict[str, Any]]:
    filtered = [
        blocker
        for blocker in blockers
        if str(blocker.get("code") or "") not in {
            "live_ic_not_ready",
            "rolling_ic_only",
            "candidate_sample_window_too_short",
            "champion_sample_window_too_short",
            "dsr_mc_missing",
        }
    ]
    if (_roster_selected(row) and _offline_oof_full_fit_structure(row)
            and (reason := _roster_selection_block_reason(row))):
        filtered.append({
            "code": "roster_selection_not_admitted",
            "reason": reason,
            "label": "The model is not in the S its cohort's sealed roster selection admitted",
            "next_action": "Do not patch the registry; the sealed roster_selection.json is the only performance gate.",
            "severity": "blocker",
        })
        return filtered
    if not _offline_oof_full_fit_base_artifact(row):
        filtered.append({
            "code": "oof_release_contract_invalid",
            "label": "OOF full-fit release lacks immutable chronological evidence",
            "next_action": "Rebuild the OOF cohort; do not patch model metadata or bypass the release contract.",
            "severity": "blocker",
        })
        return filtered
    if not _offline_oof_full_fit_release_candidate(row):
        filtered.append({
            "code": "cohort_model_selection_pbo_failed",
            "label": "Base artifact is valid, but cohort selection PBO blocks automatic champion selection and ensemble weighting",
            "next_action": "Keep the base artifact available; rebuild the cohort selection packet with new immutable OOF evidence.",
            "severity": "blocker",
        })
        return filtered
    if not champion_artifact:
        filtered.append({
            "code": "oof_release_champion_artifact_missing",
            "label": "Current champion artifact is unavailable for target-semantic comparison",
            "next_action": "Restore the champion registry pointer before attempting the target-semantic bootstrap.",
            "severity": "blocker",
        })
        return filtered
    champion_target = str(
        _artifact_registration_metadata(champion_artifact).get("target_semantic_version") or ""
    ).strip()
    if champion_target == ACTIVE8_TARGET_SEMANTIC_VERSION and not model_validation_publication:
        filtered.append({
            "code": "oof_release_requires_semantic_bootstrap",
            "label": "OOF offline bootstrap is only valid when no comparable target-semantic champion exists",
            "next_action": "Use the normal live challenger comparison for subsequent artifacts in the same target era.",
            "severity": "blocker",
        })
    return filtered


def _offline_timesfm_l175_feature_release_candidate(row: dict[str, Any] | None) -> bool:
    if not row:
        return False
    return (
        str(row.get("candidate_type") or "") == "timesfm_l175_l2_feature_release"
        and str(row.get("offline_gate_decision") or "") in {"STRONG_PASS", "PASS"}
        and str(row.get("state") or "") in {
            "offline_passed",
            "offline_strong_pass",
            "live_gate_passed",
            "approval_required",
            "approved",
        }
    )


def _offline_feature_release_blockers(blockers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    hard_blocker_codes = {
        "model_not_active_production_artifact",
        "missing_current_champion",
        "offline_gate_not_passed",
    }
    return [
        blocker
        for blocker in blockers
        if str(blocker.get("code") or "") in hard_blocker_codes
        or str(blocker.get("code") or "").startswith("artifact_integrity_")
        or str(blocker.get("code") or "").startswith("feature_contract_")
        or str(blocker.get("code") or "").startswith("feature_release_")
        or str(blocker.get("code") or "").startswith("validation_design_")
        or str(blocker.get("code") or "").startswith("cpcv_")
        or str(blocker.get("code") or "").startswith("foundation_")
    ]

def _non_production_artifact_context(
    row: dict[str, Any] | None,
    *,
    selection_slot: str | None = None,
) -> dict[str, Any]:
    model_name = str((row or {}).get("model_name") or "unknown")
    return {
        "root_cause": "model_not_active_production_artifact",
        "impact": "Artifact is retained for audit evidence, but cannot enter active-8 direct-alpha selection, live shadow, or promotion.",
        "next_action": "Archive or leave as historical evidence; use the active-8 direct-alpha model artifact lane for production candidates.",
        "affected_downstream": ["artifact_registry", "model_pool_ui"],
        "scheduler_dependency": [],
        "evidence_status": "suppressed",
        "selection_slot": selection_slot,
        "metrics": {
            "model_name": model_name,
            "eligible_models": sorted(PRODUCTION_ARTIFACT_MODEL_NAMES),
        },
    }


def _non_production_artifact_suppression(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "artifact_id": row.get("artifact_id"),
        "model_name": str(row.get("model_name") or ""),
        "candidate_version": row.get("version"),
        "candidate_type": str(row.get("candidate_type") or "unknown"),
        "superseded_by": None,
        "reason": "model_not_active_production_artifact",
        "action_context": _non_production_artifact_context(row),
    }


def _artifact_live_decision(row: dict[str, Any]) -> dict[str, Any]:
    live = _json_loads(row.get("live_evidence_json"))
    decision = live.get("decision")
    return decision if isinstance(decision, dict) else {}


def _artifact_offline_evidence(row: dict[str, Any]) -> dict[str, Any]:
    offline = _json_loads(row.get("offline_evidence_json"))
    return offline if isinstance(offline, dict) else {}


def _artifact_registration_metadata(row: dict[str, Any]) -> dict[str, Any]:
    direct = _nested_dict(row.get("metadata"))
    if direct:
        return direct
    registration = _nested_dict(_artifact_offline_evidence(row).get("registration"))
    return _nested_dict(registration.get("metadata"))


def _artifact_registration(row: dict[str, Any]) -> dict[str, Any]:
    return _nested_dict(_artifact_offline_evidence(row).get("registration"))


def _canonical_artifact_checksum(row: dict[str, Any]) -> str:
    metadata = _artifact_registration_metadata(row)
    registration = _artifact_registration(row)
    raw = (
        row.get("checksum")
        or registration.get("checksum")
        or metadata.get("artifact_checksum")
        or metadata.get("checksum")
    )
    checksum = str(raw or "").strip().lower()
    if not checksum:
        raise RuntimeError("artifact_integrity_checksum_missing")
    if re.fullmatch(r"sha256:[0-9a-f]{64}", checksum) is None:
        raise RuntimeError("artifact_integrity_checksum_invalid")
    return checksum


def _deep_get(source: Any, keys: set[str]) -> Any:
    if not isinstance(source, dict):
        return None
    for key, value in source.items():
        if key in keys and value not in (None, ""):
            return value
    for value in source.values():
        found = _deep_get(value, keys)
        if found not in (None, ""):
            return found
    return None


_GATE_VERDICT_KEYS = ("decision", "status", "verdict", "go_live_verdict", "result", "pass", "passed", "ok")
_GATE_FAIL_TEXT = {"FAIL", "FAILED", "PBO_FAIL", "CPCV_FAIL", "FALSE"}


def _truthy_gate_value(value: Any, *, max_fail_value: float | None = None) -> bool:
    if value in (None, ""):
        return False
    if isinstance(value, dict):
        # An explicit FAIL verdict decides the gate; a passing score elsewhere cannot outvote it.
        if any(
            key in value and not isinstance(value.get(key), (dict, list))
            and str(value.get(key)).strip().upper() in _GATE_FAIL_TEXT
            for key in _GATE_VERDICT_KEYS
        ):
            return False
        for key in (
            "decision",
            "status",
            "verdict",
            "go_live_verdict",
            "result",
            "pass",
            "passed",
            "ok",
            "value",
            "score",
            "pbo",
            "deflated_sharpe",
            "tail_risk",
        ):
            if key in value and _truthy_gate_value(value.get(key), max_fail_value=max_fail_value):
                return True
        return False
    text = str(value).strip().upper()
    if text in {"PASS", "PASSED", "STRONG_PASS", "OK", "TRUE"}:
        return True
    if text in {"FAIL", "FAILED", "N/A", "NA", "NONE", "FALSE"}:
        return False
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(number):
        return False
    if max_fail_value is not None:
        return number <= max_fail_value
    return number > 0


def _preferred_evidence(source: Any, keys: list[str]) -> Any:
    if not isinstance(source, dict):
        return None
    for key in keys:
        value = _deep_get(source, {key})
        if isinstance(value, dict):
            return value
    for key in keys:
        value = _deep_get(source, {key})
        if value not in (None, ""):
            return value
    return None


def _first_metric(source: Any, *keys: str) -> float | None:
    if not isinstance(source, dict):
        return None
    for key in keys:
        value = _as_float(source.get(key))
        if value is not None:
            return value
    return None


def _artifact_oos_ic(row: dict[str, Any] | None) -> float | None:
    if not row:
        return None
    model_name = str(row.get("model_name") or "")
    offline = _artifact_offline_evidence(row)
    gate = _nested_dict(offline.get("gate"))
    gate_metrics = _nested_dict(gate.get("metrics"))
    registration = _nested_dict(offline.get("registration"))
    registration_metrics = _nested_dict(registration.get("metrics"))
    registration_ic_tracking = _nested_dict(registration.get("ic_tracking"))
    registration_cpcv = _nested_dict(registration.get("model_cpcv"))
    ic_tracking_cpcv = _nested_dict(registration_ic_tracking.get("model_cpcv"))
    ic_summary = _nested_dict(offline.get("ic_summary"))
    foundation_forecast = _nested_dict(
        registration.get("foundation_forecast_validation")
        or offline.get("foundation_forecast_validation")
    )
    for value in (
        gate_metrics.get("oos_ic"),
        ic_summary.get(model_name),
        registration.get("oos_ic"),
        registration_metrics.get("oos_ic"),
        registration_ic_tracking.get("oos_ic"),
        registration_cpcv.get("oos_ic_mean"),
        ic_tracking_cpcv.get("oos_ic_mean"),
        foundation_forecast.get("oos_ic_mean"),
    ):
        numeric = _as_float(value)
        if numeric is not None:
            return numeric
    return None


def _artifact_compare(
    candidate: dict[str, Any],
    *,
    champion_version: str | None,
    champion_artifact: dict[str, Any] | None,
) -> dict[str, Any]:
    candidate_oos_ic = _artifact_oos_ic(candidate)
    champion_oos_ic = _artifact_oos_ic(champion_artifact)
    delta = (
        round(candidate_oos_ic - champion_oos_ic, 8)
        if candidate_oos_ic is not None and champion_oos_ic is not None
        else None
    )
    if not champion_version:
        metric_status = "missing_champion_pointer"
        next_action = "Resolve current champion pointer before judging promotion delta."
    elif champion_artifact is None:
        metric_status = "missing_champion_artifact"
        next_action = "Backfill or register the current champion artifact so candidate-vs-champion metrics are visible."
    elif candidate_oos_ic is None:
        metric_status = "missing_candidate_metric"
        next_action = "Attach candidate OOS IC / CPCV evidence before promotion review."
    elif champion_oos_ic is None:
        metric_status = "missing_champion_metric"
        next_action = "Attach champion baseline OOS IC before promotion review."
    else:
        metric_status = "candidate_beats_champion" if delta is not None and delta > 0 else "candidate_not_better"
        next_action = (
            "Candidate has positive offline delta; still require live/multi-evidence gate and approval policy."
            if delta is not None and delta > 0
            else "Do not promote on offline evidence; candidate does not beat champion OOS IC."
        )
    return {
        "schema_version": "artifact-compare-v1",
        "primary_metric": "oos_ic",
        "candidate_version": candidate.get("version"),
        "current_champion_version": champion_version,
        "champion_artifact_id": champion_artifact.get("artifact_id") if champion_artifact else None,
        "candidate_oos_ic": candidate_oos_ic,
        "champion_oos_ic": champion_oos_ic,
        "oos_ic_delta": delta,
        "metric_status": metric_status,
        "final_compared_to": candidate.get("final_compared_to"),
        "next_action": next_action,
    }


def _add_policy_metric_blocker(
    add: Callable[[str, str, str, str], None],
    *,
    code: str,
    label: str,
    value: float | None,
    threshold: float | None,
    relation: str,
    next_action: str,
) -> None:
    if threshold is None:
        return
    failed = value is None
    if not failed and relation == ">=":
        failed = value < threshold
    if not failed and relation == "<=":
        failed = value > threshold
    if failed:
        observed = "missing" if value is None else f"{value:.6g}"
        add(
            code,
            label,
            f"{next_action} observed={observed} required {relation} {threshold:.6g}.",
            "blocker",
        )


def _add_cpcv_policy_blockers(
    add: Callable[[str, str, str, str], None],
    *,
    evidence: Any,
    policy: dict[str, Any],
    prefix: str = "cpcv",
) -> None:
    if not isinstance(evidence, dict):
        return

    evidence_policy = evidence.get("policy") if isinstance(evidence.get("policy"), dict) else {}
    merged_policy = {**policy, **evidence_policy}
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_oos_ic_below_policy",
        label="CPCV rank IC is below policy",
        value=_first_metric(evidence, "oos_ic_mean", "rank_ic", "min_rank_ic"),
        threshold=_first_metric(merged_policy, "min_oos_ic_mean", "min_rank_ic"),
        relation=">=",
        next_action="Rerun or inspect family-specific CPCV/foundation validation with enough signal.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_fold_count_below_policy",
        label="CPCV fold count is below policy",
        value=_first_metric(evidence, "folds"),
        threshold=_first_metric(merged_policy, "min_folds"),
        relation=">=",
        next_action="Generate enough purged CPCV folds for this model family.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_test_rows_below_policy",
        label="CPCV test rows are below policy",
        value=_first_metric(evidence, "min_test_rows", "samples"),
        threshold=_first_metric(merged_policy, "min_test_rows", "min_samples"),
        relation=">=",
        next_action="Attach CPCV/foundation evidence with enough verified test rows.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_coverage_below_policy",
        label="CPCV coverage is below policy",
        value=_first_metric(
            evidence,
            "coverage_gate_value",
            "sequence_window_coverage",
            "union_oos_coverage",
            "valid_series_coverage",
            "coverage_mean",
            "coverage",
        ),
        threshold=_first_metric(merged_policy, "min_coverage"),
        relation=">=",
        next_action="Increase fold/outcome coverage before promotion.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_positive_fold_ratio_below_policy",
        label="Positive fold ratio is below policy",
        value=_first_metric(evidence, "positive_fold_ratio"),
        threshold=_first_metric(merged_policy, "min_positive_fold_ratio"),
        relation=">=",
        next_action="Reject or retrain until CPCV signal is stable across folds.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_ic_std_above_policy",
        label="CPCV IC instability is above policy",
        value=_first_metric(evidence, "oos_ic_std"),
        threshold=_first_metric(merged_policy, "max_oos_ic_std"),
        relation="<=",
        next_action="Reduce unstable fold dispersion before promotion.",
    )
    _add_policy_metric_blocker(
        add,
        code=f"{prefix}_direction_accuracy_below_policy",
        label="Foundation forecast direction accuracy is below policy",
        value=_first_metric(evidence, "direction_accuracy"),
        threshold=_first_metric(merged_policy, "min_direction_accuracy"),
        relation=">=",
        next_action="Keep TimesFM as evidence-only until forecast/outcome validation improves.",
    )


def artifact_promotion_blockers(row: dict[str, Any], *, champion_version: str | None = None) -> list[dict[str, Any]]:
    """Return promotion blockers with machine codes and human-action text.

    Rolling live IC is useful evidence, but it is not sufficient for production
    promotion. The final promotion lane needs a multi-evidence packet so the UI
    cannot make a one-window shadow win look like an approval-ready artifact.
    """
    blockers: list[dict[str, Any]] = []
    live_status = str(row.get("live_gate_status") or "")
    state = str(row.get("state") or "")
    offline_decision = str(row.get("offline_gate_decision") or "")
    live_decision = _artifact_live_decision(row)
    metrics = live_decision.get("metrics") if isinstance(live_decision.get("metrics"), dict) else {}
    offline = _artifact_offline_evidence(row)

    def add(code: str, label: str, next_action: str, severity: str = "blocker") -> None:
        blockers.append({
            "code": code,
            "label": label,
            "next_action": next_action,
            "severity": severity,
        })

    model_name = str(row.get("model_name") or "")
    policy_bundle = resolve_model_validation_policy(
        model_name=model_name,
        regime=_deep_get(offline, {"regime", "alpha_regime", "market_regime"}),
        stage="promotion",
        sample_count=int(_as_float(metrics.get("shadow_samples")) or 0) or None,
        search_trials=_deep_get(offline, {"search_trials", "trial_count", "optuna_trials", "context_sweep_trials"}),
    )
    if model_name and not is_production_artifact_model(model_name):
        add(
            "model_not_active_production_artifact",
            "Model is not in the active-8 direct-alpha production artifact set",
            "Keep this artifact as historical/research evidence; production promotion must use an active-8 direct-alpha model.",
        )
    extension_blocker = artifact_extension_blocker(row)
    if extension_blocker:
        blockers.append(extension_blocker)

    registration = _artifact_registration(row)
    metadata = _artifact_registration_metadata(row)
    release_config_attested = False
    if str(row.get("candidate_type") or "") == "oof_full_fit_release":
        attestation = _nested_dict(metadata.get("model_training_config_attestation"))
        try:
            verified_attestation = validate_model_training_config_attestation(
                attestation,
                expected_model_name=model_name,
            )
            trained_snapshot = _json_loads(row.get("trained_from_snapshot"))
            if not isinstance(trained_snapshot, dict):
                raise ValueError("model_training_config_attestation_snapshot_lineage_missing")
            if str(trained_snapshot.get("snapshot_id") or "") != str(verified_attestation["dataset_snapshot_id"]):
                raise ValueError("model_training_config_attestation_snapshot_lineage_mismatch")
            if str(row.get("source_run_date") or "") != str(verified_attestation["run_date"]):
                raise ValueError("model_training_config_attestation_run_date_lineage_mismatch")
            metadata_source_sha = str(metadata.get("producer_source_sha") or "").strip()
            if metadata_source_sha and metadata_source_sha != str(verified_attestation["producer_source_sha"]):
                raise ValueError("model_training_config_attestation_source_lineage_mismatch")
            release_config_attested = True
        except (KeyError, TypeError, ValueError) as exc:
            add(
                "release_training_config_attestation_missing_or_invalid",
                "OOF release artifact lacks immutable model-specific config evidence",
                f"Regenerate this model from the checksum-bound Active-8 release contract: {exc}",
            )
    target_semantic = str(metadata.get("target_semantic_version") or "").strip()
    if model_name in ACTIVE8_ARTIFACT_MODEL_NAMES and target_semantic != ACTIVE8_TARGET_SEMANTIC_VERSION:
        add(
            "artifact_target_semantic_mismatch",
            "Artifact target does not match the executable Active-8 return target",
            "Retrain with next-session open to fifth-session close labels; metadata cannot be patched after training.",
        )
    contract_required = (
        str(row.get("feature_policy_version") or registration.get("feature_policy_version") or metadata.get("feature_policy_schema_version") or "")
        == "model-feature-policy-v2"
        or str(row.get("source_run_date") or "") >= "2026-07-13"
        or str(row.get("candidate_type") or "") == "timesfm_l175_l2_feature_release"
    )
    checksum = row.get("checksum") or registration.get("checksum") or metadata.get("checksum") or metadata.get("artifact_checksum")
    if contract_required and not str(checksum or "").startswith("sha256:"):
        add(
            "artifact_integrity_checksum_missing",
            "Artifact bytes have no verifiable SHA-256 checksum",
            "Regenerate the artifact and metadata together; promotion must verify bytes before deserialization.",
        )

    if contract_required and metadata.get("feature_semantic_version") == FEATURE131_SEMANTIC and model_name in {"LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"} and not metadata_feature_valid(metadata):
        add("formal131_artifact_inventory_mismatch", "131-column artifact lacks exact names/order/profile", "Register metadata from the explicitly versioned trainer.")
    feature_contract = _nested_dict(metadata.get("family_feature_contract"))
    feature_schema = str(feature_contract.get("schema_version") or "")
    current_profile = _nested_dict(metadata.get("model_training_config_attestation")).get("model_profile_schema_version") in {"active8-release-model-profiles-v3", "active8-release-model-profiles-v4-timexer-price", "active8-release-model-profiles-v4-timexer-exo137", *PROFILES131}
    if contract_required and (feature_schema not in SUPPORTED_ACTIVE8_FAMILY_FEATURE_CONTRACTS
                              or (current_profile and feature_schema != ACTIVE8_FAMILY_FEATURE_CONTRACT_VERSION)):
        add(
            "feature_contract_family_schema_missing",
            "Artifact lacks the active-8 family-specific feature schema",
            "Regenerate a family-specific feature contract matching the trained model profile; do not infer parity from a column count.",
        )

    base_family = _CHALLENGER_BASE.get(model_name, (model_name, ""))[0]
    if contract_required and model_name in MARKET_CHALLENGER_ARTIFACT_NAMES:
        from services.active8_release_model_profiles import market_challenger_metadata_blocker
        reason = market_challenger_metadata_blocker(model_name, metadata)
        if reason:
            add("market_challenger_artifact_contract_invalid", "Market-conditioner challenger arm is unattested",
                f"Register the alias metadata the challenger full-fit wrote ({reason}); never relabel a family artifact.")
    if contract_required and base_family == "TabM" and feature_schema == ACTIVE8_FAMILY_FEATURE_CONTRACT_VERSION:
        if (feature_contract.get("input_semantics") != "full_governed_tabular_universe"
                or _nested_dict(metadata.get("feature_policy")).get("selection_required") is not False):
            add("tabm_full_feature_contract_mismatch", "TabM full-feature input is not attested",
                "Regenerate the full governed-feature metadata from the actual training inputs.")
        if (metadata.get("artifact_schema") != "torch_tabm_ranker_v2"
                or metadata.get("output_contract") != "tabm-member-smoothl1-mean-sigmoid-v2"):
            add("tabm_member_output_contract_missing", "TabM member-loss/output semantics are missing",
                "Train a versioned member-loss artifact; do not relabel legacy weights.")

    if contract_required and model_name == "ALSTM":
        from services.active8_release_model_profiles import alstm_metadata_blocker
        reason = alstm_metadata_blocker(metadata)
        if reason:
            add("alstm_artifact_contract_invalid", "ALSTM Alpha360 window contract is unattested",
                f"Register the metadata the ALSTM trainer wrote ({reason}); never relabel another artifact.")
    if contract_required and model_name == "ModernNCA":
        from services.active8_release_model_profiles import modernnca_metadata_blocker
        reason = modernnca_metadata_blocker(metadata)
        if reason:
            add("modernnca_artifact_contract_invalid", "ModernNCA pool/bank contract is unattested",
                f"Register the metadata the ModernNCA trainer wrote ({reason}); never relabel another artifact.")
    if contract_required and model_name == "MASTER":
        from services.active8_release_model_profiles import master_metadata_blocker
        reason = master_metadata_blocker(metadata)
        if reason:
            add("master_artifact_contract_invalid", "MASTER 28ch x T20 contract is unattested",
                f"Register the metadata the MASTER trainer wrote ({reason}); never relabel another artifact.")
    if contract_required and model_name == "TimeXer":
        from services.timexer_contract import metadata_contract
        try:
            metadata_contract(metadata)
        except ValueError:
            add("timexer_artifact_contract_invalid", "TimeXer variant or official runtime is unverified",
                "Register the checksum-bound price/exo137 metadata produced by the actual trainer.")
    if contract_required and model_name in SEQUENCE_ARTIFACT_MODEL_NAMES:
        if _positive_int(metadata.get("seq_len")) is None or _positive_int(metadata.get("pred_len")) is None:
            add(
                "artifact_sequence_contract_missing_or_invalid",
                "Sequence artifact lacks positive seq_len/pred_len metadata",
                "Regenerate artifact registration from the exact trained metadata; do not inherit another version's sequence length.",
            )
        cpcv = _nested_dict(registration.get("model_cpcv")) or _nested_dict(metadata.get("model_cpcv"))
        method = str(cpcv.get("method") or "")
        validation_design = _nested_dict(cpcv.get("validation_design")) or _nested_dict(metadata.get("validation_design"))
        if method not in PROMOTION_GRADE_SEQUENCE_METHODS:
            add(
                "validation_design_sequence_method_not_promotion_grade",
                "Sequence validation is a holdout/proxy, not retrained temporal OOS",
                "Run purged CPCV or chronological walk-forward with a fresh fit in every fold.",
            )
        if validation_design.get("refit_each_fold") is not True:
            add(
                "validation_design_sequence_refit_missing",
                "Sequence validation did not prove per-fold refitting",
                "Record signal-date splits, purge horizon, and refit_each_fold=true in artifact evidence.",
            )

    if live_status not in {"passed", "multi_evidence_passed", "rolling_ic_passed"} and state != "live_gate_passed":
        add(
            "live_ic_not_ready",
            "Rolling live IC is not ready",
            "Keep daily predict -> verify-v2 -> model-ic-rolling running until verified rows are promotion-grade.",
        )
    elif live_status == "rolling_ic_passed":
        add(
            "rolling_ic_only",
            "Only rolling live IC passed",
            "Run the multi-evidence promotion gate; a single rolling IC window cannot update the champion pointer.",
            severity="review",
        )

    shadow_samples = _as_float(metrics.get("shadow_samples"))
    production_samples = _as_float(metrics.get("production_samples"))
    evidence_min_samples = _as_float(metrics.get("min_samples")) or 0
    policy_min_samples = _as_float(policy_bundle["live_ic"].get("min_verified_rows")) or evidence_min_samples
    required_samples = max(evidence_min_samples, policy_min_samples)
    if shadow_samples is None or shadow_samples < required_samples:
        add(
            "candidate_sample_window_too_short",
            "Candidate verified sample window is too short",
            f"Collect at least {int(required_samples)} verified candidate rows under the active family/regime policy.",
        )
    if production_samples is None or production_samples < required_samples:
        add(
            "champion_sample_window_too_short",
            "Champion baseline sample window is too short",
            f"Collect at least {int(required_samples)} matching champion verified rows before final comparison.",
        )

    if not champion_version:
        add(
            "missing_current_champion",
            "Missing current champion pointer",
            "Resolve the D1 champion pointer or model_pool serving version before final comparison.",
        )

    if offline_decision not in {"STRONG_PASS", "PASS"}:
        add(
            "offline_gate_not_passed",
            "Offline gate did not pass",
            "Rerun or inspect offline gate evidence: OOS IC, segment coverage, and artifact metadata.",
        )

    cpcv = _preferred_evidence(offline, ["model_cpcv", "cpcv", "cpcv_decision", "model_cpcv_decision"])
    forecast_validation = _preferred_evidence(
        offline,
        ["foundation_forecast_validation", "forecast_validation", "last_artifact_evidence"],
    )
    cpcv_owner = str(policy_bundle["cpcv"].get("owner") or "family_specific_cpcv")
    if cpcv_owner == "foundation_forecast_validation":
        if not _truthy_gate_value(forecast_validation) and not _truthy_gate_value(cpcv):
            add(
                "foundation_forecast_validation_missing",
                "Missing foundation forecast validation evidence",
                "Attach TimesFM forecast/outcome validation evidence for the selected context before final comparison.",
            )
        else:
            _add_cpcv_policy_blockers(
                add,
                evidence=forecast_validation if _truthy_gate_value(forecast_validation) else cpcv,
                policy=policy_bundle["cpcv"],
                prefix="foundation",
            )
    elif not _truthy_gate_value(cpcv):
        add(
            "cpcv_pbo_missing",
            "Missing CPCV evidence",
            "Attach family-specific CPCV evidence so rolling live IC is not treated as a one-window artifact.",
        )
    else:
        _add_cpcv_policy_blockers(
            add,
            evidence=cpcv,
            policy=policy_bundle["cpcv"],
            prefix="cpcv",
        )

    pbo = _deep_get(offline, {"pbo", "pbo_score", "probability_of_backtest_overfitting"})
    pbo_value = _as_float(pbo.get("pbo") if isinstance(pbo, dict) else pbo)
    if pbo_value is not None and not math.isfinite(pbo_value):
        pbo_value = None
    pbo_method = str(pbo.get("method") if isinstance(pbo, dict) else "").lower()
    pbo_policy = policy_bundle["pbo"]
    pbo_required = bool(pbo_policy.get("required")) and not release_config_attested
    max_pbo = _as_float(pbo_policy.get("max_pbo"))
    # Fail closed: a PASS label without an extractable PBO number cannot clear the gate.
    if pbo_required and (
        pbo_value is None
        or not _truthy_gate_value(pbo, max_fail_value=max_pbo)
        or (pbo_value is not None and max_pbo is not None and pbo_value > max_pbo)
    ):
        add(
            "pbo_threshold_missing",
            "PBO threshold is missing or too high",
            f"Provide promotion-grade PBO at or below adaptive policy max_pbo={max_pbo}.",
        )
    if pbo_required and isinstance(pbo, dict) and pbo_method and pbo_method != str(pbo_policy.get("method") or "cscv_rank_logit"):
        add(
            "pbo_method_not_promotion_grade",
            "PBO method is proxy-grade",
            "Run promotion-grade CSCV rank-logit PBO; proxy PBO is visible but cannot approve production.",
        )
    search_trials = int(_as_float(_deep_get(offline, {"search_trials", "trial_count", "optuna_trials", "context_sweep_trials"})) or 1)
    if pbo_required and contract_required and search_trials > 1:
        pbo_scope = str(pbo.get("selection_scope") if isinstance(pbo, dict) else "")
        pbo_model = str(pbo.get("model_name") if isinstance(pbo, dict) else "")
        if pbo_scope != "model_configuration_selection" or pbo_model != model_name:
            add(
                "pbo_model_selection_lineage_invalid",
                "PBO does not belong to this model's configuration search",
                "Attach model-specific CSCV evidence with selection_scope=model_configuration_selection; cohort PBO cannot approve one model.",
            )

    dsr = _deep_get(offline, {"deflated_sharpe", "dsr"})
    mc = _deep_get(offline, {"monte_carlo", "mc", "mc_tail_risk", "tail_risk"})
    if not _truthy_gate_value(dsr) or not _truthy_gate_value(mc):
        add(
            "dsr_mc_missing",
            "Missing DSR or Monte Carlo tail-risk evidence",
            "Attach deflated Sharpe and Monte Carlo tail-risk evidence before promotion.",
        )

    return blockers


def build_artifact_action_context(
    row: dict[str, Any] | None,
    *,
    selection_slot: str | None = None,
    champion_version: str | None = None,
) -> dict[str, Any]:
    """Normalize artifact/gate status into a human-actionable contract.

    UI and OBS should not infer root causes from scattered registry columns.
    This context is the single artifact-level explanation: what is blocked,
    which downstream flow is affected, and what should run next.
    """
    if not row:
        return {
            "root_cause": "candidate_missing",
            "impact": "No selected artifact can enter live shadow, promotion, or artifact diff.",
            "next_action": "Run retrain followup, then offline gate and candidate selection.",
            "affected_downstream": ["live_gate", "promotion_controller", "artifact_diff"],
            "scheduler_dependency": ["retrain_followup"],
            "evidence_status": "missing",
        }

    model_name = str(row.get("model_name") or "")
    if model_name and not is_production_artifact_model(model_name):
        return _non_production_artifact_context(row, selection_slot=selection_slot)

    state = str(row.get("state") or "registered")
    offline_status = str(row.get("offline_gate_status") or "not_evaluated")
    offline_decision = str(row.get("offline_gate_decision") or "PENDING")
    live_status = str(row.get("live_gate_status") or "not_started")
    live_decision = _artifact_live_decision(row)
    failed_gates = row.get("offline_gate_failed_gates")
    if isinstance(failed_gates, str):
        try:
            failed_gates = json.loads(failed_gates)
        except json.JSONDecodeError:
            failed_gates = [failed_gates]
    if not isinstance(failed_gates, list):
        failed_gates = []

    if state in {"registration_failed", "offline_failed"} or offline_status == "failed":
        return {
            "root_cause": "offline_gate_failed",
            "impact": "Artifact cannot enter selected candidate, live shadow, or promotion.",
            "next_action": "Inspect offline evidence, fix failed gates, then rerun retrain followup/offline gate.",
            "affected_downstream": ["candidate_selection", "live_gate", "promotion_controller"],
            "scheduler_dependency": ["retrain_followup", "offline_gate"],
            "evidence_status": "failed",
            "failed_gates": failed_gates,
        }

    offline_ready_states = {
        "offline_passed",
        "offline_strong_pass",
        "candidate_selected",
        "shadowing",
        "live_gate_passed",
        "approval_required",
        "approved",
    }
    if live_status == "not_started":
        if state not in offline_ready_states:
            return {
                "root_cause": "offline_evidence_weak_or_pending",
                "impact": "Artifact can be retained as evidence, but should not replace production.",
                "next_action": "Complete OOS IC, CPCV/PBO, DSR/MC, and segment evidence before live shadow selection.",
                "affected_downstream": ["candidate_selection"],
                "scheduler_dependency": ["offline_gate", "validation_packet"],
                "evidence_status": "partial",
                "failed_gates": failed_gates,
            }
        return {
            "root_cause": "live_shadow_not_started",
            "impact": "Candidate has offline evidence, but no production-adjacent live comparison yet.",
            "next_action": "Run daily ML predict with shadow output, then verify-v2 and model-ic-rolling.",
            "affected_downstream": ["live_gate", "promotion_controller", "artifact_diff"],
            "scheduler_dependency": ["ml-predict", "verify-v2", "model-ic-rolling"],
            "evidence_status": "offline_only",
            "selection_slot": selection_slot,
        }

    if live_status in {"shadowing_not_enough_data", "production_baseline_not_enough_data"}:
        metrics = live_decision.get("metrics") if isinstance(live_decision.get("metrics"), dict) else {}
        return {
            "root_cause": live_decision.get("root_cause") or live_status,
            "impact": "Live IC is not promotion-grade yet; UI should show candidate as shadowing, not failed.",
            "next_action": "Keep daily predict/verify/model-ic-rolling running until verified rows meet min_samples.",
            "affected_downstream": ["promotion_controller"],
            "scheduler_dependency": ["verify-v2", "model-ic-rolling"],
            "evidence_status": "collecting",
            "metrics": metrics,
            "selection_slot": selection_slot,
        }

    if state in {"registered", "offline_passed_weak"} or (offline_decision in {"PENDING", "WEAK_PASS"} and state not in offline_ready_states):
        return {
            "root_cause": "offline_evidence_weak_or_pending",
            "impact": "Artifact can be retained as evidence, but should not replace production.",
            "next_action": "Complete OOS IC, CPCV/PBO, DSR/MC, and segment evidence before live shadow selection.",
            "affected_downstream": ["candidate_selection"],
            "scheduler_dependency": ["offline_gate", "validation_packet"],
            "evidence_status": "partial",
            "failed_gates": failed_gates,
        }

    if live_status == "failed":
        blockers = artifact_promotion_blockers(row, champion_version=champion_version)
        return {
            "root_cause": live_decision.get("root_cause") or "live_gate_failed",
            "impact": "Candidate should not promote unless a later final comparison overturns this evidence.",
            "next_action": "Archive candidate or keep as research evidence; do not update champion pointer.",
            "affected_downstream": ["promotion_controller"],
            "scheduler_dependency": ["promotion_controller"],
            "evidence_status": "failed",
            "selection_slot": selection_slot,
            "blockers": blockers,
        }

    if live_status in {"passed", "rolling_ic_passed"} or state == "live_gate_passed":
        blockers = artifact_promotion_blockers(row, champion_version=champion_version)
        if blockers:
            return {
                "root_cause": "multi_evidence_gate_blocked",
                "impact": "Rolling live IC is only one evidence source; candidate is not promotion-grade yet.",
                "next_action": "Resolve promotion blockers before final comparison or approval.",
                "affected_downstream": ["promotion_controller", "model_pool_ui"],
                "scheduler_dependency": ["validation_packet", "model-ic-rolling"],
                "evidence_status": "blocked",
                "selection_slot": selection_slot,
                "metrics": live_decision.get("metrics") if isinstance(live_decision.get("metrics"), dict) else {},
                "blockers": blockers,
            }
        return {
            "root_cause": "live_gate_passed",
            "impact": "Candidate is eligible for final comparison against the current champion.",
            "next_action": "Run promotion-controller final comparison; approval may be required by policy.",
            "affected_downstream": ["promotion_controller", "line_notification"],
            "scheduler_dependency": ["promotion_controller"],
            "evidence_status": "ready",
            "selection_slot": selection_slot,
        }

    return {
        "root_cause": live_decision.get("root_cause") or live_status or state,
        "impact": "Artifact lifecycle is in progress; production champion pointer is unchanged.",
        "next_action": "Inspect registry evidence and continue the lifecycle owner for this state.",
        "affected_downstream": ["model_registry"],
        "scheduler_dependency": [],
        "evidence_status": "unknown",
        "selection_slot": selection_slot,
    }


def build_candidate_selection(
    rows: list[dict[str, Any]],
    *,
    champion_pointers: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Select the single canonical immutable-OOF release candidate per model."""

    grouped: dict[str, list[dict[str, Any]]] = {}
    pointer_by_model = {
        str(pointer.get("model_name") or ""): pointer
        for pointer in (champion_pointers or [])
        if pointer.get("model_name")
    }
    suppressed: list[dict[str, Any]] = []
    ignored_historical_count = 0
    for row in rows:
        model_name = str(row.get("model_name") or "unknown")
        if not is_production_artifact_model(model_name):
            suppressed.append(_non_production_artifact_suppression(row))
            continue
        grouped.setdefault(model_name, []).append(row)

    selections: dict[str, dict[str, Any]] = {}
    for model_name, items in grouped.items():
        canonical = [
            row
            for row in items
            if str(row.get("candidate_type") or "") == "oof_full_fit_release"
            and not _legacy_shadow_selection_row(row)
        ]
        ignored_historical_count += len(items) - len(canonical)
        latest_release = max(canonical, key=_artifact_time_key, default=None)
        selected_release = (
            latest_release
            if latest_release and _offline_oof_full_fit_release_candidate(latest_release)
            else None
        )
        pointer = pointer_by_model.get(model_name) or {}
        pointer_artifact_id = str(pointer.get("champion_artifact_id") or "").strip()
        pointer_version = str(pointer.get("champion_version") or "").strip()
        serving_release = next(
            (
                row
                for row in items
                if pointer_artifact_id
                and str(row.get("artifact_id") or "").strip() == pointer_artifact_id
                and (not pointer_version or str(row.get("version") or "").strip() == pointer_version)
            ),
            None,
        )

        selections[model_name] = {
            "oof_full_fit_release_candidate": selected_release,
            "latest_oof_full_fit_release_artifact": latest_release,
            "serving_release_artifact": serving_release,
            "archive_candidates": [],
            "superseded_candidates": [],
            "action_context": {
                "oof_full_fit_release_candidate": build_artifact_action_context(
                    selected_release,
                    selection_slot="oof_full_fit_release_candidate",
                ),
            },
            "policy": {
                "release": "single canonical immutable-OOF full-fit release; no monthly/weekly fallback",
                "serving_release_artifact": "exact D1 champion pointer identity only; no production-row or version fallback",
                "archive_candidates": "historical noncanonical artifacts remain immutable audit rows and never enter runtime selection",
                "live_shadow_slots": {"oof_full_fit_release": 1},
            },
        }

    return {
        "status": "ok",
        "source_of_truth": "model_artifact_registry",
        "selection_policy": "canonical_oof_full_fit_release_v1",
        "ignored_historical_count": ignored_historical_count,
        "suppressed_count": len(suppressed),
        "suppressed": suppressed,
        "models": selections,
    }

def build_live_shadow_candidate_selection(
    rows: list[dict[str, Any]],
    *,
    champion_pointers: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Select at most one zero-weight canonical OOF challenger per Active-8 model."""

    selection = build_candidate_selection(rows, champion_pointers=champion_pointers)
    pointer_by_model = {
        str(pointer.get("model_name") or ""): pointer
        for pointer in (champion_pointers or [])
        if pointer.get("model_name")
    }
    selected: list[dict[str, Any]] = []
    suppressed: list[dict[str, Any]] = list(selection.get("suppressed") or [])
    for model_name in sorted(ACTIVE8_SHADOW_MODEL_NAMES):
        model_selection = (selection.get("models") or {}).get(model_name)
        if not isinstance(model_selection, dict):
            continue
        candidate = model_selection.get("oof_full_fit_release_candidate")
        if not isinstance(candidate, dict) or not candidate.get("artifact_id"):
            continue
        pointer = pointer_by_model.get(model_name) or {}
        champion_artifact_id = str(pointer.get("champion_artifact_id") or "").strip()
        if str(candidate.get("artifact_id") or "").strip() == champion_artifact_id:
            suppressed.append({
                "model_name": model_name,
                "artifact_id": candidate.get("artifact_id"),
                "reason": "candidate_is_current_champion",
            })
            continue
        selected.append({
            **candidate,
            "_selection_slot": "oof_full_fit_release_candidate",
            "_production_effect": False,
            "_vote_weight": 0.0,
        })
    return {
        "schema_version": "active8-live-shadow-selection-v2",
        "source_of_truth": "model_artifact_registry.canonical_oof_full_fit_release_v1",
        "production_effect": False,
        "vote_weight": 0.0,
        "selected": selected,
        "suppressed": suppressed,
    }


def build_active8_observation_candidate_selection(
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Select one coherent base-release cohort for zero-authority observation.

    Base-model OOF validity controls whether an artifact may produce shadow
    evidence. Cohort selection/PBO controls ensemble promotion separately and
    must never veto the incumbent pipeline before an ensemble is promoted.
    """

    selection = build_candidate_selection(rows)
    selected: list[dict[str, Any]] = []
    suppressed: list[dict[str, Any]] = list(selection.get("suppressed") or [])
    for model_name in sorted(ACTIVE8_SHADOW_MODEL_NAMES):
        model_selection = (selection.get("models") or {}).get(model_name)
        if not isinstance(model_selection, dict):
            continue
        candidate = model_selection.get("latest_oof_full_fit_release_artifact")
        if not isinstance(candidate, dict) or not candidate.get("artifact_id"):
            continue
        if not _offline_oof_full_fit_base_artifact(candidate):
            suppressed.append({
                "model_name": model_name,
                "artifact_id": candidate.get("artifact_id"),
                "reason": "base_artifact_not_observation_eligible",
            })
            continue
        selected.append({
            **candidate,
            "_selection_slot": "oof_full_fit_base_observation",
            "_production_effect": False,
            "_vote_weight": 0.0,
        })
    return {
        "schema_version": "active8-observation-candidate-selection-v1",
        "source_of_truth": "model_artifact_registry.individual_outer_purged_oof_base_v1",
        "production_effect": False,
        "vote_weight": 0.0,
        "selected": selected,
        "suppressed": suppressed,
    }


def _blocker_codes(blockers: list[dict[str, Any]]) -> list[str]:
    return [str(item.get("code") or "unknown_blocker") for item in blockers if isinstance(item, dict)]


def build_promotion_queue(
    rows: list[dict[str, Any]],
    *,
    champion_versions: dict[str, str] | None = None,
    model_validation_publication: bool = False,
) -> dict[str, Any]:
    """Build the canonical OOF/manual/feature promotion queue."""

    champion_versions = champion_versions or {}
    queue: list[dict[str, Any]] = []
    suppressed: list[dict[str, Any]] = []
    ignored_historical_count = 0
    artifact_by_model_version = {
        (str(row.get("model_name") or ""), str(row.get("version") or "")): row
        for row in rows
        if row.get("model_name") and row.get("version")
    }
    supported_candidate_types = {
        "oof_full_fit_release",
        "manual_hotfix",
        "timesfm_l175_l2_feature_release",
    }

    for row in rows:
        candidate_type = str(row.get("candidate_type") or "unknown")
        if candidate_type not in supported_candidate_types:
            ignored_historical_count += 1
            continue
        state = str(row.get("state") or "")
        live_status = str(row.get("live_gate_status") or "")
        live_evidence_ready = live_status in {"passed", "multi_evidence_passed", "rolling_ic_passed"}
        offline_oof_candidate = _offline_oof_full_fit_release_candidate(row) and (model_validation_publication or not live_evidence_ready)
        offline_oof_base_artifact = _offline_oof_full_fit_base_artifact(row) and (model_validation_publication or not live_evidence_ready)
        offline_timesfm_candidate = _offline_timesfm_l175_feature_release_candidate(row) and not live_evidence_ready
        if state in {"production", "archived", "rejected"}:
            continue
        if (
            not offline_oof_candidate
            and not offline_oof_base_artifact
            and not offline_timesfm_candidate
            and state not in {"live_gate_passed", "approval_required", "approved"}
            and not live_evidence_ready
        ):
            continue

        model_name = str(row.get("model_name") or "")
        champion_version = champion_versions.get(model_name)
        candidate_version = str(row.get("version") or "")
        if not is_production_artifact_model(model_name):
            suppressed.append(_non_production_artifact_suppression(row))
            continue
        if champion_version and candidate_version == champion_version:
            suppressed.append({
                "artifact_id": row.get("artifact_id"),
                "model_name": model_name,
                "candidate_version": candidate_version,
                "candidate_type": candidate_type,
                "superseded_by": "current_champion_pointer",
                "reason": "candidate_version_already_current_champion",
            })
            continue

        offline_decision = str(row.get("offline_gate_decision") or "")
        approval_required = candidate_type == "manual_hotfix"
        blockers = artifact_promotion_blockers(row, champion_version=champion_version)
        champion_artifact = artifact_by_model_version.get((model_name, champion_version or ""))
        if offline_timesfm_candidate:
            blockers = _offline_feature_release_blockers(blockers)
        if offline_oof_base_artifact:
            blockers = _offline_oof_full_fit_release_blockers(
                row,
                champion_artifact=champion_artifact,
                blockers=blockers,
                model_validation_publication=model_validation_publication,
            )
        blocker_codes = _blocker_codes(blockers)
        artifact_compare = _artifact_compare(
            row,
            champion_version=champion_version,
            champion_artifact=champion_artifact,
        )
        requires_canonical_bundle = model_name in ACTIVE8_ARTIFACT_MODEL_NAMES and candidate_type in {
            'manual_hotfix', 'timesfm_l175_l2_feature_release'}
        if requires_canonical_bundle:
            decision = 'active8_single_model_requires_canonical_bundle'
            approval_required = False
            next_action = 'Register a canonical ensemble candidate; the daily NAV owner publishes the exact bundle, never an individual base model.'
        elif not champion_version:
            decision = "blocked_missing_champion_pointer"
            next_action = "Resolve the exact D1 champion pointer before final comparison."
        elif blockers:
            decision = "blocked_multi_evidence_gate"
            next_action = "Resolve blockers before final comparison: " + ", ".join(blocker_codes)
        elif offline_oof_candidate:
            decision = "auto_promote_candidate"
            next_action = "Atomically promote the immutable OOF release."
        elif offline_timesfm_candidate:
            decision = "blocked_live_evidence_required"
            next_action = "Collect live feature-cohort evidence before atomic promotion."
        elif approval_required:
            decision = "approval_required"
            next_action = "Run final comparison, then request explicit hotfix approval."
        else:
            decision = "auto_promote_candidate"
            next_action = "Run final comparison; promote only when no production blocker remains."

        queue.append({
            "artifact_id": row.get("artifact_id"),
            "training_run_id": row.get("training_run_id"),
            "model_name": model_name,
            "candidate_version": candidate_version,
            "candidate_type": candidate_type,
            "state": state,
            "offline_gate_decision": offline_decision,
            "live_gate_status": live_status,
            "evaluation_baseline_version": row.get("evaluation_baseline_version"),
            "final_compared_to": row.get("final_compared_to"),
            "current_champion_version": champion_version,
            "promotion_decision": decision,
            **({'publication_owner': 'daily_paired_nav'} if requires_canonical_bundle else {}),
            "approval_required": approval_required,
            "next_action": next_action,
            "blockers": blockers,
            "blocker_codes": blocker_codes,
            "artifact_compare": artifact_compare,
            "action_context": build_artifact_action_context(row, champion_version=champion_version),
        })

    return {
        "status": "ok",
        "source_of_truth": "model_artifact_registry",
        "promotion_owner": "promotion-controller",
        "count": len(queue),
        "ignored_historical_count": ignored_historical_count,
        "suppressed_count": len(suppressed),
        "suppressed": suppressed,
        "queue": queue,
    }

def feature_release_cohort_blockers(
    artifact: dict[str, Any],
    registry_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if str(artifact.get("candidate_type") or "") != "timesfm_l175_l2_feature_release":
        return []
    training_run_id = str(artifact.get("training_run_id") or "")
    matching = {
        str(row.get("model_name") or ""): row
        for row in registry_rows
        if str(row.get("candidate_type") or "") == "timesfm_l175_l2_feature_release"
        and str(row.get("training_run_id") or "") == training_run_id
    }
    blockers: list[dict[str, Any]] = []
    missing = sorted(TIMESFM_L175_RELEASE_COHORT - set(matching))
    if missing:
        blockers.append({
            "code": "feature_release_cohort_incomplete",
            "label": "TimesFM feature release does not contain every affected L3 artifact",
            "next_action": "Retrain one release cohort for LightGBM, XGBoost, ExtraTrees, TabM, and GNN.",
            "severity": "blocker",
            "missing_models": missing,
        })
    invalid: dict[str, list[str]] = {}
    for model_name, row in matching.items():
        if model_name not in TIMESFM_L175_RELEASE_COHORT:
            continue
        metadata = _artifact_registration_metadata(row)
        contract = _nested_dict(metadata.get("family_feature_contract"))
        reasons: list[str] = []
        if contract.get("family_schema") != "formal137_plus_timesfm_l175_v1":
            reasons.append("feature_schema_mismatch")
        if contract.get("timesfm_l175_sidecar_required") is not True:
            reasons.append("timesfm_sidecar_not_required")
        if contract.get("atomic_cohort_required") is not True:
            reasons.append("atomic_cohort_not_declared")
        if str(row.get("offline_gate_decision") or "") not in {"PASS", "STRONG_PASS"}:
            reasons.append("offline_gate_not_passed")
        checksum = row.get("checksum") or _artifact_registration(row).get("checksum") or metadata.get("checksum") or metadata.get("artifact_checksum")
        if not str(checksum or "").startswith("sha256:"):
            reasons.append("checksum_missing")
        if reasons:
            invalid[model_name] = reasons
    if invalid:
        blockers.append({
            "code": "feature_release_cohort_contract_mismatch",
            "label": "TimesFM feature release cohort has mixed schema or incomplete evidence",
            "next_action": "Rebuild the entire cohort from one dataset snapshot and release id before promotion.",
            "severity": "blocker",
            "invalid_models": invalid,
        })
    return blockers


def _promotion_row_decision(
    *,
    artifact: dict[str, Any],
    pointer: dict[str, Any] | None,
    champion_version: str | None,
    approved: bool,
    manual_override: bool = False,
    champion_artifact: dict[str, Any] | None = None,
    cohort_blockers: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Evaluate the final promotion step against the exact D1 champion pointer."""

    live_status = str(artifact.get("live_gate_status") or "")
    state = str(artifact.get("state") or "")
    candidate_type = str(artifact.get("candidate_type") or "unknown")
    offline_decision = str(artifact.get("offline_gate_decision") or "")
    offline_oof_base_artifact = bool(
        candidate_type == "oof_full_fit_release"
        and _offline_oof_full_fit_base_artifact(artifact)
    )
    offline_oof_release_candidate = bool(
        candidate_type == "oof_full_fit_release"
        and _offline_oof_full_fit_release_candidate(artifact)
    )
    offline_timesfm_candidate = bool(
        candidate_type == "timesfm_l175_l2_feature_release"
        and offline_decision in {"STRONG_PASS", "PASS"}
    )
    approval_required = candidate_type == "manual_hotfix"
    blockers: list[str] = []
    promotion_blockers = artifact_promotion_blockers(artifact, champion_version=champion_version)
    if offline_oof_base_artifact:
        promotion_blockers = _offline_oof_full_fit_release_blockers(
            artifact,
            champion_artifact=champion_artifact,
            blockers=promotion_blockers,
        )
    promotion_blockers.extend(cohort_blockers or [])
    manual_override_requested = bool(manual_override)
    manual_override_allowed = bool(
        manual_override_requested
        and approved
        and candidate_type == "manual_hotfix"
        and offline_decision in {"STRONG_PASS", "PASS"}
    )
    overridden_blockers: list[dict[str, Any]] = []
    effective_promotion_blockers = promotion_blockers
    if manual_override_allowed:
        non_overridable_prefixes = ("artifact_extension_", "cpcv_", "foundation_", "return_quality_")
        non_overridable_codes = {
            "model_not_active_production_artifact",
            "missing_current_champion",
            "offline_gate_not_passed",
        }

        def is_non_overridable(blocker: dict[str, Any]) -> bool:
            code = str(blocker.get("code") or "")
            return code in non_overridable_codes or any(code.startswith(prefix) for prefix in non_overridable_prefixes)

        effective_promotion_blockers = [blocker for blocker in promotion_blockers if is_non_overridable(blocker)]
        overridden_blockers = [blocker for blocker in promotion_blockers if not is_non_overridable(blocker)]
    if effective_promotion_blockers:
        blockers.extend(_blocker_codes(effective_promotion_blockers))
    if (
        not manual_override_allowed
        and not offline_oof_base_artifact
        and live_status not in {"passed", "multi_evidence_passed"}
    ):
        blockers.append("live_gate_not_passed")
    if not champion_version:
        blockers.append("missing_current_champion")
    if offline_decision in {"FAIL", "PBO_FAIL", "CPCV_FAIL"}:
        blockers.append("offline_gate_failed")
    blockers = list(dict.fromkeys(blockers))

    current_artifact_id = pointer.get("champion_artifact_id") if pointer else None
    evidence = {
        "schema_version": "promotion-controller-final-comparison-v2",
        "evaluated_at": _now_iso(),
        "model_name": artifact.get("model_name"),
        "candidate_artifact_id": artifact.get("artifact_id"),
        "candidate_version": artifact.get("version"),
        "candidate_type": candidate_type,
        "current_champion_version": champion_version,
        "current_champion_artifact_id": current_artifact_id,
        "offline_gate_decision": offline_decision,
        "live_gate_status": live_status,
        "live_evidence": _json_loads(artifact.get("live_evidence_json")),
        "offline_evidence": _json_loads(artifact.get("offline_evidence_json")),
        "approval_required": approval_required,
        "approved": approved,
        "manual_override_requested": manual_override_requested,
        "manual_override_allowed": manual_override_allowed,
        "manual_override_overridden_blockers": overridden_blockers,
        "offline_oof_full_fit_base_artifact": offline_oof_base_artifact,
        "offline_oof_full_fit_release_candidate": offline_oof_release_candidate,
        "offline_timesfm_l175_feature_release_candidate": offline_timesfm_candidate,
        "blockers": blockers,
        "blocker_details": effective_promotion_blockers,
    }

    if blockers:
        return {
            "decision": "blocked",
            "can_promote": False,
            "approval_required": approval_required,
            "target_state": state or "shadowing",
            "approval_state": "required" if approval_required else "not_required",
            "next_action": "Resolve blockers before promotion: " + ", ".join(blockers),
            "final_compared_to": champion_version,
            "evidence": evidence,
        }
    if approval_required and not approved:
        return {
            "decision": "approval_required",
            "can_promote": False,
            "approval_required": True,
            "target_state": "approval_required",
            "approval_state": "required",
            "next_action": "Manual hotfix approval required before updating champion pointer.",
            "final_compared_to": champion_version,
            "evidence": evidence,
        }
    return {
        "decision": "manual_override_promote" if manual_override_allowed else "promote",
        "can_promote": True,
        "approval_required": approval_required,
        "target_state": "production",
        "approval_state": "approved" if approval_required else "not_required",
        "next_action": "Atomically update the D1 champion pointer after artifact readback.",
        "final_compared_to": champion_version,
        "evidence": evidence,
    }

def run_promotion_controller(
    *,
    artifact_id: str,
    registry_rows: list[dict[str, Any]],
    d1_pointers: list[dict[str, Any]],
    confirm: bool = False,
    approved: bool = False,
    approved_by: str | None = None,
    reason: str = "promotion_controller",
    manual_override: bool = False,
) -> dict[str, Any]:
    """Run final comparison and optionally update the champion pointer.

    Active-8 bases can only change with their canonical ensemble transaction.
    Exact already-current requests remain read-only; approval is not authority
    to split a committed bundle. Other model policies are unchanged.
    """
    artifact = next((row for row in registry_rows if str(row.get("artifact_id")) == artifact_id), None)
    if not artifact:
        return {
            "status": "not_found",
            "artifact_id": artifact_id,
            "error": "artifact_id not found in model_artifact_registry",
        }

    candidate_type = str(artifact.get("candidate_type") or "unknown")
    if candidate_type not in {"manual_hotfix", "timesfm_l175_l2_feature_release"}:
        return {
            "status": "unsupported_candidate_type",
            "artifact_id": artifact_id,
            "candidate_type": candidate_type,
            "error": "Canonical OOF artifacts require the Active8 atomic ensemble bundle controller; only explicit hotfix and TimesFM feature releases are executable here.",
        }

    model_name = str(artifact.get("model_name") or "")
    pointer_by_model = {str(row.get("model_name")): row for row in d1_pointers if row.get("model_name")}
    pointer = pointer_by_model.get(model_name)
    champion_version = (
        str(pointer.get("champion_version"))
        if pointer and pointer.get("champion_version")
        else None
    )
    if pointer and pointer.get("champion_artifact_id") == artifact_id and str(pointer.get("champion_version") or "") == str(artifact.get("version") or ""):
        return {
            "status": "already_promoted",
            "source_of_truth": "model_artifact_registry",
            "promotion_owner": "promotion-controller",
            "artifact_id": artifact_id,
            "model_name": model_name,
            "candidate_version": artifact.get("version"),
            "decision": "already_production_pointer",
            "can_promote": False,
            "approval_required": False,
            "target_state": artifact.get("state") or "production",
            "approval_state": artifact.get("approval_state") or "approved",
            "final_compared_to": champion_version,
            "next_action": "Candidate is already the exact D1 champion pointer; serving readers consume it directly.",
            "errors": [],
            "serving_reader": "model_champion_pointers/model_artifact_registry",
            "note": "Idempotent promotion-controller guard prevented rollback overwrite.",
        }
    if model_name in ACTIVE8_ARTIFACT_MODEL_NAMES:
        # Structural ownership, not another performance gate. Do not alter the
        # artifact's state/evidence merely because an obsolete endpoint was used.
        return {'status': 'delegated', 'can_promote': False,
            'decision': 'active8_single_model_requires_canonical_bundle',
            'publication_owner': 'daily_paired_nav', 'artifact_id': artifact_id,
            'model_name': model_name, 'candidate_version': artifact.get('version'),
            'approval_required': False, 'production_effect': False,
            'next_action': 'Register a canonical ensemble candidate and use its original daily NAV adoption transaction.',
            'errors': []}
    champion_artifact = next(
        (
            row
            for row in registry_rows
            if str(row.get("model_name") or "") == model_name
            and str(row.get("version") or "") == str(champion_version or "")
        ),
        None,
    )
    cohort_blockers = feature_release_cohort_blockers(artifact, registry_rows)
    if str(artifact.get("candidate_type") or "") == "timesfm_l175_l2_feature_release":
        cohort_blockers.append({
            "code": "feature_release_requires_atomic_bundle_controller",
            "label": "A feature-era release cannot promote one model at a time",
            "next_action": "Use the feature release bundle controller for the complete training run.",
            "severity": "blocker",
        })
    decision = _promotion_row_decision(
        artifact=artifact,
        pointer=pointer,
        champion_version=champion_version,
        approved=approved,
        manual_override=manual_override,
        champion_artifact=champion_artifact,
        cohort_blockers=cohort_blockers,
    )
    evidence = {
        **decision["evidence"],
        "approved_by": approved_by,
        "reason": reason,
        "confirmed": bool(confirm),
    }

    if not confirm:
        return {
            "status": "dry_run",
            "source_of_truth": "model_artifact_registry",
            "promotion_owner": "promotion-controller",
            "artifact_id": artifact_id,
            "model_name": model_name,
            "candidate_version": artifact.get("version"),
            **decision,
        }

    now = _now_iso()
    errors: list[str] = []
    try:
        d1_client.execute(
            """
            UPDATE model_artifact_registry
            SET state = ?,
                final_compared_to = ?,
                promotion_decision = ?,
                approval_state = ?,
                live_evidence_json = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE artifact_id = ?
            """,
            [
                decision["target_state"],
                decision["final_compared_to"],
                decision["decision"],
                decision["approval_state"],
                _json_dumps({**_json_loads(artifact.get("live_evidence_json")), "promotion_controller": evidence}),
                artifact_id,
            ],
        )
    except Exception as exc:  # noqa: BLE001
        errors.append(f"artifact_update:{exc}")

    if decision["can_promote"]:
        old_artifact_id = pointer.get("champion_artifact_id") if pointer else None
        try:
            d1_client.execute(
                """
                UPDATE model_artifact_registry
                SET state = 'archived',
                    promotion_decision = 'replaced_by_new_champion',
                    updated_at = CURRENT_TIMESTAMP
                WHERE model_name = ?
                  AND state = 'production'
                  AND artifact_id != ?
                """,
                [model_name, artifact_id],
            )
        except Exception as exc:  # noqa: BLE001
            errors.append(f"archive_old_production:{exc}")
        try:
            d1_client.execute(
                """
                INSERT INTO model_champion_pointers (
                  model_name, champion_version, champion_artifact_id,
                  rollback_version, rollback_artifact_id, promoted_at,
                  promotion_reason, promotion_evidence_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(model_name) DO UPDATE SET
                  champion_version = excluded.champion_version,
                  champion_artifact_id = excluded.champion_artifact_id,
                  rollback_version = excluded.rollback_version,
                  rollback_artifact_id = excluded.rollback_artifact_id,
                  promoted_at = CURRENT_TIMESTAMP,
                  promotion_reason = excluded.promotion_reason,
                  promotion_evidence_json = excluded.promotion_evidence_json,
                  updated_at = CURRENT_TIMESTAMP
                """,
                [
                    model_name,
                    artifact.get("version"),
                    artifact_id,
                    champion_version,
                    old_artifact_id,
                    reason,
                    _json_dumps(evidence),
                ],
            )
        except Exception as exc:  # noqa: BLE001
            errors.append(f"champion_pointer_update:{exc}")
        if not any(error.startswith("champion_pointer_update:") for error in errors):
            try:
                d1_client.execute(
                    """
                    UPDATE model_champion_history
                    SET retired_at = ?
                    WHERE model_name = ? AND retired_at IS NULL
                    """,
                    [now, model_name],
                )
                d1_client.execute(
                    """
                    INSERT INTO model_champion_history (
                      event_id, model_name, version, artifact_id, effective_at,
                      retired_at, source, evidence_grade, evidence_json
                    ) VALUES (?, ?, ?, ?, ?, NULL, 'model_champion_history', 'exact', ?)
                    ON CONFLICT(model_name, version, effective_at) DO NOTHING
                    """,
                    [
                        f"champion:{model_name}:{artifact.get('version')}:{now}",
                        model_name,
                        artifact.get("version"),
                        artifact_id,
                        now,
                        _json_dumps(evidence),
                    ],
                )
            except Exception as exc:  # noqa: BLE001 - lineage history is part of promotion closure.
                errors.append(f"champion_history_update:{exc}")

    return {
        "status": "blocked" if not decision["can_promote"] else "ok" if not errors else "partial_error",
        "source_of_truth": "model_artifact_registry",
        "promotion_owner": "promotion-controller",
        "artifact_id": artifact_id,
        "model_name": model_name,
        "candidate_version": artifact.get("version"),
        "confirmed_at": now,
        **decision,
        "errors": errors,
        "serving_reader": "model_champion_pointers/model_artifact_registry",
        "note": "Champion pointer updated only when can_promote=true; serving readers consume the exact D1 identity.",
    }


def run_feature_release_promotion_controller(
    *,
    training_run_id: str,
    registry_rows: list[dict[str, Any]],
    d1_pointers: list[dict[str, Any]],
    confirm: bool = False,
    approved: bool = False,
    approved_by: str | None = None,
    reason: str = "feature_release_bundle_controller",
) -> dict[str, Any]:
    """Retired feature-era endpoint; never a second Active-8 pointer writer.

    This legacy cohort contains five direct-alpha base models, not the TimesFM
    sidecar. Preserve historical artifacts/serving; new base-model changes belong
    to the canonical ensemble's original NAV publication transaction. Explicit
    approval cannot make this obsolete five-model operation atomic with ensemble.
    """
    models = sorted({str(row.get('model_name') or '') for row in registry_rows
        if row.get('candidate_type') == 'timesfm_l175_l2_feature_release'
        and row.get('training_run_id') == training_run_id
        and row.get('model_name') in TIMESFM_L175_RELEASE_COHORT})
    return {'status': 'retired', 'can_promote': False,
        'decision': 'feature_era_publication_retired_use_canonical_ensemble',
        'publication_owner': 'daily_paired_nav', 'training_run_id': training_run_id,
        'legacy_registered_models': models, 'production_effect': False,
        'next_action': 'Use canonical Active-8 ensemble candidate registration and paired NAV; '
                       'do not relabel or redate historical feature artifacts.'}

ACTIVE8_ENSEMBLE_ARTIFACT_SCHEMA = "active8-oof-ensemble-serving-artifact-v1"


def _canonical_payload_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def list_active8_ensemble_artifacts(*, training_run_id: str | None = None) -> list[dict[str, Any]]:
    if training_run_id:
        return d1_client.query(
            "SELECT * FROM active8_ensemble_artifacts_v1 WHERE training_run_id=? ORDER BY updated_at DESC",
            [training_run_id],
        )
    return d1_client.query("SELECT * FROM active8_ensemble_artifacts_v1 ORDER BY updated_at DESC LIMIT 100")


def load_latest_active8_ensemble_validation_attempt() -> dict[str, Any] | None:
    rows = d1_client.query(
        """
        SELECT attempt_id, cohort_id, training_run_id, knowledge_cutoff_date,
               schema_version, source_manifest_checksum,
               observation_artifact_set_checksum, validation_decision,
               validation_json, receipt_json, receipt_checksum,
               production_effect, created_at
          FROM active8_ensemble_validation_attempts_v1
         ORDER BY knowledge_cutoff_date DESC, created_at DESC, attempt_id DESC
         LIMIT 2
        """
    )
    if not rows:
        return None
    row = dict(rows[0])
    try:
        receipt = json.loads(str(row.get("receipt_json") or ""))
        validation = json.loads(str(row.get("validation_json") or ""))
    except json.JSONDecodeError as exc:
        raise ValueError("active8_ensemble_validation_attempt_json_invalid") from exc
    receipt_checksum = hashlib.sha256(
        _canonical_payload_json(receipt).encode("utf-8")
    ).hexdigest()
    if (
        not isinstance(receipt, dict)
        or not isinstance(validation, dict)
        or str(row.get("schema_version") or "") != "active8-oof-ensemble-validation-attempt-v1"
        or str(row.get("validation_decision") or "") != "FAIL"
        or validation.get("decision") != "FAIL"
        or not validation.get("failed_gates")
        or receipt.get("validation") != validation
        or receipt.get("production_effect") is not False
        or int(row.get("production_effect") or 0) != 0
        or receipt_checksum != str(row.get("receipt_checksum") or "")
    ):
        raise ValueError("active8_ensemble_validation_attempt_attestation_invalid")
    return {
        "attempt_id": row.get("attempt_id"),
        "cohort_id": row.get("cohort_id"),
        "training_run_id": row.get("training_run_id"),
        "knowledge_cutoff_date": row.get("knowledge_cutoff_date"),
        "source_manifest_checksum": row.get("source_manifest_checksum"),
        "observation_artifact_set_checksum": row.get("observation_artifact_set_checksum"),
        "validation_decision": "FAIL",
        "validation": validation,
        "receipt_checksum": row.get("receipt_checksum"),
        "production_effect": False,
        "created_at": row.get("created_at"),
    }


def _validated_active8_ensemble_payload(
    row: dict[str, Any], *, require_current_qualification: bool = True,
) -> dict[str, Any]:
    try:
        payload = json.loads(str(row.get("payload_json") or ""))
    except json.JSONDecodeError as exc:
        raise ValueError("active8_ensemble_candidate_payload_invalid") from exc
    if not isinstance(payload, dict):
        raise ValueError("active8_ensemble_candidate_payload_not_object")
    unsigned = {key: value for key, value in payload.items() if key != "payload_checksum"}
    checksum = hashlib.sha256(_canonical_payload_json(unsigned).encode("utf-8")).hexdigest()
    validation = payload.get("validation") if isinstance(payload.get("validation"), dict) else {}
    if (
        payload.get("schema_version") != ACTIVE8_ENSEMBLE_ARTIFACT_SCHEMA
        or checksum != str(payload.get("payload_checksum") or "")
        or checksum != str(row.get("payload_checksum") or "")
        or validation.get("decision") != "PASS"
        or validation.get("failed_gates")
        or str(row.get("validation_decision") or "") != "PASS"
        or str(row.get("state") or "") not in {"candidate", "production"}
    ):
        raise ValueError("active8_ensemble_candidate_not_promotion_grade")
    if require_current_qualification and assess_ensemble_qualifications(payload)["ranking"]["decision"] != "PASS":
        raise ValueError("active8_ensemble_candidate_not_promotion_grade")
    return payload


def load_active8_ensemble_serving_bundle(*, include_observability: bool = False) -> dict[str, Any]:
    """Return the only production-grade Active-8 serving owner.

    Per-model champion pointers remain immutable rollback/audit lineage. They
    are not V5 production artifacts unless the atomic ensemble pointer binds
    them through a validated production bundle.
    """
    rows = d1_client.query(
        """
        SELECT p.artifact_id, p.cohort_id, p.payload_checksum,
               p.base_artifact_set_checksum, p.promoted_at, p.promotion_evidence_json,
               a.training_run_id, a.state, a.production_effect,
               a.validation_decision, a.payload_json
          FROM active8_ensemble_pointer_v1 AS p
          JOIN active8_ensemble_artifacts_v1 AS a ON a.artifact_id=p.artifact_id
         WHERE p.singleton_id=1
         LIMIT 2
        """
    )
    if not rows:
        latest_attempt = load_latest_active8_ensemble_validation_attempt()
        if latest_attempt is not None:
            validation = latest_attempt.get("validation") if isinstance(latest_attempt.get("validation"), dict) else {}
            failed_gates = [str(item) for item in validation.get("failed_gates") or []]
            return {
                "status": "validation_failed",
                "production_effect": False,
                "artifact_id": None,
                "cohort_id": latest_attempt.get("cohort_id"),
                "training_run_id": latest_attempt.get("training_run_id"),
                "selected_models": [],
                "base_artifacts": {},
                "blockers": failed_gates or ["active8_v5_bundle_quality_failed"],
                "latest_validation_attempt": latest_attempt,
            }
        return {
            "status": "evidence_only_no_action",
            "production_effect": False,
            "artifact_id": None,
            "cohort_id": None,
            "training_run_id": None,
            "selected_models": [],
            "base_artifacts": {},
            "blockers": ["active8_v5_serving_bundle_not_promoted"],
            "latest_validation_attempt": None,
        }
    if len(rows) != 1:
        return {
            "status": "invalid_pointer_cardinality",
            "production_effect": False,
            "artifact_id": None,
            "training_run_id": None,
            "selected_models": [],
            "base_artifacts": {},
            "blockers": ["active8_v5_serving_pointer_cardinality"],
        }
    row = rows[0]
    nav_grant = None
    try:
        receipt = row.get('promotion_evidence_json') or '{}'
        receipt = json.loads(receipt) if isinstance(receipt, str) else receipt
        if {'nav_validation', 'paper_admission'} & receipt.keys():
            from services.active8_nav_adoption import load_committed_nav_serving_grant
            nav_grant = load_committed_nav_serving_grant(query=d1_client.query)
            if nav_grant is None:
                raise ValueError('active8_nav_serving_authority_missing')
            payload = json.loads(nav_grant.payload_json)
            if json.loads(row['payload_json']) != payload:
                raise ValueError('active8_nav_serving_pointer_changed')
        else:
            payload = _validated_active8_ensemble_payload(row)
    except (ValueError, RuntimeError, KeyError, TypeError) as exc:
        return {
            "status": "invalid_bundle",
            "production_effect": False,
            "artifact_id": row.get("artifact_id"),
            "training_run_id": row.get("training_run_id"),
            "selected_models": [],
            "base_artifacts": {},
            "blockers": [str(exc)],
        }
    selected_models = payload.get("selected_models")
    base_artifacts = payload.get("base_artifacts")
    pointer_matches = (
        str(row.get("state") or "") == "production"
        and int(row.get("production_effect") or 0) == 1
        and (nav_grant is not None or str(row.get("validation_decision") or "") == "PASS")
        and str(row.get("payload_checksum") or "") == str(payload.get("payload_checksum") or "")
        and isinstance(selected_models, list)
        and bool(selected_models)
        and isinstance(base_artifacts, dict)
        and set(selected_models) == set(base_artifacts)
    )
    if not pointer_matches:
        return {
            "status": "invalid_bundle_lineage",
            "production_effect": False,
            "artifact_id": row.get("artifact_id"),
            "training_run_id": row.get("training_run_id"),
            "selected_models": [],
            "base_artifacts": {},
            "blockers": ["active8_v5_serving_bundle_lineage_mismatch"],
        }
    return {
        "status": "production",
        "production_effect": True,
        "artifact_id": row.get("artifact_id"),
        "cohort_id": row.get("cohort_id"),
        "training_run_id": row.get("training_run_id"),
        "promoted_at": row.get("promoted_at"),
        "qualifications": assess_ensemble_qualifications(payload),
        **({"observability": {
            "knowledge_cutoff_date": payload.get("knowledge_cutoff_date"),
            "fit": payload.get("fit") or {},
            "feature_names": payload.get("feature_names") or [],
            "validation": payload.get("validation") or {},
        }} if include_observability else {}),
        "selected_models": list(selected_models),
        "model_order": list(_ensemble_model_order(payload)),
        "base_artifacts": dict(base_artifacts),
        "blockers": [],
        **({'adoption_basis': 'paper_experiment_unproven',
            'serving_artifacts': dict(payload['observation_artifacts']),
            'paper_buy_authorized': True, 'live_buy_authorized': False}
           if nav_grant is not None and 'paper_admission' in receipt else
           {'adoption_basis': 'committed_paired_nav',
            'nav_decision_checksum': receipt['nav_validation']['decision_checksum']}
           if nav_grant is not None else {}),
    }


def _active8_base_artifact_blocker(
    model_name: str,
    row: dict[str, Any],
    expected: dict[str, Any],
    *,
    require_individual_pass: bool,
) -> str | None:
    offline = _json_loads(row.get("offline_evidence_json"))
    registration = _json_loads(offline.get("registration"))
    oof = _json_loads(registration.get("oof_promotion_evidence"))
    actual_identity = {
        "artifact_id": str(row.get("artifact_id") or ""),
        "version": str(row.get("version") or ""),
        "checksum": str(row.get("checksum") or "").lower(),
        "candidate_type": str(row.get("candidate_type") or ""),
    }
    expected_identity = {
        "artifact_id": str(expected.get("artifact_id") or ""),
        "version": str(expected.get("version") or ""),
        "checksum": str(expected.get("checksum") or "").lower(),
        "candidate_type": str(expected.get("candidate_type") or ""),
    }
    valid = (
        actual_identity == expected_identity
        and bool(str(row.get("artifact_path") or ""))
        and bool(str(row.get("metadata_path") or ""))
        and oof.get("schema_version") == "model-cpcv-evidence-v1"
        and oof.get("method") == "outer_purged_walk_forward_rank_ic"
        and int(oof.get("folds") or 0) >= 5
        and (
            not require_individual_pass
            or (
                # A roster-selected row passes on the sealed selection, every other on its CPCV decision.
                (_roster_selection_block_reason(row) is None if _roster_selected(row)
                 else oof.get("decision") == "PASS")
                and str(row.get("state") or "") in {"offline_passed", "offline_strong_pass", "production"}
            )
        )
        and str(row.get("state") or "") not in {"registration_failed", "rejected"}
    )
    return None if valid else f"base_artifact_contract:{model_name}"


def _valid_paper_ranking_override(override: Any) -> bool:
    """Operator-forced Paper admission despite ranking FAIL (Wei Q14 LV3)."""
    if not isinstance(override, dict) or not all(
        isinstance(override.get(key), str) and override[key].strip()
        for key in ("reason", "approved_by", "approved_at")
    ):
        return False
    try:
        datetime.fromisoformat(override["approved_at"])
    except ValueError:
        return False
    return True


def precheck_active8_ensemble_bundle_promotion(
    *,
    training_run_id: str,
    registry_rows: list[dict[str, Any]],
    d1_pointers: list[dict[str, Any]],
    ensemble_row: dict[str, Any],
    evaluation_business_date: str,
    paper_admission: dict[str, Any],
    runtime_approval: dict[str, Any] | None = None,
    learning_query: Any | None = None,
    expected_baseline_pointer: dict[str, Any] | None = None,
    allow_existing_target_row: bool = False,
) -> dict[str, Any]:
    """Read-only pre-write publisher precheck using ``ensemble_row`` as virtual candidate (SPEC §14-3).

    Runs BEFORE any KV/D1 write (during H0 and ``dry_run``) when the candidate row has not yet been
    inserted into ``active8_ensemble_artifacts_v1`` and KV has not yet been switched. Validates:
      1. ``ensemble_row`` payload identity & R33 contract.
      2. Base ``model_artifact_registry`` rows (completeness, exact artifact_id, lifecycle, structure).
      3. Live DB registry identity, champion pointer consistency, ensemble pointer baseline identity,
         and absence of a conflicting existing row in ``active8_ensemble_artifacts_v1``.
      4. Paper admission & cutover runtime approval (without mutating KV or requiring KV already written).
    Zero D1/KV writes.
    """
    if not isinstance(ensemble_row, dict):
        return {"status": "blocked", "decision": "active8_ensemble_row_missing", "can_promote": False,
                "training_run_id": training_run_id}
    if str(ensemble_row.get("training_run_id") or "") != str(training_run_id or ""):
        return {"status": "blocked", "decision": "active8_ensemble_training_run_mismatch", "can_promote": False,
                "training_run_id": training_run_id}
    if not evaluation_business_date or not isinstance(paper_admission, dict):
        return {"status": "blocked", "decision": "active8_paper_explicit_date_and_new_admission_required",
                "can_promote": False, "training_run_id": training_run_id}
    try:
        from services.paired_nav_l3_candidate import _validate_payload_identity
        ensemble_payload = json.loads(ensemble_row["payload_json"])
        _validate_payload_identity(ensemble_row, ensemble_payload)
    except (ValueError, KeyError, TypeError) as exc:
        return {"status": "blocked", "decision": str(exc), "can_promote": False, "training_run_id": training_run_id}

    from services.r33_ensemble import is_r33
    expected_observation = (
        ensemble_payload.get("observation_artifacts")
        if isinstance(ensemble_payload.get("observation_artifacts"), dict)
        else {}
    )
    if is_r33(ensemble_payload):
        expected_observation = {
            name: {**(item if isinstance(item, dict) else {}), "candidate_type": "oof_full_fit_release"}
            for name, item in expected_observation.items()
        }
    expected_models = set(_ensemble_model_order({**ensemble_payload, "observation_artifacts": expected_observation}))
    base_rows = [
        row for row in registry_rows
        if str(row.get("candidate_type") or "") == "oof_full_fit_release"
        and str(row.get("training_run_id") or "") == str(training_run_id or "")
        and str(row.get("model_name") or "") in expected_models
        and row.get("artifact_id") == (expected_observation.get(row.get("model_name")) or {}).get("artifact_id")
    ]
    by_model: dict[str, dict[str, Any]] = {}
    duplicates: list[str] = []
    for row in base_rows:
        name = str(row.get("model_name") or "")
        if name in by_model:
            duplicates.append(name)
        by_model[name] = row
    missing = sorted(expected_models - set(by_model))
    if missing or duplicates:
        return {
            "status": "blocked", "decision": "active8_bundle_incomplete", "can_promote": False,
            "training_run_id": training_run_id, "missing_models": missing,
            "duplicate_models": sorted(set(duplicates)),
        }
    expected_base = ensemble_payload.get("base_artifacts") if isinstance(ensemble_payload.get("base_artifacts"), dict) else {}
    selected_models = ensemble_payload.get("selected_models")
    if (
        set(expected_observation) != expected_models
        or not isinstance(selected_models, list)
        or not selected_models
        or len(selected_models) != len(set(selected_models))
        or set(selected_models) != set(expected_base)
        or not set(selected_models).issubset(expected_models)
    ):
        return {
            "status": "blocked", "decision": "active8_ensemble_selected_model_contract_invalid",
            "can_promote": False, "training_run_id": training_run_id,
        }
    release_models = sorted(selected_models)
    blockers = [
        blocker for model_name in sorted(expected_models)
        if (
            blocker := _active8_base_artifact_blocker(
                model_name,
                by_model[model_name],
                expected_observation.get(model_name) or {},
                require_individual_pass=False,
            )
        )
    ]
    from services.model_serving_resolver import _artifact_structure_block_reason
    adoptable_base_states = {"offline_failed", "offline_passed", "offline_strong_pass", "production"}
    if allow_existing_target_row:
        # F7 dry_run rehearsal of an archived historical cohort (e.g. 12月 bundle while 1月 is live).
        adoptable_base_states = adoptable_base_states | {"archived"}
    for model_name in release_models:
        if by_model[model_name].get("state") not in adoptable_base_states:
            blockers.append(f"{model_name}:nav_candidate_lifecycle_not_adoptable")
        structural = _artifact_structure_block_reason(
            by_model[model_name], model_name=model_name, artifact_role="direct_alpha"
        )
        if structural:
            blockers.append(f"{model_name}:{structural}")
    if blockers:
        return {
            "status": "blocked", "decision": "active8_bundle_contract_invalid", "can_promote": False,
            "training_run_id": training_run_id, "blockers": blockers,
        }

    # Verify live D1 registry / pointers / ensemble pointer against virtual candidate row.
    query_fn = learning_query or d1_client.query
    from services.active8_bundle_transaction import BASE_IDENTITY
    model_names = sorted(by_model)
    placeholders = ",".join("?" for _ in model_names)
    live_base_rows = query_fn(
        f"SELECT * FROM model_artifact_registry WHERE artifact_id IN ({placeholders})",
        [by_model[name]["artifact_id"] for name in model_names],
    )
    live_base = {row["model_name"]: row for row in live_base_rows}
    if len(live_base) != len(live_base_rows) or set(live_base) != set(by_model):
        return {"status": "blocked", "decision": "active8_bundle_current_source_cardinality",
                "can_promote": False, "training_run_id": training_run_id}
    if any(live_base[name].get(k) != by_model[name].get(k) for name in model_names for k in BASE_IDENTITY):
        return {"status": "blocked", "decision": "active8_bundle_current_artifact_changed",
                "can_promote": False, "training_run_id": training_run_id}
    if any(live_base[name].get("state") != by_model[name].get("state") for name in model_names):
        return {"status": "blocked", "decision": "active8_bundle_current_base_lifecycle_changed",
                "can_promote": False, "training_run_id": training_run_id}

    live_pointer_rows = query_fn(
        f"SELECT * FROM model_champion_pointers WHERE model_name IN ({placeholders})",
        model_names,
    )
    live_pointers = {row["model_name"]: row for row in live_pointer_rows}
    supplied = [p for p in d1_pointers if p.get("model_name") in by_model]
    expected_pointers = {row["model_name"]: row for row in supplied}
    if len(expected_pointers) != len(supplied):
        return {"status": "blocked", "decision": "active8_bundle_current_source_cardinality",
                "can_promote": False, "training_run_id": training_run_id}
    if set(expected_pointers) != set(live_pointers) or any(
        live_pointers[name].get(key) != expected_pointers[name].get(key)
        for name in live_pointers
        for key in ("champion_artifact_id", "champion_version")
    ):
        return {"status": "blocked", "decision": "active8_bundle_current_baseline_changed",
                "can_promote": False, "training_run_id": training_run_id}

    ens_pointers = query_fn("SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1", [])
    if len(ens_pointers) != 1:
        return {"status": "blocked", "decision": "active8_ensemble_pointer_cardinality",
                "can_promote": False, "training_run_id": training_run_id}
    if not allow_existing_target_row:
        existing_ens = query_fn(
            "SELECT artifact_id, state, production_effect FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?",
            [ensemble_row["artifact_id"]],
        )
        if existing_ens and (existing_ens[0].get("state") != "candidate" or existing_ens[0].get("production_effect") != 0):
            return {"status": "blocked", "decision": "active8_bundle_current_candidate_not_adoptable",
                    "can_promote": False, "training_run_id": training_run_id}

    # Validate admission & optional runtime approval purely in-memory (KV not written yet).
    try:
        from services.active8_paper_admission import validate_admission, validate_runtime_approval
        validate_admission(paper_admission, artifact=ensemble_payload)
        if paper_admission.get("business_date") != evaluation_business_date:
            raise ValueError("active8_paper_admission_date_mismatch")
        if runtime_approval is not None:
            validate_runtime_approval(runtime_approval, paper_admission)
            if is_r33(ensemble_payload):
                from services.r33_cutover import verify_serving
                verify_serving(runtime_approval, paper_admission, ensemble_payload)
    except (ValueError, RuntimeError, KeyError) as exc:
        return {"status": "blocked", "decision": str(exc), "can_promote": False, "training_run_id": training_run_id}

    baseline_ref = expected_baseline_pointer if expected_baseline_pointer is not None else ens_pointers[0]
    baseline = (paper_admission.get("strategy_bundle") or {}).get("baseline_l3_identity") or {}
    if any(
        baseline_ref.get(k) != baseline.get(k)
        for k in ("artifact_id", "cohort_id", "payload_checksum", "base_artifact_set_checksum")
    ):
        return {"status": "blocked", "decision": "active8_paper_baseline_changed",
                "can_promote": False, "training_run_id": training_run_id}

    return {
        "status": "dry_run",
        "decision": "precheck_active8_ensemble_atomic_bundle",
        "can_promote": True,
        "precheck": True,
        "training_run_id": training_run_id,
        "release_models": release_models,
        "observation_models": sorted(expected_models),
        "ensemble_artifact_id": ensemble_row.get("artifact_id"),
        "validation": ensemble_payload.get("validation"),
    }


def run_active8_ensemble_bundle_promotion_controller(
    *,
    training_run_id: str,
    registry_rows: list[dict[str, Any]],
    d1_pointers: list[dict[str, Any]],
    ensemble_rows: list[dict[str, Any]] | None = None,
    ensemble_artifact_id: str | None = None,
    ensemble_payload_checksum: str | None = None,
    evaluation_business_date: str | None = None,
    paper_admission: dict[str, Any] | None = None,
    recovery_only: bool = False,
    model_validation_publication: bool = False,
    confirm: bool = False,
    reason: str = "active8_ensemble_atomic_bundle",
    reinstate: bool = False,
) -> dict[str, Any]:
    """Atomically switch the validated selected subset and its learned ensemble owner."""
    if paper_admission is not None and (evaluation_business_date is None or recovery_only):
        raise ValueError("active8_paper_explicit_date_and_new_admission_required")
    if reinstate and (recovery_only or model_validation_publication):
        raise ValueError("active8_reinstate_mode_conflict")
    if reinstate and evaluation_business_date is None:
        raise ValueError("active8_reinstate_requires_evaluation_business_date")
    require_existing_commit = recovery_only or (confirm and evaluation_business_date is None and not model_validation_publication)
    exact_identity = ensemble_artifact_id is not None or ensemble_payload_checksum is not None
    if reinstate and not exact_identity:
        return {"status": "blocked", "decision": "active8_reinstate_exact_identity_required",
                "can_promote": False, "training_run_id": training_run_id}
    if exact_identity and (not ensemble_artifact_id or not ensemble_payload_checksum):
        return {"status": "blocked", "decision": "active8_ensemble_exact_identity_required",
                "can_promote": False, "training_run_id": training_run_id}
    if ensemble_rows is None and exact_identity:
        ensemble_rows = d1_client.query(
            'SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=? AND payload_checksum=? AND training_run_id=?',
            [ensemble_artifact_id, ensemble_payload_checksum, training_run_id])
    candidates = ensemble_rows if ensemble_rows is not None else list_active8_ensemble_artifacts(training_run_id=training_run_id)
    candidates = [row for row in candidates if str(row.get("training_run_id") or "") == training_run_id
        and (not exact_identity or row.get('artifact_id') == ensemble_artifact_id
             and row.get('payload_checksum') == ensemble_payload_checksum)]
    if len(candidates) != 1:
        return {
            "status": "blocked", "decision": "active8_ensemble_candidate_cardinality", "can_promote": False,
            "training_run_id": training_run_id, "ensemble_candidate_count": len(candidates),
        }
    ensemble_row = candidates[0]
    try:
        if evaluation_business_date is not None and not model_validation_publication:
            from services.paired_nav_l3_candidate import _validate_payload_identity
            ensemble_payload = json.loads(ensemble_row['payload_json'])
            _validate_payload_identity(ensemble_row, ensemble_payload)
        else:
            # Read-only recovery proves the original immutable commit below.
            # Do not reinterpret an old receipt using today's qualification
            # schema; this branch cannot publish or activate a new bundle.
            ensemble_payload = _validated_active8_ensemble_payload(
                ensemble_row, require_current_qualification=not require_existing_commit,
            )
    except ValueError as exc:
        return {"status": "blocked", "decision": str(exc), "can_promote": False, "training_run_id": training_run_id}
    expected_observation = (
        ensemble_payload.get("observation_artifacts")
        if isinstance(ensemble_payload.get("observation_artifacts"), dict)
        else {}
    )
    from services.r33_ensemble import is_r33
    if is_r33(ensemble_payload) and paper_admission is None:
        # R33 is published only under its Paper cutover admission; there is no R33 NAV adoption.
        return {"status": "blocked", "decision": "r33_requires_paper_admission", "can_promote": False,
                "training_run_id": training_run_id}
    if is_r33(ensemble_payload):
        # An R33 object binds artifact_id/version/checksum only (r33_ensemble._ARTIFACT); its
        # sealed bundle is full-fit releases, the only candidate_type base_rows admits below.
        expected_observation = {name: {**(item if isinstance(item, dict) else {}), "candidate_type": "oof_full_fit_release"}
                                for name, item in expected_observation.items()}
    expected_models = set(_ensemble_model_order({**ensemble_payload, "observation_artifacts": expected_observation}))
    base_rows = [
        row for row in registry_rows
        if str(row.get("candidate_type") or "") == "oof_full_fit_release"
        and str(row.get("training_run_id") or "") == str(training_run_id or "")
        and str(row.get("model_name") or "") in expected_models
        and (not exact_identity or row.get('artifact_id') ==
             (expected_observation.get(row.get('model_name')) or {}).get('artifact_id'))
    ]
    by_model: dict[str, dict[str, Any]] = {}
    duplicates: list[str] = []
    for row in base_rows:
        name = str(row.get("model_name") or "")
        if name in by_model:
            duplicates.append(name)
        by_model[name] = row
    missing = sorted(expected_models - set(by_model))
    if missing or duplicates:
        return {
            "status": "blocked", "decision": "active8_bundle_incomplete", "can_promote": False,
            "training_run_id": training_run_id, "missing_models": missing,
            "duplicate_models": sorted(set(duplicates)),
        }
    expected_base = ensemble_payload.get("base_artifacts") if isinstance(ensemble_payload.get("base_artifacts"), dict) else {}
    selected_models = ensemble_payload.get("selected_models")
    if (
        set(expected_observation) != expected_models
        or not isinstance(selected_models, list)
        or not selected_models
        or len(selected_models) != len(set(selected_models))
        or set(selected_models) != set(expected_base)
        or not set(selected_models).issubset(expected_models)
    ):
        return {
            "status": "blocked",
            "decision": "active8_ensemble_selected_model_contract_invalid",
            "can_promote": False,
            "training_run_id": training_run_id,
        }
    release_models = sorted(selected_models)
    if reinstate:
        if ensemble_row.get("state") == "rejected":
            return {"status": "blocked", "decision": "active8_bundle_reinstate_ensemble_rejected",
                    "can_promote": False, "training_run_id": training_run_id}
        rejected_bases = [m for m in sorted(expected_models) if str(by_model[m].get("state") or "") == "rejected"]
        if rejected_bases:
            return {"status": "blocked", "decision": "active8_bundle_reinstate_base_rejected",
                    "can_promote": False, "training_run_id": training_run_id, "blockers": rejected_bases}
        identity_mismatches = [
            m for m in sorted(expected_models)
            if (
                str(by_model[m].get("artifact_id") or "") != str((expected_observation.get(m) or {}).get("artifact_id") or "")
                or str(by_model[m].get("version") or "") != str((expected_observation.get(m) or {}).get("version") or "")
                or str(by_model[m].get("checksum") or "").lower() != str((expected_observation.get(m) or {}).get("checksum") or "").lower()
                or str(by_model[m].get("candidate_type") or "") != str((expected_observation.get(m) or {}).get("candidate_type") or "")
            )
        ]
        if identity_mismatches:
            return {"status": "blocked", "decision": "active8_bundle_reinstate_identity_changed",
                    "can_promote": False, "training_run_id": training_run_id, "blockers": identity_mismatches}
    blockers = [
        blocker for model_name in sorted(expected_models)
        if (
            blocker := _active8_base_artifact_blocker(
                model_name,
                by_model[model_name],
                expected_observation.get(model_name) or {},
                require_individual_pass=model_name in selected_models and (model_validation_publication or evaluation_business_date is None),
            )
        )
    ]
    from services.active8_bundle_transaction import prepare_bundle_transaction
    transaction, nav_adoption, paper_adoption, paper_ranking_override = None, None, None, None
    if not blockers and (evaluation_business_date is not None or require_existing_commit or (confirm and model_validation_publication)):
        try:
            transaction = prepare_bundle_transaction(query=d1_client.query, by_model=by_model,
                supplied_pointers=d1_pointers, ensemble_row=ensemble_row, selected_models=release_models,
                **({'reinstate': True} if reinstate else {}))
        except RuntimeError as exc:
            if reinstate and str(exc).startswith('active8_bundle_reinstate_'):
                return {'status': 'blocked', 'decision': str(exc), 'can_promote': False,
                        'training_run_id': training_run_id}
            raise
        if require_existing_commit and not transaction['recovered_existing_commit']:
            return {'status': 'blocked', 'decision': ('active8_recovery_requires_existing_commit' if recovery_only
                    else 'active8_new_publication_requires_daily_nav'),
                    'can_promote': False, 'training_run_id': training_run_id}
    from services.model_serving_resolver import _artifact_structure_block_reason
    for model_name in release_models:
        # A fully verified old receipt is read-only recovery, not a new model
        # activation. Current inference still checks structure independently.
        if transaction is not None and transaction['recovered_existing_commit']:
            continue
        if reinstate:
            if by_model[model_name].get('state') not in {'archived', 'production'}:
                blockers.append(f'{model_name}:reinstate_never_production')
        elif evaluation_business_date is not None and by_model[model_name].get('state') not in {'offline_failed', 'offline_passed', 'offline_strong_pass', 'production'}:
            blockers.append(f'{model_name}:nav_candidate_lifecycle_not_adoptable')
        # Use the SAME structural reader as inference, for both legacy offline
        # diagnostics and NAV adoption. Do not reintroduce an offline efficacy
        # veto into an original NAV-authorized publication.
        structural = _artifact_structure_block_reason(by_model[model_name],
            model_name=model_name, artifact_role='direct_alpha')
        if structural:
            blockers.append(f'{model_name}:{structural}')
    if blockers:
        return {
            "status": "blocked", "decision": "active8_bundle_contract_invalid", "can_promote": False,
            "training_run_id": training_run_id, "blockers": blockers,
        }
    if transaction is not None:
        if not transaction['recovered_existing_commit'] and paper_admission is not None:
            # New Paper admission requires ranking PASS; a FAIL is admitted only
            # by an explicit override carried inside the checksummed admission.
            # R33 has no active8 ranking stats: its gate is the sealed OOF checks, which
            # prepare_paper_adoption requires through the cutover evidence (verify_serving).
            ranking = None if is_r33(ensemble_payload) else assess_ensemble_qualifications(ensemble_payload)['ranking']
            if ranking is not None and ranking['decision'] != 'PASS':
                override = paper_admission.get('ranking_override') if isinstance(paper_admission, dict) else None
                if override is None or not _valid_paper_ranking_override(override):
                    return {'status': 'blocked', 'decision': 'active8_paper_ranking_not_pass' if override is None
                            else 'active8_paper_ranking_override_invalid', 'can_promote': False,
                            'training_run_id': training_run_id, 'ranking': ranking}
                paper_ranking_override = {'override': deepcopy(override), 'ranking': ranking}
            from services.active8_paper_admission import prepare_paper_adoption
            paper_adoption = prepare_paper_adoption(ensemble_row=ensemble_row, admission=paper_admission,
                business_date=evaluation_business_date, query=d1_client.query)
        elif not transaction['recovered_existing_commit'] and not model_validation_publication:
            from services.active8_nav_adoption import prepare_nav_adoption
            nav_adoption = prepare_nav_adoption(ensemble_row=ensemble_row, business_date=evaluation_business_date,
                query=d1_client.query)
            if nav_adoption.get('comparison'):
                return {'status': 'waiting', 'decision': 'awaiting_next_frozen_comparison',
                    'can_promote': False, 'pointer_committed': False, 'already_committed': False,
                    'completion_scope': 'candidate_comparison', 'owner': 'ensemble',
                    'training_run_id': training_run_id, 'ensemble_artifact_id': ensemble_row['artifact_id'],
                    'artifact_id': ensemble_row['artifact_id'], 'artifact_checksum': ensemble_row['payload_checksum'],
                    'nav_validation': nav_adoption['nav_validation'], 'comparison': nav_adoption['comparison']}
            if nav_adoption['decision'] != 'PASS':
                return {'status': 'hold', 'decision': nav_adoption.get('reason', nav_adoption['nav_validation']['reason']), 'can_promote': False,
                    'training_run_id': training_run_id, 'ensemble_artifact_id': ensemble_row['artifact_id'],
                    'nav_validation': nav_adoption['nav_validation']}
            transaction['guards'].extend(nav_adoption['guards'])
    if not confirm:
        return {
            "status": "dry_run",
            "decision": (
                "reinstate_active8_ensemble_atomic_bundle" if reinstate
                else "promote_active8_ensemble_atomic_bundle" if (evaluation_business_date or model_validation_publication)
                else "offline_diagnostic_only"
            ),
            "can_promote": evaluation_business_date is not None or model_validation_publication,
            **({'offline_diagnostic_can_promote': True} if evaluation_business_date is None and not model_validation_publication else {}),
            **({'reinstated': True, 'reinstated_from_effective_at': transaction.get('reinstated_from_effective_at')} if reinstate and transaction else {}),
            "training_run_id": training_run_id, "release_models": release_models,
            "observation_models": sorted(expected_models),
            "ensemble_artifact_id": ensemble_row.get("artifact_id"), "validation": ensemble_payload.get("validation"),
            **({'nav_validation': nav_adoption['nav_validation']} if nav_adoption else {}),
            **({'paper_admission': paper_adoption['admission'], 'efficacy_status': 'unproven'} if paper_adoption else {}),
            **({'paper_ranking_override': paper_ranking_override} if paper_ranking_override else {}),
        }

    if transaction is None:
        transaction = prepare_bundle_transaction(query=d1_client.query, by_model=by_model,
            supplied_pointers=d1_pointers, ensemble_row=ensemble_row, selected_models=release_models,
            **({'reinstate': True} if reinstate else {}))
    if transaction['recovered_existing_commit']:
        return {
            "status": "ok", "decision": "recovered_active8_ensemble_atomic_bundle", "can_promote": True,
            "training_run_id": training_run_id, "release_models": release_models,
            "observation_models": sorted(expected_models),
            "artifacts": [by_model[name] for name in release_models],
            "ensemble_artifact_id": ensemble_row['artifact_id'], "readback_verified": True,
            "recovered_existing_commit": True, "confirmed_at": transaction['confirmed_at'],
            "serving_activation_verified": False,
            "serving_reader": "model_champion_pointers+active8_ensemble_pointer_v1",
            **({'nav_validation': transaction['promotion_evidence']['nav_validation']}
               if 'nav_validation' in transaction.get('promotion_evidence', {}) else {}),
        }
    from services.trading_config_loader import load_merged_trading_config_with_contract
    distribution=load_merged_trading_config_with_contract().config.get('l4Distribution')
    if distribution is not None:
        from services.l4_distribution import validate_bundle
        identity={'schema_version':'paired-nav-formal-ml-baseline-v1',
            **{key:ensemble_row[key] for key in ('artifact_id','cohort_id','payload_checksum','base_artifact_set_checksum')}}
        try:
            validate_bundle(distribution['artifact'],l3_identity=identity,signal_date=evaluation_business_date or _now_iso()[:10])
        except ValueError as exc:
            return {'status':'blocked','decision':'paired_l4_required:'+str(exc),'can_promote':False,
                    'training_run_id':training_run_id,'pointer_committed':False}
    # Use the same live rows protected by this transaction's SQL guards. The
    # caller may carry older rollback fields even when champion identity agrees.
    pointer_by_model = {str(row.get("model_name") or ""): row for row in transaction['current_pointers']}
    promoted_at = _now_iso()
    evidence = {
        "schema_version": "active8-ensemble-atomic-promotion-evidence-v1",
        "training_run_id": training_run_id,
        "ensemble_artifact_id": ensemble_row.get("artifact_id"),
        "ensemble_payload_checksum": ensemble_row.get("payload_checksum"),
        "base_artifact_set_checksum": ensemble_row.get("base_artifact_set_checksum"),
        "observation_artifact_set_checksum": ensemble_payload.get("observation_artifact_set_checksum"),
        "selected_models": release_models,
        "validation": ensemble_payload.get("validation"),
        "reason": reason,
    }
    if model_validation_publication:
        evidence['publication_basis'] = 'model_validation'
    if paper_adoption:
        evidence.update(paper_admission=paper_adoption['admission'], evaluation_business_date=evaluation_business_date)
    if paper_ranking_override:
        evidence['paper_ranking_override'] = paper_ranking_override
    if nav_adoption:
        evidence.update(nav_validation=nav_adoption['nav_validation'], nav_configuration=nav_adoption['configuration'],
                        evaluation_business_date=evaluation_business_date)
    if reinstate:
        evidence['reinstated'] = True
        evidence['reinstated_from_effective_at'] = transaction.get('reinstated_from_effective_at')
    pointer_sql = """
        INSERT INTO model_champion_pointers (
          model_name, champion_version, champion_artifact_id, rollback_version,
          rollback_artifact_id, promoted_at, promotion_reason, promotion_evidence_json, updated_at
        ) VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, {evidence}, CURRENT_TIMESTAMP)
        ON CONFLICT(model_name) DO UPDATE SET
          champion_version=excluded.champion_version,
          champion_artifact_id=excluded.champion_artifact_id,
          rollback_version=excluded.rollback_version,
          rollback_artifact_id=excluded.rollback_artifact_id,
          promoted_at=CURRENT_TIMESTAMP, promotion_reason=excluded.promotion_reason,
          promotion_evidence_json=excluded.promotion_evidence_json, updated_at=CURRENT_TIMESTAMP
    """
    history_sql = """
        INSERT INTO model_champion_history (
          event_id, model_name, version, artifact_id, effective_at,
          retired_at, source, evidence_grade, evidence_json
        ) VALUES (?, ?, ?, ?, ?, NULL, 'model_champion_history', 'exact', {evidence})
    """
    # Bind the immutable receipt once. Later statements read that exact value
    # from the first pointer written inside this SAME guarded transaction.
    # Repeating a large model-bearing receipt per pointer/history can exhaust
    # D1's request memory even when each individual row is below its size limit.
    evidence_reference = '(SELECT promotion_evidence_json FROM model_champion_pointers WHERE model_name=?)'
    evidence_anchor = release_models[0]
    evidence_json = _json_dumps(evidence)
    statements: list[tuple[str, list[Any]]] = []
    for model_name in release_models:
        artifact = by_model[model_name]
        pointer = pointer_by_model.get(model_name) or {}
        artifact_id = str(artifact.get("artifact_id") or "")
        same_base = pointer.get('champion_artifact_id') == artifact_id
        if same_base and pointer.get('champion_version') != artifact.get('version'):
            raise RuntimeError('active8_bundle_current_base_pointer_version_mismatch')
        rollback_version = pointer.get('rollback_version') if same_base else pointer.get('champion_version')
        rollback_artifact = pointer.get('rollback_artifact_id') if same_base else pointer.get('champion_artifact_id')
        base_promote_sql = (
            "UPDATE model_artifact_registry SET state='production', promotion_decision='active8_bundle_promoted', approval_state='not_required', updated_at=CURRENT_TIMESTAMP WHERE artifact_id=? AND training_run_id=? AND state IN ('archived','production')"
            if reinstate
            else "UPDATE model_artifact_registry SET state='production', promotion_decision='active8_bundle_promoted', approval_state='not_required', updated_at=CURRENT_TIMESTAMP WHERE artifact_id=? AND training_run_id=?"
        )
        history_event_id = (
            f"champion:{model_name}:{artifact.get('version')}:{training_run_id}:ensemble:{ensemble_row['payload_checksum']}:reinstate:{promoted_at}"
            if reinstate
            else f"champion:{model_name}:{artifact.get('version')}:{training_run_id}:ensemble:{ensemble_row['payload_checksum']}"
        )
        statements.extend([
            ("UPDATE model_artifact_registry SET state='archived', promotion_decision='replaced_by_active8_bundle', updated_at=CURRENT_TIMESTAMP WHERE model_name=? AND state='production' AND artifact_id != ?", [model_name, artifact_id]),
            (base_promote_sql, [artifact_id, training_run_id]),
            (pointer_sql.format(evidence='?' if model_name == evidence_anchor else evidence_reference),
             [model_name, artifact.get("version"), artifact_id, rollback_version, rollback_artifact, reason,
              evidence_json if model_name == evidence_anchor else evidence_anchor]),
            ("UPDATE model_champion_history SET retired_at=? WHERE model_name=? AND retired_at IS NULL", [promoted_at, model_name]),
            (history_sql.format(evidence=evidence_reference), [history_event_id, model_name, artifact.get("version"), artifact_id, promoted_at, evidence_anchor]),
        ])
    ensemble_artifact_id = str(ensemble_row.get("artifact_id") or "")
    ensemble_pointer_sql = """
        INSERT INTO active8_ensemble_pointer_v1 (
          singleton_id, artifact_id, cohort_id, payload_checksum,
          base_artifact_set_checksum, promoted_at, promotion_reason, promotion_evidence_json
        ) VALUES (1, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, {evidence})
        ON CONFLICT(singleton_id) DO UPDATE SET
          artifact_id=excluded.artifact_id, cohort_id=excluded.cohort_id,
          payload_checksum=excluded.payload_checksum,
          base_artifact_set_checksum=excluded.base_artifact_set_checksum,
          promoted_at=CURRENT_TIMESTAMP, promotion_reason=excluded.promotion_reason,
          promotion_evidence_json=excluded.promotion_evidence_json
    """
    ensemble_promote_sql = (
        "UPDATE active8_ensemble_artifacts_v1 SET state='production', production_effect=1, updated_at=CURRENT_TIMESTAMP WHERE artifact_id=? AND training_run_id=? AND state='archived'"
        if reinstate
        else "UPDATE active8_ensemble_artifacts_v1 SET state='production', production_effect=1, updated_at=CURRENT_TIMESTAMP WHERE artifact_id=? AND training_run_id=? AND state IN ('candidate','production')"
    )
    statements.extend([
        ("UPDATE active8_ensemble_artifacts_v1 SET state='archived', production_effect=0, updated_at=CURRENT_TIMESTAMP WHERE state='production' AND artifact_id != ?", [ensemble_artifact_id]),
        (ensemble_promote_sql, [ensemble_artifact_id, training_run_id]),
        (ensemble_pointer_sql.format(evidence=evidence_reference), [ensemble_artifact_id, ensemble_row.get("cohort_id"), ensemble_row.get("payload_checksum"), ensemble_row.get("base_artifact_set_checksum"), reason, evidence_anchor]),
    ])
    # The immutable-source and baseline guards are part of this same commit,
    # not a preflight-only check that can race another adoption.
    if nav_adoption:
        from services.active8_nav_adoption import verify_current_configuration
        verify_current_configuration(nav_adoption['configuration'])
    if paper_adoption:
        from services.active8_nav_adoption import verify_current_configuration
        from services.active8_paper_admission import verify_active_approval
        verify_active_approval(paper_adoption['admission'])
        verify_current_configuration(paper_adoption['configuration'])
    batch_result = d1_client.atomic_batch_execute([*transaction['guards'], *statements], timeout=60.0)
    placeholders = ",".join("?" for _ in release_models)
    base_readback = d1_client.query(
        f"""
        SELECT p.model_name, p.champion_artifact_id, p.champion_version,
               p.promotion_evidence_json, r.training_run_id, r.state, r.version, r.checksum,
               (SELECT COUNT(*) FROM model_champion_history AS h
                 WHERE h.model_name=p.model_name AND h.retired_at IS NULL) AS active_history_count,
               (SELECT COUNT(*) FROM model_champion_history AS h
                 WHERE h.model_name=p.model_name AND h.retired_at IS NULL
                   AND h.artifact_id=p.champion_artifact_id AND h.version=p.champion_version
                   AND h.evidence_json=p.promotion_evidence_json AND h.effective_at=?
                   AND h.evidence_grade='exact' AND h.source='model_champion_history') AS exact_history_count
          FROM model_champion_pointers AS p
          JOIN model_artifact_registry AS r ON r.artifact_id = p.champion_artifact_id
         WHERE p.model_name IN ({placeholders})
        """,
        [promoted_at, *release_models],
    )
    readback_by_model = {str(row.get("model_name") or ""): row for row in base_readback}
    base_mismatches = [
        model_name for model_name in release_models
        if str((readback_by_model.get(model_name) or {}).get("champion_artifact_id") or "")
        != str(by_model[model_name].get("artifact_id") or "")
        or str((readback_by_model.get(model_name) or {}).get("training_run_id") or "") != training_run_id
        or str((readback_by_model.get(model_name) or {}).get("state") or "") != "production"
        or any((readback_by_model.get(model_name) or {}).get(key) != by_model[model_name]['version']
               for key in ('version', 'champion_version'))
        or (readback_by_model.get(model_name) or {}).get('checksum') != by_model[model_name]['checksum']
        or (readback_by_model.get(model_name) or {}).get('promotion_evidence_json') != _json_dumps(evidence)
        or any((readback_by_model.get(model_name) or {}).get(key) != 1
               for key in ('active_history_count', 'exact_history_count'))
    ]
    ensemble_readback = d1_client.query(
        """
        SELECT p.artifact_id, p.payload_checksum, p.base_artifact_set_checksum,
               p.cohort_id, p.promotion_evidence_json,
               a.training_run_id, a.state, a.production_effect, a.payload_json, a.validation_decision
          FROM active8_ensemble_pointer_v1 AS p
          JOIN active8_ensemble_artifacts_v1 AS a ON a.artifact_id = p.artifact_id
         WHERE p.singleton_id = 1
        """
    )
    ensemble_ok = (
        len(ensemble_readback) == 1
        and str(ensemble_readback[0].get("artifact_id") or "") == ensemble_artifact_id
        and str(ensemble_readback[0].get("training_run_id") or "") == training_run_id
        and str(ensemble_readback[0].get("state") or "") == "production"
        and int(ensemble_readback[0].get("production_effect") or 0) == 1
        and str(ensemble_readback[0].get("payload_checksum") or "") == str(ensemble_row.get("payload_checksum") or "")
        and str(ensemble_readback[0].get("base_artifact_set_checksum") or "") == str(ensemble_row.get("base_artifact_set_checksum") or "")
        and ensemble_readback[0].get('promotion_evidence_json') == _json_dumps(evidence)
        and all(ensemble_readback[0].get(key) == ensemble_row[key]
                for key in ('cohort_id', 'payload_json', 'validation_decision'))
    )
    if base_mismatches or not ensemble_ok:
        raise RuntimeError(
            "active8_bundle_atomic_readback_mismatch:" + ",".join(base_mismatches)
        )
    if nav_adoption:
        verify_current_configuration(nav_adoption['configuration'])
    if paper_adoption:
        verify_active_approval(paper_adoption['admission'])
        verify_current_configuration(paper_adoption['configuration'])
    return {
        "status": "ok",
        "decision": "reinstated_active8_ensemble_atomic_bundle" if reinstate else "promoted_active8_ensemble_atomic_bundle",
        "can_promote": True,
        **({"reinstated": True, "reinstated_from_effective_at": transaction.get("reinstated_from_effective_at")} if reinstate else {}),
        "promotion_scope": "paper_experiment" if paper_adoption else "model_validation" if model_validation_publication else "paired_nav", "qualifications": assess_ensemble_qualifications(ensemble_payload),
        "training_run_id": training_run_id, "release_models": release_models,
        "observation_models": sorted(expected_models),
        "artifacts": [by_model[name] for name in release_models],
        "ensemble_artifact_id": ensemble_artifact_id, "d1_batch": batch_result,
        "readback_verified": True,
        "confirmed_at": promoted_at, "serving_reader": "model_champion_pointers+active8_ensemble_pointer_v1",
        **({'nav_validation': nav_adoption['nav_validation'], 'serving_activation_verified': False} if nav_adoption else {}),
        **({'paper_admission': paper_adoption['admission'], 'efficacy_status': 'unproven',
            'serving_activation_verified': False} if paper_adoption else {}),
        **({'paper_ranking_override': paper_ranking_override} if paper_ranking_override else {}),
    }


# Card #954 (P1 learning Phase 1 Batch 1): PG-native SQL constants (unwired; D1 SQL above unchanged)
# Phase 2 wiring notes:
# - Concurrency (SPEC 12/25 + CR r2 F6): execute MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL followed by
#   MODEL_PROMOTION_OWNER_LOCK_PG_SQL (`learning:model_champion_pointer:<model_name>`, 64-bit
#   hashtextextended; shared with worker/src/lib/opbNavPublication.ts & opbNavRetirement.ts) for
#   single-model promotion/hotfix, or ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL for atomic bundle
#   promotion, as the standalone first lock of the READ COMMITTED transaction before guards/writes.
# - Future batches: ANY future writer modifying `model_champion_pointers` (e.g.
#   `worker/src/lib/expectedReturnServingRegistry.ts:512`) MUST acquire this exact same
#   `learning:model_champion_pointer:<model_name>` lock (preceded by `SET LOCAL lock_timeout = '5s'`)
#   as the first statement of its transaction.
MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

MODEL_PROMOTION_OWNER_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"
)

ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"
)

# Tie-break: `updated_at` / `created_at` are second-precision and batch-written, so ties are normal.
# D1 returns ties in rowid order; PG has no stable order (it changes after any UPDATE), and with
# LIMIT it even returns a different set. `legacy_rowid` keeps the D1 order.
_PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

_MODEL_ARTIFACT_REGISTRY_COLS = (
    "artifact_id, model_name, version, candidate_type, state, artifact_path, metadata_path, "
    "training_run_id, training_manifest_path, trained_from_snapshot, evaluation_baseline_version, "
    "final_compared_to, feature_policy_version, checksum, source_run_date, is_monthly, "
    "offline_gate_status, offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, "
    "live_gate_status, live_evidence_json, promotion_decision, approval_state, created_at, updated_at"
)

_MODEL_CHAMPION_POINTER_COLS = (
    "model_name, champion_version, champion_artifact_id, rollback_version, rollback_artifact_id, "
    "promoted_at, promotion_reason, promotion_evidence_json, updated_at"
)

_ACTIVE8_ENSEMBLE_ARTIFACT_COLS = (
    "artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, payload_json, "
    "payload_checksum, base_artifact_set_checksum, validation_decision, validation_json, "
    "archive_uri, state, production_effect, created_at, updated_at"
)

_MODEL_ARTIFACT_UPSERT_HEAD_PG_SQL = f"""
    INSERT INTO learning.model_artifact_registry (
      artifact_id, model_name, version, candidate_type, state,
      artifact_path, metadata_path, training_run_id, training_manifest_path,
      trained_from_snapshot, evaluation_baseline_version, final_compared_to,
      feature_policy_version, checksum, source_run_date, is_monthly,
      offline_gate_status, offline_gate_decision, offline_gate_failed_gates,
      offline_evidence_json, live_gate_status, live_evidence_json,
      promotion_decision, approval_state, created_at, updated_at
    ) VALUES (
      $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
      $17, $18, $19, $20, $21, $22, $23, $24,
      COALESCE($25::TEXT, {_PG_NOW_UTC_EXPR}),
      {_PG_NOW_UTC_EXPR}
    )
"""

MODEL_ARTIFACT_UPSERT_IMMUTABLE_PG_SQL = (
    _MODEL_ARTIFACT_UPSERT_HEAD_PG_SQL
    + "\n    ON CONFLICT (artifact_id) DO NOTHING\n"
)

MODEL_ARTIFACT_UPSERT_MUTABLE_PG_SQL = (
    _MODEL_ARTIFACT_UPSERT_HEAD_PG_SQL
    + f"""
    ON CONFLICT (artifact_id) DO UPDATE SET
      model_name = EXCLUDED.model_name,
      version = EXCLUDED.version,
      candidate_type = EXCLUDED.candidate_type,
      state = EXCLUDED.state,
      artifact_path = EXCLUDED.artifact_path,
      metadata_path = EXCLUDED.metadata_path,
      training_run_id = EXCLUDED.training_run_id,
      training_manifest_path = EXCLUDED.training_manifest_path,
      trained_from_snapshot = EXCLUDED.trained_from_snapshot,
      evaluation_baseline_version = EXCLUDED.evaluation_baseline_version,
      final_compared_to = EXCLUDED.final_compared_to,
      feature_policy_version = EXCLUDED.feature_policy_version,
      checksum = EXCLUDED.checksum,
      source_run_date = EXCLUDED.source_run_date,
      is_monthly = EXCLUDED.is_monthly,
      offline_gate_status = EXCLUDED.offline_gate_status,
      offline_gate_decision = EXCLUDED.offline_gate_decision,
      offline_gate_failed_gates = EXCLUDED.offline_gate_failed_gates,
      offline_evidence_json = EXCLUDED.offline_evidence_json,
      live_gate_status = EXCLUDED.live_gate_status,
      live_evidence_json = EXCLUDED.live_evidence_json,
      promotion_decision = EXCLUDED.promotion_decision,
      approval_state = EXCLUDED.approval_state,
      updated_at = {_PG_NOW_UTC_EXPR}
"""
)

MODEL_ARTIFACT_IMMUTABLE_READBACK_PG_SQL = (
    "SELECT artifact_id, model_name, version, candidate_type, artifact_path, metadata_path, "
    "training_run_id, training_manifest_path, trained_from_snapshot, evaluation_baseline_version, "
    "feature_policy_version, checksum, source_run_date, is_monthly, offline_gate_status, "
    "offline_gate_decision, offline_gate_failed_gates, offline_evidence_json "
    "FROM learning.model_artifact_registry WHERE artifact_id = $1 LIMIT 2"
)


def build_list_artifact_registry_pg_sql(
    *,
    has_model_name: bool = False,
    has_state: bool = False,
    has_candidate_type: bool = False,
) -> str:
    clauses: list[str] = []
    idx = 1
    if has_model_name:
        clauses.append(f"model_name = ${idx}")
        idx += 1
    if has_state:
        clauses.append(f"state = ${idx}")
        idx += 1
    if has_candidate_type:
        clauses.append(f"candidate_type = ${idx}")
        idx += 1
    where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
    # A filtered D1 read walks (model_name|candidate_type, state, ...) index order before rowid.
    tie_break = "legacy_rowid ASC"
    if (has_model_name or has_candidate_type) and not has_state:
        tie_break = f"state ASC, {tie_break}"
    elif has_state and not (has_model_name or has_candidate_type):
        tie_break = f"candidate_type ASC, {tie_break}"
    return (
        f"SELECT {_MODEL_ARTIFACT_REGISTRY_COLS} "
        f"FROM learning.model_artifact_registry {where_sql}"
        f"ORDER BY updated_at DESC, created_at DESC, {tie_break} LIMIT ${idx}"
    )


def build_list_artifacts_by_ids_pg_sql(count: int) -> str:
    if count < 1:
        raise ValueError("list_artifacts_by_ids_empty")
    slots = ", ".join(f"${i}" for i in range(1, count + 1))
    return (
        f"SELECT {_MODEL_ARTIFACT_REGISTRY_COLS} "
        f"FROM learning.model_artifact_registry "
        f"WHERE artifact_id IN ({slots}) "
        "ORDER BY updated_at DESC, created_at DESC, artifact_id ASC"
    )


MODEL_CHAMPION_POINTERS_LIST_ALL_PG_SQL = (
    f"SELECT {_MODEL_CHAMPION_POINTER_COLS} "
    "FROM learning.model_champion_pointers "
    "ORDER BY updated_at DESC, legacy_rowid ASC"
)

MODEL_CHAMPION_POINTERS_LIST_BY_MODEL_PG_SQL = (
    f"SELECT {_MODEL_CHAMPION_POINTER_COLS} "
    "FROM learning.model_champion_pointers "
    "WHERE model_name = $1 "
    "ORDER BY updated_at DESC, legacy_rowid ASC"
)

MODEL_ARTIFACT_UPDATE_PROMOTION_PG_SQL = f"""
    UPDATE learning.model_artifact_registry
       SET state = $1,
           final_compared_to = $2,
           promotion_decision = $3,
           approval_state = $4,
           live_evidence_json = $5,
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE artifact_id = $6
"""

MODEL_ARTIFACT_ARCHIVE_PRIOR_CHAMPION_PG_SQL = f"""
    UPDATE learning.model_artifact_registry
       SET state = 'archived',
           promotion_decision = 'replaced_by_new_champion',
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE model_name = $1
       AND state = 'production'
       AND artifact_id <> $2
"""

MODEL_CHAMPION_POINTER_UPSERT_PG_SQL = f"""
    INSERT INTO learning.model_champion_pointers (
      model_name, champion_version, champion_artifact_id, rollback_version,
      rollback_artifact_id, promoted_at, promotion_reason, promotion_evidence_json, updated_at
    ) VALUES (
      $1, $2, $3, $4, $5, {_PG_NOW_UTC_EXPR}, $6, $7, {_PG_NOW_UTC_EXPR}
    )
    ON CONFLICT (model_name) DO UPDATE SET
      champion_version = EXCLUDED.champion_version,
      champion_artifact_id = EXCLUDED.champion_artifact_id,
      rollback_version = EXCLUDED.rollback_version,
      rollback_artifact_id = EXCLUDED.rollback_artifact_id,
      promoted_at = {_PG_NOW_UTC_EXPR},
      promotion_reason = EXCLUDED.promotion_reason,
      promotion_evidence_json = EXCLUDED.promotion_evidence_json,
      updated_at = {_PG_NOW_UTC_EXPR}
"""

MODEL_CHAMPION_HISTORY_RETIRE_PG_SQL = """
    UPDATE learning.model_champion_history
       SET retired_at = $1
     WHERE model_name = $2
       AND retired_at IS NULL
"""

MODEL_CHAMPION_HISTORY_INSERT_IGNORE_PG_SQL = """
    INSERT INTO learning.model_champion_history (
      event_id, model_name, version, artifact_id, effective_at,
      retired_at, source, evidence_grade, evidence_json
    ) VALUES ($1, $2, $3, $4, $5, NULL, 'model_champion_history', 'exact', $6)
    ON CONFLICT (model_name, version, effective_at) DO NOTHING
"""

ACTIVE8_ENSEMBLE_ARTIFACTS_BY_RUN_PG_SQL = (
    f"SELECT {_ACTIVE8_ENSEMBLE_ARTIFACT_COLS} "
    "FROM learning.active8_ensemble_artifacts_v1 "
    "WHERE training_run_id = $1 "
    "ORDER BY updated_at DESC, legacy_rowid ASC"
)

ACTIVE8_ENSEMBLE_ARTIFACTS_RECENT_PG_SQL = (
    f"SELECT {_ACTIVE8_ENSEMBLE_ARTIFACT_COLS} "
    "FROM learning.active8_ensemble_artifacts_v1 "
    "ORDER BY updated_at DESC, legacy_rowid ASC LIMIT 100"
)

ACTIVE8_ENSEMBLE_LATEST_VALIDATION_ATTEMPT_PG_SQL = """
    SELECT attempt_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version,
           source_manifest_checksum, observation_artifact_set_checksum, validation_decision,
           validation_json, receipt_json, receipt_checksum, production_effect, created_at
      FROM learning.active8_ensemble_validation_attempts_v1
     ORDER BY knowledge_cutoff_date DESC, created_at DESC, attempt_id DESC
     LIMIT 2
"""

ACTIVE8_ENSEMBLE_SERVING_BUNDLE_PG_SQL = """
    SELECT p.artifact_id, p.cohort_id, p.payload_checksum, p.base_artifact_set_checksum,
           p.promoted_at, p.promotion_evidence_json,
           a.training_run_id, a.state, a.production_effect, a.validation_decision, a.payload_json
      FROM learning.active8_ensemble_pointer_v1 AS p
      JOIN learning.active8_ensemble_artifacts_v1 AS a ON a.artifact_id = p.artifact_id
     WHERE p.singleton_id = 1
     LIMIT 2
"""

ACTIVE8_ENSEMBLE_ARTIFACT_BY_IDENTITY_PG_SQL = (
    f"SELECT {_ACTIVE8_ENSEMBLE_ARTIFACT_COLS} "
    "FROM learning.active8_ensemble_artifacts_v1 "
    "WHERE artifact_id = $1 AND payload_checksum = $2 AND training_run_id = $3"
)

ACTIVE8_BUNDLE_UPSERT_POINTER_ANCHOR_PG_SQL = f"""
    INSERT INTO learning.model_champion_pointers (
      model_name, champion_version, champion_artifact_id, rollback_version,
      rollback_artifact_id, promoted_at, promotion_reason, promotion_evidence_json, updated_at
    ) VALUES (
      $1, $2, $3, $4, $5, {_PG_NOW_UTC_EXPR}, $6, $7, {_PG_NOW_UTC_EXPR}
    )
    ON CONFLICT (model_name) DO UPDATE SET
      champion_version = EXCLUDED.champion_version,
      champion_artifact_id = EXCLUDED.champion_artifact_id,
      rollback_version = EXCLUDED.rollback_version,
      rollback_artifact_id = EXCLUDED.rollback_artifact_id,
      promoted_at = {_PG_NOW_UTC_EXPR},
      promotion_reason = EXCLUDED.promotion_reason,
      promotion_evidence_json = EXCLUDED.promotion_evidence_json,
      updated_at = {_PG_NOW_UTC_EXPR}
"""

ACTIVE8_BUNDLE_UPSERT_POINTER_REF_PG_SQL = f"""
    INSERT INTO learning.model_champion_pointers (
      model_name, champion_version, champion_artifact_id, rollback_version,
      rollback_artifact_id, promoted_at, promotion_reason, promotion_evidence_json, updated_at
    ) VALUES (
      $1, $2, $3, $4, $5, {_PG_NOW_UTC_EXPR}, $6,
      (SELECT promotion_evidence_json FROM learning.model_champion_pointers WHERE model_name = $7),
      {_PG_NOW_UTC_EXPR}
    )
    ON CONFLICT (model_name) DO UPDATE SET
      champion_version = EXCLUDED.champion_version,
      champion_artifact_id = EXCLUDED.champion_artifact_id,
      rollback_version = EXCLUDED.rollback_version,
      rollback_artifact_id = EXCLUDED.rollback_artifact_id,
      promoted_at = {_PG_NOW_UTC_EXPR},
      promotion_reason = EXCLUDED.promotion_reason,
      promotion_evidence_json = EXCLUDED.promotion_evidence_json,
      updated_at = {_PG_NOW_UTC_EXPR}
"""

ACTIVE8_BUNDLE_INSERT_HISTORY_REF_PG_SQL = """
    INSERT INTO learning.model_champion_history (
      event_id, model_name, version, artifact_id, effective_at,
      retired_at, source, evidence_grade, evidence_json
    ) VALUES (
      $1, $2, $3, $4, $5, NULL, 'model_champion_history', 'exact',
      (SELECT promotion_evidence_json FROM learning.model_champion_pointers WHERE model_name = $6)
    )
"""

ACTIVE8_BUNDLE_ARCHIVE_BASE_ARTIFACT_PG_SQL = f"""
    UPDATE learning.model_artifact_registry
       SET state = 'archived',
           promotion_decision = 'replaced_by_active8_bundle',
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE model_name = $1
       AND state = 'production'
       AND artifact_id <> $2
"""

ACTIVE8_BUNDLE_PROMOTE_BASE_ARTIFACT_PG_SQL = f"""
    UPDATE learning.model_artifact_registry
       SET state = 'production',
           promotion_decision = 'active8_bundle_promoted',
           approval_state = 'not_required',
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE artifact_id = $1
       AND training_run_id = $2
"""

# Reinstating an archived bundle (`reinstate=True`) keeps D1's extra state guard on both UPDATEs.
ACTIVE8_BUNDLE_REINSTATE_BASE_ARTIFACT_PG_SQL = f"""
    UPDATE learning.model_artifact_registry
       SET state = 'production',
           promotion_decision = 'active8_bundle_promoted',
           approval_state = 'not_required',
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE artifact_id = $1
       AND training_run_id = $2
       AND state IN ('archived', 'production')
"""

ACTIVE8_BUNDLE_REINSTATE_ENSEMBLE_PG_SQL = f"""
    UPDATE learning.active8_ensemble_artifacts_v1
       SET state = 'production',
           production_effect = 1,
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE artifact_id = $1
       AND training_run_id = $2
       AND state = 'archived'
"""

ACTIVE8_ENSEMBLE_POINTER_SINGLETON_PG_SQL = """
    SELECT singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum,
           promoted_at, promotion_reason, promotion_evidence_json
      FROM learning.active8_ensemble_pointer_v1
     WHERE singleton_id = 1
"""

ACTIVE8_ENSEMBLE_ARTIFACT_STATE_BY_ID_PG_SQL = (
    "SELECT artifact_id, state, production_effect "
    "FROM learning.active8_ensemble_artifacts_v1 WHERE artifact_id = $1"
)


def build_model_champion_pointers_by_models_pg_sql(count: int) -> str:
    if count < 1:
        raise ValueError("model_champion_pointers_by_models_empty")
    slots = ", ".join(f"${i}" for i in range(1, count + 1))
    return (
        f"SELECT {_MODEL_CHAMPION_POINTER_COLS} "
        f"FROM learning.model_champion_pointers WHERE model_name IN ({slots})"
    )


def build_active8_bundle_artifacts_by_ids_pg_sql(count: int) -> str:
    if count < 1:
        raise ValueError("active8_bundle_artifacts_by_ids_empty")
    slots = ", ".join(f"${i}" for i in range(1, count + 1))
    return (
        f"SELECT {_MODEL_ARTIFACT_REGISTRY_COLS} "
        f"FROM learning.model_artifact_registry WHERE artifact_id IN ({slots})"
    )


ACTIVE8_BUNDLE_RETIRE_HISTORY_PG_SQL = """
    UPDATE learning.model_champion_history
       SET retired_at = $1
     WHERE model_name = $2
       AND retired_at IS NULL
"""

ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL = f"""
    INSERT INTO learning.active8_ensemble_pointer_v1 (
      singleton_id, artifact_id, cohort_id, payload_checksum,
      base_artifact_set_checksum, promoted_at, promotion_reason, promotion_evidence_json
    ) VALUES (
      1, $1, $2, $3, $4, {_PG_NOW_UTC_EXPR}, $5,
      (SELECT promotion_evidence_json FROM learning.model_champion_pointers WHERE model_name = $6)
    )
    ON CONFLICT (singleton_id) DO UPDATE SET
      artifact_id = EXCLUDED.artifact_id,
      cohort_id = EXCLUDED.cohort_id,
      payload_checksum = EXCLUDED.payload_checksum,
      base_artifact_set_checksum = EXCLUDED.base_artifact_set_checksum,
      promoted_at = {_PG_NOW_UTC_EXPR},
      promotion_reason = EXCLUDED.promotion_reason,
      promotion_evidence_json = EXCLUDED.promotion_evidence_json
"""

ACTIVE8_BUNDLE_ARCHIVE_PRIOR_ENSEMBLE_PG_SQL = f"""
    UPDATE learning.active8_ensemble_artifacts_v1
       SET state = 'archived',
           production_effect = 0,
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE state = 'production'
       AND artifact_id <> $1
"""

ACTIVE8_BUNDLE_PROMOTE_ENSEMBLE_PG_SQL = f"""
    UPDATE learning.active8_ensemble_artifacts_v1
       SET state = 'production',
           production_effect = 1,
           updated_at = {_PG_NOW_UTC_EXPR}
     WHERE artifact_id = $1
       AND training_run_id = $2
       AND state IN ('candidate', 'production')
"""


def build_active8_bundle_base_readback_pg_sql(count: int) -> str:
    if count < 1:
        raise ValueError("active8_bundle_base_readback_empty")
    slots = ", ".join(f"${i}" for i in range(2, count + 2))
    return f"""
        SELECT p.model_name, p.champion_artifact_id, p.champion_version,
               p.promotion_evidence_json, r.training_run_id, r.state, r.version, r.checksum,
               (SELECT COUNT(*) FROM learning.model_champion_history AS h
                 WHERE h.model_name = p.model_name AND h.retired_at IS NULL) AS active_history_count,
               (SELECT COUNT(*) FROM learning.model_champion_history AS h
                 WHERE h.model_name = p.model_name AND h.retired_at IS NULL
                   AND h.artifact_id = p.champion_artifact_id AND h.version = p.champion_version
                   AND h.evidence_json = p.promotion_evidence_json AND h.effective_at = $1
                   AND h.evidence_grade = 'exact' AND h.source = 'model_champion_history') AS exact_history_count
          FROM learning.model_champion_pointers AS p
          JOIN learning.model_artifact_registry AS r ON r.artifact_id = p.champion_artifact_id
         WHERE p.model_name IN ({slots})
    """


ACTIVE8_BUNDLE_ENSEMBLE_READBACK_PG_SQL = """
    SELECT p.artifact_id, p.payload_checksum, p.base_artifact_set_checksum,
           p.cohort_id, p.promotion_evidence_json,
           a.training_run_id, a.state, a.production_effect, a.payload_json, a.validation_decision
      FROM learning.active8_ensemble_pointer_v1 AS p
      JOIN learning.active8_ensemble_artifacts_v1 AS a ON a.artifact_id = p.artifact_id
     WHERE p.singleton_id = 1
"""


# ── Card #954 (P1 learning Batch 954-ng-2): Unified Champion Promotion Lock Order (additive; D1 unchanged) ──
#
# Card #954 closure Item 2: unifies single-model promotion (`promote_artifact_to_champion`) and atomic
# Active-8 bundle promotion (`run_active8_ensemble_bundle_promotion_controller`) with ALL Worker TS callers
# (`expectedReturnServingRegistry.ts`, `opbNavPublication.ts`, `opbNavRetirement.ts`,
# `strategyAtomicNavAdoption.ts`, `strategyRouteNavAdoption.ts`) under the exact same ascending `learning:*`
# advisory lock hierarchy (`pairedNavPromotionContext.ts` SSOT):
#   1. MODEL_REGISTRY_UNIFIED_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#   2. MODEL_REGISTRY_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL (`learning:active8_bundle_promotion`)
#      — acquired by BOTH bundle promotion AND single-model champion promotion so writes firing
#        `learning.data_domain_control_revisions` triggers can never deadlock against any caller holding
#        `FOR SHARE` on `active8_ensemble_pointer_v1` / `model_champion_pointers`.
#   3. MODEL_REGISTRY_UNIFIED_LOCK_OWNER_PG_SQL (`learning:model_champion_pointer:<model_name>`) in ascending
#      order across all promoted `release_models` (or `[model_name]` for single-model promotion)
#   4. MODEL_REGISTRY_UNIFIED_LOCK_JOURNAL_PG_SQL (`learning:paired_nav_daily_journal:<pair_id>`) in ascending
#      order when `nav_adoption` attaches journal frontier guards
#   5. Standalone FOR SHARE / FOR UPDATE row locks -> CAS guards -> writes
#
# Merge note with PR #905 (`954-b1`): PR #905 defines `MODEL_PROMOTION_*` / `ACTIVE8_BUNDLE_*`; the
# `MODEL_REGISTRY_UNIFIED_*` symbols below use distinct names for zero merge conflict.

MODEL_REGISTRY_UNIFIED_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

MODEL_REGISTRY_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"
)

MODEL_REGISTRY_UNIFIED_LOCK_OWNER_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:model_champion_pointer:' || $1::text, 0))"
)

MODEL_REGISTRY_UNIFIED_LOCK_JOURNAL_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"
)

MODEL_REGISTRY_UNIFIED_ROW_LOCK_ACTIVE8_POINTER_PG_SQL = """
SELECT singleton_id
  FROM learning.active8_ensemble_pointer_v1
 WHERE singleton_id = 1
   FOR UPDATE
""".strip()

MODEL_REGISTRY_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL = """
SELECT artifact_id
  FROM learning.model_artifact_registry
 WHERE model_name = $1
   AND (state = 'production' OR artifact_id = $2)
 ORDER BY artifact_id ASC
   FOR UPDATE
""".strip()

MODEL_REGISTRY_UNIFIED_ROW_LOCK_HISTORY_PG_SQL = """
SELECT event_id
  FROM learning.model_champion_history
 WHERE model_name = $1
   AND retired_at IS NULL
 ORDER BY event_id ASC
   FOR UPDATE
""".strip()


def build_model_registry_unified_lock_plan(
    *,
    model_names: list[str] | tuple[str, ...],
    journal_pair_ids: list[str] | tuple[str, ...] = (),
) -> list[tuple[str, str, list[str]]]:
    """Return ordered `(step, sql, params)` lock steps matching `pairedNavPromotionContext.ts`."""
    owners = sorted({str(m) for m in model_names if m})
    pairs = sorted({str(p) for p in journal_pair_ids if p})
    plan: list[tuple[str, str, list[str]]] = [
        ("lock_timeout", MODEL_REGISTRY_UNIFIED_LOCK_TIMEOUT_PG_SQL, []),
        ("advisory_active8_bundle", MODEL_REGISTRY_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL, []),
    ]
    for name in owners:
        plan.append((f"advisory_model_champion_pointer:{name}", MODEL_REGISTRY_UNIFIED_LOCK_OWNER_PG_SQL, [name]))
    for pair_id in pairs:
        plan.append((f"advisory_paired_nav_journal:{pair_id}", MODEL_REGISTRY_UNIFIED_LOCK_JOURNAL_PG_SQL, [pair_id]))
    return plan
