"""Strict recovery of completed OOF folds from immutable GCS artifacts."""

from __future__ import annotations

import copy
import hashlib
import io
import json
from typing import Any

import numpy as np

from .model_validation import rank_ic
from .oof_forward_source_contract import assess_fold_forward_sources
from .oof_lineage import OOF_PREDICTION_SCHEMA_VERSION, OOF_TARGET_SEMANTIC_VERSION


TREE_MODELS = {"XGBoost", "ExtraTrees", "LightGBM"}
_TREE_RECOVERY_EXTENSIONS: dict[str, tuple[str, ...]] = {
    "LightGBM": ("txt", "joblib"),
    "ExtraTrees": ("npz", "joblib"),
    "XGBoost": ("joblib",),
}
SEQUENCE_MODELS = {"PatchTST", "iTransformer"}
OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION = "active8-oof-fold-model-evidence-v1"
OOF_FOLD_COMPLETION_RECORD_SCHEMA_VERSION = "active8-oof-fold-completion-record-v1"
# Challengers whose base family emits per-fold `metadata_path` consumed by full-fit median epochs
# (`ml-controller/services/r33_full_fit_epochs.py:MEDIAN_EPOCH_FULL_FIT_FAMILIES`).
CHALLENGER_METADATA_FAMILIES = frozenset({"ModernNCA", "MASTER"})
MODEL_SLUGS = {
    "XGBoost": "xgboost",
    "ExtraTrees": "extratrees",
    "LightGBM": "lightgbm",
    "TabM": "tabm",
    "GNN": "gnn",
    "DLinear": "dlinear",
    "PatchTST": "patchtst",
    "iTransformer": "itransformer",
}
# TimeXer and ALSTM folds are recoverable only under the R33 attestation (non-R33 rosters with
# TimeXer keep the old behaviour: no recovery; ALSTM exists only in R33 rosters).
ALL_SLUGS = {**MODEL_SLUGS, "TimeXer": "timexer", "ALSTM": "alstm", "ModernNCA": "modernnca", "MASTER": "master"}
DENSE_SEQUENCE_MODELS = {*SEQUENCE_MODELS, "TimeXer"}
R33_PURGE_HORIZON = 5


class _UnattestedFold(ValueError):
    """A fold artifact without the full R33 attestation: re-run the window, never recover it."""


def r33_attestation_failure(artifact_metadata: dict[str, Any], *, model_name: str, window: dict[str, Any],
                            producer_source_sha: str, feature_semantic_version: str) -> str | None:
    split = artifact_metadata.get("split_metadata")
    split = split if isinstance(split, dict) else {}
    if not producer_source_sha or artifact_metadata.get("producer_source_sha") != producer_source_sha:
        return "producer_source_sha"
    if not feature_semantic_version or artifact_metadata.get("feature_semantic_version") != feature_semantic_version:
        return "feature_semantic_version"
    known_max = split.get("train_label_known_max") or split.get("training_label_known_max")
    if not known_max or str(known_max)[:10] >= str(window["test_start"]):
        return "train_label_known_max"
    if model_name in DENSE_SEQUENCE_MODELS:
        if split.get("purge_horizon") != R33_PURGE_HORIZON or split.get("refit_inside_test") is not False:
            return "purge_horizon"
    elif split.get("method") != "walk_forward_explicit_label_purged":
        return "purge_method"
    if model_name in SEQUENCE_MODELS and (split.get("nf_require_complete_horizon") is not True
                                          or not isinstance(split.get("evaluation_row_accounting"), dict)):
        return "nf_require_complete_horizon"
    if model_name == "GNN":
        n_seeds = split.get("n_seeds")
        if isinstance(n_seeds, bool) or n_seeds != 3:
            return "gnn_n_seeds"
    return None


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _normalize_sha256(value: object) -> str:
    raw = str(value or "").strip().lower()
    return raw[7:] if raw.startswith("sha256:") else raw


def _load_bytes(bucket: Any, path: str) -> bytes:
    blob = bucket.blob(path)
    if not blob.exists():
        raise FileNotFoundError(path)
    return blob.download_as_bytes()


def _load_json(bucket: Any, path: str) -> dict[str, Any]:
    return json.loads(_load_bytes(bucket, path).decode("utf-8").lstrip("\ufeff"))


def _canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _fold_evidence_path(prep_prefix: str, cohort_id: str, fold_id: str, model_name: str) -> str:
    return (
        f"{prep_prefix.rstrip('/')}/oof/{cohort_id}/{fold_id}/"
        f"{ALL_SLUGS[model_name]}.evidence.json"
    )


def _model_metadata_path(prep_prefix: str, model_name: str, version: str) -> str:
    slug = ALL_SLUGS[model_name]
    if model_name in TREE_MODELS:
        return f"{prep_prefix}/frozen_models/{slug}/metadata_{version}.json"
    return f"universal/{slug}/metadata_{version}.json"


def _model_cpcv(metadata: dict[str, Any]) -> dict[str, Any]:
    direct = metadata.get("model_cpcv")
    if isinstance(direct, dict):
        return direct
    selection = metadata.get("selection_evidence")
    if isinstance(selection, dict) and isinstance(selection.get("model_cpcv"), dict):
        return selection["model_cpcv"]
    raise ValueError("oof_artifact_recovery_model_cpcv_missing")


def _coverage_contract(cpcv: dict[str, Any]) -> dict[str, Any]:
    raw = cpcv.get("coverage_gate_value")
    semantics = str(cpcv.get("coverage_gate_semantics") or "").strip()
    if raw is None:
        raw = cpcv.get("coverage_mean")
        semantics = semantics or "coverage_mean"
    try:
        coverage = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError("oof_artifact_recovery_coverage_invalid") from exc
    policy = cpcv.get("policy") if isinstance(cpcv.get("policy"), dict) else {}
    coverage_mode = str(policy.get("coverage_mode") or cpcv.get("coverage_mode") or "").strip()
    if (
        not np.isfinite(coverage)
        or coverage < 0.0
        or coverage > 1.0
        or not semantics
        or semantics == "unspecified"
        or not coverage_mode
    ):
        raise ValueError("oof_artifact_recovery_coverage_contract_incomplete")
    return {
        "coverage": coverage,
        "coverage_gate_semantics": semantics,
        "coverage_mode": coverage_mode,
    }


def _verify_model_source(
    bucket: Any,
    *,
    prep_prefix: str,
    cohort_id: str,
    fold_id: str,
    model_name: str,
    version: str,
    oof_path: str,
    oof_checksum: str,
) -> tuple[dict[str, Any], str, str, str]:
    slug = ALL_SLUGS[model_name]
    metadata_path = _model_metadata_path(prep_prefix, model_name, version)
    if model_name == "TimeXer" or (model_name in SEQUENCE_MODELS and not bucket.blob(metadata_path).exists()):
        evidence_path = _fold_evidence_path(prep_prefix, cohort_id, fold_id, model_name)
        evidence = _load_json(bucket, evidence_path)
        stored_checksum = _normalize_sha256(evidence.pop("evidence_checksum", ""))
        actual_checksum = _sha256(_canonical_json_bytes(evidence))
        expected = {
            "schema_version": OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION,
            "generation_mode": "purged_oof",
            "cohort_id": cohort_id,
            "fold_id": fold_id,
            "model_name": model_name,
            "version": version,
            "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
            "oof_artifact": oof_path,
            "oof_artifact_checksum": oof_checksum,
        }
        if stored_checksum != actual_checksum:
            raise ValueError(f"oof_artifact_recovery_evidence_checksum_mismatch:{model_name}")
        for key, value in expected.items():
            if evidence.get(key) != value:
                raise ValueError(f"oof_artifact_recovery_evidence_mismatch:{model_name}:{key}")
        _coverage_contract(_model_cpcv(evidence))
        if model_name != "TimeXer":
            return evidence, "", evidence_path, ""
        # TimeXer evidence also pins the content-addressed checkpoint it was scored with.
        checkpoint_metadata_path = str(evidence.get("model_metadata_path") or "")
        checkpoint = _load_json(bucket, checkpoint_metadata_path)
        artifact_path = str(checkpoint.get("artifact_path") or "")
        expected_checksum = _normalize_sha256(checkpoint.get("checksum"))
        if (checkpoint.get("model_name") != model_name or checkpoint.get("version") != version
                or checkpoint.get("metadata_path") != checkpoint_metadata_path
                or expected_checksum != _normalize_sha256(evidence.get("model_checksum"))
                or not artifact_path or len(expected_checksum) != 64):
            raise ValueError(f"oof_artifact_recovery_model_source_reference_invalid:{model_name}")
        if _sha256(_load_bytes(bucket, artifact_path)) != expected_checksum:
            raise ValueError(f"oof_artifact_recovery_model_source_checksum_mismatch:{model_name}")
        return {**evidence, "checkpoint_metadata": checkpoint}, artifact_path, checkpoint_metadata_path, expected_checksum
    metadata = _load_json(bucket, metadata_path)
    stored_version = str(metadata.get("version") or metadata.get("model_pool_version") or "")
    stored_model = str(metadata.get("model_name") or model_name)
    if stored_version != version:
        raise ValueError(f"oof_artifact_recovery_model_version_mismatch:{model_name}")
    if stored_model != model_name:
        raise ValueError(f"oof_artifact_recovery_model_name_mismatch:{model_name}")
    if metadata.get("target_semantic_version") != OOF_TARGET_SEMANTIC_VERSION:
        raise ValueError(f"oof_artifact_recovery_target_semantic_mismatch:{model_name}")

    if model_name in TREE_MODELS:
        allowed_paths = tuple(
            f"{prep_prefix}/frozen_models/{slug}/{version}.{ext}"
            for ext in _TREE_RECOVERY_EXTENSIONS[model_name]
        )
        declared_path = str(metadata.get("artifact_path") or "").strip()
        if declared_path:
            if declared_path not in allowed_paths:
                raise ValueError(f"oof_artifact_recovery_model_source_reference_invalid:{model_name}")
            artifact_path = declared_path
        else:
            artifact_path = next(
                (candidate for candidate in allowed_paths if bucket.blob(candidate).exists()),
                allowed_paths[0],
            )
        expected_checksum = _normalize_sha256(metadata.get("artifact_checksum"))
    else:
        artifact_path = str(metadata.get("artifact_path") or "")
        expected_checksum = _normalize_sha256(metadata.get("checksum"))
    if not artifact_path or len(expected_checksum) != 64:
        raise ValueError(f"oof_artifact_recovery_model_source_reference_invalid:{model_name}")
    if _sha256(_load_bytes(bucket, artifact_path)) != expected_checksum:
        raise ValueError(f"oof_artifact_recovery_model_source_checksum_mismatch:{model_name}")
    return metadata, artifact_path, metadata_path, expected_checksum


def _recover_model_metric(
    bucket: Any,
    *,
    prep_prefix: str,
    cohort_id: str,
    fold_id: str,
    model_name: str,
    window: dict[str, Any],
    r33_lineage: dict[str, str] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], str, str, str]:
    version = f"{cohort_id}-{fold_id}"
    oof_path = f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{ALL_SLUGS[model_name]}.npz"
    from .oof_npz_safe import load_oof_npz

    raw = _load_bytes(bucket, oof_path)
    artifact_checksum = _sha256(raw)
    artifact = load_oof_npz(raw, legacy=True)
    required = {
        "metadata", "rank_scores", "targets", "dates", "symbols", "markets",
        "label_known_dates",
    }
    missing = sorted(required - set(artifact))
    if missing:
        raise ValueError(
            f"oof_artifact_recovery_arrays_missing:{fold_id}:{model_name}:{','.join(missing)}"
        )
    artifact_metadata = json.loads(str(artifact["metadata"].item()))
    expected = {
        "schema_version": OOF_PREDICTION_SCHEMA_VERSION,
        "generation_mode": "purged_oof",
        "cohort_id": cohort_id,
        "fold_id": fold_id,
        "model_name": model_name,
        "artifact_version": version,
        "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
    }
    for key, value in expected.items():
        if artifact_metadata.get(key) != value:
            raise ValueError(
                f"oof_artifact_recovery_metadata_mismatch:{fold_id}:{model_name}:{key}"
            )
    if r33_lineage is not None:
        failure = r33_attestation_failure(artifact_metadata, model_name=model_name, window=window, **r33_lineage)
        if failure:
            raise _UnattestedFold(f"oof_artifact_recovery_r33_unattested:{fold_id}:{model_name}:{failure}")
    split = artifact_metadata.get("split_metadata")
    split = split if isinstance(split, dict) else {}
    requested_train_range = list(
        split.get("requested_train_range")
        or split.get("train_range")
        or [split.get("train_start"), split.get("train_end")]
    )
    test_range = list(
        split.get("test_range")
        or split.get("validation_range")
        or [split.get("test_start"), split.get("test_end")]
    )
    if (
        requested_train_range != [str(window["train_start"]), str(window["train_end"])]
        or test_range != [str(window["test_start"]), str(window["test_end"])]
    ):
        raise ValueError(f"oof_artifact_recovery_split_mismatch:{fold_id}:{model_name}")

    ranks = np.asarray(artifact["rank_scores"], dtype=float).reshape(-1)
    targets = np.asarray(artifact["targets"], dtype=float).reshape(-1)
    dates = np.asarray(artifact["dates"], dtype=str).reshape(-1)
    known_dates = np.asarray(artifact["label_known_dates"], dtype=str).reshape(-1)
    if not len(ranks) or len(ranks) != len(targets) or len(dates) != len(ranks):
        raise ValueError(f"oof_artifact_recovery_row_count_invalid:{fold_id}:{model_name}")
    if np.any(known_dates <= dates):
        raise ValueError(f"oof_artifact_recovery_lookahead_contract_invalid:{fold_id}:{model_name}")
    if min(dates.tolist()) < str(window["test_start"]) or max(dates.tolist()) > str(window["test_end"]):
        raise ValueError(f"oof_artifact_recovery_test_date_out_of_range:{fold_id}:{model_name}")

    metadata, source_path, metadata_path, source_checksum = _verify_model_source(
        bucket,
        prep_prefix=prep_prefix,
        cohort_id=cohort_id,
        fold_id=fold_id,
        model_name=model_name,
        version=version,
        oof_path=oof_path,
        oof_checksum=artifact_checksum,
    )
    coverage = _coverage_contract(_model_cpcv(metadata))
    metric = {
        "status": "ready",
        "oos_ic": round(rank_ic(ranks, targets), 6),
        "test_samples": int(len(ranks)),
        "oof_artifact": oof_path,
        "artifact_checksum": artifact_checksum,
        **coverage,
    }
    return metric, metadata, source_path, metadata_path, source_checksum


def fold_completion_record_path(cohort_id: str, window_id: int) -> str:
    """Canonical GCS path for a per-fold sealed completion record (written LAST after all fold artifacts)."""
    return f"walk_forward/oof_cohorts/{cohort_id}/fold_results/w{int(window_id)}.json"


def _challenger_requires_metadata_path(alias: str) -> bool:
    """Return True iff `alias` belongs to a challenger family (ModernNCA / MASTER) that emits `metadata_path`."""
    from .alpha_model_roster import R33_CHALLENGER_BASE

    base = R33_CHALLENGER_BASE.get(str(alias or "").strip())
    if isinstance(base, (tuple, list)) and base:
        return str(base[0]).strip() in CHALLENGER_METADATA_FAMILIES
    return False


def _resolve_challenger_pairs(
    challenger_models: list[str] | None,
    challenger_slots: dict[str, dict[str, Any]] | None,
) -> list[tuple[str, str]] | None:
    """Resolve `[(slot_name, alias), ...]` or return None if an unknown challenger slot is encountered."""
    if not challenger_models:
        return []
    slots_map = challenger_slots or {}
    pairs: list[tuple[str, str]] = []
    for slot_name in challenger_models:
        slot_spec = slots_map.get(slot_name) or {}
        alias = str((slot_spec.get("payload_config") or {}).get("oof_model_alias") or "").strip()
        if not alias:
            from .alpha_model_roster import R33_CHALLENGER_SLOTS
            alias = str(R33_CHALLENGER_SLOTS.get(slot_name) or "").strip()
        if not alias:
            return None
        pairs.append((str(slot_name), alias))
    return pairs


def _collect_fold_artifacts_manifest(
    bucket: Any,
    *,
    fold_result: dict[str, Any],
    models: list[str],
    challenger_pairs: list[tuple[str, str]],
    prep_prefix: str,
    cohort_id: str,
    fold_id: str,
) -> dict[str, str]:
    """Collect and SHA-256 hash EVERY artifact belonging to a completed fold (base models + challengers).

    Fails closed (raises ValueError / FileNotFoundError) if any required OOF `.npz`, model weights,
    metadata, dense sequence evidence, or MASTER/ModernNCA challenger metadata is missing or invalid.
    Never probes `universal/<tree>/metadata_*.json` for models that do not emit `metadata_path`.
    """
    artifacts: dict[str, str] = {}

    def _pin(path: str, *, expected_sha: str | None = None) -> bytes:
        norm = str(path or "").strip()
        if not norm:
            raise ValueError("fold_seal_artifact_path_empty")
        raw = _load_bytes(bucket, norm)
        digest = _sha256(raw)
        if expected_sha is not None:
            norm_exp = _normalize_sha256(expected_sha)
            if len(norm_exp) != 64 or digest != norm_exp:
                raise ValueError(f"fold_seal_artifact_checksum_mismatch:{norm}")
        artifacts[norm] = digest
        return raw

    model_metrics = fold_result.get("model_metrics")
    if not isinstance(model_metrics, dict):
        raise ValueError(f"fold_seal_model_metrics_missing:{fold_id}")
    tree_regs = ((fold_result.get("tree_result") or {}).get("artifact_registrations") or {})

    for model_name in models:
        metric = model_metrics.get(model_name)
        if not isinstance(metric, dict) or metric.get("status") != "ready":
            raise ValueError(f"fold_seal_model_not_ready:{fold_id}:{model_name}")
        oof_path = str(metric.get("oof_artifact") or "").strip()
        _pin(oof_path, expected_sha=metric.get("artifact_checksum"))

        if model_name in TREE_MODELS:
            reg = tree_regs.get(model_name) if isinstance(tree_regs, dict) else None
            if not isinstance(reg, dict):
                raise ValueError(f"fold_seal_tree_registration_missing:{fold_id}:{model_name}")
            _pin(str(reg.get("gcs_path") or ""), expected_sha=reg.get("checksum"))
            _pin(str(reg.get("metadata_path") or ""))
        elif model_name == "TimeXer":
            ev_path = _fold_evidence_path(prep_prefix, cohort_id, fold_id, model_name)
            _pin(ev_path)
            res = fold_result.get("TimeXer_result")
            if not isinstance(res, dict):
                raise ValueError(f"fold_seal_timexer_result_missing:{fold_id}")
            saved = res.get("saved") if isinstance(res.get("saved"), dict) else {}  # timexer_job.run nests checkpoint identity
            _pin(str(saved.get("weights_path") or ""), expected_sha=saved.get("checksum"))
            _pin(str(saved.get("metadata_path") or ""))
        elif model_name in SEQUENCE_MODELS:
            ev_path = _fold_evidence_path(prep_prefix, cohort_id, fold_id, model_name)
            res = fold_result.get(f"{model_name}_result")
            if not isinstance(res, dict):
                raise ValueError(f"fold_seal_sequence_result_missing:{fold_id}:{model_name}")
            res_meta_path = str(res.get("metadata_path") or "").strip()
            res_art_path = str(res.get("artifact_path") or "").strip()
            if bucket.blob(ev_path).exists():
                _pin(ev_path)
            elif res_meta_path:
                _pin(res_meta_path)
            else:
                raise ValueError(f"fold_seal_sequence_evidence_missing:{fold_id}:{model_name}")
            if res_meta_path and res_meta_path not in artifacts:
                _pin(res_meta_path)
            fold_model_artifact = res.get("fold_model_artifact")
            if isinstance(fold_model_artifact, dict):
                _pin(
                    str(fold_model_artifact.get("path") or ""),
                    expected_sha=fold_model_artifact.get("checksum"),
                )
            elif res_art_path:
                _pin(res_art_path, expected_sha=res.get("checksum"))
            else:
                raise ValueError(f"fold_seal_sequence_model_artifact_missing:{fold_id}:{model_name}")
            asof_artifact = res.get("asof_prediction_artifact")
            if isinstance(asof_artifact, dict) and str(asof_artifact.get("path") or "").strip():
                _pin(str(asof_artifact["path"]))
        else:
            res = fold_result.get(f"{model_name}_result")
            if not isinstance(res, dict):
                raise ValueError(f"fold_seal_family_result_missing:{fold_id}:{model_name}")
            saved = res.get("saved") if isinstance(res.get("saved"), dict) else {}  # DLinear nests checkpoint identity under saved
            _pin(
                str(res.get("artifact_path") or saved.get("weights_path") or ""),
                expected_sha=res.get("checksum") or saved.get("checksum"),
            )
            _pin(str(res.get("metadata_path") or saved.get("metadata_path") or ""))

    challenger_metrics = fold_result.get("challenger_metrics") or {}
    if challenger_pairs and not isinstance(challenger_metrics, dict):
        raise ValueError(f"fold_seal_challenger_metrics_missing:{fold_id}")
    for slot_name, alias in challenger_pairs:
        ch_metric = challenger_metrics.get(slot_name)
        if not isinstance(ch_metric, dict) or ch_metric.get("status") != "ready":
            raise ValueError(f"fold_seal_challenger_not_ready:{fold_id}:{slot_name}")
        ch_oof_path = str(ch_metric.get("oof_artifact") or "").strip()
        _pin(ch_oof_path, expected_sha=ch_metric.get("artifact_checksum"))

        declared_meta_path = str(ch_metric.get("metadata_path") or "").strip()
        if _challenger_requires_metadata_path(alias):
            if not declared_meta_path:
                raise ValueError(f"fold_seal_challenger_metadata_missing:{fold_id}:{alias}")
        if declared_meta_path:
            meta_raw = _pin(declared_meta_path)
            meta_doc = json.loads(meta_raw.decode("utf-8").lstrip("\ufeff"))
            if not isinstance(meta_doc, dict):
                raise ValueError(f"fold_seal_challenger_metadata_invalid:{fold_id}:{alias}")
            ch_art_path = str(meta_doc.get("artifact_path") or "").strip()
            ch_art_sha = meta_doc.get("checksum")
            if ch_art_path:
                _pin(ch_art_path, expected_sha=ch_art_sha if ch_art_sha else None)

    return dict(sorted(artifacts.items()))


def write_sealed_fold_completion_record(
    bucket: Any,
    *,
    fold_result: dict[str, Any],
    window: dict[str, Any],
    models: list[str],
    challenger_models: list[str] | None,
    challenger_slots: dict[str, dict[str, Any]] | None,
    cohort_id: str,
    prep_prefix: str,
    prep_manifest_checksum: str,
    sequence_prefix: str,
    sequence_manifest_checksum: str,
    producer_source_sha: str,
    feature_semantic_version: str,
) -> dict[str, Any]:
    """Seal a completed fold by writing its verbatim `fold_result` + full artifact SHA-256 manifest LAST.

    MUST be called only after every base model and challenger artifact for `window` has been written
    to `bucket`. Returns the written record metadata (`path`, `record_checksum`, `artifact_count`).
    """
    wid = int(window["window_id"])
    fold_id = f"w{wid}"
    if fold_result.get("oof_fold_ready") is not True:
        raise ValueError(f"fold_seal_not_ready:{fold_id}")
    challenger_pairs = _resolve_challenger_pairs(challenger_models, challenger_slots)
    if challenger_pairs is None:
        raise ValueError(f"fold_seal_unknown_challenger_slot:{fold_id}")

    # Normalize fold_result identically to manifest.json serialization so verbatim recovery matches 100%.
    canonical_fold_result = json.loads(json.dumps(fold_result, default=str))
    artifacts = _collect_fold_artifacts_manifest(
        bucket,
        fold_result=canonical_fold_result,
        models=list(models),
        challenger_pairs=challenger_pairs,
        prep_prefix=prep_prefix,
        cohort_id=cohort_id,
        fold_id=fold_id,
    )
    record: dict[str, Any] = {
        "schema_version": OOF_FOLD_COMPLETION_RECORD_SCHEMA_VERSION,
        "cohort_id": cohort_id,
        "window_id": wid,
        "fold_id": fold_id,
        "train_range": [str(window["train_start"]), str(window["train_end"])],
        "test_range": [str(window["test_start"]), str(window["test_end"])],
        "prep_prefix": prep_prefix,
        "prep_manifest_checksum": prep_manifest_checksum,
        "sequence_prefix": sequence_prefix,
        "sequence_manifest_checksum": sequence_manifest_checksum,
        "producer_source_sha": producer_source_sha,
        "feature_semantic_version": feature_semantic_version,
        "models": list(models),
        "challenger_models": [slot for slot, _alias in challenger_pairs],
        "artifacts": artifacts,
        "fold_result": canonical_fold_result,
    }
    record["record_checksum"] = _sha256(_canonical_json_bytes(record))
    record_path = fold_completion_record_path(cohort_id, wid)
    bucket.blob(record_path).upload_from_string(
        json.dumps(record, ensure_ascii=False, sort_keys=True, indent=2),
        content_type="application/json",
    )
    return {
        "path": record_path,
        "record_checksum": record["record_checksum"],
        "artifact_count": len(artifacts),
    }


def purge_incomplete_fold_artifacts(
    bucket: Any,
    *,
    cohort_id: str,
    window_id: int,
    prep_prefix: str,
    models: list[str],
    challenger_models: list[str] | None = None,
    challenger_slots: dict[str, dict[str, Any]] | None = None,
) -> list[str]:
    """Delete stale/corrupt artifacts of an incomplete fold before recomputing it (Colab fold-by-fold only).

    Prevents `save_oof_prediction_artifact` from colliding (`oof_prediction_artifact_immutable_conflict`)
    with truncated or old-SHA `.npz` files left over from a prior interrupted run, and ensures recomputed
    folds write fresh artifacts cleanly. Never probes paths outside writable prefixes (tree models only
    check `<prep_prefix>/frozen_models/` and `<prep_prefix>/oof/`).
    """
    fold_id = f"w{int(window_id)}"
    version = f"{cohort_id}-{fold_id}"
    candidates: list[str] = []

    record_path = fold_completion_record_path(cohort_id, window_id)
    candidates.append(record_path)
    try:
        if bucket.blob(record_path).exists():
            rec = json.loads(_load_bytes(bucket, record_path).decode("utf-8").lstrip("\ufeff"))
            if isinstance(rec, dict) and isinstance(rec.get("artifacts"), dict):
                candidates.extend(str(p) for p in rec["artifacts"].keys() if str(p or "").strip())
    except Exception:  # noqa: BLE001 - corrupt record is itself purged below
        pass

    for model_name in models:
        slug = ALL_SLUGS.get(model_name)
        if not slug:
            continue
        candidates.append(f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.npz")
        if model_name in DENSE_SEQUENCE_MODELS:
            ev_path = _fold_evidence_path(prep_prefix, cohort_id, fold_id, model_name)
            candidates.append(ev_path)
            if model_name in SEQUENCE_MODELS:
                asof_path = f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.asof-predictions.json"
                candidates.append(asof_path)
                try:
                    if bucket.blob(asof_path).exists():
                        asof_doc = json.loads(_load_bytes(bucket, asof_path).decode("utf-8").lstrip("\ufeff"))
                        model_ref = (asof_doc or {}).get("model")
                        if isinstance(model_ref, dict) and str(model_ref.get("path") or "").strip():
                            candidates.append(str(model_ref["path"]).strip())
                except Exception:  # noqa: BLE001
                    pass
            if model_name == "TimeXer":
                try:
                    if bucket.blob(ev_path).exists():
                        ev = json.loads(_load_bytes(bucket, ev_path).decode("utf-8").lstrip("\ufeff"))
                        ckpt_meta_path = str((ev or {}).get("model_metadata_path") or "").strip()
                        if ckpt_meta_path:
                            candidates.append(ckpt_meta_path)
                            if bucket.blob(ckpt_meta_path).exists():
                                ckpt_meta = json.loads(_load_bytes(bucket, ckpt_meta_path).decode("utf-8").lstrip("\ufeff"))
                                ckpt_art = str((ckpt_meta or {}).get("artifact_path") or "").strip()
                                if ckpt_art:
                                    candidates.append(ckpt_art)
                except Exception:  # noqa: BLE001
                    pass
        if model_name in TREE_MODELS:
            candidates.append(f"{prep_prefix}/frozen_models/{slug}/metadata_{version}.json")
            for ext in _TREE_RECOVERY_EXTENSIONS[model_name]:
                candidates.append(f"{prep_prefix}/frozen_models/{slug}/{version}.{ext}")
        elif model_name != "TimeXer":
            meta_path = f"universal/{slug}/metadata_{version}.json"
            candidates.append(meta_path)
            try:
                if bucket.blob(meta_path).exists():
                    meta_doc = json.loads(_load_bytes(bucket, meta_path).decode("utf-8").lstrip("\ufeff"))
                    art_path = str((meta_doc or {}).get("artifact_path") or "").strip()
                    if art_path:
                        candidates.append(art_path)
            except Exception:  # noqa: BLE001
                pass

    challenger_pairs = _resolve_challenger_pairs(challenger_models, challenger_slots) or []
    for _slot_name, alias in challenger_pairs:
        slug = alias.lower()
        ch_version = f"{cohort_id}-{fold_id}-{slug}"
        candidates.append(f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.npz")
        if _challenger_requires_metadata_path(alias):
            ch_meta_path = f"universal/{slug}/metadata_{ch_version}.json"
            candidates.append(ch_meta_path)
            candidates.append(f"universal/{slug}/{ch_version}.pt")
            try:
                if bucket.blob(ch_meta_path).exists():
                    ch_meta = json.loads(_load_bytes(bucket, ch_meta_path).decode("utf-8").lstrip("\ufeff"))
                    ch_art = str((ch_meta or {}).get("artifact_path") or "").strip()
                    if ch_art:
                        candidates.append(ch_art)
            except Exception:  # noqa: BLE001
                pass

    deleted: list[str] = []
    for rel in dict.fromkeys(candidates):
        try:
            blob = bucket.blob(rel)
            if blob.exists():
                blob.delete()
                deleted.append(rel)
        except Exception:  # noqa: BLE001 - best-effort cleanup of stale artifacts
            continue
    return deleted


def _recover_challenger_metric(
    bucket: Any,
    *,
    prep_prefix: str,
    cohort_id: str,
    fold_id: str,
    alias: str,
    window: dict[str, Any],
    r33_lineage: dict[str, str] | None = None,
    declared_metadata_path: str | None = None,
) -> dict[str, Any]:
    """Verify one challenger fold OOF artifact (strict lineage + split + checksum).

    Must-Fix 1 & Suggestion 3: NEVER probe `universal/<tree_model>/metadata_*.json` on models that do
    not emit `metadata_path`. Only verify `metadata_path` for MASTER / ModernNCA challengers (or an
    explicitly declared `declared_metadata_path`), and fail if a MASTER / ModernNCA challenger lacks it.
    """
    slug = str(alias).strip().lower()
    version = f"{cohort_id}-{fold_id}-{slug}"
    oof_path = f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.npz"
    from .oof_npz_safe import load_oof_npz

    raw = _load_bytes(bucket, oof_path)
    artifact_checksum = _sha256(raw)
    artifact = load_oof_npz(raw, legacy=True)
    required = {
        "metadata", "rank_scores", "targets", "dates", "symbols", "markets",
        "label_known_dates",
    }
    missing = sorted(required - set(artifact))
    if missing:
        raise ValueError(
            f"oof_artifact_recovery_arrays_missing:{fold_id}:{alias}:{','.join(missing)}"
        )
    artifact_metadata = json.loads(str(artifact["metadata"].item()))
    expected = {
        "schema_version": OOF_PREDICTION_SCHEMA_VERSION,
        "generation_mode": "purged_oof",
        "cohort_id": cohort_id,
        "fold_id": fold_id,
        "model_name": alias,
        "artifact_version": version,
        "target_semantic_version": OOF_TARGET_SEMANTIC_VERSION,
    }
    for key, value in expected.items():
        if artifact_metadata.get(key) != value:
            raise ValueError(
                f"oof_artifact_recovery_metadata_mismatch:{fold_id}:{alias}:{key}"
            )
    if r33_lineage is not None:
        failure = r33_attestation_failure(
            artifact_metadata,
            model_name=alias,
            window=window,
            **r33_lineage,
        )
        if failure:
            raise _UnattestedFold(f"oof_artifact_recovery_r33_unattested:{fold_id}:{alias}:{failure}")
    split = artifact_metadata.get("split_metadata")
    split = split if isinstance(split, dict) else {}
    requested_train_range = list(
        split.get("requested_train_range")
        or split.get("train_range")
        or [split.get("train_start"), split.get("train_end")]
    )
    test_range = list(
        split.get("test_range")
        or split.get("validation_range")
        or [split.get("test_start"), split.get("test_end")]
    )
    if (
        requested_train_range != [str(window["train_start"]), str(window["train_end"])]
        or test_range != [str(window["test_start"]), str(window["test_end"])]
    ):
        raise ValueError(f"oof_artifact_recovery_split_mismatch:{fold_id}:{alias}")

    ranks = np.asarray(artifact["rank_scores"], dtype=float).reshape(-1)
    targets = np.asarray(artifact["targets"], dtype=float).reshape(-1)
    dates = np.asarray(artifact["dates"], dtype=str).reshape(-1)
    known_dates = np.asarray(artifact["label_known_dates"], dtype=str).reshape(-1)
    if not len(ranks) or len(ranks) != len(targets) or len(dates) != len(ranks):
        raise ValueError(f"oof_artifact_recovery_row_count_invalid:{fold_id}:{alias}")
    if np.any(known_dates <= dates):
        raise ValueError(f"oof_artifact_recovery_lookahead_contract_invalid:{fold_id}:{alias}")
    if min(dates.tolist()) < str(window["test_start"]) or max(dates.tolist()) > str(window["test_end"]):
        raise ValueError(f"oof_artifact_recovery_test_date_out_of_range:{fold_id}:{alias}")

    metric: dict[str, Any] = {
        "status": "ready",
        "oos_ic": round(rank_ic(ranks, targets), 6),
        "oof_artifact": oof_path,
        "artifact_checksum": artifact_checksum,
        "model": alias,
    }
    requires_meta = _challenger_requires_metadata_path(alias)
    meta_path = str(declared_metadata_path or "").strip()
    if requires_meta and not meta_path:
        raise ValueError(f"oof_artifact_recovery_challenger_metadata_missing:{fold_id}:{alias}")
    if meta_path:
        meta_doc = _load_json(bucket, meta_path)
        if not isinstance(meta_doc, dict):
            raise ValueError(f"oof_artifact_recovery_challenger_metadata_invalid:{fold_id}:{alias}")
        stored_name = str(meta_doc.get("model_name") or alias)
        if stored_name != alias:
            raise ValueError(f"oof_artifact_recovery_challenger_model_name_mismatch:{fold_id}:{alias}")
        ch_art_path = str(meta_doc.get("artifact_path") or "").strip()
        ch_art_sha = _normalize_sha256(meta_doc.get("checksum"))
        if ch_art_path:
            raw_art = _load_bytes(bucket, ch_art_path)
            if ch_art_sha and _sha256(raw_art) != ch_art_sha:
                raise ValueError(f"oof_artifact_recovery_challenger_source_checksum_mismatch:{fold_id}:{alias}")
        metric["metadata_path"] = meta_path
    return metric


def _try_recover_sealed_fold(
    *,
    bucket: Any,
    window: dict[str, Any],
    models: list[str],
    req_challenger_pairs: list[tuple[str, str]],
    cohort_id: str,
    prep_prefix: str,
    prep_manifest_checksum: str,
    sequence_prefix: str,
    sequence_manifest_checksum: str,
    model_coverage: dict[str, Any],
    r33_lineage: dict[str, str] | None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Verify a per-fold sealed completion record and every artifact it lists, returning verbatim `fold_result`.

    Never raises: any missing/corrupt record, checksum mismatch, missing weight/metadata, truncated npz,
    wrong-host mismatch, or unattested lineage returns `(None, exact_reason)` so ONLY this fold recomputes.
    """
    window_id = int(window["window_id"])
    fold_id = f"w{window_id}"
    record_path = fold_completion_record_path(cohort_id, window_id)
    try:
        if not bucket.blob(record_path).exists():
            return None, f"fold_completion_record_missing:{record_path}"
        record_raw = _load_bytes(bucket, record_path)
        record = json.loads(record_raw.decode("utf-8").lstrip("\ufeff"))
    except Exception as exc:  # noqa: BLE001
        return None, f"fold_completion_record_unreadable:{type(exc).__name__}:{exc}"

    if not isinstance(record, dict):
        return None, "fold_completion_record_not_dict"

    stored_checksum = _normalize_sha256(record.get("record_checksum"))
    unsigned = {k: v for k, v in record.items() if k != "record_checksum"}
    if len(stored_checksum) != 64 or stored_checksum != _sha256(_canonical_json_bytes(unsigned)):
        return None, "fold_completion_record_checksum_mismatch"

    expected_header = {
        "schema_version": OOF_FOLD_COMPLETION_RECORD_SCHEMA_VERSION,
        "cohort_id": cohort_id,
        "window_id": window_id,
        "fold_id": fold_id,
        "train_range": [str(window["train_start"]), str(window["train_end"])],
        "test_range": [str(window["test_start"]), str(window["test_end"])],
        "prep_prefix": prep_prefix,
        "prep_manifest_checksum": prep_manifest_checksum,
        "sequence_prefix": sequence_prefix,
        "sequence_manifest_checksum": sequence_manifest_checksum,
        "models": list(models),
        "challenger_models": [slot for slot, _alias in req_challenger_pairs],
    }
    for key, exp_val in expected_header.items():
        if record.get(key) != exp_val:
            return None, f"fold_completion_record_mismatch:{key}"
    if r33_lineage is not None:
        if record.get("producer_source_sha") != r33_lineage["producer_source_sha"]:
            return None, "fold_completion_record_mismatch:producer_source_sha"
        if record.get("feature_semantic_version") != r33_lineage["feature_semantic_version"]:
            return None, "fold_completion_record_mismatch:feature_semantic_version"

    artifacts = record.get("artifacts")
    fold_result = record.get("fold_result")
    if not isinstance(artifacts, dict) or not artifacts:
        return None, "fold_completion_record_artifacts_missing"
    if not isinstance(fold_result, dict):
        return None, "fold_completion_record_fold_result_missing"

    if (
        fold_result.get("oof_fold_ready") is not True
        or int(fold_result.get("window_id", -1)) != window_id
        or fold_result.get("train_range") != expected_header["train_range"]
        or fold_result.get("test_range") != expected_header["test_range"]
        or fold_result.get("model_coverage") != model_coverage
        or fold_result.get("source_prep_gcs_prefix") != prep_prefix
        or fold_result.get("source_prep_manifest_checksum") != prep_manifest_checksum
        or fold_result.get("source_sequence_gcs_prefix") != sequence_prefix
        or fold_result.get("source_sequence_manifest_checksum") != sequence_manifest_checksum
    ):
        return None, "fold_completion_record_fold_result_binding_mismatch"
    if r33_lineage is not None and fold_result.get("source_producer_source_sha") != r33_lineage["producer_source_sha"]:
        return None, "fold_completion_record_fold_result_producer_sha_mismatch"

    # Verify EVERY artifact listed in the completion record exists and matches its sealed SHA-256.
    for art_path, expected_sha in sorted(artifacts.items()):
        norm_sha = _normalize_sha256(expected_sha)
        if len(norm_sha) != 64:
            return None, f"fold_completion_record_invalid_artifact_sha:{art_path}"
        try:
            raw = _load_bytes(bucket, str(art_path))
        except Exception as exc:  # noqa: BLE001
            return None, f"artifact_unreadable:{art_path}:{type(exc).__name__}:{exc}"
        if _sha256(raw) != norm_sha:
            return None, f"artifact_checksum_mismatch:{art_path}"

    # Verify every base model & challenger artifact deeply (npz integrity, R33 attestation, source
    # weight/metadata cross-check, MASTER/ModernNCA metadata presence), NEVER reconstructing or
    # recomputing `fold_result` fields (`oos_ic`, `fs_result`, `hmm_result`, `attempts`, etc.).
    model_metrics = fold_result.get("model_metrics") or {}
    challenger_metrics = fold_result.get("challenger_metrics") or {}
    try:
        for model_name in models:
            declared_metric = model_metrics.get(model_name)
            if not isinstance(declared_metric, dict) or declared_metric.get("status") != "ready":
                return None, f"declared_model_not_ready:{model_name}"
            expected_oof_path = f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{ALL_SLUGS[model_name]}.npz"
            if declared_metric.get("oof_artifact") != expected_oof_path or expected_oof_path not in artifacts:
                return None, f"declared_model_oof_not_pinned:{model_name}"
            verified_metric, _meta, source_path, metadata_path, _source_sha = _recover_model_metric(
                bucket,
                prep_prefix=prep_prefix,
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=model_name,
                window=window,
                r33_lineage=r33_lineage,
            )
            if _normalize_sha256(declared_metric.get("artifact_checksum")) != verified_metric["artifact_checksum"]:
                return None, f"declared_model_oof_checksum_mismatch:{model_name}"
            if source_path and source_path not in artifacts:
                return None, f"model_source_not_pinned:{model_name}:{source_path}"
            if metadata_path and metadata_path not in artifacts:
                return None, f"model_metadata_not_pinned:{model_name}:{metadata_path}"
            if model_name in SEQUENCE_MODELS:
                seq_res = fold_result.get(f"{model_name}_result")
                fma = seq_res.get("fold_model_artifact") if isinstance(seq_res, dict) else None
                fma_path = str((fma or {}).get("path") or "").strip() if isinstance(fma, dict) else ""
                if fma_path:
                    if fma_path not in artifacts:
                        return None, f"sequence_fold_model_not_pinned:{model_name}:{fma_path}"
                    fma_sha = _normalize_sha256((fma or {}).get("checksum"))
                    if len(fma_sha) != 64 or _normalize_sha256(artifacts.get(fma_path)) != fma_sha:
                        return None, f"sequence_fold_model_checksum_mismatch:{model_name}:{fma_path}"
                elif not source_path:
                    return None, f"sequence_fold_model_missing:{model_name}"

        for slot_name, alias in req_challenger_pairs:
            declared_ch = challenger_metrics.get(slot_name)
            if not isinstance(declared_ch, dict) or declared_ch.get("status") != "ready":
                return None, f"declared_challenger_not_ready:{slot_name}"
            expected_ch_oof = f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{alias.lower()}.npz"
            if declared_ch.get("oof_artifact") != expected_ch_oof or expected_ch_oof not in artifacts:
                return None, f"declared_challenger_oof_not_pinned:{slot_name}"
            declared_meta = str(declared_ch.get("metadata_path") or "").strip()
            if _challenger_requires_metadata_path(alias):
                if not declared_meta or declared_meta not in artifacts:
                    return None, f"challenger_metadata_missing_or_unpinned:{alias}"
            verified_ch = _recover_challenger_metric(
                bucket,
                prep_prefix=prep_prefix,
                cohort_id=cohort_id,
                fold_id=fold_id,
                alias=alias,
                window=window,
                r33_lineage=r33_lineage,
                declared_metadata_path=declared_meta or None,
            )
            if _normalize_sha256(declared_ch.get("artifact_checksum")) != verified_ch["artifact_checksum"]:
                return None, f"declared_challenger_oof_checksum_mismatch:{slot_name}"

        forward = assess_fold_forward_sources(fold_result, cohort_id=cohort_id, bucket=bucket)
        if not forward.get("ready"):
            return None, f"forward_source_contract_failed:{','.join(forward.get('reasons') or ())}"
    except Exception as exc:  # noqa: BLE001
        return None, f"fold_verification_failed:{type(exc).__name__}:{exc}"

    return copy.deepcopy(fold_result), None


def recover_completed_oof_windows(
    *,
    bucket: Any,
    requested_windows: list[dict[str, Any]],
    models: list[str],
    cohort_id: str,
    prep_prefix: str,
    prep_manifest_checksum: str,
    sequence_prefix: str,
    sequence_manifest_checksum: str,
    model_coverage: dict[str, Any],
    r33_lineage: dict[str, str] | None = None,
    challenger_models: list[str] | None = None,
    challenger_slots: dict[str, dict[str, Any]] | None = None,
    require_challengers_for_recovery: bool = False,
    recovery_diagnostics: dict[int, str] | None = None,
) -> dict[int, dict[str, Any]]:
    """Recover only complete folds; partial folds remain eligible for retraining.

    With ``r33_lineage`` ({producer_source_sha, feature_semantic_version}) every family must
    carry the full R33 attestation; a window with any unattested family is re-run whole.
    When ``require_challengers_for_recovery=True`` (Colab fold-by-fold resume, Card #1066),
    each fold is recovered strictly from its sealed per-fold completion record
    (``walk_forward/oof_cohorts/<cohort_id>/fold_results/w<wid>.json``), verifying the record
    checksum, lineage, every listed artifact's SHA-256, base source contracts, and MASTER/ModernNCA
    challenger metadata. Any missing/corrupt/mismatched artifact marks ONLY that fold incomplete
    (recorded in ``recovery_diagnostics``) so it recomputes cleanly without failing preflight.
    Modal (``require_challengers_for_recovery=False``) stays 100% identical to ``origin/main``.
    """

    recovered: dict[int, dict[str, Any]] = {}
    if any(model not in (ALL_SLUGS if r33_lineage is not None else MODEL_SLUGS) for model in models):
        return recovered

    if require_challengers_for_recovery:
        req_challenger_pairs = _resolve_challenger_pairs(challenger_models, challenger_slots)
        if req_challenger_pairs is None:
            return recovered
        for window in requested_windows:
            window_id = int(window["window_id"])
            fold_result, reason = _try_recover_sealed_fold(
                bucket=bucket,
                window=window,
                models=models,
                req_challenger_pairs=req_challenger_pairs,
                cohort_id=cohort_id,
                prep_prefix=prep_prefix,
                prep_manifest_checksum=prep_manifest_checksum,
                sequence_prefix=sequence_prefix,
                sequence_manifest_checksum=sequence_manifest_checksum,
                model_coverage=model_coverage,
                r33_lineage=r33_lineage,
            )
            if fold_result is None:
                if recovery_diagnostics is not None:
                    recovery_diagnostics[window_id] = str(reason or "fold_incomplete")
                print(f"[OOFRecovery] w{window_id} incomplete ({reason}): window re-runs")
                continue
            recovered[window_id] = fold_result
        return recovered

    for window in requested_windows:
        window_id = int(window["window_id"])
        fold_id = f"w{window_id}"
        paths = [
            f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{ALL_SLUGS[model]}.npz"
            for model in models
        ]
        if not all(bucket.blob(path).exists() for path in paths):
            continue
        recovery_evidence_available = True
        for model_name in models:
            version = f"{cohort_id}-{fold_id}"
            metadata_path = _model_metadata_path(prep_prefix, model_name, version)
            if model_name != "TimeXer" and bucket.blob(metadata_path).exists():
                continue
            if model_name in DENSE_SEQUENCE_MODELS and bucket.blob(
                _fold_evidence_path(prep_prefix, cohort_id, fold_id, model_name)
            ).exists():
                continue
            recovery_evidence_available = False
            break
        if not recovery_evidence_available:
            continue

        result: dict[str, Any] = {
            "window_id": window_id,
            "train_range": [window["train_start"], window["train_end"]],
            "test_range": [window["test_start"], window["test_end"]],
            "model_metrics": {},
            "model_coverage": model_coverage,
            "source_prep_gcs_prefix": prep_prefix,
            "source_prep_manifest_checksum": prep_manifest_checksum,
            "source_sequence_gcs_prefix": sequence_prefix,
            "source_sequence_manifest_checksum": sequence_manifest_checksum,
            "recovered_from_immutable_artifacts": True,
            "fs_result": {
                "skipped": True,
                "reason": "immutable_exact_fold_artifact_recovery",
            },
        }
        if r33_lineage is not None:
            result["source_producer_source_sha"] = r33_lineage["producer_source_sha"]  # as a fresh fold declares
        tree_registrations: dict[str, Any] = {}
        try:
            recovered_models = [(model_name, *_recover_model_metric(
                bucket,
                prep_prefix=prep_prefix,
                cohort_id=cohort_id,
                fold_id=fold_id,
                model_name=model_name,
                window=window,
                r33_lineage=r33_lineage,
            )) for model_name in models]
        except _UnattestedFold as exc:
            print(f"[OOFRecovery] {exc}: window re-runs")
            continue
        for model_name, metric, metadata, source_path, metadata_path, source_checksum in recovered_models:
            result["model_metrics"][model_name] = metric
            version = f"{cohort_id}-{fold_id}"
            if model_name in TREE_MODELS:
                tree_registrations[model_name] = {
                    "status": "shadow_source",
                    "promotion_eligible": False,
                    "version": version,
                    "gcs_path": source_path,
                    "metadata_path": metadata_path,
                    "checksum": source_checksum,
                }
            elif model_name in {"TabM", "GNN", "ALSTM", "ModernNCA", "MASTER"}:
                result[f"{model_name}_result"] = {
                    "status": "ok",
                    "version": version,
                    "artifact_path": source_path,
                    "metadata_path": metadata_path,
                    "checksum": source_checksum,
                    "metadata": metadata,
                }
            elif model_name == "TimeXer":
                # Same identity fields the forward extension reads from a fresh TimeXer_result.
                result["TimeXer_result"] = {
                    "status": "ok",
                    "version": version,
                    "artifact_path": source_path,
                    "metadata_path": metadata_path,
                    "checksum": source_checksum,
                    "metadata": metadata["checkpoint_metadata"],
                }
        result["tree_result"] = {"artifact_registrations": tree_registrations}
        forward = assess_fold_forward_sources(result, cohort_id=cohort_id, bucket=bucket)
        result["forward_source_contract"] = forward
        result["fold_blockers"] = list(forward["reasons"])
        result["missing_oof_models"] = [
            model for model in models
            if (result["model_metrics"].get(model) or {}).get("status") != "ready"
        ]
        result["oof_fold_ready"] = not result["missing_oof_models"] and forward["ready"]
        if not result["oof_fold_ready"]:
            raise ValueError(f"oof_artifact_recovery_forward_contract_failed:{fold_id}")
        recovered[window_id] = result
    return recovered
