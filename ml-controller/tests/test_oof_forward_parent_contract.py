from __future__ import annotations

import hashlib
import json
import os

from routers.walk_forward import _oof_forward_parent_contract

TEST_SOURCE_SHA = "0123456789abcdef0123456789abcdef01234567"
os.environ.setdefault("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)


class _Blob:
    def __init__(self, exists: bool):
        self._exists = exists

    def exists(self) -> bool:
        return self._exists


class _Bucket:
    def __init__(self, paths: set[str]):
        self.paths = paths

    def blob(self, path: str) -> _Blob:
        return _Blob(path in self.paths)


def _manifest() -> tuple[dict, set[str]]:
    cohort_id = "active8-oof-v6-test"
    window_id = 4
    version = f"{cohort_id}-w{window_id}"
    paths: set[str] = set()
    metrics = {}
    registrations = {}
    for model_name in ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"):
        oof_path = f"oof/{model_name}.npz"
        paths.add(oof_path)
        metrics[model_name] = {
            "status": "ready",
            "oof_artifact": oof_path,
            "artifact_checksum": "a" * 64,
        }
    for model_name in ("LightGBM", "XGBoost", "ExtraTrees"):
        artifact_path = f"frozen/{model_name}.joblib"
        metadata_path = f"frozen/{model_name}.json"
        paths.update((artifact_path, metadata_path))
        registrations[model_name] = {
            "status": "shadow_source",
            "promotion_eligible": False,
            "version": version,
            "gcs_path": artifact_path,
            "metadata_path": metadata_path,
            "checksum": "sha256:" + "b" * 64,
        }
    window = {
        "window_id": window_id,
        "model_metrics": metrics,
        "tree_result": {"artifact_registrations": registrations},
    }
    for model_name in ("TabM", "GNN"):
        artifact_path = f"frozen/{model_name}.pt"
        metadata_path = f"frozen/{model_name}.json"
        paths.update((artifact_path, metadata_path))
        window[f"{model_name}_result"] = {
            "status": "ok",
            "version": version,
            "artifact_path": artifact_path,
            "metadata_path": metadata_path,
            "checksum": "sha256:" + "c" * 64,
        }
    manifest = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "status": "ready",
        "generation_mode": "purged_oof",
        "cohort_id": cohort_id,
        "target_semantic_version": (
            "next-session-canonical-adjusted-open-to-fifth-session-"
            "canonical-adjusted-close-net-v4"
        ),
        "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
        "prep_manifest": {
            "feature_semantic_version": "formal137-pit-asof-source-quality-v3",
            "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            "producer_source_sha": TEST_SOURCE_SHA,
        },
        "windows": [window],
    }
    manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(manifest, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    return manifest, paths


def test_oof_parent_contract_accepts_checksum_bound_exact_latest_fold():
    manifest, paths = _manifest()
    result = _oof_forward_parent_contract(_Bucket(paths), manifest)
    assert result["ready"] is True
    assert result["reasons"] == []
    assert result["expected_version"] == "active8-oof-v6-test-w4"


def test_oof_parent_contract_rejects_legacy_fold_without_exact_tree_sources():
    manifest, paths = _manifest()
    manifest["schema_version"] = "active8-oof-cohort-manifest-v3"
    manifest["windows"][0]["tree_result"]["artifact_registrations"] = {}
    manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(
            {key: value for key, value in manifest.items() if key != "manifest_checksum"},
            sort_keys=True,
            default=str,
        ).encode("utf-8")
    ).hexdigest()
    result = _oof_forward_parent_contract(_Bucket(paths), manifest)
    assert result["ready"] is False
    assert "manifest_schema_not_exact_artifact_capable" in result["reasons"]
    assert "exact_tree_source_state_invalid:LightGBM" in result["reasons"]


def test_oof_parent_contract_rejects_legacy_tie_unsafe_score_semantic():
    manifest, paths = _manifest()
    manifest["score_semantic_version"] = "same-market-same-date-percentile-rank-v1"
    manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(
            {key: value for key, value in manifest.items() if key != "manifest_checksum"},
            sort_keys=True,
            default=str,
        ).encode("utf-8")
    ).hexdigest()
    result = _oof_forward_parent_contract(_Bucket(paths), manifest)
    assert result["ready"] is False
    assert "score_semantic_mismatch" in result["reasons"]



def _seal(value):
    value['manifest_checksum'] = hashlib.sha256(json.dumps(
        {k:v for k,v in value.items() if k != 'manifest_checksum'}, sort_keys=True, default=str).encode()).hexdigest()


def _reused():
    from copy import deepcopy
    original, paths = _manifest()
    child = deepcopy(original)
    child['cohort_id'] = 'extended-cohort'
    window = child['windows'][0]
    window.update(window_id=6, source_cohort_id=original['cohort_id'], source_fold_id='w4',
                  source_manifest_checksum=original['manifest_checksum'], reused_from_parent=True)
    _seal(child)
    class Bucket(_Bucket):
        def blob(self, path):
            if path == f"walk_forward/oof_cohorts/{original['cohort_id']}/manifest.json":
                from types import SimpleNamespace
                return SimpleNamespace(download_as_text=lambda:json.dumps(original))
            return super().blob(path)
    return child, original, Bucket(paths)


def test_reused_latest_fold_keeps_exact_original_model_versions():
    child, original, bucket = _reused()
    result = _oof_forward_parent_contract(bucket, child)
    assert result['ready'], result
    assert result['expected_version'] == original['cohort_id'] + '-w4'
    assert result['latest_window_id'] == 6


import pytest

@pytest.mark.parametrize('fault', ['parent_checksum','source_checksum','fold','model','prediction','profile','path'])
def test_reused_fold_cannot_relabel_or_borrow_unverified_model_sources(fault):
    child, original, bucket = _reused()
    w = child['windows'][0]
    if fault == 'parent_checksum': original['cohort_id'] = 'different'
    elif fault == 'source_checksum': w['source_manifest_checksum'] = '0'*64
    elif fault == 'fold': w['source_fold_id'] = 'w3'
    elif fault == 'model': w['tree_result']['artifact_registrations']['LightGBM']['version'] = 'extended-cohort-w6'
    elif fault == 'prediction': w['model_metrics']['TabM']['artifact_checksum'] = 'f'*64
    elif fault == 'profile': child['model_profile_schema_version'] = 'active8-release-model-profiles-v2'
    else: w['source_cohort_id'] = '../other-cohort'
    _seal(child)
    result = _oof_forward_parent_contract(bucket, child)
    assert result['ready'] is False
    assert any('reused_forward_source_invalid' in r for r in result['reasons'])


def test_unknown_profile_raises_before_scan():
    child, _original, bucket = _reused()
    child['model_profile_schema_version'] = 'different-recipe'
    _seal(child)
    with pytest.raises(ValueError, match='formal_feature_profile_unknown'):
        _oof_forward_parent_contract(bucket, child)



def test_modal_frozen_forward_uses_same_verified_reused_source_as_controller():
    from pathlib import Path
    from app.oof_forward_source_contract import assess_fold_forward_sources
    root=Path(__file__).resolve().parents[2]
    assert (root/'ml-controller/services/oof_forward_source_identity.py').read_bytes() == (root/'ml-service/app/oof_forward_source_identity.py').read_bytes()
    child, original, bucket = _reused()
    result=assess_fold_forward_sources(child['windows'][0],cohort_id=child['cohort_id'],bucket=bucket,manifest=child)
    assert result['ready'] and result['expected_version']==original['cohort_id']+'-w4'
    child['windows'][0]['source_manifest_checksum']='0'*64
    result=assess_fold_forward_sources(child['windows'][0],cohort_id=child['cohort_id'],bucket=bucket,manifest=child)
    assert result['ready'] is False


def _r33_manifest(model_set: tuple[str, ...]) -> tuple[dict, set[str]]:
    from services.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE

    cohort_id = "r33-oof-test"
    window_id = 4
    version = f"{cohort_id}-w{window_id}"
    paths: set[str] = set()
    metrics: dict[str, dict] = {}
    registrations: dict[str, dict] = {}
    for model_name in model_set:
        oof_path = f"oof/{model_name}.npz"
        paths.add(oof_path)
        metrics[model_name] = {
            "status": "ready",
            "oof_artifact": oof_path,
            "artifact_checksum": "a" * 64,
        }
    for model_name in ("LightGBM", "ExtraTrees"):
        if model_name not in model_set:
            continue
        artifact_path = f"frozen/{model_name}.joblib"
        metadata_path = f"frozen/{model_name}.json"
        paths.update((artifact_path, metadata_path))
        registrations[model_name] = {
            "status": "shadow_source",
            "promotion_eligible": False,
            "version": version,
            "gcs_path": artifact_path,
            "metadata_path": metadata_path,
            "checksum": "sha256:" + "b" * 64,
        }
    window: dict = {
        "window_id": window_id,
        "model_metrics": metrics,
        "tree_result": {"artifact_registrations": registrations},
    }
    for model_name in ("TabM", "GNN"):
        if model_name not in model_set:
            continue
        artifact_path = f"frozen/{model_name}.pt"
        metadata_path = f"frozen/{model_name}.json"
        paths.update((artifact_path, metadata_path))
        window[f"{model_name}_result"] = {
            "status": "ok",
            "version": version,
            "artifact_path": artifact_path,
            "metadata_path": metadata_path,
            "checksum": "sha256:" + "c" * 64,
        }
    manifest = {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "model_profile_schema_version": R33_PROFILE,
        "model_set": list(model_set),
        "status": "ready",
        "generation_mode": "purged_oof",
        "cohort_id": cohort_id,
        "end_date": "2026-12-22",
        "target_semantic_version": (
            "next-session-canonical-adjusted-open-to-fifth-session-"
            "canonical-adjusted-close-net-v4"
        ),
        "score_semantic_version": "same-market-same-date-average-tie-percentile-rank-v2",
        "prep_manifest": {
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "feature_imputation_semantic": "prior_252_row_median_then_zero_v2",
            "producer_source_sha": TEST_SOURCE_SHA,
        },
        "windows": [window],
    }
    _seal(manifest)
    return manifest, paths


from services.alpha_model_roster import R33_MODELS


@pytest.mark.parametrize("disabled_family", R33_MODELS)
def test_oof_parent_contract_accepts_disabling_each_r33_family_individually(disabled_family):
    """PR #774 r1 F1: disabling any single family among all 10 R33_MODELS (including TabM and GNN)
    must keep _oof_forward_parent_contract, _exact_ready_oof_manifest, and _latest_ready_oof_manifest ready."""
    from types import SimpleNamespace
    from routers.walk_forward import _exact_ready_oof_manifest, _latest_ready_oof_manifest
    from services.formal_feature_contract import R33_PROFILE

    active_set = tuple(m for m in R33_MODELS if m != disabled_family)
    manifest, paths = _r33_manifest(active_set)
    manifest_path = f"walk_forward/oof_cohorts/{manifest['cohort_id']}/manifest.json"
    manifest_json = json.dumps(manifest)

    class _ManifestBucket(_Bucket):
        def blob(self, path: str):
            if path == manifest_path:
                return SimpleNamespace(exists=lambda: True, download_as_text=lambda: manifest_json)
            return super().blob(path)

        def list_blobs(self, prefix: str = ""):
            return [SimpleNamespace(name=manifest_path, download_as_text=lambda: manifest_json)]

    bucket = _ManifestBucket(paths)
    result = _oof_forward_parent_contract(bucket, manifest)
    assert result["ready"] is True, (disabled_family, result)
    assert result["reasons"] == []

    exact_path, exact_manifest, exact_sha = _exact_ready_oof_manifest(bucket, manifest["cohort_id"])
    assert exact_path == manifest_path
    assert exact_manifest["model_set"] == list(active_set)
    assert exact_sha == TEST_SOURCE_SHA

    latest = _latest_ready_oof_manifest(bucket, model_profile_schema_version=R33_PROFILE)
    assert latest is not None and latest[0] == manifest_path


@pytest.mark.parametrize(
    "disabled_group",
    [
        ("TabM", "GNN"),
        ("LightGBM", "TabM", "GNN"),
        ("LightGBM", "ExtraTrees", "TabM", "GNN"),
    ],
)
def test_oof_parent_contract_accepts_multi_core_family_disable(disabled_group):
    """PR #774 r1 F1: disabling TabM+GNN simultaneously (or all 4 core families) stays ready."""
    active_set = tuple(m for m in R33_MODELS if m not in set(disabled_group))
    manifest, paths = _r33_manifest(active_set)
    result = _oof_forward_parent_contract(_Bucket(paths), manifest)
    assert result["ready"] is True, (disabled_group, result)
    assert result["reasons"] == []


@pytest.mark.parametrize(
    "disabled_family,missing_active,expected_reason",
    [
        ("TabM", "GNN", "exact_core_source_state_invalid:GNN"),
        ("GNN", "TabM", "exact_core_source_state_invalid:TabM"),
        ("LightGBM", "ExtraTrees", "exact_tree_source_state_invalid:ExtraTrees"),
        ("ExtraTrees", "LightGBM", "exact_tree_source_state_invalid:LightGBM"),
    ],
)
def test_oof_parent_contract_keeps_active_core_families_fail_closed(
    disabled_family, missing_active, expected_reason
):
    """PR #774 r1 F1: families still present in manifest.model_set must stay strictly fail-closed
    when their artifacts or metadata are missing."""
    active_set = tuple(m for m in R33_MODELS if m != disabled_family)
    manifest, paths = _r33_manifest(active_set)
    window = manifest["windows"][0]
    if missing_active in ("TabM", "GNN"):
        window.pop(f"{missing_active}_result", None)
    else:
        window["tree_result"]["artifact_registrations"].pop(missing_active, None)
    _seal(manifest)
    result = _oof_forward_parent_contract(_Bucket(paths), manifest)
    assert result["ready"] is False
    assert expected_reason in result["reasons"]

    # Also verify missing GCS blob for an active TabM/GNN family fails closed even when dict is intact.
    if missing_active in ("TabM", "GNN"):
        manifest2, paths2 = _r33_manifest(active_set)
        paths2.discard(f"frozen/{missing_active}.pt")
        result2 = _oof_forward_parent_contract(_Bucket(paths2), manifest2)
        assert result2["ready"] is False
        assert f"exact_core_source_artifact_missing:{missing_active}:object_missing" in result2["reasons"]
