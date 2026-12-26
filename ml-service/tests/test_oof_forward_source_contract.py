from __future__ import annotations

from app.oof_forward_source_contract import assess_fold_forward_sources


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


def _valid_window() -> tuple[dict, set[str]]:
    cohort_id = "active8-oof-v6-test"
    version = f"{cohort_id}-w4"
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
        "window_id": 4,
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
    return window, paths


def test_exact_fold_forward_source_contract_passes_complete_inventory():
    window, paths = _valid_window()
    result = assess_fold_forward_sources(
        window,
        cohort_id="active8-oof-v6-test",
        bucket=_Bucket(paths),
    )
    assert result["ready"] is True
    assert result["reasons"] == []


def test_exact_fold_forward_source_contract_rejects_legacy_or_wrong_fold_source():
    window, paths = _valid_window()
    window["tree_result"]["artifact_registrations"] = {}
    window["TabM_result"]["version"] = "active8-oof-v6-test-w3"
    result = assess_fold_forward_sources(
        window,
        cohort_id="active8-oof-v6-test",
        bucket=_Bucket(paths),
    )
    assert result["ready"] is False
    assert "exact_tree_source_state_invalid:LightGBM" in result["reasons"]
    assert "exact_core_source_version_mismatch:TabM" in result["reasons"]


def test_exact_fold_forward_source_contract_honors_disabled_core_families_in_requested_models():
    """Card #865 (TY-11): When R33_FAMILY_DISABLED excludes LightGBM/TabM/GNN, Modal writes the
    active subset into model_coverage.requested_models; disabled families are not required, while
    still-active core families fail closed if their artifacts are missing."""
    window, paths = _valid_window()
    # Disable LightGBM, TabM, GNN -> only ExtraTrees + TimeXer active
    for disabled in ("LightGBM", "XGBoost", "TabM", "GNN"):
        window["model_metrics"].pop(disabled, None)
        window["tree_result"]["artifact_registrations"].pop(disabled, None)
        window.pop(f"{disabled}_result", None)
    window["model_coverage"] = {
        "requested_models": ["ExtraTrees", "TimeXer"],
        "active8_models": ["LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer", "ALSTM", "ModernNCA", "MASTER"],
    }
    ok = assess_fold_forward_sources(
        window,
        cohort_id="active8-oof-v6-test",
        bucket=_Bucket(paths),
    )
    assert ok["ready"] is True
    assert ok["reasons"] == []

    # Active family ExtraTrees missing its artifact still fails closed
    window["tree_result"]["artifact_registrations"].pop("ExtraTrees")
    bad = assess_fold_forward_sources(
        window,
        cohort_id="active8-oof-v6-test",
        bucket=_Bucket(paths),
    )
    assert bad["ready"] is False
    assert "exact_tree_source_state_invalid:ExtraTrees" in bad["reasons"]


def test_exact_fold_forward_source_contract_tabm_gnn_individual_disable_and_sibling_fail_closed():
    """Disabling TabM alone keeps GNN fail-closed, and disabling GNN alone keeps TabM fail-closed."""
    from app.alpha_model_roster import R33_MODELS

    for disabled, sibling in (("TabM", "GNN"), ("GNN", "TabM")):
        window, paths = _valid_window()
        for removed in ("XGBoost", disabled):
            window["model_metrics"].pop(removed, None)
            window["tree_result"]["artifact_registrations"].pop(removed, None)
            window.pop(f"{removed}_result", None)
        window["model_coverage"] = {
            "requested_models": [m for m in R33_MODELS if m != disabled],
            "active8_models": list(R33_MODELS),
        }
        ok = assess_fold_forward_sources(window, cohort_id="active8-oof-v6-test", bucket=_Bucket(paths))
        assert ok["ready"] is True, (disabled, ok)

        # Removing the still-active sibling fails closed
        window.pop(f"{sibling}_result", None)
        bad = assess_fold_forward_sources(window, cohort_id="active8-oof-v6-test", bucket=_Bucket(paths))
        assert bad["ready"] is False
        assert f"exact_core_source_state_invalid:{sibling}" in bad["reasons"]


def test_orchestrator_roster_policy_accepts_r33_subsets_and_rejects_invalid():
    from app.alpha_model_roster import R33_MODELS
    from app.formal_feature_contract import R33_PROFILE
    from app.oof_forward_source_contract import assess_orchestrator_roster_policy

    subset = [m for m in R33_MODELS if m not in ("TabM", "GNN")]
    ok = assess_orchestrator_roster_policy(
        profile_schema=R33_PROFILE,
        models=subset,
        active8_models=list(R33_MODELS),
    )
    assert ok == {
        "r33_training_subset": True,
        "evidence_models": subset,
        "roster_ready": True,
    }

    bad = assess_orchestrator_roster_policy(
        profile_schema=R33_PROFILE,
        models=[],
        active8_models=list(R33_MODELS),
    )
    assert bad["r33_training_subset"] is False
    assert bad["roster_ready"] is False
    assert bad["evidence_models"] == list(R33_MODELS)
