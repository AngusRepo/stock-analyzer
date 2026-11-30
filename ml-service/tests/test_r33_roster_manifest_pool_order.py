"""ROSTER-MANIFEST (Modal side): the served roster is the pool's published model_order.

R33_MODELS only names what the monthly lifecycle trains; a published roster may be core4, a
five-model S with TimeXer, a three-model S, or one without any tree model."""
import copy

import pytest

from app import alpha_model_roster
from app import serving_resolver
from app.batch_prediction import _model_pool_status
from app.prediction_runtime import ModelPoolContractError, _pool_model_order, _require_model_pool_contract

CORE4 = ("LightGBM", "ExtraTrees", "TabM", "GNN")
CANDIDATES = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer")
SERVED = [CORE4, (*CORE4, "TimeXer"), ("LightGBM", "TabM", "GNN"), ("TabM", "GNN"), CANDIDATES]
CONSTANTS = [CORE4, CANDIDATES, ("LightGBM",)]


def _models(order):
    return {name: {"status": "active"} for name in order}


def _check_pool_model_order(pool_model_order, monkeypatch):
    for constant in CONSTANTS:
        monkeypatch.setattr(alpha_model_roster, "R33_MODELS", constant)
        for order in SERVED:
            assert pool_model_order(_models(order), list(order)) == order, (order, constant)
            assert len(pool_model_order(_models(order), None)) == 8  # unpublished R33 set: expand, caller reports
        for order in (alpha_model_roster.LEGACY_MODELS, alpha_model_roster.TIMEXER_MODELS):
            assert pool_model_order(_models(order), None) == order


def test_pool_model_order_is_the_published_roster_for_any_size(monkeypatch):
    _check_pool_model_order(_pool_model_order, monkeypatch)


def test_pool_model_order_mutant_that_reads_r33_models_is_caught(monkeypatch):
    def mutant(pool_models, published=None):  # the pre-ROSTER-MANIFEST rule
        names = set(pool_models) & alpha_model_roster.SUPPORTED_MODELS
        if names == set(alpha_model_roster.R33_MODELS):
            return alpha_model_roster.R33_MODELS
        return alpha_model_roster.model_order(names)
    with pytest.raises(AssertionError):
        _check_pool_model_order(mutant, monkeypatch)


@pytest.mark.parametrize("order", SERVED)
def test_contract_reports_the_published_model_the_pool_lost(order, monkeypatch):
    monkeypatch.setattr(alpha_model_roster, "R33_MODELS", CANDIDATES)
    pool = {"models": _models(order), "l2_feature_sidecars": {"TimesFM": {"status": "challenger"}},
            "model_order": list(order)}
    _require_model_pool_contract(pool)
    assert tuple(_model_pool_status(pool)) == order
    del pool["models"][order[0]]
    with pytest.raises(ModelPoolContractError, match="missing model_pool.models entries: " + order[0]):
        _require_model_pool_contract(pool)


def _frozen(order):
    from tests.test_frozen_serving_identity import _legacy_manifest
    manifest = _legacy_manifest(excluded=())
    manifest["source_of_truth"] = "model_champion_pointers+active8_action_authority_v1"
    manifest.pop("rank_stacker", None)
    manifest.pop("ic_weight_policy", None)
    rows = {row["model"]: row for row in manifest["models"]}
    if "TimeXer" in order:
        rows["TimeXer"] = {**copy.deepcopy(rows["DLinear"]), "model": "TimeXer", "artifact_id": "TimeXer:v1:test",
                           "artifact_path": "universal/timexer/v1.pt", "metadata_path": "registry-metadata/timexer-v1.json"}
    manifest["models"] = [{k: v for k, v in rows[name].items() if k != "ensemble"} for name in order]
    manifest["active8_ensemble"] = {"model_order": list(order)}
    manifest["active8_action_authority"] = {
        "schema_version": serving_resolver.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
        "mode": serving_resolver.ACTIVE8_ACTION_MODE_PRODUCTION, "buy_authorized": True,
        "production_effect": True, "reason": "promoted_active8_ensemble_pointer"}
    return manifest


@pytest.mark.parametrize("order", SERVED)
def test_frozen_manifest_pool_carries_the_published_roster(order, monkeypatch):
    monkeypatch.setattr(alpha_model_roster, "R33_MODELS", CANDIDATES if order == CORE4 else CORE4)
    # The ensemble object's own owner is covered elsewhere (test_r33_frozen_manifest_ensemble);
    # here only the roster the pool is built for.
    monkeypatch.setattr("app.active8_ensemble_runtime.validate_active8_ensemble_artifact", lambda *a, **k: None)
    manifest = _frozen(order)
    pool = serving_resolver.build_pool_from_frozen_manifest(
        manifest, expected_digest=serving_resolver.serving_manifest_digest(manifest))
    assert pool["model_order"] == list(order) and tuple(pool["models"]) == order
    manifest["active8_ensemble"]["model_order"] = list(order[1:])
    with pytest.raises(serving_resolver.ServingPoolResolutionError, match="model_set_invalid"):
        serving_resolver.build_pool_from_frozen_manifest(
            manifest, expected_digest=serving_resolver.serving_manifest_digest(manifest))


@pytest.mark.parametrize("order", SERVED)
def test_champion_pool_stamps_the_published_roster(order):
    pool = serving_resolver.build_pool_from_champion_pointers(
        pointers=[], artifacts=[], required_models=order, sidecar_models=())
    assert pool["model_order"] == list(order)


@pytest.mark.parametrize("groups,lifecycle_only,ok", [
    ([], True, True), (["tree"], False, True), (["tree"], True, True), ([], False, False)])
def test_release_without_train_groups_must_be_lifecycle_only(groups, lifecycle_only, ok):
    """An S without tree/sequence groups: Modal would otherwise fall back to the default groups."""
    import modal_app
    contract = {"train_groups": groups}
    if ok:
        assert modal_app._release_train_groups(contract, artifact_lifecycle_only=lifecycle_only) == groups
    else:
        with pytest.raises(RuntimeError, match="release_training_contract_lifecycle_only_required"):
            modal_app._release_train_groups(contract, artifact_lifecycle_only=lifecycle_only)
