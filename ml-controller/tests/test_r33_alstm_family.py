"""ALSTM as an R33 family (Wei 2026-12-06), controller side: the release profile, the artifact metadata
contract the registry and the serving resolver check, the release roster with eight R33 families, and the
daily Modal bundle closure (ALSTM scores every payload symbol, like GNN)."""
import copy

import pytest

from services import active8_release_model_profiles as profiles_owner
from services.active8_release_model_profiles import alstm_metadata_blocker, model_profiles, validate_profiles
from services.active8_release_training_contract import (
    RELEASE_ARTIFACT_LIFECYCLE_TARGETS, release_execution_scope, release_roster)
from services.alpha_model_roster import (
    LEGACY_MODELS, R33_FAMILY_ADDITIONS, R33_MODELS, R33_SEVEN_FAMILY_MODELS, R33_SLOT_ORDER, SERVABLE_MODELS,
    TIMEXER_MODELS, model_order, r33_slot_order, serving_roster_order)
from services.formal_feature_contract import R33_PROFILE


def _metadata(**override):
    meta = {"artifact_schema": "torch_alstm_alpha360_v1", "model_name": "ALSTM",
            "input_contract": {"schema_version": "alstm-alpha360-input-v1", "seq_len": 60},
            "input_normalization": {"median": [0.0] * 360, "scale": [1.0] * 360, "clip": 3.0},
            "price_capture": {"capture_id": "cap-1", "checksums": {f"f{i}": "a" * 64 for i in range(8)}}}
    meta.update(override)
    return meta


# ---- roster ---------------------------------------------------------------------------------------

def test_alstm_is_the_eighth_r33_family_and_servable():
    assert R33_FAMILY_ADDITIONS == ("ALSTM", "ModernNCA", "MASTER")
    assert R33_MODELS == (*R33_SEVEN_FAMILY_MODELS, *R33_FAMILY_ADDITIONS)
    assert "ALSTM" in SERVABLE_MODELS and "ALSTM" not in LEGACY_MODELS + TIMEXER_MODELS
    assert R33_SLOT_ORDER.index("ALSTM") == len(TIMEXER_MODELS)  # after the families, before challengers
    assert model_order(R33_MODELS, complete=True) == R33_MODELS
    assert model_order(R33_SEVEN_FAMILY_MODELS, complete=True) == R33_SEVEN_FAMILY_MODELS
    assert r33_slot_order(["ALSTM", "LightGBM", "GNN"]) == ("LightGBM", "GNN", "ALSTM")
    with pytest.raises(ValueError, match="alpha_roster_r33_family_requires_r33_roster"):
        model_order(["ALSTM", "DLinear"])
    with pytest.raises(ValueError, match="alpha_roster_requires_exactly_eight_models"):
        model_order(["ALSTM", "LightGBM"], complete=True)


def test_a_published_roster_with_alstm_serves_in_slot_order():
    order = ("LightGBM", "GNN", "ALSTM")
    assert serving_roster_order(set(order), published=list(order)) == order
    with pytest.raises(ValueError, match="alpha_roster_r33_published_order_required"):
        serving_roster_order(set(order))


# ---- release profile and roster -------------------------------------------------------------------

def test_the_r33_profile_trains_alstm_on_modal_l4_with_the_research_settings():
    profile = model_profiles(schema_version=R33_PROFILE)["ALSTM"]
    assert profile["runtime"]["executor"] == "modal_l4"
    assert profile["payload_config"] == {"seed": 0, "device": "cuda", "n_epochs": 200, "early_stop": 20,
                                         "full_fit_epochs": 2}
    required = profile["required_effective_config"]
    assert required["lr"] == 0.001 and required["batch_size"] == 800 and required["seq_len"] == 60
    assert required["reproducibility"]["seed"] == 0


def test_a_seven_family_r33_contract_stays_valid_and_nothing_else_does():
    full = model_profiles(schema_version=R33_PROFILE)
    seven = {k: v for k, v in full.items() if k not in R33_FAMILY_ADDITIONS}
    assert validate_profiles(full, schema_version=R33_PROFILE) is full
    assert validate_profiles(seven, schema_version=R33_PROFILE) is seven
    other = copy.deepcopy(seven)
    other["LightGBM"]["payload_config"]["seed"] = 99
    with pytest.raises(ValueError, match="release_model_profiles_mismatch"):
        validate_profiles(other, schema_version=R33_PROFILE)
    without_tree = {k: v for k, v in full.items() if k != "LightGBM"}
    with pytest.raises(ValueError, match="release_model_profiles_mismatch"):
        validate_profiles(without_tree, schema_version=R33_PROFILE)


def test_the_release_roster_takes_alstm_and_routes_it_through_the_artifact_lifecycle():
    full = model_profiles(schema_version=R33_PROFILE)
    order = release_roster(full, ["LightGBM", "GNN", "ALSTM"])
    assert order == ("LightGBM", "GNN", "ALSTM")
    groups, targets = release_execution_scope(order)
    assert "ALSTM" in targets and set(targets) <= set(RELEASE_ARTIFACT_LIFECYCLE_TARGETS)
    # The whole eight-family candidate set is a valid S too (the old length check would refuse it).
    assert release_roster(full, R33_MODELS) == R33_MODELS


# ---- artifact metadata contract -------------------------------------------------------------------

def test_the_alstm_metadata_contract():
    assert alstm_metadata_blocker(_metadata()) is None
    assert alstm_metadata_blocker(None) == "artifact_schema"
    assert alstm_metadata_blocker(_metadata(model_name="GNN")) == "artifact_schema"
    assert alstm_metadata_blocker(_metadata(input_contract={"schema_version": "x", "seq_len": 60})) == "input_contract"
    assert alstm_metadata_blocker(_metadata(input_contract={"schema_version": "alstm-alpha360-input-v1",
                                                            "seq_len": 30})) == "input_contract"
    norm = {"median": [0.0] * 359, "scale": [1.0] * 360, "clip": 3.0}
    assert alstm_metadata_blocker(_metadata(input_normalization=norm)) == "input_normalization"
    assert alstm_metadata_blocker(_metadata(input_normalization={**norm, "median": [0.0] * 360, "clip": 2.0})) \
        == "input_normalization"
    assert alstm_metadata_blocker(_metadata(price_capture={"capture_id": "", "checksums": {}})) == "price_capture_binding"
    short = {"capture_id": "c", "checksums": {f"f{i}": "a" * 63 for i in range(8)}}
    assert alstm_metadata_blocker(_metadata(price_capture=short)) == "price_capture_binding"


def test_the_contract_matches_what_the_ml_service_trainer_writes():
    from app import alstm_family as fam
    assert profiles_owner.ALSTM_ARTIFACT_SCHEMA == fam.ARTIFACT_SCHEMA
    assert profiles_owner.ALSTM_INPUT_CONTRACT == fam.INPUT_CONTRACT["schema_version"]
    assert profiles_owner.ALSTM_WINDOW_INPUTS == fam.SEQ_LEN * fam.N_FIELDS
    assert len(fam.CAPTURE_FIELDS) == 8
    for key in ("n_epochs", "early_stop", "full_fit_epochs", "lr", "batch_size", "hidden_size", "num_layers"):
        assert profiles_owner.ALSTM_SETTINGS[key] == fam.DEFAULT_CONFIG[key], key


def test_the_serving_resolver_blocks_an_alstm_artifact_without_its_contract():
    from services import model_serving_resolver as resolver
    def artifact(**override):
        return {"artifact_path": "universal/alstm/v1.pt", "checksum": "sha256:" + "a" * 64,
                "candidate_type": "oof_full_fit_release",
                "metadata": _metadata(target_semantic_version=resolver.LABEL_SCHEMA_VERSION, **override)}
    block = resolver._artifact_structure_block_reason
    assert block(artifact(), model_name="ALSTM", artifact_role="active") is None
    assert block(artifact(input_normalization={}), model_name="ALSTM", artifact_role="active") \
        == "artifact_alstm_input_normalization_invalid"
    assert block({**artifact(), "artifact_path": "universal/alstm/v1.zip"}, model_name="ALSTM",
                 artifact_role="active") == "artifact_extension_zip_expected_pt"


# ---- daily Modal bundle closure ---------------------------------------------------------------------

def test_the_daily_bundle_closure_requires_alstm_for_every_payload_symbol():
    import test_pipeline_modal_prediction_callback_fail_closed as base
    from graphs import daily_pipeline_v2 as pipeline
    state = base._state()
    state["pipeline_modal_serving_context"]["model_status"]["ALSTM"] = "active"
    bundle = base._bundle()
    bundle["alstm_raw"] = {"results": [{"symbol": "2330", "raw_score": 0.1, "rank_score": 0.53},
                                       {"symbol": "2317", "raw_score": -0.1, "rank_score": 0.47}]}
    got = pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)
    assert "ALSTM" in got["required_runtime_models"]
    assert got["runtime_model_closure"]["ALSTM"]["expected_count"] == 2  # every payload, no sequence contract
    bundle["alstm_raw"]["results"].pop()
    with pytest.raises(RuntimeError, match="pipeline_modal_alstm_closure_failed"):
        pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)
    del bundle["alstm_raw"]
    with pytest.raises(RuntimeError, match="pipeline_modal_alstm_closure_failed"):
        pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)
