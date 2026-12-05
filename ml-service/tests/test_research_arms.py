import pytest

from app import research_arms as ra


def test_registry_valid_and_disjoint_from_roster_and_challengers():
    from app.alpha_model_roster import R33_CHALLENGER_MODELS, SUPPORTED_MODELS, R33_CHALLENGER_SLOTS
    arms = ra.validate_registry()
    assert {"GNN_LEAKY", "GNN_SCALEMAD", "TabM_SCALEMAD", "PatchTST_ROBUST", "iTransformer_ROBUST"} <= set(arms)
    reserved = {n.lower() for n in (*SUPPORTED_MODELS, *R33_CHALLENGER_MODELS, *R33_CHALLENGER_SLOTS)}
    assert not reserved & {a.lower() for a in arms}
    for arm in arms.values():
        assert arm.modal_function in ra.MODAL_FUNCTIONS


@pytest.mark.parametrize("bad", ["GNN", "gnn", "TabM_MKT9", "LightGBM_MKT0"])
def test_alias_colliding_with_release_or_challenger_rejected(bad):
    arm = ra.ResearchArm(bad, "GNN", "x", "x")
    with pytest.raises(ValueError, match="research_arm_alias_invalid"):
        ra.validate_registry({bad: arm})


def test_unregistered_transform_rejected():
    arm = ra.ResearchArm("GNN_T1", "GNN", "x", "x", data_transform="nope")
    with pytest.raises(ValueError, match="transform_unregistered"):
        ra.validate_registry({"GNN_T1": arm})


def test_arm_payload_isolated_from_formal_paths():
    fold = {"cohort_id": "c1", "output_model_version": "c1-w0", "version": "c1-w0", "gcs_prefix": "prep/x"}
    family = {"epochs": 36}
    out = ra.arm_payload(fold, "GNN_LEAKY", family_payload=family)
    assert fold == {"cohort_id": "c1", "output_model_version": "c1-w0", "version": "c1-w0", "gcs_prefix": "prep/x"}
    assert out["output_model_version"] == "c1-w0-research-gnn_leaky" != fold["output_model_version"]
    assert out["gnn_conv2_activation"] == "leaky_relu_0.01" and out["epochs"] == 36
    assert out["gcs_prefix"] == "prep/x"  # the prep is read where the formal fold reads it
    assert ra.oof_output_prefix(out, "prep/x") == "research_ab/c1"
    assert ra.oof_model_name(out, "GNN") == "GNN_LEAKY"
    assert ra.artifact_folder(out, "universal/gnn") == "research_ab/c1/models/gnn_leaky"
    # A formal payload resolves to the formal defaults.
    assert ra.spec_of(fold) is None
    assert ra.oof_output_prefix(fold, "prep/x") == "prep/x"
    assert ra.oof_model_name(fold, "GNN") == "GNN"
    assert ra.artifact_folder(fold, "universal/gnn") == "universal/gnn"


def test_enabled_arms_switch():
    assert set(ra.DEFAULT_ARMS) <= set(ra.RESEARCH_ARMS)
    assert ra.enabled_arms({}) == [name for name in ra.RESEARCH_ARMS if name in ra.DEFAULT_ARMS]
    assert len(ra.enabled_arms({})) == len(ra.DEFAULT_ARMS) == 6
    # a stopped arm stays registered: an explicit list still runs it
    assert "GNN_LEAKY" not in ra.enabled_arms({}) and ra.enabled_arms({"research_arms": ["GNN_LEAKY"]}) == ["GNN_LEAKY"]
    assert ra.enabled_arms({"research_arms_disabled": True}) == []
    assert ra.enabled_arms({"research_arms": ["GNN_LEAKY", "GNN_LEAKY"]}) == ["GNN_LEAKY"]
    with pytest.raises(ValueError, match="research_arm_unknown"):
        ra.enabled_arms({"research_arms": ["NOPE"]})


def test_spec_outside_research_prefix_rejected():
    with pytest.raises(ValueError, match="spec_invalid"):
        ra.spec_of({ra.PAYLOAD_KEY: {"schema_version": ra.SCHEMA, "alias": "X", "output_prefix": "universal"}})
