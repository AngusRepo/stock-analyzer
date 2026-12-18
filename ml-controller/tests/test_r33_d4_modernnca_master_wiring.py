"""Card #713-D4 (#722) controller wiring tests:
- Byte-for-byte parity between ml-controller and ml-service alpha_model_roster.py
- ModernNCA & MASTER formal families + 4 R33_COHORT_MODEL_SETS combinations
- Mode (b) variant config slots (LightGBM_NOTECH/CHIPFUND/H20, MASTER_RESID3)
- Metadata blockers, registry blockers, serving resolver blockers, daily pipeline closure
- R33_OOF_CHALLENGER_MODELS & R33_OOF_CHALLENGERS_DISABLED=1 disabling config slots
"""
from __future__ import annotations

from pathlib import Path
import copy

import pytest

import routers.walk_forward as wf
from services import active8_release_model_profiles as profiles_owner
from services.active8_release_model_profiles import (
    challenger_profiles,
    market_challenger_metadata_blocker,
    master_metadata_blocker,
    model_profiles,
    modernnca_metadata_blocker,
    validate_profiles,
)
from services.active8_release_training_contract import (
    RELEASE_ARTIFACT_LIFECYCLE_TARGETS,
    release_execution_scope,
    release_roster,
)
from services.alpha_model_roster import (
    R33_CHALLENGER_SLOTS,
    R33_COHORT_MODEL_SETS,
    R33_EIGHT_FAMILY_MODELS,
    R33_FAMILY_ADDITIONS,
    R33_MODELS,
    R33_SEVEN_FAMILY_MODELS,
    SERVABLE_MODELS,
    model_order,
)
from services.formal_feature_contract import R33_PROFILE


def _modernnca_meta(**override):
    meta = {
        "artifact_schema": "torch_modernnca_v1",
        "model_name": "ModernNCA",
        "input_contract_version": "modernnca-tabular-bank-v1",
        "transform_config": {"use_rg": True, "pool_contract_sha256": "a" * 64},
        "bank_sha256": "b" * 64,
        "n_seeds": 3,
    }
    meta.update(override)
    return meta


def _master_meta(model_name: str = "MASTER", target: str = "5d", **override):
    meta = {
        "artifact_schema": "torch_master_v1",
        "model_name": model_name,
        "input_contract_version": "master-28ch-t20-v1",
        "channels": [f"c{i}" for i in range(28)],
        "seq_len": 20,
        "gate_mode": "mkt16",
        "target": target,
        "n_seeds": 3,
    }
    meta.update(override)
    return meta


def test_controller_and_ml_service_alpha_model_roster_are_byte_identical():
    root = Path(__file__).resolve().parents[2]
    ctl = (root / "ml-controller" / "services" / "alpha_model_roster.py").read_bytes()
    svc = (root / "ml-service" / "app" / "alpha_model_roster.py").read_bytes()
    assert ctl == svc


def test_r33_cohort_model_sets_covers_all_four_modernnca_master_combinations():
    assert R33_FAMILY_ADDITIONS == ("ALSTM", "ModernNCA", "MASTER")
    combos = [
        R33_EIGHT_FAMILY_MODELS,
        (*R33_EIGHT_FAMILY_MODELS, "ModernNCA"),
        (*R33_EIGHT_FAMILY_MODELS, "MASTER"),
        (*R33_EIGHT_FAMILY_MODELS, "ModernNCA", "MASTER"),
    ]
    for combo in combos:
        assert combo in R33_COHORT_MODEL_SETS
        assert model_order(set(combo), complete=True) == combo
        subset_profiles = {k: model_profiles(schema_version=R33_PROFILE)[k] for k in combo}
        assert validate_profiles(subset_profiles, schema_version=R33_PROFILE) is subset_profiles


def test_modernnca_and_master_profiles_and_artifact_lifecycle_scope():
    full = model_profiles(schema_version=R33_PROFILE)
    assert full["ModernNCA"]["payload_config"]["early_stop"] == 4
    assert full["ModernNCA"]["payload_config"]["max_epochs"] == 12
    assert full["ModernNCA"]["payload_config"]["use_bf16"] is False
    assert full["MASTER"]["payload_config"]["early_stop"] == 5
    assert full["MASTER"]["payload_config"]["max_epochs"] == 25
    assert full["MASTER"]["payload_config"]["gate_mode"] == "mkt16"
    assert full["MASTER"]["payload_config"]["target_mode"] == "5d"

    order = release_roster(full, ["LightGBM", "ModernNCA", "MASTER", "LightGBM_NOTECH", "MASTER_RESID3"],
                           challengers=challenger_profiles(schema_version=R33_PROFILE))
    assert order == ("LightGBM", "ModernNCA", "MASTER", "LightGBM_NOTECH", "MASTER_RESID3")
    _groups, targets = release_execution_scope(order)
    assert "ModernNCA" in targets and "MASTER" in targets
    assert set(targets) <= set(RELEASE_ARTIFACT_LIFECYCLE_TARGETS)


def test_modernnca_and_master_metadata_contracts_and_serving_resolver_guards():
    from services import model_serving_resolver as resolver

    assert modernnca_metadata_blocker(_modernnca_meta()) is None
    assert modernnca_metadata_blocker(_modernnca_meta(bank_sha256="short")) == "bank_binding"
    assert modernnca_metadata_blocker(_modernnca_meta(transform_config={})) == "transform_config"

    assert master_metadata_blocker(_master_meta()) is None
    assert master_metadata_blocker(_master_meta(channels=["c0"] * 27)) == "channel_contract"
    assert master_metadata_blocker(_master_meta(gate_mode="bad")) == "config_contract"

    resid3_meta = _master_meta(
        model_name="MASTER_RESID3",
        target="resid3",
        variant_challenger={
            "schema_version": profiles_owner.VARIANT_ARTIFACT_SCHEMA,
            "alias": "MASTER_RESID3",
            "base_model": "MASTER",
            "variant": "resid3",
            "data_transform": "label_resid3",
            "receipt": {"transform": "label_resid3", "rows_out": 100},
        },
    )
    assert market_challenger_metadata_blocker("MASTER_RESID3", resid3_meta) is None
    bad_resid3 = copy.deepcopy(resid3_meta)
    bad_resid3["channels"] = ["c0"] * 10
    assert market_challenger_metadata_blocker("MASTER_RESID3", bad_resid3) == "master_channel_contract"

    for model_name, meta in (("ModernNCA", _modernnca_meta()), ("MASTER", _master_meta())):
        art = {
            "artifact_path": f"universal/{model_name.lower()}/v1.pt",
            "checksum": "sha256:" + "a" * 64,
            "candidate_type": "oof_full_fit_release",
            "metadata": {**meta, "target_semantic_version": resolver.LABEL_SCHEMA_VERSION},
        }
        assert resolver._artifact_structure_block_reason(art, model_name=model_name, artifact_role="active") is None
        bad_ext = {**art, "artifact_path": f"universal/{model_name.lower()}/v1.zip"}
        assert resolver._artifact_structure_block_reason(bad_ext, model_name=model_name, artifact_role="active") \
            == "artifact_extension_zip_expected_pt"


def test_daily_bundle_closure_enforces_modernnca_master_and_master_resid3():
    import test_pipeline_modal_prediction_callback_fail_closed as base
    from graphs import daily_pipeline_v2 as pipeline

    for model_name, raw_key in (
        ("ModernNCA", "modernnca_raw"),
        ("MASTER", "master_raw"),
        ("MASTER_RESID3", "master_resid3_raw"),
    ):
        state = base._state()
        state["pipeline_modal_serving_context"]["model_status"][model_name] = "active"
        bundle = base._bundle()
        bundle[raw_key] = {
            "results": [
                {"symbol": "2330", "raw_score": 0.2, "rank_score": 0.75},
                {"symbol": "2317", "raw_score": -0.2, "rank_score": 0.25},
            ]
        }
        got = pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)
        assert model_name in got["required_runtime_models"]
        assert got["runtime_model_closure"][model_name]["expected_count"] == 2
        bundle[raw_key]["results"].pop()
        with pytest.raises(RuntimeError, match=f"pipeline_modal_{model_name.lower()}_closure_failed"):
            pipeline._validate_pipeline_modal_feature_bundle_before_writes(state, bundle)


def test_oof_challenger_env_controls_disable_new_config_slots(monkeypatch):
    """D4 acceptance: both R33_OOF_CHALLENGER_MODELS allow-list and R33_OOF_CHALLENGERS_DISABLED=1
    can turn off new config slots (lgbm_notech, lgbm_chipfund, lgbm_h20, master_resid3)."""
    for slot in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert slot in R33_CHALLENGER_SLOTS
        assert R33_CHALLENGER_SLOTS[slot] in SERVABLE_MODELS

    monkeypatch.delenv("R33_OOF_CHALLENGERS_DISABLED", raising=False)
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    assert wf._r33_challengers_disabled() is False
    assert wf._r33_challenger_models() == []

    # Explicit allow-list turns off the new config slots while keeping chosen ones.
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", "et_mkt9,lgbm_noetf")
    override = wf._r33_challenger_models()
    assert override == ["et_mkt9", "lgbm_noetf"]
    for slot in ("lgbm_notech", "lgbm_chipfund", "lgbm_h20", "master_resid3"):
        assert slot not in override

    # Master disable flag turns off all config slots.
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    assert wf._r33_challengers_disabled() is True
    assert wf._r33_challenger_models() == []
