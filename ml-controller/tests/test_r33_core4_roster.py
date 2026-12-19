"""R33 training roster after ROSTER-MANIFEST (Wei 2026-11-29): every family but the retired XGBoost.

The November release trained only the four cross-sectional families (G5 #3 put the sequence families at
OOF rank IC ~0). From the December cohort the monthly lifecycle trains all seven again and the roster
selection admits whichever pass the absolute per-model gate (services.r33_roster_selection). The
seven-family cohort gets its own roster tag (the 2026-11-07 G5 #3 cohort and the core4 cohorts keep their
write-once OOF checks and fold artifacts), and the tail guard never hard-gates a family outside S.
"""
from services.alpha_model_roster import R33_MODELS, model_order, validate_order
from services.active8_release_model_profiles import model_profiles
from services.formal_feature_contract import R33_PROFILE
from services import r33_oof_checks
from services import r33_calibration_job, r33_isotonic_calibration
import routers.walk_forward as wf


def test_r33_roster_is_every_family_but_xgboost():
    # Wei 2026-12-06 (ALSTM) & 2026-12-15 Card #713 (ModernNCA, MASTER) join after the TimeXer slots.
    assert R33_MODELS == (
        "LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer",
        "ALSTM", "ModernNCA", "MASTER",
    )
    assert set(model_profiles(schema_version=R33_PROFILE)) == set(R33_MODELS)
    assert model_order(model_profiles(schema_version=R33_PROFILE), complete=True) == R33_MODELS
    assert model_order(R33_MODELS, complete=True) == R33_MODELS and validate_order(R33_MODELS) == R33_MODELS


def test_calibration_pool_and_tail_guard_follow_the_roster():
    # No module roster default: calibration, the pool table and the OOF checks take the roster
    # under test from their caller (the monthly lifecycle passes the sealed manifest model_set).
    assert not hasattr(r33_isotonic_calibration, "MODELS") and not hasattr(r33_calibration_job, "MODELS")
    assert r33_oof_checks.TAIL_GUARD_HARD == ("TabM",) and r33_oof_checks.TAIL_GUARD_POLICY == "v5"


def test_r33_cohort_id_carries_the_roster_tag():
    # Derived from the roster (Q4): core4 keeps its legacy name, the seven-family roster hashes.
    assert wf.r33_roster_cohort_tag(("LightGBM", "ExtraTrees", "TabM", "GNN")) == "core4"
    assert wf.R33_ROSTER_COHORT_TAG == wf.r33_roster_cohort_tag(R33_MODELS) == "rbddbd111"
    # The 2026-12 seven-family and 8-family cohorts keep the tags they were written under.
    from services.alpha_model_roster import R33_EIGHT_FAMILY_MODELS, R33_SEVEN_FAMILY_MODELS
    assert wf.r33_roster_cohort_tag(R33_SEVEN_FAMILY_MODELS) == "rf151a2e9"
    assert wf.r33_roster_cohort_tag(R33_EIGHT_FAMILY_MODELS) == "r0fb3ec7a"


def test_release_execution_scope_has_no_group_or_target_for_an_unrostered_family():
    from services.active8_release_training_contract import (
        RELEASE_ARTIFACT_LIFECYCLE_TARGETS, RELEASE_TRAIN_GROUPS, normalize_release_execution_scope,
        release_execution_scope)
    from services.alpha_model_roster import LEGACY_MODELS, R33_FAMILY_ADDITIONS, TIMEXER_MODELS

    assert release_execution_scope(R33_MODELS) == (
        ("tree", "timexer", "patchtst"),
        ("GNN", "TabM", "iTransformer", "ALSTM", "ModernNCA", "MASTER"),
    )
    assert release_execution_scope(("LightGBM", "ExtraTrees", "TabM", "GNN")) == (("tree",), ("GNN", "TabM"))
    eight_model_targets = tuple(t for t in RELEASE_ARTIFACT_LIFECYCLE_TARGETS if t not in R33_FAMILY_ADDITIONS)
    assert release_execution_scope(LEGACY_MODELS) == (RELEASE_TRAIN_GROUPS, eight_model_targets)
    assert release_execution_scope(TIMEXER_MODELS) == (("tree", "timexer", "patchtst"), eight_model_targets)
    groups, targets = normalize_release_execution_scope([], [], model_profile_schema_version=R33_PROFILE)
    assert (groups, targets) == (
        ["tree", "timexer", "patchtst"],
        ["GNN", "TabM", "iTransformer", "ALSTM", "ModernNCA", "MASTER"],
    )


def test_full_fit_plan_dispatches_every_r33_trainer(monkeypatch):
    manifest = {"model_profile_schema_version": R33_PROFILE, "model_set": list(R33_MODELS),
                "aggregate": {"full_fit_eligible_models": list(R33_MODELS)}}
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda m: {"status": "not_ready"})
    plan = wf.build_oof_full_fit_dispatch_plan(manifest)
    assert plan["train_model_groups"] == ["tree", "timexer", "patchtst"]
    assert plan["artifact_lifecycle_targets"] == ["ALSTM", "GNN", "MASTER", "ModernNCA", "TabM", "iTransformer"]
    assert plan["tree_models"] == ["ExtraTrees", "LightGBM"]
    assert plan["release_models"] == sorted(R33_MODELS)


def test_the_live_core4_cohort_set_stays_complete_after_the_training_roster_grew():
    import pytest
    # The 2026-11 cohort (manifest model_set, bundle, published ensemble) names core4 until a
    # later cohort is cut over: OOF forward extension and the registry still read it complete.
    from services.alpha_model_roster import (
        R33_COHORT_MODEL_SETS, R33_CORE4_MODELS, R33_EIGHT_FAMILY_MODELS, R33_FAMILY_ADDITIONS,
        R33_MODELS, R33_SEVEN_FAMILY_MODELS, model_order,
    )
    assert R33_CORE4_MODELS == ("LightGBM", "ExtraTrees", "TabM", "GNN")
    assert R33_SEVEN_FAMILY_MODELS == R33_MODELS[:-len(R33_FAMILY_ADDITIONS)]
    assert R33_COHORT_MODEL_SETS == (
        R33_MODELS,
        (*R33_EIGHT_FAMILY_MODELS, "ModernNCA"),
        (*R33_EIGHT_FAMILY_MODELS, "MASTER"),
        R33_EIGHT_FAMILY_MODELS,
        R33_SEVEN_FAMILY_MODELS,
        R33_CORE4_MODELS,
    )
    assert model_order(set(R33_CORE4_MODELS), complete=True) == R33_CORE4_MODELS
    # The live 2026-12 seven-family cohort stays complete after ALSTM joined.
    assert model_order(set(R33_SEVEN_FAMILY_MODELS), complete=True) == R33_SEVEN_FAMILY_MODELS
    assert model_order(R33_MODELS, complete=True) == R33_MODELS
    with pytest.raises(ValueError, match="alpha_roster_requires_exactly_eight_models"):
        model_order(("LightGBM", "ExtraTrees", "TabM"), complete=True)
