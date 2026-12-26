"""N13: a servable market-conditioner challenger in S full-fits, registers and serves like a family.

The profile, release contract, dispatch plan, registry and serving resolver all accept the allow-listed
aliases (alpha_model_roster.R33_CHALLENGER_MODELS); a families-only roster is unchanged."""
import hashlib
import json

import pytest

import routers.walk_forward as wf
from services import alpha_model_roster as roster
from services.active8_release_model_profiles import (
    MARKET_CONDITIONER_ARM_FEATURE_COUNTS, MARKET_CONDITIONER_RELEASE_MODE, challenger_profiles,
    market_challenger_metadata_blocker, model_profile, model_profiles, release_model_payload)
from services.active8_release_training_contract import (
    MARKET_CHALLENGER_GROUP, _checksum, build_model_training_config_attestation, build_release_training_contract,
    contract_model_profile, normalize_release_execution_scope, release_roster, validate_model_training_config_attestation,
    validate_release_artifact_receipts, validate_release_training_contract)
from services.formal_feature_contract import R33_PROFILE

ALIASES = roster.R33_CHALLENGER_MODELS
CANDIDATES = roster.model_order(model_profiles(schema_version=R33_PROFILE), complete=True)


def _contract(models=None):
    from services.r33_full_fit_epochs import applicable_aliases, median_full_fit_epochs
    effective = list(CANDIDATES) if models is None else list(models)
    aliases = applicable_aliases(effective)
    vals = [3, 4, 4, 5, 6, 7, 9]
    dep = ({
        a: {
            "fold_values": list(vals),
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": median_full_fit_epochs(vals),
        }
        for a in aliases
    } if aliases else None)
    return build_release_training_contract(
        run_date="2026-12-06", dataset_snapshot={"business_date": "2026-12-06", "snapshot_id": "s:2026-12-06"},
        producer_source_sha="0123456789abcdef0123456789abcdef01234567", model_profile_schema_version=R33_PROFILE,
        **({} if models is None else {"models": models}),
        **({} if dep is None else {"deployment_epochs": dep}))


def _s(*names):
    return list(roster.r33_slot_order(names))


def test_the_aliases_are_the_explicit_allow_list():
    # Wei 2026-12-06: an explicit allow-list (never family x arm); LightGBM_NOETF a data variant.
    market = roster.R33_MARKET_CHALLENGER_MODELS
    assert market == ("LightGBM_MKT0", "ExtraTrees_MKT0", "ExtraTrees_MKT9", "ExtraTrees_MKT16", "TabM_MKT9",
                      "ExtraTrees_MKT18", "ExtraTrees_MKT16O", "ExtraTrees_MKT18O")
    assert all(roster.R33_CHALLENGER_BASE[a] == (a.split("_")[0], a.split("_")[1].lower()) for a in market)
    assert roster.R33_VARIANT_CHALLENGER_BASE == {
        "LightGBM_NOETF": ("LightGBM", "noetf"),
        "LightGBM_NOTECH": ("LightGBM", "notech"),
        "LightGBM_CHIPFUND": ("LightGBM", "chipfund"),
        "LightGBM_H20": ("LightGBM", "h20"),
        "MASTER_RESID3": ("MASTER", "resid3"),
        "LightGBM_NOTECH_MKT16O": ("LightGBM", "notech_mkt16o"),
        "LightGBM_CHIPFUND_MKT16O": ("LightGBM", "chipfund_mkt16o"),
        "LightGBM_H20_MKT16O": ("LightGBM", "h20_mkt16o"),
        "ModernNCA_MKT16O": ("ModernNCA", "mkt16o"),
        "MASTER_MKT16O": ("MASTER", "mkt16o"),
        "MASTER_RESID3_MKT16O": ("MASTER", "resid3_mkt16o"),
        "LightGBM_NOETF_CRASH": ("LightGBM", "noetf_crash"),
    }
    assert ALIASES == (*market, *roster.R33_VARIANT_CHALLENGER_BASE) and set(roster.R33_CHALLENGER_BASE) == set(ALIASES)
    assert {family for family, _arm in roster.R33_CHALLENGER_BASE.values()} == {
        "LightGBM", "ExtraTrees", "TabM", "ModernNCA", "MASTER",
    }
    assert {roster.R33_CHALLENGER_BASE[a][1] for a in market} == set(MARKET_CONDITIONER_ARM_FEATURE_COUNTS)
    retired = set(roster.R33_RETIRED_CHALLENGER_SLOTS.values())
    assert retired == {"LightGBM_MKT" + arm for arm in ("9", "16", "18")} | {"TabM_MKT" + arm for arm in ("0", "16", "18")}
    assert not retired & (set(ALIASES) | set(roster.R33_SLOT_ORDER) | set(roster.R33_CANDIDATE_MODELS)
                          | roster.SERVABLE_MODELS | set(challenger_profiles(schema_version=R33_PROFILE)))
    assert roster.R33_SLOT_ORDER[-len(ALIASES):] == ALIASES and not set(ALIASES) & roster.SUPPORTED_MODELS
    assert roster.r33_slot_order(["TabM_MKT9", "GNN", "LightGBM"]) == ("LightGBM", "GNN", "TabM_MKT9")
    with pytest.raises(ValueError, match="alpha_roster_r33_unknown_model"):
        roster.r33_slot_order(["LightGBM_MKT1"])
    with pytest.raises(ValueError, match="challenger_requires_r33_roster"):
        roster.model_order(["LightGBM", "TabM_MKT9"], complete=True)


def test_validation_policy_family_of_each_alias_is_its_base_family():
    from services.model_validation_policy import MODEL_FAMILY_BY_NAME
    assert {alias: MODEL_FAMILY_BY_NAME[alias] for alias in ALIASES} == {
        alias: MODEL_FAMILY_BY_NAME[family] for alias, (family, _arm) in roster.R33_CHALLENGER_BASE.items()}


def test_challenger_profile_is_the_base_family_profile_plus_its_arm():
    profiles = challenger_profiles(schema_version=R33_PROFILE)
    assert set(profiles) == set(ALIASES)
    assert challenger_profiles(schema_version="active8-release-model-profiles-v3") == {}
    for alias in roster.R33_MARKET_CHALLENGER_MODELS:
        family, arm = roster.R33_CHALLENGER_BASE[alias]
        profile, base = profiles[alias], model_profile(family, schema_version=R33_PROFILE)
        assert model_profile(alias, schema_version=R33_PROFILE) == profile
        payload = release_model_payload(alias, schema_version=R33_PROFILE)
        assert payload["market_conditioner_arm"] == arm and payload["oof_model_alias"] == alias
        assert payload["challenger_model"] == family and payload["feature_release_mode"] == MARKET_CONDITIONER_RELEASE_MODE
        assert {k: v for k, v in payload.items() if k not in {
            "market_conditioner_arm", "oof_model_alias", "challenger_model", "feature_release_mode"}} == {
            k: v for k, v in base["payload_config"].items() if k != "feature_release_mode"}
        if family != "TabM":
            assert profile["required_effective_config"]["feature_count"] == MARKET_CONDITIONER_ARM_FEATURE_COUNTS[arm]


@pytest.mark.parametrize("models,groups,targets", [
    (("LightGBM", "TabM", "ExtraTrees_MKT0", "TabM_MKT9"), ("tree", MARKET_CHALLENGER_GROUP), ("TabM",)),
    (("ExtraTrees_MKT0",), (MARKET_CHALLENGER_GROUP,), ()),
    (("GNN", "ExtraTrees_MKT16"), (MARKET_CHALLENGER_GROUP,), ("GNN",)),
])
def test_contract_binds_challengers_in_s_and_their_profiles(models, groups, targets):
    contract = _contract(_s(*models))
    assert validate_release_training_contract(contract) is contract
    assert tuple(contract["train_groups"]) == groups and tuple(contract["artifact_lifecycle_targets"]) == targets
    aliases = [name for name in contract["models"] if name in roster.R33_CHALLENGER_BASE]
    assert set(contract["challenger_profiles"]) == set(aliases)
    assert set(contract["model_profiles"]) == set(CANDIDATES)  # the family profile identity stays whole
    for alias in aliases:
        family, arm = roster.R33_CHALLENGER_BASE[alias]
        assert contract["model_specs"][alias]["challenger_base"] == family
        assert contract["model_specs"][alias]["market_conditioner_arm"] == arm
        assert contract_model_profile(contract, alias) == challenger_profiles(schema_version=R33_PROFILE)[alias]
    assert normalize_release_execution_scope([], [], model_profile_schema_version=R33_PROFILE,
                                             models=list(contract["models"])) == (list(groups), list(targets))


def test_families_only_contract_has_no_challenger_key_and_whole_s_with_a_challenger_is_allowed():
    assert "challenger_profiles" not in _contract()
    assert _contract() == _contract(list(CANDIDATES))
    whole_plus = _contract(_s(*CANDIDATES, "TabM_MKT9"))
    assert whole_plus["models"][-1] == "TabM_MKT9" and set(whole_plus["challenger_profiles"]) == {"TabM_MKT9"}


@pytest.mark.parametrize("bad", [["TabM_MKT9", "LightGBM"], ["LightGBM_MKT1"], ["XGBoost", "TabM_MKT9"]])
def test_out_of_order_or_unknown_challenger_rosters_are_refused(bad):
    with pytest.raises(ValueError, match="release_training_roster"):
        _contract(bad)


def test_a_challenger_not_in_the_schema_pool_is_not_a_candidate():
    profiles = model_profiles(schema_version=R33_PROFILE)
    with pytest.raises(ValueError, match="not_a_candidate_subset"):
        release_roster(profiles, _s("LightGBM", "TabM_MKT9"))  # no challenger pool passed
    assert release_roster(profiles, _s("LightGBM", "TabM_MKT9"),
                          challengers=challenger_profiles(schema_version=R33_PROFILE)) == ("LightGBM", "TabM_MKT9")


def _resign(contract, **changes):
    edited = {**contract, **changes}
    edited["contract_checksum"] = _checksum({k: v for k, v in edited.items() if k != "contract_checksum"})
    return edited


def test_an_edited_challenger_profile_or_a_dropped_key_fails_validation():
    contract = _contract(_s("LightGBM", "ExtraTrees_MKT9"))
    profile = json.loads(json.dumps(contract["challenger_profiles"]["ExtraTrees_MKT9"]))
    profile["payload_config"]["market_conditioner_arm"] = "mkt16"
    with pytest.raises(ValueError, match="challenger_profiles_mismatch"):
        validate_release_training_contract(_resign(contract, challenger_profiles={"ExtraTrees_MKT9": profile}))
    dropped = {k: v for k, v in contract.items() if k not in {"challenger_profiles", "contract_checksum"}}
    with pytest.raises(ValueError, match="challenger_profiles_mismatch"):
        validate_release_training_contract(_resign(dropped))


def _receipt(contract, model, effective=None):
    attestation = build_model_training_config_attestation(
        contract=contract, model_name=model,
        effective_config=effective or model_profile(model, schema_version=R33_PROFILE)["required_effective_config"])
    return {"version": "v1", "artifact_path": f"u/{model.lower()}/v1.bin", "metadata_path": f"u/{model.lower()}/m.json",
            "checksum": "a" * 64, "metadata": {"version": "v1", "artifact_path": f"u/{model.lower()}/v1.bin",
                                               "checksum": "a" * 64, "model_training_config_attestation": attestation}}


def test_alias_attestation_and_completion_receipts_validate():
    contract = _contract(_s("LightGBM", "GNN", "LightGBM_MKT0", "TabM_MKT9"))
    receipts = {model: _receipt(contract, model) for model in contract["models"]}
    completion = validate_release_artifact_receipts(contract=contract, receipts=receipts)
    assert completion["status"] == "complete" and tuple(completion["receipts"]) == tuple(contract["models"])
    attestation = receipts["LightGBM_MKT0"]["metadata"]["model_training_config_attestation"]
    assert validate_model_training_config_attestation(attestation, expected_model_name="LightGBM_MKT0")
    with pytest.raises(ValueError, match="attestation_model_mismatch"):  # an alias artifact is never the family's
        validate_model_training_config_attestation(attestation, expected_model_name="LightGBM")
    with pytest.raises(ValueError, match="release_model_profile_value_mismatch"):  # the arm's column count is bound
        _receipt(contract, "LightGBM_MKT0", {**model_profile("LightGBM_MKT0", schema_version=R33_PROFILE)[
            "required_effective_config"], "feature_count": 131})


# ---- dispatch plan -----------------------------------------------------------------------------

def _evidence(decision="PASS"):
    return {"schema_version": "model-cpcv-evidence-v1", "method": "outer_purged_walk_forward_rank_ic",
            "folds": 7, "decision": decision}


def _plan_manifest(challenger_evidence):
    return {"model_profile_schema_version": R33_PROFILE, "model_set": list(CANDIDATES),
            "aggregate": {"full_fit_eligible_models": list(CANDIDATES),
                          "per_model_promotion_evidence": {name: _evidence() for name in CANDIDATES},
                          "challenger_promotion_evidence": challenger_evidence}}


@pytest.fixture
def no_consensus(monkeypatch):
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda m: {"status": "not_ready"})


def test_dispatch_plan_fits_the_challengers_of_s_with_their_own_evidence(no_consensus):
    s = _s("LightGBM", "TabM", "ExtraTrees_MKT9", "TabM_MKT9")
    plan = wf.build_oof_full_fit_dispatch_plan(
        _plan_manifest({"ExtraTrees_MKT9": _evidence(), "TabM_MKT9": _evidence(), "LightGBM_MKT0": _evidence()}),
        release_models=s)
    assert plan["release_models"] == sorted(s) and plan["challenger_models"] == ["ExtraTrees_MKT9", "TabM_MKT9"]
    assert plan["train_model_groups"] == ["tree", MARKET_CHALLENGER_GROUP] and plan["tree_models"] == ["LightGBM"]
    assert plan["artifact_lifecycle_targets"] == ["TabM"] and plan["evidence_missing"] == []
    assert set(plan["promotion_evidence"]) == set(s)
    assert plan["promotion_evidence"]["TabM_MKT9"]["validation_design"]["refit_each_fold"] is True
    assert set(plan["promotion_eligible_models"]) == set(s) and not plan["unknown_models"]
    assert wf._slot_ordered(plan["release_models"]) == s


@pytest.mark.parametrize("s, groups", [
    (("LightGBM", "LightGBM_MKT0"), ["tree", MARKET_CHALLENGER_GROUP]),
    (("LightGBM_MKT0",), [MARKET_CHALLENGER_GROUP]),  # S may hold only challengers
])
def test_lifecycle_s_with_a_challenger_reaches_the_dispatch_plan(no_consensus, s, groups):
    """roster-owner's integration case: S goes through the real release_roster, not a stub."""
    plan = wf.build_oof_full_fit_dispatch_plan(_plan_manifest({"LightGBM_MKT0": _evidence()}),
                                               release_models=list(s))
    # The fixture manifest has no input lineage, so only the families' own lineage gate stops it.
    assert plan["reason"] == "immutable_oof_input_lineage_missing" and plan["challenger_models"] == ["LightGBM_MKT0"]
    assert not plan["unknown_models"] and plan["evidence_missing"] == []
    assert plan["train_model_groups"] == groups and set(plan["promotion_eligible_models"]) == set(s)
    assert wf._slot_ordered(plan["release_models"]) == list(s)


def test_dispatch_plan_blocks_a_challenger_without_outer_oof_evidence(no_consensus):
    plan = wf.build_oof_full_fit_dispatch_plan(_plan_manifest({}), release_models=_s(*CANDIDATES, "LightGBM_MKT0"))
    assert plan["status"] == "blocked" and plan["reason"] == "release_model_oof_evidence_missing"
    assert plan["evidence_missing"] == ["LightGBM_MKT0"] and "deselected_models" not in plan
    failed = wf.build_oof_full_fit_dispatch_plan(_plan_manifest({"LightGBM_MKT0": _evidence("FAIL")}),
                                                 release_models=_s("LightGBM", "LightGBM_MKT0"))
    assert "LightGBM_MKT0" not in failed["promotion_eligible_models"] and failed["evidence_missing"] == []


def test_dispatch_plan_without_challengers_is_unchanged_by_challenger_evidence(no_consensus):
    with_key = wf.build_oof_full_fit_dispatch_plan(_plan_manifest({"TabM_MKT9": _evidence()}))
    without = _plan_manifest({})
    without["aggregate"].pop("challenger_promotion_evidence")
    assert with_key == wf.build_oof_full_fit_dispatch_plan(without)
    assert "challenger_models" not in with_key


# ---- registry / resolver -----------------------------------------------------------------------

def _alias_metadata(alias="ExtraTrees_MKT9"):
    family, arm = roster.R33_CHALLENGER_BASE[alias]
    names = [f"f{i}" for i in range(MARKET_CONDITIONER_ARM_FEATURE_COUNTS[arm])]
    digest = hashlib.sha256(json.dumps(names, separators=(",", ":")).encode()).hexdigest()
    return {"model_name": alias, "feature_names": names, "market_conditioner": {
        "schema_version": "market-conditioner-artifact-v1", "alias": alias, "base_model": family, "arm": arm,
        "feature_names": names, "receipt": {"arm": arm, "feature_names_sha256": digest}}}


def test_metadata_blocker_names_the_broken_part():
    meta = _alias_metadata()
    assert market_challenger_metadata_blocker("ExtraTrees_MKT9", meta) is None
    assert market_challenger_metadata_blocker("ExtraTrees", meta) == "not_a_challenger"
    assert market_challenger_metadata_blocker("ExtraTrees_MKT9", {**meta, "model_name": "ExtraTrees"}) == "identity"
    short = {**meta, "feature_names": meta["feature_names"][:-1]}
    short["market_conditioner"] = {**meta["market_conditioner"], "feature_names": short["feature_names"]}
    assert market_challenger_metadata_blocker("ExtraTrees_MKT9", short) == "feature_names"
    tampered = {**meta, "market_conditioner": {**meta["market_conditioner"], "receipt": {"arm": "mkt9", "feature_names_sha256": "0"}}}
    assert market_challenger_metadata_blocker("ExtraTrees_MKT9", tampered) == "receipt"


def test_registry_names_alias_artifacts_and_keeps_them_out_of_the_family_shadow_slots():
    from services import model_artifact_registry as registry
    for alias, (family, _arm) in roster.R33_CHALLENGER_BASE.items():
        assert registry.is_production_artifact_model(alias)
        assert registry.PRODUCTION_ARTIFACT_EXTENSIONS[alias] == registry.PRODUCTION_ARTIFACT_EXTENSIONS[family]
        assert alias in registry.ACTIVE8_ARTIFACT_MODEL_NAMES and alias not in registry.ACTIVE8_SHADOW_MODEL_NAMES
    assert registry.model_artifact_path("TabM_MKT9", "v9") == "universal/tabm_mkt9/v9.pt"
    assert registry.model_artifact_path("LightGBM_MKT0", "v9") == "universal/lightgbm_mkt0/v9.txt"
    assert registry.model_artifact_path("ExtraTrees_MKT9", "v9") == "universal/extratrees_mkt9/v9.npz"
    assert registry.ACTIVE8_SHADOW_MODEL_NAMES == registry.ACTIVE8_ARTIFACT_MODEL_NAMES - set(ALIASES)


def test_resolver_structure_check_for_an_alias_artifact(monkeypatch):
    from services import model_serving_resolver as resolver
    from services.evidence_contracts import LABEL_SCHEMA_VERSION
    meta = {**_alias_metadata("TabM_MKT9"), "target_semantic_version": LABEL_SCHEMA_VERSION}
    monkeypatch.setattr(resolver, "_artifact_metadata", lambda artifact: artifact["_meta"])
    monkeypatch.setattr(resolver, "_artifact_checksum", lambda artifact: "a" * 64)
    good = {"artifact_path": "universal/tabm_mkt9/v1.pt", "candidate_type": "oof_full_fit_release", "_meta": meta}
    assert resolver._artifact_structure_block_reason(good, model_name="TabM_MKT9", artifact_role="alpha") is None
    assert resolver._artifact_structure_block_reason({**good, "artifact_path": "u/x.joblib"}, model_name="TabM_MKT9",
                                                     artifact_role="alpha") == "artifact_extension_joblib_expected_pt"
    assert resolver._artifact_structure_block_reason({**good, "candidate_type": "manual_hotfix"}, model_name="TabM_MKT9",
                                                     artifact_role="alpha") == "artifact_candidate_type_not_canonical_oof_release"
    bad = {**good, "_meta": {**meta, "model_name": "TabM"}}
    assert resolver._artifact_structure_block_reason(bad, model_name="TabM_MKT9",
                                                     artifact_role="alpha") == "artifact_market_challenger_identity_invalid"


# ---- data-variant challenger (Wei 2026-12-06: LightGBM_NOETF) ------------------------------------

def test_noetf_variant_profile_spec_contract_and_metadata():
    from services.active8_release_model_profiles import VARIANT_ARTIFACT_SCHEMA
    from services.r33_roster_selection import _identity
    alias = "LightGBM_NOETF"
    profile, base = challenger_profiles(schema_version=R33_PROFILE)[alias], model_profile("LightGBM", schema_version=R33_PROFILE)
    payload = release_model_payload(alias, schema_version=R33_PROFILE)
    # The base family's own payload (no market arm, same feature count) plus the transform.
    assert {k: v for k, v in payload.items() if k not in {"challenger_model", "oof_model_alias", "data_transform"}} == base["payload_config"]
    assert payload["challenger_model"] == "LightGBM" and payload["oof_model_alias"] == alias
    assert payload["data_transform"] == "exclude_etf" and "market_conditioner_arm" not in payload
    assert profile["required_effective_config"] == {**base["required_effective_config"], "data_transform": "exclude_etf"}
    contract = _contract(_s("LightGBM", alias))
    assert validate_release_training_contract(contract) is contract
    spec = contract["model_specs"][alias]
    assert spec["challenger_base"] == "LightGBM" and spec["data_variant"] == "noetf" and "market_conditioner_arm" not in spec
    assert spec["feature_schema"] == "variant_noetf_over_" + contract["model_specs"]["LightGBM"]["feature_schema"]
    assert _identity(alias) == {"model_name": alias, "family": "LightGBM", "is_challenger": True, "market_block": None}
    assert _identity("ExtraTrees_MKT18")["market_block"] == "mkt18"
    meta = {"model_name": alias, "variant_challenger": {
        "schema_version": VARIANT_ARTIFACT_SCHEMA, "alias": alias, "base_model": "LightGBM", "variant": "noetf",
        "data_transform": "exclude_etf", "receipt": {"transform": "exclude_etf", "rows_out": 10}}}
    assert market_challenger_metadata_blocker(alias, meta) is None
    assert market_challenger_metadata_blocker(alias, {**meta, "model_name": "LightGBM"}) == "identity"
    assert market_challenger_metadata_blocker(alias, {"model_name": alias}) == "identity"
    bad = {**meta, "variant_challenger": {**meta["variant_challenger"], "receipt": {"transform": "exclude_etf"}}}
    assert market_challenger_metadata_blocker(alias, bad) == "receipt"
