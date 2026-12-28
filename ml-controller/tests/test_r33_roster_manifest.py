"""ROSTER-MANIFEST: serving follows the published roster and a release fits only its roster S.

No selection thresholds live here (the selection module owns them); these tests pin the
parameter interfaces S flows through and prove the live core4 objects stay byte-identical.
"""
import copy
import hashlib
import json

import numpy as np
import polars as pl
import pytest

import graphs.daily_pipeline_v2 as graph
import routers.walk_forward as wf
from services import alpha_model_roster as roster_owner
from services import r33_calibration_job as job
from services import r33_crossfit_serving as serving
from services import r33_oof_checks
from services.active8_release_model_profiles import model_profile
from services.active8_release_training_contract import (
    build_model_training_config_attestation, build_release_training_contract, normalize_release_execution_scope,
    reconcile_release_artifact_receipts_from_immutable_metadata, release_roster, validate_release_artifact_receipts,
    validate_release_training_contract)
from services.formal_feature_contract import R33_PROFILE

CORE4 = ("LightGBM", "ExtraTrees", "TabM", "GNN")
CANDIDATES = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer", "ALSTM", "ModernNCA", "MASTER")
FIVE = (*CORE4, "TimeXer")
THREE = ("LightGBM", "TabM", "GNN")
NO_TREE = ("TabM", "GNN")
SERVED = [CORE4, FIVE, THREE, NO_TREE, CANDIDATES]
CONSTANTS = [CORE4, CANDIDATES, ("LightGBM",)]


# ---- serving: _pool_roster follows the pool's published order, never R33_MODELS ----------------

def _pool(order, *, stamp=True):
    pool = {"models": {name: {"status": "active", "version": "v1"} for name in order},
            "l2_feature_sidecars": {"TimesFM": {"status": "active", "version": "v1"}}}
    if stamp and tuple(order) not in (roster_owner.LEGACY_MODELS, roster_owner.TIMEXER_MODELS):
        pool["model_order"] = list(order)
    return pool


def _check_pool_roster(pool_roster, monkeypatch):
    for constant in CONSTANTS:
        monkeypatch.setattr(roster_owner, "R33_MODELS", constant)
        for order in SERVED:
            assert pool_roster(_pool(order)) == order, (order, constant)
        for order in (roster_owner.LEGACY_MODELS, roster_owner.TIMEXER_MODELS):
            assert pool_roster(_pool(order)) == order
        for order in SERVED:  # no published order: an R33 set cannot vouch for itself, so the
            # roster expands past the pool's own models and the caller reports the missing entries
            assert set(pool_roster(_pool(order, stamp=False))) > set(order), order


def test_pool_roster_is_the_published_order_for_any_roster_size(monkeypatch):
    _check_pool_roster(graph._pool_roster, monkeypatch)


def test_pool_roster_mutant_that_reads_r33_models_is_caught(monkeypatch):
    def mutant(pool):  # the pre-ROSTER-MANIFEST rule
        if set(pool["models"]) & roster_owner.SUPPORTED_MODELS == set(roster_owner.R33_MODELS):
            return roster_owner.R33_MODELS
        return roster_owner.model_order(pool["models"])
    with pytest.raises(AssertionError):
        _check_pool_roster(mutant, monkeypatch)


@pytest.mark.parametrize("order", SERVED)
def test_pool_missing_one_published_model_is_reported(order, monkeypatch):
    monkeypatch.setattr(roster_owner, "R33_MODELS", CANDIDATES)
    pool = _pool(order)
    del pool["models"][order[-1]]
    with pytest.raises(RuntimeError, match="missing required model entries: " + order[-1]):
        graph._require_model_pool_required_contract(pool, "test")


def _manifest_row(name):
    return {"model": name, "effective_status": "active", "status": "active", "version": "v1",
            "artifact_path": f"gs://x/{name}", "metadata_path": f"gs://x/{name}.json", "checksum": "c",
            "artifact_id": name + ":a", "health": {"serving_eligible": True}, "schema": {}}


@pytest.mark.parametrize("order", SERVED)
def test_runtime_pool_carries_the_frozen_manifest_order(order):
    stale = _pool(CORE4 if order != CORE4 else THREE)
    manifest = {"models": [_manifest_row(n) for n in order], "active8_ensemble": {"model_order": list(order)}}
    runtime = graph._pipeline_modal_runtime_pool_from_manifest(stale, manifest)
    assert runtime["model_order"] == list(order) and tuple(runtime["models"]) == order
    manifest["active8_ensemble"]["model_order"] = list(order[:-1]) or ["LightGBM"]
    with pytest.raises(RuntimeError, match="pipeline_modal_runtime_pool:model_set_invalid"):
        graph._pipeline_modal_runtime_pool_from_manifest(stale, manifest)


def test_runtime_pool_of_an_eight_model_manifest_has_no_model_order():
    order = roster_owner.TIMEXER_MODELS
    manifest = {"models": [_manifest_row(n) for n in order], "active8_ensemble": {"model_order": list(order)}}
    runtime = graph._pipeline_modal_runtime_pool_from_manifest(_pool(CORE4), manifest)
    assert "model_order" not in runtime and tuple(runtime["models"]) == order


def _evidence_only_manifest(order):
    rows = [{"model": n, "selection_role": graph.ACTIVE8_ACTION_MODE_EVIDENCE_ONLY, "production_effect": False,
             "vote_weight": 0.0} for n in order]
    authority = graph._active8_action_authority(None)
    return {"models": rows, "active8_action_authority": authority}


@pytest.mark.parametrize("constant", CONSTANTS)
def test_evidence_only_observation_bundle_is_eight_models_only(constant, monkeypatch):
    # No promoted pointer: the bundle is the legacy eight (never an R33 roster or R33_MODELS).
    monkeypatch.setattr(roster_owner, "R33_MODELS", constant)
    for order in (roster_owner.LEGACY_MODELS, roster_owner.TIMEXER_MODELS):
        candidates = graph._active8_observation_candidates_from_manifest(_evidence_only_manifest(order))
        assert tuple(candidates) == order
        predictions = {"2330": {"rank_scores": {}}}
        graph._stage_active8_observation_outputs(predictions, candidate_rows=candidates)
        assert predictions["2330"]["active8_observation_bundle"]["models"] == list(order)
    for order in SERVED:
        with pytest.raises(RuntimeError, match="model_set_invalid"):
            graph._active8_observation_candidates_from_manifest(_evidence_only_manifest(order))
        with pytest.raises(RuntimeError, match="stage_model_set_invalid"):
            graph._stage_active8_observation_outputs({}, candidate_rows={n: {} for n in order})


def test_controller_and_service_roster_owners_are_byte_identical():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    assert ((root / "ml-controller/services/alpha_model_roster.py").read_bytes()
            == (root / "ml-service/app/alpha_model_roster.py").read_bytes())


# ---- full-fit: contract / registry / dispatch plan accept a roster S ----------------------------

def _default_deployment_epochs(models):
    from services.r33_full_fit_epochs import applicable_aliases, median_full_fit_epochs
    aliases = applicable_aliases(models)
    if not aliases:
        return None
    vals = [3, 4, 4, 5, 6, 7, 9]
    return {
        a: {
            "fold_values": list(vals),
            "window_ids": list(range(7)),
            "metadata_sha256": [f"{i:064x}" for i in range(1, 8)],
            "epochs": median_full_fit_epochs(vals),
        }
        for a in aliases
    }


def _contract(models=None, schema=R33_PROFILE):
    effective_models = list(CANDIDATES) if (models is None and schema == R33_PROFILE) else (list(models) if models is not None else [])
    dep = _default_deployment_epochs(effective_models)
    return build_release_training_contract(
        run_date="2026-12-06", dataset_snapshot={"business_date": "2026-12-06", "snapshot_id": "s:2026-12-06"},
        producer_source_sha="0123456789abcdef0123456789abcdef01234567", model_profile_schema_version=schema,
        **({} if models is None else {"models": models}),
        **({} if dep is None else {"deployment_epochs": dep}))


def _receipts(contract):
    out = {}
    for model in contract["models"]:
        attestation = build_model_training_config_attestation(
            contract=contract, model_name=model,
            effective_config=model_profile(model, schema_version=contract["model_profile_schema_version"])["required_effective_config"])
        out[model] = {"version": "v1", "artifact_path": f"u/{model}.bin", "metadata_path": f"u/{model}.json",
                      "checksum": "a" * 64, "metadata": {"version": "v1", "artifact_path": f"u/{model}.bin",
                                                         "checksum": "a" * 64,
                                                         "model_training_config_attestation": attestation}}
    return out


def test_whole_candidate_contract_is_byte_identical_with_or_without_models():
    assert _contract() == _contract(list(CANDIDATES))
    assert _contract()["models"] == list(CANDIDATES)


@pytest.mark.parametrize("subset,groups,targets", [
    (THREE, ("tree",), ("GNN", "TabM")),
    (("LightGBM", "ExtraTrees"), ("tree",), ()),
    (NO_TREE, (), ("GNN", "TabM")),
    (("GNN",), (), ("GNN",)),
])
def test_subset_contract_binds_s_and_derives_its_groups(subset, groups, targets):
    contract = _contract(list(subset))
    assert validate_release_training_contract(contract) is contract
    assert tuple(contract["models"]) == subset and set(contract["model_specs"]) == set(subset)
    assert tuple(contract["train_groups"]) == groups and tuple(contract["artifact_lifecycle_targets"]) == targets
    assert set(contract["model_profiles"]) == set(CANDIDATES)  # the profile identity stays whole
    assert contract["contract_checksum"] != _contract()["contract_checksum"]
    for model in set(CANDIDATES) - set(subset):  # a deselected model cannot be trained under S
        with pytest.raises(ValueError, match="release_training_model_not_allowed"):
            build_model_training_config_attestation(contract=contract, model_name=model, effective_config={"x": 1})
    assert normalize_release_execution_scope([], [], model_profile_schema_version=R33_PROFILE, models=list(subset)) == (
        list(groups), list(targets))
    if not groups:
        with pytest.raises(ValueError, match="release_training_group_not_allowed:tree"):
            normalize_release_execution_scope(["tree"], [], model_profile_schema_version=R33_PROFILE, models=list(subset))


@pytest.mark.parametrize("bad", [[], ["ExtraTrees", "LightGBM"], ["LightGBM", "XGBoost"], ["TimeXer", "LightGBM"],
                                 ["Bogus"], ("LightGBM", "DLinear")])
def test_subset_outside_the_candidates_is_refused(bad):
    with pytest.raises(ValueError, match="release_training_roster"):
        _contract(bad)


def test_eight_model_profile_has_no_subset():
    with pytest.raises(ValueError, match="release_training_roster_not_a_candidate_subset"):
        _contract(["LightGBM", "TabM"], schema="active8-release-model-profiles-v3")
    assert _contract(None, schema="active8-release-model-profiles-v3")["models"] == list(roster_owner.LEGACY_MODELS)


def test_a_contract_whose_models_were_edited_fails_validation():
    contract = _contract(list(THREE))
    edited = dict(contract, models=["LightGBM", "GNN"])
    edited["contract_checksum"] = __import__("services.active8_release_training_contract",
                                             fromlist=["_checksum"])._checksum(
        {k: v for k, v in edited.items() if k != "contract_checksum"})
    with pytest.raises(ValueError, match="model_specs_mismatch|model_set_mismatch|group_set_mismatch"):
        validate_release_training_contract(edited)


@pytest.mark.parametrize("subset", [CORE4, THREE, NO_TREE])
def test_completion_and_reconciliation_follow_s(subset):
    contract = _contract(list(subset))
    receipts = _receipts(contract)
    assert validate_release_artifact_receipts(contract=contract, receipts=receipts)["models_required"] == len(subset)
    stage = {"status": "verified", "checksum": contract["contract_checksum"]}
    snapshot = {"business_date": "2026-12-06", "snapshot_id": "s:2026-12-06"}
    rebuilt = reconcile_release_artifact_receipts_from_immutable_metadata(
        contract_stage=stage, run_date="2026-12-06", dataset_snapshot=snapshot, raw_receipts=receipts)
    assert rebuilt["status"] == "complete" and tuple(rebuilt["receipts"]) == subset
    if len(subset) > 1:  # receipts that lost one model of S are not a smaller roster
        lost = dict(receipts)
        lost.pop(subset[0])
        with pytest.raises(ValueError, match="contract_checksum_mismatch|model_set_mismatch"):
            reconcile_release_artifact_receipts_from_immutable_metadata(
                contract_stage=stage, run_date="2026-12-06", dataset_snapshot=snapshot, raw_receipts=lost)


@pytest.mark.parametrize("models,ok", [
    (list(CORE4), True), (list(THREE), True), (list(NO_TREE), True), (list(roster_owner.LEGACY_MODELS), True),
    (["ExtraTrees", "LightGBM"], False), (["LightGBM", "XGBoost"], False), ([], False), (None, False),
    ({"LightGBM": 1}, False)])
def test_registry_accepts_the_contract_declared_roster(models, ok):
    from services.model_artifact_registry import _declared_release_roster
    assert _declared_release_roster(models) is ok


def _plan_manifest():
    evidence = {name: {"schema_version": "model-cpcv-evidence-v1", "method": "outer_purged_walk_forward_rank_ic",
                       "folds": 7, "decision": "PASS"} for name in THREE}
    return {"model_profile_schema_version": R33_PROFILE, "model_set": list(CANDIDATES),
            "aggregate": {"full_fit_eligible_models": list(CANDIDATES), "per_model_promotion_evidence": evidence}}


@pytest.mark.parametrize("subset,groups,trees", [
    (THREE, ["tree"], ["LightGBM"]), (NO_TREE, [], []), (CORE4, ["tree"], ["ExtraTrees", "LightGBM"])])
def test_dispatch_plan_fits_only_s_and_requires_evidence_only_for_s(subset, groups, trees, monkeypatch):
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda m: {"status": "not_ready"})
    plan = wf.build_oof_full_fit_dispatch_plan(_plan_manifest(), release_models=list(subset))
    assert plan["release_models"] == sorted(subset)
    assert plan["train_model_groups"] == groups and plan["tree_models"] == trees
    assert plan["artifact_lifecycle_targets"] == sorted(set(subset) & {"GNN", "TabM"})
    assert plan.get("deselected_models", []) == sorted(set(CANDIDATES) - set(subset))
    # ExtraTrees has no outer-OOF evidence here: only a roster that fits it may require it.
    assert plan["evidence_missing"] == (["ExtraTrees"] if "ExtraTrees" in subset else [])
    assert plan["promotion_eligible_models"] == sorted(set(subset) & set(THREE))
    assert plan["evidence_missing_or_failed"] == (["ExtraTrees"] if "ExtraTrees" in subset else [])
    assert set(plan["promotion_evidence"]) == set(subset) & set(THREE)
    assert wf._slot_ordered(plan["release_models"]) == list(subset)


def test_dispatch_plan_without_s_is_the_whole_candidate_plan(monkeypatch):
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda m: {"status": "not_ready"})
    whole = wf.build_oof_full_fit_dispatch_plan(_plan_manifest())
    assert whole == wf.build_oof_full_fit_dispatch_plan(_plan_manifest(), release_models=list(CANDIDATES))
    assert "deselected_models" not in whole and whole["release_models"] == sorted(CANDIDATES)
    for bad in (["Bogus"], ["GNN", "TabM"], ["TimeXer", "GNN"], []):
        with pytest.raises(ValueError, match="release_training_roster"):
            wf.build_oof_full_fit_dispatch_plan(_plan_manifest(), release_models=bad)


def test_release_roster_reads_no_training_constant_for_s(monkeypatch):
    from services.active8_release_model_profiles import model_profiles
    profiles = model_profiles(schema_version=R33_PROFILE)
    assert release_roster(profiles) == CANDIDATES and release_roster(profiles, list(THREE)) == THREE


# ---- N3: the tail guard hard set is TAIL_GUARD_HARD ∩ S ---------------------------------------

DATES = [f"2026-{m:02d}-{d:02d}" for m in (6, 7, 8) for d in range(1, 29)][:60]
SYMBOLS = [str(2000 + i) for i in range(24)]
POOL = {d: set(SYMBOLS[:20]) for d in DATES}


def _oof(models=(*CORE4, "XGBoost", "TimeXer"), invert=(), seed=11):
    rng = np.random.default_rng(seed)
    rows = []
    for i, day in enumerate(DATES[:-5]):
        target = rng.normal(0, 0.03, len(SYMBOLS))
        for model in models:
            noise = rng.normal(0, 0.03, len(SYMBOLS))
            sign = -1.0 if model in invert and i >= 22 else 1.0  # the last three folds (w2-w4)
            for j, symbol in enumerate(SYMBOLS):
                rows.append(dict(prediction_date=day, symbol=symbol, market_segment="LISTED", model_name=model,
                                 raw_score=float(sign * target[j] + noise[j]), target_return=float(target[j]),
                                 label_known_date=DATES[i + 5], fold_id=f"w{i // 11}",
                                 entry_limit_up=(j == 3 and i % 7 == 0)))
    return pl.DataFrame(rows)


def _receipts_for(oof):
    return [dict(fold_id=f, test_start=g["prediction_date"].min(), train_label_known_max="2026-01-01")
            for (f,), g in oof.group_by("fold_id")]


def _tail(models, oof):
    return r33_oof_checks.run_checks(oof=oof, models=models, fold_receipts=_receipts_for(oof), pool_by_date=POOL,
                                     new_fold_from=None, round_trip_cost=0.00585)["checks"]["tail_guard"]


def test_tail_guard_hard_set_is_the_intersection_with_s():
    without_tabm = _oof(models=("LightGBM", "ExtraTrees", "GNN"))
    guard = _tail(("LightGBM", "ExtraTrees", "GNN"), without_tabm)
    assert guard["passed"] is True and guard["hard_failures"] == [] and "TabM" not in guard["models"]
    assert {g["severity"] for g in guard["models"].values()} == {"warn"}
    inverted = _oof(invert=("TabM",))
    guard = _tail(CORE4, inverted)
    assert guard["models"]["TabM"]["severity"] == "hard"
    assert guard["hard_failures"] == ["TabM"] and guard["passed"] is False
    # The same inverted TabM rows outside S neither gate nor appear.
    assert _tail(THREE[:1] + ("GNN",), inverted)["passed"] is True


def test_run_checks_requires_the_roster():
    oof = _oof()
    with pytest.raises(TypeError):
        r33_oof_checks.run_checks(oof=oof, fold_receipts=_receipts_for(oof), pool_by_date=POOL,
                                  new_fold_from=None, round_trip_cost=0.00585)


# ---- core4 calibration, hinge/step tables and OOF checks stay byte-identical ---------------------
# Digests computed on origin/main 54dd283c (no models= parameter; MODELS = R33_MODELS) from the same
# synthetic cohort; the head passes the roster explicitly and must reproduce every byte.
# Card #538: calibration/hinge/step digests stay pinned via tie_rule="sequential_v0" for legacy
# byte-identity, while r33_oof_checks.run_checks uses the new aggregate_v1 PAVA tie-aggregation
# default (design.md §2.2), updating oof_checks_sha256 accordingly.

GOLDEN = {
    "calibration_bytes_sha256": "3c64b5d40f1c3fd4a887d0d28c5a4c94948cef247a38b4911ffa6491a15580ef",
    "calibration_payload_checksum": "ad36f6d83d77fe65d37ca0666bd35ef23a9fc7949bcacc408db3fc1d47160c5c",
    "hinge_table_bytes_sha256": "741f99a6df5757233f8859e1590117cbb89e0ecff46bcc12eef31b49b8fe6888",
    "step_table_bytes_sha256": "2bf30dd4a65a7a59e9572efac22f6196d46e81dba8762954b8ede552624e4a4d",
    "oof_checks_sha256": "d7b8b1f191daf4442d31b3f0ff4a4ad7daa47003ecdf24293ca90dae19e9fc47",
}


def test_core4_calibration_hinge_and_checks_are_byte_identical_to_main():
    oof = _oof()
    source = job.fit_calibration(oof=oof, pool_by_date=POOL, round_trip_cost=0.0018, models=CORE4,
                                 min_block_weight=job.MIN_BLOCK_DAYS,
                                 inputs={"cohort_id": "c1", "manifest_checksum": "m" * 64},
                                 tie_rule="sequential_v0")
    out = {"calibration_payload_checksum": source["payload_checksum"],
           "calibration_bytes_sha256": hashlib.sha256(json.dumps(source, sort_keys=True).encode()).hexdigest()}
    for name, estimator in (("hinge", serving.HINGE_ESTIMATOR), ("step", serving.ESTIMATOR)):
        table = serving.build_serving_table(source=copy.deepcopy(source), oof=oof, pool_by_date=POOL, estimator=estimator)
        out[name + "_table_bytes_sha256"] = hashlib.sha256(serving.table_bytes(table)).hexdigest()
    report = r33_oof_checks.run_checks(oof=oof, models=CORE4, fold_receipts=_receipts_for(oof), pool_by_date=POOL,
                                       new_fold_from=DATES[30], round_trip_cost=0.00585)
    out["oof_checks_sha256"] = hashlib.sha256(json.dumps(report, sort_keys=True, default=str).encode()).hexdigest()
    assert out == GOLDEN
    assert source["model_order"] == list(CORE4)


@pytest.mark.parametrize("subset", [THREE, NO_TREE, FIVE])
def test_serving_table_rebuilds_from_its_own_sealed_roster(subset):
    oof = _oof(models=(*CANDIDATES, "XGBoost"))
    source = job.fit_calibration(oof=oof, pool_by_date=POOL, round_trip_cost=0.0018, models=subset,
                                 min_block_weight=job.MIN_BLOCK_DAYS, inputs={"cohort_id": "c1"})
    assert source["model_order"] == list(subset)
    table = serving.build_serving_table(source=source, oof=oof, pool_by_date=POOL)
    assert table["model_order"] == list(subset)
    tampered = dict(source, model_order=list(CORE4))
    with pytest.raises(ValueError):
        serving.build_serving_table(source=tampered, oof=oof, pool_by_date=POOL)


# ---- review follow-ups: S reaches the trigger, the registry and the rebuild ------------------------

@pytest.mark.parametrize("subset", [THREE, NO_TREE, ("GNN",)])
def test_prebuilt_full_fit_binds_the_consensus_pool_for_any_s(subset, monkeypatch):
    """The prep-lineage contract needs the feature-pool checksum, so a roster without trees still
    verifies and binds the pool (it used to skip it and the contract build raised)."""
    import asyncio
    import sys
    import types
    from routers import retrain_trigger as rt
    from services import modal_client, training_source_preflight
    monkeypatch.setenv("GCS_BUCKET_NAME", "b")
    fake_storage = types.SimpleNamespace(Client=lambda: types.SimpleNamespace(bucket=lambda name: object()))
    import google.cloud
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setattr(google.cloud, "storage", fake_storage, raising=False)
    monkeypatch.setattr(rt, "_verify_prebuilt_canonical_prep", lambda **kw: {
        "schema_version": "active8-canonical-adjusted-prep-v3-test", "gcs_prefix": "p", "sequence_gcs_prefix": "q",
        "batch_count": 3, "producer_source_sha": "a" * 40, "manifest_checksum": "b" * 64})
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda bucket, **kw: {})
    monkeypatch.setattr(rt, "_verify_prebuilt_sequence_prep", lambda **kw: {
        "gcs_prefix": "q", "batch_count": 2, "manifest_checksum": "c" * 64})
    pools = []

    def pool(**kw):
        pools.append(kw["path"])
        return {"path": kw["path"], "artifact_checksum": "d" * 64}
    monkeypatch.setattr(rt, "_verify_prebuilt_feature_pool", pool)
    monkeypatch.setattr(rt, "_runtime_source_sha", lambda: "0123456789abcdef0123456789abcdef01234567")
    monkeypatch.setattr(rt, "_upsert_retrain_status", lambda *a, **k: None)
    sent = {}

    async def orchestrator(*, payload, fire_and_forget):
        sent.update(payload)
        return {"function_call_id": "fc-1"}
    monkeypatch.setattr(modal_client, "retrain_orchestrator", orchestrator)
    groups, targets = normalize_release_execution_scope([], [], model_profile_schema_version=R33_PROFILE,
                                                        models=list(subset))
    req = rt.UniversalRetrainTriggerRequest(
        candidate_type="oof_full_fit_release", model_profile_schema_version=R33_PROFILE,
        train_model_groups=groups, artifact_lifecycle_targets=targets, artifact_lifecycle_only=not groups,
        release_roster=list(subset), prebuilt_prep_gcs_prefix="p", prebuilt_prep_manifest_checksum="b" * 64,
        prebuilt_prep_source_manifest_checksum="e" * 64, prebuilt_prep_source_cohort_id="c-r33",
        prebuilt_feature_pool_path="walk_forward/oof_cohorts/c-r33/full_fit/feature_pool.json",
        prebuilt_feature_pool_checksum="d" * 64)
    asyncio.run(rt._dispatch_prebuilt_oof_full_fit(req=req, request=None, run_id="r", run_date="2026-12-06",
                                                   lock_key="k"))
    assert pools == ["walk_forward/oof_cohorts/c-r33/full_fit/feature_pool.json"]
    contract = sent["release_training_contract"]
    assert tuple(contract["models"]) == subset and contract["input_lineage"]["feature_pool_checksum"] == "d" * 64
    assert sent["train_model_groups"] == groups and sent["artifact_lifecycle_only"] is (not groups)


def _release_row(models):
    from test_model_artifact_registry import _oof_full_fit_release_row
    row = _oof_full_fit_release_row(model_name=models[0])
    offline = json.loads(row["offline_evidence_json"])
    offline["registration"]["release_training_contract"]["models"] = list(models)
    offline["registration"]["release_model_completion"].update(models_completed=len(models),
                                                               models_required=len(models))
    return {**row, "offline_evidence_json": json.dumps(offline)}


@pytest.mark.parametrize("models,ok", [(CORE4, True), (THREE, True), (NO_TREE, True), (FIVE, True),
                                       (("TabM", "LightGBM"), False)])
def test_full_fit_base_artifact_accepts_its_contract_declared_s(models, ok):
    from services import model_artifact_registry as registry
    assert registry._offline_oof_full_fit_base_artifact(_release_row(models)) is ok


@pytest.mark.parametrize("subset", [CORE4, THREE, NO_TREE])
def test_release_lifecycle_owns_the_record_of_an_s_release(subset):
    from services import model_artifact_registry as registry
    stage = {"status": "verified", "checksum": "c" * 64, "models": list(subset)}
    payload = {"run_id": "run-root", "candidate_version": "v1",
               "oof_lifecycle_resume": {"schema_version": "active8-oof-lifecycle-resume-v1"},
               "stages": {"release_training_contract": stage, "release_model_completion": {
                   "status": "complete", "models_completed": len(subset), "models_required": len(subset),
                   "contract_checksum": "c" * 64, "receipts": {name: {} for name in subset}}}}
    record = registry._artifact_record_from_registration(
        payload_dict=payload, model_name=subset[0], raw_registration={"version": "v1", "training_run_id": "child"},
        candidate_type="oof_full_fit_release", now="2026-12-06T00:00:00Z", source="train_stage")
    assert record["training_run_id"] == "run-root"
    registration = json.loads(record["offline_evidence_json"])["registration"]
    assert registration["artifact_training_run_id"] == "child"


def _followup_payload(subset, declared):
    split = [name for name in subset if name not in ("TabM", "GNN", "iTransformer")]
    return {"candidate_type": "oof_full_fit_release", "run_date": "2026-12-06",
            "oof_lifecycle_resume": {"schema_version": "active8-oof-lifecycle-resume-v1"},
            "stages": {"train": {"artifact_registrations": {name: {"model": name} for name in split}},
                       "artifact_lifecycle": {"results": {name: {"model": name} for name in subset if name not in split}},
                       "release_training_contract": {"status": "verified", "models": list(declared)}}}


@pytest.mark.parametrize("subset", [THREE, NO_TREE, FIVE])
def test_completion_rebuild_follows_the_contract_declared_s(subset, monkeypatch):
    from routers import retrain_followup as followup
    seen = []

    def reconcile(**kwargs):
        seen.append(tuple(kwargs["raw_receipts"]))
        return {"status": "complete", "contract_checksum": "c" * 64, "models_completed": len(subset),
                "receipts": kwargs["raw_receipts"]}
    monkeypatch.setattr(followup, "reconcile_release_artifact_receipts_from_immutable_metadata", reconcile)
    assert followup._reconcile_release_completion_payload(_followup_payload(subset, subset),
                                                          dataset_snapshot={})["status"] == "complete"
    assert seen == [subset]
    # Receipts that are not the declared roster (one model lost) are refused, not a smaller S.
    with pytest.raises(ValueError):
        followup._reconcile_release_completion_payload(_followup_payload(subset[1:], subset), dataset_snapshot={})


@pytest.mark.parametrize("subset", [CORE4, THREE, NO_TREE])
def test_release_rebuild_endpoint_writes_the_s_records(subset, monkeypatch):
    import asyncio
    from routers import retrain_followup as followup
    payload = _followup_payload(subset, subset)
    payload["stages"]["release_training_contract"]["checksum"] = "c" * 64

    class Ops:
        def __init__(self):
            self.receipt = None

        def query(self, sql, params):
            if "active8_release_completion_rebuild" in sql:
                return [{"payload_summary": self.receipt, "status": "completed"}]
            return [{"idempotency_key": "run-1", "payload_summary": json.dumps(payload)}]

        def execute(self, sql, params):
            self.receipt = params[2]
    monkeypatch.setattr(followup, "OPS_D1_CLIENT", Ops())
    monkeypatch.setattr(followup, "_check_token", lambda request: None)
    monkeypatch.setattr(followup, "latest_dataset_snapshot", lambda **kw: {"snapshot_id": "s"})
    monkeypatch.setattr(followup, "hydrate_retrain_followup_artifact_metadata", lambda p: p)
    monkeypatch.setattr(followup, "reconcile_release_artifact_receipts_from_immutable_metadata", lambda **kw: {
        "status": "complete", "contract_checksum": "c" * 64, "models_completed": len(subset),
        "receipts": kw["raw_receipts"]})
    records = [{"artifact_id": f"{name}:v1", "model_name": name, "checksum": "x", "training_run_id": "run-1",
                "source_run_date": "2026-12-06"} for name in subset]
    monkeypatch.setattr(followup, "build_artifact_records_from_retrain_followup", lambda p: records)
    monkeypatch.setattr(followup, "upsert_artifact_records", lambda rows: {"written": len(rows), "errors": []})
    monkeypatch.setattr(followup, "list_artifacts_by_ids", lambda ids: records)
    result = asyncio.run(followup.retrain_followup_release_rebuild(
        followup.RetrainFollowupReleaseRebuildRequest(run_id="run-1", dry_run=False), request=None))
    assert result["release_completion_rebuild"]["receipt_id"] == "run-1:active8-release-completion-rebuild-v1"


def test_full_fit_receipt_of_another_roster_is_not_reused(monkeypatch):
    """A same-cutoff receipt sealed for core4 must not lend its run's rows to S."""
    import asyncio
    from services import active8_full_fit_reuse
    plan = {"status": "ready", "tree_models": [], "release_models": sorted(THREE),
            "deselected_models": ["ExtraTrees"], "promotion_eligible_models": [], "artifact_lifecycle_targets": [],
            "train_model_groups": ["tree"], "model_profile_schema_version": R33_PROFILE, "promotion_evidence": {}}
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda manifest, **_: plan)
    monkeypatch.setattr(active8_full_fit_reuse, "find_prior_full_fit_receipt", lambda **kwargs: None)
    monkeypatch.setattr(active8_full_fit_reuse, "full_fit_input_identity", lambda manifest, plan: {"id": 1})
    receipt = {"run_id": "run-core4", "release_models": sorted(CORE4), "status": "dispatched",
               "cohort_id": "c-r33", "knowledge_cutoff_date": "2026-10-30"}

    class Blob:
        def __init__(self, path):
            self.path = path

        def exists(self):
            return self.path.endswith("/2026-10-30.json")

        def download_as_text(self):
            return json.dumps(receipt)

        def upload_from_string(self, *a, **k):
            if self.exists():
                raise AssertionError("a mismatched roster must not rewrite the receipt")

    class Bucket:
        def blob(self, path):
            return Blob(path)

    def no_query(*a, **k):
        raise AssertionError("the other roster's run rows must not be read")
    monkeypatch.setattr(wf.LEARNING_D1_CLIENT, "query", no_query)
    out = asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest={"cohort_id": "c-r33", "end_date": "2026-10-20", "manifest_checksum": "m"},
        knowledge_cutoff_date="2026-10-30", bucket=Bucket(), lifecycle_cadence="monthly",
        candidate_only=True, release_models=list(THREE)))
    assert out["reason"] == "full_fit_receipt_release_roster_mismatch" and out["training_dispatched"] is False
