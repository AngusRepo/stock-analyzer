"""Wei 2026-12-06: LightGBM_MKT9/16, TabM_MKT0/16 (formal challengers) and LightGBM_MKT18/TabM_MKT18 (OOF-only)
are no longer trained, candidates, released or served. The live 2026-12 cohort - a seven-family manifest whose
windows still hold those slots' fold OOF, a v1 selection receipt naming them as candidates, and a sealed roster
of three families + five allow-listed challengers - must still resume, full-fit, register and cut over."""
import asyncio
import hashlib
import json
from copy import deepcopy

import pytest

from services import alpha_model_roster as roster
from services import r33_roster_selection as sel

RETIRED = ("LightGBM_MKT9", "LightGBM_MKT16", "TabM_MKT0", "TabM_MKT16", "LightGBM_MKT18", "TabM_MKT18")
# The 2026-12 sealed roster (slot order) and its seven-family training model_set.
DECEMBER = ("LightGBM", "ExtraTrees", "TabM", "LightGBM_MKT0", "ExtraTrees_MKT0", "ExtraTrees_MKT9",
            "ExtraTrees_MKT16", "TabM_MKT9")
SEVEN = roster.R33_SEVEN_FAMILY_MODELS
# The December receipt's candidates: the seven families and the nine formal challengers of that cohort.
DECEMBER_CANDIDATES = (*SEVEN, "LightGBM_MKT0", "LightGBM_MKT9", "LightGBM_MKT16", "ExtraTrees_MKT0", "ExtraTrees_MKT9",
                       "ExtraTrees_MKT16", "TabM_MKT0", "TabM_MKT9", "TabM_MKT16")


def test_the_trimmed_aliases_are_never_trained_candidates_or_servable():
    for name in RETIRED:
        assert name not in roster.R33_CHALLENGER_MODELS and name not in roster.R33_CANDIDATE_MODELS
        assert name not in roster.SERVABLE_MODELS and name not in roster.R33_SLOT_ORDER
        assert name not in roster.R33_CHALLENGER_SLOTS.values() and name not in roster.R33_CHALLENGER_BASE
        assert not roster.is_r33_roster(["LightGBM", name])
    assert set(roster.R33_RETIRED_CHALLENGER_SLOTS.values()) == set(RETIRED)
    assert roster.R33_CHALLENGER_MODELS == (
        "LightGBM_MKT0", "ExtraTrees_MKT0", "ExtraTrees_MKT9", "ExtraTrees_MKT16",
        "TabM_MKT9", "ExtraTrees_MKT18", "ExtraTrees_MKT16O", "ExtraTrees_MKT18O", "LightGBM_NOETF",
        "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "MASTER_RESID3",
        "LightGBM_NOTECH_MKT16O", "LightGBM_CHIPFUND_MKT16O", "LightGBM_H20_MKT16O",
        "ModernNCA_MKT16O", "MASTER_MKT16O", "MASTER_RESID3_MKT16O", "LightGBM_NOETF_CRASH",
    )
    from services.active8_release_model_profiles import challenger_profiles
    from services.formal_feature_contract import R33_PROFILE
    assert not set(challenger_profiles(schema_version=R33_PROFILE)) & set(RETIRED)


def test_the_december_roster_still_validates_and_serves():
    assert roster.validate_r33_roster(DECEMBER) == DECEMBER
    assert roster.r33_slot_order(set(DECEMBER)) == DECEMBER
    assert roster.serving_roster_order(set(DECEMBER), published=list(DECEMBER)) == DECEMBER
    assert roster.validate_order(DECEMBER) == DECEMBER and set(DECEMBER) <= roster.SERVABLE_MODELS
    assert roster.model_order(SEVEN, complete=True) == SEVEN


def _december_receipt(cohort_id="c-r33", manifest_checksum="m" * 64):
    """A v1 (gate-only) receipt of the 2026-12 cohort: its candidates name the retired challengers."""
    return {"schema_version": "r33-roster-selection-v1", "rule": {"rule": "absolute-per-model-gate-v1"}, "seed": 1,
            "candidates": list(DECEMBER_CANDIDATES), "folds": ["w0"],
            "gate": {"signal_days": 5, "rw_family": list(DECEMBER),
                     "models": {m: {"model_name": m, "in_roster": m in DECEMBER} for m in DECEMBER_CANDIDATES}},
            "passed_per_model": list(DECEMBER), "selected": list(DECEMBER),
            "composite": {"models": list(DECEMBER), "passed": True}, "status": "selected", "reasons": [],
            "serving_at_selection": None, "serving_kept": None, "nested_report": None,
            "block_precheck": {}, "block_precheck_receipt": {"status": "ok", "through": "2026-10-23",
                                                              "results": dict.fromkeys(DECEMBER_CANDIDATES[7:])},
            "cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "knowledge_cutoff_date": "2026-10-30"}


def test_a_december_v1_receipt_naming_retired_candidates_still_admits_and_publishes_its_s():
    from services.r33_monthly_lifecycle import _canonical
    receipt = _december_receipt()
    raw = _canonical(receipt).encode()
    stamp = sel.selection_stamp(cohort_id="c-r33", manifest_checksum="m" * 64,
                                receipt_checksum=hashlib.sha256(raw).hexdigest())
    resume = {"cohort_id": "c-r33", "source_manifest_checksum": "m" * 64}
    for model in DECEMBER:
        assert sel.selection_admission(model_name=model, stamp=stamp, resume=resume, contract_models=DECEMBER,
                                       receipt_bytes=raw) is None
    body = sel.evidence(receipt)
    assert [row["model_name"] for row in body["candidates"]] == list(DECEMBER_CANDIDATES)
    assert body["selected"] == list(DECEMBER) and body["stepwise"] is None


def test_the_reader_skips_the_retired_slots_of_a_december_manifest():
    """Every retired slot of a December window holds a ready fold artifact; none is downloaded."""
    import io
    import numpy as np

    def npz(name):
        buf = io.BytesIO()
        np.savez(buf, metadata=np.array(json.dumps({"cohort_id": "c-r33", "fold_id": "w0", "model_name": name})),
                 dates=np.array(["2026-09-01"] * 3), symbols=np.array(["1101", "1102", "1103"]),
                 raw_scores=np.arange(3, dtype=float), targets=np.arange(3, dtype=float))
        return buf.getvalue()
    kept = {slot: alias for slot, alias in roster.R33_CHALLENGER_SLOTS.items() if alias in DECEMBER}
    store = {f"a/{slot}.npz": npz(alias) for slot, alias in kept.items()}
    metrics = {slot: {"status": "ready", "oof_artifact": f"a/{slot}.npz", "model": alias,
                      "artifact_checksum": hashlib.sha256(store[f"a/{slot}.npz"]).hexdigest()}
               for slot, alias in kept.items()}
    metrics.update({slot: {"status": "ready", "oof_artifact": "a/never-read.npz", "artifact_checksum": "0" * 64}
                    for slot in roster.R33_RETIRED_CHALLENGER_SLOTS})

    class Bucket:
        def blob(self, name):
            assert name in store, f"retired slot artifact read: {name}"
            return type("B", (), {"download_as_bytes": lambda self: store[name]})()
    manifest = {"cohort_id": "c-r33", "windows": [{"window_id": 0, "test_range": ["2026-09-01", "2026-09-30"],
                                                   "challenger_metrics": metrics}]}
    rows, attestations = sel.load_challenger_oof(manifest, bucket=Bucket())
    assert set(attestations) == {alias for alias in DECEMBER if alias in roster.R33_CHALLENGER_BASE}
    assert {row["model_name"] for row in rows} == set(attestations)


def _december_manifest():
    from test_r33_monthly_lifecycle import _release_evidence
    return {"cohort_id": "c-r33", "model_set": list(SEVEN), "test_window_days": 21, "end_date": "2026-10-23",
            "manifest_checksum": "m" * 64, "sequence_gcs_prefix": "seq", "windows": [],
            "prep_gcs_prefix": "universal/prep-c/", "prep_manifest": {"manifest_checksum": "p" * 64},
            "aggregate": {"per_model_promotion_evidence": {m: _release_evidence() for m in SEVEN},
                          "challenger_promotion_evidence": {m: _release_evidence() for m in DECEMBER[3:]}}}


def test_a_december_manifest_and_v1_receipt_resume_through_the_lifecycle_to_the_full_fit(monkeypatch):
    from services.r33_monthly_lifecycle import _canonical
    from test_r33_monthly_lifecycle import Bucket, Learning, _patch_lifecycle, _run
    calls, seen = _patch_lifecycle(monkeypatch, manifest=_december_manifest(),
                                   full_fit={"status": "dispatched", "retry_required": True, "reason": "r33_full_fit_pending"})
    bucket = Bucket()
    bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"] = _canonical(_december_receipt()).encode()
    learning = Learning()
    result = _run(bucket, learning=learning)
    assert result["status"] == "pending" and result["reason"] == "r33_full_fit_pending"
    assert "selection_runs" not in seen and "precheck_payloads" not in seen  # the sealed receipt is read, not redone
    assert result["r33_roster_selection"]["selected"] == list(DECEMBER)
    [dispatch] = calls["dispatch"]
    assert dispatch["release_models"] == DECEMBER and dispatch["signal_date_max"] == "2026-10-23"
    checks = json.loads(bucket.store["r33/monthly_candidates/c-r33/oof_checks.json"])
    assert checks["roster"] == list(DECEMBER)


def test_a_new_selection_on_a_seven_family_manifest_names_its_own_families_and_the_allow_list(monkeypatch):
    from test_r33_monthly_lifecycle import Bucket, _patch_lifecycle, _run
    _, seen = _patch_lifecycle(monkeypatch, manifest=_december_manifest(), checks_status="fail")
    _run(Bucket())
    assert tuple(seen["selection_kwargs"]["candidates"]) == (*SEVEN, *roster.R33_CHALLENGER_MODELS)
    from services import r33_monthly_lifecycle as life
    assert seen["precheck_payloads"][0]["aliases"] == [*roster.R33_MARKET_CHALLENGER_MODELS, *life.MASTER_PRECHECK_ALIASES]


@pytest.mark.parametrize(
    "bad_model_set",
    [
        [],
        ["ExtraTrees", "LightGBM"],
        ["LightGBM", "XGBoost"],
        ["LightGBM", "DLinear"],
        ["LightGBM", "LightGBM_NOETF"],
        ["LightGBM", "Unknown"],
    ],
)
def test_an_unknown_cohort_model_set_still_fails_the_lifecycle(monkeypatch, bad_model_set):
    from test_r33_monthly_lifecycle import Bucket, _patch_lifecycle, _run
    manifest = {**_december_manifest(), "model_set": bad_model_set}
    _patch_lifecycle(monkeypatch, manifest=manifest)
    with pytest.raises(ValueError, match="r33_manifest_contract_invalid"):
        _run(Bucket())


def test_a_disabled_family_subset_manifest_passes_lifecycle_and_drops_excluded_families_from_candidates(monkeypatch):
    """Card #865 (TY-11): R33_FAMILY_DISABLED over original families produces a valid subset
    manifest.model_set (e.g. LightGBM + ExtraTrees only); lifecycle accepts it and only submits
    those active families + challengers to roster selection."""
    from test_r33_monthly_lifecycle import Bucket, _patch_lifecycle, _run
    subset = ["LightGBM", "ExtraTrees"]
    manifest = {**_december_manifest(), "model_set": subset}
    _, seen = _patch_lifecycle(monkeypatch, manifest=manifest, checks_status="fail")
    _run(Bucket())
    assert tuple(seen["selection_kwargs"]["candidates"]) == (*subset, *roster.R33_CHALLENGER_MODELS)


@pytest.fixture
def no_consensus(monkeypatch):
    import routers.walk_forward as wf
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda m: {"status": "not_ready"})
    return wf


def test_the_full_fit_plan_of_a_december_manifest_uses_the_seven_family_profiles(no_consensus):
    from services.formal_feature_contract import R33_PROFILE
    wf = no_consensus
    manifest = {**_december_manifest(), "model_profile_schema_version": R33_PROFILE}
    manifest["aggregate"]["full_fit_eligible_models"] = list(SEVEN)
    plan = wf.build_oof_full_fit_dispatch_plan(manifest, release_models=list(DECEMBER))
    assert plan["release_models"] == sorted(DECEMBER) and plan["cohort_model_set"] == sorted(SEVEN)
    assert plan["deselected_models"] == sorted(set(SEVEN) - set(DECEMBER)) and "ALSTM" not in plan["deselected_models"]
    assert plan["challenger_models"] == list(DECEMBER[3:]) and plan["evidence_missing"] == []
    assert wf._slot_ordered(plan["release_models"]) == list(DECEMBER)
    # S == the whole seven-family set: still a named roster (the current profiles also hold ALSTM).
    whole = wf.build_oof_full_fit_dispatch_plan(manifest, release_models=list(SEVEN))
    assert whole["cohort_model_set"] == sorted(SEVEN) and "deselected_models" not in whole
    # A manifest of the current training roster is unchanged (no cohort_model_set).
    current = {**manifest, "model_set": list(roster.R33_MODELS)}
    current["aggregate"] = {**manifest["aggregate"], "per_model_promotion_evidence": {
        **manifest["aggregate"]["per_model_promotion_evidence"], "ALSTM": manifest["aggregate"]["per_model_promotion_evidence"]["GNN"]}}
    assert "cohort_model_set" not in wf.build_oof_full_fit_dispatch_plan(current, release_models=list(DECEMBER))


def test_the_full_fit_request_of_a_seven_family_s_names_its_roster(monkeypatch):
    import routers.walk_forward as wf
    from test_r33_monthly_lifecycle import Bucket, _patch_dispatch, _plan
    _patch_dispatch(monkeypatch)
    plan = {**_plan(), "release_models": sorted(SEVEN), "cohort_model_set": sorted(SEVEN)}
    monkeypatch.setattr(wf, "build_oof_full_fit_dispatch_plan", lambda manifest, **_: plan)
    from routers import retrain_trigger
    from services import training_source_preflight
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda bucket, **kw: {})
    seen = {}

    async def trigger(req, request=None):
        seen["request"] = req
        return {"status": "triggered", "run_id": "run-1"}
    monkeypatch.setattr(retrain_trigger, "trigger_universal_retrain", trigger)
    asyncio.run(wf.dispatch_oof_full_fit_training(
        manifest={"cohort_id": "c-r33", "end_date": "2026-10-20", "manifest_checksum": "m"},
        knowledge_cutoff_date="2026-10-30", bucket=Bucket(), lifecycle_cadence="monthly",
        signal_date_max="2026-10-23", candidate_only=True, release_models=list(SEVEN)))
    assert seen["request"].release_roster == list(SEVEN)


def test_a_december_release_contract_still_validates():
    """The December full-fit's contract bound the seven-family profiles and the five challengers' profiles."""
    from services.active8_release_training_contract import (
        _checksum, build_release_training_contract, validate_release_training_contract)
    from services.formal_feature_contract import R33_PROFILE
    contract = build_release_training_contract(
        run_date="2026-12-06", dataset_snapshot={"business_date": "2026-12-06", "snapshot_id": "s:2026-12-06"},
        producer_source_sha="0123456789abcdef0123456789abcdef01234567", model_profile_schema_version=R33_PROFILE,
        models=list(DECEMBER))
    assert validate_release_training_contract(contract)["models"] == list(DECEMBER)
    december = {k: v for k, v in contract.items() if k != "contract_checksum"}
    december["model_profiles"] = {k: v for k, v in december["model_profiles"].items() if k in SEVEN}
    december["contract_checksum"] = _checksum(december)
    assert set(validate_release_training_contract(december)["challenger_profiles"]) == set(DECEMBER[3:])


def test_the_sealed_december_bundle_prepares_a_cutover():
    """Fallback if the next cohort fails: tools/r33_cutover_switch.py prepare on the sealed December bundle."""
    from services import r33_switch
    from services.r33_crossfit_serving import ESTIMATOR
    from services.r33_isotonic_calibration import build_payload, pava
    from test_r33_switch import _inputs, _sanity
    inputs = _inputs()
    bundle = deepcopy(inputs["bundle"])
    bundle["artifacts"] = {m: {"artifact_id": f"{m}:c1", "version": m + "-v1", "checksum": "sha256:" + "a" * 64,
                               "artifact_path": f"gs://x/{m}", "metadata_path": f"gs://x/{m}.json",
                               "state": "offline_passed"} for m in DECEMBER}
    table = build_payload(model_order=DECEMBER, blocks=pava([-1.0, -0.2, 0.3, 1.0], [-0.02, 0.0, 0.01, 0.03], [1] * 4),
                          variant="mean_z", horizon_sessions=5,
                          inputs={"estimator": ESTIMATOR, "source_calibration_checksum": "5" * 64}, diagnostics={})
    inputs.update(bundle=bundle, serving_table=table, serving_sanity=_sanity(table, inputs["merged_config"]["fees"]))
    packet = r33_switch.prepare(**inputs)
    assert packet["roster"]["model_order"] == list(DECEMBER) == packet["ensemble"]["model_order"]
    r33_switch.seal(packet)
    r33_switch.validate_packet(packet, now=inputs["now"], nonregression_thresholds=inputs["nonregression_thresholds"])
