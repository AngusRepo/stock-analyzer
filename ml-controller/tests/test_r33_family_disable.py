"""Card #713-D4F (#723) + Card #865 (TY-11) tests:
- R33_FAMILY_DISABLED env parsing (all 10 R33_MODELS families, subtract-only, >= 1 active family, invalid tokens fail closed)
- Cohort tag & model_set propagation into walk_forward dispatch.json and orchestrator_payload (Modal + Colab)
- build_oof_full_fit_dispatch_plan across historical and disabled-family R33 model_sets + mode (b) challengers
- r33_monthly_lifecycle manifest admission, RW family size m = 30 - k, O-arm exclusion non-blocking (SPEC risk 11), and serving fail-closed
- r33_monthly_lifecycle mkt16 precheck propagation to mode (b) variants & C6 cross-env guard with new families
"""
from __future__ import annotations

import asyncio
import json

import pytest
from fastapi import HTTPException

import routers.walk_forward as wf
from services.alpha_model_roster import (
    R33_COHORT_MODEL_SETS,
    R33_EIGHT_FAMILY_MODELS,
    R33_MODELS,
    R33_SEVEN_FAMILY_MODELS,
)
from services.formal_feature_contract import FEATURE131_SEMANTIC, R33_PROFILE
from services.r33_monthly_lifecycle import (
    _effective_block_precheck_refusals,
    evaluate_cross_env_full_fit_guard,
)


def test_r33_family_disabled_four_valid_combinations_all_in_cohort_model_sets(monkeypatch):
    cases = [
        (None, R33_MODELS),
        ("", R33_MODELS),
        ("   ", R33_MODELS),
        ("ModernNCA", (*R33_EIGHT_FAMILY_MODELS, "MASTER")),
        ("MASTER", (*R33_EIGHT_FAMILY_MODELS, "ModernNCA")),
        ("ModernNCA,MASTER", R33_EIGHT_FAMILY_MODELS),
        (" MASTER , ModernNCA ", R33_EIGHT_FAMILY_MODELS),
    ]
    tags = {}
    for raw, expected in cases:
        if raw is None:
            monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)
        else:
            monkeypatch.setenv("R33_FAMILY_DISABLED", raw)
        got = wf._r33_active_training_model_set()
        assert got == expected
        assert got in R33_COHORT_MODEL_SETS
        tags[expected] = wf.r33_roster_cohort_tag(got)
    # All 4 distinct rosters produce 4 distinct cohort tags (no GCS collision on 12/28 rollback).
    assert len(set(tags.values())) == 4
    assert tags[R33_MODELS] == wf.R33_ROSTER_COHORT_TAG


@pytest.mark.parametrize(
    "bad_value",
    [
        "XGBoost",
        "DLinear",
        "LightGBM_NOETF",
        "ExtraTrees_MKT16O",
        "MASTER_RESID3",
        "modernnca",
        "lightgbm",
        "ModernNCA,Unknown",
        "MASTER,XGBoost",
        ",",
        "ModernNCA,",
        ",MASTER",
        "LightGBM,,TabM",
    ],
)
def test_r33_family_disabled_rejects_invalid_tokens(monkeypatch, bad_value):
    monkeypatch.setenv("R33_FAMILY_DISABLED", bad_value)
    with pytest.raises(ValueError, match="r33_family_disable_invalid"):
        wf._r33_disabled_families()
    with pytest.raises(ValueError, match="r33_family_disable_invalid"):
        wf._r33_active_training_model_set()


def test_r33_family_disabled_supports_all_ten_families_and_requires_min_one_active(monkeypatch):
    """Card #865 (TY-11): R33_FAMILY_DISABLED accepts any proper subset of all 10 R33_MODELS
    families (subtract-only, preserving R33_SLOT_ORDER), requires >= R33_MIN_ACTIVE_FAMILIES (1)
    remaining family, and fails closed if all families are disabled."""
    from services.alpha_model_roster import (
        R33_SLOT_ORDER,
        is_r33_training_model_set,
        validate_r33_roster,
        validate_r33_training_model_set,
    )

    assert wf.R33_DISABLEABLE_FAMILIES == frozenset(R33_MODELS)
    assert len(wf.R33_DISABLEABLE_FAMILIES) == 10
    assert wf.R33_MIN_ACTIVE_FAMILIES == 1

    # 1. Each of the 10 base families can be disabled individually, producing 10 distinct cohort tags.
    tags = {}
    for fam in R33_MODELS:
        monkeypatch.setenv("R33_FAMILY_DISABLED", fam)
        assert wf._r33_disabled_families() == (fam,)
        active = wf._r33_active_training_model_set()
        expected = tuple(m for m in R33_MODELS if m != fam)
        assert active == expected
        assert len(active) == len(R33_MODELS) - 1
        assert is_r33_training_model_set(active)
        assert validate_r33_training_model_set(active) == active
        assert validate_r33_roster(active) == active
        assert active == tuple(m for m in R33_SLOT_ORDER if m in active)
        tags[fam] = wf.r33_roster_cohort_tag(active)
    assert len(set(tags.values())) == len(R33_MODELS)
    assert wf.R33_ROSTER_COHORT_TAG not in tags.values()

    # 2. Multi-family disable across original 8 + new 2, reversed order + whitespace + duplicates.
    monkeypatch.setenv("R33_FAMILY_DISABLED", " MASTER , LightGBM , TimeXer , LightGBM ")
    assert wf._r33_disabled_families() == ("LightGBM", "TimeXer", "MASTER")
    active_multi = wf._r33_active_training_model_set()
    assert active_multi == tuple(m for m in R33_MODELS if m not in {"LightGBM", "TimeXer", "MASTER"})
    assert set(active_multi) < set(R33_MODELS)

    # 3. Disabling 9 of 10 families (leaving exactly 1 = R33_MIN_ACTIVE_FAMILIES) succeeds.
    for survivor in ("LightGBM", "ExtraTrees", "TimeXer", "ALSTM", "MASTER"):
        disabled_9 = ",".join(m for m in R33_MODELS if m != survivor)
        monkeypatch.setenv("R33_FAMILY_DISABLED", disabled_9)
        assert wf._r33_active_training_model_set() == (survivor,)

    # 4. Disabling ALL 10 families fails closed (empty active model_set refused).
    monkeypatch.setenv("R33_FAMILY_DISABLED", ",".join(R33_MODELS))
    assert wf._r33_disabled_families() == R33_MODELS
    with pytest.raises(ValueError, match="r33_family_disable_invalid:min_active_families_not_met"):
        wf._r33_active_training_model_set()


def test_active8_lifecycle_models_includes_modernnca_and_master():
    assert "ModernNCA" in wf._ACTIVE8_LIFECYCLE_MODELS
    assert "MASTER" in wf._ACTIVE8_LIFECYCLE_MODELS
    assert "ModernNCA" in wf._ACTIVE8_FULL_FIT_MODELS
    assert "MASTER" in wf._ACTIVE8_FULL_FIT_MODELS


def _manifest_for_model_set(model_set: tuple[str, ...], *, challengers: tuple[str, ...] = ()) -> dict:
    windows = [
        {
            "window_id": wid,
            "train_range": ["2025-01-02", f"2025-0{wid + 2}-28"],
            "test_range": [f"2025-0{wid + 3}-01", f"2025-0{wid + 3}-20"],
        }
        for wid in range(5)
    ]
    ev = {
        "decision": "PASS",
        "fold_count": 5,
        "folds_passed": 5,
        "mean_oos_ic": 0.08,
        "oos_samples": 5000,
    }
    return {
        "schema_version": "active8-oof-cohort-manifest-v5",
        "cohort_id": "cohort-d4f-test",
        "status": "ready",
        "generation_mode": "purged_oof",
        "model_profile_schema_version": R33_PROFILE,
        "model_set": list(model_set),
        "windows": windows,
        "prep_manifest": {
            "schema_version": "active8-canonical-adjusted-prep-v3",
            "manifest_checksum": "a" * 64,
            "feature_semantic_version": FEATURE131_SEMANTIC,
            "producer_source_sha": "b" * 40,
        },
        "sequence_manifest": {
            "schema_version": "active8-long-history-sequence-prep-v2",
            "manifest_checksum": "c" * 64,
            "producer_source_sha": "b" * 40,
        },
        "aggregate": {
            "per_model_promotion_evidence": {m: dict(ev) for m in model_set},
            "full_fit_eligible_models": list(model_set),
            "challenger_promotion_evidence": {c: dict(ev) for c in challengers},
        },
    }


@pytest.mark.parametrize(
    "model_set,expect_cohort_key",
    [
        (R33_SEVEN_FAMILY_MODELS, True),
        (R33_EIGHT_FAMILY_MODELS, True),
        ((*R33_EIGHT_FAMILY_MODELS, "ModernNCA"), True),
        ((*R33_EIGHT_FAMILY_MODELS, "MASTER"), True),
        (tuple(m for m in R33_MODELS if m != "LightGBM"), True),
        (tuple(m for m in R33_MODELS if m not in {"LightGBM", "ExtraTrees", "TimeXer", "PatchTST"}), True),
        (("ExtraTrees",), True),
        (R33_MODELS, False),
    ],
)
def test_build_oof_full_fit_dispatch_plan_accepts_every_valid_r33_cohort_model_set(
    monkeypatch, model_set, expect_cohort_key
):
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda manifest: {"status": "ready"})
    monkeypatch.setattr(
        "services.r33_roster_selection.release_evidence_gap",
        lambda ev, min_folds: None,
    )
    manifest = _manifest_for_model_set(model_set, challengers=("LightGBM_NOTECH", "MASTER_RESID3"))
    plan = wf.build_oof_full_fit_dispatch_plan(manifest)
    assert set(plan["release_models"]) == set(model_set)
    assert ("cohort_model_set" in plan) is expect_cohort_key
    if expect_cohort_key:
        assert plan["cohort_model_set"] == sorted(model_set)
    assert ("tree" in plan["train_model_groups"]) is bool({"LightGBM", "ExtraTrees"} & set(model_set))
    assert ("timexer" in plan["train_model_groups"]) is ("TimeXer" in model_set)
    assert ("patchtst" in plan["train_model_groups"]) is ("PatchTST" in model_set)
    assert ("ModernNCA" in plan["artifact_lifecycle_targets"]) is ("ModernNCA" in model_set)
    assert ("MASTER" in plan["artifact_lifecycle_targets"]) is ("MASTER" in model_set)

    # Subset S with active base families + mode (b) challengers
    selected = [m for m in ("LightGBM", "ExtraTrees", "ModernNCA", "MASTER") if m in model_set] + [
        "LightGBM_NOTECH",
        "MASTER_RESID3",
    ]
    sub_plan = wf.build_oof_full_fit_dispatch_plan(manifest, release_models=selected)
    assert set(sub_plan["release_models"]) == set(selected)
    assert sub_plan["challenger_models"] == ["LightGBM_NOTECH", "MASTER_RESID3"]
    assert "market_challenger" in sub_plan["train_model_groups"]


@pytest.mark.parametrize(
    "bad_model_set",
    [
        (),
        ("ExtraTrees", "LightGBM"),
        ("LightGBM", "LightGBM"),
        ("LightGBM", "XGBoost"),
        ("LightGBM", "DLinear"),
        ("LightGBM", "LightGBM_NOETF"),
        ("LightGBM", "UnknownFamily"),
    ],
)
def test_build_oof_full_fit_dispatch_plan_rejects_corrupt_model_set(bad_model_set):
    bad = _manifest_for_model_set(bad_model_set)
    with pytest.raises(ValueError, match="oof_full_fit_roster_profile_mismatch"):
        wf.build_oof_full_fit_dispatch_plan(bad)


def test_build_oof_full_fit_dispatch_plan_rejects_disabled_base_family_in_release_models(monkeypatch):
    """A base family excluded via R33_FAMILY_DISABLED (absent from manifest model_set) MUST NOT
    be allowed to sneak back into full-fit release_models."""
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda manifest: {"status": "ready"})
    monkeypatch.setattr("services.r33_roster_selection.release_evidence_gap", lambda ev, min_folds: None)
    without_lgbm = tuple(m for m in R33_MODELS if m != "LightGBM")
    manifest = _manifest_for_model_set(without_lgbm, challengers=("LightGBM_NOTECH",))
    with pytest.raises(ValueError, match="release_training_roster_not_a_candidate_subset"):
        wf.build_oof_full_fit_dispatch_plan(manifest, release_models=["LightGBM", "ExtraTrees"])
    # Challenger alias LightGBM_NOTECH is allowed independently (only base family was disabled)
    ok = wf.build_oof_full_fit_dispatch_plan(manifest, release_models=["ExtraTrees", "LightGBM_NOTECH"])
    assert ok["release_models"] == ["ExtraTrees", "LightGBM_NOTECH"]


def test_run_walk_forward_oof_lifecycle_writes_disabled_model_set_to_dispatch_and_request(monkeypatch):
    """End-to-end verification across Colab & Modal dispatch paths:
    - R33_FAMILY_DISABLED=ModernNCA changes cohort_id tag, writes 9-family model_set into dispatch.json,
      and forwards exact 9-family models/model_set to walk_forward_run (both Colab and Modal).
    - Invalid R33_FAMILY_DISABLED fails closed with HTTP 422 before touching GCS.
    """
    class _Blob:
        def __init__(self, store, name):
            self.store, self.name = store, name
        def exists(self):
            return self.name in self.store
        def upload_from_string(self, data, content_type=None, if_generation_match=None):
            self.store[self.name] = data.encode() if isinstance(data, str) else data
        def download_as_text(self):
            return self.store[self.name].decode()

    class _Bucket:
        name = "bucket"
        def __init__(self):
            self.store = {}
        def blob(self, name):
            return _Blob(self.store, name)

    dates = [f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}" for i in range(220)]
    cal = {"cutoff": dates[-1], "mature_max_date": dates[-1], "sequence_gcs_prefix": "universal/sequence_long/latest"}
    captured_plans = []

    async def _fake_walk_forward_run(plan):
        captured_plans.append(plan)
        if plan.oof_producer == "colab":
            return {
                "status": "external_requested",
                "cohort_id": plan.cohort_id,
                "models": list(plan.models or []),
                "model_set": list(plan.models or []),
                "request_path": f"walk_forward/oof_cohorts/{plan.cohort_id}/oof_request.json",
                "request_sha256": "d" * 64,
            }
        return {
            "status": "spawned",
            "fn_call_id": "fc-123",
            "cohort_id": plan.cohort_id,
            "models": list(plan.models or []),
            "model_set": list(plan.models or []),
        }

    bucket = _Bucket()
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(wf, "_resolve_and_dispatch_oof_lifecycle_sync", lambda *a, **k: ({}, False, False, bucket, None))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: "universal/oof_forward_prep_v2/2026-12-04")
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **k: (dates, cal))
    monkeypatch.setattr(wf, "walk_forward_run", _fake_walk_forward_run)

    # 1. Invalid env (unknown token or disabling all 10 families) -> HTTP 422 r33_family_disable_invalid
    for bad_env in ("XGBoost", ",".join(R33_MODELS)):
        monkeypatch.setenv("R33_FAMILY_DISABLED", bad_env)
        req_bad = wf.OofLifecycleRequest(
            cadence="monthly",
            model_profile_schema_version=R33_PROFILE,
            oof_producer="colab",
            full_fit_producer="colab",
        )
        with pytest.raises(HTTPException) as exc_info:
            asyncio.run(wf.run_walk_forward_oof_lifecycle(req_bad))
        assert exc_info.value.status_code == 422
        assert "r33_family_disable_invalid" in str(exc_info.value.detail)
    assert not captured_plans

    # 1b. Valid disable original family (LightGBM,TimeXer) + excluding O-arm challengers via env
    # MUST NOT block January trigger (Card #865 TY-11 + SPEC risk 11).
    monkeypatch.setenv("R33_FAMILY_DISABLED", "LightGBM,TimeXer")
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", "lgbm_mkt0,et_mkt9")
    expected_8_orig = tuple(m for m in R33_MODELS if m not in {"LightGBM", "TimeXer"})
    req_orig = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        oof_producer="colab",
        full_fit_producer="colab",
    )
    out_orig = asyncio.run(wf.run_walk_forward_oof_lifecycle(req_orig))
    assert out_orig["dispatch_status"] == "external_requested"
    assert wf.r33_roster_cohort_tag(expected_8_orig) in out_orig["cohort_id"]
    assert captured_plans[-1].models == list(expected_8_orig)
    assert captured_plans[-1].challenger_models == ["lgbm_mkt0", "et_mkt9"]
    assert "et_mkt16o" not in captured_plans[-1].challenger_models
    assert "et_mkt18o" not in captured_plans[-1].challenger_models
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)

    # 2. Valid disable ModernNCA -> Colab external_requested + dispatch.json carries exact 9-family model_set
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ModernNCA")
    expected_9 = (*R33_EIGHT_FAMILY_MODELS, "MASTER")
    expected_tag = wf.r33_roster_cohort_tag(expected_9)
    assert expected_tag != wf.R33_ROSTER_COHORT_TAG

    req_colab = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        oof_producer="colab",
        full_fit_producer="colab",
    )
    out_colab = asyncio.run(wf.run_walk_forward_oof_lifecycle(req_colab))
    assert out_colab["dispatch_status"] == "external_requested"
    assert expected_tag in out_colab["cohort_id"]
    assert captured_plans[-1].models == list(expected_9)
    dispatch_doc = json.loads(bucket.store[f"walk_forward/oof_cohorts/{out_colab['cohort_id']}/dispatch.json"].decode())
    assert dispatch_doc["model_set"] == list(expected_9)
    assert "ModernNCA" not in dispatch_doc["model_set"] and "MASTER" in dispatch_doc["model_set"]

    # 3. Valid disable MASTER -> Modal spawned + dispatch.json carries exact 9-family model_set (with ModernNCA)
    monkeypatch.setenv("R33_FAMILY_DISABLED", "MASTER")
    expected_9_nca = (*R33_EIGHT_FAMILY_MODELS, "ModernNCA")
    expected_tag_nca = wf.r33_roster_cohort_tag(expected_9_nca)
    req_modal = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        oof_producer="modal",
        full_fit_producer="modal",
    )
    out_modal = asyncio.run(wf.run_walk_forward_oof_lifecycle(req_modal))
    assert out_modal["status"] == "spawned"
    assert expected_tag_nca in out_modal["cohort_id"]
    assert captured_plans[-1].models == list(expected_9_nca)
    dispatch_doc_m = json.loads(bucket.store[f"walk_forward/oof_cohorts/{out_modal['cohort_id']}/dispatch.json"].decode())
    assert dispatch_doc_m["model_set"] == list(expected_9_nca)


def test_r33_monthly_lifecycle_mkt16_precheck_propagation_and_c6_guard(monkeypatch, tmp_path):
    from services import r33_monthly_lifecycle as life

    # 1. Passing ExtraTrees_MKT16 + MASTER + MASTER_RESID3 produces zero refusals
    assert _effective_block_precheck_refusals({
        "ExtraTrees_MKT16": None,
        "ExtraTrees_MKT9": None,
        "MASTER": None,
        "MASTER_RESID3": None,
    }) == {}

    # 2. Wei 12/20 AQ2 + 11/29 rule:
    # - Failing ExtraTrees_MKT16 propagates to the 3 tree mkt16 data variants (NOT LightGBM_NOETF, NOT MASTER_RESID3).
    # - MASTER_RESID3 uses its OWN direct N13 full-prep [start, signal_date_max] result.
    # - Base family MASTER is NEVER refused from select_roster (Wei 11/29: fails closed at full-fit).
    refusals = _effective_block_precheck_refusals({
        "ExtraTrees_MKT16": "market_challenger_precheck_block_missing:mkt16",
        "ExtraTrees_MKT9": None,
        "MASTER": "market_challenger_precheck_dates_uncovered:history:end=2026-12-30",
        "MASTER_RESID3": None,
    })
    for alias in ("ExtraTrees_MKT16", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20"):
        assert refusals[alias] == "market_challenger_precheck_block_missing:mkt16"
    assert "LightGBM_NOETF" not in refusals
    assert "MASTER" not in refusals
    assert "MASTER_RESID3" not in refusals

    # 2b. Tail gap after `through` (ExtraTrees_MKT16 passes, MASTER + MASTER_RESID3 fail):
    # MASTER_RESID3 is refused directly; MASTER base family is NOT refused by precheck.
    tail_reason = "market_challenger_precheck_dates_uncovered:history:end=2026-12-30"
    tail_refusals = _effective_block_precheck_refusals({
        "ExtraTrees_MKT16": None,
        "MASTER": tail_reason,
        "MASTER_RESID3": tail_reason,
    })
    assert tail_refusals == {"MASTER_RESID3": tail_reason}

    # 2c. Pre-trigger master_mkt16_coverage_early_report surfaces MASTER full-prep tail gap upfront (P + O)
    async def _fake_precheck(payload):
        assert payload["aliases"] == ["MASTER", "MASTER_RESID3", "MASTER_MKT16O", "MASTER_RESID3_MKT16O"]
        return {
            "schema_version": life.BLOCK_PRECHECK_SCHEMA,
            "through": payload["through"],
            "prep_manifest_checksum": payload["dataset_snapshot"]["manifest_checksum"],
            "gcs_bucket": "b",
            "results": {
                "MASTER": tail_reason,
                "MASTER_RESID3": tail_reason,
                "MASTER_MKT16O": None,
                "MASTER_RESID3_MKT16O": None,
            },
        }

    monkeypatch.setattr(life, "BLOCK_PRECHECK_CALL", _fake_precheck)
    manifest = {
        "prep_gcs_prefix": "universal/prep-jan",
        "prep_manifest": {
            "manifest_checksum": "a" * 64,
            "signal_date_min": "2021-08-18",
            "signal_date_max": "2026-12-30",
        },
    }
    report = asyncio.run(life.master_mkt16_coverage_early_report(manifest, through="2026-12-23", bucket_name="b"))
    assert report["status"] == "ok"
    assert report["master_would_fail_closed"] is True
    assert report["master_reason"] == tail_reason
    assert report["master_resid3_reason"] == tail_reason
    assert report["signal_date_max"] == "2026-12-30"

    # 3. C6 cross-env equivalence guard fails closed on ungraded ModernNCA / MASTER / MASTER_RESID3, passes when E/N
    lock_sha = "e" * 64
    table_path = tmp_path / "eq.json"
    table_path.write_text(
        json.dumps({lock_sha: {"evidence": "d7", "LightGBM": "E", "ModernNCA": "N"}}),
        encoding="utf-8",
    )
    receipt = {"producer_runtime": "colab", "lock_sha256": lock_sha}
    blocked = evaluate_cross_env_full_fit_guard(
        roster=("LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"),
        execution_receipt=receipt,
        execution_receipt_path="gs://b/r.json",
        execution_receipt_sha256="f" * 64,
        oof_producer="colab",
        full_fit_producer="colab",
        equivalence_table_path=table_path,
    )
    assert blocked["allowed"] is False
    assert blocked["blocked_models"] == {"MASTER": "missing_from_table", "MASTER_RESID3": "missing_from_table"}

    table_path.write_text(
        json.dumps({lock_sha: {"evidence": "d7", "LightGBM": "E", "ModernNCA": "N", "MASTER": "N", "MASTER_RESID3": "N"}}),
        encoding="utf-8",
    )
    allowed = evaluate_cross_env_full_fit_guard(
        roster=("LightGBM", "ModernNCA", "MASTER", "MASTER_RESID3"),
        execution_receipt=receipt,
        execution_receipt_path="gs://b/r.json",
        execution_receipt_sha256="f" * 64,
        oof_producer="colab",
        full_fit_producer="colab",
        equivalence_table_path=table_path,
    )
    assert allowed["allowed"] is True


def test_wei_1220_aq1_master_disable_only_disables_base_family_and_challenger_env_excludes_resid3(monkeypatch):
    """Wei 2026-12-20 AQ1:
    (a) Setting ONLY `R33_FAMILY_DISABLED=MASTER` disables ONLY MASTER base family; MASTER_RESID3 remains
        in fold challenger slots (default all), selection candidates, and full-fit dispatch plan.
    (b) Also setting `R33_OOF_CHALLENGER_MODELS` excluding `master_resid3` removes MASTER_RESID3 from
        fold challenger slots, selection output (0 OOF rows), and full-fit dispatch plan.
    """
    from services.alpha_model_roster import (
        R33_CHALLENGER_MODELS,
        R33_CHALLENGER_SLOTS,
        R33_RETIRED_CHALLENGER_SLOTS,
    )

    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda manifest: {"status": "ready"})
    monkeypatch.setattr("services.r33_roster_selection.release_evidence_gap", lambda ev, min_folds: None)

    # (a) ONLY R33_FAMILY_DISABLED=MASTER -> MASTER_RESID3 stays in all 3 stages
    monkeypatch.setenv("R33_FAMILY_DISABLED", "MASTER")
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)
    active_models = wf._r33_active_training_model_set()
    assert "MASTER" not in active_models
    # 1. Fold challenger request: empty list = Modal/Colab runs all active slots (including master_resid3)
    assert wf._r33_challenger_models() == []
    # 2. Selection candidates: (*manifest["model_set"], *R33_CHALLENGER_MODELS) still includes MASTER_RESID3
    candidates_a = (*active_models, *R33_CHALLENGER_MODELS)
    assert "MASTER_RESID3" in candidates_a
    # 3. Full-fit dispatch plan accepts MASTER_RESID3 when manifest has its challenger evidence
    manifest_a = _manifest_for_model_set(active_models, challengers=("LightGBM_NOTECH", "MASTER_RESID3"))
    plan_a = wf.build_oof_full_fit_dispatch_plan(manifest_a, release_models=["LightGBM", "MASTER_RESID3"])
    assert "MASTER_RESID3" in plan_a["challenger_models"]
    assert "MASTER_RESID3" in plan_a["release_models"]

    # (b) R33_FAMILY_DISABLED + R33_OOF_CHALLENGER_MODELS excluding no-go family variants:
    # Fail-closed runbook drift guard (PR #755 r2 F2 + PR #807 r1 F2):
    # docs/R33_MONTHLY_LIFECYCLE.md must carry all 3 explicit no-go slot lists
    # (ModernNCA, MASTER, ModernNCA+MASTER), and EVERY list must match the live roster derivation.
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    import re
    from pathlib import Path

    active_slots = [slot for slot in R33_CHALLENGER_SLOTS if slot not in R33_RETIRED_CHALLENGER_SLOTS]
    runbook_text = (Path(__file__).resolve().parents[2] / "docs" / "R33_MONTHLY_LIFECYCLE.md").read_text(encoding="utf-8")

    no_go_cases = [
        ("ModernNCA", {"ModernNCA"}, {"modernnca_mkt16o"}),
        ("MASTER", {"MASTER"}, {"master_resid3", "master_mkt16o", "master_resid3_mkt16o"}),
        ("ModernNCA,MASTER", {"ModernNCA", "MASTER"}, {"modernnca_mkt16o", "master_resid3", "master_mkt16o", "master_resid3_mkt16o"}),
    ]
    parsed_runbook_lists: dict[str, list[str]] = {}
    for env_val, disabled_families, expected_dropped in no_go_cases:
        expected_kept = [
            slot for slot in active_slots
            if R33_CHALLENGER_BASE[R33_CHALLENGER_SLOTS[slot]][0] not in disabled_families
        ]
        actual_dropped = set(active_slots) - set(expected_kept)
        assert actual_dropped == expected_dropped, (env_val, actual_dropped, expected_dropped)
        pattern = re.compile(
            rf"`R33_FAMILY_DISABLED={re.escape(env_val)}`[^\n]*\n\s*`(lgbm_mkt0,[a-z0-9_,]+)`"
        )
        m_case = pattern.search(runbook_text)
        assert m_case is not None, f"runbook explicit R33_OOF_CHALLENGER_MODELS list missing for R33_FAMILY_DISABLED={env_val}"
        runbook_slots = m_case.group(1).split(",")
        assert set(runbook_slots) == set(expected_kept) and runbook_slots == expected_kept, (
            env_val, runbook_slots, expected_kept
        )
        assert not (set(runbook_slots) & expected_dropped), (env_val, set(runbook_slots) & expected_dropped)
        parsed_runbook_lists[env_val] = runbook_slots

    # Ensure there are exactly 3 slot lists in the runbook (no stale 4th list left behind)
    assert len(re.findall(r"`(lgbm_mkt0,[a-z0-9_,]+)`", runbook_text)) == 3

    # Verify ModernNCA no-go also removes modernnca_mkt16o via _r33_challenger_models()
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ModernNCA")
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(parsed_runbook_lists["ModernNCA"]))
    assert "ModernNCA" not in wf._r33_active_training_model_set()
    assert "modernnca_mkt16o" not in wf._r33_challenger_models()

    # Verify both-disabled removes all 4 NN challenger slots via _r33_challenger_models()
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ModernNCA,MASTER")
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(parsed_runbook_lists["ModernNCA,MASTER"]))
    both_active = wf._r33_active_training_model_set()
    assert "ModernNCA" not in both_active and "MASTER" not in both_active
    both_slots = wf._r33_challenger_models()
    assert not (set(both_slots) & {"modernnca_mkt16o", "master_resid3", "master_mkt16o", "master_resid3_mkt16o"})

    non_master_slots = parsed_runbook_lists["MASTER"]
    assert {"et_mkt16o", "et_mkt18o", "lgbm_notech_mkt16o", "lgbm_chipfund_mkt16o", "lgbm_h20_mkt16o", "modernnca_mkt16o"} <= set(non_master_slots)
    monkeypatch.setenv("R33_FAMILY_DISABLED", "MASTER")
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(non_master_slots))

    # 1. Fold challenger request explicitly excludes master_resid3
    fold_slots_b = wf._r33_challenger_models()
    assert fold_slots_b == non_master_slots
    assert "master_resid3" not in fold_slots_b
    # 2. Selection / release evidence: with no MASTER_RESID3 OOF trained, real release_evidence_gaps rejects it
    # (in production r33_monthly_lifecycle.py:1017 gates selection BEFORE full-fit dispatch, so MASTER_RESID3 cannot enter S)
    manifest_b = _manifest_for_model_set(active_models, challengers=("LightGBM_NOTECH",))
    monkeypatch.undo()
    monkeypatch.setattr(wf, "build_oof_full_fit_feature_consensus", lambda manifest: {"status": "ready"})
    monkeypatch.setenv("R33_FAMILY_DISABLED", "MASTER")
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(non_master_slots))
    from services.r33_roster_selection import release_evidence_gaps
    gaps_b = release_evidence_gaps(manifest=manifest_b, models=("LightGBM", "MASTER_RESID3"), min_folds=5)
    assert "MASTER_RESID3" in gaps_b
    # 3. Full-fit dispatch plan built from the resulting S (without MASTER_RESID3) excludes MASTER_RESID3
    monkeypatch.setattr("services.r33_roster_selection.release_evidence_gap", lambda ev, min_folds: None)
    plan_b = wf.build_oof_full_fit_dispatch_plan(manifest_b, release_models=["LightGBM", "LightGBM_NOTECH"])
    assert "MASTER_RESID3" not in plan_b["challenger_models"]
    assert "MASTER_RESID3" not in plan_b["release_models"]


def test_r1_nits_walk_forward_dry_run_env_and_continuation_ignores_invalid_env(monkeypatch):
    """Kills CR r1 surviving Nit mutations:
    - Nit 3 (`M_dryrun_env`): `walk_forward_dry_run` uses `_r33_active_training_model_set()` when `req.models` omitted.
    - Nit 5 (`M_continuation_env`): `run_walk_forward_oof_lifecycle(continuation_only=True)` ignores invalid
      `R33_FAMILY_DISABLED` and does NOT raise HTTP 422.
    """
    # Nit 3: walk_forward_dry_run with R33_FAMILY_DISABLED=MASTER
    from types import SimpleNamespace
    monkeypatch.setenv("R33_FAMILY_DISABLED", "MASTER")
    monkeypatch.setattr(
        wf,
        "_walk_forward_calendar_and_windows",
        lambda req: (
            ["2025-01-02", "2025-01-03"],
            {"source": "test"},
            [SimpleNamespace(window_id=0, train_start="2025-01-02", train_end="2025-01-02", test_start="2025-01-03", test_end="2025-01-03")],
        ),
    )
    monkeypatch.setattr(
        wf,
        "_load_resume_plan",
        lambda *a, **kw: {"new_window_ids": [0], "models": kw.get("models")},
    )
    dry_req = wf.WalkForwardRequest(
        model_profile_schema_version=R33_PROFILE,
        models=None,
        start_date="2025-01-02",
        end_date="2025-01-03",
        train_window_days=1,
        test_window_days=1,
        confirm=False,
    )
    dry_out = asyncio.run(wf.walk_forward_dry_run(dry_req))
    assert dry_out["dry_run"] is True
    assert len(dry_out["resume_plan"]["models"]) == 9
    assert "MASTER" not in dry_out["resume_plan"]["models"]
    assert "ModernNCA" in dry_out["resume_plan"]["models"]

    # Nit 5: continuation_only=True with invalid R33_FAMILY_DISABLED MUST NOT 422
    monkeypatch.setenv("R33_FAMILY_DISABLED", "INVALID_FAMILY_TOKEN")
    parent_manifest = _manifest_for_model_set(R33_MODELS)
    parent_manifest.update(
        cohort_id="cohort-parent-ok",
        prep_gcs_prefix="universal/prep-parent",
        sequence_gcs_prefix="universal/seq-parent",
    )

    class _Blob:
        def __init__(self, store, name):
            self.store, self.name = store, name
        def exists(self):
            return self.name in self.store
        def download_as_text(self):
            return self.store[self.name].decode()

    class _Bucket:
        name = "test-bucket"
        def __init__(self):
            self.store = {}
        def blob(self, name):
            return _Blob(self.store, name)

    bucket = _Bucket()
    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(wf, "_resolve_and_dispatch_oof_lifecycle_sync", lambda *a, **k: ({}, False, False, bucket, None))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **kw: "universal/prep-parent")
    dates = [f"2026-{(i // 20) + 1:02d}-{(i % 20) + 1:02d}" for i in range(220)]
    cal = {"cutoff": dates[-1], "mature_max_date": dates[-1], "sequence_gcs_prefix": "universal/seq-parent"}
    monkeypatch.setattr(wf, "_oof_lifecycle_calendar", lambda *a, **kw: (dates, cal))
    cont_req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        continuation_only=True,
    )
    cont_out = asyncio.run(wf.run_walk_forward_oof_lifecycle(cont_req))
    assert cont_out["status"] == "pending"
    assert cont_out["reason"] == "cohort_manifest_not_ready_for_continuation"


def test_ty11_disabled_families_and_excluded_o_arms_shrink_rw_family_and_serving_fails_closed():
    """Card #865 (TY-11) end-to-end invariants:
    1. Excluded base families (absent from manifest.model_set) & excluded O-arm challengers
       (not trained via R33_OOF_CHALLENGER_MODELS -> no_oof) do NOT enter RW family (m = total - k)
       and do NOT block selection.
    2. Serving roster checks fail closed when a disabled family is injected or published order is
       missing/mismatched, while serving cleanly for the published reduced roster.
    """
    import numpy as np
    import polars as pl
    from services.alpha_model_roster import (
        R33_CHALLENGER_MODELS,
        serving_roster_order,
        validate_r33_roster,
        validate_r33_training_model_set,
    )
    from services.model_artifact_registry import _ensemble_model_order
    from services.r33_roster_selection import per_model_gate

    # Synthetic OOF over 10 days x 8 stocks x 2 folds
    days = [f"2026-06-{d:02d}" for d in range(1, 11)]
    symbols = [f"23{i:02d}" for i in range(8)]
    pool_by_date = {d: set(symbols) for d in days}
    rng = np.random.default_rng(865)

    def _build_oof_and_attest(active_models: tuple[str, ...]):
        rows = []
        attest = {}
        for idx, d in enumerate(days):
            fold = "w0" if idx < 5 else "w1"
            y = np.linspace(-0.04, 0.04, len(symbols))
            for m_i, m in enumerate(active_models):
                noise = rng.normal(0.0, 0.005, size=len(symbols))
                scores = y + noise + 0.0001 * m_i
                for sym, sc, tgt in zip(symbols, scores, y):
                    rows.append({
                        "prediction_date": d,
                        "symbol": sym,
                        "model_name": m,
                        "raw_score": float(sc),
                        "target_return": float(tgt),
                        "label_known_date": d,
                        "fold_id": fold,
                        "entry_limit_up": False,
                    })
        for m in active_models:
            attest[m] = {
                "w0": {"status": "ready", "test_start": "2026-06-01", "train_label_known_max": "2026-05-25"},
                "w1": {"status": "ready", "test_start": "2026-06-06", "train_label_known_max": "2026-05-30"},
            }
        return pl.DataFrame(rows), attest

    # Full run: 4 base families + 2 O-arm challengers -> RW family m = 6
    base_4 = ("LightGBM", "ExtraTrees", "TabM", "TimeXer")
    o_arms = ("ExtraTrees_MKT16O", "ExtraTrees_MKT18O")
    oof_full, att_full = _build_oof_and_attest((*base_4, *o_arms))
    _, gate_full = per_model_gate(
        oof=oof_full,
        pool_by_date=pool_by_date,
        attestations=att_full,
        candidates=(*base_4, *o_arms),
        folds=["w0", "w1"],
        rng=np.random.default_rng(1),
    )
    assert len(gate_full["rw_family"]) == 6
    assert set(gate_full["rw_family"]) == set((*base_4, *o_arms))
    assert gate_full["models"]["LightGBM"]["signal"]["rw_family_size"] == 6

    # Exclude k=2: 1 base family (TimeXer via R33_FAMILY_DISABLED) + 1 O-arm (ExtraTrees_MKT18O via
    # R33_OOF_CHALLENGER_MODELS -> not trained, no OOF). RW family shrinks to m = 6 - 2 = 4.
    base_3 = ("LightGBM", "ExtraTrees", "TabM")
    oof_red, att_red = _build_oof_and_attest((*base_3, "ExtraTrees_MKT16O"))
    passed_red, gate_red = per_model_gate(
        oof=oof_red,
        pool_by_date=pool_by_date,
        attestations=att_red,
        candidates=(*base_3, *o_arms),  # lifecycle passes (*manifest["model_set"], *R33_CHALLENGER_MODELS)
        folds=["w0", "w1"],
        rng=np.random.default_rng(1),
    )
    assert len(gate_red["rw_family"]) == 4
    assert gate_red["models"]["LightGBM"]["signal"]["rw_family_size"] == 4
    assert "TimeXer" not in gate_red["rw_family"]
    assert "TimeXer" not in gate_red["models"]
    assert "ExtraTrees_MKT18O" not in gate_red["rw_family"]
    assert gate_red["models"]["ExtraTrees_MKT18O"]["first_failed_gate"] == "no_oof"
    assert "ExtraTrees_MKT16O" in gate_red["rw_family"]
    assert passed_red  # O-arm exclusion does NOT block selection

    # Serving fail-closed checks on reduced published roster (LightGBM & TimeXer disabled)
    published = validate_r33_roster(("ExtraTrees", "TabM", "ExtraTrees_MKT16O"))
    assert serving_roster_order(set(published), published=list(published)) == published
    # Injecting a disabled base family into serving artifacts fails closed
    with pytest.raises(ValueError, match="alpha_roster_serving_order_not_published"):
        serving_roster_order({*published, "LightGBM"}, published=list(published))
    # Dropping an active member from serving pool fails closed
    with pytest.raises(ValueError, match="alpha_roster_serving_order_not_published"):
        serving_roster_order({"ExtraTrees", "TabM"}, published=list(published))
    # Omitting published order for reduced R33 roster fails closed
    with pytest.raises(ValueError, match="alpha_roster_r33_published_order_required"):
        serving_roster_order(set(published))
    # Ensemble registry helper enforces exact published roster
    from services.r33_ensemble import KIND as R33_ENSEMBLE_KIND, SCHEMA as R33_ENSEMBLE_SCHEMA
    payload_ok = {
        "schema_version": R33_ENSEMBLE_SCHEMA,
        "kind": R33_ENSEMBLE_KIND,
        "model_order": list(published),
        "observation_artifacts": {m: {"artifact_id": m} for m in published},
    }
    assert _ensemble_model_order(payload_ok) == published
    payload_extra_disabled = {
        **payload_ok,
        "observation_artifacts": {**payload_ok["observation_artifacts"], "TimeXer": {"artifact_id": "TimeXer"}},
    }
    with pytest.raises(ValueError, match="alpha_roster_serving_order_not_published"):
        _ensemble_model_order(payload_extra_disabled)

    # Training model_set validator refuses challengers and invalid shapes
    with pytest.raises(ValueError, match="alpha_roster_r33_training_model_set_invalid"):
        validate_r33_training_model_set(("LightGBM", R33_CHALLENGER_MODELS[0]))
    with pytest.raises(ValueError, match="alpha_roster_r33_training_model_set_invalid"):
        validate_r33_training_model_set(())


def test_ty11_modal_orchestrator_accepts_r33_training_subset():
    """Verify Modal walk_forward_orchestrator roster policy accepts every valid R33_FAMILY_DISABLED
    subset (including TabM/GNN disables and 1-family survivors) and rejects invalid/non-R33 subsets."""
    from pathlib import Path
    from app.oof_forward_source_contract import assess_orchestrator_roster_policy

    # 1. Single-family disables across all 10 R33_MODELS families (including TabM & GNN)
    for disabled in R33_MODELS:
        subset = [m for m in R33_MODELS if m != disabled]
        policy = assess_orchestrator_roster_policy(
            profile_schema=R33_PROFILE,
            models=subset,
            active8_models=list(R33_MODELS),
        )
        assert policy["r33_training_subset"] is True
        assert policy["roster_ready"] is True
        assert policy["evidence_models"] == subset

    # 2. Multi-family disable (TabM + GNN) and min-1 survivor
    for subset in ([m for m in R33_MODELS if m not in {"TabM", "GNN"}], ["TimeXer"]):
        policy = assess_orchestrator_roster_policy(
            profile_schema=R33_PROFILE,
            models=subset,
            active8_models=list(R33_MODELS),
        )
        assert policy["r33_training_subset"] is True
        assert policy["roster_ready"] is True
        assert policy["evidence_models"] == subset

    # 3. Invalid subsets (empty, unknown token, out-of-order) and non-R33 partial rosters fail closed
    for bad_models in ([], ["LightGBM", "XGBoost"], ["ExtraTrees", "LightGBM"]):
        policy = assess_orchestrator_roster_policy(
            profile_schema=R33_PROFILE,
            models=bad_models,
            active8_models=list(R33_MODELS),
        )
        assert policy["r33_training_subset"] is False
        assert policy["roster_ready"] is False
        assert policy["evidence_models"] == list(R33_MODELS)

    legacy_subset = assess_orchestrator_roster_policy(
        profile_schema="active8-release-model-profiles-v3",
        models=["LightGBM", "ExtraTrees"],
        active8_models=["LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN"],
    )
    assert legacy_subset["r33_training_subset"] is False
    assert legacy_subset["roster_ready"] is False

    # 4. Confirm walk_forward_orchestrator delegates directly to assess_orchestrator_roster_policy
    src = (Path(__file__).resolve().parents[2] / "ml-service" / "modal_app.py").read_text(encoding="utf-8")
    assert "assess_orchestrator_roster_policy(" in src
    assert 'roster_policy["evidence_models"]' in src
    assert 'roster_policy["roster_ready"]' in src
