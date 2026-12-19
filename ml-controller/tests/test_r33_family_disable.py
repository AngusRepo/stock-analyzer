"""Card #713-D4F (#723) tests:
- R33_FAMILY_DISABLED env parsing (all 4 valid {ModernNCA, MASTER} subsets + invalid tokens fail closed)
- Cohort tag & model_set propagation into walk_forward dispatch.json and orchestrator_payload (Modal + Colab)
- build_oof_full_fit_dispatch_plan across 7 / 8 / 9 / 10-family R33_COHORT_MODEL_SETS + mode (b) challengers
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
        "ALSTM",
        "LightGBM",
        "modernnca",
        "ModernNCA,ALSTM",
        "MASTER,Unknown",
        ",",
        "ModernNCA,",
        ",MASTER",
    ],
)
def test_r33_family_disabled_rejects_invalid_tokens(monkeypatch, bad_value):
    monkeypatch.setenv("R33_FAMILY_DISABLED", bad_value)
    with pytest.raises(ValueError, match="r33_family_disable_invalid"):
        wf._r33_disabled_families()
    with pytest.raises(ValueError, match="r33_family_disable_invalid"):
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
    assert ("ModernNCA" in plan["artifact_lifecycle_targets"]) is ("ModernNCA" in model_set)
    assert ("MASTER" in plan["artifact_lifecycle_targets"]) is ("MASTER" in model_set)

    # Subset S with new formal families + mode (b) challengers
    selected = [m for m in ("LightGBM", "ModernNCA", "MASTER") if m in model_set] + [
        "LightGBM_NOTECH",
        "MASTER_RESID3",
    ]
    sub_plan = wf.build_oof_full_fit_dispatch_plan(manifest, release_models=selected)
    assert set(sub_plan["release_models"]) == set(selected)
    assert sub_plan["challenger_models"] == ["LightGBM_NOTECH", "MASTER_RESID3"]
    assert "market_challenger" in sub_plan["train_model_groups"]


def test_build_oof_full_fit_dispatch_plan_rejects_corrupt_model_set():
    bad = _manifest_for_model_set(tuple(m for m in R33_MODELS if m != "LightGBM"))
    with pytest.raises(ValueError, match="oof_full_fit_roster_profile_mismatch"):
        wf.build_oof_full_fit_dispatch_plan(bad)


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

    # 1. Invalid env -> HTTP 422 r33_family_disable_invalid
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ALSTM")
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


def test_r33_monthly_lifecycle_mkt16_precheck_propagation_and_c6_guard(tmp_path):
    # 1. Passing ExtraTrees_MKT16 produces zero refusals
    assert _effective_block_precheck_refusals({"ExtraTrees_MKT16": None, "ExtraTrees_MKT9": None}) == {}

    # 2. Failing ExtraTrees_MKT16 propagates to all 4 mkt16-dependent mode (b) variants, NOT LightGBM_NOETF
    refusals = _effective_block_precheck_refusals({
        "ExtraTrees_MKT16": "market_challenger_precheck_block_missing:mkt16",
        "ExtraTrees_MKT9": None,
    })
    for alias in ("ExtraTrees_MKT16", "LightGBM_NOTECH", "LightGBM_CHIPFUND", "LightGBM_H20", "MASTER_RESID3"):
        assert refusals[alias] == "market_challenger_precheck_block_missing:mkt16"
    assert "LightGBM_NOETF" not in refusals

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
