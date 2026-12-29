"""Card #996 §4: A100 equivalence table, Grade R full-fit guard, pre-seal check, and Modal new-cohort guard.

Covers SPEC §4 & §測試 4–5:
- Default r33_colab_equivalence_v1.json retains L4 row intact and holds an empty `<lock>|A100` row (0 grades filled).
- Legacy execution_receipt without `gpu_type` defaults to L4 (100% backward-compatible).
- Grade R allowed ONLY when OOF Colab A100 + full-fit Colab A100 + matching `lock_sha256` (non-tree models only).
- Full-fit on Modal with any Grade R model -> blocked with `r33_mixed_gpu_full_fit_blocked`.
- Mixed Colab GPU (OOF L4 + full-fit A100, or OOF A100 + full-fit L4) -> blocked with `r33_mixed_gpu_full_fit_blocked`.
- Lock mismatch between OOF and full-fit -> blocked with `r33_mixed_gpu_full_fit_blocked`.
- Tree model assigned Grade R in table -> blocked fail-closed.
- Pre-seal verification in `_phase3_finalize_bundle`: blocks sealing `bundle.json` if full-fit actual GPU != A100 or lock mismatch or missing receipt; seals when actual GPU == A100 and lock matches.
- Modal fallback after Colab `external_abandoned` allocates a brand-new cohort_id (`resume_manifest_path=None`) and forbids reusing Colab folds.
- Heartbeat reader normalizes legacy `waiting_l4_capacity` / `l4_unavailable_6h` to `waiting_gpu_capacity` / `gpu_unavailable`.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi import HTTPException

from services import external_producer as ep
from services import r33_monthly_lifecycle as life
from services.formal_feature_contract import R33_PROFILE
from test_r33_monthly_lifecycle import Bucket, Learning, Recorder, _patch_lifecycle, _registry_with_metadata

SHADOW_A_LOCK = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
LOCK_A = "a" * 64
LOCK_B = "b" * 64
RECEIPT_PATH = "walk_forward/oof_cohorts/c-r33/execution_receipt.json"
DISPATCH_PATH = "walk_forward/oof_cohorts/c-r33/dispatch.json"
BUNDLE_PATH = "r33/monthly_candidates/c-r33/bundle.json"
FULL_FIT_RECEIPT_PATH = "walk_forward/oof_cohorts/c-r33/full_fit/2026-10-30.run-1.execution_receipt.json"
EVIDENCE = "audits/r33-colab-a100-test/REPORT.md"


def _write_table(tmp_path: Path, payload: dict[str, Any]) -> Path:
    path = tmp_path / "r33_colab_equivalence_v1.json"
    path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    return path


def _subset_registry(bucket: Bucket, models):
    registry = _registry_with_metadata(bucket)
    registry["artifacts"] = {m: a for m, a in registry["artifacts"].items() if m in set(models)}
    return registry


def _run_lifecycle(
    bucket: Bucket,
    *,
    oof_producer: str | None = None,
    full_fit_producer: str | None = None,
    full_fit_gpu_type: str | None = None,
    full_fit_lock_sha256: str | None = None,
    equivalence_table_path: Path | None = None,
):
    return asyncio.run(
        life.run_r33_monthly_lifecycle(
            manifest_path="walk_forward/oof_cohorts/c-r33/manifest.json",
            cohort_id="c-r33",
            as_of="2026-10-30",
            cadence="monthly",
            calendar={"mature_max_date": "2026-10-23"},
            dry_run=False,
            poll_only=False,
            bucket=bucket,
            client=Recorder(),
            ops_query=lambda *a: [],
            learning_client=Learning(),
            oof_producer=oof_producer,
            full_fit_producer=full_fit_producer,
            full_fit_gpu_type=full_fit_gpu_type,
            full_fit_lock_sha256=full_fit_lock_sha256,
            equivalence_table_path=equivalence_table_path,
        )
    )


def test_default_equivalence_table_keeps_l4_row_and_has_empty_a100_entry(monkeypatch):
    raw = json.loads(life.COLAB_EQUIVALENCE_TABLE_PATH.read_text(encoding="utf-8"))
    # Existing L4 row untouched
    assert SHADOW_A_LOCK in raw
    assert raw[SHADOW_A_LOCK]["LightGBM"] == "E"
    assert raw[SHADOW_A_LOCK]["TabM"] == "E"
    # Card #1050: legacy single-seed GNN grade ("D") removed until re-measured with 3-seed ensemble.
    assert "GNN" not in raw[SHADOW_A_LOCK]

    # A100 entry exists in `<lock_sha256>|A100` format with NO grades filled (Card #726 fills them)
    a100_key = f"{SHADOW_A_LOCK}|A100"
    assert a100_key in raw
    assert raw[a100_key] == {}

    table, err = life.load_colab_equivalence_table()
    assert err is None and table is not None
    assert a100_key in table
    assert table[a100_key] == {}

    # With empty A100 row, an A100 OOF receipt fails closed (must NOT fall back to L4 row!)
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps({
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": SHADOW_A_LOCK,
    }).encode()
    calls, _ = _patch_lifecycle(
        monkeypatch,
        selected=["LightGBM", "TabM"],
        full_fit={"status": "completed", "retry_required": False, "release_registry": _subset_registry(bucket, ("LightGBM", "TabM"))},
    )
    res = _run_lifecycle(bucket, oof_producer="colab", full_fit_producer="colab")
    assert res["status"] == "failed"
    assert res["reason"] == "r33_cross_env_full_fit_blocked"
    assert res["cross_env_guard"]["detail"] == "models_not_equivalent"
    assert res["cross_env_guard"]["table_key"] == a100_key
    assert calls["dispatch"] == []


def test_legacy_receipt_without_gpu_type_defaults_to_l4(monkeypatch):
    bucket = Bucket()
    # Legacy receipt has NO gpu_type field -> treated as L4 and reads `<lock>` (L4 row)
    bucket.store[RECEIPT_PATH] = json.dumps({
        "producer": "colab",
        "lock_sha256": SHADOW_A_LOCK,
    }).encode()
    selected = ["LightGBM", "ExtraTrees", "TabM"]
    calls, _ = _patch_lifecycle(
        monkeypatch,
        selected=selected,
        full_fit={"status": "completed", "retry_required": False, "release_registry": _subset_registry(bucket, selected)},
    )
    res = _run_lifecycle(bucket, oof_producer="colab", full_fit_producer="modal")
    assert res["status"] == "materialized"
    assert res["cross_env_guard"]["oof_gpu_type"] == "L4"
    assert res["cross_env_guard"]["table_key"] == SHADOW_A_LOCK
    assert len(calls["dispatch"]) == 1


def test_grade_r_blocked_when_full_fit_on_modal_with_mixed_gpu_reason(tmp_path: Path, monkeypatch):
    table_path = _write_table(
        tmp_path,
        {
            f"{LOCK_A}|A100": {
                "LightGBM": "E",
                "TabM": "R",
                "MASTER": "R",
                "evidence": EVIDENCE,
            }
        },
    )
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps({
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": LOCK_A,
    }).encode()
    selected = ["LightGBM", "TabM", "MASTER"]
    calls, _ = _patch_lifecycle(
        monkeypatch,
        selected=selected,
        full_fit={"status": "completed", "retry_required": False, "release_registry": _subset_registry(bucket, selected)},
    )
    res = _run_lifecycle(
        bucket,
        oof_producer="colab",
        full_fit_producer="modal",
        equivalence_table_path=table_path,
    )
    assert res["status"] == "failed"
    assert res["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert res["training_dispatched"] is False
    assert res["cross_env_guard"]["detail"] == "grade_R_blocked_for_modal_full_fit"
    assert res["cross_env_guard"]["has_rank_similar_models"] is True
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


def test_mixed_colab_gpu_and_lock_mismatch_blocked_fail_closed(tmp_path: Path):
    table_path = _write_table(
        tmp_path,
        {
            LOCK_A: {"LightGBM": "E", "TabM": "E", "evidence": EVIDENCE},
            f"{LOCK_A}|A100": {"LightGBM": "E", "TabM": "R", "evidence": EVIDENCE},
        },
    )
    # 1) OOF L4 + full-fit A100 -> blocked with r33_mixed_gpu_full_fit_blocked
    receipt_l4 = {"producer": "colab", "gpu_type": "L4", "lock_sha256": LOCK_A}
    g1 = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "TabM"],
        execution_receipt=receipt_l4,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert g1["allowed"] is False
    assert g1["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert g1["detail"] == "mixed_gpu_type:L4->A100"

    # 2) OOF A100 + full-fit L4 -> blocked with r33_mixed_gpu_full_fit_blocked
    receipt_a100 = {"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}
    g2 = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "TabM"],
        execution_receipt=receipt_a100,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="L4",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert g2["allowed"] is False
    assert g2["reason"] == life.MIXED_GPU_BLOCKED_REASON

    # 3) OOF A100 + full-fit A100 with different lock_sha256 -> blocked with r33_mixed_gpu_full_fit_blocked
    g3 = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "TabM"],
        execution_receipt=receipt_a100,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_B,
        equivalence_table_path=table_path,
    )
    assert g3["allowed"] is False
    assert g3["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert g3["detail"] == "full_fit_lock_sha256_mismatch"

    # 4) OOF A100 + full-fit A100 + matching lock_sha256 -> ALLOWED with pre-seal flag set!
    g4 = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "TabM"],
        execution_receipt=receipt_a100,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert g4["allowed"] is True
    assert g4["requires_full_fit_a100_seal_check"] is True
    assert g4["has_rank_similar_models"] is True


def test_tree_model_grade_r_in_table_is_rejected_fail_closed(tmp_path: Path):
    table_path = _write_table(
        tmp_path,
        {
            f"{LOCK_A}|A100": {
                "LightGBM": "R",
                "TabM": "R",
                "evidence": EVIDENCE,
            }
        },
    )
    guard = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "TabM"],
        execution_receipt={"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A},
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert guard["allowed"] is False
    assert guard["detail"] == "models_not_equivalent"
    assert guard["blocked_models"] == {"LightGBM": "tree_model_grade_R_disallowed"}


def test_pre_seal_full_fit_gpu_verification_blocks_non_a100_and_seals_a100(tmp_path: Path, monkeypatch):
    table_path = _write_table(
        tmp_path,
        {
            f"{LOCK_A}|A100": {
                "LightGBM": "E",
                "TabM": "R",
                "evidence": EVIDENCE,
            }
        },
    )
    selected = ["LightGBM", "TabM"]

    def _make_full_fit_result(bucket: Bucket) -> dict[str, Any]:
        reg = _subset_registry(bucket, selected)
        reg["training_run_id"] = "run-1"
        return {
            "status": "completed",
            "retry_required": False,
            "run_id": "run-1",
            "knowledge_cutoff_date": "2026-10-30",
            "execution_receipt_path": FULL_FIT_RECEIPT_PATH,
            "release_registry": reg,
        }

    # 1) Missing full-fit execution_receipt -> blocks sealing!
    bucket_missing = Bucket()
    bucket_missing.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}).encode()
    _patch_lifecycle(monkeypatch, selected=selected, full_fit=_make_full_fit_result(bucket_missing))
    res_missing = _run_lifecycle(
        bucket_missing,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert res_missing["status"] == "failed"
    assert res_missing["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert res_missing["full_fit_gpu_verification"]["detail"] == "full_fit_execution_receipt_missing"
    assert BUNDLE_PATH not in bucket_missing.store

    # 2) Full-fit execution_receipt ran on L4 instead of A100 -> blocks sealing!
    bucket_l4 = Bucket()
    bucket_l4.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}).encode()
    bucket_l4.store[FULL_FIT_RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "L4", "lock_sha256": LOCK_A}).encode()
    _patch_lifecycle(monkeypatch, selected=selected, full_fit=_make_full_fit_result(bucket_l4))
    res_l4 = _run_lifecycle(
        bucket_l4,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert res_l4["status"] == "failed"
    assert res_l4["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert "full_fit_actual_gpu_type_mismatch" in res_l4["full_fit_gpu_verification"]["detail"]
    assert BUNDLE_PATH not in bucket_l4.store

    # 3) Full-fit execution_receipt has different lock_sha256 -> blocks sealing!
    bucket_bad_lock = Bucket()
    bucket_bad_lock.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}).encode()
    bucket_bad_lock.store[FULL_FIT_RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_B}).encode()
    _patch_lifecycle(monkeypatch, selected=selected, full_fit=_make_full_fit_result(bucket_bad_lock))
    res_bad_lock = _run_lifecycle(
        bucket_bad_lock,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert res_bad_lock["status"] == "failed"
    assert res_bad_lock["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert res_bad_lock["full_fit_gpu_verification"]["detail"] == "full_fit_lock_sha256_mismatch"
    assert BUNDLE_PATH not in bucket_bad_lock.store

    # 4) Full-fit execution_receipt verified A100 + matching lock_sha256 -> SEALS bundle!
    bucket_ok = Bucket()
    bucket_ok.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}).encode()
    bucket_ok.store[FULL_FIT_RECEIPT_PATH] = json.dumps({"producer": "colab", "gpu_type": "A100", "lock_sha256": LOCK_A}).encode()
    _patch_lifecycle(monkeypatch, selected=selected, full_fit=_make_full_fit_result(bucket_ok))
    res_ok = _run_lifecycle(
        bucket_ok,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=LOCK_A,
        equivalence_table_path=table_path,
    )
    assert res_ok["status"] == "materialized"
    assert res_ok["full_fit_gpu_verification"]["allowed"] is True
    assert BUNDLE_PATH in bucket_ok.store


def test_modal_fallback_opens_new_cohort_and_forbids_colab_fold_reuse(monkeypatch):
    from routers import walk_forward as wf
    from services import hmm_market_inputs, trading_config_loader, training_source_preflight, walk_forward_retrain
    from test_external_producer_c4 import FakeBucket, _dec_trading_days, _install_fake_modal

    days = _dec_trading_days()
    bucket = FakeBucket()
    prep_prefix = "universal/oof_forward_prep_v2/dec-r33"
    seq_prefix = "universal/sequence_long/dec"

    class _Cfg:
        config = {}

    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: _Cfg())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(training_source_preflight, "require_single_adjustment_capture", lambda *a, **k: {})
    monkeypatch.setattr(training_source_preflight, "sealed_batch_counts", lambda *a, **k: (5, 5))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "_latest_canonical_prep_prefix", lambda *a, **k: prep_prefix)
    monkeypatch.setattr(
        wf,
        "_oof_lifecycle_calendar",
        lambda cutoff, **kw: (days, {"cutoff": days[-1], "sequence_gcs_prefix": seq_prefix}),
    )
    monkeypatch.setattr(hmm_market_inputs, "load_hmm_window_envs", lambda wd, out: None)

    # 1) Start a Colab OOF dispatch, then abandon it (simulating gpu_unavailable fallback)
    colab_req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="colab",
        full_fit_producer="colab",
    )
    first = asyncio.run(wf.run_walk_forward_oof_lifecycle(colab_req))
    abandoned_cohort_id = first["cohort_id"]
    ep.abandon_external_oof_dispatch(
        bucket,
        cohort_id=abandoned_cohort_id,
        reason="gpu_unavailable",
        apply=True,
    )

    # 2) Trigger Modal fallback -> MUST open a NEW cohort_id and pass resume_manifest_path=None
    captured_payloads: list[dict[str, Any]] = []

    class FakeCall:
        object_id = "fc-modal-fallback-1"

    async def fake_spawn(payload: dict[str, Any]):
        captured_payloads.append(payload)
        return FakeCall()

    _install_fake_modal(monkeypatch, spawn_walk_forward_orchestrator=fake_spawn)

    modal_req = wf.OofLifecycleRequest(
        cadence="monthly",
        model_profile_schema_version=R33_PROFILE,
        end_date=days[-1],
        dry_run=False,
        promote=False,
        dispatch_full_fit=True,
        oof_producer="modal",
        full_fit_producer="modal",
    )
    fallback_res = asyncio.run(wf.run_walk_forward_oof_lifecycle(modal_req))
    assert fallback_res["status"] == "spawned"
    new_cohort_id = fallback_res["cohort_id"]
    assert new_cohort_id != abandoned_cohort_id
    assert new_cohort_id.startswith(f"{abandoned_cohort_id}-modal")
    assert fallback_res["fallback_from_abandoned_cohort_id"] == abandoned_cohort_id
    assert len(captured_payloads) == 1
    assert captured_payloads[0]["cohort_id"] == new_cohort_id
    assert captured_payloads[0]["resume_manifest_path"] is None

    # New dispatch.json lives under new_cohort_id and records provenance; abandoned dispatch stays untouched
    new_dispatch = json.loads(bucket.store[ep.oof_dispatch_path(new_cohort_id)].decode("utf-8"))
    assert new_dispatch["fallback_from_abandoned_cohort_id"] == abandoned_cohort_id
    assert new_dispatch["oof_producer"] == "modal"
    old_dispatch = json.loads(bucket.store[ep.oof_dispatch_path(abandoned_cohort_id)].decode("utf-8"))
    assert old_dispatch["status"] == "external_abandoned"

    # 3) Direct walk_forward_run on Modal targeting the abandoned Colab cohort_id -> HTTP 409 fail-closed!
    cohort_days = days[-207:]
    with pytest.raises(HTTPException) as exc_same:
        asyncio.run(
            wf.walk_forward_run(
                wf.WalkForwardRequest(
                    start_date=cohort_days[0],
                    end_date=cohort_days[-1],
                    train_window_days=60,
                    test_window_days=21,
                    model_profile_schema_version=R33_PROFILE,
                    confirm=True,
                    cohort_id=abandoned_cohort_id,
                    prep_gcs_prefix=prep_prefix,
                    sequence_gcs_prefix=seq_prefix,
                    knowledge_cutoff_date=days[-1],
                    oof_producer="modal",
                )
            )
        )
    assert exc_same.value.status_code == 409
    assert "modal_fallback_requires_new_cohort" in str(exc_same.value.detail)

    # 4) validate_modal_resume_not_from_colab blocks reusing a Colab cohort manifest
    with pytest.raises(ValueError, match="modal_fallback_cannot_reuse_colab_cohort_folds"):
        ep.validate_modal_resume_not_from_colab(
            bucket,
            ep.oof_manifest_path(abandoned_cohort_id),
            resume_manifest={"cohort_id": abandoned_cohort_id},
        )


def test_heartbeat_reader_normalizes_legacy_l4_wait_stages():
    bucket = Bucket()
    fresh_ts = (datetime.now(timezone.utc) - timedelta(minutes=2)).isoformat()
    hb_path = ep.external_heartbeat_path("c-legacy")

    bucket.store[hb_path] = json.dumps({
        "schema_version": ep.EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
        "cohort_id": "c-legacy",
        "producer": "colab",
        "updated_at": fresh_ts,
        "stage": "waiting_l4_capacity",
    }).encode()
    hb_wait = ep.inspect_external_heartbeat(bucket, "c-legacy")
    assert hb_wait["stage"] == "waiting_l4_capacity"
    assert hb_wait["normalized_stage"] == "waiting_gpu_capacity"

    bucket.store[hb_path] = json.dumps({
        "schema_version": ep.EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
        "cohort_id": "c-legacy",
        "producer": "colab",
        "updated_at": fresh_ts,
        "stage": "l4_unavailable_6h",
        "gpu_type": "A100",
    }).encode()
    hb_unavail = ep.inspect_external_heartbeat(bucket, "c-legacy")
    assert hb_unavail["stage"] == "l4_unavailable_6h"
    assert hb_unavail["normalized_stage"] == "gpu_unavailable"
    assert hb_unavail["gpu_type"] == "A100"
