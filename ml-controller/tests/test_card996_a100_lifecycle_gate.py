"""Card #996 §4, Card #726 & Card #1062: A100 equivalence table, Grade R full-fit guard, pre-seal check, and Modal new-cohort guard.

Covers SPEC §4 & §測試 4–5 + Card #726 / Card #1062 30-model A100 equivalence table:
- Default r33_colab_equivalence_v1.json retains L4 row byte-identical and holds all 30 `<lock>|A100` grades (10 E + 7 N + 10 R + 3 D; 100% of `R33_CANDIDATE_MODELS`).
- `GNN` (3-seed, Card #1062 A100-vs-A100 retrain comparison, receipt `edfc167d999e`) is Grade R and passes on A100 OOF + A100 full-fit + matching lock (still blocked on Modal full-fit).
- Grade D models (`TimeXer`, `PatchTST`, `iTransformer`) and unknown/missing models are blocked before dispatch/boot on A100 (no fallback to L4).
- All 27 eligible A100 models (`E`/`N`/`R`, including `GNN` and all 6 `trees6` tree variants) pass the A100 equivalence gate.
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
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi import HTTPException

from services import external_producer as ep
from services import r33_monthly_lifecycle as life
from services.alpha_model_roster import R33_CANDIDATE_MODELS
from services.formal_feature_contract import R33_PROFILE
from test_r33_monthly_lifecycle import Bucket, Learning, Recorder, _patch_lifecycle, _registry_with_metadata

SHADOW_A_LOCK = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
L4_ROW_CANONICAL_SHA256 = "f4a31bdb1ccedbf178a268030483a4f813d5735b2a292705672e72906d2f12f4"
A100_AUDIT_REPORT_REL = "audits/r33-colab-a100-w6-20261230/REPORT.md"
A100_AUDIT_GRADES_REL = "audits/r33-colab-a100-w6-20261230/grades.json"
A100_AUDIT_TREES6_GRADES_REL = "audits/r33-colab-a100-w6-20261230/grades-trees6.json"
A100_GRADES_JSON_SHA256 = "22c94ce1bd1d725bb6f9a3696cc6efb29d5b6d69eb1df2b9dc56bb0e714fdb44"
A100_SOURCE_EQUIVALENCE_SHA256 = "a31a4e18a8a9896f81228cbbaecb4a37fb89013ffb37d4a71d1783d252b69852"
A100_TREES6_GRADES_JSON_SHA256 = "3ada174200f06ca492975478fa627a102ccbf8f36610dddd080362ac7ea517f5"
A100_TREES6_SOURCE_EQUIVALENCE_SHA256 = "caca3d8e9a7aaee533e5a1ccd0b4b068b1b116edcf81a0867711ac8eabd1dce2"
CARD1062_GNN_A100_RECEIPT_SHA256 = "edfc167d999ee81c1bb14c9012248db85962e18c4b7b228e8c1fa42ca6e51f3c"
CARD1062_GNN_A100_RECEIPT_PREFIX = "edfc167d999e"
PRE_CARD1062_EQUIVALENCE_TABLE_SHA256 = "89551848bf383f0b33228c6e1447649f5dc63b5f05cbfb6da10c24145de9172e"
A100_EXPECTED_GRADES: dict[str, str] = {
    "ALSTM": "R",
    "ExtraTrees": "N",
    "ExtraTrees_MKT0": "N",
    "ExtraTrees_MKT16": "N",
    "ExtraTrees_MKT16O": "N",
    "ExtraTrees_MKT18": "N",
    "ExtraTrees_MKT18O": "N",
    "ExtraTrees_MKT9": "N",
    "GNN": "R",
    "LightGBM": "E",
    "LightGBM_CHIPFUND": "E",
    "LightGBM_CHIPFUND_MKT16O": "E",
    "LightGBM_H20": "E",
    "LightGBM_H20_MKT16O": "E",
    "LightGBM_MKT0": "E",
    "LightGBM_NOETF": "E",
    "LightGBM_NOETF_CRASH": "E",
    "LightGBM_NOTECH": "E",
    "LightGBM_NOTECH_MKT16O": "E",
    "MASTER": "R",
    "MASTER_MKT16O": "R",
    "MASTER_RESID3": "R",
    "MASTER_RESID3_MKT16O": "R",
    "ModernNCA": "R",
    "ModernNCA_MKT16O": "R",
    "PatchTST": "D",
    "TabM": "R",
    "TabM_MKT9": "R",
    "TimeXer": "D",
    "iTransformer": "D",
}
A100_GRADE_D_MODELS = ("TimeXer", "PatchTST", "iTransformer")
A100_TREES6_EXPECTED_GRADES: dict[str, str] = {
    "ExtraTrees_MKT0": "N",
    "ExtraTrees_MKT9": "N",
    "ExtraTrees_MKT16": "N",
    "ExtraTrees_MKT18": "N",
    "LightGBM_MKT0": "E",
    "LightGBM_NOETF": "E",
}
A100_ELIGIBLE_MODELS = tuple(sorted(m for m, g in A100_EXPECTED_GRADES.items() if g in ("E", "N", "R")))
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


def test_default_equivalence_table_keeps_l4_row_byte_identical_and_matches_card726_a100_30_models():
    repo_root = Path(__file__).resolve().parents[2]
    raw_text = life.COLAB_EQUIVALENCE_TABLE_PATH.read_text(encoding="utf-8")
    raw = json.loads(raw_text)

    # 1) Existing L4 row equals the frozen row minus the GNN grade that Card #1050 removed
    assert SHADOW_A_LOCK in raw
    l4_canon = json.dumps({**raw[SHADOW_A_LOCK], "GNN": "D"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    assert hashlib.sha256(l4_canon).hexdigest() == L4_ROW_CANONICAL_SHA256
    assert raw[SHADOW_A_LOCK]["LightGBM"] == "E"
    assert raw[SHADOW_A_LOCK]["TabM"] == "E"
    # Card #1050: legacy single-seed GNN grade ("D") removed until re-measured with 3-seed ensemble.
    assert "GNN" not in raw[SHADOW_A_LOCK]
    assert raw[SHADOW_A_LOCK]["evidence"] == "audits/r33-colab-shadow-a-20261219/REPORT.md"

    # 2) A100 entry exists in `<lock_sha256>|A100` format with all 30 models (10 E + 7 N + 10 R + 3 D)
    #    and EVERY OTHER BYTE of r33_colab_equivalence_v1.json outside the single `"GNN": "D" -> "R"` edit
    #    remains byte-for-byte identical to pre-Card-#1062 main (`PRE_CARD1062_EQUIVALENCE_TABLE_SHA256`).
    assert raw_text.count('    "GNN": "R",\n') == 1
    reverted_bytes = raw_text.replace('    "GNN": "R",\n', '    "GNN": "D",\n', 1).encode("utf-8")
    assert hashlib.sha256(reverted_bytes).hexdigest() == PRE_CARD1062_EQUIVALENCE_TABLE_SHA256

    a100_key = f"{SHADOW_A_LOCK}|A100"
    assert a100_key in raw
    table, err = life.load_colab_equivalence_table()
    assert err is None and table is not None
    a100_entry = table[a100_key]
    assert a100_entry["evidence"] == A100_AUDIT_REPORT_REL

    populated_models = {k: v for k, v in a100_entry.items() if k != "evidence"}
    assert len(populated_models) == 30
    assert populated_models == A100_EXPECTED_GRADES
    assert sum(1 for g in populated_models.values() if g == "E") == 10
    assert sum(1 for g in populated_models.values() if g == "N") == 7
    assert sum(1 for g in populated_models.values() if g == "R") == 10
    assert sum(1 for g in populated_models.values() if g == "D") == 3
    assert set(populated_models) == set(R33_CANDIDATE_MODELS)

    # 3) Audit evidence files (Card #726 frozen 24-model grades.json + 6-model grades-trees6.json) stay untouched;
    #    only GNN is overridden from historical 1-seed "D" to Card #1062 3-seed "R".
    report_path = repo_root / A100_AUDIT_REPORT_REL
    grades_path = repo_root / A100_AUDIT_GRADES_REL
    trees6_path = repo_root / A100_AUDIT_TREES6_GRADES_REL
    assert report_path.is_file()
    assert grades_path.is_file()
    assert trees6_path.is_file()

    grades_bytes = grades_path.read_bytes()
    assert hashlib.sha256(grades_bytes).hexdigest() == A100_GRADES_JSON_SHA256
    grades_doc = json.loads(grades_bytes.decode("utf-8"))
    assert grades_doc["gpu_type"] == "A100"
    assert grades_doc["fold"] == "w6"
    assert grades_doc["lock_sha256"] == SHADOW_A_LOCK
    assert grades_doc["source_equivalence_sha256"] == A100_SOURCE_EQUIVALENCE_SHA256
    assert grades_doc["grades"]["GNN"] == "D"

    trees6_bytes = trees6_path.read_bytes()
    assert hashlib.sha256(trees6_bytes).hexdigest() == A100_TREES6_GRADES_JSON_SHA256
    trees6_doc = json.loads(trees6_bytes.decode("utf-8"))
    assert trees6_doc["gpu_type"] == "A100"
    assert trees6_doc["fold"] == "w6"
    assert trees6_doc["lock_sha256"] == SHADOW_A_LOCK
    assert trees6_doc["source_equivalence_sha256"] == A100_TREES6_SOURCE_EQUIVALENCE_SHA256
    assert trees6_doc["grades"] == A100_TREES6_EXPECTED_GRADES

    assert set(grades_doc["grades"]).isdisjoint(set(trees6_doc["grades"]))
    assert {**grades_doc["grades"], **trees6_doc["grades"], "GNN": "R"} == populated_models

    report_text = report_path.read_text(encoding="utf-8")
    assert A100_TREES6_GRADES_JSON_SHA256 in report_text
    assert A100_TREES6_SOURCE_EQUIVALENCE_SHA256 in report_text
    assert "A100 訓練兩次互比" in report_text
    assert CARD1062_GNN_A100_RECEIPT_PREFIX in report_text
    assert CARD1062_GNN_A100_RECEIPT_SHA256 in report_text


def test_empty_a100_table_row_fails_closed_without_l4_fallback(tmp_path: Path, monkeypatch):
    # Even when L4 row is populated, an empty `<lock>|A100` row must fail closed (never fall back to L4).
    table_path = _write_table(
        tmp_path,
        {
            SHADOW_A_LOCK: {"LightGBM": "E", "TabM": "E", "evidence": EVIDENCE},
            f"{SHADOW_A_LOCK}|A100": {},
        },
    )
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
    res = _run_lifecycle(
        bucket,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
        equivalence_table_path=table_path,
    )
    assert res["status"] == "failed"
    assert res["reason"] == "r33_cross_env_full_fit_blocked"
    assert res["training_dispatched"] is False
    assert res["cross_env_guard"]["detail"] == "models_not_equivalent"
    assert res["cross_env_guard"]["table_key"] == f"{SHADOW_A_LOCK}|A100"
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize("grade_d_model", A100_GRADE_D_MODELS)
def test_live_a100_table_blocks_every_grade_d_model_before_dispatch(monkeypatch, grade_d_model: str):
    a100_key = f"{SHADOW_A_LOCK}|A100"
    receipt = {
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": SHADOW_A_LOCK,
    }
    # Standalone guard check
    solo_guard = life.evaluate_cross_env_full_fit_guard(
        roster=[grade_d_model],
        execution_receipt=receipt,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert solo_guard["allowed"] is False
    assert solo_guard["reason"] == life.CROSS_ENV_BLOCKED_REASON
    assert solo_guard["detail"] == "models_not_equivalent"
    assert solo_guard["table_key"] == a100_key
    assert solo_guard["blocked_models"] == {grade_d_model: "grade_D"}

    # Full lifecycle check with an eligible partner: must block BEFORE boot/dispatch
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps(receipt).encode()
    selected = ["LightGBM", grade_d_model]
    calls, _ = _patch_lifecycle(
        monkeypatch,
        selected=selected,
        full_fit={"status": "completed", "retry_required": False, "release_registry": _subset_registry(bucket, selected)},
    )
    res = _run_lifecycle(
        bucket,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert res["status"] == "failed"
    assert res["reason"] == life.CROSS_ENV_BLOCKED_REASON
    assert res["training_dispatched"] is False
    assert res["cross_env_guard"]["allowed"] is False
    assert res["cross_env_guard"]["detail"] == "models_not_equivalent"
    assert res["cross_env_guard"]["table_key"] == a100_key
    assert res["cross_env_guard"]["blocked_models"] == {grade_d_model: "grade_D"}
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize(("trees6_model", "expected_grade"), sorted(A100_TREES6_EXPECTED_GRADES.items()))
def test_live_a100_table_passes_every_trees6_model_and_allows_modal_or_a100_full_fit(
    trees6_model: str, expected_grade: str
):
    a100_key = f"{SHADOW_A_LOCK}|A100"
    receipt = {
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": SHADOW_A_LOCK,
    }
    for full_fit_producer, ff_gpu, ff_lock in (
        ("colab", "A100", SHADOW_A_LOCK),
        ("modal", None, None),
    ):
        guard = life.evaluate_cross_env_full_fit_guard(
            roster=[trees6_model],
            execution_receipt=receipt,
            oof_producer="colab",
            full_fit_producer=full_fit_producer,
            full_fit_gpu_type=ff_gpu,
            full_fit_lock_sha256=ff_lock,
        )
        assert guard["triggered"] is True
        assert guard["allowed"] is True
        assert guard["blocked_models"] == {}
        assert guard["table_key"] == a100_key
        assert guard["grades"] == {trees6_model: expected_grade}
        assert guard["has_rank_similar_models"] is False


def test_partial_a100_table_blocks_missing_model_without_l4_fallback(tmp_path: Path):
    # Even when a model exists as E/N on L4, omitting it from `<lock>|A100` must fail closed (no L4 fallback).
    table_path = _write_table(
        tmp_path,
        {
            SHADOW_A_LOCK: {"LightGBM": "E", "LightGBM_NOETF": "E", "evidence": EVIDENCE},
            f"{SHADOW_A_LOCK}|A100": {"LightGBM": "E", "evidence": EVIDENCE},
        },
    )
    guard = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", "LightGBM_NOETF"],
        execution_receipt={
            "producer": "colab",
            "gpu_type": "A100",
            "lock_sha256": SHADOW_A_LOCK,
        },
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
        equivalence_table_path=table_path,
    )
    assert guard["allowed"] is False
    assert guard["reason"] == life.CROSS_ENV_BLOCKED_REASON
    assert guard["detail"] == "models_not_equivalent"
    assert guard["table_key"] == f"{SHADOW_A_LOCK}|A100"
    assert guard["blocked_models"] == {"LightGBM_NOETF": "missing_from_table"}


def test_live_a100_table_blocks_unknown_model_fail_closed():
    a100_key = f"{SHADOW_A_LOCK}|A100"
    unknown = "UnknownModel_NotInA100Table"
    guard = life.evaluate_cross_env_full_fit_guard(
        roster=["LightGBM", unknown],
        execution_receipt={
            "producer": "colab",
            "gpu_type": "A100",
            "lock_sha256": SHADOW_A_LOCK,
        },
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert guard["allowed"] is False
    assert guard["reason"] == life.CROSS_ENV_BLOCKED_REASON
    assert guard["detail"] == "models_not_equivalent"
    assert guard["table_key"] == a100_key
    assert guard["blocked_models"] == {unknown: "missing_from_table"}


def test_live_a100_table_passes_all_27_eligible_models_and_materializes_subset(monkeypatch):
    a100_key = f"{SHADOW_A_LOCK}|A100"
    receipt = {
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": SHADOW_A_LOCK,
    }
    # 1) All 27 eligible E/N/R models (including Card #1062 Grade-R GNN) together PASS the A100 equivalence gate
    assert len(A100_ELIGIBLE_MODELS) == 27
    assert "GNN" in A100_ELIGIBLE_MODELS
    guard_all27 = life.evaluate_cross_env_full_fit_guard(
        roster=A100_ELIGIBLE_MODELS,
        execution_receipt=receipt,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert guard_all27["triggered"] is True
    assert guard_all27["allowed"] is True
    assert guard_all27["blocked_models"] == {}
    assert guard_all27["table_key"] == a100_key
    assert guard_all27["evidence"] == A100_AUDIT_REPORT_REL
    assert guard_all27["has_rank_similar_models"] is True
    assert guard_all27["requires_full_fit_a100_seal_check"] is True
    assert guard_all27["grades"] == {m: A100_EXPECTED_GRADES[m] for m in A100_ELIGIBLE_MODELS}

    # 2) Same live table STILL blocks Grade R models (including GNN) if full-fit is dispatched on Modal
    guard_modal_r = life.evaluate_cross_env_full_fit_guard(
        roster=("LightGBM", "TabM", "MASTER", "GNN"),
        execution_receipt=receipt,
        oof_producer="colab",
        full_fit_producer="modal",
    )
    assert guard_modal_r["allowed"] is False
    assert guard_modal_r["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert guard_modal_r["detail"] == "grade_R_blocked_for_modal_full_fit"
    assert guard_modal_r["blocked_models"]["GNN"] == "grade_R_blocked_for_modal_full_fit"

    # 3) End-to-end lifecycle materializes a multi-grade (E + N + R including GNN) eligible A100 subset
    selected = ["LightGBM", "ExtraTrees", "TabM", "ALSTM", "ModernNCA", "MASTER", "GNN"]
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps(receipt).encode()
    bucket.store[FULL_FIT_RECEIPT_PATH] = json.dumps(receipt).encode()
    reg = _subset_registry(bucket, selected)
    reg["training_run_id"] = "run-1"
    calls, _ = _patch_lifecycle(
        monkeypatch,
        selected=selected,
        full_fit={
            "status": "completed",
            "retry_required": False,
            "run_id": "run-1",
            "knowledge_cutoff_date": "2026-10-30",
            "execution_receipt_path": FULL_FIT_RECEIPT_PATH,
            "release_registry": reg,
        },
    )
    res = _run_lifecycle(
        bucket,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert res["status"] == "materialized"
    assert res["cross_env_guard"]["allowed"] is True
    assert res["cross_env_guard"]["table_key"] == a100_key
    assert res["cross_env_guard"]["grades"]["GNN"] == "R"
    assert res["full_fit_gpu_verification"]["allowed"] is True
    assert len(calls["dispatch"]) == 1
    assert BUNDLE_PATH in bucket.store


def test_card1062_gnn_a100_grade_r_allows_a100_blocks_modal_and_keeps_three_seq_models_grade_d(monkeypatch):
    """Card #1062 Item 3: GNN A100=R passes A100 formal training; iTransformer/PatchTST/TimeXer stay D & blocked; all other rows byte-identical."""
    a100_key = f"{SHADOW_A_LOCK}|A100"
    a100_receipt = {
        "producer": "colab",
        "gpu_type": "A100",
        "lock_sha256": SHADOW_A_LOCK,
    }

    # 1) GNN solo passes A100 equivalence guard and full-fit lifecycle materialization on A100 + matching lock
    gnn_guard = life.evaluate_cross_env_full_fit_guard(
        roster=["GNN"],
        execution_receipt=a100_receipt,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert gnn_guard["triggered"] is True
    assert gnn_guard["allowed"] is True
    assert gnn_guard["blocked_models"] == {}
    assert gnn_guard["table_key"] == a100_key
    assert gnn_guard["grades"] == {"GNN": "R"}
    assert gnn_guard["has_rank_similar_models"] is True
    assert gnn_guard["requires_full_fit_a100_seal_check"] is True

    bucket_gnn = Bucket()
    bucket_gnn.store[RECEIPT_PATH] = json.dumps(a100_receipt).encode()
    bucket_gnn.store[FULL_FIT_RECEIPT_PATH] = json.dumps(a100_receipt).encode()
    reg = _subset_registry(bucket_gnn, ("GNN",))
    reg["training_run_id"] = "run-1"
    calls_gnn, _ = _patch_lifecycle(
        monkeypatch,
        selected=["GNN"],
        full_fit={
            "status": "completed",
            "retry_required": False,
            "run_id": "run-1",
            "knowledge_cutoff_date": "2026-10-30",
            "execution_receipt_path": FULL_FIT_RECEIPT_PATH,
            "release_registry": reg,
        },
    )
    res_gnn = _run_lifecycle(
        bucket_gnn,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert res_gnn["status"] == "materialized"
    assert res_gnn["cross_env_guard"]["allowed"] is True
    assert res_gnn["cross_env_guard"]["grades"] == {"GNN": "R"}
    assert res_gnn["full_fit_gpu_verification"]["allowed"] is True
    assert len(calls_gnn["dispatch"]) == 1
    assert BUNDLE_PATH in bucket_gnn.store

    # 2) GNN Grade R still blocks Modal full-fit and legacy L4 OOF (no fallback)
    gnn_modal = life.evaluate_cross_env_full_fit_guard(
        roster=["GNN"],
        execution_receipt=a100_receipt,
        oof_producer="colab",
        full_fit_producer="modal",
    )
    assert gnn_modal["allowed"] is False
    assert gnn_modal["reason"] == life.MIXED_GPU_BLOCKED_REASON
    assert gnn_modal["blocked_models"] == {"GNN": "grade_R_blocked_for_modal_full_fit"}

    gnn_l4 = life.evaluate_cross_env_full_fit_guard(
        roster=["GNN"],
        execution_receipt={"producer": "colab", "gpu_type": "L4", "lock_sha256": SHADOW_A_LOCK},
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="L4",
        full_fit_lock_sha256=SHADOW_A_LOCK,
    )
    assert gnn_l4["allowed"] is False
    assert gnn_l4["reason"] == life.CROSS_ENV_BLOCKED_REASON
    assert gnn_l4["blocked_models"] == {"GNN": "missing_from_table"}

    # 3) iTransformer, PatchTST, TimeXer remain Grade D and blocked before dispatch
    table, err = life.load_colab_equivalence_table()
    assert err is None and table is not None
    for blocked_model in ("iTransformer", "PatchTST", "TimeXer"):
        assert table[a100_key][blocked_model] == "D"
        g_blocked = life.evaluate_cross_env_full_fit_guard(
            roster=["GNN", blocked_model],
            execution_receipt=a100_receipt,
            oof_producer="colab",
            full_fit_producer="colab",
            full_fit_gpu_type="A100",
            full_fit_lock_sha256=SHADOW_A_LOCK,
        )
        assert g_blocked["allowed"] is False
        assert g_blocked["reason"] == life.CROSS_ENV_BLOCKED_REASON
        assert g_blocked["blocked_models"] == {blocked_model: "grade_D"}

    # 4) Exact byte-for-byte invariance for every row outside `"GNN": "R"` in r33_colab_equivalence_v1.json
    raw_text = life.COLAB_EQUIVALENCE_TABLE_PATH.read_text(encoding="utf-8")
    assert raw_text.count('    "GNN": "R",\n') == 1
    assert (
        hashlib.sha256(raw_text.replace('    "GNN": "R",\n', '    "GNN": "D",\n', 1).encode("utf-8")).hexdigest()
        == PRE_CARD1062_EQUIVALENCE_TABLE_SHA256
    )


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
