"""Card #700 (#663-C6): R33 lifecycle cross-env guard & Colab equivalence table (fail-closed)."""
from __future__ import annotations

import asyncio
import inspect
import json
from pathlib import Path

import pytest

from services import r33_monthly_lifecycle as life
from services.alpha_model_roster import R33_MODELS
from test_r33_monthly_lifecycle import Bucket, Learning, Recorder, _patch_lifecycle, _registry_with_metadata

LOCK_A = "a" * 64
LOCK_B = "b" * 64
RECEIPT_PATH = "walk_forward/oof_cohorts/c-r33/execution_receipt.json"
DISPATCH_PATH = "walk_forward/oof_cohorts/c-r33/dispatch.json"
BUNDLE_PATH = "r33/monthly_candidates/c-r33/bundle.json"
EVIDENCE = "audits/r33-colab-shadow-a-20261221/report.md"


def _write_table(tmp_path: Path, payload) -> Path:
    path = tmp_path / "r33_colab_equivalence_v1.json"
    if isinstance(payload, str):
        path.write_text(payload, encoding="utf-8")
    else:
        path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _subset_registry(bucket: Bucket, models):
    registry = _registry_with_metadata(bucket)
    registry["artifacts"] = {m: a for m, a in registry["artifacts"].items() if m in set(models)}
    return registry


def _run_guard(bucket: Bucket, *, oof_producer=None, full_fit_producer=None, equivalence_table_path=None):
    return asyncio.run(life.run_r33_monthly_lifecycle(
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
        equivalence_table_path=equivalence_table_path,
    ))


SHADOW_A_LOCK_SHA256 = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
SHADOW_A_EXPECTED_GRADES = {
    "ALSTM": "E",
    "ExtraTrees": "N",
    "ExtraTrees_MKT0": "N",
    "ExtraTrees_MKT16": "N",
    "ExtraTrees_MKT18": "N",
    "ExtraTrees_MKT9": "N",
    "LightGBM": "E",
    "LightGBM_MKT0": "E",
    "LightGBM_NOETF": "E",
    "PatchTST": "E",
    "TabM": "E",
    "TabM_MKT9": "E",
    "TimeXer": "E",
    "iTransformer": "E",
}


def test_default_equivalence_table_populated_for_shadow_a_and_fails_closed_for_unknown_lock_and_gnn(monkeypatch):
    assert life.COLAB_EQUIVALENCE_TABLE_PATH.is_file()
    raw = json.loads(life.COLAB_EQUIVALENCE_TABLE_PATH.read_text(encoding="utf-8"))
    assert SHADOW_A_LOCK_SHA256 in raw
    table, err = life.load_colab_equivalence_table()
    assert err is None and table is not None
    entry = table[SHADOW_A_LOCK_SHA256]
    assert entry["evidence"] == "audits/r33-colab-shadow-a-20261219/REPORT.md"
    assert {k: v for k, v in entry.items() if k != "evidence"} == SHADOW_A_EXPECTED_GRADES

    # Unknown lock_sha256 still fails closed.
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "lock_sha256": LOCK_A}).encode()
    calls, _ = _patch_lifecycle(monkeypatch, selected=["LightGBM", "ExtraTrees"],
                                full_fit={"status": "completed", "retry_required": False,
                                          "release_registry": _subset_registry(bucket, ("LightGBM", "ExtraTrees"))})
    result = _run_guard(bucket)
    assert result["status"] == "failed"
    assert result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["training_dispatched"] is False
    assert result["full_fit_dispatch"] == {"status": "not_dispatched", "reason": "r33_cross_env_full_fit_blocked"}
    assert result["cross_env_guard"]["detail"] == "lock_sha256_not_in_table"
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store

    # GNN (legacy grade D removed by Card #1050 until 3-seed re-measurement) fails closed under the live Shadow-A lock.
    bucket_gnn = Bucket()
    bucket_gnn.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "lock_sha256": SHADOW_A_LOCK_SHA256}).encode()
    calls_gnn, _ = _patch_lifecycle(monkeypatch, selected=["LightGBM", "GNN"],
                                    full_fit={"status": "completed", "retry_required": False,
                                              "release_registry": _subset_registry(bucket_gnn, ("LightGBM", "GNN"))})
    result_gnn = _run_guard(bucket_gnn)
    assert result_gnn["status"] == "failed"
    assert result_gnn["reason"] == "r33_cross_env_full_fit_blocked"
    assert result_gnn["cross_env_guard"]["detail"] == "models_not_equivalent"
    assert result_gnn["cross_env_guard"]["blocked_models"] == {"GNN": "missing_from_table"}
    assert calls_gnn["dispatch"] == []

    # Non-GNN E/N models are allowed under the live Shadow-A lock.
    base_roster = ("ExtraTrees", "ALSTM", "LightGBM", "TabM")
    bucket_ok = Bucket()
    bucket_ok.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "lock_sha256": SHADOW_A_LOCK_SHA256}).encode()
    calls_ok, _ = _patch_lifecycle(monkeypatch, selected=list(base_roster),
                                   full_fit={"status": "completed", "retry_required": False,
                                             "release_registry": _subset_registry(bucket_ok, base_roster)})
    result_ok = _run_guard(bucket_ok)
    assert result_ok["status"] == "materialized"
    assert result_ok["cross_env_guard"]["allowed"] is True
    assert result_ok["cross_env_guard"]["lock_sha256"] == SHADOW_A_LOCK_SHA256
    assert len(calls_ok["dispatch"]) == 1

    # All 9 Dec prod-serving S models (including challengers) are E/N and allowed by the live table.
    dec_s_all9 = (
        "ExtraTrees", "ALSTM", "LightGBM_MKT0", "ExtraTrees_MKT0", "ExtraTrees_MKT9",
        "ExtraTrees_MKT16", "TabM_MKT9", "ExtraTrees_MKT18", "LightGBM_NOETF",
    )
    for model_name in dec_s_all9:
        assert entry[model_name] in ("E", "N")


@pytest.mark.parametrize("receipt_payload", [
    {"producer": "colab", "lock_sha256": LOCK_A},
    {"producer_runtime": "colab", "lock_sha256": LOCK_A},
    {"producer": "colab", "producer_runtime": "colab-l4", "lock_sha256": LOCK_A},
    {"runtime": "colab_ultra", "lock_sha256": LOCK_A},
])
def test_colab_cohort_allows_dispatch_when_all_selected_models_are_e_or_n(monkeypatch, tmp_path, receipt_payload):
    roster = ("LightGBM", "ExtraTrees")
    table_path = _write_table(tmp_path, {
        LOCK_A: {
            "evidence": EVIDENCE,
            "LightGBM": "E",
            "ExtraTrees": "N",
            # A model outside S with grade D must NOT block when every S member is E or N.
            "TimeXer": "D",
        }
    })
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps(receipt_payload).encode()
    registry = _subset_registry(bucket, roster)
    calls, _ = _patch_lifecycle(monkeypatch, selected=list(roster),
                                full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "materialized"
    assert len(calls["dispatch"]) == 1
    assert calls["dispatch"][0]["release_models"] == roster
    assert BUNDLE_PATH in bucket.store
    guard = result["cross_env_guard"]
    assert guard["triggered"] is True and guard["allowed"] is True
    assert guard["lock_sha256"] == LOCK_A
    assert guard["grades"] == {"LightGBM": "E", "ExtraTrees": "N"}
    assert guard["evidence"] == EVIDENCE
    assert guard["oof_producer"] == "colab" and guard["full_fit_producer"] == "modal"


def test_colab_cohort_blocks_when_any_selected_model_is_grade_d(monkeypatch, tmp_path):
    roster = ("LightGBM", "ExtraTrees", "TabM")
    table_path = _write_table(tmp_path, {
        LOCK_A: {
            "evidence": EVIDENCE,
            "LightGBM": "E",
            "ExtraTrees": "N",
            "TabM": "D",
        }
    })
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "lock_sha256": LOCK_A}).encode()
    registry = _subset_registry(bucket, roster)
    calls, _ = _patch_lifecycle(monkeypatch, selected=list(roster),
                                full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed"
    assert result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["training_dispatched"] is False
    assert result["full_fit_dispatch"] == {"status": "not_dispatched", "reason": "r33_cross_env_full_fit_blocked"}
    assert result["cross_env_guard"]["detail"] == "models_not_equivalent"
    assert result["cross_env_guard"]["blocked_models"] == {"TabM": "grade_D"}
    assert result["cross_env_guard"]["grades"] == {"LightGBM": "E", "ExtraTrees": "N", "TabM": "D"}
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


def test_colab_cohort_blocks_when_any_selected_model_is_missing_from_table(monkeypatch, tmp_path):
    roster = ("LightGBM", "ExtraTrees", "GNN")
    table_path = _write_table(tmp_path, {
        LOCK_A: {
            "evidence": EVIDENCE,
            "LightGBM": "E",
            "ExtraTrees": "N",
        }
    })
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps({"producer": "colab", "lock_sha256": LOCK_A}).encode()
    calls, _ = _patch_lifecycle(monkeypatch, selected=list(roster),
                                full_fit={"status": "completed", "retry_required": False,
                                          "release_registry": _subset_registry(bucket, roster)})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["cross_env_guard"]["blocked_models"] == {"GNN": "missing_from_table"}
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize("receipt_payload,expected_detail", [
    ({"producer": "colab", "lock_sha256": LOCK_B}, "lock_sha256_not_in_table"),
    ({"producer": "colab"}, "lock_sha256_missing"),
    ({"producer": "colab", "lock_sha256": ""}, "execution_receipt_lock_sha256_invalid"),
    ({"producer": "colab", "lock_sha256": "  " + LOCK_A}, "execution_receipt_lock_sha256_invalid"),
    ({"producer": "colab", "lock_sha256": LOCK_A, "lock_sha": LOCK_B}, "lock_sha256_conflict"),
])
def test_colab_cohort_blocks_when_lock_sha256_missing_invalid_or_unmatched(
        monkeypatch, tmp_path, receipt_payload, expected_detail):
    roster = ("LightGBM",)
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E"}})
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = json.dumps(receipt_payload).encode()
    calls, _ = _patch_lifecycle(monkeypatch, selected=list(roster),
                                full_fit={"status": "completed", "retry_required": False,
                                          "release_registry": _subset_registry(bucket, roster)})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["cross_env_guard"]["detail"] == expected_detail
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize("oof_prod,ff_prod,receipt,grade,expect_allowed", [
    # OOF=colab + full_fit=modal (Part 1 cross-env)
    ("colab", "modal", {"producer": "colab", "lock_sha256": LOCK_A}, "E", True),
    ("colab", "modal", {"producer": "colab", "lock_sha256": LOCK_A}, "D", False),
    # OOF=colab + full_fit=colab (Part 1 + Part 2 both Colab; Wei D6 still gates D grade)
    ("colab", "colab", {"producer": "colab", "lock_sha256": LOCK_A}, "N", True),
    ("colab", "colab", {"producer": "colab", "lock_sha256": LOCK_A}, "D", False),
    # OOF=modal + full_fit=colab (reverse cross-env mismatch)
    ("modal", "colab", None, "E", False),  # missing execution_receipt -> fail-closed
    ("modal", "colab", {"producer": "modal", "lock_sha256": LOCK_A}, "D", False),
    ("modal", "colab", {"producer": "modal", "lock_sha256": LOCK_A}, "E", True),
])
def test_cross_env_producer_combinations(monkeypatch, tmp_path, oof_prod, ff_prod, receipt, grade, expect_allowed):
    roster = ("LightGBM",)
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": grade}})
    bucket = Bucket()
    if receipt is not None:
        bucket.store[RECEIPT_PATH] = json.dumps(receipt).encode()
    registry = _subset_registry(bucket, roster)
    calls, _ = _patch_lifecycle(monkeypatch, selected=list(roster),
                                full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    result = _run_guard(bucket, oof_producer=oof_prod, full_fit_producer=ff_prod, equivalence_table_path=table_path)
    if expect_allowed:
        assert result["status"] == "materialized"
        assert len(calls["dispatch"]) == 1
        if ff_prod == "modal":
            assert "full_fit_producer" not in calls["dispatch"][0]
        else:
            assert calls["dispatch"][0]["full_fit_producer"] == ff_prod
        assert BUNDLE_PATH in bucket.store
        assert result["cross_env_guard"]["triggered"] is True
        assert result["cross_env_guard"]["allowed"] is True
    else:
        assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
        assert calls["dispatch"] == []
        assert BUNDLE_PATH not in bucket.store


def test_full_fit_producer_forwarded_unconditionally_and_fails_closed_without_signature_probe(monkeypatch, tmp_path):
    import routers.walk_forward as wf
    assert "inspect.signature" not in inspect.getsource(life.run_r33_monthly_lifecycle)

    roster = ("LightGBM",)
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    grade_d_dir = tmp_path / "grade_d"
    grade_d_dir.mkdir()
    allowed_dir = tmp_path / "allowed"
    allowed_dir.mkdir()
    empty_table_path = _write_table(empty_dir, {})
    grade_d_table_path = _write_table(grade_d_dir, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "D"}})
    allowed_table_path = _write_table(allowed_dir, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E"}})

    def _modal_bucket(*, with_lock: bool = True):
        b = Bucket()
        payload = {"producer_runtime": "modal"}
        if with_lock:
            payload["lock_sha256"] = LOCK_A
        b.store[RECEIPT_PATH] = json.dumps(payload).encode()
        return b

    # 1) OOF=modal + full_fit_producer="colab" blocked on empty table, grade D, and missing lock
    _patch_lifecycle(monkeypatch, selected=list(roster))
    blocked_empty = _run_guard(_modal_bucket(), oof_producer="modal", full_fit_producer="colab",
                               equivalence_table_path=empty_table_path)
    assert blocked_empty["status"] == "failed"
    assert blocked_empty["reason"] == "r33_cross_env_full_fit_blocked"
    assert blocked_empty["cross_env_guard"]["detail"] == "lock_sha256_not_in_table"

    blocked_d = _run_guard(_modal_bucket(), oof_producer="modal", full_fit_producer="colab",
                           equivalence_table_path=grade_d_table_path)
    assert blocked_d["status"] == "failed"
    assert blocked_d["reason"] == "r33_cross_env_full_fit_blocked"
    assert blocked_d["cross_env_guard"]["blocked_models"] == {"LightGBM": "grade_D"}

    blocked_no_lock = _run_guard(_modal_bucket(with_lock=False), oof_producer="modal", full_fit_producer="colab",
                                 equivalence_table_path=allowed_table_path)
    assert blocked_no_lock["status"] == "failed"
    assert blocked_no_lock["reason"] == "r33_cross_env_full_fit_blocked"
    assert blocked_no_lock["cross_env_guard"]["detail"] == "lock_sha256_missing"

    # 2) OOF=modal + full_fit_producer="colab" allowed with E/N and unconditionally passes full_fit_producer="colab"
    bucket = _modal_bucket()
    registry = _subset_registry(bucket, roster)
    seen = {}

    async def dispatch_with_producer(*, full_fit_producer="modal", **kwargs):
        seen["full_fit_producer"] = full_fit_producer
        seen["kwargs"] = kwargs
        return {"status": "completed", "retry_required": False, "release_registry": registry}

    monkeypatch.setattr(wf, "dispatch_oof_full_fit_training", dispatch_with_producer)
    result = _run_guard(bucket, oof_producer="modal", full_fit_producer="Colab", equivalence_table_path=allowed_table_path)
    assert result["status"] == "materialized"
    assert seen["full_fit_producer"] == "colab"
    assert result["cross_env_guard"]["full_fit_producer"] == "colab"

    # 3) If downstream dispatch stub does NOT accept full_fit_producer, fail closed with TypeError (no inspect.signature bypass)
    strict_bucket = _modal_bucket()
    strict_registry = _subset_registry(strict_bucket, roster)

    async def strict_pre_c4_dispatch(
        *, manifest, knowledge_cutoff_date, bucket, lifecycle_cadence, allow_new_dispatch,
        signal_date_max, candidate_only, pit_certification, release_models, selection_stamp,
    ):
        return {"status": "completed", "retry_required": False, "release_registry": strict_registry}

    monkeypatch.setattr(wf, "dispatch_oof_full_fit_training", strict_pre_c4_dispatch)
    with pytest.raises(TypeError, match="full_fit_producer"):
        _run_guard(strict_bucket, oof_producer="modal", full_fit_producer="colab", equivalence_table_path=allowed_table_path)

    # 4) Legacy modal cohort keeps pre-C4 kwargs untouched so strict_pre_c4_dispatch succeeds
    modal_bucket = Bucket()
    modal_registry = _registry_with_metadata(modal_bucket)
    _patch_lifecycle(monkeypatch)

    async def strict_modal_dispatch(
        *, manifest, knowledge_cutoff_date, bucket, lifecycle_cadence, allow_new_dispatch,
        signal_date_max, candidate_only, pit_certification, release_models, selection_stamp,
        deployment_epochs=None,
    ):
        return {"status": "completed", "retry_required": False, "release_registry": modal_registry}

    monkeypatch.setattr(wf, "dispatch_oof_full_fit_training", strict_modal_dispatch)
    modal_result = _run_guard(modal_bucket, full_fit_producer="Modal")
    assert modal_result["status"] == "materialized"


def test_execution_receipt_shared_contract_constants_and_paths(tmp_path):
    assert life.OOF_EXECUTION_RECEIPT_FILENAME == "execution_receipt.json"
    assert life.EXECUTION_RECEIPT_REQUIRED_FIELDS == ("producer_runtime", "lock_sha256")
    assert life.oof_execution_receipt_path("c-r33") == "walk_forward/oof_cohorts/c-r33/execution_receipt.json"
    assert life.oof_execution_receipt_path("c-r33") == RECEIPT_PATH
    assert (
        life.full_fit_execution_receipt_path("c-r33", "2026-10-30", "run-42")
        == "walk_forward/oof_cohorts/c-r33/full_fit/2026-10-30.run-42.execution_receipt.json"
    )
    with pytest.raises(ValueError):
        life.oof_execution_receipt_path("")
    with pytest.raises(ValueError):
        life.full_fit_execution_receipt_path("c-r33", "", "run-42")

    # A receipt carrying exactly EXECUTION_RECEIPT_REQUIRED_FIELDS satisfies the guard.
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E", "ExtraTrees_MKT9": "N"}})
    minimal_receipt = dict(zip(life.EXECUTION_RECEIPT_REQUIRED_FIELDS, ("colab", LOCK_A)))
    guard = life.evaluate_cross_env_full_fit_guard(
        roster=("LightGBM", "ExtraTrees_MKT9"),
        execution_receipt=minimal_receipt,
        equivalence_table_path=table_path,
    )
    assert guard["triggered"] is True and guard["allowed"] is True
    assert guard["grades"] == {"LightGBM": "E", "ExtraTrees_MKT9": "N"}


@pytest.mark.parametrize("dispatch_payload", [
    None,
    {"status": "terminal_completed", "function_call_id": "fc-123"},
    {"status": "terminal_completed", "producer": "modal"},
])
def test_legacy_modal_cohort_is_completely_unchanged(monkeypatch, dispatch_payload):
    bucket = Bucket()
    if dispatch_payload is not None:
        bucket.store[DISPATCH_PATH] = json.dumps(dispatch_payload).encode()
    registry = _registry_with_metadata(bucket)
    calls, _ = _patch_lifecycle(monkeypatch,
                                full_fit={"status": "completed", "retry_required": False, "release_registry": registry})
    # Even with the default empty r33_colab_equivalence_v1.json, legacy Modal cohorts pass untouched.
    result = _run_guard(bucket)
    assert result["status"] == "materialized"
    assert "cross_env_guard" not in result
    assert len(calls["dispatch"]) == 1
    assert calls["dispatch"][0]["release_models"] == tuple(R33_MODELS)
    assert BUNDLE_PATH in bucket.store


def test_colab_dispatch_without_execution_receipt_fails_closed(monkeypatch, tmp_path):
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E"}})
    bucket = Bucket()
    bucket.store[DISPATCH_PATH] = json.dumps({"status": "terminal_completed", "producer": "colab"}).encode()
    calls, _ = _patch_lifecycle(monkeypatch, selected=["LightGBM"],
                                full_fit={"status": "completed", "retry_required": False})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["cross_env_guard"]["detail"] == "execution_receipt_missing"
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize("bad_receipt,expected_detail", [
    (b"not json", "execution_receipt_invalid_json"),
    (b"[]", "execution_receipt_not_an_object"),
    (json.dumps({}).encode(), "execution_receipt_producer_missing"),
    (json.dumps({"producer": "modal", "producer_runtime": "colab"}).encode(), "execution_receipt_producer_conflict"),
    (json.dumps({"producer": 123}).encode(), "execution_receipt_producer_invalid"),
])
def test_malformed_execution_receipt_fails_closed(monkeypatch, tmp_path, bad_receipt, expected_detail):
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E"}})
    bucket = Bucket()
    bucket.store[RECEIPT_PATH] = bad_receipt
    calls, _ = _patch_lifecycle(monkeypatch, selected=["LightGBM"],
                                full_fit={"status": "completed", "retry_required": False})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["cross_env_guard"]["detail"] == expected_detail
    assert calls["dispatch"] == []
    assert BUNDLE_PATH not in bucket.store


@pytest.mark.parametrize("bad_table,expected_prefix", [
    ("not json", "equivalence_table_invalid_json"),
    (["not", "a", "dict"], "equivalence_table_not_an_object"),
    ({LOCK_A: "not-a-dict"}, "equivalence_table_entry_invalid:"),
    ({LOCK_A: {"LightGBM": "A"}}, "equivalence_table_grade_invalid:"),
    ({LOCK_A: {"LightGBM": "e"}}, "equivalence_table_grade_invalid:"),
    ({LOCK_A: {"LightGBM": {"grade": "E"}}}, "equivalence_table_grade_invalid:"),
    ({LOCK_A: {"LightGBM": "E", "evidence": ""}}, "equivalence_table_evidence_invalid:"),
    ({LOCK_A: {"LightGBM": "E", "evidence": 42}}, "equivalence_table_evidence_invalid:"),
])
def test_malformed_equivalence_table_fails_closed(tmp_path, bad_table, expected_prefix):
    table_path = _write_table(tmp_path, bad_table)
    guard = life.evaluate_cross_env_full_fit_guard(
        roster=("LightGBM",),
        execution_receipt={"producer": "colab", "lock_sha256": LOCK_A},
        equivalence_table_path=table_path,
    )
    assert guard["triggered"] is True and guard["allowed"] is False
    assert guard["reason"] == "r33_cross_env_full_fit_blocked"
    assert guard["detail"].startswith(expected_prefix)


def test_missing_equivalence_table_file_and_reserved_evidence_key_fail_closed(tmp_path):
    missing_path = tmp_path / "does_not_exist.json"
    guard_missing = life.evaluate_cross_env_full_fit_guard(
        roster=("LightGBM",),
        execution_receipt={"producer": "colab", "lock_sha256": LOCK_A},
        equivalence_table_path=missing_path,
    )
    assert guard_missing["allowed"] is False
    assert guard_missing["detail"] == "equivalence_table_unreadable"

    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": "E", "LightGBM": "E"}})
    guard_reserved = life.evaluate_cross_env_full_fit_guard(
        roster=("evidence",),
        execution_receipt={"producer": "colab", "lock_sha256": LOCK_A},
        equivalence_table_path=table_path,
    )
    assert guard_reserved["allowed"] is False
    assert guard_reserved["blocked_models"] == {"evidence": "invalid_model_name"}


def test_conflicting_dispatch_and_receipt_producers_fail_closed(monkeypatch, tmp_path):
    table_path = _write_table(tmp_path, {LOCK_A: {"evidence": EVIDENCE, "LightGBM": "E"}})
    bucket = Bucket()
    bucket.store[DISPATCH_PATH] = json.dumps({"status": "terminal_completed", "producer": "colab"}).encode()
    bucket.store[RECEIPT_PATH] = json.dumps({"producer": "modal", "lock_sha256": LOCK_A}).encode()
    calls, _ = _patch_lifecycle(monkeypatch, selected=["LightGBM"],
                                full_fit={"status": "completed", "retry_required": False})
    result = _run_guard(bucket, equivalence_table_path=table_path)
    assert result["status"] == "failed" and result["reason"] == "r33_cross_env_full_fit_blocked"
    assert result["cross_env_guard"]["detail"] == "oof_producer_conflict"
    assert calls["dispatch"] == []


def test_c6_files_are_not_in_identity_release_lists_and_readiness_passes():
    services_dir = Path(life.__file__).resolve().parent
    strategy_nav = json.loads((services_dir / "strategy_nav_source_release.json").read_text(encoding="utf-8"))
    for section in ("allocator_source_identity", "l3_inference_source_identity"):
        members = strategy_nav["approved_sources"][section]
        assert "r33_monthly_lifecycle.py" not in members
        assert "r33_colab_equivalence_v1.json" not in members

    from services import native_paper_sandbox, r33_readiness
    native_src = inspect.getsource(native_paper_sandbox.native_execution_identity)
    assert "r33_monthly_lifecycle.py" not in native_src
    assert "r33_colab_equivalence_v1.json" not in native_src

    assert r33_readiness.check_tabpack_closure_skipped()["status"] == "pass"


def test_shadow_a_evidence_bundle_matches_equivalence_table() -> None:
    """Card #702: verify Shadow-A evidence bundle exists and matches r33_colab_equivalence_v1.json."""
    repo_root = Path(__file__).resolve().parents[2]
    eq_path = repo_root / "ml-controller/services/r33_colab_equivalence_v1.json"
    eq_table = json.loads(eq_path.read_text(encoding="utf-8"))
    lock_sha = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
    entry = eq_table[lock_sha]

    report_rel = "audits/r33-colab-shadow-a-20261219/REPORT.md"
    s3a2_rel = "audits/r33-colab-shadow-a-20261219/s3a2_w3_results.json"
    s3b_rel = "audits/r33-colab-shadow-a-20261219/s3b_oof7_results.json"
    s3c_rel = "audits/r33-colab-shadow-a-20261219/s3c_fullfit_results.json"

    assert entry["evidence"] == report_rel
    for rel in (report_rel, s3a2_rel, s3b_rel, s3c_rel):
        assert (repo_root / rel).is_file(), f"missing Shadow-A evidence file: {rel}"

    s3a2 = json.loads((repo_root / s3a2_rel).read_text(encoding="utf-8"))
    s3b = json.loads((repo_root / s3b_rel).read_text(encoding="utf-8"))
    s3c = json.loads((repo_root / s3c_rel).read_text(encoding="utf-8"))

    assert s3a2["ga0_ok"] is True
    assert s3a2["lock_sha256"] == lock_sha
    assert s3b["ga0_ok"] is True

    worst_grades = s3b["ga1_worst_grade_per_model"]
    # Card #1050: GNN switched to 3-seed ensemble, invalidating its legacy single-seed L4 grade ("D").
    expected_eq_models = {k: v for k, v in worst_grades.items() if k != "GNN"}
    eq_models = {k: v for k, v in entry.items() if k != "evidence"}
    assert "GNN" not in eq_models
    assert eq_models == expected_eq_models

    assert s3c["env_probe_ga0_ok"] is True
    assert s3c["gc1_forward_pass"] is True
    assert s3c["gc1_metadata_pass"] is True
    assert s3c["grade_counts"] == {"D": 0, "E": 9, "MISSING": 0, "N": 0}
    assert s3c["contract_checks"]["release_artifact_receipts_valid"] is True
    assert s3c["contract_checks"]["pit_binding_ok"] is True
    assert s3c["contract_checks"]["artifacts_missing_pit_binding"] == []
