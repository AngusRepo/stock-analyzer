"""CR PR #972 repro: production wiring of the A100 gate."""
import json
from pathlib import Path
import pytest
from test_card996_a100_lifecycle_gate import (  # noqa: F401
    RECEIPT_PATH, FULL_FIT_RECEIPT_PATH, LOCK_A, EVIDENCE, _write_table, _run_lifecycle, _subset_registry, Bucket,
    _patch_lifecycle, life)
from routers import walk_forward as wf

SEL = ["LightGBM", "TabM"]
DISPATCH = "walk_forward/oof_cohorts/c-r33/dispatch.json"


def _setup(tmp_path, monkeypatch, grades, receipt):
    table = _write_table(tmp_path, {f"{LOCK_A}|A100": {**grades, "evidence": EVIDENCE}, LOCK_A: {"LightGBM": "E", "TabM": "E", "evidence": EVIDENCE}})
    b = Bucket()
    b.store[RECEIPT_PATH] = json.dumps(receipt).encode()
    reg = _subset_registry(b, SEL); reg["training_run_id"] = "run-1"
    calls, _ = _patch_lifecycle(monkeypatch, selected=SEL, full_fit={"status": "completed", "retry_required": False,
        "run_id": "run-1", "knowledge_cutoff_date": "2026-10-30", "release_registry": reg})
    return b, calls, table


A100 = {"producer_runtime": "colab-a100", "gpu_type": "A100", "lock_sha256": LOCK_A}


def test_all_a100_with_grade_r_passes_using_what_the_router_really_writes(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "R"}, A100)
    b.store[FULL_FIT_RECEIPT_PATH] = json.dumps(A100).encode()
    extra = {}
    if "full_fit_gpu_type" in wf.OofLifecycleRequest.model_fields:
        extra["full_fit_gpu_type"] = "A100"
    b.store[DISPATCH] = json.dumps(wf._oof_dispatch_doc("terminal_completed", cohort_id="c-r33", cadence="monthly",
        oof_producer="colab", full_fit_producer="colab", producer="colab", **extra)).encode()
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="colab", equivalence_table_path=table)
    assert res["status"] == "materialized"


def test_en_only_a100_oof_with_modal_full_fit_is_not_blocked_after_training(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "N"}, A100)
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="modal", equivalence_table_path=table)
    assert res["status"] == "materialized"


def test_a100_runtime_without_gpu_type_never_reads_l4_row(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E", "TabM": "D"},
                             {"producer_runtime": "colab-a100", "lock_sha256": LOCK_A})
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="modal", equivalence_table_path=table)
    assert res["status"] == "failed" and calls["dispatch"] == []


def test_l4_oof_with_colab_full_fit_that_really_ran_on_a100_is_blocked(tmp_path, monkeypatch):
    b, calls, table = _setup(tmp_path, monkeypatch, {"LightGBM": "E"},
                             {"producer_runtime": "colab-l4", "gpu_type": "L4", "lock_sha256": LOCK_A})
    b.store[FULL_FIT_RECEIPT_PATH] = json.dumps(A100).encode()
    res = _run_lifecycle(b, oof_producer="colab", full_fit_producer="colab", equivalence_table_path=table)
    assert res["status"] == "failed"
