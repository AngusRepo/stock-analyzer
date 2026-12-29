"""Card #704 CR r1: spend cap uses the worst case, spend survives a failed run, and the gate proves L4 serving."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.rehearsal import check_gc2_d7
from scripts.r33_colab.rehearsal.modal_container_worker import _load_serving_in_modal_container
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    CARD_BUDGET_CAPS_USD,
    SPEND_LEDGER_FILENAME,
    V3_REQUIRED_ALIASES,
    BudgetCapExceededError,
    run_ephemeral_modal_load,
    worst_case_call_cost_usd,
)
from scripts.r33_colab.rehearsal.tests.conftest import REPO_ROOT
from scripts.r33_colab.rehearsal.tests.test_card704_rehearsal_parity_fixes import (
    _build_mixed_row_counts_gc2_dir,
    _build_two_tree_manifest_with_different_counts,
    _FakeModalModule,
    _split_receipts_into_shards,
)

CPU_WORST = 0.024167  # 300 s x US$0.29/h


def _load(in_dir: Path, out_dir: Path, modal: Any, **kwargs: Any) -> dict[str, Any]:
    kwargs.setdefault("candidates", ("ExtraTrees",))
    return run_ephemeral_modal_load(
        input_dir=in_dir, output_dir=out_dir, card_id="704", repo_root=REPO_ROOT, modal_module=modal, **kwargs
    )


def _remote_calls(modal: _FakeModalModule) -> int:
    return sum(len(app.remote_calls) for app in modal.apps)


def test_card_caps_and_worst_case_call_cost() -> None:
    assert dict(CARD_BUDGET_CAPS_USD) == {"704": 1.00, "726": 3.30}
    assert worst_case_call_cost_usd(requires_gpu=False) == pytest.approx(CPU_WORST)
    assert worst_case_call_cost_usd(requires_gpu=True, gpu_type="L4") == pytest.approx(0.093333)
    assert worst_case_call_cost_usd(requires_gpu=True, gpu_type="A100") == pytest.approx(0.291667)


def test_low_estimate_cannot_bypass_cap_before_first_call(tmp_path: Path) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in", est_cost=0.0)
    modal = _FakeModalModule(volume_root=tmp_path / "vol")
    with pytest.raises(BudgetCapExceededError, match="worst_case_call_exceeds_hard_cap"):
        _load(in_dir, tmp_path / "out", modal, prior_spent_usd=0.98)
    assert modal.apps == []


def test_each_call_is_admitted_on_worst_case_not_estimate(tmp_path: Path) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in", est_cost=0.0)
    modal = _FakeModalModule(volume_root=tmp_path / "vol", extra_billed_cost_usd=0.04)
    with pytest.raises(BudgetCapExceededError, match="pre_call_budget_cap_exceeded:.*alias=ExtraTrees_MKT16"):
        _load(in_dir, tmp_path / "out", modal, prior_spent_usd=0.95, candidates=("ExtraTrees", "ExtraTrees_MKT16"))
    assert _remote_calls(modal) == 1
    ledger = json.loads((tmp_path / "out" / SPEND_LEDGER_FILENAME).read_text(encoding="utf-8"))
    assert ledger["next_prior_spent_usd"] == pytest.approx(0.99)


def test_failed_call_leaves_upper_bound_spend_for_next_run(tmp_path: Path) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in")
    modal = _FakeModalModule(
        volume_root=tmp_path / "vol", execute_real_fn=False, override_return={"loaded_ok": False}
    )
    with pytest.raises(RuntimeError, match="modal_remote_load_not_ok"):
        _load(in_dir, tmp_path / "out", modal, prior_spent_usd=0.10)
    ledger = json.loads((tmp_path / "out" / SPEND_LEDGER_FILENAME).read_text(encoding="utf-8"))
    assert ledger["in_flight_alias"] == "ExtraTrees"
    assert ledger["next_prior_spent_usd"] == pytest.approx(0.10 + CPU_WORST)


def test_successful_run_ledger_matches_receipt_and_output_dir_is_single_use(tmp_path: Path) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in")
    modal = _FakeModalModule(volume_root=tmp_path / "vol")
    rec = _load(in_dir, tmp_path / "out", modal, prior_spent_usd=0.10)
    for fn_kwargs in modal.apps[0].registered_fn_kwargs.values():
        assert (fn_kwargs["timeout"], fn_kwargs["memory"]) == (300, 8192)
    ledger = json.loads((tmp_path / "out" / SPEND_LEDGER_FILENAME).read_text(encoding="utf-8"))
    assert ledger["in_flight_alias"] is None
    assert ledger["next_prior_spent_usd"] == pytest.approx(rec["cumulative_cost_usd"])

    again = _FakeModalModule(volume_root=tmp_path / "vol2")
    with pytest.raises(ValueError, match="output_dir_already_used"):
        _load(in_dir, tmp_path / "out", again, candidates=("ExtraTrees_MKT16",))
    assert again.apps == []


@pytest.mark.parametrize("bad_sha", [None, "", "abc123", "g" * 40])
def test_live_sha_is_required_before_any_spend(tmp_path: Path, bad_sha: str | None) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in")
    path = in_dir / "load_manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest.pop("live_sha")
    path.write_text(json.dumps(manifest), encoding="utf-8")
    modal = _FakeModalModule(volume_root=tmp_path / "vol")
    with pytest.raises(ValueError, match="live_sha_missing_or_invalid"):
        _load(in_dir, tmp_path / "out", modal, live_sha=bad_sha)
    assert modal.apps == []


@pytest.mark.parametrize(
    ("gpu_type", "tier"), [("A100", "gpu_a100"), ("A10", "gpu_a10"), (None, "cpu_2"), ("L4", "cpu_2"), (None, "gpu_l4")]
)
def test_gate_rejects_gpu_models_not_loaded_on_l4(tmp_path: Path, gpu_type: str | None, tier: str) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    path = gc2_dir / "modal_load_receipts.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc["receipts"]["TabM"].update(gpu_type=gpu_type, compute_tier=tier)
    path.write_text(json.dumps(doc), encoding="utf-8")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
    assert rep["overall_passed"] is False
    errs = rep["gates"][0]["details"]["invariant_failures"]
    assert any(e.startswith("modal_gpu_not_serving_type:") for e in errs["TabM"])
    # CPU-served tree models are not affected.
    assert not any("modal_gpu_not_serving_type" in e for e in errs.get("LightGBM", []))


def test_gate_requires_receipt_live_sha_and_rejects_a_different_claimed_sha(tmp_path: Path) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2", live_sha="b" * 40)
    assert rep["overall_passed"] is False
    assert "modal_receipts_live_sha_not_claimed" in rep["gates"][0]["reason"]

    path = gc2_dir / "modal_load_receipts.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc["live_sha"] = None
    path.write_text(json.dumps(doc), encoding="utf-8")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")
    assert rep["overall_passed"] is False
    assert "modal_receipts_live_sha_missing" in rep["gates"][0]["reason"]


def test_gate_names_models_that_were_loaded_but_not_compared(tmp_path: Path) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    path = gc2_dir / "modal_load_receipts.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc["receipts"]["LightGBM_MKT0"] = {**doc["receipts"]["LightGBM"], "alias": "LightGBM_MKT0", "cost_usd": 0.0}
    path.write_text(json.dumps(doc), encoding="utf-8")
    gate = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2")["gates"][0]
    assert gate["metrics"]["loaded_not_compared_count"] == 1
    assert gate["details"]["loaded_not_compared"] == ["LightGBM_MKT0"]


@pytest.mark.parametrize(
    ("field", "value", "reason"),
    [
        ("cohort_id", "c-other", "modal_receipts_cohort_id_mismatch"),
        ("gpu_type", "A100", "modal_receipts_gpu_type_mismatch"),
        ("budget_card", "726", "modal_receipts_budget_card_mismatch"),
    ],
)
def test_merge_rejects_shards_from_different_runs(tmp_path: Path, field: str, value: str, reason: str) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    shards = _split_receipts_into_shards(gc2_dir, (V3_REQUIRED_ALIASES[:10], V3_REQUIRED_ALIASES[10:]))
    doc = json.loads(shards[1].read_text(encoding="utf-8"))
    doc[field] = value
    shards[1].write_text(json.dumps(doc), encoding="utf-8")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2", modal_receipts_paths=shards)
    assert rep["overall_passed"] is False
    assert reason in rep["gates"][0]["reason"]


@pytest.mark.parametrize("bad_prior", [-0.1, float("nan"), float("inf"), True])
def test_gate_rejects_invalid_prior_spent(tmp_path: Path, bad_prior: Any) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2", prior_spent_usd=bad_prior)
    assert rep["overall_passed"] is False
    assert "invalid_prior_spent_usd" in rep["gates"][0]["reason"]


def test_gate_rejects_a_missing_shard(tmp_path: Path) -> None:
    gc2_dir, _ = _build_mixed_row_counts_gc2_dir(tmp_path / "gc2")
    shards = _split_receipts_into_shards(gc2_dir, (V3_REQUIRED_ALIASES[:18], V3_REQUIRED_ALIASES[18:]))
    rep = check_gc2_d7.check_gc2_d7(gc2_dir, gate="G-C2", modal_receipts_paths=shards[:1])
    assert rep["overall_passed"] is False
    errs = rep["gates"][0]["details"]["invariant_failures"]
    assert errs[V3_REQUIRED_ALIASES[18]] == ["missing_modal_load_receipt"]


@pytest.mark.parametrize("bad_prior", [float("nan"), float("inf")])
def test_loader_rejects_non_finite_prior_spent(tmp_path: Path, bad_prior: float) -> None:
    in_dir, *_ = _build_two_tree_manifest_with_different_counts(tmp_path / "in")
    modal = _FakeModalModule(volume_root=tmp_path / "vol")
    with pytest.raises(BudgetCapExceededError, match="invalid_prior_spent_usd"):
        _load(in_dir, tmp_path / "out", modal, prior_spent_usd=bad_prior)
    assert modal.apps == []


def test_volume_artifact_without_sha256_is_rejected(tmp_path: Path) -> None:
    artifact = tmp_path / "ExtraTrees.npz"
    artifact.write_bytes(b"x")
    with pytest.raises(ValueError, match="artifact_volume_sha256_missing"):
        _load_serving_in_modal_container({"alias": "ExtraTrees", "artifact_volume_path": str(artifact)})
