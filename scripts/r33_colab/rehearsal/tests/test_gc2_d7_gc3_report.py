"""Pass, fail, and mutation fixture tests for Modal ephemeral loader, G-C2, D7, G-C3, and report.py (board#888)."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.rehearsal import (
    check_gc2_d7,
    check_gc3,
    modal_ephemeral_loader,
    report,
)
from scripts.r33_colab.rehearsal.common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_c4_fakes,
    write_gate_report,
)
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import (
    BUDGET_CAP_704_USD,
    BUDGET_CAP_726_USD,
    BudgetCapExceededError,
    UnknownModelTypeError,
    V3_DEFAULT_18_ALIASES,
    run_ephemeral_modal_load,
)
from scripts.r33_colab.rehearsal.tests.conftest import (
    REPO_ROOT,
    build_gc2_d7_fixture,
    make_forward_json_payload,
)

# 12/27's 7 new candidates parameterized via --candidates / --candidates-file.
DEC27_SEVEN_NEW_CANDIDATES: tuple[str, ...] = (
    "ModernNCA",
    "MASTER",
    "MASTER_RESID3",
    "LightGBM_NOTECH",
    "LightGBM_CHIPFUND",
    "LightGBM_H20",
    "ExtraTrees_MKT16O",
)


# ---------------------------------------------------------------------------
# Fake Modal harness for offline testing (deploy() poison-pilled!)
# ---------------------------------------------------------------------------


class _FakeModalImage:
    def __init__(self, image_id: str) -> None:
        self.image_id = image_id
        self.envs: dict[str, str] = {}
        self.dirs: list[tuple[str, str]] = []

    def env(self, mapping: dict[str, str]) -> "_FakeModalImage":
        self.envs.update(mapping)
        return self

    def add_local_dir(self, local_path: str, *, remote_path: str) -> "_FakeModalImage":
        self.dirs.append((local_path, remote_path))
        return self


class _FakeModalApp:
    def __init__(self, name: str, *, per_call_cost_usd: float = 0.03) -> None:
        self.name = name
        self.per_call_cost_usd = per_call_cost_usd
        self.run_entered = 0
        self.remote_calls: list[dict[str, Any]] = []

    def deploy(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("modal App.deploy() MUST NEVER be called by ephemeral loader")

    @contextmanager
    def run(self):
        self.run_entered += 1
        yield

    def function(self, **kwargs: Any):
        app = self

        def _decorator(fn):
            class _RemoteHandle:
                def remote(self_inner, payload: dict[str, Any]) -> dict[str, Any]:
                    app.remote_calls.append({"fn_kwargs": kwargs, "payload": payload})
                    return {
                        "alias": payload["alias"],
                        "loaded_ok": True,
                        "elapsed_s": 1.25,
                        "cost_usd": app.per_call_cost_usd,
                        "weights_only_loaded": True,
                        "forward_output": make_forward_json_payload(seed=7),
                        "invariants": {"loaded_in_fake_modal": True},
                    }

            return _RemoteHandle()

        return _decorator


class _FakeModalModule:
    def __init__(self, *, per_call_cost_usd: float = 0.03) -> None:
        self.per_call_cost_usd = per_call_cost_usd
        self.apps: list[_FakeModalApp] = []

    class Image:
        @staticmethod
        def from_id(image_id: str) -> _FakeModalImage:
            return _FakeModalImage(image_id)

    def App(self, name: str) -> _FakeModalApp:
        app = _FakeModalApp(name, per_call_cost_usd=self.per_call_cost_usd)
        self.apps.append(app)
        return app


def _write_load_manifest(root: Path, aliases: tuple[str, ...], *, est_cost: float = 0.03) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    manifest = {
        "artifacts": {
            alias: {
                "artifact_path": f"models/candidates/v1/{alias}.bin",
                "metadata_path": f"models/candidates/v1/{alias}.meta.json",
                "estimated_cost_usd": est_cost,
            }
            for alias in aliases
        },
        "serving_fixture": {"keys": ["2330", "2317"], "as_of": "2026-12-04"},
    }
    (root / "load_manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    return root


# ---------------------------------------------------------------------------
# Modal ephemeral loader tests (fake Modal ONLY, hard budget caps in code)
# ---------------------------------------------------------------------------


def test_modal_ephemeral_loader_runs_with_fake_modal_never_deploys(tmp_path: Path) -> None:
    in_dir = _write_load_manifest(tmp_path / "loader_in", DEC27_SEVEN_NEW_CANDIDATES, est_cost=0.04)
    out_dir = tmp_path / "loader_out"
    fake_modal = _FakeModalModule(per_call_cost_usd=0.04)

    receipt = run_ephemeral_modal_load(
        input_dir=in_dir,
        output_dir=out_dir,
        card_id="704",
        candidates=DEC27_SEVEN_NEW_CANDIDATES,
        repo_root=REPO_ROOT,
        modal_module=fake_modal,
    )
    assert receipt["ephemeral_only"] is True
    assert receipt["deployed"] is False
    assert receipt["budget_cap_usd"] == BUDGET_CAP_704_USD == 1.00
    assert receipt["total_cost_usd"] == pytest.approx(0.28)
    assert len(fake_modal.apps) == 1
    assert fake_modal.apps[0].run_entered == 1
    assert len(fake_modal.apps[0].remote_calls) == 7
    assert (out_dir / "modal_load_receipts.json").is_file()
    assert (out_dir / "modal_forward" / "ModernNCA.json").is_file()


def test_modal_ephemeral_loader_hard_budget_caps_704_and_726_and_unknown_type(tmp_path: Path) -> None:
    in_dir = _write_load_manifest(tmp_path / "cap_in", ("LightGBM", "ModernNCA"), est_cost=0.60)
    fake_modal = _FakeModalModule(per_call_cost_usd=0.60)

    # 1. Attempting to override cap above #704 US$1.00 or #726 US$2.00 MUST fail closed!
    with pytest.raises(BudgetCapExceededError, match="budget_override_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_over704",
            card_id="704",
            max_budget_usd=1.01,
            candidates=("LightGBM",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    with pytest.raises(BudgetCapExceededError, match="budget_override_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_over726",
            card_id="726",
            max_budget_usd=2.01,
            candidates=("LightGBM",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert BUDGET_CAP_704_USD == 1.00 and BUDGET_CAP_726_USD == 2.00

    # 2. Cumulative estimated cost $1.20 > $1.00 cap on #704 -> blocked BEFORE creating Modal app!
    with pytest.raises(BudgetCapExceededError, match="estimated_cost_exceeds_hard_cap"):
        run_ephemeral_modal_load(
            input_dir=in_dir,
            output_dir=tmp_path / "out_cum704",
            card_id="704",
            candidates=("LightGBM", "ModernNCA"),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )
    assert fake_modal.apps == []

    # 3. Runtime post-call spend exceeds cap -> stops immediately!
    in_dir_low_est = _write_load_manifest(tmp_path / "low_est", ("LightGBM", "ModernNCA"), est_cost=0.20)
    expensive_modal = _FakeModalModule(per_call_cost_usd=0.75)
    with pytest.raises(BudgetCapExceededError, match="post_call_budget_cap_exceeded"):
        run_ephemeral_modal_load(
            input_dir=in_dir_low_est,
            output_dir=tmp_path / "out_post",
            card_id="704",
            candidates=("LightGBM", "ModernNCA"),
            repo_root=REPO_ROOT,
            modal_module=expensive_modal,
        )

    # 4. Unknown model type -> UnknownModelTypeError BEFORE touching Modal!
    with pytest.raises(UnknownModelTypeError):
        run_ephemeral_modal_load(
            input_dir=in_dir_low_est,
            output_dir=tmp_path / "out_unk",
            card_id="726",
            candidates=("UnrecognizedModel999",),
            repo_root=REPO_ROOT,
            modal_module=fake_modal,
        )


# ---------------------------------------------------------------------------
# G-C2 & D7: All V3 #1-#18 types + 12/27 7 new candidates + mutations
# ---------------------------------------------------------------------------


def test_gc2_pass_all_18_v3_types_and_d7_pass_7_new_candidates(tmp_path: Path) -> None:
    assert len(V3_DEFAULT_18_ALIASES) == 18
    gc2_dir = build_gc2_d7_fixture(tmp_path / "gc2_18", aliases=V3_DEFAULT_18_ALIASES, card_id="704", per_model_cost=0.04)
    out_gc2 = tmp_path / "gc2_out.json"
    rc = check_gc2_d7.main(["--input-dir", str(gc2_dir), "--gate", "G-C2", "--output", str(out_gc2)])
    assert rc == 0
    rep = json.loads(out_gc2.read_text(encoding="utf-8"))
    gate = rep["gates"][0]
    assert gate["gate"] == "G-C2"
    assert gate["passed"] is True
    assert gate["metrics"]["expected_model_type_count"] == 18
    assert gate["metrics"]["grade_E_count"] == 18
    assert gate["metrics"]["grade_D_count"] == 0
    assert gate["metrics"]["validate_release_artifact_receipts_ok"] is True
    assert gate["metrics"]["artifacts_missing_pit_binding_empty"] is True
    assert gate["metrics"]["total_cost_usd"] <= 1.00

    # D7 with 12/27's 7 new candidates via --candidates-file under $2.00 cap.
    d7_dir = build_gc2_d7_fixture(tmp_path / "d7_7", aliases=DEC27_SEVEN_NEW_CANDIDATES, card_id="726", per_model_cost=0.20)
    cands_file = tmp_path / "dec27_7.json"
    cands_file.write_text(json.dumps(list(DEC27_SEVEN_NEW_CANDIDATES)), encoding="utf-8")
    out_d7 = tmp_path / "d7_out.json"
    rc_d7 = check_gc2_d7.main([
        "--input-dir", str(d7_dir),
        "--gate", "D7",
        "--candidates-file", str(cands_file),
        "--output", str(out_d7),
    ])
    assert rc_d7 == 0
    rep_d7 = json.loads(out_d7.read_text(encoding="utf-8"))
    assert rep_d7["gates"][0]["gate"] == "D7"
    assert rep_d7["gates"][0]["passed"] is True
    assert rep_d7["gates"][0]["metrics"]["budget_cap_usd"] == 2.00
    assert rep_d7["gates"][0]["metrics"]["compared_count"] == 7


def test_gc2_d7_mutations_drift_unknown_type_modernnca_bank_and_pit_binding_fail(tmp_path: Path) -> None:
    # Mutation 1: D-grade drift on MASTER -> FAIL + aq_required=True (Wei D6)!
    d_drift = build_gc2_d7_fixture(tmp_path / "mut_drift", aliases=DEC27_SEVEN_NEW_CANDIDATES, card_id="726")
    modal_master = d_drift / "modal_forward" / "MASTER.json"
    doc = json.loads(modal_master.read_text(encoding="utf-8"))
    doc["raw_scores"] = list(reversed(doc["raw_scores"]))
    modal_master.write_text(json.dumps(doc), encoding="utf-8")
    rep_drift = check_gc2_d7.check_gc2_d7(d_drift, gate="D7", candidates=DEC27_SEVEN_NEW_CANDIDATES)
    assert rep_drift["overall_passed"] is False
    assert rep_drift["gates"][0]["metrics"]["grade_D_count"] == 1
    assert rep_drift["gates"][0]["metrics"]["aq_required"] is True

    # Mutation 2: ModernNCA bank_rows != 8192 -> FAIL!
    d_nca = build_gc2_d7_fixture(tmp_path / "mut_nca", aliases=DEC27_SEVEN_NEW_CANDIDATES, card_id="704")
    rec_path = d_nca / "modal_load_receipts.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["receipts"]["ModernNCA"]["invariants"]["bank_rows"] = 4096
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    rep_nca = check_gc2_d7.check_gc2_d7(d_nca, gate="G-C2", candidates=DEC27_SEVEN_NEW_CANDIDATES)
    assert rep_nca["overall_passed"] is False
    assert "modernnca_bank_rows_invalid" in str(rep_nca["gates"][0]["details"]["invariant_failures"])

    # Mutation 3: Unrecognized model type -> FAIL!
    rep_unk = check_gc2_d7.check_gc2_d7(d_nca, gate="G-C2", candidates=("LightGBM", "MysteryModelV99"))
    assert rep_unk["overall_passed"] is False
    assert "unknown_model_types" in rep_unk["gates"][0]["reason"]

    # Mutation 4: Budget cap exceeded ($1.05 > $1.00 on #704) -> FAIL!
    d_cap = build_gc2_d7_fixture(tmp_path / "mut_cap", aliases=("LightGBM",), card_id="704", per_model_cost=1.05)
    rep_cap = check_gc2_d7.check_gc2_d7(d_cap, gate="G-C2", candidates=("LightGBM",))
    assert rep_cap["overall_passed"] is False
    assert "modal_budget_cap_exceeded" in rep_cap["gates"][0]["reason"]

    # Mutation 5: Broken PIT binding in artifact metadata -> FAIL!
    d_pit = build_gc2_d7_fixture(tmp_path / "mut_pit", aliases=("LightGBM",), card_id="704")
    bundle = json.loads((d_pit / "release_receipts_bundle.json").read_text(encoding="utf-8"))
    first_meta_rel = next(iter(bundle["receipts"].values()))["metadata_path"]
    meta_file = d_pit / "artifacts" / first_meta_rel
    meta_doc = json.loads(meta_file.read_text(encoding="utf-8"))
    meta_doc["point_in_time_vintage_certified"] = False
    meta_file.write_text(json.dumps(meta_doc), encoding="utf-8")
    rep_pit = check_gc2_d7.check_gc2_d7(d_pit, gate="G-C2", candidates=("LightGBM",))
    assert rep_pit["overall_passed"] is False
    assert rep_pit["gates"][0]["metrics"]["artifacts_missing_pit_binding_empty"] is False


# ---------------------------------------------------------------------------
# G-C3: Controller external full-fit branch with FakeD1Client & 0 webhooks
# ---------------------------------------------------------------------------


def _build_gc3_fixture(tmp_path: Path) -> Path:
    from services.alpha_model_roster import R33_MODELS
    from services.formal_feature_contract import R33_PROFILE
    from services.model_artifact_registry import build_artifact_records_from_retrain_followup
    from services.r33_monthly_lifecycle import register_candidates

    root = tmp_path / "gc3"
    artifacts_dir = root / "artifacts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)

    roster = list(R33_MODELS)
    cohort_id = "c-r33-gc3-rehearsal"
    cutoff = "2026-12-04"
    run_id = "universal-20261204-gc3-rehearsal"
    manifest_checksum = "1" * 64
    pit_sha = "e" * 64
    pit_contract = "pit-contract-v2"
    target_sem = "next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4"
    version = "v-r33-gc3"

    manifest = {
        "cohort_id": cohort_id,
        "manifest_checksum": manifest_checksum,
        "end_date": "2026-11-27",
        "model_profile_schema_version": R33_PROFILE,
    }
    pit_cert = {"receipt": {"contract_version": pit_contract}, "receipt_sha256": pit_sha}
    selection_stamp = {"cohort_id": cohort_id, "manifest_checksum": manifest_checksum, "receipt_checksum": "9" * 64}

    train_regs: dict[str, Any] = {}
    for model_name in roster:
        meta_rel = f"universal/artifacts/{run_id}/{model_name}.meta.json"
        art_rel = f"universal/artifacts/{run_id}/{model_name}.bin"
        meta_doc = {
            "model_name": model_name,
            "version": version,
            "target_semantic_version": target_sem,
            "point_in_time_vintage_certified": True,
            "pit_certification_sha256": pit_sha,
            "pit_contract_version": pit_contract,
        }
        art_bytes = f"weights:{model_name}".encode("utf-8")
        meta_file = artifacts_dir / meta_rel
        meta_file.parent.mkdir(parents=True, exist_ok=True)
        meta_file.write_text(json.dumps(meta_doc, sort_keys=True), encoding="utf-8")
        art_file = artifacts_dir / art_rel
        art_file.write_bytes(art_bytes)

        train_regs[model_name] = {
            "status": "ok",
            "registered": True,
            "artifact_id": f"{model_name}:{version}:oof_full_fit_release",
            "model_name": model_name,
            "version": version,
            "candidate_type": "oof_full_fit_release",
            "state": "offline_strong_pass",
            "gcs_path": art_rel,
            "artifact_path": art_rel,
            "metadata_path": meta_rel,
            "checksum": "sha256:" + hashlib.sha256(art_bytes).hexdigest(),
            "training_run_id": run_id,
            "training_manifest_path": f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
            "source_run_date": cutoff,
            "trained_from_snapshot": f"oof_full_fit:{cohort_id}:{manifest_checksum}",
            "feature_policy_version": "formal131-v1",
            "offline_gate_decision": "PASS",
            "metadata": meta_doc,
            "oof_promotion_evidence": {
                "schema_version": "model-cpcv-evidence-v1",
                "method": "outer_purged_walk_forward_rank_ic",
                "decision": "PASS",
                "passed": True,
                "failed_gates": [],
                "folds": 7,
                "min_test_rows": 100,
                "coverage_mean": 1.0,
            },
        }

    terminal_payload = {
        "status": "completed",
        "run_id": run_id,
        "run_date": cutoff,
        "candidate_type": "oof_full_fit_release",
        "candidate_version": version,
        "cohort_id": cohort_id,
        "promotion_eligible_models": roster,
        "oof_lifecycle_resume": {
            "schema_version": "active8-oof-lifecycle-resume-v1",
            "cohort_id": cohort_id,
            "source_manifest_checksum": manifest_checksum,
            "knowledge_cutoff_date": cutoff,
            "cadence": "monthly",
        },
        "stages": {
            "train": {
                "artifact_registrations": train_regs,
            }
        },
    }

    receipt = {
        "schema_version": "active8-oof-full-fit-receipt-v1",
        "input_identity": f"gc3-{cohort_id}-{run_id}",
        "status": "dispatched",
        "cohort_id": cohort_id,
        "knowledge_cutoff_date": cutoff,
        "run_id": run_id,
        "attempt": 1,
        "release_models": roster,
        "promotion_eligible_models": roster,
        "pit_certification_sha256": pit_sha,
        "dispatch": {
            "status": "dispatched",
            "run_id": run_id,
            "lock_key": f"retrain:{cutoff}",
            "orchestrator_result": {
                "producer": "colab",
                "request_path": f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json",
                "request_sha256": "7" * 64,
            },
        },
    }

    # Compute expected release_registry via the real registry record builder + _release_registry.
    FakeD1Client, _ = load_c4_fakes(REPO_ROOT)
    preview_d1 = FakeD1Client()
    records = build_artifact_records_from_retrain_followup(terminal_payload)
    for rec in records:
        preview_d1.artifact_rows[rec["artifact_id"]] = {
            "artifact_id": rec["artifact_id"],
            "model_name": rec["model_name"],
            "version": rec["version"],
            "candidate_type": rec["candidate_type"],
            "state": rec["state"],
            "artifact_path": rec["artifact_path"],
            "metadata_path": rec["metadata_path"],
            "checksum": rec["checksum"],
            "training_run_id": rec["training_run_id"],
            "training_manifest_path": rec["training_manifest_path"],
            "source_run_date": rec["source_run_date"],
            "trained_from_snapshot": rec["trained_from_snapshot"],
            "feature_policy_version": rec["feature_policy_version"],
            "offline_gate_decision": rec["offline_gate_decision"],
            "offline_evidence_json": json.dumps(rec.get("offline_evidence") or {}, sort_keys=True),
            "shadow_evidence_json": json.dumps(rec.get("shadow_evidence") or {}, sort_keys=True),
            "promotion_decision": rec.get("promotion_decision") or "not_evaluated",
            "approval_state": rec.get("approval_state") or "not_required",
        }
    expected_registry = register_candidates(
        list(preview_d1.artifact_rows.values()),
        release_models=roster,
        expected_run_id=run_id,
        upsert=lambda *a, **k: {"success": True},
        selection_stamp=selection_stamp,
    )

    (root / "manifest.json").write_text(json.dumps(manifest, sort_keys=True), encoding="utf-8")
    (root / "receipt.json").write_text(json.dumps(receipt, sort_keys=True), encoding="utf-8")
    (root / "terminal.json").write_text(json.dumps(terminal_payload, sort_keys=True), encoding="utf-8")
    (root / "pit_certification.json").write_text(json.dumps(pit_cert, sort_keys=True), encoding="utf-8")
    (root / "selection_stamp.json").write_text(json.dumps(selection_stamp, sort_keys=True), encoding="utf-8")
    (root / "expected_release_registry.json").write_text(json.dumps(expected_registry, sort_keys=True), encoding="utf-8")
    return root


def test_gc3_pass_external_full_fit_branch_fake_d1_zero_webhooks(tmp_path: Path) -> None:
    gc3_dir = _build_gc3_fixture(tmp_path)
    out_json = tmp_path / "gc3_out.json"
    rc = check_gc3.main(["--input-dir", str(gc3_dir), "--output", str(out_json)])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    gate = rep["gates"][0]
    assert gate["gate"] == "G-C3"
    assert gate["metrics"]["release_registry_matches_expected"] is True
    assert gate["metrics"]["candidate_registry_complete"] is True
    assert gate["metrics"]["artifacts_missing_pit_binding_count"] == 0
    assert gate["metrics"]["webhooks_sent"] == 0
    assert gate["metrics"]["modal_calls"] == 0


def test_gc3_mutation_registry_mismatch_and_noncanonical_terminal_fail(tmp_path: Path) -> None:
    gc3_dir = _build_gc3_fixture(tmp_path)

    # Mutation 1: verifier expected_release_registry differs -> MUST FAIL!
    exp_path = gc3_dir / "expected_release_registry.json"
    exp_doc = json.loads(exp_path.read_text(encoding="utf-8"))
    exp_doc["training_run_id"] = "tampered-run-id"
    exp_path.write_text(json.dumps(exp_doc, sort_keys=True), encoding="utf-8")
    rep1 = check_gc3.check_gc3(gc3_dir)
    assert rep1["overall_passed"] is False
    assert "release_registry_mismatch_verifier_expectation" in rep1["gates"][0]["reason"]

    # Mutation 2: terminal.json not canonical sort_keys -> MUST FAIL!
    gc3_dir2 = _build_gc3_fixture(tmp_path / "case2")
    t_path = gc3_dir2 / "terminal.json"
    t_path.write_text(json.dumps(json.loads(t_path.read_text(encoding="utf-8")), indent=2), encoding="utf-8")
    rep2 = check_gc3.check_gc3(gc3_dir2)
    assert rep2["overall_passed"] is False
    assert "terminal_json_not_canonical_sort_keys" in rep2["gates"][0]["reason"]

    # Mutation 3: missing terminal.json -> MUST FAIL!
    t_path.unlink()
    assert check_gc3.check_gc3(gc3_dir2)["overall_passed"] is False


# ---------------------------------------------------------------------------
# report.py: Plain-language FIRST sentence + 【已證實】/【推論】 separation
# ---------------------------------------------------------------------------


def test_report_pass_first_sentence_and_verified_inferred_separation(tmp_path: Path) -> None:
    gates_dir = tmp_path / "gates"
    gates_dir.mkdir()
    write_gate_report(
        build_gate_report(
            script="check_gb1",
            input_dir=tmp_path,
            gates=[GateRow(gate="G-B1", passed=True, reason="ok", metrics={"actual_artifact_count": 105}, evidence_level=EVIDENCE_VERIFIED)],
        ),
        gates_dir / "gb1.json",
    )
    write_gate_report(
        build_gate_report(
            script="check_gc2_d7",
            input_dir=tmp_path,
            gates=[GateRow(gate="G-C2", passed=True, reason="ok", metrics={"grade_E_count": 18, "grade_D_count": 0})],
            inferred_notes=["推估 1 月月訓 Part 2 約需 3-10 CU。"],
        ),
        gates_dir / "gc2.json",
    )

    out_md = tmp_path / "REPORT.md"
    out_sum = tmp_path / "summary.json"
    rc = report.main([
        "--input-dir", str(gates_dir),
        "--expected-gates", "G-B1,G-C2",
        "--output", str(out_md),
        "--summary-json", str(out_sum),
    ])
    assert rc == 0

    md_text = out_md.read_text(encoding="utf-8")
    first_line = md_text.splitlines()[0]
    assert first_line.startswith("結論：")
    assert "2/2" in first_line and "通過" in first_line
    assert "## 【已證實】" in md_text
    assert "## 【推論】" in md_text
    assert md_text.index("## 【已證實】") < md_text.index("## 【推論】")
    assert "推估 1 月月訓 Part 2 約需 3-10 CU。" in md_text[md_text.index("## 【推論】"):]


def test_report_fail_missing_expected_gate_corrupt_json_and_failed_gate(tmp_path: Path) -> None:
    gates_dir = tmp_path / "gates_fail"
    gates_dir.mkdir()
    write_gate_report(
        build_gate_report(
            script="check_gc2_d7",
            input_dir=tmp_path,
            gates=[GateRow(gate="G-C2", passed=False, reason="drift_grade_D_requires_wei_aq:MASTER", metrics={"aq_required": True})],
        ),
        gates_dir / "gc2.json",
    )

    out_md = tmp_path / "REPORT_FAIL.md"
    # Expected G-B1 is missing AND G-C2 failed -> exit 1!
    rc = report.main([
        "--input-dir", str(gates_dir),
        "--expected-gates", "G-B1,G-C2",
        "--output", str(out_md),
    ])
    assert rc == 1
    md_text = out_md.read_text(encoding="utf-8")
    first_line = md_text.splitlines()[0]
    assert first_line.startswith("結論：本次演練未通過")
    assert "D 級漂移" in first_line
    assert "G-B1" in first_line and "G-C2" in first_line
    assert "Wei D1 降級規則" in md_text[md_text.index("## 【推論】"):]

    # Corrupt JSON -> exit 1!
    (gates_dir / "broken.json").write_text("{not valid json", encoding="utf-8")
    summary, _ = report.merge_gate_reports(input_dir=gates_dir)
    assert summary["overall_passed"] is False
    assert any("unreadable_gate_json" in e for e in summary["errors"])
