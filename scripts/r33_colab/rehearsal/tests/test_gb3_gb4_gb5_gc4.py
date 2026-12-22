"""Pass, fail, and mutation fixture tests for G-B3, G-C4, G-B4, and G-B5 (board#888)."""
from __future__ import annotations

import json
from pathlib import Path
import shutil

import numpy as np

from scripts.r33_colab.rehearsal import check_gb3_gc4, check_gb4_gb5
from scripts.r33_colab.rehearsal.check_gb4_gb5 import REQUIRED_GB5_NEGATIVE_CASES
from scripts.r33_colab.rehearsal.tests.conftest import (
    build_rehearsal_oof_dir,
    make_forward_json_payload,
)


# ---------------------------------------------------------------------------
# G-B3 & G-C4: Interrupted-resume vs uninterrupted parity & no recompute
# ---------------------------------------------------------------------------


def _build_gb3_gc4_fixture(tmp_path: Path) -> Path:
    root = tmp_path / "gb3_gc4"
    oof_dir = root / "oof"
    ff_dir = root / "full_fit"

    # Build identical uninterrupted & resumed OOF outboxes (windows 0, 1, 2).
    ref_fx = build_rehearsal_oof_dir(oof_dir / "uninterrupted", window_ids=(0, 1, 2), seed_offset=0)
    shutil.copytree(oof_dir / "uninterrupted" / "outbox", oof_dir / "resumed" / "outbox")

    audit_oof = {
        "interrupted_window_id": 2,
        "completed_windows_before_stop": [0, 1],
        "recomputed_windows_after_resume": [2],
        "session_1_grant_id": "grant-oof-001",
        "session_2_grant_id": "grant-oof-002",
        "session_1_action": "go",
        "session_2_action": "resume",
        "e_grade_families": ref_fx["families"],
    }
    (oof_dir / "resumed" / "resume_audit.json").write_text(json.dumps(audit_oof, sort_keys=True), encoding="utf-8")

    # Build identical uninterrupted & resumed full-fit forward outputs.
    (ff_dir / "uninterrupted").mkdir(parents=True, exist_ok=True)
    (ff_dir / "resumed").mkdir(parents=True, exist_ok=True)
    ff_models = ["LightGBM", "ModernNCA", "MASTER", "LightGBM_H20"]
    for idx, model in enumerate(ff_models):
        payload = make_forward_json_payload(seed=50 + idx)
        raw = json.dumps(payload, sort_keys=True)
        (ff_dir / "uninterrupted" / f"{model}.json").write_text(raw, encoding="utf-8")
        (ff_dir / "resumed" / f"{model}.json").write_text(raw, encoding="utf-8")

    audit_ff = {
        "full_rerun": True,
        "session_1_grant_id": "grant-ff-001",
        "session_2_grant_id": "grant-ff-002",
        "models": ff_models,
        "e_grade_models": ff_models,
    }
    (ff_dir / "resumed" / "resume_audit.json").write_text(json.dumps(audit_ff, sort_keys=True), encoding="utf-8")
    return root


def test_gb3_and_gc4_pass_both_modes_and_candidate_param(tmp_path: Path) -> None:
    root = _build_gb3_gc4_fixture(tmp_path)
    out_json = tmp_path / "gb3_gc4_out.json"
    rc = check_gb3_gc4.main(["--input-dir", str(root), "--mode", "both", "--output", str(out_json)])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    by_gate = {g["gate"]: g for g in rep["gates"]}
    assert by_gate["G-B3"]["passed"] is True
    assert by_gate["G-B3"]["metrics"]["recomputed_completed_windows_count"] == 0
    assert by_gate["G-B3"]["metrics"]["grade_D_count"] == 0
    assert by_gate["G-C4"]["passed"] is True
    assert by_gate["G-C4"]["metrics"]["full_rerun"] is True
    assert by_gate["G-C4"]["metrics"]["grade_E_count"] == 4

    # Candidate-list parameterization for 12/27 subset on G-C4.
    rc_sub = check_gb3_gc4.main([
        "--input-dir", str(root / "full_fit"),
        "--mode", "full-fit",
        "--candidates", "ModernNCA,MASTER,LightGBM_H20",
    ])
    assert rc_sub == 0


def test_gb3_mutation_recomputed_completed_window_and_same_grant_fail(tmp_path: Path) -> None:
    root = _build_gb3_gc4_fixture(tmp_path)
    audit_path = root / "oof" / "resumed" / "resume_audit.json"

    # Mutation 1: completed window w1 was recomputed -> MUST FAIL!
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    audit["recomputed_windows_after_resume"] = [1, 2]
    audit_path.write_text(json.dumps(audit), encoding="utf-8")
    rep1 = check_gb3_gc4.check_gb3_gc4(root, mode="oof")
    assert rep1["overall_passed"] is False
    assert "completed_windows_recomputed" in rep1["gates"][0]["reason"]

    # Mutation 2: D5 violation (same grant reused for resume) -> MUST FAIL!
    audit["recomputed_windows_after_resume"] = [2]
    audit["session_2_grant_id"] = audit["session_1_grant_id"]
    audit_path.write_text(json.dumps(audit), encoding="utf-8")
    rep2 = check_gb3_gc4.check_gb3_gc4(root, mode="oof")
    assert rep2["overall_passed"] is False
    assert "d5_violation_same_grant_reused_for_resume" in rep2["gates"][0]["reason"]


def test_gc4_mutation_perturbed_e_grade_model_and_missing_file_fail(tmp_path: Path) -> None:
    root = _build_gb3_gc4_fixture(tmp_path)
    ff_resumed_file = root / "full_fit" / "resumed" / "MASTER.json"

    # Mutation 1: small perturbation drops E-grade model from E to N -> MUST FAIL E-grade parity!
    doc = json.loads(ff_resumed_file.read_text(encoding="utf-8"))
    doc["raw_scores"][0] = float(doc["raw_scores"][0]) + 1e-8
    ff_resumed_file.write_text(json.dumps(doc), encoding="utf-8")
    rep_n = check_gb3_gc4.check_gb3_gc4(root, mode="full-fit")
    assert rep_n["overall_passed"] is False
    assert "e_grade_parity_failed" in rep_n["gates"][0]["reason"]

    # Mutation 2: large drift -> D grade -> MUST FAIL!
    doc["raw_scores"] = list(reversed(doc["raw_scores"]))
    ff_resumed_file.write_text(json.dumps(doc), encoding="utf-8")
    rep_d = check_gb3_gc4.check_gb3_gc4(root, mode="full-fit")
    assert rep_d["overall_passed"] is False
    assert rep_d["gates"][0]["metrics"]["grade_D_count"] == 1

    # Mutation 3: missing file -> MUST FAIL!
    ff_resumed_file.unlink()
    rep_missing = check_gb3_gc4.check_gb3_gc4(root, mode="full-fit")
    assert rep_missing["overall_passed"] is False
    assert "missing_full_fit_forward_files" in rep_missing["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# G-B4 & G-B5: CU cap stop, 30-min offline reconnect, auth negative cases + runbook
# ---------------------------------------------------------------------------


def _build_gb4_gb5_fixture(tmp_path: Path) -> Path:
    root = tmp_path / "gb4_gb5"
    root.mkdir()
    cu_doc = {
        "stage": "smoke",
        "stage_cu_cap": 1.0,
        "wall_s": 1400.0,  # 1400/3600 * 2.73 = 1.061667 CU >= 1.0 cap
        "cu_balance_start": 100.0,
        "cu_balance_end": 98.9,  # 1.1 CU delta
        "cumulative_prior_cu": 0.0,
        "cu_cap_triggered": True,
        "colab_stop_executed": True,
        "remaining_sessions_after_stop": 0,
    }
    off_doc = {
        "offline_duration_minutes": 32.5,
        "vm_continued_running": True,
        "stale_heartbeat_detected": True,
        "reconnected": True,
        "heartbeat_recovered": True,
        "outbox_sync_completed": True,
    }
    gb5_doc = {
        "totp_leaked_in_logs": False,
        "cases": {
            cid: {"rejected": True, "sessions_created": 0, "error": f"rejected:{cid}"}
            for cid in REQUIRED_GB5_NEGATIVE_CASES
        },
    }
    (root / "gb4_cu_cap.json").write_text(json.dumps(cu_doc, sort_keys=True), encoding="utf-8")
    (root / "gb4_poller_offline.json").write_text(json.dumps(off_doc, sort_keys=True), encoding="utf-8")
    (root / "gb5_auth_negative_evidence.json").write_text(json.dumps(gb5_doc, sort_keys=True), encoding="utf-8")
    return root


def test_gb4_and_gb5_pass_and_emit_runbook(tmp_path: Path) -> None:
    root = _build_gb4_gb5_fixture(tmp_path)
    out_json = tmp_path / "gb4_gb5_out.json"
    runbook_md = tmp_path / "GB4_GB5_RUNBOOK.md"

    rc = check_gb4_gb5.main([
        "--input-dir", str(root),
        "--output", str(out_json),
        "--emit-runbook", str(runbook_md),
    ])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    by_gate = {g["gate"]: g for g in rep["gates"]}
    assert by_gate["G-B4"]["passed"] is True
    assert by_gate["G-B4"]["metrics"]["remaining_sessions_after_stop"] == 0
    assert by_gate["G-B5"]["passed"] is True
    assert by_gate["G-B5"]["metrics"]["live_matrix_rejected_count"] == len(REQUIRED_GB5_NEGATIVE_CASES)
    assert by_gate["G-B5"]["metrics"]["sessions_created_on_negative"] == 0

    md_text = runbook_md.read_text(encoding="utf-8")
    assert "G-B4.1" in md_text and "G-B4.2" in md_text and "G-B5.1" in md_text


def test_gb4_mutation_offline_under_30m_or_remaining_session_fails(tmp_path: Path) -> None:
    root = _build_gb4_gb5_fixture(tmp_path)

    # Mutation 1: offline duration 25 min (< 30 min) -> G-B4 FAIL!
    off_path = root / "gb4_poller_offline.json"
    off_doc = json.loads(off_path.read_text(encoding="utf-8"))
    off_doc["offline_duration_minutes"] = 25.0
    off_path.write_text(json.dumps(off_doc), encoding="utf-8")
    rep1 = check_gb4_gb5.check_gb4_gb5(root)
    by_gate1 = {g["gate"]: g for g in rep1["gates"]}
    assert by_gate1["G-B4"]["passed"] is False
    assert "offline_duration_below_30m" in by_gate1["G-B4"]["reason"]

    # Mutation 2: remaining session after CU cap stop == 1 -> G-B4 FAIL!
    off_doc["offline_duration_minutes"] = 35.0
    off_path.write_text(json.dumps(off_doc), encoding="utf-8")
    cu_path = root / "gb4_cu_cap.json"
    cu_doc = json.loads(cu_path.read_text(encoding="utf-8"))
    cu_doc["remaining_sessions_after_stop"] = 1
    cu_path.write_text(json.dumps(cu_doc), encoding="utf-8")
    rep2 = check_gb4_gb5.check_gb4_gb5(root)
    assert {g["gate"]: g for g in rep2["gates"]}["G-B4"]["passed"] is False


def test_gb5_mutation_unrejected_case_or_missing_evidence_fails(tmp_path: Path) -> None:
    root = _build_gb4_gb5_fixture(tmp_path)
    gb5_path = root / "gb5_auth_negative_evidence.json"

    # Mutation 1: reused_totp not rejected -> G-B5 FAIL!
    doc = json.loads(gb5_path.read_text(encoding="utf-8"))
    doc["cases"]["reused_totp"]["rejected"] = False
    gb5_path.write_text(json.dumps(doc), encoding="utf-8")
    rep1 = check_gb4_gb5.check_gb4_gb5(root)
    by_gate1 = {g["gate"]: g for g in rep1["gates"]}
    assert by_gate1["G-B5"]["passed"] is False
    assert "evidence_case_not_rejected:reused_totp" in by_gate1["G-B5"]["reason"]

    # Mutation 2: missing evidence file -> FAIL!
    gb5_path.unlink()
    rep2 = check_gb4_gb5.check_gb4_gb5(root)
    assert {g["gate"]: g for g in rep2["gates"]}["G-B5"]["passed"] is False
