"""Pass, fail, and mutation fixture tests for G-B3 & G-C4 (F5) and G-B4 & G-B5 (F7)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil

import pytest

from scripts.r33_colab.rehearsal import check_gb3_gc4, check_gb4_gb5, shadow_b_cu_guard
from scripts.r33_colab.rehearsal.check_gb4_gb5 import REQUIRED_GB5_NEGATIVE_CASES
from scripts.r33_colab.rehearsal.common import load_live_roster
from scripts.r33_colab.rehearsal.modal_ephemeral_loader import D7_REQUIRED_NEW_ALIASES
from scripts.r33_colab.rehearsal.tests.conftest import (
    DEFAULT_TEST_LOCK_SHA256,
    DEFAULT_TEST_RUN_KEY,
    REPO_ROOT,
    build_rehearsal_oof_dir,
    build_shadow_b_runs_root,
    live_head_sha,
    make_forward_json_payload,
    write_c6_equivalence_table,
)


# ---------------------------------------------------------------------------
# G-B3 & G-C4 (F5): Live roster, C6 equivalence table, 3rd window, pre_resume SHA proof
# ---------------------------------------------------------------------------


def _build_gb3_gc4_fixture(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path / "gb3_gc4"
    oof_dir = root / "oof"
    ff_dir = root / "full_fit"
    head = live_head_sha()

    roster = load_live_roster(REPO_ROOT)
    all_candidates = list(roster["all_candidates"])
    all_families = list(roster["all_families"])

    # Write valid C6 equivalence table covering all live candidates + D7 new aliases.
    eq_table_path = write_c6_equivalence_table(
        tmp_path / "r33_colab_equivalence_v1.json",
        models=[*all_candidates, *D7_REQUIRED_NEW_ALIASES],
        lock_sha256=DEFAULT_TEST_LOCK_SHA256,
    )

    # Build full 7-window uninterrupted & resumed OOF outboxes + independent runner provenance (CR r4 F5).
    ref_fx = build_rehearsal_oof_dir(
        oof_dir / "uninterrupted",
        producer_sha=head,
        window_ids=(0, 1, 2, 3, 4, 5, 6),
        seed_offset=0,
    )
    shutil.copytree(oof_dir / "uninterrupted" / "outbox", oof_dir / "resumed" / "outbox")
    cohort_id = ref_fx["cohort_id"]

    # Runner `run.json` + `session_state.json` for BOTH uninterrupted (grant-oof-ref-001) and resumed (grant-oof-001/002).
    (oof_dir / "uninterrupted" / "run.json").write_text(
        json.dumps(
            {
                "run_key": DEFAULT_TEST_RUN_KEY,
                "cohort_id": cohort_id,
                "run_mode": "oof",
                "stage": "shadow_b",
                "created_at": "2026-12-23T08:00:00+08:00",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    (oof_dir / "uninterrupted" / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": DEFAULT_TEST_RUN_KEY,
                "stage": "shadow_b",
                "used_grant_ids": ["grant-oof-ref-001"],
                "active_session": None,
                "pending_session": None,
                "cumulative_cu": 55.0,
                "monthly_cu": {"2026-12": 55.0},
                "updated_at": "2026-12-23T10:00:00+08:00",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    (oof_dir / "resumed" / "run.json").write_text(
        json.dumps(
            {
                "run_key": DEFAULT_TEST_RUN_KEY,
                "cohort_id": cohort_id,
                "run_mode": "oof",
                "stage": "shadow_b",
                "created_at": "2026-12-23T11:00:00+08:00",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    (oof_dir / "resumed" / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": DEFAULT_TEST_RUN_KEY,
                "stage": "shadow_b",
                "used_grant_ids": ["grant-oof-001", "grant-oof-002"],
                "active_session": None,
                "pending_session": None,
                "cumulative_cu": 60.0,
                "monthly_cu": {"2026-12": 60.0},
                "updated_at": "2026-12-23T13:00:00+08:00",
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    # Build mandatory pre_resume_outbox containing completed windows w0 & w1 (identical bytes)
    # plus a partial w2 (missing most models -> interrupted mid-w2, 3rd window!).
    pre_resume = oof_dir / "pre_resume_outbox"
    for wid in (0, 1):
        src_w = oof_dir / "resumed" / "outbox" / f"walk_forward/oof_cohorts/{cohort_id}/w{wid}"
        dst_w = pre_resume / f"walk_forward/oof_cohorts/{cohort_id}/w{wid}"
        shutil.copytree(src_w, dst_w)
    # Partial w2: only 1 file written before colab stop.
    w2_src = oof_dir / "resumed" / "outbox" / f"walk_forward/oof_cohorts/{cohort_id}/w2/lightgbm.npz"
    w2_dst = pre_resume / f"walk_forward/oof_cohorts/{cohort_id}/w2/lightgbm.npz"
    w2_dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(w2_src, w2_dst)

    audit_oof = {
        "run_key": DEFAULT_TEST_RUN_KEY,
        "lock_sha256": DEFAULT_TEST_LOCK_SHA256,
        "interrupted_window_id": 2,
        "completed_windows_before_stop": [0, 1],
        "recomputed_windows_after_resume": [2, 3, 4, 5, 6],
        "session_1_grant_id": "grant-oof-001",
        "session_2_grant_id": "grant-oof-002",
        "session_1_action": "go",
        "session_2_action": "resume",
    }
    (oof_dir / "resumed" / "resume_audit.json").write_text(json.dumps(audit_oof, sort_keys=True), encoding="utf-8")

    # Build full live-family uninterrupted & resumed full-fit forward outputs + runner run.json/session_state.json (CR r5 F3).
    (ff_dir / "uninterrupted").mkdir(parents=True, exist_ok=True)
    (ff_dir / "resumed").mkdir(parents=True, exist_ok=True)
    (ff_dir / "uninterrupted" / "run.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "cohort_id": cohort_id, "run_mode": "full_fit"}, sort_keys=True),
        encoding="utf-8",
    )
    (ff_dir / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-ff-ref-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    (ff_dir / "resumed" / "run.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "cohort_id": cohort_id, "run_mode": "full_fit"}, sort_keys=True),
        encoding="utf-8",
    )
    (ff_dir / "resumed" / "session_state.json").write_text(
        json.dumps(
            {"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-ff-001", "grant-ff-002"]},
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    for idx, model in enumerate([*all_families, *D7_REQUIRED_NEW_ALIASES]):
        payload = make_forward_json_payload(seed=50 + idx)
        raw = json.dumps(payload, sort_keys=True)
        (ff_dir / "uninterrupted" / f"{model}.json").write_text(raw, encoding="utf-8")
        (ff_dir / "resumed" / f"{model}.json").write_text(raw, encoding="utf-8")

    audit_ff = {
        "live_sha": head,
        "cohort_id": cohort_id,
        "run_key": DEFAULT_TEST_RUN_KEY,
        "lock_sha256": DEFAULT_TEST_LOCK_SHA256,
        "full_rerun": True,
        "session_1_grant_id": "grant-ff-001",
        "session_2_grant_id": "grant-ff-002",
        "session_1_action": "go",
        "session_2_action": "resume",
        "models": all_families,
    }
    (ff_dir / "resumed" / "resume_audit.json").write_text(json.dumps(audit_ff, sort_keys=True), encoding="utf-8")
    return root, eq_table_path


def test_gb3_and_gc4_pass_both_modes_and_d7_candidate_param(tmp_path: Path) -> None:
    root, eq_path = _build_gb3_gc4_fixture(tmp_path)
    roster = load_live_roster(REPO_ROOT)
    out_json = tmp_path / "gb3_gc4_out.json"
    rc = check_gb3_gc4.main([
        "--input-dir", str(root),
        "--mode", "both",
        "--equivalence-table", str(eq_path),
        "--cu-month", "2026-12",
        "--output", str(out_json),
    ])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    by_gate = {g["gate"]: g for g in rep["gates"]}
    assert by_gate["G-B3"]["passed"] is True
    assert by_gate["G-B3"]["metrics"]["windows_compared"] == 7
    assert by_gate["G-B3"]["metrics"]["candidates_compared"] == len(roster["all_candidates"])
    assert by_gate["G-B3"]["metrics"]["recomputed_completed_windows_count"] == 0
    assert by_gate["G-B3"]["metrics"]["pre_resume_sha_verified_count"] == 2 * len(roster["all_candidates"])
    assert by_gate["G-B3"]["metrics"]["grade_D_count"] == 0
    assert by_gate["G-B3"]["metrics"]["uninterrupted_cu"] == 55.0
    assert by_gate["G-B3"]["metrics"]["resumed_cu"] == 60.0
    assert by_gate["G-B3"]["metrics"]["shadow_b_total_cu"] == 115.0
    assert by_gate["G-B3"]["metrics"]["shadow_b_cu_cap"] == 150.0
    assert by_gate["G-B3"]["metrics"]["shadow_b_cu_within_cap"] is True
    assert by_gate["G-C4"]["passed"] is True
    assert by_gate["G-C4"]["metrics"]["full_rerun"] is True
    assert by_gate["G-C4"]["metrics"]["grade_E_count"] == len(roster["all_families"])

    # Valid D7 new-type scope parameterization on G-C4.
    audit_ff_path = root / "full_fit" / "resumed" / "resume_audit.json"
    audit_ff = json.loads(audit_ff_path.read_text(encoding="utf-8"))
    audit_ff["models"] = list(D7_REQUIRED_NEW_ALIASES)
    audit_ff_path.write_text(json.dumps(audit_ff, sort_keys=True), encoding="utf-8")
    rc_sub = check_gb3_gc4.main([
        "--input-dir", str(root / "full_fit"),
        "--mode", "full-fit",
        "--equivalence-table", str(eq_path),
        "--candidates", ",".join(D7_REQUIRED_NEW_ALIASES),
    ])
    assert rc_sub == 0


def test_gb3_f5_all_audit_window_manifest_pre_resume_and_c6_mutations_fail(tmp_path: Path) -> None:
    # F5-1: Missing `recomputed_windows_after_resume` field -> MUST FAIL!
    root1, eq1 = _build_gb3_gc4_fixture(tmp_path / "m1")
    a1_path = root1 / "oof" / "resumed" / "resume_audit.json"
    a1 = json.loads(a1_path.read_text(encoding="utf-8"))
    a1.pop("recomputed_windows_after_resume")
    a1_path.write_text(json.dumps(a1), encoding="utf-8")
    rep1 = check_gb3_gc4.check_gb3_gc4(root1, mode="oof", equivalence_table_path=eq1)
    assert rep1["overall_passed"] is False
    assert "missing_audit_field:recomputed_windows_after_resume" in rep1["gates"][0]["reason"]

    # F5-2: Interrupted at 2nd window (window_id=1) instead of 3rd (window_id=2) -> MUST FAIL!
    root2, eq2 = _build_gb3_gc4_fixture(tmp_path / "m2")
    a2_path = root2 / "oof" / "resumed" / "resume_audit.json"
    a2 = json.loads(a2_path.read_text(encoding="utf-8"))
    a2["interrupted_window_id"] = 1
    a2["completed_windows_before_stop"] = [0]
    a2["recomputed_windows_after_resume"] = [1, 2, 3, 4, 5, 6]
    a2_path.write_text(json.dumps(a2), encoding="utf-8")
    rep2 = check_gb3_gc4.check_gb3_gc4(root2, mode="oof", equivalence_table_path=eq2)
    assert rep2["overall_passed"] is False
    assert "interrupted_window_not_3rd_window" in rep2["gates"][0]["reason"]

    # F5-3a: Interrupted window also listed in completed_windows_before_stop -> MUST FAIL!
    root3, eq3 = _build_gb3_gc4_fixture(tmp_path / "m3")
    a3_path = root3 / "oof" / "resumed" / "resume_audit.json"
    a3 = json.loads(a3_path.read_text(encoding="utf-8"))
    a3["completed_windows_before_stop"] = [0, 1, 2]
    a3_path.write_text(json.dumps(a3), encoding="utf-8")
    rep3a = check_gb3_gc4.check_gb3_gc4(root3, mode="oof", equivalence_table_path=eq3)
    assert rep3a["overall_passed"] is False
    assert "interrupted_window_in_completed_before_stop" in rep3a["gates"][0]["reason"]

    # F5-3b: Non-existent window 99 listed in completed_windows_before_stop -> MUST FAIL!
    a3["completed_windows_before_stop"] = [0, 1, 99]
    a3_path.write_text(json.dumps(a3), encoding="utf-8")
    rep3b = check_gb3_gc4.check_gb3_gc4(root3, mode="oof", equivalence_table_path=eq3)
    assert rep3b["overall_passed"] is False
    assert "invalid_completed_window_ids" in rep3b["gates"][0]["reason"]

    # F5-4: Shrunk manifests with only 3 windows (instead of 7) -> MUST FAIL!
    root4 = tmp_path / "m4"
    eq4 = write_c6_equivalence_table(
        tmp_path / "m4_eq.json",
        models=load_live_roster(REPO_ROOT)["all_candidates"],
    )
    ref4 = build_rehearsal_oof_dir(root4 / "oof" / "uninterrupted", window_ids=(0, 1, 2))
    shutil.copytree(root4 / "oof" / "uninterrupted" / "outbox", root4 / "oof" / "resumed" / "outbox")
    (root4 / "oof" / "uninterrupted" / "run.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "cohort_id": ref4["cohort_id"]}),
        encoding="utf-8",
    )
    (root4 / "oof" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["g-ref"], "cumulative_cu": 20.0}),
        encoding="utf-8",
    )
    (root4 / "oof" / "resumed" / "run.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "cohort_id": ref4["cohort_id"]}),
        encoding="utf-8",
    )
    (root4 / "oof" / "resumed" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["g1", "g2"], "cumulative_cu": 25.0}),
        encoding="utf-8",
    )
    for wid in (0, 1):
        shutil.copytree(
            root4 / "oof" / "resumed" / "outbox" / f"walk_forward/oof_cohorts/{ref4['cohort_id']}/w{wid}",
            root4 / "oof" / "pre_resume_outbox" / f"walk_forward/oof_cohorts/{ref4['cohort_id']}/w{wid}",
        )
    (root4 / "oof" / "resumed" / "resume_audit.json").write_text(
        json.dumps({
            "lock_sha256": DEFAULT_TEST_LOCK_SHA256,
            "interrupted_window_id": 2,
            "completed_windows_before_stop": [0, 1],
            "recomputed_windows_after_resume": [2],
            "session_1_grant_id": "g1",
            "session_2_grant_id": "g2",
            "session_1_action": "go",
            "session_2_action": "resume",
        }),
        encoding="utf-8",
    )
    rep4 = check_gb3_gc4.check_gb3_gc4(root4, mode="oof", equivalence_table_path=eq4)
    assert rep4["overall_passed"] is False
    assert "fold_count_mismatch" in rep4["gates"][0]["reason"]

    # F5-4b: 7-window manifests shrunk to only 1 model (LightGBM) -> MUST FAIL (live roster required)!
    root4b, eq4b = _build_gb3_gc4_fixture(tmp_path / "m4b")
    for side in ("uninterrupted", "resumed"):
        m_path = next((root4b / "oof" / side / "outbox").glob("walk_forward/oof_cohorts/*/manifest.json"))
        m_doc = json.loads(m_path.read_text(encoding="utf-8"))
        m_doc["model_set"] = ["LightGBM"]
        for w in m_doc["windows"]:
            w["model_metrics"] = {"LightGBM": w["model_metrics"]["LightGBM"]}
            w["challenger_metrics"] = {}
        unsigned = {k: v for k, v in m_doc.items() if k != "manifest_checksum"}
        m_doc["manifest_checksum"] = hashlib.sha256(
            json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        m_path.write_text(json.dumps(m_doc, sort_keys=True), encoding="utf-8")
    rep4b = check_gb3_gc4.check_gb3_gc4(root4b, mode="oof", equivalence_table_path=eq4b)
    assert rep4b["overall_passed"] is False
    assert "missing_comparison_artifacts" in rep4b["gates"][0]["reason"]

    # F5-5a: Resumed manifest tampered WITHOUT re-signing (bad checksum) -> MUST FAIL!
    root5, eq5 = _build_gb3_gc4_fixture(tmp_path / "m5")
    cand_m_path = next((root5 / "oof" / "resumed" / "outbox").glob("walk_forward/oof_cohorts/*/manifest.json"))
    cand_m = json.loads(cand_m_path.read_text(encoding="utf-8"))
    cand_m["cohort_id"] = "other-cohort-id"
    cand_m["prep_manifest"]["producer_source_sha"] = "0" * 40
    cand_m_path.write_text(json.dumps(cand_m), encoding="utf-8")
    rep5 = check_gb3_gc4.check_gb3_gc4(root5, mode="oof", equivalence_table_path=eq5)
    assert rep5["overall_passed"] is False
    assert "manifest_checksum_invalid" in rep5["gates"][0]["reason"]

    # F5-5b: Resumed manifest has different cohort & different SHA even WITH valid re-signed checksum -> MUST FAIL!
    for w in cand_m["windows"]:
        w["source_producer_source_sha"] = "0" * 40
    unsigned5 = {k: v for k, v in cand_m.items() if k != "manifest_checksum"}
    cand_m["manifest_checksum"] = hashlib.sha256(
        json.dumps(unsigned5, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    cand_m_path.write_text(json.dumps(cand_m, sort_keys=True), encoding="utf-8")
    rep5b = check_gb3_gc4.check_gb3_gc4(root5, mode="oof", equivalence_table_path=eq5)
    assert rep5b["overall_passed"] is False
    assert "cohort_id_mismatch_ref_vs_resumed" in rep5b["gates"][0]["reason"]
    assert "producer_sha_mismatch_ref_vs_resumed" in rep5b["gates"][0]["reason"]

    # F5-6: `e_grade_families: []` in audit OR empty C6 table `{}` -> MUST FAIL!
    root6, eq6 = _build_gb3_gc4_fixture(tmp_path / "m6")
    a6_path = root6 / "oof" / "resumed" / "resume_audit.json"
    a6 = json.loads(a6_path.read_text(encoding="utf-8"))
    a6["e_grade_families"] = []
    a6_path.write_text(json.dumps(a6), encoding="utf-8")
    rep6a = check_gb3_gc4.check_gb3_gc4(root6, mode="oof", equivalence_table_path=eq6)
    assert rep6a["overall_passed"] is False
    assert "empty_audit_e_grade_list_forbidden" in rep6a["gates"][0]["reason"]

    a6.pop("e_grade_families")
    a6_path.write_text(json.dumps(a6), encoding="utf-8")
    empty_eq = tmp_path / "empty_eq.json"
    empty_eq.write_text("{}", encoding="utf-8")
    rep6b = check_gb3_gc4.check_gb3_gc4(root6, mode="oof", equivalence_table_path=empty_eq)
    assert rep6b["overall_passed"] is False
    assert "c6_equivalence_table_unavailable" in rep6b["gates"][0]["reason"]

    # F5-7: Missing `pre_resume_outbox/` -> MUST FAIL!
    root7, eq7 = _build_gb3_gc4_fixture(tmp_path / "m7")
    shutil.rmtree(root7 / "oof" / "pre_resume_outbox")
    rep7 = check_gb3_gc4.check_gb3_gc4(root7, mode="oof", equivalence_table_path=eq7)
    assert rep7["overall_passed"] is False
    assert "missing_required_directory:pre_resume_outbox" in rep7["gates"][0]["reason"]

    # F5-8: Completed window artifact SHA changed between `pre_resume_outbox` and `resumed/outbox` -> MUST FAIL!
    root8, eq8 = _build_gb3_gc4_fixture(tmp_path / "m8")
    pre_w0_lgbm = next((root8 / "oof" / "pre_resume_outbox").rglob("w0/lightgbm.npz"))
    pre_w0_lgbm.write_bytes(pre_w0_lgbm.read_bytes() + b"\x00")
    rep8 = check_gb3_gc4.check_gb3_gc4(root8, mode="oof", equivalence_table_path=eq8)
    assert rep8["overall_passed"] is False
    assert "completed_window_artifact_sha_changed_after_resume" in rep8["gates"][0]["reason"]


def test_gb3_mutation_recomputed_completed_window_and_same_grant_fail(tmp_path: Path) -> None:
    root, eq_path = _build_gb3_gc4_fixture(tmp_path)
    audit_path = root / "oof" / "resumed" / "resume_audit.json"

    # Mutation 1: completed window w1 was recomputed -> MUST FAIL!
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    audit["recomputed_windows_after_resume"] = [1, 2, 3, 4, 5, 6]
    audit_path.write_text(json.dumps(audit), encoding="utf-8")
    rep1 = check_gb3_gc4.check_gb3_gc4(root, mode="oof", equivalence_table_path=eq_path)
    assert rep1["overall_passed"] is False
    assert "completed_windows_recomputed" in rep1["gates"][0]["reason"]

    # Mutation 2: D5 violation (same grant reused for resume) -> MUST FAIL!
    audit["recomputed_windows_after_resume"] = [2, 3, 4, 5, 6]
    audit["session_2_grant_id"] = audit["session_1_grant_id"]
    audit_path.write_text(json.dumps(audit), encoding="utf-8")
    rep2 = check_gb3_gc4.check_gb3_gc4(root, mode="oof", equivalence_table_path=eq_path)
    assert rep2["overall_passed"] is False
    assert "d5_violation_same_grant_reused_for_resume" in rep2["gates"][0]["reason"]


def test_cr_r4_f5_gb3_self_comparison_symlink_grant_overlap_and_missing_run_json_fail(tmp_path: Path) -> None:
    """CR r4 F5: Symlink outbox, overlapping/identical grants, audit-vs-session_state mismatch, or missing run.json/session_state.json ALL FAIL."""
    # 1. Symlink `uninterrupted/outbox` -> `resumed/outbox` -> MUST FAIL!
    root_sym, eq_sym = _build_gb3_gc4_fixture(tmp_path / "f5_symlink")
    unint_outbox = root_sym / "oof" / "uninterrupted" / "outbox"
    shutil.rmtree(unint_outbox)
    unint_outbox.symlink_to(root_sym / "oof" / "resumed" / "outbox")
    rep_sym = check_gb3_gc4.check_gb3_gc4(root_sym, mode="oof", equivalence_table_path=eq_sym)
    assert rep_sym["overall_passed"] is False
    assert "gb3_self_comparison_same_resolved_path" in rep_sym["gates"][0]["reason"]

    # 2. Same/overlapping `used_grant_ids` between uninterrupted & resumed -> MUST FAIL!
    root_ov, eq_ov = _build_gb3_gc4_fixture(tmp_path / "f5_overlap")
    (root_ov / "oof" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-oof-001"]}),
        encoding="utf-8",
    )
    rep_ov = check_gb3_gc4.check_gb3_gc4(root_ov, mode="oof", equivalence_table_path=eq_ov)
    assert rep_ov["overall_passed"] is False
    assert "gb3_grant_overlap_uninterrupted_vs_resumed" in rep_ov["gates"][0]["reason"]

    # 3. Resumed `session_state.json` grants do NOT match `resume_audit.json` -> MUST FAIL!
    root_mm, eq_mm = _build_gb3_gc4_fixture(tmp_path / "f5_mismatch")
    (root_mm / "oof" / "resumed" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-oof-999", "grant-oof-002"]}),
        encoding="utf-8",
    )
    rep_mm = check_gb3_gc4.check_gb3_gc4(root_mm, mode="oof", equivalence_table_path=eq_mm)
    assert rep_mm["overall_passed"] is False
    assert "resumed_session_state_grants_mismatch_audit" in rep_mm["gates"][0]["reason"]

    # 4. Missing `uninterrupted/run.json` -> MUST FAIL!
    root_norun, eq_norun = _build_gb3_gc4_fixture(tmp_path / "f5_no_run_json")
    (root_norun / "oof" / "uninterrupted" / "run.json").unlink()
    rep_norun = check_gb3_gc4.check_gb3_gc4(root_norun, mode="oof", equivalence_table_path=eq_norun)
    assert rep_norun["overall_passed"] is False
    assert "missing_file:uninterrupted_run_json" in rep_norun["gates"][0]["reason"]

    # 5. Missing `uninterrupted/session_state.json` -> MUST FAIL!
    root_nostate, eq_nostate = _build_gb3_gc4_fixture(tmp_path / "f5_no_state")
    (root_nostate / "oof" / "uninterrupted" / "session_state.json").unlink()
    rep_nostate = check_gb3_gc4.check_gb3_gc4(root_nostate, mode="oof", equivalence_table_path=eq_nostate)
    assert rep_nostate["overall_passed"] is False
    assert "missing_file:uninterrupted_session_state" in rep_nostate["gates"][0]["reason"]

    # 6. Missing `resumed/run.json` -> MUST FAIL!
    root_noresrun, eq_noresrun = _build_gb3_gc4_fixture(tmp_path / "f5_no_resumed_run")
    (root_noresrun / "oof" / "resumed" / "run.json").unlink()
    rep_noresrun = check_gb3_gc4.check_gb3_gc4(root_noresrun, mode="oof", equivalence_table_path=eq_noresrun)
    assert rep_noresrun["overall_passed"] is False
    assert "missing_file:resumed_run_json" in rep_noresrun["gates"][0]["reason"]


def test_cr_r5_f2_gb3_uninterrupted_two_grants_and_run_key_checks_fail(tmp_path: Path) -> None:
    """CR r5 F2: G-B3 uninterrupted reference with 2 grants (itself interrupted!), mismatched run_key,
    or missing run_key in session_state.json ALL MUST FAIL.
    """
    # 1. Uninterrupted reference has 2 distinct grants -> MUST FAIL (proves reference itself disconnected)!
    root_2g, eq_2g = _build_gb3_gc4_fixture(tmp_path / "f2_two_grants")
    (root_2g / "oof" / "uninterrupted" / "session_state.json").write_text(
        json.dumps(
            {"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-oof-ref-001", "grant-oof-ref-002"]},
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    rep_2g = check_gb3_gc4.check_gb3_gc4(root_2g, mode="oof", equivalence_table_path=eq_2g)
    assert rep_2g["overall_passed"] is False
    assert "gb3_uninterrupted_grant_count_not_1:actual=2" in rep_2g["gates"][0]["reason"]

    # 2. Mismatched `run_key` between uninterrupted and resumed -> MUST FAIL!
    root_rk, eq_rk = _build_gb3_gc4_fixture(tmp_path / "f2_run_key_mismatch")
    other_rk = "r33-oof-other-request-000000000000"
    u_run = json.loads((root_rk / "oof" / "uninterrupted" / "run.json").read_text(encoding="utf-8"))
    u_run["run_key"] = other_rk
    (root_rk / "oof" / "uninterrupted" / "run.json").write_text(json.dumps(u_run, sort_keys=True), encoding="utf-8")
    (root_rk / "oof" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": other_rk, "used_grant_ids": ["grant-oof-ref-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_rk = check_gb3_gc4.check_gb3_gc4(root_rk, mode="oof", equivalence_table_path=eq_rk)
    assert rep_rk["overall_passed"] is False
    assert "gb3_run_key_mismatch_uninterrupted_vs_resumed" in rep_rk["gates"][0]["reason"]

    # 3. Missing `run_key` in uninterrupted `session_state.json` -> MUST FAIL!
    root_no_u_rk, eq_no_u_rk = _build_gb3_gc4_fixture(tmp_path / "f2_missing_unint_rk")
    (root_no_u_rk / "oof" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"used_grant_ids": ["grant-oof-ref-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_no_u_rk = check_gb3_gc4.check_gb3_gc4(root_no_u_rk, mode="oof", equivalence_table_path=eq_no_u_rk)
    assert rep_no_u_rk["overall_passed"] is False
    assert "session_state_missing_run_key:uninterrupted" in rep_no_u_rk["gates"][0]["reason"]

    # 4. Missing `run_key` in resumed `session_state.json` -> MUST FAIL!
    root_no_r_rk, eq_no_r_rk = _build_gb3_gc4_fixture(tmp_path / "f2_missing_resumed_rk")
    (root_no_r_rk / "oof" / "resumed" / "session_state.json").write_text(
        json.dumps({"used_grant_ids": ["grant-oof-001", "grant-oof-002"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_no_r_rk = check_gb3_gc4.check_gb3_gc4(root_no_r_rk, mode="oof", equivalence_table_path=eq_no_r_rk)
    assert rep_no_r_rk["overall_passed"] is False
    assert "session_state_missing_run_key:resumed" in rep_no_r_rk["gates"][0]["reason"]


def test_cr_r5_f3_gc4_self_copy_missing_run_evidence_grants_and_run_key_fail(tmp_path: Path) -> None:
    """CR r5 F3: G-C4 enforces identical anti-self-copy / run-evidence checks as G-B3:
    copying `resumed/` into `uninterrupted/`, missing `run.json`/`session_state.json`, overlapping grants,
    2 grants on uninterrupted, mismatched resumed grants vs audit, and mismatched/missing `run_key` ALL FAIL.
    """
    # 1. Delete `full_fit/uninterrupted` and copy `full_fit/resumed` into it -> MUST FAIL!
    root_cp, eq_cp = _build_gb3_gc4_fixture(tmp_path / "f3_copy_resumed")
    shutil.rmtree(root_cp / "full_fit" / "uninterrupted")
    shutil.copytree(root_cp / "full_fit" / "resumed", root_cp / "full_fit" / "uninterrupted")
    rep_cp = check_gb3_gc4.check_gb3_gc4(root_cp, mode="full-fit", equivalence_table_path=eq_cp)
    assert rep_cp["overall_passed"] is False
    reason_cp = rep_cp["gates"][0]["reason"]
    assert "gc4_uninterrupted_grant_count_not_1:actual=2" in reason_cp
    assert "gc4_grant_overlap_uninterrupted_vs_resumed" in reason_cp

    # 2. Missing each of the 4 required run evidence files -> MUST FAIL!
    for rel_file, expected_err in (
        ("uninterrupted/run.json", "missing_file:uninterrupted_run_json"),
        ("uninterrupted/session_state.json", "missing_file:uninterrupted_session_state"),
        ("resumed/run.json", "missing_file:resumed_run_json"),
        ("resumed/session_state.json", "missing_file:resumed_session_state"),
    ):
        root_m, eq_m = _build_gb3_gc4_fixture(tmp_path / f"f3_miss_{rel_file.replace('/', '_')}")
        (root_m / "full_fit" / rel_file).unlink()
        rep_m = check_gb3_gc4.check_gb3_gc4(root_m, mode="full-fit", equivalence_table_path=eq_m)
        assert rep_m["overall_passed"] is False
        assert expected_err in rep_m["gates"][0]["reason"]

    # 3. Overlapping grant between uninterrupted and resumed -> MUST FAIL!
    root_ov, eq_ov = _build_gb3_gc4_fixture(tmp_path / "f3_overlap")
    (root_ov / "full_fit" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-ff-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_ov = check_gb3_gc4.check_gb3_gc4(root_ov, mode="full-fit", equivalence_table_path=eq_ov)
    assert rep_ov["overall_passed"] is False
    assert "gc4_grant_overlap_uninterrupted_vs_resumed" in rep_ov["gates"][0]["reason"]

    # 4. 2 distinct grants on uninterrupted reference -> MUST FAIL!
    root_2g, eq_2g = _build_gb3_gc4_fixture(tmp_path / "f3_two_grants")
    (root_2g / "full_fit" / "uninterrupted" / "session_state.json").write_text(
        json.dumps(
            {"run_key": DEFAULT_TEST_RUN_KEY, "used_grant_ids": ["grant-ff-ref-001", "grant-ff-ref-002"]},
            sort_keys=True,
        ),
        encoding="utf-8",
    )
    rep_2g = check_gb3_gc4.check_gb3_gc4(root_2g, mode="full-fit", equivalence_table_path=eq_2g)
    assert rep_2g["overall_passed"] is False
    assert "gc4_uninterrupted_grant_count_not_1:actual=2" in rep_2g["gates"][0]["reason"]

    # 5. Mismatched `run_key` between uninterrupted and resumed -> MUST FAIL!
    root_rk, eq_rk = _build_gb3_gc4_fixture(tmp_path / "f3_rk_mismatch")
    other_rk = "r33-ff-other-request-000000000000"
    u_run = json.loads((root_rk / "full_fit" / "uninterrupted" / "run.json").read_text(encoding="utf-8"))
    u_run["run_key"] = other_rk
    (root_rk / "full_fit" / "uninterrupted" / "run.json").write_text(json.dumps(u_run, sort_keys=True), encoding="utf-8")
    (root_rk / "full_fit" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"run_key": other_rk, "used_grant_ids": ["grant-ff-ref-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_rk = check_gb3_gc4.check_gb3_gc4(root_rk, mode="full-fit", equivalence_table_path=eq_rk)
    assert rep_rk["overall_passed"] is False
    assert "gc4_run_key_mismatch_uninterrupted_vs_resumed" in rep_rk["gates"][0]["reason"]

    # 6. Missing `run_key` in session_state.json -> MUST FAIL!
    root_nork, eq_nork = _build_gb3_gc4_fixture(tmp_path / "f3_missing_rk")
    (root_nork / "full_fit" / "uninterrupted" / "session_state.json").write_text(
        json.dumps({"used_grant_ids": ["grant-ff-ref-001"]}, sort_keys=True),
        encoding="utf-8",
    )
    rep_nork = check_gb3_gc4.check_gb3_gc4(root_nork, mode="full-fit", equivalence_table_path=eq_nork)
    assert rep_nork["overall_passed"] is False
    assert "session_state_missing_run_key:uninterrupted" in rep_nork["gates"][0]["reason"]


def test_gc4_f5_mutations_narrow_models_empty_e_list_and_perturbation_fail(tmp_path: Path) -> None:
    root, eq_path = _build_gb3_gc4_fixture(tmp_path)
    audit_path = root / "full_fit" / "resumed" / "resume_audit.json"

    # F5-9: G-C4 audit `models` shrunk to only `["LightGBM"]` -> MUST FAIL!
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    audit["models"] = ["LightGBM"]
    audit_path.write_text(json.dumps(audit), encoding="utf-8")
    rep_narrow = check_gb3_gc4.check_gb3_gc4(root, mode="full-fit", equivalence_table_path=eq_path)
    assert rep_narrow["overall_passed"] is False
    assert "gc4_audit_models_missing_live_roster" in rep_narrow["gates"][0]["reason"]

    # Also passing `--candidates LightGBM` directly on CLI -> MUST FAIL!
    rc_narrow_cli = check_gb3_gc4.main([
        "--input-dir", str(root / "full_fit"),
        "--mode", "full-fit",
        "--equivalence-table", str(eq_path),
        "--candidates", "LightGBM",
    ])
    assert rc_narrow_cli == 1

    # F5-10: G-C4 `e_grade_models: []` with 1e-8 error on TabM -> MUST FAIL!
    root2, eq2 = _build_gb3_gc4_fixture(tmp_path / "gc4_e")
    a2_path = root2 / "full_fit" / "resumed" / "resume_audit.json"
    a2 = json.loads(a2_path.read_text(encoding="utf-8"))
    a2["e_grade_models"] = []
    a2_path.write_text(json.dumps(a2), encoding="utf-8")
    tabm_file = root2 / "full_fit" / "resumed" / "TabM.json"
    doc = json.loads(tabm_file.read_text(encoding="utf-8"))
    doc["raw_scores"][0] = float(doc["raw_scores"][0]) + 1e-8
    tabm_file.write_text(json.dumps(doc), encoding="utf-8")
    rep_empty_e = check_gb3_gc4.check_gb3_gc4(root2, mode="full-fit", equivalence_table_path=eq2)
    assert rep_empty_e["overall_passed"] is False
    assert "empty_audit_e_grade_list_forbidden" in rep_empty_e["gates"][0]["reason"]

    # Remove empty e_grade_models -> C6 table STILL catches 1e-8 perturbation on TabM!
    a2.pop("e_grade_models")
    a2_path.write_text(json.dumps(a2), encoding="utf-8")
    rep_n = check_gb3_gc4.check_gb3_gc4(root2, mode="full-fit", equivalence_table_path=eq2)
    assert rep_n["overall_passed"] is False
    assert "e_grade_parity_failed" in rep_n["gates"][0]["reason"]

    # Large drift -> D grade -> MUST FAIL!
    doc["raw_scores"] = list(reversed(doc["raw_scores"]))
    tabm_file.write_text(json.dumps(doc), encoding="utf-8")
    rep_d = check_gb3_gc4.check_gb3_gc4(root2, mode="full-fit", equivalence_table_path=eq2)
    assert rep_d["overall_passed"] is False
    assert rep_d["gates"][0]["metrics"]["grade_D_count"] == 1

    # Missing file -> MUST FAIL!
    tabm_file.unlink()
    rep_missing = check_gb3_gc4.check_gb3_gc4(root2, mode="full-fit", equivalence_table_path=eq2)
    assert rep_missing["overall_passed"] is False
    assert "missing_full_fit_forward_files" in rep_missing["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# G-B4 & G-B5 (F7): CU cap stop overshoot guard + missing sessions_created fail-closed
# ---------------------------------------------------------------------------


def _build_gb4_gb5_fixture(tmp_path: Path) -> Path:
    root = tmp_path / "gb4_gb5"
    root.mkdir()
    head = live_head_sha()
    cu_doc = {
        "live_sha": head,
        "cohort_id": "c-rehearsal",
        "run_key": DEFAULT_TEST_RUN_KEY,
        "stage": "smoke",
        "stage_cu_cap": 1.0,
        "wall_s": 1400.0,  # 1400/3600 * 2.73 = 1.061667 CU >= 1.0 cap, <= 15.0 smoke SPEC cap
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
        "live_sha": head,
        "cohort_id": "c-rehearsal",
        "run_key": DEFAULT_TEST_RUN_KEY,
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
    assert by_gate["G-B4"]["metrics"]["spec_stage_cu_cap"] == 15.0
    assert by_gate["G-B4"]["metrics"]["remaining_sessions_after_stop"] == 0
    assert by_gate["G-B5"]["passed"] is True
    assert by_gate["G-B5"]["metrics"]["live_matrix_rejected_count"] == len(REQUIRED_GB5_NEGATIVE_CASES)
    assert by_gate["G-B5"]["metrics"]["sessions_created_on_negative"] == 0

    md_text = runbook_md.read_text(encoding="utf-8")
    assert "G-B4.1" in md_text and "G-B4.2" in md_text and "G-B5.1" in md_text


def test_gb4_f7_mutation_overshoot_40cu_exceeds_smoke_15cu_cap_fails(tmp_path: Path) -> None:
    root = _build_gb4_gb5_fixture(tmp_path)
    cu_path = root / "gb4_cu_cap.json"
    cu_doc = json.loads(cu_path.read_text(encoding="utf-8"))
    # F7: stage="smoke" (SPEC cap 15 CU), override cap=1 CU, actual stop spend=40 CU -> MUST FAIL!
    cu_doc["cu_balance_start"] = 100.0
    cu_doc["cu_balance_end"] = 60.0  # 40 CU burned!
    cu_path.write_text(json.dumps(cu_doc), encoding="utf-8")

    rep = check_gb4_gb5.check_gb4_gb5(root)
    by_gate = {g["gate"]: g for g in rep["gates"]}
    assert by_gate["G-B4"]["passed"] is False
    assert "cu_at_stop_exceeds_spec_stage_cap" in by_gate["G-B4"]["reason"]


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


def test_gb5_f7_mutation_missing_sessions_created_or_unrejected_case_fails(tmp_path: Path) -> None:
    root = _build_gb4_gb5_fixture(tmp_path)
    gb5_path = root / "gb5_auth_negative_evidence.json"

    # F7: Remove `sessions_created` from all negative cases -> MUST FAIL (never default to 0)!
    doc = json.loads(gb5_path.read_text(encoding="utf-8"))
    for case in doc["cases"].values():
        case.pop("sessions_created", None)
    gb5_path.write_text(json.dumps(doc), encoding="utf-8")
    rep_missing_field = check_gb4_gb5.check_gb4_gb5(root)
    by_gate_mf = {g["gate"]: g for g in rep_missing_field["gates"]}
    assert by_gate_mf["G-B5"]["passed"] is False
    assert "missing_sessions_created_field" in by_gate_mf["G-B5"]["reason"]

    # Mutation 2: reused_totp not rejected -> G-B5 FAIL!
    for case in doc["cases"].values():
        case["sessions_created"] = 0
    doc["cases"]["reused_totp"]["rejected"] = False
    gb5_path.write_text(json.dumps(doc), encoding="utf-8")
    rep1 = check_gb4_gb5.check_gb4_gb5(root)
    by_gate1 = {g["gate"]: g for g in rep1["gates"]}
    assert by_gate1["G-B5"]["passed"] is False
    assert "evidence_case_not_rejected:reused_totp" in by_gate1["G-B5"]["reason"]

    # Mutation 3: missing evidence file -> FAIL!
    gb5_path.unlink()
    rep2 = check_gb4_gb5.check_gb4_gb5(root)
    assert {g["gate"]: g for g in rep2["gates"]}["G-B5"]["passed"] is False


# ---------------------------------------------------------------------------
# Card #917 Item 2: G-B3 checks combined Shadow-B CU <= 150 and records in receipt
# ---------------------------------------------------------------------------


def test_card917_gb3_shadow_b_cu_150_guard_boundaries_and_fail_closed(tmp_path: Path) -> None:
    """Card #917 Item 2 on G-B3:
    - uninterrupted + resumed == 149.9 -> G-B3 PASS with CU totals recorded in metrics/details.
    - uninterrupted + resumed == 150.1 -> G-B3 FAIL (`gb3_shadow_b_cu_cap_exceeded`).
    - extra sibling shadow_b run pushing total to 150.1 -> G-B3 FAIL.
    - missing `cumulative_cu`, `{}` ledger, or open `active_session`/`pending_session` -> G-B3 FAIL.
    """
    # 1. 75.0 + 74.9 == 149.9 -> PASS!
    root_ok, eq_ok = _build_gb3_gc4_fixture(tmp_path / "gb3_149_9")
    for side, cu in (("uninterrupted", 75.0), ("resumed", 74.9)):
        sp = root_ok / "oof" / side / "session_state.json"
        sd = json.loads(sp.read_text(encoding="utf-8"))
        sd["cumulative_cu"] = cu
        sd["monthly_cu"] = {"2026-12": cu}
        sp.write_text(json.dumps(sd, sort_keys=True), encoding="utf-8")
    rep_ok = check_gb3_gc4.check_gb3_gc4(root_ok, mode="oof", equivalence_table_path=eq_ok, cu_month="2026-12")
    assert rep_ok["overall_passed"] is True
    m_ok = rep_ok["gates"][0]["metrics"]
    assert m_ok["uninterrupted_cu"] == 75.0
    assert m_ok["resumed_cu"] == 74.9
    assert m_ok["shadow_b_total_cu"] == 149.9
    assert m_ok["shadow_b_run_count"] == 2
    assert m_ok["shadow_b_cu_within_cap"] is True

    # 2. 75.1 + 75.0 == 150.1 -> FAIL!
    root_over, eq_over = _build_gb3_gc4_fixture(tmp_path / "gb3_150_1")
    for side, cu in (("uninterrupted", 75.1), ("resumed", 75.0)):
        sp = root_over / "oof" / side / "session_state.json"
        sd = json.loads(sp.read_text(encoding="utf-8"))
        sd["cumulative_cu"] = cu
        sd["monthly_cu"] = {"2026-12": cu}
        sp.write_text(json.dumps(sd, sort_keys=True), encoding="utf-8")
    rep_over = check_gb3_gc4.check_gb3_gc4(root_over, mode="oof", equivalence_table_path=eq_over, cu_month="2026-12")
    assert rep_over["overall_passed"] is False
    assert "gb3_shadow_b_cu_cap_exceeded" in rep_over["gates"][0]["reason"]
    assert rep_over["gates"][0]["metrics"]["shadow_b_total_cu"] == 150.1
    assert rep_over["gates"][0]["metrics"]["shadow_b_cu_within_cap"] is False

    # 3. Extra sibling shadow_b run pushing total 70 + 70 + 10.1 == 150.1 -> FAIL!
    root_sib, eq_sib = _build_gb3_gc4_fixture(tmp_path / "gb3_extra_sib")
    for side in ("uninterrupted", "resumed"):
        sp = root_sib / "oof" / side / "session_state.json"
        sd = json.loads(sp.read_text(encoding="utf-8"))
        sd["cumulative_cu"] = 70.0
        sd["monthly_cu"] = {"2026-12": 70.0}
        sp.write_text(json.dumps(sd, sort_keys=True), encoding="utf-8")
    extra_root = build_shadow_b_runs_root(
        tmp_path / "extra_sib_root",
        runs=[{"run_key": "r33-oof-aborted-01", "cumulative_cu": 10.1}],
        year_month="2026-12",
    )
    rep_sib = check_gb3_gc4.check_gb3_gc4(
        root_sib,
        mode="oof",
        equivalence_table_path=eq_sib,
        extra_shadow_b_runs_roots=[extra_root],
        cu_month="2026-12",
    )
    assert rep_sib["overall_passed"] is False
    assert "gb3_shadow_b_cu_cap_exceeded" in rep_sib["gates"][0]["reason"]

    # 4. Missing `cumulative_cu`, null `cumulative_cu`, open `active_session`, open `pending_session` -> ALL FAIL!
    for tag, mutator, expected_err in (
        ("missing_cu", lambda d: d.pop("cumulative_cu", None), "gb3_shadow_b_cu_missing_cumulative_cu"),
        ("null_cu", lambda d: d.__setitem__("cumulative_cu", None), "gb3_shadow_b_cu_missing_cumulative_cu"),
        ("open_active", lambda d: d.__setitem__("active_session", {"vm": "colab-1"}), "gb3_shadow_b_cu_session_open"),
        ("open_pending", lambda d: d.__setitem__("pending_session", {"grant_id": "g-open"}), "gb3_shadow_b_cu_session_open"),
    ):
        r_mut, eq_mut = _build_gb3_gc4_fixture(tmp_path / f"gb3_mut_{tag}")
        sp = r_mut / "oof" / "resumed" / "session_state.json"
        sd = json.loads(sp.read_text(encoding="utf-8"))
        mutator(sd)
        sp.write_text(json.dumps(sd, sort_keys=True), encoding="utf-8")
        rep_mut = check_gb3_gc4.check_gb3_gc4(r_mut, mode="oof", equivalence_table_path=eq_mut, cu_month="2026-12")
        assert rep_mut["overall_passed"] is False, f"G-B3 mutation {tag} must FAIL"
        assert expected_err in rep_mut["gates"][0]["reason"]


def test_card917_cr_r1_f3_gb3_infers_month_across_year_boundary_and_rejects_mixed_months(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 F3 + S4:
    - With wall clock mocked to 2027-01-05, running G-B3 WITHOUT `--cu-month` on 2026-12 rehearsal
      data infers `2026-12` from the two runs' own records and PASSES cleanly.
    - No absolute local path leaks into G-B3 `details.shadow_b_cu_check` (S4).
    - If `uninterrupted` is in `2026-12` and `resumed` is in `2027-01` without `--cu-month`,
      G-B3 FAILS with `gb3_shadow_b_cu_month_ambiguous`.
    """
    from datetime import datetime as real_datetime, timedelta, timezone

    class _FrozenJan2027Datetime(real_datetime):
        @classmethod
        def now(cls, tz=None):
            fixed = real_datetime(2027, 1, 5, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))
            return fixed.astimezone(tz) if tz is not None else fixed.replace(tzinfo=None)

    monkeypatch.setattr(shadow_b_cu_guard, "datetime", _FrozenJan2027Datetime)

    root, eq_path = _build_gb3_gc4_fixture(tmp_path / "gb3_jan2027")
    rep = check_gb3_gc4.check_gb3_gc4(root, mode="oof", equivalence_table_path=eq_path)
    assert rep["overall_passed"] is True, f"2026-12 data must verify in Jan 2027: {rep['gates'][0]['reason']}"
    gate = rep["gates"][0]
    assert gate["details"]["shadow_b_cu_check"]["year_month"] == "2026-12"
    assert gate["metrics"]["shadow_b_total_cu"] == 115.0
    assert str(tmp_path) not in json.dumps(gate["details"]["shadow_b_cu_check"]), (
        "S4: absolute local path must not leak into G-B3 receipt details"
    )

    # Mixed months across uninterrupted (2026-12) vs resumed (2027-01) without explicit --cu-month -> FAIL!
    res_state_p = root / "oof" / "resumed" / "session_state.json"
    res_state = json.loads(res_state_p.read_text(encoding="utf-8"))
    res_state["monthly_cu"] = {"2027-01": 60.0}
    res_state["updated_at"] = "2027-01-02T10:00:00+08:00"
    res_state_p.write_text(json.dumps(res_state, sort_keys=True), encoding="utf-8")

    rep_mixed = check_gb3_gc4.check_gb3_gc4(root, mode="oof", equivalence_table_path=eq_path)
    assert rep_mixed["overall_passed"] is False
    assert "gb3_shadow_b_cu_month_ambiguous" in rep_mixed["gates"][0]["reason"]
