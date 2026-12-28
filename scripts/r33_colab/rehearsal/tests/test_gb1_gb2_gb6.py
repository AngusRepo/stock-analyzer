"""Pass, fail, and mutation fixture tests for G-B1 (F4), G-B2 (S2), and G-B6 (F6 & S4)."""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import shutil

import numpy as np
import pytest

from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.rehearsal import check_gb1, check_gb2, check_gb6, gb6_upload_wrapper
from scripts.r33_colab.rehearsal.common import (
    EVIDENCE_INFERRED,
    EVIDENCE_VERIFIED,
    load_c4_fakes,
    load_live_roster,
)
from scripts.r33_colab.rehearsal.tests.conftest import (
    REPO_ROOT,
    build_rehearsal_oof_dir,
    build_shadow_b_runs_root,
    live_head_sha,
)
from scripts.r33_colab.verify_publish import cli as verify_publish_cli
from scripts.r33_colab.verify_publish.common import sha256_bytes


def _resign_manifest(fx: dict, manifest: dict) -> None:
    unsigned = {k: v for k, v in manifest.items() if k != "manifest_checksum"}
    manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    raw = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")
    m_path = fx["outbox_dir"] / fx["manifest_rel_path"]
    m_path.write_bytes(raw)
    fx["vm_manifest"]["files"][fx["manifest_rel_path"]]["sha256"] = sha256_bytes(raw)
    (fx["root"] / "vm_sha256_manifest.json").write_text(
        json.dumps(fx["vm_manifest"], sort_keys=True, indent=2), encoding="utf-8"
    )


# ---------------------------------------------------------------------------
# G-B1 (F4): Live roster x 7 count + 3-way live SHA check
# ---------------------------------------------------------------------------


def test_gb1_pass_live_roster_dynamic_count_and_3way_live_sha(tmp_path: Path) -> None:
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / "gb1_pass", producer_sha=head)
    roster = load_live_roster(REPO_ROOT)
    expected_total = len(roster["all_candidates"]) * 7

    out_json = tmp_path / "gb1_out.json"
    rc = check_gb1.main(["--input-dir", str(fx["root"]), "--live-sha", head, "--output", str(out_json)])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    assert rep["live_sha"] == head
    assert rep["cohort_id"] == fx["cohort_id"]
    assert rep["run_key"] == fx["run_meta"]["run_key"]
    gate = rep["gates"][0]
    assert gate["gate"] == "G-B1"
    assert gate["passed"] is True
    assert gate["metrics"]["live_sha"] == head
    assert gate["metrics"]["checkout_head_sha"] == head
    assert gate["metrics"]["artifact_producer_sha"] == head
    assert gate["metrics"]["roster_source"] == "live_import"
    assert gate["metrics"]["expected_candidate_count"] == len(roster["all_candidates"])
    assert gate["metrics"]["expected_artifact_count"] == expected_total
    assert gate["metrics"]["actual_artifact_count"] == expected_total
    assert gate["metrics"]["row_coverage_pct"] == 100.0
    assert gate["metrics"]["challengers_cancelled"] == 0
    assert gate["metrics"]["formal_lineage_verified"] is True


def test_gb1_f4_mutations_old_sha_missing_live_sha_and_checkout_mismatch_fail(tmp_path: Path) -> None:
    head = live_head_sha()
    old_sha = "f" * 40 if head != "f" * 40 else "e" * 40

    # F4 Mutation 1: CLI omits required `--live-sha` -> argparse exits non-zero!
    fx_ok = build_rehearsal_oof_dir(tmp_path / "gb1_req_sha", producer_sha=head)
    with pytest.raises(SystemExit) as exc_info:
        check_gb1.main(["--input-dir", str(fx_ok["root"])])
    assert exc_info.value.code != 0

    # F4 Mutation 2: Entire outbox produced with old SHA while --live-sha is checkout HEAD -> FAIL!
    fx_old = build_rehearsal_oof_dir(tmp_path / "gb1_old_outbox", producer_sha=old_sha)
    rep_old = check_gb1.check_gb1(fx_old["root"], live_sha=head)
    assert rep_old["overall_passed"] is False
    assert rep_old["gates"][0]["passed"] is False

    # F4 Mutation 3: Remove `expected_producer_sha` from run_meta.json on old-SHA outbox -> STILL FAILS!
    rm_path = fx_old["root"] / "run_meta.json"
    rm = json.loads(rm_path.read_text(encoding="utf-8"))
    rm.pop("expected_producer_sha", None)
    rm_path.write_text(json.dumps(rm, sort_keys=True), encoding="utf-8")
    rep_no_exp = check_gb1.check_gb1(fx_old["root"], live_sha=head)
    assert rep_no_exp["overall_passed"] is False

    # F4 Mutation 4: `--live-sha` matches old outbox SHA, but differs from current checkout HEAD -> FAIL!
    rep_head_mismatch = check_gb1.check_gb1(fx_old["root"], live_sha=old_sha)
    assert rep_head_mismatch["overall_passed"] is False
    assert "live_sha_mismatch_checkout_head" in rep_head_mismatch["gates"][0]["reason"]


def test_gb1_mutation_missing_artifact_and_cancelled_challenger_fail(tmp_path: Path) -> None:
    head = live_head_sha()
    # Mutation 1: delete one fold challenger npz -> FAIL
    fx1 = build_rehearsal_oof_dir(tmp_path / "gb1_missing_art", producer_sha=head)
    first_slot = sorted(fx1["manifest"]["windows"][0]["challenger_metrics"])[0]
    art_rel = fx1["manifest"]["windows"][0]["challenger_metrics"][first_slot]["oof_artifact"]
    (fx1["outbox_dir"] / art_rel).unlink()
    rep1 = check_gb1.check_gb1(fx1["root"], live_sha=head)
    assert rep1["overall_passed"] is False
    assert rep1["gates"][0]["passed"] is False

    # Mutation 2: mark challenger cancelled -> FAIL
    fx2 = build_rehearsal_oof_dir(tmp_path / "gb1_cancelled", producer_sha=head)
    m2 = fx2["manifest"]
    m2["windows"][0]["challenger_metrics"][first_slot]["status"] = "cancelled"
    m2["windows"][0]["challenger_metrics"][first_slot]["reason"] = "tail_cap_exceeded"
    _resign_manifest(fx2, m2)
    rep2 = check_gb1.check_gb1(fx2["root"], live_sha=head)
    assert rep2["overall_passed"] is False
    assert "verifier_rejected" in rep2["gates"][0]["reason"]


def test_gb1_fail_missing_dir_unreadable_json_and_unrecognized_candidate(tmp_path: Path) -> None:
    head = live_head_sha()
    # Missing directory -> FAIL
    rep_missing = check_gb1.check_gb1(tmp_path / "does_not_exist", live_sha=head)
    assert rep_missing["overall_passed"] is False

    # Corrupt JSON -> FAIL
    fx = build_rehearsal_oof_dir(tmp_path / "gb1_corrupt", producer_sha=head)
    (fx["root"] / "oof_request.json").write_text("{corrupt", encoding="utf-8")
    assert check_gb1.check_gb1(fx["root"], live_sha=head)["overall_passed"] is False

    # Unrecognized explicit candidate -> FAIL
    fx_unk = build_rehearsal_oof_dir(tmp_path / "gb1_unknown_cand", producer_sha=head)
    cand_file = tmp_path / "cands.json"
    cand_file.write_text(json.dumps(["LightGBM", "NonExistentModelXYZ"]), encoding="utf-8")
    rc = check_gb1.main(["--input-dir", str(fx_unk["root"]), "--live-sha", head, "--candidates-file", str(cand_file)])
    assert rc == 1


def test_gb1_candidate_list_parameterization_subset_passes_when_matching(tmp_path: Path) -> None:
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(
        tmp_path / "gb1_param",
        producer_sha=head,
        challenger_slots={"et_mkt16": "ExtraTrees_MKT16", "lgbm_noetf": "LightGBM_NOETF"},
    )
    expected = [*fx["families"], "ExtraTrees_MKT16", "LightGBM_NOETF"]
    cand_file = tmp_path / "candidates_subset.json"
    cand_file.write_text(json.dumps({"candidates": expected}), encoding="utf-8")

    out_json = tmp_path / "gb1_param_out.json"
    rc = check_gb1.main([
        "--input-dir", str(fx["root"]),
        "--live-sha", head,
        "--candidates-file", str(cand_file),
        "--output", str(out_json),
    ])
    assert rc == 0
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["gates"][0]["metrics"]["roster_source"] == "explicit_candidates"
    assert rep["gates"][0]["metrics"]["expected_artifact_count"] == len(expected) * 7


# ---------------------------------------------------------------------------
# G-B2 (S2): Controller dry_run shadow manifest read with FakeD1Client (0 writes)
# ---------------------------------------------------------------------------


def _prepare_gb2_shadow_dir(
    tmp_path: Path,
    *,
    shadow_prefix: str | None = "shadow/r33-20261224",
    include_sequence_manifest: bool = False,
) -> tuple[Path, dict]:
    fx = build_rehearsal_oof_dir(
        tmp_path / "src_oof",
        window_ids=(0, 1),
        include_sequence_manifest=include_sequence_manifest,
    )
    gb2_root = tmp_path / "gb2_input"
    shadow_dir = gb2_root / "shadow"
    for src_root in (fx["outbox_dir"], fx["staged_dir"]):
        for fp in src_root.rglob("*"):
            if not fp.is_file():
                continue
            rel = fp.relative_to(src_root)
            dst = shadow_dir / shadow_prefix / rel if shadow_prefix else shadow_dir / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(fp, dst)
    return gb2_root, fx


def test_gb2_s2_manifest_only_marked_inferred_and_strict_verified(tmp_path: Path) -> None:
    gb2_root, fx = _prepare_gb2_shadow_dir(tmp_path)
    out_json = tmp_path / "gb2_out.json"
    rc = check_gb2.main([
        "--input-dir", str(gb2_root),
        "--shadow-prefix", "shadow/r33-20261224",
        "--source-preflight-mode", "manifest-only",
        "--output", str(out_json),
    ])
    assert rc == 0
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    gate = rep["gates"][0]
    assert gate["gate"] == "G-B2"
    # S2: manifest-only MUST be marked inferred (【推論】), NEVER verified (【已證實】)!
    assert gate["evidence_level"] == EVIDENCE_INFERRED
    assert any("manifest-only" in note for note in rep["inferred_notes"])
    assert gate["metrics"]["index_rows"] == fx["total_family_rows"]
    assert gate["metrics"]["manifest_rows"] == fx["total_family_rows"]
    assert gate["metrics"]["d1_write_count"] == 0
    assert gate["metrics"]["declared_end_matches_physical"] is True


def test_gb2_mutation_corrupt_manifest_checksum_and_strict_missing_sequence_fail(tmp_path: Path) -> None:
    # Mutation 1: strict mode fails closed when sequence_manifest.json is missing (and keeps verified level).
    gb2_root, fx = _prepare_gb2_shadow_dir(tmp_path)
    rep_strict = check_gb2.check_gb2(
        gb2_root,
        shadow_prefix="shadow/r33-20261224",
        source_preflight_mode="strict",
    )
    assert rep_strict["overall_passed"] is False
    assert rep_strict["gates"][0]["evidence_level"] == EVIDENCE_VERIFIED

    # Mutation 2: tamper manifest_checksum -> controller load_verified_oof_manifest rejects!
    manifest_path = gb2_root / "shadow" / "shadow/r33-20261224" / fx["manifest_rel_path"]
    doc = json.loads(manifest_path.read_text(encoding="utf-8"))
    doc["manifest_checksum"] = "0" * 64
    manifest_path.write_text(json.dumps(doc, sort_keys=True), encoding="utf-8")
    rep_tampered = check_gb2.check_gb2(
        gb2_root,
        shadow_prefix="shadow/r33-20261224",
        source_preflight_mode="manifest-only",
    )
    assert rep_tampered["overall_passed"] is False

    # Mutation 3: missing requested candidate -> FAIL
    gb2_root2, _ = _prepare_gb2_shadow_dir(tmp_path / "case3")
    rep_missing_cand = check_gb2.check_gb2(
        gb2_root2,
        shadow_prefix="shadow/r33-20261224",
        candidates=["LightGBM", "UnknownFutureModel"],
        source_preflight_mode="manifest-only",
    )
    assert rep_missing_cand["overall_passed"] is False
    assert "missing_requested_candidates" in rep_missing_cand["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# G-B6 (F6 & S4): Idempotent re-upload & manifest strictly LAST
# ---------------------------------------------------------------------------


def _make_valid_gb6_logs(logs_dir: Path, *, shadow_prefix: str = "shadow/r33-test") -> tuple[dict, dict, list[str]]:
    logs_dir.mkdir(parents=True, exist_ok=True)
    prefix = f"{shadow_prefix.rstrip('/')}/" if shadow_prefix else ""
    planned = [
        f"{prefix}walk_forward/oof_cohorts/c1/w0/lightgbm.npz",
        f"{prefix}walk_forward/oof_cohorts/c1/w0/extratrees.npz",
        f"{prefix}walk_forward/oof_cohorts/c1/execution_receipt.json",
        f"{prefix}walk_forward/oof_cohorts/c1/manifest.json",
    ]
    rec = {
        "cohort_id": "c1",
        "producer_source_sha": live_head_sha(),
        "run_key": "rk-gb6",
        "manifest_checksum": "a" * 64,
        "file_sha256_map": {"w0/lightgbm.npz": "1" * 64, "w0/extratrees.npz": "2" * 64},
    }
    cu_check = {
        "stage": "shadow_b",
        "year_month": "2026-12",
        "cap_cu": 150.0,
        "total_cu": 115.0,
        "within_cap": True,
        "shadow_b_run_count": 2,
    }
    run1 = {
        "status": "interrupted",
        "dry_run": False,
        "interrupted": True,
        "shadow_b_cu_check": cu_check,
        "publish": {
            "run_mode": "oof",
            "dry_run": False,
            "shadow_prefix": shadow_prefix or None,
            "planned_targets": planned,
            "uploaded_targets": planned[:2],
            "skipped_identical_targets": [],
            "execution_receipt_target": planned[-2],
            "final_commit_target": planned[-1],
        },
        "execution_receipt": rec,
    }
    run2 = {
        "status": "ok",
        "dry_run": False,
        "interrupted": False,
        "shadow_b_cu_check": cu_check,
        "publish": {
            "run_mode": "oof",
            "dry_run": False,
            "shadow_prefix": shadow_prefix or None,
            "planned_targets": planned,
            "uploaded_targets": planned[2:],
            "skipped_identical_targets": planned[:2],
            "execution_receipt_target": planned[-2],
            "final_commit_target": planned[-1],
        },
        "execution_receipt": rec,
    }
    (logs_dir / "upload_run1.json").write_text(json.dumps(run1), encoding="utf-8")
    (logs_dir / "upload_run2.json").write_text(json.dumps(run2), encoding="utf-8")
    return run1, run2, planned


def test_gb6_f6_s4_auto_without_logs_fails_and_simulate_never_passes_gb6(tmp_path: Path) -> None:
    fx = build_rehearsal_oof_dir(tmp_path / "gb6_sim", window_ids=(0, 1), shadow_prefix="shadow/r33-test")

    # F6 Mutation 1: `auto` mode with ONLY outbox/ (no upload logs) MUST FAIL CLOSED!
    rep_auto = check_gb6.check_gb6(fx["root"], mode="auto")
    assert rep_auto["overall_passed"] is False
    assert "missing_gb6_upload_logs" in rep_auto["gates"][0]["reason"]

    # F6 + S4: `simulate` mode verifies remote sha256 against local plan (S4),
    #          but NEVER counts as G-B6 PASS (`passed=False`, `accepted_for_gb6=False`, `inferred`)!
    out_json = tmp_path / "gb6_sim_out.json"
    rc = check_gb6.main([
        "--input-dir", str(fx["root"]),
        "--mode", "simulate",
        "--interrupt-after", "3",
        "--output", str(out_json),
    ])
    assert rc == 1
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is False
    gate = rep["gates"][0]
    assert gate["gate"] == "G-B6"
    assert gate["passed"] is False
    assert gate["evidence_level"] == EVIDENCE_INFERRED
    assert gate["metrics"]["simulation_passed"] is True
    assert gate["metrics"]["accepted_for_gb6"] is False
    assert gate["metrics"]["remote_sha_mismatch_count"] == 0
    assert gate["metrics"]["pass1_uploaded_before_interrupt"] == 3
    assert gate["metrics"]["pass2_skipped_identical"] == 3
    assert gate["metrics"]["pass3_uploaded"] == 0
    assert gate["metrics"]["manifest_uploaded_last"] is True


def test_gb6_f3_real_wrapper_run1_and_run2_pass_with_cu_guard_and_auto_run_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """CR r2 F3 + Card #917 CR r1 F1/F2: BOTH Run 1 (interrupted) and Run 2 (complete) execute via
    `gb6_upload_wrapper` so both passes enforce Shadow-B <= 150 CU and `resolved_run_key` presence;
    G-B6 PASSES and auto-derives `run_key` when top-level `run_key` is stripped.
    """
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(
        tmp_path / "gb6_e2e_src",
        producer_sha=head,
        window_ids=(0, 1),
        shadow_prefix="shadow/r33-gb6-real",
    )
    expected_rk = derive_run_key(fx["cohort_id"], "oof", fx["run_meta"]["expected_request_sha256"])
    fx["run_meta"]["run_key"] = expected_rk
    (fx["root"] / "run_meta.json").write_text(json.dumps(fx["run_meta"], sort_keys=True), encoding="utf-8")

    logs_dir = tmp_path / "gb6_real_logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    _, FakeBucket = load_c4_fakes(REPO_ROOT)
    shared_bucket = FakeBucket()

    # Run 1: Real `gb6_upload_wrapper` with `--upload` + rehearsal `--shadow-prefix` + settled Shadow-B runs_root.
    cu_runs_root = build_shadow_b_runs_root(
        tmp_path / "gb6_cu_runs",
        runs=[{"run_key": expected_rk, "cumulative_cu": 60.0}],
        year_month="2026-12",
    )
    common_wrapper_args = [
        "--mode", "oof",
        "--outbox", str(fx["outbox_dir"]),
        "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
        "--request-json", str(fx["root"] / "oof_request.json"),
        "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
        "--code-tar-commit-sha", head,
        "--run-meta-json", str(fx["root"] / "run_meta.json"),
        "--staged-inputs", str(fx["staged_dir"]),
        "--runs-root", str(cu_runs_root),
        "--cu-month", "2026-12",
        "--upload",
        "--shadow-prefix", "shadow/r33-gb6-real",
    ]
    rc1 = gb6_upload_wrapper.main(
        [*common_wrapper_args, "--interrupt-after", "3", "--output-log", str(logs_dir / "upload_run1.json")],
        injected_bucket=shared_bucket,
    )
    capsys.readouterr()
    assert rc1 == 2
    run1_doc = json.loads((logs_dir / "upload_run1.json").read_text(encoding="utf-8"))
    assert run1_doc["status"] == "interrupted"
    assert run1_doc["shadow_b_cu_check"]["within_cap"] is True
    assert run1_doc["shadow_b_cu_check"]["total_cu"] == 60.0
    assert run1_doc["publish"]["uploaded_count"] == 3
    assert run1_doc["publish"]["final_commit_target"] not in run1_doc["publish"]["uploaded_targets"]
    assert len(shared_bucket.store) == 3

    # Run 2 (CR r1 F1): Real `gb6_upload_wrapper` WITHOUT `--interrupt-after` resumes against the EXACT same bucket!
    rc2 = gb6_upload_wrapper.main(
        [*common_wrapper_args, "--output-log", str(logs_dir / "upload_run2.json")],
        injected_bucket=shared_bucket,
    )
    capsys.readouterr()
    assert rc2 == 0
    run2_doc = json.loads((logs_dir / "upload_run2.json").read_text(encoding="utf-8"))
    assert run2_doc["status"] == "ok"
    assert run2_doc["shadow_b_cu_check"]["within_cap"] is True
    assert run2_doc["shadow_b_cu_check"]["total_cu"] == 60.0
    assert run2_doc["publish"]["skipped_identical_count"] == 3
    assert run2_doc["publish"]["uploaded_count"] == run2_doc["publish"]["planned_count"] - 3
    # Verify real C5 receipt omits `run_key`, so check_gb6 MUST derive it automatically when top-level `run_key` is absent!
    assert "run_key" not in run2_doc["execution_receipt"]

    # Feed REAL Run 1 + REAL Run 2 logs to `check_gb6.main` WITHOUT `--run-key`:
    out_json = tmp_path / "gb6_real_out.json"
    rc_gate = check_gb6.main(["--input-dir", str(logs_dir), "--output", str(out_json)])
    assert rc_gate == 0
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    assert rep["live_sha"] == head
    assert rep["cohort_id"] == fx["cohort_id"]
    assert rep["run_key"] == expected_rk
    assert rep["gates"][0]["metrics"]["run1_shadow_b_total_cu"] == 60.0
    assert rep["gates"][0]["metrics"]["run2_shadow_b_total_cu"] == 60.0

    # Strip top-level `run_key` from BOTH logs -> check_gb6 STILL derives real `r33-oof-...` from receipt!
    for fname, doc in (("upload_run1.json", run1_doc), ("upload_run2.json", run2_doc)):
        stripped = dict(doc)
        stripped.pop("run_key", None)
        (logs_dir / fname).write_text(json.dumps(stripped), encoding="utf-8")
    rep_derived = check_gb6.check_gb6(logs_dir, mode="auto")
    assert rep_derived["overall_passed"] is True
    assert rep_derived["run_key"] == expected_rk
    assert rep_derived["run_key"].startswith("r33-oof-")

    # S1: Full-fit receipt using real `terminal_payload_checksum` field is accepted by `_extract_receipt_checksum`.
    assert check_gb6._extract_receipt_checksum({"terminal_payload_checksum": "ab" * 32}, "full_fit") == "ab" * 32


def test_gb6_f6_logs_pass_and_all_no_interruption_mutations_fail(tmp_path: Path) -> None:
    logs_dir = tmp_path / "gb6_logs"
    run1, run2, planned = _make_valid_gb6_logs(logs_dir)

    rep_ok = check_gb6.check_gb6(logs_dir, mode="auto")
    assert rep_ok["overall_passed"] is True
    assert rep_ok["gates"][0]["metrics"]["accepted_for_gb6"] is True

    # F6 Mutation 1: Run 1 was dry_run=True, Run 2 was first live upload -> MUST FAIL!
    d1 = tmp_path / "mut_dry1"
    r1, r2, _ = _make_valid_gb6_logs(d1)
    r1["publish"]["dry_run"] = True
    r1["publish"]["uploaded_targets"] = []
    r2["publish"]["uploaded_targets"] = list(planned)
    r2["publish"]["skipped_identical_targets"] = []
    (d1 / "upload_run1.json").write_text(json.dumps(r1), encoding="utf-8")
    (d1 / "upload_run2.json").write_text(json.dumps(r2), encoding="utf-8")
    rep_dry = check_gb6.check_gb6(d1, mode="logs")
    assert rep_dry["overall_passed"] is False
    assert "run1_must_be_live_upload_not_dry_run" in rep_dry["gates"][0]["reason"]

    # F6 Mutation 2: Run 1 already uploaded ALL targets including manifest (no interruption) -> MUST FAIL!
    d2 = tmp_path / "mut_full1"
    r1, r2, _ = _make_valid_gb6_logs(d2)
    r1["publish"]["uploaded_targets"] = list(planned)
    r2["publish"]["uploaded_targets"] = []
    r2["publish"]["skipped_identical_targets"] = list(planned)
    (d2 / "upload_run1.json").write_text(json.dumps(r1), encoding="utf-8")
    (d2 / "upload_run2.json").write_text(json.dumps(r2), encoding="utf-8")
    rep_full1 = check_gb6.check_gb6(d2, mode="logs")
    assert rep_full1["overall_passed"] is False
    assert "run1_already_uploaded_commit_no_interruption" in rep_full1["gates"][0]["reason"]

    # F6 Mutation 3: Both logs missing execution_receipt -> MUST FAIL!
    d3 = tmp_path / "mut_no_rec"
    r1, r2, _ = _make_valid_gb6_logs(d3)
    r1.pop("execution_receipt")
    r2.pop("execution_receipt")
    (d3 / "upload_run1.json").write_text(json.dumps(r1), encoding="utf-8")
    (d3 / "upload_run2.json").write_text(json.dumps(r2), encoding="utf-8")
    rep_norec = check_gb6.check_gb6(d3, mode="logs")
    assert rep_norec["overall_passed"] is False
    assert "run1_missing_execution_receipt" in rep_norec["gates"][0]["reason"]

    # Mutation 4: manifest uploaded BEFORE execution_receipt -> MUST FAIL!
    bad_run2 = json.loads(json.dumps(run2))
    bad_run2["publish"]["uploaded_targets"] = [planned[-1], planned[-2]]
    (logs_dir / "upload_run2.json").write_text(json.dumps(bad_run2), encoding="utf-8")
    rep_bad = check_gb6.check_gb6(logs_dir, mode="logs")
    assert rep_bad["overall_passed"] is False
    assert "manifest_not_last_in_actual_upload_order" in rep_bad["gates"][0]["reason"]

    # Mutation 5: missing upload_run2.json -> FAIL
    (logs_dir / "upload_run2.json").unlink()
    assert check_gb6.check_gb6(logs_dir, mode="logs")["overall_passed"] is False


# ---------------------------------------------------------------------------
# CR r4 F2 & F3: gb6_upload_wrapper dry-run default, rehearsal prefix guard, conflict status=rejected
# ---------------------------------------------------------------------------


def test_cr_r4_f2_wrapper_dry_run_default_prefix_guard_and_check_gb6_prod_path_fail(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r4 F2: Without `--upload`, 0 writes & `dry_run: true`; `--upload` without/wrong prefix rejected BEFORE bucket open;
    production-path logs MUST FAIL `check_gb6`.
    """
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / "f2_src", producer_sha=head, window_ids=(0, 1))
    _, FakeBucket = load_c4_fakes(REPO_ROOT)

    base_args = [
        "--mode", "oof",
        "--outbox", str(fx["outbox_dir"]),
        "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
        "--request-json", str(fx["root"] / "oof_request.json"),
        "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
        "--code-tar-commit-sha", head,
        "--run-meta-json", str(fx["root"] / "run_meta.json"),
        "--staged-inputs", str(fx["staged_dir"]),
    ]

    # 1. No `--upload` flag -> dry-run default: 0 writes to bucket, log marks `dry_run: true`!
    dry_bucket = FakeBucket()
    dry_log = tmp_path / "dry.json"
    rc_dry = gb6_upload_wrapper.main(
        [*base_args, "--output-log", str(dry_log)],
        injected_bucket=dry_bucket,
    )
    capsys.readouterr()
    assert rc_dry == 0
    assert len(dry_bucket.store) == 0, "Default dry-run MUST write 0 objects!"
    dry_doc = json.loads(dry_log.read_text(encoding="utf-8"))
    assert dry_doc["dry_run"] is True
    assert dry_doc["publish"]["dry_run"] is True
    assert dry_doc["publish"]["uploaded_count"] == 0

    # 2. `--upload` with missing, empty, or wrong prefix -> rejected BEFORE open_gcs_bucket!
    bucket_open_calls: list[str] = []
    monkeypatch.setattr(
        gb6_upload_wrapper,
        "open_gcs_bucket",
        lambda name: bucket_open_calls.append(name) or FakeBucket(),
    )
    for tag, bad_prefix_args in (
        ("missing_prefix", []),
        ("empty_prefix", ["--shadow-prefix", ""]),
        ("prod_prefix", ["--shadow-prefix", "universal/prod"]),
        ("wrong_shadow", ["--shadow-prefix", "shadow/prod-leak"]),
        ("bare_r33_dash", ["--shadow-prefix", "shadow/r33-"]),
    ):
        bkt = FakeBucket()
        out_log = tmp_path / f"bad_{tag}.json"
        rc_bad = gb6_upload_wrapper.main(
            [*base_args, "--upload", *bad_prefix_args, "--output-log", str(out_log)],
            injected_bucket=bkt,
        )
        captured = capsys.readouterr()
        assert rc_bad == 1, f"{tag} must be rejected"
        assert len(bkt.store) == 0, f"{tag} must write 0 objects"
        assert not out_log.exists(), f"{tag} must fail before upload/log write"
        assert "rehearsal_shadow_prefix" in captured.err
    assert bucket_open_calls == [], "Prefix validation MUST reject BEFORE open_gcs_bucket!"

    # 3. Production-path logs (no shadow/r33- prefix) MUST FAIL `check_gb6`!
    prod_logs = tmp_path / "prod_path_logs"
    _make_valid_gb6_logs(prod_logs, shadow_prefix="")
    rep_prod = check_gb6.check_gb6(prod_logs, mode="logs")
    assert rep_prod["overall_passed"] is False
    assert "target_outside_rehearsal_shadow_prefix" in rep_prod["gates"][0]["reason"]

    # Non-rehearsal shadow prefix (`shadow/other`) MUST ALSO FAIL `check_gb6`!
    other_logs = tmp_path / "other_shadow_logs"
    _make_valid_gb6_logs(other_logs, shadow_prefix="shadow/other")
    rep_other = check_gb6.check_gb6(other_logs, mode="logs")
    assert rep_other["overall_passed"] is False
    assert "target_outside_rehearsal_shadow_prefix" in rep_other["gates"][0]["reason"]


def test_cr_r4_f3_wrapper_conflict_records_rejected_and_check_gb6_requires_status(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """CR r4 F3: Remote write-once content conflict writes `status: 'rejected'` + `error_code` (NEVER 'ok');
    `check_gb6` requires Run 1 `status == 'interrupted'` and Run 2 `status == 'ok'`.
    """
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / "f3_src", producer_sha=head, window_ids=(0, 1))
    _, FakeBucket = load_c4_fakes(REPO_ROOT)
    conflict_bucket = FakeBucket()

    # Pre-seed the 3rd planned object in remote bucket with conflicting bytes!
    first_npz = sorted((fx["outbox_dir"]).rglob("*.npz"))[2]
    rel_npz = first_npz.relative_to(fx["outbox_dir"]).as_posix()
    conflict_bucket.store[f"shadow/r33-f3/{rel_npz}"] = b"conflicting-remote-bytes"

    conflict_log = tmp_path / "conflict_run1.json"
    cu_runs_root = build_shadow_b_runs_root(
        tmp_path / "f3_cu_runs",
        runs=[{"run_key": fx["run_meta"]["run_key"], "cumulative_cu": 50.0}],
        year_month="2026-12",
    )
    rc = gb6_upload_wrapper.main(
        [
            "--mode", "oof",
            "--outbox", str(fx["outbox_dir"]),
            "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
            "--request-json", str(fx["root"] / "oof_request.json"),
            "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
            "--code-tar-commit-sha", head,
            "--run-meta-json", str(fx["root"] / "run_meta.json"),
            "--staged-inputs", str(fx["staged_dir"]),
            "--runs-root", str(cu_runs_root),
            "--cu-month", "2026-12",
            "--upload",
            "--shadow-prefix", "shadow/r33-f3",
            "--output-log", str(conflict_log),
        ],
        injected_bucket=conflict_bucket,
    )
    captured = capsys.readouterr()
    assert rc == 1
    assert "gcs_write_once_sha256_conflict" in captured.err
    log_doc = json.loads(conflict_log.read_text(encoding="utf-8"))
    assert log_doc["status"] == "rejected"
    assert log_doc["interrupted"] is False
    assert log_doc["error_code"] == "gcs_write_once_sha256_conflict"

    # check_gb6 MUST reject Run 1 with status="rejected" or status="ok", and Run 2 with status!="ok"!
    d_r1_rej = tmp_path / "gb6_r1_rej"
    r1, r2, _ = _make_valid_gb6_logs(d_r1_rej)
    r1["status"] = "rejected"
    r1["interrupted"] = False
    (d_r1_rej / "upload_run1.json").write_text(json.dumps(r1), encoding="utf-8")
    rep_r1_rej = check_gb6.check_gb6(d_r1_rej, mode="logs")
    assert rep_r1_rej["overall_passed"] is False
    assert "run1_status_not_interrupted" in rep_r1_rej["gates"][0]["reason"]

    d_r1_ok = tmp_path / "gb6_r1_ok"
    r1, r2, _ = _make_valid_gb6_logs(d_r1_ok)
    r1["status"] = "ok"
    r1["interrupted"] = False
    (d_r1_ok / "upload_run1.json").write_text(json.dumps(r1), encoding="utf-8")
    rep_r1_ok = check_gb6.check_gb6(d_r1_ok, mode="logs")
    assert rep_r1_ok["overall_passed"] is False
    assert "run1_status_not_interrupted" in rep_r1_ok["gates"][0]["reason"]

    d_r2_bad = tmp_path / "gb6_r2_bad"
    r1, r2, _ = _make_valid_gb6_logs(d_r2_bad)
    r2["status"] = "rejected"
    (d_r2_bad / "upload_run2.json").write_text(json.dumps(r2), encoding="utf-8")
    rep_r2_bad = check_gb6.check_gb6(d_r2_bad, mode="logs")
    assert rep_r2_bad["overall_passed"] is False
    assert "run2_status_not_ok" in rep_r2_bad["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# CR r4 F4: G-B1 NaN arrays (raw/rank/targets x 1-cell/whole-col) & missing expected_request_sha256
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field_name", ["raw_scores", "rank_scores", "targets"])
@pytest.mark.parametrize("scope", ["single_cell", "whole_column"])
def test_cr_r4_f4_gb1_nan_in_oof_npz_fails_even_after_resigning(
    tmp_path: Path,
    field_name: str,
    scope: str,
) -> None:
    """CR r4 F4: Replacing 1 cell or whole column of raw_scores/rank_scores/targets with NaN and re-signing MUST FAIL G-B1."""
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / f"gb1_nan_{field_name}_{scope}", producer_sha=head)
    target_rel = fx["manifest"]["windows"][3]["model_metrics"]["LightGBM"]["oof_artifact"]
    target_path = fx["outbox_dir"] / target_rel

    with np.load(target_path, allow_pickle=False) as loaded:
        arrays = {k: loaded[k].copy() for k in loaded.files}
    arr = arrays[field_name].astype(np.float64)
    if scope == "single_cell":
        arr[0] = np.nan
    else:
        arr[:] = np.nan
    arrays[field_name] = arr
    buf = io.BytesIO()
    np.savez_compressed(buf, **arrays)
    mutated_bytes = buf.getvalue()
    target_path.write_bytes(mutated_bytes)

    new_sha = sha256_bytes(mutated_bytes)
    fx["manifest"]["windows"][3]["model_metrics"]["LightGBM"]["artifact_checksum"] = new_sha
    fx["vm_manifest"]["files"][target_rel]["sha256"] = new_sha
    _resign_manifest(fx, fx["manifest"])

    rep = check_gb1.check_gb1(fx["root"], live_sha=head)
    assert rep["overall_passed"] is False
    assert "non_finite_oof_arrays" in rep["gates"][0]["reason"]


def test_cr_r4_f4_gb1_missing_expected_request_sha256_in_run_meta_fails(tmp_path: Path) -> None:
    """CR r4 F4: Removing `expected_request_sha256` from `run_meta.json` MUST FAIL (never fallback to `oof_request.json`)."""
    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / "gb1_no_req_sha", producer_sha=head)
    rm_path = fx["root"] / "run_meta.json"
    rm = json.loads(rm_path.read_text(encoding="utf-8"))
    rm.pop("expected_request_sha256")
    rm_path.write_text(json.dumps(rm, sort_keys=True), encoding="utf-8")

    # Verify oof_request.json STILL has its own request_sha256, proving no self-comparison fallback occurred!
    oof_req = json.loads((fx["root"] / "oof_request.json").read_text(encoding="utf-8"))
    assert oof_req.get("request_sha256")

    rep = check_gb1.check_gb1(fx["root"], live_sha=head)
    assert rep["overall_passed"] is False
    assert "missing_run_meta_field:expected_request_sha256" in rep["gates"][0]["reason"]


# ---------------------------------------------------------------------------
# Card #917 Item 2: Pre-publish Shadow-B monthly CU sum <= 150 fail-closed guard
# ---------------------------------------------------------------------------


def test_card917_prepublish_shadow_b_cu_150_guard_boundaries_and_fail_closed(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Card #917 Item 2:
    - Two same-month `shadow_b` runs summing 150.1 -> refuse publish (0 bucket opens, 0 GCS writes).
    - Two same-month `shadow_b` runs summing 149.9 (and 150.0 exact) -> allow publish.
    - Missing `--runs-root`, missing ledger, `{}` ledger, null/missing/invalid `cumulative_cu`,
      open sibling run (`active_session`, `pending_session`, `status=running`, held runner lock),
      or duplicate root -> ALL refuse publish with 0 GCS writes.
    - Non-`shadow_b` stage (`shadow_a`) and other calendar month (`2026-11`) do NOT inflate `2026-12` `shadow_b` sum.
    """
    import fcntl
    import os

    head = live_head_sha()
    fx = build_rehearsal_oof_dir(tmp_path / "c917_src", producer_sha=head, window_ids=(0, 1))
    _, FakeBucket = load_c4_fakes(REPO_ROOT)

    base_args = [
        "--mode", "oof",
        "--outbox", str(fx["outbox_dir"]),
        "--vm-sha-manifest", str(fx["root"] / "vm_sha256_manifest.json"),
        "--request-json", str(fx["root"] / "oof_request.json"),
        "--expected-request-sha256", fx["run_meta"]["expected_request_sha256"],
        "--code-tar-commit-sha", head,
        "--run-meta-json", str(fx["root"] / "run_meta.json"),
        "--staged-inputs", str(fx["staged_dir"]),
        "--cu-month", "2026-12",
        "--upload",
        "--shadow-prefix", "shadow/r33-c917",
    ]

    bucket_open_calls: list[str] = []
    monkeypatch.setattr(
        gb6_upload_wrapper,
        "open_gcs_bucket",
        lambda name: bucket_open_calls.append(name) or FakeBucket(),
    )

    pub_rk = fx["run_meta"]["run_key"]

    # 1. Two same-month shadow_b runs across primary + sibling runs_root summing 150.1 -> REFUSE (0 writes)!
    r_over_a = build_shadow_b_runs_root(tmp_path / "over_a", runs=[{"run_key": pub_rk, "cumulative_cu": 75.1}])
    r_over_b = build_shadow_b_runs_root(tmp_path / "over_b", runs=[{"run_key": pub_rk, "cumulative_cu": 75.0}])
    bkt_over = FakeBucket()
    log_over = tmp_path / "log_over.json"
    rc_over = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_over_a), "--sibling-runs-root", str(r_over_b), "--output-log", str(log_over)],
        injected_bucket=bkt_over,
    )
    cap_over = capsys.readouterr()
    assert rc_over == 1
    assert "shadow_b_cu_cap_exceeded" in cap_over.err
    assert len(bkt_over.store) == 0, "150.1 CU MUST perform 0 GCS writes!"
    assert not log_over.exists()

    # 2. Two same-month shadow_b runs summing 149.9 -> ALLOW publish! (Also assert S4: no absolute path leaked!)
    r_ok_a = build_shadow_b_runs_root(tmp_path / "ok_a", runs=[{"run_key": pub_rk, "cumulative_cu": 75.0}])
    r_ok_b = build_shadow_b_runs_root(tmp_path / "ok_b", runs=[{"run_key": pub_rk, "cumulative_cu": 74.9}])
    bkt_ok = FakeBucket()
    log_ok = tmp_path / "log_ok.json"
    rc_ok = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_ok_b), "--output-log", str(log_ok)],
        injected_bucket=bkt_ok,
    )
    capsys.readouterr()
    assert rc_ok == 0
    assert len(bkt_ok.store) > 0
    raw_ok_text = log_ok.read_text(encoding="utf-8")
    assert str(tmp_path) not in raw_ok_text, "S4: absolute local path must not leak into upload log"
    ok_doc = json.loads(raw_ok_text)
    assert ok_doc["shadow_b_cu_check"]["total_cu"] == 149.9
    assert ok_doc["shadow_b_cu_check"]["within_cap"] is True
    assert ok_doc["shadow_b_cu_check"]["shadow_b_run_count"] == 2

    # 3. Exact boundary 150.0 (75.1 + 74.9) + same-month shadow_a (80 CU) + prior-month 2026-11 shadow_b (90 CU) -> ALLOW!
    r_exact_a = build_shadow_b_runs_root(
        tmp_path / "exact_a",
        runs=[
            {"run_key": pub_rk, "cumulative_cu": 75.1, "stage": "shadow_b"},
            {"run_key": "r33-oof-sa-1", "cumulative_cu": 80.0, "stage": "shadow_a"},
        ],
    )
    r_exact_b = build_shadow_b_runs_root(
        tmp_path / "exact_b",
        runs=[
            {"run_key": "r33-oof-sb-2", "cumulative_cu": 74.9, "stage": "shadow_b"},
            {
                "run_key": "r33-oof-sb-nov",
                "cumulative_cu": 90.0,
                "stage": "shadow_b",
                "created_at": "2026-11-28T09:00:00+08:00",
                "updated_at": "2026-11-28T11:00:00+08:00",
            },
        ],
    )
    bkt_exact = FakeBucket()
    log_exact = tmp_path / "log_exact.json"
    rc_exact = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_exact_a), "--sibling-runs-root", str(r_exact_b), "--output-log", str(log_exact)],
        injected_bucket=bkt_exact,
    )
    capsys.readouterr()
    assert rc_exact == 0
    exact_doc = json.loads(log_exact.read_text(encoding="utf-8"))
    assert exact_doc["shadow_b_cu_check"]["total_cu"] == 150.0
    assert exact_doc["shadow_b_cu_check"]["shadow_b_run_count"] == 2
    assert exact_doc["shadow_b_cu_check"]["skipped_other_stage_count"] == 1
    assert exact_doc["shadow_b_cu_check"]["skipped_other_month_count"] == 1

    # 3b. CR r1 F4 #4: Multi-month `monthly_cu` summation path (150.1 -> REFUSE; 149.9 -> ALLOW)!
    #     Mutating `monthly_cu` summation to 0 immediately turns this test RED!
    r_mm_over_a = build_shadow_b_runs_root(
        tmp_path / "mm_over_a",
        runs=[{"run_key": pub_rk, "cumulative_cu": 155.1, "monthly_cu": {"2026-11": 80.0, "2026-12": 75.1}}],
    )
    r_mm_over_b = build_shadow_b_runs_root(
        tmp_path / "mm_over_b",
        runs=[{"run_key": "r33-oof-sb-mm2", "cumulative_cu": 75.0, "monthly_cu": {"2026-12": 75.0}}],
    )
    bkt_mm_over = FakeBucket()
    rc_mm_over = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_mm_over_a), "--sibling-runs-root", str(r_mm_over_b), "--output-log", str(tmp_path / "mm_over.json")],
        injected_bucket=bkt_mm_over,
    )
    cap_mm_over = capsys.readouterr()
    assert rc_mm_over == 1
    assert "shadow_b_cu_cap_exceeded" in cap_mm_over.err
    assert len(bkt_mm_over.store) == 0

    r_mm_ok_a = build_shadow_b_runs_root(
        tmp_path / "mm_ok_a",
        runs=[{"run_key": pub_rk, "cumulative_cu": 154.9, "monthly_cu": {"2026-11": 80.0, "2026-12": 74.9}}],
    )
    bkt_mm_ok = FakeBucket()
    log_mm_ok = tmp_path / "mm_ok.json"
    rc_mm_ok = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_mm_ok_a), "--sibling-runs-root", str(r_mm_over_b), "--output-log", str(log_mm_ok)],
        injected_bucket=bkt_mm_ok,
    )
    capsys.readouterr()
    assert rc_mm_ok == 0
    assert json.loads(log_mm_ok.read_text(encoding="utf-8"))["shadow_b_cu_check"]["total_cu"] == 149.9

    # 3c. CR r1 F2: Ledger containing ONLY an unrelated run_key (1.0 CU) -> REFUSE OOF publish (0 writes)!
    r_unrelated = build_shadow_b_runs_root(
        tmp_path / "unrelated_only",
        runs=[{"run_key": "r33-oof-totally-other-run", "cumulative_cu": 1.0}],
    )
    bkt_unrel = FakeBucket()
    log_unrel = tmp_path / "log_unrelated.json"
    rc_unrel = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_unrelated), "--output-log", str(log_unrel)],
        injected_bucket=bkt_unrel,
    )
    cap_unrel = capsys.readouterr()
    assert rc_unrel == 1
    assert "shadow_b_cu_published_run_missing" in cap_unrel.err
    assert len(bkt_unrel.store) == 0
    assert not log_unrel.exists()

    # 3d. CR r1 F1: Two-pass G-B6 where CU flips to 150.1 between Run 1 and Run 2 -> Run 2 REFUSES, commit NOT written!
    r_mid_a = build_shadow_b_runs_root(tmp_path / "mid_a", runs=[{"run_key": pub_rk, "cumulative_cu": 70.0}])
    r_mid_b = build_shadow_b_runs_root(tmp_path / "mid_b", runs=[{"run_key": "r33-oof-mid-b", "cumulative_cu": 60.0}])
    bkt_mid = FakeBucket()
    log_mid1 = tmp_path / "mid_run1.json"
    log_mid2 = tmp_path / "mid_run2.json"
    rc_mid1 = gb6_upload_wrapper.main(
        [
            *base_args,
            "--runs-root", str(r_mid_a),
            "--sibling-runs-root", str(r_mid_b),
            "--interrupt-after", "3",
            "--output-log", str(log_mid1),
        ],
        injected_bucket=bkt_mid,
    )
    capsys.readouterr()
    assert rc_mid1 == 2
    mid1_doc = json.loads(log_mid1.read_text(encoding="utf-8"))
    final_commit = mid1_doc["publish"]["final_commit_target"]
    assert len(bkt_mid.store) == 3 and final_commit not in bkt_mid.store

    # Mutate sibling ledger to 80.1 -> combined 70.0 + 80.1 == 150.1 before Run 2!
    sb_state_p = r_mid_b / "r33-oof-mid-b" / "session_state.json"
    sb_doc = json.loads(sb_state_p.read_text(encoding="utf-8"))
    sb_doc["cumulative_cu"] = 80.1
    sb_doc["monthly_cu"] = {"2026-12": 80.1}
    sb_state_p.write_text(json.dumps(sb_doc, sort_keys=True), encoding="utf-8")

    rc_mid2 = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_mid_a), "--sibling-runs-root", str(r_mid_b), "--output-log", str(log_mid2)],
        injected_bucket=bkt_mid,
    )
    cap_mid2 = capsys.readouterr()
    assert rc_mid2 == 1
    assert "shadow_b_cu_cap_exceeded" in cap_mid2.err
    assert len(bkt_mid.store) == 3, "Run 2 over-cap MUST NOT write any additional objects!"
    assert final_commit not in bkt_mid.store, "Commit manifest.json MUST NOT be written!"
    assert not log_mid2.exists()

    # 3e. CR r1 F1 on check_gb6: missing `shadow_b_cu_check` on Run 2 (or Run 1) or `total_cu > 150` -> G-B6 FAIL!
    for tag, mutator, expected_reason in (
        ("run2_no_cu", lambda r1, r2: r2.pop("shadow_b_cu_check", None), "run2_missing_shadow_b_cu_check"),
        ("run1_no_cu", lambda r1, r2: r1.pop("shadow_b_cu_check", None), "run1_missing_shadow_b_cu_check"),
        ("run2_over_cap", lambda r1, r2: r2["shadow_b_cu_check"].__setitem__("total_cu", 150.1), "run2_shadow_b_cu_exceeds_cap"),
        ("run2_not_within", lambda r1, r2: r2["shadow_b_cu_check"].__setitem__("within_cap", False), "run2_shadow_b_cu_not_within_cap"),
    ):
        d_cu = tmp_path / f"gb6_cu_{tag}"
        r1_l, r2_l, _ = _make_valid_gb6_logs(d_cu)
        mutator(r1_l, r2_l)
        (d_cu / "upload_run1.json").write_text(json.dumps(r1_l), encoding="utf-8")
        (d_cu / "upload_run2.json").write_text(json.dumps(r2_l), encoding="utf-8")
        rep_cu = check_gb6.check_gb6(d_cu, mode="logs")
        assert rep_cu["overall_passed"] is False, f"{tag} must fail check_gb6"
        assert expected_reason in rep_cu["gates"][0]["reason"]

    # 3f. S1 + CR r2 F1: `cu_ledger.jsonl` teardown verification (1 L4 + 1 CPU VM coexistence):
    # - session_stopped=False (with or without foreign_session_alive_at_teardown) -> REJECT
    # - session_stopped=True, sessions_verified_empty=False, alert:teardown_active_assignments_nonzero -> REJECT
    # - session_stopped=True, sessions_verified_empty=False, NO alert -> REJECT (fail-closed)
    # - session_stopped=True, sessions_verified_empty=False, BOTH alerts -> REJECT
    # - session_stopped=True, sessions_verified_empty=False, stale foreign alert from PREVIOUS session only -> REJECT
    # - session_stopped=True, sessions_verified_empty=False, alert:foreign_session_alive_at_teardown in same teardown -> ALLOW!
    for tag, ledger_events in (
        (
            "stop_failed",
            [{"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": False, "sessions_verified_empty": True}],
        ),
        (
            "stop_failed_even_with_foreign_alert",
            [
                {"event": "alert:foreign_session_alive_at_teardown", "session_name": "r33-l4-1", "details": {"other_sessions": ["cpu-vm-1"]}},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": False, "sessions_verified_empty": False},
            ],
        ),
        (
            "not_empty_no_alert_fail_closed",
            [{"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False}],
        ),
        (
            "not_empty_active_assignments_nonzero",
            [
                {"event": "alert:teardown_active_assignments_nonzero", "session_name": "r33-l4-1", "details": {"active_assignments": 1}},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False},
            ],
        ),
        (
            "not_empty_both_alerts_still_reject",
            [
                {"event": "alert:foreign_session_alive_at_teardown", "session_name": "r33-l4-1", "details": {"other_sessions": ["cpu-vm-1"]}},
                {"event": "alert:teardown_active_assignments_nonzero", "session_name": "r33-l4-1", "details": {"active_assignments": 1}},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False},
            ],
        ),
        (
            "not_empty_stale_foreign_alert_prior_session",
            [
                {"event": "alert:foreign_session_alive_at_teardown", "session_name": "r33-l4-1", "details": {"other_sessions": ["cpu-vm-1"]}},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False},
                {"event": "session_created", "session_name": "r33-l4-2"},
                {"event": "session_closed", "session_name": "r33-l4-2", "session_stopped": True, "sessions_verified_empty": False},
            ],
        ),
        (
            "not_empty_stale_foreign_alert_same_session_reconnected",
            [
                {"event": "alert:foreign_session_alive_at_teardown", "session_name": "r33-l4-1", "details": {"other_sessions": ["cpu-vm-1"]}},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False},
                {"event": "session_reconnected", "session_name": "r33-l4-1"},
                {"event": "session_closed", "session_name": "r33-l4-1", "session_stopped": True, "sessions_verified_empty": False},
            ],
        ),
    ):
        r_bad_close = build_shadow_b_runs_root(
            tmp_path / f"s1_{tag}",
            runs=[{"run_key": pub_rk, "cumulative_cu": 40.0, "cu_ledger_events": ledger_events}],
        )
        bkt_s1 = FakeBucket()
        rc_s1 = gb6_upload_wrapper.main(
            [*base_args, "--runs-root", str(r_bad_close), "--output-log", str(tmp_path / f"s1_{tag}.json")],
            injected_bucket=bkt_s1,
        )
        cap_s1 = capsys.readouterr()
        assert rc_s1 == 1, f"{tag} MUST refuse publish"
        assert "shadow_b_cu_session_unverified_stop" in cap_s1.err
        assert len(bkt_s1.store) == 0

    # CR r2 F1: Own VM stopped + foreign CPU research VM alive at teardown -> ALLOW publish!
    r_foreign_alive_ok = build_shadow_b_runs_root(
        tmp_path / "s1_foreign_vm_alive_allow",
        runs=[{
            "run_key": pub_rk,
            "cumulative_cu": 40.0,
            "cu_ledger_events": [
                {"event": "session_created", "session_name": "r33-l4-1"},
                {
                    "event": "alert:foreign_session_alive_at_teardown",
                    "session_name": "r33-l4-1",
                    "message": "other_sessions_still_active_at_teardown:own=r33-l4-1:others=['colab-mining-cpu-1']",
                    "details": {"own_session": "r33-l4-1", "other_sessions": ["colab-mining-cpu-1"]},
                },
                {
                    "event": "session_closed",
                    "session_name": "r33-l4-1",
                    "status": "completed",
                    "session_stopped": True,
                    "sessions_verified_empty": False,
                },
            ],
        }],
    )
    bkt_foreign_ok = FakeBucket()
    rc_foreign_ok = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_foreign_alive_ok), "--output-log", str(tmp_path / "s1_foreign_ok.json")],
        injected_bucket=bkt_foreign_ok,
    )
    capsys.readouterr()
    assert rc_foreign_ok == 0 and len(bkt_foreign_ok.store) > 0

    # Clean teardown following an earlier failed stop -> ALLOW!
    r_clean_close = build_shadow_b_runs_root(
        tmp_path / "s1_recovered",
        runs=[{
            "run_key": pub_rk,
            "cumulative_cu": 40.0,
            "cu_ledger_events": [
                {"event": "session_closed", "session_stopped": False, "sessions_verified_empty": False},
                {"event": "session_closed", "session_stopped": True, "sessions_verified_empty": True},
            ],
        }],
    )
    bkt_s1_ok = FakeBucket()
    rc_s1_ok = gb6_upload_wrapper.main(
        [*base_args, "--runs-root", str(r_clean_close), "--output-log", str(tmp_path / "s1_ok.json")],
        injected_bucket=bkt_s1_ok,
    )
    capsys.readouterr()
    assert rc_s1_ok == 0 and len(bkt_s1_ok.store) > 0

    # 3g. S6: Read-only (0o444) unlocked `.r33_colab_runner.lock` -> ALLOW (opened with O_RDONLY)!
    r_ro_lock = build_shadow_b_runs_root(tmp_path / "s6_ro_lock", runs=[{"run_key": pub_rk, "cumulative_cu": 30.0}])
    ro_lock_file = r_ro_lock / ".r33_colab_runner.lock"
    ro_lock_file.write_text("", encoding="utf-8")
    os.chmod(ro_lock_file, 0o444)
    try:
        bkt_ro = FakeBucket()
        rc_ro = gb6_upload_wrapper.main(
            [*base_args, "--runs-root", str(r_ro_lock), "--output-log", str(tmp_path / "s6_ro.json")],
            injected_bucket=bkt_ro,
        )
        capsys.readouterr()
        assert rc_ro == 0 and len(bkt_ro.store) > 0
    finally:
        os.chmod(ro_lock_file, 0o644)

    # 4. Fail-closed refusal matrix (EVERY case MUST fail with rc=1, 0 GCS writes, 0 open_gcs_bucket calls):
    r_missing_dir = tmp_path / "does_not_exist"
    r_empty_root = tmp_path / "empty_root"
    r_empty_root.mkdir()
    r_missing_ledger = build_shadow_b_runs_root(
        tmp_path / "missing_ledger",
        runs=[{"run_key": pub_rk, "write_session_state": False}],
    )
    r_empty_json = build_shadow_b_runs_root(
        tmp_path / "empty_json",
        runs=[{"run_key": pub_rk, "raw_state": {}}],
    )
    r_corrupt_json = build_shadow_b_runs_root(tmp_path / "corrupt_json", runs=[{"run_key": pub_rk}])
    (r_corrupt_json / pub_rk / "session_state.json").write_text("{corrupt", encoding="utf-8")
    r_missing_cu = build_shadow_b_runs_root(
        tmp_path / "missing_cu",
        runs=[{"run_key": pub_rk, "raw_state": {"run_key": pub_rk, "stage": "shadow_b"}}],
    )
    r_null_cu = build_shadow_b_runs_root(
        tmp_path / "null_cu",
        runs=[{"run_key": pub_rk, "cumulative_cu": None}],
    )
    r_bool_cu = build_shadow_b_runs_root(
        tmp_path / "bool_cu",
        runs=[{"run_key": pub_rk, "cumulative_cu": True}],
    )
    r_neg_cu = build_shadow_b_runs_root(
        tmp_path / "neg_cu",
        runs=[{"run_key": pub_rk, "cumulative_cu": -1.0}],
    )
    r_open_active = build_shadow_b_runs_root(
        tmp_path / "open_active",
        runs=[{"run_key": pub_rk, "cumulative_cu": 40.0, "active_session": {"vm": "colab-l4-1"}}],
    )
    r_open_pending = build_shadow_b_runs_root(
        tmp_path / "open_pending",
        runs=[{"run_key": pub_rk, "cumulative_cu": 40.0, "pending_session": {"grant_id": "g-99"}}],
    )
    r_open_status = build_shadow_b_runs_root(
        tmp_path / "open_status",
        runs=[{"run_key": pub_rk, "cumulative_cu": 40.0, "status": "running"}],
    )
    r_only_shadow_a = build_shadow_b_runs_root(
        tmp_path / "only_shadow_a",
        runs=[{"run_key": "r33-oof-sa", "stage": "shadow_a", "cumulative_cu": 30.0}],
    )

    fail_cases: list[tuple[str, list[str], str]] = [
        ("no_runs_root", [], "shadow_b_cu_runs_root_required"),
        ("missing_dir", ["--runs-root", str(r_missing_dir)], "shadow_b_cu_runs_root_missing"),
        ("empty_root", ["--runs-root", str(r_empty_root)], "shadow_b_cu_ledger_missing"),
        ("missing_ledger", ["--runs-root", str(r_missing_ledger)], "shadow_b_cu_ledger_missing"),
        ("empty_brace_ledger", ["--runs-root", str(r_empty_json)], "shadow_b_cu_empty_ledger"),
        ("corrupt_ledger", ["--runs-root", str(r_corrupt_json)], "shadow_b_cu_ledger_unreadable"),
        ("missing_cumulative_cu", ["--runs-root", str(r_missing_cu)], "shadow_b_cu_missing_cumulative_cu"),
        ("null_cumulative_cu", ["--runs-root", str(r_null_cu)], "shadow_b_cu_missing_cumulative_cu"),
        ("bool_cumulative_cu", ["--runs-root", str(r_bool_cu)], "shadow_b_cu_missing_cumulative_cu"),
        ("neg_cumulative_cu", ["--runs-root", str(r_neg_cu)], "shadow_b_cu_invalid_cumulative_cu"),
        ("open_active_sibling", ["--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_open_active)], "shadow_b_cu_session_open"),
        ("open_pending_sibling", ["--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_open_pending)], "shadow_b_cu_session_open"),
        ("open_status_sibling", ["--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_open_status)], "shadow_b_cu_session_open"),
        ("duplicate_root", ["--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_ok_a)], "shadow_b_cu_duplicate_runs_root"),
        ("only_shadow_a", ["--runs-root", str(r_only_shadow_a)], "shadow_b_cu_no_shadow_b_runs_found"),
    ]
    for tag, extra_args, expected_code in fail_cases:
        bkt = FakeBucket()
        out_log = tmp_path / f"fail_{tag}.json"
        rc = gb6_upload_wrapper.main(
            [*base_args, *extra_args, "--output-log", str(out_log)],
            injected_bucket=bkt,
        )
        cap = capsys.readouterr()
        assert rc == 1, f"{tag} must refuse publish"
        assert expected_code in cap.err, f"{tag}: expected {expected_code!r} in {cap.err!r}"
        assert len(bkt.store) == 0, f"{tag} MUST perform 0 GCS writes"
        assert not out_log.exists(), f"{tag} MUST fail before writing upload log"

    # 5. Held runner lock on sibling root -> refuse publish with 0 writes!
    r_locked = build_shadow_b_runs_root(tmp_path / "locked_sib", runs=[{"run_key": "r33-oof-sb", "cumulative_cu": 20.0}])
    lock_file = r_locked / ".r33_colab_runner.lock"
    lock_fd = os.open(str(lock_file), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        bkt_locked = FakeBucket()
        rc_locked = gb6_upload_wrapper.main(
            [*base_args, "--runs-root", str(r_ok_a), "--sibling-runs-root", str(r_locked), "--output-log", str(tmp_path / "locked.json")],
            injected_bucket=bkt_locked,
        )
        cap_locked = capsys.readouterr()
        assert rc_locked == 1
        assert "shadow_b_cu_session_open" in cap_locked.err
        assert len(bkt_locked.store) == 0
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)

    assert bucket_open_calls == [], "Shadow-B CU guard MUST reject BEFORE open_gcs_bucket!"
