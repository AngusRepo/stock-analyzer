"""Pass, fail, and mutation fixture tests for G-B1, G-B2, and G-B6 (board#888)."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil

import pytest

from scripts.r33_colab.rehearsal import check_gb1, check_gb2, check_gb6
from scripts.r33_colab.rehearsal.common import load_live_roster
from scripts.r33_colab.rehearsal.tests.conftest import (
    REPO_ROOT,
    build_rehearsal_oof_dir,
)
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
# G-B1: Live roster x 7 count, coverage, attestation, formal lineage
# ---------------------------------------------------------------------------


def test_gb1_pass_live_roster_dynamic_count(tmp_path: Path) -> None:
    fx = build_rehearsal_oof_dir(tmp_path / "gb1_pass")
    roster = load_live_roster(REPO_ROOT)
    expected_total = len(roster["all_candidates"]) * 7

    out_json = tmp_path / "gb1_out.json"
    rc = check_gb1.main(["--input-dir", str(fx["root"]), "--output", str(out_json)])
    assert rc == 0

    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["overall_passed"] is True
    gate = rep["gates"][0]
    assert gate["gate"] == "G-B1"
    assert gate["passed"] is True
    assert gate["metrics"]["roster_source"] == "live_import"
    assert gate["metrics"]["expected_candidate_count"] == len(roster["all_candidates"])
    assert gate["metrics"]["expected_artifact_count"] == expected_total
    assert gate["metrics"]["actual_artifact_count"] == expected_total
    assert gate["metrics"]["row_coverage_pct"] == 100.0
    assert gate["metrics"]["challengers_cancelled"] == 0
    assert gate["metrics"]["formal_lineage_verified"] is True


def test_gb1_mutation_missing_artifact_and_cancelled_challenger_fail(tmp_path: Path) -> None:
    # Mutation 1: delete one fold challenger npz -> FAIL
    fx1 = build_rehearsal_oof_dir(tmp_path / "gb1_missing_art")
    first_slot = sorted(fx1["manifest"]["windows"][0]["challenger_metrics"])[0]
    art_rel = fx1["manifest"]["windows"][0]["challenger_metrics"][first_slot]["oof_artifact"]
    (fx1["outbox_dir"] / art_rel).unlink()
    rep1 = check_gb1.check_gb1(fx1["root"])
    assert rep1["overall_passed"] is False
    assert rep1["gates"][0]["passed"] is False

    # Mutation 2: mark challenger cancelled -> FAIL
    fx2 = build_rehearsal_oof_dir(tmp_path / "gb1_cancelled")
    m2 = fx2["manifest"]
    m2["windows"][0]["challenger_metrics"][first_slot]["status"] = "cancelled"
    m2["windows"][0]["challenger_metrics"][first_slot]["reason"] = "tail_cap_exceeded"
    _resign_manifest(fx2, m2)
    rep2 = check_gb1.check_gb1(fx2["root"])
    assert rep2["overall_passed"] is False
    assert "verifier_rejected" in rep2["gates"][0]["reason"]


def test_gb1_fail_missing_dir_unreadable_json_and_unrecognized_candidate(tmp_path: Path) -> None:
    # Missing directory -> FAIL
    rep_missing = check_gb1.check_gb1(tmp_path / "does_not_exist")
    assert rep_missing["overall_passed"] is False

    # Corrupt JSON -> FAIL
    fx = build_rehearsal_oof_dir(tmp_path / "gb1_corrupt")
    (fx["root"] / "oof_request.json").write_text("{corrupt", encoding="utf-8")
    assert check_gb1.check_gb1(fx["root"])["overall_passed"] is False

    # Unrecognized explicit candidate -> FAIL
    fx_unk = build_rehearsal_oof_dir(tmp_path / "gb1_unknown_cand")
    cand_file = tmp_path / "cands.json"
    cand_file.write_text(json.dumps(["LightGBM", "NonExistentModelXYZ"]), encoding="utf-8")
    rc = check_gb1.main(["--input-dir", str(fx_unk["root"]), "--candidates-file", str(cand_file)])
    assert rc == 1


def test_gb1_candidate_list_parameterization_subset_passes_when_matching(tmp_path: Path) -> None:
    # Parameterize via --candidates-file (same CLI path used for 12/27's 7 new candidates).
    fx = build_rehearsal_oof_dir(
        tmp_path / "gb1_param",
        challenger_slots={"et_mkt16": "ExtraTrees_MKT16", "lgbm_noetf": "LightGBM_NOETF"},
    )
    expected = [*fx["families"], "ExtraTrees_MKT16", "LightGBM_NOETF"]
    cand_file = tmp_path / "candidates_subset.json"
    cand_file.write_text(json.dumps({"candidates": expected}), encoding="utf-8")

    out_json = tmp_path / "gb1_param_out.json"
    rc = check_gb1.main([
        "--input-dir", str(fx["root"]),
        "--candidates-file", str(cand_file),
        "--output", str(out_json),
    ])
    assert rc == 0
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    assert rep["gates"][0]["metrics"]["roster_source"] == "explicit_candidates"
    assert rep["gates"][0]["metrics"]["expected_artifact_count"] == len(expected) * 7


# ---------------------------------------------------------------------------
# G-B2: Controller dry_run shadow manifest read with FakeD1Client (0 writes)
# ---------------------------------------------------------------------------


def _prepare_gb2_shadow_dir(tmp_path: Path, *, shadow_prefix: str | None = "shadow/r33-20261224") -> tuple[Path, dict]:
    fx = build_rehearsal_oof_dir(tmp_path / "src_oof", window_ids=(0, 1))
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


def test_gb2_pass_controller_dry_run_index_matches_manifest_zero_d1_writes(tmp_path: Path) -> None:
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
    assert gate["metrics"]["index_rows"] == fx["total_family_rows"]
    assert gate["metrics"]["manifest_rows"] == fx["total_family_rows"]
    assert gate["metrics"]["d1_write_count"] == 0
    assert gate["metrics"]["declared_end_matches_physical"] is True


def test_gb2_mutation_corrupt_manifest_checksum_and_strict_missing_sequence_fail(tmp_path: Path) -> None:
    # Mutation 1: strict mode fails closed when sequence_manifest.json is missing.
    gb2_root, fx = _prepare_gb2_shadow_dir(tmp_path)
    rep_strict = check_gb2.check_gb2(
        gb2_root,
        shadow_prefix="shadow/r33-20261224",
        source_preflight_mode="strict",
    )
    assert rep_strict["overall_passed"] is False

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
# G-B6: Idempotent re-upload & manifest strictly LAST
# ---------------------------------------------------------------------------


def test_gb6_pass_simulate_interrupted_upload_and_idempotent_rerun(tmp_path: Path) -> None:
    fx = build_rehearsal_oof_dir(tmp_path / "gb6_sim", window_ids=(0, 1), shadow_prefix="shadow/r33-test")
    out_json = tmp_path / "gb6_sim_out.json"
    rc = check_gb6.main([
        "--input-dir", str(fx["root"]),
        "--mode", "simulate",
        "--interrupt-after", "3",
        "--output", str(out_json),
    ])
    assert rc == 0
    rep = json.loads(out_json.read_text(encoding="utf-8"))
    gate = rep["gates"][0]
    assert gate["gate"] == "G-B6"
    assert gate["passed"] is True
    assert gate["metrics"]["pass1_uploaded_before_interrupt"] == 3
    assert gate["metrics"]["pass2_skipped_identical"] == 3
    assert gate["metrics"]["pass3_uploaded"] == 0
    assert gate["metrics"]["manifest_uploaded_last"] is True
    assert gate["details"]["final_commit_target"].endswith("/manifest.json")


def test_gb6_pass_and_mutation_logs_mode_manifest_not_last_fails(tmp_path: Path) -> None:
    logs_dir = tmp_path / "gb6_logs"
    logs_dir.mkdir()
    planned = [
        "shadow/walk_forward/oof_cohorts/c1/folds/w0/LightGBM.npz",
        "shadow/walk_forward/oof_cohorts/c1/folds/w0/ExtraTrees.npz",
        "shadow/walk_forward/oof_cohorts/c1/execution_receipt.json",
        "shadow/walk_forward/oof_cohorts/c1/manifest.json",
    ]
    run1 = {
        "publish": {
            "run_mode": "oof",
            "dry_run": False,
            "planned_targets": planned,
            "uploaded_targets": planned[:2],
            "skipped_identical_targets": [],
            "execution_receipt_target": planned[-2],
            "final_commit_target": planned[-1],
        },
        "execution_receipt": {"manifest_checksum": "a" * 64, "file_sha256_map": {"x": "1" * 64}},
    }
    run2 = {
        "publish": {
            "run_mode": "oof",
            "dry_run": False,
            "planned_targets": planned,
            "uploaded_targets": planned[2:],
            "skipped_identical_targets": planned[:2],
            "execution_receipt_target": planned[-2],
            "final_commit_target": planned[-1],
        },
        "execution_receipt": {"manifest_checksum": "a" * 64, "file_sha256_map": {"x": "1" * 64}},
    }
    (logs_dir / "upload_run1.json").write_text(json.dumps(run1), encoding="utf-8")
    (logs_dir / "upload_run2.json").write_text(json.dumps(run2), encoding="utf-8")

    rep_ok = check_gb6.check_gb6(logs_dir, mode="logs")
    assert rep_ok["overall_passed"] is True

    # Mutation: manifest uploaded BEFORE execution_receipt -> MUST FAIL!
    bad_run2 = json.loads(json.dumps(run2))
    bad_run2["publish"]["uploaded_targets"] = [planned[-1], planned[-2]]
    (logs_dir / "upload_run2.json").write_text(json.dumps(bad_run2), encoding="utf-8")
    rep_bad = check_gb6.check_gb6(logs_dir, mode="logs")
    assert rep_bad["overall_passed"] is False
    assert "manifest_not_last_in_actual_upload_order" in rep_bad["gates"][0]["reason"]

    # Mutation 2: missing upload_run2.json -> FAIL
    (logs_dir / "upload_run2.json").unlink()
    assert check_gb6.check_gb6(logs_dir, mode="logs")["overall_passed"] is False
