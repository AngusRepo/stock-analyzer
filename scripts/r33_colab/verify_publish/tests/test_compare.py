"""Unit & boundary tests for E / N / D equivalence classifier and FS feature-list comparison."""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest

from scripts.r33_colab.verify_publish.cli import run_cli
from scripts.r33_colab.verify_publish.common import VerificationError
from scripts.r33_colab.verify_publish.compare import (
    GRADE_DRIFT,
    GRADE_EXACT,
    GRADE_NUMERIC,
    NUMERIC_MAX_RANK_DIFF_SHARE,
    NUMERIC_MIN_SPEARMAN,
    NUMERIC_REL_TOL,
    ArrayPayload,
    compare_arrays,
    compare_feature_lists,
    compare_files,
    load_feature_list,
)


def test_spec_2_5_exact_constants():
    assert NUMERIC_REL_TOL == 1e-6
    assert NUMERIC_MIN_SPEARMAN == 0.99999
    assert NUMERIC_MAX_RANK_DIFF_SHARE == 0.0001


def _make_base_payload(n: int = 10_000) -> ArrayPayload:
    keys = tuple(("2026-11-01", f"{1000 + i:04d}") for i in range(n))
    raw = np.linspace(-2.0, 2.0, n, dtype=np.float64)
    rank = np.linspace(0.0, 1.0, n, dtype=np.float64)
    targets = np.linspace(-0.05, 0.05, n, dtype=np.float64)
    return ArrayPayload(keys=keys, raw_scores=raw, rank_scores=rank, targets=targets)


def test_grade_e_exact_byte_and_key_order_match():
    ref = _make_base_payload(500)
    cand = ArrayPayload(
        keys=ref.keys,
        raw_scores=ref.raw_scores.copy(),
        rank_scores=ref.rank_scores.copy(),
        targets=ref.targets.copy(),
    )
    report = compare_arrays(ref, cand)
    assert report.grade == GRADE_EXACT
    assert report.bytes_identical is True
    assert report.same_key_order is True
    assert report.max_scaled_diff == 0.0
    assert report.spearman == 1.0
    assert report.rank_diff_share == 0.0


def test_grade_n_within_tolerance_small_and_large_scale():
    ref = _make_base_payload(1000)
    # Include a large magnitude element (|x| = 100.0) so max(1, |x|) = 100.0 allows Δ = 5e-5 <= 1e-6 * 100.
    raw_ref = ref.raw_scores.copy()
    raw_ref[-1] = 100.0
    raw_cand = raw_ref.copy()
    raw_cand[0] += 5e-7   # |x| = 2.0 -> tol = 2e-6
    raw_cand[-1] += 5e-5  # |x| = 100.0 -> tol = 1e-4

    r_ref = ArrayPayload(keys=ref.keys, raw_scores=raw_ref, rank_scores=ref.rank_scores, targets=ref.targets)
    r_cand = ArrayPayload(keys=ref.keys, raw_scores=raw_cand, rank_scores=ref.rank_scores.copy(), targets=ref.targets.copy())

    report = compare_arrays(r_ref, r_cand)
    assert report.grade == GRADE_NUMERIC
    assert report.bytes_identical is False
    assert report.max_scaled_diff is not None and report.max_scaled_diff <= NUMERIC_REL_TOL
    assert report.spearman is not None and report.spearman >= NUMERIC_MIN_SPEARMAN
    assert report.rank_diff_share == 0.0


def test_grade_n_reordered_keys_not_grade_e():
    ref = _make_base_payload(200)
    perm = np.arange(200)[::-1]
    cand = ArrayPayload(
        keys=tuple(ref.keys[i] for i in perm),
        raw_scores=ref.raw_scores[perm].copy(),
        rank_scores=ref.rank_scores[perm].copy(),
        targets=ref.targets[perm].copy(),
    )
    report = compare_arrays(ref, cand)
    assert report.same_key_order is False
    assert report.same_key_set is True
    assert report.grade == GRADE_NUMERIC


def test_grade_n_vs_d_rank_diff_share_boundary():
    ref = _make_base_payload(10_000)

    # Exactly 1 / 10_000 = 0.0001 (0.01%) -> Grade N!
    rank_at_limit = ref.rank_scores.copy()
    rank_at_limit[0] += 1e-7
    cand_ok = ArrayPayload(keys=ref.keys, raw_scores=ref.raw_scores.copy(), rank_scores=rank_at_limit, targets=ref.targets.copy())
    rep_ok = compare_arrays(ref, cand_ok)
    assert rep_ok.rank_diff_count == 1
    assert rep_ok.rank_diff_share == pytest.approx(0.0001)
    assert rep_ok.grade == GRADE_NUMERIC

    # 2 / 10_000 = 0.0002 (> 0.01%) -> Grade D!
    rank_over_limit = ref.rank_scores.copy()
    rank_over_limit[0] += 1e-7
    rank_over_limit[1] += 1e-7
    cand_bad = ArrayPayload(keys=ref.keys, raw_scores=ref.raw_scores.copy(), rank_scores=rank_over_limit, targets=ref.targets.copy())
    rep_bad = compare_arrays(ref, cand_bad)
    assert rep_bad.rank_diff_count == 2
    assert rep_bad.rank_diff_share == pytest.approx(0.0002)
    assert rep_bad.grade == GRADE_DRIFT
    assert "rank_diff_share_exceeded" in rep_bad.reason


def test_grade_d_exceeds_relative_tolerance():
    ref = _make_base_payload(500)
    cand_raw = ref.raw_scores.copy()
    # At midpoint |x| < 1 -> max(1, |x|) = 1.0 -> delta 1.5e-6 > 1e-6 -> Grade D!
    mid = 250
    cand_raw[mid] += 1.5e-6
    cand = ArrayPayload(keys=ref.keys, raw_scores=cand_raw, rank_scores=ref.rank_scores.copy(), targets=ref.targets.copy())
    report = compare_arrays(ref, cand)
    assert report.grade == GRADE_DRIFT
    assert "max_scaled_diff_exceeded" in report.reason


def test_grade_d_spearman_below_threshold():
    # Forward-output mode (no rank_scores): tiny values all near 0, reversed order keeps |Δ| <= 1e-6 but Spearman = -1!
    n = 100
    keys = tuple(f"s{i:03d}" for i in range(n))
    ref = ArrayPayload(keys=keys, raw_scores=np.linspace(0.0, 5e-7, n, dtype=np.float64))
    cand = ArrayPayload(keys=keys, raw_scores=np.linspace(5e-7, 0.0, n, dtype=np.float64))
    report = compare_arrays(ref, cand)
    assert report.grade == GRADE_DRIFT
    assert "spearman_below_threshold" in report.reason


def test_grade_d_mismatched_keys_and_nonfinite_and_empty():
    ref = _make_base_payload(10)
    cand_keys = ArrayPayload(keys=ref.keys[:-1] + (("2026-11-01", "9999"),), raw_scores=ref.raw_scores, rank_scores=ref.rank_scores, targets=ref.targets)
    assert compare_arrays(ref, cand_keys).grade == GRADE_DRIFT

    nan_raw = ref.raw_scores.copy()
    nan_raw[0] = np.nan
    cand_nan = ArrayPayload(keys=ref.keys, raw_scores=nan_raw, rank_scores=ref.rank_scores, targets=ref.targets)
    assert compare_arrays(ref, cand_nan).grade == GRADE_DRIFT

    empty = ArrayPayload(keys=(), raw_scores=np.array([], dtype=np.float64))
    assert compare_arrays(empty, empty).grade == GRADE_DRIFT


def test_compare_files_npz_and_json_and_cli(tmp_path: Path, capsys):
    ref_npz = tmp_path / "ref.npz"
    cand_npz = tmp_path / "cand.npz"
    dates = np.array(["2026-11-01"] * 50)
    symbols = np.array([f"{2300 + i}" for i in range(50)])
    raw = np.linspace(0.0, 1.0, 50, dtype=np.float64)
    rank = np.linspace(0.0, 1.0, 50, dtype=np.float64)
    targets = np.linspace(-0.01, 0.01, 50, dtype=np.float64)
    np.savez_compressed(ref_npz, dates=dates, symbols=symbols, raw_scores=raw, rank_scores=rank, targets=targets)
    np.savez_compressed(cand_npz, dates=dates, symbols=symbols, raw_scores=raw, rank_scores=rank, targets=targets)
    assert compare_files(ref_npz, cand_npz).grade == GRADE_EXACT

    # Forward JSON dict format + CLI --fail-on-drift.
    ref_json = tmp_path / "fwd_ref.json"
    cand_json = tmp_path / "fwd_cand.json"
    ref_json.write_text(json.dumps({"predictions": {"2330": 0.5, "2317": 0.2, "2454": 0.8}}), encoding="utf-8")
    cand_json.write_text(json.dumps({"predictions": {"2330": 0.5, "2317": 0.9, "2454": 0.1}}), encoding="utf-8")
    rc = run_cli(["compare", "--mode", "arrays", "--reference", str(ref_json), "--candidate", str(cand_json), "--fail-on-drift"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 2
    assert out["grade"] == GRADE_DRIFT


def test_compare_fs_feature_lists_and_cli(tmp_path: Path, capsys):
    exact = compare_feature_lists(["f1", "f2", "f3"], ["f1", "f2", "f3"])
    assert exact["status"] == "exact_match"
    assert exact["exact_order_match"] is True
    assert exact["exact_set_match"] is True
    assert exact["jaccard"] == 1.0
    assert exact["order_diffs"] == []

    reordered = compare_feature_lists(["f1", "f2", "f3"], ["f1", "f3", "f2"])
    assert reordered["status"] == "set_match_reordered"
    assert reordered["exact_order_match"] is False
    assert reordered["exact_set_match"] is True
    assert len(reordered["order_diffs"]) == 2

    diff = compare_feature_lists(["f1", "f2", "f3"], ["f1", "f2", "f4"])
    assert diff["status"] == "set_diff"
    assert diff["only_in_ref"] == ["f3"]
    assert diff["only_in_cand"] == ["f4"]
    assert diff["jaccard"] == pytest.approx(0.5)

    ref_fs = tmp_path / "fs_ref.json"
    cand_fs = tmp_path / "fs_cand.txt"
    ref_fs.write_text(json.dumps({"feature_pool": {"tree_active": ["f1", "f2", "f3"]}}), encoding="utf-8")
    cand_fs.write_text("f1\nf2\nf3\n", encoding="utf-8")
    assert load_feature_list(ref_fs) == ["f1", "f2", "f3"]
    assert load_feature_list(cand_fs) == ["f1", "f2", "f3"]

    rc = run_cli(["compare", "--mode", "fs", "--reference", str(ref_fs), "--candidate", str(cand_fs), "--fail-on-drift"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["status"] == "exact_match"


def test_compare_files_b3_legacy_modal_reference_vs_strict_colab_candidate(tmp_path: Path, capsys):
    ref_legacy_npz = tmp_path / "modal_legacy_ref.npz"
    cand_strict_npz = tmp_path / "colab_strict_cand.npz"
    cand_object_npz = tmp_path / "colab_bad_object_cand.npz"

    dates_obj = np.array(["2026-12-04"] * 20, dtype=object)
    syms_obj = np.array([f"{2300 + i}" for i in range(20)], dtype=object)
    dates_u = np.array(["2026-12-04"] * 20, dtype=str)
    syms_u = np.array([f"{2300 + i}" for i in range(20)], dtype=str)
    raw = np.linspace(-1.0, 1.0, 20, dtype=np.float64)
    rank = np.linspace(0.0, 1.0, 20, dtype=np.float64)
    targets = np.linspace(-0.02, 0.02, 20, dtype=np.float64)

    np.savez_compressed(ref_legacy_npz, dates=dates_obj, symbols=syms_obj, raw_scores=raw, rank_scores=rank, targets=targets)
    np.savez_compressed(cand_strict_npz, dates=dates_u, symbols=syms_u, raw_scores=raw, rank_scores=rank, targets=targets)
    np.savez_compressed(cand_object_npz, dates=dates_obj, symbols=syms_obj, raw_scores=raw, rank_scores=rank, targets=targets)

    # Without legacy_reference=True, legacy Modal reference is rejected strictly.
    with pytest.raises(VerificationError) as exc_strict:
        compare_files(ref_legacy_npz, cand_strict_npz)
    assert exc_strict.value.code == "npz_object_dtype_forbidden"

    # With legacy_reference=True, historical Modal ref + strict Colab candidate succeeds!
    rep = compare_files(ref_legacy_npz, cand_strict_npz, legacy_reference=True)
    assert rep.grade == GRADE_EXACT

    # Candidate `.npz` is ALWAYS strict (legacy=False), even when legacy_reference=True!
    with pytest.raises(VerificationError) as exc_cand:
        compare_files(ref_legacy_npz, cand_object_npz, legacy_reference=True)
    assert exc_cand.value.code == "npz_object_dtype_forbidden"

    # CLI `--legacy-reference` works end-to-end.
    rc = run_cli([
        "compare",
        "--mode", "arrays",
        "--reference", str(ref_legacy_npz),
        "--candidate", str(cand_strict_npz),
        "--legacy-reference",
    ])
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert out["grade"] == GRADE_EXACT
