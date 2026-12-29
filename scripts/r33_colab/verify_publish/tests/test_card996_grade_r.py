"""Card #996 §3: Grade R (rank-similar) equivalence comparison tests.

Covers SPEC §3 & §測試 3:
- Threshold table derived from official alpha_model_roster (no prefix guessing).
- Boundary tests: TabM / TabM_MKT9 0.899 -> D, 0.900 -> R; other NNs 0.799 -> D, 0.800 -> R.
- Tree models NEVER get R (even with Spearman 0.999 when exceeding Grade N tolerance).
- Unregistered / fake-prefix models ALWAYS get D (proves no prefix guessing).
- Missing 1 row -> D; modifying 1 bit/digit in targets -> D.
- Multi-fold takes worst fold (`compare_folds`).
- `|ΔIC|` recorded as observability only (never gates Grade R).
- Default / L4 / non-A100 mode preserves E / N / D behavior verbatim (never produces R).
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pytest

from scripts.r33_colab.verify_publish.cli import run_cli
from scripts.r33_colab.verify_publish.compare import (
    GRADE_DRIFT,
    GRADE_EXACT,
    GRADE_NUMERIC,
    GRADE_RANK_SIMILAR,
    RANK_SIMILAR_SPEARMAN_THRESHOLDS,
    TREE_ROSTER_MODELS,
    ArrayPayload,
    compare_arrays,
    compare_files,
    compare_folds,
)


def _permute_for_target_spearman(n: int, target_rho: float) -> np.ndarray:
    """Return a deterministic permutation of range(n) whose Spearman correlation with range(n)
    matches `target_rho` within 0.0005.

    Uses exact inversion swaps (distance d_i) since Spearman rho = 1 - 6*sum(d_i^2) / (n*(n^2 - 1)).
    """
    max_s = n * (n * n - 1) // 3
    target_s = int(round((1.0 - target_rho) * n * (n * n - 1) / 6.0))
    target_s = max(0, min(max_s, target_s))

    arr = np.arange(n, dtype=np.int64)
    # Build exact sum of squared rank displacements via disjoint reversals of length L
    # Reversing a block of length L contributes sum_{k=0}^{L-1} (L-1-2k)^2 = L*(L^2 - 1)/3.
    cur_s = 0
    pos = 0
    while cur_s < target_s and pos + 1 < n:
        rem = target_s - cur_s
        # Choose largest block length L <= n - pos whose cost <= rem
        best_l = 1
        lo, hi = 2, n - pos
        while lo <= hi:
            mid = (lo + hi) // 2
            cost = mid * (mid * mid - 1) // 3
            if cost <= rem:
                best_l = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best_l < 2:
            # Remaining gap < 2 (cannot be improved with disjoint adjacent swap of cost 2)
            break
        arr[pos : pos + best_l] = arr[pos : pos + best_l][::-1]
        cur_s += best_l * (best_l * best_l - 1) // 3
        pos += best_l
    return arr


def _make_daily_pair(
    *,
    target_rho: float,
    n_days: int = 5,
    n_symbols: int = 200,
    target_scale: float = 0.05,
) -> tuple[ArrayPayload, ArrayPayload, float]:
    """Construct aligned multi-day ref/cand payloads with exact median daily Spearman `target_rho`,
    failing Grade N (raw_scores shifted > 1e-6, rank_scores perturbed > 0.01%) while keeping
    identical keys and byte-identical targets.
    """
    perm = _permute_for_target_spearman(n_symbols, target_rho)
    # Exact realized Spearman for this permutation
    d = perm - np.arange(n_symbols, dtype=np.int64)
    realized_rho = float(1.0 - 6.0 * float(np.sum(d * d)) / float(n_symbols * (n_symbols * n_symbols - 1)))

    keys: list[tuple[str, str]] = []
    ref_raw_parts: list[np.ndarray] = []
    cand_raw_parts: list[np.ndarray] = []
    ref_rank_parts: list[np.ndarray] = []
    cand_rank_parts: list[np.ndarray] = []
    targets_parts: list[np.ndarray] = []

    base_raw = np.linspace(-1.0, 1.0, n_symbols, dtype=np.float64)
    base_rank = np.linspace(0.0, 1.0, n_symbols, dtype=np.float64)
    for day_idx in range(n_days):
        day = f"2026-11-{day_idx + 1:02d}"
        keys.extend((day, f"{1000 + i:04d}") for i in range(n_symbols))
        ref_raw = base_raw + 0.01 * day_idx
        cand_raw = base_raw[perm] + 0.01 * day_idx + 0.05  # exceeds Grade N 1e-6 tol
        ref_rank = base_rank.copy()
        cand_rank = base_rank[perm].copy()
        # Deterministic target correlated with ref_raw (varies by day so IC is well-defined)
        t = target_scale * np.sin(np.linspace(0.1 + day_idx, 3.0 + day_idx, n_symbols, dtype=np.float64))
        ref_raw_parts.append(ref_raw)
        cand_raw_parts.append(cand_raw)
        ref_rank_parts.append(ref_rank)
        cand_rank_parts.append(cand_rank)
        targets_parts.append(t)

    ref = ArrayPayload(
        keys=tuple(keys),
        raw_scores=np.concatenate(ref_raw_parts),
        rank_scores=np.concatenate(ref_rank_parts),
        targets=np.concatenate(targets_parts),
    )
    cand = ArrayPayload(
        keys=tuple(keys),
        raw_scores=np.concatenate(cand_raw_parts),
        rank_scores=np.concatenate(cand_rank_parts),
        targets=ref.targets.copy(),
    )
    return ref, cand, realized_rho


def test_threshold_table_matches_official_roster_without_prefix_guessing():
    assert RANK_SIMILAR_SPEARMAN_THRESHOLDS["TabM"] == pytest.approx(0.90)
    assert RANK_SIMILAR_SPEARMAN_THRESHOLDS["TabM_MKT9"] == pytest.approx(0.90)
    for nn_model in (
        "ALSTM",
        "PatchTST",
        "iTransformer",
        "TimeXer",
        "GNN",
        "ModernNCA",
        "MASTER",
        "MASTER_RESID3",
        "MASTER_MKT16O",
        "ModernNCA_MKT16O",
    ):
        assert RANK_SIMILAR_SPEARMAN_THRESHOLDS[nn_model] == pytest.approx(0.80)
    for tree_model in (
        "LightGBM",
        "LightGBM_MKT0",
        "LightGBM_NOETF",
        "ExtraTrees",
        "ExtraTrees_MKT0",
        "ExtraTrees_MKT9",
        "ExtraTrees_MKT16",
        "ExtraTrees_MKT18",
    ):
        assert tree_model in TREE_ROSTER_MODELS
        assert tree_model not in RANK_SIMILAR_SPEARMAN_THRESHOLDS


@pytest.mark.parametrize("model_name", ["TabM", "TabM_MKT9"])
def test_tabm_boundary_0899_drift_vs_0900_rank_similar(model_name: str):
    ref_lo, cand_lo, rho_lo = _make_daily_pair(target_rho=0.899, n_symbols=300)
    assert 0.8985 <= rho_lo < 0.900
    rep_lo = compare_arrays(ref_lo, cand_lo, gpu_type="A100", model_name=model_name)
    assert rep_lo.grade == GRADE_DRIFT
    assert rep_lo.median_daily_spearman is not None and rep_lo.median_daily_spearman < 0.90
    assert rep_lo.rank_similar_threshold == pytest.approx(0.90)
    assert rep_lo.abs_delta_ic is not None and np.isfinite(rep_lo.abs_delta_ic)
    assert "median_daily_spearman_below_threshold" in rep_lo.reason

    ref_hi, cand_hi, rho_hi = _make_daily_pair(target_rho=0.9001, n_symbols=300)
    assert 0.900 <= rho_hi <= 0.901
    rep_hi = compare_arrays(ref_hi, cand_hi, gpu_type="A100", model_name=model_name)
    assert rep_hi.grade == GRADE_RANK_SIMILAR
    assert rep_hi.median_daily_spearman is not None and rep_hi.median_daily_spearman >= 0.90
    assert rep_hi.rank_similar_threshold == pytest.approx(0.90)
    assert rep_hi.abs_delta_ic is not None and np.isfinite(rep_hi.abs_delta_ic)


@pytest.mark.parametrize(
    "model_name",
    [
        "ALSTM",
        "PatchTST",
        "iTransformer",
        "TimeXer",
        "GNN",
        "ModernNCA",
        "MASTER",
        "MASTER_RESID3",
        "MASTER_MKT16O",
        "ModernNCA_MKT16O",
    ],
)
def test_other_nn_boundary_0799_drift_vs_0800_rank_similar(model_name: str):
    ref_lo, cand_lo, rho_lo = _make_daily_pair(target_rho=0.799, n_symbols=300)
    assert 0.7985 <= rho_lo < 0.800
    rep_lo = compare_arrays(ref_lo, cand_lo, gpu_type="A100", model_name=model_name)
    assert rep_lo.grade == GRADE_DRIFT
    assert rep_lo.median_daily_spearman is not None and rep_lo.median_daily_spearman < 0.80
    assert rep_lo.rank_similar_threshold == pytest.approx(0.80)

    ref_hi, cand_hi, rho_hi = _make_daily_pair(target_rho=0.8001, n_symbols=300)
    assert 0.800 <= rho_hi <= 0.801
    rep_hi = compare_arrays(ref_hi, cand_hi, gpu_type="A100", model_name=model_name)
    assert rep_hi.grade == GRADE_RANK_SIMILAR
    assert rep_hi.median_daily_spearman is not None and rep_hi.median_daily_spearman >= 0.80
    assert rep_hi.rank_similar_threshold == pytest.approx(0.80)


@pytest.mark.parametrize("tree_model", ["LightGBM", "ExtraTrees", "LightGBM_NOETF", "ExtraTrees_MKT9"])
def test_tree_model_with_0999_spearman_over_n_tolerance_stays_drift(tree_model: str):
    ref, cand, rho = _make_daily_pair(target_rho=0.999, n_symbols=300)
    assert rho >= 0.9985
    rep = compare_arrays(ref, cand, gpu_type="A100", model_name=tree_model)
    assert rep.grade == GRADE_DRIFT
    assert "tree_model_rank_similar_disallowed" in rep.reason


@pytest.mark.parametrize("bad_model", ["TabM_FAKE", "MASTER_UNLISTED", "ModernNCA_CUSTOM", "UnknownNN", "", None])
def test_unregistered_or_prefix_guessed_model_always_drift(bad_model: str | None):
    ref, cand, _ = _make_daily_pair(target_rho=0.995, n_symbols=300)
    rep = compare_arrays(ref, cand, gpu_type="A100", model_name=bad_model)
    assert rep.grade == GRADE_DRIFT
    assert "unknown_model_for_rank_similar" in rep.reason


def test_missing_one_row_is_drift_even_on_a100():
    ref, cand, _ = _make_daily_pair(target_rho=0.98, n_symbols=100)
    cand_short = ArrayPayload(
        keys=cand.keys[:-1],
        raw_scores=cand.raw_scores[:-1],
        rank_scores=cand.rank_scores[:-1],
        targets=cand.targets[:-1],
    )
    rep = compare_arrays(ref, cand_short, gpu_type="A100", model_name="TabM")
    assert rep.grade == GRADE_DRIFT
    assert rep.same_key_set is False
    assert "keys_mismatch" in rep.reason


def test_target_changed_by_single_ulp_or_digit_is_drift():
    ref, cand, _ = _make_daily_pair(target_rho=0.98, n_symbols=100)
    # 1) 1 ULP change on targets -> D even on A100
    bad_targets_ulp = cand.targets.copy()
    bad_targets_ulp[0] = np.nextafter(bad_targets_ulp[0], np.inf)
    cand_ulp = ArrayPayload(
        keys=cand.keys,
        raw_scores=cand.raw_scores.copy(),
        rank_scores=cand.rank_scores.copy(),
        targets=bad_targets_ulp,
    )
    rep_ulp = compare_arrays(ref, cand_ulp, gpu_type="A100", model_name="TabM")
    assert rep_ulp.grade == GRADE_DRIFT
    assert rep_ulp.targets_bytes_identical is False
    assert "target_not_byte_identical" in rep_ulp.reason

    # 2) Identical scores + 1 digit changed on targets -> D (must NOT slip into E or N or R)
    bad_targets_digit = ref.targets.copy()
    bad_targets_digit[3] += 1e-12
    cand_same_scores = ArrayPayload(
        keys=ref.keys,
        raw_scores=ref.raw_scores.copy(),
        rank_scores=ref.rank_scores.copy(),
        targets=bad_targets_digit,
    )
    rep_digit = compare_arrays(ref, cand_same_scores, gpu_type="A100", model_name="TabM")
    assert rep_digit.grade == GRADE_DRIFT
    assert rep_digit.targets_bytes_identical is False


def test_non_a100_and_default_mode_never_produce_grade_r():
    ref, cand, _ = _make_daily_pair(target_rho=0.96, n_symbols=200)
    # Default (no gpu_type) -> D
    assert compare_arrays(ref, cand, model_name="TabM").grade == GRADE_DRIFT
    # L4 -> D
    assert compare_arrays(ref, cand, gpu_type="L4", model_name="TabM").grade == GRADE_DRIFT
    # Lowercase "a100" -> NOT A100 -> D (fail-closed)
    assert compare_arrays(ref, cand, gpu_type="a100", model_name="TabM").grade == GRADE_DRIFT
    # Exact match still returns E even when gpu_type="A100"
    exact_cand = ArrayPayload(
        keys=ref.keys,
        raw_scores=ref.raw_scores.copy(),
        rank_scores=ref.rank_scores.copy(),
        targets=ref.targets.copy(),
    )
    assert compare_arrays(ref, exact_cand, gpu_type="A100", model_name="TabM").grade == GRADE_EXACT
    # Within Grade N tolerance still returns N even when gpu_type="A100"
    near_raw = ref.raw_scores.copy()
    near_raw[0] += 1e-7
    near_cand = ArrayPayload(
        keys=ref.keys,
        raw_scores=near_raw,
        rank_scores=ref.rank_scores.copy(),
        targets=ref.targets.copy(),
    )
    assert compare_arrays(ref, near_cand, gpu_type="A100", model_name="TabM").grade == GRADE_NUMERIC


def test_delta_ic_is_record_only_and_never_blocks_grade_r():
    ref, cand, _ = _make_daily_pair(target_rho=0.95, n_symbols=200)
    # Construct targets strongly aligned with ref_raw so any permutation produces a noticeable |ΔIC|,
    # while daily Spearman stays well above 0.90 -> must still receive Grade R!
    strong_targets = ref.raw_scores.copy() * 0.02
    ref2 = ArrayPayload(ref.keys, ref.raw_scores, ref.rank_scores, strong_targets)
    cand2 = ArrayPayload(cand.keys, cand.raw_scores, cand.rank_scores, strong_targets.copy())
    rep = compare_arrays(ref2, cand2, gpu_type="A100", model_name="TabM")
    assert rep.grade == GRADE_RANK_SIMILAR
    assert rep.abs_delta_ic is not None and rep.abs_delta_ic > 0.01


def test_multi_fold_takes_worst_fold():
    ref_ok, cand_ok, _ = _make_daily_pair(target_rho=0.95, n_symbols=200)
    ref_bad, cand_bad, _ = _make_daily_pair(target_rho=0.85, n_symbols=200)
    exact_cand = ArrayPayload(ref_ok.keys, ref_ok.raw_scores.copy(), ref_ok.rank_scores.copy(), ref_ok.targets.copy())

    # 6 folds E + 1 fold R -> overall R
    agg_r = compare_folds(
        {**{f"w{i}": (ref_ok, exact_cand) for i in range(6)}, "w6": (ref_ok, cand_ok)},
        gpu_type="A100",
        model_name="TabM",
    )
    assert agg_r.grade == GRADE_RANK_SIMILAR
    assert agg_r.worst_fold_id == "w6"

    # 6 folds R + 1 fold D -> overall D
    agg_d = compare_folds(
        {**{f"w{i}": (ref_ok, cand_ok) for i in range(6)}, "w6": (ref_bad, cand_bad)},
        gpu_type="A100",
        model_name="TabM",
    )
    assert agg_d.grade == GRADE_DRIFT
    assert agg_d.worst_fold_id == "w6"


def test_compare_files_and_cli_support_gpu_type_a100_grade_r(tmp_path: Path, capsys):
    ref, cand, _ = _make_daily_pair(target_rho=0.93, n_symbols=200)
    ref_path = tmp_path / "ref.npz"
    cand_path = tmp_path / "cand.npz"
    for path, payload in ((ref_path, ref), (cand_path, cand)):
        np.savez_compressed(
            path,
            dates=np.array([k[0] for k in payload.keys]),
            symbols=np.array([k[1] for k in payload.keys]),
            raw_scores=payload.raw_scores,
            rank_scores=payload.rank_scores,
            targets=payload.targets,
        )

    rep_a100 = compare_files(ref_path, cand_path, gpu_type="A100", model_name="TabM")
    assert rep_a100.grade == GRADE_RANK_SIMILAR
    rep_l4 = compare_files(ref_path, cand_path, gpu_type="L4", model_name="TabM")
    assert rep_l4.grade == GRADE_DRIFT

    rc_r = run_cli([
        "compare",
        "--mode", "arrays",
        "--reference", str(ref_path),
        "--candidate", str(cand_path),
        "--gpu-type", "A100",
        "--model-name", "TabM",
        "--fail-on-drift",
    ])
    assert rc_r == 0
    out_r = json.loads(capsys.readouterr().out)
    assert out_r["grade"] == GRADE_RANK_SIMILAR

    rc_d = run_cli([
        "compare",
        "--mode", "arrays",
        "--reference", str(ref_path),
        "--candidate", str(cand_path),
        "--gpu-type", "L4",
        "--model-name", "TabM",
        "--fail-on-drift",
    ])
    assert rc_d == 2
    out_d = json.loads(capsys.readouterr().out)
    assert out_d["grade"] == GRADE_DRIFT
