"""Unit and mutation tests for services.r33_paired_stats (SPEC §5 P5 / Card #845)."""
from __future__ import annotations

import math
from statistics import NormalDist

import numpy as np
import pytest
from scipy.stats import false_discovery_control

from services.r33_oof_checks import _hac_bounds as oof_hac_bounds
from services.r33_paired_stats import (
    benjamini_hochberg,
    hac_bounds,
    hac_lag_truncation,
    hac_mean_se,
    hac_t_one_sided_p,
    paired_diff_stats,
)


# --------------------------------------------------------------------------- HAC parity & edge cases
@pytest.mark.parametrize("n", [2, 3, 5, 10, 20, 50, 100, 126, 250])
def test_hac_lag_and_bounds_match_r33_oof_checks_verbatim(n: int):
    rng = np.random.default_rng(1000 + n)
    # AR(1) autocorrelated series to exercise all Bartlett lag terms.
    eps = rng.normal(0.0, 0.02, size=n)
    x = np.empty(n, dtype=float)
    x[0] = eps[0] + 0.005
    for i in range(1, n):
        x[i] = 0.35 * x[i - 1] + eps[i] + 0.005

    expected_lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
    assert hac_lag_truncation(n) == expected_lags

    mean, se, lags = hac_mean_se(x)
    assert lags == expected_lags
    for level in (0.90, 0.95, 0.80):
        lo_ref, hi_ref = oof_hac_bounds(x, level=level)
        lo_got, hi_got = hac_bounds(x, level=level)
        assert math.isclose(lo_got, float(lo_ref), rel_tol=1e-15, abs_tol=1e-15)
        assert math.isclose(hi_got, float(hi_ref), rel_tol=1e-15, abs_tol=1e-15)
        half = NormalDist().inv_cdf(level) * se
        assert math.isclose(mean - half, float(lo_ref), rel_tol=1e-14, abs_tol=1e-15)
        assert math.isclose(mean + half, float(hi_ref), rel_tol=1e-14, abs_tol=1e-15)


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 6, 7, 8])
def test_hac_one_sided_p_consistent_with_oof_hac_bounds(seed: int):
    rng = np.random.default_rng(seed)
    shift = (seed - 4.5) * 0.004
    x = rng.normal(shift, 0.02, size=80)
    lo, hi = oof_hac_bounds(x, level=0.90)
    better = hac_t_one_sided_p(x, alternative="greater")
    worse = hac_t_one_sided_p(x, alternative="less")

    assert (lo > 0.0) == (better["p_value"] < 0.10)
    assert (hi < 0.0) == (worse["p_value"] < 0.10)
    assert math.isclose(better["p_value"] + worse["p_value"], 1.0, rel_tol=1e-12, abs_tol=1e-12)

    # Symmetry under sign flip: better(x) == worse(-x).
    worse_neg = hac_t_one_sided_p(-x, alternative="less")
    better_neg = hac_t_one_sided_p(-x, alternative="greater")
    assert math.isclose(better["p_value"], worse_neg["p_value"], rel_tol=1e-15, abs_tol=1e-15)
    assert math.isclose(worse["p_value"], better_neg["p_value"], rel_tol=1e-15, abs_tol=1e-15)


def test_hac_one_sided_p_degenerate_constant_series():
    pos = hac_t_one_sided_p([0.01] * 10, alternative="greater")
    pos_w = hac_t_one_sided_p([0.01] * 10, alternative="less")
    assert pos["se"] == 0.0 and pos["p_value"] == 0.0 and pos["t_stat"] is None
    assert pos_w["se"] == 0.0 and pos_w["p_value"] == 1.0 and pos_w["t_stat"] is None

    neg = hac_t_one_sided_p([-0.02] * 10, alternative="greater")
    neg_w = hac_t_one_sided_p([-0.02] * 10, alternative="less")
    assert neg["p_value"] == 1.0 and neg_w["p_value"] == 0.0

    zero_b = hac_t_one_sided_p([0.0] * 10, alternative="greater")
    zero_w = hac_t_one_sided_p([0.0] * 10, alternative="less")
    assert zero_b["t_stat"] == 0.0 and zero_b["p_value"] == 1.0
    assert zero_w["t_stat"] == 0.0 and zero_w["p_value"] == 1.0


def test_hac_validation_fails_closed():
    with pytest.raises(ValueError, match="hac_requires_at_least_two_values"):
        hac_t_one_sided_p([0.01])
    with pytest.raises(ValueError, match="hac_values_non_finite"):
        hac_t_one_sided_p([0.01, float("nan"), 0.02])
    with pytest.raises(ValueError, match="hac_values_non_finite"):
        hac_t_one_sided_p([0.01, float("inf"), 0.02])
    with pytest.raises(ValueError, match="hac_alternative_invalid"):
        hac_t_one_sided_p([0.01, 0.02, 0.03], alternative="two-sided")
    with pytest.raises(ValueError, match="hac_level_out_of_range"):
        hac_bounds([0.01, 0.02, 0.03], level=1.0)
    with pytest.raises(ValueError, match="hac_level_out_of_range"):
        hac_bounds([0.01, 0.02, 0.03], level=0.0)


# --------------------------------------------------------------------------- Benjamini-Hochberg hand-calculated tables
def test_bh_hand_table_1_basic_monotone():
    """Hand table 1 (m=6, q=0.10): p = [0.001, 0.01, 0.03, 0.04, 0.20, 0.50].

    Rank i | p_(i) | q*i/m       | (m/i)*p_(i) | p_adj (cummin from right) | reject?
    1      | 0.001 | 0.016666... | 0.006       | 0.006                     | True
    2      | 0.010 | 0.033333... | 0.030       | 0.030                     | True
    3      | 0.030 | 0.050000    | 0.060       | 0.060                     | True
    4      | 0.040 | 0.066666... | 0.060       | 0.060                     | True
    5      | 0.200 | 0.083333... | 0.240       | 0.240                     | False
    6      | 0.500 | 0.100000    | 0.500       | 0.500                     | False
    """
    pvals = {"h1": 0.001, "h2": 0.01, "h3": 0.03, "h4": 0.04, "h5": 0.20, "h6": 0.50}
    res = benjamini_hochberg(pvals, q=0.10)
    assert res["m"] == 6
    assert res["cutoff_rank"] == 4
    assert res["rejected"] == ["h1", "h2", "h3", "h4"]

    expected_adj = {"h1": 0.006, "h2": 0.03, "h3": 0.06, "h4": 0.06, "h5": 0.24, "h6": 0.50}
    scipy_adj = false_discovery_control([pvals[k] for k in sorted(pvals)], method="bh")
    for idx, key in enumerate(sorted(pvals)):
        assert math.isclose(res["items"][key]["p_adj"], expected_adj[key], rel_tol=1e-12, abs_tol=1e-15)
        assert math.isclose(res["items"][key]["p_adj"], float(scipy_adj[idx]), rel_tol=1e-12, abs_tol=1e-15)


def test_bh_hand_table_2_tied_p_values_at_exact_cutoff():
    """Hand table 2 (m=4, q=0.10): tied p = [0.05, 0.05, 0.50, 0.80].

    Rank 1: 0.05 > 0.025 (not rejected alone), Rank 2: 0.05 <= 0.050 -> cutoff_rank = 2.
    Both tied hypotheses MUST be rejected and BOTH MUST get p_adj = 0.10, regardless of key order.
    """
    for keys in (("a", "b", "c", "d"), ("z", "a", "m", "q")):
        pvals = {keys[0]: 0.05, keys[1]: 0.05, keys[2]: 0.50, keys[3]: 0.80}
        res = benjamini_hochberg(pvals, q=0.10)
        assert res["m"] == 4
        assert res["cutoff_rank"] == 2
        assert set(res["rejected"]) == {keys[0], keys[1]}
        assert math.isclose(res["items"][keys[0]]["p_adj"], 0.10, rel_tol=1e-15, abs_tol=1e-15)
        assert math.isclose(res["items"][keys[1]]["p_adj"], 0.10, rel_tol=1e-15, abs_tol=1e-15)
        assert math.isclose(res["items"][keys[2]]["p_adj"], 2.0 / 3.0, rel_tol=1e-12)
        assert math.isclose(res["items"][keys[3]]["p_adj"], 0.80, rel_tol=1e-15)


def test_bh_hand_table_3_unsorted_with_internal_ties_and_untested_none():
    """Hand table 3 (m=5 tested + 2 None untested, q=0.10):
    Tested p = {t5: 0.40, t2: 0.02, t3: 0.02, t1: 0.005, t4: 0.09}.

    Sorted:
      rank 1: t1 (0.005) -> raw 5/1*0.005 = 0.025 -> p_adj = 0.025 (reject)
      rank 2: t2 (0.020) -> raw 5/2*0.020 = 0.050 -> p_adj = min(1/30, 0.05) = 1/30 (reject)
      rank 3: t3 (0.020) -> raw 5/3*0.020 = 1/30  -> p_adj = 1/30 (reject; 0.02 <= 0.06)
      rank 4: t4 (0.090) -> raw 5/4*0.090 = 0.1125 -> p_adj = 0.1125 (not reject; 0.09 > 0.08)
      rank 5: t5 (0.400) -> raw 5/5*0.400 = 0.400  -> p_adj = 0.400 (not reject)
    """
    pvals = {
        "t5": 0.40,
        "t2": 0.02,
        "t3": 0.02,
        "t1": 0.005,
        "t4": 0.09,
        "missing_a": None,
        "missing_b": None,
    }
    res = benjamini_hochberg(pvals, q=0.10)
    assert res["m"] == 5
    assert res["cutoff_rank"] == 3
    assert res["rejected"] == ["t1", "t2", "t3"]

    assert res["items"]["missing_a"] == {
        "tested": False,
        "p_value": None,
        "p_adj": None,
        "rank": None,
        "threshold": None,
        "rejected": False,
    }
    assert res["items"]["missing_b"]["tested"] is False

    tested_keys = ["t1", "t2", "t3", "t4", "t5"]
    scipy_adj = false_discovery_control([pvals[k] for k in tested_keys], method="bh")
    expected_adj = {"t1": 0.025, "t2": 1.0 / 30.0, "t3": 1.0 / 30.0, "t4": 0.1125, "t5": 0.40}
    for idx, key in enumerate(tested_keys):
        assert math.isclose(res["items"][key]["p_adj"], expected_adj[key], rel_tol=1e-12, abs_tol=1e-15)
        assert math.isclose(res["items"][key]["p_adj"], float(scipy_adj[idx]), rel_tol=1e-12, abs_tol=1e-15)


def test_bh_hand_table_4_all_ties_and_extreme_zero_one_and_empty():
    all_tie = benjamini_hochberg({"x": 0.08, "y": 0.08, "z": 0.08}, q=0.10)
    assert all_tie["cutoff_rank"] == 3 and all_tie["rejected"] == ["x", "y", "z"]
    for k in ("x", "y", "z"):
        assert math.isclose(all_tie["items"][k]["p_adj"], 0.08, rel_tol=1e-15)

    all_tie_strict = benjamini_hochberg({"x": 0.08, "y": 0.08, "z": 0.08}, q=0.05)
    assert all_tie_strict["cutoff_rank"] == 0 and all_tie_strict["rejected"] == []

    ext = benjamini_hochberg({"zero": 0.0, "small": 0.02, "one_a": 1.0, "one_b": 1.0}, q=0.10)
    assert ext["rejected"] == ["small", "zero"]
    assert ext["items"]["zero"]["p_adj"] == 0.0
    assert math.isclose(ext["items"]["small"]["p_adj"], 0.04, rel_tol=1e-15)
    assert ext["items"]["one_a"]["p_adj"] == 1.0 and ext["items"]["one_b"]["p_adj"] == 1.0

    empty = benjamini_hochberg({"only_none": None}, q=0.10)
    assert empty["m"] == 0 and empty["cutoff_rank"] == 0 and empty["rejected"] == []
    assert empty["items"]["only_none"]["tested"] is False


def test_bh_validation_fails_closed():
    with pytest.raises(ValueError, match="bh_q_out_of_range"):
        benjamini_hochberg({"a": 0.01}, q=0.0)
    with pytest.raises(ValueError, match="bh_q_out_of_range"):
        benjamini_hochberg({"a": 0.01}, q=1.5)
    with pytest.raises(ValueError, match="bh_q_invalid"):
        benjamini_hochberg({"a": 0.01}, q=True)
    with pytest.raises(ValueError, match="bh_p_value_out_of_range"):
        benjamini_hochberg({"a": -0.01}, q=0.10)
    with pytest.raises(ValueError, match="bh_p_value_out_of_range"):
        benjamini_hochberg({"a": 1.01}, q=0.10)
    with pytest.raises(ValueError, match="bh_p_value:a_invalid"):
        benjamini_hochberg({"a": float("nan")}, q=0.10)


# --------------------------------------------------------------------------- paired_diff_stats
def test_paired_diff_stats_alignment_and_insufficient_days():
    a = {f"2026-09-{d:02d}": 0.05 + 0.001 * d for d in range(1, 25)}
    b = {f"2026-09-{d:02d}": 0.02 + 0.001 * d for d in range(3, 27)}
    a["2026-09-10"] = float("nan")

    res = paired_diff_stats(a, b, hac_level=0.90, min_days=20)
    assert res["status"] == "ok"
    assert res["days"] == 21
    assert res["only_a_days"] == 2
    assert res["only_b_days"] == 2
    assert res["dropped_non_finite_days"] == 1
    assert math.isclose(res["mean"], 0.03, rel_tol=1e-12)
    assert res["hac_lower"] > 0.0 and res["p_better"] == 0.0 and res["p_worse"] == 1.0

    # Insufficient days when min_days exceeds common finite days.
    insuff = paired_diff_stats(a, b, hac_level=0.90, min_days=25)
    assert insuff["status"] == "insufficient_days"
    assert insuff["hac_lower"] is None and insuff["p_better"] is None and insuff["p_worse"] is None
