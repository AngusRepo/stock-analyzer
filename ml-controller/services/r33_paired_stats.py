"""Paired Newey-West HAC statistics and Benjamini-Hochberg FDR control for R33.

Design invariants:
- Reuses `r33_oof_checks._hac_bounds` lag truncation and Bartlett kernel rule verbatim:
    lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
- Zero hardcoded decision thresholds (q, hac_level, min_days are caller-owned).
- Fail-closed on non-finite inputs, invalid q / hac_level, or invalid alternative.
- Pure computation; no I/O, no global state mutation.
"""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from statistics import NormalDist
from typing import Any

import numpy as np

from services.r33_oof_checks import _hac_bounds as _oof_hac_bounds

VALID_ALTERNATIVES = ("greater", "less")


def _validate_finite_float(value: Any, *, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, np.integer, np.floating)):
        raise ValueError(f"{name}_invalid")
    val = float(value)
    if not math.isfinite(val):
        raise ValueError(f"{name}_invalid")
    return val


def _validate_hac_level(level: Any) -> float:
    val = _validate_finite_float(level, name="hac_level")
    if not (0.0 < val < 1.0):
        raise ValueError("hac_level_out_of_range")
    return val


def _validate_q(q: Any) -> float:
    val = _validate_finite_float(q, name="bh_q")
    if not (0.0 < val <= 1.0):
        raise ValueError("bh_q_out_of_range")
    return val


def _to_finite_1d(values: Sequence[float] | np.ndarray) -> np.ndarray:
    arr = np.asarray(values, dtype=float).reshape(-1)
    if len(arr) < 2:
        raise ValueError("hac_requires_at_least_two_values")
    if not np.isfinite(arr).all():
        raise ValueError("hac_values_non_finite")
    return arr


def hac_lag_truncation(n: int) -> int:
    """Bartlett HAC lag truncation matching r33_oof_checks._hac_bounds verbatim."""
    if isinstance(n, bool) or not isinstance(n, (int, np.integer)) or int(n) < 2:
        raise ValueError("hac_requires_at_least_two_values")
    n_int = int(n)
    return min(n_int - 1, int(4 * (n_int / 100) ** (2 / 9)))


def hac_mean_se(values: Sequence[float] | np.ndarray) -> tuple[float, float, int]:
    """Return (mean, hac_se, lags) using the exact Newey-West Bartlett formula of r33_oof_checks._hac_bounds."""
    arr = _to_finite_1d(values)
    n = len(arr)
    lags = hac_lag_truncation(n)
    if bool(np.all(arr == arr[0])):
        return float(arr[0]), 0.0, lags
    mean = float(arr.mean())
    centered = arr - mean
    lrv = float(
        centered @ centered / n
        + sum(
            2.0 * (1.0 - k / (lags + 1)) * float(centered[k:] @ centered[:-k] / n)
            for k in range(1, lags + 1)
        )
    )
    se = math.sqrt(max(lrv, 0.0) / n)
    return mean, se, lags


def hac_bounds(values: Sequence[float] | np.ndarray, *, level: float) -> tuple[float, float]:
    """One-sided confidence level interval delegating directly to r33_oof_checks._hac_bounds."""
    arr = _to_finite_1d(values)
    lvl = _validate_hac_level(level)
    lo, hi = _oof_hac_bounds(arr, level=lvl)
    return float(lo), float(hi)


def hac_t_one_sided_p(
    values: Sequence[float] | np.ndarray,
    *,
    alternative: str = "greater",
) -> dict[str, Any]:
    """One-sided asymptotic normal p-value from the Newey-West Bartlett HAC t-statistic.

    Uses the exact lag truncation and long-run variance rule of `r33_oof_checks._hac_bounds`:
    - `alternative="greater"` tests H0: mean <= 0 vs H1: mean > 0 ("better"), p = Phi(-t).
    - `alternative="less"`    tests H0: mean >= 0 vs H1: mean < 0 ("worse"),  p = Phi(+t).

    Consistency with `_hac_bounds(values, level=L)`:
    - `lo > 0` iff `p_greater < 1 - L` (strictly for se > 0; also consistent for se == 0).
    - `hi < 0` iff `p_less < 1 - L`.
    - Constant zero series (mean == 0, se == 0) yields t_stat = 0.0 and p_value = 1.0 on both sides.
    """
    if alternative not in VALID_ALTERNATIVES:
        raise ValueError(f"hac_alternative_invalid:{alternative}")
    arr = _to_finite_1d(values)
    mean, se, lags = hac_mean_se(arr)
    n = len(arr)

    if se > 0.0:
        t_stat: float | None = float(mean / se)
        z = -t_stat if alternative == "greater" else t_stat
        p_val = float(min(1.0, max(0.0, NormalDist().cdf(z))))
    else:
        if mean == 0.0:
            t_stat = 0.0
            p_val = 1.0
        elif mean > 0.0:
            t_stat = None
            p_val = 0.0 if alternative == "greater" else 1.0
        else:
            t_stat = None
            p_val = 1.0 if alternative == "greater" else 0.0

    return {
        "n": int(n),
        "lags": int(lags),
        "mean": mean,
        "se": se,
        "t_stat": t_stat,
        "p_value": p_val,
        "alternative": alternative,
    }


def benjamini_hochberg(
    p_values: Mapping[str, float | None],
    *,
    q: float,
) -> dict[str, Any]:
    """Benjamini-Hochberg (1995) step-up FDR control at level `q` over `{key: p_value}`.

    - Entries with `p_value is None` are marked `tested=False` and excluded from `m`.
    - Non-None values must be finite floats in [0.0, 1.0] (fail-closed otherwise).
    - Tied p-values receive identical adjusted p-values (p_adj) and identical reject decisions,
      invariant to input ordering.
    """
    if not isinstance(p_values, Mapping):
        raise ValueError("bh_p_values_mapping_required")
    q_val = _validate_q(q)

    tested_pairs: list[tuple[float, str]] = []
    untested_keys: list[str] = []
    for raw_key, raw_p in p_values.items():
        key = str(raw_key)
        if raw_p is None:
            untested_keys.append(key)
            continue
        p_val = _validate_finite_float(raw_p, name=f"bh_p_value:{key}")
        if not (0.0 <= p_val <= 1.0):
            raise ValueError(f"bh_p_value_out_of_range:{key}:{p_val}")
        tested_pairs.append((p_val, key))

    m = len(tested_pairs)
    items: dict[str, dict[str, Any]] = {}
    for key in sorted(untested_keys):
        items[key] = {
            "tested": False,
            "p_value": None,
            "p_adj": None,
            "rank": None,
            "threshold": None,
            "rejected": False,
        }

    if m == 0:
        return {
            "q": q_val,
            "m": 0,
            "cutoff_rank": 0,
            "cutoff_p": None,
            "rejected": [],
            "items": items,
        }

    # Deterministic tie order by key; BH rejection and p_adj are mathematically invariant to tie order.
    ordered = sorted(tested_pairs, key=lambda pair: (pair[0], pair[1]))

    # Step-up cutoff: largest rank k in 1..m with p_(k) <= q * k / m.
    cutoff_rank = 0
    for rank, (p_val, _) in enumerate(ordered, start=1):
        if p_val <= (q_val * rank) / m:
            cutoff_rank = rank
    cutoff_p = float((q_val * cutoff_rank) / m) if cutoff_rank > 0 else None

    # Step-up BH-adjusted p-values: p_adj_(i) = min(1.0, min_{j >= i} (m / j) * p_(j)).
    adj_sorted = [0.0] * m
    running = 1.0
    for idx in range(m - 1, -1, -1):
        rank = idx + 1
        raw_adj = (m / rank) * ordered[idx][0]
        running = min(running, raw_adj)
        adj_sorted[idx] = float(min(1.0, max(0.0, running)))

    rejected: list[str] = []
    for idx, (p_val, key) in enumerate(ordered):
        rank = idx + 1
        is_rejected = rank <= cutoff_rank
        if is_rejected:
            rejected.append(key)
        items[key] = {
            "tested": True,
            "p_value": float(p_val),
            "p_adj": adj_sorted[idx],
            "rank": rank,
            "threshold": float((q_val * rank) / m),
            "rejected": is_rejected,
        }

    return {
        "q": q_val,
        "m": m,
        "cutoff_rank": cutoff_rank,
        "cutoff_p": cutoff_p,
        "rejected": sorted(rejected),
        "items": {key: items[key] for key in sorted(items)},
    }


def paired_diff_stats(
    series_a: Mapping[str, float],
    series_b: Mapping[str, float],
    *,
    hac_level: float,
    min_days: int,
) -> dict[str, Any]:
    """Compute paired daily difference statistics for `a[d] - b[d]` on common finite dates.

    Returns HAC bounds (matching `r33_oof_checks._hac_bounds`) and both one-sided HAC p-values
    (`p_better` for H1: diff > 0, `p_worse` for H1: diff < 0).
    """
    lvl = _validate_hac_level(hac_level)
    if isinstance(min_days, bool) or not isinstance(min_days, (int, np.integer)) or int(min_days) < 2:
        raise ValueError("min_days_invalid")
    min_days_int = int(min_days)

    keys_a = set(series_a.keys())
    keys_b = set(series_b.keys())
    common_keys = sorted(keys_a & keys_b)

    diffs: list[float] = []
    non_finite_days = 0
    for day in common_keys:
        va = series_a[day]
        vb = series_b[day]
        if (
            isinstance(va, bool)
            or isinstance(vb, bool)
            or not isinstance(va, (int, float, np.integer, np.floating))
            or not isinstance(vb, (int, float, np.integer, np.floating))
        ):
            non_finite_days += 1
            continue
        fa, fb = float(va), float(vb)
        if not (math.isfinite(fa) and math.isfinite(fb)):
            non_finite_days += 1
            continue
        diff = fa - fb
        if not math.isfinite(diff):
            non_finite_days += 1
            continue
        diffs.append(diff)

    n = len(diffs)
    base_payload: dict[str, Any] = {
        "days": n,
        "only_a_days": len(keys_a - keys_b),
        "only_b_days": len(keys_b - keys_a),
        "dropped_non_finite_days": non_finite_days,
        "hac_level": lvl,
        "min_days": min_days_int,
    }

    if n < min_days_int:
        return {
            **base_payload,
            "status": "insufficient_days",
            "mean": float(np.mean(diffs)) if n > 0 else None,
            "se": None,
            "lags": None,
            "hac_lower": None,
            "hac_upper": None,
            "t_stat": None,
            "p_better": None,
            "p_worse": None,
        }

    lo, hi = hac_bounds(diffs, level=lvl)
    better = hac_t_one_sided_p(diffs, alternative="greater")
    worse = hac_t_one_sided_p(diffs, alternative="less")
    return {
        **base_payload,
        "status": "ok",
        "mean": better["mean"],
        "se": better["se"],
        "lags": better["lags"],
        "hac_lower": lo,
        "hac_upper": hi,
        "t_stat": better["t_stat"],
        "p_better": better["p_value"],
        "p_worse": worse["p_value"],
    }
