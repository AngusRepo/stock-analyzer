"""R33 monthly non-regression series producer (l3_monthly_nonregression).

Produces the paired daily OOF series payload consumed by r33_switch.check_nonregression_receipt
and the auto-promotion engine (and compatible with Live R4 D-12 build-l3) plus sidecar
diagnostics and provenance.

Design invariants:
- Reuses existing lifecycle scoring primitives without modifying them:
  pool_score_table, crossfit_expected_excess, entry_limit_up_rows, _hac_bounds,
  validated_round_trip_cost, and r33_research_ab.score_pair's common-key single-model
  alignment for recipe comparisons.
- Never hardcodes trading costs, HAC levels, min_paired_days, min_upper_bound, or bucket names.
  Cost comes from the cohort's sealed oof_checks.json gate_cost receipt; policy
  thresholds come from explicit parameters or the policy file (r33_auto_promotion_policy.json
  or r4_gate_policy_v2.json).
- series.json carries ONLY the ADDENDUM §C keys (no `metrics`, no provenance keys).
"""
from __future__ import annotations

import hashlib
import io
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import rankdata, spearmanr

from services.alpha_model_roster import r33_slot_order, validate_r33_roster
from services.r33_calibration_job import crossfit_expected_excess, measured_horizon, pool_score_table
from services.r33_isotonic_calibration import checksum as canonical_checksum
from services.r33_monthly_lifecycle import validated_round_trip_cost
from services.r33_oof_checks import _hac_bounds

SCHEMA = "r33-l3-nonregression-series-v1"
DIAGNOSTICS_SCHEMA = "r33-l3-nonregression-diagnostics-v1"
PROVENANCE_SCHEMA = "r33-l3-nonregression-provenance-v1"
KIND = "l3_monthly_nonregression"
AUTO_PROMOTION_PREFIX = "r33/auto_promotion"
DEFAULT_AUTO_PROMOTION_POLICY_PATH = Path(__file__).resolve().parent / "r33_auto_promotion_policy.json"
NEUTRALIZER_COLUMNS: tuple[str, ...] = ("return_5d", "l1_return20d", "BETA_60")
MIN_RESIDUAL_IC_POOL_ROWS = 6
MIN_RESIDUAL_STD = 1e-12
CHECKS = ("composition", "recipe")
METRICS = ("net_excess", "residual_ic")


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _is_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(ch in "0123456789abcdef" for ch in value)
    )


def _zscore_finite(values: np.ndarray) -> np.ndarray:
    """Cross-sectional z-score on finite entries; non-finite entries become 0.0."""
    arr = np.asarray(values, dtype=float)
    out = np.zeros(len(arr), dtype=float)
    finite = np.isfinite(arr)
    if int(finite.sum()) < 2:
        return out
    vals = arr[finite]
    std = float(vals.std(ddof=0))
    if not math.isfinite(std) or std <= MIN_RESIDUAL_STD:
        return out
    out[finite] = (vals - float(vals.mean())) / std
    return out


def hac_upper_bound(values: list[float] | np.ndarray, *, level: float) -> float:
    """One-sided Newey-West Bartlett HAC upper bound delegating directly to r33_oof_checks._hac_bounds."""
    arr = np.asarray(values, dtype=float)
    if len(arr) < 2 or not np.isfinite(arr).all():
        raise ValueError("hac_upper_bound_requires_at_least_two_finite_values")
    if not (0.0 < float(level) < 1.0):
        raise ValueError("hac_level_out_of_range")
    _, upper = _hac_bounds(arr, level=float(level))
    return float(upper)


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non_finite_json_constant:{token}")


def _validate_threshold_block(block: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(block, dict):
        raise ValueError(f"policy_missing_{KIND}_thresholds")
    has_min_upper_bound = "min_upper_bound" in block
    has_min_upper = "min_upper" in block
    if not (
        "min_paired_days" in block
        and "hac_level" in block
        and (has_min_upper_bound or has_min_upper)
    ):
        raise ValueError(f"policy_missing_{KIND}_thresholds")
    raw_days = block["min_paired_days"]
    raw_hac = block["hac_level"]
    if has_min_upper_bound and has_min_upper:
        a = block["min_upper_bound"]
        b = block["min_upper"]
        if (
            isinstance(a, bool)
            or isinstance(b, bool)
            or not isinstance(a, (int, float))
            or not isinstance(b, (int, float))
            or not (math.isfinite(float(a)) and math.isfinite(float(b)))
            or float(a) != float(b)
        ):
            raise ValueError(f"policy_invalid_{KIND}_thresholds")
        raw_upper = a
    else:
        raw_upper = block["min_upper_bound"] if has_min_upper_bound else block["min_upper"]

    if (
        isinstance(raw_days, bool)
        or not isinstance(raw_days, int)
        or isinstance(raw_hac, bool)
        or not isinstance(raw_hac, (int, float))
        or isinstance(raw_upper, bool)
        or not isinstance(raw_upper, (int, float))
    ):
        raise ValueError(f"policy_invalid_{KIND}_thresholds")
    min_days = int(raw_days)
    min_upper = float(raw_upper)
    hac_level = float(raw_hac)
    if min_days < 2 or not math.isfinite(min_upper) or not (0.0 < hac_level < 1.0):
        raise ValueError(f"policy_invalid_{KIND}_thresholds")
    return {
        "min_paired_days": min_days,
        "min_upper_bound": min_upper,
        "hac_level": hac_level,
    }


def extract_nonregression_thresholds(policy: dict[str, Any]) -> dict[str, Any]:
    """Fail-closed extraction of non-regression thresholds from a policy dict (zero defaults).

    Supports:
    - r33-auto-promotion-policy-v1:
      thresholds.l3_monthly_nonregression, thresholds.nonregression, or flat thresholds
    - r4-gate-policy-v2:
      d12_replay.thresholds.l3_monthly_nonregression
    - flat threshold block: {hac_level, min_upper_bound|min_upper, min_paired_days}
    """
    if not isinstance(policy, dict):
        raise ValueError(f"policy_missing_{KIND}_thresholds")

    candidates: list[dict[str, Any]] = []
    thresholds = policy.get("thresholds")
    if isinstance(thresholds, dict):
        sub_l3 = thresholds.get(KIND)
        sub_nr = thresholds.get("nonregression")
        if isinstance(sub_l3, dict):
            candidates.append(_validate_threshold_block(sub_l3))
        if isinstance(sub_nr, dict):
            candidates.append(_validate_threshold_block(sub_nr))
        if not isinstance(sub_l3, dict) and not isinstance(sub_nr, dict):
            if any(k in thresholds for k in ("min_paired_days", "hac_level", "min_upper_bound", "min_upper")):
                candidates.append(_validate_threshold_block(thresholds))

    d12_block = ((policy.get("d12_replay") or {}).get("thresholds") or {}).get(KIND)
    if isinstance(d12_block, dict):
        candidates.append(_validate_threshold_block(d12_block))

    if not candidates and any(k in policy for k in ("min_paired_days", "hac_level", "min_upper_bound", "min_upper")):
        candidates.append(_validate_threshold_block(policy))

    if not candidates:
        raise ValueError(f"policy_missing_{KIND}_thresholds")
    first = candidates[0]
    for other in candidates[1:]:
        if other != first:
            raise ValueError(f"policy_ambiguous_{KIND}_thresholds")
    return dict(first)


def load_l3_policy_thresholds(policy_path: str | Path | None) -> tuple[dict[str, Any] | None, str | None]:
    """Read l3_monthly_nonregression thresholds from a policy JSON file when provided.

    Supports r33_auto_promotion_policy.json (r33-auto-promotion-policy-v1) and
    r4_gate_policy_v2.json (d12_replay.thresholds.l3_monthly_nonregression).
    Returns (thresholds_dict, file_sha256) or (None, None) when policy_path is None.
    """
    if policy_path is None:
        return None, None
    path = Path(policy_path)
    raw = path.read_bytes()
    doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"), parse_constant=_reject_json_constant)
    return extract_nonregression_thresholds(doc), _sha256_bytes(raw)


def extract_gate_round_trip_cost(oof_checks: dict[str, Any]) -> tuple[float, dict[str, Any]]:
    """Fail-closed extraction of gate round-trip cost from a cohort's sealed oof_checks.json."""
    if not isinstance(oof_checks, dict) or "gate_cost" not in oof_checks:
        raise ValueError("oof_checks_gate_cost_missing")
    receipt = oof_checks.get("gate_cost")
    if not isinstance(receipt, dict) or "round_trip_cost" not in receipt:
        raise ValueError("oof_checks_gate_cost_invalid")
    cost = validated_round_trip_cost(receipt)
    recorded = receipt.get("round_trip_cost")
    if (
        not isinstance(recorded, (int, float))
        or isinstance(recorded, bool)
        or not math.isfinite(float(recorded))
        or abs(float(recorded) - cost) > 1e-12
    ):
        raise ValueError("oof_checks_gate_cost_mismatch")
    return float(cost), dict(receipt)


def extract_serving_model_order(payload: Any) -> tuple[str, ...]:
    """Extract and validate a serving model_order from bundle, ensemble snapshot, selection receipt, or list."""
    if isinstance(payload, (list, tuple)):
        names = list(payload)
    elif isinstance(payload, dict):
        if isinstance(payload.get("calibration"), dict) and payload["calibration"].get("model_order"):
            names = list(payload["calibration"]["model_order"])
        elif payload.get("model_order"):
            names = list(payload["model_order"])
        elif payload.get("selected"):
            names = list(payload["selected"])
        else:
            raise ValueError("serving_model_order_missing")
    else:
        raise ValueError("serving_model_order_invalid")
    if not names:
        raise ValueError("serving_model_order_empty")
    return validate_r33_roster(r33_slot_order(names))


def assert_compatible_oof_semantics(
    new_manifest: dict[str, Any],
    prev_manifest: dict[str, Any],
) -> dict[str, Any]:
    """Fail-closed check that both cohorts share identical label & OOF semantics."""
    if not isinstance(new_manifest, dict) or not isinstance(prev_manifest, dict):
        raise ValueError("oof_manifest_required_for_semantic_check")

    def _extract(manifest: dict[str, Any], side: str) -> dict[str, Any]:
        schema = str(manifest.get("schema_version") or "").strip()
        if not schema:
            raise ValueError(f"oof_semantic_version_missing:{side}")
        prep = manifest.get("prep_manifest") or {}
        seq = manifest.get("sequence_manifest") or {}
        prep_target = str(prep.get("target_semantic_version") or manifest.get("target_semantic_version") or "").strip()
        seq_target = str(seq.get("target_semantic_version") or "").strip()
        if not prep_target:
            raise ValueError(f"oof_target_semantic_version_missing:{side}")
        if seq_target and seq_target != prep_target:
            raise ValueError(f"oof_sequence_target_semantic_mismatch:{side}:{prep_target}!={seq_target}")
        oof_semantic = str(manifest.get("oof_semantic_version") or schema).strip()
        cost_bps_raw = prep.get("roundtrip_cost_bps")
        cost_bps = float(cost_bps_raw) if cost_bps_raw is not None else None
        feature_semantic = str(
            prep.get("feature_semantic_version") or manifest.get("feature_semantic_version") or ""
        ).strip()
        return {
            "schema_version": schema,
            "oof_semantic_version": oof_semantic,
            "target_semantic_version": prep_target,
            "roundtrip_cost_bps": cost_bps,
            "feature_semantic_version": feature_semantic,
        }

    new_sem = _extract(new_manifest, "new")
    prev_sem = _extract(prev_manifest, "prev")
    if new_sem["target_semantic_version"] != prev_sem["target_semantic_version"]:
        raise ValueError(
            "oof_target_semantic_version_mismatch:"
            f"{new_sem['target_semantic_version']}!={prev_sem['target_semantic_version']}"
        )
    if new_sem["oof_semantic_version"] != prev_sem["oof_semantic_version"]:
        raise ValueError(
            "oof_semantic_version_mismatch:"
            f"{new_sem['oof_semantic_version']}!={prev_sem['oof_semantic_version']}"
        )
    if (
        new_sem["roundtrip_cost_bps"] is not None
        and prev_sem["roundtrip_cost_bps"] is not None
        and abs(new_sem["roundtrip_cost_bps"] - prev_sem["roundtrip_cost_bps"]) > 1e-12
    ):
        raise ValueError(
            "oof_label_roundtrip_cost_bps_mismatch:"
            f"{new_sem['roundtrip_cost_bps']}!={prev_sem['roundtrip_cost_bps']}"
        )
    return {
        "target_semantic_version": new_sem["target_semantic_version"],
        "oof_semantic_version": new_sem["oof_semantic_version"],
        "roundtrip_cost_bps": new_sem["roundtrip_cost_bps"],
        "new_feature_semantic_version": new_sem["feature_semantic_version"],
        "prev_feature_semantic_version": prev_sem["feature_semantic_version"],
    }


def _net_excess_daily_detailed(
    table: dict[str, Any],
    round_trip_cost: float,
) -> tuple[dict[str, float], dict[str, str]]:
    """Compute per-day net-of-cost realized pool excess (exact r33_oof_checks C2 algorithm) and dropped days."""
    cost = float(round_trip_cost)
    if not math.isfinite(cost) or cost <= 0.0 or cost >= 1.0:
        raise ValueError("round_trip_cost_invalid")
    predicted, _ = crossfit_expected_excess(table)
    out: dict[str, float] = {}
    dropped: dict[str, str] = {}
    for day in sorted(table["day_rows"]):
        rows = table["day_rows"][day]
        picks = table["excess"][rows][predicted[rows] > cost]
        if len(picks) == 0:
            dropped[day] = "no_picks_above_cost"
            continue
        val = float(picks.mean() - cost)
        if not math.isfinite(val):
            dropped[day] = "non_finite_value"
            continue
        out[day] = val
    return out, dropped


def net_excess_daily(table: dict[str, Any], round_trip_cost: float) -> dict[str, float]:
    """Daily net-of-cost realized pool excess matching r33_oof_checks._score_checks['net_of_cost']."""
    series, _ = _net_excess_daily_detailed(table, round_trip_cost)
    return series


def _factor_lookup(
    factors: pl.DataFrame,
    factor_columns: tuple[str, ...],
    needed_dates: set[str],
) -> dict[tuple[str, str], tuple[float, ...]]:
    date_col = "prediction_date" if "prediction_date" in factors.columns else "date"
    missing = [col for col in (date_col, "symbol", *factor_columns) if col not in factors.columns]
    if missing:
        raise ValueError("neutralizer_factor_columns_missing:" + ",".join(missing))
    scoped = (
        factors.select(
            pl.col(date_col).cast(pl.String).str.slice(0, 10).alias("prediction_date"),
            pl.col("symbol").cast(pl.String).alias("symbol"),
            *[pl.col(col).cast(pl.Float64).alias(col) for col in factor_columns],
        )
        .filter(pl.col("prediction_date").is_in(sorted(needed_dates)))
    )
    lookup: dict[tuple[str, str], tuple[float, ...]] = {}
    for row in scoped.iter_rows(named=False):
        d, sym = row[0], row[1]
        vals = tuple(float(v) if v is not None else float("nan") for v in row[2:])
        lookup[(d, sym)] = vals
    return lookup


def _residual_ic_daily_detailed(
    table: dict[str, Any],
    factors: pl.DataFrame,
    *,
    factor_columns: tuple[str, ...] = NEUTRALIZER_COLUMNS,
) -> tuple[dict[str, float], dict[str, str]]:
    """Per-day OLS-neutralized residual rank IC against realized pool excess, plus dropped-day reasons."""
    needed_dates = set(table["day_rows"].keys())
    if not needed_dates:
        return {}, {}
    lookup = _factor_lookup(factors, factor_columns, needed_dates)
    out: dict[str, float] = {}
    dropped: dict[str, str] = {}
    n_factors = len(factor_columns)
    symbols = table["symbols"]
    scores_all = table["score"]
    excess_all = table["excess"]

    for day in sorted(table["day_rows"]):
        rows = table["day_rows"][day]
        if len(rows) < MIN_RESIDUAL_IC_POOL_ROWS:
            dropped[day] = "pool_rows_below_min"
            continue
        raw_scores = np.asarray(scores_all[rows], dtype=float)
        raw_excess = np.asarray(excess_all[rows], dtype=float)
        valid = np.isfinite(raw_scores) & np.isfinite(raw_excess)
        if int(valid.sum()) < MIN_RESIDUAL_IC_POOL_ROWS:
            dropped[day] = "finite_rows_below_min"
            continue
        kept_rows = rows[valid]
        scores = raw_scores[valid]
        excess = raw_excess[valid]
        if float(scores.std(ddof=0)) <= MIN_RESIDUAL_STD:
            dropped[day] = "constant_score"
            continue
        if float(excess.std(ddof=0)) <= MIN_RESIDUAL_STD:
            dropped[day] = "constant_excess"
            continue

        y = _zscore_finite(rankdata(scores))
        if float(y.std(ddof=0)) <= MIN_RESIDUAL_STD:
            dropped[day] = "constant_ranked_score"
            continue

        n = len(kept_rows)
        mat = np.full((n, n_factors), np.nan, dtype=float)
        for idx, row_i in enumerate(kept_rows):
            vals = lookup.get((day, str(symbols[row_i])))
            if vals is not None:
                mat[idx, :] = vals

        design_cols = [np.ones(n, dtype=float)]
        for col_i in range(n_factors):
            design_cols.append(_zscore_finite(mat[:, col_i]))
        X = np.column_stack(design_cols)
        beta, _, _, _ = np.linalg.lstsq(X, y, rcond=None)
        resid = y - X @ beta
        if not np.isfinite(resid).all() or float(resid.std(ddof=0)) <= MIN_RESIDUAL_STD:
            dropped[day] = "constant_residual"
            continue

        ic = float(spearmanr(resid, excess)[0])
        if not math.isfinite(ic):
            dropped[day] = "non_finite_ic"
            continue
        out[day] = ic
    return out, dropped


def residual_ic_daily(
    table: dict[str, Any],
    factors: pl.DataFrame,
    *,
    factor_columns: tuple[str, ...] = NEUTRALIZER_COLUMNS,
) -> dict[str, float]:
    """Daily residual rank IC neutralized on (return_5d, l1_return20d, BETA_60)."""
    series, _ = _residual_ic_daily_detailed(table, factors, factor_columns=factor_columns)
    return series


def _paired_series_detailed(
    new: dict[str, float],
    old: dict[str, float],
    *,
    new_dropped: dict[str, str] | None = None,
    old_dropped: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Intersect dates, sort strictly ascending, compute new - old, drop non-finite values, and log drops."""
    new_keys = set(new.keys())
    old_keys = set(old.keys())
    common = sorted(new_keys & old_keys)
    days: list[dict[str, Any]] = []
    non_finite_days: list[str] = []
    for day in common:
        nv = new[day]
        ov = old[day]
        if (
            not isinstance(nv, (int, float, np.floating, np.integer))
            or not isinstance(ov, (int, float, np.floating, np.integer))
            or isinstance(nv, bool)
            or isinstance(ov, bool)
        ):
            non_finite_days.append(day)
            continue
        nf = float(nv)
        of = float(ov)
        if not (math.isfinite(nf) and math.isfinite(of)):
            non_finite_days.append(day)
            continue
        diff = float(nf - of)
        if not math.isfinite(diff):
            non_finite_days.append(day)
            continue
        days.append({"date": str(day)[:10], "diff": diff})

    only_new = sorted(new_keys - old_keys)
    only_old = sorted(old_keys - new_keys)
    drop_summary = {
        "paired_days": len(days),
        "only_new_days": len(only_new),
        "only_old_days": len(only_old),
        "non_finite_days": len(non_finite_days),
        "new_side_dropped": dict(sorted((new_dropped or {}).items())),
        "old_side_dropped": dict(sorted((old_dropped or {}).items())),
        "non_finite_dates": non_finite_days,
    }
    return days, drop_summary


def paired_series(new: dict[str, float], old: dict[str, float]) -> list[dict[str, Any]]:
    """Date-intersected, strictly ascending, finite-only paired diff series (diff = new - old)."""
    days, _ = _paired_series_detailed(new, old)
    return days


def price_derived_neutralizers(
    prices: pl.DataFrame,
    *,
    rev_window: int = 5,
    mom_window: int = 20,
    beta_window: int = 60,
    min_beta_obs: int = 30,
) -> pl.DataFrame:
    """Price-derived rev5 / mom20 / beta60 neutralizers for arm_eval diagnostic cross-check only.

    Never used for the formal receipt series (which uses the sealed cohort prep feature panel).
    """
    date_col = "date" if "date" in prices.columns else "prediction_date"
    df = (
        prices.select(
            pl.col(date_col).cast(pl.String).str.slice(0, 10).alias("prediction_date"),
            pl.col("symbol").cast(pl.String).alias("symbol"),
            pl.col("close").cast(pl.Float64).alias("close"),
        )
        .sort(["symbol", "prediction_date"])
        .with_columns(
            (pl.col("close") / pl.col("close").shift(1).over("symbol") - 1.0).alias("ret1d"),
            (pl.col("close") / pl.col("close").shift(rev_window).over("symbol") - 1.0).alias("return_5d"),
            (pl.col("close") / pl.col("close").shift(mom_window).over("symbol") - 1.0).alias("l1_return20d"),
        )
    )
    mkt = (
        df.group_by("prediction_date")
        .agg(pl.col("ret1d").mean().alias("mkt_ret1d"))
        .sort("prediction_date")
    )
    df = df.join(mkt, on="prediction_date", how="left").sort(["symbol", "prediction_date"])
    df = df.with_columns(
        pl.rolling_cov(
            pl.col("ret1d"),
            pl.col("mkt_ret1d"),
            window_size=beta_window,
            min_samples=min_beta_obs,
        ).over("symbol").alias("_cov"),
        pl.col("mkt_ret1d").rolling_var(
            window_size=beta_window,
            min_samples=min_beta_obs,
        ).over("symbol").alias("_var"),
    ).with_columns(
        pl.when(pl.col("_var").is_finite() & (pl.col("_var") > MIN_RESIDUAL_STD))
        .then(pl.col("_cov") / pl.col("_var"))
        .otherwise(None)
        .alias("BETA_60")
    )
    return df.select("prediction_date", "symbol", *NEUTRALIZER_COLUMNS)


def _crosscheck_summary(
    panel_ic: dict[str, float],
    price_ic: dict[str, float],
) -> dict[str, Any]:
    common = sorted(set(panel_ic) & set(price_ic))
    if not common:
        return {"status": "no_common_days", "n": 0}
    a = np.asarray([panel_ic[d] for d in common], dtype=float)
    b = np.asarray([price_ic[d] for d in common], dtype=float)
    valid = np.isfinite(a) & np.isfinite(b)
    a = a[valid]
    b = b[valid]
    if len(a) == 0:
        return {"status": "no_finite_common_days", "n": 0}
    diff = a - b
    corr_pearson = (
        float(np.corrcoef(a, b)[0, 1])
        if len(a) >= 2 and float(a.std()) > MIN_RESIDUAL_STD and float(b.std()) > MIN_RESIDUAL_STD
        else None
    )
    corr_spearman = (
        float(spearmanr(a, b)[0])
        if len(a) >= 2 and float(a.std()) > MIN_RESIDUAL_STD and float(b.std()) > MIN_RESIDUAL_STD
        else None
    )
    qs = np.quantile(diff, [0.05, 0.25, 0.50, 0.75, 0.95])
    return {
        "status": "computed",
        "n": int(len(a)),
        "pearson_corr": corr_pearson if (corr_pearson is not None and math.isfinite(corr_pearson)) else None,
        "spearman_corr": corr_spearman if (corr_spearman is not None and math.isfinite(corr_spearman)) else None,
        "diff_mean": float(diff.mean()),
        "diff_max_abs": float(np.abs(diff).max()),
        "diff_quantiles": {
            "p05": float(qs[0]),
            "p25": float(qs[1]),
            "p50": float(qs[2]),
            "p75": float(qs[3]),
            "p95": float(qs[4]),
        },
    }


def diagnostics(
    series_payload: dict[str, Any],
    *,
    hac_level: float | None = None,
    min_paired_days: int | None = None,
    min_upper_bound: float | None = None,
    drop_details: dict[tuple[str, str | None, str], dict[str, Any]] | None = None,
    composition_meta: dict[str, Any] | None = None,
    recipe_members: dict[str, Any] | None = None,
    crosscheck_arm_eval: dict[str, Any] | None = None,
    notes: list[str] | None = None,
) -> dict[str, Any]:
    """Build sidecar diagnostics.json (not included in series.json receipt payload)."""
    series_list = series_payload.get("series") or []
    per_series: list[dict[str, Any]] = []
    blocking_series: list[dict[str, Any]] = []
    below_min_days: list[dict[str, Any]] = []

    for item in series_list:
        check = item["check"]
        member = item["member"]
        metric = item["metric"]
        days = item.get("days") or []
        vals = [float(row["diff"]) for row in days]
        n = len(vals)
        mean_val = float(sum(vals) / n) if n > 0 else None
        upper_val: float | None = None
        if hac_level is not None and n >= 2:
            upper_val = hac_upper_bound(vals, level=hac_level)
        key = (check, member, metric)
        drops = (drop_details or {}).get(key)
        entry: dict[str, Any] = {
            "check": check,
            "member": member,
            "metric": metric,
            "n": n,
            "mean": mean_val,
            "hac90_upper": upper_val,
            "dropped": drops,
        }
        if min_paired_days is not None and n < int(min_paired_days):
            below_min_days.append({"check": check, "member": member, "metric": metric, "n": n})
            entry["below_min_paired_days"] = True
        if min_upper_bound is not None and upper_val is not None and upper_val < float(min_upper_bound):
            blocking_series.append(
                {
                    "check": check,
                    "member": member,
                    "metric": metric,
                    "n": n,
                    "mean": mean_val,
                    "hac90_upper": upper_val,
                }
            )
            entry["blocks_cutover"] = True
        per_series.append(entry)

    policy_evaluated = hac_level is not None and min_upper_bound is not None
    out_notes = list(notes or [])
    recipe_series_count = sum(1 for item in series_list if item.get("check") == "recipe")
    if recipe_series_count == 0:
        out_notes.append(
            "zero_recipe_series: all new roster members lack prior OOF; "
            "recipe check exempt (no_prior_oof per Wei 12/05 #15); composition check still gates cutover"
        )
    if not policy_evaluated:
        out_notes.append("policy_thresholds_not_provided: hac90_upper and would_block_cutover not evaluated")

    return {
        "schema_version": DIAGNOSTICS_SCHEMA,
        "cohort_id": series_payload.get("cohort_id"),
        "lifecycle_receipt_sha256": series_payload.get("lifecycle_receipt_sha256"),
        "policy": {
            "evaluated": policy_evaluated,
            "hac_level": float(hac_level) if hac_level is not None else None,
            "min_paired_days": int(min_paired_days) if min_paired_days is not None else None,
            "min_upper_bound": float(min_upper_bound) if min_upper_bound is not None else None,
        },
        "series": per_series,
        "would_block_cutover": bool(blocking_series) if policy_evaluated else None,
        "blocking_series": blocking_series,
        "below_min_paired_days": below_min_days,
        "composition": composition_meta or {},
        "recipe_members": recipe_members or {},
        "crosscheck_arm_eval": crosscheck_arm_eval if crosscheck_arm_eval is not None else {"status": "not_provided"},
        "notes": out_notes,
    }


def _models_present_in_oof(oof: pl.DataFrame) -> set[str]:
    if not oof.height:
        return set()
    finite = oof.filter(pl.col("raw_score").cast(pl.Float64).is_finite())
    if not finite.height:
        return set()
    return set(finite["model_name"].cast(pl.String).unique().to_list())


def _reused_window_ids(manifest: dict[str, Any] | None) -> list[Any]:
    if not isinstance(manifest, dict):
        return []
    return [
        window.get("window_id")
        for window in (manifest.get("windows") or [])
        if isinstance(window, dict) and window.get("source_cohort_id")
    ]


def build_series(
    *,
    cohort_id: str,
    lifecycle_receipt_sha256: str,
    new_oof: pl.DataFrame,
    prev_oof: pl.DataFrame,
    new_models: tuple[str, ...] | list[str],
    serving_models: tuple[str, ...] | list[str],
    pool_by_date: dict[str, set[str]] | None,
    new_factors: pl.DataFrame,
    prev_factors: pl.DataFrame,
    round_trip_cost: float,
    new_manifest: dict[str, Any] | None = None,
    prev_manifest: dict[str, Any] | None = None,
    arm_eval_new_factors: pl.DataFrame | None = None,
    arm_eval_prev_factors: pl.DataFrame | None = None,
    hac_level: float | None = None,
    min_paired_days: int | None = None,
    min_upper_bound: float | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build ADDENDUM §C series payload and sidecar diagnostics.json."""
    cohort = str(cohort_id or "").strip()
    if not cohort:
        raise ValueError("cohort_id_required")
    if not _is_sha256(lifecycle_receipt_sha256):
        raise ValueError("lifecycle_receipt_sha256_invalid")

    cost = float(round_trip_cost)
    if not math.isfinite(cost) or cost <= 0.0 or cost >= 1.0:
        raise ValueError("round_trip_cost_invalid")

    new_roster = validate_r33_roster(r33_slot_order(new_models))
    serving_roster = validate_r33_roster(r33_slot_order(serving_models))

    semantic_receipt = None
    if new_manifest is not None or prev_manifest is not None:
        semantic_receipt = assert_compatible_oof_semantics(new_manifest, prev_manifest)

    # Check prior OOF presence (Wei 12/05 #15: missing prior OOF is fail-closed).
    if prev_oof is None or prev_oof.height == 0:
        raise ValueError("prior_oof_missing")
    prev_present = _models_present_in_oof(prev_oof)
    if not prev_present:
        raise ValueError("prior_oof_missing")

    # Check label horizon compatibility across both OOF frames.
    new_horizon, _ = measured_horizon(
        new_oof["prediction_date"].to_numpy().astype(str),
        new_oof["label_known_date"].to_numpy().astype(str),
    )
    prev_horizon, _ = measured_horizon(
        prev_oof["prediction_date"].to_numpy().astype(str),
        prev_oof["label_known_date"].to_numpy().astype(str),
    )
    if prev_horizon != new_horizon:
        raise ValueError(f"oof_label_horizon_mismatch:{new_horizon}!={prev_horizon}")

    new_present = _models_present_in_oof(new_oof)
    missing_serving = [m for m in serving_roster if m not in new_present]
    if missing_serving:
        raise ValueError("serving_member_untrained:" + ",".join(missing_serving))
    missing_new = [m for m in new_roster if m not in new_present]
    if missing_new:
        raise ValueError("new_member_untrained:" + ",".join(missing_new))

    series_items: list[dict[str, Any]] = []
    drop_details: dict[tuple[str, str | None, str], dict[str, Any]] = {}
    crosschecks: dict[str, Any] = {}

    # 1. Composition check: new S vs live serving model_order, both on new_oof.
    comp_new_table = pool_score_table(new_oof, pool_by_date, models=new_roster)
    comp_old_table = pool_score_table(new_oof, pool_by_date, models=serving_roster)

    comp_new_ne, comp_new_ne_drops = _net_excess_daily_detailed(comp_new_table, cost)
    comp_old_ne, comp_old_ne_drops = _net_excess_daily_detailed(comp_old_table, cost)
    comp_ne_days, comp_ne_drop_meta = _paired_series_detailed(
        comp_new_ne, comp_old_ne, new_dropped=comp_new_ne_drops, old_dropped=comp_old_ne_drops
    )
    series_items.append(
        {"check": "composition", "member": None, "metric": "net_excess", "days": comp_ne_days}
    )
    drop_details[("composition", None, "net_excess")] = comp_ne_drop_meta

    comp_new_ric, comp_new_ric_drops = _residual_ic_daily_detailed(comp_new_table, new_factors)
    comp_old_ric, comp_old_ric_drops = _residual_ic_daily_detailed(comp_old_table, new_factors)
    comp_ric_days, comp_ric_drop_meta = _paired_series_detailed(
        comp_new_ric, comp_old_ric, new_dropped=comp_new_ric_drops, old_dropped=comp_old_ric_drops
    )
    series_items.append(
        {"check": "composition", "member": None, "metric": "residual_ic", "days": comp_ric_days}
    )
    drop_details[("composition", None, "residual_ic")] = comp_ric_drop_meta

    if arm_eval_new_factors is not None:
        arm_new_ric = residual_ic_daily(comp_new_table, arm_eval_new_factors)
        arm_old_ric = residual_ic_daily(comp_old_table, arm_eval_new_factors)
        crosschecks["composition_new"] = _crosscheck_summary(comp_new_ric, arm_new_ric)
        crosschecks["composition_serving"] = _crosscheck_summary(comp_old_ric, arm_old_ric)

    identical_members = set(new_roster) == set(serving_roster)
    composition_meta = {
        "new_models": list(new_roster),
        "serving_models": list(serving_roster),
        "identical_members": identical_members,
        "status": "identical_members" if identical_members else "compared",
        "semantic": semantic_receipt,
    }

    # 2. Recipe check: each member in new S with prior OOF, aligned on common (prediction_date, symbol)
    # keys and scored as single-model roster (member,) (same alignment as r33_research_ab.score_pair).
    reused_windows = _reused_window_ids(new_manifest)
    recipe_members: dict[str, Any] = {}
    join_keys = ["prediction_date", "symbol"]

    for member in new_roster:
        if member not in prev_present:
            recipe_members[member] = {"status": "no_prior_oof"}
            continue

        new_m = new_oof.filter(pl.col("model_name") == member)
        prev_m = prev_oof.filter(pl.col("model_name") == member)
        common_keys = (
            new_m.select(join_keys)
            .join(prev_m.select(join_keys).unique(), on=join_keys, how="semi")
            .unique()
        )
        if not common_keys.height:
            empty_ne_days, empty_ne_drops = _paired_series_detailed({}, {})
            empty_ric_days, empty_ric_drops = _paired_series_detailed({}, {})
            series_items.append(
                {"check": "recipe", "member": member, "metric": "net_excess", "days": empty_ne_days}
            )
            series_items.append(
                {"check": "recipe", "member": member, "metric": "residual_ic", "days": empty_ric_days}
            )
            drop_details[("recipe", member, "net_excess")] = empty_ne_drops
            drop_details[("recipe", member, "residual_ic")] = empty_ric_drops
            recipe_members[member] = {
                "status": "zero_overlap_days",
                "common_rows": 0,
                "identical_reused_fold": False,
                "reused_window_ids": reused_windows,
            }
            continue

        new_aligned = new_m.join(common_keys, on=join_keys, how="semi")
        prev_aligned = prev_m.join(common_keys, on=join_keys, how="semi")

        new_table = pool_score_table(new_aligned, pool_by_date, models=(member,))
        prev_table = pool_score_table(prev_aligned, pool_by_date, models=(member,))

        rec_new_ne, rec_new_ne_drops = _net_excess_daily_detailed(new_table, cost)
        rec_old_ne, rec_old_ne_drops = _net_excess_daily_detailed(prev_table, cost)
        rec_ne_days, rec_ne_drop_meta = _paired_series_detailed(
            rec_new_ne, rec_old_ne, new_dropped=rec_new_ne_drops, old_dropped=rec_old_ne_drops
        )
        series_items.append(
            {"check": "recipe", "member": member, "metric": "net_excess", "days": rec_ne_days}
        )
        drop_details[("recipe", member, "net_excess")] = rec_ne_drop_meta

        rec_new_ric, rec_new_ric_drops = _residual_ic_daily_detailed(new_table, new_factors)
        rec_old_ric, rec_old_ric_drops = _residual_ic_daily_detailed(prev_table, prev_factors)
        rec_ric_days, rec_ric_drop_meta = _paired_series_detailed(
            rec_new_ric, rec_old_ric, new_dropped=rec_new_ric_drops, old_dropped=rec_old_ric_drops
        )
        series_items.append(
            {"check": "recipe", "member": member, "metric": "residual_ic", "days": rec_ric_days}
        )
        drop_details[("recipe", member, "residual_ic")] = rec_ric_drop_meta

        if arm_eval_new_factors is not None:
            crosschecks[f"recipe:{member}:new"] = _crosscheck_summary(
                rec_new_ric, residual_ic_daily(new_table, arm_eval_new_factors)
            )
        if arm_eval_prev_factors is not None:
            crosschecks[f"recipe:{member}:prev"] = _crosscheck_summary(
                rec_old_ric, residual_ic_daily(prev_table, arm_eval_prev_factors)
            )

        all_diffs = [row["diff"] for row in rec_ne_days] + [row["diff"] for row in rec_ric_days]
        identical_reused = bool(all_diffs) and all(abs(d) == 0.0 for d in all_diffs)
        recipe_members[member] = {
            "status": "identical_reused_fold" if identical_reused else "compared",
            "common_rows": int(common_keys.height),
            "identical_reused_fold": identical_reused,
            "reused_window_ids": reused_windows,
        }

    # ADDENDUM §C payload: strictly these 4 keys only (no metrics, no extra provenance).
    series_payload = {
        "kind": KIND,
        "cohort_id": cohort,
        "lifecycle_receipt_sha256": lifecycle_receipt_sha256,
        "series": series_items,
    }
    diag_payload = diagnostics(
        series_payload,
        hac_level=hac_level,
        min_paired_days=min_paired_days,
        min_upper_bound=min_upper_bound,
        drop_details=drop_details,
        composition_meta=composition_meta,
        recipe_members=recipe_members,
        crosscheck_arm_eval=crosschecks if crosschecks else {"status": "not_provided"},
    )
    return series_payload, diag_payload


def _prep_manifest_checksum(manifest: dict[str, Any]) -> str:
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    return hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest()


def load_prep_neutralizer_factors(
    bucket: Any,
    prep_gcs_prefix: str,
    *,
    dates: set[str] | None = None,
    columns: tuple[str, ...] = NEUTRALIZER_COLUMNS,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Load only the neutralizer columns from a checksum-verified canonical adjusted prep prefix.

    Reads <prep_gcs_prefix>/prep/manifest.json, feature_names.json, and batch_*.npz (verifying
    manifest_checksum and every batch sha256 against output_checksums).
    """
    prefix = str(prep_gcs_prefix or "").strip().rstrip("/")
    if not prefix:
        raise ValueError("prep_gcs_prefix_required")
    manifest_path = f"{prefix}/prep/manifest.json"
    manifest_raw = bucket.blob(manifest_path).download_as_bytes()
    manifest = json.loads(manifest_raw.decode("utf-8").lstrip("\ufeff"))
    expected_checksum = _prep_manifest_checksum(manifest)
    if manifest.get("manifest_checksum") != expected_checksum or manifest.get("status") != "ready":
        raise ValueError(f"prep_manifest_invalid:{manifest_path}")

    fn_path = f"{prefix}/prep/feature_names.json"
    fn_raw = bucket.blob(fn_path).download_as_bytes()
    feature_names = json.loads(fn_raw.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(feature_names, list):
        raise ValueError(f"prep_feature_names_invalid:{fn_path}")
    name_to_idx = {str(name): idx for idx, name in enumerate(feature_names)}
    missing_cols = [col for col in columns if col not in name_to_idx]
    if missing_cols:
        raise ValueError("prep_neutralizer_columns_missing:" + ",".join(missing_cols))
    col_indices = [name_to_idx[col] for col in columns]

    batch_rows = [int(v) for v in (manifest.get("batch_rows") or [])]
    batch_count = len(batch_rows) if batch_rows else int(manifest.get("batch_count") or 0)
    if batch_count < 1:
        raise ValueError(f"prep_batch_inventory_invalid:{manifest_path}")
    output_checksums = manifest.get("output_checksums") or {}

    date_parts: list[np.ndarray] = []
    sym_parts: list[np.ndarray] = []
    val_parts: list[np.ndarray] = []
    needed = {str(d)[:10] for d in dates} if dates is not None else None

    for i in range(batch_count):
        batch_path = f"{prefix}/prep/batch_{i}.npz"
        raw = bucket.blob(batch_path).download_as_bytes()
        expected_batch_sha = str(output_checksums.get(batch_path) or "")
        if not expected_batch_sha or _sha256_bytes(raw) != expected_batch_sha:
            raise ValueError(f"prep_batch_checksum_mismatch:{batch_path}")
        with np.load(io.BytesIO(raw), allow_pickle=True) as z:
            b_dates = np.asarray(z["dates"]).reshape(-1).astype(str)
            b_dates = np.asarray([d[:10] for d in b_dates], dtype=object)
            b_syms = np.asarray(z["symbols"]).reshape(-1).astype(str)
            b_X = np.asarray(z["X"])
            if b_X.ndim != 2 or b_X.shape[1] != len(feature_names):
                raise ValueError(f"prep_batch_shape_mismatch:{batch_path}")
            if batch_rows and len(b_dates) != batch_rows[i]:
                raise ValueError(f"prep_batch_rows_mismatch:{batch_path}")
            if needed is not None:
                mask = np.asarray([d in needed for d in b_dates], dtype=bool)
                if not mask.any():
                    continue
                b_dates = b_dates[mask]
                b_syms = b_syms[mask]
                b_vals = b_X[mask][:, col_indices].astype(np.float64, copy=False)
            else:
                b_vals = b_X[:, col_indices].astype(np.float64, copy=False)
            date_parts.append(b_dates)
            sym_parts.append(b_syms)
            val_parts.append(b_vals)

    if date_parts:
        all_dates = np.concatenate(date_parts)
        all_syms = np.concatenate(sym_parts)
        all_vals = np.vstack(val_parts)
        frame_data: dict[str, Any] = {
            "prediction_date": all_dates.tolist(),
            "symbol": all_syms.tolist(),
        }
        for pos, col in enumerate(columns):
            frame_data[col] = all_vals[:, pos]
        frame = pl.DataFrame(frame_data)
    else:
        schema: dict[str, Any] = {"prediction_date": pl.String, "symbol": pl.String}
        for col in columns:
            schema[col] = pl.Float64
        frame = pl.DataFrame(schema=schema)

    receipt = {
        "prep_gcs_prefix": prefix,
        "manifest_path": manifest_path,
        "manifest_checksum": expected_checksum,
        "feature_names_path": fn_path,
        "feature_names_sha256": _sha256_bytes(fn_raw),
        "batch_count": batch_count,
        "columns": list(columns),
        "rows_loaded": int(frame.height),
    }
    return frame, receipt


def load_pool_from_json(
    path: str | Path,
    *,
    expected_membership_sha256: str | None = None,
) -> tuple[dict[str, set[str]], dict[str, Any]]:
    """Load an attested L2 pool snapshot from local JSON ({date: [symbols...]}) with optional sha check."""
    p = Path(path)
    raw = p.read_bytes()
    doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(doc, dict):
        raise ValueError("pool_json_invalid")
    pool: dict[str, set[str]] = {}
    for day, syms in doc.items():
        if not isinstance(syms, list):
            raise ValueError(f"pool_json_invalid_day:{day}")
        pool[str(day)[:10]] = {str(s) for s in syms}
    membership_sha = canonical_checksum({d: sorted(s) for d, s in sorted(pool.items())})
    if expected_membership_sha256 and membership_sha != expected_membership_sha256:
        raise ValueError(f"pool_membership_sha256_mismatch:{membership_sha}!={expected_membership_sha256}")
    return pool, {
        "source": f"local_json:{p}",
        "days": len(pool),
        "rows": int(sum(len(s) for s in pool.values())),
        "membership_sha256": membership_sha,
        "file_sha256": _sha256_bytes(raw),
    }


def _read_gcs_json(bucket: Any, path: str) -> tuple[Any, str]:
    raw = bucket.blob(path).download_as_bytes()
    return json.loads(raw.decode("utf-8").lstrip("\ufeff")), _sha256_bytes(raw)


def _is_object_not_found(exc: BaseException) -> bool:
    """Return True only for genuine missing-object errors (GCS 404 NotFound / FileNotFoundError).

    Transient read failures (5xx, timeouts, connection errors) and content/checksum/schema
    errors return False so callers propagate them unchanged for retry or diagnosis (SPEC §14-2/§14-10).
    """
    if isinstance(exc, FileNotFoundError):
        return True
    try:
        from google.api_core.exceptions import NotFound as _GcsNotFound
    except Exception:  # pragma: no cover - optional google-api-core in lightweight envs
        _GcsNotFound = ()
    if _GcsNotFound and isinstance(exc, _GcsNotFound):
        return True
    if type(exc).__name__ == "NotFound":
        return True
    for attr in ("code", "status_code"):
        val = getattr(exc, attr, None)
        if val == 404 and not isinstance(val, bool):
            return True
    return False


def _load_serving_model_order(
    serving_snapshot: Any,
    *,
    bucket: Any,
    prev_cohort: str,
    storage_client: Any = None,
) -> tuple[tuple[str, ...], dict[str, Any]]:
    """Resolve serving model_order from an in-memory snapshot, local JSON, GCS URI/path, or 'prev-bundle'."""
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    if isinstance(serving_snapshot, (dict, list, tuple)):
        raw_canonical = json.dumps(
            serving_snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        return extract_serving_model_order(serving_snapshot), {
            "source": "in_memory_snapshot",
            "sha256": _sha256_bytes(raw_canonical),
        }

    if isinstance(serving_snapshot, Path):
        raw = serving_snapshot.read_bytes()
        payload = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
        return extract_serving_model_order(payload), {
            "source": f"file:{serving_snapshot}",
            "sha256": _sha256_bytes(raw),
        }

    if not isinstance(serving_snapshot, str) or not serving_snapshot.strip():
        raise ValueError("serving_snapshot_invalid")

    source = serving_snapshot
    if source == "prev-bundle":
        blob_path = f"{BUNDLE_PREFIX}/{prev_cohort}/bundle.json"
        payload, sha = _read_gcs_json(bucket, blob_path)
        return extract_serving_model_order(payload), {"source": f"gcs:{blob_path}", "sha256": sha}

    if source.startswith("gs://"):
        without_scheme = source[len("gs://") :]
        parts = without_scheme.split("/", 1)
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"invalid_gcs_uri:{source}")
        target_bucket_name, blob_path = parts
        if getattr(bucket, "name", None) == target_bucket_name:
            target_bucket = bucket
        elif storage_client is not None:
            target_bucket = storage_client.bucket(target_bucket_name)
        else:
            from google.cloud import storage

            target_bucket = storage.Client().bucket(target_bucket_name)
        payload, sha = _read_gcs_json(target_bucket, blob_path)
        return extract_serving_model_order(payload), {"source": source, "sha256": sha}

    local_path = Path(source)
    if local_path.is_file():
        raw = local_path.read_bytes()
        payload = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
        return extract_serving_model_order(payload), {"source": f"file:{local_path}", "sha256": _sha256_bytes(raw)}

    payload, sha = _read_gcs_json(bucket, source.lstrip("/"))
    return extract_serving_model_order(payload), {"source": f"gcs:{source.lstrip('/')}", "sha256": sha}


def _load_cohort_oof(
    bucket: Any,
    bundle: dict[str, Any],
) -> tuple[dict[str, Any], Any, Any, dict[str, Any]]:
    from services.active8_oof_cohort_materializer import load_oof_prediction_rows, load_verified_oof_manifest
    from services.r33_monthly_lifecycle import load_raw_open_close, oof_frame
    from services.r33_oof_checks import entry_limit_up_rows
    from services.r33_roster_selection import candidate_oof

    manifest, _ = load_verified_oof_manifest(
        bundle["manifest_path"], bucket=bucket, require_formal_lineage=True
    )
    preds = load_oof_prediction_rows(manifest, bucket=bucket)
    dates = sorted({str(row["prediction_date"])[:10] for row in preds})
    if not dates:
        raise ValueError(f"cohort_oof_empty:{bundle.get('cohort_id')}")
    prices, price_receipt = load_raw_open_close(
        bucket, manifest["sequence_gcs_prefix"], start=dates[0]
    )
    family = oof_frame(preds, entry_limit_up_rows(prices))
    oof, _, _ = candidate_oof(manifest, bucket=bucket, family=family)
    return manifest, oof, prices, price_receipt


def _resolve_policy_thresholds(
    policy: dict[str, Any] | str | Path | None,
    *,
    allow_none: bool = False,
) -> tuple[dict[str, Any] | None, str | None, str | None]:
    if policy is None:
        if allow_none:
            return None, None, None
        raise ValueError("nonregression_policy_required")
    if isinstance(policy, (str, Path)):
        thresholds, sha = load_l3_policy_thresholds(policy)
        return thresholds, sha, str(policy)
    if isinstance(policy, dict):
        thresholds = extract_nonregression_thresholds(policy)
        return thresholds, canonical_checksum(policy), None
    raise ValueError("nonregression_policy_invalid")


def build_for_cohort(
    new_cohort: str,
    prior_cohort: str,
    serving_snapshot: Any,
    *,
    gcs: Any,
    policy: dict[str, Any] | str | Path | None,
    pool_by_date: dict[str, set[str]] | None = None,
    pool_json_path: str | Path | None = None,
    ops_query: Any = None,
    storage_client: Any = None,
    cohort_loader: Any = None,
    allow_unevaluated_policy: bool = False,
) -> dict[str, Any]:
    """Service entrypoint to build l3_monthly_nonregression series and diagnostics for a cohort.

    Shared by the auto-promotion engine and the thin CLI wrapper build_l3_nonregression_series.py.
    Fail-closed on missing prior cohort artifacts/OOF, missing policy thresholds, cost mismatches,
    pool membership sha mismatch, or semantic version mismatch.
    """
    from services.r33_calibration_job import load_l2_pool
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    new_id = str(new_cohort or "").strip()
    prior_id = str(prior_cohort or "").strip()
    if not new_id:
        raise ValueError("new_cohort_required")
    if not prior_id:
        raise ValueError("prior_oof_missing:prior_cohort_required")
    if gcs is None:
        raise ValueError("gcs_bucket_required")

    l3_policy, policy_sha, policy_path_str = _resolve_policy_thresholds(
        policy, allow_none=allow_unevaluated_policy
    )

    new_prefix = f"{BUNDLE_PREFIX}/{new_id}"
    prev_prefix = f"{BUNDLE_PREFIX}/{prior_id}"

    new_bundle, new_bundle_sha = _read_gcs_json(gcs, f"{new_prefix}/bundle.json")
    try:
        prev_bundle, prev_bundle_sha = _read_gcs_json(gcs, f"{prev_prefix}/bundle.json")
    except Exception as exc:
        if _is_object_not_found(exc):
            raise ValueError(f"prior_oof_missing:bundle_not_found:{prev_prefix}/bundle.json") from exc
        raise
    new_oof_checks, new_oof_checks_sha = _read_gcs_json(gcs, f"{new_prefix}/oof_checks.json")
    new_selection, new_selection_sha = _read_gcs_json(gcs, f"{new_prefix}/roster_selection.json")

    round_trip_cost, gate_cost_receipt = extract_gate_round_trip_cost(new_oof_checks)
    if (
        new_oof_checks.get("manifest_checksum")
        and new_bundle.get("manifest_checksum")
        and new_oof_checks["manifest_checksum"] != new_bundle["manifest_checksum"]
    ):
        raise ValueError("new_oof_checks_bundle_manifest_mismatch")
    new_models = extract_serving_model_order(new_selection)
    if (new_bundle.get("calibration") or {}).get("model_order"):
        bundle_models = extract_serving_model_order(new_bundle)
        if bundle_models != new_models:
            raise ValueError("new_bundle_roster_selection_mismatch")
    serving_models, serving_source_receipt = _load_serving_model_order(
        serving_snapshot,
        bucket=gcs,
        prev_cohort=prior_id,
        storage_client=storage_client,
    )

    loader = cohort_loader or _load_cohort_oof
    new_manifest, new_oof, new_prices, new_price_receipt = loader(gcs, new_bundle)
    try:
        prev_manifest, prev_oof, prev_prices, prev_price_receipt = loader(gcs, prev_bundle)
    except ValueError as exc:
        msg = str(exc)
        if "prior_oof_missing" in msg:
            raise
        if msg.startswith("cohort_oof_empty"):
            raise ValueError(f"prior_oof_missing:{prior_id}:{exc}") from exc
        raise
    except Exception as exc:
        if _is_object_not_found(exc):
            raise ValueError(f"prior_oof_missing:{prior_id}:{exc}") from exc
        raise

    if prev_oof is None or prev_oof.height == 0:
        raise ValueError(f"prior_oof_missing:{prior_id}")

    new_dates = sorted(set(new_oof["prediction_date"].to_numpy().astype(str)))
    prev_dates = sorted(set(prev_oof["prediction_date"].to_numpy().astype(str)))
    if not new_dates:
        raise ValueError(f"cohort_oof_empty:{new_id}")
    if not prev_dates:
        raise ValueError(f"prior_oof_missing:{prior_id}")
    all_dates = sorted(set(new_dates) | set(prev_dates))
    oof_end = new_dates[-1]

    sealed_pool_sha = ((new_oof_checks.get("pool") or {}).get("membership_sha256")) or (
        ((new_bundle.get("calibration") or {}).get("inputs") or {}).get("pool") or {}
    ).get("membership_sha256")

    if pool_by_date is not None:
        pool_map = {str(d)[:10]: {str(s) for s in syms} for d, syms in pool_by_date.items()}
        pool_receipt: dict[str, Any] = {
            "source": "in_memory_pool",
            "days": len(pool_map),
            "rows": int(sum(len(s) for s in pool_map.values())),
            "membership_sha256": canonical_checksum({d: sorted(s) for d, s in sorted(pool_map.items())}),
        }
    elif pool_json_path is not None:
        pool_map, pool_receipt = load_pool_from_json(pool_json_path)
    else:
        if ops_query is None:
            from services.d1_domain_client import D1DataDomain, client_proxy_for_domain

            ops_query = client_proxy_for_domain(D1DataDomain.OPS).query
        pool_map, pool_receipt = load_l2_pool(ops_query, start=all_dates[0], end=all_dates[-1])

    # Verify the new cohort's date slice matches its sealed pool membership sha256 when available.
    if sealed_pool_sha:
        new_slice = {d: sorted(pool_map[d]) for d in sorted(pool_map) if new_dates[0] <= d <= new_dates[-1]}
        actual_new_sha = canonical_checksum(new_slice)
        if actual_new_sha != sealed_pool_sha:
            raise ValueError(f"pool_membership_sha256_mismatch:{actual_new_sha}!={sealed_pool_sha}")

    new_factors, new_prep_receipt = load_prep_neutralizer_factors(
        gcs, new_manifest["prep_gcs_prefix"], dates=set(new_dates)
    )
    prev_factors, prev_prep_receipt = load_prep_neutralizer_factors(
        gcs, prev_manifest["prep_gcs_prefix"], dates=set(prev_dates)
    )

    arm_eval_new = price_derived_neutralizers(new_prices) if new_prices is not None and new_prices.height else None
    arm_eval_prev = price_derived_neutralizers(prev_prices) if prev_prices is not None and prev_prices.height else None

    series_payload, diag_payload = build_series(
        cohort_id=new_id,
        lifecycle_receipt_sha256=new_bundle_sha,
        new_oof=new_oof,
        prev_oof=prev_oof,
        new_models=new_models,
        serving_models=serving_models,
        pool_by_date=pool_map,
        new_factors=new_factors,
        prev_factors=prev_factors,
        round_trip_cost=round_trip_cost,
        new_manifest=new_manifest,
        prev_manifest=prev_manifest,
        arm_eval_new_factors=arm_eval_new,
        arm_eval_prev_factors=arm_eval_prev,
        hac_level=l3_policy["hac_level"] if l3_policy else None,
        min_paired_days=l3_policy["min_paired_days"] if l3_policy else None,
        min_upper_bound=l3_policy["min_upper_bound"] if l3_policy else None,
    )

    return {
        "series": series_payload,
        "diagnostics": diag_payload,
        "new_cohort_id": new_id,
        "prev_cohort_id": prior_id,
        "lifecycle_receipt_sha256": new_bundle_sha,
        "new_bundle_sha256": new_bundle_sha,
        "prev_bundle_sha256": prev_bundle_sha,
        "oof_end": oof_end,
        "new_oof_date_range": [new_dates[0], new_dates[-1]],
        "prev_oof_date_range": [prev_dates[0], prev_dates[-1]],
        "new_models": list(new_models),
        "serving_models": list(serving_models),
        "serving_model_order_source": serving_source_receipt,
        "gate_cost_receipt": gate_cost_receipt,
        "inputs": {
            "new_bundle_path": f"{new_prefix}/bundle.json",
            "new_bundle_sha256": new_bundle_sha,
            "prev_bundle_path": f"{prev_prefix}/bundle.json",
            "prev_bundle_sha256": prev_bundle_sha,
            "new_oof_checks_path": f"{new_prefix}/oof_checks.json",
            "new_oof_checks_sha256": new_oof_checks_sha,
            "new_roster_selection_path": f"{new_prefix}/roster_selection.json",
            "new_roster_selection_sha256": new_selection_sha,
            "new_manifest_checksum": new_manifest.get("manifest_checksum"),
            "prev_manifest_checksum": prev_manifest.get("manifest_checksum"),
            "new_prep": new_prep_receipt,
            "prev_prep": prev_prep_receipt,
            "new_prices": new_price_receipt,
            "prev_prices": prev_price_receipt,
            "pool": pool_receipt,
            "policy_path": policy_path_str,
            "policy_sha256": policy_sha,
        },
        "policy_thresholds": l3_policy,
        "policy_sha256": policy_sha,
        "would_block_cutover": diag_payload.get("would_block_cutover"),
        "blocking_series": diag_payload.get("blocking_series", []),
        "recipe_members": diag_payload.get("recipe_members", {}),
    }
