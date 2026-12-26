"""Synthetic unit tests for R33 monthly non-regression series producer (Card #619).

Pure synthetic data; zero GCS, D1, or network calls.
Includes local PR #557 format compatibility check loaded via `git show` from
origin/gemini/r4-gate-decision-identity-v2 without importing tools/live into main.
"""
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import math
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path
from statistics import NormalDist

import numpy as np
import polars as pl
import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_ML_CONTROLLER = _REPO_ROOT / "ml-controller"
if str(_ML_CONTROLLER) not in sys.path:
    sys.path.insert(0, str(_ML_CONTROLLER))

from scripts import build_l3_nonregression_series as cli_mod
from services import r33_degradation_check as dc
from services.r33_calibration_job import pool_score_table
from services.r33_isotonic_calibration import checksum as canonical_checksum
from services.r33_oof_checks import _score_checks

# Reference HAC90 upper bound formula copied from r33_oof_checks.py:50-57 (ADDENDUM §C)
# ONLY inside tests for parity verification (never copied in production code).
def _reference_hac_upper(values, level: float) -> float:
    a = np.asarray(values, dtype=float)
    n = len(a)
    c = a - a.mean()
    lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
    lrv = c @ c / n + sum(2 * (1 - k / (lags + 1)) * (c[k:] @ c[:-k] / n) for k in range(1, lags + 1))
    half = NormalDist().inv_cdf(level) * math.sqrt(max(lrv, 0.0) / n)
    return float(a.mean() + half)


def _trading_days(start: date, count: int) -> list[str]:
    days: list[str] = []
    cur = start
    while len(days) < count:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    return days


def _make_synthetic_universe(
    *,
    n_days: int = 36,
    n_stocks: int = 24,
    models: tuple[str, ...] = ("LightGBM", "ExtraTrees", "TabM"),
    seed: int = 42,
    model_signal_strength: dict[str, float] | None = None,
    start_day: date = date(2026, 9, 1),
) -> tuple[pl.DataFrame, pl.DataFrame, dict[str, set[str]], pl.DataFrame]:
    """Generate aligned synthetic OOF, prep factors, L2 pool, and raw prices."""
    rng = np.random.default_rng(seed)
    horizon = 5
    cal = _trading_days(start_day, n_days + horizon + 2)
    pred_days = cal[:n_days]
    symbols = [f"{2000 + i}" for i in range(n_stocks)]
    strengths = model_signal_strength or {m: 0.75 for m in models}

    oof_rows: list[dict] = []
    factor_rows: list[dict] = []
    price_rows: list[dict] = []
    pool_by_date: dict[str, set[str]] = {}

    close_levels = np.full(n_stocks, 100.0, dtype=float)
    for d_idx, day in enumerate(pred_days):
        known_day = cal[d_idx + horizon]
        f_ret5 = rng.normal(0.0, 0.03, size=n_stocks)
        f_ret20 = rng.normal(0.0, 0.08, size=n_stocks)
        f_beta = rng.normal(1.0, 0.25, size=n_stocks)
        alpha = rng.normal(0.0, 0.025, size=n_stocks)
        target = 0.04 * alpha + 0.005 * f_ret5 + rng.normal(0.0, 0.008, size=n_stocks)
        # Keep realistic positive tail so crossfit picks clear round-trip cost cleanly.
        target = target + 0.012 * (alpha > np.median(alpha))
        pool_by_date[day] = set(symbols)

        daily_ret = rng.normal(0.0005, 0.015, size=n_stocks)
        close_levels = close_levels * (1.0 + daily_ret)

        for s_idx, sym in enumerate(symbols):
            factor_rows.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "return_5d": float(f_ret5[s_idx]),
                    "l1_return20d": float(f_ret20[s_idx]),
                    "beta_mkt_60d": float(f_beta[s_idx]),
                }
            )
            price_rows.append(
                {
                    "date": day,
                    "symbol": sym,
                    "open": float(close_levels[s_idx] * 0.999),
                    "close": float(close_levels[s_idx]),
                }
            )
            for model in models:
                s = float(strengths.get(model, 0.75))
                noise = float(rng.normal(0.0, 0.01))
                score = s * float(alpha[s_idx]) + 0.1 * float(f_ret5[s_idx]) + noise
                oof_rows.append(
                    {
                        "prediction_date": day,
                        "symbol": sym,
                        "model_name": model,
                        "raw_score": score,
                        "target_return": float(target[s_idx]),
                        "label_known_date": known_day,
                        "entry_limit_up": False,
                    }
                )

    return pl.DataFrame(oof_rows), pl.DataFrame(factor_rows), pool_by_date, pl.DataFrame(price_rows)


def _sample_manifest(
    *,
    schema_version: str = "active8-oof-cohort-manifest-v5",
    target_semantic: str = "canonical-adjusted-net-return-5d-v1",
    feature_semantic: str = "formal131-without-unverified-daily-owners-v1",
    roundtrip_cost_bps: float = 18.0,
    reused_window_ids: tuple[int, ...] = (),
) -> dict:
    windows = [
        {"window_id": wid, **({"source_cohort_id": "prev-cohort"} if wid in reused_window_ids else {})}
        for wid in range(1, 5)
    ]
    return {
        "schema_version": schema_version,
        "prep_manifest": {
            "target_semantic_version": target_semantic,
            "feature_semantic_version": feature_semantic,
            "roundtrip_cost_bps": roundtrip_cost_bps,
        },
        "sequence_manifest": {
            "target_semantic_version": target_semantic,
        },
        "windows": windows,
    }


def _gate_cost_receipt(commission: float = 0.001425, tax: float = 0.003) -> dict:
    rtc = commission + (commission + tax)
    return {
        "commission": commission,
        "tax": tax,
        "round_trip_cost": rtc,
        "owner": "trading:config.fees(buy_cost+sell_cost)",
        "source": "test",
    }


def test_net_excess_parity_matches_oof_checks_within_1e12():
    oof, _, pool, _ = _make_synthetic_universe(n_days=40, n_stocks=25, seed=7)
    cost = _gate_cost_receipt()["round_trip_cost"]
    table = pool_score_table(oof, pool, models=("LightGBM", "ExtraTrees", "TabM"))

    daily = dc.net_excess_daily(table, cost)
    assert len(daily) > 0

    ref = _score_checks(table, set(table["day_rows"]), cost)["net_of_cost"]
    vals = np.asarray([daily[d] for d in sorted(daily)], dtype=float)
    assert len(vals) == ref["n"]
    assert abs(float(vals.mean()) - float(ref["mean"])) <= 1e-12
    se = float(vals.std(ddof=1) / math.sqrt(len(vals)))
    assert abs(se - float(ref["se"])) <= 1e-12


def test_residual_ic_neutralizer_linear_combination_is_zero_or_dropped():
    # Case 1: Pure linear combination of a uniform-grid neutralizer -> constant residual (dropped).
    n_days = 15
    n_stocks = 20
    cal = _trading_days(date(2026, 8, 3), n_days + 7)
    grid = np.linspace(-2.0, 2.0, n_stocks)
    oof_rows = []
    fac_rows = []
    pool: dict[str, set[str]] = {}
    for d_i in range(n_days):
        day = cal[d_i]
        known = cal[d_i + 5]
        pool[day] = {f"S{i:02d}" for i in range(n_stocks)}
        for i in range(n_stocks):
            sym = f"S{i:02d}"
            f5 = float(grid[i])
            oof_rows.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "model_name": "LightGBM",
                    "raw_score": 2.5 * f5 - 0.3,
                    "target_return": 0.02 * f5,
                    "label_known_date": known,
                    "entry_limit_up": False,
                }
            )
            fac_rows.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "return_5d": f5,
                    "l1_return20d": float(np.sin(i)),
                    "beta_mkt_60d": 1.0 + 0.1 * float(np.cos(i)),
                }
            )
    table_exact = pool_score_table(pl.DataFrame(oof_rows), pool, models=("LightGBM",))
    ric_exact, drops_exact = dc._residual_ic_daily_detailed(table_exact, pl.DataFrame(fac_rows))
    assert ric_exact == {}
    assert all(reason == "constant_residual" for reason in drops_exact.values())

    # Case 2: Score = odd neutralizer f_odd + even periodic perturbation (strictly even so
    # orthogonal to f_odd, large enough to produce non-trivial rank swaps -> non-zero residual).
    # Raw Spearman(score, excess=f_odd) > 0.70, while OLS residual against [1, z(f_odd), ...]
    # is purely even -> Spearman(resid, f_odd) == 0.0 (catches M3 immediately).
    oof_rows2 = []
    fac_rows2 = []
    f_odd = np.linspace(-1.0, 1.0, n_stocks)
    g_even = np.cos(2.0 * np.pi * f_odd)
    score_vec = f_odd + 0.65 * g_even
    for d_i in range(n_days):
        day = cal[d_i]
        known = cal[d_i + 5]
        for i in range(n_stocks):
            sym = f"S{i:02d}"
            oof_rows2.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "model_name": "LightGBM",
                    "raw_score": float(score_vec[i]),
                    "target_return": float(0.05 * f_odd[i]),
                    "label_known_date": known,
                    "entry_limit_up": False,
                }
            )
            fac_rows2.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "return_5d": float(f_odd[i]),
                    "l1_return20d": 0.0,
                    "beta_mkt_60d": 1.0,
                }
            )
    from scipy.stats import spearmanr as _spearmanr

    table_orth = pool_score_table(pl.DataFrame(oof_rows2), pool, models=("LightGBM",))
    raw_ic = float(_spearmanr(score_vec, f_odd)[0])
    assert raw_ic > 0.70
    ric_orth = dc.residual_ic_daily(table_orth, pl.DataFrame(fac_rows2))
    assert len(ric_orth) == n_days
    for day, val in ric_orth.items():
        assert abs(val) < 0.05, f"expected near-zero residual_ic on {day}, got {val}"

    # Case 3: pool < 6 rows dropped with pool_rows_below_min.
    small_pool = {d: {f"S{i:02d}" for i in range(5)} for d in pool}
    table_small = pool_score_table(pl.DataFrame(oof_rows2), small_pool, models=("LightGBM",))
    ric_small, drops_small = dc._residual_ic_daily_detailed(table_small, pl.DataFrame(fac_rows2))
    assert ric_small == {}
    assert all(reason == "pool_rows_below_min" for reason in drops_small.values())


def test_paired_series_diff_direction_intersection_sorting_and_non_finite():
    old = {
        "2026-11-05": 0.010,
        "2026-11-03": 0.020,
        "2026-11-04": float("nan"),
        "2026-11-01": 0.005,
        "2026-11-06": 0.015,
    }
    new = {
        "2026-11-06": float("inf"),
        "2026-11-03": 0.021,
        "2026-11-05": 0.011,
        "2026-11-04": 0.030,
        "2026-11-07": 0.040,
    }
    days, meta = dc._paired_series_detailed(new, old)
    assert [row["date"] for row in days] == ["2026-11-03", "2026-11-05"]
    for row in days:
        assert row["diff"] == pytest.approx(0.001, abs=1e-12)
    assert meta["non_finite_days"] == 2
    assert meta["non_finite_dates"] == ["2026-11-04", "2026-11-06"]
    assert meta["only_new_days"] == 1
    assert meta["only_old_days"] == 1
    assert dc.paired_series(new, old) == days


def test_build_series_composition_recipe_new_member_and_identical_members():
    oof_new, fac_new, pool, prices = _make_synthetic_universe(
        n_days=34,
        n_stocks=24,
        models=("LightGBM", "ExtraTrees", "TabM", "ALSTM"),
        seed=11,
        model_signal_strength={"LightGBM": 0.9, "ExtraTrees": 0.8, "TabM": 0.7, "ALSTM": 0.85},
    )
    # prev_oof does NOT have ALSTM (new member), and LightGBM/ExtraTrees differ slightly.
    oof_prev, fac_prev, _, _ = _make_synthetic_universe(
        n_days=34,
        n_stocks=24,
        models=("LightGBM", "ExtraTrees", "TabM"),
        seed=19,
        model_signal_strength={"LightGBM": 0.6, "ExtraTrees": 0.6, "TabM": 0.6},
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    bundle_sha = "a" * 64
    arm_fac = dc.price_derived_neutralizers(prices)

    series_payload, diag = dc.build_series(
        cohort_id="cohort-202701",
        lifecycle_receipt_sha256=bundle_sha,
        new_oof=oof_new,
        prev_oof=oof_prev,
        new_models=("LightGBM", "ExtraTrees", "ALSTM"),
        serving_models=("LightGBM", "ExtraTrees", "TabM"),
        pool_by_date=pool,
        new_factors=fac_new,
        prev_factors=fac_prev,
        round_trip_cost=cost,
        new_manifest=_sample_manifest(),
        prev_manifest=_sample_manifest(),
        arm_eval_new_factors=arm_fac,
        arm_eval_prev_factors=arm_fac,
        hac_level=0.90,
        min_paired_days=20,
        min_upper_bound=0.0,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )

    # Strictly ADDENDUM §C keys only (no metrics, no provenance).
    assert set(series_payload.keys()) == {"kind", "cohort_id", "lifecycle_receipt_sha256", "series"}
    assert series_payload["kind"] == "l3_monthly_nonregression"
    comp = [s for s in series_payload["series"] if s["check"] == "composition"]
    rec = [s for s in series_payload["series"] if s["check"] == "recipe"]
    assert len(comp) == 2
    assert {s["metric"] for s in comp} == {"net_excess", "residual_ic"}
    assert all(s["member"] is None for s in comp)

    # ALSTM is a new member -> no recipe series, diagnostics marks no_prior_oof.
    rec_members = {s["member"] for s in rec}
    assert rec_members == {"LightGBM", "ExtraTrees"}
    assert len(rec) == 4
    assert diag["recipe_members"]["ALSTM"]["status"] == "no_prior_oof"
    assert diag["policy"]["evaluated"] is True
    assert diag["crosscheck_arm_eval"]["composition_new"]["status"] == "computed"

    # Identical composition members -> diff all 0 and diagnostics marks identical_members.
    series_same, diag_same = dc.build_series(
        cohort_id="cohort-202701",
        lifecycle_receipt_sha256=bundle_sha,
        new_oof=oof_new,
        prev_oof=oof_prev,
        new_models=("LightGBM", "ExtraTrees"),
        serving_models=("LightGBM", "ExtraTrees"),
        pool_by_date=pool,
        new_factors=fac_new,
        prev_factors=fac_prev,
        round_trip_cost=cost,
        hac_level=0.90,
        min_paired_days=20,
        min_upper_bound=0.0,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    comp_same = [s for s in series_same["series"] if s["check"] == "composition"]
    assert len(comp_same) == 2
    for s in comp_same:
        assert len(s["days"]) > 0
        assert all(row["diff"] == 0.0 for row in s["days"])
    assert diag_same["composition"]["identical_members"] is True
    assert diag_same["composition"]["status"] == "identical_members"


def test_all_new_members_zero_recipe_series_and_diagnostics_note():
    from services import r33_switch

    oof_new, fac_new, pool, _ = _make_synthetic_universe(
        n_days=30, n_stocks=20, models=("LightGBM", "ALSTM"), seed=23
    )
    oof_prev, fac_prev, _, _ = _make_synthetic_universe(
        n_days=30, n_stocks=20, models=("LightGBM",), seed=29
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    bundle_sha = "b" * 64
    series_payload, diag = dc.build_series(
        cohort_id="cohort-all-new",
        lifecycle_receipt_sha256=bundle_sha,
        new_oof=oof_new,
        prev_oof=oof_prev,
        new_models=("ALSTM",),
        serving_models=("LightGBM",),
        pool_by_date=pool,
        new_factors=fac_new,
        prev_factors=fac_prev,
        round_trip_cost=cost,
        hac_level=0.90,
        min_paired_days=20,
        min_upper_bound=0.0,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    rec = [s for s in series_payload["series"] if s["check"] == "recipe"]
    assert rec == []
    assert diag["recipe_members"]["ALSTM"]["status"] == "no_prior_oof"
    assert any("recipe check exempt" in note and "no_prior_oof" in note for note in diag["notes"])
    assert not any("kind_missing:recipe" in note for note in diag["notes"])

    # End-to-end producer -> verifier (Wei 12/05 #15: all new members exempt from recipe check).
    raw = (json.dumps(series_payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    verified = r33_switch.check_nonregression_receipt(
        raw,
        expected_sha256=hashlib.sha256(raw).hexdigest(),
        cohort_id="cohort-all-new",
        bundle_sha256=bundle_sha,
        roster=("ALSTM",),
        hac_level=0.90,
        min_upper=0.0,
        min_paired_days=20,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    assert verified["recipe_members"] == []
    assert verified["members_without_recipe"] == ["ALSTM"]
    assert verified["recipe_status"] == "exempt_no_prior_oof"
    assert verified["would_block_cutover"] is diag["would_block_cutover"]


def test_prior_oof_missing_raises_fail_closed():
    """Wei 12/05 #15: missing/empty prior cohort OOF must fail closed (never silently exempt)."""
    oof_new, fac_new, pool, _ = _make_synthetic_universe(
        n_days=28, n_stocks=20, models=("LightGBM", "ExtraTrees"), seed=37
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    empty_prev = oof_new.head(0)
    with pytest.raises(ValueError, match="prior_oof_missing"):
        dc.build_series(
            cohort_id="cohort-no-prev",
            lifecycle_receipt_sha256="c" * 64,
            new_oof=oof_new,
            prev_oof=empty_prev,
            new_models=("LightGBM", "ExtraTrees"),
            serving_models=("LightGBM", "ExtraTrees"),
            pool_by_date=pool,
            new_factors=fac_new,
            prev_factors=fac_new,
            round_trip_cost=cost,
        )


def test_serving_member_untrained_raises_fail_closed():
    oof_new, fac_new, pool, _ = _make_synthetic_universe(
        n_days=28, n_stocks=20, models=("LightGBM", "ExtraTrees"), seed=31
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    with pytest.raises(ValueError, match="serving_member_untrained:TabM"):
        dc.build_series(
            cohort_id="cohort-missing-serving",
            lifecycle_receipt_sha256="c" * 64,
            new_oof=oof_new,
            prev_oof=oof_new,
            new_models=("LightGBM", "ExtraTrees"),
            serving_models=("LightGBM", "TabM"),
            pool_by_date=pool,
            new_factors=fac_new,
            prev_factors=fac_new,
            round_trip_cost=cost,
        )


def test_cost_receipt_missing_or_invalid_raises():
    with pytest.raises(ValueError, match="oof_checks_gate_cost_missing"):
        dc.extract_gate_round_trip_cost({})
    with pytest.raises(ValueError):
        dc.extract_gate_round_trip_cost({"gate_cost": None})
    with pytest.raises(ValueError):
        dc.extract_gate_round_trip_cost(
            {"gate_cost": {"commission": 0.001425, "tax": 0.003, "round_trip_cost": 0.99}}
        )
    with pytest.raises(ValueError):
        dc.extract_gate_round_trip_cost(
            {"gate_cost": {"commission": 0.0, "tax": 0.0, "round_trip_cost": 0.0}}
        )
    cost, receipt = dc.extract_gate_round_trip_cost({"gate_cost": _gate_cost_receipt()})
    assert abs(cost - (0.001425 * 2 + 0.003)) <= 1e-12
    assert receipt["owner"] == "trading:config.fees(buy_cost+sell_cost)"


def test_semantic_version_mismatch_raises_fail_closed():
    m_new = _sample_manifest(target_semantic="canonical-v2")
    m_prev = _sample_manifest(target_semantic="canonical-v1")
    with pytest.raises(ValueError, match="oof_target_semantic_version_mismatch"):
        dc.assert_compatible_oof_semantics(m_new, m_prev)

    m_schema_a = _sample_manifest(schema_version="active8-oof-cohort-manifest-v5")
    m_schema_b = _sample_manifest(schema_version="active8-oof-cohort-manifest-v4")
    with pytest.raises(ValueError, match="oof_semantic_version_mismatch"):
        dc.assert_compatible_oof_semantics(m_schema_a, m_schema_b)

    m_bps_a = _sample_manifest(roundtrip_cost_bps=18.0)
    m_bps_b = _sample_manifest(roundtrip_cost_bps=0.0)
    with pytest.raises(ValueError, match="oof_label_roundtrip_cost_bps_mismatch"):
        dc.assert_compatible_oof_semantics(m_bps_a, m_bps_b)


def test_identical_reused_fold_diff_zero_and_flagged():
    oof, fac, pool, _ = _make_synthetic_universe(
        n_days=32, n_stocks=22, models=("LightGBM", "ExtraTrees"), seed=41
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    series_payload, diag = dc.build_series(
        cohort_id="cohort-reused",
        lifecycle_receipt_sha256="d" * 64,
        new_oof=oof,
        prev_oof=oof,
        new_models=("LightGBM", "ExtraTrees"),
        serving_models=("LightGBM", "ExtraTrees"),
        pool_by_date=pool,
        new_factors=fac,
        prev_factors=fac,
        round_trip_cost=cost,
        new_manifest=_sample_manifest(reused_window_ids=(1, 2)),
        prev_manifest=_sample_manifest(),
        hac_level=0.90,
        min_paired_days=20,
        min_upper_bound=0.0,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    for item in series_payload["series"]:
        assert len(item["days"]) > 0
        assert all(row["diff"] == 0.0 for row in item["days"])
    assert diag["recipe_members"]["LightGBM"]["identical_reused_fold"] is True
    assert diag["recipe_members"]["LightGBM"]["status"] == "identical_reused_fold"
    assert diag["recipe_members"]["LightGBM"]["reused_window_ids"] == [1, 2]
    assert diag["would_block_cutover"] is False


def test_hac_parity_matches_reference_formula_within_1e12():
    rng = np.random.default_rng(123)
    level = 0.90
    for n in (20, 45, 100):
        vals = rng.normal(0.0005, 0.004, size=n).tolist()
        got = dc.hac_upper_bound(vals, level=level)
        ref = _reference_hac_upper(vals, level=level)
        assert abs(got - ref) <= 1e-12

    # Also verify diagnostics() delegates exact HAC level without drift (catches M4) and records hac_parity (D6).
    series_payload = {
        "kind": "l3_monthly_nonregression",
        "cohort_id": "cohort-hac",
        "lifecycle_receipt_sha256": "e" * 64,
        "series": [
            {
                "check": "composition",
                "member": None,
                "metric": "net_excess",
                "days": [{"date": d, "diff": float(v)} for d, v in zip(_trading_days(date(2026, 10, 1), 25), rng.normal(-0.001, 0.003, size=25))],
            }
        ],
    }
    vals25 = [row["diff"] for row in series_payload["series"][0]["days"]]
    diag = dc.diagnostics(
        series_payload,
        hac_level=0.90,
        min_paired_days=20,
        min_upper_bound=0.0,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    expected = _reference_hac_upper(vals25, level=0.90)
    assert abs(diag["series"][0]["hac90_upper"] - expected) <= 1e-12
    assert diag["hac_parity"]["status"] == "computed"
    assert diag["hac_parity"]["within_tolerance"] is True
    assert diag["hac_parity"]["max_abs_diff"] <= 1e-12
    # Must differ from 0.95 level so M4 cannot hide.
    assert abs(expected - _reference_hac_upper(vals25, level=0.95)) > 1e-6


def _git_show_from_pr557(rel_path: str) -> str | None:
    ref = "origin/gemini/r4-gate-decision-identity-v2"
    try:
        return subprocess.check_output(
            ["git", "show", f"{ref}:{rel_path}"],
            cwd=str(_REPO_ROOT),
            stderr=subprocess.DEVNULL,
            text=True,
        )
    except Exception:
        return None


def test_pr557_format_compatibility_build_l3_and_verify_d12_receipt(tmp_path: Path):
    d12_src = _git_show_from_pr557("tools/live/d12_receipt.py")
    gate_src = _git_show_from_pr557("tools/live/r4_gate_check.py")
    policy_src = _git_show_from_pr557("docs/live/r4_gate_policy_v2.json")
    if not (d12_src and gate_src and policy_src):
        pytest.skip("origin/gemini/r4-gate-decision-identity-v2 ref unavailable in this checkout")

    live_dir = tmp_path / "tools" / "live"
    live_dir.mkdir(parents=True)
    (live_dir / "d12_receipt.py").write_text(d12_src, encoding="utf-8")
    (live_dir / "r4_gate_check.py").write_text(gate_src, encoding="utf-8")
    policy_path = tmp_path / "r4_gate_policy_v2.json"
    policy_path.write_text(policy_src, encoding="utf-8")

    # Build a passing series payload with >= 25 paired days and positive/non-regressing diffs.
    oof_new, fac_new, pool, _ = _make_synthetic_universe(
        n_days=40,
        n_stocks=24,
        models=("LightGBM", "ExtraTrees"),
        seed=51,
        model_signal_strength={"LightGBM": 1.0, "ExtraTrees": 0.95},
    )
    oof_prev, fac_prev, _, _ = _make_synthetic_universe(
        n_days=40,
        n_stocks=24,
        models=("LightGBM", "ExtraTrees"),
        seed=51,
        model_signal_strength={"LightGBM": 0.7, "ExtraTrees": 0.65},
    )
    cost = _gate_cost_receipt()["round_trip_cost"]
    l3_policy, _ = dc.load_l3_policy_thresholds(dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH)
    series_payload, diag = dc.build_series(
        cohort_id="cohort-pr557-compat",
        lifecycle_receipt_sha256="f" * 64,
        new_oof=oof_new,
        prev_oof=oof_prev,
        new_models=("LightGBM", "ExtraTrees"),
        serving_models=("LightGBM", "ExtraTrees"),
        pool_by_date=pool,
        new_factors=fac_new,
        prev_factors=fac_prev,
        round_trip_cost=cost,
        hac_level=l3_policy["hac_level"],
        min_paired_days=l3_policy["min_paired_days"],
        min_upper_bound=l3_policy["min_upper_bound"],
        recipe_bh_q=l3_policy["recipe_bh_q"],
        recipe_net_excess_insufficient=l3_policy["recipe_net_excess_insufficient"],
    )
    assert diag["would_block_cutover"] is False
    assert diag["below_min_paired_days"] == []

    series_path = tmp_path / "series.json"
    series_path.write_text(json.dumps(series_payload, sort_keys=True), encoding="utf-8")

    from_id_path = tmp_path / "from_identity.json"
    to_id_path = tmp_path / "to_identity.json"
    from_id_path.write_text(
        json.dumps(
            {
                "l3_identity": "cohort-202612",
                "allocator_identity": "alloc-v1",
                "execution_owner_version": "native-v1",
            }
        ),
        encoding="utf-8",
    )
    to_id_path.write_text(
        json.dumps(
            {
                "l3_identity": "cohort-pr557-compat",
                "allocator_identity": "alloc-v1",
                "execution_owner_version": "native-v1",
            }
        ),
        encoding="utf-8",
    )

    draft_path = tmp_path / "receipt_draft.json"
    main_sha = "96b64432" + "0" * 32
    proc = subprocess.run(
        [
            sys.executable,
            str(live_dir / "d12_receipt.py"),
            "build-l3",
            "--series-input",
            str(series_path),
            "--from-identity",
            str(from_id_path),
            "--to-identity",
            str(to_id_path),
            "--grant-key",
            "grant-202701",
            "--main-sha",
            main_sha,
            "--effective-paper-day",
            "2027-01-04",
            "--generated-at",
            "2027-01-03T18:00:00+08:00",
            "--policy",
            str(policy_path),
            "--out",
            str(draft_path),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    draft = json.loads(draft_path.read_text(encoding="utf-8"))
    receipt_sha = draft["receipt_sha256"]
    assert receipt_sha in proc.stdout

    # Verify via r4_gate_check.verify_d12_receipt with valid wei_confirmation + release row.
    spec = importlib.util.spec_from_file_location("pr557_r4_gate_check", live_dir / "r4_gate_check.py")
    gate_mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate_mod)
    policy_doc = gate_mod.validate_policy(json.loads(policy_path.read_text(encoding="utf-8")))

    entry = {
        "receipt": draft["receipt"],
        "receipt_sha256": receipt_sha,
        "wei_confirmation": {
            "aq_question": f"Approve L3 cutover with receipt_sha256={receipt_sha}",
            "aq_answer": "go cutover 2027-01",
            "answered_at": "2027-01-03T20:00:00+08:00",
            "aq_ref": "stockvision-board#619#comment-1",
        },
    }
    release_rows = [
        {
            "effective_from": "2027-01-04",
            "grant_key": "grant-202701",
            "execution_owner_version": "native-v1",
            "main_sha": main_sha,
            "authorization": "Wei 2027-01-03 AskUserQuestion: go cutover 2027-01",
        }
    ]
    bridge_key, reason = gate_mod.verify_d12_receipt(entry, policy_doc, release_rows)
    assert reason == "ok", f"verify_d12_receipt failed: {reason}"
    assert bridge_key is not None


class _FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str):
        self._store = store
        self.name = name

    def exists(self) -> bool:
        return self.name in self._store

    def download_as_bytes(self) -> bytes:
        if self.name not in self._store:
            raise FileNotFoundError(self.name)
        return self._store[self.name]

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def upload_from_string(self, data: bytes | str, content_type: str = "", if_generation_match=None) -> None:
        if if_generation_match == 0 and self.name in self._store:
            raise FileExistsError(f"already_exists:{self.name}")
        self._store[self.name] = data.encode("utf-8") if isinstance(data, str) else bytes(data)


class _FakeBucket:
    def __init__(self, store: dict[str, bytes], name: str = "fake-bucket"):
        self._store = store
        self.name = name

    def blob(self, path: str) -> _FakeBlob:
        return _FakeBlob(self._store, path)


def _put_prep_fixture(store: dict[str, bytes], prefix: str, factors: pl.DataFrame) -> None:
    feature_names = ["other_feat", "return_5d", "l1_return20d"]
    fn_path = f"{prefix}/prep/feature_names.json"
    store[fn_path] = json.dumps(feature_names).encode("utf-8")

    n = factors.height
    X = np.column_stack(
        [
            np.zeros(n, dtype=np.float64),
            factors["return_5d"].to_numpy().astype(np.float64),
            factors["l1_return20d"].to_numpy().astype(np.float64),
        ]
    )
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        X=X,
        dates=factors["prediction_date"].to_numpy().astype(object),
        symbols=factors["symbol"].to_numpy().astype(object),
    )
    batch_bytes = buf.getvalue()
    batch_path = f"{prefix}/prep/batch_0.npz"
    store[batch_path] = batch_bytes

    unsigned = {
        "status": "ready",
        "batch_count": 1,
        "batch_rows": [n],
        "output_checksums": {batch_path: hashlib.sha256(batch_bytes).hexdigest()},
    }
    manifest = {
        **unsigned,
        "manifest_checksum": hashlib.sha256(json.dumps(unsigned, sort_keys=True).encode("utf-8")).hexdigest(),
    }
    store[f"{prefix}/prep/manifest.json"] = json.dumps(manifest).encode("utf-8")


def _put_adj_close_fixture(
    store: dict[str, bytes],
    seq_prefix: str,
    prices: pl.DataFrame,
    *,
    capture_id: str = "cap-1",
    bucket_name: str = "fake-bucket",
    prepend_days: int = 65,
    seed: int = 101,
) -> str:
    """Populate a sealed sequence_manifest.json and wide adj_close.parquet with lookback history."""
    rng = np.random.default_rng(seed)
    syms = sorted(prices["symbol"].cast(pl.String).unique().to_list())
    oof_dates = sorted(prices["date"].cast(pl.String).str.slice(0, 10).unique().to_list())
    first_dt = date.fromisoformat(oof_dates[0])
    # Generate prepend_days trading sessions strictly prior to first_dt.
    prior_days: list[str] = []
    cur = first_dt - timedelta(days=1)
    while len(prior_days) < prepend_days:
        if cur.weekday() < 5:
            prior_days.append(cur.isoformat())
        cur -= timedelta(days=1)
    prior_days.reverse()

    wide_oof = (
        prices.select(
            pl.col("date").cast(pl.String).str.slice(0, 10).alias("date"),
            pl.col("symbol").cast(pl.String).alias("symbol"),
            pl.col("close").cast(pl.Float64).alias("adj_close"),
        )
        .pivot(on="symbol", index="date", values="adj_close")
        .sort("date")
    )
    all_dates = prior_days + wide_oof["date"].to_list()
    mkt_prior = rng.normal(0.0004, 0.012, size=prepend_days)
    cols: dict[str, Any] = {"date": all_dates}
    for s_idx, sym in enumerate(syms):
        oof_vals = wide_oof[sym].to_numpy().astype(float)
        # Walk backwards smoothly from oof_vals[0] so there is no artificial jump on day 0.
        beta_s = 0.7 + 0.6 * (s_idx / max(len(syms) - 1, 1))
        rets_prior = beta_s * mkt_prior + rng.normal(0.0, 0.006, size=prepend_days)
        prior_vals = np.empty(prepend_days, dtype=float)
        px = float(oof_vals[0])
        for k in range(prepend_days - 1, -1, -1):
            px = px / (1.0 + float(rets_prior[k]))
            prior_vals[k] = px
        cols[sym] = np.concatenate([prior_vals, oof_vals]).tolist()

    wide_full = pl.DataFrame(cols)
    buf = io.BytesIO()
    wide_full.write_parquet(buf)
    raw_pq = buf.getvalue()
    pq_sha = hashlib.sha256(raw_pq).hexdigest()
    adj_close_obj = f"captures/{capture_id}/raw/daily_price_full_vintage/adj_close.parquet"
    store[adj_close_obj] = raw_pq

    unsigned = {
        "status": "ready",
        "output_gcs_prefix": seq_prefix,
        "lane_reports": [
            {
                "lane": "daily_price",
                "source_uri": {
                    "capture_id": capture_id,
                    "close": f"gs://{bucket_name}/{adj_close_obj}",
                    "open": f"gs://{bucket_name}/captures/{capture_id}/raw/daily_price_full_vintage/adj_open.parquet",
                    "checksums": {"adj_close": pq_sha, "adj_open": "0" * 64},
                },
            }
        ],
    }
    seq_manifest = {
        **unsigned,
        "manifest_checksum": hashlib.sha256(
            json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest(),
    }
    store[f"{seq_prefix}/prep/sequence_manifest.json"] = json.dumps(
        seq_manifest, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return pq_sha


def test_load_prep_neutralizer_factors_and_checksum_failure():
    _, fac, _, _ = _make_synthetic_universe(n_days=10, n_stocks=8, models=("LightGBM",), seed=61)
    store: dict[str, bytes] = {}
    _put_prep_fixture(store, "prep/run-1", fac)
    bucket = _FakeBucket(store)

    dates = set(sorted(set(fac["prediction_date"].to_list()))[:3])
    loaded, receipt = dc.load_prep_neutralizer_factors(bucket, "prep/run-1", dates=dates)
    assert loaded.height == 3 * 8
    assert receipt["columns"] == ["return_5d", "l1_return20d"]

    # Tamper batch bytes -> must fail-closed on checksum mismatch.
    store["prep/run-1/prep/batch_0.npz"] = b"corrupted"
    with pytest.raises(ValueError, match="prep_batch_checksum_mismatch"):
        dc.load_prep_neutralizer_factors(bucket, "prep/run-1", dates=dates)


def test_cli_run_build_writes_three_files_and_upload_is_write_once(tmp_path: Path, monkeypatch):
    oof_new, fac_new, pool, prices = _make_synthetic_universe(
        n_days=30, n_stocks=20, models=("LightGBM", "ExtraTrees"), seed=71
    )
    oof_prev, fac_prev, _, prev_prices = _make_synthetic_universe(
        n_days=30, n_stocks=20, models=("LightGBM", "ExtraTrees"), seed=73
    )
    store: dict[str, bytes] = {}
    _put_prep_fixture(store, "prep/new", fac_new)
    _put_prep_fixture(store, "prep/prev", fac_prev)
    _put_adj_close_fixture(store, "seq/new", prices, capture_id="cap-new", seed=111)
    _put_adj_close_fixture(store, "seq/prev", prev_prices, capture_id="cap-prev", seed=113)

    pool_sha = canonical_checksum({d: sorted(s) for d, s in sorted(pool.items())})
    new_manifest = {
        **_sample_manifest(),
        "prep_gcs_prefix": "prep/new",
        "sequence_gcs_prefix": "seq/new",
        "manifest_checksum": "1" * 64,
    }
    prev_manifest = {
        **_sample_manifest(),
        "prep_gcs_prefix": "prep/prev",
        "sequence_gcs_prefix": "seq/prev",
        "manifest_checksum": "2" * 64,
    }

    new_bundle = {
        "cohort_id": "c-new",
        "manifest_path": "m/new",
        "manifest_checksum": "1" * 64,
        "calibration": {"model_order": ["LightGBM", "ExtraTrees"], "inputs": {"pool": {"membership_sha256": pool_sha}}},
    }
    prev_bundle = {
        "cohort_id": "c-prev",
        "manifest_path": "m/prev",
        "manifest_checksum": "2" * 64,
        "calibration": {"model_order": ["LightGBM", "ExtraTrees"], "inputs": {"pool": {"membership_sha256": pool_sha}}},
    }
    store["r33/monthly_candidates/c-new/bundle.json"] = json.dumps(new_bundle).encode("utf-8")
    store["r33/monthly_candidates/c-prev/bundle.json"] = json.dumps(prev_bundle).encode("utf-8")
    store["r33/monthly_candidates/c-new/roster_selection.json"] = json.dumps(
        {"selected": ["LightGBM", "ExtraTrees"]}
    ).encode("utf-8")
    store["r33/monthly_candidates/c-new/oof_checks.json"] = json.dumps(
        {"manifest_checksum": "1" * 64, "gate_cost": _gate_cost_receipt(), "pool": {"membership_sha256": pool_sha}}
    ).encode("utf-8")

    def _fake_load_cohort(bucket, bundle):
        if bundle["cohort_id"] == "c-new":
            return new_manifest, oof_new, prices, {"source": "fake-new"}
        return prev_manifest, oof_prev, prev_prices, {"source": "fake-prev"}

    monkeypatch.setattr(cli_mod, "_load_cohort_oof", _fake_load_cohort)

    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")

    out_dir = tmp_path / "out"
    bucket = _FakeBucket(store)
    res = cli_mod.run_build(
        bucket=bucket,
        new_cohort="c-new",
        prev_cohort="c-prev",
        serving_model_order_source="prev-bundle",
        out_dir=out_dir,
        pool_json_path=pool_json,
        upload=True,
    )

    series_doc = json.loads((out_dir / "series.json").read_text(encoding="utf-8"))
    prov_doc = json.loads((out_dir / "provenance.json").read_text(encoding="utf-8"))
    diag_doc = json.loads((out_dir / "diagnostics.json").read_text(encoding="utf-8"))

    assert set(series_doc.keys()) == {"kind", "cohort_id", "lifecycle_receipt_sha256", "series"}
    assert prov_doc["oof_end"] == sorted(set(oof_new["prediction_date"].to_list()))[-1]
    assert prov_doc["new_bundle_sha256"] == series_doc["lifecycle_receipt_sha256"]
    assert diag_doc["policy"]["evaluated"] is False
    assert res["exit_code"] == 0
    assert res["uploaded_provenance_path"] == "r33/auto_promotion/c-new/nonregression_provenance.json"
    assert res["uploaded_path"] == "r33/auto_promotion/c-new/nonregression_series.json"
    assert res["uploaded_provenance_path"] in store
    assert res["uploaded_path"] in store

    # Second upload with if_generation_match=0: provenance matches identically, series still fails write-once.
    with pytest.raises(FileExistsError):
        cli_mod.run_build(
            bucket=bucket,
            new_cohort="c-new",
            prev_cohort="c-prev",
            serving_model_order_source="prev-bundle",
            out_dir=out_dir,
            pool_json_path=pool_json,
            upload=True,
        )


def _make_cohort_store_fixture(
    *,
    new_models: tuple[str, ...] = ("LightGBM", "ExtraTrees"),
    prev_models: tuple[str, ...] = ("LightGBM", "ExtraTrees"),
    new_oof_models: tuple[str, ...] | None = None,
    new_seed: int = 81,
    prev_seed: int = 83,
    n_days: int = 30,
    identical_oof: bool = False,
    new_manifest_overrides: dict | None = None,
    prev_manifest_overrides: dict | None = None,
    omit_prev_bundle: bool = False,
):
    oof_new, fac_new, pool, prices = _make_synthetic_universe(
        n_days=n_days,
        n_stocks=20,
        models=new_oof_models or new_models,
        seed=new_seed,
    )
    if identical_oof:
        oof_prev, fac_prev, prev_prices = oof_new.clone(), fac_new.clone(), prices.clone()
    else:
        oof_prev, fac_prev, _, prev_prices = _make_synthetic_universe(
            n_days=n_days, n_stocks=20, models=prev_models, seed=prev_seed
        )
    store: dict[str, bytes] = {}
    _put_prep_fixture(store, "prep/new", fac_new)
    _put_prep_fixture(store, "prep/prev", fac_prev)
    _put_adj_close_fixture(store, "seq/new", prices, capture_id="cap-new", seed=121)
    _put_adj_close_fixture(
        store,
        "seq/prev",
        prev_prices,
        capture_id="cap-new" if identical_oof else "cap-prev",
        seed=121 if identical_oof else 123,
    )

    pool_sha = canonical_checksum({d: sorted(s) for d, s in sorted(pool.items())})
    new_manifest = {
        **_sample_manifest(**(new_manifest_overrides or {})),
        "prep_gcs_prefix": "prep/new",
        "sequence_gcs_prefix": "seq/new",
        "manifest_checksum": "1" * 64,
    }
    prev_manifest = {
        **_sample_manifest(**(prev_manifest_overrides or {})),
        "prep_gcs_prefix": "prep/prev",
        "sequence_gcs_prefix": "seq/prev",
        "manifest_checksum": "2" * 64,
    }
    new_bundle = {
        "cohort_id": "c-new",
        "manifest_path": "m/new",
        "manifest_checksum": "1" * 64,
        "calibration": {"model_order": list(new_models), "inputs": {"pool": {"membership_sha256": pool_sha}}},
    }
    prev_bundle = {
        "cohort_id": "c-prev",
        "manifest_path": "m/prev",
        "manifest_checksum": "2" * 64,
        "calibration": {"model_order": list(prev_models), "inputs": {"pool": {"membership_sha256": pool_sha}}},
    }
    store["r33/monthly_candidates/c-new/bundle.json"] = json.dumps(new_bundle).encode("utf-8")
    if not omit_prev_bundle:
        store["r33/monthly_candidates/c-prev/bundle.json"] = json.dumps(prev_bundle).encode("utf-8")
    store["r33/monthly_candidates/c-new/roster_selection.json"] = json.dumps({"selected": list(new_models)}).encode("utf-8")
    store["r33/monthly_candidates/c-new/oof_checks.json"] = json.dumps(
        {"manifest_checksum": "1" * 64, "gate_cost": _gate_cost_receipt(), "pool": {"membership_sha256": pool_sha}}
    ).encode("utf-8")

    def _loader(bucket, bundle):
        if bundle["cohort_id"] == "c-new":
            return new_manifest, oof_new, prices, {"source": "fake-new"}
        return prev_manifest, oof_prev, prices, {"source": "fake-prev"}

    return _FakeBucket(store), pool, _loader


def _sample_auto_promo_policy(
    *,
    hac_level: float = 0.90,
    min_upper_bound: float = 0.0,
    min_paired_days: int = 20,
    recipe_bh_q: float = 0.10,
    recipe_net_excess_insufficient: str = "undetermined",
    nested_key: str = "l3_monthly_nonregression",
) -> dict:
    return {
        "schema_version": "r33-auto-promotion-policy-v1",
        "scope": "paper",
        "thresholds": {
            nested_key: {
                "hac_level": hac_level,
                "min_upper_bound": min_upper_bound,
                "min_paired_days": min_paired_days,
                "recipe_bh_q": recipe_bh_q,
                "recipe_net_excess_insufficient": recipe_net_excess_insufficient,
            }
        },
    }


def test_extract_and_load_policy_thresholds_supports_auto_promo_and_r4_v2(tmp_path: Path):
    expected_v2 = {
        "hac_level": 0.90,
        "min_upper_bound": 0.0,
        "min_paired_days": 20,
        "recipe_bh_q": 0.10,
        "recipe_net_excess_insufficient": "undetermined",
    }
    for key in ("l3_monthly_nonregression", "nonregression"):
        pol = _sample_auto_promo_policy(nested_key=key)
        assert dc.extract_nonregression_thresholds(pol) == expected_v2
        p = tmp_path / f"policy_{key}.json"
        p.write_text(json.dumps(pol), encoding="utf-8")
        loaded, sha = dc.load_l3_policy_thresholds(p)
        assert loaded == expected_v2
        assert len(sha) == 64

    # Flat thresholds inside policy["thresholds"] and direct threshold dict (also min_upper alias).
    assert dc.extract_nonregression_thresholds(
        {
            "thresholds": {
                "hac_level": 0.90,
                "min_upper": -0.01,
                "min_paired_days": 15,
                "recipe_bh_q": 0.10,
                "recipe_net_excess_insufficient": "undetermined",
            }
        }
    ) == {
        "hac_level": 0.90,
        "min_upper_bound": -0.01,
        "min_paired_days": 15,
        "recipe_bh_q": 0.10,
        "recipe_net_excess_insufficient": "undetermined",
    }
    assert dc.extract_nonregression_thresholds(
        {
            "d12_replay": {
                "thresholds": {
                    "l3_monthly_nonregression": {
                        "hac_level": 0.90,
                        "min_upper_bound": 0.0,
                        "min_paired_days": 20,
                        "recipe_bh_q": 0.10,
                        "recipe_net_excess_insufficient": "undetermined",
                    }
                }
            }
        }
    ) == expected_v2

    # Fail-closed on missing (including missing recipe_bh_q or recipe_net_excess_insufficient), invalid types,
    # bools, NaN, out-of-range, or ambiguous definitions.
    for bad in (
        {},
        {"thresholds": {}},
        {"thresholds": {"nonregression": {"hac_level": 0.90, "min_upper_bound": 0.0, "min_paired_days": 20}}},
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.10,
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 1.0,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": float("nan"),
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 1,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": True,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": True,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.0,
                    "recipe_net_excess_insufficient": "undetermined",
                }
            }
        },
        {
            "thresholds": {
                "nonregression": {
                    "hac_level": 0.90,
                    "min_upper_bound": 0.0,
                    "min_paired_days": 20,
                    "recipe_bh_q": 0.10,
                    "recipe_net_excess_insufficient": "reject",
                }
            }
        },
        {
            "thresholds": {
                "l3_monthly_nonregression": expected_v2,
                "nonregression": {**expected_v2, "hac_level": 0.95},
            }
        },
    ):
        with pytest.raises(ValueError):
            dc.extract_nonregression_thresholds(bad)


def test_build_for_cohort_engine_api_and_policy_threshold_sensitivity():
    bucket, pool, loader = _make_cohort_store_fixture()
    # Must refuse policy=None when called via engine API (fail-closed).
    with pytest.raises(ValueError, match="nonregression_policy_required"):
        dc.build_for_cohort(
            "c-new",
            "c-prev",
            {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=bucket,
            policy=None,
            pool_by_date=pool,
            cohort_loader=loader,
        )

    pol_pass = _sample_auto_promo_policy(hac_level=0.90, min_upper_bound=-1.0, min_paired_days=20)
    res_pass = dc.build_for_cohort(
        "c-new",
        "c-prev",
        {"model_order": ["LightGBM", "ExtraTrees"]},
        gcs=bucket,
        policy=pol_pass,
        pool_by_date=pool,
        cohort_loader=loader,
    )
    assert res_pass["would_block_cutover"] is False
    assert res_pass["diagnostics"]["policy"]["evaluated"] is True
    assert res_pass["diagnostics"]["policy"]["min_upper_bound"] == -1.0
    assert res_pass["serving_model_order_source"]["source"] == "in_memory_snapshot"

    # Mutation: raising min_upper_bound to +1.0 flips verdict to blocking (proves policy-driven, zero hardcode).
    pol_block = _sample_auto_promo_policy(hac_level=0.90, min_upper_bound=1.0, min_paired_days=20)
    res_block = dc.build_for_cohort(
        "c-new",
        "c-prev",
        {"model_order": ["LightGBM", "ExtraTrees"]},
        gcs=bucket,
        policy=pol_block,
        pool_by_date=pool,
        cohort_loader=loader,
    )
    assert res_block["would_block_cutover"] is True
    assert len(res_block["blocking_series"]) > 0


def test_wei_1205_item15_all_five_cases_via_build_for_cohort():
    """Explicit coverage of all 5 cases from Wei 12/05 #15 / Card #841 acceptance criteria."""
    from services import r33_switch

    policy = _sample_auto_promo_policy()

    # Case 1: prior cohort missing (bundle absent or empty OOF) -> fail-closed.
    bucket_missing_prev, pool_1, loader_1 = _make_cohort_store_fixture(omit_prev_bundle=True)
    with pytest.raises(ValueError, match="prior_oof_missing"):
        dc.build_for_cohort(
            "c-new", "c-prev", ["LightGBM", "ExtraTrees"],
            gcs=bucket_missing_prev, policy=policy, pool_by_date=pool_1, cohort_loader=loader_1,
        )

    # Case 2: all new members lack prior OOF -> no_prior_oof exempt (no kind_missing:recipe).
    bucket_all_new, pool_2, loader_2 = _make_cohort_store_fixture(
        new_models=("ALSTM",),
        prev_models=("LightGBM",),
        new_oof_models=("LightGBM", "ALSTM"),
    )
    res_all_new = dc.build_for_cohort(
        "c-new", "c-prev", {"model_order": ["LightGBM"]},
        gcs=bucket_all_new, policy=policy, pool_by_date=pool_2, cohort_loader=loader_2,
    )
    assert [s for s in res_all_new["series"]["series"] if s["check"] == "recipe"] == []
    assert res_all_new["diagnostics"]["recipe_members"]["ALSTM"]["status"] == "no_prior_oof"
    assert res_all_new["recipe_members"]["ALSTM"]["status"] == "no_prior_oof"
    assert not any("kind_missing:recipe" in n for n in res_all_new["diagnostics"]["notes"])
    raw_all_new = json.dumps(res_all_new["series"], sort_keys=True).encode("utf-8")
    rec_all_new = r33_switch.check_nonregression_receipt(
        raw_all_new,
        expected_sha256=hashlib.sha256(raw_all_new).hexdigest(),
        cohort_id="c-new",
        bundle_sha256=res_all_new["new_bundle_sha256"],
        roster=("ALSTM",),
        hac_level=0.90,
        min_upper=0.0,
        min_paired_days=20,
        recipe_bh_q=0.10,
        recipe_net_excess_insufficient="undetermined",
    )
    assert rec_all_new["recipe_status"] == "exempt_no_prior_oof"
    assert rec_all_new["recipe_members"] == []
    assert rec_all_new["members_without_recipe"] == ["ALSTM"]

    # Case 3: serving member untrained in new cohort -> fail-closed.
    bucket_untrained, pool_3, loader_3 = _make_cohort_store_fixture(
        new_models=("LightGBM", "ExtraTrees"),
        prev_models=("LightGBM", "ExtraTrees"),
    )
    with pytest.raises(ValueError, match="serving_member_untrained:TabM"):
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "TabM"]},
            gcs=bucket_untrained, policy=policy, pool_by_date=pool_3, cohort_loader=loader_3,
        )

    # Case 4: identical_reused_fold -> diff==0, pass, status=='identical_reused_fold'.
    bucket_reused, pool_4, loader_4 = _make_cohort_store_fixture(
        identical_oof=True,
        new_manifest_overrides={"reused_window_ids": (1, 2)},
    )
    res_reused = dc.build_for_cohort(
        "c-new", "c-prev", "prev-bundle",
        gcs=bucket_reused, policy=policy, pool_by_date=pool_4, cohort_loader=loader_4,
    )
    assert res_reused["would_block_cutover"] is False
    for m in ("LightGBM", "ExtraTrees"):
        assert res_reused["diagnostics"]["recipe_members"][m]["status"] == "identical_reused_fold"
        assert res_reused["diagnostics"]["recipe_members"][m]["identical_reused_fold"] is True
    for item in res_reused["series"]["series"]:
        assert all(row["diff"] == 0.0 for row in item["days"])

    # Case 5: semantic version mismatch -> fail-closed.
    bucket_sem, pool_5, loader_5 = _make_cohort_store_fixture(
        new_manifest_overrides={"target_semantic": "canonical-v2"},
        prev_manifest_overrides={"target_semantic": "canonical-v1"},
    )
    with pytest.raises(ValueError, match="oof_target_semantic_version_mismatch"):
        dc.build_for_cohort(
            "c-new", "c-prev", "prev-bundle",
            gcs=bucket_sem, policy=policy, pool_by_date=pool_5, cohort_loader=loader_5,
        )


def test_build_for_cohort_error_classification_not_found_vs_transient_and_integrity():
    """SPEC §14-2 / §14-10 (CR r1 F1): distinguish genuine NotFound/empty from transient GCS errors & checksum/schema errors.

    - Only object NotFound (404 / FileNotFoundError), empty OOF data, or missing prior_cohort
      map to ValueError('prior_oof_missing:...').
    - Transient read errors (GCS 503 ServiceUnavailable, TimeoutError, ConnectionError) propagate
      unchanged at BOTH prior bundle.json read and prior OOF load so the auto-promotion engine
      retries instead of permanently marking the month held.
    - Checksum / schema / JSON corruption errors preserve their original error codes unchanged.
    """
    from google.api_core.exceptions import NotFound, ServiceUnavailable

    policy = _sample_auto_promo_policy()

    class _FaultInjectingBlob:
        def __init__(self, inner: _FakeBlob, fault: BaseException | None):
            self._inner = inner
            self._fault = fault

        def download_as_bytes(self) -> bytes:
            if self._fault is not None:
                raise self._fault
            return self._inner.download_as_bytes()

    class _FaultInjectingBucket:
        def __init__(self, inner: _FakeBucket, faults: dict[str, BaseException]):
            self._inner = inner
            self._faults = faults
            self.name = inner.name

        def blob(self, path: str):
            return _FaultInjectingBlob(self._inner.blob(path), self._faults.get(path))

    prev_bundle_path = "r33/monthly_candidates/c-prev/bundle.json"

    # 1. Missing prior_cohort arg -> prior_oof_missing
    bucket0, pool0, loader0 = _make_cohort_store_fixture()
    with pytest.raises(ValueError, match="prior_oof_missing:prior_cohort_required"):
        dc.build_for_cohort(
            "c-new", "", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=bucket0, policy=policy, pool_by_date=pool0, cohort_loader=loader0,
        )

    # 2. Prior bundle.json: GCS NotFound (404) -> prior_oof_missing:bundle_not_found
    bucket_nf, pool_nf, loader_nf = _make_cohort_store_fixture()
    fb_nf = _FaultInjectingBucket(bucket_nf, {prev_bundle_path: NotFound("404 No such object")})
    with pytest.raises(ValueError, match="prior_oof_missing:bundle_not_found"):
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=fb_nf, policy=policy, pool_by_date=pool_nf, cohort_loader=loader_nf,
        )

    # 3. Prior bundle.json: GCS 503 ServiceUnavailable -> propagates original ServiceUnavailable
    bucket_503, pool_503, loader_503 = _make_cohort_store_fixture()
    err_503_bundle = ServiceUnavailable("503 backend transient error")
    fb_503 = _FaultInjectingBucket(bucket_503, {prev_bundle_path: err_503_bundle})
    with pytest.raises(ServiceUnavailable) as exc_info:
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=fb_503, policy=policy, pool_by_date=pool_503, cohort_loader=loader_503,
        )
    assert exc_info.value is err_503_bundle

    # 4. Prior bundle.json: TimeoutError / ConnectionError -> propagates unchanged
    for transient in (TimeoutError("gcs read timeout"), ConnectionError("connection reset")):
        bucket_t, pool_t, loader_t = _make_cohort_store_fixture()
        fb_t = _FaultInjectingBucket(bucket_t, {prev_bundle_path: transient})
        with pytest.raises(type(transient)) as exc_t:
            dc.build_for_cohort(
                "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
                gcs=fb_t, policy=policy, pool_by_date=pool_t, cohort_loader=loader_t,
            )
        assert exc_t.value is transient

    # 5. Prior bundle.json: corrupt JSON -> preserves json.JSONDecodeError (NOT prior_oof_missing)
    bucket_bad_json, pool_bj, loader_bj = _make_cohort_store_fixture()
    bucket_bad_json._store[prev_bundle_path] = b"{corrupt-json"
    with pytest.raises(json.JSONDecodeError):
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=bucket_bad_json, policy=policy, pool_by_date=pool_bj, cohort_loader=loader_bj,
        )

    # 6. Prior OOF load: GCS NotFound (404) & FileNotFoundError -> prior_oof_missing
    for missing_exc in (NotFound("404 oof shard missing"), FileNotFoundError("oof.npz")):
        bucket_onf, pool_onf, base_loader = _make_cohort_store_fixture()

        def _loader_not_found(bucket, bundle, _base=base_loader, _exc=missing_exc):
            if bundle["cohort_id"] == "c-prev":
                raise _exc
            return _base(bucket, bundle)

        with pytest.raises(ValueError, match="prior_oof_missing:c-prev"):
            dc.build_for_cohort(
                "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
                gcs=bucket_onf, policy=policy, pool_by_date=pool_onf, cohort_loader=_loader_not_found,
            )

    # 7. Prior OOF load: empty OOF (cohort_oof_empty ValueError & empty DataFrame) -> prior_oof_missing
    bucket_emp1, pool_emp1, base_loader_e1 = _make_cohort_store_fixture()

    def _loader_empty_err(bucket, bundle):
        if bundle["cohort_id"] == "c-prev":
            raise ValueError("cohort_oof_empty:c-prev")
        return base_loader_e1(bucket, bundle)

    with pytest.raises(ValueError, match="prior_oof_missing:c-prev"):
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=bucket_emp1, policy=policy, pool_by_date=pool_emp1, cohort_loader=_loader_empty_err,
        )

    bucket_emp2, pool_emp2, base_loader_e2 = _make_cohort_store_fixture()

    def _loader_empty_df(bucket, bundle):
        m, oof, prices, receipt = base_loader_e2(bucket, bundle)
        if bundle["cohort_id"] == "c-prev":
            return m, oof.head(0), prices, receipt
        return m, oof, prices, receipt

    with pytest.raises(ValueError, match="prior_oof_missing:c-prev"):
        dc.build_for_cohort(
            "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
            gcs=bucket_emp2, policy=policy, pool_by_date=pool_emp2, cohort_loader=_loader_empty_df,
        )

    # 8. Prior OOF load: GCS 503 ServiceUnavailable / TimeoutError / ConnectionError -> propagates original exception
    for transient in (
        ServiceUnavailable("503 oof read transient"),
        TimeoutError("oof read timed out"),
        ConnectionError("oof connection dropped"),
    ):
        bucket_o503, pool_o503, base_loader_503 = _make_cohort_store_fixture()

        def _loader_transient(bucket, bundle, _base=base_loader_503, _exc=transient):
            if bundle["cohort_id"] == "c-prev":
                raise _exc
            return _base(bucket, bundle)

        with pytest.raises(type(transient)) as exc_o:
            dc.build_for_cohort(
                "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
                gcs=bucket_o503, policy=policy, pool_by_date=pool_o503, cohort_loader=_loader_transient,
            )
        assert exc_o.value is transient

    # 9. Prior OOF load: checksum / schema mismatch ValueError -> preserves original error code (NOT prior_oof_missing)
    for integrity_code in (
        "active8_oof_manifest_checksum_mismatch",
        "active8_oof_manifest_schema_invalid",
        "active8_oof_artifact_checksum_mismatch:LightGBM:w1",
    ):
        bucket_ic, pool_ic, base_loader_ic = _make_cohort_store_fixture()

        def _loader_integrity(bucket, bundle, _base=base_loader_ic, _code=integrity_code):
            if bundle["cohort_id"] == "c-prev":
                raise ValueError(_code)
            return _base(bucket, bundle)

        with pytest.raises(ValueError, match=f"^{integrity_code}$"):
            dc.build_for_cohort(
                "c-new", "c-prev", {"model_order": ["LightGBM", "ExtraTrees"]},
                gcs=bucket_ic, policy=policy, pool_by_date=pool_ic, cohort_loader=_loader_integrity,
            )


def test_script_thin_wrapper_matches_service_entrypoint_output(tmp_path: Path, monkeypatch):
    """Thin wrapper CLI output matches services.r33_degradation_check.build_for_cohort byte-for-byte."""
    bucket, pool, loader = _make_cohort_store_fixture(new_seed=91, prev_seed=97)
    pool_json = tmp_path / "pool.json"
    pool_json.write_text(json.dumps({d: sorted(s) for d, s in sorted(pool.items())}), encoding="utf-8")

    monkeypatch.setattr(cli_mod, "_load_cohort_oof", loader)

    out_dir = tmp_path / "out_cli"
    summary = cli_mod.run_build(
        bucket=bucket,
        new_cohort="c-new",
        prev_cohort="c-prev",
        serving_model_order_source="prev-bundle",
        out_dir=out_dir,
        policy_path=dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH,
        pool_json_path=pool_json,
        upload=False,
    )
    direct = dc.build_for_cohort(
        "c-new",
        "c-prev",
        "prev-bundle",
        gcs=bucket,
        policy=dc.DEFAULT_AUTO_PROMOTION_POLICY_PATH,
        pool_json_path=pool_json,
        cohort_loader=loader,
    )
    assert json.loads((out_dir / "series.json").read_text(encoding="utf-8")) == direct["series"]
    assert json.loads((out_dir / "diagnostics.json").read_text(encoding="utf-8")) == direct["diagnostics"]
    assert summary["blocking"] == direct["blocking"]
    assert summary["undetermined"] == direct["undetermined"]
