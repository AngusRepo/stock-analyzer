"""Card #976 tests: candidate completeness gate before per-model gates.

Covers all SPEC.md §3 rules, §4 bit-for-bit invariance, and §5 acceptance scenarios:
1. Missing any declared fold date (half-day alternating reproducer, missing last fold, missing 1 day).
2. Daily pool stock coverage < 95% of candidate union (and exact 95% boundary, duplicate-row resistance,
   non-pool-only scores, shared feature-missingness pool <95% where union ratio is 100%, NOETF vs ETF pool).
3. Non-finite raw_score (NaN / +inf / -inf / None) treated as missing (whole-fold NaN, partial NaN).
4. Cohort-level declared date missing across all candidates -> CohortDatesIncompleteError, lifecycle
   stops unsealed with exact missing dates, job callback & summary report exact fold/dates.
5. Bit-for-bit invariance of all existing receipt fields when all candidates are complete, and
   synthetic 7-fold x 21-day (147d) 9-model roster replay.
6. Incumbent member failing completeness -> surfaced in incumbent_health.json, lifecycle result,
   warning logs, and oof_materialize_job_main callback summary & metadata (including new_ok,
   all-NaN unavailable fallback, and R33_SELECTION_EXCLUDED comparator-only incumbents).
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging

import numpy as np
import polars as pl
import pytest

from services import alpha_model_roster as roster
from services import r33_monthly_lifecycle as life
from services import r33_roster_selection as sel

S9 = roster.r33_slot_order((
    "ExtraTrees",
    "ALSTM",
    "LightGBM_MKT0",
    "ExtraTrees_MKT0",
    "ExtraTrees_MKT9",
    "ExtraTrees_MKT16",
    "TabM_MKT9",
    "ExtraTrees_MKT18",
    "LightGBM_NOETF",
))


def _calendar(n: int) -> list[str]:
    day, out = dt.date(2026, 3, 2), []
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += dt.timedelta(days=1)
    return out


def _make_cohort(
    *,
    models: tuple[str, ...] | list[str] = S9,
    folds: int = 7,
    days_per_fold: int = 21,
    symbols: list[str] | None = None,
    seed: int = 976,
    noise_base: float = 0.030,
) -> tuple[pl.DataFrame, dict, dict[str, set[str]], dict[str, list[str]], list[str]]:
    """Deterministic multi-fold cohort (default: 7 folds x 21 days = 147 days, 9 orthogonal strong models)."""
    rng = np.random.default_rng(seed)
    n_days = folds * days_per_fold
    cal = _calendar(n_days + 6)
    dates = cal[:n_days]
    syms = list(symbols) if symbols is not None else [f"{2000 + i}" for i in range(40)]
    n_syms = len(syms)
    target = rng.normal(0.0, 0.03, size=(n_days, n_syms))

    fold_ids = [f"w{i // days_per_fold}" for i in range(n_days)]
    expected_fold_dates = {
        f"w{f}": dates[f * days_per_fold : (f + 1) * days_per_fold] for f in range(folds)
    }

    frames: list[pl.DataFrame] = []
    rep_dates = np.repeat(np.asarray(dates), n_syms)
    rep_syms = np.tile(np.asarray(syms), n_days)
    rep_target = target.reshape(-1)
    rep_lkd = np.repeat(np.asarray(cal[5 : n_days + 5]), n_syms)
    rep_folds = np.repeat(np.asarray(fold_ids), n_syms)
    rep_lu = np.tile(np.asarray([j == 0 for j in range(n_syms)]), n_days)

    for idx, name in enumerate(models):
        score = (target + rng.normal(0.0, noise_base + 0.0007 * idx, size=target.shape)).reshape(-1)
        frames.append(
            pl.DataFrame({
                "prediction_date": rep_dates,
                "symbol": rep_syms,
                "market_segment": np.full(len(rep_dates), "TWSE"),
                "model_name": np.full(len(rep_dates), name),
                "raw_score": score.astype(np.float64),
                "target_return": rep_target.astype(np.float64),
                "label_known_date": rep_lkd,
                "fold_id": rep_folds,
                "entry_limit_up": rep_lu,
            })
        )

    oof = pl.concat(frames)
    starts = {f"w{f}": dates[f * days_per_fold] for f in range(folds)}
    known = {f"w{f}": cal[max(0, f * days_per_fold - 1)] if f else "2026-02-20" for f in range(folds)}
    att = {
        m: {f: dict(test_start=starts[f], train_label_known_max=known[f]) for f in starts}
        for m in models
    }
    pool = {d: set(syms) for d in dates}
    return oof, att, pool, expected_fold_dates, dates


# ------------------------------------------------------------------------------------------------ §5 Reproducer & invariance


def test_reproducer_alternating_half_days_blocked_and_other_models_keep_147_common_days():
    """Card #967 / #976 reproducer: a new strong model with alternating half dates (74 of 147 days)
    is disqualified at completeness, stays out of RW family, and all 9 complete models keep 147
    common days and bit-for-bit identical selection and stats."""
    oof_9, att_9, pool, exp_dates, dates = _make_cohort(models=S9, folds=7, days_per_fold=21)
    assert len(dates) == 147

    base = sel.select_roster(
        oof=oof_9,
        pool_by_date=pool,
        attestations=att_9,
        candidates=list(roster.R33_CANDIDATE_MODELS),
        round_trip_cost=0.00585,
        seed=sel.selection_seed("dec" + "0" * 61),
        expected_fold_dates=exp_dates,
    )
    assert base["status"] == "selected"
    assert base["selected"] == list(S9)
    assert base["gate"]["signal_days"] == 147
    assert base["completeness"] == {}

    # Add a new strong model ("LightGBM") missing every odd day -> 74/147 days.
    even_days = set(dates[::2])
    assert len(even_days) == 74
    half_model = (
        oof_9.filter((pl.col("model_name") == "ExtraTrees") & pl.col("prediction_date").is_in(list(even_days)))
        .with_columns(pl.lit("LightGBM").alias("model_name"))
    )
    oof_with_half = pl.concat([oof_9, half_model])
    att_with_half = {**att_9, "LightGBM": att_9["ExtraTrees"]}

    got = sel.select_roster(
        oof=oof_with_half,
        pool_by_date=pool,
        attestations=att_with_half,
        candidates=list(roster.R33_CANDIDATE_MODELS),
        round_trip_cost=0.00585,
        seed=sel.selection_seed("dec" + "0" * 61),
        expected_fold_dates=exp_dates,
    )
    row = got["gate"]["models"]["LightGBM"]
    assert row["passed_all_gates"] is False
    assert row["in_roster"] is False
    assert row["first_failed_gate"] == "completeness"
    assert row["failed_gates"] == ["completeness"]
    assert row["completeness"]["passed"] is False
    assert row["completeness"]["reason"] == "missing_dates"
    assert row["completeness"]["expected_dates"] == 147
    assert row["completeness"]["observed_dates"] == 74
    assert row["completeness"]["missing_dates_count"] == 73
    assert row["signal"]["in_rw_family"] is False
    for later in ("leakage", "signal", "tail_guard"):
        assert row[later]["passed"] is None
        assert row[later]["reason"] == "not_evaluated_completeness"

    assert got["completeness"] == {"LightGBM": "missing_dates"}
    assert "LightGBM" not in got["selected"]
    assert "LightGBM" not in got["gate"]["rw_family"]
    # Other 9 models keep all 147 common days and bit-for-bit identical results!
    assert got["gate"]["signal_days"] == 147
    assert got["gate"]["rw_family"] == base["gate"]["rw_family"]
    assert got["selected"] == base["selected"] == list(S9)
    assert got["passed_per_model"] == base["passed_per_model"]
    assert got["dedup"] == base["dedup"]
    assert got["stepwise"] == base["stepwise"]
    assert got["composite"] == base["composite"]
    for m in S9:
        assert got["gate"]["models"][m] == base["gate"]["models"][m]


# ------------------------------------------------------------------------------------------------ §5 Four mandatory defect modes


def test_four_defect_modes_each_blocked_with_exact_reason():
    """SPEC §5: missing last fold, missing 1 day, missing 10% stocks/day, whole fold NaN/inf ->
    each disqualified at completeness with exact reason, while healthy models stay selected."""
    models = ("LightGBM", "ExtraTrees", "TabM", "GNN", "ALSTM")
    oof, att, pool, exp_dates, dates = _make_cohort(models=models, folds=4, days_per_fold=15, symbols=[f"{2000 + i}" for i in range(40)])

    # 1. ExtraTrees: missing last fold (w3)
    oof = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("fold_id") == "w3")))
    # 2. TabM: missing 1 single day (day index 17 in w1)
    one_missing_day = dates[17]
    oof = oof.filter(~((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == one_missing_day)))
    # 3. GNN: missing 10% of pool stocks (4 of 40) every day -> 90% < 95%
    drop_syms = {f"{2000 + i}" for i in range(4)}
    oof = oof.filter(~((pl.col("model_name") == "GNN") & pl.col("symbol").is_in(list(drop_syms))))
    # 4. ALSTM: whole fold w2 has NaN / +inf / -inf / None raw_score
    oof = oof.with_columns(
        pl.when((pl.col("model_name") == "ALSTM") & (pl.col("fold_id") == "w2"))
        .then(
            pl.when(pl.col("symbol") == "2000").then(pl.lit(float("inf")))
            .when(pl.col("symbol") == "2001").then(pl.lit(float("-inf")))
            .when(pl.col("symbol") == "2002").then(pl.lit(None, dtype=pl.Float64))
            .otherwise(pl.lit(float("nan")))
        )
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )

    got = sel.select_roster(
        oof=oof,
        pool_by_date=pool,
        attestations=att,
        candidates=list(models),
        round_trip_cost=0.00585,
        seed=42,
        expected_fold_dates=exp_dates,
    )
    assert got["selected"] == ["LightGBM"]
    assert got["gate"]["signal_days"] == 60
    assert got["gate"]["rw_family"] == ["LightGBM"]

    et = got["gate"]["models"]["ExtraTrees"]
    assert et["first_failed_gate"] == "completeness"
    assert et["completeness"]["reason"] == "missing_dates"
    assert et["completeness"]["missing_folds"] == ["w3"]
    assert et["completeness"]["missing_dates_count"] == 15
    assert et["completeness"]["low_coverage_days_count"] == 0

    tabm = got["gate"]["models"]["TabM"]
    assert tabm["first_failed_gate"] == "completeness"
    assert tabm["completeness"]["reason"] == "missing_dates"
    assert tabm["completeness"]["missing_folds"] == []
    assert tabm["completeness"]["missing_dates_count"] == 1
    assert tabm["completeness"]["missing_dates_by_fold"] == {"w1": [one_missing_day]}
    assert tabm["completeness"]["low_coverage_days_count"] == 0

    gnn = got["gate"]["models"]["GNN"]
    assert gnn["first_failed_gate"] == "completeness"
    assert gnn["completeness"]["reason"] == "low_pool_coverage"
    assert gnn["completeness"]["missing_dates_count"] == 0
    assert gnn["completeness"]["low_coverage_days_count"] == 60
    assert gnn["completeness"]["min_pool_coverage"] == pytest.approx(0.90)

    alstm = got["gate"]["models"]["ALSTM"]
    assert alstm["first_failed_gate"] == "completeness"
    assert alstm["completeness"]["reason"] == "missing_dates"
    assert alstm["completeness"]["missing_folds"] == ["w2"]
    assert alstm["completeness"]["missing_dates_count"] == 15
    assert alstm["completeness"]["non_finite_rows"] == 15 * 40

    assert got["completeness"] == {
        "ALSTM": "missing_dates",
        "ExtraTrees": "missing_dates",
        "GNN": "low_pool_coverage",
        "TabM": "missing_dates",
    }
    json.dumps(got, allow_nan=False)


# ------------------------------------------------------------------------------------------------ Rule 2 & 3 boundary & edge cases


@pytest.mark.parametrize("n_syms,drop_n,should_pass", [
    (100, 5, True),   # 95/100 == 0.95 exact -> pass
    (100, 6, False),  # 94/100 == 0.94 < 0.95 -> fail
    (60, 3, True),    # 57/60 == 0.95 exact -> pass (IEEE 754 guard)
    (140, 7, True),   # 133/140 == 0.95 exact -> pass (IEEE 754 guard)
    (60, 4, False),   # 56/60 == 0.9333 < 0.95 -> fail
])
def test_pool_coverage_exact_95_percent_boundary(n_syms: int, drop_n: int, should_pass: bool):
    syms = [f"{3000 + i}" for i in range(n_syms)]
    oof, att, pool, exp_dates, dates = _make_cohort(
        models=("LightGBM", "ExtraTrees"), folds=2, days_per_fold=5, symbols=syms
    )
    target_day = dates[3]
    drop_syms = set(syms[:drop_n])
    oof = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == target_day) & pl.col("symbol").is_in(list(drop_syms))))

    comp, _ = sel.evaluate_completeness(
        oof=oof,
        pool_by_date=pool,
        candidates=("LightGBM", "ExtraTrees"),
        folds=["w0", "w1"],
        expected_fold_dates=exp_dates,
    )
    assert comp["LightGBM"]["passed"] is True
    assert comp["ExtraTrees"]["passed"] is should_pass
    if not should_pass:
        assert comp["ExtraTrees"]["reason"] == "low_pool_coverage"
        assert comp["ExtraTrees"]["low_coverage_days_count"] == 1
        assert comp["ExtraTrees"]["low_coverage_days"][0]["date"] == target_day
        assert comp["ExtraTrees"]["low_coverage_days"][0]["scored"] == n_syms - drop_n
        assert comp["ExtraTrees"]["low_coverage_days"][0]["union"] == n_syms


def test_rule2_compares_against_candidate_union_not_raw_pool_and_resists_duplicates_and_nonfinite():
    """SPEC §2 & §3.2/§3.3:
    - When 15% of raw pool stocks lack features for EVERY candidate (85% raw pool coverage, like
      December's 87.3% minimum), every candidate scores 100% of candidate union -> PASSES.
    - Duplicate rows for one symbol CANNOT inflate a model's scored stock count above 95%.
    - Partial NaN/inf on 10% of pool stocks on 1 day counts as missing -> FAILS low_pool_coverage.
    - Scoring only non-pool stocks on a pool day -> FAILS low_pool_coverage (scored=0).
    """
    all_syms = [f"{2000 + i}" for i in range(40)]
    feature_syms = all_syms[:34]  # 34/40 = 85% raw pool coverage across all candidates
    extra_non_pool = "9999"

    oof, att, _, exp_dates, dates = _make_cohort(
        models=("LightGBM", "ExtraTrees", "TabM", "GNN"), folds=2, days_per_fold=5, symbols=feature_syms
    )
    pool = {d: set(all_syms) for d in dates}  # raw pool has 40 stocks; union has 34

    # ExtraTrees: missing 4 of 34 (30/34 = 88.2% < 95%) on day 2, BUT duplicates symbol "2000" 10x!
    d2 = dates[2]
    et_drop = set(feature_syms[-4:])
    oof = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == d2) & pl.col("symbol").is_in(list(et_drop))))
    dup_row = oof.filter((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == d2) & (pl.col("symbol") == feature_syms[0]))
    oof = pl.concat([oof, *[dup_row for _ in range(10)]])

    # TabM: 4 of 34 stocks have NaN/+inf/-inf/None on day 4 -> 30/34 < 95%
    d4 = dates[4]
    oof = oof.with_columns(
        pl.when((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == d4) & (pl.col("symbol") == feature_syms[0])).then(pl.lit(float("nan")))
        .when((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == d4) & (pl.col("symbol") == feature_syms[1])).then(pl.lit(float("inf")))
        .when((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == d4) & (pl.col("symbol") == feature_syms[2])).then(pl.lit(float("-inf")))
        .when((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == d4) & (pl.col("symbol") == feature_syms[3])).then(pl.lit(None, dtype=pl.Float64))
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )

    # GNN: on day 6, has ONLY a non-pool symbol ("9999") -> observed day exists, 0 pool symbols!
    d6 = dates[6]
    oof = oof.filter(~((pl.col("model_name") == "GNN") & (pl.col("prediction_date") == d6)))
    non_pool_row = pl.DataFrame({
        "prediction_date": [d6],
        "symbol": [extra_non_pool],
        "market_segment": ["TWSE"],
        "model_name": ["GNN"],
        "raw_score": [0.42],
        "target_return": [0.01],
        "label_known_date": [dates[9]],
        "fold_id": ["w1"],
        "entry_limit_up": [False],
    })
    oof = pl.concat([oof, non_pool_row])

    comp, _ = sel.evaluate_completeness(
        oof=oof,
        pool_by_date=pool,
        candidates=("LightGBM", "ExtraTrees", "TabM", "GNN"),
        folds=["w0", "w1"],
        expected_fold_dates=exp_dates,
    )
    # LightGBM has 34/40 (85% of raw pool) == 34/34 (100% of union) -> PASSES!
    assert comp["LightGBM"]["passed"] is True
    assert comp["LightGBM"]["min_pool_coverage"] == pytest.approx(1.0)
    # ExtraTrees duplicates did NOT rescue 30/34 < 95%!
    assert comp["ExtraTrees"]["passed"] is False and comp["ExtraTrees"]["reason"] == "low_pool_coverage"
    assert comp["ExtraTrees"]["low_coverage_days"][0]["scored"] == 30
    assert comp["ExtraTrees"]["low_coverage_days"][0]["union"] == 34
    # TabM non-finite rows counted as missing!
    assert comp["TabM"]["passed"] is False and comp["TabM"]["reason"] == "low_pool_coverage"
    assert comp["TabM"]["non_finite_rows"] == 4
    # GNN non-pool-only row fails low_pool_coverage with scored=0!
    assert comp["GNN"]["passed"] is False and comp["GNN"]["reason"] == "low_pool_coverage"
    assert comp["GNN"]["low_coverage_days"][0]["scored"] == 0


def test_noetf_passes_in_etf_free_l2_pool_and_is_not_silently_exempted_if_pool_has_over_5pct_etfs():
    """SPEC §3.5: no silent relaxation for NOETF; passes naturally in ETF-free L2 pool (prod
    boardTradability.ts excludes ETFs), and fails honestly if >5% ETFs enter pool_by_date."""
    stocks = [f"{2300 + i}" for i in range(36)]
    etfs = ["0050", "0056", "00878", "00919"]  # 4 / 40 = 10% ETFs
    oof, att, _, exp_dates, dates = _make_cohort(
        models=("LightGBM", "LightGBM_NOETF"), folds=2, days_per_fold=5, symbols=stocks + etfs
    )
    # LightGBM_NOETF excludes ETFs ("00*")
    oof = oof.filter(~((pl.col("model_name") == "LightGBM_NOETF") & pl.col("symbol").str.starts_with("00")))

    # Prod L2 pool (ETF-free) -> 100% union coverage -> PASSES
    prod_pool = {d: set(stocks) for d in dates}
    comp_prod, _ = sel.evaluate_completeness(
        oof=oof, pool_by_date=prod_pool, candidates=("LightGBM", "LightGBM_NOETF"),
        folds=["w0", "w1"], expected_fold_dates=exp_dates,
    )
    assert comp_prod["LightGBM_NOETF"]["passed"] is True
    assert comp_prod["LightGBM_NOETF"]["min_pool_coverage"] == pytest.approx(1.0)

    # Pool containing 10% ETFs -> NOT silently relaxed -> FAILS low_pool_coverage (36/40 = 90%)
    etf_pool = {d: set(stocks + etfs) for d in dates}
    comp_etf, _ = sel.evaluate_completeness(
        oof=oof, pool_by_date=etf_pool, candidates=("LightGBM", "LightGBM_NOETF"),
        folds=["w0", "w1"], expected_fold_dates=exp_dates,
    )
    assert comp_etf["LightGBM_NOETF"]["passed"] is False
    assert comp_etf["LightGBM_NOETF"]["reason"] == "low_pool_coverage"
    assert comp_etf["LightGBM_NOETF"]["min_pool_coverage"] == pytest.approx(0.90)


def test_combined_missing_date_and_low_pool_coverage_reports_both_reasons():
    oof, att, pool, exp_dates, dates = _make_cohort(
        models=("LightGBM", "ExtraTrees"), folds=2, days_per_fold=5, symbols=[f"{2000 + i}" for i in range(40)]
    )
    # ExtraTrees missing day 1 AND missing 10% stocks on day 6
    oof = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == dates[1])))
    oof = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == dates[6]) & pl.col("symbol").is_in(["2000", "2001", "2002", "2003"])))
    comp, _ = sel.evaluate_completeness(
        oof=oof, pool_by_date=pool, candidates=("LightGBM", "ExtraTrees"),
        folds=["w0", "w1"], expected_fold_dates=exp_dates,
    )
    assert comp["ExtraTrees"]["passed"] is False
    assert comp["ExtraTrees"]["reason"] == "missing_dates+low_pool_coverage"
    assert comp["ExtraTrees"]["missing_dates_count"] == 1
    assert comp["ExtraTrees"]["low_coverage_days_count"] == 1


# ------------------------------------------------------------------------------------------------ Rule 4 Cohort-level missing dates


def test_rule4_all_candidates_missing_same_declared_date_raises_with_exact_date():
    oof, att, pool, exp_dates, dates = _make_cohort(models=("LightGBM", "ExtraTrees"), folds=2, days_per_fold=5)
    missing_day = dates[7]  # in w1
    oof_cut = oof.filter(pl.col("prediction_date") != missing_day)

    with pytest.raises(sel.CohortDatesIncompleteError) as exc_info:
        sel.select_roster(
            oof=oof_cut,
            pool_by_date=pool,
            attestations=att,
            candidates=("LightGBM", "ExtraTrees"),
            round_trip_cost=0.00585,
            seed=1,
            expected_fold_dates=exp_dates,
        )
    assert exc_info.value.reason == sel.COHORT_DATES_INCOMPLETE_REASON
    assert exc_info.value.missing_by_fold == {"w1": [missing_day]}
    assert missing_day in str(exc_info.value) and "w1" in str(exc_info.value)


def test_rule4_all_candidates_missing_whole_declared_fold_or_all_nan_day_raises():
    oof, att, pool, exp_dates, dates = _make_cohort(models=("LightGBM", "ExtraTrees"), folds=2, days_per_fold=5)

    # Case A: whole fold w1 missing from oof while declared in expected_fold_dates
    oof_no_w1 = oof.filter(pl.col("fold_id") != "w1")
    with pytest.raises(sel.CohortDatesIncompleteError) as exc_w1:
        sel.select_roster(
            oof=oof_no_w1, pool_by_date=pool, attestations=att,
            candidates=("LightGBM", "ExtraTrees"), round_trip_cost=0.00585, seed=1,
            expected_fold_dates=exp_dates,
        )
    assert exc_w1.value.missing_by_fold == {"w1": exp_dates["w1"]}

    # Case B: all candidates have NaN on day 3 (even WITHOUT expected_fold_dates!)
    nan_day = dates[3]
    oof_all_nan = oof.with_columns(
        pl.when(pl.col("prediction_date") == nan_day).then(pl.lit(float("nan"))).otherwise(pl.col("raw_score")).alias("raw_score")
    )
    with pytest.raises(sel.CohortDatesIncompleteError) as exc_nan:
        sel.select_roster(
            oof=oof_all_nan, pool_by_date=pool, attestations=att,
            candidates=("LightGBM", "ExtraTrees"), round_trip_cost=0.00585, seed=1,
        )
    assert exc_nan.value.missing_by_fold == {"w0": [nan_day]}

    # Case C: empty declared fold dates
    with pytest.raises(sel.CohortDatesIncompleteError) as exc_empty:
        sel.select_roster(
            oof=oof, pool_by_date=pool, attestations=att,
            candidates=("LightGBM", "ExtraTrees"), round_trip_cost=0.00585, seed=1,
            expected_fold_dates={**exp_dates, "w2": []},
        )
    assert exc_empty.value.empty_folds == ["w2"]


def test_declared_fold_dates_helper_handles_test_range_and_explicit_test_dates():
    prices = pl.DataFrame({
        "date": ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05"],
        "symbol": ["2330"] * 5,
        "open": [100.0] * 5,
        "close": [101.0] * 5,
    })
    manifest = {
        "windows": [
            {"window_id": 0, "test_range": ["2026-06-01", "2026-06-03"]},
            {"window_id": 1, "test_range": ["2026-06-04", "2026-06-05"], "test_dates": ["2026-06-04", "2026-06-05"]},
        ]
    }
    got = life.declared_fold_dates(manifest, prices)
    assert got == {"w0": ["2026-06-01", "2026-06-02", "2026-06-03"], "w1": ["2026-06-04", "2026-06-05"]}


def test_rule4_lifecycle_stops_unsealed_and_job_callback_reports_missing_dates(monkeypatch, caplog):
    """End-to-end Rule 4 in run_r33_monthly_lifecycle + oof_materialize_job_main:
    when all candidates miss a declared trading date (even day 0 of w0!), lifecycle returns
    status='failed', reason='r33_cohort_declared_dates_missing', does NOT seal roster_selection.json,
    does NOT dispatch full-fit, and job callback surfaces missing_declared_dates."""
    import oof_materialize_job_main as job_main
    from services import active8_oof_cohort_materializer as mat, r33_calibration_job
    from test_r33_monthly_lifecycle import Bucket, Learning, _manifest, _patch_lifecycle, _run

    oof, att, pool, exp_dates, dates = _make_cohort(
        models=list(roster.R33_MODELS), folds=2, days_per_fold=5, symbols=[f"{2000 + i}" for i in range(20)]
    )
    missing_day = dates[0]  # very first declared day of w0!
    oof_missing = oof.filter(pl.col("prediction_date") != missing_day)
    prices = pl.DataFrame({
        "date": dates,
        "symbol": ["2000"] * len(dates),
        "open": [100.0] * len(dates),
        "close": [101.0] * len(dates),
    })
    manifest = _manifest()
    manifest["windows"] = [
        {"window_id": 0, "test_range": [exp_dates["w0"][0], exp_dates["w0"][-1]]},
        {"window_id": 1, "test_range": [exp_dates["w1"][0], exp_dates["w1"][-1]]},
    ]

    bucket = Bucket()
    real_select = sel.select_roster
    calls, _ = _patch_lifecycle(monkeypatch, checks_status="pass", manifest=manifest)
    # Restore REAL select_roster (un-stubbed!) so completeness runs for real inside lifecycle.
    monkeypatch.setattr(sel, "select_roster", real_select)
    monkeypatch.setattr(mat, "load_oof_prediction_rows", lambda m, bucket: oof_missing.to_dicts())
    monkeypatch.setattr(sel, "load_challenger_oof", lambda m, bucket: ([], {}))
    monkeypatch.setattr(sel, "family_attestations", lambda m, bucket: att)
    monkeypatch.setattr(r33_calibration_job, "load_l2_pool", lambda q, start, end: (pool, {"days": len(pool)}))
    seen_price_starts: list[str] = []

    def _load_prices(b, prefix, start):
        seen_price_starts.append(start)
        return prices.filter(pl.col("date") >= start), {"rows": prices.height}

    monkeypatch.setattr(life, "load_raw_open_close", _load_prices)
    monkeypatch.delenv("R33_SELECTION_EXCLUDED", raising=False)

    with caplog.at_level(logging.ERROR, logger="services.r33_monthly_lifecycle"):
        res = _run(bucket, learning=Learning())

    assert seen_price_starts == [dates[0]]  # started at w0.test_range[0], NOT dates[1]!
    assert res["status"] == "failed"
    assert res["reason"] == sel.COHORT_DATES_INCOMPLETE_REASON
    assert res["missing_declared_dates"] == {"w0": [missing_day]}
    assert res["training_dispatched"] is False
    assert calls["dispatch"] == []
    assert "r33/monthly_candidates/c-r33/roster_selection.json" not in bucket.store
    assert any(missing_day in rec.message for rec in caplog.records)

    # Verify job callback + summary surface missing_declared_dates and exit non-zero.
    callbacks: list[dict] = []

    async def _capture_cb(payload):
        callbacks.append(payload)

    monkeypatch.setattr(job_main, "_callback_worker", _capture_cb)
    monkeypatch.delenv(sel.EXPECTED_R33_ENV_VAR, raising=False)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "oof_lifecycle")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2027-01-03")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-976-r4")
    monkeypatch.delenv("OOF_MATERIALIZE_SCHEDULER_TICKET_ID", raising=False)
    monkeypatch.delenv("OOF_MATERIALIZE_SCHEDULER_RUN_ID", raising=False)

    async def _exec_r4(**kw):
        return res

    monkeypatch.setattr(job_main, "_execute_lifecycle", _exec_r4)
    assert asyncio.run(job_main._run()) == 1
    cb = callbacks[-1]
    assert cb["status"] == "error"
    assert cb["error"] == f"RuntimeError: r33_monthly_candidate_failed:{sel.COHORT_DATES_INCOMPLETE_REASON}"
    assert f"missing_declared_dates=w0={missing_day}" in cb["summary"]
    assert cb["metadata"]["missing_declared_dates"] == {"w0": [missing_day]}


# ------------------------------------------------------------------------------------------------ Rule 6 Incumbent completeness in callback


def test_rule6_incumbent_failing_completeness_surfaces_in_health_lifecycle_and_callback(monkeypatch, caplog):
    """SPEC §3.6: an incumbent member failing completeness is surfaced in incumbent_health.json,
    lifecycle return dict, WARNING log, and oof_materialize_job_main callback summary & metadata
    (even when new roster succeeds with status='new_ok'), and also for R33_SELECTION_EXCLUDED
    and all-NaN unavailable fallback."""
    import oof_materialize_job_main as job_main
    from services import active8_oof_cohort_materializer as mat, r33_calibration_job
    from test_r33_monthly_lifecycle import Bucket, Learning, _manifest, _patch_lifecycle, _registry_with_metadata, _run

    oof, att, pool, exp_dates, dates = _make_cohort(
        models=(*S9, "LightGBM"), folds=4, days_per_fold=15, symbols=[f"{2000 + i}" for i in range(40)]
    )
    # Break incumbent member TabM_MKT9 (missing 1 day) and excluded incumbent ExtraTrees_MKT18 (missing 10% stocks on day 5)
    broken_day = dates[10]
    oof_broken = oof.filter(~((pl.col("model_name") == "TabM_MKT9") & (pl.col("prediction_date") == broken_day)))
    oof_broken = oof_broken.filter(
        ~((pl.col("model_name") == "ExtraTrees_MKT18") & (pl.col("prediction_date") == dates[5]) & pl.col("symbol").is_in(["2000", "2001", "2002", "2003"]))
    )

    serving = {"ensemble_artifact_id": "ens-dec", "model_order": list(S9)}
    receipt = sel.select_roster(
        oof=oof_broken,
        pool_by_date=pool,
        attestations=att,
        candidates=list(roster.R33_CANDIDATE_MODELS),
        round_trip_cost=0.00585,
        seed=sel.selection_seed("r6" * 32),
        serving=serving,
        selection_excluded=["ExtraTrees_MKT18"],
        expected_fold_dates=exp_dates,
    )
    assert receipt["status"] == "selected"
    assert "TabM_MKT9" not in receipt["selected"]
    assert receipt["gate"]["models"]["TabM_MKT9"]["first_failed_gate"] == "completeness"

    health = sel.build_incumbent_health(
        oof=oof_broken,
        pool_by_date=pool,
        selection=receipt,
        round_trip_cost=0.00585,
        cohort_id="c-jan",
        manifest_checksum="m" * 64,
        knowledge_cutoff_date="2027-01-03",
        expected_fold_dates=exp_dates,
    )
    assert health["status"] == "new_ok"
    by_member = {m["model_name"]: m for m in health["members"]}
    assert by_member["TabM_MKT9"]["first_failed_gate"] == "completeness"
    assert by_member["TabM_MKT9"]["reason"] == "completeness:missing_dates"
    assert by_member["TabM_MKT9"]["completeness_passed"] is False
    # Excluded incumbent member with low pool coverage is ALSO flagged!
    assert by_member["ExtraTrees_MKT18"]["selection_excluded"] is True
    assert by_member["ExtraTrees_MKT18"]["first_failed_gate"] == "completeness"
    assert by_member["ExtraTrees_MKT18"]["completeness_passed"] is False

    cf_by_name = {c["model_name"]: c for c in health["completeness_failures"]}
    assert set(cf_by_name) == {"TabM_MKT9", "ExtraTrees_MKT18"}
    assert cf_by_name["TabM_MKT9"]["reason"] == "missing_dates"
    assert cf_by_name["TabM_MKT9"]["missing_dates_count"] == 1
    assert cf_by_name["ExtraTrees_MKT18"]["reason"] == "low_pool_coverage"
    assert cf_by_name["ExtraTrees_MKT18"]["low_coverage_days_count"] == 1

    # Also verify all-NaN incumbent fallback (unavailable) still preserves completeness_failures from selection!
    oof_all_nan_inc = oof.with_columns(
        pl.when(pl.col("model_name") == "TabM_MKT9").then(pl.lit(float("nan"))).otherwise(pl.col("raw_score")).alias("raw_score")
    )
    rec_nan = sel.select_roster(
        oof=oof_all_nan_inc, pool_by_date=pool, attestations=att,
        candidates=list(roster.R33_CANDIDATE_MODELS), round_trip_cost=0.00585,
        seed=sel.selection_seed("r6n" + "0" * 61), serving=serving, expected_fold_dates=exp_dates,
    )
    extracted = sel.incumbent_completeness_failures_from_selection(rec_nan)
    assert len(extracted) == 1 and extracted[0]["model_name"] == "TabM_MKT9"
    assert extracted[0]["reason"] == "missing_dates" and extracted[0]["non_finite_rows"] == 60 * 40

    # End-to-end inside run_r33_monthly_lifecycle + oof_materialize_job_main callback!
    class ServingLearning(Learning):
        def query(self, sql, params=None, *args, **kwargs):
            if "active8_ensemble_pointer_v1" in sql:
                return [{"artifact_id": "ens-live", "cohort_id": "c-dec", "training_run_id": "run-dec",
                         "state": "production", "model_order": json.dumps(list(S9))}]
            return super().query(sql, params, *args, **kwargs)

    bucket = Bucket()
    registry = _registry_with_metadata(bucket)
    full_fit = {"status": "completed", "retry_required": False, "release_registry": registry}
    manifest = _manifest()
    manifest["windows"] = [
        {"window_id": f, "test_range": [exp_dates[f"w{f}"][0], exp_dates[f"w{f}"][-1]]}
        for f in range(4)
    ]
    prices = pl.DataFrame({"date": dates, "symbol": ["2000"] * len(dates), "open": [100.0] * len(dates), "close": [101.0] * len(dates)})
    _patch_lifecycle(monkeypatch, checks_status="pass", full_fit=full_fit, manifest=manifest, selected=list(receipt["selected"]))
    # Return our real receipt (with TabM_MKT9 failing completeness) from select_roster!
    monkeypatch.setattr(sel, "select_roster", lambda **kw: {**receipt, "selected": list(roster.R33_MODELS)})
    fam_rows = oof_broken.filter(pl.col("model_name").is_in(list(roster.R33_MODELS))).to_dicts()
    ch_rows = oof_broken.filter(pl.col("model_name").is_in(list(roster.R33_CHALLENGER_MODELS))).to_dicts()
    monkeypatch.setattr(mat, "load_oof_prediction_rows", lambda m, bucket: fam_rows)
    monkeypatch.setattr(sel, "load_challenger_oof", lambda m, bucket: (ch_rows, {}))
    monkeypatch.setattr(r33_calibration_job, "load_l2_pool", lambda q, start, end: (pool, {"days": len(pool)}))
    monkeypatch.setattr(life, "load_raw_open_close", lambda b, prefix, start: (prices, {"rows": prices.height}))
    monkeypatch.delenv("R33_SELECTION_EXCLUDED", raising=False)

    with caplog.at_level(logging.WARNING, logger="services.r33_monthly_lifecycle"):
        lc_res = _run(bucket, learning=ServingLearning())

    assert lc_res["status"] == "materialized"
    assert lc_res["incumbent_health"]["status"] == "new_ok"
    assert {c["model_name"] for c in lc_res["incumbent_health"]["completeness_failures"]} == {"TabM_MKT9", "ExtraTrees_MKT18"}
    assert any("incumbent completeness failed" in rec.message for rec in caplog.records)

    callbacks: list[dict] = []

    async def _capture_cb(payload):
        callbacks.append(payload)

    monkeypatch.setattr(job_main, "_callback_worker", _capture_cb)
    monkeypatch.delenv(sel.EXPECTED_R33_ENV_VAR, raising=False)
    monkeypatch.setenv("OOF_MATERIALIZE_MODE", "oof_lifecycle")
    monkeypatch.setenv("OOF_MATERIALIZE_CADENCE", "monthly")
    monkeypatch.setenv("OOF_MATERIALIZE_END_DATE", "2027-01-03")
    monkeypatch.setenv("OOF_MATERIALIZE_RUN_ID", "run-976-r6")
    monkeypatch.delenv("OOF_MATERIALIZE_SCHEDULER_TICKET_ID", raising=False)
    monkeypatch.delenv("OOF_MATERIALIZE_SCHEDULER_RUN_ID", raising=False)

    async def _exec_r6(**kw):
        return lc_res

    monkeypatch.setattr(job_main, "_execute_lifecycle", _exec_r6)
    assert asyncio.run(job_main._run()) == 0
    cb = callbacks[-1]
    assert "incumbent_completeness_failed=TabM_MKT9:missing_dates,ExtraTrees_MKT18:low_pool_coverage" in cb["summary"]
    cb_cf = cb["metadata"]["incumbent_health"]["completeness_failures"]
    assert [c["model_name"] for c in cb_cf] == ["TabM_MKT9", "ExtraTrees_MKT18"]


# ------------------------------------------------------------------------------------------------ Card #981 Part B: Constant-score day


def test_constant_score_day_fails_completeness_distinct_from_missing_rows():
    """Card #981 Part B (and kills M5): a day where a candidate outputs identical finite scores
    for all stocks (only 1 distinct finite value) counts as unscored/missing, fails completeness
    with reason 'constant_score_days' (distinct from 'missing_dates'), stays out of rw_family
    and roster S, and leaves healthy models bit-for-bit identical."""
    models = ("LightGBM", "ExtraTrees", "TabM", "GNN")
    oof, att, pool, exp_dates, dates = _make_cohort(
        models=models, folds=4, days_per_fold=15, symbols=[f"{2000 + i}" for i in range(40)]
    )

    # ExtraTrees: 1 constant-score day (all stocks = 0.5 on dates[17] in w1).
    const_day = dates[17]
    # TabM: 1 missing-row day (no rows on dates[18] in w1).
    miss_day = dates[18]
    oof_mod = oof.filter(~((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == miss_day)))
    oof_mod = oof_mod.with_columns(
        pl.when((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == const_day))
        .then(pl.lit(0.5))
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )

    # Baseline without ExtraTrees and TabM to confirm complete models are unaffected.
    base_clean = sel.select_roster(
        oof=oof.filter(pl.col("model_name").is_in(["LightGBM", "GNN"])),
        pool_by_date=pool,
        attestations={k: att[k] for k in ("LightGBM", "GNN")},
        candidates=list(models),
        round_trip_cost=0.00585,
        seed=981,
        expected_fold_dates=exp_dates,
    )

    got = sel.select_roster(
        oof=oof_mod,
        pool_by_date=pool,
        attestations=att,
        candidates=list(models),
        round_trip_cost=0.00585,
        seed=981,
        expected_fold_dates=exp_dates,
    )
    assert got["selected"] == ["LightGBM", "GNN"]
    assert got["gate"]["rw_family"] == ["LightGBM", "GNN"]
    assert got["gate"]["signal_days"] == 60
    assert got["completeness"] == {
        "ExtraTrees": "constant_score_days",
        "TabM": "missing_dates",
    }

    et = got["gate"]["models"]["ExtraTrees"]
    assert et["passed_all_gates"] is False
    assert et["in_roster"] is False
    assert et["first_failed_gate"] == "completeness"
    assert et["failed_gates"] == ["completeness"]
    assert et["completeness"]["passed"] is False
    assert et["completeness"]["reason"] == "constant_score_days"
    assert et["completeness"]["expected_dates"] == 60
    assert et["completeness"]["observed_dates"] == 59
    assert et["completeness"]["missing_dates_count"] == 0
    assert et["completeness"]["missing_dates_by_fold"] == {}
    assert et["completeness"]["constant_score_days_count"] == 1
    assert et["completeness"]["constant_score_dates_by_fold"] == {"w1": [const_day]}
    assert et["completeness"]["low_coverage_days_count"] == 0
    assert et["signal"]["in_rw_family"] is False

    tm = got["gate"]["models"]["TabM"]
    assert tm["completeness"]["reason"] == "missing_dates"
    assert tm["completeness"]["missing_dates_count"] == 1
    assert tm["completeness"]["missing_dates_by_fold"] == {"w1": [miss_day]}
    assert tm["completeness"]["constant_score_days_count"] == 0
    assert tm["completeness"]["constant_score_dates_by_fold"] == {}

    # Healthy models are bit-identical.
    for m in ("LightGBM", "GNN"):
        assert got["gate"]["models"][m] == base_clean["gate"]["models"][m]
    assert got["rule"]["completeness"]["constant_score_day_as_missing"] is True
    json.dumps(got, allow_nan=False)


def test_constant_score_day_combined_cases_rule4_and_incumbent_health():
    """Card #981 Part B edge cases:
    - Combined missing_dates + constant_score_days + low_pool_coverage reports all three cleanly.
    - Partial NaN + all remaining finite scores equal -> still caught as constant_score_days.
    - Whole-fold constant scores -> missing_folds includes that fold, reason='constant_score_days'.
    - All evaluated candidates constant-score on the same declared date -> Rule 4 raises CohortDatesIncompleteError.
    - Incumbent member with constant-score day surfaces in incumbent_health completeness_failures.
    """
    models = ("LightGBM", "ExtraTrees", "TabM", "GNN")
    oof, att, pool, exp_dates, dates = _make_cohort(
        models=models, folds=3, days_per_fold=10, symbols=[f"{2000 + i}" for i in range(40)]
    )

    # ExtraTrees: missing day 2 (w0) + constant-score day 12 (w1) + low-coverage day 22 (w2).
    oof_e = oof.filter(~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == dates[2])))
    oof_e = oof_e.filter(
        ~((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == dates[22]) & pl.col("symbol").is_in(["2000", "2001", "2002", "2003"]))
    )
    oof_e = oof_e.with_columns(
        pl.when((pl.col("model_name") == "ExtraTrees") & (pl.col("prediction_date") == dates[12]))
        .then(pl.lit(0.25))
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )
    # TabM: partial NaN (2 stocks) + remaining 38 finite stocks all identical (0.0) on dates[5].
    oof_e = oof_e.with_columns(
        pl.when((pl.col("model_name") == "TabM") & (pl.col("prediction_date") == dates[5]))
        .then(
            pl.when(pl.col("symbol").is_in(["2000", "2001"])).then(pl.lit(float("nan"))).otherwise(pl.lit(0.0))
        )
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )
    # GNN: whole fold w2 has constant score 0.77.
    oof_e = oof_e.with_columns(
        pl.when((pl.col("model_name") == "GNN") & (pl.col("fold_id") == "w2"))
        .then(pl.lit(0.77))
        .otherwise(pl.col("raw_score"))
        .alias("raw_score")
    )

    comp, _ = sel.evaluate_completeness(
        oof=oof_e,
        pool_by_date=pool,
        candidates=models,
        folds=["w0", "w1", "w2"],
        expected_fold_dates=exp_dates,
    )
    assert comp["LightGBM"]["passed"] is True
    assert comp["ExtraTrees"]["passed"] is False
    assert comp["ExtraTrees"]["reason"] == "missing_dates+constant_score_days+low_pool_coverage"
    assert comp["ExtraTrees"]["observed_dates"] == 28
    assert comp["ExtraTrees"]["missing_dates_count"] == 1
    assert comp["ExtraTrees"]["missing_dates_by_fold"] == {"w0": [dates[2]]}
    assert comp["ExtraTrees"]["constant_score_days_count"] == 1
    assert comp["ExtraTrees"]["constant_score_dates_by_fold"] == {"w1": [dates[12]]}
    assert comp["ExtraTrees"]["low_coverage_days_count"] == 1

    assert comp["TabM"]["passed"] is False
    assert comp["TabM"]["reason"] == "constant_score_days"
    assert comp["TabM"]["constant_score_days_count"] == 1
    assert comp["TabM"]["non_finite_rows"] == 2

    assert comp["GNN"]["passed"] is False
    assert comp["GNN"]["reason"] == "constant_score_days"
    assert comp["GNN"]["missing_folds"] == ["w2"]
    assert comp["GNN"]["missing_dates_count"] == 0
    assert comp["GNN"]["constant_score_days_count"] == 10

    # Rule 4: ALL candidates constant-score on dates[7] -> raises CohortDatesIncompleteError.
    oof_all_const = oof.with_columns(
        pl.when(pl.col("prediction_date") == dates[7]).then(pl.lit(0.5)).otherwise(pl.col("raw_score")).alias("raw_score")
    )
    with pytest.raises(sel.CohortDatesIncompleteError) as exc_info:
        sel.evaluate_completeness(
            oof=oof_all_const,
            pool_by_date=pool,
            candidates=models,
            folds=["w0", "w1", "w2"],
            expected_fold_dates=exp_dates,
        )
    assert exc_info.value.missing_by_fold == {"w0": [dates[7]]}

    # Incumbent health surfaces constant_score_days_count & reason.
    serving = {"ensemble_artifact_id": "ens-981", "model_order": ["LightGBM", "ExtraTrees"]}
    receipt = sel.select_roster(
        oof=oof_e,
        pool_by_date=pool,
        attestations=att,
        candidates=models,
        round_trip_cost=0.00585,
        seed=981,
        serving=serving,
        expected_fold_dates=exp_dates,
    )
    cf = sel.incumbent_completeness_failures_from_selection(receipt)
    assert len(cf) == 1
    assert cf[0]["model_name"] == "ExtraTrees"
    assert cf[0]["reason"] == "missing_dates+constant_score_days+low_pool_coverage"
    assert cf[0]["constant_score_days_count"] == 1
    assert cf[0]["missing_dates_count"] == 1
