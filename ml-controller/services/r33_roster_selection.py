"""R33 monthly roster selection: an absolute per-model gate, then a bidirectional stepwise over its passers.

Wei 2026-11-29 ("月訓的核心是全部都跑，有過的就入選"): no incumbent, no top-k. Wei 2026-12-06 (receipt v2): the
gate passers are the stepwise start and its only candidates (section "Stepwise" below). Every candidate - the families of the cohort manifest (model_set) and the
allow-listed challengers of its windows (challenger_metrics, alpha_model_roster.R33_CHALLENGER_SLOTS) - faces the same gate:

1. Leakage: every fold OOF attests train_label_known_max < test_start. A candidate with no OOF on a
   fold (a challenger the budget stopped, a family whose attestation is missing) is untestable and
   out ("unattested"); a challenger with no OOF at all is out ("no_oof").
2. Signal: the model's own pool daily IC (Spearman of raw_score vs the label, entry-limit-up rows out)
   must have a positive mean: studentized Romano-Wolf stepdown over every testable candidate jointly
   (FWER ALPHA, stationary bootstrap) with p_adj <= ALPHA, and the 90% HAC lower bound > 0. The signal
   measure is pool IC because a single model's cost-net excess measured no signal (replay phase 3:
   0-3% power, and models with negative single cost-net still added to the composite's).
3. Tail guard (hard for every candidate): the last three folds' universe daily IC 90% HAC upper bound
   below zero, or fewer than three days, is out.

Stepwise (v2): start S = the gate passers. Each round tries removals first (only while |S| > 1), then
additions of passers outside S. A move qualifies when, on the paired common days of the composite
(equal-weight mean_z) day series with and without the move, the daily pool IC difference has a 90% HAC
lower bound > 0 AND the net-of-cost difference (C2 day series: crossfit picks above cost, mean excess
minus cost) has a 90% HAC upper bound >= 0. The qualifying move with the largest mean IC difference is
taken (ties: the larger model name, then the larger mean net difference); a move into a set already
visited is not taken. Rounds repeat until a round changes nothing. Every evaluated move is in the receipt.

S is the stepwise result in R33_SLOT_ORDER. The composite (equal-weight mean_z of S) must then pass
the existing full-sample checks (r33_oof_checks inversion: daily IC > 0; isotonic top, C1, C2 mean - se
> 0 at the trading:config round trip). An empty S or a failing composite is fail-closed: the receipt
says so and nothing downstream (full-fit, calibration, cutover) runs, so serving stays unchanged.

Pure computation; the lifecycle loads the OOF and seals the receipt (write-once).
"""
from __future__ import annotations

from fractions import Fraction
import hashlib
import io
import json
import math
import numbers
import os
import time
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import spearmanr

SCHEMA = "r33-roster-selection-v3"
# Receipts a registered artifact may carry (selection_admission): v1 = gate only (2026-11/12 cohorts),
# v2 = gate + stepwise (2026-12), v3 = gate + family_pick/dedup + stepwise.
SCHEMAS = ("r33-roster-selection-v1", "r33-roster-selection-v2", SCHEMA)
# The D1 evidence row (learning 0076 CHECK, worker modelRoster.ts) is unchanged: v3 only adds fields.
EVIDENCE_SCHEMA = "r33-roster-selection-evidence-v1"
SELECTION_MODES = ("family_pick", "dedup")
# D0 (board#717, output/r33-decouple-20261215/D0_DECISION.md, 2026-12-19): mode (b) variants + dedup 0.90; Wei 2026-12-19 AQ Q1/Q2.
SELECTION_MODE = "dedup"
DEDUP_THRESHOLD = 0.90
DEDUP_SENSITIVITY = (0.85, 0.95)
DEDUP_DISABLED_ENV = "R33_ROSTER_DEDUP_DISABLED"
SELECTION_EXCLUDED_ENV = "R33_SELECTION_EXCLUDED"
SELECTION_EXCLUDED_REASON = "screened_out_comparator_only"
EXPECTED_R33_ENV_VAR = "OOF_MATERIALIZE_EXPECTED_R33_ENV"
# Exact 4-env parity set between controller service and active8-oof-materialize Cloud Run Job
# (Card #968 F1). STRICTLY excludes R33_RESEARCH_ARMS_DISABLED (Job-only per M1-c prod readback).
R33_SERVICE_JOB_PARITY_ENVS: tuple[str, ...] = (
    "R33_SELECTION_EXCLUDED",
    "R33_FAMILY_DISABLED",
    "R33_OOF_CHALLENGER_MODELS",
    "R33_OOF_CHALLENGERS_DISABLED",
)
INCUMBENT_HEALTH_SCHEMA = "r33-incumbent-health-v1"
INCUMBENT_HEALTH_PATH = "r33/monthly_candidates/{cohort_id}/incumbent_health.json"
INCUMBENT_HEALTH_MAX_SECONDS = 300.0
INCUMBENT_HEALTH_TIMEOUT_REASON = "incumbent_health_timeout"
INCUMBENT_HEALTH_STATUSES = (
    "new_ok",
    "new_blocked_incumbent_ok",
    "new_blocked_incumbent_failing",
    "unavailable",
)
# Card #976: candidate completeness gate before per-model gates.
COMPLETENESS_MIN_POOL_COVERAGE = 0.95
COHORT_DATES_INCOMPLETE_REASON = "r33_cohort_declared_dates_missing"


class CohortDatesIncompleteError(ValueError):
    """Raised when every candidate is missing one or more declared fold test dates (Card #976 Rule 4).

    This is a cohort/calendar defect rather than a single candidate defect: monthly selection must
    stop without sealing `roster_selection.json` and report the exact missing fold(s) and date(s).
    """

    def __init__(self, *, missing_by_fold: dict[str, list[str]], empty_folds: list[str] | None = None):
        self.reason = COHORT_DATES_INCOMPLETE_REASON
        self.missing_by_fold = {str(f): sorted(str(d) for d in ds) for f, ds in sorted(missing_by_fold.items()) if ds}
        self.empty_folds = sorted(str(f) for f in (empty_folds or ()))
        parts = [f"{f}={','.join(ds)}" for f, ds in self.missing_by_fold.items()]
        if self.empty_folds:
            parts.append("empty_folds=" + ",".join(self.empty_folds))
        super().__init__(f"{COHORT_DATES_INCOMPLETE_REASON}:{';'.join(parts) or 'unknown'}")


class IncumbentHealthTimeoutError(TimeoutError):
    """Raised when monthly incumbent healthcheck exceeds its wall-clock budget (F3)."""

    def __init__(self, elapsed_seconds: float, max_seconds: float):
        self.elapsed_seconds = float(elapsed_seconds)
        self.max_seconds = float(max_seconds)
        super().__init__(
            f"{INCUMBENT_HEALTH_TIMEOUT_REASON}:elapsed={self.elapsed_seconds:.2f}s>max={self.max_seconds:.2f}s"
        )
RULE = f"absolute-per-model-gate-then-{SELECTION_MODE}-then-bidirectional-stepwise-v3"
# The gate (and so its RW bootstrap seed) is unchanged from v1: the seed stays keyed to the v1 rule name.
GATE_RULE = "absolute-per-model-gate-v1"
STEPWISE_MAX_ROUNDS = 30
ALPHA = 0.10
HAC_LEVEL = 0.90
RW_BOOTSTRAP = 2000
RW_BLOCK_LENGTH = 5.0
TAIL_FOLDS = 3
MIN_DAY_ROWS = 3  # a day's IC needs more than two rows
MIN_SIGNAL_DAYS = 3  # a HAC bound needs three days


def rule(selection_mode: str | None = None) -> dict:
    mode = SELECTION_MODE if selection_mode is None else str(selection_mode)
    if mode not in SELECTION_MODES:
        raise ValueError(f"r33_selection_mode_invalid:{mode}")
    return dict(rule=f"absolute-per-model-gate-then-{mode}-then-bidirectional-stepwise-v3",
                selection_mode=mode,
                signal="pool_daily_spearman_ic", fwer="studentized_romano_wolf_stepdown",
                alpha=ALPHA, hac_level=HAC_LEVEL, rw_bootstrap=RW_BOOTSTRAP, rw_block_length=RW_BLOCK_LENGTH,
                rw_family="testable_candidates_common_days", min_signal_days=MIN_SIGNAL_DAYS,
                tail_guard=dict(folds=TAIL_FOLDS, statistic="universe_daily_ic_hac90_upper", fail_below=0.0,
                                min_days=3),
                gate_rule=GATE_RULE,
                family_pick=dict(metric="signal.mean_ic",
                                 tie=["signal.hac90_lower_desc", "incumbent_first", "r33_slot_order_asc"],
                                 eligible="passed_all_gates", horizon_grouped_families=True),
                dedup=dict(timing="post_gate_pre_stepwise", scope="cross_family", order="signal.mean_ic_desc",
                           tie=["signal.hac90_lower_desc", "incumbent_first", "r33_slot_order_asc"],
                           metric="common_pool_daily_raw_score_spearman_mean", threshold=DEDUP_THRESHOLD,
                           sensitivity=list(DEDUP_SENSITIVITY), disabled_env=DEDUP_DISABLED_ENV),
                stepwise=dict(start=f"{mode}_passers", candidates=f"{mode}_passers", order="removals_then_additions",
                              series="composite_equal_weight_mean_z_pool_day_series",
                              qualify=dict(d_ic="paired_daily_pool_ic_hac90_lower", d_ic_above=0.0,
                                           d_net="paired_daily_c2_net_of_cost_hac90_upper", d_net_at_least=0.0,
                                           min_common_days=MIN_SIGNAL_DAYS),
                              choose="max_mean_d_ic_then_model_name_then_mean_d_net", cycle_guard="visited_sets",
                              max_rounds=STEPWISE_MAX_ROUNDS),
                composite="equal_weight_mean_z", composite_checks="r33_oof_checks.inversion",
                completeness=dict(require_all_declared_fold_dates=True,
                                  min_pool_coverage=COMPLETENESS_MIN_POOL_COVERAGE,
                                  non_finite_as_missing=True,
                                  constant_score_day_as_missing=True),
                gates=list(GATES))


def selection_seed(manifest_checksum: str) -> int:
    """The RW bootstrap seed: a pure function of the cohort, so a rerun re-derives the same S."""
    return int(hashlib.sha256(f"{GATE_RULE}:{manifest_checksum}".encode()).hexdigest()[:16], 16)


# ------------------------------------------------------------------------------------------------ series
def daily_ic(oof: pl.DataFrame, model: str, pool_by_date: dict[str, set[str]] | None) -> dict[str, float]:
    """Per prediction_date Spearman IC of the model's raw_score vs target_return (entry limit-up out),
    inside the day's pool when pool_by_date is given (a day outside the pool has no value)."""
    part = oof.filter((pl.col("model_name") == model) & ~pl.col("entry_limit_up")
                      & pl.col("raw_score").is_finite() & pl.col("target_return").is_finite())
    out = {}
    for (day,), group in part.group_by(["prediction_date"]):
        if pool_by_date is not None:
            if day not in pool_by_date:
                continue
            group = group.filter(pl.col("symbol").is_in(list(pool_by_date[day])))
        if group.height >= MIN_DAY_ROWS:
            value = float(spearmanr(group["raw_score"], group["target_return"])[0])
            if np.isfinite(value):
                out[str(day)] = value
    return out


def _hac_bounds(values):
    from services.r33_oof_checks import _hac_bounds as bounds
    return bounds(values, level=HAC_LEVEL)


def stationary_indices(n: int, draws: int, rng, block_length: float = RW_BLOCK_LENGTH) -> np.ndarray:
    idx = np.empty((draws, n), dtype=int)
    idx[:, 0] = rng.integers(0, n, size=draws)
    jumps = rng.random((draws, n)) < 1.0 / block_length
    fresh = rng.integers(0, n, size=(draws, n))
    for t in range(1, n):
        idx[:, t] = np.where(jumps[:, t], fresh[:, t], (idx[:, t - 1] + 1) % n)
    return idx


def hac_se_batch(xb: np.ndarray) -> np.ndarray:
    """B x T x K -> B x K Bartlett HAC se of the column means (lag rule of r33_oof_checks._hac_bounds)."""
    _, t, _ = xb.shape
    c = xb - xb.mean(axis=1, keepdims=True)
    lags = min(t - 1, int(4 * (t / 100) ** (2 / 9)))
    lrv = (c * c).sum(axis=1) / t
    for k in range(1, lags + 1):
        lrv = lrv + 2 * (1 - k / (lags + 1)) * (c[:, k:, :] * c[:, :-k, :]).sum(axis=1) / t
    return np.sqrt(np.maximum(lrv, 0.0) / t)


def romano_wolf(x: np.ndarray, rng, draws: int = RW_BOOTSTRAP) -> tuple[np.ndarray, np.ndarray]:
    """x: T x K daily series (H0_k: mean <= 0). One-sided studentized stepdown; each bootstrap
    replicate uses its own HAC se. Returns (t, p_adj)."""
    t_len, k = x.shape
    mean = x.mean(axis=0)
    se = hac_se_batch(x[None, :, :])[0]
    t = np.where(se > 0, mean / np.where(se > 0, se, 1.0), 0.0)
    xb = x[stationary_indices(t_len, draws, rng)]
    se_b = hac_se_batch(xb)
    t_star = np.where(se_b > 0, (xb.mean(axis=1) - mean) / np.where(se_b > 0, se_b, 1.0), 0.0)
    order = np.argsort(-t)
    p_adj, running = np.empty(k), 0.0
    for r, i in enumerate(order):
        p = float((t_star[:, order[r:]].max(axis=1) >= t[i]).mean()) if se[i] > 0 else 1.0
        running = max(running, p)
        p_adj[i] = running
    return t, p_adj


# ------------------------------------------------------------------------------------------------ gate
# Stable codes (Grafana and the receipt read them; never rename, only add).
# block_precheck (Wei 11/29): a challenger alias whose market block cannot be full-fit (N13's
# market_challenger_block_precheck) fails it before anything else; it is not one of the RW family's
# hypotheses and cannot be in S, so one alias that could not be released never blocks the whole S.
# completeness (Card #976): a candidate missing any declared fold test date or scoring <95% of the
# day's candidate-union pool stocks (non-finite scores count as missing) fails before per-model
# gates and never enters the RW family, so it cannot shrink common days or enter S.
GATES = ("block_precheck", "no_oof", "completeness", "leakage", "signal", "tail_guard")


def _iso(value) -> bool:
    from datetime import date
    try:
        return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def fold_leakage(record: dict | None, folds) -> list[dict]:
    """Per fold: passed when the OOF is ready and attests train_label_known_max < test_start (both
    ISO dates: a missing test range reads as the string "None", which must never compare as a date)."""
    out = []
    for fold in folds:
        item = (record or {}).get(fold) or {}
        known, start, status = item.get("train_label_known_max"), item.get("test_start"), item.get("status", "ready")
        if not item:
            reason = "fold_missing"
        elif status != "ready":
            reason = "fold_not_ready"
        elif not _iso(start):
            reason = "test_start_missing"
        elif not known:
            reason = "train_label_known_max_missing"
        elif not _iso(known):
            reason = "train_label_known_max_not_a_date"
        elif not known < start:
            reason = "train_label_known_max_not_before_test_start"
        else:
            reason = None
        out.append(dict(fold_id=fold, test_start=start, train_label_known_max=known, status=status if item else None,
                        source_reason=item.get("reason"), passed=reason is None, reason=reason))
    return out


def _family_of(model: str) -> str:
    """Selection family group: base family from R33_CHALLENGER_BASE, with 20d horizon targets
    (LightGBM_H20 / *_H20*) grouped by architecture + horizon per AQ-B (SPEC Appendix C)."""
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    base = R33_CHALLENGER_BASE.get(model)
    if model == "LightGBM_H20" or (base and str(base[1]).lower().startswith("h20")):
        return f"{base[0]}_H20" if base else model
    return base[0] if base else model


def _identity(model: str) -> dict:
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_VARIANT_CHALLENGER_BASE
    base = R33_CHALLENGER_BASE.get(model)
    # A data variant (LightGBM_NOETF) reads no market block.
    return dict(model_name=model, family=_family_of(model), is_challenger=base is not None,
                market_block=base[1] if base and model not in R33_VARIANT_CHALLENGER_BASE else None)


def _stat(value):
    return None if value is None or not np.isfinite(value) else float(value)


def _completeness_skipped_row(reason: str, expected_dates: int,
                              min_pool_coverage: float = COMPLETENESS_MIN_POOL_COVERAGE) -> dict:
    return dict(
        passed=None,
        reason=reason,
        expected_dates=int(expected_dates),
        observed_dates=0,
        missing_dates_count=0,
        missing_folds=[],
        missing_dates_by_fold={},
        constant_score_days_count=0,
        constant_score_dates_by_fold={},
        min_pool_coverage=None,
        min_pool_coverage_threshold=float(min_pool_coverage),
        low_coverage_days_count=0,
        low_coverage_days=[],
        non_finite_rows=0,
    )


def evaluate_completeness(
    *,
    oof: pl.DataFrame,
    pool_by_date: dict[str, set[str]] | None,
    candidates,
    folds,
    blocked: dict[str, str] | None = None,
    expected_fold_dates: dict[str, Any] | None = None,
    min_pool_coverage: float = COMPLETENESS_MIN_POOL_COVERAGE,
) -> tuple[dict[str, dict], dict[str, list[str]]]:
    """Evaluate Card #976 / #981 candidate completeness gate across all folds before per-model gates.

    Rules:
    1. Every evaluated candidate must have >=1 finite raw_score on every declared test date of every fold.
       A day where a candidate's finite scores across multiple symbols are all identical (only 1
       distinct finite value -> constant-score day, Card #981) counts as unscored / missing and is
       reported distinctly as `constant_score_days` (separate from `missing_dates` with no finite rows).
    2. On every observed pool day (within declared fold dates), distinct finite-scored pool symbols
       must be >= min_pool_coverage (default 95%) of the day's candidate-union pool symbols.
    3. Null / NaN / +/-inf raw_score values are treated as missing (not scored).
    4. If ALL evaluated candidates are missing any declared fold date (or a declared fold has zero
       declared dates), raise CohortDatesIncompleteError naming the exact fold(s) and date(s).
    """
    folds = [str(f) for f in folds]
    blocked_set = set(blocked or ())
    cov_frac = Fraction(str(min_pool_coverage))
    cov_num, cov_den = cov_frac.numerator, cov_frac.denominator

    has_oof = oof is not None and oof.height > 0
    present = set(oof["model_name"].cast(pl.String).unique().to_list()) if has_oof else set()
    eval_models = [m for m in candidates if m not in blocked_set and m in present]

    # Resolve declared dates per fold.
    declared: dict[str, list[str]] = {}
    if expected_fold_dates is not None:
        for fold in folds:
            raw_ds = expected_fold_dates.get(fold) or ()
            declared[fold] = sorted({str(d)[:10] for d in raw_ds if str(d or "").strip()})
    else:
        oof_fold_dates: dict[str, set[str]] = {fold: set() for fold in folds}
        if has_oof:
            # Use ALL rows in oof (including non-finite raw_score rows) so a day where every
            # candidate produced NaN/inf is still recognized as a declared day and caught by Rule 4.
            scope_df = oof.filter(pl.col("model_name").is_in(eval_models)) if eval_models else oof
            for fold_val, day_val in (
                scope_df.select(
                    pl.col("fold_id").cast(pl.String).alias("fold_id"),
                    pl.col("prediction_date").cast(pl.String).str.slice(0, 10).alias("prediction_date"),
                )
                .unique()
                .iter_rows()
            ):
                if fold_val in oof_fold_dates:
                    oof_fold_dates[fold_val].add(day_val)
        for fold in folds:
            declared[fold] = sorted(oof_fold_dates.get(fold) or ())

    expected_total = sum(len(ds) for ds in declared.values())
    declared_sets = {fold: set(ds) for fold, ds in declared.items()}

    non_finite_by_model: dict[str, int] = {m: 0 for m in eval_models}
    observed_dates: dict[str, dict[str, set[str]]] = {m: {f: set() for f in folds} for m in eval_models}
    constant_dates: dict[str, dict[str, set[str]]] = {m: {f: set() for f in folds} for m in eval_models}
    union_counts: dict[tuple[str, str], int] = {}
    model_counts: dict[tuple[str, str, str], int] = {}

    if has_oof and eval_models:
        sub = oof.filter(pl.col("model_name").cast(pl.String).is_in(eval_models)).select(
            pl.col("model_name").cast(pl.String).alias("model_name"),
            pl.col("fold_id").cast(pl.String).alias("fold_id"),
            pl.col("prediction_date").cast(pl.String).str.slice(0, 10).alias("prediction_date"),
            pl.col("symbol").cast(pl.String).alias("symbol"),
            pl.col("raw_score").cast(pl.Float64, strict=False).alias("_raw_score"),
            pl.col("raw_score").cast(pl.Float64, strict=False).is_finite().fill_null(False).alias("_is_finite"),
        )
        for m_name, nf_cnt in (
            sub.filter(~pl.col("_is_finite"))
            .group_by("model_name")
            .len()
            .iter_rows()
        ):
            non_finite_by_model[str(m_name)] = int(nf_cnt)

        fin = sub.filter(pl.col("_is_finite"))
        if fin.height > 0:
            for m_name, fold_val, day_val, score_nu, sym_nu in (
                fin.group_by(["model_name", "fold_id", "prediction_date"])
                .agg(
                    pl.col("_raw_score").n_unique().alias("_score_nunique"),
                    pl.col("symbol").n_unique().alias("_sym_nunique"),
                )
                .iter_rows()
            ):
                if fold_val not in observed_dates.get(m_name, {}):
                    continue
                if int(sym_nu) >= 2 and int(score_nu) <= 1:
                    constant_dates[m_name][fold_val].add(day_val)
                else:
                    observed_dates[m_name][fold_val].add(day_val)

            const_triples = [
                (m, f, d)
                for m in eval_models
                for f in folds
                for d in constant_dates[m][f]
            ]
            if const_triples:
                const_df = pl.DataFrame(
                    const_triples,
                    schema={"model_name": pl.String, "fold_id": pl.String, "prediction_date": pl.String},
                    orient="row",
                )
                fin_valid = fin.join(const_df, on=["model_name", "fold_id", "prediction_date"], how="anti")
            else:
                fin_valid = fin

            declared_pairs = [(f, d) for f in folds for d in declared[f]]
            if declared_pairs and fin_valid.height > 0:
                pairs_df = pl.DataFrame(
                    declared_pairs,
                    schema={"fold_id": pl.String, "prediction_date": pl.String},
                    orient="row",
                )
                fin_scoped = fin_valid.select("model_name", "fold_id", "prediction_date", "symbol").unique().join(
                    pairs_df, on=["fold_id", "prediction_date"], how="semi"
                )
                if pool_by_date is not None:
                    all_declared_days = {d for _, d in declared_pairs}
                    pool_pairs = [
                        (str(day)[:10], str(sym))
                        for day, syms in pool_by_date.items()
                        if str(day)[:10] in all_declared_days
                        for sym in syms
                    ]
                    if pool_pairs:
                        pool_df = pl.DataFrame(
                            pool_pairs,
                            schema={"prediction_date": pl.String, "symbol": pl.String},
                            orient="row",
                        )
                        fin_pool = fin_scoped.join(pool_df, on=["prediction_date", "symbol"], how="semi")
                    else:
                        fin_pool = fin_scoped.head(0)
                else:
                    fin_pool = fin_scoped

                if fin_pool.height > 0:
                    for fold_val, day_val, u_cnt in (
                        fin_pool.group_by(["fold_id", "prediction_date"])
                        .agg(pl.col("symbol").n_unique().alias("union_n"))
                        .iter_rows()
                    ):
                        union_counts[(str(fold_val), str(day_val))] = int(u_cnt)
                    for m_name, fold_val, day_val, m_cnt in (
                        fin_pool.group_by(["model_name", "fold_id", "prediction_date"])
                        .agg(pl.col("symbol").n_unique().alias("scored_n"))
                        .iter_rows()
                    ):
                        model_counts[(str(m_name), str(fold_val), str(day_val))] = int(m_cnt)

    # Rule 4: if all evaluated candidates are missing any declared date (or declared fold is empty), stop.
    if expected_fold_dates is not None or eval_models:
        empty_folds = [f for f in folds if not declared[f]]
        missing_all_by_fold: dict[str, list[str]] = {}
        for fold in folds:
            if not declared[fold]:
                continue
            covered_any = (
                set().union(*(observed_dates[m][fold] for m in eval_models))
                if eval_models
                else set()
            )
            missing_any = sorted(declared_sets[fold] - covered_any)
            if missing_any:
                missing_all_by_fold[fold] = missing_any
        if empty_folds or missing_all_by_fold:
            raise CohortDatesIncompleteError(missing_by_fold=missing_all_by_fold, empty_folds=empty_folds)

    results: dict[str, dict] = {}
    for model in candidates:
        if model in blocked_set:
            results[model] = _completeness_skipped_row(
                "not_evaluated_block_precheck", expected_total, min_pool_coverage
            )
            continue
        if model not in present:
            results[model] = _completeness_skipped_row(
                "not_evaluated_no_oof", expected_total, min_pool_coverage
            )
            continue

        missing_by_fold_m: dict[str, list[str]] = {}
        constant_by_fold_m: dict[str, list[str]] = {}
        missing_folds_m: list[str] = []
        observed_count = 0
        for fold in folds:
            obs_f = observed_dates[model][fold] & declared_sets[fold]
            const_f = sorted(constant_dates[model][fold] & declared_sets[fold])
            const_set_f = set(const_f)
            observed_count += len(obs_f)
            miss_f = sorted(declared_sets[fold] - obs_f - const_set_f)
            if miss_f:
                missing_by_fold_m[fold] = miss_f
            if const_f:
                constant_by_fold_m[fold] = const_f
            if len(obs_f) == 0 and declared[fold]:
                missing_folds_m.append(fold)
        missing_dates_count = sum(len(ds) for ds in missing_by_fold_m.values())
        constant_score_days_count = sum(len(ds) for ds in constant_by_fold_m.values())

        min_cov: float | None = None
        low_cov_days: list[dict] = []
        for fold in folds:
            for day in declared[fold]:
                if day not in observed_dates[model][fold]:
                    continue  # already counted under missing_dates or constant_score_days
                u_cnt = union_counts.get((fold, day), 0)
                if u_cnt <= 0:
                    continue
                scored_n = model_counts.get((model, fold, day), 0)
                cov = scored_n / u_cnt
                if min_cov is None or cov < min_cov:
                    min_cov = cov
                if scored_n * cov_den < cov_num * u_cnt:
                    low_cov_days.append(
                        dict(
                            fold_id=fold,
                            date=day,
                            scored=int(scored_n),
                            union=int(u_cnt),
                            coverage=round(float(cov), 6),
                        )
                    )

        bad: list[str] = []
        if missing_dates_count > 0:
            bad.append("missing_dates")
        if constant_score_days_count > 0:
            bad.append("constant_score_days")
        if low_cov_days:
            bad.append("low_pool_coverage")
        results[model] = dict(
            passed=not bad,
            reason="+".join(bad) or None,
            expected_dates=int(expected_total),
            observed_dates=int(observed_count),
            missing_dates_count=int(missing_dates_count),
            missing_folds=missing_folds_m,
            missing_dates_by_fold=missing_by_fold_m,
            constant_score_days_count=int(constant_score_days_count),
            constant_score_dates_by_fold=constant_by_fold_m,
            min_pool_coverage=_stat(min_cov),
            min_pool_coverage_threshold=float(min_pool_coverage),
            low_coverage_days_count=len(low_cov_days),
            low_coverage_days=low_cov_days,
            non_finite_rows=int(non_finite_by_model.get(model, 0)),
        )

    return results, declared


def per_model_gate(*, oof: pl.DataFrame, pool_by_date: dict[str, set[str]], attestations: dict[str, dict],
                   candidates, folds, rng, block_precheck: dict[str, str] | None = None,
                   expected_fold_dates: dict[str, Any] | None = None,
                   min_pool_coverage: float = COMPLETENESS_MIN_POOL_COVERAGE) -> tuple[list[str], dict]:
    """The absolute per-model gate over `candidates` on the OOF days of `folds` (chronological).

    attestations: {model: {fold_id: {test_start, train_label_known_max[, status, reason]}}}.
    block_precheck: {alias: reason} of the challengers the pre-seal block precheck refused.
    expected_fold_dates: optional {fold_id: [iso_date, ...]} declared test dates per fold (Card #976).
    Every candidate gets the same row shape; a value that was not computed is null with a reason."""
    folds = list(folds)
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    # Only a challenger alias of this run can be refused; the precheck has no say over a family.
    blocked = {str(m): str(r) for m, r in (block_precheck or {}).items()
               if m in set(candidates) and m in R33_CHALLENGER_BASE}
    comp_map, _declared = evaluate_completeness(
        oof=oof,
        pool_by_date=pool_by_date,
        candidates=candidates,
        folds=folds,
        blocked=blocked,
        expected_fold_dates=expected_fold_dates,
        min_pool_coverage=min_pool_coverage,
    )
    comp_failed = {m for m in candidates if comp_map[m]["passed"] is False}
    in_folds = set(folds)
    fold_of_day = dict(oof.select("prediction_date", "fold_id").unique().iter_rows()) if oof.height else {}
    present = set(oof["model_name"].unique().to_list()) if oof.height else set()
    leakage = {m: fold_leakage(attestations.get(m), folds) for m in candidates}
    pool_ic = {m: {d: v for d, v in daily_ic(oof, m, pool_by_date).items() if fold_of_day.get(d) in in_folds}
               for m in candidates if m in present and m not in blocked and m not in comp_failed}
    # A model with fewer than MIN_SIGNAL_DAYS IC days of its own (e.g. constant scores) fails on its
    # own and stays out of the RW family, so it cannot empty the family's common days for everyone.
    # Candidates failing completeness stay out of the RW family just like block_precheck.
    testable = [m for m in candidates if m not in blocked and m not in comp_failed and m in present
                and all(row["passed"] for row in leakage[m]) and len(pool_ic[m]) >= MIN_SIGNAL_DAYS]
    days = sorted(set.intersection(*(set(pool_ic[m]) for m in testable))) if testable else []
    x = np.array([[pool_ic[m][d] for m in testable] for d in days]) if days else np.zeros((0, len(testable)))
    # Fewer common days than a HAC bound needs: RW is not run, so no p or t exists (null + reason).
    rw_run = len(days) >= MIN_SIGNAL_DAYS
    t, p = romano_wolf(x, rng) if rw_run else (None, None)
    # romano_wolf scores a zero-variance column t=0, p=1 (a non-rejection, not a statistic): reported null.
    se = hac_se_batch(x[None, :, :])[0] if rw_run else None
    column = {m: i for i, m in enumerate(testable)}
    tail_folds = folds[-TAIL_FOLDS:]
    rows: dict[str, dict] = {}
    selected = []
    for model in candidates:
        if model in blocked:
            rows[model] = _blocked_row(model, blocked[model], tail_folds, len(testable), comp_map[model])
            continue
        if model in comp_failed:
            rows[model] = _completeness_failed_row(model, comp_map[model], tail_folds, len(testable))
            continue
        failed = []
        if model not in present:
            failed.append("no_oof")
        leak_ok = model in present and all(row["passed"] for row in leakage[model])
        if model in present and not leak_ok:
            failed.append("leakage")
        # signal: on the RW family's common days for a testable model; report-only on the model's own
        # pool days otherwise (no RW p: an untestable model is not one of the family's hypotheses).
        if model in column:
            v = x[:, column[model]]
            rw_stat = rw_run and se[column[model]] > 0
            rw_p, hac_t = (float(p[column[model]]), float(t[column[model]])) if rw_stat else (None, None)
        else:
            v = np.array([pool_ic[model][d] for d in sorted(pool_ic.get(model, {}))])
            rw_p, hac_t = None, None
        lo, hi = _hac_bounds(v) if len(v) >= MIN_SIGNAL_DAYS else (None, None)
        if model not in present:
            sig_passed, sig_reason = None, "not_evaluated_no_oof"
        elif not leak_ok:
            sig_passed, sig_reason = None, "not_in_rw_family_leakage_failed"
        elif model not in column or len(v) < MIN_SIGNAL_DAYS:
            sig_passed, sig_reason = False, "insufficient_signal_days"
        elif rw_p is None:
            sig_passed, sig_reason = False, "rw_hac_se_zero"
        else:
            bad = [code for code, ok in (("rw_p_adj_above_alpha", rw_p <= ALPHA),
                                         ("hac90_lower_not_positive", lo > 0)) if not ok]
            sig_passed, sig_reason = not bad, "+".join(bad) or None
        if sig_passed is False:
            failed.append("signal")
        if model in present:
            universe = daily_ic(oof, model, None)
            tail = [universe[d] for d in sorted(universe) if fold_of_day.get(d) in tail_folds]
            tail_hi = _hac_bounds(tail)[1] if len(tail) >= 3 else None
            if tail_hi is None:
                tail_passed, tail_reason = False, "insufficient_days"
            elif tail_hi < 0:
                tail_passed, tail_reason = False, "hac90_upper_below_zero"
            else:
                tail_passed, tail_reason = True, None
            tail_days = len(tail)
        else:
            tail_hi, tail_passed, tail_reason, tail_days = None, None, "not_evaluated_no_oof", 0
        if tail_passed is False:
            failed.append("tail_guard")
        # passed_all_gates: this candidate's own gates; in_roster (set by select_roster) is S itself.
        row = dict(**_identity(model), passed_all_gates=not failed, in_roster=None,
                   first_failed_gate=failed[0] if failed else None,
                   failed_gates=failed, block_precheck=dict(passed=True, reason=None),
                   completeness=comp_map[model],
                   leakage=dict(passed=leak_ok if model in present else None, folds=leakage[model],
                                reason=None if leak_ok else ("not_evaluated_no_oof" if model not in present
                                                             else "fold_attestation_failed")),
                   signal=dict(passed=sig_passed, reason=sig_reason, mean_ic=_stat(v.mean()) if len(v) else None,
                               rw_p_adj=rw_p, rw_p_adj_threshold=ALPHA, hac90_lower=_stat(lo), hac90_upper=_stat(hi),
                               hac90_lower_threshold=0.0, hac_t=hac_t, signal_days=int(len(v)),
                               own_signal_days=len(pool_ic.get(model, {})), in_rw_family=model in column,
                               rw_family_size=len(testable)),
                   tail_guard=dict(passed=tail_passed, reason=tail_reason, hac90_upper=_stat(tail_hi), threshold=0.0,
                                   days=tail_days, min_days=3, folds=tail_folds))
        rows[model] = row
        if not failed:
            selected.append(model)
    from services.alpha_model_roster import r33_slot_order
    return list(r33_slot_order(selected)), dict(signal_days=len(days), rw_family=testable, models=rows)


def _blocked_row(model: str, reason: str, tail_folds: list, family_size: int,
                 completeness: dict | None = None) -> dict:
    """A candidate the block precheck refused: the same row shape, every later gate null with a reason."""
    skipped = "not_evaluated_block_precheck"
    comp = completeness if completeness is not None else _completeness_skipped_row(skipped, 0)
    return dict(**_identity(model), passed_all_gates=False, in_roster=None, first_failed_gate="block_precheck",
                failed_gates=["block_precheck"], block_precheck=dict(passed=False, reason=reason),
                completeness=comp,
                leakage=dict(passed=None, folds=[], reason=skipped),
                signal=dict(passed=None, reason=skipped, mean_ic=None, rw_p_adj=None, rw_p_adj_threshold=ALPHA,
                            hac90_lower=None, hac90_upper=None, hac90_lower_threshold=0.0, hac_t=None,
                            signal_days=0, own_signal_days=0, in_rw_family=False, rw_family_size=family_size),
                tail_guard=dict(passed=None, reason=skipped, hac90_upper=None, threshold=0.0, days=0, min_days=3,
                                folds=tail_folds))


def _completeness_failed_row(model: str, completeness: dict, tail_folds: list, family_size: int) -> dict:
    """A candidate disqualified by the completeness gate: same row shape, every later gate null with a reason."""
    skipped = "not_evaluated_completeness"
    return dict(**_identity(model), passed_all_gates=False, in_roster=None, first_failed_gate="completeness",
                failed_gates=["completeness"], block_precheck=dict(passed=True, reason=None),
                completeness=completeness,
                leakage=dict(passed=None, folds=[], reason=skipped),
                signal=dict(passed=None, reason=skipped, mean_ic=None, rw_p_adj=None, rw_p_adj_threshold=ALPHA,
                            hac90_lower=None, hac90_upper=None, hac90_lower_threshold=0.0, hac_t=None,
                            signal_days=0, own_signal_days=0, in_rw_family=False, rw_family_size=family_size),
                tail_guard=dict(passed=None, reason=skipped, hac90_upper=None, threshold=0.0, days=0, min_days=3,
                                folds=tail_folds))


COMPOSITE_CHECKS = (("daily_ic", "C0_daily_ic", "mean"), ("isotonic_top", "isotonic_top", "mean_minus_se"),
                    ("crossfit_above_cost", "C1_crossfit_above_cost", "mean_minus_se"),
                    ("net_of_cost", "C2_net_of_cost", "mean_minus_se"))


def _composite(oof, pool_by_date, selected, round_trip_cost) -> dict:
    from services.r33_calibration_job import pool_score_table
    from services.r33_oof_checks import _score_checks
    checks = {}
    if not selected:
        for name, label, statistic in COMPOSITE_CHECKS:
            checks[name] = dict(label=label, statistic=statistic, value=None, mean=None, se=None, n=0, threshold=0.0,
                                passed=None, reason="not_evaluated_empty_roster")
        return dict(models=[], round_trip_cost=round_trip_cost, pool_days=0, checks=checks, passed=None,
                    reason="not_evaluated_empty_roster",
                    diagnostics=dict(top_k=None, picks_per_day=None, days_with_picks=None))
    table = pool_score_table(oof, pool_by_date, models=selected)
    scored = _score_checks(table, set(table["day_rows"]), round_trip_cost)
    for name, label, statistic in COMPOSITE_CHECKS:
        stat = scored[name]
        mean, se = stat["mean"], stat["se"]
        if statistic == "mean":
            value = mean
        else:
            value = None if mean is None or se is None else mean - se
        passed = value is not None and value > 0
        checks[name] = dict(label=label, statistic=statistic, value=_stat(value), mean=_stat(mean), se=_stat(se),
                            n=int(stat["n"]), threshold=0.0, passed=passed,
                            reason=None if passed else ("insufficient_days" if value is None else "not_above_threshold"))
    checks["crossfit_above_cost"]["round_trip_cost"] = round_trip_cost
    checks["net_of_cost"]["round_trip_cost"] = round_trip_cost
    passed = all(c["passed"] for c in checks.values())
    return dict(models=list(selected), round_trip_cost=round_trip_cost, pool_days=len(table["day_rows"]),
                checks=checks, passed=passed, reason=None if passed else "composite_check_failed",
                diagnostics=dict(top_k=scored["top_k"], picks_per_day=scored["crossfit_above_cost"].get("picks_per_day"),
                                 days_with_picks=scored["crossfit_above_cost"].get("days_with_picks")))


# ------------------------------------------------------------------------------------------------ stepwise
def composite_day_series(oof: pl.DataFrame, pool_by_date, models, round_trip_cost: float) -> tuple[dict, dict]:
    """(daily pool IC, daily C2 net of cost) of the equal-weight mean_z composite of `models`, in
    r33_oof_checks._score_checks order: IC = Spearman(score, excess) per pool day; net = mean excess of
    the day's crossfit picks above cost, minus cost (a day without picks has no net value)."""
    from services.alpha_model_roster import r33_slot_order
    from services.r33_calibration_job import crossfit_expected_excess, pool_score_table
    order = list(r33_slot_order(models))
    table = pool_score_table(oof.filter(pl.col("model_name").is_in(order)), pool_by_date, models=order)
    ic = {d: float(spearmanr(table["score"][r], table["excess"][r])[0]) for d, r in table["day_rows"].items()}
    predicted, _ = crossfit_expected_excess(table)
    net = {}
    for d, r in table["day_rows"].items():
        picks = table["excess"][r][predicted[r] > round_trip_cost]
        if len(picks):
            net[d] = float(picks.mean()) - round_trip_cost
    return ic, net


def paired_difference(a: dict, b: dict) -> dict:
    """a - b on the common days where both are finite: mean and 90% HAC bounds (r33_oof_checks lag rule)."""
    days = sorted(d for d in set(a) & set(b) if np.isfinite(a[d]) and np.isfinite(b[d]))
    diff = np.array([a[d] - b[d] for d in days], dtype=float)
    lo, hi = _hac_bounds(diff) if len(diff) >= MIN_SIGNAL_DAYS else (None, None)
    return dict(days=len(days), mean=_stat(diff.mean()) if len(diff) else None, hac90_lower=_stat(lo), hac90_upper=_stat(hi))


def _qualifies(d_ic: dict, d_net: dict) -> bool:
    return (d_ic["hac90_lower"] is not None and d_ic["hac90_lower"] > 0
            and d_net["hac90_upper"] is not None and d_net["hac90_upper"] >= 0)


def stepwise_select(*, oof: pl.DataFrame, pool_by_date, passers, round_trip_cost: float,
                    max_rounds: int = STEPWISE_MAX_ROUNDS, start=None,
                    deadline_monotonic: float | None = None, monotonic_fn=None) -> dict:
    """Bidirectional stepwise from S = start (default: passers) over the passers (rule() "stepwise");
    every evaluated move and every accepted step is recorded. When `start` is omitted (None), starts
    at `passers` with identical behavior to the original signature. Optional `deadline_monotonic`
    aborts with TimeoutError once exceeded (used by F3 incumbent health time budget)."""
    from services.alpha_model_roster import r33_slot_order
    passers = list(r33_slot_order(passers))
    start_models = list(passers) if start is None else list(r33_slot_order(start))
    if not start_models:
        return dict(start=[], candidates=list(passers), final=[], steps=[], rounds=[],
                    stop_reason="not_evaluated_empty_start", evaluated_sets=0)
    clock = time.monotonic if monotonic_fn is None else monotonic_fn

    def _check_deadline() -> None:
        if deadline_monotonic is not None and float(clock()) > deadline_monotonic:
            raise TimeoutError("stepwise_deadline_exceeded")

    cache: dict[tuple, tuple[dict, dict]] = {}

    def series(models) -> tuple[dict, dict]:
        key = tuple(r33_slot_order(models))
        if key not in cache:
            _check_deadline()
            cache[key] = composite_day_series(oof, pool_by_date, key, round_trip_cost)
        return cache[key]

    def evaluate(action: str, model: str, current: list[str]) -> dict:
        _check_deadline()
        trial = [m for m in current if m != model] if action == "remove" else [*current, model]
        new, old = series(trial), series(current)
        d_ic, d_net = paired_difference(new[0], old[0]), paired_difference(new[1], old[1])
        return dict(action=action, model=model, d_ic=d_ic, d_net=d_net, qualifies=_qualifies(d_ic, d_net),
                    result=list(r33_slot_order(trial)))

    current = list(start_models)
    seen = {tuple(current)}
    rounds, steps, stop_reason = [], [], "round_cap"
    for round_index in range(1, max_rounds + 1):
        _check_deadline()
        changed = False
        record = dict(round=round_index, start=list(current), removals=[], additions=[], accepted=[])
        for action in ("remove", "add"):
            # Additions are tried from the set this round's removal left (a just-removed model included:
            # adding it back returns to a visited set, which the cycle guard refuses).
            pool_models = ((list(current) if len(current) > 1 else []) if action == "remove"
                           else [m for m in passers if m not in current])
            moves = [evaluate(action, m, current) for m in pool_models]
            record["removals" if action == "remove" else "additions"] = moves
            qualifying = [m for m in moves if m["qualifies"]]
            if not qualifying:
                continue
            best = max(qualifying, key=lambda m: (m["d_ic"]["mean"], m["model"], m["d_net"]["mean"]
                                                  if m["d_net"]["mean"] is not None else -math.inf))
            result = tuple(best["result"])
            if result in seen:
                best_record = dict(action=action, model=best["model"], taken=False, reason="cycle_guard_set_visited")
            else:
                seen.add(result)
                current = list(result)
                changed = True
                best_record = dict(action=action, model=best["model"], taken=True, reason=None)
                steps.append(dict(round=round_index, action=action, model=best["model"], d_ic=best["d_ic"],
                                  d_net=best["d_net"], qualifying=[m["model"] for m in qualifying], result=list(current)))
            record["accepted"].append(best_record)
        record["end"] = list(current)
        rounds.append(record)
        if not changed:
            stop_reason = "no_qualifying_move"
            break
    return dict(start=list(start_models), candidates=list(passers), final=list(r33_slot_order(current)), steps=steps,
                rounds=rounds, stop_reason=stop_reason, evaluated_sets=len(cache))


def _folds(oof: pl.DataFrame, attestations: dict[str, dict],
           expected_fold_dates: dict[str, Any] | None = None) -> list[str]:
    """The cohort's folds in test_start order (union of declared folds and OOF folds)."""
    starts: dict[str, str] = {}
    for record in (attestations or {}).values():
        for fold, item in (record or {}).items():
            if (item or {}).get("test_start"):
                starts.setdefault(str(fold), str(item["test_start"]))
    fold_ids = set(oof["fold_id"].cast(pl.String).unique().to_list()) if (oof is not None and oof.height) else set()
    if expected_fold_dates is not None:
        for fold, ds in expected_fold_dates.items():
            f_str = str(fold)
            fold_ids.add(f_str)
            clean = sorted({str(d)[:10] for d in (ds or ()) if str(d or "").strip()})
            if clean:
                starts.setdefault(f_str, clean[0])
    return sorted(fold_ids, key=lambda f: (starts.get(f, "9999"), f))


RELEASE_EVIDENCE_SCHEMA = "model-cpcv-evidence-v1"
RELEASE_EVIDENCE_METHOD = "outer_purged_walk_forward_rank_ic"


def release_evidence_gap(item, min_folds: int) -> str | None:
    """The one release-evidence rule for one model's outer-OOF evidence item: None when usable, else
    release_evidence_missing | release_evidence_invalid. The lifecycle pre-seal check and the full-fit
    dispatch plan both call it, with min_folds = routers.walk_forward.OOF_PROMOTION_MIN_FOLDS.
    The decision (PASS/FAIL) is not read: the roster selection is the performance gate."""
    if not isinstance(item, dict):
        return "release_evidence_missing"
    folds = item.get("folds")
    # A count: any real number but bool, finite (NaN compares false, so it is rejected explicitly).
    count = (isinstance(folds, numbers.Real) and not isinstance(folds, bool) and math.isfinite(folds))
    if (item.get("schema_version") != RELEASE_EVIDENCE_SCHEMA or item.get("method") != RELEASE_EVIDENCE_METHOD
            or not count or folds < min_folds):
        return "release_evidence_invalid"
    return None


def release_evidence_gaps(*, manifest: dict, models, min_folds: int) -> dict[str, str]:
    """The models of S whose cohort aggregate has no valid outer-OOF release evidence (families:
    per_model_promotion_evidence; challengers: challenger_promotion_evidence). The full-fit release plan
    needs that evidence for every model in S, so the lifecycle checks S before sealing it: a cohort from a
    Modal build that wrote no challenger evidence stops unsealed and can be rebuilt, instead of sealing an
    S it cannot full-fit. Only S is checked, as the plan does."""
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    aggregate = manifest.get("aggregate") if isinstance(manifest.get("aggregate"), dict) else {}
    pools = {key: aggregate.get(key) if isinstance(aggregate.get(key), dict) else {}
             for key in ("per_model_promotion_evidence", "challenger_promotion_evidence")}
    gaps = {}
    for model in models:
        pool = pools["challenger_promotion_evidence" if model in R33_CHALLENGER_BASE else "per_model_promotion_evidence"]
        gap = release_evidence_gap(pool.get(model), min_folds)
        if gap is not None:
            gaps[model] = gap
    return gaps


RECEIPT_PATH = "r33/monthly_candidates/{cohort_id}/roster_selection.json"
STAMP_SCHEMA = "r33-roster-selection-stamp-v1"
STAMP_KEY = "r33_roster_selection"


def selection_stamp(*, cohort_id: str, manifest_checksum: str, receipt_checksum: str) -> dict:
    """What a full-fit registry row records about the sealed receipt that put it in S (Wei 11/29:
    the selection exam is the only performance gate). The registry re-reads the receipt itself;
    the stamp only binds which bytes it must find."""
    return {"schema_version": STAMP_SCHEMA, "cohort_id": cohort_id, "manifest_checksum": manifest_checksum,
            "receipt_path": RECEIPT_PATH.format(cohort_id=cohort_id), "receipt_checksum": receipt_checksum}


def selection_admission(*, model_name: str, stamp: dict, resume: dict, contract_models, receipt_bytes) -> str | None:
    """None when model_name is in the S of the receipt sealed for its own cohort; else the reason.

    The receipt is read from the path of the artifact's own cohort (resume.cohort_id), never from a
    path the row supplies, and must hash to the checksum stamped at registration (a receipt rewritten
    after registration fails). It must be this cohort's (cohort_id and manifest checksum of the
    artifact's lifecycle resume), selected, list the model, and be the roster the release trained."""
    cohort_id = str(resume.get("cohort_id") or "")
    manifest_checksum = str(resume.get("source_manifest_checksum") or "")
    if (not isinstance(stamp, dict) or stamp.get("schema_version") != STAMP_SCHEMA
            or len(str(stamp.get("receipt_checksum") or "")) != 64):
        return "roster_selection_stamp_invalid"
    if stamp.get("cohort_id") != cohort_id or stamp.get("manifest_checksum") != manifest_checksum:
        return "roster_selection_stamp_cohort_mismatch"
    if receipt_bytes is None:
        return "roster_selection_receipt_missing"
    if hashlib.sha256(receipt_bytes).hexdigest() != stamp["receipt_checksum"]:
        return "roster_selection_receipt_checksum_mismatch"
    try:
        receipt = json.loads(receipt_bytes)
    except (TypeError, ValueError):
        return "roster_selection_receipt_unreadable"
    if not isinstance(receipt, dict) or receipt.get("schema_version") not in SCHEMAS:
        return "roster_selection_receipt_unreadable"
    if receipt.get("cohort_id") != cohort_id or receipt.get("manifest_checksum") != manifest_checksum:
        return "roster_selection_receipt_cohort_mismatch"
    selected = receipt.get("selected") if isinstance(receipt.get("selected"), list) else []
    if receipt.get("status") != "selected" or not selected:
        return "roster_selection_not_selected"
    excluded = set(receipt_selection_excluded(receipt))
    if model_name in excluded or (excluded & set(selected)):
        return "roster_selection_model_excluded"
    if model_name not in selected:
        return "roster_selection_model_not_selected"
    if sorted(map(str, contract_models or ())) != sorted(selected):
        return "roster_selection_release_roster_mismatch"
    return None


# ------------------------------------------------------------------------------------------------ family_pick / dedup
def _dedup_disabled() -> bool:
    return str(os.environ.get(DEDUP_DISABLED_ENV, "")).strip().lower() in {"1", "true", "yes", "on"}


def _slot_index_map(models) -> dict[str, int]:
    from services.alpha_model_roster import R33_SLOT_ORDER
    index = {name: i for i, name in enumerate(R33_SLOT_ORDER)}
    for offset, name in enumerate(models):
        index.setdefault(name, len(R33_SLOT_ORDER) + offset)
    return index


def _order_by_slot(models, slot_idx: dict[str, int]) -> list[str]:
    return sorted(dict.fromkeys(models), key=lambda m: (slot_idx.get(m, 10**9), m))


def _passer_rank_key(model: str, gate_models: dict[str, dict], slot_idx: dict[str, int]) -> tuple:
    """Descending priority key: signal.mean_ic -> signal.hac90_lower -> incumbent first -> slot order."""
    row = gate_models[model]
    sig = row.get("signal") or {}
    mean_ic, hac_lo = sig.get("mean_ic"), sig.get("hac90_lower")
    ic_val = float(mean_ic) if mean_ic is not None and np.isfinite(mean_ic) else -math.inf
    lo_val = float(hac_lo) if hac_lo is not None and np.isfinite(hac_lo) else -math.inf
    incumbent = 0 if row.get("is_challenger") else 1
    return (ic_val, lo_val, incumbent, -slot_idx.get(model, 10**9), model)


def family_pick_select(*, passers, gate_models: dict[str, dict],
                       all_candidates=None) -> tuple[list[str], dict]:
    """SPEC §3.4 step 2: among gate passers only, keep the single highest-IC config per family.

    Tie-break: signal.hac90_lower desc -> incumbent priority -> R33_SLOT_ORDER asc.
    A family with zero gate passers gets zero slots.
    """
    candidates_all = list(all_candidates) if all_candidates is not None else list(gate_models)
    slot_idx = _slot_index_map(candidates_all)
    ordered_passers = _order_by_slot(passers, slot_idx)
    by_family_passers: dict[str, list[str]] = {}
    for model in ordered_passers:
        fam = str(gate_models[model].get("family") or _family_of(model))
        by_family_passers.setdefault(fam, []).append(model)

    all_families = sorted({str(gate_models[m].get("family") or _family_of(m)) for m in candidates_all})
    kept_raw: list[str] = []
    dropped: list[dict] = []
    by_family: dict[str, dict] = {}
    for fam in all_families:
        members = by_family_passers.get(fam) or []
        if not members:
            by_family[fam] = dict(winner=None, passers=[], dropped=[], reason="no_gate_passer")
            continue
        ranked = sorted(members, key=lambda m: _passer_rank_key(m, gate_models, slot_idx), reverse=True)
        winner = ranked[0]
        losers = ranked[1:]
        kept_raw.append(winner)
        for loser in losers:
            dropped.append(dict(model=loser, family=fam, winner=winner,
                                reason=f"outperformed_in_family:{winner}"))
        by_family[fam] = dict(winner=winner, passers=ranked, dropped=losers, reason=None)

    kept = _order_by_slot(kept_raw, slot_idx)
    report = dict(
        mode="family_pick", applied=True, reason=None,
        metric="signal.mean_ic",
        tie_break=["signal.hac90_lower_desc", "incumbent_first", "r33_slot_order_asc"],
        input_passers=ordered_passers, kept=kept, dropped=dropped, by_family=by_family,
    )
    return kept, report


def pairwise_pool_spearman(oof: pl.DataFrame, pool_by_date: dict[str, set[str]], models,
                           *, folds=None) -> dict[tuple[str, str], dict]:
    """Mean daily cross-sectional Spearman rho of raw_score inside pool_by_date across common pool days."""
    models = list(dict.fromkeys(models))
    if len(models) < 2 or oof is None or not oof.height:
        return {}
    part = oof.filter(pl.col("model_name").is_in(models) & ~pl.col("entry_limit_up")
                      & pl.col("raw_score").is_finite())
    if folds is not None:
        part = part.filter(pl.col("fold_id").is_in(list(folds)))
    if not part.height:
        return {}

    m_idx = {m: i for i, m in enumerate(models)}
    k = len(models)
    rhos: dict[tuple[int, int], list[float]] = {(i, j): [] for i in range(k) for j in range(i + 1, k)}

    for (day,), group in part.sort(["prediction_date", "symbol"]).group_by(["prediction_date"], maintain_order=True):
        day_str = str(day)
        pool_syms = pool_by_date.get(day_str) if pool_by_date is not None else None
        if pool_by_date is not None:
            if not pool_syms:
                continue
            group = group.filter(pl.col("symbol").is_in(list(pool_syms)))
        if group.height < MIN_DAY_ROWS:
            continue
        syms = sorted(group["symbol"].unique().to_list())
        if len(syms) < MIN_DAY_ROWS:
            continue
        s_idx = {s: idx for idx, s in enumerate(syms)}
        mat = np.full((k, len(syms)), np.nan, dtype=float)
        for m_name, sym, score in group.select("model_name", "symbol", "raw_score").iter_rows():
            mat[m_idx[m_name], s_idx[sym]] = float(score)
        for i in range(k):
            fin_i = np.isfinite(mat[i])
            if int(fin_i.sum()) < MIN_DAY_ROWS:
                continue
            for j in range(i + 1, k):
                ok = fin_i & np.isfinite(mat[j])
                if int(ok.sum()) < MIN_DAY_ROWS:
                    continue
                val = float(spearmanr(mat[i, ok], mat[j, ok])[0])
                if np.isfinite(val):
                    rhos[(i, j)].append(val)

    out: dict[tuple[str, str], dict] = {}
    for (i, j), vals in rhos.items():
        mean_val = float(np.mean(vals)) if vals else None
        out[(models[i], models[j])] = dict(mean_rho=_stat(mean_val), days=len(vals))
    return out


def _pair_rho(pairwise: dict[tuple[str, str], dict], a: str, b: str) -> float | None:
    entry = pairwise.get((a, b)) or pairwise.get((b, a))
    return None if entry is None else entry.get("mean_rho")


def _greedy_dedup(ranked_passers: list[str], pairwise: dict[tuple[str, str], dict],
                  threshold: float, slot_idx: dict[str, int]) -> dict:
    kept: list[str] = []
    dropped: list[dict] = []
    per_model: dict[str, dict] = {}
    for model in ranked_passers:
        best_rho: float | None = None
        best_match: str | None = None
        for existing in kept:
            rho = _pair_rho(pairwise, model, existing)
            if rho is not None and (best_rho is None or rho > best_rho):
                best_rho = rho
                best_match = existing
        if best_rho is not None and best_rho > threshold:
            reason = f"rho_above_{threshold:.2f}_vs:{best_match}"
            dropped.append(dict(model=model, matched_model=best_match, max_rho=best_rho, reason=reason))
            per_model[model] = dict(kept=False, reason=reason, max_rho=best_rho, matched_model=best_match)
        else:
            kept.append(model)
            per_model[model] = dict(kept=True, reason=None, max_rho=best_rho, matched_model=best_match)
    return dict(threshold=float(threshold), kept=_order_by_slot(kept, slot_idx),
                kept_priority_order=list(kept), dropped=dropped, per_model=per_model)


def dedup_select(*, oof: pl.DataFrame, pool_by_date: dict[str, set[str]], passers,
                 gate_models: dict[str, dict], folds=None,
                 threshold: float = DEDUP_THRESHOLD,
                 sensitivity: tuple[float, ...] = DEDUP_SENSITIVITY,
                 disabled: bool | None = None) -> tuple[list[str], dict]:
    """SPEC §3.5: post-gate, pre-stepwise cross-family greedy deduplication ordered by signal.mean_ic desc.

    Drops any candidate with mean daily pool raw_score Spearman rho > threshold against an already-kept
    higher-IC model. Reports DEDUP_SENSITIVITY thresholds (0.85, 0.95) without altering the selected set.
    Controlled by env R33_ROSTER_DEDUP_DISABLED=1.
    """
    is_disabled = _dedup_disabled() if disabled is None else bool(disabled)
    slot_idx = _slot_index_map(list(gate_models))
    ordered_passers = _order_by_slot(passers, slot_idx)
    ranked_passers = sorted(ordered_passers, key=lambda m: _passer_rank_key(m, gate_models, slot_idx), reverse=True)
    pairwise = pairwise_pool_spearman(oof, pool_by_date, ordered_passers, folds=folds)

    primary = _greedy_dedup(ranked_passers, pairwise, threshold, slot_idx)
    sens_reports = {}
    for tau in sensitivity:
        res = _greedy_dedup(ranked_passers, pairwise, float(tau), slot_idx)
        sens_reports[f"{float(tau):.2f}"] = dict(
            threshold=float(tau), kept=res["kept"], dropped=res["dropped"],
        )

    pairwise_json = {f"{a}|{b}": info for (a, b), info in sorted(pairwise.items())}
    if is_disabled:
        kept = list(ordered_passers)
        per_model = {
            m: dict(kept=True, reason=None, max_rho=primary["per_model"][m]["max_rho"],
                    matched_model=primary["per_model"][m]["matched_model"])
            for m in ordered_passers
        }
        report = dict(
            mode="dedup", applied=False, disabled=True, disabled_env=DEDUP_DISABLED_ENV,
            reason="dedup_disabled_by_env", threshold=float(threshold),
            sensitivity_thresholds=[float(t) for t in sensitivity],
            input_passers=ordered_passers, ranked_passers=ranked_passers,
            kept=kept, dropped=[], would_drop_if_enabled=primary["dropped"],
            per_model=per_model, sensitivity=sens_reports, pairwise_spearman=pairwise_json,
        )
        return kept, report

    report = dict(
        mode="dedup", applied=True, disabled=False, disabled_env=DEDUP_DISABLED_ENV,
        reason=None, threshold=float(threshold),
        sensitivity_thresholds=[float(t) for t in sensitivity],
        input_passers=ordered_passers, ranked_passers=ranked_passers,
        kept=primary["kept"], dropped=primary["dropped"],
        per_model=primary["per_model"], sensitivity=sens_reports, pairwise_spearman=pairwise_json,
    )
    return primary["kept"], report


# ------------------------------------------------------------------------------------------------ selection_excluded
def normalize_r33_env_snapshot(environ=None) -> dict[str, str]:
    """Normalized snapshot of the 4 R33 service/Job parity env vars (unset -> '', stripped)."""
    env = os.environ if environ is None else environ
    return {key: str(env.get(key, "") or "").strip() for key in R33_SERVICE_JOB_PARITY_ENVS}


def serialize_expected_r33_env(environ=None) -> str:
    """Canonical JSON payload for OOF_MATERIALIZE_EXPECTED_R33_ENV (Card #968 F1)."""
    return json.dumps(normalize_r33_env_snapshot(environ), sort_keys=True, separators=(",", ":"))


def verify_expected_r33_env(expected_raw: str | None = None, *, environ=None) -> dict[str, Any]:
    """Fail-closed 4-env parity check between controller service and active8-oof-materialize Job.

    - Absent/empty OOF_MATERIALIZE_EXPECTED_R33_ENV (manual direct Job run) -> skipped without error.
    - Malformed JSON or invalid keys/types -> raises ValueError('r33_env_mismatch:...').
    - Any mismatch on the 4 parity envs -> raises ValueError('r33_env_mismatch:<comma-joined envs>').
    - Never mutates or overwrites the Job's environment.
    """
    env = os.environ if environ is None else environ
    raw = env.get(EXPECTED_R33_ENV_VAR, "") if expected_raw is None else expected_raw
    if raw is None or not str(raw).strip():
        return {"checked": False, "reason": "expected_r33_env_absent"}
    try:
        parsed = json.loads(str(raw))
    except (TypeError, ValueError) as exc:
        raise ValueError("r33_env_mismatch:malformed_expected_json") from exc
    if not isinstance(parsed, dict):
        raise ValueError("r33_env_mismatch:malformed_expected_json")
    if set(parsed.keys()) != set(R33_SERVICE_JOB_PARITY_ENVS):
        raise ValueError("r33_env_mismatch:invalid_expected_keys")
    for key in R33_SERVICE_JOB_PARITY_ENVS:
        if parsed[key] is not None and not isinstance(parsed[key], str):
            raise ValueError(f"r33_env_mismatch:invalid_expected_value:{key}")
    actual = normalize_r33_env_snapshot(env)
    mismatched = [
        key for key in R33_SERVICE_JOB_PARITY_ENVS
        if actual[key] != str(parsed[key] or "").strip()
    ]
    if mismatched:
        raise ValueError("r33_env_mismatch:" + ",".join(mismatched))
    return {"checked": True, "matched": True, "env": actual}


def parse_selection_excluded(raw: str | None = None) -> tuple[str, ...]:
    """Parse R33_SELECTION_EXCLUDED (Card #968 Part A).

    Accepts a comma-separated subset of canonical R33_CANDIDATE_MODELS (the 30 base + challenger
    models). Empty/whitespace returns (). Rejects empty tokens and any name outside the 30.
    """
    from services.alpha_model_roster import R33_CANDIDATE_MODELS, r33_slot_order

    text = os.environ.get(SELECTION_EXCLUDED_ENV, "") if raw is None else str(raw)
    if not text.strip():
        return ()
    parts = [part.strip() for part in text.split(",")]
    if any(not part for part in parts):
        raise ValueError("r33_selection_excluded_invalid:empty_token")
    allowed = frozenset(R33_CANDIDATE_MODELS)
    invalid = sorted({part for part in parts if part not in allowed})
    if invalid:
        raise ValueError("r33_selection_excluded_invalid:unknown_model:" + ",".join(invalid))
    return r33_slot_order(parts)


def planned_r33_training_models(
    *,
    active_families=None,
    challenger_override=None,
    challengers_disabled: bool | None = None,
) -> tuple[str, ...]:
    """Canonical R33 candidate models planned to be trained this month under active env config."""
    from routers.walk_forward import (
        _r33_active_training_model_set,
        _r33_challenger_models,
        _r33_challengers_disabled,
    )
    from services.alpha_model_roster import (
        R33_CHALLENGER_MODELS,
        R33_CHALLENGER_SLOTS,
        R33_RETIRED_CHALLENGER_SLOTS,
        r33_slot_order,
    )

    families = tuple(_r33_active_training_model_set() if active_families is None else active_families)
    disabled_ch = _r33_challengers_disabled() if challengers_disabled is None else bool(challengers_disabled)
    if disabled_ch:
        challengers: list[str] = []
    else:
        override = list(_r33_challenger_models() if challenger_override is None else challenger_override)
        if override:
            challengers = [
                R33_CHALLENGER_SLOTS[slot]
                for slot in override
                if slot in R33_CHALLENGER_SLOTS and slot not in R33_RETIRED_CHALLENGER_SLOTS
            ]
        else:
            challengers = list(R33_CHALLENGER_MODELS)
    return r33_slot_order([*families, *challengers])


def validate_selection_excluded(
    excluded=None,
    *,
    raw: str | None = None,
    serving_models=None,
    trained_models=None,
    candidates=None,
) -> tuple[str, ...]:
    """Enforce all 4 pre-training / pre-selection invariants of R33_SELECTION_EXCLUDED (Card #968):
    1. Every name is in the 30 R33_CANDIDATE_MODELS (via parse_selection_excluded).
    2. Only current serving roster members may be listed.
    3. Every listed model must actually be trained (not simultaneously in a disable/omit list).
    4. Subtracting excluded from the candidate/trained pool must leave >= 1 selectable candidate.
    """
    from services.alpha_model_roster import R33_CANDIDATE_MODELS, r33_slot_order

    if excluded is None:
        parsed = parse_selection_excluded(raw)
    else:
        if isinstance(excluded, str):
            parsed = parse_selection_excluded(excluded)
        else:
            items = [str(m).strip() for m in excluded]
            if any(not m for m in items):
                raise ValueError("r33_selection_excluded_invalid:empty_token")
            allowed = frozenset(R33_CANDIDATE_MODELS)
            invalid = sorted({m for m in items if m not in allowed})
            if invalid:
                raise ValueError("r33_selection_excluded_invalid:unknown_model:" + ",".join(invalid))
            parsed = r33_slot_order(items) if items else ()

    if not parsed:
        return ()

    if serving_models is None:
        raise ValueError("r33_selection_excluded_invalid:serving_roster_missing")
    serving_list = [str(m) for m in serving_models if str(m).strip()]
    if not serving_list:
        raise ValueError("r33_selection_excluded_invalid:serving_roster_missing")
    serving_set = set(serving_list)
    not_in_serving = [m for m in parsed if m not in serving_set]
    if not_in_serving:
        raise ValueError("r33_selection_excluded_invalid:not_in_serving:" + ",".join(not_in_serving))

    excluded_set = set(parsed)
    if trained_models is not None:
        trained_set = {str(m) for m in trained_models}
        untrained = [m for m in parsed if m not in trained_set]
        if untrained:
            raise ValueError("r33_selection_excluded_invalid:not_trained:" + ",".join(untrained))
        if not (trained_set - excluded_set):
            raise ValueError("r33_selection_excluded_invalid:no_remaining_candidates")

    if candidates is not None:
        remaining = [m for m in candidates if str(m) not in excluded_set]
        if not remaining:
            raise ValueError("r33_selection_excluded_invalid:no_remaining_candidates")

    return parsed


def receipt_selection_excluded(receipt: dict | None) -> tuple[str, ...]:
    """Read selection_excluded strictly from a sealed receipt (never from process env)."""
    if not isinstance(receipt, dict):
        return ()
    raw = receipt.get("selection_excluded")
    if not isinstance(raw, (list, tuple)):
        return ()
    return tuple(str(m) for m in raw if isinstance(m, str) and m)


def select_roster(*, oof: pl.DataFrame, pool_by_date: dict[str, set[str]], attestations: dict[str, dict],
                  candidates, round_trip_cost: float, seed, serving: dict | None = None,
                  nested_report: dict | None = None, block_precheck: dict[str, str] | None = None,
                  selection_mode: str | None = None, dedup_disabled: bool | None = None,
                  selection_excluded=None, expected_fold_dates: dict[str, Any] | None = None,
                  min_pool_coverage: float = COMPLETENESS_MIN_POOL_COVERAGE) -> dict:
    """The roster selection receipt. `oof` is the long OOF of every candidate (prediction_date, symbol,
    model_name, raw_score, target_return, label_known_date, fold_id, entry_limit_up); fold order is the
    families' test_start order from `attestations`. `serving` is the published roster at selection time
    (what stays served when the selection fails closed); `nested_report` is report-only;
    `block_precheck` is {alias: reason} of the challengers the pre-seal block precheck refused;
    `selection_excluded` lists comparator-only incumbent members excluded from selection (Card #968);
    `expected_fold_dates` optionally supplies declared test dates per fold for completeness (Card #976).
    `selection_mode` is test-only; prod callers MUST omit it so hardcoded `SELECTION_MODE` is used."""
    from services.alpha_model_roster import r33_slot_order

    mode = SELECTION_MODE if selection_mode is None else str(selection_mode)
    if mode not in SELECTION_MODES:
        raise ValueError(f"r33_selection_mode_invalid:{mode}")

    excluded = list(r33_slot_order(selection_excluded)) if selection_excluded else []
    excluded_set = set(excluded)
    candidates = [m for m in r33_slot_order(candidates) if m not in excluded_set]
    if not candidates:
        raise ValueError("r33_selection_excluded_invalid:no_remaining_candidates")
    folds = _folds(oof, attestations, expected_fold_dates=expected_fold_dates)
    rng = np.random.default_rng(seed)
    passed, gate = per_model_gate(oof=oof, pool_by_date=pool_by_date, attestations=attestations,
                                  candidates=candidates, folds=folds, rng=rng, block_precheck=block_precheck,
                                  expected_fold_dates=expected_fold_dates,
                                  min_pool_coverage=min_pool_coverage)

    if mode == "family_pick":
        if passed:
            post_passers, family_pick = family_pick_select(passers=passed, gate_models=gate["models"],
                                                           all_candidates=candidates)
        else:
            post_passers = []
            family_pick = dict(mode="family_pick", applied=False, reason="not_evaluated_no_candidate_passed",
                               metric="signal.mean_ic",
                               tie_break=["signal.hac90_lower_desc", "incumbent_first", "r33_slot_order_asc"],
                               input_passers=[], kept=[], dropped=[], by_family={})
        dedup = dict(mode="dedup", applied=False, disabled=False, disabled_env=DEDUP_DISABLED_ENV,
                     reason="not_evaluated_selection_mode_family_pick", threshold=DEDUP_THRESHOLD,
                     sensitivity_thresholds=list(DEDUP_SENSITIVITY), input_passers=[], ranked_passers=[],
                     kept=[], dropped=[], per_model={}, sensitivity={}, pairwise_spearman={})
    else:
        family_pick = dict(mode="family_pick", applied=False, reason="not_evaluated_selection_mode_dedup",
                           metric="signal.mean_ic",
                           tie_break=["signal.hac90_lower_desc", "incumbent_first", "r33_slot_order_asc"],
                           input_passers=[], kept=[], dropped=[], by_family={})
        if passed:
            post_passers, dedup = dedup_select(oof=oof, pool_by_date=pool_by_date, passers=passed,
                                               gate_models=gate["models"], folds=folds, disabled=dedup_disabled)
        else:
            post_passers = []
            dedup = dict(mode="dedup", applied=False,
                         disabled=_dedup_disabled() if dedup_disabled is None else bool(dedup_disabled),
                         disabled_env=DEDUP_DISABLED_ENV, reason="not_evaluated_no_candidate_passed",
                         threshold=DEDUP_THRESHOLD, sensitivity_thresholds=list(DEDUP_SENSITIVITY),
                         input_passers=[], ranked_passers=[], kept=[], dropped=[], per_model={},
                         sensitivity={}, pairwise_spearman={})

    stepwise = (stepwise_select(oof=oof, pool_by_date=pool_by_date, passers=post_passers,
                                round_trip_cost=round_trip_cost)
                if post_passers else dict(start=[], candidates=[], final=[], steps=[], rounds=[],
                                          stop_reason="not_evaluated_no_candidate_passed", evaluated_sets=0))
    final = list(stepwise["final"])
    composite = _composite(oof, pool_by_date, final, round_trip_cost)
    reasons = (["no_candidate_passed"] if not passed
               else [f"composite_{name}_failed" for name, c in composite["checks"].items() if not c["passed"]])
    status = "selected" if not reasons else "fail_closed"

    fp_dropped_reason = {item["model"]: item["reason"] for item in (family_pick.get("dropped") or [])}
    fp_kept_set = set(family_pick.get("kept") or [])
    dedup_per_model = dedup.get("per_model") or {}

    for model, row in gate["models"].items():
        if mode == "family_pick":
            if model not in passed:
                row["family_pick"] = None
                row["family_pick_reason"] = "not_evaluated_gate_failed"
            elif model in fp_kept_set:
                row["family_pick"] = True
                row["family_pick_reason"] = None
            else:
                row["family_pick"] = False
                row["family_pick_reason"] = fp_dropped_reason.get(model, "outperformed_in_family")
            row["dedup_kept"] = None
            row["dedup_reason"] = "not_evaluated_selection_mode_family_pick"
            row["dedup_max_rho"] = None
            row["dedup_matched_model"] = None
        else:
            row["family_pick"] = None
            row["family_pick_reason"] = "not_evaluated_selection_mode_dedup"
            if model not in passed:
                row["dedup_kept"] = None
                row["dedup_reason"] = "not_evaluated_gate_failed"
                row["dedup_max_rho"] = None
                row["dedup_matched_model"] = None
            else:
                dm = dedup_per_model.get(model) or {}
                row["dedup_kept"] = dm.get("kept")
                row["dedup_reason"] = dm.get("reason")
                row["dedup_max_rho"] = dm.get("max_rho")
                row["dedup_matched_model"] = dm.get("matched_model")
        row["in_roster"] = status == "selected" and model in final
        row["stepwise_removed"] = model in post_passers and model not in final

    return _clean(dict(schema_version=SCHEMA, rule=rule(mode), selection_mode=mode,
                seed=seed if isinstance(seed, int) else list(seed),
                candidates=candidates, folds=folds, gate=gate, passed_per_model=passed,
                family_pick=family_pick, dedup=dedup, stepwise=stepwise,
                block_precheck=dict(sorted((m, r["block_precheck"]["reason"]) for m, r in gate["models"].items()
                                           if r["first_failed_gate"] == "block_precheck")),
                completeness=dict(sorted((m, r["completeness"]["reason"]) for m, r in gate["models"].items()
                                         if r["first_failed_gate"] == "completeness")),
                selection_excluded=excluded,
                selection_excluded_reason=SELECTION_EXCLUDED_REASON if excluded else None,
                selected=final if status == "selected" else [], composite=composite, status=status,
                reasons=reasons, serving_at_selection=serving,
                serving_kept=serving if status == "fail_closed" else None,
                nested_report=dict(nested_report, report_only=True) if nested_report else None))


def _clean(value):
    """JSON-safe: numpy scalars to Python, non-finite floats to None (the receipt is canonical JSON)."""
    if isinstance(value, dict):
        return {str(k): _clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean(v) for v in value]
    if hasattr(value, "item") and not isinstance(value, (str, bytes)):
        value = value.item()
    if isinstance(value, float) and not np.isfinite(value):
        return None
    return value


def _dedup_evidence(dedup: dict | None) -> dict | None:
    if not isinstance(dedup, dict):
        return None
    return dict(mode=dedup.get("mode"), applied=dedup.get("applied"), disabled=dedup.get("disabled"),
                reason=dedup.get("reason"), threshold=dedup.get("threshold"),
                kept=dedup.get("kept"), dropped=dedup.get("dropped"),
                sensitivity=dedup.get("sensitivity"))


def evidence(receipt: dict) -> dict:
    """The per-candidate, per-gate evidence served by /v1/models/roster (Grafana). Every candidate has the
    same fields in slot order; a value that was not computed is null with a reason code."""
    gate = receipt["gate"]
    return _clean(dict(
        schema_version=EVIDENCE_SCHEMA, selection_schema_version=receipt["schema_version"],
        selection_mode=receipt.get("selection_mode"),
        cohort_id=receipt.get("cohort_id"), manifest_checksum=receipt.get("manifest_checksum"),
        knowledge_cutoff_date=receipt.get("knowledge_cutoff_date"), status=receipt["status"],
        reasons=receipt["reasons"], selected=receipt["selected"], passed_per_model=receipt["passed_per_model"],
        family_pick=receipt.get("family_pick"), dedup=_dedup_evidence(receipt.get("dedup")),
        stepwise=_stepwise_evidence(receipt.get("stepwise")),
        block_precheck=receipt.get("block_precheck") or {}, block_precheck_receipt=receipt.get("block_precheck_receipt"),
        completeness=receipt.get("completeness") or {},
        rule=receipt["rule"], folds=receipt["folds"], signal_days=gate["signal_days"], rw_family=gate["rw_family"],
        candidates=[gate["models"][m] for m in receipt["candidates"]], composite=receipt["composite"],
        serving_at_selection=receipt.get("serving_at_selection"), serving_kept=receipt.get("serving_kept"),
        nested_report=receipt.get("nested_report")))


def _stepwise_evidence(stepwise: dict | None) -> dict | None:
    """The receipt's stepwise without the per-round move lists (the receipt keeps them; D1 gets the path)."""
    if not isinstance(stepwise, dict):
        return None
    return dict(start=stepwise.get("start"), final=stepwise.get("final"), steps=stepwise.get("steps"),
                stop_reason=stepwise.get("stop_reason"), rounds=len(stepwise.get("rounds") or []),
                evaluated_sets=stepwise.get("evaluated_sets"))


def serving_snapshot(query) -> dict | None:
    """The published R33 object at selection time (what stays served if the selection fails closed).
    Read-only; the monthly lifecycle never reads or writes the serving pointer itself."""
    rows = query("SELECT p.artifact_id, a.cohort_id, a.training_run_id, a.state, "
                 "json_extract(a.payload_json, '$.model_order') AS model_order "
                 "FROM active8_ensemble_pointer_v1 p JOIN active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id "
                 "WHERE p.singleton_id = 1", [])
    if not rows:
        return None
    row = rows[0]
    order = row.get("model_order")
    return {"ensemble_artifact_id": row.get("artifact_id"), "cohort_id": row.get("cohort_id"),
            "training_run_id": row.get("training_run_id"), "state": row.get("state"),
            "model_order": json.loads(order) if isinstance(order, str) else order}


# ------------------------------------------------------------------------------------------------ incumbent_health
def _member_gate_reason(row: dict) -> str | None:
    if row.get("passed_all_gates") is True:
        return None
    first = row.get("first_failed_gate")
    if first == "no_oof":
        return "no_oof"
    if first in ("block_precheck", "completeness", "leakage", "signal", "tail_guard"):
        detail = (row.get(first) or {}).get("reason")
        return f"{first}:{detail}" if detail else str(first)
    return str(first or "gate_failed")


def _completeness_failure_summary(model: str, comp: dict) -> dict[str, Any]:
    return dict(
        model_name=str(model),
        reason=comp.get("reason") or "completeness_failed",
        missing_dates_count=int(comp.get("missing_dates_count") or 0),
        constant_score_days_count=int(comp.get("constant_score_days_count") or 0),
        missing_folds=list(comp.get("missing_folds") or []),
        low_coverage_days_count=int(comp.get("low_coverage_days_count") or 0),
        min_pool_coverage=comp.get("min_pool_coverage"),
        non_finite_rows=int(comp.get("non_finite_rows") or 0),
    )


def incumbent_completeness_failures_from_selection(
    selection: dict | None,
    incumbent_models=None,
) -> list[dict[str, Any]]:
    """Extract incumbent members that failed the completeness gate directly from a selection receipt."""
    if not isinstance(selection, dict):
        return []
    if incumbent_models is None:
        serving = selection.get("serving_at_selection")
        incumbent_models = serving.get("model_order") if isinstance(serving, dict) else None
    if not isinstance(incumbent_models, (list, tuple)) or not incumbent_models:
        return []
    gate_models = (selection.get("gate") or {}).get("models") or {}
    out: list[dict[str, Any]] = []
    for model in incumbent_models:
        row = gate_models.get(model)
        if not isinstance(row, dict):
            continue
        comp = row.get("completeness")
        if row.get("first_failed_gate") == "completeness" or (isinstance(comp, dict) and comp.get("passed") is False):
            out.append(_completeness_failure_summary(str(model), comp if isinstance(comp, dict) else {}))
    return out


def unavailable_incumbent_health(
    *,
    reason: str,
    cohort_id: str | None = None,
    manifest_checksum: str | None = None,
    knowledge_cutoff_date: str | None = None,
    selection_receipt_path: str | None = None,
    selection_receipt_checksum: str | None = None,
    selection_status: str | None = None,
    incumbent_models=None,
    new_models=None,
    elapsed_seconds: float | None = None,
    completeness_failures=None,
) -> dict:
    """Canonical report-only unavailable payload: never treated as healthy (incumbent_healthy=None)."""
    payload = dict(
        schema_version=INCUMBENT_HEALTH_SCHEMA,
        report_only=True,
        cohort_id=cohort_id,
        manifest_checksum=manifest_checksum,
        knowledge_cutoff_date=knowledge_cutoff_date,
        selection_receipt_path=selection_receipt_path,
        selection_receipt_checksum=selection_receipt_checksum,
        selection_status=selection_status,
        status="unavailable",
        incumbent_healthy=None,
        reason=str(reason),
        incumbent_models=list(incumbent_models) if isinstance(incumbent_models, (list, tuple)) else [],
        new_models=list(new_models) if isinstance(new_models, (list, tuple)) else [],
        new_roster_source="unavailable",
        incumbent_passers=[],
        selection_excluded=[],
        members=[],
        completeness_failures=list(completeness_failures or ()),
        incumbent_composite=None,
        incumbent_failed_checks=[],
        incumbent_stepwise=None,
        pairwise_comparisons={},
        alert_triggered=False,
        alert_sent=False,
    )
    if elapsed_seconds is not None:
        payload["elapsed_seconds"] = round(max(0.0, float(elapsed_seconds)), 3)
    return _clean(payload)


def build_incumbent_health(
    *,
    oof: pl.DataFrame,
    pool_by_date: dict[str, set[str]],
    selection: dict,
    round_trip_cost: float,
    incumbent_models=None,
    new_blocked: bool | None = None,
    cohort_id: str | None = None,
    manifest_checksum: str | None = None,
    knowledge_cutoff_date: str | None = None,
    selection_receipt_path: str | None = None,
    selection_receipt_checksum: str | None = None,
    max_seconds: float | None = INCUMBENT_HEALTH_MAX_SECONDS,
    monotonic_fn=None,
    expected_fold_dates: dict[str, Any] | None = None,
) -> dict:
    """Monthly healthcheck of the live serving roster on this month's OOF (Card #968 Part B).

    Report-only: never alters roster selection, cutover verdict, or serving pointers.
    Enforces a wall-clock time budget (`max_seconds`, default 300s / 5 min per F3) so worst-case
    stepwise never delays full-fit into Cloud Run Job timeout.
    1. Per-member single-model gate status reused directly from `selection["gate"]["models"]`
       (never recomputed); members in `selection["selection_excluded"]` (read from receipt,
       never env) are flagged with `selection_excluded=True`.
    2. Full incumbent composite check via the exact same `_composite` function as the new roster.
    3. Bidirectional `stepwise_select` starting from incumbent gate passers with the exact same
       addable/removable candidate pool as formal stepwise.
    4. Pairwise comparisons (new vs incumbent, incumbent_stepwise vs incumbent, new vs
       incumbent_stepwise) of paired common-day IC diff and net-of-cost excess diff with HAC90.
    5. One-line status: `new_ok` | `new_blocked_incumbent_ok` | `new_blocked_incumbent_failing`.
    """
    from services.alpha_model_roster import r33_slot_order, validate_r33_roster

    clock = time.monotonic if monotonic_fn is None else monotonic_fn
    started = float(clock())
    budget = None if max_seconds is None else float(max_seconds)
    deadline = None if budget is None else started + budget

    def _check_budget() -> None:
        if deadline is not None:
            now = float(clock())
            if now > deadline:
                raise IncumbentHealthTimeoutError(now - started, budget)

    if not isinstance(selection, dict):
        raise ValueError("incumbent_health_selection_receipt_missing")

    if incumbent_models is None:
        serving = selection.get("serving_at_selection")
        incumbent_models = serving.get("model_order") if isinstance(serving, dict) else None
    if not isinstance(incumbent_models, (list, tuple)) or not incumbent_models:
        raise ValueError("serving_roster_missing")
    incumbent_order = list(validate_r33_roster(r33_slot_order(incumbent_models)))

    if oof is None or not oof.height:
        raise ValueError("incumbent_oof_empty")
    present_in_oof = set(
        oof.filter(pl.col("raw_score").cast(pl.Float64).is_finite())["model_name"].cast(pl.String).unique().to_list()
    )
    missing_oof = [m for m in incumbent_order if m not in present_in_oof]
    if missing_oof:
        raise ValueError("incumbent_member_untrained:" + ",".join(missing_oof))

    excluded_list = list(receipt_selection_excluded(selection))
    excluded_set = set(excluded_list)
    excluded_reason = selection.get("selection_excluded_reason") or SELECTION_EXCLUDED_REASON

    selected_models = list(selection.get("selected") or [])
    stepwise_receipt = selection.get("stepwise") if isinstance(selection.get("stepwise"), dict) else {}
    stepwise_final = list(stepwise_receipt.get("final") or [])
    if selected_models:
        new_models = list(r33_slot_order(selected_models))
        new_roster_source = "selected"
    elif stepwise_final:
        new_models = list(r33_slot_order(stepwise_final))
        new_roster_source = "fail_closed_stepwise_final"
    else:
        new_models = []
        new_roster_source = "empty"
    new_set = set(new_models)

    # 1. Per-member gate status: reuse receipt gate rows without recomputation.
    gate_models = (selection.get("gate") or {}).get("models") or {}
    # For comparator-only excluded incumbents (not in gate_models), also check completeness so a
    # missing-day / low-coverage excluded incumbent still surfaces in callback (Card #976 Rule 6).
    excluded_comp: dict[str, dict] = {}
    excluded_incumbents = [m for m in incumbent_order if m in excluded_set]
    if excluded_incumbents:
        sel_folds = list(selection.get("folds") or _folds(oof, {}, expected_fold_dates=expected_fold_dates))
        ref_candidates = list(dict.fromkeys([*(selection.get("candidates") or ()), *excluded_incumbents]))
        try:
            comp_all, _ = evaluate_completeness(
                oof=oof,
                pool_by_date=pool_by_date,
                candidates=ref_candidates,
                folds=sel_folds,
                blocked={},
                expected_fold_dates=expected_fold_dates,
            )
            excluded_comp = {m: comp_all[m] for m in excluded_incumbents if m in comp_all}
        except CohortDatesIncompleteError:
            excluded_comp = {}

    members: list[dict[str, Any]] = []
    completeness_failures: list[dict[str, Any]] = []
    for model in incumbent_order:
        if model in excluded_set:
            comp_ex = excluded_comp.get(model)
            ex_comp_failed = isinstance(comp_ex, dict) and comp_ex.get("passed") is False
            if ex_comp_failed:
                completeness_failures.append(_completeness_failure_summary(model, comp_ex))
            members.append(dict(
                model_name=model,
                selection_excluded=True,
                selection_excluded_reason=excluded_reason,
                passed_all_gates=None,
                first_failed_gate="completeness" if ex_comp_failed else None,
                failed_gates=["completeness"] if ex_comp_failed else [],
                reason=f"completeness:{comp_ex.get('reason')}" if ex_comp_failed else excluded_reason,
                in_new_roster=False,
                signal_mean_ic=None,
                tail_guard_passed=None,
                completeness_passed=comp_ex.get("passed") if isinstance(comp_ex, dict) else None,
                completeness_reason=comp_ex.get("reason") if isinstance(comp_ex, dict) else None,
            ))
            continue
        row = gate_models.get(model)
        if isinstance(row, dict):
            sig = row.get("signal") if isinstance(row.get("signal"), dict) else {}
            tail = row.get("tail_guard") if isinstance(row.get("tail_guard"), dict) else {}
            comp = row.get("completeness") if isinstance(row.get("completeness"), dict) else {}
            if row.get("first_failed_gate") == "completeness" or comp.get("passed") is False:
                completeness_failures.append(_completeness_failure_summary(model, comp))
            members.append(dict(
                model_name=model,
                selection_excluded=False,
                selection_excluded_reason=None,
                passed_all_gates=row.get("passed_all_gates"),
                first_failed_gate=row.get("first_failed_gate"),
                failed_gates=list(row.get("failed_gates") or []),
                reason=_member_gate_reason(row),
                in_new_roster=model in new_set,
                signal_mean_ic=sig.get("mean_ic"),
                tail_guard_passed=tail.get("passed"),
                completeness_passed=comp.get("passed") if comp else None,
                completeness_reason=comp.get("reason") if comp else None,
            ))
        else:
            members.append(dict(
                model_name=model,
                selection_excluded=False,
                selection_excluded_reason=None,
                passed_all_gates=False,
                first_failed_gate="not_in_selection_candidates",
                failed_gates=["not_in_selection_candidates"],
                reason="not_in_selection_candidates",
                in_new_roster=model in new_set,
                signal_mean_ic=None,
                tail_guard_passed=None,
                completeness_passed=None,
                completeness_reason=None,
            ))

    # 2. Full incumbent composite check via the exact same `_composite`.
    _check_budget()
    incumbent_composite = _composite(oof, pool_by_date, incumbent_order, round_trip_cost)
    incumbent_ok = bool(incumbent_composite.get("passed") is True)
    incumbent_failed_checks = [
        name for name, chk in (incumbent_composite.get("checks") or {}).items()
        if not chk.get("passed")
    ]

    # 3. Stepwise starting from incumbent members that passed this month's per-model gate,
    #    using the exact same addable/removable candidate pool as formal stepwise.
    _check_budget()
    passed_per_model_set = set(selection.get("passed_per_model") or [])
    incumbent_passers = [
        m for m in incumbent_order
        if m not in excluded_set and m in passed_per_model_set
    ]
    if "candidates" in stepwise_receipt and isinstance(stepwise_receipt.get("candidates"), list):
        formal_candidates = list(stepwise_receipt["candidates"])
    else:
        formal_candidates = list(selection.get("passed_per_model") or [])

    if incumbent_passers:
        try:
            incumbent_stepwise = stepwise_select(
                oof=oof,
                pool_by_date=pool_by_date,
                passers=formal_candidates,
                start=incumbent_passers,
                round_trip_cost=round_trip_cost,
                deadline_monotonic=deadline,
                monotonic_fn=clock,
            )
        except TimeoutError as exc:
            raise IncumbentHealthTimeoutError(float(clock()) - started, budget or 0.0) from exc
    else:
        incumbent_stepwise = dict(
            start=[],
            candidates=list(formal_candidates),
            final=[],
            steps=[],
            rounds=[],
            stop_reason="not_evaluated_no_incumbent_passer",
            evaluated_sets=0,
        )
    incumbent_stepwise_models = list(incumbent_stepwise["final"])

    # 4. Pairwise comparisons of the 3 rosters on common days (IC diff + C2 net-of-cost diff, HAC90).
    series_cache: dict[tuple[str, ...], tuple[dict, dict]] = {}

    def _series_for(models: list[str]) -> tuple[dict, dict]:
        key = tuple(r33_slot_order(models))
        if key not in series_cache:
            _check_budget()
            series_cache[key] = composite_day_series(oof, pool_by_date, key, round_trip_cost)
        return series_cache[key]

    rosters_by_label = {
        "new": new_models,
        "incumbent": incumbent_order,
        "incumbent_stepwise": incumbent_stepwise_models,
    }
    pairwise_comparisons: dict[str, dict[str, Any]] = {}
    for pair_key, a_label, b_label in (
        ("new_vs_incumbent", "new", "incumbent"),
        ("incumbent_stepwise_vs_incumbent", "incumbent_stepwise", "incumbent"),
        ("new_vs_incumbent_stepwise", "new", "incumbent_stepwise"),
    ):
        a_models = rosters_by_label[a_label]
        b_models = rosters_by_label[b_label]
        if not a_models or not b_models:
            empty_sides = [lbl for lbl, ms in ((a_label, a_models), (b_label, b_models)) if not ms]
            pairwise_comparisons[pair_key] = dict(
                a_label=a_label,
                b_label=b_label,
                a_models=list(a_models),
                b_models=list(b_models),
                identical_rosters=False,
                evaluated=False,
                reason="roster_empty:" + ",".join(empty_sides),
                d_ic=None,
                d_net=None,
            )
            continue
        a_ic, a_net = _series_for(a_models)
        b_ic, b_net = _series_for(b_models)
        pairwise_comparisons[pair_key] = dict(
            a_label=a_label,
            b_label=b_label,
            a_models=list(a_models),
            b_models=list(b_models),
            identical_rosters=list(a_models) == list(b_models),
            evaluated=True,
            reason=None,
            d_ic=paired_difference(a_ic, b_ic),
            d_net=paired_difference(a_net, b_net),
        )

    # 5. One-line status.
    new_is_blocked = (selection.get("status") != "selected") if new_blocked is None else bool(new_blocked)
    if not new_is_blocked:
        health_status = "new_ok"
    elif incumbent_ok:
        health_status = "new_blocked_incumbent_ok"
    else:
        health_status = "new_blocked_incumbent_failing"

    return _clean(dict(
        schema_version=INCUMBENT_HEALTH_SCHEMA,
        report_only=True,
        cohort_id=cohort_id if cohort_id is not None else selection.get("cohort_id"),
        manifest_checksum=manifest_checksum if manifest_checksum is not None else selection.get("manifest_checksum"),
        knowledge_cutoff_date=(
            knowledge_cutoff_date if knowledge_cutoff_date is not None else selection.get("knowledge_cutoff_date")
        ),
        selection_receipt_path=selection_receipt_path,
        selection_receipt_checksum=selection_receipt_checksum,
        selection_status=selection.get("status"),
        selection_reasons=list(selection.get("reasons") or []),
        status=health_status,
        incumbent_healthy=incumbent_ok,
        reason=None,
        elapsed_seconds=round(max(0.0, float(clock()) - started), 3),
        round_trip_cost=float(round_trip_cost),
        incumbent_models=incumbent_order,
        new_models=new_models,
        new_roster_source=new_roster_source,
        incumbent_passers=incumbent_passers,
        selection_excluded=excluded_list,
        selection_excluded_reason=excluded_reason if excluded_list else None,
        members=members,
        completeness_failures=completeness_failures,
        incumbent_composite=incumbent_composite,
        incumbent_failed_checks=incumbent_failed_checks,
        incumbent_stepwise=incumbent_stepwise,
        pairwise_comparisons=pairwise_comparisons,
        alert_triggered=False,
        alert_sent=False,
    ))


# ------------------------------------------------------------------------------------------------ challengers
# Retired challenger slots (alpha_model_roster.R33_RETIRED_CHALLENGER_SLOTS, Wei 2026-12-06): LightGBM_MKT9/16,
# TabM_MKT0/16 and the former OOF-only LightGBM_MKT18/TabM_MKT18. A cohort trained before (2026-12) still holds
# their fold evidence in its manifest; they are never roster candidates, so it is skipped, never read.
def load_challenger_oof(manifest: dict, *, bucket) -> tuple[list[dict], dict[str, dict]]:
    """Fold OOF rows and per-fold attestations of the cohort's market-conditioner challengers
    (windows[].challenger_metrics, GCS-only). Every ready artifact is checksum-verified and must name
    its own cohort, fold and challenger; a non-ready slot is recorded with its reason, never read."""
    from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_RETIRED_CHALLENGER_SLOTS
    from services.oof_npz_safe import load_oof_npz, resolve_oof_legacy_mode
    from services.r33_monthly_lifecycle import _artifact_train_label_known_max

    use_legacy = resolve_oof_legacy_mode(manifest, context="r33_roster_selection.load_challenger_oof")
    cohort_id = str(manifest["cohort_id"])
    rows: list[dict] = []
    attest: dict[str, dict] = {}
    for window in manifest.get("windows") or []:
        fold = f"w{window['window_id']}"
        source_fold = str(window.get("source_fold_id") or fold)
        source_cohort = str(window.get("source_cohort_id") or cohort_id)
        test_start = str((window.get("test_range") or [None])[0])[:10]
        for slot, metric in sorted((window.get("challenger_metrics") or {}).items()):
            if slot in R33_RETIRED_CHALLENGER_SLOTS:
                continue  # evidence stays in the cohort manifest; never a roster candidate
            name = R33_CHALLENGER_SLOTS.get(slot)
            if name is None:
                raise ValueError(f"r33_challenger_slot_unknown:{slot}")
            metric = metric or {}
            if metric.get("model") not in (None, name):
                raise ValueError(f"r33_challenger_slot_model_mismatch:{fold}:{slot}")
            if metric.get("status") != "ready" or not metric.get("oof_artifact"):
                attest.setdefault(name, {})[fold] = dict(status=str(metric.get("status") or "missing"),
                                                         reason=metric.get("reason"), test_start=test_start)
                continue
            raw = bucket.blob(str(metric["oof_artifact"])).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != str(metric.get("artifact_checksum") or ""):
                raise ValueError(f"r33_challenger_artifact_checksum_mismatch:{fold}:{name}")
            data = load_oof_npz(raw, legacy=use_legacy)
            meta = json.loads(str(data["metadata"].item()))
            if (str(meta.get("cohort_id")) != source_cohort or str(meta.get("fold_id")) != source_fold
                    or meta.get("model_name") not in (None, name)):
                raise ValueError(f"r33_challenger_artifact_identity_mismatch:{fold}:{name}")
            attest.setdefault(name, {})[fold] = dict(status="ready", test_start=test_start,
                                                     train_label_known_max=_artifact_train_label_known_max(meta))
            dates = [str(d)[:10] for d in np.asarray(data["dates"]).reshape(-1)]
            symbols = [str(s) for s in np.asarray(data["symbols"]).reshape(-1)]
            scores = np.asarray(data["raw_scores"], dtype=float).reshape(-1)
            targets = np.asarray(data["targets"], dtype=float).reshape(-1)
            if not len(dates) == len(symbols) == len(scores) == len(targets):
                raise ValueError(f"r33_challenger_artifact_shape_invalid:{fold}:{name}")
            rows.extend(dict(prediction_date=d, symbol=s, model_name=name, raw_score=float(v),
                             target_return=float(y), fold_id=fold)
                        for d, s, v, y in zip(dates, symbols, scores, targets))
    return rows, attest


def challenger_frame(rows, family_oof: pl.DataFrame) -> pl.DataFrame | None:
    """Challenger rows shaped like the family OOF frame: target_return, label_known_date, market_segment
    and entry_limit_up by (date, symbol) from the family rows, so every candidate is scored against one
    label (the composite's pool table takes one target per (date, symbol)). A row the family OOF lacks
    is dropped: its label, calendar and buyability are unknown (the lifecycle records the count)."""
    if rows is None or (not isinstance(rows, pl.DataFrame) and not rows) or (isinstance(rows, pl.DataFrame) and not rows.height):
        return None
    keys = (family_oof.group_by(["prediction_date", "symbol"])
            .agg(pl.col("target_return").first(), pl.col("label_known_date").first(), pl.col("market_segment").first(),
                 pl.col("entry_limit_up").any()))
    schema = {"prediction_date": pl.String, "symbol": pl.String, "model_name": pl.String,
              "raw_score": pl.Float64, "target_return": pl.Float64, "fold_id": pl.String}
    frame = (rows.select([pl.col(k).cast(v) for k, v in schema.items()]) if isinstance(rows, pl.DataFrame)
             else pl.DataFrame(rows, schema=schema))
    frame = frame.drop("target_return").join(keys, on=["prediction_date", "symbol"], how="inner")
    return frame.select(family_oof.columns)


def candidate_oof(manifest: dict, *, bucket, family: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, dict], tuple[int, int]]:
    """The one OOF frame every R33 consumer of the cohort reads (selection, OOF checks, calibration and the
    crossfit serving rebuild): the families' rows, then the challengers' on the family label.
    Returns (frame, challenger attestations, (challenger rows read, dropped))."""
    rows, attestations = load_challenger_oof(manifest, bucket=bucket)
    challengers = challenger_frame(rows, family)
    kept = 0 if challengers is None else challengers.height
    frame = family if challengers is None else pl.concat([family, challengers])
    return frame, attestations, (len(rows), len(rows) - kept)


def family_attestations(manifest: dict, bucket) -> dict[str, dict]:
    """Per family, per fold: test_start and the fold artifact's train_label_known_max (None when the
    artifact attests nothing, so leakage fails that family). Checksum-verified like fold_receipts: a
    missing or mismatched family artifact raises (the whole run fails closed; a manifest names only
    artifacts its windows wrote)."""
    from services.oof_npz_safe import load_oof_npz, resolve_oof_legacy_mode
    from services.r33_monthly_lifecycle import _artifact_train_label_known_max
    use_legacy = resolve_oof_legacy_mode(manifest, context="r33_roster_selection.family_attestations")
    out: dict[str, dict] = {}
    for window in manifest.get("windows") or []:
        fold = f"w{window['window_id']}"
        for name in manifest["model_set"]:
            metric = (window.get("model_metrics") or {}).get(name) or {}
            raw = bucket.blob(str(metric.get("oof_artifact") or "")).download_as_bytes()
            if hashlib.sha256(raw).hexdigest() != str(metric.get("artifact_checksum") or ""):
                raise ValueError(f"r33_fold_artifact_checksum_mismatch:{fold}:{name}")
            meta = json.loads(str(load_oof_npz(raw, legacy=use_legacy)["metadata"].item()))
            out.setdefault(name, {})[fold] = dict(test_start=str((window.get("test_range") or [None])[0])[:10],
                                                  train_label_known_max=_artifact_train_label_known_max(meta))
    return out


def receipt_inputs(*, manifest: dict, oof: pl.DataFrame, attestations: dict, pool_receipt: dict,
                   gate_cost: dict, challenger_rows_read: int = 0, challenger_rows_dropped: int = 0) -> dict[str, Any]:
    from services.r33_isotonic_calibration import checksum
    columns = ("prediction_date", "symbol", "model_name", "raw_score", "target_return", "fold_id", "entry_limit_up")
    # One model at a time: the same bytes as one CSV of the sorted frame without its peak memory.
    sha = hashlib.sha256()
    for index, model in enumerate(sorted(oof["model_name"].unique().to_list())):
        part = oof.filter(pl.col("model_name") == model).select(columns).sort(["prediction_date", "symbol"])
        sha.update(part.write_csv(include_header=index == 0).encode())
    return dict(cohort_id=manifest["cohort_id"], manifest_checksum=manifest["manifest_checksum"],
                oof_rows=oof.height, oof_sha256=sha.hexdigest(), attestations_sha256=checksum(attestations),
                challenger_rows_read=challenger_rows_read, challenger_rows_dropped=challenger_rows_dropped,
                pool=pool_receipt, gate_cost=gate_cost)


# ── Card #954 (P1 learning Batch 6): PG-native SQL constants (additive; D1 unchanged) ──

R33_SERVING_SNAPSHOT_PG_SQL = """
SELECT p.artifact_id, a.cohort_id, a.training_run_id, a.state,
       sv_compat.json_extract(a.payload_json, '$.model_order') AS model_order
  FROM learning.active8_ensemble_pointer_v1 p
  JOIN learning.active8_ensemble_artifacts_v1 a ON a.artifact_id = p.artifact_id
 WHERE p.singleton_id = 1
""".strip()
