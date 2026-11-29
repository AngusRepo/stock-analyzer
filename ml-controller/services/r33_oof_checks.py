"""R33 monthly OOF admission checks, run before any full-fit is dispatched.

1. No leakage: every fold's actual training label_known max precedes its test start.
2. Not inverted: the daily rank IC of the roster score is positive on average,
   and days held out of a purged isotonic fit realize a positive excess above that
   fit's top-block edge (mean minus one standard error > 0). Cost line (C1, Wei 10/30):
   the held-out names whose cross-fitted expected excess clears the round-trip cost
   (the allocator's own buy rule, no count limit) realize mean minus SE > 0. Net-of-cost
   line (C2, Wei 11/1): the same set's realized excess minus that cost has mean minus SE > 0.
   The day's top five by score are reported, never gated.
3. Tail-fold guard (policy v5): a roster model whose last-three-fold daily IC has a 90% HAC
   upper bound below zero fails hard for TabM (when TabM is in the roster) and warns otherwise.
4. PIT vintage (C28-02): the capture's certification receipt re-derives
   point_in_time_vintage_certified=true; a missing or false receipt fails.
Rows whose entry session opened limit-up are not buyable and are excluded from 2.
Dates from new_fold_from on are reported separately and do not gate.
"""
from __future__ import annotations

import math
from statistics import NormalDist

import numpy as np
import polars as pl
from scipy.stats import spearmanr

from services.r33_calibration_job import crossfit_expected_excess, pool_score_table

SCHEMA = "r33-oof-checks-v3"  # v2: cost line (C1) gates inversion; v3: net of cost (C2) gates too
LIMIT_UP_OPEN_GAP = 0.095
TAIL_GUARD_POLICY = "v5"  # v4 also hard-gated PatchTST, which left the roster on 2026-11-07
TAIL_GUARD_HARD = ("TabM",)
TOP_K_DIAGNOSTIC = 5  # report-only field; a top-k cut never gates admission


def entry_limit_up_rows(prices: pl.DataFrame) -> pl.DataFrame:
    """(prediction_date, symbol) whose next traded session opened at least 9.5% above the close."""
    return (prices.sort(["symbol", "date"])
            .with_columns(pl.col("open").shift(-1).over("symbol").alias("entry_open"))
            .filter(pl.col("entry_open") / pl.col("close") - 1 >= LIMIT_UP_OPEN_GAP)
            .select(pl.col("date").alias("prediction_date"), "symbol"))


def _mean_se(values) -> dict:
    values = np.asarray(values, dtype=float)
    se = float(values.std(ddof=1) / math.sqrt(len(values))) if len(values) > 1 else None
    return dict(n=int(len(values)), mean=float(values.mean()) if len(values) else None, se=se)


def _hac_bounds(values, level=0.90):
    a = np.asarray(values, dtype=float)
    n = len(a)
    c = a - a.mean()
    lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
    lrv = c @ c / n + sum(2 * (1 - k / (lags + 1)) * (c[k:] @ c[:-k] / n) for k in range(1, lags + 1))
    half = NormalDist().inv_cdf(level) * math.sqrt(max(lrv, 0.0) / n)
    return a.mean() - half, a.mean() + half


def _score_checks(table: dict, days, round_trip_cost: float) -> dict:
    day_rows = {d: r for d, r in table["day_rows"].items() if d in days}
    ic = [float(spearmanr(table["score"][r], table["excess"][r])[0]) for r in day_rows.values()]
    predicted, top_edge = crossfit_expected_excess(table)
    top = [table["excess"][r][table["score"][r] >= top_edge[d]] for d, r in day_rows.items() if d in top_edge]
    top = [t.mean() for t in top if len(t)]
    picks = [table["excess"][r][predicted[r] > round_trip_cost] for r in day_rows.values()]
    realized = np.array([p.mean() for p in picks if len(p)])
    above_cost = dict(_mean_se(realized), round_trip_cost=round_trip_cost, days_with_picks=int(len(realized)),
                      picks_per_day=float(np.mean([len(p) for p in picks])) if picks else None)
    top_k = [table["excess"][r][np.argsort(-table["score"][r], kind="stable")[:TOP_K_DIAGNOSTIC]].mean()
             for r in day_rows.values()]
    return dict(daily_ic=_mean_se(ic), isotonic_top=_mean_se(top), crossfit_above_cost=above_cost,
                net_of_cost=dict(_mean_se(realized - round_trip_cost), gate=True),
                top_k=dict(_mean_se(top_k), k=TOP_K_DIAGNOSTIC, diagnostic_only=True))


def _lower_bound_positive(stat: dict) -> bool:
    return stat["se"] is not None and stat["mean"] - stat["se"] > 0


def run_checks(*, oof: pl.DataFrame, models, fold_receipts: list[dict], pool_by_date: dict[str, set[str]] | None,
               new_fold_from: str | None, round_trip_cost: float, pit_certification: dict | None = None,
               pit_contract: dict | None = None, pit_binding_reasons=()) -> dict:
    """models is the roster under test and round_trip_cost the trading:config.fees round trip serving
    charges (both caller-owned)."""
    from services.pit_certification import verify_receipt
    receipts = {str(r["fold_id"]): r for r in fold_receipts}
    leaking = sorted(f for f, r in receipts.items() if not str(r["train_label_known_max"]) < str(r["test_start"]))
    unattested = sorted(set(oof["fold_id"].unique().to_list()) - set(receipts))
    leaked_rows = oof.filter(pl.col("fold_id").is_in(leaking + unattested)).height
    leakage = dict(leaking_folds=leaking, unattested_folds=unattested, ancestor_influenced_rows=leaked_rows,
                   passed=leaked_rows == 0 and not leaking and not unattested)

    table = pool_score_table(oof, pool_by_date, models=models)
    models = table["models"]
    days = set(table["day_rows"])
    scored = _score_checks(table, days, round_trip_cost)
    ic = scored["daily_ic"]
    gates = dict(daily_ic=bool(ic["mean"] is not None and ic["mean"] > 0),
                 isotonic_top=_lower_bound_positive(scored["isotonic_top"]),
                 crossfit_above_cost=_lower_bound_positive(scored["crossfit_above_cost"]),
                 net_of_cost=_lower_bound_positive(scored["net_of_cost"]))
    inversion = dict(**scored, gates=gates, passed=all(gates.values()))

    folds = sorted(oof["fold_id"].unique().to_list(), key=lambda f: str(receipts.get(f, {}).get("test_start", f)))
    tail = oof.filter(pl.col("fold_id").is_in(folds[-3:]) & ~pl.col("entry_limit_up"))
    # The hard set is TAIL_GUARD_HARD intersected with the roster under test: a hard model the
    # roster left out has no rows to judge and must not fail the roster as "insufficient".
    hard = tuple(name for name in TAIL_GUARD_HARD if name in models)
    guard = {}
    for model in models:
        part = tail.filter((pl.col("model_name") == model) & pl.col("raw_score").is_finite() & pl.col("target_return").is_finite())
        daily = [float(spearmanr(g["raw_score"], g["target_return"])[0])
                 for _, g in part.sort("prediction_date").group_by("prediction_date", maintain_order=True)
                 if g.height > 2]  # chronological: the HAC bound uses autocorrelation
        if len(daily) < 3:
            guard[model] = dict(days=len(daily), status="insufficient", severity="hard" if model in hard else "warn")
            continue
        lo, hi = _hac_bounds(daily)
        status = "fail" if hi < 0 else ("pass" if lo > 0 else "uncertain")
        guard[model] = dict(days=len(daily), mean=float(np.mean(daily)), bound90=[float(lo), float(hi)], status=status,
                            severity="hard" if model in hard else "warn")
    hard_fail = sorted(m for m in hard if guard[m]["status"] in ("fail", "insufficient"))
    tail_guard = dict(policy=TAIL_GUARD_POLICY, folds=folds[-3:], models=guard, hard_failures=hard_fail, passed=not hard_fail)

    new_folds = None
    if new_fold_from:
        recent = {d for d in days if d >= new_fold_from}
        new_folds = dict(from_date=new_fold_from, days=len(recent), **(_score_checks(table, recent, round_trip_cost) if len(recent) > 1 else {}))
    verified = verify_receipt(pit_certification, pit_contract)
    # Capture/prep bindings need the bucket; the caller reads them (pit_certification.verify_bound_receipt).
    if "receipt_sha256" in verified and pit_binding_reasons:
        verified = dict(verified, certified=False, reasons=[*verified["reasons"], *pit_binding_reasons])
    pit_vintage = dict(verified, passed=verified["certified"])
    checks = dict(leakage=leakage, inversion=inversion, tail_guard=tail_guard, pit_vintage=pit_vintage)
    return dict(schema_version=SCHEMA, status="pass" if all(c["passed"] for c in checks.values()) else "fail",
                checks=checks, scope=dict(pool_days=len(days), horizon_sessions=table["horizon"],
                                          entry_limit_up_rows_excluded=table["entry_limit_up_rows"]),
                new_folds_report=new_folds)
