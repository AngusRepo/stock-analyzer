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

import hashlib
import io
import json
import math
import numbers
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import spearmanr

SCHEMA = "r33-roster-selection-v2"
# Receipts a registered artifact may carry (selection_admission): v1 = gate only (2026-11/12 cohorts).
SCHEMAS = ("r33-roster-selection-v1", SCHEMA)
# The D1 evidence row (learning 0076 CHECK, worker modelRoster.ts) is unchanged: v2 only adds fields.
EVIDENCE_SCHEMA = "r33-roster-selection-evidence-v1"
RULE = "absolute-per-model-gate-then-bidirectional-stepwise-v2"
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


def rule() -> dict:
    return dict(rule=RULE, signal="pool_daily_spearman_ic", fwer="studentized_romano_wolf_stepdown",
                alpha=ALPHA, hac_level=HAC_LEVEL, rw_bootstrap=RW_BOOTSTRAP, rw_block_length=RW_BLOCK_LENGTH,
                rw_family="testable_candidates_common_days", min_signal_days=MIN_SIGNAL_DAYS,
                tail_guard=dict(folds=TAIL_FOLDS, statistic="universe_daily_ic_hac90_upper", fail_below=0.0,
                                min_days=3),
                gate_rule=GATE_RULE,
                stepwise=dict(start="gate_passers", candidates="gate_passers", order="removals_then_additions",
                              series="composite_equal_weight_mean_z_pool_day_series",
                              qualify=dict(d_ic="paired_daily_pool_ic_hac90_lower", d_ic_above=0.0,
                                           d_net="paired_daily_c2_net_of_cost_hac90_upper", d_net_at_least=0.0,
                                           min_common_days=MIN_SIGNAL_DAYS),
                              choose="max_mean_d_ic_then_model_name_then_mean_d_net", cycle_guard="visited_sets",
                              max_rounds=STEPWISE_MAX_ROUNDS),
                composite="equal_weight_mean_z", composite_checks="r33_oof_checks.inversion", gates=list(GATES))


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
GATES = ("block_precheck", "no_oof", "leakage", "signal", "tail_guard")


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


def _identity(model: str) -> dict:
    from services.alpha_model_roster import R33_CHALLENGER_BASE, R33_VARIANT_CHALLENGER_BASE
    base = R33_CHALLENGER_BASE.get(model)
    # A data variant (LightGBM_NOETF) reads no market block.
    return dict(model_name=model, family=base[0] if base else model, is_challenger=base is not None,
                market_block=base[1] if base and model not in R33_VARIANT_CHALLENGER_BASE else None)


def _stat(value):
    return None if value is None or not np.isfinite(value) else float(value)


def per_model_gate(*, oof: pl.DataFrame, pool_by_date: dict[str, set[str]], attestations: dict[str, dict],
                   candidates, folds, rng, block_precheck: dict[str, str] | None = None) -> tuple[list[str], dict]:
    """The absolute per-model gate over `candidates` on the OOF days of `folds` (chronological).

    attestations: {model: {fold_id: {test_start, train_label_known_max[, status, reason]}}}.
    block_precheck: {alias: reason} of the challengers the pre-seal block precheck refused.
    Every candidate gets the same row shape; a value that was not computed is null with a reason."""
    folds = list(folds)
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    # Only a challenger alias of this run can be refused; the precheck has no say over a family.
    blocked = {str(m): str(r) for m, r in (block_precheck or {}).items()
               if m in set(candidates) and m in R33_CHALLENGER_BASE}
    in_folds = set(folds)
    fold_of_day = dict(oof.select("prediction_date", "fold_id").unique().iter_rows())
    present = set(oof["model_name"].unique().to_list())
    leakage = {m: fold_leakage(attestations.get(m), folds) for m in candidates}
    pool_ic = {m: {d: v for d, v in daily_ic(oof, m, pool_by_date).items() if fold_of_day.get(d) in in_folds}
               for m in candidates if m in present}
    # A model with fewer than MIN_SIGNAL_DAYS IC days of its own (e.g. constant scores) fails on its
    # own and stays out of the RW family, so it cannot empty the family's common days for everyone.
    testable = [m for m in candidates if m not in blocked and m in present and all(row["passed"] for row in leakage[m])
                and len(pool_ic[m]) >= MIN_SIGNAL_DAYS]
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
            rows[model] = _blocked_row(model, blocked[model], tail_folds, len(testable))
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


def _blocked_row(model: str, reason: str, tail_folds: list, family_size: int) -> dict:
    """A candidate the block precheck refused: the same row shape, every later gate null with a reason."""
    skipped = "not_evaluated_block_precheck"
    return dict(**_identity(model), passed_all_gates=False, in_roster=None, first_failed_gate="block_precheck",
                failed_gates=["block_precheck"], block_precheck=dict(passed=False, reason=reason),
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
                    max_rounds: int = STEPWISE_MAX_ROUNDS) -> dict:
    """Bidirectional stepwise from S = passers over the passers (rule() "stepwise"); every evaluated move
    and every accepted step is recorded. `passers` non-empty."""
    from services.alpha_model_roster import r33_slot_order
    passers = list(r33_slot_order(passers))
    cache: dict[tuple, tuple[dict, dict]] = {}

    def series(models) -> tuple[dict, dict]:
        key = tuple(r33_slot_order(models))
        if key not in cache:
            cache[key] = composite_day_series(oof, pool_by_date, key, round_trip_cost)
        return cache[key]

    def evaluate(action: str, model: str, current: list[str]) -> dict:
        trial = [m for m in current if m != model] if action == "remove" else [*current, model]
        new, old = series(trial), series(current)
        d_ic, d_net = paired_difference(new[0], old[0]), paired_difference(new[1], old[1])
        return dict(action=action, model=model, d_ic=d_ic, d_net=d_net, qualifies=_qualifies(d_ic, d_net),
                    result=list(r33_slot_order(trial)))

    current = list(passers)
    seen = {tuple(current)}
    rounds, steps, stop_reason = [], [], "round_cap"
    for round_index in range(1, max_rounds + 1):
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
    return dict(start=list(passers), candidates=list(passers), final=list(r33_slot_order(current)), steps=steps,
                rounds=rounds, stop_reason=stop_reason, evaluated_sets=len(cache))


def _folds(oof: pl.DataFrame, attestations: dict[str, dict]) -> list[str]:
    """The OOF's folds in the families' test_start order."""
    starts = {}
    for record in attestations.values():
        for fold, item in (record or {}).items():
            if (item or {}).get("test_start"):
                starts.setdefault(str(fold), str(item["test_start"]))
    return sorted(set(oof["fold_id"].unique().to_list()), key=lambda f: (starts.get(f, "9999"), f))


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
    if model_name not in selected:
        return "roster_selection_model_not_selected"
    if sorted(map(str, contract_models or ())) != sorted(selected):
        return "roster_selection_release_roster_mismatch"
    return None


def select_roster(*, oof: pl.DataFrame, pool_by_date: dict[str, set[str]], attestations: dict[str, dict],
                  candidates, round_trip_cost: float, seed, serving: dict | None = None,
                  nested_report: dict | None = None, block_precheck: dict[str, str] | None = None) -> dict:
    """The roster selection receipt. `oof` is the long OOF of every candidate (prediction_date, symbol,
    model_name, raw_score, target_return, label_known_date, fold_id, entry_limit_up); fold order is the
    families' test_start order from `attestations`. `serving` is the published roster at selection time
    (what stays served when the selection fails closed); `nested_report` is report-only;
    `block_precheck` is {alias: reason} of the challengers the pre-seal block precheck refused."""
    from services.alpha_model_roster import r33_slot_order

    candidates = list(r33_slot_order(candidates))
    folds = _folds(oof, attestations)
    rng = np.random.default_rng(seed)
    passed, gate = per_model_gate(oof=oof, pool_by_date=pool_by_date, attestations=attestations,
                                  candidates=candidates, folds=folds, rng=rng, block_precheck=block_precheck)
    stepwise = (stepwise_select(oof=oof, pool_by_date=pool_by_date, passers=passed, round_trip_cost=round_trip_cost)
                if passed else dict(start=[], candidates=[], final=[], steps=[], rounds=[],
                                    stop_reason="not_evaluated_no_candidate_passed", evaluated_sets=0))
    final = list(stepwise["final"])
    composite = _composite(oof, pool_by_date, final, round_trip_cost)
    reasons = (["no_candidate_passed"] if not passed
               else [f"composite_{name}_failed" for name, c in composite["checks"].items() if not c["passed"]])
    status = "selected" if not reasons else "fail_closed"
    for model, row in gate["models"].items():
        row["in_roster"] = status == "selected" and model in final
        row["stepwise_removed"] = model in passed and model not in final
    return _clean(dict(schema_version=SCHEMA, rule=rule(), seed=seed if isinstance(seed, int) else list(seed),
                candidates=candidates, folds=folds, gate=gate, passed_per_model=passed, stepwise=stepwise,
                block_precheck=dict(sorted((m, r["block_precheck"]["reason"]) for m, r in gate["models"].items()
                                           if r["first_failed_gate"] == "block_precheck")),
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


def evidence(receipt: dict) -> dict:
    """The per-candidate, per-gate evidence served by /v1/models/roster (Grafana). Every candidate has the
    same fields in slot order; a value that was not computed is null with a reason code."""
    gate = receipt["gate"]
    return _clean(dict(
        schema_version=EVIDENCE_SCHEMA, selection_schema_version=receipt["schema_version"],
        cohort_id=receipt.get("cohort_id"), manifest_checksum=receipt.get("manifest_checksum"),
        knowledge_cutoff_date=receipt.get("knowledge_cutoff_date"), status=receipt["status"],
        reasons=receipt["reasons"], selected=receipt["selected"], passed_per_model=receipt["passed_per_model"],
        stepwise=_stepwise_evidence(receipt.get("stepwise")),
        block_precheck=receipt.get("block_precheck") or {}, block_precheck_receipt=receipt.get("block_precheck_receipt"),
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
