"""Tests for r33_roster_selection v3: family_pick, dedup, tie-breaks, AQ-B grouping, and v2 parity (#713-D5 / Card #719)."""
from __future__ import annotations

import datetime as dt
import hashlib
import json

import numpy as np
import polars as pl
import pytest

from services import alpha_model_roster as roster
from services import r33_roster_selection as sel

FOLDS, DAYS_PER_FOLD, SYMBOLS = 4, 15, 36


def _calendar(n: int) -> list[str]:
    day, out = dt.date(2026, 6, 1), []
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += dt.timedelta(days=1)
    return out


def _gate_row(model: str, *, family: str, is_challenger: bool, mean_ic: float, hac90_lower: float,
              passed: bool = True) -> dict:
    return {
        "model_name": model,
        "family": family,
        "is_challenger": is_challenger,
        "passed_all_gates": passed,
        "signal": {"mean_ic": mean_ic, "hac90_lower": hac90_lower},
    }


def _synthetic_oof(model_scores: dict[str, np.ndarray], target: np.ndarray, dates: list[str],
                   cal: list[str], symbols: list[str]) -> tuple[pl.DataFrame, dict, dict]:
    rows = []
    for name, score in model_scores.items():
        for i, day in enumerate(dates):
            for j, sym in enumerate(symbols):
                rows.append(dict(
                    prediction_date=day,
                    symbol=sym,
                    market_segment="TWSE",
                    model_name=name,
                    raw_score=float(score[i, j]),
                    target_return=float(target[i, j]),
                    label_known_date=cal[i + 5],
                    fold_id=f"w{i // DAYS_PER_FOLD}",
                    entry_limit_up=(j == 0),
                ))
    oof = pl.DataFrame(rows)
    starts = {f"w{f}": dates[f * DAYS_PER_FOLD] for f in range(FOLDS)}
    known = {f"w{f}": cal[max(0, f * DAYS_PER_FOLD - 1)] if f else "2026-05-20" for f in range(FOLDS)}
    att = {
        m: {f: dict(test_start=starts[f], train_label_known_max=known[f] if f != "w0" else "2026-05-20")
            for f in starts}
        for m in model_scores
    }
    pool = {d: set(symbols) for d in dates}
    return oof, att, pool


# ── Constants, schema, rule & seed ──────────────────────────────────────────────────────────────


def test_v3_constants_schema_and_unchanged_gate_seed():
    assert sel.SCHEMA == "r33-roster-selection-v3"
    assert sel.SCHEMAS == ("r33-roster-selection-v1", "r33-roster-selection-v2", "r33-roster-selection-v3")
    assert sel.SELECTION_MODE == "dedup"
    assert sel.DEDUP_THRESHOLD == 0.90
    assert sel.DEDUP_SENSITIVITY == (0.85, 0.95)
    assert sel.GATE_RULE == "absolute-per-model-gate-v1"
    assert sel.RULE == "absolute-per-model-gate-then-dedup-then-bidirectional-stepwise-v3"

    r = sel.rule()
    assert r["selection_mode"] == "dedup"
    assert r["gate_rule"] == "absolute-per-model-gate-v1"
    assert r["dedup"]["threshold"] == 0.90
    assert r["dedup"]["sensitivity"] == [0.85, 0.95]
    assert r["dedup"]["disabled_env"] == "R33_ROSTER_DEDUP_DISABLED"
    assert r["family_pick"]["eligible"] == "passed_all_gates"

    # Seed depends strictly on GATE_RULE (v1), unchanged across v1/v2/v3.
    expected_seed = int(hashlib.sha256(("absolute-per-model-gate-v1:" + "a" * 64).encode()).hexdigest()[:16], 16)
    assert sel.selection_seed("a" * 64) == expected_seed


# ── family_pick unit & tie-break tests (SPEC §3.4 step 2) ───────────────────────────────────────


def test_family_pick_highest_ic_and_exact_tie_breaks_match_hand_calculation():
    gate_models = {
        # Family LightGBM: clear IC winner is LightGBM_MKT0 (0.14 > 0.12 > 0.11).
        "LightGBM": _gate_row("LightGBM", family="LightGBM", is_challenger=False, mean_ic=0.12, hac90_lower=0.05),
        "LightGBM_MKT0": _gate_row("LightGBM_MKT0", family="LightGBM", is_challenger=True, mean_ic=0.14, hac90_lower=0.04),
        "LightGBM_NOETF": _gate_row("LightGBM_NOETF", family="LightGBM", is_challenger=True, mean_ic=0.11, hac90_lower=0.06),
        # Family ExtraTrees: exact mean_ic tie (0.13) -> hac90_lower tie-break (0.07 > 0.06 -> ExtraTrees_MKT9).
        "ExtraTrees": _gate_row("ExtraTrees", family="ExtraTrees", is_challenger=False, mean_ic=0.13, hac90_lower=0.06),
        "ExtraTrees_MKT9": _gate_row("ExtraTrees_MKT9", family="ExtraTrees", is_challenger=True, mean_ic=0.13, hac90_lower=0.07),
        # Family TabM: exact mean_ic (0.10) AND hac90_lower (0.03) tie -> incumbent beats challenger (TabM > TabM_MKT9).
        "TabM": _gate_row("TabM", family="TabM", is_challenger=False, mean_ic=0.10, hac90_lower=0.03),
        "TabM_MKT9": _gate_row("TabM_MKT9", family="TabM", is_challenger=True, mean_ic=0.10, hac90_lower=0.03),
        # Family GNN: zero passers -> gets zero slots.
        "GNN": _gate_row("GNN", family="GNN", is_challenger=False, mean_ic=-0.02, hac90_lower=-0.05, passed=False),
    }
    passers = [m for m, row in gate_models.items() if row["passed_all_gates"]]
    kept, report = sel.family_pick_select(passers=passers, gate_models=gate_models, all_candidates=list(gate_models))

    assert kept == ["TabM", "LightGBM_MKT0", "ExtraTrees_MKT9"]  # R33_SLOT_ORDER
    assert report["by_family"]["LightGBM"]["winner"] == "LightGBM_MKT0"
    assert report["by_family"]["ExtraTrees"]["winner"] == "ExtraTrees_MKT9"
    assert report["by_family"]["TabM"]["winner"] == "TabM"
    assert report["by_family"]["GNN"]["winner"] is None
    assert report["by_family"]["GNN"]["reason"] == "no_gate_passer"


def test_family_pick_slot_order_tie_break_between_two_challengers():
    # Two challengers in ExtraTrees with identical mean_ic and hac90_lower -> earlier in R33_SLOT_ORDER wins.
    gate_models = {
        "ExtraTrees_MKT9": _gate_row("ExtraTrees_MKT9", family="ExtraTrees", is_challenger=True, mean_ic=0.12, hac90_lower=0.04),
        "ExtraTrees_MKT0": _gate_row("ExtraTrees_MKT0", family="ExtraTrees", is_challenger=True, mean_ic=0.12, hac90_lower=0.04),
    }
    kept, report = sel.family_pick_select(passers=["ExtraTrees_MKT9", "ExtraTrees_MKT0"], gate_models=gate_models)
    assert kept == ["ExtraTrees_MKT0"]
    assert report["by_family"]["ExtraTrees"]["winner"] == "ExtraTrees_MKT0"
    assert report["dropped"] == [
        {"model": "ExtraTrees_MKT9", "family": "ExtraTrees", "winner": "ExtraTrees_MKT0",
         "reason": "outperformed_in_family:ExtraTrees_MKT0"}
    ]


def test_aq_b_family_grouping_h20_separate_and_master_resid3_grouped(monkeypatch):
    # Patch R33_CHALLENGER_BASE temporarily to verify future D4 config aliases obey AQ-B:
    # LightGBM_H20 -> own family "LightGBM_H20"; MASTER_RESID3 -> same family "MASTER".
    patched = {
        **roster.R33_CHALLENGER_BASE,
        "LightGBM_H20": ("LightGBM", "h20"),
        "MASTER_RESID3": ("MASTER", "resid3"),
    }
    monkeypatch.setattr(roster, "R33_CHALLENGER_BASE", patched)
    assert sel._family_of("LightGBM") == "LightGBM"
    assert sel._family_of("LightGBM_MKT0") == "LightGBM"
    assert sel._family_of("LightGBM_NOETF") == "LightGBM"
    assert sel._family_of("LightGBM_H20") == "LightGBM_H20"
    assert sel._family_of("MASTER") == "MASTER"
    assert sel._family_of("MASTER_RESID3") == "MASTER"

    gate_models = {
        "LightGBM": _gate_row("LightGBM", family=sel._family_of("LightGBM"), is_challenger=False, mean_ic=0.12, hac90_lower=0.04),
        "LightGBM_H20": _gate_row("LightGBM_H20", family=sel._family_of("LightGBM_H20"), is_challenger=True, mean_ic=0.09, hac90_lower=0.02),
        "MASTER": _gate_row("MASTER", family=sel._family_of("MASTER"), is_challenger=False, mean_ic=0.11, hac90_lower=0.03),
        "MASTER_RESID3": _gate_row("MASTER_RESID3", family=sel._family_of("MASTER_RESID3"), is_challenger=True, mean_ic=0.13, hac90_lower=0.05),
    }
    kept, report = sel.family_pick_select(passers=list(gate_models), gate_models=gate_models)
    # LightGBM and LightGBM_H20 BOTH survive (separate families); MASTER vs MASTER_RESID3 keep only MASTER_RESID3.
    assert set(kept) == {"LightGBM", "LightGBM_H20", "MASTER_RESID3"}
    assert report["by_family"]["MASTER"]["winner"] == "MASTER_RESID3"
    assert report["by_family"]["LightGBM_H20"]["winner"] == "LightGBM_H20"


# ── dedup tests (SPEC §3.5): cross-family greedy, sensitivity 0.85/0.95, env disable, RW intact ──


def test_dedup_cross_family_greedy_sensitivity_and_env_disable(monkeypatch):
    rng = np.random.default_rng(42)
    n = FOLDS * DAYS_PER_FOLD
    cal = _calendar(n + 6)
    dates = cal[:n]
    symbols = [f"{1000 + i}" for i in range(SYMBOLS)]
    target = rng.normal(0.0, 0.03, size=(n, SYMBOLS))

    # Build 4 strong passing models across different families with controlled pairwise Spearman rho:
    # - LightGBM: strongest signal (highest IC)
    # - ExtraTrees: almost identical to LightGBM (rho > 0.95) -> dropped cross-family at 0.90 & 0.95!
    # - TabM: moderately correlated with LightGBM (0.85 < rho < 0.90) -> kept at 0.90, dropped in 0.85 sensitivity!
    # - ALSTM: independent orthogonal signal (rho < 0.60) -> kept at all thresholds.
    base_sig = target + rng.normal(0.0, 0.022, target.shape)
    lgbm = base_sig
    et_clone = base_sig + rng.normal(0.0, 0.004, target.shape)  # rho ~ 0.99 with LightGBM, slightly lower IC
    tabm_mid = base_sig + rng.normal(0.0, 0.017, target.shape)  # rho ~ 0.87 with LightGBM
    alstm_ind = target + rng.normal(0.0, 0.032, target.shape)   # rho ~ 0.48 with LightGBM

    oof, att, pool = _synthetic_oof(
        {"LightGBM": lgbm, "ExtraTrees": et_clone, "TabM": tabm_mid, "ALSTM": alstm_ind},
        target, dates, cal, symbols,
    )
    candidates = ["LightGBM", "ExtraTrees", "TabM", "ALSTM"]

    # Stub stepwise as identity so we inspect pure gate -> dedup output cleanly.
    monkeypatch.setattr(
        sel, "stepwise_select",
        lambda *, oof, pool_by_date, passers, round_trip_cost, max_rounds=30: {
            "start": list(passers), "candidates": list(passers), "final": list(passers),
            "steps": [], "rounds": [], "stop_reason": "no_qualifying_move", "evaluated_sets": 0,
        },
    )

    # Confirm exact pairwise Spearman ranges before asserting greedy outcome.
    pairs = sel.pairwise_pool_spearman(oof, pool, candidates)
    rho_lgbm_et = pairs[("LightGBM", "ExtraTrees")]["mean_rho"]
    rho_lgbm_tabm = pairs[("LightGBM", "TabM")]["mean_rho"]
    rho_lgbm_alstm = pairs[("LightGBM", "ALSTM")]["mean_rho"]
    assert rho_lgbm_et > 0.95
    assert 0.85 < rho_lgbm_tabm < 0.90
    assert rho_lgbm_alstm < 0.70

    receipt = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=sel.selection_seed("b" * 64),
    )

    # RW family MUST remain all 4 testable configs (dedup runs AFTER gate!).
    assert receipt["gate"]["rw_family"] == candidates
    assert receipt["passed_per_model"] == candidates
    # Cross-family dedup keeps highest-IC of the LightGBM/ExtraTrees pair, drops the other, keeps TabM & ALSTM.
    top_pair = max(["LightGBM", "ExtraTrees"], key=lambda m: receipt["gate"]["models"][m]["signal"]["mean_ic"])
    dropped_pair = "ExtraTrees" if top_pair == "LightGBM" else "LightGBM"

    assert receipt["dedup"]["applied"] is True and receipt["dedup"]["disabled"] is False
    assert set(receipt["dedup"]["kept"]) == {top_pair, "TabM", "ALSTM"}
    assert [d["model"] for d in receipt["dedup"]["dropped"]] == [dropped_pair]
    assert receipt["selected"] == receipt["dedup"]["kept"]
    assert receipt["gate"]["models"][dropped_pair]["dedup_kept"] is False
    assert receipt["gate"]["models"][dropped_pair]["dedup_matched_model"] == top_pair
    assert receipt["gate"]["models"][dropped_pair]["dedup_max_rho"] > 0.90
    assert receipt["gate"]["models"][dropped_pair]["stepwise_removed"] is False
    assert receipt["gate"]["models"][dropped_pair]["in_roster"] is False

    # Sensitivity 0.85 drops BOTH dropped_pair AND TabM; 0.95 drops dropped_pair only (report-only).
    sens = receipt["dedup"]["sensitivity"]
    assert set(sens) == {"0.85", "0.95"}
    assert "TabM" not in sens["0.85"]["kept"]
    assert set(sens["0.95"]["kept"]) == {top_pair, "TabM", "ALSTM"}

    # Env R33_ROSTER_DEDUP_DISABLED=1 turns dedup off without changing RW family or sensitivity diagnostics.
    monkeypatch.setenv("R33_ROSTER_DEDUP_DISABLED", "1")
    disabled_receipt = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=sel.selection_seed("b" * 64),
    )
    assert disabled_receipt["dedup"]["disabled"] is True
    assert disabled_receipt["dedup"]["applied"] is False
    assert disabled_receipt["dedup"]["kept"] == candidates
    assert disabled_receipt["dedup"]["dropped"] == []
    assert disabled_receipt["selected"] == candidates
    assert set(disabled_receipt["dedup"]["sensitivity"]) == {"0.85", "0.95"}


def test_family_pick_mode_via_select_roster_keeps_rw_family_equal_to_all_testable_configs():
    rng = np.random.default_rng(77)
    n = FOLDS * DAYS_PER_FOLD
    cal = _calendar(n + 6)
    dates = cal[:n]
    symbols = [f"{1000 + i}" for i in range(SYMBOLS)]
    target = rng.normal(0.0, 0.03, size=(n, SYMBOLS))

    oof, att, pool = _synthetic_oof(
        {
            "LightGBM": target + rng.normal(0.0, 0.04, target.shape),
            "LightGBM_MKT0": target + rng.normal(0.0, 0.02, target.shape),  # stronger in LightGBM family
            "ExtraTrees": target + rng.normal(0.0, 0.03, target.shape),
            "TabM": -target + rng.normal(0.0, 0.03, target.shape),  # fails gate
        },
        target, dates, cal, symbols,
    )
    candidates = ["LightGBM", "ExtraTrees", "TabM", "LightGBM_MKT0"]
    receipt = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=sel.selection_seed("c" * 64),
        selection_mode="family_pick",
    )
    assert receipt["selection_mode"] == "family_pick"
    assert receipt["gate"]["rw_family"] == candidates  # ALL 4 testable configs in RW family
    assert receipt["family_pick"]["applied"] is True
    assert receipt["family_pick"]["kept"] == ["ExtraTrees", "LightGBM_MKT0"]
    assert receipt["gate"]["models"]["LightGBM"]["family_pick"] is False
    assert receipt["gate"]["models"]["LightGBM"]["family_pick_reason"] == "outperformed_in_family:LightGBM_MKT0"
    assert receipt["gate"]["models"]["LightGBM_MKT0"]["family_pick"] is True
    assert receipt["gate"]["models"]["LightGBM_MKT0"]["family_pick_reason"] is None
    assert receipt["gate"]["models"]["TabM"]["family_pick"] is None
    assert receipt["gate"]["models"]["TabM"]["family_pick_reason"] == "not_evaluated_gate_failed"
    assert receipt["stepwise"]["start"] == ["ExtraTrees", "LightGBM_MKT0"]
    json.dumps(receipt, allow_nan=False)


def test_incumbents_only_matches_v2_stepwise_in_both_modes():
    """With incumbents only (one config per family, pairwise rho <= 0.90), v3 matches v2 exactly."""
    rng = np.random.default_rng(19)
    n = FOLDS * DAYS_PER_FOLD
    cal = _calendar(n + 6)
    dates = cal[:n]
    symbols = [f"{1000 + i}" for i in range(SYMBOLS)]
    target = rng.normal(0.0, 0.03, size=(n, SYMBOLS))

    incumbents = ["LightGBM", "ExtraTrees", "TabM", "ALSTM"]
    oof, att, pool = _synthetic_oof(
        {m: target + rng.normal(0.0, 0.03 + 0.005 * idx, target.shape) for idx, m in enumerate(incumbents)},
        target, dates, cal, symbols,
    )
    seed = sel.selection_seed("d" * 64)

    # Pure v2 baseline: per_model_gate -> stepwise_select directly on passed.
    folds = sel._folds(oof, att)
    passed_v2, _ = sel.per_model_gate(
        oof=oof, pool_by_date=pool, attestations=att,
        candidates=incumbents, folds=folds, rng=np.random.default_rng(seed),
    )
    stepwise_v2 = sel.stepwise_select(oof=oof, pool_by_date=pool, passers=passed_v2, round_trip_cost=0.00585)

    for mode in ("dedup", "family_pick"):
        rec = sel.select_roster(
            oof=oof, pool_by_date=pool, attestations=att, candidates=incumbents,
            round_trip_cost=0.00585, seed=seed, selection_mode=mode,
        )
        assert rec["passed_per_model"] == passed_v2
        assert rec["stepwise"]["final"] == stepwise_v2["final"]
        assert rec["selected"] == stepwise_v2["final"]


def test_pairwise_pool_spearman_filters_to_pool_and_excludes_entry_limit_up():
    """Locks SPEC §3.5 rho scope (kills mutations D8 & D13):
    only in-pool, non-entry_limit_up rows enter pairwise Spearman rho and dedup."""
    rng = np.random.default_rng(314)
    days = _calendar(5)
    pool_syms = [f"P{i:02d}" for i in range(12)]
    limit_up_syms = [f"L{i:02d}" for i in range(40)]   # inside pool but entry_limit_up=True
    outside_syms = [f"O{i:02d}" for i in range(40)]    # outside pool_by_date, entry_limit_up=False
    pool_by_date = {d: set(pool_syms) | set(limit_up_syms) for d in days}

    rows = []
    for d in days:
        # In-pool non-limit-up: independent scores (rho ~ 0, well below 0.90).
        a_pool = rng.normal(0.0, 1.0, len(pool_syms))
        b_pool = rng.normal(0.0, 1.0, len(pool_syms))
        # Entry limit-up rows (inside pool): identical huge-range scores -> would drag rho > 0.92 if included!
        lu_shared = np.linspace(-50.0, 50.0, len(limit_up_syms))
        # Out-of-pool non-limit-up rows: identical huge-range scores -> would drag rho > 0.92 if included!
        out_shared = np.linspace(-50.0, 50.0, len(outside_syms))

        for sym, sa, sb in zip(pool_syms, a_pool, b_pool):
            rows.append(dict(prediction_date=d, symbol=sym, model_name="LightGBM", raw_score=float(sa), fold_id="w0", entry_limit_up=False))
            rows.append(dict(prediction_date=d, symbol=sym, model_name="ExtraTrees", raw_score=float(sb), fold_id="w0", entry_limit_up=False))
        for sym, sv in zip(limit_up_syms, lu_shared):
            rows.append(dict(prediction_date=d, symbol=sym, model_name="LightGBM", raw_score=float(sv), fold_id="w0", entry_limit_up=True))
            rows.append(dict(prediction_date=d, symbol=sym, model_name="ExtraTrees", raw_score=float(sv), fold_id="w0", entry_limit_up=True))
        for sym, sv in zip(outside_syms, out_shared):
            rows.append(dict(prediction_date=d, symbol=sym, model_name="LightGBM", raw_score=float(sv), fold_id="w0", entry_limit_up=False))
            rows.append(dict(prediction_date=d, symbol=sym, model_name="ExtraTrees", raw_score=float(sv), fold_id="w0", entry_limit_up=False))

    oof = pl.DataFrame(rows)
    gate_models = {
        "LightGBM": _gate_row("LightGBM", family="LightGBM", is_challenger=False, mean_ic=0.14, hac90_lower=0.05),
        "ExtraTrees": _gate_row("ExtraTrees", family="ExtraTrees", is_challenger=False, mean_ic=0.12, hac90_lower=0.04),
    }

    # With exact pool filter & ~entry_limit_up: rho is small (< 0.50) and dedup keeps BOTH models.
    pairs = sel.pairwise_pool_spearman(oof, pool_by_date, ["LightGBM", "ExtraTrees"], folds=["w0"])
    rho_clean = pairs[("LightGBM", "ExtraTrees")]["mean_rho"]
    assert rho_clean is not None and abs(rho_clean) < 0.50

    kept, report = sel.dedup_select(
        oof=oof, pool_by_date=pool_by_date, passers=["LightGBM", "ExtraTrees"],
        gate_models=gate_models, folds=["w0"],
    )
    assert kept == ["LightGBM", "ExtraTrees"] and report["dropped"] == []

    # Counterfactual check: without pool_by_date filter (mutation D8), rho jumps > 0.90!
    pairs_no_pool = sel.pairwise_pool_spearman(oof, None, ["LightGBM", "ExtraTrees"], folds=["w0"])
    assert pairs_no_pool[("LightGBM", "ExtraTrees")]["mean_rho"] > 0.90

    # Counterfactual check: if entry_limit_up rows were NOT excluded (mutation D13), rho jumps > 0.90!
    oof_no_lu_flag = oof.with_columns(pl.lit(False).alias("entry_limit_up"))
    pairs_with_lu = sel.pairwise_pool_spearman(oof_no_lu_flag, pool_by_date, ["LightGBM", "ExtraTrees"], folds=["w0"])
    assert pairs_with_lu[("LightGBM", "ExtraTrees")]["mean_rho"] > 0.90


def test_dedup_strict_greater_than_threshold_keeps_exact_090():
    """Locks SPEC §3.5 strict inequality (`rho > 0.90` drops; `rho == 0.90` is kept, kills mutation D1)."""
    slot_idx = sel._slot_index_map(["LightGBM", "ExtraTrees", "TabM"])
    pairwise = {
        ("LightGBM", "ExtraTrees"): {"mean_rho": 0.90, "days": 10},
        ("LightGBM", "TabM"): {"mean_rho": 0.900001, "days": 10},
    }
    res = sel._greedy_dedup(["LightGBM", "ExtraTrees", "TabM"], pairwise, 0.90, slot_idx)
    assert res["kept"] == ["LightGBM", "ExtraTrees"]
    assert [d["model"] for d in res["dropped"]] == ["TabM"]

