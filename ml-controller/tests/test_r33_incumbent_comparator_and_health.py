"""Card #968 tests:
Part A — R33_SELECTION_EXCLUDED (retrain screened-out incumbent members as comparator-only)
         + pre-training incumbent training coverage check (r33_readiness + walk_forward + lifecycle).
Part B — Monthly incumbent healthcheck (`incumbent_health.json`), report-only across all 4 statuses
         (`new_ok`, `new_blocked_incumbent_ok`, `new_blocked_incumbent_failing`, `unavailable`),
         `stepwise_select(start=...)`, pairwise HAC90 comparisons, alerting, and non-blocking errors.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import hashlib
import json

import numpy as np
import polars as pl
import pytest
from fastapi import HTTPException

import routers.walk_forward as wf
from services import alpha_model_roster as roster
from services import r33_degradation_check as deg
from services import r33_monthly_lifecycle as life
from services import r33_readiness as readiness
from services import r33_roster_selection as sel
from services.formal_feature_contract import R33_PROFILE

# Live S9 incumbent roster in canonical R33_SLOT_ORDER (9 members: 2 base families + 7 challengers).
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

FOLDS, DAYS_PER_FOLD, SYMBOLS = 4, 15, 36


def _calendar(n: int) -> list[str]:
    day, out = dt.date(2026, 6, 1), []
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += dt.timedelta(days=1)
    return out


def _s9_cohort(
    *,
    seed: int = 968,
    extra_models: dict[str, str] | None = None,
    invert_models: set[str] | None = None,
    leak_models: set[str] | None = None,
    drop_models: set[str] | None = None,
) -> tuple[pl.DataFrame, dict, dict, pl.DataFrame]:
    """Deterministic cohort containing S9 (orthogonal enough to pass dedup 0.90) + optional extras.

    Returns (oof, attestations, pool_by_date, neutralizer_factors).
    """
    rng = np.random.default_rng(seed)
    n = FOLDS * DAYS_PER_FOLD
    cal = _calendar(n + 6)
    dates = cal[:n]
    symbols = [f"{2000 + i}" for i in range(SYMBOLS)]
    target = rng.normal(0.0, 0.03, size=(n, SYMBOLS))

    invert_set = set(invert_models or ())
    leak_set = set(leak_models or ())
    drop_set = set(drop_models or ())
    model_modes: dict[str, str] = {m: ("invert" if m in invert_set else "strong") for m in S9}
    for m, mode in (extra_models or {}).items():
        model_modes[m] = mode

    rows: list[dict] = []
    present_models: list[str] = []
    for idx, (name, mode) in enumerate(model_modes.items()):
        if name in drop_set:
            continue
        present_models.append(name)
        # Independent noise per model so pairwise Spearman rho stays well below 0.90 (dedup keeps all 9).
        if mode == "strong":
            score = target + rng.normal(0.0, 0.030 + 0.0005 * idx, size=target.shape)
        elif mode == "very_strong":
            score = target + rng.normal(0.0, 0.012, size=target.shape)
        elif mode == "invert":
            score = -target + rng.normal(0.0, 0.025, size=target.shape)
        elif mode == "noise":
            score = rng.normal(0.0, 0.03, size=target.shape)
        else:
            raise ValueError(mode)
        for i, day in enumerate(dates):
            for j, sym in enumerate(symbols):
                rows.append(
                    dict(
                        prediction_date=day,
                        symbol=sym,
                        market_segment="TWSE",
                        model_name=name,
                        raw_score=float(score[i, j]),
                        target_return=float(target[i, j]),
                        label_known_date=cal[i + 5],
                        fold_id=f"w{i // DAYS_PER_FOLD}",
                        entry_limit_up=(j == 0),
                    )
                )

    oof = pl.DataFrame(rows)
    starts = {f"w{f}": dates[f * DAYS_PER_FOLD] for f in range(FOLDS)}
    known = {f"w{f}": cal[max(0, f * DAYS_PER_FOLD - 1)] if f else "2026-05-20" for f in range(FOLDS)}
    att = {
        m: {
            f: dict(
                test_start=starts[f],
                train_label_known_max=(starts[f] if (m in leak_set and f == "w2") else (known[f] if f != "w0" else "2026-05-20")),
            )
            for f in starts
        }
        for m in present_models
    }
    pool = {d: set(symbols) for d in dates}

    # Neutralizer factors for r33_degradation_check.build_series tests.
    factor_rows = []
    f_rng = np.random.default_rng(seed + 1)
    for day in dates:
        r5 = f_rng.normal(0.0, 0.02, size=SYMBOLS)
        r20 = f_rng.normal(0.0, 0.04, size=SYMBOLS)
        beta = f_rng.normal(1.0, 0.2, size=SYMBOLS)
        for j, sym in enumerate(symbols):
            factor_rows.append(
                {
                    "prediction_date": day,
                    "symbol": sym,
                    "return_5d": float(r5[j]),
                    "l1_return20d": float(r20[j]),
                    "beta_mkt_60d": float(beta[j]),
                }
            )
    factors = pl.DataFrame(factor_rows)
    return oof, att, pool, factors


# ==============================================================================
# Part A: R33_SELECTION_EXCLUDED & Pre-training Coverage
# ==============================================================================


def test_part_a_empty_env_replays_s9_identically_with_zero_behavior_change(monkeypatch):
    """Empty R33_SELECTION_EXCLUDED produces identical 9-model selection and receipt (aside from new fields)."""
    monkeypatch.delenv("R33_SELECTION_EXCLUDED", raising=False)
    oof, att, pool, _ = _s9_cohort(extra_models={"LightGBM": "invert", "TabM": "invert"})
    candidates = list(roster.R33_CANDIDATE_MODELS)
    seed = sel.selection_seed("12" * 32)
    serving = {"ensemble_artifact_id": "ens-dec", "model_order": list(S9)}

    # Stub stepwise to identity so all 9 orthogonal S9 passers are deterministically selected.
    monkeypatch.setattr(
        sel,
        "stepwise_select",
        lambda *, oof, pool_by_date, passers, round_trip_cost, max_rounds=30, start=None: {
            "start": list(passers if start is None else start),
            "candidates": list(passers),
            "final": list(passers if start is None else start),
            "steps": [],
            "rounds": [],
            "stop_reason": "no_qualifying_move",
            "evaluated_sets": 0,
        },
    )

    assert sel.parse_selection_excluded() == ()
    rec_default = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=seed, serving=serving,
    )
    rec_empty = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=seed, serving=serving, selection_excluded=(),
    )

    assert rec_default["status"] == "selected"
    assert rec_default["selected"] == list(S9)
    assert len(rec_default["selected"]) == 9
    assert rec_default["selection_excluded"] == []
    assert rec_default["selection_excluded_reason"] is None
    assert json.dumps(rec_default, sort_keys=True) == json.dumps(rec_empty, sort_keys=True)


@pytest.mark.parametrize("excluded_member", ["ExtraTrees_MKT18", "ExtraTrees"])
def test_part_a_excluding_incumbent_removes_from_selection_and_rw_but_keeps_build_series_intact(
    monkeypatch, excluded_member
):
    """Excluding an incumbent (challenger or base family):
    - Absent from candidates, gate.models, gate.rw_family (m shrinks by 1), dedup, stepwise, selected.
    - Recorded on receipt with reason `screened_out_comparator_only`.
    - `r33_degradation_check.build_series` succeeds cleanly with full 9-model serving roster (no serving_member_untrained).
    """
    oof, att, pool, factors = _s9_cohort(extra_models={"LightGBM": "strong"})
    all_candidates = list(roster.R33_CANDIDATE_MODELS)
    seed = sel.selection_seed("a1" * 32)
    serving = {"ensemble_artifact_id": "ens-dec", "model_order": list(S9)}

    base_rec = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=all_candidates,
        round_trip_cost=0.00585, seed=seed, serving=serving,
    )
    excl_rec = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att,
        candidates=[m for m in all_candidates if m != excluded_member],
        round_trip_cost=0.00585, seed=seed, serving=serving,
        selection_excluded=[excluded_member],
    )

    assert excl_rec["status"] == "selected"
    assert excluded_member not in excl_rec["candidates"]
    assert excluded_member not in excl_rec["gate"]["models"]
    assert excluded_member not in excl_rec["gate"]["rw_family"]
    assert excluded_member not in excl_rec["passed_per_model"]
    assert excluded_member not in (excl_rec["dedup"]["kept"] or [])
    assert excluded_member not in (excl_rec["stepwise"]["final"] or [])
    assert excluded_member not in excl_rec["selected"]
    assert len(excl_rec["gate"]["rw_family"]) == len(base_rec["gate"]["rw_family"]) - 1
    assert excl_rec["selection_excluded"] == [excluded_member]
    assert excl_rec["selection_excluded_reason"] == sel.SELECTION_EXCLUDED_REASON == "screened_out_comparator_only"

    # Defensive guard inside select_roster: even if caller forgot to subtract from `candidates`,
    # passing `selection_excluded=[excluded_member]` still strips it before gate/RW/dedup/stepwise.
    excl_defensive = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=all_candidates,
        round_trip_cost=0.00585, seed=seed, serving=serving,
        selection_excluded=[excluded_member],
    )
    assert json.dumps(excl_defensive, sort_keys=True) == json.dumps(excl_rec, sort_keys=True)

    # selection_admission rejects any tampered receipt that tries to admit an excluded model.
    tampered = {**excl_rec, "cohort_id": "c1", "manifest_checksum": "m" * 64,
                "selected": list(roster.r33_slot_order([*excl_rec["selected"], excluded_member]))}
    raw_tampered = json.dumps(tampered, sort_keys=True).encode()
    stamp = sel.selection_stamp(
        cohort_id="c1", manifest_checksum="m" * 64,
        receipt_checksum=hashlib.sha256(raw_tampered).hexdigest(),
    )
    assert sel.selection_admission(
        model_name=excluded_member,
        stamp=stamp,
        resume={"cohort_id": "c1", "source_manifest_checksum": "m" * 64},
        contract_models=tampered["selected"],
        receipt_bytes=raw_tampered,
    ) == "roster_selection_model_excluded"

    # Non-regression comparison (`build_series`) succeeds cleanly with full 9-member serving roster!
    series_payload, diag_payload = deg.build_series(
        cohort_id="c-jan",
        lifecycle_receipt_sha256="b" * 64,
        new_oof=oof,
        prev_oof=oof,
        new_models=excl_rec["selected"],
        serving_models=S9,
        pool_by_date=pool,
        new_factors=factors,
        prev_factors=factors,
        round_trip_cost=0.00585,
    )
    assert diag_payload["composition"]["serving_models"] == list(S9)
    assert diag_payload["composition"]["new_models"] == excl_rec["selected"]
    assert excluded_member in diag_payload["composition"]["serving_models"]
    assert excluded_member not in diag_payload["composition"]["new_models"]
    comp_series = [s for s in series_payload["series"] if s["check"] == "composition"]
    assert len(comp_series) == 2 and all(len(s["days"]) > 0 for s in comp_series)


def test_part_a_disabling_incumbent_without_exclusion_blocks_readiness_and_reproduces_untrained_error(monkeypatch):
    """Not excluding an incumbent and disabling it directly:
    - r33_readiness blocks and names the exact missing serving member(s) (both family & challenger).
    - build_series raises `serving_member_untrained:<name>` (reproducing the production defect).
    - Disabling a NON-incumbent model passes readiness cleanly.
    - Next month after cutover (excluded member leaves serving), disabling it passes readiness.
    """
    from test_r33_readiness import _by_name, _patch, _run

    _patch(monkeypatch)

    # 1. All S9 trained -> readiness ready.
    ok_report = _run(serving_models=S9)
    assert ok_report["verdict"] == "ready"
    cov = _by_name(ok_report)["incumbent_training_coverage"]
    assert cov["status"] == "pass" and cov["missing_serving_models"] == []

    # 2. Directly disable an incumbent base family (ExtraTrees) -> readiness blocks and names ExtraTrees.
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ExtraTrees")
    fam_report = _run(serving_models=S9)
    assert fam_report["verdict"] == "not_ready"
    assert "incumbent_training_coverage" in fam_report["blocking_checks"]
    fam_cov = _by_name(fam_report)["incumbent_training_coverage"]
    assert fam_cov["status"] == "fail"
    assert fam_cov["missing_serving_models"] == ["ExtraTrees"]
    assert "serving_member_not_in_training_plan:ExtraTrees" in fam_cov["reason"]
    monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)

    # 3. Directly omit an incumbent challenger (et_mkt18 -> ExtraTrees_MKT18) -> readiness blocks and names it.
    slots_without_mkt18 = [s for s in roster.R33_CHALLENGER_SLOTS if s != "et_mkt18"]
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(slots_without_mkt18))
    ch_report = _run(serving_models=S9)
    assert ch_report["verdict"] == "not_ready"
    ch_cov = _by_name(ch_report)["incumbent_training_coverage"]
    assert ch_cov["status"] == "fail"
    assert ch_cov["missing_serving_models"] == ["ExtraTrees_MKT18"]
    assert "serving_member_not_in_training_plan:ExtraTrees_MKT18" in ch_cov["reason"]

    # 4. Same omission when ExtraTrees_MKT18 is NO LONGER in serving (next month after cutover) -> PASS!
    next_month_serving = tuple(m for m in S9 if m != "ExtraTrees_MKT18")
    next_report = _run(serving_models=next_month_serving)
    assert next_report["verdict"] == "ready"
    assert _by_name(next_report)["incumbent_training_coverage"]["status"] == "pass"
    monkeypatch.delenv("R33_OOF_CHALLENGER_MODELS", raising=False)

    # 5. Directly disabling a NON-incumbent family (ModernNCA) and omitting a NON-incumbent challenger (lgbm_h20) -> PASS!
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ModernNCA")
    slots_without_h20 = [s for s in roster.R33_CHALLENGER_SLOTS if s != "lgbm_h20"]
    monkeypatch.setenv("R33_OOF_CHALLENGER_MODELS", ",".join(slots_without_h20))
    non_inc_report = _run(serving_models=S9)
    assert non_inc_report["verdict"] == "ready"
    assert _by_name(non_inc_report)["incumbent_training_coverage"]["status"] == "pass"

    # 6. Reproducing the exact production error in build_series when ExtraTrees_MKT18 is not trained:
    oof_missing, _, pool, factors = _s9_cohort(drop_models={"ExtraTrees_MKT18"})
    oof_full, _, _, _ = _s9_cohort()
    with pytest.raises(ValueError, match="serving_member_untrained:ExtraTrees_MKT18"):
        deg.build_series(
            cohort_id="c-jan",
            lifecycle_receipt_sha256="b" * 64,
            new_oof=oof_missing,
            prev_oof=oof_full,
            new_models=next_month_serving,
            serving_models=S9,
            pool_by_date=pool,
            new_factors=factors,
            prev_factors=factors,
            round_trip_cost=0.00585,
        )


def test_part_a_rule5_every_invariant_counterexample_fails_closed(monkeypatch):
    """SPEC Part A #5: every one of the 4 invariants has explicit counterexamples across
    validate_selection_excluded, r33_readiness, walk_forward pre-training, and r33_monthly_lifecycle."""
    from test_r33_readiness import _by_name, _patch, _run

    # --- Invariant 1: Name must be in the 30 R33_CANDIDATE_MODELS ---
    for bad in ("XGBoost", "UnknownModel", "et_mkt18", "extratrees", "LightGBM_MKT9", ",", "ExtraTrees,", ",ALSTM"):
        with pytest.raises(ValueError, match="r33_selection_excluded_invalid"):
            sel.validate_selection_excluded(raw=bad, serving_models=S9, trained_models=roster.R33_CANDIDATE_MODELS)

    # --- Invariant 2: Only serving roster members allowed ---
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:not_in_serving:ModernNCA"):
        sel.validate_selection_excluded(
            raw="ModernNCA", serving_models=S9, trained_models=roster.R33_CANDIDATE_MODELS,
            candidates=roster.R33_CANDIDATE_MODELS,
        )
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:serving_roster_missing"):
        sel.validate_selection_excluded(
            raw="ExtraTrees", serving_models=None, trained_models=roster.R33_CANDIDATE_MODELS,
            candidates=roster.R33_CANDIDATE_MODELS,
        )

    # --- Invariant 3: Must actually be trained (not simultaneously in disable/omit list) ---
    trained_without_et = [m for m in roster.R33_CANDIDATE_MODELS if m != "ExtraTrees"]
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:not_trained:ExtraTrees"):
        sel.validate_selection_excluded(
            raw="ExtraTrees", serving_models=S9, trained_models=trained_without_et,
            candidates=roster.R33_CANDIDATE_MODELS,
        )

    # --- Invariant 4: Remaining candidates after subtraction must be non-empty ---
    # 4a. Trained pool becomes empty even when untrained challenger names remain in `candidates`
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:no_remaining_candidates"):
        sel.validate_selection_excluded(
            raw="ExtraTrees", serving_models=["ExtraTrees"], trained_models=["ExtraTrees"],
            candidates=roster.R33_CANDIDATE_MODELS,
        )
    # 4b. Candidate pool itself becomes empty (when trained_models is omitted)
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:no_remaining_candidates"):
        sel.validate_selection_excluded(
            raw="ExtraTrees", serving_models=["ExtraTrees"], trained_models=None,
            candidates=["ExtraTrees"],
        )
    # Also directly enforced inside select_roster
    oof, att, pool, _ = _s9_cohort()
    with pytest.raises(ValueError, match="r33_selection_excluded_invalid:no_remaining_candidates"):
        sel.select_roster(
            oof=oof, pool_by_date=pool, attestations=att, candidates=["ExtraTrees"],
            round_trip_cost=0.00585, seed=1, selection_excluded=["ExtraTrees"],
        )

    # --- Same 4 counterexamples enforced in r33_readiness ---
    _patch(monkeypatch)

    # (1) Unknown model in readiness
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "XGBoost")
    r1 = _run(serving_models=S9)
    assert r1["verdict"] == "not_ready"
    assert "unknown_model:XGBoost" in _by_name(r1)["incumbent_training_coverage"]["reason"]

    # (2) Valid 30-model member NOT in serving
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ModernNCA")
    r2 = _run(serving_models=S9)
    assert r2["verdict"] == "not_ready"
    assert "not_in_serving:ModernNCA" in _by_name(r2)["incumbent_training_coverage"]["reason"]

    # (3) Simultaneously in R33_FAMILY_DISABLED / omitted challenger
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees")
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ExtraTrees")
    r3 = _run(serving_models=S9)
    assert r3["verdict"] == "not_ready"
    assert "not_trained:ExtraTrees" in _by_name(r3)["incumbent_training_coverage"]["reason"]
    monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)

    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees_MKT18")
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    r3b = _run(serving_models=S9)
    assert r3b["verdict"] == "not_ready"
    assert "not_trained:ExtraTrees_MKT18" in _by_name(r3b)["incumbent_training_coverage"]["reason"]
    monkeypatch.delenv("R33_OOF_CHALLENGERS_DISABLED", raising=False)

    # (4) Only 1 active model, challengers disabled, that 1 model excluded -> no_remaining_candidates
    other_9 = ",".join(m for m in roster.R33_MODELS if m != "ExtraTrees")
    monkeypatch.setenv("R33_FAMILY_DISABLED", other_9)
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees")
    r4 = _run(serving_models=("ExtraTrees",))
    assert r4["verdict"] == "not_ready"
    assert "no_remaining_candidates" in _by_name(r4)["incumbent_training_coverage"]["reason"]
    monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)
    monkeypatch.delenv("R33_OOF_CHALLENGERS_DISABLED", raising=False)

    # Valid exclusion passes readiness!
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees_MKT18")
    r_ok = _run(serving_models=S9)
    assert r_ok["verdict"] == "ready"
    cov_ok = _by_name(r_ok)["incumbent_training_coverage"]
    assert cov_ok["status"] == "pass" and cov_ok["selection_excluded"] == ["ExtraTrees_MKT18"]


def test_part_a_walk_forward_pretraining_stops_on_all_four_rule5_counterexamples(monkeypatch):
    """walk_forward.run_walk_forward_oof_lifecycle rejects all 4 SPEC A.5 violations with HTTP 422 BEFORE dispatch."""
    class _StubLearning:
        def __init__(self, order):
            self.order = order
        def query(self, sql, params=None):
            if self.order is None:
                return []
            return [{"artifact_id": "e1", "cohort_id": "c", "training_run_id": "r",
                     "state": "production", "model_order": json.dumps(list(self.order))}]

    class _Bucket:
        name = "b"
        def blob(self, name):
            raise AssertionError("must stop before touching GCS")

    dispatched = []
    async def _never_dispatch(plan):
        dispatched.append(plan)
        return {"status": "spawned"}

    monkeypatch.setenv("OOF_MATERIALIZE_JOB_EXECUTION", "1")
    monkeypatch.setattr(wf, "_resolve_and_dispatch_oof_lifecycle_sync", lambda *a, **k: ({}, False, False, _Bucket(), None))
    monkeypatch.setattr(wf, "_latest_ready_oof_manifest", lambda *a, **k: None)
    monkeypatch.setattr(wf, "walk_forward_run", _never_dispatch)

    req = wf.OofLifecycleRequest(cadence="monthly", model_profile_schema_version=R33_PROFILE)

    # 1. Not in 30
    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", _StubLearning(S9))
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "XGBoost")
    with pytest.raises(HTTPException) as exc1:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert exc1.value.status_code == 422 and "unknown_model:XGBoost" in str(exc1.value.detail)

    # 2. Not in serving
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ModernNCA")
    with pytest.raises(HTTPException) as exc2:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert exc2.value.status_code == 422 and "not_in_serving:ModernNCA" in str(exc2.value.detail)

    # 3. Simultaneously in R33_FAMILY_DISABLED
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees")
    monkeypatch.setenv("R33_FAMILY_DISABLED", "ExtraTrees")
    with pytest.raises(HTTPException) as exc3:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert exc3.value.status_code == 422 and "not_trained:ExtraTrees" in str(exc3.value.detail)
    monkeypatch.delenv("R33_FAMILY_DISABLED", raising=False)

    # 4. Remaining candidates empty
    monkeypatch.setattr(wf, "LEARNING_D1_CLIENT", _StubLearning(["ExtraTrees"]))
    monkeypatch.setenv("R33_FAMILY_DISABLED", ",".join(m for m in roster.R33_MODELS if m != "ExtraTrees"))
    monkeypatch.setenv("R33_OOF_CHALLENGERS_DISABLED", "1")
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees")
    with pytest.raises(HTTPException) as exc4:
        asyncio.run(wf.run_walk_forward_oof_lifecycle(req))
    assert exc4.value.status_code == 422 and "no_remaining_candidates" in str(exc4.value.detail)

    assert dispatched == []


def test_part_a_lifecycle_excludes_before_select_roster_and_reread_ignores_env(monkeypatch):
    """End-to-end r33_monthly_lifecycle:
    - Subtracts R33_SELECTION_EXCLUDED from candidates before calling select_roster.
    - Records selection_excluded + reason on sealed receipt.
    - On rerun (reading sealed receipt), uses receipt's list and ignores changed/invalid env!
    """
    from test_r33_monthly_lifecycle import Bucket, Learning, _manifest, _patch_lifecycle, _run

    class ServingLearning(Learning):
        def __init__(self, serving_order):
            super().__init__()
            self.serving_order = serving_order
        def query(self, sql, params=None, *args, **kwargs):
            if "active8_ensemble_pointer_v1" in sql:
                return [{"artifact_id": "ens-live", "cohort_id": "c-dec", "training_run_id": "run-dec",
                         "state": "production", "model_order": json.dumps(list(self.serving_order))}]
            return super().query(sql, params, *args, **kwargs)

    serving_order = ("LightGBM", "ExtraTrees", "ALSTM")
    _, seen = _patch_lifecycle(monkeypatch, checks_status="fail", selected=["LightGBM", "ALSTM"])
    # Wrap select_roster mock so it records selection_excluded onto the returned receipt
    real_mock_select = sel.select_roster
    def _select_with_excluded(**kw):
        rec = real_mock_select(**kw)
        excl = list(kw.get("selection_excluded") or [])
        rec["selection_excluded"] = excl
        rec["selection_excluded_reason"] = sel.SELECTION_EXCLUDED_REASON if excl else None
        return rec
    monkeypatch.setattr(sel, "select_roster", _select_with_excluded)

    # Counterexample: invalid env stops before sealing anything
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ModernNCA")
    bucket_bad = Bucket()
    with pytest.raises(ValueError, match="not_in_serving:ModernNCA"):
        _run(bucket_bad, learning=ServingLearning(serving_order))
    assert "r33/monthly_candidates/c-r33/roster_selection.json" not in bucket_bad.store

    # Valid exclusion: ExtraTrees excluded from candidates, sealed onto receipt
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "ExtraTrees")
    bucket = Bucket()
    learning = ServingLearning(serving_order)
    _run(bucket, learning=learning)
    assert "ExtraTrees" not in seen["selection_kwargs"]["candidates"]
    assert seen["selection_kwargs"]["selection_excluded"] == ("ExtraTrees",)
    sealed_bytes = bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"]
    sealed = json.loads(sealed_bytes)
    assert sealed["selection_excluded"] == ["ExtraTrees"]
    assert sealed["selection_excluded_reason"] == "screened_out_comparator_only"

    # Rerun with garbage/changed env MUST NOT re-read env or fail!
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "GARBAGE_INVALID_NOT_IN_30")
    res_rerun = _run(bucket, learning=learning)
    assert res_rerun["r33_roster_selection"]["selected"] == ["LightGBM", "ALSTM"]
    assert bucket.store["r33/monthly_candidates/c-r33/roster_selection.json"] == sealed_bytes
    assert sel.receipt_selection_excluded(sealed) == ("ExtraTrees",)


# ==============================================================================
# Part B: stepwise_select(start=...) & incumbent_health.json
# ==============================================================================


def test_part_b_stepwise_select_default_start_unchanged_and_custom_start_walks_from_incumbent(monkeypatch):
    """stepwise_select:
    - Default start=None matches original behavior identically.
    - Explicit start walks from `start` over the same `passers` candidate pool (can converge differently).
    - Empty start=[] returns clean skipped result.
    """
    days = [f"2026-09-{d:02d}" for d in range(1, 31)] + [f"2026-10-{d:02d}" for d in range(1, 31)]
    rng = np.random.default_rng(7)
    shared = rng.normal(0.0, 0.001, len(days))
    A, B, C, D = "LightGBM", "ExtraTrees", "TabM", "GNN"

    # Local landscape where starting from passers {A,B,C,D} stays at {A,B,C,D} (or removes D -> {A,B,C}),
    # whereas starting from incumbent {A,B} adds D -> {A,B,D}!
    table = {
        frozenset({A, B, C, D}): (0.15, 0.01),
        frozenset({A, B, C}): (0.10, 0.01),
        frozenset({A, B, D}): (0.14, 0.01),
        frozenset({A, C, D}): (0.10, 0.01),
        frozenset({B, C, D}): (0.10, 0.01),
        frozenset({A, B}): (0.11, 0.01),
        frozenset({A}): (0.05, 0.01),
        frozenset({B}): (0.05, 0.01),
    }

    def stub(oof, pool_by_date, models, round_trip_cost):
        ic_lvl, net_lvl = table.get(frozenset(models), (-1.0, 0.0))
        return (
            {d: ic_lvl + shared[i] for i, d in enumerate(days)},
            {d: net_lvl for d in days},
        )

    monkeypatch.setattr(sel, "composite_day_series", stub)

    default_res = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A, B, C, D], round_trip_cost=0.0)
    assert default_res["start"] == [A, B, C, D]
    assert default_res["candidates"] == [A, B, C, D]
    assert default_res["final"] == [A, B, C, D]

    # Starting from incumbent passers [A, B] with same candidates [A, B, C, D] adds D -> {A, B, D}, then adds C -> {A, B, C, D}
    inc_res = sel.stepwise_select(
        oof=None, pool_by_date=None, passers=[A, B, C, D], start=[A, B], round_trip_cost=0.0
    )
    assert inc_res["start"] == [A, B]
    assert inc_res["candidates"] == [A, B, C, D]
    assert [(s["action"], s["model"]) for s in inc_res["steps"]] == [("add", D), ("add", C)]
    assert inc_res["final"] == [A, B, C, D]

    # Separate peak where incumbent start settles at a genuinely distinct local optimum {A, B}
    table[frozenset({A, B})] = (0.20, 0.01)
    inc_peak = sel.stepwise_select(
        oof=None, pool_by_date=None, passers=[A, B, C, D], start=[A, B], round_trip_cost=0.0
    )
    assert inc_peak["start"] == [A, B] and inc_peak["final"] == [A, B] and inc_peak["steps"] == []

    # Empty start handled cleanly without error
    empty_res = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A, B], start=[], round_trip_cost=0.0)
    assert empty_res["start"] == [] and empty_res["final"] == [] and empty_res["stop_reason"] == "not_evaluated_empty_start"


def test_part_b_s9_default_start_matches_baseline_exact_9_models():
    """When start is omitted (default), stepwise_select on an S9 cohort keeps exact identical output."""
    oof, att, pool, _ = _s9_cohort()
    res_no_arg = sel.stepwise_select(oof=oof, pool_by_date=pool, passers=S9, round_trip_cost=0.00585)
    res_explicit_none = sel.stepwise_select(oof=oof, pool_by_date=pool, passers=S9, round_trip_cost=0.00585, start=None)
    res_explicit_same = sel.stepwise_select(oof=oof, pool_by_date=pool, passers=S9, round_trip_cost=0.00585, start=S9)
    assert json.dumps(res_no_arg, sort_keys=True) == json.dumps(res_explicit_none, sort_keys=True)
    assert json.dumps(res_no_arg, sort_keys=True) == json.dumps(res_explicit_same, sort_keys=True)


def test_part_b_incumbent_health_reuses_gate_and_composite_marks_failed_and_excluded_and_compares_3_pairs(monkeypatch):
    """Part B items 1-4:
    - Reuses selection['gate']['models'] without calling per_model_gate.
    - Flags gate-failed incumbent member with reason AND R33_SELECTION_EXCLUDED member (from receipt, not env!).
    - Calls the exact same `_composite` function as new roster.
    - Runs stepwise from incumbent passers (excluding failed & excluded members) over formal candidates.
    - Computes all 3 pairwise comparisons (new vs incumbent, incumbent_stepwise vs incumbent, new vs incumbent_stepwise)
      with IC diff and net-of-cost diff + HAC90 intervals matching direct paired_difference.
    """
    # S9 where:
    # - TabM_MKT9 is inverted (fails per-model gate: signal + tail_guard)
    # - ExtraTrees_MKT18 is excluded via R33_SELECTION_EXCLUDED (comparator-only)
    # - LightGBM is a strong non-incumbent candidate
    oof, att, pool, _ = _s9_cohort(
        extra_models={"LightGBM": "very_strong"},
        invert_models={"TabM_MKT9"},
    )
    excluded = ("ExtraTrees_MKT18",)
    candidates = [m for m in roster.R33_CANDIDATE_MODELS if m not in set(excluded)]
    serving = {"ensemble_artifact_id": "ens-dec", "model_order": list(S9)}

    receipt = sel.select_roster(
        oof=oof, pool_by_date=pool, attestations=att, candidates=candidates,
        round_trip_cost=0.00585, seed=sel.selection_seed("b1" * 32),
        serving=serving, selection_excluded=excluded,
    )
    assert receipt["status"] == "selected"
    assert "ExtraTrees_MKT18" not in receipt["gate"]["models"]
    assert receipt["gate"]["models"]["TabM_MKT9"]["passed_all_gates"] is False

    # Prove build_incumbent_health NEVER recomputes per_model_gate and NEVER reads R33_SELECTION_EXCLUDED env!
    monkeypatch.setenv("R33_SELECTION_EXCLUDED", "GARBAGE_SHOULD_BE_IGNORED")
    monkeypatch.setattr(sel, "per_model_gate", lambda **kw: (_ for _ in ()).throw(AssertionError("must not recompute gate")))

    composite_calls = []
    real_composite = sel._composite
    def _spy_composite(o, p, models, cost):
        composite_calls.append(list(models))
        return real_composite(o, p, models, cost)
    monkeypatch.setattr(sel, "_composite", _spy_composite)

    health = sel.build_incumbent_health(
        oof=oof,
        pool_by_date=pool,
        selection=receipt,
        round_trip_cost=0.00585,
        cohort_id="c-jan",
        manifest_checksum="m" * 64,
        knowledge_cutoff_date="2027-01-03",
    )

    assert health["schema_version"] == sel.INCUMBENT_HEALTH_SCHEMA
    assert health["report_only"] is True
    assert health["status"] == "new_ok"
    assert health["incumbent_models"] == list(S9)
    assert health["selection_excluded"] == ["ExtraTrees_MKT18"]
    assert composite_calls == [list(S9)]

    by_model = {m["model_name"]: m for m in health["members"]}
    assert set(by_model) == set(S9)
    # Excluded member flagged specifically
    assert by_model["ExtraTrees_MKT18"]["selection_excluded"] is True
    assert by_model["ExtraTrees_MKT18"]["selection_excluded_reason"] == "screened_out_comparator_only"
    assert by_model["ExtraTrees_MKT18"]["passed_all_gates"] is None
    # Gate-failed incumbent member reuses gate failure reason
    assert by_model["TabM_MKT9"]["selection_excluded"] is False
    assert by_model["TabM_MKT9"]["passed_all_gates"] is False
    assert by_model["TabM_MKT9"]["first_failed_gate"] == "signal"
    assert by_model["TabM_MKT9"]["reason"].startswith("signal:")
    # Passing incumbent member
    assert by_model["ExtraTrees"]["passed_all_gates"] is True
    assert by_model["ExtraTrees"]["reason"] is None

    # Stepwise starts from incumbent passers (neither TabM_MKT9 nor ExtraTrees_MKT18)
    assert "TabM_MKT9" not in health["incumbent_passers"]
    assert "ExtraTrees_MKT18" not in health["incumbent_passers"]
    assert health["incumbent_stepwise"]["start"] == health["incumbent_passers"]
    assert health["incumbent_stepwise"]["candidates"] == receipt["stepwise"]["candidates"]

    # All 3 pairwise comparisons computed with IC + net-of-cost HAC90 bounds matching paired_difference
    pairs = health["pairwise_comparisons"]
    assert set(pairs) == {"new_vs_incumbent", "incumbent_stepwise_vs_incumbent", "new_vs_incumbent_stepwise"}
    for key, pair in pairs.items():
        assert pair["evaluated"] is True and pair["reason"] is None
        for metric_key in ("d_ic", "d_net"):
            m = pair[metric_key]
            assert set(m) == {"days", "mean", "hac90_lower", "hac90_upper"}
            assert m["days"] >= sel.MIN_SIGNAL_DAYS
            assert m["hac90_lower"] <= m["mean"] <= m["hac90_upper"]

    # Spot-check exact numerical parity of new_vs_incumbent with direct composite_day_series + paired_difference
    new_ic, new_net = sel.composite_day_series(oof, pool, receipt["selected"], 0.00585)
    inc_ic, inc_net = sel.composite_day_series(oof, pool, S9, 0.00585)
    assert pairs["new_vs_incumbent"]["d_ic"] == sel.paired_difference(new_ic, inc_ic)
    assert pairs["new_vs_incumbent"]["d_net"] == sel.paired_difference(new_net, inc_net)
    json.dumps(health, allow_nan=False)


def test_part_b_all_four_statuses_and_alerting_and_nonblocking_errors_in_lifecycle(monkeypatch):
    """Test all 4 statuses end-to-end inside run_r33_monthly_lifecycle:
    1. `new_ok` (no alert, full-fit & bundle proceed)
    2. `new_blocked_incumbent_ok` (no alert, fail-closed stays unchanged)
    3. `new_blocked_incumbent_failing` (fires alert ONCE; rerun does not duplicate alert)
    4. `unavailable` (compute error, missing serving, untrained incumbent, GCS write error ->
       incumbent_healthy=None, NEVER treated as healthy, NEVER blocks monthly lifecycle!)
    """
    from test_r33_monthly_lifecycle import (
        Bucket,
        Learning,
        _patch_lifecycle,
        _registry_with_metadata,
        _run,
    )

    class ServingLearning(Learning):
        def __init__(self, order):
            super().__init__()
            self.order = order
        def query(self, sql, params=None, *args, **kwargs):
            if "active8_ensemble_pointer_v1" in sql:
                if self.order is None:
                    return []
                return [{"artifact_id": "ens-live", "cohort_id": "c-dec", "training_run_id": "run-dec",
                         "state": "production", "model_order": json.dumps(list(self.order))}]
            return super().query(sql, params, *args, **kwargs)

    # Build a real multi-day cohort so _composite / stepwise / pairwise all run for real!
    oof_ok, att_ok, pool_ok, _ = _s9_cohort(extra_models={"LightGBM": "strong"})
    oof_fail_inc, att_fail_inc, pool_fail_inc, _ = _s9_cohort(
        extra_models={"LightGBM": "strong"},
        invert_models=set(S9),  # every incumbent member inverted -> incumbent composite fails!
    )

    def _wire_real_inputs(monkeypatch, *, oof_df, pool_map, selected_override, selection_status="selected",
                          full_fit_ok=False):
        bucket = Bucket()
        registry = _registry_with_metadata(bucket) if full_fit_ok else None
        full_fit = (
            {"status": "completed", "retry_required": False, "release_registry": registry}
            if full_fit_ok
            else None
        )
        calls, seen = _patch_lifecycle(monkeypatch, checks_status="pass", full_fit=full_fit, selected=selected_override)
        # Override predictions/challengers/pool so lifecycle's inputs() returns our rich multi-day OOF frame
        from services import active8_oof_cohort_materializer as mat, r33_calibration_job
        fam_rows = oof_df.filter(pl.col("model_name").is_in(list(roster.R33_MODELS))).to_dicts()
        ch_rows = oof_df.filter(pl.col("model_name").is_in(list(roster.R33_CHALLENGER_MODELS))).to_dicts()
        monkeypatch.setattr(mat, "load_oof_prediction_rows", lambda manifest, bucket: fam_rows)
        monkeypatch.setattr(sel, "load_challenger_oof", lambda manifest, bucket: (ch_rows, {}))
        monkeypatch.setattr(r33_calibration_job, "load_l2_pool", lambda q, start, end: (pool_map, {"days": len(pool_map)}))
        monkeypatch.setattr(life, "load_raw_open_close", lambda bucket, prefix, start: (
            pl.DataFrame({"date": ["2026-06-01"], "symbol": ["9999"], "open": [10.0], "close": [10.0]}), {"rows": 1}
        ))

        def _controlled_select(**kw):
            status = selection_status
            sel_list = list(selected_override) if status == "selected" else []
            stepwise_final = list(selected_override)
            gate_models = {
                m: {
                    "model_name": m,
                    "passed_all_gates": m in set(selected_override),
                    "first_failed_gate": None if m in set(selected_override) else "signal",
                    "failed_gates": [] if m in set(selected_override) else ["signal"],
                    "signal": {"passed": m in set(selected_override), "reason": None if m in set(selected_override) else "hac90_lower_not_positive", "mean_ic": 0.1 if m in set(selected_override) else -0.1},
                    "tail_guard": {"passed": True, "reason": None},
                }
                for m in kw["candidates"]
            }
            return {
                "schema_version": sel.SCHEMA,
                "rule": sel.rule(),
                "seed": kw["seed"],
                "candidates": list(kw["candidates"]),
                "folds": ["w0", "w1", "w2", "w3"],
                "gate": {"signal_days": len(pool_map), "rw_family": list(kw["candidates"]), "models": gate_models},
                "passed_per_model": list(selected_override),
                "stepwise": {
                    "start": list(selected_override),
                    "candidates": list(selected_override),
                    "final": stepwise_final,
                    "steps": [],
                    "rounds": [],
                    "stop_reason": "no_qualifying_move",
                    "evaluated_sets": 1,
                },
                "selection_excluded": list(kw.get("selection_excluded") or []),
                "selection_excluded_reason": sel.SELECTION_EXCLUDED_REASON if kw.get("selection_excluded") else None,
                "selected": sel_list,
                "composite": {"models": stepwise_final, "passed": status == "selected"},
                "status": status,
                "reasons": [] if status == "selected" else ["composite_net_of_cost_failed"],
                "serving_at_selection": kw["serving"],
                "serving_kept": None if status == "selected" else kw["serving"],
                "nested_report": None,
            }

        monkeypatch.setattr(sel, "select_roster", _controlled_select)
        return bucket, calls

    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(life, "INCUMBENT_HEALTH_ALERT_FN", lambda ctx, msg: alerts.append((ctx, msg)) or True)
    monkeypatch.delenv("R33_SELECTION_EXCLUDED", raising=False)

    # ---- Status 1: new_ok ----
    bucket1, _ = _wire_real_inputs(
        monkeypatch, oof_df=oof_ok, pool_map=pool_ok,
        selected_override=list(roster.R33_MODELS), selection_status="selected", full_fit_ok=True,
    )
    res1 = _run(bucket1, learning=ServingLearning(S9))
    assert res1["status"] == "materialized"
    assert res1["incumbent_health"]["status"] == "new_ok"
    assert res1["incumbent_health"]["alert_triggered"] is False
    doc1 = json.loads(bucket1.store["r33/monthly_candidates/c-r33/incumbent_health.json"])
    assert doc1["status"] == "new_ok" and doc1["report_only"] is True and doc1["incumbent_healthy"] is True
    assert alerts == []

    # ---- Status 2: new_blocked_incumbent_ok ----
    bucket2, calls2 = _wire_real_inputs(
        monkeypatch, oof_df=oof_ok, pool_map=pool_ok,
        selected_override=["LightGBM"], selection_status="fail_closed", full_fit_ok=False,
    )
    res2 = _run(bucket2, learning=ServingLearning(S9))
    assert res2["status"] == "failed" and res2["reason"] == "r33_roster_selection_fail_closed"
    assert calls2["dispatch"] == []
    assert res2["incumbent_health"]["status"] == "new_blocked_incumbent_ok"
    assert res2["incumbent_health"]["incumbent_healthy"] is True
    assert res2["incumbent_health"]["alert_triggered"] is False
    doc2 = json.loads(bucket2.store["r33/monthly_candidates/c-r33/incumbent_health.json"])
    assert doc2["status"] == "new_blocked_incumbent_ok" and doc2["incumbent_composite"]["passed"] is True
    assert alerts == []

    # ---- Status 3: new_blocked_incumbent_failing (MUST fire alert once; rerun must NOT duplicate) ----
    bucket3, calls3 = _wire_real_inputs(
        monkeypatch, oof_df=oof_fail_inc, pool_map=pool_fail_inc,
        selected_override=["LightGBM"], selection_status="fail_closed", full_fit_ok=False,
    )
    learning3 = ServingLearning(S9)
    res3 = _run(bucket3, learning=learning3)
    assert res3["status"] == "failed" and res3["reason"] == "r33_roster_selection_fail_closed"
    assert calls3["dispatch"] == []
    assert res3["incumbent_health"]["status"] == "new_blocked_incumbent_failing"
    assert res3["incumbent_health"]["incumbent_healthy"] is False
    assert res3["incumbent_health"]["alert_triggered"] is True
    assert res3["incumbent_health"]["alert_sent"] is True
    doc3 = json.loads(bucket3.store["r33/monthly_candidates/c-r33/incumbent_health.json"])
    assert doc3["status"] == "new_blocked_incumbent_failing"
    assert doc3["incumbent_composite"]["passed"] is False
    assert doc3["incumbent_failed_checks"]
    assert len(alerts) == 1 and alerts[0][0] == "r33-incumbent-health" and "c-r33" in alerts[0][1]

    # Rerun reads existing incumbent_health.json and does NOT re-send alert
    res3_rerun = _run(bucket3, learning=learning3)
    assert res3_rerun["incumbent_health"]["status"] == "new_blocked_incumbent_failing"
    assert len(alerts) == 1

    # ---- Status 4a: unavailable due to compute error -> monthly lifecycle STILL succeeds! ----
    alerts.clear()
    bucket4a, _ = _wire_real_inputs(
        monkeypatch, oof_df=oof_ok, pool_map=pool_ok,
        selected_override=list(roster.R33_MODELS), selection_status="selected", full_fit_ok=True,
    )
    real_build_health = sel.build_incumbent_health
    monkeypatch.setattr(sel, "build_incumbent_health", lambda **kw: (_ for _ in ()).throw(RuntimeError("health_boom")))
    res4a = _run(bucket4a, learning=ServingLearning(S9))
    monkeypatch.setattr(sel, "build_incumbent_health", real_build_health)
    assert res4a["status"] == "materialized"  # report error NEVER blocks monthly lifecycle!
    assert res4a["incumbent_health"]["status"] == "unavailable"
    assert res4a["incumbent_health"]["incumbent_healthy"] is None
    assert "RuntimeError:health_boom" in res4a["incumbent_health"]["reason"]
    doc4a = json.loads(bucket4a.store["r33/monthly_candidates/c-r33/incumbent_health.json"])
    assert doc4a["status"] == "unavailable" and doc4a["incumbent_healthy"] is None
    assert alerts == []

    # ---- Status 4b: unavailable when serving_at_selection is missing (None) ----
    bucket4b, _ = _wire_real_inputs(
        monkeypatch, oof_df=oof_ok, pool_map=pool_ok,
        selected_override=list(roster.R33_MODELS), selection_status="selected", full_fit_ok=True,
    )
    res4b = _run(bucket4b, learning=ServingLearning(None))
    assert res4b["status"] == "materialized"
    assert res4b["incumbent_health"]["status"] == "unavailable"
    assert res4b["incumbent_health"]["incumbent_healthy"] is None
    assert res4b["incumbent_health"]["reason"] == "serving_roster_missing"

    # ---- Status 4c: unavailable when GCS write of incumbent_health.json fails -> lifecycle STILL succeeds! ----
    bucket4c, _ = _wire_real_inputs(
        monkeypatch, oof_df=oof_ok, pool_map=pool_ok,
        selected_override=list(roster.R33_MODELS), selection_status="selected", full_fit_ok=True,
    )
    orig_blob = bucket4c.blob
    def _failing_health_blob(name):
        b = orig_blob(name)
        if name.endswith("/incumbent_health.json"):
            b.upload_from_string = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("gcs_write_down"))
        return b
    bucket4c.blob = _failing_health_blob
    res4c = _run(bucket4c, learning=ServingLearning(S9))
    assert res4c["status"] == "materialized"
    assert res4c["incumbent_health"]["status"] == "unavailable"
    assert res4c["incumbent_health"]["incumbent_healthy"] is None
    assert "write_failed:RuntimeError:gcs_write_down" in res4c["incumbent_health"]["reason"]

    # ---- Status 4d: alert callback raising never blocks lifecycle and preserves failing status ----
    monkeypatch.setattr(life, "INCUMBENT_HEALTH_ALERT_FN", lambda ctx, msg: (_ for _ in ()).throw(RuntimeError("discord_down")))
    bucket4d, _ = _wire_real_inputs(
        monkeypatch, oof_df=oof_fail_inc, pool_map=pool_fail_inc,
        selected_override=["LightGBM"], selection_status="fail_closed", full_fit_ok=False,
    )
    res4d = _run(bucket4d, learning=ServingLearning(S9))
    assert res4d["status"] == "failed" and res4d["reason"] == "r33_roster_selection_fail_closed"
    assert res4d["incumbent_health"]["status"] == "new_blocked_incumbent_failing"
    assert res4d["incumbent_health"]["alert_triggered"] is True
    assert res4d["incumbent_health"]["alert_sent"] is False


def test_part_b_no_candidate_passed_produces_clean_empty_pairwise_and_unavailable_on_untrained_incumbent():
    """Edge cases for build_incumbent_health:
    - When no candidate passed (new=[], incumbent_passers=[]), incumbent composite still runs and
      pairwise comparisons cleanly record `evaluated=False, reason='roster_empty:...'`.
    - When an incumbent member is missing from OOF, build_incumbent_health raises `incumbent_member_untrained`
      (which lifecycle turns into `status='unavailable'`, never silently skipping the missing member).
    """
    oof, att, pool, _ = _s9_cohort(invert_models={"LightGBM"}, extra_models={"LightGBM": "invert"})
    # Force a receipt where no candidate passed (status=fail_closed, selected=[], passed_per_model=[])
    fake_fail_receipt = {
        "schema_version": sel.SCHEMA,
        "status": "fail_closed",
        "reasons": ["no_candidate_passed"],
        "selected": [],
        "passed_per_model": [],
        "gate": {
            "models": {
                m: {
                    "model_name": m,
                    "passed_all_gates": False,
                    "first_failed_gate": "signal",
                    "failed_gates": ["signal"],
                    "signal": {"passed": False, "reason": "rw_p_adj_above_alpha", "mean_ic": 0.01},
                    "tail_guard": {"passed": True, "reason": None},
                }
                for m in S9
            }
        },
        "stepwise": {"start": [], "candidates": [], "final": [], "steps": [], "rounds": [], "stop_reason": "not_evaluated_no_candidate_passed", "evaluated_sets": 0},
        "serving_at_selection": {"model_order": list(S9)},
    }
    health = sel.build_incumbent_health(
        oof=oof, pool_by_date=pool, selection=fake_fail_receipt, round_trip_cost=0.00585,
    )
    assert health["status"] == "new_blocked_incumbent_ok"
    assert health["incumbent_passers"] == []
    assert health["incumbent_stepwise"]["stop_reason"] == "not_evaluated_no_incumbent_passer"
    for pair in health["pairwise_comparisons"].values():
        assert pair["evaluated"] is False and pair["reason"].startswith("roster_empty:")

    # Untrained incumbent member raises explicitly (never silently padded/skipped)
    oof_missing, _, _, _ = _s9_cohort(drop_models={"ALSTM"})
    with pytest.raises(ValueError, match="incumbent_member_untrained:ALSTM"):
        sel.build_incumbent_health(
            oof=oof_missing, pool_by_date=pool, selection=fake_fail_receipt, round_trip_cost=0.00585,
        )
