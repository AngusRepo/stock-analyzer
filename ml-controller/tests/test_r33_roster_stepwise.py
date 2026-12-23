"""services.r33_roster_selection receipt v2 (Wei 2026-12-06): the bidirectional stepwise over the gate
passers. The composite day series is stubbed per model set, so each test pins one rule of the walk
(removals before additions, the paired qualify rule, largest mean dIC, the cycle guard, the round cap)."""
import hashlib
import json

import numpy as np
import pytest

from services import r33_roster_selection as sel

DAYS = [f"2026-09-{d:02d}" for d in range(1, 31)] + [f"2026-10-{d:02d}" for d in range(1, 31)]
A, B, C, D = "LightGBM", "ExtraTrees", "TabM", "GNN"


def _series(table: dict, *, seed: int = 0):
    """composite_day_series stub: table[frozenset] = (ic_level, net_series). IC carries a tiny shared
    noise so every paired dIC is a constant shift (HAC bounds = the shift); net is given per day."""
    rng = np.random.default_rng(seed)
    shared = rng.normal(0, 0.001, len(DAYS))
    calls = []

    def stub(oof, pool_by_date, models, round_trip_cost):
        key = frozenset(models)
        calls.append(tuple(models))
        level, net = table.get(key, (-1.0, np.zeros(len(DAYS))))
        return ({d: level + shared[i] for i, d in enumerate(DAYS)}, {d: float(net[i]) for i, d in enumerate(DAYS)})
    return stub, calls


def _flat(value=0.0):
    return np.full(len(DAYS), value)


def test_paired_difference_and_qualify_rule():
    a = {d: 0.02 for d in DAYS}
    b = {d: 0.0 for d in DAYS}
    d = sel.paired_difference(a, b)
    assert d["days"] == len(DAYS) and d["mean"] == pytest.approx(0.02) and d["hac90_lower"] == pytest.approx(0.02)
    # Common finite days only; below MIN_SIGNAL_DAYS there are no bounds and nothing qualifies.
    short = sel.paired_difference({"x": 1.0, "y": float("nan")}, {"x": 0.0, "y": 0.0, "z": 0.0})
    assert short == dict(days=1, mean=1.0, hac90_lower=None, hac90_upper=None)
    zero = dict(hac90_lower=0.0, hac90_upper=0.0)
    assert not sel._qualifies(zero, zero)  # dIC lower bound must be strictly above 0
    assert sel._qualifies(dict(hac90_lower=1e-9), dict(hac90_upper=0.0))  # dNet upper bound >= 0
    assert not sel._qualifies(dict(hac90_lower=1e-9), dict(hac90_upper=-1e-9))
    assert not sel._qualifies(dict(hac90_lower=None), dict(hac90_upper=1.0))


def test_removal_picks_the_largest_mean_dic_among_qualifying_moves(monkeypatch):
    stub, _ = _series({frozenset({A, B, C}): (0.10, _flat()),
                       frozenset({B, C}): (0.12, _flat()),          # qualifies, +0.02
                       frozenset({A, C}): (0.30, _flat(-0.01)),     # largest dIC but dNet upper < 0
                       frozenset({A, B}): (0.15, _flat())})         # qualifies, +0.05 -> taken
    monkeypatch.setattr(sel, "composite_day_series", stub)
    got = sel.stepwise_select(oof=None, pool_by_date=None, passers=[C, A, B], round_trip_cost=0.0)
    assert got["start"] == [A, B, C] and got["final"] == [A, B]
    assert [(s["action"], s["model"]) for s in got["steps"]] == [("remove", C)]
    first = got["rounds"][0]
    assert [m["model"] for m in first["removals"]] == [A, B, C]
    assert {m["model"]: m["qualifies"] for m in first["removals"]} == {A: True, B: False, C: True}
    assert got["steps"][0]["qualifying"] == [A, C]
    assert got["stop_reason"] == "no_qualifying_move"


def test_an_addition_is_taken_after_two_removals(monkeypatch):
    """S0 -> remove D -> remove C -> add D. {A,B,D} beats S0 on IC in round 1 but loses net there; against
    {A,B} it qualifies, so only the bidirectional walk finds it."""
    rng = np.random.default_rng(1)
    e = rng.normal(0, 1.0, len(DAYS))
    stub, _ = _series({frozenset({A, B, C, D}): (0.10, _flat()),
                       frozenset({A, B, C}): (0.12, -0.05 + e),     # dNet noisy: upper bound >= 0
                       frozenset({A, B}): (0.14, _flat(-0.10)),     # vs {A,B,C}: -0.05 - e, upper >= 0
                       frozenset({A, B, D}): (0.20, _flat(-0.099)),  # vs S0: -0.099 flat (fails); vs {A,B}: +0.001
                       frozenset({B, C, D}): (0.05, _flat()), frozenset({A, C, D}): (0.05, _flat())})
    monkeypatch.setattr(sel, "composite_day_series", stub)
    got = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A, B, C, D], round_trip_cost=0.0)
    assert [(s["round"], s["action"], s["model"]) for s in got["steps"]] == [
        (1, "remove", D), (2, "remove", C), (2, "add", D)]
    assert got["final"] == [A, B, D] and got["steps"][-1]["result"] == [A, B, D]
    round1 = {m["model"]: m for m in got["rounds"][0]["removals"]}
    assert round1[C]["d_ic"]["mean"] > round1[D]["d_ic"]["mean"] and not round1[C]["qualifies"]
    # Additions are tried from the set the round's removal left.
    assert got["rounds"][1]["start"] == [A, B, C] and [m["model"] for m in got["rounds"][1]["additions"]] == [C, D]
    assert got["stop_reason"] == "no_qualifying_move" and len(got["rounds"]) == 3


def test_the_cycle_guard_refuses_a_visited_set(monkeypatch):
    stub, _ = _series({frozenset({A, B}): (0.0, _flat()), frozenset({A}): (0.2, _flat()),
                       frozenset({B}): (0.1, _flat())})
    monkeypatch.setattr(sel, "composite_day_series", stub)
    monkeypatch.setattr(sel, "_qualifies", lambda d_ic, d_net: True)  # every move qualifies
    got = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A, B], round_trip_cost=0.0)
    assert got["final"] == [A] and [(s["action"], s["model"]) for s in got["steps"]] == [("remove", B)]
    assert got["rounds"][0]["accepted"] == [
        dict(action="remove", model=B, taken=True, reason=None),
        dict(action="add", model=B, taken=False, reason="cycle_guard_set_visited")]
    # A one-model set has no removal; the only addition returns to a visited set: the walk stops.
    assert got["rounds"][1]["removals"] == [] and got["rounds"][1]["accepted"][0]["taken"] is False
    assert got["stop_reason"] == "no_qualifying_move" and len(got["rounds"]) == 2


def test_the_round_cap_stops_a_walk_that_still_moves(monkeypatch):
    stub, _ = _series({frozenset({A, B, C}): (0.0, _flat()), frozenset({A, B}): (0.1, _flat()),
                       frozenset({A}): (0.2, _flat())})
    monkeypatch.setattr(sel, "composite_day_series", stub)
    got = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A, B, C], round_trip_cost=0.0, max_rounds=1)
    assert got["stop_reason"] == "round_cap" and got["final"] == [A, B] and len(got["rounds"]) == 1


def test_a_single_passer_has_no_move(monkeypatch):
    stub, calls = _series({})
    monkeypatch.setattr(sel, "composite_day_series", stub)
    got = sel.stepwise_select(oof=None, pool_by_date=None, passers=[A], round_trip_cost=0.0)
    assert got["final"] == [A] and got["steps"] == [] and calls == []
    assert got["stop_reason"] == "no_qualifying_move" and got["evaluated_sets"] == 0


# ---- the receipt ---------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def cohort():
    from test_r33_roster_selection import _cohort
    return _cohort()


def _select(cohort, **kw):
    from services.alpha_model_roster import R33_CANDIDATE_MODELS
    oof, att, pool = cohort
    return sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                             round_trip_cost=0.00585, seed=sel.selection_seed("m" * 64), **kw)


def test_the_receipt_composites_the_stepwise_final_and_marks_removed_passers(cohort, monkeypatch):
    real = sel.composite_day_series

    def favour_lightgbm_alone(oof, pool_by_date, models, round_trip_cost):
        ic, net = real(oof, pool_by_date, models, round_trip_cost)
        if list(models) == ["LightGBM"]:
            ic = {d: v + 1.0 for d, v in ic.items()}
            net = {d: v + 1.0 for d, v in net.items()}
        return ic, net
    monkeypatch.setattr(sel, "composite_day_series", favour_lightgbm_alone)
    got = _select(cohort)
    assert got["schema_version"] == sel.SCHEMA == "r33-roster-selection-v3"
    assert got["passed_per_model"] == ["LightGBM", "LightGBM_MKT0"]
    assert got["stepwise"]["final"] == got["selected"] == ["LightGBM"] and got["status"] == "selected"
    assert got["composite"]["models"] == ["LightGBM"]
    rows = got["gate"]["models"]
    assert rows["LightGBM_MKT0"]["stepwise_removed"] is True and rows["LightGBM_MKT0"]["in_roster"] is False
    assert rows["LightGBM_MKT0"]["passed_all_gates"] is True
    assert rows["LightGBM"]["stepwise_removed"] is False and rows["LightGBM"]["in_roster"] is True
    assert rows["ExtraTrees"]["stepwise_removed"] is False  # never a passer
    body = sel.evidence({**got, "cohort_id": "c"})
    assert body["schema_version"] == sel.EVIDENCE_SCHEMA and body["selection_schema_version"] == sel.SCHEMA
    assert body["stepwise"]["steps"][0]["model"] == "LightGBM_MKT0" and body["stepwise"]["rounds"] >= 2
    assert "candidates" not in body["stepwise"]
    json.dumps(got, allow_nan=False)  # canonical JSON


def test_no_passer_skips_the_walk(cohort):
    from test_r33_roster_selection import _cohort
    oof, att, pool = _cohort(models=["ExtraTrees"])
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=["ExtraTrees"],
                            round_trip_cost=0.00585, seed=1)
    assert got["status"] == "fail_closed" and got["reasons"] == ["no_candidate_passed"]
    assert got["stepwise"]["stop_reason"] == "not_evaluated_no_candidate_passed" and got["stepwise"]["final"] == []


def test_the_rule_and_seed(cohort):
    rule = sel.rule()
    assert rule["rule"] == sel.RULE and rule["gate_rule"] == "absolute-per-model-gate-v1"
    assert rule["stepwise"]["order"] == "removals_then_additions" and rule["stepwise"]["cycle_guard"] == "visited_sets"
    assert rule["stepwise"]["qualify"]["d_ic_above"] == 0.0 and rule["stepwise"]["qualify"]["d_net_at_least"] == 0.0
    # The RW bootstrap seed is keyed on the gate rule only: the v1 gate re-derives the same draws.
    assert sel.selection_seed("m" * 64) == int(
        hashlib.sha256(("absolute-per-model-gate-v1:" + "m" * 64).encode()).hexdigest()[:16], 16)


@pytest.mark.parametrize("schema", ["r33-roster-selection-v1", "r33-roster-selection-v2", "r33-roster-selection-v3"])
def test_admission_reads_v1_v2_and_v3_receipts(schema):
    raw = json.dumps({"schema_version": schema, "cohort_id": "c1", "manifest_checksum": "m" * 64,
                      "status": "selected", "selected": ["LightGBM", "ALSTM"]}).encode()
    stamp = sel.selection_stamp(cohort_id="c1", manifest_checksum="m" * 64,
                                receipt_checksum=hashlib.sha256(raw).hexdigest())
    resume = {"cohort_id": "c1", "source_manifest_checksum": "m" * 64}
    assert sel.selection_admission(model_name="ALSTM", stamp=stamp, resume=resume,
                                   contract_models=["ALSTM", "LightGBM"], receipt_bytes=raw) is None


def test_admission_refuses_an_unknown_receipt_schema():
    raw = json.dumps({"schema_version": "r33-roster-selection-v4", "cohort_id": "c1", "manifest_checksum": "m" * 64,
                      "status": "selected", "selected": ["LightGBM"]}).encode()
    stamp = sel.selection_stamp(cohort_id="c1", manifest_checksum="m" * 64,
                                receipt_checksum=hashlib.sha256(raw).hexdigest())
    assert sel.selection_admission(model_name="LightGBM", stamp=stamp,
                                   resume={"cohort_id": "c1", "source_manifest_checksum": "m" * 64},
                                   contract_models=["LightGBM"], receipt_bytes=raw) == "roster_selection_receipt_unreadable"
