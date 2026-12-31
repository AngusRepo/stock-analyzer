"""services.r33_roster_selection on a synthetic cohort: the absolute per-model gate, the composite,
fail-closed, the Grafana evidence shape and the challenger OOF reader."""
import datetime as dt
import hashlib
import io
import json

import numpy as np
import polars as pl
import pytest

from services import r33_roster_selection as sel
from services.alpha_model_roster import R33_CANDIDATE_MODELS, R33_CHALLENGER_BASE, R33_SLOT_ORDER

FOLDS, DAYS_PER_FOLD, SYMBOLS = 4, 20, 40
ROW_KEYS = {"model_name", "family", "is_challenger", "market_block", "passed_all_gates", "in_roster",
            "first_failed_gate", "failed_gates", "block_precheck", "completeness",
            "leakage", "signal", "tail_guard", "stepwise_removed",
            "family_pick", "family_pick_reason",
            "dedup_kept", "dedup_reason", "dedup_max_rho", "dedup_matched_model"}
SIGNAL_KEYS = {"passed", "reason", "mean_ic", "rw_p_adj", "rw_p_adj_threshold", "hac90_lower", "hac90_upper",
               "hac90_lower_threshold", "hac_t", "signal_days", "own_signal_days", "in_rw_family", "rw_family_size"}
TAIL_KEYS = {"passed", "reason", "hac90_upper", "threshold", "days", "min_days", "folds"}


def _calendar(n):
    day, out = dt.date(2026, 6, 1), []
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += dt.timedelta(days=1)
    return out


def _cohort(models=None, seed=7):
    """Long OOF + per-fold attestations. LightGBM / LightGBM_MKT0: strong signal; ExtraTrees: inverted;
    TabM: strong but fold w2 attests a label on its test start (leakage)."""
    rng = np.random.default_rng(seed)
    n = FOLDS * DAYS_PER_FOLD
    cal = _calendar(n + 6)
    dates = cal[:n]
    symbols = [f"{1000 + i}" for i in range(SYMBOLS)]
    target = rng.normal(0, 0.03, size=(n, SYMBOLS))
    makers = {"LightGBM": lambda: target + rng.normal(0, 0.03, target.shape),
              "LightGBM_MKT0": lambda: target + rng.normal(0, 0.04, target.shape),
              "ExtraTrees": lambda: -target + rng.normal(0, 0.03, target.shape),
              "TabM": lambda: target + rng.normal(0, 0.03, target.shape)}
    rows = []
    for name in models or makers:
        score = makers[name]()
        for i, day in enumerate(dates):
            for j, sym in enumerate(symbols):
                rows.append(dict(prediction_date=day, symbol=sym, market_segment="TWSE", model_name=name,
                                 raw_score=float(score[i, j]), target_return=float(target[i, j]),
                                 label_known_date=cal[i + 5], fold_id=f"w{i // DAYS_PER_FOLD}",
                                 entry_limit_up=j == 0))
    oof = pl.DataFrame(rows)
    starts = {f"w{f}": dates[f * DAYS_PER_FOLD] for f in range(FOLDS)}
    known = {f"w{f}": cal[max(0, f * DAYS_PER_FOLD - 1)] if f else "2026-05-20" for f in range(FOLDS)}
    att = {m: {f: dict(test_start=starts[f], train_label_known_max=known[f] if f != "w0" else "2026-05-20")
               for f in starts} for m in (models or makers)}
    if "TabM" in att:
        att["TabM"]["w2"]["train_label_known_max"] = starts["w2"]
    pool = {d: set(symbols) for d in dates}
    return oof, att, pool


@pytest.fixture(scope="module")
def receipt():
    oof, att, pool = _cohort()
    return sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                             round_trip_cost=0.00585, seed=sel.selection_seed("m" * 64),
                             serving={"ensemble_artifact_id": "e1", "model_order": ["LightGBM"]})


def test_the_gate_admits_every_passing_candidate_in_slot_order(receipt):
    assert receipt["status"] == "selected" and receipt["reasons"] == []
    assert receipt["selected"] == receipt["passed_per_model"] == ["LightGBM", "LightGBM_MKT0"]
    assert receipt["candidates"] == [m for m in R33_SLOT_ORDER if m in R33_CANDIDATE_MODELS]
    assert receipt["folds"] == ["w0", "w1", "w2", "w3"] and receipt["serving_kept"] is None
    rows = receipt["gate"]["models"]
    assert rows["ExtraTrees"]["first_failed_gate"] == "signal"
    assert rows["ExtraTrees"]["failed_gates"] == ["signal", "tail_guard"]
    assert rows["ExtraTrees"]["tail_guard"]["reason"] == "hac90_upper_below_zero"
    assert rows["TabM"]["failed_gates"] == ["leakage"] and rows["TabM"]["signal"]["in_rw_family"] is False
    leak = {f["fold_id"]: f["reason"] for f in rows["TabM"]["leakage"]["folds"]}
    assert leak == {"w0": None, "w1": None, "w2": "train_label_known_max_not_before_test_start", "w3": None}
    # The RW family is the testable candidates only; a leakage failure is not one of its hypotheses.
    assert receipt["gate"]["rw_family"] == ["LightGBM", "ExtraTrees", "LightGBM_MKT0"]
    assert rows["LightGBM"]["signal"]["rw_p_adj"] <= sel.ALPHA < rows["ExtraTrees"]["signal"]["rw_p_adj"]
    assert rows["LightGBM_MKT0"]["is_challenger"] is True
    assert (rows["LightGBM_MKT0"]["family"], rows["LightGBM_MKT0"]["market_block"]) == ("LightGBM", "mkt0")
    assert receipt["composite"]["passed"] is True and receipt["composite"]["models"] == ["LightGBM", "LightGBM_MKT0"]


def test_a_candidate_without_oof_is_out_with_null_values_and_reasons(receipt):
    row = receipt["gate"]["models"]["ExtraTrees_MKT0"]
    assert row["failed_gates"] == ["no_oof"] and row["passed_all_gates"] is False and row["in_roster"] is False
    assert row["leakage"]["passed"] is None and row["leakage"]["reason"] == "not_evaluated_no_oof"
    assert row["signal"]["passed"] is None and row["signal"]["reason"] == "not_evaluated_no_oof"
    assert row["signal"]["mean_ic"] is None and row["signal"]["rw_p_adj"] is None
    assert row["tail_guard"] == {"passed": None, "reason": "not_evaluated_no_oof", "hac90_upper": None,
                                 "threshold": 0.0, "days": 0, "min_days": 3, "folds": ["w1", "w2", "w3"]}


def test_evidence_has_every_field_for_every_candidate(receipt):
    body = sel.evidence({**receipt, "cohort_id": "c", "manifest_checksum": "m" * 64,
                         "knowledge_cutoff_date": "2026-10-30"})
    assert body["schema_version"] == sel.EVIDENCE_SCHEMA and body["cohort_id"] == "c"
    assert [c["model_name"] for c in body["candidates"]] == receipt["candidates"]
    for row in body["candidates"]:
        assert set(row) == ROW_KEYS and set(row["signal"]) == SIGNAL_KEYS and set(row["tail_guard"]) == TAIL_KEYS
        assert set(row["leakage"]) == {"passed", "folds", "reason"}
        assert set(row["failed_gates"]) <= set(sel.GATES)
        # A null value carries a reason code.
        for part in ("signal", "tail_guard"):
            if row[part]["passed"] is not True:
                assert row[part]["reason"]
    for check in body["composite"]["checks"].values():
        assert {"label", "statistic", "value", "mean", "se", "n", "threshold", "passed", "reason"} <= set(check)
    json.dumps(body, allow_nan=False)


def test_the_receipt_is_a_pure_function_of_its_inputs(receipt):
    oof, att, pool = _cohort()
    again = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                              round_trip_cost=0.00585, seed=sel.selection_seed("m" * 64),
                              serving={"ensemble_artifact_id": "e1", "model_order": ["LightGBM"]})
    assert json.dumps(again, sort_keys=True) == json.dumps(receipt, sort_keys=True)
    assert sel.selection_seed("m" * 64) == sel.selection_seed("m" * 64) != sel.selection_seed("n" * 64)


def test_a_failing_composite_is_fail_closed_and_keeps_serving():
    oof, att, pool = _cohort(["LightGBM", "LightGBM_MKT0"])
    serving = {"ensemble_artifact_id": "e1", "model_order": ["LightGBM"]}
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=1.0, seed=1, serving=serving)
    assert got["passed_per_model"] == ["LightGBM", "LightGBM_MKT0"]
    assert got["status"] == "fail_closed" and got["selected"] == [] and got["serving_kept"] == serving
    assert "composite_crossfit_above_cost_failed" in got["reasons"]
    assert got["composite"]["checks"]["crossfit_above_cost"]["passed"] is False
    assert got["composite"]["checks"]["daily_ic"]["passed"] is True
    # Passing every own gate is not being in S: the failing composite keeps both out of the roster.
    row = got["gate"]["models"]["LightGBM"]
    assert row["passed_all_gates"] is True and row["in_roster"] is False


def test_no_passing_candidate_is_fail_closed_without_a_composite():
    oof, att, pool = _cohort(["ExtraTrees", "TabM"])
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    assert got["status"] == "fail_closed" and got["reasons"] == ["no_candidate_passed"] and got["selected"] == []
    assert got["composite"]["passed"] is None and got["composite"]["reason"] == "not_evaluated_empty_roster"
    assert all(c["reason"] == "not_evaluated_empty_roster" for c in got["composite"]["checks"].values())


def test_a_not_ready_challenger_fold_fails_leakage():
    """Even when a challenger has complete OOF dates, a non-ready fold attestation still fails leakage."""
    oof, att, pool = _cohort(["LightGBM", "LightGBM_MKT0"])
    att["LightGBM_MKT0"]["w3"] = {"status": "skipped", "reason": "tail_cap", "test_start": att["LightGBM"]["w3"]["test_start"]}
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    row = got["gate"]["models"]["LightGBM_MKT0"]
    assert row["failed_gates"] == ["leakage"] and got["selected"] == ["LightGBM"]
    w3 = [f for f in row["leakage"]["folds"] if f["fold_id"] == "w3"][0]
    assert w3["reason"] == "fold_not_ready" and w3["source_reason"] == "tail_cap"


def test_a_degenerate_candidate_cannot_empty_the_family_days():
    """A candidate with constant scores on every day fails completeness (Card #981 Part B) by itself;
    the RW family's common days and every other verdict stay as they were."""
    oof, att, pool = _cohort()
    base = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                             round_trip_cost=0.00585, seed=1)
    flat = oof.filter(pl.col("model_name") == "LightGBM").with_columns(
        pl.lit("GNN").alias("model_name"), pl.lit(0.5).alias("raw_score"))
    got = sel.select_roster(oof=pl.concat([oof, flat]), pool_by_date=pool,
                            attestations={**att, "GNN": att["LightGBM"]}, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    gnn = got["gate"]["models"]["GNN"]
    assert gnn["failed_gates"] == ["completeness"] and gnn["completeness"]["reason"] == "constant_score_days"
    assert gnn["signal"]["own_signal_days"] == 0 and gnn["signal"]["in_rw_family"] is False
    assert got["gate"]["signal_days"] == base["gate"]["signal_days"] == 80
    assert got["selected"] == base["selected"] == ["LightGBM", "LightGBM_MKT0"]


def test_an_rw_family_without_three_common_days_reports_no_p_value():
    """Each model passes completeness (non-constant finite scores every day) and has 5 own buyable
    IC days (entry_limit_up on the remaining days), sharing only two IC days: RW is not run, so
    rw_p_adj and hac_t are null next to the reason."""
    oof, att, pool = _cohort(["LightGBM", "LightGBM_MKT0"])
    days = sorted(oof["prediction_date"].unique().to_list())
    oof = oof.with_columns(
        pl.when(
            ((pl.col("model_name") == "LightGBM") & ~pl.col("prediction_date").is_in(days[:5]))
            | ((pl.col("model_name") == "LightGBM_MKT0") & ~pl.col("prediction_date").is_in(days[3:8]))
        )
        .then(pl.lit(True))
        .otherwise(pl.col("entry_limit_up"))
        .alias("entry_limit_up")
    )
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    assert got["gate"]["signal_days"] == 2 and got["gate"]["rw_family"] == ["LightGBM", "LightGBM_MKT0"]
    for name in ("LightGBM", "LightGBM_MKT0"):
        signal = got["gate"]["models"][name]["signal"]
        assert signal["rw_p_adj"] is None and signal["hac_t"] is None
        assert signal["passed"] is False and signal["reason"] == "insufficient_signal_days"
        assert signal["own_signal_days"] == 5 and signal["in_rw_family"] is True
    assert got["status"] == "fail_closed" and got["selected"] == []
    assert all(row["in_roster"] is False for row in got["gate"]["models"].values())


def test_in_roster_is_s():
    oof, att, pool = _cohort()
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    assert [m for m, row in got["gate"]["models"].items() if row["in_roster"]] == got["selected"]
    assert [m for m, row in got["gate"]["models"].items() if row["passed_all_gates"]] == got["passed_per_model"]


def test_a_challenger_refused_by_the_block_precheck_is_out_with_its_reason_and_not_in_the_rw_family():
    oof, att, pool = _cohort()
    base = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                             round_trip_cost=0.00585, seed=1)
    alias = next(m for m in base["passed_per_model"] if m in R33_CHALLENGER_BASE)
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1,
                            block_precheck={alias: "market_block_unavailable", "NotACandidate": "x", "LightGBM": "x"})
    row = got["gate"]["models"][alias]
    assert row["first_failed_gate"] == "block_precheck" and row["failed_gates"] == ["block_precheck"]
    assert row["block_precheck"] == {"passed": False, "reason": "market_block_unavailable"}
    assert row["passed_all_gates"] is False and row["in_roster"] is False
    assert alias not in got["passed_per_model"] and alias not in got["gate"]["rw_family"]
    assert alias in got["candidates"] and got["block_precheck"] == {alias: "market_block_unavailable"}
    # Every later gate is null with a reason, never silently missing.
    for gate in ("leakage", "signal", "tail_guard"):
        assert row[gate]["passed"] is None and row[gate]["reason"] == "not_evaluated_block_precheck"
    assert row["leakage"]["folds"] == []
    # A family is never refused by the challenger precheck.
    assert got["gate"]["models"]["LightGBM"]["block_precheck"]["passed"] is True
    assert set(row) == ROW_KEYS and set(row["signal"]) == SIGNAL_KEYS and set(row["tail_guard"]) == TAIL_KEYS
    assert base["block_precheck"] == {} and all(
        r["block_precheck"] == {"passed": True, "reason": None} for r in base["gate"]["models"].values())
    assert sel.rule()["gates"][0] == "block_precheck"


def test_a_zero_variance_rw_column_reports_null_statistics_not_the_p_one_placeholder(monkeypatch):
    oof, att, pool = _cohort()
    real = sel.hac_se_batch

    def zero_first(xb):
        out = real(xb)
        out[..., 0] = 0.0
        return out
    monkeypatch.setattr(sel, "hac_se_batch", zero_first)
    got = sel.select_roster(oof=oof, pool_by_date=pool, attestations=att, candidates=R33_CANDIDATE_MODELS,
                            round_trip_cost=0.00585, seed=1)
    first = got["gate"]["rw_family"][0]
    signal = got["gate"]["models"][first]["signal"]
    assert signal["rw_p_adj"] is None and signal["hac_t"] is None
    assert signal["passed"] is False and signal["reason"] == "rw_hac_se_zero"
    others = [got["gate"]["models"][m]["signal"] for m in got["gate"]["rw_family"][1:]]
    assert others and all(isinstance(o["rw_p_adj"], float) for o in others)


def test_a_fold_without_a_test_start_fails_leakage():
    rows = sel.fold_leakage({"w0": {"test_start": "None", "train_label_known_max": "2026-09-30"},
                             "w1": {"test_start": "2026-10-01", "train_label_known_max": "2026-09-30T00:00"}},
                            ["w0", "w1"])
    assert [(r["passed"], r["reason"]) for r in rows] == [(False, "test_start_missing"),
                                                          (False, "train_label_known_max_not_a_date")]


# ------------------------------------------------------------------------------------------------ challengers
class Bucket:
    def __init__(self, store):
        self.store = store

    def blob(self, name):
        store = self.store

        class Blob:
            def download_as_bytes(self):
                return store[name]
        return Blob()


def _npz(meta, n=4):
    buf = io.BytesIO()
    np.savez(buf, metadata=np.array(json.dumps(meta)), dates=np.array(["2026-09-01"] * n),
             symbols=np.array([f"{1000 + i}" for i in range(n)]), raw_scores=np.arange(n, dtype=float),
             targets=np.arange(n, dtype=float) / 100)
    return buf.getvalue()


def _challenger_manifest(raw, **metric):
    return {"cohort_id": "c1", "windows": [{"window_id": 0, "test_range": ["2026-09-01", "2026-09-30"],
                                            "challenger_metrics": {
                                                "lgbm_mkt0": {"status": "ready", "oof_artifact": "a/lgbm_mkt0.npz",
                                                              "artifact_checksum": hashlib.sha256(raw).hexdigest(),
                                                              **metric},
                                                "tabm_mkt9": {"status": "skipped", "reason": "tail_cap"}}}]}


def test_the_challenger_reader_verifies_and_attests():
    raw = _npz({"cohort_id": "c1", "fold_id": "w0", "model_name": "LightGBM_MKT0",
                "split_metadata": {"train_label_known_max": "2026-08-25"}})
    rows, att = sel.load_challenger_oof(_challenger_manifest(raw), bucket=Bucket({"a/lgbm_mkt0.npz": raw}))
    assert len(rows) == 4 and {r["model_name"] for r in rows} == {"LightGBM_MKT0"} and rows[0]["fold_id"] == "w0"
    assert att["LightGBM_MKT0"]["w0"] == {"status": "ready", "test_start": "2026-09-01",
                                          "train_label_known_max": "2026-08-25"}
    assert att["TabM_MKT9"]["w0"] == {"status": "skipped", "reason": "tail_cap", "test_start": "2026-09-01"}


@pytest.mark.parametrize("meta, metric, reason", [
    ({"cohort_id": "c1", "fold_id": "w0"}, {"artifact_checksum": "0" * 64}, "r33_challenger_artifact_checksum_mismatch"),
    ({"cohort_id": "other", "fold_id": "w0"}, {}, "r33_challenger_artifact_identity_mismatch"),
    ({"cohort_id": "c1", "fold_id": "w1"}, {}, "r33_challenger_artifact_identity_mismatch"),
    ({"cohort_id": "c1", "fold_id": "w0", "model_name": "ExtraTrees_MKT0"}, {}, "r33_challenger_artifact_identity_mismatch"),
    ({"cohort_id": "c1", "fold_id": "w0"}, {"model": "ExtraTrees_MKT0"}, "r33_challenger_slot_model_mismatch"),
])
def test_the_challenger_reader_fails_closed(meta, metric, reason):
    raw = _npz(meta)
    with pytest.raises(ValueError, match=reason):
        sel.load_challenger_oof(_challenger_manifest(raw, **metric), bucket=Bucket({"a/lgbm_mkt0.npz": raw}))


def test_retired_slots_of_an_older_cohort_are_never_read_or_admitted():
    """Wei 2026-12-06: a 2026-12-style manifest still holds the retired slots' fold evidence (LightGBM_MKT9/16,
    TabM_MKT0/16, the former OOF-only lgbm/tabm mkt18); the reader skips them (their artifact is not even
    downloaded) and an allow-listed slot is read as before."""
    from services.alpha_model_roster import R33_CHALLENGER_SLOTS, R33_RETIRED_CHALLENGER_SLOTS
    assert set(R33_RETIRED_CHALLENGER_SLOTS) == {"lgbm_mkt9", "lgbm_mkt16", "tabm_mkt0", "tabm_mkt16",
                                                 "lgbm_mkt18", "tabm_mkt18"}
    assert not set(R33_RETIRED_CHALLENGER_SLOTS) & set(R33_CHALLENGER_SLOTS)
    raw = _npz({"cohort_id": "c1", "fold_id": "w0", "model_name": "LightGBM_MKT0"})
    manifest = _challenger_manifest(raw)
    manifest["windows"][0]["challenger_metrics"].update(
        {slot: {"status": "ready", "oof_artifact": "a/absent.npz", "artifact_checksum": "0" * 64}
         for slot in ("lgbm_mkt9", "lgbm_mkt16", "tabm_mkt0", "tabm_mkt16", "lgbm_mkt18")},
        tabm_mkt18={"status": "failed", "reason": "x"})
    rows, att = sel.load_challenger_oof(manifest, bucket=Bucket({"a/lgbm_mkt0.npz": raw}))
    assert {r["model_name"] for r in rows} == {"LightGBM_MKT0"} and set(att) == {"LightGBM_MKT0", "TabM_MKT9"}


def test_an_unknown_challenger_slot_fails():
    manifest = {"cohort_id": "c1", "windows": [{"window_id": 0, "challenger_metrics": {"xgb_mkt9": {}}}]}
    with pytest.raises(ValueError, match="r33_challenger_slot_unknown:xgb_mkt9"):
        sel.load_challenger_oof(manifest, bucket=Bucket({}))


def test_challenger_rows_take_the_family_label_calendar_and_drop_unknown_keys():
    family = pl.DataFrame({"prediction_date": ["2026-09-01"] * 2, "symbol": ["1000", "1001"],
                           "market_segment": ["TWSE", "TPEX"], "model_name": ["LightGBM"] * 2,
                           "raw_score": [0.1, 0.2], "target_return": [0.01, 0.02],
                           "label_known_date": ["2026-09-08"] * 2, "fold_id": ["w0"] * 2,
                           "entry_limit_up": [False, True]})
    rows = [dict(prediction_date="2026-09-01", symbol=s, model_name="LightGBM_MKT0", raw_score=0.5,
                 target_return=0.0, fold_id="w0") for s in ("1000", "1001", "9999")]
    got = sel.challenger_frame(rows, family)
    assert got.columns == family.columns and got["symbol"].to_list() == ["1000", "1001"]
    assert got["entry_limit_up"].to_list() == [False, True] and got["market_segment"].to_list() == ["TWSE", "TPEX"]
    # One label for every candidate: the family target, not the challenger artifact's copy.
    assert got["target_return"].to_list() == [0.01, 0.02]
    assert sel.challenger_frame([], family) is None


def test_the_worker_fixture_has_the_evidence_shape(receipt):
    """worker/src/monitoring/r33RosterSelection.fixture.json feeds the /v1/models/roster test: the same keys
    as evidence() at every level, so the route test reads what the lifecycle writes."""
    from pathlib import Path
    fixture = json.loads((Path(__file__).parents[2] / "worker/src/monitoring/r33RosterSelection.fixture.json").read_text())
    body = sel.evidence({**receipt, "cohort_id": "c", "manifest_checksum": "m" * 64, "knowledge_cutoff_date": "2026-10-30"})

    def shape(value):
        if isinstance(value, dict):
            return {k: shape(v) for k, v in value.items()}
        if isinstance(value, list):
            return [shape(v) for v in value[:1]]
        return None
    # Filled per run (empty / null in this receipt): their own shapes are checked below.
    free = {"serving_at_selection", "block_precheck", "block_precheck_receipt", "completeness"}
    assert shape({k: v for k, v in fixture.items() if k not in free}) == shape(
        {k: v for k, v in body.items() if k not in free})
    assert free <= set(fixture) and free <= set(body)
    assert set(fixture["block_precheck"]) <= set(fixture["block_precheck_receipt"]["results"])
    assert set(shape(fixture["candidates"][0])) == ROW_KEYS
    assert fixture["schema_version"] == sel.EVIDENCE_SCHEMA


def test_the_serving_snapshot_reads_the_published_object():
    seen = []

    def query(sql, params):
        seen.append(sql)
        return [{"artifact_id": "ens-nov", "cohort_id": "core4", "training_run_id": "run-nov", "state": "production",
                 "model_order": '["LightGBM", "ExtraTrees", "TabM", "GNN"]'}]
    assert sel.serving_snapshot(query) == {"ensemble_artifact_id": "ens-nov", "cohort_id": "core4",
                                           "training_run_id": "run-nov", "state": "production",
                                           "model_order": ["LightGBM", "ExtraTrees", "TabM", "GNN"]}
    assert seen[0].lstrip().upper().startswith("SELECT") and "singleton_id = 1" in seen[0]
    assert sel.serving_snapshot(lambda sql, params: []) is None


def test_release_evidence_gaps_check_the_models_of_s():
    """The same record the full-fit release plan needs for every model of S: families from
    per_model_promotion_evidence, challengers (by alias) from challenger_promotion_evidence."""
    def ev(**kw):
        return {"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD,
                "folds": 7, "decision": "FAIL", **kw}
    manifest = {"aggregate": {"per_model_promotion_evidence": {"LightGBM": ev(), "TabM": ev(folds=3), "TabM_MKT9": ev()},
                              "challenger_promotion_evidence": {"LightGBM_MKT0": ev(method="cpcv"),
                                                                "ExtraTrees_MKT16": ev()}}}
    models = ["LightGBM", "TabM", "GNN", "LightGBM_MKT0", "TabM_MKT9", "ExtraTrees_MKT16"]
    # A FAIL decision is still evidence (the plan only needs a valid record); a short or foreign one is not,
    # and a challenger's record is only read from the challenger key.
    assert sel.release_evidence_gaps(manifest=manifest, models=models, min_folds=5) == {
        "TabM": "release_evidence_invalid", "GNN": "release_evidence_missing",
        "LightGBM_MKT0": "release_evidence_invalid", "TabM_MKT9": "release_evidence_missing"}
    assert sel.release_evidence_gaps(manifest={}, models=[], min_folds=5) == {}


@pytest.mark.parametrize("item,gap", [
    (None, "release_evidence_missing"), ("x", "release_evidence_missing"),
    ({"folds": 5}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": 4}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": "abc"}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": True}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": float("nan")}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": float("inf")}, "release_evidence_invalid"),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": np.int64(5)}, None),
    ({"schema_version": sel.RELEASE_EVIDENCE_SCHEMA, "method": sel.RELEASE_EVIDENCE_METHOD, "folds": 5, "decision": "FAIL"}, None),
])
def test_release_evidence_gap_is_the_one_per_item_rule(item, gap):
    assert sel.release_evidence_gap(item, 5) == gap


def test_the_full_fit_plan_and_the_pre_seal_check_share_one_rule_and_one_fold_floor(monkeypatch):
    import inspect

    from routers import walk_forward as wf
    seen = []
    real = sel.release_evidence_gap
    monkeypatch.setattr(sel, "release_evidence_gap", lambda item, min_folds: seen.append(min_folds) or real(item, min_folds))
    source = inspect.getsource(wf)
    assert "release_evidence_gap(evidence_by_model[name], OOF_PROMOTION_MIN_FOLDS)" in source
    assert '!= "outer_purged_walk_forward_rank_ic"' not in source
    from services import r33_monthly_lifecycle
    assert "min_folds=OOF_PROMOTION_MIN_FOLDS" in inspect.getsource(r33_monthly_lifecycle)
    sel.release_evidence_gaps(manifest={}, models=["LightGBM"], min_folds=wf.OOF_PROMOTION_MIN_FOLDS)
    assert seen == [wf.OOF_PROMOTION_MIN_FOLDS]
