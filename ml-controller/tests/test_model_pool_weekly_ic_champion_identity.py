"""Champion rows carry only artifact_version; the registry binding decides whether that is enough (11/29).

model-ic-rolling was `none` 10/16-11/26: the route asked champion rows for an artifact id + checksum that
recommendation_service never writes on them, so every row was an identity mismatch.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import date, timedelta

import pytest

from routers import model_pool
from services.model_ic_tracker import IC_TARGET_SEMANTIC_VERSION

MODEL, VERSION, ARTIFACT, CHECKSUM = "LightGBM", "v20261109102955", "lgbm-art-1109", "sha256:abc123"


def _champion_rows(days: int = 12, stocks: int = 8, **attested) -> list[dict]:
    """Verified champion rows shaped like prod: model_signal has artifact_version, no artifact_id/checksum
    unless `attested` gives them (artifact_id=..., artifact_checksum=...)."""
    rows, row_id, anchor = [], 0, date(2026, 11, 3)
    for offset in range(days):
        day = anchor + timedelta(days=offset)
        for stock in range(stocks):
            row_id += 1
            score = ((stock * 37 + offset * 11) % 101) / 101.0 - 0.5
            forecast = {"rank_score": score, "stock_meta": {"market_segment": "LISTED"},
                        "model_signal": {"artifact_version": VERSION,
                                         "target_semantic_version": IC_TARGET_SEMANTIC_VERSION, **attested}}
            rows.append({
                "id": row_id, "stock_id": str(2300 + stock), "model_name": MODEL, "direction_accuracy": 0.5,
                "forecast_data": json.dumps(forecast), "actual_return_pct": score * 0.8 + (stock % 3) * 0.01,
                "verified_at": f"{(day + timedelta(days=7)).isoformat()} 10:00:00",
                "prediction_date": day.isoformat(), "generated_at": f"{day.isoformat()} 01:00:00",
                "verification_label_schema_version": IC_TARGET_SEMANTIC_VERSION,
                "verification_label_entry_price": 100.0,
                "verification_label_end_date": (day + timedelta(days=6)).isoformat(),
                "verification_label_known_date": (day + timedelta(days=7)).isoformat()})
    return rows


def _run(monkeypatch, registry_rows, snapshot=None, rows=None, pool_entry=None):
    """`registry_rows`: the whole registry the indexed version lookup sees; `snapshot`: the capped lifecycle read."""
    entry = {"version": VERSION, "serving_artifact_id": ARTIFACT, "checksum": CHECKSUM.upper()}
    pool = {"models": {MODEL: pool_entry if pool_entry is not None else entry}}
    looked_up = []

    def version_rows(pairs):
        looked_up.extend(pairs)
        return {pair: [r for r in registry_rows if (r["model_name"], r["version"]) == pair] for pair in pairs}

    monkeypatch.setattr(model_pool, "_load_weekly_ic_rows", lambda all_tracked, run_date, lookback_days: rows if rows is not None else _champion_rows())
    monkeypatch.setattr(model_pool, "load_d1_champion_pool", lambda: pool)
    monkeypatch.setattr(model_pool, "_load_registry_version_rows", version_rows)
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=100: registry_rows if snapshot is None else snapshot)
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda model_name=None: [])
    request = model_pool.ComputeWeeklyICRequest(run_date="2026-11-26", min_samples=20, min_dates=5)
    info = asyncio.run(model_pool.compute_weekly_ic(request))["per_model_ic"][MODEL]
    assert looked_up == [(MODEL, VERSION)]
    return info


def _registry(**overrides):
    return {"artifact_id": ARTIFACT, "model_name": MODEL, "version": VERSION, "checksum": CHECKSUM, **overrides}


def test_champion_rows_count_when_registry_binds_the_version(monkeypatch):
    info = _run(monkeypatch, [_registry(), _registry(model_name="TabM", artifact_id="tabm", checksum="sha256:f")])
    assert info["status"] == "computed", info
    assert info["n_samples"] == 12 * 8
    assert info["evaluation_contract"]["champion_identity_binding"] == "registry_version"


def test_version_shared_with_another_checksum_keeps_the_row_identity_check(monkeypatch):
    # The same (model, version) registered again with a different checksum: the version no longer names one
    # artifact, so rows without id + checksum are still rejected.
    info = _run(monkeypatch, [_registry(), _registry(artifact_id="lgbm-art-other", checksum="sha256:other")])
    assert info["status"] != "computed"
    assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"


def test_version_missing_from_the_registry_snapshot_fails_closed(monkeypatch):
    info = _run(monkeypatch, [_registry(version="v20261011204631")])
    assert info["status"] != "computed"
    assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"


def test_registry_row_with_a_different_id_for_the_version_fails_closed(monkeypatch):
    info = _run(monkeypatch, [_registry(artifact_id="lgbm-art-renamed")])
    assert info["status"] != "computed"
    assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"


def test_binding_reads_the_registry_by_version_not_the_capped_snapshot(monkeypatch):
    # Past 500 rows the lifecycle snapshot (newest first) loses old rows. A conflicting row of the champion's
    # version missing from it must still unbind the version, and a champion row missing from it must still bind.
    conflicting = [_registry(), _registry(artifact_id="lgbm-art-other", checksum="sha256:other")]
    info = _run(monkeypatch, conflicting, snapshot=[_registry()])
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"
    assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8
    info = _run(monkeypatch, [_registry()], snapshot=[])
    assert info["status"] == "computed" and info["evaluation_contract"]["champion_identity_binding"] == "registry_version"


def test_bound_version_still_rejects_rows_attesting_another_artifact(monkeypatch):
    # The registry binding only lets unattested rows count; a row that names another id or checksum is
    # rejected as on main (model_ic_tracker checks attested champion rows).
    for attested in ({"artifact_id": "lgbm-art-other", "artifact_checksum": CHECKSUM},
                     {"artifact_id": ARTIFACT, "artifact_checksum": "sha256:other"}):
        info = _run(monkeypatch, [_registry()], rows=_champion_rows(**attested))
        assert info["evaluation_contract"]["champion_identity_binding"] == "registry_version"
        assert info["status"] != "computed"
        assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8


def test_unbound_version_counts_rows_that_attest_the_serving_artifact(monkeypatch):
    conflicting = [_registry(), _registry(artifact_id="lgbm-art-other", checksum="sha256:other")]
    info = _run(monkeypatch, conflicting, rows=_champion_rows(artifact_id=ARTIFACT, artifact_checksum=CHECKSUM))
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"
    assert info["evaluation_contract"]["artifact_identity_policy"] == "exact_match_required"
    assert info["status"] == "computed" and info["n_samples"] == 12 * 8


def test_unbound_version_ic_by_version_agrees_with_the_gate(monkeypatch):
    info = _run(monkeypatch, [_registry(version="v20261011204631")])
    serving = info["ic_by_version"][VERSION]
    assert serving["serving_version"] is True
    assert serving["status"] == info["status"] != "computed"
    assert serving["root_cause"] == "artifact_identity_mismatch"


def test_same_id_with_another_checksum_fails_closed_and_checksum_case_does_not_matter(monkeypatch):
    info = _run(monkeypatch, [_registry(checksum="sha256:other")])
    assert info["evaluation_contract"]["champion_identity_binding"] == "row_identity"
    assert info["status"] != "computed"
    assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8
    info = _run(monkeypatch, [_registry(checksum=CHECKSUM.upper())])
    assert info["evaluation_contract"]["champion_identity_binding"] == "registry_version"
    assert info["status"] == "computed"


def test_champion_without_a_serving_identity_fails_closed(monkeypatch):
    # The pointer's artifact is missing from the registry or its checksum is malformed: the pool entry has a
    # version but no id + checksum, so no row (attested or not) can count.
    for rows in (_champion_rows(), _champion_rows(artifact_id="lgbm-art-other", artifact_checksum="sha256:other")):
        info = _run(monkeypatch, [_registry()], rows=rows, pool_entry={"version": VERSION})
        assert info["evaluation_contract"]["champion_identity_binding"] == "identity_unavailable"
        assert info["status"] != "computed"
        assert info["diagnostics"]["artifact_identity_mismatch_rows"] == 12 * 8


def test_registry_version_lookup_is_one_index_search_per_champion(monkeypatch):
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE model_artifact_registry (artifact_id TEXT PRIMARY KEY, model_name TEXT NOT NULL, "
                 "version TEXT NOT NULL, candidate_type TEXT NOT NULL, checksum TEXT, updated_at TEXT)")
    conn.execute("CREATE INDEX idx_model_artifact_registry_identity_v3 "
                 "ON model_artifact_registry(model_name, version, candidate_type, updated_at DESC)")
    for n in range(300):
        conn.execute("INSERT INTO model_artifact_registry VALUES (?,?,?,?,?,?)",
                     (f"a{n}", f"M{n % 7}", f"v{n % 13}", "oof_full_fit_release", f"sha256:{n}", "2026-11-01"))
    conn.execute("INSERT INTO model_artifact_registry VALUES (?,?,?,?,?,?)",
                 (ARTIFACT, MODEL, VERSION, "oof_full_fit_release", CHECKSUM, "2026-11-09"))
    calls = []

    class Client:
        def query(self, sql, params=None):
            calls.append((sql, list(params)))
            cur = conn.execute(sql, list(params))
            return [dict(zip([c[0] for c in cur.description], r)) for r in cur.fetchall()]

    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", Client())
    out = model_pool._load_registry_version_rows([(MODEL, VERSION), (MODEL, VERSION), ("TabM", "v-none")])
    assert out[(MODEL, VERSION)] == [{"model_name": MODEL, "version": VERSION, "artifact_id": ARTIFACT, "checksum": CHECKSUM}]
    assert out[("TabM", "v-none")] == [] and len(calls) == 2
    for sql, params in calls:
        plan = " ".join(r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + sql, params))
        assert "idx_model_artifact_registry_identity_v3" in plan and "SCAN" not in plan, plan
    assert model_pool._load_registry_version_rows([]) == {}


def _stub_lifecycle(monkeypatch, pool, rows):
    monkeypatch.setattr(model_pool, "_load_weekly_ic_rows", lambda all_tracked, run_date, lookback_days: rows)
    monkeypatch.setattr(model_pool, "load_d1_champion_pool", lambda: pool)
    monkeypatch.setattr(model_pool, "_load_registry_version_rows", lambda pairs: {pair: [_registry()] for pair in pairs})
    monkeypatch.setattr(model_pool, "list_artifact_registry", lambda limit=100: [])
    monkeypatch.setattr(model_pool, "list_champion_pointers", lambda model_name=None: [])


def test_route_marks_names_outside_the_pool_not_serving(monkeypatch):
    # The pool holds the published roster only (12/1: core4); retired names and challenger slots without a
    # selected candidate are not_serving, so they never count as a missing IC.
    _stub_lifecycle(monkeypatch, {"models": {MODEL: {"version": VERSION, "serving_artifact_id": ARTIFACT,
                                                     "checksum": CHECKSUM}}}, _champion_rows())
    request = model_pool.ComputeWeeklyICRequest(run_date="2026-11-26", min_samples=20, min_dates=5)
    per_model = asyncio.run(model_pool.compute_weekly_ic(request))["per_model_ic"]

    assert per_model[MODEL]["status"] == "computed"
    assert {name for name, info in per_model.items() if info["status"] != "not_serving"} == {MODEL}
    assert per_model["XGBoost"]["root_cause"] == "not_in_serving_roster"
    assert per_model["TimeXer"]["root_cause"] == "not_in_serving_roster"
    assert per_model["GNN::challenger"]["root_cause"] == "challenger_not_selected"


def test_route_reports_a_serving_model_it_never_read(monkeypatch):
    _stub_lifecycle(monkeypatch, {"models": {"NewFamily": {"version": "v1"}}}, [])
    per_model = asyncio.run(model_pool.compute_weekly_ic(
        model_pool.ComputeWeeklyICRequest(run_date="2026-11-26")))["per_model_ic"]
    assert per_model["NewFamily"] == {"status": "not_tracked", "root_cause": "serving_model_not_tracked", "n_samples": 0}


def _previous_version_rows():
    rows = _champion_rows(days=6)
    for row in rows:
        row["forecast_data"] = row["forecast_data"].replace(VERSION, "v20261011204631")
    return rows


def _run_label_gap(monkeypatch, unlabelled):
    _stub_lifecycle(monkeypatch, {"models": {MODEL: {"version": VERSION, "serving_artifact_id": ARTIFACT,
                                                     "checksum": CHECKSUM}}}, _previous_version_rows())
    requests = []

    def tail(reqs, anchor):
        requests.extend(reqs)
        return {name: list(unlabelled) for name, _version, _lower in reqs}

    monkeypatch.setattr(model_pool, "_load_serving_version_dates", tail)
    request = model_pool.ComputeWeeklyICRequest(run_date="2026-11-26", min_samples=20, min_dates=5)
    return asyncio.run(model_pool.compute_weekly_ic(request))["per_model_ic"][MODEL], requests


def test_promotion_label_gap_is_awaiting_labels_not_a_version_mismatch(monkeypatch):
    # Right after a promotion every labelled row is the previous version; the serving version's rows exist
    # but their labels are not known yet. Only that unlabelled tail is read, after the newest labelled date.
    info, requests = _run_label_gap(monkeypatch, ["2026-11-20", "2026-11-23"])
    assert requests == [(MODEL, VERSION, "2026-11-09")]  # newest labelled prediction_date 11/08 + 1 day
    assert (info["root_cause"], info["gate_root_cause"]) == (
        "awaiting_labels_for_serving_version", "artifact_version_mismatch")
    coverage = info["serving_version_coverage"]
    assert coverage["labelled_dates"] == 0 and coverage["first_prediction_date"] == "2026-11-20"
    assert coverage["label_lag_sample"] == {"prediction_date": "2026-11-08", "known_date": "2026-11-15"}


def test_serving_version_without_any_row_stays_a_version_mismatch(monkeypatch):
    info, _ = _run_label_gap(monkeypatch, [])
    assert info["root_cause"] == "artifact_version_mismatch" and "gate_root_cause" not in info
    assert info["serving_version_coverage"]["first_prediction_date"] is None


def test_labelled_serving_rows_need_no_tail_read(monkeypatch):
    _stub_lifecycle(monkeypatch, {"models": {MODEL: {"version": VERSION, "serving_artifact_id": ARTIFACT,
                                                     "checksum": CHECKSUM}}}, _champion_rows(days=3))
    monkeypatch.setattr(model_pool, "_load_serving_version_dates", lambda reqs, anchor: pytest.fail("tail read"))
    info = asyncio.run(model_pool.compute_weekly_ic(model_pool.ComputeWeeklyICRequest(
        run_date="2026-11-26", min_samples=20, min_dates=5)))["per_model_ic"][MODEL]
    assert info["root_cause"] == "date_coverage_low"
    assert info["serving_version_coverage"]["labelled_dates"] == 3
    assert info["serving_version_coverage"]["first_prediction_date"] == "2026-11-03"
