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




PRIOR, PRIOR_ARTIFACT, PRIOR_CHECKSUM = "v20261011204631", "lgbm-art-1011", "sha256:def456"
_PRIOR_REGISTRY = [_registry(), _registry(version=PRIOR, artifact_id=PRIOR_ARTIFACT, checksum=PRIOR_CHECKSUM),
                   {"model_name": "TabM", "version": PRIOR, "artifact_id": "tabm-1011", "checksum": "sha256:t"}]
_DIAGNOSTIC_BOUNDS = {"timeout": model_pool._IC_BY_VERSION_REGISTRY_TIMEOUT_S, "max_attempts": 1}


def _rows_of(version: str, model: str = MODEL, **attested) -> list[dict]:
    rows = _champion_rows(days=12, **attested)
    for row in rows:
        row["model_name"] = model
        row["forecast_data"] = row["forecast_data"].replace(VERSION, version)
    return rows


def _run_prior(monkeypatch, rows, *, fail_diagnostics=False, registry=_PRIOR_REGISTRY):
    lookups = []

    def version_rows(pairs, **bounds):
        lookups.append((list(pairs), bounds))
        if fail_diagnostics and len(lookups) > 1:
            raise RuntimeError("d1_read_batch_failed")
        return {pair: [r for r in registry if (r["model_name"], r["version"]) == pair] for pair in pairs}

    _stub_lifecycle(monkeypatch, {"models": {MODEL: {"version": VERSION, "serving_artifact_id": ARTIFACT,
                                                     "checksum": CHECKSUM}}}, rows)
    monkeypatch.setattr(model_pool, "_load_registry_version_rows", version_rows)
    monkeypatch.setattr(model_pool, "_load_serving_version_dates", lambda reqs, anchor: {})
    out = asyncio.run(model_pool.compute_weekly_ic(model_pool.ComputeWeeklyICRequest(
        run_date="2026-11-26", min_samples=20, min_dates=5)))
    return out, lookups


def _prior_rows():
    serving = [dict(row, stock_id=str(int(row["stock_id"]) + 100), id=row["id"] + 10_000)
               for row in _champion_rows(days=6)]  # serving version, unattested, bound by the registry
    return (serving
            + _rows_of(PRIOR, artifact_id=PRIOR_ARTIFACT, artifact_checksum=PRIOR_CHECKSUM)
            + _rows_of(PRIOR, f"{MODEL}::challenger", artifact_id=PRIOR_ARTIFACT, artifact_checksum=PRIOR_CHECKSUM)
            + _rows_of("v-unregistered", "TabM")
            + _rows_of("v-unregistered", "XGBoost", artifact_id="xgb-x", artifact_checksum="sha256:x"))


def _gate(out):
    return {name: {k: v for k, v in info.items() if k != "ic_by_version"} for name, info in out["per_model_ic"].items()}


def test_route_binds_each_observed_version_to_its_registry_identity(monkeypatch):
    # After a promotion the window holds the previous version's rows, which (writer 12/2) attest its artifact.
    # The gate's champion lookup is unchanged (D1 client default timeout and retries); every other observed
    # (model, version) is read in a bounded diagnostics read, so ic_by_version keeps the previous version.
    out, lookups = _run_prior(monkeypatch, _prior_rows())
    assert lookups == [([(MODEL, VERSION)], {}),
                       ([(MODEL, PRIOR), ("TabM", "v-unregistered"), ("XGBoost", "v-unregistered")],
                        _DIAGNOSTIC_BOUNDS)]
    assert out["ic_by_version_registry"] == {"status": "ok", "pairs": 3, "read": 3, "truncated": 0}
    per_model = out["per_model_ic"]
    champion = per_model[MODEL]
    assert champion["evaluation_contract"]["champion_identity_binding"] == "registry_version"
    assert champion["ic_by_version"][PRIOR]["status"] == "computed"
    assert champion["ic_by_version"][PRIOR]["identity_binding"] == "registry_unique"
    assert per_model[f"{MODEL}::challenger"]["ic_by_version"][PRIOR]["status"] == "computed"
    # Looked up, not in the registry (Wei 12/03 option C): unattested champion rows keep the pre-registry rule
    # and count; an attested row has nothing to match.
    tabm = per_model["TabM"]["ic_by_version"]["v-unregistered"]
    assert (tabm["status"], tabm["identity_binding"]) == ("computed", "registry_missing")
    xgb = per_model["XGBoost"]["ic_by_version"]["v-unregistered"]
    assert (xgb["root_cause"], xgb["identity_binding"]) == ("artifact_identity_mismatch", "registry_missing")


def test_route_prior_version_attesting_another_artifact_is_rejected(monkeypatch):
    rows = _rows_of(PRIOR, artifact_id="lgbm-art-other", artifact_checksum=PRIOR_CHECKSUM)
    info = _run_prior(monkeypatch, rows)[0]["per_model_ic"][MODEL]
    assert info["ic_by_version"][PRIOR]["root_cause"] == "artifact_identity_mismatch"


def test_diagnostic_registry_read_failure_leaves_the_gate_and_degrades_only_ic_by_version(monkeypatch, caplog):
    ok, _ = _run_prior(monkeypatch, _prior_rows())
    with caplog.at_level("WARNING", logger=model_pool.logger.name):
        failed, lookups = _run_prior(monkeypatch, _prior_rows(), fail_diagnostics=True)

    assert len(lookups) == 2 and lookups[1][1] == _DIAGNOSTIC_BOUNDS
    assert failed["ic_by_version_registry"] == {
        "status": "failed", "pairs": 3, "read": 0, "truncated": 0, "error": "RuntimeError"}
    assert "ic_by_version registry read failed" in caplog.text
    assert _gate(failed) == _gate(ok)
    champion = failed["per_model_ic"][MODEL]
    assert champion["ic_by_version"][VERSION] == ok["per_model_ic"][MODEL]["ic_by_version"][VERSION]
    # Not read: the pre-registry rule, so attested prior rows cannot be verified.
    prior = champion["ic_by_version"][PRIOR]
    assert (prior["root_cause"], prior["identity_binding"]) == ("artifact_identity_mismatch", "registry_not_read")


def test_diagnostic_registry_read_is_skipped_past_the_route_time_budget(monkeypatch):
    ok, _ = _run_prior(monkeypatch, _prior_rows())
    monkeypatch.setattr(model_pool, "_IC_BY_VERSION_REGISTRY_START_BY_S", 0.0)
    late, lookups = _run_prior(monkeypatch, _prior_rows())
    assert lookups == [([(MODEL, VERSION)], {})]  # the gate's lookup still runs
    assert late["ic_by_version_registry"] == {
        "status": "skipped", "pairs": 3, "read": 0, "truncated": 0, "reason": "route_time_budget"}
    assert _gate(late) == _gate(ok)
    assert late["per_model_ic"][MODEL]["ic_by_version"][PRIOR]["identity_binding"] == "registry_not_read"


def test_diagnostic_registry_read_is_batched_and_capped(monkeypatch):
    many = [f"v2026{n:04d}" for n in range(model_pool._IC_BY_VERSION_REGISTRY_MAX_PAIRS + 7)]
    rows = []
    for n, version in enumerate(many):
        for row in _rows_of(version, "TabM")[:2]:
            rows.append(dict(row, id=row["id"] + 1000 * n, stock_id=str(5000 + n)))
    out, lookups = _run_prior(monkeypatch, rows)
    diagnostic = [pairs for pairs, bounds in lookups[1:]]
    per_read = model_pool._IC_BY_VERSION_REGISTRY_PAIRS_PER_READ
    assert all(bounds == _DIAGNOSTIC_BOUNDS for _, bounds in lookups[1:])
    assert [len(pairs) for pairs in diagnostic] == [per_read] * (model_pool._IC_BY_VERSION_REGISTRY_MAX_PAIRS // per_read)
    assert out["ic_by_version_registry"] == {"status": "truncated", "pairs": len(many),
                                            "read": model_pool._IC_BY_VERSION_REGISTRY_MAX_PAIRS, "truncated": 7}
    bindings = [track["identity_binding"] for track in out["per_model_ic"]["TabM"]["ic_by_version"].values()]
    assert bindings.count("registry_not_read") == 7
    assert bindings.count("registry_missing") == model_pool._IC_BY_VERSION_REGISTRY_MAX_PAIRS


def test_gate_registry_read_failure_still_fails_the_route(monkeypatch):
    def version_rows(pairs, **bounds):
        raise RuntimeError("d1_read_batch_failed")

    _stub_lifecycle(monkeypatch, {"models": {MODEL: {"version": VERSION, "serving_artifact_id": ARTIFACT,
                                                     "checksum": CHECKSUM}}}, _champion_rows())
    monkeypatch.setattr(model_pool, "_load_registry_version_rows", version_rows)
    with pytest.raises(RuntimeError, match="d1_read_batch_failed"):
        asyncio.run(model_pool.compute_weekly_ic(model_pool.ComputeWeeklyICRequest(run_date="2026-11-26")))


def test_registry_lookup_passes_bounds_to_the_raw_read_only_when_asked(monkeypatch):
    seen = []

    class Client:
        database_id = "learning"

    monkeypatch.setattr(model_pool, "LEARNING_D1_CLIENT", Client())
    monkeypatch.setattr(model_pool, "read_raw_batch",
                        lambda statements, **kwargs: seen.append(kwargs) or [[] for _ in statements])
    model_pool._load_registry_version_rows([(MODEL, VERSION)])
    model_pool._load_registry_version_rows([(MODEL, PRIOR)], timeout=5.0, max_attempts=1)
    assert seen == [{"database_id": "learning"},
                    {"database_id": "learning", "timeout": 5.0, "max_attempts": 1}]
